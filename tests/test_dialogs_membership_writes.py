"""`dialogs add-member` adds one user to a group or a channel; `dialogs export-invite` exports a
new invite link of one (#2301).

Fake/harness only: no live Telegram. The real transport runs over a real Telethon client on a
fake sender, so every request is the one Telethon itself builds; the commands run as the
production Typer ``app`` over ``CliRunner`` with a tmp-dir DB through ``cli_env``. The installed
telethon-cli is doubled as upstream PR 14 leaves it — ``chats add-member`` and ``chats
export-invite`` beside the reflected commands — and, without one of them, as an older package.
"""

from __future__ import annotations

import asyncio
import dataclasses
import inspect
import logging
import struct
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
import typer
from telethon import TelegramClient, errors, functions, types
from telethon.sessions import MemorySession
from telethon_cli import registry as telethon_cli_registry
from telethon_floodgate import TelegramRateLimitGate
from typer.testing import CliRunner

from tests.helpers import FakeCliTelethonClient
from tests.test_dialogs_admin_rights import _flat
from tests.test_rpc_guard_integration import make_pool
from tg_agent.cli.typer_app import app
from tg_agent.config import TelegramRuntimeConfig
from tg_agent.database.repositories import telegram_commands as commands_repo
from tg_agent.models import Account, TelegramCommand, TelegramCommandStatus
from tg_agent.services.dispatcher import dialogs_mixin
from tg_agent.services.telegram_actions import (
    InviteLimitError,
    MemberNotAddedError,
    TelegramActionService,
)
from tg_agent.services.telegram_command_dispatcher import TelegramCommandDispatcher
from tg_agent.telegram import backends as backends_module
from tg_agent.telegram.backends import (
    MembershipTargetError,
    TelegramTransportSession,
    TelethonCliRequiredError,
    UnsupportedBackendOperationError,
    require_membership_write_support,
)
from tg_agent.telegram.client_pool import ClientPool
from tg_agent.telegram.rpc_guard import GAP_RPC_POLICY
from tg_shared.auth import TelegramAuth

#: Bare ids as the catalogs keep them.
CLUB = 2000000102  # a supergroup
GROUP = 8000000105  # a legacy small group
MEMBER = 9000000104  # the user that is to join
PHONE = "+7900000283"
NOW = datetime(2026, 12, 13, 5, 0, tzinfo=timezone.utc)
CHANNEL, MEMBER_NAME = "@t2301_club", "@t2301_member_bot"
CLUB_PEER = types.InputPeerChannel(CLUB, 7)
GROUP_PEER = types.InputPeerChat(GROUP)
MEMBER_PEER = types.InputPeerUser(MEMBER, 5)
LINK = "https://t.me/+t2301-link"
#: A moment a link can end at: a day ahead, to the second. The service refuses a moment in the
#: past, so a fixed date here would turn these tests red on that day.
EXPIRES = datetime.now(timezone.utc).replace(microsecond=0) + timedelta(days=1)
EXPIRES_STAMP = int(EXPIRES.timestamp())

#: The chat types a membership write addresses, and the request each one takes.
CHAT_TYPES = pytest.mark.parametrize(
    ("chat", "chat_id", "request_name", "fields"),
    [
        (
            CLUB_PEER,
            CHANNEL,
            "InviteToChannelRequest",
            {"channel": types.InputChannel(CLUB, 7), "users": [types.InputUser(MEMBER, 3)]},
        ),
        (
            GROUP_PEER,
            -GROUP,
            "AddChatUserRequest",
            {"chat_id": GROUP, "user_id": types.InputUser(MEMBER, 3), "fwd_limit": 0},
        ),
    ],
    ids=["supergroup-or-channel", "basic-group"],
)


# --------------------------------------------------------------------------- #
# doubles
# --------------------------------------------------------------------------- #


def add_member(entity, user):
    """The parameters of ``chats add-member`` as upstream PR 14 lists it."""


def export_invite(entity, title=None, expire_date=None, usage_limit=None):
    """The parameters of ``chats export-invite``."""


WRITES = (add_member, export_invite)

#: The registry as the installed package lists it, read before any test doubles it.
_installed_public_commands = telethon_cli_registry.discover_public_commands


def _telethon_cli_offering(monkeypatch: pytest.MonkeyPatch, *lacking: str) -> None:
    """The installed telethon-cli with ``chats add-member`` and ``chats export-invite`` as public
    commands, less the ``lacking`` ones — the package as upstream PR 14 leaves it, or one older."""
    real = list(_installed_public_commands())
    template = next(command for command in real if command.group == "chats")
    named = {("chats", write.__name__) for write in WRITES}
    offered = [command for command in real if (command.group, command.name) not in named]
    for write in WRITES:
        if f"chats {write.__name__.replace('_', '-')}" not in lacking:
            offered.append(
                dataclasses.replace(
                    template,
                    name=write.__name__,
                    cli_name=write.__name__.replace("_", "-"),
                    dotted_path=f"telethon_cli.chats.{write.__name__}",
                    signature=inspect.signature(write),
                )
            )
    monkeypatch.setattr(
        backends_module.telethon_cli_registry, "discover_public_commands", lambda: tuple(offered)
    )


@pytest.fixture(autouse=True)
def telethon_cli_with_both_writes(monkeypatch):
    """Every test here runs on a telethon-cli that carries both commands, as the #2301 pin will."""
    _telethon_cli_offering(monkeypatch)


def _supergroup() -> types.Channel:
    return types.Channel(
        id=CLUB,
        title="t2301 club",
        photo=types.ChatPhotoEmpty(),
        date=NOW,
        access_hash=7,
        megagroup=True,
    )


def _basic_group() -> types.Chat:
    return types.Chat(
        id=GROUP, title="t2301 group", photo=types.ChatPhotoEmpty(), participants_count=2, date=NOW, version=0
    )


def _person() -> types.User:
    return types.User(
        id=MEMBER, access_hash=3, first_name="t2301 member", username=MEMBER_NAME.lstrip("@")
    )


def _resolved(entity: Any) -> types.contacts.ResolvedPeer:
    """What Telegram answers a username resolves to, for a user or for a chat."""
    if isinstance(entity, types.User):
        return types.contacts.ResolvedPeer(peer=types.PeerUser(entity.id), chats=[], users=[entity])
    return types.contacts.ResolvedPeer(peer=types.PeerChannel(entity.id), chats=[entity], users=[])


def _invited(*missing: Any) -> types.messages.InvitedUsers:
    """What Telegram answers an add with — ``messages.invitedUsers``, naming the invitees it
    could not add."""
    return types.messages.InvitedUsers(
        updates=types.Updates(updates=[], users=[], chats=[], date=NOW, seq=0), missing_invitees=list(missing)
    )


def _answer(request: Any) -> Any:
    """What Telegram answers a membership write with: an add nobody was missing from, an export
    with its link."""
    if isinstance(request, functions.messages.ExportChatInviteRequest):
        return types.ChatInviteExported(link=LINK, admin_id=MEMBER, date=NOW)
    return _invited()


def _answering(entities: dict[str, Any], answer: Any = _answer) -> Any:
    """What the sender answers: the two names resolve as ``entities`` say, a membership write as
    ``answer`` says."""

    def reply(request: Any) -> Any:
        if isinstance(request, functions.contacts.ResolveUsernameRequest):
            return _resolved(entities[request.username])
        return answer(request)

    return reply


def _named_entities() -> dict[str, Any]:
    return {CHANNEL.lstrip("@"): _supergroup(), MEMBER_NAME.lstrip("@"): _person()}


def _pool(transport: Any, db: Any = None) -> MagicMock:
    """A pool double: the account is served by ``transport``."""
    pool = MagicMock()
    pool.clients = {PHONE: object()}
    pool.get_native_client_by_phone = AsyncMock(return_value=(transport, PHONE))
    pool.release_client = AsyncMock()
    pool.disconnect_all = AsyncMock()
    if db is not None:
        pool._db = db
    return pool


def _live_client(dispatched: list[Any], answer: Any = _answer) -> TelegramClient:
    """A real Telethon client over a fake sender: what it dispatches is the request Telethon
    builds."""
    client = TelegramClient(MemorySession(), 1, "offline", flood_sleep_threshold=0)

    def send(request: Any, ordered: bool = False) -> Any:
        dispatched.append(request)
        future = asyncio.get_running_loop().create_future()
        try:
            result = answer(request)
        except Exception as exc:
            future.set_exception(exc)
        else:
            if isinstance(result, asyncio.Future):
                return result  # a request Telegram holds: this run never gets its answer
            future.set_result(result)
        return future

    client._sender.send = send  # type: ignore[method-assign]
    return client


def _stand(
    db: Any = None, *, chat: Any = None, member: Any = None, answer: Any = _answer
) -> tuple[MagicMock, list[Any]]:
    """A pool double whose account is served by the real transport over a real Telethon client
    on a fake sender. The names resolve as ``chat`` and ``member`` say (a supergroup and a user
    by default); a write is answered as ``answer`` says, and the sender is asked nothing else.
    Returns the pool and what the sender was asked."""
    entities = {CHANNEL.lstrip("@"): chat or _supergroup(), MEMBER_NAME.lstrip("@"): member or _person()}
    dispatched: list[Any] = []
    session = TelegramTransportSession(_live_client(dispatched, _answering(entities, answer)))
    return _pool(session, db), dispatched


#: The reads a membership write may cost: the name resolves, and the lookups of a chat by its id.
_READS = (
    functions.contacts.ResolveUsernameRequest,
    functions.channels.GetChannelsRequest,
    functions.messages.GetDialogsRequest,
    functions.users.GetUsersRequest,
    functions.messages.GetChatsRequest,
)


def _writes(dispatched: list[Any]) -> list[Any]:
    """The membership writes among what the sender was asked — the reads apart."""
    return [r for r in dispatched if not isinstance(r, _READS)]


def _write(pool: Any, method: str, **kwargs: Any) -> Any:
    """The coroutine of ``add_member`` or ``export_invite`` of the service, on a chat by default."""
    kwargs.setdefault("chat_id", CHANNEL)
    service = TelegramActionService(pool)
    if method == "add_member":
        return service.add_member(phone=PHONE, user_id=MEMBER_NAME, **kwargs)
    return service.export_invite(phone=PHONE, **kwargs)


def _run(db: Any, pool: Any, *argv: str) -> Any:
    """``dialogs <action> …`` over the production app; one DB for every call of a test."""

    async def _init_pool(config: Any, database: Any, **_kwargs: Any) -> Any:
        return TelegramAuth(0, ""), pool

    with (
        patch.object(db, "close", new=AsyncMock()),
        patch("tg_agent.cli.commands.dialogs.runtime.init_pool", side_effect=_init_pool),
    ):
        return CliRunner().invoke(app, ["dialogs", *argv])


def _live_pool(
    db: Any,
    dispatched: list[Any],
    tmp_path: Any,
    telethon_cli_spy: Any,
    *,
    answer: Any = None,
    known: list[Any] | None = None,
) -> ClientPool:
    """A real ClientPool on ``db``: a real Telethon client over a fake sender, so the RPC guard
    binds as in production and every request is the one Telethon builds. ``known`` is what the
    client's session store already holds."""
    client = _live_client(dispatched, answer or _answering(_named_entities()))
    if known:
        # The store takes a list; one entity on its own is read as a container and yields no row.
        client.session.process_entities(list(known))  # type: ignore[attr-defined]
    # Never connected in a test: the pool would otherwise try to reconnect it.
    client.is_connected = MagicMock(return_value=True)  # type: ignore[method-assign]
    # The account is served by this client at telethon-cli's seam: the pooled session
    # below and every ephemeral lease of the command (#2285).
    telethon_cli_spy.bind(PHONE, client)
    asyncio.run(_account(db))
    pool = ClientPool(
        TelegramAuth(0, ""),
        db,
        runtime_config=TelegramRuntimeConfig(session_cache_dir=str(tmp_path / "sessions")),
    )
    pool.clients[PHONE] = TelegramTransportSession(client, phone=PHONE, pool=pool)
    pool.disconnect_all = AsyncMock()
    return pool


async def _account(db: Any) -> None:
    """The account the harness writes with, as the pool's lease path needs it."""
    await db.add_account(Account(phone=PHONE, session_string="s", is_primary=True))


def _tomorrow() -> datetime:
    """A moment a link can expire at: a day ahead, to the second."""
    return datetime.now(timezone.utc).replace(microsecond=0) + timedelta(days=1)


# --------------------------------------------------------------------------- #
# the installed telethon-cli
# --------------------------------------------------------------------------- #


def test_the_installed_telethon_cli_carries_both_commands():
    """What the gate reads, on the package the suite runs with: ``chats add-member`` and ``chats
    export-invite`` stand beside the reflected commands."""
    offered = {c.name for c in _installed_public_commands() if c.group == "chats"}

    assert {"add_member", "export_invite"} <= offered
    require_membership_write_support("add_member")
    require_membership_write_support("export_invite")


# --------------------------------------------------------------------------- #
# the service, and the request as Telethon builds it
# --------------------------------------------------------------------------- #


@pytest.mark.anyio
@CHAT_TYPES
async def test_add_member_sends_the_request_of_the_chat_type(chat, chat_id, request_name, fields):
    """A supergroup or a channel gets ``channels.inviteToChannel``; a basic group
    ``messages.addChatUser`` with its bare id and no history forwarded to the newcomer."""
    pool, dispatched = _stand()

    result = await _write(pool, "add_member", chat_id=chat_id)

    (request,) = _writes(dispatched)
    assert type(request).__name__ == request_name
    assert {name: getattr(request, name) for name in fields} == fields
    # The sender encodes a request before it leaves: this one encodes.
    assert len(bytes(request)) > 0
    assert result.phone == PHONE
    pool.get_native_client_by_phone.assert_awaited_once_with(PHONE, wait_for_flood=True)
    pool.release_client.assert_awaited_once_with(PHONE)


@pytest.mark.anyio
@pytest.mark.parametrize("expires", [EXPIRES, EXPIRES.replace(tzinfo=None)], ids=["utc", "naive"])
async def test_export_invite_passes_the_limits_as_telegram_takes_them(expires):
    """The title as it is, the moment as an aware one (a naive one is UTC) for Telethon to write
    as Unix time, the limit as it is."""
    pool, dispatched = _stand()

    result = await _write(
        pool, "export_invite", chat_id=CHANNEL, title="QA", expire_date=expires, usage_limit=5
    )

    (request,) = _writes(dispatched)
    assert type(request).__name__ == "ExportChatInviteRequest"
    assert (request.peer, request.title, request.expire_date, request.usage_limit) == (
        CLUB_PEER,
        "QA",
        EXPIRES,
        5,
    )
    assert len(bytes(request)) > 0
    # What goes on the wire after the constructor id, the flags and the peer is that moment's
    # Unix time.
    wire = bytes(request)
    assert struct.unpack_from("<i", wire, 8 + len(bytes(CLUB_PEER)))[0] == EXPIRES_STAMP
    assert (result.phone, result.link) == (PHONE, LINK)


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("chat", "chat_id"),
    [(CLUB_PEER, CHANNEL), (GROUP_PEER, -GROUP)],
    ids=["supergroup-or-channel", "basic-group"],
)
async def test_export_invite_without_limits_exports_a_link_that_never_expires(chat, chat_id):
    pool, dispatched = _stand()

    result = await _write(pool, "export_invite", chat_id=chat_id)

    (request,) = _writes(dispatched)
    assert (request.peer, request.title, request.expire_date, request.usage_limit) == (chat, None, None, None)
    assert result.link == LINK


@pytest.mark.anyio
@pytest.mark.parametrize("method", ["add_member", "export_invite"])
@pytest.mark.parametrize("chat_id", [MEMBER_NAME, "me"], ids=["a-user", "saved-messages"])
async def test_a_chat_that_is_no_group_or_channel_sends_nothing(method, chat_id):
    """Refused before a request leaves — Telethon would reject it while sending, which counts
    as a request sent."""
    pool, dispatched = _stand()

    with pytest.raises(MembershipTargetError, match="is not a group or a channel: nothing was sent"):
        await _write(pool, method, chat_id=chat_id)

    assert _writes(dispatched) == []


@pytest.mark.anyio
async def test_a_member_that_is_no_user_sends_nothing():
    pool, dispatched = _stand(member=_supergroup())

    with pytest.raises(MembershipTargetError, match="is not a user: nothing was sent"):
        await _write(pool, "add_member")

    assert _writes(dispatched) == []


@pytest.mark.anyio
@CHAT_TYPES
async def test_an_add_telegram_did_not_take_is_an_error_not_a_success(chat, chat_id, request_name, fields):
    """``messages.invitedUsers`` names the invitees it could not add — a privacy setting that
    forbids adding the member. The request went out and the member is not in the chat: that is
    the failure, for the request of either chat type."""
    pool, dispatched = _stand(answer=lambda request: _invited(_person()))

    with pytest.raises(MemberNotAddedError, match=f"{MEMBER_NAME} was not added to {chat_id}") as not_added:
        await _write(pool, "add_member", chat_id=chat_id)

    assert "among the invitees it could not add" in str(not_added.value)
    assert [type(r).__name__ for r in _writes(dispatched)] == [request_name]


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("lacking", "method"),
    [("chats add-member", "add_member"), ("chats export-invite", "export_invite")],
)
async def test_a_telethon_cli_without_the_command_refuses_before_a_client_is_taken(
    monkeypatch, lacking, method
):
    """An older package is an error that names the command, and it comes before any lookup."""
    pool, dispatched = _stand()
    _telethon_cli_offering(monkeypatch, lacking)

    with pytest.raises(UnsupportedBackendOperationError, match=f"offers no {lacking}") as refused:
        await _write(pool, method, chat_id=CHANNEL)

    assert "Nothing was sent" in str(refused.value)
    assert pool.get_native_client_by_phone.await_count == 0
    assert dispatched == []


@pytest.mark.anyio
async def test_without_a_usable_telethon_cli_nothing_is_taken(monkeypatch):
    """The registry may list the command; a runtime that cannot build a client carries nothing
    (#2285). Refused before any lookup."""
    pool, dispatched = _stand()
    monkeypatch.setattr(backends_module.telethon_cli_runtime, "create_client", None)

    with pytest.raises(TelethonCliRequiredError):
        await _write(pool, "add_member", chat_id=CHANNEL)

    assert pool.get_native_client_by_phone.await_count == 0
    assert dispatched == []


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("lacking", "method"),
    [("chats export-invite", "add_member"), ("chats add-member", "export_invite")],
)
async def test_each_write_stands_on_its_own_command_alone(monkeypatch, lacking, method):
    """A package short of the other command still carries this one."""
    pool, dispatched = _stand()
    _telethon_cli_offering(monkeypatch, lacking)

    await _write(pool, method, chat_id=CHANNEL)

    assert len(_writes(dispatched)) == 1


# --------------------------------------------------------------------------- #
# the gate
# --------------------------------------------------------------------------- #


def test_the_membership_writes_are_admin_actions_at_the_dispatch_boundary():
    """``InviteToChannelRequest`` is floodgate's own admin action. The two it does not know —
    ``AddChatUserRequest`` and ``ExportChatInviteRequest`` — take the gap rows: left to the
    boundary they would derive ``rpc:<ClassName>``, the #1903 warn-once line and, under strict
    categories, a refusal. The pool's own guard prices them there: after the #2287 hand-off it
    does not see the policy telethon-cli gives its own clients."""
    gate = TelegramRateLimitGate(strict_categories=True)
    requests = (
        functions.channels.InviteToChannelRequest(types.InputChannel(CLUB, 7), [types.InputUser(MEMBER, 5)]),
        functions.messages.AddChatUserRequest(
            chat_id=GROUP, user_id=types.InputUser(MEMBER, 5), fwd_limit=0
        ),
        functions.messages.ExportChatInviteRequest(CLUB_PEER),
    )

    for request in requests:
        assert GAP_RPC_POLICY.operation_for(request) == "rpc_admin_action"
        assert gate.category_for("rpc_admin_action") == "admin_action"


def _add_to_supergroup(session: TelegramTransportSession) -> Any:
    return session.add_member(CLUB_PEER, MEMBER_PEER)


def _add_to_basic_group(session: TelegramTransportSession) -> Any:
    return session.add_member(GROUP_PEER, MEMBER_PEER)


def _export(session: TelegramTransportSession) -> Any:
    return session.export_invite(CLUB_PEER, title="QA", expire_date=EXPIRES, usage_limit=5)


AT_THE_TRANSPORT = pytest.mark.parametrize(
    "write", [_add_to_supergroup, _add_to_basic_group, _export],
    ids=["add-member-supergroup", "add-member-basic-group", "export-invite"],
)


@pytest.mark.anyio
@AT_THE_TRANSPORT
async def test_a_guarded_client_charges_the_admin_action_bucket(caplog, write):
    """As in production: one ``admin_action`` per write, and no "not registered" line for the
    RPC or for the operation tag."""
    pool = make_pool()
    dispatched: list[Any] = []
    session = TelegramTransportSession(_live_client(dispatched), phone=PHONE, pool=pool)

    with caplog.at_level(logging.WARNING):
        await write(session)

    assert len(dispatched) == 1
    used = cast(dict[str, Any], pool._rate_limit_gate.snapshot(PHONE)["categories"])["admin_action"]["used"]
    assert used == 1
    assert not [r for r in caplog.records if "not registered" in r.getMessage()]


def _known(peer: Any) -> Any:
    """A peer is answered with itself; a name resolves to the peer it names."""
    return {CHANNEL: CLUB_PEER, MEMBER_NAME: MEMBER_PEER}.get(str(peer), peer)


@pytest.mark.anyio
@AT_THE_TRANSPORT
async def test_an_unguarded_session_reserves_the_admin_action_bucket(caplog, write):
    """Where no dispatch guard prices the write (a transport double), the access-layer row does:
    dropped, the tag would take the permissive ``default`` with the #1784 warning."""
    gate = TelegramRateLimitGate()
    client = FakeCliTelethonClient(input_entity_resolver=_known, invoke_side_effect=_answer)
    session = TelegramTransportSession(client, phone=PHONE, pool=SimpleNamespace(_rate_limit_gate=gate))

    with caplog.at_level(logging.WARNING):
        await write(session)

    assert client.invoke.await_count == 1
    categories = cast(dict[str, Any], gate.snapshot(PHONE)["categories"])
    assert categories["admin_action"]["used"] == 1
    assert not [r for r in caplog.records if "not registered" in r.getMessage()]


# --------------------------------------------------------------------------- #
# the command
# --------------------------------------------------------------------------- #


_ADD = ("--phone", PHONE, "--yes")


def test_add_member_prints_the_result(cli_env):
    pool, dispatched = _stand(cli_env)

    result = _run(cli_env, pool, "add-member", CHANNEL, MEMBER_NAME, *_ADD)

    assert result.exit_code == 0, result.output
    assert result.stdout == f"{MEMBER_NAME} added to {CHANNEL}.\n"
    assert [type(r).__name__ for r in _writes(dispatched)] == ["InviteToChannelRequest"]


@pytest.mark.parametrize("answer", ["n", "y"])
def test_add_member_waits_for_a_confirmation(cli_env, answer):
    pool, dispatched = _stand(cli_env)

    with patch("builtins.input", return_value=answer):
        result = _run(cli_env, pool, "add-member", CHANNEL, MEMBER_NAME, "--phone", PHONE)

    assert f"Add {MEMBER_NAME} to {CHANNEL}" in result.stdout
    if answer == "n":
        assert "Aborted." in result.stdout
        assert _writes(dispatched) == []
    else:
        assert result.exit_code == 0, result.output
        assert len(_writes(dispatched)) == 1


def test_an_older_telethon_cli_fails_the_command_and_sends_nothing(cli_env, monkeypatch):
    pool, dispatched = _stand(cli_env)
    _telethon_cli_offering(monkeypatch, "chats add-member")

    result = _run(cli_env, pool, "add-member", CHANNEL, MEMBER_NAME, *_ADD)

    assert result.exit_code == 1
    assert result.stdout == ""
    assert "the installed telethon-cli offers no chats add-member command" in result.stderr
    assert "Nothing was sent" in result.stderr
    assert dispatched == []


def test_export_invite_prints_the_link_and_passes_the_limits(cli_env):
    pool, dispatched = _stand(cli_env)
    expires = _tomorrow()

    result = _run(
        cli_env, pool, "export-invite", CHANNEL, "--phone", PHONE,
        "--title", "QA", "--expire-date", expires.isoformat(), "--usage-limit", "5",
    )

    assert result.exit_code == 0, result.output
    assert result.stdout == f"Invite link for {CHANNEL}: {LINK}\n"
    (request,) = _writes(dispatched)
    assert (request.title, request.expire_date, request.usage_limit) == ("QA", expires, 5)


def test_export_invite_without_limits_prints_a_link_that_never_expires(cli_env):
    pool, dispatched = _stand(cli_env)

    result = _run(cli_env, pool, "export-invite", CHANNEL, "--phone", PHONE)

    assert result.exit_code == 0, result.output
    assert result.stdout == f"Invite link for {CHANNEL}: {LINK}\n"
    (request,) = _writes(dispatched)
    assert (request.title, request.expire_date, request.usage_limit) == (None, None, None)


@pytest.mark.parametrize(
    "argv",
    [("add-member", MEMBER_NAME, MEMBER_NAME, *_ADD), ("export-invite", "me", "--phone", PHONE)],
    ids=["add-member-a-user", "export-invite-saved-messages"],
)
def test_a_chat_that_is_no_group_or_channel_fails_the_command(cli_env, argv):
    pool, dispatched = _stand(cli_env)

    result = _run(cli_env, pool, *argv)

    assert result.exit_code == 1
    assert result.stdout == ""
    assert "nothing was sent" in result.stderr
    assert _writes(dispatched) == []


def test_the_command_fails_when_telegram_did_not_take_the_member(cli_env):
    pool, dispatched = _stand(cli_env, answer=lambda request: _invited(_person()))

    result = _run(cli_env, pool, "add-member", CHANNEL, MEMBER_NAME, *_ADD)

    assert result.exit_code == 1
    assert result.stdout == ""
    assert f"{MEMBER_NAME} was not added to {CHANNEL}" in result.stderr
    assert "Telegram lists it among the invitees it could not add" in result.stderr


@pytest.mark.parametrize(
    ("flags", "message"),
    [
        (["--usage-limit", "0"], "Invalid value for --usage-limit: must be an integer in 1…2147483647, not 0"),
        (
            ["--usage-limit", str(2**31)],
            "Invalid value for --usage-limit: must be an integer in 1…2147483647, not 2147483648",
        ),
        (
            ["--expire-date", "2020-01-01T00:00:00Z"],
            "Invalid value for --expire-date: must be in the future and before 2038",
        ),
        (
            ["--expire-date", "2040-01-01T00:00:00Z"],
            "Invalid value for --expire-date: must be in the future and before 2038",
        ),
        (["--expire-date", "tomorrow"], "Invalid value for --expire-date: must be an ISO datetime, not 'tomorrow'"),
    ],
    ids=["no-limit", "beyond-int32", "in-the-past", "beyond-2038", "not-a-date"],
)
def test_a_limit_telegram_cannot_take_is_refused_before_anything_opens(flags, message):
    """A limit Telethon could not serialize fails while sending — which counts as a request
    sent. It is a usage error here instead, and nothing opens."""
    with (
        patch("tg_agent.cli.commands.dialogs._dispatch", new=MagicMock()) as dispatch,
        patch("tg_agent.cli.commands.dialogs.run_async", new=MagicMock()),
    ):
        # As the terminal renders it (exit 2), and as the command raised it.
        shown = CliRunner().invoke(app, ["dialogs", "export-invite", CHANNEL, *flags])
        raised = CliRunner().invoke(
            app, ["dialogs", "export-invite", CHANNEL, *flags], standalone_mode=False
        )
        # The positive control: limits Telegram takes open the command.
        CliRunner().invoke(
            app,
            ["dialogs", "export-invite", CHANNEL, "--usage-limit", "5", "--expire-date", _tomorrow().isoformat()],
        )

    assert shown.exit_code == 2
    assert message in _flat(shown.output), ascii(shown.output)
    assert isinstance(raised.exception, typer.BadParameter)
    dispatch.assert_called_once()


# --------------------------------------------------------------------------- #
# the command on a guarded client of a real pool
# --------------------------------------------------------------------------- #


@pytest.mark.real_cli_client
def test_the_command_dispatches_one_invite_on_a_guarded_client(
    cli_env, tmp_path, telethon_cli_spy, caplog
):
    """A real ClientPool on a real Telethon client over a fake sender: the RPC guard binds as in
    production, the two names resolve, and one ``channels.inviteToChannel`` goes out as the only
    write — priced as an admin action."""
    dispatched: list[Any] = []
    pool = _live_pool(cli_env, dispatched, tmp_path, telethon_cli_spy)

    with caplog.at_level(logging.WARNING):
        result = _run(cli_env, pool, "add-member", CHANNEL, MEMBER_NAME, *_ADD)

    assert result.exit_code == 0, result.output
    (request,) = _writes(dispatched)
    assert type(request).__name__ == "InviteToChannelRequest"
    assert (request.channel, request.users) == (types.InputChannel(CLUB, 7), [types.InputUser(MEMBER, 3)])
    categories = cast(dict[str, Any], pool._rate_limit_gate.snapshot(PHONE)["categories"])
    assert categories["admin_action"]["used"] == 1
    assert not [r for r in caplog.records if "not registered" in r.getMessage()]


@pytest.mark.real_cli_client
def test_the_link_the_command_prints_is_the_one_telegram_exported(cli_env, tmp_path, telethon_cli_spy):
    dispatched: list[Any] = []
    pool = _live_pool(cli_env, dispatched, tmp_path, telethon_cli_spy)
    expires = _tomorrow()

    result = _run(
        cli_env, pool, "export-invite", CHANNEL, "--phone", PHONE,
        "--title", "QA", "--expire-date", expires.isoformat(), "--usage-limit", "1",
    )

    assert result.exit_code == 0, result.output
    assert result.stdout == f"Invite link for {CHANNEL}: {LINK}\n"
    (request,) = _writes(dispatched)
    assert type(request).__name__ == "ExportChatInviteRequest"
    assert (request.title, request.expire_date, request.usage_limit) == ("QA", expires, 1)


def _by_id(request: Any) -> Any:
    """What Telegram answers a basic group looked up by its id with nothing cached: no channel
    (``GetChannelsRequest``), in no dialog — and then the chat itself (``GetChatsRequest``).
    Anything else the sender is asked is a request this script did not expect."""
    if isinstance(request, functions.channels.GetChannelsRequest):
        raise errors.ChannelInvalidError(request)
    if isinstance(request, functions.messages.GetDialogsRequest):
        return types.messages.Dialogs(dialogs=[], messages=[], chats=[], users=[])
    if isinstance(request, functions.messages.GetChatsRequest):
        return types.messages.Chats(chats=[_basic_group()])
    return _answering(_named_entities())(request)


@pytest.mark.real_cli_client
@pytest.mark.parametrize("member_id", [-(10**12 + CLUB), -GROUP], ids=["a-channel-id", "a-group-id"])
def test_a_negative_member_id_names_no_user_however_the_pool_would_resolve_it(
    cli_env, tmp_path, telethon_cli_spy, member_id
):
    """With a real pool the numeric lookup of a member strips the id's marker: the ``-100…`` of a
    channel became the id of a user — and one the session holds under that bare id was invited
    instead of nobody. Refused before anything is resolved."""
    dispatched: list[Any] = []
    namesake = types.User(id=CLUB, access_hash=3, first_name="t2301 namesake")
    pool = _live_pool(cli_env, dispatched, tmp_path, telethon_cli_spy, known=[namesake])

    result = _run(cli_env, pool, "add-member", CHANNEL, str(member_id), *_ADD)

    assert result.exit_code == 1
    assert result.stdout == ""
    assert "is not a user: a negative id names a chat" in result.stderr
    assert dispatched == []


@pytest.mark.real_cli_client
@pytest.mark.parametrize(
    ("argv", "write"),
    [
        (("add-member", str(-GROUP), MEMBER_NAME, *_ADD), "AddChatUserRequest"),
        (("export-invite", str(-GROUP), "--phone", PHONE), "ExportChatInviteRequest"),
    ],
    ids=["add-member", "export-invite"],
)
def test_a_basic_group_is_reached_by_its_id_with_no_dialog_cache_row(
    cli_env, tmp_path, telethon_cli_spy, argv, write
):
    """The real pool with an empty dialog cache: its numeric lookup takes a basic group only off
    such a row and otherwise tries the id as a channel and as a user. The write then asks for the
    chat itself, and the request addresses it."""
    dispatched: list[Any] = []
    pool = _live_pool(cli_env, dispatched, tmp_path, telethon_cli_spy, answer=_by_id)

    result = _run(cli_env, pool, *argv)

    assert result.exit_code == 0, result.output
    (request,) = _writes(dispatched)
    assert type(request).__name__ == write
    # A basic group is addressed by its bare id: `chat_id` of the add, inside the peer of the export.
    assert getattr(request, "chat_id", None) == GROUP or request.peer == GROUP_PEER
    kinds = [type(r).__name__ for r in dispatched]
    # The pool's own candidates missed first — no channel, in no dialog — and then Telegram was
    # asked for the chat by its id.
    assert "GetChatsRequest" in kinds, kinds
    assert kinds.index("GetChatsRequest") < kinds.index(write)
    assert {"GetChannelsRequest", "GetDialogsRequest"} <= set(kinds), kinds


def _no_such_chat(request: Any) -> Any:
    """As ``_by_id``, but Telegram holds no chat under the id."""
    if isinstance(request, functions.messages.GetChatsRequest):
        raise errors.ChatIdInvalidError(request)
    return _by_id(request)


@pytest.mark.real_cli_client
@pytest.mark.parametrize(
    "argv",
    [("add-member", str(-GROUP), MEMBER_NAME, *_ADD), ("export-invite", str(-GROUP), "--phone", PHONE)],
    ids=["add-member", "export-invite"],
)
def test_an_id_no_chat_answers_is_not_written_to(cli_env, tmp_path, telethon_cli_spy, argv):
    """The lookup is verified by Telegram's answer: an id that names no chat the account can see
    stays unresolved, and nothing is sent to it."""
    dispatched: list[Any] = []
    pool = _live_pool(cli_env, dispatched, tmp_path, telethon_cli_spy, answer=_no_such_chat)

    result = _run(cli_env, pool, *argv)

    assert result.exit_code == 1
    assert result.stdout == ""
    assert "не удалось получить entity" in result.stderr
    assert _writes(dispatched) == []


def _colliding_chat(request: Any) -> Any:
    """As ``_by_id``, but a basic group exists under the bare id of the channel that was named."""
    if isinstance(request, functions.messages.GetChatsRequest):
        namesake = types.Chat(
            id=CLUB, title="t2301 namesake group", photo=types.ChatPhotoEmpty(),
            participants_count=2, date=NOW, version=0,
        )
        return types.messages.Chats(chats=[namesake])
    return _by_id(request)


@pytest.mark.real_cli_client
def test_a_channel_id_that_resolves_nowhere_is_never_taken_for_a_basic_group(
    cli_env, tmp_path, telethon_cli_spy
):
    """The lookup by id keeps the channel ids' handling: the marked ``-100…`` form is a channel's,
    and one Telegram does not answer for is not looked up as a basic group under its bare id —
    not even where such a group exists."""
    dispatched: list[Any] = []
    pool = _live_pool(cli_env, dispatched, tmp_path, telethon_cli_spy, answer=_colliding_chat)

    result = _run(cli_env, pool, "add-member", str(-(10**12 + CLUB)), MEMBER_NAME, *_ADD)

    assert result.exit_code == 1
    assert result.stdout == ""
    assert "не удалось получить entity" in result.stderr
    assert "GetChatsRequest" not in [type(r).__name__ for r in dispatched]
    assert _writes(dispatched) == []


def _cache_dialogs(db: Any, *dialogs: dict[str, Any]) -> None:
    """What the account's dialog cache holds — the rows the pool reads a peer's kind and its
    cached username off."""
    asyncio.run(db.repos.dialog_cache.replace_dialogs(PHONE, list(dialogs)))


MARKED_CLUB = -(10**12 + CLUB)  # the supergroup's marked id
ADD_TO_CLUB = ("add-member", str(MARKED_CLUB), MEMBER_NAME, *_ADD)
EXPORT_FROM_CLUB = ("export-invite", str(MARKED_CLUB), "--phone", PHONE)
TO_CLUB = pytest.mark.parametrize("argv", [ADD_TO_CLUB, EXPORT_FROM_CLUB], ids=["add-member", "export-invite"])


def _channel(bare: int, title: str, *, access_hash: int) -> types.Channel:
    return types.Channel(
        id=bare, title=title, photo=types.ChatPhotoEmpty(), date=NOW, access_hash=access_hash, megagroup=True
    )


def _addressed_channel(request: Any) -> int:
    """The bare id of the channel a membership write addresses."""
    peer = request.channel if hasattr(request, "channel") else request.peer
    return peer.channel_id


@TO_CLUB
@pytest.mark.real_cli_client
def test_a_channel_id_resolving_to_that_channel_is_written_to(cli_env, tmp_path, telethon_cli_spy, argv):
    """The check holds the answer to the id, not against it: the channel the session knows
    answers its own marked id."""
    dispatched: list[Any] = []
    pool = _live_pool(cli_env, dispatched, tmp_path, telethon_cli_spy, known=[_supergroup()])

    result = _run(cli_env, pool, *argv)

    assert result.exit_code == 0, result.output
    (request,) = _writes(dispatched)
    assert _addressed_channel(request) == CLUB


@TO_CLUB
@pytest.mark.real_cli_client
def test_a_channel_id_is_never_written_to_a_basic_group_cached_under_its_bare_id(
    cli_env, tmp_path, telethon_cli_spy, argv
):
    """Telegram's id ranges overlap, and the pool's numeric lookup reads the peer's kind off the
    dialog cache by the bare id: with a basic group cached under the channel's bare id, the
    channel's marked ``-100…`` answered that group — and the write went there."""
    dispatched: list[Any] = []
    pool = _live_pool(cli_env, dispatched, tmp_path, telethon_cli_spy)
    _cache_dialogs(cli_env, {"channel_id": CLUB, "title": "t2301 namesake group", "channel_type": "group"})

    result = _run(cli_env, pool, *argv)

    assert result.exit_code == 1
    assert result.stdout == ""
    assert "resolved to another chat than its id names (its -100… marker names a channel)" in result.stderr
    assert dispatched == []


@pytest.mark.real_cli_client
def test_a_basic_group_id_is_never_written_to_a_channel_held_under_the_same_bare_id(
    cli_env, tmp_path, telethon_cli_spy
):
    """The other way round: an id below zero without the marker names a basic group, and the
    lookup answered a channel the session holds under the same bare id."""
    dispatched: list[Any] = []
    namesake = _channel(GROUP, "t2301 namesake channel", access_hash=5)
    pool = _live_pool(cli_env, dispatched, tmp_path, telethon_cli_spy, known=[namesake])

    result = _run(cli_env, pool, "add-member", str(-GROUP), MEMBER_NAME, *_ADD)

    assert result.exit_code == 1
    assert result.stdout == ""
    assert "resolved to another chat than its id names (a negative id without the marker names a basic group)" in (
        result.stderr
    )
    assert dispatched == []


@pytest.mark.real_cli_client
@pytest.mark.parametrize(
    "argv",
    [ADD_TO_CLUB, ("add-member", str(CLUB), MEMBER_NAME, *_ADD)],
    ids=["the-marked-id", "the-bare-id"],
)
def test_a_channel_id_is_never_written_to_whoever_holds_its_cached_username(
    cli_env, tmp_path, telethon_cli_spy, argv
):
    """On a miss the pool's numeric lookup falls back to a username cached for the id. The name
    cached for the channel moved to another channel: that one answered, with its own id — for the
    bare id as for the marked one."""
    other = 2900000103  # another supergroup, unrelated to the one that was asked for
    moved = "t2301_moved_chat"
    entities = {CHANNEL.lstrip("@"): _supergroup(), moved: _channel(other, "t2301 other channel", access_hash=6)}

    def answer(request: Any) -> Any:
        if isinstance(request, functions.channels.GetChannelsRequest):
            raise errors.ChannelInvalidError(request)  # the account cannot see the channel by its id
        return _answering(entities)(request)

    dispatched: list[Any] = []
    pool = _live_pool(cli_env, dispatched, tmp_path, telethon_cli_spy, answer=answer)
    pool.mark_dialogs_fetched(PHONE)
    _cache_dialogs(cli_env, {"channel_id": CLUB, "title": "t2301 club", "username": moved, "channel_type": "channel"})

    result = _run(cli_env, pool, *argv)

    assert result.exit_code == 1
    assert result.stdout == ""
    assert "resolved to another chat than its id names" in result.stderr
    assert _writes(dispatched) == []


@pytest.mark.real_cli_client
def test_a_numeric_member_id_the_session_knows_is_added_as_that_user(cli_env, tmp_path, telethon_cli_spy):
    """The check holds the answer to the id, not against it: the user the session knows answers
    its own id."""
    dispatched: list[Any] = []
    pool = _live_pool(cli_env, dispatched, tmp_path, telethon_cli_spy, known=[_person()])

    result = _run(cli_env, pool, "add-member", CHANNEL, str(MEMBER), *_ADD)

    assert result.exit_code == 0, result.output
    (request,) = _writes(dispatched)
    assert request.users == [types.InputUser(MEMBER, 3)]
    assert result.stdout == f"{MEMBER} added to {CHANNEL}.\n"


@pytest.mark.real_cli_client
def test_a_numeric_member_id_is_never_added_as_whoever_holds_its_cached_username(
    cli_env, tmp_path, telethon_cli_spy
):
    """On a miss the pool's numeric lookup falls back to a username cached for the id. The name
    cached for the user asked for moved to another account: that one was added while the command
    said the id was."""
    asked, holder = 9000000142, 9000000199
    moved = "t2301_moved_member"
    entities = {
        CHANNEL.lstrip("@"): _supergroup(),
        moved: types.User(id=holder, access_hash=9, first_name="t2301 holder", username=moved),
    }

    def answer(request: Any) -> Any:
        if isinstance(request, functions.users.GetUsersRequest):
            return [types.UserEmpty(id=cast(Any, request.id[0]).user_id)]  # the account cannot see the user by its id
        return _answering(entities)(request)

    dispatched: list[Any] = []
    pool = _live_pool(cli_env, dispatched, tmp_path, telethon_cli_spy, answer=answer)
    pool.mark_dialogs_fetched(PHONE)
    _cache_dialogs(
        cli_env, {"channel_id": asked, "title": "t2301 moved", "username": moved, "channel_type": "dm"}
    )

    result = _run(cli_env, pool, "add-member", CHANNEL, str(asked), *_ADD)

    assert result.exit_code == 1
    assert result.stdout == ""
    assert f"{asked} is not the user the lookup answered: it answered user {holder}; nothing was sent" in (
        result.stderr
    )
    assert _writes(dispatched) == []


# --------------------------------------------------------------------------- #
# the queue
# --------------------------------------------------------------------------- #


def _dispatcher(pool: Any, db: Any = None) -> TelegramCommandDispatcher:
    return TelegramCommandDispatcher(db if db is not None else MagicMock(), pool)


@pytest.mark.anyio
async def test_a_queued_export_with_limits_telegram_takes_exports_one_link():
    pool, dispatched = _stand()
    expires = _tomorrow()

    result = await _dispatcher(pool)._handle_dialogs_export_invite(
        {"phone": PHONE, "chat_id": CHANNEL, "title": "QA", "expire_date": expires.isoformat(), "usage_limit": 1}
    )

    assert result == {"phone": PHONE, "link": LINK}
    (request,) = _writes(dispatched)
    assert (request.title, request.expire_date, request.usage_limit) == ("QA", expires, 1)


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("limits", "message"),
    [
        ({"expire_date": 0}, "expire_date must be an ISO datetime, not 0"),
        ({"expire_date": "2020-01-01T00:00:00Z"}, "expire_date must be in the future and before 2038"),
        ({"usage_limit": 2**31}, "usage_limit must be an integer in 1…2147483647, not 2147483648"),
        ({"usage_limit": "5"}, "usage_limit must be an integer in 1…2147483647, not '5'"),
    ],
    ids=["zero-end", "elapsed-end", "beyond-int32", "a-text-limit"],
)
async def test_a_queued_export_with_a_limit_telegram_cannot_take_fails_before_the_request(limits, message):
    """The queue reaches the service without the CLI, and the service refuses there too: an
    omitted limit is none, a supplied bad one is the command's failure — and no link is exported."""
    pool, dispatched = _stand()

    with pytest.raises(InviteLimitError, match=message):
        await _dispatcher(pool)._handle_dialogs_export_invite({"phone": PHONE, "chat_id": CHANNEL, **limits})

    assert dispatched == []
    assert pool.get_native_client_by_phone.await_count == 0


@pytest.mark.anyio
async def test_a_queued_export_stopped_after_its_request_left_is_not_exported_again(db, monkeypatch):
    """``dialogs.export_invite`` is once-only (#2067, #2141). A worker that stopped after Telegram
    took the request and before the link was stored leaves the command failed: a second run would
    be a second link, the first one active and unreported."""
    left: list[str] = []
    answered = asyncio.Event()

    class _Exporting:
        """The service's seam: the request leaves where the real transport writes the journal's mark."""

        def __init__(self, pool: Any) -> None:
            pass

        async def export_invite(self, *, phone: str, before_send: Any = None, **_limits: Any) -> Any:
            assert before_send is not None, "a queued export runs on the step journal"
            await before_send()
            left.append(phone)
            await answered.wait()  # Telegram has the request; this run never stores its answer
            return SimpleNamespace(phone=phone, link=LINK)

    monkeypatch.setattr(dialogs_mixin, "TelegramActionService", _Exporting)
    repo = db.repos.telegram_commands
    command_id = await repo.create_command(
        TelegramCommand(command_type="dialogs.export_invite", payload={"phone": PHONE, "chat_id": CHANNEL})
    )
    pool = MagicMock()
    pool.release_client = AsyncMock()

    first = TelegramCommandDispatcher(db, pool)
    await first.start()
    try:
        async with asyncio.timeout(10):
            while not left:
                await asyncio.sleep(0.01)
    finally:
        await first.stop()  # the worker goes down with the request out and its answer not stored
    stored = await repo.get_command(command_id)
    assert stored is not None and stored.status is TelegramCommandStatus.FAILED
    assert stored.error == commands_repo.INTERRUPTED_ONCE_ONLY_ERROR
    assert stored.result_payload == {"state": "interrupted", "delivery_state": "uncertain"}

    # A restart offers no second attempt — neither to the startup recovery nor to the queue.
    assert await repo.reset_running_on_startup() == 0
    answered.set()
    second = TelegramCommandDispatcher(db, pool)
    await second.start()
    try:
        await asyncio.sleep(0.2)
    finally:
        await second.stop()
    assert left == [PHONE]


@pytest.mark.anyio
async def test_through_the_real_transport_a_run_stopped_with_the_export_out_is_not_exported_again(db):
    """The journal's mark is the transport's, written where its request leaves (#2141). Through
    the real service and transport: the worker is stopped with the export request out and
    unanswered — the command is failed as interrupted, and a restarted worker exports nothing
    more. Without the mark the command was reset for a retry, and the retry was a second link."""
    out = asyncio.Event()

    def stalling(request: Any) -> Any:
        if isinstance(request, functions.messages.ExportChatInviteRequest):
            out.set()
            return asyncio.get_running_loop().create_future()  # Telegram holds the request
        return _answer(request)

    pool, dispatched = _stand(answer=stalling)
    repo = db.repos.telegram_commands
    command_id = await repo.create_command(
        TelegramCommand(command_type="dialogs.export_invite", payload={"phone": PHONE, "chat_id": CHANNEL})
    )

    first = TelegramCommandDispatcher(db, pool)
    await first.start()
    try:
        async with asyncio.timeout(10):
            await out.wait()  # the request is out
    finally:
        await first.stop()  # the worker goes down before the answer is stored
    stored = await repo.get_command(command_id)
    assert stored is not None and stored.status is TelegramCommandStatus.FAILED
    assert stored.error == commands_repo.INTERRUPTED_ONCE_ONLY_ERROR
    assert stored.result_payload == {"state": "interrupted", "delivery_state": "uncertain"}
    assert [type(r).__name__ for r in _writes(dispatched)] == ["ExportChatInviteRequest"]

    assert await repo.reset_running_on_startup() == 0
    second = TelegramCommandDispatcher(db, pool)
    await second.start()
    try:
        await asyncio.sleep(0.2)
    finally:
        await second.stop()
    assert [type(r).__name__ for r in _writes(dispatched)] == ["ExportChatInviteRequest"]
