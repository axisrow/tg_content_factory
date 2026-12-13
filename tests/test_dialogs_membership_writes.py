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
from telethon import TelegramClient, functions, types
from telethon.sessions import MemorySession
from telethon_cli import registry as telethon_cli_registry
from telethon_floodgate import TelegramRateLimitGate
from typer.testing import CliRunner

from tests.helpers import FakeCliTelethonClient
from tests.test_dialogs_admin_rights import _flat
from tests.test_rpc_guard_integration import make_pool
from tg_agent.cli.typer_app import app
from tg_agent.config import TelegramRuntimeConfig
from tg_agent.models import Account
from tg_agent.services.telegram_actions import TelegramActionService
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
EXPIRES = datetime(2026, 12, 20, 12, 0, tzinfo=timezone.utc)  # Unix time 1797768000
EXPIRES_STAMP = 1797768000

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


def _person() -> types.User:
    return types.User(
        id=MEMBER, access_hash=3, first_name="t2301 member", username=MEMBER_NAME.lstrip("@")
    )


def _resolved(entity: Any) -> types.contacts.ResolvedPeer:
    """What Telegram answers a username resolves to, for a user or for a chat."""
    if isinstance(entity, types.User):
        return types.contacts.ResolvedPeer(peer=types.PeerUser(entity.id), chats=[], users=[entity])
    return types.contacts.ResolvedPeer(peer=types.PeerChannel(entity.id), chats=[entity], users=[])


def _answer(request: Any) -> Any:
    """What Telegram answers a membership write with."""
    if isinstance(request, functions.messages.ExportChatInviteRequest):
        return types.ChatInviteExported(link=LINK, admin_id=MEMBER, date=NOW)
    return types.Updates(updates=[], users=[], chats=[], date=NOW, seq=0)


def _answering(entities: dict[str, Any]) -> Any:
    """What the sender answers: the two names resolve as ``entities`` say, a membership write as
    Telegram does."""

    def answer(request: Any) -> Any:
        if isinstance(request, functions.contacts.ResolveUsernameRequest):
            return _resolved(entities[request.username])
        return _answer(request)

    return answer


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
        future.set_result(answer(request))
        return future

    client._sender.send = send  # type: ignore[method-assign]
    return client


def _stand(db: Any = None, *, chat: Any = None, member: Any = None) -> tuple[MagicMock, list[Any]]:
    """A pool double whose account is served by the real transport over a real Telethon client
    on a fake sender. The names resolve as ``chat`` and ``member`` say (a supergroup and a user
    by default); the sender is asked nothing else. Returns the pool and what the sender was
    asked."""
    entities = {CHANNEL.lstrip("@"): chat or _supergroup(), MEMBER_NAME.lstrip("@"): member or _person()}
    dispatched: list[Any] = []
    session = TelegramTransportSession(_live_client(dispatched, _answering(entities)))
    return _pool(session, db), dispatched


def _writes(dispatched: list[Any]) -> list[Any]:
    """The membership writes among what the sender was asked — the name resolves apart."""
    return [r for r in dispatched if not isinstance(r, functions.contacts.ResolveUsernameRequest)]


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


def _live_pool(db: Any, dispatched: list[Any], tmp_path: Any, telethon_cli_spy: Any) -> ClientPool:
    """A real ClientPool on ``db``: a real Telethon client over a fake sender, so the RPC guard
    binds as in production and every request is the one Telethon builds."""
    entities = {CHANNEL.lstrip("@"): _supergroup(), MEMBER_NAME.lstrip("@"): _person()}
    client = _live_client(dispatched, _answering(entities))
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


@pytest.mark.parametrize(
    ("flags", "message"),
    [
        (["--usage-limit", "0"], "Invalid value for '--usage-limit'"),
        (["--usage-limit", str(2**31)], "Invalid value for '--usage-limit'"),
        (
            ["--expire-date", "2020-01-01T00:00:00Z"],
            "Invalid value for --expire-date: it must be in the future and before 2038",
        ),
        (
            ["--expire-date", "2040-01-01T00:00:00Z"],
            "Invalid value for --expire-date: it must be in the future and before 2038",
        ),
        (["--expire-date", "tomorrow"], "Invalid value for --expire-date: not an ISO datetime"),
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
