"""`dialogs edit-admin --rights` grants the named admin rights alone in an owned channel,
and Telegram's own record of them answers the command (#2282).

Fake/harness only: no live Telegram. A transport double answers ``get_entity`` with the
channel it is told to be and the read-back with the rights it is told to hold; the
commands run as the production Typer ``app`` over ``CliRunner`` with a tmp-dir DB through
``cli_env``. One harness drives a real Telethon client over a fake sender, so the request
is asserted as Telethon itself builds it.
"""

from __future__ import annotations

import asyncio
import dataclasses
import inspect
import re
from datetime import datetime, timezone
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from telethon import TelegramClient, errors, functions, types
from telethon.sessions import MemorySession
from telethon_cli import registry as telethon_cli_registry
from typer.testing import CliRunner

from tests.helpers import FakeCliTelethonClient
from tg_agent.cli.typer_app import app
from tg_agent.config import TelegramRuntimeConfig
from tg_agent.models import Account
from tg_agent.services.telegram_actions import (
    AdminRightsError,
    TelegramActionService,
    enabled_admin_rights,
)
from tg_agent.telegram import backends as backends_module
from tg_agent.telegram.backends import (
    CHANNEL_ADMIN_RIGHTS,
    TelegramTransportSession,
    UnsupportedBackendOperationError,
    require_explicit_admin_grant_support,
)
from tg_agent.telegram.client_pool import ClientPool
from tg_shared.auth import TelegramAuth

#: Bare ids as the catalogs keep them.
CLUB = 2000000102  # a closed test channel the account created
OWNER, BOT = 9100000103, 9000000104  # the account, and a bot that is to publish there
BASIC = 8000000105  # a legacy small group: it knows `is_admin` alone
PHONE = "+7900000282"
NOW = datetime(2026, 12, 11, 5, 0, tzinfo=timezone.utc)
CHANNEL, BOT_NAME = "@t2282_club", "@t2282_post_bot"

# --------------------------------------------------------------------------- #
# doubles
# --------------------------------------------------------------------------- #


def _rights(*on: str) -> dict[str, bool]:
    """The assignable rights with only ``on`` enabled."""
    return {name: name in on for name in CHANNEL_ADMIN_RIGHTS}


def _admin(*on: str) -> types.ChannelParticipantAdmin:
    """Telegram's record of an admin: only ``on`` is set, as a ``ChatAdminRights`` answer carries it."""
    return types.ChannelParticipantAdmin(
        user_id=BOT, promoted_by=OWNER, date=NOW, admin_rights=types.ChatAdminRights(**{name: True for name in on})
    )


def _channel(*, creator: bool = True, megagroup: bool = False) -> types.Channel:
    return types.Channel(
        id=CLUB,
        title="t2282 club",
        photo=types.ChatPhotoEmpty(),
        date=NOW,
        access_hash=7,
        broadcast=not megagroup,
        megagroup=megagroup,
        creator=creator,
    )


def _basic_group() -> types.Chat:
    return types.Chat(
        id=BASIC, title="t2282 group", photo=types.ChatPhotoEmpty(), participants_count=3, date=NOW, version=0
    )


class _Transport:
    """A client double: an identifier resolves to the peer it names, ``get_entity`` answers
    with ``channel``, and the grant and its read-back are recorded. ``held`` is what Telegram
    holds for the bot afterwards — ``None`` answers what Telegram writes for the grant (its
    rights on and ``other`` beside them), a participant record is answered as it is, an
    exception is raised by the read-back. ``explicit=False`` leaves the double the plain
    toggle alone."""

    def __init__(self, channel: Any = None, *, held: Any = None, explicit: bool = True):
        self.channel = _channel() if channel is None else channel
        self.held = held
        self.sent: list[str] = []  # every call that could change Telegram, by name
        self.grants: list[dict[str, Any]] = []
        self.reads: list[tuple[Any, Any]] = []
        if not explicit:
            self.edit_admin_rights = None  # type: ignore[method-assign]

    async def get_input_entity(self, identifier: Any) -> Any:
        if str(identifier).lower() == CHANNEL:
            return types.InputChannel(CLUB, 7)
        return types.InputPeerUser(BOT, 5)

    async def get_entity(self, peer: Any) -> Any:
        return self.channel

    async def edit_admin_rights(self, entity: Any, user: Any, rights: dict[str, bool], *, title: str | None = None):
        self.sent.append("edit_admin_rights")
        self.grants.append({"entity": entity, "user": user, "rights": rights, "title": title})

    async def edit_admin(self, entity: Any, user: Any, **kwargs: Any):
        """The plain toggle: ``is_admin=True`` here is every right."""
        self.sent.append("edit_admin")
        self.grants.append(kwargs)

    async def get_permissions(self, entity: Any, user: Any) -> Any:
        self.reads.append((entity, user))
        self.sent.append("get_permissions")
        if isinstance(self.held, BaseException):
            raise self.held
        participant = self.held
        if participant is None:
            participant = _admin("other", *(name for name, value in self.grants[-1]["rights"].items() if value))
        return SimpleNamespace(participant=participant)


def _pool(transport: Any, db: Any = None) -> MagicMock:
    pool = MagicMock()
    pool.clients = {PHONE: object()}
    pool.get_native_client_by_phone = AsyncMock(return_value=(transport, PHONE))
    pool.release_client = AsyncMock()
    pool.disconnect_all = AsyncMock()
    if db is not None:
        pool._db = db
    return pool


def _live_pool(
    db: Any, held: Any, dispatched: list[Any], tmp_path: Any, telethon_cli_spy: Any
) -> ClientPool:
    """A real ClientPool on ``db``: a real Telethon client over a fake sender, so the RPC
    guard binds as in production and every request is the one Telethon builds. The sender
    answers the two names, the channel, the grant and the read-back (``held``)."""
    channel = _channel()
    bot = types.User(id=BOT, access_hash=3, first_name="t2282 bot", username=BOT_NAME.lstrip("@"))
    client = TelegramClient(MemorySession(), 1, "offline", flood_sleep_threshold=0)

    def answer(request: Any) -> Any:
        if isinstance(request, functions.contacts.ResolveUsernameRequest):
            if request.username == CHANNEL.lstrip("@"):
                return types.contacts.ResolvedPeer(peer=types.PeerChannel(CLUB), chats=[channel], users=[])
            return types.contacts.ResolvedPeer(peer=types.PeerUser(BOT), chats=[], users=[bot])
        if isinstance(request, functions.channels.GetChannelsRequest):
            return types.messages.Chats(chats=[channel])
        if isinstance(request, functions.channels.EditAdminRequest):
            return types.Updates(updates=[], chats=[channel], users=[], date=NOW, seq=0)
        if isinstance(request, functions.channels.GetParticipantRequest):
            return types.channels.ChannelParticipant(participant=held, chats=[], users=[])
        raise AssertionError(f"the sender was not told how to answer {type(request).__name__}")

    def send(request: Any, ordered: bool = False) -> Any:
        dispatched.append(request)
        future = asyncio.get_running_loop().create_future()
        future.set_result(answer(request))
        return future

    client._sender.send = send  # type: ignore[method-assign]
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
    """The account the harness grants with, as the pool's lease path needs it."""
    await db.add_account(Account(phone=PHONE, session_string="s", is_primary=True))


def _telethon_cli_without(monkeypatch: pytest.MonkeyPatch, lacking: str) -> None:
    """The installed telethon-cli as an older package: without one operation
    (``chats <name>``) or with ``chats edit-admin`` taking no ``<right>=`` argument."""
    offered = [
        command
        for command in telethon_cli_registry.discover_public_commands()
        if f"chats {command.name.replace('_', '-')}" != lacking
    ]
    if "(" in lacking:
        right = lacking.removeprefix("chats edit-admin(").removesuffix("=)")
        for index, command in enumerate(offered):
            if (command.group, command.name) == ("chats", "edit_admin"):
                kept = [p for p in command.signature.parameters.values() if p.name != right]
                offered[index] = dataclasses.replace(command, signature=inspect.Signature(kept))
    monkeypatch.setattr(backends_module.telethon_cli_registry, "discover_public_commands", lambda: tuple(offered))


def _run(db: Any, pool: Any, *argv: str) -> Any:
    """``dialogs edit-admin …`` over the production app; one DB for every call of a test."""

    async def _init_pool(config: Any, database: Any, **_kwargs: Any) -> Any:
        return TelegramAuth(0, ""), pool

    with (
        patch.object(db, "close", new=AsyncMock()),
        patch("tg_agent.cli.commands.dialogs.runtime.init_pool", side_effect=_init_pool),
    ):
        return CliRunner().invoke(app, ["dialogs", "edit-admin", *argv])


def _flat(rendered: str) -> str:
    """A usage error as a person reads it: no colour, the box drawn as spaces, one line.
    Rich colours the box under CI and wraps it at the terminal's width — a raw ``in`` on the
    rendering holds on one machine and fails on another."""
    text = re.sub(r"\x1b\[[0-9;]*m", "", rendered)
    return " ".join(re.sub(r"[╭╮╰╯│─╱]", " ", text).split())


async def _grant(transport: _Transport) -> Any:
    return await TelegramActionService(_pool(transport)).set_admin_rights(
        phone=PHONE, chat_id=CHANNEL, user_id=BOT_NAME, rights={"post_messages": True}
    )


# --------------------------------------------------------------------------- #
# the grant and its read-back
# --------------------------------------------------------------------------- #


@pytest.mark.anyio
async def test_a_post_only_grant_names_every_right_and_leaves_the_rest_off():
    """The request carries all ten rights by name — posting on, the other nine off — and no
    ``is_admin``, whose default is every right. What comes back is Telegram's own record,
    read once after the grant."""
    transport = _Transport()

    result = await _grant(transport)

    assert transport.sent == ["edit_admin_rights", "get_permissions"]
    assert transport.grants == [
        {
            "entity": transport.channel,
            "user": types.InputPeerUser(BOT, 5),
            "rights": _rights("post_messages"),
            "title": None,
        }
    ]
    assert transport.reads == [(transport.channel, types.InputPeerUser(BOT, 5))]
    assert result.phone == PHONE
    # The record answers with every flag of the layer: the ten as asked, and ``other`` beside
    # them — Telegram's own, set with any right it grants, which no grant names and none is
    # refused for. This is the record the live acceptance of #2282 read for a post-only bot.
    assert {name: result.rights[name] for name in CHANNEL_ADMIN_RIGHTS} == _rights("post_messages")
    assert enabled_admin_rights(result.rights) == ["other", "post_messages"]


@pytest.mark.anyio
async def test_the_title_rides_with_the_grant():
    transport = _Transport()

    await TelegramActionService(_pool(transport)).set_admin_rights(
        phone=PHONE, chat_id=CHANNEL, user_id=BOT_NAME, rights={"post_messages": True}, title="Poster"
    )

    assert transport.grants[0]["title"] == "Poster"


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("held", "recorded"),
    [
        (_admin("post_messages", "delete_messages"), "delete_messages, post_messages"),
        (_admin("post_stories", "post_messages"), "post_messages, post_stories"),
        (_admin(), "none"),
        (types.ChannelParticipant(user_id=BOT, date=NOW), "none"),
    ],
    ids=["a-right-added", "a-right-no-grant-can-name", "an-admin-with-nothing", "a-plain-member"],
)
async def test_a_read_back_that_differs_from_the_grant_is_an_error_naming_both_sets(held: Any, recorded: str):
    """A wider record is an error — a right the route can grant or one it cannot. ``other`` alone
    is not wider: Telegram sets it beside any right (``compared_admin_rights``)."""
    transport = _Transport(held=held)

    with pytest.raises(AdminRightsError) as refused:
        await _grant(transport)

    assert f"Telegram recorded other rights than requested for {BOT_NAME} in {CHANNEL}." in str(refused.value)
    assert "Requested: post_messages." in str(refused.value)
    assert f"Recorded: {recorded}." in str(refused.value)
    # Nothing wider stands in for the refused grant: one request went out, as asked.
    assert transport.sent == ["edit_admin_rights", "get_permissions"]
    assert transport.grants[0]["rights"] == _rights("post_messages")


@pytest.mark.anyio
@pytest.mark.parametrize(
    "held",
    [
        errors.UserNotParticipantError(None),
        errors.ChannelPrivateError(None),
        errors.ChatAdminRequiredError(None),
        ConnectionError("reset"),
    ],
    ids=["not-a-participant", "shut-out", "not-allowed-to-read", "transport"],
)
async def test_a_read_back_that_cannot_be_read_is_an_error(held: BaseException):
    """The grant went out; an answer that does not come back is not a success."""
    transport = _Transport(held=held)

    with pytest.raises(AdminRightsError) as refused:
        await _grant(transport)

    assert f"The admin rights of {BOT_NAME} in {CHANNEL} were sent" in str(refused.value)
    assert "could not be read back" in str(refused.value)
    assert transport.sent == ["edit_admin_rights", "get_permissions"]


@pytest.mark.anyio
@pytest.mark.parametrize(
    "channel",
    [
        _channel(megagroup=True),
        _channel(creator=False),
        types.ChannelForbidden(id=CLUB, access_hash=0, title="t2282 club"),
        _basic_group(),
    ],
    ids=["supergroup", "not-created-by-the-account", "shut-out", "basic-group"],
)
async def test_the_grant_runs_on_a_broadcast_channel_the_account_created_alone(channel: Any):
    transport = _Transport(channel)

    with pytest.raises(AdminRightsError) as refused:
        await _grant(transport)

    assert f"{CHANNEL} is not a broadcast channel this account created" in str(refused.value)
    assert "Nothing was sent" in str(refused.value)
    # The channel was looked at and nothing else was asked of Telegram.
    assert transport.sent == []
    assert transport.grants == []


@pytest.mark.anyio
async def test_a_transport_without_the_explicit_grant_sends_nothing():
    """A client that carries the plain toggle alone is not asked to promote: ``is_admin=True``
    there is every right."""
    transport = _Transport(explicit=False)

    with pytest.raises(AttributeError, match="edit_admin_rights"):
        await _grant(transport)

    assert transport.sent == []
    assert transport.grants == []


@pytest.mark.anyio
async def test_a_transport_without_the_read_back_sends_nothing():
    """No read-back, no grant: a right that cannot be verified is not given."""
    transport = _Transport()
    transport.get_permissions = None  # type: ignore[method-assign]

    with pytest.raises(AttributeError, match="get_permissions"):
        await _grant(transport)

    assert transport.sent == []
    assert transport.grants == []


# --------------------------------------------------------------------------- #
# the installed telethon-cli
# --------------------------------------------------------------------------- #


def test_the_installed_telethon_cli_carries_both_operations():
    """What the gate reads, on the package the suite runs with: ``chats edit-admin`` takes
    every assignable right and ``chats get-permissions`` stands beside it."""
    offered = {c.name: c for c in telethon_cli_registry.discover_public_commands() if c.group == "chats"}

    assert set(CHANNEL_ADMIN_RIGHTS) <= set(offered["edit_admin"].signature.parameters)
    assert "get_permissions" in offered

    require_explicit_admin_grant_support()


@pytest.mark.anyio
@pytest.mark.parametrize(
    "lacking",
    ["chats get-permissions", "chats edit-admin", "chats edit-admin(anonymous=)"],
    ids=["no-read-back", "no-edit-admin", "a-right-it-cannot-take"],
)
async def test_a_telethon_cli_without_the_operations_refuses_before_a_client_is_taken(
    monkeypatch: pytest.MonkeyPatch, lacking: str
):
    """An unsupported operation is an error that names the dependency — never the toggle's
    wider grant — and it comes before any lookup."""
    transport = _Transport()
    pool = _pool(transport)
    _telethon_cli_without(monkeypatch, lacking)

    with pytest.raises(UnsupportedBackendOperationError) as refused:
        await TelegramActionService(pool).set_admin_rights(
            phone=PHONE, chat_id=CHANNEL, user_id=BOT_NAME, rights={"post_messages": True}
        )

    assert "the installed telethon-cli cannot carry an explicit admin grant" in str(refused.value)
    assert f"it offers no {lacking}" in str(refused.value)
    assert pool.get_native_client_by_phone.await_count == 0
    assert transport.sent == []


# --------------------------------------------------------------------------- #
# the transport
# --------------------------------------------------------------------------- #


@pytest.mark.anyio
async def test_the_transport_sends_every_right_by_name_and_never_is_admin():
    client = FakeCliTelethonClient(edit_admin_side_effect=lambda *a, **kw: None)
    session = TelegramTransportSession(client)

    await session.edit_admin_rights("chat", "user", {"post_messages": True}, title="Poster")

    client.edit_admin.assert_awaited_once_with("chat", "user", title="Poster", **_rights("post_messages"))


# --------------------------------------------------------------------------- #
# the command
# --------------------------------------------------------------------------- #


_GRANT = ("--rights", "post-messages", "--phone", PHONE, "--yes")


class TestTheCommand:
    def test_the_command_prints_the_rights_telegram_recorded(self, cli_env):
        pool = _pool(_Transport(held=_admin("other", "post_messages")), cli_env)

        result = _run(cli_env, pool, CHANNEL, BOT_NAME, *_GRANT)

        assert result.exit_code == 0, result.output
        assert result.stdout.splitlines() == [
            f"Admin rights set for {BOT_NAME} in {CHANNEL} (read back from Telegram):",
            *[f"  {name}: {'on' if name == 'post_messages' else 'off'}" for name in CHANNEL_ADMIN_RIGHTS],
            "  Set by Telegram itself, named by no grant: other",
        ]

    def test_a_read_back_that_differs_fails_the_command(self, cli_env):
        pool = _pool(_Transport(held=_admin("post_messages", "delete_messages")), cli_env)

        result = _run(cli_env, pool, CHANNEL, BOT_NAME, *_GRANT)

        assert result.exit_code == 1
        assert result.stdout == ""
        assert "Requested: post_messages." in result.stderr
        assert "Recorded: delete_messages, post_messages." in result.stderr

    def test_an_unsupported_operation_fails_the_command_and_sends_nothing(self, cli_env, monkeypatch):
        transport = _Transport()
        pool = _pool(transport, cli_env)
        _telethon_cli_without(monkeypatch, "chats get-permissions")

        result = _run(cli_env, pool, CHANNEL, BOT_NAME, *_GRANT)

        assert result.exit_code == 1
        assert result.stdout == ""
        assert "it offers no chats get-permissions" in result.stderr
        assert transport.sent == []

    def test_a_channel_that_is_not_the_accounts_own_fails_the_command(self, cli_env):
        transport = _Transport(_channel(creator=False))
        pool = _pool(transport, cli_env)

        result = _run(cli_env, pool, CHANNEL, BOT_NAME, *_GRANT)

        assert result.exit_code == 1
        assert result.stdout == ""
        assert "Nothing was sent" in result.stderr
        assert transport.sent == []

    @pytest.mark.parametrize("answer", ["n", "y"])
    def test_the_grant_waits_for_a_confirmation_that_names_the_right(self, cli_env, answer):
        transport = _Transport()
        pool = _pool(transport, cli_env)

        with patch("builtins.input", return_value=answer):
            result = _run(cli_env, pool, CHANNEL, BOT_NAME, "--rights", "post_messages", "--phone", PHONE)

        asked = f"Grant {BOT_NAME} in {CHANNEL} the right to post_messages alone"
        assert asked in result.stdout
        if answer == "n":
            assert "Aborted." in result.stdout
            assert transport.sent == []
        else:
            assert result.exit_code == 0, result.output
            assert transport.sent == ["edit_admin_rights", "get_permissions"]

    @pytest.mark.parametrize(
        ("value", "flags", "message"),
        [
            (
                "post_message",
                [],
                "not admin rights: post_message; rights are change_info, post_messages, edit_messages, "
                "delete_messages, ban_users, invite_users, pin_messages, add_admins, manage_call, anonymous",
            ),
            ("", [], "name at least one right"),
            (
                "post_messages",
                ["--no-admin"],
                "a whole grant: it cannot go with --no-admin — demote with --no-admin alone",
            ),
        ],
        ids=["a-name-that-is-no-right", "nothing-named", "beside---no-admin"],
    )
    def test_a_list_that_is_no_grant_is_refused_before_anything_opens(self, value, flags, message):
        argv = ["dialogs", "edit-admin", CHANNEL, BOT_NAME, "--rights", value, *flags]
        with (
            patch("tg_agent.cli.commands.dialogs._dispatch") as dispatch,
            patch("tg_agent.cli.commands.dialogs.run_async", new=MagicMock()),
        ):
            # As the terminal renders it (exit 2), and as the command raised it.
            shown = CliRunner().invoke(app, argv)
            raised = CliRunner().invoke(app, argv, standalone_mode=False)

        assert shown.exit_code == 2
        assert f"Invalid value for --rights: {message}" in _flat(shown.output), ascii(shown.output)
        assert raised.exception.message == message  # type: ignore[union-attr]
        dispatch.assert_not_called()


def test_the_rights_ride_parsed_and_the_toggle_alone_stays_what_it_was():
    # Plain doubles: patched as themselves, the async pair would leave a coroutine unawaited.
    with (
        patch("tg_agent.cli.commands.dialogs._dispatch", new=MagicMock()) as dispatch,
        patch("tg_agent.cli.commands.dialogs.run_async", new=MagicMock()),
    ):
        CliRunner().invoke(app, ["dialogs", "edit-admin", "chat", "user", "--rights", "Post-Messages,add_admins"])
        named = dispatch.call_args.args[0]
        CliRunner().invoke(app, ["dialogs", "edit-admin", "chat", "user"])

    assert (named.rights, named.is_admin) == ({"post_messages": True, "add_admins": True}, True)
    assert (dispatch.call_args.args[0].rights, dispatch.call_args.args[0].is_admin) == (None, True)


# --------------------------------------------------------------------------- #
# the request as Telethon builds it
# --------------------------------------------------------------------------- #


def _edit(dispatched: list[Any]) -> functions.channels.EditAdminRequest:
    (request,) = [r for r in dispatched if isinstance(r, functions.channels.EditAdminRequest)]
    return request


@pytest.mark.real_cli_client
def test_the_request_telegram_receives_carries_the_named_rights_alone(cli_env, tmp_path, telethon_cli_spy):
    """A real Telethon client over a fake sender: ``channels.editAdmin`` goes out with
    posting on and nothing else — no flag the route can grant, none it cannot. Telegram
    answers the read-back with ``other`` beside the right, as it did live."""
    dispatched: list[Any] = []
    pool = _live_pool(cli_env, _admin("other", "post_messages"), dispatched, tmp_path, telethon_cli_spy)

    result = _run(cli_env, pool, CHANNEL, BOT_NAME, *_GRANT)

    assert result.exit_code == 0, result.output
    request = _edit(dispatched)
    assert {name: getattr(request.admin_rights, name) for name in CHANNEL_ADMIN_RIGHTS} == _rights("post_messages")
    # Nothing else is on — none of the flags of the newer layers this route cannot grant.
    flags = request.admin_rights.to_dict()
    assert [name for name, value in flags.items() if value and name != "_"] == ["post_messages"]
    # The channel was read as the account's own before the grant, and the record after it.
    kinds = [type(r).__name__ for r in dispatched]
    assert kinds.index("EditAdminRequest") > kinds.index("GetChannelsRequest")
    assert kinds.index("EditAdminRequest") < kinds.index("GetParticipantRequest")
    assert [kind for kind in kinds if not kind.startswith(("Get", "Resolve"))] == ["EditAdminRequest"]
    assert "post_messages: on" in result.stdout
    assert "delete_messages: off" in result.stdout
    assert "Set by Telegram itself, named by no grant: other" in result.stdout


@pytest.mark.real_cli_client
def test_the_plain_toggle_in_the_same_harness_is_every_right(cli_env, tmp_path, telethon_cli_spy):
    """The same client under ``--is-admin``: the default grant the issue keeps out of a
    bot's way — which is what tells the post-only request above apart from it."""
    dispatched: list[Any] = []
    pool = _live_pool(cli_env, _admin(*CHANNEL_ADMIN_RIGHTS), dispatched, tmp_path, telethon_cli_spy)

    result = _run(cli_env, pool, CHANNEL, BOT_NAME, "--phone", PHONE, "--yes")

    assert result.exit_code == 0, result.output
    assert {name: getattr(_edit(dispatched).admin_rights, name) for name in CHANNEL_ADMIN_RIGHTS} == _rights(
        *CHANNEL_ADMIN_RIGHTS
    )
