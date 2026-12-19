"""`dialogs kick`, `dialogs edit-permissions` and a demotion (`dialogs edit-admin --no-admin`)
read whom they are aimed at before any request leaves: a user who is not in the chat is
reported instead of "kicked", and the creator is refused (#2325).

Fake/harness only: no live Telegram. A transport double answers ``get_participant`` with the
record it is told to hold — or ``UserNotParticipantError``, Telegram's answer for a user who was
never in the chat — and records every write; the commands run as the production Typer ``app``
over ``CliRunner`` with a tmp-dir DB through ``cli_env``. One harness drives a real Telethon
client over a fake sender, so the request is asserted as Telethon itself builds it.
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from telethon import TelegramClient, errors, functions, types
from telethon.sessions import MemorySession
from typer.testing import CliRunner

from tg_agent.cli.typer_app import app
from tg_agent.config import TelegramRuntimeConfig
from tg_agent.models import Account
from tg_agent.services.telegram_actions import TelegramActionCreatorError, TelegramActionService
from tg_agent.telegram.backends import TelegramTransportSession
from tg_agent.telegram.client_pool import ClientPool
from tg_shared.auth import TelegramAuth

#: Bare ids as the catalogs keep them.
CREW = 2900000107  # a test supergroup the account created
OWNER, MOD, GUEST = 9100000103, 9000000108, 9000000106  # the account, its moderator, a user who never joined
BASIC = 8000000105  # a legacy small group
PHONE = "+79000000025"
NOW = datetime(2026, 12, 13, 9, 0, tzinfo=timezone.utc)
GROUP, OWNER_NAME, MOD_NAME, GUEST_NAME = "@t2325_crew", "@t2325_owner", "@t2325_mod", "@t2325_guest"
PEER = types.InputPeerChannel(CREW, 7)  # the chat as its name resolves
#: The note the service answers (#2325); the commands print it after the user, with a period.
NOTE = f"is not a member of {GROUP} — nothing to change"

# --------------------------------------------------------------------------- #
# doubles
# --------------------------------------------------------------------------- #


def _member(user_id: int = GUEST) -> types.ChannelParticipant:
    return types.ChannelParticipant(user_id=user_id, date=NOW)


def _admin(user_id: int = MOD) -> types.ChannelParticipantAdmin:
    return types.ChannelParticipantAdmin(
        user_id=user_id, promoted_by=OWNER, date=NOW, admin_rights=types.ChatAdminRights()
    )


def _creator() -> types.ChannelParticipantCreator:
    return types.ChannelParticipantCreator(user_id=OWNER, admin_rights=types.ChatAdminRights())


def _banned(*, left: bool) -> types.ChannelParticipantBanned:
    return types.ChannelParticipantBanned(
        peer=types.PeerUser(GUEST),
        kicked_by=OWNER,
        date=NOW,
        left=left,
        banned_rights=types.ChatBannedRights(until_date=None, send_messages=True),
    )


def _supergroup(*, creator: bool = True, admin: bool = False) -> types.Channel:
    return types.Channel(
        id=CREW,
        title="t2325 crew",
        photo=types.ChatPhotoEmpty(),
        date=NOW,
        access_hash=7,
        megagroup=True,
        creator=creator,
        admin_rights=types.ChatAdminRights() if admin else None,
    )


#: What ``channels.getParticipant`` answers for a user who is not in the chat: never joined, left
#: on their own, banned and gone. Telegram takes a kick, a restriction or a demotion for all
#: three and changes nothing (#2325).
NOT_IN_CHAT: tuple[Any, ...] = (
    errors.UserNotParticipantError(None),
    types.ChannelParticipantLeft(peer=types.PeerUser(GUEST)),
    _banned(left=True),
)
NOT_IN_CHAT_IDS = ["never-joined", "left", "banned-and-gone"]

#: The creator as ``channels.getParticipant`` answers it: to another admin by its record; to the
#: account itself — which it names in its own channel — as a self record that carries no rights,
#: so the chat entity is read as well (#2282's read).
_SELF = types.ChannelParticipantSelf(user_id=OWNER, inviter_id=OWNER, date=NOW)
CREATOR: tuple[tuple[Any, str], ...] = ((_creator(), OWNER_NAME), (_SELF, OWNER_NAME))
CREATOR_IDS = ["another-admin-asks", "the-creator-asks-about-itself"]
#: The same two for a kick, with whether the chat entity was read to tell the self record apart.
KICKED_CREATOR = ((_creator(), OWNER_NAME, False), (_SELF, OWNER_NAME, True))


class _Transport:
    """A client double: an identifier resolves to the peer it names, ``get_entity`` answers the
    chat, ``get_participant`` answers what ``standing`` holds — a participant record, or an
    exception to raise — and every write is recorded under its own name. ``explicit=False``
    leaves the double without the read."""

    def __init__(self, chat: Any = None, *, standing: Any = None, explicit: bool = True):
        self.chat = _supergroup() if chat is None else chat
        self.standing = _member() if standing is None else standing
        self.sent: list[str] = []  # every call that could reach Telegram, by name
        self.reads: list[tuple[Any, Any]] = []
        self.edits: list[dict[str, Any]] = []
        if not explicit:
            self.get_participant = None  # type: ignore[method-assign]

    async def get_input_entity(self, identifier: Any) -> Any:
        name = str(identifier).lstrip("@").lower()
        if name == GROUP.lstrip("@"):
            return PEER
        if name == str(BASIC):
            return types.InputPeerChat(BASIC)
        users = {OWNER_NAME.lstrip("@"): OWNER, MOD_NAME.lstrip("@"): MOD}
        return types.InputPeerUser(users.get(name, GUEST), 5)

    async def get_entity(self, peer: Any) -> Any:
        self.sent.append("get_entity")
        return self.chat

    async def get_participant(self, entity: Any, participant: Any = None) -> Any:
        self.sent.append("get_participant")
        self.reads.append((entity, participant))
        if isinstance(self.standing, BaseException):
            raise self.standing
        return SimpleNamespace(participant=self.standing)

    async def kick_participant(self, entity: Any, user: Any) -> None:
        self.sent.append("kick_participant")
        self.edits.append({"entity": entity, "user": user})

    async def edit_permissions(self, entity: Any, user: Any, until_date: Any = None, **kwargs: Any) -> None:
        self.sent.append("edit_permissions")
        self.edits.append({"entity": entity, "user": user, **kwargs})

    async def edit_admin(self, entity: Any, user: Any, **kwargs: Any) -> None:
        self.sent.append("edit_admin")
        self.edits.append({"entity": entity, "user": user, **kwargs})


def _pool(transport: Any, db: Any = None) -> MagicMock:
    pool = MagicMock()
    pool.clients = {PHONE: object()}
    pool.get_native_client_by_phone = AsyncMock(return_value=(transport, PHONE))
    pool.release_client = AsyncMock()
    pool.disconnect_all = AsyncMock()
    if db is not None:
        pool._db = db
    return pool


async def _account(db: Any) -> None:
    """The account the harness edits with, as the pool's lease path needs it."""
    await db.add_account(Account(phone=PHONE, session_string="s", is_primary=True))


def _live_pool(
    db: Any, in_chat: bool, dispatched: list[Any], tmp_path: Any, telethon_cli_spy: Any
) -> ClientPool:
    """A real ClientPool on ``db``: a real Telethon client over a fake sender, so the RPC guard
    binds as in production and every request is the one Telethon builds. The sender answers the
    two names, the standing of the guest (a member, or — ``in_chat=False`` — Telegram's refusal
    for a user who was never in the chat) and the kick."""
    channel = _supergroup()
    guest = types.User(id=GUEST, access_hash=3, first_name="t2325 guest", username=GUEST_NAME.lstrip("@"))
    client = TelegramClient(MemorySession(), 1, "offline", flood_sleep_threshold=0)

    def answer(request: Any) -> Any:
        if isinstance(request, functions.contacts.ResolveUsernameRequest):
            if request.username == GROUP.lstrip("@"):
                return types.contacts.ResolvedPeer(peer=types.PeerChannel(CREW), chats=[channel], users=[])
            return types.contacts.ResolvedPeer(peer=types.PeerUser(GUEST), chats=[], users=[guest])
        if isinstance(request, functions.channels.GetParticipantRequest):
            if not in_chat:
                raise errors.UserNotParticipantError(request)
            return types.channels.ChannelParticipant(participant=_member(), chats=[channel], users=[guest])
        if isinstance(request, functions.channels.EditBannedRequest):
            return types.Updates(updates=[], chats=[channel], users=[], date=NOW, seq=0)
        raise AssertionError(f"the sender was not told how to answer {type(request).__name__}")

    def send(request: Any, ordered: bool = False) -> Any:
        dispatched.append(request)
        future = asyncio.get_running_loop().create_future()
        try:
            future.set_result(answer(request))
        except errors.RPCError as refused:
            future.set_exception(refused)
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


def _run(db: Any, pool: Any, *argv: str) -> Any:
    """``dialogs <argv…>`` over the production app; one DB for every call of a test."""

    async def _init_pool(config: Any, database: Any, **_kwargs: Any) -> Any:
        return TelegramAuth(0, ""), pool

    with (
        patch.object(db, "close", new=AsyncMock()),
        patch("tg_agent.cli.commands.dialogs.runtime.init_pool", side_effect=_init_pool),
    ):
        return CliRunner().invoke(app, ["dialogs", *argv])


async def _kick(transport: _Transport, *, user: str = GUEST_NAME) -> Any:
    return await TelegramActionService(_pool(transport)).kick_participant(
        phone=PHONE, chat_id=GROUP, user_id=user
    )


async def _restrict(transport: _Transport) -> Any:
    return await TelegramActionService(_pool(transport)).edit_permissions(
        phone=PHONE, chat_id=GROUP, user_id=GUEST_NAME, send_messages=False
    )


async def _toggle(transport: _Transport, *, user: str = GUEST_NAME, is_admin: bool = False) -> Any:
    return await TelegramActionService(_pool(transport)).edit_admin(
        phone=PHONE, chat_id=GROUP, user_id=user, is_admin=is_admin
    )


# --------------------------------------------------------------------------- #
# kick
# --------------------------------------------------------------------------- #


@pytest.mark.anyio
@pytest.mark.parametrize("standing", NOT_IN_CHAT, ids=NOT_IN_CHAT_IDS)
async def test_a_user_who_is_not_in_the_chat_is_not_kicked(standing: Any):
    """Telegram answers a kick of a user who was never in the chat, who left, or who is banned
    and gone — with two ``EditBannedRequest`` it takes and nothing changed. The standing is read
    first; the answer is the note the caller shows in place of its success line."""
    transport = _Transport(standing=standing)

    result = await _kick(transport)

    assert (result.phone, result.note) == (PHONE, NOTE)
    assert transport.reads == [(PEER, types.InputPeerUser(GUEST, 5))]
    assert transport.sent == ["get_participant"]
    assert transport.edits == []


@pytest.mark.anyio
@pytest.mark.parametrize(
    "standing",
    [_member(), _banned(left=False)],
    ids=["a-member", "a-restricted-member"],
)
async def test_a_member_is_kicked_after_the_read(standing: Any):
    """A member — restricted or not — is kicked, and only once the record said so."""
    transport = _Transport(standing=standing)

    result = await _kick(transport)

    assert result.note is None
    assert transport.sent == ["get_participant", "kick_participant"]
    assert transport.edits == [{"entity": PEER, "user": types.InputPeerUser(GUEST, 5)}]


@pytest.mark.anyio
@pytest.mark.parametrize(("standing", "user", "entity_read"), KICKED_CREATOR, ids=CREATOR_IDS)
async def test_the_creator_is_not_kicked(standing: Any, user: str, entity_read: bool):
    """The one user no kick can remove. The account asking about itself gets a record that
    carries no rights of its own, so the chat entity is read the way a grant is judged (#2282)."""
    transport = _Transport(standing=standing)

    with pytest.raises(TelegramActionCreatorError) as refused:
        await _kick(transport, user=user)

    assert str(refused.value) == (
        f"{user} is the creator of {GROUP} — a creator cannot be kicked. Nothing was sent."
    )
    assert transport.sent == (["get_participant", "get_entity"] if entity_read else ["get_participant"])
    assert transport.edits == []


@pytest.mark.anyio
async def test_the_account_asking_about_itself_as_a_plain_member_is_kicked():
    """The same self record in a chat the account did not create is a member like any other."""
    transport = _Transport(_supergroup(creator=False), standing=_SELF)

    result = await _kick(transport, user=OWNER_NAME)

    assert result.note is None
    assert transport.sent == ["get_participant", "get_entity", "kick_participant"]


@pytest.mark.anyio
async def test_a_transport_without_the_read_sends_nothing():
    """No standing to read, no kick: a client that cannot judge the target is not asked to edit it."""
    transport = _Transport(explicit=False)

    with pytest.raises(AttributeError, match="get_participant"):
        await _kick(transport)

    assert transport.sent == []
    assert transport.edits == []


@pytest.mark.anyio
async def test_a_basic_group_is_not_asked():
    """``channels.getParticipant`` serves channels and supergroups alone (#2154): a basic group
    has no standing to ask, and the kick goes out as it did."""
    transport = _Transport()
    service = TelegramActionService(_pool(transport))

    await service.kick_participant(phone=PHONE, chat_id=str(BASIC), user_id=GUEST_NAME)

    assert transport.sent == ["kick_participant"]
    assert transport.reads == []


@pytest.mark.anyio
async def test_an_account_shut_out_of_the_chat_is_an_error_not_a_missing_member():
    """``ChannelPrivateError`` is the account's own lack of access: it says nothing about the
    target, so it is no verdict of the user's and no kick."""
    transport = _Transport(standing=errors.ChannelPrivateError(None))

    with pytest.raises(errors.ChannelPrivateError):
        await _kick(transport)

    assert transport.sent == ["get_participant"]
    assert transport.edits == []


# --------------------------------------------------------------------------- #
# edit-permissions
# --------------------------------------------------------------------------- #


@pytest.mark.anyio
@pytest.mark.parametrize("standing", NOT_IN_CHAT, ids=NOT_IN_CHAT_IDS)
async def test_the_permissions_of_a_user_who_is_not_in_the_chat_are_not_edited(standing: Any):
    """One ``EditBannedRequest`` for a user who is not in the chat was taken and changed nothing
    — the restriction is not sent."""
    transport = _Transport(standing=standing)

    result = await _restrict(transport)

    assert result.note == NOTE
    assert transport.sent == ["get_participant"]
    assert transport.edits == []


@pytest.mark.anyio
@pytest.mark.parametrize(("standing", "user"), CREATOR, ids=CREATOR_IDS)
async def test_the_creator_is_not_restricted(standing: Any, user: str):
    transport = _Transport(standing=standing)

    with pytest.raises(TelegramActionCreatorError) as refused:
        await TelegramActionService(_pool(transport)).edit_permissions(
            phone=PHONE, chat_id=GROUP, user_id=user, send_messages=False
        )

    assert str(refused.value) == (
        f"{user} is the creator of {GROUP} — a creator's permissions cannot be changed. Nothing was sent."
    )
    assert transport.edits == []


@pytest.mark.anyio
async def test_a_member_is_restricted_after_the_read():
    transport = _Transport()

    result = await _restrict(transport)

    assert result.note is None
    assert transport.sent == ["get_participant", "edit_permissions"]
    assert transport.edits[-1] == {"entity": PEER, "user": types.InputPeerUser(GUEST, 5), "send_messages": False}


# --------------------------------------------------------------------------- #
# edit-admin
# --------------------------------------------------------------------------- #


@pytest.mark.anyio
@pytest.mark.parametrize("standing", NOT_IN_CHAT, ids=NOT_IN_CHAT_IDS)
async def test_a_user_who_is_not_in_the_chat_is_not_demoted(standing: Any):
    """``EditAdminRequest`` for a user who is not in the chat was taken and changed nothing —
    the demotion is not sent."""
    transport = _Transport(standing=standing)

    result = await _toggle(transport)

    assert result.note == NOTE
    assert transport.sent == ["get_participant"]
    assert transport.edits == []


@pytest.mark.anyio
@pytest.mark.parametrize(("standing", "user"), CREATOR, ids=CREATOR_IDS)
async def test_the_creator_is_not_demoted(standing: Any, user: str):
    """The owner of the channel answered "Admin rights updated" to a demotion nothing can carry out."""
    transport = _Transport(standing=standing)

    with pytest.raises(TelegramActionCreatorError) as refused:
        await _toggle(transport, user=user)

    assert str(refused.value) == (
        f"{user} is the creator of {GROUP} — a creator cannot be demoted. Nothing was sent."
    )
    assert transport.edits == []


@pytest.mark.anyio
async def test_a_member_who_is_no_admin_is_not_demoted():
    """A plain member holds no admin rights: there is nothing to take away."""
    transport = _Transport()

    result = await _toggle(transport)

    assert result.note == f"is not an admin in {GROUP} — nothing to demote"
    assert transport.sent == ["get_participant"]
    assert transport.edits == []


@pytest.mark.anyio
async def test_an_admin_is_demoted_after_the_read():
    transport = _Transport(standing=_admin())

    result = await _toggle(transport, user=MOD_NAME)

    assert result.note is None
    assert transport.sent == ["get_participant", "edit_admin"]
    assert transport.edits[-1] == {"entity": PEER, "user": types.InputPeerUser(MOD, 5), "is_admin": False}


@pytest.mark.anyio
async def test_the_account_asking_about_itself_as_an_admin_is_demoted():
    """The self record in a chat the account administers but did not create: an admin, and an
    admin may drop its own rights."""
    transport = _Transport(_supergroup(creator=False, admin=True), standing=_SELF)

    result = await _toggle(transport, user=OWNER_NAME)

    assert result.note is None
    assert transport.sent == ["get_participant", "get_entity", "edit_admin"]


@pytest.mark.anyio
async def test_a_promotion_is_not_read_first():
    """A broadcast channel takes an admin who is not a member: Telegram adds them. The read
    judges the edits that need a member to act on alone."""
    transport = _Transport(standing=errors.UserNotParticipantError(None))

    result = await _toggle(transport, is_admin=True)

    assert result.note is None
    assert transport.sent == ["edit_admin"]
    assert transport.reads == []


# --------------------------------------------------------------------------- #
# the transport
# --------------------------------------------------------------------------- #


@pytest.mark.anyio
async def test_the_transport_asks_for_the_user_it_is_named():
    """The one ``channels.getParticipant`` site (#2154) takes the user it is asked about; with
    none it still asks for the account itself."""
    channel, user = types.InputPeerChannel(CREW, 7), types.InputPeerUser(GUEST, 5)

    class _Client:
        def __init__(self) -> None:
            self.requests: list[Any] = []

        async def __call__(self, request: Any) -> Any:
            self.requests.append(request)
            return types.channels.ChannelParticipant(participant=_member(), chats=[], users=[])

    client = _Client()
    session = TelegramTransportSession(client, disconnect_on_close=False)

    await session.get_participant(channel, user)
    await session.get_participant(channel)

    assert [(r.channel, r.participant) for r in client.requests] == [
        (channel, user),
        (channel, types.InputPeerSelf()),
    ]


# --------------------------------------------------------------------------- #
# the commands
# --------------------------------------------------------------------------- #

_PIN = ("--phone", PHONE, "--yes")


class TestTheKick:
    def test_a_user_who_is_not_in_the_chat_is_reported_and_nothing_is_sent(self, cli_env):
        transport = _Transport(standing=errors.UserNotParticipantError(None))

        result = _run(cli_env, _pool(transport, cli_env), "kick", GROUP, GUEST_NAME, *_PIN)

        assert (result.exit_code, result.stderr) == (0, "")
        assert result.stdout.splitlines() == [f"{GUEST_NAME} {NOTE}."]
        assert transport.sent == ["get_participant"]

    def test_the_creator_is_refused_before_any_request(self, cli_env):
        transport = _Transport(standing=types.ChannelParticipantSelf(user_id=OWNER, inviter_id=OWNER, date=NOW))

        result = _run(cli_env, _pool(transport, cli_env), "kick", GROUP, OWNER_NAME, *_PIN)

        assert (result.exit_code, result.stdout) == (1, "")
        assert result.stderr.strip() == (
            f"Error kicking participant: {OWNER_NAME} is the creator of {GROUP} — a creator cannot be kicked. "
            "Nothing was sent."
        )
        assert transport.edits == []

    def test_a_member_is_kicked_as_before(self, cli_env):
        transport = _Transport()

        result = _run(cli_env, _pool(transport, cli_env), "kick", GROUP, GUEST_NAME, *_PIN)

        assert (result.exit_code, result.stderr) == (0, "")
        assert result.stdout.splitlines() == [f"{GUEST_NAME} kicked from {GROUP}."]
        assert transport.sent == ["get_participant", "kick_participant"]

    def test_a_kick_that_is_not_confirmed_reads_nothing(self, cli_env):
        transport = _Transport()

        with patch("builtins.input", return_value="n"):
            result = _run(cli_env, _pool(transport, cli_env), "kick", GROUP, GUEST_NAME, "--phone", PHONE)

        assert f"Kick {GUEST_NAME} from {GROUP}" in result.stdout
        assert "Aborted." in result.stdout
        assert transport.sent == []


class TestThePermissions:
    def test_a_user_who_is_not_in_the_chat_is_reported_and_nothing_is_sent(self, cli_env):
        transport = _Transport(standing=errors.UserNotParticipantError(None))

        result = _run(
            cli_env, _pool(transport, cli_env), "edit-permissions", GROUP, GUEST_NAME,
            "--send-messages", "false", *_PIN,
        )

        assert (result.exit_code, result.stderr) == (0, "")
        assert result.stdout.splitlines() == [f"{GUEST_NAME} {NOTE}."]
        assert transport.sent == ["get_participant"]

    def test_the_creator_is_refused_before_any_request(self, cli_env):
        transport = _Transport(standing=_creator())

        result = _run(
            cli_env, _pool(transport, cli_env), "edit-permissions", GROUP, OWNER_NAME,
            "--send-messages", "false", *_PIN,
        )

        assert (result.exit_code, result.stdout) == (1, "")
        assert result.stderr.strip() == (
            f"Error editing permissions: {OWNER_NAME} is the creator of {GROUP} — a creator's permissions cannot "
            "be changed. Nothing was sent."
        )
        assert transport.edits == []

    def test_a_member_is_restricted_as_before(self, cli_env):
        transport = _Transport()

        result = _run(
            cli_env, _pool(transport, cli_env), "edit-permissions", GROUP, GUEST_NAME,
            "--send-messages", "false", *_PIN,
        )

        assert (result.exit_code, result.stderr) == (0, "")
        assert result.stdout.splitlines() == [f"Permissions updated for {GUEST_NAME}."]
        assert transport.sent == ["get_participant", "edit_permissions"]


class TestTheDemotion:
    def test_a_user_who_is_not_in_the_chat_is_reported_and_nothing_is_sent(self, cli_env):
        transport = _Transport(standing=errors.UserNotParticipantError(None))

        result = _run(cli_env, _pool(transport, cli_env), "edit-admin", GROUP, GUEST_NAME, "--no-admin", *_PIN)

        assert (result.exit_code, result.stderr) == (0, "")
        assert result.stdout.splitlines() == [f"{GUEST_NAME} {NOTE}."]
        assert transport.sent == ["get_participant"]

    def test_the_creator_is_refused_before_any_request(self, cli_env):
        transport = _Transport(standing=types.ChannelParticipantSelf(user_id=OWNER, inviter_id=OWNER, date=NOW))

        result = _run(cli_env, _pool(transport, cli_env), "edit-admin", GROUP, OWNER_NAME, "--no-admin", *_PIN)

        assert (result.exit_code, result.stdout) == (1, "")
        assert result.stderr.strip() == (
            f"Error editing admin: {OWNER_NAME} is the creator of {GROUP} — a creator cannot be demoted. "
            "Nothing was sent."
        )
        assert transport.edits == []

    def test_a_member_who_is_no_admin_is_reported(self, cli_env):
        transport = _Transport()

        result = _run(cli_env, _pool(transport, cli_env), "edit-admin", GROUP, GUEST_NAME, "--no-admin", *_PIN)

        assert (result.exit_code, result.stderr) == (0, "")
        assert result.stdout.splitlines() == [f"{GUEST_NAME} is not an admin in {GROUP} — nothing to demote."]
        assert transport.sent == ["get_participant"]

    def test_an_admin_is_demoted_as_before(self, cli_env):
        transport = _Transport(standing=_admin())

        result = _run(cli_env, _pool(transport, cli_env), "edit-admin", GROUP, MOD_NAME, "--no-admin", *_PIN)

        assert (result.exit_code, result.stderr) == (0, "")
        assert result.stdout.splitlines() == [f"Admin rights updated for {MOD_NAME}."]
        assert transport.sent == ["get_participant", "edit_admin"]

    def test_a_promotion_is_not_read_first(self, cli_env):
        """A broadcast channel takes an admin who is not a member (#2325's scope: the read judges
        the edits that need a member)."""
        transport = _Transport(standing=errors.UserNotParticipantError(None))

        result = _run(cli_env, _pool(transport, cli_env), "edit-admin", GROUP, GUEST_NAME, "--is-admin", *_PIN)

        assert (result.exit_code, result.stderr) == (0, "")
        assert result.stdout.splitlines() == [f"Admin rights updated for {GUEST_NAME}."]
        assert transport.sent == ["edit_admin"]


# --------------------------------------------------------------------------- #
# the request as Telethon builds it
# --------------------------------------------------------------------------- #


def _kinds(dispatched: list[Any]) -> list[str]:
    return [type(r).__name__ for r in dispatched]


@pytest.mark.real_cli_client
def test_the_kick_reads_the_member_before_its_ban(cli_env, tmp_path, telethon_cli_spy):
    """A real Telethon client over a fake sender: one ``channels.getParticipant`` for the user
    goes out first, with the channel and the user as Telethon resolves them; only then the ban
    and the unban that are a kick."""
    dispatched: list[Any] = []
    pool = _live_pool(cli_env, True, dispatched, tmp_path, telethon_cli_spy)

    result = _run(cli_env, pool, "kick", GROUP, GUEST_NAME, *_PIN)

    assert result.exit_code == 0, result.output
    assert result.stdout.splitlines() == [f"{GUEST_NAME} kicked from {GROUP}."]
    (read,) = [r for r in dispatched if isinstance(r, functions.channels.GetParticipantRequest)]
    assert isinstance(read.channel, types.InputChannel) and read.channel.channel_id == CREW
    assert read.participant == types.InputPeerUser(GUEST, 3)
    kinds = _kinds(dispatched)
    assert kinds == [
        "ResolveUsernameRequest", "ResolveUsernameRequest",
        "GetParticipantRequest", "EditBannedRequest", "EditBannedRequest",
    ]


@pytest.mark.real_cli_client
def test_no_ban_leaves_for_a_user_who_is_not_in_the_chat(cli_env, tmp_path, telethon_cli_spy):
    """Telegram's own refusal of the read is the command's answer: the note on stdout, exit 0,
    and no ``EditBannedRequest`` at all — the two the issue saw for a user who never joined."""
    dispatched: list[Any] = []
    pool = _live_pool(cli_env, False, dispatched, tmp_path, telethon_cli_spy)

    result = _run(cli_env, pool, "kick", GROUP, GUEST_NAME, *_PIN)

    assert (result.exit_code, result.stderr) == (0, ""), result.output
    assert result.stdout.splitlines() == [f"{GUEST_NAME} {NOTE}."]
    kinds = _kinds(dispatched)
    assert "GetParticipantRequest" in kinds
    assert kinds == [kind for kind in kinds if kind != "EditBannedRequest"]
