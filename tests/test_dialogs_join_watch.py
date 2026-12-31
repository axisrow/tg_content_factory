"""`dialogs join` watches the chat it just joined, and the journal keeps the verdict (#2154).

Fake/harness only: no live Telegram. A transport double resolves every identifier to
one peer, joins and answers ``channels.getParticipant`` as told; a watch client plays a
script of chat messages inside the command's own event loop; the commands run as the
production Typer ``app`` over ``CliRunner`` with a tmp-dir DB through ``cli_env``.
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from telethon import errors, types
from telethon.errors import InviteRequestSentError
from telethon.tl.functions.channels import GetParticipantRequest
from telethon.tl.functions.messages import CheckChatInviteRequest
from telethon.tl.types import PeerChannel, PeerUser
from telethon.tl.types.channels import ChannelParticipant
from telethon_floodgate import TelegramRateLimitGate
from typer.testing import CliRunner

from tests.agent_tools_helpers import _get_tool_handlers, _text
from tg_agent.cli.commands import dialogs as dialogs_cmd
from tg_agent.cli.typer_app import app
from tg_agent.models import Channel
from tg_agent.parsers import bare_channel_id
from tg_agent.services.join_watch import _JOIN_HEADROOM_SEC, PreJoinWindow
from tg_agent.services.telegram_actions import TelegramActionService
from tg_agent.telegram import incoming_wait
from tg_agent.telegram.backends import TelegramTransportSession
from tg_agent.telegram.relay import RelayRemoteError

#: Bare ids as the catalogs keep them; the journal stores each one as ``-100<bare>``.
CLUB = 2000000001  # a public supergroup with an anti-bot
NEWS = 2000000002  # a channel
CLOSED = 2000000003  # a private supergroup
WAITS = 2000000004  # a supergroup whose join request still waits for an admin
FORUM, OLDER, LIFTED, PENDING = 2000000005, 2000000006, 2000000007, 2000000008  # four more joined chats
NEWS2 = 2000000009  # a supergroup whose request was approved where the queue never looked
PRESSED = 2000000010  # a supergroup whose challenge button was pressed automatically (#2297)
#: A basic group: its id carries no ``-100`` marker — `channels.getParticipant` does not serve it.
BASIC_GROUP = -987654321
PHONE, OTHER = "+7001", "+7999"
ME = 9101  # the joining account's own user id
KEEPER, CHATTER = 9201, 9202  # two bots of CLUB: the anti-bot, and one that posts levels
#: Fixed stamps of the seeded rows, oldest first — in the past, so a row written now is newer.
NOW = datetime(2026, 12, 5, 5, 0, tzinfo=timezone.utc)
T1 = datetime(2026, 12, 5, 6, 0, tzinfo=timezone.utc)
WATCH_FIELDS = ("sender_id", "is_bot", "has_buttons", "mentioned")


def _mark(bare: int) -> int:
    return int(f"-100{bare}")


def _at(hour: int) -> datetime:
    """A stamp on the fixed day of the seeded rows."""
    return datetime(2026, 12, 5, hour, tzinfo=timezone.utc)


def _ago(**kwargs) -> datetime:
    return datetime.now(timezone.utc) - timedelta(**kwargs)


# --------------------------------------------------------------------------- #
# doubles
# --------------------------------------------------------------------------- #


def _bot(user_id: int, username: str) -> SimpleNamespace:
    return SimpleNamespace(id=user_id, bot=True, username=username, first_name="Bot", last_name=None)


def _person(user_id: int, first_name: str = "Ann") -> SimpleNamespace:
    return SimpleNamespace(id=user_id, bot=False, username=None, first_name=first_name, last_name=None)


def _message(message_id: int, text: str = "", *, sender=None, buttons=False, mentioned=False,
             chat: int = CLUB) -> SimpleNamespace:
    """A chat message as ``events.NewMessage`` hands it over: the author's entity, the
    mention flag, the inline keyboard."""
    return SimpleNamespace(
        chat_id=_mark(chat),
        chat=SimpleNamespace(title="Club"),
        message=SimpleNamespace(
            out=False, id=message_id, text=text, action=None, date=NOW, sender=sender,
            sender_id=None if sender is None else sender.id, mentioned=mentioned,
            reply_markup=types.ReplyInlineMarkup(rows=[types.KeyboardInlineButtonRow(buttons=[])])
            if buttons else None,
            reply_to=None,
        ),
    )


def _challenge(message_id: int = 501, *, chat: int = CLUB) -> SimpleNamespace:
    """What an anti-bot posts at a newcomer: the name mention and the button in one message."""
    return _message(
        message_id, "Ann, press the button to confirm you are not a bot",
        sender=_bot(KEEPER, "keeper_bot"), buttons=True, mentioned=True, chat=chat,
    )


def _push(message_id: int = 20, text: str = "x", **fields) -> dict:
    """A ``wait.message`` push of a session owner on this build, without its ``push`` key."""
    return {
        "phone": PHONE, "chat_id": _mark(CLUB), "chat_title": "Club", "message_id": message_id,
        "sender_name": "@keeper_bot", "text": text, "date": NOW.isoformat(),
        "sender_id": KEEPER, "is_bot": True, "has_buttons": True, "mentioned": False, **fields,
    }


def _old_push() -> dict:
    """The same push from a session owner that predates the watch fields (#2165)."""
    record = _push()
    for field in WATCH_FIELDS:
        del record[field]
    return record


def _banned(*, left: bool = False) -> types.ChannelParticipantBanned:
    return types.ChannelParticipantBanned(
        peer=types.PeerUser(ME), kicked_by=1, date=NOW, left=left,
        banned_rights=types.ChatBannedRights(until_date=None, send_messages=True),
    )


class _Transport:
    """A client double: an identifier resolves to the peer it names; ``join_channel``
    joins, and ``get_participant`` answers what ``standing`` (or ``answers``) holds for
    the chat — a participant record, or an exception to raise."""

    def __init__(self, standing: Any = None, *, answers: dict | None = None, outcome: BaseException | None = None,
                 joined_chats: tuple = (CLUB,), invite_updates: tuple = (), invite_answer: Any = None):
        self.standing = standing or types.ChannelParticipantSelf(user_id=ME, inviter_id=ME, date=NOW)
        self.answers = answers or {}
        self.outcome = outcome
        self.joined_chats = joined_chats
        #: The live invite answer (#2448): ``chats`` empty, the joined chat named by the
        #: peer of the service message about the join in ``updates``.
        self.invite_updates = invite_updates
        #: What ``check_chat_invite`` answers for a link (#2165): the answer object, or an
        #: exception to raise — a ChatInviteAlready's chat when the account is in already.
        self.invite_answer = invite_answer
        self.invite_requests: list[str] = []
        self.status_requests: list[tuple[int, Any]] = []

    async def get_input_entity(self, identifier):
        if str(identifier).lstrip("-").isdigit():
            return PeerChannel(bare_channel_id(int(identifier)))
        return PeerChannel(CLUB)

    async def get_entity(self, identifier):
        return PeerChannel(CLUB)

    async def join_channel(self, entity):
        if self.outcome is not None:
            raise self.outcome

    async def import_chat_invite(self, invite):
        if self.outcome is not None:
            raise self.outcome
        if self.invite_updates:
            return SimpleNamespace(
                chats=[],
                updates=[
                    SimpleNamespace(message=SimpleNamespace(peer_id=peer))
                    for peer in self.invite_updates
                ],
            )
        return SimpleNamespace(chats=[PeerChannel(chat) for chat in self.joined_chats])

    async def check_chat_invite(self, invite_hash):
        self.invite_requests.append(invite_hash)
        if isinstance(self.invite_answer, BaseException):
            raise self.invite_answer
        return self.invite_answer

    async def get_participant(self, entity, participant=None):
        self.status_requests.append((entity.channel_id, participant))
        answer = self.answers.get(entity.channel_id, self.standing)
        if isinstance(answer, BaseException):
            raise answer
        return SimpleNamespace(participant=answer)


class _WatchClient:
    """The account's own connection (no daemon): the watch attaches its handler here, and
    ``script`` — ``(delay, event)`` pairs — plays itself in the command's event loop."""

    def __init__(self, *script: tuple[float, Any]):
        self.script = script
        self.handlers: list = []

    def add_event_handler(self, callback, event=None):
        self.handlers.append(callback)
        loop = asyncio.get_running_loop()
        for delay, incoming in self.script:
            loop.call_later(delay, self._deliver, callback, incoming)

    @staticmethod
    def _deliver(callback, incoming) -> None:
        # The recv loop awaits handlers: calling it here would only start the coroutine.
        asyncio.get_running_loop().create_task(callback(incoming))

    def fire(self, incoming) -> int:
        """An event of the account right now, outside the script — delivered to every
        attached handler. How many that were: none, and it is lost as on a client
        nobody listens to."""
        for callback in tuple(self.handlers):
            self._deliver(callback, incoming)
        return len(self.handlers)

    def remove_event_handler(self, callback, event=None):
        if callback in self.handlers:
            self.handlers.remove(callback)


class _FakeRelay:
    """A session owner over the relay: records the ``wait.messages`` op and plays its
    pushes ``delay`` seconds after the subscription, or answers ``fail``; with
    ``close_after`` its listening window ends that long after the subscription."""

    def __init__(self, records=(), *, delay: float = 0.0, fail: BaseException | None = None,
                 close_after: float | None = None):
        self.records = list(records)
        self.delay = delay
        self.fail = fail
        self.close_after = close_after
        self.calls: list[tuple[str, dict]] = []
        self.dropped = 0  # messages that came while nobody was subscribed
        # The subscription registers ``on_push`` before it calls the op: set by then.
        self.push_handler = None

    def on_push(self, handler) -> None:
        self.push_handler = handler

    async def call(self, op, **fields):
        self.calls.append((op, fields))
        if self.fail is not None:
            raise self.fail
        loop = asyncio.get_running_loop()
        for index, record in enumerate(self.records):
            loop.call_later(self.delay + 0.02 * index, self._push, record)
        if self.close_after is not None:
            await asyncio.sleep(self.close_after)
            return {"listened": True}
        await asyncio.sleep(30)  # the owner keeps the op until the CLI's window ends

    def _push(self, record) -> None:
        assert self.push_handler is not None  # registered by ``on_push`` before the op is called
        self.push_handler({"push": "wait.message", **record})

    async def invoke(self) -> None:
        """A Telegram request leaves for the owner: the transport hands its frame over on
        the next turn of the loop, as the real one does from a task of its own."""
        await asyncio.sleep(0)
        self.calls.append(("invoke", {}))

    def push_now(self, record) -> bool:
        """A message of the account right now, outside the script: pushed to the
        subscriber if one is listening — an owner nobody subscribed drops it, as the
        live one did before the subscription opened."""
        if self.push_handler is None:
            self.dropped += 1
            return False
        self.push_handler({"push": "wait.message", **record})
        return True


def _pool(transport, *, client=None, relay=None, phones=(PHONE, OTHER), db=None) -> MagicMock:
    pool = MagicMock()
    pool.clients = {phone: object() for phone in phones}
    if PHONE in pool.clients:
        pool.clients[PHONE] = client if client is not None else object()
    pool.relay = relay
    pool.get_native_client_by_phone = AsyncMock(return_value=(transport, PHONE))
    pool.release_client = AsyncMock()
    pool.disconnect_all = AsyncMock()
    pool.remember_channel_phone = AsyncMock()
    if db is not None:
        pool._db = db  # the dialog cache a join clears is this store's
    return pool


async def _rows(db, phone=PHONE) -> list[dict]:
    """The account's journal rows, oldest first."""
    cur = await db.repos.join_log._db.execute(
        "SELECT id, event, chat_id, target, bot_username, delay_sec, watched_sec, message_id, text,"
        " approves_request FROM join_log WHERE phone = ? ORDER BY id",
        (phone,),
    )
    return [dict(row) for row in await cur.fetchall()]


def _journaled(db, phone=PHONE) -> list[dict]:
    return asyncio.run(_rows(db, phone))


def _last_line(result) -> str:
    return result.stdout.strip().splitlines()[-1]


def _run(cli_env, transport, *argv, script=(), relay=None, client=None):
    """``dialogs join …`` over the production app; one DB for every call of a test.
    ``client`` is the account's own connection when a test drives it by hand."""
    pool = _pool(
        transport, client=client if client is not None else _WatchClient(*script), relay=relay, db=cli_env
    )

    async def _init_pool(config, db, **_kwargs):
        from tg_shared.auth import TelegramAuth

        return TelegramAuth(0, ""), pool

    with patch.object(cli_env, "close", new=AsyncMock()), patch(
        "tg_agent.cli.commands.dialogs.runtime.init_pool", side_effect=_init_pool
    ):
        return CliRunner().invoke(app, ["dialogs", "join", *argv]), transport


def _status(cli_env, *argv, transport=None, phones=(PHONE, OTHER), pools=None):
    """``dialogs join-status …``; a pool stands behind ``--refresh`` only (``pools`` takes it)."""
    pool = _pool(transport or _Transport(), phones=phones)

    async def _init_pool(config, db, **_kwargs):
        from tg_shared.auth import TelegramAuth

        return TelegramAuth(0, ""), pool

    with patch.object(cli_env, "close", new=AsyncMock()), patch(
        "tg_agent.cli.commands.dialogs.runtime.init_pool", side_effect=_init_pool
    ) as init_pool:
        result = CliRunner().invoke(app, ["dialogs", "join-status", *argv])
    if pools is not None:
        pools.append(pool)
    return result, init_pool


async def _seed(db, chat_id, event, at=None, *, phone=PHONE, **fields) -> None:
    """One journal event of ``phone``'s; ``chat_id`` is a bare id."""
    await db.repos.join_log.record(
        phone=phone, chat_id=None if chat_id is None else _mark(chat_id), event=event, at=at, **fields
    )


def _seeded(cli_env, *events) -> None:
    """``(chat, event, fields)`` triples, oldest first."""
    for chat_id, event, *rest in events:
        asyncio.run(_seed(cli_env, chat_id, event, **(rest[0] if rest else {})))


# --------------------------------------------------------------------------- #
# the incoming record
# --------------------------------------------------------------------------- #


async def test_a_real_message_is_told_apart_as_a_bot_s_with_buttons_and_a_mention():
    """A real ``Message`` finished the way ``events.NewMessage`` finishes it (its author
    and chat looked up among the update's entities): the record carries what the
    challenge detection reads."""
    from telethon import TelegramClient, utils

    from tg_shared.sessions import FreshEntityStringSession

    client = TelegramClient(FreshEntityStringSession(), api_id=1, api_hash="0")
    client._mb_entity_cache.set_self_user(ME, bot=False, hash=1)
    keeper = types.User(id=KEEPER, bot=True, access_hash=5, first_name="Keeper", username="keeper_bot")
    club = types.Channel(id=CLUB, access_hash=9, title="Club", photo=types.ChatPhotoEmpty(), date=NOW,
                         megagroup=True)
    # The TL class and Telethon's custom Message in one object (pyright sees the stub only).
    message: Any = types.Message(
        id=501, peer_id=types.PeerChannel(CLUB), date=NOW, from_id=types.PeerUser(KEEPER),
        message="Ann, press the button", mentioned=True,
        entities=[types.MessageEntityMentionName(offset=0, length=3, user_id=ME)],
        reply_markup=types.ReplyInlineMarkup(rows=[types.KeyboardInlineButtonRow(buttons=[])]),
    )
    message._finish_init(client, {utils.get_peer_id(keeper): keeper, utils.get_peer_id(club): club}, None)

    record = incoming_wait.normalize_incoming(
        PHONE, SimpleNamespace(chat_id=message.chat_id, chat=message.chat, message=message)
    )
    assert record is not None

    assert (record.sender_id, record.is_bot, record.has_buttons, record.mentioned) == (KEEPER, True, True, True)
    # Telethon renders the text with its entities: the name mention stays visible in it.
    assert (record.sender_name, record.message_id) == ("@keeper_bot", 501)
    assert record.text == f"[Ann](tg://user?id={ME}), press the button"
    # The push of a session owner carries the watch fields to a subscriber that asked
    # for them alone: a CLI on an older build reads exactly the first seven keys.
    assert record.as_item(watch_fields=True)["is_bot"] is True
    assert list(record.as_item()) == [
        "phone", "chat_id", "chat_title", "message_id", "sender_name", "text", "date",
    ]


def test_a_person_s_message_is_no_bot_s():
    record = incoming_wait.normalize_incoming(PHONE, _message(7, "hi", sender=_person(5)))
    assert record is not None

    assert (record.sender_id, record.is_bot, record.has_buttons, record.mentioned) == (5, False, False, False)


def test_a_message_without_an_author_entity_is_no_bot_s_either():
    """An anonymous post names no author: not a bot's message, and no reason to call the
    whole window blind — that is a record of an older session owner alone."""
    record = incoming_wait.normalize_incoming(PHONE, _message(9, "a post as the chat itself"))
    assert record is not None

    assert (record.sender_id, record.is_bot, record.has_buttons) == (None, None, False)
    assert record.blind is False


def test_a_record_of_an_older_session_owner_loads_and_says_it_cannot_tell_a_bot():
    """The pushes carry what the owner's build knows. A record without the watch fields
    still loads (``messages wait`` keeps working) and is never read as "not a bot"."""

    async def scenario():
        queue: asyncio.Queue = asyncio.Queue()
        queue.put_nowait(_old_push())
        return await incoming_wait.collect_window(queue, seconds=0.01)

    (_, record), = asyncio.run(scenario())

    assert record.blind and record.is_bot is None
    assert incoming_wait.build_burst([_old_push()]).message_count == 1


# --------------------------------------------------------------------------- #
# the window
# --------------------------------------------------------------------------- #


def test_the_window_keeps_collecting_after_the_first_message():
    """Unlike a burst, the first message does not end it: the challenge may follow others."""

    async def scenario():
        queue: asyncio.Queue = asyncio.Queue()
        for message_id in (1, 2, 3):
            queue.put_nowait(_push(message_id))
        return await incoming_wait.collect_window(queue, seconds=0.05)

    arrivals = asyncio.run(scenario())

    assert [item.message_id for _, item in arrivals] == [1, 2, 3]
    assert all(isinstance(at, datetime) for at, _ in arrivals)


def test_the_window_ends_when_its_time_is_up():
    async def scenario():
        return await incoming_wait.collect_window(asyncio.Queue(), seconds=0.05)

    assert asyncio.run(scenario()) == []


def test_a_late_reading_keeps_what_the_window_already_received():
    """(#2288) An arrival pushed before the window's own deadline belongs to the window
    even when the reading runs late — under load the deadline can pass before this
    collector's first turn, and what is already in the queue must not be dropped:
    that loss read a delivered challenge as a clean window."""

    async def scenario():
        queue: asyncio.Queue = asyncio.Queue()
        queue.put_nowait(_push(501))
        return await incoming_wait.collect_window(queue, seconds=0)

    (at, item), = asyncio.run(scenario())

    assert item.message_id == 501
    assert isinstance(at, datetime)


def test_the_window_reraises_a_dead_session_owner():
    async def scenario():
        queue: asyncio.Queue = asyncio.Queue()
        queue.put_nowait(ConnectionError("the session owner went away"))
        return await incoming_wait.collect_window(queue, seconds=1)

    with pytest.raises(ConnectionError, match="went away"):
        asyncio.run(scenario())


def test_the_window_ends_at_the_arrival_its_stop_accepts():
    """(#2297) A stop ends the window early at the arrival it names — kept, as the last
    one read; what was queued behind it stays in the queue."""

    async def scenario():
        queue: asyncio.Queue = asyncio.Queue()
        for message_id in (1, 501, 3):
            queue.put_nowait(_push(message_id))
        arrivals = await incoming_wait.collect_window(
            queue, seconds=5, stop=lambda item: item.message_id == 501
        )
        return arrivals, queue.qsize()

    arrivals, left = asyncio.run(scenario())

    assert [item.message_id for _, item in arrivals] == [1, 501]
    assert left == 1


def test_the_join_window_ends_at_the_joined_chat_s_first_addressed_challenge():
    """(#2297) After a challenge the verdict cannot be `clean`, and the automatic press
    must not wait the window out: the window ends at the joined chat's first bot mention.
    Another chat's message and a bot's chatter do not end it; what was queued behind
    the challenge is not read."""

    async def scenario():
        queue: asyncio.Queue = asyncio.Queue()
        for record in (
            _push(5, chat_id=_mark(NEWS), mentioned=True),
            _push(6, sender_id=CHATTER, sender_name="@levels_bot", has_buttons=False),
            _push(7, sender_id=9301, is_bot=False),
            _push(9, sender_id=CHATTER, sender_name="@welcome_bot"),
            _push(501, mentioned=True),
            _push(8),
        ):
            queue.put_nowait(record)
        started = time.monotonic()
        arrivals, watched = await PreJoinWindow(queue, watch_sec=5.0).collect(
            joined=datetime.now(timezone.utc), chat_id=_mark(CLUB)
        )
        return time.monotonic() - started, arrivals, watched, queue.qsize()

    elapsed, arrivals, watched, left = asyncio.run(scenario())

    assert elapsed < 2.0 and watched < 2.0
    assert [item.message_id for _, item in arrivals] == [6, 7, 9, 501]
    assert left == 1


# --------------------------------------------------------------------------- #
# the challenge
# --------------------------------------------------------------------------- #


def _window(*events) -> list[tuple[datetime, Any]]:
    return [(NOW, incoming_wait.normalize_incoming(PHONE, event)) for event in events]


def _challenged(window) -> int:
    """The message id of the challenge a window holds — it holds one."""
    from tg_agent.services import join_watch

    found = join_watch.challenge_in(window)
    assert found is not None
    return cast(int, found[1].message_id)


def test_a_bot_s_message_with_inline_buttons_is_a_challenge():
    assert _challenged(_window(_challenge())) == 501


def test_a_bot_s_message_that_mentions_the_account_is_a_challenge():
    mention = _message(502, "Ann, read the rules first", sender=_bot(KEEPER, "keeper_bot"), mentioned=True)

    assert _challenged(_window(mention)) == 502


def test_a_bot_s_inline_buttons_alone_are_a_challenge():
    confirm = _message(503, "Confirm you are not a bot", sender=_bot(KEEPER, "keeper_bot"), buttons=True)

    assert _challenged(_window(confirm)) == 503


def test_without_a_mention_the_first_bot_keyboard_remains_the_fallback():
    bot = _bot(KEEPER, "keeper_bot")
    assert _challenged(_window(_message(503, sender=bot, buttons=True), _message(504, sender=bot, buttons=True))) == 503


def test_another_bot_s_chatter_is_not_a_challenge():
    """A chat can hold more bots than its anti-bot (levels, XP): not every bot speaks to us."""
    from tg_agent.services import join_watch

    chatter = _message(7, "Ann reached level 1", sender=_bot(CHATTER, "levels_bot"))

    assert join_watch.challenge_in(_window(chatter)) is None


def test_a_person_s_message_with_a_mention_or_buttons_is_not_a_challenge():
    from tg_agent.services import join_watch

    person = _message(8, "@ann welcome!", sender=_person(5), mentioned=True, buttons=True)

    assert join_watch.challenge_in(_window(person)) is None


def test_the_first_challenge_of_the_window_is_the_one_reported():
    assert _challenged(_window(_challenge(600), _challenge(601))) == 600


# --------------------------------------------------------------------------- #
# the account's standing in the chat
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize(
    ("participant", "standing"),
    [
        (types.ChannelParticipant(user_id=ME, date=NOW), "member"),
        (types.ChannelParticipantSelf(user_id=ME, inviter_id=ME, date=NOW), "member"),
        (types.ChannelParticipantAdmin(user_id=ME, promoted_by=1, date=NOW, admin_rights=types.ChatAdminRights()),
         "member"),
        (types.ChannelParticipantCreator(user_id=ME, admin_rights=types.ChatAdminRights()), "member"),
        (_banned(), "restricted"),
        (_banned(left=True), "left"),
        (types.ChannelParticipantLeft(peer=types.PeerUser(ME)), "left"),
    ],
    ids=["member", "self", "admin", "creator", "banned", "banned-and-left", "left"],
)
def test_the_standing_follows_the_tl_participant_type(participant, standing):
    """By the TL schema: a ban the chat put on the account and that it has not left is
    ``restricted``; who is out — left, or banned and gone — is ``left``."""
    from tg_agent.services.telegram_actions import membership_of

    assert membership_of(participant) == standing


@pytest.mark.anyio
async def test_the_standing_costs_one_request_asked_for_the_account_itself(db):
    transport = _Transport(_banned())

    standing = await TelegramActionService(_pool(transport)).chat_membership(phone=PHONE, chat_id=_mark(CLUB))

    assert standing == "restricted"
    assert transport.status_requests == [(CLUB, None)]


@pytest.mark.anyio
@pytest.mark.parametrize(
    "answer", [errors.UserNotParticipantError(None), errors.ChannelPrivateError(None)],
    ids=["not-a-participant", "shut-out"],
)
async def test_an_account_out_of_the_chat_or_shut_out_of_it_stands_left(answer, db):
    standing = await TelegramActionService(_pool(_Transport(answer))).chat_membership(
        phone=PHONE, chat_id=_mark(CLUB)
    )

    assert standing == "left"


@pytest.mark.anyio
async def test_the_transport_sends_get_participant_as_its_own_priced_operation(caplog, monkeypatch):
    """One ``channels.getParticipant`` for the account itself, under an operation of its
    own: a deliberate gate category, no "not registered" fallback (the #1784 guard)."""
    channel = types.InputChannel(CLUB, 9)

    class _Client:
        def __init__(self):
            self.requests: list[Any] = []

        async def __call__(self, request):
            self.requests.append(request)
            return ChannelParticipant(participant=types.ChannelParticipant(user_id=ME, date=NOW), chats=[], users=[])

    client = _Client()
    gate = TelegramRateLimitGate()
    session = TelegramTransportSession(
        client, disconnect_on_close=False, phone=PHONE, pool=SimpleNamespace(_rate_limit_gate=gate)
    )
    operations: list[str] = []
    run = session._run

    async def _spied(operation, awaitable, **kwargs):
        operations.append(operation)
        return await run(operation, awaitable, **kwargs)

    monkeypatch.setattr(session, "_run", _spied)

    with caplog.at_level(logging.WARNING):
        answer = await session.get_participant(channel)

    assert operations == ["telegram_get_participant"]
    (request,) = client.requests
    assert isinstance(request, GetParticipantRequest)
    assert (request.channel, request.participant) == (channel, types.InputPeerSelf())
    assert isinstance(answer.participant, types.ChannelParticipant)
    assert cast(Any, gate.snapshot(PHONE))["categories"]["default"]["used"] == 1
    assert not [record for record in caplog.records if "not registered" in record.getMessage()]


@pytest.mark.anyio
async def test_the_queue_finds_the_newest_waiting_request_of_a_chat(db):
    await _seed(db, CLUB, "requested", _at(6), target="@club")
    await db.repos.join_log.record(phone=OTHER, chat_id=_mark(CLUB), event="requested", at=_at(7))

    assert (await db.repos.join_log.latest_request(_mark(CLUB)))["phone"] == OTHER  # the newest waiting

    # Another account's request does not stop a chat some account already reads.
    await db.repos.join_log.record(phone=OTHER, chat_id=_mark(CLUB), event="joined", at=_at(8))
    assert await db.repos.join_log.latest_request(_mark(CLUB)) is None

    await _seed(db, CLUB, "joined", _at(9))  # an admin approved the first account's since
    assert await db.repos.join_log.latest_request(_mark(CLUB)) is None
    assert await db.repos.join_log.latest_request(_mark(NEWS)) is None


async def _request_then(
    db, event: str, at: datetime, *, approved: bool = True, requested_at: datetime | None = None
) -> None:
    """The account asked to join CLUB, then a ``joined`` row follows: the queue's row for
    an approved request when ``approved`` (it names the request), else the account's
    own join — a declined request, then it joined by itself. The request is an hour
    before unless ``requested_at`` says otherwise."""
    request_id = await db.repos.join_log.record(
        phone=PHONE, chat_id=_mark(CLUB), event="requested", target="@club",
        at=requested_at or at - timedelta(hours=1),
    )
    await db.repos.join_log.record(
        phone=PHONE, chat_id=_mark(CLUB), event=event, target="@club", at=at,
        approves_request=request_id if approved else None,
    )


@pytest.mark.anyio
async def test_an_approval_is_not_a_second_join_for_the_limit(db):
    """A request, then the admin's approval journaled by the queue: one join for the limit.
    Counted as two, one request ate both of an account's joins in 24 h."""
    await _request_then(db, "joined", _ago(hours=2), approved=True)

    rows = await db.repos.join_log.joins_since(PHONE, since=_ago(hours=24))

    assert [row["event"] for row in rows] == ["requested"]


@pytest.mark.anyio
async def test_a_late_approval_does_not_extend_the_limit(db):
    """The request is what the account did; its approval a day later spends nothing."""
    await _request_then(db, "joined", _ago(minutes=5), approved=True, requested_at=_ago(hours=25))

    assert await db.repos.join_log.joins_since(PHONE, since=_ago(hours=24)) == []


@pytest.mark.anyio
async def test_a_rejoin_after_an_approved_request_is_a_join(db):
    """Only the row that completes a request is free: joining the chat again is a join."""
    await _request_then(db, "joined", _ago(hours=19), approved=True)
    await _seed(db, CLUB, "joined", _ago(hours=1))

    rows = await db.repos.join_log.joins_since(PHONE, since=_ago(hours=24))

    assert [row["event"] for row in rows] == ["requested", "joined"]


@pytest.mark.anyio
async def test_a_join_after_a_declined_request_is_a_join(db):
    """The limit reads the approval off the row, not off the journal's shape: a request
    nobody approved, then the account's own join of the same chat, is a join."""
    await _request_then(db, "joined", _ago(hours=2), approved=False)

    rows = await db.repos.join_log.joins_since(PHONE, since=_ago(hours=24))

    assert [row["event"] for row in rows] == ["requested", "joined"]


@pytest.mark.anyio
async def test_a_second_request_of_the_same_chat_is_a_join(db):
    """A request declined and asked again is the account asking twice: both are counted."""
    await _seed(db, CLUB, "requested", _ago(hours=5))
    await _seed(db, CLUB, "requested", _ago(hours=2))

    rows = await db.repos.join_log.joins_since(PHONE, since=_ago(hours=24))

    assert [row["event"] for row in rows] == ["requested", "requested"]


@pytest.mark.anyio
async def test_the_pairs_of_given_states_are_listed_alone(db):
    """Only a pair whose account is in the chat, or was last seen in it, is a member's:
    a request that still waits and an account that is out are not. A pressed challenge
    counts as one too (#2297): the button went out from the account."""
    from tg_agent.database.repositories.join_log import MEMBER_EVENTS

    await _seed(db, CLUB, "joined", _at(6))
    await _seed(db, NEWS, "requested", _at(5))
    await _seed(db, CLOSED, "restricted", _at(7))
    await _seed(db, WAITS, "challenge", _at(8), bot_username="@keeper_bot", delay_sec=2.0)
    await _seed(db, FORUM, "kicked", _at(9))
    await _seed(db, PRESSED, "pressed", _ago(minutes=1), bot_username="@keeper_bot", message_id=501)

    assert MEMBER_EVENTS == ("joined", "clean", "challenge", "restricted", "pressed")
    assert [row["event"] for row in await db.repos.join_log.latest_per_chat(events=MEMBER_EVENTS)] == [
        "pressed", "challenge", "restricted", "joined",
    ]
    assert [row["event"] for row in await db.repos.join_log.latest_per_chat()] == [
        "pressed", "kicked", "challenge", "restricted", "joined", "requested",
    ]


# --------------------------------------------------------------------------- #
# the watch: the window, the standing, the journal
# --------------------------------------------------------------------------- #


async def _watch(db, transport=None, *script, watch_sec=0.2, relay=None, chat_id=None):
    from tg_agent.services import join_watch

    pool = _pool(transport or _Transport(), client=_WatchClient(*script), relay=relay)
    return await join_watch.watch_join(
        pool, db.repos.join_log, phone=PHONE, chat_id=_mark(CLUB) if chat_id is None else chat_id,
        joined=datetime.now(timezone.utc), watch_sec=watch_sec,
    )


@pytest.mark.anyio
async def test_a_challenge_is_journaled_with_its_bot_and_its_delay(db):
    chatter = _message(7, "Ann reached level 1", sender=_bot(CHATTER, "levels_bot"))

    verdict = await _watch(db, None, (0.0, chatter), (0.1, _challenge()), watch_sec=1.0)

    assert verdict.challenge is not None and verdict.challenge.message_id == 501
    assert (verdict.event, verdict.bot_username) == ("challenge", "@keeper_bot")
    (row,) = await _rows(db)
    assert (row["event"], row["chat_id"], row["bot_username"], row["message_id"]) == (
        "challenge", _mark(CLUB), "@keeper_bot", 501,
    )
    # Counted from the join: the challenge is scripted a tenth of a second into the window.
    assert 0.05 <= row["delay_sec"] < 1.0 and "press the button" in row["text"]
    assert verdict.line.startswith("challenge from @keeper_bot after") and "needs a human check" in verdict.line


@pytest.mark.anyio
async def test_a_clean_window_is_journaled_with_its_length(db):
    """The owner calibrates the default window on the ``clean`` rows (#2154)."""
    verdict = await _watch(db, watch_sec=0.2)

    assert (verdict.event, verdict.membership) == ("clean", "member")
    assert verdict.line.startswith("clean")
    (row,) = await _rows(db)
    assert (row["event"], row["watched_sec"] >= 0.2) == ("clean", True)


@pytest.mark.anyio
async def test_a_restricted_account_is_journaled_restricted(db):
    verdict = await _watch(db, _Transport(_banned()))

    assert (verdict.event, verdict.membership, verdict.exit_code) == ("restricted", "restricted", 0)
    assert verdict.line.startswith("restricted")
    assert [row["event"] for row in await _rows(db)] == ["restricted"]


@pytest.mark.anyio
async def test_an_account_already_out_of_the_chat_is_journaled_kicked(db):
    verdict = await _watch(db, _Transport(errors.UserNotParticipantError(None)), watch_sec=0.1)

    assert (verdict.event, verdict.membership, verdict.exit_code) == ("kicked", "left", 1)
    assert verdict.line.startswith("kicked")
    assert [row["event"] for row in await _rows(db)] == ["kicked"]


@pytest.mark.anyio
async def test_the_restriction_after_a_challenge_keeps_the_challenge_on_the_row(db):
    """The pair's status is its latest row: with the bot and the delay on the ``restricted``
    row, ``dialogs join-status`` still names what needs the human check — and with the
    challenge's message on it, a press by hand of that message is known for the
    challenge's own (#2297)."""
    verdict = await _watch(db, _Transport(_banned()), (0.0, _challenge()), watch_sec=0.2)

    assert verdict.event == "restricted"
    rows = await _rows(db)
    assert [row["event"] for row in rows] == ["challenge", "restricted"]
    assert (rows[1]["bot_username"], rows[1]["delay_sec"]) == ("@keeper_bot", rows[0]["delay_sec"])
    assert (rows[0]["message_id"], rows[1]["message_id"]) == (501, 501)
    assert verdict.line.startswith("restricted") and "@keeper_bot" in verdict.line


@pytest.mark.anyio
async def test_an_older_session_owner_is_never_read_as_a_clean_window(db):
    """#2165: an owner on the old build pushes records without the watch fields. The
    window is then blind to bots — said, exit 1, and nothing journaled as ``clean``."""
    verdict = await _watch(db, None, watch_sec=0.2, relay=_FakeRelay([_old_push()]))

    assert (verdict.blind, verdict.event) == (True, None)
    assert "unknown" in verdict.line and verdict.exit_code == 1
    assert "restart" in " ".join(verdict.problems)
    assert await _rows(db) == []


@pytest.mark.anyio
async def test_a_failed_standing_check_keeps_the_window_s_verdict_and_journals_no_clean(db):
    """``clean`` is a verified member with no challenge: with the standing not checked the
    window's verdict is said and nothing is journaled as clean — the pair stays ``joined``
    until a check can vouch for it."""
    verdict = await _watch(db, _Transport(RuntimeError("rpc broken")), watch_sec=0.1)

    assert (verdict.event, verdict.membership, verdict.status_error) == (None, None, "rpc broken")
    assert verdict.line.startswith("clean") and "rpc broken" in verdict.line and verdict.exit_code == 1
    assert await _rows(db) == []


@pytest.mark.anyio
async def test_a_basic_group_is_asked_for_no_standing(db):
    """`channels.getParticipant` serves channels and supergroups only: for a basic group
    the window runs, the standing question is not sent, and nothing fails."""
    transport = _Transport()

    verdict = await _watch(db, transport, watch_sec=0.1, chat_id=BASIC_GROUP)

    assert (verdict.membership, verdict.status_error, verdict.exit_code) == (None, None, 0)
    assert verdict.line.startswith("clean — no challenge in 0.1")
    assert verdict.line.endswith("; standing not asked: a basic group has none")
    assert transport.status_requests == []
    assert await _rows(db) == []


@pytest.mark.anyio
async def test_without_a_window_only_the_standing_is_journaled(db):
    """``watch_sec=0`` asks the standing alone: a member adds no row — the collection
    queue journals a request it found approved the same way (#2154, §3)."""
    member = await _watch(db, watch_sec=0)
    assert (member.event, member.membership) == (None, "member")
    assert await _rows(db) == []

    restricted = await _watch(db, _Transport(_banned()), watch_sec=0)
    assert restricted.event == "restricted"
    assert [row["event"] for row in await _rows(db)] == ["restricted"]


@pytest.mark.anyio
async def test_a_verdict_row_the_database_refused_is_reported_not_passed_as_written(db, caplog):
    """#2173's rule for the join's own row holds for the rows that follow it: the verdict
    is learned and said, but a record that does not exist is named — and the log keeps
    one line of it, no traceback."""
    with patch.object(db.repos.join_log, "record", AsyncMock(side_effect=RuntimeError("disk full"))):
        verdict = await _watch(db, watch_sec=0.1)

    assert (verdict.event, verdict.membership) == ("clean", "member")
    assert verdict.exit_code == 1
    assert verdict.problems == (
        "the `clean` row of the join journal was not written: disk full — `dialogs join-status` will not show it",
    )
    assert not [record for record in caplog.records if record.exc_info]


# --------------------------------------------------------------------------- #
# dialogs join over the production app
# --------------------------------------------------------------------------- #


def test_a_join_ends_with_its_verdict_and_journals_it(cli_env):
    result, _ = _run(cli_env, _Transport(), "@third", "--phone", PHONE, "--yes", "--watch", "0.2")

    assert result.exit_code == 0, result.output
    lines = result.stdout.strip().splitlines()
    assert lines[-2] == "Joined/subscribed to @third as +7001 (public)."
    assert lines[-1].startswith("clean") and "member" in lines[-1]
    rows = _journaled(cli_env)
    assert [row["event"] for row in rows] == ["joined", "clean"]
    assert rows[1]["watched_sec"] >= 0.2


def test_a_challenge_is_the_last_line_of_the_join(cli_env):
    # --no-auto-press: the press is not this test's subject, and the plain double has
    # no message to fetch — the press itself is covered by the tests below.
    result, _ = _run(
        cli_env, _Transport(), "@third", "--phone", PHONE, "--yes", "--watch", "0.4",
        "--no-auto-press", script=((0.0, _challenge()),),
    )

    assert result.exit_code == 0, result.output
    last = _last_line(result)
    assert last.startswith("challenge from @keeper_bot after") and "needs a human check" in last
    assert [row["event"] for row in _journaled(cli_env)] == ["joined", "challenge"]


def test_a_restricted_account_is_the_last_line_of_the_join(cli_env):
    result, _ = _run(cli_env, _Transport(_banned()), "@third", "--phone", PHONE, "--yes", "--watch", "0.1")

    assert (result.exit_code, _last_line(result).startswith("restricted")) == (0, True)


def test_an_account_kicked_right_after_the_join_fails_it(cli_env):
    result, _ = _run(
        cli_env, _Transport(errors.UserNotParticipantError(None)), "@third", "--phone", PHONE, "--yes",
        "--watch", "0.1",
    )

    assert (result.exit_code, _last_line(result).startswith("kicked")) == (1, True)
    assert "out of the chat" in result.stderr
    assert [row["event"] for row in _journaled(cli_env)] == ["joined", "kicked"]


def test_a_standing_check_that_failed_fails_the_join_and_keeps_the_verdict(cli_env):
    """The join held and the window was clean — both said — but the promised standing is
    missing: the command does not pass for complete, and nothing is journaled as clean."""
    result, _ = _run(
        cli_env, _Transport(RuntimeError("rpc broken")), "@third", "--phone", PHONE, "--yes", "--watch", "0.1"
    )

    assert result.exit_code == 1
    assert _last_line(result).startswith("clean")
    assert "rpc broken" in result.stderr
    assert [row["event"] for row in _journaled(cli_env)] == ["joined"]


def test_a_verdict_row_the_database_refused_fails_the_join_with_the_verdict_kept(cli_env):
    """#2173 for the rows after the join: the verdict is on stdout, the missing record on
    stderr, and the exit code is not a clean join's."""
    transport = _Transport()
    record = cli_env.repos.join_log.record

    async def _refuse_verdicts(**fields):
        if fields["event"] != "joined":
            raise RuntimeError("disk full")
        return await record(**fields)

    with patch.object(cli_env.repos.join_log, "record", side_effect=_refuse_verdicts):
        result, _ = _run(cli_env, transport, "@third", "--phone", PHONE, "--yes", "--watch", "0.1")

    assert result.exit_code == 1
    assert _last_line(result).startswith("clean")
    assert "the `clean` row of the join journal was not written: disk full" in result.stderr
    assert [row["event"] for row in _journaled(cli_env)] == ["joined"]


def test_watch_zero_leaves_the_join_as_it_was(cli_env):
    transport = _Transport()

    result, _ = _run(cli_env, transport, "@third", "--phone", PHONE, "--yes", "--watch", "0")

    assert result.exit_code == 0, result.output
    assert result.stdout.strip().splitlines() == ["Joined/subscribed to @third as +7001 (public)."]
    assert transport.status_requests == []
    assert [row["event"] for row in _journaled(cli_env)] == ["joined"]


def _inline_markup(*buttons: tuple[str, bytes | None]):
    """Real TL buttons: ``(text, data)`` is a callback button, ``None`` data is a URL one."""
    from telethon.tl.types import (
        InlineButtonTypeCallback,
        InlineButtonTypeUrl,
        KeyboardInlineButton,
        KeyboardInlineButtonRow,
        ReplyInlineMarkup,
    )

    return ReplyInlineMarkup(rows=[KeyboardInlineButtonRow(buttons=[
        KeyboardInlineButton(
            text,
            InlineButtonTypeCallback(data) if data is not None else InlineButtonTypeUrl(url="https://t.me/x"),
        )
        for text, data in buttons
    ])])


class _PressableTransport(_Transport):
    """A transport whose challenge message can be read again by id and pressed: the
    arrivals carry no button data, so the auto-press reads the markup off the message."""

    def __init__(self, *args, message=None, **kwargs):
        super().__init__(*args, **kwargs)
        self.message = message
        self.presses: list[tuple[Any, int, bytes]] = []

    async def iter_messages(self, entity, **kwargs):
        if self.message is not None:
            yield self.message

    async def press_callback_button(self, entity, message_id, data):
        self.presses.append((entity, message_id, data))


@pytest.mark.parametrize("with_check", [False, True])
def test_unaddressed_reply_keyboard_greeting_is_not_the_inline_fallback(cli_env, with_check):
    greeting = _message(500, "Welcome! Read the rules.", sender=_bot(CHATTER, "welcome_bot"))
    greeting.message.reply_markup = types.ReplyKeyboardMarkup(rows=[
        types.KeyboardButtonRow(buttons=[types.KeyboardButton("Rules", types.ButtonTypeDefault())]),
    ])
    script = [(0.0, greeting)]
    if with_check:
        check = _message(501, "Confirm membership", sender=_bot(KEEPER, "keeper_bot"))
        check.message.reply_markup = _inline_markup(("Not a bot", b"check"))
        script.append((0.05, check))

    transport = _PressableTransport()
    result, _ = _run(
        cli_env, transport, "@third", "--phone", PHONE, "--yes", "--watch", "0.3",
        "--no-auto-press", script=script,
    )

    assert result.exit_code == 0, result.output
    assert transport.presses == []
    rows = _journaled(cli_env)
    assert [row["event"] for row in rows] == ["joined", "challenge" if with_check else "clean"]
    if with_check:
        assert (rows[-1]["bot_username"], rows[-1]["message_id"]) == ("@keeper_bot", 501)
        assert "needs a human check" in _last_line(result)
    else:
        assert _last_line(result).startswith("clean")


def test_unaddressed_inline_link_and_callback_have_the_same_watch_record():
    """The watch cannot tell a rules link from a check on the same bot's welcome (#2495)."""
    event = _message(500, "Welcome!", sender=_bot(CHATTER, "welcome_bot"))
    event.message.reply_markup = _inline_markup(("Rules", None))
    link = incoming_wait.normalize_incoming(PHONE, event)
    event.message.reply_markup = _inline_markup(("Not a bot", b"check"))
    callback = incoming_wait.normalize_incoming(PHONE, event)

    assert link is not None and link.has_buttons and not link.mentioned
    assert callback == link


@pytest.mark.parametrize("welcome_label", ["Rules", "Not a bot"])
def test_a_button_greeting_does_not_preempt_the_addressed_check(cli_env, monkeypatch, welcome_label):
    monkeypatch.setattr("tg_agent.services.telegram_actions._pause_before_press", AsyncMock())
    welcome = _message(500, "Welcome!", sender=_bot(CHATTER, "welcome_bot"), buttons=True)
    welcome.message.reply_markup = _inline_markup((welcome_label, b"welcome"))
    check = _challenge()
    check.message.reply_markup = _inline_markup(("Я не бот!", b"check"))

    class TwoBots(_PressableTransport):
        async def iter_messages(self, entity, *, ids):
            yield {500: welcome.message, 501: check.message}[ids]

    transport = TwoBots()
    result, _ = _run(
        cli_env, transport, "@third", "--phone", PHONE, "--yes", "--watch", "0.4",
        script=((0.0, welcome), (0.05, check)),
    )

    assert result.exit_code == 0, result.output
    assert [(mid, data) for _, mid, data in transport.presses] == [(501, b"check")]
    assert [(r["event"], r["bot_username"], r["message_id"]) for r in _journaled(cli_env)[1:]] == [
        ("challenge", "@keeper_bot", 501), ("pressed", "@keeper_bot", 501),
    ]


def test_the_challenge_button_is_pressed_automatically(cli_env, monkeypatch):
    """(#2297) A verdict of challenge ends with the button's press: the callback goes
    out from the joining account, the `pressed` row follows, and the verdict stays the
    command's last line."""
    monkeypatch.setattr("tg_agent.services.telegram_actions._pause_before_press", AsyncMock())
    transport = _PressableTransport(
        message=SimpleNamespace(reply_markup=_inline_markup(("Правила", None), ("Я не бот!", b"yes")))
    )

    result, _ = _run(
        cli_env, transport, "@third", "--phone", PHONE, "--yes", "--watch", "0.4",
        script=((0.0, _challenge()),),
    )

    assert result.exit_code == 0, result.output
    lines = result.stdout.strip().splitlines()
    assert lines[-1].startswith("challenge from @keeper_bot after")
    assert lines[-2] == "Auto-pressed 'Я не бот!' on the challenge's button."
    assert transport.presses[0][1:] == (501, b"yes")
    rows = _journaled(cli_env)
    assert [row["event"] for row in rows] == ["joined", "challenge", "pressed"]
    assert (rows[-1]["bot_username"], rows[-1]["message_id"]) == ("@keeper_bot", 501)
    assert rows[-1]["text"] == "Я не бот!"  # the label a later join of this chat matches by


def test_no_auto_press_leaves_the_challenge_to_a_human(cli_env, monkeypatch):
    monkeypatch.setattr("tg_agent.services.telegram_actions._pause_before_press", AsyncMock())
    transport = _PressableTransport(message=SimpleNamespace(reply_markup=_inline_markup(("Я не бот!", b"yes"))))

    result, _ = _run(
        cli_env, transport, "@third", "--phone", PHONE, "--yes", "--watch", "0.4", "--no-auto-press",
        script=((0.0, _challenge()),),
    )

    assert result.exit_code == 0, result.output
    assert "Auto-pressed" not in result.stdout
    assert transport.presses == []
    assert [row["event"] for row in _journaled(cli_env)] == ["joined", "challenge"]


def test_a_challenge_button_that_does_not_match_is_reported_not_pressed(cli_env, monkeypatch):
    monkeypatch.setattr("tg_agent.services.telegram_actions._pause_before_press", AsyncMock())
    transport = _PressableTransport(message=SimpleNamespace(reply_markup=_inline_markup(("Подтвердить", b"ok"))))

    result, _ = _run(
        cli_env, transport, "@third", "--phone", PHONE, "--yes", "--watch", "0.4",
        script=((0.0, _challenge()),),
    )

    assert result.exit_code == 1
    assert "no callback button that looks like an anti-bot check" in result.stderr and "Подтвердить" in result.stderr
    assert transport.presses == []
    assert [row["event"] for row in _journaled(cli_env)] == ["joined", "challenge"]


def test_a_join_holds_for_its_challenge_not_for_the_whole_window(cli_env, monkeypatch):
    """(#2297) The window ends at the challenge and the press follows its pause: a join
    challenged at once does not sit out the five seconds it was ready to watch for it."""
    monkeypatch.setattr("tg_agent.services.telegram_actions._pause_before_press", AsyncMock())
    transport = _PressableTransport(
        message=SimpleNamespace(reply_markup=_inline_markup(("Правила", None), ("Я не бот!", b"yes")))
    )

    started = time.monotonic()
    result, _ = _run(
        cli_env, transport, "@third", "--phone", PHONE, "--yes", "--watch", "5",
        script=((0.05, _challenge()),),
    )

    assert result.exit_code == 0, result.output
    assert time.monotonic() - started < 3.0
    assert "Auto-pressed 'Я не бот!' on the challenge's button." in result.stdout
    assert transport.presses[0][1:] == (501, b"yes")


def test_a_mention_without_a_button_ends_the_join_on_its_verdict(cli_env):
    """(#2297) A bot's greeting that only mentions the newcomer is a challenge with
    nothing to press: nothing is read back or pressed, and the join ends on its verdict
    line with exit 0 — as it did before the automatic press existed."""
    greeting = _message(502, "Ann, welcome — read the rules first", sender=_bot(KEEPER, "keeper_bot"), mentioned=True)

    result, _ = _run(
        cli_env, _PressableTransport(), "@third", "--phone", PHONE, "--yes", "--watch", "0.4",
        script=((0.0, greeting),),
    )

    assert result.exit_code == 0, result.output
    assert _last_line(result).startswith("challenge from @keeper_bot after")
    assert "Auto-pressed" not in result.stdout and "pressed" not in result.stderr


def test_a_pressed_button_whose_row_the_database_refused_is_reported_as_pressed(cli_env, monkeypatch):
    """(#2297, review) #2173 for the pressed row: stdout says the button was pressed —
    it went out — stderr names the row that was not written, and the exit code is not
    a clean join's; nothing says the press is missing, which would send a caller to
    press again."""
    monkeypatch.setattr("tg_agent.services.telegram_actions._pause_before_press", AsyncMock())
    transport = _PressableTransport(message=SimpleNamespace(reply_markup=_inline_markup(("Я не бот!", b"yes"))))
    record = cli_env.repos.join_log.record

    async def _refuse_pressed(**fields):
        if fields["event"] == "pressed":
            raise RuntimeError("disk full")
        return await record(**fields)

    with patch.object(cli_env.repos.join_log, "record", side_effect=_refuse_pressed):
        result, _ = _run(
            cli_env, transport, "@third", "--phone", PHONE, "--yes", "--watch", "0.4",
            script=((0.0, _challenge()),),
        )

    assert result.exit_code == 1
    assert "Auto-pressed 'Я не бот!' on the challenge's button." in result.stdout
    assert _last_line(result).startswith("challenge from @keeper_bot after")
    assert "was pressed" in result.stderr and "disk full" in result.stderr
    assert "not pressed automatically" not in result.stderr
    assert [row["event"] for row in _journaled(cli_env)] == ["joined", "challenge"]


def _press(cli_env, transport, *argv):
    """``dialogs press …`` over the production app, on the store a join left in this test."""
    pool = _pool(transport, db=cli_env)
    pool._get_account_for_phone = AsyncMock(return_value=None)  # no flood wait on record

    async def _init_pool(config, db, **_kwargs):
        from tg_shared.auth import TelegramAuth

        return TelegramAuth(0, ""), pool

    with patch.object(cli_env, "close", new=AsyncMock()), patch(
        "tg_agent.cli.commands.dialogs.runtime.init_pool", side_effect=_init_pool
    ):
        return CliRunner().invoke(app, ["dialogs", "press", *argv])


def test_a_press_by_hand_of_a_challenge_the_chat_muted_is_journaled(cli_env, monkeypatch):
    """(#2297, review) The path the learned label is for, end to end: an anti-bot that
    mutes the newcomer leaves the pair in the join checks' own `restricted` row; the
    automatic press misses a label that is not a built-in one, and `dialogs press` of
    the challenge by hand is journaled over that row too — whichever check wrote it, the
    status row names the challenge's message."""
    monkeypatch.setattr("tg_agent.services.telegram_actions._pause_before_press", AsyncMock())
    transport = _PressableTransport(
        _banned(), message=SimpleNamespace(reply_markup=_inline_markup(("Открой дверь", b"door")))
    )

    joined, _ = _run(
        cli_env, transport, "@third", "--phone", PHONE, "--yes", "--watch", "0.4",
        script=((0.0, _challenge()),),
    )
    pressed = _press(cli_env, transport, str(_mark(CLUB)), "501", "--text", "дверь", "--phone", PHONE, "--yes")

    assert joined.exit_code == 1, joined.output  # the challenge's button is not a built-in one
    assert pressed.exit_code == 0, pressed.output
    assert "Pressed 'Открой дверь' on message #501" in pressed.stdout
    rows = _journaled(cli_env)
    assert [row["event"] for row in rows] == ["joined", "challenge", "restricted", "pressed"]
    assert (rows[2]["bot_username"], rows[2]["message_id"]) == ("@keeper_bot", 501)
    assert (rows[-1]["bot_username"], rows[-1]["message_id"], rows[-1]["text"]) == (
        "@keeper_bot", 501, "Открой дверь",
    )


def _press_tool(cli_env, transport, **args):
    """The agent's one-off press (#2497) — the ``press_callback_button`` tool over the
    store a join left in this test."""
    handlers = _get_tool_handlers(cli_env, client_pool=_pool(transport, db=cli_env))
    return asyncio.run(handlers["press_callback_button"]({"phone": PHONE, **args}))


def test_the_agent_tool_completes_a_join_the_automatic_press_left_challenged(cli_env, monkeypatch):
    """(#2497) An agent's one-off press is the service's press over the CLI's own store:
    a join whose challenge the automatic press missed — the label is not a built-in one
    — is answered by the ``press_callback_button`` tool with the label named in ``text``;
    the `pressed` row it journals over the waiting challenge closes the pair `clean` on
    `join-status --refresh`."""
    monkeypatch.setattr("tg_agent.services.telegram_actions._pause_before_press", AsyncMock())
    transport = _PressableTransport(message=SimpleNamespace(reply_markup=_inline_markup(("Открой дверь", b"door"))))

    joined, _ = _run(
        cli_env, transport, "@third", "--phone", PHONE, "--yes", "--watch", "0.4",
        script=((0.0, _challenge()),),
    )
    assert joined.exit_code == 1, joined.output  # nothing read like a check: no press went out
    assert transport.presses == []

    result = _press_tool(
        cli_env, transport, chat_id=str(_mark(CLUB)), message_id=501, text="дверь", confirm=True
    )

    assert "Нажата кнопка 'Открой дверь' на сообщении #501" in _text(result)
    assert transport.presses[0][1:] == (501, b"door")
    rows = _journaled(cli_env)
    assert [row["event"] for row in rows] == ["joined", "challenge", "pressed"]
    assert (rows[-1]["bot_username"], rows[-1]["message_id"], rows[-1]["text"]) == (
        "@keeper_bot", 501, "Открой дверь",
    )

    refreshed, _ = _status(cli_env, "--refresh", "--format", "json", transport=transport)

    assert refreshed.exit_code == 0, refreshed.output
    assert {item["chat_id"]: item["event"] for item in json.loads(refreshed.stdout)} == {_mark(CLUB): "clean"}
    assert [row["event"] for row in _journaled(cli_env)] == ["joined", "challenge", "pressed", "clean"]


# mutmut_skip: the pin reads the coroutine's frame locals (cr_frame.f_locals);
# in the mutation sandbox the trampoline copies change what that frame holds
# (args arrives as a tuple), so the stats phase dies on a healthy code path —
# the documented structural-scan class in [tool.mutmut].
@pytest.mark.mutmut_skip
def test_the_window_is_fifty_seconds_unless_asked_otherwise():
    """The default lives on the command (owner decision, #2154) — read off it, not waited out."""
    with patch.object(dialogs_cmd, "run_async") as run_async_mock:
        result = CliRunner().invoke(app, ["dialogs", "join", "@third", "--yes"])

    assert result.exit_code == 0
    coroutine = run_async_mock.call_args.args[0]
    try:
        assert coroutine.__name__ == "_dispatch"
        assert coroutine.cr_frame.f_locals["args"].watch == 50
    finally:
        coroutine.close()


def test_a_negative_window_is_a_usage_error(cli_env):
    """Refused before anything reaches Telegram: a negative window is not "off" in disguise."""
    result, _ = _run(cli_env, _Transport(), "@third", "--phone", PHONE, "--yes", "--watch", "-1")

    assert result.exit_code == 2
    assert _journaled(cli_env) == []


def test_a_join_whose_answer_names_no_chat_says_the_watch_was_skipped(cli_env):
    transport = _Transport(joined_chats=())

    result, _ = _run(cli_env, transport, "https://t.me/+AAAAExampleHash", "--phone", PHONE, "--yes", "--watch", "0.1")

    assert result.exit_code == 0, result.output
    assert _last_line(result).startswith("Watch skipped")
    assert transport.status_requests == []


def test_a_request_says_the_collection_daemon_follows_it(cli_env):
    result, _ = _run(cli_env, _Transport(outcome=InviteRequestSentError(None)), "@third", "--phone", PHONE, "--yes")

    assert result.exit_code == 0, result.output
    last = _last_line(result)
    assert last.startswith("Join request sent to @third as +7001 (public)") and "collection daemon follows" in last
    assert [row["event"] for row in _journaled(cli_env)] == ["requested"]


def test_the_watch_runs_over_the_relay_to_the_session_owner(cli_env):
    """Next to the worker daemon or the gateway the CLI never sees updates: the owner
    keeps the watch window and pushes the chat's messages (#1871's op, #1981's deadlines)."""
    relay = _FakeRelay([_push(501, "Ann, press the button")])

    result, _ = _run(
        cli_env, _Transport(), "@third", "--phone", PHONE, "--yes", "--watch", "0.3",
        "--no-auto-press", relay=relay,
    )

    assert result.exit_code == 0, result.output
    assert _last_line(result).startswith("challenge from @keeper_bot after")
    ((op, fields),) = relay.calls
    # The subscription opens before the request leaves (#2188): every chat is subscribed —
    # a join by an invite link names its chat only in the answer — and the collector
    # keeps the joined chat's arrivals.
    assert op == "wait.messages" and (fields["phone"], fields["chat_id"]) == (PHONE, None)
    # The owner's window covers the request's own headroom on top of the watch, and it
    # re-arms its hold to ``settle_sec + grace`` at every push (#1981): the settle tail is
    # the window itself, so an early message cannot close the window under it — a
    # challenge that follows is pushed too. The watch fields are asked for by name.
    assert (fields["first_wait_sec"], fields["settle_sec"], fields["watch_fields"]) == (
        _JOIN_HEADROOM_SEC + 0.3, 0.3, True,
    )
    assert [row["event"] for row in _journaled(cli_env)] == ["joined", "challenge"]


def test_an_older_session_owner_is_named_not_read_as_clean(cli_env):
    relay = _FakeRelay([_old_push()])

    result, _ = _run(cli_env, _Transport(), "@third", "--phone", PHONE, "--yes", "--watch", "0.2", relay=relay)

    assert result.exit_code == 1
    assert _last_line(result).startswith("unknown")
    assert "restart" in result.stderr
    assert [row["event"] for row in _journaled(cli_env)] == ["joined"]


def test_a_watch_over_a_dead_session_owner_fails_with_its_reason(cli_env):
    relay = _FakeRelay(fail=RelayRemoteError({"message": "unknown relay operation 'wait.messages'"}))

    result, _ = _run(cli_env, _Transport(), "@third", "--phone", PHONE, "--yes", "--watch", "0.2", relay=relay)

    assert result.exit_code == 1
    assert "Joined/subscribed to @third as +7001 (public)." in result.stdout
    assert "unknown relay operation" in result.stderr
    assert [row["event"] for row in _journaled(cli_env)] == ["joined"]


def test_the_window_is_kept_when_only_the_dialog_cache_could_not_be_cleared(cli_env):
    """The join's row is on record and only the cache convenience failed (#2173): the window
    comes once and runs all the same — a later `--refresh` asks the standing, never the
    challenge — and the note follows the verdict, exit 1."""
    asyncio.run(
        cli_env.repos.dialog_cache.replace_dialogs(
            PHONE, [{"channel_id": CLUB, "title": "Club", "username": "club", "channel_type": "supergroup"}]
        )
    )
    asyncio.run(
        cli_env.execute(
            "CREATE TRIGGER refuse_dialog_cache BEFORE DELETE ON dialog_cache "
            "BEGIN SELECT RAISE(ABORT, 'synthetic write failure'); END"
        )
    )
    transport = _Transport()

    result, _ = _run(
        cli_env, transport, "@third", "--phone", PHONE, "--yes", "--watch", "0.3",
        script=((0.0, _challenge()),),
    )

    assert result.exit_code == 1
    lines = result.stdout.strip().splitlines()
    assert lines[-2] == "Joined/subscribed to @third as +7001 (public)."
    assert lines[-1].startswith("challenge from @keeper_bot after")
    assert "Dialog cache not cleared after the join: synthetic write failure" in result.stderr
    assert [row["event"] for row in _journaled(cli_env)] == ["joined", "challenge"]


# --------------------------------------------------------------------------- #
# the subscription opens before the request leaves (#2188)
# --------------------------------------------------------------------------- #


class _SlowJoinTransport(_Transport):
    """Its join holds at the transport for a moment, so a challenge can land while the
    RPC is still in flight — the race a subscription opened after the answer loses. The
    challenge is the anti-bot's answer to the request itself: it reaches ``relay`` (the
    session owner) or ``client`` (the account's own connection) the moment the request
    leaves — where nobody subscribed, it is lost, as it was in the live run (#2188)."""

    def __init__(self, *, relay: _FakeRelay | None = None, client: Any = None):
        super().__init__()
        self.relay, self.client = relay, client
        self.reached: bool | None = None  # was anything listening when the challenge came?

    async def join_channel(self, entity):
        if self.relay is not None:
            await self.relay.invoke()  # the request leaves for the owner
            self.reached = self.relay.push_now(_push(501, "Ann, press the button"))
        else:
            self.reached = self.client.fire(_challenge()) > 0
        await asyncio.sleep(0.08)


@pytest.mark.parametrize("path", ["relay", "own connection"])
def test_a_challenge_during_the_join_rpc_is_not_lost(cli_env, path):
    """(#2188) The subscription is up before the request leaves, on both paths: the
    anti-bot's challenge that lands while the RPC is still in flight finds a listener
    and is journaled with a zero delay, counted from the answer. A subscription opened
    after the answer is not listening yet — there the challenge is lost and the journal
    has no row for it."""
    if path == "relay":
        relay = _FakeRelay()
        result, transport = _run(
            cli_env, _SlowJoinTransport(relay=relay), "@third", "--phone", PHONE, "--yes",
            "--watch", "0.3", "--no-auto-press", relay=relay,
        )
        assert transport.reached is True
        # On the wire: the subscription is asked for before the join is.
        assert [op for op, _ in relay.calls[:2]] == ["wait.messages", "invoke"]
    else:
        client = _WatchClient()
        result, transport = _run(
            cli_env, _SlowJoinTransport(client=client), "@third", "--phone", PHONE, "--yes",
            "--watch", "0.3", "--no-auto-press", client=client,
        )
        assert transport.reached is True

    assert result.exit_code == 0, result.output
    # Counted from the answer: a challenge queued while the RPC was in flight is a
    # zero-or-near-zero delay, never a negative one (#2188 says 0–1 s for the live run).
    assert _last_line(result).startswith("challenge from @keeper_bot after 0.")
    rows = _journaled(cli_env)
    assert [row["event"] for row in rows] == ["joined", "challenge"]
    assert 0.0 <= rows[1]["delay_sec"] < 1.0


def test_a_watch_whose_owner_stopped_listening_fails_instead_of_passing_clean(cli_env):
    """(#2188) The request outlasted the subscription's headroom: the owner's window is
    over before the watch collects, nobody listened — said, exit 1, and no `clean` on
    the journal over a window that did not run."""
    relay = _FakeRelay(close_after=0.05)

    result, _ = _run(
        cli_env, _Transport(), "@third", "--phone", PHONE, "--yes", "--watch", "0.3", relay=relay
    )

    assert result.exit_code == 1
    assert "Joined/subscribed to @third as +7001 (public)." in result.stdout
    assert "watch window failed: the session owner stopped listening" in result.stderr
    assert [row["event"] for row in _journaled(cli_env)] == ["joined"]


def test_an_invite_join_watches_the_chat_the_answer_names(cli_env):
    """A join by an invite link subscribes to every chat — the answer names the chat
    only afterwards — and the collector keeps the joined chat's arrivals alone."""
    transport = _Transport(joined_chats=(CLUB,))

    result, _ = _run(
        cli_env, transport, "https://t.me/+AAAAExampleHash", "--phone", PHONE, "--yes",
        "--watch", "0.3", "--no-auto-press", script=((0.0, _challenge()),),
    )

    assert result.exit_code == 0, result.output
    assert _last_line(result).startswith("challenge from @keeper_bot after 0.")
    assert [row["event"] for row in _journaled(cli_env)] == ["joined", "challenge"]


def test_an_invite_join_whose_answer_names_the_chat_only_in_updates_watches_it(cli_env):
    """(#2448) The live invite answer leaves ``chats`` empty and names the joined chat
    by the service message's peer in ``updates``: the id is dug out, the window runs,
    and the journal rows name the pair. A user's peer in the same answer is no chat —
    skipped."""
    transport = _Transport(invite_updates=(PeerUser(ME), PeerChannel(CLOSED)))

    # --no-auto-press: the press is not this test's subject, and the plain double has
    # no message to fetch — the auto-press's honest refusal would fail the command.
    result, _ = _run(
        cli_env, transport, "https://t.me/+AAAAExampleHash", "--phone", PHONE, "--yes",
        "--watch", "0.3", "--no-auto-press", script=((0.0, _challenge(chat=CLOSED)),),
    )

    assert result.exit_code == 0, result.output
    assert _last_line(result).startswith("challenge from @keeper_bot after 0.")
    rows = _journaled(cli_env)
    assert [row["event"] for row in rows] == ["joined", "challenge"]
    assert rows[0]["chat_id"] == _mark(CLOSED)


class _NestedUpdatesTransport(_Transport):
    """The live invite answer of 2026-12-26 (#2448): ``updates`` holds another
    Updates — the update list nested one shape deeper than the flat list."""

    async def import_chat_invite(self, invite):
        return SimpleNamespace(
            chats=[],
            updates=SimpleNamespace(updates=[
                SimpleNamespace(message=SimpleNamespace(peer_id=PeerChannel(CLOSED))),
            ]),
        )


class _UnwalkableUpdatesTransport(_Transport):
    """An invite answer whose ``updates`` is no list at all — nothing walkable."""

    async def import_chat_invite(self, invite):
        return SimpleNamespace(chats=[], updates=42)


def test_an_invite_answer_with_the_update_list_nested_deeper_names_the_chat(cli_env):
    """The relayed answer carried the join's service message one shape deeper than the
    flat list; digging it raised — a join Telegram had already answered was reported as
    an error and its journal row was never written. The dig unwraps once and the join
    keeps its window and its row."""
    transport = _NestedUpdatesTransport()

    result, _ = _run(
        cli_env, transport, "https://t.me/+AAAAExampleHash", "--phone", PHONE, "--yes",
        "--watch", "0.3", "--no-auto-press", script=((0.0, _challenge(chat=CLOSED)),),
    )

    assert result.exit_code == 0, result.output
    assert _last_line(result).startswith("challenge from @keeper_bot after")
    rows = _journaled(cli_env)
    assert [row["event"] for row in rows] == ["joined", "challenge"]
    assert rows[0]["chat_id"] == _mark(CLOSED)


def test_an_unwalkable_invite_answer_costs_the_id_not_the_join(cli_env):
    """(#2173) Telegram answered the join; an answer shape nothing can walk costs its
    id — the join is still reported as happened (with the honest watch skip), never as
    an error a caller would run again."""
    transport = _UnwalkableUpdatesTransport()

    result, _ = _run(cli_env, transport, "https://t.me/+AAAAExampleHash", "--phone", PHONE, "--yes", "--watch", "0.3")

    assert result.exit_code == 0, result.output
    assert "Watch skipped: the join's answer named no chat." in result.stdout
    assert [row["event"] for row in _journaled(cli_env)] == ["joined"]
    assert [row["chat_id"] for row in _journaled(cli_env)] == [None]


# --------------------------------------------------------------------------- #
# the sweep of pending requests (#2187)
# --------------------------------------------------------------------------- #


@pytest.mark.anyio
async def test_the_sweep_journals_an_approval_and_leaves_a_wait_alone(db):
    """(#2187) The worker process asks the same question the queue does, with no pass
    running: an approval since is journaled as the queue journals it, a request still
    waiting is left alone."""
    from tg_agent.services.join_watch import sweep_pending_requests

    await _seed(db, CLUB, "requested", _at(6), target="@club")  # approved since
    await _seed(db, WAITS, "requested", _at(7), target="@waits")  # still waiting
    transport = _Transport(answers={WAITS: errors.UserNotParticipantError(None)})
    pool = _pool(transport, phones=(PHONE,))

    problems = await sweep_pending_requests(pool, db.repos.join_log)

    assert problems == []
    rows = await _rows(db)
    assert [row["event"] for row in rows if row["chat_id"] == _mark(CLUB)] == ["requested", "joined"]
    assert [row["event"] for row in rows if row["chat_id"] == _mark(WAITS)] == ["requested"]
    # The approval is the queue's own: the requester is remembered as the reading account.
    pool.remember_channel_phone.assert_awaited_once_with(CLUB, PHONE)


@pytest.mark.anyio
async def test_the_sweep_names_a_chat_whose_account_is_not_connected(db):
    """(#2187) An account that is not connected is said, and the other chats still go
    through."""
    from tg_agent.services.join_watch import sweep_pending_requests

    await _seed(db, CLUB, "requested", _at(6), phone=OTHER)
    pool = _pool(_Transport(), phones=(PHONE,))

    problems = await sweep_pending_requests(pool, db.repos.join_log)

    assert problems == [f"account +7999 is not connected — chat {_mark(CLUB)} not checked"]
    assert [row["event"] for row in await _rows(db, OTHER)] == ["requested"]


# --------------------------------------------------------------------------- #
# dialogs join-status --refresh
# --------------------------------------------------------------------------- #


def test_refresh_re_checks_each_joined_chat_once_and_journals_what_changed(cli_env):
    """An admin may lift a restriction, an anti-bot may mute later: the journal follows.
    A pair whose standing did not change gets no row — a pending human check is not
    ours to confirm, a request still waiting is left to the queue."""
    transport = _Transport(answers={
        WAITS: errors.UserNotParticipantError(None),  # still waiting
        NEWS: _banned(), CLOSED: errors.UserNotParticipantError(None), FORUM: _banned(), OLDER: _banned(),
    })

    def _stamp(hour: int) -> dict:
        return {"at": _at(hour)}

    _seeded(
        cli_env,
        (WAITS, "requested", _stamp(6)),
        (NEWS2, "requested", {**_stamp(14), "target": "@news2"}),  # approved since, where the queue never looked
        (CLUB, "joined", _stamp(7)),  # never checked: a member
        (NEWS, "clean", _stamp(8)),  # muted since
        (CLOSED, "restricted", _stamp(9)),  # out since
        (FORUM, "challenge", {**_stamp(10), "bot_username": "@keeper_bot", "delay_sec": 2.0}),  # muted since
        (OLDER, "restricted", _stamp(11)),  # still muted
        (LIFTED, "restricted", _stamp(12)),  # a member again
        (PENDING, "challenge", {**_stamp(13), "bot_username": "@keeper_bot", "delay_sec": 3.0}),  # still a member
    )
    pools: list = []

    result, init_pool = _status(cli_env, "--refresh", "--format", "json", transport=transport, pools=pools)

    assert result.exit_code == 0, result.output
    init_pool.assert_called_once()
    assert sorted(chat for chat, _ in transport.status_requests) == [
        CLUB, NEWS, CLOSED, WAITS, FORUM, OLDER, LIFTED, PENDING, NEWS2,
    ]
    assert {item["chat_id"]: item["event"] for item in json.loads(result.stdout)} == {
        _mark(WAITS): "requested", _mark(NEWS2): "joined",
        _mark(CLUB): "clean", _mark(NEWS): "restricted",
        _mark(CLOSED): "kicked", _mark(FORUM): "restricted", _mark(OLDER): "restricted",
        _mark(LIFTED): "clean", _mark(PENDING): "challenge",
    }
    rows = _journaled(cli_env)
    journal: dict[int, list[str]] = {}
    for row in rows:
        journal.setdefault(row["chat_id"], []).append(row["event"])
    assert journal == {
        _mark(WAITS): ["requested"], _mark(NEWS2): ["requested", "joined"],
        _mark(CLUB): ["joined", "clean"],
        _mark(NEWS): ["clean", "restricted"], _mark(CLOSED): ["restricted", "kicked"],
        # stayed as it was — nothing written:
        _mark(OLDER): ["restricted"], _mark(PENDING): ["challenge"],
        # the lifted restriction is a clean member again:
        _mark(LIFTED): ["restricted", "clean"],
        _mark(FORUM): ["challenge", "restricted"],
    }
    # A mute under a pending challenge keeps what needs the human check on its row.
    restricted = next(row for row in rows if row["chat_id"] == _mark(FORUM) and row["event"] == "restricted")
    assert (restricted["bot_username"], restricted["delay_sec"]) == ("@keeper_bot", 2.0)
    # The approval the refresh journaled is the queue's: it names the request, carries
    # what the join was asked by, and the requester is remembered as the reading account.
    request, approval = [row for row in rows if row["chat_id"] == _mark(NEWS2)]
    assert (approval["approves_request"], approval["target"]) == (request["id"], "@news2")
    pools[0].remember_channel_phone.assert_awaited_once_with(NEWS2, PHONE)


def test_refresh_leaves_an_invite_link_request_alone(cli_env):
    """A request sent through an invite link names no chat in the journal: there is nothing
    to ask and nothing that updates the row — it must not fail every refresh, forever."""
    asyncio.run(
        cli_env.repos.join_log.record(
            phone=PHONE, chat_id=None, event="requested", at=T1, target="https://t.me/+AAAAExampleHash"
        )
    )
    transport = _Transport()

    result, _ = _status(cli_env, "--refresh", transport=transport)

    assert result.exit_code == 0, result.output
    assert transport.status_requests == []
    assert [(row["event"], row["chat_id"]) for row in _journaled(cli_env)] == [("requested", None)]


def test_refresh_leaves_a_basic_group_alone(cli_env):
    """`channels.getParticipant` is for channels and supergroups: a basic group's pair is
    neither asked nor reported — it must not fail every refresh of the journal."""
    asyncio.run(
        cli_env.repos.join_log.record(phone=PHONE, chat_id=BASIC_GROUP, event="joined", at=T1)
    )
    transport = _Transport()

    result, _ = _status(cli_env, "--refresh", transport=transport)

    assert result.exit_code == 0, result.output
    assert transport.status_requests == []
    assert [row["event"] for row in _journaled(cli_env)] == ["joined"]


def test_a_pressed_pair_is_rechecked_and_closed_clean(cli_env):
    """(#2297) The press claims the check was passed: a re-check that finds the account
    a member journals `clean`, and the chain challenge → pressed → clean reads whole."""
    transport = _Transport()

    _seeded(
        cli_env,
        (PRESSED, "challenge", {"at": _at(8), "bot_username": "@keeper_bot", "delay_sec": 0.8, "message_id": 501}),
        (PRESSED, "pressed", {"at": _at(9), "bot_username": "@keeper_bot", "message_id": 501}),
    )
    result, _ = _status(cli_env, "--refresh", "--format", "json", transport=transport)

    assert result.exit_code == 0, result.output
    assert transport.status_requests == [(PRESSED, None)]
    assert {item["chat_id"]: item["event"] for item in json.loads(result.stdout)} == {_mark(PRESSED): "clean"}
    assert [row["event"] for row in _journaled(cli_env)] == ["challenge", "pressed", "clean"]


def _pressed_then_muted(cli_env) -> _Transport:
    """A pair whose challenge was pressed and which a re-check then finds still muted:
    the transport answers `restricted`, the pair stands in `challenge` → `pressed`."""
    _seeded(
        cli_env,
        (PRESSED, "challenge", {"at": _at(8), "bot_username": "@keeper_bot", "delay_sec": 0.8, "message_id": 501}),
        (PRESSED, "pressed", {"at": _at(9), "bot_username": "@keeper_bot", "message_id": 501}),
    )
    return _Transport(_banned())


def test_a_pressed_pair_the_chat_still_mutes_keeps_the_challenge_on_its_restriction_row(cli_env):
    """(#2297) A re-check that finds a pressed challenge still restricted journals the
    restriction with the challenge — its bot and its message, as under an unpressed one;
    only the delay is not there to carry, a pressed row storing none."""
    transport = _pressed_then_muted(cli_env)

    result, _ = _status(cli_env, "--refresh", "--format", "json", transport=transport)

    assert result.exit_code == 0, result.output
    rows = _journaled(cli_env)
    assert [row["event"] for row in rows] == ["challenge", "pressed", "restricted"]
    assert (rows[-1]["bot_username"], rows[-1]["message_id"], rows[-1]["delay_sec"]) == ("@keeper_bot", 501, None)


def test_the_join_status_table_names_a_pressed_pair_the_chat_still_mutes(cli_env):
    """(#2297, review) The table prints that pair without failing — at the refresh that
    wrote the row and at every later reading: a pressed row stores no delay, and the
    line used to format the missing number and fail the whole command."""
    transport = _pressed_then_muted(cli_env)
    said = "restricted; challenge from @keeper_bot — needs a human check"

    refreshed, _ = _status(cli_env, "--refresh", transport=transport)
    assert refreshed.exit_code == 0, refreshed.output
    assert said in next(row for row in refreshed.stdout.splitlines() if PHONE in row)

    table, _ = _status(cli_env, transport=transport)
    assert table.exit_code == 0, table.output
    assert said in next(row for row in table.stdout.splitlines() if PHONE in row)


def test_refresh_shows_member_restricted_or_out_per_chat(cli_env):
    transport = _Transport(answers={NEWS: _banned(), CLOSED: errors.UserNotParticipantError(None)})
    asyncio.run(cli_env.add_channel(Channel(channel_id=CLUB, title="Club", username="club")))
    asyncio.run(cli_env.add_channel(Channel(channel_id=NEWS, title="News", username="somenews")))
    asyncio.run(cli_env.add_channel(Channel(channel_id=CLOSED, title="Closed club")))
    _seeded(cli_env, (CLUB, "joined"), (NEWS, "clean"), (CLOSED, "restricted"))

    result, _ = _status(cli_env, "--refresh", transport=transport)

    assert result.exit_code == 0, result.output
    lines = result.stdout.splitlines()
    club = next(line for line in lines if "@club" in line)
    news = next(line for line in lines if "@somenews" in line)
    closed = next(line for line in lines if "Closed club" in line)
    assert "clean" in club and "member" in club
    assert "restricted" in news
    assert "kicked" in closed and "not a member" in closed


def test_refresh_names_a_chat_it_could_not_check_and_fails(cli_env):
    """The pair keeps its row, the line says why nothing was checked, and the exit code
    says the report is not complete."""
    asyncio.run(_seed(cli_env, CLUB, "joined", phone=OTHER))

    result, _ = _status(cli_env, "--refresh", transport=_Transport(), phones=(PHONE,))

    assert result.exit_code == 1
    assert "refresh incomplete" in result.stderr and "account not connected" in result.stderr
    assert [row["event"] for row in _journaled(cli_env, OTHER)] == ["joined"]


def test_refresh_names_a_row_the_database_refused_and_fails(cli_env):
    """Checked, but the record of it was refused (#2173): said on stderr, the pair keeps
    its row, the exit code says the refresh did not settle."""
    _seeded(cli_env, (CLUB, "joined"))

    async def _refuse(**fields):
        raise RuntimeError("disk full")

    with patch.object(cli_env.repos.join_log, "record", side_effect=_refuse):
        result, _ = _status(cli_env, "--refresh")

    assert result.exit_code == 1
    assert "refresh incomplete" in result.stderr
    assert "the `clean` row of the join journal was not written: disk full" in result.stderr
    assert [row["event"] for row in _journaled(cli_env)] == ["joined"]


def test_refresh_opens_a_pool_only_when_asked(cli_env):
    _seeded(cli_env, (CLUB, "joined"))

    plain, init_pool = _status(cli_env)
    assert plain.exit_code == 0, plain.output
    init_pool.assert_not_called()

    refreshed, init_pool = _status(cli_env, "--refresh")
    assert refreshed.exit_code == 0, refreshed.output
    init_pool.assert_called_once()


def test_a_chat_with_a_title_is_named_by_it_before_the_link(cli_env):
    """The #2165 note: a private group the dialog cache knows by title was named by the
    invite link it was asked by. The better name wins: @username, title, link, id."""
    link = "https://t.me/+AAAAExampleHash"
    asyncio.run(
        cli_env.repos.dialog_cache.replace_dialogs(
            PHONE, [{"channel_id": CLUB, "title": "Hobby chat", "username": None, "channel_type": "supergroup"}]
        )
    )
    asyncio.run(_seed(cli_env, CLUB, "joined", T1, target=link))

    result, _ = _status(cli_env)

    assert result.exit_code == 0, result.output
    line = next(row for row in result.stdout.splitlines() if PHONE in row)
    assert "Hobby chat" in line and link not in line


# --------------------------------------------------------------------------- #
# the join request sent through an invite link (#2165): the transition by the target
# --------------------------------------------------------------------------- #


def _invite_answer(chat: Any = None) -> SimpleNamespace:
    """What ``messages.checkChatInvite`` answers: ``ChatInviteAlready`` carries the chat
    the link stood for once the account is in it; without one the request still waits."""
    return SimpleNamespace(chat=chat)


def _club_channel() -> types.Channel:
    return types.Channel(id=CLUB, access_hash=9, title="Club", photo=types.ChatPhotoEmpty(), date=NOW,
                         megagroup=True)


@pytest.mark.anyio
async def test_the_transport_sends_check_chat_invite_as_its_own_priced_operation(caplog, monkeypatch):
    """One ``messages.checkChatInvite`` for the link a join request was asked by (#2165):
    a one-shot read at the tag its registered siblings take, no "not registered"
    fallback (the #1784 guard)."""

    class _Client:
        def __init__(self):
            self.requests: list[Any] = []

        async def __call__(self, request):
            self.requests.append(request)
            return _invite_answer(_club_channel())

    client = _Client()
    gate = TelegramRateLimitGate()
    session = TelegramTransportSession(
        client, disconnect_on_close=False, phone=PHONE, pool=SimpleNamespace(_rate_limit_gate=gate)
    )
    operations: list[str] = []
    run = session._run

    async def _spied(operation, awaitable, **kwargs):
        operations.append(operation)
        return await run(operation, awaitable, **kwargs)

    monkeypatch.setattr(session, "_run", _spied)

    with caplog.at_level(logging.WARNING):
        answer = await session.check_chat_invite("AAAAExampleHash")

    assert operations == ["telegram_check_chat_invite"]
    (request,) = client.requests
    assert isinstance(request, CheckChatInviteRequest)
    assert request.hash == "AAAAExampleHash"
    assert answer.chat.id == CLUB
    assert cast(Any, gate.snapshot(PHONE))["categories"]["default"]["used"] == 1
    assert not [record for record in caplog.records if "not registered" in record.getMessage()]


@pytest.mark.anyio
async def test_the_sweep_follows_an_invite_link_request_whose_account_is_in_the_chat_now(db):
    """(#2165, the PR 2166 note) A request by an invite link names no chat; the link it
    was asked by does. Approved since — the link answers the chat, the standing confirms
    the account is in — the pair is settled the way the queue settles an id-bearing one:
    ``joined`` naming the request, the requester remembered, the standing journaled."""
    from tg_agent.services.join_watch import sweep_pending_requests

    link = "https://t.me/+AAAAExampleHash"
    await _seed(db, None, "requested", _at(6), target=link)
    transport = _Transport(invite_answer=_invite_answer(_club_channel()))
    pool = _pool(transport, phones=(PHONE,))

    problems = await sweep_pending_requests(pool, db.repos.join_log)

    assert problems == []
    assert transport.invite_requests == ["AAAAExampleHash"]
    rows = await _rows(db)
    request = rows[0]
    assert [row["event"] for row in rows] == ["requested", "joined"]
    assert (rows[-1]["chat_id"], rows[-1]["target"], rows[-1]["approves_request"]) == (
        _mark(CLUB), link, request["id"],
    )
    # The request is settled — it names no chat to group into, and the approval names
    # it: no listing reads it as a pair waiting for an admin for ever (#2165).
    assert await db.repos.join_log.latest_per_chat(events=("requested",)) == []
    # The approval is the queue's own: the requester is remembered as the reading account.
    pool.remember_channel_phone.assert_awaited_once_with(CLUB, PHONE)


@pytest.mark.anyio
async def test_an_invite_request_whose_account_is_not_in_the_chat_yet_is_left_waiting(db):
    """The link answering the chat is not a membership: Telegram may name the chat to an
    account whose request is still pending. Only the standing journals ``joined`` — a
    ``left`` standing writes nothing, and the pair waits as before."""
    from tg_agent.services.join_watch import sweep_pending_requests

    await _seed(db, None, "requested", _at(6), target="https://t.me/+AAAAExampleHash")
    transport = _Transport(
        invite_answer=_invite_answer(_club_channel()),
        answers={CLUB: errors.UserNotParticipantError(None)},
    )
    pool = _pool(transport, phones=(PHONE,))

    problems = await sweep_pending_requests(pool, db.repos.join_log)

    assert problems == []
    assert [row["event"] for row in await _rows(db)] == ["requested"]
    pool.remember_channel_phone.assert_not_awaited()


@pytest.mark.anyio
async def test_the_sweep_leaves_an_invite_request_whose_link_still_waits_alone(db):
    """A link that names no chat yet — the request still waits for an admin — asks no
    standing and journals nothing: the wait is the designed outcome."""
    from tg_agent.services.join_watch import sweep_pending_requests

    await _seed(db, None, "requested", _at(6), target="https://t.me/+AAAAExampleHash")
    transport = _Transport(invite_answer=_invite_answer())  # no chat: still waiting
    pool = _pool(transport, phones=(PHONE,))

    problems = await sweep_pending_requests(pool, db.repos.join_log)

    assert problems == []
    assert transport.status_requests == []
    assert [row["event"] for row in await _rows(db)] == ["requested"]


@pytest.mark.anyio
async def test_the_sweep_names_an_invite_request_whose_account_is_not_connected(db):
    """A pair whose account is off is said, like an id-bearing one: silence every five
    minutes would hide the request behind a dead account."""
    from tg_agent.services.join_watch import sweep_pending_requests

    await _seed(db, None, "requested", _at(6), phone=OTHER, target="https://t.me/+AAAAExampleHash")
    pool = _pool(_Transport(), phones=(PHONE,))

    problems = await sweep_pending_requests(pool, db.repos.join_log)

    assert len(problems) == 1 and "+7999" in problems[0] and "not connected" in problems[0]
    assert [row["event"] for row in await _rows(db, OTHER)] == ["requested"]


@pytest.mark.anyio
async def test_the_sweep_names_an_invite_request_whose_link_refuses(db):
    """A link that went dead — revoked, expired — is one problem for the sweep, and the
    pair keeps its row: a refusal is no verdict on the request."""
    from tg_agent.services.join_watch import sweep_pending_requests

    link = "https://t.me/+AAAAExampleHash"
    await _seed(db, None, "requested", _at(6), target=link)
    transport = _Transport(invite_answer=errors.InviteHashExpiredError(None))
    pool = _pool(transport, phones=(PHONE,))

    problems = await sweep_pending_requests(pool, db.repos.join_log)

    assert len(problems) == 1 and link in problems[0]
    assert [row["event"] for row in await _rows(db)] == ["requested"]


def test_refresh_follows_an_invite_link_request_through_the_link(cli_env):
    """(#2165) ``join-status --refresh`` settles an invite-link request the sweep's way:
    the link names the chat, the standing confirms it, the journal follows. The row the
    older build left alone forever now ends its wait."""
    link = "https://t.me/+AAAAExampleHash"
    asyncio.run(
        cli_env.repos.join_log.record(phone=PHONE, chat_id=None, event="requested", at=T1, target=link)
    )
    transport = _Transport(invite_answer=_invite_answer(_club_channel()))

    result, _ = _status(cli_env, "--refresh", "--format", "json", transport=transport)

    assert result.exit_code == 0, result.output
    assert transport.invite_requests == ["AAAAExampleHash"]
    (item,) = json.loads(result.stdout)
    assert (item["chat_id"], item["event"], item["target"]) == (_mark(CLUB), "joined", link)
    rows = _journaled(cli_env)
    request = rows[0]
    assert [row["event"] for row in rows] == ["requested", "joined"]
    assert (rows[-1]["chat_id"], rows[-1]["approves_request"]) == (_mark(CLUB), request["id"])


def test_refresh_names_an_invite_request_its_link_refuses_and_fails(cli_env):
    """A link that cannot be asked is said on stderr, and the exit code says the report
    is not complete (#2058) — a silent `requested` pair for ever is not an answer."""
    link = "https://t.me/+AAAAExampleHash"
    asyncio.run(
        cli_env.repos.join_log.record(phone=PHONE, chat_id=None, event="requested", at=T1, target=link)
    )
    transport = _Transport(invite_answer=errors.InviteHashInvalidError(None))

    result, _ = _status(cli_env, "--refresh", transport=transport)

    assert result.exit_code == 1
    assert "refresh incomplete" in result.stderr and link in result.stderr
    assert [row["event"] for row in _journaled(cli_env)] == ["requested"]


@pytest.mark.anyio
async def test_an_invite_approval_is_not_a_second_join_for_the_limit(db):
    """The approval the link's follow journals names the request (``approves_request``):
    the pair spends one join, as an id-bearing approval does."""
    request_id = await db.repos.join_log.record(
        phone=PHONE, chat_id=None, event="requested", at=_ago(hours=3), target="https://t.me/+AAAAExampleHash"
    )
    await db.repos.join_log.record(
        phone=PHONE, chat_id=_mark(CLUB), event="joined", at=_ago(hours=1),
        target="https://t.me/+AAAAExampleHash", approves_request=request_id,
    )

    rows = await db.repos.join_log.joins_since(PHONE, since=_ago(hours=24))

    assert [row["event"] for row in rows] == ["requested"]


@pytest.mark.parametrize("chats", [42, True, "invalid", {"id": 1}])
def test_malformed_invite_chats_preserves_answered_join_audit(cli_env, chats):
    """Malformed optional response metadata must not lose the acknowledged audit row."""
    class MalformedChatsTransport(_Transport):
        async def import_chat_invite(self, invite):
            return SimpleNamespace(chats=chats, updates=[])

    result, _ = _run(
        cli_env, MalformedChatsTransport(), "https://t.me/+AAAAExampleHash", "--phone", PHONE, "--yes",
        "--watch", "0", "--no-auto-press",
    )
    assert result.exit_code == 0, result.output
    rows = _journaled(cli_env)
    assert [row["event"] for row in rows] == ["joined"]
    assert [row["chat_id"] for row in rows] == [None]
