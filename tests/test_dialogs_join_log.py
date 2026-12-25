"""`dialogs join` keeps a join journal and limits an account to two joins in 24 h (#2154).

Fake/harness only: no live Telegram. The transport is a double that resolves every
identifier to one peer and joins or raises as told; the commands run as the production
Typer ``app`` over ``CliRunner`` with a tmp-dir DB through ``cli_env``.

A join Telegram answered is reported with whatever its record could not keep
(#2173): the write failures are SQLite triggers, as in the owner's live run.
"""

from __future__ import annotations

import asyncio
import json
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from telethon.errors import InviteRequestSentError
from telethon.tl.functions.channels import JoinChannelRequest
from telethon.tl.types import InputChannel, PeerChannel
from telethon_floodgate import TelegramRpcDeferredError
from typer.testing import CliRunner

from tg_agent.cli.typer_app import app
from tg_agent.models import Channel, TelegramCommand, TelegramCommandStatus
from tg_agent.services.telegram_actions import TelegramActionService
from tg_agent.services.telegram_command_dispatcher import TelegramCommandDispatcher
from tg_agent.telegram.relay import error_payload, rebuild_error

#: Bare ids as the catalogs keep them; the journal stores each one as ``-100<bare>``.
CLUB = 2000000001  # a public supergroup
NEWS = 2000000002  # a channel
PHONE, OTHER = "+7001", "+7999"

#: Fixed stamps of the report tests, oldest first.
T1 = datetime(2026, 12, 6, 5, 0, tzinfo=timezone.utc)
T2 = datetime(2026, 12, 6, 6, 0, tzinfo=timezone.utc)
T3 = datetime(2026, 12, 6, 7, 0, tzinfo=timezone.utc)
T4 = datetime(2026, 12, 6, 8, 0, tzinfo=timezone.utc)

#: The JSON schema of ``dialogs join-status``: every item carries exactly these keys, in this order.
FIELDS = (
    "at", "phone", "chat_id", "target", "username", "title", "event",
    "bot_username", "delay_sec", "watched_sec", "message_id", "text",
)

#: The owner's live form of #2173: SQLite refuses a write after Telegram answered
#: the join. A real trigger, as in the collection write failures (#2149).
_REFUSAL = "synthetic write failure"
_REFUSALS = {
    "join_log": (
        "CREATE TRIGGER refuse_join_log BEFORE INSERT ON join_log "
        f"BEGIN SELECT RAISE(ABORT, '{_REFUSAL}'); END"
    ),
    "dialog_cache": (
        "CREATE TRIGGER refuse_dialog_cache BEFORE DELETE ON dialog_cache "
        f"BEGIN SELECT RAISE(ABORT, '{_REFUSAL}'); END"
    ),
}
#: One cached dialog of the account: a trigger fires per deleted row, so the
#: cache clear must have a row to refuse.
_CACHED = {"channel_id": CLUB, "title": "Club", "username": "club", "channel_type": "supergroup"}

JOINED_LINE = "Joined/subscribed to @third as +7001 (public)."
REQUESTED_LINE = (
    "Join request sent to @third as +7001 (public) — it waits for an admin's approval; "
    "the collection daemon follows the request."
)
JOURNAL_NOTE = (
    "Join journal not written, the record needs reconciliation: synthetic write failure. "
    "Telegram {answered}, but the join limit does not count it and `dialogs join-status` "
    "will not list it. Do not send a second {again} to recover the record."
)
CACHE_NOTE = (
    "Dialog cache not cleared after the join: synthetic write failure — run "
    f"`dialogs refresh --phone {PHONE}` before trusting `dialogs list`."
)


def _mark(bare: int) -> int:
    return int(f"-100{bare}")


def _ago(**kwargs) -> datetime:
    return datetime.now(timezone.utc) - timedelta(**kwargs)


async def _record(db, phone, chat_id, event, at, **fields) -> None:
    """One journal event; ``chat_id`` is a bare id (``None`` names no chat), ``at`` a moment."""
    marked = None if chat_id is None else _mark(chat_id)
    await db.repos.join_log.record(phone=phone, chat_id=marked, event=event, at=at, **fields)


def _seed(db, *args, **kwargs) -> None:
    asyncio.run(_record(db, *args, **kwargs))


async def _events(db, phone=PHONE) -> list[str]:
    """The account's joined/requested events of the last 24 h, oldest first."""
    rows = await db.repos.join_log.joins_since(phone, since=_ago(hours=24))
    return [row["event"] for row in rows]


def _journaled(db, phone=PHONE) -> list[str]:
    return asyncio.run(_events(db, phone))


class _Transport:
    """A client double: every identifier resolves to one peer; ``join_channel`` joins or raises."""

    def __init__(self, *, outcome: BaseException | None = None):
        self.peer = PeerChannel(CLUB)
        self.outcome = outcome
        self.join_calls = 0

    async def get_input_entity(self, identifier):
        return self.peer

    async def get_entity(self, identifier):
        return self.peer

    async def join_channel(self, entity):
        self.join_calls += 1
        if self.outcome is not None:
            raise self.outcome

    async def import_chat_invite(self, invite):
        self.join_calls += 1
        if self.outcome is not None:
            raise self.outcome
        return SimpleNamespace(chats=[self.peer])


def _pool(transport, db=None) -> MagicMock:
    pool = MagicMock()
    pool.clients = {PHONE: object(), OTHER: object()}
    pool.get_native_client_by_phone = AsyncMock(return_value=(transport, PHONE))
    pool.release_client = AsyncMock()
    pool.disconnect_all = AsyncMock()
    if db is not None:
        pool._db = db  # the dialog cache a join clears is this store's
    return pool


async def _refuse(db, *tables: str) -> None:
    """Make SQLite refuse every write to ``tables`` of ``db``."""
    if "dialog_cache" in tables:
        await db.repos.dialog_cache.replace_dialogs(PHONE, [_CACHED])
    for table in tables:
        await db.execute(_REFUSALS[table])


def _run(cli_env, transport, *argv):
    """``dialogs join …`` over the production app; one DB for every call of a test."""
    pool = _pool(transport, cli_env)

    async def _init_pool(config, db, **_kwargs):
        from tg_shared.auth import TelegramAuth

        return TelegramAuth(0, ""), pool

    with patch.object(cli_env, "close", new=AsyncMock()), patch(
        "tg_agent.cli.commands.dialogs.runtime.init_pool", side_effect=_init_pool
    ):
        return CliRunner().invoke(app, ["dialogs", "join", *argv])


def _status(cli_env, *argv):
    with patch.object(cli_env, "close", new=AsyncMock()):
        return CliRunner().invoke(app, ["dialogs", "join-status", *argv])


def _items(cli_env, *argv) -> list[dict]:
    result = _status(cli_env, "--format", "json", *argv)
    assert result.exit_code == 0, result.output
    return json.loads(result.stdout)


def _seed_report(cli_env) -> None:
    """Three account x chat pairs: a joined chat that got a challenge, a pending request, another account."""
    _seed(cli_env, PHONE, CLUB, "joined", T2)
    _seed(cli_env, PHONE, CLUB, "challenge", T3, bot_username="@keeper_bot", delay_sec=2.0,
          message_id=7, text="Press the button")
    _seed(cli_env, PHONE, NEWS, "requested", T1, target="@news")
    _seed(cli_env, OTHER, NEWS, "joined", T4)
    asyncio.run(cli_env.add_channel(Channel(channel_id=CLUB, title="Club", username="club")))


# --------------------------------------------------------------------------- #
# the journal
# --------------------------------------------------------------------------- #


async def test_the_window_holds_the_account_s_joined_and_requested_rows_oldest_first(db):
    """Only a join that reached Telegram counts: a ``challenge`` is a verdict, not a join."""
    await _record(db, PHONE, CLUB, "joined", _ago(hours=25))
    await _record(db, PHONE, CLUB, "challenge", _ago(hours=3), bot_username="@keeper_bot", delay_sec=2)
    await _record(db, PHONE, NEWS, "requested", _ago(hours=23, minutes=59))
    await _record(db, OTHER, CLUB, "joined", _ago(hours=1))

    rows = await db.repos.join_log.joins_since(PHONE, since=_ago(hours=24))

    assert [(row["event"], row["chat_id"]) for row in rows] == [("requested", _mark(NEWS))]


async def test_the_window_edge_is_inside(db):
    edge = _ago(hours=10)
    await _record(db, "+7005", CLUB, "joined", edge)

    inside = await db.repos.join_log.joins_since("+7005", since=edge)
    outside = await db.repos.join_log.joins_since("+7005", since=edge + timedelta(microseconds=1))

    assert [len(inside), len(outside)] == [1, 0]


async def test_rows_that_name_no_chat_are_pairs_of_their_own(db):
    await _record(db, PHONE, None, "requested", T1)
    await _record(db, PHONE, None, "requested", T2)
    await _record(db, PHONE, CLUB, "joined", T3)

    rows = await db.repos.join_log.latest_per_chat()

    assert [(row["chat_id"], row["event"]) for row in rows] == [
        (_mark(CLUB), "joined"), (None, "requested"), (None, "requested"),
    ]


async def test_a_request_an_approval_names_is_no_longer_a_pair_waiting(db):
    """(#2165) A request an approval names (``approves_request``) is settled wherever the
    approval was journaled — a request by an invite link names no chat to group into, so
    without this it would read as waiting for an admin for ever. The pairs that still
    wait, and every other event, are listed as before."""
    request_id = await db.repos.join_log.record(
        phone=PHONE, chat_id=None, event="requested", at=T1, target="https://t.me/+AAAAExampleHash"
    )
    waiting_id = await db.repos.join_log.record(
        phone=PHONE, chat_id=None, event="requested", at=T2, target="https://t.me/+BBBBExampleHash"
    )
    await _record(db, PHONE, CLUB, "joined", T3, target="https://t.me/+AAAAExampleHash", approves_request=request_id)

    rows = await db.repos.join_log.latest_per_chat()
    assert [(row["chat_id"], row["event"]) for row in rows] == [
        (_mark(CLUB), "joined"), (None, "requested"),
    ]
    assert rows[-1]["id"] == waiting_id
    waiting = await db.repos.join_log.latest_per_chat(events=("requested",))
    assert [row["id"] for row in waiting] == [waiting_id]
    # An account's own join of the chat after a declined request is a join like any
    # other: its row names no request and settles nothing.
    await _record(db, OTHER, None, "requested", T2)
    await _record(db, OTHER, NEWS, "joined", T3)
    own = await db.repos.join_log.latest_per_chat(phone=OTHER)
    assert [(row["chat_id"], row["event"]) for row in own] == [(_mark(NEWS), "joined"), (None, "requested")]


async def test_the_latest_event_of_a_pair_is_its_status(db):
    await _record(db, PHONE, CLUB, "joined", _ago(hours=2))
    await _record(db, PHONE, CLUB, "challenge", _ago(hours=1), bot_username="@keeper_bot", delay_sec=2)
    await _record(db, PHONE, NEWS, "joined", _ago(hours=3))
    await _record(db, OTHER, NEWS, "joined", _ago(minutes=30))

    rows = await db.repos.join_log.latest_per_chat()

    assert [(row["phone"], row["chat_id"], row["event"]) for row in rows] == [
        (OTHER, _mark(NEWS), "joined"), (PHONE, _mark(CLUB), "challenge"), (PHONE, _mark(NEWS), "joined"),
    ]
    own = await db.repos.join_log.latest_per_chat(phone=PHONE)
    assert [(row["chat_id"], row["event"]) for row in own] == [(_mark(CLUB), "challenge"), (_mark(NEWS), "joined")]


async def test_the_labels_a_pair_pressed_are_read_whatever_its_status(db):
    """(#2297) A later press of the chat matches by the pair's `pressed` rows — by event,
    not by status: a pair a re-check closed `clean`, or one standing in a new challenge,
    keeps what it pressed. Another chat's and another account's labels are not its own,
    and a label pressed twice is one needle."""
    for event, fields in (
        ("joined", {}),
        ("challenge", {"bot_username": "@keeper_bot", "message_id": 9}),
        ("pressed", {"bot_username": "@keeper_bot", "message_id": 9, "text": "Открой дверь"}),
        ("pressed", {"bot_username": "@keeper_bot", "message_id": 10, "text": "Открой дверь"}),
        ("clean", {}),
        ("challenge", {"bot_username": "@keeper_bot", "message_id": 11}),
    ):
        await _record(db, PHONE, CLUB, event, _ago(hours=1), **fields)
    await _record(db, PHONE, NEWS, "pressed", _ago(hours=1), bot_username="@keeper_bot", message_id=3, text="Нажми")
    await _record(
        db, OTHER, NEWS, "pressed", _ago(hours=1), bot_username="@keeper_bot", message_id=4, text="Чужая метка"
    )

    repo = db.repos.join_log

    assert await repo.pressed_labels(phone=PHONE, chat_id=_mark(CLUB)) == ["Открой дверь"]
    assert await repo.pressed_labels(phone=PHONE, chat_id=_mark(NEWS)) == ["Нажми"]
    assert await repo.pressed_labels(phone=OTHER, chat_id=_mark(CLUB)) == []


async def test_a_tracked_chat_is_named_from_the_catalog(db):
    await db.add_channel(Channel(channel_id=CLUB, title="Club", username="club"))
    await _record(db, PHONE, CLUB, "joined", _ago(hours=1))
    await _record(db, PHONE, NEWS, "joined", _ago(hours=2))

    rows = await db.repos.join_log.latest_per_chat()
    await db.repos.join_log.describe(rows)

    assert [(row["username"], row["title"]) for row in rows] == [("club", "Club"), (None, None)]


async def test_an_untracked_chat_is_named_from_any_account_s_dialogs(db):
    await db.repos.dialog_cache.replace_dialogs(
        OTHER, [{"channel_id": NEWS, "title": "Hobby chat", "username": "hobbychat", "channel_type": "supergroup"}]
    )
    await _record(db, PHONE, NEWS, "joined", _ago(hours=2))

    rows = await db.repos.join_log.latest_per_chat()
    await db.repos.join_log.describe(rows)

    assert [(row["username"], row["title"]) for row in rows] == [("hobbychat", "Hobby chat")]


# --------------------------------------------------------------------------- #
# the join funnel: the limit
# --------------------------------------------------------------------------- #


@pytest.mark.anyio
async def test_a_third_join_in_24_h_is_refused_before_telegram(db):
    from tg_agent.services.telegram_actions import JoinLimitExceededError

    await _record(db, PHONE, CLUB, "joined", _ago(hours=2))
    await _record(db, PHONE, NEWS, "requested", _ago(hours=1))
    transport = _Transport()
    pool = _pool(transport)

    with pytest.raises(JoinLimitExceededError) as refused:
        await TelegramActionService(pool, db).join_dialog(phone=PHONE, target="@third")

    # Nothing was asked of the pool and nothing of Telegram; the journal did not grow.
    pool.get_native_client_by_phone.assert_not_awaited()
    assert transport.join_calls == 0
    assert await _events(db) == ["joined", "requested"]
    text = str(refused.value)
    for part in (PHONE, "2 joins", str(CLUB), str(NEWS), "joined", "requested"):
        assert part in text, text


@pytest.mark.anyio
async def test_a_join_older_than_the_window_does_not_count(db):
    await _record(db, PHONE, CLUB, "joined", _ago(hours=24, seconds=30))
    await _record(db, PHONE, NEWS, "joined", _ago(hours=24, seconds=20))
    transport = _Transport()

    result = await TelegramActionService(_pool(transport), db).join_dialog(phone=PHONE, target="@third")

    assert (result.status, result.chat_id, transport.join_calls) == ("joined", _mark(CLUB), 1)


@pytest.mark.anyio
async def test_force_joins_over_the_limit_and_still_journals(db):
    await _record(db, PHONE, CLUB, "joined", _ago(hours=2))
    await _record(db, PHONE, NEWS, "joined", _ago(hours=1))
    transport = _Transport()

    result = await TelegramActionService(_pool(transport), db).join_dialog(
        phone=PHONE, target="@third", force=True
    )

    assert (result.status, transport.join_calls) == ("joined", 1)
    assert await _events(db) == ["joined", "joined", "joined"]


@pytest.mark.anyio
async def test_the_limit_is_per_account(db):
    await _record(db, OTHER, CLUB, "joined", _ago(hours=2))
    await _record(db, OTHER, NEWS, "joined", _ago(hours=1))
    transport = _Transport()

    result = await TelegramActionService(_pool(transport), db).join_dialog(phone=PHONE, target="@third")

    assert (result.phone, transport.join_calls) == (PHONE, 1)


# --------------------------------------------------------------------------- #
# the join funnel: the outcome
# --------------------------------------------------------------------------- #


@pytest.mark.anyio
@pytest.mark.parametrize("arrives_through_the_relay", [False, True], ids=["owned-client", "relay"])
async def test_a_sent_join_request_is_a_status_not_an_error(db, arrives_through_the_relay):
    """A gateway-bound process gets the owner's answer through the relay, which rebuilds it
    as the same class — so ``requested`` holds on the relayed path too."""
    sent: BaseException = InviteRequestSentError(JoinChannelRequest(InputChannel(CLUB, 1)))
    if arrives_through_the_relay:
        sent = rebuild_error(error_payload(sent))

    result = await TelegramActionService(_pool(_Transport(outcome=sent)), db).join_dialog(
        phone=PHONE, target="@third"
    )

    assert (result.status, result.chat_id) == ("requested", _mark(CLUB))
    rows = await db.repos.join_log.joins_since(PHONE, since=_ago(hours=24))
    assert [(row["event"], row["chat_id"]) for row in rows] == [("requested", _mark(CLUB))]


@pytest.mark.anyio
async def test_a_request_by_an_invite_link_keeps_its_target_and_no_chat(db):
    """Telegram's answer to such a request names no chat: the row keeps the link it was
    asked by and no id, each one is a pair of its own, and the limit names it by the link."""
    from tg_agent.services.telegram_actions import JoinLimitExceededError

    link = "https://t.me/+AAAAExampleHash"
    service = TelegramActionService(_pool(_Transport(outcome=InviteRequestSentError(None))), db)
    for _attempt in range(2):
        result = await service.join_dialog(phone=PHONE, target=link)
        assert (result.via_invite, result.status, result.chat_id) == (True, "requested", None)
    pairs = await db.repos.join_log.latest_per_chat()
    assert [(row["chat_id"], row["target"], row["event"]) for row in pairs] == [
        (None, link, "requested"), (None, link, "requested"),
    ]

    with pytest.raises(JoinLimitExceededError) as refused:
        await service.join_dialog(phone=PHONE, target="@third")

    assert [row["chat_id"] for row in refused.value.joins] == [None, None]
    assert str(refused.value).count(link) == 2 and "invite link" not in str(refused.value)


@pytest.mark.anyio
async def test_a_sent_join_request_spends_the_limit(db):
    from tg_agent.services.telegram_actions import JoinLimitExceededError

    await _record(db, PHONE, CLUB, "requested", _ago(hours=3))
    await _record(db, PHONE, NEWS, "requested", _ago(hours=2))
    transport = _Transport(outcome=InviteRequestSentError(None))

    with pytest.raises(JoinLimitExceededError):
        await TelegramActionService(_pool(transport), db).join_dialog(phone=PHONE, target="@third")

    assert transport.join_calls == 0


@pytest.mark.anyio
async def test_a_join_the_gate_deferred_is_not_journaled_and_spends_nothing(db):
    deferred = TelegramRpcDeferredError(PHONE, "telegram_join_channel", 162.0, "JoinChannelRequest")
    service = TelegramActionService(_pool(_Transport(outcome=deferred)), db)

    for _attempt in range(2):
        with pytest.raises(TelegramRpcDeferredError):
            await service.join_dialog(phone=PHONE, target="@third")

    assert await _events(db) == []
    # The two refusals left the account's two joins intact.
    transport = _Transport()
    await TelegramActionService(_pool(transport), db).join_dialog(phone=PHONE, target="@third")
    await TelegramActionService(_pool(transport), db).join_dialog(phone=PHONE, target="@third")
    assert transport.join_calls == 2


class _OneHoldTransport(_Transport):
    """Its first join holds at the transport until ``release`` is set, so a second
    join runs its limit check against the still-unjournaled first — the race of
    #2198 without threads or sleeps."""

    def __init__(self) -> None:
        super().__init__()
        self.release = asyncio.Event()

    async def join_channel(self, entity):
        self.join_calls += 1
        if self.join_calls == 1:
            await self.release.wait()


@pytest.mark.anyio
async def test_two_concurrent_joins_cannot_take_the_last_slot_together(db):
    """(#2198) The limit's check and the slot's write are one transaction. With one
    slot left, exactly one of two joins racing on the same account reaches
    Telegram; the other is refused by the limit."""
    from tg_agent.services.telegram_actions import JoinLimitExceededError

    await _record(db, PHONE, CLUB, "joined", _ago(hours=2))
    transport = _OneHoldTransport()
    service = TelegramActionService(_pool(transport), db)

    first = asyncio.create_task(service.join_dialog(phone=PHONE, target="@racer1"))
    while not transport.join_calls and not first.done():
        await asyncio.sleep(0)
    assert transport.join_calls == 1, "the first join must hold at the transport"

    second_refused = False
    try:
        await service.join_dialog(phone=PHONE, target="@racer2")
    except JoinLimitExceededError:
        second_refused = True
    transport.release.set()
    await first

    assert second_refused, "the second racing join must be refused by the limit"
    assert transport.join_calls == 1
    rows = await db.execute_fetchall("SELECT event FROM join_log WHERE phone = ?", (PHONE,))
    assert [row["event"] for row in rows] == ["joined", "joined"]


@pytest.mark.anyio
async def test_a_fresh_reservation_of_a_join_in_flight_counts_as_a_join(db):
    """(#2198) A slot another join of the account holds right now is not free:
    the racing join is refused while the reservation is fresh."""
    from tg_agent.services.telegram_actions import JoinLimitExceededError

    await _record(db, PHONE, CLUB, "joined", _ago(hours=2))
    await _record(db, PHONE, None, "reserved", _ago(minutes=1), target="@in-flight")
    transport = _Transport()

    with pytest.raises(JoinLimitExceededError):
        await TelegramActionService(_pool(transport), db).join_dialog(phone=PHONE, target="@third")

    assert transport.join_calls == 0


@pytest.mark.anyio
async def test_a_stale_reservation_burns_no_slot(db):
    """(#2198) A join whose process died mid-call does not hold the slot forever:
    past the reservation's freshness (15 minutes) the slot is free again."""
    await _record(db, PHONE, CLUB, "joined", _ago(hours=2))
    await _record(db, PHONE, None, "reserved", _ago(minutes=15, seconds=1), target="@dead")
    transport = _Transport()

    result = await TelegramActionService(_pool(transport), db).join_dialog(phone=PHONE, target="@third")

    assert (result.status, transport.join_calls) == ("joined", 1)


@pytest.mark.anyio
async def test_an_approval_is_one_join_for_the_reserved_limit_too(db):
    """(#2198) The reserve counts joins the way ``joins_since`` does: the ``joined``
    row that completes the account's own ``requested`` row spends nothing again
    (`approves_request`), so the limit still has one slot for the next join."""
    requested_id = await db.repos.join_log.record(
        phone=PHONE, chat_id=_mark(CLUB), target="@club", event="requested", at=_ago(hours=3)
    )
    await db.repos.join_log.record(
        phone=PHONE, chat_id=_mark(CLUB), target="@club", event="joined", at=_ago(hours=2),
        approves_request=requested_id,
    )
    transport = _Transport()

    result = await TelegramActionService(_pool(transport), db).join_dialog(phone=PHONE, target="@third")

    assert (result.status, transport.join_calls) == ("joined", 1)


@pytest.mark.anyio
async def test_a_release_drops_only_its_own_reservation(db):
    """(#2198) ``release_reservation`` deletes its one row: another account's
    reservation — or a real join's row — survives it."""
    await _record(db, OTHER, None, "reserved", _ago(minutes=1), target="@other")
    transport = _Transport()

    await TelegramActionService(_pool(transport), db).join_dialog(phone=PHONE, target="@third")

    rows = await db.execute_fetchall("SELECT phone FROM join_log WHERE event = 'reserved'")
    assert [tuple(row) for row in rows] == [(OTHER,)]


@pytest.mark.anyio
async def test_a_join_refused_by_telegram_frees_its_reserved_slot(db):
    """(#2198) A refusal before Telegram joined costs nothing: no ``reserved``
    row stays behind and the account's two joins are intact."""
    transport = _Transport(outcome=RuntimeError("invite link is invalid"))
    service = TelegramActionService(_pool(transport), db)

    with pytest.raises(RuntimeError, match="invite link"):
        await service.join_dialog(phone=PHONE, target="@dead-link")

    rows = await db.execute_fetchall("SELECT event FROM join_log WHERE phone = ?", (PHONE,))
    assert [row["event"] for row in rows] == []

    transport = _Transport()
    await TelegramActionService(_pool(transport), db).join_dialog(phone=PHONE, target="@first")
    await TelegramActionService(_pool(transport), db).join_dialog(phone=PHONE, target="@second")
    assert transport.join_calls == 2


@pytest.mark.anyio
async def test_an_invite_join_records_the_chat_it_joined(db):
    result = await TelegramActionService(_pool(_Transport()), db).join_dialog(
        phone=PHONE, target="https://t.me/+AAAAExampleHash"
    )

    assert (result.via_invite, result.chat_id) == (True, _mark(CLUB))
    rows = await db.repos.join_log.joins_since(PHONE, since=_ago(hours=24))
    assert [(row["event"], row["chat_id"]) for row in rows] == [("joined", _mark(CLUB))]


@pytest.mark.anyio
@pytest.mark.parametrize(
    "tables", [("join_log",), ("dialog_cache",), ("join_log", "dialog_cache")], ids=["journal", "cache", "both"]
)
async def test_nothing_after_telegram_s_answer_raises_over_the_join(db, tables):
    """Once Telegram answered, a bookkeeping write the database refuses is said on
    the result: the join is neither a clean success nor a failure (#2173)."""
    await _refuse(db, *tables)
    transport = _Transport()

    result = await TelegramActionService(_pool(transport, db), db).join_dialog(phone=PHONE, target="@third")

    assert (result.status, result.chat_id, transport.join_calls) == ("joined", _mark(CLUB), 1)
    refused = set(tables)
    assert (result.journal_error, result.cache_error) == (
        _REFUSAL if "join_log" in refused else None, _REFUSAL if "dialog_cache" in refused else None
    )
    # The row the database took is there; the one it refused is not passed as written.
    assert await _events(db) == ([] if "join_log" in refused else ["joined"])
    # A cache clear that went through emptied the cache; a refused one left it stale.
    assert await db.repos.dialog_cache.count_dialogs(PHONE) == (1 if "dialog_cache" in refused else 0)


@pytest.mark.anyio
async def test_a_refused_journal_row_without_a_message_is_named_by_its_class(db):
    with patch.object(db.repos.join_log, "record", AsyncMock(side_effect=RuntimeError())):
        result = await TelegramActionService(_pool(_Transport(), db), db).join_dialog(
            phone=PHONE, target="@third"
        )

    assert result.journal_error == "RuntimeError"


@pytest.mark.anyio
async def test_the_journal_keeps_a_join_whose_cache_clear_was_cancelled(db):
    """The row is the limit's memory: it is written before the cache convenience,
    so a run cancelled at the cache leaves the join journaled."""
    pool = _pool(_Transport(), db)
    pool.invalidate_dialogs_cache = AsyncMock(side_effect=asyncio.CancelledError())

    with pytest.raises(asyncio.CancelledError):
        await TelegramActionService(pool, db).join_dialog(phone=PHONE, target="@third")

    assert await _events(db) == ["joined"]


@pytest.mark.anyio
async def test_a_recorded_join_leaves_the_second_slot_free_while_its_cache_is_cleared(db):
    """(#2219) One confirmed join is one slot throughout finalization: once its row
    stands in the journal the reservation is gone, so while the join's dialog cache
    clear is still in flight the account's second join reaches Telegram."""
    cache_clearing = asyncio.Event()
    pool = _pool(_Transport(), db)

    async def _hold_the_clear(phone):
        await cache_clearing.wait()

    pool.invalidate_dialogs_cache = _hold_the_clear
    service = TelegramActionService(pool, db)
    first = asyncio.create_task(service.join_dialog(phone=PHONE, target="@first"))
    # The journal row is the milestone the #2198 reservation ends at; the clear holds after it.
    while await _events(db) != ["joined"] and not first.done():
        await asyncio.sleep(0)
    assert await _events(db) == ["joined"], "the first join must hold at its cache clear"

    result = await TelegramActionService(_pool(_Transport()), db).join_dialog(
        phone=PHONE, target="@second"
    )
    cache_clearing.set()
    await first

    assert result.status == "joined"
    rows = await db.execute_fetchall("SELECT event FROM join_log WHERE phone = ?", (PHONE,))
    assert [row["event"] for row in rows] == ["joined", "joined"]


# --------------------------------------------------------------------------- #
# dialogs join over the production app
#
# The doubles here serve the join alone: a join that held is asked `--watch 0`, the
# post-join check that follows it by default is `tests/test_dialogs_join_watch.py`'s.
# --------------------------------------------------------------------------- #


def test_the_third_join_is_refused_with_its_two_joins_and_the_bypass(cli_env):
    _seed(cli_env, PHONE, CLUB, "joined", _ago(hours=2))
    _seed(cli_env, PHONE, NEWS, "requested", _ago(hours=1))
    transport = _Transport()

    result = _run(cli_env, transport, "@third", "--phone", PHONE, "--yes")

    assert result.exit_code == 1
    assert result.stdout == ""
    for part in (PHONE, str(CLUB), str(NEWS), "joined", "requested", "--force"):
        assert part in result.stderr, result.stderr
    assert transport.join_calls == 0
    assert _journaled(cli_env) == ["joined", "requested"]


def test_force_lets_the_third_join_through(cli_env):
    _seed(cli_env, PHONE, CLUB, "joined", _ago(hours=2))
    _seed(cli_env, PHONE, NEWS, "joined", _ago(hours=1))
    transport = _Transport()

    result = _run(cli_env, transport, "@third", "--phone", PHONE, "--yes", "--force", "--watch", "0")

    assert result.exit_code == 0, result.output
    assert transport.join_calls == 1
    assert _journaled(cli_env) == ["joined", "joined", "joined"]


def test_a_join_keeps_its_line_and_is_journaled(cli_env):
    transport = _Transport()

    result = _run(cli_env, transport, "@third", "--phone", PHONE, "--yes", "--watch", "0")

    assert result.exit_code == 0, result.output
    # Nothing refused: the line alone, nothing on stderr.
    assert (result.stdout, result.stderr) == (JOINED_LINE + "\n", "")
    rows = asyncio.run(cli_env.repos.join_log.joins_since(PHONE, since=_ago(hours=24)))
    assert [(row["event"], row["target"]) for row in rows] == [("joined", "@third")]


@pytest.mark.parametrize(
    ("outcome", "line", "answered", "again"),
    [
        (None, JOINED_LINE, "acknowledged the join", "join"),
        (InviteRequestSentError(None), REQUESTED_LINE, "took the join request", "request"),
    ],
    ids=["joined", "requested"],
)
def test_an_acknowledged_join_whose_row_the_database_refused_is_reported_with_it(
    cli_env, outcome, line, answered, again
):
    """The owner's live run (#2173): Telegram answered, SQLite refused the journal
    insert. Exit 0 and the bare line used to read as a clean join while
    `join-status` stayed empty. The line is still printed — the join happened —
    the missing record is on stderr, and the exit code is not a clean join's."""
    asyncio.run(_refuse(cli_env, "join_log"))
    transport = _Transport(outcome=outcome)

    result = _run(cli_env, transport, "@third", "--phone", PHONE, "--yes")

    assert transport.join_calls == 1
    assert result.exit_code == 1
    assert (result.stdout, result.stderr) == (
        line + "\n", JOURNAL_NOTE.format(answered=answered, again=again) + "\n"
    )
    # The report lists journaled rows only: what the note says of it is true.
    assert _items(cli_env, "--phone", PHONE) == []


def test_a_database_that_refuses_every_write_still_reports_the_acknowledged_join(cli_env):
    """The journal row and then the cache clear are refused — a busy or read-only
    database refuses both. The second refusal used to raise over the first: the
    caller got an error for a join that happened, and could send it again."""
    asyncio.run(_refuse(cli_env, "join_log", "dialog_cache"))
    transport = _Transport()

    result = _run(cli_env, transport, "@third", "--phone", PHONE, "--yes")

    assert transport.join_calls == 1
    assert result.exit_code == 1
    assert (result.stdout, result.stderr) == (
        JOINED_LINE + "\n",
        JOURNAL_NOTE.format(answered="acknowledged the join", again="join") + "\n" + CACHE_NOTE + "\n",
    )
    assert _items(cli_env, "--phone", PHONE) == []


def test_a_join_whose_dialog_cache_could_not_be_cleared_keeps_its_line_and_its_row(cli_env):
    """The row is written and only the cache convenience failed: the join is reported
    as happened with the remedy on stderr, not as an error of the join."""
    asyncio.run(_refuse(cli_env, "dialog_cache"))
    transport = _Transport()

    # The join alone: with the row on record the post-join check follows (#2154) and is
    # `tests/test_dialogs_join_watch.py`'s.
    result = _run(cli_env, transport, "@third", "--phone", PHONE, "--yes", "--watch", "0")

    assert result.exit_code == 1
    assert (result.stdout, result.stderr) == (JOINED_LINE + "\n", CACHE_NOTE + "\n")
    assert transport.join_calls == 1
    assert _journaled(cli_env) == ["joined"]
    # The stale cache the note tells to refresh is still there.
    assert asyncio.run(cli_env.repos.dialog_cache.count_dialogs(PHONE)) == 1


# --------------------------------------------------------------------------- #
# the queued join
# --------------------------------------------------------------------------- #


@pytest.mark.anyio
async def test_a_queued_join_whose_row_the_database_refused_succeeds_and_says_so(db):
    """The queue end to end (#2173): the dispatcher's journal row is refused after
    Telegram answered. The command is ``succeeded`` — the join happened — and the
    row says what the record lacks, in the key the queue status prints. A
    ``failed`` row reads as a join to run again."""
    repo = db.repos.telegram_commands
    await _refuse(db, "join_log")
    transport = _Transport()
    command_id = await repo.create_command(
        TelegramCommand(command_type="dialogs.join", payload={"phone": PHONE, "target": "@third"})
    )

    await TelegramCommandDispatcher(db, _pool(transport, db))._run_iteration()

    stored = await repo.get_command(command_id)
    assert stored is not None
    assert (stored.status, stored.error, stored.run_after) == (TelegramCommandStatus.SUCCEEDED, None, None)
    assert stored.result_payload == {
        "phone": PHONE,
        "target": "@third",
        "via_invite": False,
        "status": "joined",
        "detail": JOURNAL_NOTE.format(answered="acknowledged the join", again="join"),
    }
    assert (transport.join_calls, await _events(db)) == (1, [])


def test_a_sent_join_request_is_reported_as_sent(cli_env):
    transport = _Transport(outcome=InviteRequestSentError(None))

    result = _run(cli_env, transport, "@third", "--phone", PHONE, "--yes")

    assert result.exit_code == 0, result.output
    # A request is an outcome, not an error: the verdict is the last line.
    assert result.stdout.strip().splitlines()[-1].startswith("Join request sent to @third as +7001")
    assert "Error joining" not in result.stderr
    assert _journaled(cli_env) == ["requested"]


def test_a_join_the_gate_deferred_fails_as_before_and_leaves_no_row(cli_env):
    deferred = TelegramRpcDeferredError(PHONE, "telegram_join_channel", 162.0, "JoinChannelRequest")

    result = _run(cli_env, _Transport(outcome=deferred), "@third", "--phone", PHONE, "--yes")

    assert result.exit_code == 1
    assert "retry in 162.0s" in result.stderr and result.stdout == ""
    assert _journaled(cli_env) == []


# --------------------------------------------------------------------------- #
# dialogs join-status
# --------------------------------------------------------------------------- #


def test_join_status_shows_the_latest_event_of_each_pair_newest_first(cli_env):
    _seed_report(cli_env)

    result = _status(cli_env)

    assert result.exit_code == 0, result.output
    lines = result.stdout.splitlines()
    assert "Join status: 3" in lines[0]
    club = next(line for line in lines if "@club" in line)
    # date, phone, chat, status, detail — one line per account x chat pair.
    for cell in ("2026-12-06 07:00 UTC", PHONE, "challenge", "@keeper_bot", "after 2 s"):
        assert cell in club, club
    # The newest pair comes first; an untracked chat shows its bare id.
    first = next(line for line in lines if OTHER in line)
    assert "2026-12-06 08:00 UTC" in first and str(NEWS) in first and "joined" in first
    assert lines.index(first) < lines.index(club)
    requested = next(line for line in lines if "waits for an admin" in line)
    # An untracked chat is named by what the join was asked by, not by its id.
    assert "@news" in requested and str(NEWS) not in requested


def test_join_status_json_is_one_stable_schema(cli_env):
    _seed_report(cli_env)

    items = _items(cli_env)

    assert [(item["phone"], item["chat_id"], item["event"]) for item in items] == [
        (OTHER, _mark(NEWS), "joined"), (PHONE, _mark(CLUB), "challenge"), (PHONE, _mark(NEWS), "requested"),
    ]
    for item in items:
        assert tuple(item) == FIELDS
    assert items[1] == {
        "at": "2026-12-06T07:00:00+00:00",
        "phone": PHONE,
        "chat_id": _mark(CLUB),
        "target": None,
        "username": "club",
        "title": "Club",
        "event": "challenge",
        "bot_username": "@keeper_bot",
        "delay_sec": 2.0,
        "watched_sec": None,
        "message_id": 7,
        "text": "Press the button",
    }


def test_join_status_names_a_request_sent_through_an_invite_link(cli_env):
    """No chat id comes back with such a request: the report shows what it was asked by."""
    link = "https://t.me/+AAAAExampleHash"
    asyncio.run(
        cli_env.repos.join_log.record(phone=PHONE, chat_id=None, event="requested", at=T1, target=link)
    )

    result = _status(cli_env)

    assert result.exit_code == 0, result.output
    line = next(row for row in result.stdout.splitlines() if PHONE in row)
    assert link in line and "waits for an admin" in line
    assert [(item["chat_id"], item["target"]) for item in _items(cli_env)] == [(None, link)]


def test_join_status_narrows_by_phone_and_limit(cli_env):
    _seed_report(cli_env)

    assert [item["chat_id"] for item in _items(cli_env, "--phone", PHONE)] == [_mark(CLUB), _mark(NEWS)]
    assert [item["chat_id"] for item in _items(cli_env, "--limit", "1")] == [_mark(NEWS)]


def test_an_empty_journal_is_not_a_failure(cli_env):
    empty = _status(cli_env)
    as_json = _status(cli_env, "--format", "json")

    assert empty.exit_code == 0 and "No joins journaled." in empty.stdout
    assert as_json.exit_code == 0 and json.loads(as_json.stdout) == []


def test_join_status_opens_no_pool(cli_env):
    """A local-store read: no client pool is built, with or without a daemon."""
    _seed_report(cli_env)
    init_pool = AsyncMock()

    with patch("tg_agent.cli.commands.dialogs.runtime.init_pool", init_pool):
        result = _status(cli_env)

    assert result.exit_code == 0, result.output
    init_pool.assert_not_called()


def test_a_garbage_format_or_limit_is_a_usage_error(cli_env):
    _seed_report(cli_env)

    assert _status(cli_env, "--limit", "1").exit_code == 0
    assert _status(cli_env, "--format", "xml").exit_code == 2
    assert _status(cli_env, "--limit", "0").exit_code == 2
