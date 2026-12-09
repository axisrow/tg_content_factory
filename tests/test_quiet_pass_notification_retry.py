"""A quiet pass retries a notification the Bot API refused outright (#2025).

The retry contract (#838/1) re-presents recent matches through the 24-hour
rescan, but the check ran only on a pass that had collected messages — so on
a quiet channel a refused send waited for an unrelated new post. The owner's
run: a delivered alert on record, one new matching post, a definite Bot API
refusal (``ok:false``, 500), then quiet passes and a worker restart after
access recovery — no send until that unrelated post arrived.

Real collector, matcher, delivery ledger and a SQLite file throughout; the
Bot API is a test double and nothing touches Telegram or the network.
"""

from __future__ import annotations

from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from tests.helpers import AsyncIterMessages, make_mock_message, make_mock_pool
from tg_agent.config import SchedulerConfig
from tg_agent.database import Database
from tg_agent.database.bundles import NotificationBundle
from tg_agent.database.repositories.notified_messages import NotifiedMessagesRepository
from tg_agent.models import Channel, NotificationBot, SearchQuery
from tg_agent.telegram.collector import Collector
from tg_agent.telegram.notifier import Notifier

_RULE = "post"
_ACCOUNT = "+7000"
_CHANNEL_ID = -100430
_ARCHIVE_DATE = datetime(2025, 1, 1, tzinfo=timezone.utc)


class _FakeBotApi:
    """A Bot API double: while access is down every send answers ``ok:false`` / 500."""

    def __init__(self) -> None:
        self.texts: list[str] = []
        self.access_down = False

    async def __call__(self, _token: str, _chat_id: int, text: str) -> bool:
        self.texts.append(text)
        return not self.access_down


def _text_for(message_id: int) -> str:
    return (
        f"Query '{_RULE}' matched in channel:\n{_RULE} {message_id}\n"
        f"https://t.me/c/{-_CHANNEL_ID}/{message_id}"
    )


async def _stored(db: Database) -> Channel:
    channel = await db.get_channel_by_channel_id(_CHANNEL_ID)
    assert channel is not None
    return channel


async def _ledger(db: Database) -> list[int]:
    cursor = await db.execute(
        "SELECT message_id FROM notified_messages WHERE channel_id = ? ORDER BY message_id",
        (_CHANNEL_ID,),
    )
    return [row["message_id"] for row in await cursor.fetchall()]


def _collector(db: Database, history: list) -> tuple[Collector, MagicMock]:
    """A collector over a fake client whose stream answers by ``min_id``, with a
    real Notifier whose Bot API leg is the test double."""
    def _iter_messages(_entity, *, min_id=None, **_kwargs):
        if min_id is None:
            # A first run samples its recent posts before the stream (#633).
            return AsyncIterMessages([])
        return AsyncIterMessages([message for message in history if message.id > min_id])

    client = AsyncMock()
    client.get_entity = AsyncMock(return_value=SimpleNamespace())
    client.iter_messages = MagicMock(side_effect=_iter_messages)
    pool = make_mock_pool(get_available_client=AsyncMock(return_value=(client, _ACCOUNT)))
    pool.clients = {_ACCOUNT: client}
    pool.disconnect_all = AsyncMock()
    target_service = MagicMock()
    target_service.use_client = MagicMock()
    bundle = MagicMock(spec=NotificationBundle)
    bundle.get_bot = AsyncMock(
        return_value=NotificationBot(tg_user_id=123, bot_username="alert_bot", bot_token="1:synthetic")
    )
    notifier = Notifier(target_service, 123, bundle)
    notifier._cached_me_id = 123
    collector = Collector(
        pool,
        db,
        SchedulerConfig(delay_between_requests_sec=0, collection_stream_timeout_sec=0.05),
        notifier,
    )
    return collector, target_service


@pytest.mark.anyio
async def test_a_quiet_pass_retries_the_refused_notification(tmp_path):
    db = Database(str(tmp_path / "quiet.db"))
    await db.initialize()
    bot_api = _FakeBotApi()
    try:
        await db.add_channel(Channel(channel_id=_CHANNEL_ID, title="Quiet"))
        await db.update_channel_last_id(_CHANNEL_ID, 10)  # an ordinary channel, collected long ago
        await db.repos.search_queries.add(SearchQuery(query=_RULE, notify_on_collect=True, interval_minutes=60))
        # Posts below the cursor predate the rescan window: only fresh posts are re-presented.
        history = [
            make_mock_message(i, text=f"{_RULE} {i}", date=_ARCHIVE_DATE) for i in range(1, 11)
        ]
        collector, target_service = _collector(db, history)

        # The alert already on record: post 11 matched, was sent and ledgered.
        history.append(make_mock_message(11, text=f"{_RULE} 11", date=_ARCHIVE_DATE))
        with patch("tg_agent.telegram.notifier._send_via_bot_api", bot_api):
            assert await collector.collect_single_channel(await _stored(db), force=True) == 1
        assert await _ledger(db) == [11]

        # One new matching post; the Bot API refuses it outright (ok:false, 500).
        bot_api.access_down = True
        history.append(make_mock_message(12, text=f"{_RULE} 12", date=datetime.now(timezone.utc)))
        with patch("tg_agent.telegram.notifier._send_via_bot_api", bot_api):
            assert await collector.collect_single_channel(await _stored(db), force=True) == 1
        assert await _ledger(db) == [11]
        assert bot_api.texts == [_text_for(11), _text_for(12)]

        # Access recovered; the worker restarts on the same DB — a fresh process,
        # a fresh collector and notifier over the same file. The channel stays quiet.
        bot_api.access_down = False
        await db.close()
        db = Database(str(tmp_path / "quiet.db"))
        await db.initialize()
        collector, target_service = _collector(db, history)
        with patch("tg_agent.telegram.notifier._send_via_bot_api", bot_api):
            assert await collector.collect_single_channel(await _stored(db), force=True) == 0
            # A second quiet pass must not repeat the delivery either.
            assert await collector.collect_single_channel(await _stored(db), force=True) == 0

        assert await _ledger(db) == [11, 12]
        # The refused alert is delivered exactly once, by the first quiet pass;
        # the alert already on record is not repeated.
        assert bot_api.texts == [_text_for(11), _text_for(12), _text_for(12)]
        # The Bot API fast path served every send: no Telegram client was ever used.
        target_service.use_client.assert_not_called()
    finally:
        await db.close()


@pytest.mark.anyio
@pytest.mark.parametrize("first_send", ["bot-refused", "delivered"])
async def test_the_first_alert_survives_a_quiet_restart(tmp_path, first_send):
    """#2192: a fresh channel's first refused alert is retried by the quiet pass.

    The initial archive pass leaves the ledger empty (#2130: archive never
    notifies), and the quiet-pass rescan used to be gated on a prior ledger
    row for the channel — so the first definitely refused delivery had nothing
    to unlock it and waited for an unrelated post until it aged out. A channel
    whose initial collection wrote its archive boundary is safe to rescan: the
    boundary keeps the archive silent (#2159), and every match above it was
    collected under ledger-aware code. The `delivered` control (the lost-reply
    shape is covered in test_notifier_delivery_paths) must never repeat.
    """
    db = Database(str(tmp_path / "fresh.db"))
    await db.initialize()
    bot_api = _FakeBotApi()
    bot_api.access_down = first_send == "bot-refused"
    try:
        await db.add_channel(Channel(channel_id=_CHANNEL_ID, title="Fresh"))
        await db.repos.search_queries.add(SearchQuery(query=_RULE, notify_on_collect=True, interval_minutes=60))
        # Historical posts: the initial collection's archive, read silently.
        history = [
            make_mock_message(i, text=f"{_RULE} {i}", date=_ARCHIVE_DATE) for i in range(1, 11)
        ]
        collector, target_service = _collector(db, history)

        # The initial archive pass: the boundary is written, the matching
        # historical post is stored, nothing is sent, the ledger stays empty.
        with patch("tg_agent.telegram.notifier._send_via_bot_api", bot_api):
            assert await collector.collect_single_channel(await _stored(db), force=True) == 10
        assert bot_api.texts == []
        assert await _ledger(db) == []

        # The first fresh matching post; the send answers per the case.
        # bot_api.texts records every attempt, refused ones included.
        history.append(make_mock_message(11, text=f"{_RULE} 11", date=datetime.now(timezone.utc)))
        with patch("tg_agent.telegram.notifier._send_via_bot_api", bot_api):
            assert await collector.collect_single_channel(await _stored(db), force=True) == 1
        assert bot_api.texts == [_text_for(11)]
        if first_send == "bot-refused":
            assert await _ledger(db) == []
        else:
            assert await _ledger(db) == [11]

        # Access recovered; the worker restarts on the same DB — a fresh process
        # over the same file. The channel stays quiet: the rescan is the only
        # thing that can deliver a refused alert.
        bot_api.access_down = False
        await db.close()
        db = Database(str(tmp_path / "fresh.db"))
        await db.initialize()
        collector, target_service = _collector(db, history)
        with patch("tg_agent.telegram.notifier._send_via_bot_api", bot_api):
            assert await collector.collect_single_channel(await _stored(db), force=True) == 0
            # The first quiet pass: a refused alert is attempted again and now
            # goes out; a delivered one is not repeated.
            assert bot_api.texts == (
                [_text_for(11), _text_for(11)] if first_send == "bot-refused" else [_text_for(11)]
            )
            assert await _ledger(db) == [11]
            # A second quiet pass must not repeat the delivery.
            assert await collector.collect_single_channel(await _stored(db), force=True) == 0

        assert bot_api.texts == (
            [_text_for(11), _text_for(11)] if first_send == "bot-refused" else [_text_for(11)]
        )
        # The Bot API fast path served every send: no Telegram client was ever used.
        target_service.use_client.assert_not_called()
    finally:
        await db.close()


@pytest.mark.anyio
async def test_a_channel_without_an_archive_boundary_gets_the_quiet_retry_too(tmp_path):
    """#2209 (2a): the same retry for a channel added before #2130.

    `_begin_channel_archive` writes the archive boundary only on an empty
    cursor, so a channel collected before #2130 keeps a cursor and never gets
    one. The quiet-pass rescan opened for an empty ledger only through a
    boundary (#2192), so this channel's first refused alert waited for an
    unrelated post — seen live on 2026-12-08 (DAY-QUEUE-1208, case 2: one 401
    in the log, a quiet pass without a second attempt, the ledger empty). A
    legacy channel's 24 h window holds no pre-ledger delivery either (the
    ledger shipped 2026-06-15, #850), so the quiet pass retries it too.
    """
    db = Database(str(tmp_path / "legacy.db"))
    await db.initialize()
    bot_api = _FakeBotApi()
    bot_api.access_down = True
    try:
        await db.add_channel(Channel(channel_id=_CHANNEL_ID, title="Legacy"))
        # The shape of a channel collected before #2130: a cursor, no boundary.
        await db.update_channel_last_id(_CHANNEL_ID, 10)
        legacy = await _stored(db)
        assert legacy.last_collected_id == 10
        assert legacy.archive_until is None
        await db.repos.search_queries.add(SearchQuery(query=_RULE, notify_on_collect=True, interval_minutes=60))
        history = [
            make_mock_message(i, text=f"{_RULE} {i}", date=_ARCHIVE_DATE) for i in range(1, 11)
        ]
        collector, target_service = _collector(db, history)

        # The channel's first alert: post 11 matches, the Bot API refuses it.
        history.append(make_mock_message(11, text=f"{_RULE} 11", date=datetime.now(timezone.utc)))
        with patch("tg_agent.telegram.notifier._send_via_bot_api", bot_api):
            assert await collector.collect_single_channel(await _stored(db), force=True) == 1
        assert bot_api.texts == [_text_for(11)]
        assert await _ledger(db) == []

        # Access recovered; the worker restarts on the same DB — a fresh process
        # over the same file. The channel still has no boundary and stays quiet.
        bot_api.access_down = False
        await db.close()
        db = Database(str(tmp_path / "legacy.db"))
        await db.initialize()
        assert (await _stored(db)).archive_until is None
        collector, target_service = _collector(db, history)
        with patch("tg_agent.telegram.notifier._send_via_bot_api", bot_api):
            # The first quiet pass delivers the refused alert exactly once.
            assert await collector.collect_single_channel(await _stored(db), force=True) == 0
            assert bot_api.texts == [_text_for(11), _text_for(11)]
            assert await _ledger(db) == [11]
            # A second quiet pass must not repeat the delivery.
            assert await collector.collect_single_channel(await _stored(db), force=True) == 0

        assert bot_api.texts == [_text_for(11), _text_for(11)]
        # The Bot API fast path served every send: no Telegram client was ever used.
        target_service.use_client.assert_not_called()
    finally:
        await db.close()


class _CrashBotApi:
    """A hard kill at the reserve/send junction: the process is gone before the
    send answers, so nothing releases the reservation it already wrote."""

    async def __call__(self, _token: str, _chat_id: int, _text: str) -> bool:
        raise _ProcessCrashed


class _ProcessCrashed(BaseException):
    """Stands for SIGKILL: pierces every ``except Exception`` on the delivery
    path, exactly like a dead process — no release, no confirmation."""


@pytest.mark.anyio
async def test_a_crashed_reservation_is_redelivered_exactly_once_at_recovery(tmp_path):
    """#2209 (2b): a hard kill between the reservation and the send repeats the
    alert at recovery (the owner accepted the duplicate risk).

    The process dies after the matcher wrote the reservation and before the
    Bot API answered: the row sits in the ledger with no holder, and before the
    confirmed-send stamp it was indistinguishable from a delivered one — the
    alert waited, lost, for ever. At recovery the worker releases reservations
    without a confirmed send, and the first quiet pass delivers the alert
    exactly once; a delivery already confirmed is never repeated, and once the
    redelivery is confirmed, no later restart repeats it either.
    """
    db = Database(str(tmp_path / "crash.db"))
    await db.initialize()
    bot_api = _FakeBotApi()
    try:
        await db.add_channel(Channel(channel_id=_CHANNEL_ID, title="Crash"))
        await db.update_channel_last_id(_CHANNEL_ID, 10)  # an ordinary channel, collected long ago
        await db.repos.search_queries.add(SearchQuery(query=_RULE, notify_on_collect=True, interval_minutes=60))
        history = [
            make_mock_message(i, text=f"{_RULE} {i}", date=_ARCHIVE_DATE) for i in range(1, 11)
        ]
        collector, target_service = _collector(db, history)

        # Post 11 matched, was delivered and is on record.
        history.append(make_mock_message(11, text=f"{_RULE} 11", date=_ARCHIVE_DATE))
        with patch("tg_agent.telegram.notifier._send_via_bot_api", bot_api):
            assert await collector.collect_single_channel(await _stored(db), force=True) == 1
        assert await _ledger(db) == [11]

        # Post 12 is collected and stored, the matcher reserves its alert, and
        # the process dies before the send answers.
        history.append(make_mock_message(12, text=f"{_RULE} 12", date=datetime.now(timezone.utc)))
        with pytest.raises(_ProcessCrashed):
            with patch("tg_agent.telegram.notifier._send_via_bot_api", _CrashBotApi()):
                await collector.collect_single_channel(await _stored(db), force=True)
        # The junction state: the reservation for post 12, no delivery.
        assert await _ledger(db) == [11, 12]
        assert bot_api.texts == [_text_for(11)]

        # The worker restarts on the same DB: startup recovery releases
        # reservations without a confirmed send.
        await db.close()
        db = Database(str(tmp_path / "crash.db"))
        await db.initialize()
        assert await db.repos.notified_messages.release_unconfirmed() == 1

        collector, target_service = _collector(db, history)
        with patch("tg_agent.telegram.notifier._send_via_bot_api", bot_api):
            # The first quiet pass delivers the lost alert exactly once.
            assert await collector.collect_single_channel(await _stored(db), force=True) == 0
            assert bot_api.texts == [_text_for(11), _text_for(12)]
            assert await _ledger(db) == [11, 12]
            # The confirmed delivery (post 11) is not repeated; a second quiet
            # pass repeats nothing.
            assert await collector.collect_single_channel(await _stored(db), force=True) == 0

        assert bot_api.texts == [_text_for(11), _text_for(12)]

        # Another restart on the now-confirmed ledger: nothing is released,
        # nothing is redelivered — the alert went out exactly once more.
        await db.close()
        db = Database(str(tmp_path / "crash.db"))
        await db.initialize()
        assert await db.repos.notified_messages.release_unconfirmed() == 0
        collector, target_service = _collector(db, history)
        with patch("tg_agent.telegram.notifier._send_via_bot_api", bot_api):
            assert await collector.collect_single_channel(await _stored(db), force=True) == 0
        assert bot_api.texts == [_text_for(11), _text_for(12)]
        # The Bot API fast path served every send: no Telegram client was ever used.
        target_service.use_client.assert_not_called()
    finally:
        await db.close()


@pytest.mark.anyio
async def test_a_confirmed_send_whose_ledger_write_failed_is_not_sent_again(tmp_path, monkeypatch):
    """#2199: the ledger row is written before the send.

    A delivery whose ledger write failed used to leave no row behind, and the
    next quiet pass delivered the same alert again. Now a failed reservation
    sends nothing and surfaces as the check's error; the quiet pass delivers
    the alert exactly once.
    """
    db = Database(str(tmp_path / "ledger.db"))
    await db.initialize()
    bot_api = _FakeBotApi()
    try:
        await db.add_channel(Channel(channel_id=_CHANNEL_ID, title="Ledger"))
        await db.update_channel_last_id(_CHANNEL_ID, 10)  # an ordinary channel, collected long ago
        await db.repos.search_queries.add(SearchQuery(query=_RULE, notify_on_collect=True, interval_minutes=60))
        history = [
            make_mock_message(i, text=f"{_RULE} {i}", date=_ARCHIVE_DATE) for i in range(1, 11)
        ]
        collector, target_service = _collector(db, history)

        # The alert already on record: post 11 matched, was sent and ledgered.
        history.append(make_mock_message(11, text=f"{_RULE} 11", date=_ARCHIVE_DATE))
        with patch("tg_agent.telegram.notifier._send_via_bot_api", bot_api):
            assert await collector.collect_single_channel(await _stored(db), force=True) == 1
        assert await _ledger(db) == [11]

        # One new matching post; the Bot API would confirm, but the ledger
        # insert fails transiently (a busy database).
        def _broken_record(self, query_id, channel_id, message_ids):
            raise RuntimeError("database is busy")

        monkeypatch.setattr(NotifiedMessagesRepository, "record", _broken_record)
        history.append(make_mock_message(12, text=f"{_RULE} 12", date=datetime.now(timezone.utc)))
        with patch("tg_agent.telegram.notifier._send_via_bot_api", bot_api):
            assert await collector.collect_single_channel(await _stored(db), force=True) == 1
        # The reservation failed, so nothing was sent and nothing was recorded.
        assert bot_api.texts == [_text_for(11)]
        assert await _ledger(db) == [11]

        # The write recovers; the worker restarts on the same DB. The channel
        # stays quiet — the quiet pass delivers post 12's alert exactly once.
        monkeypatch.undo()
        await db.close()
        db = Database(str(tmp_path / "ledger.db"))
        await db.initialize()
        collector, target_service = _collector(db, history)
        with patch("tg_agent.telegram.notifier._send_via_bot_api", bot_api):
            assert await collector.collect_single_channel(await _stored(db), force=True) == 0

        assert bot_api.texts == [_text_for(11), _text_for(12)]
        assert await _ledger(db) == [11, 12]
        target_service.use_client.assert_not_called()
    finally:
        await db.close()
