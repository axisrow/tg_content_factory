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
