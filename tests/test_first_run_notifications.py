"""An initial collection notifies for nothing it reads, in every pass of its task (#2130).

The decision to notify hung on the channel's cursor. A pass that starts with an
empty cursor is a first run and notifies for nothing; a first run a limit or a
timeout cut short moves that cursor, so its continuation — the same task,
continued from the saved place (#2015) — looked like an ordinary collection and
sent the archive's matches to the notification bot. The owner's live run: 7937
posts over three passes, 7933 matches from the archive, two messages from the bot.

The mark lives on the task now: the moment it began. Every pass of that task
reads the archive as it stood then and notifies for none of it; a post dated at
or after the mark is left to the next regular collection, which notifies for it.

Real collection queue, collector, matcher and SQLite throughout; Telegram's
answers and the bot are test doubles.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Callable
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import AsyncMock, MagicMock

import pytest
from telethon.errors import FloodWaitError

from tests.helpers import AsyncIterMessages, make_mock_message, make_mock_pool
from tests.test_interrupted_pass import (
    _ACCOUNT,
    _cut_by_gate,
    _seed_channel,
    _SilentAfterStream,
    _stored_message_ids,
    _wait_task,
)
from tg_agent.collection_queue import CollectionQueue
from tg_agent.config import SchedulerConfig
from tg_agent.database import Database
from tg_agent.database.bundles import ChannelBundle
from tg_agent.models import CollectionTaskStatus, SearchQuery
from tg_agent.telegram.collector import Collector

_RULE = "post"  # the notification rule; every post the fake history answers carries it
_SETTLE_SEC = 10.0


def _posts(first: int, last: int, *, date: datetime | None = None) -> list:
    return [make_mock_message(i, text=f"{_RULE} {i}", date=date) for i in range(first, last + 1)]


def _fresh(message_id: int) -> list:
    """A post published now — after any mark written before."""
    return _posts(message_id, message_id, date=datetime.now(timezone.utc))


async def _add_rule(db: Database) -> None:
    await db.repos.search_queries.add(SearchQuery(query=_RULE, notify_on_collect=True, interval_minutes=60))


def _sent(bot: AsyncMock) -> list[str]:
    """Every text the bot was sent."""
    return [call.args[0] for call in bot.notify.await_args_list]


def _link(channel_id: int, message_id: int) -> str:
    return f"https://t.me/c/{-channel_id}/{message_id}"


def _one_match(channel_id: int, message_id: int) -> str:
    return f"Query '{_RULE}' matched in channel:\n{_RULE} {message_id}\n{_link(channel_id, message_id)}"


def _many_matches(channel_id: int, count: int, first_id: int) -> str:
    return f"Query '{_RULE}' matched {count} times. First:\n{_RULE} {first_id}\n{_link(channel_id, first_id)}"


async def _ledger(db: Database, channel_id: int) -> list[int]:
    """What the delivery ledger says was notified for the channel."""
    cursor = await db.execute(
        "SELECT message_id FROM notified_messages WHERE channel_id = ? ORDER BY message_id", (channel_id,)
    )
    return [row["message_id"] for row in await cursor.fetchall()]


async def _cursor(db: Database, channel_id: int) -> int:
    channel = await db.get_channel_by_channel_id(channel_id)
    assert channel is not None
    return channel.last_collected_id


async def _wait_until(condition: Callable[[], bool]) -> None:
    deadline = asyncio.get_running_loop().time() + _SETTLE_SEC
    while not condition():
        assert asyncio.get_running_loop().time() < deadline, "the condition never became true"
        await asyncio.sleep(0.01)


def _notifying_collector(
    db: Database, answer: Callable[[int], AsyncIterator], *, stream_timeout: float = 0.05
) -> tuple[Collector, MagicMock, AsyncMock, list[int]]:
    """A real Collector over a client whose stream answers by ``min_id``, with
    the notification rule and the bot that receives its matches.

    Returns the collector, its pool, the bot and the ``min_id`` of every stream
    request — the record of where each pass started.
    """
    requests: list[int] = []

    def _iter_messages(_entity, *, min_id=None, **_kwargs):
        if min_id is None:
            # A first run samples its recent posts before the stream (#633).
            return AsyncIterMessages([])
        requests.append(min_id)
        return answer(min_id)

    client = AsyncMock()
    client.get_entity = AsyncMock(return_value=SimpleNamespace())
    client.iter_messages = MagicMock(side_effect=_iter_messages)
    pool = make_mock_pool(get_available_client=AsyncMock(return_value=(client, _ACCOUNT)))
    pool.clients = {_ACCOUNT: client}
    pool.disconnect_all = AsyncMock()
    bot = AsyncMock()
    collector = Collector(
        pool,
        db,
        SchedulerConfig(delay_between_requests_sec=0, collection_stream_timeout_sec=stream_timeout),
        bot,
    )
    return collector, pool, bot, requests


async def _queue_db(tmp_path) -> Database:
    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    return db


class _Held:
    """A stream that answers only when the test lets it."""

    def __init__(self, gate: asyncio.Event) -> None:
        self._gate = gate

    def __aiter__(self) -> _Held:
        return self

    async def __anext__(self) -> object:
        await self._gate.wait()
        raise StopAsyncIteration


# === the issue's run: a first run the stream idle timeout cuts short ===


@pytest.mark.anyio
async def test_cut_first_run_continues_without_notifying_for_the_archive(tmp_path, monkeypatch):
    """The issue's own run: 130 old posts, the first pass saves five and goes silent.

    The same task reads the other 125 — and the bot hears nothing of the
    archive: neither from the pass nor from the ledger. A fresh post, read by
    the next regular collection, is exactly one notification."""
    monkeypatch.setattr(CollectionQueue, "RETRY_PASS_DELAY_SEC", 0.0)
    db = await _queue_db(tmp_path)
    queue: CollectionQueue | None = None
    try:
        stored = await _seed_channel(db, -100401)
        await _add_rule(db)
        fresh: list = []

        def _answer(min_id: int) -> AsyncIterator:
            if min_id == 0:
                return _SilentAfterStream(_posts(1, 5))
            if not fresh:
                fresh.extend(_fresh(131))
            if min_id == 5:
                return AsyncIterMessages(_posts(6, 130))
            return AsyncIterMessages(fresh)

        collector, _pool, bot, requests = _notifying_collector(db, _answer)
        queue = CollectionQueue(collector, db)
        task_id = await queue.enqueue(stored, force=True)
        assert task_id is not None

        task = await _wait_task(db, task_id, settled=False)

        assert task.status == CollectionTaskStatus.COMPLETED
        assert task.messages_collected == 130  # the whole archive, over its two passes
        assert requests == [0, 5]
        assert await _stored_message_ids(db, -100401) == list(range(1, 131))
        assert await _cursor(db, -100401) == 130
        assert _sent(bot) == []
        assert await _ledger(db, -100401) == []

        # The next regular collection: one fresh post, one notification.
        regular_id = await queue.enqueue(stored, force=True)
        assert regular_id is not None

        task = await _wait_task(db, regular_id, settled=False)

        assert task.status == CollectionTaskStatus.COMPLETED
        assert requests == [0, 5, 130]
        assert _sent(bot) == [_one_match(-100401, 131)]
        assert await _ledger(db, -100401) == [131]
    finally:
        if queue is not None:
            await queue.shutdown()
        await db.close()


@pytest.mark.anyio
@pytest.mark.parametrize("deferred_by", ["gate", "flood"])
async def test_the_mark_survives_a_deferral_by_another_branch(tmp_path, monkeypatch, deferred_by):
    """Cut by the timeout, then kept waiting by another branch — the gate's
    limit, or a flood wait on every account: the task still reads the archive
    to its end, and the bot still hears nothing of it."""
    monkeypatch.setattr(CollectionQueue, "RETRY_PASS_DELAY_SEC", 0.0)
    db = await _queue_db(tmp_path)
    queue: CollectionQueue | None = None
    try:
        stored = await _seed_channel(db, -100402)
        await _add_rule(db)

        def _answer(min_id: int) -> AsyncIterator:
            if min_id == 0:
                return _SilentAfterStream(_posts(1, 5))
            if deferred_by == "gate":
                # Fifteen, then the page is refused; the pass after that reads on.
                return _cut_by_gate(_posts(6, 20)) if min_id == 5 else AsyncIterMessages(_posts(21, 130))
            return AsyncIterMessages(_posts(min_id + 1, 130))

        collector, pool, bot, requests = _notifying_collector(db, _answer)
        if deferred_by == "gate":
            monkeypatch.setattr("tg_agent.collection_queue.GATE_RATE_LIMIT_RETRY_BUFFER_SEC", 0.0)
        else:
            # The continuation finds every account flooded; the window is already open.
            client = pool.get_available_client.return_value[0]
            pool.get_available_client = AsyncMock(
                side_effect=[(client, _ACCOUNT), None, (client, _ACCOUNT)]
            )
            pool.get_stats_availability = AsyncMock(
                return_value=SimpleNamespace(
                    state="all_flooded",
                    retry_after_sec=600,
                    next_available_at_utc=datetime.now(timezone.utc) - timedelta(seconds=6),
                )
            )
        queue = CollectionQueue(collector, db)
        task_id = await queue.enqueue(stored, force=True)
        assert task_id is not None

        task = await _wait_task(db, task_id, settled=False)

        assert task.status == CollectionTaskStatus.COMPLETED
        assert task.messages_collected == 130
        # The gate refused the page after a pass saved fifteen; the flood stopped one before it read.
        assert requests == ([0, 5, 20] if deferred_by == "gate" else [0, 5])
        assert await _stored_message_ids(db, -100402) == list(range(1, 131))
        assert await _cursor(db, -100402) == 130
        assert _sent(bot) == []
        assert await _ledger(db, -100402) == []
    finally:
        if queue is not None:
            await queue.shutdown()
        await db.close()


# === a post that arrived after the initial collection began is not archive ===


@pytest.mark.anyio
async def test_a_cut_first_run_leaves_what_was_posted_since_its_start_to_the_regular_collection(
    tmp_path, monkeypatch
):
    """A post published while the initial collection waits to continue is not
    archive: the continuation reads up to it and stops. The next regular
    collection reads it, and notifies for it exactly once."""
    monkeypatch.setattr(CollectionQueue, "RETRY_PASS_DELAY_SEC", 0.3)
    db = await _queue_db(tmp_path)
    queue: CollectionQueue | None = None
    try:
        stored = await _seed_channel(db, -100403)
        await _add_rule(db)
        fresh: list = []

        def _answer(min_id: int) -> AsyncIterator:
            if min_id == 0:
                return _SilentAfterStream(_posts(1, 5))
            if min_id == 5:
                return AsyncIterMessages(_posts(6, 130) + fresh)
            return AsyncIterMessages(fresh)

        collector, _pool, bot, requests = _notifying_collector(db, _answer)
        queue = CollectionQueue(collector, db)
        task_id = await queue.enqueue(stored, force=True)
        assert task_id is not None
        await _wait_task(db, task_id, settled=True)  # the first pass is over; the task waits
        fresh.extend(_fresh(131))  # published now, while it waits

        task = await _wait_task(db, task_id, settled=False)

        assert task.status == CollectionTaskStatus.COMPLETED
        assert task.messages_collected == 130  # the archive; the fresh post is not part of it
        assert requests == [0, 5]
        assert await _stored_message_ids(db, -100403) == list(range(1, 131))
        assert await _cursor(db, -100403) == 130
        assert _sent(bot) == []
        assert await _ledger(db, -100403) == []

        regular_id = await queue.enqueue(stored, force=True)
        assert regular_id is not None

        task = await _wait_task(db, regular_id, settled=False)

        assert task.status == CollectionTaskStatus.COMPLETED
        assert task.messages_collected == 1
        assert requests == [0, 5, 130]
        assert _sent(bot) == [_one_match(-100403, 131)]
        assert await _ledger(db, -100403) == [131]
    finally:
        if queue is not None:
            await queue.shutdown()
        await db.close()


@pytest.mark.anyio
async def test_an_uninterrupted_first_run_leaves_what_was_posted_since_its_start_too(tmp_path):
    """The first run is not cut at all and still meets the post in its stream:
    the archive is read to its end, the post published since the task began is
    left alone, and the next regular collection notifies for it.

    The control keeps its meaning: the first run itself notifies for nothing."""
    db = await _queue_db(tmp_path)
    queue: CollectionQueue | None = None
    try:
        stored = await _seed_channel(db, -100406)
        await _add_rule(db)
        fresh: list = []

        def _answer(min_id: int) -> AsyncIterator:
            if min_id == 0:
                fresh.extend(_fresh(131))
                return AsyncIterMessages(_posts(1, 130) + fresh)
            return AsyncIterMessages(fresh)

        collector, _pool, bot, requests = _notifying_collector(db, _answer)
        queue = CollectionQueue(collector, db)
        task_id = await queue.enqueue(stored, force=True)
        assert task_id is not None

        task = await _wait_task(db, task_id, settled=False)

        assert task.status == CollectionTaskStatus.COMPLETED
        assert task.run_after is None  # one pass, never deferred
        assert task.messages_collected == 130
        assert requests == [0]
        assert await _stored_message_ids(db, -100406) == list(range(1, 131))
        assert await _cursor(db, -100406) == 130
        assert _sent(bot) == []
        assert await _ledger(db, -100406) == []

        regular_id = await queue.enqueue(stored, force=True)
        assert regular_id is not None

        task = await _wait_task(db, regular_id, settled=False)

        assert task.status == CollectionTaskStatus.COMPLETED
        assert requests == [0, 130]
        assert _sent(bot) == [_one_match(-100406, 131)]
        assert await _ledger(db, -100406) == [131]
    finally:
        if queue is not None:
            await queue.shutdown()
        await db.close()


# === the same first run under other names ===


@pytest.mark.anyio
async def test_a_cut_full_task_continues_without_notifying_either(tmp_path, monkeypatch):
    """A ``full`` task starts from the top like a first run. Cut short, it
    continues from the cursor (#2015) — and that continuation is archive too."""
    monkeypatch.setattr(CollectionQueue, "RETRY_PASS_DELAY_SEC", 0.0)
    db = await _queue_db(tmp_path)
    queue: CollectionQueue | None = None
    try:
        stored = await _seed_channel(db, -100404)
        await db.update_channel_last_id(-100404, 3)  # collected before; --full reads it all again
        await _add_rule(db)

        def _answer(min_id: int) -> AsyncIterator:
            return _SilentAfterStream(_posts(1, 5)) if min_id == 0 else AsyncIterMessages(_posts(6, 130))

        collector, _pool, bot, requests = _notifying_collector(db, _answer)
        queue = CollectionQueue(collector, db)
        task_id = await queue.enqueue(stored, force=True, full=True)
        assert task_id is not None

        task = await _wait_task(db, task_id, settled=False)

        assert task.status == CollectionTaskStatus.COMPLETED
        assert requests == [0, 5]
        payload = cast("dict[str, Any]", task.payload)
        assert payload["full"] is False  # the continuation is incremental, as before (#2015)
        assert "archive_until" in payload  # and still the same first run
        assert await _stored_message_ids(db, -100404) == list(range(1, 131))
        assert await _cursor(db, -100404) == 130
        assert _sent(bot) == []
        assert await _ledger(db, -100404) == []
    finally:
        if queue is not None:
            await queue.shutdown()
        await db.close()


@pytest.mark.anyio
async def test_an_ordinary_task_is_not_marked_and_notifies_as_before(tmp_path, monkeypatch):
    """A channel that already has a cursor: a cut pass and its continuation
    read new posts and notify for them (#2015, #1127) — as before. The row
    carries no mark."""
    monkeypatch.setattr(CollectionQueue, "RETRY_PASS_DELAY_SEC", 0.0)
    db = await _queue_db(tmp_path)
    queue: CollectionQueue | None = None
    try:
        stored = await _seed_channel(db, -100405)
        await db.update_channel_last_id(-100405, 130)
        await _add_rule(db)

        def _answer(min_id: int) -> AsyncIterator:
            return _SilentAfterStream(_posts(131, 135)) if min_id == 130 else AsyncIterMessages(_posts(136, 140))

        collector, _pool, bot, requests = _notifying_collector(db, _answer)
        queue = CollectionQueue(collector, db)
        task_id = await queue.enqueue(stored, force=True)
        assert task_id is not None

        task = await _wait_task(db, task_id, settled=False)

        assert task.status == CollectionTaskStatus.COMPLETED
        assert requests == [130, 135]
        assert _sent(bot) == [_many_matches(-100405, 5, 131), _many_matches(-100405, 5, 136)]
        assert await _ledger(db, -100405) == list(range(131, 141))
        assert "archive_until" not in cast("dict[str, Any]", task.payload)
    finally:
        if queue is not None:
            await queue.shutdown()
        await db.close()


@pytest.mark.anyio
async def test_a_first_run_stays_one_through_its_own_flood_rotation(db):
    """A flood wait the collector rotates past inside one run does not make the
    next account's pass an ordinary collection: it reads the rest of the
    archive silently. Only the flood notice reaches the bot."""
    stored = await _seed_channel(db, -100407)
    await _add_rule(db)
    first, second = AsyncMock(), AsyncMock()
    for client in (first, second):
        client.get_entity = AsyncMock(return_value=SimpleNamespace())

    def _cut_by_flood(_entity, *, min_id=None, **_kwargs):
        async def _stream():
            for message in _posts(1, 5):
                yield message
            raise FloodWaitError(request=None, capture=600)

        return _stream()

    def _the_rest(_entity, *, min_id: int = 0, **_kwargs):
        return AsyncIterMessages(_posts(min_id + 1, 8))

    first.iter_messages = MagicMock(side_effect=_cut_by_flood)
    second.iter_messages = MagicMock(side_effect=_the_rest)
    pool = make_mock_pool(
        get_available_client=AsyncMock(side_effect=[(first, "+70001"), (second, "+70002")])
    )
    pool.clients = {"+70001": first, "+70002": second}
    bot = AsyncMock()
    collector = Collector(
        pool, db, SchedulerConfig(delay_between_requests_sec=0, max_flood_wait_sec=10), bot
    )

    count = await collector.collect_single_channel(stored, force=True)

    assert count == 8
    assert await _stored_message_ids(db, -100407) == list(range(1, 9))
    assert await _cursor(db, -100407) == 8
    assert len(_sent(bot)) == 1  # the flood notice, and nothing else
    assert "rotating" in _sent(bot)[0]
    assert await _ledger(db, -100407) == []


# === the mark lives on the task row ===


@pytest.mark.anyio
async def test_the_mark_is_on_the_row_before_the_first_pass_ends(tmp_path):
    """Written when the pass is dispatched, not when it is deferred: a worker
    that stops in the middle of the pass leaves the mark on the row all the same."""
    db = await _queue_db(tmp_path)
    gate = asyncio.Event()
    queue: CollectionQueue | None = None
    try:
        stored = await _seed_channel(db, -100408)
        collector, _pool, _bot, requests = _notifying_collector(
            db, lambda _min_id: _Held(gate), stream_timeout=0
        )
        queue = CollectionQueue(collector, db)
        before = datetime.now(timezone.utc)
        task_id = await queue.enqueue(stored, force=True)
        assert task_id is not None

        await _wait_until(lambda: requests == [0])  # the first pass is reading

        task = await db.get_collection_task(task_id)
        assert task is not None
        assert task.status == CollectionTaskStatus.RUNNING
        payload = cast("dict[str, Any]", task.payload)
        mark = payload.get("archive_until")
        assert isinstance(mark, str), payload
        assert datetime.fromisoformat(mark) >= before  # the moment the pass began

        gate.set()
        task = await _wait_task(db, task_id, settled=False)
        assert task.status == CollectionTaskStatus.COMPLETED
    finally:
        gate.set()
        if queue is not None:
            await queue.shutdown()
        await db.close()


@pytest.mark.anyio
async def test_the_mark_survives_a_restart_between_passes(tmp_path, monkeypatch):
    """The mark lives on the task row, not in the queue: a worker that starts
    while the task waits continues it as the first run it is."""
    monkeypatch.setattr(CollectionQueue, "RETRY_PASS_DELAY_SEC", 0.3)
    db = await _queue_db(tmp_path)
    queues: list[CollectionQueue] = []
    try:
        stored = await _seed_channel(db, -100409)
        await _add_rule(db)

        def _answer(min_id: int) -> AsyncIterator:
            return _SilentAfterStream(_posts(1, 100)) if min_id == 0 else AsyncIterMessages(_posts(101, 130))

        collector, _pool, first_bot, _requests = _notifying_collector(db, _answer)
        first_queue = CollectionQueue(collector, db)
        queues.append(first_queue)
        task_id = await first_queue.enqueue(stored, force=True)
        assert task_id is not None
        waiting = await _wait_task(db, task_id, settled=True)
        assert waiting.messages_collected == 100
        await first_queue.shutdown()
        queues.remove(first_queue)

        collector, _pool, second_bot, _requests = _notifying_collector(db, _answer)
        second_queue = CollectionQueue(collector, db)
        queues.append(second_queue)
        await second_queue.requeue_startup_tasks()

        task = await _wait_task(db, task_id, settled=False)

        assert task.status == CollectionTaskStatus.COMPLETED
        assert task.messages_collected == 130
        assert await _stored_message_ids(db, -100409) == list(range(1, 131))
        assert _sent(first_bot) == []
        assert _sent(second_bot) == []
        assert await _ledger(db, -100409) == []
    finally:
        for running in queues:
            await running.shutdown()
        await db.close()


@pytest.mark.anyio
@pytest.mark.parametrize("cursor", [0, 3], ids=["first-pass", "continuation"])
async def test_a_marked_pass_reads_nothing_posted_at_its_mark(db, cursor):
    """The collector's side of the rule, without a queue: a pass that carries
    the mark reads what was posted before it and stops at the first post that
    was not — in the first pass and in a continuation alike."""
    await _seed_channel(db, -100410)
    await db.update_channel_last_id(-100410, cursor)
    stored = await db.get_channel_by_channel_id(-100410)
    assert stored is not None
    await _add_rule(db)
    mark = datetime.now(timezone.utc) - timedelta(hours=1)
    archive = _posts(cursor + 1, cursor + 2, date=mark - timedelta(seconds=1))
    at_the_mark = _posts(cursor + 3, cursor + 3, date=mark)
    after_the_mark = _posts(cursor + 4, cursor + 4, date=mark + timedelta(seconds=1))
    history = archive + at_the_mark + after_the_mark
    collector, _pool, bot, _requests = _notifying_collector(db, lambda _min_id: AsyncIterMessages(history))

    count = await collector.collect_single_channel(stored, force=True, archive_until=mark)

    assert count == 2
    assert await _stored_message_ids(db, -100410) == [cursor + 1, cursor + 2]
    assert await _cursor(db, -100410) == cursor + 2
    assert _sent(bot) == []
    assert await _ledger(db, -100410) == []


@pytest.mark.anyio
@pytest.mark.parametrize("entry", ["repository", "bundle", "facade"])
async def test_a_status_update_can_carry_the_mark_on_every_road_to_the_row(db, entry):
    """The queue stores the mark together with the status the first pass
    starts with. Whichever layer writes that status, the payload goes with it."""
    entries = {
        "repository": db.repos.tasks,
        "bundle": ChannelBundle.from_database(db),
        "facade": db,
    }
    task_id = await db.repos.tasks.create_collection_task(-100411, "Marked")
    mark = {"archive_until": "2026-12-06T00:00:00+00:00"}

    await entries[entry].update_collection_task(task_id, CollectionTaskStatus.RUNNING, payload=mark)

    task = await db.get_collection_task(task_id)
    assert task is not None
    assert task.status == CollectionTaskStatus.RUNNING
    assert task.payload == mark
