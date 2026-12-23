"""A pass that a limit or a timeout cut short never ends as a completed task.

Two task surfaces, one rule (#2015, #2062): what was read is saved, the task
says why it stopped and when it continues, and it continues from the saved
place. The task's count is what all its passes saved together (#2017): a
deferral keeps it, the next pass adds to it, and a finished task carries no
deferral. Real collection queue, collector, stats handler and SQLite throughout;
Telegram's answers are substituted, nothing here reaches the network.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncIterator, Callable
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
import typer
from telethon.errors import FloodWaitError, TypeNotFoundError
from telethon_floodgate import (
    FloodCircuitBreaker,
    TelegramRateLimitedError,
    TelegramRateLimitGate,
    UsernameResolveRateLimitedError,
)

from tests.helpers import (
    AsyncIterMessages,
    FakeCliTelethonClient,
    drain_loop,
    make_mock_message,
    make_mock_pool,
    make_stats_availability,
)
from tests.helpers import (
    cli_ns as ns,
)
from tg_agent.collection_queue import GATE_RATE_LIMIT_RETRY_BUFFER_SEC, CollectionQueue
from tg_agent.config import SchedulerConfig
from tg_agent.database import Database
from tg_agent.database.bundles import ChannelBundle
from tg_agent.live_runtime_pause import LiveRuntimePauseGate
from tg_agent.models import (
    Channel,
    ChannelStats,
    CollectionTask,
    CollectionTaskStatus,
    JobSource,
    StatsAllTaskPayload,
)
from tg_agent.services.jobs_read_model import JobsReadModel
from tg_agent.services.task_handlers.base import TaskHandlerContext
from tg_agent.services.task_handlers.stats import StatsTaskHandler
from tg_agent.telegram.collector import Collector

_TERMINAL = (
    CollectionTaskStatus.COMPLETED,
    CollectionTaskStatus.FAILED,
    CollectionTaskStatus.CANCELLED,
)
_SETTLE_SEC = 10.0
_ACCOUNT = "+7000"
# A start identity no process running now vouches for — the dead holder a
# recovery reads after a crash (#2125's stamp, #2478's claim).
_RECOVER_STAMP = "Sat Jan  1 00:00:00 2000"
# A full-length phone: its masked form in a note is the one the repo renders.
_PAUSED_PHONE = "+70000000001"
_PAUSED = "family: history, phone +70...0001"
# The same block as a deferral note appends it.
_PAUSED_SUFFIX = "; " + _PAUSED + ", window opens ~{until}"


class _SilentAfterStream:
    """Yields ``messages``, then never answers again — a stream gone silent."""

    def __init__(self, messages: list) -> None:
        self._messages = iter(messages)

    def __aiter__(self) -> _SilentAfterStream:
        return self

    async def __anext__(self):
        message = next(self._messages, None)
        if message is None:
            await asyncio.Event().wait()  # never set: the idle timeout ends the wait
        return message


def _posts(first: int, last: int) -> list:
    return [make_mock_message(message_id) for message_id in range(first, last + 1)]


def _five_then_silence(min_id: int) -> _SilentAfterStream:
    """Five new posts above the cursor, then a stream gone silent."""
    return _SilentAfterStream(_posts(min_id + 1, min_id + 5))


def _stalling_collector(
    db: Database,
    answer: Callable[[int], AsyncIterator],
    *,
    blocked: bool = False,
    account: str = _ACCOUNT,
    gate: LiveRuntimePauseGate | None = None,
    idle_timeout_sec: float = 0.05,
) -> tuple[Collector, MagicMock, list[int]]:
    """A real Collector over a client whose stream answers by ``min_id``.

    ``answer(min_id)`` is the stream one request reads. Returns the collector,
    its pool and the ``min_id`` of every stream request — the record of where
    each pass started. ``blocked`` opens the pool's history breaker for the
    account first (#2004), so an idle reads as a blocked read. ``account`` is
    the phone the pool hands out. ``gate`` is the runtime's pause gate the
    collector waits on; ``idle_timeout_sec`` caps the stream's idle time (0:
    no cap, for a stream the test itself holds back).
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
    pool = make_mock_pool(get_available_client=AsyncMock(return_value=(client, account)))
    pool.clients = {account: client}
    pool.disconnect_all = AsyncMock()
    if blocked:
        breaker = FloodCircuitBreaker()
        for _ in range(3):
            breaker.record_flood("rpc:GetHistoryRequest", account)
        pool._rate_limit_gate = TelegramRateLimitGate()
        pool._flood_breaker = breaker
    collector = Collector(
        pool,
        db,
        SchedulerConfig(delay_between_requests_sec=0, collection_stream_timeout_sec=idle_timeout_sec),
        live_runtime_pause_gate=gate,
    )
    return collector, pool, requests


def _refusing_collector(db: Database, phone: str, until: datetime) -> tuple[Collector, MagicMock]:
    """A real Collector over a pool whose pick refuses its only account.

    The refusal is the pick's own verdict (#1847): the account is blocked by
    ``family: history`` until ``until`` — what the pool answers when the one
    account's history reads are paused.
    """
    pool = make_mock_pool(get_available_client=AsyncMock(return_value=None))
    pool.clients = {phone: AsyncMock()}
    pool.disconnect_all = AsyncMock()
    pool.get_stats_availability = AsyncMock(
        return_value=SimpleNamespace(
            state="all_flooded",
            retry_after_sec=int((until - datetime.now(timezone.utc)).total_seconds()),
            next_available_at_utc=until,
            accounts=((phone, until, "family: history"),),
        )
    )
    return Collector(pool, db, SchedulerConfig(delay_between_requests_sec=0)), pool


async def _pause_history(db: Database, phone: str = _PAUSED_PHONE, *, minutes: int = 10) -> datetime:
    """Telegram flood-waited the phone's history reads: the pool keeps that as a
    family row (#1832), and every later history read of the phone waits for it."""
    until = datetime.now(timezone.utc) + timedelta(minutes=minutes)
    await db.repos.accounts.set_family_flood(phone, "history", until)
    return until


async def _seed_channel(db: Database, channel_id: int) -> Channel:
    await db.add_channel(Channel(channel_id=channel_id, title="Interrupted"))
    stored = await db.get_channel_by_channel_id(channel_id)
    assert stored is not None
    return stored


async def _stored_message_ids(db: Database, channel_id: int) -> list[int]:
    cursor = await db.execute("SELECT message_id FROM messages WHERE channel_id = ? ORDER BY message_id", (channel_id,))
    return [row["message_id"] for row in await cursor.fetchall()]


async def _wait_task(db: Database, task_id: int, *, settled: bool) -> CollectionTask:
    """The task once the running pass is over: terminal, or (``settled``) pending with a retry time."""
    deadline = asyncio.get_running_loop().time() + _SETTLE_SEC
    while True:
        task = await db.get_collection_task(task_id)
        assert task is not None
        if task.status in _TERMINAL or (settled and task.run_after is not None):
            return task
        assert asyncio.get_running_loop().time() < deadline, f"task #{task_id} never left {task.status}"
        await asyncio.sleep(0.01)


def _hold_at_deferral(monkeypatch, queue: CollectionQueue, db: Database) -> None:
    """Pause the queue the moment a deferral is written.

    The row then stays `pending` for as long as the test reads it. Polled
    alone, a reader that stalls for the whole retry window sees the retry
    that followed instead (PR 2174's first CI run, #2176). `queue.resume()`
    lets the retry start."""
    reschedule = db.repos.tasks.reschedule_collection_task

    async def _pausing(task_id: int, **kwargs) -> None:
        await reschedule(task_id, **kwargs)
        queue.pause()

    monkeypatch.setattr(db.repos.tasks, "reschedule_collection_task", _pausing)


# How far past its retry time a held deferral is read.
_HELD_READ_SEC = 0.1


async def _wait_held_task(db: Database, task_id: int) -> CollectionTask:
    """The task's deferral, read once its retry time has passed.

    Only a queue that holds the retry (`_hold_at_deferral`) still has it then:
    a reading this late finds the retry that followed — or its end — every
    time, where a prompt one does once in a CI run (#2176)."""
    waiting = await _wait_task(db, task_id, settled=True)
    due_in = 0.0
    if waiting.run_after is not None:
        due_in = max(0.0, (waiting.run_after - datetime.now(timezone.utc)).total_seconds())
    await asyncio.sleep(due_in + _HELD_READ_SEC)
    held = await db.get_collection_task(task_id)
    assert held is not None
    return held


# === channel collection: the stream idle timeout (#2015) ===


@pytest.mark.anyio
async def test_stream_idle_leaves_the_task_pending_with_its_reason(tmp_path, caplog):
    """A pass the idle timeout cut short is pending, not completed.

    The row names the timeout, the messages it saved and when the retry
    continues; the saved part is in the store with the cursor past it, and the
    queue still owns the retry."""
    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    queue: CollectionQueue | None = None
    try:
        stored = await _seed_channel(db, -100201)
        collector, _pool, requests = _stalling_collector(db, _five_then_silence)
        queue = CollectionQueue(collector, db)
        before = datetime.now(timezone.utc)

        with caplog.at_level(logging.DEBUG, logger="tg_agent.collection_queue"):
            task_id = await queue.enqueue(stored, force=True)
            assert task_id is not None
            task = await _wait_task(db, task_id, settled=True)

        assert requests == [0]
        assert task.status == CollectionTaskStatus.PENDING
        assert task.error is None
        assert task.run_after is not None
        assert task.run_after >= before + timedelta(seconds=CollectionQueue.RETRY_PASS_DELAY_SEC - 1)
        assert "таймаут" in (task.note or "")
        assert "сохранено 5 сообщ." in (task.note or "")  # the count, not a digit of the time stamp
        assert task.messages_collected == 5
        assert await _stored_message_ids(db, -100201) == [1, 2, 3, 4, 5]
        refreshed = await db.get_channel_by_channel_id(-100201)
        assert refreshed is not None
        assert refreshed.last_collected_id == 5
        assert task_id in queue._known_task_ids
        # A quiet waiting, like every other deferral: no error line, no traceback.
        assert [record for record in caplog.records if record.levelno >= logging.ERROR] == []
    finally:
        if queue is not None:
            await queue.shutdown()
        await db.close()


@pytest.mark.anyio
async def test_stream_idle_continues_from_the_saved_place(tmp_path, monkeypatch):
    """The retry reads the tail only: it starts at the cursor the cut pass saved."""
    monkeypatch.setattr(CollectionQueue, "RETRY_PASS_DELAY_SEC", 0.0)
    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    queue: CollectionQueue | None = None
    try:
        stored = await _seed_channel(db, -100202)

        def _answer(min_id: int) -> AsyncIterator:
            # The first request gets five posts and then silence; the next one
            # is answered to the end of the history.
            return _SilentAfterStream(_posts(1, 5)) if min_id == 0 else AsyncIterMessages(_posts(6, 8))

        collector, _pool, requests = _stalling_collector(db, _answer)
        queue = CollectionQueue(collector, db)
        task_id = await queue.enqueue(stored, force=True)
        assert task_id is not None

        task = await _wait_task(db, task_id, settled=False)

        assert task.status == CollectionTaskStatus.COMPLETED
        assert task.error is None
        assert requests == [0, 5]
        assert await _stored_message_ids(db, -100202) == list(range(1, 9))
        refreshed = await db.get_channel_by_channel_id(-100202)
        assert refreshed is not None
        assert refreshed.last_collected_id == 8
    finally:
        if queue is not None:
            await queue.shutdown()
        await db.close()


@pytest.mark.anyio
async def test_full_task_continues_from_the_saved_place(tmp_path, monkeypatch):
    """A ``full`` task cut short continues from the cursor, not from the top."""
    monkeypatch.setattr(CollectionQueue, "RETRY_PASS_DELAY_SEC", 0.0)
    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    queue: CollectionQueue | None = None
    try:
        stored = await _seed_channel(db, -100203)

        def _answer(min_id: int) -> AsyncIterator:
            return _SilentAfterStream(_posts(1, 5)) if min_id == 0 else AsyncIterMessages(_posts(6, 8))

        collector, _pool, requests = _stalling_collector(db, _answer)
        queue = CollectionQueue(collector, db)
        task_id = await queue.enqueue(stored, force=True, full=True)
        assert task_id is not None
        queued = await db.get_collection_task(task_id)
        assert queued is not None
        assert cast("dict[str, Any]", queued.payload or {}).get("full") is True

        task = await _wait_task(db, task_id, settled=False)

        assert task.status == CollectionTaskStatus.COMPLETED
        assert requests == [0, 5]
        assert cast("dict[str, Any]", task.payload or {}).get("full") is False
        assert await _stored_message_ids(db, -100203) == list(range(1, 9))
    finally:
        if queue is not None:
            await queue.shutdown()
        await db.close()


@pytest.mark.anyio
async def test_full_task_that_saved_nothing_stays_full(tmp_path, monkeypatch):
    """A ``full`` task cut short before it saved anything keeps reading from
    the top: the cursor never moved, so an incremental retry would skip the
    very history ``full`` was asked to read."""
    monkeypatch.setattr(CollectionQueue, "RETRY_PASS_DELAY_SEC", 0.0)
    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    queue: CollectionQueue | None = None
    try:
        stored = await _seed_channel(db, -100206)
        await db.update_channel_last_id(-100206, 10)

        def _answer(min_id: int) -> AsyncIterator:
            if len(requests) == 1:
                return _SilentAfterStream([])  # the full read stalls before its first post
            # From the top: the whole history. From the cursor: the tail alone.
            return AsyncIterMessages(_posts(1, 13) if min_id == 0 else _posts(11, 13))

        collector, _pool, requests = _stalling_collector(db, _answer)
        queue = CollectionQueue(collector, db)
        task_id = await queue.enqueue(stored, force=True, full=True)
        assert task_id is not None

        task = await _wait_task(db, task_id, settled=False)

        assert task.status == CollectionTaskStatus.COMPLETED
        assert requests == [0, 0]  # the retry is a full one again
        assert cast("dict[str, Any]", task.payload or {}).get("full") is True
        assert await _stored_message_ids(db, -100206) == list(range(1, 14))
    finally:
        if queue is not None:
            await queue.shutdown()
        await db.close()


# === a cut ``full`` read continues from what it stored (#2055) ===


def _history_above(min_id: int, last: int = 127) -> AsyncIterator:
    """The history a pass reads when it starts where the cut pass saved."""
    return AsyncIterMessages(_posts(min_id + 1, last))


@pytest.mark.anyio
@pytest.mark.parametrize("cut", ["flood_wait", "idle"])
async def test_full_read_below_the_cursor_continues_from_what_it_stored(tmp_path, monkeypatch, cut):
    """The owner's live run: a ``full`` task on a channel whose cursor sits
    above is cut below that cursor.

    The cursor only moves forward, so the cut pass left it where it was, and
    the row says nothing about how far the read got. The read still goes on
    from the last post the cut pass stored — in the same pass after a short
    FloodWait, or in the task's retry after an idle one — and the task ends
    with the whole history. It used to continue from the row's cursor: a
    12.9k-post channel read 3000 posts below its old cursor and the task said
    ``completed``."""
    monkeypatch.setattr(CollectionQueue, "RETRY_PASS_DELAY_SEC", 0.0)
    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    queue: CollectionQueue | None = None
    try:
        await _seed_channel(db, -100231)
        await db.update_channel_last_id(-100231, 10)  # collected up to here; the store was purged since
        stored = await db.get_channel_by_channel_id(-100231)
        assert stored is not None
        cuts = {
            "flood_wait": lambda: _CutByLimit(_posts(1, 5), FloodWaitError(request=None, capture=3)),
            "idle": lambda: _SilentAfterStream(_posts(1, 5)),
        }

        def _answer(min_id: int) -> AsyncIterator:
            if min_id == 0:
                return cuts[cut]()
            return _history_above(min_id, 14)

        collector, _pool, requests = _stalling_collector(db, _answer)
        queue = CollectionQueue(collector, db)
        task_id = await queue.enqueue(stored, force=True, full=True)
        assert task_id is not None

        task = await _wait_task(db, task_id, settled=False)

        assert task.status == CollectionTaskStatus.COMPLETED
        assert requests == [0, 5]  # the saved place, not the row's cursor
        assert task.messages_collected == 14
        assert await _stored_message_ids(db, -100231) == list(range(1, 15))
    finally:
        if queue is not None:
            await queue.shutdown()
        await db.close()


@pytest.mark.anyio
async def test_full_task_cut_by_a_long_flood_wait_resumes_after_its_deferral(tmp_path):
    """The issue's own run: 100 saved, then Telegram flood-waits the history
    for longer than a pass waits and no account can take the read. The task is
    deferred with where its pass saved on its row; the retry — here of a worker
    that started while the task waited — reads on from there, not from the top."""
    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    first: CollectionQueue | None = None
    second: CollectionQueue | None = None
    try:
        stored = await _seed_channel(db, -100232)

        def _answer(min_id: int) -> AsyncIterator:
            if len(requests) == 1:
                return _CutByLimit(_posts(1, 100), FloodWaitError(request=None, capture=600))
            return _history_above(min_id)

        collector, pool, requests = _stalling_collector(db, _answer)
        client = pool.clients[_ACCOUNT]
        pool.get_available_client = AsyncMock(side_effect=[(client, _ACCOUNT), None])
        until = datetime.now(timezone.utc) + timedelta(seconds=600)
        pool.get_stats_availability = AsyncMock(
            return_value=SimpleNamespace(
                state="all_flooded",
                retry_after_sec=600,
                next_available_at_utc=until,
                accounts=((_ACCOUNT, until, "family: history"),),
            )
        )
        first = CollectionQueue(collector, db)
        task_id = await first.enqueue(stored, force=True, full=True)
        assert task_id is not None

        waiting = await _wait_task(db, task_id, settled=True)

        assert requests == [0]
        assert waiting.status == CollectionTaskStatus.PENDING
        assert waiting.messages_collected == 100
        assert "Flood Wait" in (waiting.note or "")
        assert cast("dict[str, Any]", waiting.payload or {}).get("resume_from") == 100
        await first.shutdown()
        first = None

        # The window is over by the time the next worker starts.
        await db.repos.tasks.reschedule_collection_task(
            task_id, run_after=datetime.now(timezone.utc) - timedelta(seconds=1)
        )
        collector, _pool, requests = _stalling_collector(db, _history_above)
        second = CollectionQueue(collector, db)
        await second.requeue_startup_tasks()

        task = await _wait_task(db, task_id, settled=False)

        assert requests == [100]  # from the saved place, not from the top
        assert task.status == CollectionTaskStatus.COMPLETED
        assert task.messages_collected == 127  # the 100 the first pass saved and the 27 after them
        assert await _stored_message_ids(db, -100232) == list(range(1, 128))
    finally:
        for queue in (first, second):
            if queue is not None:
                await queue.shutdown()
        await db.close()


@pytest.mark.anyio
async def test_full_read_cut_by_a_schema_drift_rotation_continues_from_what_it_stored(db):
    """The rotation after a schema-drift parse failure continues the same way
    as the one after a FloodWait: from the last post the cut pass stored."""
    await _seed_channel(db, -100233)
    await db.update_channel_last_id(-100233, 127)
    stored = await db.get_channel_by_channel_id(-100233)
    assert stored is not None

    def _answer(min_id: int) -> AsyncIterator:
        if min_id == 0:
            return _CutByLimit(_posts(1, 100), TypeNotFoundError(0x1C32B11C, b"\x1c\xb12\x1c"))
        return _history_above(min_id)

    collector, pool, requests = _stalling_collector(db, _answer)
    drifted = pool.clients[_ACCOUNT]
    rotated = AsyncMock()
    rotated.get_entity = drifted.get_entity
    rotated.iter_messages = drifted.iter_messages
    pool.clients["+7001"] = rotated
    pool.get_available_client = AsyncMock(side_effect=[(drifted, _ACCOUNT), (rotated, "+7001")])
    pool.has_rotatable_resolve_phone = AsyncMock(return_value=True)

    count = await collector.collect_single_channel(stored, full=True)

    assert requests == [0, 100]  # the saved place, not the row's cursor
    assert count == 127
    assert await _stored_message_ids(db, -100233) == list(range(1, 128))


@pytest.mark.anyio
async def test_a_continued_read_cut_again_updates_its_place(tmp_path, monkeypatch):
    """The second cut of a continued read moves the place again.

    The first cut put ``resume_from`` on the row, and its retry went back
    incremental. Cut again, the deferral must carry the newer place: the
    stale one has the retry reread the posts between the two places and
    count them twice."""
    monkeypatch.setattr(CollectionQueue, "RETRY_PASS_DELAY_SEC", 0.0)
    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    queue: CollectionQueue | None = None
    try:
        await _seed_channel(db, -100234)
        await db.update_channel_last_id(-100234, 10)  # collected up to here; the store was purged since
        stored = await db.get_channel_by_channel_id(-100234)
        assert stored is not None

        def _answer(min_id: int) -> AsyncIterator:
            if min_id == 0:
                return _SilentAfterStream(_posts(1, 5))
            if min_id == 5:
                return _SilentAfterStream(_posts(6, 12))
            return _history_above(min_id, 14)

        collector, _pool, requests = _stalling_collector(db, _answer)
        queue = CollectionQueue(collector, db)
        task_id = await queue.enqueue(stored, force=True, full=True)
        assert task_id is not None

        task = await _wait_task(db, task_id, settled=False)

        assert requests == [0, 5, 12]  # every cut moved the place
        assert task.status == CollectionTaskStatus.COMPLETED
        assert task.messages_collected == 14
        assert cast("dict[str, Any]", task.payload or {}).get("resume_from") == 12
        assert await _stored_message_ids(db, -100234) == list(range(1, 15))
    finally:
        if queue is not None:
            await queue.shutdown()
        await db.close()


@pytest.mark.anyio
async def test_full_read_cut_by_a_connection_error_reads_on_from_what_it_stored(tmp_path, monkeypatch):
    """A transport cut is a cut like a flood: the reconnect retry reads on
    from the saved place, not from the top."""
    monkeypatch.setattr(CollectionQueue, "RETRY_PASS_DELAY_SEC", 0.0)
    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    queue: CollectionQueue | None = None
    try:
        await _seed_channel(db, -100235)
        await db.update_channel_last_id(-100235, 10)  # collected up to here; the store was purged since
        stored = await db.get_channel_by_channel_id(-100235)
        assert stored is not None

        def _answer(min_id: int) -> AsyncIterator:
            if len(requests) == 1:
                return _CutByLimit(_posts(1, 100), ConnectionError("socket dropped"))
            return _history_above(min_id)

        collector, pool, requests = _stalling_collector(db, _answer)
        pool.reconnect_phone = AsyncMock(return_value=True)
        queue = CollectionQueue(collector, db)
        task_id = await queue.enqueue(stored, force=True, full=True)
        assert task_id is not None

        task = await _wait_task(db, task_id, settled=False)

        assert requests == [0, 100]  # the saved place, not the top
        assert task.status == CollectionTaskStatus.COMPLETED
        assert task.messages_collected == 127
        assert await _stored_message_ids(db, -100235) == list(range(1, 128))
    finally:
        if queue is not None:
            await queue.shutdown()
        await db.close()


@pytest.mark.anyio
async def test_an_orphaned_continued_task_keeps_the_count_of_its_saved_place(tmp_path):
    """A worker that died inside a continued pass leaves the base of the
    task's ended passes, not zero: the retry counts on from the posts its
    saved place covers — 100 + 27, not 27 (#2017, #2055)."""
    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    first: CollectionQueue | None = None
    second: CollectionQueue | None = None
    try:
        stored = await _seed_channel(db, -100236)

        def _answer(min_id: int) -> AsyncIterator:
            if len(requests) == 1:
                return _CutByLimit(_posts(1, 100), FloodWaitError(request=None, capture=600))
            return _history_above(min_id)

        collector, pool, requests = _stalling_collector(db, _answer)
        client = pool.clients[_ACCOUNT]
        pool.get_available_client = AsyncMock(side_effect=[(client, _ACCOUNT), None])
        until = datetime.now(timezone.utc) + timedelta(seconds=600)
        pool.get_stats_availability = AsyncMock(
            return_value=SimpleNamespace(
                state="all_flooded",
                retry_after_sec=600,
                next_available_at_utc=until,
                accounts=((_ACCOUNT, until, "family: history"),),
            )
        )
        first = CollectionQueue(collector, db)
        task_id = await first.enqueue(stored, force=True, full=True)
        assert task_id is not None

        waiting = await _wait_task(db, task_id, settled=True)

        assert waiting.status == CollectionTaskStatus.PENDING
        assert waiting.messages_collected == 100
        assert cast("dict[str, Any]", waiting.payload or {}).get("resume_from") == 100
        await first.shutdown()
        first = None

        # The next worker picked the task up and died inside its continued
        # pass: the row was RUNNING with a count a dead pass wrote. The dead
        # holder is on the row (#2478) — an identity no running process
        # vouches for, what a recovery reads after a crash.
        await db.repos.tasks.update_collection_task(task_id, CollectionTaskStatus.RUNNING)
        await db.repos.tasks.update_collection_task_progress(task_id, 120)
        await db.execute_write(
            "UPDATE collection_tasks SET claim_start_identity = ? WHERE status = ?",
            (_RECOVER_STAMP, CollectionTaskStatus.RUNNING.value),
        )
        assert await db.repos.tasks.reset_orphaned_running_tasks() == 1
        orphan = await db.get_collection_task(task_id)
        assert orphan is not None
        assert orphan.status == CollectionTaskStatus.PENDING
        # The posts the saved place covers, not the dead pass's 120: the retry
        # reads on from the place and counts only what is above it.
        assert orphan.messages_collected == 100

        await db.repos.tasks.reschedule_collection_task(
            task_id, run_after=datetime.now(timezone.utc) - timedelta(seconds=1)
        )
        collector, _pool, requests = _stalling_collector(db, _history_above)
        second = CollectionQueue(collector, db)
        await second.requeue_startup_tasks()

        task = await _wait_task(db, task_id, settled=False)

        assert requests == [100]
        assert task.status == CollectionTaskStatus.COMPLETED
        assert task.messages_collected == 127
        assert await _stored_message_ids(db, -100236) == list(range(1, 128))
    finally:
        for queue in (first, second):
            if queue is not None:
                await queue.shutdown()
        await db.close()


@pytest.mark.anyio
async def test_a_shutdown_reset_of_a_continued_task_keeps_the_count_of_its_place(tmp_path):
    """A continued pass the worker itself stopped (a graceful shutdown sends
    the task back to pending) leaves the base of the task's ended passes, not
    the stopped pass's count: the retry reads the stopped pass's posts again,
    so counting them twice is the death-of-a-worker double the orphan reset
    guards against (#2055)."""
    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    first: CollectionQueue | None = None
    second: CollectionQueue | None = None
    try:
        stored = await _seed_channel(db, -100238)

        def _answer(min_id: int) -> AsyncIterator:
            if len(requests) == 1:
                return _CutByLimit(_posts(1, 100), FloodWaitError(request=None, capture=600))
            return _history_above(min_id)

        collector, pool, requests = _stalling_collector(db, _answer)
        client = pool.clients[_ACCOUNT]
        pool.get_available_client = AsyncMock(side_effect=[(client, _ACCOUNT), None])
        until = datetime.now(timezone.utc) + timedelta(seconds=600)
        pool.get_stats_availability = AsyncMock(
            return_value=SimpleNamespace(
                state="all_flooded",
                retry_after_sec=600,
                next_available_at_utc=until,
                accounts=((_ACCOUNT, until, "family: history"),),
            )
        )
        first = CollectionQueue(collector, db)
        task_id = await first.enqueue(stored, force=True, full=True)
        assert task_id is not None

        waiting = await _wait_task(db, task_id, settled=True)

        assert waiting.status == CollectionTaskStatus.PENDING
        assert waiting.messages_collected == 100
        await first.shutdown()
        first = None

        # The next worker picked the task up, and the operator stopped it
        # mid-pass: the row was RUNNING with the count the stopped pass had
        # written above the place.
        await db.repos.tasks.update_collection_task(task_id, CollectionTaskStatus.RUNNING)
        await db.repos.tasks.update_collection_task_progress(task_id, 120)
        await db.repos.tasks.reset_collection_task_to_pending(task_id, note="stopped for shutdown")

        stopped = await db.get_collection_task(task_id)
        assert stopped is not None
        assert stopped.status == CollectionTaskStatus.PENDING
        assert stopped.messages_collected == 100  # the place's posts, not the stopped pass's 120

        await db.repos.tasks.reschedule_collection_task(
            task_id, run_after=datetime.now(timezone.utc) - timedelta(seconds=1)
        )
        collector, _pool, requests = _stalling_collector(db, _history_above)
        second = CollectionQueue(collector, db)
        await second.requeue_startup_tasks()

        task = await _wait_task(db, task_id, settled=False)

        assert requests == [100]
        assert task.status == CollectionTaskStatus.COMPLETED
        assert task.messages_collected == 127
        assert await _stored_message_ids(db, -100238) == list(range(1, 128))
    finally:
        for queue in (first, second):
            if queue is not None:
                await queue.shutdown()
        await db.close()


@pytest.mark.anyio
async def test_a_continued_pass_whose_cursor_write_refused_keeps_its_count(tmp_path, monkeypatch):
    """The retry of a continued pass rereads nothing: the count its saved
    place covers stays the base even when the cursor write refused — the
    retry reads on from the place, above what it stored (#2170, #2055)."""
    from tests.test_unwritten_pass import _busy_cursor

    monkeypatch.setattr(CollectionQueue, "RETRY_PASS_DELAY_SEC", 0.3)
    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    queue: CollectionQueue | None = None
    try:
        await _seed_channel(db, -100237)
        await db.update_channel_last_id(-100237, 10)  # collected up to here; the store was purged since
        stored = await db.get_channel_by_channel_id(-100237)
        assert stored is not None

        def _answer(min_id: int) -> AsyncIterator:
            return AsyncIterMessages(_posts(min_id + 1, 8))

        collector, _pool, requests = _stalling_collector(db, _answer)
        _busy_cursor(monkeypatch, db, moving_to=8)  # the first pass's cursor write
        queue = CollectionQueue(collector, db)
        _hold_at_deferral(monkeypatch, queue, db)
        task_id = await queue.enqueue(stored, force=True, full=True)
        assert task_id is not None

        waiting = await _wait_task(db, task_id, settled=True)

        assert waiting.status == CollectionTaskStatus.PENDING
        assert "could not be moved to 8" in (waiting.note or "")
        # The eight posts are the base: the retry continues above them.
        assert waiting.messages_collected == 8
        assert await _stored_message_ids(db, -100237) == list(range(1, 9))

        queue.resume()
        task = await _wait_task(db, task_id, settled=False)

        assert task.status == CollectionTaskStatus.COMPLETED
        assert requests == [0, 8]
        assert task.messages_collected == 8
        assert await _stored_message_ids(db, -100237) == list(range(1, 9))
    finally:
        if queue is not None:
            await queue.shutdown()
        await db.close()


@pytest.mark.anyio
async def test_stream_idle_gives_up_after_the_retry_budget(tmp_path, monkeypatch):
    """Three idle passes end the task failed with the reason — never completed,
    and no fourth pass is scheduled."""
    monkeypatch.setattr(CollectionQueue, "RETRY_PASS_DELAY_SEC", 0.0)
    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    queue: CollectionQueue | None = None
    try:
        stored = await _seed_channel(db, -100204)
        collector, _pool, requests = _stalling_collector(db, _five_then_silence)
        queue = CollectionQueue(collector, db)
        task_id = await queue.enqueue(stored, force=True)
        assert task_id is not None

        task = await _wait_task(db, task_id, settled=False)

        assert task.status == CollectionTaskStatus.FAILED
        assert requests == [0, 5, 10]  # every pass resumed where the last one saved
        # The reason names the timeout and the last pass's own count; the count
        # on the row is what all three passes saved (#2017), and it is stored.
        assert task.messages_collected == 15
        assert task.run_after is None
        assert task.error is not None
        assert "Stream idle timeout" in task.error
        assert "5 message(s) saved by this pass" in task.error
        assert "Отложено" not in (task.note or "")  # a past deferral is not a live one
        assert await _stored_message_ids(db, -100204) == list(range(1, 16))
        await drain_loop()
        assert requests == [0, 5, 10]
        assert not queue._delayed_requeues
        assert task_id not in queue._known_task_ids
    finally:
        if queue is not None:
            await queue.shutdown()
        await db.close()


@pytest.mark.anyio
async def test_blocked_stream_idle_waits_for_the_window(tmp_path):
    """An idle under a blocked read (#2004) is deferred until the guard's window
    opens, and the note still names the guard."""
    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    queue: CollectionQueue | None = None
    try:
        stored = await _seed_channel(db, -100205)
        collector, _pool, _requests = _stalling_collector(db, _five_then_silence, blocked=True)
        queue = CollectionQueue(collector, db)
        before = datetime.now(timezone.utc)
        task_id = await queue.enqueue(stored, force=True)
        assert task_id is not None

        task = await _wait_task(db, task_id, settled=True)

        # The breaker's cooldown is five minutes: not the plain retry delay.
        assert task.status == CollectionTaskStatus.PENDING
        assert task.run_after is not None
        assert task.run_after >= before + timedelta(seconds=290)
        assert "GetHistoryRequest" in (task.note or "")
    finally:
        if queue is not None:
            await queue.shutdown()
        await db.close()


# === the task's count is what all its passes saved (#2017) ===


class _CutByLimit:
    """Yields ``messages``, then refuses the next page — a pass a limit cuts short."""

    def __init__(self, messages: list, refusal: Exception) -> None:
        self._messages = iter(messages)
        self._refusal = refusal

    def __aiter__(self) -> _CutByLimit:
        return self

    async def __anext__(self):
        message = next(self._messages, None)
        if message is None:
            raise self._refusal
        return message


def _short_limit_waits(monkeypatch) -> None:
    """A pass the gate refused is continued at once, like an idle one."""
    monkeypatch.setattr(CollectionQueue, "RETRY_PASS_DELAY_SEC", 0.0)
    monkeypatch.setattr("tg_agent.collection_queue.GATE_RATE_LIMIT_RETRY_BUFFER_SEC", 0.0)


def _gate_refusal() -> TelegramRateLimitedError:
    """The project's own gate refusing a history page — a limit, never Telegram's."""
    return TelegramRateLimitedError(_ACCOUNT, "history", 0.3)


def _cut_by_gate(messages: list) -> _CutByLimit:
    """The gate refuses the page after ``messages``."""
    return _CutByLimit(messages, _gate_refusal())


@pytest.mark.anyio
async def test_task_count_is_the_sum_of_its_passes(tmp_path, monkeypatch, capsys):
    """What the task saved is what all its passes saved.

    The owner's live run: a channel of 127 messages, the first pass saved 100
    and the stream went silent, the retry read the other 27. While the task
    waits, the row keeps the 100 and says why it waits. Once it ends, its count
    is 127, the past deferral is closed, and every report reads that one row."""
    monkeypatch.setattr(CollectionQueue, "RETRY_PASS_DELAY_SEC", 0.3)
    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    queue: CollectionQueue | None = None
    try:
        stored = await _seed_channel(db, -100207)

        def _answer(min_id: int) -> AsyncIterator:
            return _SilentAfterStream(_posts(1, 100)) if min_id == 0 else AsyncIterMessages(_posts(101, 127))

        collector, _pool, requests = _stalling_collector(db, _answer)
        queue = CollectionQueue(collector, db)
        _hold_at_deferral(monkeypatch, queue, db)
        task_id = await queue.enqueue(stored, force=True)
        assert task_id is not None

        waiting = await _wait_held_task(db, task_id)

        assert requests == [0]
        assert waiting.status == CollectionTaskStatus.PENDING
        assert waiting.messages_collected == 100
        assert "сохранено 100 сообщ." in (waiting.note or "")

        queue.resume()
        task = await _wait_task(db, task_id, settled=False)

        assert requests == [0, 100]
        assert task.status == CollectionTaskStatus.COMPLETED
        assert task.messages_collected == 127
        assert task.run_after is None  # a finished task continues nowhere
        assert task.note is None  # and its past deferral is not a live one
        stored_ids = await _stored_message_ids(db, -100207)
        assert stored_ids == list(range(1, 128))
        assert task.messages_collected == len(stored_ids)  # the count is the store, not a pass
        refreshed = await db.get_channel_by_channel_id(-100207)
        assert refreshed is not None
        assert refreshed.last_collected_id == 127

        # `channel collect --wait` and the jobs read model say what the row says.
        from tg_agent.cli.commands.channel import _wait_for_task

        await _wait_for_task(db, task_id)
        assert capsys.readouterr().out == "Собрано 127 сообщений.\n"
        jobs = await JobsReadModel(db).list_jobs(sources=[JobSource.COLLECTION_TASK])
        assert [(job.result_summary, job.run_after, job.note) for job in jobs] == [("127", None, None)]
    finally:
        if queue is not None:
            await queue.shutdown()
        await db.close()


@pytest.mark.anyio
async def test_limit_cut_pass_leaves_its_count_to_the_continuation(tmp_path, monkeypatch):
    """The issue's own run: 500 saved, then the gate refuses the next page. The
    same task reads the remaining 10 — and says 510, not the last 10."""
    _short_limit_waits(monkeypatch)
    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    queue: CollectionQueue | None = None
    try:
        stored = await _seed_channel(db, -100208)

        def _answer(min_id: int) -> AsyncIterator:
            if min_id == 0:
                return _cut_by_gate(_posts(1, 500))
            return AsyncIterMessages(_posts(501, 510))

        collector, _pool, requests = _stalling_collector(db, _answer)
        queue = CollectionQueue(collector, db)
        _hold_at_deferral(monkeypatch, queue, db)
        task_id = await queue.enqueue(stored, force=True)
        assert task_id is not None

        waiting = await _wait_held_task(db, task_id)

        assert waiting.status == CollectionTaskStatus.PENDING
        assert waiting.messages_collected == 500  # the deferral keeps what the pass saved
        assert "rate-limited" in (waiting.note or "")

        queue.resume()
        task = await _wait_task(db, task_id, settled=False)

        assert requests == [0, 500]
        assert task.status == CollectionTaskStatus.COMPLETED
        assert task.messages_collected == 510
        assert task.run_after is None
        assert task.note is None
        assert await _stored_message_ids(db, -100208) == list(range(1, 511))
    finally:
        if queue is not None:
            await queue.shutdown()
        await db.close()


@pytest.mark.anyio
@pytest.mark.parametrize("second_cut", [_SilentAfterStream, _cut_by_gate], ids=["timeout", "limit"])
async def test_count_carries_over_a_second_cut(tmp_path, monkeypatch, second_cut):
    """Every deferral carries the count. Cut by the timeout after 100, then — by
    the timeout again or by the gate — after 20 more; the third pass reads the
    last 7, and the task says 127, not what the last pass alone saved."""
    _short_limit_waits(monkeypatch)
    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    queue: CollectionQueue | None = None
    try:
        stored = await _seed_channel(db, -100209)

        def _answer(min_id: int) -> AsyncIterator:
            if min_id == 0:
                return _SilentAfterStream(_posts(1, 100))
            if min_id == 100:
                return second_cut(_posts(101, 120))
            return AsyncIterMessages(_posts(121, 127))

        collector, _pool, requests = _stalling_collector(db, _answer)
        queue = CollectionQueue(collector, db)
        task_id = await queue.enqueue(stored, force=True)
        assert task_id is not None

        task = await _wait_task(db, task_id, settled=False)

        assert requests == [0, 100, 120]
        assert task.status == CollectionTaskStatus.COMPLETED
        assert task.messages_collected == 127
        assert task.run_after is None
        assert task.note is None
        assert await _stored_message_ids(db, -100209) == list(range(1, 128))
    finally:
        if queue is not None:
            await queue.shutdown()
        await db.close()


@pytest.mark.anyio
async def test_full_task_cut_by_a_limit_reads_on_from_what_it_stored(tmp_path, monkeypatch):
    """The issue's own run: a ``full`` task reads 100 posts, then the gate
    refuses the next page. The same task is deferred and reads on from the
    100th — not from the top, transferring the 100 again — and says 127: the
    100 its first pass saved and the 27 after them."""
    _short_limit_waits(monkeypatch)
    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    queue: CollectionQueue | None = None
    try:
        stored = await _seed_channel(db, -100210)

        def _answer(min_id: int) -> AsyncIterator:
            if len(requests) == 1:
                return _cut_by_gate(_posts(1, 100))
            return _history_above(min_id)

        collector, _pool, requests = _stalling_collector(db, _answer)
        queue = CollectionQueue(collector, db)
        task_id = await queue.enqueue(stored, force=True, full=True)
        assert task_id is not None

        task = await _wait_task(db, task_id, settled=False)

        assert requests == [0, 100]
        assert task.status == CollectionTaskStatus.COMPLETED
        assert task.messages_collected == 127
        assert cast("dict[str, Any]", task.payload or {}).get("resume_from") == 100
        assert await _stored_message_ids(db, -100210) == list(range(1, 128))
    finally:
        if queue is not None:
            await queue.shutdown()
        await db.close()


@pytest.mark.anyio
async def test_count_survives_a_restart_between_passes(tmp_path, monkeypatch):
    """The count lives on the task row, not in the queue: a worker that starts
    while the task waits adds its pass to what the one before it saved."""
    monkeypatch.setattr(CollectionQueue, "RETRY_PASS_DELAY_SEC", 0.3)
    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    first: CollectionQueue | None = None
    second: CollectionQueue | None = None
    try:
        stored = await _seed_channel(db, -100211)

        def _answer(min_id: int) -> AsyncIterator:
            return _SilentAfterStream(_posts(1, 100)) if min_id == 0 else AsyncIterMessages(_posts(101, 127))

        collector, _pool, _requests = _stalling_collector(db, _answer)
        first = CollectionQueue(collector, db)
        _hold_at_deferral(monkeypatch, first, db)
        task_id = await first.enqueue(stored, force=True)
        assert task_id is not None
        waiting = await _wait_held_task(db, task_id)
        assert waiting.status == CollectionTaskStatus.PENDING  # held: the retry is the next worker's pass
        assert waiting.messages_collected == 100
        await first.shutdown()
        first = None

        collector, _pool, _requests = _stalling_collector(db, _answer)
        second = CollectionQueue(collector, db)
        await second.requeue_startup_tasks()

        task = await _wait_task(db, task_id, settled=False)

        assert task.status == CollectionTaskStatus.COMPLETED
        assert task.messages_collected == 127
        assert task.run_after is None
        assert task.note is None
        assert await _stored_message_ids(db, -100211) == list(range(1, 128))
    finally:
        for queue in (first, second):
            if queue is not None:
                await queue.shutdown()
        await db.close()


@pytest.mark.anyio
@pytest.mark.parametrize("entry", ["repository", "bundle", "facade"])
async def test_a_deferral_keeps_the_count_it_is_not_given(db, entry):
    """Whichever layer defers a task, the count stays unless the caller gives one.

    The queue goes through the bundle, the in-process CLI through the facade,
    the draft-alert retry through the repository: none of them resets a task's
    count by leaving the argument out."""
    entries = {
        "repository": db.repos.tasks,
        "bundle": ChannelBundle.from_database(db),
        "facade": db,
    }
    task_id = await db.repos.tasks.create_collection_task(-100212, "Deferred")
    await db.repos.tasks.update_collection_task_progress(task_id, 100)

    await entries[entry].reschedule_collection_task(task_id, run_after=datetime.now(timezone.utc))

    task = await db.get_collection_task(task_id)
    assert task is not None
    assert task.status == CollectionTaskStatus.PENDING
    assert task.messages_collected == 100


@pytest.mark.anyio
async def test_a_pass_the_worker_died_inside_is_counted_once(tmp_path):
    """What a dead worker left behind is no base for the next pass.

    The worker died after one flush of a first pass: 500 messages are stored,
    but the channel's cursor moves only when a pass ends, so the next pass
    reads them again. The task says 527 — not 500 on top of its own 527."""
    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    queue: CollectionQueue | None = None
    try:
        await _seed_channel(db, -100213)
        task_id = await db.create_collection_task(-100213, "Interrupted")
        await db.update_collection_task(task_id, CollectionTaskStatus.RUNNING)
        await db.update_collection_task_progress(task_id, 500)  # what the dead pass flushed
        # The holder that died inside the pass is on the row (#2478): an
        # identity no running process vouches for.
        await db.execute_write(
            "UPDATE collection_tasks SET claim_start_identity = ? WHERE status = ?",
            (_RECOVER_STAMP, CollectionTaskStatus.RUNNING.value),
        )

        # The worker starts: the orphaned task goes back to the queue.
        assert await db.repos.tasks.reset_orphaned_running_tasks() == 1
        orphan = await db.get_collection_task(task_id)
        assert orphan is not None
        assert orphan.status == CollectionTaskStatus.PENDING

        collector, _pool, requests = _stalling_collector(db, lambda min_id: AsyncIterMessages(_posts(1, 527)))
        queue = CollectionQueue(collector, db)
        await queue.requeue_startup_tasks()

        task = await _wait_task(db, task_id, settled=False)

        assert requests == [0]  # from where the dead pass started: it reads the same 500 again
        assert task.status == CollectionTaskStatus.COMPLETED
        assert task.messages_collected == 527
        assert await _stored_message_ids(db, -100213) == list(range(1, 528))
    finally:
        if queue is not None:
            await queue.shutdown()
        await db.close()


# === a blocked read names its guard: the stored family pause (#2004) ===


@pytest.mark.anyio
async def test_stream_idle_under_a_stored_pause_names_the_pause(tmp_path):
    """A read Telegram flood-waited is a family row in the store — neither a
    gate window nor a breaker entry. An idle under it names the pause, the
    account and when it opens on the task, and the retry waits for that
    window (#2004). One account: nothing rotates the channel elsewhere."""
    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    queue: CollectionQueue | None = None
    try:
        stored = await _seed_channel(db, -100221)
        until = await _pause_history(db)
        collector, pool, _requests = _stalling_collector(db, _five_then_silence, account=_PAUSED_PHONE)
        pool._db = db  # the collector asks the pool's store what holds the read
        queue = CollectionQueue(collector, db)
        task_id = await queue.enqueue(stored, force=True)
        assert task_id is not None

        task = await _wait_task(db, task_id, settled=True)

        assert task.status == CollectionTaskStatus.PENDING
        assert task.run_after is not None
        assert task.run_after >= until + timedelta(seconds=GATE_RATE_LIMIT_RETRY_BUFFER_SEC - 1)
        note = task.note or ""
        assert "сохранено 5 сообщ." in note
        assert "чтение было заблокировано: blocked by gate: flood wait on history, phone +70...0001" in note
        assert f"window opens ~{until.isoformat()}" in note
        assert _PAUSED_PHONE not in note
    finally:
        if queue is not None:
            await queue.shutdown()
        await db.close()


@pytest.mark.anyio
async def test_all_accounts_deferral_names_what_blocks_each_account(real_pool_harness_factory, db, caplog):
    """One account, its history reads paused: the pick refuses it, and the
    deferral on the task and in the log names the pause and the account — the
    pick's own verdict (#1847), not only the window (#2004)."""
    harness = real_pool_harness_factory()
    harness.queue_cli_client(phone=_PAUSED_PHONE, client=FakeCliTelethonClient())
    await harness.add_account(_PAUSED_PHONE, session_string="s1", is_primary=True)
    await harness.initialize_connected_accounts()
    until = await _pause_history(db)
    collector = Collector(harness.pool, db, SchedulerConfig(delay_between_requests_sec=0))
    queue: CollectionQueue | None = None
    try:
        stored = await _seed_channel(db, -100222)
        queue = CollectionQueue(collector, db)
        with caplog.at_level(logging.INFO, logger="tg_agent.collection_queue"):
            task_id = await queue.enqueue(stored, force=True)
            assert task_id is not None
            task = await _wait_task(db, task_id, settled=True)

        assert task.status == CollectionTaskStatus.PENDING
        assert task.run_after is not None
        assert task.run_after >= until
        note = task.note or ""
        assert "все аккаунты во Flood Wait" in note
        assert _PAUSED in note
        assert f"window opens ~{until.isoformat()}" in note
        assert _PAUSED_PHONE not in note
        # One quiet line for the task, and it says the same as the row.
        rescheduled = [record.getMessage() for record in caplog.records if "all clients flooded" in record.getMessage()]
        assert rescheduled == [
            f"Rescheduled collection task {task_id} for channel -100222 until {task.run_after.isoformat()}: "
            f"all clients flooded{_PAUSED_SUFFIX.format(until=until.isoformat())}"
        ]
    finally:
        if queue is not None:
            await queue.shutdown()


# === channel collection in-process: the same truth without a daemon ===


@pytest.fixture
def channel_cli(cli_db, cli_init_patch):
    with cli_init_patch(cli_db, "tg_agent.cli.commands.channel.runtime.init_db"):
        yield cli_db


@pytest.fixture
def collect_cli(cli_db, cli_init_patch):
    with cli_init_patch(cli_db, "tg_agent.cli.commands.collect.runtime.init_db"):
        yield cli_db


def _no_daemon_patches(module: str, collector: Collector, pool: MagicMock) -> tuple:
    """The CLI collects itself: no daemon to hand off to, this pool, this collector."""
    from tg_shared.auth import TelegramAuth

    async def _init_pool(config, db_arg, **_kwargs):
        return TelegramAuth(0, ""), pool

    return (
        patch(f"{module}.runtime.init_pool", side_effect=_init_pool),
        patch(f"{module}.Collector", new=lambda _pool, _db, _config: collector),
    )


def _ensure_db_open(db) -> None:
    if db._connection.db is None:
        asyncio.run(db.initialize())


def _assert_rerun_advice(stderr: str, *, full: bool) -> None:
    """The advice after a cut read is true for the flag it was run with.

    ``full`` reads from the top, so only a rerun without it continues from the
    saved place; an incremental rerun does."""
    if full:
        assert "without --full" in stderr
        assert "rerun the command to continue from the saved place" not in stderr
    else:
        assert "rerun the command to continue from the saved place" in stderr


@pytest.mark.parametrize("full", [False, True], ids=["incremental", "full"])
def test_channel_collect_in_process_fails_on_an_interrupted_read(channel_cli, capsys, full):
    """`channel collect` without a daemon: a read the idle timeout cut short is
    a failed task and exit 1, not «Collected N messages» and a completed task."""
    db = channel_cli
    pk = asyncio.run(db.add_channel(Channel(channel_id=5011, title="Cut Short")))
    collector, pool, requests = _stalling_collector(db, _five_then_silence)
    patch_pool, patch_collector = _no_daemon_patches("tg_agent.cli.commands.channel", collector, pool)

    with patch_pool, patch_collector:
        from tg_agent.cli.commands.channel import run

        with pytest.raises(typer.Exit) as excinfo:
            run(ns(config="config.yaml", channel_action="collect", identifier=str(pk), full=full, wait=False))
        assert excinfo.value.exit_code == 1

    assert requests == [0]
    captured = capsys.readouterr()
    assert "Collected" not in captured.out
    assert "5 message(s) saved by this pass" in captured.err  # what the cut pass saved, by name
    _assert_rerun_advice(captured.err, full=full)
    _ensure_db_open(db)
    tasks = asyncio.run(db.get_collection_tasks(limit=1))
    assert tasks[0].status == CollectionTaskStatus.FAILED
    assert tasks[0].error is not None
    pool.disconnect_all.assert_awaited_once()


@pytest.mark.parametrize("full", [False, True], ids=["incremental", "full"])
def test_collect_channel_id_in_process_fails_on_an_interrupted_read(collect_cli, capsys, full):
    """`collect --channel-id` without a daemon exits 1 naming what was saved.

    The channel already has a cursor: an incremental pass reads from it, a
    `--full` one from the top (after its first-run sample)."""
    db = collect_cli
    asyncio.run(db.add_channel(Channel(channel_id=5012, title="Cut Short Too")))
    asyncio.run(db.update_channel_last_id(5012, 10))
    collector, pool, requests = _stalling_collector(db, _five_then_silence)
    patch_pool, patch_collector = _no_daemon_patches("tg_agent.cli.commands.collect", collector, pool)

    with patch_pool, patch_collector:
        from tg_agent.cli.commands.collect import collect_impl

        with pytest.raises(typer.Exit) as excinfo:
            asyncio.run(collect_impl("config.yaml", channel_id=5012, full=full))
        assert excinfo.value.exit_code == 1

    assert requests == [0 if full else 10]
    captured = capsys.readouterr()
    assert "5 message(s) saved by this pass" in captured.err
    assert "Collected 5 messages from channel 5012" not in captured.out
    _assert_rerun_advice(captured.err, full=full)


def test_channel_collect_full_that_read_nothing_is_rerun_as_it_was(channel_cli, capsys):
    """A `--full` run cut before its first post moved no cursor: the advice is
    a plain rerun, not "without --full" — that would skip the very history
    `--full` was asked to read."""
    db = channel_cli
    pk = asyncio.run(db.add_channel(Channel(channel_id=5013, title="Stalled At Once")))
    asyncio.run(db.update_channel_last_id(5013, 10))
    collector, pool, requests = _stalling_collector(db, lambda min_id: _SilentAfterStream([]))
    patch_pool, patch_collector = _no_daemon_patches("tg_agent.cli.commands.channel", collector, pool)

    with patch_pool, patch_collector:
        from tg_agent.cli.commands.channel import run

        with pytest.raises(typer.Exit) as excinfo:
            run(ns(config="config.yaml", channel_action="collect", identifier=str(pk), full=True, wait=False))
        assert excinfo.value.exit_code == 1

    assert requests == [0]
    err = capsys.readouterr().err
    assert "0 message(s) saved by this pass" in err
    assert "rerun the command (a --full run reads from the top)" in err
    assert "without --full" not in err


# === a blocked read names its guard, in the same process too (#2004) ===


def test_channel_collect_in_process_names_the_pause_that_blocked_the_read(channel_cli, capsys):
    """The form of the 30.11 reopen, without a daemon: the idle timeout cuts a
    read under a stored history pause. The stderr line and the task row name
    the pause, the account and when it opens — a bare "stream idle" is never
    the only symptom of a blocked account."""
    db = channel_cli
    pk = asyncio.run(db.add_channel(Channel(channel_id=5014, title="Paused")))
    collector, pool, requests = _stalling_collector(
        db, lambda min_id: _SilentAfterStream([]), account=_PAUSED_PHONE
    )
    pool._db = db  # the collector asks the pool's store what holds the read
    until = asyncio.run(_pause_history(db))
    patch_pool, patch_collector = _no_daemon_patches("tg_agent.cli.commands.channel", collector, pool)

    with patch_pool, patch_collector:
        from tg_agent.cli.commands.channel import run

        with pytest.raises(typer.Exit) as excinfo:
            run(ns(config="config.yaml", channel_action="collect", identifier=str(pk), full=False, wait=False))
        assert excinfo.value.exit_code == 1

    assert requests == [0]
    err = capsys.readouterr().err
    assert "was not read to the end" in err
    assert "the read was blocked: blocked by gate: flood wait on history, phone +70...0001" in err
    assert f"window opens ~{until.isoformat()}" in err
    assert _PAUSED_PHONE not in err
    _ensure_db_open(db)
    tasks = asyncio.run(db.get_collection_tasks(limit=1))
    assert tasks[0].status == CollectionTaskStatus.FAILED
    error = tasks[0].error or ""
    assert "the read was blocked: blocked by gate: flood wait on history, phone +70...0001" in error
    assert f"window opens ~{until.isoformat()}" in error


def test_collect_channel_id_in_process_names_the_pause_that_blocked_the_read(collect_cli, capsys):
    """`collect --channel-id` without a daemon says the same on stderr."""
    db = collect_cli
    asyncio.run(db.add_channel(Channel(channel_id=5015, title="Paused Too")))
    asyncio.run(db.update_channel_last_id(5015, 10))
    collector, pool, requests = _stalling_collector(
        db, lambda min_id: _SilentAfterStream([]), account=_PAUSED_PHONE
    )
    pool._db = db
    until = asyncio.run(_pause_history(db))
    patch_pool, patch_collector = _no_daemon_patches("tg_agent.cli.commands.collect", collector, pool)

    with patch_pool, patch_collector:
        from tg_agent.cli.commands.collect import collect_impl

        with pytest.raises(typer.Exit) as excinfo:
            asyncio.run(collect_impl("config.yaml", channel_id=5015, full=False))
        assert excinfo.value.exit_code == 1

    assert requests == [10]
    err = capsys.readouterr().err
    assert "was not read to the end" in err
    assert "the read was blocked: blocked by gate: flood wait on history, phone +70...0001" in err
    assert f"window opens ~{until.isoformat()}" in err


def test_channel_collect_in_process_deferral_names_the_pause(channel_cli, capsys):
    """Without a daemon the pick's refusal defers the task in this process: the
    task row and the line name the pause and the account, not only the window."""
    db = channel_cli
    pk = asyncio.run(db.add_channel(Channel(channel_id=5016, title="Paused Pick")))
    until = datetime.now(timezone.utc) + timedelta(minutes=10)
    collector, pool = _refusing_collector(db, _PAUSED_PHONE, until)
    patch_pool, patch_collector = _no_daemon_patches("tg_agent.cli.commands.channel", collector, pool)

    with patch_pool, patch_collector:
        from tg_agent.cli.commands.channel import run

        run(ns(config="config.yaml", channel_action="collect", identifier=str(pk), full=False, wait=False))

    out = capsys.readouterr().out
    assert "Collection deferred" in out
    assert _PAUSED in out
    _ensure_db_open(db)
    tasks = asyncio.run(db.get_collection_tasks(limit=1))
    assert tasks[0].status == CollectionTaskStatus.PENDING
    note = tasks[0].note or ""
    assert "все аккаунты в Flood Wait" in note
    assert _PAUSED in note
    assert f"window opens ~{until.isoformat()}" in note
    assert _PAUSED_PHONE not in note + out


def test_collect_channel_id_in_process_deferral_names_the_pause(collect_cli, capsys):
    """`collect --channel-id` without a daemon prints the same on stdout."""
    db = collect_cli
    asyncio.run(db.add_channel(Channel(channel_id=5017, title="Paused Pick Too")))
    until = datetime.now(timezone.utc) + timedelta(minutes=10)
    collector, pool = _refusing_collector(db, _PAUSED_PHONE, until)
    patch_pool, patch_collector = _no_daemon_patches("tg_agent.cli.commands.collect", collector, pool)

    with patch_pool, patch_collector:
        from tg_agent.cli.commands.collect import collect_impl

        asyncio.run(collect_impl("config.yaml", channel_id=5017, full=False))

    out = capsys.readouterr().out
    assert "All accounts are flood-waited" in out
    assert _PAUSED in out
    assert _PAUSED_PHONE not in out


# === stats over all channels: a refusal of the project's own budget (#2062) ===


class _RefusingStatsCollector:
    """The collector slice the stats handler reads.

    A real Collector answers through ``collect_channel_stats_unlocked``, so a
    refusal reaches the handler as itself. From the ``refuse_on``-th call on
    every call raises ``exc`` until :meth:`lift` — the window has opened.
    """

    def __init__(self, *, refuse_on: int, exc: BaseException) -> None:
        self.is_running = False
        self.delay_between_channels_sec = 0
        self.calls: list[int] = []
        self._refuse_on = refuse_on
        self._exc = exc
        self._lifted = False

    def lift(self) -> None:
        self._lifted = True

    async def collect_channel_stats_unlocked(self, channel: Channel) -> ChannelStats:
        self.calls.append(channel.channel_id)
        if not self._lifted and len(self.calls) >= self._refuse_on:
            raise self._exc
        return ChannelStats(channel_id=channel.channel_id, subscriber_count=1)


_STATS_IDS = [-100301, -100302, -100303, -100304, -100305]


async def _stats_task(db: Database) -> int:
    for channel_id in _STATS_IDS:
        await db.add_channel(Channel(channel_id=channel_id, title=f"stats {channel_id}"))
    return await db.create_stats_task(StatsAllTaskPayload(channel_ids=_STATS_IDS))


def _stats_handler(db: Database, collector: object) -> StatsTaskHandler:
    context = TaskHandlerContext(
        collector=cast("Collector", collector),
        channel_bundle=ChannelBundle.from_database(db),
        tasks=db.repos.tasks,
        stop_event=asyncio.Event(),
    )
    return StatsTaskHandler(context)


async def _run_stats(db: Database, handler: StatsTaskHandler, task_id: int) -> CollectionTask:
    """One dispatcher pass over the task; returns the row it leaves."""
    task = await db.get_collection_task(task_id)
    assert task is not None
    await handler.handle_stats_all(task)
    after = await db.get_collection_task(task_id)
    assert after is not None
    return after


def _stats_payload(task: CollectionTask) -> StatsAllTaskPayload:
    assert isinstance(task.payload, StatsAllTaskPayload)
    return task.payload


@pytest.mark.anyio
@pytest.mark.parametrize(
    "refusal",
    [
        UsernameResolveRateLimitedError("+7000", 570.0),  # the username budget
        TelegramRateLimitedError("+7000", "history", 17.0),  # the gate; a relayed refusal is its subclass
    ],
    ids=["resolve-username", "gate"],
)
async def test_stats_refusal_defers_the_channel_to_its_window(tmp_path, refusal):
    """A refusal of the project's own budget is "not until <time>", not a
    processed channel: it stays in the remaining list, nothing is counted as
    refreshed or failed, and the task wakes at the refusal's window."""
    db = Database(str(tmp_path / "stats.db"))
    await db.initialize()
    try:
        task_id = await _stats_task(db)
        collector = _RefusingStatsCollector(refuse_on=3, exc=refusal)
        before = datetime.now(timezone.utc)

        task = await _run_stats(db, _stats_handler(db, collector), task_id)

        assert task.status == CollectionTaskStatus.PENDING
        assert task.error is None
        assert task.run_after is not None
        window = timedelta(seconds=refusal.retry_after_sec + GATE_RATE_LIMIT_RETRY_BUFFER_SEC)
        assert before + window - timedelta(seconds=1) <= task.run_after <= datetime.now(timezone.utc) + window
        payload = _stats_payload(task)
        assert payload.channels_ok == 2
        assert payload.channels_err == 0
        assert payload.remaining_channel_ids == _STATS_IDS[2:]
        assert task.messages_collected == 2
        assert collector.calls == _STATS_IDS[:3]
    finally:
        await db.close()


@pytest.mark.anyio
async def test_stats_task_continues_without_repeating_what_it_refreshed(tmp_path):
    """After the window the same task continues: the two channels it refreshed
    are not asked again, the refused one and the rest are."""
    db = Database(str(tmp_path / "stats.db"))
    await db.initialize()
    try:
        task_id = await _stats_task(db)
        collector = _RefusingStatsCollector(refuse_on=3, exc=UsernameResolveRateLimitedError("+7000", 570.0))
        handler = _stats_handler(db, collector)
        await _run_stats(db, handler, task_id)

        collector.lift()
        task = await _run_stats(db, handler, task_id)

        assert task.status == CollectionTaskStatus.COMPLETED
        assert task.error is None
        payload = _stats_payload(task)
        assert payload.channels_ok == 5
        assert payload.channels_err == 0
        assert collector.calls == _STATS_IDS[:3] + _STATS_IDS[2:]
    finally:
        await db.close()


@pytest.mark.anyio
async def test_stats_failure_still_counts_as_a_processed_channel(tmp_path):
    """Only a refusal defers. A channel that really failed is still counted and
    left behind: the task completes, with that channel in ``channels_err``."""

    class _FailingOnce(_RefusingStatsCollector):
        async def collect_channel_stats_unlocked(self, channel: Channel) -> ChannelStats:
            self.calls.append(channel.channel_id)
            if len(self.calls) == 2:
                raise RuntimeError("stats boom")
            return ChannelStats(channel_id=channel.channel_id, subscriber_count=1)

    db = Database(str(tmp_path / "stats.db"))
    await db.initialize()
    try:
        task_id = await _stats_task(db)
        collector = _FailingOnce(refuse_on=2, exc=RuntimeError("stats boom"))

        task = await _run_stats(db, _stats_handler(db, collector), task_id)

        assert task.status == CollectionTaskStatus.COMPLETED
        payload = _stats_payload(task)
        assert payload.channels_ok == 4
        assert payload.channels_err == 1
        assert not payload.remaining_channel_ids
        assert task.run_after is None
        assert collector.calls == _STATS_IDS
    finally:
        await db.close()


@pytest.mark.anyio
async def test_stats_refusal_on_the_numeric_route_defers_too(tmp_path):
    """A channel without a username is resolved by id; a refusal there is the
    same "not until" (#2062). Through the real collector, not a stand-in: the
    resolver must hand the refusal to the handler instead of reading it as a
    failed lookup."""
    db = Database(str(tmp_path / "stats.db"))
    await db.initialize()
    try:
        ids = [-100306, -100307]
        for channel_id in ids:
            await db.add_channel(Channel(channel_id=channel_id, title=f"numeric {channel_id}"))
        task_id = await db.create_stats_task(StatsAllTaskPayload(channel_ids=ids))

        client = AsyncMock()
        pool = make_mock_pool(get_available_client=AsyncMock(return_value=(client, _ACCOUNT)))
        pool.clients = {_ACCOUNT: client}
        pool.get_stats_availability = AsyncMock(return_value=make_stats_availability("available"))
        pool.resolve_entity_with_warm = AsyncMock(
            side_effect=TelegramRateLimitedError(_ACCOUNT, "resolve", 17.0)
        )
        collector = Collector(pool, db, SchedulerConfig(delay_between_requests_sec=0))
        before = datetime.now(timezone.utc)

        task = await _run_stats(db, _stats_handler(db, collector), task_id)

        assert pool.resolve_entity_with_warm.await_count == 1  # the refusal stopped the run
        assert pool.release_client.await_count == 1
        assert task.status == CollectionTaskStatus.PENDING
        assert task.run_after is not None
        window = timedelta(seconds=17 + GATE_RATE_LIMIT_RETRY_BUFFER_SEC)
        assert before + window - timedelta(seconds=1) <= task.run_after
        payload = _stats_payload(task)
        assert payload.channels_ok == 0
        assert payload.channels_err == 0
        assert payload.remaining_channel_ids == ids
    finally:
        await db.close()
