"""Tests for the periodic DB-pull loop in CollectionQueue.

Regression for: clicking "Собрать все каналы" on /scheduler/ wrote PENDING rows
into `collection_tasks` from the web side, but the worker's CollectionQueue
only ran `requeue_startup_tasks` once at boot — so freshly enqueued tasks were
ignored until the next worker restart.
"""
from __future__ import annotations

import asyncio
import json
import logging
from datetime import datetime, timedelta, timezone
from typing import TYPE_CHECKING, cast
from unittest.mock import AsyncMock

import pytest
from telethon.errors import (
    ChannelInvalidError,
    ChannelPrivateError,
    TypeNotFoundError,
    UsernameNotOccupiedError,
)
from telethon_floodgate import TelegramRateLimitedError, TelegramRpcDeferredError

from tests.helpers import wait_until
from tg_agent.collection_queue import GATE_RATE_LIMIT_RETRY_BUFFER_SEC, CollectionQueue
from tg_agent.database import Database
from tg_agent.models import Channel, CollectionTaskStatus, StatsAllTaskPayload
from tg_agent.services.channel_service import ChannelService
from tg_agent.telegram import relay
from tg_agent.telegram.collector import (
    CollectionStreamIdleError,
    UsernameResolveFloodWaitDeferredError,
    UsernameResolveRateLimitedError,
)

if TYPE_CHECKING:
    from tg_agent.database.bundles import ChannelBundle
    from tg_agent.models import CollectionTask
    from tg_agent.telegram.client_pool import ClientPool
    from tg_agent.telegram.collector import Collector


def _make_queue(collector: object, db: Database) -> CollectionQueue:
    """Build a queue around a duck-typed fake collector (the fakes only implement what the queue calls)."""
    return CollectionQueue(cast("Collector", collector), db)


class _Around:
    """The queue's channel bundle with its pending-list read wrapped; the rest delegates.

    #2449: the bundle is a frozen dataclass, so a scenario that has to land between two
    of the pull's reads is injected through a proxy around it.
    """

    def __init__(self, inner: "ChannelBundle", pending) -> None:
        self._inner, self._pending = inner, pending

    def __getattr__(self, name: str):
        return getattr(self._inner, name)

    def get_pending_channel_tasks(self):
        return self._pending()


async def _get_channel(db: Database, pk: int) -> Channel:
    channel = await db.repos.channels.get_channel_by_pk(pk)
    assert channel is not None
    return channel


async def _get_task(db: Database, task_id: int | None) -> CollectionTask:
    assert task_id is not None
    task = await db.get_collection_task(task_id)
    assert task is not None
    return task


class _FakeCollector:
    _pool: object  # assigned by individual tests

    def __init__(self):
        self.calls: list[int] = []
        self.full_calls: list[bool] = []
        self.is_cancelled = False

    async def collect_single_channel(
        self, channel, *, full=False, progress_callback=None, force=False, cancel_event=None
    ):
        self.calls.append(channel.channel_id)
        self.full_calls.append(full)
        return 0

    async def cancel(self):
        return None


class _NoClientsCollector(_FakeCollector):
    async def get_collection_availability(self):
        return type(
            "Availability",
            (),
            {
                "state": "no_connected_active",
                "retry_after_sec": None,
                "next_available_at_utc": None,
            },
        )()


class _UsernameResolveFloodCollector(_FakeCollector):
    def __init__(self, next_available_at: datetime):
        super().__init__()
        self.next_available_at = next_available_at

    async def collect_single_channel(
        self, channel, *, full=False, progress_callback=None, force=False, cancel_event=None
    ):
        self.calls.append(channel.channel_id)
        raise UsernameResolveFloodWaitDeferredError(
            wait_seconds=120,
            next_available_at=self.next_available_at,
        )


class _UsernameResolveRateLimitedCollector(_FakeCollector):
    async def collect_single_channel(
        self, channel, *, full=False, progress_callback=None, force=False, cancel_event=None
    ):
        self.calls.append(channel.channel_id)
        self.full_calls.append(full)
        raise UsernameResolveRateLimitedError("+7001", 28.2)


class _GateRateLimitedCollector(_FakeCollector):
    async def collect_single_channel(
        self, channel, *, full=False, progress_callback=None, force=False, cancel_event=None
    ):
        self.calls.append(channel.channel_id)
        self.full_calls.append(full)
        raise TelegramRateLimitedError("+7001", "history", 17.0)


class _RelayedUsernameBudgetCollector(_FakeCollector):
    """The owner's RPC boundary refused ResolveUsername on the username budget, over the relay."""

    async def collect_single_channel(
        self, channel, *, full=False, progress_callback=None, force=False, cancel_event=None
    ):
        self.calls.append(channel.channel_id)
        self.full_calls.append(full)
        refusal = TelegramRpcDeferredError(
            "+7001", "rpc_resolve", 17.0, "ResolveUsernameRequest",
            category="resolve", budget="resolve_username",
        )
        raise relay.rebuild_error(json.loads(json.dumps(relay.error_payload(refusal))))


class _BlockedIdleCollector(_FakeCollector):
    """The stream idled out while the account's reads were blocked (#2004).

    The collector reports the cut pass with the block reason and the moment
    the guard's window opens (#2015)."""

    BLOCK_NOTE = (
        "blocked by gate: breaker open: rpc:GetHistoryRequest, "
        "phone +7...0001, window opens ~2026-11-30T12:00:00+00:00"
    )

    def __init__(self, window: datetime):
        super().__init__()
        self.window = window

    async def collect_single_channel(
        self, channel, *, full=False, progress_callback=None, force=False, cancel_event=None
    ):
        self.calls.append(channel.channel_id)
        raise CollectionStreamIdleError(
            collected=0, timeout_sec=120.0, blocked=self.BLOCK_NOTE, retry_at=self.window
        )


class _BlockingCollector:
    def __init__(self):
        self.calls: list[int] = []
        self.started = asyncio.Event()
        self.finish = asyncio.Event()
        self.is_cancelled = False

    async def collect_single_channel(
        self, channel, *, full=False, progress_callback=None, force=False, cancel_event=None
    ):
        self.calls.append(channel.channel_id)
        self.started.set()
        await self.finish.wait()
        return 7

    async def cancel(self):
        self.is_cancelled = True
        self.finish.set()


class _DbCancelAwareCollector(_FakeCollector):
    """Collect blocks until its per-task cancel_event fires — a long backfill
    that can only be stopped through the event."""

    def __init__(self):
        super().__init__()
        self.cancel_seen = asyncio.Event()

    async def collect_single_channel(
        self, channel, *, full=False, progress_callback=None, force=False, cancel_event=None
    ):
        self.calls.append(channel.channel_id)
        assert cancel_event is not None
        await cancel_event.wait()
        self.cancel_seen.set()
        return 0


class _ResolveBackoffPool:
    def __init__(self, remaining_sec: int):
        self.remaining_sec = remaining_sec

    def get_resolve_username_backoff_remaining_sec(self) -> int:
        return self.remaining_sec


class _ReconnectPool:
    """Pool stub whose reconnect_phone always succeeds, so the queue treats a
    ConnectionError as recoverable and takes the reconnect-requeue path."""

    def __init__(self):
        self.clients = {"+1": object()}

    async def reconnect_phone(self, phone: str) -> bool:
        return True

    def get_resolve_username_backoff_remaining_sec(self) -> int:
        return 0


class _ConnectionErrorCollector(_FakeCollector):
    """Collector that raises ConnectionError on collect, driving the
    reconnect-and-requeue recovery path (#1248)."""

    def __init__(self):
        super().__init__()
        self._pool = _ReconnectPool()

    async def collect_single_channel(
        self, channel, *, full=False, progress_callback=None, force=False, cancel_event=None
    ):
        self.calls.append(channel.channel_id)
        raise ConnectionError("connection reset")


class _RaisingCollector(_FakeCollector):
    """Collect raises ``exc`` forever, or for the first ``fail_times`` calls only.

    Stands in for the Telegram-side flakiness (unknown TL constructors served
    non-deterministically) that motivated the end-of-run retry pass.
    """

    def __init__(self, exc: BaseException, *, fail_times: int | None = None):
        super().__init__()
        self._exc = exc
        self._fail_times = fail_times

    async def collect_single_channel(
        self, channel, *, full=False, progress_callback=None, force=False, cancel_event=None
    ):
        self.calls.append(channel.channel_id)
        self.full_calls.append(full)
        if self._fail_times is None or len(self.calls) <= self._fail_times:
            raise self._exc
        return 0


async def _seed_channel(db: Database, channel_id: int = -1001) -> None:
    await db.add_channel(Channel(channel_id=channel_id, title="t", is_active=True))


async def _create_pending_task(db: Database, channel_id: int = -1001) -> int:
    """Insert a PENDING channel_collect task the same way CollectionService does in web mode."""
    task_id = await db.repos.tasks.create_collection_task_if_not_active(
        channel_id, "t", channel_username=None, payload=None
    )
    assert task_id is not None
    return task_id


@pytest.mark.anyio
async def test_db_pull_picks_up_pending_task_added_after_startup(tmp_path):
    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    queue: CollectionQueue | None = None
    try:
        await _seed_channel(db)

        collector = _FakeCollector()
        queue = _make_queue(collector, db)
        # Startup ingest sees nothing yet.
        assert await queue.requeue_startup_tasks() == 0

        # Web side writes a PENDING row directly (no in-memory queue).
        task_id = await _create_pending_task(db)
        assert task_id is not None

        # Without the pull loop the worker would never see it.
        queue.start_db_pull(interval=0.05)
        try:
            deadline = asyncio.get_event_loop().time() + 2.0
            while asyncio.get_event_loop().time() < deadline:
                if collector.calls:
                    break
                await asyncio.sleep(0.05)
            assert collector.calls == [-1001]
        finally:
            await queue.stop_db_pull()
            await queue.shutdown()
    finally:
        await db.close()


@pytest.mark.anyio
async def test_db_pull_does_not_ingest_when_no_clients(tmp_path, caplog):
    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    queue: CollectionQueue | None = None
    try:
        await _seed_channel(db)

        collector = _NoClientsCollector()
        queue = _make_queue(collector, db)
        task_id = await _create_pending_task(db)

        caplog.set_level(logging.WARNING, logger="tg_agent.collection_queue")
        assert await queue._ingest_pending_tasks() == 0

        task = await _get_task(db, task_id)
        assert task.status == "pending"
        assert collector.calls == []
        assert queue._known_task_ids == set()
        assert "Pending-task ingest throttled" in caplog.text
    finally:
        if queue is not None:
            await queue.shutdown()
        await db.close()


@pytest.mark.anyio
async def test_pending_task_without_payload_defaults_to_incremental(tmp_path):
    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    queue: CollectionQueue | None = None
    try:
        await _seed_channel(db)
        collector = _FakeCollector()
        queue = _make_queue(collector, db)
        await _create_pending_task(db)

        assert await queue._ingest_pending_tasks() == 1
        await queue._run_worker()

        assert collector.calls == [-1001]
        assert collector.full_calls == [False]
    finally:
        if queue is not None:
            await queue.shutdown()
        await db.close()


@pytest.mark.anyio
async def test_username_task_is_taken_in_during_a_resolve_backoff(tmp_path, monkeypatch):
    """#1877: a resolve backoff no longer holds username tasks at the door. Most of them
    collect from cached access hashes; one that needs a live lookup is deferred by the
    collector's own refusal, not by a blanket gate that never tried the cache."""
    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    queue: CollectionQueue | None = None
    try:
        await db.add_channel(
            Channel(channel_id=-1001, title="t", username="named_channel", is_active=True)
        )
        task_id = await db.repos.tasks.create_collection_task_if_not_active(
            -1001, "t", channel_username="named_channel", payload=None
        )
        collector = _FakeCollector()
        collector._pool = _ResolveBackoffPool(remaining_sec=60)
        queue = _make_queue(collector, db)
        queue._ensure_worker = lambda: None
        scheduled: list[dict] = []
        monkeypatch.setattr(queue, "_schedule_requeue_after_delay", lambda **kwargs: scheduled.append(kwargs))

        assert await queue._ingest_pending_tasks() == 1

        assert scheduled == []
        assert queue._queue.get_nowait()[0] == task_id
    finally:
        if queue is not None:
            await queue.shutdown()
        await db.close()


@pytest.mark.anyio
async def test_delayed_requeue_preserves_payload_flags(tmp_path, monkeypatch):
    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    queue: CollectionQueue | None = None
    try:
        await db.add_channel(
            Channel(channel_id=-1001, title="t", username="named_channel", is_active=True)
        )
        task_id = await db.repos.tasks.create_collection_task_if_not_active(
            -1001,
            "t",
            channel_username="named_channel",
            payload={"force": True, "full": True},
        )
        assert task_id is not None
        run_after = datetime.now(timezone.utc) + timedelta(minutes=5)
        await db.repos.tasks.reschedule_collection_task(task_id, run_after=run_after)
        collector = _FakeCollector()
        queue = _make_queue(collector, db)
        queue._ensure_worker = lambda: None

        scheduled: list[dict] = []

        def capture_requeue(**kwargs):
            scheduled.append(kwargs)

        monkeypatch.setattr(queue, "_schedule_requeue_after_delay", capture_requeue)

        assert await queue._ingest_pending_tasks() == 1

        assert queue._queue.empty()
        assert scheduled
        assert scheduled[0]["task_id"] == task_id
        assert scheduled[0]["force"] is True
        assert scheduled[0]["full"] is True
        assert scheduled[0]["run_after"] > datetime.now(timezone.utc)
    finally:
        if queue is not None:
            await queue.shutdown()
        await db.close()


@pytest.mark.anyio
async def test_username_resolve_flood_defer_keeps_task_pending(tmp_path):
    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    queue: CollectionQueue | None = None
    try:
        await _seed_channel(db)
        next_available_at = datetime.now(timezone.utc) + timedelta(minutes=2)

        collector = _UsernameResolveFloodCollector(next_available_at)
        queue = _make_queue(collector, db)
        channel = (await db.get_channels(active_only=True))[0]
        task_id = await queue.enqueue(channel)

        deadline = asyncio.get_event_loop().time() + 2.0
        while asyncio.get_event_loop().time() < deadline:
            task = await _get_task(db, task_id)
            if task.status == "pending" and task.run_after is not None:
                break
            await asyncio.sleep(0.05)

        task = await _get_task(db, task_id)
        assert task.status == "pending"
        assert task.error is None
        assert task.run_after is not None
        assert task.run_after > next_available_at
        assert "Flood Wait на resolve_username" in (task.note or "")
    finally:
        if queue is not None:
            await queue.shutdown()
        await db.close()


@pytest.mark.anyio
async def test_username_resolve_rate_limit_keeps_task_pending(tmp_path):
    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    queue: CollectionQueue | None = None
    try:
        await _seed_channel(db)

        collector = _UsernameResolveRateLimitedCollector()
        queue = _make_queue(collector, db)
        channel = (await db.get_channels(active_only=True))[0]
        before = datetime.now(timezone.utc)
        task_id = await queue.enqueue(channel)

        deadline = asyncio.get_event_loop().time() + 2.0
        while asyncio.get_event_loop().time() < deadline:
            task = await _get_task(db, task_id)
            if task.status == "pending" and task.run_after is not None:
                break
            await asyncio.sleep(0.05)

        task = await _get_task(db, task_id)
        assert task.status == "pending"
        assert task.error is None
        assert task.run_after is not None
        assert task.run_after >= before + timedelta(seconds=33)
        assert "resolve_username rate-limited" in (task.note or "")

        queue.start_db_pull(interval=0.02)
        try:
            await asyncio.sleep(0.12)
        finally:
            await queue.stop_db_pull()

        assert task_id in queue._known_task_ids
        assert len(queue._delayed_requeues) == 1
    finally:
        if queue is not None:
            await queue.shutdown()
        await db.close()


@pytest.mark.anyio
async def test_blocked_idle_is_deferred_to_the_block_window(tmp_path):
    """#2004 on the task surface: a stream that idled while blocked is deferred
    until the guard's window opens, and the note names the guard — "stream
    idle, 0 messages" is never the only symptom, and the pass is not a
    completed one (#2015)."""
    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    queue: CollectionQueue | None = None
    try:
        await _seed_channel(db)

        window = datetime.now(timezone.utc) + timedelta(minutes=5)
        collector = _BlockedIdleCollector(window)
        queue = _make_queue(collector, db)
        channel = (await db.get_channels(active_only=True))[0]
        task_id = await queue.enqueue(channel)
        assert task_id is not None

        deadline = asyncio.get_event_loop().time() + 2.0
        while asyncio.get_event_loop().time() < deadline:
            task = await _get_task(db, task_id)
            if task.status == "pending" and task.run_after is not None:
                break
            await asyncio.sleep(0.05)

        task = await _get_task(db, task_id)
        assert collector.calls == [-1001]
        assert task.status == "pending"
        assert task.error is None
        # The guard's window, plus the gate's slack: not the plain retry delay.
        assert task.run_after is not None
        assert task.run_after >= window + timedelta(seconds=GATE_RATE_LIMIT_RETRY_BUFFER_SEC)
        assert task.run_after < window + timedelta(seconds=60)
        note = task.note or ""
        assert "таймаут" in note
        assert "заблокировано" in note.lower()
        assert "rpc:GetHistoryRequest" in note
        assert "window opens ~" in note
    finally:
        if queue is not None:
            await queue.shutdown()
        await db.close()


@pytest.mark.anyio
async def test_gate_rate_limit_keeps_task_pending(tmp_path):
    """A calibrated-gate deferral reschedules instead of failing (#1418).

    Once the history category binds on peak collector minutes,
    TelegramRateLimitedError reaches the queue's main path and must take the
    same reschedule route as the neighbouring resolve-rate-limited branch —
    not FAILED + logger.exception noise on every peak.
    """
    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    queue: CollectionQueue | None = None
    try:
        await _seed_channel(db)

        collector = _GateRateLimitedCollector()
        queue = _make_queue(collector, db)
        channel = (await db.get_channels(active_only=True))[0]
        before = datetime.now(timezone.utc)
        task_id = await queue.enqueue(channel)

        deadline = asyncio.get_event_loop().time() + 2.0
        while asyncio.get_event_loop().time() < deadline:
            task = await _get_task(db, task_id)
            if task.status == "pending" and task.run_after is not None:
                break
            await asyncio.sleep(0.05)

        task = await _get_task(db, task_id)
        assert task.status == "pending"
        assert task.error is None
        assert task.run_after is not None
        # retry_after (17s) + the 5s reschedule buffer.
        assert task.run_after >= before + timedelta(seconds=22)
        assert "gate history rate-limited" in (task.note or "")

        queue.start_db_pull(interval=0.02)
        try:
            await asyncio.sleep(0.12)
        finally:
            await queue.stop_db_pull()

        assert task_id in queue._known_task_ids
        assert len(queue._delayed_requeues) == 1
    finally:
        if queue is not None:
            await queue.shutdown()
        await db.close()


@pytest.mark.anyio
async def test_relayed_username_budget_refusal_names_the_username_limit(tmp_path, caplog):
    """A username-budget refusal reads as one in the note and the log, not as the gate.

    The owner's RPC boundary refuses ResolveUsername with budget
    ``resolve_username``; the relay dropped that name and the queue wrote
    ``gate resolve rate-limited`` — a limiter that never refuses resolves.
    """
    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    queue: CollectionQueue | None = None
    try:
        await _seed_channel(db)
        # The deferral line is INFO now (#1879): designed quiet waiting.
        caplog.set_level(logging.INFO, logger="tg_agent.collection_queue")
        queue = _make_queue(_RelayedUsernameBudgetCollector(), db)
        channel = (await db.get_channels(active_only=True))[0]
        task_id = await queue.enqueue(channel)

        deadline = asyncio.get_event_loop().time() + 2.0
        while asyncio.get_event_loop().time() < deadline:
            task = await _get_task(db, task_id)
            if task.status == "pending" and task.run_after is not None:
                break
            await asyncio.sleep(0.05)

        task = await _get_task(db, task_id)
        assert task.status == "pending"
        assert "resolve_username rate-limited" in (task.note or "")
        assert "gate" not in (task.note or "")
        assert "resolve_username rate-limited on" in caplog.text
        assert "gate resolve" not in caplog.text
    finally:
        if queue is not None:
            await queue.shutdown()
        await db.close()


@pytest.mark.anyio
async def test_resolve_deferrals_are_spread_one_budget_step_apart(tmp_path):
    """#1877: refused lookups all woke at the same moment and were refused together.
    Each deferral now takes the next slot — a minute of one account's budget over
    the accounts — so the first-deferred task, the oldest in queue order, goes first."""
    class TwoAccounts(_UsernameResolveRateLimitedCollector):
        def collection_worker_count(self) -> int:
            return 2  # a slot every 30 s

    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    queue: CollectionQueue | None = None
    try:
        queue = _make_queue(TwoAccounts(), db)
        earliest = datetime.now(timezone.utc) + timedelta(seconds=40)

        slots = [await queue._resolve_retry_at(earliest) for _ in range(3)]

        for index, slot in enumerate(slots):
            assert earliest + timedelta(seconds=30 * index) <= slot < earliest + timedelta(seconds=30 * (index + 1))
        # A later refusal that frees up sooner still queues behind the slots taken.
        assert await queue._resolve_retry_at(earliest - timedelta(seconds=30)) >= earliest + timedelta(seconds=90)
    finally:
        if queue is not None:
            await queue.shutdown()
        await db.close()


@pytest.mark.anyio
async def test_resolve_deferrals_follow_the_accounts_that_can_look_up(tmp_path):
    """#1879: slots spend one sustained-budget minute per lookup-capable account,
    not per worker. One capable account among four workers gets a slot a minute —
    spreading by workers would send four lookups a minute and re-flood it."""
    class OneCapableOfFour(_UsernameResolveRateLimitedCollector):
        def collection_worker_count(self) -> int:
            return 4

        def lookup_capable_phone_count(self) -> int:
            return 1

    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    queue: CollectionQueue | None = None
    try:
        queue = _make_queue(OneCapableOfFour(), db)
        earliest = datetime.now(timezone.utc) + timedelta(seconds=40)

        slots = [await queue._resolve_retry_at(earliest) for _ in range(3)]

        for index, slot in enumerate(slots):
            assert earliest + timedelta(seconds=60 * index) <= slot < earliest + timedelta(seconds=60 * (index + 1))
    finally:
        if queue is not None:
            await queue.shutdown()
        await db.close()


@pytest.mark.anyio
async def test_a_deferred_task_writes_no_progress_line(tmp_path, monkeypatch):
    """#1877: a deferred task is still pending, so the count did not move; the
    progress line after every deferral only repeated the same number."""
    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    queue: CollectionQueue | None = None
    try:
        await _seed_channel(db)
        queue = _make_queue(_UsernameResolveRateLimitedCollector(), db)
        progress = AsyncMock()
        monkeypatch.setattr(queue, "_log_progress", progress)
        channel = (await db.get_channels(active_only=True))[0]
        await queue.enqueue(channel)

        await asyncio.wait_for(queue._queue.join(), timeout=2.0)

        progress.assert_not_awaited()
    finally:
        if queue is not None:
            await queue.shutdown()
        await db.close()


@pytest.mark.anyio
async def test_db_pull_does_not_double_ingest(tmp_path):
    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    queue: CollectionQueue | None = None
    try:
        await _seed_channel(db)
        collector = _FakeCollector()
        queue = _make_queue(collector, db)

        # Pre-enqueue via the regular API — the task is in `_known_task_ids`
        # and in the in-memory queue.
        ch = (await db.get_channels(active_only=True))[0]
        task_id = await queue.enqueue(ch)
        assert task_id is not None

        # Tight pull interval so we'd see double-ingest immediately.
        queue.start_db_pull(interval=0.02)
        try:
            await asyncio.sleep(0.3)
        finally:
            await queue.stop_db_pull()
            await queue.shutdown()

        # Exactly one collection call, not multiple.
        assert collector.calls.count(-1001) == 1
    finally:
        await db.close()


@pytest.mark.anyio
async def test_db_pull_skips_row_completed_inside_ingest_window(tmp_path):
    """Row gone terminal between the tick's PENDING read and the put stays uncollected.

    The pull tick reads PENDING rows, then ``await``s on ``get_by_channel_id``
    before the enqueue decision. A worker can finish the task inside that
    window (status COMPLETED, id dropped from ``_known_task_ids`` — CI PR
    #1885: ``assert 2 == 1`` in ``test_db_pull_does_not_double_ingest``).
    Without the decision-time re-check the stale row is enqueued and the
    already-finished channel is collected a second time. The stub bundle
    serves exactly that stale pre-completion snapshot — deterministically.
    """
    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    queue: CollectionQueue | None = None
    try:
        await _seed_channel(db)
        collector = _FakeCollector()
        queue = _make_queue(collector, db)
        task_id = await _create_pending_task(db)
        assert task_id is not None

        # Snapshot the row while it is still PENDING, then finish it in the DB.
        stale = await queue._channels.get_collection_task(task_id)
        assert stale is not None and stale.status == CollectionTaskStatus.PENDING
        await queue._channels.update_collection_task(task_id, CollectionTaskStatus.COMPLETED)

        class _StalePendingBundle:
            """Delegates everywhere, but serves the stale PENDING row once."""

            def __init__(self, inner):
                self._inner = inner
                self._served = False

            def __getattr__(self, name):
                return getattr(self._inner, name)

            async def get_pending_channel_tasks(self):
                if not self._served:
                    self._served = True
                    return [stale]
                return await self._inner.get_pending_channel_tasks()

        queue._channels = cast("ChannelBundle", _StalePendingBundle(queue._channels))

        queue.start_db_pull(interval=0.02)
        try:
            await asyncio.sleep(0.3)
        finally:
            await queue.stop_db_pull()
            await queue.shutdown()

        # The task was already completed before the tick could decide —
        # nothing may collect it.
        assert collector.calls == []
    finally:
        await db.close()


@pytest.mark.anyio
async def test_db_pull_swallows_errors(tmp_path, monkeypatch):
    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    queue: CollectionQueue | None = None
    try:
        await _seed_channel(db)
        collector = _FakeCollector()
        queue = _make_queue(collector, db)

        calls = {"n": 0}
        original = queue._ingest_pending_tasks

        async def flaky():
            calls["n"] += 1
            if calls["n"] == 1:
                raise RuntimeError("transient")
            return await original()

        monkeypatch.setattr(queue, "_ingest_pending_tasks", flaky)

        queue.start_db_pull(interval=0.02)
        try:
            await _create_pending_task(db)
            deadline = asyncio.get_event_loop().time() + 2.0
            while asyncio.get_event_loop().time() < deadline:
                if collector.calls:
                    break
                await asyncio.sleep(0.05)
            # First tick raised, but the loop survived; subsequent ticks
            # ingested the pending task.
            assert calls["n"] >= 2
            assert collector.calls == [-1001]
        finally:
            await queue.stop_db_pull()
            await queue.shutdown()
    finally:
        await db.close()


@pytest.mark.anyio
async def test_stop_db_pull_is_idempotent(tmp_path):
    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    queue: CollectionQueue | None = None
    try:
        collector = _FakeCollector()
        queue = _make_queue(collector, db)

        # Stop without start — no-op.
        await queue.stop_db_pull()

        queue.start_db_pull(interval=0.05)
        await queue.stop_db_pull()
        # Second stop also no-op.
        await queue.stop_db_pull()

        # Re-start works after stop.
        queue.start_db_pull(interval=0.05)
        await queue.stop_db_pull()
    finally:
        await db.close()


@pytest.mark.anyio
async def test_delayed_requeue_queue_full_releases_known_task_id(tmp_path, monkeypatch):
    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    queue: CollectionQueue | None = None
    try:
        await _seed_channel(db)
        collector = _FakeCollector()
        queue = _make_queue(collector, db)
        task_id = await _create_pending_task(db)
        channel = (await db.get_channels(active_only=True))[0]

        queue._queue = asyncio.Queue(maxsize=1)
        queue._queue.put_nowait((999999, channel, False, True, 0))
        monkeypatch.setattr(queue, "_ensure_worker", lambda: None)
        queue._schedule_requeue_after_delay(
            task_id=task_id,
            channel=channel,
            force=False,
            full=True,
            generation=0,
            run_after=datetime.fromtimestamp(0, tz=timezone.utc),
        )
        # The requeue task runs immediately (run_after in the past), finds the
        # queue full, and drops the task id so it can be re-ingested later.
        await wait_until(lambda: task_id not in queue._known_task_ids)

        assert task_id not in queue._known_task_ids
        queue._queue.get_nowait()
        queue._queue.task_done()
        assert await queue._ingest_pending_tasks() == 1
    finally:
        if queue is not None:
            await queue.shutdown()
        await db.close()


@pytest.mark.anyio
async def test_clear_pending_tasks_clears_known_task_ids(tmp_path):
    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    queue: CollectionQueue | None = None
    try:
        await _seed_channel(db)
        collector = _FakeCollector()
        queue = _make_queue(collector, db)
        channel = (await db.get_channels(active_only=True))[0]
        task_id = await queue.enqueue(channel)
        assert task_id in queue._known_task_ids

        deleted = await queue.clear_pending_tasks()

        assert deleted == 1
        assert queue._known_task_ids == set()
    finally:
        if queue is not None:
            await queue.shutdown()
        await db.close()


@pytest.mark.anyio
async def test_clear_pending_with_ids_spares_a_task_enqueued_after_the_command(tmp_path):
    """#2349: a clear-pending the worker gets to late touches the rows the command saw.

    The worker was down for ``collect`` → ``scheduler clear-pending`` → ``collect``
    again. SQLite hands a deleted row's id to the next insert, so one of the new
    tasks carries an id the command names. The scoped clear deletes no row, drops
    from memory what carries its ids, and leaves the rest of the queue alone.
    """
    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    queue: CollectionQueue | None = None
    try:
        for channel_id in (-1001, -1002, -1003, -1004):
            await _seed_channel(db, channel_id)
        first_ids = [await _create_pending_task(db, -1001), await _create_pending_task(db, -1002)]
        # scheduler clear-pending while the worker is down: one DELETE … RETURNING
        # names exactly the rows it deleted (#2349).
        assert await db.repos.tasks.delete_pending_channel_tasks() == sorted(first_ids)

        # The worker starts on the rows written after the command. Pulled one at a
        # time, so the test can tell the delayed-requeue timers apart.
        later = datetime.now(timezone.utc) + timedelta(hours=1)
        stats_id = await db.create_stats_task(StatsAllTaskPayload(channel_ids=[-1001]))
        queue = _make_queue(_FakeCollector(), db)
        queue._ensure_worker = lambda: None
        reused_deferred_id = await db.repos.tasks.create_collection_task(-1003, "t", run_after=later)
        assert await queue.requeue_startup_tasks() == 1
        reused_timer = next(iter(queue._delayed_requeues))
        fresh_queued_id = await _create_pending_task(db, -1004)
        fresh_deferred_id = await db.repos.tasks.create_collection_task(-1001, "t", run_after=later)
        assert await queue._ingest_pending_tasks() == 2
        fresh_timer = next(task for task in queue._delayed_requeues if task is not reused_timer)
        # The premise of the fix: the ids the command names are rows' ids again.
        assert (stats_id, reused_deferred_id) == (first_ids[0], first_ids[1])
        assert fresh_queued_id not in first_ids and fresh_deferred_id not in first_ids
        assert queue._known_task_ids == {reused_deferred_id, fresh_queued_id, fresh_deferred_id}

        deleted = await queue.clear_pending_tasks(task_ids=first_ids)

        assert deleted == 0
        for task_id in (stats_id, reused_deferred_id, fresh_queued_id, fresh_deferred_id):
            row = await db.repos.tasks.get_collection_task(task_id)
            assert row is not None and row.status == CollectionTaskStatus.PENDING, task_id
        # Memory: an id the command names goes even where its row is a new task's;
        # a task outside the scope keeps its queued item and its timer.
        assert queue._queue.qsize() == 1
        item = queue._queue.get_nowait()
        queue._queue.task_done()
        queue._queue.put_nowait(item)
        assert item[0] == fresh_queued_id
        assert queue._known_task_ids == {fresh_queued_id, fresh_deferred_id}
        await wait_until(lambda: reused_timer.done())
        assert reused_timer.cancelled()
        assert not fresh_timer.done()
        # A dropped id whose row is still PENDING is the DB pull's again.
        assert await queue._ingest_pending_tasks() == 1
        assert queue._known_task_ids == {reused_deferred_id, fresh_queued_id, fresh_deferred_id}
    finally:
        if queue is not None:
            await queue.shutdown()
        await db.close()


@pytest.mark.anyio
async def test_clear_pending_tasks_clears_the_reconnect_marker(tmp_path):
    """#2349 review: a reconnect requeue put the task id into ``_retried_tasks``
    and its row back to PENDING. The scoped drain deletes those rows and SQLite
    hands the id to a new task — the replacement must not fail its first
    connection error as already retried, so the drain clears the marker too."""
    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    queue: CollectionQueue | None = None
    try:
        await _seed_channel(db)
        queue = _make_queue(_FakeCollector(), db)
        channel = (await db.get_channels(active_only=True))[0]
        task_id = await queue.enqueue(channel)
        queue._retried_tasks.add(task_id)

        await queue.clear_pending_tasks()

        assert task_id not in queue._retried_tasks
    finally:
        if queue is not None:
            await queue.shutdown()
        await db.close()


@pytest.mark.anyio
async def test_a_drained_row_reused_by_another_task_never_runs_the_queued_item(tmp_path):
    """#2349 review: the queued item holds channel A; clear-pending deleted A's
    row and the next task took the same rowid. The identity guard skips the
    item: the foreign row is not addressed, no channel is collected."""
    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    queue: CollectionQueue | None = None
    try:
        await _seed_channel(db, -1001)
        await _seed_channel(db, -1002)
        channels = await db.get_channels(active_only=True)
        channel_a, channel_b = channels[0], channels[1]
        collector = _FakeCollector()
        queue = _make_queue(collector, db)  # no worker: the item is dequeued by hand
        task_id = await db.repos.tasks.create_collection_task_if_not_active(
            channel_a.channel_id, "t", channel_username=None, payload=None
        )
        assert task_id is not None
        queued = await db.get_collection_task(task_id)
        assert queued is not None
        queue._queue.put_nowait((task_id, channel_a, False, False, queued.generation))

        await db.repos.tasks.delete_pending_channel_tasks()
        reused_id = await db.repos.tasks.create_collection_task_if_not_active(
            channel_b.channel_id, "t2", channel_username=None, payload=None
        )
        assert reused_id == task_id  # SQLite handed the drained rowid to the new task

        queue._queue.get_nowait()  # the worker's dequeue of the dead item
        validated = await queue._validate_task_pre_dispatch(task_id, channel_a, False, False, 0)

        assert validated is None
        task = await db.get_collection_task(task_id)
        assert task is not None and task.status == CollectionTaskStatus.PENDING
        assert collector.calls == []  # neither channel was collected
    finally:
        if queue is not None:
            await queue.shutdown()
        await db.close()


@pytest.mark.anyio
async def test_the_generation_is_a_monotonic_non_reusable_identity(tmp_path):
    """#2349 review: every insert takes MAX(generation)+1, so two rows never
    share one, and a delete never hands the number out again — a task created
    on a reused id answers a different generation than the queued item."""
    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    try:
        await _seed_channel(db, -1001)
        await _seed_channel(db, -1002)
        first = await _create_pending_task(db, -1001)
        second = await _create_pending_task(db, -1002)
        row_first = await db.get_collection_task(first)
        row_second = await db.get_collection_task(second)
        assert row_first is not None and row_second is not None
        assert row_second.generation == row_first.generation + 1

        await db.repos.tasks.delete_pending_channel_tasks()
        third = await _create_pending_task(db, -1001)
        row_third = await db.get_collection_task(third)
        assert row_third is not None
        assert row_third.generation > row_second.generation
    finally:
        await db.close()


@pytest.mark.anyio
async def test_a_replacement_between_the_read_and_the_claim_runs_the_item_down(tmp_path):
    """#2349 review: the read (validate) saw task A; the drain deleted it and a
    new pending task B took the id before the claim. The claim is bound to the
    generation the item carried: it writes nothing, nothing is collected for
    the item, and B runs on its own turn."""
    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    queue: CollectionQueue | None = None
    try:
        await _seed_channel(db, -1001)
        await _seed_channel(db, -1002)
        channels = await db.get_channels(active_only=True)
        channel_a, channel_b = channels[0], channels[1]
        collector = _FakeCollector()
        queue = _make_queue(collector, db)
        task_id = await db.repos.tasks.create_collection_task_if_not_active(
            channel_a.channel_id, "t", channel_username=None, payload=None
        )
        assert task_id is not None
        queued = await db.get_collection_task(task_id)
        assert queued is not None
        queue._queue.put_nowait((task_id, channel_a, False, False, queued.generation))
        queue._ensure_worker()

        original_validate = queue._validate_task_pre_dispatch

        replaced_once = asyncio.Event()

        async def validating_and_replacing(task_id_arg, channel_arg, force, full, generation):
            validated = await original_validate(task_id_arg, channel_arg, force, full, generation)
            # The drain and the replacement land between the read and the claim,
            # once: after that, the replacement must run on its own turn.
            if not replaced_once.is_set():
                replaced_once.set()
                await db.repos.tasks.delete_pending_channel_tasks()
                reused = await db.repos.tasks.create_collection_task_if_not_active(
                    channel_b.channel_id, "t2", channel_username=None, payload=None
                )
                assert reused == task_id_arg
            return validated

        queue._validate_task_pre_dispatch = validating_and_replacing  # type: ignore[method-assign]

        # The item claims nothing. The replacement is PENDING: the DB pull — the
        # very loop the worker runtime starts — hands it to the worker, whose
        # run collects channel B alone.
        queue.start_db_pull(interval=0.2)
        await wait_until(lambda: collector.calls == [channel_b.channel_id], timeout=5)

        # The id now names B's task, and only B was collected for it: the item of
        # A claimed nothing and collected nothing.
        task = await db.get_collection_task(task_id)
        assert task is not None and task.channel_id == channel_b.channel_id
        assert collector.calls == [channel_b.channel_id]  # channel A was never collected
    finally:
        if queue is not None:
            await queue.shutdown()
        await db.close()


@pytest.mark.anyio
async def test_a_row_replaced_between_the_pulls_two_reads_is_left_to_the_next_tick(tmp_path):
    """#2449: the DB pull reads the pending list and then reads the row again. Between
    the two reads clear-pending deleted task A and SQLite handed its id to task B.
    The pull used to enqueue a mix — A's channel with B's generation — the worker
    skipped it on the channel guard and kept the id as known, and every later tick
    passed B by: it stayed PENDING until the worker restarted.

    No timing window: the drain lands between the two reads through a proxy around
    the queue's channel bundle. The pull queues nothing of a row it saw replaced,
    and the next tick runs B.
    """
    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    queue: CollectionQueue | None = None
    bundle: ChannelBundle | None = None
    try:
        await _seed_channel(db, -1001)
        await _seed_channel(db, -1002)
        channels = await db.get_channels(active_only=True)
        channel_a, channel_b = channels[0], channels[1]
        collector = _FakeCollector()
        queue = _make_queue(collector, db)
        task_id = await _create_pending_task(db, channel_a.channel_id)

        bundle = queue._channels
        drained = []

        async def _pending_then_drain_and_replace():
            # The pull's first read of the row list; the drain and the replacement
            # land right after it, before the pull's second read of the row.
            rows = await bundle.get_pending_channel_tasks()
            if rows and not drained:
                await db.repos.tasks.delete_pending_channel_tasks()
                reused = await db.repos.tasks.create_collection_task_if_not_active(
                    channel_b.channel_id, "t2", channel_username=None, payload=None
                )
                assert reused == task_id  # SQLite handed the drained rowid to the new task
                assert reused is not None
                drained.append(reused)
            return rows

        queue._channels = _Around(bundle, _pending_then_drain_and_replace)  # type: ignore[assignment]

        # Tick one saw the row whole or not at all: nothing of it is queued.
        await queue._ingest_pending_tasks()
        assert queue._queue.qsize() == 0
        assert collector.calls == []

        # The replacement runs on the next tick.
        await queue._ingest_pending_tasks()
        await asyncio.wait_for(queue._queue.join(), timeout=5)
        assert collector.calls == [channel_b.channel_id]
        task = await db.get_collection_task(task_id)
        assert task is not None
        assert (task.channel_id, task.status) == (channel_b.channel_id, CollectionTaskStatus.COMPLETED)
    finally:
        if queue is not None:
            if bundle is not None:
                queue._channels = bundle
            await queue.shutdown()
        await db.close()


class _AroundTaskRead:
    """The queue's channel bundle with its per-id task read wrapped; the rest delegates.

    The cancel-path twin of `_Around` (#2449): the pre-dispatch guard decides on the
    row it reads here, and a drain that lands right after that read must not turn the
    guard's cancel write against the task that took the reused id.
    """

    def __init__(self, inner: "ChannelBundle", after_read) -> None:
        self._inner, self._after_read = inner, after_read

    def __getattr__(self, name: str):
        return getattr(self._inner, name)

    async def get_collection_task(self, task_id: int):
        task = await self._inner.get_collection_task(task_id)
        await self._after_read()
        return task


class _AroundDelete:
    """The queue's channel bundle with its `delete_channel` write wrapped; the rest delegates.

    The `ChannelService.delete` site of the #2476 review round: the drain lands
    right after the real delete, before the service's cancel loop runs.
    """

    def __init__(self, inner: "ChannelBundle", after_delete) -> None:
        self._inner, self._after_delete = inner, after_delete

    def __getattr__(self, name: str):
        return getattr(self._inner, name)

    async def delete_channel(self, pk: int):
        await self._inner.delete_channel(pk)
        await self._after_delete(pk)


@pytest.mark.anyio
async def test_an_orphan_cancel_of_a_replaced_row_cancels_nothing(tmp_path):
    """The cancel tail of the #2449 family: the pull lists PENDING task A whose
    channel is gone, and between that list read and the pull's orphan cancel the
    drain deletes A and a new task B takes its id. The orphan cancel used to flip
    the row behind the bare id — B, whose channel is healthy — and B never ran.
    The cancel is bound to the generation the pull decided on: the replacement
    stays PENDING and runs on the next tick.
    """
    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    queue: CollectionQueue | None = None
    bundle: ChannelBundle | None = None
    try:
        await _seed_channel(db, -1001)
        await _seed_channel(db, -1002)
        channels = await db.get_channels(active_only=True)
        channel_a, channel_b = channels[0], channels[1]
        collector = _FakeCollector()
        queue = _make_queue(collector, db)
        task_id = await _create_pending_task(db, channel_a.channel_id)
        assert task_id is not None
        pk_a = channel_a.id
        assert pk_a is not None
        # The pull's orphan branch needs A's channel gone: `get_by_channel_id` answers None.
        await db.repos.channels.delete_channel(pk_a)
        assert await db.repos.channels.get_channel_by_channel_id(channel_a.channel_id) is None

        bundle = queue._channels
        drained: list[int] = []

        async def _pending_then_drain_and_replace():
            rows = await bundle.get_pending_channel_tasks()
            if rows and not drained:
                await db.repos.tasks.delete_pending_channel_tasks()
                reused = await db.repos.tasks.create_collection_task_if_not_active(
                    channel_b.channel_id, "t2", channel_username=None, payload=None
                )
                assert reused == task_id  # SQLite handed the drained rowid to the new task
                assert reused is not None
                drained.append(reused)
            return rows

        queue._channels = _Around(bundle, _pending_then_drain_and_replace)  # type: ignore[assignment]

        # Tick one: the pull listed task A, the drain replaced it, the orphan branch fired.
        await queue._ingest_pending_tasks()
        task = await db.get_collection_task(task_id)
        assert task is not None
        assert task.channel_id == channel_b.channel_id  # the id now names the replacement
        assert task.status == CollectionTaskStatus.PENDING  # the orphan cancel must not flip it
        assert collector.calls == []

        # The replacement runs on the next tick, untouched.
        await queue._ingest_pending_tasks()
        await asyncio.wait_for(queue._queue.join(), timeout=5)
        assert collector.calls == [channel_b.channel_id]
        task = await db.get_collection_task(task_id)
        assert task is not None
        assert (task.channel_id, task.status) == (channel_b.channel_id, CollectionTaskStatus.COMPLETED)
    finally:
        if queue is not None:
            if bundle is not None:
                queue._channels = bundle
            await queue.shutdown()
        await db.close()


@pytest.mark.parametrize("state", ["deleted", "filtered", "inactive"])
@pytest.mark.anyio
async def test_a_pre_dispatch_cancel_of_a_replaced_row_cancels_nothing(tmp_path, state):
    """The cancel tail of the #2449 family, at the pre-dispatch guard: the guard
    read task A and passed its identity checks, then the drain deleted A and a new
    task B took its id before the guard's cancel write (channel deleted, filtered
    or inactive before collection). The write hit the bare id — B, whose channel
    is healthy — and cancelled it with A's reason. The cancel is bound to the
    generation the guard decided on: the replacement stays PENDING and runs.
    """
    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    queue: CollectionQueue | None = None
    bundle: ChannelBundle | None = None
    try:
        await _seed_channel(db, -1001)
        await _seed_channel(db, -1002)
        channels = await db.get_channels(active_only=True)
        channel_a, channel_b = channels[0], channels[1]
        collector = _FakeCollector()
        queue = _make_queue(collector, db)
        task_id = await _create_pending_task(db, channel_a.channel_id)
        assert task_id is not None
        first = await db.get_collection_task(task_id)
        assert first is not None
        pk_a = channel_a.id
        assert pk_a is not None
        if state == "deleted":
            await db.repos.channels.delete_channel(pk_a)
        elif state == "filtered":
            await db.repos.channels.set_channel_filtered(pk_a, True)
        else:
            await db.repos.channels.set_channel_active(pk_a, False)

        bundle = queue._channels
        drained: list[int] = []

        async def _read_then_drain_and_replace():
            if not drained:
                await db.repos.tasks.delete_pending_channel_tasks()
                reused = await db.repos.tasks.create_collection_task_if_not_active(
                    channel_b.channel_id, "t2", channel_username=None, payload=None
                )
                assert reused == task_id  # SQLite handed the drained rowid to the new task
                assert reused is not None
                drained.append(reused)

        queue._channels = _AroundTaskRead(bundle, _read_then_drain_and_replace)  # type: ignore[assignment]

        # The worker's dequeue of the item, then the guard's read — the drain lands
        # right after it, before the guard's channel read and cancel write.
        queue._queue.put_nowait((task_id, channel_a, False, False, first.generation))
        item = queue._queue.get_nowait()
        assert item[0] == task_id
        validated = await queue._validate_task_pre_dispatch(task_id, channel_a, False, False, first.generation)
        assert validated is None  # the item itself is over either way
        task = await db.get_collection_task(task_id)
        assert task is not None
        assert task.channel_id == channel_b.channel_id  # the id now names the replacement
        assert task.status == CollectionTaskStatus.PENDING  # the guard's cancel must not flip it
        assert collector.calls == []
    finally:
        if queue is not None:
            if bundle is not None:
                queue._channels = bundle
            await queue.shutdown()
        await db.close()


@pytest.mark.anyio
async def test_a_channel_delete_cancel_of_a_replaced_row_cancels_nothing(tmp_path):
    """The same class at `ChannelService.delete` (#2476 review): it reads the
    channel's active tasks, awaits the `delete_channel` write, then cancels each
    task by bare id. A drain landing in that window — widened by the delete —
    hands the id to a replacement for another channel, and the flip used to
    cancel that one with «Канал удалён пользователем.». The cancel is bound to
    the generation the task read answered: the replacement stays PENDING.
    """
    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    queue: CollectionQueue | None = None
    try:
        await _seed_channel(db, -1001)
        await _seed_channel(db, -1002)
        channels = await db.get_channels(active_only=True)
        channel_a, channel_b = channels[0], channels[1]
        collector = _FakeCollector()
        queue = _make_queue(collector, db)
        task_id = await _create_pending_task(db, channel_a.channel_id)
        assert task_id is not None
        pk_a = channel_a.id
        assert pk_a is not None
        service = ChannelService(db, cast("ClientPool", None), queue)
        bundle = service._channels
        replaced: list[int] = []

        async def _delete_then_drain_and_replace(pk: int):
            await bundle.delete_channel(pk)
            if not replaced:
                await db.repos.tasks.delete_pending_channel_tasks()
                reused = await db.repos.tasks.create_collection_task_if_not_active(
                    channel_b.channel_id, "t2", channel_username=None, payload=None
                )
                assert reused == task_id  # SQLite handed the drained rowid to the new task
                assert reused is not None
                replaced.append(reused)

        service._channels = _AroundDelete(bundle, _delete_then_drain_and_replace)  # type: ignore[assignment]
        await service.delete(pk_a)
        task = await db.get_collection_task(task_id)
        assert task is not None
        assert task.channel_id == channel_b.channel_id  # the id now names the replacement
        assert task.status == CollectionTaskStatus.PENDING  # the delete's cancel must not flip it
        assert collector.calls == []
    finally:
        if queue is not None:
            await queue.shutdown()
        await db.close()


@pytest.mark.parametrize("stale", ["row-deleted", "generation", "channel"])
@pytest.mark.anyio
async def test_a_skipped_item_releases_its_id_for_the_next_pull_tick(tmp_path, stale):
    """#2449: a queued item that no longer names its row is skipped by the pre-dispatch
    guard — the row was deleted, or it was drained and its id handed to another task
    (another generation, or another channel). The skip used to keep the id in the
    known set, so the DB pull passed the PENDING row behind that id by on every
    tick. A skipped item owns nothing: the next tick picks the row up.
    """
    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    queue: CollectionQueue | None = None
    try:
        await _seed_channel(db, -1001)
        await _seed_channel(db, -1002)
        channels = await db.get_channels(active_only=True)
        channel_a, channel_b = channels[0], channels[1]
        collector = _FakeCollector()
        queue = _make_queue(collector, db)
        task_id = await _create_pending_task(db, channel_a.channel_id)
        assert task_id is not None
        first = await db.get_collection_task(task_id)
        assert first is not None

        if stale != "row-deleted":
            # The drain and the replacement come first; the item is what a requeue
            # queued before them still carries.
            await db.repos.tasks.delete_pending_channel_tasks()
            reused = await db.repos.tasks.create_collection_task_if_not_active(
                channel_b.channel_id, "t2", channel_username=None, payload=None
            )
            assert reused == task_id
        # The item carries A's channel and A's generation — except for the channel
        # guard, which it reaches with the replacement's own generation (the next one
        # the counter hands out).
        generation = first.generation + 1 if stale == "channel" else first.generation
        queue._queue.put_nowait((task_id, channel_a, False, False, generation))
        queue._known_task_ids.add(task_id)  # what the pull does for an item it queues
        if stale == "row-deleted":
            await db.repos.tasks.delete_pending_channel_tasks()

        queue._ensure_worker()
        await asyncio.wait_for(queue._queue.join(), timeout=5)
        assert collector.calls == []  # the stale item collected nothing

        if stale == "row-deleted":
            # SQLite hands the freed id to the next task.
            assert await _create_pending_task(db, channel_a.channel_id) == task_id
        # One tick of the pull is enough for the row now behind the id.
        assert await queue._ingest_pending_tasks() == 1
        await asyncio.wait_for(queue._queue.join(), timeout=5)
        expected = channel_a.channel_id if stale == "row-deleted" else channel_b.channel_id
        assert collector.calls == [expected]
    finally:
        if queue is not None:
            await queue.shutdown()
        await db.close()


@pytest.mark.anyio
async def test_the_scoped_drain_drops_the_reconnect_markers_of_the_named_ids(tmp_path):
    """#2349 review: the CLI and the agent always drain scoped — the ids the
    command saw leave the memory, and their reconnect markers leave with them.
    A task created on the reused id must not fail its first connection error as
    already retried."""
    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    queue: CollectionQueue | None = None
    try:
        await _seed_channel(db)
        queue = _make_queue(_FakeCollector(), db)
        channel = (await db.get_channels(active_only=True))[0]
        task_id = await queue.enqueue(channel)
        assert task_id is not None
        queue._retried_tasks.add(task_id)

        await queue.clear_pending_tasks(task_ids=[task_id])

        assert task_id not in queue._retried_tasks
    finally:
        if queue is not None:
            await queue.shutdown()
        await db.close()


@pytest.mark.anyio
async def test_a_running_row_is_not_claimed_running_again(tmp_path):
    """#2349 review, the pending guard: the claim of a dequeued item writes
    RUNNING over a PENDING row only — a row already claimed (or drained) answers
    rowcount 0 and nothing is collected for the item."""
    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    try:
        await _seed_channel(db)
        task_id = await _create_pending_task(db)

        claimed = await db.repos.tasks.update_collection_task(
            task_id, CollectionTaskStatus.RUNNING, only_from=CollectionTaskStatus.PENDING
        )
        assert claimed == 1

        claimed_again = await db.repos.tasks.update_collection_task(
            task_id, CollectionTaskStatus.RUNNING, only_from=CollectionTaskStatus.PENDING
        )
        assert claimed_again == 0
    finally:
        await db.close()


@pytest.mark.anyio
async def test_shutdown_waits_for_active_collection_and_leaves_queued_pending(tmp_path, caplog):
    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    queue: CollectionQueue | None = None
    try:
        await _seed_channel(db, -1001)
        await _seed_channel(db, -1002)
        channels = await db.get_channels(active_only=True)
        by_id = {channel.channel_id: channel for channel in channels}

        collector = _BlockingCollector()
        queue = _make_queue(collector, db)
        first_id = await queue.enqueue(by_id[-1001])
        second_id = await queue.enqueue(by_id[-1002])
        async with asyncio.timeout(1.0):
            await collector.started.wait()

        caplog.set_level(logging.WARNING, logger="tg_agent.collection_queue")
        shutdown_task = asyncio.create_task(queue.shutdown(grace_timeout=2.0))
        await asyncio.sleep(0.05)
        assert not shutdown_task.done()

        collector.finish.set()
        await asyncio.wait_for(shutdown_task, timeout=2.0)

        first = await _get_task(db, first_id)
        second = await _get_task(db, second_id)
        assert first.status == "completed"
        assert first.messages_collected == 7
        assert second.status == "pending"
        assert collector.calls == [-1001]
        assert "ждём завершения" in caplog.text and "pending" in caplog.text.lower()
        assert "Новые задачи останутся pending в БД" in caplog.text
    finally:
        if queue is not None:
            await queue.shutdown()
        await db.close()


@pytest.mark.anyio
async def test_shutdown_timeout_requeues_active_collection_task(tmp_path):
    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    queue: CollectionQueue | None = None
    try:
        await _seed_channel(db, -1001)
        channel = (await db.get_channels(active_only=True))[0]

        collector = _BlockingCollector()
        queue = _make_queue(collector, db)
        task_id = await queue.enqueue(channel)
        async with asyncio.timeout(1.0):
            await collector.started.wait()

        await queue.shutdown(grace_timeout=0.01)

        task = await _get_task(db, task_id)
        assert task.status == "pending"
        assert task.started_at is None
        assert task.error is None
        assert "Остановка сервиса" in (task.note or "")
        assert collector.is_cancelled is True
    finally:
        if queue is not None:
            await queue.shutdown()
        await db.close()


@pytest.mark.anyio
async def test_is_paused_property(tmp_path):
    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    queue: CollectionQueue | None = None
    try:
        queue = _make_queue(_FakeCollector(), db)
        assert queue.is_paused is False
        queue.pause()
        assert queue.is_paused is True
        queue.resume()
        assert queue.is_paused is False
    finally:
        if queue is not None:
            await queue.shutdown()
        await db.close()


@pytest.mark.anyio
async def test_ingest_noop_while_paused(tmp_path):
    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    queue: CollectionQueue | None = None
    try:
        await _seed_channel(db)
        collector = _FakeCollector()
        queue = _make_queue(collector, db)
        queue.pause()

        task_id = await _create_pending_task(db)
        # Paused: PENDING rows are not buffered into memory.
        assert await queue._ingest_pending_tasks() == 0

        task = await _get_task(db, task_id)
        assert task.status == "pending"
        assert collector.calls == []
        assert queue._known_task_ids == set()
    finally:
        if queue is not None:
            await queue.shutdown()
        await db.close()


@pytest.mark.anyio
async def test_worker_stays_alive_while_paused(tmp_path):
    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    queue: CollectionQueue | None = None
    try:
        await _seed_channel(db)
        channel = (await db.get_channels(active_only=True))[0]
        collector = _FakeCollector()
        queue = _make_queue(collector, db)
        queue.pause()

        task_id = await queue.enqueue(channel)
        await asyncio.sleep(0.3)

        # Supervisor is alive but holds the task without processing it while paused.
        assert queue._supervisor is not None and not queue._supervisor.done()
        assert collector.calls == []
        task = await _get_task(db, task_id)
        assert task.status == "pending"
    finally:
        if queue is not None:
            await queue.shutdown()
        await db.close()


@pytest.mark.anyio
async def test_pause_lets_running_task_finish_and_holds_next(tmp_path):
    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    queue: CollectionQueue | None = None
    try:
        await _seed_channel(db, -1001)
        await _seed_channel(db, -1002)
        by_id = {c.channel_id: c for c in await db.get_channels(active_only=True)}

        collector = _BlockingCollector()
        queue = _make_queue(collector, db)
        first_id = await queue.enqueue(by_id[-1001])
        second_id = await queue.enqueue(by_id[-1002])
        async with asyncio.timeout(1.0):
            await collector.started.wait()

        # Pause while the first task is mid-collection.
        queue.pause()
        collector.finish.set()  # let the running task finish

        # First completes; the second stays PENDING and is not picked up.
        first = await _get_task(db, first_id)
        deadline = asyncio.get_event_loop().time() + 2.0
        while asyncio.get_event_loop().time() < deadline:
            first = await _get_task(db, first_id)
            if first.status == "completed":
                break
            await asyncio.sleep(0.02)
        assert first.status == "completed"
        assert first.messages_collected == 7
        await asyncio.sleep(0.2)
        second = await _get_task(db, second_id)
        assert second.status == "pending"
        assert collector.calls == [-1001]

        # Resume: the held task now runs.
        queue.resume()
        deadline = asyncio.get_event_loop().time() + 2.0
        while asyncio.get_event_loop().time() < deadline:
            second = await _get_task(db, second_id)
            if second.status == "completed":
                break
            await asyncio.sleep(0.02)
        assert second.status == "completed"
        assert collector.calls == [-1001, -1002]
    finally:
        if queue is not None:
            await queue.shutdown()
        await db.close()


@pytest.mark.anyio
async def test_resume_reingests_pending_via_db_pull(tmp_path):
    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    queue: CollectionQueue | None = None
    try:
        await _seed_channel(db)
        collector = _FakeCollector()
        queue = _make_queue(collector, db)
        queue.pause()

        task_id = await _create_pending_task(db)
        queue.start_db_pull(interval=0.05)
        try:
            # Paused: db pull does not ingest, task stays pending.
            await asyncio.sleep(0.3)
            assert collector.calls == []
            assert (await _get_task(db, task_id)).status == "pending"

            # Resume: the periodic db pull re-ingests and the worker runs it.
            queue.resume()
            deadline = asyncio.get_event_loop().time() + 2.0
            while asyncio.get_event_loop().time() < deadline:
                if collector.calls:
                    break
                await asyncio.sleep(0.05)
            assert collector.calls == [-1001]
        finally:
            await queue.stop_db_pull()
    finally:
        if queue is not None:
            await queue.shutdown()
        await db.close()


@pytest.mark.anyio
async def test_shutdown_while_paused_completes_cleanly(tmp_path):
    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    queue: CollectionQueue | None = None
    try:
        await _seed_channel(db)
        channel = (await db.get_channels(active_only=True))[0]
        collector = _FakeCollector()
        queue = _make_queue(collector, db)
        queue.pause()
        task_id = await queue.enqueue(channel)
        await asyncio.sleep(0.1)

        # Shutdown must return even though the queue is paused.
        await asyncio.wait_for(queue.shutdown(grace_timeout=1.0), timeout=2.0)

        # The queued task was never processed; it stays pending in the DB.
        assert collector.calls == []
        assert (await _get_task(db, task_id)).status == "pending"
    finally:
        await db.close()


@pytest.mark.anyio
async def test_connection_error_queue_full_keeps_task_pending_for_pull_loop(tmp_path):
    """Regression #1248: on ConnectionError the queue reconnects and tries to
    re-enqueue; if the in-memory queue is FULL the task must stay PENDING (not be
    overwritten to FAILED) so the DB pull loop re-picks it. Before the fix the
    reconnect-requeue returned False on QueueFull and the caller wrote FAILED,
    losing the retry forever."""
    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    queue: CollectionQueue | None = None
    try:
        await _seed_channel(db)
        channel = (await db.get_channels(active_only=True))[0]
        collector = _ConnectionErrorCollector()
        queue = _make_queue(collector, db)

        # The task is RUNNING (as it would be when collect raised).
        task_id = await _create_pending_task(db)
        await db.repos.tasks.update_collection_task(task_id, "running")
        queue._known_task_ids.add(task_id)

        # Saturate the in-memory queue so the reconnect requeue hits QueueFull.
        queue._queue = asyncio.Queue(maxsize=1)
        queue._queue.put_nowait((999999, channel, False, False, 0))

        keep_known, stop_after = await queue._handle_collection_exception(
            ConnectionError("connection reset"),
            task_id=task_id,
            channel=channel,
            force=False,
            full=False,
        )

        # Caller must NOT overwrite to FAILED and must release the id so the pull
        # loop can re-pick it.
        assert keep_known is False
        assert stop_after is False
        # Mirror the worker's finally block for keep_known_task_id=False.
        queue._known_task_ids.discard(task_id)

        task = await _get_task(db, task_id)
        assert task.status == "pending"
        assert task.error is None
        assert task_id not in queue._known_task_ids

        # Drain the saturating item; the DB pull loop now re-picks the task.
        queue._queue.get_nowait()
        queue._queue.task_done()
        assert await queue._ingest_pending_tasks() == 1
        assert task_id in queue._known_task_ids
    finally:
        if queue is not None:
            await queue.shutdown()
        await db.close()


# --- ChannelPrivateError auto-deactivation (#1451) ---


async def _raise_private_error(queue: CollectionQueue, task_id: int, channel: Channel) -> None:
    await _raise_collection_error(queue, task_id, channel, ChannelPrivateError(request=None))


@pytest.mark.anyio
async def test_unknown_tl_type_is_skipped_with_warning_not_traceback(tmp_path, caplog):
    """Telegram schema newer than Telethon: skip with one clear warning, no ERROR/traceback."""
    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    queue: CollectionQueue | None = None
    try:
        await _seed_channel(db)
        channel = (await db.get_channels())[0]
        queue = _make_queue(_FakeCollector(), db)
        task_id = await _create_pending_task(db)
        await db.repos.tasks.update_collection_task(task_id, "running")

        with caplog.at_level(logging.WARNING, logger="tg_agent.collection_queue"):
            outcome = await queue._handle_collection_exception(
                TypeNotFoundError(0x1C32B11C, b"\x1c\xb12\x1c"),
                task_id=task_id,
                channel=channel,
                force=False,
                full=False,
            )

        # Retryable failure: the delayed requeue owns the task (flood-branch contract).
        assert outcome == (True, False)

        records = [r for r in caplog.records if r.name == "tg_agent.collection_queue"]
        assert any(
            "waiting for Telethon update" in r.getMessage() and "0x1c32b11c" in r.getMessage() for r in records
        )
        assert not [r for r in records if r.levelno >= logging.ERROR or r.exc_info]
        task = await _get_task(db, task_id)
        assert task.status == "pending"  # deferred for the retry pass, never written FAILED
        assert "Retry pass 2/3" in (task.note or "")
    finally:
        if queue is not None:
            await queue._cancel_delayed_requeues()
        await db.close()


@pytest.mark.anyio
async def test_other_collection_errors_still_log_error_with_traceback(tmp_path, caplog):
    """Only unknown TL types are downgraded to a warning; any other failure stays an ERROR."""
    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    queue: CollectionQueue | None = None
    try:
        await _seed_channel(db)
        channel = (await db.get_channels())[0]
        queue = _make_queue(_FakeCollector(), db)
        task_id = await _create_pending_task(db)
        await db.repos.tasks.update_collection_task(task_id, "running")

        with caplog.at_level(logging.WARNING, logger="tg_agent.collection_queue"):
            try:
                raise RuntimeError("boom")
            except RuntimeError as exc:
                await queue._handle_collection_exception(
                    exc, task_id=task_id, channel=channel, force=False, full=False
                )

        errors = [r for r in caplog.records if r.levelno >= logging.ERROR]
        assert len(errors) == 1 and errors[0].exc_info
        task = await _get_task(db, task_id)
        assert task.status == "pending"  # retryable: rescheduled, not terminal FAILED
        assert "Retry pass 2/3" in (task.note or "")
    finally:
        if queue is not None:
            await queue._cancel_delayed_requeues()
        await db.close()


@pytest.mark.anyio
async def test_channel_private_error_threshold_deactivates_channel(tmp_path):
    """3 consecutive ChannelPrivateError → is_active=0 + type='unavailable' (#1451)."""
    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    queue: CollectionQueue | None = None
    try:
        await _seed_channel(db)
        channel = (await db.get_channels())[0]
        assert channel.id is not None
        queue = _make_queue(_FakeCollector(), db)
        task_id = await _create_pending_task(db)
        await db.repos.tasks.update_collection_task(task_id, "running")

        await _raise_private_error(queue, task_id, channel)
        await _raise_private_error(queue, task_id, channel)
        assert queue._channel_private_error_counts[channel.id] == 2
        assert (await _get_channel(db, channel.id)).is_active

        await _raise_private_error(queue, task_id, channel)

        refreshed = await _get_channel(db, channel.id)
        assert not refreshed.is_active
        assert refreshed.channel_type == "unavailable"
        task = await _get_task(db, task_id)
        assert task.status == "failed"
        assert task.error is not None
        assert "ChannelPrivateError" in task.error
        assert channel.id not in queue._channel_private_error_counts
    finally:
        await db.close()


@pytest.mark.anyio
async def test_collection_success_resets_private_error_streak(tmp_path):
    """A successful collect breaks the streak — no deactivation from stale counts."""
    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    queue: CollectionQueue | None = None
    try:
        await _seed_channel(db)
        channel = (await db.get_channels())[0]
        assert channel.id is not None
        queue = _make_queue(_FakeCollector(), db)
        task_id = await _create_pending_task(db)
        await db.repos.tasks.update_collection_task(task_id, "running")

        await _raise_private_error(queue, task_id, channel)
        await _raise_private_error(queue, task_id, channel)
        assert queue._channel_private_error_counts[channel.id] == 2

        await queue._handle_collection_completion(
            task_id, channel, 5, cancel_event=asyncio.Event(), force=False
        )
        assert not queue._channel_private_error_counts

        await _raise_private_error(queue, task_id, channel)
        await _raise_private_error(queue, task_id, channel)
        assert (await _get_channel(db, channel.id)).is_active
    finally:
        await db.close()


@pytest.mark.anyio
async def test_human_active_decision_suppresses_auto_deactivation(tmp_path):
    """Operator kept the channel active (human origin) → auto cannot flip it."""
    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    queue: CollectionQueue | None = None
    try:
        await _seed_channel(db)
        channel = (await db.get_channels())[0]
        assert channel.id is not None
        await db.set_channel_active(channel.id, True, origin="human", actor="tester")
        queue = _make_queue(_FakeCollector(), db)
        task_id = await _create_pending_task(db)
        await db.repos.tasks.update_collection_task(task_id, "running")

        for _ in range(3):
            await _raise_private_error(queue, task_id, channel)

        refreshed = await _get_channel(db, channel.id)
        assert refreshed.is_active
        assert refreshed.channel_type != "unavailable"
        task = await _get_task(db, task_id)
        assert task.status == "failed"
        assert channel.id not in queue._channel_private_error_counts
    finally:
        await db.close()


# --- End-of-run retry pass (TypeNotFoundError flakiness, 2026-09-30) ---


async def _raise_collection_error(
    queue: CollectionQueue, task_id: int, channel: Channel, exc: Exception
) -> None:
    await queue._handle_collection_exception(
        exc, task_id=task_id, channel=channel, force=False, full=False
    )


async def _wait_for_status(db: Database, task_id: int | None, status: str, timeout: float = 6.0):
    deadline = asyncio.get_event_loop().time() + timeout
    task = await _get_task(db, task_id)
    while asyncio.get_event_loop().time() < deadline and task.status != status:
        await asyncio.sleep(0.05)
        task = await _get_task(db, task_id)
    assert task.status == status, f"task {task_id}: expected {status!r}, got {task.status!r}"
    return task


async def _wait_for_failed_pass_streak(
    queue: CollectionQueue, channel_pk: int, expected: int, timeout: float = 6.0
):
    """Wait until the in-memory failed-pass streak reaches ``expected`` (#1895).

    Waiting on the DB status races the bookkeeping: the streak is recorded
    only when a pass exhausts RETRY_PASS_MAX_ATTEMPTS — the one written FAILED
    (#2134) — and the clear-on-success pop trails the COMPLETED status write by
    an await; the status-visible-then-assert order flaked with a KeyError on
    CI. The streak itself is the observable under test.
    """
    deadline = asyncio.get_event_loop().time() + timeout
    streak = queue._channel_failed_pass_counts.get(channel_pk, 0)
    while asyncio.get_event_loop().time() < deadline and streak != expected:
        await asyncio.sleep(0.05)
        streak = queue._channel_failed_pass_counts.get(channel_pk, 0)
    assert streak == expected, (
        f"channel pk {channel_pk}: failed-pass streak {streak}, expected {expected}"
    )


@pytest.mark.anyio
async def test_retry_pass_flaky_then_success_completes(tmp_path, monkeypatch):
    """TypeNotFoundError once → deferred → retry pass requeues → completed."""
    monkeypatch.setattr(CollectionQueue, "RETRY_PASS_DELAY_SEC", 0)
    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    queue: CollectionQueue | None = None
    try:
        await _seed_channel(db)
        collector = _RaisingCollector(TypeNotFoundError(0x1C32B11C, b"\x1c\xb12\x1c"), fail_times=1)
        queue = _make_queue(collector, db)
        channel = (await db.get_channels(active_only=True))[0]
        task_id = await queue.enqueue(channel)

        # The PENDING window between the two passes is shorter than one poll
        # tick at delay=0: the completed status plus the attempt count prove
        # the second pass ran.
        await _wait_for_status(db, task_id, "completed")

        assert collector.calls.count(channel.channel_id) == 2
        assert task_id not in queue._retry_pass
        task = await _get_task(db, task_id)
        assert task.note is None  # the retry's deferral is closed on the finished task (#2017)
    finally:
        if queue is not None:
            await queue.shutdown()
        await db.close()


def _record_written_statuses(monkeypatch, db: Database) -> list[str]:
    """Every status written to ``collection_tasks``, in order.

    Each status write is a commit of its own, so the statuses written are what
    a reader of the row could have seen between them.
    """
    written: list[str] = []
    repo = db.repos.tasks
    real_update = repo.update_collection_task
    real_reschedule = repo.reschedule_collection_task

    async def _update(task_id, status, *args, **kwargs):
        written.append(status.value if isinstance(status, CollectionTaskStatus) else str(status))
        return await real_update(task_id, status, *args, **kwargs)

    async def _reschedule(task_id, **kwargs):
        written.append("pending")
        return await real_reschedule(task_id, **kwargs)

    monkeypatch.setattr(repo, "update_collection_task", _update)
    monkeypatch.setattr(repo, "reschedule_collection_task", _reschedule)
    return written


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("fail_times", "expected"),
    [
        (1, ["running", "pending", "running", "completed"]),
        (None, ["running", "pending", "running", "pending", "running", "failed"]),
    ],
    ids=["recovers-on-the-retry", "exhausts-the-budget"],
)
async def test_retry_pass_writes_failed_only_as_the_final_outcome(tmp_path, monkeypatch, fail_times, expected):
    """A retryable failure never puts a terminal status on the row (#2134).

    FAILED was written first and the deferral a moment later: between the two
    writes the row read as a finished task, with a completed_at, for a retry
    that was already due. FAILED is the final outcome only — the budget spent.
    """
    monkeypatch.setattr(CollectionQueue, "RETRY_PASS_DELAY_SEC", 0)
    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    queue: CollectionQueue | None = None
    try:
        await _seed_channel(db)
        collector = _RaisingCollector(RuntimeError("boom"), fail_times=fail_times)
        queue = _make_queue(collector, db)
        written = _record_written_statuses(monkeypatch, db)
        channel = (await db.get_channels(active_only=True))[0]
        task_id = await queue.enqueue(channel)

        await _wait_for_status(db, task_id, expected[-1])

        assert written == expected
    finally:
        if queue is not None:
            await queue.shutdown()
        await db.close()


@pytest.mark.anyio
async def test_retry_pass_deferral_names_the_reason(tmp_path):
    """The deferred row says why the pass failed and that a retry is due (#2134).

    The deferral is the only write now: the reason rides on its note, where
    every other deferral carries it.
    """
    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    queue: CollectionQueue | None = None
    try:
        await _seed_channel(db)
        channel = (await db.get_channels())[0]
        queue = _make_queue(_FakeCollector(), db)
        task_id = await _create_pending_task(db)
        await db.repos.tasks.update_collection_task(task_id, "running")

        await _raise_collection_error(queue, task_id, channel, RuntimeError("boom"))

        task = await _get_task(db, task_id)
        assert task.status == "pending"
        assert task.note == "Retry pass 2/3: boom"
    finally:
        if queue is not None:
            # The deferral scheduled a RETRY_PASS_DELAY_SEC delayed requeue timer.
            await queue._cancel_delayed_requeues()
        await db.close()


@pytest.mark.anyio
async def test_retry_pass_caps_at_max_attempts(tmp_path, monkeypatch):
    """A permanently flaky channel gets exactly RETRY_PASS_MAX_ATTEMPTS, then FAILED."""
    monkeypatch.setattr(CollectionQueue, "RETRY_PASS_DELAY_SEC", 0)
    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    queue: CollectionQueue | None = None
    try:
        await _seed_channel(db)
        collector = _RaisingCollector(TypeNotFoundError(0x1C32B11C, b"\x1c\xb12\x1c"))
        queue = _make_queue(collector, db)
        channel = (await db.get_channels(active_only=True))[0]
        task_id = await queue.enqueue(channel)

        await _wait_for_status(db, task_id, "failed")
        deadline = asyncio.get_event_loop().time() + 6.0
        while asyncio.get_event_loop().time() < deadline and len(collector.calls) < 3:
            await asyncio.sleep(0.05)

        assert len(collector.calls) == 3
        await asyncio.sleep(0.25)  # settle: final flush ran, no 6th attempt may appear
        assert len(collector.calls) == 3
        assert not queue._retry_pass
        task = await _get_task(db, task_id)
        assert task.status == "failed"
    finally:
        if queue is not None:
            await queue.shutdown()
        await db.close()


@pytest.mark.anyio
async def test_failed_passes_gate_blocks_enqueue_after_threshold(tmp_path, monkeypatch):
    """Three consecutive exhausted passes → enqueue refuses the channel (#1895):
    the scheduled re-enqueue must not loop a permanently crashing channel
    forever. A fresh queue (daemon restart) admits it again."""
    monkeypatch.setattr(CollectionQueue, "RETRY_PASS_DELAY_SEC", 0)
    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    queue: CollectionQueue | None = None
    try:
        await _seed_channel(db)
        collector = _RaisingCollector(TypeNotFoundError(0x1C32B11C, b"\x1c\xb12\x1c"))
        queue = _make_queue(collector, db)
        channel = (await db.get_channels(active_only=True))[0]
        assert channel.id is not None
        for passes in range(1, CollectionQueue.FAILED_PASS_SKIP_THRESHOLD + 1):
            task_id = await queue.enqueue(channel)
            # The task stays PENDING between the passes of a retry and is written
            # FAILED only at the end: the pass is over — and the next task can be
            # created — only once the channel's failed-pass streak has grown.
            await _wait_for_failed_pass_streak(queue, channel.id, passes)
            assert (await _get_task(db, task_id)).status == "failed"

        assert await queue.enqueue(channel) is None
        await asyncio.sleep(0.25)  # settle: a leaked task would surface as a new call
        expected_calls = CollectionQueue.FAILED_PASS_SKIP_THRESHOLD * CollectionQueue.RETRY_PASS_MAX_ATTEMPTS
        assert collector.calls.count(channel.channel_id) == expected_calls

        # Restart path: a fresh queue over the same DB collects again; the
        # outer finally shuts this fresh queue down with the test.
        await queue.shutdown()
        queue = _make_queue(collector, db)
        assert await queue.enqueue(channel) is not None
    finally:
        if queue is not None:
            await queue.shutdown()
        await db.close()


@pytest.mark.anyio
async def test_failed_pass_streak_resets_on_success(tmp_path, monkeypatch):
    """A completed pass clears the failed-pass streak — a channel that failed
    once and recovered is not punished by the gate (#1895)."""
    monkeypatch.setattr(CollectionQueue, "RETRY_PASS_DELAY_SEC", 0)
    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    queue: CollectionQueue | None = None
    try:
        await _seed_channel(db)
        collector = _RaisingCollector(TypeNotFoundError(0x1C32B11C, b"\x1c\xb12\x1c"), fail_times=3)
        queue = _make_queue(collector, db)
        channel = (await db.get_channels(active_only=True))[0]
        assert channel.id is not None

        task_id = await queue.enqueue(channel)
        await _wait_for_failed_pass_streak(queue, channel.id, 1)

        task_id = await queue.enqueue(channel)
        await _wait_for_status(db, task_id, "completed")
        await _wait_for_failed_pass_streak(queue, channel.id, 0)
    finally:
        if queue is not None:
            await queue.shutdown()
        await db.close()


@pytest.mark.anyio
async def test_retry_pass_channel_invalid_is_retryable_to_cap(tmp_path, monkeypatch):
    """ChannelInvalidError is NOT "deleted": retried to the cap (entity-cache loss)."""
    monkeypatch.setattr(CollectionQueue, "RETRY_PASS_DELAY_SEC", 0)
    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    queue: CollectionQueue | None = None
    try:
        await _seed_channel(db)
        collector = _RaisingCollector(ChannelInvalidError(request=None))
        queue = _make_queue(collector, db)
        channel = (await db.get_channels(active_only=True))[0]
        task_id = await queue.enqueue(channel)

        await _wait_for_status(db, task_id, "failed")
        deadline = asyncio.get_event_loop().time() + 6.0
        while asyncio.get_event_loop().time() < deadline and len(collector.calls) < 3:
            await asyncio.sleep(0.05)

        assert len(collector.calls) == 3
        await asyncio.sleep(0.25)
        assert len(collector.calls) == 3
        assert not queue._retry_pass
        task = await _get_task(db, task_id)
        assert task.status == "failed"
    finally:
        if queue is not None:
            await queue.shutdown()
        await db.close()


@pytest.mark.anyio
async def test_retry_pass_username_not_occupied_is_permanent(tmp_path, monkeypatch):
    """Username vacant = channel deleted/renamed: single attempt, no retry pass."""
    monkeypatch.setattr(CollectionQueue, "RETRY_PASS_DELAY_SEC", 0)
    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    queue: CollectionQueue | None = None
    try:
        await _seed_channel(db)
        collector = _RaisingCollector(UsernameNotOccupiedError(request=None))
        queue = _make_queue(collector, db)
        channel = (await db.get_channels(active_only=True))[0]
        task_id = await queue.enqueue(channel)

        await _wait_for_status(db, task_id, "failed")
        await asyncio.sleep(0.25)  # a retry pass would have fired within this window

        assert len(collector.calls) == 1
        assert not queue._retry_pass
        assert queue._queue.empty()
    finally:
        if queue is not None:
            await queue.shutdown()
        await db.close()


@pytest.mark.anyio
async def test_retry_pass_unknown_tl_type_warns_without_traceback(tmp_path, monkeypatch, caplog):
    """Telegram schema newer than Telethon: skip with one clear warning, no ERROR/traceback."""
    monkeypatch.setattr(CollectionQueue, "RETRY_PASS_DELAY_SEC", 0)
    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    queue: CollectionQueue | None = None
    try:
        await _seed_channel(db)
        collector = _RaisingCollector(TypeNotFoundError(0x1C32B11C, b"\x1c\xb12\x1c"))
        queue = _make_queue(collector, db)
        channel = (await db.get_channels(active_only=True))[0]
        with caplog.at_level(logging.WARNING, logger="tg_agent.collection_queue"):
            task_id = await queue.enqueue(channel)
            await _wait_for_status(db, task_id, "failed")
            await asyncio.sleep(0.25)

        records = [r for r in caplog.records if r.name == "tg_agent.collection_queue"]
        assert any("waiting for Telethon update" in r.getMessage() for r in records)
        assert not [r for r in records if r.levelno >= logging.ERROR or r.exc_info]
        task = await _get_task(db, task_id)
        assert "waiting for Telethon update" in (task.error or "")
    finally:
        if queue is not None:
            await queue.shutdown()
        await db.close()


@pytest.mark.anyio
async def test_retry_pass_channel_private_keeps_own_branch(tmp_path):
    """ChannelPrivateError stays on the streak/auto-deactivate path, never retried."""
    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    queue: CollectionQueue | None = None
    try:
        await _seed_channel(db)
        channel = (await db.get_channels())[0]
        assert channel.id is not None
        queue = _make_queue(_FakeCollector(), db)
        task_id = await _create_pending_task(db)
        await db.repos.tasks.update_collection_task(task_id, "running")

        await _raise_private_error(queue, task_id, channel)

        task = await _get_task(db, task_id)
        assert task.status == "failed"
        assert queue._channel_private_error_counts[channel.id] == 1
        assert task_id not in queue._retry_pass

        # A generic failure registers in the retry pass and leaves the streak dict alone.
        task2 = await _create_pending_task(db)
        await db.repos.tasks.update_collection_task(task2, "running")
        await _raise_collection_error(queue, task2, channel, RuntimeError("flap"))
        assert task2 in queue._retry_pass
        assert task2 in queue._known_task_ids  # owned by the delayed requeue
    finally:
        if queue is not None:
            # The flap branch schedules a RETRY_PASS_DELAY_SEC delayed requeue timer.
            await queue._cancel_delayed_requeues()
        await db.close()


@pytest.mark.anyio
async def test_pre_dispatch_skips_tasks_of_inactive_channel(tmp_path):
    """A PENDING task of a deactivated channel is cancelled, not collected."""
    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    queue: CollectionQueue | None = None
    try:
        await _seed_channel(db)
        channel = (await db.get_channels())[0]
        assert channel.id is not None
        collector = _FakeCollector()
        queue = _make_queue(collector, db)

        task_id = await _create_pending_task(db)
        await db.set_channel_active(channel.id, False)

        assert await queue._ingest_pending_tasks() == 1
        await queue._run_worker()

        task = await _get_task(db, task_id)
        assert task.status == "cancelled"
        assert "деактивирован" in (task.note or "")
        assert collector.calls == []
    finally:
        if queue is not None:
            await queue.shutdown()
        await db.close()


@pytest.mark.anyio
async def test_db_side_cancel_stops_running_collection(tmp_path):
    """Cross-process cancel: a CANCELLED row in the DB must stop the running collect.

    Incident 07.10.26: the task row was flipped to cancelled by another process
    (CLI/DB), but the in-memory cancel_event lives inside the worker — so the
    collect kept pulling channel history until it drained. The supervisor now
    polls active tasks and arms their events.
    """
    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    queue: CollectionQueue | None = None
    try:
        await _seed_channel(db)
        channel = (await db.get_channels())[0]
        collector = _DbCancelAwareCollector()
        queue = _make_queue(collector, db)

        task_id = await queue.enqueue(channel)
        assert task_id is not None
        await wait_until(lambda: bool(collector.calls), timeout=10, interval=0.05)

        # What the CLI / another process does: cancel the DB row only — no
        # in-process queue.cancel_task(), so no in-memory event is armed yet.
        assert await db.cancel_collection_task(task_id, note="cross-process") is True

        await wait_until(lambda: collector.cancel_seen.is_set(), timeout=10, interval=0.05)
        # Статус в БД уже "cancelled" (записали сами выше); содержательная
        # проверка — cancel_seen: своп взвел in-memory event живого сбора.
    finally:
        if queue is not None:
            await queue.shutdown(grace_timeout=0.1)
        await db.close()


@pytest.mark.anyio
async def test_cancel_sweep_survives_stop_workers_and_new_work_revives_dispatch(tmp_path):
    """Хвостовое окно: _stop_workers не глушит своп отмены, а новая работа
    возобновляет штатный надзор (иначе enqueue навсегда теряется — регрессия,
    найденная ревью #1500)."""

    class _BlockThenServeCollector:
        """Первый сбор блокируется на cancel_event, второй завершается сразу."""

        def __init__(self):
            self.calls: list[int] = []
            self.first_cancel_seen = asyncio.Event()

        def collection_worker_count(self) -> int:
            return 1

        async def collect_single_channel(
            self, channel, *, full=False, progress_callback=None, force=False, cancel_event=None
        ):
            self.calls.append(channel.channel_id)
            if len(self.calls) == 1:
                assert cancel_event is not None
                await cancel_event.wait()
                self.first_cancel_seen.set()
                return 0
            return 5

        async def cancel(self):
            return None

        def get_collection_availability(self):
            return type(
                "Avail", (), {"state": "available", "retry_after_sec": None, "next_available_at_utc": None}
            )()

    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    queue: CollectionQueue | None = None
    try:
        await _seed_channel(db, channel_id=-3001)
        await _seed_channel(db, channel_id=-3002)
        channels = {c.channel_id: c for c in await db.get_channels()}
        collector = _BlockThenServeCollector()
        queue = _make_queue(collector, db)

        first_task = await queue.enqueue(channels[-3001])
        assert first_task is not None
        await wait_until(lambda: len(collector.calls) == 1, timeout=10, interval=0.05)

        # Нет клиентов: воркер выставил _stop_workers и вышел, а заблокированный
        # сбор жив с удерживаемым клиентом — надзор остаётся в хвостовом окне.
        queue._stop_workers = True

        # Чужой процесс отменяет живой сбор — хвостовой своп обязан взвести.
        assert await db.cancel_collection_task(first_task, note="cross-process") is True
        await wait_until(lambda: collector.first_cancel_seen.is_set(), timeout=10, interval=0.05)

        # Новая работа в хвостовом окне: надзор возобновляется штатно (сброс
        # _stop_workers), вторая задача собирается — не теряется навсегда.
        second_task = await queue.enqueue(channels[-3002])
        assert second_task is not None
        await wait_until(lambda: collector.calls.count(-3002) >= 1, timeout=10, interval=0.05)
        assert queue._stop_workers is False
    finally:
        if queue is not None:
            await queue.shutdown(grace_timeout=0.1)
        await db.close()
