"""A pass that a limit or a timeout cut short never ends as a completed task.

Two task surfaces, one rule (#2015, #2062): what was read is saved, the task
says why it stopped and when it continues, and it continues from the saved
place. Real collection queue, collector, stats handler and SQLite throughout;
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
from telethon_floodgate import (
    FloodCircuitBreaker,
    TelegramRateLimitedError,
    TelegramRateLimitGate,
    UsernameResolveRateLimitedError,
)

from tests.helpers import (
    AsyncIterMessages,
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
from tg_agent.models import Channel, ChannelStats, CollectionTask, CollectionTaskStatus, StatsAllTaskPayload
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
    db: Database, answer: Callable[[int], AsyncIterator], *, blocked: bool = False
) -> tuple[Collector, MagicMock, list[int]]:
    """A real Collector over a client whose stream answers by ``min_id``.

    ``answer(min_id)`` is the stream one request reads. Returns the collector,
    its pool and the ``min_id`` of every stream request — the record of where
    each pass started. ``blocked`` opens the pool's history breaker for the
    account first (#2004), so an idle reads as a blocked read.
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
    if blocked:
        breaker = FloodCircuitBreaker()
        for _ in range(3):
            breaker.record_flood("rpc:GetHistoryRequest", _ACCOUNT)
        pool._rate_limit_gate = TelegramRateLimitGate()
        pool._flood_breaker = breaker
    collector = Collector(
        pool, db, SchedulerConfig(delay_between_requests_sec=0, collection_stream_timeout_sec=0.05)
    )
    return collector, pool, requests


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
        # The reason names the timeout; the count is the last pass's own (2017
        # owns the sum across deferrals), everything the three saved is stored.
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
