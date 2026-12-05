"""#2104: a task a FloodWait deferred is not pushed back by the tasks that arrive after it.

Real ``:memory:`` db, the real ``UnifiedDispatcher`` loop, ``StatsTaskHandler``
and ``PipelineTaskHandler``. The collector's stats read alone is a stand-in: it
meets a FloodWait on the second channel, as a real account's wait does. Nothing
here reaches Telegram or a provider.
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
from typing import cast
from unittest.mock import MagicMock

from tg_agent.database import Database
from tg_agent.database.bundles import ChannelBundle, PipelineBundle
from tg_agent.models import (
    Channel,
    ChannelStats,
    CollectionTask,
    CollectionTaskStatus,
    CollectionTaskType,
    PipelineRunTaskPayload,
    StatsAllTaskPayload,
)
from tg_agent.services.unified_dispatcher import UnifiedDispatcher
from tg_agent.telegram.collector import AllStatsClientsFloodedError, Collector

_IDS = [-100321, -100322, -100323]
_FLOOD_WAIT_SEC = 68  # the pause of the issue
_NO_SUCH_PIPELINE = 424_242
_ARRIVALS_BEFORE_DEADLINE = 20
_ARRIVALS_AT_DEADLINE = 40  # the offline check of the issue: 40 of 40 went first
_SETTLE_SEC = 20.0  # a queue that stops turning fails the test instead of hanging it
_UNFINISHED = (CollectionTaskStatus.PENDING, CollectionTaskStatus.RUNNING)


class _FloodWaitOnSecondChannel:
    """The collector slice the stats handler reads.

    A real Collector answers through ``collect_channel_stats_unlocked``, so a
    FloodWait reaches the handler as itself. The first channel's refresh
    succeeds; the second raises ``AllStatsClientsFloodedError`` until
    :meth:`lift` — the account's wait is over.
    """

    def __init__(self) -> None:
        self.is_running = False
        self.delay_between_channels_sec = 0
        self.calls: list[int] = []
        self._lifted = False

    def lift(self) -> None:
        self._lifted = True

    async def collect_channel_stats_unlocked(self, channel: Channel) -> ChannelStats:
        self.calls.append(channel.channel_id)
        if not self._lifted and channel.channel_id == _IDS[1]:
            now = datetime.now(timezone.utc)
            raise AllStatsClientsFloodedError(
                retry_after_sec=_FLOOD_WAIT_SEC,
                next_available_at=now + timedelta(seconds=_FLOOD_WAIT_SEC),
            )
        return ChannelStats(channel_id=channel.channel_id, subscriber_count=1)


def _dispatcher(db: Database, collector: _FloodWaitOnSecondChannel) -> UnifiedDispatcher:
    """The worker's task queue over the real repositories and handlers.

    A pipeline run ends at "Pipeline id=N not found": no pipeline has that id,
    so the real handler completes the task without a search or a provider.
    """
    return UnifiedDispatcher(
        collector=cast(Collector, collector),
        channel_bundle=ChannelBundle.from_database(db),
        tasks_repo=db.repos.tasks,
        pipeline_bundle=PipelineBundle.from_database(db),
        search_engine=MagicMock(),
        db=db,
        poll_interval_sec=0.01,
    )


async def _stored(db: Database, task_id: int) -> CollectionTask:
    task = await db.get_collection_task(task_id)
    assert task is not None
    return task


async def _arrive(db: Database, count: int) -> list[int]:
    """``count`` pipeline runs arrive in the queue; returns their ids."""
    return [
        await db.repos.tasks.create_generic_task(
            CollectionTaskType.PIPELINE_RUN,
            payload=PipelineRunTaskPayload(pipeline_id=_NO_SUCH_PIPELINE),
        )
        for _ in range(count)
    ]


async def _wait_deferred(db: Database, task_id: int) -> CollectionTask:
    """The stats task once the queue deferred it: pending, with a retry time."""
    deadline = asyncio.get_running_loop().time() + _SETTLE_SEC
    while True:
        task = await _stored(db, task_id)
        if task.status == CollectionTaskStatus.PENDING and task.run_after is not None:
            return task
        assert asyncio.get_running_loop().time() < deadline, f"task #{task_id} never left {task.status}"
        await asyncio.sleep(0.01)


async def _wait_finished(db: Database, task_ids: list[int]) -> list[CollectionTask]:
    """The rows once none of them is pending or running any more."""
    deadline = asyncio.get_running_loop().time() + _SETTLE_SEC
    while True:
        tasks = await asyncio.gather(*(_stored(db, task_id) for task_id in task_ids))
        if all(task.status not in _UNFINISHED for task in tasks):
            return tasks
        assert asyncio.get_running_loop().time() < deadline, "the queue stopped turning"
        await asyncio.sleep(0.01)


async def test_due_stats_task_is_not_pushed_back_by_newer_tasks(db: Database):
    """A stats task a FloodWait deferred runs once its time has come, though
    newer tasks keep arriving — and not before.

    ``claim_next_due_generic_task`` sorted the rows without ``run_after`` ahead
    of any due date, so every arrival went first and the due retry waited as
    long as the stream lasted."""
    for channel_id in _IDS:
        await db.add_channel(Channel(channel_id=channel_id, title=f"stats {channel_id}"))
    stats_id = await db.create_stats_task(StatsAllTaskPayload(channel_ids=_IDS))
    collector = _FloodWaitOnSecondChannel()
    dispatcher = _dispatcher(db, collector)
    await dispatcher.start()
    try:
        deferred = await _wait_deferred(db, stats_id)
        assert deferred.run_after is not None and deferred.run_after > datetime.now(timezone.utc)

        # Before the deadline: new tasks are served, the deferred one is left alone.
        before = await _wait_finished(db, await _arrive(db, _ARRIVALS_BEFORE_DEADLINE))
        assert [task.status for task in before] == [CollectionTaskStatus.COMPLETED] * _ARRIVALS_BEFORE_DEADLINE
        task = await _stored(db, stats_id)
        assert task.status == CollectionTaskStatus.PENDING
        assert task.started_at is None
        assert task.run_after == deferred.run_after
        assert collector.calls == _IDS[:2]

        # The deadline passes while newer tasks are already waiting in the queue
        # — what a stream arriving faster than the queue drains leaves behind.
        # The time is moved in the row as the live triage did: the wait is 68 s.
        await dispatcher.stop()
        await db.repos.tasks.update_collection_task(
            stats_id,
            CollectionTaskStatus.PENDING,
            run_after=datetime.now(timezone.utc) - timedelta(seconds=1),
        )
        stream = await _arrive(db, _ARRIVALS_AT_DEADLINE)
        collector.lift()
        await dispatcher.start()
        await _wait_finished(db, [stats_id, *stream])

        stats = await _stored(db, stats_id)
        assert stats.started_at is not None
        ran_first = [
            task.id
            for task in await asyncio.gather(*(_stored(db, task_id) for task_id in stream))
            if task.started_at is not None and task.started_at < stats.started_at
        ]
        assert ran_first == [], (
            f"{len(ran_first)} of {_ARRIVALS_AT_DEADLINE} tasks that arrived after the stats task "
            f"ran before it although its run_after had passed"
        )
        # It is the same task, continued from the saved place: nothing is repeated.
        assert stats.status == CollectionTaskStatus.COMPLETED
        assert stats.error is None
        assert isinstance(stats.payload, StatsAllTaskPayload)
        assert stats.payload.channels_ok == len(_IDS)
        assert collector.calls == _IDS[:2] + _IDS[1:]
    finally:
        await dispatcher.stop()
