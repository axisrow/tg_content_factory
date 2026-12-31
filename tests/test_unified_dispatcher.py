"""Tests for UnifiedDispatcher."""

from __future__ import annotations

import asyncio
import os
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from tg_agent.models import (
    Channel,
    CollectionTask,
    CollectionTaskStatus,
    CollectionTaskType,
    ContentGenerateTaskPayload,
    ContentPublishTaskPayload,
    PipelineRunTaskPayload,
    SqStatsTaskPayload,
    StatsAllTaskPayload,
)
from tg_agent.services.unified_dispatcher import HANDLED_TYPES, UnifiedDispatcher
from tg_agent.utils.process_identity import process_start_identity


@pytest.fixture
def mock_collector():
    """Mock Collector."""
    collector = MagicMock()
    collector.is_running = False
    collector.delay_between_channels_sec = 0.1
    collector.collect_channel_stats = AsyncMock(return_value=MagicMock(subscriber_count=100))
    collector.get_stats_availability = AsyncMock(
        return_value=MagicMock(state="available", next_available_at_utc=None)
    )
    return collector


@pytest.fixture
def mock_channel_bundle():
    """Mock ChannelBundle."""
    bundle = MagicMock()
    bundle.get_by_channel_id = AsyncMock(
        return_value=Channel(channel_id=123, title="Test Channel")
    )
    return bundle


@pytest.fixture
def mock_tasks_repo():
    """Mock CollectionTasksRepository."""
    repo = MagicMock()
    repo.claim_next_due_generic_task = AsyncMock(return_value=None)
    repo.requeue_running_generic_tasks_on_startup = AsyncMock(return_value=0)
    repo.update_collection_task = AsyncMock()
    repo.update_collection_task_progress = AsyncMock()
    repo.persist_stats_progress = AsyncMock()
    repo.get_collection_task = AsyncMock()
    repo.create_stats_continuation_task = AsyncMock(return_value=999)
    repo.reschedule_stats_task = AsyncMock()
    repo.reset_collection_task_to_pending = AsyncMock()
    repo.fail_running_generic_tasks_on_startup = AsyncMock(return_value=0)
    return repo


@pytest.fixture
def mock_sq_bundle():
    """Mock SearchQueryBundle."""
    today = datetime.now(timezone.utc).date().isoformat()
    bundle = MagicMock()
    bundle.get_by_id = AsyncMock(
        return_value=MagicMock(query="test query", is_regex=False, track_stats=True)
    )
    bundle.get_fts_daily_stats_for_query = AsyncMock(
        return_value=[MagicMock(day=today, count=42)]
    )
    bundle.record_stat = AsyncMock()
    return bundle


@pytest.fixture
def mock_photo_task_service():
    """Mock PhotoTaskService."""
    service = MagicMock()
    service.run_due = AsyncMock(return_value=5)
    service.last_run_failed = 0  # a run with every item sent (#1969)
    service.last_run_deferred = 0
    service.last_run_settled = 0  # and no scheduled post found in the chat (#2330)
    return service


@pytest.fixture
def mock_photo_auto_upload_service():
    """Mock PhotoAutoUploadService."""
    service = MagicMock()
    service.run_due = AsyncMock(return_value=3)
    return service


@pytest.fixture
def dispatcher(
    mock_collector,
    mock_channel_bundle,
    mock_tasks_repo,
):
    """Basic UnifiedDispatcher instance."""
    return UnifiedDispatcher(
        mock_collector,
        mock_channel_bundle,
        mock_tasks_repo,
        poll_interval_sec=0.01,
        channel_timeout_sec=1.0,
    )


# === HANDLED_TYPES constant ===


def test_handled_types_contains_expected():
    """HANDLED_TYPES contains expected task types."""
    assert "stats_all" in HANDLED_TYPES
    assert "sq_stats" in HANDLED_TYPES
    assert "photo_due" in HANDLED_TYPES
    assert "photo_auto" in HANDLED_TYPES
    assert "pipeline_run" in HANDLED_TYPES
    assert "content_generate" in HANDLED_TYPES
    assert "content_publish" in HANDLED_TYPES


# === start/stop tests ===


@pytest.mark.anyio
async def test_start_creates_task(dispatcher):
    """start() creates background task."""
    await dispatcher.start()
    assert dispatcher._task is not None
    assert not dispatcher._task.done()
    await dispatcher.stop()


@pytest.mark.anyio
async def test_start_idempotent(dispatcher):
    """start() is idempotent - second call does nothing."""
    await dispatcher.start()
    task1 = dispatcher._task
    await dispatcher.start()
    assert dispatcher._task is task1
    await dispatcher.stop()


@pytest.mark.anyio
async def test_stop_cancels_task(dispatcher):
    """stop() cancels background task."""
    await dispatcher.start()
    await dispatcher.stop()
    assert dispatcher._task is None


@pytest.mark.anyio
async def test_stop_without_start(dispatcher):
    """stop() without start() does nothing."""
    await dispatcher.stop()  # Should not raise


@pytest.mark.anyio
async def test_start_requeues_interrupted_tasks(mock_collector, mock_channel_bundle, mock_tasks_repo):
    """start() requeues interrupted tasks on startup."""
    mock_tasks_repo.requeue_running_generic_tasks_on_startup.return_value = 3
    mock_tasks_repo.fail_running_generic_tasks_on_startup.return_value = 2

    dispatcher = UnifiedDispatcher(
        mock_collector,
        mock_channel_bundle,
        mock_tasks_repo,
        poll_interval_sec=0.01,
    )
    await dispatcher.start()
    await asyncio.sleep(0.05)
    await dispatcher.stop()

    mock_tasks_repo.requeue_running_generic_tasks_on_startup.assert_called_once()
    mock_tasks_repo.fail_running_generic_tasks_on_startup.assert_called_once()


_INTERRUPTED_ERROR = (
    "Task was interrupted by the worker stopping (restart or crash); "
    "not retried automatically because it may have external side effects"
)


@pytest.mark.anyio
async def test_start_fails_interrupted_side_effecting_tasks_with_what_happened(
    mock_collector, mock_channel_bundle, mock_tasks_repo
):
    """#2037: a task still RUNNING when this worker starts was left by the worker
    that stopped before it finished. The stored reason says so; it used to blame
    a database lock that never happened."""
    mock_tasks_repo.fail_running_generic_tasks_on_startup.return_value = 1

    dispatcher = UnifiedDispatcher(
        mock_collector,
        mock_channel_bundle,
        mock_tasks_repo,
        poll_interval_sec=0.01,
    )
    await dispatcher.start()
    await dispatcher.stop()

    call = mock_tasks_repo.fail_running_generic_tasks_on_startup.await_args
    assert call.kwargs["error"] == _INTERRUPTED_ERROR
    assert call.kwargs["note"] == "Not retried after the worker stopped"


@pytest.mark.anyio
async def test_worker_restart_on_the_same_db_fails_an_interrupted_export_with_the_real_reason(db, tmp_path, capsys):
    """#2037 end to end: the worker is killed mid-export, the next one starts on
    the same database, and `export telegram --with-media --wait` reports the reason with exit 1."""
    from tg_agent.cli.commands.export import _poll_export_task
    from tg_agent.models import ExportTaskPayload

    task_id = await db.repos.tasks.create_generic_task(
        CollectionTaskType.EXPORT, title="export", payload=ExportTaskPayload(channel_id=1, out_dir=str(tmp_path))
    )
    await db.repos.tasks.update_collection_task(task_id, CollectionTaskStatus.RUNNING)  # the row the killed worker left
    dispatcher = UnifiedDispatcher(MagicMock(), MagicMock(), db.repos.tasks, db=db, poll_interval_sec=0.01)
    await dispatcher.start()
    await dispatcher.stop()

    task = await db.repos.tasks.get_collection_task(task_id)
    assert task is not None and task.status == CollectionTaskStatus.FAILED
    assert task.error == _INTERRUPTED_ERROR
    assert task.note == "Not retried after the worker stopped"
    with pytest.raises(SystemExit) as exc:
        await _poll_export_task(db, task_id, timeout=1.0, interval=0.01)
    assert exc.value.code == 1
    assert f"Export task #{task_id} failed: {_INTERRUPTED_ERROR}" in capsys.readouterr().err


@pytest.mark.anyio
async def test_handle_stats_all_stops_after_cancelled_result(
    mock_collector,
    mock_channel_bundle,
    mock_tasks_repo,
):
    task = CollectionTask(
        id=55,
        channel_title="Stats",
        task_type=CollectionTaskType.STATS_ALL,
        status=CollectionTaskStatus.RUNNING,
        payload=StatsAllTaskPayload(channel_ids=[123]),
    )
    mock_collector.collect_channel_stats = AsyncMock(return_value=MagicMock(subscriber_count=100))
    mock_tasks_repo.get_collection_task = AsyncMock(
        side_effect=[
            CollectionTask(id=55, status=CollectionTaskStatus.RUNNING),
            CollectionTask(id=55, status=CollectionTaskStatus.CANCELLED),
        ]
    )

    dispatcher = UnifiedDispatcher(
        mock_collector,
        mock_channel_bundle,
        mock_tasks_repo,
        poll_interval_sec=0.01,
    )

    await dispatcher._handle_stats_all(task)

    mock_collector.collect_channel_stats.assert_awaited_once()
    mock_tasks_repo.persist_stats_progress.assert_not_called()
    mock_tasks_repo.reschedule_stats_task.assert_not_called()
    mock_tasks_repo.update_collection_task.assert_not_called()


# === _run_loop tests ===


@pytest.mark.anyio
async def test_run_loop_processes_task(mock_collector, mock_channel_bundle, mock_tasks_repo):
    """_run_loop processes available tasks."""
    task = CollectionTask(
        id=1,
        task_type=CollectionTaskType.STATS_ALL,
        status=CollectionTaskStatus.PENDING,
        payload=StatsAllTaskPayload(channel_ids=[], next_index=0),
    )
    mock_tasks_repo.claim_next_due_generic_task.side_effect = [task, None, None]

    dispatcher = UnifiedDispatcher(
        mock_collector,
        mock_channel_bundle,
        mock_tasks_repo,
        poll_interval_sec=0.01,
    )

    await dispatcher.start()
    await asyncio.sleep(0.1)
    await dispatcher.stop()

    assert mock_tasks_repo.claim_next_due_generic_task.call_count >= 2


@pytest.mark.anyio
async def test_run_loop_busy_does_not_log_loop_failure(
    mock_collector, mock_channel_bundle, mock_tasks_repo, caplog
):
    """A transient DatabaseBusyError must back off quietly, not be logged as a
    'loop failure' with a full traceback (it floods the log on every lock)."""
    import logging

    from tg_agent.database import DatabaseBusyError

    calls = [0]

    async def claim_side_effect(*args, **kwargs):
        calls[0] += 1
        if calls[0] == 1:
            raise DatabaseBusyError("Database is busy. Retry the request in a few seconds.")
        return None

    mock_tasks_repo.claim_next_due_generic_task.side_effect = claim_side_effect

    dispatcher = UnifiedDispatcher(
        mock_collector,
        mock_channel_bundle,
        mock_tasks_repo,
        poll_interval_sec=0.01,
    )

    with caplog.at_level(logging.WARNING):
        await dispatcher.start()
        await asyncio.sleep(0.1)
        await dispatcher.stop()

    assert [r for r in caplog.records if "loop failure" in r.message] == []
    busy = [r for r in caplog.records if "busy" in r.message.lower()]
    assert busy
    assert all(r.exc_info is None for r in busy)


@pytest.mark.anyio
async def test_run_loop_busy_after_claim_requeues_task(
    mock_collector, mock_channel_bundle, mock_tasks_repo, caplog
):
    """If a handler hits a transient DB lock after claiming a task, the task must
    return to pending so the next poll can retry it without a worker restart."""
    import logging

    from tg_agent.database import DatabaseBusyError

    task = CollectionTask(
        id=77,
        task_type=CollectionTaskType.STATS_ALL,
        status=CollectionTaskStatus.RUNNING,
        payload=StatsAllTaskPayload(channel_ids=[], next_index=0),
    )
    mock_tasks_repo.claim_next_due_generic_task.side_effect = [task, None, None]

    dispatcher = UnifiedDispatcher(
        mock_collector,
        mock_channel_bundle,
        mock_tasks_repo,
        poll_interval_sec=0.01,
    )
    dispatcher._dispatch = AsyncMock(  # type: ignore[method-assign]
        side_effect=DatabaseBusyError("Database is busy. Retry the request in a few seconds.")
    )

    with caplog.at_level(logging.WARNING):
        await dispatcher.start()
        await asyncio.sleep(0.1)
        await dispatcher.stop()

    mock_tasks_repo.reset_collection_task_to_pending.assert_awaited_once_with(
        77,
        note="Retry after transient database lock",
        expected_claim=task,
    )
    assert [r for r in caplog.records if "loop failure" in r.message] == []


@pytest.mark.anyio
async def test_run_loop_busy_after_side_effecting_task_marks_failed_without_requeue(
    mock_collector, mock_channel_bundle, mock_tasks_repo, caplog
):
    """Side-effecting task types must not be blindly retried after a DB lock."""
    import logging

    from tg_agent.database import DatabaseBusyError

    task = CollectionTask(
        id=88,
        task_type=CollectionTaskType.CONTENT_PUBLISH,
        status=CollectionTaskStatus.RUNNING,
        payload=ContentPublishTaskPayload(pipeline_id=None),
    )
    mock_tasks_repo.claim_next_due_generic_task.side_effect = [task, None, None]

    dispatcher = UnifiedDispatcher(
        mock_collector,
        mock_channel_bundle,
        mock_tasks_repo,
        poll_interval_sec=0.01,
    )
    dispatcher._dispatch = AsyncMock(  # type: ignore[method-assign]
        side_effect=DatabaseBusyError("Database is busy. Retry the request in a few seconds.")
    )

    with caplog.at_level(logging.WARNING):
        await dispatcher.start()
        await asyncio.sleep(0.1)
        await dispatcher.stop()

    mock_tasks_repo.reset_collection_task_to_pending.assert_not_awaited()
    mock_tasks_repo.update_collection_task.assert_any_await(
        88,
        CollectionTaskStatus.FAILED,
        error=(
            "Task hit a transient database lock after it started; not retried automatically "
            "because it may have external side effects"
        ),
        note="Not retried after transient database lock",
    )
    assert [r for r in caplog.records if "loop failure" in r.message] == []


# === _handle_stats_all tests ===


@pytest.mark.anyio
async def test_handle_stats_all_empty_channels(dispatcher, mock_tasks_repo):
    """_handle_stats_all completes immediately if next_index >= len(channel_ids)."""
    task = CollectionTask(
        id=1,
        task_type=CollectionTaskType.STATS_ALL,
        status=CollectionTaskStatus.RUNNING,
        payload=StatsAllTaskPayload(
            channel_ids=[123],
            next_index=1,  # Already past the end
        ),
    )

    await dispatcher._handle_stats_all(task)

    mock_tasks_repo.update_collection_task.assert_called_once()
    args, kwargs = mock_tasks_repo.update_collection_task.call_args
    assert args[0] == 1
    assert args[1] == CollectionTaskStatus.COMPLETED


@pytest.mark.anyio
async def test_handle_stats_all_no_task_id(dispatcher, mock_tasks_repo):
    """_handle_stats_all returns early if task.id is None."""
    task = CollectionTask(
        id=None,
        task_type=CollectionTaskType.STATS_ALL,
        status=CollectionTaskStatus.RUNNING,
        payload=StatsAllTaskPayload(channel_ids=[123], next_index=0),
    )

    await dispatcher._handle_stats_all(task)

    mock_tasks_repo.update_collection_task.assert_not_called()


@pytest.mark.anyio
async def test_handle_stats_all_invalid_payload(dispatcher, mock_tasks_repo):
    """_handle_stats_all fails if payload is wrong type."""
    task = CollectionTask(
        id=1,
        task_type=CollectionTaskType.STATS_ALL,
        status=CollectionTaskStatus.RUNNING,
        payload=SqStatsTaskPayload(sq_id=1),  # Wrong payload type
    )

    await dispatcher._handle_stats_all(task)

    mock_tasks_repo.update_collection_task.assert_called_once()
    args, kwargs = mock_tasks_repo.update_collection_task.call_args
    assert args[1] == CollectionTaskStatus.FAILED


@pytest.mark.anyio
async def test_handle_stats_all_processes_batch(
    mock_collector, mock_channel_bundle, mock_tasks_repo
):
    """_handle_stats_all processes a batch of channels."""
    task = CollectionTask(
        id=1,
        task_type=CollectionTaskType.STATS_ALL,
        status=CollectionTaskStatus.RUNNING,
        payload=StatsAllTaskPayload(
            channel_ids=[100, 101, 102],
            next_index=0,
        ),
    )

    dispatcher = UnifiedDispatcher(
        mock_collector,
        mock_channel_bundle,
        mock_tasks_repo,
        poll_interval_sec=0.01,
    )

    await dispatcher._handle_stats_all(task)

    # Should process all 3 channels, no continuation
    assert mock_collector.collect_channel_stats.call_count == 3


@pytest.mark.anyio
async def test_handle_stats_all_respects_worker_count(
    mock_collector, mock_channel_bundle, mock_tasks_repo
):
    """_handle_stats_all processes stats with bounded concurrency."""
    active = 0
    max_active = 0
    mock_collector.delay_between_channels_sec = 0

    async def collect(_channel):
        nonlocal active, max_active
        active += 1
        max_active = max(max_active, active)
        await asyncio.sleep(0.01)
        active -= 1
        return MagicMock(subscriber_count=100)

    mock_collector.collect_channel_stats = AsyncMock(side_effect=collect)
    task = CollectionTask(
        id=1,
        task_type=CollectionTaskType.STATS_ALL,
        status=CollectionTaskStatus.RUNNING,
        payload=StatsAllTaskPayload(channel_ids=[100, 101, 102, 103]),
    )

    dispatcher = UnifiedDispatcher(
        mock_collector,
        mock_channel_bundle,
        mock_tasks_repo,
        poll_interval_sec=0.01,
        config=cast("Any", SimpleNamespace(scheduler=SimpleNamespace(stats_all_worker_count=2))),
    )

    await dispatcher._handle_stats_all(task)

    assert max_active == 2


@pytest.mark.anyio
async def test_handle_stats_all_uses_available_stats_all_worker_count(
    mock_channel_bundle, mock_tasks_repo
):
    """Stats-all concurrency follows non-flooded available stats account count."""
    active = 0
    max_active = 0

    class Collector:
        is_running = False
        delay_between_channels_sec = 0

        async def available_stats_all_worker_count(self):
            return 1

        async def collect_channel_stats(self, _channel):
            nonlocal active, max_active
            active += 1
            max_active = max(max_active, active)
            await asyncio.sleep(0.01)
            active -= 1
            return MagicMock(subscriber_count=100)

        async def get_stats_availability(self):
            return MagicMock(state="available", next_available_at_utc=None)

    task = CollectionTask(
        id=1,
        task_type=CollectionTaskType.STATS_ALL,
        status=CollectionTaskStatus.RUNNING,
        payload=StatsAllTaskPayload(channel_ids=[100, 101, 102]),
    )

    dispatcher = UnifiedDispatcher(
        cast("Any", Collector()),  # the collector slice the stats handler reads
        mock_channel_bundle,
        mock_tasks_repo,
        poll_interval_sec=0.01,
        config=cast("Any", SimpleNamespace(scheduler=SimpleNamespace(stats_all_worker_count=3))),
    )

    await dispatcher._handle_stats_all(task)

    assert max_active == 1


@pytest.mark.anyio
async def test_handle_stats_all_reschedules_after_batch_limit(
    mock_collector, mock_channel_bundle, mock_tasks_repo
):
    """Stats-all processes only the configured batch and defers the rest."""
    mock_collector.delay_between_channels_sec = 0
    mock_collector.collect_channel_stats = AsyncMock(return_value=MagicMock(subscriber_count=100))
    mock_tasks_repo.get_collection_task = AsyncMock(return_value=None)
    task = CollectionTask(
        id=1,
        task_type=CollectionTaskType.STATS_ALL,
        status=CollectionTaskStatus.RUNNING,
        payload=StatsAllTaskPayload(channel_ids=[100, 101, 102]),
    )

    dispatcher = UnifiedDispatcher(
        mock_collector,
        mock_channel_bundle,
        mock_tasks_repo,
        poll_interval_sec=0.01,
        config=cast(
            "Any",
            SimpleNamespace(
                scheduler=SimpleNamespace(
                    stats_all_max_channels_per_run=2,
                    stats_all_cooldown_sec=600,
                    stats_all_worker_count=1,
                )
            ),
        ),
    )

    before = datetime.now(timezone.utc)
    await dispatcher._handle_stats_all(task)

    assert mock_collector.collect_channel_stats.await_count == 2
    mock_tasks_repo.reschedule_stats_task.assert_called_once()
    args, kwargs = mock_tasks_repo.reschedule_stats_task.call_args
    assert args[0] == 1
    assert kwargs["payload"].next_index == 2
    assert kwargs["payload"].channels_ok == 2
    assert kwargs["payload"].remaining_channel_ids == [102]
    assert kwargs["messages_collected"] == 2
    assert 590 <= (kwargs["run_after"] - before).total_seconds() <= 610
    mock_tasks_repo.update_collection_task.assert_not_called()


@pytest.mark.anyio
@pytest.mark.parametrize("cancel", [True, False], ids=["cancelled", "continues"])
async def test_stats_all_cancel_at_batch_reschedule(
    db, mock_collector, mock_channel_bundle, monkeypatch, cancel
):
    tasks = db.repos.tasks
    channel_ids = [100, 101, 102]
    mock_channel_bundle.get_by_channel_id.side_effect = lambda cid: Channel(channel_id=cid, title=str(cid))
    dispatcher = UnifiedDispatcher(
        mock_collector,
        mock_channel_bundle,
        tasks,
        config=cast("Any", SimpleNamespace(scheduler=SimpleNamespace(stats_all_max_channels_per_run=1))),
    )
    task_id = await tasks.create_stats_task(StatsAllTaskPayload(channel_ids=channel_ids))
    reschedule = tasks.reschedule_stats_task

    async def cancel_before_write(task_id, **kwargs):
        assert await tasks.cancel_collection_task(task_id)
        await reschedule(task_id, **kwargs)

    if cancel:
        monkeypatch.setattr(tasks, "reschedule_stats_task", cancel_before_write)

    # Poll beyond every batch cooldown without waiting for wall-clock deadlines.
    after_cooldown = datetime.now(timezone.utc) + timedelta(days=1)
    for _ in channel_ids:
        task = await tasks.claim_next_due_generic_task(after_cooldown, [CollectionTaskType.STATS_ALL.value])
        if task is None:
            break
        await dispatcher._handle_stats_all(task)

    final = await tasks.get_collection_task(task_id)
    expected_ids = channel_ids[:1] if cancel else channel_ids
    assert [call.args[0].channel_id for call in mock_collector.collect_channel_stats.await_args_list] == expected_ids
    assert final.status == (CollectionTaskStatus.CANCELLED if cancel else CollectionTaskStatus.COMPLETED)
    assert final.payload.remaining_channel_ids == (channel_ids[1:] if cancel else [])
    assert final.messages_collected == len(expected_ids)
    assert final.completed_at is not None


@pytest.mark.anyio
async def test_handle_stats_all_marks_collector_stats_running(
    mock_collector, mock_channel_bundle, mock_tasks_repo
):
    """Stats-all keeps collector status true while unlocked per-channel stats run."""
    seen_running: list[bool] = []
    mock_collector.delay_between_channels_sec = 0
    mock_collector._stats_all_running = False
    mock_collector.set_stats_all_running.side_effect = (
        lambda running: setattr(mock_collector, "_stats_all_running", running)
    )

    async def collect(_channel):
        seen_running.append(mock_collector._stats_all_running)
        return MagicMock(subscriber_count=100)

    mock_collector.collect_channel_stats = AsyncMock(side_effect=collect)
    task = CollectionTask(
        id=1,
        task_type=CollectionTaskType.STATS_ALL,
        status=CollectionTaskStatus.RUNNING,
        payload=StatsAllTaskPayload(channel_ids=[100]),
    )

    dispatcher = UnifiedDispatcher(
        mock_collector,
        mock_channel_bundle,
        mock_tasks_repo,
        poll_interval_sec=0.01,
    )

    await dispatcher._handle_stats_all(task)

    assert seen_running == [True]
    assert mock_collector._stats_all_running is False


@pytest.mark.anyio
async def test_handle_stats_all_channel_not_found(
    mock_collector, mock_channel_bundle, mock_tasks_repo
):
    """_handle_stats_all handles missing channel."""
    mock_channel_bundle.get_by_channel_id.return_value = None

    task = CollectionTask(
        id=1,
        task_type=CollectionTaskType.STATS_ALL,
        status=CollectionTaskStatus.RUNNING,
        payload=StatsAllTaskPayload(
            channel_ids=[999],
            next_index=0,
        ),
    )

    dispatcher = UnifiedDispatcher(
        mock_collector,
        mock_channel_bundle,
        mock_tasks_repo,
        poll_interval_sec=0.01,
    )

    await dispatcher._handle_stats_all(task)

    # Should complete without calling collect_channel_stats
    mock_collector.collect_channel_stats.assert_not_called()


@pytest.mark.anyio
async def test_handle_stats_all_timeout(
    mock_collector, mock_channel_bundle, mock_tasks_repo
):
    """_handle_stats_all handles timeout."""
    mock_collector.collect_channel_stats = AsyncMock(side_effect=asyncio.TimeoutError())

    task = CollectionTask(
        id=1,
        task_type=CollectionTaskType.STATS_ALL,
        status=CollectionTaskStatus.RUNNING,
        payload=StatsAllTaskPayload(
            channel_ids=[100],
            next_index=0,
        ),
    )

    dispatcher = UnifiedDispatcher(
        mock_collector,
        mock_channel_bundle,
        mock_tasks_repo,
        poll_interval_sec=0.01,
    )

    await dispatcher._handle_stats_all(task)

    # Should mark task completed with processed count
    mock_tasks_repo.update_collection_task.assert_called()
    args, kwargs = mock_tasks_repo.update_collection_task.call_args
    assert args[1] == CollectionTaskStatus.COMPLETED
    assert kwargs.get("messages_collected") == 1  # channel processed despite error


@pytest.mark.anyio
async def test_handle_stats_all_stats_unavailable(
    mock_collector, mock_channel_bundle, mock_tasks_repo
):
    """_handle_stats_all handles case when stats collection returns None."""
    mock_collector.collect_channel_stats = AsyncMock(return_value=None)
    mock_collector.get_stats_availability.return_value = MagicMock(
        state="no_clients",
        next_available_at_utc=None,
    )

    task = CollectionTask(
        id=1,
        task_type=CollectionTaskType.STATS_ALL,
        status=CollectionTaskStatus.RUNNING,
        payload=StatsAllTaskPayload(
            channel_ids=[100],
            next_index=0,
        ),
    )

    dispatcher = UnifiedDispatcher(
        mock_collector,
        mock_channel_bundle,
        mock_tasks_repo,
        poll_interval_sec=0.01,
    )

    await dispatcher._handle_stats_all(task)

    mock_tasks_repo.update_collection_task.assert_called()
    args, kwargs = mock_tasks_repo.update_collection_task.call_args
    assert args[1] == CollectionTaskStatus.FAILED


@pytest.mark.anyio
async def test_handle_stats_all_flood_wait_reschedules_same_task(
    mock_collector, mock_channel_bundle, mock_tasks_repo
):
    """_handle_stats_all reschedules same task when all clients flooded."""
    mock_collector.collect_channel_stats = AsyncMock(return_value=None)
    flood_time = datetime.now(timezone.utc)
    mock_collector.get_stats_availability.return_value = MagicMock(
        state="all_flooded",
        next_available_at_utc=flood_time,
    )

    task = CollectionTask(
        id=1,
        task_type=CollectionTaskType.STATS_ALL,
        status=CollectionTaskStatus.RUNNING,
        payload=StatsAllTaskPayload(
            channel_ids=[100],
            next_index=0,
        ),
    )

    dispatcher = UnifiedDispatcher(
        mock_collector,
        mock_channel_bundle,
        mock_tasks_repo,
        poll_interval_sec=0.01,
    )

    await dispatcher._handle_stats_all(task)

    # Should reschedule same task (not create a new one)
    mock_tasks_repo.reschedule_stats_task.assert_called_once()
    call_kwargs = mock_tasks_repo.reschedule_stats_task.call_args
    assert call_kwargs[0][0] == 1  # task_id
    assert call_kwargs[1]["payload"].next_index == 0
    assert call_kwargs[1]["run_after"] == flood_time
    mock_tasks_repo.create_stats_continuation_task.assert_not_called()


# === _handle_sq_stats tests ===


@pytest.mark.anyio
async def test_handle_sq_stats_success(dispatcher, mock_tasks_repo, mock_sq_bundle):
    """_handle_sq_stats records stats successfully."""
    dispatcher._sq_bundle = mock_sq_bundle

    task = CollectionTask(
        id=1,
        task_type=CollectionTaskType.SQ_STATS,
        status=CollectionTaskStatus.RUNNING,
        payload=SqStatsTaskPayload(sq_id=7),
    )

    await dispatcher._handle_sq_stats(task)

    mock_sq_bundle.record_stat.assert_called_once_with(7, 42)
    mock_tasks_repo.update_collection_task.assert_called()
    args, kwargs = mock_tasks_repo.update_collection_task.call_args
    assert args[1] == CollectionTaskStatus.COMPLETED


@pytest.mark.anyio
async def test_handle_sq_stats_no_bundle(dispatcher, mock_tasks_repo):
    """_handle_sq_stats completes with note when no bundle configured."""
    dispatcher._sq_bundle = None

    task = CollectionTask(
        id=1,
        task_type=CollectionTaskType.SQ_STATS,
        status=CollectionTaskStatus.RUNNING,
        payload=SqStatsTaskPayload(sq_id=7),
    )

    await dispatcher._handle_sq_stats(task)

    mock_tasks_repo.update_collection_task.assert_called()
    args, kwargs = mock_tasks_repo.update_collection_task.call_args
    assert args[1] == CollectionTaskStatus.COMPLETED
    assert "note" in kwargs


@pytest.mark.anyio
async def test_handle_sq_stats_invalid_payload(dispatcher, mock_tasks_repo):
    """_handle_sq_stats fails with invalid payload."""
    dispatcher._sq_bundle = MagicMock()

    task = CollectionTask(
        id=1,
        task_type=CollectionTaskType.SQ_STATS,
        status=CollectionTaskStatus.RUNNING,
        payload=StatsAllTaskPayload(channel_ids=[], next_index=0),  # Wrong type
    )

    await dispatcher._handle_sq_stats(task)

    mock_tasks_repo.update_collection_task.assert_called()
    args, kwargs = mock_tasks_repo.update_collection_task.call_args
    assert args[1] == CollectionTaskStatus.FAILED


@pytest.mark.anyio
async def test_handle_sq_stats_query_not_found(dispatcher, mock_tasks_repo, mock_sq_bundle):
    """_handle_sq_stats completes when query not found."""
    dispatcher._sq_bundle = mock_sq_bundle
    mock_sq_bundle.get_by_id.return_value = None

    task = CollectionTask(
        id=1,
        task_type=CollectionTaskType.SQ_STATS,
        status=CollectionTaskStatus.RUNNING,
        payload=SqStatsTaskPayload(sq_id=999),
    )

    await dispatcher._handle_sq_stats(task)

    mock_tasks_repo.update_collection_task.assert_called()
    args, kwargs = mock_tasks_repo.update_collection_task.call_args
    assert args[1] == CollectionTaskStatus.COMPLETED


@pytest.mark.anyio
async def test_handle_sq_stats_exception(dispatcher, mock_tasks_repo, mock_sq_bundle):
    """_handle_sq_stats handles exceptions."""
    dispatcher._sq_bundle = mock_sq_bundle
    mock_sq_bundle.get_fts_daily_stats_for_query.side_effect = Exception("DB error")

    task = CollectionTask(
        id=1,
        task_type=CollectionTaskType.SQ_STATS,
        status=CollectionTaskStatus.RUNNING,
        payload=SqStatsTaskPayload(sq_id=7),
    )

    await dispatcher._handle_sq_stats(task)

    mock_tasks_repo.update_collection_task.assert_called()
    args, kwargs = mock_tasks_repo.update_collection_task.call_args
    assert args[1] == CollectionTaskStatus.FAILED


# === _handle_photo_due tests ===


@pytest.mark.anyio
async def test_handle_photo_due_success(dispatcher, mock_tasks_repo, mock_photo_task_service):
    """_handle_photo_due processes due photos."""
    dispatcher._photo_task_service = mock_photo_task_service

    task = CollectionTask(
        id=1,
        task_type=CollectionTaskType.PHOTO_DUE,
        status=CollectionTaskStatus.RUNNING,
        payload=None,
    )

    await dispatcher._handle_photo_due(task)

    mock_photo_task_service.run_due.assert_called_once()
    mock_tasks_repo.update_collection_task.assert_called()
    args, kwargs = mock_tasks_repo.update_collection_task.call_args
    assert args[1] == CollectionTaskStatus.COMPLETED
    assert kwargs.get("messages_collected") == 5


@pytest.mark.anyio
async def test_handle_photo_due_no_service(dispatcher, mock_tasks_repo):
    """_handle_photo_due fails when no service configured (was COMPLETED silently)."""
    dispatcher._photo_task_service = None

    task = CollectionTask(
        id=1,
        task_type=CollectionTaskType.PHOTO_DUE,
        status=CollectionTaskStatus.RUNNING,
        payload=None,
    )

    await dispatcher._handle_photo_due(task)

    mock_tasks_repo.update_collection_task.assert_called()
    args, kwargs = mock_tasks_repo.update_collection_task.call_args
    assert args[1] == CollectionTaskStatus.FAILED


@pytest.mark.anyio
async def test_handle_photo_due_exception(dispatcher, mock_tasks_repo, mock_photo_task_service):
    """_handle_photo_due handles exceptions."""
    dispatcher._photo_task_service = mock_photo_task_service
    mock_photo_task_service.run_due.side_effect = Exception("Photo error")

    task = CollectionTask(
        id=1,
        task_type=CollectionTaskType.PHOTO_DUE,
        status=CollectionTaskStatus.RUNNING,
        payload=None,
    )

    await dispatcher._handle_photo_due(task)

    mock_tasks_repo.update_collection_task.assert_called()
    args, kwargs = mock_tasks_repo.update_collection_task.call_args
    assert args[1] == CollectionTaskStatus.FAILED


# === _handle_photo_auto tests ===


@pytest.mark.anyio
async def test_handle_photo_auto_success(dispatcher, mock_tasks_repo, mock_photo_auto_upload_service):
    """_handle_photo_auto processes auto jobs."""
    dispatcher._photo_auto_upload_service = mock_photo_auto_upload_service

    task = CollectionTask(
        id=1,
        task_type=CollectionTaskType.PHOTO_AUTO,
        status=CollectionTaskStatus.RUNNING,
        payload=None,
    )

    await dispatcher._handle_photo_auto(task)

    mock_photo_auto_upload_service.run_due.assert_called_once()
    mock_tasks_repo.update_collection_task.assert_called()
    args, kwargs = mock_tasks_repo.update_collection_task.call_args
    assert args[1] == CollectionTaskStatus.COMPLETED
    assert kwargs.get("messages_collected") == 3


@pytest.mark.anyio
async def test_handle_photo_auto_no_service(dispatcher, mock_tasks_repo):
    """_handle_photo_auto fails when no service configured (was COMPLETED silently)."""
    dispatcher._photo_auto_upload_service = None

    task = CollectionTask(
        id=1,
        task_type=CollectionTaskType.PHOTO_AUTO,
        status=CollectionTaskStatus.RUNNING,
        payload=None,
    )

    await dispatcher._handle_photo_auto(task)

    mock_tasks_repo.update_collection_task.assert_called()
    args, kwargs = mock_tasks_repo.update_collection_task.call_args
    assert args[1] == CollectionTaskStatus.FAILED


# === _handle_pipeline_run tests ===


@pytest.mark.anyio
async def test_handle_pipeline_run_invalid_payload(dispatcher, mock_tasks_repo):
    """_handle_pipeline_run fails with invalid payload."""
    dispatcher._pipeline_bundle = MagicMock()
    dispatcher._search_engine = MagicMock()
    dispatcher._db = MagicMock()

    task = CollectionTask(
        id=1,
        task_type=CollectionTaskType.PIPELINE_RUN,
        status=CollectionTaskStatus.RUNNING,
        payload=SqStatsTaskPayload(sq_id=1),  # Wrong type
    )

    await dispatcher._handle_pipeline_run(task)

    mock_tasks_repo.update_collection_task.assert_called()
    args, kwargs = mock_tasks_repo.update_collection_task.call_args
    assert args[1] == CollectionTaskStatus.FAILED
    assert "Invalid PIPELINE_RUN payload" in kwargs.get("error", "")


@pytest.mark.anyio
async def test_handle_pipeline_run_missing_deps(dispatcher, mock_tasks_repo):
    """_handle_pipeline_run fails when dependencies not configured."""
    dispatcher._pipeline_bundle = None
    dispatcher._search_engine = None
    dispatcher._db = None

    task = CollectionTask(
        id=1,
        task_type=CollectionTaskType.PIPELINE_RUN,
        status=CollectionTaskStatus.RUNNING,
        payload=PipelineRunTaskPayload(pipeline_id=1),
    )

    await dispatcher._handle_pipeline_run(task)

    mock_tasks_repo.update_collection_task.assert_called()
    args, kwargs = mock_tasks_repo.update_collection_task.call_args
    assert args[1] == CollectionTaskStatus.FAILED
    assert "environment not configured" in kwargs.get("error", "")


# === _dispatch tests ===


@pytest.mark.anyio
async def test_dispatch_unknown_type(dispatcher, mock_tasks_repo):
    """_dispatch fails for unknown task type."""
    task = CollectionTask(
        id=1,
        task_type=CollectionTaskType.CHANNEL_COLLECT,  # Not in HANDLED_TYPES
        status=CollectionTaskStatus.RUNNING,
        payload=None,
    )

    await dispatcher._dispatch(task)

    mock_tasks_repo.update_collection_task.assert_called()
    args, kwargs = mock_tasks_repo.update_collection_task.call_args
    assert args[1] == CollectionTaskStatus.FAILED
    assert "Unknown task type" in kwargs.get("error", "")


# === Error recovery tests ===


@pytest.mark.anyio
async def test_run_loop_handles_exception(
    mock_collector, mock_channel_bundle, mock_tasks_repo
):
    """_run_loop handles exceptions and continues."""
    task = CollectionTask(
        id=1,
        task_type=CollectionTaskType.STATS_ALL,
        status=CollectionTaskStatus.RUNNING,
        payload=StatsAllTaskPayload(channel_ids=[123], next_index=0),
    )

    call_count = [0]

    async def claim_side_effect(*args, **kwargs):
        call_count[0] += 1
        if call_count[0] == 1:
            raise Exception("DB connection lost")
        if call_count[0] == 2:
            return task
        return None

    mock_tasks_repo.claim_next_due_generic_task.side_effect = claim_side_effect
    mock_tasks_repo.get_collection_task.return_value = None  # No task to mark as failed

    dispatcher = UnifiedDispatcher(
        mock_collector,
        mock_channel_bundle,
        mock_tasks_repo,
        poll_interval_sec=0.01,
    )

    await dispatcher.start()
    await asyncio.sleep(0.1)
    await dispatcher.stop()

    # Should have recovered from exception and continued
    assert mock_tasks_repo.claim_next_due_generic_task.call_count >= 2


# === _handle_pipeline_run extended tests ===


@pytest.mark.anyio
async def test_handle_pipeline_run_success_with_mocked_services(
    dispatcher, mock_tasks_repo
):
    """_handle_pipeline_run succeeds with mocked services."""
    from unittest.mock import MagicMock, patch

    mock_pipeline_bundle = MagicMock()
    mock_pipeline = MagicMock()
    mock_pipeline.id = 1
    mock_pipeline.llm_model = "gpt-4"
    mock_pipeline.pipeline_json = None
    mock_pipeline_bundle.get_by_id = AsyncMock(return_value=mock_pipeline)

    mock_search_engine = MagicMock()
    mock_db = MagicMock()

    dispatcher._pipeline_bundle = mock_pipeline_bundle
    dispatcher._search_engine = mock_search_engine
    dispatcher._db = mock_db
    dispatcher._notifier = None

    task = CollectionTask(
        id=1,
        task_type=CollectionTaskType.PIPELINE_RUN,
        status=CollectionTaskStatus.RUNNING,
        payload=PipelineRunTaskPayload(pipeline_id=1),
    )

    mock_run = MagicMock()
    mock_run.id = 42
    mock_run.metadata = {}

    with patch(
        "tg_agent.services.content_generation_service.ContentGenerationService"
    ) as mock_gen_service:
        mock_gen_instance = MagicMock()
        mock_gen_instance.generate = AsyncMock(return_value=mock_run)
        mock_gen_service.return_value = mock_gen_instance

        await dispatcher._handle_pipeline_run(task)

    mock_tasks_repo.update_collection_task.assert_called()
    args, kwargs = mock_tasks_repo.update_collection_task.call_args
    assert args[1] == CollectionTaskStatus.COMPLETED


@pytest.mark.anyio
async def test_handle_pipeline_run_pipeline_not_found(dispatcher, mock_tasks_repo):
    """_handle_pipeline_run completes when pipeline not found."""
    mock_pipeline_bundle = MagicMock()
    mock_pipeline_bundle.get_by_id = AsyncMock(return_value=None)

    dispatcher._pipeline_bundle = mock_pipeline_bundle
    dispatcher._search_engine = MagicMock()
    dispatcher._db = MagicMock()

    task = CollectionTask(
        id=1,
        task_type=CollectionTaskType.PIPELINE_RUN,
        status=CollectionTaskStatus.RUNNING,
        payload=PipelineRunTaskPayload(pipeline_id=999),
    )

    await dispatcher._handle_pipeline_run(task)

    mock_tasks_repo.update_collection_task.assert_called()
    args, kwargs = mock_tasks_repo.update_collection_task.call_args
    assert args[1] == CollectionTaskStatus.COMPLETED
    assert "not found" in kwargs.get("note", "")


@pytest.mark.anyio
async def test_handle_pipeline_run_generation_exception(dispatcher, mock_tasks_repo):
    """_handle_pipeline_run handles generation errors."""
    from unittest.mock import patch

    mock_pipeline_bundle = MagicMock()
    mock_pipeline = MagicMock()
    mock_pipeline.id = 1
    mock_pipeline.llm_model = "gpt-4"
    mock_pipeline.pipeline_json = None
    mock_pipeline_bundle.get_by_id = AsyncMock(return_value=mock_pipeline)

    mock_db = MagicMock()
    mock_db.repos.generation_runs.set_status = AsyncMock()

    dispatcher._pipeline_bundle = mock_pipeline_bundle
    dispatcher._search_engine = MagicMock()
    dispatcher._db = mock_db

    task = CollectionTask(
        id=1,
        task_type=CollectionTaskType.PIPELINE_RUN,
        status=CollectionTaskStatus.RUNNING,
        payload=PipelineRunTaskPayload(pipeline_id=1),
    )

    with patch(
        "tg_agent.services.content_generation_service.ContentGenerationService"
    ) as mock_gen_service:
        mock_gen_instance = MagicMock()
        mock_gen_instance.generate = AsyncMock(side_effect=RuntimeError("LLM error"))
        mock_gen_service.return_value = mock_gen_instance

        await dispatcher._handle_pipeline_run(task)

    mock_tasks_repo.update_collection_task.assert_called()
    args, kwargs = mock_tasks_repo.update_collection_task.call_args
    assert args[1] == CollectionTaskStatus.FAILED
    assert "LLM error" in kwargs.get("error", "")


# === _handle_content_generate tests ===


@pytest.mark.anyio
async def test_handle_content_generate_with_auto_publish(dispatcher, mock_tasks_repo):
    """_handle_content_generate publishes automatically when mode is AUTO."""
    from unittest.mock import patch

    from tg_agent.models import ContentPipeline, PipelinePublishMode

    mock_pipeline = MagicMock(spec=ContentPipeline)
    mock_pipeline.id = 1
    mock_pipeline.llm_model = "gpt-4"
    mock_pipeline.publish_mode = PipelinePublishMode.AUTO
    mock_pipeline.pipeline_json = None
    # pydantic fields are not readable off a spec mock — set the active flag
    # the handler vetoes on explicitly (#2229).
    mock_pipeline.is_active = True

    mock_pipeline_bundle = MagicMock()
    mock_pipeline_bundle.get_by_id = AsyncMock(return_value=mock_pipeline)

    mock_db = MagicMock()
    mock_db.repos.generation_runs.set_status = AsyncMock()

    dispatcher._pipeline_bundle = mock_pipeline_bundle
    dispatcher._search_engine = MagicMock()
    dispatcher._db = mock_db

    task = CollectionTask(
        id=1,
        task_type=CollectionTaskType.CONTENT_GENERATE,
        status=CollectionTaskStatus.RUNNING,
        payload=ContentGenerateTaskPayload(pipeline_id=1),
    )

    mock_run = MagicMock()
    mock_run.id = 42

    with (
        patch(
            "tg_agent.services.content_generation_service.ContentGenerationService"
        ) as mock_gen_service,
        patch("tg_agent.services.publish_service.PublishService") as mock_publish_service,
    ):
        mock_gen_instance = MagicMock()
        mock_gen_instance.generate = AsyncMock(return_value=mock_run)
        mock_gen_service.return_value = mock_gen_instance

        mock_publish_instance = MagicMock()
        mock_publish_instance.publish_run = AsyncMock(
            return_value=[MagicMock(success=True)]
        )
        mock_publish_service.return_value = mock_publish_instance

        await dispatcher._handle_content_generate(task)

    mock_tasks_repo.update_collection_task.assert_called()
    args, kwargs = mock_tasks_repo.update_collection_task.call_args
    assert args[1] == CollectionTaskStatus.COMPLETED


@pytest.mark.anyio
async def test_handle_content_generate_without_auto_publish(
    dispatcher, mock_tasks_repo
):
    """_handle_content_generate does not publish when mode is not AUTO."""
    from unittest.mock import patch

    from tg_agent.models import ContentPipeline, PipelinePublishMode

    mock_pipeline = MagicMock(spec=ContentPipeline)
    mock_pipeline.id = 1
    mock_pipeline.llm_model = "gpt-4"
    mock_pipeline.publish_mode = PipelinePublishMode.MODERATED
    mock_pipeline.pipeline_json = None
    mock_pipeline.is_active = True

    mock_pipeline_bundle = MagicMock()
    mock_pipeline_bundle.get_by_id = AsyncMock(return_value=mock_pipeline)

    mock_db = MagicMock()

    dispatcher._pipeline_bundle = mock_pipeline_bundle
    dispatcher._search_engine = MagicMock()
    dispatcher._db = mock_db

    task = CollectionTask(
        id=1,
        task_type=CollectionTaskType.CONTENT_GENERATE,
        status=CollectionTaskStatus.RUNNING,
        payload=ContentGenerateTaskPayload(pipeline_id=1),
    )

    mock_run = MagicMock()
    mock_run.id = 42

    with patch(
        "tg_agent.services.content_generation_service.ContentGenerationService"
    ) as mock_gen_service:
        mock_gen_instance = MagicMock()
        mock_gen_instance.generate = AsyncMock(return_value=mock_run)
        mock_gen_service.return_value = mock_gen_instance

        await dispatcher._handle_content_generate(task)

    mock_tasks_repo.update_collection_task.assert_called()
    args, kwargs = mock_tasks_repo.update_collection_task.call_args
    assert args[1] == CollectionTaskStatus.COMPLETED
    assert kwargs.get("messages_collected") == 1


@pytest.mark.anyio
async def test_handle_content_generate_pipeline_not_found(
    dispatcher, mock_tasks_repo
):
    """_handle_content_generate completes when pipeline not found."""
    mock_pipeline_bundle = MagicMock()
    mock_pipeline_bundle.get_by_id = AsyncMock(return_value=None)

    dispatcher._pipeline_bundle = mock_pipeline_bundle
    dispatcher._search_engine = MagicMock()
    dispatcher._db = MagicMock()

    task = CollectionTask(
        id=1,
        task_type=CollectionTaskType.CONTENT_GENERATE,
        status=CollectionTaskStatus.RUNNING,
        payload=ContentGenerateTaskPayload(pipeline_id=999),
    )

    await dispatcher._handle_content_generate(task)

    mock_tasks_repo.update_collection_task.assert_called()
    args, kwargs = mock_tasks_repo.update_collection_task.call_args
    assert args[1] == CollectionTaskStatus.COMPLETED
    assert "not found" in kwargs.get("note", "")


@pytest.mark.anyio
async def test_handle_content_generate_exception(dispatcher, mock_tasks_repo):
    """_handle_content_generate handles exceptions."""
    from unittest.mock import patch

    mock_pipeline_bundle = MagicMock()
    mock_pipeline = MagicMock()
    mock_pipeline.id = 1
    mock_pipeline.llm_model = "gpt-4"
    mock_pipeline_bundle.get_by_id = AsyncMock(return_value=mock_pipeline)

    dispatcher._pipeline_bundle = mock_pipeline_bundle
    dispatcher._search_engine = MagicMock()
    dispatcher._db = MagicMock()

    task = CollectionTask(
        id=1,
        task_type=CollectionTaskType.CONTENT_GENERATE,
        status=CollectionTaskStatus.RUNNING,
        payload=ContentGenerateTaskPayload(pipeline_id=1),
    )

    with patch(
        "tg_agent.services.content_generation_service.ContentGenerationService"
    ) as mock_gen_service:
        mock_gen_service.side_effect = RuntimeError("Generation failed")

        await dispatcher._handle_content_generate(task)

    mock_tasks_repo.update_collection_task.assert_called()
    args, kwargs = mock_tasks_repo.update_collection_task.call_args
    assert args[1] == CollectionTaskStatus.FAILED


# === _handle_content_publish tests ===


@pytest.mark.anyio
async def test_handle_content_publish_no_approved_runs(dispatcher, mock_tasks_repo):
    """_handle_content_publish completes when no approved runs."""
    mock_db = MagicMock()

    async def mock_execute(query, params=()):
        result = MagicMock()
        result.fetchall = AsyncMock(return_value=[])
        return result

    mock_db.execute = mock_execute

    dispatcher._db = mock_db
    dispatcher._pipeline_bundle = MagicMock()
    dispatcher._client_pool = MagicMock()

    task = CollectionTask(
        id=1,
        task_type=CollectionTaskType.CONTENT_PUBLISH,
        status=CollectionTaskStatus.RUNNING,
        payload=ContentPublishTaskPayload(pipeline_id=None),
    )

    await dispatcher._handle_content_publish(task)

    mock_tasks_repo.update_collection_task.assert_called()
    args, kwargs = mock_tasks_repo.update_collection_task.call_args
    assert args[1] == CollectionTaskStatus.COMPLETED
    assert "No approved runs" in kwargs.get("note", "")


@pytest.mark.anyio
async def test_handle_content_publish_success(dispatcher, mock_tasks_repo):
    """_handle_content_publish publishes approved runs."""
    from unittest.mock import patch

    mock_db = MagicMock()

    _mock_row_data = {
        "id": 1,
        "pipeline_id": 1,
        "status": "completed",
        "moderation_status": "approved",
        "generated_text": "test",
        "created_at": None,
        "published_at": None,
    }
    mock_row = MagicMock()
    mock_row.keys = MagicMock(return_value=list(_mock_row_data.keys()))
    mock_row.__getitem__ = lambda self, key: _mock_row_data[key]

    async def mock_execute(query, params=()):
        result = MagicMock()
        result.fetchall = AsyncMock(return_value=[mock_row])
        return result

    mock_db.execute = mock_execute

    mock_pipeline = MagicMock()
    mock_pipeline.id = 1

    mock_pipeline_bundle = MagicMock()
    mock_pipeline_bundle.get_by_id = AsyncMock(return_value=mock_pipeline)

    dispatcher._db = mock_db
    dispatcher._pipeline_bundle = mock_pipeline_bundle
    dispatcher._client_pool = MagicMock()

    task = CollectionTask(
        id=1,
        task_type=CollectionTaskType.CONTENT_PUBLISH,
        status=CollectionTaskStatus.RUNNING,
        payload=ContentPublishTaskPayload(pipeline_id=None),
    )

    with patch("tg_agent.services.publish_service.PublishService") as mock_publish_service:
        mock_publish_instance = MagicMock()
        mock_publish_instance.publish_run = AsyncMock(
            return_value=[MagicMock(success=True)]
        )
        mock_publish_service.return_value = mock_publish_instance

        with patch(
            "tg_agent.database.repositories.generation_runs.GenerationRunsRepository"
        ) as mock_repo:
            mock_repo._to_generation_run = staticmethod(
                lambda row: MagicMock(
                    id=1,
                    pipeline_id=1,
                    status="completed",
                    moderation_status="approved",
                    generated_text="test content",
                )
            )

            await dispatcher._handle_content_publish(task)

    mock_tasks_repo.update_collection_task.assert_called()


# === _handle_stats_all extended edge cases ===


@pytest.mark.anyio
async def test_handle_stats_all_timeout_waiting_for_collector(
    mock_collector, mock_channel_bundle, mock_tasks_repo
):
    """_handle_stats_all fails when waiting too long for collector."""
    mock_collector.is_running = True  # Collector always running

    task = CollectionTask(
        id=1,
        task_type=CollectionTaskType.STATS_ALL,
        status=CollectionTaskStatus.RUNNING,
        payload=StatsAllTaskPayload(
            channel_ids=[100],
            next_index=0,
        ),
    )

    dispatcher = UnifiedDispatcher(
        mock_collector,
        mock_channel_bundle,
        mock_tasks_repo,
        poll_interval_sec=0.01,
        channel_timeout_sec=0.05,  # Very short timeout
    )

    await dispatcher._handle_stats_all(task)

    mock_tasks_repo.update_collection_task.assert_called()
    args, kwargs = mock_tasks_repo.update_collection_task.call_args
    assert args[1] == CollectionTaskStatus.FAILED
    assert "Timed out" in kwargs.get("error", "")


@pytest.mark.anyio
async def test_handle_stats_all_exception_during_stats(
    mock_collector, mock_channel_bundle, mock_tasks_repo
):
    """_handle_stats_all handles exceptions during stats collection."""
    mock_collector.collect_channel_stats = AsyncMock(
        side_effect=RuntimeError("Network error")
    )

    task = CollectionTask(
        id=1,
        task_type=CollectionTaskType.STATS_ALL,
        status=CollectionTaskStatus.RUNNING,
        payload=StatsAllTaskPayload(
            channel_ids=[100],
            next_index=0,
        ),
    )

    dispatcher = UnifiedDispatcher(
        mock_collector,
        mock_channel_bundle,
        mock_tasks_repo,
        poll_interval_sec=0.01,
    )

    await dispatcher._handle_stats_all(task)

    # Should mark completed with processed count despite error
    mock_tasks_repo.update_collection_task.assert_called()
    args, kwargs = mock_tasks_repo.update_collection_task.call_args
    assert args[1] == CollectionTaskStatus.COMPLETED
    assert kwargs.get("messages_collected") == 1  # channel processed despite error


# === _run_loop extended exception recovery tests ===


@pytest.mark.anyio
async def test_run_loop_marks_task_failed_on_unexpected_exception(
    mock_collector, mock_channel_bundle, mock_tasks_repo
):
    """_run_loop marks task as failed when exception occurs during processing."""
    task = CollectionTask(
        id=1,
        task_type=CollectionTaskType.STATS_ALL,
        status=CollectionTaskStatus.RUNNING,
        payload=StatsAllTaskPayload(channel_ids=[123], next_index=0),
    )

    call_count = [0]

    async def claim_side_effect(*args, **kwargs):
        call_count[0] += 1
        if call_count[0] == 1:
            return task
        return None

    # Make _handle_stats_all throw an exception
    mock_collector.collect_channel_stats = AsyncMock(
        side_effect=RuntimeError("Unexpected error")
    )
    mock_collector.get_stats_availability = AsyncMock(
        return_value=MagicMock(state="available", next_available_at_utc=None)
    )

    mock_tasks_repo.claim_next_due_generic_task.side_effect = claim_side_effect
    mock_tasks_repo.get_collection_task.return_value = task

    dispatcher = UnifiedDispatcher(
        mock_collector,
        mock_channel_bundle,
        mock_tasks_repo,
        poll_interval_sec=0.01,
    )

    await dispatcher.start()
    await asyncio.sleep(0.1)
    await dispatcher.stop()

    # Task should have been processed despite exception
    assert mock_tasks_repo.claim_next_due_generic_task.call_count >= 1


# === _build_image_service ===


@pytest.mark.anyio
async def test_build_image_service_no_config(mock_collector, mock_channel_bundle, mock_tasks_repo):
    """Without config, falls back to env-based registration."""
    dispatcher = UnifiedDispatcher(
        mock_collector, mock_channel_bundle, mock_tasks_repo,
        config=None, db=None,
    )
    svc = await dispatcher._build_image_service()
    # adapters=None path → _register_from_env called
    assert svc is not None


@pytest.mark.anyio
async def test_build_image_service_with_db_config(
    mock_collector, mock_channel_bundle, mock_tasks_repo, db, monkeypatch,
):
    """DB-configured provider creates adapter from stored key."""
    import json

    from tg_agent.config import AppConfig
    from tg_agent.security import SessionCipher

    config = AppConfig()
    config.security.session_encryption_key = "test-secret"
    cipher = SessionCipher("test-secret")
    payload = [{"provider": "together", "enabled": True, "api_key_enc": cipher.encrypt("key123")}]
    await db.set_setting("image_providers_v1", json.dumps(payload))
    # Clear env to ensure adapters come from DB only
    monkeypatch.delenv("TOGETHER_API_KEY", raising=False)
    monkeypatch.delenv("OPENAI_API_KEY", raising=False)
    monkeypatch.delenv("HUGGINGFACE_API_KEY", raising=False)
    monkeypatch.delenv("HUGGINGFACE_TOKEN", raising=False)
    monkeypatch.delenv("REPLICATE_API_TOKEN", raising=False)

    dispatcher = UnifiedDispatcher(
        mock_collector, mock_channel_bundle, mock_tasks_repo,
        config=config, db=db,
    )
    svc = await dispatcher._build_image_service()
    assert "together" in svc.adapter_names


@pytest.mark.anyio
async def test_build_image_service_disabled_blocks_env(
    mock_collector, mock_channel_bundle, mock_tasks_repo, db, monkeypatch,
):
    """Disabled DB provider blocks env-var fallback."""
    import json

    from tg_agent.config import AppConfig

    config = AppConfig()
    config.security.session_encryption_key = "test-secret"
    payload = [{"provider": "together", "enabled": False}]
    await db.set_setting("image_providers_v1", json.dumps(payload))
    monkeypatch.setenv("TOGETHER_API_KEY", "env-key")

    dispatcher = UnifiedDispatcher(
        mock_collector, mock_channel_bundle, mock_tasks_repo,
        config=config, db=db,
    )
    svc = await dispatcher._build_image_service()
    assert "together" not in svc.adapter_names


# === publish claim sweep (#2344) ===


def _sweeping_dispatcher(mock_collector, mock_channel_bundle, mock_tasks_repo, db) -> UnifiedDispatcher:
    """The worker's dispatcher: a database behind it, a fast tick (#2344 tests)."""
    return UnifiedDispatcher(
        mock_collector, mock_channel_bundle, mock_tasks_repo, db=db, poll_interval_sec=0.01,
    )


async def _claim_run(db, prompt: str, *, holder: dict, in_flight: str | None = None) -> int:
    """A claimed run carrying the given holder pair; its claim is past the lease.

    ``in_flight`` marks a send whose outcome the publisher never recorded.
    """
    repo = db.repos.generation_runs
    run_id = await repo.create_run(42, prompt)
    await repo.set_moderation_status(run_id, "approved")
    assert await repo.claim_for_publish(run_id, "approved") is True
    await repo.set_metadata(run_id, {"publish_claim": {**holder, "previous_status": "approved"}})
    if in_flight is not None:
        await repo.mark_publish_in_flight(run_id, in_flight)
    await db.execute_write(
        "UPDATE generation_runs SET updated_at = datetime('now', '-11 minutes') WHERE id = ?",
        (run_id,),
    )
    return run_id


#: A target as the claim spells it, of a send that left with no recorded outcome (#1453).
_UNACCOUNTED_TARGET = "+79000000001:-1001900182"


@pytest.mark.anyio
async def test_publish_claim_sweep_runs_at_most_once_a_minute(
    mock_collector, mock_channel_bundle, mock_tasks_repo, db,
):
    """Five ticks ask the store once; a minute past that, the next tick asks again (#2344)."""
    from tg_agent.services.unified_dispatcher import PUBLISH_CLAIM_SWEEP_INTERVAL_SEC

    dispatcher = _sweeping_dispatcher(mock_collector, mock_channel_bundle, mock_tasks_repo, db)
    released = AsyncMock(return_value=0)
    with patch.object(db.repos.generation_runs, "release_expired_publish_claims", released):
        for _ in range(5):
            await dispatcher._sweep_publish_claims()
        assert released.await_count == 1

        dispatcher._publish_claims_swept_at -= PUBLISH_CLAIM_SWEEP_INTERVAL_SEC + 1
        await dispatcher._sweep_publish_claims()
        assert released.await_count == 2


@pytest.mark.anyio
async def test_publish_claim_sweep_on_the_tick_releases_a_dead_publishers_claim(
    mock_collector, mock_channel_bundle, mock_tasks_repo, db,
):
    """The tick settles the claims its publishers never will; a live publisher's claim stays (#2344)."""
    repo = db.repos.generation_runs
    dead_id = await _claim_run(
        db, "dead-publisher", holder={"pid": os.getpid(), "start_identity": "0"}
    )
    mid_send_id = await _claim_run(
        db, "died-mid-send", holder={"pid": os.getpid(), "start_identity": "0"}, in_flight=_UNACCOUNTED_TARGET
    )
    live_id = await _claim_run(
        db, "live-publisher", holder={"pid": os.getpid(), "start_identity": process_start_identity(os.getpid())}
    )
    dispatcher = _sweeping_dispatcher(mock_collector, mock_channel_bundle, mock_tasks_repo, db)

    await dispatcher.start()
    try:
        async with asyncio.timeout(5):
            while (await repo.get(dead_id)).moderation_status == "publishing":
                await asyncio.sleep(0.01)
    finally:
        await dispatcher.stop()

    assert (await repo.get(dead_id)).moderation_status == "approved"
    mid_send = await repo.get(mid_send_id)
    assert mid_send is not None
    assert mid_send.moderation_status == "approved"  # not stranded: released with the send recorded
    assert mid_send.metadata["unconfirmed_targets"] == [_UNACCOUNTED_TARGET]
    assert (await repo.get(live_id)).moderation_status == "publishing"


@pytest.mark.anyio
async def test_publish_claim_sweep_a_busy_database_does_not_stop_the_tick(
    mock_collector, mock_channel_bundle, mock_tasks_repo, db,
):
    """A store that refuses the read is a warning, not a dead tick (#2344).

    Nothing was swept, so the minute has not begun: the stamp stays unset and
    the next tick asks again.
    """
    from tg_agent.database import DatabaseBusyError

    dispatcher = _sweeping_dispatcher(mock_collector, mock_channel_bundle, mock_tasks_repo, db)
    released = AsyncMock(side_effect=DatabaseBusyError("Database is busy. Retry the request in a few seconds."))
    with patch.object(db.repos.generation_runs, "release_expired_publish_claims", released):
        await dispatcher._sweep_publish_claims()  # refused, not raised
        assert dispatcher._publish_claims_swept_at is None

        await dispatcher._sweep_publish_claims()  # the next tick asks again
        assert released.await_count == 2
        assert dispatcher._publish_claims_swept_at is None


@pytest.mark.anyio
async def test_publish_claim_sweep_without_a_database_is_nothing(dispatcher):
    """A dispatcher built without a database is not the worker's: nothing is swept (#2344)."""
    await dispatcher._sweep_publish_claims()

    assert dispatcher._publish_claims_swept_at is None
