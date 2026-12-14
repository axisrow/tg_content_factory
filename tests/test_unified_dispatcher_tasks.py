"""Tests for UnifiedDispatcher task handler paths."""
from __future__ import annotations

from datetime import datetime, timezone
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from tg_agent.models import (
    CollectionTask,
    CollectionTaskStatus,
    CollectionTaskType,
    ContentGenerateTaskPayload,
    ContentPublishTaskPayload,
    ExportTaskPayload,
    MessagesResult,
    PingMonitor,
    PipelineRunTaskPayload,
    SqStatsTaskPayload,
    StatsAllTaskPayload,
    TranslateBatchTaskPayload,
)
from tg_agent.services.ping_monitor_service import PingMonitorService
from tg_agent.services.unified_dispatcher import UnifiedDispatcher


def _task(task_type, task_id: int | None = 1, payload=None, status=CollectionTaskStatus.PENDING):
    return CollectionTask(id=task_id, task_type=task_type, status=status, payload=payload)


def _dispatcher(**kw) -> Any:
    """A dispatcher over doubles: untyped, so the doubles' call records read back unchecked."""
    collector = MagicMock()
    collector.is_running = False
    collector.delay_between_channels_sec = 0.0
    collector.collect_channel_stats = AsyncMock(return_value={"subscribers": 100})
    collector.get_stats_availability = AsyncMock(
        return_value=MagicMock(state="ok", next_available_at_utc=None)
    )
    channel_bundle = MagicMock()
    channel_bundle.get_by_channel_id = AsyncMock(return_value=MagicMock(channel_id=42))
    tasks = AsyncMock()
    tasks.requeue_running_generic_tasks_on_startup = AsyncMock(return_value=0)
    tasks.fail_running_generic_tasks_on_startup = AsyncMock(return_value=0)
    tasks.claim_next_due_generic_task = AsyncMock(return_value=None)
    tasks.update_collection_task = AsyncMock()
    tasks.get_collection_task = AsyncMock(return_value=None)
    defaults: dict[str, Any] = dict(
        collector=collector,
        channel_bundle=channel_bundle,
        tasks_repo=tasks,
        poll_interval_sec=0.01,
    )
    defaults.update(kw)
    return UnifiedDispatcher(**defaults)


@pytest.mark.anyio
async def test_dispatch_unknown_type():
    d = _dispatcher()
    # CHANNEL_COLLECT is not in the handler map, so it triggers "Unknown" path
    t = _task(CollectionTaskType.CHANNEL_COLLECT)
    await d._dispatch(t)
    call = d._tasks.update_collection_task.call_args
    assert call[0][1] == CollectionTaskStatus.FAILED
    assert "Unknown" in call[1]["error"]


@pytest.mark.anyio
async def test_stats_all_no_id():
    d = _dispatcher()
    await d._handle_stats_all(_task(CollectionTaskType.STATS_ALL, task_id=None))
    d._tasks.update_collection_task.assert_not_called()


@pytest.mark.anyio
async def test_stats_all_wrong_payload():
    d = _dispatcher()
    await d._handle_stats_all(_task(CollectionTaskType.STATS_ALL, payload={"bad": True}))
    assert d._tasks.update_collection_task.call_args[0][1] == CollectionTaskStatus.FAILED


@pytest.mark.anyio
async def test_stats_all_empty_ids_completes():
    d = _dispatcher()
    p = StatsAllTaskPayload(channel_ids=[])
    await d._handle_stats_all(_task(CollectionTaskType.STATS_ALL, payload=p))
    assert d._tasks.update_collection_task.call_args[0][1] == CollectionTaskStatus.COMPLETED


@pytest.mark.anyio
async def test_stats_all_collects_and_completes():
    d = _dispatcher()
    ch = MagicMock(channel_id=42)
    d._channel_bundle.get_by_channel_id = AsyncMock(return_value=ch)
    p = StatsAllTaskPayload(channel_ids=[42])
    await d._handle_stats_all(_task(CollectionTaskType.STATS_ALL, payload=p))
    assert d._tasks.update_collection_task.call_args[0][1] == CollectionTaskStatus.COMPLETED


@pytest.mark.anyio
async def test_stats_all_channel_not_found():
    d = _dispatcher()
    d._channel_bundle.get_by_channel_id = AsyncMock(return_value=None)
    p = StatsAllTaskPayload(channel_ids=[999])
    await d._handle_stats_all(_task(CollectionTaskType.STATS_ALL, payload=p))
    assert d._tasks.update_collection_task.call_args[0][1] == CollectionTaskStatus.COMPLETED


@pytest.mark.anyio
async def test_stats_all_reschedules_on_flood_wait():
    """_handle_stats_all reschedules same task when all clients flooded."""
    d = _dispatcher()
    ch = MagicMock(channel_id=42)
    d._channel_bundle.get_by_channel_id = AsyncMock(return_value=ch)
    d._collector.collect_channel_stats = AsyncMock(return_value=None)
    d._collector.get_stats_availability = AsyncMock(return_value=MagicMock(
        state="all_flooded",
        next_available_at_utc=datetime.now(timezone.utc),
    ))
    d._tasks.reschedule_stats_task = AsyncMock()
    p = StatsAllTaskPayload(channel_ids=[42, 43])
    await d._handle_stats_all(_task(CollectionTaskType.STATS_ALL, payload=p))
    d._tasks.reschedule_stats_task.assert_called_once()
    call_args = d._tasks.reschedule_stats_task.call_args
    assert call_args[0][0] == 1  # task_id
    assert call_args[1]["payload"].next_index == 0


@pytest.mark.anyio
async def test_sq_stats_no_id():
    d = _dispatcher()
    await d._handle_sq_stats(_task(CollectionTaskType.SQ_STATS, task_id=None))
    d._tasks.update_collection_task.assert_not_called()


@pytest.mark.anyio
async def test_sq_stats_no_bundle():
    d = _dispatcher(sq_bundle=None)
    await d._handle_sq_stats(_task(CollectionTaskType.SQ_STATS))
    d._tasks.update_collection_task.assert_called_once()


@pytest.mark.anyio
async def test_sq_stats_wrong_payload():
    sq_bundle = MagicMock()
    d = _dispatcher(sq_bundle=sq_bundle)
    await d._handle_sq_stats(_task(CollectionTaskType.SQ_STATS, payload={"bad": True}))
    assert d._tasks.update_collection_task.call_args[0][1] == CollectionTaskStatus.FAILED


@pytest.mark.anyio
async def test_sq_stats_query_not_found():
    sq_bundle = MagicMock()
    sq_bundle.get_by_id = AsyncMock(return_value=None)
    d = _dispatcher(sq_bundle=sq_bundle)
    p = SqStatsTaskPayload(sq_id=99)
    await d._handle_sq_stats(_task(CollectionTaskType.SQ_STATS, payload=p))
    assert d._tasks.update_collection_task.call_args[0][1] == CollectionTaskStatus.COMPLETED


@pytest.mark.anyio
async def test_sq_stats_records_stat():
    sq = MagicMock(query="test query", is_regex=False, track_stats=True)
    sq_bundle = MagicMock()
    sq_bundle.get_by_id = AsyncMock(return_value=sq)
    sq_bundle.get_fts_daily_stats_for_query = AsyncMock(return_value=[])
    sq_bundle.record_stat = AsyncMock()
    d = _dispatcher(sq_bundle=sq_bundle)
    p = SqStatsTaskPayload(sq_id=1)
    await d._handle_sq_stats(_task(CollectionTaskType.SQ_STATS, payload=p))
    assert d._tasks.update_collection_task.call_args[0][1] == CollectionTaskStatus.COMPLETED
    sq_bundle.record_stat.assert_called_once()


@pytest.mark.anyio
async def test_sq_stats_regex_records_nothing():
    """SQ_STATS for a regex query completes without recording an FTS count (#2231):
    regex has no FTS count, and the scheduled answer must match the manual
    run's "unavailable" (#1607) — a stored 0 would read as a genuine no-match."""
    sq = MagicMock(query="^digest [0-9]+$", is_regex=True, track_stats=True)
    sq_bundle = MagicMock()
    sq_bundle.get_by_id = AsyncMock(return_value=sq)
    sq_bundle.get_fts_daily_stats_for_query = AsyncMock(return_value=[])
    sq_bundle.record_stat = AsyncMock()
    d = _dispatcher(sq_bundle=sq_bundle)
    p = SqStatsTaskPayload(sq_id=1)
    await d._handle_sq_stats(_task(CollectionTaskType.SQ_STATS, payload=p))
    call = d._tasks.update_collection_task.call_args
    assert call[0][1] == CollectionTaskStatus.COMPLETED
    sq_bundle.record_stat.assert_not_called()
    assert "regex" in call[1].get("note", "")


@pytest.mark.anyio
async def test_photo_due_no_id():
    d = _dispatcher()
    await d._handle_photo_due(_task(CollectionTaskType.PHOTO_DUE, task_id=None))
    d._tasks.update_collection_task.assert_not_called()


@pytest.mark.anyio
async def test_photo_due_no_service():
    d = _dispatcher(photo_task_service=None)
    await d._handle_photo_due(_task(CollectionTaskType.PHOTO_DUE))
    assert d._tasks.update_collection_task.call_args[0][1] == CollectionTaskStatus.FAILED


@pytest.mark.anyio
async def test_photo_due_success():
    pts = AsyncMock()
    pts.run_due = AsyncMock(return_value=5)
    pts.last_run_failed = 0
    pts.last_run_deferred = 0
    pts.last_run_settled = 0
    d = _dispatcher(photo_task_service=pts)
    await d._handle_photo_due(_task(CollectionTaskType.PHOTO_DUE))
    call = d._tasks.update_collection_task.call_args
    assert call[0][1] == CollectionTaskStatus.COMPLETED
    assert call[1]["messages_collected"] == 5


@pytest.mark.anyio
async def test_photo_due_failed_sends_fail_the_task():
    """#1969: a claimed item that was not sent must not leave a COMPLETED task —
    the content handlers' rule (audit #835/1)."""
    pts = AsyncMock()
    pts.run_due = AsyncMock(return_value=5)
    pts.last_run_failed = 2
    pts.last_run_deferred = 0
    pts.last_run_settled = 0
    pts.last_run_errors = ["item #7: send failed", "item #8: flood"]
    d = _dispatcher(photo_task_service=pts)
    await d._handle_photo_due(_task(CollectionTaskType.PHOTO_DUE))
    call = d._tasks.update_collection_task.call_args
    assert call[0][1] == CollectionTaskStatus.FAILED
    assert call[1]["messages_collected"] == 3
    assert "2 of 5 due photo item(s) were not sent" in call[1]["error"]
    assert "item #7: send failed" in call[1]["error"]


@pytest.mark.anyio
async def test_photo_due_deferred_items_are_neither_sent_nor_failed():
    """#2054: an item a flood kept from being sent is pending again, due after the
    window. It is not work done (#1969) — and not a failure either: the task
    completes, with a note naming what waits and until when."""
    pts = AsyncMock()
    pts.run_due = AsyncMock(return_value=3)
    pts.last_run_failed = 0
    pts.last_run_deferred = 2
    pts.last_run_settled = 0
    pts.last_run_errors = [
        "item #7: deferred until 2026-12-04T12:10:00+00:00: refused by the local flood guard; retry in 599s",
        "item #8: deferred until 2026-12-04T12:10:00+00:00: refused by the local flood guard; retry in 599s",
    ]
    d = _dispatcher(photo_task_service=pts)

    await d._handle_photo_due(_task(CollectionTaskType.PHOTO_DUE))

    call = d._tasks.update_collection_task.call_args
    assert call[0][1] == CollectionTaskStatus.COMPLETED
    assert call[1]["messages_collected"] == 1
    assert "2 of 3 due photo item(s) deferred" in call[1]["note"]
    assert "item #7: deferred until 2026-12-04T12:10:00+00:00" in call[1]["note"]


@pytest.mark.anyio
async def test_photo_due_names_the_scheduled_posts_it_confirmed_in_the_chat():
    """#2330: a scheduled item past its time is no due work (#2076); the due
    run reads the chat for it and completes it. That is the tick's own doing,
    and the task says so beside the count of what it sent."""
    pts = AsyncMock()
    pts.run_due = AsyncMock(return_value=0)
    pts.last_run_failed = 0
    pts.last_run_deferred = 0
    pts.last_run_settled = 1
    d = _dispatcher(photo_task_service=pts)

    await d._handle_photo_due(_task(CollectionTaskType.PHOTO_DUE))

    call = d._tasks.update_collection_task.call_args
    assert call[0][1] == CollectionTaskStatus.COMPLETED
    assert call[1]["messages_collected"] == 0
    assert "1 scheduled photo item(s) confirmed in the chat" in call[1]["note"]


@pytest.mark.anyio
async def test_photo_due_counts_only_what_was_sent_when_items_failed_and_deferred():
    pts = AsyncMock()
    pts.run_due = AsyncMock(return_value=5)
    pts.last_run_failed = 1
    pts.last_run_deferred = 2
    pts.last_run_settled = 0
    pts.last_run_errors = ["item #7: send failed"]
    d = _dispatcher(photo_task_service=pts)

    await d._handle_photo_due(_task(CollectionTaskType.PHOTO_DUE))

    call = d._tasks.update_collection_task.call_args
    assert call[0][1] == CollectionTaskStatus.FAILED
    assert call[1]["messages_collected"] == 2


@pytest.mark.anyio
async def test_photo_due_error():
    pts = AsyncMock()
    pts.run_due = AsyncMock(side_effect=RuntimeError("boom"))
    d = _dispatcher(photo_task_service=pts)
    await d._handle_photo_due(_task(CollectionTaskType.PHOTO_DUE))
    assert d._tasks.update_collection_task.call_args[0][1] == CollectionTaskStatus.FAILED


@pytest.mark.anyio
async def test_photo_auto_no_id():
    d = _dispatcher()
    await d._handle_photo_auto(_task(CollectionTaskType.PHOTO_AUTO, task_id=None))
    d._tasks.update_collection_task.assert_not_called()


@pytest.mark.anyio
async def test_photo_auto_no_service():
    d = _dispatcher(photo_auto_upload_service=None)
    await d._handle_photo_auto(_task(CollectionTaskType.PHOTO_AUTO))
    assert d._tasks.update_collection_task.call_args[0][1] == CollectionTaskStatus.FAILED


@pytest.mark.anyio
async def test_photo_auto_success():
    paus = AsyncMock()
    paus.run_due = AsyncMock(return_value=3)
    d = _dispatcher(photo_auto_upload_service=paus)
    await d._handle_photo_auto(_task(CollectionTaskType.PHOTO_AUTO))
    assert d._tasks.update_collection_task.call_args[0][1] == CollectionTaskStatus.COMPLETED


@pytest.mark.anyio
async def test_photo_auto_error():
    paus = AsyncMock()
    paus.run_due = AsyncMock(side_effect=RuntimeError("boom"))
    d = _dispatcher(photo_auto_upload_service=paus)
    await d._handle_photo_auto(_task(CollectionTaskType.PHOTO_AUTO))
    assert d._tasks.update_collection_task.call_args[0][1] == CollectionTaskStatus.FAILED


def _ping_service(monitors, *, unreadable=()):
    """The real `PingMonitorService` over doubles: the history of an unreadable dialog
    raises the reason the live path stores (#2365), every other dialog is empty.
    Answers the service and its repository double."""
    repo = AsyncMock()
    repo.list = AsyncMock(return_value=list(monitors))
    actions = AsyncMock()

    async def read_history(**kwargs):
        if kwargs["chat_id"] in unreadable:
            raise ValueError(f"Cannot find any entity corresponding to {kwargs['chat_id']}")
        return MessagesResult(phone=kwargs["phone"], dialog_id=kwargs["chat_id"], messages=[])

    actions.read_history = AsyncMock(side_effect=read_history)
    return PingMonitorService(repo, actions), repo


def _ping_monitor(monitor_id: int, dialog_id: int) -> PingMonitor:
    return PingMonitor(
        id=monitor_id, phone="+79000000001", dialog_id=dialog_id, silence_threshold_days=30, nudge_text="ping"
    )


@pytest.mark.anyio
async def test_ping_due_failed_check_fails_the_task():
    """#2365: a monitor whose check raised keeps the reason on its row; the task that
    ran the check must not say COMPLETED — the photo handlers' rule (#1969). The
    error names the count and each monitor with its reason; the count of what was
    checked stays on the row."""
    lost = _ping_monitor(7, 900000002)
    service, repo = _ping_service([lost, _ping_monitor(8, 900000003)], unreadable=(900000002,))
    d = _dispatcher(ping_monitor_service=service)

    await d._handle_ping_due(_task(CollectionTaskType.PING_DUE))

    call = d._tasks.update_collection_task.call_args
    assert call[0][1] == CollectionTaskStatus.FAILED
    assert call[1]["messages_collected"] == 1
    assert call[1]["error"] == (
        "1 of 2 ping monitor check(s) failed: monitor #7 (phone +79000000001, dialog 900000002): "
        "Cannot find any entity corresponding to 900000002"
    )
    # The monitor's own row keeps the reason (the healthy one's last update cleared its own).
    assert [c.kwargs["error"] for c in repo.update.call_args_list if c.args[0] == 7] == [
        "Cannot find any entity corresponding to 900000002"
    ]


@pytest.mark.anyio
async def test_ping_due_clean_run_completes_with_the_checked_count():
    """A run without a failure is unchanged (#2365): COMPLETED, the count of the
    monitors checked, no error written."""
    service, _repo = _ping_service([_ping_monitor(7, 900000003), _ping_monitor(8, 900000004)])
    d = _dispatcher(ping_monitor_service=service)

    await d._handle_ping_due(_task(CollectionTaskType.PING_DUE))

    call = d._tasks.update_collection_task.call_args
    assert call[0][1] == CollectionTaskStatus.COMPLETED
    assert call[1]["messages_collected"] == 2
    assert "error" not in call[1]


@pytest.mark.anyio
async def test_pipeline_run_no_id():
    d = _dispatcher()
    await d._handle_pipeline_run(_task(CollectionTaskType.PIPELINE_RUN, task_id=None))
    d._tasks.update_collection_task.assert_not_called()


@pytest.mark.anyio
async def test_pipeline_run_wrong_payload():
    d = _dispatcher()
    await d._handle_pipeline_run(_task(CollectionTaskType.PIPELINE_RUN, payload={"bad": True}))
    assert d._tasks.update_collection_task.call_args[0][1] == CollectionTaskStatus.FAILED


@pytest.mark.anyio
async def test_pipeline_run_no_deps():
    d = _dispatcher(pipeline_bundle=None, search_engine=None, db=None)
    p = PipelineRunTaskPayload(pipeline_id=1)
    await d._handle_pipeline_run(_task(CollectionTaskType.PIPELINE_RUN, payload=p))
    assert d._tasks.update_collection_task.call_args[0][1] == CollectionTaskStatus.FAILED


@pytest.mark.anyio
async def test_content_generate_no_id():
    d = _dispatcher()
    await d._handle_content_generate(_task(CollectionTaskType.CONTENT_GENERATE, task_id=None))
    d._tasks.update_collection_task.assert_not_called()


@pytest.mark.anyio
async def test_content_generate_wrong_payload():
    d = _dispatcher()
    await d._handle_content_generate(_task(CollectionTaskType.CONTENT_GENERATE, payload={"bad": True}))
    assert d._tasks.update_collection_task.call_args[0][1] == CollectionTaskStatus.FAILED


@pytest.mark.anyio
async def test_content_generate_no_deps():
    d = _dispatcher(pipeline_bundle=None, search_engine=None, db=None)
    p = ContentGenerateTaskPayload(pipeline_id=1)
    await d._handle_content_generate(_task(CollectionTaskType.CONTENT_GENERATE, payload=p))
    assert d._tasks.update_collection_task.call_args[0][1] == CollectionTaskStatus.FAILED


@pytest.mark.anyio
async def test_content_publish_no_id():
    d = _dispatcher()
    await d._handle_content_publish(_task(CollectionTaskType.CONTENT_PUBLISH, task_id=None))
    d._tasks.update_collection_task.assert_not_called()


@pytest.mark.anyio
async def test_content_publish_wrong_payload():
    d = _dispatcher()
    await d._handle_content_publish(_task(CollectionTaskType.CONTENT_PUBLISH, payload={"bad": True}))
    assert d._tasks.update_collection_task.call_args[0][1] == CollectionTaskStatus.FAILED


@pytest.mark.anyio
async def test_content_publish_no_deps():
    d = _dispatcher(pipeline_bundle=None, db=None)
    p = ContentPublishTaskPayload(pipeline_id=1)
    await d._handle_content_publish(_task(CollectionTaskType.CONTENT_PUBLISH, payload=p))
    assert d._tasks.update_collection_task.call_args[0][1] == CollectionTaskStatus.FAILED


@pytest.mark.anyio
async def test_translate_batch_no_id():
    d = _dispatcher()
    await d._handle_translate_batch(_task(CollectionTaskType.TRANSLATE_BATCH, task_id=None))
    d._tasks.update_collection_task.assert_not_called()


@pytest.mark.anyio
async def test_translate_batch_wrong_payload():
    d = _dispatcher()
    await d._handle_translate_batch(_task(CollectionTaskType.TRANSLATE_BATCH, payload={"bad": True}))
    assert d._tasks.update_collection_task.call_args[0][1] == CollectionTaskStatus.FAILED


@pytest.mark.anyio
async def test_translate_batch_no_db():
    d = _dispatcher(db=None)
    p = TranslateBatchTaskPayload()
    await d._handle_translate_batch(_task(CollectionTaskType.TRANSLATE_BATCH, payload=p))
    assert d._tasks.update_collection_task.call_args[0][1] == CollectionTaskStatus.FAILED


def _filter_analyze_db(auto_delete: str = "0"):
    db = MagicMock()
    db.repos.settings.get_setting = AsyncMock(return_value=auto_delete)
    return db


def _filter_analyze_payload():
    from tg_agent.models import FilterAnalyzeTaskPayload

    return FilterAnalyzeTaskPayload()


@pytest.mark.anyio
async def test_filter_analyze_no_id():
    d = _dispatcher(db=_filter_analyze_db())
    await d._dispatch(
        _task(CollectionTaskType.FILTER_ANALYZE, task_id=None, payload=_filter_analyze_payload())
    )
    d._tasks.update_collection_task.assert_not_called()


@pytest.mark.anyio
async def test_filter_analyze_wrong_payload():
    d = _dispatcher(db=_filter_analyze_db())
    await d._dispatch(_task(CollectionTaskType.FILTER_ANALYZE, payload={"bad": True}))
    assert d._tasks.update_collection_task.call_args[0][1] == CollectionTaskStatus.FAILED


@pytest.mark.anyio
async def test_filter_analyze_no_db():
    d = _dispatcher(db=None)
    await d._dispatch(_task(CollectionTaskType.FILTER_ANALYZE, payload=_filter_analyze_payload()))
    assert d._tasks.update_collection_task.call_args[0][1] == CollectionTaskStatus.FAILED


@pytest.mark.anyio
async def test_filter_analyze_completes_and_applies_filters():
    from tg_agent.filters.models import FilterReport

    d = _dispatcher(db=_filter_analyze_db())
    with patch("tg_agent.services.task_handlers.filter_analyze.ChannelAnalyzer") as mock_analyzer:
        inst = mock_analyzer.return_value
        inst.analyze_all = AsyncMock(
            return_value=FilterReport(results=[], total_channels=10, filtered_count=2)
        )
        inst.apply_filters = AsyncMock(return_value=2)
        await d._dispatch(_task(CollectionTaskType.FILTER_ANALYZE, payload=_filter_analyze_payload()))

    inst.apply_filters.assert_awaited_once()
    call = d._tasks.update_collection_task.call_args
    assert call[0][1] == CollectionTaskStatus.COMPLETED
    assert "filtered=2" in call.kwargs["note"]


@pytest.mark.anyio
async def test_filter_analyze_timeout_marks_failed():
    import asyncio as aio
    from types import SimpleNamespace

    cfg = SimpleNamespace(scheduler=SimpleNamespace(filter_analyze_timeout_sec=0.05))
    d = _dispatcher(db=_filter_analyze_db(), config=cfg)

    async def _slow_analyze(*args, **kwargs):
        await aio.sleep(5.0)

    with patch("tg_agent.services.task_handlers.filter_analyze.ChannelAnalyzer") as mock_analyzer:
        mock_analyzer.return_value.analyze_all = _slow_analyze
        await d._dispatch(_task(CollectionTaskType.FILTER_ANALYZE, payload=_filter_analyze_payload()))

    call = d._tasks.update_collection_task.call_args
    assert call[0][1] == CollectionTaskStatus.FAILED
    assert "timed out" in call.kwargs["error"]


@pytest.mark.anyio
async def test_filter_analyze_error_marks_failed():
    d = _dispatcher(db=_filter_analyze_db())
    with patch("tg_agent.services.task_handlers.filter_analyze.ChannelAnalyzer") as mock_analyzer:
        mock_analyzer.return_value.analyze_all = AsyncMock(side_effect=RuntimeError("boom"))
        await d._dispatch(_task(CollectionTaskType.FILTER_ANALYZE, payload=_filter_analyze_payload()))

    call = d._tasks.update_collection_task.call_args
    assert call[0][1] == CollectionTaskStatus.FAILED
    assert "boom" in call.kwargs["error"]


@pytest.mark.anyio
async def test_filter_analyze_auto_purge_when_setting_enabled():
    from tg_agent.filters.models import ChannelFilterResult, FilterReport
    from tg_agent.services.filter_deletion_service import PurgeResult

    db = _filter_analyze_db(auto_delete="1")
    db.get_channels_with_counts = AsyncMock(
        return_value=[MagicMock(channel_id=1, id=11), MagicMock(channel_id=2, id=22)]
    )
    d = _dispatcher(db=db)

    report = FilterReport(
        results=[ChannelFilterResult(channel_id=1, flags=["manual"], is_filtered=True)],
        total_channels=2,
        filtered_count=1,
    )
    with (
        patch("tg_agent.services.task_handlers.filter_analyze.ChannelAnalyzer") as mock_analyzer,
        patch("tg_agent.services.task_handlers.filter_analyze.FilterDeletionService") as mock_deletion,
    ):
        inst = mock_analyzer.return_value
        inst.analyze_all = AsyncMock(return_value=report)
        inst.apply_filters = AsyncMock(return_value=1)
        mock_deletion.return_value.purge_channels_by_pks = AsyncMock(
            return_value=PurgeResult(purged_count=1)
        )
        await d._dispatch(_task(CollectionTaskType.FILTER_ANALYZE, payload=_filter_analyze_payload()))

    mock_deletion.return_value.purge_channels_by_pks.assert_awaited_once_with([11])
    call = d._tasks.update_collection_task.call_args
    assert call[0][1] == CollectionTaskStatus.COMPLETED
    assert "purged=1" in call.kwargs["note"]


@pytest.mark.anyio
async def test_filter_analyze_slow_apply_filters_also_times_out():
    """The timeout covers apply_filters too — DB contention can stall it just
    like analyze_all (review on #823)."""
    import asyncio as aio
    from types import SimpleNamespace

    from tg_agent.filters.models import FilterReport

    cfg = SimpleNamespace(scheduler=SimpleNamespace(filter_analyze_timeout_sec=0.05))
    d = _dispatcher(db=_filter_analyze_db(), config=cfg)

    async def _slow_apply(report):
        await aio.sleep(5.0)

    with patch("tg_agent.services.task_handlers.filter_analyze.ChannelAnalyzer") as mock_analyzer:
        inst = mock_analyzer.return_value
        inst.analyze_all = AsyncMock(
            return_value=FilterReport(results=[], total_channels=1, filtered_count=0)
        )
        inst.apply_filters = _slow_apply
        await d._dispatch(_task(CollectionTaskType.FILTER_ANALYZE, payload=_filter_analyze_payload()))

    call = d._tasks.update_collection_task.call_args
    assert call[0][1] == CollectionTaskStatus.FAILED
    assert "timed out" in call.kwargs["error"]


@pytest.mark.anyio
async def test_filter_analyze_cancelled_mid_analysis_skips_side_effects():
    """A task cancelled while analyze_all runs must not apply filters or purge
    (Codex review on #823)."""
    from tg_agent.filters.models import FilterReport

    d = _dispatcher(db=_filter_analyze_db(auto_delete="1"))
    d._tasks.get_collection_task = AsyncMock(
        return_value=_task(
            CollectionTaskType.FILTER_ANALYZE,
            payload=_filter_analyze_payload(),
            status=CollectionTaskStatus.CANCELLED,
        )
    )

    with patch("tg_agent.services.task_handlers.filter_analyze.ChannelAnalyzer") as mock_analyzer:
        inst = mock_analyzer.return_value
        inst.analyze_all = AsyncMock(
            return_value=FilterReport(results=[], total_channels=5, filtered_count=2)
        )
        inst.apply_filters = AsyncMock()
        await d._dispatch(_task(CollectionTaskType.FILTER_ANALYZE, payload=_filter_analyze_payload()))

    inst.apply_filters.assert_not_awaited()
    d._tasks.update_collection_task.assert_not_called()


@pytest.mark.anyio
async def test_filter_analyze_auto_purge_failure_completes_with_note():
    """Filters are applied even when auto-purge blows up — the task completes
    and the failure stays visible in the note (review on #823)."""
    from tg_agent.filters.models import ChannelFilterResult, FilterReport

    db = _filter_analyze_db(auto_delete="1")
    db.get_channels_with_counts = AsyncMock(
        return_value=[MagicMock(channel_id=1, id=11)]
    )
    d = _dispatcher(db=db)

    report = FilterReport(
        results=[ChannelFilterResult(channel_id=1, flags=["manual"], is_filtered=True)],
        total_channels=1,
        filtered_count=1,
    )
    with (
        patch("tg_agent.services.task_handlers.filter_analyze.ChannelAnalyzer") as mock_analyzer,
        patch("tg_agent.services.task_handlers.filter_analyze.FilterDeletionService") as mock_deletion,
    ):
        inst = mock_analyzer.return_value
        inst.analyze_all = AsyncMock(return_value=report)
        inst.apply_filters = AsyncMock(return_value=1)
        mock_deletion.return_value.purge_channels_by_pks = AsyncMock(
            side_effect=RuntimeError("purge boom")
        )
        await d._dispatch(_task(CollectionTaskType.FILTER_ANALYZE, payload=_filter_analyze_payload()))

    call = d._tasks.update_collection_task.call_args
    assert call[0][1] == CollectionTaskStatus.COMPLETED
    assert "auto_purge_failed" in call.kwargs["note"]
    assert "purge boom" in call.kwargs["note"]


@pytest.mark.anyio
async def test_start_stop():
    d = _dispatcher()
    await d.start()
    assert d._task is not None
    await d.stop()
    assert d._task is None


@pytest.mark.anyio
async def test_start_idempotent():
    d = _dispatcher()
    await d.start()
    t = d._task
    await d.start()
    assert d._task is t
    await d.stop()


@pytest.mark.anyio
async def test_build_image_service_no_db():
    d = _dispatcher(db=None, config=None)
    svc = await d._build_image_service()
    assert svc is not None


@pytest.mark.anyio
async def test_build_image_service_db_exception():
    mock_db = MagicMock()
    mock_config = MagicMock()
    d = _dispatcher(db=mock_db, config=mock_config)
    with patch("tg_agent.services.image_provider_service.ImageProviderService", side_effect=Exception("nope")):
        svc = await d._build_image_service()
        assert svc is not None


# ── Issue #463: happy path with semantic assertions ──────────────────────────


def _make_pipeline_for_dispatcher(pipeline_id: int):
    from tg_agent.models import ContentPipeline, PipelinePublishMode

    return ContentPipeline(
        id=pipeline_id,
        name="Test",
        llm_model="gpt-4",
        publish_mode=PipelinePublishMode.MODERATED,
        is_active=True,
    )


def _dispatcher_for_pipeline_run(run, *, pipeline_id: int = 7):
    """Build a dispatcher with just enough pipeline deps to reach ContentGenerationService.generate."""
    db = MagicMock()
    db.repos = MagicMock()
    db.repos.generation_runs = MagicMock()
    db.repos.generation_runs.set_status = AsyncMock()

    d = _dispatcher(
        pipeline_bundle=MagicMock(),
        search_engine=MagicMock(),
        db=db,
        llm_provider_service=MagicMock(),
    )
    return d


class TestPipelineRunHappyPathSemantics:
    """Verify that messages_collected on the CollectionTask row reflects
    GenerationRun.result_count exactly — for all three run shapes.
    """

    @pytest.mark.anyio
    async def test_generation_run_maps_citation_count_to_messages_collected(self, monkeypatch):
        from tests.factories.pipeline_runs import make_generation_run

        run = make_generation_run(run_id=42, pipeline_id=7, citations_count=3)
        d = _dispatcher_for_pipeline_run(run, pipeline_id=7)

        async def fake_get(self, pipeline_id):
            return _make_pipeline_for_dispatcher(pipeline_id)

        async def fake_generate(self, *, pipeline, model, dry_run, since_hours):
            return run

        monkeypatch.setattr(
            "tg_agent.services.pipeline_service.PipelineService.get",
            fake_get,
        )
        monkeypatch.setattr(
            "tg_agent.services.content_generation_service.ContentGenerationService.generate",
            fake_generate,
        )
        monkeypatch.setattr(
            UnifiedDispatcher,
            "_build_image_service",
            AsyncMock(return_value=MagicMock()),
        )

        task = _task(
            CollectionTaskType.PIPELINE_RUN,
            task_id=100,
            payload=PipelineRunTaskPayload(pipeline_id=7),
        )
        await d._handle_pipeline_run(task)

        call = d._tasks.update_collection_task.call_args
        assert call.args[0] == 100
        assert call.args[1] == CollectionTaskStatus.COMPLETED
        assert call.kwargs["messages_collected"] == 3
        assert "id=42" in call.kwargs["note"]

    @pytest.mark.anyio
    async def test_action_only_run_propagates_action_count(self, monkeypatch):
        from tests.factories.pipeline_runs import make_action_only_run

        run = make_action_only_run(run_id=43, pipeline_id=7, action_counts={"react": 5})
        d = _dispatcher_for_pipeline_run(run, pipeline_id=7)

        async def fake_get(self, pipeline_id):
            return _make_pipeline_for_dispatcher(pipeline_id)

        async def fake_generate(self, *, pipeline, model, dry_run, since_hours):
            return run

        monkeypatch.setattr("tg_agent.services.pipeline_service.PipelineService.get", fake_get)
        monkeypatch.setattr(
            "tg_agent.services.content_generation_service.ContentGenerationService.generate",
            fake_generate,
        )
        monkeypatch.setattr(
            UnifiedDispatcher,
            "_build_image_service",
            AsyncMock(return_value=MagicMock()),
        )

        task = _task(
            CollectionTaskType.PIPELINE_RUN,
            task_id=101,
            payload=PipelineRunTaskPayload(pipeline_id=7),
        )
        await d._handle_pipeline_run(task)

        call = d._tasks.update_collection_task.call_args
        assert call.kwargs["messages_collected"] == 5
        assert call.args[1] == CollectionTaskStatus.COMPLETED

    @pytest.mark.anyio
    async def test_mixed_run_uses_generation_count(self, monkeypatch):
        """Mixed run: dispatcher stores generation count (not action count),
        consistent with summarize_result() precedence.
        """
        from tests.factories.pipeline_runs import make_mixed_run

        run = make_mixed_run(run_id=44, pipeline_id=7, citations_count=2, action_counts={"react": 9})
        d = _dispatcher_for_pipeline_run(run, pipeline_id=7)

        async def fake_get(self, pipeline_id):
            return _make_pipeline_for_dispatcher(pipeline_id)

        async def fake_generate(self, *, pipeline, model, dry_run, since_hours):
            return run

        monkeypatch.setattr("tg_agent.services.pipeline_service.PipelineService.get", fake_get)
        monkeypatch.setattr(
            "tg_agent.services.content_generation_service.ContentGenerationService.generate",
            fake_generate,
        )
        monkeypatch.setattr(
            UnifiedDispatcher,
            "_build_image_service",
            AsyncMock(return_value=MagicMock()),
        )

        task = _task(
            CollectionTaskType.PIPELINE_RUN,
            task_id=102,
            payload=PipelineRunTaskPayload(pipeline_id=7),
        )
        await d._handle_pipeline_run(task)

        call = d._tasks.update_collection_task.call_args
        assert call.kwargs["messages_collected"] == 2  # generation wins

    @pytest.mark.anyio
    async def test_empty_text_positive_count_regression(self, monkeypatch):
        """Issue #463 regression: run with empty text but positive result_count
        must NOT be stored as messages_collected=0.
        """
        from tests.factories.pipeline_runs import make_action_only_run

        run = make_action_only_run(run_id=45, pipeline_id=7, action_counts={"forward": 4})
        assert (run.generated_text or "") == ""
        assert run.result_count == 4

        d = _dispatcher_for_pipeline_run(run, pipeline_id=7)

        async def fake_get(self, pipeline_id):
            return _make_pipeline_for_dispatcher(pipeline_id)

        async def fake_generate(self, *, pipeline, model, dry_run, since_hours):
            return run

        monkeypatch.setattr("tg_agent.services.pipeline_service.PipelineService.get", fake_get)
        monkeypatch.setattr(
            "tg_agent.services.content_generation_service.ContentGenerationService.generate",
            fake_generate,
        )
        monkeypatch.setattr(
            UnifiedDispatcher,
            "_build_image_service",
            AsyncMock(return_value=MagicMock()),
        )

        task = _task(
            CollectionTaskType.PIPELINE_RUN,
            task_id=103,
            payload=PipelineRunTaskPayload(pipeline_id=7),
        )
        await d._handle_pipeline_run(task)

        call = d._tasks.update_collection_task.call_args
        assert call.kwargs["messages_collected"] == 4, (
            "Dispatcher must derive messages_collected from run.result_count, "
            "NOT from len(generated_text) or similar heuristics."
        )


@pytest.mark.anyio
async def test_dispatch_export_reaches_export_handler():
    """EXPORT from the handler map must reach ExportTaskHandler.

    The dispatcher->handler wiring had zero coverage (mutmut slice #3: both
    _handle_export mutants uncovered). The handler with a default context has
    no db, so a valid dispatch ends in the handler's guarded FAILED path —
    proving the task crossed the whole wiring.
    """
    d = _dispatcher()
    t = _task(CollectionTaskType.EXPORT, task_id=7, payload=ExportTaskPayload(channel_id=42))
    await d._dispatch(t)
    call = d._tasks.update_collection_task.call_args
    assert call[0][0] == 7
    assert call[0][1] == CollectionTaskStatus.FAILED
    assert "Export environment not configured" in call[1]["error"]
