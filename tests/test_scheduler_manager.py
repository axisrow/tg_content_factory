import asyncio
from datetime import timedelta
from typing import cast
from unittest.mock import AsyncMock, MagicMock

import pytest
from apscheduler.triggers.interval import IntervalTrigger

from tg_agent.config import SchedulerConfig
from tg_agent.models import SearchQuery
from tg_agent.scheduler.service import SchedulerManager


@pytest.fixture
def mock_bundle():
    bundle = MagicMock()
    bundle.get_setting = AsyncMock(return_value=None)
    return bundle


@pytest.fixture
def mock_sq_bundle():
    bundle = MagicMock()
    bundle.get_all = AsyncMock(return_value=[])
    bundle.get_by_id = AsyncMock()
    bundle.get_fts_daily_stats_for_query = AsyncMock(return_value=[])
    bundle.record_stat = AsyncMock()
    return bundle


@pytest.fixture
def mock_task_enqueuer():
    enqueuer = MagicMock()
    result = MagicMock()
    result.queued_count = 3
    result.skipped_existing_count = 1
    result.total_candidates = 4
    enqueuer.enqueue_all_channels = AsyncMock(return_value=result)
    enqueuer.enqueue_sq_stats = AsyncMock()
    enqueuer.enqueue_photo_due = AsyncMock()
    enqueuer.enqueue_photo_auto = AsyncMock()
    return enqueuer


@pytest.fixture
def scheduler_config():
    return SchedulerConfig(collect_interval_minutes=60)


@pytest.mark.anyio
async def test_scheduler_start_stop(scheduler_config, mock_bundle):
    mgr = SchedulerManager(scheduler_config, scheduler_bundle=mock_bundle)
    await mgr.start()
    assert mgr.is_running
    assert mgr.interval_minutes == 60

    await mgr.stop()
    assert not mgr.is_running


@pytest.mark.anyio
async def test_scheduler_start_already_running(scheduler_config, mock_bundle):
    mgr = SchedulerManager(scheduler_config, scheduler_bundle=mock_bundle)
    await mgr.start()
    original_scheduler = mgr._scheduler
    await mgr.start()  # Should log warning and return early
    assert mgr.is_running
    assert mgr._scheduler is original_scheduler
    await mgr.stop()


@pytest.mark.anyio
async def test_scheduler_start_cleans_stale_scheduler(scheduler_config, mock_bundle):
    """If a previous scheduler exists but is not running, start() should clean it up."""
    mgr = SchedulerManager(scheduler_config, scheduler_bundle=mock_bundle)
    await mgr.start()
    await mgr.stop()
    from apscheduler.schedulers.asyncio import AsyncIOScheduler

    stale = AsyncIOScheduler()
    mgr._scheduler = stale
    assert not stale.running

    await mgr.start()
    assert mgr.is_running
    assert mgr._scheduler is not stale
    await mgr.stop()


@pytest.mark.anyio
async def test_scheduler_update_interval(scheduler_config, mock_bundle):
    mgr = SchedulerManager(scheduler_config, scheduler_bundle=mock_bundle)
    await mgr.start()
    mgr.update_interval(10)
    assert mgr._current_interval_minutes == 10
    await mgr.stop()


@pytest.mark.anyio
async def test_scheduler_trigger_now_with_enqueuer(
    scheduler_config,
    mock_bundle,
    mock_task_enqueuer,
):
    mgr = SchedulerManager(
        scheduler_config,
        scheduler_bundle=mock_bundle,
        task_enqueuer=mock_task_enqueuer,
    )
    res = await mgr.trigger_now()
    assert res["enqueued"] == 3
    mock_task_enqueuer.enqueue_all_channels.assert_called_once()


@pytest.mark.anyio
async def test_scheduler_trigger_now_without_enqueuer(scheduler_config, mock_bundle):
    mgr = SchedulerManager(scheduler_config, scheduler_bundle=mock_bundle)
    res = await mgr.trigger_now()
    assert res["enqueued"] == 0


@pytest.mark.anyio
async def test_scheduler_trigger_background(
    scheduler_config,
    mock_bundle,
    mock_task_enqueuer,
):
    mgr = SchedulerManager(
        scheduler_config,
        scheduler_bundle=mock_bundle,
        task_enqueuer=mock_task_enqueuer,
    )
    await mgr.trigger_background()
    assert mgr._bg_task is not None
    await mgr._bg_task


@pytest.mark.anyio
async def test_run_collection_failure(
    scheduler_config,
    mock_bundle,
    mock_task_enqueuer,
):
    mock_task_enqueuer.enqueue_all_channels.side_effect = Exception("boom")
    mgr = SchedulerManager(
        scheduler_config,
        scheduler_bundle=mock_bundle,
        task_enqueuer=mock_task_enqueuer,
    )
    res = await mgr._run_collection()
    assert res["errors"] == 1


@pytest.mark.anyio
async def test_sync_search_query_jobs(
    scheduler_config,
    mock_bundle,
    mock_sq_bundle,
):
    sq1 = SearchQuery(
        id=1,
        name="q1",
        query="q1",
        track_stats=True,
        interval_minutes=10,
    )
    mock_sq_bundle.get_all.return_value = [sq1]

    mgr = SchedulerManager(
        scheduler_config,
        scheduler_bundle=mock_bundle,
        search_query_bundle=mock_sq_bundle,
    )
    await mgr.start()
    scheduler = mgr._scheduler
    assert scheduler is not None
    await mgr.sync_search_query_jobs()

    jobs = scheduler.get_jobs()
    assert any(j.id == "sq_1" for j in jobs)

    # Remove job
    mock_sq_bundle.get_all.return_value = []
    await mgr.sync_search_query_jobs()
    jobs = scheduler.get_jobs()
    assert not any(j.id == "sq_1" for j in jobs)

    await mgr.stop()


@pytest.mark.anyio
async def test_run_search_query_with_enqueuer(
    scheduler_config,
    mock_bundle,
    mock_task_enqueuer,
):
    mgr = SchedulerManager(
        scheduler_config,
        scheduler_bundle=mock_bundle,
        task_enqueuer=mock_task_enqueuer,
    )
    await mgr._run_search_query(1)
    mock_task_enqueuer.enqueue_sq_stats.assert_called_once_with(1)


@pytest.mark.anyio
async def test_run_search_query_no_enqueuer(scheduler_config, mock_bundle):
    mgr = SchedulerManager(scheduler_config, scheduler_bundle=mock_bundle)
    await mgr._run_search_query(1)  # Should return without error


@pytest.mark.anyio
async def test_saved_interval_from_bundle(mock_bundle):
    mock_bundle.get_setting = AsyncMock(return_value="5")
    config = SchedulerConfig(collect_interval_minutes=60)
    mgr = SchedulerManager(config, scheduler_bundle=mock_bundle)
    await mgr.start()
    assert mgr.interval_minutes == 5
    await mgr.stop()


def _registered_interval(mgr: SchedulerManager, job_id: str) -> timedelta:
    """Interval of a job the running scheduler holds."""
    assert mgr._scheduler is not None
    job = mgr._scheduler.get_job(job_id)
    assert job is not None
    return cast("IntervalTrigger", job.trigger).interval


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("saved", "configured"),
    [("0", 60), ("-5", 60), (None, 0), ("garbage", 0)],
)
async def test_collect_interval_never_goes_below_one_minute(mock_bundle, saved, configured):
    """APScheduler turns a zero interval into one second (#2051).

    Whatever reached the setting — ``settings set``, another writer, config.yaml —
    the registered job never runs more often than once a minute.
    """
    mock_bundle.get_setting.return_value = saved
    config = SchedulerConfig(collect_interval_minutes=configured)
    mgr = SchedulerManager(config, scheduler_bundle=mock_bundle)

    await mgr.load_settings()
    assert mgr.interval_minutes == 1

    await mgr.start()
    try:
        assert _registered_interval(mgr, "collect_all") == timedelta(minutes=1)
    finally:
        await mgr.stop()


@pytest.mark.anyio
async def test_warm_dialogs_interval_never_goes_below_one_minute(mock_bundle):
    async def get_setting(name):
        return "0" if name == "warm_dialogs_interval_minutes" else None

    mock_bundle.get_setting.side_effect = get_setting
    mgr = SchedulerManager(
        SchedulerConfig(),
        scheduler_bundle=mock_bundle,
        warm_dialogs_callback=AsyncMock(),
    )
    await mgr.start()
    try:
        assert _registered_interval(mgr, "warm_all_dialogs") == timedelta(minutes=1)
    finally:
        await mgr.stop()


@pytest.mark.anyio
async def test_update_interval_never_goes_below_one_minute(mock_bundle):
    mgr = SchedulerManager(SchedulerConfig(), scheduler_bundle=mock_bundle)
    await mgr.start()
    try:
        mgr.update_interval(0)
        assert mgr.interval_minutes == 1
        assert _registered_interval(mgr, "collect_all") == timedelta(minutes=1)
    finally:
        await mgr.stop()


# ---------------------------------------------------------------------------
# One manager, two coroutines (#2373)
# ---------------------------------------------------------------------------


class _YieldingSettings:
    """Scheduler settings answered the way the database answers: every read hands
    control to the event loop first, so two coroutines driving one manager
    interleave across each other's awaits."""

    def __init__(self) -> None:
        self.settings: dict[str, str] = {}

    async def get_setting(self, key: str) -> str | None:
        await asyncio.sleep(0)
        return self.settings.get(key)


def _jobs_of(mgr: SchedulerManager) -> list[str]:
    assert mgr._scheduler is not None
    return sorted(job.id for job in mgr._scheduler.get_jobs())


@pytest.mark.anyio
async def test_start_and_restart_at_once_land_one_running_scheduler(scheduler_config):
    """Issue 2373: the bootstrap's start() and a queued reconcile's restart() drove
    the manager at once — both saw "not running", replaced the scheduler across
    each other's awaits, and the later AsyncIOScheduler.start() raised
    SchedulerAlreadyRunningError. The lifecycle is serialised: both land, each
    job is registered once."""
    mgr = SchedulerManager(scheduler_config, scheduler_bundle=_YieldingSettings())
    outcomes = await asyncio.gather(mgr.start(), mgr.restart(), return_exceptions=True)
    try:
        assert [o for o in outcomes if isinstance(o, BaseException)] == []
        assert mgr.is_running
        assert _jobs_of(mgr) == ["collect_all"]
    finally:
        await mgr.stop()


@pytest.mark.anyio
async def test_restart_and_start_at_once_land_one_running_scheduler(scheduler_config):
    """Issue 2373, the other order: the reconcile's restart() is in flight when the
    bootstrap's start() comes — the start finds a running scheduler and leaves it."""
    mgr = SchedulerManager(scheduler_config, scheduler_bundle=_YieldingSettings())
    outcomes = await asyncio.gather(mgr.restart(), mgr.start(), return_exceptions=True)
    try:
        assert [o for o in outcomes if isinstance(o, BaseException)] == []
        assert mgr.is_running
        assert _jobs_of(mgr) == ["collect_all"]
    finally:
        await mgr.stop()


@pytest.mark.anyio
async def test_stop_waits_for_a_start_in_flight(scheduler_config):
    """Issue 2373: a stop that lands while a start is still reading its settings
    waits for it and then stops — it used to return over the half-built scheduler,
    which then started and stayed running."""
    mgr = SchedulerManager(scheduler_config, scheduler_bundle=_YieldingSettings())
    await asyncio.gather(mgr.start(), mgr.stop())
    assert not mgr.is_running
    assert mgr._scheduler is None
