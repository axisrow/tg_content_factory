from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Awaitable, Callable
from typing import TYPE_CHECKING

from apscheduler.schedulers.asyncio import AsyncIOScheduler
from apscheduler.triggers.interval import IntervalTrigger

from tg_agent.config import SchedulerConfig
from tg_agent.database.bundles import PipelineBundle, SchedulerBundle, SearchQueryBundle
from tg_agent.live_runtime_pause import LiveRuntimePauseGate
from tg_agent.settings_utils import parse_int_setting
from tg_agent.utils.asyncio import make_log_task_exception_callback

if TYPE_CHECKING:
    from tg_agent.services.task_enqueuer import TaskEnqueuer

logger = logging.getLogger(__name__)


_log_task_exception = make_log_task_exception_callback(
    logger,
    level="error",
    message="Background task %s failed: %s",
    include_exception_in_message=True,
    exc_info=False,
)


def _at_least_one_minute(minutes: int, setting_name: str) -> int:
    """APScheduler runs a zero interval every second (#2051): the floor is one minute.

    Guards the value wherever it comes from — the settings DB, another writer,
    config.yaml.
    """
    if minutes < 1:
        logger.warning(
            "%s = %d is below one minute; scheduling every minute instead", setting_name, minutes
        )
        return 1
    return minutes


class SchedulerManager:
    def __init__(
        self,
        config: SchedulerConfig | None = None,
        *,
        scheduler_bundle: SchedulerBundle | None = None,
        search_query_bundle: SearchQueryBundle | None = None,
        task_enqueuer: TaskEnqueuer | None = None,
        pipeline_bundle: PipelineBundle | None = None,
        warm_dialogs_callback: Callable[[], Awaitable[None]] | None = None,
        live_runtime_pause_gate: LiveRuntimePauseGate | None = None,
        resolve_backoff_callback: Callable[[], int] | None = None,
    ):
        if config is None:
            config = SchedulerConfig()
        self._config = config
        self._task_enqueuer = task_enqueuer
        self._scheduler_bundle = scheduler_bundle
        self._sq_bundle = search_query_bundle
        self._pipeline_bundle = pipeline_bundle
        self._warm_dialogs_callback = warm_dialogs_callback
        self._live_runtime_pause_gate = live_runtime_pause_gate
        self._resolve_backoff_callback = resolve_backoff_callback
        self._scheduler: AsyncIOScheduler | None = None
        self._job_id = "collect_all"
        self._photo_due_job_id = "photo_due"
        self._photo_auto_job_id = "photo_auto"
        self._ping_due_job_id = "ping_due"
        self._warm_dialogs_job_id = "warm_all_dialogs"
        self._warm_dialogs_interval_minutes: int = 1440  # 24 hours default
        self._current_interval_minutes: int = config.collect_interval_minutes
        self._bg_task: asyncio.Task | None = None
        self._stop_event = asyncio.Event()
        self._jobs_cache: dict[str, object] = {}
        self._jobs_cache_ts: float = 0.0
        # start / stop / restart take it in turn (#2373): the bootstrap's start and
        # a queued reconcile's restart drove one manager at once.
        self._lifecycle_lock = asyncio.Lock()

    @property
    def is_running(self) -> bool:
        return self._scheduler is not None and self._scheduler.running

    @property
    def interval_minutes(self) -> int:
        return self._current_interval_minutes

    async def is_job_enabled(self, job_id: str) -> bool:
        """Return True if the job is not explicitly disabled in settings."""
        if not self._scheduler_bundle:
            return True
        val = await self._scheduler_bundle.get_setting(f"scheduler_job_disabled:{job_id}")
        return val != "1"

    async def sync_job_state(self, job_id: str, enabled: bool) -> None:
        """Live add or remove a job from the running scheduler."""
        if not self._scheduler or not self._scheduler.running:
            return
        if not enabled:
            try:
                self._scheduler.remove_job(job_id)
            except Exception:
                pass
            return
        if job_id == self._job_id:
            self._scheduler.add_job(
                self._run_collection,
                IntervalTrigger(minutes=self._current_interval_minutes),
                id=job_id,
                replace_existing=True,
            )
        elif job_id == self._photo_due_job_id and self._task_enqueuer:
            self._scheduler.add_job(
                self._run_photo_due,
                IntervalTrigger(minutes=1),
                id=job_id,
                replace_existing=True,
            )
        elif job_id == self._photo_auto_job_id and self._task_enqueuer:
            self._scheduler.add_job(
                self._run_photo_auto,
                IntervalTrigger(minutes=1),
                id=job_id,
                replace_existing=True,
            )
        elif job_id == self._ping_due_job_id and self._task_enqueuer:
            self._scheduler.add_job(
                self._run_ping_due,
                IntervalTrigger(hours=1),
                id=job_id,
                replace_existing=True,
            )
        elif job_id == self._warm_dialogs_job_id and self._warm_dialogs_callback:
            self._scheduler.add_job(
                self._run_warm_dialogs,
                IntervalTrigger(minutes=self._warm_dialogs_interval_minutes),
                id=job_id,
                replace_existing=True,
            )
        elif job_id.startswith("sq_"):
            await self.sync_search_query_jobs()
        elif job_id.startswith(("pipeline_run_", "content_generate_")):
            await self.sync_pipeline_jobs()

    async def load_settings(self) -> None:
        """Load persisted settings from DB without starting the scheduler."""
        if not self._scheduler_bundle:
            return
        saved = await self._scheduler_bundle.get_setting("collect_interval_minutes")
        self._current_interval_minutes = _at_least_one_minute(
            parse_int_setting(
                saved,
                setting_name="collect_interval_minutes",
                default=self._config.collect_interval_minutes,
                logger=logger,
            ),
            "collect_interval_minutes",
        )

    async def start(self) -> None:
        """Start the scheduler from the stored settings; a running one is left alone.

        ``start``, ``stop`` and ``restart`` take one lock (#2373): two coroutines
        drove the manager at once — the bootstrap's start and a queued
        reconcile's restart — both saw "not running", replaced ``_scheduler``
        across each other's awaits, and the later ``AsyncIOScheduler.start()``
        raised ``SchedulerAlreadyRunningError``. Serialised, the second caller
        finds the state the first left and acts on that.
        """
        async with self._lifecycle_lock:
            await self._start_locked()

    async def _start_locked(self) -> None:
        if self._scheduler is not None and self._scheduler.running:
            logger.warning("Scheduler already running")
            return

        self._stop_event.clear()
        if self._scheduler is not None:
            try:
                self._scheduler.shutdown(wait=False)
            except Exception:
                pass

        self._scheduler = AsyncIOScheduler()
        if self._scheduler_bundle:
            saved_interval = await self._scheduler_bundle.get_setting("collect_interval_minutes")
        else:
            saved_interval = None
        collect_interval = _at_least_one_minute(
            parse_int_setting(
                saved_interval,
                setting_name="collect_interval_minutes",
                default=self._config.collect_interval_minutes,
                logger=logger,
            ),
            "collect_interval_minutes",
        )
        self._current_interval_minutes = collect_interval
        if await self.is_job_enabled(self._job_id):
            self._scheduler.add_job(
                self._run_collection,
                IntervalTrigger(minutes=collect_interval),
                id=self._job_id,
                replace_existing=True,
            )
            logger.info("Registered job %s (every %d min)", self._job_id, collect_interval)
        else:
            logger.info("Job %s is disabled, skipping registration", self._job_id)

        if self._sq_bundle:
            await self.sync_search_query_jobs()

        if self._pipeline_bundle:
            await self.sync_pipeline_jobs()

        if self._task_enqueuer is not None:
            if await self.is_job_enabled(self._photo_due_job_id):
                self._scheduler.add_job(
                    self._run_photo_due,
                    IntervalTrigger(minutes=1),
                    id=self._photo_due_job_id,
                    replace_existing=True,
                )
                logger.info("Registered job %s (every 1 min)", self._photo_due_job_id)
            else:
                logger.info("Job %s is disabled, skipping registration", self._photo_due_job_id)
            if await self.is_job_enabled(self._photo_auto_job_id):
                self._scheduler.add_job(
                    self._run_photo_auto,
                    IntervalTrigger(minutes=1),
                    id=self._photo_auto_job_id,
                    replace_existing=True,
                )
                logger.info("Registered job %s (every 1 min)", self._photo_auto_job_id)
            else:
                logger.info("Job %s is disabled, skipping registration", self._photo_auto_job_id)
            if await self.is_job_enabled(self._ping_due_job_id):
                self._scheduler.add_job(
                    self._run_ping_due,
                    IntervalTrigger(hours=1),
                    id=self._ping_due_job_id,
                    replace_existing=True,
                )
                logger.info("Registered job %s (every 1 hour)", self._ping_due_job_id)
            else:
                logger.info("Job %s is disabled, skipping registration", self._ping_due_job_id)

        if self._warm_dialogs_callback:
            if self._scheduler_bundle:
                saved_warm = await self._scheduler_bundle.get_setting(
                    "warm_dialogs_interval_minutes"
                )
            else:
                saved_warm = None
            self._warm_dialogs_interval_minutes = _at_least_one_minute(
                parse_int_setting(
                    saved_warm,
                    setting_name="warm_dialogs_interval_minutes",
                    default=1440,
                    logger=logger,
                ),
                "warm_dialogs_interval_minutes",
            )
            if await self.is_job_enabled(self._warm_dialogs_job_id):
                self._scheduler.add_job(
                    self._run_warm_dialogs,
                    IntervalTrigger(minutes=self._warm_dialogs_interval_minutes),
                    id=self._warm_dialogs_job_id,
                    replace_existing=True,
                )
                logger.info(
                    "Registered job %s (every %d min)",
                    self._warm_dialogs_job_id,
                    self._warm_dialogs_interval_minutes,
                )
            else:
                logger.info(
                    "Job %s is disabled, skipping registration", self._warm_dialogs_job_id
                )

        self._scheduler.start()
        total_jobs = len(self._scheduler.get_jobs())
        logger.info("Scheduler started with %d jobs, collecting every %d min", total_jobs, collect_interval)

    async def stop(self) -> None:
        """Stop the scheduler; one asked for during a start in flight waits for it
        and then stops what it built (#2373)."""
        async with self._lifecycle_lock:
            await self._stop_locked()

    async def _stop_locked(self) -> None:
        self._stop_event.set()
        if self._bg_task and not self._bg_task.done():
            self._bg_task.cancel()
            try:
                await self._bg_task
            except asyncio.CancelledError:
                pass
        self._bg_task = None

        if self._scheduler is None or not self._scheduler.running:
            return
        job_count = len(self._scheduler.get_jobs())
        self._scheduler.shutdown(wait=False)
        self._scheduler = None
        logger.info("Scheduler stopped, %d jobs removed", job_count)

    async def restart(self) -> bool:
        """Stop + reload + start while keeping unchanged jobs' deadlines (#2230).

        A fresh ``AsyncIOScheduler`` computes every deadline as now + interval:
        a reconcile for one job (a job-toggle, a set-interval) pushed every
        other job's imminent run a full interval away. Deadlines captured
        before the stop are restored on the new scheduler — but only for jobs
        whose trigger interval did not change: a changed interval, like a newly
        registered job, computes its own fresh deadline.

        Answers whether a running scheduler was restarted — ``False`` when the
        scheduler was only started. Like ``start`` and ``stop`` it runs under
        the lifecycle lock (#2373): a reconcile that lands while the bootstrap
        is still starting the scheduler waits for it and then restarts it, so
        the settings are applied whatever order the two come in.
        """
        async with self._lifecycle_lock:
            deadlines = self._capture_deadlines()
            was_running = self.is_running
            if was_running:
                await self._stop_locked()
            await self.load_settings()
            await self._start_locked()
            self._restore_deadlines(deadlines)
        return was_running

    def _capture_deadlines(self) -> dict[str, tuple[object, object]]:
        """job_id -> (trigger interval, next_run_time) of the live scheduler."""
        if self._scheduler is None or not self._scheduler.running:
            return {}
        return {
            job.id: (getattr(job.trigger, "interval", None), job.next_run_time)
            for job in self._scheduler.get_jobs()
        }

    def _restore_deadlines(self, deadlines: dict[str, tuple[object, object]]) -> None:
        if not deadlines or self._scheduler is None or not self._scheduler.running:
            return
        for job in self._scheduler.get_jobs():
            captured = deadlines.get(job.id)
            if captured is None or captured[1] is None:
                continue
            interval, next_run_time = captured
            if getattr(job.trigger, "interval", None) != interval:
                continue
            try:
                self._scheduler.modify_job(job.id, next_run_time=next_run_time)
            except Exception:
                logger.exception("Failed to preserve next run of job %s across restart", job.id)

    def update_interval(self, minutes: int) -> None:
        minutes = _at_least_one_minute(minutes, "collect_interval_minutes")
        self._current_interval_minutes = minutes
        if self._scheduler and self._scheduler.running:
            if self._scheduler.get_job(self._job_id) is not None:
                self._scheduler.reschedule_job(self._job_id, trigger=IntervalTrigger(minutes=minutes))
                logger.info("Collection interval updated to %d minutes", minutes)
            else:
                logger.info("Collection interval stored as %d min (job disabled, will apply on re-enable)", minutes)

    def get_job_next_run(self, job_id: str):
        """Return next_run_time for a scheduled job, or None if missing."""
        if self._scheduler is None:
            return None
        # Prefer scheduler.get_job if available
        try:
            job = self._scheduler.get_job(job_id)
            if job is None:
                return None
            return getattr(job, "next_run_time", None)
        except Exception:
            # Fallback: scan jobs list for compatibility with fake schedulers in tests
            try:
                for job in self._scheduler.get_jobs():
                    if getattr(job, "id", None) == job_id:
                        return getattr(job, "next_run_time", None)
            except Exception:
                return None
        return None

    def get_all_jobs_next_run(self) -> dict[str, object]:
        """Return dict of job_id -> next_run_time for all scheduled jobs (TTL-cached 5s)."""
        if self._scheduler is None:
            return {}
        now = time.monotonic()
        if now - self._jobs_cache_ts < 5.0:
            return self._jobs_cache
        try:
            jobs = self._scheduler.get_jobs()
            self._jobs_cache = {job.id: getattr(job, "next_run_time", None) for job in jobs}
            self._jobs_cache_ts = now
            return self._jobs_cache
        except Exception:
            # Empty dict renders an empty scheduler page; without a log the APScheduler
            # failure is invisible. The warm-dialogs path in this file already logs (#676).
            logger.exception("Scheduler: failed to list APScheduler jobs")
            return {}

    async def trigger_now(self) -> dict:
        return await self._run_collection(background=False)

    async def trigger_background(self) -> bool:
        """Fire-and-forget collection run; False when one is already in flight."""
        if self._bg_task and not self._bg_task.done():
            return False
        self._bg_task = asyncio.create_task(self._run_collection(background=False))
        return True

    async def trigger_warm_background(self) -> None:
        """Fire-and-forget dialog cache warm run."""
        task = asyncio.create_task(
            self._run_warm_dialogs(background=False),
            name="warm_all_dialogs_manual",
        )
        task.add_done_callback(_log_task_exception)

    async def _wait_if_paused_background_job(self, job_name: str) -> bool:
        if self._live_runtime_pause_gate is None or not self._live_runtime_pause_gate.is_paused:
            return True
        logger.info(
            "Scheduler: waiting to run %s while agent request is using live Telegram runtime",
            job_name,
        )
        resumed = await self._live_runtime_pause_gate.wait_if_paused(stop_event=self._stop_event)
        if resumed:
            logger.info("Scheduler: resumed %s after agent request released live Telegram runtime", job_name)
        return resumed

    async def _run_warm_dialogs(self, background: bool = True) -> None:
        if background and not await self._wait_if_paused_background_job("warm_all_dialogs"):
            return
        if not self._warm_dialogs_callback:
            return
        logger.info("Scheduler: starting dialog cache warm")
        try:
            await self._warm_dialogs_callback()
            logger.info("Scheduler: dialog cache warm complete")
        except Exception:
            logger.exception("Scheduler: dialog cache warm failed")

    async def _run_collection(self, background: bool = True) -> dict:
        """Enqueue all channels for collection."""
        if background and not await self._wait_if_paused_background_job("collect_all"):
            return {"enqueued": 0, "skipped": 0, "total": 0, "errors": 1}
        logger.info("Starting scheduled collection")
        if not self._task_enqueuer:
            return {"enqueued": 0, "skipped": 0, "total": 0, "errors": 0}
        resolve_backoff_sec = 0
        if self._resolve_backoff_callback:
            try:
                resolve_backoff_sec = self._resolve_backoff_callback()
            except Exception:
                logger.warning("resolve_backoff_callback failed", exc_info=True)
        try:
            result = await self._task_enqueuer.enqueue_all_channels(
                resolve_backoff_remaining_sec=resolve_backoff_sec,
            )
            stats = {
                "enqueued": result.queued_count,
                "skipped": result.skipped_existing_count,
                "total": result.total_candidates,
                "skipped_backoff": result.skipped_backoff_count,
                "errors": 0,
            }
            logger.info("Scheduled collection enqueued: %s", stats)
            return stats
        except Exception:
            logger.exception("Collection enqueue failed")
            return {"enqueued": 0, "skipped": 0, "total": 0, "errors": 1}

    async def sync_search_query_jobs(self) -> None:
        if not self._sq_bundle or not self._scheduler:
            return

        all_active = await self._sq_bundle.get_all(active_only=True)
        active_queries = [sq for sq in all_active if sq.track_stats]
        active_ids = {f"sq_{sq.id}" for sq in active_queries}

        existing_jobs = self._scheduler.get_jobs()
        for job in existing_jobs:
            if job.id.startswith("sq_") and (
                job.id not in active_ids or not await self.is_job_enabled(job.id)
            ):
                self._scheduler.remove_job(job.id)
                logger.info("Removed search query job %s", job.id)

        for sq in active_queries:
            job_id = f"sq_{sq.id}"
            if not await self.is_job_enabled(job_id):
                continue
            self._scheduler.add_job(
                self._run_search_query,
                IntervalTrigger(minutes=sq.interval_minutes),
                id=job_id,
                replace_existing=True,
                args=[sq.id],
            )
        logger.info("Synced %d search query jobs", len(active_queries))

    async def sync_pipeline_jobs(self) -> None:
        """Sync scheduler jobs with active content pipelines.

        Ensures there is a periodic job for each enabled pipeline and removes jobs
        for pipelines that are no longer active.
        """
        if not self._pipeline_bundle or not self._scheduler:
            return

        all_active = await self._pipeline_bundle.get_all(active_only=True)
        active_pipelines = [p for p in all_active if p.is_active]
        active_gen_ids = {f"content_generate_{p.id}" for p in active_pipelines if p.id is not None}

        await self._canonicalize_legacy_pipeline_disabled_state(active_pipelines)

        existing_jobs = self._scheduler.get_jobs()
        for job in existing_jobs:
            # pipeline_run_ is no longer a periodic job — content_generate_ is the
            # single periodic job per pipeline (it handles effective_publish_mode +
            # AUTO publish). Registering both fired generation twice per interval
            # (audit #835/2). Drop any leftover periodic pipeline_run_ jobs;
            # PIPELINE_RUN stays for explicit one-off / dry-run triggers only.
            if job.id.startswith("pipeline_run_"):
                self._scheduler.remove_job(job.id)
                logger.info("Removed deprecated periodic pipeline job %s", job.id)
            if job.id.startswith("content_generate_") and (
                job.id not in active_gen_ids or not await self.is_job_enabled(job.id)
            ):
                self._scheduler.remove_job(job.id)
                logger.info("Removed content_generate job %s", job.id)

        for p in active_pipelines:
            if p.id is None:
                continue
            gen_job_id = f"content_generate_{p.id}"
            if await self.is_job_enabled(gen_job_id):
                self._scheduler.add_job(
                    self._run_content_generate_job,
                    IntervalTrigger(minutes=p.generate_interval_minutes),
                    id=gen_job_id,
                    replace_existing=True,
                    args=[p.id],
                )
        logger.info("Synced %d pipeline jobs", len(active_pipelines))

    async def _canonicalize_legacy_pipeline_disabled_state(self, active_pipelines: list) -> None:
        """One-time migration of the pre-#835/2 split per-pipeline disabled state.

        Before #835/2 both pipeline_run_<id> and content_generate_<id> were independently
        registered and toggleable. An operator could disable content_generate_<id> (to stop the
        duplicate generation) while leaving pipeline_run_<id> enabled — the live job. Now that
        content_generate_ is the SINGLE periodic job, honoring that stale content_generate_
        disabled flag would silently leave the pipeline with no periodic job. So for each active
        pipeline where content_generate_ is disabled but pipeline_run_ is NOT, clear the
        content_generate_ disabled flag (pipeline_run_ was the operator's live toggle). Guarded by
        a one-time settings flag so a later deliberate disable is never re-enabled.

        The flag alone does not tell intent apart (#1315): on a fresh DB, a restored dump or a
        reset flag, a deliberate disable of content_generate_ looks exactly like the legacy
        split. Every toggle since #1315 journals its decision, so a journaled key is never
        legacy state and is left alone.
        """
        if not self._scheduler_bundle:
            return
        already = await self._scheduler_bundle.get_setting("scheduler_pipeline_jobs_canonicalized")
        if already == "1":
            return
        for p in active_pipelines:
            if p.id is None:
                continue
            gen_key = f"scheduler_job_disabled:content_generate_{p.id}"
            gen_disabled = await self._scheduler_bundle.get_setting(gen_key)
            run_disabled = await self._scheduler_bundle.get_setting(f"scheduler_job_disabled:pipeline_run_{p.id}")
            if gen_disabled == "1" and run_disabled != "1":
                if await self._scheduler_bundle.settings.has_setting_decision(gen_key):
                    logger.info(
                        "Kept deliberate disable of content_generate_%d: journaled decision, not legacy state",
                        p.id,
                    )
                    continue
                # pipeline_run_ was the live toggle; content_generate_ is now canonical → enable it.
                await self._scheduler_bundle.set_setting(gen_key, "0")
                logger.info(
                    "Canonicalized legacy disabled state for pipeline %d: re-enabled content_generate_%d",
                    p.id,
                    p.id,
                )
        await self._scheduler_bundle.set_setting("scheduler_pipeline_jobs_canonicalized", "1")

    async def _run_pipeline_job(self, pipeline_id: int) -> None:
        """Enqueue a pipeline run task for the given pipeline id."""
        if not await self._wait_if_paused_background_job(f"pipeline_run_{pipeline_id}"):
            return
        if not self._task_enqueuer:
            return
        try:
            await self._task_enqueuer.enqueue_pipeline_run(pipeline_id)
        except Exception:
            logger.exception("Error enqueuing pipeline run for pipeline_id=%d", pipeline_id)

    async def _run_content_generate_job(self, pipeline_id: int) -> None:
        """Enqueue a CONTENT_GENERATE task for the given pipeline id."""
        if not await self._wait_if_paused_background_job(f"content_generate_{pipeline_id}"):
            return
        if not self._task_enqueuer:
            return
        try:
            await self._task_enqueuer.enqueue_content_generate(pipeline_id)
        except Exception:
            logger.exception("Error enqueuing CONTENT_GENERATE for pipeline_id=%d", pipeline_id)

    async def _run_search_query(self, sq_id: int) -> None:
        """Enqueue SQ_STATS task for a search query."""
        if not await self._wait_if_paused_background_job(f"sq_{sq_id}"):
            return
        if not self._task_enqueuer:
            return
        try:
            await self._task_enqueuer.enqueue_sq_stats(sq_id)
        except Exception:
            logger.exception("Error enqueuing SQ_STATS for sq_id=%d", sq_id)

    async def _run_photo_due(self) -> dict:
        if not await self._wait_if_paused_background_job("photo_due"):
            return {"enqueued": False}
        if not self._task_enqueuer:
            return {"processed": 0}
        try:
            await self._task_enqueuer.enqueue_photo_due()
        except Exception:
            logger.exception("Error enqueuing photo_due")
        return {"enqueued": True}

    async def _run_photo_auto(self) -> dict:
        if not await self._wait_if_paused_background_job("photo_auto"):
            return {"enqueued": False}
        if not self._task_enqueuer:
            return {"jobs": 0}
        try:
            await self._task_enqueuer.enqueue_photo_auto()
        except Exception:
            logger.exception("Error enqueuing photo_auto")
        return {"enqueued": True}

    async def _run_ping_due(self) -> dict:
        """Hourly check for dormant DM pings — real-time is not required (#1415)."""
        if not await self._wait_if_paused_background_job("ping_due"):
            return {"enqueued": False}
        if not self._task_enqueuer:
            return {"checked": 0}
        try:
            await self._task_enqueuer.enqueue_ping_due()
        except Exception:
            logger.exception("Error enqueuing ping_due")
        return {"enqueued": True}

    async def get_potential_jobs(self) -> list[dict]:
        """Return jobs that would be registered on start (for UI when scheduler is stopped)."""
        jobs: list[dict] = [
            {"job_id": "collect_all", "interval_minutes": self._current_interval_minutes},
        ]
        if self._task_enqueuer is not None:
            jobs.append({"job_id": "photo_due", "interval_minutes": 1})
            jobs.append({"job_id": "photo_auto", "interval_minutes": 1})
            jobs.append({"job_id": "ping_due", "interval_minutes": 60})
        if self._sq_bundle:
            try:
                all_active = await self._sq_bundle.get_all(active_only=True)
                for sq in all_active:
                    if sq.track_stats:
                        jobs.append({
                            "job_id": f"sq_{sq.id}",
                            "interval_minutes": sq.interval_minutes,
                        })
            except Exception:
                logger.exception("Error fetching search queries for potential jobs")
        if self._pipeline_bundle:
            try:
                active_pipelines = await self._pipeline_bundle.get_all(active_only=True)
                for p in active_pipelines:
                    if p.id is not None and p.is_active:
                        # Only content_generate_ is a periodic job now (#835/2). Do NOT advertise
                        # pipeline_run_ as a togglable potential job: sync_pipeline_jobs always
                        # removes it, so disabling that UI/CLI row would only write a dead
                        # scheduler_job_disabled:pipeline_run_<id> key while content_generate_
                        # keeps generating/auto-publishing — an operator would think they disabled
                        # generation when it is still running.
                        jobs.append({
                            "job_id": f"content_generate_{p.id}",
                            "interval_minutes": p.generate_interval_minutes,
                        })
            except Exception:
                logger.exception("Error fetching pipelines for potential jobs")
        if self._warm_dialogs_callback is not None:
            jobs.append({
                "job_id": self._warm_dialogs_job_id,
                "interval_minutes": self._warm_dialogs_interval_minutes,
            })
        return jobs
