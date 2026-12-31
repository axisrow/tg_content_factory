from __future__ import annotations

import asyncio
import logging
import time
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Awaitable, Callable, TypeVar

from tg_agent.database import DatabaseBusyError
from tg_agent.database.bundles import ChannelBundle, PipelineBundle, SearchQueryBundle
from tg_agent.database.repositories.collection_tasks import CollectionTasksRepository
from tg_agent.live_runtime_pause import LiveRuntimePauseGate
from tg_agent.models import CollectionTask, CollectionTaskStatus, CollectionTaskType
from tg_agent.runtime import wake
from tg_agent.services.task_handlers import (
    ContentTaskHandler,
    DraftNotifyTaskHandler,
    ExportTaskHandler,
    FilterAnalyzeTaskHandler,
    PhotoTaskHandler,
    PingTaskHandler,
    PipelineTaskHandler,
    SeedingTaskHandler,
    StatsTaskHandler,
    TaskHandlerContext,
    TranslationTaskHandler,
)
from tg_agent.services.task_handlers.base import build_image_service
from tg_agent.telegram.collector import Collector

if TYPE_CHECKING:
    from tg_agent.config import AppConfig
    from tg_agent.database import Database
    from tg_agent.search.engine import SearchEngine
    from tg_agent.services.image_generation_service import ImageGenerationService
    from tg_agent.services.photo_auto_upload_service import PhotoAutoUploadService
    from tg_agent.services.photo_task_service import PhotoTaskService
    from tg_agent.services.ping_monitor_service import PingMonitorService
    from tg_agent.services.seeding_publisher import SeedingPublisherService
    from tg_agent.telegram.client_pool import ClientPool
    from tg_agent.telegram.notifier import Notifier

logger = logging.getLogger(__name__)
TTaskHandler = TypeVar("TTaskHandler")
_TaskDispatchHandler = Callable[[CollectionTask], Awaitable[None]]

_HANDLER_CLASSES = (
    StatsTaskHandler,
    FilterAnalyzeTaskHandler,
    PhotoTaskHandler,
    PingTaskHandler,
    PipelineTaskHandler,
    ContentTaskHandler,
    TranslationTaskHandler,
    ExportTaskHandler,
    SeedingTaskHandler,
    DraftNotifyTaskHandler,
)

HANDLED_TYPES = [
    task_type.value
    for handler_cls in _HANDLER_CLASSES
    for task_type in handler_cls.task_types
]
# FILTER_ANALYZE is intentionally NOT here: with auto_delete_filtered=1 it
# purges messages after applying filters, so a crash-requeued rerun would
# re-analyze the already-purged channels (now with empty history) and silently
# unfilter them (Codex review on #823). Treated as side-effecting instead.
_DB_BUSY_REQUEUE_TASK_TYPES = (
    CollectionTaskType.STATS_ALL,
    CollectionTaskType.SQ_STATS,
)
_DB_BUSY_REQUEUE_TYPE_VALUES = [task_type.value for task_type in _DB_BUSY_REQUEUE_TASK_TYPES]
_DB_BUSY_NON_RETRY_TYPE_VALUES = [
    task_type for task_type in HANDLED_TYPES if task_type not in _DB_BUSY_REQUEUE_TYPE_VALUES
]
_DB_BUSY_NON_RETRY_ERROR = (
    "Task hit a transient database lock after it started; not retried automatically "
    "because it may have external side effects"
)
_DB_BUSY_NON_RETRY_NOTE = "Not retried after transient database lock"
# At startup no lock is involved: a task still RUNNING was left by the worker
# that stopped before it finished (#2037). Like a lock failure it is not retried.
_INTERRUPTED_ON_STARTUP_ERROR = (
    "Task was interrupted by the worker stopping (restart or crash); "
    "not retried automatically because it may have external side effects"
)
_INTERRUPTED_ON_STARTUP_NOTE = "Not retried after the worker stopped"
# The dispatcher's tick releases expired publish claims (#2344) at most this
# often: the startup recovery releases them once, the tick finds what a
# publisher that died later left behind.
PUBLISH_CLAIM_SWEEP_INTERVAL_SEC = 60.0


class UnifiedDispatcher:
    """Polls DB for non-CHANNEL_COLLECT tasks and dispatches them to task handlers."""

    __handler_map: dict[CollectionTaskType, _TaskDispatchHandler]

    def __init__(
        self,
        collector: Collector,
        channel_bundle: ChannelBundle,
        tasks_repo: CollectionTasksRepository,
        *,
        sq_bundle: SearchQueryBundle | None = None,
        photo_task_service: PhotoTaskService | None = None,
        photo_auto_upload_service: PhotoAutoUploadService | None = None,
        ping_monitor_service: PingMonitorService | None = None,
        seeding_publisher: SeedingPublisherService | None = None,
        poll_interval_sec: float = 5.0,
        channel_timeout_sec: float = 120.0,
        search_engine: SearchEngine | None = None,
        pipeline_bundle: PipelineBundle | None = None,
        db: Database | None = None,
        client_pool: "ClientPool | None" = None,
        notifier: "Notifier | None" = None,
        config: "AppConfig | None" = None,
        llm_provider_service: object | None = None,
        live_runtime_pause_gate: LiveRuntimePauseGate | None = None,
    ):
        self._collector = collector
        self._channel_bundle = channel_bundle
        self._tasks = tasks_repo
        self._sq_bundle = sq_bundle
        self._photo_task_service = photo_task_service
        self._photo_auto_upload_service = photo_auto_upload_service
        self._ping_monitor_service = ping_monitor_service
        self._seeding_publisher = seeding_publisher
        self._poll_interval_sec = poll_interval_sec
        self._channel_timeout_sec = channel_timeout_sec
        self._search_engine = search_engine
        self._pipeline_bundle = pipeline_bundle
        self._db = db
        self._client_pool = client_pool
        self._notifier = notifier
        self._config = config
        self._llm_provider_service = llm_provider_service
        self._live_runtime_pause_gate = live_runtime_pause_gate
        self._task: asyncio.Task | None = None
        self._stop_event = asyncio.Event()
        self._publish_claims_swept_at: float | None = None

    def _handler_context(self) -> TaskHandlerContext:
        return TaskHandlerContext(
            collector=self._collector,
            channel_bundle=self._channel_bundle,
            tasks=self._tasks,
            stop_event=self._stop_event,
            sq_bundle=self._sq_bundle,
            photo_task_service=self._photo_task_service,
            photo_auto_upload_service=self._photo_auto_upload_service,
            ping_monitor_service=self._ping_monitor_service,
            seeding_publisher=self._seeding_publisher,
            poll_interval_sec=self._poll_interval_sec,
            channel_timeout_sec=self._channel_timeout_sec,
            search_engine=self._search_engine,
            pipeline_bundle=self._pipeline_bundle,
            db=self._db,
            client_pool=self._client_pool,
            notifier=self._notifier,
            config=self._config,
            llm_provider_service=self._llm_provider_service,
        )

    def _handler(self, handler_cls: Callable[[TaskHandlerContext], TTaskHandler]) -> TTaskHandler:
        return handler_cls(self._handler_context())

    async def _build_image_service(self) -> "ImageGenerationService":
        return await build_image_service(self._handler_context())

    async def start(self) -> None:
        if self._task and not self._task.done():
            return
        self._stop_event.clear()
        now = datetime.now(timezone.utc)
        recovered = await self._tasks.requeue_running_generic_tasks_on_startup(
            now, _DB_BUSY_REQUEUE_TYPE_VALUES
        )
        if recovered:
            logger.warning("Recovered %d interrupted retry-safe generic tasks on startup", recovered)
        failed = await self._tasks.fail_running_generic_tasks_on_startup(
            now,
            _DB_BUSY_NON_RETRY_TYPE_VALUES,
            error=_INTERRUPTED_ON_STARTUP_ERROR,
            note=_INTERRUPTED_ON_STARTUP_NOTE,
        )
        if failed:
            logger.warning(
                "Marked %d interrupted side-effecting generic tasks failed on startup",
                failed,
            )
        self._task = asyncio.create_task(self._run_loop())

    async def stop(self) -> None:
        self._stop_event.set()
        if self._task and not self._task.done():
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        self._task = None

    async def _run_loop(self) -> None:
        idle_interval = self._poll_interval_sec
        active_interval = max(1.0, self._poll_interval_sec / 5)
        woken = wake.subscribe(wake.TASKS)
        try:
            await self._run_loop_until_stopped(woken, idle_interval, active_interval)
        finally:
            wake.unsubscribe(wake.TASKS, woken)

    async def _sweep_publish_claims(self) -> None:
        """Release publish claims whose publisher is gone (#2344), at most once a minute.

        The startup recovery releases them once; a publisher that dies later —
        `pipeline publish` claims from its own CLI process — is found here.
        Only the worker builds a dispatcher with a database, so the sweep is
        the worker's.
        """
        if self._db is None:
            return
        now = time.monotonic()
        if (
            self._publish_claims_swept_at is not None
            and now - self._publish_claims_swept_at < PUBLISH_CLAIM_SWEEP_INTERVAL_SEC
        ):
            return
        try:
            released = await self._db.repos.generation_runs.release_expired_publish_claims()
        except DatabaseBusyError:
            # Like a busy claim: back off quietly and ask again on a later tick.
            # Nothing was swept, so the minute has not begun.
            logger.warning("Unified dispatcher: DB busy while releasing expired publish claims")
            return
        self._publish_claims_swept_at = now
        if released:
            logger.warning(
                "Released %d publish claim(s) past their lease whose publisher is gone (#2344)",
                released,
            )

    async def _run_loop_until_stopped(
        self, woken: asyncio.Event, idle_interval: float, active_interval: float
    ) -> None:
        current_interval = idle_interval

        while not self._stop_event.is_set():
            task: CollectionTask | None = None
            try:
                if self._live_runtime_pause_gate is not None:
                    resumed = await self._live_runtime_pause_gate.wait_if_paused(
                        stop_event=self._stop_event,
                    )
                    if not resumed:
                        break
                await self._sweep_publish_claims()
                woken.clear()  # a notify from here on wakes the idle wait below
                task = await self._tasks.claim_next_due_generic_task(
                    datetime.now(timezone.utc), HANDLED_TYPES
                )
                if task is None:
                    current_interval = idle_interval
                    await wake.wait(woken, current_interval)
                    continue

                current_interval = active_interval
                await self._dispatch(task)
            except asyncio.CancelledError:
                raise
            except DatabaseBusyError:
                # Transient lock — back off quietly. Logging a full traceback
                # here floods the log on every contended write.
                await self._handle_database_busy_after_claim(task, current_interval)
                logger.warning("Unified dispatcher: DB busy; backing off %.1fs", current_interval)
                await asyncio.sleep(current_interval)
                continue
            except Exception:
                logger.exception("Unified dispatcher loop failure")
                if task and task.id is not None:
                    try:
                        fresh = await self._tasks.get_collection_task(task.id)
                        if fresh and fresh.status == CollectionTaskStatus.RUNNING:
                            await self._tasks.update_collection_task(
                                task.id,
                                CollectionTaskStatus.FAILED,
                                error="Task failed with unexpected dispatcher error",
                            )
                    except Exception:
                        logger.exception("Failed to mark broken task as failed")
                await asyncio.sleep(current_interval)

    async def _handle_database_busy_after_claim(
        self, task: CollectionTask | None, retry_interval: float
    ) -> None:
        if task is None or task.id is None:
            return
        if task.task_type in _DB_BUSY_REQUEUE_TASK_TYPES:
            # Retain this claim while SQLite is locked. Only retry the status
            # write; the handler may run again only after a fresh queue claim.
            while not self._stop_event.is_set():
                try:
                    await self._tasks.reset_collection_task_to_pending(
                        task.id,
                        note="Retry after transient database lock",
                        expected_claim=task,
                    )
                    return
                except DatabaseBusyError:
                    logger.warning(
                        "Unified dispatcher: DB busy requeueing task %s; retrying in %.1fs",
                        task.id, retry_interval,
                    )
                    await asyncio.sleep(retry_interval)
                except Exception:
                    logger.exception("Failed to requeue DB-busy task %s", task.id)
                    return
            return

        try:
            await self._tasks.update_collection_task(
                task.id,
                CollectionTaskStatus.FAILED,
                error=_DB_BUSY_NON_RETRY_ERROR,
                note=_DB_BUSY_NON_RETRY_NOTE,
            )
        except DatabaseBusyError:
            logger.warning(
                "Unified dispatcher: DB busy while failing side-effecting task %s; "
                "leaving it running for manual inspection",
                task.id,
            )
        except Exception:
            logger.exception("Failed to mark DB-busy side-effecting task %s as failed", task.id)

    def _handler_map(self) -> dict[CollectionTaskType, _TaskDispatchHandler]:
        try:
            return self.__handler_map
        except AttributeError:
            self.__handler_map = {
                CollectionTaskType.STATS_ALL: self._handle_stats_all,
                CollectionTaskType.SQ_STATS: self._handle_sq_stats,
                CollectionTaskType.FILTER_ANALYZE: self._handle_filter_analyze,
                CollectionTaskType.PHOTO_DUE: self._handle_photo_due,
                CollectionTaskType.PHOTO_AUTO: self._handle_photo_auto,
                CollectionTaskType.PING_DUE: self._handle_ping_due,
                CollectionTaskType.SEED_DUE: self._handle_seed_due,
                CollectionTaskType.PIPELINE_RUN: self._handle_pipeline_run,
                CollectionTaskType.CONTENT_GENERATE: self._handle_content_generate,
                CollectionTaskType.CONTENT_PUBLISH: self._handle_content_publish,
                CollectionTaskType.TRANSLATE_BATCH: self._handle_translate_batch,
                CollectionTaskType.EXPORT: self._handle_export,
                CollectionTaskType.DRAFT_NOTIFY: self._handle_draft_notify,
            }
            return self.__handler_map

    async def _dispatch(self, task: CollectionTask) -> None:
        handler = self._handler_map().get(task.task_type)
        if handler is None:
            assert task.id is not None, "Claimed collection task id must be set"
            await self._tasks.update_collection_task(
                task.id,
                CollectionTaskStatus.FAILED,
                error=f"Unknown task type: {task.task_type}",
            )
            return
        await handler(task)

    async def _handle_stats_all(self, task: CollectionTask) -> None:
        await self._handler(StatsTaskHandler).handle_stats_all(task)

    async def _handle_sq_stats(self, task: CollectionTask) -> None:
        await self._handler(StatsTaskHandler).handle_sq_stats(task)

    async def _handle_filter_analyze(self, task: CollectionTask) -> None:
        await self._handler(FilterAnalyzeTaskHandler).handle(task)

    async def _handle_photo_due(self, task: CollectionTask) -> None:
        await self._handler(PhotoTaskHandler).handle_photo_due(task)

    async def _handle_photo_auto(self, task: CollectionTask) -> None:
        await self._handler(PhotoTaskHandler).handle_photo_auto(task)

    async def _handle_ping_due(self, task: CollectionTask) -> None:
        await self._handler(PingTaskHandler).handle(task)

    async def _handle_seed_due(self, task: CollectionTask) -> None:
        await self._handler(SeedingTaskHandler).handle(task)

    async def _handle_pipeline_run(self, task: CollectionTask) -> None:
        await self._handler(PipelineTaskHandler).handle_pipeline_run(task)

    async def _handle_content_generate(self, task: CollectionTask) -> None:
        await self._handler(ContentTaskHandler).handle_content_generate(task)

    async def _handle_content_publish(self, task: CollectionTask) -> None:
        await self._handler(ContentTaskHandler).handle_content_publish(task)

    async def _handle_translate_batch(self, task: CollectionTask) -> None:
        await self._handler(TranslationTaskHandler).handle_translate_batch(task)

    async def _handle_export(self, task: CollectionTask) -> None:
        await self._handler(ExportTaskHandler).handle(task)

    async def _handle_draft_notify(self, task: CollectionTask) -> None:
        await self._handler(DraftNotifyTaskHandler).handle(task)
