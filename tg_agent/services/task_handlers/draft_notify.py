from __future__ import annotations

import logging

from tg_agent.models import (
    CollectionTask,
    CollectionTaskStatus,
    CollectionTaskType,
    PipelinePublishMode,
)
from tg_agent.services.draft_notification_service import DraftNotificationService
from tg_agent.services.task_handlers.base import TaskHandlerContext
from tg_agent.utils.errors import error_text

logger = logging.getLogger(__name__)


class DraftNotifyTaskHandler:
    """DRAFT_NOTIFY (#2061): a second attempt at the moderation alert a draft lost.

    Created only by ``DraftNotificationService``, for a draft whose alert did not
    go out. The alert is owed while the draft still needs moderation — once it
    does not, the task completes without sending.
    """

    task_types = (CollectionTaskType.DRAFT_NOTIFY,)

    def __init__(self, context: TaskHandlerContext):
        self._context = context

    async def handle(self, task: CollectionTask) -> None:
        ctx = self._context
        if task.id is None:
            return

        payload = task.payload
        run_id = payload.get("run_id") if isinstance(payload, dict) else None
        if not isinstance(run_id, int) or isinstance(run_id, bool):
            await ctx.tasks.update_collection_task(
                task.id, CollectionTaskStatus.FAILED, error="Invalid DRAFT_NOTIFY payload"
            )
            return

        if not ctx.db or ctx.notifier is None or ctx.pipeline_bundle is None:
            await ctx.tasks.update_collection_task(
                task.id,
                CollectionTaskStatus.FAILED,
                error="Draft notification environment not configured",
            )
            return

        try:
            run = await ctx.db.repos.generation_runs.get(run_id)
            if run is None or run.moderation_status != "pending" or run.pipeline_id is None:
                # The draft is gone or already moderated: nothing left to alert about.
                await ctx.tasks.update_collection_task(
                    task.id,
                    CollectionTaskStatus.COMPLETED,
                    note=f"Run id={run_id} no longer needs moderation",
                )
                return
            pipeline = await ctx.pipeline_bundle.get_by_id(run.pipeline_id)
            if pipeline is None:
                await ctx.tasks.update_collection_task(
                    task.id,
                    CollectionTaskStatus.COMPLETED,
                    note=f"Pipeline id={run.pipeline_id} not found",
                )
                return
            if pipeline.publish_mode != PipelinePublishMode.MODERATED:
                # The pipeline left moderated mode while the alert waited. Nothing
                # is owed — and the service would answer False without moving this
                # task, so the task is settled here like on every other exit.
                await ctx.tasks.update_collection_task(
                    task.id,
                    CollectionTaskStatus.COMPLETED,
                    note=f"Pipeline id={run.pipeline_id} no longer publishes moderated drafts",
                )
                return
            if await DraftNotificationService(ctx.db, ctx.notifier).notify_new_draft(
                run, pipeline, retry_task_id=task.id
            ):
                await ctx.tasks.update_collection_task(
                    task.id,
                    CollectionTaskStatus.COMPLETED,
                    note=f"Sent draft notification for run id={run_id}",
                )
            # An alert that did not go out again moved this task ahead itself.
        except Exception as exc:
            logger.exception("Draft notify handler failed for run_id=%s", run_id)
            await ctx.tasks.update_collection_task(
                task.id,
                CollectionTaskStatus.FAILED,
                error=error_text(exc),
            )
