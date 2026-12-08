from __future__ import annotations

import logging
import time

from tg_agent.models import (
    CollectionTask,
    CollectionTaskStatus,
    CollectionTaskType,
    PipelinePublishMode,
    PipelineRunTaskPayload,
)
from tg_agent.services.task_handlers.base import (
    TaskHandlerContext,
    build_content_generation_service,
    withdraw_cancelled_draft,
)
from tg_agent.utils.errors import error_text

logger = logging.getLogger(__name__)


class PipelineTaskHandler:
    task_types = (CollectionTaskType.PIPELINE_RUN,)

    def __init__(self, context: TaskHandlerContext):
        self._context = context

    async def handle(self, task: CollectionTask) -> None:
        await self.handle_pipeline_run(task)

    async def handle_pipeline_run(self, task: CollectionTask) -> None:
        ctx = self._context
        if task.id is None:
            return

        payload = task.payload
        if not isinstance(payload, PipelineRunTaskPayload):
            await ctx.tasks.update_collection_task(
                task.id,
                CollectionTaskStatus.FAILED,
                error="Invalid PIPELINE_RUN payload",
            )
            return

        if not ctx.pipeline_bundle or not ctx.search_engine or not ctx.db:
            await ctx.tasks.update_collection_task(
                task.id,
                CollectionTaskStatus.FAILED,
                error="Pipeline execution environment not configured",
            )
            return

        pipeline_id = payload.pipeline_id
        run_id: int | None = None
        try:
            from tg_agent.services.pipeline_service import PipelineService

            svc = PipelineService(ctx.pipeline_bundle)
            pipeline = await svc.get(pipeline_id)
            if pipeline is None:
                await ctx.tasks.update_collection_task(
                    task.id,
                    CollectionTaskStatus.COMPLETED,
                    note=f"Pipeline id={pipeline_id} not found",
                )
                return

            db = ctx.db
            gen = await build_content_generation_service(ctx)
            started_at = time.monotonic()
            try:
                run = await gen.generate(
                    pipeline=pipeline,
                    model=pipeline.llm_model,
                    dry_run=payload.dry_run,
                    since_hours=payload.since_hours,
                )
                run_id = run.id
                # Issue #2208: this handler publishes nothing itself, but an
                # AUTO run is approved the moment its generation ends — without
                # the #2043 gate the next CONTENT_PUBLISH batch delivered the
                # draft of a task cancelled while the generation ran.
                effective_mode = (run.metadata or {}).get(
                    "effective_publish_mode", pipeline.publish_mode.value
                )
                auto_draft = effective_mode == PipelinePublishMode.AUTO.value
                if auto_draft and await withdraw_cancelled_draft(ctx, task.id, run):
                    return
                updated = await ctx.tasks.update_collection_task(
                    task.id,
                    CollectionTaskStatus.COMPLETED,
                    messages_collected=run.result_count,
                    note=f"Pipeline run id={run_id}",
                )
                if updated == 0:
                    # The #633 guard refused the write: a cancellation landed
                    # between the gate's read and here (or the row is gone). The
                    # gate once more on the refusal closes that window — once
                    # this write lands, the task is terminal and a later cancel
                    # is refused.
                    if auto_draft:
                        await withdraw_cancelled_draft(ctx, task.id, run)
                    return
                logger.info(
                    "PIPELINE_RUN completed: pipeline_id=%d run_id=%s result_count=%s dry_run=%s elapsed=%.1fs",
                    pipeline_id,
                    run_id,
                    run.result_count,
                    payload.dry_run,
                    time.monotonic() - started_at,
                )
            except Exception as exc:
                logger.exception("Pipeline run failed for pipeline_id=%d run_id=%s", pipeline_id, run_id)
                if run_id is not None:
                    await db.repos.generation_runs.set_status(run_id, "failed")
                await ctx.tasks.update_collection_task(
                    task.id,
                    CollectionTaskStatus.FAILED,
                    error=error_text(exc),
                )
        except Exception as exc:
            logger.exception("Pipeline run handler failed for pipeline_id=%d", pipeline_id)
            if run_id is not None:
                await ctx.db.repos.generation_runs.set_status(run_id, "failed")
            await ctx.tasks.update_collection_task(
                task.id,
                CollectionTaskStatus.FAILED,
                error=error_text(exc),
            )
