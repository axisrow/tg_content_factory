from __future__ import annotations

import logging
from datetime import datetime, timedelta, timezone

from tg_agent.models import (
    CollectionTask,
    CollectionTaskStatus,
    CollectionTaskType,
    ContentGenerateTaskPayload,
    ContentPublishTaskPayload,
)
from tg_agent.services.task_handlers.base import (
    TaskHandlerContext,
    build_content_generation_service,
    withdraw_cancelled_draft,
)
from tg_agent.utils.errors import error_text

logger = logging.getLogger(__name__)

# A flood/throttle refusal of a target names its wait (#2057): the follow-up
# publish waits past it (this margin on top), then delivers the same run to
# the targets that did not receive it — publish_run skips the recorded ones.
AUTO_PUBLISH_RETRY_MARGIN_SEC = 5.0


class ContentTaskHandler:
    task_types = (CollectionTaskType.CONTENT_GENERATE, CollectionTaskType.CONTENT_PUBLISH)

    def __init__(self, context: TaskHandlerContext):
        self._context = context

    async def handle(self, task: CollectionTask) -> None:
        if task.task_type == CollectionTaskType.CONTENT_GENERATE:
            await self.handle_content_generate(task)
            return
        if task.task_type == CollectionTaskType.CONTENT_PUBLISH:
            await self.handle_content_publish(task)
            return
        raise ValueError(f"Unsupported content task type: {task.task_type}")

    async def handle_content_generate(self, task: CollectionTask) -> None:
        ctx = self._context
        if task.id is None:
            return

        payload = task.payload
        if not isinstance(payload, ContentGenerateTaskPayload):
            await ctx.tasks.update_collection_task(
                task.id, CollectionTaskStatus.FAILED, error="Invalid CONTENT_GENERATE payload"
            )
            return

        if not ctx.db or not ctx.search_engine or not ctx.pipeline_bundle:
            await ctx.tasks.update_collection_task(
                task.id,
                CollectionTaskStatus.FAILED,
                error="Pipeline execution environment not configured",
            )
            return

        pipeline_id = payload.pipeline_id
        try:
            from tg_agent.models import PipelinePublishMode
            from tg_agent.services.pipeline_service import PipelineService
            from tg_agent.services.publish_service import PublishService

            svc = PipelineService(ctx.pipeline_bundle)
            pipeline = await svc.get(pipeline_id)
            if pipeline is None:
                await ctx.tasks.update_collection_task(
                    task.id,
                    CollectionTaskStatus.COMPLETED,
                    note=f"Pipeline id={pipeline_id} not found",
                )
                return
            if not pipeline.is_active:
                # A stale content_generate_<id> job can enqueue one task in the
                # window between a CLI toggle and the worker's scheduler
                # reconcile (#2229): never generate or publish for an inactive
                # pipeline — the same read the task was born from must veto it.
                await ctx.tasks.update_collection_task(
                    task.id,
                    CollectionTaskStatus.COMPLETED,
                    note=f"Pipeline id={pipeline_id} is inactive; generation skipped",
                )
                return

            db = ctx.db
            gen = await build_content_generation_service(ctx)
            run = await gen.generate(pipeline=pipeline, model=pipeline.llm_model)

            effective_mode = (
                (run.metadata or {}).get("effective_publish_mode", pipeline.publish_mode.value)
                if run is not None
                else pipeline.publish_mode.value
            )
            if effective_mode == PipelinePublishMode.AUTO.value and run is not None:
                # Issue #2043: the task may have been cancelled while the
                # generation ran. The #633 write guard keeps the row honest but
                # does not stop the send — the gate comes before it.
                if await withdraw_cancelled_draft(ctx, task.id, run):
                    return
                publish_svc = PublishService(db, ctx.client_pool)
                try:
                    results = await publish_svc.publish_run(run, pipeline)
                except Exception as pub_exc:
                    logger.exception(
                        "Auto-publish failed for run id=%s (pipeline_id=%d); generation already saved",
                        run.id,
                        pipeline_id,
                    )
                    await ctx.tasks.update_collection_task(
                        task.id,
                        CollectionTaskStatus.FAILED,
                        error=f"Generation ok but publish failed: {error_text(pub_exc)}"[:500],
                    )
                    return
                # publish_run() does not raise on delivery errors (no client,
                # unresolved dialog, write-forbidden, timeout) — it returns
                # PublishResult(success=False). Inspect the list, else a silent
                # delivery loss is reported as COMPLETED (audit #835/1).
                if not results or not all(r.success for r in results):
                    err = next(
                        (r.error for r in results if not r.success and r.error),
                        "publish returned no results" if not results else "publish failed",
                    )
                    error = f"Generation ok but publish failed: {err}"[:500]
                    # A refusal that named its wait refused a target nothing was
                    # sent to (#2057): a follow-up CONTENT_PUBLISH past the
                    # deadline delivers the same run to the targets that did not
                    # receive it — publish_run skips the recorded ones. Uncertain
                    # sends and wait-less failures stay manual.
                    retry_after = max(
                        (
                            r.retry_after_sec
                            for r in results
                            if not r.success and not r.uncertain and r.retry_after_sec
                        ),
                        default=None,
                    )
                    if retry_after is not None:
                        run_at = datetime.now(timezone.utc) + timedelta(
                            seconds=retry_after + AUTO_PUBLISH_RETRY_MARGIN_SEC
                        )
                        await ctx.tasks.create_generic_task(
                            CollectionTaskType.CONTENT_PUBLISH,
                            title=f"Auto-publish retry (pipeline {pipeline_id})",
                            payload=ContentPublishTaskPayload(pipeline_id=pipeline_id),
                            run_after=run_at,
                        )
                        logger.warning(
                            "Auto-publish delivery failed for run id=%s (pipeline_id=%d): %s; "
                            "retry for the missing targets scheduled at %s",
                            run.id,
                            pipeline_id,
                            err,
                            run_at.isoformat(),
                        )
                        error = f"{error}; retry for the missing targets scheduled at {run_at.isoformat()}"[:500]
                    else:
                        logger.warning(
                            "Auto-publish delivery failed for run id=%s (pipeline_id=%d): %s",
                            run.id,
                            pipeline_id,
                            err,
                        )
                    await ctx.tasks.update_collection_task(
                        task.id,
                        CollectionTaskStatus.FAILED,
                        error=error,
                    )
                    return

            await ctx.tasks.update_collection_task(
                task.id,
                CollectionTaskStatus.COMPLETED,
                messages_collected=1 if run is not None else 0,
                note=f"Generated run id={run.id}" if run is not None else "Generation returned no result",
            )
        except Exception as exc:
            logger.exception("Content generate handler failed for pipeline_id=%d", pipeline_id)
            await ctx.tasks.update_collection_task(
                task.id,
                CollectionTaskStatus.FAILED,
                error=error_text(exc),
            )

    async def handle_content_publish(self, task: CollectionTask) -> None:
        ctx = self._context
        if task.id is None:
            return

        payload = task.payload
        if not isinstance(payload, ContentPublishTaskPayload):
            await ctx.tasks.update_collection_task(
                task.id, CollectionTaskStatus.FAILED, error="Invalid CONTENT_PUBLISH payload"
            )
            return

        if not ctx.db or not ctx.pipeline_bundle:
            await ctx.tasks.update_collection_task(
                task.id,
                CollectionTaskStatus.FAILED,
                error="Pipeline execution environment not configured",
            )
            return

        if ctx.client_pool is None:
            await ctx.tasks.update_collection_task(
                task.id,
                CollectionTaskStatus.FAILED,
                error="client_pool not configured",
            )
            return

        pipeline_id = payload.pipeline_id
        try:
            from tg_agent.database.repositories.generation_runs import GenerationRunsRepository
            from tg_agent.services.pipeline_service import PipelineService
            from tg_agent.services.publish_service import PublishService

            db = ctx.db
            publish_svc = PublishService(db, ctx.client_pool)

            filter_sql = "AND pipeline_id = ?" if pipeline_id is not None else ""
            params: tuple = (pipeline_id,) if pipeline_id is not None else ()
            # Require status='completed' as well as moderation_status='approved'
            # (defense-in-depth, issue #1036 review). A run is only ever marked
            # 'approved' after generation fully succeeds, but gating publish on
            # the execution status too guarantees a failed/running run can never
            # be delivered to Telegram even if some path left it 'approved'.
            cur = await db.execute(
                "SELECT * FROM generation_runs WHERE moderation_status = 'approved' "
                f"AND status = 'completed' {filter_sql} ORDER BY id ASC",
                params,
            )
            rows = await cur.fetchall()
            if not rows:
                await ctx.tasks.update_collection_task(
                    task.id, CollectionTaskStatus.COMPLETED, note="No approved runs to publish"
                )
                return

            runs = [GenerationRunsRepository._to_generation_run(row) for row in rows]

            pipeline_svc = PipelineService(ctx.pipeline_bundle)
            published = 0
            attempted = 0
            failures: list[str] = []
            for run in runs:
                if run.pipeline_id is None:
                    continue
                pipeline = await pipeline_svc.get(run.pipeline_id)
                if pipeline is None:
                    continue
                attempted += 1
                results = await publish_svc.publish_run(run, pipeline)
                # A run is published only when *every* target succeeded — mirrors
                # PublishService.set_published_at. Counting any(r.success) as a
                # publish hides partial delivery (audit #838/5).
                if results and all(r.success for r in results):
                    published += 1
                else:
                    err = next(
                        (r.error for r in results if not r.success and r.error),
                        "no results" if not results else "publish failed",
                    )
                    failures.append(f"run {run.id}: {err}")

            if failures:
                await ctx.tasks.update_collection_task(
                    task.id,
                    CollectionTaskStatus.FAILED,
                    messages_collected=published,
                    error=f"Published {published}/{attempted} runs; failures: "
                    + "; ".join(failures[:5]),
                )
                return

            await ctx.tasks.update_collection_task(
                task.id,
                CollectionTaskStatus.COMPLETED,
                messages_collected=published,
                note=f"Published {published}/{attempted} runs",
            )
        except Exception as exc:
            logger.exception("Content publish handler failed")
            await ctx.tasks.update_collection_task(
                task.id,
                CollectionTaskStatus.FAILED,
                error=error_text(exc),
            )
