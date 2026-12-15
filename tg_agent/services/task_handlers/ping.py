from __future__ import annotations

import logging

from tg_agent.models import CollectionTask, CollectionTaskStatus, CollectionTaskType
from tg_agent.services.task_handlers.base import TaskHandlerContext
from tg_agent.utils.errors import error_text

logger = logging.getLogger(__name__)


class PingTaskHandler:
    task_types = (CollectionTaskType.PING_DUE,)

    def __init__(self, context: TaskHandlerContext):
        self._context = context

    async def handle(self, task: CollectionTask) -> None:
        ctx = self._context
        if task.id is None:
            return

        if not ctx.ping_monitor_service:
            await ctx.tasks.update_collection_task(
                task.id,
                CollectionTaskStatus.FAILED,
                error="PingMonitorService not configured",
            )
            return
        try:
            result = await ctx.ping_monitor_service.run_due()
            if result.failures:
                # A monitor whose check raised keeps the reason on its row; the task
                # that ran the check must not say COMPLETED — the photo handlers'
                # rule (#1969). messages_collected counts the checks that ran to
                # their end.
                reasons = "; ".join(failure.describe() for failure in result.failures[:5])
                # The worker log carries it too — the rows alone are not a trace.
                logger.warning(
                    "PING_DUE task id=%s: %d of %d ping monitor check(s) failed: %s",
                    task.id,
                    result.failed,
                    result.total,
                    reasons,
                )
                await ctx.tasks.update_collection_task(
                    task.id,
                    CollectionTaskStatus.FAILED,
                    messages_collected=result.checked,
                    error=f"{result.failed} of {result.total} ping monitor check(s) failed: {reasons}",
                )
                return
            await ctx.tasks.update_collection_task(
                task.id,
                CollectionTaskStatus.COMPLETED,
                messages_collected=result.checked,
            )
        except Exception as exc:
            await ctx.tasks.update_collection_task(
                task.id,
                CollectionTaskStatus.FAILED,
                error=error_text(exc),
            )
