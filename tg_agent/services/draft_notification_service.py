from __future__ import annotations

import logging
from datetime import datetime, timedelta, timezone
from typing import TYPE_CHECKING

from tg_agent.models import CollectionTaskType, ContentPipeline, GenerationRun, PipelinePublishMode

if TYPE_CHECKING:
    from tg_agent.database import Database
    from tg_agent.telegram.notifier import Notifier

logger = logging.getLogger(__name__)

# An alert that did not go out is tried again as a DRAFT_NOTIFY task (#2061):
# after the wait the notifier named plus a margin, and never more often than this.
_RETRY_MIN_DELAY_SEC = 60.0
_RETRY_MARGIN_SEC = 5.0


class DraftNotificationService:
    """Service for sending notifications about new generated drafts.

    Sends push notifications via Notifier when new content is generated
    for pipelines with publish_mode=MODERATED.

    An alert that did not go out is not lost with the generation result
    (#2061): it is kept as a DRAFT_NOTIFY task, due after the wait the notifier
    named, and the worker tries again.
    """

    def __init__(self, db: Database, notifier: Notifier | None):
        self._db = db
        self._notifier = notifier

    async def notify_new_draft(
        self,
        run: GenerationRun,
        pipeline: ContentPipeline,
        *,
        retry_task_id: int | None = None,
    ) -> bool:
        """Send notification about a new draft that needs moderation.

        Args:
            run: The generation run with new content
            pipeline: The pipeline that generated this content
            retry_task_id: Set when this call is the DRAFT_NOTIFY task's own
                attempt — it is then moved ahead, never duplicated

        Returns:
            True if notification was sent successfully, False otherwise
        """
        if self._notifier is None:
            logger.debug("Notifier not configured, skipping draft notification")
            return False

        if pipeline.publish_mode != PipelinePublishMode.MODERATED:
            logger.debug(
                "Pipeline %s is not in moderated mode, skipping notification",
                pipeline.id,
            )
            return False

        preview = ""
        if run.generated_text:
            preview = run.generated_text[:200]
            if len(run.generated_text) > 200:
                preview += "..."

        message = (
            f"📝 Новый черновик для модерации\n\n"
            f"Pipeline: {pipeline.name} (#{pipeline.id})\n"
            f"Run: #{run.id}\n\n"
            f"Превью:\n{preview}\n\n"
            f"Проверить: /moderation/{run.id}/view"
        )

        try:
            success = await self._notifier.notify(message)
        except Exception:
            logger.exception("Failed to send draft notification for run %s", run.id)
            success = False
        if success:
            logger.info("Sent draft notification for run %s", run.id)
            return True
        if run.id is not None:
            await self._keep_for_retry(run.id, retry_task_id)
        return False

    async def _keep_for_retry(self, run_id: int, retry_task_id: int | None) -> None:
        """Keep an alert that did not go out, apart from the generation result (#2061).

        One task per draft for good: the idempotency key turns a second request
        for the same run into the task that already exists, so no two tasks can
        ever send the same alert.
        """
        assert self._notifier is not None
        delay = max(_RETRY_MIN_DELAY_SEC, self._notifier.retry_after_sec + _RETRY_MARGIN_SEC)
        run_after = datetime.now(timezone.utc) + timedelta(seconds=delay)
        tasks = self._db.repos.tasks
        if retry_task_id is None:
            await tasks.create_generic_task(
                CollectionTaskType.DRAFT_NOTIFY,
                title=f"Уведомление о черновике #{run_id}",
                payload={"run_id": run_id},
                run_after=run_after,
                idempotency_key=f"draft-notify:{run_id}",
            )
        else:
            await tasks.reschedule_collection_task(
                retry_task_id, run_after=run_after, note="Draft alert not delivered; trying again"
            )
        logger.warning(
            "Draft notification for run %s did not go out; next try in %.0fs", run_id, delay
        )

    async def notify_bulk_drafts(
        self,
        runs: list[GenerationRun],
        pipeline: ContentPipeline,
    ) -> int:
        """Send notification about multiple new drafts.

        Args:
            runs: List of generation runs
            pipeline: The pipeline that generated these runs

        Returns:
            Number of successful notifications
        """
        if self._notifier is None:
            return 0

        if pipeline.publish_mode != PipelinePublishMode.MODERATED:
            return 0

        if len(runs) == 1:
            success = await self.notify_new_draft(runs[0], pipeline)
            return 1 if success else 0

        message = (
            f"📝 {len(runs)} новых черновиков для модерации\n\n"
            f"Pipeline: {pipeline.name} (#{pipeline.id})\n"
            f"Runs: {', '.join(f'#{r.id}' for r in runs[:10])}"
        )
        if len(runs) > 10:
            message += f"\n... и ещё {len(runs) - 10}"

        message += "\n\nПроверить: /moderation"

        try:
            success = await self._notifier.notify(message)
            return len(runs) if success else 0
        except Exception:
            logger.exception("Failed to send bulk draft notification")
            return 0
