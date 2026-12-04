"""Photo send/schedule command handlers (#1047).

Domain: ``photo.*`` — immediate send, scheduled send, and the due-runner that
drains both scheduled items and auto-upload jobs.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from telethon_floodgate import TelegramRateLimitedError

from tg_agent.services.photo_auto_upload_service import PhotoAutoUploadService
from tg_agent.services.photo_task_service import PhotoTarget, PhotoTaskService
from tg_agent.telegram.rpc_guard import describe_rpc_failure
from tg_agent.utils.datetime import parse_required_schedule_datetime

if TYPE_CHECKING:
    from tg_agent.services.dispatcher._base import _DispatcherProtocol

    _Base = _DispatcherProtocol
else:
    _Base = object


class PhotoCommandsMixin(_Base):
    """``photo.*`` command handlers and their service factories."""

    @staticmethod
    def _terminal_refusal(exc: TelegramRateLimitedError) -> RuntimeError:
        """A refusal the queue must not retry, as the error the loop fails a command with.

        ``send_now`` and ``schedule_send`` write the item and its batch as
        failed before the refusal leaves them — true, nothing was published. A
        requeued command would deliver from a second batch and leave rows that
        ask for a retry of a post that is out (#864, #1981). The receipt line
        says what refused, that nothing left, and when to come back.
        """
        return RuntimeError(describe_rpc_failure(exc))

    def _photo_task_service(self) -> PhotoTaskService:
        from tg_agent.database.bundles import PhotoLoaderBundle
        from tg_agent.services.photo_publish_service import PhotoPublishService

        return PhotoTaskService(
            PhotoLoaderBundle.from_database(self._db),
            PhotoPublishService(self._pool, db=self._db),
        )

    def _photo_auto_upload_service(self) -> PhotoAutoUploadService:
        from tg_agent.database.bundles import PhotoLoaderBundle
        from tg_agent.services.photo_publish_service import PhotoPublishService

        return PhotoAutoUploadService(
            PhotoLoaderBundle.from_database(self._db),
            PhotoPublishService(self._pool, db=self._db),
        )

    async def _handle_photo_send_now(self, payload: dict[str, Any]) -> dict[str, Any]:
        try:
            item = await self._photo_task_service().send_now(
                phone=str(payload["phone"]),
                target=PhotoTarget(
                    dialog_id=int(payload["target_dialog_id"]),
                    title=payload.get("target_title"),
                    target_type=payload.get("target_type"),
                ),
                file_paths=[str(path) for path in payload.get("file_paths", [])],
                mode=str(payload.get("mode", "separate")),
                caption=payload.get("caption"),
            )
        except TelegramRateLimitedError as exc:
            raise self._terminal_refusal(exc) from exc
        if item.error:
            # Some files are live, some were not sent: the item is COMPLETED on
            # purpose (#864), and the command must not read as a full success —
            # a retry of the whole request publishes the live files twice (#1981).
            sent_ids = item.telegram_message_ids or []
            raise RuntimeError(
                f"{len(item.file_paths) - len(sent_ids)} of {len(item.file_paths)} photo file(s) "
                f"were not sent: {item.error} (message ids {sent_ids} are live — do not resend them)"
            )
        return {"item_id": item.id, "batch_id": item.batch_id}

    async def _handle_photo_schedule_send(self, payload: dict[str, Any]) -> dict[str, Any]:
        try:
            item = await self._photo_task_service().schedule_send(
                phone=str(payload["phone"]),
                target=PhotoTarget(
                    dialog_id=int(payload["target_dialog_id"]),
                    title=payload.get("target_title"),
                    target_type=payload.get("target_type"),
                ),
                file_paths=[str(path) for path in payload.get("file_paths", [])],
                mode=str(payload.get("mode", "separate")),
                schedule_at=parse_required_schedule_datetime(str(payload["schedule_at"])),
                caption=payload.get("caption"),
            )
        except TelegramRateLimitedError as exc:
            raise self._terminal_refusal(exc) from exc
        if item.error:
            # What is scheduled is already queued on Telegram; the command
            # fails naming it and the item that can take it back (#1981).
            queued_ids = item.telegram_message_ids or []
            raise RuntimeError(
                f"{len(item.file_paths) - len(queued_ids)} of {len(item.file_paths)} photo file(s) "
                f"were not scheduled: {item.error} "
                f"(message ids {queued_ids} are queued on Telegram — cancel item #{item.id} before retrying)"
            )
        return {"item_id": item.id, "batch_id": item.batch_id}

    async def _handle_photo_run_due(self, payload: dict[str, Any]) -> dict[str, Any]:
        if payload.get("dry_run"):
            # Preview only: skip the photo-item path (no dry-run there) and ask the
            # auto-upload service for a plan without sending, marking, or advancing state.
            previews = await self._photo_auto_upload_service().run_due(dry_run=True)
            assert isinstance(previews, list)  # narrow run_due's int|list return
            return {
                "dry_run": True,
                "jobs": [
                    {
                        "job_id": preview.job_id,
                        "target_dialog_id": preview.target_dialog_id,
                        "target_title": preview.target_title,
                        "target_type": preview.target_type,
                        "send_mode": preview.send_mode.value,
                        "files": list(preview.files),
                    }
                    for preview in previews
                ],
            }
        # One service instance: the failed count belongs to the run that just happened.
        tasks = self._photo_task_service()
        items = await tasks.run_due()
        jobs = await self._photo_auto_upload_service().run_due()
        # failed_items: claimed items that were not sent (#1969) — not work done.
        # deferred_items: claimed items a flood left pending again, due later (#2054).
        return {
            "processed_items": items,
            "failed_items": tasks.last_run_failed,
            "deferred_items": tasks.last_run_deferred,
            "processed_jobs": jobs,
        }
