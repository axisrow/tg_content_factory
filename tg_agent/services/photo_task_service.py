from __future__ import annotations

import json
import logging
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path

import yaml
from telethon_floodgate import TelegramRateLimitedError

from tg_agent.database.bundles import PhotoLoaderBundle
from tg_agent.models import PhotoBatch, PhotoBatchItem, PhotoBatchStatus, PhotoSendMode
from tg_agent.services.photo_publish_service import PhotoPublishService
from tg_agent.telegram.backends import (
    CANCEL_CONFIRM_LEAD_SEC,
    SchedulePublishedImmediatelyError,
    schedule_time_reached,
)
from tg_agent.telegram.rpc_guard import describe_rpc_failure
from tg_agent.utils.datetime import parse_required_schedule_datetime
from tg_agent.utils.errors import error_text

logger = logging.getLogger(__name__)

IMAGE_EXTENSIONS = {".jpg", ".jpeg", ".png", ".webp"}

#: Why a scheduled item is not cancelled: its schedule time passed before the
#: cancel reached Telegram, and the post went out.
_PUBLISHED_REASON = (
    "The scheduled time had passed: Telegram published it as message(s) {}. "
    "No published message was deleted."
)

#: Added when the answer reports a post and says nothing about other scheduled
#: ids of the same item.
_UNSPOKEN_REASON = " The answer says nothing about scheduled message(s) {}."

#: Why a bare removal is no confirmation once the schedule time is at hand
#: (#2076): Telegram gives the same answer for a post that went out and for
#: one that was cancelled. ``why`` says what puts the time at hand here.
_UNCERTAIN_REASON = (
    "Telegram answered when {why}, and the answer names no published message. It is the "
    "same for a photo that went out and for one that was cancelled, so whether the post is "
    "out is uncertain. Check the chat before scheduling these files again: no published "
    "message was deleted, nothing was sent again, and another cancel tells nothing more."
)

#: Why an item left SCHEDULED can be cancelled again.
_RETRY_HINT = " The item keeps its scheduled state and cancel handle; the cancel can be retried."


def _without_retry_hint(error: str | None) -> tuple[list[str], bool]:
    """``(lines, had_retry_hint)``: the lines of a stored reason with a
    trailing retry hint taken off, and whether there was one.

    A retry hint is one line, always the last. The lines above it are what
    else the row holds, and one of them can name photos that are already out
    (#2077): they must stay readable under the hint and after the cancel.
    """
    lines = error.splitlines() if error else []
    if lines and lines[-1].endswith(_RETRY_HINT):
        return lines[:-1], True
    return lines, False


@dataclass(frozen=True)
class PhotoTarget:
    dialog_id: int
    title: str | None = None
    target_type: str | None = None


@dataclass(frozen=True)
class CancelItemResult:
    """How a cancel ended. ``cancelled`` only when every scheduled message of
    the item is confirmed gone. Unless it is, ``reason`` says what happened
    instead; when it is and the row keeps an earlier reason — it can name
    photos that are already out — ``reason`` carries that.

    ``uncertain``: the schedule time was at hand, and the answer does not say
    whether the post went out (#2076). That is neither a cancel that happened
    nor one that failed — another attempt tells nothing more."""

    cancelled: bool
    reason: str | None = None
    uncertain: bool = False


class PhotoTaskService:
    async def _send_item(self, item_id, **kwargs):
        return await self._publish.send_now(**kwargs)

    def __init__(self, bundle: PhotoLoaderBundle, publish: PhotoPublishService):
        self._bundle = bundle
        self._publish = publish
        # The last run_due(): claimed items that were not sent, and why (#1969).
        self.last_run_failed = 0
        self.last_run_errors: list[str] = []
        # Claimed items nothing was sent for — their account is flooded — that
        # are pending again, due after the window (#2054).
        self.last_run_deferred = 0

    def validate_files(self, file_paths: list[str]) -> list[str]:
        # Absolute: a relative path reads from the cwd of the process that
        # stores it, and a due item is sent from the worker's (#2090).
        cleaned = [str(Path(path).resolve()) for path in file_paths if str(path).strip()]
        if not cleaned:
            raise ValueError("No files provided")
        for path_str in cleaned:
            path = Path(path_str)
            if not path.exists() or not path.is_file():
                raise ValueError(f"File not found: {path}")
            if path.suffix.lower() not in IMAGE_EXTENSIONS:
                raise ValueError(f"Unsupported file type: {path}")
        return cleaned

    @staticmethod
    def normalize_mode(mode: str | PhotoSendMode, files_count: int) -> PhotoSendMode:
        send_mode = mode if isinstance(mode, PhotoSendMode) else PhotoSendMode(mode)
        if send_mode == PhotoSendMode.ALBUM and files_count < 2:
            return PhotoSendMode.SEPARATE
        return send_mode

    async def _create_send_batch_item(
        self,
        *,
        phone: str,
        target: PhotoTarget,
        files: list[str],
        send_mode: PhotoSendMode,
        caption: str | None,
        status: PhotoBatchStatus,
        schedule_at: datetime | None = None,
    ) -> tuple[int, int]:
        """Create the PhotoBatch + its first PhotoBatchItem for an ad-hoc send.

        Shared by :meth:`send_now` (status=RUNNING, stamps ``started_at``) and
        :meth:`schedule_send` (status=SCHEDULED, stamps ``schedule_at``). Returns
        ``(batch_id, item_id)``.
        """
        batch_id = await self._bundle.create_batch(
            PhotoBatch(
                phone=phone,
                target_dialog_id=target.dialog_id,
                target_title=target.title,
                target_type=target.target_type,
                send_mode=send_mode,
                caption=caption,
                status=status,
            )
        )
        item_kwargs: dict = {
            "batch_id": batch_id,
            "phone": phone,
            "target_dialog_id": target.dialog_id,
            "target_title": target.title,
            "target_type": target.target_type,
            "file_paths": files,
            "send_mode": send_mode,
            "caption": caption,
            "status": status,
        }
        if status == PhotoBatchStatus.RUNNING:
            item_kwargs["started_at"] = datetime.now(timezone.utc)
        elif schedule_at is not None:
            item_kwargs["schedule_at"] = schedule_at
        item_id = await self._bundle.create_item(PhotoBatchItem(**item_kwargs))
        return batch_id, item_id

    async def send_now(
        self,
        *,
        phone: str,
        target: PhotoTarget,
        file_paths: list[str],
        mode: str | PhotoSendMode,
        caption: str | None = None,
    ) -> PhotoBatchItem:
        files = self.validate_files(file_paths)
        send_mode = self.normalize_mode(mode, len(files))
        batch_id, item_id = await self._create_send_batch_item(
            phone=phone,
            target=target,
            files=files,
            send_mode=send_mode,
            caption=caption,
            status=PhotoBatchStatus.RUNNING,
        )
        # Accumulate ids of files already published live on Telegram. In SEPARATE
        # mode send_now publishes file-by-file immediately, so if a later file
        # fails the earlier ones are irreversibly live. Without this, the item is
        # marked FAILED with no ids → the CLI/agent/UI report failure → the user
        # reruns the command → file 1 is published a SECOND time (#864 review).
        accumulated: list[int] = []

        async def _record_sent(_path: str, ids: list[int]) -> None:
            # ALBUM fires the callback once per path sharing the same id set, so
            # de-dupe to store the album's ids exactly once.
            for mid in ids:
                if mid not in accumulated:
                    accumulated.append(mid)
            await self._bundle.update_item(
                item_id,
                status=PhotoBatchStatus.RUNNING,
                telegram_message_ids=list(accumulated),
            )

        try:
            message_ids = await self._send_item(item_id,
                phone=phone,
                target_dialog_id=target.dialog_id,
                target_type=target.target_type,
                file_paths=files,
                send_mode=send_mode,
                caption=caption,
                on_file_sent=_record_sent,
                ref=f"photo_item:{item_id}",
            )
            now = datetime.now(timezone.utc)
            await self._bundle.update_item(
                item_id,
                status=PhotoBatchStatus.COMPLETED,
                telegram_message_ids=message_ids,
                completed_at=now,
            )
            await self._bundle.update_batch(
                batch_id,
                status=PhotoBatchStatus.COMPLETED,
                last_run_at=now,
            )
        except Exception as exc:
            now = datetime.now(timezone.utc)
            if accumulated:
                # Some files are already published live (irreversible — there is no
                # unschedule handle for an immediate send). Persist their ids so the
                # live posts are tied to the record for audit/cleanup, and mark the
                # item COMPLETED-with-error rather than FAILED. Do NOT raise: a
                # FAILED report makes callers tell the user it failed, the user
                # reruns, and the published files are duplicated (#864 review).
                await self._bundle.update_item(
                    item_id,
                    status=PhotoBatchStatus.COMPLETED,
                    telegram_message_ids=list(accumulated),
                    error=f"partial send failure: {error_text(exc)}",
                    completed_at=now,
                )
                await self._bundle.update_batch(
                    batch_id,
                    status=PhotoBatchStatus.COMPLETED,
                    error=f"partial send failure: {error_text(exc)}",
                    last_run_at=now,
                )
            else:
                # Nothing was published — failing with no ids is correct; raise so
                # the caller/dispatcher reports a genuine failure.
                await self._bundle.update_item(
                    item_id,
                    status=PhotoBatchStatus.FAILED,
                    error=error_text(exc),
                    completed_at=now,
                )
                await self._bundle.update_batch(
                    batch_id,
                    status=PhotoBatchStatus.FAILED,
                    error=error_text(exc),
                    last_run_at=now,
                )
                raise
        item = await self._bundle.get_item(item_id)
        assert item is not None
        return item

    async def schedule_send(
        self,
        *,
        phone: str,
        target: PhotoTarget,
        file_paths: list[str],
        mode: str | PhotoSendMode,
        schedule_at: datetime,
        caption: str | None = None,
    ) -> PhotoBatchItem:
        files = self.validate_files(file_paths)
        send_mode = self.normalize_mode(mode, len(files))
        batch_id, item_id = await self._create_send_batch_item(
            phone=phone,
            target=target,
            files=files,
            send_mode=send_mode,
            caption=caption,
            status=PhotoBatchStatus.SCHEDULED,
            schedule_at=schedule_at,
        )
        # Accumulate server-scheduled message ids progressively. In SEPARATE mode
        # send_now schedules files one-by-one; if a later file fails, the earlier
        # ones are already queued on Telegram. Persisting their ids onto the item
        # as a still-SCHEDULED (cancellable) state means a partial failure never
        # strands an already-scheduled post without a cancel handle — the same
        # ghost-publish class this PR fixes (audit #835/3,4).
        accumulated: list[int] = []

        async def _record_scheduled(_path: str, ids: list[int]) -> None:
            # ALBUM fires the callback once per path sharing the same id set, so
            # de-dupe to store the album's ids exactly once.
            for mid in ids:
                if mid not in accumulated:
                    accumulated.append(mid)
            await self._bundle.update_item(
                item_id,
                status=PhotoBatchStatus.SCHEDULED,
                telegram_message_ids=list(accumulated),
            )

        try:
            message_ids = await self._send_item(item_id,
                phone=phone,
                target_dialog_id=target.dialog_id,
                target_type=target.target_type,
                file_paths=files,
                send_mode=send_mode,
                caption=caption,
                schedule_at=schedule_at,
                on_file_sent=_record_scheduled,
            )
            await self._bundle.update_item(
                item_id,
                status=PhotoBatchStatus.SCHEDULED,
                telegram_message_ids=message_ids,
            )
        except Exception as exc:
            if isinstance(exc, SchedulePublishedImmediatelyError) and not accumulated:
                # Telegram published every file at once (#2077): nothing is queued to
                # cancel and nothing is scheduled — the photos are delivered. The
                # item and the registry say so, and the error names the item: a
                # caller that reruns the request posts the files a second time.
                now = datetime.now(timezone.utc)
                published = SchedulePublishedImmediatelyError(exc.message_ids, item_id=item_id)
                await self._bundle.update_item(
                    item_id,
                    status=PhotoBatchStatus.COMPLETED,
                    telegram_message_ids=exc.message_ids,
                    error=error_text(published),
                    completed_at=now,
                )
                await self._bundle.update_batch(
                    batch_id,
                    status=PhotoBatchStatus.COMPLETED,
                    error=error_text(published),
                    last_run_at=now,
                )
                raise published from exc
            if accumulated:
                # Some files were already scheduled server-side: keep the item
                # SCHEDULED with their ids so cancel_item can still unschedule
                # them. Never lose the cancel handle — record the error but leave
                # the item (and batch) in-flight so the post stays cancellable.
                # (Files Telegram published at once after these were queued are
                # named in the error and stay off the item: their ids are live.)
                #
                # This is a *partial success*, not a failed operation: do NOT
                # raise. Raising would make the command dispatcher / CLI / agent
                # report the schedule as FAILED, so the user retries and schedules
                # a SECOND copy while the first stays queued (duplicate publish).
                # Fall through to return the durably-created, cancellable item;
                # the recorded error surfaces the partial failure (#864 review).
                await self._bundle.update_item(
                    item_id,
                    status=PhotoBatchStatus.SCHEDULED,
                    telegram_message_ids=list(accumulated),
                    error=f"partial schedule failure: {error_text(exc)}",
                )
            else:
                # Nothing was scheduled — failing with no ids is correct; raise so
                # the caller/dispatcher reports a genuine failure.
                await self._bundle.update_item(
                    item_id,
                    status=PhotoBatchStatus.FAILED,
                    error=error_text(exc),
                )
                await self._bundle.update_batch(
                    batch_id,
                    status=PhotoBatchStatus.FAILED,
                    error=error_text(exc),
                )
                raise
        item = await self._bundle.get_item(item_id)
        assert item is not None
        return item

    async def create_batch(
        self,
        *,
        phone: str,
        target: PhotoTarget,
        entries: list[dict],
        caption: str | None = None,
    ) -> int:
        if not entries:
            raise ValueError("Batch manifest is empty")
        # Validate every entry BEFORE writing anything (#1601): a failure on
        # entry N must not leave a partial HELD batch behind, and a retry
        # after fixing the manifest must not duplicate earlier entries.
        items: list[PhotoBatchItem] = []
        for entry in entries:
            files = self.validate_files([str(path) for path in entry.get("files", [])])
            items.append(
                PhotoBatchItem(
                    phone=phone,
                    target_dialog_id=target.dialog_id,
                    target_title=target.title,
                    target_type=target.target_type,
                    file_paths=files,
                    send_mode=self.normalize_mode(
                        entry.get("mode", PhotoSendMode.ALBUM.value),
                        len(files),
                    ),
                    caption=entry.get("caption", caption),
                    schedule_at=self._parse_schedule_at(entry.get("at")),
                    status=PhotoBatchStatus.HELD,
                )
            )
        # Atomic write via the repository (no bundle pass-through —
        # test_db_access_conventions guards the bundle method surface).
        return await self._bundle.photo_loader.create_batch_with_items(
            PhotoBatch(
                phone=phone,
                target_dialog_id=target.dialog_id,
                target_title=target.title,
                target_type=target.target_type,
                send_mode=PhotoSendMode.ALBUM,
                caption=caption,
                status=PhotoBatchStatus.HELD,
            ),
            items,
        )

    async def publish_batch(self, batch_id: int) -> int:
        batch = await self._bundle.get_batch(batch_id)
        if batch is None:
            return 0
        return await self._bundle.publish_batch(batch_id)

    async def list_batches(self, limit: int = 50) -> list[PhotoBatch]:
        return await self._bundle.list_batches(limit)

    async def list_items(self, limit: int = 100) -> list[PhotoBatchItem]:
        return await self._bundle.list_items(limit)

    async def run_due(
        self,
        limit: int = 20,
        item_id: int | None = None,
        on_progress: Callable[[int, int], None] | None = None,
    ) -> int:
        """Claim and run due items; return how many were claimed.

        A claimed item whose send failed is FAILED on its row and counted here
        too; ``last_run_failed`` and ``last_run_errors`` say which ones, so no
        caller reports a send that did not happen as work done (#1969). A claimed
        item nothing was sent for — its account is flooded — is pending again,
        due after the window; ``last_run_deferred`` counts those (#2054).
        """
        self.last_run_failed = 0
        self.last_run_errors = []
        self.last_run_deferred = 0
        now = datetime.now(timezone.utc)
        due_total = await self._bundle.count_due_items(now, item_id=item_id)
        if item_id is not None:
            item = await self._bundle.claim_next_due_item(now, item_id=item_id)
            if item is None:
                return 0
            await self._run_claimed_item(item)
            if on_progress is not None:
                # A claimed single item counts as 1 even if count_due_items saw 0
                # (e.g. claimed by id before its schedule_at) — avoid "[1/0]".
                on_progress(1, max(due_total, 1))
            return 1

        total = min(due_total, max(limit, 0))
        processed = 0
        while processed < limit:
            item = await self._bundle.claim_next_due_item(datetime.now(timezone.utc))
            if item is None:
                break
            processed += 1
            await self._run_claimed_item(item)
            if on_progress is not None:
                # An item can pass its schedule_at mid-run and be claimed beyond
                # the pre-loop snapshot — never show progress over the total.
                on_progress(processed, max(total, processed))
        return processed

    async def _run_claimed_item(self, item: PhotoBatchItem) -> None:
        now = datetime.now(timezone.utc)
        # What goes out is on the row before the next group is tried (#2080), so
        # a refusal after part of the item leaves with the ids of that part. A
        # FAILED due item is terminal — claim_next_due_item only claims
        # status='pending' and no verb resets FAILED→PENDING — so it is never
        # re-run and cannot double-publish. If a retry/requeue-failed verb is
        # ever added, add skip-already-sent logic to it, or partial sends will
        # duplicate.
        sent: list[int] = []

        async def _record_sent(_path: str, ids: list[int]) -> None:
            # ALBUM reports one group once per file, with all of its ids
            merged = list(dict.fromkeys([*sent, *ids]))
            if merged == sent:
                return
            sent[:] = merged
            await self._bundle.update_item(item.id or 0, telegram_message_ids=sent)

        try:
            message_ids = await self._send_item(item.id,
                phone=item.phone,
                target_dialog_id=item.target_dialog_id,
                target_type=item.target_type,
                file_paths=item.file_paths,
                send_mode=item.send_mode,
                caption=item.caption,
                on_file_sent=_record_sent,
            )
            await self._bundle.update_item(
                item.id or 0,
                status=PhotoBatchStatus.COMPLETED,
                telegram_message_ids=message_ids,
                completed_at=now,
            )
            if item.batch_id:
                await self._sync_batch_status(item.batch_id, last_run_at=now)
        except Exception as exc:
            if isinstance(exc, TelegramRateLimitedError) and not sent:
                # Nothing left for this item: a guard refused it before dispatch —
                # the account is flooded longer than the acquisition waits. The
                # item is not lost, it is early: back to pending, due after the
                # window (#2054). After part of it went out the rerun would repeat
                # that part, so there it stays a failure.
                await self._defer_item(item, exc)
                return
            reason = error_text(exc)
            if sent:
                # Part of the item is live: the reason names it and its ids, or
                # a rerun of the "unsent" item publishes that part a second time.
                reason = (
                    f"{len(sent)} of {len(item.file_paths)} file(s) published, message ids {sent}; "
                    f"the rest were not sent: {reason}. "
                    "The published files are live — rerun only the failed ones."
                )
            self.last_run_errors.append(f"item #{item.id}: {reason}")
            self.last_run_failed += 1
            await self._bundle.update_item(
                item.id or 0,
                status=PhotoBatchStatus.FAILED,
                error=reason,
                completed_at=now,
            )
            if item.batch_id:
                await self._sync_batch_status(
                    item.batch_id,
                    last_run_at=now,
                    fallback_error=reason,
                )

    async def _defer_item(self, item: PhotoBatchItem, exc: TelegramRateLimitedError) -> None:
        """A due item nothing was sent for stays due — after the window that refused it."""
        run_after = datetime.now(timezone.utc) + timedelta(seconds=exc.retry_after_sec + 1)
        reason = f"deferred until {run_after.isoformat()}: {describe_rpc_failure(exc)}"
        self.last_run_errors.append(f"item #{item.id}: {reason}")
        self.last_run_deferred += 1
        await self._bundle.photo_loader.defer_item(item.id or 0, run_after=run_after, error=reason)

    async def cancel_item(self, item_id: int) -> bool:
        """True only when the item is cancelled. :meth:`cancel_item_result`
        says why it was not."""
        return (await self.cancel_item_result(item_id)).cancelled

    async def cancel_item_result(self, item_id: int) -> CancelItemResult:
        item = await self._bundle.get_item(item_id)
        # A SCHEDULED item is already queued server-side on Telegram; it MUST be
        # cancelled there too, otherwise the post still goes out at its scheduled
        # time (audit #835/3). Server-side unschedule is a PRECONDITION for marking
        # such an item CANCELLED: if the RPC fails (flood/network/missing client),
        # do NOT mark it cancelled — that would report success while Telegram still
        # publishes the post, and lose the telegram_message_ids retry target. Leave
        # it SCHEDULED with the error recorded so cancellation can be retried.
        if (
            item is not None
            and item.status == PhotoBatchStatus.SCHEDULED
            and item.telegram_message_ids
        ):
            scheduled_ids = list(item.telegram_message_ids)
            try:
                deletion = await self._publish.unschedule(
                    phone=item.phone,
                    target_dialog_id=item.target_dialog_id,
                    target_type=item.target_type,
                    message_ids=scheduled_ids,
                )
            except Exception as exc:
                logger.warning(
                    "cancel_item: failed to unschedule item %s on Telegram; "
                    "leaving it SCHEDULED so the post can still be cancelled",
                    item_id,
                    exc_info=True,
                )
                return await self._keep_scheduled(item, f"unschedule failed: {error_text(exc)}")
            # No exception only says Telegram took the request. Its answer
            # decides what became of the post (#2076). Only the posts that
            # replace this item's own scheduled ids are this item's: one
            # answer can report the flush of other scheduled messages too.
            published = sorted({real for mid in scheduled_ids for real in deletion.sent.get(mid, ())})
            unaccounted = [mid for mid in scheduled_ids if mid not in deletion.removed and mid not in deletion.sent]
            if published:
                # The scheduled time came first: these are posts now, and
                # nothing here takes them down. The item is COMPLETED like any
                # other post that is live (#864) — CANCELLED would tell a caller
                # it may schedule the photo again, SCHEDULED would keep a cancel
                # handle that no longer exists.
                reason = _PUBLISHED_REASON.format(published)
                if unaccounted:
                    reason += _UNSPOKEN_REASON.format(unaccounted)
                # What the row said before — it can name photos that were
                # already out (#2077) — stays above the new reason.
                kept, _had_retry_hint = _without_retry_hint(item.error)
                reason = "\n".join([*kept, reason])
                now = datetime.now(timezone.utc)
                await self._bundle.update_item(
                    item_id,
                    status=PhotoBatchStatus.COMPLETED,
                    telegram_message_ids=published,
                    error=reason,
                    completed_at=now,
                )
                if item.batch_id:
                    await self._sync_batch_status(item.batch_id, last_run_at=now)
                return CancelItemResult(False, reason)
            # Past the schedule time the same answer comes for a post that went
            # out and for one that was cancelled — seen live, the photo in the
            # chat (#2076). Only an answer with room to go before the time says
            # the post is not out; a post the answer names was read above.
            if item.schedule_at is None or schedule_time_reached(item.schedule_at):
                # What puts the time at hand: the schedule time, or a row that says none.
                why = (
                    f"the schedule time ({item.schedule_at.isoformat()}) was less "
                    f"than {CANCEL_CONFIRM_LEAD_SEC}s away or had passed"
                    if item.schedule_at
                    else "the row says no schedule time"
                )
                return await self._keep_scheduled(item, _UNCERTAIN_REASON.format(why=why), uncertain=True)
            if unaccounted:
                return await self._keep_scheduled(
                    item,
                    f"Telegram's answer does not confirm that scheduled message(s) {unaccounted} are gone",
                )
        # A retry hint is the one reason a confirmed cancel takes off the row.
        # Anything else there outlives the cancel: a SCHEDULED row can carry
        # one that names photos already out, which a later send must not
        # repeat (#2077).
        kept, had_retry_hint = _without_retry_hint(item.error if item is not None else None)
        cancelled = await self._bundle.cancel_item(item_id, clear_error=had_retry_hint)
        if not cancelled:
            return CancelItemResult(False, "it is not scheduled or queued")
        reason = "\n".join(kept)
        if kept and had_retry_hint:
            await self._bundle.update_item(item_id, error=reason)
        if item is not None and item.batch_id:
            await self._sync_batch_status(item.batch_id, last_run_at=datetime.now(timezone.utc))
        return CancelItemResult(True, reason or None)

    async def _keep_scheduled(
        self, item: PhotoBatchItem, reason: str, *, uncertain: bool = False
    ) -> CancelItemResult:
        """A SCHEDULED item that was not cancelled keeps its ids as the cancel
        handle, and ``reason`` goes on its row as the line to read last — under
        the lines already there and in place of an earlier retry hint, since
        what is already there may name photos that are out. A line already
        there is not repeated.

        ``uncertain``: the schedule time came, so another cancel tells nothing
        more — the row gets no retry hint, and the answer says so instead."""
        kept, _had_retry_hint = _without_retry_hint(item.error)
        line = " ".join(reason.split()) + "."
        if not uncertain:
            line += _RETRY_HINT
        kept = [old for old in kept if old != line]
        reason = "\n".join([*kept, line])
        assert item.id is not None
        await self._bundle.update_item(item.id, error=reason)
        return CancelItemResult(False, reason, uncertain=uncertain)

    async def recover_running(self) -> int:
        """Worker start: interrupted items are due again, and the files a dead
        auto-upload run claimed and never sent are free for the job's next run
        (#2046) — a claim outlives the process that made it, and nothing else
        frees it. Only those: the row says which process took the file, and a run
        alive at that moment — a manual `run-due` under the daemon's restart —
        keeps its claims (#2114). A RUNNING item of a process alive at that
        moment keeps its status too (#2125); one of a process that is gone is
        due again."""
        released = await self._bundle.photo_loader.release_abandoned_auto_files()
        if released:
            logger.warning("Released %d photo files an interrupted auto-upload run claimed", released)
        return await self._bundle.requeue_running_items_on_startup(datetime.now(timezone.utc))

    async def _sync_batch_status(
        self,
        batch_id: int,
        *,
        last_run_at: datetime,
        fallback_error: str | None = None,
    ) -> None:
        items = await self._bundle.list_items_for_batch(batch_id)
        statuses = {item.status for item in items}
        # SCHEDULED is a server-side in-flight state; PENDING/RUNNING are local
        # in-flight. While any item is in-flight the batch is not terminal.
        in_flight = {
            PhotoBatchStatus.HELD,
            PhotoBatchStatus.PENDING,
            PhotoBatchStatus.RUNNING,
            PhotoBatchStatus.SCHEDULED,
        }
        if statuses & in_flight:
            # All-SCHEDULED batches surface as SCHEDULED, otherwise RUNNING.
            if statuses <= {PhotoBatchStatus.HELD}:
                status = PhotoBatchStatus.HELD
            elif statuses <= {PhotoBatchStatus.SCHEDULED}:
                status = PhotoBatchStatus.SCHEDULED
            else:
                status = PhotoBatchStatus.RUNNING
            await self._bundle.update_batch(batch_id, status=status, last_run_at=last_run_at)
            return
        # Every item is terminal (COMPLETED / FAILED / CANCELLED). Recognise
        # CANCELLED so a COMPLETED+CANCELLED mix doesn't get stuck RUNNING
        # (audit #837/11).
        if PhotoBatchStatus.FAILED in statuses:
            await self._bundle.update_batch(
                batch_id,
                status=PhotoBatchStatus.FAILED,
                error=fallback_error,
                last_run_at=last_run_at,
            )
        elif statuses <= {PhotoBatchStatus.CANCELLED}:
            await self._bundle.update_batch(
                batch_id, status=PhotoBatchStatus.CANCELLED, last_run_at=last_run_at
            )
        else:
            await self._bundle.update_batch(
                batch_id, status=PhotoBatchStatus.COMPLETED, last_run_at=last_run_at
            )

    def load_manifest(self, manifest_path: str) -> list[dict]:
        path = Path(manifest_path)
        if not path.exists():
            raise ValueError(f"Manifest not found: {path}")
        if path.suffix.lower() == ".json":
            data = json.loads(path.read_text())
        else:
            data = yaml.safe_load(path.read_text())
        if not isinstance(data, list):
            raise ValueError("Manifest must be a list")
        return data

    @staticmethod
    def _parse_schedule_at(value: object) -> datetime:
        if not isinstance(value, str) or not value.strip():
            raise ValueError("Batch entry must include 'at'")
        return parse_required_schedule_datetime(value)
