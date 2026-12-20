from __future__ import annotations

import json
import logging
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import NamedTuple

import yaml
from telethon_floodgate import HandledFloodWaitError, TelegramRateLimitedError

from tg_agent.database.bundles import PhotoLoaderBundle
from tg_agent.database.repositories.photo_loader import SETTLE_ENDED_NOTE_PREFIX
from tg_agent.database.repositories.task_journal import Delivery, Journal, TaskNotActiveError
from tg_agent.models import (
    PhotoBatch,
    PhotoBatchItem,
    PhotoBatchStatus,
    PhotoSendMode,
    photo_batch_status_for,
)
from tg_agent.services.photo_publish_service import PhotoPublishService, ScheduledPostRead
from tg_agent.services.step_journal import StepJournal
from tg_agent.telegram.backends import (
    CANCEL_CONFIRM_LEAD_SEC,
    SchedulePublishedImmediatelyError,
    schedule_time_reached,
)
from tg_agent.telegram.rpc_guard import describe_rpc_failure
from tg_agent.utils.datetime import parse_required_schedule_datetime
from tg_agent.utils.errors import error_text, yaml_error_text

logger = logging.getLogger(__name__)

IMAGE_EXTENSIONS = {".jpg", ".jpeg", ".png", ".webp"}

#: On an item's row: files that left for Telegram and got no answer. They may
#: be out, so nothing sends them again and nothing calls them "not sent".
UNKNOWN_DELIVERY = "delivery unknown"

#: How long after a schedule's time a due run waits before it reads the chat
#: for the post (#2330): the clock slack of a cancel (#2076) — the post can be
#: out while less is left on the local clock, and a cancel that long ahead is
#: still a cancel.
SETTLE_GRACE_SEC = CANCEL_CONFIRM_LEAD_SEC

#: How long the run keeps reading the chat for a post it does not find (#2330).
#: Past it the last read ends the item, so an item the chat cannot confirm is
#: not read for ever.
SETTLE_GIVE_UP_SEC = 86400

#: Why a scheduled item is cancelled a day after its time (#2330): the read
#: reached back past the time and the chat holds no post of the account near it.
_NOTHING_SENT_REASON = (
    "The schedule time passed and the chat holds no post at it — nothing was sent; "
    "the schedule was removed on Telegram's side"
)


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


class DuePreview(NamedTuple):
    """What a ``run_due`` would do now, without doing it (#2330): how many
    ``pending`` items are due, and the ``scheduled`` items past their time the
    run would read the chat for."""

    due_items: int
    scheduled_past: list[PhotoBatchItem]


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


def _expected_posts(item: PhotoBatchItem) -> int:
    """How many live posts the item's schedule makes (#2330): one per scheduled
    id the row holds — a partial schedule queued fewer than it has files, and
    the rest are not the schedule's to publish."""
    return len(item.telegram_message_ids) or len(item.file_paths)


def _unknown_reason(journal: StepJournal | Journal, files: list[str], cause: str | None = None) -> str:
    """Why an item ended with files that left and got no answer (#2141): they
    are not sent again, and the row says which they are and what is confirmed."""
    unknown = ", ".join(Path(key).name for key in journal.unsettled())
    reason = (
        f"{UNKNOWN_DELIVERY}: {unknown} left for Telegram and got no answer — they may or may not be out; "
        "check the chat before sending them again"
    )
    if cause:
        reason += f" ({cause})"
    if journal.ids:
        reason = f"{len(journal.ids)} of {len(files)} file(s) published, message ids {journal.ids}; {reason}"
    return reason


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
        # Scheduled items past their time whose post the last run_due() found
        # in the chat and completed (#2330): no due work, and no send of this run.
        self.last_run_settled = 0
        # The item ``run_due(item_id=…)`` named and could not claim, and why
        # (#2370): "no such item", "already done" and "not due yet" are one
        # answer of 0 otherwise.
        self.last_run_unclaimed: str | None = None

    def validate_files(self, file_paths: list[str]) -> list[str]:
        # Absolute: a relative path reads from the cwd of the process that
        # stores it, and a due item is sent from the worker's (#2090).
        resolved = [str(Path(path).resolve()) for path in file_paths if str(path).strip()]
        if not resolved:
            raise ValueError("No files provided")
        # A file named twice is one file (#2354) — spelled again, or by another
        # relative spelling of the same path: the item carries it once and
        # sends it once.
        cleaned = list(dict.fromkeys(resolved))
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
        command_id: int | None = None,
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
        # ``command_id``: the photo command that asked for the item learns its
        # id in the same transaction, so a stop between the two cannot leave
        # an item no run continues (#2147).
        item_id = await self._bundle.create_item(
            PhotoBatchItem(**item_kwargs), command_id=command_id
        )
        return batch_id, item_id

    async def send_now(
        self,
        *,
        phone: str,
        target: PhotoTarget,
        file_paths: list[str],
        mode: str | PhotoSendMode,
        caption: str | None = None,
        resume_item_id: int | None = None,
        command_id: int | None = None,
    ) -> PhotoBatchItem:
        """Send the files now.

        ``command_id`` is the ``photo.*`` command that asked for the send: its
        step journal takes the item's id, and a later run of that command
        passes ``resume_item_id`` and continues the same item — sending what
        no confirmed step answers for — instead of creating a second one
        (#2147). A resumed item that is finished, not due yet or another run's
        is returned as it stands.
        """
        if resume_item_id is None:
            files = self.validate_files(file_paths)
            send_mode = self.normalize_mode(mode, len(files))
            batch_id, item_id = await self._create_send_batch_item(
                phone=phone,
                target=target,
                files=files,
                send_mode=send_mode,
                caption=caption,
                status=PhotoBatchStatus.RUNNING,
                command_id=command_id,
            )
        else:
            item = await self._bundle.get_item(resume_item_id)
            if item is None:
                raise ValueError(f"photo item #{resume_item_id} not found")
            claimed = (
                await self._bundle.claim_next_due_item(datetime.now(timezone.utc), item_id=resume_item_id)
                if item.status is PhotoBatchStatus.PENDING
                else None
            )
            if claimed is None:
                return item
            batch_id, item_id, phone = claimed.batch_id or 0, claimed.id or 0, claimed.phone
            target = PhotoTarget(claimed.target_dialog_id, claimed.target_title, claimed.target_type)
            files, send_mode, caption = claimed.file_paths, claimed.send_mode, claimed.caption

        # Each group is confirmed on the row with its ids as Telegram answers
        # it (#2080). In SEPARATE mode the files go out one by one, so if a
        # later file fails the earlier ones are irreversibly live. Without
        # this, the item is marked FAILED with no ids → the CLI/agent/UI report
        # failure → the user reruns the command → file 1 is published a SECOND
        # time (#864 review).
        journal = await self._item_journal(item_id)
        try:
            message_ids = await self._send_owed(
                item_id,
                journal,
                phone=phone,
                target_dialog_id=target.dialog_id,
                target_type=target.target_type,
                file_paths=files,
                send_mode=send_mode,
                caption=caption,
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
        except TaskNotActiveError:
            # Cancelled meanwhile: the row is the cancel's, holding the ids of
            # what had gone out before it.
            raise
        except Exception as exc:
            now = datetime.now(timezone.utc)
            # What this run marked is settled by the failure (#2141): a refusal
            # drops the step, a lost answer leaves it unknown.
            await journal.failed(exc)
            if journal.ids:
                # Some files are already published live (irreversible — there is no
                # unschedule handle for an immediate send). Persist their ids so the
                # live posts are tied to the record for audit/cleanup, and mark the
                # item COMPLETED-with-error rather than FAILED. Do NOT raise: a
                # FAILED report makes callers tell the user it failed, the user
                # reruns, and the published files are duplicated (#864 review).
                reason = f"partial send failure: {error_text(exc)}"
                if journal.unsettled():
                    reason += f"; {_unknown_reason(journal, files)}"
                await self._bundle.update_item(
                    item_id,
                    status=PhotoBatchStatus.COMPLETED,
                    telegram_message_ids=journal.ids,
                    error=reason,
                    completed_at=now,
                )
                await self._bundle.update_batch(
                    batch_id,
                    status=PhotoBatchStatus.COMPLETED,
                    error=reason,
                    last_run_at=now,
                )
            else:
                # Nothing was published — failing with no ids is correct; raise so
                # the caller/dispatcher reports a genuine failure.
                reason = (
                    _unknown_reason(journal, files, error_text(exc)) if journal.unsettled() else error_text(exc)
                )
                await self._bundle.update_item(
                    item_id,
                    status=PhotoBatchStatus.FAILED,
                    error=reason,
                    completed_at=now,
                )
                await self._bundle.update_batch(
                    batch_id,
                    status=PhotoBatchStatus.FAILED,
                    error=reason,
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
        due after the window; ``last_run_deferred`` counts those (#2054). A
        ``scheduled`` item past its time is no due work: the chat is read for
        its post instead (:meth:`settle_published`), and ``last_run_settled``
        counts the ones that were completed (#2330) — they are not among the
        returned due items. The item ``item_id`` names, when the claim does not
        take it and its post is not found either, is said by
        ``last_run_unclaimed`` (#2370).
        """
        self.last_run_failed = 0
        self.last_run_errors = []
        self.last_run_deferred = 0
        self.last_run_unclaimed = None
        now = datetime.now(timezone.utc)
        self.last_run_settled = 0 if item_id is not None else await self.settle_published(now)
        due_total = await self._bundle.count_due_items(now, item_id=item_id)
        if item_id is not None:
            item = await self._bundle.claim_next_due_item(now, item_id=item_id)
            if item is None:
                # Nothing of it is due to send: a scheduled item past its time
                # is read for instead (#2330). Completed by that read, the run
                # did what it was asked for; not found, the row says why the
                # claim did not take it (#2370) — it is still scheduled.
                self.last_run_settled = await self.settle_published(now, item_id=item_id)
                if not self.last_run_settled:
                    self.last_run_unclaimed = await self._unclaimed_reason(item_id)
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

    async def preview_due(self, now: datetime | None = None, *, item_id: int | None = None) -> DuePreview:
        """What a ``run_due`` would do now, without doing it — the dry run
        (#2330): the due items it would send, and the scheduled items past
        their time it would read the chat for. With ``item_id`` that item
        alone, as the targeted run would. Reads the store alone."""
        now = now or datetime.now(timezone.utc)
        return DuePreview(
            due_items=await self._bundle.count_due_items(now, item_id=item_id),
            scheduled_past=await self._bundle.photo_loader.list_scheduled_past(
                now - timedelta(seconds=SETTLE_GRACE_SEC), item_id=item_id
            ),
        )

    async def settle_published(self, now: datetime | None = None, *, item_id: int | None = None) -> int:
        """Complete every ``scheduled`` item past its time whose post the chat
        holds (#2330); return how many were.

        A ``scheduled`` row is no due work (#2076): Telegram publishes the post
        itself, and nothing else looked at the item after its time. The run
        reads the chat for each one ``SETTLE_GRACE_SEC`` past its time. The post
        found, the registry holds it and the item is ``completed`` with its live
        ids — what a photo Telegram published at once gets (#2077) — and the
        batch follows. Not found, the item is untouched and read again on the
        next run, up to ``SETTLE_GIVE_UP_SEC`` past its time: there the last
        read ends it. The chat holding no photo post near the time means the
        schedule was removed on Telegram's side, and the item is ``cancelled``;
        holding something that is not the item's post, it stays ``scheduled``
        with a note saying so — never ``cancelled`` over a post that may be out.
        A read that did not answer is one warning and no traceback, and waits
        for no flood: the item is read again next time, and after the day the
        same note ends it. Nothing is sent and nothing is unscheduled.
        """
        now = now or datetime.now(timezone.utc)
        due = await self._bundle.photo_loader.list_scheduled_past(
            now - timedelta(seconds=SETTLE_GRACE_SEC), item_id=item_id
        )
        settled = 0
        # Rows whose reads ended are not in the list (``list_scheduled_past``).
        for item in due:
            if item.id is None or item.schedule_at is None:
                continue
            settled += await self._settle_one(item, now)
        return settled

    async def _settle_one(self, item: PhotoBatchItem, now: datetime) -> bool:
        """Read the chat for one scheduled item past its time; ``True`` when the
        post was found and the item completed (#2330). Not found or not
        answered, the item is left for the next run — until
        ``SETTLE_GIVE_UP_SEC`` past its time, when this read is the last
        whatever it says."""
        assert item.id is not None and item.schedule_at is not None
        expired = now >= item.schedule_at + timedelta(seconds=SETTLE_GIVE_UP_SEC)
        try:
            read = await self._publish.confirm_scheduled_post(
                phone=item.phone,
                target_dialog_id=item.target_dialog_id,
                target_type=item.target_type,
                schedule_at=item.schedule_at,
                expected=_expected_posts(item),
                send_mode=item.send_mode,
                caption=item.caption,
                ref=f"photo_item:{item.id}",
            )
        except Exception as exc:
            # A read that did not answer is no verdict: one line in the log, no
            # traceback, and the item keeps its turn on the next run.
            reason = (
                describe_rpc_failure(exc)
                if isinstance(exc, (HandledFloodWaitError, TelegramRateLimitedError))
                else error_text(exc)
            )
            logger.warning(
                "settle_published: the chat read for scheduled photo item #%s (chat %s) did not "
                "answer — it stays scheduled and is read again next time: %s",
                item.id,
                item.target_dialog_id,
                reason,
            )
            if expired:
                # A read that kept failing for a day is not retried for ever either.
                failed = f"the chat read kept failing, the last time with: {reason}"
                await self._keep_scheduled(item, self._unconfirmed_reason(failed), uncertain=True)
            return False
        if read.ids:
            await self._complete_published(item, read.ids)
            return True
        if expired:
            if read.contested_owner is not None:
                # The post near the time is recorded for another photo item:
                # this item's own post is not in the chat, and saying whose it
                # is ends the reads without a never-sent verdict (#2330 review).
                seen = (
                    "the photo post(s) it holds near the time are recorded for another photo item "
                    f"({read.contested_owner})"
                )
                await self._keep_scheduled(item, self._unconfirmed_reason(seen), uncertain=True)
            else:
                await self._end_reads(item, read)
        return False

    async def _complete_published(self, item: PhotoBatchItem, ids: list[int]) -> None:
        """The chat holds the item's post: ``completed`` with its live ids, the
        reason the row carried untouched — it can name photos that are out
        (#2077). The registry row is written before this, by the read that
        found the post; the clock is read here, after it (#2291)."""
        now = datetime.now(timezone.utc)
        await self._bundle.update_item(
            item.id or 0,
            status=PhotoBatchStatus.COMPLETED,
            telegram_message_ids=ids,
            completed_at=now,
        )
        if item.batch_id:
            await self._sync_batch_status(item.batch_id, last_run_at=now)

    async def _end_reads(self, item: PhotoBatchItem, read: ScheduledPostRead) -> None:
        """A day past its time the item is read no more; the last read ends it
        (#2330). Cancelled only when the read covered the time and the chat
        holds no post at all near it — nothing was sent, and a caller may
        schedule the files again. Anything the chat holds there may be the
        item's own post come late, or the account's in a chat that does not
        mark it, so the row keeps ``scheduled`` and says what was seen."""
        assert item.id is not None
        if not read.spans or read.nearby:
            if not read.spans:
                # The read came short of the window — the bound of a busy chat
                # met first, or a read that did not answer: what it saw of the
                # account's posts there is no verdict on this item's.
                seen = "the chat read did not reach back past the schedule time"
            else:
                seen = (
                    f"it holds {read.nearby} photo post(s) near the time and none is this item's "
                    f"post — the row expects {_expected_posts(item)} of its own"
                )
            await self._keep_scheduled(item, self._unconfirmed_reason(seen), uncertain=True)
            return
        if not await self._bundle.cancel_item(item.id):
            return  # finished by another hand while the chat was being read
        # What the row said before stays above the reason: it can name photos
        # that are already out (#2077).
        kept, _had_retry_hint = _without_retry_hint(item.error)
        await self._bundle.update_item(item.id, error="\n".join([*kept, _NOTHING_SENT_REASON]))
        if item.batch_id:
            await self._sync_batch_status(item.batch_id, last_run_at=datetime.now(timezone.utc))

    @staticmethod
    def _unconfirmed_reason(what: str) -> str:
        """The note that ends an item's reads without a verdict (#2330):
        ``what`` says what the last one saw or met. The item stays
        ``scheduled`` — never ``cancelled`` over a post that may be out."""
        return (
            f"{SETTLE_ENDED_NOTE_PREFIX}: {what}. The item stays scheduled — check the chat before "
            "scheduling these files again; nothing was sent again"
        )

    async def _unclaimed_reason(self, item_id: int) -> str:
        """Why the item ``run_due(item_id=…)`` named was not run (#2370).

        The claim takes a row that is pending and due; it answers ``None`` for a
        row that is not there, one that is no longer pending and one that is not
        due yet alike. The row is read to tell them apart.
        """
        item = await self._bundle.get_item(item_id)
        if item is None:
            return f"Photo item #{item_id} was not run: there is no such item."
        if item.status != PhotoBatchStatus.PENDING:
            stored = f" (row: {str(item.error).splitlines()[0]})" if item.error else ""
            return f"Photo item #{item_id} was not run: it is {item.status.value} already{stored}."
        due = item.schedule_at.isoformat() if item.schedule_at else "its schedule time"
        return f"Photo item #{item_id} was not run: it is pending and not due before {due}."

    async def _item_journal(self, item_id: int) -> StepJournal:
        """The item's step journal: a confirmed group reaches the row together
        with its ids, in one write."""
        loader = self._bundle.photo_loader
        return await StepJournal.load(
            loader, item_id, persist=lambda journal: loader.confirm_item_steps(item_id, journal)
        )

    async def _send_owed(
        self,
        item_id: int,
        journal: StepJournal,
        *,
        phone: str,
        target_dialog_id: int,
        target_type: str | None,
        file_paths: list[str],
        send_mode: PhotoSendMode,
        caption: str | None,
        ref: str | None = None,
    ) -> list[int]:
        """Send what no confirmed step answers for — every file on a first run,
        the rest after a restart — and return every id the item holds (#2141)."""
        owed = journal.remaining(file_paths)
        if not owed:
            return journal.ids  # Telegram has them all: the run that sent them stopped before it could say so
        await self._send_item(
            item_id,
            phone=phone,
            target_dialog_id=target_dialog_id,
            target_type=target_type,
            file_paths=owed,
            send_mode=send_mode,
            # the caption reads on the first album only: of a resumed album it is already out
            caption=caption if send_mode is PhotoSendMode.SEPARATE or owed[0] == file_paths[0] else None,
            on_file_sent=journal.confirm,
            before_send=journal.leaving,
            ref=ref,
        )
        return journal.ids

    async def _run_claimed_item(self, item: PhotoBatchItem) -> None:
        # What goes out is on the row before the next group is tried (#2080), so
        # a refusal after part of the item leaves with the ids of that part. A
        # FAILED due item is terminal — claim_next_due_item only claims
        # status='pending' and no verb resets FAILED→PENDING — so it is never
        # re-run and cannot double-publish. The item's step journal says what
        # is confirmed: a run sends only what no confirmed step answers for,
        # so a requeued item (#2125) resumes instead of repeating (#2147).
        journal = await self._item_journal(item.id or 0)
        confirmed_before = journal.ids
        item_id = item.id or 0
        try:
            message_ids = await self._send_owed(
                item_id,
                journal,
                phone=item.phone,
                target_dialog_id=item.target_dialog_id,
                target_type=item.target_type,
                file_paths=item.file_paths,
                send_mode=item.send_mode,
                caption=item.caption,
            )
            # Read where the row is written (#2291): the upload and Telegram's
            # answer take their time — the claim's moment is not the end.
            now = datetime.now(timezone.utc)
            await self._bundle.update_item(
                item_id,
                status=PhotoBatchStatus.COMPLETED,
                telegram_message_ids=message_ids,
                completed_at=now,
            )
            if item.batch_id:
                await self._sync_batch_status(item.batch_id, last_run_at=now)
        except TaskNotActiveError:
            return  # cancelled meanwhile: the row is the cancel's
        except Exception as exc:
            now = datetime.now(timezone.utc)
            if await journal.failed(exc) is Delivery.UNKNOWN:
                # The last request got no answer: the files it named may be out.
                # Not sent again, and not called "not sent" (#2141).
                await self._fail_item(item, _unknown_reason(journal, item.file_paths, error_text(exc)), now)
                return
            reason = error_text(exc)
            if isinstance(exc, TelegramRateLimitedError) and journal.ids == confirmed_before:
                # Nothing left for this item in this run: a guard refused it before
                # dispatch — the account is flooded longer than the acquisition
                # waits. The item is not lost, it is early: back to pending, due
                # after the window (#2054). After part of it went out in this run
                # the rerun would repeat that part, so there it stays a failure.
                await self._defer_item(item, exc)
                return
            if journal.ids:
                # Part of the item is live: the reason names it and its ids, or
                # a rerun of the "unsent" item publishes that part a second time.
                reason = (
                    f"{len(journal.ids)} of {len(item.file_paths)} file(s) published, message ids {journal.ids}; "
                    f"the rest were not sent: {reason}. "
                    "The published files are live — rerun only the failed ones."
                )
            await self._fail_item(item, reason, now)

    async def _fail_item(self, item: PhotoBatchItem, reason: str, now: datetime) -> None:
        self.last_run_errors.append(f"item #{item.id}: {reason}")
        self.last_run_failed += 1
        await self._bundle.update_item(
            item.id or 0,
            status=PhotoBatchStatus.FAILED,
            error=reason,
            completed_at=now,
        )
        if item.batch_id:
            await self._sync_batch_status(item.batch_id, last_run_at=now, fallback_error=reason)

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
                    # A post the answer names went out: the registry holds it,
                    # as it holds every delivered photo (#2330).
                    text=item.caption,
                    ref=f"photo_item:{item_id}",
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
        due again — unless its last request got no answer: such an item is not
        sent again, it fails saying what is confirmed and what may be out
        (#2147)."""
        released = await self._bundle.photo_loader.release_abandoned_auto_files()
        if released:
            logger.warning("Released %d photo files an interrupted auto-upload run claimed", released)
        requeued = await self._bundle.requeue_running_items_on_startup(datetime.now(timezone.utc))
        await self._fail_items_left_unknown()
        return requeued

    async def _fail_items_left_unknown(self) -> None:
        """The start returned an item to ``pending`` whose journal holds a step
        that left without an answer. It is not run again: the files of that
        step may be out, and nobody can tell (#2141). An item nothing left is
        left alone — it is due again, and its next run sends what it owes."""
        pending = (await self._bundle.photo_loader.task_journals_in(PhotoBatchStatus.PENDING.value)).items()
        for item_id, journal in pending:
            if not journal.unsettled():
                continue
            item = await self._bundle.get_item(item_id)
            if item is None:
                continue
            now = datetime.now(timezone.utc)
            reason = _unknown_reason(journal, item.file_paths)
            await self._bundle.update_item(
                item_id, status=PhotoBatchStatus.FAILED, error=reason, completed_at=now
            )
            if item.batch_id:
                await self._sync_batch_status(item.batch_id, last_run_at=now, fallback_error=reason)

    async def _sync_batch_status(
        self,
        batch_id: int,
        *,
        last_run_at: datetime,
        fallback_error: str | None = None,
    ) -> None:
        items = await self._bundle.list_items_for_batch(batch_id)
        status = photo_batch_status_for(item.status for item in items)
        if status in (PhotoBatchStatus.HELD, PhotoBatchStatus.RUNNING, PhotoBatchStatus.SCHEDULED):
            await self._bundle.update_batch(batch_id, status=status, last_run_at=last_run_at)
            return
        # Every item is terminal (COMPLETED / FAILED / CANCELLED). FAILED
        # carries the reason that belongs to the run which failed last;
        # recognise CANCELLED so a COMPLETED+CANCELLED mix doesn't get stuck
        # RUNNING (audit #837/11).
        await self._bundle.update_batch(
            batch_id,
            status=status,
            error=fallback_error if status is PhotoBatchStatus.FAILED else None,
            last_run_at=last_run_at,
        )

    def load_manifest(self, manifest_path: str) -> list[dict]:
        """The entries of the manifest at ``manifest_path``: a list of mappings.

        Each entry is a mapping (``files`` — a list of file paths; ``at``; …).
        A file that cannot be read or parsed is refused naming the manifest,
        not left as a traceback; so are a list of anything but mappings and a
        ``files`` that is no list — a string used to be walked character by
        character and refused as ``File not found: …/a`` (#2351).
        """
        path = Path(manifest_path)
        if not path.exists():
            raise ValueError(f"Manifest not found: {path}")
        try:
            text = path.read_text(encoding="utf-8")
        except OSError as exc:
            reason = exc.strerror or error_text(exc)
            raise ValueError(f"Manifest {path} cannot be read: {reason}") from exc
        except UnicodeDecodeError as exc:
            raise ValueError(f"Manifest {path} cannot be read: {error_text(exc)}") from exc
        data = self._parse_manifest(path, text)
        if not isinstance(data, list):
            raise ValueError("Manifest must be a list")
        for number, entry in enumerate(data, 1):
            if not isinstance(entry, dict):
                raise ValueError(
                    f"Manifest {path}: entry #{number} must be a mapping with a 'files' list, "
                    f"not {type(entry).__name__}"
                )
            files = entry.get("files")
            if files is None:
                if "files" in entry:
                    raise ValueError(
                        f"Manifest {path}: 'files' of entry #{number} must be a list of file paths, not null"
                    )
                continue  # no key at all: create_batch takes its default empty list
            if not isinstance(files, list):
                raise ValueError(
                    f"Manifest {path}: 'files' of entry #{number} must be a list of file paths, "
                    f"not {type(files).__name__}"
                )
        return data

    @staticmethod
    def _parse_manifest(path: Path, text: str) -> object:
        """The parsed manifest: JSON by the file's suffix, YAML otherwise."""
        try:
            if path.suffix.lower() == ".json":
                return json.loads(text)
            return yaml.safe_load(text)
        except json.JSONDecodeError as exc:
            raise ValueError(f"Manifest {path} is not valid JSON: {error_text(exc)}") from exc
        except yaml.YAMLError as exc:
            raise ValueError(f"Manifest {path} is not valid YAML: {yaml_error_text(exc)}") from exc

    @staticmethod
    def _parse_schedule_at(value: object) -> datetime:
        if not isinstance(value, str) or not value.strip():
            raise ValueError("Batch entry must include 'at'")
        return parse_required_schedule_datetime(value)
