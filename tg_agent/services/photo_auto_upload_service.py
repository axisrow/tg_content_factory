from __future__ import annotations

import asyncio
import logging
import os
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path

from pydantic import ValidationError

from tg_agent.database.bundles import PhotoLoaderBundle
from tg_agent.models import PhotoAutoUploadJob, PhotoSendMode
from tg_agent.parsers import bare_channel_id
from tg_agent.services.photo_publish_service import PhotoPublishService
from tg_agent.services.photo_task_service import IMAGE_EXTENSIONS
from tg_agent.utils.errors import error_text

logger = logging.getLogger(__name__)


def _image_candidates(folder: Path) -> list[str]:
    return [
        str(path)
        for path in sorted(folder.iterdir())
        if path.is_file() and path.suffix.lower() in IMAGE_EXTENSIONS
    ]


def _folder_key(folder_path: str) -> str:
    """The identity of a folder: its resolved path, so that a trailing slash,
    a ``..`` segment or a symlink names the directory a job already watches."""
    return str(Path(folder_path).resolve())


def _same_folder(first: str, second: str) -> bool:
    """Whether two folder keys name one directory.

    Equal keys do. Two that are not equal may all the same: on a filesystem
    that matches names without regard to their case — a macOS volume, for one
    — ``shots`` and ``SHOTS`` are one directory, which ``resolve`` keeps
    apart; so the filesystem is asked, with ``os.path.samefile``. A folder
    that is gone is told by its key alone: the filesystem cannot speak for
    it, and nothing is raised here."""
    if first == second:
        return True
    try:
        return os.path.samefile(first, second)
    except OSError:
        return False


#: The peer kinds the ``-100`` marker belongs to: their bare and marked ids
#: are one chat, as the resolver reads them.
_MARKED_CHANNEL_TYPES = frozenset({"channel", "supergroup", "gigagroup"})


def _dialog_key(dialog_id: int, target_type: str | None) -> tuple[str, int]:
    """The peer a job sends to, as its target type names it (#2367 review).

    ``bare_channel_id`` drops the peer kind along with the marker, so a user
    id and a channel's bare id — or a basic group's small negative id and a
    user's positive one — bare-compare equal while naming different peers to
    resolve and to post to. The comparison therefore carries the family: a
    peer of the marked family — and a job whose target nobody recorded — is
    told by its bare id (the marked and the bare id of one channel are one
    chat); every other family — Saved Messages, a user, a bot, a basic group —
    is its own, its id taken as it is.
    """
    if target_type is None or target_type in _MARKED_CHANNEL_TYPES:
        return ("channel", bare_channel_id(dialog_id))
    return (target_type, dialog_id)


def _watching_job(
    jobs: Iterable[PhotoAutoUploadJob],
    phone: str,
    target_dialog_id: int,
    folder_path: str,
    *,
    target_type: str | None = None,
    except_job_id: int | None = None,
) -> PhotoAutoUploadJob | None:
    """The job among ``jobs`` that already uploads ``folder_path`` to
    ``target_dialog_id`` from ``phone``; ``None`` when there is none.

    The dialog is read with :func:`_dialog_key` — the marked and the bare id
    of one channel are one chat, as the resolver sees them, and two different
    peer kinds under one number are not — and the folder by
    :func:`_folder_key`, two keys being one folder when the filesystem says
    so (:func:`_same_folder` — on a macOS volume ``shots`` and ``SHOTS`` are
    one directory, and a second job was armed on it, #2367). A paused job
    counts: resumed, it posts what the other job sent meanwhile, its own
    ledger knowing none of it."""
    dialog = _dialog_key(target_dialog_id, target_type)
    folder = _folder_key(folder_path)
    for job in jobs:
        if job.id == except_job_id or job.phone != phone:
            continue
        if _dialog_key(job.target_dialog_id, job.target_type) == dialog and _same_folder(
            _folder_key(job.folder_path), folder
        ):
            return job
    return None


@dataclass(frozen=True)
class PhotoAutoPreview:
    """A dry-run plan: the files a job *would* publish, and where, without sending.

    Returned by ``run_job(dry_run=True)`` / ``run_due(dry_run=True)`` so callers can
    show "what would be posted" without any Telegram I/O, dedup marking, or job-state
    mutation. ``send_mode`` already reflects the album→separate fallback so the preview
    matches what the real send would do.
    """

    job_id: int
    target_dialog_id: int
    target_title: str | None
    target_type: str | None
    send_mode: PhotoSendMode
    files: list[str] = field(default_factory=list)


class PhotoAutoUploadService:
    def __init__(self, bundle: PhotoLoaderBundle, publish: PhotoPublishService):
        self._bundle = bundle
        self._publish = publish

    async def create_job(self, job: PhotoAutoUploadJob) -> int:
        self._validate_folder(job.folder_path)
        await self._refuse_watched_folder(
            job.phone, job.target_dialog_id, job.folder_path, target_type=job.target_type
        )
        return await self._bundle.create_auto_job(job)

    async def list_jobs(self, active_only: bool = False) -> list[PhotoAutoUploadJob]:
        return await self._bundle.list_auto_jobs(active_only)

    async def unreadable_jobs(self, active_only: bool = False) -> list[tuple[int, str]]:
        """``(id, reason)`` of the jobs whose stored row the model does not accept
        (#2355). ``list_jobs`` leaves them out; a reader that shows the list
        shows these with it — a row no command reads is one the operator must
        see, to repair or delete it by id."""
        return await self._bundle.photo_loader.unreadable_auto_jobs(active_only)

    async def get_job(self, job_id: int) -> PhotoAutoUploadJob | None:
        return await self._bundle.get_auto_job(job_id)

    async def update_job(
        self,
        job_id: int,
        *,
        folder_path: str | None = None,
        send_mode: PhotoSendMode | None = None,
        caption: str | None = None,
        interval_minutes: int | None = None,
        is_active: bool | None = None,
    ) -> None:
        """Change the named fields of job ``job_id``.

        The job as it would be written goes through the model first (#2355):
        ``update_auto_job`` sets columns with raw SQL, and ``auto-update <id>
        --interval 0`` stored what ``PhotoAutoUploadJob`` forbids — a row no
        command could read from then on. A value the model refuses is refused
        here, before anything is written, as ``create_job`` refuses it; the
        reason is the model's own. A row that does not read is repaired through
        this same door: the new values are judged on their own."""
        if folder_path is not None:
            self._validate_folder(folder_path)
            job = await self._job_or_none(job_id)
            if job is not None:
                # The account and the dialog are the job's own: the folder is
                # refused against the jobs that share them, itself left out.
                await self._refuse_watched_folder(
                    job.phone,
                    job.target_dialog_id,
                    folder_path,
                    target_type=job.target_type,
                    except_job_id=job_id,
                )
        self._validate_changes(
            await self._job_or_none(job_id),
            folder_path=folder_path,
            send_mode=send_mode,
            caption=caption,
            interval_minutes=interval_minutes,
            is_active=is_active,
        )
        # The twin check above runs for a readable job on a folder change. A
        # row stored but unreadable (#2355) reads as absent here, so repairing
        # it — an interval-only change included — would arm a second job on
        # the folder one created meanwhile, and both would post the same
        # files. The stored identity is checked itself, from the raw row; a
        # repair that pauses the job posts nothing and is refused by nothing.
        stored = await self._bundle.photo_loader.raw_auto_job(job_id)
        if stored is not None and is_active is not False:
            try:
                await self._bundle.get_auto_job(job_id)
            except ValidationError:
                await self._refuse_watched_folder(
                    stored["phone"],
                    stored["target_dialog_id"],
                    folder_path if folder_path is not None else stored["folder_path"],
                    target_type=stored["target_type"],
                    except_job_id=job_id,
                )
        await self._bundle.update_auto_job(
            job_id,
            folder_path=folder_path,
            send_mode=send_mode,
            caption=caption,
            interval_minutes=interval_minutes,
            is_active=is_active,
        )

    async def _job_or_none(self, job_id: int) -> PhotoAutoUploadJob | None:
        """The job, or ``None`` — for a job that is not there, and for a row
        the model does not accept (#2355): that one is changed by this service
        without being read, or it could never be repaired."""
        try:
            return await self._bundle.get_auto_job(job_id)
        except ValidationError:
            return None

    @staticmethod
    def _validate_changes(
        job: PhotoAutoUploadJob | None,
        *,
        folder_path: str | None,
        send_mode: PhotoSendMode | None,
        caption: str | None,
        interval_minutes: int | None,
        is_active: bool | None,
    ) -> None:
        """Refuse a change the model would not store, before it is stored
        (#2355). The job as the write would leave it is built and validated:
        the stored job with the named fields replaced. A row that does not
        read is no base — the named fields are judged on a bare job, so a
        repair passes and a second bad value does not.

        ``model_copy(update=…)`` is no check at all: pydantic takes the update
        on trust, so the result is validated here field by field."""
        changes: dict[str, object] = {}
        if folder_path is not None:
            changes["folder_path"] = folder_path
        if send_mode is not None:
            changes["send_mode"] = send_mode
        if caption is not None:
            changes["caption"] = caption
        if interval_minutes is not None:
            changes["interval_minutes"] = interval_minutes
        if is_active is not None:
            changes["is_active"] = is_active
        if not changes:
            return
        base: dict[str, object] = (
            job.model_dump() if job is not None else {"phone": "", "target_dialog_id": 0, "folder_path": ""}
        )
        PhotoAutoUploadJob.model_validate({**base, **changes})

    async def _refuse_watched_folder(
        self,
        phone: str,
        target_dialog_id: int,
        folder_path: str,
        *,
        target_type: str | None = None,
        except_job_id: int | None = None,
    ) -> None:
        """Refuse ``folder_path`` while another job of ``phone`` uploads it to
        ``target_dialog_id`` (#2367).

        The sent-file ledger is kept per job (``UNIQUE(job_id, file_path)``),
        so two jobs of one account on one folder and one dialog post every
        file of the folder twice — a re-run of ``auto-create``, or a job
        registered twice, doubled every upload from then on. The dialog is
        compared as its peer family says it (:func:`_dialog_key`): a job for
        another folder, another dialog, another peer kind or another account
        is another job and passes."""
        twin = _watching_job(
            await self._bundle.list_auto_jobs(),
            phone,
            target_dialog_id,
            folder_path,
            target_type=target_type,
            except_job_id=except_job_id,
        )
        if twin is None:
            return
        raise ValueError(
            f"Auto job #{twin.id} already watches folder {twin.folder_path} for {twin.phone} -> dialog "
            f"{twin.target_dialog_id}: a second job on the folder would post every file twice. "
            f"Use job #{twin.id} for it."
        )

    async def delete_job(self, job_id: int) -> None:
        """Delete job ``job_id`` with its sent-file ledger.

        The row is not read first: one the model does not accept is deleted by
        its id the same way (#2355) — it is the way out of a row no command
        reads."""
        await self._bundle.delete_auto_job(job_id)

    async def _due_jobs(self) -> tuple[list[PhotoAutoUploadJob], list[str]]:
        """The due jobs, and the active rows that do not read as failures.

        The list is the one every reader sees (#2355): a row the model does not
        accept is left out of it, and comes back here by id with its reason —
        it is no job to run, and is reported as a failure of its own, so the
        run names it (#2048) while the due jobs behind it still run."""
        now = datetime.now(timezone.utc)
        due = [job for job in await self._bundle.list_auto_jobs(active_only=True) if self._is_due(job, now)]
        unreadable = [
            f"job #{job_id}: its row does not read ({reason})"
            for job_id, reason in await self.unreadable_jobs(active_only=True)
        ]
        return due, unreadable

    async def run_due(
        self,
        dry_run: bool = False,
        on_progress: Callable[[int, int], None] | None = None,
    ) -> int | list[PhotoAutoPreview]:
        """Run every due job. In dry-run mode, return a per-job preview list instead of
        sending — no Telegram I/O, no dedup marking, no job-state mutation.

        A job paused after it was listed is skipped and not counted (#2181).

        A job that could not run does not stop the jobs behind it (#2048): its
        reason stays on its own row, and the run ends in a failure naming it.
        A row the model does not accept is one such job (#2355): named in that
        failure, while the jobs that read still run. A dry run previews the
        jobs that read and does not fail for the row that does not — it sends
        nothing, so there is nothing it failed to send; the row is said by the
        list it was skipped from."""
        due_jobs, failures = await self._due_jobs()
        unreadable = len(failures)  # counted once each: they are due, and not run
        if dry_run:
            previews: list[PhotoAutoPreview] = []
            for job in due_jobs:
                preview = await self.run_job(job.id or 0, dry_run=True)
                assert isinstance(preview, PhotoAutoPreview)  # narrow for type-checkers
                previews.append(preview)
            if failures:
                # Nothing was to be sent, so nothing failed; but a plan that
                # leaves a job out without a word reads as "nothing due" for it.
                logger.warning(
                    "Photo auto upload dry run skipped %d active job(s) whose row does not read: %s",
                    len(failures),
                    "; ".join(failures),
                )
            return previews
        processed = 0
        for job in due_jobs:
            try:
                run = await self.run_job(job.id or 0)
            except Exception as exc:
                failures.append(f"job #{job.id}: {error_text(exc)}")
                continue
            if run is None:  # paused since the list: not run, so not processed
                continue
            processed += 1
            if on_progress is not None:
                on_progress(processed, len(due_jobs))
        if failures:
            raise ValueError(
                f"{len(failures)} of {len(due_jobs) + unreadable} due auto job(s) failed: "
                + "; ".join(failures)
            )
        return processed

    async def run_job(self, job_id: int, dry_run: bool = False) -> int | PhotoAutoPreview | None:
        """Publish new files for a job: how many were sent. In dry-run mode, return a
        :class:`PhotoAutoPreview` of what *would* be sent and exit before any send,
        dedup mark, or state update.

        A job paused before its files are claimed does not run — nothing is sent,
        nothing is written, the answer is ``None`` (#2181). An upload that has
        already begun is not cancelled."""
        job = await self._bundle.get_auto_job(job_id)
        if job is None:
            raise ValueError(f"Auto job not found: {job_id}")
        if not dry_run and not job.is_active:
            # Listed as due before the pause was confirmed (#2181): the pause is
            # the end of the job's turn — its folder is not even read.
            logger.info("Photo auto upload job %s was skipped: paused before its files were claimed", job.id)
            return None
        try:
            self._validate_folder(job.folder_path)
            files = await self._collect_new_files(job)
        except Exception as exc:
            # One job's missing folder is that job's own failure: on its row,
            # and no one else's — the jobs behind it still run (#2048).
            if not dry_run:
                logger.warning("Photo auto upload job %s was not run: %s", job.id, error_text(exc))
                await self._bundle.update_auto_job(
                    job.id or 0, error=error_text(exc), last_run_at=datetime.now(timezone.utc)
                )
            raise
        send_mode = job.send_mode
        if send_mode == PhotoSendMode.ALBUM and len(files) < 2:
            send_mode = PhotoSendMode.SEPARATE
        if dry_run:
            # Build the plan and bail out before any side effect: no send_now(), no
            # claim, no mark_auto_file_sent(), no update_auto_job() — job state stays frozen.
            return PhotoAutoPreview(
                job_id=job.id or 0,
                target_dialog_id=job.target_dialog_id,
                target_title=job.target_title,
                target_type=job.target_type,
                send_mode=send_mode,
                files=files,
            )
        now = datetime.now(timezone.utc)
        # The files are taken before anything leaves (#2046): a second run of the
        # job — the worker's tick under a manual run-due — finds them taken and
        # sends only what is its own. The claim is also where an upload begins,
        # and it takes nothing of a job paused by then: a pause confirmed before
        # it stops the upload, one after it does not (#2181).
        claimed = await self._bundle.photo_loader.claim_auto_files(job.id or 0, files)
        if not claimed:
            # Nothing of this run's own is free. A job still active gets its
            # interval restarted; one paused since the reload above did not run.
            current = await self._bundle.get_auto_job(job.id or 0)
            if current is not None and not current.is_active:
                logger.info(
                    "Photo auto upload job %s was skipped: paused before its files were claimed", job.id
                )
                return None
            await self._bundle.update_auto_job(job.id or 0, error="", last_run_at=now)
            return 0
        confirmed: set[str] = set()

        async def _mark_sent(file_path: str, _ids: list[int], _jid: int = job.id or 0) -> None:
            # Mark each file the moment it is published so a mid-batch failure
            # doesn't re-send already-sent files next cycle (audit #835/4).
            confirmed.add(file_path)
            await self._bundle.mark_auto_file_sent(_jid, file_path)

        try:

            await self._publish.send_now(
                phone=job.phone,
                target_dialog_id=job.target_dialog_id,
                target_type=job.target_type,
                file_paths=claimed,
                send_mode=send_mode,
                caption=job.caption,
                on_file_sent=_mark_sent,
                ref=f"photo_auto:{job.id or 0}",
            )
            await self._bundle.update_auto_job(
                job.id or 0,
                error="",
                last_run_at=now,
                last_seen_marker=claimed[-1],
            )
            return len(claimed)
        except Exception as exc:
            logger.exception(
                "Photo auto upload run failed: job_id=%s phone=%s target_dialog_id=%s "
                "folder_path=%r files=%d",
                job.id,
                job.phone,
                job.target_dialog_id,
                job.folder_path,
                len(files),
            )
            await self._bundle.update_auto_job(job.id or 0, error=error_text(exc), last_run_at=now)
            raise
        finally:
            # What this run took and did not send was never out: free for the
            # next run after a failure, a cancellation or a stop (#2046).
            await self._bundle.photo_loader.release_auto_files(
                job.id or 0, [path for path in claimed if path not in confirmed]
            )

    async def _collect_new_files(self, job: PhotoAutoUploadJob) -> list[str]:
        folder = Path(job.folder_path)
        candidates = await asyncio.to_thread(_image_candidates, folder)
        fresh: list[str] = []
        for file_path in candidates:
            if await self._bundle.has_sent_auto_file(job.id or 0, file_path):
                continue
            fresh.append(file_path)
        return fresh

    @staticmethod
    def _is_due(job: PhotoAutoUploadJob, now: datetime) -> bool:
        if not job.is_active:
            return False
        if job.last_run_at is None:
            return True
        return job.last_run_at + timedelta(minutes=job.interval_minutes) <= now

    @staticmethod
    def _validate_folder(folder_path: str) -> None:
        if not folder_path.strip():
            # `Path("")` is `.`, which exists: an empty path was taken for the
            # working directory of whichever process runs the job (#2376).
            raise ValueError(
                "Folder not given: an empty path would be read as the working directory "
                "of the process that runs the job"
            )
        path = Path(folder_path)
        if not path.exists() or not path.is_dir():
            raise ValueError(f"Folder not found: {folder_path}")
