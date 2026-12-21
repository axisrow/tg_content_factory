"""Shared async bodies for the ``photo-loader`` CLI group (epic #959, Wave 3 — #1123).

Migrated off the argparse dispatcher onto the Typer ``app`` (see
``tg_agent/cli/typer_commands.py``). Each leaf sub-command is a plain ``async def
*_impl`` here — no local ``asyncio.run`` and no ``argparse.Namespace``. A thin
``run(args)`` adapter is kept for the argparse leaf audit and existing tests.

Every sub-command needs the photo-loader service stack (pool + publish + task +
auto services); :func:`_run_with_services` builds it once, runs the body, and
tears the pool down — so the per-command bodies stay focused on their own logic.
"""

from __future__ import annotations

import argparse
import asyncio
import sys
import time
from collections.abc import Awaitable, Callable
from datetime import datetime, timezone
from pathlib import Path
from typing import TypeVar

import typer
from pydantic import ValidationError

from tg_agent.cli import runtime
from tg_agent.cli.commands.common import (
    MAX_CLI_LIMIT,
    MAX_INTERVAL_MINUTES,
    PhotoMode,
    apply_startup,
    caller_path,
    cli_error,
    positive_count,
    raise_connect_deferral,
    require_account_phone,
    require_connected_phone,
    run_async,
)
from tg_agent.database.bundles import PhotoLoaderBundle
from tg_agent.models import PhotoAutoUploadJob, PhotoSendMode
from tg_agent.services.channel_service import ChannelService
from tg_agent.services.photo_auto_upload_service import PhotoAutoUploadService
from tg_agent.services.photo_publish_service import PhotoPublishService
from tg_agent.services.photo_task_service import PhotoTarget, PhotoTaskService
from tg_agent.telegram.backends import SchedulePublishedImmediatelyError
from tg_agent.utils.errors import error_text

T = TypeVar("T")


class _Services:
    """The photo-loader service bundle a sub-command operates on."""

    def __init__(self, db, pool, bundle, publish, tasks, auto, channel_service) -> None:
        self.db = db
        self.pool = pool
        self.bundle = bundle
        self.publish = publish
        self.tasks = tasks
        self.auto = auto
        self.channel_service = channel_service


async def _run_with_services(
    config_path: str, body: Callable[[_Services], Awaitable[T]], *, phone: str | None = None
) -> T | None:
    """Build the photo-loader service stack, run ``body``, then tear the pool down.

    A ``ValueError`` from an unresolvable target (bad username, "me" without a
    connected account, …) is reported cleanly and exits 1 — matching the pre-Typer
    behaviour, not a raw traceback.

    ``phone`` is the account a command acts for (#2364). It is checked where it is
    given: an account of the project, named before any account connects, and
    connected in this pool — a row for an account with no client here (a batch, an
    item, a job) is one the worker would fail with ``no_client`` at its due tick.
    """
    config, db = await runtime.init_db(config_path)
    pool = None
    try:
        if phone is not None:
            await require_account_phone(config, db, phone)
        # A pinned read initializes only the requested account (#2237): an
        # unrelated account's flood deferral must not stand in for this one's
        # own `not connected` (#2364 review).
        _, pool = await runtime.init_pool(config, db, phones=[phone] if phone is not None else None)
        bundle = PhotoLoaderBundle.from_database(db)
        publish = PhotoPublishService(pool, db=db)
        tasks = PhotoTaskService(bundle, publish)
        auto = PhotoAutoUploadService(bundle, publish)
        channel_service = ChannelService(db, pool, None)  # type: ignore[arg-type]
        services = _Services(db, pool, bundle, publish, tasks, auto, channel_service)
        if phone is not None:
            require_connected_phone(pool, phone)
        return await body(services)
    except ValueError as exc:
        print(f"Error: {error_text(exc)}", file=sys.stderr)
        sys.exit(1)
    finally:
        if pool is not None:
            await pool.disconnect_all()
        await db.close()


async def _resolve_self_target(pool, phone: str | None) -> PhotoTarget:
    """Resolve "me"/"self" to the account's own Saved Messages dialog id."""
    from tg_agent.telegram.backends import adapt_transport_session

    if phone:
        # A specific account was requested. Its Saved Messages id is account-specific,
        # and deferred paths (schedule-send/batch-create/auto-create) persist `phone`
        # separately from this dialog_id. Falling back to another account here would
        # store *that* account's self-id against the requested phone, so a later
        # publish would deliver to the wrong account's chat. Fail instead.
        result = await pool.get_client_by_phone(phone)
        if result is None:
            raise ValueError(
                f"Could not resolve target 'me': account {phone} is not connected/available"
            )
    else:
        result = await pool.get_available_client()
        if result is None:
            raise ValueError("Could not resolve target 'me': no connected Telegram account")
    session, acquired_phone = result
    session = adapt_transport_session(session, disconnect_on_close=False)
    try:
        me = await session.fetch_me()
    finally:
        # Release the lease promptly (mirrors channel.py); the subsequent send/
        # schedule call re-acquires it. disconnect_all() in the finally is the
        # backstop, but explicit release keeps the pool tidy for other callers.
        await pool.release_client(acquired_phone)
    self_id = getattr(me, "id", None)
    if self_id is None:
        raise ValueError("Could not resolve target 'me': failed to fetch account id")
    # target_type="saved" so PhotoPublishService → resolve_dialog_entity maps it to
    # PeerUser (Saved Messages). Any other value (e.g. "user") falls through to
    # PeerChannel(abs(id)), which mis-resolves the self user-id as a channel.
    return PhotoTarget(dialog_id=int(self_id), title="Saved Messages", target_type="saved")


async def _resolve_target(raw: str, pool, phone: str | None = None) -> PhotoTarget:
    # "me"/"self" is the account's Saved Messages — parity with `dialogs send`,
    # which resolves it natively. resolve_channel() rejects it (it is a user, not a
    # channel), so handle it explicitly here instead of crashing in int(raw).
    if raw.strip().lower() in {"me", "self"}:
        return await _resolve_self_target(pool, phone)
    try:
        return PhotoTarget(dialog_id=int(raw))
    except ValueError as exc:
        info = await pool.resolve_channel(raw)
        if not info:
            raise ValueError(f"Could not resolve target: {raw}") from exc
        return PhotoTarget(
            dialog_id=int(info["channel_id"]),
            title=info.get("title"),
            target_type=info.get("channel_type"),
        )


def _parse_schedule_at(value: str) -> datetime:
    from tg_agent.utils.datetime import parse_required_schedule_datetime

    return parse_required_schedule_datetime(value)


def _format_eta(seconds: float) -> str:
    if seconds <= 0:
        return "0m"
    minutes = int(round(seconds / 60))
    if minutes < 1:
        return "<1m"
    if minutes < 60:
        return f"{minutes}m"
    hours, mins = divmod(minutes, 60)
    return f"{hours}h {mins}m" if mins else f"{hours}h"


def _make_progress_printer(label: str) -> tuple[Callable[[int, int], None], dict[str, int]]:
    started = time.monotonic()
    state = {"done": 0, "total": 0}

    def _progress(done: int, total: int) -> None:
        state["done"] = done
        state["total"] = total
        remaining = max(total - done, 0)
        eta = 0.0 if done <= 0 else (time.monotonic() - started) * remaining / done
        print(f"[{done}/{total}] {label} processed  (~{_format_eta(eta)} left)")

    return _progress, state


def _print_progress_summary(label: str, processed: int, state: dict[str, int]) -> None:
    total = state["total"] or processed
    if total or processed:
        print(f"Progress: {processed}/{total} {label} processed.")


async def dialogs_impl(config_path: str, *, phone: str) -> None:
    """List dialogs for an account."""
    async def _body(s: _Services) -> None:
        dialogs = await s.channel_service.get_my_dialogs(phone)
        if not dialogs:
            # The cache read is an exact match on the phone, so a phone that is
            # not a connected account (a typo, a missing `+`) reads empty too —
            # and its refresh builds nothing. Answer as `dialogs list` does.
            if not s.pool.clients:
                cli_error("No connected accounts.")
            if phone not in s.pool.clients:
                raise_connect_deferral(s.pool, phone)
                cli_error(f"Account {phone} not connected.")
            # The list is the dialog cache, not a live read (#1923): empty means
            # the cache was never built for this account — silence with exit 0
            # read as "this account has no dialogs" (#1977).
            cli_error(
                f"No cached dialogs for {phone}: the dialog cache was never built for "
                f"this account. Build it with `photo-loader refresh --phone {phone}`."
            )
        for dialog in dialogs:
            print(
                f"{dialog['channel_id']:>14}  {dialog['channel_type']:<12} {dialog['title']}"
            )
    await _run_with_services(config_path, _body)


async def refresh_impl(config_path: str, *, phone: str) -> None:
    """Refresh the dialog cache for the photo loader."""
    async def _body(s: _Services) -> None:
        dialogs = await s.channel_service.get_my_dialogs(phone, refresh=True)
        if getattr(dialogs, "partial", False):
            # An incomplete sweep is not a refreshed cache (#1350), though what
            # it reached is saved (#1359): a failure with its numbers, not a
            # warning the exit code hides (#1974).
            cli_error(
                f"Dialog refresh did not complete: {getattr(dialogs, 'saved', 0)} dialog(s) "
                "saved to dialog_cache, stale entries were kept. Run the refresh again to continue."
            )
        print(f"Dialogs refreshed: {len(dialogs)} total.")
    await _run_with_services(config_path, _body, phone=phone)


async def send_impl(
    config_path: str, *, phone: str, target: str, files: list[str], mode: str = "album", caption: str | None = None
) -> None:
    """Send photos now."""
    async def _body(s: _Services) -> None:
        item = await s.tasks.send_now(
            phone=phone,
            target=await _resolve_target(target, s.pool, phone=phone),
            file_paths=files,
            mode=mode,
            caption=caption,
        )
        if item.error:
            # Some files are live, some failed: the item is COMPLETED on purpose
            # (#864), so the report says what went out — a caller must not rerun
            # the whole batch and publish the live files twice (#1943).
            sent_ids = item.telegram_message_ids or []
            cli_error(
                f"Photo item #{item.id}: {len(sent_ids)} of {len(item.file_paths)} file(s) "
                f"published, message ids {sent_ids}; {item.error}. "
                "The published files are live — rerun only the failed ones."
            )
        print(f"Sent photo item #{item.id} status={item.status}")
    await _run_with_services(config_path, _body, phone=phone)


async def schedule_send_impl(
    config_path: str,
    *,
    phone: str,
    target: str,
    files: list[str],
    at: str,
    mode: str = "album",
    caption: str | None = None,
) -> None:
    """Schedule a photo send via Telegram."""
    async def _body(s: _Services) -> None:
        try:
            item = await s.tasks.schedule_send(
                phone=phone,
                target=await _resolve_target(target, s.pool, phone=phone),
                file_paths=files,
                mode=mode,
                schedule_at=_parse_schedule_at(at),
                caption=caption,
            )
        except SchedulePublishedImmediatelyError as exc:
            # #2077: Telegram published the photos at once. Nothing is queued to
            # cancel and nothing is scheduled — a rerun posts the files twice.
            cli_error(error_text(exc))
        if item.error:
            # Some files are already queued on Telegram: a caller that reruns
            # the whole request schedules them twice. Name what is queued and
            # the item that takes it back (#1981).
            queued_ids = item.telegram_message_ids or []
            cli_error(
                f"Photo item #{item.id}: {len(queued_ids)} of {len(item.file_paths)} file(s) "
                f"scheduled, message ids {queued_ids}; {item.error}. "
                f"The scheduled files are queued on Telegram — cancel item #{item.id} "
                "before retrying them."
            )
        print(f"Scheduled photo item #{item.id} status={item.status}")
    await _run_with_services(config_path, _body, phone=phone)


def _anchor_manifest_entries(entries: list[dict], manifest: str) -> list[dict]:
    """Anchor the manifest's relative file entries to the manifest directory (#1959).

    The manifest path is already caller-anchored (``caller_path``), but the
    relative entries INSIDE it used to resolve against the process cwd — which
    is now the project root, so a same-named file from the root would be
    queued and sent instead of the caller's photo (#2090's promise, restated:
    relative manifest entries belong to the manifest).
    """
    manifest_dir = Path(manifest).expanduser().resolve().parent
    for entry in entries:
        files = entry.get("files")
        if isinstance(files, list):
            entry["files"] = [
                str(path) if Path(str(path)).is_absolute()
                else str((manifest_dir / str(path)).resolve())
                for path in files
                if str(path).strip()  # blanks are validate_files' drop, not paths
            ]
    return entries


async def batch_create_impl(
    config_path: str, *, phone: str, target: str, manifest: str, caption: str | None = None
) -> None:
    """Create a delayed batch from a manifest."""
    async def _body(s: _Services) -> None:
        entries = _anchor_manifest_entries(s.tasks.load_manifest(manifest), manifest)
        batch_id = await s.tasks.create_batch(
            phone=phone,
            target=await _resolve_target(target, s.pool, phone=phone),
            entries=entries,
            caption=caption,
        )
        print(f"Created photo batch #{batch_id}")
    await _run_with_services(config_path, _body, phone=phone)


async def _auto_job_or_missing(s: _Services, job_id: int):
    """The auto-upload job ``job_id``, or a refusal that names it (#1965)."""
    job = await s.auto.get_job(job_id)
    if not job:
        cli_error(f"Auto job #{job_id} not found.")
    return job


async def _auto_job_id_or_missing(s: _Services, job_id: int) -> int:
    """``job_id`` once a job of that id is stored, or a refusal that names it.

    For a command that needs the job's id and not the job (#1965's refusal
    kept). The answer is read off the one job read every caller makes, which
    tells all three cases apart (#2355): ``None`` is a job that is not there —
    refused by name; a ``ValidationError`` is a row the model does not accept,
    stored all the same — it is no job to read, but it is changed and deleted
    by its id, and reading it first would lock it out of its own fix."""
    try:
        job = await s.auto.get_job(job_id)
    except ValidationError:
        return job_id
    if job is None:
        cli_error(f"Auto job #{job_id} not found.")
    return job_id


def _folder_option(value: str) -> str:
    """``--folder`` as the caller spelled it, or a usage error for an empty one (#2376).

    Called BEFORE ``caller_path``: that resolves ``""`` to the working directory
    of the command, and a job armed on it uploads whatever lies there on its
    next due pass — a project folder, a downloads folder. A blank value names
    nothing; ``.`` names the directory the caller is in."""
    if not value.strip():
        raise typer.BadParameter(
            "an empty value is the working directory of the command — the job would upload "
            "whatever lies there; name the folder",
            param_hint="--folder",
        )
    return value


def _interval_option(value: int | None) -> int | None:
    """``--interval`` in minutes, or a usage error for one below 1 (#2355).

    ``PhotoAutoUploadJob.interval_minutes`` is ``ge=1``; ``auto-update <id>
    --interval 0`` wrote the column past the model and left a row no command
    could read. The service refuses it for every caller; at the surface it is
    what it is — a value the option does not take."""
    if value is not None and value < 1:
        raise typer.BadParameter(
            "an interval is a whole number of minutes, 1 or more",
            param_hint="--interval",
        )
    return value


async def publish_impl(config_path: str, *, batch_id: int) -> None:
    """Publish a held photo batch into the due queue."""
    async def _body(s: _Services) -> None:
        # The service answers 0 for an unknown batch — the same as an empty
        # one — so the batch is checked before any success is printed (#1965).
        if await s.bundle.get_batch(batch_id) is None:
            cli_error(f"Photo batch #{batch_id} not found.")
        published = await s.tasks.publish_batch(batch_id)
        print(f"Published photo batch #{batch_id}: items={published}")
    await _run_with_services(config_path, _body)


async def batch_list_impl(config_path: str) -> None:
    """List photo batches."""
    async def _body(s: _Services) -> None:
        batches = await s.tasks.list_batches()
        for batch in batches:
            print(
                f"#{batch.id} phone={batch.phone} target={batch.target_dialog_id} "
                f"status={batch.status}"
            )
    await _run_with_services(config_path, _body)


async def items_impl(config_path: str, *, batch_id: int | None = None, limit: int = 100) -> None:
    """List photo batch items."""
    limit = positive_count(limit, "--limit")

    async def _body(s: _Services) -> None:
        if batch_id is not None:
            items = await s.bundle.list_items_for_batch(batch_id, limit=limit)
        else:
            items = await s.tasks.list_items(limit=limit)
        for item in items:
            # The stored reason of a partial send is the part a reader needs (#1943).
            error = f" error={str(item.error).splitlines()[0]}" if item.error else ""
            print(
                f"#{item.id} batch={item.batch_id or '-'} phone={item.phone} "
                f"target={item.target_dialog_id} status={item.status}{error}"
            )
    await _run_with_services(config_path, _body)


async def batch_cancel_impl(config_path: str, *, item_id: int) -> None:
    """Cancel a photo batch item."""
    async def _body(s: _Services) -> None:
        result = await s.tasks.cancel_item_result(item_id)
        if result.uncertain:
            # Past the schedule time Telegram answers a post that went out as
            # it answers a cancel that happened (#2076): neither is known.
            cli_error(f"Photo batch item #{item_id} cancel uncertain: {result.reason}")
        if not result.cancelled:
            # A request Telegram took is not a cancel that happened: the post
            # may be out already, and the reason says which (#2076).
            cli_error(f"Photo batch item #{item_id} not cancelled: {result.reason}")
        if result.reason:
            # The cancelled row keeps a reason, a photo of the item that is
            # already out among them (#2077): the reader is told here too.
            print(f"Photo batch item #{item_id}: {result.reason}", file=sys.stderr)
        print("Cancelled")
    await _run_with_services(config_path, _body)


async def auto_create_impl(
    config_path: str,
    *,
    phone: str,
    target: str,
    folder: str,
    interval: int,
    mode: str = "album",
    caption: str | None = None,
) -> None:
    """Create an auto-upload job."""
    async def _body(s: _Services) -> None:
        resolved = await _resolve_target(target, s.pool, phone=phone)
        job_id = await s.auto.create_job(
            PhotoAutoUploadJob(
                phone=phone,
                target_dialog_id=resolved.dialog_id,
                target_title=resolved.title,
                target_type=resolved.target_type,
                folder_path=folder,
                send_mode=PhotoSendMode(mode),
                caption=caption,
                interval_minutes=interval,
            )
        )
        print(f"Created auto job #{job_id}")
    await _run_with_services(config_path, _body, phone=phone)


async def auto_list_impl(config_path: str) -> None:
    """List auto-upload jobs."""
    async def _body(s: _Services) -> None:
        jobs = await s.auto.list_jobs()
        for job in jobs:
            # The stored reason of a job that could not run is the part a reader
            # needs — as it is for an item (#1943, #2048).
            error = f" error={str(job.error).splitlines()[0]}" if job.error else ""
            print(
                f"#{job.id} target={job.target_dialog_id} folder={job.folder_path} "
                f"interval={job.interval_minutes} active={job.is_active}{error}"
            )
        # A row the model does not accept is no job to print, but it is stored
        # (#2355): named by id with its reason, so the operator sees what to
        # repair (`auto-update <id> …`) or delete (`auto-delete <id>`).
        for job_id, reason in await s.auto.unreadable_jobs():
            print(f"#{job_id} unreadable: its row does not read ({reason})")
    await _run_with_services(config_path, _body)


async def auto_update_impl(
    config_path: str,
    *,
    job_id: int,
    folder: str | None = None,
    interval: int | None = None,
    mode: str | None = None,
    caption: str | None = None,
    active: bool = False,
    paused: bool = False,
) -> None:
    """Update an auto-upload job."""
    async def _body(s: _Services) -> None:
        # The job's id, not the job: a row the model does not accept is changed
        # through here — the repair — and could not be if it were read first
        # (#2355). The service judges the new values through the model before
        # anything is written; its refusal leaves as `Error: …`, exit 1.
        await _auto_job_id_or_missing(s, job_id)
        kwargs = {
            "folder_path": folder,
            "send_mode": PhotoSendMode(mode) if mode else None,
            "caption": caption,
            "interval_minutes": interval,
            "is_active": None,
        }
        if active:
            kwargs["is_active"] = True
        if paused:
            kwargs["is_active"] = False
        await s.auto.update_job(job_id, **kwargs)
        print(f"Updated auto job #{job_id}")
    await _run_with_services(config_path, _body)


async def auto_toggle_impl(config_path: str, *, job_id: int) -> None:
    """Toggle an auto-upload job's active state."""
    async def _body(s: _Services) -> None:
        job = await _auto_job_or_missing(s, job_id)
        await s.auto.update_job(job_id, is_active=not job.is_active)
        print(f"Toggled auto job #{job_id} to {not job.is_active}")
    await _run_with_services(config_path, _body)


async def auto_delete_impl(config_path: str, *, job_id: int) -> None:
    """Delete an auto-upload job."""
    async def _body(s: _Services) -> None:
        # Not read first: a row no command can read is removed by its id, and
        # this is the way out of it (#2355).
        await _auto_job_id_or_missing(s, job_id)
        await s.auto.delete_job(job_id)
        print(f"Deleted auto job #{job_id}")
    await _run_with_services(config_path, _body)


async def _preview_run(s: _Services, item_id: int | None) -> None:
    """Print what a ``run-due`` would do now, doing nothing of it (#2330): the
    due photo items it would send, and the scheduled ones past their time it
    would read the chat for — a preview of the auto jobs alone answered "0"
    next to a due item. With ``--item-id`` that item alone, as the targeted run
    would; the targeted run has no auto job to run, so none is previewed."""
    due = await s.tasks.preview_due(item_id=item_id)
    print(f"[dry-run] Would process {due.due_items} due photo item(s); nothing sent.")
    if due.scheduled_past:
        past = ", ".join(
            f"#{item.id} (since {item.schedule_at.astimezone(timezone.utc).isoformat()})"
            for item in due.scheduled_past
            if item.schedule_at is not None  # the read lists rows with a time alone
        )
        print(
            f"[dry-run] Would read the chat for {len(due.scheduled_past)} "
            f"scheduled photo item(s) past their time: {past}"
        )
    if item_id is not None:
        return
    previews = await s.auto.run_due(dry_run=True)
    assert isinstance(previews, list)  # narrow run_due's int|list return
    print(f"[dry-run] Would process {len(previews)} due auto job(s); nothing sent.")
    for preview in previews:
        title = preview.target_title or preview.target_dialog_id
        print(
            f"  job #{preview.job_id} → {title} "
            f"(dialog_id={preview.target_dialog_id}, mode={preview.send_mode.value}): "
            f"{len(preview.files)} file(s)"
        )
        for file_path in preview.files:
            print(f"    - {file_path}")


async def run_due_impl(config_path: str, *, item_id: int | None = None, dry_run: bool = False) -> None:
    """Run due photo items and auto jobs now (or preview them with --dry-run)."""
    async def _body(s: _Services) -> None:
        if dry_run:
            # Preview only: never touch scheduled photo items (the task path has no
            # dry-run); show what the run would do and exit before any send/mark.
            await _preview_run(s, item_id)
            return
        item_progress, item_state = _make_progress_printer("photo item")
        items = await s.tasks.run_due(item_id=item_id, on_progress=item_progress)
        if item_id is not None and not items and not s.tasks.last_run_settled:
            # The named item was not claimed: nothing was sent for it, whatever
            # "not due", "already done" and "no such item" looked like in a count
            # of 0 (#2370). Nothing is printed as processed. A scheduled item
            # whose post the run found in the chat and completed (#2330) was run
            # as asked: its line below says so.
            cli_error(
                s.tasks.last_run_unclaimed or f"Photo item #{item_id} was not run: it is not a due pending item."
            )
        _print_progress_summary("photo items", items, item_state)
        # A claimed item whose send failed is FAILED on its row; it is counted
        # in `items`, so the count of those is printed and fails the command (#1969).
        failed, failed_errors = s.tasks.last_run_failed, list(s.tasks.last_run_errors)
        # An item a flood left pending again waits for its window, due later
        # (#2054): counted on the same line, and the item keeps its own deadline.
        deferred = s.tasks.last_run_deferred
        # A scheduled post the run found in the chat (#2330): not a due item and
        # no send of this run — said apart, the summary line stays as it is.
        settled = s.tasks.last_run_settled
        jobs = 0
        if item_id is None:
            auto_progress, auto_state = _make_progress_printer("auto job")
            processed = await s.auto.run_due(on_progress=auto_progress)
            assert isinstance(processed, int)  # non-dry-run returns a count
            jobs = processed
            _print_progress_summary("auto jobs", jobs, auto_state)
        print(f"Processed due photo items={items} auto_jobs={jobs} failed={failed} deferred={deferred}")
        if settled:
            print(f"Scheduled posts confirmed in the chat={settled}")
        if failed:
            cli_error(
                f"{failed} of {items} due photo item(s) were not sent: "
                + "; ".join(failed_errors[:5])
            )
        elif deferred:
            print(
                f"{deferred} of {items} due photo item(s) wait for a flood window: "
                + "; ".join(failed_errors[:5]),
                file=sys.stderr,
            )
    await _run_with_services(config_path, _body)


def run(args: argparse.Namespace) -> None:
    """Thin argparse adapter over the ``*_impl`` bodies (legacy dispatch path).

    The production CLI routes ``photo-loader`` through the Typer ``app`` (#1123);
    this wrapper keeps the argparse leaf audit and command-level tests working. Args
    are read via ``getattr`` defaults so partial test Namespaces stay usable (#1117).
    """
    action = getattr(args, "photo_loader_action", None)
    if action == "dialogs":
        asyncio.run(dialogs_impl(args.config, phone=args.phone))
    elif action == "refresh":
        asyncio.run(refresh_impl(args.config, phone=args.phone))
    elif action == "send":
        asyncio.run(
            send_impl(
                args.config,
                phone=args.phone,
                target=args.target,
                files=args.files,
                mode=getattr(args, "mode", "album"),
                caption=getattr(args, "caption", None),
            )
        )
    elif action == "schedule-send":
        asyncio.run(
            schedule_send_impl(
                args.config,
                phone=args.phone,
                target=args.target,
                files=args.files,
                at=args.at,
                mode=getattr(args, "mode", "album"),
                caption=getattr(args, "caption", None),
            )
        )
    elif action == "batch-create":
        asyncio.run(
            batch_create_impl(
                args.config,
                phone=args.phone,
                target=args.target,
                manifest=args.manifest,
                caption=getattr(args, "caption", None),
            )
        )
    elif action == "publish":
        asyncio.run(publish_impl(args.config, batch_id=args.id))
    elif action == "batch-list":
        asyncio.run(batch_list_impl(args.config))
    elif action == "items":
        asyncio.run(
            items_impl(
                args.config,
                batch_id=getattr(args, "batch_id", None),
                limit=getattr(args, "limit", 100),
            )
        )
    elif action == "batch-cancel":
        asyncio.run(batch_cancel_impl(args.config, item_id=args.id))
    elif action == "auto-create":
        asyncio.run(
            auto_create_impl(
                args.config,
                phone=args.phone,
                target=args.target,
                folder=_folder_option(args.folder),
                interval=args.interval,
                mode=getattr(args, "mode", "album"),
                caption=getattr(args, "caption", None),
            )
        )
    elif action == "auto-list":
        asyncio.run(auto_list_impl(args.config))
    elif action == "auto-update":
        folder = getattr(args, "folder", None)
        asyncio.run(
            auto_update_impl(
                args.config,
                job_id=args.id,
                folder=_folder_option(folder) if folder is not None else None,
                # The interval is not checked here: the service refuses one the
                # model forbids (`Error: …`, exit 1), as `auto-create` does.
                interval=getattr(args, "interval", None),
                mode=getattr(args, "mode", None),
                caption=getattr(args, "caption", None),
                active=getattr(args, "active", False),
                paused=getattr(args, "paused", False),
            )
        )
    elif action == "auto-toggle":
        asyncio.run(auto_toggle_impl(args.config, job_id=args.id))
    elif action == "auto-delete":
        asyncio.run(auto_delete_impl(args.config, job_id=args.id))
    elif action == "run-due":
        asyncio.run(
            run_due_impl(
                args.config,
                item_id=getattr(args, "item_id", None),
                dry_run=getattr(args, "dry_run", False),
            )
        )


# --------------------------------------------------------------------------- #
# photo-loader → dialogs / refresh / send / schedule-send / batch-create /
#                publish / batch-list / items / batch-cancel / auto-create / auto-list /
#                auto-update / auto-toggle / auto-delete / run-due
# --------------------------------------------------------------------------- #

photo_loader_app = typer.Typer(no_args_is_help=True, help="Photo upload automation")


@photo_loader_app.command("dialogs")
def photo_loader_dialogs(
    ctx: typer.Context,
    phone: str = typer.Option(..., "--phone", help="Account phone"),
) -> None:
    """List dialogs for an account."""
    apply_startup(ctx)
    run_async(dialogs_impl(ctx.obj.config, phone=phone))


@photo_loader_app.command("refresh")
def photo_loader_refresh(
    ctx: typer.Context,
    phone: str = typer.Option(..., "--phone", help="Account phone"),
) -> None:
    """Refresh dialog cache for photo loader."""
    apply_startup(ctx)
    run_async(refresh_impl(ctx.obj.config, phone=phone))


@photo_loader_app.command("send")
def photo_loader_send(
    ctx: typer.Context,
    phone: str = typer.Option(..., "--phone", help="Account phone"),
    target: str = typer.Option(..., "--target", help="Dialog id"),
    # ``--files`` is a repeatable option: ``--files a --files b --files c``.
    # Click options cannot be variadic (``nargs=-1`` is arguments-only), so the
    # argparse ``--files a b c`` (nargs='+') form maps to the repeated flag here.
    # Keeping the ``--files`` flag name (rather than a positional variadic) holds
    # the CLI surface / manifest tuple stable (#1162 drift §2, resolved by keeping
    # the repeated form as the single direct surface once argparse was removed).
    files: list[str] = typer.Option(..., "--files", help="Photo file paths (repeat per file)"),
    mode: PhotoMode = typer.Option(PhotoMode.album, "--mode"),
    caption: str | None = typer.Option(None, "--caption", help="Caption"),
) -> None:
    """Send photos now."""
    files = [caller_path(f) for f in files]  # caller-relative, pre-chdir (#1959)
    apply_startup(ctx)
    run_async(
        send_impl(
            ctx.obj.config, phone=phone, target=target, files=files, mode=mode.value, caption=caption
        )
    )


@photo_loader_app.command("schedule-send")
def photo_loader_schedule_send(
    ctx: typer.Context,
    phone: str = typer.Option(..., "--phone", help="Account phone"),
    target: str = typer.Option(..., "--target", help="Dialog id"),
    files: list[str] = typer.Option(..., "--files", help="Photo file paths (repeat per file)"),
    at: str = typer.Option(..., "--at", help="ISO datetime"),
    mode: PhotoMode = typer.Option(PhotoMode.album, "--mode"),
    caption: str | None = typer.Option(None, "--caption", help="Caption"),
) -> None:
    """Schedule photo send via Telegram."""
    files = [caller_path(f) for f in files]  # caller-relative, pre-chdir (#1959)
    apply_startup(ctx)
    run_async(
        schedule_send_impl(
            ctx.obj.config,
            phone=phone,
            target=target,
            files=files,
            at=at,
            mode=mode.value,
            caption=caption,
        )
    )


@photo_loader_app.command("batch-create")
def photo_loader_batch_create(
    ctx: typer.Context,
    phone: str = typer.Option(..., "--phone", help="Account phone"),
    target: str = typer.Option(..., "--target", help="Dialog id"),
    manifest: str = typer.Option(..., "--manifest", help="JSON/YAML manifest path"),
    caption: str | None = typer.Option(None, "--caption", help="Default caption"),
) -> None:
    """Create delayed batch from manifest."""
    manifest = caller_path(manifest)  # caller-relative, pre-chdir (#1959)
    apply_startup(ctx)
    run_async(
        batch_create_impl(
            ctx.obj.config, phone=phone, target=target, manifest=manifest, caption=caption
        )
    )


@photo_loader_app.command("batch-list")
def photo_loader_batch_list(ctx: typer.Context) -> None:
    """List photo batches."""
    apply_startup(ctx)
    run_async(batch_list_impl(ctx.obj.config))


@photo_loader_app.command("publish")
def photo_loader_publish(
    ctx: typer.Context,
    batch_id: int = typer.Argument(..., metavar="batch_id", help="Photo batch id"),
) -> None:
    """Publish a held photo batch into the due queue."""
    apply_startup(ctx)
    run_async(publish_impl(ctx.obj.config, batch_id=batch_id))


@photo_loader_app.command("items")
def photo_loader_items(
    ctx: typer.Context,
    batch_id: int | None = typer.Option(None, "--batch-id", help="Filter by batch id"),
    limit: int = typer.Option(100, "--limit", min=1, max=MAX_CLI_LIMIT, help="Max items to show"),
) -> None:
    """List photo batch items."""
    apply_startup(ctx)
    run_async(items_impl(ctx.obj.config, batch_id=batch_id, limit=limit))


@photo_loader_app.command("batch-cancel")
def photo_loader_batch_cancel(
    ctx: typer.Context,
    item_id: int = typer.Argument(..., metavar="id", help="Photo item id"),
) -> None:
    """Cancel a photo batch item.

    Prints Cancelled only when Telegram confirms every scheduled message is
    gone; exit 1 with the reason otherwise — near or past the schedule time a
    bare answer confirms nothing (`cancel uncertain`).
    """
    apply_startup(ctx)
    run_async(batch_cancel_impl(ctx.obj.config, item_id=item_id))


@photo_loader_app.command("auto-create")
def photo_loader_auto_create(
    ctx: typer.Context,
    phone: str = typer.Option(..., "--phone", help="Account phone"),
    target: str = typer.Option(..., "--target", help="Dialog id"),
    folder: str = typer.Option(..., "--folder", help="Folder path"),
    interval: int = typer.Option(..., "--interval", max=MAX_INTERVAL_MINUTES, help="Interval in minutes"),
    mode: PhotoMode = typer.Option(PhotoMode.album, "--mode"),
    caption: str | None = typer.Option(None, "--caption", help="Caption"),
) -> None:
    """Create auto-upload job."""
    folder = caller_path(_folder_option(folder))  # caller-relative, pre-chdir (#1959)
    apply_startup(ctx)
    run_async(
        auto_create_impl(
            ctx.obj.config,
            phone=phone,
            target=target,
            folder=folder,
            interval=interval,
            mode=mode.value,
            caption=caption,
        )
    )


@photo_loader_app.command("auto-list")
def photo_loader_auto_list(ctx: typer.Context) -> None:
    """List auto-upload jobs."""
    apply_startup(ctx)
    run_async(auto_list_impl(ctx.obj.config))


@photo_loader_app.command("auto-update")
def photo_loader_auto_update(
    ctx: typer.Context,
    job_id: int = typer.Argument(..., metavar="id", help="Job id"),
    folder: str | None = typer.Option(None, "--folder", help="Folder path"),
    interval: int | None = typer.Option(None, "--interval", max=MAX_INTERVAL_MINUTES, help="Interval in minutes"),
    mode: PhotoMode | None = typer.Option(None, "--mode"),
    caption: str | None = typer.Option(None, "--caption", help="Caption"),
    active: bool = typer.Option(False, "--active", help="Enable job"),
    paused: bool = typer.Option(False, "--paused", help="Pause job"),
) -> None:
    """Update auto-upload job."""
    if folder is not None:
        folder = caller_path(_folder_option(folder))  # caller-relative, pre-chdir (#1959)
    interval = _interval_option(interval)  # a value the model forbids, refused here (#2355)
    apply_startup(ctx)
    run_async(
        auto_update_impl(
            ctx.obj.config,
            job_id=job_id,
            folder=folder,
            interval=interval,
            mode=mode.value if mode else None,
            caption=caption,
            active=active,
            paused=paused,
        )
    )


@photo_loader_app.command("auto-toggle")
def photo_loader_auto_toggle(
    ctx: typer.Context,
    job_id: int = typer.Argument(..., metavar="id", help="Job id"),
) -> None:
    """Toggle auto-upload job."""
    apply_startup(ctx)
    run_async(auto_toggle_impl(ctx.obj.config, job_id=job_id))


@photo_loader_app.command("auto-delete")
def photo_loader_auto_delete(
    ctx: typer.Context,
    job_id: int = typer.Argument(..., metavar="id", help="Job id"),
) -> None:
    """Delete auto-upload job."""
    apply_startup(ctx)
    run_async(auto_delete_impl(ctx.obj.config, job_id=job_id))


@photo_loader_app.command("run-due")
def photo_loader_run_due(
    ctx: typer.Context,
    item_id: int | None = typer.Option(
        None,
        "--item-id",
        help="Run only this photo item — due to send, or scheduled past its time: the chat is read for it",
    ),
    dry_run: bool = typer.Option(
        False,
        "--dry-run",
        help=(
            "Preview without sending, reading or marking: the due photo items, the scheduled "
            "items past their time the run would read the chat for, and the auto-job files "
            "(with --item-id, that item alone)"
        ),
    ),
) -> None:
    """Run due photo items and auto jobs now.

    A scheduled item past its time is no due work: the run reads the chat for
    its post and completes the item when the chat holds it.
    """
    apply_startup(ctx)
    run_async(run_due_impl(ctx.obj.config, item_id=item_id, dry_run=dry_run))
