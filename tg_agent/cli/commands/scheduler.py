"""Shared async bodies for the ``scheduler`` CLI group (epic #959, Wave 3 — #1123).

Migrated off the argparse dispatcher onto the Typer ``app`` (see
``tg_agent/cli/typer_commands.py``). Each leaf sub-command is a plain ``async def
*_impl`` here — no local ``asyncio.run`` and no ``argparse.Namespace``. A thin
``run(args)`` adapter is kept for the argparse leaf audit and existing tests.

No action opens a Telegram pool: each is a pure DB operation or a
telegram-command hand-off to the running worker (#1568, #1569).
"""

from __future__ import annotations

import argparse
import asyncio
import json
import math
from datetime import datetime, timezone
from enum import Enum

import typer

from tg_agent.cli import runtime
from tg_agent.cli.commands.common import (
    apply_startup,
    cli_error,
    enqueue_scheduler_reconcile,
    run_async,
)
from tg_agent.database import Database
from tg_agent.models import CollectionTaskType, SeedingMessageStatus
from tg_agent.services.runtime_diagnostics import evaluate_worker_heartbeat
from tg_agent.services.telegram_command_service import TelegramCommandService
from tg_agent.utils.datetime import parse_datetime


async def _enqueue_reconcile(db: Database, command: str) -> None:
    """Tell the live worker to re-read scheduler settings (worker has no re-sync).

    The CLI writes settings that the running APScheduler only reads at job
    registration — without this command the live scheduler keeps the old state
    until a worker restart. Mirrors the web routes, which enqueue
    ``scheduler.reconcile`` after every mutation (audit #835/5 added the same
    for queue-pause/resume).
    """
    await enqueue_scheduler_reconcile(db, f"cli:scheduler.{command}")


async def start_impl(config_path: str) -> None:
    """Enable scheduler autostart; the running worker applies it via reconcile.

    The old behaviour ran a foreground SchedulerManager on its own pool — a
    second collector racing the daemon for the same flood-wait budget (#1569).
    Writing the setting + enqueueing ``scheduler.reconcile`` is the same live
    path the web routes use.
    """
    _, db = await runtime.init_db(config_path)
    try:
        await db.set_setting("scheduler_autostart", "1")
        await _enqueue_reconcile(db, "start")
        print(
            "Scheduler autostart enabled. The running worker starts its scheduler "
            "on reconcile; the next daemon start picks it up via autostart."
        )
    finally:
        await db.close()


async def trigger_impl(config_path: str) -> None:
    """Hand a one-shot collection run to the live worker (no local pool, #1568).

    The worker's ``scheduler.trigger_collection`` handler runs
    ``SchedulerManager.trigger_background()`` — the same enqueue-all path as the
    periodic job, with its own throttle/backoff handling. The CLI previously
    wrote the PENDING rows itself and stayed silent when the live worker's
    ingest was throttled or the in-memory queue was full.
    """
    _, db = await runtime.init_db(config_path)
    try:
        command_id = await TelegramCommandService(db).enqueue(
            "scheduler.trigger_collection",
            payload={},
            requested_by="cli:scheduler.trigger",
        )
        print(
            f"Command #{command_id} enqueued: scheduler.trigger_collection. "
            "A running worker starts the collection; check 'scheduler queue-status'."
        )
    finally:
        await db.close()


async def _print_live_worker_status(db: Database, config_interval: int) -> None:
    """Append the live worker section read from ``runtime_snapshots`` (#1570).

    The config block describes what will happen on the next worker start; this
    is what the running worker actually does right now — the same snapshots the
    web side renders (worker_heartbeat / scheduler_status / scheduler_jobs /
    collection_queue_status). Heartbeat freshness is classified by the shared
    ``evaluate_worker_heartbeat`` so CLI cannot drift from the web banner.
    """
    heartbeat = await db.repos.runtime_snapshots.get_snapshot("worker_heartbeat")
    health = evaluate_worker_heartbeat(heartbeat)
    if not health.alive:
        detail = "stale heartbeat" if health.stale else (health.status or "no heartbeat")
        age = f", last {health.age_sec:.0f}s ago" if health.age_sec is not None else ""
        print(f"Worker: down ({detail}{age}) — live state unavailable, showing config only")
        return
    age = f"{health.age_sec:.0f}s ago" if health.age_sec is not None else "just now"
    print(f"Worker: alive (heartbeat {age})")

    sched = await db.repos.runtime_snapshots.get_snapshot("scheduler_status")
    payload = sched.payload if sched is not None else {}
    print("Live scheduler:")
    print(f"  Running: {'yes' if payload.get('is_running') else 'no'}")
    print(f"  Interval: {payload.get('interval_minutes', config_interval)} min")
    queue = await db.repos.runtime_snapshots.get_snapshot("collection_queue_status")
    qpayload = queue.payload if queue is not None else {}
    if qpayload:
        print(
            f"  Queue: paused={'yes' if qpayload.get('paused') else 'no'}"
            f", running={qpayload.get('running_count', 0)}"
            f"/{qpayload.get('target_worker_count', 0)}"
        )
    jobs_snap = await db.repos.runtime_snapshots.get_snapshot("scheduler_jobs")
    jobs = jobs_snap.payload.get("jobs", []) if jobs_snap is not None else []
    if isinstance(jobs, list) and jobs:
        print("  Jobs:")
        for job in jobs:
            if not isinstance(job, dict):
                continue
            print(f"    - {job.get('job_id')}: next run {job.get('next_run') or 'n/a'}")


async def status_impl(config_path: str) -> None:
    """Show scheduler configuration, disabled jobs, and live worker state."""
    config, db = await runtime.init_db(config_path)
    try:
        interval = config.scheduler.collect_interval_minutes
        autostart = await db.get_setting("scheduler_autostart") or "0"
        queue_paused = await db.get_setting("collection_queue_paused") or "0"
        print("Scheduler config:")
        print(f"  Interval: {interval} min")
        print(f"  Autostart: {'yes' if autostart == '1' else 'no'}")
        # The pause gates the collection queue alone (#2349): the generic
        # dispatcher's tasks keep running under it.
        print(f"  channel_collect queue paused: {'yes' if queue_paused == '1' else 'no'}")
        settings = await db.repos.settings.list_all()
        disabled_jobs = [
            (k.removeprefix("scheduler_job_disabled:"), v)
            for k, v in settings if k.startswith("scheduler_job_disabled:")
        ]
        if disabled_jobs:
            print("  Disabled jobs:")
            for job_id, val in disabled_jobs:
                if val == "1":
                    print(f"    - {job_id}")
        await _print_live_worker_status(db, interval)
    finally:
        await db.close()


async def stop_impl(config_path: str) -> None:
    """Disable scheduler autostart."""
    _, db = await runtime.init_db(config_path)
    try:
        await db.set_setting("scheduler_autostart", "0")
        await _enqueue_reconcile(db, "stop")
        print("Scheduler autostart disabled. The running worker stops its scheduler on reconcile.")
    finally:
        await db.close()


# The scheduler's fixed job ids (tg_agent/scheduler/service.py); the per-record
# families are sq_<search query id> and content_generate_<pipeline id>.
_FIXED_JOB_IDS = frozenset(
    {"collect_all", "photo_due", "photo_auto", "ping_due", "warm_all_dialogs"}
)


async def _known_job_id(db, job_id: str) -> bool:
    """Is ``job_id`` a job the scheduler can have at all?"""
    if job_id in _FIXED_JOB_IDS:
        return True
    for prefix, repo in (("sq_", "search_queries"), ("content_generate_", "content_pipelines")):
        if job_id.startswith(prefix):
            record_id = job_id.removeprefix(prefix)
            if not record_id.isdigit():
                return False
            return await getattr(db.repos, repo).get_by_id(int(record_id)) is not None
    return False


async def job_toggle_impl(config_path: str, *, job_id: str) -> None:
    """Toggle a scheduler job enabled/disabled."""
    _, db = await runtime.init_db(config_path)
    try:
        # pipeline_run_ is no longer a periodic job (#835/2) — canonicalize to the live
        # content_generate_ id so toggling it disables the real job, not a dead key.
        if job_id.startswith("pipeline_run_"):
            job_id = "content_generate_" + job_id.removeprefix("pipeline_run_")
        # Any id used to be accepted: a junk setting was written and success
        # printed for a job that does not exist (#1965).
        if not await _known_job_id(db, job_id):
            cli_error(f"Unknown job_id '{job_id}'.")
        key = f"scheduler_job_disabled:{job_id}"
        current = await db.repos.settings.get_setting(key)
        new_disabled = current != "1"
        # Journaled as the operator's decision so startup canonicalization never
        # mistakes it for legacy state and re-enables the job (#1315).
        await db.repos.settings.record_setting_decision(
            key, "1" if new_disabled else "0", origin="human", actor="cli"
        )
        await _enqueue_reconcile(db, "job-toggle")
        status = "disabled" if new_disabled else "enabled"
        print(f"Job '{job_id}' {status}.")
    finally:
        await db.close()


async def set_interval_impl(config_path: str, *, job_id: str, minutes: int) -> None:
    """Set a scheduler job interval (clamped to 1–1440 minutes)."""
    _, db = await runtime.init_db(config_path)
    try:
        minutes = max(1, min(minutes, 1440))
        # Mirror the web set_job_interval handler — sq_/pipeline intervals live on
        # their own records, not in a settings key nobody reads (the old
        # scheduler_job_{id}_interval write was a silent no-op, audit #835/9).
        if job_id == "collect_all":
            await db.repos.settings.set_setting("collect_interval_minutes", str(minutes))
        elif job_id == "warm_all_dialogs":
            await db.repos.settings.set_setting("warm_dialogs_interval_minutes", str(minutes))
        elif job_id.startswith("sq_"):
            sq_id = int(job_id.removeprefix("sq_"))
            sq = await db.repos.search_queries.get_by_id(sq_id)
            if not sq:
                cli_error(f"Search query {sq_id} not found.")
            await db.repos.search_queries.update(
                sq_id, sq.model_copy(update={"interval_minutes": minutes})
            )
        elif job_id.startswith(("pipeline_run_", "content_generate_")):
            pid = int(job_id.removeprefix("pipeline_run_").removeprefix("content_generate_"))
            pipeline = await db.repos.content_pipelines.get_by_id(pid)
            if not pipeline:
                cli_error(f"Pipeline {pid} not found.")
            await db.repos.content_pipelines.update_generate_interval(pid, minutes)
        else:
            cli_error(f"Unknown job_id '{job_id}'.")
        await _enqueue_reconcile(db, "set-interval")
        print(f"Interval for '{job_id}' set to {minutes} min.")
    finally:
        await db.close()


async def task_cancel_impl(config_path: str, *, task_id: int) -> None:
    """Cancel a collection task and interrupt a live run of it (#1568).

    The DB flip covers the PENDING case; the ``collection.cancel_task`` command
    makes the worker set the in-flight cancel event, so a RUNNING task stops at
    the collector's next check instead of finishing the whole channel.

    A SEED_DUE task takes its schedule with it (#2357): the chain task is one
    global row, and a thread whose task was cancelled stayed ``scheduled`` with
    nothing to run it — the rails refuse a re-schedule of anything but
    ``approved``. When no active SEED_DUE is left, the ``scheduled`` replicas of
    the threads that have not sent yet return to ``approved`` in the same
    transaction: the state ``seeding schedule`` accepts again. What an
    ``active`` thread still has ``scheduled`` stays so — the next worker start
    re-arms it — and the command says that too.

    Nothing is released while a replica is ``sending``: the run of the task
    just cancelled as RUNNING is in flight, and its own tail re-arms the rest
    — the release would turn the rest ``approved`` under a thread that send
    is about to make ``active``, where no verb lifts it.
    """
    _, db = await runtime.init_db(config_path)
    try:
        task = await db.repos.tasks.get_collection_task(task_id)
        if task is None:
            cli_error(f"Task {task_id} not found or already completed.")
        released = kept = in_flight = 0
        async with db.transaction() as conn:
            # Bound to the row the read above answered (#2476): a drain that
            # lands between the read and the flip hands the id to another task,
            # and the flip must not cancel that one.
            ok = await db.repos.tasks.cancel_collection_task(
                task_id, conn=conn, expect_generation=task.generation
            )
            if ok and task.task_type is CollectionTaskType.SEED_DUE:
                repo = db.repos.seeding
                released = await repo.release_scheduled_without_task(conn=conn)
                kept = await repo.count_by_status(SeedingMessageStatus.SCHEDULED, conn=conn)
                in_flight = await repo.count_by_status(SeedingMessageStatus.SENDING, conn=conn)
        if not ok:
            cli_error(f"Task {task_id} not found or already completed.")
        command_id = await TelegramCommandService(db).enqueue(
            "collection.cancel_task",
            payload={"task_id": task_id},
            requested_by="cli:scheduler.task-cancel",
        )
        print(
            f"Task {task_id} cancelled (command #{command_id} interrupts a live run)."
        )
        if released:
            print(
                f"{released} seeding replicas returned to approved — "
                "seeding schedule <thread> arms them again."
            )
        if in_flight and kept:
            print(
                f"a seeding send is in flight: {kept} scheduled replica(s) stay scheduled — "
                "the chain re-arms them (the next run, or the next worker start); "
                "seeding cancel <thread> stops a thread."
            )
        elif kept:
            print(
                f"{kept} scheduled replica(s) of active threads stay — the next worker start "
                "re-arms them (seeding cancel <thread> stops a thread)."
            )
    finally:
        await db.close()


async def clear_pending_impl(config_path: str) -> None:
    """Clear the pending channel_collect tasks and have the worker forget them (#1568, #2349).

    The command is about the collection queue alone: the other task types of
    ``collection_tasks`` (stats_all, seed_due, photo_due, pipeline runs, …) are
    not touched, and ``scheduler queue-status`` lists them. The DB delete
    covers the PENDING rows at once. The ``collection.clear_pending`` command
    carries their ids, and the worker drops exactly those from its in-memory
    queue, flood-wait requeue timers and known-task ids — previously those
    survived until a worker restart, and the command wiped every row that was
    pending when the worker got to it, a task enqueued after this command
    included.
    """
    _, db = await runtime.init_db(config_path)
    try:
        # One atomic DELETE … RETURNING: the ids the payload names are the rows
        # this call deleted — a pending row a worker enqueued mid-call cannot
        # slip out of the list and later run against a reused rowid (#2349).
        task_ids = await db.repos.tasks.delete_pending_channel_tasks()
        command_id = await TelegramCommandService(db).enqueue(
            "collection.clear_pending",
            payload={"task_ids": task_ids},
            requested_by="cli:scheduler.clear-pending",
        )
        print(
            f"Cleared {len(task_ids)} pending channel_collect tasks "
            f"(command #{command_id} drains the live worker queue); "
            "other task types are untouched — scheduler queue-status lists them."
        )
    finally:
        await db.close()


async def queue_pause_impl(config_path: str) -> None:
    """Pause the collection queue alone (queued tasks stay pending)."""
    _, db = await runtime.init_db(config_path)
    try:
        await db.set_setting("collection_queue_paused", "1")
        # Setting alone is read only at worker startup; signal a running worker too
        # so the pause actually takes effect now (audit #835/5).
        from tg_agent.services.telegram_command_service import TelegramCommandService

        await TelegramCommandService(db).enqueue(
            "collection.pause", payload={}, requested_by="cli:scheduler.queue-pause"
        )
        print(
            "Collection queue paused (channel_collect only). The running worker stops "
            "pulling new channel_collect tasks; queued tasks remain pending. "
            "Other task types (seed_due, photo_due, ping_due, …) keep running."
        )
    finally:
        await db.close()


def _other_pending_line(other_active: dict[str, tuple[int, int]]) -> str | None:
    """The active tasks of every type but the collection queue's (#2349), or ``None``.

    ``clear-pending`` is about ``channel_collect`` alone; a stats or seeding
    task that waits in the same table is named here instead of hiding behind
    the queue's «empty».
    """
    if not other_active:
        return None
    listed = ", ".join(
        f"{task_type}={pending} pending" + (f"/{running} running" if running else "")
        for task_type, (pending, running) in other_active.items()
    )
    return f"Other pending tasks (not cleared by clear-pending): {listed}"


async def queue_resume_impl(config_path: str) -> None:
    """Resume the collection queue."""
    _, db = await runtime.init_db(config_path)
    try:
        await db.set_setting("collection_queue_paused", "0")
        from tg_agent.services.telegram_command_service import TelegramCommandService

        await TelegramCommandService(db).enqueue(
            "collection.resume", payload={}, requested_by="cli:scheduler.queue-resume"
        )
        print("Collection queue resumed.")
    finally:
        await db.close()


async def queue_status_impl(config_path: str, *, output_format: str = "text") -> None:
    """Show live collection-queue progress with an ETA from measured throughput.

    Число — только из данных: rate = завершения за последнее окно (по умолчанию
    5 мин); без завершений ETA не выдумываем («warming up or stalled»).

    Отчёт — об очереди ``channel_collect``. Активные задачи остальных видов
    (stats_all, seed_due, photo_due…) он перечисляет отдельной строкой (#2349):
    их ``clear-pending`` не трогает, и «empty» здесь — не «в таблице пусто».
    """
    _, db = await runtime.init_db(config_path)
    try:
        task_type = CollectionTaskType.CHANNEL_COLLECT.value
        window_min = 5
        snap = await db.repos.tasks.queue_snapshot(task_type, window_min=window_min)
        paused = (await db.get_setting("collection_queue_paused") or "0") == "1"
        other_active = await db.repos.tasks.count_active_by_type()
        other_active.pop(task_type, None)
        finished_window = snap.completed_window + snap.failed_window
        # Rate по фактической длительности наблюдения: делить на всё окно,
        # когда сбор идёт первую минуту, занижает скорость в разы (ETA ~×5).
        observed_min = window_min
        first_dt = parse_datetime(snap.first_completion_at) if snap.first_completion_at else None
        if first_dt is not None:
            observed_min = min(
                window_min,
                max((datetime.now(timezone.utc) - first_dt).total_seconds() / 60, 0.5),
            )
        rate = finished_window / observed_min if finished_window else 0.0
        eta_min = math.ceil(snap.remaining / rate) if rate > 0 and snap.remaining else None

        if output_format == "json":
            print(
                json.dumps(
                    {
                        "task_type": task_type,
                        "window_min": window_min,
                        "observed_min": round(observed_min, 2),
                        "pending": snap.pending,
                        "running": snap.running,
                        "remaining": snap.remaining,
                        "completed_window": snap.completed_window,
                        "failed_window": snap.failed_window,
                        "rate_per_min": round(rate, 2),
                        "eta_min": eta_min,
                        "paused": paused,
                        "other_pending": {
                            other_type: {"pending": pending, "running": running}
                            for other_type, (pending, running) in other_active.items()
                        },
                    },
                    ensure_ascii=False,
                )
            )
            return

        other_line = _other_pending_line(other_active)
        paused_mark = " [PAUSED]" if paused else ""
        if snap.remaining == 0:
            print(f"Collection queue ({task_type}): empty.{paused_mark}")
            if other_line:
                print(other_line)
            return
        print(
            f"Collection queue ({task_type}): {snap.remaining} remaining "
            f"({snap.pending} pending, {snap.running} running){paused_mark}"
        )
        window_label = (
            f"{observed_min:.1f} min" if observed_min < window_min else f"{window_min} min"
        )
        print(
            f"Last {window_label}: {snap.completed_window} completed, "
            f"{snap.failed_window} failed — rate ~{rate:.1f}/min"
        )
        if eta_min is None:
            print(
                "ETA: unknown — no completions in the last "
                f"{window_min} min (warming up or stalled; re-check in 2-3 min)"
            )
        else:
            print(f"ETA: ~{eta_min} min")
        if other_line:
            print(other_line)
    finally:
        await db.close()


def run(args: argparse.Namespace) -> None:
    """Thin argparse adapter over the ``*_impl`` bodies (legacy dispatch path).

    The production CLI routes ``scheduler`` through the Typer ``app`` (#1123); this
    wrapper keeps the argparse leaf audit and command-level tests working. Args are
    read via ``getattr`` defaults so partial test Namespaces stay usable (#1117).
    """
    action = getattr(args, "scheduler_action", None)
    if action == "start":
        asyncio.run(start_impl(args.config))
    elif action == "trigger":
        asyncio.run(trigger_impl(args.config))
    elif action == "status":
        asyncio.run(status_impl(args.config))
    elif action == "stop":
        asyncio.run(stop_impl(args.config))
    elif action == "job-toggle":
        asyncio.run(job_toggle_impl(args.config, job_id=args.job_id))
    elif action == "set-interval":
        asyncio.run(set_interval_impl(args.config, job_id=args.job_id, minutes=args.minutes))
    elif action == "task-cancel":
        asyncio.run(task_cancel_impl(args.config, task_id=args.task_id))
    elif action == "clear-pending":
        asyncio.run(clear_pending_impl(args.config))
    elif action == "queue-pause":
        asyncio.run(queue_pause_impl(args.config))
    elif action == "queue-resume":
        asyncio.run(queue_resume_impl(args.config))
    elif action == "queue-status":
        asyncio.run(
            queue_status_impl(args.config, output_format=getattr(args, "scheduler_format", "text"))
        )


# --------------------------------------------------------------------------- #
# scheduler → start / trigger / status / stop / job-toggle / set-interval
#             / task-cancel / clear-pending / queue-pause / queue-resume
#             / queue-status
# --------------------------------------------------------------------------- #

scheduler_app = typer.Typer(no_args_is_help=True, help="Scheduler control")


@scheduler_app.command("start")
def scheduler_start(ctx: typer.Context) -> None:
    """Enable scheduler autostart (the worker applies it via reconcile)."""
    apply_startup(ctx)
    run_async(start_impl(ctx.obj.config))


@scheduler_app.command("trigger")
def scheduler_trigger(ctx: typer.Context) -> None:
    """Trigger one-shot collection."""
    apply_startup(ctx)
    run_async(trigger_impl(ctx.obj.config))


@scheduler_app.command("status")
def scheduler_status(ctx: typer.Context) -> None:
    """Show scheduler configuration and status."""
    apply_startup(ctx)
    run_async(status_impl(ctx.obj.config))


@scheduler_app.command("stop")
def scheduler_stop(ctx: typer.Context) -> None:
    """Disable scheduler autostart."""
    apply_startup(ctx)
    run_async(stop_impl(ctx.obj.config))


@scheduler_app.command("job-toggle")
def scheduler_job_toggle(
    ctx: typer.Context,
    job_id: str = typer.Argument(..., help="Job identifier (e.g. collect_all, sq_1)"),
) -> None:
    """Toggle scheduler job enabled/disabled."""
    apply_startup(ctx)
    run_async(job_toggle_impl(ctx.obj.config, job_id=job_id))


@scheduler_app.command("set-interval")
def scheduler_set_interval(
    ctx: typer.Context,
    job_id: str = typer.Argument(..., help="Job identifier"),
    minutes: int = typer.Argument(..., help="Interval in minutes (1-1440)"),
) -> None:
    """Set scheduler job interval."""
    apply_startup(ctx)
    run_async(set_interval_impl(ctx.obj.config, job_id=job_id, minutes=minutes))


@scheduler_app.command("task-cancel")
def scheduler_task_cancel(
    ctx: typer.Context,
    task_id: int = typer.Argument(..., help="Task ID to cancel"),
) -> None:
    """Cancel a collection task."""
    apply_startup(ctx)
    run_async(task_cancel_impl(ctx.obj.config, task_id=task_id))


@scheduler_app.command("clear-pending")
def scheduler_clear_pending(ctx: typer.Context) -> None:
    """Clear pending channel_collect tasks (the collection queue alone)."""
    apply_startup(ctx)
    run_async(clear_pending_impl(ctx.obj.config))


@scheduler_app.command("queue-pause")
def scheduler_queue_pause(ctx: typer.Context) -> None:
    """Pause the channel_collect queue (queued tasks stay pending; other task types keep running)."""
    apply_startup(ctx)
    run_async(queue_pause_impl(ctx.obj.config))


@scheduler_app.command("queue-resume")
def scheduler_queue_resume(ctx: typer.Context) -> None:
    """Resume the collection queue."""
    apply_startup(ctx)
    run_async(queue_resume_impl(ctx.obj.config))


class QueueStatusFormat(str, Enum):
    """``scheduler queue-status --format`` choices — text or json (#2348).

    A ``str`` subclass, so the command body hands a plain string on. Without
    the declared set any value printed the text report with exit 0.
    """

    text = "text"
    json = "json"


@scheduler_app.command("queue-status")
def scheduler_queue_status(
    ctx: typer.Context,
    format: QueueStatusFormat = typer.Option(
        QueueStatusFormat.text, "--format", help="Output format: text or json"
    ),
) -> None:
    """Show collection queue progress, an ETA, and the other types' pending tasks."""
    apply_startup(ctx)
    run_async(queue_status_impl(ctx.obj.config, output_format=format.value))
