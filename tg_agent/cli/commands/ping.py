"""``ping`` CLI group — мониторинг затихших DM-контактов (issue #1415, MVP).

Typer-группа (эпик #959): тонкие ``@command``-обёртки над ``*_impl``.
CRUD мониторов — DB-only; ``run-due`` читает живую историю и шлёт пинги через
`TelegramActionService` (тот же путь, что `dialogs read/send`) — реальная
отправка, ручной триггер для проверки. Расписание — scheduler-job `ping_due`,
раз в час ставящая PING_DUE задачу воркеру.
"""

from __future__ import annotations

import asyncio
import sqlite3
from datetime import datetime, timezone
from typing import NoReturn

import typer

from tg_agent.cli import runtime, worker_handoff
from tg_agent.cli.commands.common import (
    MAX_ANALYTICS_DAYS,
    apply_startup,
    cli_error,
    require_account_phone,
    require_connected_phone,
    run_async,
)
from tg_agent.models import CollectionTaskType, PingMonitor
from tg_agent.services.task_enqueuer import TaskEnqueuer
from tg_agent.telegram.utils import chat_id_and_type
from tg_agent.utils.datetime import normalize_utc
from tg_agent.utils.errors import error_text

#: What the dialog cache and the resolver call a personal dialog: a user, a bot,
#: the account's own Saved Messages. Everything else is a channel or a group.
_PERSONAL_DIALOG_TYPES = ("dm", "bot", "saved")


def _refuse_non_personal_dialog(option: str, value: object, channel_type: str | None) -> NoReturn:
    """A channel or a group is no dialog to ping: the nudge path asks for a user (#2364).

    ``run-due`` resolves the stored id with ``is_user=True`` — it can never reach
    a channel, and a bare channel id read as a user id asks for a user who may
    exist. A usage error names the type.
    """
    raise typer.BadParameter(
        f"{value} is a {channel_type or 'channel or group'}, not a personal dialog: "
        "a ping monitor needs a user (DM) id.",
        param_hint=option,
    )


async def _require_dialog_of_account(db, phone: str, dialog_id: int) -> None:
    """``--dialog-id`` names a personal dialog the account has (#2364).

    By its form first: a marked ``-100…`` id is a channel or a supergroup, and a
    basic group's id is negative. Then by the account's dialog cache, where a
    bare channel id is told from a user id by nothing else — an id the cache
    does not hold is no dialog of this account, and the line names the refresh.
    """
    _, kind = chat_id_and_type(dialog_id)
    if kind != "dm":
        _refuse_non_personal_dialog("--dialog-id", dialog_id, kind)
    dialog = await db.repos.dialog_cache.get_dialog(phone, dialog_id)
    if dialog is None:
        cli_error(
            f"Dialog {dialog_id} is not a dialog of account {phone}: it is not in the account's "
            f"dialog cache. Refresh it with `dialogs refresh --phone {phone}` and retry."
        )
    if dialog["channel_type"] not in _PERSONAL_DIALOG_TYPES:
        _refuse_non_personal_dialog("--dialog-id", dialog_id, dialog["channel_type"])


async def create_impl(
    config_path: str,
    *,
    phone: str,
    dialog_id: int | None,
    username: str | None,
    text: str,
    days: int,
    title: str | None,
) -> None:
    """Поставить 1:1 диалог под мониторинг (по id или @username)."""
    config, db = await runtime.init_db(config_path)
    pool = None
    try:
        if dialog_id is None and not username:
            cli_error("Error: --dialog-id or --username is required")
        # #2364: both references are checked where they are given, before the row —
        # a monitor for a number that is no account, or for a dialog the account
        # does not have, is one `run-due` could only fail.
        await require_account_phone(config, db, phone)
        resolved_title = title
        if dialog_id is None and username:
            # A pinned read initializes only the requested account (#2237, #2364
            # review): an unrelated account's flood deferral must not stand in
            # for this one's own `not connected`.
            _, pool = await runtime.init_pool(config, db, phones=[phone])
            require_connected_phone(pool, phone)
            try:
                info = await pool.resolve_any_entity(username, phone=phone)
            except RuntimeError as exc:
                # Connected is not leaseable: an account-wide flood wait leaves
                # the resolve's own lease attempt empty, and it leaves as its
                # bare RuntimeError("no_client") — a traceback (#2364 review).
                # Only this exact refusal, on the phone pinned above, becomes
                # the account's clean verdict with its future wait deadline;
                # the typed deferrals (#2150/#2238) and every unrelated error
                # keep their own paths. The summaries read no session material,
                # so an account whose session cannot be decrypted does not
                # stand in the deadline's way.
                if str(exc) != "no_client":
                    raise
                summaries = await db.get_account_summaries()
                wait_until = normalize_utc(
                    next((s.flood_wait_until for s in summaries if s.phone == phone), None)
                )
                if wait_until is not None and wait_until > datetime.now(timezone.utc):
                    cli_error(
                        f"Account {phone} is in a flood wait until "
                        f"{wait_until.astimezone(timezone.utc):%Y-%m-%d %H:%M:%S UTC}; "
                        "retry after it lifts."
                    )
                cli_error(f"Account {phone} is not connected/available.")
            except (asyncio.TimeoutError, ConnectionError) as exc:
                # #2236: the resolver no longer folds a failed lookup into None —
                # a stalled warm-up/connection is the diagnostic (one curated line,
                # the same prefix `dialogs resolve` prints), never a traceback.
                cli_error(f"Error resolving entity: {error_text(exc)}")
            if not info:
                cli_error(f"Error: could not resolve: {username}")
            if info.get("channel_type") not in _PERSONAL_DIALOG_TYPES:
                _refuse_non_personal_dialog("--username", username, info.get("channel_type"))
            dialog_id = int(info["channel_id"])
            resolved_title = resolved_title or info.get("title")
        else:
            # The check above leaves no case where both are missing.
            assert dialog_id is not None
            await _require_dialog_of_account(db, phone, dialog_id)

        monitor = PingMonitor(
            phone=phone,
            dialog_id=dialog_id,
            dialog_title=resolved_title,
            silence_threshold_days=days,
            nudge_text=text,
        )
        try:
            monitor_id = await db.repos.ping_monitors.create(monitor)
        except sqlite3.IntegrityError:
            cli_error(
                f"Error: dialog {dialog_id} is already monitored for {phone} "
                "(UNIQUE(phone, dialog_id))"
            )
        print(f"Created ping monitor #{monitor_id} (dialog {dialog_id}, every {days}d of silence)")
    finally:
        if pool is not None:
            await pool.disconnect_all()
        await db.close()


async def list_impl(config_path: str, *, active_only: bool) -> None:
    _, db = await runtime.init_db(config_path)
    try:
        monitors = await db.repos.ping_monitors.list(active_only=active_only)
        if not monitors:
            print("No ping monitors found.")
            return
        fmt = "{:<5} {:<12} {:>12} {:<20} {:>5} {:>5} {:<16} {:<6} {}"
        print(fmt.format("ID", "Phone", "Dialog", "Title", "Days", "Cyc", "Last nudge", "Active", "Error"))
        print("-" * 100)
        for m in monitors:
            print(
                fmt.format(
                    str(m.id),
                    m.phone,
                    str(m.dialog_id),
                    (m.dialog_title or "-")[:20],
                    str(m.silence_threshold_days),
                    str(m.cycle_count),
                    (
                        m.last_nudge_sent_at.strftime("%Y-%m-%d %H:%M")
                        if m.last_nudge_sent_at
                        else "-"
                    ),
                    "yes" if m.is_active else "no",
                    # What the last check left on the row (#2365): a failure's
                    # reason, or the #2063 note of a send that awaits its verdict.
                    " ".join(m.error.split()) if m.error else "-",
                )
            )
    finally:
        await db.close()


async def update_impl(
    config_path: str,
    *,
    monitor_id: int,
    text: str | None,
    days: int | None,
    active: bool,
    inactive: bool,
) -> None:
    _, db = await runtime.init_db(config_path)
    try:
        monitor = await db.repos.ping_monitors.get(monitor_id)
        if monitor is None:
            cli_error(f"Ping monitor #{monitor_id} not found")
        is_active = True if active else (False if inactive else None)
        await db.repos.ping_monitors.update(
            monitor_id,
            nudge_text=text,
            silence_threshold_days=days,
            is_active=is_active,
        )
        print(f"Updated ping monitor #{monitor_id}")
    finally:
        await db.close()


async def delete_impl(config_path: str, *, monitor_id: int) -> None:
    _, db = await runtime.init_db(config_path)
    try:
        if not await db.repos.ping_monitors.delete(monitor_id):
            cli_error(f"Ping monitor #{monitor_id} not found")
        print(f"Deleted ping monitor #{monitor_id}")
    finally:
        await db.close()


async def run_due_impl(config_path: str) -> None:
    """Проверить активные мониторы сейчас; при живом демоне — в очередь воркера.

    Воркер и сам гоняет ping_due ежечасно, поэтому параллельный локальный прогон
    прошёл бы то же пороговое правило вторым процессом и отправил nudge дважды
    (окно read_history → send_message → update не межпроцессное). Рука передачи:
    serve_is_running → enqueue PING_DUE, дедуп has_active_task делает наложение
    невозможным (#1574-паттерн HANDS_OFF).

    Локальный прогон, в котором проверка монитора не удалась, — неуспех команды
    (#2365): сводка считает неудачу, каждая — строка на stderr с причиной
    (она же на строке монитора), код выхода 1. Чистый прогон — как прежде.
    """
    config, db = await runtime.init_db(config_path)
    pool = None
    try:
        if worker_handoff.serve_is_running(config):
            if await db.repos.tasks.has_active_task(CollectionTaskType.PING_DUE):
                print("A ping_due task is already active; the worker will run it.")
                return
            enqueuer = TaskEnqueuer(db, None)  # type: ignore[arg-type]
            task_id = await enqueuer.enqueue_ping_due()
            print(f"PING_DUE task #{task_id} queued; the worker will run it.")
            return
        _, pool = await runtime.init_pool(config, db)
        from tg_agent.gateway.catalog import auto_reply_guard, shared_project
        from tg_agent.services.ping_monitor_service import PingMonitorService
        from tg_agent.services.telegram_actions import TelegramActionService

        guard = None
        if shared_project(config) and pool.relay is not None:
            # Another project may own automatic replies in a dialog; the gateway
            # answers who, as for the worker (#1868) — a personal dialog nobody
            # claimed is pinged, a refusal is worded and kept on the row (#2340).
            from tg_agent.gateway.client import TelegramGatewayClient

            guard = auto_reply_guard(db, TelegramGatewayClient(pool.relay))
        service = PingMonitorService(
            db.repos.ping_monitors,
            TelegramActionService(pool, db=db),
            auto_reply_guard=guard,
        )
        result = await service.run_due(log_failures=False)
        if result.failures:
            # A failed check is the command's failure (#2365): the summary counts
            # it, each monitor is one line on stderr with its reason, exit 1 — as
            # an incomplete archive does (#2058). The pool and the DB close in the
            # `finally` on the way out.
            print(
                f"Checked {result.total} ping monitor(s): {result.checked} ok, {result.failed} failed."
            )
            cli_error("\n".join(f"Ping {failure.describe()}" for failure in result.failures))
        print(f"Checked {result.checked} ping monitor(s).")
    finally:
        if pool is not None:
            await pool.disconnect_all()
        await db.close()


ping_app = typer.Typer(no_args_is_help=True, help="Friendly ping for dormant DM chats")


@ping_app.command("create")
def ping_create(
    ctx: typer.Context,
    phone: str = typer.Option(..., "--phone", help="Account phone that owns the dialog"),
    dialog_id: int | None = typer.Option(None, "--dialog-id", help="DM dialog id (user id)"),
    username: str | None = typer.Option(None, "--username", help="Resolve dialog by @username"),
    text: str = typer.Option(..., "--text", help="Friendly ping text"),
    days: int = typer.Option(30, "--days", min=1, max=MAX_ANALYTICS_DAYS, help="Base silence threshold in days"),
    title: str | None = typer.Option(None, "--title", help="Dialog title label (optional)"),
) -> None:
    """Start monitoring a dormant 1:1 dialog."""
    apply_startup(ctx)
    run_async(
        create_impl(
            ctx.obj.config,
            phone=phone,
            dialog_id=dialog_id,
            username=username,
            text=text,
            days=days,
            title=title,
        )
    )


@ping_app.command("list")
def ping_list(
    ctx: typer.Context,
    active_only: bool = typer.Option(False, "--active-only", help="Only active monitors"),
) -> None:
    """List ping monitors."""
    apply_startup(ctx)
    run_async(list_impl(ctx.obj.config, active_only=active_only))


@ping_app.command("update")
def ping_update(
    ctx: typer.Context,
    monitor_id: int = typer.Argument(..., metavar="id"),
    text: str | None = typer.Option(None, "--text", help="New ping text"),
    days: int | None = typer.Option(None, "--days", min=1, max=MAX_ANALYTICS_DAYS, help="New base threshold in days"),
    active: bool = typer.Option(False, "--active", help="Enable monitor"),
    inactive: bool = typer.Option(False, "--inactive", help="Pause monitor"),
) -> None:
    """Update a ping monitor."""
    apply_startup(ctx)
    run_async(
        update_impl(
            ctx.obj.config,
            monitor_id=monitor_id,
            text=text,
            days=days,
            active=active,
            inactive=inactive,
        )
    )


@ping_app.command("delete")
def ping_delete(
    ctx: typer.Context,
    monitor_id: int = typer.Argument(..., metavar="id"),
) -> None:
    """Delete a ping monitor."""
    apply_startup(ctx)
    run_async(delete_impl(ctx.obj.config, monitor_id=monitor_id))


@ping_app.command("run-due")
def ping_run_due(ctx: typer.Context) -> None:
    """Run the due-check now (reads live history, may send real pings; exit 1 if a check failed)."""
    apply_startup(ctx)
    run_async(run_due_impl(ctx.obj.config))
