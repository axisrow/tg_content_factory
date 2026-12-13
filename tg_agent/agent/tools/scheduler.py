"""Agent tools for scheduler management."""

from __future__ import annotations

from typing import Annotated

from claude_agent_sdk import tool

from tg_agent.agent.tools._categories import ToolCategory, ToolMeta
from tg_agent.agent.tools._registry import _text_response, require_confirmation, require_pool
from tg_agent.services.telegram_command_service import TelegramCommandService

# Permission metadata for this module's tools (#245). Single source of
# truth: permissions.py derives TOOL_CATEGORIES / MODULE_GROUPS /
# PHONE_BINDED_TOOLS from these declarations; invariants in
# tests/test_tool_permissions_autoderive.py keep them in sync with the
# @tool() definitions.
TOOL_GROUPS: list[tuple[str, dict[str, ToolMeta]]] = [
    ("Планировщик", {
        "get_scheduler_status": ToolMeta(ToolCategory.READ),
        "start_scheduler": ToolMeta(ToolCategory.WRITE),
        "stop_scheduler": ToolMeta(ToolCategory.WRITE),
        "trigger_collection": ToolMeta(ToolCategory.WRITE),
        "toggle_scheduler_job": ToolMeta(ToolCategory.WRITE),
        "set_scheduler_interval": ToolMeta(ToolCategory.WRITE),
        "cancel_scheduler_task": ToolMeta(ToolCategory.WRITE),
        "clear_pending_tasks": ToolMeta(ToolCategory.WRITE),
    }),
]

def register(db, client_pool, embedding_service, **kwargs):
    scheduler_manager = kwargs.get("scheduler_manager")
    tools = []

    def _get_mgr():
        """Return the live scheduler manager or raise (status introspection only)."""
        if scheduler_manager is not None:
            return scheduler_manager
        raise RuntimeError(
            "Планировщик недоступен — live SchedulerManager не передан. "
            "Мутации уходят воркеру telegram-командами; статус — только через web."
        )

    async def _enqueue(command_type: str, payload: dict, requested_by: str) -> str:
        """Hand the op to the live worker when no in-process manager exists (#1568).

        The CLI AgentManager is built without ``scheduler_manager`` — the live
        object lives in the worker process. Same telegram-command channel the
        web routes use (see save_scheduler_settings in tools/settings.py).
        """
        command_id = await TelegramCommandService(db).enqueue(
            command_type,
            payload=payload,
            requested_by=requested_by,
        )
        return f"команда #{command_id} отправлена воркеру"

    @tool("get_scheduler_status", "Get current scheduler status, jobs, and next run times", {})
    async def get_scheduler_status(args):
        try:
            mgr = _get_mgr()
            running = mgr.is_running
            jobs = await mgr.get_potential_jobs()
            next_runs = mgr.get_all_jobs_next_run()
            lines = [
                f"Планировщик: {'запущен' if running else 'остановлен'}",
                f"Интервал: {mgr.interval_minutes} мин",
                f"Задачи ({len(jobs)}):",
            ]
            for j in jobs:
                job_id = j.get("id", "?")
                enabled = j.get("enabled", False)
                next_run = next_runs.get(job_id, "—")
                lines.append(f"  - {job_id}: {'вкл' if enabled else 'выкл'}, след.запуск: {next_run}")
            return _text_response("\n".join(lines))
        except Exception as e:
            return _text_response(f"Ошибка получения статуса планировщика: {e}")

    tools.append(get_scheduler_status)

    @tool(
        "start_scheduler",
        "⚠️ Start the scheduler for periodic message collection. Ask user for confirmation first.",
        {"confirm": Annotated[bool, "Установите true для подтверждения действия"]},
    )
    async def start_scheduler(args):
        if scheduler_manager is not None:
            pool_gate = require_pool(client_pool, "Запуск планировщика")
            if pool_gate:
                return pool_gate
        gate = require_confirmation("запустит планировщик периодического сбора сообщений", args)
        if gate:
            return gate
        try:
            if scheduler_manager is not None:
                await scheduler_manager.start()
                return _text_response("Планировщик запущен.")
            await db.set_setting("scheduler_autostart", "1")
            return _text_response(
                "Планировщик запущен: "
                + await _enqueue("scheduler.reconcile", {}, "agent:start_scheduler")
            )
        except Exception as e:
            return _text_response(f"Ошибка запуска планировщика: {e}")

    tools.append(start_scheduler)

    @tool(
        "stop_scheduler",
        "⚠️ Stop the scheduler. Ask user for confirmation first.",
        {"confirm": Annotated[bool, "Установите true для подтверждения действия"]},
    )
    async def stop_scheduler(args):
        gate = require_confirmation("остановит планировщик", args)
        if gate:
            return gate
        try:
            if scheduler_manager is not None:
                await scheduler_manager.stop()
                return _text_response("Планировщик остановлен.")
            await db.set_setting("scheduler_autostart", "0")
            return _text_response(
                "Планировщик остановлен: "
                + await _enqueue("scheduler.reconcile", {}, "agent:stop_scheduler")
            )
        except Exception as e:
            return _text_response(f"Ошибка остановки планировщика: {e}")

    tools.append(stop_scheduler)

    @tool(
        "trigger_collection",
        "⚠️ Trigger immediate collection run. Ask user for confirmation first.",
        {"confirm": Annotated[bool, "Установите true для подтверждения действия"]},
    )
    async def trigger_collection(args):
        if scheduler_manager is not None:
            pool_gate = require_pool(client_pool, "Запуск сбора")
            if pool_gate:
                return pool_gate
        gate = require_confirmation("немедленно запустит сбор сообщений из всех активных каналов", args)
        if gate:
            return gate
        try:
            if scheduler_manager is not None:
                result = await scheduler_manager.trigger_now()
                return _text_response(f"Сбор запущен: {result}")
            return _text_response(
                "Сбор запущен: "
                + await _enqueue(
                    "scheduler.trigger_collection", {}, "agent:trigger_collection"
                )
            )
        except Exception as e:
            return _text_response(f"Ошибка запуска сбора: {e}")

    tools.append(trigger_collection)

    @tool(
        "toggle_scheduler_job",
        "Toggle a scheduler job on/off. Get valid job_ids from get_scheduler_status.",
        {"job_id": Annotated[str, "ID задачи планировщика из get_scheduler_status"]},
    )
    async def toggle_scheduler_job(args):
        job_id = args.get("job_id", "")
        if not job_id:
            return _text_response("Ошибка: job_id обязателен.")
        try:
            # Always the persisted path, even with a scheduler_manager at hand: a
            # live-only sync_job_state left no scheduler_job_disabled:* key and no
            # journal entry, so the toggle was lost on restart and the next toggle
            # read stale state (#1661 review). The worker applies it on reconcile,
            # same as the web route / CLI job-toggle.
            # Same canonicalization too: pipeline_run_ is no longer a registered
            # job — toggling it must flip content_generate_<id>.
            if job_id.startswith("pipeline_run_"):
                job_id = "content_generate_" + job_id.removeprefix("pipeline_run_")
            key = f"scheduler_job_disabled:{job_id}"
            current = await db.repos.settings.get_setting(key)
            new_disabled = current != "1"
            # Journaled (#1315): a deliberate toggle is not legacy state for the
            # scheduler's startup canonicalization.
            await db.repos.settings.record_setting_decision(
                key, "1" if new_disabled else "0", origin="auto", actor="agent"
            )
            status = "выключена" if new_disabled else "включена"
            return _text_response(
                f"Задача '{job_id}' {status}: "
                + await _enqueue("scheduler.reconcile", {}, "agent:toggle_scheduler_job")
            )
        except Exception as e:
            return _text_response(f"Ошибка переключения задачи: {e}")

    tools.append(toggle_scheduler_job)

    # ------------------------------------------------------------------
    # set_scheduler_interval (WRITE + confirm)
    # ------------------------------------------------------------------

    @tool(
        "set_scheduler_interval",
        "Set the collection interval (in minutes). Currently only 'collect_all' is supported. Range: 1–1440.",
        {
            "job_id": Annotated[str, "ID задачи планировщика из get_scheduler_status"],
            "minutes": Annotated[int, "Интервал сбора в минутах (1–1440)"],
            "confirm": Annotated[bool, "Установите true для подтверждения действия"],
        },
    )
    async def set_scheduler_interval(args):
        job_id = args.get("job_id", "")
        if not job_id:
            return _text_response("Ошибка: job_id обязателен.")
        if job_id != "collect_all":
            return _text_response(
                f"Ошибка: интервал можно установить только для 'collect_all'. "
                f"Получено: '{job_id}'."
            )
        minutes = args.get("minutes")
        if minutes is None:
            return _text_response("Ошибка: minutes обязателен.")
        minutes = max(1, min(int(minutes), 1440))
        gate = require_confirmation(f"установит интервал сбора = {minutes} мин", args)
        if gate:
            return gate
        try:
            await db.repos.settings.set_setting("collect_interval_minutes", str(minutes))
            return _text_response(f"Интервал сбора установлен: {minutes} мин.")
        except Exception as e:
            return _text_response(f"Ошибка установки интервала: {e}")

    tools.append(set_scheduler_interval)

    # ------------------------------------------------------------------
    # cancel_scheduler_task (WRITE + confirm)
    # ------------------------------------------------------------------

    @tool(
        "cancel_scheduler_task",
        "Cancel a collection task by task_id (from get_scheduler_status or DB). "
        "Pending tasks are cancelled immediately; a RUNNING task is interrupted by the "
        "worker at the collector's next check (cancel event), not after the channel finishes. "
        "Requires confirmation.",
        {
            "task_id": Annotated[int, "ID задачи сбора"],
            "confirm": Annotated[bool, "Установите true для подтверждения действия"],
        },
    )
    async def cancel_scheduler_task(args):
        task_id = args.get("task_id")
        if task_id is None:
            return _text_response("Ошибка: task_id обязателен.")
        gate = require_confirmation(f"отменит задачу id={task_id}", args)
        if gate:
            return gate
        try:
            ok = await db.repos.tasks.cancel_collection_task(int(task_id))
            if ok:
                note = await _enqueue(
                    "collection.cancel_task",
                    {"task_id": int(task_id)},
                    "agent:cancel_scheduler_task",
                )
                return _text_response(f"Задача {task_id} отменена ({note}).")
            return _text_response(f"Задача {task_id} не найдена или уже завершена.")
        except Exception as e:
            return _text_response(f"Ошибка отмены задачи: {e}")

    tools.append(cancel_scheduler_task)

    # ------------------------------------------------------------------
    # clear_pending_tasks (WRITE + confirm)
    # ------------------------------------------------------------------

    @tool(
        "clear_pending_tasks",
        "Clear the pending channel_collect tasks (the collection queue alone; the other "
        "task types stay) and have the live worker forget them. Requires confirmation.",
        {"confirm": Annotated[bool, "Установите true для подтверждения действия"]},
    )
    async def clear_pending_tasks(args):
        gate = require_confirmation("удалит все ожидающие задачи сбора из очереди", args)
        if gate:
            return gate
        try:
            # The command names the rows deleted here (#2349): the worker forgets
            # exactly those, and a task enqueued after the call keeps its turn.
            task_ids = await db.repos.tasks.list_pending_ids()
            deleted = await db.repos.tasks.delete_pending_channel_tasks()
            note = await _enqueue(
                "collection.clear_pending", {"task_ids": task_ids}, "agent:clear_pending_tasks"
            )
            return _text_response(f"Удалено ожидающих задач: {deleted} ({note}).")
        except Exception as e:
            return _text_response(f"Ошибка очистки очереди: {e}")

    tools.append(clear_pending_tasks)

    return tools
