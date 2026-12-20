"""CLI ``scheduler trigger`` / ``task-cancel`` / ``clear-pending`` hand-off (#1568).

The CLI must not open a Telegram pool for these: it writes the immediate DB
effect and enqueues a telegram_command for the live worker, acking with the
command id. Fake-first: real :memory: Database, no Telegram, no worker.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest
import typer

from tg_agent.cli.commands import scheduler as scheduler_cmd
from tg_agent.models import (
    CollectionTaskStatus,
    CollectionTaskType,
    SeedingMessage,
    SeedingMessageStatus,
    SeedingThread,
    SeedingThreadStatus,
    StatsAllTaskPayload,
    TelegramCommandStatus,
)


class _NoCloseDb:
    """Pass-through shell so ``*_impl``'s ``await db.close()`` can't kill the fixture DB."""

    def __init__(self, db):
        self._db = db

    def __getattr__(self, name):
        return getattr(self._db, name)

    async def close(self):
        pass  # the fixture owns the connection lifecycle


@pytest.fixture
async def patch_init_db(db, monkeypatch):
    """Point the CLI ``runtime.init_db`` at the shared :memory: test database."""

    async def _fake_init_db(_config_path):
        return None, _NoCloseDb(db)

    monkeypatch.setattr(scheduler_cmd.runtime, "init_db", _fake_init_db)
    return db


async def test_trigger_enqueues_worker_command(patch_init_db, monkeypatch, capsys):
    async def _no_pool(*_args, **_kwargs):
        raise AssertionError("trigger_impl must not open a Telegram pool (#1568)")

    monkeypatch.setattr(scheduler_cmd.runtime, "init_pool", _no_pool)

    await scheduler_cmd.trigger_impl("config.yaml")
    out = capsys.readouterr().out

    commands = await patch_init_db.repos.telegram_commands.list_commands(
        command_type="scheduler.trigger_collection"
    )
    assert len(commands) == 1
    assert commands[0].status == TelegramCommandStatus.PENDING
    assert f"#{commands[0].id}" in out
    assert "Enqueued" not in out and "serve" not in out


async def test_task_cancel_flips_row_and_enqueues_interrupt(patch_init_db, capsys):
    db = patch_init_db
    task_id = await db.repos.tasks.create_collection_task(100, "chan")

    await scheduler_cmd.task_cancel_impl("config.yaml", task_id=task_id)
    out = capsys.readouterr().out

    task_row = await db.repos.tasks.get_collection_task(task_id)
    assert task_row is not None and task_row.status.value == "cancelled"
    commands = await db.repos.telegram_commands.list_commands(
        command_type="collection.cancel_task"
    )
    assert len(commands) == 1
    assert commands[0].payload == {"task_id": task_id}
    assert f"#{commands[0].id}" in out


async def test_task_cancel_unknown_id_enqueues_nothing(patch_init_db, capsys):
    # A missing target is a failure: exit 1, the reason on stderr (#1933).
    with pytest.raises(typer.Exit) as excinfo:
        await scheduler_cmd.task_cancel_impl("config.yaml", task_id=424242)
    assert excinfo.value.exit_code == 1
    assert "not found" in capsys.readouterr().err

    assert (
        await patch_init_db.repos.telegram_commands.list_commands(
            command_type="collection.cancel_task"
        )
        == []
    )


async def _scheduled_thread(db) -> int:
    """A thread on the schedule: two `scheduled` replicas of one account (#2357)."""
    now = datetime.now(timezone.utc)
    thread_id = await db.repos.seeding.create_thread(
        SeedingThread(
            chat_channel_id=1900000001,
            personas={"Аня": "+79000000001"},
            status=SeedingThreadStatus.SCHEDULED,
        )
    )
    await db.repos.seeding.create_messages(
        thread_id,
        [
            SeedingMessage(
                thread_id=thread_id,
                position=position,
                account_phone="+79000000001",
                persona_name="Аня",
                text=f"реплика номер {position}",
                planned_at=now + timedelta(minutes=30 * position),
                status=SeedingMessageStatus.SCHEDULED,
            )
            for position in (1, 2)
        ],
    )
    return thread_id


async def test_task_cancel_of_the_last_seed_due_returns_scheduled_replicas_to_approved(
    patch_init_db, capsys
):
    """A cancelled SEED_DUE takes its schedule with it (#2357): nothing is left to run the
    replicas, so they return to `approved` — the state `seeding schedule` accepts again."""
    db = patch_init_db
    thread_id = await _scheduled_thread(db)
    now = datetime.now(timezone.utc)
    task_id = await db.repos.tasks.create_generic_task(
        CollectionTaskType.SEED_DUE, run_after=now + timedelta(minutes=30)
    )

    await scheduler_cmd.task_cancel_impl("config.yaml", task_id=task_id)
    out = capsys.readouterr().out

    assert f"Task {task_id} cancelled" in out
    assert "2 seeding replicas returned to approved — seeding schedule <thread> arms them again." in out
    rows = await db.repos.seeding.list_messages_for_thread(thread_id)
    assert [r.status for r in rows] == [SeedingMessageStatus.APPROVED] * 2


async def test_task_cancel_keeps_the_schedule_while_another_seed_due_is_active(
    patch_init_db, capsys
):
    """Another SEED_DUE still fires: it claims the due replicas and re-arms the rest (#2357), so
    the replicas stay `scheduled` and the line says nothing."""
    db = patch_init_db
    thread_id = await _scheduled_thread(db)
    now = datetime.now(timezone.utc)
    task_id = await db.repos.tasks.create_generic_task(
        CollectionTaskType.SEED_DUE, run_after=now + timedelta(minutes=30)
    )
    await db.repos.tasks.create_generic_task(
        CollectionTaskType.SEED_DUE, run_after=now + timedelta(hours=3)
    )

    await scheduler_cmd.task_cancel_impl("config.yaml", task_id=task_id)
    out = capsys.readouterr().out

    assert f"Task {task_id} cancelled" in out
    assert "seeding replicas" not in out
    rows = await db.repos.seeding.list_messages_for_thread(thread_id)
    assert [r.status for r in rows] == [SeedingMessageStatus.SCHEDULED] * 2


async def test_task_cancel_leaves_an_active_threads_rest_scheduled(patch_init_db, capsys):
    """A thread that already sent cannot be scheduled again (the rails want it `scheduled`): what it
    still has `scheduled` stays so, and the command says the next worker start re-arms it (#2357)."""
    db = patch_init_db
    thread_id = await _scheduled_thread(db)
    await db.repos.seeding.set_thread_status(thread_id, SeedingThreadStatus.ACTIVE)
    now = datetime.now(timezone.utc)
    task_id = await db.repos.tasks.create_generic_task(
        CollectionTaskType.SEED_DUE, run_after=now + timedelta(minutes=30)
    )

    await scheduler_cmd.task_cancel_impl("config.yaml", task_id=task_id)
    out = capsys.readouterr().out

    assert "seeding replicas returned" not in out
    assert (
        "2 scheduled replica(s) of active threads stay — the next worker start re-arms them "
        "(seeding cancel <thread> stops a thread)."
    ) in out
    rows = await db.repos.seeding.list_messages_for_thread(thread_id)
    assert [r.status for r in rows] == [SeedingMessageStatus.SCHEDULED] * 2


async def test_clear_pending_deletes_rows_and_enqueues_drain(patch_init_db, capsys):
    db = patch_init_db
    await db.repos.tasks.create_collection_task(100, "a")
    await db.repos.tasks.create_collection_task(200, "b")

    await scheduler_cmd.clear_pending_impl("config.yaml")
    out = capsys.readouterr().out

    assert "Cleared 2" in out
    commands = await db.repos.telegram_commands.list_commands(
        command_type="collection.clear_pending"
    )
    assert len(commands) == 1
    assert f"#{commands[0].id}" in out


async def test_task_cancel_mid_send_says_the_rest_stays_scheduled(patch_init_db, capsys):
    """A send is in flight (the live worker's run holds a `sending` replica): the cancel of its
    RUNNING task releases nothing and says so (#2357) — the remaining replicas stay scheduled for
    the run's tail or the next worker start instead of turning `approved` under an active thread."""
    db = patch_init_db
    thread_id = await _scheduled_thread(db)
    first = (await db.repos.seeding.list_messages_for_thread(thread_id))[0]
    assert await db.repos.seeding.set_message_status(first.id, SeedingMessageStatus.SENDING)
    now = datetime.now(timezone.utc)
    task_id = await db.repos.tasks.create_generic_task(
        CollectionTaskType.SEED_DUE, run_after=now
    )
    claimed = await db.repos.tasks.claim_next_due_generic_task(now, ["seed_due"])  # the worker's claim
    assert claimed is not None and claimed.status is CollectionTaskStatus.RUNNING

    await scheduler_cmd.task_cancel_impl("config.yaml", task_id=task_id)
    out = capsys.readouterr().out

    assert f"Task {task_id} cancelled" in out
    assert "seeding replicas returned" not in out
    assert (
        "a seeding send is in flight: 1 scheduled replica(s) stay scheduled — the chain re-arms "
        "them (the next run, or the next worker start); seeding cancel <thread> stops a thread."
    ) in out
    rows = await db.repos.seeding.list_messages_for_thread(thread_id)
    assert [r.status for r in rows] == [SeedingMessageStatus.SENDING, SeedingMessageStatus.SCHEDULED]


async def test_clear_pending_command_names_the_rows_it_deleted(patch_init_db, capsys):
    """#2349: the queued drain carries the ids of the rows the command deleted.

    The worker gets to the command whenever it does — with the worker stopped,
    at its next start. Its scope is these rows: a task enqueued after the
    command keeps its row and its turn. Other task types are not the command's.
    """
    db = patch_init_db
    first_id = await db.repos.tasks.create_collection_task(1900000101, "a")
    second_id = await db.repos.tasks.create_collection_task(1900000102, "b")
    running_id = await db.repos.tasks.create_collection_task(1900000103, "running")
    await db.repos.tasks.update_collection_task(running_id, CollectionTaskStatus.RUNNING)
    stats_id = await db.repos.tasks.create_stats_task(StatsAllTaskPayload(channel_ids=[1900000101]))

    await scheduler_cmd.clear_pending_impl("config.yaml")
    out = capsys.readouterr().out

    commands = await db.repos.telegram_commands.list_commands(
        command_type="collection.clear_pending"
    )
    assert len(commands) == 1
    assert commands[0].payload == {"task_ids": [first_id, second_id]}
    assert f"#{commands[0].id}" in out
    assert "Cleared 2 pending channel_collect tasks" in out
    assert "other task types are untouched" in out
    assert "queue-status" in out
    # The command is about the collection queue alone.
    running = await db.repos.tasks.get_collection_task(running_id)
    stats = await db.repos.tasks.get_collection_task(stats_id)
    assert running is not None and running.status == CollectionTaskStatus.RUNNING
    assert stats is not None and stats.status == CollectionTaskStatus.PENDING


async def test_clear_pending_on_an_empty_queue_scopes_the_late_command_to_nothing(patch_init_db):
    """#2349: nothing pending at the command — the late command has no row to its name."""
    db = patch_init_db

    await scheduler_cmd.clear_pending_impl("config.yaml")

    commands = await db.repos.telegram_commands.list_commands(
        command_type="collection.clear_pending"
    )
    assert len(commands) == 1
    assert commands[0].payload == {"task_ids": []}
