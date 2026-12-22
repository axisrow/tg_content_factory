"""The collection task's claim is the holder pair (#2478) — the states contract.

What counts is the rows after a restart: whose claim survives the worker's
start, which rows a recovery frees and what a freed row says about the pass
that ended unknown — not exit codes. The confirmed state (the cursor, the
place-covered count) is decided by the same rules as before (#2017/#2055);
what changed is that a claim names its holder and the startup reset judges
it, as the photo items' claims have been judged since #2125.
"""

from __future__ import annotations

import os
from unittest.mock import MagicMock

import pytest

from tg_agent.collection_queue import CollectionQueue
from tg_agent.database import Database
from tg_agent.models import Channel, CollectionTaskStatus

# A start identity no process running now vouches for (#2125's recovery stamp).
_RECOVER_STAMP = "Sat Jan  1 00:00:00 2000"


async def _stage_running(db: Database, channel_id: int, title: str) -> int:
    """A task claimed the way a claimant claims it: through the repo."""
    task_id = await db.repos.tasks.create_collection_task(channel_id, title)
    assert await db.repos.tasks.update_collection_task(task_id, CollectionTaskStatus.RUNNING) == 1
    return task_id


async def _went_down(db: Database, task_id: int) -> None:
    """The process that held the claim is gone: its identity is one nobody
    vouches for, the row is what a recovery reads after a crash."""
    await db.execute_write(
        "UPDATE collection_tasks SET claim_start_identity = ? WHERE id = ?",
        (_RECOVER_STAMP, task_id),
    )


async def _seed_channel(db: Database, channel_id: int) -> None:
    await db.add_channel(Channel(channel_id=channel_id, title=f"Ch {channel_id}"))


@pytest.mark.anyio
async def test_a_claim_names_its_holder(db):
    """Every claimant — the queue's worker and the one-shot `channel collect`
    alike, both go through the one write — leaves the row naming the process
    that holds it, so a later recovery can judge the pair."""
    task_id = await _stage_running(db, -100301, "One-shot")

    task = await db.get_collection_task(task_id)

    assert task is not None
    assert task.claim_pid == os.getpid()
    assert task.claim_start_identity  # the start identity read when the claim was taken


@pytest.mark.anyio
async def test_the_startup_reset_frees_only_dead_holders(db):
    """A one-shot `channel collect` running in a CLI process keeps its RUNNING
    row across the worker's start — the reset used to send it back to PENDING
    and the worker's queue collected the same channel a second time (#2125's
    duplicate for photo items). A row whose holder no process vouches for is
    freed, and it says the pass ended unknown."""
    live_id = await _stage_running(db, -100302, "CLI one-shot")
    dead_id = await _stage_running(db, -100303, "Dead worker")
    await _went_down(db, dead_id)

    assert await db.repos.tasks.reset_orphaned_running_tasks() == 1

    live = await db.get_collection_task(live_id)
    dead = await db.get_collection_task(dead_id)
    assert live is not None and live.status == CollectionTaskStatus.RUNNING
    assert dead is not None and dead.status == CollectionTaskStatus.PENDING
    assert dead.note is not None and "unknown" in dead.note


@pytest.mark.anyio
async def test_a_row_without_a_holder_on_record_is_freed_as_before(db):
    """A RUNNING row from before the migration names no holder: the legacy
    case must not strand — it is freed exactly as the unconditional reset
    freed everything."""
    task_id = await db.repos.tasks.create_collection_task(-100304, "Legacy row")
    await db.execute_write(
        "UPDATE collection_tasks SET status = 'running' WHERE id = ?", (task_id,)
    )

    assert await db.repos.tasks.reset_orphaned_running_tasks() == 1

    row = await db.get_collection_task(task_id)
    assert row is not None and row.status == CollectionTaskStatus.PENDING


@pytest.mark.anyio
async def test_a_freed_row_counts_from_zero_without_a_place(db):
    """The #2017 rule under the judged reset: a dead pass's count is no base —
    without a saved place the freed row counts from zero, its error is gone
    and the note names the unknown outcome."""
    task_id = await _stage_running(db, -100305, "Dead pass")
    await db.repos.tasks.update_collection_task_progress(task_id, 500)
    await _went_down(db, task_id)

    assert await db.repos.tasks.reset_orphaned_running_tasks() == 1

    row = await db.get_collection_task(task_id)
    assert row is not None
    assert row.status == CollectionTaskStatus.PENDING
    assert row.messages_collected == 0  # what the dead pass counted is no base
    assert row.error is None
    assert row.note is not None and "unknown" in row.note


@pytest.mark.anyio
async def test_the_queue_starts_only_what_the_reset_freed(db):
    """The worker's start: a live holder's RUNNING row is not re-enqueued —
    the queue's ingest takes the PENDING rows alone, and the one-shot pass
    next to it runs alone."""
    await _seed_channel(db, -100306)
    await _seed_channel(db, -100307)
    live_id = await _stage_running(db, -100306, "CLI one-shot")
    dead_id = await _stage_running(db, -100307, "Dead worker")
    await _went_down(db, dead_id)

    queue = CollectionQueue(MagicMock(), db)
    queue._ensure_worker = lambda: None
    try:
        assert await queue.requeue_startup_tasks() == 1  # the freed row alone
    finally:
        await queue.shutdown()

    live = await db.get_collection_task(live_id)
    dead = await db.get_collection_task(dead_id)
    assert live is not None and live.status == CollectionTaskStatus.RUNNING
    assert dead is not None and dead.status == CollectionTaskStatus.PENDING
