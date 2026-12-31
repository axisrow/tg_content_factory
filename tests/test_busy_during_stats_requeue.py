"""A second SQLite writer outlasts both completion and the first requeue (#2502)."""

import asyncio
import sqlite3
from contextlib import closing, suppress
from datetime import datetime, timezone
from unittest.mock import MagicMock

import pytest

from tg_agent.database import Database, DatabaseBusyError
from tg_agent.models import CollectionTaskType, SqStatsTaskPayload, StatsAllTaskPayload
from tg_agent.services.unified_dispatcher import UnifiedDispatcher


@pytest.mark.anyio
@pytest.mark.integration
@pytest.mark.aiosqlite_serial
@pytest.mark.parametrize(
    ("kind", "payload"),
    [
        (CollectionTaskType.STATS_ALL, StatsAllTaskPayload(channel_ids=[])),
        (CollectionTaskType.SQ_STATS, SqStatsTaskPayload(sq_id=1)),
    ],
)
async def test_busy_during_stats_requeue(tmp_path, monkeypatch, kind, payload):
    path = tmp_path / "queue.sqlite"
    db = Database(str(path), session_encryption_secret=None)
    await db.initialize()
    try:
        await db.execute_write("PRAGMA busy_timeout=1")
        repo = db.repos.tasks
        first = await repo.create_generic_task(kind, payload=payload)
        second = await repo.create_stats_task(StatsAllTaskPayload(channel_ids=[]))
        worker = UnifiedDispatcher(MagicMock(), MagicMock(), repo, poll_interval_sec=0.01)
        claim, write = repo.claim_next_due_generic_task, db.execute_write
        seen = []
        busy = 0

        with closing(sqlite3.connect(path, isolation_level=None)) as other:
            async def lock_after_claim(*args, **kwargs):
                task = await claim(*args, **kwargs)
                if task:
                    if not seen:
                        other.execute("BEGIN IMMEDIATE")
                    seen.append(task.id)
                return task

            async def release_after_requeue(*args, **kwargs):
                nonlocal busy
                try:
                    return await write(*args, **kwargs)
                except DatabaseBusyError:
                    busy += 1
                    if busy == 2:
                        other.rollback()
                    raise

            monkeypatch.setattr(repo, "claim_next_due_generic_task", lock_after_claim)
            monkeypatch.setattr(db, "execute_write", release_after_requeue)
            await worker.start()
            try:
                expected = {first: "completed", second: "completed"}
                with suppress(TimeoutError):
                    async with asyncio.timeout(5):
                        while dict(await repo.fetch_task_status_pairs([first, second])) != expected:
                            await asyncio.sleep(0.02)
            finally:
                await worker.stop()
            assert busy == 2
            assert dict(await repo.fetch_task_status_pairs([first, second])) == expected
            assert seen == [first, first, second]
    finally:
        await db.close()


@pytest.mark.anyio
@pytest.mark.parametrize("change", ["cancelled", "completed", "generation", "reclaimed"])
async def test_stale_stats_requeue_preserves_current_row(db, change):
    repo = db.repos.tasks
    task_id = await repo.create_stats_task(StatsAllTaskPayload(channel_ids=[]))
    now = datetime.now(timezone.utc)
    claim = await repo.claim_next_due_generic_task(now, ["stats_all"])
    assert claim is not None

    if change == "reclaimed":
        await repo.reset_collection_task_to_pending(task_id)
        # Even with identical started_at, the next attempt owns a different token.
        current = await repo.claim_next_due_generic_task(now, ["stats_all"])
        assert current is not None and current.claimed_by != claim.claimed_by
    elif change == "generation":
        # Isolate the generation guard while every other claim field matches.
        claim = claim.model_copy(update={"generation": claim.generation - 1})
    else:
        await repo.update_collection_task(task_id, change)

    before = await repo.get_collection_task(task_id)
    await repo.reset_collection_task_to_pending(task_id, expected_claim=claim, note="late retry")
    assert await repo.get_collection_task(task_id) == before
