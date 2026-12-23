"""Regressions for #2057: an AUTO publication whose target is refused with a
named FloodWait must keep a retry for the target that did not receive the
edition. The refusal names its wait; the follow-up CONTENT_PUBLISH waits past
the deadline and then delivers the same run — publish_run skips the target
already recorded as delivered, so the first recipient is never sent twice.

Offline reproduction of the issue's scenario: two targets, the first edition
delivered to one, an explicit FloodWait refusal for the other; before the
deadline nothing is claimed, after it the batch delivers exactly the missing
edition."""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from telethon_floodgate import FloodWaitInfo, HandledFloodWaitError

from tests.test_publish_service import PHONE, FakeClient, FakeClientPool
from tg_agent.models import (
    CollectionTask,
    CollectionTaskStatus,
    CollectionTaskType,
    ContentGenerateTaskPayload,
    ContentPipeline,
    PipelinePublishMode,
    PipelineTarget,
)
from tg_agent.services.publish_service import PublishService
from tg_agent.services.task_handlers import ContentTaskHandler, TaskHandlerContext

SECOND_PHONE = "+79000000002"


def _flood_wait(seconds: int) -> HandledFloodWaitError:
    return HandledFloodWaitError(
        FloodWaitInfo(
            operation="messages_send_message",
            wait_seconds=seconds,
            next_available_at_utc=datetime.now(timezone.utc) + timedelta(seconds=seconds),
            detail=f"Flood wait {seconds}s",
        )
    )


class _FloodWaitClient(FakeClient):
    """A client whose send is refused before anything was dispatched."""

    def __init__(self, wait_seconds: int) -> None:
        super().__init__()
        self._wait_seconds = wait_seconds

    async def send_message(self, entity, text, **kwargs):
        raise _flood_wait(self._wait_seconds)


class _FloodedPool(FakeClientPool):
    """One target's sends are refused with a FloodWait until healed."""

    def __init__(self, flood_phone: str, wait_seconds: int = 2) -> None:
        super().__init__()
        self.flood_phone = flood_phone
        self.wait_seconds = wait_seconds
        self.healed = False

    async def get_client_by_phone(self, phone, *, wait_for_flood=False):
        result = await super().get_client_by_phone(phone, wait_for_flood=wait_for_flood)
        if result is not None and phone == self.flood_phone and not self.healed:
            return _FloodWaitClient(self.wait_seconds), phone
        return result


# ── unit: the refusal result carries the wait it named ───────────────────────


@pytest.mark.aiosqlite_serial
async def test_flood_refused_target_names_its_wait_and_stays_retryable(db):
    """A FloodWait refusal is success=False, NOT uncertain (nothing went out),
    and carries retry_after_sec — the raw material for a safe retry (#2057)."""
    pool = _FloodedPool(SECOND_PHONE)
    service = PublishService(db, pool)
    pipeline = ContentPipeline(
        name="flood-retry",
        prompt_template="p",
        publish_mode=PipelinePublishMode.AUTO,
    )
    pipeline.id = await db.repos.content_pipelines.add(
        pipeline,
        [],
        [
            PipelineTarget(pipeline_id=0, phone=PHONE, dialog_id=42, dialog_type="user"),
            PipelineTarget(pipeline_id=0, phone=SECOND_PHONE, dialog_id=43, dialog_type="user"),
        ],
    )
    runs = db.repos.generation_runs
    run_id = await runs.create_run(pipeline.id, "offline prompt")
    await runs.save_result(run_id, "the edition", {"effective_publish_mode": "auto"})
    await runs.set_moderation_status(run_id, "approved", origin="auto", actor="test")
    run = await runs.get(run_id)
    assert run is not None

    results = await service.publish_run(run, await db.repos.content_pipelines.get_by_id(pipeline.id))

    assert len(results) == 2
    delivered, refused = results
    assert delivered.success is True
    assert refused.success is False
    assert refused.uncertain is False
    assert refused.retry_after_sec == 2.0
    # The delivered target is recorded; the refused one is not.
    fresh = await runs.get(run_id)
    assert fresh is not None
    assert (fresh.metadata or {}).get("published_targets") == [f"{PHONE}:42"]
    assert not (fresh.metadata or {}).get("unconfirmed_targets")


# ── behavioral: the issue's scenario end to end ──────────────────────────────


def _context(db, pool) -> TaskHandlerContext:
    from tg_agent.database.bundles import PipelineBundle

    return TaskHandlerContext(
        collector=MagicMock(),
        channel_bundle=MagicMock(),
        tasks=db.repos.tasks,
        stop_event=asyncio.Event(),
        search_engine=MagicMock(),
        pipeline_bundle=PipelineBundle.from_database(db),
        db=db,
        client_pool=pool,
    )


class _InstantGenerationService:
    def __init__(self, db) -> None:
        self._db = db

    async def generate(self, pipeline, model=None, **kwargs):
        runs = self._db.repos.generation_runs
        run_id = await runs.create_run(pipeline.id, "offline prompt")
        await runs.save_result(run_id, "the edition", {"effective_publish_mode": "auto"})
        await runs.set_moderation_status(run_id, "approved", origin="auto", actor="test")
        run = await runs.get(run_id)
        assert run is not None
        return run


async def _add_two_target_pipeline(db) -> int:
    pipeline = ContentPipeline(
        name="flood-retry",
        prompt_template="p",
        publish_mode=PipelinePublishMode.AUTO,
        generate_interval_minutes=60,
        ab_num_variants=1,
    )
    return await db.repos.content_pipelines.add(
        pipeline,
        [],
        [
            PipelineTarget(pipeline_id=0, phone=PHONE, dialog_id=42, dialog_type="user"),
            PipelineTarget(pipeline_id=0, phone=SECOND_PHONE, dialog_id=43, dialog_type="user"),
        ],
    )


async def _pipeline_publish_followups(db, pipeline_id: int) -> list[CollectionTask]:
    cur = await db.execute(
        "SELECT * FROM collection_tasks WHERE task_type = 'content_publish' "
        "AND json_extract(payload, '$.pipeline_id') = ? ORDER BY id",
        (pipeline_id,),
    )
    from tg_agent.database.repositories.collection_tasks import CollectionTasksRepository

    return [CollectionTasksRepository._to_task(row) for row in await cur.fetchall()]


@pytest.mark.aiosqlite_serial
async def test_flood_refused_auto_edition_is_caught_up_after_the_deadline(db):
    """The issue's scenario: the first edition reaches target 1, target 2's send
    is refused with a 2s FloodWait. The generate task fails, a follow-up
    CONTENT_PUBLISH is armed past the deadline, is not claimable before it,
    and after it delivers exactly the missing edition — no duplicate to
    target 1, no regeneration."""
    pool = _FloodedPool(SECOND_PHONE)
    pipeline_id = await _add_two_target_pipeline(db)
    task_id = await db.repos.tasks.create_generic_task_if_inactive(
        CollectionTaskType.CONTENT_GENERATE,
        payload=ContentGenerateTaskPayload(pipeline_id=pipeline_id),
    )
    assert task_id is not None
    await db.repos.tasks.update_collection_task(task_id, CollectionTaskStatus.RUNNING)
    task = await db.repos.tasks.get_collection_task(task_id)
    assert task is not None

    with patch(
        "tg_agent.services.task_handlers.content.build_content_generation_service",
        AsyncMock(return_value=_InstantGenerationService(db)),
    ):
        await ContentTaskHandler(_context(db, pool)).handle(task)

    row = await db.repos.tasks.get_collection_task(task_id)
    assert row is not None
    assert row.status == CollectionTaskStatus.FAILED
    assert "retry for the missing targets scheduled at" in (row.error or "")

    # The follow-up publish is armed past the named wait.
    followups = await _pipeline_publish_followups(db, pipeline_id)
    assert len(followups) == 1
    followup = followups[0]
    assert followup.run_after is not None
    earliest = datetime.now(timezone.utc) + timedelta(seconds=2)
    assert followup.run_after >= earliest - timedelta(seconds=1)

    # Before the deadline the dispatcher has nothing ready to claim.
    claimed = await db.repos.tasks.claim_next_due_generic_task(
        datetime.now(timezone.utc), ["content_publish"]
    )
    assert claimed is None

    # After the deadline the batch delivers exactly the missing edition.
    pool.healed = True
    claimed = await db.repos.tasks.claim_next_due_generic_task(
        datetime.now(timezone.utc) + timedelta(seconds=30), ["content_publish"]
    )
    assert claimed is not None and claimed.id == followup.id
    await ContentTaskHandler(_context(db, pool)).handle_content_publish(claimed)

    publish_row = await db.repos.tasks.get_collection_task(followup.id)
    assert publish_row is not None
    assert publish_row.status == CollectionTaskStatus.COMPLETED


@pytest.mark.aiosqlite_serial
async def test_a_failure_that_names_no_wait_arms_no_retry(db):
    """Wait-less failures (no client, unresolvable dialog) keep the old
    behavior: the task fails and nothing is armed — the retry decision is an
    operator's, not a blind timer (#2057 scope)."""
    pool = FakeClientPool(should_succeed=False)
    pipeline_id = await _add_two_target_pipeline(db)
    task_id = await db.repos.tasks.create_generic_task_if_inactive(
        CollectionTaskType.CONTENT_GENERATE,
        payload=ContentGenerateTaskPayload(pipeline_id=pipeline_id),
    )
    assert task_id is not None
    await db.repos.tasks.update_collection_task(task_id, CollectionTaskStatus.RUNNING)
    task = await db.repos.tasks.get_collection_task(task_id)
    assert task is not None

    with patch(
        "tg_agent.services.task_handlers.content.build_content_generation_service",
        AsyncMock(return_value=_InstantGenerationService(db)),
    ):
        await ContentTaskHandler(_context(db, pool)).handle(task)

    row = await db.repos.tasks.get_collection_task(task_id)
    assert row is not None
    assert row.status == CollectionTaskStatus.FAILED
    assert "retry for the missing targets" not in (row.error or "")
    assert await _pipeline_publish_followups(db, pipeline_id) == []
