"""DRAFT_NOTIFY (#2061): the worker task that re-sends a moderation alert a draft lost.

Real ``:memory:`` db, real ``UnifiedDispatcher`` route, ``DraftNotifyTaskHandler``
and ``DraftNotificationService``; the notifier is a double with the real one's
surface — ``notify`` and ``retry_after_sec``.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, MagicMock

import pytest

from tg_agent.database.bundles import PipelineBundle
from tg_agent.models import (
    CollectionTask,
    CollectionTaskStatus,
    CollectionTaskType,
    ContentPipeline,
    PipelinePublishMode,
)
from tg_agent.services.draft_notification_service import DraftNotificationService
from tg_agent.services.unified_dispatcher import HANDLED_TYPES, UnifiedDispatcher

_FAR_AHEAD = datetime.now(timezone.utc) + timedelta(days=1)


def _notifier(*, delivers: bool = True, retry_after_sec: float = 0.0) -> MagicMock:
    """Stand-in Notifier: delivers and records, or refuses and names a wait.

    ``sent`` holds every message that went out; ``retry_after_sec`` is what the
    real one reports after a refusal.
    """
    notifier = MagicMock()
    sent: list[str] = []

    async def _notify(text: str) -> bool:
        if delivers:
            sent.append(text)
        return delivers

    notifier.notify = AsyncMock(side_effect=_notify)
    notifier.retry_after_sec = retry_after_sec
    notifier.sent = sent
    return notifier


async def _pending_draft(db) -> int:
    """A completed MODERATED run that waits for moderation; returns its id."""
    pipeline = ContentPipeline(
        name="Factory",
        prompt_template="x",
        llm_model="fake:model",
        publish_mode=PipelinePublishMode.MODERATED,
        generate_interval_minutes=60,
        ab_num_variants=1,
    )
    pipeline_id = await db.repos.content_pipelines.add(pipeline=pipeline, source_channel_ids=[], targets=[])
    run_id = await db.repos.generation_runs.create_run(pipeline_id, "prompt")
    await db.repos.generation_runs.save_result(run_id, "A draft for moderation", {})
    return run_id


async def _retry_task(db, run_id: int) -> int:
    return await db.repos.tasks.create_generic_task(
        CollectionTaskType.DRAFT_NOTIFY,
        payload={"run_id": run_id},
        idempotency_key=f"draft-notify:{run_id}",
    )


def _dispatcher(db, notifier: MagicMock) -> UnifiedDispatcher:
    return UnifiedDispatcher(
        collector=MagicMock(),
        channel_bundle=MagicMock(),
        tasks_repo=db.repos.tasks,
        pipeline_bundle=PipelineBundle.from_database(db),
        db=db,
        notifier=notifier,
    )


async def _claim(db) -> CollectionTask | None:
    """Claim the next due task exactly as the dispatcher loop does."""
    return await db.repos.tasks.claim_next_due_generic_task(_FAR_AHEAD, HANDLED_TYPES)


async def _stored_task(db, task_id: int) -> CollectionTask:
    task = await db.repos.tasks.get_collection_task(task_id)
    assert task is not None
    return task


async def _count_tasks(db, column: str, value: object) -> int:
    cur = await db.execute(f"SELECT COUNT(*) AS n FROM collection_tasks WHERE {column} = ?", (value,))
    return (await cur.fetchone())["n"]


async def test_retry_task_sends_the_alert_of_the_same_draft_once(db):
    run_id = await _pending_draft(db)
    task_id = await _retry_task(db, run_id)
    notifier = _notifier()
    dispatcher = _dispatcher(db, notifier)

    claimed = await _claim(db)
    assert claimed is not None and claimed.id == task_id
    await dispatcher._dispatch(claimed)

    assert (await _stored_task(db, task_id)).status == CollectionTaskStatus.COMPLETED
    assert len(notifier.sent) == 1
    assert f"#{run_id}" in notifier.sent[0]
    assert "A draft for moderation" in notifier.sent[0]
    # Nothing is left to run: a second sweep sends nothing more.
    assert await _claim(db) is None
    assert len(notifier.sent) == 1


async def test_retry_task_is_moved_ahead_when_the_alert_does_not_go_out_again(db):
    run_id = await _pending_draft(db)
    task_id = await _retry_task(db, run_id)
    notifier = _notifier(delivers=False, retry_after_sec=300.0)
    before = datetime.now(timezone.utc)
    dispatcher = _dispatcher(db, notifier)

    claimed = await _claim(db)
    assert claimed is not None
    await dispatcher._dispatch(claimed)

    task = await _stored_task(db, task_id)
    assert task.status == CollectionTaskStatus.PENDING
    # Due after the wait the notifier named, not before.
    assert task.run_after is not None and task.run_after >= before + timedelta(seconds=305)
    assert notifier.sent == []
    assert await _count_tasks(db, "idempotency_key", f"draft-notify:{run_id}") == 1


@pytest.mark.parametrize("decision", ["approved", "rejected"])
async def test_nothing_is_sent_once_the_draft_left_moderation(db, decision):
    run_id = await _pending_draft(db)
    task_id = await _retry_task(db, run_id)
    notifier = _notifier()
    await db.repos.generation_runs.set_moderation_status(run_id, decision, origin="human", actor="test")

    claimed = await _claim(db)
    assert claimed is not None
    await _dispatcher(db, notifier)._dispatch(claimed)

    task = await _stored_task(db, task_id)
    assert task.status == CollectionTaskStatus.COMPLETED
    assert notifier.sent == []
    assert task.note is not None and "no longer" in task.note


async def test_nothing_is_sent_once_the_pipeline_left_moderated_mode(db):
    """The pipeline switched to AUTO while its draft's alert waited: nothing is
    owed, and the claimed task is settled — it must not stay running for good."""
    run_id = await _pending_draft(db)
    task_id = await _retry_task(db, run_id)
    notifier = _notifier()
    run = await db.repos.generation_runs.get(run_id)
    assert run is not None and run.pipeline_id is not None
    pipeline = await db.repos.content_pipelines.get_by_id(run.pipeline_id)
    assert pipeline is not None
    await db.repos.content_pipelines.update(
        run.pipeline_id,
        pipeline.model_copy(update={"publish_mode": PipelinePublishMode.AUTO}),
        source_channel_ids=[],
        targets=[],
    )

    claimed = await _claim(db)
    assert claimed is not None
    await _dispatcher(db, notifier)._dispatch(claimed)

    task = await _stored_task(db, task_id)
    assert task.status == CollectionTaskStatus.COMPLETED
    assert task.note is not None and "no longer" in task.note
    assert notifier.sent == []
    assert await _claim(db) is None


async def test_a_draft_that_is_gone_is_not_alerted(db):
    run_id = await _pending_draft(db)
    task_id = await _retry_task(db, run_id)
    notifier = _notifier()
    await db.execute_write("DELETE FROM generation_runs WHERE id = ?", (run_id,))

    claimed = await _claim(db)
    assert claimed is not None
    await _dispatcher(db, notifier)._dispatch(claimed)

    assert (await _stored_task(db, task_id)).status == CollectionTaskStatus.COMPLETED
    assert notifier.sent == []


@pytest.mark.parametrize("payload", [None, {"pipeline_id": 3}, {"run_id": "seven"}])
async def test_payload_without_a_run_id_fails_the_task(db, payload):
    task_id = await db.repos.tasks.create_generic_task(CollectionTaskType.DRAFT_NOTIFY, payload=payload)
    notifier = _notifier()

    claimed = await _claim(db)
    assert claimed is not None
    await _dispatcher(db, notifier)._dispatch(claimed)

    task = await _stored_task(db, task_id)
    assert task.status == CollectionTaskStatus.FAILED
    assert task.error == "Invalid DRAFT_NOTIFY payload"
    assert notifier.sent == []


async def test_one_retry_task_is_kept_per_draft(db):
    """Two lost alerts for one draft — one task, so the retry can never send twice."""
    run_id = await _pending_draft(db)
    pipeline = ContentPipeline(
        name="Factory",
        prompt_template="x",
        llm_model="fake:model",
        generate_interval_minutes=60,
        ab_num_variants=1,
    )
    service = DraftNotificationService(db, _notifier(delivers=False))
    run = await db.repos.generation_runs.get(run_id)
    assert run is not None

    assert await service.notify_new_draft(run, pipeline) is False
    assert await service.notify_new_draft(run, pipeline) is False

    assert await _count_tasks(db, "task_type", CollectionTaskType.DRAFT_NOTIFY.value) == 1
