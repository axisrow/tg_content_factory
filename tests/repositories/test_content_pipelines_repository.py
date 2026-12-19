from __future__ import annotations

import logging

import pytest

from tg_agent.database.repositories.content_pipelines import PipelineDeleteRefusedError
from tg_agent.models import ContentPipeline, PipelineTarget


def make_pipeline(**kwargs) -> ContentPipeline:
    defaults = {
        "name": "Digest",
        "prompt_template": "Summarize {source_messages}",
    }
    defaults.update(kwargs)
    return ContentPipeline(**defaults)


async def test_add_and_read_with_relations(content_pipelines_repo):
    pipeline_id = await content_pipelines_repo.add(
        make_pipeline(),
        [1001, 1002],
        [
            PipelineTarget(
                pipeline_id=0,
                phone="+100",
                dialog_id=77,
                title="Target A",
                dialog_type="channel",
            ),
            PipelineTarget(
                pipeline_id=0,
                phone="+100",
                dialog_id=88,
                title="Target B",
                dialog_type="group",
            ),
        ],
    )

    pipeline = await content_pipelines_repo.get_by_id(pipeline_id)
    assert pipeline is not None
    assert pipeline.name == "Digest"

    sources = await content_pipelines_repo.list_sources(pipeline_id)
    targets = await content_pipelines_repo.list_targets(pipeline_id)
    assert [source.channel_id for source in sources] == [1001, 1002]
    assert [(target.phone, target.dialog_id) for target in targets] == [("+100", 77), ("+100", 88)]


async def test_update_replaces_sources_and_targets(content_pipelines_repo):
    pipeline_id = await content_pipelines_repo.add(
        make_pipeline(),
        [1001],
        [
            PipelineTarget(
                pipeline_id=0,
                phone="+100",
                dialog_id=77,
                title="Target A",
                dialog_type="channel",
            )
        ],
    )

    ok = await content_pipelines_repo.update(
        pipeline_id,
        make_pipeline(name="Updated", generate_interval_minutes=15),
        [1002],
        [
            PipelineTarget(
                pipeline_id=0,
                phone="+200",
                dialog_id=99,
                title="Target B",
                dialog_type="group",
            )
        ],
    )

    assert ok is True
    pipeline = await content_pipelines_repo.get_by_id(pipeline_id)
    assert pipeline is not None
    assert pipeline.name == "Updated"
    assert pipeline.generate_interval_minutes == 15
    assert [source.channel_id for source in await content_pipelines_repo.list_sources(pipeline_id)] == [1002]
    targets = await content_pipelines_repo.list_targets(pipeline_id)
    assert [(target.phone, target.dialog_id) for target in targets] == [("+200", 99)]


async def test_delete_cascades_relations(content_pipelines_repo):
    pipeline_id = await content_pipelines_repo.add(
        make_pipeline(),
        [1001],
        [
            PipelineTarget(
                pipeline_id=0,
                phone="+100",
                dialog_id=77,
                title="Target A",
                dialog_type="channel",
            )
        ],
    )

    await content_pipelines_repo.delete(pipeline_id)

    assert await content_pipelines_repo.get_by_id(pipeline_id) is None
    assert await content_pipelines_repo.list_sources(pipeline_id) == []
    assert await content_pipelines_repo.list_targets(pipeline_id) == []


async def test_malformed_pipeline_json_logs_and_falls_back(content_pipelines_repo, db, caplog):
    """A malformed pipeline_json must log a warning, not silently fall back to RAG (#676)."""
    pipeline_id = await content_pipelines_repo.add(make_pipeline(), [1001], [])

    # Corrupt the stored graph so PipelineGraph.from_json() raises.
    await db.execute_write(
        "UPDATE content_pipelines SET pipeline_json = ? WHERE id = ?",
        ("{not valid json", pipeline_id),
    )

    with caplog.at_level(logging.WARNING, logger="tg_agent.database.repositories.content_pipelines"):
        pipeline = await content_pipelines_repo.get_by_id(pipeline_id)

    # Graceful fallback is preserved (graph is None -> legacy RAG)...
    assert pipeline is not None
    assert pipeline.pipeline_json is None
    # ...but the misconfiguration is now visible in the logs.
    assert any(
        "failed to deserialize pipeline_json" in rec.message and str(pipeline_id) in rec.message
        for rec in caplog.records
    )


async def test_ab_fields_default_when_omitted(content_pipelines_repo):
    """A pipeline added without A/B config round-trips to the off defaults (#1068)."""
    pipeline_id = await content_pipelines_repo.add(make_pipeline(), [1001], [])

    pipeline = await content_pipelines_repo.get_by_id(pipeline_id)
    assert pipeline is not None
    assert pipeline.ab_num_variants == 1
    assert pipeline.ab_auto_select is False


async def test_ab_fields_persist_through_add_and_read(content_pipelines_repo):
    """add() must persist ab_num_variants/ab_auto_select and _to_pipeline read them back (#1068)."""
    pipeline_id = await content_pipelines_repo.add(
        make_pipeline(ab_num_variants=4, ab_auto_select=True),
        [1001],
        [],
    )

    pipeline = await content_pipelines_repo.get_by_id(pipeline_id)
    assert pipeline is not None
    assert pipeline.ab_num_variants == 4
    assert pipeline.ab_auto_select is True


async def test_ab_fields_persist_through_update(content_pipelines_repo):
    """update() must overwrite ab_num_variants/ab_auto_select (#1068)."""
    pipeline_id = await content_pipelines_repo.add(make_pipeline(), [1001], [])

    ok = await content_pipelines_repo.update(
        pipeline_id,
        make_pipeline(name="Digest", ab_num_variants=5, ab_auto_select=True),
        [1001],
        [],
    )

    assert ok is True
    pipeline = await content_pipelines_repo.get_by_id(pipeline_id)
    assert pipeline is not None
    assert pipeline.ab_num_variants == 5
    assert pipeline.ab_auto_select is True


async def test_delete_removes_the_runs_the_action_log_and_the_tasks_of_the_pipeline(content_pipelines_repo, db):
    """#2350: runs, action log and queued tasks go with the pipeline, in the delete's own transaction."""
    from datetime import datetime, timezone

    from tg_agent.models import (
        CollectionTaskStatus,
        CollectionTaskType,
        ContentGenerateTaskPayload,
        ContentPublishTaskPayload,
        PipelineRunTaskPayload,
    )

    pipeline_id = await content_pipelines_repo.add(make_pipeline(), [1001], [])
    other_id = await content_pipelines_repo.add(make_pipeline(name="Other"), [1002], [])
    runs = db.repos.generation_runs
    draft_run = await runs.create_run(pipeline_id, "draft")
    sent_run = await runs.create_run(pipeline_id, "sent")
    other_run = await runs.create_run(other_id, "kept")
    action_log = db.repos.pipeline_action_log
    await action_log.log_action(pipeline_id, "react_0", "react", 1001, 7)
    await action_log.log_action(other_id, "react_0", "react", 1001, 7)

    tasks = db.repos.tasks
    queued = await tasks.create_generic_task(
        CollectionTaskType.PIPELINE_RUN, payload=PipelineRunTaskPayload(pipeline_id=pipeline_id)
    )
    claimed = await tasks.create_generic_task(
        CollectionTaskType.CONTENT_GENERATE, payload=ContentGenerateTaskPayload(pipeline_id=pipeline_id)
    )
    batch = await tasks.create_generic_task(
        CollectionTaskType.CONTENT_PUBLISH, payload=ContentPublishTaskPayload(pipeline_id=pipeline_id)
    )
    alert = await tasks.create_generic_task(
        CollectionTaskType.DRAFT_NOTIFY, payload={"run_id": draft_run}
    )
    # Not the pipeline's: another pipeline's alert, a batch for every pipeline, a finished task.
    other_alert = await tasks.create_generic_task(
        CollectionTaskType.DRAFT_NOTIFY, payload={"run_id": other_run}
    )
    every_batch = await tasks.create_generic_task(
        CollectionTaskType.CONTENT_PUBLISH, payload=ContentPublishTaskPayload()
    )
    finished = await tasks.create_generic_task(
        CollectionTaskType.PIPELINE_RUN, payload=PipelineRunTaskPayload(pipeline_id=pipeline_id)
    )
    await tasks.update_collection_task(finished, CollectionTaskStatus.COMPLETED)
    now = datetime.now(timezone.utc)
    # The worker holds the generation task while the delete lands.
    assert (await tasks.claim_next_due_generic_task(now, [CollectionTaskType.CONTENT_GENERATE.value])).id == claimed

    assert await content_pipelines_repo.delete(pipeline_id) is True

    assert await content_pipelines_repo.get_by_id(pipeline_id) is None
    assert await runs.get(draft_run) is None
    assert await runs.get(sent_run) is None
    assert await runs.get(other_run) is not None
    assert await action_log.processed_message_ids(pipeline_id, "react_0", "react") == set()
    assert await action_log.processed_message_ids(other_id, "react_0", "react") == {(1001, 7)}

    async def state(task_id: int) -> tuple[CollectionTaskStatus, str | None]:
        task = await tasks.get_collection_task(task_id)
        assert task is not None
        return task.status, task.note

    for task_id in (queued, claimed, batch, alert):
        status, note = await state(task_id)
        assert status == CollectionTaskStatus.CANCELLED
        assert note is not None and f"Pipeline id={pipeline_id} deleted" in note
    assert (await state(other_alert))[0] == CollectionTaskStatus.PENDING
    assert (await state(every_batch))[0] == CollectionTaskStatus.PENDING
    assert (await state(finished))[0] == CollectionTaskStatus.COMPLETED
    # The worker's queue hands out nothing of the pipeline — what is left to claim is
    # the every-pipeline batch alone — and the handler that held the claimed task
    # cannot write its verdict over the cancellation (#633).
    pipeline_types = [
        CollectionTaskType.PIPELINE_RUN.value,
        CollectionTaskType.CONTENT_GENERATE.value,
        CollectionTaskType.CONTENT_PUBLISH.value,
    ]
    claimed_next = []
    while (task := await tasks.claim_next_due_generic_task(now, pipeline_types)) is not None:
        claimed_next.append(task.id)
    assert claimed_next == [every_batch]
    assert (
        await tasks.update_collection_task(
            claimed, CollectionTaskStatus.COMPLETED, note=f"Pipeline id={pipeline_id} not found"
        )
        == 0
    )
    assert (await state(claimed))[0] == CollectionTaskStatus.CANCELLED


async def test_delete_of_a_missing_pipeline_is_false(content_pipelines_repo):
    assert await content_pipelines_repo.delete(1900000107) is False


async def test_delete_is_refused_while_one_of_its_runs_is_publishing(content_pipelines_repo, db):
    """#2350: a claimed run's send may already be out — the delete waits for its delivery record."""
    from tg_agent.models import CollectionTaskStatus, CollectionTaskType, PipelineRunTaskPayload
    from tg_agent.utils.errors import error_text

    pipeline_id = await content_pipelines_repo.add(make_pipeline(), [1001], [])
    runs = db.repos.generation_runs
    claimed_run = await runs.create_run(pipeline_id, "draft")
    assert await runs.set_moderation_status(claimed_run, "approved") == 1
    assert await runs.claim_for_publish(claimed_run, "approved") is True
    queued = await db.repos.tasks.create_generic_task(
        CollectionTaskType.PIPELINE_RUN, payload=PipelineRunTaskPayload(pipeline_id=pipeline_id)
    )

    with pytest.raises(PipelineDeleteRefusedError) as excinfo:
        await content_pipelines_repo.delete(pipeline_id)

    assert excinfo.value.pipeline_id == pipeline_id
    assert excinfo.value.run_id == claimed_run
    assert f"run id={claimed_run}" in error_text(excinfo.value)
    # Nothing moved: the pipeline, its claimed run and its queued task are as they were.
    assert await content_pipelines_repo.get_by_id(pipeline_id) is not None
    run = await runs.get(claimed_run)
    assert run is not None and run.moderation_status == "publishing"
    task = await db.repos.tasks.get_collection_task(queued)
    assert task is not None and task.status == CollectionTaskStatus.PENDING
