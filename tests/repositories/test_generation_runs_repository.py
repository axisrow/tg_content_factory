"""Tests for GenerationRunsRepository (#633 bug #26)."""

from __future__ import annotations

import pytest


@pytest.mark.anyio
async def test_set_image_url_updates_row_and_timestamp(db):
    repo = db.repos.generation_runs
    run_id = await repo.create_run(42, "prompt-template")

    before = await repo.get(run_id)
    assert before is not None
    assert before.image_url is None
    assert before.updated_at is None

    await repo.set_image_url(run_id, "https://example.com/pic.png")

    after = await repo.get(run_id)
    assert after is not None
    assert after.image_url == "https://example.com/pic.png"
    # set_image_url must bump updated_at like the other setters.
    assert after.updated_at is not None


@pytest.mark.anyio
async def test_orphaned_names_a_run_whose_pipeline_is_gone(db):
    """#2350: a run naming a pipeline that no longer exists is an orphan; one without a pipeline is not."""
    from tg_agent.models import ContentPipeline

    pipeline_id = await db.repos.content_pipelines.add(
        ContentPipeline(name="Digest", prompt_template="Summarize {source_messages}"), [], []
    )
    repo = db.repos.generation_runs
    kept = await repo.create_run(pipeline_id, "kept")
    orphan = await repo.create_run(1900000107, "pipeline deleted before the fix")
    loose = await repo.create_run(None, "a one-off generation")

    kept_run = await repo.get(kept)
    orphan_run = await repo.get(orphan)
    loose_run = await repo.get(loose)
    assert kept_run is not None and orphan_run is not None and loose_run is not None
    assert await repo.orphaned(kept_run) is False
    assert await repo.orphaned(orphan_run) is True
    assert await repo.orphaned(loose_run) is False


@pytest.mark.anyio
async def test_pending_moderation_leaves_out_orphaned_runs(db):
    """#2350: an orphan can be neither approved nor published, so it is in no moderation queue."""
    from tg_agent.models import ContentPipeline

    pipeline_id = await db.repos.content_pipelines.add(
        ContentPipeline(name="Digest", prompt_template="Summarize {source_messages}"), [], []
    )
    gone = 1900000107
    repo = db.repos.generation_runs
    draft = await repo.create_run(pipeline_id, "draft")
    cleared = await repo.create_run(pipeline_id, "cleared")
    assert await repo.set_moderation_status(cleared, "approved") == 1
    orphan_draft = await repo.create_run(gone, "leftover")
    orphan_cleared = await repo.create_run(gone, "leftover too")
    assert await repo.set_moderation_status(orphan_cleared, "approved") == 1
    loose = await repo.create_run(None, "a one-off generation")

    listed = [run.id for run in await repo.list_pending_moderation()]
    assert set(listed) == {draft, cleared, loose}
    assert orphan_draft not in listed and orphan_cleared not in listed
    assert await repo.list_pending_moderation(gone) == []
    assert {run.id for run in await repo.list_pending_moderation(pipeline_id)} == {draft, cleared}
