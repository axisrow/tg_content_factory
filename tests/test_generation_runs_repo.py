import asyncio
import os
from contextlib import contextmanager

import pytest

from tg_agent.utils.process_identity import process_start_identity


@contextmanager
def _patched(obj, attr, value):
    """Temporarily swap an attribute, restoring it on exit."""
    original = getattr(obj, attr)
    setattr(obj, attr, value)
    try:
        yield
    finally:
        setattr(obj, attr, original)


@pytest.mark.anyio
async def test_set_moderation_status_bulk_applies_all(db):
    """set_moderation_status_bulk flips every id in one call (issue #1041)."""
    repo = db.repos.generation_runs
    ids = [await repo.create_run(7, f"p-{i}") for i in range(3)]

    await repo.set_moderation_status_bulk(ids, "approved")

    for run_id in ids:
        run = await repo.get(run_id)
        assert run is not None
        assert run.moderation_status == "approved"


@pytest.mark.anyio
async def test_set_moderation_status_bulk_empty_is_noop(db):
    """An empty id list must not open a transaction or raise (issue #1041)."""
    repo = db.repos.generation_runs
    await repo.set_moderation_status_bulk([], "approved")


@pytest.mark.anyio
async def test_set_moderation_status_bulk_rolls_back_on_midbatch_failure(db):
    """RED→GREEN (#1041): a mid-batch failure leaves NO id half-applied.

    The pre-fix bulk tool looped one autocommit ``set_moderation_status`` per
    id, so a crash after committing ids 1..N-1 left those approved with no way
    back. The atomic version wraps the whole batch in one ``BEGIN IMMEDIATE``;
    we prove the rollback is real by letting the first row's UPDATE apply for
    real and then raising on the second — the committed DB must still show
    every run as ``pending``.
    """
    repo = db.repos.generation_runs
    ids = [await repo.create_run(7, f"p-{i}") for i in range(3)]

    conn = db.db
    assert conn is not None
    real_execute = conn.execute
    updates = 0

    async def exploding_execute(sql, *args, **kwargs):
        nonlocal updates
        if sql.startswith("UPDATE generation_runs SET moderation_status"):
            updates += 1
            # Apply the first row for real, then blow up mid-batch — exactly the
            # window where the old per-id loop would have left a partial commit.
            if updates == 2:
                raise RuntimeError("simulated mid-batch crash")
        return await real_execute(sql, *args, **kwargs)

    with pytest.raises(RuntimeError, match="mid-batch"):
        with _patched(conn, "execute", exploding_execute):
            await repo.set_moderation_status_bulk(ids, "approved")
    assert updates == 2

    # The transaction must have rolled the first (real) write back.
    for run_id in ids:
        run = await repo.get(run_id)
        assert run is not None
        assert run.moderation_status == "pending"


@pytest.mark.anyio
async def test_generation_runs_repo(db):
    repo = db.repos.generation_runs
    run_id = await repo.create_run(42, "prompt-template")
    assert run_id > 0
    run = await repo.get(run_id)
    assert run is not None
    assert run.pipeline_id == 42
    assert run.status == "pending"

    await repo.set_status(run_id, "running")
    run = await repo.get(run_id)
    assert run.status == "running"

    await repo.save_result(run_id, "generated content", {"citations": []})
    run = await repo.get(run_id)
    assert run.status == "completed"
    assert run.generated_text == "generated content"

    rows = await repo.list_by_pipeline(42)
    assert any(r.id == run_id for r in rows)


@pytest.mark.anyio
async def test_generation_runs_repo_hydrates_moderation_fields(db):
    repo = db.repos.generation_runs
    run_id = await repo.create_run(42, "prompt-template")

    await repo.set_status(run_id, "completed")
    await repo.set_moderation_status(run_id, "approved")
    await repo.set_published_at(run_id)

    run = await repo.get(run_id)
    assert run is not None
    assert run.moderation_status == "published"
    assert run.published_at is not None

    rows = await repo.list_by_pipeline(42)
    assert rows[0].moderation_status == "published"
    assert rows[0].published_at is not None


@pytest.mark.anyio
async def test_list_by_pipeline_filters_status_before_offset(db):
    repo = db.repos.generation_runs
    failed_ids: list[int] = []
    for idx in range(5):
        completed_id = await repo.create_run(42, f"completed-{idx}")
        await repo.save_result(completed_id, "done", {})
        failed_id = await repo.create_run(42, f"failed-{idx}")
        await repo.set_status(failed_id, "failed")
        failed_ids.append(failed_id)

    rows = await repo.list_by_pipeline(42, limit=2, offset=1, status="failed")

    assert [run.id for run in rows] == list(reversed(failed_ids))[1:3]


@pytest.mark.anyio
async def test_list_by_pipeline_can_filter_moderation_status(db):
    repo = db.repos.generation_runs
    run_id = await repo.create_run(42, "approved-prompt")
    await repo.set_moderation_status(run_id, "approved")

    rows = await repo.list_by_pipeline(42, moderation_status="approved")

    assert [run.id for run in rows] == [run_id]


async def _seed_pipeline_row(db, pipeline_id: int) -> None:
    """A run is in the moderation queue only while its pipeline exists (#2350)."""
    await db.execute_write(
        "INSERT INTO content_pipelines (id, name, prompt_template) VALUES (?, 'Digest', 'Summarize')",
        (pipeline_id,),
    )


@pytest.mark.anyio
async def test_list_pending_moderation_returns_runs(db):
    await _seed_pipeline_row(db, 42)
    repo = db.repos.generation_runs
    pending_id = await repo.create_run(42, "pending-prompt")
    approved_id = await repo.create_run(42, "approved-prompt")

    await repo.set_moderation_status(approved_id, "approved")

    pending = await repo.list_pending_moderation(42)

    ids = [run.id for run in pending]
    assert approved_id in ids
    assert pending_id in ids
    statuses = {run.id: run.moderation_status for run in pending}
    assert statuses[pending_id] == "pending"
    assert statuses[approved_id] == "approved"


@pytest.mark.anyio
async def test_list_pending_moderation_created_at_asc_orders_before_limit(db):
    """order="created_at_asc" sorts the FULL queue before LIMIT (issue #1619).

    A small page must start at the oldest created_at, not at the newest ids:
    ties on created_at break by id ASC so the order is deterministic.
    """
    await _seed_pipeline_row(db, 42)
    repo = db.repos.generation_runs
    for i in range(1, 7):
        run_id = await repo.create_run(42, f"draft-{i}")
        await db.execute_write(
            "UPDATE generation_runs SET created_at = ? WHERE id = ?",
            (f"2026-10-19 {i:02}:00:00", run_id),
        )

    rows = await repo.list_pending_moderation(42, limit=2, order="created_at_asc")

    assert [run.id for run in rows] == [1, 2]

    # Default order (moderation queue) stays newest-first.
    newest = await repo.list_pending_moderation(42, limit=2)
    assert [run.id for run in newest] == [6, 5]


@pytest.mark.anyio
async def test_list_pending_moderation_rejects_unknown_order(db):
    """An unknown order string must fail loudly, not silently re-sort (#1619 review)."""
    repo = db.repos.generation_runs
    with pytest.raises(ValueError, match="Invalid order"):
        await repo.list_pending_moderation(42, order="createdAtAsc")


@pytest.mark.anyio
async def test_set_moderation_status_cannot_flip_terminal_publish_states(db):
    """Moderation decisions must not flip publishing/published runs (issue 1234)."""
    repo = db.repos.generation_runs
    published_id = await repo.create_run(42, "published-prompt")
    await repo.set_moderation_status(published_id, "approved")
    assert await repo.claim_for_publish(published_id, "approved") is True
    await repo.set_published_at(published_id)

    await repo.set_moderation_status(published_id, "approved")
    assert (await repo.get(published_id)).moderation_status == "published"

    publishing_id = await repo.create_run(42, "publishing-prompt")
    await repo.set_moderation_status(publishing_id, "approved")
    assert await repo.claim_for_publish(publishing_id, "approved") is True

    await repo.set_moderation_status(publishing_id, "rejected")
    assert (await repo.get(publishing_id)).moderation_status == "publishing"


@pytest.mark.anyio
async def test_set_moderation_status_bulk_cannot_flip_terminal_publish_states(db):
    """Bulk decisions carry the same terminal-state guard (issue 1234)."""
    repo = db.repos.generation_runs
    run_id = await repo.create_run(42, "published-prompt")
    await repo.set_moderation_status(run_id, "approved")
    assert await repo.claim_for_publish(run_id, "approved") is True
    await repo.set_published_at(run_id)

    await repo.set_moderation_status_bulk([run_id], "rejected")

    assert (await repo.get(run_id)).moderation_status == "published"


@pytest.mark.anyio
async def test_set_moderation_status_allows_redecision_from_approved(db):
    """Non-terminal re-decisions stay allowed: approved -> rejected (issue 1234)."""
    repo = db.repos.generation_runs
    run_id = await repo.create_run(42, "redecision-prompt")
    await repo.set_moderation_status(run_id, "approved")

    await repo.set_moderation_status(run_id, "rejected")

    assert (await repo.get(run_id)).moderation_status == "rejected"


@pytest.mark.anyio
async def test_generation_runs_repo_hydrates_quality_fields(db):
    repo = db.repos.generation_runs
    run_id = await repo.create_run(42, "quality-prompt")

    await repo.set_quality_score(run_id, 0.82, ["too long", "weak ending"])

    run = await repo.get(run_id)
    assert run is not None
    assert run.quality_score == 0.82
    assert run.quality_issues == ["too long", "weak ending"]

    rows = await repo.list_by_pipeline(42)
    assert rows[0].quality_score == 0.82
    assert rows[0].quality_issues == ["too long", "weak ending"]


@pytest.mark.anyio
async def test_find_orphan_image_reuses_failed_paid_image(db):
    """A failed run that already paid for an image exposes it for reuse (#1117).

    The paid image POST happens before the fallible post-image steps, so a run
    can fail with a persisted (already-billed) image_url. A retry must reuse it
    instead of re-billing the provider. The lookup returns (source_run_id, url).
    """
    repo = db.repos.generation_runs
    run_id = await repo.create_run(42, "prompt")
    await repo.set_image_url(run_id, "https://img.example/paid.png")
    await repo.set_status(run_id, "failed")

    found = await repo.find_orphan_image(42)
    assert found == (run_id, "https://img.example/paid.png")


@pytest.mark.anyio
async def test_find_orphan_image_ignores_published_image(db):
    """A published run's image was already delivered, so it is NOT reusable (#1117).

    A fresh scheduled run is a fresh post and must render its own image; reusing
    a published image would silently repeat the previous post's picture. (A
    published run is 'completed', not 'failed', so the status filter already
    excludes it — this guards that invariant explicitly.)
    """
    repo = db.repos.generation_runs
    run_id = await repo.create_run(42, "prompt")
    await repo.set_image_url(run_id, "https://img.example/published.png")
    await repo.set_moderation_status(run_id, "approved")
    await repo.set_published_at(run_id)  # -> moderation_status='published'

    found = await repo.find_orphan_image(42)
    assert found is None


@pytest.mark.anyio
async def test_find_orphan_image_ignores_completed_unpublished_image(db):
    """A completed-but-unpublished run's image belongs to THAT post (#1117).

    This is the load-bearing edge case: a run can finish generation
    successfully (status='completed') with an image, then sit awaiting
    moderation/publish (moderation_status 'pending'/'approved', not yet
    'published'). That image is a legitimate in-flight post's picture — the next
    scheduled run must NOT reuse it (that would make every fresh post inherit the
    previous post's image). Only 'failed' runs leak a stranded-after-billing
    image, so reuse is scoped to status='failed', not merely "not published".
    """
    repo = db.repos.generation_runs
    run_id = await repo.create_run(42, "prompt")
    await repo.save_result(run_id, "text", {})  # -> status='completed'
    await repo.set_image_url(run_id, "https://img.example/inflight.png")
    await repo.set_moderation_status(run_id, "pending")

    found = await repo.find_orphan_image(42)
    assert found is None


@pytest.mark.anyio
async def test_find_orphan_image_excludes_self_and_prefers_latest(db):
    """exclude_run_id skips the in-flight run; newest reusable image wins (#1117)."""
    repo = db.repos.generation_runs

    old_id = await repo.create_run(42, "old")
    await repo.set_image_url(old_id, "https://img.example/old.png")
    await repo.set_status(old_id, "failed")

    newer_id = await repo.create_run(42, "newer")
    await repo.set_image_url(newer_id, "https://img.example/newer.png")
    await repo.set_status(newer_id, "failed")

    # The in-flight retry run, which has no image yet.
    current_id = await repo.create_run(42, "current")

    found = await repo.find_orphan_image(42, exclude_run_id=current_id)
    assert found == (newer_id, "https://img.example/newer.png")

    # Excluding the newest reusable run falls back to the older one.
    found_old = await repo.find_orphan_image(42, exclude_run_id=newer_id)
    assert found_old == (old_id, "https://img.example/old.png")


@pytest.mark.anyio
async def test_find_orphan_image_scoped_to_pipeline(db):
    """A paid image from another pipeline must never be reused (#1117)."""
    repo = db.repos.generation_runs
    other_id = await repo.create_run(99, "other-pipeline")
    await repo.set_image_url(other_id, "https://img.example/other.png")
    await repo.set_status(other_id, "failed")

    found = await repo.find_orphan_image(42)
    assert found is None


@pytest.mark.anyio
async def test_find_orphan_image_none_without_image(db):
    """A failed run without any image yields nothing to reuse (#1117)."""
    repo = db.repos.generation_runs
    run_id = await repo.create_run(42, "no-image")
    await repo.set_status(run_id, "failed")

    found = await repo.find_orphan_image(42)
    assert found is None


@pytest.mark.anyio
async def test_claim_orphan_image_transfers_and_consumes(db):
    """claim_orphan_image moves the image to the retry AND clears the source (#1117).

    Consuming the source is what bounds reuse to once: after the claim, the failed
    source no longer matches find_orphan_image, so a later scheduled run cannot
    re-inherit the same stale image (review: Codex, Claude).
    """
    repo = db.repos.generation_runs

    source_id = await repo.create_run(42, "failed-with-image")
    await repo.set_image_url(source_id, "https://img.example/paid.png")
    await repo.set_status(source_id, "failed")

    target_id = await repo.create_run(42, "retry")

    await repo.claim_orphan_image(source_id, target_id, "https://img.example/paid.png")

    # The retry now owns the image.
    target = await repo.get(target_id)
    assert target is not None
    assert target.image_url == "https://img.example/paid.png"

    # The source has been consumed — image_url cleared.
    source = await repo.get(source_id)
    assert source is not None
    assert source.image_url is None

    # And it no longer surfaces as an orphan for a future run.
    assert await repo.find_orphan_image(42) is None


@pytest.mark.anyio
async def test_orphan_image_not_re_inherited_after_successful_retry(db):
    """Regression for indefinite stale reuse (#1117, review: Claude/Codex).

    Run #1 fails after paying for an image. Run #2 (retry) claims+consumes it and
    publishes. Run #3 (the next legitimate scheduled post) must NOT re-inherit
    run #1's image — the orphan was consumed exactly once.
    """
    repo = db.repos.generation_runs

    # Run #1: failed after paying for the image.
    run1 = await repo.create_run(42, "run1")
    await repo.set_image_url(run1, "https://img.example/paid.png")
    await repo.set_status(run1, "failed")

    # Run #2: retry claims the orphan, succeeds, publishes.
    run2 = await repo.create_run(42, "run2")
    orphan = await repo.find_orphan_image(42, exclude_run_id=run2)
    assert orphan == (run1, "https://img.example/paid.png")
    await repo.claim_orphan_image(orphan[0], run2, orphan[1])
    await repo.save_result(run2, "text", {})
    await repo.set_moderation_status(run2, "approved")
    await repo.set_published_at(run2)

    # Run #3: next scheduled post — no orphan left to inherit.
    run3 = await repo.create_run(42, "run3")
    assert await repo.find_orphan_image(42, exclude_run_id=run3) is None


@pytest.mark.anyio
async def test_generation_runs_repo_hydrates_variant_fields(db):
    repo = db.repos.generation_runs
    run_id = await repo.create_run(42, "variant-prompt")

    await repo.save_result(run_id, "base")
    await repo.set_variants(run_id, ["base", "variant 2"])
    assert await repo.select_variant(run_id, 1, "variant 2") is True

    run = await repo.get(run_id)
    assert run is not None
    assert run.variants == ["base", "variant 2"]
    assert run.selected_variant == 1

    rows = await repo.list_by_pipeline(42)
    assert rows[0].variants == ["base", "variant 2"]
    assert rows[0].selected_variant == 1


@pytest.mark.anyio
@pytest.mark.parametrize("moderation_status", ["publishing", "published"])
async def test_select_variant_leaves_a_run_that_is_publishing_or_published(db, moderation_status):
    """#2023: what went out stays what the run shows.

    The guard is the UPDATE's WHERE clause, so the check and the write are one
    statement — a publish that lands between the caller's read and its write
    cannot end with a run whose text differs from the post.
    """
    repo = db.repos.generation_runs
    run_id = await repo.create_run(42, "prompt")
    await repo.save_result(run_id, "text A")
    await repo.set_moderation_status(run_id, "approved")
    if moderation_status == "published":
        await repo.set_published_at(run_id)
    else:
        assert await repo.claim_for_publish(run_id, "approved")

    assert await repo.select_variant(run_id, 1, "text B") is False

    run = await repo.get(run_id)
    assert run is not None
    assert (run.generated_text, run.selected_variant, run.moderation_status) == ("text A", None, moderation_status)


@pytest.mark.anyio
async def test_set_metadata_persists_without_changing_status(db):
    """set_metadata writes the metadata JSON but leaves status/published_at intact (issue #633)."""
    repo = db.repos.generation_runs
    run_id = await repo.create_run(42, "prompt-template")
    await repo.set_moderation_status(run_id, "approved")

    await repo.set_metadata(run_id, {"published_targets": ["+1:-1001"]})

    run = await repo.get(run_id)
    assert run is not None
    assert run.metadata["published_targets"] == ["+1:-1001"]
    # Status and publication state are untouched.
    assert run.moderation_status == "approved"
    assert run.published_at is None


@pytest.mark.anyio
async def test_set_metadata_merges_concurrent_target_progress(db):
    """Independent target-progress writes must not replace each other."""
    repo = db.repos.generation_runs
    run_id = await repo.create_run(42, "prompt-template")

    await asyncio.gather(
        repo.set_metadata(run_id, {"published_targets": ["+1:-1001"]}),
        repo.set_metadata(run_id, {"unconfirmed_targets": ["+2:-1002"]}),
    )

    run = await repo.get(run_id)
    assert run is not None
    assert run.metadata == {
        "published_targets": ["+1:-1001"],
        "unconfirmed_targets": ["+2:-1002"],
    }


@pytest.mark.anyio
async def test_set_metadata_unions_stale_updates_to_same_target_key(db):
    """Stale writers cannot erase a delivery recorded by another publisher."""
    repo = db.repos.generation_runs
    run_id = await repo.create_run(42, "prompt-template")

    await asyncio.gather(
        repo.set_metadata(run_id, {"published_targets": ["+1:-1001"]}),
        repo.set_metadata(run_id, {"published_targets": ["+2:-1002"]}),
    )

    run = await repo.get(run_id)
    assert run is not None
    assert run.metadata["published_targets"] == ["+1:-1001", "+2:-1002"]


@pytest.mark.anyio
async def test_resolve_unconfirmed_target_moves_delivered_target(db):
    repo = db.repos.generation_runs
    run_id = await repo.create_run(42, "prompt-template")
    await repo.set_metadata(run_id, {
        "unconfirmed_targets": ["+1:-1001", "+2:-1002"],
        "published_targets": ["+3:-1003"],
    })

    assert await repo.resolve_unconfirmed_target(run_id, "+1:-1001", delivered=True)
    run = await repo.get(run_id)
    assert run is not None
    assert run.metadata["unconfirmed_targets"] == ["+2:-1002"]
    assert run.metadata["published_targets"] == ["+1:-1001", "+3:-1003"]


@pytest.mark.anyio
async def test_resolve_unconfirmed_target_failed_target_becomes_retryable(db):
    repo = db.repos.generation_runs
    run_id = await repo.create_run(42, "prompt-template")
    await repo.set_metadata(run_id, {"unconfirmed_targets": ["+1:-1001"]})

    assert await repo.resolve_unconfirmed_target(run_id, "+1:-1001", delivered=False)
    assert not await repo.resolve_unconfirmed_target(run_id, "+1:-1001", delivered=False)
    run = await repo.get(run_id)
    assert run is not None
    assert run.metadata["unconfirmed_targets"] == []
    assert "published_targets" not in run.metadata


@pytest.mark.anyio
async def test_publish_claim_allows_only_one_caller(db):
    repo = db.repos.generation_runs
    run_id = await repo.create_run(42, "prompt-template")
    await repo.set_moderation_status(run_id, "approved")

    claims = await asyncio.gather(
        repo.claim_for_publish(run_id, "approved"),
        repo.claim_for_publish(run_id, "approved"),
    )

    assert sorted(claims) == [False, True]
    run = await repo.get(run_id)
    assert run is not None
    assert run.moderation_status == "publishing"
    assert run.metadata["publish_recovery_guard"] == 1
    # The claim names its holder (#2344): the recovery tells a live publisher
    # from a dead one by this pair, never by age alone — and the status the
    # claim was taken from, which a release gives back.
    assert run.metadata["publish_claim"] == {
        "pid": os.getpid(),
        "start_identity": process_start_identity(os.getpid()),
        "previous_status": "approved",
    }
    await repo.release_publish_claim(run_id, "approved")


@pytest.mark.anyio
async def test_a_publish_claim_remembers_a_republish_was_taken_from_published(db):
    """A claim may be taken from `published` (a target added later): the claim says so (#2344)."""
    repo = db.repos.generation_runs
    run_id = await repo.create_run(42, "republish")
    await repo.set_moderation_status(run_id, "approved")
    await repo.set_published_at(run_id)

    assert await repo.claim_for_publish(run_id, "published") is True
    run = await repo.get(run_id)
    assert run is not None
    assert run.moderation_status == "publishing"
    assert run.metadata["publish_claim"]["previous_status"] == "published"


@pytest.mark.anyio
async def test_reset_running_on_startup_keeps_a_publishing_row_without_a_claim_on_record(db):
    """A ``publishing`` row with no claim on record is not a lease this rule can judge (#2344).

    A publisher of some earlier version may have been mid-send when it died; the
    release cannot tell, so restoring approval would silently permit another
    send. The row stays ``publishing`` for ``--publishing`` to name.
    """
    repo = db.repos.generation_runs
    run_id = await repo.create_run(42, "prompt-template")
    await repo.set_moderation_status(run_id, "publishing")
    await db.execute_write(
        "UPDATE generation_runs SET updated_at = datetime('now', '-11 minutes') WHERE id = ?",
        (run_id,),
    )

    assert await repo.reset_running_on_startup() == 0
    run = await repo.get(run_id)
    assert run is not None
    assert run.moderation_status == "publishing"


async def _age_publishing_row(db, run_id: int, minutes: int) -> None:
    """Put a ``publishing`` row's ``updated_at`` into the past (#2344 tests)."""
    await db.execute_write(
        "UPDATE generation_runs SET updated_at = datetime('now', ? || ' minutes') WHERE id = ?",
        (f"-{minutes}", run_id),
    )


def _dead_holder(claimed_from: str = "approved") -> dict:
    """The claim of a publisher that is gone: a live pid under a start identity nobody runs under."""
    return {"pid": os.getpid(), "start_identity": "0", "previous_status": claimed_from}


@pytest.mark.anyio
async def test_reset_running_on_startup_releases_a_guarded_claim_whose_publisher_is_gone(db):
    """#2344: every claim sets the guard, so a dead publisher's row is the guarded one.

    The row is prepared as a killed publisher leaves it — the state
    ``claim_for_publish`` writes, with a holder no live process answers for
    and an ``updated_at`` past the lease.
    """
    repo = db.repos.generation_runs
    run_id = await repo.create_run(42, "prompt-template")
    await repo.set_moderation_status(run_id, "approved")
    assert await repo.claim_for_publish(run_id, "approved") is True
    await repo.set_metadata(run_id, {"publish_claim": _dead_holder()})
    await _age_publishing_row(db, run_id, 11)

    assert await repo.reset_running_on_startup() == 1
    run = await repo.get(run_id)
    assert run is not None
    assert run.moderation_status == "approved"
    assert "publish_recovery_guard" not in run.metadata
    assert "publish_claim" not in run.metadata


@pytest.mark.anyio
async def test_reset_running_on_startup_keeps_a_claim_held_by_a_live_publisher(db):
    """A claim held by a live process is protected, whatever its age (#2344)."""
    repo = db.repos.generation_runs
    run_id = await repo.create_run(42, "prompt-template")
    await repo.set_moderation_status(run_id, "approved")
    assert await repo.claim_for_publish(run_id, "approved") is True
    await _age_publishing_row(db, run_id, 11)

    assert await repo.reset_running_on_startup() == 0
    run = await repo.get(run_id)
    assert run is not None
    assert run.moderation_status == "publishing"
    assert run.metadata["publish_recovery_guard"] == 1


@pytest.mark.anyio
async def test_reset_running_on_startup_keeps_a_legacy_guarded_claim(db):
    """A guarded row written before the holder existed is not released by age (#2344).

    The old ``_PublishUncertaintyPersistenceError`` path left exactly such a
    row: a send may have landed that nothing records, so restoring approval
    would silently permit another send. The row stays ``publishing``, named by
    ``--publishing``, for an operator to reconcile.
    """
    repo = db.repos.generation_runs
    run_id = await repo.create_run(42, "prompt-template")
    await repo.set_moderation_status(run_id, "approved")
    assert await repo.claim_for_publish(run_id, "approved") is True
    # The row a publisher of the previous version left: the guard, no holder.
    await db.execute_write(
        "UPDATE generation_runs SET metadata = json_remove(metadata, '$.publish_claim') WHERE id = ?",
        (run_id,),
    )
    await _age_publishing_row(db, run_id, 11)

    assert await repo.reset_running_on_startup() == 0
    run = await repo.get(run_id)
    assert run is not None
    assert run.moderation_status == "publishing"
    assert run.metadata["publish_recovery_guard"] == 1
    assert [item.id for item in await repo.list_publishing()] == [run_id]


@pytest.mark.anyio
async def test_claim_for_publish_survives_an_unreadable_identity(db, monkeypatch):
    """#2344 review: a host with no way to read the start identity (no `ps`
    executable) still claims — the holder is written without an identity, and
    the sweep keeps such a claim for manual reconciliation instead of judging
    a live publisher dead."""
    import tg_agent.database.repositories.generation_runs as gr

    def raising_identity(_pid):
        raise OSError("no ps executable")

    monkeypatch.setattr(gr, "process_start_identity", raising_identity)
    repo = db.repos.generation_runs
    run_id = await repo.create_run(42, "prompt-template")
    await repo.set_moderation_status(run_id, "approved")

    assert await repo.claim_for_publish(run_id, "approved") is True
    run = await repo.get(run_id)
    assert run is not None
    assert run.metadata["publish_claim"]["pid"] == os.getpid()
    assert run.metadata["publish_claim"]["start_identity"] is None


@pytest.mark.anyio
async def test_the_sweep_keeps_an_aged_claim_whose_holder_has_no_identity(db):
    """#2344 review: a holder without a usable pid/identity pair is not a lease
    this rule can judge — an identity-less record would read a LIVE pid as
    dead and release a running publisher's claim. Kept past the lease for
    manual reconciliation."""
    repo = db.repos.generation_runs
    run_id = await repo.create_run(42, "prompt-template")
    await repo.set_moderation_status(run_id, "approved")
    assert await repo.claim_for_publish(run_id, "approved") is True
    # The holder an identity-less claim writes: the live pid, no identity.
    await repo.set_metadata(
        run_id,
        {"publish_claim": {"pid": os.getpid(), "start_identity": None, "previous_status": "approved"}},
    )
    await _age_publishing_row(db, run_id, 11)

    assert await repo.release_expired_publish_claims() == 0
    run = await repo.get(run_id)
    assert run is not None
    assert run.moderation_status == "publishing"
    assert "publish_claim" in run.metadata


@pytest.mark.anyio
async def test_release_publish_claim_clears_the_guard_and_the_holder(db):
    """A released claim leaves neither key behind (#2344)."""
    repo = db.repos.generation_runs
    run_id = await repo.create_run(42, "prompt-template")
    await repo.set_moderation_status(run_id, "approved")
    assert await repo.claim_for_publish(run_id, "approved") is True

    await repo.release_publish_claim(run_id, "approved")

    run = await repo.get(run_id)
    assert run is not None
    assert run.moderation_status == "approved"
    assert "publish_recovery_guard" not in run.metadata
    assert "publish_claim" not in run.metadata


#: A synthetic target as the claim spells it (#1453).
_IN_FLIGHT_TARGET = "+79000000001:-1001900182"


@pytest.mark.anyio
async def test_mark_publish_in_flight_marks_a_claimed_run_alone(db):
    """The mark is the claim's: a run nobody holds is not marked (#2344)."""
    repo = db.repos.generation_runs
    claimed_id = await repo.create_run(42, "claimed")
    await repo.set_moderation_status(claimed_id, "approved")
    assert await repo.claim_for_publish(claimed_id, "approved") is True
    loose_id = await repo.create_run(42, "not-claimed")
    await repo.set_moderation_status(loose_id, "approved")

    await repo.mark_publish_in_flight(claimed_id, _IN_FLIGHT_TARGET)
    await repo.mark_publish_in_flight(loose_id, _IN_FLIGHT_TARGET)

    assert (await repo.get(claimed_id)).metadata["publish_in_flight"] == _IN_FLIGHT_TARGET
    assert (await repo.get(loose_id)).metadata is None  # nothing was written to the run nobody holds


@pytest.mark.anyio
async def test_release_publish_claim_takes_the_send_mark_back(db):
    """A released claim carries no mark: nothing of it is in flight any more (#2344)."""
    repo = db.repos.generation_runs
    run_id = await repo.create_run(42, "prompt-template")
    await repo.set_moderation_status(run_id, "approved")
    assert await repo.claim_for_publish(run_id, "approved") is True
    await repo.mark_publish_in_flight(run_id, _IN_FLIGHT_TARGET)

    await repo.release_publish_claim(run_id, "approved")

    assert "publish_in_flight" not in (await repo.get(run_id)).metadata


async def _dead_publishers_expired_claim(
    db, prompt: str, *, claimed_from: str = "approved", send: dict | None = None
) -> int:
    """The row a dead publisher leaves past the lease: claimed from ``claimed_from``, holder gone, 11 minutes old.

    With ``send`` the row carries the mark of a send in flight and, in the
    mapping, whatever records its outcome — written before the row is aged.
    """
    repo = db.repos.generation_runs
    run_id = await repo.create_run(42, prompt)
    await repo.set_moderation_status(run_id, "approved")
    if claimed_from == "published":
        await repo.set_published_at(run_id)
    assert await repo.claim_for_publish(run_id, claimed_from) is True
    await repo.set_metadata(run_id, {"publish_claim": _dead_holder(claimed_from)})
    if send is not None:
        await repo.mark_publish_in_flight(run_id, _IN_FLIGHT_TARGET)
        if send:
            await repo.set_metadata(run_id, send)
    await _age_publishing_row(db, run_id, 11)
    return run_id


def _assert_claim_released(run, status: str = "approved") -> None:
    """The run is back where the claim found it and carries nothing of the claim."""
    assert run is not None
    assert run.moderation_status == status
    for key in ("publish_recovery_guard", "publish_claim", "publish_in_flight"):
        assert key not in run.metadata


@pytest.mark.anyio
async def test_release_expired_publish_claims_records_an_unaccounted_send_as_unconfirmed(db):
    """#1383: the publisher died mid-send, the post may be out.

    The claim is released past its lease and the send is recorded the way the
    publisher records its own timeout — in ``unconfirmed_targets``, which
    ``publish_run`` skips on every retry. The operator settles it with
    `pipeline resolve-unconfirmed` (#1261); the run is not stranded.
    """
    repo = db.repos.generation_runs
    run_id = await _dead_publishers_expired_claim(db, "died-mid-send", send={})

    assert await repo.release_expired_publish_claims() == 1
    run = await repo.get(run_id)
    _assert_claim_released(run)
    assert run.metadata["unconfirmed_targets"] == [_IN_FLIGHT_TARGET]
    # Released: the next pass finds nothing of it.
    assert await repo.release_expired_publish_claims() == 0


@pytest.mark.anyio
async def test_reset_running_on_startup_records_an_unaccounted_send_the_same_way(db):
    """The startup recovery is the same release (#2344): not a second path with its own rule."""
    repo = db.repos.generation_runs
    run_id = await _dead_publishers_expired_claim(db, "died-mid-send-at-start", send={})

    assert await repo.reset_running_on_startup() == 1
    run = await repo.get(run_id)
    _assert_claim_released(run)
    assert run.metadata["unconfirmed_targets"] == [_IN_FLIGHT_TARGET]


@pytest.mark.anyio
async def test_release_expired_publish_claims_adds_the_send_to_the_targets_already_unconfirmed(db):
    """An earlier attempt's unconfirmed targets stay; the send joins them, once."""
    earlier = "+79000000002:-1001900183"
    repo = db.repos.generation_runs
    run_id = await _dead_publishers_expired_claim(
        db, "second-unconfirmed", send={"unconfirmed_targets": [earlier]}
    )

    assert await repo.release_expired_publish_claims() == 1
    run = await repo.get(run_id)
    _assert_claim_released(run)
    assert run.metadata["unconfirmed_targets"] == sorted([earlier, _IN_FLIGHT_TARGET])


@pytest.mark.anyio
async def test_release_expired_publish_claims_leaves_an_unaccounted_send_inside_its_lease(db):
    """Nothing is released before the lease: a claim younger than ten minutes is its publisher's."""
    repo = db.repos.generation_runs
    run_id = await repo.create_run(42, "died-mid-send-fresh")
    await repo.set_moderation_status(run_id, "approved")
    assert await repo.claim_for_publish(run_id, "approved") is True
    await repo.set_metadata(run_id, {"publish_claim": _dead_holder()})
    await repo.mark_publish_in_flight(run_id, _IN_FLIGHT_TARGET)

    assert await repo.release_expired_publish_claims() == 0
    assert await repo.reset_running_on_startup() == 0
    run = await repo.get(run_id)
    assert run is not None
    assert run.moderation_status == "publishing"
    assert run.metadata["publish_in_flight"] == _IN_FLIGHT_TARGET
    assert "unconfirmed_targets" not in run.metadata


@pytest.mark.parametrize("recorded_as", ["unconfirmed_targets", "published_targets"])
@pytest.mark.anyio
async def test_release_expired_publish_claims_releases_once_the_send_is_recorded(db, recorded_as):
    """A send whose outcome is on the row — delivered or unconfirmed — is recorded as it is, not twice."""
    repo = db.repos.generation_runs
    recorded = {recorded_as: [_IN_FLIGHT_TARGET]}
    run_id = await _dead_publishers_expired_claim(db, f"recorded-{recorded_as}", send=recorded)

    assert await repo.release_expired_publish_claims() == 1
    run = await repo.get(run_id)
    _assert_claim_released(run)
    assert run.metadata[recorded_as] == [_IN_FLIGHT_TARGET]
    other = "published_targets" if recorded_as == "unconfirmed_targets" else "unconfirmed_targets"
    assert other not in run.metadata


@pytest.mark.anyio
async def test_release_expired_publish_claims_restores_the_status_the_claim_took(db):
    """A re-publish whose publisher died between targets goes back to `published`.

    Back to `approved` it would re-enter the moderation queue and the bulk lists
    as a draft that was delivered (#2344).
    """
    repo = db.repos.generation_runs
    run_id = await _dead_publishers_expired_claim(db, "republish-died", claimed_from="published")

    assert await repo.release_expired_publish_claims() == 1
    run = await repo.get(run_id)
    _assert_claim_released(run, "published")
    assert run.published_at is not None
    assert await repo.list_pending_moderation(pipeline_id=42) == []  # in no moderation queue


@pytest.mark.anyio
async def test_release_expired_publish_claims_restores_approved_for_a_row_that_names_no_status(db):
    """A claim that says where it was taken from nowhere is released to `approved`, as before (#2344)."""
    repo = db.repos.generation_runs
    run_id = await _dead_publishers_expired_claim(db, "no-status-recorded")
    await repo.set_metadata(run_id, {"publish_claim": {"pid": os.getpid(), "start_identity": "0"}})
    await _age_publishing_row(db, run_id, 11)

    assert await repo.release_expired_publish_claims() == 1
    _assert_claim_released(await repo.get(run_id))


@pytest.mark.parametrize("stored", ["rejected", "pending", None])
@pytest.mark.anyio
async def test_release_expired_publish_claims_restores_no_status_a_claim_cannot_take(db, stored):
    """Only `approved` and `published` are statuses a claim is taken from; another is not restored."""
    repo = db.repos.generation_runs
    run_id = await _dead_publishers_expired_claim(db, f"stored-{stored}")
    await repo.set_metadata(run_id, {"publish_claim": _dead_holder(stored)})
    await _age_publishing_row(db, run_id, 11)

    assert await repo.release_expired_publish_claims() == 1
    _assert_claim_released(await repo.get(run_id))


@pytest.mark.anyio
async def test_release_expired_publish_claims_refuses_a_fresh_claim(db):
    """Inside its lease a claim is never released, holder or not (#2344)."""
    repo = db.repos.generation_runs
    run_id = await repo.create_run(42, "prompt-template")
    await repo.set_moderation_status(run_id, "approved")
    assert await repo.claim_for_publish(run_id, "approved") is True
    await repo.set_metadata(run_id, {"publish_claim": _dead_holder()})

    assert await repo.release_expired_publish_claims() == 0
    run = await repo.get(run_id)
    assert run is not None
    assert run.moderation_status == "publishing"


@pytest.mark.anyio
async def test_release_expired_publish_claims_keeps_a_live_holders_expired_claim(db):
    """Past the lease a live publisher keeps its claim: a slow send is not a dead one (#2344)."""
    repo = db.repos.generation_runs
    run_id = await repo.create_run(42, "prompt-template")
    await repo.set_moderation_status(run_id, "approved")
    assert await repo.claim_for_publish(run_id, "approved") is True
    await _age_publishing_row(db, run_id, 11)

    assert await repo.release_expired_publish_claims() == 0
    run = await repo.get(run_id)
    assert run is not None
    assert run.moderation_status == "publishing"
    assert run.metadata["publish_claim"]["pid"] == os.getpid()


@pytest.mark.anyio
async def test_release_expired_publish_claims_keeps_a_claim_with_no_holder_on_record(db):
    """The sweep's release needs a holder it can judge: a claim with none recorded —
    a legacy guarded row — is kept for the operator, never released by age (#2344)."""
    repo = db.repos.generation_runs
    run_id = await repo.create_run(42, "legacy-guarded")
    await repo.set_moderation_status(run_id, "approved")
    assert await repo.claim_for_publish(run_id, "approved") is True
    await db.execute_write(
        "UPDATE generation_runs SET metadata = json_remove(metadata, '$.publish_claim') WHERE id = ?",
        (run_id,),
    )
    await _age_publishing_row(db, run_id, 11)

    assert await repo.release_expired_publish_claims() == 0
    run = await repo.get(run_id)
    assert run is not None
    assert run.moderation_status == "publishing"
    assert run.metadata["publish_recovery_guard"] == 1


@pytest.mark.anyio
async def test_release_expired_publish_claims_releases_a_dead_holders_claim(db):
    """The periodic release: an expired claim of a gone publisher, the rest untouched (#2344)."""
    repo = db.repos.generation_runs
    dead_id = await repo.create_run(42, "dead-publisher")
    await repo.set_moderation_status(dead_id, "approved")
    assert await repo.claim_for_publish(dead_id, "approved") is True
    await repo.set_metadata(dead_id, {"publish_claim": _dead_holder()})
    await _age_publishing_row(db, dead_id, 11)
    fresh_id = await repo.create_run(42, "fresh-publisher")
    await repo.set_moderation_status(fresh_id, "approved")
    assert await repo.claim_for_publish(fresh_id, "approved") is True
    # A published run carries the guard key too and is no claim.
    published_id = await repo.create_run(42, "already-published")
    await repo.set_moderation_status(published_id, "approved")
    assert await repo.claim_for_publish(published_id, "approved") is True
    await repo.set_published_at(published_id)
    await _age_publishing_row(db, published_id, 11)

    assert await repo.release_expired_publish_claims() == 1

    dead = await repo.get(dead_id)
    assert dead is not None and dead.moderation_status == "approved"
    assert "publish_recovery_guard" not in dead.metadata
    assert "publish_claim" not in dead.metadata
    fresh = await repo.get(fresh_id)
    assert fresh is not None and fresh.moderation_status == "publishing"
    published = await repo.get(published_id)
    assert published is not None and published.moderation_status == "published"


@pytest.mark.anyio
async def test_list_publishing_lists_only_publishing_runs(db):
    """The queue of claims: ``publishing`` rows alone, oldest claim first (#2344)."""
    repo = db.repos.generation_runs
    pending_id = await repo.create_run(42, "pending-draft")
    publishing_id = await repo.create_run(42, "publishing-now")
    await repo.set_moderation_status(publishing_id, "approved")
    assert await repo.claim_for_publish(publishing_id, "approved") is True
    published_id = await repo.create_run(42, "already-out")
    await repo.set_moderation_status(published_id, "approved")
    assert await repo.claim_for_publish(published_id, "approved") is True
    await repo.set_published_at(published_id)
    assert pending_id and published_id

    publishing = await repo.list_publishing()

    assert [run.id for run in publishing] == [publishing_id]
    assert publishing[0].moderation_status == "publishing"
    assert publishing[0].metadata["publish_claim"]["pid"] == os.getpid()


@pytest.mark.anyio
async def test_list_publishing_honours_the_limit(db):
    """``limit`` bounds the page; the oldest claim comes first (#2344)."""
    repo = db.repos.generation_runs
    ids = []
    for prompt in ("first-claim", "second-claim", "third-claim"):
        run_id = await repo.create_run(42, prompt)
        await repo.set_moderation_status(run_id, "approved")
        assert await repo.claim_for_publish(run_id, "approved") is True
        ids.append(run_id)

    publishing = await repo.list_publishing(limit=2)

    assert [run.id for run in publishing] == ids[:2]
