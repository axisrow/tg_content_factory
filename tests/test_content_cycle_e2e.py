"""End-to-end content-cycle integration test for the AI factory (issue #1038).

This is *the* through-test the epic (#1025, function 3) asks for: proof that the
content factory works as a *flow*, not a bag of separately-tested pieces. It
drives the whole MODERATED lifecycle on a real :memory: DB and the real
production services — ContentTaskHandler, ContentGenerationService,
PublishService, GenerationRunsRepository, PipelineService — stubbing only the two
genuine external edges:

  * the LLM provider (returns canned text, no network), and
  * Telegram delivery (a FakeClientPool whose FakeClient records sends instead of
    hitting MTProto).

Everything that *decides* the cycle — moderation_status transitions, the
status='completed'+'approved' publish gate (#1036), per-target delivery tracking
(#633), draft notifications (MODERATED only) — runs as real code against real
SQL, so the test fails if any seam in the flow breaks.

Covered trajectories:

  MODERATED full cycle (the headline):
    enqueue CONTENT_GENERATE
      → generate() → run completed + moderation_status='pending', published_at NULL
      → run IS visible in list_pending_moderation()
      → DraftNotificationService fired (MODERATED only)
      → approve_run (set_moderation_status 'approved')
      → enqueue CONTENT_PUBLISH → publish_run() delivers to every target
      → run published: moderation_status='published', published_at set
      → run NO LONGER pending; message actually delivered to the target

  reject branch:
    approve→reject decision rejects the draft; CONTENT_PUBLISH does NOT publish it;
    published_at stays NULL, nothing delivered.

  AUTO branch (diverges from MODERATED after #1036):
    generate(publish_mode=AUTO) → run published immediately, never 'pending',
    delivered without any human approval — a different trajectory from MODERATED.

  per-target delivery tracking:
    a 2-target pipeline where the first attempt only reaches one target stays
    'approved' (not 'published'), records the delivered target, and a retry
    reaches the second target without re-sending to the first.
"""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from typing import Any, cast
from unittest.mock import AsyncMock, MagicMock

import pytest

from tests.content_cycle_helpers import (
    GENERATED_TEXT,
    _generate_task,
    _make_context,
    _patch_generation,
    _seed_pipeline,
    _seed_source_channel,
    _target,
)

# FakeClientPool is reused from the publish-service unit tests instead of being
# re-rolled here: it routes get_client_by_phone / release_client /
# resolve_dialog_entity to a FakeClient that records each send, so the real
# PublishService._publish_to_target runs end-to-end with no network.
from tests.test_publish_service import FakeClientPool
from tg_agent.database.bundles import PipelineBundle
from tg_agent.models import (
    CollectionTask,
    CollectionTaskStatus,
    CollectionTaskType,
    ContentGenerateTaskPayload,
    ContentPublishTaskPayload,
    GenerationRun,
    PipelinePublishMode,
)
from tg_agent.services.publish_service import PublishService
from tg_agent.services.task_handlers.content import ContentTaskHandler
from tg_agent.services.unified_dispatcher import HANDLED_TYPES, UnifiedDispatcher

# ---------------------------------------------------------------------------
# Fakes for the two external edges only: LLM provider and the draft notifier.
# ---------------------------------------------------------------------------






class _RecordingNotifier:
    """Stand-in Notifier: records every message instead of pushing to Telegram.

    DraftNotificationService.notify_new_draft awaits ``notifier.notify(text)`` and
    treats a truthy return as success, so this is the whole surface it touches.
    """

    def __init__(self) -> None:
        self.messages: list[str] = []

    async def notify(self, text: str) -> bool:
        self.messages.append(text)
        return True


# ---------------------------------------------------------------------------
# Real services wired to the real :memory: db; only provider + notifier faked.
# ---------------------------------------------------------------------------












def _last_task_update(handler: ContentTaskHandler) -> Any:
    """The handler's last task-status write — the context's tasks repo is a mock."""
    return cast(AsyncMock, handler._context.tasks.update_collection_task).await_args


def _publish_service(db, pool: FakeClientPool) -> PublishService:
    """PublishService over the double.

    ``FakeClientPool`` serves everything PublishService calls at runtime (it
    probes ``release_client`` for the ``session`` keyword); only the double's
    signature predates the ``_PublishClientPool`` protocol.
    """
    return PublishService(db, cast(Any, pool))


def _publish_task(task_id: int, pipeline_id: int | None) -> CollectionTask:
    return CollectionTask(
        id=task_id,
        task_type=CollectionTaskType.CONTENT_PUBLISH,
        status=CollectionTaskStatus.RUNNING,
        payload=ContentPublishTaskPayload(pipeline_id=pipeline_id),
    )








# ===========================================================================
# 1. MODERATED full cycle: generate → pending → approve → publish → published
# ===========================================================================


@pytest.mark.anyio
async def test_moderated_full_cycle_generate_approve_publish(db, monkeypatch):
    await _seed_source_channel(db)
    pool = FakeClientPool(should_succeed=True)
    notifier = _RecordingNotifier()
    pipeline_id = await _seed_pipeline(
        db, publish_mode=PipelinePublishMode.MODERATED, targets=[_target()]
    )
    _patch_generation(monkeypatch, db, notifier=notifier)
    handler = ContentTaskHandler(_make_context(db, pool))

    # --- Step 1: enqueue + run CONTENT_GENERATE -----------------------------
    gen_task_id = await db.repos.tasks.create_generic_task(
        CollectionTaskType.CONTENT_GENERATE,
        title="gen",
        payload=ContentGenerateTaskPayload(pipeline_id=pipeline_id),
    )
    await handler.handle_content_generate(_generate_task(gen_task_id, pipeline_id))

    runs = await db.repos.generation_runs.list_by_pipeline(pipeline_id)
    assert len(runs) == 1, "CONTENT_GENERATE must create exactly one run"
    run = runs[0]

    # --- Step 2: run is a completed MODERATED draft, not yet published ------
    assert run.status == "completed"
    assert run.moderation_status == "pending"
    assert run.published_at is None
    assert GENERATED_TEXT in (run.generated_text or "")

    # --- Step 3: the draft is visible in the moderation queue --------------
    pending = await db.repos.generation_runs.list_pending_moderation(pipeline_id)
    assert run.id in [r.id for r in pending], "MODERATED draft must show in the queue"

    # --- Step 4: DraftNotificationService fired (MODERATED only) ------------
    assert notifier.messages, "MODERATED generation must notify a new draft"
    assert f"#{run.id}" in notifier.messages[0]

    # --- Step 5: a CONTENT_PUBLISH before approval delivers nothing --------
    early_publish_id = await db.repos.tasks.create_generic_task(
        CollectionTaskType.CONTENT_PUBLISH,
        title="pub-early",
        payload=ContentPublishTaskPayload(pipeline_id=pipeline_id),
    )
    await handler.handle_content_publish(_publish_task(early_publish_id, pipeline_id))
    not_yet = await db.repos.generation_runs.get(run.id)
    assert not_yet is not None and not_yet.published_at is None, (
        "an un-approved MODERATED run must not be publishable"
    )

    # --- Step 6: approve (the real moderation action) ----------------------
    await db.repos.generation_runs.set_moderation_status(run.id, "approved")
    approved = await db.repos.generation_runs.get(run.id)
    assert approved is not None and approved.moderation_status == "approved"

    # --- Step 7: enqueue + run CONTENT_PUBLISH -----------------------------
    publish_task_id = await db.repos.tasks.create_generic_task(
        CollectionTaskType.CONTENT_PUBLISH,
        title="pub",
        payload=ContentPublishTaskPayload(pipeline_id=pipeline_id),
    )
    await handler.handle_content_publish(_publish_task(publish_task_id, pipeline_id))

    # --- Step 8: the run is finally published and was delivered ------------
    published = await db.repos.generation_runs.get(run.id)
    assert published is not None
    assert published.moderation_status == "published"
    assert published.published_at is not None
    assert published.status == "completed"

    # delivered to the real target through the fake client (records the send)
    client = pool._clients.get("+100")
    assert client is not None, "publish must have acquired the target's client"
    assert len(client.sent_messages) == 1
    assert client.sent_messages[0]["text"] == published.generated_text

    # and it is gone from the moderation queue (no longer pending/approved)
    pending_after = await db.repos.generation_runs.list_pending_moderation(pipeline_id)
    assert run.id not in [r.id for r in pending_after]

    # the publish task itself completed
    last_status = _last_task_update(handler).args[1]
    assert last_status == CollectionTaskStatus.COMPLETED


# ===========================================================================
# 2. reject branch: a rejected draft is never published
# ===========================================================================


@pytest.mark.anyio
async def test_moderated_reject_branch_never_publishes(db, monkeypatch):
    await _seed_source_channel(db)
    pool = FakeClientPool(should_succeed=True)
    pipeline_id = await _seed_pipeline(
        db, publish_mode=PipelinePublishMode.MODERATED, targets=[_target()]
    )
    _patch_generation(monkeypatch, db)
    handler = ContentTaskHandler(_make_context(db, pool))

    gen_task_id = await db.repos.tasks.create_generic_task(
        CollectionTaskType.CONTENT_GENERATE,
        title="gen",
        payload=ContentGenerateTaskPayload(pipeline_id=pipeline_id),
    )
    await handler.handle_content_generate(_generate_task(gen_task_id, pipeline_id))
    run = (await db.repos.generation_runs.list_by_pipeline(pipeline_id))[0]
    assert run.moderation_status == "pending"

    # reject the draft (the real moderation action)
    await db.repos.generation_runs.set_moderation_status(run.id, "rejected")

    # rejected drafts drop out of the moderation queue immediately
    pending = await db.repos.generation_runs.list_pending_moderation(pipeline_id)
    assert run.id not in [r.id for r in pending]

    # a publish pass must NOT deliver a rejected run
    publish_task_id = await db.repos.tasks.create_generic_task(
        CollectionTaskType.CONTENT_PUBLISH,
        title="pub",
        payload=ContentPublishTaskPayload(pipeline_id=pipeline_id),
    )
    await handler.handle_content_publish(_publish_task(publish_task_id, pipeline_id))

    rejected = await db.repos.generation_runs.get(run.id)
    assert rejected is not None
    assert rejected.moderation_status == "rejected"
    assert rejected.published_at is None
    assert pool._clients == {}, "nothing must be delivered for a rejected run"

    # The handler's own selection must exclude the rejected run — proven by the
    # task completing with "no approved runs" rather than attempting a publish
    # that some downstream guard then blocks. This pins the CONTENT_PUBLISH SQL
    # filter (moderation_status='approved'), not just PublishService's gate.
    publish_call = _last_task_update(handler)
    assert publish_call.args[1] == CollectionTaskStatus.COMPLETED
    assert "No approved runs" in (publish_call.kwargs.get("note") or "")


# ===========================================================================
# 3. AUTO branch: published immediately, never pending (diverges post-#1036)
# ===========================================================================


@pytest.mark.anyio
async def test_auto_branch_publishes_without_moderation(db, monkeypatch):
    await _seed_source_channel(db)
    pool = FakeClientPool(should_succeed=True)
    notifier = _RecordingNotifier()
    pipeline_id = await _seed_pipeline(
        db, publish_mode=PipelinePublishMode.AUTO, targets=[_target()]
    )
    _patch_generation(monkeypatch, db, notifier=notifier)
    handler = ContentTaskHandler(_make_context(db, pool))

    gen_task_id = await db.repos.tasks.create_generic_task(
        CollectionTaskType.CONTENT_GENERATE,
        title="gen",
        payload=ContentGenerateTaskPayload(pipeline_id=pipeline_id),
    )
    # AUTO auto-publishes inside handle_content_generate — no approve, no
    # separate CONTENT_PUBLISH task.
    await handler.handle_content_generate(_generate_task(gen_task_id, pipeline_id))

    run = (await db.repos.generation_runs.list_by_pipeline(pipeline_id))[0]
    # The defining divergence from MODERATED: AUTO never rests at 'pending'.
    assert run.moderation_status == "published"
    assert run.published_at is not None
    assert run.status == "completed"

    # never surfaced in the moderation queue …
    pending = await db.repos.generation_runs.list_pending_moderation(pipeline_id)
    assert run.id not in [r.id for r in pending]
    # … and AUTO does not raise a moderation draft notification.
    assert notifier.messages == []

    # delivered to the target without any human action
    client = pool._clients.get("+100")
    assert client is not None
    assert len(client.sent_messages) == 1

    last_status = _last_task_update(handler).args[1]
    assert last_status == CollectionTaskStatus.COMPLETED


@pytest.mark.anyio
async def test_auto_run_skips_pending_even_when_delivery_fails(db, monkeypatch):
    """AUTO content must reach 'approved' the instant generation completes, BEFORE
    any delivery — so it never strands at 'pending' in the moderation queue
    (issue #1036 gap-A). Proven by failing delivery: with no usable client the run
    is not 'published', yet it must read 'approved' (publish-eligible for a retry),
    never 'pending'. This is the assertion that pins the AUTO→approved transition
    itself, independent of whether the subsequent publish succeeds.
    """
    await _seed_source_channel(db)
    # A pool that never yields a client → delivery fails for every target.
    pool = FakeClientPool(should_succeed=False)
    pipeline_id = await _seed_pipeline(
        db, publish_mode=PipelinePublishMode.AUTO, targets=[_target()]
    )
    _patch_generation(monkeypatch, db)
    handler = ContentTaskHandler(_make_context(db, pool))

    gen_task_id = await db.repos.tasks.create_generic_task(
        CollectionTaskType.CONTENT_GENERATE,
        title="gen",
        payload=ContentGenerateTaskPayload(pipeline_id=pipeline_id),
    )
    await handler.handle_content_generate(_generate_task(gen_task_id, pipeline_id))

    run = (await db.repos.generation_runs.list_by_pipeline(pipeline_id))[0]
    # Delivery failed, so it is not 'published' …
    assert run.moderation_status != "published"
    assert run.published_at is None
    # … but the AUTO run must NOT be stranded 'pending'; it rests 'approved'.
    assert run.moderation_status == "approved", (
        "AUTO must skip 'pending' even when publish fails (issue #1036 gap-A)"
    )
    # the forbidden combination is never reachable
    assert not (run.moderation_status == "pending" and run.published_at is not None)

    # the generate task surfaces the delivery failure rather than reporting success
    last_status = _last_task_update(handler).args[1]
    assert last_status == CollectionTaskStatus.FAILED


# ===========================================================================
# 4. per-target delivery tracking across a partial-failure retry (#633)
# ===========================================================================


@pytest.mark.anyio
async def test_per_target_delivery_tracking_on_partial_failure(db, monkeypatch):
    """A 2-target approved run whose second target is unreachable on the first
    pass stays 'approved' (not 'published'), records the delivered target, and a
    retry reaches the second target without re-sending to the first."""
    await _seed_source_channel(db)
    pipeline_id = await _seed_pipeline(
        db,
        publish_mode=PipelinePublishMode.MODERATED,
        targets=[_target("+100", -1001), _target("+200", -2002)],
    )
    pipeline = await db.repos.content_pipelines.get_by_id(pipeline_id)
    assert pipeline is not None

    # Generate a real completed run, then approve it.
    _patch_generation(monkeypatch, db)
    handler = ContentTaskHandler(_make_context(db, FakeClientPool()))
    gen_task_id = await db.repos.tasks.create_generic_task(
        CollectionTaskType.CONTENT_GENERATE,
        title="gen",
        payload=ContentGenerateTaskPayload(pipeline_id=pipeline_id),
    )
    await handler.handle_content_generate(_generate_task(gen_task_id, pipeline_id))
    run = (await db.repos.generation_runs.list_by_pipeline(pipeline_id))[0]
    await db.repos.generation_runs.set_moderation_status(run.id, "approved")

    # --- Attempt 1: second target's phone has no client --------------------
    failing_pool = FakeClientPool(should_succeed=True, fail_phones={"+200"})
    run_for_publish = await db.repos.generation_runs.get(run.id)
    assert run_for_publish is not None
    results = await _publish_service(db, failing_pool).publish_run(run_for_publish, pipeline)
    assert [r.success for r in results] == [True, False]

    after_partial = await db.repos.generation_runs.get(run.id)
    assert after_partial is not None
    # Partial delivery: NOT published, but the reached target is remembered.
    assert after_partial.moderation_status == "approved"
    assert after_partial.published_at is None
    assert (after_partial.metadata or {}).get("published_targets") == ["+100:-1001"]
    # the first target was actually sent to once
    assert len(failing_pool._clients["+100"].sent_messages) == 1

    # --- Attempt 2: retry with a fully-healthy pool ------------------------
    healthy_pool = FakeClientPool(should_succeed=True)
    run_retry = await db.repos.generation_runs.get(run.id)
    assert run_retry is not None
    results2 = await _publish_service(db, healthy_pool).publish_run(run_retry, pipeline)
    assert all(r.success for r in results2)

    final = await db.repos.generation_runs.get(run.id)
    assert final is not None
    assert final.moderation_status == "published"
    assert final.published_at is not None
    assert sorted((final.metadata or {}).get("published_targets") or []) == [
        "+100:-1001",
        "+200:-2002",
    ]
    # The retry must NOT re-send to the already-delivered first target …
    assert "+100" not in healthy_pool._clients
    # … and must reach the previously-failed second target exactly once.
    assert len(healthy_pool._clients["+200"].sent_messages) == 1


# ===========================================================================
# 5. publish gate: a failed (status != completed) run is never delivered
# ===========================================================================


@pytest.mark.anyio
async def test_failed_run_is_not_publishable_even_if_approved(db):
    """fail-closed: a run that carries generated_text + moderation_status='approved'
    but ended at status='failed' must never be delivered (issue #1036 gate)."""
    await _seed_source_channel(db)
    pipeline_id = await _seed_pipeline(
        db, publish_mode=PipelinePublishMode.MODERATED, targets=[_target()]
    )
    pipeline = await db.repos.content_pipelines.get_by_id(pipeline_id)
    assert pipeline is not None

    # Craft a run that looks approved but is execution-failed.
    run_id = await db.repos.generation_runs.create_run(pipeline_id, "prompt")
    await db.repos.generation_runs.save_result(run_id, "leftover text", {})
    await db.repos.generation_runs.set_status(run_id, "failed")
    await db.repos.generation_runs.set_moderation_status(run_id, "approved")

    run = await db.repos.generation_runs.get(run_id)
    assert run is not None and run.status == "failed"

    pool = FakeClientPool(should_succeed=True)
    results = await _publish_service(db, pool).publish_run(run, pipeline)

    assert results and results[0].success is False
    assert pool._clients == {}, "a failed run must never reach Telegram"
    after = await db.repos.generation_runs.get(run_id)
    assert after is not None and after.published_at is None


# ===========================================================================
# 6. AUTO vs MODERATED give *different* trajectories (the epic claim)
# ===========================================================================


@pytest.mark.anyio
async def test_auto_and_moderated_trajectories_diverge(db, monkeypatch):
    """Same generation, two publish modes → two distinct end states. This is the
    epic's load-bearing assertion: the factory routes content differently by mode
    (after #1036), not 'both end up published' by accident."""
    await _seed_source_channel(db)

    auto_id = await _seed_pipeline(
        db, publish_mode=PipelinePublishMode.AUTO, targets=[_target()], name="Auto"
    )
    mod_id = await _seed_pipeline(
        db, publish_mode=PipelinePublishMode.MODERATED, targets=[_target()], name="Mod"
    )
    _patch_generation(monkeypatch, db)

    for pid in (auto_id, mod_id):
        pool = FakeClientPool(should_succeed=True)
        handler = ContentTaskHandler(_make_context(db, pool))
        task_id = await db.repos.tasks.create_generic_task(
            CollectionTaskType.CONTENT_GENERATE,
            title="gen",
            payload=ContentGenerateTaskPayload(pipeline_id=pid),
        )
        await handler.handle_content_generate(_generate_task(task_id, pid))

    auto_run = (await db.repos.generation_runs.list_by_pipeline(auto_id))[0]
    mod_run = (await db.repos.generation_runs.list_by_pipeline(mod_id))[0]

    # AUTO: straight to published, no approval.
    assert auto_run.moderation_status == "published"
    assert auto_run.published_at is not None
    # MODERATED: parked pending, awaiting a human, not delivered.
    assert mod_run.moderation_status == "pending"
    assert mod_run.published_at is None

    # They are genuinely different end states.
    assert auto_run.moderation_status != mod_run.moderation_status


# ===========================================================================
# 7. MODERATED: the alert a draft lost is sent once after the pause (#2061)
# ===========================================================================


class _PausedNotifier:
    """Stand-in Notifier while the notification path is paused: the alert of a
    draft is refused, as a cold Notifier's is under a FloodWait. ``recovers()``
    ends the pause. It has the surface ``DraftNotificationService`` reads —
    ``notify`` and ``retry_after_sec``.
    """

    def __init__(self) -> None:
        self.messages: list[str] = []
        self.delivers = False
        self.retry_after_sec = 0.0

    def recovers(self) -> None:
        self.delivers = True

    async def notify(self, text: str) -> bool:
        if not self.delivers:
            return False
        self.messages.append(text)
        return True


async def _draft_alert_retries(db) -> list:
    """The DRAFT_NOTIFY task rows kept for the drafts of this db, oldest first."""
    cur = await db.execute(
        "SELECT id, status, payload FROM collection_tasks WHERE task_type = 'draft_notify' ORDER BY id"
    )
    return list(await cur.fetchall())


async def _run_every_due_task(db, notifier) -> None:
    """What the dispatcher loop does with every due task, in order."""
    dispatcher = UnifiedDispatcher(
        collector=MagicMock(),
        channel_bundle=MagicMock(),
        tasks_repo=db.repos.tasks,
        pipeline_bundle=PipelineBundle.from_database(db),
        db=db,
        notifier=notifier,
    )
    far_ahead = datetime.now(timezone.utc) + timedelta(days=2)
    while True:
        task = await db.repos.tasks.claim_next_due_generic_task(far_ahead, HANDLED_TYPES)
        if task is None:
            return
        await dispatcher._dispatch(task)


@pytest.mark.anyio
async def test_draft_alert_lost_during_a_pause_is_sent_once_after_recovery(db, monkeypatch):
    """#2061: a cold Notifier under a FloodWait refuses the alert; the draft waits
    in moderation with no alert, and nothing ever sends it again. The alert is now
    kept as a task, and the dispatcher sends it once the pause ends — the same
    draft, once."""
    await _seed_source_channel(db)
    notifier = _PausedNotifier()
    pipeline_id = await _seed_pipeline(
        db, publish_mode=PipelinePublishMode.MODERATED, targets=[_target()]
    )
    _patch_generation(monkeypatch, db, notifier=notifier)
    handler = ContentTaskHandler(_make_context(db, FakeClientPool(should_succeed=True)))

    await handler.handle_content_generate(_generate_task(9001, pipeline_id))

    run = (await db.repos.generation_runs.list_by_pipeline(pipeline_id))[0]
    assert run.moderation_status == "pending"  # the draft itself is safe…
    assert notifier.messages == []  # …but its alert did not go out
    retries = await _draft_alert_retries(db)
    assert len(retries) == 1, "the lost alert is kept apart from the generation result"
    assert retries[0]["status"] == "pending"
    assert json.loads(retries[0]["payload"]) == {"run_id": run.id}

    # The pause ends: the dispatcher runs what is due.
    notifier.recovers()
    await _run_every_due_task(db, notifier)

    assert len(notifier.messages) == 1
    assert f"Run: #{run.id}\n" in notifier.messages[0]
    assert [row["status"] for row in await _draft_alert_retries(db)] == ["completed"]


@pytest.mark.anyio
async def test_each_draft_lost_during_a_pause_gets_its_own_single_alert(db, monkeypatch):
    await _seed_source_channel(db)
    notifier = _PausedNotifier()
    pipeline_id = await _seed_pipeline(
        db, publish_mode=PipelinePublishMode.MODERATED, targets=[_target()]
    )
    _patch_generation(monkeypatch, db, notifier=notifier)
    handler = ContentTaskHandler(_make_context(db, FakeClientPool(should_succeed=True)))

    await handler.handle_content_generate(_generate_task(9001, pipeline_id))
    await handler.handle_content_generate(_generate_task(9002, pipeline_id))

    runs = await db.repos.generation_runs.list_by_pipeline(pipeline_id)
    assert len(runs) == 2
    assert len(await _draft_alert_retries(db)) == 2

    notifier.recovers()
    await _run_every_due_task(db, notifier)

    assert len(notifier.messages) == 2
    for run in runs:
        assert sum(f"Run: #{run.id}\n" in message for message in notifier.messages) == 1


@pytest.mark.anyio
async def test_draft_alert_is_not_sent_once_the_draft_is_approved(db, monkeypatch):
    """The alert is only owed while the draft still needs moderation."""
    await _seed_source_channel(db)
    notifier = _PausedNotifier()
    pipeline_id = await _seed_pipeline(
        db, publish_mode=PipelinePublishMode.MODERATED, targets=[_target()]
    )
    _patch_generation(monkeypatch, db, notifier=notifier)
    handler = ContentTaskHandler(_make_context(db, FakeClientPool(should_succeed=True)))

    await handler.handle_content_generate(_generate_task(9001, pipeline_id))
    run = (await db.repos.generation_runs.list_by_pipeline(pipeline_id))[0]
    assert len(await _draft_alert_retries(db)) == 1

    # A moderator approves the draft before the pause ends.
    await db.repos.generation_runs.set_moderation_status(
        run.id, "approved", origin="human", actor="moderator"
    )
    notifier.recovers()
    await _run_every_due_task(db, notifier)

    assert notifier.messages == []
    assert [row["status"] for row in await _draft_alert_retries(db)] == ["completed"]


# A typing sanity check so the GenerationRun import is exercised even if the
# above ever short-circuits; also documents the model under test.
def test_generation_run_default_states_are_non_publishable():
    run = GenerationRun()
    assert run.status == "pending"
    assert run.moderation_status == "pending"
    assert run.published_at is None
