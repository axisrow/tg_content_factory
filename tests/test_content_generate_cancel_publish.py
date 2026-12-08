"""Regressions for #2043, #2194 and #2208: a CONTENT_GENERATE or PIPELINE_RUN
task cancelled while its generation is still held must not start a new
automatic publication when the generation resumes — and its saved AUTO draft
must stay unpublishable, so the separate queued batch publisher
(CONTENT_PUBLISH) never delivers it either.

Deterministic behavioral scenario on test doubles + a disposable SQLite
database (the ``db`` fixture). The scheduler's task-cancel DB flip is applied
through the same repository call the CLI command makes
(``cancel_collection_task``); generation is held behind an asyncio.Event by a
double standing in for ContentGenerationService, mirroring a stalled provider.
"""

from __future__ import annotations

import asyncio
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from tests.test_publish_service import PHONE, FakeClientPool
from tg_agent.models import (
    CollectionTaskStatus,
    CollectionTaskType,
    ContentGenerateTaskPayload,
    ContentPipeline,
    ContentPublishTaskPayload,
    PipelinePublishMode,
    PipelineRunTaskPayload,
    PipelineTarget,
)
from tg_agent.services.task_handlers import (
    ContentTaskHandler,
    PipelineTaskHandler,
    TaskHandlerContext,
)

CANCEL_WAIT_TIMEOUT_SEC = 5.0
HANDLER_TIMEOUT_SEC = 10.0


class _GatedGenerationService:
    """Test double: a generation whose provider response is held on an event.

    Mirrors the real lifecycle up to the boundary under test: the run row is
    created before the provider answers, saved and — for an AUTO pipeline —
    approved only after the response resumes (a MODERATED draft stays pending).
    """

    def __init__(
        self, db, release: asyncio.Event, *, publish_mode: str = "auto"
    ) -> None:
        self._db = db
        self.release = release
        self.publish_mode = publish_mode
        self.entered = asyncio.Event()
        self.run_id: int | None = None

    async def generate(self, pipeline, model=None, **kwargs):
        runs = self._db.repos.generation_runs
        run_id = await runs.create_run(pipeline.id, "offline prompt")
        await runs.set_status(run_id, "running")
        self.run_id = run_id
        self.entered.set()
        await self.release.wait()
        await runs.save_result(
            run_id,
            "offline publication",
            {"effective_publish_mode": self.publish_mode},
        )
        if self.publish_mode == "auto":
            await runs.set_moderation_status(
                run_id, "approved", origin="auto", actor="pipeline"
            )
        run = await runs.get(run_id)
        assert run is not None
        return run


class _InstantGenerationService:
    """Test double: generation completes at once (the fresh-retry control)."""

    def __init__(self, db) -> None:
        self._db = db

    async def generate(self, pipeline, model=None, **kwargs):
        runs = self._db.repos.generation_runs
        run_id = await runs.create_run(pipeline.id, "offline prompt")
        await runs.save_result(
            run_id, "retry publication", {"effective_publish_mode": "auto"}
        )
        await runs.set_moderation_status(
            run_id, "approved", origin="auto", actor="pipeline"
        )
        run = await runs.get(run_id)
        assert run is not None
        return run


class _CountingPool(FakeClientPool):
    """FakeClientPool that counts publish attempts reaching for a client.

    The resolver answers a real InputPeer so the sent-messages registry rows
    (accounting only) stay clean instead of logging cast warnings.
    """

    def __init__(self) -> None:
        super().__init__(should_succeed=True)
        self.send_attempts = 0

    @property
    def sent_texts(self) -> list[str]:
        """Every text the fake transport received, in send order."""
        return [
            sent["text"]
            for client in self._clients.values()
            for sent in client.sent_messages
        ]

    async def get_client_by_phone(self, phone, *, wait_for_flood=False):
        self.send_attempts += 1
        return await super().get_client_by_phone(phone, wait_for_flood=wait_for_flood)

    async def resolve_dialog_entity(self, session, phone, dialog_id, dialog_type) -> Any:
        from telethon import types

        return types.InputPeerUser(dialog_id, 1)


def _context(db, pool, tasks=None) -> TaskHandlerContext:
    from tg_agent.database.bundles import PipelineBundle

    return TaskHandlerContext(
        collector=MagicMock(),
        channel_bundle=MagicMock(),
        tasks=tasks if tasks is not None else db.repos.tasks,
        stop_event=asyncio.Event(),
        search_engine=MagicMock(),
        pipeline_bundle=PipelineBundle.from_database(db),
        db=db,
        client_pool=pool,
    )


async def _await_event(event: asyncio.Event, timeout: float, what: str) -> None:
    """asyncio.timeout, not wait_for(event.wait): the 3.11 unreleased-waiter
    hang class is banned by tests/test_asyncio_wait_conventions.py."""
    try:
        async with asyncio.timeout(timeout):
            await event.wait()
    except TimeoutError as exc:
        raise AssertionError(f"{what} never fired within {timeout}s") from exc


async def _add_pipeline(
    db, publish_mode: PipelinePublishMode = PipelinePublishMode.AUTO
) -> int:
    pipeline = ContentPipeline(
        name="cancel-race",
        prompt_template="p",
        publish_mode=publish_mode,
        generate_interval_minutes=60,
        ab_num_variants=1,
    )
    return await db.repos.content_pipelines.add(
        pipeline,
        [],
        [PipelineTarget(pipeline_id=0, phone=PHONE, dialog_id=42, dialog_type="user")],
    )


async def _running_task(
    db,
    task_type: CollectionTaskType,
    payload: ContentGenerateTaskPayload | PipelineRunTaskPayload,
) -> int:
    task_id = await db.repos.tasks.create_generic_task_if_inactive(
        task_type, payload=payload
    )
    await db.repos.tasks.update_collection_task(task_id, CollectionTaskStatus.RUNNING)
    return task_id


async def _setup_pipeline_and_task(db) -> tuple[int, int]:
    pipeline_id = await _add_pipeline(db)
    task_id = await _running_task(
        db, CollectionTaskType.CONTENT_GENERATE, ContentGenerateTaskPayload(pipeline_id=pipeline_id)
    )
    return pipeline_id, task_id


async def _setup_pipeline_run_task(
    db, publish_mode: PipelinePublishMode = PipelinePublishMode.AUTO
) -> tuple[int, int]:
    pipeline_id = await _add_pipeline(db, publish_mode)
    task_id = await _running_task(
        db, CollectionTaskType.PIPELINE_RUN, PipelineRunTaskPayload(pipeline_id=pipeline_id)
    )
    return pipeline_id, task_id


async def _run_generate_handler(
    db, pool, task_id, gen_double, *, module: str = "content", tasks=None
) -> None:
    """Drive the CONTENT_GENERATE handler, or the PIPELINE_RUN one
    (``module="pipeline"``), with the generation service swapped for a double
    and, when given, ``tasks`` standing in for the repository it talks to."""
    task = await db.repos.tasks.get_collection_task(task_id)
    assert task is not None
    handler_cls = PipelineTaskHandler if module == "pipeline" else ContentTaskHandler
    with patch(
        f"tg_agent.services.task_handlers.{module}.build_content_generation_service",
        AsyncMock(return_value=gen_double),
    ):
        await asyncio.wait_for(
            handler_cls(_context(db, pool, tasks)).handle(task), HANDLER_TIMEOUT_SEC
        )


async def _run_held_generation(
    db, pool, task_id, gen: _GatedGenerationService, *, cancel: bool, module: str, tasks=None
) -> None:
    """Drive a handler with the generation held; cancel the task mid-hold when
    asked, then release the generation and wait for the handler to end."""
    handler_done = asyncio.Event()

    async def _drive() -> None:
        await _run_generate_handler(db, pool, task_id, gen, module=module, tasks=tasks)
        handler_done.set()

    driver = asyncio.create_task(_drive())
    await _await_event(gen.entered, CANCEL_WAIT_TIMEOUT_SEC, "generation gate entry")
    if cancel:
        assert await db.repos.tasks.cancel_collection_task(task_id) is True
    gen.release.set()
    await _await_event(handler_done, HANDLER_TIMEOUT_SEC, "handler completion")
    await asyncio.wait_for(driver, HANDLER_TIMEOUT_SEC)


async def _run_publish_batch(db, pool, pipeline_id: int) -> int:
    """Enqueue and run the queued CONTENT_PUBLISH batch for one pipeline."""
    publish_task_id = await db.repos.tasks.create_generic_task_if_inactive(
        CollectionTaskType.CONTENT_PUBLISH,
        payload=ContentPublishTaskPayload(pipeline_id=pipeline_id),
    )
    assert publish_task_id is not None
    publish_task = await db.repos.tasks.get_collection_task(publish_task_id)
    assert publish_task is not None
    await ContentTaskHandler(_context(db, pool)).handle_content_publish(publish_task)
    return publish_task_id


async def _published_state(db, run_id: int) -> tuple[object, list[str] | None]:
    run = await db.repos.generation_runs.get(run_id)
    assert run is not None
    targets = (run.metadata or {}).get("published_targets")
    return run.published_at, targets


async def test_cancel_during_generation_prevents_publication(db):
    """#2043: cancel confirmed before transmission → no publish after resume."""
    pool = _CountingPool()
    release = asyncio.Event()
    gen = _GatedGenerationService(db, release)
    _pipeline_id, task_id = await _setup_pipeline_and_task(db)

    handler_done = asyncio.Event()

    async def _drive() -> None:
        await _run_generate_handler(db, pool, task_id, gen)
        handler_done.set()

    driver = asyncio.create_task(_drive())
    await _await_event(gen.entered, CANCEL_WAIT_TIMEOUT_SEC, "generation gate entry")
    # Generation is held; nothing has been sent yet.
    assert pool.send_attempts == 0

    cancelled = await db.repos.tasks.cancel_collection_task(task_id)
    assert cancelled is True, "cancel must be accepted before any publication"
    assert pool.send_attempts == 0

    release.set()
    await _await_event(handler_done, HANDLER_TIMEOUT_SEC, "handler completion")
    await asyncio.wait_for(driver, HANDLER_TIMEOUT_SEC)

    assert gen.run_id is not None
    published_at, published_targets = await _published_state(db, gen.run_id)
    # Zero send attempts, no published output/target for the cancelled task.
    assert pool.send_attempts == 0
    assert published_at is None
    assert not published_targets

    task_row = await db.repos.tasks.get_collection_task(task_id)
    assert task_row is not None
    assert task_row.status == CollectionTaskStatus.CANCELLED
    # Generation itself did finish and was saved; only the publication is
    # withheld. Since #2194 the cancellation also withdraws the draft from the
    # publish-eligible state, so no later batch publisher can deliver it.
    run = await db.repos.generation_runs.get(gen.run_id)
    assert run is not None
    assert run.status == "completed"
    assert run.moderation_status == "rejected"
    # The withdrawal is the operator's decision (provenance #1315): a human
    # origin no automatic re-approval may override.
    assert run.moderation_origin == "human"


async def test_no_cancel_publishes_exactly_once(db):
    """Control: the same flow without cancellation delivers one publication."""
    pool = _CountingPool()
    release = asyncio.Event()
    gen = _GatedGenerationService(db, release)
    _pipeline_id, task_id = await _setup_pipeline_and_task(db)

    handler_done = asyncio.Event()

    async def _drive() -> None:
        await _run_generate_handler(db, pool, task_id, gen)
        handler_done.set()

    driver = asyncio.create_task(_drive())
    await _await_event(gen.entered, CANCEL_WAIT_TIMEOUT_SEC, "generation gate entry")
    release.set()
    await _await_event(handler_done, HANDLER_TIMEOUT_SEC, "handler completion")
    await asyncio.wait_for(driver, HANDLER_TIMEOUT_SEC)

    assert gen.run_id is not None
    published_at, published_targets = await _published_state(db, gen.run_id)
    assert pool.send_attempts == 1
    assert published_at is not None
    assert published_targets == [f"{PHONE}:42"]

    task_row = await db.repos.tasks.get_collection_task(task_id)
    assert task_row is not None
    assert task_row.status == CollectionTaskStatus.COMPLETED


async def test_fresh_retry_after_cancellation_publishes_once(db):
    """A freshly requested retry after the cancellation delivers exactly one
    post — the cancelled task contributes zero sends, nothing is duplicated."""
    pool = _CountingPool()
    release = asyncio.Event()
    gen = _GatedGenerationService(db, release)
    pipeline_id, task_id = await _setup_pipeline_and_task(db)
    cancelled_run_id: list[int | None] = []

    handler_done = asyncio.Event()

    async def _drive() -> None:
        await _run_generate_handler(db, pool, task_id, gen)
        handler_done.set()

    driver = asyncio.create_task(_drive())
    await _await_event(gen.entered, CANCEL_WAIT_TIMEOUT_SEC, "generation gate entry")
    assert await db.repos.tasks.cancel_collection_task(task_id) is True
    release.set()
    await _await_event(handler_done, HANDLER_TIMEOUT_SEC, "handler completion")
    await asyncio.wait_for(driver, HANDLER_TIMEOUT_SEC)
    cancelled_run_id.append(gen.run_id)

    # Fresh retry: a new CONTENT_GENERATE task for the same pipeline (dedup
    # admits it — the cancelled row is not active) with instant generation.
    retry_task_id = await db.repos.tasks.create_generic_task_if_inactive(
        CollectionTaskType.CONTENT_GENERATE,
        payload=ContentGenerateTaskPayload(pipeline_id=pipeline_id),
    )
    assert retry_task_id is not None
    assert retry_task_id != task_id
    await db.repos.tasks.update_collection_task(retry_task_id, CollectionTaskStatus.RUNNING)
    await _run_generate_handler(db, pool, retry_task_id, _InstantGenerationService(db))

    assert pool.send_attempts == 1
    assert cancelled_run_id[0] is not None
    cancelled_at, cancelled_targets = await _published_state(db, cancelled_run_id[0])
    assert cancelled_at is None and not cancelled_targets

    runs = await db.repos.generation_runs.list_by_pipeline(pipeline_id)
    published = [r for r in runs if r.published_at is not None]
    assert len(published) == 1, "exactly one published record in total"

    retry_row = await db.repos.tasks.get_collection_task(retry_task_id)
    assert retry_row is not None
    assert retry_row.status == CollectionTaskStatus.COMPLETED


async def test_batch_publication_does_not_send_an_auto_run_cancelled_during_generation(db):
    """#2194: a queued CONTENT_PUBLISH batch must not deliver the draft of a
    generation whose task was cancelled — while an independently approved
    control draft on the same pipeline is still sent, exactly once."""
    pool = _CountingPool()
    release = asyncio.Event()
    gen = _GatedGenerationService(db, release)
    pipeline_id, task_id = await _setup_pipeline_and_task(db)

    handler_done = asyncio.Event()

    async def _drive() -> None:
        await _run_generate_handler(db, pool, task_id, gen)
        handler_done.set()

    driver = asyncio.create_task(_drive())
    await _await_event(gen.entered, CANCEL_WAIT_TIMEOUT_SEC, "generation gate entry")
    assert await db.repos.tasks.cancel_collection_task(task_id) is True
    release.set()
    await _await_event(handler_done, HANDLER_TIMEOUT_SEC, "handler completion")
    await asyncio.wait_for(driver, HANDLER_TIMEOUT_SEC)
    cancelled_run_id = gen.run_id
    assert cancelled_run_id is not None

    # Independent control draft on the same pipeline, approved without the
    # cancelled task (a human approval, as the moderation CLI does).
    runs = db.repos.generation_runs
    control_run_id = await runs.create_run(pipeline_id, "offline prompt")
    await runs.save_result(
        control_run_id, "retry publication", {"effective_publish_mode": "auto"}
    )
    await runs.set_moderation_status(control_run_id, "approved", origin="human", actor="test")

    publish_task_id = await db.repos.tasks.create_generic_task_if_inactive(
        CollectionTaskType.CONTENT_PUBLISH,
        payload=ContentPublishTaskPayload(pipeline_id=pipeline_id),
    )
    assert publish_task_id is not None
    publish_task = await db.repos.tasks.get_collection_task(publish_task_id)
    assert publish_task is not None
    await ContentTaskHandler(_context(db, pool)).handle_content_publish(publish_task)

    # Only the control reached a client, exactly once.
    assert pool.send_attempts == 1
    cancelled_at, cancelled_targets = await _published_state(db, cancelled_run_id)
    assert cancelled_at is None
    assert not cancelled_targets
    control_at, control_targets = await _published_state(db, control_run_id)
    assert control_at is not None
    assert control_targets == [f"{PHONE}:42"]

    # The cancelled generation's output stays saved...
    cancelled_run = await runs.get(cancelled_run_id)
    assert cancelled_run is not None
    assert cancelled_run.generated_text == "offline publication"
    # ...but it is no longer publish-eligible, so no later batch pass picks it.
    assert cancelled_run.moderation_status == "rejected"

    publish_row = await db.repos.tasks.get_collection_task(publish_task_id)
    assert publish_row is not None
    assert publish_row.status == CollectionTaskStatus.COMPLETED


async def test_batch_publication_skips_a_pipeline_run_cancelled_during_generation(db):
    """#2208: a PIPELINE_RUN task cancelled while its generation is held saves
    an AUTO-approved draft. The queued CONTENT_PUBLISH batch must not deliver
    it — while an independently approved control draft on the same pipeline is
    still sent, exactly once."""
    pool = _CountingPool()
    gen = _GatedGenerationService(db, asyncio.Event())
    pipeline_id, task_id = await _setup_pipeline_run_task(db)

    await _run_held_generation(db, pool, task_id, gen, cancel=True, module="pipeline")
    cancelled_run_id = gen.run_id
    assert cancelled_run_id is not None

    # Independent control draft on the same pipeline, approved without the
    # cancelled task (a human approval, as the moderation CLI does).
    runs = db.repos.generation_runs
    control_run_id = await runs.create_run(pipeline_id, "offline prompt")
    await runs.save_result(
        control_run_id, "control publication", {"effective_publish_mode": "auto"}
    )
    await runs.set_moderation_status(control_run_id, "approved", origin="human", actor="test")

    await _run_publish_batch(db, pool, pipeline_id)

    # Only the control reached the transport; the cancelled draft did not.
    assert pool.sent_texts == ["control publication"]
    cancelled_run = await runs.get(cancelled_run_id)
    assert cancelled_run is not None
    assert cancelled_run.published_at is None
    assert not (cancelled_run.metadata or {}).get("published_targets")
    # The output stays saved, but withdrawn as the operator's decision.
    assert cancelled_run.status == "completed"
    assert cancelled_run.generated_text == "offline publication"
    assert cancelled_run.moderation_status == "rejected"
    assert cancelled_run.moderation_origin == "human"
    journal = await db.repos.decisions.history(
        "generation_run", cancelled_run_id, field="moderation_status"
    )
    assert [(d.old_value, d.new_value, d.origin, d.actor) for d in journal] == [
        ("approved", "rejected", "human", "scheduler:task-cancel")
    ]

    task_row = await db.repos.tasks.get_collection_task(task_id)
    assert task_row is not None
    assert task_row.status == CollectionTaskStatus.CANCELLED


async def test_batch_publication_delivers_an_uncancelled_pipeline_run_once(db):
    """Control: the same flow without a cancellation — the run of the same
    pipeline is delivered exactly once and its task completes."""
    pool = _CountingPool()
    gen = _GatedGenerationService(db, asyncio.Event())
    pipeline_id, task_id = await _setup_pipeline_run_task(db)

    await _run_held_generation(db, pool, task_id, gen, cancel=False, module="pipeline")
    run_id = gen.run_id
    assert run_id is not None
    assert pool.sent_texts == []

    await _run_publish_batch(db, pool, pipeline_id)

    assert pool.sent_texts == ["offline publication"]
    run = await db.repos.generation_runs.get(run_id)
    assert run is not None
    assert run.published_at is not None
    assert (run.metadata or {}).get("published_targets") == [f"{PHONE}:42"]
    task_row = await db.repos.tasks.get_collection_task(task_id)
    assert task_row is not None
    assert task_row.status == CollectionTaskStatus.COMPLETED


async def test_cancelled_pipeline_run_leaves_a_moderated_draft_to_the_moderator(db):
    """Scope: the withdrawal is for the AUTO draft alone (#2194's contract). A
    MODERATED draft awaits a human either way — a cancelled task leaves it
    pending and untouched."""
    pool = _CountingPool()
    gen = _GatedGenerationService(db, asyncio.Event(), publish_mode="moderated")
    _pipeline_id, task_id = await _setup_pipeline_run_task(db, PipelinePublishMode.MODERATED)

    await _run_held_generation(db, pool, task_id, gen, cancel=True, module="pipeline")

    assert pool.sent_texts == []
    assert gen.run_id is not None
    run = await db.repos.generation_runs.get(gen.run_id)
    assert run is not None
    assert run.status == "completed"
    assert run.moderation_status == "pending"
    assert run.moderation_origin == "auto"


class _CancelBeforeCompletionWrite:
    """The real tasks repository, with the cancellation landing right before
    the handler's COMPLETED write — after the gate has read the row."""

    def __init__(self, repo) -> None:
        self._repo = repo

    def __getattr__(self, name):
        return getattr(self._repo, name)

    async def update_collection_task(self, task_id, status, *args, **kwargs):
        if status == CollectionTaskStatus.COMPLETED:
            assert await self._repo.cancel_collection_task(task_id) is True
        return await self._repo.update_collection_task(task_id, status, *args, **kwargs)


@pytest.mark.parametrize(
    "publish_mode",
    [PipelinePublishMode.AUTO, PipelinePublishMode.MODERATED],
    ids=["auto", "moderated"],
)
async def test_pipeline_run_cancelled_before_its_completion_write_stays_unpublished(
    db, publish_mode
):
    """A cancellation that lands just before the handler's COMPLETED write, past
    the gate: the #633 guard refuses that write (rowcount 0), and the handler
    consults the gate again on the refusal. The batch delivers nothing of the
    task — an AUTO draft is withdrawn, a MODERATED one is left to the moderator."""
    pool = _CountingPool()
    gen = _GatedGenerationService(db, asyncio.Event(), publish_mode=publish_mode.value)
    pipeline_id, task_id = await _setup_pipeline_run_task(db, publish_mode)
    gen.release.set()

    await _run_generate_handler(
        db,
        pool,
        task_id,
        gen,
        module="pipeline",
        tasks=_CancelBeforeCompletionWrite(db.repos.tasks),
    )

    await _run_publish_batch(db, pool, pipeline_id)
    assert pool.sent_texts == []

    assert gen.run_id is not None
    run = await db.repos.generation_runs.get(gen.run_id)
    assert run is not None
    assert run.status == "completed"
    assert run.published_at is None
    expected = (
        ("rejected", "human")
        if publish_mode == PipelinePublishMode.AUTO
        else ("pending", "auto")
    )
    assert (run.moderation_status, run.moderation_origin) == expected

    task_row = await db.repos.tasks.get_collection_task(task_id)
    assert task_row is not None
    assert task_row.status == CollectionTaskStatus.CANCELLED


class _RefusingCompletionWrite:
    """The real tasks repository, whose COMPLETED write raises — a busy
    database at the moment the handler finishes."""

    def __init__(self, repo) -> None:
        self._repo = repo

    def __getattr__(self, name):
        return getattr(self._repo, name)

    async def update_collection_task(self, task_id, status, *args, **kwargs):
        if status == CollectionTaskStatus.COMPLETED:
            raise RuntimeError("database is locked")
        return await self._repo.update_collection_task(task_id, status, *args, **kwargs)


async def test_pipeline_run_cancelled_during_generation_is_withdrawn_when_the_completion_write_fails(
    db,
):
    """Why the gate also runs before the COMPLETED write: a task cancelled while
    its generation ran has its AUTO draft withdrawn before that write is tried.
    The refusal path alone would need the write's answer — here the write
    raises, and the draft is already withdrawn, not left to the failure path."""
    pool = _CountingPool()
    gen = _GatedGenerationService(db, asyncio.Event())
    pipeline_id, task_id = await _setup_pipeline_run_task(db)

    await _run_held_generation(
        db,
        pool,
        task_id,
        gen,
        cancel=True,
        module="pipeline",
        tasks=_RefusingCompletionWrite(db.repos.tasks),
    )

    assert gen.run_id is not None
    run = await db.repos.generation_runs.get(gen.run_id)
    assert run is not None
    assert run.status == "completed"
    assert (run.moderation_status, run.moderation_origin) == ("rejected", "human")

    await _run_publish_batch(db, pool, pipeline_id)
    assert pool.sent_texts == []
