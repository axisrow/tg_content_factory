"""Regressions for #2292: a placeholder is not a generation.

Automatic publishing sent ``DRAFT (default provider): …`` to a test channel
although nothing had been generated. ``get_provider_callable`` answers a model
that is not registered — or no model at all when no provider is registered —
with the registry's default stub, which echoes the prompt; the echo was saved
as a completed run, AUTO-approved and published.

Behavioral scenarios on the production wiring over the ``db`` fixture: the task
handlers, ``build_content_generation_service``, ``ContentGenerationService``, a
real ``RuntimeProviderRegistry`` and ``PublishService`` run as real code. The
Telegram pool is the double that records sends; the search engine returns no
context; the registry sees an empty environment, so nothing is registered
unless the test registers it.
"""

from __future__ import annotations

import asyncio
from unittest.mock import MagicMock

import pytest

from tests.content_cycle_helpers import _make_search_engine
from tests.test_content_generate_cancel_publish import (
    _CountingPool,
    _run_publish_batch,
    _running_task,
)
from tests.test_publish_service import PHONE
from tg_agent.database.bundles import PipelineBundle
from tg_agent.models import (
    CollectionTaskStatus,
    CollectionTaskType,
    ContentGenerateTaskPayload,
    ContentPipeline,
    GenerationRun,
    PipelineGraph,
    PipelineNode,
    PipelineNodeType,
    PipelinePublishMode,
    PipelineRunTaskPayload,
    PipelineTarget,
)
from tg_agent.services.provider_service import RuntimeProviderRegistry
from tg_agent.services.task_handlers import (
    ContentTaskHandler,
    PipelineTaskHandler,
    TaskHandlerContext,
)

GENERATED_TEXT = "offline publication"
UNREGISTERED_MODEL = "not-a-registered-model"

NO_PROVIDER = (
    "No LLM provider is registered (only the default stub, which echoes the prompt "
    "instead of generating). Add one with `tg-agent provider add` or set an API key "
    "env var (e.g. OPENAI_API_KEY)."
)
UNREGISTERED = (
    f"Model/provider '{UNREGISTERED_MODEL}' is not registered. Available providers: offline."
)
PLACEHOLDER_REFUSED = "Run text is the default-provider placeholder, not generated content"


def _registry(*, with_provider: bool) -> RuntimeProviderRegistry:
    """A real registry over an empty environment: the stub alone, or the stub
    behind one registered provider named ``offline``."""
    registry = RuntimeProviderRegistry(env={})

    async def offline(prompt=None, **kwargs):
        return GENERATED_TEXT

    if with_provider:
        registry.register_provider("offline", offline)
    return registry


async def _stub_answer(prompt: str) -> str:
    """What the registry's stub answers — the placeholder exactly as written."""
    return await RuntimeProviderRegistry(env={}).get_provider_callable(None)(prompt=prompt)


def _context(db, pool, registry) -> TaskHandlerContext:
    """The handlers' context as the worker builds it, with the registry where
    ``resolve_llm_provider_service`` reads it."""
    return TaskHandlerContext(
        collector=MagicMock(),
        channel_bundle=MagicMock(),
        tasks=db.repos.tasks,
        stop_event=asyncio.Event(),
        search_engine=_make_search_engine(),
        pipeline_bundle=PipelineBundle.from_database(db),
        db=db,
        client_pool=pool,
        llm_provider_service=registry,
    )


async def _add_pipeline(db, *, llm_model: str | None = None, graph: PipelineGraph | None = None) -> int:
    """A legacy chain with one target, or — given ``graph`` — a DAG without one."""
    pipeline = ContentPipeline(
        name="no-llm" if graph is not None else "placeholder",
        prompt_template="." if graph is not None else "Summarize: {source_messages}",
        llm_model=llm_model,
        pipeline_json=graph,
        publish_mode=PipelinePublishMode.MODERATED if graph is not None else PipelinePublishMode.AUTO,
    )
    targets = (
        []
        if graph is not None
        else [PipelineTarget(pipeline_id=0, phone=PHONE, dialog_id=42, dialog_type="user")]
    )
    return await db.repos.content_pipelines.add(pipeline, [], targets)


async def _handle(db, pool, registry, task_id: int, handler_cls) -> None:
    task = await db.repos.tasks.get_collection_task(task_id)
    assert task is not None
    await handler_cls(_context(db, pool, registry)).handle(task)


async def _task_row(db, task_id: int):
    row = await db.repos.tasks.get_collection_task(task_id)
    assert row is not None
    return row


async def _only_run(db, pipeline_id: int) -> GenerationRun:
    runs = await db.repos.generation_runs.list_by_pipeline(pipeline_id)
    assert len(runs) == 1, "one generation run per task"
    run = runs[0]
    assert run is not None
    return run


async def _generate_task(db, pipeline_id: int) -> int:
    return await _running_task(
        db, CollectionTaskType.CONTENT_GENERATE, ContentGenerateTaskPayload(pipeline_id=pipeline_id)
    )


@pytest.mark.parametrize(
    ("llm_model", "with_provider", "reason"),
    [(None, False, NO_PROVIDER), (UNREGISTERED_MODEL, True, UNREGISTERED)],
    ids=["no-provider", "unregistered-model"],
)
async def test_unavailable_provider_publishes_nothing(db, llm_model, with_provider, reason):
    """#2292: with no provider behind the pipeline's model the automatic
    publication sends nothing. The stub's echo is neither saved nor approved,
    and the task and the run both say why."""
    pool = _CountingPool()
    pipeline_id = await _add_pipeline(db, llm_model=llm_model)
    task_id = await _generate_task(db, pipeline_id)

    await _handle(db, pool, _registry(with_provider=with_provider), task_id, ContentTaskHandler)

    assert pool.sent_texts == []
    assert pool.send_attempts == 0
    row = await _task_row(db, task_id)
    assert (row.status, row.error) == (CollectionTaskStatus.FAILED, reason)
    run = await _only_run(db, pipeline_id)
    assert run.status == "failed"
    assert run.generated_text is None
    assert (run.moderation_status, run.published_at) == ("pending", None)
    assert run.metadata == {"error": reason}


async def test_pipeline_run_with_no_provider_leaves_nothing_for_the_batch_publisher(db):
    """#2292 on the PIPELINE_RUN task, which publishes nothing itself: the run
    is not approved, so the queued CONTENT_PUBLISH batch has nothing to deliver
    and does not fail on a draft that can never go out."""
    pool = _CountingPool()
    pipeline_id = await _add_pipeline(db)
    task_id = await _running_task(
        db, CollectionTaskType.PIPELINE_RUN, PipelineRunTaskPayload(pipeline_id=pipeline_id)
    )

    await _handle(db, pool, _registry(with_provider=False), task_id, PipelineTaskHandler)

    assert pool.sent_texts == []
    row = await _task_row(db, task_id)
    assert (row.status, row.error) == (CollectionTaskStatus.FAILED, NO_PROVIDER)
    run = await _only_run(db, pipeline_id)
    assert (run.status, run.moderation_status, run.published_at) == ("failed", "pending", None)

    publish_task_id = await _run_publish_batch(db, pool, pipeline_id)

    assert pool.sent_texts == []
    publish_row = await _task_row(db, publish_task_id)
    assert (publish_row.status, publish_row.note) == (
        CollectionTaskStatus.COMPLETED,
        "No approved runs to publish",
    )


@pytest.mark.parametrize("llm_model", [None, "offline"], ids=["first-provider", "named-provider"])
async def test_a_generated_result_is_published_once(db, llm_model):
    """Control: a registered provider's text is published as before — exactly
    one post, whichever way the pipeline names the provider."""
    pool = _CountingPool()
    pipeline_id = await _add_pipeline(db, llm_model=llm_model)
    task_id = await _generate_task(db, pipeline_id)

    await _handle(db, pool, _registry(with_provider=True), task_id, ContentTaskHandler)

    assert pool.sent_texts == [GENERATED_TEXT]
    row = await _task_row(db, task_id)
    assert (row.status, row.error) == (CollectionTaskStatus.COMPLETED, None)
    run = await _only_run(db, pipeline_id)
    assert run.generated_text == GENERATED_TEXT
    assert run.status == "completed"
    assert run.moderation_status == "published"
    assert run.published_at is not None


async def _approved_run(db, pipeline_id: int, text: str) -> int:
    runs = db.repos.generation_runs
    run_id = await runs.create_run(pipeline_id, "offline prompt")
    await runs.save_result(run_id, text, {"effective_publish_mode": "auto"})
    await runs.set_moderation_status(run_id, "approved", origin="human", actor="moderator")
    return run_id


@pytest.mark.parametrize("prompt", ["offline prompt", ""], ids=["prompt", "empty-prompt"])
async def test_a_stored_placeholder_is_refused_at_the_publish_boundary(db, prompt):
    """A run that already carries the placeholder — written by an older build
    and approved since — is not delivered, whatever prompt the stub echoed: the
    echo of an empty prompt is the bare prefix, trailing space included. The
    batch names the reason, and the run is left as it was."""
    pool = _CountingPool()
    pipeline_id = await _add_pipeline(db)
    run_id = await _approved_run(db, pipeline_id, await _stub_answer(prompt))

    publish_task_id = await _run_publish_batch(db, pool, pipeline_id)

    assert pool.sent_texts == []
    row = await _task_row(db, publish_task_id)
    assert row.status == CollectionTaskStatus.FAILED
    assert row.error == f"Published 0/1 runs; failures: run {run_id}: {PLACEHOLDER_REFUSED}"
    run = await db.repos.generation_runs.get(run_id)
    assert run is not None
    assert (run.status, run.moderation_status, run.published_at) == ("completed", "approved", None)
    assert not (run.metadata or {}).get("published_targets")


@pytest.mark.parametrize(
    "text",
    [
        "Как выглядит заглушка: DRAFT (default provider): … — это не пост.",
        "DRAFT: пост, который провайдер начал со слова черновика.",
    ],
    ids=["mid-text", "draft-prefix"],
)
async def test_text_that_only_mentions_the_placeholder_is_published(db, text):
    """Scope of the refusal: it is the stub's whole prefix that is refused —
    not the phrase inside a post, and not the word a post may start with."""
    pool = _CountingPool()
    pipeline_id = await _add_pipeline(db)
    run_id = await _approved_run(db, pipeline_id, text)

    publish_task_id = await _run_publish_batch(db, pool, pipeline_id)

    assert pool.sent_texts == [text]
    row = await _task_row(db, publish_task_id)
    assert (row.status, row.error) == (CollectionTaskStatus.COMPLETED, None)
    run = await db.repos.generation_runs.get(run_id)
    assert run is not None
    assert run.published_at is not None


async def test_a_pipeline_with_an_llm_node_and_no_provider_fails_before_the_graph_runs(db):
    """A DAG that does call an LLM is refused before its graph runs: the stub
    never reaches the LLM node, so no echo is saved and no draft is left for
    a moderator or the batch publisher."""
    pool = _CountingPool()
    graph = PipelineGraph(
        nodes=[PipelineNode(id="gen", type=PipelineNodeType.LLM_GENERATE, name="Generate", config={})],
        edges=[],
    )
    pipeline_id = await _add_pipeline(db, graph=graph)
    task_id = await _running_task(
        db, CollectionTaskType.PIPELINE_RUN, PipelineRunTaskPayload(pipeline_id=pipeline_id)
    )

    await _handle(db, pool, _registry(with_provider=False), task_id, PipelineTaskHandler)

    assert pool.sent_texts == []
    row = await _task_row(db, task_id)
    assert (row.status, row.error) == (CollectionTaskStatus.FAILED, NO_PROVIDER)
    run = await _only_run(db, pipeline_id)
    assert run.status == "failed"
    assert run.generated_text is None
    assert (run.moderation_status, run.metadata) == ("pending", {"error": NO_PROVIDER})


@pytest.mark.parametrize("llm_model", [None, UNREGISTERED_MODEL], ids=["no-model", "named-model"])
async def test_a_pipeline_without_an_llm_node_needs_no_provider(db, llm_model):
    """Scope of the refusal: only a pipeline that calls an LLM needs a provider.
    A DAG without an LLM node runs with the stub alone registered, whatever
    model its row names — the model is never asked."""
    pool = _CountingPool()
    graph = PipelineGraph(
        nodes=[PipelineNode(id="react", type=PipelineNodeType.REACT, name="React", config={})],
        edges=[],
    )
    pipeline_id = await _add_pipeline(db, llm_model=llm_model, graph=graph)
    task_id = await _running_task(
        db,
        CollectionTaskType.PIPELINE_RUN,
        PipelineRunTaskPayload(pipeline_id=pipeline_id, dry_run=True),
    )

    await _handle(db, pool, _registry(with_provider=False), task_id, PipelineTaskHandler)

    row = await _task_row(db, task_id)
    assert (row.status, row.error) == (CollectionTaskStatus.COMPLETED, None)
    run = await _only_run(db, pipeline_id)
    assert run.status == "completed"
