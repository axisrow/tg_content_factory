"""Tests for ContentGenerationService edge cases and collaborator interactions."""
from __future__ import annotations

import asyncio
from datetime import datetime, timezone
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from tests.helpers import fast_llm_error_recovery
from tg_agent.models import (
    ContentPipeline,
    GenerationRun,
    Message,
    PipelineGenerationBackend,
    PipelineGraph,
    PipelineNode,
    PipelineNodeType,
    PipelinePublishMode,
    SearchResult,
)
from tg_agent.services.content_generation_service import ContentGenerationService

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _make_msg(text="Hello world"):
    return Message(
        id=1,
        channel_id=10,
        message_id=42,
        sender_id=None,
        sender_name="Alice",
        text=text,
        date=datetime.now(timezone.utc),
        collected_at=None,
        channel_title="TestChannel",
        channel_username="testchan",
    )


class DummySearchEngine:
    def __init__(self, messages=None):
        self._messages = messages or []

    async def search_hybrid(self, query, **kwargs):
        return SearchResult(messages=self._messages, total=len(self._messages), query=query)


class FakeGenerationRunsRepo:
    def __init__(self):
        self._runs = {}
        self._next_id = 1

    async def create_run(self, pipeline_id, prompt):
        run_id = self._next_id
        self._next_id += 1
        run = GenerationRun(
            id=run_id,
            pipeline_id=pipeline_id,
            prompt=prompt,
            status="pending",
            generated_text=None,
            metadata=None,
            moderation_status="pending",
        )
        self._runs[run_id] = run
        return run_id

    async def set_status(self, run_id, status, metadata=None):
        if run_id in self._runs:
            self._runs[run_id].status = status

    async def set_moderation_status(self, run_id, status, *, origin="auto", actor=None, reason=None):
        if run_id in self._runs:
            self._runs[run_id].moderation_status = status

    async def save_result(self, run_id, generated_text, metadata=None):
        if run_id in self._runs:
            self._runs[run_id].generated_text = generated_text
            self._runs[run_id].metadata = metadata

    async def set_image_url(self, run_id, image_url):
        if run_id in self._runs:
            self._runs[run_id].image_url = image_url

    async def find_orphan_image(self, pipeline_id, exclude_run_id=None):
        # Mirror the production contract: the most recent FAILED run of this
        # pipeline that already paid for an image, as (run_id, url). Newest
        # first. Only 'failed' runs — a completed-but-unpublished run's image
        # belongs to that post.
        for run in sorted(self._runs.values(), key=lambda r: r.id, reverse=True):
            if run.id == exclude_run_id:
                continue
            if run.pipeline_id != pipeline_id:
                continue
            if run.status != "failed":
                continue
            if not run.image_url:
                continue
            return (run.id, run.image_url)
        return None

    async def claim_orphan_image(self, source_run_id, target_run_id, image_url):
        # Transfer the paid image onto the retry run and consume it on the
        # source so it cannot be re-inherited by a later scheduled post.
        if target_run_id in self._runs:
            self._runs[target_run_id].image_url = image_url
        if source_run_id in self._runs:
            self._runs[source_run_id].image_url = None

    async def get(self, run_id):
        return self._runs.get(run_id)

    async def set_quality_score(self, run_id, score, issues=None):
        if run_id in self._runs:
            self._runs[run_id].quality_score = score
            self._runs[run_id].quality_issues = issues


class FakeRepos:
    def __init__(self):
        self.generation_runs = FakeGenerationRunsRepo()


class FakeDB:
    def __init__(self):
        self.repos = FakeRepos()
        self._settings = {}

    async def execute(self, sql, params=()):
        return None

    async def execute_write(self, sql, params=()):
        # Stub for Database.execute_write — matches the production
        # facade contract (issue #569). Tests that need to track
        # calls override this in their TrackingDB subclass.
        return None

    async def get_setting(self, key):
        return self._settings.get(key)


class FakeDraftNotificationService:
    def __init__(self):
        self.calls = []

    async def notify_new_draft(self, run, pipeline):
        self.calls.append((run, pipeline))
        return True


class FakeQualityService:
    def __init__(self, overall=0.81, issues=None):
        self.overall = overall
        self.issues = issues or ["weak hook"]
        self.calls = []

    async def score_content(self, text, model=None):
        from tg_agent.services.quality_scoring_service import QualityScore

        self.calls.append((text, model))
        return QualityScore(
            relevance=self.overall,
            language_quality=self.overall,
            informativeness=self.overall,
            structure=self.overall,
            overall=self.overall,
            issues=self.issues,
        )


class FakeImageService:
    def __init__(self, url="https://img.example/gen.png"):
        self.url = url
        self.calls = []

    async def generate(self, model, text):
        self.calls.append((model, text))
        return self.url


def _provider(text="GENERATED OUTPUT"):
    async def fn(prompt=None, **kwargs):
        return text
    return fn


def _patch_provider(provider_fn):
    """Patch ProviderConfigService.get_provider_callable to return provider_fn."""
    from tg_agent.services import provider_service

    original = getattr(provider_service.RuntimeProviderRegistry, "get_provider_callable", None)

    def replacement(self, model):
        return provider_fn

    provider_service.RuntimeProviderRegistry.get_provider_callable = replacement
    return original


def _restore_provider(original):
    from tg_agent.services import provider_service

    if original:
        provider_service.RuntimeProviderRegistry.get_provider_callable = original
    else:
        del provider_service.RuntimeProviderRegistry.get_provider_callable


# ---------------------------------------------------------------------------
# Tests: set_status failure -> run marked failed
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_generate_set_status_failure_marks_run_failed():
    """If set_status('running') raises, run should be marked 'failed'."""
    engine = DummySearchEngine([_make_msg()])
    db = FakeDB()

    original_set_status = db.repos.generation_runs.set_status
    call_count = [0]

    async def flaky_set_status(run_id, status):
        call_count[0] += 1
        if call_count[0] == 1:
            raise RuntimeError("DB locked")
        await original_set_status(run_id, status)

    db.repos.generation_runs.set_status = flaky_set_status

    service = ContentGenerationService(db, engine)
    pipeline = ContentPipeline(
        id=1,
        name="Test",
        prompt_template="prompt",
        llm_model="m",
        generation_backend=PipelineGenerationBackend.CHAIN,
        publish_mode=PipelinePublishMode.MODERATED,
    )

    orig = _patch_provider(_provider())
    try:
        with pytest.raises(RuntimeError, match="DB locked"):
            await service.generate(pipeline)
    finally:
        _restore_provider(orig)


# ---------------------------------------------------------------------------
# Tests: publish_reply metadata + reply_to_message_id
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_generate_publish_reply_and_reply_to_id():
    """publish_reply and reply_to_message_id should be stored in metadata."""
    engine = DummySearchEngine([_make_msg()])
    db = FakeDB()
    service = ContentGenerationService(db, engine)

    pipeline = ContentPipeline(
        id=1,
        name="Test",
        prompt_template="prompt",
        llm_model="m",
        generation_backend=PipelineGenerationBackend.CHAIN,
        publish_mode=PipelinePublishMode.MODERATED,
        pipeline_json=PipelineGraph(nodes=[], edges=[]),
    )

    orig = _patch_provider(_provider())
    from tg_agent.services import pipeline_executor

    original_execute = getattr(pipeline_executor.PipelineExecutor, "execute", None)
    pipeline_executor.PipelineExecutor.execute = AsyncMock(
        return_value={
            "generated_text": "text",
            "publish_reply": True,
            "reply_to_message_id": 42,
        }
    )
    try:
        run = await service.generate(pipeline)
        assert run.metadata["publish_reply"] is True
        assert run.metadata["reply_to_message_id"] == 42
    finally:
        _restore_provider(orig)
        if original_execute:
            pipeline_executor.PipelineExecutor.execute = original_execute


# ---------------------------------------------------------------------------
# Tests: image_url from graph executor
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_generate_image_url_from_graph_executor():
    """When graph executor returns image_url, it should be saved to the run."""
    engine = DummySearchEngine([_make_msg()])

    class TrackingDB(FakeDB):
        def __init__(self):
            super().__init__()
            self.executed = []

        async def execute(self, sql, params=()):
            self.executed.append((sql, params))
            return None

        async def execute_write(self, sql, params=()):
            self.executed.append((sql, params))
            return None

    db = TrackingDB()
    service = ContentGenerationService(db, engine)

    pipeline = ContentPipeline(
        id=1,
        name="Test",
        prompt_template="prompt",
        llm_model="m",
        generation_backend=PipelineGenerationBackend.CHAIN,
        publish_mode=PipelinePublishMode.MODERATED,
        pipeline_json=PipelineGraph(nodes=[], edges=[]),
    )

    orig = _patch_provider(_provider())
    from tg_agent.services import pipeline_executor

    original_execute = getattr(pipeline_executor.PipelineExecutor, "execute", None)
    pipeline_executor.PipelineExecutor.execute = AsyncMock(
        return_value={
            "generated_text": "text",
            "image_url": "https://img.example/graph.png",
        }
    )
    try:
        run = await service.generate(pipeline)
        assert run is not None
        # image_url from the graph executor is persisted on the run via the repo.
        saved = await db.repos.generation_runs.get(run.id)
        assert saved.image_url == "https://img.example/graph.png"
    finally:
        _restore_provider(orig)
        if original_execute:
            pipeline_executor.PipelineExecutor.execute = original_execute


# ---------------------------------------------------------------------------
# Tests: image generation with image_model + image_service
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_generate_legacy_image_with_image_service():
    """Legacy pipeline with image_model and image_service generates image."""
    engine = DummySearchEngine([_make_msg()])

    class TrackingDB(FakeDB):
        def __init__(self):
            super().__init__()
            self.executed = []

        async def execute(self, sql, params=()):
            self.executed.append((sql, params))
            return None

        async def execute_write(self, sql, params=()):
            self.executed.append((sql, params))
            return None

    db = TrackingDB()
    image_svc = FakeImageService(url="https://img.example/legacy.png")
    service = ContentGenerationService(db, engine, image_service=image_svc)

    pipeline = ContentPipeline(
        id=1,
        name="Test",
        prompt_template="prompt",
        llm_model="m",
        image_model="together:flux",
        generation_backend=PipelineGenerationBackend.CHAIN,
        publish_mode=PipelinePublishMode.MODERATED,
        # No pipeline_json => legacy path
    )

    orig = _patch_provider(_provider())
    try:
        run = await service.generate(pipeline)
        assert run is not None
        assert len(image_svc.calls) == 1
        assert image_svc.calls[0][0] == "together:flux"
    finally:
        _restore_provider(orig)


@pytest.mark.anyio
async def test_generate_legacy_image_with_default_model():
    """Legacy pipeline uses default_image_model from settings when image_model not set."""
    engine = DummySearchEngine([_make_msg()])
    db = FakeDB()
    db._settings["default_image_model"] = "openai:dall-e"
    image_svc = FakeImageService()
    service = ContentGenerationService(db, engine, image_service=image_svc)

    pipeline = ContentPipeline(
        id=1,
        name="Test",
        prompt_template="prompt",
        llm_model="m",
        image_model=None,  # Use default
        generation_backend=PipelineGenerationBackend.CHAIN,
        publish_mode=PipelinePublishMode.MODERATED,
    )

    orig = _patch_provider(_provider())
    try:
        run = await service.generate(pipeline)
        assert run is not None
        assert len(image_svc.calls) == 1
        assert image_svc.calls[0][0] == "openai:dall-e"
    finally:
        _restore_provider(orig)


@pytest.mark.anyio
async def test_generate_no_image_without_service():
    """No image generation when image_service is None and image_model is set."""
    engine = DummySearchEngine([_make_msg()])
    db = FakeDB()
    service = ContentGenerationService(db, engine, image_service=None)

    pipeline = ContentPipeline(
        id=1,
        name="Test",
        prompt_template="prompt",
        llm_model="m",
        image_model="together:flux",
        generation_backend=PipelineGenerationBackend.CHAIN,
        publish_mode=PipelinePublishMode.MODERATED,
    )

    orig = _patch_provider(_provider())
    try:
        run = await service.generate(pipeline)
        assert run is not None
        assert run.image_url is None
    finally:
        _restore_provider(orig)


# ---------------------------------------------------------------------------
# Tests: image double-billing idempotency on retry (issue #1117)
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_retry_after_failed_post_image_step_does_not_rebill_image():
    """A retry after a paid image must NOT call the image provider again (#1117).

    The paid image POST happens before fallible post-image steps (quality
    scoring, moderation alignment). If one of those raises, the run is marked
    'failed' and the periodic content_generate job creates a *new* run on its
    next tick. Because the first run already paid for (and persisted) an image,
    the retry must reuse that image_url instead of re-generating it — otherwise
    the provider is billed twice (same category as #958, different call site).
    """
    engine = DummySearchEngine([_make_msg()])
    db = FakeDB()
    image_svc = FakeImageService(url="https://img.example/paid.png")

    # Quality scoring runs AFTER the paid image and raises on the first run,
    # so that run fails *after* the image was already generated and persisted.
    quality = FakeQualityService()
    fail_quality = [True]
    orig_score = quality.score_content

    async def flaky_score(text, model=None):
        if fail_quality[0]:
            fail_quality[0] = False
            raise RuntimeError("quality scoring DB hiccup")
        return await orig_score(text, model=model)

    quality.score_content = flaky_score

    service = ContentGenerationService(
        db, engine, image_service=image_svc, quality_service=quality
    )

    pipeline = ContentPipeline(
        id=7,
        name="Test",
        prompt_template="prompt",
        llm_model="m",
        image_model="together:flux",
        generation_backend=PipelineGenerationBackend.CHAIN,
        publish_mode=PipelinePublishMode.MODERATED,
    )

    orig = _patch_provider(_provider())
    try:
        # First run: image is paid for, then quality scoring fails the run.
        with pytest.raises(RuntimeError, match="quality scoring DB hiccup"):
            await service.generate(pipeline)
        assert len(image_svc.calls) == 1  # exactly one paid POST so far
        first_run = db.repos.generation_runs._runs[1]
        assert first_run.status == "failed"
        assert first_run.image_url == "https://img.example/paid.png"

        # Retry (scheduler creates a fresh run for the same pipeline).
        run = await service.generate(pipeline)
        assert run is not None
        # The retry must REUSE the already-paid image, not generate a new one.
        assert len(image_svc.calls) == 1, "image provider was billed twice on retry"
        assert run.image_url == "https://img.example/paid.png"
        # The orphan was CONSUMED: the failed source run no longer carries it,
        # so a later scheduled post cannot re-inherit the stale image (#1117).
        assert first_run.image_url is None

        # A third, legitimate scheduled run finds no orphan and pays once for a
        # fresh image — reuse was bounded to exactly one retry, not unbounded.
        run3 = await service.generate(pipeline)
        assert run3 is not None
        assert len(image_svc.calls) == 2, "third run should pay for its own image"
        assert run3.image_url == "https://img.example/paid.png"  # same fake url
    finally:
        _restore_provider(orig)


@pytest.mark.anyio
async def test_no_orphan_image_generates_fresh_image():
    """With no reusable image, generation still pays for a fresh one (#1117).

    The idempotency guard must not suppress the *first* legitimate image
    generation — only a retry that would re-bill an already-paid image.
    """
    engine = DummySearchEngine([_make_msg()])
    db = FakeDB()
    image_svc = FakeImageService(url="https://img.example/fresh.png")
    service = ContentGenerationService(db, engine, image_service=image_svc)

    pipeline = ContentPipeline(
        id=8,
        name="Test",
        prompt_template="prompt",
        llm_model="m",
        image_model="together:flux",
        generation_backend=PipelineGenerationBackend.CHAIN,
        publish_mode=PipelinePublishMode.MODERATED,
    )

    orig = _patch_provider(_provider())
    try:
        run = await service.generate(pipeline)
        assert run is not None
        assert len(image_svc.calls) == 1
        assert run.image_url == "https://img.example/fresh.png"
    finally:
        _restore_provider(orig)


# ---------------------------------------------------------------------------
# Tests: refinement steps
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_generate_refinement_steps_applied_metadata():
    """Refinement steps count is stored in metadata."""
    engine = DummySearchEngine([_make_msg()])
    db = FakeDB()
    service = ContentGenerationService(db, engine)

    call_count = [0]

    async def counting_provider(prompt=None, **kwargs):
        call_count[0] += 1
        return f"Output {call_count[0]}"

    pipeline = ContentPipeline(
        id=1,
        name="Test",
        prompt_template="prompt",
        llm_model="m",
        generation_backend=PipelineGenerationBackend.CHAIN,
        publish_mode=PipelinePublishMode.MODERATED,
        refinement_steps=[
            {"name": "step1", "prompt": "Refine: {text}"},
            {"name": "step2", "prompt": "Polish: {text}"},
        ],
    )

    orig = _patch_provider(counting_provider)
    try:
        run = await service.generate(pipeline)
        assert run is not None
        assert run.metadata["refinement_steps_applied"] == 2
    finally:
        _restore_provider(orig)


@pytest.mark.anyio
async def test_generate_refinement_steps_skipped_for_graph_pipeline():
    """Refinement steps are NOT applied when pipeline has pipeline_json (graph-based)."""
    engine = DummySearchEngine([_make_msg()])
    db = FakeDB()
    service = ContentGenerationService(db, engine)

    pipeline = ContentPipeline(
        id=1,
        name="Test",
        prompt_template="prompt",
        llm_model="m",
        generation_backend=PipelineGenerationBackend.CHAIN,
        publish_mode=PipelinePublishMode.MODERATED,
        pipeline_json=PipelineGraph(nodes=[], edges=[]),
        refinement_steps=[{"name": "step1", "prompt": "Refine: {text}"}],
    )

    orig = _patch_provider(_provider())
    from tg_agent.services import pipeline_executor

    original_execute = getattr(pipeline_executor.PipelineExecutor, "execute", None)
    pipeline_executor.PipelineExecutor.execute = AsyncMock(
        return_value={"generated_text": "graph output"}
    )
    try:
        run = await service.generate(pipeline)
        assert run is not None
        assert "refinement_steps_applied" not in (run.metadata or {})
    finally:
        _restore_provider(orig)
        if original_execute:
            pipeline_executor.PipelineExecutor.execute = original_execute


@pytest.mark.anyio
async def test_refinement_returns_empty_string_keeps_previous():
    """If refinement step returns empty, previous text is kept."""
    engine = DummySearchEngine([_make_msg()])
    db = FakeDB()
    service = ContentGenerationService(db, engine)

    call_count = [0]

    async def provider_empty_refinement(prompt=None, **kwargs):
        call_count[0] += 1
        if call_count[0] == 1:
            return "Initial text"
        return ""

    pipeline = ContentPipeline(
        id=1,
        name="Test",
        prompt_template="prompt",
        llm_model="m",
        generation_backend=PipelineGenerationBackend.CHAIN,
        publish_mode=PipelinePublishMode.MODERATED,
        refinement_steps=[{"name": "step1", "prompt": "Refine: {text}"}],
    )

    orig = _patch_provider(provider_empty_refinement)
    try:
        run = await service.generate(pipeline)
        assert run is not None
        assert run.generated_text == "Initial text"
    finally:
        _restore_provider(orig)


@pytest.mark.anyio
async def test_refinement_returns_dict():
    """Refinement step that returns dict with 'text' key."""
    engine = DummySearchEngine([_make_msg()])
    db = FakeDB()
    service = ContentGenerationService(db, engine)

    call_count = [0]

    async def provider_dict(prompt=None, **kwargs):
        call_count[0] += 1
        if call_count[0] == 1:
            return "Initial"
        return {"text": "Refined from dict"}

    pipeline = ContentPipeline(
        id=1,
        name="Test",
        prompt_template="prompt",
        llm_model="m",
        generation_backend=PipelineGenerationBackend.CHAIN,
        publish_mode=PipelinePublishMode.MODERATED,
        refinement_steps=[{"name": "step1", "prompt": "Refine: {text}"}],
    )

    orig = _patch_provider(provider_dict)
    try:
        run = await service.generate(pipeline)
        assert run is not None
        assert run.generated_text == "Refined from dict"
    finally:
        _restore_provider(orig)


@pytest.mark.anyio
async def test_refinement_returns_dict_generated_text():
    """Refinement step that returns dict with 'generated_text' key."""
    engine = DummySearchEngine([_make_msg()])
    db = FakeDB()
    service = ContentGenerationService(db, engine)

    call_count = [0]

    async def provider_dict(prompt=None, **kwargs):
        call_count[0] += 1
        if call_count[0] == 1:
            return "Initial"
        return {"generated_text": "Refined from generated_text"}

    pipeline = ContentPipeline(
        id=1,
        name="Test",
        prompt_template="prompt",
        llm_model="m",
        generation_backend=PipelineGenerationBackend.CHAIN,
        publish_mode=PipelinePublishMode.MODERATED,
        refinement_steps=[{"name": "step1", "prompt": "Refine: {text}"}],
    )

    orig = _patch_provider(provider_dict)
    try:
        run = await service.generate(pipeline)
        assert run is not None
        assert run.generated_text == "Refined from generated_text"
    finally:
        _restore_provider(orig)


@pytest.mark.anyio
async def test_refinement_empty_prompt_step_does_not_stop_later_steps():
    """A step without a prompt is skipped, later steps still run (#mutation slice 4).

    Pins the ``continue`` on an empty step prompt: a break there would silently
    drop every refinement step after the first promptless one.
    """
    engine = DummySearchEngine([_make_msg()])
    db = FakeDB()
    service = ContentGenerationService(db, engine)

    prompts_seen = []

    async def recording_provider(prompt=None, **kwargs):
        prompts_seen.append(prompt)
        return f"Out{len(prompts_seen)}"

    pipeline = ContentPipeline(
        id=1,
        name="Test",
        prompt_template="prompt",
        llm_model="m",
        generation_backend=PipelineGenerationBackend.CHAIN,
        publish_mode=PipelinePublishMode.MODERATED,
        refinement_steps=[
            {"name": "stepA", "prompt": "Step A: {text}"},
            {"name": "noPrompt"},
            {"name": "stepC", "prompt": "Step C: {text}"},
        ],
    )

    orig = _patch_provider(recording_provider)
    try:
        run = await service.generate(pipeline)
        assert run is not None
        # base generation + step A + step C (the promptless step is skipped)
        assert len(prompts_seen) == 3
        assert prompts_seen[1] == "Step A: Out1"
        assert prompts_seen[2] == "Step C: Out2"
        assert run.generated_text == "Out3"
    finally:
        _restore_provider(orig)


# ---------------------------------------------------------------------------
# Tests: _run_deep_agents
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_deep_agents_no_manager():
    """DEEP_AGENTS backend without agent_manager raises RuntimeError."""
    engine = DummySearchEngine([_make_msg()])
    db = FakeDB()
    service = ContentGenerationService(db, engine, agent_manager=None)

    pipeline = ContentPipeline(
        id=1,
        name="Test",
        prompt_template="prompt",
        llm_model="m",
        generation_backend=PipelineGenerationBackend.DEEP_AGENTS,
        publish_mode=PipelinePublishMode.MODERATED,
    )

    with pytest.raises(RuntimeError, match="AgentManager"):
        await service._run_deep_agents(pipeline, None, 512, 0.7)


@pytest.mark.anyio
async def test_deep_agents_with_manager():
    """DEEP_AGENTS backend calls agent_manager.chat_stream and returns text."""
    engine = DummySearchEngine([_make_msg()])
    db = FakeDB()

    mock_manager = MagicMock()

    async def fake_stream(*args, **kwargs):
        yield 'data: {"text": "Streamed output"}'
        yield 'data: {"full_text": "Full streamed output"}'

    mock_manager.chat_stream = fake_stream

    service = ContentGenerationService(db, engine, agent_manager=mock_manager)

    pipeline = ContentPipeline(
        id=1,
        name="Test",
        prompt_template="prompt",
        llm_model="m",
        generation_backend=PipelineGenerationBackend.DEEP_AGENTS,
        publish_mode=PipelinePublishMode.MODERATED,
    )

    result = await service._run_deep_agents(pipeline, None, 512, 0.7)
    assert result["generated_text"] == "Full streamed output"
    assert result["citations"] == []


@pytest.mark.anyio
async def test_deep_agents_invalid_json_chunk():
    """Invalid JSON chunks in stream are ignored."""
    engine = DummySearchEngine([_make_msg()])
    db = FakeDB()

    mock_manager = MagicMock()

    async def fake_stream(*args, **kwargs):
        yield 'data: not-json'
        yield 'data: {"text": "Valid text"}'

    mock_manager.chat_stream = fake_stream

    service = ContentGenerationService(db, engine, agent_manager=mock_manager)

    pipeline = ContentPipeline(
        id=1,
        name="Test",
        prompt_template="prompt",
        llm_model="m",
        generation_backend=PipelineGenerationBackend.DEEP_AGENTS,
        publish_mode=PipelinePublishMode.MODERATED,
    )

    result = await service._run_deep_agents(pipeline, None, 512, 0.7)
    assert result["generated_text"] == "Valid text"


# ---------------------------------------------------------------------------
# Tests: _run_graph
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_run_graph_passes_services():
    """_run_graph builds PipelineExecutor with correct service dict."""
    engine = DummySearchEngine([_make_msg()])
    db = FakeDB()
    notification_svc = FakeDraftNotificationService()
    image_svc = FakeImageService()
    client_pool = MagicMock()

    service = ContentGenerationService(
        db, engine,
        image_service=image_svc,
        notification_service=notification_svc,
        client_pool=client_pool,
    )

    graph = PipelineGraph(
        nodes=[PipelineNode(id="n1", type=PipelineNodeType.LLM_GENERATE, name="gen")],
        edges=[],
    )
    pipeline = ContentPipeline(
        id=1,
        name="GraphTest",
        prompt_template="prompt",
        llm_model="gpt-4",
        image_model="openai:dall-e",
        generation_backend=PipelineGenerationBackend.CHAIN,
        publish_mode=PipelinePublishMode.MODERATED,
        pipeline_json=graph,
    )

    orig = _patch_provider(_provider())
    from tg_agent.services import pipeline_executor

    original_execute = getattr(pipeline_executor.PipelineExecutor, "execute", None)

    captured_services = {}

    async def capture_execute(self_pipe, pipeline_arg, graph_arg, services):
        captured_services.update(services)
        return {"generated_text": "ok"}

    pipeline_executor.PipelineExecutor.execute = capture_execute

    try:
        result = await service._run_graph(pipeline, "gpt-4", 512, 0.7)
        assert result["generated_text"] == "ok"
        assert captured_services["search_engine"] is engine
        assert captured_services["image_service"] is image_svc
        assert captured_services["notification_service"] is notification_svc
        assert captured_services["client_pool"] is client_pool
        assert captured_services["generation_query"] == "GraphTest"
        assert captured_services["channel_id"] is None
    finally:
        _restore_provider(orig)
        if original_execute:
            pipeline_executor.PipelineExecutor.execute = original_execute


# ---------------------------------------------------------------------------
# Tests: _run_rag
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_run_rag_returns_generated_text():
    """_run_rag calls GenerationService and returns result dict."""
    engine = DummySearchEngine([_make_msg()])
    db = FakeDB()
    service = ContentGenerationService(db, engine)

    pipeline = ContentPipeline(
        id=1,
        name="Test",
        prompt_template="Use {source_messages}",
        llm_model="test-model",
        generation_backend=PipelineGenerationBackend.CHAIN,
        publish_mode=PipelinePublishMode.MODERATED,
    )

    orig = _patch_provider(_provider("RAG output"))
    try:
        result = await service._run_rag(pipeline, "test-model", 512, 0.7)
        assert result["generated_text"] == "RAG output"
    finally:
        _restore_provider(orig)


# ---------------------------------------------------------------------------
# Tests: run not found after save
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_generate_run_not_found_after_save():
    """If generation_runs.get returns None after save, raise RuntimeError."""
    engine = DummySearchEngine([_make_msg()])

    class BugDB(FakeDB):
        def __init__(self):
            super().__init__()
            self._get_call_count = [0]

        @property
        def repos(self):
            return self._repos

    # Create a repo where get() always returns None
    class BugRepo(FakeGenerationRunsRepo):
        async def get(self, run_id):
            return None

    db = FakeDB()
    db.repos.generation_runs = BugRepo()

    service = ContentGenerationService(db, engine)
    pipeline = ContentPipeline(
        id=1,
        name="Test",
        prompt_template="prompt",
        llm_model="m",
        generation_backend=PipelineGenerationBackend.CHAIN,
        publish_mode=PipelinePublishMode.MODERATED,
    )

    orig = _patch_provider(_provider())
    try:
        with pytest.raises(RuntimeError, match="not found after save"):
            await service.generate(pipeline)
    finally:
        _restore_provider(orig)


# ---------------------------------------------------------------------------
# Tests: overall generate failure sets status to failed
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_generate_exception_sets_failed():
    """Any exception during generation should mark run as failed."""
    engine = DummySearchEngine([_make_msg()])
    db = FakeDB()
    service = ContentGenerationService(db, engine)

    pipeline = ContentPipeline(
        id=1,
        name="Test",
        prompt_template="prompt",
        llm_model="m",
        generation_backend=PipelineGenerationBackend.CHAIN,
        publish_mode=PipelinePublishMode.MODERATED,
    )

    async def failing_provider(**kwargs):
        raise RuntimeError("Provider crashed")

    orig = _patch_provider(failing_provider)
    try:
        with pytest.raises(RuntimeError, match="Provider crashed"), patch(
            "tg_agent.services.generation_service.for_llm", side_effect=fast_llm_error_recovery
        ):
            await service.generate(pipeline)
        # The run should have been marked as failed
        # Since we get a new run_id on each call, check the repo
        for run in db.repos.generation_runs._runs.values():
            if run.status == "failed":
                break
        else:
            pytest.fail("No run was marked as failed")
    finally:
        _restore_provider(orig)


@pytest.mark.anyio
async def test_mark_generation_failed_keeps_node_errors_in_metadata():
    """Exc with node_errors -> failed run metadata carries them (#mutation slice 4).

    Graph-pipeline failures attach a node_errors attribute to the exception;
    without this pin, the failure reason could be silently dropped from the
    failed generation_runs row.
    """
    engine = DummySearchEngine([_make_msg()])
    db = FakeDB()
    service = ContentGenerationService(db, engine)

    pipeline = ContentPipeline(
        id=1,
        name="Test",
        prompt_template="prompt",
        llm_model="m",
        generation_backend=PipelineGenerationBackend.CHAIN,
        publish_mode=PipelinePublishMode.MODERATED,
    )

    node_errors = [{"node_id": "llm_1", "code": "provider_error", "detail": "boom"}]
    exc = RuntimeError("Graph execution failed")
    exc.node_errors = node_errors  # type: ignore[attr-defined]

    calls = []
    repo = db.repos.generation_runs

    async def spy_set_status(run_id, status, metadata=None):
        calls.append((run_id, status, metadata))

    repo.set_status = spy_set_status  # type: ignore[method-assign]

    await service._mark_generation_failed(3, pipeline, exc)

    assert calls == [(3, "failed", {"error": "Graph execution failed", "node_errors": node_errors})]


@pytest.mark.anyio
async def test_mark_generation_failed_names_the_reason_and_keeps_the_saved_metadata():
    """#2292: the failed run says why. A failure after the text was saved keeps
    what the run already carried — here the citations — and adds the reason;
    with no node errors on the exception the reason is the whole addition."""
    engine = DummySearchEngine([_make_msg()])
    db = FakeDB()
    service = ContentGenerationService(db, engine)

    pipeline = ContentPipeline(
        id=1,
        name="Test",
        prompt_template="prompt",
        llm_model="m",
        generation_backend=PipelineGenerationBackend.CHAIN,
        publish_mode=PipelinePublishMode.MODERATED,
    )
    repo = db.repos.generation_runs
    run_id = await repo.create_run(1, "prompt")
    await repo.save_result(run_id, "saved text", {"citations": [{"message_id": 7}], "result_count": 1})

    calls = []

    async def spy_set_status(run_id, status, metadata=None):
        calls.append((run_id, status, metadata))

    repo.set_status = spy_set_status  # type: ignore[method-assign]

    await service._mark_generation_failed(run_id, pipeline, RuntimeError("database is locked"))

    assert calls == [
        (
            run_id,
            "failed",
            {
                "citations": [{"message_id": 7}],
                "result_count": 1,
                "error": "database is locked",
            },
        )
    ]


@pytest.mark.anyio
async def test_mark_generation_failed_names_the_class_of_a_message_less_error():
    """#2292: an exception raised without a message still leaves a reason on
    the run — its class name (#1968), never an empty string."""
    engine = DummySearchEngine([_make_msg()])
    db = FakeDB()
    service = ContentGenerationService(db, engine)

    pipeline = ContentPipeline(
        id=1,
        name="Test",
        prompt_template="prompt",
        llm_model="m",
        generation_backend=PipelineGenerationBackend.CHAIN,
        publish_mode=PipelinePublishMode.MODERATED,
    )
    calls = []

    async def spy_set_status(run_id, status, metadata=None):
        calls.append((run_id, status, metadata))

    db.repos.generation_runs.set_status = spy_set_status  # type: ignore[method-assign]

    await service._mark_generation_failed(4, pipeline, asyncio.TimeoutError())

    assert calls == [(4, "failed", {"error": "TimeoutError"})]


@pytest.mark.anyio
async def test_auto_not_approved_when_post_save_step_fails():
    """A fallible post-save step (set_quality_score) that raises after the text
    is saved must NOT leave an AUTO run publish-eligible (issue #1036 review,
    Codex finding). Otherwise the background CONTENT_PUBLISH handler — which
    selects moderation_status='approved' without checking status — could later
    deliver a failed generation to Telegram. The run must end 'failed' and keep
    its non-publishable 'pending' moderation_status."""
    engine = DummySearchEngine([_make_msg()])
    db = FakeDB()

    # set_quality_score blows up (e.g. a transient DB write error) AFTER
    # save_result has persisted generated_text.
    async def boom_quality(run_id, score, issues=None):
        raise RuntimeError("DB locked writing quality score")

    db.repos.generation_runs.set_quality_score = boom_quality

    class _Quality:
        async def score_content(self, text, model=None):
            from tg_agent.services.quality_scoring_service import QualityScore

            return QualityScore(
                relevance=0.9,
                language_quality=0.9,
                informativeness=0.9,
                structure=0.9,
                overall=0.9,
                issues=[],
            )

    service = ContentGenerationService(db, engine, quality_service=_Quality())
    pipeline = ContentPipeline(
        id=1,
        name="Test",
        prompt_template="prompt",
        llm_model="m",
        generation_backend=PipelineGenerationBackend.CHAIN,
        publish_mode=PipelinePublishMode.AUTO,
    )

    orig = _patch_provider(_provider())
    try:
        with pytest.raises(RuntimeError, match="DB locked"):
            await service.generate(pipeline)
    finally:
        _restore_provider(orig)

    # The run exists, generated_text was saved, but it must be 'failed' and
    # NOT publish-eligible: moderation_status stays 'pending', never 'approved'.
    runs = list(db.repos.generation_runs._runs.values())
    assert len(runs) == 1
    run = runs[0]
    assert run.status == "failed"
    assert run.moderation_status != "approved"
    assert run.moderation_status == "pending"


# ---------------------------------------------------------------------------
# Tests: _generate_image edge cases
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_generate_image_no_service():
    """_generate_image returns None when no image_service."""
    engine = DummySearchEngine([_make_msg()])
    db = FakeDB()
    service = ContentGenerationService(db, engine, image_service=None)

    pipeline = ContentPipeline(
        id=1,
        name="Test",
        prompt_template="prompt",
        llm_model="m",
        image_model="test-model",
    )
    result = await service._generate_image(pipeline, "text", model="test-model")
    assert result is None


@pytest.mark.anyio
async def test_generate_image_with_service():
    """_generate_image delegates to image_service.generate."""
    engine = DummySearchEngine([_make_msg()])
    db = FakeDB()
    image_svc = FakeImageService()
    service = ContentGenerationService(db, engine, image_service=image_svc)

    pipeline = ContentPipeline(
        id=1,
        name="Test",
        prompt_template="prompt",
        llm_model="m",
        image_model="test-image-model",
    )
    result = await service._generate_image(pipeline, "test text", model="override-model")
    assert result == "https://img.example/gen.png"
    assert image_svc.calls == [("override-model", "test text")]


@pytest.mark.anyio
async def test_generate_image_uses_pipeline_model_when_no_model_arg():
    """_generate_image uses pipeline.image_model when model arg is None."""
    engine = DummySearchEngine([_make_msg()])
    db = FakeDB()
    image_svc = FakeImageService()
    service = ContentGenerationService(db, engine, image_service=image_svc)

    pipeline = ContentPipeline(
        id=1,
        name="Test",
        prompt_template="prompt",
        llm_model="m",
        image_model="pipeline-image-model",
    )
    result = await service._generate_image(pipeline, "test text", model=None)
    assert result == "https://img.example/gen.png"
    assert image_svc.calls == [("pipeline-image-model", "test text")]


# ---------------------------------------------------------------------------
# Tests: _run_generation backend selection
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_run_generation_selects_graph():
    """_run_generation selects _run_graph when pipeline_json is set."""
    engine = DummySearchEngine([_make_msg()])
    db = FakeDB()
    service = ContentGenerationService(db, engine)

    pipeline = ContentPipeline(
        id=1,
        name="Test",
        prompt_template="prompt",
        llm_model="m",
        generation_backend=PipelineGenerationBackend.CHAIN,
        publish_mode=PipelinePublishMode.MODERATED,
        pipeline_json=PipelineGraph(nodes=[], edges=[]),
    )

    orig = _patch_provider(_provider())
    from tg_agent.services import pipeline_executor

    original_execute = getattr(pipeline_executor.PipelineExecutor, "execute", None)
    pipeline_executor.PipelineExecutor.execute = AsyncMock(
        return_value={"generated_text": "graph result"}
    )
    try:
        result = await service._run_generation(pipeline, None, 512, 0.7)
        assert result["generated_text"] == "graph result"
    finally:
        _restore_provider(orig)
        if original_execute:
            pipeline_executor.PipelineExecutor.execute = original_execute


@pytest.mark.anyio
async def test_run_generation_selects_deep_agents():
    """_run_generation selects _run_deep_agents when backend is DEEP_AGENTS."""
    engine = DummySearchEngine([_make_msg()])
    db = FakeDB()

    mock_manager = MagicMock()

    async def fake_stream(*args, **kwargs):
        yield 'data: {"text": "deep output"}'

    mock_manager.chat_stream = fake_stream

    service = ContentGenerationService(db, engine, agent_manager=mock_manager)

    pipeline = ContentPipeline(
        id=1,
        name="Test",
        prompt_template="prompt",
        llm_model="m",
        generation_backend=PipelineGenerationBackend.DEEP_AGENTS,
        publish_mode=PipelinePublishMode.MODERATED,
    )

    result = await service._run_generation(pipeline, None, 512, 0.7)
    assert result["generated_text"] == "deep output"


# ---------------------------------------------------------------------------
# Tests: moderation_status invariant after generate() (issue #1036)
#
# The AUTO/MODERATED split must produce a *consistent* moderation_status the
# moment generation finishes — before any publish attempt. AUTO content is not
# subject to human review, so it must skip 'pending' (which would surface it in
# the moderation queue and, on a publish failure, strand it there forever).
# MODERATED content must stay 'pending' until a human approves it.
# ---------------------------------------------------------------------------


def _make_auto_moderated_pipeline(publish_mode):
    return ContentPipeline(
        id=1,
        name="Test",
        prompt_template="prompt",
        llm_model="m",
        generation_backend=PipelineGenerationBackend.CHAIN,
        publish_mode=publish_mode,
    )


@pytest.mark.anyio
async def test_generate_auto_skips_pending_moderation_status():
    """AUTO generation must return a run that has skipped 'pending'.

    A pending AUTO run is internally contradictory: AUTO has no human review,
    yet 'pending' marks it as awaiting moderation. The run must come back
    'approved' (the publish-eligible state) with published_at still unset —
    actual delivery (and the move to 'published') happens later in the handler.
    """
    engine = DummySearchEngine([_make_msg()])
    db = FakeDB()
    service = ContentGenerationService(db, engine)

    orig = _patch_provider(_provider())
    try:
        run = await service.generate(_make_auto_moderated_pipeline(PipelinePublishMode.AUTO))
    finally:
        _restore_provider(orig)

    assert run.moderation_status == "approved"
    assert run.moderation_status != "pending"
    # Not yet delivered: publish happens in the task handler, not in generate().
    assert run.published_at is None


@pytest.mark.anyio
async def test_generate_moderated_stays_pending():
    """MODERATED generation must stay 'pending' until a human approves it."""
    engine = DummySearchEngine([_make_msg()])
    db = FakeDB()
    service = ContentGenerationService(db, engine)

    orig = _patch_provider(_provider())
    try:
        run = await service.generate(_make_auto_moderated_pipeline(PipelinePublishMode.MODERATED))
    finally:
        _restore_provider(orig)

    assert run.moderation_status == "pending"
    assert run.published_at is None


@pytest.mark.anyio
async def test_generate_auto_respects_effective_mode_from_graph():
    """A graph node that downgrades AUTO→MODERATED must keep the run 'pending'.

    The effective publish mode can be overridden by a publish node inside the
    DAG (PublishHandler writes publish_mode to the context). The status decision
    must follow that effective mode, not the pipeline's declared mode.
    """
    engine = DummySearchEngine([_make_msg()])
    db = FakeDB()
    service = ContentGenerationService(db, engine)

    pipeline = ContentPipeline(
        id=1,
        name="Test",
        prompt_template="prompt",
        llm_model="m",
        generation_backend=PipelineGenerationBackend.CHAIN,
        publish_mode=PipelinePublishMode.AUTO,
        pipeline_json=PipelineGraph(nodes=[], edges=[]),
    )

    orig = _patch_provider(_provider())
    from tg_agent.services import pipeline_executor

    original_execute = getattr(pipeline_executor.PipelineExecutor, "execute", None)
    pipeline_executor.PipelineExecutor.execute = AsyncMock(
        return_value={
            "generated_text": "text",
            # Node overrides the declared AUTO mode down to moderated.
            "publish_mode": PipelinePublishMode.MODERATED.value,
        }
    )
    try:
        run = await service.generate(pipeline)
        assert run.metadata["effective_publish_mode"] == PipelinePublishMode.MODERATED.value
        assert run.moderation_status == "pending"
    finally:
        _restore_provider(orig)
        if original_execute:
            pipeline_executor.PipelineExecutor.execute = original_execute
