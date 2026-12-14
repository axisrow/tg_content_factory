"""The ``ai_detect`` pipeline node: an AI-like (or unchecked) draft is held for moderation.

Offline: the detector call is replaced by a fake ``detect_ai_text``; the executor runs
real handlers (``llm_generate`` with a fake provider, then ``ai_detect``).
"""

from __future__ import annotations

import pytest

from tg_agent.models import (
    ContentPipeline,
    PipelineEdge,
    PipelineGraph,
    PipelineNode,
    PipelineNodeType,
    PipelinePublishMode,
)
from tg_agent.services import assetfeed_service
from tg_agent.services.content_generation_service import ContentGenerationService
from tg_agent.services.pipeline_executor import PipelineExecutor
from tg_agent.services.pipeline_nodes import get_handler
from tg_agent.services.pipeline_nodes.base import NodeContext

DRAFT = "Generated post body.\nSecond paragraph."


def _detection(status: str = "ok", ai_fraction: float | None = 0.9) -> assetfeed_service.AiDetection:
    return assetfeed_service.AiDetection(status=status, ai_fraction=ai_fraction, verdict="ai", words=120)


@pytest.fixture
def detector(monkeypatch):
    """Replace the detector call; ``state['answer']`` is a detection or an exception to raise."""
    state: dict = {"answer": _detection(), "texts": []}

    async def fake_detect(text: str, **_kwargs):
        state["texts"].append(text)
        if isinstance(state["answer"], Exception):
            raise state["answer"]
        return state["answer"]

    monkeypatch.setattr(assetfeed_service, "detect_ai_text", fake_detect)
    return state


async def _run_node(config: dict, text: str = DRAFT) -> NodeContext:
    context = NodeContext()
    context.set_global("generated_text", text)
    await get_handler(PipelineNodeType.AI_DETECT).execute(config, context, {"_current_node_id": "ai_1"})
    return context


@pytest.mark.anyio
async def test_draft_above_the_limit_is_held(detector):
    context = await _run_node({"max_ai_fraction": 0.5})
    assert detector["texts"] == [DRAFT]
    assert context.get_global("ai_detection_hold") is True
    assert context.get_global("ai_detection")["held"] is True
    assert context.get_global("ai_detection")["ai_fraction"] == 0.9


@pytest.mark.anyio
async def test_draft_at_or_below_the_limit_is_not_held(detector):
    detector["answer"] = _detection(ai_fraction=0.5)
    context = await _run_node({"max_ai_fraction": 0.5})
    assert context.get_global("ai_detection_hold") is None
    assert context.get_global("ai_detection")["held"] is False


@pytest.mark.anyio
async def test_unscored_draft_is_not_held(detector):
    detector["answer"] = _detection(status="too_short", ai_fraction=None)
    context = await _run_node({})
    assert context.get_global("ai_detection_hold") is None
    assert context.get_global("ai_detection")["status"] == "too_short"


@pytest.mark.anyio
async def test_failed_check_holds_the_draft_and_records_a_node_error(detector):
    detector["answer"] = assetfeed_service.AssetFeedError("Not enough AssetFeed credits (402)")
    context = await _run_node({})
    assert context.get_global("ai_detection_hold") is True
    assert context.get_global("ai_detection")["status"] == "error"
    [error] = context.get_errors()
    assert (error["node_id"], error["code"]) == ("ai_1", "ai_detect_failed")
    assert "402" in error["detail"]


@pytest.mark.anyio
async def test_no_generated_text_checks_nothing(detector):
    context = await _run_node({}, text="  ")
    assert detector["texts"] == []
    assert context.get_global("ai_detection") is None


@pytest.mark.anyio
@pytest.mark.parametrize("limit", [1.5, -0.1, "high"])
async def test_invalid_limit_fails_the_node(detector, limit):
    with pytest.raises(ValueError, match="max_ai_fraction"):
        await _run_node({"max_ai_fraction": limit})
    assert detector["texts"] == []


def _graph() -> PipelineGraph:
    return PipelineGraph(
        nodes=[
            PipelineNode(id="gen", type=PipelineNodeType.LLM_GENERATE, name="gen", config={}),
            PipelineNode(id="ai", type=PipelineNodeType.AI_DETECT, name="ai", config={"max_ai_fraction": 0.5}),
            PipelineNode(id="pub", type=PipelineNodeType.PUBLISH, name="pub", config={"mode": "auto"}),
        ],
        edges=[PipelineEdge(from_node="gen", to_node="ai"), PipelineEdge(from_node="ai", to_node="pub")],
    )


async def _execute(publish_mode: PipelinePublishMode) -> dict:
    pipeline = ContentPipeline(
        name="p", prompt_template="write", llm_model="m", publish_mode=publish_mode
    )

    async def provider(_prompt, **_kwargs):
        return DRAFT

    return await PipelineExecutor().execute(pipeline, _graph(), {"provider_callable": provider})


@pytest.mark.anyio
async def test_auto_pipeline_publishes_a_human_like_draft(detector):
    detector["answer"] = _detection(ai_fraction=0.1)
    result = await _execute(PipelinePublishMode.AUTO)
    assert result["publish_mode"] == "auto"
    assert result["ai_detection"]["held"] is False


@pytest.mark.anyio
async def test_auto_pipeline_holds_an_ai_like_draft_for_moderation(detector):
    result = await _execute(PipelinePublishMode.AUTO)
    # The publish node ran after ai_detect and asked for auto: the hold still wins.
    assert result["publish_mode"] == "moderated"

    metadata = ContentGenerationService._build_metadata(result, dry_run=False)
    assert metadata["effective_publish_mode"] == "moderated"
    assert metadata["ai_detection"]["held"] is True
    assert metadata["ai_detection"]["ai_fraction"] == 0.9


@pytest.mark.anyio
async def test_pipeline_without_ai_detect_keeps_its_metadata_unchanged(detector):
    pipeline = ContentPipeline(name="p", prompt_template="w", llm_model="m", publish_mode=PipelinePublishMode.AUTO)
    graph = PipelineGraph(
        nodes=[PipelineNode(id="gen", type=PipelineNodeType.LLM_GENERATE, name="gen", config={})], edges=[]
    )

    async def provider(_prompt, **_kwargs):
        return DRAFT

    result = await PipelineExecutor().execute(pipeline, graph, {"provider_callable": provider})
    assert result["publish_mode"] == "auto"
    assert "ai_detection" not in ContentGenerationService._build_metadata(result, dry_run=False)
    assert detector["texts"] == []


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("status", "fraction"), [("ok", None), ("ok", float("nan")), ("ok", 1.5), ("quota_exceeded", None)]
)
async def test_malformed_or_unknown_answer_holds_the_draft(detector, status, fraction):
    detector["answer"] = _detection(status=status, ai_fraction=fraction)
    context = await _run_node({})
    assert context.get_global("ai_detection_hold") is True


class _Runs:
    def __init__(self) -> None:
        self.metadata_updates: list[dict] = []

    async def save_result(self, *_args) -> None:
        pass

    async def set_metadata(self, _run_id, update) -> None:
        self.metadata_updates.append(update)


async def _generate_with_final_text(monkeypatch, final_text: str) -> tuple[str, _Runs]:
    """Run ``_generate_run`` where the A/B step returns ``final_text``; answer the mode AUTO approval saw."""
    runs = _Runs()
    db = type("Db", (), {"repos": type("Repos", (), {"generation_runs": runs})()})()
    service = ContentGenerationService(db, search_engine=None)
    seen: dict = {}

    async def run_generation(**_kwargs):
        return await _execute(PipelinePublishMode.AUTO)

    async def ab_testing(*_args, **_kwargs):
        return final_text

    async def approve(_run_id, mode, *, dry_run):
        seen["mode"] = mode

    async def noop(*_args, **_kwargs):
        return None

    monkeypatch.setattr(service, "_run_generation", run_generation)
    monkeypatch.setattr(service, "_maybe_run_generation_ab_testing", ab_testing)
    monkeypatch.setattr(service, "_maybe_attach_generation_image", noop)
    monkeypatch.setattr(service, "_maybe_score_generated_content", noop)
    monkeypatch.setattr(service, "_maybe_approve_auto_publish", approve)
    monkeypatch.setattr(service, "_get_generation_run_after_save", noop)
    monkeypatch.setattr(service, "_maybe_notify_new_draft", noop)
    pipeline = ContentPipeline(name="p", prompt_template="w", llm_model="m", publish_mode=PipelinePublishMode.AUTO)
    await service._generate_run(1, pipeline, None, 64, 0.7, dry_run=False, since_hours=24.0)
    return seen["mode"], runs


@pytest.mark.anyio
async def test_a_replaced_text_is_checked_again_before_auto_approval(detector, monkeypatch):
    # The node passes the base draft; the A/B variant that replaces it reads as AI-written.
    answers = iter([_detection(ai_fraction=0.1), _detection(ai_fraction=0.9)])

    async def fake_detect(text: str, **_kwargs):
        detector["texts"].append(text)
        return next(answers)

    monkeypatch.setattr(assetfeed_service, "detect_ai_text", fake_detect)
    mode, runs = await _generate_with_final_text(monkeypatch, "A variant the node never saw.")

    assert detector["texts"] == [DRAFT, "A variant the node never saw."]
    assert mode == "moderated"
    [update] = runs.metadata_updates
    assert update["ai_detection"]["rechecked"] is True
    assert update["ai_detection"]["held"] is True
    assert update["effective_publish_mode"] == "moderated"


@pytest.mark.anyio
async def test_the_checked_text_is_not_checked_twice(detector, monkeypatch):
    detector["answer"] = _detection(ai_fraction=0.1)
    mode, runs = await _generate_with_final_text(monkeypatch, DRAFT)
    assert detector["texts"] == [DRAFT]
    assert mode == "auto"
    assert runs.metadata_updates == []
