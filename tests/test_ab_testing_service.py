from __future__ import annotations

import pytest

from tg_agent.models import ContentPipeline, PipelineGenerationBackend, PipelinePublishMode
from tg_agent.services.ab_testing_service import ABTestingService


class FakeQualityScoringService:
    def __init__(self, scores: list[float]):
        self._scores = scores
        self._idx = 0

    async def score_and_check(self, text: str):
        from tg_agent.services.quality_scoring_service import QualityScore

        score = self._scores[self._idx]
        self._idx += 1
        payload = QualityScore(
            relevance=score,
            language_quality=score,
            informativeness=score,
            structure=score,
            overall=score,
            issues=[],
        )
        return payload, score >= 0.7


@pytest.mark.anyio
async def test_ab_testing_service_save_and_get_variants(db):
    repo = db.repos.generation_runs
    service = ABTestingService(db)
    run_id = await repo.create_run(42, "prompt-template")
    await repo.save_result(run_id, "base")

    await service.save_variants(run_id, ["base", "variant 2", "variant 3"])

    result = await service.get_variants(run_id)

    assert result is not None
    assert [variant.text for variant in result.variants] == ["base", "variant 2", "variant 3"]
    run = await repo.get(run_id)
    assert run is not None
    assert run.variants == ["base", "variant 2", "variant 3"]


@pytest.mark.anyio
async def test_ab_testing_service_select_variant_updates_generated_text(db):
    repo = db.repos.generation_runs
    service = ABTestingService(db)
    run_id = await repo.create_run(42, "prompt-template")
    await repo.save_result(run_id, "base")
    await service.save_variants(run_id, ["base", "best variant"])

    await service.select_variant(run_id, 1)

    run = await repo.get(run_id)
    assert run is not None
    assert run.generated_text == "best variant"
    assert run.selected_variant == 1


@pytest.mark.anyio
async def test_ab_testing_service_auto_select_best_uses_scoring_service(db):
    repo = db.repos.generation_runs
    service = ABTestingService(db)
    run_id = await repo.create_run(42, "prompt-template")
    await repo.save_result(run_id, "base")
    await service.save_variants(run_id, ["short", "best", "mid"])

    best_index = await service.auto_select_best(
        run_id,
        scoring_service=FakeQualityScoringService([0.2, 0.95, 0.5]),
    )

    run = await repo.get(run_id)
    assert best_index == 1
    assert run is not None
    assert run.generated_text == "best"
    assert run.selected_variant == 1


@pytest.mark.anyio
async def test_ab_testing_service_generate_variants_includes_base_text(db, monkeypatch):
    pipeline = ContentPipeline(
        id=1,
        name="Digest",
        prompt_template="Summarize {source_messages}",
        llm_model="test-model",
        generation_backend=PipelineGenerationBackend.CHAIN,
        publish_mode=PipelinePublishMode.MODERATED,
    )
    service = ABTestingService(db)

    from tg_agent.services import provider_service

    async def fake_provider(**kwargs):
        return f"variant::{kwargs['prompt'][:12]}"

    monkeypatch.setattr(
        provider_service.RuntimeProviderRegistry,
        "resolve_provider_callable",
        lambda self, model: fake_provider,
    )

    variants = await service.generate_variants(pipeline, "base text", num_variants=3)

    assert variants[0] == "base text"
    assert len(variants) == 3


@pytest.mark.anyio
async def test_generate_variants_leaves_the_base_text_for_an_unregistered_model(db):
    """#2292: the registry's stub is not a provider for the variants either. A
    provider is registered, but not for the pipeline's model — on the deep_agents
    backend the base text comes from elsewhere, so this is the one way the stub
    still reached a run. No variant is made; the base text stands alone."""
    from tg_agent.services.provider_service import RuntimeProviderRegistry

    registry = RuntimeProviderRegistry(env={})

    async def offline(prompt=None, **kwargs):
        return "a variant"

    registry.register_provider("offline", offline)
    service = ABTestingService(db, provider_service=registry)
    pipeline = ContentPipeline(
        id=1,
        name="Digest",
        prompt_template="Summarize {source_messages}",
        llm_model="not-a-registered-model",
        generation_backend=PipelineGenerationBackend.DEEP_AGENTS,
        publish_mode=PipelinePublishMode.MODERATED,
    )

    variants = await service.generate_variants(pipeline, "base from the agent", num_variants=3)

    assert variants == ["base from the agent"]


@pytest.mark.anyio
async def test_select_variant_clears_stale_quality_score(db):
    """Selecting a variant changes generated_text, so the prior text's
    quality_score/issues must be cleared — a low-quality variant can't hide
    behind a passing score from the base text (review: Codex, #1068)."""
    repo = db.repos.generation_runs
    service = ABTestingService(db)
    run_id = await repo.create_run(42, "prompt")
    await repo.save_result(run_id, "base")
    await repo.set_variants(run_id, ["base", "variant"])
    # Score belongs to the base text.
    await repo.set_quality_score(run_id, 0.95, ["looks good"])

    await service.select_variant(run_id, 1)

    run = await repo.get(run_id)
    assert run is not None
    assert run.generated_text == "variant"
    assert run.quality_score is None
    assert run.quality_issues is None


@pytest.mark.anyio
async def test_auto_select_best_persists_selected_variant_score(db):
    """auto_select_best with a scoring service records the SELECTED variant's
    score, so a standalone auto-select leaves the run scored consistently with
    its final text (review: Codex, #1068)."""
    repo = db.repos.generation_runs
    service = ABTestingService(db)
    run_id = await repo.create_run(42, "prompt")
    await repo.save_result(run_id, "base")
    await service.save_variants(run_id, ["short", "best", "mid"])

    best_index = await service.auto_select_best(
        run_id,
        scoring_service=FakeQualityScoringService([0.2, 0.95, 0.5]),
    )

    run = await repo.get(run_id)
    assert best_index == 1
    assert run is not None
    assert run.generated_text == "best"
    # Score is the selected variant's score, not None and not the base's.
    assert run.quality_score == 0.95


@pytest.mark.anyio
async def test_ab_testing_service_select_variant_invalid_index(db):
    """Invalid index raises ValueError."""
    repo = db.repos.generation_runs
    service = ABTestingService(db)
    run_id = await repo.create_run(42, "prompt")
    await repo.save_result(run_id, "base")
    await service.save_variants(run_id, ["base", "variant"])

    with pytest.raises(ValueError, match="Invalid variant index"):
        await service.select_variant(run_id, 5)


@pytest.mark.anyio
async def test_ab_testing_service_select_variant_missing_run(db):
    """Missing run raises ValueError."""
    service = ABTestingService(db)

    with pytest.raises(ValueError, match="Run 999 not found"):
        await service.select_variant(999, 0)


@pytest.mark.anyio
@pytest.mark.parametrize("moderation_status", ["pending", "approved", "rejected"])
async def test_select_variant_is_allowed_until_the_run_is_published(db, moderation_status):
    """Control for the refusal below: a run nothing was sent for still takes another
    variant, whatever was decided about it, and the decision itself is not touched."""
    repo = db.repos.generation_runs
    service = ABTestingService(db)
    run_id = await repo.create_run(42, "prompt")
    await repo.save_result(run_id, "text A")
    await service.save_variants(run_id, ["text A", "text B"])
    if moderation_status != "pending":
        await repo.set_moderation_status(run_id, moderation_status, origin="human")

    await service.select_variant(run_id, 1)

    run = await repo.get(run_id)
    assert run is not None
    assert (run.generated_text, run.selected_variant, run.moderation_status) == (
        "text B",
        1,
        moderation_status,
    )


@pytest.mark.anyio
@pytest.mark.parametrize("moderation_status", ["publishing", "published"])
async def test_select_variant_refuses_a_run_that_is_being_or_has_been_sent(db, moderation_status):
    """#2023: what went out stays what the run shows. A later choice is refused, and
    the refusal writes nothing — not the text, not the choice, not a cleared score."""
    repo = db.repos.generation_runs
    service = ABTestingService(db)
    run_id = await repo.create_run(42, "prompt")
    await repo.save_result(run_id, "text A")
    await service.save_variants(run_id, ["text A", "text B"])
    await repo.set_moderation_status(run_id, "approved")
    await repo.set_quality_score(run_id, 0.9, ["scored before the send"])
    if moderation_status == "published":
        await repo.set_published_at(run_id)
    else:
        assert await repo.claim_for_publish(run_id, "approved")

    with pytest.raises(ValueError, match="is publishing/published"):
        await service.select_variant(run_id, 1)

    run = await repo.get(run_id)
    assert run is not None
    assert (run.generated_text, run.selected_variant) == ("text A", None)
    assert (run.quality_score, run.quality_issues) == (0.9, ["scored before the send"])


@pytest.mark.anyio
async def test_auto_select_best_refuses_a_published_run(db):
    """#2023: the automatic choice goes through the same refusal and records no score."""
    repo = db.repos.generation_runs
    service = ABTestingService(db)
    run_id = await repo.create_run(42, "prompt")
    await repo.save_result(run_id, "text A")
    await service.save_variants(run_id, ["text A", "text B"])
    await repo.set_published_at(run_id)

    with pytest.raises(ValueError, match="is publishing/published"):
        await service.auto_select_best(run_id, scoring_service=FakeQualityScoringService([0.2, 0.95]))

    run = await repo.get(run_id)
    assert run is not None
    assert (run.generated_text, run.selected_variant, run.quality_score) == ("text A", None, None)


@pytest.mark.anyio
async def test_ab_testing_service_get_variants_missing_run(db):
    """get_variants returns None for missing run."""
    service = ABTestingService(db)

    result = await service.get_variants(999)

    assert result is None


@pytest.mark.anyio
async def test_ab_testing_service_get_variants_no_variants_returns_base(db):
    """get_variants returns generated_text when no variants stored."""
    repo = db.repos.generation_runs
    service = ABTestingService(db)
    run_id = await repo.create_run(42, "prompt")
    await repo.save_result(run_id, "base text only")

    result = await service.get_variants(run_id)

    assert result is not None
    assert len(result.variants) == 1
    assert result.variants[0].text == "base text only"


@pytest.mark.anyio
@pytest.mark.parametrize("stored_variants", [None, ["only one"]], ids=["none-stored", "one-stored"])
async def test_auto_select_best_refuses_a_run_with_fewer_than_two_variants(db, stored_variants):
    """#2366: nothing to choose between is a refusal, not "variant 0 selected".

    A run with no variants stored (only its generated_text) or with a single one
    used to answer 0 — the CLI and the tool reported a selection where there was
    nothing to select. The row is left exactly as it was."""
    repo = db.repos.generation_runs
    service = ABTestingService(db)
    run_id = await repo.create_run(42, "prompt")
    await repo.save_result(run_id, "only one")
    if stored_variants is not None:
        await service.save_variants(run_id, stored_variants)

    with pytest.raises(ValueError, match="fewer than two variants"):
        await service.auto_select_best(run_id)

    run = await repo.get(run_id)
    assert run is not None
    assert (run.generated_text, run.selected_variant, run.quality_score) == ("only one", None, None)


@pytest.mark.anyio
async def test_auto_select_best_refuses_a_missing_run(db):
    """#2366: a run that is not there is refused the way select_variant refuses it — the
    service answered variant 0 for it, which the auto_select_best tool reported as a choice."""
    service = ABTestingService(db)

    with pytest.raises(ValueError, match="Run id=999 not found"):
        await service.auto_select_best(999)


def _judge_provider(scores: dict[str, float]):
    """A registered provider answering the quality rubric: a JSON score per content."""
    import json

    async def _judge(prompt: str = "", **kwargs):
        content = prompt.split("Контент для оценки:\n", 1)[-1]
        overall = scores[content]
        return json.dumps(
            {
                "relevance": overall,
                "language_quality": overall,
                "informativeness": overall,
                "structure": overall,
                "overall": overall,
                "issues": [],
            }
        )

    return _judge


@pytest.mark.anyio
async def test_auto_select_best_refuses_without_a_provider_and_records_nothing(db):
    """#2366: no provider registered — the strict scorer refuses before a variant is
    scored, nothing is selected and the stub's 0.5 is not recorded as quality."""
    from tg_agent.services.provider_service import RuntimeProviderRegistry
    from tg_agent.services.quality_scoring_service import QualityScoringService

    registry = RuntimeProviderRegistry(env={})  # only the default stub
    repo = db.repos.generation_runs
    service = ABTestingService(db, provider_service=registry)
    run_id = await repo.create_run(42, "prompt")
    await repo.save_result(run_id, "base")
    await service.save_variants(run_id, ["base", "the better variant"])

    with pytest.raises(ValueError, match="No LLM provider is registered"):
        await service.auto_select_best(
            run_id, scoring_service=QualityScoringService(db, provider_service=registry, strict=True)
        )

    run = await repo.get(run_id)
    assert run is not None
    assert (run.generated_text, run.selected_variant, run.quality_score) == ("base", None, None)


@pytest.mark.anyio
async def test_auto_select_best_with_a_registered_provider_selects_by_score(db):
    """The success path through the strict scorer: a registered provider's scores pick
    the winner and its score is recorded (#1068), as before #2366."""
    from tg_agent.services.provider_service import RuntimeProviderRegistry
    from tg_agent.services.quality_scoring_service import QualityScoringService

    registry = RuntimeProviderRegistry(env={})
    registry.register_provider("offline", _judge_provider({"base": 0.2, "the better variant": 0.91}))
    repo = db.repos.generation_runs
    service = ABTestingService(db, provider_service=registry)
    run_id = await repo.create_run(42, "prompt")
    await repo.save_result(run_id, "base")
    await service.save_variants(run_id, ["base", "the better variant"])

    best_index = await service.auto_select_best(
        run_id, scoring_service=QualityScoringService(db, provider_service=registry, strict=True)
    )

    run = await repo.get(run_id)
    assert best_index == 1
    assert run is not None
    assert (run.generated_text, run.selected_variant, run.quality_score) == ("the better variant", 1, 0.91)


@pytest.mark.anyio
async def test_auto_select_best_refuses_a_judge_json_without_an_overall_score(db):
    """#2443: a registered judge that answers an error-only JSON object for one
    variant used to score it 0.5 — the fabricated default outranked the other
    variant's genuine 0.4 and was recorded as the winner's quality. The strict
    scorer refuses; nothing is selected and no score is written."""
    import json

    from tg_agent.services.provider_service import RuntimeProviderRegistry
    from tg_agent.services.quality_scoring_service import QualityScoringService

    async def _judge(prompt: str = "", **kwargs):
        content = prompt.split("Контент для оценки:\n", 1)[-1]
        if content == "ALPHA":
            return json.dumps({"error": "provider rate limited"})
        return json.dumps(
            {
                "relevance": 0.4,
                "language_quality": 0.4,
                "informativeness": 0.4,
                "structure": 0.4,
                "overall": 0.4,
                "issues": [],
            }
        )

    registry = RuntimeProviderRegistry(env={})
    registry.register_provider("offline", _judge)
    repo = db.repos.generation_runs
    service = ABTestingService(db, provider_service=registry)
    run_id = await repo.create_run(42, "prompt")
    await repo.save_result(run_id, "ALPHA")
    await service.save_variants(run_id, ["ALPHA", "BETA"])

    with pytest.raises(ValueError, match="no overall score"):
        await service.auto_select_best(
            run_id,
            scoring_service=QualityScoringService(db, provider_service=registry, strict=True),
        )

    run = await repo.get(run_id)
    assert run is not None
    assert (run.generated_text, run.selected_variant, run.quality_score) == ("ALPHA", None, None)


@pytest.mark.anyio
async def test_ab_testing_service_auto_select_without_scoring_picks_longest(db):
    """Auto-select without scoring picks longest text."""
    repo = db.repos.generation_runs
    service = ABTestingService(db)
    run_id = await repo.create_run(42, "prompt")
    await repo.save_result(run_id, "short")
    await service.save_variants(run_id, ["short", "medium length", "the longest one here"])

    best_index = await service.auto_select_best(run_id, scoring_service=None)

    assert best_index == 2  # Index of "the longest one here"


@pytest.mark.anyio
async def test_generate_variants_builds_provider_service_with_config(db):
    """When no provider_service is injected, the registry is built WITH config so DB providers load."""
    from unittest.mock import AsyncMock, MagicMock, patch

    cfg = MagicMock()
    service = ABTestingService(db, config=cfg)
    pipeline = ContentPipeline(
        id=1,
        name="Digest",
        prompt_template="Summarize {source_messages}",
        llm_model="test-model",
        generation_backend=PipelineGenerationBackend.CHAIN,
        publish_mode=PipelinePublishMode.MODERATED,
    )

    mock_registry = MagicMock()
    mock_registry.resolve_provider_callable.return_value = AsyncMock(return_value="variant-x")
    builder = AsyncMock(return_value=mock_registry)

    with patch("tg_agent.services.provider_service.build_provider_service", builder):
        variants = await service.generate_variants(pipeline, "base", num_variants=2)

    builder.assert_awaited_once_with(db, cfg)
    assert variants == ["base", "variant-x"]


@pytest.mark.anyio
async def test_generate_variants_accepts_injected_provider_service(db):
    """An injected provider_service short-circuits the builder entirely."""
    from unittest.mock import AsyncMock, MagicMock, patch

    injected = MagicMock()
    injected.resolve_provider_callable.return_value = AsyncMock(return_value="variant-y")
    service = ABTestingService(db, provider_service=injected)
    pipeline = ContentPipeline(
        id=1,
        name="Digest",
        prompt_template="Summarize {source_messages}",
        llm_model="test-model",
        generation_backend=PipelineGenerationBackend.CHAIN,
        publish_mode=PipelinePublishMode.MODERATED,
    )

    builder = AsyncMock()
    with patch("tg_agent.services.provider_service.build_provider_service", builder):
        variants = await service.generate_variants(pipeline, "base", num_variants=2)

    builder.assert_not_awaited()
    assert variants == ["base", "variant-y"]
