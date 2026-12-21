"""Tests for QualityScoringService."""

from __future__ import annotations

from unittest.mock import MagicMock

import pytest

from tg_agent.services.quality_scoring_service import QualityScore, QualityScoringService

# mutmut_skip is applied PER TEST below: only the tests that drive score_content
# through the provider plumbing are excluded from mutation runs — the pure-logic
# tests stay in mutation runs because they hold the only killers for
# threshold-boundary mutants. Network-wise the module is pinned offline by the
# autouse offline_default_provider fixture (#1445): score_content can never reach
# a live provider, marker or not.


@pytest.fixture(autouse=True)
def offline_default_provider(monkeypatch):
    """Pin build_provider_service to env={} so the registry holds only the offline stub.

    A ``QualityScoringService`` built without provider_service/config snapshots the
    process environment on every ``score_content`` call; any ambient LLM key
    (OPENAI_API_KEY, ZAI_API_KEY, …) then registers a live provider and the call
    leaves the process (#1445 — 429/connection flakes in the full suite). ``env={}``
    is the deterministic keyless path these assertions were written against.
    """
    import tg_agent.services.provider_service as provider_service_module

    real_build = provider_service_module.build_provider_service

    async def build_without_env(db=None, config=None, env=None):
        return await real_build(db, config, env={})

    monkeypatch.setattr(provider_service_module, "build_provider_service", build_without_env)


@pytest.fixture
def mock_db():
    """Mock database."""
    return MagicMock()


@pytest.fixture
def scoring_service(mock_db):
    """QualityScoringService with default threshold 0.7."""
    return QualityScoringService(mock_db, default_threshold=0.7)


# === QualityScore dataclass tests ===


def test_quality_score_defaults():
    """QualityScore can be created with all fields."""
    score = QualityScore(
        relevance=0.8,
        language_quality=0.9,
        informativeness=0.7,
        structure=0.6,
        overall=0.75,
        issues=["Poor structure"],
    )
    assert score.relevance == 0.8
    assert score.language_quality == 0.9
    assert score.informativeness == 0.7
    assert score.structure == 0.6
    assert score.overall == 0.75
    assert score.issues == ["Poor structure"]


def test_quality_score_empty_issues():
    """QualityScore can have empty issues list."""
    score = QualityScore(
        relevance=0.5,
        language_quality=0.5,
        informativeness=0.5,
        structure=0.5,
        overall=0.5,
        issues=[],
    )
    assert score.issues == []


# === passes_threshold tests ===


def test_passes_threshold_above_default(scoring_service):
    """Score above default threshold passes."""
    score = QualityScore(
        relevance=0.8, language_quality=0.8, informativeness=0.8,
        structure=0.8, overall=0.8, issues=[],
    )
    assert scoring_service.passes_threshold(score) is True


def test_passes_threshold_below_default(scoring_service):
    """Score below default threshold fails."""
    score = QualityScore(
        relevance=0.5, language_quality=0.5, informativeness=0.5,
        structure=0.5, overall=0.5, issues=[],
    )
    assert scoring_service.passes_threshold(score) is False


def test_passes_threshold_at_boundary(scoring_service):
    """Score at exactly threshold passes."""
    score = QualityScore(
        relevance=0.7, language_quality=0.7, informativeness=0.7,
        structure=0.7, overall=0.7, issues=[],
    )
    assert scoring_service.passes_threshold(score) is True


def test_passes_threshold_custom_override(scoring_service):
    """Custom threshold overrides default."""
    score = QualityScore(
        relevance=0.65, language_quality=0.65, informativeness=0.65,
        structure=0.65, overall=0.65, issues=[],
    )
    # Below default 0.7, but above custom 0.6
    assert scoring_service.passes_threshold(score, threshold=0.6) is True
    assert scoring_service.passes_threshold(score) is False


def test_passes_threshold_none_uses_default(scoring_service):
    """None threshold uses default."""
    score = QualityScore(
        relevance=0.8, language_quality=0.8, informativeness=0.8,
        structure=0.8, overall=0.8, issues=[],
    )
    assert scoring_service.passes_threshold(score, threshold=None) is True


def test_passes_threshold_high_value():
    """High overall score always passes reasonable thresholds."""
    mock_db = MagicMock()
    service = QualityScoringService(mock_db, default_threshold=0.9)
    score = QualityScore(
        relevance=0.95, language_quality=0.95, informativeness=0.95,
        structure=0.95, overall=0.95, issues=[],
    )
    assert service.passes_threshold(score) is True


def test_passes_threshold_low_value():
    """Low overall score fails reasonable thresholds."""
    mock_db = MagicMock()
    service = QualityScoringService(mock_db, default_threshold=0.3)
    score = QualityScore(
        relevance=0.1, language_quality=0.1, informativeness=0.1,
        structure=0.1, overall=0.1, issues=[],
    )
    assert service.passes_threshold(score) is False


# === score_content tests (integration with default provider) ===


@pytest.mark.anyio
@pytest.mark.mutmut_skip
async def test_score_content_uses_default_provider(mock_db):
    """Score content uses default provider which returns DRAFT prefix."""
    service = QualityScoringService(mock_db)
    score = await service.score_content("Test content")
    # Default provider returns DRAFT prefix, JSON parse fails -> returns defaults
    # No exception, so issues is empty (not "Scoring failed")
    assert score.overall == 0.5
    assert score.issues == []


@pytest.mark.anyio
@pytest.mark.mutmut_skip
async def test_score_content_with_model_param(mock_db):
    """Score content passes model parameter."""
    service = QualityScoringService(mock_db)
    score = await service.score_content("Test content", model="gpt-4")
    # Default provider is still used since no real API
    assert score.overall == 0.5


# === score_and_check tests ===


@pytest.mark.anyio
@pytest.mark.mutmut_skip
async def test_score_and_check_with_default_provider(mock_db):
    """Score and check with default provider."""
    service = QualityScoringService(mock_db)
    score, passes = await service.score_and_check("Test content")
    # Default provider -> defaults -> 0.5 < 0.7 threshold
    assert score.overall == 0.5
    assert passes is False


@pytest.mark.anyio
@pytest.mark.mutmut_skip
async def test_score_and_check_custom_threshold_lower(mock_db):
    """Custom threshold lower than score passes."""
    service = QualityScoringService(mock_db)
    score, passes = await service.score_and_check("Test", threshold=0.3)
    # Default provider -> 0.5 >= 0.3
    assert passes is True


@pytest.mark.anyio
@pytest.mark.mutmut_skip
async def test_score_and_check_custom_threshold_higher(mock_db):
    """Custom threshold higher than score fails."""
    service = QualityScoringService(mock_db)
    score, passes = await service.score_and_check("Test", threshold=0.9)
    # Default provider -> 0.5 < 0.9
    assert passes is False


# === Edge case tests ===


@pytest.mark.anyio
@pytest.mark.mutmut_skip
async def test_score_content_empty_string(mock_db):
    """Handles empty content string."""
    service = QualityScoringService(mock_db)
    score = await service.score_content("")
    assert score.overall == 0.5


@pytest.mark.anyio
@pytest.mark.mutmut_skip
async def test_score_content_long_string(mock_db):
    """Handles long content string."""
    service = QualityScoringService(mock_db)
    long_content = "x" * 10000
    score = await service.score_content(long_content)
    assert score.overall == 0.5


@pytest.mark.anyio
@pytest.mark.mutmut_skip
async def test_score_and_check_with_model(mock_db):
    """Score and check with model parameter."""
    service = QualityScoringService(mock_db)
    score, passes = await service.score_and_check("Test", model="gpt-4")
    assert score.overall == 0.5


# === Default threshold tests ===


def test_default_threshold_parameter():
    """Service uses provided default threshold."""
    mock_db = MagicMock()
    service = QualityScoringService(mock_db, default_threshold=0.8)
    assert service._default_threshold == 0.8


def test_default_threshold_default_value():
    """Service uses 0.7 as default threshold if not specified."""
    mock_db = MagicMock()
    service = QualityScoringService(mock_db)
    assert service._default_threshold == 0.7


# === QualityScore issues tests ===


def test_quality_score_multiple_issues():
    """QualityScore can have multiple issues."""
    score = QualityScore(
        relevance=0.5,
        language_quality=0.5,
        informativeness=0.5,
        structure=0.5,
        overall=0.5,
        issues=["Issue 1", "Issue 2", "Issue 3"],
    )
    assert len(score.issues) == 3


def test_quality_score_zero_values():
    """QualityScore can have zero values."""
    score = QualityScore(
        relevance=0.0,
        language_quality=0.0,
        informativeness=0.0,
        structure=0.0,
        overall=0.0,
        issues=["All zeros"],
    )
    assert score.overall == 0.0


def test_quality_score_max_values():
    """QualityScore can have max values."""
    score = QualityScore(
        relevance=1.0,
        language_quality=1.0,
        informativeness=1.0,
        structure=1.0,
        overall=1.0,
        issues=[],
    )
    assert score.overall == 1.0


# === provider-service plumbing tests (issue #437/#447) ===


@pytest.mark.anyio
async def test_score_content_builds_provider_service_with_config(mock_db):
    """When no provider_service is injected, the registry is built WITH config so DB providers load."""
    import json
    from unittest.mock import AsyncMock, patch

    cfg = MagicMock()
    service = QualityScoringService(mock_db, config=cfg)

    mock_registry = MagicMock()
    mock_registry.get_provider_callable.return_value = AsyncMock(
        return_value=json.dumps(
            {
                "relevance": 0.9,
                "language_quality": 0.9,
                "informativeness": 0.9,
                "structure": 0.9,
                "overall": 0.9,
                "issues": [],
            }
        )
    )
    builder = AsyncMock(return_value=mock_registry)

    with patch("tg_agent.services.provider_service.build_provider_service", builder):
        score = await service.score_content("text")

    builder.assert_awaited_once_with(mock_db, cfg)
    assert score.overall == 0.9


@pytest.mark.anyio
@pytest.mark.mutmut_skip
async def test_score_content_fallback_without_config_uses_default(mock_db):
    """Without config or provider_service the default-stub path is unchanged (overall 0.5)."""
    service = QualityScoringService(mock_db)
    score = await service.score_content("text")
    assert score.overall == 0.5


# === strict scorer (issue #2366) ===


def _judge_registry(scores: dict[str, float] | None = None):
    """A registry with only the stub, or with one provider answering the rubric per content."""
    import json

    from tg_agent.services.provider_service import RuntimeProviderRegistry

    registry = RuntimeProviderRegistry(env={})
    if scores is not None:

        async def _judge(prompt: str = "", **kwargs):
            overall = scores[prompt.split("Контент для оценки:\n", 1)[-1]]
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

        registry.register_provider("offline", _judge)
    return registry


@pytest.mark.anyio
async def test_strict_scorer_refuses_when_no_provider_is_registered(mock_db):
    """#2366: a strict scorer's answer is persisted, so the stub is no provider for it —
    the #2292 refusal leaves instead of the default 0.5 the lenient scorer answers."""
    service = QualityScoringService(mock_db, provider_service=_judge_registry(), strict=True)

    with pytest.raises(ValueError, match="No LLM provider is registered"):
        await service.score_content("text")


@pytest.mark.anyio
async def test_strict_scorer_refuses_a_model_nothing_serves(mock_db):
    """A named model no provider answers for is refused by name, with the registered ones."""
    service = QualityScoringService(mock_db, provider_service=_judge_registry({"text": 0.8}), strict=True)

    with pytest.raises(ValueError) as excinfo:
        await service.score_content("text", model="not-a-registered-model")

    message = str(excinfo.value)
    assert "'not-a-registered-model'" in message
    assert "offline" in message


@pytest.mark.anyio
@pytest.mark.mutmut_skip
async def test_lenient_scorer_keeps_the_default_for_a_model_nothing_serves(mock_db):
    """Control: the quality gate's scorer stays lenient — an unserved model scores 0.5."""
    service = QualityScoringService(mock_db, provider_service=_judge_registry({"text": 0.8}))

    score = await service.score_content("text", model="not-a-registered-model")

    assert score.overall == 0.5


@pytest.mark.anyio
async def test_strict_scorer_scores_with_a_registered_provider(mock_db):
    """The success path: a registered provider's rubric answer is the score, strict or not."""
    for strict in (True, False):
        service = QualityScoringService(mock_db, provider_service=_judge_registry({"text": 0.8}), strict=strict)

        score = await service.score_content("text")

        assert (score.overall, score.issues) == (0.8, [])


@pytest.mark.anyio
async def test_strict_scorer_refuses_a_failed_provider_call(mock_db):
    """#2366 review: a call that fails — the transport, the provider — leaves a
    strict scorer with the reason. The failure used to answer 0.5 across the
    axes, and the auto-select recorded that as variant 0's quality."""
    async def _dead(prompt: str = "", **kwargs):
        raise OSError("connection dropped")

    registry = _judge_registry()
    registry.register_provider("offline", _dead)
    service = QualityScoringService(mock_db, provider_service=registry, strict=True)

    with pytest.raises(ValueError, match="quality scoring unavailable: connection dropped"):
        await service.score_content("text")


@pytest.mark.anyio
async def test_strict_scorer_refuses_an_unnamed_provider_failure(mock_db):
    """The catch-all path refuses the same way: nothing scored, nothing persisted."""
    async def _broken(prompt: str = "", **kwargs):
        raise RuntimeError("provider exploded")

    registry = _judge_registry()
    registry.register_provider("offline", _broken)
    service = QualityScoringService(mock_db, provider_service=registry, strict=True)

    with pytest.raises(ValueError, match="quality scoring failed"):
        await service.score_content("text")


@pytest.mark.anyio
async def test_strict_scorer_refuses_a_non_json_answer(mock_db):
    """The stub's echo, a refusal, prose: the provider answered, but not with a
    score — a strict scorer refuses with the answer's head instead of recording
    0.5 across the axes."""
    async def _prose(prompt: str = "", **kwargs):
        return "Sorry, I cannot rate this content."

    registry = _judge_registry()
    registry.register_provider("offline", _prose)
    service = QualityScoringService(mock_db, provider_service=registry, strict=True)

    with pytest.raises(ValueError) as excinfo:
        await service.score_content("text")

    message = str(excinfo.value)
    assert "not a JSON score" in message
    assert "Sorry, I cannot rate" in message


@pytest.mark.anyio
@pytest.mark.parametrize(
    "answer",
    [
        '{"relevance": 0.9, "language_quality": 0.9, "informativeness": 0.9, "structure": 0.9, "issues": []}',
        '{"overall": null, "relevance": 0.9}',
        '{"overall": true, "relevance": 0.9}',
    ],
    ids=["missing", "null", "bool"],
)
async def test_strict_scorer_refuses_a_json_answer_without_a_usable_overall(mock_db, answer):
    """#2443: the judge answered valid JSON, but not a score — no usable
    ``overall``. The ``.get(0.5)`` default used to fabricate a 0.5 the strict
    auto-select recorded as the winner's quality, and an error-only object
    outranked a variant with a genuine lower score."""

    async def _no_overall(prompt: str = "", **kwargs):
        return answer

    registry = _judge_registry()
    registry.register_provider("offline", _no_overall)
    service = QualityScoringService(mock_db, provider_service=registry, strict=True)

    with pytest.raises(ValueError) as excinfo:
        await service.score_content("text")

    message = str(excinfo.value)
    assert "no overall score" in message
    assert answer[:40] in message  # the answer's head names what came instead


@pytest.mark.anyio
@pytest.mark.mutmut_skip
async def test_lenient_scorer_keeps_the_default_for_a_json_answer_without_overall(mock_db):
    """Control: the quality gate's scorer takes its 0.5 default for a JSON answer
    without an overall — its contract did not move."""
    import json

    async def _no_overall(prompt: str = "", **kwargs):
        return json.dumps({"relevance": 0.9, "issues": []})

    registry = _judge_registry()
    registry.register_provider("offline", _no_overall)
    lenient = QualityScoringService(mock_db, provider_service=registry)

    score = await lenient.score_content("text")

    assert score.overall == 0.5


@pytest.mark.anyio
async def test_lenient_scorer_keeps_the_defaults_on_the_failure_paths(mock_db):
    """Control: the quality gate's scorer answers the default on a failed call and
    on a non-JSON answer — its contract did not move."""
    async def _dead(prompt: str = "", **kwargs):
        raise OSError("connection dropped")

    registry = _judge_registry()
    registry.register_provider("offline", _dead)
    lenient = QualityScoringService(mock_db, provider_service=registry)

    assert (await lenient.score_content("text")).overall == 0.5

    async def _prose(prompt: str = "", **kwargs):
        return "I cannot rate this."

    registry.register_provider("offline", _prose)
    assert (await lenient.score_content("text")).overall == 0.5


# === _response_text LangChain .text property regression (issue #1263) ===


def test_response_text_reads_langchain_message_text_property():
    """``.text`` on a LangChain message is a property, not a method (issue #1263).

    langchain-core exposes ``AIMessage.text`` as a ``TextAccessor`` that *is* a
    ``str`` yet stays callable for backwards compat; calling it emits a
    ``LangChainDeprecationWarning`` which trips ``filterwarnings=["error"]``.
    ``_response_text`` must read it as a property and never invoke it.
    """
    import warnings

    from langchain_core.messages import AIMessage

    from tg_agent.services.provider_service import RuntimeProviderRegistry

    message = AIMessage(content="generated body")

    # Sanity: the accessor really is both str-like and (deprecated) callable, so
    # this test guards against a regression to the method-call code path.
    assert isinstance(message.text, str)
    assert callable(message.text)

    with warnings.catch_warnings():
        warnings.simplefilter("error")
        text = RuntimeProviderRegistry._response_text(message)

    assert text == "generated body"


def test_response_text_legacy_callable_fallback():
    """Very old LangChain exposed ``.text`` as a plain method — still supported."""

    class _LegacyMessage:
        def text(self) -> str:
            return "legacy body"

    from tg_agent.services.provider_service import RuntimeProviderRegistry

    assert RuntimeProviderRegistry._response_text(_LegacyMessage()) == "legacy body"
