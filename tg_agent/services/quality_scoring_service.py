from __future__ import annotations

import asyncio
import json
import logging
from dataclasses import dataclass
from typing import TYPE_CHECKING

from tg_agent.services.error_recovery_service import ErrorRecoveryService, for_llm
from tg_agent.utils.errors import error_text

if TYPE_CHECKING:
    from tg_agent.database import Database

logger = logging.getLogger(__name__)

QUALITY_RUBRIC = """
Оцени качество контента по шкале от 0.0 до 1.0 по следующим критериям:

1. Релевантность (0.0-1.0): Насколько контент соответствует теме и запросу
2. Качество языка (0.0-1.0): Грамматика, стиль, читаемость
3. Информативность (0.0-1.0): Наличие полезной информации
4. Структура (0.0-1.0): Логичность изложения, форматирование

Ответ должен быть в формате JSON:
{
  "relevance": 0.8,
  "language_quality": 0.9,
  "informativeness": 0.7,
  "structure": 0.8,
  "overall": 0.8,
  "issues": ["краткое описание проблем"]
}
"""


@dataclass
class QualityScore:
    relevance: float
    language_quality: float
    informativeness: float
    structure: float
    overall: float
    issues: list[str]


class QualityScoringService:
    """Service for LLM-based content quality assessment.

    Uses rubric-based scoring to evaluate generated content before publication.
    Threshold can be configured per pipeline.

    A lenient scorer (the default — the generation's quality gate) answers a
    failed scoring, the registry's stub included, with its default 0.5. A strict
    one (``strict=True``) is built by a caller that persists the answer — the A/B
    auto-select (#2366): it resolves its provider like the other persisting
    callers (#2292) and its refusal is not swallowed into that default.
    """

    def __init__(
        self,
        db: Database,
        default_threshold: float = 0.7,
        provider_service=None,
        config=None,
        error_recovery: ErrorRecoveryService | None = None,
        *,
        strict: bool = False,
    ):
        self._db = db
        self._default_threshold = default_threshold
        self._provider_service = provider_service
        self._config = config
        self._strict = strict
        # Quality scoring is an idempotent LLM read — safe to retry on transient
        # provider failures (#1069). FATAL (401/quota) errors are not retried.
        self._error_recovery = error_recovery or for_llm()

    async def score_content(
        self,
        text: str,
        model: str | None = None,
    ) -> QualityScore:
        """Score content quality using LLM.

        Args:
            text: The generated text to evaluate
            model: Optional model override

        Returns:
            QualityScore with rubric scores and overall rating

        Raises:
            ValueError: a strict scorer has no provider behind *model* — none is
                registered, or the name is not (the #2292 refusal) — or its
                answer is not a usable score: not JSON, or JSON without an
                ``overall`` (#2443). The default score answers a lenient scorer
                alone (#2366).
        """
        _default_score = QualityScore(
            relevance=0.5,
            language_quality=0.5,
            informativeness=0.5,
            structure=0.5,
            overall=0.5,
            issues=["Scoring failed"],
        )
        try:
            from tg_agent.services.provider_service import build_provider_service
        except ImportError:
            logger.warning("Provider service not available for quality scoring")
            return self._failed_score(_default_score, "quality scoring: provider service not available")

        try:
            provider_service = self._provider_service or await build_provider_service(self._db, self._config)
            # A strict scorer's answer is persisted (the A/B auto-select, #2366):
            # for it the registry's stub is not a provider (#2292) — its echo is
            # not JSON, and 0.5 recorded as quality picked variant 0.
            provider_callable = (
                provider_service.resolve_provider_callable(model)
                if self._strict
                else provider_service.get_provider_callable(model)
            )

            prompt = f"{QUALITY_RUBRIC}\n\nКонтент для оценки:\n{text}"

            result = await self._error_recovery.execute_provider_call(
                lambda: provider_callable(prompt=prompt, max_tokens=500, temperature=0.3),
                provider=provider_callable,
            )

            response_text = result if isinstance(result, str) else str(result)

            try:
                start = response_text.find("{")
                end = response_text.rfind("}") + 1
                if start >= 0 and end > start + 1:
                    data = json.loads(response_text[start:end])
                else:
                    data = {}
            except json.JSONDecodeError:
                data = {}
            if not isinstance(data, dict) or not data:
                # The provider answered, but not with a score: the stub's echo, a
                # refusal, prose — 0.5 across the axes is not a score (#2366
                # review). A strict scorer refuses with the reason; the lenient
                # one takes the axes-0.5 answer it always built here.
                untouched = QualityScore(
                    relevance=0.5,
                    language_quality=0.5,
                    informativeness=0.5,
                    structure=0.5,
                    overall=0.5,
                    issues=[],
                )
                return self._failed_score(
                    untouched,
                    "quality scoring: the provider's answer is not a JSON score "
                    f"({response_text[:120]!r})",
                )

            overall = data.get("overall")
            if isinstance(overall, bool) or not isinstance(overall, (int, float)):
                # A JSON answer without a usable overall score is not a score
                # either (#2443): the .get() 0.5 default fabricated a score the
                # strict auto-select recorded as the winner's quality — an
                # error-only object outranked a variant with a genuine lower
                # score. The strict scorer refuses with the reason; the lenient
                # one takes its default, as on every other failed scoring.
                untouched = QualityScore(
                    relevance=0.5,
                    language_quality=0.5,
                    informativeness=0.5,
                    structure=0.5,
                    overall=0.5,
                    issues=[],
                )
                return self._failed_score(
                    untouched,
                    "quality scoring: the provider's JSON answer has no overall score "
                    f"({response_text[:120]!r})",
                )

            return QualityScore(
                relevance=data.get("relevance", 0.5),
                language_quality=data.get("language_quality", 0.5),
                informativeness=data.get("informativeness", 0.5),
                structure=data.get("structure", 0.5),
                overall=overall,
                issues=data.get("issues", []),
            )

        except ValueError:
            # A strict scorer's refusal leaves (#2366); a lenient one answers the
            # failed scoring with the default, as it always did.
            if self._strict:
                raise
            logger.exception("Quality scoring failed")
            return _default_score
        except (OSError, asyncio.TimeoutError) as exc:
            logger.warning("Quality scoring unavailable: %s", exc)
            return self._failed_score(_default_score, f"quality scoring unavailable: {error_text(exc)}")
        except Exception:
            logger.exception("Quality scoring failed")
            return self._failed_score(_default_score, "quality scoring failed")

    def _failed_score(self, default: QualityScore, reason: str) -> QualityScore:
        """What a failed scoring answers: the default for a lenient scorer, a
        refusal for a strict one (#2366 review).

        The strict scorer's answer is persisted (the A/B auto-select): a score
        nobody scored — the transport's failure, the provider's refusal, an
        answer that is not a JSON score, a JSON answer without an ``overall``
        (#2443) — must not land in the run as variant 0's 0.5 across the axes.
        The refusal carries the reason; the lenient scorer (the generation's
        quality gate) takes the default, as it always did.
        """
        if self._strict:
            raise ValueError(reason)
        return default

    @property
    def strict(self) -> bool:
        """Whether this scorer refuses instead of answering the default score."""
        return self._strict

    def passes_threshold(self, score: QualityScore, threshold: float | None = None) -> bool:
        """Check if score passes the quality threshold.

        Args:
            score: The quality score to check
            threshold: Optional threshold override, or use default

        Returns:
            True if overall score >= threshold
        """
        threshold = threshold if threshold is not None else self._default_threshold
        return score.overall >= threshold

    async def score_and_check(
        self,
        text: str,
        threshold: float | None = None,
        model: str | None = None,
    ) -> tuple[QualityScore, bool]:
        """Score content and check if it passes threshold.

        Args:
            text: The generated text to evaluate
            threshold: Optional threshold override
            model: Optional model override

        Returns:
            Tuple of (QualityScore, passes_threshold)
        """
        score = await self.score_content(text, model)
        passes = self.passes_threshold(score, threshold)
        return score, passes
