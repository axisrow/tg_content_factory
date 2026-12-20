from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import TYPE_CHECKING

from tg_agent.services.error_recovery_service import ErrorRecoveryService, for_llm

if TYPE_CHECKING:
    from tg_agent.database import Database
    from tg_agent.models import ContentPipeline

logger = logging.getLogger(__name__)


@dataclass
class Variant:
    index: int
    text: str
    score: float | None = None


@dataclass
class ABTestResult:
    run_id: int
    variants: list[Variant]
    selected_index: int | None = None


class ABTestingService:
    """Service for A/B testing generated content variants.

    Generates multiple variants and allows selection of the best one.
    """

    def __init__(
        self,
        db: Database,
        default_variants: int = 3,
        provider_service=None,
        config=None,
        error_recovery: ErrorRecoveryService | None = None,
    ):
        self._db = db
        self._default_variants = default_variants
        self._provider_service = provider_service
        self._config = config
        # Variant generation is an idempotent LLM rewrite — safe to retry on
        # transient provider failures (#1069).
        self._error_recovery = error_recovery or for_llm()

    async def generate_variants(
        self,
        pipeline: ContentPipeline,
        base_text: str,
        num_variants: int | None = None,
    ) -> list[str]:
        """Generate multiple content variants.

        Args:
            pipeline: The pipeline configuration
            base_text: The base generated text to create variants from
            num_variants: Number of variants (default from config)

        Returns:
            List of variant texts
        """
        num_variants = num_variants or self._default_variants
        variants: list[str] = [base_text]

        try:
            from tg_agent.services.provider_service import build_provider_service
        except ImportError:
            logger.warning("Provider service not available for variant generation")
            return variants

        try:
            provider_service = self._provider_service or await build_provider_service(self._db, self._config)

            for i in range(1, num_variants):
                prompt = (
                    f"Перепиши следующий текст, сохраняя смысл, но изменив стиль и формулировки. "
                    f"Вариант {i + 1}:\n\n{base_text}"
                )

                # Strict like the generation itself (#2292): the registry's stub
                # is not a provider for the variants either. A model nothing
                # answers for raises here and leaves the base text without them.
                provider_callable = provider_service.resolve_provider_callable(pipeline.llm_model)

                # Bind the loop-local prompt into the recovered call. A def (not a
                # lambda with a default arg) keeps mypy's lambda inference happy.
                async def _call(prompt: str = prompt, provider_callable=provider_callable) -> str:
                    return await provider_callable(
                        prompt=prompt,
                        max_tokens=1000,
                        temperature=0.8,
                    )

                result = await self._error_recovery.execute_provider_call(
                    _call, provider=provider_callable
                )

                variant_text = result if isinstance(result, str) else str(result)
                variants.append(variant_text)

        except Exception:
            logger.exception("Failed to generate variants")

        return variants

    async def save_variants(
        self,
        run_id: int,
        variants: list[str],
    ) -> None:
        """Save variants to a generation run.

        Args:
            run_id: The generation run ID
            variants: List of variant texts
        """
        await self._db.repos.generation_runs.set_variants(run_id, variants)

    async def select_variant(
        self,
        run_id: int,
        variant_index: int,
    ) -> None:
        """Select a specific variant as the final content.

        Args:
            run_id: The generation run ID
            variant_index: Index of the selected variant

        Raises:
            ValueError: the run or the variant is unknown, or the run is
                publishing/published — what was sent stays what the run shows
                (#2023); choose a variant before ``approve``.
        """
        run = await self._db.repos.generation_runs.get(run_id)
        if run is None:
            raise ValueError(f"Run {run_id} not found")

        variants = run.variants
        if not variants:
            raise ValueError(f"Run {run_id} has no variants")

        if variant_index < 0 or variant_index >= len(variants):
            raise ValueError(f"Invalid variant index {variant_index}")

        selected_text = variants[variant_index]

        changed = await self._db.repos.generation_runs.select_variant(run_id, variant_index, selected_text)
        if not changed:
            raise ValueError(f"Run id={run_id} is publishing/published, its variant cannot be changed")

    async def get_variants(self, run_id: int) -> ABTestResult | None:
        """Get variants for a generation run.

        Args:
            run_id: The generation run ID

        Returns:
            ABTestResult with variants, or None if not found
        """
        run = await self._db.repos.generation_runs.get(run_id)
        if run is None:
            return None

        variants_data = run.variants
        if not variants_data:
            return ABTestResult(
                run_id=run_id,
                variants=[Variant(index=0, text=run.generated_text or "")],
            )

        variants = [
            Variant(index=i, text=text)
            for i, text in enumerate(variants_data)
        ]

        return ABTestResult(
            run_id=run_id,
            variants=variants,
            selected_index=run.selected_variant,
        )

    async def auto_select_best(
        self,
        run_id: int,
        scoring_service=None,
    ) -> int:
        """Automatically select the best variant based on quality scoring.

        Args:
            run_id: The generation run ID
            scoring_service: Optional QualityScoringService for scoring. One that
                scores for a persisted choice is built ``strict=True``: without
                a provider behind it the refusal leaves here (#2366).

        Returns:
            Index of the selected variant

        Raises:
            ValueError: the run is unknown or has fewer than two variants —
                there is nothing to select, and variant 0 is not an answer
                (#2366); the run is publishing/published — the choice is written
                through :meth:`select_variant` and refused the same way (#2023).
        """
        result = await self.get_variants(run_id)
        if result is None:
            raise ValueError(f"Run id={run_id} not found")
        if len(result.variants) <= 1:
            # Answering 0 here reported a selection where there was nothing to
            # select (#2366): the CLI printed `Auto-selected variant 0`, exit 0.
            raise ValueError(f"Run id={run_id} has fewer than two variants, nothing to auto-select")
        # A publishing/published run keeps its variant: refused before anything is
        # scored (#2023). The strict scorer (#2366 review) would otherwise refuse
        # on its own path first — the provider is not called for a refused run.
        run = await self._db.repos.generation_runs.get(run_id)
        if run is not None and run.moderation_status in ("publishing", "published"):
            raise ValueError(f"Run id={run_id} is publishing/published, its variant cannot be changed")

        best_quality = None
        if scoring_service is None:
            best_index = 0
            best_len = len(result.variants[0].text)
            for i, v in enumerate(result.variants):
                if len(v.text) > best_len:
                    best_len = len(v.text)
                    best_index = i
        else:
            best_index = 0
            best_score = 0.0
            for i, v in enumerate(result.variants):
                score, _ = await scoring_service.score_and_check(v.text)
                if score.overall > best_score:
                    best_score = score.overall
                    best_index = i
                    best_quality = score

        # select_variant clears any stale quality_score from the previous text.
        await self.select_variant(run_id, best_index)
        # When scoring drove the choice, persist the SELECTED variant's score so
        # the run is not left unscored after a standalone auto-select (CLI/web/
        # agent) — keeps quality metadata consistent with the final text
        # (review: Codex, #1068).
        if best_quality is not None:
            await self._db.repos.generation_runs.set_quality_score(
                run_id,
                best_quality.overall,
                getattr(best_quality, "issues", None),
            )
        return best_index
