from __future__ import annotations

import logging
from typing import TYPE_CHECKING, Any

from tg_agent.database import Database
from tg_agent.models import ContentPipeline, GenerationRun, PipelineGenerationBackend, PipelinePublishMode
from tg_agent.search.engine import SearchEngine
from tg_agent.services.error_recovery_service import ErrorRecoveryService, for_llm
from tg_agent.services.generation_service import GenerationService
from tg_agent.services.pipeline_llm_requirements import pipeline_needs_llm
from tg_agent.utils.errors import error_text

if TYPE_CHECKING:
    from tg_agent.services.ab_testing_service import ABTestingService
    from tg_agent.services.draft_notification_service import DraftNotificationService
    from tg_agent.services.quality_scoring_service import QualityScoringService

logger = logging.getLogger(__name__)


class ContentGenerationService:
    """Orchestrates content generation from pipeline configuration.

    This service coordinates:
    - Creating generation_runs records
    - Invoking GenerationService (RAG) or AgentManager (deep agents)
    - Handling image generation stub
    - Updating generation_runs with results
    - Setting initial moderation_status
    """

    def __init__(
        self,
        db: Database,
        search_engine: SearchEngine,
        config: Any | None = None,
        agent_manager: Any | None = None,
        image_service: Any | None = None,
        notification_service: "DraftNotificationService | None" = None,
        quality_service: "QualityScoringService | None" = None,
        client_pool: Any | None = None,
        provider_service: Any | None = None,
        error_recovery: ErrorRecoveryService | None = None,
        ab_testing_service: "ABTestingService | None" = None,
    ) -> None:
        self._db = db
        self._search = search_engine
        self._config = config
        self._agent_manager = agent_manager
        self._image_service = image_service
        self._notification_service = notification_service
        self._quality_service = quality_service
        self._client_pool = client_pool
        self._provider_service = provider_service
        # Refinement steps are idempotent LLM rewrites — safe to retry on
        # transient provider failures (#1069).
        self._error_recovery = error_recovery or for_llm()
        self._ab_testing_service = ab_testing_service

    @staticmethod
    def _build_metadata(result: dict, *, dry_run: bool) -> dict[str, Any]:
        """Assemble the metadata dict stored on a generation run.

        Encodes the invariants from issue #463:
          - ``result_kind``/``result_count`` are always present.
          - ``action_counts`` survives for mixed and action-only runs.
          - Optional flags (dry_run, publish_reply, reply_to_message_id) are
            included only when set — absence is treated as implicit False/None.
        """
        metadata: dict[str, Any] = {
            "citations": result.get("citations", []),
            "effective_publish_mode": result.get("publish_mode"),
            "result_kind": result.get("result_kind", "generated_items"),
            "result_count": int(result.get("result_count", 0) or 0),
        }
        action_counts = result.get("action_counts")
        if isinstance(action_counts, dict) and action_counts:
            metadata["action_counts"] = action_counts
        node_errors = result.get("node_errors")
        if isinstance(node_errors, list) and node_errors:
            metadata["node_errors"] = node_errors
        ai_detection = result.get("ai_detection")
        if isinstance(ai_detection, dict) and ai_detection:
            metadata["ai_detection"] = ai_detection
        if dry_run:
            metadata["dry_run"] = True
        if result.get("publish_reply"):
            metadata["publish_reply"] = True
        if result.get("reply_to_message_id") is not None:
            metadata["reply_to_message_id"] = result["reply_to_message_id"]
        return metadata

    async def generate(
        self,
        pipeline: ContentPipeline,
        model: str | None = None,
        max_tokens: int = 512,
        temperature: float = 0.7,
        dry_run: bool = False,
        since_hours: float = 24.0,
    ) -> GenerationRun:
        """Generate content for a pipeline and return the generation run.

        Steps:
        1. Create generation_runs record (status='running')
        2. Retrieve context messages from pipeline sources
        3. Render prompt template with source messages
        4. Call backend (GenerationService RAG or AgentManager)
        5. Handle image generation if image_model is set (skipped for dry_run)
        6. Save result, then align moderation_status with the effective publish
           mode: AUTO → 'approved' (skips 'pending'); MODERATED → 'pending' (#1036)
        7. Return the GenerationRun

        If dry_run=True: skips image generation and draft notifications; marks
        metadata with dry_run=True so callers can distinguish test runs.
        """
        run_id = await self._create_running_run(pipeline)
        try:
            return await self._generate_run(
                run_id=run_id,
                pipeline=pipeline,
                model=model,
                max_tokens=max_tokens,
                temperature=temperature,
                dry_run=dry_run,
                since_hours=since_hours,
            )
        except Exception as exc:
            await self._mark_generation_failed(run_id, pipeline, exc)
            raise

    async def _create_running_run(self, pipeline: ContentPipeline) -> int:
        run_id = await self._db.repos.generation_runs.create_run(
            pipeline_id=pipeline.id,
            prompt=pipeline.prompt_template,
        )
        try:
            await self._db.repos.generation_runs.set_status(run_id, "running")
        except Exception:
            await self._db.repos.generation_runs.set_status(run_id, "failed")
            raise
        return run_id

    async def _generate_run(
        self,
        run_id: int,
        pipeline: ContentPipeline,
        model: str | None,
        max_tokens: int,
        temperature: float,
        dry_run: bool,
        since_hours: float,
    ) -> GenerationRun:
        result = await self._run_generation(
            pipeline=pipeline,
            model=model,
            max_tokens=max_tokens,
            temperature=temperature,
            since_hours=since_hours,
            run_id=run_id,
            dry_run=dry_run,
        )
        generated_text, effective_publish_mode, metadata = self._prepare_generation_result(
            result,
            pipeline,
            dry_run=dry_run,
        )
        generated_text = await self._maybe_apply_generation_refinement(
            generated_text,
            metadata,
            pipeline,
            model,
            max_tokens,
            temperature,
        )

        # Persist the base text first, then run A/B selection, THEN generate
        # the image — so the image is rendered from the finally-selected
        # text, not a discarded base variant (review: Codex). Quality scoring
        # below likewise sees the final text.
        await self._db.repos.generation_runs.save_result(run_id, generated_text, metadata)

        generated_text = await self._maybe_run_generation_ab_testing(
            run_id,
            pipeline,
            generated_text,
            dry_run=dry_run,
        )
        await self._maybe_attach_generation_image(
            run_id,
            pipeline,
            generated_text,
            result,
            dry_run=dry_run,
        )
        await self._maybe_score_generated_content(run_id, pipeline, generated_text)
        effective_publish_mode = await self._maybe_recheck_ai_detection(
            run_id, generated_text, metadata, effective_publish_mode
        )
        await self._maybe_approve_auto_publish(run_id, effective_publish_mode, dry_run=dry_run)
        run = await self._get_generation_run_after_save(run_id)
        await self._maybe_notify_new_draft(
            run,
            pipeline,
            effective_publish_mode,
            dry_run=dry_run,
        )
        return run

    def _prepare_generation_result(
        self,
        result: dict[str, Any],
        pipeline: ContentPipeline,
        *,
        dry_run: bool,
    ) -> tuple[str, str, dict[str, Any]]:
        generated_text = result.get("generated_text", "")
        effective_publish_mode = result.get("publish_mode") or pipeline.publish_mode.value
        metadata = self._build_metadata(
            {**result, "publish_mode": effective_publish_mode},
            dry_run=dry_run,
        )
        return generated_text, effective_publish_mode, metadata

    async def _maybe_apply_generation_refinement(
        self,
        generated_text: str,
        metadata: dict[str, Any],
        pipeline: ContentPipeline,
        model: str | None,
        max_tokens: int,
        temperature: float,
    ) -> str:
        if pipeline.refinement_steps and generated_text and pipeline.pipeline_json is None:
            # Refinement steps are only applied for legacy pipelines (graph-based ones encode them as nodes)
            generated_text = await self._apply_refinement_steps(
                generated_text, pipeline, model, max_tokens, temperature
            )
            metadata["refinement_steps_applied"] = len(pipeline.refinement_steps)
        return generated_text

    async def _maybe_run_generation_ab_testing(
        self,
        run_id: int,
        pipeline: ContentPipeline,
        generated_text: str,
        *,
        dry_run: bool,
    ) -> str:
        # A/B variant generation (issue #1068). Runs after the base text is
        # persisted and before image generation + quality scoring so both the
        # image and the score reflect the finally-selected text. Skipped for
        # dry runs (×N token cost) and when disabled (ab_num_variants <= 1).
        # A failure here must not lose the already-saved base run, so it
        # degrades gracefully. It runs before the AUTO moderation_status
        # alignment below (#1036), so an AUTO run publishes the selected
        # variant (and its matching image), not the base text.
        if (
            not dry_run
            and generated_text
            and pipeline.ab_num_variants
            and pipeline.ab_num_variants > 1
        ):
            return await self._run_ab_testing(run_id, pipeline, generated_text)
        return generated_text

    async def _maybe_attach_generation_image(
        self,
        run_id: int,
        pipeline: ContentPipeline,
        generated_text: str,
        result: dict[str, Any],
        *,
        dry_run: bool,
    ) -> None:
        # Use image_url from graph executor if available, otherwise fall back to legacy image gen
        # Image generation is skipped for dry runs to save time and cost
        if dry_run:
            return
        image_url_from_graph = result.get("image_url")
        if image_url_from_graph:
            await self._db.repos.generation_runs.set_image_url(run_id, image_url_from_graph)
            return
        await self._maybe_attach_legacy_image(run_id, pipeline, generated_text)

    async def _maybe_attach_legacy_image(
        self,
        run_id: int,
        pipeline: ContentPipeline,
        generated_text: str,
    ) -> None:
        image_model = pipeline.image_model
        if not image_model:
            image_model = await self._db.get_setting("default_image_model") or ""
        if not image_model or pipeline.pipeline_json is not None:
            return

        orphan = await self._find_generation_orphan_image(run_id, pipeline)
        if orphan is not None:
            await self._claim_generation_orphan_image(run_id, pipeline, orphan)
            return

        image_url = await self._generate_image(pipeline, generated_text, model=image_model)
        if image_url:
            await self._db.repos.generation_runs.set_image_url(run_id, image_url)

    async def _find_generation_orphan_image(
        self,
        run_id: int,
        pipeline: ContentPipeline,
    ) -> tuple[int, str] | None:
        # Idempotency guard against double-billing on retry (#1117).
        # The paid image POST happens before the fallible post-image
        # steps below (quality scoring, AUTO moderation alignment). If
        # one of those raised, the run was marked 'failed' and the
        # periodic content_generate job creates a fresh run on its next
        # tick — a new run_id that an in-run image_url check can't
        # dedupe. So before issuing a new billed POST, reuse the image
        # an earlier *failed* run of this pipeline already paid for, and
        # consume it (transfer, not copy) so it cannot be re-inherited
        # by a later scheduled post. Same category as #958, different
        # call site (the generation service, not the adapter).
        if pipeline.id is None:
            return None
        return await self._db.repos.generation_runs.find_orphan_image(
            pipeline.id, exclude_run_id=run_id
        )

    async def _claim_generation_orphan_image(
        self,
        run_id: int,
        pipeline: ContentPipeline,
        orphan: tuple[int, str],
    ) -> None:
        source_run_id, reusable_url = orphan
        logger.info(
            "Reusing already-paid image from failed run_id=%s for "
            "pipeline_id=%s run_id=%s instead of re-billing the provider (#1117)",
            source_run_id,
            pipeline.id,
            run_id,
        )
        await self._db.repos.generation_runs.claim_orphan_image(
            source_run_id, run_id, reusable_url
        )

    async def _maybe_score_generated_content(
        self,
        run_id: int,
        pipeline: ContentPipeline,
        generated_text: str,
    ) -> None:
        if self._quality_service and generated_text:
            quality = await self._quality_service.score_content(
                generated_text,
                model=pipeline.llm_model,
            )
            await self._db.repos.generation_runs.set_quality_score(
                run_id,
                quality.overall,
                quality.issues,
            )

    async def _maybe_recheck_ai_detection(
        self,
        run_id: int,
        generated_text: str,
        metadata: dict[str, Any],
        effective_publish_mode: str,
    ) -> str:
        """Check the final text again when it is not the text an ``ai_detect`` node checked.

        A refine node after the check, a refinement step or an A/B variant can replace
        the checked text; the verdict then belongs to a text that is not published. The
        final text is checked with the node's limit, the verdict replaced (``rechecked``)
        and, when it holds the draft, the effective publish mode becomes ``moderated`` —
        before the AUTO approval, which reads it. Returns the effective publish mode.
        """
        from tg_agent.services.pipeline_nodes.handlers import (
            DEFAULT_MAX_AI_FRACTION,
            assess_ai_draft,
            parse_max_ai_fraction,
            text_sha256,
        )

        record = metadata.get("ai_detection")
        if not isinstance(record, dict) or not generated_text.strip():
            return effective_publish_mode
        if record.get("text_sha256") == text_sha256(generated_text):
            return effective_publish_mode
        try:
            limit = parse_max_ai_fraction(record.get("max_ai_fraction", DEFAULT_MAX_AI_FRACTION))
        except ValueError:
            limit = DEFAULT_MAX_AI_FRACTION
        new_record, held, error = await assess_ai_draft(generated_text, limit)
        new_record["rechecked"] = True
        update: dict[str, Any] = {"ai_detection": new_record}
        if error is not None:
            node_errors = metadata.get("node_errors")
            update["node_errors"] = [
                *(node_errors if isinstance(node_errors, list) else []),
                {"node_id": "ai_detect", "code": "ai_detect_failed", "detail": error},
            ]
        if held:
            effective_publish_mode = PipelinePublishMode.MODERATED.value
            update["effective_publish_mode"] = effective_publish_mode
        metadata.update(update)
        await self._db.repos.generation_runs.set_metadata(run_id, update)
        return effective_publish_mode

    async def _maybe_approve_auto_publish(
        self,
        run_id: int,
        effective_publish_mode: str,
        *,
        dry_run: bool,
    ) -> None:
        # Single point that aligns moderation_status with the effective
        # publish mode (issue #1036). AUTO content has no human review, so it
        # must skip 'pending' the instant generation completes: a 'pending'
        # AUTO run would surface in the moderation queue and, if the later
        # publish fails, stay stranded there forever. 'approved' is the
        # publish-eligible state PublishService expects; a successful delivery
        # then advances it to 'published'. MODERATED stays 'pending' (the
        # create_run / DB default) until a human approves it. dry_run never
        # publishes, so its status is left untouched.
        #
        # This runs only AFTER every fallible post-save step above (quality
        # scoring / set_quality_score) has succeeded. If any of them raises,
        # the except below sets status='failed' and the run keeps its
        # non-publishable 'pending' moderation_status — so the background
        # CONTENT_PUBLISH handler (which selects moderation_status='approved')
        # can never deliver a failed generation to Telegram (review: Codex).
        if not dry_run and effective_publish_mode == PipelinePublishMode.AUTO.value:
            await self._db.repos.generation_runs.set_moderation_status(
                run_id, "approved", origin="auto", actor="pipeline"
            )

    async def _get_generation_run_after_save(self, run_id: int) -> GenerationRun:
        run = await self._db.repos.generation_runs.get(run_id)
        if run is None:
            raise RuntimeError(f"Generation run {run_id} not found after save")
        return run

    async def _maybe_notify_new_draft(
        self,
        run: GenerationRun,
        pipeline: ContentPipeline,
        effective_publish_mode: str,
        *,
        dry_run: bool,
    ) -> None:
        if (
            not dry_run
            and self._notification_service
            and run.moderation_status == "pending"
            and effective_publish_mode == PipelinePublishMode.MODERATED.value
        ):
            try:
                await self._notification_service.notify_new_draft(run, pipeline)
            except Exception:
                logger.warning("Failed to send draft notification", exc_info=True)

    async def _mark_generation_failed(
        self,
        run_id: int,
        pipeline: ContentPipeline,
        exc: Exception,
    ) -> None:
        logger.exception(
            "Content generation failed for pipeline_id=%s run_id=%s",
            pipeline.id,
            run_id,
        )
        node_errors = getattr(exc, "node_errors", None)
        # The run says why (#2292): the reason joins what the run already
        # carries — a failure after the text was saved keeps its citations.
        run = await self._db.repos.generation_runs.get(run_id)
        meta = dict((run.metadata if run is not None else None) or {})
        meta["error"] = error_text(exc)
        if node_errors:
            meta["node_errors"] = node_errors
        await self._db.repos.generation_runs.set_status(run_id, "failed", metadata=meta)

    async def _run_generation(
        self,
        pipeline: ContentPipeline,
        model: str | None,
        max_tokens: int,
        temperature: float,
        since_hours: float = 24.0,
        run_id: int | None = None,
        dry_run: bool = False,
    ) -> dict[str, Any]:
        """Execute the generation backend."""
        if pipeline.pipeline_json is not None:
            return await self._run_graph(
                pipeline, model, max_tokens, temperature, since_hours,
                run_id=run_id, dry_run=dry_run,
            )

        if pipeline.generation_backend == PipelineGenerationBackend.DEEP_AGENTS:
            return await self._run_deep_agents(pipeline, model, max_tokens, temperature)

        return await self._run_rag(pipeline, model, max_tokens, temperature)

    async def _run_graph(
        self,
        pipeline: ContentPipeline,
        model: str | None,
        max_tokens: int,
        temperature: float,
        since_hours: float = 24.0,
        run_id: int | None = None,
        dry_run: bool = False,
    ) -> dict[str, Any]:
        """Execute the pipeline using the node-based DAG executor."""
        from tg_agent.services.pipeline_executor import PipelineExecutor
        from tg_agent.services.pipeline_service import resolve_retrieval_scope

        # A pipeline that needs an LLM gets a real provider or an error (#2292):
        # the registry's stub echoes the prompt back as "DRAFT (default
        # provider): …", and an AUTO run of that text reached the channel as a
        # publication. A DAG without an LLM node never calls the provider and
        # needs none.
        provider_callable = (
            await self._get_provider_callable(pipeline.llm_model)
            if pipeline_needs_llm(pipeline)
            else None
        )
        list_sources = getattr(
            getattr(getattr(self._db, "repos", None), "content_pipelines", None),
            "list_sources",
            None,
        )
        scope = await resolve_retrieval_scope(pipeline, list_sources)

        default_image_model = await self._db.get_setting("default_image_model") or ""

        # Double-billing guard for the graph path (#1117). The graph's
        # ImageGenerateHandler issues the paid image POST inside the DAG, before
        # generate()'s legacy-branch guard can run — so on a retry it would
        # re-bill. Resolve any orphaned paid image from a prior failed run here
        # and hand both the URL and its source run id to the handler so it can
        # reuse-and-consume instead of paying again. Skipped for dry runs (they
        # never generate an image). Mirrors the legacy branch's behavior.
        reusable_image: tuple[int, str] | None = None
        if not dry_run and run_id is not None and pipeline.id is not None:
            reusable_image = await self._db.repos.generation_runs.find_orphan_image(
                pipeline.id, exclude_run_id=run_id
            )

        services = {
            "search_engine": self._search,
            "provider_callable": provider_callable,
            "image_service": self._image_service,
            "notification_service": self._notification_service,
            "client_pool": self._client_pool,
            "default_model": model or pipeline.llm_model or "",
            "default_image_model": pipeline.image_model or default_image_model,
            "db": self._db,
            "since_hours": since_hours,
            "generation_query": scope.query,
            "channel_id": scope.channel_id,
            "account_phone": pipeline.account_phone,
            "pipeline_id": pipeline.id,
            "run_id": run_id,
            "reusable_image": reusable_image,
            # Side-effect node handlers (delete/forward/react/edit/notify/image)
            # must observe instead of act during a dry run (issue #1535).
            "dry_run": dry_run,
        }

        # Inject read-only agent tools for AgentLoopHandler
        try:
            from tg_agent.agent.tools import build_agent_tools_dict

            services["agent_tools"] = build_agent_tools_dict(
                db=self._db,
                client_pool=self._client_pool,
                search_engine=self._search,
                config=self._config,
            )
        except Exception:
            logger.debug("agent_tools unavailable for pipeline execution", exc_info=True)

        executor = PipelineExecutor()
        graph = pipeline.pipeline_json
        assert graph is not None
        result = await executor.execute(pipeline, graph, services)

        return {
            "generated_text": result.get("generated_text", ""),
            "image_url": result.get("image_url"),
            "citations": result.get("citations", []),
            "publish_mode": result.get("publish_mode"),
            "publish_reply": result.get("publish_reply", False),
            "reply_to_message_id": result.get("reply_to_message_id"),
            "action_counts": result.get("action_counts", {}),
            "result_kind": result.get("result_kind", "generated_items"),
            "result_count": result.get("result_count", 0),
            "node_errors": result.get("node_errors", []),
        }

    async def _run_rag(
        self,
        pipeline: ContentPipeline,
        model: str | None,
        max_tokens: int,
        temperature: float,
    ) -> dict[str, Any]:
        """Run RAG-based generation using GenerationService."""
        from tg_agent.services.pipeline_service import resolve_retrieval_scope

        provider_callable = await self._get_provider_callable(pipeline.llm_model)

        gen = GenerationService(self._search, provider_callable=provider_callable)
        list_sources = getattr(
            getattr(getattr(self._db, "repos", None), "content_pipelines", None),
            "list_sources",
            None,
        )
        scope = await resolve_retrieval_scope(pipeline, list_sources)

        return await gen.generate(
            query=scope.query,
            prompt_template=pipeline.prompt_template,
            model=(model or pipeline.llm_model),
            max_tokens=max_tokens,
            temperature=temperature,
            channel_id=scope.channel_id,
        )

    async def _run_deep_agents(
        self,
        pipeline: ContentPipeline,
        model: str | None,
        max_tokens: int,
        temperature: float,
    ) -> dict[str, Any]:
        """Run generation using AgentManager deep agents backend."""
        if self._agent_manager is None:
            if self._config is None:
                raise RuntimeError("AgentManager not configured for deep_agents generation")
            from tg_agent.agent.manager import AgentManager

            self._agent_manager = AgentManager(
                self._db,
                self._config,
                client_pool=self._client_pool,
            )

        import json

        prompt = pipeline.prompt_template or pipeline.name or ""
        full_text = ""

        async def collect():
            nonlocal full_text
            async for chunk in self._agent_manager.chat_stream(
                thread_id=0,
                message=prompt,
                model=model,
            ):
                if chunk.startswith("data: "):
                    try:
                        data = json.loads(chunk[6:].strip())
                        if "text" in data:
                            full_text = data["text"]
                        elif "full_text" in data:
                            full_text = data["full_text"]
                    except json.JSONDecodeError:
                        pass

        await collect()

        return {
            "generated_text": full_text,
            "citations": [],
        }

    async def _apply_refinement_steps(
        self,
        text: str,
        pipeline: ContentPipeline,
        model: str | None,
        max_tokens: int,
        temperature: float,
    ) -> str:
        """Apply each refinement step sequentially, replacing {text} with current output."""
        provider_callable = await self._get_provider_callable(pipeline.llm_model)

        for step in pipeline.refinement_steps:
            step_prompt = step.get("prompt", "")
            if not step_prompt:
                continue
            rendered = step_prompt.replace("{text}", text)
            try:
                # Bind the loop-local rendered prompt into the recovered call.
                # A def (not a lambda with a default arg) keeps mypy happy.
                async def _call(rendered: str = rendered) -> Any:
                    return await provider_callable(
                        rendered,
                        model=model or pipeline.llm_model or "",
                        max_tokens=max_tokens,
                        temperature=temperature,
                    )

                result = await self._error_recovery.execute_provider_call(
                    _call, provider=provider_callable
                )
                refined = (
                    result if isinstance(result, str)
                    else (result.get("text") or result.get("generated_text") or "")
                )
                if refined:
                    text = refined
            except Exception:
                logger.warning(
                    "Refinement step %r failed for pipeline_id=%s; keeping previous text",
                    step.get("name", "unnamed"),
                    pipeline.id,
                    exc_info=True,
                )
        return text

    async def _generate_image(
        self, pipeline: ContentPipeline, text: str, *, model: str | None = None
    ) -> str | None:
        """Generate image for the content.

        Until the real image-generation service is wired, image generation should
        degrade gracefully instead of failing an otherwise valid text run.
        """
        if self._image_service is None:
            logger.info(
                "Skipping image generation for pipeline_id=%s because no image service is configured",
                pipeline.id,
            )
            return None
        return await self._image_service.generate(model or pipeline.image_model, text)

    async def _ensure_provider_service(self) -> Any:
        """Resolve or build provider service, loading DB-backed providers when config is available."""
        if self._provider_service is None:
            from tg_agent.services.provider_service import build_provider_service

            self._provider_service = await build_provider_service(self._db, self._config)
        return self._provider_service

    async def _get_provider_callable(self, model: str | None) -> Any:
        """Resolve provider callable — prefer injected shared service, fall back to local.

        Strict (#2292): the registry's default stub is not a provider here. It
        echoes the prompt back as ``DRAFT (default provider): …``; saved as a
        completed run, that echo was approved and published. A model nothing
        answers for, or an empty registry, raises instead.
        """
        provider_service = await self._ensure_provider_service()
        return provider_service.resolve_provider_callable(model)

    async def _ensure_ab_testing_service(self) -> "ABTestingService":
        """Resolve or lazily build the A/B testing service.

        Built from the already-resolved provider service + config so every
        ContentGenerationService call site gets A/B support for free without
        having to thread an extra constructor argument through all of them
        (issue #1068). An injected service short-circuits the builder.
        """
        if self._ab_testing_service is None:
            from tg_agent.services.ab_testing_service import ABTestingService

            provider_service = await self._ensure_provider_service()
            self._ab_testing_service = ABTestingService(
                self._db,
                provider_service=provider_service,
                config=self._config,
            )
        return self._ab_testing_service

    async def _run_ab_testing(
        self,
        run_id: int,
        pipeline: ContentPipeline,
        base_text: str,
    ) -> str:
        """Generate, persist, and optionally auto-select A/B variants.

        Returns the text that should be used downstream (quality scoring,
        notification): the auto-selected variant when ``ab_auto_select`` is set,
        otherwise the unchanged base text. Degrades gracefully — any failure
        keeps the already-saved base run intact and returns ``base_text``.
        """
        try:
            ab_service = await self._ensure_ab_testing_service()
            variants = await ab_service.generate_variants(
                pipeline=pipeline,
                base_text=base_text,
                num_variants=pipeline.ab_num_variants,
            )
            if len(variants) <= 1:
                # Nothing meaningful generated (e.g. provider unavailable) —
                # don't overwrite the run with a single-element variant list.
                return base_text
            await ab_service.save_variants(run_id, variants)

            if pipeline.ab_auto_select:
                best_index = await ab_service.auto_select_best(
                    run_id,
                    scoring_service=self._quality_service,
                )
                return variants[best_index]
            return base_text
        except Exception:
            logger.warning(
                "A/B variant generation failed for pipeline_id=%s run_id=%s; "
                "keeping base text",
                pipeline.id,
                run_id,
                exc_info=True,
            )
            return base_text
