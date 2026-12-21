"""Pipeline CLI generation operations."""

from __future__ import annotations

import sys
from typing import TYPE_CHECKING

import typer

from tg_agent.cli import runtime
from tg_agent.cli.commands.common import GenerationRunStatus, channel_id_keys, cli_error

if TYPE_CHECKING:
    from tg_agent.telegram.client_pool import ClientPool
from tg_agent.cli.pipeline import requests, responses
from tg_agent.cli.pipeline.context import PipelineServices, default_services
from tg_agent.services.pipeline_llm_requirements import pipeline_needs_llm
from tg_agent.services.pipeline_service import (
    PipelineScopeError,
    PipelineService,
    to_since_hours,
)
from tg_agent.utils.errors import error_text

_NO_LLM_PROVIDER = (
    "LLM provider is not configured. Add one with `tg-agent provider add` or set an API key "
    "env var (e.g. OPENAI_API_KEY). Non-LLM pipelines run without a provider."
)


async def _close_pool(pool: ClientPool | None) -> None:
    """Close a pool on the way out of a failure (#1952).

    The dispatcher disconnects only a pool a handler returns; a failure leaves
    by exception, so nothing else would close it.
    """
    if pool is not None:
        await pool.disconnect_all()


async def _generation_pool(config, db) -> ClientPool | None:
    """Telegram pool for generation; next to a live daemon it runs on its relay (#1868).

    Generation itself needs no Telegram: next to a daemon that serves no usable
    relay it runs pool-less, and Telegram-side nodes fail loudly (#1521).
    """
    try:
        _, pool = await runtime.init_pool(config, db)
    except runtime.DaemonRelayUnavailableError as exc:
        print(
            f"{exc.format_message()} Generating without Telegram access: Telegram-side nodes "
            "(react/forward/delete-message/edit-message) will fail.",
            file=sys.stderr,
        )
        return None
    return pool


async def _pipeline_run(
    args: requests.PipelineRunCommand, db, config, svc: PipelineService, *, services: PipelineServices | None = None
) -> ClientPool | None:
    services = services or default_services()
    pipeline = await svc.get(args.id)
    if pipeline is None:
        cli_error(f"Pipeline id={args.id} not found")
    engine = services.search_engine(db)

    from tg_agent.services.provider_service import build_provider_service
    from tg_agent.services.quality_scoring_service import QualityScoringService

    # build_provider_service snapshots os.environ once and loads DB
    # providers; the registry no longer reads env itself (#1050).
    provider_service = await build_provider_service(db, config)
    if pipeline_needs_llm(pipeline) and not provider_service.has_providers():
        cli_error(_NO_LLM_PROVIDER)

    pool = await _generation_pool(config, db)
    client_pool = pool
    gen_svc = services.generation_service(
        db,
        engine,
        config=config,
        client_pool=client_pool,
        quality_service=QualityScoringService(db, provider_service=provider_service),
        provider_service=provider_service,
    )
    try:
        run_obj = await gen_svc.generate(
            pipeline=pipeline,
            model=pipeline.llm_model,
            max_tokens=args.max_tokens,
            temperature=args.temperature,
            limit=args.limit,
        )
        responses.render_pipeline_run_result(args, run_obj)
    except Exception as exc:
        await _close_pool(pool)
        cli_error(f"Generation failed: {error_text(exc)}")

    return pool


async def _pipeline_generate(
    args: requests.PipelineGenerateCommand,
    db,
    config,
    svc: PipelineService,
    *,
    services: PipelineServices | None = None,
) -> ClientPool | None:
    services = services or default_services()
    pipeline = await svc.get(args.id)
    if pipeline is None:
        cli_error(f"Pipeline id={args.id} not found")
    # Per-run A/B overrides (issue #1068): --ab-variants / --auto-select
    # override the pipeline's stored A/B config for this single run only.
    ab_overrides: dict[str, object] = {}
    if getattr(args, "ab_variants", None) is not None:
        ab_overrides["ab_num_variants"] = args.ab_variants
    if getattr(args, "auto_select", False):
        ab_overrides["ab_auto_select"] = True
    if ab_overrides:
        pipeline = pipeline.model_copy(update=ab_overrides)
    engine = services.search_engine(db)
    from tg_agent.services.provider_service import build_provider_service
    from tg_agent.services.quality_scoring_service import QualityScoringService

    # build_provider_service snapshots os.environ once and loads DB
    # providers; the registry no longer reads env itself (#1050).
    provider_svc = await build_provider_service(db, config)
    if pipeline_needs_llm(pipeline) and not provider_svc.has_providers():
        cli_error(_NO_LLM_PROVIDER)
    pool = await _generation_pool(config, db)
    client_pool = pool
    agent_manager = None
    if getattr(pipeline.generation_backend, "value", pipeline.generation_backend) == "deep_agents":
        from tg_agent.agent.manager import AgentManager

        agent_manager = AgentManager(db, config, client_pool=client_pool)
    gen_svc = services.generation_service(
        db,
        engine,
        config=config,
        client_pool=client_pool,
        agent_manager=agent_manager,
        quality_service=QualityScoringService(db, provider_service=provider_svc),
        provider_service=provider_svc,
    )
    try:
        run = await gen_svc.generate(
            pipeline=pipeline,
            model=args.model,
            max_tokens=args.max_tokens,
            temperature=args.temperature,
        )
        responses.render_pipeline_generate_result(run)
    except Exception as exc:
        await _close_pool(pool)
        cli_error(f"Generation failed: {error_text(exc)}")

    return pool


async def _pipeline_generate_stream(
    args: requests.PipelineGenerateStreamCommand,
    db,
    config,
    svc: PipelineService,
    *,
    services: PipelineServices | None = None,
) -> None:
    services = services or default_services()
    pipeline = await svc.get(args.id)
    if pipeline is None:
        cli_error(f"Pipeline id={args.id} not found")

    from tg_agent.services.generation_service import GenerationService
    from tg_agent.services.provider_service import build_provider_service

    # build_provider_service snapshots os.environ once and loads DB
    # providers; the registry no longer reads env itself (#1050).
    provider_service = await build_provider_service(db, config)
    if pipeline_needs_llm(pipeline) and not provider_service.has_providers():
        cli_error(_NO_LLM_PROVIDER)
    if not pipeline_needs_llm(pipeline):
        # Nothing to stream is not an empty stream: a prose sentence on a JSON-Lines
        # stream, with exit 0, read as a run that ended (#2370).
        cli_error("Pipeline has no LLM nodes; nothing to stream.")

    # The stream persists what the provider answers as a run (#2292): the stub's
    # echo is not an answer — an unregistered model is refused like a missing one.
    try:
        provider_callable = provider_service.resolve_provider_callable(pipeline.llm_model)
    except ValueError as exc:
        responses.emit_json_line({"event": "error", "error": error_text(exc)})
        raise typer.Exit(1) from None
    engine = services.search_engine(db)
    gen = GenerationService(engine, provider_callable=provider_callable)
    # Fail-closed (#1077): never widen a failed source-scope lookup to
    # an all-channels retrieval. Abort before creating a run.
    try:
        scope = await svc.get_retrieval_scope(pipeline)
    except PipelineScopeError as exc:
        responses.emit_json_line({"event": "error", "error": error_text(exc)})
        raise typer.Exit(1) from None

    run_id = await db.repos.generation_runs.create_run(pipeline.id, pipeline.prompt_template)
    await db.repos.generation_runs.set_status(run_id, "running")
    last = None
    failed = False
    try:
        async for update in gen.generate_stream(
            query=scope.query,
            prompt_template=pipeline.prompt_template,
            model=(args.model or pipeline.llm_model),
            max_tokens=args.max_tokens,
            temperature=args.temperature,
            limit=args.limit,
            channel_id=scope.channel_id,
        ):
            last = update
            responses.emit_json_line(
                {
                    "delta": update.get("delta"),
                    "text": update.get("generated_text"),
                    "citations": update.get("citations"),
                }
            )
        # A mid-stream provider failure ends the generator gracefully
        # (partial text printed) but flags stream_error — it is NOT a
        # successful run. Persist it as failed with the error recorded
        # instead of saving truncated text as completed (issue #1034,
        # cycle-review).
        if last and last.get("stream_error"):
            await db.repos.generation_runs.set_status(run_id, "failed", metadata={"stream_error": last["stream_error"]})
            responses.emit_json_line({"event": "error", "error": last["stream_error"]})
            failed = True
        else:
            final_text = last.get("generated_text") if last else ""
            metadata = {"citations": last.get("citations", []) if last else []}
            await db.repos.generation_runs.save_result(run_id, final_text, metadata)
            await db.repos.generation_runs.set_status(run_id, "completed")
            responses.emit_json_line({"event": "done", "run_id": run_id})
    except Exception as exc:
        await db.repos.generation_runs.set_status(run_id, "failed")
        responses.emit_json_line({"event": "error", "error": error_text(exc)})
        failed = True
    except BaseException:
        # Ctrl+C raises CancelledError (a BaseException, not Exception in
        # py3.11), which would otherwise leave the run stuck in "running".
        # Mirror the web handler: mark failed, then re-raise to abort. (#737)
        await db.repos.generation_runs.set_status(run_id, "failed")
        raise
    if failed:
        # The error line is the report of a JSON-Lines stream; the exit code
        # says the same to a caller that only branches on it (#1952).
        raise typer.Exit(1)


async def _pipeline_runs(args: requests.PipelineRunsCommand, db, config, svc: PipelineService) -> None:
    # Before the pipeline is looked up and before any row is read (#2347): a
    # typo in ``--status`` is a usage error on every entry point, never «No
    # generation runs found.» over runs that exist.
    status = _run_status_filter(args.status)
    pipeline = await svc.get(args.id)
    if pipeline is None:
        cli_error(f"Pipeline id={args.id} not found")
    # The filter belongs in the SQL, ahead of ``LIMIT`` (#2347): a failed run
    # outside the newest N is one of the runs the caller asked ``--limit`` to count.
    runs = await db.repos.generation_runs.list_by_pipeline(args.id, limit=args.limit, status=status)
    return responses.render_pipeline_runs(args, runs)


def _run_status_filter(status: str | None) -> str | None:
    """``--status`` as the repository compares it, or a usage error for an unknown value.

    The Typer command already refuses a value outside ``GenerationRunStatus``;
    the argparse ``run(args)`` wrapper hands the typed request the raw string,
    so the rule is applied here, where both entry points meet (#2347).
    """
    if status is None:
        return None
    try:
        return GenerationRunStatus(status).value
    except ValueError:
        allowed = "|".join(member.value for member in GenerationRunStatus)
        raise typer.BadParameter(
            f"must be one of {allowed}, got {status!r}", param_hint="--status"
        ) from None


async def _pipeline_run_show(args: requests.PipelineRunShowCommand, db, config, svc: PipelineService) -> None:
    run = await db.repos.generation_runs.get(args.run_id)
    # A run that outlived its pipeline is shown as orphaned, never as live work (#2350).
    orphaned = run is not None and await db.repos.generation_runs.orphaned(run)
    return responses.render_pipeline_run_show(args, run, orphaned=orphaned)


async def _pipeline_variants(args: requests.PipelineVariantsCommand, db, config, svc: PipelineService) -> None:
    from tg_agent.services.ab_testing_service import ABTestingService

    ab_service = ABTestingService(db, config=config)
    ab_result = await ab_service.get_variants(args.run_id)
    return responses.render_pipeline_variants(ab_result, args)


async def _pipeline_select_variant(
    args: requests.PipelineSelectVariantCommand, db, config, svc: PipelineService
) -> None:
    from tg_agent.services.ab_testing_service import ABTestingService

    ab_service = ABTestingService(db, config=config)
    try:
        await ab_service.select_variant(args.run_id, args.index)
    except ValueError as exc:
        cli_error(error_text(exc))
    print(f"Selected variant {args.index} for run id={args.run_id}")


async def _pipeline_auto_select(args: requests.PipelineAutoSelectCommand, db, config, svc: PipelineService) -> None:
    from tg_agent.services.ab_testing_service import ABTestingService
    from tg_agent.services.provider_service import build_provider_service
    from tg_agent.services.quality_scoring_service import QualityScoringService

    if await db.repos.generation_runs.get(args.run_id) is None:
        # Refused before the registry is built; the service refuses it too (#1951, #2366).
        cli_error(f"Run id={args.run_id} not found")
    provider_svc = await build_provider_service(db, config)
    # The winner's score is written on the run (#1068), so the scorer is strict
    # (#2366): without a provider behind it the stub's echo scored every variant
    # 0.5, variant 0 won the tie and 0.5 was recorded as its quality.
    quality_service = QualityScoringService(db, provider_service=provider_svc, strict=True)
    ab_service = ABTestingService(db, provider_service=provider_svc, config=config)
    try:
        best_index = await ab_service.auto_select_best(args.run_id, scoring_service=quality_service)
    except ValueError as exc:
        # No provider behind the scorer or fewer than two variants (#2366), or
        # the run is publishing/published: its variant stays what was sent (#2023).
        cli_error(error_text(exc))
    print(f"Auto-selected variant {best_index} for run id={args.run_id}")


async def _pipeline_dry_run_count(args: requests.PipelineDryRunCountCommand, db, config, svc: PipelineService) -> None:
    since_h = to_since_hours(args.since_value, args.since_unit)
    # ``--source`` names a channel in either spelling, and a row may sit under
    # another: the query lists every id the two spellings cover (#2358).
    keys = [key for source in args.source for key in channel_id_keys(source)]
    msgs = await db.repos.messages.get_recent_for_channels(keys, since_h)
    print(f"Messages found: {len(msgs)} (sources={args.source}, since={args.since_value}{args.since_unit})")


HANDLERS = {
    "run": _pipeline_run,
    "generate": _pipeline_generate,
    "generate-stream": _pipeline_generate_stream,
    "runs": _pipeline_runs,
    "run-show": _pipeline_run_show,
    "variants": _pipeline_variants,
    "select-variant": _pipeline_select_variant,
    "auto-select": _pipeline_auto_select,
    "dry-run-count": _pipeline_dry_run_count,
}
