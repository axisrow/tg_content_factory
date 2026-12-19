"""Shared async bodies for the ``image`` CLI group (epic #959, Wave 2 — #1122).

Migrated off the argparse dispatcher onto the Typer ``app`` (see
``tg_agent/cli/typer_commands.py``). Each leaf sub-command is a plain ``async def
*_impl`` here — no local ``asyncio.run`` and no ``argparse.Namespace``.
"""

from __future__ import annotations

import argparse
import asyncio
import logging

import typer

from tg_agent.cli import runtime
from tg_agent.cli.commands.common import (
    MAX_CLI_LIMIT,
    apply_startup,
    cli_error,
    positive_count,
    run_async,
)
from tg_agent.services.image_generation_service import ImageGenerationService

logger = logging.getLogger(__name__)


async def _build_image_service(db, config) -> ImageGenerationService:
    """Build with DB-configured image providers + env fallback.

    Mirrors web _get_image_service so the CLI sees providers configured only via
    the web UI (encrypted DB keys), not just env vars (audit #838/6).
    """
    try:
        from tg_agent.services.image_provider_service import ImageProviderService

        provider_svc = ImageProviderService(db, config)
        configs = await provider_svc.load_provider_configs()
        adapters = provider_svc.build_adapters(configs)
        if adapters:
            return ImageGenerationService(adapters=adapters)
    except Exception:
        logger.warning("Failed to load image providers from DB", exc_info=True)
    return ImageGenerationService()


async def _db_provider_key(db, config, provider: str) -> str:
    """The API key stored for *provider* in the DB settings, or ``""``.

    ``image models`` searches with the key ``image generate`` uses: a provider
    configured only through the DB leaves no env var for ``search_models`` to
    fall back to, and the live catalogs would report it as having no token.
    """
    try:
        from tg_agent.services.image_provider_service import ImageProviderService

        configs = await ImageProviderService(db, config).load_provider_configs()
    except Exception:
        logger.warning("Failed to load image providers from DB", exc_info=True)
        return ""
    return next((cfg.api_key.strip() for cfg in configs if cfg.provider == provider), "")


def _generation_failure_text(svc: ImageGenerationService) -> str:
    """The reason the service recorded (#1961); the timeout wording as it is."""
    failure = svc.last_failure
    if failure is None:
        return "Generation failed — check logs"
    if failure.is_timeout:
        return failure.user_message(lang="en")
    return f"Generation failed: {failure.message}"


async def generate_impl(config_path: str, *, prompt: str, model: str | None = None) -> None:
    """Generate an image from *prompt* using *model* (or the default adapter)."""
    config, db = await runtime.init_db(config_path)
    try:
        svc = await _build_image_service(db, config)
        if not await svc.is_available():
            cli_error("No image providers configured. Set REPLICATE_API_TOKEN or similar env var.")
        print(f"Generating image: model={model or 'default'}, prompt={prompt!r}")
        result = await svc.generate(model, prompt)
        if not result:
            cli_error(_generation_failure_text(svc))
        print(f"Result: {result}")
    finally:
        await db.close()


async def models_impl(config_path: str, *, provider: str, query: str = "", refresh: bool = False) -> None:
    """Search available models for *provider*."""
    from tg_agent.services.image_provider_service import IMAGE_PROVIDER_ORDER, image_provider_spec

    config, db = await runtime.init_db(config_path)
    try:
        svc = await _build_image_service(db, config)
        # A provider the spec table does not know is a refused argument, not
        # an empty search (#1961).
        if image_provider_spec(provider) is None:
            cli_error(f"Unknown image provider: {provider}\nAvailable: {', '.join(IMAGE_PROVIDER_ORDER)}")
        models = await svc.search_models(
            provider, query or "", refresh=refresh, api_key=await _db_provider_key(db, config, provider)
        )
        if not models and svc.last_search_error:
            # The catalog could not be fetched — a failure with its reason, not
            # the same answer as a query with no matches (#1961).
            cli_error(f"No models for provider={provider}: {svc.last_search_error}")
        if not models:
            print(f"No models found for provider={provider} query={query!r}")
            return
        for m in models:
            runs = f" ({m['run_count']:,} runs)" if m.get("run_count") else ""
            print(f"  {m['model_string']}{runs}")
            if m.get("description"):
                print(f"    {m['description']}")
    finally:
        await db.close()


async def providers_impl(config_path: str) -> None:
    """List configured image providers."""
    config, db = await runtime.init_db(config_path)
    try:
        svc = await _build_image_service(db, config)
        names = svc.adapter_names
        if not names:
            print("No providers configured. Set env vars: REPLICATE_API_TOKEN, TOGETHER_API_KEY, etc.")
            return
        for name in names:
            print(f"  {name}")
    finally:
        await db.close()


async def generated_impl(config_path: str, *, limit: int = 20) -> None:
    """List recently generated images."""
    limit = positive_count(limit, "--limit")
    _, db = await runtime.init_db(config_path)
    try:
        images = await db.repos.generated_images.list_recent(limit=limit)
        if not images:
            print("No generated images found.")
            return
        for img in images:
            prompt = (img.prompt[:60] + "...") if len(img.prompt) > 60 else img.prompt
            print(f"[{img.id}] {img.created_at} — {prompt}")
            if img.local_path:
                print(f"    file=/{img.local_path}")
            if img.model:
                print(f"    model={img.model}")
    finally:
        await db.close()


def run(args: argparse.Namespace) -> None:
    """Thin argparse adapter over the ``*_impl`` bodies (legacy dispatch path).

    The production CLI routes ``image`` through the Typer ``app`` (#1122); this
    wrapper keeps the argparse leaf audit and command-level tests working.
    """
    action = args.image_action
    if action == "generate":
        asyncio.run(generate_impl(args.config, prompt=args.prompt, model=getattr(args, "model", None)))
    elif action == "models":
        asyncio.run(
            models_impl(
                args.config,
                provider=args.provider,
                query=getattr(args, "query", ""),
                refresh=getattr(args, "refresh", False),
            )
        )
    elif action == "providers":
        asyncio.run(providers_impl(args.config))
    elif action == "generated":
        asyncio.run(generated_impl(args.config, limit=getattr(args, "limit", 20)))
    else:
        # Unreachable via the real CLI (Typer/argparse reject unknown actions on
        # parse); kept so the legacy adapter degrades to usage help like the
        # original dispatcher did.
        print("Usage: image {generate|models|providers|generated}")


# --------------------------------------------------------------------------- #
# image → generate / models / providers / generated
# --------------------------------------------------------------------------- #

image_app = typer.Typer(no_args_is_help=True, help="Image generation")


@image_app.command("generate")
def image_generate(
    ctx: typer.Context,
    prompt: str = typer.Argument(..., help="Text prompt for image generation"),
    model: str | None = typer.Option(None, "--model", help="Model string (e.g. replicate:flux-schnell)"),
) -> None:
    """Generate an image from prompt."""
    apply_startup(ctx)
    run_async(generate_impl(ctx.obj.config, prompt=prompt, model=model))


@image_app.command("models")
def image_models(
    ctx: typer.Context,
    provider: str = typer.Option(..., "--provider", help="Provider name (replicate, together, openai)"),
    query: str = typer.Option("", "--query", help="Search query"),
    refresh: bool = typer.Option(
        False, "--refresh", help="Fetch the live model list from the provider (OpenAI: /v1/models)"
    ),
) -> None:
    """Search available models."""
    apply_startup(ctx)
    run_async(models_impl(ctx.obj.config, provider=provider, query=query, refresh=refresh))


@image_app.command("providers")
def image_providers(ctx: typer.Context) -> None:
    """List configured image providers."""
    apply_startup(ctx)
    run_async(providers_impl(ctx.obj.config))


@image_app.command("generated")
def image_generated(
    ctx: typer.Context,
    limit: int = typer.Option(20, "--limit", min=1, max=MAX_CLI_LIMIT, help="Max images to show"),
) -> None:
    """List generated images."""
    apply_startup(ctx)
    run_async(generated_impl(ctx.obj.config, limit=limit))
