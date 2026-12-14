"""``assetfeed`` CLI group — AssetFeed models: AI-text detection and OCR.

Thin Typer wrappers over ``tg_agent/services/assetfeed_service.py``. The key is
``ASSETFEED_API_KEY`` (the project root's ``.env`` is auto-loaded). No Telegram:
``dialogs ocr`` is the variant that reads an image off a Telegram message, and
``settings semantic --provider assetfeed`` the embeddings one.
"""

from __future__ import annotations

import json
import sys
from enum import Enum
from pathlib import Path

import typer

from tg_agent.cli import runtime
from tg_agent.cli.commands.common import apply_startup, caller_path, cli_error, run_async
from tg_agent.services import assetfeed_service
from tg_agent.utils.errors import error_text


class AssetFeedFormat(str, Enum):
    """``assetfeed detect|ocr --format`` choices."""

    text = "text"
    json = "json"


async def _run_text(config_path: str, run_id: int) -> str:
    _config, db = await runtime.init_db(config_path)
    try:
        run = await db.repos.generation_runs.get(run_id)
    finally:
        await db.close()
    if run is None:
        cli_error(f"Error: pipeline run #{run_id} not found")
    if not (run.generated_text or "").strip():
        cli_error(f"Error: pipeline run #{run_id} has no generated text")
    return run.generated_text or ""


async def detect_impl(config_path: str, *, text: str | None, run_id: int | None, output_format: str) -> None:
    """Score a text (argument, ``--file``, stdin or a pipeline run's draft) with the AI detector."""
    if run_id is not None:
        text = await _run_text(config_path, run_id)
    if not (text or "").strip():
        cli_error("Error: no text to check (pass TEXT, --file FILE, --run-id ID or pipe it to stdin)")
    try:
        detection = await assetfeed_service.detect_ai_text(text or "")
    except assetfeed_service.AssetFeedError as exc:
        cli_error(f"Error: {error_text(exc)}")
    if not detection.scored:
        cli_error(f"Not scored: {detection.reason}")
    if output_format == AssetFeedFormat.json.value:
        print(json.dumps(detection.to_dict(), ensure_ascii=False, indent=2))
        return
    print(
        f"ai_fraction={detection.ai_fraction:.2f} unsure_fraction={detection.unsure_fraction} "
        f"verdict={detection.verdict} words={detection.words}"
    )


async def ocr_impl(images: list[str], *, output_format: str) -> None:
    """Print the text AssetFeed OCR reads in the images (local files or http(s) URLs)."""
    try:
        text = await assetfeed_service.ocr_images(list(images))
    except assetfeed_service.AssetFeedError as exc:
        cli_error(f"Error: {error_text(exc)}")
    if output_format == AssetFeedFormat.json.value:
        print(json.dumps({"images": images, "text": text}, ensure_ascii=False, indent=2))
    else:
        print(text)


def _read_text(text: str | None, file: Path | None) -> str | None:
    """TEXT, else ``--file``, else stdin — read before ``run_async`` (no blocking IO in the loop)."""
    if text is not None and file is not None:
        cli_error("Error: pass TEXT or --file, not both")
    if text is not None:
        return text
    if file is not None:
        try:
            return file.read_text(encoding="utf-8")
        except OSError as exc:
            cli_error(f"Error: cannot read --file {file}: {error_text(exc)}")
    return None if sys.stdin.isatty() else sys.stdin.read()


assetfeed_app = typer.Typer(no_args_is_help=True, help="AssetFeed models: AI-text detection and OCR")


@assetfeed_app.command("detect")
def assetfeed_detect(
    ctx: typer.Context,
    text: str | None = typer.Argument(None, help="Text to check; one paragraph per line"),
    file: Path | None = typer.Option(None, "--file", help="Read the text from a file"),
    run_id: int | None = typer.Option(None, "--run-id", help="Check the generated text of a pipeline run"),
    format: AssetFeedFormat = typer.Option(AssetFeedFormat.text, "--format", help="Output format"),
) -> None:
    """Estimate the AI-written share of a text (50 to 30,000 words, 20 languages)."""
    if file is not None:
        file = Path(caller_path(str(file)))  # caller-relative, pre-chdir (#1959)
    apply_startup(ctx)
    if run_id is not None and (text is not None or file is not None):
        cli_error("Error: --run-id takes no TEXT or --file")
    body = None if run_id is not None else _read_text(text, file)
    run_async(detect_impl(ctx.obj.config, text=body, run_id=run_id, output_format=format.value))


@assetfeed_app.command("ocr")
def assetfeed_ocr(
    ctx: typer.Context,
    images: list[str] = typer.Argument(
        ..., help="Image files (PNG, JPEG, WebP, GIF; 15 MB each) or http(s) URLs, up to 8"
    ),
    format: AssetFeedFormat = typer.Option(AssetFeedFormat.text, "--format", help="Output format"),
) -> None:
    """Read the text in images."""
    # Local paths are caller-relative, pre-chdir (#1959); URLs pass as they are.
    images = [image if assetfeed_service.is_http_url(image) else caller_path(image) for image in images]
    apply_startup(ctx)
    run_async(ocr_impl(images, output_format=format.value))
