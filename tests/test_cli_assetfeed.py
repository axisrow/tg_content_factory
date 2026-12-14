"""Offline CLI tests for ``assetfeed detect|ocr`` and ``dialogs ocr``.

No network: the production Typer app runs through ``CliRunner`` and every AssetFeed
request is answered by an ``httpx.MockTransport``. ``dialogs ocr`` gets a fake
``TelegramActionService`` that writes the downloaded image into the command's
temporary directory, the way Telethon's ``download_media`` does.
"""

from __future__ import annotations

import argparse
import asyncio
import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import httpx
import pytest
import typer
from typer.testing import CliRunner

from tg_agent.cli.typer_app import app
from tg_agent.config import AppConfig
from tg_agent.database import Database
from tg_agent.services import assetfeed_service

runner = CliRunner()
KEY = "af-cli-key"
TEXT = "A paragraph that reads like a model wrote it.\nAnother one."


def _isolate(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Isolated project dir: cwd, named root (#1959), own config and database."""
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("TG_AGENT_ROOT", str(tmp_path))
    (tmp_path / "config.yaml").write_text(
        f"database:\n  path: {tmp_path / 'local.db'}\nsecurity:\n  session_encryption_key: test-key\n",
        encoding="utf-8",
    )


@pytest.fixture
def api(monkeypatch):
    monkeypatch.setenv(assetfeed_service.API_KEY_ENV, KEY)
    state: dict = {"requests": []}

    def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content)
        state["requests"].append({"url": str(request.url), "body": body})
        if str(request.url) == assetfeed_service.AI_DETECTOR_URL:
            return httpx.Response(200, json={"data": state.get("detection", _scored())})
        return httpx.Response(200, json={"choices": [{"message": {"role": "assistant", "content": "TEXT IN IMAGE"}}]})

    monkeypatch.setattr(assetfeed_service, "_transport", httpx.MockTransport(handler))
    return state


def _scored(ai_fraction: float = 0.82) -> dict:
    return {"status": "ok", "ai_fraction": ai_fraction, "unsure_fraction": 0.05, "verdict": "ai", "words": 120}


# --------------------------------------------------------------------------- #
# assetfeed detect
# --------------------------------------------------------------------------- #


def test_detect_text_argument_prints_the_score(tmp_path, monkeypatch, api):
    _isolate(tmp_path, monkeypatch)
    result = runner.invoke(app, ["assetfeed", "detect", TEXT])
    assert result.exit_code == 0, result.output
    assert "ai_fraction=0.82" in result.stdout
    assert "verdict=ai" in result.stdout
    assert api["requests"][0]["body"] == {"text": TEXT}


def test_detect_reads_stdin_and_prints_json(tmp_path, monkeypatch, api):
    _isolate(tmp_path, monkeypatch)
    result = runner.invoke(app, ["assetfeed", "detect", "--format", "json"], input=TEXT)
    assert result.exit_code == 0, result.output
    payload = json.loads(result.stdout)
    assert payload["ai_fraction"] == 0.82 and payload["status"] == "ok"


def test_detect_file_is_caller_relative(tmp_path, monkeypatch, api):
    _isolate(tmp_path, monkeypatch)
    caller = tmp_path / "caller"
    caller.mkdir()
    (caller / "post.txt").write_text(TEXT, encoding="utf-8")
    monkeypatch.chdir(caller)
    result = runner.invoke(app, ["assetfeed", "detect", "--file", "post.txt"])
    assert result.exit_code == 0, result.output
    assert api["requests"][0]["body"] == {"text": TEXT}


def test_detect_unscored_text_exits_1_with_the_reason(tmp_path, monkeypatch, api):
    _isolate(tmp_path, monkeypatch)
    api["detection"] = {"status": "too_short", "words": 7}
    result = runner.invoke(app, ["assetfeed", "detect", "too short"])
    assert result.exit_code == 1
    assert "Not scored" in result.stderr and "50 words" in result.stderr
    assert result.stdout == ""


def test_detect_without_a_key_exits_1_naming_the_variable(tmp_path, monkeypatch, api):
    _isolate(tmp_path, monkeypatch)
    monkeypatch.delenv(assetfeed_service.API_KEY_ENV)
    result = runner.invoke(app, ["assetfeed", "detect", TEXT])
    assert result.exit_code == 1
    assert assetfeed_service.API_KEY_ENV in result.stderr
    assert api["requests"] == []


def test_detect_run_id_checks_the_runs_draft(tmp_path, monkeypatch, api):
    _isolate(tmp_path, monkeypatch)

    async def seed() -> int:
        db = Database(str(tmp_path / "local.db"))
        await db.initialize()
        try:
            run_id = await db.repos.generation_runs.create_run(None, "prompt")
            await db.repos.generation_runs.save_result(run_id, TEXT)
            return run_id
        finally:
            await db.close()

    run_id = asyncio.run(seed())
    result = runner.invoke(app, ["assetfeed", "detect", "--run-id", str(run_id)])
    assert result.exit_code == 0, result.output
    assert api["requests"][0]["body"] == {"text": TEXT}

    missing = runner.invoke(app, ["assetfeed", "detect", "--run-id", str(run_id + 100)])
    assert missing.exit_code == 1
    assert "not found" in missing.stderr


# --------------------------------------------------------------------------- #
# assetfeed ocr
# --------------------------------------------------------------------------- #


def test_ocr_reads_a_local_file_and_a_url(tmp_path, monkeypatch, api):
    _isolate(tmp_path, monkeypatch)
    (tmp_path / "shot.jpg").write_bytes(b"jpeg-bytes")
    result = runner.invoke(app, ["assetfeed", "ocr", "shot.jpg", "https://example.com/a.png"])
    assert result.exit_code == 0, result.output
    assert result.stdout.strip() == "TEXT IN IMAGE"
    parts = api["requests"][0]["body"]["messages"][0]["content"]
    assert parts[0]["image_url"]["url"].startswith("data:image/jpeg;base64,")
    assert parts[1]["image_url"]["url"] == "https://example.com/a.png"


def test_ocr_refuses_a_non_image_without_a_request(tmp_path, monkeypatch, api):
    _isolate(tmp_path, monkeypatch)
    (tmp_path / "notes.txt").write_text("x")
    result = runner.invoke(app, ["assetfeed", "ocr", "notes.txt"])
    assert result.exit_code == 1
    assert "not a PNG" in result.stderr
    assert api["requests"] == []


# --------------------------------------------------------------------------- #
# dialogs ocr
# --------------------------------------------------------------------------- #


def _run_dialogs_ocr(service_cls: MagicMock) -> None:
    from tg_agent.cli.commands import dialogs

    pool = MagicMock()
    pool.clients = {"+79000000001": MagicMock()}
    pool.disconnect_all = AsyncMock()
    db = MagicMock()
    db.close = AsyncMock()
    db.get_account_summaries = AsyncMock(return_value=[])
    args = argparse.Namespace(
        config="config.yaml", dialogs_action="ocr", phone="+79000000001", chat_id="@chan", message_id=7
    )

    async def fake_init_db(_cfg):
        return AppConfig(), db

    async def fake_init_pool(cfg, _db, **_kwargs):
        return cfg, pool

    with (
        patch("tg_agent.cli.commands.dialogs.runtime.init_db", side_effect=fake_init_db),
        patch("tg_agent.cli.commands.dialogs.runtime.init_pool", side_effect=fake_init_pool),
        patch("tg_agent.cli.commands.dialogs.TelegramActionService", service_cls),
    ):
        dialogs.run(args)


def _service_downloading(content: bytes = b"\x89PNG", name: str = "photo.png") -> MagicMock:
    downloads: list[Path] = []

    async def download_media(*, output_dir, **_kwargs):
        path = Path(output_dir) / name
        path.write_bytes(content)
        downloads.append(path)
        return SimpleNamespace(path=str(path))

    service_cls = MagicMock()
    service_cls.return_value.download_media = AsyncMock(side_effect=download_media)
    service_cls.downloads = downloads
    return service_cls


def test_dialogs_ocr_reads_the_message_image_and_removes_the_download(capsys, api):
    service_cls = _service_downloading()
    _run_dialogs_ocr(service_cls)

    assert capsys.readouterr().out.strip() == "TEXT IN IMAGE"
    kwargs = service_cls.return_value.download_media.call_args.kwargs
    assert (kwargs["chat_id"], kwargs["message_id"], kwargs["phone"]) == ("@chan", 7, "+79000000001")
    [url] = [part["image_url"]["url"] for part in api["requests"][0]["body"]["messages"][0]["content"]]
    assert url.startswith("data:image/png;base64,")
    assert not service_cls.downloads[0].exists()  # the temporary download is gone


def test_dialogs_ocr_refuses_media_that_is_no_image(capsys, api):
    with pytest.raises(typer.Exit):
        _run_dialogs_ocr(_service_downloading(b"%PDF", "doc.pdf"))
    assert "not a PNG" in capsys.readouterr().err
    assert api["requests"] == []


def test_dialogs_ocr_without_a_key_makes_no_telegram_request(capsys, monkeypatch):
    monkeypatch.delenv(assetfeed_service.API_KEY_ENV, raising=False)
    service_cls = _service_downloading()
    with pytest.raises(typer.Exit):
        _run_dialogs_ocr(service_cls)
    assert assetfeed_service.API_KEY_ENV in capsys.readouterr().err
    service_cls.return_value.download_media.assert_not_called()
