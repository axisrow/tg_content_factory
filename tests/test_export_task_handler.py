"""Worker EXPORT task handler + payload wiring (issue #834, PR-3)."""

from __future__ import annotations

import asyncio
import contextlib
import json
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import MagicMock

import pytest
from pydantic import ValidationError

from tg_agent.database import Database
from tg_agent.models import (
    Channel,
    CollectionTask,
    CollectionTaskStatus,
    CollectionTaskType,
    ExportTaskPayload,
    Message,
)
from tg_agent.services.task_handlers.base import TaskHandlerContext
from tg_agent.services.task_handlers.export import ExportTaskHandler


async def _seed(db, channel_id=900, *, with_media_msg=False, username="chan", **channel_kw):
    await db.repos.channels.add_channel(
        Channel(channel_id=channel_id, title="Chan", username=username, channel_type="channel", **channel_kw)
    )
    for mid in (1, 2):
        await db.repos.messages.insert_message(
            Message(channel_id=channel_id, message_id=mid, text=f"m{mid}",
                    date=datetime(2026, 6, 12, 12, mid, tzinfo=timezone.utc))
        )
    if with_media_msg:
        await db.repos.messages.insert_message(
            Message(channel_id=channel_id, message_id=3, text="pic", media_type="photo",
                    date=datetime(2026, 6, 12, 12, 3, tzinfo=timezone.utc))
        )


def _context(db, *, client_pool=None) -> TaskHandlerContext:
    return TaskHandlerContext(
        collector=MagicMock(),
        channel_bundle=MagicMock(),
        tasks=db.repos.tasks,
        stop_event=asyncio.Event(),
        db=db,
        client_pool=client_pool,
    )


async def _make_task(db, payload: ExportTaskPayload):
    task_id = await db.repos.tasks.create_generic_task(
        CollectionTaskType.EXPORT, title="export", payload=payload
    )
    return await db.repos.tasks.get_collection_task(task_id)


async def _export_task(db, task_id: int) -> CollectionTask:
    """The task row, narrowed to a real row for the type checker."""
    task = await db.repos.tasks.get_collection_task(task_id)
    assert task is not None
    return task


# ── payload wiring ─────────────────────────────────────────────────────────


async def test_export_payload_roundtrips_through_repo(db):
    payload = ExportTaskPayload(channel_id=42, fmt="both", with_media=True, max_file_size_mb=7, limit=99)
    task = await _make_task(db, payload)
    assert isinstance(task.payload, ExportTaskPayload)
    assert task.payload.channel_id == 42
    assert task.payload.fmt == "both"
    assert task.payload.with_media is True
    assert task.payload.max_file_size_mb == 7
    assert task.payload.limit == 99


# ── handler ────────────────────────────────────────────────────────────────


async def test_handle_offline_writes_tree_and_completes(db, tmp_path):
    await _seed(db, 900)
    task = await _make_task(db, ExportTaskPayload(channel_id=900, fmt="both", out_dir=str(tmp_path)))
    await ExportTaskHandler(_context(db)).handle(task)

    refreshed = await db.repos.tasks.get_collection_task(task.id)
    assert refreshed.status == CollectionTaskStatus.COMPLETED
    names = {p.name for p in tmp_path.iterdir()}
    assert {"result.json", "messages.html", "export_manifest.json"} <= names


async def test_handle_invalid_payload_fails(db):
    # A non-export payload (plain dict) under an EXPORT task → FAILED.
    task_id = await db.repos.tasks.create_generic_task(
        CollectionTaskType.EXPORT, title="bad", payload={"task_kind": "nope"}
    )
    task = await db.repos.tasks.get_collection_task(task_id)
    await ExportTaskHandler(_context(db)).handle(task)
    refreshed = await db.repos.tasks.get_collection_task(task_id)
    assert refreshed.status == CollectionTaskStatus.FAILED


async def test_handle_unknown_channel_fails_without_writing(db, tmp_path):
    """#2018: nothing to export from is a failed task, not a completed one over an older tree."""
    task = await _make_task(db, ExportTaskPayload(channel_id=12345, out_dir=str(tmp_path)))
    await ExportTaskHandler(_context(db)).handle(task)
    refreshed = await db.repos.tasks.get_collection_task(task.id)
    assert refreshed.status == CollectionTaskStatus.FAILED
    assert "not found" in (refreshed.error or "")
    assert list(tmp_path.iterdir()) == []


async def test_handle_empty_channel_writes_empty_export(db, tmp_path):
    await db.repos.channels.add_channel(Channel(channel_id=907, title="Empty"))
    task = await _make_task(db, ExportTaskPayload(channel_id=907, fmt="both", out_dir=str(tmp_path)))
    await ExportTaskHandler(_context(db)).handle(task)
    refreshed = await db.repos.tasks.get_collection_task(task.id)
    assert refreshed.status == CollectionTaskStatus.COMPLETED
    result = json.loads((tmp_path / "result.json").read_text(encoding="utf-8"))
    assert result["messages"] == []


async def test_handle_with_media_no_pool_falls_back_offline(db, tmp_path):
    await _seed(db, 901, with_media_msg=True)
    task = await _make_task(db, ExportTaskPayload(channel_id=901, with_media=True, out_dir=str(tmp_path)))
    await ExportTaskHandler(_context(db, client_pool=None)).handle(task)
    refreshed = await db.repos.tasks.get_collection_task(task.id)
    assert refreshed.status == CollectionTaskStatus.COMPLETED
    data = json.loads((tmp_path / "result.json").read_text(encoding="utf-8"))
    media_msg = next(m for m in data["messages"] if m["id"] == 3)
    # No account → media represented as "not included", not a broken link.
    assert "not included" in media_msg["photo"].lower()


async def test_handle_with_media_downloads_via_action_service(db, tmp_path, monkeypatch):
    await _seed(db, 902, with_media_msg=True)

    from tg_agent.services.telegram_actions import MediaDownloadOutcome

    class FakeActionService:
        def __init__(self, pool):
            self._pool = pool

        async def download_media_sized(self, *, phone, chat_id, message_id, output_dir, max_size_bytes):
            return MediaDownloadOutcome(
                phone=phone, kind="photo", subdir="photos",
                path=str(Path(output_dir) / "photos" / f"{message_id}.jpg"),
                rel_path=f"photos/{message_id}.jpg", size_bytes=100,
            )

    monkeypatch.setattr("tg_agent.services.telegram_actions.TelegramActionService", FakeActionService)
    pool = MagicMock()
    pool.clients = {"+15550001111": object()}

    task = await _make_task(db, ExportTaskPayload(channel_id=902, with_media=True, out_dir=str(tmp_path)))
    await ExportTaskHandler(_context(db, client_pool=pool)).handle(task)

    refreshed = await db.repos.tasks.get_collection_task(task.id)
    assert refreshed.status == CollectionTaskStatus.COMPLETED
    data = json.loads((tmp_path / "result.json").read_text(encoding="utf-8"))
    media_msg = next(m for m in data["messages"] if m["id"] == 3)
    assert media_msg["photo"] == "photos/3.jpg"  # downloaded, linked relative path


def test_export_payload_rejects_invalid_fmt():
    with pytest.raises(ValidationError):
        ExportTaskPayload.model_validate({"channel_id": 1, "fmt": "pdf"})


async def test_handle_with_media_uses_username_for_resolve(db, tmp_path, monkeypatch):
    await _seed(db, 905, with_media_msg=True, username="publicchan")

    from tg_agent.services.telegram_actions import MediaDownloadOutcome

    captured = {}

    class FakeActionService:
        def __init__(self, pool):
            pass

        async def download_media_sized(self, *, phone, chat_id, message_id, output_dir, max_size_bytes):
            captured["chat_id"] = chat_id
            return MediaDownloadOutcome(
                phone=phone, kind="photo", subdir="photos",
                rel_path=f"photos/{message_id}.jpg", size_bytes=100,
            )

    monkeypatch.setattr("tg_agent.services.telegram_actions.TelegramActionService", FakeActionService)
    pool = MagicMock()
    pool.clients = {"+1": object()}
    task = await _make_task(db, ExportTaskPayload(channel_id=905, with_media=True, out_dir=str(tmp_path)))
    await ExportTaskHandler(_context(db, client_pool=pool)).handle(task)
    # Public channel → resolve by @username, not the bare numeric id.
    assert captured["chat_id"] == "publicchan"


async def test_handle_with_media_stops_on_stop_event(db, tmp_path, monkeypatch):
    await _seed(db, 906, with_media_msg=True)

    called = {"n": 0}

    class FakeActionService:
        def __init__(self, pool):
            pass

        async def download_media_sized(self, **kw):
            called["n"] += 1
            raise AssertionError("should not download after stop_event")

    monkeypatch.setattr("tg_agent.services.telegram_actions.TelegramActionService", FakeActionService)
    pool = MagicMock()
    pool.clients = {"+1": object()}
    ctx = _context(db, client_pool=pool)
    ctx.stop_event.set()  # request shutdown before downloads start

    task = await _make_task(db, ExportTaskPayload(channel_id=906, with_media=True, out_dir=str(tmp_path)))
    await ExportTaskHandler(ctx).handle(task)
    refreshed = await db.repos.tasks.get_collection_task(task.id)
    assert refreshed.status == CollectionTaskStatus.COMPLETED
    assert called["n"] == 0  # no downloads attempted


async def test_poll_export_task_exits_nonzero_on_failure(db):
    from tg_agent.cli.commands.export import _poll_export_task

    task_id = await db.repos.tasks.create_generic_task(
        CollectionTaskType.EXPORT, title="x", payload=ExportTaskPayload(channel_id=1)
    )
    await db.repos.tasks.update_collection_task(task_id, CollectionTaskStatus.FAILED, error="boom")
    with pytest.raises(SystemExit) as exc:
        await _poll_export_task(db, task_id, timeout=1.0, interval=0.01)
    assert exc.value.code == 1


async def test_poll_export_task_times_out_with_exit_2(db):
    from tg_agent.cli.commands.export import _poll_export_task

    # Task stays PENDING (no worker) → --wait should time out with a distinct code.
    task_id = await db.repos.tasks.create_generic_task(
        CollectionTaskType.EXPORT, title="x", payload=ExportTaskPayload(channel_id=1)
    )
    with pytest.raises(SystemExit) as exc:
        await _poll_export_task(db, task_id, timeout=0.05, interval=0.01)
    assert exc.value.code == 2


async def test_handle_with_media_skips_oversized_and_records(db, tmp_path, monkeypatch):
    await _seed(db, 903, with_media_msg=True)

    from tg_agent.services.telegram_actions import MediaDownloadOutcome

    class FakeActionService:
        def __init__(self, pool):
            pass

        async def download_media_sized(self, *, phone, chat_id, message_id, output_dir, max_size_bytes):
            return MediaDownloadOutcome(
                phone=phone, kind="photo", subdir="photos",
                size_bytes=9_000_000, skipped=True, reason="exceeds_max_size",
            )

    monkeypatch.setattr("tg_agent.services.telegram_actions.TelegramActionService", FakeActionService)
    pool = MagicMock()
    pool.clients = {"+15550001111": object()}

    task = await _make_task(
        db, ExportTaskPayload(channel_id=903, with_media=True, max_file_size_mb=3, out_dir=str(tmp_path))
    )
    await ExportTaskHandler(_context(db, client_pool=pool)).handle(task)

    manifest = json.loads((tmp_path / "export_manifest.json").read_text(encoding="utf-8"))
    assert manifest["media_skipped"] == 1
    entry = manifest["skipped_files"][0]
    assert entry["reason"] == "exceeds_max_size"
    assert entry["original_size_bytes"] == 9_000_000
    data = json.loads((tmp_path / "result.json").read_text(encoding="utf-8"))
    media_msg = next(m for m in data["messages"] if m["id"] == 3)
    assert "exceeds maximum size" in media_msg["photo"].lower()


# ── relative --output across the CLI → worker boundary (#2068) ──────────────

_INIT_DB_TARGET = "tg_agent.cli.runtime.init_db"


def _file_db(tmp_path):
    # File-backed: the CLI impl closes the handle it is given (fresh_database=True).
    db = Database(str(tmp_path / "export.db"), session_encryption_secret="test-session-encryption-key")
    asyncio.run(db.initialize())
    return db


def _run_media_export_cli(db, cli_init_patch, capsys, cwd, channel_id, output):
    """`export telegram --with-media` as a CLI started in ``cwd``; returns the task id."""
    from tg_agent.cli.commands.export import telegram_impl

    with contextlib.chdir(cwd), cli_init_patch(db, _INIT_DB_TARGET, fresh_database=True):
        asyncio.run(telegram_impl("config.yaml", channel_id=channel_id, with_media=True, output=output))
    # The enqueue line carries the id; a changed wording fails here as a ValueError.
    return int(capsys.readouterr().err.removeprefix("Enqueued media export task #").partition(";")[0])


def test_relative_output_is_resolved_from_the_cli_cwd(tmp_path, cli_init_patch, capsys):
    """#2068: `--output selected` from two CLI dirs, the worker in a third.

    The relative path used to reach the worker as written, so both exports
    landed in the worker's ``selected/`` and the second manifest overwrote the
    first.
    """
    from tg_agent.cli.commands.export import _poll_export_task

    db = _file_db(tmp_path)
    try:
        worker_dir = tmp_path / "worker"
        worker_dir.mkdir()
        exports = []
        for name, channel_id in (("a", 900), ("b", 901)):
            asyncio.run(_seed(db, channel_id))
            cli_dir = tmp_path / name
            cli_dir.mkdir()
            task_id = _run_media_export_cli(db, cli_init_patch, capsys, cli_dir, channel_id, "selected")
            exports.append((cli_dir / "selected", channel_id, task_id))

        with contextlib.chdir(worker_dir):  # the worker's cwd is none of the CLI's
            for target, channel_id, task_id in exports:
                task = asyncio.run(_export_task(db, task_id))
                asyncio.run(ExportTaskHandler(_context(db)).handle(task))
                asyncio.run(_poll_export_task(db, task_id, timeout=1.0, interval=0.01))
                manifest = json.loads((target / "export_manifest.json").read_text(encoding="utf-8"))
                assert manifest["channel_id"] == channel_id
                assert isinstance(task.payload, ExportTaskPayload)
                assert task.payload.out_dir == str(target.resolve())  # pinned before the task left the CLI
        assert not (worker_dir / "selected").exists()

        # --wait reports where the tree really went.
        report = capsys.readouterr().err
        for target, _, task_id in exports:
            assert f"Export task #{task_id} completed: Exported 2 msgs to {target.resolve()}" in report
    finally:
        asyncio.run(db.close())


def test_media_export_without_output_leaves_the_default_to_the_worker(tmp_path, cli_init_patch, capsys):
    db = _file_db(tmp_path)
    try:
        asyncio.run(_seed(db, 900))  # an unknown channel is refused before the queue (#2018)
        task_id = _run_media_export_cli(db, cli_init_patch, capsys, tmp_path, 900, None)
        task = asyncio.run(_export_task(db, task_id))
        # No --output: the worker's data/exports default stays the worker's decision.
        assert isinstance(task.payload, ExportTaskPayload) and task.payload.out_dir is None
    finally:
        asyncio.run(db.close())
