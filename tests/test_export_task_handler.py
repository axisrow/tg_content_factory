"""Worker EXPORT task handler + payload wiring (issue #834, PR-3)."""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
from datetime import datetime, timezone
from pathlib import Path
from threading import Event
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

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
from tg_agent.utils import files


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


async def _seed_photos(db, channel_id: int, count: int) -> None:
    """A public channel whose only messages are *count* photos, 1..count."""
    await db.repos.channels.add_channel(
        Channel(channel_id=channel_id, title="Chan", username="chan", channel_type="channel")
    )
    for mid in range(1, count + 1):
        await db.repos.messages.insert_message(
            Message(channel_id=channel_id, message_id=mid, text=f"pic {mid}", media_type="photo",
                    date=datetime(2026, 6, 12, 12, mid, tzinfo=timezone.utc))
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


# ── a confirmed cancel stops a running export (#2038) ───────────────────────


def _pool_with_an_account() -> MagicMock:
    pool = MagicMock()
    pool.clients = {"+15550001111": object()}
    return pool


def _cancelling_action_service(monkeypatch, db, task_id: int, downloaded: list[int]) -> None:
    """Stand in for the download service: it notes the message ids it is asked
    for and writes each file like a finished download. ``scheduler task-cancel``
    lands while the first download is still in flight — the row flips to
    cancelled exactly as the CLI's command writes it."""
    from tg_agent.services.telegram_actions import MediaDownloadOutcome

    class FakeActionService:
        def __init__(self, pool):
            pass

        async def download_media_sized(self, *, phone, chat_id, message_id, output_dir, max_size_bytes):
            downloaded.append(message_id)
            if len(downloaded) == 1:
                assert await db.repos.tasks.cancel_collection_task(task_id)
            photos = Path(output_dir) / "photos"
            photos.mkdir(parents=True, exist_ok=True)
            (photos / f"{message_id}.jpg").write_bytes(b"whole picture")
            return MediaDownloadOutcome(
                phone=phone, kind="photo", subdir="photos",
                rel_path=f"photos/{message_id}.jpg", size_bytes=14,
            )

    monkeypatch.setattr("tg_agent.services.telegram_actions.TelegramActionService", FakeActionService)


async def test_handle_with_media_cancelled_mid_run_downloads_no_further_and_publishes_nothing(
    db, tmp_path, monkeypatch
):
    """#2038: the cancel is confirmed while the first of three downloads is in
    flight. That download may finish; no next one starts and no tree is
    published over the cancelled task."""
    await _seed_photos(db, 910, count=3)
    task = await _make_task(db, ExportTaskPayload(channel_id=910, with_media=True, out_dir=str(tmp_path)))
    downloaded: list[int] = []
    _cancelling_action_service(monkeypatch, db, task.id, downloaded)

    await ExportTaskHandler(_context(db, client_pool=_pool_with_an_account())).handle(task)

    row = await _export_task(db, task.id)
    assert downloaded == [1]  # the download in flight finished; none started after the cancel
    assert row.status == CollectionTaskStatus.CANCELLED
    # the row stays as the cancel wrote it
    assert (row.messages_collected, row.note) == (task.messages_collected, task.note)
    assert list(tmp_path.iterdir()) == []  # not even the media folder: nothing of this export is published


async def test_handle_with_media_cancelled_during_the_last_download_publishes_nothing(db, tmp_path, monkeypatch):
    """#2038: the last download is in flight when the cancel lands — the
    download loop alone would not notice it."""
    await _seed_photos(db, 911, count=1)
    task = await _make_task(db, ExportTaskPayload(channel_id=911, with_media=True, out_dir=str(tmp_path)))
    downloaded: list[int] = []
    _cancelling_action_service(monkeypatch, db, task.id, downloaded)

    await ExportTaskHandler(_context(db, client_pool=_pool_with_an_account())).handle(task)

    row = await _export_task(db, task.id)
    assert downloaded == [1]
    assert row.status == CollectionTaskStatus.CANCELLED
    assert (row.messages_collected, row.note) == (task.messages_collected, task.note)
    assert list(tmp_path.iterdir()) == []


# ── a cancelled export overwrites nothing in another project's export (#2196) ──


def _same_name_media_client(downloads: list[bytes], *, on_first_download=None) -> AsyncMock:
    """A telethon-like client (as the real download service consumes one) whose
    every transfer is a photo called same.jpg, carrying the next bytes in
    *downloads*. ``on_first_download`` runs once the first file is on disk —
    where a cancel lands mid-transfer in the field."""
    state = {"n": 0}

    def message(mid: int) -> SimpleNamespace:
        return SimpleNamespace(
            id=mid, media=object(), photo=True, file=SimpleNamespace(size=100, mime_type="image/jpeg")
        )

    async def _iter(entity, ids):
        yield message(ids)

    async def _download(msg, *, file: str):
        target = Path(file) / "same.jpg"
        target.write_bytes(downloads[state["n"]])
        state["n"] += 1
        if state["n"] == 1 and on_first_download is not None:
            await on_first_download()
        return str(target)

    client = AsyncMock()
    client.iter_messages = _iter
    client.download_media = _download
    return client


def _media_pool(client: AsyncMock) -> MagicMock:
    pool = _pool_with_an_account()
    pool.get_native_client_by_phone = AsyncMock(return_value=(client, "+15550001111"))
    pool.release_client = AsyncMock()
    return pool


async def test_a_cancelled_export_preserves_another_projects_completed_export(db, tmp_path):
    """#2196: two media exports to one directory, both photos named same.jpg.
    Cancelling the first must leave the bytes, JSON and manifest of the second
    exactly as that second export published them."""
    await _seed_photos(db, 920, count=1)  # export A — the cancelled one
    await _seed_photos(db, 921, count=1)  # export B — another project, completes
    task_a = await _make_task(db, ExportTaskPayload(channel_id=920, with_media=True, out_dir=str(tmp_path)))

    async def cancel_a() -> None:
        await db.repos.tasks.cancel_collection_task(task_a.id)

    await ExportTaskHandler(
        _context(
            db,
            client_pool=_media_pool(_same_name_media_client([b"export A picture"], on_first_download=cancel_a)),
        )
    ).handle(task_a)
    assert (await _export_task(db, task_a.id)).status == CollectionTaskStatus.CANCELLED

    task_b = await _make_task(db, ExportTaskPayload(channel_id=921, with_media=True, out_dir=str(tmp_path)))
    await ExportTaskHandler(
        _context(db, client_pool=_media_pool(_same_name_media_client([b"export B picture"])))
    ).handle(task_b)
    assert (await _export_task(db, task_b.id)).status == CollectionTaskStatus.COMPLETED

    # B's tree alone: its JSON and the attachment carrying B's bytes.
    assert json.loads((tmp_path / "result.json").read_text(encoding="utf-8"))["id"] == 921
    photos = list((tmp_path / "photos").iterdir())
    assert [p.name for p in photos] == ["same.jpg"]
    assert photos[0].read_bytes() == b"export B picture"
    data = json.loads((tmp_path / "result.json").read_text(encoding="utf-8"))
    assert data["messages"][0]["photo"] == "photos/same.jpg"


@pytest.mark.xfail(
    strict=True, raises=AssertionError, reason="#2215: publication can proceed after a cancellation in the lock wait",
)
async def test_an_export_cancelled_while_waiting_to_publish_preserves_the_current_tree(db, tmp_path, monkeypatch):
    await _seed_photos(db, 920, count=1)
    await _seed_photos(db, 921, count=1)
    prior = await _make_task(db, ExportTaskPayload(channel_id=920, with_media=True, out_dir=str(tmp_path)))
    await ExportTaskHandler(_context(db, client_pool=_media_pool(
        _same_name_media_client([b"published photo"]),
    ))).handle(prior)
    task = await _make_task(db, ExportTaskPayload(channel_id=921, with_media=True, out_dir=str(tmp_path)))
    handler = ExportTaskHandler(_context(db, client_pool=_media_pool(_same_name_media_client([b"cancelled photo"]))))

    before = {path.relative_to(tmp_path): path.read_bytes() for path in tmp_path.rglob("*") if path.is_file()}
    assert before[Path("photos/same.jpg")] == b"published photo"
    real_lock = files._one_publisher
    waiting, release = Event(), Event()

    @contextlib.contextmanager
    def held_publish_lock(directory):
        if directory == tmp_path:
            waiting.set()
            if not release.wait(5):
                raise TimeoutError("test did not release the publish lock")
        with real_lock(directory):
            yield

    monkeypatch.setattr(files, "_one_publisher", held_publish_lock)
    export = asyncio.create_task(handler.handle(task))
    try:
        assert await asyncio.to_thread(waiting.wait, 5)
        assert await db.repos.tasks.cancel_collection_task(task.id)
    finally:
        release.set()
        await asyncio.wait_for(export, 5)

    assert (await _export_task(db, task.id)).status == CollectionTaskStatus.CANCELLED
    assert {path.relative_to(tmp_path): path.read_bytes() for path in tmp_path.rglob("*") if path.is_file()} == before


async def test_the_last_committed_export_leaves_a_self_consistent_tree(db, tmp_path):
    """#2196: two completed exports race for one directory — whatever export
    commits last, its JSON and its media bytes land together; no media reference
    of the published tree resolves to another export's download."""
    await _seed_photos(db, 930, count=1)  # export B — completes first
    await _seed_photos(db, 931, count=1)  # export A — commits after it

    task_b = await _make_task(db, ExportTaskPayload(channel_id=930, with_media=True, out_dir=str(tmp_path)))
    await ExportTaskHandler(
        _context(db, client_pool=_media_pool(_same_name_media_client([b"export B picture"])))
    ).handle(task_b)
    assert (await _export_task(db, task_b.id)).status == CollectionTaskStatus.COMPLETED

    task_a = await _make_task(db, ExportTaskPayload(channel_id=931, with_media=True, out_dir=str(tmp_path)))
    await ExportTaskHandler(
        _context(db, client_pool=_media_pool(_same_name_media_client([b"export A picture"])))
    ).handle(task_a)
    assert (await _export_task(db, task_a.id)).status == CollectionTaskStatus.COMPLETED

    data = json.loads((tmp_path / "result.json").read_text(encoding="utf-8"))
    assert data["id"] == 931  # the tree is the last export's
    assert data["messages"][0]["photo"] == "photos/same.jpg"
    photos = list((tmp_path / "photos").iterdir())
    assert [p.name for p in photos] == ["same.jpg"]  # no "(1)" dedup variants left behind
    assert photos[0].read_bytes() == b"export A picture"  # and that reference holds this export's bytes


# ── a failed download leaves no cut file in the export tree (#2042) ─────────


def _telethon_like_client() -> AsyncMock:
    """A client whose ``download_media(message, file=<dir>)`` runs as Telethon's
    does: the file is named inside the directory and written as the bytes
    arrive. The transfer of message 2 dies after its first bytes."""

    def message(mid: int) -> SimpleNamespace:
        return SimpleNamespace(
            id=mid, media=object(), photo=True, file=SimpleNamespace(size=100, mime_type="image/jpeg")
        )

    async def _iter(entity, ids):
        yield message(ids)

    async def _download(msg, *, file: str):
        target = Path(file) / f"{msg.id}.jpg"
        with open(target, "wb") as handle:
            handle.write(b"whole picture" if msg.id == 1 else b"half a pi")
        if msg.id == 2:
            raise OSError("connection reset")
        return str(target)

    client = AsyncMock()
    client.iter_messages = _iter
    client.download_media = _download
    return client


async def test_handle_with_media_a_failed_download_leaves_no_cut_file_in_the_tree(db, tmp_path, caplog):
    """#2042: through the real download service. The task reports the second
    photo skipped, the log says why, and the export tree holds the finished
    photo alone."""
    from tg_agent.services.telegram_export_builder import MEDIA_NOT_INCLUDED

    await _seed_photos(db, 912, count=2)
    pool = _pool_with_an_account()
    pool.get_native_client_by_phone = AsyncMock(return_value=(_telethon_like_client(), "+15550001111"))
    pool.release_client = AsyncMock()
    task = await _make_task(db, ExportTaskPayload(channel_id=912, with_media=True, out_dir=str(tmp_path)))

    with caplog.at_level(logging.WARNING, logger="tg_agent.services.task_handlers.export"):
        await ExportTaskHandler(_context(db, client_pool=pool)).handle(task)

    row = await _export_task(db, task.id)
    assert row.status == CollectionTaskStatus.COMPLETED
    assert "media download failed for msg 2; marking not included: connection reset" in caplog.text
    manifest = json.loads((tmp_path / "export_manifest.json").read_text(encoding="utf-8"))
    assert (manifest["media_included"], manifest["media_skipped"]) == (1, 1)
    assert manifest["skipped_files"] == [
        {"message_id": 2, "media_type": "photo", "reason": "download_failed", "original_size_bytes": None}
    ]
    photos = tmp_path / "photos"
    assert [p.name for p in photos.iterdir()] == ["1.jpg"]
    assert (photos / "1.jpg").read_bytes() == b"whole picture"
    data = json.loads((tmp_path / "result.json").read_text(encoding="utf-8"))
    first, second = data["messages"]
    assert first["photo"] == "photos/1.jpg"
    assert second["file"] == MEDIA_NOT_INCLUDED  # a failed download is reported like any missing file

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
