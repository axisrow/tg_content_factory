"""Size-aware media download for export (issue #834, PR-2)."""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest

from tg_agent.services.telegram_actions import (
    TelegramActionMessageNotFoundError,
    TelegramActionNoMediaError,
    TelegramActionPathEscapeError,
    TelegramActionService,
    classify_media_kind,
    media_subdir,
)


def _pool_with_client(client):
    pool = MagicMock()
    pool.get_native_client_by_phone = AsyncMock(return_value=(client, "+1"))
    pool.get_available_client = AsyncMock(return_value=(client, "+1"))
    pool.get_client_by_phone = AsyncMock(return_value=(client, "+1"))
    pool.release_client = AsyncMock()
    return pool


def _client_for(message, *, download_path=None):
    """A client whose ``download_media(message, file=<dir>)`` behaves as
    Telethon's: the file is named after *download_path*, written into ``file``
    and its path returned. ``None`` is the no-media answer."""

    async def _download(msg, *, file: str):
        if download_path is None:
            return None
        landed = Path(file) / Path(download_path).name
        landed.write_bytes(b"\xff\xd8jpeg bytes")
        return str(landed)

    client = AsyncMock()
    client.get_entity = AsyncMock(return_value="entity")

    async def _iter(entity, ids):
        yield message

    client.iter_messages = MagicMock(return_value=_iter("entity", message.id if message else 0))
    client.download_media = AsyncMock(side_effect=_download)
    return client


def _photo_message(size=1000):
    return SimpleNamespace(id=7, media=object(), photo=True, file=SimpleNamespace(size=size, mime_type="image/jpeg"))


# ── pure helpers ──────────────────────────────────────────────────────────


def test_classify_media_kind():
    assert classify_media_kind(_photo_message()) == "photo"
    assert classify_media_kind(SimpleNamespace(voice=True, file=None)) == "voice"
    assert classify_media_kind(SimpleNamespace(video=True, file=None)) == "video"
    # Round video notes are a distinct kind (TG Desktop video_messages/).
    assert classify_media_kind(SimpleNamespace(video=True, video_note=True, file=None)) == "video_note"
    assert classify_media_kind(SimpleNamespace(file=SimpleNamespace(mime_type="video/mp4"))) == "video"
    assert classify_media_kind(SimpleNamespace(file=SimpleNamespace(mime_type="application/pdf"))) == "file"


def test_media_subdir_mapping():
    assert media_subdir("photo") == "photos"
    assert media_subdir("video") == "video_files"
    assert media_subdir("video_note") == "video_messages"
    assert media_subdir("voice") == "voice_messages"
    assert media_subdir("file") == "files"
    assert media_subdir("unknown") == "files"


# ── download_media_sized ──────────────────────────────────────────────────


@pytest.mark.anyio
async def test_downloads_under_threshold_into_typed_subdir(tmp_path):
    msg = _photo_message(size=1000)
    download_path = str(tmp_path / "photos" / "img.jpg")
    client = _client_for(msg, download_path=download_path)
    svc = TelegramActionService(_pool_with_client(client))

    outcome = await svc.download_media_sized(
        phone="+1", chat_id="@c", message_id=7, output_dir=tmp_path, max_size_bytes=3 * 1024 * 1024
    )

    assert outcome.skipped is False
    assert outcome.kind == "photo"
    assert outcome.subdir == "photos"
    assert outcome.rel_path == "photos/img.jpg"
    assert outcome.size_bytes == 1000
    client.download_media.assert_awaited_once()
    # told to write into a directory of its own inside photos/, not into the export tree itself
    _, kwargs = client.download_media.call_args
    assert Path(kwargs["file"]).parent == tmp_path / "photos"


@pytest.mark.anyio
async def test_skips_over_threshold_without_downloading(tmp_path):
    msg = _photo_message(size=9_000_000)
    client = _client_for(msg, download_path=str(tmp_path / "photos" / "big.jpg"))
    svc = TelegramActionService(_pool_with_client(client))

    outcome = await svc.download_media_sized(
        phone="+1", chat_id="@c", message_id=7, output_dir=tmp_path, max_size_bytes=3 * 1024 * 1024
    )

    assert outcome.skipped is True
    assert outcome.reason == "exceeds_max_size"
    assert outcome.size_bytes == 9_000_000
    assert outcome.path is None
    client.download_media.assert_not_awaited()


@pytest.mark.anyio
async def test_unknown_size_skipped_when_limit_set(tmp_path):
    # Telegram omits size for some media → must not bypass the limit (#938).
    msg = SimpleNamespace(id=7, media=object(), photo=True, file=SimpleNamespace(size=None, mime_type="image/jpeg"))
    client = _client_for(msg, download_path=str(tmp_path / "photos" / "x.jpg"))
    svc = TelegramActionService(_pool_with_client(client))

    outcome = await svc.download_media_sized(
        phone="+1", chat_id="@c", message_id=7, output_dir=tmp_path, max_size_bytes=3 * 1024 * 1024
    )
    assert outcome.skipped is True
    assert outcome.reason == "size_unknown"
    client.download_media.assert_not_awaited()


@pytest.mark.anyio
async def test_unknown_size_downloads_when_no_limit(tmp_path):
    msg = SimpleNamespace(id=7, media=object(), photo=True, file=SimpleNamespace(size=None, mime_type="image/jpeg"))
    client = _client_for(msg, download_path=str(tmp_path / "photos" / "x.jpg"))
    svc = TelegramActionService(_pool_with_client(client))

    outcome = await svc.download_media_sized(
        phone="+1", chat_id="@c", message_id=7, output_dir=tmp_path, max_size_bytes=None
    )
    assert outcome.skipped is False
    client.download_media.assert_awaited_once()


@pytest.mark.anyio
async def test_no_limit_always_downloads(tmp_path):
    msg = _photo_message(size=50_000_000)
    client = _client_for(msg, download_path=str(tmp_path / "photos" / "huge.jpg"))
    svc = TelegramActionService(_pool_with_client(client))

    outcome = await svc.download_media_sized(
        phone="+1", chat_id="@c", message_id=7, output_dir=tmp_path, max_size_bytes=None
    )

    assert outcome.skipped is False
    client.download_media.assert_awaited_once()


@pytest.mark.anyio
async def test_document_goes_to_files_subdir(tmp_path):
    msg = SimpleNamespace(
        id=8, media=object(), file=SimpleNamespace(size=100, mime_type="application/pdf")
    )
    client = _client_for(msg, download_path=str(tmp_path / "files" / "doc.pdf"))
    svc = TelegramActionService(_pool_with_client(client))

    outcome = await svc.download_media_sized(
        phone="+1", chat_id="@c", message_id=8, output_dir=tmp_path, max_size_bytes=None
    )
    assert outcome.kind == "file"
    assert outcome.subdir == "files"
    assert outcome.rel_path == "files/doc.pdf"


@pytest.mark.anyio
async def test_no_media_raises(tmp_path):
    msg = SimpleNamespace(id=9, media=None)
    client = _client_for(msg, download_path=None)
    svc = TelegramActionService(_pool_with_client(client))

    with pytest.raises(TelegramActionNoMediaError):
        await svc.download_media_sized(phone="+1", chat_id="@c", message_id=9, output_dir=tmp_path)


@pytest.mark.anyio
async def test_message_not_found_raises(tmp_path):
    client = _client_for(None, download_path=None)

    async def _empty(entity, ids):
        return
        yield  # pragma: no cover

    client.iter_messages = MagicMock(return_value=_empty("entity", 0))
    svc = TelegramActionService(_pool_with_client(client))

    with pytest.raises(TelegramActionMessageNotFoundError):
        await svc.download_media_sized(phone="+1", chat_id="@c", message_id=99, output_dir=tmp_path)


# ── mutation slice #7 killer tests ────────────────────────────────────────


@pytest.mark.anyio
async def test_no_media_sized_error_carries_code(tmp_path):
    """The no-media failure code is part of the CLI error contract."""
    msg = SimpleNamespace(id=9, media=None)
    client = _client_for(msg, download_path=None)
    svc = TelegramActionService(_pool_with_client(client))

    with pytest.raises(TelegramActionNoMediaError, match=r"^no_media$"):
        await svc.download_media_sized(phone="+1", chat_id="@c", message_id=9, output_dir=tmp_path)


@pytest.mark.anyio
async def test_size_equal_to_limit_downloads(tmp_path):
    """A file exactly at the limit is not oversized — boundary is strict >."""
    limit = 3 * 1024 * 1024
    msg = _photo_message(size=limit)
    client = _client_for(msg, download_path=str(tmp_path / "photos" / "edge.jpg"))
    svc = TelegramActionService(_pool_with_client(client))

    outcome = await svc.download_media_sized(
        phone="+1", chat_id="@c", message_id=7, output_dir=tmp_path, max_size_bytes=limit
    )

    assert outcome.skipped is False
    client.download_media.assert_awaited_once()


@pytest.mark.anyio
async def test_sized_path_escape_raises_with_code(tmp_path):
    """A download landing outside the output root must be rejected."""
    msg = _photo_message(size=1000)
    escape_path = str(tmp_path.parent / "escape.jpg")
    client = _client_for(msg)
    client.download_media = AsyncMock(return_value=escape_path)  # a path nothing wrote, outside the root
    svc = TelegramActionService(_pool_with_client(client))

    with pytest.raises(TelegramActionPathEscapeError, match=r"^path_escape$"):
        await svc.download_media_sized(
            phone="+1", chat_id="@c", message_id=7, output_dir=tmp_path, max_size_bytes=None
        )


@pytest.mark.anyio
async def test_repeat_download_into_existing_dir(tmp_path):
    """The typed subdir is created with exist_ok=True — a second export run
    into the same root must not fail on mkdir. The second file takes a free
    name, as Telethon gives it when the first one is still there."""
    msg = _photo_message(size=1000)
    download_path = str(tmp_path / "photos" / "img.jpg")
    client = _client_for(msg, download_path=download_path)

    async def _fresh_iter(entity, ids):
        yield msg

    client.iter_messages = MagicMock(side_effect=_fresh_iter)
    svc = TelegramActionService(_pool_with_client(client))

    first = await svc.download_media_sized(
        phone="+1", chat_id="@c", message_id=7, output_dir=tmp_path, max_size_bytes=None
    )
    second = await svc.download_media_sized(
        phone="+1", chat_id="@c", message_id=7, output_dir=tmp_path, max_size_bytes=None
    )

    assert first.rel_path == "photos/img.jpg"
    assert second.rel_path == "photos/img (1).jpg"


@pytest.mark.anyio
async def test_download_media_none_path_raises_no_media_code(tmp_path):
    """Unsized download: a falsy download result is the no_media failure."""
    msg = _photo_message(size=1000)
    client = _client_for(msg, download_path=None)
    svc = TelegramActionService(_pool_with_client(client))

    with pytest.raises(TelegramActionNoMediaError, match=r"^no_media$"):
        await svc.download_media(phone="+1", chat_id="@c", message_id=7, output_dir=tmp_path)


@pytest.mark.anyio
async def test_download_media_path_escape_raises_with_code(tmp_path):
    """Unsized download rejects paths escaping the output root too."""
    msg = _photo_message(size=1000)
    escape_path = str(tmp_path.parent / "escape.jpg")
    client = _client_for(msg)
    client.download_media = AsyncMock(return_value=escape_path)  # a path nothing wrote, outside the root
    svc = TelegramActionService(_pool_with_client(client))

    with pytest.raises(TelegramActionPathEscapeError, match=r"^path_escape$"):
        await svc.download_media(phone="+1", chat_id="@c", message_id=7, output_dir=tmp_path)


# ── a failed download leaves no cut file in the export tree (#2042) ─────────


def _telethon_like_download(files: dict[int, tuple[str, bytes]], dying: frozenset[int] = frozenset()):
    """``download_media(message, file=<dir>)`` as Telethon runs it with a
    directory: the file is named inside the directory and written as the bytes
    arrive. A dying transfer raises once its first bytes are on disk."""

    async def _download(message, *, file: str):
        name, content = files[message.id]
        target = Path(file) / name
        with open(target, "wb") as handle:
            handle.write(content[:9] if message.id in dying else content)
        if message.id in dying:
            raise OSError("connection reset")
        return str(target)

    return _download


@pytest.mark.anyio
async def test_failed_download_leaves_no_cut_file_in_the_export_tree(tmp_path):
    """#2042: Telethon keeps what it wrote when a transfer dies. Nothing of it reaches the export tree."""
    msg = _photo_message(size=1000)
    client = _client_for(msg)
    client.download_media = _telethon_like_download({7: ("cut.jpg", b"whole picture")}, dying=frozenset({7}))
    svc = TelegramActionService(_pool_with_client(client))

    with pytest.raises(OSError, match="connection reset"):
        await svc.download_media_sized(
            phone="+1", chat_id="@c", message_id=7, output_dir=tmp_path, max_size_bytes=None
        )

    assert list((tmp_path / "photos").iterdir()) == []


@pytest.mark.anyio
async def test_finished_download_leaves_only_its_file_in_the_export_tree(tmp_path):
    msg = _photo_message(size=1000)
    client = _client_for(msg)
    client.download_media = _telethon_like_download({7: ("img.jpg", b"whole picture")})
    svc = TelegramActionService(_pool_with_client(client))

    outcome = await svc.download_media_sized(
        phone="+1", chat_id="@c", message_id=7, output_dir=tmp_path, max_size_bytes=None
    )

    assert outcome.rel_path == "photos/img.jpg"
    assert (tmp_path / "photos" / "img.jpg").read_bytes() == b"whole picture"
    assert [p.name for p in (tmp_path / "photos").iterdir()] == ["img.jpg"]


@pytest.mark.anyio
async def test_finished_download_takes_a_free_name_and_keeps_earlier_files(tmp_path):
    """A directory an earlier export used, and two messages whose files share a
    name: every file keeps its own content, the later ones as ``name (i)`` — the
    rule Telethon follows when it names a download itself."""
    (tmp_path / "photos").mkdir()
    (tmp_path / "photos" / "img.jpg").write_bytes(b"earlier export")
    client = _client_for(_photo_message(size=1000))
    client.download_media = _telethon_like_download(
        {7: ("img.jpg", b"first message"), 8: ("img.jpg", b"second message")}
    )

    async def _fresh_iter(entity, ids):
        yield SimpleNamespace(
            id=ids, media=object(), photo=True, file=SimpleNamespace(size=1000, mime_type="image/jpeg")
        )

    client.iter_messages = MagicMock(side_effect=_fresh_iter)
    svc = TelegramActionService(_pool_with_client(client))

    rel_paths = [
        (
            await svc.download_media_sized(
                phone="+1", chat_id="@c", message_id=mid, output_dir=tmp_path, max_size_bytes=None
            )
        ).rel_path
        for mid in (7, 8)
    ]

    assert rel_paths == ["photos/img (1).jpg", "photos/img (2).jpg"]
    photos = tmp_path / "photos"
    assert {p.name: p.read_bytes() for p in photos.iterdir()} == {
        "img.jpg": b"earlier export",
        "img (1).jpg": b"first message",
        "img (2).jpg": b"second message",
    }
