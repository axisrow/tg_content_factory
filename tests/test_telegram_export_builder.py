"""Tests for the Telegram-Desktop export builder (issue #834)."""

from __future__ import annotations

import asyncio
import errno
import json
import os
import re
import signal
import subprocess
import sys
import threading
import time
from contextlib import suppress
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pytest

from tests.export_helpers import disk_full
from tg_agent.models import Channel, Message
from tg_agent.services.telegram_export_builder import (
    MANIFEST_JSON_NAME,
    MEDIA_NOT_INCLUDED,
    MEDIA_TOO_BIG,
    REASON_EXCEEDS_MAX_SIZE,
    RESULT_JSON_NAME,
    MediaArtifact,
    TelegramExportBuilder,
    html_page_name,
    is_export_file,
    offline_media_resolver,
    telegram_chat_type,
)
from tg_agent.utils.files import publish_tree, replace_files


def _channel(**kw: Any) -> Channel:
    base: dict[str, Any] = dict(channel_id=100, title="Test Channel", username="testchan", channel_type="channel")
    base.update(kw)
    return Channel(**base)


def _msg(message_id: int, **kw: Any) -> Message:
    base: dict[str, Any] = dict(
        channel_id=100,
        message_id=message_id,
        date=datetime(2026, 6, 12, 15, 4, 5, tzinfo=timezone.utc),
        text=f"message {message_id}",
    )
    base.update(kw)
    return Message(**base)


# ── pure helpers ──────────────────────────────────────────────────────────


def test_html_page_name_convention():
    assert html_page_name(0) == "messages.html"
    assert html_page_name(1) == "messages2.html"
    assert html_page_name(4) == "messages5.html"


def test_is_export_file_matches_the_written_names():
    """The stale-file cleaner must own every name the builder writes, and nothing else."""
    written = [RESULT_JSON_NAME, MANIFEST_JSON_NAME, *(html_page_name(i) for i in range(12))]
    assert all(is_export_file(name) for name in written)
    assert not any(
        is_export_file(name) for name in ("photos", "1.jpg", "result.json.bak", "my_messages.html")
    )


def test_telegram_chat_type_public_vs_private():
    assert telegram_chat_type(_channel(channel_type="channel", username="x")) == "public_channel"
    assert telegram_chat_type(_channel(channel_type="channel", username=None)) == "private_channel"
    assert telegram_chat_type(_channel(channel_type="supergroup", username="x")) == "public_supergroup"
    assert telegram_chat_type(_channel(channel_type="group", username=None)) == "private_group"


def test_offline_resolver_marks_media_not_included():
    assert offline_media_resolver(_msg(1, text="x")) is None  # no media
    art = offline_media_resolver(_msg(2, media_type="photo"))
    assert art is not None and art.skipped and art.kind == "photo"


# ── result.json structure ─────────────────────────────────────────────────


def test_result_json_top_level_and_message_shape():
    ch = _channel()
    msgs = [_msg(10, sender_id=42, sender_kind="user", sender_name="Alice")]
    result = TelegramExportBuilder().build_result_json(ch, msgs, {10: None})

    assert result["name"] == "Test Channel"
    assert result["type"] == "public_channel"
    assert result["id"] == 100
    assert len(result["messages"]) == 1

    m = result["messages"][0]
    assert m["id"] == 10
    assert m["type"] == "message"
    assert m["from"] == "Alice"
    assert m["from_id"] == "user42"
    assert m["date"] == "2026-06-12T15:04:05"
    assert m["date_unixtime"] == str(int(datetime(2026, 6, 12, 15, 4, 5, tzinfo=timezone.utc).timestamp()))
    assert m["text"] == "message 10"
    assert m["text_entities"] == [{"type": "plain", "text": "message 10"}]


def test_channel_broadcast_post_attributed_to_channel():
    ch = _channel()
    # No sender_id → channel broadcast post.
    result = TelegramExportBuilder().build_result_json(ch, [_msg(11)], {11: None})
    m = result["messages"][0]
    assert m["from_id"] == "channel100"
    assert m["from"] == "Test Channel"


def test_reactions_mapped_to_telegram_shape():
    ch = _channel()
    msg = _msg(12, reactions_json=json.dumps([{"emoji": "👍", "count": 5}]))
    result = TelegramExportBuilder().build_result_json(ch, [msg], {12: None})
    assert result["messages"][0]["reactions"] == [{"type": "emoji", "count": 5, "emoji": "👍"}]


def test_service_message_shape():
    ch = _channel()
    msg = _msg(
        13, text=None, service_action_semantic="pin_message",
        sender_id=42, sender_kind="user", sender_name="Alice",
    )
    result = TelegramExportBuilder().build_result_json(ch, [msg], {13: None})
    m = result["messages"][0]
    assert m["type"] == "service"
    assert m["action"] == "pin_message"
    assert m["actor"] == "Alice"
    assert m["text"] == ""


def test_forwarded_from_marker():
    ch = _channel()
    msg = _msg(14, forward_from_channel_id=999)
    result = TelegramExportBuilder().build_result_json(ch, [msg], {14: None})
    assert result["messages"][0]["forwarded_from"] == "channel999"


# ── media placeholders ─────────────────────────────────────────────────────


def test_media_skipped_uses_exact_placeholder_strings():
    ch = _channel()
    msgs = [_msg(20, media_type="photo"), _msg(21, media_type="document")]
    artifacts: dict[int, MediaArtifact | None] = {
        20: MediaArtifact(kind="photo", skipped=True, reason="not_included"),
        21: MediaArtifact(kind="file", skipped=True, reason=REASON_EXCEEDS_MAX_SIZE, size_bytes=9_000_000),
    }
    result = TelegramExportBuilder().build_result_json(ch, msgs, artifacts)
    assert result["messages"][0]["photo"] == MEDIA_NOT_INCLUDED
    assert result["messages"][1]["file"] == MEDIA_TOO_BIG
    assert result["messages"][1]["media_type"] == "file"
    assert result["messages"][1]["file_size"] == 9_000_000


def test_media_downloaded_links_relative_path():
    ch = _channel()
    art: dict[int, MediaArtifact | None] = {
        30: MediaArtifact(kind="photo", rel_path="photos/photo_30.jpg", size_bytes=1234)
    }
    result = TelegramExportBuilder().build_result_json(ch, [_msg(30, media_type="photo")], art)
    assert result["messages"][0]["photo"] == "photos/photo_30.jpg"


# ── HTML rendering / pagination ────────────────────────────────────────────


def test_html_single_page_no_nav():
    ch = _channel()
    pages = TelegramExportBuilder().build_html_pages(ch, [_msg(1), _msg(2)], {1: None, 2: None}, page_size=10)
    assert len(pages) == 1
    name, html_doc = pages[0]
    assert name == "messages.html"
    assert "Test Channel" in html_doc
    assert 'class="pagination"' not in html_doc  # no nav div for a single page


def test_html_pagination_splits_and_links():
    ch = _channel()
    msgs = [_msg(i) for i in range(1, 6)]
    pages = TelegramExportBuilder().build_html_pages(ch, msgs, {m.message_id: None for m in msgs}, page_size=2)
    assert [p[0] for p in pages] == ["messages.html", "messages2.html", "messages3.html"]
    assert 'href="messages2.html"' in pages[0][1]  # first links Next
    assert "Previous" in pages[1][1] and "Next" in pages[1][1]  # middle has both
    assert "Next" not in pages[2][1].split("history")[-1]  # last has no Next link


def test_html_escapes_text():
    ch = _channel()
    msg = _msg(40, text="<script>alert(1)</script>", sender_name="Bob")
    pages = TelegramExportBuilder().build_html_pages(ch, [msg], {40: None}, page_size=10)
    assert "&lt;script&gt;" in pages[0][1]
    assert "<script>alert(1)</script>" not in pages[0][1]


# ── write_export end-to-end ────────────────────────────────────────────────


async def test_write_export_default_json_only(tmp_path):
    ch = _channel()
    summary = await TelegramExportBuilder().write_export(tmp_path, ch, [_msg(1)], fmt="json")
    files = {p.name for p in tmp_path.iterdir()}
    assert files == {RESULT_JSON_NAME, MANIFEST_JSON_NAME}
    assert summary.message_count == 1
    # result.json parses and is well-formed
    data = json.loads((tmp_path / RESULT_JSON_NAME).read_text(encoding="utf-8"))
    assert data["messages"][0]["id"] == 1


async def test_write_export_both_writes_html(tmp_path):
    ch = _channel()
    await TelegramExportBuilder().write_export(tmp_path, ch, [_msg(1), _msg(2)], fmt="both", page_size=1)
    names = {p.name for p in tmp_path.iterdir()}
    assert RESULT_JSON_NAME in names
    assert "messages.html" in names and "messages2.html" in names
    assert MANIFEST_JSON_NAME in names


async def test_write_export_manifest_records_skipped(tmp_path):
    ch = _channel()
    msgs = [_msg(1, media_type="document"), _msg(2, text="plain")]

    def resolver(m):
        if m.media_type:
            return MediaArtifact(kind="file", skipped=True, reason=REASON_EXCEEDS_MAX_SIZE, size_bytes=5_000_000)
        return None

    summary = await TelegramExportBuilder().write_export(tmp_path, ch, msgs, fmt="json", media_resolver=resolver)
    manifest = json.loads((tmp_path / MANIFEST_JSON_NAME).read_text(encoding="utf-8"))
    assert manifest["media_skipped"] == 1
    assert summary.media_skipped == 1
    entry = manifest["skipped_files"][0]
    assert entry["message_id"] == 1
    assert entry["reason"] == REASON_EXCEEDS_MAX_SIZE
    assert entry["original_size_bytes"] == 5_000_000
    assert entry["media_type"] == "document"


async def test_write_export_records_truncation_in_manifest(tmp_path):
    ch = _channel()
    summary = await TelegramExportBuilder().write_export(tmp_path, ch, [_msg(1)], fmt="json", truncated=True)
    assert summary.truncated is True
    manifest = json.loads((tmp_path / MANIFEST_JSON_NAME).read_text(encoding="utf-8"))
    assert manifest["truncated"] is True


async def test_write_export_offline_does_not_break_on_media(tmp_path):
    ch = _channel()
    msgs = [_msg(1, media_type="photo")]
    await TelegramExportBuilder().write_export(tmp_path, ch, msgs, fmt="both")
    data = json.loads((tmp_path / RESULT_JSON_NAME).read_text(encoding="utf-8"))
    assert data["messages"][0]["photo"] == MEDIA_NOT_INCLUDED
    # HTML still renders the placeholder, no broken link
    html_doc = (tmp_path / "messages.html").read_text(encoding="utf-8")
    assert MEDIA_NOT_INCLUDED in html_doc


@pytest.mark.parametrize("fmt", ["json", "html", "both"])
async def test_write_export_format_selection(tmp_path, fmt):
    ch = _channel()
    await TelegramExportBuilder().write_export(tmp_path, ch, [_msg(1)], fmt=fmt)
    names = {p.name for p in tmp_path.iterdir()}
    assert (RESULT_JSON_NAME in names) == (fmt in ("json", "both"))
    assert ("messages.html" in names) == (fmt in ("html", "both"))
    assert MANIFEST_JSON_NAME in names  # manifest always written


# ── a reused directory holds the last export only (#2019) ──────────────────


async def test_write_export_into_used_dir_leaves_only_this_run(tmp_path):
    (tmp_path / "notes.txt").write_text("not ours")
    await TelegramExportBuilder().write_export(
        tmp_path, _channel(title="Long"), [_msg(1), _msg(2), _msg(3)], fmt="both", page_size=1
    )
    assert "messages3.html" in {p.name for p in tmp_path.iterdir()}  # three pages and result.json

    summary = await TelegramExportBuilder().write_export(
        tmp_path, _channel(channel_id=2, title="Short"), [_msg(9)], fmt="html"
    )

    # The pages and result.json of the longer export are gone; the foreign file stays.
    assert sorted(p.name for p in tmp_path.iterdir()) == ["export_manifest.json", "messages.html", "notes.txt"]
    assert summary.files == ["messages.html", MANIFEST_JSON_NAME]
    page = (tmp_path / "messages.html").read_text(encoding="utf-8")
    assert "Short" in page and "Long" not in page


# ── a failed write keeps the previous export (#2026) ───────────────────────


async def test_write_export_failure_keeps_previous_tree(tmp_path):
    await TelegramExportBuilder().write_export(tmp_path, _channel(), [_msg(1)], fmt="html")
    previous = {p.name: p.read_bytes() for p in tmp_path.iterdir()}

    # The first page is already written when the second one hits the limit.
    with disk_full(tmp_path, "messages2.html*"), pytest.raises(OSError, match="File too large"):
        await TelegramExportBuilder().write_export(
            tmp_path, _channel(title="Rewritten"), [_msg(1), _msg(2)], fmt="html", page_size=1
        )

    assert {p.name: p.read_bytes() for p in tmp_path.iterdir()} == previous


# ── a page a directory blocks fails the export before it touches anything (#2197) ──


async def test_write_export_blocked_page_fails_and_keeps_the_previous_export_byte_for_byte(tmp_path):
    """#2197: a directory named like one of the new pages makes the commit raise
    before the first rename — the previous export stays exactly as it was."""

    await TelegramExportBuilder().write_export(tmp_path, _channel(), [_msg(1)], fmt="both")
    (tmp_path / "messages2.html").mkdir()
    previous = {p.name: (p.read_bytes() if p.is_file() else "<dir>") for p in tmp_path.iterdir()}

    with pytest.raises(OSError, match="messages2.html"):
        await TelegramExportBuilder().write_export(
            tmp_path, _channel(title="Rewritten"), [_msg(1), _msg(2)], fmt="both", page_size=1
        )

    assert {p.name: (p.read_bytes() if p.is_file() else "<dir>") for p in tmp_path.iterdir()} == previous
    assert (tmp_path / "messages2.html").is_dir()  # the blocker is named, never destroyed


async def test_write_export_a_blocked_page_refuses_before_the_first_rename(tmp_path, monkeypatch):
    """The refusal is a guard, not a half-commit that is rolled back: not one
    rename of the commit runs when a destination is blocked."""
    calls: list[Path] = []
    real_replace = os.replace

    def recording_replace(src, dst):
        if Path(dst).parent == tmp_path:
            calls.append(Path(dst))
        return real_replace(src, dst)

    await TelegramExportBuilder().write_export(tmp_path, _channel(), [_msg(1)], fmt="both")
    (tmp_path / "messages2.html").mkdir()

    monkeypatch.setattr(os, "replace", recording_replace)
    with pytest.raises(OSError, match="messages2.html"):
        await TelegramExportBuilder().write_export(
            tmp_path, _channel(title="Rewritten"), [_msg(1), _msg(2)], fmt="both", page_size=1
        )

    assert calls == []


async def test_write_export_retry_after_clearing_the_block_publishes_a_consistent_set(tmp_path):
    await TelegramExportBuilder().write_export(tmp_path, _channel(), [_msg(1)], fmt="both")
    (tmp_path / "messages2.html").mkdir()

    with pytest.raises(OSError, match="messages2.html"):
        await TelegramExportBuilder().write_export(
            tmp_path, _channel(title="Rewritten"), [_msg(1), _msg(2)], fmt="both", page_size=1
        )
    # the failed attempt cost the previous export nothing
    assert json.loads((tmp_path / RESULT_JSON_NAME).read_text(encoding="utf-8"))["name"] == "Test Channel"

    # An ordinary retry with a usable destination publishes one consistent set.
    import shutil as _shutil

    _shutil.rmtree(tmp_path / "messages2.html")
    await TelegramExportBuilder().write_export(
        tmp_path, _channel(title="Rewritten"), [_msg(1), _msg(2)], fmt="both", page_size=1
    )
    names = {p.name for p in tmp_path.iterdir()}
    assert names == {RESULT_JSON_NAME, "messages.html", "messages2.html", MANIFEST_JSON_NAME}
    for name in (RESULT_JSON_NAME, MANIFEST_JSON_NAME):
        assert json.loads((tmp_path / name).read_text(encoding="utf-8"))["name"] == "Rewritten"


# ── a stale page the disk will not let go keeps the previous export (#2220) ──


@pytest.mark.parametrize("immutable", [True, False], ids=["immutable-page", "unlink-refused"])
async def test_write_export_a_stale_page_the_disk_refuses_to_remove_keeps_the_previous_export(
    tmp_path, monkeypatch, immutable
):
    """#2220: the first export has two pages, the second one. The disk refuses
    to remove the first export's second page — an immutable page refuses its
    rename too (``uchg``), a plain refusal answers the unlink alone, under its
    own name or a backup's. The export fails, and the failure is true of the
    tree: the first export stands byte for byte, with nothing of the second
    under its names and no backup, journal or staging left. A retry once the
    disk lets go publishes the second export alone."""
    await TelegramExportBuilder().write_export(tmp_path, _channel(), [_msg(1), _msg(2)], fmt="both", page_size=1)
    previous = {p.name: p.read_bytes() for p in tmp_path.iterdir()}
    real_unlink, real_replace = Path.unlink, os.replace

    def is_stale_page(path: Path) -> bool:
        return path.parent == tmp_path and path.name.startswith("messages2.html")

    def refusing_unlink(self, *args, **kwargs):
        if is_stale_page(self):
            raise PermissionError(errno.EPERM, "the old export page will not go", str(self))
        return real_unlink(self, *args, **kwargs)

    def refusing_replace(src, dst):
        if immutable and is_stale_page(Path(src)):
            raise PermissionError(errno.EPERM, "the old export page will not go", str(src))
        return real_replace(src, dst)

    replacement = _channel(title="Replacement")
    with monkeypatch.context() as patch:
        patch.setattr(Path, "unlink", refusing_unlink)
        patch.setattr(os, "replace", refusing_replace)
        with pytest.raises(PermissionError, match="the old export page will not go"):
            await TelegramExportBuilder().write_export(tmp_path, replacement, [_msg(3)], fmt="both", page_size=1)

    assert {p.name: p.read_bytes() for p in tmp_path.iterdir()} == previous

    await TelegramExportBuilder().write_export(tmp_path, replacement, [_msg(3)], fmt="both", page_size=1)
    assert {p.name for p in tmp_path.iterdir()} == {RESULT_JSON_NAME, MANIFEST_JSON_NAME, "messages.html"}
    for name in (RESULT_JSON_NAME, MANIFEST_JSON_NAME):
        assert json.loads((tmp_path / name).read_text(encoding="utf-8"))["name"] == "Replacement"
    assert "message 3" in (tmp_path / "messages.html").read_text(encoding="utf-8")


async def test_write_export_a_healthy_replacement_leaves_what_a_first_export_leaves(tmp_path):
    """The control for #2220: nothing refuses, and a one-page export replacing
    a two-page one leaves exactly what the same export into an empty directory
    leaves — the second page gone, no backup, journal or staging behind."""
    await TelegramExportBuilder().write_export(tmp_path, _channel(), [_msg(1), _msg(2)], fmt="both", page_size=1)

    await TelegramExportBuilder().write_export(
        tmp_path, _channel(title="Replacement"), [_msg(3)], fmt="both", page_size=1
    )
    fresh = tmp_path / "fresh"
    await TelegramExportBuilder().write_export(
        fresh, _channel(title="Replacement"), [_msg(3)], fmt="both", page_size=1
    )

    published = {p.name: p.read_bytes() for p in fresh.iterdir()}
    assert set(published) == {RESULT_JSON_NAME, MANIFEST_JSON_NAME, "messages.html"}
    assert {p.name: p.read_bytes() for p in tmp_path.iterdir() if p.is_file()} == published


async def test_write_export_a_rename_that_fails_mid_commit_restores_the_previous_tree(tmp_path, monkeypatch):
    """#2197: whatever makes one rename of the commit fail, every earlier rename
    is undone — the directory holds the previous export byte for byte, with no
    ``.old`` remainders and no staged leftovers."""
    import errno

    await TelegramExportBuilder().write_export(tmp_path, _channel(), [_msg(1), _msg(2)], fmt="both", page_size=1)
    previous = {p.name: p.read_bytes() for p in tmp_path.iterdir()}
    real_replace = os.replace
    landed = {"n": 0}

    def flaky_replace(src, dst):
        target = Path(dst)
        if target.parent == tmp_path and not target.name.endswith(".old"):
            landed["n"] += 1
            if landed["n"] == 2:  # the second file of the set is already in place — then it breaks
                raise OSError(errno.EIO, "rename failed mid-commit")
        return real_replace(src, dst)

    monkeypatch.setattr(os, "replace", flaky_replace)
    with pytest.raises(OSError, match="rename failed mid-commit"):
        await TelegramExportBuilder().write_export(
            tmp_path, _channel(title="Rewritten"), [_msg(1), _msg(2)], fmt="both", page_size=1
        )

    assert {p.name: p.read_bytes() for p in tmp_path.iterdir()} == previous


@pytest.mark.xfail(
    strict=True, raises=AssertionError, reason="#2220: a stale-page unlink fails outside the publication rollback",
)
async def test_failed_stale_page_cleanup_preserves_the_export_until_retry(tmp_path, monkeypatch):
    builder = TelegramExportBuilder()
    await builder.write_export(tmp_path, _channel(), [_msg(1), _msg(2)], fmt="both", page_size=1)
    previous = {path.name: path.read_bytes() for path in tmp_path.iterdir()}
    obsolete = tmp_path / "messages2.html"
    real_unlink = Path.unlink

    def refuse_obsolete_page(path, *args, **kwargs):
        if path == obsolete:
            raise PermissionError("cannot remove the old export page")
        return real_unlink(path, *args, **kwargs)

    replacement = _channel(title="Replacement")
    with monkeypatch.context() as patch:
        patch.setattr(Path, "unlink", refuse_obsolete_page)
        with pytest.raises(PermissionError, match="cannot remove the old export page"):
            await builder.write_export(tmp_path, replacement, [_msg(3)], fmt="both", page_size=1)
    after_failure = {path.name: path.read_bytes() for path in tmp_path.iterdir()}

    await builder.write_export(tmp_path, replacement, [_msg(3)], fmt="both", page_size=1)
    assert {path.name for path in tmp_path.iterdir()} == {RESULT_JSON_NAME, MANIFEST_JSON_NAME, "messages.html"}
    for name in (RESULT_JSON_NAME, MANIFEST_JSON_NAME):
        assert json.loads((tmp_path / name).read_bytes())["name"] == "Replacement"
    assert after_failure == previous


# ── the tree commit: guards and stale cleanup cover media paths too (#2197) ──


def test_publish_tree_refuses_when_a_media_subdir_is_blocked(tmp_path):
    """A file sitting where a media directory must land refuses the whole
    commit before any rename (#2197) — the blocker is left alone."""
    from tg_agent.utils.files import publish_tree

    staging = tmp_path / "staging"
    (staging / "photos").mkdir(parents=True)
    (staging / "photos" / "p.jpg").write_bytes(b"pic")
    (tmp_path / "photos").write_text("not a directory")

    with pytest.raises(OSError, match="not a directory"):
        publish_tree(staging, tmp_path, stale=is_export_file)

    assert (tmp_path / "photos").read_text() == "not a directory"
    assert sorted(p.name for p in tmp_path.iterdir()) == ["photos", "staging"]


@pytest.mark.xfail(
    strict=True, raises=AssertionError, reason="#2216: the publisher follows a media directory link outside the target",
)
def test_publishing_media_preserves_files_outside_the_output_directory(tmp_path):
    from tg_agent.utils.files import publish_tree

    outside = tmp_path / "other-directory"
    target = tmp_path / "export"
    outside.mkdir()
    target.mkdir()
    protected = outside / "picture.jpg"
    protected.write_bytes(b"existing contents")
    (target / "photos").symlink_to(outside, target_is_directory=True)
    staging = target / "staging"
    (staging / "photos").mkdir(parents=True)
    (staging / "photos" / protected.name).write_bytes(b"new export contents")

    with suppress(OSError, ValueError):
        publish_tree(staging, target, stale=is_export_file)

    assert protected.read_bytes() == b"existing contents"


def test_publish_tree_stale_cleanup_ignores_media_names(tmp_path):
    """A media file called result.json must not shield the stale top-level
    result.json of an earlier export from the #2019 cleanup."""
    from tg_agent.utils.files import publish_tree

    (tmp_path / "result.json").write_text("old export")
    staging = tmp_path / "staging"
    (staging / "photos").mkdir(parents=True)
    (staging / "photos" / "result.json").write_bytes(b"a document called so")

    publish_tree(staging, tmp_path, stale=is_export_file)

    assert not (tmp_path / "result.json").exists()  # still cleaned
    assert (tmp_path / "photos" / "result.json").read_bytes() == b"a document called so"


# ── two exports into one directory publish one after the other (#2092) ──────


def _export_as_another_process(
    out: Path, channel: Channel, messages: list[Message], failures: list[BaseException]
) -> None:
    """One export on an event loop of its own, as a second CLI process runs it."""
    try:
        asyncio.run(TelegramExportBuilder().write_export(out, channel, messages, fmt="both", page_size=1))
    except BaseException as exc:  # noqa: BLE001 — re-raised in the test thread
        failures.append(exc)


def test_overlapping_exports_into_one_directory_publish_one_after_the_other(tmp_path, monkeypatch):
    """#2092: the first export is caught between two of its renames and a
    second one runs meanwhile. Unserialised, the directory is left with the
    second export's ``result.json`` and first page and the first export's
    other pages and manifest, both exports reporting success. Every rename of
    one publisher must be done before the other's begin."""
    fcntl = pytest.importorskip("fcntl")
    events: list[tuple[int, str]] = []  # (thread, "lock" or the target name), in call order
    commit_renames: dict[int, int] = {}  # commit-rename count per thread; one publisher commits in one thread
    failures: list[BaseException] = []
    paused, go_on = threading.Event(), threading.Event()
    replace, flock = os.replace, fcntl.flock

    def recording_replace(temporary, target):
        me = threading.get_ident()
        target = Path(target)
        if target.parent != tmp_path:
            return replace(temporary, target)  # a render inside a staging directory, not the commit
        commit_renames[me] = commit_renames.get(me, 0) + 1
        events.append((me, target.name))
        if len(commit_renames) == 1 and commit_renames[me] == 2:
            # The first publisher's second rename — only one thread has committed
            # so far, the second one has not started. The publisher's render and
            # its commit may run in different executor threads, so the publisher
            # is told by "whose commit renames exist at all", not by one pinned
            # ident.
            paused.set()
            assert go_on.wait(10), "the first publisher was never let go on"
        replace(temporary, target)

    def recording_flock(fd, operation):
        events.append((threading.get_ident(), "lock"))
        flock(fd, operation)

    monkeypatch.setattr(os, "replace", recording_replace)
    monkeypatch.setattr(fcntl, "flock", recording_flock)
    publishers = [
        (tmp_path, _channel(title="First"), [_msg(1), _msg(2), _msg(3)]),
        (tmp_path, _channel(channel_id=2, title="Second"), [_msg(1), _msg(2)]),
    ]
    threads = [
        threading.Thread(target=_export_as_another_process, args=(*args, failures), name=name, daemon=True)
        for name, *args in (("first", *publishers[0]), ("second", *publishers[1]))
    ]
    threads[0].start()
    assert paused.wait(10), "the first publisher never reached its renames"
    threads[1].start()
    # The second publisher has its set on disk and reaches the publication: it
    # renames at once, or asks for the lock and waits.
    first_thread = next(iter(commit_renames))  # the thread that committed first is the first publisher
    deadline = time.monotonic() + 10
    while not any(owner != first_thread for owner, _ in events) and time.monotonic() < deadline:
        time.sleep(0.001)
    go_on.set()
    for thread in threads:
        thread.join(10)

    assert failures == [] and not any(thread.is_alive() for thread in threads)
    assert any(owner != first_thread for owner, _ in events), "the second publisher never reached the publication"
    order = ["first" if owner == first_thread else "second" for owner, what in events if what != "lock"]
    # The first set renames straight in (the directory was empty); the second
    # renames aside the four files it replaces and the first export's third
    # page, which it does not carry, before its own four land. None of one
    # publisher's renames interleave with the other's.
    assert order == ["first"] * 5 + ["second"] * 9

    # The tree a reader sees is the second export alone.
    assert sorted(p.name for p in tmp_path.iterdir()) == [
        "export_manifest.json",
        "messages.html",
        "messages2.html",
        "result.json",
    ]
    for name in (RESULT_JSON_NAME, MANIFEST_JSON_NAME):
        assert json.loads((tmp_path / name).read_text(encoding="utf-8"))["name"] == "Second"
    for index in range(2):
        page = (tmp_path / html_page_name(index)).read_text(encoding="utf-8")
        assert "Second" in page and "First" not in page


async def test_a_publisher_that_cannot_get_the_directory_in_time_refuses_and_leaves_it(tmp_path, monkeypatch):
    """#2092: a holder that never lets go — a stopped process, a hung disk — is
    refused by name once the wait is over, not waited on forever."""
    from tg_agent.utils import files

    fcntl = pytest.importorskip("fcntl")
    monkeypatch.setattr(files, "_PUBLISH_WAIT_SEC", 0.1)
    await TelegramExportBuilder().write_export(tmp_path, _channel(), [_msg(1)], fmt="html")
    before = {p.name: p.read_bytes() for p in tmp_path.iterdir()}
    holder = os.open(tmp_path, os.O_RDONLY)
    try:
        fcntl.flock(holder, fcntl.LOCK_EX)
        with pytest.raises(
            OSError,
            match=rf"^another export is still writing into {re.escape(str(tmp_path))}; gave up after 0\.1 s$",
        ):
            await TelegramExportBuilder().write_export(
                tmp_path, _channel(title="Second"), [_msg(2)], fmt="both"
            )
    finally:
        os.close(holder)

    assert {p.name: p.read_bytes() for p in tmp_path.iterdir()} == before  # the tree, and no temporary file

    # The refusal cost the directory nothing: the next export goes through.
    await TelegramExportBuilder().write_export(tmp_path, _channel(title="Third"), [_msg(3)], fmt="both")
    assert json.loads((tmp_path / RESULT_JSON_NAME).read_text(encoding="utf-8"))["name"] == "Third"


def test_one_file_is_published_without_the_directory_lock(tmp_path, monkeypatch):
    """A single rename is atomic by itself: ``export json --output`` and an
    export-history checkpoint never open or wait for their directory, and one
    file over an existing one is exactly one rename into place — no aside
    window in which the path is missing (#2073, review on #2206)."""
    from tg_agent.utils import files

    def refuse(_directory):
        raise AssertionError("one file must not take the directory lock")

    monkeypatch.setattr(files, "_one_publisher", refuse, raising=False)
    renames: list[Path] = []
    real_replace = os.replace

    def counting_replace(src, dst):
        renames.append(Path(dst))
        return real_replace(src, dst)

    monkeypatch.setattr(os, "replace", counting_replace)
    assert replace_files(tmp_path, [("data.json", "{}")]) == ["data.json"]
    assert (tmp_path / "data.json").read_text(encoding="utf-8") == "{}"
    assert [p.name for p in renames] == ["data.json"]
    renames.clear()
    assert replace_files(tmp_path, [("data.json", "[]")]) == ["data.json"]  # over itself too
    assert (tmp_path / "data.json").read_text(encoding="utf-8") == "[]"
    assert [p.name for p in renames] == ["data.json"]  # still exactly one rename


# ── a publisher killed between its renames is finished by the next one (#2212) ──

_REPO_ROOT = Path(__file__).resolve().parents[1]
_PHOTO = "photos/new.jpg"

# One export — a page, JSON, a manifest and a photo — run by a process of its
# own, over a staging directory the test made (as the worker's is the media
# download's). Once ``stop_after`` of its files are in place under their own
# names the process kills itself where it stands: no ``finally``, nothing put
# back — a worker that dies mid-commit. A file the commit of a killed run left
# in its staging and the next one moves in counts the same way.
_EXPORT_IN_ANOTHER_PROCESS = """
import asyncio, os, signal, sys
from datetime import datetime, timezone
from pathlib import Path
from tg_agent.models import Channel, Message
from tg_agent.services.telegram_export_builder import MediaArtifact, TelegramExportBuilder

out, staging, stop_after, title = Path(sys.argv[1]), Path(sys.argv[2]), int(sys.argv[3]), sys.argv[4]
date = datetime(2026, 6, 12, 15, 4, 5, tzinfo=timezone.utc)
channel = Channel(channel_id=100, title=title, username="testchan", channel_type="channel")
message = Message(channel_id=100, message_id=1, date=date, text="message 1")
replace, landed = os.replace, 0


def stop_after_a_landing(source, target):
    global landed
    replace(source, target)
    target = Path(target)
    if not target.is_relative_to(out) or target.name.endswith(".old"):
        return
    staged = target.relative_to(out).parts[0].startswith(".export-staging-")  # a page rendered into a staging directory
    if not staged:
        landed += 1
        if landed == stop_after:
            os.kill(os.getpid(), signal.SIGKILL)


os.replace = stop_after_a_landing
asyncio.run(TelegramExportBuilder().write_export(
    out, channel, [message], fmt="both", staging=staging,
    media_resolver=lambda message: MediaArtifact(kind="photo", rel_path="photos/new.jpg"),
))
"""


def _staged(out: Path, name: str, files: dict[str, bytes]) -> Path:
    """A staging directory of *out* holding *files*, as the worker's media download leaves one."""
    staging = out / f".export-staging-{name}"
    for rel, content in files.items():
        (staging / rel).parent.mkdir(parents=True, exist_ok=True)
        (staging / rel).write_bytes(content)
    return staging


def _export_with_a_photo(out: Path, title: str) -> None:
    """One export of a page, JSON, a manifest and one photo, published from start to end."""
    staging = _staged(out, title, {_PHOTO: f"{title} photo".encode()})
    asyncio.run(
        TelegramExportBuilder().write_export(
            out,
            _channel(title=title),
            [_msg(1)],
            fmt="both",
            media_resolver=lambda message: MediaArtifact(kind="photo", rel_path=_PHOTO),
            staging=staging,
        )
    )


def _published(out: Path) -> dict[str, bytes]:
    """The files of the export, backups and journals included; a killed run's staging directory is not the export."""
    return {
        path.relative_to(out).as_posix(): path.read_bytes()
        for path in out.rglob("*")
        if path.is_file() and not path.relative_to(out).parts[0].startswith(".export-staging-")
    }


def _export_in_another_process(out: Path, name: str, *, stop_after: int) -> subprocess.CompletedProcess[str]:
    """Run the export above on a staging of its own; ``stop_after=0`` lets it finish.

    The process gets this checkout's code and nothing of this machine's but
    what the interpreter needs: no credential, no data directory of a daemon.
    """
    pytest.importorskip("fcntl")  # SIGKILL and the directory lock are POSIX's
    staging = _staged(out, name, {_PHOTO: b"Replacement photo"})
    return subprocess.run(
        [sys.executable, "-c", _EXPORT_IN_ANOTHER_PROCESS, str(out), str(staging), str(stop_after), "Replacement"],
        cwd=_REPO_ROOT,
        env={
            **{key: os.environ[key] for key in ("PATH", "HOME", "TMPDIR") if key in os.environ},
            "PYTHONPATH": os.pathsep.join((str(_REPO_ROOT), str(_REPO_ROOT / "packages/tg_shared/src"))),
            "PYTHONDONTWRITEBYTECODE": "1",
            "TG_AGENT_DATA_DIR": str(out.parent / "the-other-process-data"),
            "TG_AGENT_SECRET_STORE": "off",
        },
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )


@pytest.mark.mutmut_skip
def test_an_export_killed_while_it_commits_is_finished_by_the_next_export(tmp_path):
    """#2212: a process publishing a replacement dies after its first file is
    in place. The new manifest stands alone — the page, JSON and media are
    gone from their names, and the previous export is under backup names only.
    The next export into the directory finishes that set first, so what is
    left is one whole export and none of the backups — also when that recovery
    is killed after its own first file and a third export runs."""
    pytest.importorskip("fcntl")
    out = tmp_path / "out"
    _export_with_a_photo(out, "Old")
    old = _published(out)
    _export_with_a_photo(tmp_path / "expected", "Replacement")
    expected = _published(tmp_path / "expected")

    def exported() -> dict[str, bytes | None]:
        """The replacement's files under their names — ``None`` where one is missing."""
        return {name: (out / name).read_bytes() if (out / name).is_file() else None for name in expected}

    killed = _export_in_another_process(out, "killed", stop_after=1)
    assert killed.returncode == -signal.SIGKILL, killed.stderr
    nothing = dict.fromkeys(expected)
    # Where the stop caught the commit: the new manifest is in, the page, JSON and media are not.
    assert exported() == nothing | {MANIFEST_JSON_NAME: expected[MANIFEST_JSON_NAME]}
    assert old[RESULT_JSON_NAME] in {path.read_bytes() for path in out.rglob("*.old")}

    # The next export finishes that set — and is killed after the first file it moved in.
    killed_again = _export_in_another_process(out, "killed-again", stop_after=1)
    assert killed_again.returncode == -signal.SIGKILL, killed_again.stderr
    assert exported() == nothing | {
        MANIFEST_JSON_NAME: expected[MANIFEST_JSON_NAME],
        "messages.html": expected["messages.html"],
    }

    # The third runs to its end: one whole export, no backup, no journal, nothing of the killed runs.
    finished = _export_in_another_process(out, "finished", stop_after=0)
    assert finished.returncode == 0, finished.stderr
    assert _published(out) == expected


@pytest.mark.mutmut_skip
def test_an_uninterrupted_replacement_publishes_the_whole_export(tmp_path):
    """The control: the same export by the same other process, never stopped.
    One whole export replaces the previous one, and nothing of either run stays behind."""
    pytest.importorskip("fcntl")
    out = tmp_path / "out"
    _export_with_a_photo(out, "Old")
    _export_with_a_photo(tmp_path / "expected", "Replacement")

    finished = _export_in_another_process(out, "once", stop_after=0)

    assert finished.returncode == 0, finished.stderr
    assert _published(out) == _published(tmp_path / "expected")


class _Died(BaseException):
    """A publisher's process dying between two steps of its commit: nothing above it runs, nothing is put back."""


# What the dead publisher was moving in: a page, JSON, a manifest and a photo
# over an export of the first three — the photo needs a directory of its own.
_OLD = {MANIFEST_JSON_NAME: "old manifest", "messages.html": "old page", RESULT_JSON_NAME: "old json"}
_REPLACEMENT = {
    MANIFEST_JSON_NAME: b"new manifest",
    "messages.html": b"new page",
    _PHOTO: b"new photo",
    RESULT_JSON_NAME: b"new json",
}


def _commit_interrupted(out: Path, dies_after: str = "landing") -> Path:
    """Leave in *out* what a publisher holds that died right after the first
    step of its commit's it ever made — ``backup``: an old file moved aside,
    ``landing``: a file of its own in place, ``cleanup``: a backup removed —
    or right after the first backup it put back (``rollback``: a rename of
    its set failed before). Its set is ``_REPLACEMENT`` over ``_OLD``; the
    staging directory is returned."""
    replace_files(out, list(_OLD.items()))
    staging = _staged(out, "killed", _REPLACEMENT)
    real_replace, real_unlink = os.replace, Path.unlink

    def dying_replace(source, target):
        if dies_after == "rollback" and Path(target) == out / RESULT_JSON_NAME:
            raise OSError("a rename of the set failed")  # its last file cannot land
        real_replace(source, target)
        source, target = Path(source), Path(target)
        first_backup = dies_after == "backup" and target.name.endswith(".old")
        first_landing = dies_after == "landing" and target == out / MANIFEST_JSON_NAME
        first_put_back = dies_after == "rollback" and source.name.endswith(".old")
        if first_backup or first_landing or first_put_back:
            raise _Died

    def dying_unlink(self, *args, **kwargs):
        real_unlink(self, *args, **kwargs)
        if dies_after == "cleanup" and self.name.endswith(".old"):
            raise _Died

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(os, "replace", dying_replace)
        patch.setattr(Path, "unlink", dying_unlink)
        with pytest.raises(_Died):
            publish_tree(staging, out, stale=is_export_file)
    return staging


def _in_place(out: Path) -> list[str]:
    """The names under which the replacement's own files stand."""
    return [
        name
        for name, content in _REPLACEMENT.items()
        if (out / name).is_file() and (out / name).read_bytes() == content
    ]


def _old_back(out: Path) -> list[str]:
    """The names of the previous export that stand under their own names again."""
    return [
        name for name, text in _OLD.items() if (out / name).is_file() and (out / name).read_bytes() == text.encode()
    ]


@pytest.mark.parametrize(
    ("dies_after", "in_place"),
    [("backup", []), ("landing", [MANIFEST_JSON_NAME]), ("cleanup", list(_REPLACEMENT))],
    ids=["backup", "landing", "cleanup"],
)
def test_the_next_publisher_into_the_directory_finishes_the_set_a_dead_one_left(tmp_path, dies_after, in_place):
    """#2212 at the commit itself, seen on its own: the next publisher into
    the directory writes two names of its own, so what became of the
    interrupted set is not covered by it. Whatever step the dead publisher
    stopped at, its set is in whole — the photo in a directory that did not
    exist — the backups of the export it replaced are gone, the journal with
    them, and nothing is left in the staging directory."""
    staging = _commit_interrupted(tmp_path, dies_after)
    assert _in_place(tmp_path) == in_place  # where the death caught the commit

    assert replace_files(tmp_path, [("notes.txt", "a"), ("more.txt", "b")]) == ["notes.txt", "more.txt"]

    assert _published(tmp_path) == {**_REPLACEMENT, "notes.txt": b"a", "more.txt": b"b"}
    assert not any(path.is_file() for path in staging.rglob("*"))


@pytest.mark.parametrize("dies_after", ["journal", "aside"])
def test_a_dead_publisher_that_was_removing_a_stale_page_is_finished_with_its_set(tmp_path, dies_after):
    """#2212 for a page of the earlier set, which the journal names without a
    source. The publisher died between its journal and its first rename, or
    right after setting that page aside — the next one into the directory,
    which has no stale rule of its own, removes the page with the set's
    backups, and nothing of it stays behind."""
    replace_files(tmp_path, [*_OLD.items(), ("messages2.html", "old second page")])
    staging = _staged(tmp_path, "killed", _REPLACEMENT)
    real_replace = os.replace

    def dying_replace(source, target):
        if dies_after == "journal":  # the journal is on disk, nothing has moved
            raise _Died
        real_replace(source, target)
        if Path(source) == tmp_path / "messages2.html":  # the page is aside — and no more runs
            raise _Died

    with pytest.MonkeyPatch.context() as patch, pytest.raises(_Died):
        patch.setattr(os, "replace", dying_replace)
        publish_tree(staging, tmp_path, stale=is_export_file)

    assert replace_files(tmp_path, [("notes.txt", "a"), ("more.txt", "b")]) == ["notes.txt", "more.txt"]

    assert _published(tmp_path) == {**_REPLACEMENT, "notes.txt": b"a", "more.txt": b"b"}
    assert not any(path.is_file() for path in staging.rglob("*"))


def test_a_one_file_set_that_takes_a_stale_file_out_is_journaled_like_any_set(tmp_path):
    """A single file has nothing to put back by itself (#2073); with a file of
    an earlier set going out with it, it has — so it is set aside and
    journaled like a set. The publisher died right after setting that file
    aside: the next one into the directory lands the file and removes the
    stale one, and nothing of either publisher stays behind."""
    (tmp_path / RESULT_JSON_NAME).write_text("old export")
    (tmp_path / "data.json").write_text("old data")
    staging = _staged(tmp_path, "killed", {"data.json": b"new data"})
    real_replace = os.replace

    def dying_replace(source, target):
        real_replace(source, target)
        if Path(source) == tmp_path / RESULT_JSON_NAME:
            raise _Died

    with pytest.MonkeyPatch.context() as patch, pytest.raises(_Died):
        patch.setattr(os, "replace", dying_replace)
        publish_tree(staging, tmp_path, stale=is_export_file)

    assert replace_files(tmp_path, [("notes.txt", "a")]) == ["notes.txt"]

    assert _published(tmp_path) == {"data.json": b"new data", "notes.txt": b"a"}
    assert not any(path.is_file() for path in staging.rglob("*"))


def test_a_commit_the_guard_refuses_still_finishes_what_a_dead_one_left(tmp_path):
    """The next publisher into the directory is refused — a directory sits
    where one of its files must land (#2197). The interrupted set is finished
    before that guard, so what the refusal leaves behind is one whole set."""
    _commit_interrupted(tmp_path)
    (tmp_path / "messages2.html").mkdir()

    with pytest.raises(OSError, match="messages2.html"):
        replace_files(tmp_path, [("messages2.html", "a page"), ("notes.txt", "a")])

    assert _published(tmp_path) == _REPLACEMENT
    assert (tmp_path / "messages2.html").is_dir()


def test_a_publisher_that_dies_putting_the_old_files_back_is_put_back_by_the_next_one(tmp_path):
    """A rename of the set fails, and the publisher — putting the old files
    back (#2197) — dies after the first one (#2212). The next publisher into
    the directory must not finish the set over what is old again: it puts the
    rest back, and the directory holds the previous export whole — no backup,
    no journal."""
    _commit_interrupted(tmp_path, "rollback")
    # Where the death caught the rollback: the manifest is the old one again, the page and the photo are still new.
    assert _old_back(tmp_path) == [MANIFEST_JSON_NAME]
    assert _in_place(tmp_path) == ["messages.html", _PHOTO]

    assert replace_files(tmp_path, [("notes.txt", "a"), ("more.txt", "b")]) == ["notes.txt", "more.txt"]

    assert _published(tmp_path) == {
        MANIFEST_JSON_NAME: b"old manifest",
        "messages.html": b"old page",
        RESULT_JSON_NAME: b"old json",
        "notes.txt": b"a",
        "more.txt": b"b",
    }


def test_a_put_back_that_is_killed_itself_is_repeated_by_the_next_one(tmp_path):
    """The publisher that puts the dead set back is killed after its first
    backup: the one after it puts the rest back. Each step is one rename."""
    _commit_interrupted(tmp_path, "rollback")
    real_replace = os.replace

    def dying_replace(source, target):
        real_replace(source, target)
        if Path(source).name.endswith(".old"):  # a backup is back — and no more runs
            raise _Died

    with pytest.MonkeyPatch.context() as patch, pytest.raises(_Died):
        patch.setattr(os, "replace", dying_replace)
        replace_files(tmp_path, [("notes.txt", "a"), ("more.txt", "b")])
    assert _old_back(tmp_path) == [MANIFEST_JSON_NAME, "messages.html"]

    assert replace_files(tmp_path, [("notes.txt", "a"), ("more.txt", "b")]) == ["notes.txt", "more.txt"]

    assert _published(tmp_path) == {
        MANIFEST_JSON_NAME: b"old manifest",
        "messages.html": b"old page",
        RESULT_JSON_NAME: b"old json",
        "notes.txt": b"a",
        "more.txt": b"b",
    }


def test_a_set_whose_staged_copy_is_gone_is_refused_and_the_backups_stay(tmp_path):
    """A staged file removed by hand before the next publisher came: the set
    can be finished no more, and its backups are the previous export's last
    copies. The commit is refused naming the file and nothing moves."""
    staging = _commit_interrupted(tmp_path)
    (staging / RESULT_JSON_NAME).unlink()
    before = _published(tmp_path)

    with pytest.raises(FileNotFoundError, match=RESULT_JSON_NAME):
        replace_files(tmp_path, [("notes.txt", "a"), ("more.txt", "b")])

    assert _published(tmp_path) == before


def test_a_set_interrupted_under_relative_names_is_finished_from_another_directory(tmp_path, monkeypatch):
    """The journal holds absolute names: the dead publisher named its
    directory relative to where it ran, and the next one runs from elsewhere."""
    work, elsewhere = tmp_path / "work", tmp_path / "elsewhere"
    work.mkdir()
    elsewhere.mkdir()
    monkeypatch.chdir(work)
    _commit_interrupted(Path("."))
    monkeypatch.chdir(elsewhere)

    replace_files(work, [("notes.txt", "a"), ("more.txt", "b")])

    assert _published(work) == {**_REPLACEMENT, "notes.txt": b"a", "more.txt": b"b"}


def test_a_journal_the_disk_refuses_leaves_the_directory_as_it_was(tmp_path):
    """The journal is the commit's first write: refused, the commit has not
    begun — no file of the set, no temporary, no half journal."""
    with disk_full(tmp_path, ".publish-*"), pytest.raises(OSError, match="File too large"):
        replace_files(tmp_path, [("notes.txt", "a"), ("more.txt", "b")])

    assert list(tmp_path.iterdir()) == []


def test_a_journal_its_publisher_never_wrote_whole_is_removed(tmp_path):
    """The window between creating the journal and writing it: an empty file
    stays, and no rename ever followed it — it goes, and the commit runs."""
    from tg_agent.utils import files

    old = {MANIFEST_JSON_NAME: "old manifest", RESULT_JSON_NAME: "old json"}
    replace_files(tmp_path, list(old.items()))
    (tmp_path / f"{files._JOURNAL_PREFIX}abandoned{files._JOURNAL_SUFFIX}").write_bytes(b"")

    replace_files(tmp_path, [("notes.txt", "a"), ("more.txt", "b")])

    published = {name: text.encode() for name, text in old.items()}
    assert _published(tmp_path) == published | {"notes.txt": b"a", "more.txt": b"b"}


def test_another_hidden_file_that_begins_like_a_journal_is_left_alone(tmp_path):
    """A journal is one by its whole name. Another hidden file of the
    directory that begins the same way is not read as one — neither removed
    as a journal never written whole, nor allowed to fail every later commit."""
    foreign = {".publish-notes": b"no final newline", ".publish-list.txt": b"a final newline\n"}
    for name, content in foreign.items():
        (tmp_path / name).write_bytes(content)

    assert replace_files(tmp_path, [("notes.txt", "a"), ("more.txt", "b")]) == ["notes.txt", "more.txt"]

    assert {name: (tmp_path / name).read_bytes() for name in foreign} == foreign
