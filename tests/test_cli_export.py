"""Tests for CLI export commands."""
from __future__ import annotations

import asyncio
import csv
import io
import json
import os
import xml.etree.ElementTree as ET
from pathlib import Path

import pytest
import typer

from tests.export_helpers import disk_full
from tests.helpers import cli_ns as _ns
from tg_agent.cli.commands.export import telegram_impl
from tg_agent.database import Database
from tg_agent.models import Message
from tg_agent.parsers import marked_channel_id

NOW = __import__("datetime").datetime(
    2025, 1, 1, 12, 0, 0, tzinfo=__import__("datetime").timezone.utc
)
pytestmark = pytest.mark.aiosqlite_serial


def _add_message(db, channel_id=100, message_id=1, text="hello"):
    __import__("asyncio").run(
        db.insert_message(
            Message(channel_id=channel_id, message_id=message_id, text=text, date=NOW)
        )
    )


def _add_channel(db, channel_id=100, title="TestCh"):
    from tg_agent.models import Channel

    return __import__("asyncio").run(
        db.add_channel(Channel(channel_id=channel_id, title=title))
    )


def _export(action="json", channel_id=None, output=None):
    from tg_agent.cli.commands.export import run

    run(_ns(export_action=action, limit=10, channel_id=channel_id, output=output))


def _export_telegram(channel_id, output, fmt="html"):
    asyncio.run(
        telegram_impl("config.yaml", channel_id=channel_id, export_format=fmt, output=output)
    )


@pytest.fixture
def export_db(tmp_path, cli_init_patch):
    """A seeded store whose file survives several commands in one test.

    An export closes the database it was given, so every command here opens its
    own connection to the same file (``fresh_database=True``).
    """
    seed = Database(str(tmp_path / "export.db"), session_encryption_secret="test-session-encryption-key")
    asyncio.run(seed.initialize())
    try:
        with cli_init_patch(seed, "tg_agent.cli.runtime.init_db", fresh_database=True):
            yield seed
    finally:
        asyncio.run(seed.close())


def test_export_json(cli_env, capsys):
    _add_channel(cli_env, channel_id=100)
    _add_message(cli_env, channel_id=100, message_id=1, text="test message")

    from tg_agent.cli.commands.export import run

    run(_ns(export_action="json", limit=10, channel_id=None, output=None))
    out = capsys.readouterr().out
    data = json.loads(out)
    assert isinstance(data, list)
    assert len(data) >= 1
    assert data[0]["text"] == "test message"


def test_export_csv(cli_env, capsys):
    _add_channel(cli_env, channel_id=100)
    _add_message(cli_env, channel_id=100, message_id=1, text="csv test")

    from tg_agent.cli.commands.export import run

    run(_ns(export_action="csv", limit=10, channel_id=None, output=None))
    out = capsys.readouterr().out
    assert "channel_id" in out
    assert "csv test" in out


def test_export_rss(cli_env, capsys):
    _add_channel(cli_env, channel_id=100)
    _add_message(cli_env, channel_id=100, message_id=1, text="rss test content")

    from tg_agent.cli.commands.export import run

    run(_ns(export_action="rss", limit=10, channel_id=None, output=None))
    out = capsys.readouterr().out
    assert "<rss" in out
    assert "rss test content" in out


def test_export_csv_neutralizes_formula_injection(cli_env, capsys):
    import csv as _csv
    import io as _io

    _add_channel(cli_env, channel_id=100)
    _add_message(cli_env, channel_id=100, message_id=1, text='=HYPERLINK("http://evil","x")')

    from tg_agent.cli.commands.export import run

    run(_ns(export_action="csv", limit=10, channel_id=None, output=None))
    out = capsys.readouterr().out

    rows = list(_csv.reader(_io.StringIO(out)))
    text_cell = rows[1][4]  # id, channel_id, message_id, date, text, ...
    assert not text_cell.startswith("=")
    assert text_cell.startswith("'=")


def test_export_rss_strips_xml_illegal_chars(cli_env, capsys):
    import xml.etree.ElementTree as ET

    _add_channel(cli_env, channel_id=100)
    _add_message(cli_env, channel_id=100, message_id=1, text="bad\x01char in feed")

    from tg_agent.cli.commands.export import run

    run(_ns(export_action="rss", limit=10, channel_id=None, output=None))
    out = capsys.readouterr().out

    ET.fromstring(out)  # must parse — an unstripped \x01 makes it not well-formed


def test_export_empty(cli_env, capsys):
    from tg_agent.cli.commands.export import run

    run(_ns(export_action="json", limit=10, channel_id=None, output=None))
    err = capsys.readouterr().err
    assert "No messages found" in err


def test_export_to_file(cli_env, tmp_path, capsys):
    _add_channel(cli_env, channel_id=100)
    _add_message(cli_env, channel_id=100, message_id=1, text="file test")

    output_path = str(tmp_path / "export.json")
    from tg_agent.cli.commands.export import run

    run(_ns(export_action="json", limit=10, channel_id=None, output=output_path))
    err = capsys.readouterr().err
    assert "Exported" in err

    with open(output_path) as f:
        data = json.load(f)
    assert len(data) >= 1


def test_export_with_channel_filter(cli_env, capsys):
    _add_channel(cli_env, channel_id=100)
    _add_channel(cli_env, channel_id=200)
    _add_message(cli_env, channel_id=100, message_id=1, text="from 100")
    _add_message(cli_env, channel_id=200, message_id=2, text="from 200")

    from tg_agent.cli.commands.export import run

    run(_ns(export_action="json", limit=10, channel_id=100, output=None))
    out = capsys.readouterr().out
    data = json.loads(out)
    assert all(m["channel_id"] == 100 for m in data)
    assert any(m["text"] == "from 100" for m in data)


# ── the output mirrors the run that reported success (#2018) ───────────────


def _is_empty_export(action: str, text: str) -> bool:
    if action == "json":
        return json.loads(text) == []
    if action == "csv":
        return list(csv.reader(io.StringIO(text))) == [
            ["id", "channel_id", "message_id", "date", "text", "views", "forwards"]
        ]
    return "<item>" not in text and ET.fromstring(text).tag == "rss"


@pytest.mark.parametrize("action", ["json", "csv", "rss"])
def test_export_empty_channel_replaces_previous_file(export_db, tmp_path, action):
    """A known channel without messages writes its empty export over the previous one."""
    _add_channel(export_db, channel_id=100)
    _add_message(export_db, channel_id=100, message_id=1, text="from 100")
    _add_channel(export_db, channel_id=200, title="Empty")
    output_path = str(tmp_path / "export.out")

    _export(action, channel_id=100, output=output_path)
    _export(action, channel_id=200, output=output_path)

    assert _is_empty_export(action, Path(output_path).read_text(encoding="utf-8"))


def test_export_unknown_channel_exits_1_and_keeps_previous_file(export_db, tmp_path, capsys):
    """An unknown channel is an error, not an empty export left to the previous file."""
    _add_channel(export_db, channel_id=100)
    _add_message(export_db, channel_id=100, message_id=1, text="from 100")
    output_path = str(tmp_path / "export.json")
    _export("json", channel_id=100, output=output_path)
    previous = Path(output_path).read_bytes()

    with pytest.raises(typer.Exit) as excinfo:
        _export("json", channel_id=999, output=output_path)

    assert excinfo.value.exit_code == 1
    assert "channel 999 not found" in capsys.readouterr().err
    assert Path(output_path).read_bytes() == previous


def test_telegram_export_empty_channel_replaces_previous_tree(export_db, tmp_path):
    """`export telegram` of a known empty channel writes its empty tree over the previous one."""
    _add_channel(export_db, channel_id=100)
    _add_message(export_db, channel_id=100, message_id=1, text="from 100")
    _add_channel(export_db, channel_id=200, title="Empty")
    out_dir = tmp_path / "out"

    _export_telegram(100, str(out_dir), fmt="both")
    _export_telegram(200, str(out_dir), fmt="both")

    result = json.loads((out_dir / "result.json").read_text(encoding="utf-8"))
    assert (result["id"], result["messages"]) == (200, [])
    manifest = json.loads((out_dir / "export_manifest.json").read_text(encoding="utf-8"))
    assert manifest["message_count"] == 0
    assert "from 100" not in (out_dir / "messages.html").read_text(encoding="utf-8")


def test_telegram_export_unknown_channel_exits_1_and_keeps_previous_tree(export_db, tmp_path, capsys):
    _add_channel(export_db, channel_id=100)
    _add_message(export_db, channel_id=100, message_id=1, text="from 100")
    out_dir = tmp_path / "out"
    _export_telegram(100, str(out_dir))
    previous = {p.name: p.read_bytes() for p in out_dir.iterdir()}

    with pytest.raises(typer.Exit) as excinfo:
        _export_telegram(999, str(out_dir))

    assert excinfo.value.exit_code == 1
    assert "channel 999 not found" in capsys.readouterr().err
    assert {p.name: p.read_bytes() for p in out_dir.iterdir()} == previous


def test_telegram_export_with_media_unknown_channel_exits_1_without_task(export_db, capsys):
    """An unknown channel is refused before a task is queued; `--wait` is not needed for exit 1."""
    with pytest.raises(typer.Exit) as excinfo:
        asyncio.run(telegram_impl("config.yaml", channel_id=999, with_media=True))

    assert excinfo.value.exit_code == 1
    assert "channel 999 not found" in capsys.readouterr().err
    assert asyncio.run(export_db.repos.tasks.get_collection_tasks()) == []


# ── an export that names a channel reads that channel (#2375) ──────────────


def _filter_channel(db, pk):
    """Mark a stored channel filtered, as ``filter toggle <pk>`` does."""
    asyncio.run(db.repos.channels.set_channel_filtered(pk, True, origin="auto"))


@pytest.mark.parametrize("action", ["json", "csv", "rss"])
def test_export_of_a_filtered_channel_reads_its_stored_posts(export_db, capsys, action):
    """#2375: the filter flag hides a channel from the cross-channel export, not from its own."""
    pk = _add_channel(export_db, channel_id=1900000107)
    _add_message(export_db, channel_id=1900000107, message_id=1, text="still stored")
    _filter_channel(export_db, pk)

    _export(action, channel_id=1900000107)

    assert "still stored" in capsys.readouterr().out


@pytest.mark.parametrize("action", ["json", "csv", "rss"])
def test_export_of_a_filtered_channel_to_file_carries_its_posts(export_db, tmp_path, action):
    """With --output a filtered channel's export is its posts, not an empty file over the previous one."""
    pk = _add_channel(export_db, channel_id=1900000107)
    _add_message(export_db, channel_id=1900000107, message_id=1, text="still stored")
    _filter_channel(export_db, pk)
    output_path = str(tmp_path / "export.out")

    _export(action, channel_id=1900000107, output=output_path)

    assert "still stored" in Path(output_path).read_text(encoding="utf-8")


def test_export_with_the_marked_channel_id_reads_the_channel(export_db, capsys):
    """The marked `-100<bare>` id names the same stored channel as the bare one."""
    _add_channel(export_db, channel_id=1900000107)
    _add_message(export_db, channel_id=1900000107, message_id=1, text="named channel")
    _add_channel(export_db, channel_id=2000000001)
    _add_message(export_db, channel_id=2000000001, message_id=2, text="other channel")

    _export("json", channel_id=marked_channel_id(1900000107))

    data = json.loads(capsys.readouterr().out)
    assert [m["text"] for m in data] == ["named channel"]


@pytest.mark.parametrize("action", ["json", "csv", "rss"])
def test_export_without_a_channel_leaves_a_filtered_channel_out(export_db, capsys, action):
    """Only an export that names the channel reads it: the cross-channel one still skips it."""
    pk = _add_channel(export_db, channel_id=1900000107)
    _add_message(export_db, channel_id=1900000107, message_id=1, text="filtered channel")
    _add_channel(export_db, channel_id=2000000001)
    _add_message(export_db, channel_id=2000000001, message_id=2, text="kept channel")
    _filter_channel(export_db, pk)

    _export(action)

    out = capsys.readouterr().out
    assert "kept channel" in out
    assert "filtered channel" not in out


# ── a failed write keeps the previous export (#2026) ───────────────────────


def test_export_write_failure_keeps_previous_file(export_db, tmp_path, capsys):
    """A write that fails part-way leaves the previous export untouched, with no
    temp left — and is a refusal naming the output and the system's reason
    (exit 1), not an OSError traceback (#2351)."""
    _add_channel(export_db, channel_id=100)
    _add_message(export_db, channel_id=100, message_id=1, text="previous export")
    out_dir = tmp_path / "out"
    out_dir.mkdir()
    output_path = str(out_dir / "export.json")
    _export("json", channel_id=100, output=output_path)
    previous = Path(output_path).read_bytes()
    capsys.readouterr()
    _add_channel(export_db, channel_id=200)
    _add_message(export_db, channel_id=200, message_id=2, text="x" * 5000)

    with disk_full(out_dir), pytest.raises(typer.Exit) as excinfo:
        _export("json", channel_id=200, output=output_path)

    captured = capsys.readouterr()
    assert excinfo.value.exit_code == 1
    assert captured.out == ""
    assert captured.err == f"Error: cannot write {output_path}: File too large\n"
    assert Path(output_path).read_bytes() == previous
    assert [p.name for p in out_dir.iterdir()] == ["export.json"]


# ── a second export waits for the directory, then refuses (#2092) ───────────


def test_telegram_export_into_a_held_directory_exits_1_and_keeps_previous_tree(
    export_db, tmp_path, capsys, monkeypatch
):
    """Another export holds the directory past the wait: the reason on stderr
    and exit 1 — not a traceback — and the tree is as it was."""
    from tg_agent.utils import files

    fcntl = pytest.importorskip("fcntl")
    monkeypatch.setattr(files, "_PUBLISH_WAIT_SEC", 0.1, raising=False)
    _add_channel(export_db, channel_id=100)
    _add_message(export_db, channel_id=100, message_id=1, text="from 100")
    out_dir = tmp_path / "out"
    _export_telegram(100, str(out_dir))
    previous = {p.name: p.read_bytes() for p in out_dir.iterdir()}
    _add_channel(export_db, channel_id=200)

    holder = os.open(out_dir, os.O_RDONLY)
    try:
        fcntl.flock(holder, fcntl.LOCK_EX)
        with pytest.raises(typer.Exit) as excinfo:
            _export_telegram(200, str(out_dir))
    finally:
        os.close(holder)

    assert excinfo.value.exit_code == 1
    assert f"Error: another export is still writing into {out_dir}; gave up after 0.1 s" in capsys.readouterr().err
    assert {p.name: p.read_bytes() for p in out_dir.iterdir()} == previous
