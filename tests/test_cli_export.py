"""Tests for CLI export commands."""
from __future__ import annotations

import asyncio
import csv
import io
import json
import os
import xml.etree.ElementTree as ET
from datetime import timedelta
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock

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


def _add_message(db, channel_id=100, message_id=1, text="hello", media_type=None):
    __import__("asyncio").run(
        db.insert_message(
            Message(
                channel_id=channel_id, message_id=message_id, text=text, date=NOW, media_type=media_type
            )
        )
    )


def _add_channel(db, channel_id=100, title="TestCh"):
    from tg_agent.models import Channel

    return __import__("asyncio").run(
        db.add_channel(Channel(channel_id=channel_id, title=title))
    )


def _export(action="json", channel_id=None, output=None, limit=10):
    from tg_agent.cli.commands.export import run

    run(_ns(export_action=action, limit=limit, channel_id=channel_id, output=output))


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


@pytest.mark.parametrize("action", ["json", "csv", "rss"])
def test_export_channel_id_accepts_the_marked_form(cli_env, capsys, action):
    """#2358: ``--channel-id -100<bare>`` exports the channel stored under the bare
    id; it used to answer "channel -100… not found." with exit 1."""
    _add_channel(cli_env, channel_id=1001900187, title="MarkedExport")
    _add_channel(cli_env, channel_id=2000000001, title="OtherCh")
    _add_message(cli_env, channel_id=1001900187, message_id=1, text="from marked")
    _add_message(cli_env, channel_id=2000000001, message_id=2, text="from other")

    from tg_agent.cli.commands.export import run

    run(_ns(export_action=action, limit=10, channel_id=-1001001900187, output=None))

    captured = capsys.readouterr()
    assert "from marked" in captured.out
    assert "from other" not in captured.out
    assert "not found" not in captured.err


def test_export_channel_id_finds_a_row_kept_under_its_own_negative_id(cli_env, capsys):
    """#2358: a row an older import stored under a small negative id is still exported
    by that spelling — both sides of the lookup go through ``bare_channel_id``."""
    _add_channel(cli_env, channel_id=-100600, title="LegacyNeg")
    _add_message(cli_env, channel_id=-100600, message_id=1, text="legacy row")

    from tg_agent.cli.commands.export import run

    run(_ns(export_action="json", limit=10, channel_id=-100600, output=None))

    captured = capsys.readouterr()
    assert [m["text"] for m in json.loads(captured.out)] == ["legacy row"]
    assert captured.err == ""


# ── the output mirrors the run that reported success (#2018) ───────────────


def _is_empty_export(action: str, text: str) -> bool:
    if action == "json":
        return json.loads(text) == []
    if action == "csv":
        return list(csv.reader(io.StringIO(text))) == [
            ["id", "channel_id", "message_id", "date", "text", "views", "forwards", "row_id", "media_type"]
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


def test_telegram_export_channel_id_accepts_the_marked_form(export_db, tmp_path):
    """#2358: ``export telegram --channel-id -100<bare>`` exports the channel stored
    under the bare id instead of refusing it as unknown."""
    _add_channel(export_db, channel_id=1001900188, title="MarkedTree")
    _add_message(export_db, channel_id=1001900188, message_id=1, text="from marked")
    out_dir = tmp_path / "out"

    _export_telegram(-1001001900188, str(out_dir), fmt="json")

    result = json.loads((out_dir / "result.json").read_text(encoding="utf-8"))
    assert [m["text"] for m in result["messages"]] == ["from marked"]


def test_telegram_export_with_media_unknown_channel_exits_1_without_task(export_db, capsys):
    """An unknown channel is refused before a task is queued; `--wait` is not needed for exit 1."""
    with pytest.raises(typer.Exit) as excinfo:
        asyncio.run(telegram_impl("config.yaml", channel_id=999, with_media=True))

    assert excinfo.value.exit_code == 1
    assert "channel 999 not found" in capsys.readouterr().err
    assert asyncio.run(export_db.repos.tasks.get_collection_tasks()) == []


@pytest.mark.parametrize(
    "ignored",
    [
        pytest.param({"wait": True}, id="wait"),
        pytest.param({"max_file_size": 1}, id="max-file-size"),
        pytest.param({"wait": True, "max_file_size": 1}, id="both"),
    ],
)
def test_telegram_export_refuses_media_options_without_with_media(
    export_db, tmp_path, capsys, ignored
):
    """#2348: `--wait` / `--max-file-size` are read by a `--with-media` export alone.
    Without it the command is refused by name — nothing is exported, nothing queued —
    instead of an offline export that silently drops both."""
    _add_channel(export_db, channel_id=100)
    _add_message(export_db, channel_id=100, message_id=1, text="from 100")
    out_dir = tmp_path / "out"

    with pytest.raises(typer.Exit) as excinfo:
        asyncio.run(
            telegram_impl("config.yaml", channel_id=100, output=str(out_dir), **ignored)
        )

    assert excinfo.value.exit_code == 1
    captured = capsys.readouterr()
    assert captured.out == ""
    named = [
        flag
        for flag, key in (("--wait", "wait"), ("--max-file-size", "max_file_size"))
        if key in ignored
    ]
    for flag in named:
        assert flag in captured.err
    assert "--with-media" in captured.err
    assert not out_dir.exists()
    assert asyncio.run(export_db.repos.tasks.get_collection_tasks()) == []


def test_telegram_export_with_media_takes_the_media_options(export_db, capsys, monkeypatch):
    """#2348 review: the guard is for the export without `--with-media`. A valid
    `--with-media --wait --max-file-size` export passes it: the task is queued
    with both options in the payload, and the command waits for the worker."""
    from tg_agent.cli.commands import export as export_module

    _add_channel(export_db, channel_id=100)
    _add_message(export_db, channel_id=100, message_id=1, text="from 100")
    polled = AsyncMock()
    monkeypatch.setattr(export_module, "_poll_export_task", polled)

    asyncio.run(
        telegram_impl(
            "config.yaml", channel_id=100, with_media=True, wait=True, max_file_size=1
        )
    )

    captured = capsys.readouterr()
    assert "Enqueued media export task #" in captured.err
    tasks = asyncio.run(export_db.repos.tasks.get_collection_tasks())
    assert len(tasks) == 1
    assert tasks[0].payload.max_file_size_mb == 1
    assert tasks[0].payload.with_media is True
    assert polled.await_count == 1  # --wait is honoured: the command waited for the task


def test_telegram_export_media_options_reach_the_worker(export_db, tmp_path, capsys, monkeypatch):
    """#2348 review: a queued export is read by the worker as the CLI wrote it.
    The task `--with-media --wait --max-file-size 1` queues is processed by the
    export handler (a stand-in account downloads the photo) before the waiting
    command looks again: the limit reaches the download as bytes, the small file
    lands in the published tree and `--wait` reports the terminal result."""
    from tests.test_export_task_handler import _context
    from tg_agent.cli.commands import export as export_module
    from tg_agent.models import CollectionTaskStatus
    from tg_agent.services.task_handlers.export import ExportTaskHandler
    from tg_agent.services.telegram_actions import MediaDownloadOutcome

    limits = []

    class FakeActionService:
        def __init__(self, pool):
            pass

        async def download_media_sized(self, *, phone, chat_id, message_id, output_dir, max_size_bytes):
            limits.append(max_size_bytes)
            photo = Path(output_dir) / "photos" / f"{message_id}.jpg"
            photo.parent.mkdir(parents=True, exist_ok=True)
            photo.write_bytes(b"small picture")
            return MediaDownloadOutcome(
                phone=phone, kind="photo", subdir="photos",
                rel_path=f"photos/{message_id}.jpg", size_bytes=14,
            )

    monkeypatch.setattr("tg_agent.services.telegram_actions.TelegramActionService", FakeActionService)
    poll = export_module._poll_export_task

    async def worker_then_poll(db, task_id, **kwargs):
        """The worker's turn: the queued export is processed before the CLI polls."""
        pool = MagicMock()
        pool.clients = {"+79000000001": object()}
        task = await db.repos.tasks.get_collection_task(task_id)
        await ExportTaskHandler(_context(db, client_pool=pool)).handle(task)
        return await poll(db, task_id, **kwargs)

    monkeypatch.setattr(export_module, "_poll_export_task", worker_then_poll)
    _add_channel(export_db, channel_id=100)
    asyncio.run(
        export_db.insert_message(
            Message(channel_id=100, message_id=1, text="pic", media_type="photo", date=NOW)
        )
    )
    out_dir = tmp_path / "out"

    asyncio.run(
        telegram_impl(
            "config.yaml",
            channel_id=100,
            with_media=True,
            wait=True,
            max_file_size=1,
            output=str(out_dir),
        )
    )

    captured = capsys.readouterr()
    assert "Export task #1 completed" in captured.err
    assert "media: 1 ok / 0 skipped" in captured.err
    assert limits == [1024 * 1024]  # --max-file-size 1, as the worker hands it to the download
    assert (out_dir / "photos" / "1.jpg").read_bytes() == b"small picture"
    tasks = asyncio.run(export_db.repos.tasks.get_collection_tasks())
    assert [(t.status, t.payload.max_file_size_mb) for t in tasks] == [(CollectionTaskStatus.COMPLETED, 1)]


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


# ── a cut export says so (#2345) ───────────────────────────────────────────

#: A channel of the rule's id shape (#1453).
CUT_CHANNEL = 1900000107

#: The one stderr line of a page that `--limit` cut.
CUT_LINE = "Warning: truncated at --limit 1: 1 of 1+ messages included (raise --limit for the rest)."


def _post(db, message_id: int, text: str, minutes: int) -> None:
    """One stored post of CUT_CHANNEL, ``minutes`` after NOW (a page lists the newest first)."""
    asyncio.run(
        db.insert_message(
            Message(
                channel_id=CUT_CHANNEL,
                message_id=message_id,
                text=text,
                date=NOW + timedelta(minutes=minutes),
            )
        )
    )


def _seed_three_posts(db, *, textless: int = 0) -> None:
    """Three posts, the newest ``textless`` of them without a text."""
    _add_channel(db, channel_id=CUT_CHANNEL)
    for n in (1, 2, 3):
        _post(db, n, "" if n > 3 - textless else f"post {n}", minutes=n)


@pytest.mark.parametrize("action", ["json", "csv", "rss"])
@pytest.mark.parametrize("channel_id", [CUT_CHANNEL, None], ids=["named-channel", "every-channel"])
def test_export_cut_by_limit_says_so_on_stderr(export_db, capsys, action, channel_id):
    """#2345: a page that `--limit` cut is one stderr line; stdout stays the bare format."""
    _seed_three_posts(export_db)

    _export(action, channel_id=channel_id, limit=1)

    captured = capsys.readouterr()
    assert "post" in captured.out
    assert captured.err.splitlines() == [CUT_LINE]


@pytest.mark.parametrize("action", ["json", "csv", "rss"])
def test_export_within_the_limit_says_nothing(export_db, capsys, action):
    """A page that holds the whole selection is not announced as a cut."""
    _seed_three_posts(export_db)

    _export(action, channel_id=CUT_CHANNEL, limit=3)

    captured = capsys.readouterr()
    assert all(f"post {n}" in captured.out for n in (1, 2, 3))
    assert captured.err == ""


def test_export_cut_to_a_file_says_so_after_its_summary(export_db, tmp_path, capsys):
    """With --output the line follows the summary; the file is the cut page as before."""
    _seed_three_posts(export_db)
    output_path = str(tmp_path / "export.json")

    _export("json", channel_id=CUT_CHANNEL, limit=1, output=output_path)

    assert len(json.loads(Path(output_path).read_text(encoding="utf-8"))) == 1
    assert capsys.readouterr().err.splitlines() == [
        f"Exported 1 messages to {output_path}",
        CUT_LINE,
    ]


def test_export_rss_summary_counts_the_items_it_wrote(export_db, tmp_path, capsys):
    """#2345: the summary named the page length while records without text never reach the feed."""
    _seed_three_posts(export_db, textless=1)
    output_path = str(tmp_path / "feed.xml")

    _export("rss", channel_id=CUT_CHANNEL, limit=3, output=output_path)

    assert Path(output_path).read_text(encoding="utf-8").count("<item>") == 2
    assert capsys.readouterr().err.splitlines() == [
        f"Exported 2 messages to {output_path}",
        "Warning: 1 of 3 messages without text were left out of the feed.",
    ]


def test_export_limit_above_the_maximum_announces_the_clamp(export_db, capsys):
    """#2345: `--limit` above the export maximum was clamped to 10000 silently."""
    _seed_three_posts(export_db)

    _export("json", channel_id=CUT_CHANNEL, limit=50000)

    captured = capsys.readouterr()
    assert len(json.loads(captured.out)) == 3  # the whole channel: not a cut
    assert captured.err.splitlines() == [
        "Warning: --limit 50000 is above the export maximum; 10000 was used."
    ]


def test_export_limit_at_the_maximum_is_not_announced(export_db, capsys):
    """The clamp is announced when a larger --limit was asked, not at the maximum itself."""
    _seed_three_posts(export_db)

    _export("json", channel_id=CUT_CHANNEL, limit=10000)

    captured = capsys.readouterr()
    assert len(json.loads(captured.out)) == 3
    assert captured.err == ""


def test_export_json_through_the_typer_command_says_so_on_stderr(export_db):
    """The issue's own step on the production Typer command: the line reaches the operator."""
    from typer.testing import CliRunner

    from tg_agent.cli.typer_app import app

    _seed_three_posts(export_db)

    result = CliRunner().invoke(
        app, ["export", "json", "--channel-id", str(CUT_CHANNEL), "--limit", "1"]
    )

    assert result.exit_code == 0, result.output
    assert len(json.loads(result.stdout)) == 1
    assert result.stderr.splitlines() == [CUT_LINE]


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


# ── `id` is the Telegram message id in the flat exports too (#2320) ─────────


IDS_POST_ID = 5001


def _store_key(db, message_id: int) -> int:
    """The primary key of the row ``message_id`` is stored under."""
    rows = asyncio.run(db.repos.messages.get_messages_by_channel_message_ids([(100, message_id)]))
    assert len(rows) == 1
    return rows[0].id


def test_export_json_id_is_the_telegram_message_id(cli_env, capsys):
    """#2320: `export json` writes the Telegram message id in `id` — the value
    `export telegram` and `messages read` carry — with `message_id` beside it
    and the store key in `row_id`; it used to be the row primary key."""
    _add_channel(cli_env, channel_id=100)
    _add_message(cli_env, channel_id=100, message_id=IDS_POST_ID, text="exported post")
    key = _store_key(cli_env, IDS_POST_ID)
    assert key != IDS_POST_ID  # the fixture keeps the two id spaces apart

    _export("json")

    record = json.loads(capsys.readouterr().out)[0]
    assert record["id"] == IDS_POST_ID
    assert record["message_id"] == IDS_POST_ID
    assert record["row_id"] == key


def test_export_csv_id_is_the_telegram_message_id(cli_env, capsys):
    """#2320: `export csv` writes the Telegram message id in its `id` column; the
    store key has a `row_id` column of its own."""
    _add_channel(cli_env, channel_id=100)
    _add_message(cli_env, channel_id=100, message_id=IDS_POST_ID, text="exported post")
    key = _store_key(cli_env, IDS_POST_ID)

    _export("csv")

    row = next(csv.DictReader(io.StringIO(capsys.readouterr().out)))
    assert row["id"] == str(IDS_POST_ID)
    assert row["message_id"] == str(IDS_POST_ID)
    assert row["row_id"] == str(key)


# ---------------------------------------------------------------------------
# issue #2361: the stored media_type reaches the export — a photo post and a
# text post no longer render alike.
# ---------------------------------------------------------------------------

MEDIA_POST_ID = 5002


def _seed_photo_and_text_post(db) -> None:
    """A photo post without a caption beside a text post."""
    _add_message(db, channel_id=100, message_id=MEDIA_POST_ID, text="", media_type="photo")
    _add_message(db, channel_id=100, message_id=2, text="text post")


def test_export_json_record_carries_the_stored_media_type(cli_env, capsys):
    """#2361: a record's `media_type` is the stored value — `photo` for a photo
    post, `null` for a text post — appended after the existing fields."""
    _add_channel(cli_env, channel_id=100)
    _seed_photo_and_text_post(cli_env)

    _export("json")

    records = {r["message_id"]: r for r in json.loads(capsys.readouterr().out)}
    assert records[MEDIA_POST_ID]["media_type"] == "photo"
    assert records[2]["media_type"] is None
    assert list(records[MEDIA_POST_ID])[-1] == "media_type"  # additive: last key


def test_export_csv_has_a_media_type_column(cli_env, capsys):
    """#2361: the CSV header carries `media_type`, appended last; a photo post's
    cell is `photo`, a text post's is empty."""
    _add_channel(cli_env, channel_id=100)
    _seed_photo_and_text_post(cli_env)

    _export("csv")

    out = capsys.readouterr().out
    assert out.splitlines()[0].split(",")[-1] == "media_type"
    rows = {r["message_id"]: r for r in csv.DictReader(io.StringIO(out))}
    assert rows[str(MEDIA_POST_ID)]["media_type"] == "photo"
    assert rows["2"]["media_type"] == ""
