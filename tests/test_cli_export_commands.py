"""Tests for src/cli/commands/export.py — CLI export subcommands."""
from __future__ import annotations

import json
import os
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
import typer

from tests.helpers import cli_ns, fake_asyncio_run, make_cli_db
from tg_agent.cli.commands.export import _export_csv, _export_json, _export_rss, _rfc822, run
from tg_agent.database.repositories.messages import MessageSearchPage


def _args(**overrides):
    defaults = {"config": "config.yaml", "export_action": "json", "limit": 100,
                "output": None, "channel_id": None}
    defaults.update(overrides)
    return cli_ns(**defaults)


def _page(messages):
    return MessageSearchPage(messages=messages, total=len(messages), has_more=False)


def _make_msg(**overrides):
    msg = MagicMock()
    msg.id = 1
    msg.channel_id = 100
    msg.message_id = 42
    msg.date = datetime(2024, 1, 1, 12, 0, 0, tzinfo=timezone.utc)
    msg.text = "Hello world"
    msg.views = 100
    msg.forwards = 5
    msg.media_type = None  # a text post; the exporter reads the stored class (#2361)
    for k, v in overrides.items():
        setattr(msg, k, v)
    return msg


# ---------------------------------------------------------------------------
# _rfc822
# ---------------------------------------------------------------------------


def test_rfc822_none():
    result = _rfc822(None)
    assert str(datetime.now(timezone.utc).year) in result


def test_rfc822_with_datetime():
    dt = datetime(2024, 1, 15, 12, 0, 0, tzinfo=timezone.utc)
    result = _rfc822(dt)
    assert "Jan" in result or "2024" in result


def test_rfc822_naive_datetime():
    dt = datetime(2024, 6, 1, 0, 0, 0, tzinfo=timezone.utc).replace(tzinfo=None)
    result = _rfc822(dt)
    assert "2024" in result


# ---------------------------------------------------------------------------
# _export_json
# ---------------------------------------------------------------------------


def test_export_json():
    msgs = [_make_msg()]
    result = _export_json(msgs)
    data = json.loads(result)
    assert len(data) == 1
    assert data[0]["text"] == "Hello world"
    assert data[0]["channel_id"] == 100


# ---------------------------------------------------------------------------
# _export_csv
# ---------------------------------------------------------------------------


def test_export_csv():
    msgs = [_make_msg()]
    result = _export_csv(msgs)
    assert "Hello world" in result
    assert "channel_id" in result


# ---------------------------------------------------------------------------
# _export_rss
# ---------------------------------------------------------------------------


def test_export_rss():
    msgs = [_make_msg()]
    result = _export_rss(msgs)
    assert "<?xml" in result
    assert "<title>" in result
    assert "Hello world" in result


def test_export_rss_skips_empty_text():
    msgs = [_make_msg(text="")]
    result = _export_rss(msgs)
    assert "<item>" not in result


# ---------------------------------------------------------------------------
# run() integration
# ---------------------------------------------------------------------------


def test_run_json_no_messages(capsys):
    db = make_cli_db()
    db.search_messages = AsyncMock(return_value=_page([]))
    with patch("tg_agent.cli.commands.export.runtime.init_db", AsyncMock(return_value=(MagicMock(), db))), \
         patch("asyncio.run", fake_asyncio_run):
        run(_args(export_action="json"))
    assert "No messages" in capsys.readouterr().err


def test_run_json_with_messages(capsys):
    db = make_cli_db()
    msgs = [_make_msg()]
    db.search_messages = AsyncMock(return_value=_page(msgs))
    with patch("tg_agent.cli.commands.export.runtime.init_db", AsyncMock(return_value=(MagicMock(), db))), \
         patch("asyncio.run", fake_asyncio_run):
        run(_args(export_action="json"))
    out = capsys.readouterr().out
    data = json.loads(out)
    assert len(data) == 1


def test_run_csv_with_messages(capsys):
    db = make_cli_db()
    msgs = [_make_msg()]
    db.search_messages = AsyncMock(return_value=_page(msgs))
    with patch("tg_agent.cli.commands.export.runtime.init_db", AsyncMock(return_value=(MagicMock(), db))), \
         patch("asyncio.run", fake_asyncio_run):
        run(_args(export_action="csv"))
    out = capsys.readouterr().out
    assert "Hello world" in out


def test_run_rss_with_messages(capsys):
    db = make_cli_db()
    msgs = [_make_msg()]
    db.search_messages = AsyncMock(return_value=_page(msgs))
    with patch("tg_agent.cli.commands.export.runtime.init_db", AsyncMock(return_value=(MagicMock(), db))), \
         patch("asyncio.run", fake_asyncio_run):
        run(_args(export_action="rss"))
    assert "<?xml" in capsys.readouterr().out


def test_run_to_file(capsys, tmp_path):
    db = make_cli_db()
    msgs = [_make_msg()]
    db.search_messages = AsyncMock(return_value=_page(msgs))
    outfile = str(tmp_path / "out.json")
    with patch("tg_agent.cli.commands.export.runtime.init_db", AsyncMock(return_value=(MagicMock(), db))), \
         patch("asyncio.run", fake_asyncio_run):
        run(_args(export_action="json", output=outfile))
    with open(outfile) as f:
        data = json.load(f)
    assert len(data) == 1


def test_run_to_a_file_in_a_missing_directory_is_refused(capsys, tmp_path):
    """#2351: ``-o`` under a directory that does not exist ended in a
    FileNotFoundError naming the temporary file. It is a refusal naming the
    output and the directory, exit 1, and nothing is written."""
    db = make_cli_db()
    db.search_messages = AsyncMock(return_value=_page([_make_msg()]))
    output = tmp_path / "no-such-dir" / "out.json"
    with patch("tg_agent.cli.commands.export.runtime.init_db", AsyncMock(return_value=(MagicMock(), db))), \
         patch("asyncio.run", fake_asyncio_run), \
         pytest.raises(typer.Exit) as excinfo:
        run(_args(export_action="json", output=str(output)))
    captured = capsys.readouterr()
    assert excinfo.value.exit_code == 1
    assert captured.out == ""
    assert captured.err == (
        f"Error: cannot write {output}: directory {output.parent} does not exist.\n"
    )
    assert not output.parent.exists()


def test_run_to_an_unwritable_file_is_refused(capsys, tmp_path):
    """A directory the process cannot write into: the same refusal, with the
    system's reason instead of a PermissionError traceback."""
    directory = tmp_path / "locked"
    directory.mkdir()
    directory.chmod(0o555)
    if os.access(directory, os.W_OK):
        directory.chmod(0o755)
        pytest.skip("this user writes into a read-only directory (root)")
    output = directory / "out.json"
    db = make_cli_db()
    db.search_messages = AsyncMock(return_value=_page([_make_msg()]))
    try:
        with patch("tg_agent.cli.commands.export.runtime.init_db", AsyncMock(return_value=(MagicMock(), db))), \
             patch("asyncio.run", fake_asyncio_run), \
             pytest.raises(typer.Exit) as excinfo:
            run(_args(export_action="json", output=str(output)))
    finally:
        directory.chmod(0o755)
    captured = capsys.readouterr()
    assert excinfo.value.exit_code == 1
    assert captured.out == ""
    assert captured.err == f"Error: cannot write {output}: Permission denied\n"
    assert not output.exists()


def test_run_unknown_format(capsys):
    db = make_cli_db()
    msgs = [_make_msg()]
    db.search_messages = AsyncMock(return_value=_page(msgs))
    with patch("tg_agent.cli.commands.export.runtime.init_db", AsyncMock(return_value=(MagicMock(), db))), \
         patch("asyncio.run", fake_asyncio_run), \
         pytest.raises(typer.Exit):
        run(_args(export_action="xml"))
    assert "Unknown" in capsys.readouterr().err


def test_run_with_channel_filter(capsys):
    db = make_cli_db()
    msgs = [_make_msg()]
    db.search_messages = AsyncMock(return_value=_page(msgs))
    db.get_channel_by_channel_id = AsyncMock(return_value=MagicMock())
    with patch("tg_agent.cli.commands.export.runtime.init_db", AsyncMock(return_value=(MagicMock(), db))), \
         patch("asyncio.run", fake_asyncio_run):
        run(_args(export_action="json", channel_id=100))
    db.search_messages.assert_called_once_with(channel_id=100, limit=100, include_filtered=True)


def test_run_with_an_unknown_channel_refuses_before_reading(capsys, tmp_path):
    """#2375: an id that names no stored channel is refused before anything is read or written."""
    db = make_cli_db()
    db.search_messages = AsyncMock(return_value=_page([_make_msg()]))
    outfile = str(tmp_path / "out.json")
    with patch("tg_agent.cli.commands.export.runtime.init_db", AsyncMock(return_value=(MagicMock(), db))), \
         patch("asyncio.run", fake_asyncio_run), \
         pytest.raises(typer.Exit) as excinfo:
        run(_args(export_action="json", channel_id=999, output=outfile))
    assert excinfo.value.exit_code == 1
    assert "channel 999 not found" in capsys.readouterr().err
    db.search_messages.assert_not_called()
    assert not Path(outfile).exists()


# ---------------------------------------------------------------------------
# #2345 — a --limit above the maximum is clamped, and says so
# ---------------------------------------------------------------------------


def _run_with_page(limit: int, page: MessageSearchPage):
    db = make_cli_db()
    db.search_messages = AsyncMock(return_value=page)
    with patch("tg_agent.cli.commands.export.runtime.init_db", AsyncMock(return_value=(MagicMock(), db))), \
         patch("asyncio.run", fake_asyncio_run):
        run(_args(limit=limit))
    return db


def test_run_limit_above_the_maximum_is_clamped_to_10000_and_said(capsys):
    """The page is still asked for with the clamped limit; the clamp is no longer silent."""
    db = _run_with_page(50000, _page([_make_msg()]))

    db.search_messages.assert_called_once_with(channel_id=None, limit=10000, include_filtered=False)
    assert capsys.readouterr().err.splitlines() == [
        "Warning: --limit 50000 is above the export maximum; 10000 was used."
    ]


def test_run_a_cut_at_the_maximum_has_no_limit_left_to_raise(capsys):
    """Both lines at once, and the second one does not send the operator to raise --limit."""
    _run_with_page(
        50000, MessageSearchPage(messages=[_make_msg()], total=10000, has_more=True)
    )

    assert capsys.readouterr().err.splitlines() == [
        "Warning: --limit 50000 is above the export maximum; 10000 was used.",
        "Warning: truncated at --limit 10000: 1 of 10000+ messages included "
        "(10000 is the most one export carries).",
    ]


def test_run_limit_at_or_below_the_maximum_is_not_announced(capsys):
    _run_with_page(10000, _page([_make_msg()]))

    assert capsys.readouterr().err == ""
