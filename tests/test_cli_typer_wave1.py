"""CliRunner tests for the Wave-1 Typer commands (epic #959 — issue #1121).

Wave 1 migrates the super-simple commands off the argparse dispatcher onto the
Typer ``app``: serve · worker · stop · restart · collect
(+ ``collect sample``) · search · messages read.

These tests drive the production ``app`` through ``typer.testing.CliRunner`` and
assert each command:

* exposes the *same* flags / arguments the legacy parser did (identical names,
  defaults, behaviour — the hard invariant of the migration), and
* delegates to the shared command body (``serve_web`` / ``*_impl``) with the
  flags mapped to exactly the right keyword arguments.

The shared bodies are stubbed (and ``run_async`` is patched to capture rather
than execute the coroutine) so no real DB / Telegram / uvicorn work happens —
the wiring from CLI tokens to the body is what is under test.
"""

from __future__ import annotations

import os
import re
from unittest.mock import MagicMock, patch

import pytest
from typer.testing import CliRunner

from tests.helpers import plain_terminal_text
from tg_agent.cli.typer_app import app

runner = CliRunner()


# --------------------------------------------------------------------------- #
# serve / worker (synchronous bodies — no async-bridge)
# --------------------------------------------------------------------------- #


def test_serve_delegates_with_defaults():
    # _load_web_surface is mocked too: the runner may lack tg-webui, and serve
    # refuses before dispatch in that case (core-wheel smoke contract).
    with (
        patch("tg_agent.cli.typer_commands.serve_cmd.serve_web") as mock_serve,
        patch("tg_agent.cli.typer_commands.serve_cmd._load_web_surface"),
    ):
        result = runner.invoke(app, ["serve"])
    assert result.exit_code == 0
    mock_serve.assert_called_once_with("config.yaml", web_pass=None, no_worker=False)


def test_serve_threads_web_pass_and_no_worker():
    with (
        patch("tg_agent.cli.typer_commands.serve_cmd.serve_web") as mock_serve,
        patch("tg_agent.cli.typer_commands.serve_cmd._load_web_surface"),
    ):
        result = runner.invoke(app, ["serve", "--web-pass", "s3cret", "--no-worker"])
    assert result.exit_code == 0
    mock_serve.assert_called_once_with("config.yaml", web_pass="s3cret", no_worker=True)


def test_serve_honours_global_config_option(tmp_path, monkeypatch):
    # A deliberate relative --config threads its resolved absolute form (#1959):
    # startup chdirs to the project root, so the raw value would re-resolve there.
    # The named file must exist (#2316).
    monkeypatch.chdir(tmp_path)
    (tmp_path / "prod.yaml").write_text("{}\n", encoding="utf-8")  # a valid document (#2420)
    with (
        patch("tg_agent.cli.typer_commands.serve_cmd.serve_web") as mock_serve,
        patch("tg_agent.cli.typer_commands.serve_cmd._load_web_surface"),
    ):
        result = runner.invoke(app, ["--config", "prod.yaml", "serve"])
    assert result.exit_code == 0
    mock_serve.assert_called_once_with(os.path.abspath("prod.yaml"), web_pass=None, no_worker=False)


def test_worker_delegates():
    with patch("tg_agent.cli.typer_commands.worker_cmd.serve_worker") as mock_worker:
        result = runner.invoke(app, ["worker"])
    assert result.exit_code == 0
    mock_worker.assert_called_once_with("config.yaml")


# --------------------------------------------------------------------------- #
# stop / restart
# --------------------------------------------------------------------------- #


def test_stop_delegates():
    with patch("tg_agent.cli.typer_commands.server_control_cmd.stop_web") as mock_stop:
        result = runner.invoke(app, ["stop"])
    assert result.exit_code == 0
    mock_stop.assert_called_once_with("config.yaml", force=False)


def test_restart_starts_worker_daemon_without_web_pass():
    """The managed daemon takes no web-pass: the worker has no web panel."""
    with patch("tg_agent.cli.typer_commands.server_control_cmd.restart_web") as mock_restart:
        result = runner.invoke(app, ["restart"])
    assert result.exit_code == 0
    mock_restart.assert_called_once_with("config.yaml")


def test_restart_rejects_removed_web_pass_flag():
    """--web-pass was removed from restart (serve-only option) — Typer exits 2."""
    result = runner.invoke(app, ["restart", "--web-pass", "pw"])
    assert result.exit_code != 0


# --------------------------------------------------------------------------- #
# collect (+ collect sample) — async bodies via run_async
# --------------------------------------------------------------------------- #


def test_collect_all_channels_defaults():
    mock_impl = MagicMock()
    with (
        patch("tg_agent.cli.typer_commands.collect_cmd.collect_impl", mock_impl),
        patch("tg_agent.cli.typer_commands.run_async") as mock_run_async,
    ):
        result = runner.invoke(app, ["collect"])
    assert result.exit_code == 0
    mock_impl.assert_called_once_with("config.yaml", channel_id=None, full=False)
    mock_run_async.assert_called_once()


def test_collect_single_channel_full():
    mock_impl = MagicMock()
    with (
        patch("tg_agent.cli.typer_commands.collect_cmd.collect_impl", mock_impl),
        patch("tg_agent.cli.typer_commands.run_async"),
    ):
        result = runner.invoke(app, ["collect", "--channel-id", "12345", "--full"])
    assert result.exit_code == 0
    mock_impl.assert_called_once_with("config.yaml", channel_id=12345, full=True)


def test_collect_sample_positional_and_limit():
    mock_impl = MagicMock()
    with (
        patch("tg_agent.cli.typer_commands.collect_cmd.collect_sample_impl", mock_impl),
        patch("tg_agent.cli.typer_commands.run_async"),
    ):
        # Negative channel ids must be passed after ``--`` (Click, unlike
        # argparse, treats a leading ``-`` as an option). The argparse→Typer
        # delegation emits exactly this form; see test_collect_sample_negative_id.
        result = runner.invoke(app, ["collect", "sample", "--limit", "5", "--", "-100123"])
    assert result.exit_code == 0
    mock_impl.assert_called_once_with("config.yaml", channel_id=-100123, limit=5)


def test_collect_sample_defaults_limit_to_ten():
    mock_impl = MagicMock()
    with (
        patch("tg_agent.cli.typer_commands.collect_cmd.collect_sample_impl", mock_impl),
        patch("tg_agent.cli.typer_commands.run_async"),
    ):
        result = runner.invoke(app, ["collect", "sample", "777"])
    assert result.exit_code == 0
    mock_impl.assert_called_once_with("config.yaml", channel_id=777, limit=10)


# --------------------------------------------------------------------------- #
# search
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize("bad_date", ["yesterday", "2026-13-45", "2026-10-5X"])
def test_search_rejects_non_canonical_dates(bad_date):
    """--date-from/--date-to validate before any DB work (#1593): garbage used
    to reach SQL as a raw string and silently mis-window the query."""
    mock_impl = MagicMock()
    with (
        patch("tg_agent.cli.typer_commands.search_cmd.search_impl", mock_impl),
        patch("tg_agent.cli.typer_commands.run_async") as mock_run_async,
    ):
        result = runner.invoke(app, ["search", "LLM", "--date-from", bad_date])
        assert result.exit_code == 2, f"--date-from {bad_date}: {result.exit_code}"
        mock_run_async.assert_not_called()
        mock_impl.assert_not_called()

    mock_impl = MagicMock()
    with (
        patch("tg_agent.cli.typer_commands.search_cmd.search_impl", mock_impl),
        patch("tg_agent.cli.typer_commands.run_async") as mock_run_async,
    ):
        result = runner.invoke(app, ["search", "LLM", "--date-to", bad_date])
        assert result.exit_code == 2, f"--date-to {bad_date}: {result.exit_code}"
        mock_run_async.assert_not_called()


def test_search_accepts_relaxed_date_and_normalizes():
    """2026-10-5 is equivalent to 2026-10-05 (#1593) — the body normalizes it
    before delegating, so search_impl receives the canonical form."""
    mock_impl = MagicMock()
    with (
        patch("tg_agent.cli.typer_commands.search_cmd.search_impl", mock_impl),
        patch("tg_agent.cli.typer_commands.run_async"),
    ):
        result = runner.invoke(
            app, ["search", "LLM", "--date-from", "2026-10-5", "--date-to", "2026-10-9"]
        )
    assert result.exit_code == 0
    assert mock_impl.call_args.kwargs["date_from"] == "2026-10-05"
    assert mock_impl.call_args.kwargs["date_to"] == "2026-10-09"


def test_search_defaults():
    mock_impl = MagicMock()
    with (
        patch("tg_agent.cli.typer_commands.search_cmd.search_impl", mock_impl),
        patch("tg_agent.cli.typer_commands.run_async"),
    ):
        result = runner.invoke(app, ["search", "hello world"])
    assert result.exit_code == 0
    mock_impl.assert_called_once_with(
        "config.yaml",
        query="hello world",
        limit=20,
        mode="local",
        channel_id=None,
        min_length=None,
        max_length=None,
        fts=False,
        include_filtered=False,
        date_from=None,
        date_to=None,
        output_format="text",
        index_now=False,
        reset_index=False,
        purge_cache=False,
    )


def test_search_limit_and_mode():
    mock_impl = MagicMock()
    with (
        patch("tg_agent.cli.typer_commands.search_cmd.search_impl", mock_impl),
        patch("tg_agent.cli.typer_commands.run_async"),
    ):
        result = runner.invoke(app, ["search", "q", "--limit", "5", "--mode", "semantic"])
    assert result.exit_code == 0
    kwargs = mock_impl.call_args.kwargs
    assert kwargs["query"] == "q"
    assert kwargs["limit"] == 5
    assert kwargs["mode"] == "semantic"


def test_search_mode_tg_alias_accepted():
    """`--mode tg` must parse as an alias of telegram (#1753) — previously a
    Click choice error (exit 2) before any dispatch."""
    mock_impl = MagicMock()
    with (
        patch("tg_agent.cli.typer_commands.search_cmd.search_impl", mock_impl),
        patch("tg_agent.cli.typer_commands.run_async"),
    ):
        result = runner.invoke(app, ["search", "q", "--mode", "tg"])
    assert result.exit_code == 0
    assert mock_impl.call_args.kwargs["mode"] == "tg"


def test_search_all_maps_to_include_filtered():
    mock_impl = MagicMock()
    with (
        patch("tg_agent.cli.typer_commands.search_cmd.search_impl", mock_impl),
        patch("tg_agent.cli.typer_commands.run_async"),
    ):
        result = runner.invoke(app, ["search", "q", "--all", "--fts"])
    assert result.exit_code == 0
    kwargs = mock_impl.call_args.kwargs
    assert kwargs["include_filtered"] is True
    assert kwargs["fts"] is True


def test_search_date_and_format_thread_to_impl():
    """New digest flags reach search_impl, including the OutputFormat → str conversion."""
    mock_impl = MagicMock()
    with (
        patch("tg_agent.cli.typer_commands.search_cmd.search_impl", mock_impl),
        patch("tg_agent.cli.typer_commands.run_async"),
    ):
        result = runner.invoke(
            app,
            ["search", "q", "--date-from", "2025-01-01", "--date-to", "2025-01-02", "--format", "json"],
        )
    assert result.exit_code == 0
    kwargs = mock_impl.call_args.kwargs
    assert kwargs["date_from"] == "2025-01-01"
    assert kwargs["date_to"] == "2025-01-02"
    assert kwargs["output_format"] == "json"


def test_search_channel_mode_threads_channel_id():
    mock_impl = MagicMock()
    with (
        patch("tg_agent.cli.typer_commands.search_cmd.search_impl", mock_impl),
        patch("tg_agent.cli.typer_commands.run_async"),
    ):
        result = runner.invoke(app, ["search", "q", "--mode", "channel", "--channel-id", "42"])
    assert result.exit_code == 0
    kwargs = mock_impl.call_args.kwargs
    assert kwargs["mode"] == "channel"
    assert kwargs["channel_id"] == 42


def test_search_rejects_unknown_mode():
    """--mode keeps argparse's closed choice set: an unknown value is rejected.

    The Typer signature uses a str-Enum mirroring argparse ``choices``, so a bad
    mode errors (exit 2) before the body runs — it is not silently treated as
    ``local``.
    """
    mock_impl = MagicMock()
    with (
        patch("tg_agent.cli.typer_commands.search_cmd.search_impl", mock_impl),
        patch("tg_agent.cli.typer_commands.run_async"),
    ):
        result = runner.invoke(app, ["search", "q", "--mode", "bogus"])
    assert result.exit_code == 2
    mock_impl.assert_not_called()


def test_search_mode_value_is_plain_str():
    """The Enum subclasses ``str`` so the body still receives a plain string."""
    mock_impl = MagicMock()
    with (
        patch("tg_agent.cli.typer_commands.search_cmd.search_impl", mock_impl),
        patch("tg_agent.cli.typer_commands.run_async"),
    ):
        result = runner.invoke(app, ["search", "q", "--mode", "semantic"])
    assert result.exit_code == 0
    assert mock_impl.call_args.kwargs["mode"] == "semantic"
    assert type(mock_impl.call_args.kwargs["mode"]) is str


def test_messages_read_rejects_unknown_format():
    """--format keeps argparse's text/json/csv choice set (rejects others)."""
    mock_impl = MagicMock()
    with (
        patch("tg_agent.cli.typer_commands.messages_cmd.messages_read_impl", mock_impl),
        patch("tg_agent.cli.typer_commands.run_async"),
    ):
        result = runner.invoke(app, ["messages", "read", "100", "--format", "bogus"])
    assert result.exit_code == 2
    mock_impl.assert_not_called()


def test_messages_read_rejects_non_canonical_dates():
    """--date-from/--date-to validate before any DB work (#1593)."""
    mock_impl = MagicMock()
    with (
        patch("tg_agent.cli.typer_commands.messages_cmd.messages_read_impl", mock_impl),
        patch("tg_agent.cli.typer_commands.run_async") as mock_run_async,
    ):
        result = runner.invoke(app, ["messages", "read", "100", "--date-from", "yesterday"])
        assert result.exit_code == 2
        mock_run_async.assert_not_called()
        mock_impl.assert_not_called()


def _flat(rendered: str) -> str:
    """A usage error as a person reads it: no colour, the box drawn as spaces, one line.

    Typer renders the error as a Rich panel: wrapped at the console's width and
    coloured under CI, a phrase is split across two lines with a border and ANSI
    resets between its words — a raw ``in`` on the rendering holds at one width
    and fails at another (#2321).
    """
    text = re.sub(r"\x1b\[[0-?]*[ -/]*[@-~]", "", rendered)  # any CSI escape
    return " ".join(re.sub(r"[\u2500-\u257f]", " ", text).split())  # box drawing


#: Every Typer command that takes ``--date-from``/``--date-to`` — the argv reaches
#: the command; each body is stubbed by its ``*_impl``/dispatch target below.
_DATE_WINDOW_COMMANDS = {
    "search": ("tg_agent.cli.typer_commands.search_cmd.search_impl", ["search", "word"]),
    "messages read": (
        "tg_agent.cli.typer_commands.messages_cmd.messages_read_impl",
        ["messages", "read", "100"],
    ),
    "messages sent": (
        "tg_agent.cli.typer_commands.messages_cmd.messages_sent_impl",
        ["messages", "sent"],
    ),
    "dialogs sent-list": (
        "tg_agent.cli.commands.dialogs._run_dialogs",
        ["dialogs", "sent-list"],
    ),
    "analytics top": ("tg_agent.cli.typer_commands.analytics_cmd.top_impl", ["analytics", "top"]),
    "analytics content-types": (
        "tg_agent.cli.typer_commands.analytics_cmd.content_types_impl",
        ["analytics", "content-types"],
    ),
    "analytics hourly": (
        "tg_agent.cli.typer_commands.analytics_cmd.hourly_impl",
        ["analytics", "hourly"],
    ),
    "export telegram": (
        "tg_agent.cli.typer_commands.export_cmd.telegram_impl",
        ["export", "telegram", "--channel-id", "1001900182"],
    ),
}


@pytest.mark.parametrize("command", sorted(_DATE_WINDOW_COMMANDS))
def test_reversed_date_window_is_a_usage_error_on_every_dated_command(command):
    """``--date-from`` after ``--date-to`` is refused like a malformed date (#2321):
    exit 2, the reason on stderr naming both bounds, nothing on stdout, and the
    command body — its DB read, its pool — never reached. Each used to answer
    "nothing found" with exit 0, which a program swapping the two arguments read
    as a fact."""
    body_target, argv = _DATE_WINDOW_COMMANDS[command]
    mock_impl = MagicMock()
    with (
        patch(body_target, mock_impl),
        patch("tg_agent.cli.typer_commands.run_async") as mock_run_async,
        patch("tg_agent.cli.commands.dialogs.run_async", new=MagicMock()) as dialogs_run_async,
    ):
        result = runner.invoke(app, [*argv, "--date-from", "2026-12-12", "--date-to", "2026-12-10"])

    assert result.exit_code == 2, f"{command}: {result.exit_code}\n{result.output}"
    assert result.stdout == "", f"{command}: {result.stdout!r}"
    shown = _flat(result.output)
    assert "Invalid value" in shown, ascii(shown)
    assert "--date-from 2026-12-12" in shown, ascii(shown)
    assert "--date-to 2026-12-10" in shown, ascii(shown)
    mock_impl.assert_not_called()
    mock_run_async.assert_not_called()
    dialogs_run_async.assert_not_called()


# --------------------------------------------------------------------------- #
# messages read
# --------------------------------------------------------------------------- #


def test_messages_read_defaults():
    mock_impl = MagicMock()
    with (
        patch("tg_agent.cli.typer_commands.messages_cmd.messages_read_impl", mock_impl),
        patch("tg_agent.cli.typer_commands.run_async"),
    ):
        result = runner.invoke(app, ["messages", "read", "100"])
    assert result.exit_code == 0
    mock_impl.assert_called_once_with(
        "config.yaml",
        identifier="100",
        limit=50,
        live=False,
        phone=None,
        query="",
        date_from=None,
        date_to=None,
        topic_id=None,
        offset_id=None,
        after_id=None,
        include_reaction_users=False,
        reaction_users_limit=20,
        output_format="text",
    )


def test_messages_read_rejects_a_limit_out_of_range():
    """#2351: ``--limit 100000000000000000000`` reached SQLite as a bound integer —
    ``OverflowError: Python int too large to convert to SQLite INTEGER``.
    ``--limit`` is 1 or more, up to what a stored page takes; 0 and a negative one
    (SQLite reads a negative LIMIT as no limit at all) are refused the same way:
    a usage error before the body runs. The runner is given CI's condition
    (colour forced, width 80), so the message is read through
    ``plain_terminal_text``."""
    mock_impl = MagicMock()
    with (
        patch("tg_agent.cli.typer_commands.messages_cmd.messages_read_impl", mock_impl),
        patch("tg_agent.cli.typer_commands.run_async") as mock_run_async,
    ):
        for value in ("-1", "0", str(2**64)):
            result = runner.invoke(
                app, ["messages", "read", "100", "--limit", value], env={"GITHUB_ACTIONS": "true"}
            )
            assert result.exit_code == 2, f"--limit {value}: {result.exit_code}"
            shown = plain_terminal_text(result.output)
            assert "Invalid value for" in shown, shown
            assert "--limit" in shown, shown
        mock_run_async.assert_not_called()
    mock_impl.assert_not_called()


def test_messages_read_takes_a_large_limit():
    """The bound is what the store refuses alone: a window of a million rows still
    reaches the body."""
    mock_impl = MagicMock()
    with (
        patch("tg_agent.cli.typer_commands.messages_cmd.messages_read_impl", mock_impl),
        patch("tg_agent.cli.typer_commands.run_async"),
    ):
        result = runner.invoke(app, ["messages", "read", "100", "--limit", "1000000"])
    assert result.exit_code == 0
    assert mock_impl.call_args.kwargs["limit"] == 1000000


def test_messages_read_format_json():
    mock_impl = MagicMock()
    with (
        patch("tg_agent.cli.typer_commands.messages_cmd.messages_read_impl", mock_impl),
        patch("tg_agent.cli.typer_commands.run_async"),
    ):
        result = runner.invoke(app, ["messages", "read", "@chan", "--format", "json"])
    assert result.exit_code == 0
    assert mock_impl.call_args.kwargs["output_format"] == "json"


def test_messages_read_live_flags():
    mock_impl = MagicMock()
    with (
        patch("tg_agent.cli.typer_commands.messages_cmd.messages_read_impl", mock_impl),
        patch("tg_agent.cli.typer_commands.run_async"),
    ):
        result = runner.invoke(
            app,
            [
                "messages", "read", "100",
                "--live", "--phone", "+15550001111",
                "--offset-id", "900", "--topic-id", "7",
            ],
        )
    assert result.exit_code == 0
    kwargs = mock_impl.call_args.kwargs
    assert kwargs["live"] is True
    assert kwargs["phone"] == "+15550001111"
    assert kwargs["offset_id"] == 900
    assert kwargs["topic_id"] == 7


def test_messages_read_after_id_flag():
    """--after-id passes through as the forward cursor (#1872)."""
    mock_impl = MagicMock()
    with (
        patch("tg_agent.cli.typer_commands.messages_cmd.messages_read_impl", mock_impl),
        patch("tg_agent.cli.typer_commands.run_async"),
    ):
        result = runner.invoke(
            app, ["messages", "read", "100", "--live", "--after-id", "900"]
        )
    assert result.exit_code == 0
    kwargs = mock_impl.call_args.kwargs
    assert kwargs["after_id"] == 900
    assert kwargs["offset_id"] is None


def test_messages_read_date_filters_db_mode():
    mock_impl = MagicMock()
    with (
        patch("tg_agent.cli.typer_commands.messages_cmd.messages_read_impl", mock_impl),
        patch("tg_agent.cli.typer_commands.run_async"),
    ):
        result = runner.invoke(
            app,
            [
                "messages", "read", "100",
                "--query", "hello",
                "--date-from", "2025-01-01", "--date-to", "2025-12-31",
            ],
        )
    assert result.exit_code == 0
    kwargs = mock_impl.call_args.kwargs
    assert kwargs["query"] == "hello"
    assert kwargs["date_from"] == "2025-01-01"
    assert kwargs["date_to"] == "2025-12-31"


# --------------------------------------------------------------------------- #
# Bare-group help parity (regression for the messages-no-subcommand blocker)
#
# argparse's old `sub_attr` fallback printed `messages --help` and exited 0 for
# a bare `messages` (no `read`). The Typer path must match: render help, exit 0,
# and crucially NOT leak a `NoArgsIsHelpError` traceback.
# --------------------------------------------------------------------------- #


def test_messages_without_subcommand_clean_via_full_cli(capsys):
    """End-to-end: `python -m tg_agent.main messages` prints help, exits 0, no traceback."""
    import pytest

    from tg_agent.cli.main import main

    with patch("sys.argv", ["main.py", "messages"]):
        with pytest.raises(SystemExit) as exc_info:
            main()
    # Exit 0 (argparse parity) and the help — not a NoArgsIsHelpError traceback.
    assert exc_info.value.code == 0
    out = capsys.readouterr()
    combined = out.out + out.err
    assert "NoArgsIsHelpError" not in combined
    assert "Traceback" not in combined
    assert "read" in combined  # the help lists the `read` sub-command
