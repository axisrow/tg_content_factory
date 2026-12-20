"""Tests for tg_agent/cli/main.py — the thin Typer entry point (#1125 Final).

The argparse framework (``build_parser`` + dict dispatcher + ``dispatch_via_typer``
bridge) was removed in #1125. ``main()`` now runs the Typer ``app`` in
non-standalone mode and reproduces the exact exit codes the old argparse path had:

* a bare command group (``no_args_is_help``) renders help and exits **0** (argparse
  ``sub_attr`` parity), NOT a ``NoArgsIsHelpError`` traceback;
* an unknown command / usage error exits non-zero;
* ``--version`` exits 0; a normal command delegates to its body.

Per-command flag wiring is covered by the Wave CliRunner suites
(``test_cli_typer_wave{1..4}.py``); here we test the entry point itself.
"""
from __future__ import annotations

import datetime
import os
from unittest.mock import patch

import pytest
from telethon_floodgate import FloodWaitInfo, HandledFloodWaitError, TelegramRpcDeferredError

from tests.helpers import run_cli_main
from tg_agent.cli.main import main


def _run_main(argv: list[str]):
    """Run ``main()`` with *argv* as the process argv; return the SystemExit code.

    Returns ``0`` when ``main()`` returns without raising (clean exit).
    """
    with patch("sys.argv", ["main.py", *argv]):
        try:
            main()
        except SystemExit as exc:
            return exc.code
    return 0


# root writes into any directory: the permission case cannot be built there
_RUNNING_AS_ROOT = hasattr(os, "geteuid") and os.geteuid() == 0

class TestMainEntryPoint:
    """The Typer entry point's exit-code contract."""

    def test_bare_group_shows_help_and_exits_zero(self, capsys):
        """A bare group (``messages`` with no ``read``) → help, exit 0, no traceback.

        argparse's old ``sub_attr`` fallback printed the group help and exited 0;
        ``main()`` reproduces that for the Typer ``no_args_is_help`` groups.
        """
        code = _run_main(["messages"])
        assert code == 0
        out = capsys.readouterr()
        combined = out.out + out.err
        assert "NoArgsIsHelpError" not in combined
        assert "Traceback" not in combined

    def test_nested_bare_group_exits_zero(self):
        """A bare depth-2 group (``channel tag``) also renders help and exits 0."""
        assert _run_main(["channel", "tag"]) == 0

    def test_unknown_command_exits_nonzero(self):
        """An unknown top-level command is a usage error → non-zero exit."""
        assert _run_main(["no-such-command"]) not in (0, None)

    def test_unknown_option_exits_nonzero(self):
        """An unknown option on a real command is a usage error → non-zero exit."""
        assert _run_main(["serve", "--no-such-flag"]) not in (0, None)

    def test_version_exits_zero(self, capsys):
        """``--version`` prints the version and exits 0 before any command runs."""
        code = _run_main(["--version"])
        assert code == 0
        out = capsys.readouterr()
        assert "tg-agent" in (out.out + out.err)

    def test_root_no_args_shows_help_and_exits_one(self, capsys):
        """No command at all → root help, exit **1** (argparse parity, #1162).

        argparse's old ``main([])`` resolved ``command=None``, printed the root
        help and called ``sys.exit(1)``. The Typer entry must match: the *root*
        no-args help error maps to exit 1, distinct from a bare *subgroup* (exit
        0). A regression here previously slipped because the test did not assert
        the exit code (Codex cycle-review).
        """
        code = _run_main([])
        assert code == 1
        combined = "".join(capsys.readouterr())
        assert "Traceback" not in combined

    def test_migrated_command_delegates_to_body(self):
        """A real command runs its shared body — ``serve`` → ``serve_web``.

        Confirms the entry point actually dispatches into a command (not just
        help handling) and threads the default config. The optional-package
        probe is mocked too: the runner may not have tg-webui installed, and
        `serve` refuses before dispatch in that case (the core-wheel smoke's
        contract).
        """
        with (
            patch("tg_agent.cli.typer_commands.serve_cmd.serve_web") as mock_serve,
            patch("tg_agent.cli.typer_commands.serve_cmd._load_web_surface"),
        ):
            code = _run_main(["serve"])
        assert code == 0
        mock_serve.assert_called_once_with("config.yaml", web_pass=None, no_worker=False)

    def test_global_config_option_threads_to_body(self, tmp_path, monkeypatch):
        """The global ``--config`` reaches the command body (argparse parity).

        A deliberate relative path threads its resolved absolute form (#1959):
        the startup chdirs into the project root, so the raw value would
        re-resolve against the root and silently load defaults. The named file
        must exist (#2316), so the test writes it.
        """
        monkeypatch.chdir(tmp_path)
        (tmp_path / "prod.yaml").write_text("{}\n", encoding="utf-8")  # a valid document (#2420)
        with (
            patch("tg_agent.cli.typer_commands.serve_cmd.serve_web") as mock_serve,
            patch("tg_agent.cli.typer_commands.serve_cmd._load_web_surface"),
        ):
            code = _run_main(["--config", "prod.yaml", "serve"])
        assert code == 0
        mock_serve.assert_called_once_with(
            os.path.abspath("prod.yaml"), web_pass=None, no_worker=False
        )

    def test_config_naming_an_absent_file_is_a_refusal_on_stderr(self, tmp_path, monkeypatch, capsys):
        """#2316: a deliberate ``--config`` naming no existing file is rendered
        like the missing-directory refusal — ``Error: …`` on stderr, exit 1,
        nothing on stdout — and no directory or database is created for it.
        """
        monkeypatch.setenv("TGCF_DISABLE_TEST_DB_FALLBACK", "1")  # a refusal must not reach the DB
        qa_root = tmp_path / "qa-root"
        qa_root.mkdir()
        named = qa_root / "config.json"

        code = _run_main(["--config", str(named), "channel", "list"])

        assert code == 1
        out = capsys.readouterr()
        assert out.out == ""
        assert out.err.startswith("Error: ")
        assert str(named) in out.err
        assert "Traceback" not in out.err
        assert list(qa_root.iterdir()) == []

    @pytest.mark.parametrize(
        ("database_path", "reason"),
        (
            ('""', "is empty"),
            ("data/store", "is a directory"),
            pytest.param(
                "data/locked/tg_search.db",
                "not writable",
                marks=pytest.mark.skipif(_RUNNING_AS_ROOT, reason="root writes into any directory"),
            ),
        ),
    )
    def test_unusable_database_path_is_a_refusal_on_stderr(
        self, tmp_path, cli_startup_databases, capsys, database_path, reason
    ):
        """#2352: a ``database.path`` no database can be opened at is a
        configuration error — ``Error: config database.path …`` on stderr,
        exit 1, nothing on stdout, no traceback — for the issue's own three
        commands. Nothing is stored for it and nothing is created in its place.
        """
        qa_root = tmp_path / "qa-root"
        (qa_root / "data" / "store").mkdir(parents=True)
        (qa_root / "config.yaml").write_text(
            f"database:\n  path: {database_path}\n", encoding="utf-8"
        )
        locked = qa_root / "data" / "locked"
        locked.mkdir()
        locked.chmod(0o555)
        try:
            for command in (
                ("settings", "set", "qa_probe", "r2"),
                ("settings", "get"),
                ("channel", "list"),
            ):
                code = _run_main(["--config", str(qa_root / "config.yaml"), *command])

                assert code == 1
                out = capsys.readouterr()
                assert out.out == ""
                assert out.err.startswith("Error: config database.path")
                assert reason in out.err
                assert "Traceback" not in out.err
            # No private temporary database answered the write, no fixture was
            # built beside the path, and the place it names is as it was.
            assert cli_startup_databases == []
            assert list((qa_root / "data" / "store").iterdir()) == []
            assert list(locked.iterdir()) == []
            assert not list((qa_root / "data").glob("*.db"))
        finally:
            locked.chmod(0o755)

    @pytest.mark.parametrize(
        ("refusal", "line"),
        (
            (
                TelegramRpcDeferredError(
                    "+15550001", "rpc_upload", 192.2, "UploadMediaRequest", category="upload"
                ),
                "Refused: local throttling by gate, rpc=UploadMediaRequest, not dispatched; "
                "retry in 192s",
            ),
            (
                HandledFloodWaitError(
                    FloodWaitInfo(
                        operation="telegram_send_message",
                        phone="+15550001",
                        wait_seconds=3600,
                        next_available_at_utc=datetime.datetime(
                            2026, 11, 28, 1, tzinfo=datetime.timezone.utc
                        ),
                        detail="FLOOD_WAIT_3600",
                        rpc="SendMessageRequest",
                        delivery_state="uncertain",
                    )
                ),
                "Refused: Telegram FloodWait, rpc=SendMessageRequest, delivery uncertain; "
                "retry in 3600s (at 2026-11-28T01:00:00+00:00 UTC)",
            ),
        ),
    )
    def test_unhandled_flood_refusal_leaves_as_a_reason(self, refusal, line, capsys):
        """#1985: a flood-guard refusal or a Telegram FloodWait that no command
        caught closer to the call — a transfer the gate deferred, a spent
        history hour — leaves the entry point as one curated line on stderr
        with exit 1, not as a Python traceback."""
        with (
            patch("tg_agent.cli.typer_commands.serve_cmd.serve_web", side_effect=refusal),
            patch("tg_agent.cli.typer_commands.serve_cmd._load_web_surface"),
        ):
            code = _run_main(["serve"])

        assert code == 1
        out = capsys.readouterr()
        assert line in out.err
        assert "Traceback" not in out.err + out.out


# The real entry point and startup on a real project directory: nothing in
# these bodies names a token the level heuristic knows, so the level is said.
@pytest.mark.integration
class TestRefusedConfigLeavesAsOneErrorLine:
    """#2351: a configuration that cannot be loaded is refused the way a missing
    root is — one ``Error:`` line on stderr naming the file, exit 1, nothing on
    stdout — never a traceback."""

    @pytest.mark.parametrize(
        ("name", "body", "phrase"),
        [
            pytest.param("broken.yaml", "scheduler: [\n", "Invalid YAML in config file", id="not-yaml"),
            pytest.param("list.yaml", "- a\n", "the file holds one list value", id="list"),
            pytest.param("scalar.yaml", "42\n", "the file holds one int value", id="scalar"),
            pytest.param("null.yaml", "null\n", "the file holds null", id="says-null"),
        ],
    )
    def test_a_config_file_that_cannot_be_loaded(self, tmp_path, capsys, name, body, phrase):
        """The issue's table: a YAML syntax error, a file holding a list, a file
        holding a scalar. Each ended in a ParserError / ValidationError."""
        config = tmp_path / name
        config.write_text(body, encoding="utf-8")

        code, escaped = run_cli_main(["--config", str(config), "channel", "list"])

        out = capsys.readouterr()
        assert escaped is None, f"the entry point let {escaped!r} escape"
        assert code == 1
        assert out.out == ""
        assert out.err.count("\n") == 1
        assert out.err.startswith("Error: ")
        assert phrase in out.err
        assert str(config) in out.err
        assert out.err.endswith("The file was not loaded.\n")

    def test_a_config_that_is_a_directory(self, tmp_path, capsys):
        """`--config <a directory>` ended in IsADirectoryError. Pinned by the
        contract alone: whichever gate refuses it first names it its own way."""
        directory = tmp_path / "conf.d"
        directory.mkdir()

        code, escaped = run_cli_main(["--config", str(directory), "channel", "list"])

        out = capsys.readouterr()
        assert escaped is None, f"the entry point let {escaped!r} escape"
        assert code == 1
        assert out.out == ""
        assert out.err.count("\n") == 1
        assert out.err.startswith("Error: ")

    def test_a_config_without_read_permission(self, tmp_path, capsys):
        config = tmp_path / "unreadable.yaml"
        config.write_text("web:\n  port: 8080\n", encoding="utf-8")
        config.chmod(0o000)
        if os.access(config, os.R_OK):
            config.chmod(0o600)
            pytest.skip("this user reads a file without read permission (root)")
        try:
            code, escaped = run_cli_main(["--config", str(config), "channel", "list"])
        finally:
            config.chmod(0o600)

        out = capsys.readouterr()
        assert escaped is None, f"the entry point let {escaped!r} escape"
        assert code == 1
        assert out.out == ""
        assert out.err == (
            f"Error: [CONFIG_INVALID]: Cannot read config file {config}: Permission denied. "
            "The file was not loaded.\n"
        )

    def test_a_proxy_the_env_of_the_root_names(self, tmp_path, capsys, monkeypatch):
        """`.env` of the root sets `TG_PROXY=ftp://…`: every command of that root
        ended in `ValueError: TG_PROXY: unsupported scheme 'ftp'`."""
        monkeypatch.delenv("TG_PROXY", raising=False)  # undone to what it was
        (tmp_path / ".env").write_text("TG_PROXY=ftp://203.0.113.7:21\n", encoding="utf-8")
        try:
            code, escaped = run_cli_main(["--root", str(tmp_path), "channel", "list"])
        finally:
            # The startup put the file's value into the process environment; it
            # goes without a record, so the undo above is the one that stands.
            os.environ.pop("TG_PROXY", None)

        out = capsys.readouterr()
        assert escaped is None, f"the entry point let {escaped!r} escape"
        assert code == 1
        assert out.out == ""
        assert out.err == (
            "Error: [CONFIG_INVALID]: TG_PROXY: unsupported scheme 'ftp' (expected socks5:// or http://)\n"
        )

    def test_a_proxy_password_the_env_of_the_root_names_stays_out_of_the_error_line(
        self, tmp_path, capsys, monkeypatch
    ):
        """#2351 review: `TG_PROXY=http://user:password@` names no host, and the
        refusal used to carry the whole URL on stderr — the password included."""
        monkeypatch.delenv("TG_PROXY", raising=False)
        (tmp_path / ".env").write_text("TG_PROXY=http://operator:PLACEHOLDER-SECRET@\n", encoding="utf-8")
        try:
            code, escaped = run_cli_main(["--root", str(tmp_path), "channel", "list"])
        finally:
            os.environ.pop("TG_PROXY", None)

        out = capsys.readouterr()
        assert escaped is None, f"the entry point let {escaped!r} escape"
        assert code == 1
        assert out.out == ""
        assert out.err == "Error: [CONFIG_INVALID]: TG_PROXY: missing host in the http proxy URL\n"


def test_main_is_module_entrypoint():
    """``python -m tg_agent.main`` resolves ``main`` from ``src.cli.main``."""
    import tg_agent.main

    assert tg_agent.main.main is main


@pytest.mark.parametrize(
    "argv",
    [
        ["messages"],
        ["channel", "tag"],
        ["dialogs", "queue"],
        ["pipeline", "filter"],
    ],
)
def test_bare_groups_uniformly_exit_zero(argv):
    """Every ``no_args_is_help`` group (flat and nested) exits 0 via ``main()``."""
    code = _run_main(argv)
    assert code == 0


class TestNegativeIdPositionalParity:
    """Negative-id positionals work without an explicit ``--`` (argparse parity).

    Telegram channel/chat ids are negative, so ``search -100500`` /
    ``collect sample -100123`` / ``analytics channel -100123456`` were everyday
    invocations argparse accepted directly. Click would read ``-100500`` as an
    unknown option; the affected commands carry ``ignore_unknown_options`` (see
    ``_NEG_ID_POSITIONAL`` in ``typer_commands``) which lets the ``-N`` token fall
    through to the positional — reproducing argparse's free option/positional
    interleaving, which a flat ``--`` insertion could not (#1162 cycle-review).
    """

    def test_search_negative_query(self):
        with patch("tg_agent.cli.typer_commands.search_cmd.search_impl") as mock_impl:
            code = _run_main(["search", "-100500"])
        assert code == 0
        assert mock_impl.call_args.kwargs["query"] == "-100500"

    def test_collect_sample_negative_channel_id(self):
        with patch("tg_agent.cli.typer_commands.collect_cmd.collect_sample_impl") as mock_impl:
            code = _run_main(["collect", "sample", "-100123"])
        assert code == 0
        assert mock_impl.call_args.kwargs["channel_id"] == -100123

    def test_messages_read_negative_identifier(self):
        with patch("tg_agent.cli.typer_commands.messages_cmd.messages_read_impl") as mock_impl:
            code = _run_main(["messages", "read", "-100500"])
        assert code == 0
        assert mock_impl.call_args.kwargs["identifier"] == "-100500"

    def test_analytics_channel_negative_id(self):
        with patch("tg_agent.cli.typer_commands.analytics_cmd.channel_impl") as mock_impl:
            code = _run_main(["analytics", "channel", "-100123456"])
        assert code == 0
        assert mock_impl.call_args.kwargs["channel_id"] == -100123456

    def test_seeding_stats_negative_chat_id(self):
        with patch("tg_agent.cli.commands.seeding.stats_impl") as mock_impl:
            code = _run_main(["seeding", "stats", "-1001234567890", "--days", "7"])
        assert code == 0
        assert mock_impl.call_args.kwargs["chat"] == -1001234567890
        assert mock_impl.call_args.kwargs["days"] == 7

    def test_seeding_samples_negative_chat_option(self):
        with patch("tg_agent.cli.commands.seeding.samples_impl") as mock_impl:
            code = _run_main(["seeding", "samples", "--chat", "-1001234567890", "--format", "json"])
        assert code == 0
        assert mock_impl.call_args.kwargs["chat"] == -1001234567890
        assert mock_impl.call_args.kwargs["output_format"].value == "json"

    def test_dialogs_leave_negative_dialog_ids(self):
        """``dialogs leave -100111 --yes`` — the variadic ``dialog_ids`` positional
        holds negative Telegram ids; it must accept them with the flag in either
        order (cycle-review caught this command was initially missed)."""
        for argv in (
            ["dialogs", "leave", "-100111", "--yes"],
            ["dialogs", "leave", "--yes", "-100111"],
        ):
            with patch("tg_agent.cli.typer_commands.dialogs_cmd._dispatch") as mock_dispatch:
                code = _run_main(argv)
            assert code == 0, argv
            ns = mock_dispatch.call_args.args[0]
            assert ns.dialog_ids == ["-100111"]
            assert ns.yes is True

    def test_negative_value_as_option_value_is_untouched(self):
        """``--channel-id -100123`` — the negative is the *option's* value, parsed
        natively (collect carries no positional / context override either way)."""
        with patch("tg_agent.cli.typer_commands.collect_cmd.collect_impl") as mock_impl:
            code = _run_main(["collect", "--channel-id", "-100123"])
        assert code == 0
        assert mock_impl.call_args.kwargs["channel_id"] == -100123

    def test_negative_id_interleaves_with_flag_after(self):
        """``analytics channel -100123456 --days 14`` — option AFTER the negative
        positional (free interleaving, the case a flat ``--`` insertion broke)."""
        with patch("tg_agent.cli.typer_commands.analytics_cmd.channel_impl") as mock_impl:
            code = _run_main(["analytics", "channel", "-100123456", "--days", "14"])
        assert code == 0
        assert mock_impl.call_args.kwargs["channel_id"] == -100123456
        assert mock_impl.call_args.kwargs["days"] == 14

    def test_negative_id_interleaves_with_flag_before(self):
        """``analytics channel --days 14 -100123456`` — option BEFORE the negative."""
        with patch("tg_agent.cli.typer_commands.analytics_cmd.channel_impl") as mock_impl:
            code = _run_main(["analytics", "channel", "--days", "14", "-100123456"])
        assert code == 0
        assert mock_impl.call_args.kwargs["channel_id"] == -100123456
        assert mock_impl.call_args.kwargs["days"] == 14

    def test_unknown_option_errors_when_positional_slot_is_filled(self):
        """On a neg-capable command, an unknown ``--option`` still exits non-zero
        when every positional slot is already filled (no slot to absorb it)."""
        # channel_id is an int positional — once ``-100123456`` fills it, the
        # trailing ``--no-such-flag`` has nowhere to go and Click errors.
        code = _run_main(["analytics", "channel", "-100123456", "--no-such-flag"])
        assert code not in (0, None)


class TestNegIdScopeIsNarrow:
    """``ignore_unknown_options`` is applied only to negative-capable commands.

    Telegram-id / identifier / query positionals need it (their value can start
    with ``-``); commands keyed on a *positive* DB primary key keep Click's strict
    option checking so a typo'd ``--option`` still errors (#1162 narrowing).
    """

    def test_positive_pk_command_rejects_unknown_option(self):
        """``pipeline show --badtypo`` (id is a positive pk) → strict error, exit 2.

        This is the case the cycle-review flagged: without the narrowing, every
        command absorbed ``--badtypo`` into an open positional. ``pipeline show``
        must NOT carry ``ignore_unknown_options``.
        """
        assert _run_main(["pipeline", "show", "--badtypo"]) == 2

    def test_positive_pk_multi_positional_rejects_unknown_option(self):
        """``pipeline node replace 5 --badtypo spec`` → strict error, exit 2."""
        assert _run_main(["pipeline", "node", "replace", "5", "--badtypo", "spec"]) == 2

    def test_agent_context_rejects_unknown_option(self):
        """``agent context 5 --badtypo`` (thread_id positive pk) → strict error."""
        assert _run_main(["agent", "context", "5", "--badtypo"]) == 2

    def test_neg_capable_command_absorbs_unknown_into_open_slot(self):
        """Accepted trade-off (#1162): on a neg-capable command an unknown dash
        token in front of an *open* string positional is absorbed as that
        positional rather than erroring — the cost of ``ignore_unknown_options``.

        This test pins the *known, accepted* behaviour so a reviewer sees it is
        intentional, not an oversight: ``search --typo`` searches for ``--typo``.
        """
        with patch("tg_agent.cli.typer_commands.search_cmd.search_impl") as mock_impl:
            code = _run_main(["search", "--typo"])
        assert code == 0
        assert mock_impl.call_args.kwargs["query"] == "--typo"


_FILTER_INIT_DB_TARGET = "tg_agent.cli.commands.filter.runtime.init_db"


class TestConfirmEofOnClosedStdin:
    """EOF at a confirmation prompt (agent run without a TTY, #1590).

    ``input()`` inside the async command bodies raises ``EOFError`` on a closed
    stdin; Typer converts it to its **own** ``Abort`` (a ``RuntimeError``, NOT a
    ``click.exceptions.Abort``) and, in non-standalone mode, re-raises it past
    ``app()``. ``main()`` must still turn that into a clean non-zero exit with no
    traceback.
    """

    def test_filter_purge_eof_exits_one_without_traceback(self, db, cli_init_patch, capsys):
        """The exact reported repro: ``filter purge`` with EOF at the prompt."""
        with cli_init_patch(db, _FILTER_INIT_DB_TARGET):
            with patch("builtins.input", side_effect=EOFError):
                try:
                    with patch("sys.argv", ["main.py", "filter", "purge"]):
                        main()
                    code = 0
                except SystemExit as exc:
                    code = exc.code

        assert code == 1
        out = capsys.readouterr()
        combined = out.out + out.err
        assert "Traceback" not in combined
        assert "Aborted" in combined

    def test_eof_reaches_main_through_async_body(self, db, cli_init_patch):
        """The EOFError surfaces through the real async body (``run_async``), so
        the abort handling must sit at the ``main()`` boundary, not in each body."""
        captured: dict[str, object] = {}

        def eof_input(*_a: object) -> str:
            captured["reached_prompt"] = True
            raise EOFError

        with cli_init_patch(db, _FILTER_INIT_DB_TARGET):
            with patch("builtins.input", side_effect=eof_input):
                try:
                    with patch("sys.argv", ["main.py", "filter", "purge"]):
                        main()
                except SystemExit:
                    pass
        assert captured.get("reached_prompt") is True
