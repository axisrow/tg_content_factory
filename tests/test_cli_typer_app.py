"""CliRunner smoke tests for the Typer scaffold (epic #959, Wave 0 — issue #1120).

These tests stand up the ``typer.testing.CliRunner`` infrastructure *before* the
first command is migrated, so Waves 1–4 can be written test-first. They cover the
scaffold contract only:

* ``--version`` prints ``tg_agent.__version__`` and exits (the version string is the
  hard parity invariant; the program-name prefix is intentionally ``tg-agent``, #1448).
* ``--help`` / no-args show usage without running startup side effects.
* ``apply_startup`` exports ``TG_CONFIG_PATH`` as an abspath (the one side effect
  the whole migration depends on) and is the argparse-identical place for it —
  notably it does NOT fire on ``subcommand --help`` (regression test for the
  Wave-0 review finding that a callback-resident side effect would).
* ``run_async`` is the single async bridge.

The scaffold has no leaf commands yet (Wave 0 is pure infrastructure), so the
startup side effects — which a real command triggers via ``apply_startup`` — are
exercised via a throwaway ``probe`` command registered on a *fresh* Typer app
that reuses ``main_callback``. This never touches the production ``app``, so the
invariant "no command name appears or disappears" holds.
"""

from __future__ import annotations

import asyncio
import os
from pathlib import Path
from unittest.mock import patch

import pytest
import typer
from typer.testing import CliRunner

from tg_agent import __version__
from tg_agent.cli import typer_app
from tg_agent.cli.typer_app import DEFAULT_CONFIG, app, apply_startup, main_callback, run_async
from tg_agent.config import ConfigError

runner = CliRunner()


def _app_with_probe() -> typer.Typer:
    """Build a throwaway Typer app reusing the real callback + a probe command.

    The production ``app`` has no commands yet (Wave 0). To exercise the real
    startup path we register a minimal ``probe`` command on a fresh app that
    binds the *same* ``main_callback`` and calls the *same* ``apply_startup``
    (exactly the pattern Waves 1–4 follow). The production ``app`` stays
    untouched, so no command name appears or disappears.
    """
    probe_app = typer.Typer(no_args_is_help=True)
    probe_app.callback()(main_callback)

    @probe_app.command("probe")
    def _probe(ctx: typer.Context) -> None:
        apply_startup(ctx)
        typer.echo("PROBE_OK")

    return probe_app


def _project_with_config(tmp_path, monkeypatch, name: str) -> None:
    """chdir into *tmp_path* holding a config file *name*: a deliberate relative
    ``--config`` names an existing file next to the caller (#1959, #2316) that
    holds a valid document — an explicit ``{}`` opts into the defaults (#2420)."""
    monkeypatch.chdir(tmp_path)
    (tmp_path / name).write_text("{}\n", encoding="utf-8")


# --------------------------------------------------------------------------- #
# Global options: --version / --help / no-args
# --------------------------------------------------------------------------- #


class TestGlobalOptions:
    def test_version_flag_prints_version_and_exits(self):
        """--version prints ``tg_agent.__version__`` and exits 0."""
        result = runner.invoke(app, ["--version"])
        assert result.exit_code == 0
        # The version string itself is the hard invariant from #1120 (``--version``
        # via ``tg_agent.__version__``). The ``tg-agent`` program-name prefix is
        # intentional (#1448: it echoes the distribution name) and differs from
        # argparse's ``%(prog)s`` (``main.py``) banner — only the version component
        # must match across the two entry points.
        assert __version__ in result.output
        assert result.output.strip() == f"tg-agent {__version__}"

    def test_version_flag_skips_startup_side_effects(self):
        """--version is eager: logging/data-dirs/dotenv never run for it."""
        with (
            patch.object(typer_app, "setup_logging") as mock_log,
            patch.object(typer_app, "ensure_data_dirs") as mock_dirs,
            patch.object(typer_app, "load_cli_dotenv") as mock_dotenv,
        ):
            result = runner.invoke(app, ["--version"])
        assert result.exit_code == 0
        mock_log.assert_not_called()
        mock_dirs.assert_not_called()
        mock_dotenv.assert_not_called()

    def test_help_flag_shows_usage(self):
        """--help exits cleanly and shows the app's (short, unwrapped) help text."""
        result = runner.invoke(app, ["--help"])
        assert result.exit_code == 0
        # Only assert on text short enough that Rich never line-wraps it — the
        # rendered help is terminal-width dependent (Rich injects soft wraps and
        # ANSI between characters at narrow widths, which broke an `--config`
        # substring match under CI's 80-col terminal). Option presence is
        # asserted structurally below instead of by scraping the Rich output.
        assert "TG Post Search" in result.output

    def test_help_advertises_global_options(self):
        """--config / --version are registered options (terminal-independent).

        Introspect the Click command Typer builds rather than the Rich-rendered
        help string: the latter wraps/ANSI-escapes at narrow terminal widths, so
        a substring match on it is flaky in CI. The command's params are the
        source of truth for what help advertises.
        """
        command = typer.main.get_command(app)
        flags = {opt for param in command.params for opt in param.opts}
        assert "--config" in flags
        assert "--version" in flags

    def test_help_flag_skips_startup_side_effects(self):
        """Root --help: no startup side effects fire."""
        with (
            patch.object(typer_app, "setup_logging") as mock_log,
            patch.object(typer_app, "ensure_data_dirs") as mock_dirs,
            patch.object(typer_app, "load_cli_dotenv") as mock_dotenv,
        ):
            result = runner.invoke(app, ["--help"])
        assert result.exit_code == 0
        mock_log.assert_not_called()
        mock_dirs.assert_not_called()
        mock_dotenv.assert_not_called()

    def test_no_args_shows_help(self):
        """no_args_is_help=True → bare invocation shows help (non-zero exit)."""
        result = runner.invoke(app, [])
        # Typer exits 2 for the no-args-is-help path; the key contract is that it
        # does not crash and surfaces usage.
        assert result.exit_code == 2
        assert "Usage" in result.output or "Commands" in result.output


# --------------------------------------------------------------------------- #
# Startup side effects: TG_CONFIG_PATH export (the migration's load-bearing bit)
# --------------------------------------------------------------------------- #


class TestStartupSideEffects:
    def test_config_exports_abspath_to_environ(self, monkeypatch, tmp_path):
        """--config <path> + a command exports TG_CONFIG_PATH as an absolute path."""
        _project_with_config(tmp_path, monkeypatch, "myconf.yaml")
        monkeypatch.delenv("TG_CONFIG_PATH", raising=False)
        # Keep the test hermetic: stub the FS/logging side effects so only the
        # TG_CONFIG_PATH export is under test.
        with (
            patch.object(typer_app, "setup_logging"),
            patch.object(typer_app, "ensure_data_dirs"),
            patch.object(typer_app, "load_cli_dotenv"),
        ):
            result = runner.invoke(_app_with_probe(), ["--config", "myconf.yaml", "probe"])

        assert result.exit_code == 0
        assert result.output.strip() == "PROBE_OK"
        exported = os.environ["TG_CONFIG_PATH"]
        assert os.path.isabs(exported)
        assert exported == os.path.abspath("myconf.yaml")
        assert exported.endswith("myconf.yaml")

    def test_default_config_is_config_yaml(self, monkeypatch, tmp_path):
        """Without --config the default name resolves under the root (#1959)."""
        assert DEFAULT_CONFIG == "config.yaml"
        monkeypatch.delenv("TG_CONFIG_PATH", raising=False)
        # A valid project: the conftest's pinned root carries `{}`; name it.
        monkeypatch.setenv("TG_AGENT_ROOT", str(tmp_path))
        (tmp_path / DEFAULT_CONFIG).write_text("{}\n", encoding="utf-8")
        with (
            patch.object(typer_app, "setup_logging"),
            patch.object(typer_app, "ensure_data_dirs"),
            patch.object(typer_app, "load_cli_dotenv"),
        ):
            result = runner.invoke(_app_with_probe(), ["probe"])

        assert result.exit_code == 0, result.output
        exported = os.environ["TG_CONFIG_PATH"]
        assert exported == str(tmp_path / DEFAULT_CONFIG)

    def test_explicit_root_wins_and_is_exported(self, monkeypatch, tmp_path):
        """--root names the project root: chdir + TG_AGENT_ROOT export (#1959)."""
        root = tmp_path / "proj"
        root.mkdir()
        (root / DEFAULT_CONFIG).write_text("{}\n", encoding="utf-8")
        monkeypatch.setenv("TG_AGENT_ROOT", str(tmp_path / "other"))  # flag beats env
        with (
            patch.object(typer_app, "setup_logging"),
            patch.object(typer_app, "ensure_data_dirs"),
            patch.object(typer_app, "load_cli_dotenv"),
        ):
            result = runner.invoke(_app_with_probe(), ["--root", str(root), "probe"])

        assert result.exit_code == 0
        assert os.environ["TG_AGENT_ROOT"] == str(root.resolve())
        assert os.environ["TG_CONFIG_PATH"] == str(root / DEFAULT_CONFIG)

    def test_command_runs_startup_side_effects_in_order(self, monkeypatch, tmp_path):
        """A real subcommand triggers dotenv + logging + data-dirs (1:1 main())."""
        _project_with_config(tmp_path, monkeypatch, "x.yaml")
        monkeypatch.delenv("TG_CONFIG_PATH", raising=False)
        with (
            patch.object(typer_app, "setup_logging") as mock_log,
            patch.object(typer_app, "ensure_data_dirs") as mock_dirs,
            patch.object(typer_app, "load_cli_dotenv") as mock_dotenv,
        ):
            result = runner.invoke(_app_with_probe(), ["--config", "x.yaml", "probe"])

        assert result.exit_code == 0
        # Same trio of side effects as tg_agent/cli/main.py::main(); the
        # deliberate relative --config resolves against the invocation
        # directory (#1959). Plain commands append to app.log — only
        # worker/serve rotate it (#1880).
        mock_dotenv.assert_called_once_with(os.path.abspath("x.yaml"))
        mock_log.assert_called_once_with(rotate=False)
        mock_dirs.assert_called_once_with()

    def test_subcommand_help_skips_startup_side_effects(self, monkeypatch):
        """Regression (Wave-0 review): ``subcommand --help`` must NOT run startup.

        argparse short-circuits subcommand help during ``parse_args()`` before
        any side effect runs. A Typer ``@app.callback()`` body, by contrast,
        still executes on a subcommand's ``--help`` — so keeping the side effects
        in the callback would spuriously export TG_CONFIG_PATH and touch the
        filesystem on ``probe --help``. ``apply_startup`` lives on the command
        path precisely to keep the two entry points behaviourally identical.
        """
        monkeypatch.delenv("TG_CONFIG_PATH", raising=False)
        with (
            patch.object(typer_app, "setup_logging") as mock_log,
            patch.object(typer_app, "ensure_data_dirs") as mock_dirs,
            patch.object(typer_app, "load_cli_dotenv") as mock_dotenv,
        ):
            result = runner.invoke(_app_with_probe(), ["--config", "bad.yaml", "probe", "--help"])

        assert result.exit_code == 0
        # Help was rendered, but none of the startup work fired …
        mock_log.assert_not_called()
        mock_dirs.assert_not_called()
        mock_dotenv.assert_not_called()
        # … and the process env was left untouched.
        assert "TG_CONFIG_PATH" not in os.environ

    def test_apply_startup_is_idempotent(self, monkeypatch, tmp_path):
        """A second apply_startup in the same process is a no-op (CliState.started)."""
        _project_with_config(tmp_path, monkeypatch, "once.yaml")
        monkeypatch.delenv("TG_CONFIG_PATH", raising=False)
        ctx = typer.Context(typer.main.get_command(app))
        ctx.obj = typer_app.CliState(config="once.yaml", config_explicit=True)
        with (
            patch.object(typer_app, "setup_logging") as mock_log,
            patch.object(typer_app, "ensure_data_dirs") as mock_dirs,
            patch.object(typer_app, "load_cli_dotenv") as mock_dotenv,
        ):
            apply_startup(ctx)
            apply_startup(ctx)

        mock_log.assert_called_once_with(rotate=False)
        mock_dirs.assert_called_once_with()
        mock_dotenv.assert_called_once_with(os.path.abspath("once.yaml"))

    def test_a_config_without_a_document_is_refused_before_logging_and_dirs(
        self, monkeypatch, tmp_path
    ):
        """#2420: an empty file never reaches the defaults. The refusal comes
        after the dotenv and before logging / data dirs / the command body."""
        monkeypatch.chdir(tmp_path)
        (tmp_path / "empty.yaml").write_text("   \n", encoding="utf-8")
        monkeypatch.delenv("TG_CONFIG_PATH", raising=False)
        body: list[str] = []

        probe_app = typer.Typer(no_args_is_help=True)
        probe_app.callback()(main_callback)

        @probe_app.command("probe")
        def _probe(ctx: typer.Context) -> None:
            apply_startup(ctx)
            body.append("ran")

        with (
            patch.object(typer_app, "setup_logging") as mock_log,
            patch.object(typer_app, "ensure_data_dirs") as mock_dirs,
        ):
            result = runner.invoke(probe_app, ["--config", "empty.yaml", "probe"])

        assert result.exit_code == 1
        assert isinstance(result.exception, ConfigError)
        assert result.exception.identifier == "CONFIG_EMPTY"
        assert result.exception.format_message() == (
            f"[CONFIG_EMPTY]: {tmp_path.resolve() / 'empty.yaml'}: the file is empty "
            "(no configuration document) — write a config.yaml, or an explicit `{}` "
            "to opt into the defaults"
        )
        assert body == []
        mock_log.assert_not_called()
        mock_dirs.assert_not_called()
        assert not (tmp_path / "data").exists()

    def test_a_root_without_a_config_is_refused_with_the_expected_path(self, monkeypatch, tmp_path):
        """#2420: `--root <dir>` without config.yaml — the refusal names the file expected there."""
        root = tmp_path / "rootless"
        root.mkdir()
        monkeypatch.delenv("TG_CONFIG_PATH", raising=False)

        result = runner.invoke(_app_with_probe(), ["--root", str(root), "probe"])

        assert result.exit_code == 1
        assert isinstance(result.exception, ConfigError)
        assert result.exception.identifier == "CONFIG_NOT_FOUND"
        assert str(root.resolve() / DEFAULT_CONFIG) in result.exception.format_message()
        assert list(root.iterdir()) == []

    def test_the_validated_config_is_kept_for_the_command(self, monkeypatch, tmp_path):
        """#2420: the object the preflight validated is the one `init_db` consumes —
        no second permissive load of the file."""
        from tg_agent.cli import runtime

        _project_with_config(tmp_path, monkeypatch, "valid.yaml")
        (tmp_path / "valid.yaml").write_text("web:\n  port: 9090\n", encoding="utf-8")
        ctx = typer.Context(typer.main.get_command(app))
        ctx.obj = typer_app.CliState(config="valid.yaml", config_explicit=True)
        with (
            patch.object(typer_app, "setup_logging"),
            patch.object(typer_app, "ensure_data_dirs"),
            patch.object(typer_app, "load_cli_dotenv"),
            patch.object(typer_app, "load_cli_config", wraps=typer_app.load_cli_config) as strict,
        ):
            apply_startup(ctx)
            assert ctx.obj.validated is not None
            assert ctx.obj.validated.web.port == 9090
            # The file changes under the command: the validated object stands.
            (tmp_path / "valid.yaml").write_text("web:\n  port: 7070\n", encoding="utf-8")
            consumed = runtime.validated_config("valid.yaml")

        assert consumed is ctx.obj.validated
        assert consumed.web.port == 9090
        assert strict.call_count == 1

    def test_a_control_command_loads_tolerantly_and_leaves_no_validated_object(self, monkeypatch, tmp_path):
        """`stop` / `restart` / `daemon status` skip the preflight (#2420, the
        decision of #2397/#2417): a refused file is not their refusal."""
        from tg_agent.cli import runtime

        monkeypatch.chdir(tmp_path)
        (tmp_path / "config.yaml").write_text("scheduler: [\n", encoding="utf-8")
        runtime.remember_validated(None, "stale.yaml")  # nothing of an earlier command
        ctx = typer.Context(typer.main.get_command(app))
        ctx.obj = typer_app.CliState(config="config.yaml")
        with (
            patch.object(typer_app, "setup_logging"),
            patch.object(typer_app, "ensure_data_dirs"),
            patch.object(typer_app, "load_cli_dotenv"),
        ):
            apply_startup(ctx, control=True)

        assert ctx.obj.validated is None
        # A later load for the same path is strict again — nothing stale stands in.
        with pytest.raises(ConfigError) as excinfo:
            runtime.validated_config("config.yaml")
        assert excinfo.value.identifier == "CONFIG_INVALID"


# --------------------------------------------------------------------------- #
# A command consumes the validated configuration — never a second permissive load (#2420)
# --------------------------------------------------------------------------- #


class TestNoSecondPermissiveLoad:
    """The review finding on #2420: ``test-db build``, ``key status`` and
    ``global status`` re-loaded the file permissively after the preflight. The
    file emptied between the two, they ran on the defaults — the #2316 class.
    Each must take the object the preflight validated, or refuse.
    """

    @pytest.mark.parametrize(
        "argv",
        [
            pytest.param(["key", "status"], id="key-status"),
            pytest.param(["global", "status"], id="global-status"),
            pytest.param(["test-db", "build"], id="test-db-build"),
        ],
    )
    def test_a_file_emptied_after_the_preflight_is_still_the_validated_one(
        self, monkeypatch, tmp_path, argv
    ):
        import tg_agent.cli.typer_commands  # noqa: F401  (attaches commands to ``app``)

        # The pinned root carries a config naming a database in a directory of
        # its own and a key of its own, so a run on the defaults is visible:
        # the default directory differs and the key is lost. The conftest's
        # env key would mask the latter.
        (tmp_path / "config.yaml").write_text(
            "database:\n  path: named/named.db\nsecurity:\n  session_encryption_key: from-the-file\n",
            encoding="utf-8",
        )
        monkeypatch.delenv("SESSION_ENCRYPTION_KEY", raising=False)
        monkeypatch.delenv("TGCF_DISABLE_TEST_DB_FALLBACK", raising=False)
        strict = typer_app.load_cli_config

        def validate_then_empty(path):
            config = strict(path)
            Path(path).write_text("", encoding="utf-8")  # the file goes away under the command
            return config

        monkeypatch.setattr(typer_app, "load_cli_config", validate_then_empty)
        with (
            patch.object(typer_app, "setup_logging"),
            patch.object(typer_app, "ensure_data_dirs"),
        ):
            result = runner.invoke(app, argv)

        # None of the three fell back to the defaults, and none answered a
        # refusal for a file the preflight had already admitted: each reports
        # what the validated configuration named.
        assert "CONFIG_EMPTY" not in result.output
        assert "data/tg_search" not in result.output
        assert result.exit_code == 0, result.output
        if argv[0] == "key":
            # The key the file named is still the effective one.
            assert "effective     : env/config" in result.output
        else:
            # The directory the file named, not the default `data/`.
            assert "named/" in result.output

    def test_a_command_reloading_after_the_marker_changed_is_strict_too(self, monkeypatch, tmp_path):
        """``global enable|disable`` re-read with the marker changed: the reload is
        strict (an emptied file is refused, not taken for the defaults), and it
        refreshes the slot so a later ``init_db`` sees the reloaded object."""
        from tg_agent.cli import runtime

        monkeypatch.chdir(tmp_path)
        config = tmp_path / "config.yaml"
        config.write_text("database:\n  path: first.db\n", encoding="utf-8")
        runtime.remember_validated(None, config)

        first = runtime.reload_validated_config(config)
        assert first.database.path == "first.db"
        # The slot now holds the reloaded object: the next load is that one.
        assert runtime.validated_config(config) is first

        config.write_text("database:\n  path: second.db\n", encoding="utf-8")
        second = runtime.reload_validated_config(config)
        assert second.database.path == "second.db"
        assert runtime.validated_config(config) is second

        config.write_text("", encoding="utf-8")
        with pytest.raises(ConfigError) as excinfo:
            runtime.reload_validated_config(config)
        assert excinfo.value.identifier == "CONFIG_EMPTY"

    def test_an_optional_surface_install_hint_precedes_the_preflight(self, monkeypatch, tmp_path):
        """The interactive `agent chat` without `tg_tui` answers its install hint
        before the configuration preflight — the `serve` contract of #1959 (the
        hint "no matter where it runs and whether a project root exists"): a
        core-only install on a root without a config.yaml gets the hint, not
        `CONFIG_NOT_FOUND`."""
        import tg_agent.cli.typer_commands  # noqa: F401  (attaches commands to ``app``)
        from tests.helpers import hide_packages

        root = tmp_path / "no-config-root"
        root.mkdir()
        with (
            hide_packages("tg_tui"),
            patch.object(typer_app, "setup_logging") as mock_log,
            patch.object(typer_app, "ensure_data_dirs") as mock_dirs,
            patch.object(typer_app, "load_cli_config") as mock_load,
        ):
            result = runner.invoke(app, ["--root", str(root), "agent", "chat"])

        assert result.exit_code == 1
        assert "pip install tg-tui" in result.output
        assert not isinstance(result.exception, ConfigError)
        # The preflight never ran: no strict load, no log, no data directories.
        mock_load.assert_not_called()
        mock_log.assert_not_called()
        mock_dirs.assert_not_called()
        assert list(root.iterdir()) == []

    def test_the_tui_check_leaves_a_broken_import_its_own_error(self, tmp_path):
        """Only a missing tg_tui gets the hint: a failing import inside an
        installed package keeps its real error (the serve contract again)."""
        import sys as _sys
        from types import ModuleType

        import tg_agent.cli.typer_commands  # noqa: F401  (attaches commands to ``app``)

        (tmp_path / "config.yaml").write_text("{}\n", encoding="utf-8")
        with (
            patch.dict(_sys.modules, {"tg_tui": ModuleType("tg_tui"), "tg_tui.app": None}),
            patch.object(typer_app, "setup_logging"),
            patch.object(typer_app, "ensure_data_dirs"),
        ):
            result = runner.invoke(app, ["agent", "chat"])
        assert isinstance(result.exception, ModuleNotFoundError)
        assert result.exception.name == "tg_tui.app"

    def test_the_install_hint_is_the_same_for_a_direct_caller_of_the_body(self, capsys):
        """`chat_impl` asks for the TUI through the same helper: one wording."""
        from tests.helpers import hide_packages
        from tg_agent.cli.commands import agent as agent_cmd

        with hide_packages("tg_tui"), pytest.raises(SystemExit) as excinfo:
            agent_cmd.require_interactive_tui()
        assert excinfo.value.code == 1
        assert agent_cmd.TUI_INSTALL_HINT in capsys.readouterr().err


# --------------------------------------------------------------------------- #
# Async bridge: run_async
# --------------------------------------------------------------------------- #


class TestRunAsync:
    def test_run_async_returns_coroutine_result(self):
        """run_async drives a coroutine to completion and returns its value."""

        async def _impl(x: int) -> int:
            return x * 2

        assert run_async(_impl(21)) == 42

    def test_run_async_propagates_exceptions(self):
        """Exceptions raised inside the coroutine surface to the caller."""

        async def _boom() -> None:
            raise ValueError("kaboom")

        with pytest.raises(ValueError, match="kaboom"):
            run_async(_boom())

    def test_run_async_uses_asyncio_run(self):
        """The bridge funnels through exactly one asyncio.run (no nested loops)."""

        async def _impl() -> str:
            return "ok"

        with patch.object(typer_app.asyncio, "run", wraps=asyncio.run) as mock_run:
            assert run_async(_impl()) == "ok"
        mock_run.assert_called_once()

    def test_command_pattern_def_delegates_to_run_async(self):
        """The documented pattern: a plain ``def`` command calls run_async(_impl)."""
        seen: list[int] = []

        async def _impl(value: int) -> None:
            seen.append(value)

        # A migrated command stays synchronous (Typer reads its type-hints) and
        # delegates the async body through run_async — this is the contract
        # Waves 1–4 follow.
        def command(value: int = 7) -> None:
            run_async(_impl(value))

        command()
        assert seen == [7]
