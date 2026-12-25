"""Deterministic CLI root resolution (#1959).

``tg-agent`` used to resolve ``.env`` / ``config.yaml`` / the database from
the directory it was launched from: the same ``settings set`` run from a
neighboring project's cwd silently wrote THAT project's database (exit 0,
intended DB untouched), and a run from a directory without config.yaml
invented a fresh ``data/`` tree in place. The regression suite pins the new
contract:

* the invocation directory is never a root — without ``--config`` /
  ``--root`` / ``TG_AGENT_ROOT`` / an established ``~/.tg-agent`` the CLI
  fails with a one-line cause and writes nothing;
* ``--root`` / ``TG_AGENT_ROOT`` names the project (DB, dotenv, relative
  paths all resolve there) from any cwd;
* a deliberate ``--config`` still works from any cwd — and names an existing
  file: an absent one is refused before anything is written (#2316); a root
  that holds no ``config.yaml`` is refused the same way, whichever way it was
  named (#2420) — an explicit ``{}`` opts into the defaults;
* ``~/.tg-agent`` is the default root only when it holds ``config.yaml``.

Offline: two synthetic SQLite databases in tmp projects, no Telegram, no
host HOME (``Path.home()`` is monkeypatched), no host secret store
(conftest sets ``TG_AGENT_SECRET_STORE=off``).
"""

from __future__ import annotations

import os
import sqlite3
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
from typer.testing import CliRunner

import tg_agent.cli.typer_commands  # noqa: F401  (attaches commands to ``app``)
from tests.helpers import run_cli_main
from tg_agent.cli.typer_app import app
from tg_agent.config import ConfigError
from tg_agent.paths import (
    ROOT_ENV,
    CliConfigNotFoundError,
    CliRootNotFoundError,
    resolve_cli_root,
)

runner = CliRunner()

PROBE_KEY = "probe1959.origin"


def _make_project(tmp_path: Path, name: str) -> tuple[Path, Path]:
    """A tmp project dir with config.yaml and a pre-created empty SQLite file.

    The DB file is touched empty up front so the #1770 fixture fallback never
    fires: the first command applies the production schema to this exact file.
    """
    project = tmp_path / name
    project.mkdir()
    db = project / f"{name}.db"
    db.touch()
    (project / "config.yaml").write_text(
        f"database:\n  path: {db}\n",
        encoding="utf-8",
    )
    return project, db


def _setting(db: Path) -> str | None:
    """The probe value stored in *db*; ``None`` when the row (or table) is absent."""
    con = sqlite3.connect(db)
    try:
        try:
            row = con.execute(
                "SELECT value FROM settings WHERE key = ?", (PROBE_KEY,)
            ).fetchone()
        except sqlite3.OperationalError:
            return None
    finally:
        con.close()
    return row[0] if row else None


@pytest.fixture(autouse=True)
def _isolated_home(monkeypatch, tmp_path):
    """No well-known ``~/.tg-agent`` and no inherited root unless a test opts in."""
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    (tmp_path / "home").mkdir()
    monkeypatch.delenv(ROOT_ENV, raising=False)


def _invoke(*args: str):
    return runner.invoke(app, list(args))


def _message(result) -> str:
    """The failure text a terminal user would see.

    Typer's CliRunner invokes non-standalone: a ClickException is stored on
    the result, not rendered into the output streams.
    """
    return str(result.exception) if result.exception is not None else result.output


# --------------------------------------------------------------------------- #
# The original bug: a cross-directory write must no longer land in the neighbor
# --------------------------------------------------------------------------- #


class TestCrossDirectoryWrite:
    def test_same_command_from_neighbor_cwd_writes_nothing(self, monkeypatch, tmp_path):
        """The #1959 report: `settings set` from the neighbor cwd hit exit 0 and
        updated only the neighbor DB. Without a root it now fails loudly and
        touches neither database, creating nothing in the invocation cwd."""
        proj_a, db_a = _make_project(tmp_path, "proj_a")
        proj_b, db_b = _make_project(tmp_path, "proj_b")

        # The intended invocation, pinned to its project root.
        monkeypatch.chdir(proj_a)
        result = _invoke("--root", str(proj_a), "settings", "set", PROBE_KEY, "intended")
        assert result.exit_code == 0, result.output
        assert _setting(db_a) == "intended"

        # The accident: the same logical command from the neighbor's cwd —
        # as before #1959, with NO root information at all (the previous
        # invocation's exported TG_AGENT_ROOT must not leak into it).
        monkeypatch.chdir(proj_b)
        monkeypatch.delenv(ROOT_ENV, raising=False)
        result = _invoke("settings", "set", PROBE_KEY, "neighbor")
        assert result.exit_code != 0
        assert "TG_AGENT_ROOT" in _message(result)  # the one-line cause names the fix

        # The intended DB is untouched; the neighbor DB got no write; the
        # invocation cwd invented no state.
        assert _setting(db_a) == "intended"
        assert _setting(db_b) is None
        assert not (proj_b / "data").exists()

    def test_relative_db_path_resolves_under_root_not_cwd(self, monkeypatch, tmp_path):
        """A relative database.path belongs to the root, not the invocation cwd."""
        proj_a, _ = _make_project(tmp_path, "proj_a")
        relative_config = proj_a / "config.yaml"
        relative_config.write_text("database:\n  path: data/relative.db\n", encoding="utf-8")
        (proj_a / "data").mkdir()
        (proj_a / "data" / "relative.db").touch()  # exists -> no #1770 fallback

        neutral = tmp_path / "neutral"
        neutral.mkdir()
        monkeypatch.chdir(neutral)

        result = _invoke("--config", str(relative_config), "settings", "set", PROBE_KEY, "rel")
        assert result.exit_code == 0, result.output
        assert _setting(proj_a / "data" / "relative.db") == "rel"
        assert not (neutral / "data").exists()


# --------------------------------------------------------------------------- #
# Overrides: --root / TG_AGENT_ROOT / deliberate --config
# --------------------------------------------------------------------------- #


class TestOverrides:
    def test_root_env_names_project_from_foreign_cwd(self, monkeypatch, tmp_path):
        proj_a, db_a = _make_project(tmp_path, "proj_a")
        proj_b, db_b = _make_project(tmp_path, "proj_b")
        neutral = tmp_path / "neutral"
        neutral.mkdir()
        monkeypatch.chdir(neutral)
        monkeypatch.setenv(ROOT_ENV, str(proj_a))

        result = _invoke("settings", "set", PROBE_KEY, "via-env")
        assert result.exit_code == 0, result.output
        assert _setting(db_a) == "via-env"
        assert _setting(db_b) is None
        assert not (neutral / "data").exists()

    def test_explicit_config_works_from_neighbor_cwd(self, monkeypatch, tmp_path):
        proj_a, db_a = _make_project(tmp_path, "proj_a")
        proj_b, db_b = _make_project(tmp_path, "proj_b")
        monkeypatch.chdir(proj_b)

        result = _invoke("--config", str(proj_a / "config.yaml"), "settings", "set", PROBE_KEY, "via-config")
        assert result.exit_code == 0, result.output
        assert _setting(db_a) == "via-config"
        assert _setting(db_b) is None

    def test_relative_config_with_dir_component_loads_named_config(self, monkeypatch, tmp_path):
        """Review #2202: `--config conf/prod.yaml` from the project dir must load
        THAT file — the resolved absolute path is written back to ctx.obj.config
        before the chdir, so it cannot re-resolve against the root."""
        proj_a, _ = _make_project(tmp_path, "proj_a")
        (proj_a / "conf").mkdir()
        named_db = proj_a / "named.db"
        named_db.touch()
        (proj_a / "conf" / "prod.yaml").write_text(f"database:\n  path: {named_db}\n", encoding="utf-8")
        monkeypatch.chdir(proj_a)

        result = _invoke("--config", "conf/prod.yaml", "settings", "set", PROBE_KEY, "named")
        assert result.exit_code == 0, result.output
        assert _setting(named_db) == "named"
        # The named config's project is proj_a, not proj_a/conf: no invented data tree.
        assert not (proj_a / "conf" / "data").exists()


# --------------------------------------------------------------------------- #
# A deliberate --config names an existing file (#2316)
# --------------------------------------------------------------------------- #


class TestExplicitConfigAbsentFile:
    """The resolver verified the parent directory only.

    ``--config <existing dir>/config.json`` — a mistyped path — made that
    directory the root, read and wrote the default database under it, and the
    command reported an empty project with exit 0: a problem answered as an
    empty success (the #2240 shape). A file somebody named must be there;
    since #2420 the refusal is the configuration's own — ``CONFIG_NOT_FOUND``
    naming the absolute path that was expected.
    """

    @pytest.mark.parametrize("command", [("account", "list"), ("channel", "list")])
    def test_absent_file_refuses_before_anything_is_created(self, monkeypatch, tmp_path, command):
        """The issue's steps, both commands it was reproduced with."""
        qa_root = tmp_path / "qa-root"  # an existing directory that holds no config file
        qa_root.mkdir()
        neutral = tmp_path / "neutral"
        neutral.mkdir()
        monkeypatch.chdir(neutral)
        named = qa_root / "config.json"

        result = _invoke("--config", str(named), *command)

        assert result.exit_code == 1
        assert isinstance(result.exception, ConfigError)
        assert result.exception.identifier == "CONFIG_NOT_FOUND"
        message = result.exception.format_message()
        assert message == (
            f"[CONFIG_NOT_FOUND]: {named}: no config file there — tg-agent root not found: "
            f"--config {named} does not exist — a deliberate --config names the config file to load"
        )
        # No empty project was reported, and nothing was invented — no default
        # database under the named root, no data tree in the invocation cwd.
        assert result.output == ""
        assert list(qa_root.iterdir()) == []
        assert not (neutral / "data").exists()

    def test_relative_absent_file_is_refused_from_its_own_directory(self, monkeypatch, tmp_path):
        """``--config conf/prod.yaml`` (#2202's shape) with the file missing."""
        proj = tmp_path / "proj"
        (proj / "conf").mkdir(parents=True)
        monkeypatch.chdir(proj)

        result = _invoke("--config", "conf/prod.yaml", "settings", "set", PROBE_KEY, "x")

        assert result.exit_code == 1
        assert isinstance(result.exception, ConfigError)
        assert result.exception.identifier == "CONFIG_NOT_FOUND"
        # The path named is the caller-relative one, resolved before the chdir.
        assert str((proj / "conf" / "prod.yaml").resolve()) in result.exception.format_message()
        assert not (proj / "data").exists()
        assert not (proj / "conf" / "data").exists()

    def test_directory_named_by_config_is_refused(self, monkeypatch, tmp_path):
        """``--config <dir>`` names no file: the directory's parent never becomes
        the root — a refusal, not a crash after the root was taken."""
        outer = tmp_path / "outer"
        proj = outer / "proj"
        proj.mkdir(parents=True)
        neutral = tmp_path / "neutral"
        neutral.mkdir()
        monkeypatch.chdir(neutral)

        result = _invoke("--config", str(proj), "settings", "set", PROBE_KEY, "x")

        assert result.exit_code == 1
        assert isinstance(result.exception, ConfigError)
        assert result.exception.format_message() == (
            f"[CONFIG_NOT_FOUND]: {proj}: no config file there — tg-agent root not found: "
            f"--config {proj} is not a file — a deliberate --config names the config file to load"
        )
        assert list(outer.iterdir()) == [proj]
        assert not (neutral / "data").exists()

    def test_empty_config_argument_is_refused_even_with_an_existing_root(self, monkeypatch, tmp_path):
        """``--config ""`` is an explicit argument, not the absence of one (#2316).

        Spelled falsy it slipped past the file check, the explicit-option path
        resolved "" to the caller directory, and the refusal came late from
        load_config opening a directory — after the startup tree was created.
        With a valid --root the refusal must come first, from the resolver.
        """
        proj = tmp_path / "proj"
        proj.mkdir()
        neutral = tmp_path / "neutral"
        neutral.mkdir()
        monkeypatch.chdir(neutral)

        result = _invoke("--config", "", "--root", str(proj), "settings", "set", PROBE_KEY, "x")

        assert result.exit_code == 1
        assert isinstance(result.exception, ConfigError)
        assert result.exception.identifier == "CONFIG_NOT_FOUND"
        assert '--config "" is not a file' in _message(result)
        assert str(neutral.resolve()) in _message(result)
        assert result.output == ""
        assert not (neutral / "data").exists()
        assert not (proj / "data").exists()

    def test_resolve_cli_root_empty_config_is_not_the_named_root(self, tmp_path):
        """Unit seam: an empty config argument never falls through to --root."""
        proj, _ = _make_project(tmp_path, "proj")
        with pytest.raises(CliRootNotFoundError, match="is not a file"):
            resolve_cli_root(config="", root=str(proj))


class TestRootWithoutConfigFile:
    """A root that holds no ``config.yaml`` is refused (#2420).

    Until #2420 ``--root`` / ``TG_AGENT_ROOT`` naming a directory without a
    ``config.yaml`` ran on the defaults and created the default database under
    it, exit 0 — the #2316 silent fallback through the other two ways of naming
    a root. A project now carries a configuration file; an explicit ``{}`` opts
    into the defaults. The refusal names the config path that was expected.
    """

    @pytest.mark.parametrize("via", ["flag", "env"])
    def test_root_without_config_yaml_is_refused(self, monkeypatch, tmp_path, via):
        monkeypatch.setenv("TGCF_DISABLE_TEST_DB_FALLBACK", "1")
        bare = tmp_path / "bare"
        bare.mkdir()
        neutral = tmp_path / "neutral"
        neutral.mkdir()
        monkeypatch.chdir(neutral)
        monkeypatch.delenv(ROOT_ENV, raising=False)
        argv = ["--root", str(bare)] if via == "flag" else []
        if via == "env":
            monkeypatch.setenv(ROOT_ENV, str(bare))

        result = _invoke(*argv, "settings", "set", PROBE_KEY, "bare")

        assert result.exit_code == 1
        assert isinstance(result.exception, ConfigError)
        assert result.exception.format_message() == (
            f"[CONFIG_NOT_FOUND]: {bare.resolve() / 'config.yaml'}: no config file there — "
            "a project needs a config.yaml (an explicit `{}` opts into the defaults)"
        )
        assert result.output == ""
        assert list(bare.iterdir()) == []
        assert not (neutral / "data").exists()

    def test_root_with_an_explicit_empty_mapping_opts_into_the_defaults(self, monkeypatch, tmp_path):
        """The migration the issue names: write ``{}`` and the project runs on the defaults."""
        monkeypatch.setenv("TGCF_DISABLE_TEST_DB_FALLBACK", "1")
        bare = tmp_path / "bare"
        bare.mkdir()
        (bare / "config.yaml").write_text("{}\n", encoding="utf-8")
        neutral = tmp_path / "neutral"
        neutral.mkdir()
        monkeypatch.chdir(neutral)
        monkeypatch.delenv(ROOT_ENV, raising=False)

        result = _invoke("--root", str(bare), "settings", "set", PROBE_KEY, "bare")

        assert result.exit_code == 0, result.output
        assert _setting(bare / "data" / "tg_search.db") == "bare"
        assert not (neutral / "data").exists()


# --------------------------------------------------------------------------- #
# User-supplied file paths stay caller-relative across the chdir (#1959 review)
# --------------------------------------------------------------------------- #


class TestCallerRelativePathOptions:
    def test_export_output_lands_in_invocation_dir_not_root(self, monkeypatch, tmp_path):
        proj_a, _ = _make_project(tmp_path, "proj_a")
        neutral = tmp_path / "neutral"
        neutral.mkdir()
        monkeypatch.chdir(neutral)

        result = _invoke("--root", str(proj_a), "export", "csv", "-o", "out.csv")
        assert result.exit_code == 0, result.output
        assert (neutral / "out.csv").exists()
        assert not (proj_a / "out.csv").exists()

    def test_channel_import_file_anchors_but_identifiers_pass_through(self, monkeypatch, tmp_path):
        """SOURCE is dual-mode: a caller file anchors pre-chdir, identifiers stay raw."""
        proj_a, _ = _make_project(tmp_path, "proj_a")
        neutral = tmp_path / "neutral"
        neutral.mkdir()
        (neutral / "channels.txt").write_text("t.me/some_channel\n", encoding="utf-8")
        monkeypatch.chdir(neutral)
        from tg_agent.cli.commands import channel as channel_cmd

        with (
            patch.object(channel_cmd, "import_impl", MagicMock()) as mock_impl,
            patch.object(channel_cmd, "run_async"),
        ):
            result = _invoke("--root", str(proj_a), "channel", "import", "channels.txt")
        assert result.exit_code == 0, result.output
        assert mock_impl.call_args.kwargs["source"] == str((neutral / "channels.txt").resolve())

        with (
            patch.object(channel_cmd, "import_impl", MagicMock()) as mock_impl,
            patch.object(channel_cmd, "run_async"),
        ):
            result = _invoke("--root", str(proj_a), "channel", "import", "123,-456,@name")
        assert result.exit_code == 0, result.output
        assert mock_impl.call_args.kwargs["source"] == "123,-456,@name"

    def test_edit_message_media_file_anchors(self, monkeypatch, tmp_path):
        proj_a, _ = _make_project(tmp_path, "proj_a")
        neutral = tmp_path / "neutral"
        neutral.mkdir()
        (neutral / "photo.jpg").write_bytes(b"x")
        monkeypatch.chdir(neutral)
        from tg_agent.cli.commands import dialogs as dialogs_cmd

        with patch.object(dialogs_cmd, "_run_dialogs") as mock_dispatch:
            result = _invoke("--root", str(proj_a), "dialogs", "edit-message-media", "123", "5", "photo.jpg")
        assert result.exit_code == 0, result.output
        assert mock_dispatch.call_args.kwargs["file"] == str((neutral / "photo.jpg").resolve())

    def test_seeding_validate_scenario_anchors(self, monkeypatch, tmp_path):
        proj_a, _ = _make_project(tmp_path, "proj_a")
        neutral = tmp_path / "neutral"
        neutral.mkdir()
        (neutral / "scenario.json").write_text("{}", encoding="utf-8")
        monkeypatch.chdir(neutral)
        from tg_agent.cli.commands import seeding as seeding_cmd

        with (
            patch.object(seeding_cmd, "validate_impl", MagicMock()) as mock_impl,
            patch.object(seeding_cmd, "run_async"),
        ):
            result = _invoke("--root", str(proj_a), "seeding", "validate", "scenario.json", "--chat", "1")
        assert result.exit_code == 0, result.output
        assert mock_impl.call_args.kwargs["scenario_path"] == str((neutral / "scenario.json").resolve())

    def test_batch_manifest_entries_anchor_to_manifest_dir(self, tmp_path):
        """Relative entries inside a batch manifest belong to the manifest (#1959/#2090)."""
        from tg_agent.cli.commands.photo_loader import _anchor_manifest_entries

        manifest = tmp_path / "sub" / "m.json"
        entries = [{"at": "2027-01-01T10:00:00", "files": ["a.jpg", "/abs/b.png", "  "]}]
        anchored = _anchor_manifest_entries(entries, str(manifest))
        # Blanks are dropped here exactly as validate_files drops them later.
        assert anchored[0]["files"] == [
            str((tmp_path / "sub" / "a.jpg").resolve()),
            "/abs/b.png",
        ]


# --------------------------------------------------------------------------- #
# The well-known user root
# --------------------------------------------------------------------------- #


class TestWellKnownRoot:
    def test_home_tg_agent_with_config_is_the_default_root(self, monkeypatch, tmp_path):
        home = Path(os.environ["HOME"])
        store = home / ".tg-agent"
        store.mkdir()
        db = store / "factory.db"
        db.touch()
        (store / "config.yaml").write_text(f"database:\n  path: {db}\n", encoding="utf-8")

        neutral = tmp_path / "neutral"
        neutral.mkdir()
        monkeypatch.chdir(neutral)

        result = _invoke("settings", "set", PROBE_KEY, "from-anywhere")
        assert result.exit_code == 0, result.output
        assert _setting(db) == "from-anywhere"

    def test_account_store_without_config_is_not_a_root(self, monkeypatch, tmp_path):
        """A bare ~/.tg-agent (account store only) must not become an empty DB."""
        (Path(os.environ["HOME"]) / ".tg-agent").mkdir()
        neutral = tmp_path / "neutral"
        neutral.mkdir()
        monkeypatch.chdir(neutral)

        result = _invoke("settings", "set", PROBE_KEY, "x")
        assert result.exit_code != 0
        assert not (neutral / "data").exists()


# --------------------------------------------------------------------------- #
# No root at all: fail clearly, write nothing
# --------------------------------------------------------------------------- #


class TestMissingRootFails:
    def test_fails_with_one_line_cause_and_no_writes(self, monkeypatch, tmp_path):
        proj_a, db_a = _make_project(tmp_path, "proj_a")
        neutral = tmp_path / "neutral"
        neutral.mkdir()
        monkeypatch.chdir(neutral)

        result = _invoke("settings", "set", PROBE_KEY, "x")
        assert result.exit_code != 0
        # One-line cause: names what was missing and how to fix it.
        assert "no tg-agent root" in _message(result)
        assert "TG_AGENT_ROOT" in _message(result)
        # No invented state anywhere: not in the cwd, not in the configured DB.
        assert not (neutral / "data").exists()
        assert _setting(db_a) is None


# --------------------------------------------------------------------------- #
# Unit matrix of the resolver itself
# --------------------------------------------------------------------------- #


class TestResolveCliRoot:
    def test_explicit_config_parent_is_root(self, tmp_path):
        proj, _ = _make_project(tmp_path, "proj")
        assert resolve_cli_root(config=str(proj / "config.yaml")) == proj.resolve()

    def test_explicit_config_into_missing_dir_fails(self, tmp_path):
        with pytest.raises(CliRootNotFoundError, match="missing directory"):
            resolve_cli_root(config=str(tmp_path / "nope" / "config.yaml"))

    def test_explicit_config_naming_no_file_fails(self, tmp_path):
        """#2316: the parent directory alone is not a root — the named file must exist.
        Its own class (#2420): the CLI renders it as `CONFIG_NOT_FOUND`."""
        with pytest.raises(CliConfigNotFoundError, match="does not exist") as excinfo:
            resolve_cli_root(config=str(tmp_path / "config.json"))
        assert isinstance(excinfo.value, CliRootNotFoundError)

    def test_explicit_config_naming_a_directory_fails(self, tmp_path):
        """#2316: a directory is no config file; its parent never becomes the root."""
        with pytest.raises(CliRootNotFoundError, match="is not a file"):
            resolve_cli_root(config=str(tmp_path))

    def test_named_root_must_exist(self, tmp_path):
        with pytest.raises(CliRootNotFoundError, match="does not exist"):
            resolve_cli_root(root=str(tmp_path / "absent"))

    def test_config_beats_root_env(self, monkeypatch, tmp_path):
        proj, _ = _make_project(tmp_path, "proj")
        other = tmp_path / "other"
        other.mkdir()
        monkeypatch.setenv(ROOT_ENV, str(other))
        assert resolve_cli_root(config=str(proj / "config.yaml")) == proj.resolve()

    def test_root_flag_beats_env(self, monkeypatch, tmp_path):
        flag_root = tmp_path / "flag"
        flag_root.mkdir()
        monkeypatch.setenv(ROOT_ENV, str(tmp_path))  # exists too — must still lose
        assert resolve_cli_root(root=str(flag_root)) == flag_root.resolve()

    def test_env_root_used_without_config(self, monkeypatch, tmp_path):
        monkeypatch.setenv(ROOT_ENV, str(tmp_path))
        assert resolve_cli_root() == tmp_path.resolve()

    def test_well_known_root_with_config(self, monkeypatch, tmp_path):
        home = tmp_path / "home"
        store = home / ".tg-agent"
        store.mkdir(parents=True)
        (store / "config.yaml").write_text("database:\n  path: x.db\n", encoding="utf-8")
        monkeypatch.setenv("HOME", str(home))
        monkeypatch.delenv(ROOT_ENV, raising=False)
        assert resolve_cli_root() == store.resolve()

    def test_no_root_anywhere_raises(self, monkeypatch):
        monkeypatch.delenv(ROOT_ENV, raising=False)
        assert not (Path(os.environ["HOME"]) / ".tg-agent").exists()
        with pytest.raises(CliRootNotFoundError, match="no tg-agent root"):
            resolve_cli_root()


# --------------------------------------------------------------------------- #
# A root the process cannot write into: one line, exit 1
# --------------------------------------------------------------------------- #


# The real entry point and startup on a real project directory; the level is
# said here because the body names no token the level heuristic knows.
@pytest.mark.integration
class TestUnusableRootFails:
    def test_read_only_root_fails_with_one_line_and_writes_nothing(self, tmp_path, capsys, monkeypatch):
        """#2351: ``--root`` naming a directory the process cannot write into ended
        in ``PermissionError: [Errno 13] Permission denied: 'data'``."""
        # As in production the log file and ``data/`` belong to the root; the
        # root conftest's shared data directory would leave the root writable.
        monkeypatch.delenv("TG_AGENT_DATA_DIR", raising=False)
        project, _ = _make_project(tmp_path, "proj_ro")
        project.chmod(0o555)
        if os.access(project, os.W_OK):
            project.chmod(0o755)
            pytest.skip("this user writes into a read-only directory (root)")
        try:
            code, escaped = run_cli_main(["--root", str(project), "channel", "list"])
        finally:
            project.chmod(0o755)

        out = capsys.readouterr()
        assert escaped is None, f"the entry point let {escaped!r} escape"
        assert code == 1
        assert out.out == ""
        assert out.err.count("\n") == 1
        assert out.err.startswith(f"Error: cannot set up tg-agent root {project}: ")
        assert "Permission denied" in out.err
        assert not (project / "data").exists()
