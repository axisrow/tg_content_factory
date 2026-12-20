"""Fail fast on a missing or invalid project configuration (#2420, #2316).

Seven offline reproductions on ``da6439a1``: a missing or empty ``config.yaml``
silently selected the defaults, created the default database, answered an empty
project and exited 0 — a false success for a program, and the next write went
into the wrong database. The contract this suite pins:

* every project-selection source — explicit ``--config``, ``--root``,
  ``TG_AGENT_ROOT`` and the default home project — refuses a missing, empty
  (whitespace-only, comment-only), ``null``, scalar or non-mapping configuration
  with exit 1, one ``Error: [CONFIG_…]: <absolute path>`` line on stderr and
  nothing on stdout; no database, data directory or log is created and a
  mutation command writes nothing;
* a deliberately supplied ``{}`` mapping is valid and opts into the defaults;
* help and version need no configuration and write nothing;
* ``stop`` / ``daemon status`` stay usable on a broken or refused file (the
  decision of PRs #2397/#2417): they are control commands, not project work.

Real processes only: the exit status and the two streams are read from
``python -m tg_agent.main`` subprocesses in isolated temporary roots with an
isolated ``HOME`` — never the host's ``~/.tg-agent``, no Telegram, no host
secret store, and the #1770 fixture database disabled so a missing database is
never answered for.
"""

from __future__ import annotations

import os
import sqlite3
import subprocess
import sys
from pathlib import Path

import pytest

from tg_agent import __version__

SOURCE_ROOT = Path(__file__).resolve().parent.parent

PROBE_KEY = "probe2420.origin"

#: The seven reproductions of #2316 with the identifier each must refuse with.
#: ``(id, argv-prefix builder, config body or None for an absent file, identifier)``.
_REFUSED_CONFIGS = [
    pytest.param("", "CONFIG_EMPTY", id="empty-file"),
    pytest.param("   \n\n   \n", "CONFIG_EMPTY", id="whitespace-only"),
    pytest.param("# just a comment\n# another one\n", "CONFIG_EMPTY", id="comment-only"),
    pytest.param("---\n", "CONFIG_EMPTY", id="document-marker-only"),
    pytest.param("null\n", "CONFIG_INVALID", id="explicit-null"),
    pytest.param("~\n", "CONFIG_INVALID", id="tilde-null"),
    pytest.param("false\n", "CONFIG_INVALID", id="false"),
    pytest.param("0\n", "CONFIG_INVALID", id="zero"),
    pytest.param("- scheduler\n- database\n", "CONFIG_INVALID", id="list"),
    pytest.param("scheduler: [\n", "CONFIG_INVALID", id="malformed-yaml"),
    pytest.param("\t\n", "CONFIG_INVALID", id="malformed-tab-line"),
    pytest.param("42\n", "CONFIG_INVALID", id="scalar-int"),
    pytest.param('"text"\n', "CONFIG_INVALID", id="scalar-string"),
    pytest.param(
        "scheduler:\n  collect_interval_minutes: -5\n", "CONFIG_INVALID", id="invalid-value"
    ),
    pytest.param(
        "database:\n  path: data/x.db\n  cache_size_kb: 0\n", "CONFIG_INVALID", id="invalid-nested-value"
    ),
]


def _run_cli(
    args: list[str], *, cwd: Path, home: Path, env: dict[str, str] | None = None
) -> subprocess.CompletedProcess[str]:
    """``python -m tg_agent.main *args`` in a controlled environment.

    The environment is built from scratch: no inherited ``TG_*`` / ``WEB_*``
    variable, an isolated ``HOME`` (so ``~/.tg-agent`` is the test's own), the
    host secret store off and the #1770 fixture fallback disabled — a missing
    database must never be answered for by the committed seeds.
    """
    environment = {
        "PATH": os.environ.get("PATH", ""),
        "PYTHONPATH": str(SOURCE_ROOT),
        "PYTHONSAFEPATH": "1",
        "HOME": str(home),
        "TG_AGENT_SECRET_STORE": "off",
        "TGCF_DISABLE_TEST_DB_FALLBACK": "1",
        "TG_AGENT_GLOBAL_DIR": str(home / "global-store"),
        "PYTHONDONTWRITEBYTECODE": "1",
    }
    environment.update(env or {})
    return subprocess.run(
        [sys.executable, "-m", "tg_agent.main", *args],
        cwd=cwd,
        env=environment,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=90,
        check=False,
    )


def _snapshot(root: Path) -> set[str]:
    """Every path under *root* (relative), to prove nothing was created or changed."""
    return {str(p.relative_to(root)) for p in root.rglob("*")} | {str(p.relative_to(root)) for p in root.iterdir()}


def _setting(db: Path) -> str | None:
    """The probe value stored in *db*; ``None`` when the row (or the file) is absent."""
    if not db.exists():
        return None
    con = sqlite3.connect(db)
    try:
        try:
            row = con.execute("SELECT value FROM settings WHERE key = ?", (PROBE_KEY,)).fetchone()
        except sqlite3.OperationalError:
            return None
    finally:
        con.close()
    return row[0] if row else None


def _refusal(identifier: str, path: Path) -> str:
    """The refusal line as Click renders it: ``Error: [<identifier>]: <absolute path>``."""
    return f"Error: [{identifier}]: {path}"


@pytest.fixture
def sandbox(tmp_path: Path) -> dict[str, Path]:
    """An isolated home, a neutral invocation directory and a scratch project root."""
    home = tmp_path / "home"
    home.mkdir()
    invoke = tmp_path / "invoke"
    invoke.mkdir()
    return {"home": home, "invoke": invoke, "tmp": tmp_path}


# --------------------------------------------------------------------------- #
# The seven reproductions: every selection source refuses, nothing is created
# --------------------------------------------------------------------------- #


@pytest.mark.integration
class TestEverySelectionSourceRefuses:
    """The issue's table, one parameter per way of naming a project without a config."""

    @pytest.mark.parametrize("command", [("account", "list"), ("channel", "list")])
    def test_explicit_config_naming_no_file(self, sandbox, command):
        """#2316's own steps (pinned by #2390 already): ``--config <missing>``."""
        qa_root = sandbox["tmp"] / "qa-root"
        qa_root.mkdir()
        named = qa_root / "config.json"

        done = _run_cli(["--config", str(named), *command], cwd=sandbox["invoke"], home=sandbox["home"])

        assert done.returncode == 1
        assert done.stdout == ""
        assert "No accounts found" not in done.stdout + done.stderr
        assert "No channels found" not in done.stdout + done.stderr
        assert "Traceback" not in done.stderr
        assert done.stderr.startswith("Error")
        assert "CONFIG_NOT_FOUND" in done.stderr
        assert str(named) in done.stderr
        assert list(qa_root.iterdir()) == []
        assert not (sandbox["invoke"] / "data").exists()

    def test_root_flag_naming_a_directory_without_config(self, sandbox):
        """``--root <existing directory without config.yaml>`` (scenario 3)."""
        bare = sandbox["tmp"] / "bare-root"
        bare.mkdir()

        done = _run_cli(["--root", str(bare), "channel", "list"], cwd=sandbox["invoke"], home=sandbox["home"])

        assert done.returncode == 1
        assert done.stdout == ""
        assert "No channels found" not in done.stdout
        assert "Traceback" not in done.stderr
        assert _refusal("CONFIG_NOT_FOUND", bare / "config.yaml") in done.stderr
        assert list(bare.iterdir()) == []
        assert not (sandbox["invoke"] / "data").exists()

    def test_root_env_naming_a_directory_without_config(self, sandbox):
        """``TG_AGENT_ROOT=<existing directory without config.yaml>`` (scenario 4)."""
        bare = sandbox["tmp"] / "bare-env-root"
        bare.mkdir()

        done = _run_cli(
            ["channel", "list"],
            cwd=sandbox["invoke"],
            home=sandbox["home"],
            env={"TG_AGENT_ROOT": str(bare)},
        )

        assert done.returncode == 1
        assert done.stdout == ""
        assert "No channels found" not in done.stdout
        assert "Traceback" not in done.stderr
        assert _refusal("CONFIG_NOT_FOUND", bare / "config.yaml") in done.stderr
        assert list(bare.iterdir()) == []
        assert not (sandbox["invoke"] / "data").exists()

    def test_home_project_with_an_empty_config(self, sandbox):
        """Empty ``~/.tg-agent/config.yaml``, no root/config flags (scenario 7)."""
        store = sandbox["home"] / ".tg-agent"
        store.mkdir()
        (store / "config.yaml").write_text("", encoding="utf-8")

        done = _run_cli(["channel", "list"], cwd=sandbox["invoke"], home=sandbox["home"])

        assert done.returncode == 1
        assert done.stdout == ""
        assert "No channels found" not in done.stdout
        assert "Traceback" not in done.stderr
        assert _refusal("CONFIG_EMPTY", store / "config.yaml") in done.stderr
        assert [p.name for p in store.iterdir()] == ["config.yaml"]
        assert not (sandbox["invoke"] / "data").exists()

    def test_missing_parent_directory_stays_a_failure(self, sandbox):
        """The pre-existing failure: ``--config`` into a directory that does not exist."""
        named = sandbox["tmp"] / "absent" / "config.yaml"

        done = _run_cli(["--config", str(named), "channel", "list"], cwd=sandbox["invoke"], home=sandbox["home"])

        assert done.returncode == 1
        assert done.stdout == ""
        assert "Traceback" not in done.stderr
        assert done.stderr.startswith("Error")
        assert "missing directory" in done.stderr
        assert not named.parent.exists()
        assert not (sandbox["invoke"] / "data").exists()


# --------------------------------------------------------------------------- #
# An explicit --config that is present but carries nothing usable
# --------------------------------------------------------------------------- #


@pytest.mark.integration
class TestExplicitConfigRefused:
    """Scenarios 5 and 6 and the comment variants: the file is there, the configuration is not."""

    @pytest.mark.parametrize(("body", "identifier"), _REFUSED_CONFIGS)
    def test_refuses_before_anything_is_created(self, sandbox, body, identifier):
        project = sandbox["tmp"] / "project"
        project.mkdir()
        named = project / "custom.yaml"
        named.write_text(body, encoding="utf-8")

        done = _run_cli(
            ["--config", str(named), "channel", "list"], cwd=sandbox["invoke"], home=sandbox["home"]
        )

        assert done.returncode == 1
        assert done.stdout == ""
        assert "No channels found" not in done.stdout + done.stderr
        assert "Traceback" not in done.stderr
        # The identifier and the absolute selected path are both on the one
        # line (#2351's wording puts the verb first for a file it cannot read
        # or parse; the path is named either way).
        assert f"Error: [{identifier}]: " in done.stderr
        assert str(named) in done.stderr
        assert done.stderr.count("\n") == 1
        # Nothing invented in the project, nothing in the invocation directory.
        assert list(project.iterdir()) == [named]
        assert not (sandbox["invoke"] / "data").exists()

    def test_a_mutation_command_writes_nothing(self, sandbox):
        """``settings set`` on an empty config: no database, no write, exit 1."""
        project = sandbox["tmp"] / "project-mut"
        project.mkdir()
        named = project / "config.yaml"
        named.write_text("   \n", encoding="utf-8")

        done = _run_cli(
            ["--config", str(named), "settings", "set", PROBE_KEY, "never"],
            cwd=sandbox["invoke"],
            home=sandbox["home"],
        )

        assert done.returncode == 1
        assert done.stdout == ""
        assert _refusal("CONFIG_EMPTY", named) in done.stderr
        assert list(project.iterdir()) == [named]
        assert _setting(project / "data" / "tg_search.db") is None
        assert not (sandbox["invoke"] / "data").exists()

    def test_refused_config_beside_a_valid_neighbor_never_falls_back(self, sandbox):
        """No fallback to a valid neighboring project: the refusal names the
        config that was selected, and the neighbor's database is untouched."""
        neighbor = sandbox["tmp"] / "neighbor"
        neighbor.mkdir()
        neighbor_db = neighbor / "neighbor.db"
        neighbor_db.touch()
        (neighbor / "config.yaml").write_text(f"database:\n  path: {neighbor_db}\n", encoding="utf-8")
        broken = sandbox["tmp"] / "broken"
        broken.mkdir()
        named = broken / "config.yaml"
        named.write_text("# nothing here\n", encoding="utf-8")

        done = _run_cli(
            ["--config", str(named), "settings", "set", PROBE_KEY, "leak"],
            cwd=neighbor,
            home=sandbox["home"],
        )

        assert done.returncode == 1
        assert _refusal("CONFIG_EMPTY", named) in done.stderr
        assert _setting(neighbor_db) is None
        assert list(broken.iterdir()) == [named]

    def test_a_pre_existing_database_is_not_changed(self, sandbox):
        """A refused invocation leaves a pre-existing database byte-for-byte as it was."""
        project = sandbox["tmp"] / "project-pre"
        project.mkdir()
        named = project / "config.yaml"
        named.write_text("null\n", encoding="utf-8")
        db = project / "existing.db"
        db.touch()
        before = db.read_bytes()

        done = _run_cli(
            ["--config", str(named), "settings", "set", PROBE_KEY, "x"], cwd=sandbox["invoke"], home=sandbox["home"]
        )

        assert done.returncode == 1
        assert _refusal("CONFIG_INVALID", named) in done.stderr
        assert db.read_bytes() == before
        assert sorted(p.name for p in project.iterdir()) == ["config.yaml", "existing.db"]

    def test_a_directory_named_by_config_is_refused(self, sandbox):
        """A directory instead of a file: ``--config <dir>`` is no configuration."""
        outer = sandbox["tmp"] / "outer"
        named = outer / "conf.d"
        named.mkdir(parents=True)

        done = _run_cli(["--config", str(named), "channel", "list"], cwd=sandbox["invoke"], home=sandbox["home"])

        assert done.returncode == 1
        assert done.stdout == ""
        assert "Traceback" not in done.stderr
        assert done.stderr.startswith("Error")
        assert list(outer.iterdir()) == [named]

    def test_an_unreadable_config_is_refused(self, sandbox):
        project = sandbox["tmp"] / "project-Perm"
        project.mkdir()
        named = project / "config.yaml"
        named.write_text("web:\n  port: 8080\n", encoding="utf-8")
        named.chmod(0o000)
        if os.access(named, os.R_OK):
            named.chmod(0o600)
            pytest.skip("this user reads a file without read permission (root)")
        try:
            done = _run_cli(
                ["--config", str(named), "channel", "list"], cwd=sandbox["invoke"], home=sandbox["home"]
            )
        finally:
            named.chmod(0o600)

        assert done.returncode == 1
        assert done.stdout == ""
        assert "Traceback" not in done.stderr
        assert "Error: [CONFIG_INVALID]: Cannot read config file " + str(named) in done.stderr
        assert list(project.iterdir()) == [named]


# --------------------------------------------------------------------------- #
# Positive controls: a valid configuration, the intended database
# --------------------------------------------------------------------------- #


@pytest.mark.integration
class TestValidConfigurationsStillWork:
    def test_explicit_empty_mapping_opts_into_defaults(self, sandbox):
        """A deliberately supplied ``{}`` is valid: the defaults, the default database, exit 0."""
        project = sandbox["tmp"] / "project-empty-map"
        project.mkdir()
        named = project / "config.yaml"
        named.write_text("{}\n", encoding="utf-8")

        done = _run_cli(
            ["--config", str(named), "settings", "set", PROBE_KEY, "opt-in"],
            cwd=sandbox["invoke"],
            home=sandbox["home"],
        )

        assert done.returncode == 0, done.stderr
        assert _setting(project / "data" / "tg_search.db") == "opt-in"
        assert not (sandbox["invoke"] / "data").exists()

    def test_valid_config_with_an_empty_database_answers_empty_with_exit_zero(self, sandbox):
        """Exit 0 with ``No channels found.`` is legitimate — on a valid project."""
        project = sandbox["tmp"] / "project-valid"
        project.mkdir()
        db = project / "empty.db"
        db.touch()
        (project / "config.yaml").write_text(f"database:\n  path: {db}\n", encoding="utf-8")

        done = _run_cli(["--root", str(project), "channel", "list"], cwd=sandbox["invoke"], home=sandbox["home"])

        assert done.returncode == 0, done.stderr
        assert "No channels found" in done.stdout
        assert not (project / "data" / "tg_search.db").exists()

    def test_valid_config_with_seeded_data_answers_with_it(self, sandbox):
        """A seeded database answers with its rows — the intended database is used."""
        project = sandbox["tmp"] / "project-seeded"
        project.mkdir()
        db = project / "seeded.db"
        db.touch()
        (project / "config.yaml").write_text(f"database:\n  path: {db}\n", encoding="utf-8")
        done = _run_cli(
            ["--root", str(project), "settings", "set", PROBE_KEY, "seed"], cwd=sandbox["invoke"], home=sandbox["home"]
        )
        assert done.returncode == 0, done.stderr
        assert _setting(db) == "seed"

        listed = _run_cli(
            ["--root", str(project), "settings", "get", "--key", PROBE_KEY],
            cwd=sandbox["invoke"],
            home=sandbox["home"],
        )
        assert listed.returncode == 0, listed.stderr
        assert "seed" in listed.stdout

    def test_relative_and_absolute_explicit_paths_reach_the_same_project(self, sandbox):
        project = sandbox["tmp"] / "project-paths"
        project.mkdir()
        db = project / "paths.db"
        db.touch()
        (project / "conf").mkdir()
        (project / "conf" / "prod.yaml").write_text(f"database:\n  path: {db}\n", encoding="utf-8")

        relative = _run_cli(
            ["--config", "conf/prod.yaml", "settings", "set", PROBE_KEY, "rel"],
            cwd=project,
            home=sandbox["home"],
        )
        assert relative.returncode == 0, relative.stderr
        assert _setting(db) == "rel"

        absolute = _run_cli(
            ["--config", str(project / "conf" / "prod.yaml"), "settings", "set", PROBE_KEY, "abs"],
            cwd=sandbox["invoke"],
            home=sandbox["home"],
        )
        assert absolute.returncode == 0, absolute.stderr
        assert _setting(db) == "abs"

    def test_root_flag_env_and_home_resolution_and_precedence(self, sandbox):
        """``--root`` beats ``TG_AGENT_ROOT``; the home project answers when neither is given."""
        flag_project = sandbox["tmp"] / "flag-project"
        flag_project.mkdir()
        flag_db = flag_project / "flag.db"
        flag_db.touch()
        (flag_project / "config.yaml").write_text(f"database:\n  path: {flag_db}\n", encoding="utf-8")
        env_project = sandbox["tmp"] / "env-project"
        env_project.mkdir()
        env_db = env_project / "env.db"
        env_db.touch()
        (env_project / "config.yaml").write_text(f"database:\n  path: {env_db}\n", encoding="utf-8")

        both = _run_cli(
            ["--root", str(flag_project), "settings", "set", PROBE_KEY, "flag"],
            cwd=sandbox["invoke"],
            home=sandbox["home"],
            env={"TG_AGENT_ROOT": str(env_project)},
        )
        assert both.returncode == 0, both.stderr
        assert _setting(flag_db) == "flag"
        assert _setting(env_db) is None

        env_only = _run_cli(
            ["settings", "set", PROBE_KEY, "env"],
            cwd=sandbox["invoke"],
            home=sandbox["home"],
            env={"TG_AGENT_ROOT": str(env_project)},
        )
        assert env_only.returncode == 0, env_only.stderr
        assert _setting(env_db) == "env"

        store = sandbox["home"] / ".tg-agent"
        store.mkdir()
        home_db = store / "home.db"
        home_db.touch()
        (store / "config.yaml").write_text(f"database:\n  path: {home_db}\n", encoding="utf-8")
        from_home = _run_cli(["settings", "set", PROBE_KEY, "home"], cwd=sandbox["invoke"], home=sandbox["home"])
        assert from_home.returncode == 0, from_home.stderr
        assert _setting(home_db) == "home"

    def test_an_env_placeholder_in_a_valid_config_is_honoured(self, sandbox):
        """Environment-driven configuration works on a valid project: the
        database the environment names through `${VAR}` is the one written."""
        project = sandbox["tmp"] / "project-env"
        project.mkdir()
        db = project / "env.db"
        db.touch()
        (project / "config.yaml").write_text(
            "database:\n  path: ${PROBE_DB}\n",
            encoding="utf-8",
        )
        done = _run_cli(
            ["--root", str(project), "settings", "set", PROBE_KEY, "via-env"],
            cwd=sandbox["invoke"],
            home=sandbox["home"],
            env={"PROBE_DB": str(db)},
        )
        assert done.returncode == 0, done.stderr
        assert _setting(db) == "via-env"
        # Without the variable the key is dropped and the default database is used.
        unset = _run_cli(
            ["--root", str(project), "settings", "set", PROBE_KEY, "default-db"],
            cwd=sandbox["invoke"],
            home=sandbox["home"],
        )
        assert unset.returncode == 0, unset.stderr
        assert _setting(project / "data" / "tg_search.db") == "default-db"


# --------------------------------------------------------------------------- #
# Help and version need no configuration
# --------------------------------------------------------------------------- #


@pytest.mark.integration
class TestHelpAndVersionNeedNoConfig:
    @pytest.mark.parametrize(
        "argv",
        [
            ["--help"],
            ["--version"],
            ["channel", "--help"],
            ["channel", "list", "--help"],
            ["settings", "--help"],
        ],
    )
    def test_help_and_version_work_without_a_config_and_write_nothing(self, sandbox, argv):
        home = sandbox["home"]
        before = _snapshot(sandbox["tmp"])

        done = _run_cli(argv, cwd=sandbox["invoke"], home=home)

        assert done.returncode == 0, done.stderr
        assert done.stdout.strip() != ""
        if argv == ["--version"]:
            assert done.stdout.strip() == f"tg-agent {__version__}"
        assert "Error" not in done.stderr
        assert not (home / ".tg-agent").exists()
        assert not (sandbox["invoke"] / "data").exists()
        assert _snapshot(sandbox["tmp"]) == before

    def test_help_and_version_work_with_an_empty_home_config(self, sandbox):
        """Even a refused configuration does not take ``--help`` / ``--version`` away."""
        store = sandbox["home"] / ".tg-agent"
        store.mkdir()
        (store / "config.yaml").write_text("", encoding="utf-8")

        for argv in (["--version"], ["channel", "list", "--help"]):
            done = _run_cli(argv, cwd=sandbox["invoke"], home=sandbox["home"])
            assert done.returncode == 0, done.stderr
            assert "Error" not in done.stderr
        assert [p.name for p in store.iterdir()] == ["config.yaml"]


# --------------------------------------------------------------------------- #
# The control commands stay usable on a refused configuration
# --------------------------------------------------------------------------- #


@pytest.mark.integration
class TestControlCommandsStayUsable:
    """The way to stop or inspect a running daemon must not depend on a readable file."""

    def test_invalid_yaml_date_is_refused_without_a_traceback(self, sandbox):
        project = sandbox["tmp"] / "project-invalid-date"
        project.mkdir()
        config = project / "config.yaml"
        config.write_text("web: {host: 2026-02-30}\n", encoding="utf-8")

        result = _run_cli(
            ["--root", str(project), "channel", "list"], cwd=sandbox["invoke"], home=sandbox["home"]
        )

        assert result.returncode == 1
        assert f"Error: [CONFIG_INVALID]: Invalid YAML in config file {config}" in result.stderr
        assert "Traceback" not in result.stderr
        assert "2026-02-30" not in result.stderr

    @pytest.mark.parametrize(
        ("body", "identifier"),
        [
            ("", "CONFIG_EMPTY"),
            ("null\n", "CONFIG_INVALID"),
            ("scheduler: [\n", "CONFIG_INVALID"),
            ("web: {host: 2026-02-30}\n", "CONFIG_INVALID"),
        ],
    )
    def test_stop_and_daemon_status_answer_on_a_refused_config(self, sandbox, body, identifier):
        project = sandbox["tmp"] / "project-ctl"
        project.mkdir()
        (project / "config.yaml").write_text(body, encoding="utf-8")

        stopped = _run_cli(["--root", str(project), "stop"], cwd=sandbox["invoke"], home=sandbox["home"])
        status = _run_cli(["--root", str(project), "daemon", "status"], cwd=sandbox["invoke"], home=sandbox["home"])

        assert stopped.returncode == 0, stopped.stderr
        assert _refusal(identifier, project / "config.yaml") not in stopped.stderr
        assert status.returncode == 0, status.stderr
        assert "daemon: down" in status.stdout
        assert _refusal(identifier, project / "config.yaml") not in status.stderr
