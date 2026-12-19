"""Fake-PID-file daemon lifecycle scenarios (#1698, #1714, #2353).

No live Telegram and no real daemons: every scenario builds throwaway
project/store directories in ``tmp_path``, registers fake PID files (PID 123
with a real ``owner.json`` record shaped exactly like the one
``register_current_process`` writes) and mocks the process probes plus
``os.kill``. The production Typer app is driven through ``CliRunner``.
"""

from __future__ import annotations

import json
import logging
import os
import signal
import sys
from contextlib import contextmanager
from pathlib import Path
from unittest.mock import patch

import pytest
from typer.testing import CliRunner

from tg_agent.cli.typer_app import app

runner = CliRunner()

FAKE_PID = 123
FAKE_IDENTITY = "fake-start-identity-123"


def _project(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, *, database_path: str = "data/tg_search.db"
) -> Path:
    """Isolated project directory: own config.yaml, cwd, named root (#1959).

    Since #1959 the CLI never treats the invocation directory as the project:
    tests name the root the same way an operator now does (TG_AGENT_ROOT).
    ``database_path`` is the raw YAML scalar of ``database.path``.
    """
    project = tmp_path / "project"
    project.mkdir()
    monkeypatch.chdir(project)
    monkeypatch.setenv("TG_AGENT_ROOT", str(project))
    (project / "config.yaml").write_text(
        f"database:\n  path: {database_path}\n", encoding="utf-8"
    )
    return project


def _legacy_store(tmp_path: Path, project: Path) -> Path:
    """Legacy plain-path marker (the pre-#1724 world) pointing at its own store."""
    legacy_store = tmp_path / "legacy-store"
    legacy_store.mkdir()
    (project / ".tg-agent-global").write_text(str(legacy_store), encoding="utf-8")
    return legacy_store


def _write_fake_registration(pid_path: Path, *, project_root: Path | None = None) -> Path:
    """PID file + owner.json exactly as register_current_process writes them."""
    pid_path.parent.mkdir(parents=True, exist_ok=True)
    pid_path.write_text(f"{FAKE_PID}\n", encoding="utf-8")
    executable = str(Path(sys.executable).resolve())
    owner = {
        "pid": FAKE_PID,
        "role": "worker",
        "project_root": str((project_root or Path.cwd()).resolve()),
        "store_root": str(pid_path.resolve().parent),
        "executable": executable,
        "executable_observed": executable,
        "started_at": "2026-10-30T00:00:00+00:00",
        "start_identity": FAKE_IDENTITY,
    }
    owner_path = pid_path.with_name(pid_path.name + ".owner.json")
    owner_path.write_text(json.dumps(owner), encoding="utf-8")
    return owner_path


@pytest.fixture
def fake_daemon(monkeypatch: pytest.MonkeyPatch) -> list[tuple[int, int]]:
    """PID 123 is a live managed daemon; every signal is recorded, never sent."""
    from tg_agent.cli import process_control as control

    kills: list[tuple[int, int]] = []
    probes = {"n": 0}

    def alive(pid: int) -> bool:
        # First probe (liveness gate): up. The post-SIGTERM probe: exited.
        probes["n"] += 1
        return probes["n"] == 1

    monkeypatch.setattr(control, "is_process_alive", alive)
    monkeypatch.setattr(control, "is_expected_server_process", lambda pid: pid == FAKE_PID)
    monkeypatch.setattr(control, "process_start_identity", lambda pid: FAKE_IDENTITY)
    monkeypatch.setattr(
        control, "process_executable", lambda pid: str(Path(sys.executable).resolve())
    )
    monkeypatch.setattr(control.os, "kill", lambda pid, sig: kills.append((pid, sig)))
    return kills


# --------------------------------------------------------------------------- #
# #1698 — stop/restart reach a daemon registered at a previous store path
# --------------------------------------------------------------------------- #


def test_stop_terminates_daemon_registered_at_legacy_store(
    tmp_path, monkeypatch, fake_daemon
):
    """#1698 AC2: the pre-marker daemon's PID file moved with an old store;
    `stop` must terminate it instead of reporting "not running"."""
    project = _project(tmp_path, monkeypatch)
    legacy_store = _legacy_store(tmp_path, project)
    legacy_pid = _write_fake_registration(legacy_store / "tg_search.pid")

    result = runner.invoke(app, ["stop"])

    assert result.exit_code == 0, result.output
    assert fake_daemon == [(FAKE_PID, signal.SIGTERM)]
    assert not legacy_pid.exists()


def test_stop_without_daemon_names_every_checked_pid_file(
    tmp_path, monkeypatch, fake_daemon
):
    """A clean down state stays exit 0 and shows which PID files were probed."""
    project = _project(tmp_path, monkeypatch)
    legacy_store = _legacy_store(tmp_path, project)

    result = runner.invoke(app, ["stop"])

    assert result.exit_code == 0, result.output
    assert fake_daemon == []
    assert str(legacy_store / "tg_search.pid") in result.output
    assert "data/tg_search.pid" in result.output


def test_restart_stops_previous_store_daemon_before_starting(
    tmp_path, monkeypatch, fake_daemon
):
    """#1698 AC1: the documented enable → restart flow stops the orphaned
    daemon first, so exactly one worker starts (no SessionLockError cascade)."""
    project = _project(tmp_path, monkeypatch)
    legacy_store = _legacy_store(tmp_path, project)
    legacy_pid = _write_fake_registration(legacy_store / "tg_search.pid")
    started: list[object] = []
    monkeypatch.setattr(
        "tg_agent.runtime.worker.run_worker", lambda cfg: started.append(cfg)
    )

    result = runner.invoke(app, ["restart"])

    assert result.exit_code == 0, result.output
    assert fake_daemon == [(FAKE_PID, signal.SIGTERM)]
    assert not legacy_pid.exists()
    assert started, "restart must start the replacement worker"


# --------------------------------------------------------------------------- #
# #1714 — provenance: a foreign caller is refused, --force is the operator
# escape hatch, status is read-only, a failed restart start phase is loud.
# --------------------------------------------------------------------------- #


def test_stop_from_foreign_project_refuses_and_daemon_survives(
    tmp_path, monkeypatch, fake_daemon
):
    """#1714 AC1: another directory's stop/restart must not kill the daemon;
    the refusal names the owning project (provenance output)."""
    project = _project(tmp_path, monkeypatch)
    owner_project = tmp_path / "owner-project"
    owner_project.mkdir()
    pid_path = _write_fake_registration(
        project / "data" / "tg_search.pid", project_root=owner_project
    )

    result = runner.invoke(app, ["stop"])

    assert result.exit_code == 1
    assert str(owner_project) in result.output
    assert fake_daemon == [], "no signal may reach a foreign-owned daemon"
    assert pid_path.exists()


def test_stop_force_overrides_provenance_refusal(tmp_path, monkeypatch, fake_daemon):
    """#1714 proposal 1: an explicit operator --force overrides the refusal."""
    project = _project(tmp_path, monkeypatch)
    owner_project = tmp_path / "owner-project"
    owner_project.mkdir()
    pid_path = _write_fake_registration(
        project / "data" / "tg_search.pid", project_root=owner_project
    )

    result = runner.invoke(app, ["stop", "--force"])

    assert result.exit_code == 0, result.output
    assert fake_daemon == [(FAKE_PID, signal.SIGTERM)]
    assert not pid_path.exists()


def test_daemon_status_reports_live_daemon_with_provenance(
    tmp_path, monkeypatch, fake_daemon
):
    """#1714 AC2: status tells agents who owns the running daemon, without
    touching it (no signal, exit 0)."""
    project = _project(tmp_path, monkeypatch)
    legacy_store = _legacy_store(tmp_path, project)
    _write_fake_registration(legacy_store / "tg_search.pid")

    result = runner.invoke(app, ["daemon", "status"])

    assert result.exit_code == 0, result.output
    assert "daemon: up" in result.output
    assert str(FAKE_PID) in result.output
    assert str(project) in result.output
    assert str(legacy_store) in result.output
    assert "daemon: down" not in result.output


def test_daemon_status_down_is_exit_zero(tmp_path, monkeypatch, fake_daemon):
    project = _project(tmp_path, monkeypatch)
    _legacy_store(tmp_path, project)

    result = runner.invoke(app, ["daemon", "status"])

    assert result.exit_code == 0, result.output
    assert "daemon: down" in result.output
    assert "data/tg_search.pid" in result.output
    assert str(tmp_path / "legacy-store" / "tg_search.pid") in result.output


def test_restart_failing_start_phase_is_loud(tmp_path, monkeypatch, fake_daemon):
    """#1714 AC3: a restart whose start phase fails must never end silently
    in a zero-daemon state."""
    _project(tmp_path, monkeypatch)

    def failing_start(config_path: str) -> None:
        raise SystemExit(1)

    monkeypatch.setattr(
        "tg_agent.cli.commands.worker.serve_worker", failing_start
    )

    result = runner.invoke(app, ["restart"])

    assert result.exit_code == 1
    assert "no daemon is running" in result.output.lower()
    assert "daemon status" in result.output


def test_worker_start_refuses_while_project_daemon_lives_on_previous_store(
    tmp_path, monkeypatch, fake_daemon, caplog
):
    """#1698 AC3: a bare worker start must not double-spawn next to a live
    daemon still registered on a previous store path (the degraded
    connected_count=0 outcome)."""
    project = _project(tmp_path, monkeypatch)
    legacy_store = _legacy_store(tmp_path, project)
    legacy_pid = legacy_store / "tg_search.pid"
    _write_fake_registration(legacy_pid)
    started: list[object] = []
    monkeypatch.setattr(
        "tg_agent.runtime.worker.run_worker", lambda cfg: started.append(cfg)
    )

    with caplog.at_level("ERROR"):
        result = runner.invoke(app, ["worker"])

    assert result.exit_code == 1
    assert started == [], "a second daemon must not start"
    assert not (project / "data" / "tg_search.pid").exists()
    assert "Refusing to start" in caplog.text
    assert str(legacy_pid) in caplog.text


# --------------------------------------------------------------------------- #
# #2353 — a config.yaml the loader refuses must not take away stop / status
# --------------------------------------------------------------------------- #


def _project_with_refused_config(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """A project whose config.yaml names its own database and an interval the loader refuses.

    The daemon was started on the valid file; the operator then broke it.
    """
    project = tmp_path / "project"
    project.mkdir()
    monkeypatch.chdir(project)
    monkeypatch.setenv("TG_AGENT_ROOT", str(project))
    (project / "config.yaml").write_text(
        "database:\n  path: data/prod.db\nscheduler:\n  collect_interval_minutes: -5\n",
        encoding="utf-8",
    )
    return project


def _refusal_warnings(caplog) -> list[str]:
    return [
        record.getMessage()
        for record in caplog.records
        if record.name == "tg_agent.config" and record.levelno == logging.WARNING
    ]


def test_stop_still_terminates_the_daemon_of_a_refused_config(
    tmp_path, monkeypatch, fake_daemon, caplog
):
    """`stop` needs the root's paths alone: it keeps working, the refusal is
    said as a warning, and the PID file is looked up beside the database the
    file still names — not at the default a bare fallback would use."""
    project = _project_with_refused_config(tmp_path, monkeypatch)
    pid_path = _write_fake_registration(project / "data" / "prod.pid")

    result = runner.invoke(app, ["stop"])

    assert result.exit_code == 0, result.output
    assert fake_daemon == [(FAKE_PID, signal.SIGTERM)]
    assert not pid_path.exists()
    warnings = _refusal_warnings(caplog)
    assert warnings and all("scheduler.collect_interval_minutes = -5" in w for w in warnings)


def test_daemon_status_still_reports_up_with_a_refused_config(
    tmp_path, monkeypatch, fake_daemon, caplog
):
    project = _project_with_refused_config(tmp_path, monkeypatch)
    _write_fake_registration(project / "data" / "prod.pid")

    result = runner.invoke(app, ["daemon", "status"])

    assert result.exit_code == 0, result.output
    assert "daemon: up" in result.output
    assert str(FAKE_PID) in result.output
    assert fake_daemon == [], "status never signals"
    assert any("scheduler.collect_interval_minutes = -5" in w for w in _refusal_warnings(caplog))


def test_daemon_status_still_reports_down_with_a_refused_config(tmp_path, monkeypatch, fake_daemon):
    _project_with_refused_config(tmp_path, monkeypatch)

    result = runner.invoke(app, ["daemon", "status"])

    assert result.exit_code == 0, result.output
    assert "daemon: down" in result.output
    # The PID file was looked up beside the database the file still names.
    assert "data/prod.pid (current store): no PID file" in result.output


def test_restart_stops_the_daemon_then_refuses_to_start_on_a_refused_config(
    tmp_path, monkeypatch, fake_daemon
):
    """The stop half goes on; the worker half refuses: no daemon is left
    running on a broken file, and the failed start is loud (#1714)."""
    project = _project_with_refused_config(tmp_path, monkeypatch)
    pid_path = _write_fake_registration(project / "data" / "prod.pid")
    started: list[object] = []
    monkeypatch.setattr("tg_agent.runtime.worker.run_worker", lambda cfg: started.append(cfg))

    result = runner.invoke(app, ["restart"])

    assert result.exit_code == 1
    assert fake_daemon == [(FAKE_PID, signal.SIGTERM)]
    assert not pid_path.exists()
    assert started == []
    assert "NO daemon is running" in result.output


@pytest.mark.parametrize("command", ["worker", "serve"])
def test_daemon_start_still_refuses_a_refused_config(tmp_path, monkeypatch, fake_daemon, command):
    """`worker` and `serve` load the file strictly: exit 1, nothing registered, no runtime."""
    from tg_agent.config import ConfigError

    project = _project_with_refused_config(tmp_path, monkeypatch)
    started: list[object] = []
    monkeypatch.setattr("tg_agent.runtime.worker.run_worker", lambda cfg: started.append(cfg))

    # The optional web panel is not installed in this venv: `serve` must reach its config.
    with patch("tg_agent.cli.commands.serve._load_web_surface"):
        result = runner.invoke(app, [command])

    assert result.exit_code == 1
    assert isinstance(result.exception, ConfigError)
    assert started == []
    assert not (project / "data" / "prod.pid").exists()


# --------------------------------------------------------------------------- #
# #2351 — a config.yaml that cannot be read or parsed, or a bad TG_PROXY, is
# the same for stop / status: refused for the worker, no obstacle for the operator
# --------------------------------------------------------------------------- #

# (file body, what else is wrong, the PID file the daemon is looked up by, a
# fragment of the refusal). A file that cannot be read or parsed, or that is no
# mapping of sections, names no database path: the default store answers. A bad
# `TG_PROXY` is refused after the file was read: its paths stand.
_UNUSABLE_CONFIG_SHAPES = [
    pytest.param(
        "database:\n  path: data/prod.db\nscheduler: [\n",
        None,
        "data/tg_search.pid",
        "Invalid YAML in config file",
        id="not-yaml",
    ),
    pytest.param("- a\n", None, "data/tg_search.pid", "the file holds one list value", id="not-a-mapping"),
    pytest.param("null\n", None, "data/tg_search.pid", "the file holds one NoneType value", id="says-null"),
    pytest.param(
        "database:\n  path: data/prod.db\n", "unreadable", "data/tg_search.pid", "Cannot read config file",
        id="unreadable",
    ),
    pytest.param(
        "database:\n  path: data/prod.db\n", "proxy", "data/prod.pid", "TG_PROXY: unsupported scheme",
        id="proxy-in-env",
    ),
]


@pytest.fixture(autouse=True)
def _proxy_env_restored():
    """The `.env` a command reads stays in the process environment: drop it after the test."""
    before = os.environ.get("TG_PROXY")
    yield
    if before is None:
        os.environ.pop("TG_PROXY", None)
    else:
        os.environ["TG_PROXY"] = before


@contextmanager
def _project_with_unusable_config(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, body, special):
    """A project whose config.yaml cannot be read or parsed, or whose .env names a bad proxy.

    The daemon was started on the valid file; the operator then broke it. The
    read permission of an unreadable file is given back on the way out.
    """
    project = tmp_path / "project"
    project.mkdir()
    monkeypatch.chdir(project)
    monkeypatch.setenv("TG_AGENT_ROOT", str(project))
    config = project / "config.yaml"
    config.write_text(body, encoding="utf-8")
    try:
        if special == "unreadable":
            config.chmod(0o000)
            if os.access(config, os.R_OK):
                pytest.skip("this user reads a file without read permission (root)")
        elif special == "proxy":
            monkeypatch.delenv("TG_PROXY", raising=False)
            (project / ".env").write_text("TG_PROXY=ftp://203.0.113.7:21\n", encoding="utf-8")
        yield project
    finally:
        if special == "unreadable":
            config.chmod(0o600)


@pytest.mark.parametrize(("body", "special", "pid_file", "phrase"), _UNUSABLE_CONFIG_SHAPES)
def test_stop_still_terminates_the_daemon_of_an_unusable_config(
    tmp_path, monkeypatch, fake_daemon, caplog, body, special, pid_file, phrase
):
    """`stop` needs the root's paths alone (#2353): the daemon is stopped and
    looked up at the store the file still names — the default one when the file
    names none — and the refusal is said as a warning."""
    with _project_with_unusable_config(tmp_path, monkeypatch, body, special) as project:
        pid_path = _write_fake_registration(project / pid_file)

        result = runner.invoke(app, ["stop"])

    assert result.exit_code == 0, result.output
    assert fake_daemon == [(FAKE_PID, signal.SIGTERM)]
    assert not pid_path.exists()
    warnings = _refusal_warnings(caplog)
    assert warnings and all(phrase in w for w in warnings), warnings


@pytest.mark.parametrize(("body", "special", "pid_file", "phrase"), _UNUSABLE_CONFIG_SHAPES)
def test_daemon_status_still_reports_up_with_an_unusable_config(
    tmp_path, monkeypatch, fake_daemon, caplog, body, special, pid_file, phrase
):
    with _project_with_unusable_config(tmp_path, monkeypatch, body, special) as project:
        _write_fake_registration(project / pid_file)

        result = runner.invoke(app, ["daemon", "status"])

    assert result.exit_code == 0, result.output
    assert "daemon: up" in result.output
    assert str(FAKE_PID) in result.output
    assert fake_daemon == [], "status never signals"
    assert any(phrase in w for w in _refusal_warnings(caplog))


@pytest.mark.parametrize(("body", "special", "pid_file", "phrase"), _UNUSABLE_CONFIG_SHAPES)
def test_daemon_status_still_reports_down_with_an_unusable_config(
    tmp_path, monkeypatch, fake_daemon, body, special, pid_file, phrase
):
    with _project_with_unusable_config(tmp_path, monkeypatch, body, special):
        result = runner.invoke(app, ["daemon", "status"])

    assert result.exit_code == 0, result.output
    assert "daemon: down" in result.output
    # The PID file was looked up beside the database the file still names.
    assert f"{pid_file} (current store): no PID file" in result.output


@pytest.mark.parametrize(("body", "special", "pid_file", "phrase"), _UNUSABLE_CONFIG_SHAPES)
def test_restart_stops_the_daemon_then_refuses_to_start_on_an_unusable_config(
    tmp_path, monkeypatch, fake_daemon, body, special, pid_file, phrase
):
    """The stop half goes on; the worker half refuses: no daemon is left
    running on a broken file, and the failed start is loud (#1714)."""
    with _project_with_unusable_config(tmp_path, monkeypatch, body, special) as project:
        pid_path = _write_fake_registration(project / pid_file)
        started: list[object] = []
        monkeypatch.setattr("tg_agent.runtime.worker.run_worker", lambda cfg: started.append(cfg))

        result = runner.invoke(app, ["restart"])

    assert result.exit_code == 1
    assert fake_daemon == [(FAKE_PID, signal.SIGTERM)]
    assert not pid_path.exists()
    assert started == []
    assert "NO daemon is running" in result.output


@pytest.mark.parametrize("command", ["worker", "serve"])
@pytest.mark.parametrize(("body", "special", "pid_file", "phrase"), _UNUSABLE_CONFIG_SHAPES)
def test_daemon_start_still_refuses_an_unusable_config(
    tmp_path, monkeypatch, fake_daemon, caplog, command, body, special, pid_file, phrase
):
    """`worker` and `serve` load the file strictly: exit 1, nothing registered, no runtime."""
    from tg_agent.config import ConfigError

    with _project_with_unusable_config(tmp_path, monkeypatch, body, special) as project:
        started: list[object] = []
        monkeypatch.setattr("tg_agent.runtime.worker.run_worker", lambda cfg: started.append(cfg))

        # The optional web panel is not installed in this venv: `serve` must reach its config.
        with patch("tg_agent.cli.commands.serve._load_web_surface"):
            result = runner.invoke(app, [command])

        assert result.exit_code == 1
        assert isinstance(result.exception, ConfigError)
        assert started == []
        assert not (project / pid_file).exists()


def test_a_refused_proxy_password_stays_out_of_the_control_commands_log(tmp_path, monkeypatch, caplog):
    """#2351 review: `parse_proxy_url` put the whole `TG_PROXY` into its missing-host
    message, and `stop`, `restart` and `daemon status` log that refusal as their
    warning — the proxy's password travelled into app.log. (The `Error:` line
    of the commands that load strictly is pinned over the real entry point, in
    `tests/test_cli_main.py`.)"""
    project = tmp_path / "project"
    project.mkdir()
    monkeypatch.chdir(project)
    monkeypatch.setenv("TG_AGENT_ROOT", str(project))
    (project / "config.yaml").write_text("database:\n  path: data/prod.db\n", encoding="utf-8")
    (project / ".env").write_text("TG_PROXY=http://operator:PLACEHOLDER-SECRET@\n", encoding="utf-8")

    result = runner.invoke(app, ["daemon", "status"])

    assert result.exit_code == 0
    warnings = _refusal_warnings(caplog)
    assert any("TG_PROXY: missing host" in warning for warning in warnings), warnings
    for text in (result.stderr, result.stdout, "\n".join(warnings)):
        assert "PLACEHOLDER-SECRET" not in text
        assert "operator" not in text


# --------------------------------------------------------------------------- #
# #2352 — a database.path no database can be opened at refuses the daemon
# entries before anything is written or stopped
# --------------------------------------------------------------------------- #

_UNUSABLE_DATABASE_PATHS = ['""', "data/store"]  # empty (a private temporary DB), a directory


@pytest.mark.parametrize("database_path", _UNUSABLE_DATABASE_PATHS)
def test_worker_refuses_an_unusable_database_path(tmp_path, monkeypatch, database_path):
    """#2352: `worker` names the configuration error — `Error: config
    database.path …` on stderr, exit 1, nothing on stdout — before the PID
    file is registered and before the worker runtime is loaded."""
    project = _project(tmp_path, monkeypatch, database_path=database_path)
    (project / "data" / "store").mkdir(parents=True)
    started: list[object] = []
    monkeypatch.setattr(
        "tg_agent.runtime.worker.run_worker", lambda cfg: started.append(cfg)
    )

    result = runner.invoke(app, ["worker"])

    assert result.exit_code == 1
    assert result.stdout == ""
    assert "Error: config database.path" in result.stderr
    assert started == [], "no worker may start on a path no database can be opened at"
    assert list(project.glob("data/*.pid")) == []
    assert list((project / "data" / "store").iterdir()) == []


@pytest.mark.parametrize("database_path", _UNUSABLE_DATABASE_PATHS)
def test_restart_refuses_an_unusable_database_path_before_stopping_the_daemon(
    tmp_path, monkeypatch, fake_daemon, database_path
):
    """#2352: a config that cannot start a worker must not take the running
    daemon down with it. `restart` refuses before its stop phase: no signal is
    sent, the PID file stays, and no RESTART FAILED banner claims a stop."""
    project = _project(tmp_path, monkeypatch, database_path=database_path)
    (project / "data" / "store").mkdir(parents=True)
    legacy_store = _legacy_store(tmp_path, project)
    legacy_pid = _write_fake_registration(legacy_store / "tg_search.pid")
    started: list[object] = []
    monkeypatch.setattr(
        "tg_agent.runtime.worker.run_worker", lambda cfg: started.append(cfg)
    )

    result = runner.invoke(app, ["restart"])

    assert result.exit_code == 1
    assert result.stdout == ""
    assert "Error: config database.path" in result.stderr
    assert "RESTART FAILED" not in result.stderr
    assert fake_daemon == [], "the daemon was not stopped for a config that cannot start"
    assert legacy_pid.exists()
    assert started == []
    assert list(project.glob("data/*.pid")) == []
