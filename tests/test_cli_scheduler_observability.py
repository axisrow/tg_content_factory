"""CLI observability for the live worker (#1570).

Two blind spots fixed:

1. ``scheduler status`` only described configuration — it now renders the same
   ``runtime_snapshots`` the web side uses (worker_heartbeat, scheduler_status,
   scheduler_jobs, collection_queue_status), so it shows what the running
   worker actually does instead of what will happen on the next restart.
2. Raw ``settings set`` of keys the worker mutates at runtime wrote the DB row
   only; the live pause gate / scheduler intervals kept the old state. The set
   now also enqueues the corresponding telegram command (collection.pause/
   resume, scheduler.reconcile) — the same channel the web routes use.

The ``settings set`` half of the #2353 report lives here too: the DB settings
the runtime reads as ``== "1"`` are stored in that spelling alone.

Tests are fake-first: snapshots are seeded directly into the DB, no worker.
"""

from __future__ import annotations

import logging
import re
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch

import pytest
import typer
from typer.testing import CliRunner

import tg_agent.cli.typer_commands  # noqa: F401  (attaches commands to ``app``)
from tg_agent.cli.commands.scheduler import status_impl
from tg_agent.cli.commands.settings import set_impl
from tg_agent.cli.main import main
from tg_agent.cli.typer_app import app
from tg_agent.config import AppConfig
from tg_agent.database import Database
from tg_agent.models import (
    RuntimeSnapshot,
    TelegramCommandStatus,
)

pytestmark = pytest.mark.aiosqlite_serial

runner = CliRunner()

_SECRET = "test-session-encryption-key"


@contextmanager
def _patched_init_db(db_path: str):
    async def fake_init_db(config_path: str):
        db = Database(db_path, session_encryption_secret=_SECRET)
        await db.initialize()
        return AppConfig(), db

    with patch("tg_agent.cli.runtime.init_db", side_effect=fake_init_db):
        yield


async def _open(db_path: str) -> Database:
    db = Database(db_path, session_encryption_secret=_SECRET)
    await db.initialize()
    return db


async def _seed_snapshots(db: Database) -> None:
    """Fake the four snapshots a live worker publishes (worker.py:_publish_snapshots)."""
    now = datetime.now(timezone.utc)
    upsert = db.repos.runtime_snapshots.upsert_snapshot
    await upsert(
        RuntimeSnapshot(
            snapshot_type="worker_heartbeat",
            payload={"status": "alive", "timestamp": now.isoformat()},
            updated_at=now,
        )
    )
    await upsert(
        RuntimeSnapshot(
            snapshot_type="scheduler_status",
            payload={"is_running": True, "interval_minutes": 45},
        )
    )
    await upsert(
        RuntimeSnapshot(
            snapshot_type="scheduler_jobs",
            payload={
                "jobs": [
                    {"job_id": "collect_all", "next_run": "2026-10-17T12:00:00+00:00"},
                    {"job_id": "warm_all_dialogs", "next_run": None},
                ]
            },
        )
    )
    await upsert(
        RuntimeSnapshot(
            snapshot_type="collection_queue_status",
            payload={
                "paused": True,
                "running_count": 1,
                "target_worker_count": 2,
                "current_task_id": 7,
            },
        )
    )


# ---------------------------------------------------------------------------
# scheduler status reads runtime_snapshots
# ---------------------------------------------------------------------------


async def test_status_shows_live_worker_state(tmp_path, capsys):
    db_path = str(tmp_path / "impl.db")
    seed_db = await _open(db_path)
    try:
        await _seed_snapshots(seed_db)
    finally:
        await seed_db.close()

    with _patched_init_db(db_path):
        await status_impl("config.yaml")

    out = capsys.readouterr().out
    assert "Worker: alive" in out
    assert "Running: yes" in out
    assert "Interval: 45 min" in out
    assert "paused=yes" in out
    assert "running=1/2" in out
    assert "collect_all: next run 2026-10-17T12:00:00+00:00" in out
    # Job without a next run must not fabricate a timestamp.
    assert "warm_all_dialogs: next run n/a" in out


async def test_status_without_worker_reports_down(tmp_path, capsys):
    db_path = str(tmp_path / "impl.db")

    with _patched_init_db(db_path):
        await status_impl("config.yaml")

    out = capsys.readouterr().out
    assert "Worker: down" in out
    assert "live state unavailable" in out
    # The config block is still the fallback when no worker publishes.
    assert "Scheduler config:" in out
    assert "Running:" not in out


async def test_status_stale_heartbeat_reports_down(tmp_path, capsys):
    db_path = str(tmp_path / "impl.db")
    seed_db = await _open(db_path)
    try:
        stale = datetime.now(timezone.utc) - timedelta(seconds=300)
        await seed_db.repos.runtime_snapshots.upsert_snapshot(
            RuntimeSnapshot(
                snapshot_type="worker_heartbeat",
                payload={"status": "alive"},
                updated_at=stale,
            )
        )
    finally:
        await seed_db.close()

    with _patched_init_db(db_path):
        await status_impl("config.yaml")

    out = capsys.readouterr().out
    assert "Worker: down (stale heartbeat" in out
    # Age is 300s + the time between seeding and the read — exact digits jitter.
    assert re.search(r"last \d+s ago", out)
    assert "Running:" not in out


# ---------------------------------------------------------------------------
# settings set of runtime-mutated keys reaches the worker
# ---------------------------------------------------------------------------

# (key, raw value, expected command, expected canonical value)
RUNTIME_KEYS = [
    ("collection_queue_paused", "1", "collection.pause", "1"),
    ("collection_queue_paused", "true", "collection.pause", "1"),
    ("collection_queue_paused", "yes", "collection.pause", "1"),
    ("collection_queue_paused", "0", "collection.resume", "0"),
    ("collection_queue_paused", "false", "collection.resume", "0"),
    ("collection_queue_paused", "no", "collection.resume", "0"),
    ("collection_queue_paused", "off", "collection.resume", "0"),
    ("collection_queue_paused", " TRUE ", "collection.pause", "1"),
    ("collect_interval_minutes", "45", "scheduler.reconcile", "45"),
    ("collect_interval_minutes", "1", "scheduler.reconcile", "1"),
    ("collect_interval_minutes", "1440", "scheduler.reconcile", "1440"),
    ("warm_dialogs_interval_minutes", "60", "scheduler.reconcile", "60"),
    ("scheduler_autostart", "1", "scheduler.reconcile", "1"),
    ("scheduler_autostart", "true", "scheduler.reconcile", "1"),
    ("scheduler_autostart", "on", "scheduler.reconcile", "1"),
    ("scheduler_autostart", "false", "scheduler.reconcile", "0"),
    ("scheduler_autostart", "off", "scheduler.reconcile", "0"),
    ("scheduler_job_disabled:collect_all", "1", "scheduler.reconcile", "1"),
    ("scheduler_job_disabled:collect_all", "true", "scheduler.reconcile", "1"),
]


@pytest.mark.parametrize(("key", "value", "command", "canonical"), RUNTIME_KEYS)
async def test_settings_set_runtime_key_enqueues_command(
    tmp_path, capsys, key, value, command, canonical
):
    db_path = str(tmp_path / "impl.db")
    with _patched_init_db(db_path):
        await set_impl("config.yaml", key=key, value=value)

    assert "enqueued" in capsys.readouterr().out

    verify = await _open(db_path)
    try:
        assert await verify.get_setting(key) == canonical
        commands = await verify.repos.telegram_commands.list_commands(
            command_type=command, limit=10
        )
        assert commands, f"settings set {key} must enqueue {command} for the running worker"
        assert all(c.status == TelegramCommandStatus.PENDING for c in commands)
        assert all(c.requested_by == "cli:settings.set" for c in commands)
    finally:
        await verify.close()


async def test_settings_set_plain_key_writes_row_only(tmp_path, capsys):
    db_path = str(tmp_path / "impl.db")
    with _patched_init_db(db_path):
        await set_impl("config.yaml", key="some_ui_pref", value="bar")

    out = capsys.readouterr().out
    assert out.strip() == "Set some_ui_pref = bar"

    verify = await _open(db_path)
    try:
        assert await verify.get_setting("some_ui_pref") == "bar"
        commands = await verify.repos.telegram_commands.list_commands(limit=100)
        assert commands == [], "plain keys must not enqueue worker commands"
    finally:
        await verify.close()


# ---------------------------------------------------------------------------
# settings set refuses a value the runtime cannot honor
# ---------------------------------------------------------------------------

BOOLEAN_RUNTIME_KEYS = [
    "collection_queue_paused",
    "scheduler_autostart",
    "scheduler_job_disabled:collect_all",
    # The switches beyond the pause gate and the scheduler (#2353): the worker
    # reads each as ``== "1"``.
    "auto_delete_filtered",
    "auto_delete_on_collect",
    "translation_auto_on_collect",
    "agent_dev_mode_enabled",
]

# Outside the recognized true/false spellings. Read as ``false``, ``ture`` lifted
# the pause and enqueued ``collection.resume`` with exit 0 (#2050).
UNRECOGNIZED_BOOLEANS = ["ture", "flase", "2", "", "  ", "y", "n", "paused", "true!"]

INTERVAL_KEYS = ["collect_interval_minutes", "warm_dialogs_interval_minutes"]

# The documented range is 1–1440 minutes. A raw 0 was stored as-is and the worker
# scheduled the pass every second (#2051).
OUT_OF_RANGE_INTERVALS = ["0", "-5", "1441", "abc", "1.5", ""]


async def _seed_setting(db_path: str, key: str, value: str) -> None:
    seed = await _open(db_path)
    try:
        await seed.set_setting(key, value)
    finally:
        await seed.close()


async def _assert_set_refused(db_path: str, capsys, key: str, value: str, previous: str) -> None:
    """The refusal exits 1 and leaves the stored value and the command queue as they were."""
    with _patched_init_db(db_path), pytest.raises(typer.Exit) as excinfo:
        await set_impl("config.yaml", key=key, value=value)

    assert excinfo.value.exit_code == 1
    captured = capsys.readouterr()
    assert captured.out == ""  # the refusal goes to stderr — stdout stays clean for results
    assert f"Invalid value {value!r} for {key}" in captured.err
    assert "Nothing saved" in captured.err

    verify = await _open(db_path)
    try:
        assert await verify.get_setting(key) == previous
        commands = await verify.repos.telegram_commands.list_commands(limit=100)
        assert commands == []
    finally:
        await verify.close()


@pytest.mark.parametrize("key", BOOLEAN_RUNTIME_KEYS)
@pytest.mark.parametrize("value", UNRECOGNIZED_BOOLEANS)
async def test_settings_set_boolean_key_refuses_unrecognized_value(tmp_path, capsys, key, value):
    db_path = str(tmp_path / "impl.db")
    await _seed_setting(db_path, key, "1")

    await _assert_set_refused(db_path, capsys, key, value, "1")


@pytest.mark.parametrize("key", INTERVAL_KEYS)
@pytest.mark.parametrize("value", OUT_OF_RANGE_INTERVALS)
async def test_settings_set_interval_key_refuses_value_outside_range(tmp_path, capsys, key, value):
    db_path = str(tmp_path / "impl.db")
    await _seed_setting(db_path, key, "10")

    await _assert_set_refused(db_path, capsys, key, value, "10")


# ---------------------------------------------------------------------------
# settings set of a switch the worker reads off the DB at its next pass
# ---------------------------------------------------------------------------

# ``settings set auto_delete_filtered true`` stored the spelling it was given, exit
# 0; ``settings get`` showed ``true`` and the reader compared with ``"1"`` — the
# setting never took effect (#2353). These are read off the DB by the next pass or
# run, so no reconcile is enqueued for them.
PLAIN_BOOLEAN_KEYS = [
    ("auto_delete_filtered", "true", "1"),
    ("auto_delete_filtered", "YES", "1"),
    ("auto_delete_filtered", "on", "1"),
    ("auto_delete_filtered", "false", "0"),
    ("auto_delete_on_collect", "yes", "1"),
    ("auto_delete_on_collect", "no", "0"),
    ("auto_delete_on_collect", "OFF", "0"),
    ("translation_auto_on_collect", "on", "1"),
    ("translation_auto_on_collect", "0", "0"),
    ("agent_dev_mode_enabled", "TRUE", "1"),
    ("agent_dev_mode_enabled", "off", "0"),
]


@pytest.mark.parametrize(("key", "value", "canonical"), PLAIN_BOOLEAN_KEYS)
async def test_settings_set_plain_boolean_key_stores_the_runtime_spelling(
    tmp_path, capsys, key, value, canonical
):
    db_path = str(tmp_path / "impl.db")
    with _patched_init_db(db_path):
        await set_impl("config.yaml", key=key, value=value)

    assert capsys.readouterr().out.strip() == f"Set {key} = {canonical}"

    verify = await _open(db_path)
    try:
        assert await verify.get_setting(key) == canonical
        commands = await verify.repos.telegram_commands.list_commands(limit=100)
        assert commands == [], "a DB-read switch enqueues nothing for the worker"
    finally:
        await verify.close()


# ---------------------------------------------------------------------------
# config.yaml the loader does not know, and one it refuses (#2353)
# ---------------------------------------------------------------------------


def _config_project(tmp_path: Path, body: str) -> Path:
    """A project root whose ``config.yaml`` is *body*."""
    project = tmp_path / "config-project"
    project.mkdir()
    (project / "config.yaml").write_text(body, encoding="utf-8")
    return project


def _config_warnings(caplog) -> list[str]:
    """The WARNING records the config loader logged, formatted."""
    return [
        record.getMessage()
        for record in caplog.records
        if record.name == "tg_agent.config" and record.levelno == logging.WARNING
    ]


def test_status_keeps_loading_and_names_a_mistyped_config_key(tmp_path, caplog, monkeypatch):
    """The #2353 steps, root A: the typo'd key is still not applied — and no longer
    dropped without a word. The command keeps its exit 0."""
    # An empty DB at the configured path: the status read needs no fixture seeds.
    monkeypatch.setenv("TGCF_DISABLE_TEST_DB_FALLBACK", "1")
    project = _config_project(tmp_path, "scheduler:\n  colect_interval_minutes: 5\n")
    caplog.set_level("WARNING")

    result = runner.invoke(app, ["--root", str(project), "scheduler", "status"])

    assert result.exit_code == 0, result.output
    assert "Interval: 60 min" in result.output
    warnings = _config_warnings(caplog)
    assert len(warnings) == 1, warnings
    assert str((project / "config.yaml").resolve()) in warnings[0]
    assert "scheduler.colect_interval_minutes" in warnings[0]


@pytest.mark.parametrize("interval", ["-5", "0"])
def test_status_refuses_a_config_interval_below_one_minute(tmp_path, capsys, interval):
    """The #2353 steps, root B: ``Interval: -5 min`` with exit 0, then a pass every
    minute. The configuration error is one ``Error:`` line, exit 1, no traceback."""
    project = _config_project(
        tmp_path, f"scheduler:\n  collect_interval_minutes: {interval}\n"
    )

    with patch("sys.argv", ["tg-agent", "--root", str(project), "scheduler", "status"]):
        with pytest.raises(SystemExit) as excinfo:
            main()

    assert excinfo.value.code == 1
    captured = capsys.readouterr()
    assert captured.out == ""
    assert "Error: " in captured.err
    assert str((project / "config.yaml").resolve()) in captured.err
    assert f"scheduler.collect_interval_minutes = {interval}" in captured.err
    assert "Traceback" not in captured.err
    # Refused at the load: no database was opened under the root.
    assert not (project / "data" / "tg_search.db").exists()
