"""Exercise enrollment and two actual CLI workers against one offline gateway.

Both workers and the project CLI run their Telegram requests on the gateway's one
connection through the relay (#1868); ``gateway_process_stub`` answers them. The
account switch of a gateway project is driven through the real CLI of two enrolled
projects (#2242).
"""

import asyncio
import json
import os
import signal
import sqlite3
import subprocess
import sys
import threading
import time
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace

import pytest

from tg_agent.database import Database
from tg_agent.gateway.runtime import configure, endpoint
from tg_agent.models import Account, Channel

# mutmut_skip: every test here spawns real CLI workers as subprocesses; under
# mutation runs the trampoline inside the spawned worker cannot resolve the
# mutmut config (FileNotFoundError on source_paths) — a sandbox artifact, not
# a regression.
pytestmark = [pytest.mark.aiosqlite_serial, pytest.mark.mutmut_skip]
ROOT = Path(__file__).resolve().parents[1]
PHONE = "+10000000000"


async def seed(path, *, account=False, cursor=0, filtered=False):
    db = Database(str(path), session_encryption_secret="worker-test-key")
    await db.initialize()
    try:
        if account:
            await db.add_account(Account(phone=PHONE, session_string="offline-synthetic-session"))
        await db.add_channel(Channel(channel_id=123, title="source", username="source"))
        if cursor:
            await db.execute_write("UPDATE channels SET last_collected_id=? WHERE channel_id=123", (cursor,))
        if filtered:
            await db.repos.channels.set_filtered_bulk([(123, "operator-filter")], origin="human")
        await db.repos.tasks.create_collection_task(123, "source")
    finally:
        await db.close()


def spawn(command, cwd, env, log):
    process = subprocess.Popen(command, cwd=cwd, env=env, stdin=subprocess.DEVNULL, stdout=log, stderr=log)
    threading.Thread(target=process.wait, daemon=True).start()
    return process


def _terminate(processes):
    for process in reversed(processes):
        if process.poll() is None:
            process.send_signal(signal.SIGTERM)
        try:
            process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=5)


def rows(path, sql):
    with closing(sqlite3.connect(path)) as db, db:
        return db.execute(sql).fetchall()


@pytest.fixture
def offline_gateway(tmp_path):
    """A real gateway process on the stub Telegram, and the environment its projects run in."""
    shared = tmp_path / "shared"
    configure(shared, api_id=12345, api_hash="offline-api-hash")
    env = {**os.environ, "TG_AGENT_GLOBAL_DIR": str(shared), "TG_API_ID": "12345",
           "TG_API_HASH": "offline-api-hash", "SESSION_ENCRYPTION_KEY": "worker-test-key",
           "PYTHONPATH": os.pathsep.join([str(ROOT), str(ROOT / "packages/tg_shared/src")])}
    with (tmp_path / "gateway.log").open("wb") as gateway_log:
        gateway = spawn([sys.executable, str(ROOT / "tests/gateway_process_stub.py"), str(shared)], ROOT,
                        env, gateway_log)
        try:
            deadline = time.monotonic() + 30
            while endpoint(shared) is None and time.monotonic() < deadline:
                assert gateway.poll() is None, (tmp_path / "gateway.log").read_text()
                time.sleep(0.1)
            assert endpoint(shared) is not None
            yield SimpleNamespace(shared=shared, env=env, process=gateway)
        finally:
            _terminate([gateway])


def _enroll(tmp_path, env, name, **seed_options):
    """A fresh project root, seeded with ``seed_options`` and attached to the shared
    account (the first project brings its session)."""
    project = tmp_path / name
    project.mkdir()
    (project / "config.yaml").write_text("database:\n  path: project.db\n")
    if seed_options:
        asyncio.run(seed(project / "project.db", **seed_options))
    # #1959: the CLI never takes the project from its cwd — each subprocess names its own root.
    project_env = {**env, "TG_AGENT_ROOT": str(project)}
    enabled = subprocess.run([sys.executable, "-m", "tg_agent.main", "global", "enable", "--account", PHONE],
                             cwd=project, env=project_env, capture_output=True, text=True, timeout=30)
    assert enabled.returncode == 0, enabled.stdout + enabled.stderr
    assert "Project database: project.db" in enabled.stdout
    return project


@pytest.mark.parametrize("filtered_a", [False, True])
def test_two_cli_workers_share_gateway_and_keep_project_databases(tmp_path, offline_gateway, filtered_a):
    env = offline_gateway.env
    shared = offline_gateway.shared
    processes = []
    handles = []
    try:
        projects = []
        for index in range(2):
            project = _enroll(tmp_path, env, f"project-{index}", account=index == 0, cursor=5 if index else 0,
                             filtered=index == 0 and filtered_a)
            log = (project / "worker.log").open("wb")
            handles.append(log)
            worker = spawn([sys.executable, "-m", "tg_agent.main", "worker"], project,
                           {**env, "TG_AGENT_ROOT": str(project)}, log)
            processes.append(worker)
            projects.append((project, worker))
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            expected = [0 if filtered_a else 2, 1]
            expected_cursors = [0 if filtered_a else 7, 7]
            if all(
                rows(project / "project.db", "SELECT COUNT(*) FROM messages") == [(count,)]
                and rows(project / "project.db", "SELECT last_collected_id FROM channels") == [(cursor,)]
                for (project, _), count, cursor in zip(projects, expected, expected_cursors, strict=True)
            ):
                break
            for project, worker in projects:
                assert worker.poll() is None, (project / "worker.log").read_text()[-5000:]
            time.sleep(0.1)
        for index, (project, _) in enumerate(projects):
            message_ids = rows(project / "project.db", "SELECT message_id FROM messages ORDER BY message_id")
            expected = ([(5,), (7,)] if not filtered_a else []) if index == 0 else [(7,)]
            assert message_ids == expected, (
                project / "worker.log").read_text()[-5000:]
            assert rows(project / "project.db", "SELECT last_collected_id FROM channels") == [
                (0 if index == 0 and filtered_a else 7,)]
            assert rows(project / "project.db", "SELECT session_string FROM accounts") == [("",)]
        assert len(json.loads((shared / "test-connections.json").read_text())) == 1
        assert not (shared / "test-unknown.json").exists(), (shared / "test-unknown.json").read_text()
        stopped = subprocess.run([sys.executable, "-m", "tg_agent.main", "stop"], cwd=projects[0][0],
                                 env={**env, "TG_AGENT_ROOT": str(projects[0][0])},
                                 capture_output=True, text=True, timeout=20)
        assert stopped.returncode == 0, stopped.stdout + stopped.stderr
        assert projects[1][1].poll() is None
        assert offline_gateway.process.poll() is None
        delivered = subprocess.run([sys.executable, "-m", "tg_agent.main", "dialogs", "send", "123",
            "project B still sends", "--phone", PHONE, "--yes"], cwd=projects[1][0],
            env={**env, "TG_AGENT_ROOT": str(projects[1][0])},
            capture_output=True, text=True, timeout=30)
        assert delivered.returncode == 0, delivered.stdout + delivered.stderr
        deadline = time.monotonic() + 20
        while not (shared / "test-sent.json").exists() and time.monotonic() < deadline:
            time.sleep(0.1)
        assert json.loads((shared / "test-sent.json").read_text())["text"] == "project B still sends"
    finally:
        _terminate(processes)
        for handle in handles:
            handle.close()


def test_a_projects_toggle_switches_the_shared_account_off_for_that_project_alone(tmp_path, offline_gateway):
    """#2242, the CLI acceptance: two enrolled projects share one account. ``account toggle``
    in one of them switches the account off there alone — the other project and the
    gateway's master switch are untouched — and the master switch still overrides both."""
    transcript = []

    def run(project, *args):
        completed = subprocess.run([sys.executable, "-m", "tg_agent.main", *args], cwd=project,
                                   env={**offline_gateway.env, "TG_AGENT_ROOT": str(project)},
                                   capture_output=True, text=True, timeout=45, check=False)
        transcript.append(f"$ tg-agent {' '.join(args)}   # in {project.name}\n"
                          f"{completed.stdout}{completed.stderr}")
        assert completed.returncode == 0, "".join(transcript)
        return completed

    def listing(project):
        """phone -> (Primary, Active, Premium, Project, Shared) of a project's ``account list``."""
        lines = run(project, "account", "list").stdout.splitlines()
        return {flags[1]: tuple(flags[2:]) for flags in map(str.split, lines[2:])}

    def master():
        """The gateway's own view (``gateway account list``): the master switch alone."""
        return {row["phone"]: row["active"] for row in json.loads(run(first, "gateway", "account", "list")
                                                                  .stdout)["accounts"]}

    first = _enroll(tmp_path, offline_gateway.env, "first", account=True)
    second = _enroll(tmp_path, offline_gateway.env, "second")
    try:
        on = {PHONE: ("Yes", "Yes", "No", "Yes", "Yes")}
        assert listing(first) == listing(second) == on
        assert master() == {PHONE: True}

        switched_off = run(first, "account", "toggle", "1").stdout
        assert switched_off == ("Project account id=1 (" + PHONE
                                + "): project=True -> False, shared=True, active=False\n")
        assert listing(first) == {PHONE: ("Yes", "No", "No", "No", "Yes")}
        assert listing(second) == on
        assert master() == {PHONE: True}

        run(first, "gateway", "account", "disable", "--shared", PHONE)

        assert master() == {PHONE: False}
        assert listing(second) == {PHONE: ("Yes", "No", "No", "Yes", "No")}
        switched_on = run(first, "account", "toggle", "1").stdout
        assert switched_on.splitlines() == [
            "Project account id=1 (" + PHONE + "): project=False -> True, shared=False, active=False",
            "The shared switch (the gateway's master switch) is off: the account is off in every project, "
            "this one included.",
            "tg-agent gateway account enable --shared " + PHONE + " — turns it on in every attached project "
            "whose own switch is on.",
            "For this project alone: switch it off in the other projects first (account toggle there), then "
            "enable the shared switch.",
        ]
        assert listing(first) == {PHONE: ("Yes", "No", "No", "Yes", "No")}

        hint = switched_on.splitlines()[2].partition(" — ")[0]  # the hint is a real command
        run(first, *hint.split()[1:])

        assert listing(first) == listing(second) == on
    finally:
        (tmp_path / "transcript.txt").write_text("\n".join(transcript), encoding="utf-8")
