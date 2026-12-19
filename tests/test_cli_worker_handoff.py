"""CLI collection commands must hand work to a running worker, not compete with it.

`serve` (web plus the embedded worker) owns the Telegram sessions: every account's
``data/telegram_sessions/<phone>.session`` file is opened for the process lifetime.
A CLI process that builds its own ``ClientPool`` opens the very same files — the
path is derived from the phone number alone — and dies with
``sqlite3.OperationalError: database is locked`` inside telethon's
``process_entities``.

The queue that fixes this already exists: ``CollectionService`` writes a PENDING
row when it has no in-process queue, and the worker's ``_db_pull_loop`` picks such
rows up every ``DB_PULL_INTERVAL_SEC`` seconds. These tests pin the CLI to that
path whenever a managed ``serve`` process is live.
"""

from __future__ import annotations

import argparse
import asyncio
import sqlite3
from contextlib import closing
from unittest.mock import AsyncMock, MagicMock, patch

import pydantic.root_model  # noqa: F401
import pytest
import typer

from tg_agent.cli import worker_handoff
from tg_agent.config import AppConfig
from tg_agent.models import Channel, CollectionTaskStatus

pytestmark = pytest.mark.aiosqlite_serial


def _ns(**kwargs) -> argparse.Namespace:
    defaults = {"config": "config.yaml"}
    defaults.update(kwargs)
    return argparse.Namespace(**defaults)


def _ensure_db_open(db):
    """Re-open the CLI database if the command closed it in its ``finally``."""
    if db._connection.db is None:
        asyncio.run(db.initialize())


@pytest.fixture
def channel_cli(cli_db, cli_init_patch):
    with cli_init_patch(
        cli_db,
        "tg_agent.cli.commands.channel.runtime.init_db",
        config=AppConfig(),
    ):
        yield cli_db


@pytest.fixture
def collect_cli(cli_db, cli_init_patch):
    with cli_init_patch(
        cli_db,
        "tg_agent.cli.commands.collect.runtime.init_db",
        config=AppConfig(),
    ):
        yield cli_db


@pytest.fixture
def scheduler_cli(cli_db, cli_init_patch):
    with cli_init_patch(
        cli_db,
        "tg_agent.cli.commands.scheduler.runtime.init_db",
        config=AppConfig(),
    ):
        yield cli_db


def _add_channel(db, channel_id: int, title: str) -> int:
    return asyncio.run(db.add_channel(Channel(channel_id=channel_id, title=title)))


def _load_unpatched_worker_handoff():
    """Load a fresh worker_handoff module.

    The autouse ``no_running_server`` fixture (tests/conftest.py) pins
    ``serve_is_running`` to False in the real module for every test; these
    unit tests need the real function, so load the file under a private name
    (same pattern as tests/test_conftest_xdist.py).
    """
    import importlib.util
    from pathlib import Path

    path = Path(worker_handoff.__file__)
    spec = importlib.util.spec_from_file_location("worker_handoff_fresh", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_serve_is_running_accepts_worker_daemon(monkeypatch):
    """The worker-only daemon (worker/restart cmdline) is a valid hand-off target."""
    fresh = _load_unpatched_worker_handoff()

    config = AppConfig()
    monkeypatch.setattr(fresh, "read_pid", lambda path: 4242)
    monkeypatch.setattr(fresh, "is_expected_server_process", lambda pid: True)
    monkeypatch.setattr(
        "tg_agent.cli.process_control._process_command",
        lambda pid: "/usr/bin/python -m tg_agent.main restart",
    )
    assert fresh.serve_is_running(config) is True


def test_serve_is_running_accepts_serve_with_embedded_worker(monkeypatch):
    fresh = _load_unpatched_worker_handoff()

    config = AppConfig()
    monkeypatch.setattr(fresh, "read_pid", lambda path: 4242)
    monkeypatch.setattr(fresh, "is_expected_server_process", lambda pid: True)
    monkeypatch.setattr(
        "tg_agent.cli.process_control._process_command",
        lambda pid: "/usr/bin/python -m tg_agent.main serve",
    )
    assert fresh.serve_is_running(config) is True


def test_serve_is_running_rejects_serve_no_worker(monkeypatch):
    """`serve --no-worker` embeds no worker — not a hand-off target (black hole)."""
    fresh = _load_unpatched_worker_handoff()

    config = AppConfig()
    monkeypatch.setattr(fresh, "read_pid", lambda path: 4242)
    monkeypatch.setattr(fresh, "is_expected_server_process", lambda pid: True)
    monkeypatch.setattr(
        "tg_agent.cli.process_control._process_command",
        lambda pid: "/usr/bin/python -m tg_agent.main serve --no-worker",
    )
    assert fresh.serve_is_running(config) is False


def test_collect_hands_off_to_worker_when_serve_is_running(channel_cli, capsys):
    """With `serve` alive the CLI must enqueue instead of opening its own pool.

    This is the regression: the direct path opens the session files `serve`
    already holds, which is what produced `database is locked` in production.
    """
    db = channel_cli
    pk = _add_channel(db, 5001, "HandOff")

    init_pool = AsyncMock()
    with (
        patch("tg_agent.cli.commands.channel.worker_handoff.serve_is_running", return_value=True),
        patch("tg_agent.cli.commands.channel.runtime.init_pool", init_pool),
    ):
        from tg_agent.cli.commands.channel import run

        run(_ns(channel_action="collect", identifier=str(pk), full=False, wait=False))

    init_pool.assert_not_awaited()

    _ensure_db_open(db)
    tasks = asyncio.run(db.get_collection_tasks(limit=5))
    assert [t.channel_id for t in tasks] == [5001]
    assert tasks[0].status == CollectionTaskStatus.PENDING

    assert "очередь" in capsys.readouterr().out.lower()


def test_collect_runs_directly_when_serve_is_not_running(channel_cli, capsys):
    """Without a live server the CLI keeps collecting in-process as before."""
    db = channel_cli
    pk = _add_channel(db, 5002, "DirectRun")

    pool = AsyncMock()
    pool.clients = {"+70001112233": MagicMock()}
    pool.disconnect_all = AsyncMock()

    async def fake_init_pool(config, db_arg, **_kwargs):
        from tg_shared.auth import TelegramAuth

        return TelegramAuth(0, ""), pool

    with (
        patch("tg_agent.cli.commands.channel.worker_handoff.serve_is_running", return_value=False),
        patch("tg_agent.cli.commands.channel.runtime.init_pool", side_effect=fake_init_pool),
        patch("tg_agent.cli.commands.channel.Collector") as collector_cls,
    ):
        collector_cls.return_value.collect_single_channel = AsyncMock(return_value=7)
        from tg_agent.cli.commands.channel import run

        run(_ns(channel_action="collect", identifier=str(pk), full=False, wait=False))

    assert "Collected 7 messages" in capsys.readouterr().out

    _ensure_db_open(db)
    tasks = asyncio.run(db.get_collection_tasks(limit=1))
    assert tasks[0].status == CollectionTaskStatus.COMPLETED
    assert tasks[0].messages_collected == 7


def test_handoff_reports_already_active_task(channel_cli, capsys):
    """A duplicate hand-off must say so rather than silently creating nothing.

    ``create_collection_task_if_not_active`` is race-safe and returns ``None``
    when an active task exists; the CLI has to surface that distinction.
    """
    db = channel_cli
    pk = _add_channel(db, 5004, "Duplicate")

    with (
        patch("tg_agent.cli.commands.channel.worker_handoff.serve_is_running", return_value=True),
        patch("tg_agent.cli.commands.channel.runtime.init_pool", AsyncMock()),
    ):
        from tg_agent.cli.commands.channel import run

        args = dict(channel_action="collect", identifier=str(pk), full=False, wait=False)
        run(_ns(**args))
        capsys.readouterr()
        _ensure_db_open(db)
        run(_ns(**args))

    assert "уже" in capsys.readouterr().out.lower()

    _ensure_db_open(db)
    tasks = asyncio.run(db.get_collection_tasks(limit=5))
    assert len(tasks) == 1


def _collect_duplicate_while_running(db, pk, *, finish):
    """Run a second `collect --wait` on an active task, then finish that task (#2305).

    The first pass creates a PENDING row. *finish* is applied by a second coroutine
    once the waiting pass has polled at least once, so the duplicate sees
    ``already_active`` and then the task's real terminal state.
    """
    from tg_agent.cli.commands.channel import collect_impl

    async def scenario():
        task = (await db.get_collection_tasks(limit=1))[0]

        async def finish_soon():
            await asyncio.sleep(0.05)
            await finish(task.id)

        helper = asyncio.create_task(finish_soon())
        try:
            await collect_impl("config.yaml", identifier=str(pk), full=False, wait=True)
        finally:
            await helper

    with patch("tg_agent.cli.commands.channel._HANDOFF_POLL_INTERVAL_SEC", 0.02):
        asyncio.run(scenario())


def test_handoff_wait_reports_cancellation_of_the_running_task(channel_cli, capsys):
    """A duplicate `--wait` must report the task it did not create (#2305).

    Before the fix it printed "already queued" and exited 0 while the task it
    never observed could still be cancelled by the operator.
    """
    db = channel_cli
    pk = _add_channel(db, 5010, "DuplicateWaitCancel")

    with (
        patch("tg_agent.cli.commands.channel.worker_handoff.serve_is_running", return_value=True),
        patch("tg_agent.cli.commands.channel.runtime.init_pool", AsyncMock()),
    ):
        from tg_agent.cli.commands.channel import run

        run(_ns(channel_action="collect", identifier=str(pk), full=False, wait=False))
        capsys.readouterr()
        _ensure_db_open(db)

        async def cancel(task_id: int) -> None:
            await db.update_collection_task(task_id, CollectionTaskStatus.CANCELLED)

        with pytest.raises(typer.Exit) as excinfo:
            _collect_duplicate_while_running(db, pk, finish=cancel)

    assert excinfo.value.exit_code == 1
    stderr = capsys.readouterr().err
    assert "отменена" in stderr

    _ensure_db_open(db)
    tasks = asyncio.run(db.get_collection_tasks(limit=5))
    assert len(tasks) == 1, "a duplicate must not create a second task"


def test_handoff_wait_reports_completion_of_the_running_task(channel_cli, capsys):
    """The same duplicate reports success once the original task completes (#2305)."""
    db = channel_cli
    pk = _add_channel(db, 5011, "DuplicateWaitDone")

    with (
        patch("tg_agent.cli.commands.channel.worker_handoff.serve_is_running", return_value=True),
        patch("tg_agent.cli.commands.channel.runtime.init_pool", AsyncMock()),
    ):
        from tg_agent.cli.commands.channel import run

        run(_ns(channel_action="collect", identifier=str(pk), full=False, wait=False))
        capsys.readouterr()
        _ensure_db_open(db)

        async def complete(task_id: int) -> None:
            await db.update_collection_task(task_id, CollectionTaskStatus.COMPLETED, messages_collected=12)

        _collect_duplicate_while_running(db, pk, finish=complete)

    out = capsys.readouterr().out
    assert "Собрано 12 сообщений" in out

    _ensure_db_open(db)
    tasks = asyncio.run(db.get_collection_tasks(limit=5))
    assert len(tasks) == 1


@pytest.mark.parametrize("status", ["completed", "cancelled"])
def test_duplicate_wait_keeps_id_across_completion(channel_cli, capsys, status):
    from tg_agent.cli.commands.channel import _handoff_collect_to_worker

    db = channel_cli
    pk = _add_channel(db, 5012, "Turnover")
    original = asyncio.run(db.repos.tasks.create_collection_task_if_not_active(5012, "Turnover"))

    def finish_after_dedup(message):
        print(message)
        if "новая задача не создана" in message:
            # The duplicate is known. Commit worker changes before the CLI continues.
            with closing(sqlite3.connect(db._db_path)) as worker, worker:
                worker.execute(
                    "UPDATE collection_tasks SET status=?, messages_collected=17 WHERE id=?", (status, original)
                )
                if status == "cancelled":
                    worker.execute("INSERT INTO collection_tasks(channel_id) VALUES (5012)")

    with (
        patch("tg_agent.cli.commands.channel.print", finish_after_dedup),
        patch("tg_agent.cli.commands.channel._HANDOFF_WAIT_TIMEOUT_SEC", 0),
    ):
        handoff = _handoff_collect_to_worker(db, identifier=str(pk), full=False, wait=True)
        if status == "completed":
            asyncio.run(handoff)
            assert "Собрано 17 сообщений" in capsys.readouterr().out
        else:
            with pytest.raises(typer.Exit) as exc:
                asyncio.run(handoff)
            assert exc.value.exit_code == 1
            assert f"Задача #{original} отменена" in capsys.readouterr().err


def test_worker_picks_up_a_cli_enqueued_task(channel_cli):
    """Close the loop: the row the CLI writes is one the worker actually ingests.

    Guards against a hand-off that merely inserts a row the pull loop filters out
    (wrong task_type, wrong status), which would strand the task forever.
    """
    db = channel_cli
    pk = _add_channel(db, 5005, "PulledByWorker")

    with (
        patch("tg_agent.cli.commands.channel.worker_handoff.serve_is_running", return_value=True),
        patch("tg_agent.cli.commands.channel.runtime.init_pool", AsyncMock()),
    ):
        from tg_agent.cli.commands.channel import run

        run(_ns(channel_action="collect", identifier=str(pk), full=False, wait=False))

    _ensure_db_open(db)
    pending = asyncio.run(db.get_pending_channel_tasks())
    assert [t.channel_id for t in pending] == [5005]


# ---------------------------------------------------------------------------
# `collect --channel-id` and `scheduler start` (#1569) — same rule, three commands
# ---------------------------------------------------------------------------


def test_collect_channel_id_hands_off_to_worker_when_serve_is_running(collect_cli, capsys):
    """`collect --channel-id` must enqueue instead of opening its own pool.

    Before #1569 this command always collected in-process — a second consumer
    of the daemon's flood-wait budget with no queue guards at all.
    """
    db = collect_cli
    _add_channel(db, 5006, "CollectHandOff")

    init_pool = AsyncMock()
    with (
        patch("tg_agent.cli.commands.collect.worker_handoff.serve_is_running", return_value=True),
        patch("tg_agent.cli.commands.collect.runtime.init_pool", init_pool),
    ):
        from tg_agent.cli.commands.collect import collect_impl

        asyncio.run(collect_impl("config.yaml", channel_id=5006, full=False))

    init_pool.assert_not_awaited()
    assert "очередь" in capsys.readouterr().out.lower()

    _ensure_db_open(db)
    tasks = asyncio.run(db.get_collection_tasks(limit=5))
    assert [t.channel_id for t in tasks] == [5006]
    assert tasks[0].status == CollectionTaskStatus.PENDING


def test_collect_channel_id_still_refuses_filtered_channel(collect_cli, capsys):
    """The pre-#1569 is_filtered refusal survives the hand-off."""
    db = collect_cli
    pk = _add_channel(db, 5007, "FilteredChan")
    asyncio.run(db.set_channel_filtered(pk, True))

    init_pool = AsyncMock()
    with (
        patch("tg_agent.cli.commands.collect.worker_handoff.serve_is_running", return_value=True),
        patch("tg_agent.cli.commands.collect.runtime.init_pool", init_pool),
    ):
        from tg_agent.cli.commands.collect import collect_impl

        with pytest.raises(typer.Exit) as excinfo:
            asyncio.run(collect_impl("config.yaml", channel_id=5007, full=False))
        assert excinfo.value.exit_code == 1

    init_pool.assert_not_awaited()
    assert "filtered" in capsys.readouterr().err
    _ensure_db_open(db)
    assert asyncio.run(db.get_collection_tasks(limit=5)) == []


def test_collect_channel_id_unknown_channel(collect_cli, capsys):
    with (
        patch("tg_agent.cli.commands.collect.worker_handoff.serve_is_running", return_value=True),
        patch("tg_agent.cli.commands.collect.runtime.init_pool", AsyncMock()),
    ):
        from tg_agent.cli.commands.collect import collect_impl

        with pytest.raises(typer.Exit) as excinfo:
            asyncio.run(collect_impl("config.yaml", channel_id=999999, full=False))
        assert excinfo.value.exit_code == 1

    assert "not found in DB" in capsys.readouterr().err


def test_collect_channel_id_accepts_the_marked_id(collect_cli, capsys):
    """#2358: ``collect --channel-id -100<bare>`` names the row stored bare; it
    used to answer "not found in DB". The task is queued for the stored id."""
    db = collect_cli
    _add_channel(db, 1001900189, "MarkedCollect")

    init_pool = AsyncMock()
    with (
        patch("tg_agent.cli.commands.collect.worker_handoff.serve_is_running", return_value=True),
        patch("tg_agent.cli.commands.collect.runtime.init_pool", init_pool),
    ):
        from tg_agent.cli.commands.collect import collect_impl

        asyncio.run(collect_impl("config.yaml", channel_id=-1001001900189, full=False))

    init_pool.assert_not_awaited()
    captured = capsys.readouterr()
    assert "очередь" in captured.out.lower()
    assert captured.err == ""

    _ensure_db_open(db)
    tasks = asyncio.run(db.get_collection_tasks(limit=5))
    assert [t.channel_id for t in tasks] == [1001900189]


def test_collect_enqueue_all_hands_off_when_serve_is_running(collect_cli, capsys):
    """Bare `collect` (enqueue-all) must not open a pool against a live daemon.

    The pool on that path was only read for resolve backoff — which a freshly
    built CLI pool always reports as zero — so the hand-off needs no pool at
    all (#1569 review).
    """
    db = collect_cli
    _add_channel(db, 6001, "Bulk1")
    _add_channel(db, 6002, "Bulk2")

    init_pool = AsyncMock()
    with (
        patch("tg_agent.cli.commands.collect.worker_handoff.serve_is_running", return_value=True),
        patch("tg_agent.cli.commands.collect.runtime.init_pool", init_pool),
    ):
        from tg_agent.cli.commands.collect import collect_impl

        asyncio.run(collect_impl("config.yaml", channel_id=None, full=False))

    init_pool.assert_not_awaited()
    assert "The running worker executes them" in capsys.readouterr().out

    _ensure_db_open(db)
    pending = asyncio.run(db.get_pending_channel_tasks())
    assert {t.channel_id for t in pending} == {6001, 6002}


def test_scheduler_start_enqueues_reconcile(scheduler_cli, capsys):
    """`scheduler start` must not spawn a foreground pool+SchedulerManager.

    It writes ``scheduler_autostart=1`` and enqueues ``scheduler.reconcile`` —
    the live path the web routes and `scheduler stop` already use (#1569).
    """
    db = scheduler_cli
    init_pool = AsyncMock()
    with patch("tg_agent.cli.commands.scheduler.runtime.init_pool", init_pool):
        from tg_agent.cli.commands.scheduler import start_impl

        asyncio.run(start_impl("config.yaml"))

    init_pool.assert_not_awaited()
    assert "autostart enabled" in capsys.readouterr().out.lower()

    _ensure_db_open(db)
    assert asyncio.run(db.get_setting("scheduler_autostart")) == "1"
    commands = asyncio.run(db.repos.telegram_commands.list_commands(limit=5))
    assert [c.command_type for c in commands] == ["scheduler.reconcile"]
