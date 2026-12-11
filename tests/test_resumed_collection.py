"""A collection a killed process left behind continues from the stored place (#2171).

The owner's live run: `channel collect <id> --full` without a daemon, a channel
of 3013 posts. SIGKILL ten seconds in — 500 messages stored, the channel's
cursor still 0, because it moved only when a pass ended — and the same command
again read the stored 500 a second time, from the top of the history (408 937
of them in the first incident).

Now a pass that notifies for nothing moves the cursor with every stored batch,
so a killed one loses only what it had not flushed; SIGTERM and SIGHUP end the
pass as a stopped one instead of killing the process; and `--full` continues
the first collection a stopped run left unfinished. A pass that notifies is
not checkpointed: what it stored is matched against the rules once, when it
ends, so a process that dies before that leaves the cursor where the pass
began and the next one reads the posts again — their matches are not lost, as
before.

Real collector, CLI, collection queue and SQLite throughout; the killed
process is a real one. Telegram's answers and the bot are test doubles.
"""

from __future__ import annotations

import asyncio
import os
import signal
import sys
import time
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
import typer

from tests.helpers import cli_ns as ns
from tests.helpers import make_mock_message
from tests.test_first_run_notifications import (
    _above,
    _add_rule,
    _ledger,
    _notifying_collector,
    _sent,
    _wait_until,
)
from tests.test_first_run_notifications import _posts as _ruled_posts
from tests.test_gateway_worker_processes import ROOT, spawn
from tests.test_interrupted_pass import (
    _ensure_db_open,
    _no_daemon_patches,
    _posts,
    _seed_channel,
    _stalling_collector,
    _stored_message_ids,
    _wait_task,
)
from tg_agent.cli.commands.common import stop_on_termination
from tg_agent.collection_queue import CollectionQueue
from tg_agent.database import Database
from tg_agent.models import Channel, CollectionTaskStatus
from tg_agent.telegram.collector_message_parse import build_message_from_telethon

_SETTLE_SEC = 10.0
# The issue's run, in numbers: what the killed run stored (two batches), what
# it read and had not flushed, and the whole history.
_STORED = 1000
_HELD = 137
_TOTAL = 1200


class _HeldOpen:
    """Yields ``messages``, then holds the stream open until ``release`` is set.
    ``held`` is set once everything was read — every flush of it is over by
    then."""

    def __init__(self, release: asyncio.Event, messages: list) -> None:
        self.held = asyncio.Event()
        self._release = release
        self._messages = iter(messages)

    def __aiter__(self) -> _HeldOpen:
        return self

    async def __anext__(self):
        message = next(self._messages, None)
        if message is None:
            self.held.set()
            await self._release.wait()
            raise StopAsyncIteration
        return message


async def _cursor(db: Database, channel_id: int) -> int:
    channel = await db.get_channel_by_channel_id(channel_id)
    assert channel is not None
    return channel.last_collected_id


async def _stored_count(db: Database, channel_id: int) -> int:
    cursor = await db.execute("SELECT COUNT(*) AS n FROM messages WHERE channel_id = ?", (channel_id,))
    row = await cursor.fetchone()
    assert row is not None
    return row["n"]


async def _wait_for_stored(db: Database, channel_id: int, count: int) -> None:
    deadline = asyncio.get_running_loop().time() + _SETTLE_SEC
    while await _stored_count(db, channel_id) < count:
        stored = await _stored_count(db, channel_id)
        assert asyncio.get_running_loop().time() < deadline, f"the pass stored {stored} messages, never {count}"
        await asyncio.sleep(0.01)


async def _left_by_a_stopped_run(
    db: Database, channel_id: int, last_run: CollectionTaskStatus, *, collected: bool = False
) -> int:
    """What a ``--full`` run leaves without ending, with the cursor its checkpoints
    moved (#2171): the channel's boundary, the posts it stored, and a task row in
    ``last_run`` — one a killed process never ended, or one that ended short.
    ``collected`` stores a post dated after the boundary: the channel's first
    collection is over. Returns the channel's primary key."""
    pk = await db.add_channel(Channel(channel_id=channel_id, title="Stopped"))
    await db.repos.channels.set_channel_archive_until(channel_id, datetime.now(timezone.utc) - timedelta(hours=2))
    await db.insert_messages_batch(
        [build_message_from_telethon(make_mock_message(i), channel_id) for i in range(1, _STORED + 1)]
    )
    if collected:
        fresh = make_mock_message(_STORED + 1, date=datetime.now(timezone.utc) - timedelta(hours=1))
        await db.insert_messages_batch([build_message_from_telethon(fresh, channel_id)])
    await db.update_channel_last_id(channel_id, _STORED + 1 if collected else _STORED)
    task_id = await db.create_collection_task(channel_id, "Stopped")
    await db.update_collection_task(task_id, last_run)
    return pk


# === the cursor follows the stored batches of a pass that notifies for nothing ===


@pytest.mark.anyio
@pytest.mark.parametrize("pass_kind", ["first-run", "resumed-archive"])
async def test_the_cursor_sits_past_the_stored_batches_while_the_pass_is_still_reading(db, monkeypatch, pass_kind):
    """The state a SIGKILL finds. Two batches are stored and the stream is still
    reading: the channel's cursor already sits past both — in a first run, and
    in a plain pass that continues a first collection an earlier run left (its
    stream found archive, so it notifies for nothing though a rule and a bot
    exist)."""
    monkeypatch.setattr("tg_agent.telegram.collector_mixins.stream.MESSAGE_FLUSH_BATCH_SIZE", 100)
    channel_id = -100501
    await _seed_channel(db, channel_id)
    await _add_rule(db)
    if pass_kind == "resumed-archive":
        await db.repos.channels.set_channel_archive_until(channel_id, datetime.now(timezone.utc) - timedelta(hours=1))
        await db.update_channel_last_id(channel_id, 10)
    channel = await db.get_channel_by_channel_id(channel_id)
    assert channel is not None
    release = asyncio.Event()
    stream = _HeldOpen(release, _ruled_posts(11, 210))
    collector, _pool, bot, _requests = _notifying_collector(db, lambda min_id: stream, stream_timeout=0)

    reading = asyncio.create_task(collector.collect_single_channel(channel, force=True))
    # Not "until the rows are stored": the cursor is written after them.
    await stream.held.wait()

    assert not reading.done()
    assert await _cursor(db, channel_id) == 210
    assert _sent(bot) == []

    release.set()
    assert await reading == 200


@pytest.mark.anyio
async def test_a_pass_that_notifies_keeps_the_cursor_until_it_ends(db, monkeypatch):
    """The limit the issue names. An incremental pass is matched against the
    rules once, when it ends, so its cursor moves then and not before: a process
    that dies mid-pass leaves the cursor where the pass began, and the next one
    reads the posts again — their matches reach the bot, as before."""
    monkeypatch.setattr("tg_agent.telegram.collector_mixins.stream.MESSAGE_FLUSH_BATCH_SIZE", 100)
    await _seed_channel(db, -100502)
    await db.update_channel_last_id(-100502, 10)
    await _add_rule(db)
    channel = await db.get_channel_by_channel_id(-100502)
    assert channel is not None
    release = asyncio.Event()
    history = _ruled_posts(11, 210)
    collector, _pool, _first, _requests = _notifying_collector(
        db, lambda min_id: _HeldOpen(release, [m for m in history if m.id > min_id]), stream_timeout=0
    )

    async def _no_finally(**_kwargs) -> None:
        raise RuntimeError("the process died")

    monkeypatch.setattr(collector, "_finalize_collection_pass", _no_finally)
    dying = asyncio.create_task(collector.collect_single_channel(channel, force=True))
    await _wait_for_stored(db, -100502, 100)

    assert await _cursor(db, -100502) == 10
    assert _sent(_first) == []

    release.set()
    with pytest.raises(RuntimeError, match="the process died"):
        await dying

    # The next process reads what the dead one stored a second time, and the
    # bot hears of every match in it.
    collector, _pool, bot, requests = _notifying_collector(db, _above(history), stream_timeout=0)

    assert await collector.collect_single_channel(channel, force=True) == 200
    assert requests == [10]
    assert _sent(bot) and await _ledger(db, -100502) == list(range(11, 211))


@pytest.mark.anyio
async def test_a_tasks_pass_keeps_the_cursor_until_the_pass_ends(tmp_path, monkeypatch):
    """The daemon's side is not checkpointed. A task's count is started over
    after a worker that died because its next pass reads the batches again
    (#2017), so a task's pass moves the cursor when it ends — as before."""
    monkeypatch.setattr("tg_agent.telegram.collector_mixins.stream.MESSAGE_FLUSH_BATCH_SIZE", 100)
    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    queue: CollectionQueue | None = None
    release = asyncio.Event()
    try:
        stored = await _seed_channel(db, -100509)
        history = _ruled_posts(1, 200)
        collector, _pool, _bot, _requests = _notifying_collector(
            db, lambda min_id: _HeldOpen(release, [m for m in history if m.id > min_id]), stream_timeout=0
        )
        queue = CollectionQueue(collector, db)
        task_id = await queue.enqueue(stored, force=True)
        assert task_id is not None

        await _wait_for_stored(db, -100509, 200)
        assert await _cursor(db, -100509) == 0

        release.set()
        task = await _wait_task(db, task_id, settled=False)

        assert task.status == CollectionTaskStatus.COMPLETED
        assert task.messages_collected == 200
        assert await _cursor(db, -100509) == 200
    finally:
        if queue is not None:
            await queue.shutdown()
        await db.close()


# === `channel collect --full` continues a first collection a stopped run left ===


@pytest.fixture
def channel_cli(cli_db, cli_init_patch):
    with cli_init_patch(cli_db, "tg_agent.cli.commands.channel.runtime.init_db"):
        yield cli_db


def _collect_without_daemon(db: Database, pk: int, *, full: bool, history: list) -> tuple[list[int], AsyncMock]:
    """`channel collect` on the channel in this process: the ``min_id`` of its
    stream request — where the pass started — and the bot."""
    collector, pool, bot, requests = _notifying_collector(db, _above(history), stream_timeout=0)
    patch_pool, patch_collector = _no_daemon_patches("tg_agent.cli.commands.channel", collector, pool)
    with patch_pool, patch_collector:
        from tg_agent.cli.commands.channel import run

        run(ns(config="config.yaml", channel_action="collect", identifier=str(pk), full=full, wait=False))
    return requests, bot


@pytest.mark.parametrize(
    "last_run", [CollectionTaskStatus.RUNNING, CollectionTaskStatus.FAILED], ids=["killed", "ended-short"]
)
def test_full_continues_the_first_collection_a_stopped_run_left(channel_cli, capsys, last_run):
    """The issue's own run, after it: 1000 posts stored, the cursor at 1000, a
    task that never completed. The same command again reads the other 200 —
    and a post published since the first run began — from the stored place,
    silently, up to now: not the 1000 that are stored, and not stopping where
    the channel's boundary sits."""
    db = channel_cli
    pk = asyncio.run(_left_by_a_stopped_run(db, -100503, last_run))
    asyncio.run(_add_rule(db))
    since_the_first_run = _ruled_posts(_TOTAL + 1, _TOTAL + 1, date=datetime.now(timezone.utc) - timedelta(hours=1))

    requests, bot = _collect_without_daemon(
        db, pk, full=True, history=_ruled_posts(_STORED + 1, _TOTAL) + since_the_first_run
    )

    assert requests == [_STORED]
    assert capsys.readouterr().out == (
        "Task #1 did not complete: continuing the channel's first collection from message 1000\n"
        f"Collected {_TOTAL - _STORED + 1} messages from channel -100503\n"
    )
    _ensure_db_open(db)
    assert asyncio.run(_stored_message_ids(db, -100503)) == list(range(1, _TOTAL + 2))
    assert asyncio.run(_cursor(db, -100503)) == _TOTAL + 1
    assert _sent(bot) == []
    task = asyncio.run(db.get_collection_tasks(limit=1))[0]
    assert task.status == CollectionTaskStatus.COMPLETED
    assert task.messages_collected == _TOTAL - _STORED + 1


def test_a_plain_rerun_reads_on_from_the_stored_cursor(channel_cli, capsys):
    """Without the flag the rerun is an ordinary pass: it starts at the stored
    cursor and reads the archive that is left silently — whatever became of the
    earlier run. It is never turned into a full one."""
    db = channel_cli
    pk = asyncio.run(_left_by_a_stopped_run(db, -100511, CollectionTaskStatus.RUNNING))
    asyncio.run(_add_rule(db))

    requests, bot = _collect_without_daemon(db, pk, full=False, history=_ruled_posts(_STORED + 1, _TOTAL))

    assert requests == [_STORED]
    assert capsys.readouterr().out == f"Collected {_TOTAL - _STORED} messages from channel -100511\n"
    assert _sent(bot) == []


def test_full_that_saved_nothing_is_rerun_as_it_was(channel_cli, capsys):
    """The stopped run stored nothing and moved no cursor: `--full` is a full
    read again, to the top of the history — not a read up to the moment of the
    rerun."""
    db = channel_cli
    pk = asyncio.run(db.add_channel(Channel(channel_id=-100510, title="Stopped At Once")))
    began = datetime.now(timezone.utc) - timedelta(hours=2)
    asyncio.run(db.repos.channels.set_channel_archive_until(-100510, began))
    stopped = asyncio.run(db.create_collection_task(-100510, "Stopped At Once"))
    asyncio.run(db.update_collection_task(stopped, CollectionTaskStatus.FAILED))
    # Posted after any mark the rerun could take: only a read to the top gets it.
    later = _ruled_posts(101, 101, date=datetime.now(timezone.utc) + timedelta(hours=1))

    requests, _bot = _collect_without_daemon(db, pk, full=True, history=_ruled_posts(1, 100) + later)

    assert requests == [0]
    assert capsys.readouterr().out == "Collected 101 messages from channel -100510\n"


@pytest.mark.parametrize("backfill_cut", [False, True], ids=["latest-completed", "backfill-cut-afterwards"])
def test_full_reads_from_the_top_once_a_run_of_the_channel_completed(channel_cli, capsys, backfill_cut):
    """A `--full` run is still a full one once a run of the channel completed.
    The window after a first collection that stopped at its boundary stays open
    until a post dated after it is stored: a `--full` backfill cut in that
    window leaves the channel's latest row not completed — and is a backfill
    still. The rerun reads the whole history again, as it always did; it does
    not turn into a continuation of a first collection that is over."""
    db = channel_cli
    pk = asyncio.run(_left_by_a_stopped_run(db, -100504, CollectionTaskStatus.COMPLETED))
    if backfill_cut:
        cut = asyncio.run(db.create_collection_task(-100504, "Cut backfill"))
        asyncio.run(db.update_collection_task(cut, CollectionTaskStatus.FAILED))

    requests, _bot = _collect_without_daemon(db, pk, full=True, history=_ruled_posts(1, _TOTAL))

    assert requests == [0]
    assert capsys.readouterr().out == f"Collected {_TOTAL} messages from channel -100504\n"


async def _later_tasks(db: Database, count: int) -> None:
    """What a bulk collect leaves: a task row per channel, newer than everything before."""
    for n in range(count):
        await db.create_collection_task(-100900 - n, "Other channel")


def test_full_still_finds_the_stopped_run_under_later_tasks_of_other_channels(channel_cli, capsys):
    """The stopped run's row is the channel's own: sixty later rows of other
    channels do not push it out of sight."""
    db = channel_cli
    pk = asyncio.run(_left_by_a_stopped_run(db, -100513, CollectionTaskStatus.RUNNING))
    asyncio.run(_later_tasks(db, 60))

    requests, _bot = _collect_without_daemon(db, pk, full=True, history=_ruled_posts(_STORED + 1, _TOTAL))

    assert requests == [_STORED]
    assert "continuing the channel's first collection from message 1000" in capsys.readouterr().out


def test_full_reads_from_the_top_on_a_collected_channel_whatever_became_of_its_last_run(channel_cli, capsys):
    """The channel's first collection is over — a post dated after its boundary
    is stored. Its last run failed or was killed: `--full` is the operator's
    backfill and reads from the top all the same."""
    db = channel_cli
    pk = asyncio.run(_left_by_a_stopped_run(db, -100505, CollectionTaskStatus.RUNNING, collected=True))

    requests, _bot = _collect_without_daemon(db, pk, full=True, history=_ruled_posts(1, _TOTAL))

    assert requests == [0]
    assert capsys.readouterr().out == f"Collected {_TOTAL} messages from channel -100505\n"


# === SIGTERM and SIGHUP end the pass instead of the process ===


_FLUSHED = 500
_KEPT = 30  # what the pass holds in its batch when the signal comes


class _Signalled:
    """The channel's history; this process is sent ``sig`` once ``at`` posts
    were read, and the stream ends after ``total``."""

    def __init__(self, sig: int, *, at: int, total: int) -> None:
        self._sig = sig
        self._at = at
        self._total = total
        self._read = 0

    def __aiter__(self) -> _Signalled:
        return self

    async def __anext__(self):
        if self._read == self._at:
            os.kill(os.getpid(), self._sig)
        if self._read == self._total:
            raise StopAsyncIteration
        self._read += 1
        return make_mock_message(self._read)


@contextmanager
def _signal_net(sig: int):
    """Until the command installs its own handler, the signal would end this
    very process: a no-op handler of the test's own sits under it."""
    previous = signal.getsignal(sig)
    signal.signal(sig, lambda *_args: None)
    try:
        yield
    finally:
        signal.signal(sig, previous)


def _signalled_history(sig: int) -> _Signalled:
    # The signal comes 20 posts after the first batch was flushed; the pass
    # notices it at the next tenth and holds 30 posts in its batch.
    return _Signalled(sig, at=_FLUSHED + 20, total=_FLUSHED + 60)


@pytest.fixture
def one_shot_cli(cli_db, cli_init_patch):
    """Both one-shot collects without a daemon, on one store."""
    with cli_init_patch(
        cli_db,
        "tg_agent.cli.commands.channel.runtime.init_db",
        "tg_agent.cli.commands.collect.runtime.init_db",
    ):
        yield cli_db


def _run_one_shot(command: str, channel_id: int) -> None:
    """`channel collect <id> --full` or `collect --channel-id <id> --full`, in this process."""
    if command == "channel":
        from tg_agent.cli.commands.channel import run

        run(ns(config="config.yaml", channel_action="collect", identifier=str(channel_id), full=True, wait=False))
    else:
        from tg_agent.cli.commands.collect import collect_impl

        asyncio.run(collect_impl("config.yaml", channel_id=channel_id, full=True))


@pytest.mark.parametrize("command", ["channel", "collect"])
@pytest.mark.parametrize("sig", [signal.SIGTERM, signal.SIGHUP], ids=["SIGTERM", "SIGHUP"])
def test_a_collect_stopped_by_a_signal_ends_with_what_it_read_saved(one_shot_cli, capsys, sig, command):
    """A signal in the middle of a `--full` pass: the batch it held is flushed,
    the cursor sits past it, and the exit code — and `channel collect`'s task —
    say the read stopped."""
    db = one_shot_cli
    channel_id = -100506
    asyncio.run(db.add_channel(Channel(channel_id=channel_id, title="Signalled")))
    collector, pool, _requests = _stalling_collector(db, lambda min_id: _signalled_history(sig))
    patch_pool, patch_collector = _no_daemon_patches(f"tg_agent.cli.commands.{command}", collector, pool)

    with _signal_net(sig), patch_pool, patch_collector:
        with pytest.raises(typer.Exit) as excinfo:
            _run_one_shot(command, channel_id)
        assert excinfo.value.exit_code == 1

    captured = capsys.readouterr()
    assert "Collected" not in captured.out
    assert captured.err == (
        f"Channel {channel_id} was not read to the end: stopped by SIGTERM/SIGHUP after "
        f"{_FLUSHED + _KEPT} message(s) were saved; rerun it without --full to continue from the saved place\n"
    )
    _ensure_db_open(db)
    assert asyncio.run(_stored_message_ids(db, channel_id)) == list(range(1, _FLUSHED + _KEPT + 1))
    assert asyncio.run(_cursor(db, channel_id)) == _FLUSHED + _KEPT
    if command == "channel":
        task = asyncio.run(db.get_collection_tasks(limit=1))[0]
        assert (task.status, task.messages_collected) == (CollectionTaskStatus.FAILED, _FLUSHED + _KEPT)
        assert task.error is not None and "stopped by SIGTERM/SIGHUP" in task.error
    pool.disconnect_all.assert_awaited_once()


@pytest.mark.parametrize("command", ["channel", "collect"])
def test_a_one_shot_collect_with_a_waiting_request_is_not_read(one_shot_cli, capsys, command):
    """(#2187) The live queue gates a chat whose join request still waits for an admin
    before every pass; a one-shot collect without a daemon runs the same gate itself —
    the chat is not read, and the exit says why."""
    db = one_shot_cli
    channel_id = -100506
    asyncio.run(db.add_channel(Channel(channel_id=channel_id, title="Waiting")))
    pool = MagicMock()
    pool.clients = {"+7001": object()}
    pool.disconnect_all = AsyncMock()
    patch_pool, patch_collector = _no_daemon_patches(
        f"tg_agent.cli.commands.{command}", MagicMock(), pool
    )

    with patch_pool, patch_collector, patch(
        f"tg_agent.cli.commands.{command}.follow_join_request", new=AsyncMock(return_value="waiting")
    ) as gate:
        with pytest.raises(typer.Exit) as excinfo:
            _run_one_shot(command, channel_id)
    assert excinfo.value.exit_code == 1

    captured = capsys.readouterr()
    assert "ждёт одобрения администратора" in captured.err
    gate.assert_awaited_once()


def test_a_loop_without_signal_handlers_collects_as_before(one_shot_cli, monkeypatch, capsys):
    """Windows' event loop installs no signal handler, and removes none.
    Nothing stops a pass there: the collect ends as it always did, not in the
    loop's NotImplementedError once the pass is over."""
    def _unsupported(self, *_args, **_kwargs):
        raise NotImplementedError

    probe = asyncio.new_event_loop()
    monkeypatch.setattr(type(probe), "add_signal_handler", _unsupported)
    monkeypatch.setattr(type(probe), "remove_signal_handler", _unsupported)
    probe.close()
    db = one_shot_cli
    for channel_id in (-100514, -100515):
        asyncio.run(db.add_channel(Channel(channel_id=channel_id, title="No Handlers")))
    collector, pool, _requests = _stalling_collector(db, _above(_posts(1, 200)), idle_timeout_sec=0)
    by_channel, _p1 = _no_daemon_patches("tg_agent.cli.commands.channel", collector, pool)
    by_id, _p2 = _no_daemon_patches("tg_agent.cli.commands.collect", collector, pool)

    with by_channel, by_id:
        _run_one_shot("channel", -100514)
        _run_one_shot("collect", -100515)

    out = capsys.readouterr().out
    assert "Collected 200 messages from channel -100514" in out
    assert "Collected 200 messages from channel -100515" in out


@pytest.mark.anyio
async def test_the_first_signal_restores_the_default_effect_of_the_other_one():
    """Once SIGTERM stopped the pass, a second signal keeps its default effect
    — SIGHUP too: none of the command's handlers is left in the loop."""
    with _signal_net(signal.SIGTERM):
        with stop_on_termination() as stop:
            os.kill(os.getpid(), signal.SIGTERM)
            await _wait_until(stop.is_set)

            assert signal.getsignal(signal.SIGTERM) == signal.SIG_DFL
            assert signal.getsignal(signal.SIGHUP) == signal.SIG_DFL
        assert callable(signal.getsignal(signal.SIGTERM))  # the test's own net is back


# === the issue's run: a real process, SIGKILL, the same command again ===


_STUB = Path(__file__).with_name("killed_collect_stub.py")
_KILLED = -100600


def _child_env(tmp_path: Path) -> dict[str, str]:
    """The killed run's environment: this checkout's code, and a data directory
    of its own — never the one a daemon of this machine writes to."""
    return {
        **os.environ,
        "PYTHONPATH": os.pathsep.join((str(ROOT), str(ROOT / "packages/tg_shared/src"))),
        "PYTHONDONTWRITEBYTECODE": "1",
        "TG_AGENT_DATA_DIR": str(tmp_path / "killed-run-data"),
    }


def _wait_until_held(held: Path, child, log: Path) -> None:
    deadline = time.monotonic() + 60
    while not held.exists():
        assert child.poll() is None, log.read_text()[-3000:]
        assert time.monotonic() < deadline, "the run never stored its batches\n" + log.read_text()[-3000:]
        time.sleep(0.05)


@pytest.mark.mutmut_skip
@pytest.mark.parametrize("full", [True, False], ids=["full", "incremental"])
def test_a_killed_full_collect_is_continued_from_the_stored_place(channel_cli, tmp_path, capsys, full):
    """`channel collect --full` runs in a process of its own, stores two
    batches and reads 137 posts it has not flushed. SIGKILL. The same command
    again — with the flag and without — asks for the posts above the stored
    1000 only, and the store ends with the whole history, each post once."""
    db = channel_cli
    pk = asyncio.run(db.add_channel(Channel(channel_id=_KILLED, title="Killed")))
    held = tmp_path / "held"
    log = tmp_path / "killed-run.log"
    with log.open("wb") as handle:
        child = spawn(
            [sys.executable, str(_STUB), db._db_path, str(held), str(_STORED), str(_HELD)],
            ROOT,
            _child_env(tmp_path),
            handle,
        )
    try:
        _wait_until_held(held, child, log)
        child.kill()  # SIGKILL: the ``finally`` of the pass never runs
        child.wait(timeout=10)
    finally:
        if child.poll() is None:
            child.kill()
            child.wait(timeout=10)

    assert child.returncode == -signal.SIGKILL
    # What the killed run left: its two batches. The 137 it only read are not among them.
    assert asyncio.run(_stored_message_ids(db, _KILLED)) == list(range(1, _STORED + 1))

    requests, _bot = _collect_without_daemon(db, pk, full=full, history=_posts(_STORED + 1, _TOTAL))

    assert requests == [_STORED]
    out = capsys.readouterr().out
    assert out.endswith(f"Collected {_TOTAL - _STORED} messages from channel {_KILLED}\n")
    assert ("Task #1 did not complete: continuing the channel's first collection from message 1000\n" in out) is full
    _ensure_db_open(db)
    stored = asyncio.run(_stored_message_ids(db, _KILLED))
    assert stored == list(range(1, _TOTAL + 1))
    assert asyncio.run(_cursor(db, _KILLED)) == _TOTAL


# === `--full` where no collect of the channel left a task row ===


def test_full_reads_from_the_top_where_no_collect_left_a_task(channel_cli, capsys):
    """`collect --channel-id` keeps no task row. The first collection it left
    unfinished is not known as one: `--full` reads from the top, as it always
    did — it is continued without the flag."""
    db = channel_cli
    pk = asyncio.run(db.add_channel(Channel(channel_id=-100516, title="No Task Row")))
    began = datetime.now(timezone.utc) - timedelta(hours=2)
    asyncio.run(db.repos.channels.set_channel_archive_until(-100516, began))
    asyncio.run(
        db.insert_messages_batch(
            [build_message_from_telethon(make_mock_message(i), -100516) for i in range(1, _STORED + 1)]
        )
    )
    asyncio.run(db.update_channel_last_id(-100516, _STORED))

    requests, _bot = _collect_without_daemon(db, pk, full=True, history=_ruled_posts(1, _TOTAL))

    assert requests == [0]
    assert capsys.readouterr().out == f"Collected {_TOTAL} messages from channel -100516\n"
