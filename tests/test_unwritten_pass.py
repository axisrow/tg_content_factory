"""A pass that could not write what it read never ends as a completed task.

The write twin of the cut read (#2015): messages read and not stored, a cursor
that did not move, a count that was not written — the task row says so, and
`channel collect --wait` exits 1 with the reason (#2149). A busy database is
waited for instead: the task is deferred and read again from the cursor. A
flush the database refused mid-stream does not end the reading: once the
refused batch is stored, the pass reads the tail (#2160). A retry over a
cursor that did not move counts the posts once (#2170). Real collection
queue, collector and SQLite throughout; the write failures are SQLite
triggers, as in the owner's live run; nothing reaches Telegram.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from typing import Any, cast

import pytest
import typer

from tests.helpers import AsyncIterMessages
from tests.helpers import cli_ns as ns
from tests.test_collection_queue_db_pull import _FakeCollector
from tests.test_interrupted_pass import (
    _SETTLE_SEC,
    _TERMINAL,
    _ensure_db_open,
    _five_then_silence,
    _hold_at_deferral,
    _no_daemon_patches,
    _posts,
    _seed_channel,
    _stalling_collector,
    _stored_message_ids,
    _wait_held_task,
    _wait_task,
)
from tg_agent.collection_queue import CollectionQueue
from tg_agent.database import Database, DatabaseBusyError
from tg_agent.live_runtime_pause import LiveRuntimePauseGate
from tg_agent.models import Channel, CollectionTask, CollectionTaskStatus
from tg_agent.telegram.collector import CollectionPersistenceError, Collector

_REFUSAL = "synthetic write failure"
_POSTS = 67

# The owner's three live forms: the write SQLite refuses, and what the task's
# reason must name. The progress trigger leaves the task's terminal write alone.
_FORMS = {
    "messages": (
        "CREATE TRIGGER refuse_write BEFORE INSERT ON messages "
        f"BEGIN SELECT RAISE(ABORT, '{_REFUSAL}'); END",
        "67 message(s) read by this pass were not stored",
    ),
    "cursor": (
        "CREATE TRIGGER refuse_write BEFORE UPDATE OF last_collected_id ON channels "
        f"BEGIN SELECT RAISE(ABORT, '{_REFUSAL}'); END",
        "the channel's last_collected_id could not be moved to 67",
    ),
    "progress": (
        "CREATE TRIGGER refuse_write BEFORE UPDATE OF messages_collected ON collection_tasks "
        f"WHEN NEW.status = 'running' BEGIN SELECT RAISE(ABORT, '{_REFUSAL}'); END",
        "the task's progress could not be written",
    ),
}


async def _refuse_write(db: Database, form: str) -> None:
    await db.execute(_FORMS[form][0])


# === channel collection: the three forms through the daemon's queue ===


@pytest.mark.anyio
@pytest.mark.parametrize("form", sorted(_FORMS))
async def test_unwritten_pass_ends_the_task_failed_with_its_reason(tmp_path, form, capsys):
    """The owner's live run, form by form: 67 posts read, one write refused.

    The task is `failed` and its reason names the write and what became of the
    posts; `--wait` exits 1 with it. The cursor never sits past a post that is
    not stored."""
    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    queue: CollectionQueue | None = None
    try:
        stored = await _seed_channel(db, -100401)
        await _refuse_write(db, form)
        collector, _pool, requests = _stalling_collector(
            db, lambda min_id: AsyncIterMessages(_posts(1, _POSTS))
        )
        queue = CollectionQueue(collector, db)
        task_id = await queue.enqueue(stored, force=True)
        assert task_id is not None

        task = await _wait_task(db, task_id, settled=False)

        assert task.status == CollectionTaskStatus.FAILED
        assert task.error is not None
        assert task.error.startswith("Write failed: ")
        assert _FORMS[form][1] in task.error
        assert task.run_after is None
        refreshed = await db.get_channel_by_channel_id(-100401)
        assert refreshed is not None
        if form == "messages":
            # Nothing stored, nothing counted, nothing skipped: the cursor
            # stays where the pass started, so the posts are read again.
            assert task.messages_collected == 0
            assert await _stored_message_ids(db, -100401) == []
            assert refreshed.last_collected_id == 0
        else:
            # The posts are stored and the task says how many; the database's
            # own error travels with the reason.
            assert _REFUSAL in task.error
            assert task.messages_collected == _POSTS
            assert await _stored_message_ids(db, -100401) == list(range(1, _POSTS + 1))
            # A count that was not written costs nothing; a cursor that was
            # not moved makes the next pass read the posts again.
            assert refreshed.last_collected_id == (_POSTS if form == "progress" else 0)
        assert requests == [0]
        assert task_id not in queue._known_task_ids

        # `channel collect --wait` says what the row says — no «Собрано …».
        from tg_agent.cli.commands.channel import _wait_for_task

        with pytest.raises(typer.Exit) as excinfo:
            await _wait_for_task(db, task_id)
        assert excinfo.value.exit_code == 1
        captured = capsys.readouterr()
        assert "Собрано" not in captured.out
        assert f"завершилась ошибкой: {task.error}" in captured.err
    finally:
        if queue is not None:
            await queue.shutdown()
        await db.close()


@pytest.mark.anyio
async def test_a_pass_that_wrote_everything_completes_as_before(tmp_path, capsys):
    """Nothing refused: the task completes with its count, the store and the
    cursor agree with it, and `--wait` prints the sum with exit 0."""
    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    queue: CollectionQueue | None = None
    try:
        stored = await _seed_channel(db, -100402)
        collector, _pool, _requests = _stalling_collector(
            db, lambda min_id: AsyncIterMessages(_posts(1, _POSTS))
        )
        queue = CollectionQueue(collector, db)
        task_id = await queue.enqueue(stored, force=True)
        assert task_id is not None

        task = await _wait_task(db, task_id, settled=False)

        assert task.status == CollectionTaskStatus.COMPLETED
        assert task.error is None
        assert task.note is None
        assert task.messages_collected == _POSTS
        assert await _stored_message_ids(db, -100402) == list(range(1, _POSTS + 1))
        refreshed = await db.get_channel_by_channel_id(-100402)
        assert refreshed is not None
        assert refreshed.last_collected_id == _POSTS

        from tg_agent.cli.commands.channel import _wait_for_task

        await _wait_for_task(db, task_id)
        assert capsys.readouterr().out == f"Собрано {_POSTS} сообщений.\n"
    finally:
        if queue is not None:
            await queue.shutdown()
        await db.close()


@pytest.mark.anyio
async def test_posts_the_pass_could_not_store_are_read_again(tmp_path):
    """The cursor did not move past the posts that were not stored: once the
    database takes them, the next task reads them — it does not skip them."""
    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    queue: CollectionQueue | None = None
    try:
        stored = await _seed_channel(db, -100405)
        await _refuse_write(db, "messages")
        collector, _pool, requests = _stalling_collector(
            db, lambda min_id: AsyncIterMessages(_posts(1, _POSTS))
        )
        queue = CollectionQueue(collector, db)
        refused = await queue.enqueue(stored, force=True)
        assert refused is not None
        failed = await _wait_task(db, refused, settled=False)
        assert failed.status == CollectionTaskStatus.FAILED

        await db.execute("DROP TRIGGER refuse_write")
        task_id = await queue.enqueue(stored, force=True)
        assert task_id is not None

        task = await _wait_task(db, task_id, settled=False)

        assert task.status == CollectionTaskStatus.COMPLETED
        assert task.messages_collected == _POSTS
        assert requests == [0, 0]  # the second pass started where the first did
        assert await _stored_message_ids(db, -100405) == list(range(1, _POSTS + 1))
    finally:
        if queue is not None:
            await queue.shutdown()
        await db.close()


@pytest.mark.anyio
async def test_a_pass_that_idled_and_could_not_write_reports_the_write(db, monkeypatch):
    """Both at once: the stream went silent, and the posts it did read were
    not stored. The pass names the write — the unsaved posts are what needs
    the database, and the retry reads them again either way."""
    stored = await _seed_channel(db, -100407)
    collector, _pool, _requests = _stalling_collector(db, _five_then_silence)
    _busy_database(monkeypatch, db, left=None)

    with pytest.raises(CollectionPersistenceError) as unwritten:
        await collector.collect_single_channel(stored, force=True)

    assert "5 message(s) read by this pass were not stored" in str(unwritten.value)
    refreshed = await db.get_channel_by_channel_id(-100407)
    assert refreshed is not None
    assert refreshed.last_collected_id == 0


@pytest.mark.anyio
async def test_a_failed_tag_clear_keeps_the_cursor_off_cached_rows(db, monkeypatch):
    """#2415 review: a cached-only batch's only write effect is the tag clear.
    When that clear fails, the rows exist — a live search cached them — so the
    collector's ID verification would pass while the clear rolled back, and
    the cursor would advance over rows `--purge-cache` then deletes. The
    failed write is the #2149 unwritten batch: the pass reports it, and the
    cursor stays."""
    stored = await _seed_channel(db, -100407)
    # The five posts the feed will read are already in the store — as a live
    # search's cache hits, tagged for the purge.
    from datetime import datetime, timezone

    from tg_agent.models import Message

    await db.repos.messages.insert_messages_batch(
        [
            Message(
                channel_id=-100407,
                message_id=n,
                text=f"cached post {n}",
                date=datetime(2025, 1, 1, tzinfo=timezone.utc),
            )
            for n in range(1, 6)
        ],
        premium_search_query="тест",
    )
    collector, _pool, _requests = _stalling_collector(db, _five_then_silence)

    async def _failing_clear(_conn, _messages):
        raise OSError("synthetic clear failure")

    monkeypatch.setattr(db.repos.messages, "_clear_batch_search_tags", _failing_clear)

    with pytest.raises(CollectionPersistenceError) as unwritten:
        await collector.collect_single_channel(stored, force=True)

    assert "5 message(s) read by this pass were not stored" in str(unwritten.value)
    refreshed = await db.get_channel_by_channel_id(-100407)
    assert refreshed is not None
    assert refreshed.last_collected_id == 0
    # The rollback put the tag back: a purge is still the operator's verb, and
    # the retry reads the same posts from the unmoved cursor.
    cur = await db.execute(
        "SELECT COUNT(*) FROM messages WHERE channel_id = ? AND premium_search_query = 'тест'",
        (-100407,),
    )
    assert (await cur.fetchone())[0] == 5


# === a busy database is waited for, not failed ===


def _busy_database(monkeypatch, db: Database, *, left: int | None, after: int = 0) -> None:
    """Make the message insert answer ``DatabaseBusyError``: ``left`` times, or
    always when ``None`` — once the first ``after`` calls went through. The
    lock is injected where the repository reports it — a real one is held for
    SQLite's whole 10 s wait first."""
    real_insert = db.insert_messages_batch
    state = {"left": left, "through": after}

    async def _locked_insert(batch):
        if state["through"] > 0:
            state["through"] -= 1
        elif state["left"] is None or state["left"] > 0:
            if state["left"] is not None:
                state["left"] -= 1
            raise DatabaseBusyError("Database is busy. Retry the request in a few seconds.")
        return await real_insert(batch)

    monkeypatch.setattr(db, "insert_messages_batch", _locked_insert)


def _busy_cursor(monkeypatch, db: Database, *, moving_to: int) -> None:
    """Make the cursor write answer ``DatabaseBusyError`` once — the write that
    moves the cursor to ``moving_to``. Injected where the collector calls the
    facade, like the message insert's lock."""
    write = db.update_channel_last_id
    refused = [moving_to]

    async def _locked_cursor(channel_id: int, last_id: int) -> None:
        if last_id in refused:
            refused.remove(last_id)
            raise DatabaseBusyError("Database is busy. Retry the request in a few seconds.")
        await write(channel_id, last_id)

    monkeypatch.setattr(db, "update_channel_last_id", _locked_cursor)


def _busy_progress(monkeypatch, db: Database, *, left: int) -> None:
    """Make the task's progress write answer ``DatabaseBusyError`` ``left`` times."""
    real = db.repos.tasks.update_collection_task_progress
    state = {"left": left}

    async def _locked_progress(task_id: int, messages_collected: int) -> None:
        if state["left"] > 0:
            state["left"] -= 1
            raise DatabaseBusyError("Database is busy. Retry the request in a few seconds.")
        return await real(task_id, messages_collected)

    monkeypatch.setattr(db.repos.tasks, "update_collection_task_progress", _locked_progress)


@pytest.mark.anyio
async def test_a_busy_database_is_waited_for_not_failed(tmp_path, monkeypatch):
    """A locked database is not a verdict: the task is deferred with a note and
    read again from the cursor, and the same task ends completed."""
    monkeypatch.setattr(CollectionQueue, "RETRY_PASS_DELAY_SEC", 0.3)
    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    queue: CollectionQueue | None = None
    try:
        stored = await _seed_channel(db, -100403)
        collector, _pool, requests = _stalling_collector(
            db, lambda min_id: AsyncIterMessages(_posts(1, _POSTS))
        )
        _busy_database(monkeypatch, db, left=1)
        queue = CollectionQueue(collector, db)
        _hold_at_deferral(monkeypatch, queue, db)
        task_id = await queue.enqueue(stored, force=True)
        assert task_id is not None

        waiting = await _wait_held_task(db, task_id)

        assert waiting.status == CollectionTaskStatus.PENDING
        assert waiting.error is None
        assert waiting.run_after is not None
        assert "Отложено" in (waiting.note or "")
        assert "67 message(s) read by this pass were not stored" in (waiting.note or "")
        assert waiting.messages_collected == 0
        assert await _stored_message_ids(db, -100403) == []
        # The task began with an empty cursor: the channel's archive boundary
        # (#2164) is on the channel's row — written before the pass read — and
        # the deferral leaves the retry reading under it.
        channel = await db.get_channel_by_channel_id(-100403)
        assert channel is not None and channel.archive_until is not None
        assert "archive_until" not in cast("dict[str, Any]", waiting.payload or {})

        queue.resume()
        task = await _wait_task(db, task_id, settled=False)

        assert task.status == CollectionTaskStatus.COMPLETED
        assert task.error is None
        assert task.note is None
        assert task.run_after is None
        assert task.messages_collected == _POSTS
        assert requests == [0, 0]  # the retry started where the refused pass did
        assert await _stored_message_ids(db, -100403) == list(range(1, _POSTS + 1))
    finally:
        if queue is not None:
            await queue.shutdown()
        await db.close()


@pytest.mark.anyio
async def test_a_database_that_stays_busy_ends_the_task_failed(tmp_path, monkeypatch):
    """A lock that outlasts the retry budget is said, not waited for forever:
    three passes, then `failed` with the reason and no fourth pass."""
    monkeypatch.setattr(CollectionQueue, "RETRY_PASS_DELAY_SEC", 0.0)
    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    queue: CollectionQueue | None = None
    try:
        stored = await _seed_channel(db, -100404)
        collector, _pool, requests = _stalling_collector(
            db, lambda min_id: AsyncIterMessages(_posts(1, _POSTS))
        )
        _busy_database(monkeypatch, db, left=None)
        queue = CollectionQueue(collector, db)
        task_id = await queue.enqueue(stored, force=True)
        assert task_id is not None

        task = await _wait_task(db, task_id, settled=False)

        assert task.status == CollectionTaskStatus.FAILED
        assert task.error is not None
        assert "67 message(s) read by this pass were not stored" in task.error
        assert "busy" in task.error
        assert task.run_after is None
        assert requests == [0, 0, 0]
        assert await _stored_message_ids(db, -100404) == []
        assert task_id not in queue._known_task_ids
    finally:
        if queue is not None:
            await queue.shutdown()
        await db.close()


@pytest.mark.anyio
@pytest.mark.parametrize("busy", [True, False], ids=["busy", "refused"])
async def test_the_row_keeps_what_the_earlier_passes_saved(db, monkeypatch, busy):
    """The count on the row is the earlier passes plus the unwritten one — on
    a deferral and on a failure alike (#2017)."""
    monkeypatch.setattr(CollectionQueue, "RETRY_PASS_DELAY_SEC", 0.3)
    stored = await _seed_channel(db, -100406)
    task_id = await db.create_collection_task(-100406, "Unwritten")
    await db.update_collection_task_progress(task_id, 100)
    cause: Exception = (
        DatabaseBusyError("Database is busy. Retry the request in a few seconds.")
        if busy
        else RuntimeError("disk full")
    )
    queue = CollectionQueue(cast("Collector", _FakeCollector()), db)
    try:
        await queue._handle_unwritten_pass(
            task_id,
            stored,
            CollectionPersistenceError(stage="progress", collected=7, cause=cause),
            force=False,
            full=False,
            saved_before=100,
        )
        task = await db.get_collection_task(task_id)

        assert task is not None
        assert task.messages_collected == 107
        reason = "the task's progress could not be written"
        if busy:
            assert task.status == CollectionTaskStatus.PENDING
            assert reason in (task.note or "")
            # The same task continues, and its end still says 107.
            task = await _wait_task(db, task_id, settled=False)
            assert task.status == CollectionTaskStatus.COMPLETED
            assert task.messages_collected == 107
        else:
            assert task.status == CollectionTaskStatus.FAILED
            assert task.error is not None
            assert reason in task.error
            assert task.run_after is None
    finally:
        await queue.shutdown()


# === a retry over an unmoved cursor counts the posts once (#2170) ===


@pytest.mark.anyio
async def test_a_retry_over_an_unmoved_cursor_counts_the_posts_once(tmp_path, monkeypatch, capsys):
    """The issue's run, on the queue: the batch is stored and counted, and the
    cursor write finds the database busy.

    The task is deferred, not failed — and the pass's count is no base for the
    retry: the cursor stayed where it was, so the same posts are read again.
    The task ends `completed` with the number it stored, 67 — not 134."""
    monkeypatch.setattr(CollectionQueue, "RETRY_PASS_DELAY_SEC", 0.3)
    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    queue: CollectionQueue | None = None
    try:
        stored = await _seed_channel(db, -100468)
        collector, _pool, requests = _stalling_collector(
            db, lambda min_id: AsyncIterMessages(_posts(min_id + 1, _POSTS))
        )
        _busy_cursor(monkeypatch, db, moving_to=_POSTS)
        queue = CollectionQueue(collector, db)
        _hold_at_deferral(monkeypatch, queue, db)
        task_id = await queue.enqueue(stored, force=True)
        assert task_id is not None

        waiting = await _wait_task(db, task_id, settled=True)

        assert waiting.status == CollectionTaskStatus.PENDING
        assert waiting.error is None
        assert waiting.run_after is not None
        assert "Отложено" in (waiting.note or "")
        assert f"could not be moved to {_POSTS}" in (waiting.note or "")
        # The posts are stored and the cursor is not past them: the row keeps
        # only what the cursor sits past — nothing of this pass.
        assert waiting.messages_collected == 0
        assert await _stored_message_ids(db, -100468) == list(range(1, _POSTS + 1))
        refreshed = await db.get_channel_by_channel_id(-100468)
        assert refreshed is not None and refreshed.last_collected_id == 0

        queue.resume()
        task = await _wait_task(db, task_id, settled=False)

        assert task.status == CollectionTaskStatus.COMPLETED
        assert task.error is None
        assert task.note is None
        assert task.run_after is None
        assert requests == [0, 0]  # the retry started where the deferred pass did
        assert task.messages_collected == _POSTS
        assert await _stored_message_ids(db, -100468) == list(range(1, _POSTS + 1))

        # `channel collect --wait` prints the store, not the two reads of it.
        from tg_agent.cli.commands.channel import _wait_for_task

        await _wait_for_task(db, task_id)
        assert capsys.readouterr().out == f"Собрано {_POSTS} сообщений.\n"
    finally:
        if queue is not None:
            await queue.shutdown()
        await db.close()


@pytest.mark.anyio
async def test_a_retry_over_unstored_posts_adds_what_it_stores(tmp_path, monkeypatch):
    """Only the cursor's own failed write drops a count. A pass whose message
    write the database refused is counted as before (#2149, #2017): what it
    did store is past the cursor, so the retry stores the rest and adds it —
    2 + 4, not 4."""
    monkeypatch.setattr(CollectionQueue, "RETRY_PASS_DELAY_SEC", 0.3)
    monkeypatch.setattr("tg_agent.telegram.collector_mixins.stream.MESSAGE_FLUSH_BATCH_SIZE", 2)
    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    queue: CollectionQueue | None = None
    try:
        stored = await _seed_channel(db, -100469)
        collector, _pool, requests = _stalling_collector(
            db, lambda min_id: AsyncIterMessages(_posts(min_id + 1, 6))
        )
        _busy_database(monkeypatch, db, left=2, after=1)  # the second batch, then its leftover flush
        queue = CollectionQueue(collector, db)
        _hold_at_deferral(monkeypatch, queue, db)
        task_id = await queue.enqueue(stored, force=True)
        assert task_id is not None

        waiting = await _wait_task(db, task_id, settled=True)

        assert waiting.status == CollectionTaskStatus.PENDING
        assert waiting.messages_collected == 2  # the stored batch stays the base
        assert "2 message(s) read by this pass were not stored" in (waiting.note or "")
        assert requests == [0]
        assert await _stored_message_ids(db, -100469) == [1, 2]

        queue.resume()
        task = await _wait_task(db, task_id, settled=False)

        assert task.status == CollectionTaskStatus.COMPLETED
        assert task.messages_collected == 6
        assert requests == [0, 2]  # the retry started past what is stored
        assert await _stored_message_ids(db, -100469) == list(range(1, 7))
    finally:
        if queue is not None:
            await queue.shutdown()
        await db.close()


@pytest.mark.anyio
async def test_a_cursor_that_did_not_move_drops_only_what_sits_above_it(tmp_path, monkeypatch):
    """Two rounds in one pass: the database refuses a batch mid-stream and
    stores it when the stream ends (#2160), the pass reads the tail — and the
    cursor write of that second round finds it busy.

    The retry reads from where the cursor sits, past the first round's four
    posts: the row keeps those four and drops the two the tail stored. The task
    ends with its six — not the tail's two, not two more on top of six."""
    monkeypatch.setattr(CollectionQueue, "RETRY_PASS_DELAY_SEC", 0.3)
    monkeypatch.setattr("tg_agent.telegram.collector_mixins.stream.MESSAGE_FLUSH_BATCH_SIZE", 2)
    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    queue: CollectionQueue | None = None
    try:
        stored = await _seed_channel(db, -100470)
        collector, _pool, requests = _stalling_collector(
            db, lambda min_id: AsyncIterMessages(_posts(min_id + 1, 6))
        )
        _busy_database(monkeypatch, db, left=1, after=1)
        _busy_cursor(monkeypatch, db, moving_to=6)
        queue = CollectionQueue(collector, db)
        _hold_at_deferral(monkeypatch, queue, db)
        task_id = await queue.enqueue(stored, force=True)
        assert task_id is not None

        waiting = await _wait_task(db, task_id, settled=True)

        assert waiting.status == CollectionTaskStatus.PENDING
        assert requests == [0, 4]  # the first round read the tail from where its cursor moved
        assert "could not be moved to 6" in (waiting.note or "")
        assert waiting.messages_collected == 4
        assert await _stored_message_ids(db, -100470) == list(range(1, 7))
        refreshed = await db.get_channel_by_channel_id(-100470)
        assert refreshed is not None and refreshed.last_collected_id == 4

        queue.resume()
        task = await _wait_task(db, task_id, settled=False)

        assert task.status == CollectionTaskStatus.COMPLETED
        assert task.messages_collected == 6
        assert requests == [0, 4, 4]  # the retry started where the cursor sits
        assert await _stored_message_ids(db, -100470) == list(range(1, 7))
    finally:
        if queue is not None:
            await queue.shutdown()
        await db.close()


@pytest.mark.anyio
@pytest.mark.parametrize("first", ["progress", "messages"])
async def test_a_stuck_cursor_drops_the_count_whatever_write_is_the_reason(tmp_path, monkeypatch, first):
    """One busy database refuses two writes of one pass: the first refusal is
    the pass's reason (#2149), the second is the cursor's.

    With the task's progress or a message batch refused first, the reason
    names that write — and the cursor stayed all the same. What the round
    stored is read and counted again by the retry, so it is no base,
    whichever write the reason names."""
    monkeypatch.setattr(CollectionQueue, "RETRY_PASS_DELAY_SEC", 0.3)
    last, stored_before_the_retry = (67, 67) if first == "progress" else (6, 2)
    if first == "messages":
        monkeypatch.setattr("tg_agent.telegram.collector_mixins.stream.MESSAGE_FLUSH_BATCH_SIZE", 2)
    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    queue: CollectionQueue | None = None
    try:
        stored = await _seed_channel(db, -100472)
        collector, _pool, requests = _stalling_collector(
            db, lambda min_id: AsyncIterMessages(_posts(min_id + 1, last))
        )
        if first == "progress":
            _busy_progress(monkeypatch, db, left=1)
            _busy_cursor(monkeypatch, db, moving_to=67)
            reason = "the task's progress could not be written"
        else:
            # The second batch, then its leftover flush: the cursor sits past the first.
            _busy_database(monkeypatch, db, left=2, after=1)
            _busy_cursor(monkeypatch, db, moving_to=2)
            reason = "2 message(s) read by this pass were not stored"
        queue = CollectionQueue(collector, db)
        _hold_at_deferral(monkeypatch, queue, db)
        task_id = await queue.enqueue(stored, force=True)
        assert task_id is not None

        waiting = await _wait_task(db, task_id, settled=True)

        assert waiting.status == CollectionTaskStatus.PENDING  # a busy write is waited for
        assert reason in (waiting.note or "")
        assert waiting.messages_collected == 0  # the cursor sits where the round began
        assert await _stored_message_ids(db, -100472) == list(range(1, stored_before_the_retry + 1))

        queue.resume()
        task = await _wait_task(db, task_id, settled=False)

        assert task.status == CollectionTaskStatus.COMPLETED
        assert task.messages_collected == last
        assert requests == [0, 0]  # the retry started where the pass did
        assert await _stored_message_ids(db, -100472) == list(range(1, last + 1))
    finally:
        if queue is not None:
            await queue.shutdown()
        await db.close()


# === a flush the database refused mid-stream does not end the reading (#2160) ===


class _AfterSignal:
    """Yields ``messages`` once ``signal`` is set — a stream the test holds back."""

    def __init__(self, signal: asyncio.Event, messages: list) -> None:
        self._signal = signal
        self._messages = iter(messages)

    def __aiter__(self) -> _AfterSignal:
        return self

    async def __anext__(self):
        await self._signal.wait()
        message = next(self._messages, None)
        if message is None:
            raise StopAsyncIteration
        return message


async def _wait_for_requests(
    db: Database, task_id: int, requests: list[int], expected: list[int]
) -> CollectionTask:
    """The task once ``requests`` holds ``expected`` — or once it ended without them."""
    deadline = asyncio.get_running_loop().time() + _SETTLE_SEC
    while requests != expected:
        task = await db.get_collection_task(task_id)
        assert task is not None
        if task.status in _TERMINAL:
            return task
        assert asyncio.get_running_loop().time() < deadline, f"task #{task_id} never left {task.status}"
        await asyncio.sleep(0.01)
    task = await db.get_collection_task(task_id)
    assert task is not None
    return task


@pytest.mark.anyio
async def test_a_refused_flush_mid_stream_does_not_end_the_reading(tmp_path, monkeypatch, capsys):
    """The issue's run: six posts in batches of two, the database busy at the
    first flush (#2160).

    The leftover flush stores the refused batch, and the pass reads the tail
    from the cursor it moved. Until the tail is read the task is running with
    what is stored — not `completed` with the posts before the refusal, which
    `--wait` used to print as the result."""
    monkeypatch.setattr("tg_agent.telegram.collector_mixins.stream.MESSAGE_FLUSH_BATCH_SIZE", 2)
    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    queue: CollectionQueue | None = None
    try:
        stored = await _seed_channel(db, -100465)
        tail_read = asyncio.Event()

        def _answer(min_id: int) -> AsyncIterator:
            # The first read gets all six posts, and the database refuses
            # their first batch. The next read — the tail — waits until the
            # row is seen.
            if min_id == 0:
                return AsyncIterMessages(_posts(1, 6))
            return _AfterSignal(tail_read, _posts(3, 6))

        collector, _pool, requests = _stalling_collector(db, _answer, idle_timeout_sec=0)
        _busy_database(monkeypatch, db, left=1)
        queue = CollectionQueue(collector, db)
        task_id = await queue.enqueue(stored, force=True)
        assert task_id is not None

        midway = await _wait_for_requests(db, task_id, requests, [0, 2])

        # The tail is requested; until it is read the task is running with
        # what is stored — no error, no deferral, and not completed.
        assert requests == [0, 2], (
            f"the tail was never requested: the task is {midway.status} with {midway.messages_collected}"
        )
        assert midway.status == CollectionTaskStatus.RUNNING
        assert midway.messages_collected == 2
        assert midway.error is None
        assert midway.note is None
        assert midway.run_after is None
        assert await _stored_message_ids(db, -100465) == [1, 2]

        tail_read.set()
        task = await _wait_task(db, task_id, settled=False)

        assert task.status == CollectionTaskStatus.COMPLETED
        assert task.messages_collected == 6
        assert task.error is None
        assert task.note is None
        assert task.run_after is None
        assert await _stored_message_ids(db, -100465) == list(range(1, 7))
        refreshed = await db.get_channel_by_channel_id(-100465)
        assert refreshed is not None
        assert refreshed.last_collected_id == 6

        # `channel collect --wait` prints the whole history, not its first batch.
        from tg_agent.cli.commands.channel import _wait_for_task

        await _wait_for_task(db, task_id)
        assert capsys.readouterr().out == "Собрано 6 сообщений.\n"
    finally:
        if queue is not None:
            await queue.shutdown()
        await db.close()


@pytest.mark.anyio
async def test_a_flush_refused_twice_mid_stream_is_reported_and_waited_out(tmp_path, monkeypatch):
    """The leftover flush refuses the batch too: the pass reports it (#2149)
    and the queue waits the database out. It does not read on past a batch
    that is not stored, and the retry reads everything."""
    monkeypatch.setattr(CollectionQueue, "RETRY_PASS_DELAY_SEC", 0.3)
    monkeypatch.setattr("tg_agent.telegram.collector_mixins.stream.MESSAGE_FLUSH_BATCH_SIZE", 2)
    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    queue: CollectionQueue | None = None
    try:
        stored = await _seed_channel(db, -100466)

        def _answer(min_id: int) -> AsyncIterator:
            return AsyncIterMessages(_posts(min_id + 1, 6))

        collector, _pool, requests = _stalling_collector(db, _answer)
        _busy_database(monkeypatch, db, left=2)
        queue = CollectionQueue(collector, db)
        _hold_at_deferral(monkeypatch, queue, db)
        task_id = await queue.enqueue(stored, force=True)
        assert task_id is not None

        waiting = await _wait_held_task(db, task_id)

        assert waiting.status == CollectionTaskStatus.PENDING
        assert waiting.messages_collected == 0
        assert "Отложено" in (waiting.note or "")
        assert "2 message(s) read by this pass were not stored" in (waiting.note or "")
        assert await _stored_message_ids(db, -100466) == []

        queue.resume()
        task = await _wait_task(db, task_id, settled=False)

        assert task.status == CollectionTaskStatus.COMPLETED
        assert task.messages_collected == 6
        assert task.error is None
        assert requests == [0, 0]  # the retry started where the refused pass did
        assert await _stored_message_ids(db, -100466) == list(range(1, 7))
    finally:
        if queue is not None:
            await queue.shutdown()
        await db.close()


# === a stored batch is counted once, across a worker's stop too (#2161) ===


async def _wait_for_count(db: Database, task_id: int, count: int) -> CollectionTask:
    """The task once its count is ``count`` — or once it ended before that."""
    deadline = asyncio.get_running_loop().time() + _SETTLE_SEC
    while True:
        task = await db.get_collection_task(task_id)
        assert task is not None
        if task.messages_collected == count or task.status in _TERMINAL:
            return task
        assert asyncio.get_running_loop().time() < deadline, f"task #{task_id} never counted {count}"
        await asyncio.sleep(0.01)


@pytest.mark.anyio
async def test_a_run_stopped_on_a_paused_runtime_leaves_the_count_of_what_it_stored(tmp_path, monkeypatch):
    """The worker stops while the runtime is paused, right after a batch was
    stored (#2161).

    The row keeps what is stored — not a second count of the same batch —
    and the worker that starts next counts on from there."""
    monkeypatch.setattr(CollectionQueue, "GRACEFUL_SHUTDOWN_TIMEOUT_SEC", 0.05)
    monkeypatch.setattr("tg_agent.telegram.collector_mixins.stream.MESSAGE_FLUSH_BATCH_SIZE", 2)
    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    gate = LiveRuntimePauseGate()
    first: CollectionQueue | None = None
    second: CollectionQueue | None = None
    agent_request = gate.agent_request()
    held = False
    try:
        stored = await _seed_channel(db, -100467)
        paused = asyncio.Event()

        def _answer(min_id: int) -> AsyncIterator:
            # Four posts, and not before the runtime is paused: the first
            # batch is stored under the pause, and its flush waits on the gate.
            if min_id == 0:
                return _AfterSignal(paused, _posts(1, 4))
            return AsyncIterMessages(_posts(min_id + 1, 4))

        collector, _pool, requests = _stalling_collector(db, _answer, gate=gate, idle_timeout_sec=0)
        first = CollectionQueue(collector, db, live_runtime_pause_gate=gate)
        task_id = await first.enqueue(stored, force=True)
        assert task_id is not None

        # The pass has asked for its stream. An agent request pauses the
        # runtime; the pass stores its first batch, and the flush waits on
        # the gate.
        await _wait_for_requests(db, task_id, requests, [0])
        await agent_request.__aenter__()
        held = True
        paused.set()
        running = await _wait_for_count(db, task_id, 2)

        assert running.status == CollectionTaskStatus.RUNNING
        assert running.messages_collected == 2

        await first.shutdown()
        first = None

        # The stop reached the pass at the gate: the task goes back to
        # pending with the count of what is stored.
        waiting = await db.get_collection_task(task_id)
        assert waiting is not None
        assert waiting.status == CollectionTaskStatus.PENDING
        assert waiting.messages_collected == 2
        assert waiting.note == CollectionQueue.SHUTDOWN_REQUEUE_NOTE
        assert await _stored_message_ids(db, -100467) == [1, 2]
        stored_row = await db.get_channel_by_channel_id(-100467)
        assert stored_row is not None
        assert stored_row.last_collected_id == 2

        # The next worker starts: it counts on from what is stored.
        await agent_request.__aexit__(None, None, None)
        held = False
        collector, _pool, requests = _stalling_collector(db, _answer, gate=gate, idle_timeout_sec=0)
        second = CollectionQueue(collector, db, live_runtime_pause_gate=gate)
        await second.requeue_startup_tasks()

        task = await _wait_task(db, task_id, settled=False)

        assert task.status == CollectionTaskStatus.COMPLETED
        assert task.messages_collected == 4
        assert requests == [2]  # it started where the stopped run's batch ended
        stored_ids = await _stored_message_ids(db, -100467)
        assert stored_ids == [1, 2, 3, 4]
        assert task.messages_collected == len(stored_ids)
    finally:
        if held:
            await agent_request.__aexit__(None, None, None)
        for queue in (first, second):
            if queue is not None:
                await queue.shutdown()
        await db.close()


# === channel collection in-process: the same truth without a daemon ===


@pytest.fixture
def channel_cli(cli_db, cli_init_patch):
    with cli_init_patch(cli_db, "tg_agent.cli.commands.channel.runtime.init_db"):
        yield cli_db


@pytest.fixture
def collect_cli(cli_db, cli_init_patch):
    with cli_init_patch(cli_db, "tg_agent.cli.commands.collect.runtime.init_db"):
        yield cli_db


# An in-process collect writes no progress: no progress form here.
_UNWRITTEN_IN_PROCESS = ["messages", "cursor"]


@pytest.mark.parametrize("form", _UNWRITTEN_IN_PROCESS)
def test_channel_collect_in_process_fails_on_an_unwritten_pass(channel_cli, capsys, form):
    """`channel collect` without a daemon: a pass that could not write is a
    failed task and exit 1 — not «Collected N messages»."""
    db = channel_cli
    pk = asyncio.run(db.add_channel(Channel(channel_id=5021, title="Unwritten")))
    asyncio.run(_refuse_write(db, form))
    collector, pool, _requests = _stalling_collector(
        db, lambda min_id: AsyncIterMessages(_posts(1, _POSTS))
    )
    patch_pool, patch_collector = _no_daemon_patches("tg_agent.cli.commands.channel", collector, pool)

    with patch_pool, patch_collector:
        from tg_agent.cli.commands.channel import run

        with pytest.raises(typer.Exit) as excinfo:
            run(ns(config="config.yaml", channel_action="collect", identifier=str(pk), full=False, wait=False))
        assert excinfo.value.exit_code == 1

    captured = capsys.readouterr()
    assert "Collected" not in captured.out
    assert _FORMS[form][1] in captured.err
    _ensure_db_open(db)
    task = asyncio.run(db.get_collection_tasks(limit=1))[0]
    assert task.status == CollectionTaskStatus.FAILED
    assert _FORMS[form][1] in (task.error or "")
    pool.disconnect_all.assert_awaited_once()


@pytest.mark.parametrize("form", _UNWRITTEN_IN_PROCESS)
def test_collect_channel_id_in_process_fails_on_an_unwritten_pass(collect_cli, capsys, form):
    """`collect --channel-id` without a daemon exits 1 naming the write that
    failed, and the task row is failed with the same reason."""
    db = collect_cli
    asyncio.run(db.add_channel(Channel(channel_id=5022, title="Unwritten Too")))
    asyncio.run(_refuse_write(db, form))
    collector, pool, _requests = _stalling_collector(
        db, lambda min_id: AsyncIterMessages(_posts(1, _POSTS))
    )
    patch_pool, patch_collector = _no_daemon_patches("tg_agent.cli.commands.collect", collector, pool)

    with patch_pool, patch_collector:
        from tg_agent.cli.commands.collect import collect_impl

        with pytest.raises(typer.Exit) as excinfo:
            asyncio.run(collect_impl("config.yaml", channel_id=5022, full=False))
        assert excinfo.value.exit_code == 1

    captured = capsys.readouterr()
    assert "Collected 67 messages from channel 5022" not in captured.out
    assert _FORMS[form][1] in captured.err
