"""An initial collection notifies for nothing it reads, in every pass of its task (#2130).

The decision to notify hung on the channel's cursor. A pass that starts with an
empty cursor is a first run and notifies for nothing; a first run a limit or a
timeout cut short moves that cursor, so its continuation — the same task,
continued from the saved place (#2015) — looked like an ordinary collection and
sent the archive's matches to the notification bot. The owner's live run: 7937
posts over three passes, 7933 matches from the archive, two messages from the bot.

The mark is the channel's now: the moment its initial collection began, kept on
the channel row. Whoever reads what was posted before it — the task that began
it, the next task, a command rerun without a daemon — reads the archive and
notifies for none of it (#2164); a post dated at or after the mark is left to
the next regular collection, which notifies for it. The 24-hour rescan that
retries a failed send re-presents nothing posted before the mark either
(#2159) — the first run stores its archive without ledger rows, and a rescan
that looked past the mark sent a day of archive to the bot.

A check that fails itself stands down for the pass (#2172): its own error —
the rules could not be read — goes to the log with what ended the pass, and
the queue reads the pass's own verdict.

Real collection queue, collector, matcher and SQLite throughout; Telegram's
answers and the bot are test doubles.
"""

from __future__ import annotations

import asyncio
import logging
import sqlite3
from collections.abc import AsyncIterator, Callable
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import AsyncMock, MagicMock

import pytest
import typer
from telethon.errors import FloodWaitError

from tests.helpers import AsyncIterMessages, make_mock_message, make_mock_pool
from tests.test_interrupted_pass import (
    _ACCOUNT,
    _cut_by_gate,
    _CutByLimit,
    _ensure_db_open,
    _gate_refusal,
    _hold_at_deferral,
    _no_daemon_patches,
    _seed_channel,
    _SilentAfterStream,
    _stored_message_ids,
    _wait_held_task,
    _wait_task,
)
from tests.test_unwritten_pass import _busy_database
from tg_agent.collection_queue import CollectionQueue
from tg_agent.config import SchedulerConfig
from tg_agent.database import Database
from tg_agent.database.bundles import ChannelBundle
from tg_agent.models import Channel, CollectionTaskStatus, SearchQuery
from tg_agent.telegram.collector import CollectionPersistenceError, CollectionStreamIdleError, Collector

_RULE = "post"  # the notification rule; every post the fake history answers carries it
_SETTLE_SEC = 10.0


def _posts(first: int, last: int, *, date: datetime | None = None) -> list:
    return [make_mock_message(i, text=f"{_RULE} {i}", date=date) for i in range(first, last + 1)]


def _fresh(message_id: int) -> list:
    """A post published now — after any mark written before."""
    return _posts(message_id, message_id, date=datetime.now(timezone.utc))


async def _add_rule(db: Database) -> None:
    await db.repos.search_queries.add(SearchQuery(query=_RULE, notify_on_collect=True, interval_minutes=60))


def _sent(bot: AsyncMock) -> list[str]:
    """Every text the bot was sent."""
    return [call.args[0] for call in bot.notify.await_args_list]


def _link(channel_id: int, message_id: int) -> str:
    return f"https://t.me/c/{-channel_id}/{message_id}"


def _one_match(channel_id: int, message_id: int) -> str:
    return f"Query '{_RULE}' matched in channel:\n{_RULE} {message_id}\n{_link(channel_id, message_id)}"


def _many_matches(channel_id: int, count: int, first_id: int) -> str:
    return f"Query '{_RULE}' matched {count} times. First:\n{_RULE} {first_id}\n{_link(channel_id, first_id)}"


async def _ledger(db: Database, channel_id: int) -> list[int]:
    """What the delivery ledger says was notified for the channel."""
    cursor = await db.execute(
        "SELECT message_id FROM notified_messages WHERE channel_id = ? ORDER BY message_id", (channel_id,)
    )
    return [row["message_id"] for row in await cursor.fetchall()]


async def _stored(db: Database, channel_id: int) -> Channel:
    """The channel row as it is now."""
    channel = await db.get_channel_by_channel_id(channel_id)
    assert channel is not None
    return channel


async def _cursor(db: Database, channel_id: int) -> int:
    return (await _stored(db, channel_id)).last_collected_id


def _above(history: list) -> Callable[[int], AsyncIterator]:
    """A history every stream reads by its ``min_id``: the posts above the cursor."""
    return lambda min_id: AsyncIterMessages([message for message in history if message.id > min_id])


async def _wait_until(condition: Callable[[], bool]) -> None:
    deadline = asyncio.get_running_loop().time() + _SETTLE_SEC
    while not condition():
        assert asyncio.get_running_loop().time() < deadline, "the condition never became true"
        await asyncio.sleep(0.01)


def _notifying_collector(
    db: Database, answer: Callable[[int], AsyncIterator], *, stream_timeout: float = 0.05
) -> tuple[Collector, MagicMock, AsyncMock, list[int]]:
    """A real Collector over a client whose stream answers by ``min_id``, with
    the notification rule and the bot that receives its matches.

    Returns the collector, its pool, the bot and the ``min_id`` of every stream
    request — the record of where each pass started.
    """
    requests: list[int] = []

    def _iter_messages(_entity, *, min_id=None, **_kwargs):
        if min_id is None:
            # A first run samples its recent posts before the stream (#633).
            return AsyncIterMessages([])
        requests.append(min_id)
        return answer(min_id)

    client = AsyncMock()
    client.get_entity = AsyncMock(return_value=SimpleNamespace())
    client.iter_messages = MagicMock(side_effect=_iter_messages)
    pool = make_mock_pool(get_available_client=AsyncMock(return_value=(client, _ACCOUNT)))
    pool.clients = {_ACCOUNT: client}
    pool.disconnect_all = AsyncMock()
    bot = AsyncMock()
    collector = Collector(
        pool,
        db,
        SchedulerConfig(delay_between_requests_sec=0, collection_stream_timeout_sec=stream_timeout),
        bot,
    )
    return collector, pool, bot, requests


async def _queue_db(tmp_path) -> Database:
    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    return db


class _Held:
    """A stream that answers only when the test lets it."""

    def __init__(self, gate: asyncio.Event) -> None:
        self._gate = gate

    def __aiter__(self) -> _Held:
        return self

    async def __anext__(self) -> object:
        await self._gate.wait()
        raise StopAsyncIteration


# === the issue's run: a first run the stream idle timeout cuts short ===


@pytest.mark.anyio
async def test_cut_first_run_continues_without_notifying_for_the_archive(tmp_path, monkeypatch):
    """The issue's own run: 130 old posts, the first pass saves five and goes silent.

    The same task reads the other 125 — and the bot hears nothing of the
    archive: neither from the pass nor from the ledger. A fresh post, read by
    the next regular collection, is exactly one notification."""
    monkeypatch.setattr(CollectionQueue, "RETRY_PASS_DELAY_SEC", 0.0)
    db = await _queue_db(tmp_path)
    queue: CollectionQueue | None = None
    try:
        stored = await _seed_channel(db, -100401)
        await _add_rule(db)
        fresh: list = []

        def _answer(min_id: int) -> AsyncIterator:
            if min_id == 0:
                return _SilentAfterStream(_posts(1, 5))
            if not fresh:
                fresh.extend(_fresh(131))
            if min_id == 5:
                return AsyncIterMessages(_posts(6, 130))
            return AsyncIterMessages(fresh)

        collector, _pool, bot, requests = _notifying_collector(db, _answer)
        queue = CollectionQueue(collector, db)
        task_id = await queue.enqueue(stored, force=True)
        assert task_id is not None

        task = await _wait_task(db, task_id, settled=False)

        assert task.status == CollectionTaskStatus.COMPLETED
        assert task.messages_collected == 130  # the whole archive, over its two passes
        assert requests == [0, 5]
        assert await _stored_message_ids(db, -100401) == list(range(1, 131))
        assert await _cursor(db, -100401) == 130
        assert _sent(bot) == []
        assert await _ledger(db, -100401) == []

        # The next regular collection: one fresh post, one notification.
        regular_id = await queue.enqueue(stored, force=True)
        assert regular_id is not None

        task = await _wait_task(db, regular_id, settled=False)

        assert task.status == CollectionTaskStatus.COMPLETED
        assert requests == [0, 5, 130]
        assert _sent(bot) == [_one_match(-100401, 131)]
        assert await _ledger(db, -100401) == [131]
    finally:
        if queue is not None:
            await queue.shutdown()
        await db.close()


@pytest.mark.anyio
@pytest.mark.parametrize("deferred_by", ["gate", "flood"])
async def test_the_mark_survives_a_deferral_by_another_branch(tmp_path, monkeypatch, deferred_by):
    """Cut by the timeout, then kept waiting by another branch — the gate's
    limit, or a flood wait on every account: the task still reads the archive
    to its end, and the bot still hears nothing of it."""
    monkeypatch.setattr(CollectionQueue, "RETRY_PASS_DELAY_SEC", 0.0)
    db = await _queue_db(tmp_path)
    queue: CollectionQueue | None = None
    try:
        stored = await _seed_channel(db, -100402)
        await _add_rule(db)

        def _answer(min_id: int) -> AsyncIterator:
            if min_id == 0:
                return _SilentAfterStream(_posts(1, 5))
            if deferred_by == "gate":
                # Fifteen, then the page is refused; the pass after that reads on.
                return _cut_by_gate(_posts(6, 20)) if min_id == 5 else AsyncIterMessages(_posts(21, 130))
            return AsyncIterMessages(_posts(min_id + 1, 130))

        collector, pool, bot, requests = _notifying_collector(db, _answer)
        if deferred_by == "gate":
            monkeypatch.setattr("tg_agent.collection_queue.GATE_RATE_LIMIT_RETRY_BUFFER_SEC", 0.0)
        else:
            # The continuation finds every account flooded; the window is already open.
            client = pool.get_available_client.return_value[0]
            pool.get_available_client = AsyncMock(
                side_effect=[(client, _ACCOUNT), None, (client, _ACCOUNT)]
            )
            pool.get_stats_availability = AsyncMock(
                return_value=SimpleNamespace(
                    state="all_flooded",
                    retry_after_sec=600,
                    next_available_at_utc=datetime.now(timezone.utc) - timedelta(seconds=6),
                )
            )
        queue = CollectionQueue(collector, db)
        task_id = await queue.enqueue(stored, force=True)
        assert task_id is not None

        task = await _wait_task(db, task_id, settled=False)

        assert task.status == CollectionTaskStatus.COMPLETED
        assert task.messages_collected == 130
        # The gate refused the page after a pass saved fifteen; the flood stopped one before it read.
        assert requests == ([0, 5, 20] if deferred_by == "gate" else [0, 5])
        assert await _stored_message_ids(db, -100402) == list(range(1, 131))
        assert await _cursor(db, -100402) == 130
        assert _sent(bot) == []
        assert await _ledger(db, -100402) == []
    finally:
        if queue is not None:
            await queue.shutdown()
        await db.close()


# === a post that arrived after the initial collection began is not archive ===


@pytest.mark.anyio
async def test_a_cut_first_run_leaves_what_was_posted_since_its_start_to_the_regular_collection(
    tmp_path, monkeypatch
):
    """A post published while the initial collection waits to continue is not
    archive: the continuation reads up to it and stops. The next regular
    collection reads it, and notifies for it exactly once."""
    monkeypatch.setattr(CollectionQueue, "RETRY_PASS_DELAY_SEC", 0.3)
    db = await _queue_db(tmp_path)
    queue: CollectionQueue | None = None
    try:
        stored = await _seed_channel(db, -100403)
        await _add_rule(db)
        fresh: list = []

        def _answer(min_id: int) -> AsyncIterator:
            if min_id == 0:
                return _SilentAfterStream(_posts(1, 5))
            if min_id == 5:
                return AsyncIterMessages(_posts(6, 130) + fresh)
            return AsyncIterMessages(fresh)

        collector, _pool, bot, requests = _notifying_collector(db, _answer)
        queue = CollectionQueue(collector, db)
        _hold_at_deferral(monkeypatch, queue, db)
        task_id = await queue.enqueue(stored, force=True)
        assert task_id is not None
        waiting = await _wait_held_task(db, task_id)
        assert waiting.status == CollectionTaskStatus.PENDING  # the first pass is over; the task waits
        fresh.extend(_fresh(131))  # published now, while it waits
        queue.resume()

        task = await _wait_task(db, task_id, settled=False)

        assert task.status == CollectionTaskStatus.COMPLETED
        assert task.messages_collected == 130  # the archive; the fresh post is not part of it
        assert requests == [0, 5]
        assert await _stored_message_ids(db, -100403) == list(range(1, 131))
        assert await _cursor(db, -100403) == 130
        assert _sent(bot) == []
        assert await _ledger(db, -100403) == []

        regular_id = await queue.enqueue(stored, force=True)
        assert regular_id is not None

        task = await _wait_task(db, regular_id, settled=False)

        assert task.status == CollectionTaskStatus.COMPLETED
        assert task.messages_collected == 1
        assert requests == [0, 5, 130]
        assert _sent(bot) == [_one_match(-100403, 131)]
        assert await _ledger(db, -100403) == [131]
    finally:
        if queue is not None:
            await queue.shutdown()
        await db.close()


@pytest.mark.anyio
async def test_an_uninterrupted_first_run_leaves_what_was_posted_since_its_start_too(tmp_path):
    """The first run is not cut at all and still meets the post in its stream:
    the archive is read to its end, the post published since the task began is
    left alone, and the next regular collection notifies for it.

    The control keeps its meaning: the first run itself notifies for nothing."""
    db = await _queue_db(tmp_path)
    queue: CollectionQueue | None = None
    try:
        stored = await _seed_channel(db, -100406)
        await _add_rule(db)
        fresh: list = []

        def _answer(min_id: int) -> AsyncIterator:
            if min_id == 0:
                fresh.extend(_fresh(131))
                return AsyncIterMessages(_posts(1, 130) + fresh)
            return AsyncIterMessages(fresh)

        collector, _pool, bot, requests = _notifying_collector(db, _answer)
        queue = CollectionQueue(collector, db)
        task_id = await queue.enqueue(stored, force=True)
        assert task_id is not None

        task = await _wait_task(db, task_id, settled=False)

        assert task.status == CollectionTaskStatus.COMPLETED
        assert task.run_after is None  # one pass, never deferred
        assert task.messages_collected == 130
        assert requests == [0]
        assert await _stored_message_ids(db, -100406) == list(range(1, 131))
        assert await _cursor(db, -100406) == 130
        assert _sent(bot) == []
        assert await _ledger(db, -100406) == []

        regular_id = await queue.enqueue(stored, force=True)
        assert regular_id is not None

        task = await _wait_task(db, regular_id, settled=False)

        assert task.status == CollectionTaskStatus.COMPLETED
        assert requests == [0, 130]
        assert _sent(bot) == [_one_match(-100406, 131)]
        assert await _ledger(db, -100406) == [131]
    finally:
        if queue is not None:
            await queue.shutdown()
        await db.close()


# === the same first run under other names ===


@pytest.mark.anyio
async def test_a_cut_full_task_continues_without_notifying_either(tmp_path, monkeypatch):
    """A ``full`` task starts from the top like a first run. Cut short, it
    continues from the cursor (#2015) — and that continuation is archive too."""
    monkeypatch.setattr(CollectionQueue, "RETRY_PASS_DELAY_SEC", 0.0)
    db = await _queue_db(tmp_path)
    queue: CollectionQueue | None = None
    try:
        stored = await _seed_channel(db, -100404)
        await db.update_channel_last_id(-100404, 3)  # collected before; --full reads it all again
        await _add_rule(db)

        def _answer(min_id: int) -> AsyncIterator:
            return _SilentAfterStream(_posts(1, 5)) if min_id == 0 else AsyncIterMessages(_posts(6, 130))

        collector, _pool, bot, requests = _notifying_collector(db, _answer)
        queue = CollectionQueue(collector, db)
        task_id = await queue.enqueue(stored, force=True, full=True)
        assert task_id is not None

        task = await _wait_task(db, task_id, settled=False)

        assert task.status == CollectionTaskStatus.COMPLETED
        assert requests == [0, 5]
        payload = cast("dict[str, Any]", task.payload)
        assert payload["full"] is False  # the continuation is incremental, as before (#2015)
        assert "archive_until" in payload  # and still the same first run
        assert await _stored_message_ids(db, -100404) == list(range(1, 131))
        assert await _cursor(db, -100404) == 130
        assert _sent(bot) == []
        assert await _ledger(db, -100404) == []
    finally:
        if queue is not None:
            await queue.shutdown()
        await db.close()


@pytest.mark.anyio
async def test_an_ordinary_task_is_not_marked_and_notifies_as_before(tmp_path, monkeypatch):
    """A channel that already has a cursor: a cut pass and its continuation
    read new posts and notify for them (#2015, #1127) — as before. The row
    carries no mark."""
    monkeypatch.setattr(CollectionQueue, "RETRY_PASS_DELAY_SEC", 0.0)
    db = await _queue_db(tmp_path)
    queue: CollectionQueue | None = None
    try:
        stored = await _seed_channel(db, -100405)
        await db.update_channel_last_id(-100405, 130)
        await _add_rule(db)

        def _answer(min_id: int) -> AsyncIterator:
            return _SilentAfterStream(_posts(131, 135)) if min_id == 130 else AsyncIterMessages(_posts(136, 140))

        collector, _pool, bot, requests = _notifying_collector(db, _answer)
        queue = CollectionQueue(collector, db)
        task_id = await queue.enqueue(stored, force=True)
        assert task_id is not None

        task = await _wait_task(db, task_id, settled=False)

        assert task.status == CollectionTaskStatus.COMPLETED
        assert requests == [130, 135]
        assert _sent(bot) == [_many_matches(-100405, 5, 131), _many_matches(-100405, 5, 136)]
        assert await _ledger(db, -100405) == list(range(131, 141))
        assert "archive_until" not in cast("dict[str, Any]", task.payload)
        assert (await _stored(db, -100405)).archive_until is None  # the row carries none either
    finally:
        if queue is not None:
            await queue.shutdown()
        await db.close()


@pytest.mark.anyio
async def test_a_first_run_stays_one_through_its_own_flood_rotation(db):
    """A flood wait the collector rotates past inside one run does not make the
    next account's pass an ordinary collection: it reads the rest of the
    archive silently. Only the flood notice reaches the bot."""
    stored = await _seed_channel(db, -100407)
    await _add_rule(db)
    first, second = AsyncMock(), AsyncMock()
    for client in (first, second):
        client.get_entity = AsyncMock(return_value=SimpleNamespace())

    def _cut_by_flood(_entity, *, min_id=None, **_kwargs):
        async def _stream():
            for message in _posts(1, 5):
                yield message
            raise FloodWaitError(request=None, capture=600)

        return _stream()

    def _the_rest(_entity, *, min_id: int = 0, **_kwargs):
        return AsyncIterMessages(_posts(min_id + 1, 8))

    first.iter_messages = MagicMock(side_effect=_cut_by_flood)
    second.iter_messages = MagicMock(side_effect=_the_rest)
    pool = make_mock_pool(
        get_available_client=AsyncMock(side_effect=[(first, "+70001"), (second, "+70002")])
    )
    pool.clients = {"+70001": first, "+70002": second}
    bot = AsyncMock()
    collector = Collector(
        pool, db, SchedulerConfig(delay_between_requests_sec=0, max_flood_wait_sec=10), bot
    )

    count = await collector.collect_single_channel(stored, force=True)

    assert count == 8
    assert await _stored_message_ids(db, -100407) == list(range(1, 9))
    assert await _cursor(db, -100407) == 8
    assert len(_sent(bot)) == 1  # the flood notice, and nothing else
    assert "rotating" in _sent(bot)[0]
    assert await _ledger(db, -100407) == []


# === the mark lives on the channel row ===


@pytest.mark.anyio
async def test_the_mark_is_on_the_channel_before_the_first_pass_ends(tmp_path):
    """Written on the channel before the first pass reads, not when it is
    deferred: a worker that stops in the middle of the pass leaves the mark
    where the next pass finds it. The task row carries no mark of its own."""
    db = await _queue_db(tmp_path)
    gate = asyncio.Event()
    queue: CollectionQueue | None = None
    try:
        stored = await _seed_channel(db, -100408)
        collector, _pool, _bot, requests = _notifying_collector(
            db, lambda _min_id: _Held(gate), stream_timeout=0
        )
        queue = CollectionQueue(collector, db)
        before = datetime.now(timezone.utc)
        task_id = await queue.enqueue(stored, force=True)
        assert task_id is not None

        await _wait_until(lambda: requests == [0])  # the first pass is reading

        mark = (await _stored(db, -100408)).archive_until
        assert mark is not None and mark >= before  # the moment the pass began
        task = await db.get_collection_task(task_id)
        assert task is not None
        assert task.status == CollectionTaskStatus.RUNNING
        assert "archive_until" not in cast("dict[str, Any]", task.payload)

        gate.set()
        task = await _wait_task(db, task_id, settled=False)
        assert task.status == CollectionTaskStatus.COMPLETED
    finally:
        gate.set()
        if queue is not None:
            await queue.shutdown()
        await db.close()


@pytest.mark.anyio
async def test_the_mark_survives_a_restart_between_passes(tmp_path, monkeypatch):
    """The mark lives on the task row, not in the queue: a worker that starts
    while the task waits continues it as the first run it is."""
    monkeypatch.setattr(CollectionQueue, "RETRY_PASS_DELAY_SEC", 0.3)
    db = await _queue_db(tmp_path)
    queues: list[CollectionQueue] = []
    try:
        stored = await _seed_channel(db, -100409)
        await _add_rule(db)

        def _answer(min_id: int) -> AsyncIterator:
            return _SilentAfterStream(_posts(1, 100)) if min_id == 0 else AsyncIterMessages(_posts(101, 130))

        collector, _pool, first_bot, _requests = _notifying_collector(db, _answer)
        first_queue = CollectionQueue(collector, db)
        queues.append(first_queue)
        _hold_at_deferral(monkeypatch, first_queue, db)
        task_id = await first_queue.enqueue(stored, force=True)
        assert task_id is not None
        waiting = await _wait_held_task(db, task_id)
        assert waiting.status == CollectionTaskStatus.PENDING  # held: the continuation is the next worker's
        assert waiting.messages_collected == 100
        await first_queue.shutdown()
        queues.remove(first_queue)

        collector, _pool, second_bot, _requests = _notifying_collector(db, _answer)
        second_queue = CollectionQueue(collector, db)
        queues.append(second_queue)
        await second_queue.requeue_startup_tasks()

        task = await _wait_task(db, task_id, settled=False)

        assert task.status == CollectionTaskStatus.COMPLETED
        assert task.messages_collected == 130
        assert await _stored_message_ids(db, -100409) == list(range(1, 131))
        assert _sent(first_bot) == []
        assert _sent(second_bot) == []
        assert await _ledger(db, -100409) == []
    finally:
        for running in queues:
            await running.shutdown()
        await db.close()


@pytest.mark.anyio
@pytest.mark.parametrize("cursor", [0, 3], ids=["first-pass", "continuation"])
async def test_a_marked_pass_reads_nothing_posted_at_its_mark(db, cursor):
    """The collector's side of the rule, without a queue: a pass that carries
    the mark reads what was posted before it and stops at the first post that
    was not — in the first pass and in a continuation alike."""
    await _seed_channel(db, -100410)
    await db.update_channel_last_id(-100410, cursor)
    stored = await db.get_channel_by_channel_id(-100410)
    assert stored is not None
    await _add_rule(db)
    mark = datetime.now(timezone.utc) - timedelta(hours=1)
    archive = _posts(cursor + 1, cursor + 2, date=mark - timedelta(seconds=1))
    at_the_mark = _posts(cursor + 3, cursor + 3, date=mark)
    after_the_mark = _posts(cursor + 4, cursor + 4, date=mark + timedelta(seconds=1))
    history = archive + at_the_mark + after_the_mark
    collector, _pool, bot, _requests = _notifying_collector(db, lambda _min_id: AsyncIterMessages(history))

    count = await collector.collect_single_channel(stored, force=True, archive_until=mark)

    assert count == 2
    assert await _stored_message_ids(db, -100410) == [cursor + 1, cursor + 2]
    assert await _cursor(db, -100410) == cursor + 2
    assert _sent(bot) == []
    assert await _ledger(db, -100410) == []


@pytest.mark.anyio
@pytest.mark.parametrize("entry", ["repository", "bundle", "facade"])
async def test_a_status_update_can_carry_the_mark_on_every_road_to_the_row(db, entry):
    """The queue stores the mark together with the status the first pass
    starts with. Whichever layer writes that status, the payload goes with it."""
    entries = {
        "repository": db.repos.tasks,
        "bundle": ChannelBundle.from_database(db),
        "facade": db,
    }
    task_id = await db.repos.tasks.create_collection_task(-100411, "Marked")
    mark = {"archive_until": "2026-12-06T00:00:00+00:00"}

    await entries[entry].update_collection_task(task_id, CollectionTaskStatus.RUNNING, payload=mark)

    task = await db.get_collection_task(task_id)
    assert task is not None
    assert task.status == CollectionTaskStatus.RUNNING
    assert task.payload == mark


# === the rescan does not send what the first run read (#2159) ===


@pytest.mark.anyio
async def test_two_new_posts_after_a_first_run_are_two_notifications(tmp_path):
    """#2159, the issue's own run: 200 posts of the last hour and a rule every
    one of them matches. The first run is silent — and the archive stays
    unsent: two new posts, one per pass, are two notifications, one for each
    post. The rescan that retries a failed send re-presents neither the
    archive nor the post it already sent."""
    db = await _queue_db(tmp_path)
    try:
        stored = await _seed_channel(db, -100420)
        await _add_rule(db)
        history = _posts(1, 200, date=datetime.now(timezone.utc) - timedelta(hours=1))
        collector, _pool, bot, _requests = _notifying_collector(db, _above(history))

        first = await collector.collect_single_channel(stored, force=True)
        history += _fresh(201)
        second = await collector.collect_single_channel(await _stored(db, -100420), force=True)
        history += _fresh(202)
        third = await collector.collect_single_channel(await _stored(db, -100420), force=True)

        assert (first, second, third) == (200, 1, 1)
        assert _sent(bot) == [_one_match(-100420, 201), _one_match(-100420, 202)]
        assert await _ledger(db, -100420) == [201, 202]
    finally:
        await db.close()


@pytest.mark.anyio
async def test_a_failed_send_is_still_retried_by_the_rescan(tmp_path):
    """The rescan keeps its contract (#838/1): a send that failed is retried on
    the next pass, next to what that pass collected. The first run's mark cuts
    the archive out of the rescan — and nothing after the mark."""
    db = await _queue_db(tmp_path)
    try:
        stored = await _seed_channel(db, -100421)
        await _add_rule(db)
        history = _posts(1, 130)
        collector, _pool, bot, _requests = _notifying_collector(db, _above(history))
        bot.notify = AsyncMock(side_effect=[True, False, True])

        await collector.collect_single_channel(stored, force=True)
        for message_id in (131, 132, 133):
            history += _fresh(message_id)
            await collector.collect_single_channel(await _stored(db, -100421), force=True)

        assert _sent(bot) == [
            _one_match(-100421, 131),
            _one_match(-100421, 132),  # the send that failed
            _many_matches(-100421, 2, 133),  # retried with the next pass's own post
        ]
        assert await _ledger(db, -100421) == [131, 132, 133]
    finally:
        await db.close()


@pytest.mark.anyio
@pytest.mark.parametrize(
    "cut", [ConnectionError("connection reset"), _gate_refusal()], ids=["connection", "gate"]
)
async def test_a_pass_an_exception_cuts_short_still_notifies_for_what_it_saved(db, cut):
    """A pass an exception cuts short — the network dropped, the gate refused
    the next page — saved its posts before it failed. They are checked against
    the rules like any pass's: the next pass starts above them and never reads
    them again."""
    await _seed_channel(db, -100422)
    await db.update_channel_last_id(-100422, 130)  # collected long ago: an ordinary pass
    await _add_rule(db)
    collector, _pool, bot, _requests = _notifying_collector(
        db, lambda _min_id: _CutByLimit(_posts(131, 135), cut)
    )

    with pytest.raises(type(cut)):
        await collector.collect_single_channel(await _stored(db, -100422), force=True)

    assert await _stored_message_ids(db, -100422) == list(range(131, 136))
    assert await _cursor(db, -100422) == 135
    assert _sent(bot) == [_many_matches(-100422, 5, 131)]
    assert await _ledger(db, -100422) == list(range(131, 136))


# === a check that fails itself does not stand in for the pass (#2172) ===

_UNREADABLE = "no such table: search_queries"  # the owner's live fault: the rules table was renamed
_CHECK_FAILED = "the notification check failed"
# What the check fails with: the owner's live fault, and a failure of the check's own.
_FAULTS = [sqlite3.OperationalError(_UNREADABLE), RuntimeError("matcher bug")]


def _unreadable_rules(monkeypatch, db: Database, fault: Exception = _FAULTS[0]) -> None:
    """The notification rules cannot be read — once: the check itself fails
    with ``fault``, as it did in the owner's live run."""
    read = db.get_notification_queries
    refused: list[int] = [1]

    async def _unreadable(active_only: bool = True) -> list[SearchQuery]:
        if refused:
            refused.pop()
            raise fault
        return await read(active_only)

    monkeypatch.setattr(db, "get_notification_queries", _unreadable)


def _check_failures(caplog) -> list[str]:
    """What the collector logged about a notification check that failed."""
    return [record.getMessage() for record in caplog.records if _CHECK_FAILED in record.getMessage()]


def _errors_written(monkeypatch, db: Database) -> list[str | None]:
    """Every error the queue writes to a task row, in order — a flash between
    two writes is on the list like a reason that stays."""
    real = db.repos.tasks.update_collection_task
    written: list[str | None] = []

    async def _recording(task_id, status, *args, **kwargs):
        written.append(kwargs.get("error", args[1] if len(args) > 1 else None))
        return await real(task_id, status, *args, **kwargs)

    monkeypatch.setattr(db.repos.tasks, "update_collection_task", _recording)
    return written


async def _ordinary_pass_the_rules_cannot_check(
    tmp_path, monkeypatch, answer: Callable[[int], AsyncIterator]
) -> tuple[Database, Collector, MagicMock, AsyncMock, list[int]]:
    """A channel collected up to 130, a rule every new post matches — and a
    notification check that cannot read the rules once (#2172)."""
    db = await _queue_db(tmp_path)
    await _seed_channel(db, -100471)
    await db.update_channel_last_id(-100471, 130)  # collected up to here: an ordinary pass
    await _add_rule(db)
    collector, pool, bot, requests = _notifying_collector(db, answer)
    _unreadable_rules(monkeypatch, db)
    return db, collector, pool, bot, requests


@pytest.mark.anyio
@pytest.mark.parametrize("fault", _FAULTS, ids=["database", "bug"])
@pytest.mark.parametrize("cut", ["connection", "idle", "cursor"])
async def test_a_failed_check_does_not_stand_in_for_what_ended_the_pass(db, monkeypatch, caplog, cut, fault):
    """The issue's table, pass by pass: a pass saves five posts under a rule,
    ends before the end of the history — and its check fails, on the database
    or on a fault of its own.

    The caller still gets what ended the pass, never the check's error in its
    place, and one log line names both. Nothing reaches the bot."""
    await _seed_channel(db, -100471)
    await db.update_channel_last_id(-100471, 130)
    await _add_rule(db)
    drops = ConnectionError("connection reset")
    full_disk = OSError(28, "No space left on device")
    ended = {
        "connection": (
            ConnectionError, lambda: _CutByLimit(_posts(131, 135), drops), False,
            "ConnectionError: connection reset",
        ),
        "idle": (
            CollectionStreamIdleError, lambda: _SilentAfterStream(_posts(131, 135)), False,
            "the stream went silent",
        ),
        "cursor": (
            CollectionPersistenceError, lambda: AsyncIterMessages(_posts(131, 135)), True,
            "could not be moved to 135",
        ),
    }
    expected, stream, cursor_refused, own_reason = ended[cut]
    if cursor_refused:
        monkeypatch.setattr(db, "update_channel_last_id", AsyncMock(side_effect=full_disk))
    collector, _pool, bot, _requests = _notifying_collector(db, lambda _min_id: stream())
    _unreadable_rules(monkeypatch, db, fault)

    with caplog.at_level(logging.ERROR, logger="tg_agent.telegram.collector"):
        with pytest.raises(expected):
            await collector.collect_single_channel(await _stored(db, -100471), force=True)

    assert await _stored_message_ids(db, -100471) == list(range(131, 136))
    assert _sent(bot) == []
    assert await _ledger(db, -100471) == []
    lines = _check_failures(caplog)
    assert len(lines) == 1
    assert own_reason in lines[0]
    assert str(fault) in lines[0]


@pytest.mark.anyio
async def test_the_queue_reconnects_after_a_dropped_connection_the_check_could_not_hide(
    tmp_path, monkeypatch, caplog
):
    """The issue's first row, through the queue: the network dropped after
    five posts, and the check could not read the rules.

    The queue reads a dropped connection — its reconnect branch runs, and the
    same task ends `completed` — not the check's database error, which took it
    down the generic retry with no reconnect."""
    monkeypatch.setattr(CollectionQueue, "RETRY_PASS_DELAY_SEC", 0.3)

    def _answer(min_id: int) -> AsyncIterator:
        # The first pass loses the connection after five posts; the second reads above them.
        if min_id == 130:
            return _CutByLimit(_posts(131, 135), ConnectionError("connection reset"))
        return AsyncIterMessages([])

    db, collector, pool, _bot, requests = await _ordinary_pass_the_rules_cannot_check(
        tmp_path, monkeypatch, _answer
    )
    pool.reconnect_phone = AsyncMock(return_value=True)
    errors = _errors_written(monkeypatch, db)
    queue: CollectionQueue | None = None
    try:
        with caplog.at_level(logging.ERROR, logger="tg_agent.telegram.collector"):
            queue = CollectionQueue(collector, db)
            task_id = await queue.enqueue(await _stored(db, -100471), force=True)
            assert task_id is not None
            task = await _wait_task(db, task_id, settled=False)

        assert pool.reconnect_phone.await_count == 1  # the branch for a dropped connection
        assert requests == [130, 135]
        assert task.status == CollectionTaskStatus.COMPLETED
        assert task.messages_collected == 5
        assert task.error is None
        assert [error for error in errors if error] == []  # the row was never given the check's error
        lines = _check_failures(caplog)
        assert len(lines) == 1
        assert "ConnectionError: connection reset" in lines[0]
        assert _UNREADABLE in lines[0]
    finally:
        if queue is not None:
            await queue.shutdown()
        await db.close()


@pytest.mark.anyio
async def test_the_queue_continues_an_idle_pass_the_check_could_not_hide(tmp_path, monkeypatch, caplog):
    """The second row: the stream went silent after five posts, and the check
    could not read the rules. The task is deferred by the idle timeout — the
    note says so — and the same task continues from the saved place."""
    monkeypatch.setattr(CollectionQueue, "RETRY_PASS_DELAY_SEC", 0.3)

    def _answer(min_id: int) -> AsyncIterator:
        # The first pass goes silent after five posts; the second reads above them.
        if min_id == 130:
            return _SilentAfterStream(_posts(131, 135))
        return AsyncIterMessages([])

    db, collector, _pool, _bot, requests = await _ordinary_pass_the_rules_cannot_check(
        tmp_path, monkeypatch, _answer
    )
    errors = _errors_written(monkeypatch, db)
    queue: CollectionQueue | None = None
    try:
        with caplog.at_level(logging.ERROR, logger="tg_agent.telegram.collector"):
            queue = CollectionQueue(collector, db)
            _hold_at_deferral(monkeypatch, queue, db)
            task_id = await queue.enqueue(await _stored(db, -100471), force=True)
            assert task_id is not None
            waiting = await _wait_task(db, task_id, settled=True)

            assert waiting.status == CollectionTaskStatus.PENDING
            assert "таймаутом простоя" in (waiting.note or "")  # the idle timeout, not a generic retry
            assert "сохранено 5 сообщ." in (waiting.note or "")
            assert waiting.messages_collected == 5

            queue.resume()
            task = await _wait_task(db, task_id, settled=False)

        assert requests == [130, 135]
        assert task.status == CollectionTaskStatus.COMPLETED
        assert task.messages_collected == 5
        assert task.error is None
        assert [error for error in errors if error] == []
        lines = _check_failures(caplog)
        assert len(lines) == 1
        assert "the stream went silent" in lines[0]
        assert _UNREADABLE in lines[0]
    finally:
        if queue is not None:
            await queue.shutdown()
        await db.close()


@pytest.mark.anyio
async def test_the_queue_fails_a_pass_whose_cursor_did_not_move_for_its_own_reason(tmp_path, monkeypatch, caplog):
    """The third row: the posts are stored, the cursor write is refused for
    good, and the check could not read the rules. The task ends `failed` with
    the write's reason at once — not read again for the check's error."""
    monkeypatch.setattr(CollectionQueue, "RETRY_PASS_DELAY_SEC", 0.3)
    db, collector, _pool, bot, requests = await _ordinary_pass_the_rules_cannot_check(
        tmp_path, monkeypatch, _above(_posts(131, 135))
    )
    monkeypatch.setattr(db, "update_channel_last_id", AsyncMock(side_effect=OSError(28, "No space left on device")))
    errors = _errors_written(monkeypatch, db)
    queue: CollectionQueue | None = None
    try:
        with caplog.at_level(logging.ERROR, logger="tg_agent.telegram.collector"):
            queue = CollectionQueue(collector, db)
            task_id = await queue.enqueue(await _stored(db, -100471), force=True)
            assert task_id is not None
            task = await _wait_task(db, task_id, settled=False)

        assert requests == [130]  # no retry pass over the check's error
        assert task.status == CollectionTaskStatus.FAILED
        assert task.run_after is None
        assert task.error is not None and task.error.startswith("Write failed: ")
        assert "could not be moved to 135" in task.error
        # The write's reason is the only one the row was ever given.
        assert [error for error in errors if error] == [task.error]
        assert task.messages_collected == 5
        assert _sent(bot) == []
        lines = _check_failures(caplog)
        assert len(lines) == 1
        assert "could not be moved to 135" in lines[0]
        assert _UNREADABLE in lines[0]
    finally:
        if queue is not None:
            await queue.shutdown()
        await db.close()


@pytest.mark.anyio
async def test_the_queue_completes_a_regular_pass_whose_check_failed(tmp_path, monkeypatch, caplog):
    """The regular exit: the posts are stored and the cursor moved, and the
    check could not read the rules.

    The pass is over — the task ends `completed` with its count and the
    failure is in the log. No retry pass reads the channel again: it starts
    above the posts the check missed, so it could not check them either."""
    monkeypatch.setattr(CollectionQueue, "RETRY_PASS_DELAY_SEC", 0.3)
    db, collector, _pool, _bot, requests = await _ordinary_pass_the_rules_cannot_check(
        tmp_path, monkeypatch, _above(_posts(131, 135))
    )
    errors = _errors_written(monkeypatch, db)
    queue: CollectionQueue | None = None
    try:
        with caplog.at_level(logging.ERROR, logger="tg_agent.telegram.collector"):
            queue = CollectionQueue(collector, db)
            task_id = await queue.enqueue(await _stored(db, -100471), force=True)
            assert task_id is not None
            task = await _wait_task(db, task_id, settled=False)

        assert task.status == CollectionTaskStatus.COMPLETED
        assert task.messages_collected == 5
        assert task.error is None
        assert task.note is None
        assert task.run_after is None
        assert requests == [130]
        assert await _cursor(db, -100471) == 135
        assert [error for error in errors if error] == []
        lines = _check_failures(caplog)
        assert len(lines) == 1
        assert "it reports no failure" in lines[0]
        assert _UNREADABLE in lines[0]
    finally:
        if queue is not None:
            await queue.shutdown()
        await db.close()


@pytest.mark.anyio
async def test_a_pass_that_reads_on_is_not_logged_as_one_that_read_to_the_end(db, monkeypatch, caplog):
    """The check runs after every round of a pass, and most rounds end with no
    verdict at all. This one is cut by a flush the database refused, stores
    the batch when the stream ends and reads the tail (#2160).

    The line about its failed check claims no end of the history — the tail
    was not requested yet — and no failure: there is none. The next round's
    check runs as usual."""
    await _seed_channel(db, -100473)
    await db.update_channel_last_id(-100473, 130)
    await _add_rule(db)
    monkeypatch.setattr("tg_agent.telegram.collector_mixins.stream.MESSAGE_FLUSH_BATCH_SIZE", 2)
    collector, _pool, bot, requests = _notifying_collector(db, _above(_posts(131, 136)))
    _busy_database(monkeypatch, db, left=1, after=1)  # the second batch; its leftover flush stores it
    _unreadable_rules(monkeypatch, db)

    with caplog.at_level(logging.ERROR, logger="tg_agent.telegram.collector"):
        count = await collector.collect_single_channel(await _stored(db, -100473), force=True)

    assert count == 6
    assert requests == [130, 134]  # the tail was requested from where the leftover flush moved the cursor
    lines = _check_failures(caplog)
    assert len(lines) == 1
    assert "it reports no failure" in lines[0]
    assert "read to the end" not in lines[0]
    assert _UNREADABLE in lines[0]  # both causes, as on every other exit
    assert _sent(bot) == [_many_matches(-100473, 2, 135)]  # the tail's round checked as usual


# === the archive is the channel's, whoever reads it (#2164) ===


@pytest.mark.anyio
async def test_the_archive_stays_archive_for_the_next_task_after_a_failed_one(tmp_path, monkeypatch):
    """#2164, the first path: the first run's task is cut three times, saves 15
    of 130 posts and ends ``failed``. The next task of the channel reads the
    other 115 — as archive: nothing to the bot, nothing in the ledger. The new
    post after them is one notification."""
    monkeypatch.setattr(CollectionQueue, "RETRY_PASS_DELAY_SEC", 0.0)
    db = await _queue_db(tmp_path)
    queue: CollectionQueue | None = None
    try:
        stored = await _seed_channel(db, -100423)
        await _add_rule(db)
        fresh: list = []

        def _answer(min_id: int) -> AsyncIterator:
            if min_id < 15:  # the first task: five posts, then silence — three times
                return _SilentAfterStream(_posts(min_id + 1, min_id + 5))
            if min_id == 15:
                return AsyncIterMessages(_posts(16, 130))
            if not fresh:
                fresh.extend(_fresh(131))
            return AsyncIterMessages(fresh)

        collector, _pool, bot, requests = _notifying_collector(db, _answer)
        queue = CollectionQueue(collector, db)

        first = await queue.enqueue(stored, force=True)
        assert first is not None
        task = await _wait_task(db, first, settled=False)
        assert task.status == CollectionTaskStatus.FAILED
        assert task.messages_collected == 15

        second = await queue.enqueue(stored, force=True)
        assert second is not None
        task = await _wait_task(db, second, settled=False)
        assert task.status == CollectionTaskStatus.COMPLETED
        assert task.messages_collected == 115
        assert requests == [0, 5, 10, 15]
        assert await _stored_message_ids(db, -100423) == list(range(1, 131))
        assert _sent(bot) == []
        assert await _ledger(db, -100423) == []

        third = await queue.enqueue(stored, force=True)
        assert third is not None
        task = await _wait_task(db, third, settled=False)
        assert task.status == CollectionTaskStatus.COMPLETED
        assert task.messages_collected == 1
        assert _sent(bot) == [_one_match(-100423, 131)]
        assert await _ledger(db, -100423) == [131]
        assert "archive_until" not in cast("dict[str, Any]", task.payload)  # the mark is the channel's
    finally:
        if queue is not None:
            await queue.shutdown()
        await db.close()


@pytest.mark.anyio
async def test_the_archive_stays_archive_for_the_next_task_after_a_cancelled_one(tmp_path, monkeypatch):
    """#2164, the second path: the operator cancels the first run's task while
    it waits to continue. The archive is no less archive for that: the next
    task reads its 125 posts in silence, and the new post is one notification."""
    monkeypatch.setattr(CollectionQueue, "RETRY_PASS_DELAY_SEC", 60.0)
    db = await _queue_db(tmp_path)
    queue: CollectionQueue | None = None
    try:
        stored = await _seed_channel(db, -100424)
        await _add_rule(db)
        fresh: list = []

        def _answer(min_id: int) -> AsyncIterator:
            if min_id == 0:
                return _SilentAfterStream(_posts(1, 5))
            if min_id == 5:
                return AsyncIterMessages(_posts(6, 130))
            if not fresh:
                fresh.extend(_fresh(131))
            return AsyncIterMessages(fresh)

        collector, _pool, bot, requests = _notifying_collector(db, _answer)
        queue = CollectionQueue(collector, db)
        first = await queue.enqueue(stored, force=True)
        assert first is not None
        waiting = await _wait_task(db, first, settled=True)  # cut after five posts; it waits

        assert waiting.messages_collected == 5
        assert await queue.cancel_task(first) is True

        second = await queue.enqueue(stored, force=True)
        assert second is not None
        task = await _wait_task(db, second, settled=False)
        assert task.status == CollectionTaskStatus.COMPLETED
        assert task.messages_collected == 125
        assert requests == [0, 5]
        assert await _stored_message_ids(db, -100424) == list(range(1, 131))
        assert _sent(bot) == []
        assert await _ledger(db, -100424) == []

        third = await queue.enqueue(stored, force=True)
        assert third is not None
        task = await _wait_task(db, third, settled=False)
        assert task.status == CollectionTaskStatus.COMPLETED
        assert task.messages_collected == 1
        assert _sent(bot) == [_one_match(-100424, 131)]
        assert await _ledger(db, -100424) == [131]
    finally:
        if queue is not None:
            await queue.shutdown()
        await db.close()


@pytest.mark.anyio
async def test_the_archive_stays_archive_for_the_next_task_after_an_abandoned_full_one(
    tmp_path, monkeypatch
):
    """#2164 on the ``full`` road: a ``full`` task on a channel that was never
    collected is cut short and cancelled while it waits. The next task reads
    the other 125 posts as archive — silently — and the new post is one
    notification."""
    monkeypatch.setattr(CollectionQueue, "RETRY_PASS_DELAY_SEC", 60.0)
    db = await _queue_db(tmp_path)
    queue: CollectionQueue | None = None
    try:
        stored = await _seed_channel(db, -100432)
        await _add_rule(db)
        fresh: list = []

        def _answer(min_id: int) -> AsyncIterator:
            if min_id == 0:
                return _SilentAfterStream(_posts(1, 5))
            if min_id == 5:
                return AsyncIterMessages(_posts(6, 130))
            if not fresh:
                fresh.extend(_fresh(131))
            return AsyncIterMessages(fresh)

        collector, _pool, bot, requests = _notifying_collector(db, _answer)
        queue = CollectionQueue(collector, db)
        first = await queue.enqueue(stored, force=True, full=True)
        assert first is not None
        waiting = await _wait_task(db, first, settled=True)  # cut after five posts; it waits

        assert waiting.messages_collected == 5
        assert await queue.cancel_task(first) is True

        second = await queue.enqueue(stored, force=True)
        assert second is not None
        task = await _wait_task(db, second, settled=False)
        assert task.status == CollectionTaskStatus.COMPLETED
        assert task.messages_collected == 125
        assert requests == [0, 5]
        assert await _stored_message_ids(db, -100432) == list(range(1, 131))
        assert _sent(bot) == []
        assert await _ledger(db, -100432) == []

        third = await queue.enqueue(stored, force=True)
        assert third is not None
        task = await _wait_task(db, third, settled=False)
        assert task.status == CollectionTaskStatus.COMPLETED
        assert task.messages_collected == 1
        assert _sent(bot) == [_one_match(-100432, 131)]
        assert await _ledger(db, -100432) == [131]
    finally:
        if queue is not None:
            await queue.shutdown()
        await db.close()


@pytest.mark.anyio
async def test_a_refused_flush_inside_an_archive_pass_reads_on_silently(tmp_path, monkeypatch):
    """The path PR #2168 opened, under the boundary: the database refuses a
    batch of a pass that reads the archive, the leftover flush stores it, and
    the pass goes round again for the tail. That round reads under the same
    boundary — nothing of the archive reaches the bot."""
    monkeypatch.setattr("tg_agent.telegram.collector_mixins.stream.MESSAGE_FLUSH_BATCH_SIZE", 2)
    db = await _queue_db(tmp_path)
    queue: CollectionQueue | None = None
    try:
        stored = await _seed_channel(db, -100434)
        # An initial collection cut after five posts: the rest is its archive.
        await db.update_channel_last_id(-100434, 5)
        await db.repos.channels.set_channel_archive_until(-100434, datetime(2025, 1, 2, tzinfo=timezone.utc))
        await _add_rule(db)
        collector, _pool, bot, requests = _notifying_collector(
            db, lambda min_id: AsyncIterMessages(_posts(min_id + 1, 11))
        )
        _busy_database(monkeypatch, db, left=1)
        queue = CollectionQueue(collector, db)
        task_id = await queue.enqueue(stored, force=True)
        assert task_id is not None

        task = await _wait_task(db, task_id, settled=False)

        assert task.status == CollectionTaskStatus.COMPLETED
        assert task.messages_collected == 6
        assert requests == [5, 7]  # the first batch refused, stored by the leftover flush; the tail read on
        assert await _cursor(db, -100434) == 11
        assert _sent(bot) == []
        assert await _ledger(db, -100434) == []
    finally:
        if queue is not None:
            await queue.shutdown()
        await db.close()


@pytest.mark.anyio
async def test_the_archive_stays_archive_for_the_next_task_after_an_unwritten_pass(tmp_path, monkeypatch):
    """#2164, a path the issue read off the code: a continuation of the first
    run cannot move the cursor (#2149) and the task ends ``failed`` at once —
    130 posts stored, the cursor still at five. The next task reads over what
    is stored and the rest as archive, silently; the new post is one
    notification."""
    monkeypatch.setattr(CollectionQueue, "RETRY_PASS_DELAY_SEC", 0.0)
    db = await _queue_db(tmp_path)
    queue: CollectionQueue | None = None
    try:
        stored = await _seed_channel(db, -100429)
        await _add_rule(db)
        fresh: list = []

        def _answer(min_id: int) -> AsyncIterator:
            if min_id == 0:
                return _SilentAfterStream(_posts(1, 5))
            if min_id == 5:
                return AsyncIterMessages(_posts(6, 130))
            if not fresh:
                fresh.extend(_fresh(131))
            return AsyncIterMessages(fresh)

        collector, _pool, bot, requests = _notifying_collector(db, _answer)
        write = db.update_channel_last_id
        full_disk_for: list[int] = [130]  # the one cursor write the disk refuses

        async def _move_cursor(channel_id: int, last_id: int) -> None:
            if last_id in full_disk_for:
                full_disk_for.remove(last_id)
                raise OSError(28, "No space left on device")
            await write(channel_id, last_id)

        monkeypatch.setattr(db, "update_channel_last_id", _move_cursor)
        queue = CollectionQueue(collector, db)
        first = await queue.enqueue(stored, force=True)
        assert first is not None

        task = await _wait_task(db, first, settled=False)
        assert task.status == CollectionTaskStatus.FAILED
        assert "last_collected_id could not be moved" in (task.error or "")
        assert await _cursor(db, -100429) == 5  # the posts are stored; the cursor is not past them

        second = await queue.enqueue(stored, force=True)
        assert second is not None
        task = await _wait_task(db, second, settled=False)
        assert task.status == CollectionTaskStatus.COMPLETED
        assert task.messages_collected == 125
        assert requests == [0, 5, 5]
        assert await _cursor(db, -100429) == 130
        assert _sent(bot) == []
        assert await _ledger(db, -100429) == []

        third = await queue.enqueue(stored, force=True)
        assert third is not None
        task = await _wait_task(db, third, settled=False)
        assert task.status == CollectionTaskStatus.COMPLETED
        assert task.messages_collected == 1
        assert _sent(bot) == [_one_match(-100429, 131)]
        assert await _ledger(db, -100429) == [131]
    finally:
        if queue is not None:
            await queue.shutdown()
        await db.close()


@pytest.fixture
def collect_cli(cli_db, cli_init_patch):
    """``collect --channel-id`` without a daemon: this process collects itself."""
    with cli_init_patch(cli_db, "tg_agent.cli.commands.collect.runtime.init_db"):
        yield cli_db


def test_a_rerun_without_a_daemon_reads_the_rest_of_the_archive_in_silence(collect_cli, capsys):
    """#2164, the third path — the one the command itself points to. A cut
    ``collect --channel-id`` exits 1 and says to rerun it from the saved place.
    That rerun reads the other 125 posts of the archive silently, and the new
    post after them is one notification."""
    db = collect_cli
    asyncio.run(db.add_channel(Channel(channel_id=-100425, title="Cut Short")))
    asyncio.run(_add_rule(db))
    history = _posts(6, 130)

    def _answer(min_id: int) -> AsyncIterator:
        return _SilentAfterStream(_posts(1, 5)) if min_id == 0 else _above(history)(min_id)

    collector, pool, bot, _requests = _notifying_collector(db, _answer)
    patch_pool, patch_collector = _no_daemon_patches("tg_agent.cli.commands.collect", collector, pool)
    with patch_pool, patch_collector:
        from tg_agent.cli.commands.collect import collect_impl

        with pytest.raises(typer.Exit) as excinfo:
            asyncio.run(collect_impl("config.yaml", channel_id=-100425))
        assert excinfo.value.exit_code == 1
        assert "rerun the command to continue from the saved place" in capsys.readouterr().err

        asyncio.run(collect_impl("config.yaml", channel_id=-100425))  # the rerun the advice names
        history += _fresh(131)
        asyncio.run(collect_impl("config.yaml", channel_id=-100425))

    out = capsys.readouterr().out
    assert "Collected 125 messages from channel -100425" in out
    assert "Collected 1 messages from channel -100425" in out
    assert _sent(bot) == [_one_match(-100425, 131)]
    _ensure_db_open(db)
    assert asyncio.run(_stored_message_ids(db, -100425)) == list(range(1, 132))
    assert asyncio.run(_ledger(db, -100425)) == [131]


# === the boundary is a date, and full runs are not first runs ===


@pytest.mark.anyio
async def test_a_post_brought_in_with_an_old_date_is_a_new_post_once_the_first_run_is_over(db):
    """The boundary is a date, and a post brought into the channel from
    elsewhere may carry one older than it. While the first run's archive is
    being read that is the boundary's limit (issue #2164); once the channel's
    first regular pass stored a post of its own, such a post is what it is — a
    new post, notified like any other."""
    await _seed_channel(db, -100426)
    await db.repos.channels.set_channel_archive_until(-100426, datetime(2025, 1, 2, tzinfo=timezone.utc))
    await db.update_channel_last_id(-100426, 100)
    await _add_rule(db)
    history = _fresh(101)
    collector, _pool, bot, _requests = _notifying_collector(db, _above(history))

    assert await collector.collect_single_channel(await _stored(db, -100426), force=True) == 1
    history += _posts(102, 102) + _fresh(103)  # 102 is dated 2025: before the boundary

    assert await collector.collect_single_channel(await _stored(db, -100426), force=True) == 2
    assert _sent(bot) == [_one_match(-100426, 101), _many_matches(-100426, 2, 102)]
    assert await _ledger(db, -100426) == [101, 102, 103]


@pytest.mark.anyio
async def test_a_cut_full_task_reads_to_its_own_mark_over_an_older_boundary(tmp_path, monkeypatch):
    """A ``full`` task on a channel that still has the boundary of an earlier
    initial collection. The task's mark is the later one: its continuation
    reads up to it — a post after the channel's boundary but before the task's
    mark is the task's archive — and the boundary is not where a ``full`` task
    stops."""
    monkeypatch.setattr(CollectionQueue, "RETRY_PASS_DELAY_SEC", 0.0)
    db = await _queue_db(tmp_path)
    queue: CollectionQueue | None = None
    try:
        stored = await _seed_channel(db, -100430)
        await db.update_channel_last_id(-100430, 3)  # collected before; --full reads it all again
        await db.repos.channels.set_channel_archive_until(-100430, datetime(2025, 1, 2, tzinfo=timezone.utc))
        await _add_rule(db)
        after_the_boundary = datetime.now(timezone.utc) - timedelta(hours=1)  # and before the task's mark

        def _answer(min_id: int) -> AsyncIterator:
            if min_id == 0:
                return _SilentAfterStream(_posts(1, 5))
            return AsyncIterMessages(_posts(6, 100) + _posts(101, 101, date=after_the_boundary))

        collector, _pool, bot, requests = _notifying_collector(db, _answer)
        queue = CollectionQueue(collector, db)
        task_id = await queue.enqueue(stored, force=True, full=True)
        assert task_id is not None

        task = await _wait_task(db, task_id, settled=False)
        assert task.status == CollectionTaskStatus.COMPLETED
        assert task.messages_collected == 101
        assert requests == [0, 5]
        assert "archive_until" in cast("dict[str, Any]", task.payload)  # the task's own mark, as before
        assert _sent(bot) == []
        assert await _ledger(db, -100430) == []
    finally:
        if queue is not None:
            await queue.shutdown()
        await db.close()


@pytest.mark.anyio
async def test_a_full_run_reads_to_the_top_whatever_the_boundary_says(db):
    """``full`` reads the channel's whole history, silently, as it always did:
    the boundary of an initial collection is not where a full run stops. The
    post after it is the next pass's, notified as always."""
    await _seed_channel(db, -100427)
    await db.update_channel_last_id(-100427, 100)
    await db.repos.channels.set_channel_archive_until(-100427, datetime(2025, 1, 2, tzinfo=timezone.utc))
    await _add_rule(db)
    history = _posts(1, 100) + _fresh(101)
    collector, _pool, bot, _requests = _notifying_collector(db, _above(history))

    assert await collector.collect_single_channel(await _stored(db, -100427), force=True, full=True) == 101
    history += _fresh(102)
    assert await collector.collect_single_channel(await _stored(db, -100427), force=True) == 1

    assert _sent(bot) == [_one_match(-100427, 102)]


@pytest.mark.anyio
async def test_a_full_run_on_a_never_collected_channel_is_its_initial_collection(db):
    """A ``full`` run on a channel that was never collected before is that
    channel's initial collection: the boundary is written for the passes that
    follow. The run itself reads to the top silently, as a ``full`` run always
    did, and does not stop at the boundary."""
    stored = await _seed_channel(db, -100428)  # never collected
    collector, _pool, bot, _requests = _notifying_collector(db, _above(_posts(1, 5)))

    assert await collector.collect_single_channel(stored, force=True, full=True) == 5

    assert (await _stored(db, -100428)).archive_until is not None
    assert _sent(bot) == []


@pytest.mark.anyio
async def test_two_new_posts_after_a_full_first_run_are_two_notifications(tmp_path):
    """#2159 on the ``full`` road: a ``full`` run is the initial collection of a
    channel that was never collected, and its archive stays out of the rescan
    as well. Two new posts after it, one per pass — two notifications, one for
    each post; the ledger holds only them."""
    db = await _queue_db(tmp_path)
    try:
        stored = await _seed_channel(db, -100431)
        await _add_rule(db)
        history = _posts(1, 200, date=datetime.now(timezone.utc) - timedelta(hours=1))
        collector, _pool, bot, _requests = _notifying_collector(db, _above(history))

        first = await collector.collect_single_channel(stored, force=True, full=True)
        history += _fresh(201)
        second = await collector.collect_single_channel(await _stored(db, -100431), force=True)
        history += _fresh(202)
        third = await collector.collect_single_channel(await _stored(db, -100431), force=True)

        assert (first, second, third) == (200, 1, 1)
        assert _sent(bot) == [_one_match(-100431, 201), _one_match(-100431, 202)]
        assert await _ledger(db, -100431) == [201, 202]
    finally:
        await db.close()


@pytest.mark.anyio
async def test_a_task_marked_before_the_channel_had_a_boundary_begins_the_archive_at_its_mark(db):
    """The one-time transition: a task marked under PR #2158, still waiting with
    an empty cursor when this version arrives. Its continuation begins the
    channel's archive at the task's own mark, not at the moment it runs — a post
    published while the task waited is not archive, and the next pass notifies
    for it."""
    stored = await _seed_channel(db, -100433)
    await _add_rule(db)
    mark = datetime.now(timezone.utc) - timedelta(hours=1)
    # 1–5: before the mark. 6: published while the task waited.
    history = _posts(1, 5) + _posts(6, 6, date=mark + timedelta(minutes=1))
    collector, _pool, bot, _requests = _notifying_collector(db, _above(history))

    assert await collector.collect_single_channel(stored, force=True, archive_until=mark) == 5

    assert (await _stored(db, -100433)).archive_until == mark
    assert await collector.collect_single_channel(await _stored(db, -100433), force=True) == 1
    assert _sent(bot) == [_one_match(-100433, 6)]
    assert await _ledger(db, -100433) == [6]
