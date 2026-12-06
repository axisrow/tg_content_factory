"""A chat whose join request waits for an admin is not read before the approval (#2154).

Real :class:`CollectionQueue` over a file DB, a fake collector and a pool double whose
transport answers ``channels.getParticipant`` as told. No live Telegram.
"""

from __future__ import annotations

import asyncio
import logging
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, cast
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from telethon import errors, types
from telethon.tl.types import PeerChannel

from tg_agent.collection_queue import CollectionQueue
from tg_agent.database import Database
from tg_agent.database.bundles import ChannelBundle
from tg_agent.models import Channel
from tg_agent.parsers import bare_channel_id

if TYPE_CHECKING:
    from tg_agent.telegram.collector import Collector

#: Bare ids as the catalogs keep them; the journal stores each one as ``-100<bare>``.
CLUB = 2000000001  # a private supergroup that admits by request
PHONE, OTHER = "+7001", "+7999"
ME = 9101  # the requester's own user id
NOW = datetime(2026, 12, 5, 5, 0, tzinfo=timezone.utc)


def _mark(bare: int) -> int:
    return int(f"-100{bare}")


def _banned() -> types.ChannelParticipantBanned:
    return types.ChannelParticipantBanned(
        peer=types.PeerUser(ME), kicked_by=1, date=NOW, left=False,
        banned_rights=types.ChatBannedRights(until_date=None, send_messages=True),
    )


class _Transport:
    """A client double: ``get_participant`` answers ``standing`` — a participant record,
    or an exception to raise."""

    def __init__(self, standing: Any = None):
        self.standing = standing or types.ChannelParticipantSelf(user_id=ME, inviter_id=ME, date=NOW)
        self.status_requests: list[int] = []

    async def get_input_entity(self, identifier):
        return PeerChannel(bare_channel_id(int(identifier)))

    async def get_participant(self, entity, participant=None):
        self.status_requests.append(entity.channel_id)
        if isinstance(self.standing, BaseException):
            raise self.standing
        return SimpleNamespace(participant=self.standing)


def _pool(transport) -> MagicMock:
    pool = MagicMock()
    pool.clients = {PHONE: object(), OTHER: object()}
    pool.get_native_client_by_phone = AsyncMock(return_value=(transport, PHONE))
    pool.release_client = AsyncMock()
    pool.remember_channel_phone = AsyncMock()
    return pool


class _Collector:
    """Collects a channel and remembers it; raises ``fail`` first when told — what a
    read by an account the chat shut out comes to."""

    def __init__(self, transport):
        self.calls: list[int] = []
        self.fail: BaseException | None = None
        self.is_cancelled = False
        self._pool = _pool(transport)

    async def collect_single_channel(self, channel, *, full=False, progress_callback=None, force=False,
                                     cancel_event=None):
        self.calls.append(channel.channel_id)
        if self.fail is not None:
            raise self.fail
        return 3

    async def cancel(self):
        return None


def _make_queue(collector: _Collector, db: Database, *, bundled: bool = False) -> CollectionQueue:
    """A real queue around a fake collector (it implements only what the queue calls),
    given the store as a Database — or as the channel bundle the runtime assembles from
    it (``runtime/bootstrap.py``): the gate must reach the journal through both."""
    store: Any = ChannelBundle.from_database(db) if bundled else db
    return CollectionQueue(cast("Collector", collector), store)


async def _rows(db) -> list[dict]:
    cur = await db.repos.join_log._db.execute(
        "SELECT id, event, chat_id, bot_username, approves_request FROM join_log WHERE phone = ? ORDER BY id",
        (PHONE,),
    )
    return [dict(row) for row in await cur.fetchall()]


async def _settled(db, task_id: int) -> Any:
    """The task once its pass ended — deferred (pending with a retry time) or completed."""
    deadline = asyncio.get_event_loop().time() + 5.0
    while asyncio.get_event_loop().time() < deadline:
        task = await db.get_collection_task(task_id)
        if task is not None and (
            (task.status == "pending" and task.run_after is not None) or task.status in {"completed", "failed"}
        ):
            return task
        await asyncio.sleep(0.02)
    return await db.get_collection_task(task_id)


async def _pass(queue: CollectionQueue, channel: Channel, db: Database) -> Any:
    """One enqueue, then the task once its pass ended."""
    task_id = await queue.enqueue(channel)
    assert task_id is not None
    return await _settled(db, task_id)


async def _requested(db) -> Channel:
    """A tracked public supergroup the account asked to join by its @username; the request
    still waits. That join is the one whose journal row carries the chat id — a request
    by an invite link names no chat."""
    await db.add_channel(
        Channel(channel_id=CLUB, title="Club", username="club", channel_type="supergroup", is_active=True)
    )
    await db.repos.join_log.record(phone=PHONE, chat_id=_mark(CLUB), event="requested", target="@club")
    channel = await db.get_channel_by_channel_id(CLUB)
    assert channel is not None
    return channel


def _queue_log(caplog) -> list:
    """What the queue itself logged during a pass."""
    return [record for record in caplog.records if record.name == "tg_agent.collection_queue"]


@pytest.fixture
async def queue_db(tmp_path):
    db = Database(str(tmp_path / "queue.db"))
    await db.initialize()
    try:
        yield db
    finally:
        await db.close()


@pytest.mark.anyio
@pytest.mark.parametrize("bundled", [False, True], ids=["database", "channel-bundle"])
async def test_a_chat_with_a_request_waits_for_the_admin_before_it_is_read(queue_db, bundled, caplog):
    queue: CollectionQueue | None = None
    try:
        channel = await _requested(queue_db)
        transport = _Transport(errors.UserNotParticipantError(None))
        collector = _Collector(transport)
        queue = _make_queue(collector, queue_db, bundled=bundled)
        before = datetime.now(timezone.utc)

        with caplog.at_level(logging.INFO, logger="tg_agent.collection_queue"):
            task = await _pass(queue, channel, queue_db)

        assert (task.status, task.error) == ("pending", None)
        assert task.run_after is not None and task.run_after >= before + timedelta(minutes=5)
        assert "заявка на вступление" in (task.note or "")  # the queue's deferral notes are in Russian
        # Nothing was read, by any account: no ChannelPrivateError, no deactivation streak.
        assert collector.calls == []
        assert transport.status_requests == [CLUB]
        assert not queue._channel_private_error_counts
        assert (await queue_db.get_channel_by_channel_id(CLUB)).is_active
        assert [row["event"] for row in await _rows(queue_db)] == ["requested"]
        # The delayed requeue owns the waiting task: one owner, no double pick-up.
        assert task.id in queue._known_task_ids and len(queue._delayed_requeues) == 1
        # A request that waits is the designed outcome: one line, at INFO.
        waits = [record for record in _queue_log(caplog) if "waits for an admin" in record.getMessage()]
        assert len(waits) == 1 and waits[0].levelno == logging.INFO
    finally:
        if queue is not None:
            await queue.shutdown()


@pytest.mark.anyio
async def test_a_waiting_request_never_earns_the_three_private_errors_that_deactivate_a_channel(queue_db):
    """Three scheduler rounds over a chat only the requester will be let into: the
    streak of three ChannelPrivateError (#1451) used to deactivate it."""
    queue: CollectionQueue | None = None
    try:
        channel = await _requested(queue_db)
        collector = _Collector(_Transport(errors.UserNotParticipantError(None)))
        collector.fail = errors.ChannelPrivateError(request=None)
        queue = _make_queue(collector, queue_db)

        for _round in range(3):
            task = await _pass(queue, channel, queue_db)
            assert task.status == "pending" and task.run_after is not None and task.id is not None
            await queue.cancel_task(task.id)

        assert collector.calls == []
        assert (await queue_db.get_channel_by_channel_id(CLUB)).is_active
        assert not queue._channel_private_error_counts
    finally:
        if queue is not None:
            await queue.shutdown()


@pytest.mark.anyio
async def test_an_approved_request_is_journaled_as_joined_and_the_requester_is_remembered(queue_db):
    queue: CollectionQueue | None = None
    try:
        channel = await _requested(queue_db)
        transport = _Transport()
        collector = _Collector(transport)
        queue = _make_queue(collector, queue_db)

        task = await _pass(queue, channel, queue_db)

        assert task.status == "completed"
        assert collector.calls == [CLUB]
        # One standing request answers both the approval and what the journal says of it.
        assert transport.status_requests == [CLUB]
        rows = await _rows(queue_db)
        assert [(row["event"], row["chat_id"]) for row in rows] == [
            ("requested", _mark(CLUB)), ("joined", _mark(CLUB)),
        ]
        # The approval names the request it completes: the limit leaves that row out.
        assert rows[1]["approves_request"] == rows[0]["id"]
        # The requester is remembered as an account that can read the chat.
        collector._pool.remember_channel_phone.assert_awaited_once_with(CLUB, PHONE)
        # The approval is not a second join: the limit still sees the request alone.
        since = datetime.now(timezone.utc) - timedelta(hours=24)
        limit = await queue_db.repos.join_log.joins_since(PHONE, since=since)
        assert [row["event"] for row in limit] == ["requested"]
    finally:
        if queue is not None:
            await queue.shutdown()


@pytest.mark.anyio
@pytest.mark.parametrize("waiting", [True, False], ids=["waiting", "check-failed"])
async def test_no_deferral_is_logged_when_its_write_failed(queue_db, waiting, caplog):
    """The log line follows the deferral it tells of: a database that refused the write
    leaves no line promising a deferral that did not happen."""
    queue: CollectionQueue | None = None
    try:
        channel = await _requested(queue_db)
        transport = (
            _Transport(errors.UserNotParticipantError(None)) if waiting else _Transport(RuntimeError("rpc refused"))
        )
        queue = _make_queue(_Collector(transport), queue_db)

        with caplog.at_level(logging.INFO, logger="tg_agent.collection_queue"), patch.object(
            queue, "_defer_collection_task", AsyncMock(side_effect=RuntimeError("disk full"))
        ):
            with pytest.raises(RuntimeError, match="disk full"):
                await queue._await_join_request(7, channel, force=False, full=False)

        assert not [record for record in _queue_log(caplog) if "Rescheduled" in record.getMessage()]
    finally:
        if queue is not None:
            await queue.shutdown()


@pytest.mark.anyio
async def test_a_restricted_requester_is_joined_restricted_and_read(queue_db):
    """An anti-bot that muted the newcomer does not keep it from reading."""
    queue: CollectionQueue | None = None
    try:
        channel = await _requested(queue_db)
        transport = _Transport(_banned())
        collector = _Collector(transport)
        queue = _make_queue(collector, queue_db)

        task = await _pass(queue, channel, queue_db)

        assert task.status == "completed"
        assert (collector.calls, transport.status_requests) == ([CLUB], [CLUB])
        assert [row["event"] for row in await _rows(queue_db)] == ["requested", "joined", "restricted"]
    finally:
        if queue is not None:
            await queue.shutdown()


@pytest.mark.anyio
@pytest.mark.parametrize("refusal", ["busy", "refused"], ids=["account-busy", "telegram-refused"])
async def test_a_check_that_could_not_run_defers_the_task_with_its_reason(queue_db, refusal, caplog):
    """The requester's account is busy, or Telegram refused the request: the chat is
    neither read by another account nor failed — the pass waits, the task row says why,
    and so does the log: a refusal every five minutes must not read as a quiet wait."""
    queue: CollectionQueue | None = None
    try:
        channel = await _requested(queue_db)
        transport = _Transport(RuntimeError("rpc refused")) if refusal == "refused" else _Transport()
        collector = _Collector(transport)
        if refusal == "busy":
            collector._pool.get_native_client_by_phone = AsyncMock(return_value=None)
        queue = _make_queue(collector, queue_db)
        before = datetime.now(timezone.utc)

        with caplog.at_level(logging.INFO, logger="tg_agent.collection_queue"):
            task = await _pass(queue, channel, queue_db)

        # Not the queue's own retry pass (30 s, three attempts, then FAILED): the request
        # gate's deferral — five minutes, no budget spent, the note naming the request.
        assert (task.status, task.error) == ("pending", None)
        assert task.run_after is not None and task.run_after >= before + timedelta(minutes=5)
        expected = "client unavailable" if refusal == "busy" else "rpc refused"
        assert "заявку на вступление" in (task.note or "") and expected in (task.note or "")
        assert collector.calls == []
        assert [row["event"] for row in await _rows(queue_db)] == ["requested"]
        # The log names the reason at WARNING: a refusal is not a quiet wait for an admin.
        warnings = [
            record.getMessage() for record in _queue_log(caplog) if record.levelno >= logging.WARNING
        ]
        assert warnings and all(expected in line and "waits for an admin" not in line for line in warnings)
    finally:
        if queue is not None:
            await queue.shutdown()


@pytest.mark.anyio
async def test_a_chat_without_a_request_is_read_as_before(queue_db):
    """The gate costs a chat nobody requested one journal read — and no Telegram request."""
    queue: CollectionQueue | None = None
    try:
        await queue_db.add_channel(Channel(channel_id=CLUB, title="Club", is_active=True))
        channel = await queue_db.get_channel_by_channel_id(CLUB)
        assert channel is not None
        transport = _Transport()
        collector = _Collector(transport)
        queue = _make_queue(collector, queue_db)

        task = await _pass(queue, channel, queue_db)

        assert task.status == "completed"
        assert (collector.calls, transport.status_requests) == ([CLUB], [])
        collector._pool.remember_channel_phone.assert_not_awaited()
    finally:
        if queue is not None:
            await queue.shutdown()
