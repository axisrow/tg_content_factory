"""A task and its steps share one recovery contract (#2141).

Outbound Telegram commands on it. What counts is what reached Telegram and
what the row holds after a restart — not an exit code. Photo items follow in
the next PR of the epic.
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest
from telethon import errors, types
from telethon_floodgate import FloodWaitInfo, HandledFloodWaitError, TelegramRateLimitedError

from tests.helpers import FakeCliTelethonClient
from tg_agent.database.repositories import telegram_commands as commands_repo
from tg_agent.models import TelegramCommand, TelegramCommandStatus
from tg_agent.services.dispatcher import dialogs_mixin
from tg_agent.services.telegram_command_dispatcher import TelegramCommandDispatcher
from tg_agent.telegram.backends import TelegramTransportSession
from tg_agent.telegram.rpc_guard import OwnedRpcGuard

_SEND = ("dialogs.send", {"phone": "+7000", "recipient": -100, "text": "hello"})


class _Transport:
    """The service layer's seam (``TelegramActionService``): a request leaves
    where the real one calls ``before_send``, and only once the gate is open.
    ``left`` counts the requests that went out, ``taken`` the ones Telegram
    answered; ``early`` fails the service before its request leaves and
    ``refusal`` where it would leave."""

    gate = asyncio.Event()
    arrived = asyncio.Event()
    left: list[str] = []
    taken: list[str] = []
    early: Exception | None = None
    refusal: Exception | None = None

    def __init__(self, pool, db=None):
        pass

    @classmethod
    async def _leave(cls, before_send, what: str) -> SimpleNamespace:
        cls.arrived.set()
        await cls.gate.wait()
        if cls.early is not None:
            raise cls.early
        if before_send is not None:
            await before_send()
        cls.left.append(what)
        if cls.refusal is not None:
            raise cls.refusal
        cls.taken.append(what)
        serial = 5100 + len(cls.taken)
        return SimpleNamespace(
            phone="+7000", message_id=serial, count=1, channel_id=serial, channel_title="T",
            channel_username="", invite_link="", username_error=None,
        )

    async def send_message(self, *, phone, recipient, text, before_send=None, **_options):
        return await self._leave(before_send, "send")

    async def forward_messages(self, *, phone, from_chat, to_chat, message_ids, before_send=None, **_options):
        return await self._leave(before_send, "forward")

    async def create_channel(self, *, phone, title, about="", username="", before_send=None):
        return await self._leave(before_send, "create_channel")


@pytest.fixture
def transport(monkeypatch) -> type[_Transport]:
    monkeypatch.setattr(dialogs_mixin, "TelegramActionService", _Transport)
    _Transport.gate, _Transport.arrived = asyncio.Event(), asyncio.Event()
    _Transport.left, _Transport.taken, _Transport.early, _Transport.refusal = [], [], None, None
    return _Transport


def _pool() -> MagicMock:
    pool = MagicMock()
    pool.get_native_client_by_phone = AsyncMock(return_value=None)
    pool.get_client_by_phone = AsyncMock(return_value=None)
    pool.release_client = AsyncMock()
    return pool


def _ended(row: TelegramCommand) -> bool:
    """A terminal write landed on the row."""
    return row.finished_at is not None


async def _run_to_rest(db, command_id: int, done=_ended, pool: MagicMock | None = None):
    """A worker over the queue until the command's row satisfies ``done``; stopped then."""
    repo = db.repos.telegram_commands
    worker = TelegramCommandDispatcher(db, pool or _pool())
    await worker.start()
    try:
        async with asyncio.timeout(10):
            while True:
                row = await repo.get_command(command_id)
                if row is not None and done(row):
                    return row
                await asyncio.sleep(0.01)
    finally:
        await worker.stop()


@pytest.mark.anyio
@pytest.mark.parametrize(
    "command_type,payload,what",
    [
        ("dialogs.send", {"phone": "+7000", "recipient": -100, "text": "hello"}, "send"),
        (
            "dialogs.forward_messages",
            {"phone": "+7000", "from_chat": -100, "to_chat": -200, "message_ids": [7]},
            "forward",
        ),
        ("dialogs.create_channel", {"phone": "+7000", "title": "Digest"}, "create_channel"),
    ],
)
async def test_a_command_stopped_before_its_request_left_is_sent_once(db, transport, command_type, payload, what):
    """Stop before sending: after the restart the operation is sent exactly
    once. A once-only command used to be failed as "may already have happened"
    though nothing had left — the message never went out."""
    repo = db.repos.telegram_commands
    command_id = await repo.create_command(TelegramCommand(command_type=command_type, payload=payload))

    first = TelegramCommandDispatcher(db, _pool())
    await first.start()
    async with asyncio.timeout(10):
        await transport.arrived.wait()  # the worker is inside the service; nothing has left
    await first.stop()
    assert transport.left == []
    stored = await repo.get_command(command_id)
    assert stored is not None and stored.status is TelegramCommandStatus.PENDING  # nothing left: it runs again
    assert (await repo.task_journal(command_id)).steps == {}  # and its journal says so

    transport.gate.set()
    stored = await _run_to_rest(db, command_id)

    assert transport.taken == [what]  # sent exactly once
    assert stored.status is TelegramCommandStatus.SUCCEEDED
    assert await repo.task_journal(command_id) is None  # a clean end takes the journal with it


@pytest.mark.anyio
async def test_a_command_whose_step_already_left_is_not_sent_again(db, transport):
    """The last line of the contract: a row that still holds a step which left
    and got no answer — its settle never landed — sends nothing again, whoever
    takes it. The claim keeps such a journal, and the handler refuses the step."""
    transport.gate.set()
    from tg_agent.database.repositories.task_journal import LEAVING, Journal, Step

    repo = db.repos.telegram_commands
    command_id = await repo.create_command(TelegramCommand(command_type=_SEND[0], payload=_SEND[1]))
    await repo.claim_next_command()
    await repo.write_journal(command_id, Journal({"send": Step(LEAVING)}))
    await repo.update_command(command_id, status=TelegramCommandStatus.PENDING)

    stored = await _run_to_rest(db, command_id)

    assert (transport.left, transport.taken) == ([], [])
    assert stored.status is TelegramCommandStatus.FAILED
    assert stored.error is not None and "not sent again" in stored.error


@pytest.mark.anyio
async def test_a_command_whose_answer_was_lost_is_unknown_not_a_failure_to_retry(db, transport):
    """Stop after Telegram may have taken it, before the response: one attempt,
    and the row says the delivery is uncertain — neither a failure to retry
    nor a success."""
    transport.gate.set()
    transport.refusal = asyncio.TimeoutError()  # the request is out; its answer never comes back
    repo = db.repos.telegram_commands
    command_id = await repo.create_command(TelegramCommand(command_type=_SEND[0], payload=_SEND[1]))

    stored = await _run_to_rest(db, command_id)

    assert transport.left == ["send"]  # one attempt
    assert transport.taken == []
    assert stored.status is TelegramCommandStatus.FAILED
    assert stored.error is not None and "uncertain" in stored.error
    assert stored.result_payload is not None and stored.result_payload["delivery_state"] == "uncertain"
    left = (await repo.task_journal(command_id)).steps["send"]  # the record the failed row keeps
    assert (left.state, left.note) == ("unknown", "TimeoutError")
    # A restart offers no second attempt.
    assert await repo.reset_running_on_startup() == 0
    assert await repo.claim_next_command() is None


@pytest.mark.anyio
async def test_a_stop_inside_the_guard_s_wait_left_nothing(db):
    """The marker is written before the request, and the dispatch guard may
    still wait locally before it sends. A worker stopped inside that wait sent
    nothing: the guard writes its verdict on the exception (`delivery_state:
    not_sent`, #1828), and the command runs again instead of ending as "may
    already be out". The stamp is the transport's own — its real session over
    a client that is blocked before the wire."""
    waiting, release = asyncio.Event(), asyncio.Event()
    taken: list[str] = []

    async def _send_message(entity, message, **_options):
        waiting.set()
        await release.wait()  # the guard is still waiting for its slot: nothing was dispatched
        taken.append(message)
        return SimpleNamespace(id=5100)

    client = FakeCliTelethonClient(
        input_entity_resolver=lambda peer: types.PeerChannel(channel_id=1001),
        send_message_side_effect=_send_message,
    )
    # An owned client: the dispatch guard is bound. The transport only asks whether it is there.
    client._tg_owned_rpc_guard = object.__new__(OwnedRpcGuard)  # pyright: ignore[reportAttributeAccessIssue]
    session = TelegramTransportSession(client)
    pool = _pool()
    pool.get_native_client_by_phone = AsyncMock(return_value=(session, "+7000"))

    repo = db.repos.telegram_commands
    command_id = await repo.create_command(TelegramCommand(command_type=_SEND[0], payload=_SEND[1]))
    first = TelegramCommandDispatcher(db, pool)
    await first.start()
    async with asyncio.timeout(10):
        await waiting.wait()  # the marker is on the row; the request has not left
    assert (await repo.task_journal(command_id)).unsettled() == ["send"]
    await first.stop()  # the worker goes down inside the guard's wait

    stored = await repo.get_command(command_id)
    assert stored is not None and stored.status is TelegramCommandStatus.PENDING  # nothing left: it runs again
    assert (await repo.task_journal(command_id)).steps == {}  # and its journal says so

    release.set()
    stored = await _run_to_rest(db, command_id, pool=pool)
    assert taken == ["hello"]  # sent exactly once
    assert stored.status is TelegramCommandStatus.SUCCEEDED


@pytest.mark.anyio
async def test_a_send_that_failed_before_it_left_is_an_ordinary_failure(db, transport):
    """A failure before the request left is not an unknown delivery: the row
    keeps the bare reason, and nothing says "uncertain"."""
    transport.gate.set()
    transport.early = RuntimeError("resolve failed")
    repo = db.repos.telegram_commands
    command_id = await repo.create_command(TelegramCommand(command_type=_SEND[0], payload=_SEND[1]))

    stored = await _run_to_rest(db, command_id)

    assert (transport.left, transport.taken) == ([], [])
    assert stored.status is TelegramCommandStatus.FAILED
    assert stored.error == "resolve failed"
    assert stored.result_payload is None


@pytest.mark.anyio
async def test_a_refused_send_keeps_its_retry(db, transport, monkeypatch):
    """A flood wait is an answer that took nothing: the step is not left as
    "sent". The command waits out the window and then goes out exactly once."""
    until = datetime.now(timezone.utc) + timedelta(seconds=30)
    transport.refusal = HandledFloodWaitError(
        FloodWaitInfo(
            operation="telegram_send_message", phone="+7000", wait_seconds=30,
            next_available_at_utc=until, detail="Flood wait 30s",
        )
    )
    transport.gate.set()
    repo = db.repos.telegram_commands
    command_id = await repo.create_command(TelegramCommand(command_type=_SEND[0], payload=_SEND[1]))

    stored = await _run_to_rest(db, command_id, lambda row: row.run_after is not None)  # deferred

    assert stored.status is TelegramCommandStatus.PENDING  # waiting out the flood, not failed
    assert stored.run_after is not None and stored.run_after >= until
    assert (transport.left, transport.taken) == (["send"], [])  # asked for once, taken never
    assert (await repo.task_journal(command_id)).steps == {}  # the refusal dropped the step

    # The window passes — the clock moves, no row is edited.
    class _Later(datetime):
        @classmethod
        def now(cls, tz=None):
            return until + timedelta(seconds=2)

    monkeypatch.setattr(commands_repo, "datetime", _Later)
    transport.refusal = None
    stored = await _run_to_rest(db, command_id)
    assert (transport.left, transport.taken) == (["send", "send"], ["send"])  # out exactly once
    assert stored.status is TelegramCommandStatus.SUCCEEDED


@pytest.mark.anyio
async def test_a_cancelled_or_cooling_command_is_not_resumed_by_a_restart(db):
    """Cancelled sends do not resume on their own, and no retry runs before its
    cooldown ends — across the worker's start."""
    commands = db.repos.telegram_commands
    cancelled_id = await commands.create_command(TelegramCommand(command_type=_SEND[0], payload={"text": "a"}))
    cooling_id = await commands.create_command(
        TelegramCommand(
            command_type=_SEND[0], payload={"text": "b"},
            run_after=datetime.now(timezone.utc) + timedelta(hours=1),
        )
    )
    # A run took the first and put it back — as a flood deferral does: it holds a journal.
    assert (await commands.claim_next_command()) is not None
    await commands.update_command(cancelled_id, status=TelegramCommandStatus.PENDING)
    assert await commands.task_journal(cancelled_id) is not None
    assert await commands.cancel_command(cancelled_id) is True
    assert await commands.task_journal(cancelled_id) is None  # a cancelled command carries no journal

    assert await commands.reset_running_on_startup() == 0
    assert await commands.claim_next_command() is None
    cooling = await commands.get_command(cooling_id)
    assert cooling is not None and cooling.status is TelegramCommandStatus.PENDING
    assert cooling.run_after is not None


def _stopped_in_the_guard(delivery_state: str) -> asyncio.CancelledError:
    """A stop the dispatch guard reports on: its verdict travels on the
    exception (#1828) — ``not_sent`` when it had dispatched nothing."""
    stopped = asyncio.CancelledError()
    stopped.rpc_diagnostics = {"delivery_state": delivery_state}  # pyright: ignore[reportAttributeAccessIssue]
    return stopped


@pytest.mark.parametrize(
    "exc,expected",
    [
        (errors.FloodWaitError(request=None, capture=600), "not_sent"),
        (errors.ChatWriteForbiddenError(request=None), "not_sent"),
        (TelegramRateLimitedError("+7000", "gate", 5.0), "not_sent"),
        (asyncio.TimeoutError(), "unknown"),
        (ConnectionError("connection reset"), "unknown"),
        (asyncio.CancelledError(), "unknown"),
        (RuntimeError("no answer"), "unknown"),
        (_stopped_in_the_guard("not_sent"), "not_sent"),
        (_stopped_in_the_guard("uncertain"), "unknown"),
    ],
)
def test_what_a_failure_says_about_a_step_that_left(exc, expected):
    """An answer that refused the request leaves nothing out, and so does a
    stop the dispatch guard saw end before it dispatched anything; a failure
    that says nothing about what Telegram did is an unknown delivery."""
    from tg_agent.telegram.delivery import delivery_of

    assert delivery_of(exc).value == expected
