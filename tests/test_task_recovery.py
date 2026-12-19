"""A task and its steps share one recovery contract (#2141).

Outbound Telegram commands and photo items on it. What counts is what reached
Telegram, which ids came back and what the rows hold after a restart — not an
exit code.
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest
from telethon import TelegramClient, errors, types
from telethon.tl.functions.messages import SendMultiMediaRequest
from telethon.tl.functions.updates import GetStateRequest
from telethon_floodgate import FloodWaitInfo, HandledFloodWaitError, TelegramRateLimitedError

from tests.helpers import FakeCliTelethonClient
from tests.test_photo_task_lifecycle import _album_files
from tests.test_scheduled_send import _TelethonBase
from tg_agent.database.bundles import PhotoLoaderBundle
from tg_agent.database.repositories import telegram_commands as commands_repo
from tg_agent.models import (
    PhotoBatchStatus,
    PhotoSendMode,
    TelegramCommand,
    TelegramCommandStatus,
)
from tg_agent.services.dispatcher import dialogs_mixin
from tg_agent.services.photo_publish_service import PhotoPublishService
from tg_agent.services.photo_task_service import PhotoTarget, PhotoTaskService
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

    async def export_invite(self, *, phone, chat_id, title=None, expire_date=None, usage_limit=None, before_send=None):
        await self._leave(before_send, "export_invite")
        return SimpleNamespace(phone="+7000", link="https://t.me/+t2301-link")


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
        ("dialogs.export_invite", {"phone": "+7000", "chat_id": -100}, "export_invite"),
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


# ── photo items and photo.send_now on the same contract (#2147) ───────────────

_RECOVER_STAMP = "Sat Jan  1 00:00:00 2000"  # a start identity no process vouches for (#2125)
_CHANNEL = types.PeerChannel(channel_id=1001)
_PEER = types.InputPeerChannel(channel_id=1001, access_hash=1)
_PHOTO_NOW = datetime.now(timezone.utc)


class _Wire:
    """What Telegram answers the requests of a photo item: one message per
    file, ids distinct per request. ``hold`` is the request that reaches
    Telegram and is never answered — the process goes down while it is out."""

    def __init__(self, *, hold: int | None = None) -> None:
        self.requests: list[Any] = []
        self.hold = hold
        self.out = asyncio.Event()

    async def __call__(self, request: Any) -> Any:
        self.requests.append(request)
        if len(self.requests) == self.hold:
            self.out.set()
            await asyncio.sleep(3600)
        count = len(request.multi_media) if isinstance(request, SendMultiMediaRequest) else 1
        base = 1000 * len(self.requests)
        messages = [
            types.Message(id=base + offset, peer_id=_CHANNEL, message="", date=_PHOTO_NOW)
            for offset in range(count)
        ]
        return types.Updates(
            updates=[types.UpdateNewChannelMessage(message=message, pts=1, pts_count=1) for message in messages],
            users=[], chats=[], date=None, seq=0,
        )

    def files_per_request(self) -> list[int]:
        """The actual send attempts: how many files each request carried."""
        return [len(r.multi_media) if isinstance(r, SendMultiMediaRequest) else 1 for r in self.requests]


class _PhotoClient(_TelethonBase, FakeCliTelethonClient):
    """The fake client running Telethon's own ``send_file``: every file is
    uploaded, then the request leaves through ``self(request)``. The upload
    number ``stop_at_upload`` parks — where a test stops the worker."""

    send_file = TelegramClient.send_file  # pyright: ignore[reportAssignmentType]

    def __init__(self, wire: _Wire) -> None:
        FakeCliTelethonClient.__init__(self, input_entity_resolver=lambda peer: _CHANNEL)
        self.send_file = TelegramClient.send_file.__get__(self)  # the double's recording mock yields to it
        self.wire = wire
        self.uploads: list[str] = []
        self.stop_at_upload: int | None = None
        self.parked = asyncio.Event()
        self.release = asyncio.Event()

    async def _file_to_media(self, file: str, **kwargs: Any) -> Any:
        self.uploads.append(file)
        if len(self.uploads) == self.stop_at_upload:
            self.parked.set()
            await self.release.wait()
        return None, types.InputPhoto(id=1, access_hash=1, file_reference=b""), True

    async def __call__(self, request: Any) -> Any:
        if isinstance(request, GetStateRequest):
            # The connect-time saved-session probe (#2238) is the fake's to
            # answer, not a photo request for the wire to count.
            return await FakeCliTelethonClient.__call__(self, request)
        return await self.wire(request)


async def _photo_service(harness_factory, db, client: _PhotoClient) -> tuple[PhotoTaskService, Any]:
    harness = harness_factory()
    harness.queue_cli_client(phone="+7000", client=client)
    await harness.add_account("+7000", session_string="s", is_primary=True)
    await harness.initialize_connected_accounts()
    tasks = PhotoTaskService(PhotoLoaderBundle.from_database(db), PhotoPublishService(harness.pool, db=db))
    return tasks, harness.pool


def _restarted(db, pool) -> PhotoTaskService:
    """The worker after a restart: a new service over the same store."""
    return PhotoTaskService(PhotoLoaderBundle.from_database(db), PhotoPublishService(pool, db=db))


async def _due_album(service: PhotoTaskService, files: list[Path]) -> int:
    overdue = (datetime.now(timezone.utc) - timedelta(minutes=1)).isoformat()
    batch_id = await service.create_batch(
        phone="+7000",
        target=PhotoTarget(dialog_id=-1001),
        entries=[{"files": [str(path) for path in files], "at": overdue}],
    )
    assert await service.publish_batch(batch_id) == 1
    item = (await service._bundle.list_items_for_batch(batch_id))[0]
    assert item.id is not None
    return item.id


async def _goes_down(run: asyncio.Task, db) -> None:
    """The process dies under ``run``; nothing of the run's own code follows,
    and the rows it held read as a gone process's (#2125)."""
    run.cancel()
    with pytest.raises(asyncio.CancelledError):
        await run
    await db.execute_write(
        "UPDATE photo_batch_items SET claim_start_identity = ? WHERE status = ?",
        (_RECOVER_STAMP, PhotoBatchStatus.RUNNING.value),
    )


async def _settled(repo, command_id: int) -> TelegramCommand:
    """The command's row once no run holds it."""
    async with asyncio.timeout(10):
        while True:
            row = await repo.get_command(command_id)
            if row is not None and row.status not in {TelegramCommandStatus.PENDING, TelegramCommandStatus.RUNNING}:
                return row
            await asyncio.sleep(0.01)


@pytest.mark.anyio
async def test_the_photo_marker_is_written_where_the_request_leaves():
    """The step is marked after the upload and before the request that creates
    the messages: a stop during the upload left nothing and is not "unknown"."""
    trace: list[str] = []

    class _MarkClient(_TelethonBase):
        # Telethon's own ``send_file`` puts its request through ``self(request)``.
        send_file = TelegramClient.send_file  # pyright: ignore[reportAssignmentType]

        async def _file_to_media(self, file: str, **kwargs: Any) -> Any:
            trace.append(f"upload {file}")
            return None, types.InputPhoto(id=1, access_hash=1, file_reference=b""), True

        async def __call__(self, request: Any) -> Any:
            trace.append("request")
            message = types.Message(id=1, peer_id=_CHANNEL, message="", date=_PHOTO_NOW)
            return types.Updates(
                updates=[types.UpdateNewChannelMessage(message=message, pts=1, pts_count=1)],
                users=[], chats=[], date=None, seq=0,
            )

    async def mark() -> None:
        trace.append("mark")

    await TelegramTransportSession(_MarkClient()).publish_files(_PEER, ["a.png", "b.png"], before_send=mark)

    assert trace == ["upload a.png", "upload b.png", "mark", "request"]


@pytest.mark.anyio
async def test_recovery_after_a_confirmed_album_group_keeps_its_ids_and_sends_only_the_rest(
    db, tmp_path, real_pool_harness_factory
):
    """#2147, seen live: the worker stopped with its first album group already
    confirmed, and the recovery sent that group again — the rerun's ids
    replaced the ones Telegram had answered. Now the restart keeps the
    confirmed ids and sends only the files nothing confirmed answers for,
    exactly once."""
    files = _album_files(tmp_path, 12)
    wire = _Wire()
    client = _PhotoClient(wire)
    service, pool = await _photo_service(real_pool_harness_factory, db, client)
    item_id = await _due_album(service, files)

    client.stop_at_upload = 11  # the worker goes down while the second group uploads
    async with asyncio.timeout(30):
        run = asyncio.create_task(service.run_due())
        await client.parked.wait()
    item = await service._bundle.get_item(item_id)
    assert item is not None and item.telegram_message_ids == list(range(1000, 1010))  # ten confirmed, on the row
    await _goes_down(run, db)
    assert wire.files_per_request() == [10]

    restarted = _restarted(db, pool)
    await restarted.recover_running()
    client.release.set()
    async with asyncio.timeout(30):
        assert await restarted.run_due() == 1

    assert wire.files_per_request() == [10, 2]  # the confirmed group was not sent again
    item = await service._bundle.get_item(item_id)
    assert item is not None and item.status is PhotoBatchStatus.COMPLETED
    assert item.telegram_message_ids == [*range(1000, 1010), 2000, 2001]  # the ids are kept, not replaced


@pytest.mark.anyio
async def test_an_album_request_that_left_without_an_answer_is_not_sent_again(
    db, tmp_path, real_pool_harness_factory
):
    """The request for the last two reached Telegram and the worker went down
    before the answer: no blind second attempt and no success — the row says
    the two may or may not be out and keeps the ten confirmed ids."""
    files = _album_files(tmp_path, 12)
    wire = _Wire(hold=2)
    service, pool = await _photo_service(real_pool_harness_factory, db, _PhotoClient(wire))
    item_id = await _due_album(service, files)

    async with asyncio.timeout(30):
        run = asyncio.create_task(service.run_due())
        await wire.out.wait()
    await _goes_down(run, db)

    restarted = _restarted(db, pool)
    await restarted.recover_running()
    assert await restarted.run_due() == 0

    assert wire.files_per_request() == [10, 2]
    item = await service._bundle.get_item(item_id)
    assert item is not None and item.status is PhotoBatchStatus.FAILED
    assert item.telegram_message_ids == list(range(1000, 1010))
    assert item.error is not None and "11.png, 12.png" in item.error and "may or may not be out" in item.error


@pytest.mark.anyio
async def test_an_item_cancelled_between_album_groups_sends_nothing_more(db, tmp_path, real_pool_harness_factory):
    """A cancel that lands between two album groups stops the rest. The send
    used to run on, write ``running`` over the cancel and deliver every file."""
    files = _album_files(tmp_path, 12)
    wire = _Wire()
    client = _PhotoClient(wire)
    service, _pool = await _photo_service(real_pool_harness_factory, db, client)

    client.stop_at_upload = 11
    send = asyncio.create_task(
        service.send_now(
            phone="+7000", target=PhotoTarget(dialog_id=-1001),
            file_paths=[str(path) for path in files], mode=PhotoSendMode.ALBUM,
        )
    )
    async with asyncio.timeout(30):
        await client.parked.wait()
    item = (await service._bundle.list_items(limit=1))[0]
    assert item.id is not None and await service.cancel_item(item.id) is True
    client.release.set()

    from tg_agent.database.repositories.task_journal import TaskNotActiveError

    with pytest.raises(TaskNotActiveError):
        await send

    assert wire.files_per_request() == [10]
    item = await service._bundle.get_item(item.id)
    assert item is not None and item.status is PhotoBatchStatus.CANCELLED
    assert item.telegram_message_ids == list(range(1000, 1010))


@pytest.mark.anyio
async def test_a_repeated_send_now_continues_its_item_and_posts_only_the_rest(
    db, tmp_path, real_pool_harness_factory
):
    """#2147, seen live: ``photo.send_now`` had delivered two of three photos,
    and the same operation repeated after the restart posted the whole batch
    again — both confirmed photos twice. Now the command's retry continues its
    item: the two confirmed ids are kept and the third photo goes out exactly
    once."""
    files = _album_files(tmp_path, 3)
    wire = _Wire()
    client = _PhotoClient(wire)
    service, pool = await _photo_service(real_pool_harness_factory, db, client)
    repo = db.repos.telegram_commands
    command_id = await repo.create_command(
        TelegramCommand(
            command_type="photo.send_now",
            payload={
                "phone": "+7000",
                "target_dialog_id": -1001,
                "file_paths": [str(path) for path in files],
                "mode": PhotoSendMode.SEPARATE.value,
            },
        )
    )

    client.stop_at_upload = 3  # the worker goes down while the third file uploads
    first = TelegramCommandDispatcher(db, pool)
    await first.start()
    async with asyncio.timeout(30):
        await client.parked.wait()
    await first.stop()
    assert wire.files_per_request() == [1, 1]  # two of three delivered
    await db.execute_write(  # the worker that held the item is gone
        "UPDATE photo_batch_items SET claim_start_identity = ? WHERE status = ?",
        (_RECOVER_STAMP, PhotoBatchStatus.RUNNING.value),
    )

    client.release.set()
    restarted = _restarted(db, pool)
    await restarted.recover_running()  # the worker's start: both recoveries, as the bootstrap runs them
    await repo.reset_running_on_startup()
    second = TelegramCommandDispatcher(db, pool)
    await second.start()
    try:
        stored = await _settled(repo, command_id)
    finally:
        await second.stop()

    assert wire.files_per_request() == [1, 1, 1]  # only the third photo was posted again
    assert stored.status is TelegramCommandStatus.SUCCEEDED
    items = await service._bundle.list_items()
    assert len(items) == 1  # the same item continued, no second one created
    assert items[0].status is PhotoBatchStatus.COMPLETED
    assert items[0].telegram_message_ids == [1000, 2000, 3000]  # the confirmed ids are kept


@pytest.mark.anyio
async def test_a_new_send_now_command_still_posts_its_own_batch(db, tmp_path, real_pool_harness_factory):
    """A deliberately separate publish is not suppressed: a new command — its
    own row, its own journal — creates its own item and sends all the files,
    even the ones an earlier command delivered."""
    files = _album_files(tmp_path, 3)
    wire = _Wire()
    client = _PhotoClient(wire)
    service, pool = await _photo_service(real_pool_harness_factory, db, client)
    repo = db.repos.telegram_commands
    payload = {
        "phone": "+7000",
        "target_dialog_id": -1001,
        "file_paths": [str(path) for path in files],
        "mode": PhotoSendMode.SEPARATE.value,
    }

    for _ in range(2):
        command_id = await repo.create_command(TelegramCommand(command_type="photo.send_now", payload=payload))
        worker = TelegramCommandDispatcher(db, pool)
        await worker.start()
        try:
            stored = await _settled(repo, command_id)
        finally:
            await worker.stop()
        assert stored.status is TelegramCommandStatus.SUCCEEDED

    assert wire.files_per_request() == [1, 1, 1, 1, 1, 1]  # both batches went out whole
    items = await service._bundle.list_items()
    assert len(items) == 2
    assert [item.status for item in items] == [PhotoBatchStatus.COMPLETED, PhotoBatchStatus.COMPLETED]
    assert [item.telegram_message_ids for item in items] == [[4000, 5000, 6000], [1000, 2000, 3000]]
