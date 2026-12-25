"""A photo schedule stays a schedule (#2077).

Telegram publishes a ``schedule_date`` less than ten seconds ahead at once and
answers with the update of a normal message
(core.telegram.org/api/scheduled-messages). That id must never be kept as the
handle of a scheduled item, and a time too close must not reach Telegram at
all: the lead is checked before ``send_file`` and again where its request
leaves, after the upload.

Once Telegram publishes a schedule at its time, the item does not stay a
schedule for ever (#2330): a due run reads the chat for the post and completes
the item with the live ids.
"""

from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, patch

import pytest
import typer
from telethon import TelegramClient, errors, types
from telethon.extensions import markdown
from telethon.tl.functions.messages import GetHistoryRequest, SendMediaRequest, SendMultiMediaRequest

from tests.helpers import FakeCliTelethonClient, RealPoolHarness
from tg_agent.cli.commands import photo_loader
from tg_agent.database import Database
from tg_agent.database.bundles import PhotoLoaderBundle
from tg_agent.models import PhotoBatchItem, PhotoBatchStatus, PhotoSendMode
from tg_agent.services import photo_task_service as service_mod
from tg_agent.services.photo_publish_service import SCHEDULED_READ_LIMIT, PhotoPublishService
from tg_agent.services.photo_task_service import PhotoTarget, PhotoTaskService
from tg_agent.telegram import backends
from tg_agent.telegram.backends import (
    MIN_SCHEDULE_LEAD_SEC,
    ScheduledDeletion,
    ScheduleLeadTooShortError,
    SchedulePublishedImmediatelyError,
    TelegramTransportSession,
)
from tg_agent.telegram.utils import chat_id_and_type

_PEER = types.InputPeerChannel(channel_id=1001, access_hash=1)
_CHANNEL = types.PeerChannel(channel_id=1001)
_USER = types.PeerUser(user_id=9000000001)


def _unix(value: Any) -> int:
    """The unix time Telegram reads off a date: Telethon serializes it the same way."""
    if isinstance(value, datetime):
        return int(value.replace(tzinfo=value.tzinfo or timezone.utc).timestamp())
    return int(value)


def _photo(stamp: datetime) -> types.MessageMediaPhoto:
    return types.MessageMediaPhoto(
        photo=types.Photo(id=1, access_hash=1, file_reference=b"", date=stamp, sizes=[], dc_id=1)
    )


def _as_telegram_stores(caption: str) -> str:
    """The caption as the sent message carries it: the client's default Markdown
    takes its marks off (``cap **bold**`` is stored as ``cap bold``)."""
    try:
        return markdown.parse(caption)[0]
    except ValueError:
        return caption


@dataclass
class _Queued:
    """What one request left on Telegram: when it is due, the text of each of
    its messages and — for an album — the group they share."""

    date: int
    texts: list[str]
    grouped_id: int | None = None


class _Wire:
    """What Telegram answers a history request: the chat the ``_Telegram`` double
    keeps — the messages before the request's offsets, newest first. Telethon's
    own ``iter_messages`` runs on it; a message's init reads a client's own id
    and entity cache off it, as off a real client."""

    _self_id = None
    _mb_entity_cache: dict[int, Any] = {}

    def __init__(self, telegram: _Telegram) -> None:
        self.telegram = telegram
        #: Every history request that left, as it left — Telethon rewrites its
        #: request object from page to page, so a request is kept as it was.
        self.requests: list[SimpleNamespace] = []

    async def get_input_entity(self, entity: Any) -> Any:
        return entity

    async def __call__(self, request: Any) -> Any:
        self.requests.append(
            SimpleNamespace(
                kind=type(request),
                offset_id=request.offset_id,
                offset_date=request.offset_date,
                limit=request.limit,
            )
        )
        until, below = request.offset_date, request.offset_id
        held: list[Any] = [
            message
            for message in self.telegram.chat
            if (not until or message.date < until) and (not below or message.id < below)
        ]
        if not held:
            # The chat ended: the read holds its whole answer from here on.
            await self.telegram.readers_meet()
        return types.messages.ChannelMessages(
            messages=held[: request.limit],
            topics=[],
            chats=[],
            users=[],
            count=len(self.telegram.chat),
            pts=1,
        )


class _Telegram:
    """What Telegram answers a schedule: a date less than ten seconds ahead is
    published at once, as a normal message; a later one is queued and answered
    as ``updateNewScheduledMessage``.

    A read of the chat (``iter_messages``) first lets every queued message whose
    time the clock passed out, as a live post dated at its schedule time (#2330),
    and is then Telethon's own ``iter_messages`` on ``wire`` (#2330 review: a
    hand-written double took an offset Telethon refuses).
    """

    def __init__(self, clock: dict, *, ahead: float = 0.0) -> None:
        self.clock = clock
        self.ahead = ahead  # how far the server clock runs ahead of the local one
        self.requests: list[Any] = []
        #: What Telegram still holds scheduled, and what the chat holds, newest first.
        self.scheduled: list[_Queued] = []
        self.chat: list[types.Message] = []
        #: The keyword arguments of every read of the chat.
        self.reads: list[dict[str, Any]] = []
        #: Set to keep a due post in the queue — a schedule Telegram has not published.
        self.holds_back = False
        #: With ``n``: the next ``n`` reads of the chat that reach its end all
        #: hold their whole answer before any of them ends — once. ``0`` (the
        #: default) has no read wait.
        self.read_barrier = 0
        self._waiting_reads = 0
        self._reads_met: asyncio.Event | None = None
        #: The wire Telethon's own iterator talks to.
        self.wire = _Wire(self)
        #: How long a read of the chat takes on the local clock.
        self.read_seconds = 0.0
        #: How many reads of the chat meet a FloodWait before one is answered.
        self.refused_reads = 0
        self._live = 1000
        self._groups = 0
        self._scheduled_ids = 500

    # The double is the side effect of the fake's ``invoke``, which awaits it
    # no further: the answer is returned, not a coroutine.
    def __call__(self, request: Any) -> Any:
        self.requests.append(request)
        date = _unix(request.schedule_date)
        now = int(self.clock["now"] + self.ahead)
        queued = date >= now + 10
        album = isinstance(request, SendMultiMediaRequest)
        count = len(request.multi_media) if album else 1
        # Scheduled ids are never reused; a post published at once is live from here.
        base = self._next_scheduled(count) if queued else 901
        stamp = datetime.fromtimestamp(date if queued else now, tz=timezone.utc)
        messages = [
            # A photo schedule's answer carries the photo — the registry reads
            # the class off it (#2470).
            types.Message(id=base + offset, peer_id=_CHANNEL, message="", date=stamp, media=_photo(stamp))
            for offset in range(count)
        ]
        updates: list[Any] = (
            [types.UpdateNewScheduledMessage(message=message) for message in messages]
            if queued
            else [types.UpdateNewChannelMessage(message=message, pts=1, pts_count=1) for message in messages]
        )
        # Telethon's album: the caption reads on the first photo alone.
        if album:
            self._groups += 1
        held = _Queued(
            # A post Telegram publishes at once went out now, not at the time it asked for.
            date=date if queued else now,
            texts=(
                [_as_telegram_stores(media.message) for media in request.multi_media]
                if album
                else [_as_telegram_stores(request.message)]
            ),
            grouped_id=self._groups if album else None,
        )
        if queued:
            self.scheduled.append(held)
        else:
            self._release(held)
        return types.Updates(updates=updates, users=[], chats=[], date=None, seq=0)

    def _next_scheduled(self, count: int) -> int:
        """The first of ``count`` scheduled ids no request was answered with yet."""
        base = self._scheduled_ids + 1
        self._scheduled_ids += count
        return base

    def _release(self, held: _Queued) -> None:
        """A post goes out: the chat holds it as a live message, dated at its schedule time."""
        stamp = datetime.fromtimestamp(held.date, tz=timezone.utc)
        for text in held.texts:
            self._live += 1
            self.chat.insert(
                0,
                types.Message(
                    id=self._live, peer_id=_CHANNEL, message=text, date=stamp,
                    media=_photo(stamp), out=True, grouped_id=held.grouped_id,
                ),
            )

    async def readers_meet(self) -> None:
        """A read of the chat that reached its end waits here until
        ``read_barrier`` such reads are waiting."""
        if self.read_barrier < 2:
            return
        self._waiting_reads += 1
        if self._waiting_reads >= self.read_barrier:
            self.read_barrier = 0  # met: no later read waits
            self._waiting_reads = 0
            assert self._reads_met is not None
            self._reads_met.set()
            self._reads_met = None
            return
        met = self._reads_met or asyncio.Event()
        self._reads_met = met
        await met.wait()

    def iter_messages(self, entity: Any, **kwargs: Any) -> Any:
        """The chat as Telethon's own ``iter_messages`` reads it, the wire taken
        out: what that iterator refuses, the confirmation meets here too."""
        self.reads.append(kwargs)
        self.clock["now"] += self.read_seconds
        if self.refused_reads:
            self.refused_reads -= 1
            raise errors.FloodWaitError(request=None, capture=67)
        if not self.holds_back:
            now = int(self.clock["now"] + self.ahead)
            due = [held for held in self.scheduled if held.date <= now]
            self.scheduled = [held for held in self.scheduled if held.date > now]
            for held in due:
                self._release(held)
        return TelegramClient.iter_messages(self.wire, entity, **kwargs)  # type: ignore[arg-type]


class _SchedulingClient(FakeCliTelethonClient):
    """``FakeCliTelethonClient`` with the shape of Telethon's ``send_file``: the
    files are uploaded first, the request then leaves through ``self(request)``,
    the schedule still the value the caller gave."""

    def __init__(self, telegram: _Telegram, *, upload_seconds: float = 0.0, **kwargs: Any) -> None:
        super().__init__(invoke_side_effect=telegram, **kwargs)
        self.telegram = telegram
        self._upload_seconds = upload_seconds
        self.uploads: list[str] = []

    async def _upload(self, file: str) -> None:
        self.uploads.append(file)
        self.telegram.clock["now"] += self._upload_seconds

    async def send_file(self, entity: Any, files: Any, **kwargs: Any) -> Any:
        schedule = kwargs.get("schedule")
        caption = kwargs.get("caption") or ""
        if isinstance(files, (list, tuple)):
            # Telethon's album helper: every file uploaded, then one request —
            # the caption on the first photo of the album alone.
            for file in files:
                await self._upload(file)
            media = [
                types.InputSingleMedia(types.InputMediaEmpty(), message=caption if offset == 0 else "")
                for offset in range(len(files))
            ]
            request: Any = SendMultiMediaRequest(peer=_PEER, multi_media=media, schedule_date=schedule)
        else:
            await self._upload(files)
            request = SendMediaRequest(
                peer=_PEER, media=types.InputMediaEmpty(), message=caption, schedule_date=schedule
            )
        messages = [SimpleNamespace(id=update.message.id) for update in (await self(request)).updates]
        # a single file answers with one message, an album with the list
        return messages if isinstance(files, (list, tuple)) else messages[0]


class _TelethonBase:
    """The client Telethon's own ``send_file`` runs on, with the wire taken out."""

    # Telethon's album helper as it is: ``send_file`` must reach it through the stand-in
    _send_album = TelegramClient._send_album

    def __init__(self) -> None:
        self.requests: list[Any] = []

    async def get_input_entity(self, entity: Any) -> Any:
        return entity

    async def _parse_message_text(self, text: Any, parse_mode: Any) -> Any:
        return text, []

    async def _file_to_media(self, file: Any, **kwargs: Any) -> Any:
        return None, types.InputPhoto(id=1, access_hash=1, file_reference=b""), True

    def build_reply_markup(self, buttons: Any) -> Any:
        return None

    def _get_response_message(self, request: Any, result: Any, entity: Any) -> Any:
        # Telethon hands the album's random ids to this helper in place of its request
        messages = [SimpleNamespace(id=update.message.id) for update in result.updates]
        return messages if isinstance(request, (list, SendMultiMediaRequest)) else messages[0]

    async def __call__(self, request: Any) -> Any:
        self.requests.append(request)
        stamp = datetime.fromtimestamp(_unix(request.schedule_date), tz=timezone.utc)
        message = types.Message(id=501, peer_id=_CHANNEL, message="", date=stamp)
        return types.Updates(
            updates=[types.UpdateNewScheduledMessage(message=message)], users=[], chats=[], date=None, seq=0
        )


@pytest.fixture
def clock(monkeypatch) -> dict:
    """A frozen local clock — the one the guard, the doubles and the due run read."""
    state = {"now": 1_800_000_000.0}
    monkeypatch.setattr(backends, "_now", lambda: state["now"])

    class _Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime.fromtimestamp(state["now"], tz=tz or timezone.utc)

    monkeypatch.setattr(service_mod, "datetime", _Clock)
    return state


def _at(clock: dict, seconds_ahead: float) -> datetime:
    return datetime.fromtimestamp(clock["now"] + seconds_ahead, tz=timezone.utc)


# ── where the request leaves ─────────────────────────────────────────────────


@pytest.mark.anyio
async def test_a_time_too_close_is_refused_before_the_upload(clock):
    """#2077: seven seconds ahead. Nothing is uploaded, nothing reaches Telegram."""
    telegram = _Telegram(clock)
    client = _SchedulingClient(telegram)

    with pytest.raises(ScheduleLeadTooShortError, match="nothing was sent"):
        await TelegramTransportSession(client).publish_files(_PEER, "p.png", schedule=_at(clock, 7))

    assert client.uploads == []
    assert telegram.requests == []


@pytest.mark.anyio
async def test_an_upload_that_eats_the_lead_stops_where_the_request_leaves(clock):
    """Twenty seconds ahead, an upload that takes ten: what is left is inside
    Telegram's window. The upload happened; the request did not leave."""
    telegram = _Telegram(clock)
    client = _SchedulingClient(telegram, upload_seconds=10.0)

    with pytest.raises(ScheduleLeadTooShortError, match="nothing was sent"):
        await TelegramTransportSession(client).publish_files(_PEER, "p.png", schedule=_at(clock, 20))

    assert client.uploads == ["p.png"]
    assert telegram.requests == []


@pytest.mark.anyio
async def test_a_schedule_with_room_reaches_telegram_as_given(clock):
    telegram = _Telegram(clock)
    schedule = _at(clock, 60)

    sent = await TelegramTransportSession(_SchedulingClient(telegram)).publish_files(
        _PEER, "p.png", schedule=schedule
    )

    assert sent.id == 501
    assert [_unix(request.schedule_date) for request in telegram.requests] == [_unix(schedule)]


@pytest.mark.anyio
async def test_a_schedule_telegram_publishes_at_once_comes_back_as_live_ids(clock):
    """The guard holds the local lead; a server clock that runs ahead can still
    land the date inside the window. The answer says so: these ids are live."""
    telegram = _Telegram(clock, ahead=6.0)
    client = _SchedulingClient(telegram)

    with pytest.raises(SchedulePublishedImmediatelyError) as published:
        await TelegramTransportSession(client).publish_files(
            _PEER, "p.png", schedule=_at(clock, MIN_SCHEDULE_LEAD_SEC)
        )

    assert published.value.message_ids == [901]
    assert len(telegram.requests) == 1


@pytest.mark.anyio
async def test_an_album_schedule_is_guarded_like_a_single_file(clock):
    telegram = _Telegram(clock)
    client = _SchedulingClient(telegram, upload_seconds=6.0)
    session = TelegramTransportSession(client)
    album = ["a.png", "b.png"]

    with pytest.raises(ScheduleLeadTooShortError):
        await session.publish_files(_PEER, album, schedule=_at(clock, 20))
    assert telegram.requests == []

    sent = await session.publish_files(_PEER, album, schedule=_at(clock, 60))
    assert [message.id for message in sent] == [501, 502]
    assert [type(request) for request in telegram.requests] == [SendMultiMediaRequest]


@pytest.mark.anyio
async def test_telethons_own_send_file_leaves_through_the_guard(clock):
    """The guard stands in for the client only while ``send_file`` runs. Telethon
    must send its request through it — a single file from ``send_file``, an
    album from its helper — or the check where the request leaves is bypassed."""
    base = _TelethonBase()
    stand_in = backends._ScheduleDispatch(base)

    def send(files: Any, ahead: float) -> Any:
        # Telethon's method is unbound and runs on the stand-in: that is how the guard runs it.
        return TelegramClient.send_file(stand_in, _PEER, files, schedule=_at(clock, ahead))  # type: ignore[arg-type]

    for too_close in ("p.png", ["a.png", "b.png"]):
        with pytest.raises(ScheduleLeadTooShortError):
            await send(too_close, 7)
    assert base.requests == []

    await send("p.png", 60)
    await send(["a.png", "b.png"], 60)

    assert [type(request) for request in base.requests] == [SendMediaRequest, SendMultiMediaRequest]


# ── the photo services ───────────────────────────────────────────────────────


def _pool_client(telegram: _Telegram, *, upload_seconds: float = 0.0, peer: Any = _CHANNEL) -> _SchedulingClient:
    """The client of the pool's one account. ``peer`` is the entity every target
    resolves to — a channel, or a private chat."""
    return _SchedulingClient(
        telegram,
        upload_seconds=upload_seconds,
        input_entity_resolver=lambda asked: peer,
        iter_messages_factory=telegram.iter_messages,
    )


def _task_service(pool: Any, db: Any) -> PhotoTaskService:
    """The real task and publish services over a store."""
    return PhotoTaskService(PhotoLoaderBundle.from_database(db), PhotoPublishService(pool, db=db))


async def _photo_service(
    harness_factory, db, telegram: _Telegram, *, upload_seconds: float = 0.0, peer: Any = _CHANNEL
):
    """The real task and publish services over the real pool and store."""
    harness = harness_factory()
    harness.queue_cli_client(phone="+7000", client=_pool_client(telegram, upload_seconds=upload_seconds, peer=peer))
    await harness.connect_account("+7000", session_string="s", is_primary=True)
    return _task_service(harness.pool, db)


async def _schedule(
    service: PhotoTaskService,
    clock: dict,
    files: list[str],
    seconds_ahead: float,
    *,
    mode: PhotoSendMode = PhotoSendMode.SEPARATE,
    caption: str | None = None,
    target: PhotoTarget | None = None,
):
    return await service.schedule_send(
        phone="+7000",
        target=target or PhotoTarget(dialog_id=-1001),
        file_paths=files,
        mode=mode,
        schedule_at=_at(clock, seconds_ahead),
        caption=caption,
    )


async def _registry(db) -> list[int]:
    rows = await db.execute_fetchall("SELECT message_id FROM sent_messages ORDER BY message_id")
    return [row["message_id"] for row in rows]


async def _registry_rows(db) -> list[tuple]:
    """The sent-messages registry as ``(message_id, source, ref)`` rows."""
    rows = await db.execute_fetchall("SELECT message_id, source, ref FROM sent_messages ORDER BY message_id")
    return [(row["message_id"], row["source"], row["ref"]) for row in rows]


async def _registry_media(db) -> list[tuple]:
    """The sent-messages registry as ``(message_id, media_type)`` rows (#2470)."""
    rows = await db.execute_fetchall("SELECT message_id, media_type FROM sent_messages ORDER BY message_id")
    return [(row["message_id"], row["media_type"]) for row in rows]


def _images(tmp_path, count: int) -> list[str]:
    paths = [tmp_path / f"{index}.jpg" for index in range(count)]
    for path in paths:
        path.write_bytes(b"x")
    return [str(path) for path in paths]


async def _stored(db, item_id: int):
    """``(item, batch)`` as the store holds them now."""
    row = await db.repos.photo_loader.get_item(item_id)
    assert row is not None and row.batch_id is not None
    return row, await db.repos.photo_loader.get_batch(row.batch_id)


def _time_is_up(clock: dict, item: PhotoBatchItem, seconds: float = 30.0) -> None:
    """Move the clock ``seconds`` past the item's schedule time."""
    assert item.schedule_at is not None
    clock["now"] = item.schedule_at.timestamp() + seconds


class _NoJobs:
    """The auto-upload service as ``run-due`` sees it with no job due."""

    async def run_due(self, *args, **kwargs):
        return [] if kwargs.get("dry_run") else 0


async def _run_due_from_cli(
    tasks: PhotoTaskService, *, auto: Any = None, item_id: int | None = None, dry_run: bool = False
) -> int:
    """Exit code of the real ``photo-loader run-due`` body run over ``tasks``
    (and ``auto``, the auto-upload service: no job unless the test brings one)."""
    async def _run(_config_path, body):
        await body(SimpleNamespace(tasks=tasks, auto=auto if auto is not None else _NoJobs()))

    with patch.object(photo_loader, "_run_with_services", _run):
        try:
            await photo_loader.run_due_impl("config.yaml", item_id=item_id, dry_run=dry_run)
        except typer.Exit as exc:
            return exc.exit_code
    return 0


@pytest.mark.anyio
async def test_a_photo_scheduled_seconds_ahead_is_not_sent(db, tmp_path, clock, real_pool_harness_factory):
    """#2077: seven seconds ahead. Nothing is uploaded or dispatched, and the
    item says why instead of reading ``scheduled`` with a live id on it."""
    telegram = _Telegram(clock)
    service = await _photo_service(real_pool_harness_factory, db, telegram)
    image = tmp_path / "one.jpg"
    image.write_bytes(b"x")

    with pytest.raises(ScheduleLeadTooShortError, match="nothing was sent"):
        await _schedule(service, clock, [str(image)], 7)

    assert telegram.requests == []
    item = (await service.list_items())[0]
    assert item.status is PhotoBatchStatus.FAILED
    assert item.error is not None and "nothing was sent" in item.error
    assert (await service.list_batches())[0].status is PhotoBatchStatus.FAILED
    assert await _registry(db) == []


@pytest.mark.anyio
async def test_a_photo_whose_upload_ate_the_lead_is_not_dispatched(db, tmp_path, clock, real_pool_harness_factory):
    telegram = _Telegram(clock)
    service = await _photo_service(real_pool_harness_factory, db, telegram, upload_seconds=10.0)
    image = tmp_path / "one.jpg"
    image.write_bytes(b"x")

    with pytest.raises(ScheduleLeadTooShortError, match="nothing was sent"):
        await _schedule(service, clock, [str(image)], 20)

    assert telegram.requests == []
    item = (await service.list_items())[0]
    assert item.status is PhotoBatchStatus.FAILED
    assert item.error is not None and "nothing was sent" in item.error
    assert await _registry(db) == []


@pytest.mark.anyio
async def test_a_photo_with_room_stays_a_cancellable_schedule(db, tmp_path, clock, real_pool_harness_factory):
    """The control: a time with room is queued on Telegram as given."""
    telegram = _Telegram(clock)
    service = await _photo_service(real_pool_harness_factory, db, telegram, upload_seconds=3.0)
    image = tmp_path / "one.jpg"
    image.write_bytes(b"x")

    item = await _schedule(service, clock, [str(image)], 60)

    assert item.status is PhotoBatchStatus.SCHEDULED
    assert item.telegram_message_ids == [501]
    assert [_unix(request.schedule_date) for request in telegram.requests] == [_unix(_at(clock, 57))]
    assert await _registry(db) == []
    # Its time is still to come: a due run neither claims it (#2076) nor reads
    # the chat for it (#2330) — the chat holds nothing of it yet.
    assert await service.run_due() == 0
    assert telegram.reads == []
    row, _batch = await _stored(db, item.id or 0)
    assert row.status is PhotoBatchStatus.SCHEDULED
    assert await _registry(db) == []


@pytest.mark.anyio
async def test_a_photo_telegram_published_at_once_is_recorded_as_delivered(
    db, tmp_path, clock, real_pool_harness_factory
):
    """The answer confirms publication: the id is a live message. It belongs to
    the registry and to a completed item, never to a schedule a cancel could
    claim to take back."""
    telegram = _Telegram(clock, ahead=6.0)
    service = await _photo_service(real_pool_harness_factory, db, telegram)
    image = tmp_path / "one.jpg"
    image.write_bytes(b"x")

    with pytest.raises(SchedulePublishedImmediatelyError, match=r"photo item #\d+") as published:
        await _schedule(service, clock, [str(image)], MIN_SCHEDULE_LEAD_SEC)

    assert published.value.message_ids == [901]
    item = (await service.list_items())[0]
    assert item.status is PhotoBatchStatus.COMPLETED
    assert item.telegram_message_ids == [901]
    assert item.error is not None and "message ids [901] are live" in item.error
    assert (await service.list_batches())[0].status is PhotoBatchStatus.COMPLETED
    assert await _registry(db) == [901]
    # The published messages rode the error: the registry names the photo (#2470).
    assert await _registry_media(db) == [(901, "photo")]
    assert item.id is not None
    with patch.object(service._publish, "unschedule", new_callable=AsyncMock) as unschedule:
        assert await service.cancel_item(item.id) is False
    unschedule.assert_not_awaited()


@pytest.mark.anyio
async def test_live_ids_never_become_the_cancel_handle_of_a_partial_schedule(
    db, tmp_path, clock, real_pool_harness_factory
):
    """Two files, a server clock seven seconds ahead, two seconds of upload
    each. The first is queued (11 s there), the second is published at once
    (9 s): the item keeps the handle of the first and names the second."""
    telegram = _Telegram(clock, ahead=7.0)
    service = await _photo_service(real_pool_harness_factory, db, telegram, upload_seconds=2.0)
    files = []
    for name in ("a.jpg", "b.jpg"):
        path = tmp_path / name
        path.write_bytes(b"x")
        files.append(str(path))

    item = await _schedule(service, clock, files, 20)

    assert item.status is PhotoBatchStatus.SCHEDULED
    assert item.telegram_message_ids == [501]
    assert item.error is not None and "message ids [901] are live" in item.error
    assert await _registry(db) == [901]
    assert item.id is not None
    with patch.object(service._publish, "unschedule", new_callable=AsyncMock) as unschedule:
        # Telegram's answer names the queued id and nothing that went out: a
        # confirmed cancel (#2076).
        unschedule.return_value = ScheduledDeletion([501], {})
        assert await service.cancel_item(item.id) is True
    assert unschedule.await_args is not None
    assert list(unschedule.await_args.kwargs["message_ids"]) == [501]
    # The cancel takes the handle away, not the note that 901 is out: a reader
    # of the row must not come to schedule this item again (#2076, #2077).
    row = (await service.list_items())[0]
    assert row.status is PhotoBatchStatus.CANCELLED
    assert row.error == item.error


async def _partial_schedule(harness_factory, db, tmp_path, clock) -> tuple[PhotoTaskService, Any]:
    """The partial schedule of the test above: the item keeps the handle of
    the file that was queued (501) and its error names the one Telegram
    published at once (901)."""
    telegram = _Telegram(clock, ahead=7.0)
    service = await _photo_service(harness_factory, db, telegram, upload_seconds=2.0)
    files = []
    for name in ("a.jpg", "b.jpg"):
        path = tmp_path / name
        path.write_bytes(b"x")
        files.append(str(path))

    item = await _schedule(service, clock, files, 20)

    assert item.id is not None
    assert item.telegram_message_ids == [501]
    assert item.error is not None and "message ids [901] are live" in item.error
    return service, item


@pytest.mark.anyio
async def test_the_live_ids_of_a_partial_schedule_outlive_an_unconfirmed_cancel(
    db, tmp_path, clock, real_pool_harness_factory
):
    """#2076 on #2077. A cancel Telegram does not confirm writes its own reason
    on the row. It goes under the note that 901 is out, not over it, and the
    confirmed cancel that follows takes off only its own line."""
    service, item = await _partial_schedule(real_pool_harness_factory, db, tmp_path, clock)

    answers = [ScheduledDeletion([], {}), ScheduledDeletion([501], {})]  # nothing said, then confirmed
    with patch.object(service._publish, "unschedule", new_callable=AsyncMock) as unschedule:
        unschedule.side_effect = answers
        assert await service.cancel_item(item.id) is False
        row = (await service.list_items())[0]
        assert row.status is PhotoBatchStatus.SCHEDULED
        assert row.error is not None
        assert row.error.splitlines()[0] == item.error
        assert row.error.splitlines()[-1].endswith("the cancel can be retried.")

        result = await service.cancel_item_result(item.id)

    assert result.cancelled
    assert result.reason == item.error
    row = (await service.list_items())[0]
    assert row.status is PhotoBatchStatus.CANCELLED
    assert row.error == item.error


@pytest.mark.anyio
async def test_a_late_cancel_of_a_partial_schedule_keeps_the_note_of_what_was_live(
    db, tmp_path, clock, real_pool_harness_factory
):
    """#2076 on #2077. The queued half of a partial schedule went out before
    the cancel reached Telegram. The row takes the new post and keeps, above
    the reason, the note about the one that was live before."""
    service, item = await _partial_schedule(real_pool_harness_factory, db, tmp_path, clock)

    with patch.object(service._publish, "unschedule", new_callable=AsyncMock) as unschedule:
        unschedule.return_value = ScheduledDeletion([], {501: [902]})
        result = await service.cancel_item_result(item.id)

    assert result.cancelled is False
    row = (await service.list_items())[0]
    assert row.status is PhotoBatchStatus.COMPLETED
    assert row.telegram_message_ids == [902]
    assert row.error is not None
    assert row.error.splitlines()[0] == item.error
    assert "902" in row.error


# ── #2330: a read of the chat completes the schedule Telegram published ──────
#
# A ``scheduled`` row is no due work (#2076): the claim takes ``pending`` only,
# so after its time nothing looked at the item, and the post Telegram published
# left it ``scheduled`` for ever — no live id on the row, nothing in
# ``messages sent``, the batch still ``scheduled``. The due run now reads the
# chat for it.


def _members_photo(stamp: datetime, message_id: int, *, own: bool) -> types.Message:
    """A photo post in the target chat at ``stamp`` — another member's, or the account's own."""
    return types.Message(
        id=message_id,
        peer_id=_CHANNEL,
        message="",
        date=stamp,
        media=_photo(stamp),
        out=own,
    )


@pytest.mark.anyio
async def test_a_scheduled_photo_is_completed_once_the_chat_holds_it(
    db, tmp_path, clock, real_pool_harness_factory
):
    """#2330: Telegram published the post at its time. The due run claims
    nothing and reads the chat for the item instead: ``completed`` with the live
    id — what a photo Telegram published at once gets (#2077) — a row in
    ``messages sent``, and the batch with it."""
    telegram = _Telegram(clock)
    telegram.read_seconds = 4.0
    service = await _photo_service(real_pool_harness_factory, db, telegram)
    image = tmp_path / "one.jpg"
    image.write_bytes(b"x")
    item = await _schedule(service, clock, [str(image)], 60, caption="cap")
    assert item.id is not None and item.schedule_at is not None
    _time_is_up(clock, item)

    assert await service.run_due() == 0  # nothing was due: the claim stays pending-only

    row, batch = await _stored(db, item.id)
    assert row.status is PhotoBatchStatus.COMPLETED
    assert row.telegram_message_ids == [1001]
    assert row.error is None
    # The clock is read where the row is written (#2291): after the chat read.
    assert row.completed_at == item.schedule_at + timedelta(seconds=30 + 4)
    assert batch.status is PhotoBatchStatus.COMPLETED
    assert await _registry_rows(db) == [(1001, "photo_publish", f"photo_item:{item.id}")]
    # The claim takes the post it read: the row names its media class too (#2470).
    assert await _registry_media(db) == [(1001, "photo")]
    # The registry row carries the post's own date, not the read's (#2377).
    stamps = await db.execute_fetchall("SELECT sent_at FROM sent_messages")
    assert [row["sent_at"] for row in stamps] == [item.schedule_at.isoformat()]
    assert service.last_run_settled == 1
    assert len(telegram.reads) == 1
    # Nothing left for Telegram but the schedule itself: no send, no unschedule.
    assert [type(request) for request in telegram.requests] == [SendMediaRequest]


@pytest.mark.anyio
async def test_a_scheduled_album_is_completed_with_the_whole_group(
    db, tmp_path, clock, real_pool_harness_factory
):
    """#2330, the album report: three photos queued as one album go out as one
    group. The item takes all three live ids — an album is one post."""
    telegram = _Telegram(clock)
    service = await _photo_service(real_pool_harness_factory, db, telegram)
    item = await _schedule(service, clock, _images(tmp_path, 3), 60, mode=PhotoSendMode.ALBUM)
    assert item.id is not None
    assert item.telegram_message_ids == [501, 502, 503]
    _time_is_up(clock, item)

    assert await service.run_due() == 0

    row, batch = await _stored(db, item.id)
    assert row.status is PhotoBatchStatus.COMPLETED
    assert row.telegram_message_ids == [1001, 1002, 1003]
    assert batch.status is PhotoBatchStatus.COMPLETED
    assert await _registry(db) == [1001, 1002, 1003]


@pytest.mark.anyio
async def test_a_long_scheduled_album_is_completed_as_its_groups(
    db, tmp_path, clock, real_pool_harness_factory
):
    """#2330 on #1981: twelve photos are two Telegram albums, ten and two, the
    caption on the first photo of the first. Both groups are the item's post."""
    telegram = _Telegram(clock)
    service = await _photo_service(real_pool_harness_factory, db, telegram)
    item = await _schedule(service, clock, _images(tmp_path, 12), 60, mode=PhotoSendMode.ALBUM, caption="cap")
    assert item.id is not None
    assert item.telegram_message_ids == list(range(501, 513))
    _time_is_up(clock, item)

    assert await service.run_due() == 0

    row, batch = await _stored(db, item.id)
    assert row.status is PhotoBatchStatus.COMPLETED
    assert row.telegram_message_ids == list(range(1001, 1013))
    assert batch.status is PhotoBatchStatus.COMPLETED
    assert await _registry(db) == list(range(1001, 1013))


@pytest.mark.anyio
async def test_a_caption_in_markdown_is_read_as_telegram_stored_it(
    db, tmp_path, clock, real_pool_harness_factory
):
    """The caption goes through the client's Markdown before Telegram stores it
    (the #2116 lesson): ``cap **bold**`` is in the chat as ``cap bold``. The
    post is the item's all the same; the registry keeps the caption as given."""
    telegram = _Telegram(clock)
    service = await _photo_service(real_pool_harness_factory, db, telegram)
    image = tmp_path / "one.jpg"
    image.write_bytes(b"x")
    item = await _schedule(service, clock, [str(image)], 60, caption="cap **bold**")
    assert item.id is not None
    _time_is_up(clock, item)

    assert await service.run_due() == 0

    row, _batch = await _stored(db, item.id)
    assert row.status is PhotoBatchStatus.COMPLETED
    assert row.telegram_message_ids == [1001]
    rows = await db.execute_fetchall("SELECT message_id, text FROM sent_messages ORDER BY message_id")
    assert [(entry["message_id"], entry["text"]) for entry in rows] == [(1001, "cap **bold**")]


@pytest.mark.anyio
async def test_a_post_the_chat_does_not_hold_yet_leaves_the_item_scheduled(
    db, tmp_path, clock, real_pool_harness_factory
):
    """A chat without the post so near the time says nothing: the item keeps
    its cancel handle, nothing is recorded, no reason is written. The next run
    finds the post."""
    telegram = _Telegram(clock)
    service = await _photo_service(real_pool_harness_factory, db, telegram)
    image = tmp_path / "one.jpg"
    image.write_bytes(b"x")
    item = await _schedule(service, clock, [str(image)], 60)
    assert item.id is not None
    telegram.holds_back = True
    _time_is_up(clock, item)

    assert await service.run_due() == 0

    row, batch = await _stored(db, item.id)
    assert row.status is PhotoBatchStatus.SCHEDULED
    assert row.telegram_message_ids == [501]
    assert row.error is None
    assert batch.status is PhotoBatchStatus.SCHEDULED
    assert await _registry(db) == []
    assert service.last_run_settled == 0

    telegram.holds_back = False  # the post is out now

    assert await service.run_due() == 0
    row, _batch = await _stored(db, item.id)
    assert row.status is PhotoBatchStatus.COMPLETED
    assert row.telegram_message_ids == [1001]


@pytest.mark.anyio
async def test_another_members_post_at_the_schedule_time_is_not_taken(
    db, tmp_path, clock, real_pool_harness_factory
):
    """Every discriminator stays: another member's photo sits in the chat at
    the very second, and it is not the item's post. The item's own photo, once
    it lands next to it, is the one taken."""
    telegram = _Telegram(clock)
    service = await _photo_service(real_pool_harness_factory, db, telegram)
    image = tmp_path / "one.jpg"
    image.write_bytes(b"x")
    item = await _schedule(service, clock, [str(image)], 60)
    assert item.id is not None and item.schedule_at is not None
    telegram.holds_back = True
    telegram.chat.insert(0, _members_photo(item.schedule_at, 2001, own=False))
    _time_is_up(clock, item)

    assert await service.run_due() == 0

    row, _batch = await _stored(db, item.id)
    assert row.status is PhotoBatchStatus.SCHEDULED
    assert await _registry(db) == []
    assert service.last_run_settled == 0

    telegram.holds_back = False  # the scheduled photo lands in the same second

    assert await service.run_due() == 0
    row, _batch = await _stored(db, item.id)
    assert row.status is PhotoBatchStatus.COMPLETED
    assert row.telegram_message_ids == [1001]
    assert await _registry(db) == [1001]


@pytest.mark.anyio
async def test_another_members_post_at_the_schedule_time_is_no_proof_that_nothing_was_sent(
    db, tmp_path, clock, real_pool_harness_factory
):
    """The day-old verdict, guarded: in a channel the account is not the only
    one who posts, and ``out`` is the one word on whose post it is. A photo
    another member has at the very second does not let the item be declared
    never sent — it stays ``scheduled`` with the note, never ``cancelled``."""
    telegram = _Telegram(clock)
    service = await _photo_service(real_pool_harness_factory, db, telegram)
    image = tmp_path / "one.jpg"
    image.write_bytes(b"x")
    item = await _schedule(service, clock, [str(image)], 60)
    assert item.id is not None and item.schedule_at is not None
    telegram.scheduled.clear()  # taken out of the queue before its time
    telegram.chat.insert(0, _members_photo(item.schedule_at, 2001, own=False))
    _time_is_up(clock, item)
    clock["now"] += 24 * 60 * 60

    assert await service.run_due() == 0

    row, batch = await _stored(db, item.id)
    assert row.status is PhotoBatchStatus.SCHEDULED
    assert row.error is not None
    assert "stays scheduled" in row.error
    assert batch.status is PhotoBatchStatus.SCHEDULED
    assert await _registry(db) == []


@pytest.mark.anyio
async def test_a_schedule_removed_on_telegrams_side_is_cancelled_after_a_day(
    db, tmp_path, clock, real_pool_harness_factory
):
    """Nothing was sent for it, and no verb could close the row (#2076: past
    the time a cancel is uncertain). A day after the time the read has the last
    word: the chat holds nothing of the account near the time, so the schedule
    was removed on Telegram's side — the item is ``cancelled``, and a caller may
    schedule the files again."""
    telegram = _Telegram(clock)
    service = await _photo_service(real_pool_harness_factory, db, telegram)
    image = tmp_path / "one.jpg"
    image.write_bytes(b"x")
    item = await _schedule(service, clock, [str(image)], 60)
    assert item.id is not None
    telegram.scheduled.clear()  # taken out of the queue before its time
    _time_is_up(clock, item)

    assert await service.run_due() == 0
    row, _batch = await _stored(db, item.id)
    assert row.status is PhotoBatchStatus.SCHEDULED  # so near the time: read again next run
    assert row.error is None

    clock["now"] += 24 * 60 * 60

    assert await service.run_due() == 0

    row, batch = await _stored(db, item.id)
    assert row.status is PhotoBatchStatus.CANCELLED
    assert row.error is not None
    assert "nothing was sent" in row.error and "removed on Telegram's side" in row.error
    assert batch.status is PhotoBatchStatus.CANCELLED
    assert await _registry(db) == []
    # Nothing was sent or unscheduled for it, and nothing is read any more.
    assert [type(request) for request in telegram.requests] == [SendMediaRequest]
    assert len(telegram.reads) == 2
    assert await service.run_due() == 0
    assert len(telegram.reads) == 2


@pytest.mark.anyio
async def test_a_read_the_flood_refused_leaves_the_item_scheduled_without_a_traceback(
    db, tmp_path, clock, real_pool_harness_factory, caplog
):
    """A read of the chat is a request like any other: the flood can refuse
    it. One warning and no traceback, nothing on the row — and the item is read
    again on the next run. The wait that read earned is account-wide, and a
    confirmation does not wait it out: the next run takes no client for the
    account, and nothing leaves for Telegram."""
    telegram = _Telegram(clock)
    telegram.refused_reads = 1
    service = await _photo_service(real_pool_harness_factory, db, telegram)
    image = tmp_path / "one.jpg"
    image.write_bytes(b"x")
    item = await _schedule(service, clock, [str(image)], 60)
    assert item.id is not None
    _time_is_up(clock, item)
    logger = "tg_agent.services.photo_task_service"

    with caplog.at_level(logging.WARNING, logger=logger):
        assert await service.run_due() == 0  # the due items are not the read's to fail
        assert len(telegram.reads) == 1
        assert await service.run_due() == 0

    row, batch = await _stored(db, item.id)
    assert row.status is PhotoBatchStatus.SCHEDULED
    assert row.telegram_message_ids == [501]
    assert row.error is None
    assert batch.status is PhotoBatchStatus.SCHEDULED
    assert await _registry(db) == []
    # The second read never left: the account is under the flood wait, and the
    # confirmation takes no client rather than wait it out.
    assert len(telegram.reads) == 1
    warnings = [record for record in caplog.records if record.name == logger]
    assert len(warnings) == 2
    assert all(record.levelno == logging.WARNING and record.exc_info is None for record in warnings)
    assert all(f"photo item #{item.id}" in record.getMessage() for record in warnings)
    assert "Telegram FloodWait" in warnings[0].getMessage()
    assert warnings[1].getMessage().endswith(": no_client")


@pytest.mark.anyio
async def test_the_queued_half_of_a_partial_schedule_is_completed_on_its_own(
    db, tmp_path, clock, real_pool_harness_factory
):
    """#2330 on #2077: two files, the first queued and the second published at
    once. The row holds one scheduled id and the note that the other photo is
    live. One post goes out at the time and it is the item's — the row's own
    count says how many to expect, not the number of files."""
    service, item = await _partial_schedule(real_pool_harness_factory, db, tmp_path, clock)
    assert item.id is not None
    assert await _registry(db) == [901]
    _time_is_up(clock, item)

    assert await service.run_due() == 0

    row, batch = await _stored(db, item.id)
    assert row.status is PhotoBatchStatus.COMPLETED
    # 1001 is the photo Telegram published at once, in the chat since eleven
    # seconds in; the queued one went out at the time as 1002.
    assert row.telegram_message_ids == [1002]
    assert row.error == item.error  # the note that 901 is live stays
    assert batch.status is PhotoBatchStatus.COMPLETED
    assert await _registry(db) == [901, 1002]


@pytest.mark.anyio
async def test_another_post_of_the_account_at_the_schedule_time_leaves_the_item_unconfirmed(
    db, tmp_path, clock, real_pool_harness_factory
):
    """Two of the account's own photos sit at the schedule time and the item
    expects one. Neither is taken for the item's — and the item is not
    cancelled either: the chat does hold the account's posts there. A day later
    the row says so, and it is read no more."""
    telegram = _Telegram(clock)
    service = await _photo_service(real_pool_harness_factory, db, telegram)
    image = tmp_path / "one.jpg"
    image.write_bytes(b"x")
    item = await _schedule(service, clock, [str(image)], 60)
    assert item.id is not None and item.schedule_at is not None
    telegram.holds_back = True  # the scheduled photo itself never goes out
    for offset in range(2):
        telegram.chat.insert(0, _members_photo(item.schedule_at, 2001 + offset, own=True))
    _time_is_up(clock, item)

    assert await service.run_due() == 0
    row, _batch = await _stored(db, item.id)
    assert row.status is PhotoBatchStatus.SCHEDULED
    assert row.error is None

    clock["now"] += 24 * 60 * 60

    assert await service.run_due() == 0

    row, batch = await _stored(db, item.id)
    assert row.status is PhotoBatchStatus.SCHEDULED
    assert row.error is not None
    assert "stays scheduled" in row.error
    assert batch.status is PhotoBatchStatus.SCHEDULED
    assert await _registry(db) == []
    reads = len(telegram.reads)

    assert await service.run_due() == 0
    assert len(telegram.reads) == reads  # the row's note is where the reads stop


@pytest.mark.anyio
async def test_an_album_of_more_than_one_page_is_completed_in_full(
    db, tmp_path, clock, real_pool_harness_factory
):
    """#2330 review: 21 photos are three Telegram albums — more messages than one
    read of the chat takes. The read goes on page by page until the matching
    window is covered, and the item is completed with all 21 live ids."""
    telegram = _Telegram(clock)
    service = await _photo_service(real_pool_harness_factory, db, telegram)
    item = await _schedule(service, clock, _images(tmp_path, 21), 60, mode=PhotoSendMode.ALBUM, caption="cap")
    assert item.id is not None
    assert item.telegram_message_ids == list(range(501, 522))
    _time_is_up(clock, item)

    assert await service.run_due() == 0

    row, batch = await _stored(db, item.id)
    assert row.status is PhotoBatchStatus.COMPLETED
    assert row.telegram_message_ids == list(range(1001, 1022))
    assert batch.status is PhotoBatchStatus.COMPLETED
    assert await _registry(db) == list(range(1001, 1022))
    # One read of the chat, sized to hold more than one page of the album.
    assert len(telegram.reads) == 1
    assert telegram.reads[0]["limit"] >= 21


@pytest.mark.anyio
async def test_one_published_photo_does_not_confirm_two_items(
    db, tmp_path, clock, real_pool_harness_factory
):
    """#2330 review: two uncaptioned single photos scheduled for the same chat at
    the same second, one removed on Telegram. The one post left matches either
    row, and the registry says whose it is: the first item completes, the second
    stays scheduled — its own post is not in the chat — with the post named as
    another item's, and is read no more."""
    telegram = _Telegram(clock)
    service = await _photo_service(real_pool_harness_factory, db, telegram)
    image = tmp_path / "one.jpg"
    image.write_bytes(b"x")
    first = await _schedule(service, clock, [str(image)], 60)
    second = await _schedule(service, clock, [str(image)], 60)
    assert first.id is not None and second.id is not None
    _time_is_up(clock, first)
    # Telegram publishes what is due as the chat is read: both posts are out.
    async for _message in telegram.iter_messages(_CHANNEL):
        pass
    assert len(telegram.chat) == 2
    telegram.chat.pop(0)  # one was removed on Telegram's side

    assert await service.run_due() == 0

    done, _kept = await _stored(db, first.id)
    kept, batch = await _stored(db, second.id)
    assert done.status is PhotoBatchStatus.COMPLETED
    assert kept.status is PhotoBatchStatus.SCHEDULED
    assert batch.status is PhotoBatchStatus.SCHEDULED
    live_id = done.telegram_message_ids[0]
    assert await _registry_rows(db) == [(live_id, "photo_publish", f"photo_item:{first.id}")]

    clock["now"] += 24 * 60 * 60
    assert await service.run_due() == 0

    kept, batch = await _stored(db, second.id)
    assert kept.status is PhotoBatchStatus.SCHEDULED
    assert kept.error is not None
    assert f"photo_item:{first.id}" in kept.error and "stays scheduled" in kept.error
    assert batch.status is PhotoBatchStatus.SCHEDULED
    reads = len(telegram.reads)
    # A targeted run answers the same way: the post is not taken for this item.
    assert await service.run_due(item_id=second.id) == 0
    assert len(telegram.reads) == reads


@pytest.mark.anyio
async def test_a_full_page_does_not_hide_a_post_below_its_boundary(
    db, tmp_path, clock, real_pool_harness_factory
):
    """#2330 review: the read does not stop at a full page — a competing post just
    below its boundary is seen before the item is judged. A day later the row
    says the chat holds photo posts near the time, not that the read came short."""
    telegram = _Telegram(clock)
    service = await _photo_service(real_pool_harness_factory, db, telegram)
    image = tmp_path / "one.jpg"
    image.write_bytes(b"x")
    item = await _schedule(service, clock, [str(image)], 60)
    assert item.id is not None and item.schedule_at is not None
    telegram.holds_back = True  # the scheduled photo itself never goes out
    stamp = item.schedule_at
    # A full page of chatter newer than the window, and one own photo below it —
    # as the chat keeps them: newest first, the ids descending with them.
    telegram.chat = [
        types.Message(
            id=2119 - offset, peer_id=_CHANNEL, message="chat", date=stamp - timedelta(seconds=offset)
        )
        for offset in range(20)
    ] + telegram.chat
    telegram.chat.append(_members_photo(stamp - timedelta(seconds=25), 2099, own=True))
    _time_is_up(clock, item)

    assert await service.run_due() == 0
    row, _batch = await _stored(db, item.id)
    assert row.status is PhotoBatchStatus.SCHEDULED
    assert row.error is None

    clock["now"] += 24 * 60 * 60
    assert await service.run_due() == 0

    row, batch = await _stored(db, item.id)
    assert row.status is PhotoBatchStatus.SCHEDULED
    assert row.error is not None
    assert "photo post(s) near the time" in row.error
    assert "did not reach back" not in row.error
    assert batch.status is PhotoBatchStatus.SCHEDULED


@pytest.mark.anyio
async def test_a_lost_registry_write_is_made_by_the_next_run_without_resending(
    db, tmp_path, clock, real_pool_harness_factory, monkeypatch, caplog
):
    """#2330 review: the confirmation's registry write is checked — a write that
    fails leaves the item scheduled with one warning, and the next run makes the
    row and completes the item. Nothing is sent again for it."""
    telegram = _Telegram(clock)
    service = await _photo_service(real_pool_harness_factory, db, telegram)
    image = tmp_path / "one.jpg"
    image.write_bytes(b"x")
    item = await _schedule(service, clock, [str(image)], 60)
    assert item.id is not None
    _time_is_up(clock, item)

    original = db.repos.sent_messages.claim_for_ref
    state = {"fail_once": True}

    async def maybe_fail_once(*args: Any, **kwargs: Any):
        if state["fail_once"]:
            state["fail_once"] = False
            raise RuntimeError("simulated one-shot registry failure")
        return await original(*args, **kwargs)

    monkeypatch.setattr(db.repos.sent_messages, "claim_for_ref", maybe_fail_once)

    with caplog.at_level(logging.WARNING, logger="tg_agent.services.photo_task_service"):
        assert await service.run_due() == 0
    row, batch = await _stored(db, item.id)
    assert row.status is PhotoBatchStatus.SCHEDULED  # the post is not lost to the write
    assert batch.status is PhotoBatchStatus.SCHEDULED
    assert await _registry(db) == []
    assert any("did not answer" in record.getMessage() for record in caplog.records)

    state["fail_once"] = False
    assert await service.run_due() == 0

    row, batch = await _stored(db, item.id)
    assert row.status is PhotoBatchStatus.COMPLETED
    assert row.telegram_message_ids == [1001]
    assert batch.status is PhotoBatchStatus.COMPLETED
    assert await _registry(db) == [1001]
    # Nothing was sent again: the schedule request is all Telegram ever saw.
    assert [type(request) for request in telegram.requests] == [SendMediaRequest]


@pytest.mark.anyio
async def test_run_due_dry_run_names_the_scheduled_item(
    db, tmp_path, clock, real_pool_harness_factory, capsys
):
    """#2330, the dry-run report: the preview showed the auto jobs alone. It
    names the scheduled items past their time the run would read the chat for,
    and the due items it would send — and it reads nothing."""
    telegram = _Telegram(clock)
    service = await _photo_service(real_pool_harness_factory, db, telegram)
    image = tmp_path / "one.jpg"
    image.write_bytes(b"x")
    item = await _schedule(service, clock, [str(image)], 60)
    assert item.id is not None
    minute_ago = datetime.fromtimestamp(clock["now"], tz=timezone.utc) - timedelta(minutes=1)
    batch_id = await service.create_batch(
        phone="+7000",
        target=PhotoTarget(dialog_id=-1001),
        entries=[{"files": [str(image)], "at": minute_ago.isoformat()}],
    )
    assert await service.publish_batch(batch_id) == 1
    _time_is_up(clock, item)

    assert await _run_due_from_cli(service, dry_run=True) == 0

    out = capsys.readouterr().out
    since = item.schedule_at.astimezone(timezone.utc).isoformat()
    assert (
        "[dry-run] Would read the chat for 1 scheduled photo item(s) past their time: "
        f"#{item.id} (since {since})"
    ) in out
    assert "[dry-run] Would process 1 due photo item(s); nothing sent." in out
    assert "[dry-run] Would process 0 due auto job(s); nothing sent." in out
    assert telegram.reads == []
    row, _batch = await _stored(db, item.id)
    assert row.status is PhotoBatchStatus.SCHEDULED


@pytest.mark.anyio
async def test_run_due_item_id_settles_a_scheduled_item(
    db, tmp_path, clock, real_pool_harness_factory, capsys
):
    """#2330, the issue's own steps: ``run-due --item-id`` on the scheduled
    item past its time. Nothing is due to send; the post is found in the chat,
    and its own line says so — the pinned summary line stays as it was."""
    telegram = _Telegram(clock)
    service = await _photo_service(real_pool_harness_factory, db, telegram)
    image = tmp_path / "one.jpg"
    image.write_bytes(b"x")
    item = await _schedule(service, clock, [str(image)], 60)
    assert item.id is not None
    _time_is_up(clock, item)

    assert await _run_due_from_cli(service, item_id=item.id) == 0

    out = capsys.readouterr().out
    assert "Processed due photo items=0 auto_jobs=0 failed=0 deferred=0" in out
    assert "Scheduled posts confirmed in the chat=1" in out
    row, batch = await _stored(db, item.id)
    assert row.status is PhotoBatchStatus.COMPLETED
    assert row.telegram_message_ids == [1001]
    assert batch.status is PhotoBatchStatus.COMPLETED
    assert await _registry(db) == [1001]


@pytest.mark.anyio
async def test_a_read_that_keeps_failing_is_not_retried_for_ever(
    db, tmp_path, clock, real_pool_harness_factory, caplog
):
    """A chat that cannot be read is no verdict either. So near the time the
    read is retried on each run; a day later the row takes the note that ends
    the reads — the warning is not repeated on every tick for ever."""
    telegram = _Telegram(clock)
    telegram.refused_reads = 10**6  # every read meets the flood
    service = await _photo_service(real_pool_harness_factory, db, telegram)
    image = tmp_path / "one.jpg"
    image.write_bytes(b"x")
    item = await _schedule(service, clock, [str(image)], 60)
    assert item.id is not None
    _time_is_up(clock, item)
    logger = "tg_agent.services.photo_task_service"

    with caplog.at_level(logging.WARNING, logger=logger):
        assert await service.run_due() == 0
    row, _batch = await _stored(db, item.id)
    assert row.status is PhotoBatchStatus.SCHEDULED
    assert row.error is None  # so near the time: read again next run
    assert len([record for record in caplog.records if record.name == logger]) == 1
    caplog.clear()

    clock["now"] += 24 * 60 * 60

    with caplog.at_level(logging.WARNING, logger=logger):
        assert await service.run_due() == 0
        row, batch = await _stored(db, item.id)
        assert row.status is PhotoBatchStatus.SCHEDULED
        assert row.error is not None
        assert "stays scheduled" in row.error and "kept failing" in row.error
        assert batch.status is PhotoBatchStatus.SCHEDULED
        assert await _registry(db) == []
        assert len([record for record in caplog.records if record.name == logger]) == 1
        # The row's note is where the reads stop: nothing is tried, nothing logged.
        assert await service.run_due() == 0
    assert len([record for record in caplog.records if record.name == logger]) == 1


@pytest.mark.anyio
async def test_a_confirmation_read_never_waits_out_a_flood(
    db, tmp_path, clock, real_pool_harness_factory, monkeypatch
):
    """The sweep runs before the due items are claimed, so its read must not
    hold them up: a flooded account is not waited for. The item stays
    ``scheduled`` for the next run."""
    telegram = _Telegram(clock)
    service = await _photo_service(real_pool_harness_factory, db, telegram)
    image = tmp_path / "one.jpg"
    image.write_bytes(b"x")
    item = await _schedule(service, clock, [str(image)], 60)
    assert item.id is not None
    _time_is_up(clock, item)
    pool = service._publish._pool
    acquire = pool.get_client_by_phone
    asked: list = []

    async def _asking(phone, **kwargs):
        asked.append(kwargs.get("wait_for_flood"))
        return await acquire(phone, **kwargs)

    monkeypatch.setattr(pool, "get_client_by_phone", _asking)
    await pool.report_flood("+7000", 600)

    assert await service.run_due() == 0

    assert asked == [False]
    row, _batch = await _stored(db, item.id)
    assert row.status is PhotoBatchStatus.SCHEDULED
    assert telegram.reads == []  # nothing left for Telegram
    assert await _registry(db) == []


@pytest.mark.anyio
async def test_run_due_dry_run_with_item_id_mirrors_the_targeted_run(
    db, tmp_path, clock, real_pool_harness_factory, capsys
):
    """`run-due --item-id N` processes at most that item and runs no auto job.
    Its dry run says the same — the item's own due or scheduled line alone,
    and no auto-job plan (a review finding on #2330)."""
    telegram = _Telegram(clock)
    service = await _photo_service(real_pool_harness_factory, db, telegram)
    image = tmp_path / "one.jpg"
    image.write_bytes(b"x")
    scheduled = await _schedule(service, clock, [str(image)], 60)
    minute_ago = datetime.fromtimestamp(clock["now"], tz=timezone.utc) - timedelta(minutes=1)
    batch_id = await service.create_batch(
        phone="+7000",
        target=PhotoTarget(dialog_id=-1001),
        entries=[{"files": [str(image)], "at": minute_ago.isoformat()}],
    )
    assert await service.publish_batch(batch_id) == 1
    due = (await service._bundle.list_items_for_batch(batch_id))[0]
    assert scheduled.id is not None and due.id is not None and scheduled.schedule_at is not None
    _time_is_up(clock, scheduled)
    auto = SimpleNamespace(run_due=AsyncMock(return_value=[]))

    # The scheduled item: nothing of it is due to send, and the chat would be
    # read for it alone — not for any other, and no auto job would run.
    assert await _run_due_from_cli(service, auto=auto, item_id=scheduled.id, dry_run=True) == 0

    out = capsys.readouterr().out
    since = scheduled.schedule_at.astimezone(timezone.utc).isoformat()
    assert "[dry-run] Would process 0 due photo item(s); nothing sent.\n" in out
    assert (
        "[dry-run] Would read the chat for 1 scheduled photo item(s) past their time: "
        f"#{scheduled.id} (since {since})"
    ) in out
    assert "auto job" not in out
    auto.run_due.assert_not_awaited()

    # The due item: it alone would be sent, and no chat would be read.
    assert await _run_due_from_cli(service, auto=auto, item_id=due.id, dry_run=True) == 0

    assert capsys.readouterr().out == "[dry-run] Would process 1 due photo item(s); nothing sent.\n"
    auto.run_due.assert_not_awaited()

    # An id that is neither due nor scheduled: nothing would be done.
    assert await _run_due_from_cli(service, auto=auto, item_id=due.id + 1000, dry_run=True) == 0

    assert capsys.readouterr().out == "[dry-run] Would process 0 due photo item(s); nothing sent.\n"
    auto.run_due.assert_not_awaited()
    assert telegram.reads == []


@pytest.mark.anyio
async def test_run_due_dry_run_names_no_item_whose_reads_have_ended(
    db, tmp_path, clock, real_pool_harness_factory, capsys
):
    """An item the chat could not confirm ends its reads with a note on the
    row (#2330). The run never reads for it again, and the preview does not
    name it: both take the same list off the store (a review finding on #2330)."""
    telegram = _Telegram(clock)
    service = await _photo_service(real_pool_harness_factory, db, telegram)
    image = tmp_path / "one.jpg"
    image.write_bytes(b"x")
    ended = await _schedule(service, clock, [str(image)], 60)
    assert ended.id is not None and ended.schedule_at is not None
    telegram.scheduled.clear()  # its own post never goes out …
    for offset in range(2):  # … while two other posts of the account stand at its time
        telegram.chat.insert(0, _members_photo(ended.schedule_at, 2001 + offset, own=True))
    _time_is_up(clock, ended)
    clock["now"] += 24 * 60 * 60

    assert await service.run_due() == 0

    row, _batch = await _stored(db, ended.id)
    assert row.status is PhotoBatchStatus.SCHEDULED
    assert row.error is not None and "stays scheduled" in row.error  # its reads are over

    waiting = await _schedule(service, clock, [str(image)], 60)
    assert waiting.id is not None and waiting.schedule_at is not None
    telegram.holds_back = True
    _time_is_up(clock, waiting)
    now = datetime.fromtimestamp(clock["now"], tz=timezone.utc)

    assert await _run_due_from_cli(service, dry_run=True) == 0

    out = capsys.readouterr().out
    since = waiting.schedule_at.astimezone(timezone.utc).isoformat()
    assert (
        "[dry-run] Would read the chat for 1 scheduled photo item(s) past their time: "
        f"#{waiting.id} (since {since})"
    ) in out
    assert f"#{ended.id}" not in out
    # One rule for the run and the preview: the store lists the item still read for alone.
    listed = await db.repos.photo_loader.list_scheduled_past(now)
    assert [item.id for item in listed] == [waiting.id]
    reads = len(telegram.reads)

    assert await service.run_due() == 0
    assert len(telegram.reads) == reads + 1  # read for the waiting item, not for the ended one


# ── #2330 review: the read is Telethon's own, and the registry says whose a post is ──


@pytest.mark.anyio
async def test_the_read_is_one_telethons_own_iterator_makes(db, tmp_path, clock, real_pool_harness_factory):
    """#2330 review: the first page was asked for with ``offset_id=None``, and
    Telethon compares the offset with an integer — a ``TypeError`` before any
    history is read, on every item, for ever. The hand-written double took the
    ``None``. Every read here is Telethon's own ``iter_messages`` on a wire that
    answers from the chat: what the confirmation asks for is what it accepts —
    the date offset alone — and the paging is Telethon's own."""
    telegram = _Telegram(clock)
    service = await _photo_service(real_pool_harness_factory, db, telegram)
    item = await _schedule(service, clock, _images(tmp_path, 21), 60, mode=PhotoSendMode.ALBUM)
    assert item.id is not None and item.schedule_at is not None
    _time_is_up(clock, item)

    assert await service.run_due() == 0

    row, _batch = await _stored(db, item.id)
    assert row.status is PhotoBatchStatus.COMPLETED
    assert row.telegram_message_ids == list(range(1001, 1022))
    assert len(telegram.reads) == 1
    assert "offset_id" not in telegram.reads[0]
    first = telegram.wire.requests[0]
    assert first.kind is GetHistoryRequest
    assert first.offset_id == 0
    assert first.offset_date == item.schedule_at + timedelta(seconds=30)
    assert first.limit >= 21  # one request holds the whole album


@pytest.mark.anyio
async def test_another_accounts_post_of_the_same_number_is_no_contest(
    db, tmp_path, clock, real_pool_harness_factory
):
    """#2330 review: in a private chat the registry keeps no chat id — message
    ids are each account's own — so another account's row of the same number is
    a different message. Whose a post is, the registry says per account: the
    item completes, and the other account's row stays as it was."""
    telegram = _Telegram(clock)
    service = await _photo_service(real_pool_harness_factory, db, telegram, peer=_USER)
    image = tmp_path / "one.jpg"
    image.write_bytes(b"x")
    item = await _schedule(
        service, clock, [str(image)], 60, target=PhotoTarget(dialog_id=_USER.user_id, target_type="saved")
    )
    assert item.id is not None
    # Another account's post of the same number, recorded for its own item.
    await db.repos.sent_messages.record_many(
        "+7001", None, [1001], chat_type="dm", source="photo_publish", ref="photo_item:9001"
    )
    _time_is_up(clock, item)

    assert await service.run_due() == 0

    row, _batch = await _stored(db, item.id)
    assert row.status is PhotoBatchStatus.COMPLETED
    assert row.telegram_message_ids == [1001]
    rows = await db.execute_fetchall(
        "SELECT phone, chat_id, message_id, ref FROM sent_messages ORDER BY phone"
    )
    assert [tuple(entry) for entry in rows] == [
        ("+7000", None, 1001, f"photo_item:{item.id}"),
        ("+7001", None, 1001, "photo_item:9001"),
    ]


@pytest.mark.anyio
async def test_one_post_confirms_one_item_on_two_connections(tmp_path, clock, telethon_cli_spy):
    """#2330 review: the worker's tick and a targeted run — each on a connection
    of its own — both read the chat for two items that the one post in it
    matches (the other schedule was removed on Telegram's side), and both hold
    that answer before either writes. Who holds the post is read where it is
    recorded, in one transaction: one item completes, the other stays
    ``scheduled``."""
    path = str(tmp_path / "photo.db")
    worker_db = Database(path)
    cli_db = Database(path, session_encryption_secret=worker_db._session_encryption_secret)
    telegram = _Telegram(clock)
    await worker_db.initialize()
    await cli_db.initialize()
    try:
        harness = RealPoolHarness.build(
            db=worker_db, telethon_cli_spy=telethon_cli_spy, session_cache_dir=tmp_path / "sessions"
        )
        harness.queue_cli_client(phone="+7000", client=_pool_client(telegram))
        await harness.connect_account("+7000", session_string="s", is_primary=True)
        worker = _task_service(harness.pool, worker_db)
        cli = _task_service(harness.pool, cli_db)
        image = tmp_path / "one.jpg"
        image.write_bytes(b"x")
        first = await _schedule(worker, clock, [str(image)], 60)
        second = await _schedule(worker, clock, [str(image)], 60)
        assert first.id is not None and second.id is not None
        _time_is_up(clock, first)
        async for _message in telegram.iter_messages(_CHANNEL):
            pass  # Telegram publishes what is due as the chat is read: both posts are out
        telegram.chat.pop(0)  # one was removed on Telegram's side
        live_id = telegram.chat[0].id
        telegram.read_barrier = 2  # both reads hold the chat's whole answer before either ends

        assert await asyncio.gather(worker.run_due(), cli.run_due(item_id=second.id)) == [0, 0]

        done, done_batch = await _stored(worker_db, first.id)
        kept, kept_batch = await _stored(worker_db, second.id)
        # Which run recorded the post first is not ours to say; that one did is.
        if done.status is PhotoBatchStatus.SCHEDULED:
            done, kept, done_batch, kept_batch = kept, done, kept_batch, done_batch
        assert done.status is PhotoBatchStatus.COMPLETED
        assert done.telegram_message_ids == [live_id]
        assert done_batch.status is PhotoBatchStatus.COMPLETED
        assert kept.status is PhotoBatchStatus.SCHEDULED
        assert kept_batch.status is PhotoBatchStatus.SCHEDULED
        rows = await cli_db.execute_fetchall("SELECT message_id, ref FROM sent_messages")
        assert [tuple(row) for row in rows] == [(live_id, f"photo_item:{done.id}")]
    finally:
        await cli_db.close()
        await worker_db.close()


@pytest.mark.anyio
async def test_a_registry_row_that_carries_no_ref_takes_the_items(
    db, tmp_path, clock, real_pool_harness_factory
):
    """#2330 review: the post's row can be in the registry already with no ref.
    The confirmation claims it — from there the registry says whose the post is,
    and no later read takes it for another item."""
    telegram = _Telegram(clock)
    service = await _photo_service(real_pool_harness_factory, db, telegram)
    image = tmp_path / "one.jpg"
    image.write_bytes(b"x")
    chat_id, chat_type = chat_id_and_type(_CHANNEL)
    await db.repos.sent_messages.record_many(
        "+7000", chat_id, [1001], chat_type=chat_type, source="photo_publish"
    )
    item = await _schedule(service, clock, [str(image)], 60)
    assert item.id is not None
    _time_is_up(clock, item)

    assert await service.run_due() == 0

    row, _batch = await _stored(db, item.id)
    assert row.status is PhotoBatchStatus.COMPLETED
    assert await _registry_rows(db) == [(1001, "photo_publish", f"photo_item:{item.id}")]


@pytest.mark.anyio
async def test_a_match_the_read_could_not_see_whole_is_no_confirmation(
    db, tmp_path, clock, real_pool_harness_factory
):
    """#2330 review: the read is bounded, and a busy chat can use the bound
    before it reaches back past the matching window. The item's own photo is
    among the messages read — and a second photo of the account, dated inside
    the window, sits just below the last one read. A match the read could not
    see whole is no confirmation: the item stays ``scheduled``, and a day later
    the row says the read came short — never that nothing was sent."""
    telegram = _Telegram(clock)
    service = await _photo_service(real_pool_harness_factory, db, telegram)
    image = tmp_path / "one.jpg"
    image.write_bytes(b"x")
    item = await _schedule(service, clock, [str(image)], 60)
    assert item.id is not None and item.schedule_at is not None
    telegram.holds_back = True  # the scheduled photo itself never goes out
    stamp = item.schedule_at
    # What fills the read of a one-photo item to its bound (three pages' worth):
    # chatter, the item's own photo, chatter — and, below it, a second own photo
    # inside the matching window, where the bound stops the read short of it.
    plan = [(stamp + timedelta(seconds=3), False)] * 40 + [(stamp, True)]
    plan += [(stamp - timedelta(seconds=1), False)] * 19 + [(stamp - timedelta(seconds=2), True)]
    assert len(plan) == 3 * SCHEDULED_READ_LIMIT + 1
    telegram.chat = [
        _members_photo(date, 5000 - offset, own=True)
        if photo
        else types.Message(id=5000 - offset, peer_id=_CHANNEL, message="chat", date=date)
        for offset, (date, photo) in enumerate(plan)
    ]
    _time_is_up(clock, item)

    assert await service.run_due() == 0
    row, batch = await _stored(db, item.id)
    assert row.status is PhotoBatchStatus.SCHEDULED
    assert row.error is None
    assert batch.status is PhotoBatchStatus.SCHEDULED
    assert await _registry(db) == []
    # The read asked for the bound and one message more: that one says the chat
    # goes on, and the read stopped with the competitor below its last message.
    assert telegram.reads[0]["limit"] == len(plan) == 3 * SCHEDULED_READ_LIMIT + 1

    clock["now"] += 24 * 60 * 60

    assert await service.run_due() == 0
    row, batch = await _stored(db, item.id)
    assert row.status is PhotoBatchStatus.SCHEDULED
    assert row.error is not None and "did not reach back" in row.error and "stays scheduled" in row.error
    assert batch.status is PhotoBatchStatus.SCHEDULED
    assert await _registry(db) == []


@pytest.mark.anyio
async def test_a_chat_that_ends_inside_the_bound_is_read_to_its_end(
    db, tmp_path, clock, real_pool_harness_factory
):
    """The bound is not where a read gives up on its own: a chat that holds
    exactly the bound's worth of messages and nothing older is read to its end.
    A day after the time, with no photo near it, the item is ``cancelled`` as
    never sent — not left ``scheduled`` over a read that is said to have come
    short."""
    telegram = _Telegram(clock)
    service = await _photo_service(real_pool_harness_factory, db, telegram)
    image = tmp_path / "one.jpg"
    image.write_bytes(b"x")
    item = await _schedule(service, clock, [str(image)], 60)
    assert item.id is not None and item.schedule_at is not None
    telegram.scheduled.clear()  # taken out of the queue before its time
    stamp = item.schedule_at
    telegram.chat = [
        types.Message(id=3000 - offset, peer_id=_CHANNEL, message="chat", date=stamp + timedelta(seconds=1))
        for offset in range(3 * SCHEDULED_READ_LIMIT)
    ]
    _time_is_up(clock, item)
    clock["now"] += 24 * 60 * 60

    assert await service.run_due() == 0

    row, batch = await _stored(db, item.id)
    assert row.status is PhotoBatchStatus.CANCELLED
    assert row.error is not None and "nothing was sent" in row.error
    assert batch.status is PhotoBatchStatus.CANCELLED
    assert telegram.reads[0]["limit"] == 3 * SCHEDULED_READ_LIMIT + 1


@pytest.mark.anyio
async def test_run_due_item_id_names_a_scheduled_item_whose_post_the_chat_does_not_hold(
    db, tmp_path, clock, real_pool_harness_factory, capsys
):
    """#2370 on #2330: a targeted run that completed its item from the chat is
    no refusal. One that found nothing to complete is refused as before — the
    reason names the row as it stands, ``scheduled`` — and nothing is on stdout."""
    telegram = _Telegram(clock)
    telegram.holds_back = True  # the scheduled photo never goes out
    service = await _photo_service(real_pool_harness_factory, db, telegram)
    image = tmp_path / "one.jpg"
    image.write_bytes(b"x")
    item = await _schedule(service, clock, [str(image)], 60)
    assert item.id is not None
    _time_is_up(clock, item)

    assert await _run_due_from_cli(service, item_id=item.id) == 1

    captured = capsys.readouterr()
    assert captured.out == ""
    assert f"Photo item #{item.id} was not run: it is scheduled already." in captured.err
    row, _batch = await _stored(db, item.id)
    assert row.status is PhotoBatchStatus.SCHEDULED
