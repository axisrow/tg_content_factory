"""A photo schedule stays a schedule (#2077).

Telegram publishes a ``schedule_date`` less than ten seconds ahead at once and
answers with the update of a normal message
(core.telegram.org/api/scheduled-messages). That id must never be kept as the
handle of a scheduled item, and a time too close must not reach Telegram at
all: the lead is checked before ``send_file`` and again where its request
leaves, after the upload.
"""

from __future__ import annotations

from datetime import datetime, timezone
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, patch

import pytest
from telethon import TelegramClient, types
from telethon.tl.functions.messages import SendMediaRequest, SendMultiMediaRequest

from tests.helpers import FakeCliTelethonClient
from tg_agent.database.bundles import PhotoLoaderBundle
from tg_agent.models import PhotoBatchStatus, PhotoSendMode
from tg_agent.services.photo_publish_service import PhotoPublishService
from tg_agent.services.photo_task_service import PhotoTarget, PhotoTaskService
from tg_agent.telegram import backends
from tg_agent.telegram.backends import (
    MIN_SCHEDULE_LEAD_SEC,
    ScheduledDeletion,
    ScheduleLeadTooShortError,
    SchedulePublishedImmediatelyError,
    TelegramTransportSession,
)

_PEER = types.InputPeerChannel(channel_id=1001, access_hash=1)
_CHANNEL = types.PeerChannel(channel_id=1001)


def _unix(value: Any) -> int:
    """The unix time Telegram reads off a date: Telethon serializes it the same way."""
    if isinstance(value, datetime):
        return int(value.replace(tzinfo=value.tzinfo or timezone.utc).timestamp())
    return int(value)


class _Telegram:
    """What Telegram answers a schedule: a date less than ten seconds ahead is
    published at once, as a normal message; a later one is queued and answered
    as ``updateNewScheduledMessage``."""

    def __init__(self, clock: dict, *, ahead: float = 0.0) -> None:
        self.clock = clock
        self.ahead = ahead  # how far the server clock runs ahead of the local one
        self.requests: list[Any] = []

    # The double is the side effect of the fake's ``invoke``, which awaits it
    # no further: the answer is returned, not a coroutine.
    def __call__(self, request: Any) -> Any:
        self.requests.append(request)
        date = _unix(request.schedule_date)
        now = int(self.clock["now"] + self.ahead)
        queued = date >= now + 10
        count = len(request.multi_media) if isinstance(request, SendMultiMediaRequest) else 1
        base = 501 if queued else 901
        stamp = datetime.fromtimestamp(date if queued else now, tz=timezone.utc)
        messages = [
            types.Message(id=base + offset, peer_id=_CHANNEL, message="", date=stamp) for offset in range(count)
        ]
        updates: list[Any] = (
            [types.UpdateNewScheduledMessage(message=message) for message in messages]
            if queued
            else [types.UpdateNewChannelMessage(message=message, pts=1, pts_count=1) for message in messages]
        )
        return types.Updates(updates=updates, users=[], chats=[], date=None, seq=0)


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
        if isinstance(files, (list, tuple)):
            # Telethon's album helper: every file uploaded, then one request
            for file in files:
                await self._upload(file)
            media = [types.InputSingleMedia(types.InputMediaEmpty(), message="") for _ in files]
            request: Any = SendMultiMediaRequest(peer=_PEER, multi_media=media, schedule_date=schedule)
        else:
            await self._upload(files)
            request = SendMediaRequest(peer=_PEER, media=types.InputMediaEmpty(), message="", schedule_date=schedule)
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
    """A frozen local clock — the one the guard and the doubles read."""
    state = {"now": 1_800_000_000.0}
    monkeypatch.setattr(backends, "_now", lambda: state["now"])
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


async def _photo_service(harness_factory, db, telegram: _Telegram, *, upload_seconds: float = 0.0):
    """The real task and publish services over the real pool and store."""
    harness = harness_factory()
    harness.queue_cli_client(
        phone="+7000",
        client=_SchedulingClient(
            telegram,
            upload_seconds=upload_seconds,
            input_entity_resolver=lambda peer: _CHANNEL,
        ),
    )
    await harness.connect_account("+7000", session_string="s", is_primary=True)
    publish = PhotoPublishService(harness.pool, db=db)
    return PhotoTaskService(PhotoLoaderBundle.from_database(db), publish)


async def _schedule(service: PhotoTaskService, clock: dict, files: list[str], seconds_ahead: float):
    return await service.schedule_send(
        phone="+7000",
        target=PhotoTarget(dialog_id=-1001),
        file_paths=files,
        mode=PhotoSendMode.SEPARATE,
        schedule_at=_at(clock, seconds_ahead),
    )


async def _registry(db) -> list[int]:
    rows = await db.execute_fetchall("SELECT message_id FROM sent_messages ORDER BY message_id")
    return [row["message_id"] for row in rows]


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
