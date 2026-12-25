"""Tests for photo task cancellation, batch status and per-file progress.

Covers audit #835/3 (cancel a server-scheduled item), #837/11 (batch terminal
status with CANCELLED), #835/4 (per-file send progress) and #2076 (what
Telegram's answer to the cancel says).
"""

from __future__ import annotations

import asyncio
import contextlib
import errno
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
import typer
from telethon import errors, types
from telethon.extensions import BinaryReader
from telethon.tl.functions.messages import DeleteScheduledMessagesRequest

from tests.helpers import FakeCliTelethonClient
from tg_agent.cli.commands import photo_loader
from tg_agent.database.bundles import PhotoLoaderBundle
from tg_agent.models import PhotoAutoUploadJob, PhotoBatch, PhotoBatchItem, PhotoBatchStatus, PhotoSendMode
from tg_agent.services.photo_auto_upload_service import PhotoAutoUploadService
from tg_agent.services.photo_publish_service import PhotoPublishService
from tg_agent.services.photo_task_service import PhotoTarget, PhotoTaskService
from tg_agent.telegram import backends
from tg_agent.telegram.backends import ScheduledDeletion

_NOW = datetime.now(timezone.utc)


def _due_item(item_id: int) -> SimpleNamespace:
    return SimpleNamespace(
        id=item_id,
        batch_id=None,
        phone="+7",
        target_dialog_id=-100,
        target_type="channel",
        file_paths=[f"/tmp/{item_id}.jpg"],
        send_mode=PhotoSendMode.SEPARATE,
        caption=None,
    )


def _mock_bundle() -> MagicMock:
    """A bundle double for the due path: the item's step journal is empty —
    nothing of it has left (#2141) — and no scheduled item waits for a read of
    the chat (#2330)."""
    bundle = MagicMock()
    bundle.photo_loader.task_journal = AsyncMock(return_value=None)
    bundle.photo_loader.confirm_item_steps = AsyncMock()
    bundle.photo_loader.list_scheduled_past = AsyncMock(return_value=[])
    return bundle


@pytest.mark.anyio
async def test_run_due_reports_progress_after_each_item():
    bundle = _mock_bundle()
    bundle.count_due_items = AsyncMock(return_value=2)
    bundle.claim_next_due_item = AsyncMock(side_effect=[_due_item(1), _due_item(2), None])
    bundle.update_item = AsyncMock()
    publish = MagicMock()
    publish.send_now = AsyncMock(return_value=[101])
    svc = PhotoTaskService(bundle, publish)

    progress: list[tuple[int, int]] = []
    processed = await svc.run_due(on_progress=lambda done, total: progress.append((done, total)))

    assert processed == 2
    assert progress == [(1, 2), (2, 2)]


@pytest.mark.anyio
async def test_run_due_without_progress_callback_still_processes():
    bundle = _mock_bundle()
    bundle.count_due_items = AsyncMock(return_value=1)
    bundle.claim_next_due_item = AsyncMock(side_effect=[_due_item(1), None])
    bundle.update_item = AsyncMock()
    publish = MagicMock()
    publish.send_now = AsyncMock(return_value=[101])
    svc = PhotoTaskService(bundle, publish)

    assert await svc.run_due() == 1
    assert svc.last_run_failed == 0
    assert svc.last_run_errors == []


def _service_whose_second_send_fails():
    bundle = _mock_bundle()
    bundle.count_due_items = AsyncMock(return_value=2)
    bundle.claim_next_due_item = AsyncMock(side_effect=[_due_item(1), _due_item(2), None])
    bundle.update_item = AsyncMock()
    publish = MagicMock()
    publish.send_now = AsyncMock(side_effect=[[101], RuntimeError("send failed")])
    return PhotoTaskService(bundle, publish), bundle


@pytest.mark.anyio
async def test_run_due_remembers_an_item_that_was_not_sent():
    """#1969: a claimed item whose send failed is FAILED on its row; the run must
    not hand that count to its callers as work done without saying so."""
    svc, bundle = _service_whose_second_send_fails()

    processed = await svc.run_due()

    assert processed == 2
    assert svc.last_run_failed == 1
    assert svc.last_run_errors == ["item #2: send failed"]
    assert bundle.update_item.await_args.kwargs["status"] == PhotoBatchStatus.FAILED


@pytest.mark.anyio
async def test_run_due_single_item_that_was_not_sent():
    """#1969: `--item-id` path — the same accounting, the reason never empty."""
    bundle = _mock_bundle()
    bundle.count_due_items = AsyncMock(return_value=1)
    bundle.claim_next_due_item = AsyncMock(return_value=_due_item(7))
    bundle.update_item = AsyncMock()
    publish = MagicMock()
    publish.send_now = AsyncMock(side_effect=asyncio.TimeoutError())
    svc = PhotoTaskService(bundle, publish)

    assert await svc.run_due(item_id=7) == 1
    assert svc.last_run_failed == 1
    assert svc.last_run_errors == ["item #7: TimeoutError"]


_NOT_DUE_AT = datetime(2026, 12, 14, 10, tzinfo=timezone.utc)


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("row", "reason"),
    [
        pytest.param(None, "Photo item #77 was not run: there is no such item.", id="no such item"),
        pytest.param(
            SimpleNamespace(status=PhotoBatchStatus.COMPLETED, error=None, schedule_at=None),
            "Photo item #77 was not run: it is completed already.",
            id="already done",
        ),
        pytest.param(
            SimpleNamespace(status=PhotoBatchStatus.FAILED, error="send failed\nmore", schedule_at=None),
            "Photo item #77 was not run: it is failed already (row: send failed).",
            id="failed earlier",
        ),
        pytest.param(
            SimpleNamespace(status=PhotoBatchStatus.PENDING, error=None, schedule_at=_NOT_DUE_AT),
            "Photo item #77 was not run: it is pending and not due before "
            "2026-12-14T10:00:00+00:00.",
            id="not due yet",
        ),
    ],
)
async def test_run_due_names_why_the_item_it_was_asked_for_was_not_run(row, reason):
    """#2370: `--item-id` on a row the claim does not take answered 0 exactly like a
    sent item; the run says which of "no such item", "already done", "not due" it was."""
    bundle = _mock_bundle()
    bundle.count_due_items = AsyncMock(return_value=0)
    bundle.claim_next_due_item = AsyncMock(return_value=None)
    bundle.get_item = AsyncMock(return_value=row)
    bundle.update_item = AsyncMock()
    svc = PhotoTaskService(bundle, MagicMock())

    assert await svc.run_due(item_id=77) == 0

    assert svc.last_run_unclaimed == reason
    bundle.update_item.assert_not_awaited()


@pytest.mark.anyio
async def test_run_due_leaves_no_unclaimed_reason_for_an_item_it_ran():
    bundle = _mock_bundle()
    bundle.count_due_items = AsyncMock(return_value=1)
    bundle.claim_next_due_item = AsyncMock(return_value=_due_item(7))
    bundle.update_item = AsyncMock()
    publish = MagicMock()
    publish.send_now = AsyncMock(return_value=[101])
    svc = PhotoTaskService(bundle, publish)

    assert await svc.run_due(item_id=7) == 1

    assert svc.last_run_unclaimed is None


# ── 837#11: _sync_batch_status terminal handling ──────────────────────────────


async def _run_sync(item_statuses: list[PhotoBatchStatus]) -> PhotoBatchStatus:
    bundle = MagicMock()
    bundle.list_items_for_batch = AsyncMock(
        return_value=[SimpleNamespace(status=s) for s in item_statuses]
    )
    bundle.update_batch = AsyncMock()
    svc = PhotoTaskService(bundle, MagicMock())
    await svc._sync_batch_status(1, last_run_at=_NOW)
    return bundle.update_batch.await_args.kwargs["status"]


@pytest.mark.anyio
async def test_sync_batch_completed_plus_cancelled_is_completed():
    status = await _run_sync([PhotoBatchStatus.COMPLETED, PhotoBatchStatus.CANCELLED])
    assert status == PhotoBatchStatus.COMPLETED  # not stuck RUNNING (#837/11)


@pytest.mark.anyio
async def test_sync_batch_all_cancelled_is_cancelled():
    status = await _run_sync([PhotoBatchStatus.CANCELLED, PhotoBatchStatus.CANCELLED])
    assert status == PhotoBatchStatus.CANCELLED


@pytest.mark.anyio
async def test_sync_batch_any_failed_is_failed():
    status = await _run_sync([PhotoBatchStatus.COMPLETED, PhotoBatchStatus.FAILED])
    assert status == PhotoBatchStatus.FAILED


@pytest.mark.anyio
async def test_sync_batch_with_pending_stays_running():
    status = await _run_sync([PhotoBatchStatus.COMPLETED, PhotoBatchStatus.PENDING])
    assert status == PhotoBatchStatus.RUNNING


@pytest.mark.anyio
async def test_sync_batch_all_held_stays_held():
    status = await _run_sync([PhotoBatchStatus.HELD, PhotoBatchStatus.HELD])
    assert status == PhotoBatchStatus.HELD


# ── 835#3: cancel_item unschedules a server-scheduled item ────────────────────


@pytest.mark.anyio
async def test_cancel_scheduled_item_unschedules_on_telegram():
    item = SimpleNamespace(
        id=5,
        status=PhotoBatchStatus.SCHEDULED,
        schedule_at=_NOW + timedelta(hours=1),
        telegram_message_ids=[101, 102],
        phone="+7",
        target_dialog_id=-100,
        target_type="channel",
        caption=None,
        batch_id=9,
        error=None,
    )
    bundle = MagicMock()
    bundle.get_item = AsyncMock(return_value=item)
    bundle.cancel_item = AsyncMock(return_value=True)
    bundle.list_items_for_batch = AsyncMock(
        return_value=[SimpleNamespace(status=PhotoBatchStatus.CANCELLED)]
    )
    bundle.update_batch = AsyncMock()
    publish = MagicMock()
    publish.unschedule = AsyncMock(return_value=ScheduledDeletion([101, 102], {}))

    svc = PhotoTaskService(bundle, publish)
    result = await svc.cancel_item(5)

    assert result is True
    publish.unschedule.assert_awaited_once()
    assert publish.unschedule.await_args.kwargs["message_ids"] == [101, 102]


@pytest.mark.anyio
async def test_cancel_pending_item_does_not_unschedule():
    item = SimpleNamespace(
        id=5,
        status=PhotoBatchStatus.PENDING,
        telegram_message_ids=None,
        phone="+7",
        target_dialog_id=-100,
        target_type="channel",
        batch_id=None,
        error=None,
    )
    bundle = MagicMock()
    bundle.get_item = AsyncMock(return_value=item)
    bundle.cancel_item = AsyncMock(return_value=True)
    publish = MagicMock()
    publish.unschedule = AsyncMock()

    svc = PhotoTaskService(bundle, publish)
    result = await svc.cancel_item(5)

    assert result is True
    publish.unschedule.assert_not_awaited()


@pytest.mark.anyio
async def test_cancel_scheduled_item_not_marked_when_unschedule_fails():
    """Regression (#864 review): if the server-side unschedule fails for a SCHEDULED item
    with telegram_message_ids, the item must NOT be marked CANCELLED — otherwise the UI
    reports success while Telegram still publishes the post. cancel_item returns False and
    records the error; the item stays SCHEDULED so cancellation can be retried."""
    item = SimpleNamespace(
        id=5,
        status=PhotoBatchStatus.SCHEDULED,
        schedule_at=_NOW + timedelta(hours=1),
        telegram_message_ids=[101, 102],
        phone="+7",
        target_dialog_id=-100,
        target_type="channel",
        caption=None,
        batch_id=9,
        error=None,
    )
    bundle = MagicMock()
    bundle.get_item = AsyncMock(return_value=item)
    bundle.cancel_item = AsyncMock(return_value=True)
    bundle.update_item = AsyncMock()
    publish = MagicMock()
    publish.unschedule = AsyncMock(side_effect=RuntimeError("flood wait"))

    svc = PhotoTaskService(bundle, publish)
    result = await svc.cancel_item(5)

    assert result is False, "cancel must report failure when the server-side unschedule fails"
    bundle.cancel_item.assert_not_awaited()  # item NOT marked CANCELLED
    bundle.update_item.assert_awaited_once()  # error recorded
    assert "unschedule failed" in bundle.update_item.await_args.kwargs["error"]


@pytest.mark.anyio
async def test_cancel_of_a_row_that_says_no_schedule_time_is_not_confirmed():
    """#2076: a SCHEDULED row with no schedule time on it. Nothing says the
    time has not come, so the bare removal of its id is no confirmation."""
    item = SimpleNamespace(
        id=5,
        status=PhotoBatchStatus.SCHEDULED,
        schedule_at=None,
        telegram_message_ids=[101],
        phone="+7",
        target_dialog_id=-100,
        target_type="channel",
        caption=None,
        batch_id=None,
        error=None,
    )
    bundle = MagicMock()
    bundle.get_item = AsyncMock(return_value=item)
    bundle.cancel_item = AsyncMock(return_value=True)
    bundle.update_item = AsyncMock()
    publish = MagicMock()
    publish.unschedule = AsyncMock(return_value=ScheduledDeletion([101], {}))

    svc = PhotoTaskService(bundle, publish)

    result = await svc.cancel_item_result(5)

    assert (result.cancelled, result.uncertain) == (False, True)
    # The reason says what is known — no time on the row — not that the time came.
    assert result.reason is not None
    assert result.reason.startswith("Telegram answered when the row says no schedule time,")
    assert "had passed" not in result.reason
    bundle.cancel_item.assert_not_awaited()  # not CANCELLED
    bundle.update_item.assert_awaited_once()  # the reason is on the row


# ── 835#4: per-file progress callback ─────────────────────────────────────────


@pytest.mark.anyio
async def test_send_now_separate_marks_each_file_via_callback(real_pool_harness_factory):
    harness = real_pool_harness_factory()
    counter = {"n": 0}

    def _send_file(*args, **kwargs):
        counter["n"] += 1
        return SimpleNamespace(id=200 + counter["n"])

    harness.queue_cli_client(
        phone="+7000",
        client=FakeCliTelethonClient(
            input_entity_resolver=lambda peer: SimpleNamespace(
                id=getattr(peer, "channel_id", getattr(peer, "user_id", peer))
            ),
            send_file_side_effect=_send_file,
        ),
    )
    await harness.add_account("+7000", session_string="s", is_primary=True)
    await harness.initialize_connected_accounts()

    marked: list[tuple[str, list[int]]] = []

    async def _on_file_sent(path: str, ids: list[int]) -> None:
        marked.append((path, ids))

    service = PhotoPublishService(harness.pool)
    result = await service.send_now(
        phone="+7000",
        target_dialog_id=-1001,
        target_type="channel",
        file_paths=["/a.jpg", "/b.jpg"],
        send_mode=PhotoSendMode.SEPARATE,
        on_file_sent=_on_file_sent,
    )

    assert result == [201, 202]
    assert marked == [("/a.jpg", [201]), ("/b.jpg", [202])]


# ── #1981: an album longer than one Telegram group ────────────────────────────

#: How `TelegramClient.send_file` treats an album: at most ten files per
#: `messages.sendMultiMedia`, the groups sent one after another, an exception
#: from the group that fails — after the groups before it went out.
TELETHON_ALBUM_GROUP = 10


def _sent_photo_media() -> types.MessageMediaPhoto:
    """A photo the send answer carries — the registry reads the class off it (#2470)."""
    stamp = datetime.now(timezone.utc)
    return types.MessageMediaPhoto(
        photo=types.Photo(id=1, access_hash=1, file_reference=b"", date=stamp, sizes=[], dc_id=1)
    )


def _telethon_like_album_transport(state: dict):
    """A ``send_file`` stand-in with Telethon's album behaviour.

    Every group it sends lands in ``state["groups"]`` as ``(files, caption)``;
    the first group holding ``state["unreadable"]`` raises ``PermissionError``,
    like a file the upload cannot open.
    """

    def _send_file(entity, files, **kwargs):
        if not isinstance(files, (list, tuple)):
            return _send_file(entity, [files], **kwargs)[0]
        sent: list = []
        for start in range(0, len(files), TELETHON_ALBUM_GROUP):
            group = list(files[start : start + TELETHON_ALBUM_GROUP])
            if state["unreadable"] is not None and state["unreadable"] in group:
                raise PermissionError(errno.EACCES, "Permission denied", state["unreadable"])
            state["groups"].append((group, kwargs.get("caption")))
            base = 1000 + 10 * len(state["groups"])
            sent.extend(
                SimpleNamespace(id=base + offset, media=_sent_photo_media())
                for offset in range(len(group))
            )
        return sent

    return _send_file


def _album_files(folder: Path, count: int) -> list[Path]:
    folder.mkdir(parents=True, exist_ok=True)
    paths = [folder / f"{index:02d}.png" for index in range(1, count + 1)]
    for path in paths:
        path.write_bytes(b"\x89PNG\r\n\x1a\n")
    return paths


def _eleven_files_with_the_last_unreadable(folder: Path) -> tuple[list[Path], dict]:
    files = _album_files(folder, 10) + [folder / "11.png"]
    files[-1].write_bytes(b"\x89PNG\r\n\x1a\n")
    files[-1].chmod(0o000)
    return files, {"groups": [], "unreadable": str(files[-1])}


async def _services_over_client(harness_factory, db, client: FakeCliTelethonClient):
    """Real task and auto-upload services over the real bundle and a
    Telegram-like ``client`` behind ``+7000``."""
    harness = harness_factory()
    harness.queue_cli_client(phone="+7000", client=client)
    await harness.add_account("+7000", session_string="s", is_primary=True)
    await harness.initialize_connected_accounts()
    publish = PhotoPublishService(harness.pool, db=db)
    bundle = PhotoLoaderBundle.from_database(db)
    return PhotoTaskService(bundle, publish), PhotoAutoUploadService(bundle, publish)


async def _services_over_album_transport(harness_factory, db, state: dict):
    """The same services over the Telethon-like album transport."""
    from telethon import types

    return await _services_over_client(
        harness_factory,
        db,
        FakeCliTelethonClient(
            # a real TL peer: the registry rows read the chat id off the entity
            input_entity_resolver=lambda peer: types.PeerChannel(channel_id=1001),
            send_file_side_effect=_telethon_like_album_transport(state),
        ),
    )


@pytest.mark.anyio
async def test_album_keeps_the_ids_of_the_group_that_went_out(db, tmp_path, real_pool_harness_factory):
    """#1981: eleven files, the last one unreadable. Telegram has the first ten —
    the item and the registry must know their ids, or a rerun publishes them twice."""
    files, state = _eleven_files_with_the_last_unreadable(tmp_path)
    service, _auto = await _services_over_album_transport(real_pool_harness_factory, db, state)

    item = await service.send_now(
        phone="+7000",
        target=PhotoTarget(dialog_id=-1001),
        file_paths=[str(path) for path in files],
        mode=PhotoSendMode.ALBUM,
    )

    assert [len(group) for group, _caption in state["groups"]] == [10]
    assert item.status is PhotoBatchStatus.COMPLETED  # what went out is live (#864)
    assert item.telegram_message_ids == list(range(1010, 1020))
    assert item.error is not None
    assert "partial send failure" in item.error and "11.png" in item.error
    rows = await db.execute_fetchall(
        "SELECT message_id, media_type FROM sent_messages ORDER BY message_id"
    )
    # Every delivered photo names its class at the boundary (#2470).
    assert [(row["message_id"], row["media_type"]) for row in rows] == [
        (message_id, "photo") for message_id in range(1010, 1020)
    ]


@pytest.mark.anyio
async def test_scheduled_album_keeps_the_cancel_handle(db, tmp_path, real_pool_harness_factory):
    """#1981: the first group is already queued on Telegram when the second one
    fails — its ids stay on the SCHEDULED item, so `cancel_item` reaches them."""
    files, state = _eleven_files_with_the_last_unreadable(tmp_path)
    service, _auto = await _services_over_album_transport(real_pool_harness_factory, db, state)

    item = await service.schedule_send(
        phone="+7000",
        target=PhotoTarget(dialog_id=-1001),
        file_paths=[str(path) for path in files],
        mode=PhotoSendMode.ALBUM,
        schedule_at=datetime.now(timezone.utc) + timedelta(hours=1),
    )

    assert item.status is PhotoBatchStatus.SCHEDULED
    assert item.telegram_message_ids == list(range(1010, 1020))
    assert item.error is not None
    assert "partial schedule failure" in item.error
    assert item.id is not None
    with patch.object(
        service._publish, "unschedule", new_callable=AsyncMock
    ) as unschedule:
        # Telegram's answer names every id of the first group and nothing that
        # went out: a confirmed cancel.
        unschedule.return_value = ScheduledDeletion(list(range(1010, 1020)), {})
        assert await service.cancel_item(item.id) is True
    assert unschedule.await_args is not None
    assert list(unschedule.await_args.kwargs["message_ids"]) == list(range(1010, 1020))


@pytest.mark.anyio
async def test_auto_upload_resends_only_the_files_that_did_not_go_out(db, tmp_path, real_pool_harness_factory):
    """#1981: a due run that failed on the eleventh file marked nothing, so the
    next run published the first ten a second time."""
    folder = tmp_path / "folder"
    files, state = _eleven_files_with_the_last_unreadable(folder)
    _service, auto = await _services_over_album_transport(real_pool_harness_factory, db, state)
    job_id = await auto.create_job(
        PhotoAutoUploadJob(
            phone="+7000",
            target_dialog_id=-1001,
            target_title="Target",
            target_type="channel",
            folder_path=str(folder),
            send_mode=PhotoSendMode.ALBUM,
            caption=None,
            interval_minutes=60,
        )
    )
    with pytest.raises(PermissionError):
        await auto.run_job(job_id)

    # The unreadable file becomes readable: the next run sends it alone.
    state["unreadable"] = None
    files[-1].chmod(0o644)
    assert await auto.run_job(job_id) == 1

    assert [len(group) for group, _caption in state["groups"]] == [10, 1]
    assert state["groups"][1][0] == [str(files[-1])]


@pytest.mark.anyio
async def test_long_album_goes_out_in_groups_with_the_caption_on_the_first(db, tmp_path, real_pool_harness_factory):
    """Groups of ten, the caption on the first one only — what Telegram showed
    for a long album before the groups were sent one by one."""
    files = _album_files(tmp_path, 12)
    state = {"groups": [], "unreadable": None}
    service, _auto = await _services_over_album_transport(real_pool_harness_factory, db, state)

    item = await service.send_now(
        phone="+7000",
        target=PhotoTarget(dialog_id=-1001),
        file_paths=[str(path) for path in files],
        mode=PhotoSendMode.ALBUM,
        caption="cap",
    )

    assert item.telegram_message_ids == list(range(1010, 1022))
    assert [(len(group), caption) for group, caption in state["groups"]] == [(10, "cap"), (2, None)]


# ── #2076: Telegram's answer decides whether a cancel happened ────────────────

_ANSWER_DATE = datetime(2026, 10, 29, tzinfo=timezone.utc)
_PEER = types.PeerChannel(channel_id=1001)


def _both_boxes(update):
    """The two ways Telegram boxes an update in an RPC answer: ``updates``
    carries it in ``updates``, ``updateShort`` in ``update``."""
    return [
        pytest.param(types.Updates(updates=[update], users=[], chats=[], date=_ANSWER_DATE, seq=0), id="updates"),
        pytest.param(types.UpdateShort(update=update, date=_ANSWER_DATE), id="updateShort"),
    ]


def _flush(sent: dict):
    """The update Telegram emits when the schedule queue is flushed at the
    schedule time: each scheduled id and the real id of its post share an
    index."""
    return types.UpdateDeleteScheduledMessages(
        peer=_PEER, messages=list(sent), sent_messages=list(sent.values())
    )


async def _scheduled_photo(harness_factory, db, tmp_path, *, answer, ids=(501,)):
    """``(service, client, item_id)``: one photo item scheduled through the real
    service stack, over a Telegram that queued its files under ``ids`` and
    answers each cancel request with the next of ``answer`` (one object, or a
    list for successive requests).

    The answer is handed back the way Telethon's sender hands over an RPC
    result: serialized, then read by the request itself.
    """
    queued = iter(ids)

    def _invoke(request):
        assert isinstance(request, DeleteScheduledMessagesRequest), type(request)
        box = answer.pop(0) if isinstance(answer, list) else answer
        with BinaryReader(bytes(box)) as reader:
            return request.read_result(reader)

    client = FakeCliTelethonClient(
        input_entity_resolver=lambda peer: types.PeerChannel(channel_id=1001),
        send_file_side_effect=lambda *args, **kwargs: SimpleNamespace(id=next(queued)),
        invoke_side_effect=_invoke,
    )
    service, _auto = await _services_over_client(harness_factory, db, client)
    item = await service.schedule_send(
        phone="+7000",
        target=PhotoTarget(dialog_id=-1001),
        file_paths=[str(path) for path in _album_files(tmp_path, len(ids))],
        mode=PhotoSendMode.SEPARATE,
        schedule_at=datetime.now(timezone.utc) + timedelta(hours=1),
    )
    assert item.telegram_message_ids == list(ids)
    assert item.id is not None
    return service, client, item.id


async def _cancel_from_cli(service, item_id: int) -> int:
    """Exit code of the real ``photo-loader batch-cancel`` body run over
    ``service``."""
    async def _run(_config_path, body):
        await body(SimpleNamespace(tasks=service))

    with patch.object(photo_loader, "_run_with_services", _run):
        try:
            await photo_loader.batch_cancel_impl("config.yaml", item_id=item_id)
        except typer.Exit as exc:
            return exc.exit_code
    return 0


async def _stored(db, item_id: int) -> tuple:
    """``(item, batch)`` as the store holds them now."""
    row = await db.repos.photo_loader.get_item(item_id)
    assert row is not None and row.batch_id is not None
    return row, await db.repos.photo_loader.get_batch(row.batch_id)


@pytest.mark.anyio
@pytest.mark.parametrize(
    "answer",
    _both_boxes(types.UpdateDeleteScheduledMessages(peer=_PEER, messages=[501], sent_messages=[901])),
)
async def test_batch_cancel_does_not_report_a_post_that_went_out(
    db, tmp_path, real_pool_harness_factory, capsys, answer
):
    """#2076: the cancel arrived after the schedule time, and Telegram's answer
    says the photo went out as 901. A request that raised nothing is not a
    cancel that happened: the post is live and stays so."""
    service, client, item_id = await _scheduled_photo(real_pool_harness_factory, db, tmp_path, answer=answer)

    assert await _cancel_from_cli(service, item_id) == 1

    captured = capsys.readouterr()
    assert "Cancelled" not in captured.out
    assert "not cancelled" in captured.err and "901" in captured.err
    row, batch = await _stored(db, item_id)
    assert row.status is PhotoBatchStatus.COMPLETED  # what went out is live (#864)
    assert row.telegram_message_ids == [901]
    assert row.error is not None and "901" in row.error
    assert batch.status is PhotoBatchStatus.COMPLETED
    client.invoke.assert_awaited_once()
    client.delete_messages.assert_not_awaited()  # what is out is not taken down


@pytest.mark.anyio
async def test_cancel_item_answers_false_when_the_post_went_out(db, tmp_path, real_pool_harness_factory):
    """#2076: the agent tool and the web panel read ``cancel_item`` as a bool."""
    answer = types.UpdateShort(
        update=types.UpdateDeleteScheduledMessages(peer=_PEER, messages=[501], sent_messages=[901]),
        date=_ANSWER_DATE,
    )
    service, _client, item_id = await _scheduled_photo(real_pool_harness_factory, db, tmp_path, answer=answer)

    assert await service.cancel_item(item_id) is False

    row, _batch = await _stored(db, item_id)
    assert row.status is PhotoBatchStatus.COMPLETED


@pytest.mark.anyio
@pytest.mark.parametrize(
    "answer",
    _both_boxes(types.UpdateDeleteScheduledMessages(peer=_PEER, messages=[501], sent_messages=[])),
)
async def test_batch_cancel_is_confirmed_by_the_answer(
    db, tmp_path, real_pool_harness_factory, capsys, answer
):
    """Control, the cancel before the time: an hour to go, and the answer names
    the scheduled id and nothing that went out — the one case that prints
    Cancelled."""
    service, client, item_id = await _scheduled_photo(real_pool_harness_factory, db, tmp_path, answer=answer)

    assert await _cancel_from_cli(service, item_id) == 0

    assert "Cancelled" in capsys.readouterr().out
    row, batch = await _stored(db, item_id)
    assert row.status is PhotoBatchStatus.CANCELLED
    assert batch.status is PhotoBatchStatus.CANCELLED
    client.invoke.assert_awaited_once()


@pytest.mark.anyio
@pytest.mark.parametrize(
    "answer",
    [
        pytest.param(types.Updates(updates=[], users=[], chats=[], date=_ANSWER_DATE, seq=0), id="no-update"),
        pytest.param(types.UpdatesTooLong(), id="updatesTooLong"),
    ],
)
async def test_batch_cancel_is_not_confirmed_by_an_answer_that_says_nothing(
    db, tmp_path, real_pool_harness_factory, capsys, answer
):
    """#2076: the server took the request and said nothing about the message.
    That is not a confirmation: the item keeps its cancel handle and the
    cancel can be retried."""
    service, _client, item_id = await _scheduled_photo(real_pool_harness_factory, db, tmp_path, answer=answer)

    assert await _cancel_from_cli(service, item_id) == 1

    captured = capsys.readouterr()
    assert "Cancelled" not in captured.out
    assert "not cancelled" in captured.err
    row, batch = await _stored(db, item_id)
    assert row.status is PhotoBatchStatus.SCHEDULED
    assert row.telegram_message_ids == [501]
    assert row.error is not None and "501" in row.error
    assert batch.status is PhotoBatchStatus.SCHEDULED


@pytest.mark.anyio
async def test_batch_cancel_is_not_confirmed_while_a_scheduled_id_is_unaccounted_for(
    db, tmp_path, real_pool_harness_factory
):
    """#2076: two photos are queued, as 501 and 502; the answer names 501
    alone. Nothing says 502 is gone."""
    update = types.UpdateDeleteScheduledMessages(peer=_PEER, messages=[501], sent_messages=[])
    answer = types.UpdateShort(update=update, date=_ANSWER_DATE)
    service, _client, item_id = await _scheduled_photo(
        real_pool_harness_factory, db, tmp_path, answer=answer, ids=(501, 502)
    )

    assert await _cancel_from_cli(service, item_id) == 1

    row, _batch = await _stored(db, item_id)
    assert row.status is PhotoBatchStatus.SCHEDULED
    assert row.telegram_message_ids == [501, 502]
    # The reason names the id nothing was said about, and only that one.
    assert row.error is not None and "502" in row.error and "501" not in row.error


@pytest.mark.anyio
async def test_batch_cancel_records_only_the_posts_that_replace_its_own_ids(
    db, tmp_path, real_pool_harness_factory
):
    """#2076: 501 and 502 are queued, next to another item's 777. The answer
    deletes 501 and reports the schedule flush: 502 and 777 went out as 902
    and 903. The item takes its own post, not the neighbour's."""
    answer = types.Updates(
        updates=[
            types.UpdateDeleteScheduledMessages(peer=_PEER, messages=[501], sent_messages=[]),
            _flush({502: 902, 777: 903}),
        ],
        users=[],
        chats=[],
        date=_ANSWER_DATE,
        seq=0,
    )
    service, _client, item_id = await _scheduled_photo(
        real_pool_harness_factory, db, tmp_path, answer=answer, ids=(501, 502)
    )

    assert await _cancel_from_cli(service, item_id) == 1

    row, _batch = await _stored(db, item_id)
    assert row.status is PhotoBatchStatus.COMPLETED
    assert row.telegram_message_ids == [902]
    assert row.error is not None and "902" in row.error and "903" not in row.error


@pytest.mark.anyio
async def test_batch_cancel_names_a_scheduled_id_the_answer_says_nothing_about(
    db, tmp_path, real_pool_harness_factory
):
    """#2076: 501 went out as 901 and the answer skips 502. The reason says so
    instead of dropping 502 without a word."""
    answer = types.UpdateShort(update=_flush({501: 901}), date=_ANSWER_DATE)
    service, _client, item_id = await _scheduled_photo(
        real_pool_harness_factory, db, tmp_path, answer=answer, ids=(501, 502)
    )

    assert await _cancel_from_cli(service, item_id) == 1

    row, _batch = await _stored(db, item_id)
    assert row.status is PhotoBatchStatus.COMPLETED
    assert row.telegram_message_ids == [901]
    assert row.error is not None and "901" in row.error and "502" in row.error


@pytest.mark.anyio
async def test_batch_cancel_counts_every_named_id_as_sent_when_the_pairing_is_unknown(
    db, tmp_path, real_pool_harness_factory
):
    """#2076: two ids are named for one post — not a shape the documentation
    describes. Either may be the one that went out, so neither is reported
    cancelled."""
    update = types.UpdateDeleteScheduledMessages(peer=_PEER, messages=[501, 502], sent_messages=[901])
    answer = types.UpdateShort(update=update, date=_ANSWER_DATE)
    service, _client, item_id = await _scheduled_photo(
        real_pool_harness_factory, db, tmp_path, answer=answer, ids=(501, 502)
    )

    assert await _cancel_from_cli(service, item_id) == 1

    row, _batch = await _stored(db, item_id)
    assert row.status is PhotoBatchStatus.COMPLETED
    assert row.telegram_message_ids == [901]


@pytest.mark.anyio
async def test_batch_cancel_confirmed_on_retry_clears_the_earlier_reason(
    db, tmp_path, real_pool_harness_factory, capsys
):
    """#2076: a cancel Telegram did not confirm leaves its reason on the row.
    The retry that is confirmed must not leave it on a cancelled row."""
    confirmed = types.UpdateShort(
        update=types.UpdateDeleteScheduledMessages(peer=_PEER, messages=[501], sent_messages=[]),
        date=_ANSWER_DATE,
    )
    service, _client, item_id = await _scheduled_photo(
        real_pool_harness_factory, db, tmp_path, answer=[types.UpdatesTooLong(), confirmed]
    )

    assert await _cancel_from_cli(service, item_id) == 1
    row, _batch = await _stored(db, item_id)
    assert row.status is PhotoBatchStatus.SCHEDULED and row.error is not None

    assert await _cancel_from_cli(service, item_id) == 0

    assert "Cancelled" in capsys.readouterr().out
    row, batch = await _stored(db, item_id)
    assert row.status is PhotoBatchStatus.CANCELLED
    assert row.error is None
    assert batch.status is PhotoBatchStatus.CANCELLED


# ── #2076, live on 2026-12-07: past the schedule time the answer is the same ──
#
# The photo went out at its schedule time, and the cancel sent 7 s and 12 s
# later was answered with the bare removal of its scheduled id — the answer a
# real cancel gets. The item and its batch read `cancelled` with the post in
# the chat. From then on only the clock tells the two apart.


def _bare_removal(*ids: int):
    """Telegram's answer to a scheduled id it took out of the schedule — and,
    past the schedule time, to one that went out before the request."""
    return types.UpdateDeleteScheduledMessages(peer=_PEER, messages=list(ids), sent_messages=[])


async def _due_time(db, item_id: int) -> datetime:
    """The schedule time of the item as the store holds it."""
    due = (await _stored(db, item_id))[0].schedule_at
    assert due is not None
    return due


@pytest.mark.anyio
@pytest.mark.parametrize("answer", _both_boxes(_bare_removal(501)))
async def test_batch_cancel_past_the_schedule_time_is_uncertain(
    db, tmp_path, real_pool_harness_factory, capsys, answer
):
    """#2076, seen live on 2026-12-07: seven seconds past the schedule time,
    the post out, the answer the bare removal of its id — `Cancelled`, exit 0
    and an item read `cancelled` while the photo was in the chat. Past the time
    that answer is the one a real cancel gets: it confirms nothing."""
    service, client, item_id = await _scheduled_photo(real_pool_harness_factory, db, tmp_path, answer=answer)
    due = await _due_time(db, item_id)

    with patch.object(backends, "_now", return_value=due.timestamp() + 7):
        assert await _cancel_from_cli(service, item_id) == 1

    captured = capsys.readouterr()
    assert "Cancelled" not in captured.out
    assert "cancel uncertain" in captured.err
    row, batch = await _stored(db, item_id)
    assert row.status is PhotoBatchStatus.SCHEDULED  # neither cancelled nor completed
    assert row.telegram_message_ids == [501]
    assert row.error is not None and "uncertain" in row.error
    assert due.isoformat() in row.error  # the time to check the chat against
    # The request is a delete: what it never takes down is a published message.
    assert "no published message was deleted" in row.error
    assert "retried" not in row.error  # another cancel tells nothing more
    assert batch.status is PhotoBatchStatus.SCHEDULED
    client.invoke.assert_awaited_once()  # the one request: nothing was retried
    client.delete_messages.assert_not_awaited()  # what may be out is left alone


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("seconds_to_go", "exit_code", "status"),
    [
        pytest.param(30, 0, PhotoBatchStatus.CANCELLED, id="thirty-seconds-to-go"),
        pytest.param(9, 1, PhotoBatchStatus.SCHEDULED, id="nine-seconds-to-go"),
    ],
)
async def test_a_bare_removal_confirms_only_with_room_before_the_schedule_time(
    db, tmp_path, real_pool_harness_factory, capsys, seconds_to_go, exit_code, status
):
    """#2076: the clock draws the line. Thirty seconds before the schedule time
    the post cannot be out, and the bare removal is its confirmed cancel; nine
    seconds before it is too close for the local clock to vouch, and the same
    answer is uncertain as it is past the time."""
    answer = types.UpdateShort(update=_bare_removal(501), date=_ANSWER_DATE)
    service, _client, item_id = await _scheduled_photo(real_pool_harness_factory, db, tmp_path, answer=answer)
    due = await _due_time(db, item_id)

    with patch.object(backends, "_now", return_value=due.timestamp() - seconds_to_go):
        assert await _cancel_from_cli(service, item_id) == exit_code

    assert ("Cancelled" in capsys.readouterr().out) is (exit_code == 0)
    row, batch = await _stored(db, item_id)
    assert row.status is status
    assert batch.status is status


@pytest.mark.anyio
async def test_a_post_the_answer_names_past_the_schedule_time_is_not_uncertain(
    db, tmp_path, real_pool_harness_factory
):
    """#2076: past the time, an answer that names the post is the one thing
    that is known. It is read before the clock: the item takes its post and is
    not left uncertain."""
    answer = types.UpdateShort(update=_flush({501: 901}), date=_ANSWER_DATE)
    service, _client, item_id = await _scheduled_photo(real_pool_harness_factory, db, tmp_path, answer=answer)
    due = await _due_time(db, item_id)

    with patch.object(backends, "_now", return_value=due.timestamp() + 7):
        result = await service.cancel_item_result(item_id)

    assert (result.cancelled, result.uncertain) == (False, False)
    row, batch = await _stored(db, item_id)
    assert row.status is PhotoBatchStatus.COMPLETED
    assert row.telegram_message_ids == [901]
    assert batch.status is PhotoBatchStatus.COMPLETED


@pytest.mark.anyio
async def test_a_post_the_cancel_answer_names_is_in_the_registry(db, tmp_path, real_pool_harness_factory):
    """#2330: the cancel found the post out (#2076). It is a delivered photo
    like any other — ``messages sent`` lists it, under the item that sent it."""
    answer = types.UpdateShort(update=_flush({501: 901}), date=_ANSWER_DATE)
    service, _client, item_id = await _scheduled_photo(real_pool_harness_factory, db, tmp_path, answer=answer)

    assert await service.cancel_item(item_id) is False

    row, _batch = await _stored(db, item_id)
    assert row.status is PhotoBatchStatus.COMPLETED
    registry = await db.execute_fetchall(
        "SELECT message_id, source, ref FROM sent_messages ORDER BY message_id"
    )
    assert [(entry["message_id"], entry["source"], entry["ref"]) for entry in registry] == [
        (901, "photo_publish", f"photo_item:{item_id}")
    ]


@pytest.mark.anyio
async def test_nothing_confirms_or_resends_an_item_left_uncertain(db, tmp_path, real_pool_harness_factory):
    """#2076: the row still reads ``scheduled``, so a caller runs the cancel
    again, and the time is past. The answer is the same, the due queue has
    nothing of the item, and the photo is not published a second time."""
    answer = types.UpdateShort(update=_bare_removal(501), date=_ANSWER_DATE)
    service, client, item_id = await _scheduled_photo(real_pool_harness_factory, db, tmp_path, answer=answer)
    due = await _due_time(db, item_id)

    with patch.object(backends, "_now", return_value=due.timestamp() + 20):
        first = await service.cancel_item_result(item_id)
        # A row left ``scheduled`` is no due work: the claim finds nothing to send.
        assert await service.run_due(item_id=item_id) == 0
        again = await service.cancel_item_result(item_id)

    assert first.uncertain and again.uncertain
    assert again.reason == first.reason  # the same line, not one more per attempt
    row, batch = await _stored(db, item_id)
    assert row.status is PhotoBatchStatus.SCHEDULED
    assert row.telegram_message_ids == [501]
    assert row.error == first.reason
    assert batch.status is PhotoBatchStatus.SCHEDULED
    client.delete_messages.assert_not_awaited()


# ── #2054: a flood on one send does not consume the items behind it ───────────


@pytest.mark.anyio
async def test_a_caller_waiting_out_a_flood_is_told_how_long_not_no_client(real_pool_harness_factory):
    """The by-phone acquisition for a caller that asked to wait out a flood: a
    window too long to wait inline is a refusal naming the time left. ``None``
    read as "no client", and every queue turned that into a terminal failure."""
    from telethon_floodgate import TelegramRateLimitedError

    harness = real_pool_harness_factory()
    harness.queue_cli_client(phone="+7000", client=FakeCliTelethonClient())
    await harness.connect_account("+7000", session_string="s", is_primary=True)
    await harness.pool.report_flood("+7000", 7200)

    with pytest.raises(TelegramRateLimitedError) as caught:
        await harness.pool.get_client_by_phone("+7000", wait_for_flood=True)

    assert caught.value.phone == "+7000"
    assert 7100 < caught.value.retry_after_sec <= 7200
    # The native path — the one every write takes through the action service —
    # refuses the same way.
    with pytest.raises(TelegramRateLimitedError):
        await harness.pool.get_native_client_by_phone("+7000", wait_for_flood=True)
    # A caller that did not ask to wait out a flood still gets None.
    assert await harness.pool.get_client_by_phone("+7000") is None
    assert await harness.pool.get_native_client_by_phone("+7000") is None

    await harness.pool.clear_flood("+7000")
    acquired = await harness.pool.get_client_by_phone("+7000", wait_for_flood=True)
    assert acquired is not None
    await harness.pool.release_client(acquired[1])


@pytest.mark.anyio
async def test_a_flooded_send_leaves_the_items_behind_it_due(db, real_pool_harness_factory, monkeypatch):
    """#2054: A's own FloodWait is terminal for A — its outcome is not ours to
    retry. B was never attempted: it stays pending until the window passes and
    then goes out exactly once. It used to be claimed right after A and failed
    ``no_client``, though no request for it had ever left."""
    from telethon import errors, types

    from tg_agent.models import PhotoBatchItem
    from tg_agent.services import photo_task_service as service_mod
    from tg_agent.telegram import account_lease_pool as lease_pool_mod
    from tg_agent.telegram import pool_lifecycle as lifecycle_mod

    attempts: list[str] = []

    def _send_file(entity, file, **kwargs):
        attempts.append(str(file))
        if len(attempts) == 1:
            raise errors.FloodWaitError(request=None, capture=600)
        return SimpleNamespace(id=500 + len(attempts))

    harness = real_pool_harness_factory()
    harness.queue_cli_client(
        phone="+7000",
        client=FakeCliTelethonClient(
            input_entity_resolver=lambda peer: types.PeerChannel(channel_id=1001),
            send_file_side_effect=_send_file,
        ),
    )
    await harness.add_account("+7000", session_string="s", is_primary=True)
    await harness.initialize_connected_accounts()
    service = PhotoTaskService(
        PhotoLoaderBundle.from_database(db), PhotoPublishService(harness.pool, db=db)
    )
    now = datetime.now(timezone.utc)

    async def _due_item(file_path: str) -> int:
        return await service._bundle.create_item(
            PhotoBatchItem(
                phone="+7000",
                target_dialog_id=-1001,
                target_type="channel",
                file_paths=[file_path],
                send_mode=PhotoSendMode.SEPARATE,
                status=PhotoBatchStatus.PENDING,
                schedule_at=now - timedelta(minutes=1),
            )
        )

    a_id, b_id = await _due_item("/a.jpg"), await _due_item("/b.jpg")

    assert await service.run_due() == 2

    a = await service._bundle.get_item(a_id)
    b = await service._bundle.get_item(b_id)
    assert attempts == ["/a.jpg"]  # B never reached the transport
    assert service.last_run_failed == 1
    assert service.last_run_deferred == 1
    assert a is not None and a.status is PhotoBatchStatus.FAILED
    assert b is not None and b.status is PhotoBatchStatus.PENDING
    assert b.started_at is None
    assert b.schedule_at is not None
    assert now + timedelta(seconds=595) <= b.schedule_at <= now + timedelta(seconds=605)
    assert b.error is not None and "deferred until" in b.error and "retry in" in b.error
    assert await service._bundle.count_due_items(now) == 0  # nothing is due before the window passes

    # The window passes — the clock moves, no row is edited: B goes out once, A
    # (its own outcome unknown) is not run again.
    class _Later(datetime):
        @classmethod
        def now(cls, tz=None):
            return now + timedelta(seconds=700)

    for module in (service_mod, lease_pool_mod, lifecycle_mod):
        monkeypatch.setattr(module, "datetime", _Later)

    assert await service.run_due() == 1

    assert attempts == ["/a.jpg", "/b.jpg"]
    b = await service._bundle.get_item(b_id)
    assert b is not None
    assert b.status is PhotoBatchStatus.COMPLETED
    assert b.telegram_message_ids == [502]
    assert b.error is None  # the deferral note went with the claim
    # This run's own verdict is clean: the last run's failure and deferral are not carried over.
    assert (service.last_run_failed, service.last_run_deferred, service.last_run_errors) == (0, 0, [])


@pytest.mark.anyio
async def test_run_due_item_refused_after_part_went_out_is_not_run_again():
    """The due path never re-runs an item that already published something
    (#835/4): a local refusal is a deferral only while nothing left."""
    from telethon_floodgate import TelegramRateLimitedError

    bundle = _mock_bundle()
    bundle.count_due_items = AsyncMock(return_value=1)
    bundle.claim_next_due_item = AsyncMock(side_effect=[_due_item(3), None])
    bundle.update_item = AsyncMock()
    publish = MagicMock()

    async def _send(**kwargs):
        await kwargs["on_file_sent"]("/a.jpg", [301])
        raise TelegramRateLimitedError("+7", "gate", 3.0)

    publish.send_now = _send
    svc = PhotoTaskService(bundle, publish)

    assert await svc.run_due() == 1

    assert svc.last_run_failed == 1
    assert svc.last_run_deferred == 0
    failed = bundle.update_item.await_args.kwargs
    assert failed["status"] is PhotoBatchStatus.FAILED
    # What is out went on the row with its step as it went out, before the refusal (#2080)
    persisted = [call.args[1].ids for call in bundle.photo_loader.confirm_item_steps.await_args_list]
    assert persisted == [[301]]
    assert svc.last_run_errors[0].startswith(
        "item #3: 1 of 1 file(s) published, message ids [301]; the rest were not sent: "
    )
    assert svc.last_run_errors[0].endswith("The published files are live — rerun only the failed ones.")


# ── #2291: completed_at is when the send ended ────────────────────────────────


@pytest.mark.parametrize("refused", [False, True], ids=["delivered", "refused"])
@pytest.mark.anyio
async def test_a_due_item_is_completed_when_its_send_ends(db, monkeypatch, refused):
    """#2291: the clock is read where the row is written. A photo's upload took
    104 s live, and the row said the item completed the moment it was claimed:
    the time was taken before the send and carried to the terminal write.
    ``started_at`` is the claim's own stamp; ``completed_at`` is the send's end
    — delivered or refused alike."""
    from tg_agent.services import photo_task_service as service_mod

    claimed_at = datetime.now(timezone.utc)
    clock = [claimed_at]

    class _Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return clock[0]

    monkeypatch.setattr(service_mod, "datetime", _Clock)
    item_id = await db.repos.photo_loader.create_item(
        PhotoBatchItem(
            phone="+7000",
            target_dialog_id=-1001,
            file_paths=["/tmp/repro/one.jpg"],
            status=PhotoBatchStatus.PENDING,
        )
    )

    async def _send(item_id, **kwargs):
        clock[0] = claimed_at + timedelta(seconds=104)  # the upload, then Telegram's answer
        if refused:
            raise RuntimeError("send refused")
        await kwargs["on_file_sent"]("/tmp/repro/one.jpg", [601])
        return [601]

    service = PhotoTaskService(PhotoLoaderBundle.from_database(db), MagicMock())
    service._send_item = _send

    assert await service.run_due() == 1

    item = await db.repos.photo_loader.get_item(item_id)
    assert item is not None
    assert item.status is (PhotoBatchStatus.FAILED if refused else PhotoBatchStatus.COMPLETED)
    assert item.started_at == claimed_at
    assert item.completed_at == claimed_at + timedelta(seconds=104)


# ── #2080: a refusal after the first album group ─────────────────────────────


async def _run_due_from_cli(tasks: PhotoTaskService, auto=None, *, item_id: int | None = None) -> int:
    """Exit code of the real ``photo-loader run-due`` body run over ``tasks``
    (and ``auto``)."""
    async def _run(_config_path, body):
        await body(SimpleNamespace(tasks=tasks, auto=auto))

    with patch.object(photo_loader, "_run_with_services", _run):
        try:
            await photo_loader.run_due_impl("config.yaml", item_id=item_id)
        except typer.Exit as exc:
            return exc.exit_code
    return 0


@pytest.mark.anyio
async def test_due_album_refused_after_the_first_group_keeps_what_went_out(
    db, tmp_path, real_pool_harness_factory, capsys
):
    """#2080: twelve files in one due item, FloodWait on the second group. The
    first group is live in the chat; the item ended FAILED with no id, and
    `run-due` said only that the item was not sent."""
    files = _album_files(tmp_path, 12)
    groups: list[list[str]] = []
    claimed_item: dict = {}
    row_when_the_second_was_tried: dict = {}

    async def _send_file(entity, group, **kwargs):
        groups.append(list(group))  # one Telegram album per request
        if len(groups) > 1:
            row = await db.repos.photo_loader.get_item(claimed_item["id"])
            row_when_the_second_was_tried.update(status=row.status, ids=row.telegram_message_ids)
            raise errors.FloodWaitError(request=None, capture=67)
        return [SimpleNamespace(id=1010 + offset) for offset in range(len(group))]

    service, _auto = await _services_over_client(
        real_pool_harness_factory,
        db,
        FakeCliTelethonClient(
            input_entity_resolver=lambda peer: types.PeerChannel(channel_id=1001),
            send_file_side_effect=_send_file,
        ),
    )
    batch_id = await service.create_batch(
        phone="+7000",
        target=PhotoTarget(dialog_id=-1001),
        entries=[
            {
                "files": [str(path) for path in files],
                "at": (datetime.now(timezone.utc) - timedelta(minutes=1)).isoformat(),
            }
        ],
    )
    assert await service.publish_batch(batch_id) == 1
    claimed_item["id"] = (await service._bundle.list_items_for_batch(batch_id))[0].id
    assert claimed_item["id"] is not None

    assert await _run_due_from_cli(service, item_id=claimed_item["id"]) == 1

    # The first group's ids were on the row before the second one was tried.
    assert row_when_the_second_was_tried == {
        "status": PhotoBatchStatus.RUNNING,
        "ids": list(range(1010, 1020)),
    }
    row, batch = await _stored(db, claimed_item["id"])
    # A due item is never run again: nothing repeats the first group.
    assert row.status is PhotoBatchStatus.FAILED
    assert row.telegram_message_ids == list(range(1010, 1020))
    assert row.error is not None
    assert row.error.startswith(
        "10 of 12 file(s) published, message ids "
        "[1010, 1011, 1012, 1013, 1014, 1015, 1016, 1017, 1018, 1019]; the rest were not sent: "
    )
    assert row.error.endswith(". The published files are live — rerun only the failed ones.")
    assert batch.status is PhotoBatchStatus.FAILED
    assert [len(group) for group in groups] == [10, 2]
    registry = await db.execute_fetchall("SELECT message_id FROM sent_messages ORDER BY message_id")
    assert [entry["message_id"] for entry in registry] == list(range(1010, 1020))
    captured = capsys.readouterr()
    assert "Processed due photo items=1 auto_jobs=0 failed=1 deferred=0" in captured.out
    assert (
        "1 of 1 due photo item(s) were not sent: item #1: 10 of 12 file(s) published, "
        "message ids [1010, 1011, 1012, 1013, 1014, 1015, 1016, 1017, 1018, 1019]"
    ) in captured.err
    assert "rerun only the failed ones" in captured.err


# ── #2090: a relative path across the CLI → worker boundary ──────────────────


@pytest.mark.anyio
async def test_batch_create_pins_a_relative_manifest_path_to_the_cli_directory(
    db, tmp_path, real_pool_harness_factory
):
    """#2090: `batch-create` ran in one directory, the worker in another. A
    relative path reached the worker as written: the file was not found there —
    or the one with the same name was published instead."""
    cli_dir, worker_dir = tmp_path / "cli", tmp_path / "worker"
    photo, namesake = cli_dir / "photos" / "a.png", worker_dir / "photos" / "a.png"
    for path in (photo, namesake):
        path.parent.mkdir(parents=True)
        path.write_bytes(b"\x89PNG\r\n\x1a\n")
    (cli_dir / "manifest.json").write_text(
        json.dumps([{"files": ["photos/a.png"], "at": "2026-12-01T10:00:00+00:00"}])
    )
    asked: list[str] = []

    service, _auto = await _services_over_client(
        real_pool_harness_factory,
        db,
        FakeCliTelethonClient(
            input_entity_resolver=lambda peer: types.PeerChannel(channel_id=1001),
            send_file_side_effect=lambda entity, file, **kwargs: asked.append(str(file)) or SimpleNamespace(id=5),
        ),
    )

    async def _cli(_config_path, body, **kwargs):
        await body(SimpleNamespace(tasks=service, pool=None))

    with contextlib.chdir(cli_dir), patch.object(photo_loader, "_run_with_services", _cli):
        await photo_loader.batch_create_impl(
            "config.yaml", phone="+7000", target="-1001", manifest="manifest.json"
        )

    # The worker's cwd is neither the CLI's nor the manifest's.
    with contextlib.chdir(worker_dir):
        item = (await service.list_items())[0]
        assert item.batch_id is not None
        await service.publish_batch(item.batch_id)
        assert await service.run_due() == 1

    assert asked == [str(photo.resolve())]  # the CLI's file, not the worker's namesake
    assert item.file_paths == [str(photo.resolve())]  # pinned before the path left the CLI
    stored = await service._bundle.get_item(item.id or 0)
    assert stored is not None and stored.status is PhotoBatchStatus.COMPLETED


# ── #2046: the worker's tick and a manual run-due over one job ───────────────


async def _auto_service(harness_factory, db, send_file) -> PhotoAutoUploadService:
    """The auto-upload service over ``+7000``, its transport answering ``send_file``."""
    _tasks, auto = await _services_over_client(
        harness_factory,
        db,
        FakeCliTelethonClient(
            input_entity_resolver=lambda peer: types.PeerChannel(channel_id=1001),
            send_file_side_effect=send_file,
        ),
    )
    return auto


async def _job(auto: PhotoAutoUploadService, folder: Path) -> int:
    """A due SEPARATE job over ``folder``."""
    return await auto.create_job(
        PhotoAutoUploadJob(
            phone="+7000",
            target_dialog_id=-1001,
            target_type="channel",
            folder_path=str(folder),
            send_mode=PhotoSendMode.SEPARATE,
            interval_minutes=60,
        )
    )


def _photos(folder: Path, *names: str) -> None:
    folder.mkdir(parents=True, exist_ok=True)
    for name in names:
        (folder / name).write_bytes(b"\xff\xd8\xff")


async def _ledger(db, job_id: int) -> list[tuple[str, bool]]:
    """``(file_path, sent)``: a claimed file that did not go out has no stamp."""
    rows = await db.execute_fetchall(
        "SELECT file_path, sent_at FROM photo_auto_upload_files WHERE job_id = ? ORDER BY file_path",
        (job_id,),
    )
    return [(row["file_path"], row["sent_at"] is not None) for row in rows]


async def _reached(task: asyncio.Task, event: asyncio.Event) -> None:
    """Wait until ``task`` set ``event``; a task that ended first says why."""
    waiter = asyncio.create_task(event.wait())
    done, _pending = await asyncio.wait({task, waiter}, timeout=10, return_when=asyncio.FIRST_COMPLETED)
    waiter.cancel()
    if task in done:
        task.result()
    assert waiter in done, "the run never reached the transport"


@pytest.mark.anyio
async def test_a_second_run_of_a_job_leaves_the_files_the_first_run_is_sending(
    db, tmp_path, real_pool_harness_factory
):
    """#2046: the worker's tick is still sending a file when a manual `run-due`
    looks at the same job. The file was marked only once it was out, so the
    manual run found it unsent and sent it a second time."""
    photo = tmp_path / "folder" / "one.jpg"
    _photos(photo.parent, "one.jpg")
    sending, release = asyncio.Event(), asyncio.Event()
    asked: list[str] = []

    async def _send_file(entity, file, **kwargs):
        asked.append(str(file))
        if len(asked) == 1:
            sending.set()
            await release.wait()
        return SimpleNamespace(id=500 + len(asked))

    auto = await _auto_service(real_pool_harness_factory, db, _send_file)
    job_id = await _job(auto, photo.parent)
    tick = asyncio.create_task(auto.run_job(job_id))
    await _reached(tick, sending)
    # In the field the other run is another process over the same store.
    manual = asyncio.create_task(PhotoAutoUploadService(auto._bundle, auto._publish).run_job(job_id))
    try:
        assert await manual == 0
        release.set()
        assert await tick == 1
    finally:
        release.set()
        await asyncio.gather(tick, manual, return_exceptions=True)

    assert asked == [str(photo)]
    assert await _ledger(db, job_id) == [(str(photo), True)]


@pytest.mark.anyio
async def test_a_worker_start_leaves_a_live_manual_run_its_claim(db, tmp_path, real_pool_harness_factory):
    """#2114: the daemon restarts while a manual `run-due` is inside its send. The
    start freed the claim of the live run, the worker's tick took the file and
    sent it, and the manual run sent it again."""
    photo = tmp_path / "folder" / "one.jpg"
    _photos(photo.parent, "one.jpg")
    sending, release = asyncio.Event(), asyncio.Event()
    asked: list[str] = []

    async def _send_file(entity, file, **kwargs):
        asked.append(str(file))
        if len(asked) == 1:
            sending.set()
            await release.wait()
        return SimpleNamespace(id=500 + len(asked))

    auto = await _auto_service(real_pool_harness_factory, db, _send_file)
    job_id = await _job(auto, photo.parent)
    manual = asyncio.create_task(auto.run_job(job_id))
    await _reached(manual, sending)
    # In the field the daemon is another process over the same store.
    worker = PhotoAutoUploadService(auto._bundle, auto._publish)
    try:
        assert await PhotoTaskService(auto._bundle, auto._publish).recover_running() == 0
        assert await _ledger(db, job_id) == [(str(photo), False)]  # the live run still holds the file
        assert await worker.run_job(job_id) == 0
        release.set()
        assert await manual == 1
    finally:
        release.set()
        await asyncio.gather(manual, return_exceptions=True)

    assert asked == [str(photo)]
    assert await _ledger(db, job_id) == [(str(photo), True)]


@pytest.mark.anyio
async def test_a_worker_start_leaves_the_item_a_live_manual_run_is_sending(db):
    """#2125: the daemon starts while a manual `run-due` is sending a due item.
    The start returned the RUNNING item to PENDING, the tick claimed it and sent
    the files a second time, and the manual run sent them again — the row kept
    only the manual run's ids. The start leaves a live run its item, as it leaves
    it its file claims (#2114); an item of a process that is gone is due again,
    as before."""
    repo = db.repos.photo_loader
    batch_id = await repo.create_batch(PhotoBatch(phone="+7000", target_dialog_id=-1001))
    item_id = await repo.create_item(PhotoBatchItem(
        batch_id=batch_id, phone="+7000", target_dialog_id=-1001,
        file_paths=["/tmp/repro/one.jpg"], status=PhotoBatchStatus.PENDING,
    ))
    sending, release = asyncio.Event(), asyncio.Event()
    tick_sends: list[int] = []

    async def _manual_send(item_id, **kwargs):
        await kwargs["on_file_sent"]("/tmp/repro/one.jpg", [601])  # the ids are what Telegram confirmed
        sending.set()
        await release.wait()
        return [601]

    async def _tick_send(item_id, **kwargs):
        tick_sends.append(item_id)
        return [999]

    manual = PhotoTaskService(PhotoLoaderBundle.from_database(db), MagicMock())
    manual._send_item = _manual_send
    run = asyncio.create_task(manual.run_due(item_id=item_id))
    await _reached(run, sending)
    # In the field the daemon is another process over the same store.
    worker = PhotoTaskService(PhotoLoaderBundle.from_database(db), MagicMock())
    try:
        assert await worker.recover_running() == 0  # the live run keeps its item
        item = await repo.get_item(item_id)
        assert item is not None and item.status is PhotoBatchStatus.RUNNING
        worker._send_item = _tick_send
        assert await worker.run_due() == 0  # nothing due: the item is RUNNING, not PENDING
        release.set()
        assert await run == 1
    finally:
        release.set()
        await asyncio.gather(run, return_exceptions=True)

    assert tick_sends == []  # the tick sent nothing
    item = await repo.get_item(item_id)
    assert item is not None and item.status is PhotoBatchStatus.COMPLETED
    assert item.telegram_message_ids == [601]  # the manual run's own ids


@pytest.mark.anyio
async def test_the_tick_claims_nothing_while_a_manual_run_holds_its_item(db):
    """The control of #2125: with no worker start between them the item stays
    RUNNING, the tick claims nothing, and the manual run finishes the one send."""
    repo = db.repos.photo_loader
    batch_id = await repo.create_batch(PhotoBatch(phone="+7000", target_dialog_id=-1001))
    item_id = await repo.create_item(PhotoBatchItem(
        batch_id=batch_id, phone="+7000", target_dialog_id=-1001,
        file_paths=["/tmp/repro/one.jpg"], status=PhotoBatchStatus.PENDING,
    ))
    sending, release = asyncio.Event(), asyncio.Event()
    tick_sends: list[int] = []

    async def _manual_send(item_id, **kwargs):
        await kwargs["on_file_sent"]("/tmp/repro/one.jpg", [601])  # the ids are what Telegram confirmed
        sending.set()
        await release.wait()
        return [601]

    async def _tick_send(item_id, **kwargs):
        tick_sends.append(item_id)
        return [999]

    manual = PhotoTaskService(PhotoLoaderBundle.from_database(db), MagicMock())
    manual._send_item = _manual_send
    run = asyncio.create_task(manual.run_due(item_id=item_id))
    await _reached(run, sending)

    worker = PhotoTaskService(PhotoLoaderBundle.from_database(db), MagicMock())
    worker._send_item = _tick_send
    try:
        assert await worker.run_due() == 0
        item = await repo.get_item(item_id)
        assert item is not None and item.status is PhotoBatchStatus.RUNNING
        release.set()
        assert await run == 1
    finally:
        release.set()
        await asyncio.gather(run, return_exceptions=True)

    assert tick_sends == []
    item = await repo.get_item(item_id)
    assert item is not None and item.status is PhotoBatchStatus.COMPLETED
    assert item.telegram_message_ids == [601]


@pytest.mark.anyio
async def test_a_cancelled_run_frees_the_files_it_did_not_send(db, tmp_path, real_pool_harness_factory):
    """#2046: a run cancelled mid-send (the worker stopping) frees what it
    claimed and did not send — as a failed run does — for the next run."""
    folder = tmp_path / "folder"
    _photos(folder, "a.jpg", "b.jpg")
    blocked, never, hold = asyncio.Event(), asyncio.Event(), True
    asked: list[str] = []

    async def _send_file(entity, file, **kwargs):
        asked.append(str(file))
        if hold and len(asked) > 1:  # the first run stops on its second file
            blocked.set()
            await never.wait()
        return SimpleNamespace(id=500 + len(asked))

    auto = await _auto_service(real_pool_harness_factory, db, _send_file)
    job_id = await _job(auto, folder)
    tick = asyncio.create_task(auto.run_job(job_id))
    await _reached(tick, blocked)
    tick.cancel()
    with pytest.raises(asyncio.CancelledError):
        await tick
    hold = False

    assert await _ledger(db, job_id) == [(str(folder / "a.jpg"), True)]
    assert await auto.run_job(job_id) == 1  # only the file the cancelled run never sent
    assert asked == [str(folder / "a.jpg"), str(folder / "b.jpg"), str(folder / "b.jpg")]


@pytest.mark.anyio
async def test_worker_start_frees_the_files_a_dead_run_claimed(db, tmp_path):
    """#2046: a run killed before its send ended keeps its claims. The worker's
    start frees them for the job's next run; what did go out stays sent."""
    repo = db.repos.photo_loader
    folder = tmp_path / "folder"
    _photos(folder, "sent.jpg", "claimed.jpg")
    job_id = await _job(
        PhotoAutoUploadService(PhotoLoaderBundle.from_database(db), MagicMock()), folder
    )
    sent, claimed = str(folder / "sent.jpg"), str(folder / "claimed.jpg")
    await repo.mark_auto_file_sent(job_id, sent)

    assert await repo.claim_auto_files(job_id, [sent, claimed]) == [claimed]  # a sent file is nobody's to claim
    assert await repo.claim_auto_files(job_id, [claimed]) == []  # taken: the second run gets nothing
    assert await repo.has_sent_auto_file(job_id, claimed) is True  # …and does not send it

    # The run that claimed it is gone: its pid now belongs to a process started at another time.
    await db.execute_write(
        "UPDATE photo_auto_upload_files SET claim_start_identity = ? WHERE job_id = ? AND file_path = ?",
        ("Fri Nov 20 21:58:19 2026", job_id, claimed),
    )
    assert await PhotoTaskService(PhotoLoaderBundle.from_database(db), MagicMock()).recover_running() == 0

    assert [path for path, _sent in await _ledger(db, job_id)] == [sent]


# ── #2048: one job's missing folder ──────────────────────────────────────────


def _one_photo_sent(asked: list[str]):
    async def _send_file(entity, file, **kwargs):
        asked.append(str(file))
        return SimpleNamespace(id=5)

    return _send_file


@pytest.mark.anyio
async def test_a_job_without_its_folder_does_not_stop_the_jobs_behind_it(
    db, tmp_path, real_pool_harness_factory
):
    """#2048: two due jobs, the broken one first in the list. `run-due` stopped
    at it: the healthy job was not sent, and neither row said why."""
    whole, gone = tmp_path / "whole", tmp_path / "gone"
    _photos(whole, "one.jpg")
    _photos(gone, "one.jpg")
    asked: list[str] = []
    auto = await _auto_service(real_pool_harness_factory, db, _one_photo_sent(asked))
    healthy = await _job(auto, whole)
    broken = await _job(auto, gone)  # newer: first in the list
    gone.rename(tmp_path / "moved-away")

    with pytest.raises(ValueError) as caught:
        await auto.run_due()

    assert asked == [str(whole / "one.jpg")]  # the healthy job went out
    rows = {job.id: job for job in await auto.list_jobs()}
    assert (rows[broken].error, rows[broken].last_run_at is not None) == (f"Folder not found: {gone}", True)
    assert (rows[healthy].error, rows[healthy].last_run_at is not None) == ("", True)
    assert str(caught.value) == f"1 of 2 due auto job(s) failed: job #{broken}: Folder not found: {gone}"


@pytest.mark.anyio
async def test_a_dry_run_over_a_job_without_its_folder_leaves_its_row_alone(
    db, tmp_path, real_pool_harness_factory
):
    """A preview writes nothing: not the reason of a job it could not read either."""
    gone = tmp_path / "gone"
    _photos(gone, "one.jpg")
    auto = await _auto_service(real_pool_harness_factory, db, None)
    job_id = await _job(auto, gone)
    gone.rename(tmp_path / "moved-away")

    with pytest.raises(ValueError, match="Folder not found"):
        await auto.run_due(dry_run=True)

    row = await auto.get_job(job_id)
    assert row is not None
    assert (row.error, row.last_run_at) == (None, None)
