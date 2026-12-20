from __future__ import annotations

import asyncio
import logging
import os
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from tg_agent.config import AppConfig
from tg_agent.database import Database
from tg_agent.database.bundles import PhotoLoaderBundle
from tg_agent.models import PhotoAutoUploadJob, PhotoSendMode
from tg_agent.services.photo_auto_upload_service import PhotoAutoPreview, PhotoAutoUploadService


def _make_job(**overrides: Any) -> PhotoAutoUploadJob:
    defaults: dict[str, Any] = dict(
        id=1,
        phone="+1234",
        target_dialog_id=-100,
        folder_path="/tmp/test_photos",
        send_mode=PhotoSendMode.SEPARATE,
        interval_minutes=60,
        is_active=True,
    )
    defaults.update(overrides)
    return PhotoAutoUploadJob(**defaults)


def _make_bundle():
    bundle = MagicMock()
    bundle.create_auto_job = AsyncMock(return_value=1)
    bundle.list_auto_jobs = AsyncMock(return_value=[])
    bundle.get_auto_job = AsyncMock(return_value=None)
    bundle.photo_loader.raw_auto_job = AsyncMock(return_value=None)  # no stored row re-checked on repair
    bundle.update_auto_job = AsyncMock()
    bundle.delete_auto_job = AsyncMock()
    bundle.mark_auto_file_sent = AsyncMock()
    bundle.has_sent_auto_file = AsyncMock(return_value=False)
    # The ledger of taken files is the repository's; the service reaches it
    # through the bundle (#2046). Nobody else holds a file here: every claim
    # is granted.
    bundle.photo_loader.claim_auto_files = AsyncMock(side_effect=lambda _job_id, paths: list(paths))
    bundle.photo_loader.release_auto_files = AsyncMock()
    bundle.photo_loader.unreadable_auto_jobs = AsyncMock(return_value=[])  # no row the model refuses (#2355)
    return bundle


def _make_publish():
    publish = MagicMock()
    publish.send_now = AsyncMock()
    return publish


@pytest.fixture
def service():
    return PhotoAutoUploadService(_make_bundle(), _make_publish())


@pytest.fixture
def bundle(service):
    return service._bundle


# --- create_job ---


async def test_create_job_validates_folder(service, bundle, tmp_path):
    job = _make_job(folder_path=str(tmp_path))
    result = await service.create_job(job)
    assert result == 1
    bundle.create_auto_job.assert_awaited_once_with(job)


async def test_create_job_invalid_folder(service):
    job = _make_job(folder_path="/nonexistent/path")
    with pytest.raises(ValueError, match="Folder not found"):
        await service.create_job(job)


# --- list_jobs ---


async def test_list_jobs(service, bundle):
    jobs = [_make_job(id=1), _make_job(id=2)]
    bundle.list_auto_jobs.return_value = jobs
    result = await service.list_jobs(active_only=True)
    assert result == jobs
    bundle.list_auto_jobs.assert_awaited_once_with(True)


# --- get_job ---


async def test_get_job_found(service, bundle):
    job = _make_job()
    bundle.get_auto_job.return_value = job
    result = await service.get_job(1)
    assert result == job


async def test_get_job_not_found(service, bundle):
    result = await service.get_job(999)
    assert result is None


# --- update_job ---


async def test_update_job(service, bundle, tmp_path):
    await service.update_job(1, folder_path=str(tmp_path), interval_minutes=30)
    bundle.update_auto_job.assert_awaited_once()
    call_kwargs = bundle.update_auto_job.call_args
    assert call_kwargs[1]["interval_minutes"] == 30


async def test_update_job_invalid_folder(service):
    with pytest.raises(ValueError, match="Folder not found"):
        await service.update_job(1, folder_path="/nonexistent/path")


# --- #2367: one job per account, dialog and folder ---
# The sent-file ledger is kept per job (UNIQUE(job_id, file_path)), so two jobs
# of one account on one folder and one dialog post every file of the folder
# twice. The second job is refused where one is asked for: create_job, and the
# folder of update_job.


_ACCOUNT, _DIALOG = "+79000000001", -1002000000001


def _job_on(folder: Path, **overrides: Any) -> PhotoAutoUploadJob:
    """A job of ``_ACCOUNT`` uploading ``folder`` to ``_DIALOG``."""
    fields: dict[str, Any] = dict(phone=_ACCOUNT, target_dialog_id=_DIALOG, folder_path=str(folder))
    fields.update(overrides)
    return _make_job(**fields)


def _shots(tmp_path: Path) -> Path:
    """``shots/`` under ``tmp_path``, with a sub-folder and a symlink to it."""
    folder = tmp_path / "shots"
    (folder / "sub").mkdir(parents=True)
    try:
        (tmp_path / "link").symlink_to(folder, target_is_directory=True)
    except (OSError, NotImplementedError) as exc:  # a filesystem that makes no symlink
        pytest.skip(f"the filesystem here makes no symlink: {exc}")
    return folder


def _spelled(folder: Path, spelling: str) -> Path:
    """``folder`` under ``spelling``: each names the same directory."""
    if spelling == "trailing-slash":
        return Path(f"{folder}/")
    if spelling == "case":
        # `shots` was made; `SHOTS` is there too only where the filesystem does
        # not tell the two apart (a macOS volume, for one).
        upper = folder.with_name(folder.name.upper())
        if not upper.is_dir():
            pytest.skip("the filesystem here tells SHOTS from shots: two folders, not one")
        return upper
    if spelling == "dot-dot":
        return folder / "sub" / ".."
    if spelling == "symlink":
        return folder.parent / "link"
    assert spelling == "plain"
    return folder


async def test_create_job_refuses_a_second_job_for_the_same_folder(service, bundle, tmp_path):
    """#2367: `auto-create` run again on the folder a job of the same account
    and dialog already watches is refused and names that job. The ledger is
    kept per job, so a second one posted every file of the folder twice —
    whatever interval it was given."""
    first = _job_on(tmp_path, id=1, interval_minutes=60)
    bundle.list_auto_jobs.return_value = [first]

    with pytest.raises(ValueError, match="Auto job #1 already watches folder"):
        await service.create_job(_job_on(tmp_path, id=None, interval_minutes=5))

    bundle.create_auto_job.assert_not_awaited()


@pytest.mark.parametrize(
    ("stored", "requested"),
    [
        ("plain", "trailing-slash"),
        ("plain", "dot-dot"),
        ("plain", "symlink"),
        ("symlink", "plain"),
        ("plain", "case"),
        ("case", "plain"),
    ],
)
async def test_create_job_compares_folders_resolved(service, bundle, tmp_path, stored, requested):
    """The folder is told by its resolved path: a trailing slash, a ``..``
    segment or a symlink names the directory the first job already watches,
    whichever of the two was spelled that way — and so does the case of its
    name where the filesystem does not tell the two apart."""
    folder = _shots(tmp_path)
    bundle.list_auto_jobs.return_value = [_job_on(_spelled(folder, stored), id=1)]

    with pytest.raises(ValueError, match="Auto job #1 already watches folder"):
        await service.create_job(_job_on(_spelled(folder, requested), id=None))

    bundle.create_auto_job.assert_not_awaited()


async def test_create_job_takes_the_filesystem_s_word_that_two_keys_are_one_folder(
    service, bundle, tmp_path, monkeypatch
):
    """Equal resolved paths are one folder; two that are not equal may be one
    all the same, and ``os.path.samefile`` is what asks the filesystem. Its
    answer is doubled here, so the test reads the same where every spelling
    is its own folder: ``shots`` and ``elsewhere`` are two folders to this
    disk and one to the double."""
    shots, alias = tmp_path / "shots", tmp_path / "elsewhere"
    shots.mkdir()
    alias.mkdir()
    bundle.list_auto_jobs.return_value = [_job_on(shots, id=1)]
    monkeypatch.setattr(
        os.path, "samefile", lambda first, second: {Path(first), Path(second)} == {shots, alias}
    )

    with pytest.raises(ValueError, match="Auto job #1 already watches folder"):
        await service.create_job(_job_on(alias, id=None))

    bundle.create_auto_job.assert_not_awaited()


async def test_a_job_whose_folder_is_gone_owns_no_folder(service, bundle, tmp_path):
    """A job whose folder was deleted uploads nothing from it: a job for
    another folder is not refused over it. The missing folder is one the
    filesystem cannot speak for — that raises nothing."""
    (tmp_path / "shots").mkdir()
    bundle.list_auto_jobs.return_value = [_job_on(tmp_path / "gone", id=1)]

    assert await service.create_job(_job_on(tmp_path / "shots", id=None)) == 1

    bundle.create_auto_job.assert_awaited_once()


async def test_create_job_knows_the_dialog_under_both_ids(service, bundle, tmp_path):
    """The marked ``-100…`` id and the bare one name one channel, as the
    resolver reads them: two jobs spelled either way post to the same chat."""
    bundle.list_auto_jobs.return_value = [_job_on(tmp_path, id=1)]

    with pytest.raises(ValueError, match="Auto job #1 already watches folder"):
        await service.create_job(_job_on(tmp_path, id=None, target_dialog_id=2000000001))

    bundle.create_auto_job.assert_not_awaited()


#: A number two peers share: a user's id and a channel's bare id (#1453 shape).
_SAME_NUMBER = 9000000107


async def test_a_saved_messages_job_and_a_channel_job_are_two_jobs(service, bundle, tmp_path):
    """#2367 review: ``bare_channel_id`` drops the peer kind as well as the
    marker. A Saved Messages job for a user id and a job for a channel
    explicitly resolved under the same number are two different peers — the
    second job is not refused over the first."""
    bundle.list_auto_jobs.return_value = [
        _job_on(tmp_path, id=1, target_dialog_id=_SAME_NUMBER, target_type="saved")
    ]

    assert await service.create_job(
        _job_on(tmp_path, id=None, target_dialog_id=_SAME_NUMBER, target_type="channel")
    ) == 1

    bundle.create_auto_job.assert_awaited_once()


async def test_a_basic_group_job_is_its_own_peer(service, bundle, tmp_path):
    """#2367 review: a basic group's small negative id bare-compares equal to a
    user's positive one. The families are different peers; the second job is
    not refused over the first."""
    bundle.list_auto_jobs.return_value = [
        _job_on(tmp_path, id=1, target_dialog_id=-107, target_type="group")
    ]

    assert await service.create_job(
        _job_on(tmp_path, id=None, target_dialog_id=107, target_type="user")
    ) == 1

    bundle.create_auto_job.assert_awaited_once()


async def test_a_channel_job_knows_its_marked_form(service, bundle, tmp_path):
    """#2367 review: the family in the comparison keeps the equivalence the rule
    is there for — a channel resolved under its bare id and one under the
    marked ``-100…`` form are one chat, and the second job is refused."""
    bundle.list_auto_jobs.return_value = [
        _job_on(tmp_path, id=1, target_dialog_id=_SAME_NUMBER, target_type="channel")
    ]

    with pytest.raises(ValueError, match="Auto job #1 already watches folder"):
        await service.create_job(
            _job_on(tmp_path, id=None, target_dialog_id=-1009000000107, target_type="channel")
        )

    bundle.create_auto_job.assert_not_awaited()


async def test_update_of_a_saved_job_ignores_a_channel_job_on_the_number(service, bundle, tmp_path):
    """#2367 review: the same rule on the update path — moving a Saved Messages
    job to a folder a channel job of the same number watches is allowed: they
    post to different peers."""
    mine, theirs = tmp_path / "mine", tmp_path / "theirs"
    mine.mkdir()
    theirs.mkdir()
    bundle.get_auto_job.return_value = _job_on(
        mine, id=2, target_dialog_id=_SAME_NUMBER, target_type="saved"
    )
    bundle.list_auto_jobs.return_value = [
        _job_on(theirs, id=1, target_dialog_id=_SAME_NUMBER, target_type="channel")
    ]

    await service.update_job(2, folder_path=str(theirs))

    bundle.update_auto_job.assert_awaited_once()


@pytest.mark.parametrize("difference", ["folder", "dialog", "account"])
async def test_create_job_accepts_a_job_that_is_another_one(service, bundle, tmp_path, difference):
    """Another folder, another dialog or another account is another job: it
    posts other files, or the same files somewhere else."""
    shots, other = tmp_path / "shots", tmp_path / "other"
    shots.mkdir()
    other.mkdir()
    bundle.list_auto_jobs.return_value = [_job_on(shots, id=1)]
    request = _job_on(shots, id=None)
    if difference == "folder":
        request = _job_on(other, id=None)
    elif difference == "dialog":
        request = _job_on(shots, id=None, target_dialog_id=-1002000000002)
    else:
        request = _job_on(shots, id=None, phone="+79000000002")

    assert await service.create_job(request) == 1

    bundle.create_auto_job.assert_awaited_once_with(request)


async def test_update_job_refuses_the_folder_another_job_watches(service, bundle, tmp_path):
    """#2367 (a comment): `auto-update <id> --folder` carried the same absence
    of a check — it could set two jobs of one account and dialog on one
    directory."""
    mine, theirs = tmp_path / "mine", tmp_path / "theirs"
    mine.mkdir()
    theirs.mkdir()
    bundle.get_auto_job.return_value = _job_on(mine, id=2)
    bundle.list_auto_jobs.return_value = [_job_on(theirs, id=1), _job_on(mine, id=2)]

    with pytest.raises(ValueError, match="Auto job #1 already watches folder"):
        await service.update_job(2, folder_path=str(theirs))

    bundle.update_auto_job.assert_not_awaited()


async def test_update_job_refuses_the_folder_in_another_case(service, bundle, tmp_path):
    """#2367 (a comment, another spelling): `auto-update <id> --folder` onto
    the folder another job watches, typed in another case, is refused the
    same way, and the job keeps its folder."""
    mine, theirs = tmp_path / "mine", tmp_path / "theirs"
    mine.mkdir()
    theirs.mkdir()
    bundle.get_auto_job.return_value = _job_on(mine, id=2)
    bundle.list_auto_jobs.return_value = [_job_on(theirs, id=1), _job_on(mine, id=2)]

    with pytest.raises(ValueError, match="Auto job #1 already watches folder"):
        await service.update_job(2, folder_path=str(_spelled(theirs, "case")))

    bundle.update_auto_job.assert_not_awaited()


async def test_update_job_keeps_its_own_folder_and_takes_one_of_another_job(service, bundle, tmp_path):
    """A job may keep the folder it already has, and take one that only a job
    of another account or dialog uploads."""
    mine, theirs = tmp_path / "mine", tmp_path / "theirs"
    mine.mkdir()
    theirs.mkdir()
    bundle.get_auto_job.return_value = _job_on(mine, id=2)
    bundle.list_auto_jobs.return_value = [
        _job_on(theirs, id=3, phone="+79000000002"),
        _job_on(theirs, id=4, target_dialog_id=-1002000000002),
        _job_on(mine, id=2),
    ]

    await service.update_job(2, folder_path=str(mine))
    await service.update_job(2, folder_path=str(theirs))

    assert bundle.update_auto_job.await_count == 2


# --- delete_job ---


async def test_delete_job(service, bundle):
    await service.delete_job(1)
    bundle.delete_auto_job.assert_awaited_once_with(1)


# --- _is_due ---


def test_is_due_active_no_last_run():
    job = _make_job(is_active=True, last_run_at=None)
    now = datetime.now(timezone.utc)
    assert PhotoAutoUploadService._is_due(job, now) is True


def test_is_due_inactive():
    job = _make_job(is_active=False, last_run_at=None)
    now = datetime.now(timezone.utc)
    assert PhotoAutoUploadService._is_due(job, now) is False


def test_is_due_within_interval():
    now = datetime.now(timezone.utc)
    job = _make_job(is_active=True, last_run_at=now - timedelta(minutes=30), interval_minutes=60)
    assert PhotoAutoUploadService._is_due(job, now) is False


def test_is_due_past_interval():
    now = datetime.now(timezone.utc)
    job = _make_job(is_active=True, last_run_at=now - timedelta(minutes=61), interval_minutes=60)
    assert PhotoAutoUploadService._is_due(job, now) is True


# --- run_due ---


async def test_run_due_no_jobs(service, bundle):
    bundle.list_auto_jobs.return_value = []
    result = await service.run_due()
    assert result == 0


async def test_run_due_skips_not_due(service, bundle):
    job = _make_job(is_active=False)
    bundle.list_auto_jobs.return_value = [job]
    result = await service.run_due()
    assert result == 0


async def test_run_due_processes_due(service, bundle, tmp_path):
    job = _make_job(folder_path=str(tmp_path))
    bundle.list_auto_jobs.return_value = [job]
    bundle.get_auto_job.return_value = job
    bundle.has_sent_auto_file.return_value = False

    # Create a test image file
    (tmp_path / "test.jpg").write_bytes(b"\xff\xd8\xff")

    result = await service.run_due()
    assert result == 1


# --- run_job ---


async def test_run_job_not_found(service, bundle):
    bundle.get_auto_job.return_value = None
    with pytest.raises(ValueError, match="Auto job not found"):
        await service.run_job(999)


async def test_run_job_no_files(service, bundle, tmp_path):
    job = _make_job(folder_path=str(tmp_path))
    bundle.get_auto_job.return_value = job
    result = await service.run_job(1)
    assert result == 0
    bundle.update_auto_job.assert_awaited()


async def test_run_job_sends_files(service, bundle, tmp_path):
    job = _make_job(folder_path=str(tmp_path))
    bundle.get_auto_job.return_value = job
    bundle.has_sent_auto_file.return_value = False

    # send_now now records progress per file via the on_file_sent callback
    # (audit #835/4) — simulate that so the dedup marks are exercised.
    async def _fake_send_now(**kwargs):
        cb = kwargs.get("on_file_sent")
        if cb is not None:
            for path in kwargs["file_paths"]:
                await cb(path, [1])
        return [1] * len(kwargs["file_paths"])

    service._publish.send_now = AsyncMock(side_effect=_fake_send_now)

    # Create test images
    (tmp_path / "img1.jpg").write_bytes(b"\xff\xd8\xff")
    (tmp_path / "img2.png").write_bytes(b"\x89PNG")

    result = await service.run_job(1)
    assert result == 2
    service._publish.send_now.assert_awaited_once()
    assert bundle.mark_auto_file_sent.await_count == 2


async def test_run_job_album_fallback_to_separate(service, bundle, tmp_path):
    job = _make_job(folder_path=str(tmp_path), send_mode=PhotoSendMode.ALBUM)
    bundle.get_auto_job.return_value = job
    bundle.has_sent_auto_file.return_value = False

    # Only one file — album should fall back to separate
    (tmp_path / "single.jpg").write_bytes(b"\xff\xd8\xff")

    result = await service.run_job(1)
    assert result == 1
    call_kwargs = service._publish.send_now.call_args[1]
    assert call_kwargs["send_mode"] == PhotoSendMode.SEPARATE


@pytest.mark.parametrize(
    ("exc", "error"),
    [(RuntimeError("send failed"), "send failed"), (asyncio.TimeoutError(), "TimeoutError")],
)
async def test_run_job_error_records(service, bundle, tmp_path, exc, error):
    """The job's error field says why it failed — also for an exception that
    carries no message (#1968): an empty error is the value a success stores."""
    job = _make_job(folder_path=str(tmp_path))
    bundle.get_auto_job.return_value = job
    bundle.has_sent_auto_file.return_value = False
    service._publish.send_now.side_effect = exc

    (tmp_path / "fail.jpg").write_bytes(b"\xff\xd8\xff")

    with pytest.raises(type(exc)):
        await service.run_job(1)

    recorded = [c[1]["error"] for c in bundle.update_auto_job.call_args_list if c[1].get("error")]
    assert recorded == [error]


# --- run_job dry-run ---


async def test_run_job_dry_run_does_not_send(service, bundle, tmp_path):
    """dry-run must build a preview without ever calling send_now (no Telegram I/O)."""
    job = _make_job(folder_path=str(tmp_path))
    bundle.get_auto_job.return_value = job
    bundle.has_sent_auto_file.return_value = False

    (tmp_path / "img1.jpg").write_bytes(b"\xff\xd8\xff")
    (tmp_path / "img2.png").write_bytes(b"\x89PNG")

    preview = await service.run_job(1, dry_run=True)

    # No real send — the publish service must not be touched at all.
    service._publish.send_now.assert_not_awaited()
    # Preview carries the files that *would* be sent plus the routing context.
    assert isinstance(preview, PhotoAutoPreview)
    assert preview.job_id == 1
    assert preview.target_dialog_id == job.target_dialog_id
    assert len(preview.files) == 2
    assert all(f.endswith((".jpg", ".png")) for f in preview.files)


async def test_run_job_dry_run_does_not_mark_or_advance_state(service, bundle, tmp_path):
    """dry-run must not touch the dedup table nor shift last_run_at/last_seen_marker."""
    job = _make_job(folder_path=str(tmp_path))
    bundle.get_auto_job.return_value = job
    bundle.has_sent_auto_file.return_value = False

    (tmp_path / "img1.jpg").write_bytes(b"\xff\xd8\xff")

    await service.run_job(1, dry_run=True)

    # Dedup table untouched — the file is neither claimed nor recorded as sent.
    bundle.mark_auto_file_sent.assert_not_awaited()
    bundle.photo_loader.claim_auto_files.assert_not_awaited()
    # Job state untouched — no last_run_at / last_seen_marker / error write.
    bundle.update_auto_job.assert_not_awaited()


async def test_run_job_dry_run_no_files_empty_preview(service, bundle, tmp_path):
    """dry-run over an empty/fully-sent folder yields an empty preview, no state writes."""
    job = _make_job(folder_path=str(tmp_path))
    bundle.get_auto_job.return_value = job

    preview = await service.run_job(1, dry_run=True)

    assert isinstance(preview, PhotoAutoPreview)
    assert preview.files == []
    service._publish.send_now.assert_not_awaited()
    bundle.update_auto_job.assert_not_awaited()


async def test_run_job_dry_run_album_fallback_reflected(service, bundle, tmp_path):
    """A single-file ALBUM job previews as SEPARATE, mirroring the real send path."""
    job = _make_job(folder_path=str(tmp_path), send_mode=PhotoSendMode.ALBUM)
    bundle.get_auto_job.return_value = job
    bundle.has_sent_auto_file.return_value = False

    (tmp_path / "single.jpg").write_bytes(b"\xff\xd8\xff")

    preview = await service.run_job(1, dry_run=True)

    assert preview.send_mode == PhotoSendMode.SEPARATE
    service._publish.send_now.assert_not_awaited()


# --- run_due dry-run ---


async def test_run_due_dry_run_returns_previews_without_sending(service, bundle, tmp_path):
    """run_due(dry_run=True) collects per-job previews and never sends or marks."""
    job = _make_job(folder_path=str(tmp_path))
    bundle.list_auto_jobs.return_value = [job]
    bundle.get_auto_job.return_value = job
    bundle.has_sent_auto_file.return_value = False

    (tmp_path / "img1.jpg").write_bytes(b"\xff\xd8\xff")

    previews = await service.run_due(dry_run=True)

    assert isinstance(previews, list)
    assert len(previews) == 1
    assert isinstance(previews[0], PhotoAutoPreview)
    assert previews[0].files
    service._publish.send_now.assert_not_awaited()
    bundle.mark_auto_file_sent.assert_not_awaited()
    bundle.update_auto_job.assert_not_awaited()


async def test_run_due_dry_run_skips_not_due(service, bundle):
    job = _make_job(is_active=False)
    bundle.list_auto_jobs.return_value = [job]
    previews = await service.run_due(dry_run=True)
    assert previews == []


# --- #2046: a file is taken before it is sent ---


async def test_run_job_sends_only_what_it_claimed(service, bundle, tmp_path):
    """#2046: a file another run of the job is already sending is not sent
    again — the claim says whose it is before anything leaves."""
    job = _make_job(folder_path=str(tmp_path))
    bundle.get_auto_job.return_value = job
    free, taken = tmp_path / "free.jpg", tmp_path / "taken.jpg"  # a folder is read in name order
    for path in (free, taken):
        path.write_bytes(b"\xff\xd8\xff")
    bundle.photo_loader.claim_auto_files.side_effect = None
    bundle.photo_loader.claim_auto_files.return_value = [str(free)]  # the worker's tick holds the other one

    assert await service.run_job(1) == 1

    bundle.photo_loader.claim_auto_files.assert_awaited_once_with(1, [str(free), str(taken)])
    assert service._publish.send_now.await_args.kwargs["file_paths"] == [str(free)]


async def test_run_job_with_nothing_to_claim_sends_nothing(service, bundle, tmp_path):
    """#2046: every new file is in flight elsewhere — the manual `run-due` under
    the worker's tick finds nothing of its own to send."""
    job = _make_job(folder_path=str(tmp_path))
    bundle.get_auto_job.return_value = job
    (tmp_path / "in-flight.jpg").write_bytes(b"\xff\xd8\xff")
    bundle.photo_loader.claim_auto_files.side_effect = None
    bundle.photo_loader.claim_auto_files.return_value = []

    assert await service.run_job(1) == 0

    service._publish.send_now.assert_not_awaited()
    bundle.mark_auto_file_sent.assert_not_awaited()


async def test_run_job_frees_what_a_failed_send_did_not_deliver(service, bundle, tmp_path):
    """#2046: a claimed file that did not go out is free for the next run, or
    the claim would keep it from ever being sent."""
    job = _make_job(folder_path=str(tmp_path))
    bundle.get_auto_job.return_value = job
    (tmp_path / "fail.jpg").write_bytes(b"\xff\xd8\xff")
    service._publish.send_now.side_effect = RuntimeError("send failed")

    with pytest.raises(RuntimeError, match="send failed"):
        await service.run_job(1)

    bundle.photo_loader.release_auto_files.assert_awaited_once_with(1, [str(tmp_path / "fail.jpg")])


# --- regression: normal mode unchanged ---


async def test_run_job_normal_mode_still_sends(service, bundle, tmp_path):
    """dry_run=False (default) keeps the original send + mark + state-advance behavior."""
    job = _make_job(folder_path=str(tmp_path))
    bundle.get_auto_job.return_value = job
    bundle.has_sent_auto_file.return_value = False

    async def _fake_send_now(**kwargs):
        cb = kwargs.get("on_file_sent")
        if cb is not None:
            for path in kwargs["file_paths"]:
                await cb(path, [1])
        return [1] * len(kwargs["file_paths"])

    service._publish.send_now = AsyncMock(side_effect=_fake_send_now)

    (tmp_path / "img1.jpg").write_bytes(b"\xff\xd8\xff")

    result = await service.run_job(1)
    assert result == 1
    service._publish.send_now.assert_awaited_once()
    bundle.mark_auto_file_sent.assert_awaited()
    bundle.update_auto_job.assert_awaited()


# --- _validate_folder ---


def test_validate_folder_invalid():
    with pytest.raises(ValueError, match="Folder not found"):
        PhotoAutoUploadService._validate_folder("/nonexistent/path")


def test_validate_folder_file_not_dir(tmp_path):
    f = tmp_path / "file.txt"
    f.write_text("not a dir")
    with pytest.raises(ValueError, match="Folder not found"):
        PhotoAutoUploadService._validate_folder(str(f))


def test_validate_folder_valid(tmp_path):
    PhotoAutoUploadService._validate_folder(str(tmp_path))


@pytest.mark.parametrize("blank", ["", "  "], ids=["empty", "blank"])
def test_validate_folder_refuses_an_empty_path(blank):
    """#2376: ``Path("")`` is ``.`` — an empty path exists and is a directory, so
    the existence check alone let it through as the working directory."""
    with pytest.raises(ValueError, match="Folder not given"):
        PhotoAutoUploadService._validate_folder(blank)


# ---------------------------------------------------------------------------
# Recurring-cycle integration test (fake-clock, stateful in-memory bundle)
# ---------------------------------------------------------------------------
# Доказывает инвариант: сработало → через интервал снова → без дублей.
# Fake bundle держит state: sent_files (дедуп) + job (обновляемый last_run_at).
# Fake publish: накапливает sent_paths для проверки.
# Fake clock: now передаётся явно в run_due через монки-патч _is_due-часов.
# ---------------------------------------------------------------------------


class _StatefulBundle:
    """In-memory stateful fake bundle: реальный дедуп + mutable job state."""

    def __init__(self, job: PhotoAutoUploadJob) -> None:
        self._job = job
        self._sent: set[str] = set()
        self._claimed: set[str] = set()
        # The ledger of taken files is the repository's (#2046): a claim takes
        # what is neither sent nor taken, a release gives a claim back.
        self.photo_loader = SimpleNamespace(claim_auto_files=self._claim, release_auto_files=self._release)

    async def _claim(self, job_id: int, file_paths: list[str]) -> list[str]:
        claimed = [path for path in file_paths if path not in self._sent and path not in self._claimed]
        self._claimed.update(claimed)
        return claimed

    async def _release(self, job_id: int, file_paths: list[str]) -> None:
        self._claimed.difference_update(file_paths)

    async def list_auto_jobs(self, active_only: bool = True) -> list[PhotoAutoUploadJob]:
        if active_only and not self._job.is_active:
            return []
        return [self._job]

    async def get_auto_job(self, job_id: int) -> PhotoAutoUploadJob | None:
        if self._job.id == job_id:
            return self._job
        return None

    async def has_sent_auto_file(self, job_id: int, file_path: str) -> bool:
        return file_path in self._sent or file_path in self._claimed

    async def mark_auto_file_sent(self, job_id: int, file_path: str) -> None:
        self._sent.add(file_path)

    async def update_auto_job(self, job_id: int, **kwargs: object) -> None:
        # PhotoAutoUploadJob — Pydantic model; model_copy обновляет только переданные поля.
        self._job = self._job.model_copy(update={k: v for k, v in kwargs.items()})

    # Unused by service but expected by interface
    async def create_auto_job(self, job: PhotoAutoUploadJob) -> int:
        return self._job.id or 1

    async def delete_auto_job(self, job_id: int) -> None:
        pass


class _TrackingPublish:
    """Fake publish that records which paths were sent and simulates on_file_sent callback."""

    def __init__(self) -> None:
        self.sent_paths: list[str] = []

    async def send_now(self, *, file_paths: list[str], on_file_sent=None, **_kwargs: object) -> list[int]:
        for path in file_paths:
            self.sent_paths.append(path)
            if on_file_sent is not None:
                await on_file_sent(path, [len(self.sent_paths)])
        return list(range(len(file_paths)))


async def test_recurring_cycle_dedup_and_timing(tmp_path):
    """
    Интеграционный сценарий recurring-цикла (fake-clock, in-memory state):

    T0        : run_due → job due (last_run_at=None) → file1 отправлен, last_run_at=T0
    t0_plus_half : run_due → job НЕ due (не прошёл интервал) → 0 отправок
    t0_plus_n    : run_due → job due → file1 НЕ переотправлен (дедуп), file2 отправлен
    t0_plus_2n   : run_due → job due → новых файлов нет → 0 отправок, last_run_at сдвигается
    """
    interval = 60  # interval_minutes
    t0 = datetime(2025, 1, 1, 12, 0, 0, tzinfo=timezone.utc)

    # Создаём начальный job (last_run_at=None → due немедленно)
    job = PhotoAutoUploadJob(
        id=1,
        phone="+1234",
        target_dialog_id=-100,
        target_title=None,
        target_type=None,
        folder_path=str(tmp_path),
        send_mode=PhotoSendMode.SEPARATE,
        interval_minutes=interval,
        is_active=True,
        last_run_at=None,
        last_seen_marker=None,
    )

    bundle = _StatefulBundle(job)
    publish = _TrackingPublish()
    service = PhotoAutoUploadService(bundle, publish)  # type: ignore[arg-type]

    # Файл 1 существует с самого начала
    file1 = tmp_path / "img1.jpg"
    file1.write_bytes(b"\xff\xd8\xff")

    # _run_due_at: fake-clock замена run_due() — передаёт явный момент времени в _is_due.
    # run_due() строит now = datetime.now(utc) сам; мы воспроизводим его логику с нужным clock.
    async def _run_due_at(clock_now: datetime) -> int:
        """Запускает due-цикл с явным fake-clock вместо datetime.now(utc)."""
        jobs = await service._bundle.list_auto_jobs(active_only=True)
        due = [j for j in jobs if PhotoAutoUploadService._is_due(j, clock_now)]
        if not due:
            return 0
        processed = 0
        for j in due:
            await service.run_job(j.id or 0)
            processed += 1
        return processed

    # run_job пишет last_run_at = datetime.now(utc) через bundle.update_auto_job.
    # Подменяем update_auto_job чтобы он фиксировал clock_now, а не реальное время —
    # иначе _is_due в следующем шаге оценивал бы не fake-clock, а wall-clock.
    original_update = bundle.update_auto_job

    def _make_patched_update(clock_now: datetime):
        async def _patched_update(job_id: int, **kwargs: object) -> None:
            if "last_run_at" in kwargs and kwargs["last_run_at"] is not None:
                kwargs["last_run_at"] = clock_now
            await original_update(job_id, **kwargs)

        return _patched_update

    # Шаг 1: t0
    bundle.update_auto_job = _make_patched_update(t0)
    count1 = await _run_due_at(t0)
    assert count1 == 1, f"t0: ожидали 1 задание, получили {count1}"
    assert len(publish.sent_paths) == 1, f"t0: ожидали 1 файл отправленным, получили {publish.sent_paths}"
    assert str(file1) in publish.sent_paths
    assert bundle._job.last_run_at == t0, f"t0: last_run_at должен быть t0, не {bundle._job.last_run_at}"

    # Шаг 2: t0+interval/2 — НЕ due
    bundle.update_auto_job = _make_patched_update(t0 + timedelta(minutes=interval // 2))
    count2 = await _run_due_at(t0 + timedelta(minutes=interval // 2))
    assert count2 == 0, f"t0+interval/2: ожидали 0 (не due), получили {count2}"
    sent_after_step2 = len(publish.sent_paths)
    assert sent_after_step2 == 1, "t0+interval/2: новых отправок быть не должно"

    # Шаг 3: t0+interval — due снова, file2 — новый файл, file1 — НЕ переотправляется
    file2 = tmp_path / "img2.jpg"
    file2.write_bytes(b"\xff\xd8\xff\xe0")
    t1 = t0 + timedelta(minutes=interval)
    bundle.update_auto_job = _make_patched_update(t1)
    count3 = await _run_due_at(t1)
    assert count3 == 1, f"t0+interval: ожидали 1 задание, получили {count3}"
    sent_at_step3 = publish.sent_paths[sent_after_step2:]
    assert len(sent_at_step3) == 1, f"t0+interval: ожидали только 1 новый файл, получили {sent_at_step3}"
    assert str(file2) in sent_at_step3, f"t0+interval: file2 должен быть отправлен, не {sent_at_step3}"
    assert str(file1) not in sent_at_step3, "t0+interval: file1 не должен переотправляться (дедуп)"
    assert bundle._job.last_run_at == t1

    # Шаг 4: t0+2*interval — due, но новых файлов нет → 0 отправок, last_run_at обновляется
    t2 = t0 + timedelta(minutes=2 * interval)
    bundle.update_auto_job = _make_patched_update(t2)
    count4 = await _run_due_at(t2)
    assert count4 == 1, f"t0+2*interval: ожидали 1 задание (due), получили {count4}"
    sent_at_step4 = publish.sent_paths[sent_after_step2 + 1:]
    assert len(sent_at_step4) == 0, f"t0+2*interval: файлов для отправки нет, получили {sent_at_step4}"
    assert bundle._job.last_run_at == t2, "t0+2*interval: last_run_at должен сдвинуться до t2"
    assert len(publish.sent_paths) == 2, "Итого отправлено ровно 2 файла за все 4 шага"


# ---------------------------------------------------------------------------
# #2181: a pause the CLI confirmed ends the job's turn
# ---------------------------------------------------------------------------
# The real service, bundle and repository on a temporary SQLite file. The pause
# is `photo-loader auto-update --paused` — the CLI's own handler, on a
# connection of its own, as a CLI process has one. The publisher is a fake that
# answers at once but for the one upload a test holds open. Events order the
# steps; nothing sleeps, nothing reaches Telegram.


class _HeldPublisher:
    """Answers at once, but holds the upload of ``hold`` until ``release`` is set."""

    def __init__(self) -> None:
        self.begun: list[int] = []  # the jobs whose upload began, in that order
        self.hold: int | None = None
        self.started = asyncio.Event()
        self.release = asyncio.Event()

    async def send_now(
        self,
        *,
        ref: str,
        file_paths: list[str],
        on_file_sent: Callable[[str, list[int]], Awaitable[None]],
        **_kwargs: object,
    ) -> list[int]:
        job_id = int(ref.partition(":")[2])
        self.begun.append(job_id)
        if job_id == self.hold:
            self.started.set()
            await self.release.wait()
        for file_path in file_paths:
            await on_file_sent(file_path, [1])
        return [1] * len(file_paths)


@dataclass
class _AutoStand:
    db: Database
    db_path: str
    bundle: PhotoLoaderBundle
    worker: PhotoAutoUploadService
    publisher: _HeldPublisher
    paused_id: int
    earlier_id: int
    files: dict[str, Path]


@asynccontextmanager
async def _two_due_jobs(tmp_path: Path) -> AsyncIterator[_AutoStand]:
    """Two due jobs with a fresh file each. The tick lists the newest job first,
    so ``earlier_id`` is the one it uploads before ``paused_id``."""
    db = Database(str(tmp_path / "auto_jobs.db"))
    await db.initialize()
    try:
        bundle = PhotoLoaderBundle.from_database(db)
        publisher = _HeldPublisher()
        worker = PhotoAutoUploadService(bundle, publisher)  # type: ignore[arg-type]
        ids: dict[str, int] = {}
        files: dict[str, Path] = {}
        for name in ("paused", "earlier"):
            folder = tmp_path / name
            folder.mkdir()
            files[name] = folder / "photo.jpg"
            files[name].write_bytes(b"\xff\xd8\xff\xe0")
            ids[name] = await worker.create_job(
                PhotoAutoUploadJob(
                    phone="+79000000001",
                    target_dialog_id=1900000107,
                    folder_path=str(folder),
                    interval_minutes=60,
                )
            )
        yield _AutoStand(
            db, str(tmp_path / "auto_jobs.db"), bundle, worker, publisher, ids["paused"], ids["earlier"], files
        )
    finally:
        await db.close()


async def _pause_from_cli(stand: _AutoStand, job_id: int) -> None:
    """`photo-loader auto-update <id> --paused` as the CLI runs it: its handler
    on a connection of its own."""
    from tg_agent.cli.commands.photo_loader import auto_update_impl

    async def fake_init_db(_config_path: str) -> tuple[AppConfig, Database]:
        cli_db = Database(stand.db_path, session_encryption_secret=stand.db._session_encryption_secret)
        await cli_db.initialize()
        return AppConfig(), cli_db

    async def fake_init_pool(_config, _db, **_kwargs):
        pool = MagicMock()
        pool.disconnect_all = AsyncMock()
        return MagicMock(), pool

    with (
        patch("tg_agent.cli.commands.photo_loader.runtime.init_db", side_effect=fake_init_db),
        patch("tg_agent.cli.commands.photo_loader.runtime.init_pool", side_effect=fake_init_pool),
    ):
        await auto_update_impl("config.yaml", job_id=job_id, paused=True)


async def _job(stand: _AutoStand, job_id: int) -> PhotoAutoUploadJob:
    job = await stand.bundle.get_auto_job(job_id)
    assert job is not None
    return job


async def _tick_holding(stand: _AutoStand, job_id: int) -> asyncio.Task[int | list[PhotoAutoPreview]]:
    """Start a tick and wait until the upload of job ``job_id`` began; the tick
    stays inside that upload until ``publisher.release`` is set. A tick that
    ended before it reached the publisher says why."""
    stand.publisher.hold = job_id
    tick = asyncio.create_task(stand.worker.run_due())
    waiter = asyncio.create_task(stand.publisher.started.wait())
    done, _pending = await asyncio.wait({tick, waiter}, timeout=10, return_when=asyncio.FIRST_COMPLETED)
    waiter.cancel()
    if tick in done:
        tick.result()
    assert waiter in done, "the tick never reached the publisher"
    return tick


async def test_a_pause_confirmed_while_another_job_uploads_begins_no_new_upload(tmp_path, capsys):
    """#2181: the tick listed the job as due and is busy with another job's
    upload when the CLI confirms the pause. That is the end of its turn: the
    other upload finishes and no upload of the paused job begins — no send, no
    ledger row, no last-run stamp, and it is not among the jobs processed."""
    async with _two_due_jobs(tmp_path) as stand:
        tick = await _tick_holding(stand, stand.earlier_id)
        await _pause_from_cli(stand, stand.paused_id)

        assert f"Updated auto job #{stand.paused_id}" in capsys.readouterr().out
        assert not (await _job(stand, stand.paused_id)).is_active  # the pause is committed
        stand.publisher.release.set()
        assert await tick == 1

        assert stand.publisher.begun == [stand.earlier_id]
        paused = await _job(stand, stand.paused_id)
        assert (paused.last_run_at, paused.error) == (None, None)
        assert not await stand.bundle.has_sent_auto_file(stand.paused_id, str(stand.files["paused"]))


async def test_a_pause_confirmed_spares_the_jobs_folder(tmp_path, capsys):
    """The pause ends the job's turn before its folder is read: one paused with
    its folder gone is skipped — not failed on its row, and not a failed run."""
    async with _two_due_jobs(tmp_path) as stand:
        stand.files["paused"].unlink()
        stand.files["paused"].parent.rmdir()
        tick = await _tick_holding(stand, stand.earlier_id)
        await _pause_from_cli(stand, stand.paused_id)
        stand.publisher.release.set()

        assert await tick == 1
        assert stand.publisher.begun == [stand.earlier_id]
        paused = await _job(stand, stand.paused_id)
        assert (paused.last_run_at, paused.error) == (None, None)


async def test_a_pause_confirmed_before_the_claim_begins_no_upload(tmp_path, capsys, monkeypatch):
    """#2181: the pause lands after the job was reloaded for its run and before
    its files were claimed. The claim is where an upload begins, and it takes
    nothing of a job paused by then."""
    async with _two_due_jobs(tmp_path) as stand:
        read_folder = stand.worker._collect_new_files

        async def _read_folder_then_pause(job: PhotoAutoUploadJob) -> list[str]:
            files = await read_folder(job)
            await _pause_from_cli(stand, stand.paused_id)
            return files

        monkeypatch.setattr(stand.worker, "_collect_new_files", _read_folder_then_pause)

        assert await stand.worker.run_job(stand.paused_id) is None

        assert f"Updated auto job #{stand.paused_id}" in capsys.readouterr().out
        assert stand.publisher.begun == []
        paused = await _job(stand, stand.paused_id)
        assert (paused.last_run_at, paused.error) == (None, None)
        assert not await stand.bundle.has_sent_auto_file(stand.paused_id, str(stand.files["paused"]))


async def test_a_pause_confirmed_during_the_jobs_own_upload_changes_nothing(tmp_path, capsys):
    """The boundary of #2181: the job's files are claimed and its upload is in
    flight when the pause is confirmed. A confirmed pause is no cancel — the
    upload ends as it would have, and its file is recorded as sent."""
    async with _two_due_jobs(tmp_path) as stand:
        tick = await _tick_holding(stand, stand.paused_id)
        await _pause_from_cli(stand, stand.paused_id)
        stand.publisher.release.set()

        assert f"Updated auto job #{stand.paused_id}" in capsys.readouterr().out
        assert await tick == 2
        assert stand.publisher.begun == [stand.earlier_id, stand.paused_id]
        paused = await _job(stand, stand.paused_id)
        assert paused.last_run_at is not None
        rows = await stand.db.execute_fetchall(
            "SELECT sent_at FROM photo_auto_upload_files WHERE job_id = ?", (stand.paused_id,)
        )
        assert len(rows) == 1 and rows[0]["sent_at"] is not None


# ---------------------------------------------------------------------------
# #2367: a folder belongs to one job of an account and a dialog
# ---------------------------------------------------------------------------
# The real service, bundle and repository on a temporary SQLite file, with a
# publisher that records what went out: the setup command run twice on one
# folder — the issue's steps — and then the run due.


@asynccontextmanager
async def _one_folder_stand(tmp_path: Path) -> AsyncIterator[tuple[PhotoAutoUploadService, _TrackingPublish, Path]]:
    """The service over the real store; ``shots/`` holds one image."""
    folder = tmp_path / "shots"
    folder.mkdir()
    (folder / "photo.png").write_bytes(b"\x89PNG")
    db = Database(str(tmp_path / "auto_jobs.db"))
    await db.initialize()
    try:
        publisher = _TrackingPublish()
        worker = PhotoAutoUploadService(PhotoLoaderBundle.from_database(db), publisher)  # type: ignore[arg-type]
        yield worker, publisher, folder
    finally:
        await db.close()


def _saved_messages_job(folder: Path, **overrides: Any) -> PhotoAutoUploadJob:
    """The issue's request: ``folder`` to the account's Saved Messages."""
    fields: dict[str, Any] = dict(
        phone="+79000000001",
        target_dialog_id=1900000107,  # the account's own id: what `--target me` resolves to
        target_title="Saved Messages",
        target_type="saved",
        folder_path=str(folder),
        interval_minutes=5,
    )
    fields.update(overrides)
    return PhotoAutoUploadJob(**fields)


async def test_a_folder_registered_twice_posts_its_file_once(tmp_path):
    """#2367: `auto-create` run a second time on the folder added a second job,
    and the run due posted the folder's file once per job. The second job is
    refused, so the file goes out once."""
    async with _one_folder_stand(tmp_path) as (worker, publisher, folder):
        request = _saved_messages_job(folder)
        await worker.create_job(request)
        refusal = None
        try:
            # The re-run of the setup command: another interval, the same folder.
            await worker.create_job(request.model_copy(update={"interval_minutes": 60}))
        except ValueError as exc:
            refusal = str(exc)

        runs = await worker.run_due()
        assert publisher.sent_paths == [str(folder / "photo.png")]  # posted once, not once per job
        assert runs == 1
        assert refusal is not None and "already watches folder" in refusal


async def test_a_paused_job_still_owns_its_folder(tmp_path):
    """The twin is looked for among every job of the account and dialog, the
    paused ones too: resumed, it posts what the other job sent meanwhile — its
    own ledger knows none of it."""
    async with _one_folder_stand(tmp_path) as (worker, _publisher, folder):
        request = _saved_messages_job(folder)
        await worker.create_job(request)
        await worker.update_job(1, is_active=False)

        with pytest.raises(ValueError, match="Auto job #1 already watches folder"):
            await worker.create_job(request)


async def test_a_folder_in_another_case_posts_its_file_once(tmp_path):
    """#2367 (another spelling): the same folder typed in another case — one
    directory where the filesystem does not tell the two apart, a macOS
    volume among them — armed a second job, and the run due posted the
    folder's file once per job."""
    async with _one_folder_stand(tmp_path) as (worker, publisher, folder):
        await worker.create_job(_saved_messages_job(folder))
        refusal = None
        try:
            await worker.create_job(_saved_messages_job(_spelled(folder, "case"), interval_minutes=60))
        except ValueError as exc:
            refusal = str(exc)

        runs = await worker.run_due()
        assert publisher.sent_paths == [str(folder / "photo.png")]  # posted once, not once per job
        assert runs == 1
        assert refusal is not None and "already watches folder" in refusal


# ---------------------------------------------------------------------------
# #2376: an empty folder is no folder
# ---------------------------------------------------------------------------
# `Path("")` is the working directory, so an empty folder path passed
# `_validate_folder` and a job was armed on whatever the directory of the
# process that ran it holds. It is refused where the folder is checked:
# create_job, update_job (the `update_auto_upload` tool passes `""` through)
# and the turn of a job registered with it before this rule.

_BLANKS = ["", "  "]


@pytest.mark.parametrize("blank", _BLANKS, ids=["empty", "blank"])
async def test_create_job_refuses_an_empty_folder(service, bundle, tmp_path, monkeypatch, blank):
    """#2376: `auto-create --folder ""` reached the service as the command's
    working directory and was stored as the job's folder. Nothing is written."""
    monkeypatch.chdir(tmp_path)  # the empty path named this directory

    with pytest.raises(ValueError, match="Folder not given"):
        await service.create_job(_make_job(folder_path=blank, phone=_ACCOUNT, target_dialog_id=_DIALOG))

    bundle.create_auto_job.assert_not_awaited()


@pytest.mark.parametrize("blank", _BLANKS, ids=["empty", "blank"])
async def test_update_job_refuses_an_empty_folder(service, bundle, tmp_path, monkeypatch, blank):
    """#2376: `auto-update <id> --folder ""` — and the `update_auto_upload` tool
    with `folder_path=""` — moved the job onto the working directory the same
    way. It is refused and the job keeps its folder."""
    monkeypatch.chdir(tmp_path)
    bundle.get_auto_job.return_value = _job_on(tmp_path, id=2)

    with pytest.raises(ValueError, match="Folder not given"):
        await service.update_job(2, folder_path=blank)

    bundle.update_auto_job.assert_not_awaited()


@pytest.mark.parametrize("dry_run", [False, True], ids=["run", "dry-run"])
async def test_a_job_armed_on_the_empty_folder_uploads_nothing(tmp_path, monkeypatch, dry_run):
    """A job registered with the empty folder before this rule — the issue's
    `auto-create --folder ""` — read the working directory of whoever ran it.
    Its turn now fails with the reason on its row (a dry run only says it) and
    nothing of the directory is sent."""
    monkeypatch.chdir(tmp_path)  # a directory with an image at its top level
    (tmp_path / "photo.png").write_bytes(b"\x89PNG")
    async with _one_folder_stand(tmp_path) as (worker, publisher, _folder):
        # The row as the command wrote it before the rule: the working directory.
        job_id = await worker._bundle.create_auto_job(_saved_messages_job(tmp_path, folder_path=""))
        assert job_id == 1
        before = await worker._bundle.get_auto_job(job_id)

        with pytest.raises(ValueError, match="Folder not given"):
            if dry_run:
                await worker.run_job(job_id, dry_run=True)
            else:
                await worker.run_due()

        row = await worker._bundle.get_auto_job(job_id)
        assert row is not None
        if dry_run:
            # A preview writes nothing: the row reads as it did before.
            assert (row.error, row.last_run_at) == (before.error, before.last_run_at)
        else:
            assert "Folder not given" in (row.error or "")
            assert row.last_run_at is not None
        assert publisher.sent_paths == []


# ---------------------------------------------------------------------------
# #2355: a row nobody can parse
# ---------------------------------------------------------------------------
# `update_job` wrote `interval_minutes` with raw SQL, past the model, so
# `auto-update <id> --interval 0` stored what `PhotoAutoUploadJob` forbids
# (`Field(ge=1)`). Every later read rebuilt the model off that row and raised:
# `auto-list`, `run-due`, the repair (`auto-update`) and the removal
# (`auto-delete`) alike — the broken row blocked its own repair, and the
# auto-upload half of the due work stopped for every job while it existed.


@pytest.mark.parametrize("interval", [0, -1], ids=["zero", "negative"])
async def test_update_job_refuses_an_interval_the_model_forbids(service, bundle, tmp_path, interval):
    """#2355: `auto-update <id> --interval 0` was written as it came and left a
    row no command could read. It is refused before the write — as `auto-create`
    refuses it — and the job keeps its interval."""
    bundle.get_auto_job.return_value = _job_on(tmp_path, id=1, interval_minutes=60)

    with pytest.raises(ValueError, match="interval_minutes"):
        await service.update_job(1, interval_minutes=interval)

    bundle.update_auto_job.assert_not_awaited()


async def test_update_job_validates_the_job_it_would_write(service, bundle, tmp_path):
    """The new value is judged on the row as it would be, not on its own: an
    update that names another field writes what the model accepts."""
    bundle.get_auto_job.return_value = _job_on(tmp_path, id=1, interval_minutes=60)

    await service.update_job(1, interval_minutes=1, caption="shots")

    written = bundle.update_auto_job.await_args.kwargs
    assert (written["caption"], written["interval_minutes"]) == ("shots", 1)


# What a row stored at 0 says about itself, on one line.
_REASON = "interval_minutes: Input should be greater than or equal to 1"


async def _store_interval_zero(db: Database, job_id: int) -> None:
    """Store job ``job_id`` with the interval the model forbids. The row as
    ``auto-update --interval 0`` wrote it before #2355: a raw write past the
    model — the model refuses to build it, which is the whole point."""
    await db.execute_write("UPDATE photo_auto_upload_jobs SET interval_minutes = ? WHERE id = ?", (0, job_id))


@asynccontextmanager
async def _two_jobs_one_poisoned(
    tmp_path: Path,
) -> AsyncIterator[tuple[PhotoAutoUploadService, _TrackingPublish]]:
    """The real store with a healthy job and one stored with the forbidden
    interval — the issue's database, before any repair — and the publisher
    that records what went out."""
    folder, other = tmp_path / "shots", tmp_path / "other"
    for path in (folder, other):
        path.mkdir()
    db = Database(str(tmp_path / "auto_jobs.db"))
    await db.initialize()
    try:
        publisher = _TrackingPublish()
        worker = PhotoAutoUploadService(PhotoLoaderBundle.from_database(db), publisher)  # type: ignore[arg-type]
        await worker.create_job(_saved_messages_job(folder))
        await _store_interval_zero(db, 1)
        await worker.create_job(_saved_messages_job(other))
        yield worker, publisher
    finally:
        await db.close()


async def test_a_row_nobody_can_parse_is_listed_with_its_error(tmp_path, caplog):
    """#2355: `auto-list` answered the validation error and listed nothing. The
    healthy job is listed; the row that cannot be read is reported with the
    reason, and nothing is invented for it."""
    async with _two_jobs_one_poisoned(tmp_path) as (worker, _publisher):
        with caplog.at_level(logging.WARNING, logger="tg_agent.database.repositories.photo_loader"):
            jobs = await worker.list_jobs()

    assert [job.id for job in jobs] == [2]
    assert "job #1" in caplog.text and _REASON in caplog.text


async def test_a_row_nobody_can_parse_does_not_stop_the_other_jobs(tmp_path):
    """#2355: `run-due` ended with the validation error at its list read, so the
    auto-upload half of the due work stopped for every job. The healthy job
    runs; the run ends in a failure that names the row that could not be read."""
    async with _two_jobs_one_poisoned(tmp_path) as (worker, publisher):
        (tmp_path / "other" / "photo.png").write_bytes(b"\x89PNG")

        failure = None
        try:
            await worker.run_due()
        except ValueError as exc:
            failure = str(exc)

    assert publisher.sent_paths == [str(tmp_path / "other" / "photo.png")]  # the healthy job ran
    assert failure is not None and f"job #1: its row does not read ({_REASON})" in failure


async def test_a_row_nobody_can_parse_can_be_repaired_and_deleted(tmp_path):
    """#2355: the broken row blocked its own repair and its removal — both began
    with the read that raised. `update_job` puts a valid interval on it, and the
    row reads as any other afterwards; `delete_job` removes it."""
    async with _two_jobs_one_poisoned(tmp_path) as (worker, _publisher):
        with pytest.raises(ValueError, match="interval_minutes"):
            await worker.get_job(1)  # a read of that row alone still says what is wrong with it

        await worker.update_job(1, interval_minutes=60)  # the repair, as the issue runs it
        repaired = await worker.get_job(1)

        await worker.delete_job(1)
        assert [job.id for job in await worker.list_jobs()] == [2]

    assert repaired is not None and repaired.interval_minutes == 60


async def test_delete_job_removes_a_row_nobody_can_parse(tmp_path):
    """The removal does not need the parsed job: a row that cannot be read is
    deleted by its id, and a job that is not there is still not there."""
    async with _two_jobs_one_poisoned(tmp_path) as (worker, _publisher):
        await worker.delete_job(1)
        assert [job.id for job in await worker.list_jobs()] == [2]

        await worker.delete_job(1)  # nothing left: not an error
        assert [job.id for job in await worker.list_jobs()] == [2]
