import os
import subprocess
import sys
from datetime import datetime, timedelta, timezone

import pytest

from tg_agent.database.repositories import photo_loader
from tg_agent.models import PhotoAutoUploadJob, PhotoBatch, PhotoBatchItem, PhotoBatchStatus
from tg_agent.utils.process_identity import process_start_identity


@pytest.mark.anyio
async def test_create_and_get_batch(db):
    repo = db.repos.photo_loader
    batch = PhotoBatch(phone="+123", target_dialog_id=100, target_title="Chat", target_type="channel")
    batch_id = await repo.create_batch(batch)
    assert batch_id > 0
    fetched = await repo.get_batch(batch_id)
    assert fetched is not None
    assert fetched.phone == "+123"
    assert fetched.target_dialog_id == 100


@pytest.mark.anyio
async def test_get_batch_not_found(db):
    assert await db.repos.photo_loader.get_batch(99999) is None


@pytest.mark.anyio
async def test_list_batches(db):
    repo = db.repos.photo_loader
    await repo.create_batch(PhotoBatch(phone="+1", target_dialog_id=1))
    await repo.create_batch(PhotoBatch(phone="+2", target_dialog_id=2))
    assert len(await repo.list_batches()) == 2


@pytest.mark.anyio
async def test_update_batch_status(db):
    repo = db.repos.photo_loader
    bid = await repo.create_batch(PhotoBatch(phone="+1", target_dialog_id=1))
    await repo.update_batch(bid, status=PhotoBatchStatus.COMPLETED, error="ok")
    b = await repo.get_batch(bid)
    assert b.status == PhotoBatchStatus.COMPLETED
    assert b.error == "ok"


@pytest.mark.anyio
async def test_update_batch_no_changes(db):
    repo = db.repos.photo_loader
    bid = await repo.create_batch(PhotoBatch(phone="+1", target_dialog_id=1))
    await repo.update_batch(bid)
    b = await repo.get_batch(bid)
    assert b.status == PhotoBatchStatus.PENDING


@pytest.mark.anyio
async def test_update_batch_last_run_at(db):
    repo = db.repos.photo_loader
    bid = await repo.create_batch(PhotoBatch(phone="+1", target_dialog_id=1))
    now = datetime.now(timezone.utc)
    await repo.update_batch(bid, last_run_at=now)
    b = await repo.get_batch(bid)
    assert b.last_run_at is not None


@pytest.mark.anyio
async def test_create_and_get_item(db):
    repo = db.repos.photo_loader
    bid = await repo.create_batch(PhotoBatch(phone="+1", target_dialog_id=1))
    item = PhotoBatchItem(
        batch_id=bid, phone="+1", target_dialog_id=1,
        file_paths=["/tmp/a.jpg", "/tmp/b.jpg"],
    )
    item_id = await repo.create_item(item)
    assert item_id > 0
    fetched = await repo.get_item(item_id)
    assert fetched is not None
    assert fetched.file_paths == ["/tmp/a.jpg", "/tmp/b.jpg"]
    assert fetched.batch_id == bid


@pytest.mark.anyio
async def test_list_items(db):
    repo = db.repos.photo_loader
    bid = await repo.create_batch(PhotoBatch(phone="+1", target_dialog_id=1))
    for i in range(3):
        await repo.create_item(PhotoBatchItem(
            batch_id=bid, phone="+1", target_dialog_id=1,
            file_paths=[f"/tmp/{i}.jpg"],
        ))
    items = await repo.list_items()
    assert len(items) == 3


@pytest.mark.anyio
async def test_list_items_for_batch(db):
    repo = db.repos.photo_loader
    b1 = await repo.create_batch(PhotoBatch(phone="+1", target_dialog_id=1))
    b2 = await repo.create_batch(PhotoBatch(phone="+2", target_dialog_id=2))
    await repo.create_item(PhotoBatchItem(batch_id=b1, phone="+1", target_dialog_id=1, file_paths=["/a"]))
    await repo.create_item(PhotoBatchItem(batch_id=b1, phone="+1", target_dialog_id=1, file_paths=["/b"]))
    await repo.create_item(PhotoBatchItem(batch_id=b2, phone="+2", target_dialog_id=2, file_paths=["/c"]))
    assert len(await repo.list_items_for_batch(b1)) == 2
    assert len(await repo.list_items_for_batch(b1, limit=1)) == 1
    assert len(await repo.list_items_for_batch(b2)) == 1


@pytest.mark.anyio
async def test_count_items_by_batch_status(db):
    repo = db.repos.photo_loader
    batch_id = await repo.create_batch(PhotoBatch(phone="+1", target_dialog_id=1))
    await repo.create_item(
        PhotoBatchItem(
            batch_id=batch_id,
            phone="+1",
            target_dialog_id=1,
            file_paths=["/a"],
            status=PhotoBatchStatus.COMPLETED,
        )
    )
    await repo.create_item(
        PhotoBatchItem(
            batch_id=batch_id,
            phone="+1",
            target_dialog_id=1,
            file_paths=["/b"],
            status=PhotoBatchStatus.PENDING,
        )
    )
    await repo.create_item(
        PhotoBatchItem(
            batch_id=batch_id,
            phone="+1",
            target_dialog_id=1,
            file_paths=["/c"],
            status=PhotoBatchStatus.PENDING,
        )
    )

    counts = await repo.count_items_by_batch_status(batch_id)

    assert counts == {
        PhotoBatchStatus.COMPLETED: 1,
        PhotoBatchStatus.PENDING: 2,
    }


@pytest.mark.anyio
async def test_count_due_items_respects_schedule_and_item_filter(db):
    repo = db.repos.photo_loader
    now = datetime.now(timezone.utc)
    batch_id = await repo.create_batch(PhotoBatch(phone="+1", target_dialog_id=1))
    due_id = await repo.create_item(
        PhotoBatchItem(
            batch_id=batch_id,
            phone="+1",
            target_dialog_id=1,
            file_paths=["/due"],
            schedule_at=now - timedelta(minutes=1),
            status=PhotoBatchStatus.PENDING,
        )
    )
    future_id = await repo.create_item(
        PhotoBatchItem(
            batch_id=batch_id,
            phone="+1",
            target_dialog_id=1,
            file_paths=["/future"],
            schedule_at=now + timedelta(minutes=1),
            status=PhotoBatchStatus.PENDING,
        )
    )
    await repo.create_item(
        PhotoBatchItem(
            batch_id=batch_id,
            phone="+1",
            target_dialog_id=1,
            file_paths=["/done"],
            status=PhotoBatchStatus.COMPLETED,
        )
    )

    assert await repo.count_due_items(now) == 1
    assert await repo.count_due_items(now, item_id=due_id) == 1
    assert await repo.count_due_items(now, item_id=future_id) == 0


@pytest.mark.anyio
async def test_update_item_status(db):
    repo = db.repos.photo_loader
    bid = await repo.create_batch(PhotoBatch(phone="+1", target_dialog_id=1))
    iid = await repo.create_item(PhotoBatchItem(batch_id=bid, phone="+1", target_dialog_id=1, file_paths=["/a"]))
    await repo.update_item(iid, status=PhotoBatchStatus.COMPLETED, telegram_message_ids=[10, 20])
    item = await repo.get_item(iid)
    assert item.status == PhotoBatchStatus.COMPLETED
    assert item.telegram_message_ids == [10, 20]


@pytest.mark.anyio
async def test_update_item_no_changes(db):
    repo = db.repos.photo_loader
    bid = await repo.create_batch(PhotoBatch(phone="+1", target_dialog_id=1))
    iid = await repo.create_item(PhotoBatchItem(batch_id=bid, phone="+1", target_dialog_id=1, file_paths=["/a"]))
    await repo.update_item(iid)
    item = await repo.get_item(iid)
    assert item.status == PhotoBatchStatus.PENDING


@pytest.mark.anyio
async def test_cancel_item(db):
    repo = db.repos.photo_loader
    bid = await repo.create_batch(PhotoBatch(phone="+1", target_dialog_id=1))
    iid = await repo.create_item(PhotoBatchItem(batch_id=bid, phone="+1", target_dialog_id=1, file_paths=["/a"]))
    assert await repo.cancel_item(iid) is True
    item = await repo.get_item(iid)
    assert item.status == PhotoBatchStatus.CANCELLED


@pytest.mark.anyio
async def test_cancel_item_keeps_the_error_unless_asked_to_clear_it(db):
    """The reason on a scheduled row can name photos that are already out
    (#2077): a cancel clears it only when the caller says so (#2076)."""
    repo = db.repos.photo_loader
    bid = await repo.create_batch(PhotoBatch(phone="+1", target_dialog_id=1))
    iid = await repo.create_item(PhotoBatchItem(batch_id=bid, phone="+1", target_dialog_id=1, file_paths=["/a"]))
    await repo.update_item(iid, error="message ids [901] are live")
    assert await repo.cancel_item(iid) is True
    assert (await repo.get_item(iid)).error == "message ids [901] are live"

    iid = await repo.create_item(PhotoBatchItem(batch_id=bid, phone="+1", target_dialog_id=1, file_paths=["/a"]))
    await repo.update_item(iid, error="retry the cancel")
    assert await repo.cancel_item(iid, clear_error=True) is True
    assert (await repo.get_item(iid)).error is None


@pytest.mark.anyio
async def test_cancel_held_item(db):
    repo = db.repos.photo_loader
    bid = await repo.create_batch(PhotoBatch(phone="+1", target_dialog_id=1, status=PhotoBatchStatus.HELD))
    iid = await repo.create_item(
        PhotoBatchItem(
            batch_id=bid,
            phone="+1",
            target_dialog_id=1,
            file_paths=["/a"],
            status=PhotoBatchStatus.HELD,
        )
    )
    assert await repo.cancel_item(iid) is True
    item = await repo.get_item(iid)
    assert item.status == PhotoBatchStatus.CANCELLED


@pytest.mark.anyio
async def test_cancel_item_already_completed(db):
    repo = db.repos.photo_loader
    bid = await repo.create_batch(PhotoBatch(phone="+1", target_dialog_id=1))
    iid = await repo.create_item(PhotoBatchItem(batch_id=bid, phone="+1", target_dialog_id=1, file_paths=["/a"]))
    await repo.update_item(iid, status=PhotoBatchStatus.COMPLETED)
    assert await repo.cancel_item(iid) is False


@pytest.mark.anyio
async def test_claim_next_due_item(db):
    repo = db.repos.photo_loader
    bid = await repo.create_batch(PhotoBatch(phone="+1", target_dialog_id=1))
    iid = await repo.create_item(PhotoBatchItem(
        batch_id=bid, phone="+1", target_dialog_id=1, file_paths=["/a"],
        status=PhotoBatchStatus.PENDING,
    ))
    now = datetime.now(timezone.utc)
    claimed = await repo.claim_next_due_item(now)
    assert claimed is not None
    assert claimed.id == iid
    assert claimed.status == PhotoBatchStatus.RUNNING


@pytest.mark.anyio
async def test_publish_batch_makes_held_item_claimable(db):
    repo = db.repos.photo_loader
    bid = await repo.create_batch(PhotoBatch(phone="+1", target_dialog_id=1, status=PhotoBatchStatus.HELD))
    iid = await repo.create_item(
        PhotoBatchItem(
            batch_id=bid,
            phone="+1",
            target_dialog_id=1,
            file_paths=["/a"],
            status=PhotoBatchStatus.HELD,
        )
    )
    now = datetime.now(timezone.utc)

    assert await repo.claim_next_due_item(now) is None
    assert await repo.publish_batch(bid) == 1

    claimed = await repo.claim_next_due_item(now)
    assert claimed is not None
    assert claimed.id == iid
    assert claimed.status == PhotoBatchStatus.RUNNING
    batch = await repo.get_batch(bid)
    assert batch.status == PhotoBatchStatus.PENDING


@pytest.mark.anyio
async def test_claim_next_due_item_none(db):
    repo = db.repos.photo_loader
    now = datetime.now(timezone.utc)
    assert await repo.claim_next_due_item(now) is None


@pytest.mark.anyio
async def test_requeue_running_items_on_startup(db):
    repo = db.repos.photo_loader
    bid = await repo.create_batch(PhotoBatch(phone="+1", target_dialog_id=1))
    iid = await repo.create_item(PhotoBatchItem(
        batch_id=bid, phone="+1", target_dialog_id=1, file_paths=["/a"],
        status=PhotoBatchStatus.PENDING,
    ))
    await repo.update_item(iid, status=PhotoBatchStatus.RUNNING)
    # A terminal row of an old version carries no holder either; the requeue
    # reads only RUNNING rows and leaves it alone.
    done = await repo.create_item(PhotoBatchItem(
        batch_id=bid, phone="+1", target_dialog_id=1, file_paths=["/b"],
        status=PhotoBatchStatus.COMPLETED,
    ))
    now = datetime.now(timezone.utc)
    count = await repo.requeue_running_items_on_startup(now)
    assert count == 1
    item = await repo.get_item(iid)
    assert item.status == PhotoBatchStatus.PENDING
    assert (await repo.get_item(done)).status == PhotoBatchStatus.COMPLETED


@pytest.mark.anyio
async def test_the_claim_of_an_item_names_its_holder(db):
    """#2125: taking a due item records the pid and the start identity of the
    process that takes it — what the worker's start reads to tell a live manual
    `run-due` from a dead one. An ad-hoc item created already RUNNING (a
    `photo-loader send`) records it too; an item that only waits does not — it
    is nobody's to hold."""
    repo = db.repos.photo_loader
    bid = await repo.create_batch(PhotoBatch(phone="+1", target_dialog_id=1))
    iid = await repo.create_item(PhotoBatchItem(
        batch_id=bid, phone="+1", target_dialog_id=1, file_paths=["/a"],
        status=PhotoBatchStatus.PENDING,
    ))

    await repo.claim_next_due_item(datetime.now(timezone.utc))

    sending = await repo.create_item(PhotoBatchItem(
        batch_id=bid, phone="+1", target_dialog_id=1, file_paths=["/b"],
        status=PhotoBatchStatus.RUNNING,
    ))
    waiting = await repo.create_item(PhotoBatchItem(
        batch_id=bid, phone="+1", target_dialog_id=1, file_paths=["/c"],
        status=PhotoBatchStatus.PENDING,
    ))
    holders = {
        row["id"]: (row["claim_pid"], row["claim_start_identity"])
        for row in await db.execute_fetchall(
            "SELECT id, claim_pid, claim_start_identity FROM photo_batch_items", ()
        )
    }
    assert holders[iid] == (os.getpid(), process_start_identity(os.getpid()))
    assert holders[sending] == (os.getpid(), process_start_identity(os.getpid()))
    assert holders[waiting] == (None, None)


@pytest.mark.anyio
async def test_the_worker_start_requeues_only_the_items_of_a_gone_process(db):
    """#2125: the worker's start returns a RUNNING item to PENDING only when the
    process sending it is gone. A live manual `run-due` keeps its item; a pid
    reused by a process started later, and a RUNNING row nobody vouches for (one
    from before the holder was recorded), are due again."""
    repo = db.repos.photo_loader
    bid = await repo.create_batch(PhotoBatch(phone="+1", target_dialog_id=1))

    async def _pending_item(path: str) -> int:
        return await repo.create_item(PhotoBatchItem(
            batch_id=bid, phone="+1", target_dialog_id=1, file_paths=[path],
            status=PhotoBatchStatus.PENDING,
        ))

    async def _holder(item_id: int, pid: int | None, started: str | None) -> None:
        await db.execute_write(
            "UPDATE photo_batch_items SET claim_pid = ?, claim_start_identity = ? WHERE id = ?",
            (pid, started, item_id),
        )

    live = await _pending_item("/live.jpg")
    reused = await _pending_item("/reused.jpg")
    other = await _pending_item("/other.jpg")
    legacy = await _pending_item("/legacy.jpg")
    now = datetime.now(timezone.utc)
    await repo.claim_next_due_item(now, item_id=live)  # this process is sending it
    await repo.claim_next_due_item(now, item_id=reused)
    await repo.update_item(other, status=PhotoBatchStatus.RUNNING)  # running, holder unknown

    child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"])
    try:
        started = process_start_identity(child.pid)
        assert started is not None  # a live process has one to show
        await repo.claim_next_due_item(now, item_id=legacy)
        await _holder(legacy, child.pid, started)  # held by a live process of another run
        await _holder(reused, os.getpid(), "Fri Nov 20 21:58:19 2026")  # the pid was reused
        assert await repo.requeue_running_items_on_startup(now) == 2  # the holderless row and the reused pid's row
        assert (await repo.get_item(live)).status is PhotoBatchStatus.RUNNING
        assert (await repo.get_item(other)).status is PhotoBatchStatus.PENDING
        assert (await repo.get_item(reused)).status is PhotoBatchStatus.PENDING
        assert (await repo.get_item(legacy)).status is PhotoBatchStatus.RUNNING
    finally:
        child.kill()
        child.wait(timeout=10)

    assert await repo.requeue_running_items_on_startup(now) == 1  # the gone process's item is due again
    assert (await repo.get_item(legacy)).status is PhotoBatchStatus.PENDING


@pytest.mark.anyio
async def test_an_item_claim_is_due_again_where_nothing_can_name_the_process(db, monkeypatch):
    """A platform without `ps` is no crash: the claim names no holder, and the
    worker's start requeues it like a row from before the holder was recorded."""

    def _no_ps(pid: int) -> str | None:
        raise FileNotFoundError("ps")

    monkeypatch.setattr(photo_loader, "process_start_identity", _no_ps)
    repo = db.repos.photo_loader
    bid = await repo.create_batch(PhotoBatch(phone="+1", target_dialog_id=1))
    await repo.create_item(PhotoBatchItem(
        batch_id=bid, phone="+1", target_dialog_id=1, file_paths=["/a"],
        status=PhotoBatchStatus.PENDING,
    ))

    assert await repo.claim_next_due_item(datetime.now(timezone.utc)) is not None
    assert await repo.requeue_running_items_on_startup(datetime.now(timezone.utc)) == 1


@pytest.mark.anyio
async def test_create_and_get_auto_job(db):
    repo = db.repos.photo_loader
    job = PhotoAutoUploadJob(phone="+1", target_dialog_id=100, folder_path="/tmp/photos", interval_minutes=30)
    job_id = await repo.create_auto_job(job)
    assert job_id > 0
    fetched = await repo.get_auto_job(job_id)
    assert fetched is not None
    assert fetched.folder_path == "/tmp/photos"
    assert fetched.interval_minutes == 30


@pytest.mark.anyio
async def test_update_auto_job(db):
    repo = db.repos.photo_loader
    job = PhotoAutoUploadJob(
        phone="+1", target_dialog_id=100, folder_path="/tmp/photos", interval_minutes=60
    )
    job_id = await repo.create_auto_job(job)
    await repo.update_auto_job(job_id, folder_path="/tmp/new", interval_minutes=60, is_active=False)
    updated = await repo.get_auto_job(job_id)
    assert updated.folder_path == "/tmp/new"
    assert updated.interval_minutes == 60
    assert updated.is_active is False


@pytest.mark.anyio
async def test_list_auto_jobs(db):
    repo = db.repos.photo_loader
    for i in range(3):
        await repo.create_auto_job(PhotoAutoUploadJob(
            phone=f"+{i}", target_dialog_id=100 + i, interval_minutes=60,
            folder_path=f"/tmp/p{i}", is_active=(i < 2),
        ))
    assert len(await repo.list_auto_jobs()) == 3
    assert len(await repo.list_auto_jobs(active_only=True)) == 2


@pytest.mark.anyio
async def test_delete_auto_job(db):
    repo = db.repos.photo_loader
    job_id = await repo.create_auto_job(
        PhotoAutoUploadJob(phone="+1", target_dialog_id=100, folder_path="/tmp/p", interval_minutes=60)
    )
    await repo.delete_auto_job(job_id)
    assert await repo.get_auto_job(job_id) is None


@pytest.mark.anyio
async def test_auto_file_sent_tracking(db):
    repo = db.repos.photo_loader
    job_id = await repo.create_auto_job(
        PhotoAutoUploadJob(phone="+1", target_dialog_id=100, folder_path="/tmp/p", interval_minutes=60)
    )
    assert await repo.has_sent_auto_file(job_id, "/tmp/img.jpg") is False
    await repo.mark_auto_file_sent(job_id, "/tmp/img.jpg")
    assert await repo.has_sent_auto_file(job_id, "/tmp/img.jpg") is True


@pytest.mark.anyio
async def test_auto_file_is_taken_before_it_is_sent(db):
    """#2046: a claim is a ledger row without a stamp. It keeps a second run
    from sending the file, and a run gives back only what it did not send."""
    repo = db.repos.photo_loader
    job_id = await repo.create_auto_job(
        PhotoAutoUploadJob(phone="+1", target_dialog_id=100, folder_path="/tmp/p", interval_minutes=60)
    )

    async def stamped(file_path: str) -> bool:
        rows = await db.execute_fetchall(
            "SELECT sent_at FROM photo_auto_upload_files WHERE job_id = ? AND file_path = ?",
            (job_id, file_path),
        )
        return bool(rows) and rows[0]["sent_at"] is not None

    # Taken by the first run; the second run gets only what is free.
    assert await repo.claim_auto_files(job_id, ["/tmp/a.jpg", "/tmp/b.jpg"]) == ["/tmp/a.jpg", "/tmp/b.jpg"]
    assert await repo.claim_auto_files(job_id, ["/tmp/a.jpg", "/tmp/c.jpg"]) == ["/tmp/c.jpg"]
    assert await repo.claim_auto_files(job_id, []) == []
    assert [await stamped(path) for path in ("/tmp/a.jpg", "/tmp/b.jpg", "/tmp/c.jpg")] == [False, False, False]

    # What a run did not send is free again; what it did is kept — a release
    # naming a sent file takes nothing.
    await repo.mark_auto_file_sent(job_id, "/tmp/a.jpg")
    assert await stamped("/tmp/a.jpg") is True
    await repo.release_auto_files(job_id, ["/tmp/a.jpg", "/tmp/b.jpg"])
    assert await repo.has_sent_auto_file(job_id, "/tmp/a.jpg") is True
    assert await repo.has_sent_auto_file(job_id, "/tmp/b.jpg") is False
    assert await repo.release_auto_files(job_id, []) is None

    # A stamp marks a taken file as out, and makes a row for a file without one.
    await repo.mark_auto_file_sent(job_id, "/tmp/c.jpg")
    await repo.mark_auto_file_sent(job_id, "/tmp/d.jpg")
    assert [await stamped(path) for path in ("/tmp/c.jpg", "/tmp/d.jpg")] == [True, True]

    # A claim of a live process stays through the worker's start (#2114); one of a
    # process that is gone is freed; the sent are not.
    await repo.claim_auto_files(job_id, ["/tmp/e.jpg"])
    assert await repo.release_abandoned_auto_files() == 0
    await _held_by(db, "/tmp/e.jpg", os.getpid(), "Fri Nov 20 21:58:19 2026", job_id)
    assert await repo.release_abandoned_auto_files() == 1
    rows = await db.execute_fetchall(
        "SELECT file_path FROM photo_auto_upload_files WHERE job_id = ? ORDER BY file_path", (job_id,)
    )
    assert [row["file_path"] for row in rows] == ["/tmp/a.jpg", "/tmp/c.jpg", "/tmp/d.jpg"]


@pytest.mark.anyio
async def test_a_paused_job_claims_nothing(db):
    """#2181: a claim is where an upload begins, and it takes nothing of a job
    that is paused by then; one that is active again claims as before."""
    repo = db.repos.photo_loader
    job_id = await repo.create_auto_job(
        PhotoAutoUploadJob(phone="+1", target_dialog_id=100, folder_path="/tmp/p", interval_minutes=60)
    )
    await repo.update_auto_job(job_id, is_active=False)

    assert await repo.claim_auto_files(job_id, ["/tmp/a.jpg"]) == []
    assert await repo.has_sent_auto_file(job_id, "/tmp/a.jpg") is False

    await repo.update_auto_job(job_id, is_active=True)
    assert await repo.claim_auto_files(job_id, ["/tmp/a.jpg"]) == ["/tmp/a.jpg"]


async def _held_by(db, file_path: str, pid: int | None, started: str | None, job_id: int) -> None:
    """The claim of ``file_path`` was made by the process ``pid`` started at ``started``."""
    await db.execute_write(
        "UPDATE photo_auto_upload_files SET claim_pid = ?, claim_start_identity = ? "
        "WHERE job_id = ? AND file_path = ?",
        (pid, started, job_id, file_path),
    )


async def _ledger_files(db, job_id: int) -> list[str]:
    rows = await db.execute_fetchall(
        "SELECT file_path FROM photo_auto_upload_files WHERE job_id = ? ORDER BY file_path", (job_id,)
    )
    return [row["file_path"] for row in rows]


@pytest.mark.anyio
async def test_the_worker_start_frees_only_the_claims_of_a_gone_process(db):
    """#2046, #2114: the worker's start frees what a process that is gone claimed
    and leaves the claim of a live one — a manual `run-due` under the daemon's
    restart. A claim nobody vouches for (a row from before the holder was
    recorded) and a pid taken by a process started at another time are gone too;
    what went out stays sent, whoever sent it."""
    repo = db.repos.photo_loader
    job_id = await repo.create_auto_job(
        PhotoAutoUploadJob(phone="+1", target_dialog_id=100, folder_path="/tmp/p", interval_minutes=60)
    )
    mine, other = "/tmp/mine.jpg", "/tmp/other.jpg"
    reused, legacy = "/tmp/reused.jpg", "/tmp/legacy.jpg"
    old_sent, sent_by_other = "/tmp/old-sent.jpg", "/tmp/sent-by-other.jpg"
    await repo.claim_auto_files(job_id, [mine, other, reused, legacy, sent_by_other])
    await repo.mark_auto_file_sent(job_id, old_sent)  # sent before the holder was recorded

    child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"])
    try:
        started = process_start_identity(child.pid)
        assert started is not None  # a live process has one to show
        await _held_by(db, other, child.pid, started, job_id)
        await _held_by(db, sent_by_other, child.pid, started, job_id)
        await _held_by(db, reused, os.getpid(), "Fri Nov 20 21:58:19 2026", job_id)
        await _held_by(db, legacy, None, None, job_id)
        await repo.mark_auto_file_sent(job_id, sent_by_other)

        assert await repo.release_abandoned_auto_files() == 2  # the reused pid and the vouchless row
        assert await _ledger_files(db, job_id) == [mine, old_sent, other, sent_by_other]
    finally:
        child.kill()
        child.wait(timeout=10)

    assert await repo.release_abandoned_auto_files() == 1
    assert await _ledger_files(db, job_id) == [mine, old_sent, sent_by_other]


@pytest.mark.anyio
async def test_a_claim_is_still_taken_where_nothing_can_name_the_process(db, monkeypatch):
    """A platform without `ps` is no crash: the claim names no holder, and the
    worker's start frees it like a row from before the holder was recorded."""

    def _no_ps(pid: int) -> str | None:
        raise FileNotFoundError("ps")

    monkeypatch.setattr(photo_loader, "process_start_identity", _no_ps)
    repo = db.repos.photo_loader
    job_id = await repo.create_auto_job(
        PhotoAutoUploadJob(phone="+1", target_dialog_id=100, folder_path="/tmp/p", interval_minutes=60)
    )

    assert await repo.claim_auto_files(job_id, ["/tmp/a.jpg"]) == ["/tmp/a.jpg"]
    assert await repo.has_sent_auto_file(job_id, "/tmp/a.jpg") is True
    assert await repo.release_abandoned_auto_files() == 1
