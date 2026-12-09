from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
from unittest.mock import patch

import pytest

from tg_agent.database import Database
from tg_agent.database.repositories.task_journal import LEAVING, UNKNOWN, Journal, Step
from tg_agent.models import (
    PhotoBatch,
    PhotoBatchItem,
    PhotoBatchStatus,
    RuntimeSnapshot,
    TelegramCommand,
    TelegramCommandStatus,
)
from tg_agent.services.telegram_command_service import TelegramCommandService


@pytest.mark.anyio
async def test_telegram_commands_repository_round_trip(tmp_path):
    db = Database(str(tmp_path / "test.db"))
    await db.initialize()

    try:
        command = TelegramCommand(
            command_type="dialogs.refresh",
            payload={"phone": "+1234567890"},
            requested_by="web:test",
        )
        command_id = await db.repos.telegram_commands.create_command(command)

        stored = await db.repos.telegram_commands.get_command(command_id)

        assert stored is not None
        assert stored.command_type == "dialogs.refresh"
        assert stored.status == TelegramCommandStatus.PENDING
        assert stored.payload == {"phone": "+1234567890"}
        assert stored.requested_by == "web:test"
    finally:
        await db.close()


@pytest.mark.anyio
async def test_get_messages_collected_since(tmp_path):
    """Notification dry-run scans messages collected since a timestamp (audit #838/3)."""
    from tg_agent.models import Channel, Message

    db = Database(str(tmp_path / "test.db"))
    await db.initialize()
    try:
        await db.add_channel(Channel(channel_id=100, title="C"))
        await db.insert_message(
            Message(channel_id=100, message_id=1, text="продаю", date=datetime(2025, 1, 1, tzinfo=timezone.utc))
        )

        recent = await db.repos.messages.get_messages_collected_since("2000-01-01 00:00:00")
        assert [m.message_id for m in recent] == [1]

        assert await db.repos.messages.get_messages_collected_since("2999-01-01 00:00:00") == []
    finally:
        await db.close()


@pytest.mark.anyio
async def test_iter_messages_collected_since_pages_entire_window(tmp_path):
    """iter_messages_collected_since must yield EVERY message in the window across pages,
    so the dry-run total is uncapped (the live notification path has no LIMIT) — a single
    capped fetch would undercount when the window exceeds one page (#838/3 review)."""
    from tg_agent.models import Channel, Message

    db = Database(str(tmp_path / "test.db"))
    await db.initialize()
    try:
        await db.add_channel(Channel(channel_id=100, title="C"))
        # 12 messages, distinct dates so the keyset cursor advances deterministically.
        for i in range(1, 13):
            await db.insert_message(
                Message(
                    channel_id=100,
                    message_id=i,
                    text=f"msg {i}",
                    date=datetime(2025, 1, 1, 0, 0, i, tzinfo=timezone.utc),
                )
            )

        seen: list[int] = []
        # page_size=5 forces 3 pages (5 + 5 + 2) — exercises the keyset cursor.
        async for page in db.repos.messages.iter_messages_collected_since(
            "2000-01-01 00:00:00", page_size=5
        ):
            seen.extend(m.message_id for m in page)

        # Every message returned exactly once (no cap, no duplicate across page boundaries).
        assert sorted(seen) == list(range(1, 13))
        assert len(seen) == 12

        # Empty window yields nothing.
        empty = [p async for p in db.repos.messages.iter_messages_collected_since("2999-01-01 00:00:00")]
        assert empty == []
    finally:
        await db.close()


@pytest.mark.anyio
async def test_notified_messages_filter_and_record(tmp_path):
    """notified_messages ledger: filter_unnotified + idempotent record (audit #838/1)."""
    db = Database(str(tmp_path / "test.db"))
    await db.initialize()
    try:
        repo = db.repos.notified_messages
        assert await repo.filter_unnotified(1, 100, [1, 2, 3]) == {1, 2, 3}

        await repo.record(1, 100, [1, 2])
        assert await repo.filter_unnotified(1, 100, [1, 2, 3]) == {3}

        # Different query id is an independent ledger.
        assert await repo.filter_unnotified(2, 100, [1, 2, 3]) == {1, 2, 3}

        # record is idempotent (INSERT OR IGNORE on the composite PK).
        await repo.record(1, 100, [1, 2])
        assert await repo.filter_unnotified(1, 100, [1, 2, 3]) == {3}

        assert await repo.filter_unnotified(1, 100, []) == set()

        # has_any: True only for channels with at least one recorded row (gates the
        # backlog rescan so an empty ledger never replays history — #850 review).
        assert await repo.has_any([100]) is True
        assert await repo.has_any([999]) is False
        assert await repo.has_any([999, 100]) is True
        assert await repo.has_any([]) is False
    finally:
        await db.close()


@pytest.mark.anyio
async def test_notified_messages_unrecord_releases_reservation(tmp_path):
    """unrecord removes a reservation (#2199): the row is written before the
    send, so a refused send must return it — otherwise the quiet pass never
    retries the alert (#2025)."""
    db = Database(str(tmp_path / "test.db"))
    await db.initialize()
    try:
        repo = db.repos.notified_messages
        await repo.record(1, 100, [1, 2])
        assert await repo.filter_unnotified(1, 100, [1, 2, 3]) == {3}

        await repo.unrecord(1, 100, [1])
        assert await repo.filter_unnotified(1, 100, [1, 2, 3]) == {1, 3}

        # Removing absent rows and an empty list are no-ops.
        await repo.unrecord(1, 100, [1])
        await repo.unrecord(1, 100, [])
        assert await repo.filter_unnotified(1, 100, [1, 2, 3]) == {1, 3}
    finally:
        await db.close()


@pytest.mark.anyio
async def test_notified_messages_confirm_and_release_unconfirmed(tmp_path):
    """#2209 (2b): a delivered send stamps the reservation confirmed; worker-start
    recovery releases reservations without a confirmed send — the crashed alert is
    redelivered (the duplicate risk the owner accepted) — and leaves confirmed
    rows alone."""
    db = Database(str(tmp_path / "test.db"))
    await db.initialize()
    try:
        repo = db.repos.notified_messages
        await repo.record(1, 100, [1, 2])  # the crash junction: reserved, never sent
        await repo.record(1, 100, [3])  # sent and confirmed
        await repo.record(1, 100, [4, 5])  # a two-message alert, confirmed in one stamp
        await repo.confirm(1, 100, [3])
        await repo.confirm(1, 100, [4, 5])
        await repo.confirm(1, 100, [99])  # confirming an absent row is a no-op
        await repo.confirm(1, 100, [])  # an empty list is a no-op

        # Until release, the crashed reservation blocks the retry like any row:
        # a send still in flight must not be raced by another pass.
        assert await repo.filter_unnotified(1, 100, [1, 2, 3, 4, 5]) == set()

        # confirm stamps only unconfirmed rows: re-stamping keeps the first stamp.
        await db.execute_write(
            "UPDATE notified_messages SET confirmed_at = '2000-01-01 00:00:00' WHERE message_id = 3"
        )
        await repo.confirm(1, 100, [3])
        cursor = await db.execute("SELECT confirmed_at FROM notified_messages WHERE message_id = 3")
        row = await cursor.fetchone()
        assert row is not None and row["confirmed_at"] == "2000-01-01 00:00:00"

        assert await repo.release_unconfirmed() == 2
        # Released: the matches are eligible for the rescan again; the confirmed
        # rows survive as the delivery records they are.
        assert await repo.filter_unnotified(1, 100, [1, 2]) == {1, 2}
        assert await repo.filter_unnotified(1, 100, [3, 4, 5]) == set()
        assert await repo.release_unconfirmed() == 0
    finally:
        await db.close()


@pytest.mark.anyio
async def test_update_command_terminal_preserves_prior_result_payload(tmp_path):
    """A terminal update without a fresh result_payload must keep earlier
    diagnostics (e.g. flood-wait context) instead of wiping them (audit #835/15)."""
    db = Database(str(tmp_path / "test.db"))
    await db.initialize()
    try:
        cmd_id = await db.repos.telegram_commands.create_command(
            TelegramCommand(command_type="dialogs.refresh", payload={"phone": "+7"})
        )
        diagnostics = {"operation": "resolve", "phone": "+7", "next_available_at_utc": "2026-06-15T10:00:00+00:00"}
        await db.repos.telegram_commands.update_command(
            cmd_id,
            status=TelegramCommandStatus.PENDING,
            result_payload=diagnostics,
        )

        # Terminal FAILED with no fresh result_payload — prior must survive.
        await db.repos.telegram_commands.update_command(
            cmd_id,
            status=TelegramCommandStatus.FAILED,
            error="boom",
        )

        stored = await db.repos.telegram_commands.get_command(cmd_id)
        assert stored is not None
        assert stored.status == TelegramCommandStatus.FAILED
        assert stored.error == "boom"
        assert stored.result_payload == diagnostics
    finally:
        await db.close()


@pytest.mark.anyio
async def test_claim_next_command_rolls_back_on_error(tmp_path):
    """If an exception happens mid-claim, the DB must not stay locked."""
    db = Database(str(tmp_path / "test.db"))
    await db.initialize()

    try:
        await db.repos.telegram_commands.create_command(
            TelegramCommand(
                command_type="dialogs.refresh",
                payload={"phone": "+1"},
                requested_by="test",
            )
        )

        repo = db.repos.telegram_commands
        # claim_next_command writes inside db.transaction(), i.e. on the write
        # connection (db._db) — not the repo's read proxy (#760). Patch the write conn.
        assert db._db is not None
        write_conn = db._db
        original_execute = write_conn.execute
        call_count = {"n": 0}

        async def boom(sql, *args, **kwargs):
            call_count["n"] += 1
            # Fail after BEGIN IMMEDIATE but before UPDATE
            if call_count["n"] == 2:
                raise RuntimeError("simulated fetch failure")
            return await original_execute(sql, *args, **kwargs)

        with patch.object(write_conn, "execute", side_effect=boom):
            with pytest.raises(RuntimeError, match="simulated"):
                await repo.claim_next_command()

        # After rollback, next claim must work — no "database is locked".
        claimed = await repo.claim_next_command()
        assert claimed is not None
        assert claimed.status == TelegramCommandStatus.RUNNING
    finally:
        await db.close()


@pytest.mark.anyio
async def test_claim_next_command_recovers_from_stale_transaction(tmp_path):
    db = Database(str(tmp_path / "test.db"))
    await db.initialize()

    try:
        await db.repos.telegram_commands.create_command(
            TelegramCommand(
                command_type="dialogs.refresh",
                payload={"phone": "+1"},
                requested_by="test",
            )
        )

        assert db.db is not None
        await db.db.execute("BEGIN")

        claimed = await db.repos.telegram_commands.claim_next_command()
        assert claimed is not None
        assert claimed.status == TelegramCommandStatus.RUNNING
    finally:
        await db.close()


@pytest.mark.anyio
async def test_claim_next_command_skips_future_run_after(tmp_path):
    db = Database(str(tmp_path / "test.db"))
    await db.initialize()

    try:
        future_id = await db.repos.telegram_commands.create_command(
            TelegramCommand(
                command_type="dialogs.react",
                payload={"phone": "+1", "message_id": 1},
                requested_by="test",
                run_after=datetime.now(timezone.utc) + timedelta(minutes=5),
            )
        )
        due_id = await db.repos.telegram_commands.create_command(
            TelegramCommand(
                command_type="dialogs.react",
                payload={"phone": "+1", "message_id": 2},
                requested_by="test",
            )
        )

        claimed = await db.repos.telegram_commands.claim_next_command()

        assert claimed is not None
        assert claimed.id == due_id
        future = await db.repos.telegram_commands.get_command(future_id)
        assert future is not None
        assert future.status == TelegramCommandStatus.PENDING
        assert future.run_after is not None
    finally:
        await db.close()


@pytest.mark.anyio
async def test_command_service_queues_distinct_reactions_and_deduplicates_exact_payload(tmp_path):
    db = Database(str(tmp_path / "test.db"))
    await db.initialize()

    try:
        service = TelegramCommandService(db)
        ids = []
        for message_id in range(10):
            ids.append(
                await service.enqueue(
                    "dialogs.react",
                    payload={
                        "phone": "+1",
                        "chat_id": "5832576119",
                        "message_id": message_id,
                        "emoji": "👍",
                    },
                    requested_by="test",
                )
            )
        duplicate_id = await service.enqueue(
            "dialogs.react",
            payload={
                "phone": "+1",
                "chat_id": "5832576119",
                "message_id": 3,
                "emoji": "👍",
            },
            requested_by="test",
        )

        assert len(set(ids)) == 10
        assert duplicate_id == ids[3]
    finally:
        await db.close()


@pytest.mark.anyio
async def test_command_service_lists_and_summarizes_with_filters(tmp_path):
    db = Database(str(tmp_path / "test.db"))
    await db.initialize()

    try:
        service = TelegramCommandService(db)
        react_id = await service.enqueue(
            "dialogs.react",
            payload={"phone": "+1", "chat_id": "5832576119", "message_id": 1, "emoji": "👍"},
            requested_by="test",
        )
        await service.enqueue(
            "dialogs.react",
            payload={"phone": "+2", "chat_id": "5832576119", "message_id": 2, "emoji": "🔥"},
            requested_by="test",
        )
        send_id = await service.enqueue(
            "dialogs.send_message",
            payload={"phone": "+1", "recipient": "@chat", "text": "hello"},
            requested_by="test",
        )
        await db.repos.telegram_commands.update_command(
            send_id,
            status=TelegramCommandStatus.SUCCEEDED,
            payload={"phone": "+1", "recipient": "@chat", "text": "hello"},
            result_payload={"phone": "+1"},
        )
        await db.repos.telegram_commands.update_command(
            react_id,
            status=TelegramCommandStatus.PENDING,
            payload={"phone": "+1", "chat_id": "5832576119", "message_id": 1, "emoji": "👍"},
            result_payload={"state": "waiting_flood_wait"},
            run_after=datetime.now(timezone.utc) + timedelta(minutes=1),
        )

        phone_commands = await service.list(phone="+1", limit=10)
        react_summary = await service.summary(command_type="dialogs.react")
        state_summary = await service.result_state_summary(command_type="dialogs.react")

        assert {item.command_type for item in phone_commands} == {"dialogs.react", "dialogs.send_message"}
        assert react_summary[TelegramCommandStatus.PENDING] == 2
        assert react_summary[TelegramCommandStatus.SUCCEEDED] == 0
        assert state_summary["waiting_flood_wait"] == 1
    finally:
        await db.close()


@pytest.mark.anyio
async def test_cancel_command_only_cancels_pending(tmp_path):
    """Issue #621: reaction tasks (PENDING `dialogs.react` rows) must be
    cancellable. RUNNING ones must be left alone — their Telegram API call
    is already in flight."""
    db = Database(str(tmp_path / "test.db"))
    await db.initialize()

    try:
        pending_id = await db.repos.telegram_commands.create_command(
            TelegramCommand(
                command_type="dialogs.react",
                payload={"phone": "+1", "message_id": 1, "emoji": "👍"},
                requested_by="test",
            )
        )
        running_id = await db.repos.telegram_commands.create_command(
            TelegramCommand(
                command_type="dialogs.react",
                payload={"phone": "+1", "message_id": 2, "emoji": "👍"},
                requested_by="test",
            )
        )
        # Promote the second row to RUNNING directly so we have one of each.
        await db.repos.telegram_commands.update_command(
            running_id, status=TelegramCommandStatus.RUNNING
        )

        ok = await db.repos.telegram_commands.cancel_command(pending_id)
        assert ok is True
        cancelled = await db.repos.telegram_commands.get_command(pending_id)
        assert cancelled is not None
        assert cancelled.status == TelegramCommandStatus.CANCELLED
        assert cancelled.finished_at is not None

        ok_running = await db.repos.telegram_commands.cancel_command(running_id)
        assert ok_running is False
        still_running = await db.repos.telegram_commands.get_command(running_id)
        assert still_running is not None
        assert still_running.status == TelegramCommandStatus.RUNNING
    finally:
        await db.close()


@pytest.mark.anyio
async def test_cancel_pending_commands_filters_by_type_and_phone(tmp_path):
    """Issue #621: bulk-cancel must respect command_type and phone filters."""
    db = Database(str(tmp_path / "test.db"))
    await db.initialize()

    try:
        for message_id in range(3):
            await db.repos.telegram_commands.create_command(
                TelegramCommand(
                    command_type="dialogs.react",
                    payload={"phone": "+1", "message_id": message_id, "emoji": "👍"},
                    requested_by="test",
                )
            )
        other_phone_id = await db.repos.telegram_commands.create_command(
            TelegramCommand(
                command_type="dialogs.react",
                payload={"phone": "+2", "message_id": 99, "emoji": "👍"},
                requested_by="test",
            )
        )
        other_type_id = await db.repos.telegram_commands.create_command(
            TelegramCommand(
                command_type="dialogs.send_message",
                payload={"phone": "+1", "recipient": "@chat", "text": "hi"},
                requested_by="test",
            )
        )

        cancelled = await db.repos.telegram_commands.cancel_pending_commands(
            command_type="dialogs.react", phone="+1"
        )
        assert cancelled == 3

        # +2 reaction and +1 send_message must be untouched.
        other_phone = await db.repos.telegram_commands.get_command(other_phone_id)
        other_type = await db.repos.telegram_commands.get_command(other_type_id)
        assert other_phone is not None and other_phone.status == TelegramCommandStatus.PENDING
        assert other_type is not None and other_type.status == TelegramCommandStatus.PENDING
    finally:
        await db.close()


@pytest.mark.anyio
async def test_cancel_pending_commands_unfiltered_skips_running(tmp_path):
    db = Database(str(tmp_path / "test.db"))
    await db.initialize()

    try:
        pending_id = await db.repos.telegram_commands.create_command(
            TelegramCommand(
                command_type="dialogs.react",
                payload={"phone": "+1", "message_id": 1, "emoji": "👍"},
                requested_by="test",
            )
        )
        running_id = await db.repos.telegram_commands.create_command(
            TelegramCommand(
                command_type="dialogs.react",
                payload={"phone": "+1", "message_id": 2, "emoji": "👍"},
                requested_by="test",
            )
        )
        await db.repos.telegram_commands.update_command(
            running_id, status=TelegramCommandStatus.RUNNING
        )

        cancelled = await db.repos.telegram_commands.cancel_pending_commands()
        assert cancelled == 1
        pending_check = await db.repos.telegram_commands.get_command(pending_id)
        assert pending_check is not None
        assert pending_check.status == TelegramCommandStatus.CANCELLED
        running_check = await db.repos.telegram_commands.get_command(running_id)
        assert running_check is not None
        assert running_check.status == TelegramCommandStatus.RUNNING
    finally:
        await db.close()


# ---------------------------------------------------------------------------
# Claim races, recovery, and run_after gating (#1030, epic #1024 tier-1).
#
# These guard the thin spots a single dispatcher worker shares with any peer:
# the claim transaction must hand a PENDING row to exactly one caller, a worker
# crash must not strand RUNNING rows, and run_after must gate by wall-clock.
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_concurrent_claim_hands_command_to_exactly_one_worker(tmp_path):
    """Two workers racing on one PENDING row: exactly one wins (#1030).

    ``claim_next_command`` runs SELECT+UPDATE inside ``db.transaction()`` under
    the connection-wide write lock (#569). Even with five concurrent claims,
    only one transitions the single row PENDING → RUNNING; the rest see it gone
    and return None. A regression that drops the lock or splits the
    select-then-update would let two workers run the same Telegram command.

    Scope: web and worker share one connection in one process (#569), so this
    races coroutines on that shared connection — it proves the select-then-update
    stays atomic under the write lock, not cross-process SQLite isolation (which
    the architecture does not rely on).
    """
    db = Database(str(tmp_path / "test.db"))
    await db.initialize()

    try:
        command_id = await db.repos.telegram_commands.create_command(
            TelegramCommand(
                command_type="dialogs.react",
                payload={"phone": "+1", "message_id": 1, "emoji": "👍"},
                requested_by="test",
            )
        )

        results = await asyncio.gather(
            *[db.repos.telegram_commands.claim_next_command() for _ in range(5)]
        )

        claimed = [cmd for cmd in results if cmd is not None]
        assert len(claimed) == 1, f"expected exactly one winner, got {len(claimed)}"
        assert claimed[0].id == command_id
        assert claimed[0].status == TelegramCommandStatus.RUNNING

        stored = await db.repos.telegram_commands.get_command(command_id)
        assert stored is not None
        assert stored.status == TelegramCommandStatus.RUNNING
        # No second claim possible — the queue is now empty.
        assert await db.repos.telegram_commands.claim_next_command() is None
    finally:
        await db.close()


@pytest.mark.anyio
async def test_concurrent_claim_two_commands_two_workers_no_overlap(tmp_path):
    """Two PENDING rows, four racing claims: each row goes to a distinct worker.

    Guards against a claim that re-reads the same lowest-id row twice before the
    UPDATE lands — every claimed command id must be unique.
    """
    db = Database(str(tmp_path / "test.db"))
    await db.initialize()

    try:
        first = await db.repos.telegram_commands.create_command(
            TelegramCommand(command_type="dialogs.react", payload={"phone": "+1"}, requested_by="t")
        )
        second = await db.repos.telegram_commands.create_command(
            TelegramCommand(command_type="dialogs.react", payload={"phone": "+2"}, requested_by="t")
        )

        results = await asyncio.gather(
            *[db.repos.telegram_commands.claim_next_command() for _ in range(4)]
        )
        claimed_ids = sorted(cmd.id for cmd in results if cmd is not None and cmd.id is not None)

        assert claimed_ids == [first, second]
        assert len(claimed_ids) == len(set(claimed_ids)), "a command was claimed twice"
    finally:
        await db.close()


@pytest.mark.anyio
async def test_claim_and_cancel_race_never_leaves_command_in_two_states(tmp_path):
    """claim ↔ cancel on the same PENDING row resolve to one outcome (#1030).

    Either cancel wins (CANCELLED, claim returns None) or claim wins (RUNNING,
    cancel returns False). The row must never end up RUNNING *and* reported
    cancelled, which would let a cancelled command still fire a Telegram call.
    """
    db = Database(str(tmp_path / "test.db"))
    await db.initialize()

    try:
        command_id = await db.repos.telegram_commands.create_command(
            TelegramCommand(command_type="dialogs.react", payload={"phone": "+1"}, requested_by="t")
        )

        claimed, cancelled = await asyncio.gather(
            db.repos.telegram_commands.claim_next_command(),
            db.repos.telegram_commands.cancel_command(command_id),
        )
        final = await db.repos.telegram_commands.get_command(command_id)
        assert final is not None

        claim_won = claimed is not None
        # Exactly one side took effect — never both, never neither.
        assert claim_won != cancelled, (
            f"claim_won={claim_won} cancelled={cancelled} — both or neither acted"
        )
        if claim_won:
            assert final.status == TelegramCommandStatus.RUNNING
            assert claimed.id == command_id
        else:
            assert final.status == TelegramCommandStatus.CANCELLED
    finally:
        await db.close()


@pytest.mark.anyio
async def test_reset_running_on_startup_requeues_orphaned_commands(tmp_path):
    """A worker crash leaves rows RUNNING; startup must requeue them (#1030).

    ``claim_next_command`` only picks PENDING rows, so a RUNNING row left behind
    by a killed worker would stay claimed forever. ``reset_running_on_startup``
    flips RUNNING → PENDING and clears started_at so the command is eligible and
    its retry shows a fresh run timestamp. PENDING / terminal rows are untouched.
    """
    db = Database(str(tmp_path / "test.db"))
    await db.initialize()

    try:
        repo = db.repos.telegram_commands
        # Orphaned RUNNING (claimed, then "crash" before finishing).
        orphan_id = await repo.create_command(
            TelegramCommand(command_type="dialogs.react", payload={"phone": "+1"}, requested_by="t")
        )
        claimed = await repo.claim_next_command()
        assert claimed is not None and claimed.id == orphan_id
        assert claimed.status == TelegramCommandStatus.RUNNING
        assert claimed.started_at is not None

        # An untouched PENDING row and a terminal SUCCEEDED row must survive intact.
        pending_id = await repo.create_command(
            TelegramCommand(command_type="dialogs.react", payload={"phone": "+2"}, requested_by="t")
        )
        done_id = await repo.create_command(
            TelegramCommand(command_type="dialogs.react", payload={"phone": "+3"}, requested_by="t")
        )
        await repo.update_command(done_id, status=TelegramCommandStatus.SUCCEEDED)

        reset_count = await repo.reset_running_on_startup()
        assert reset_count == 1, "only the single RUNNING row should be requeued"

        recovered = await repo.get_command(orphan_id)
        assert recovered is not None
        assert recovered.status == TelegramCommandStatus.PENDING
        assert recovered.started_at is None, "started_at must reset so retry shows fresh run"

        pending = await repo.get_command(pending_id)
        assert pending is not None and pending.status == TelegramCommandStatus.PENDING
        done = await repo.get_command(done_id)
        assert done is not None and done.status == TelegramCommandStatus.SUCCEEDED

        # The recovered command is claimable again — recovery actually worked.
        reclaimed = await repo.claim_next_command()
        assert reclaimed is not None and reclaimed.id == orphan_id
    finally:
        await db.close()


@pytest.mark.anyio
async def test_reset_running_on_startup_fails_a_once_only_command_that_may_have_left(tmp_path):
    """#2067: a worker stopped between a send and its result leaves the command RUNNING.
    Requeued, the next worker sent the same text a second time — or created the channel a
    second time. A once-only command is failed here instead and says why; any other
    command is requeued as before.

    On the step journal (#2141) the row says which it is: these runs marked the step
    where their request left, and the worker died before the answer."""
    db = Database(str(tmp_path / "test.db"))
    await db.initialize()

    try:
        repo = db.repos.telegram_commands
        once_only = ("dialogs.send", "dialogs.forward_messages", "dialogs.create_channel")
        running: dict[str, int] = {}
        for command_type in (*once_only, "dialogs.react"):
            running[command_type] = await repo.create_command(
                TelegramCommand(command_type=command_type, payload={"phone": "+1"}, requested_by="t")
            )
            claimed = await repo.claim_next_command()
            assert claimed is not None and claimed.id == running[command_type]
            if command_type in once_only:
                await repo.write_journal(running[command_type], Journal({"send": Step(LEAVING)}))

        # A run of the same type that stopped before its request left: an empty
        # journal — there is nothing to fail, it runs again and happens once.
        nothing_left = await repo.create_command(
            TelegramCommand(command_type="dialogs.send", payload={"phone": "+2"}, requested_by="t")
        )
        assert (await repo.claim_next_command()) is not None

        assert await repo.reset_running_on_startup() == 5

        for command_type in once_only:
            settled = await repo.get_command(running[command_type])
            assert settled is not None and settled.status == TelegramCommandStatus.FAILED
            assert settled.error is not None and "not run again" in settled.error
            assert settled.result_payload is not None
            assert settled.result_payload["state"] == "interrupted"
            assert await repo.task_journal(running[command_type]) is not None  # the record of what left
        requeued = await repo.get_command(running["dialogs.react"])
        assert requeued is not None and requeued.status == TelegramCommandStatus.PENDING
        owed = await repo.get_command(nothing_left)
        assert owed is not None and owed.status == TelegramCommandStatus.PENDING
        # Nothing is left for the next worker to send but the reaction and the owed send.
        reclaimed = await repo.claim_next_command()
        assert reclaimed is not None and reclaimed.id == running["dialogs.react"]
        reclaimed = await repo.claim_next_command()
        assert reclaimed is not None and reclaimed.id == nothing_left
        assert await repo.claim_next_command() is None
    finally:
        await db.close()


@pytest.mark.anyio
async def test_cancel_of_a_pending_send_now_cancels_the_item_it_owns(tmp_path):
    """A pending photo.send_now can hold a live item while it waits for another
    run's (the RetryLater of 2211). The cancel drops the command's journal —
    and must take the item with it, in the same transaction, or the due tick
    sends the rest after the operator cancelled the command (the review of
    2211). The ids of what went out stay on the item row."""
    db = Database(str(tmp_path / "test.db"))
    await db.initialize()

    try:
        commands = db.repos.telegram_commands
        command_id = await commands.create_command(
            TelegramCommand(command_type="photo.send_now", payload={"phone": "+1"}, requested_by="t")
        )
        loader = db.repos.photo_loader
        batch_id = await loader.create_batch(PhotoBatch(phone="+1", target_dialog_id=-100))
        item_id = await loader.create_item(
            PhotoBatchItem(
                batch_id=batch_id, phone="+1", target_dialog_id=-100,
                file_paths=["/a.jpg", "/b.jpg", "/c.jpg"], status=PhotoBatchStatus.RUNNING,
                telegram_message_ids=[100, 200],
            ),
            command_id=command_id,
        )
        await commands.update_command(command_id, status=TelegramCommandStatus.PENDING)

        assert await commands.cancel_command(command_id) is True
        assert await commands.task_journal(command_id) is None

        item = await loader.get_item(item_id)
        assert item is not None and item.status is PhotoBatchStatus.CANCELLED
        assert item.telegram_message_ids == [100, 200]  # what went out stays named
        assert await loader.task_journal(item_id) is None  # the cancelled item carries no journal
        batch = await loader.get_batch(batch_id)
        assert batch is not None and batch.status is PhotoBatchStatus.CANCELLED  # no phantom running batch

        # A failed item the ref names is not this call's to cancel: its record
        # of what got no answer survives the command's cancel (the review of 2211).
        failed_command = await commands.create_command(
            TelegramCommand(command_type="photo.send_now", payload={"phone": "+3"}, requested_by="t")
        )
        failed_item_id = await loader.create_item(
            PhotoBatchItem(
                batch_id=batch_id, phone="+3", target_dialog_id=-100,
                file_paths=["/x.jpg"], status=PhotoBatchStatus.PENDING,
            ),
            command_id=failed_command,
        )
        await loader.write_journal(failed_item_id, Journal({"x.jpg": Step(UNKNOWN, note="TimeoutError")}))
        await loader.update_item(failed_item_id, status=PhotoBatchStatus.FAILED, error="boom")
        await commands.update_command(failed_command, status=TelegramCommandStatus.PENDING)

        assert await commands.cancel_command(failed_command) is True
        failed_item = await loader.get_item(failed_item_id)
        assert failed_item is not None and failed_item.status is PhotoBatchStatus.FAILED
        left = await loader.task_journal(failed_item_id)
        assert left is not None and left.unsettled() == ["x.jpg"]  # what left without an answer stays named

        # The item ref of a dialogs.send journal is none: its cancel cancels nothing else.
        other = await commands.create_command(
            TelegramCommand(command_type="dialogs.send", payload={"phone": "+2"}, requested_by="t")
        )
        assert await commands.claim_next_command() is not None
        await commands.write_journal(other, Journal({"send": Step(LEAVING)}))
        await commands.update_command(other, status=TelegramCommandStatus.PENDING)
        assert await commands.cancel_command(other) is True
        assert await commands.task_journal(other) is None
    finally:
        await db.close()


@pytest.mark.anyio
async def test_bulk_cancel_of_pending_send_now_commands_cancels_their_items(tmp_path):
    """``clear-pending`` over photo.send_now commands takes the items they own
    with them, the same as the single cancel."""
    db = Database(str(tmp_path / "test.db"))
    await db.initialize()

    try:
        commands = db.repos.telegram_commands
        loader = db.repos.photo_loader
        ids: list[int] = []
        batch_ids: list[int] = []
        for phone in ("+1", "+2"):
            command_id = await commands.create_command(
                TelegramCommand(command_type="photo.send_now", payload={"phone": phone}, requested_by="t")
            )
            batch_id = await loader.create_batch(PhotoBatch(phone=phone, target_dialog_id=-100))
            await loader.create_item(
                PhotoBatchItem(
                    batch_id=batch_id, phone=phone, target_dialog_id=-100,
                    file_paths=["/a.jpg"], status=PhotoBatchStatus.PENDING,
                ),
                command_id=command_id,
            )
            ids.append(command_id)
            batch_ids.append(batch_id)

        assert await commands.cancel_pending_commands(command_type="photo.send_now") == 2

        items = await loader.list_items()
        assert [item.status for item in items] == [PhotoBatchStatus.CANCELLED, PhotoBatchStatus.CANCELLED]
        first_id, second_id = items[0].id, items[1].id
        assert first_id is not None and second_id is not None
        assert await loader.task_journal(first_id) is None
        assert await loader.task_journal(second_id) is None
        for command_id in ids:
            assert await commands.task_journal(command_id) is None
        for batch_id in batch_ids:  # no phantom running batches after the cascade
            batch = await loader.get_batch(batch_id)
            assert batch is not None and batch.status is PhotoBatchStatus.CANCELLED
    finally:
        await db.close()


@pytest.mark.anyio
async def test_claim_next_command_picks_due_run_after(tmp_path):
    """A run_after in the past is due and gets claimed (#1030).

    Complements ``test_claim_next_command_skips_future_run_after``: that proves
    the future row is *skipped*; this proves a past row is *picked*, so a delayed
    retry actually resumes once its run_after passes.
    """
    db = Database(str(tmp_path / "test.db"))
    await db.initialize()

    try:
        due_id = await db.repos.telegram_commands.create_command(
            TelegramCommand(
                command_type="dialogs.react",
                payload={"phone": "+1", "message_id": 1},
                requested_by="test",
                run_after=datetime.now(timezone.utc) - timedelta(minutes=5),
            )
        )

        claimed = await db.repos.telegram_commands.claim_next_command()
        assert claimed is not None
        assert claimed.id == due_id
        assert claimed.status == TelegramCommandStatus.RUNNING
    finally:
        await db.close()


@pytest.mark.anyio
async def test_claim_next_command_runs_a_due_retry_before_newer_commands(tmp_path):
    """#2082: a command whose run_after has passed is the oldest ready row. Newer
    commands must not push it back — with ``COALESCE(run_after, '')`` leading the
    sort, a never-deferred row went first and a stream of arrivals kept a due
    retry waiting without bound."""
    db = Database(str(tmp_path / "test.db"))
    await db.initialize()

    try:
        repo = db.repos.telegram_commands
        due_id = await repo.create_command(
            TelegramCommand(
                command_type="dialogs.send",
                payload={"phone": "+1"},
                run_after=datetime.now(timezone.utc) - timedelta(seconds=1),
            )
        )
        for _ in range(5):
            await repo.create_command(
                TelegramCommand(command_type="dialogs.send", payload={"phone": "+1"})
            )

        claimed = await repo.claim_next_command()

        assert claimed is not None
        assert claimed.id == due_id
    finally:
        await db.close()


@pytest.mark.anyio
async def test_runtime_snapshots_repository_upsert_and_get(tmp_path):
    db = Database(str(tmp_path / "test.db"))
    await db.initialize()

    try:
        snapshot = RuntimeSnapshot(
            snapshot_type="worker_heartbeat",
            scope="global",
            payload={"status": "alive"},
            updated_at=datetime.now(timezone.utc),
        )
        await db.repos.runtime_snapshots.upsert_snapshot(snapshot)

        stored = await db.repos.runtime_snapshots.get_snapshot("worker_heartbeat", "global")

        assert stored is not None
        assert stored.snapshot_type == "worker_heartbeat"
        assert stored.scope == "global"
        assert stored.payload == {"status": "alive"}
    finally:
        await db.close()


@pytest.mark.anyio
async def test_runtime_snapshots_repository_handles_non_primitive_payload(tmp_path):
    """Regression for #473 tail: payload with datetime/bytes must round-trip
    via safe_json_dumps without raising TypeError.
    """
    db = Database(str(tmp_path / "test.db"))
    await db.initialize()

    try:
        snap_dt = datetime(2026, 4, 27, 12, 0, 0, tzinfo=timezone.utc)
        snapshot = RuntimeSnapshot(
            snapshot_type="exotic_payload",
            scope="global",
            payload={"published_at": snap_dt, "blob": b"\xde\xad\xbe\xef"},
        )
        await db.repos.runtime_snapshots.upsert_snapshot(snapshot)

        stored = await db.repos.runtime_snapshots.get_snapshot("exotic_payload", "global")
        assert stored is not None
        assert stored.payload["published_at"] == "2026-04-27T12:00:00+00:00"
        assert stored.payload["blob"] == "deadbeef"
    finally:
        await db.close()


@pytest.mark.anyio
async def test_runtime_snapshots_repository_delete_snapshot(tmp_path):
    """dialogs_history snapshots hold private message text and are expired by a
    short TTL at the web layer (cycle-review #1299 round 2); delete_snapshot is
    how the expired row actually leaves the DB instead of lingering forever."""
    db = Database(str(tmp_path / "test.db"))
    await db.initialize()

    try:
        snapshot = RuntimeSnapshot(
            snapshot_type="dialogs_history",
            scope="dialogs_history:+1:1:0",
            payload={"messages": [{"text": "private"}]},
        )
        await db.repos.runtime_snapshots.upsert_snapshot(snapshot)
        assert await db.repos.runtime_snapshots.get_snapshot("dialogs_history", "dialogs_history:+1:1:0") is not None

        await db.repos.runtime_snapshots.delete_snapshot("dialogs_history", "dialogs_history:+1:1:0")

        assert await db.repos.runtime_snapshots.get_snapshot("dialogs_history", "dialogs_history:+1:1:0") is None
    finally:
        await db.close()


@pytest.mark.anyio
async def test_runtime_snapshots_repository_delete_snapshot_missing_is_noop(tmp_path):
    """Deleting a scope that was never written must not raise."""
    db = Database(str(tmp_path / "test.db"))
    await db.initialize()

    try:
        await db.repos.runtime_snapshots.delete_snapshot("dialogs_history", "does_not_exist")
    finally:
        await db.close()


@pytest.mark.anyio
async def test_runtime_snapshots_repository_prune_expired_sweeps_orphans(tmp_path):
    """A dialogs_history scope nobody ever revisits (so delete_snapshot's
    read-triggered cleanup never fires for it) must still eventually leave the DB —
    prune_expired is the proactive sweep for exactly that orphan case
    (cycle-review #1299 round 3)."""
    db = Database(str(tmp_path / "test.db"))
    await db.initialize()

    try:
        stale = RuntimeSnapshot(
            snapshot_type="dialogs_history",
            scope="dialogs_history:+1:1:0",
            payload={"messages": [{"text": "old private message"}]},
            updated_at=datetime.now(timezone.utc) - timedelta(seconds=600),
        )
        fresh = RuntimeSnapshot(
            snapshot_type="dialogs_history",
            scope="dialogs_history:+1:2:0",
            payload={"messages": [{"text": "recent private message"}]},
            updated_at=datetime.now(timezone.utc) - timedelta(seconds=10),
        )
        other_type = RuntimeSnapshot(
            snapshot_type="dialogs_participants",
            scope="dialogs_participants:+1:1",
            payload={"participants": []},
            updated_at=datetime.now(timezone.utc) - timedelta(seconds=600),
        )
        for snap in (stale, fresh, other_type):
            await db.repos.runtime_snapshots.upsert_snapshot(snap)

        deleted = await db.repos.runtime_snapshots.prune_expired("dialogs_history", older_than_seconds=300)

        assert deleted == 1
        assert await db.repos.runtime_snapshots.get_snapshot("dialogs_history", "dialogs_history:+1:1:0") is None
        # Fresh dialogs_history row survives — it's within the TTL.
        assert await db.repos.runtime_snapshots.get_snapshot("dialogs_history", "dialogs_history:+1:2:0") is not None
        # A different snapshot_type is never touched, however old.
        assert (
            await db.repos.runtime_snapshots.get_snapshot("dialogs_participants", "dialogs_participants:+1:1")
            is not None
        )
    finally:
        await db.close()
