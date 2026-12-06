from __future__ import annotations

import asyncio
import logging
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from tg_agent.database.repositories.accounts import AccountSessionDecryptError
from tg_agent.runtime.worker import _publish_snapshots, _publish_worker_down_snapshot, _run_worker_async
from tg_agent.services.notification_target_service import NotificationTargetStatus


def _make_container(**overrides):
    container = MagicMock()

    pool = MagicMock()
    pool.clients = overrides.get("clients", {"+1234": MagicMock()})
    pool._dialogs_cache = overrides.get("dialogs_cache", {})
    pool._active_leases = overrides.get("active_leases", {})
    pool._premium_flood_wait_until = overrides.get("premium_flood_waits", {})
    pool._session_overrides = overrides.get("session_overrides", {})
    container.pool = pool

    collector = MagicMock()
    collector.is_running = overrides.get("collector_running", False)
    container.collector = collector

    scheduler = MagicMock()
    scheduler.is_running = overrides.get("scheduler_running", False)
    scheduler.interval_minutes = overrides.get("scheduler_interval", 60)
    scheduler.get_potential_jobs = AsyncMock(return_value=[])
    container.scheduler = scheduler

    container.db = MagicMock()
    container.db.get_accounts = AsyncMock(return_value=overrides.get("accounts", []))
    container.db.repos.runtime_snapshots = MagicMock()
    container.db.repos.runtime_snapshots.upsert_snapshot = AsyncMock()
    # Web-режим не строит слушатель; worker-тесты задают свой стаб.
    container.dm_listener = overrides.get("dm_listener", None)

    target_service = MagicMock()
    target_status = NotificationTargetStatus(
        mode="bot",
        state=overrides.get("target_state", "available"),
        message="ok",
    )
    target_service.describe_target = AsyncMock(return_value=target_status)
    container.notification_target_service = target_service

    config = MagicMock()
    config.notifications.bot_name_prefix = "bot_"
    config.notifications.bot_username_prefix = "bot_"
    container.config = config

    return container


async def test_publish_snapshots_writes_heartbeat():
    container = _make_container()
    with patch("tg_agent.runtime.worker.NotificationService") as mock_notif_svc:
        mock_notif = MagicMock()
        mock_notif.get_status = AsyncMock(return_value=None)
        mock_notif_svc.return_value = mock_notif
        await _publish_snapshots(container)

    calls = container.db.repos.runtime_snapshots.upsert_snapshot.call_args_list
    types = [c[0][0].snapshot_type for c in calls]
    assert "worker_heartbeat" in types
    assert "accounts_status" in types
    assert "pool_counters" in types
    assert "collector_status" in types
    assert "scheduler_status" in types
    assert "scheduler_jobs" in types
    assert "notification_target_status" in types


async def test_publish_snapshots_accounts_status():
    future = datetime.now(timezone.utc) + timedelta(hours=1)
    container = _make_container(
        clients={"+111": MagicMock(), "+222": MagicMock()},
        accounts=[
            SimpleNamespace(phone="+111", flood_wait_until=None),
            SimpleNamespace(phone="+222", flood_wait_until=future),
        ],
    )
    with patch("tg_agent.runtime.worker.NotificationService") as mock_notif_svc:
        mock_notif_svc.return_value.get_status = AsyncMock(return_value=None)
        await _publish_snapshots(container)

    calls = container.db.repos.runtime_snapshots.upsert_snapshot.call_args_list
    accounts_call = [c for c in calls if c[0][0].snapshot_type == "accounts_status"][0]
    payload = accounts_call[0][0].payload
    assert payload["connected_count"] == 2
    assert payload["connected_phones"] == ["+111", "+222"]
    assert payload["available_phones"] == ["+111"]
    assert payload["flood_waits"] == {"+222": future.isoformat()}
    assert "timestamp" in payload


async def test_publish_snapshots_collector_status():
    container = _make_container(collector_running=True, clients={"+1": MagicMock()})
    with patch("tg_agent.runtime.worker.NotificationService") as mock_notif_svc:
        mock_notif_svc.return_value.get_status = AsyncMock(return_value=None)
        await _publish_snapshots(container)

    calls = container.db.repos.runtime_snapshots.upsert_snapshot.call_args_list
    collector_call = [c for c in calls if c[0][0].snapshot_type == "collector_status"][0]
    payload = collector_call[0][0].payload
    assert payload["is_running"] is True
    assert payload["state"] == "healthy"


async def test_publish_snapshots_collector_no_accounts():
    container = _make_container(clients={}, collector_running=False)
    with patch("tg_agent.runtime.worker.NotificationService") as mock_notif_svc:
        mock_notif_svc.return_value.get_status = AsyncMock(return_value=None)
        await _publish_snapshots(container)

    calls = container.db.repos.runtime_snapshots.upsert_snapshot.call_args_list
    collector_call = [c for c in calls if c[0][0].snapshot_type == "collector_status"][0]
    payload = collector_call[0][0].payload
    assert payload["state"] == "no_connected_active"


async def test_publish_snapshots_scheduler_status():
    container = _make_container(scheduler_running=True, scheduler_interval=30)
    with patch("tg_agent.runtime.worker.NotificationService") as mock_notif_svc:
        mock_notif_svc.return_value.get_status = AsyncMock(return_value=None)
        await _publish_snapshots(container)

    calls = container.db.repos.runtime_snapshots.upsert_snapshot.call_args_list
    sched_call = [c for c in calls if c[0][0].snapshot_type == "scheduler_status"][0]
    payload = sched_call[0][0].payload
    assert payload["is_running"] is True
    assert payload["interval_minutes"] == 30


async def test_publish_snapshots_accounts_status_carries_blocked_reads(caplog):
    """#2004: a tripped breaker must show up in the snapshot, not stay silent."""
    from types import SimpleNamespace

    from telethon_floodgate import FloodCircuitBreaker, TelegramRateLimitGate

    gate = TelegramRateLimitGate()
    breaker = FloodCircuitBreaker()
    for _ in range(3):
        breaker.record_flood("rpc:GetHistoryRequest", "+111")
    container = _make_container()
    container.pool = SimpleNamespace(
        clients={"+111": object(), "+222": object()},
        _rate_limit_gate=gate,
        _flood_breaker=breaker,
    )
    with patch("tg_agent.runtime.worker.NotificationService") as mock_notif_svc, caplog.at_level(
        logging.WARNING, logger="tg_agent.telegram.block_state"
    ):
        mock_notif_svc.return_value.get_status = AsyncMock(return_value=None)
        await _publish_snapshots(container)

    calls = container.db.repos.runtime_snapshots.upsert_snapshot.call_args_list
    accounts_call = [c for c in calls if c[0][0].snapshot_type == "accounts_status"][0]
    blocked_reads = accounts_call[0][0].payload["blocked_reads"]
    assert set(blocked_reads) == {"+111"}
    assert "breaker" in blocked_reads["+111"]["reason"]
    assert blocked_reads["+111"]["until"]
    # One warn per transition, published with the snapshot that carries it.
    assert any("+111" in r.getMessage() for r in caplog.records)


async def test_publish_snapshots_accounts_status_carries_a_stored_family_pause(caplog, db):
    """#2004: a read Telegram flood-waited is a family row in the store, not a
    breaker entry. The snapshot shows it like one, read from the store on every
    heartbeat — another process may have written it, so no cache would do."""
    until = datetime.now(timezone.utc) + timedelta(minutes=10)
    await db.repos.accounts.set_family_flood("+111", "history", until)
    container = _make_container()
    container.pool = SimpleNamespace(clients={"+111": object()}, _db=db)
    with patch("tg_agent.runtime.worker.NotificationService") as mock_notif_svc, caplog.at_level(
        logging.WARNING, logger="tg_agent.telegram.block_state"
    ):
        mock_notif_svc.return_value.get_status = AsyncMock(return_value=None)
        await _publish_snapshots(container)

    calls = container.db.repos.runtime_snapshots.upsert_snapshot.call_args_list
    accounts_call = [c for c in calls if c[0][0].snapshot_type == "accounts_status"][0]
    blocked_reads = accounts_call[0][0].payload["blocked_reads"]
    assert set(blocked_reads) == {"+111"}
    assert "flood wait on history" in blocked_reads["+111"]["reason"]
    assert blocked_reads["+111"]["until"] == until.isoformat()
    assert any("flood wait on history" in r.getMessage() for r in caplog.records)


class _StubScheduler:
    """Scheduler double with real attribute semantics (no MagicMock leakage)."""

    def __init__(self, jobs, next_runs=None):
        self.is_running = True
        self.interval_minutes = 60
        self._jobs = jobs
        self._next_runs = next_runs if next_runs is not None else {}

    async def get_potential_jobs(self):
        return self._jobs

    def get_all_jobs_next_run(self):
        return self._next_runs


class _StubSchedulerNoNextRun:
    """No get_all_jobs_next_run at all — worker's callable-guard must default to {}."""

    def __init__(self, jobs):
        self.is_running = True
        self.interval_minutes = 60
        self._jobs = jobs

    async def get_potential_jobs(self):
        return self._jobs


async def test_publish_snapshots_scheduler_jobs():
    container = _make_container()
    container.scheduler = _StubScheduler(
        [{"name": "collect_all", "job_id": "collect_all"}],
        {"collect_all": datetime(2026, 9, 23, 12, 0, tzinfo=timezone.utc)},
    )
    with patch("tg_agent.runtime.worker.NotificationService") as mock_notif_svc:
        mock_notif_svc.return_value.get_status = AsyncMock(return_value=None)
        await _publish_snapshots(container)

    calls = container.db.repos.runtime_snapshots.upsert_snapshot.call_args_list
    jobs_call = [c for c in calls if c[0][0].snapshot_type == "scheduler_jobs"][0]
    assert jobs_call[0][0].payload["jobs"] == [
        {
            "name": "collect_all",
            "job_id": "collect_all",
            "next_run": "2026-09-23T12:00:00+00:00",
        }
    ]


async def test_publish_snapshots_scheduler_jobs_without_next_run_source():
    """A scheduler without get_all_jobs_next_run snapshots jobs with next_run=None."""
    container = _make_container()
    container.scheduler = _StubSchedulerNoNextRun([{"name": "collect_all", "job_id": "collect_all"}])
    with patch("tg_agent.runtime.worker.NotificationService") as mock_notif_svc:
        mock_notif_svc.return_value.get_status = AsyncMock(return_value=None)
        await _publish_snapshots(container)

    calls = container.db.repos.runtime_snapshots.upsert_snapshot.call_args_list
    jobs_call = [c for c in calls if c[0][0].snapshot_type == "scheduler_jobs"][0]
    assert jobs_call[0][0].payload["jobs"] == [
        {"name": "collect_all", "job_id": "collect_all", "next_run": None}
    ]


async def test_publish_snapshots_notification_bot():
    container = _make_container()
    mock_bot = MagicMock()
    mock_bot.bot_username = "test_bot"
    mock_bot.bot_id = 123
    mock_bot.created_at = datetime(2025, 1, 1, tzinfo=timezone.utc)

    with patch("tg_agent.runtime.worker.NotificationService") as mock_notif_svc:
        mock_notif = MagicMock()
        mock_notif.get_status = AsyncMock(return_value=mock_bot)
        mock_notif_svc.return_value = mock_notif
        await _publish_snapshots(container)

    calls = container.db.repos.runtime_snapshots.upsert_snapshot.call_args_list
    notif_call = [c for c in calls if c[0][0].snapshot_type == "notification_target_status"][0]
    bot_payload = notif_call[0][0].payload["bot"]
    assert bot_payload["configured"] is True
    assert bot_payload["bot_username"] == "test_bot"


async def test_publish_snapshots_notification_target_unavailable():
    container = _make_container(target_state="not_configured")
    with patch("tg_agent.runtime.worker.NotificationService") as mock_notif_svc:
        mock_notif_svc.return_value.get_status = AsyncMock(return_value=None)
        await _publish_snapshots(container)

    calls = container.db.repos.runtime_snapshots.upsert_snapshot.call_args_list
    notif_call = [c for c in calls if c[0][0].snapshot_type == "notification_target_status"][0]
    bot_payload = notif_call[0][0].payload["bot"]
    assert bot_payload["configured"] is False


async def test_publish_snapshots_notification_bot_exception():
    container = _make_container(target_state="available")
    with patch("tg_agent.runtime.worker.NotificationService") as mock_notif_svc:
        mock_notif = MagicMock()
        mock_notif.get_status = AsyncMock(side_effect=Exception("bot error"))
        mock_notif_svc.return_value = mock_notif
        await _publish_snapshots(container)

    calls = container.db.repos.runtime_snapshots.upsert_snapshot.call_args_list
    notif_call = [c for c in calls if c[0][0].snapshot_type == "notification_target_status"][0]
    bot_payload = notif_call[0][0].payload["bot"]
    assert bot_payload["configured"] is False


async def test_publish_snapshots_notification_bot_cancelled_is_nonfatal(caplog):
    container = _make_container(target_state="available")
    with patch("tg_agent.runtime.worker.NotificationService") as mock_notif_svc:
        mock_notif = MagicMock()
        mock_notif.get_status = AsyncMock(side_effect=asyncio.CancelledError)
        mock_notif_svc.return_value = mock_notif

        caplog.set_level("WARNING", logger="tg_agent.runtime.worker")
        await _publish_snapshots(container)

    calls = container.db.repos.runtime_snapshots.upsert_snapshot.call_args_list
    notif_call = [c for c in calls if c[0][0].snapshot_type == "notification_target_status"][0]
    bot_payload = notif_call[0][0].payload["bot"]
    assert bot_payload["configured"] is False
    assert "Notification bot snapshot refresh was cancelled; continuing worker" in caplog.text


async def test_publish_snapshots_notification_bot_timeout_is_nonfatal(caplog):
    container = _make_container(target_state="available")
    with patch("tg_agent.runtime.worker.NotificationService") as mock_notif_svc:
        mock_notif = MagicMock()
        mock_notif.get_status = AsyncMock(side_effect=asyncio.TimeoutError("bot timeout"))
        mock_notif_svc.return_value = mock_notif

        caplog.set_level("WARNING", logger="tg_agent.runtime.worker")
        await _publish_snapshots(container)

    calls = container.db.repos.runtime_snapshots.upsert_snapshot.call_args_list
    notif_call = [c for c in calls if c[0][0].snapshot_type == "notification_target_status"][0]
    bot_payload = notif_call[0][0].payload["bot"]
    assert bot_payload["configured"] is False
    assert "Notification bot snapshot timed out (network); continuing" in caplog.text
    assert "Traceback" not in caplog.text


async def test_publish_snapshots_dm_listener_status():
    dm_listener = SimpleNamespace(
        status=lambda: {"running": True, "accounts": {"+123": {"attached": True}}}
    )
    container = _make_container(dm_listener=dm_listener)
    container.db.repos.incoming_dms = MagicMock()
    container.db.repos.incoming_dms.prune_expired = AsyncMock(return_value=0)
    container.db.repos.incoming_dms.count_unprocessed = AsyncMock(return_value=3)
    with patch("tg_agent.runtime.worker.NotificationService") as mock_notif_svc:
        mock_notif_svc.return_value.get_status = AsyncMock(return_value=None)
        await _publish_snapshots(container)

    # Heartbeat — единственный гарантированно периодический путь: prune
    # обязателен, иначе протухший текст затихших диалогов живёт вечно
    # (ревью #1440). Prune до подсчёта: счётчик после чистки.
    container.db.repos.incoming_dms.prune_expired.assert_awaited_once()
    calls = [name for name, *_ in container.db.repos.incoming_dms.mock_calls]
    assert calls.index("prune_expired") < calls.index("count_unprocessed")
    with patch("tg_agent.runtime.worker.NotificationService") as mock_notif_svc:
        mock_notif_svc.return_value.get_status = AsyncMock(return_value=None)
        await _publish_snapshots(container)

    calls = container.db.repos.runtime_snapshots.upsert_snapshot.call_args_list
    dm_call = [c for c in calls if c[0][0].snapshot_type == "dm_listener_status"][0]
    payload = dm_call[0][0].payload
    assert payload["running"] is True
    assert payload["unprocessed"] == 3
    assert "timestamp" in payload


async def test_publish_snapshots_without_dm_listener_skips_dm_snapshot():
    container = _make_container(dm_listener=None)
    with patch("tg_agent.runtime.worker.NotificationService") as mock_notif_svc:
        mock_notif_svc.return_value.get_status = AsyncMock(return_value=None)
        await _publish_snapshots(container)

    calls = container.db.repos.runtime_snapshots.upsert_snapshot.call_args_list
    types = [c[0][0].snapshot_type for c in calls]
    assert "dm_listener_status" not in types


async def test_publish_worker_down_snapshot_for_decrypt_failure():
    container = _make_container()
    exc = AccountSessionDecryptError(phone="+1234", status="key_mismatch")

    await _publish_worker_down_snapshot(container, exc)

    snapshot = container.db.repos.runtime_snapshots.upsert_snapshot.call_args[0][0]
    assert snapshot.snapshot_type == "worker_heartbeat"
    assert snapshot.payload["status"] == "worker_down"
    assert snapshot.payload["reason"] == "telegram_session_decrypt_failed"
    assert snapshot.payload["decrypt_status"] == "key_mismatch"
    assert snapshot.payload["action"] == "restore_key_or_relogin"


async def test_worker_loop_continues_after_transient_snapshot_cancel():
    from tg_agent.config import AppConfig

    container = MagicMock()
    # The publish timeout is read from config now, so a real AppConfig is needed
    # (a MagicMock would feed asyncio.wait_for a non-numeric timeout).
    config = AppConfig()
    publish_calls = 0
    worker_task: asyncio.Task[None] | None = None

    async def publish_snapshot(_container, *, stop_event=None):
        nonlocal publish_calls
        publish_calls += 1
        if publish_calls == 1:
            raise asyncio.CancelledError
        assert worker_task is not None
        worker_task.cancel()
        raise asyncio.CancelledError

    with (
        patch("tg_agent.runtime.worker.build_worker_container", AsyncMock(return_value=container)),
        patch("tg_agent.runtime.worker.start_container", AsyncMock()),
        patch("tg_agent.runtime.worker.stop_container", AsyncMock()) as stop_container,
        patch("tg_agent.runtime.worker._publish_snapshots", new=publish_snapshot),
        patch("tg_agent.runtime.worker.HEARTBEAT_INTERVAL_SEC", 0.001),
    ):
        worker_task = asyncio.create_task(_run_worker_async(config))
        with pytest.raises(asyncio.CancelledError):
            await worker_task

    assert publish_calls == 2
    stop_container.assert_awaited_once_with(container)


async def test_worker_loop_survives_database_busy_snapshot(caplog):
    """Regression #1244: a transient DatabaseBusyError from _publish_snapshots
    (contended split-deploy DB) must NOT kill the standalone worker process — the
    loop should log and continue to the next heartbeat. Before the fix the while
    loop only caught CancelledError/TimeoutError, so a busy error propagated out
    of the loop, hit the finally, stopped the container and exited the process."""
    from tg_agent.config import AppConfig
    from tg_agent.database import DatabaseBusyError

    container = MagicMock()
    config = AppConfig()
    publish_calls = 0
    worker_task: asyncio.Task[None] | None = None

    async def publish_snapshot(_container, *, stop_event=None):
        nonlocal publish_calls
        publish_calls += 1
        if publish_calls == 1:
            raise DatabaseBusyError("database is locked")
        # The loop survived the busy error and came round again — now let the
        # test end deterministically.
        assert worker_task is not None
        worker_task.cancel()
        raise asyncio.CancelledError

    with (
        patch("tg_agent.runtime.worker.build_worker_container", AsyncMock(return_value=container)),
        patch("tg_agent.runtime.worker.start_container", AsyncMock()),
        patch("tg_agent.runtime.worker.stop_container", AsyncMock()) as stop_container,
        patch("tg_agent.runtime.worker._publish_snapshots", new=publish_snapshot),
        patch("tg_agent.runtime.worker.HEARTBEAT_INTERVAL_SEC", 0.001),
    ):
        caplog.set_level("WARNING", logger="tg_agent.runtime.worker")
        worker_task = asyncio.create_task(_run_worker_async(config))
        with pytest.raises(asyncio.CancelledError):
            await worker_task

    # The loop ran a SECOND time — proof the busy error did not kill it.
    assert publish_calls == 2
    assert "DB busy publishing snapshots" in caplog.text
    stop_container.assert_awaited_once_with(container)
