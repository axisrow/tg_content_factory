"""Unit tests for TelegramCommandDispatcher handlers (path safety, session hygiene)."""

from __future__ import annotations

import asyncio
import logging
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import MethodType, SimpleNamespace
from typing import Any, cast
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from telethon.errors import (
    ChatWriteForbiddenError,
    MessageIdInvalidError,
    MessageNotModifiedError,
    UserNotParticipantError,
)
from telethon_floodgate import (
    FloodWaitInfo,
    HandledFloodWaitError,
    TelegramRateLimitedError,
    TelegramRpcDeferredError,
)

from tests.helpers import channel_member
from tg_agent.database import Database, DatabaseBusyError
from tg_agent.database.repositories import telegram_commands as commands_repo
from tg_agent.models import (
    Account,
    AccountSessionStatus,
    AccountSummary,
    PhotoBatchStatus,
    SearchResult,
    TelegramCommand,
    TelegramCommandStatus,
)
from tg_agent.paths import DATA_DIR_ENV
from tg_agent.services import telegram_command_dispatcher as mod
from tg_agent.services.dispatcher import dialogs_mixin
from tg_agent.services.telegram_actions import JoinDialogResult, PressCallbackResult
from tg_agent.services.telegram_command_dispatcher import TelegramCommandDispatcher, TelegramCommandRetryLaterError
from tg_agent.services.telegram_command_service import TelegramCommandService
from tg_agent.telegram.backends import SchedulePublishedImmediatelyError
from tg_agent.telegram.dialog_removal import OWN_CHANNEL_REASON
from tg_agent.telegram.relay import RelayDeliveryUnconfirmedError


def _download_media_path_checks(actual_path: str, expected_file: Path, expected_dir: Path) -> tuple[bool, bool]:
    return Path(actual_path).resolve() == expected_file.resolve(), expected_dir.exists()


class _FakeClient:
    def __init__(self, download_return: str | None):
        self._download_return = download_return
        self.last_file: str | None = None

    async def get_entity(self, chat_id):
        return MagicMock(id=chat_id)

    async def get_input_entity(self, chat_id):
        return MagicMock(id=chat_id)

    def iter_messages(self, entity, ids):
        msg = MagicMock()

        async def _gen():
            yield msg

        return _gen()

    async def download_media(self, msg, file: str):
        self.last_file = file
        return self._download_return


@pytest.mark.anyio
async def test_download_media_creates_output_dir(tmp_path, monkeypatch):
    """output_dir must be created (mkdir) and returned path must be inside it."""
    db = Database(str(tmp_path / "test.db"), session_encryption_secret="test-session-encryption-key")
    await db.initialize()
    try:
        root = tmp_path / "app"
        # _downloads_dir() hangs off the runtime data root (#1595), not __file__.
        monkeypatch.setenv(DATA_DIR_ENV, str(root / "data"))

        expected_dir = root / "data" / "downloads"
        expected_file = expected_dir / "file.jpg"
        # Pre-create the file; actual mkdir happens inside the handler.
        expected_dir.mkdir(parents=True)
        expected_file.touch()

        pool = MagicMock()
        pool.release_client = AsyncMock()
        pool.get_native_client_by_phone = AsyncMock(
            return_value=(_FakeClient(download_return=str(expected_file)), "+123")
        )
        dispatcher = TelegramCommandDispatcher(db, pool)

        result = await dispatcher._handle_dialogs_download_media(
            {"phone": "+123", "chat_id": 1, "message_id": 42}
        )
        path_matches, dir_exists = await asyncio.to_thread(
            _download_media_path_checks,
            result["path"],
            expected_file,
            expected_dir,
        )
        assert path_matches
        assert dir_exists
    finally:
        await db.close()


@pytest.mark.anyio
async def test_download_media_rejects_path_escape(tmp_path, monkeypatch):
    db = Database(str(tmp_path / "test.db"), session_encryption_secret="test-session-encryption-key")
    await db.initialize()
    try:
        root = tmp_path / "app"
        # _downloads_dir() hangs off the runtime data root (#1595), not __file__.
        monkeypatch.setenv(DATA_DIR_ENV, str(root / "data"))

        # Returned path lives OUTSIDE root/data/downloads.
        escape_file = tmp_path / "evil.bin"
        escape_file.touch()

        pool = MagicMock()
        pool.release_client = AsyncMock()
        pool.get_native_client_by_phone = AsyncMock(
            return_value=(_FakeClient(download_return=str(escape_file)), "+123")
        )
        dispatcher = TelegramCommandDispatcher(db, pool)

        with pytest.raises(RuntimeError, match="path_escape"):
            await dispatcher._handle_dialogs_download_media(
                {"phone": "+123", "chat_id": 1, "message_id": 42}
            )
    finally:
        await db.close()


@pytest.mark.anyio
async def test_accounts_connect_reads_session_from_db(tmp_path):
    """accounts.connect handler must NOT accept session_string from payload;
    it reads it from the accounts table."""
    db = Database(str(tmp_path / "test.db"), session_encryption_secret="test-session-encryption-key")
    await db.initialize()
    try:
        await db.add_account(
            Account(phone="+777", session_string="SECRET_SESSION", is_primary=True)
        )

        pool = MagicMock()
        pool.add_client = AsyncMock()
        pool.get_client_by_phone = AsyncMock(return_value=None)

        dispatcher = TelegramCommandDispatcher(db, pool)
        result = await dispatcher._handle_accounts_connect({"phone": "+777"})

        assert result["phone"] == "+777"
        pool.add_client.assert_awaited_once_with("+777", "SECRET_SESSION")
    finally:
        await db.close()


@pytest.mark.anyio
async def test_reenabling_reauthed_disabled_account_restores_premium(tmp_path):
    """#1661 review: re-auth of a disabled account resets is_premium (the upsert
    writes the fresh Account's False) and accounts.connect returns early without
    fetch_me. Turning the account back on must refresh the flag, or a premium
    account stays non-premium until the next worker restart."""
    db = Database(str(tmp_path / "test.db"), session_encryption_secret="test-session-encryption-key")
    await db.initialize()
    try:
        await db.add_account(Account(phone="+777", session_string="OLD", is_primary=True, is_premium=True))
        account_id = (await db.get_account_summaries(active_only=False))[0].id
        assert account_id is not None
        await db.set_account_active(account_id, False, origin="human", actor="test")
        # verify_code re-auth path: fresh Account with is_premium=False upserted.
        await db.add_account(Account(phone="+777", session_string="NEW", is_premium=False))

        session = MagicMock()
        session.fetch_me = AsyncMock(return_value=MagicMock(premium=True))
        pool = MagicMock()
        pool.add_client = AsyncMock()
        pool.get_client_by_phone = AsyncMock(return_value=(session, "+777"))
        pool.release_client = AsyncMock()
        dispatcher = TelegramCommandDispatcher(db, pool)

        connected = await dispatcher._handle_accounts_connect({"phone": "+777"})
        assert connected["is_active"] is False
        pool.add_client.assert_not_awaited()

        toggled = await dispatcher._handle_accounts_toggle({"account_id": account_id})
        assert toggled["is_active"] is True
        pool.add_client.assert_awaited_once_with("+777", "NEW")
        pool.release_client.assert_awaited_once_with("+777")
        summary = (await db.get_account_summaries(active_only=False))[0]
        assert summary.is_premium is True
    finally:
        await db.close()

@pytest.mark.anyio
async def test_accounts_connect_raises_for_unknown_phone(tmp_path):
    db = Database(str(tmp_path / "test.db"), session_encryption_secret="test-session-encryption-key")
    await db.initialize()
    try:
        pool = MagicMock()
        pool.add_client = AsyncMock()
        dispatcher = TelegramCommandDispatcher(db, pool)
        with pytest.raises(RuntimeError, match="account_not_found"):
            await dispatcher._handle_accounts_connect({"phone": "+000"})
        pool.add_client.assert_not_awaited()
    finally:
        await db.close()


@pytest.mark.anyio
async def test_gateway_accounts_toggle_flips_the_projects_own_switch(tmp_path):
    """#2242: the web panel's toggle (``accounts.toggle`` through the queue) flips this
    project's own switch in a gateway project — the switch the CLI flips, never the
    conjunction the mirror shows — and reports both switches."""
    db = Database(str(tmp_path / "test.db"), session_encryption_secret="test-session-encryption-key")
    await db.initialize()
    try:
        live = {"id": "acc-g", "phone": "+777", "active": False, "project_active": True, "shared_active": False,
                "flood_until": 0, "is_primary": True}
        await db.repos.accounts.sync_gateway_catalog([live])  # the account reads inactive: shared switch off
        local_id = (await db.get_account_summaries(active_only=False))[0].id
        writes = []

        class Gateway:
            async def accounts(self):
                return [dict(live)]

            async def update_account(self, account_id, *, active=None, primary=False):
                writes.append((account_id, active))
                live["project_active"], live["active"] = active, active and live["shared_active"]

        pool = _mock_pool()
        pool.initialize = AsyncMock()
        dispatcher = TelegramCommandDispatcher(db, pool, gateway=Gateway())

        result = await dispatcher._dispatch("accounts.toggle", {"account_id": local_id})

        assert writes == [("acc-g", False)]
        assert result == {"account_id": local_id, "is_active": False, "project_active": False,
                          "shared_active": False}
        assert (await db.get_account_summaries(active_only=False))[0].is_active is False

        result = await dispatcher._dispatch("accounts.toggle", {"account_id": local_id})

        assert writes == [("acc-g", False), ("acc-g", True)]
        assert result == {"account_id": local_id, "is_active": False, "project_active": True,
                          "shared_active": False}  # on here, off by the master switch
    finally:
        await db.close()


@pytest.mark.anyio
async def test_notification_service_uses_config_prefixes(tmp_path):
    """dispatcher._notification_service must propagate bot prefixes from AppConfig."""
    from tg_agent.config import AppConfig

    db = Database(str(tmp_path / "test.db"), session_encryption_secret="test-session-encryption-key")
    await db.initialize()
    try:
        config = AppConfig()
        config.notifications.bot_name_prefix = "CustomName"
        config.notifications.bot_username_prefix = "custom_"

        pool = MagicMock()
        dispatcher = TelegramCommandDispatcher(db, pool, config)
        svc = dispatcher._notification_service()
        assert svc._bot_name_prefix == "CustomName"
        assert svc._bot_username_prefix == "custom_"
    finally:
        await db.close()


@pytest.mark.anyio
async def test_notification_service_without_config_uses_defaults(tmp_path):
    db = Database(str(tmp_path / "test.db"), session_encryption_secret="test-session-encryption-key")
    await db.initialize()
    try:
        pool = MagicMock()
        dispatcher = TelegramCommandDispatcher(db, pool)
        svc = dispatcher._notification_service()
        # Defaults from notification_service module
        assert svc._bot_name_prefix == "LeadHunter"
        assert svc._bot_username_prefix == "leadhunter_"
    finally:
        await db.close()


# --- Additional handler tests using mock DB/pool ---


def _mock_db():
    db = MagicMock()
    db.get_accounts = AsyncMock(return_value=[])
    db.get_account_summaries = AsyncMock(return_value=[])
    db.add_account = AsyncMock()
    db.get_setting = AsyncMock(return_value=None)
    db.set_account_active = AsyncMock()
    db.delete_account = AsyncMock()
    db.update_account_premium = AsyncMock()
    db.get_channel_by_pk = AsyncMock(return_value=None)
    db.get_channel_by_channel_id = AsyncMock(return_value=None)
    db.get_channels = AsyncMock(return_value=[])
    db.add_channel = AsyncMock()
    db.create_stats_task = AsyncMock(return_value=123)
    db.set_channel_active = AsyncMock()
    db.set_channel_type = AsyncMock()
    db.update_channel_full_meta = AsyncMock()
    db.upsert_forum_topics = AsyncMock()
    db.repos = MagicMock()
    db.repos.telegram_commands = MagicMock()
    db.repos.telegram_commands.claim_next_command = AsyncMock(return_value=None)
    # A command on the step journal (#2141) reads its journal before it runs.
    db.repos.telegram_commands.task_journal = AsyncMock(return_value=None)
    db.repos.telegram_commands.update_command = AsyncMock()
    db.repos.dialog_cache = MagicMock()
    db.repos.dialog_cache.replace_dialogs = AsyncMock()
    db.repos.dialog_cache.clear_dialogs = AsyncMock()
    db.repos.dialog_cache.clear_all_dialogs = AsyncMock()
    db.repos.runtime_snapshots = MagicMock()
    db.repos.runtime_snapshots.upsert_snapshot = AsyncMock()
    db.repos.generation_runs = MagicMock()
    db.repos.generation_runs.get = AsyncMock(return_value=None)
    return db


def _mock_pool():
    pool = MagicMock()
    pool.get_native_client_by_phone = AsyncMock(return_value=None)
    pool.get_dialogs_for_phone = AsyncMock(return_value=[])
    pool.leave_channels = AsyncMock(return_value={})
    pool.add_client = AsyncMock()
    pool.remove_client = AsyncMock()
    pool.get_client_by_phone = AsyncMock(return_value=None)
    pool.release_client = AsyncMock()
    pool.resolve_channel = AsyncMock(return_value=None)
    pool.fetch_channel_meta = AsyncMock(return_value=None)
    pool.get_forum_topics = AsyncMock(return_value=[])
    return pool


def _dispatcher(db=None, pool=None, **kw):
    return TelegramCommandDispatcher(db or _mock_db(), pool or _mock_pool(), **kw)


def _client_mock():
    c = MagicMock()
    c.get_entity = AsyncMock(return_value="entity")
    # Writes resolve cache-first (#1831): the input entity is the entry.
    c.get_input_entity = AsyncMock(return_value="entity")
    # A kick, a restriction or a demotion reads its target's standing first (#2325): an
    # ordinary member, so the edit goes out as it did.
    c.get_participant = AsyncMock(return_value=channel_member(42))
    return c


def _last_kwargs(mock: AsyncMock) -> dict:
    """Keyword arguments of the mock's last await; no await fails the test here."""
    call = mock.await_args
    assert call is not None
    return dict(call.kwargs)


async def test_dispatch_unknown():
    d = _dispatcher()
    with pytest.raises(RuntimeError, match="Unsupported"):
        await d._dispatch("no_such", {})


async def test_dispatch_routes():
    d = _dispatcher()
    # A handler named by the command type: the dispatcher looks it up by attribute.
    cast("Any", d)._handle_test_cmd = AsyncMock(return_value={"ok": True})
    r = await d._dispatch("test_cmd", {})
    assert r == {"ok": True}


async def test_dispatch_dots_to_underscores():
    d = _dispatcher()
    d._handle_dialogs_send = AsyncMock(return_value={})
    await d._dispatch("dialogs.send", {"phone": "+1"})
    d._handle_dialogs_send.assert_awaited_once()


async def test_notifications_invalidate_cache_calls_worker_notifier():
    # #832: the queued command must clear the worker's shared Notifier me-cache.
    notifier = MagicMock()
    d = _dispatcher(notifier=notifier)
    result = await d._dispatch("notifications.invalidate_cache", {})
    assert result == {"invalidated": True}
    notifier.invalidate_me_cache.assert_called_once_with()


async def test_notifications_invalidate_cache_noop_without_notifier():
    # No worker Notifier (e.g. web-only container) → no crash, still acknowledges.
    d = _dispatcher()
    result = await d._dispatch("notifications.invalidate_cache", {})
    assert result == {"invalidated": True}


async def test_get_client_unavailable():
    d = _dispatcher()
    with pytest.raises(RuntimeError, match="client unavailable"):
        await d._get_client("+1234")


async def test_get_client_ok():
    pool = _mock_pool()
    c = _client_mock()
    pool.get_native_client_by_phone.return_value = (c, "+1")
    d = _dispatcher(pool=pool)
    assert await d._get_client("+1") == (c, "+1")


async def test_auth_send_code_not_configured():
    d = _dispatcher()
    with pytest.raises(RuntimeError, match="auth_not_configured"):
        await d._handle_auth_send_code({"phone": "+1"})


async def test_auth_send_code_ok():
    auth = MagicMock(is_configured=True)
    auth.send_code = AsyncMock(return_value={"phone_code_hash": "h"})
    d = _dispatcher(auth=auth)
    r = await d._handle_auth_send_code({"phone": "+1"})
    assert r["result"]["phone_code_hash"] == "h"
    assert r["result"]["phone"] == "+1"


async def test_auth_resend_code_not_configured():
    d = _dispatcher()
    with pytest.raises(RuntimeError, match="auth_not_configured"):
        await d._handle_auth_resend_code({"phone": "+1"})


async def test_auth_verify_code():
    auth = MagicMock(is_configured=True)
    auth.verify_code = AsyncMock(return_value="session123")
    db = _mock_db()
    pool = _mock_pool()
    from tg_agent.models import Account

    db.get_accounts.return_value = [Account(id=1, phone="+1", session_string="session123")]
    pool.get_client_by_phone = AsyncMock(return_value=None)
    d = _dispatcher(db=db, pool=pool, auth=auth)
    r = await d._handle_auth_verify_code({"phone": "+1", "code": "123", "phone_code_hash": "h"})
    assert r["result"]["phone"] == "+1"


async def test_scheduler_reconcile_no_scheduler():
    d = _dispatcher()
    with pytest.raises(RuntimeError, match="scheduler_unavailable"):
        await d._handle_scheduler_reconcile({})


async def test_scheduler_reconcile_off():
    db = _mock_db()
    db.get_setting.return_value = "0"
    s = MagicMock(is_running=False)
    s.stop = AsyncMock()
    s.load_settings = AsyncMock()
    d = _dispatcher(db=db, scheduler=s)
    r = await d._handle_scheduler_reconcile({})
    assert r["running"] is False
    assert r["detail"] == "scheduler was already stopped (scheduler_autostart is off); nothing to apply"


async def test_scheduler_reconcile_off_was_running():
    db = _mock_db()
    db.get_setting.return_value = "0"
    s = MagicMock(is_running=True)
    s.stop = AsyncMock()
    s.load_settings = AsyncMock()
    d = _dispatcher(db=db, scheduler=s)
    r = await d._handle_scheduler_reconcile({})
    assert r["running"] is False
    assert r["detail"] == "scheduler stopped (scheduler_autostart is off)"
    s.stop.assert_awaited_once()


async def test_scheduler_reconcile_on():
    db = _mock_db()
    db.get_setting.return_value = "1"
    s = MagicMock(is_running=False, interval_minutes=30)
    s.restart = AsyncMock(return_value=False)
    d = _dispatcher(db=db, scheduler=s)
    r = await d._handle_scheduler_reconcile({})
    assert r["running"] is True
    assert r["interval_minutes"] == 30
    assert r["detail"] == "scheduler started from the stored settings"
    s.restart.assert_awaited_once()


async def test_scheduler_trigger_warm():
    s = MagicMock()
    s.trigger_warm_background = AsyncMock()
    d = _dispatcher(scheduler=s)
    r = await d._handle_scheduler_trigger_warm({})
    assert r["started"] is True


async def test_scheduler_trigger_collection():
    s = MagicMock()
    s.trigger_background = AsyncMock(return_value=True)
    d = _dispatcher(scheduler=s)
    r = await d._handle_scheduler_trigger_collection({})
    assert r["started"] is True
    s.trigger_background.assert_awaited_once()


async def test_scheduler_trigger_collection_already_running_reports_false():
    # Review #1578: trigger_background no-ops while a run is in flight — the
    # command must report that, not claim success.
    s = MagicMock()
    s.trigger_background = AsyncMock(return_value=False)
    d = _dispatcher(scheduler=s)
    r = await d._handle_scheduler_trigger_collection({})
    assert r["started"] is False


async def test_scheduler_trigger_collection_no_scheduler():
    d = _dispatcher()
    with pytest.raises(RuntimeError, match="scheduler_unavailable"):
        await d._handle_scheduler_trigger_collection({})


async def test_collection_cancel_task_interrupts_live_queue():
    q = MagicMock()
    q.cancel_task = AsyncMock(return_value=True)
    d = _dispatcher(collection_queue=q)
    r = await d._handle_collection_cancel_task({"task_id": 7})
    assert r == {"cancelled": True}
    q.cancel_task.assert_awaited_once_with(7)


async def test_collection_cancel_task_sets_cancel_event_of_running_task():
    # Acceptance #1568: cancelling a RUNNING task must raise the in-flight
    # cancel event at command time, not retro-tag the row after the channel
    # finishes — the same mechanic the web cancel route relies on.
    import asyncio

    from tg_agent.collection_queue import CollectionQueue

    channels = MagicMock()
    channels.cancel_collection_task = AsyncMock(return_value=True)
    q = CollectionQueue(MagicMock(), channels)
    cancel_event = asyncio.Event()
    q._active_task_ids[7] = cancel_event
    d = _dispatcher(collection_queue=q)
    r = await d._handle_collection_cancel_task({"task_id": 7})
    assert r == {"cancelled": True}
    assert cancel_event.is_set()
    channels.cancel_collection_task.assert_awaited_once_with(7, note=None, expect_generation=None)


async def test_collection_cancel_task_without_queue_flips_db():
    db = _mock_db()
    db.repos.tasks = MagicMock()
    db.repos.tasks.cancel_collection_task = AsyncMock(return_value=False)
    d = _dispatcher(db=db)
    r = await d._handle_collection_cancel_task({"task_id": 7})
    assert r == {"cancelled": False}
    db.repos.tasks.cancel_collection_task.assert_awaited_once_with(7)


async def test_collection_clear_pending_drains_live_queue():
    q = MagicMock()
    q.clear_pending_tasks = AsyncMock(return_value=5)
    d = _dispatcher(collection_queue=q)
    r = await d._handle_collection_clear_pending({})
    assert r == {"deleted": 5}
    q.clear_pending_tasks.assert_awaited_once()


async def test_collection_clear_pending_drains_real_queue_memory():
    # Acceptance #1568: clear-pending must empty the worker's in-memory queue
    # (and flood-wait requeues / known ids), not just delete DB rows.
    from tg_agent.collection_queue import CollectionQueue
    from tg_agent.models import Channel

    channels = MagicMock()
    channels.delete_pending_channel_tasks = AsyncMock(return_value=[1, 2])
    q = CollectionQueue(MagicMock(), channels)
    q._queue.put_nowait((1, Channel(channel_id=-8001, title="queued"), False, False, 0))
    q._known_task_ids.add(1)
    d = _dispatcher(collection_queue=q)
    r = await d._handle_collection_clear_pending({})
    assert r == {"deleted": 2}
    assert q._queue.empty()
    assert not q._known_task_ids
    channels.delete_pending_channel_tasks.assert_awaited_once()


async def test_collection_clear_pending_without_queue_deletes_rows():
    db = _mock_db()
    db.repos.tasks = MagicMock()
    db.repos.tasks.delete_pending_channel_tasks = AsyncMock(return_value=[1, 2, 3])
    d = _dispatcher(db=db)
    r = await d._handle_collection_clear_pending({})
    assert r == {"deleted": 3}
    db.repos.tasks.delete_pending_channel_tasks.assert_awaited_once()


async def test_collection_clear_pending_passes_the_task_ids():
    # #2349: the command's task_ids — the rows its issuer deleted — are the drain's scope.
    q = MagicMock()
    q.clear_pending_tasks = AsyncMock(return_value=0)
    d = _dispatcher(collection_queue=q)
    r = await d._handle_collection_clear_pending({"task_ids": [7, 8]})
    assert r == {"deleted": 0}
    q.clear_pending_tasks.assert_awaited_once_with(task_ids=[7, 8])


async def test_collection_clear_pending_with_ids_without_queue_deletes_no_row():
    # #2349: the issuer deleted the rows the command names; a worker without a
    # queue has nothing to add — and a row that took a deleted id is not its own.
    db = _mock_db()
    db.repos.tasks = MagicMock()
    db.repos.tasks.delete_pending_channel_tasks = AsyncMock(return_value=[1, 2, 3])
    d = _dispatcher(db=db)
    r = await d._handle_collection_clear_pending({"task_ids": [7]})
    assert r == {"deleted": 0}
    db.repos.tasks.delete_pending_channel_tasks.assert_not_awaited()


@pytest.mark.anyio
async def test_collection_clear_pending_with_ids_spares_row_enqueued_after_the_command(tmp_path):
    """#2349: a command that fires after a new task was enqueued deletes none of it.

    The worker was down for ``scheduler clear-pending``: the command deleted its
    rows and waited. ``collect`` ran again before the worker started, and SQLite
    handed a deleted row's id to the new task. The late command used to wipe
    everything pending — that new task included.
    """
    from tg_agent.collection_queue import CollectionQueue
    from tg_agent.models import Channel, CollectionTaskStatus

    db = Database(str(tmp_path / "clear_late.db"), session_encryption_secret="test-session-encryption-key")
    await db.initialize()
    queue = None
    try:
        await db.add_channel(
            Channel(channel_id=-100171, title="Collected Later", username="collected_later")
        )
        first_id = await db.repos.tasks.create_collection_task(-100171, "first collect")
        seen = [first_id]  # what scheduler clear-pending listed and deleted
        assert await db.repos.tasks.delete_pending_channel_tasks() == [first_id]
        later_id = await db.repos.tasks.create_collection_task(-100171, "collect again")
        assert later_id == first_id  # the id the command names is the new task's

        queue = CollectionQueue(MagicMock(), db)
        queue._ensure_worker = lambda: None
        assert await queue.requeue_startup_tasks() == 1
        d = _dispatcher(collection_queue=queue)
        r = await d._handle_collection_clear_pending({"task_ids": seen})

        assert r == {"deleted": 0}
        later = await db.repos.tasks.get_collection_task(later_id)
        assert later is not None and later.status == CollectionTaskStatus.PENDING
    finally:
        if queue is not None:
            await queue.shutdown()
        await db.close()


async def test_dialogs_refresh():
    db = _mock_db()
    pool = _mock_pool()
    pool.get_dialogs_for_phone.return_value = [{"id": 1}, {"id": 2}]
    d = _dispatcher(db=db, pool=pool)
    r = await d._handle_dialogs_refresh({"phone": "+1"})
    assert r["dialogs_count"] == 2


async def test_dialogs_cache_clear_phone():
    db = _mock_db()
    pool = _mock_pool()
    pool.invalidate_dialogs_cache = MagicMock()
    d = _dispatcher(db=db, pool=pool)
    await d._handle_dialogs_cache_clear({"phone": "+1"})
    db.repos.dialog_cache.clear_dialogs.assert_awaited_once_with("+1")


async def test_dialogs_cache_clear_all():
    db = _mock_db()
    pool = _mock_pool()
    pool.invalidate_dialogs_cache = MagicMock()
    d = _dispatcher(db=db, pool=pool)
    await d._handle_dialogs_cache_clear({})
    db.repos.dialog_cache.clear_all_dialogs.assert_awaited_once()


async def test_dialogs_leave():
    pool = _mock_pool()
    pool.leave_channels.return_value = {(-100, "Ch1"): True, (-200, "Ch2"): False}
    d = _dispatcher(pool=pool)
    r = await d._handle_dialogs_leave({
        "phone": "+1", "dialogs": [{"dialog_id": -100, "title": "Ch1"}, {"dialog_id": -200, "title": "Ch2"}],
    })
    assert r["left"] == 1
    assert r["failed"] == 1


async def test_dialogs_leave_own_channel_is_not_left():
    """#2341: a queued leave of a channel this account created ends with the channel
    counted as not left and no leave request — the pool's creator guard is the one
    the queued command meets (the web form has no early refusal)."""
    from tg_agent.telegram.client_pool import ClientPool

    own_id = 1900000107
    pool = _mock_pool()
    client = MagicMock()
    client.delete_dialog = AsyncMock()
    pool.get_client_by_phone = AsyncMock(return_value=(client, "+79000000001"))
    pool.release_client = AsyncMock()
    pool._db = MagicMock()
    pool._db.repos.dialog_cache.clear_dialogs = AsyncMock()
    # The full entity the channel leave resolves carries ``creator``.
    pool.resolve_entity_with_warm = AsyncMock(return_value=SimpleNamespace(id=own_id, creator=True))
    pool.leave_channels = MethodType(ClientPool.leave_channels, pool)
    d = _dispatcher(pool=pool)

    r = await d._handle_dialogs_leave({
        "phone": "+79000000001", "dialogs": [{"dialog_id": own_id, "title": "Own Channel"}],
    })

    assert r["left"] == 0 and r["failed"] == 0
    assert r["outcomes"] == {str(own_id): f"own_channel: {OWN_CHANNEL_REASON}"}
    # The own channel's full entity was resolved; the leave itself never left.
    pool.resolve_entity_with_warm.assert_awaited_once()
    client.delete_dialog.assert_not_awaited()


async def test_dialogs_delete():
    pool = _mock_pool()
    pool.delete_dialogs = AsyncMock(return_value={-100: True, -200: False})
    d = _dispatcher(pool=pool)
    r = await d._handle_dialogs_delete({
        "phone": "+1",
        "dialogs": [
            {"dialog_id": -100, "channel_type": "channel"},
            {"dialog_id": -200, "channel_type": "supergroup"},
        ],
    })
    assert r["deleted"] == 1
    assert r["failed"] == 1
    # channel_type must be forwarded verbatim (not dropped like the old leave title bug)
    pool.delete_dialogs.assert_awaited_once_with(
        "+1", [(-100, "channel"), (-200, "supergroup")]
    )


@pytest.mark.parametrize("payload_type", ["supergroup", "group"])
async def test_dialogs_leave_and_delete_marked_channel_id(payload_type):
    """#2336: queued ``dialogs.leave`` and ``dialogs.delete`` carrying a marked
    ``-100<bare>`` channel id resolve ``PeerChannel(bare)`` in the pool — with a
    stale ``group`` type too (#2382 review): a marked id is a channel whatever
    type came with it, and ``PeerChat(bare)`` is a real basic group."""
    from telethon.tl.functions.channels import DeleteChannelRequest
    from telethon.tl.types import PeerChannel

    from tg_agent.telegram.client_pool import ClientPool

    bare_id, marked_id = 1900182000, -1001900182000
    entity = SimpleNamespace(id=bare_id, creator=False)
    resolved_peers: list[object] = []
    invoked: list[object] = []

    async def _invoke(request):
        invoked.append(request)

    async def _resolve(session, phone, peer, *, operation, use_input_entity):
        resolved_peers.append(peer)
        if peer != PeerChannel(bare_id):
            raise ValueError(f"Could not find the input entity for {peer!r}")
        return entity

    pool = _mock_pool()
    client = MagicMock(side_effect=_invoke)
    client.delete_dialog = AsyncMock()
    pool.get_client_by_phone = AsyncMock(return_value=(client, "+79000000001"))
    pool.release_client = AsyncMock()
    pool._db = MagicMock()
    pool._db.repos.dialog_cache.clear_dialogs = AsyncMock()
    pool.resolve_entity_with_warm = _resolve
    pool.leave_channels = MethodType(ClientPool.leave_channels, pool)
    pool.delete_dialogs = MethodType(ClientPool.delete_dialogs, pool)
    d = _dispatcher(pool=pool)

    with patch("tg_agent.telegram.pool_dialogs.asyncio.sleep", AsyncMock()):
        left = await d._handle_dialogs_leave({
            "phone": "+79000000001",
            "dialogs": [{"dialog_id": marked_id, "title": "Marked Channel", "channel_type": payload_type}],
        })
        deleted = await d._handle_dialogs_delete({
            "phone": "+79000000001",
            "dialogs": [{"dialog_id": marked_id, "channel_type": payload_type}],
        })

    assert left == {"left": 1, "failed": 0, "outcomes": {str(marked_id): "done"}}
    assert deleted == {"deleted": 1, "failed": 0, "outcomes": {str(marked_id): "done"}}
    assert resolved_peers == [PeerChannel(bare_id), PeerChannel(bare_id)]
    client.delete_dialog.assert_awaited_once_with(entity)
    # The delete is the channel's request alone: no ``DeleteChatRequest`` to a basic group.
    assert [type(request) for request in invoked] == [DeleteChannelRequest]


@pytest.mark.parametrize(
    ("handler", "counted"),
    [("_handle_dialogs_leave", "left"), ("_handle_dialogs_delete", "deleted")],
)
async def test_dialogs_removal_deferred_by_the_local_gate_names_it_in_the_result(handler, counted):
    """#2337: a queued leave/delete the local gate refused before anything left
    is not a failure of the command — the row keeps the deferral with its
    deadline per dialog in ``outcomes``, for whoever reads the queue."""
    from tg_agent.telegram.client_pool import ClientPool

    own_id = 1900000109
    deferred = TelegramRpcDeferredError(
        "+79000000001", "rpc_channel_lifecycle", 90.7, "LeaveChannelRequest",
        category="channel_lifecycle", budget="gate",
    )
    pool = _mock_pool()

    # Both requests a removal sends — a dm's remove_dialog and a channel's
    # DeleteChannelRequest — are refused by the guard before anything leaves.
    async def _refuse(_request):
        raise deferred

    client = MagicMock(side_effect=_refuse)
    client.delete_dialog = AsyncMock(side_effect=deferred)
    pool.get_client_by_phone = AsyncMock(return_value=(client, "+79000000001"))
    pool.release_client = AsyncMock()
    pool._db = MagicMock()
    pool._db.repos.dialog_cache.clear_dialogs = AsyncMock()
    pool.resolve_entity_with_warm = AsyncMock(return_value=SimpleNamespace(id=own_id, creator=False))
    pool.leave_channels = MethodType(ClientPool.leave_channels, pool)
    pool.delete_dialogs = MethodType(ClientPool.delete_dialogs, pool)
    d = _dispatcher(pool=pool)

    with patch("tg_agent.telegram.pool_dialogs.asyncio.sleep", AsyncMock()):
        r = await getattr(d, handler)({
            "phone": "+79000000001",
            "dialogs": [{"dialog_id": own_id, "title": "Joined Channel"}],
        })

    assert r[counted] == 0 and r["failed"] == 0
    assert r["outcomes"] == {str(own_id): "deferred_by_gate: deferred by gate: channel_lifecycle, retry in 91 s"}


@pytest.mark.parametrize(
    ("handler", "counted"),
    [("_handle_dialogs_leave", "left"), ("_handle_dialogs_delete", "deleted")],
)
async def test_dialogs_removal_pool_double_of_booleans_keeps_its_counts(handler, counted):
    """#2337: a pool that answers plain booleans is counted as before, and its
    ``outcomes`` are read off them."""
    pool = _mock_pool()
    pool.leave_channels = AsyncMock(return_value={100: True, 200: False})
    pool.delete_dialogs = AsyncMock(return_value={100: True, 200: False})
    d = _dispatcher(pool=pool)

    r = await getattr(d, handler)({
        "phone": "+1",
        "dialogs": [{"dialog_id": 100, "title": "Ch1"}, {"dialog_id": 200, "title": "Ch2"}],
    })

    assert r[counted] == 1 and r["failed"] == 1
    assert r["outcomes"] == {"100": "done", "200": "failed: failed"}


async def test_dialogs_send():
    pool = _mock_pool()
    c = _client_mock()
    msg = MagicMock(id=42)
    c.send_message = AsyncMock(return_value=msg)
    pool.get_native_client_by_phone.return_value = (c, "+1")
    d = _dispatcher(pool=pool)
    r = await d._handle_dialogs_send({"phone": "+1", "recipient": "-100", "text": "hi"})
    assert r["message_id"] == 42


async def test_dialogs_send_silent():
    pool = _mock_pool()
    c = _client_mock()
    msg = MagicMock(id=43)
    c.send_message = AsyncMock(return_value=msg)
    pool.get_native_client_by_phone.return_value = (c, "+1")
    d = _dispatcher(pool=pool)
    r = await d._handle_dialogs_send({"phone": "+1", "recipient": "-100", "text": "hi", "silent": True})
    assert r["message_id"] == 43
    _, kwargs = c.send_message.await_args
    assert kwargs.get("silent") is True


async def test_dialogs_join():
    pool = _mock_pool()
    db = _mock_db()
    d = _dispatcher(db=db, pool=pool)
    requested = JoinDialogResult("+1", "@chan", False, "requested", -1001)
    # An acknowledged join whose journal row the database refused (#2173).
    unjournaled = JoinDialogResult("+1", "@chan", False, "joined", -1001, journal_error="disk full")
    with patch.object(mod, "TelegramActionService") as svc_cls:
        svc_cls.return_value.join_dialog = AsyncMock(side_effect=[requested, unjournaled])
        forced = await d._handle_dialogs_join({"phone": "+1", "target": "@chan", "force": True})
        plain = await d._handle_dialogs_join({"phone": "+1", "target": "@chan"})
    # One join funnel for the queue too (#2154): the journal is the dispatcher's, force comes from the payload.
    assert [call.args for call in svc_cls.call_args_list] == [(pool, db), (pool, db)]
    assert [call.kwargs["force"] for call in svc_cls.return_value.join_dialog.await_args_list] == [True, False]
    assert forced == {"phone": "+1", "target": "@chan", "via_invite": False, "status": "requested"}
    # The join happened, so the command succeeded — and its row says what the record
    # lacks, in the key the queue status prints: a failed row would be run again.
    assert plain == {
        "phone": "+1",
        "target": "@chan",
        "via_invite": False,
        "status": "joined",
        "detail": (
            "Join journal not written, the record needs reconciliation: disk full. "
            "Telegram acknowledged the join, but the join limit does not count it and "
            "`dialogs join-status` will not list it. Do not send a second join to recover the record."
        ),
    }


async def test_dialogs_join_carries_the_watch_verdict():
    """(#2187) The queue's join asks the same watch the CLI does — the window rides the
    funnel (#2188) — and the verdict lands on the command's row."""
    pool = _mock_pool()
    db = _mock_db()
    d = _dispatcher(db=db, pool=pool)
    verdict = SimpleNamespace(
        line="challenge from @keeper_bot after 0 s — needs a human check; member", problems=("the standing lied",),
    )
    joined = JoinDialogResult("+1", "@chan", False, "joined", -1001, watch=verdict)
    with patch.object(mod, "TelegramActionService") as svc_cls:
        svc_cls.return_value.join_dialog = AsyncMock(return_value=joined)
        result = await d._handle_dialogs_join({"phone": "+1", "target": "@chan"})

    assert result["status"] == "joined"
    assert "challenge from @keeper_bot after 0 s" in result["detail"] and "the standing lied" in result["detail"]
    # The watch is on by default for the queue (50 s, #2187); a payload may turn it off.
    awaited = svc_cls.return_value.join_dialog.await_args
    assert awaited is not None and awaited.kwargs["watch_sec"] == 50.0


async def test_dialogs_join_presses_by_default_and_reports_the_press():
    """(#2297) The queue's join presses the challenge's button by default; the payload
    may turn it off, and what the press did lands on the command's row."""
    pool = _mock_pool()
    db = _mock_db()
    d = _dispatcher(db=db, pool=pool)
    pressed = JoinDialogResult("+1", "@chan", False, "joined", -1001, pressed_text="Я не бот!")
    with patch.object(mod, "TelegramActionService") as svc_cls:
        svc_cls.return_value.join_dialog = AsyncMock(return_value=pressed)
        result = await d._handle_dialogs_join({"phone": "+1", "target": "@chan"})
    assert svc_cls.return_value.join_dialog.await_args.kwargs["auto_press"] is True
    assert "auto-pressed 'Я не бот!'" in result["detail"]

    with patch.object(mod, "TelegramActionService") as svc_cls:
        svc_cls.return_value.join_dialog = AsyncMock(return_value=pressed)
        await d._handle_dialogs_join({"phone": "+1", "target": "@chan", "auto_press": False})
    assert svc_cls.return_value.join_dialog.await_args.kwargs["auto_press"] is False


async def test_dialogs_press():
    pool = _mock_pool()
    d = _dispatcher(pool=pool)
    with patch.object(dialogs_mixin, "TelegramActionService") as svc_cls:
        svc_cls.return_value.press_callback_button = AsyncMock(
            return_value=PressCallbackResult(phone="+1", pressed_text="Я не бот!")
        )
        r = await d._handle_dialogs_press({"phone": "+1", "chat_id": -100, "message_id": 501, "text": "не бот"})
    assert r == {"phone": "+1", "pressed_text": "Я не бот!"}
    assert svc_cls.return_value.press_callback_button.await_args.kwargs["text"] == "не бот"

    # No text in the payload: the press auto-recognizes (the needles' own default).
    with patch.object(dialogs_mixin, "TelegramActionService") as svc_cls:
        svc_cls.return_value.press_callback_button = AsyncMock(
            return_value=PressCallbackResult(phone="+1", pressed_text="Я не бот!")
        )
        await d._handle_dialogs_press({"phone": "+1", "chat_id": -100, "message_id": 501})
    assert svc_cls.return_value.press_callback_button.await_args.kwargs["text"] is None

    # A press that went out succeeded the command; a `pressed` row the database refused
    # (#2173) is the row's detail — never a failed command to run again.
    with patch.object(dialogs_mixin, "TelegramActionService") as svc_cls:
        svc_cls.return_value.press_callback_button = AsyncMock(
            return_value=PressCallbackResult(phone="+1", pressed_text="Я не бот!", journal_error="disk full")
        )
        r = await d._handle_dialogs_press({"phone": "+1", "chat_id": -100, "message_id": 501})
    assert r["pressed_text"] == "Я не бот!" and "disk full" in r["detail"]


async def test_a_queued_join_says_a_pressed_button_whose_row_was_refused_as_pressed():
    """(#2297, review) #2173 for the pressed row of a queued join: the row's detail says
    the button was pressed and names the record that is missing — not that the press is
    lacking, which would have the command run again."""
    d = _dispatcher(db=_mock_db(), pool=_mock_pool())
    pressed = JoinDialogResult(
        "+1", "@chan", False, "joined", -1001, pressed_text="Я не бот!", press_journal_error="disk full"
    )
    with patch.object(mod, "TelegramActionService") as svc_cls:
        svc_cls.return_value.join_dialog = AsyncMock(return_value=pressed)
        result = await d._handle_dialogs_join({"phone": "+1", "target": "@chan"})

    detail = result["detail"]
    assert "auto-pressed 'Я не бот!'" in detail
    assert "was pressed" in detail and "disk full" in detail
    assert "not pressed automatically" not in detail


async def test_dialogs_press_without_a_match_is_a_failed_command():
    """A miss is a refusal, not a done command: the offered buttons travel on the reason."""
    pool = _mock_pool()
    d = _dispatcher(pool=pool)
    miss = PressCallbackResult(
        phone="+1", button_texts=("Подтвердить",),
        error="no callback button matching 'не бот'; the message's buttons: Подтвердить",
    )
    with patch.object(dialogs_mixin, "TelegramActionService") as svc_cls:
        svc_cls.return_value.press_callback_button = AsyncMock(return_value=miss)
        with pytest.raises(RuntimeError, match="Подтвердить"):
            await d._handle_dialogs_press({"phone": "+1", "chat_id": -100, "message_id": 501})


async def test_dialogs_resolve():
    pool = _mock_pool()
    pool.resolve_any_entity = AsyncMock(return_value={"id": 123, "type": "channel"})
    d = _dispatcher(pool=pool)
    r = await d._handle_dialogs_resolve({"phone": "+1", "identifier": "@user"})
    assert r["entity"]["id"] == 123


async def test_dialogs_resolve_not_found_raises():
    pool = _mock_pool()
    pool.resolve_any_entity = AsyncMock(return_value=None)
    d = _dispatcher(pool=pool)
    with pytest.raises(RuntimeError, match=r"resolve failed: '@nope' not found"):
        await d._handle_dialogs_resolve({"identifier": "@nope"})


async def test_dialogs_resolve_refused_by_a_local_guard_waits_for_its_deadline(db):
    """#2150: a queued `dialogs.resolve` whose lookup the guard refused is a
    deferral with the reason and the deadline — the pool raises the refusal now
    (it used to answer None), and a miss used to be the only way out."""
    repo = db.repos.telegram_commands
    pool = _mock_pool()
    pool.resolve_any_entity = AsyncMock(
        side_effect=TelegramRpcDeferredError("+1", "rpc_default", 600.0, "GetUsersRequest", budget="flood_backoff")
    )
    command_id = await repo.create_command(
        TelegramCommand(command_type="dialogs.resolve", payload={"identifier": "me"})
    )
    dispatcher = TelegramCommandDispatcher(db, pool)

    await dispatcher._run_iteration()

    stored = await repo.get_command(command_id)
    assert stored is not None
    assert stored.status == TelegramCommandStatus.PENDING
    assert stored.run_after is not None
    assert stored.error == "local throttling by flood_backoff, rpc=GetUsersRequest, not dispatched; retry in 600s"
    assert stored.result_payload["state"] == "waiting_flood_wait"
    assert stored.result_payload["refused_by"] == "flood_backoff"


async def test_dialogs_edit_message():
    pool = _mock_pool()
    c = _client_mock()
    c.edit_message = AsyncMock()
    pool.get_native_client_by_phone.return_value = (c, "+1")
    d = _dispatcher(pool=pool)
    r = await d._handle_dialogs_edit_message({"phone": "+1", "chat_id": -100, "message_id": 1, "text": "x"})
    assert r == {"phone": "+1"}  # an edit that went out adds nothing to the row
    pool.release_client.assert_awaited()


async def test_dialogs_edit_message_names_an_already_applied_text():
    """#2116: the handler's result is what the row keeps, so the note rides in it."""
    pool = _mock_pool()
    c = _client_mock()
    c.edit_message = AsyncMock(side_effect=MessageNotModifiedError(None))
    pool.get_native_client_by_phone.return_value = (c, "+1")
    d = _dispatcher(pool=pool)
    r = await d._handle_dialogs_edit_message({"phone": "+1", "chat_id": -100, "message_id": 1, "text": "x"})
    assert r == {"phone": "+1", "detail": "already applied — nothing to change"}
    pool.release_client.assert_awaited()


async def test_dialogs_draft_save():
    pool = _mock_pool()
    c = _client_mock()
    c.save_draft = AsyncMock(return_value=True)
    pool.get_native_client_by_phone.return_value = (c, "+1")
    d = _dispatcher(pool=pool)
    r = await d._handle_dialogs_draft_save(
        {"phone": "+1", "chat_id": "@ch", "text": "<b>bold</b>", "parse_mode": "html",
         "reply_to": None, "no_webpage": False}
    )
    assert r == {"phone": "+1"}
    pool.release_client.assert_awaited()


async def test_dialogs_draft_list():
    pool = _mock_pool()
    c = _client_mock()
    c.get_all_drafts = AsyncMock(return_value=MagicMock(updates=[]))
    pool.get_native_client_by_phone.return_value = (c, "+1")
    d = _dispatcher(pool=pool)
    r = await d._handle_dialogs_draft_list({"phone": "+1"})
    assert r == {"phone": "+1", "drafts": []}
    pool.release_client.assert_awaited()


async def test_dialogs_delete_message():
    pool = _mock_pool()
    c = _client_mock()
    c.delete_messages = AsyncMock()
    pool.get_native_client_by_phone.return_value = (c, "+1")
    d = _dispatcher(pool=pool)
    r = await d._handle_dialogs_delete_message({"phone": "+1", "chat_id": -100, "message_ids": [1, 2]})
    assert r["deleted"] == 2


async def test_dialogs_delete_message_journals_the_deletion():
    """#1950: the queued delete hands its db to the service — the deletion is
    journaled for the deleting account, in the chat's shape."""
    from telethon import types

    peer = types.PeerChannel(channel_id=555)
    pool = _mock_pool()
    c = _client_mock()
    c.get_entity = AsyncMock(return_value=peer)
    c.get_input_entity = AsyncMock(return_value=peer)
    c.delete_messages = AsyncMock()
    pool.get_native_client_by_phone.return_value = (c, "+1")
    record_many = AsyncMock()
    db = _mock_db()
    db.repos.observed_deletions.record_many = record_many
    d = _dispatcher(db=db, pool=pool)

    r = await d._handle_dialogs_delete_message({"phone": "+1", "chat_id": "@chat", "message_ids": [1, 2]})

    assert r == {"phone": "+1", "deleted": 2}
    record_many.assert_awaited_once_with("+1", -1000000000555, [1, 2])


async def test_dialogs_forward():
    pool = _mock_pool()
    c = _client_mock()
    c.forward_messages = AsyncMock()
    pool.get_native_client_by_phone.return_value = (c, "+1")
    d = _dispatcher(pool=pool)
    r = await d._handle_dialogs_forward_messages({
        "phone": "+1", "from_chat": -100, "to_chat": -200, "message_ids": [1],
    })
    assert r["forwarded"] == 1


async def test_dialogs_forward_counts_the_confirmed_messages():
    """#1974: the receipt says how many messages Telegram confirmed, not how many were asked for."""
    pool = _mock_pool()
    c = _client_mock()
    c.forward_messages = AsyncMock(return_value=[MagicMock(id=9)])
    pool.get_native_client_by_phone.return_value = (c, "+1")
    d = _dispatcher(pool=pool)
    r = await d._handle_dialogs_forward_messages({
        "phone": "+1", "from_chat": -100, "to_chat": -200, "message_ids": [1, 2],
    })
    assert r["forwarded"] == 1


async def test_dialogs_react_clear_passes_none_emoji_instead_of_normalizing_empty_string():
    """`clear: True` must clear the reaction (emoji=None), not error out.

    Regression (Codex, PR #1324 round 3): before this fix, the handler always
    called `normalize_outgoing_reaction_emoji(str(payload.get("emoji") or ""))`
    regardless of a `clear` flag; an empty string is not a supported reaction
    emoji, so `dialogs react --clear` handed off to a running worker always
    raised instead of clearing, even though the in-process handler already
    special-cases `clear` to pass `emoji=None`.
    """
    db = _react_db()
    pool = _mock_pool()
    pool.is_warming = MagicMock(return_value=False)
    d = _dispatcher(db=db, pool=pool)

    svc_patch, send_reaction = _patch_reaction_service(acquired_phone="+1")
    try:
        payload = {"phone": "+1", "chat_id": -100, "message_id": 1, "emoji": None, "clear": True}
        await d._handle_dialogs_react(payload)
        send_reaction.assert_awaited_once()
        assert _last_kwargs(send_reaction)["emoji"] is None
    finally:
        svc_patch.stop()


async def test_dialogs_react_waits_while_pool_is_warming():
    pool = _mock_pool()
    pool.is_warming = MagicMock(return_value=True)
    d = _dispatcher(pool=pool)

    with pytest.raises(TelegramCommandRetryLaterError, match="warm-up"):
        await d._handle_dialogs_react({"phone": "+1", "chat_id": -100, "message_id": 1, "emoji": "👍"})

    pool.get_native_client_by_phone.assert_not_awaited()


async def test_dialogs_react_waits_when_account_is_flooded():
    db = _mock_db()
    db.get_account_summaries.return_value = [
        AccountSummary(
            id=1,
            phone="+1",
            session_status=AccountSessionStatus.OK,
            is_active=True,
            flood_wait_until=datetime.now(timezone.utc) + timedelta(minutes=1),
        )
    ]
    pool = _mock_pool()
    pool.is_warming = MagicMock(return_value=False)
    d = _dispatcher(db=db, pool=pool)

    with pytest.raises(TelegramCommandRetryLaterError, match="flood-waited"):
        await d._handle_dialogs_react({"phone": "+1", "chat_id": -100, "message_id": 1, "emoji": "👍"})

    pool.get_native_client_by_phone.assert_not_awaited()


async def test_reaction_min_interval_uses_configured_setting():
    db = _mock_db()
    db.get_setting.return_value = "5"
    pool = _mock_pool()
    pool.is_warming = MagicMock(return_value=False)
    d = _dispatcher(db=db, pool=pool)
    # A reaction just went out for this phone — only ~5s spacing should be enforced now.
    d._last_reaction_at_monotonic["+1"] = time.monotonic()

    with pytest.raises(TelegramCommandRetryLaterError, match="waiting") as exc_info:
        await d._ensure_reaction_can_run("+1")

    payload = exc_info.value.result_payload
    assert payload is not None
    assert payload["state"] == "waiting_rate_limit"
    # 5s window (not the old 30s): remaining is at most the configured interval.
    assert payload["retry_after_sec"] <= 5


async def test_reaction_min_interval_clamps_below_floor():
    db = _mock_db()
    db.get_setting.return_value = "0"
    pool = _mock_pool()
    pool.is_warming = MagicMock(return_value=False)
    d = _dispatcher(db=db, pool=pool)

    # 0 is clamped up to the 1s floor, so the interval reader never returns 0.
    assert await d._reaction_min_interval() == mod.REACTION_MIN_INTERVAL_FLOOR_SEC


async def test_reaction_min_interval_falls_back_on_garbage():
    db = _mock_db()
    db.get_setting.return_value = "abc"
    pool = _mock_pool()
    pool.is_warming = MagicMock(return_value=False)
    d = _dispatcher(db=db, pool=pool)

    assert await d._reaction_min_interval() == mod.DEFAULT_REACTION_MIN_INTERVAL_SEC


async def test_reaction_min_interval_clamps_above_ceiling():
    db = _mock_db()
    db.get_setting.return_value = "9999"
    pool = _mock_pool()
    pool.is_warming = MagicMock(return_value=False)
    d = _dispatcher(db=db, pool=pool)

    assert await d._reaction_min_interval() == mod.REACTION_MIN_INTERVAL_CEILING_SEC


async def test_run_loop_requeues_handled_flood_wait():
    db = _mock_db()
    command = TelegramCommand(
        id=9,
        command_type="dialogs.react",
        payload={"phone": "+1", "chat_id": -100, "message_id": 1, "emoji": "👍"},
    )
    db.repos.telegram_commands.claim_next_command = AsyncMock(return_value=command)
    d = _dispatcher(db=db)
    info = FloodWaitInfo(
        operation="telegram_send_reaction",
        phone="+1",
        wait_seconds=21,
        next_available_at_utc=datetime.now(timezone.utc) + timedelta(seconds=21),
        detail="Flood wait 21s for +1",
    )
    d._dispatch = AsyncMock(side_effect=HandledFloodWaitError(info))

    async def _update_and_stop(*args, **kwargs):
        d._stop_event.set()

    db.repos.telegram_commands.update_command = AsyncMock(side_effect=_update_and_stop)
    update_safely = AsyncMock(side_effect=d._update_command_safely)
    d._update_command_safely = update_safely

    await d._run_loop()

    db.repos.telegram_commands.update_command.assert_awaited_once()
    kwargs = _last_kwargs(db.repos.telegram_commands.update_command)
    assert kwargs["status"] == TelegramCommandStatus.PENDING
    assert kwargs["run_after"] == info.next_available_at_utc + timedelta(seconds=1)
    assert kwargs["error"] == "Flood wait 21s for +1"
    assert kwargs["result_payload"] == {
        "state": "waiting_flood_wait",
        "operation": "telegram_send_reaction",
        "phone": "+1",
        "wait_seconds": 21,
        "next_available_at_utc": info.next_available_at_utc.isoformat(),
        # RPC attribution (#1828); None here — this info carries no guard metadata.
        "rpc": None,
        "source": None,
        "delivery_state": None,
    }
    assert _last_kwargs(update_safely)["log_action"] == "pending after flood-wait"


# --- a FloodWait around the queue: a deferral keeps the command (#2069, #2082) ---
#
# One rule for every way an account can be unavailable: what was not dispatched is
# not failed. The command keeps its payload, waits for the deadline and runs then —
# and a newer arrival never pushes a due command back.


async def test_run_loop_keeps_a_command_refused_by_a_local_guard():
    """#2069: a local refusal — the session owner's guard held the request before
    anything left — is a deferral with its own deadline, not a terminal failure.
    The row used to end ``failed`` with ``run_after=NULL`` and the edit was lost."""
    db = _mock_db()
    command = TelegramCommand(
        id=12,
        command_type="dialogs.edit_message",
        payload={"phone": "+1", "chat_id": -100, "message_id": 7, "text": "new"},
    )
    db.repos.telegram_commands.claim_next_command = AsyncMock(return_value=command)
    d = _dispatcher(db=db)
    refused_at = datetime.now(timezone.utc)
    d._dispatch = AsyncMock(
        side_effect=TelegramRpcDeferredError(
            "+1", "dialogs_edit_message", 179.0, "EditMessageRequest", budget="flood_backoff"
        )
    )

    async def _update_and_stop(*args, **kwargs):
        d._stop_event.set()

    db.repos.telegram_commands.update_command = AsyncMock(side_effect=_update_and_stop)
    update_safely = AsyncMock(side_effect=d._update_command_safely)
    d._update_command_safely = update_safely

    await d._run_loop()

    kwargs = _last_kwargs(update_safely)
    assert kwargs["status"] == TelegramCommandStatus.PENDING
    assert kwargs["payload"] == command.payload
    # The cause rides the row: which limiter, which RPC, that nothing left, until when.
    assert kwargs["error"] == (
        "local throttling by flood_backoff, rpc=EditMessageRequest, not dispatched; retry in 179s"
    )
    run_after = kwargs["run_after"]
    assert timedelta(seconds=179) <= run_after - refused_at <= timedelta(seconds=181)
    assert kwargs["result_payload"] == {
        "state": "waiting_flood_wait",
        "phone": "+1",
        "refused_by": "flood_backoff",
        "rpc": "EditMessageRequest",
        "retry_after_sec": 179.0,
        "next_available_at_utc": (run_after - timedelta(seconds=1)).isoformat(),
        "delivery_state": "not_sent",
    }


async def test_a_refused_command_waits_for_its_deadline_and_keeps_its_payload(db, monkeypatch):
    """#2069 end to end on the queue rows: nothing reaches Telegram before the
    deadline, and the command that runs after it is the same one, payload intact."""
    repo = db.repos.telegram_commands
    payload = {"phone": "+1", "chat_id": -100, "message_id": 7, "text": "new"}
    command_id = await repo.create_command(
        TelegramCommand(command_type="dialogs.edit_message", payload=payload)
    )
    d = TelegramCommandDispatcher(db, _mock_pool())
    d._dispatch = AsyncMock(side_effect=TelegramRateLimitedError("+1", "flood_wait", 600.0))

    await d._run_iteration()

    stored = await repo.get_command(command_id)
    assert stored is not None
    assert stored.status == TelegramCommandStatus.PENDING
    assert stored.payload == payload
    assert stored.run_after is not None
    deadline = stored.run_after
    assert await repo.claim_next_command() is None  # before the deadline

    class _Later(datetime):
        @classmethod
        def now(cls, tz=None):
            return deadline

    monkeypatch.setattr(commands_repo, "datetime", _Later)

    claimed = await repo.claim_next_command()
    assert claimed is not None
    assert claimed.id == command_id
    assert claimed.payload == payload


async def _refused_edit_due_again(db, monkeypatch):
    """The #2116 scene on real rows: a ``dialogs.edit_message`` the session owner's
    guard refused — the row waits with a deadline — read at the moment it is due
    again. The real handler and service run; only the transport is a mock. Returns
    the repository, the dispatcher, the transport mock and the command id."""
    repo = db.repos.telegram_commands
    client = _client_mock()
    client.edit_message = AsyncMock(
        side_effect=TelegramRpcDeferredError(
            "+1", "dialogs_edit_message", 600.0, "EditMessageRequest", budget="flood_backoff"
        )
    )
    pool = _mock_pool()
    pool.get_native_client_by_phone.return_value = (client, "+1")
    dispatcher = TelegramCommandDispatcher(db, pool)
    command_id = await repo.create_command(
        TelegramCommand(
            command_type="dialogs.edit_message",
            payload={"phone": "+1", "chat_id": -100, "message_id": 7, "text": "same"},
        )
    )
    await dispatcher._run_iteration()
    deferred = await repo.get_command(command_id)
    assert deferred is not None
    assert deferred.status == TelegramCommandStatus.PENDING
    deadline = deferred.run_after
    assert deadline is not None

    class _Later(datetime):
        @classmethod
        def now(cls, tz=None):
            return deadline

    monkeypatch.setattr(commands_repo, "datetime", _Later)
    return repo, dispatcher, client, command_id


async def test_a_deferred_edit_whose_text_is_already_on_the_message_succeeds(db, monkeypatch):
    """#2116 end to end: while this edit waited for the guard, another command brought
    the message to the requested text. Telegram then answers "not modified"; the row
    used to end ``failed`` although the goal was reached. It is ``succeeded`` and
    says what happened, on the row and with nothing left of the refusal."""
    repo, dispatcher, client, command_id = await _refused_edit_due_again(db, monkeypatch)
    # The wait is over; another command has brought the message to the requested text.
    client.edit_message.side_effect = MessageNotModifiedError(None)

    await dispatcher._run_iteration()

    stored = await repo.get_command(command_id)
    assert stored is not None
    assert stored.status == TelegramCommandStatus.SUCCEEDED
    assert stored.error is None
    assert stored.run_after is None
    assert stored.result_payload == {"phone": "+1", "detail": "already applied — nothing to change"}
    assert client.edit_message.await_count == 2  # refused once, answered "not modified" once


@pytest.mark.parametrize(
    "refusal, reason",
    [
        (MessageIdInvalidError(None), "The specified message ID is invalid"),
        (ChatWriteForbiddenError(None), "You can't write in this chat"),
    ],
    ids=["message-deleted", "no-rights"],
)
async def test_a_deferred_edit_a_real_refusal_still_fails(db, monkeypatch, refusal, reason):
    """#2116: only "not modified" is a success. A message deleted during the wait or
    a missing right ends the row ``failed`` with Telegram's reason and no note."""
    repo, dispatcher, client, command_id = await _refused_edit_due_again(db, monkeypatch)
    client.edit_message.side_effect = refusal

    await dispatcher._run_iteration()

    stored = await repo.get_command(command_id)
    assert stored is not None
    assert stored.status == TelegramCommandStatus.FAILED
    assert stored.error is not None
    assert reason in stored.error
    assert "detail" not in (stored.result_payload or {})


async def test_run_loop_executes_a_due_deferred_command_amid_new_arrivals(db):
    """#2082: a command deferred by a FloodWait is due again, and one fresh command
    arrives before every dispatcher pass. The due one goes first: the sort used to
    put every never-deferred row ahead of it, so it waited as long as arrivals
    lasted — and would have been delivered twice had it gone out with a retry.

    The commands are of a type off the step journal: one on it (`dialogs.send`)
    goes to its handler with the journal, past the `_dispatch` double of this test."""
    repo = db.repos.telegram_commands
    d = TelegramCommandDispatcher(db, _mock_pool())
    executed: list[dict] = []

    async def _dispatch(command_type, payload):
        executed.append(payload)
        return {}

    d._dispatch = _dispatch
    deferred_id = await repo.create_command(
        TelegramCommand(
            command_type="dialogs.react",
            payload={"n": 0},
            run_after=datetime.now(timezone.utc) - timedelta(seconds=1),
        )
    )
    for n in range(1, 6):
        await repo.create_command(TelegramCommand(command_type="dialogs.react", payload={"n": n}))
        await d._run_iteration()

    assert executed[0] == {"n": 0}
    stored = await repo.get_command(deferred_id)
    assert stored is not None
    assert stored.status == TelegramCommandStatus.SUCCEEDED  # delivered once
    assert executed.count({"n": 0}) == 1


@pytest.mark.parametrize("status_update_landed", [True, False], ids=["graceful-stop", "status-update-lost"])
async def test_a_send_the_worker_was_stopped_from_is_not_sent_again(db, monkeypatch, status_update_landed):
    """#2067 end to end on the queue rows: the worker goes down after Telegram took the
    message and before the command could store its result — a graceful stop whose status
    update landed, and the live case where it did not and the row stayed RUNNING until the
    next start. Either way the next worker does not send the same text twice."""
    repo = db.repos.telegram_commands
    command_id = await repo.create_command(
        TelegramCommand(command_type="dialogs.send", payload={"phone": "+1", "recipient": 5, "text": "hello"})
    )
    delivered: list[str] = []
    out_the_door = asyncio.Event()
    settled = asyncio.Event()  # the next worker either finds the queue empty or sends again

    class _Transport:
        def __init__(self, pool, db=None):
            pass

        async def send_message(self, *, phone, recipient, text, before_send=None, **_options):
            # The service layer's seam (#2141): the step is marked where its request leaves.
            if before_send is not None:
                await before_send()
            delivered.append(text)
            if len(delivered) == 2:
                settled.set()
            out_the_door.set()
            await asyncio.sleep(3600)  # the message is out; its result never gets stored

    monkeypatch.setattr(dialogs_mixin, "TelegramActionService", _Transport)
    real_update = repo.update_command
    if not status_update_landed:
        async def busy(*_args, **_kwargs):
            raise DatabaseBusyError("Database is busy")

        monkeypatch.setattr(repo, "update_command", busy)
    first = TelegramCommandDispatcher(db, _mock_pool())
    await first.start()
    try:
        async with asyncio.timeout(5):
            await out_the_door.wait()
    finally:
        await first.stop()
    monkeypatch.setattr(repo, "update_command", real_update)

    stored = await repo.get_command(command_id)
    assert stored is not None
    assert delivered == ["hello"]
    if status_update_landed:
        assert stored.status == TelegramCommandStatus.FAILED
    else:
        assert stored.status == TelegramCommandStatus.RUNNING  # what the next start finds
        assert await repo.reset_running_on_startup() == 1  # the worker's startup recovery

    claims: list[TelegramCommand | None] = []
    real_claim = repo.claim_next_command

    async def counted_claim():
        claimed = await real_claim()
        claims.append(claimed)
        if claimed is None:
            settled.set()
        return claimed

    monkeypatch.setattr(repo, "claim_next_command", counted_claim)
    second = TelegramCommandDispatcher(db, _mock_pool())
    await second.start()
    try:
        async with asyncio.timeout(5):
            await settled.wait()
    finally:
        await second.stop()

    assert delivered == ["hello"]
    assert claims == [None]  # the next worker found nothing to run


async def test_run_loop_marks_invalid_reaction_failed_without_calling_telegram():
    db = _mock_db()
    command = TelegramCommand(
        id=10,
        command_type="dialogs.react",
        payload={"phone": "+1", "chat_id": -100, "message_id": 1, "emoji": "✅"},
    )
    db.repos.telegram_commands.claim_next_command = AsyncMock(return_value=command)
    pool = _mock_pool()
    d = _dispatcher(db=db, pool=pool)

    async def _update_and_stop(*args, **kwargs):
        d._stop_event.set()

    db.repos.telegram_commands.update_command = AsyncMock(side_effect=_update_and_stop)

    await d._run_loop()

    pool.get_native_client_by_phone.assert_not_awaited()
    kwargs = _last_kwargs(db.repos.telegram_commands.update_command)
    assert kwargs["status"] == TelegramCommandStatus.FAILED
    assert kwargs["result_payload"]["state"] == "invalid_reaction"
    assert kwargs["result_payload"]["emoji"] == "✅"


async def test_run_loop_survives_non_busy_claim_error():
    """Regression #1234: a non-busy exception while claiming (non-retryable
    OperationalError, row→model conversion failure on a corrupted queue row)
    must not kill the dispatcher task — a dead loop leaves every command
    PENDING forever while the worker heartbeat keeps publishing. The loop must
    back off and then claim/dispatch the next command."""
    db = _mock_db()
    command = TelegramCommand(id=11, command_type="no_such_handler", payload={})
    claim = AsyncMock(side_effect=[ValueError("corrupted row"), command])
    db.repos.telegram_commands.claim_next_command = claim
    d = _dispatcher(db=db)

    async def _update_and_stop(*args, **kwargs):
        d._stop_event.set()

    db.repos.telegram_commands.update_command = AsyncMock(side_effect=_update_and_stop)

    await d._run_loop()

    assert claim.await_count == 2
    db.repos.telegram_commands.update_command.assert_awaited_once()
    kwargs = _last_kwargs(db.repos.telegram_commands.update_command)
    assert kwargs["status"] == TelegramCommandStatus.FAILED


async def test_run_loop_survives_command_row_with_corrupted_created_at(db):
    """End-to-end #1234 trigger: a queue row whose created_at is not ISO makes
    claim_next_command raise (parse_datetime → ValueError in _to_command) right
    after the PENDING→RUNNING commit. The dispatcher must skip the poison row
    and keep serving the rest of the queue instead of dying with every
    remaining command PENDING."""
    await db.execute_write(
        "INSERT INTO telegram_commands (command_type, payload, status, created_at) VALUES (?, ?, ?, ?)",
        ("dialogs.poison_row", "{}", "pending", "not-a-date"),
    )
    good_id = await db.repos.telegram_commands.create_command(
        TelegramCommand(command_type="no_such_handler", payload={})
    )
    d = TelegramCommandDispatcher(db, _mock_pool())
    updates: list[tuple[tuple, dict]] = []

    async def _update_and_stop(*args, **kwargs):
        d._stop_event.set()

    real_update = db.repos.telegram_commands.update_command

    async def _update_and_stop_recording(*args, **kwargs):
        updates.append((args, kwargs))
        d._stop_event.set()
        await real_update(*args, **kwargs)

    db.repos.telegram_commands.update_command = _update_and_stop_recording

    await d._run_loop()

    assert len(updates) == 1
    assert updates[0][0][0] == good_id
    assert updates[0][1]["status"] == TelegramCommandStatus.FAILED
    # The poison row was claimed (flipped RUNNING) before the conversion
    # failed; it must not re-enter or block the queue afterwards.
    rows = await db.execute_fetchall(
        "SELECT status FROM telegram_commands WHERE command_type = 'dialogs.poison_row'"
    )
    assert [r["status"] for r in rows] == ["running"]


# ---------------------------------------------------------------------------
# Per-phone reaction rate-limit: real enforcement, key consistency, and the
# memory-growth guard (#1030, epic #1024 tier-1).
# ---------------------------------------------------------------------------


def _react_db(*, min_interval: str = "30"):
    """A mock DB whose only relevant behaviour is the reaction-interval setting
    and an empty account list (so the flood-wait gate is a no-op)."""
    db = _mock_db()
    db.get_setting.return_value = min_interval
    db.get_account_summaries.return_value = []
    db.get_accounts.return_value = []
    return db


def _patch_reaction_service(acquired_phone: str):
    """Patch TelegramActionService in the dialogs mixin so send_reaction reports
    ``acquired_phone`` (the phone the pool actually handed out, which the pool is
    free to normalise) regardless of the requested phone.

    Returns ``(patcher, send_reaction_mock)``; the patcher is already started and
    the caller must ``.stop()`` it when done.
    """
    svc_patch = patch("tg_agent.services.dispatcher.dialogs_mixin.TelegramActionService")
    svc_cls = svc_patch.start()
    send_reaction = AsyncMock(return_value=MagicMock(phone=acquired_phone))
    svc_cls.return_value.send_reaction = send_reaction
    return svc_patch, send_reaction


async def test_reaction_rate_limit_enforced_after_a_successful_reaction():
    """A second reaction within the interval is delayed, not sent (#1030).

    The existing suite seeds ``_last_reaction_at_monotonic`` by hand; this drives
    the real handler so the success path that records the timestamp is exercised
    end-to-end. The first reaction goes out; the second (immediate) one must be
    bounced to PENDING with run_after instead of hitting Telegram again.
    """
    db = _react_db(min_interval="30")
    pool = _mock_pool()
    pool.is_warming = MagicMock(return_value=False)
    d = _dispatcher(db=db, pool=pool)

    svc_patch, send_reaction = _patch_reaction_service(acquired_phone="+1")
    try:
        payload = {"phone": "+1", "chat_id": -100, "message_id": 1, "emoji": "👍"}
        await d._handle_dialogs_react(payload)
        assert send_reaction.await_count == 1

        with pytest.raises(TelegramCommandRetryLaterError, match="rate limit"):
            await d._handle_dialogs_react({**payload, "message_id": 2})
        # The blocked reaction must NOT have reached Telegram.
        assert send_reaction.await_count == 1
    finally:
        svc_patch.stop()


async def test_reaction_rate_limit_keyed_by_requested_phone_not_normalized():
    """Rate-limit must hold even when the pool normalises the phone (#1030).

    Bug: ``_handle_dialogs_react`` recorded the last-reaction time under the
    phone the *pool returned* (``result.phone``), while ``_ensure_reaction_can_run``
    reads under the phone from the *payload*. When the pool hands back a
    normalised phone (``"+1"`` requested, ``"1"`` acquired), the write and the
    read land on different keys, so the gate never sees the prior reaction and
    the next one fires immediately — defeating the per-phone FloodWait guard.
    """
    db = _react_db(min_interval="30")
    pool = _mock_pool()
    pool.is_warming = MagicMock(return_value=False)
    d = _dispatcher(db=db, pool=pool)

    # Pool acquires under a normalised phone that differs from the request.
    svc_patch, send_reaction = _patch_reaction_service(acquired_phone="1")
    try:
        payload = {"phone": "+1", "chat_id": -100, "message_id": 1, "emoji": "👍"}
        await d._handle_dialogs_react(payload)
        assert send_reaction.await_count == 1

        # Same requested phone, immediately again — must be rate-limited.
        with pytest.raises(TelegramCommandRetryLaterError, match="rate limit"):
            await d._handle_dialogs_react({**payload, "message_id": 2})
        assert send_reaction.await_count == 1, (
            "second reaction slipped past the rate-limit because the timestamp "
            "was keyed by the normalised acquired phone, not the requested one"
        )
    finally:
        svc_patch.stop()


async def test_reaction_timestamps_do_not_grow_unbounded():
    """Stale per-phone reaction timestamps are pruned (#1030 memory leak).

    ``_last_reaction_at_monotonic`` is an in-memory dict keyed by phone with no
    eviction: every distinct phone that ever reacted left a permanent entry, so
    a long-lived worker reacting across many accounts grows it without bound.
    Entries older than the rate-limit window carry no information (the gate would
    let that phone react anyway), so they must be evicted. This is not a DB
    ledger — pruning a stale monotonic timestamp changes no idempotency state.
    """
    db = _react_db(min_interval="30")
    pool = _mock_pool()
    pool.is_warming = MagicMock(return_value=False)
    d = _dispatcher(db=db, pool=pool)

    now = time.monotonic()
    # 500 phones reacted long ago (well past any sane interval ceiling).
    for i in range(500):
        d._last_reaction_at_monotonic[f"+{i}"] = now - 100_000
    # One phone reacted just now — its entry is still meaningful.
    d._last_reaction_at_monotonic["+recent"] = now

    svc_patch, _ = _patch_reaction_service(acquired_phone="+fresh")
    try:
        await d._handle_dialogs_react(
            {"phone": "+fresh", "chat_id": -100, "message_id": 1, "emoji": "👍"}
        )
    finally:
        svc_patch.stop()

    tracked = d._last_reaction_at_monotonic
    assert len(tracked) < 500, (
        f"reaction timestamp map is not pruned (size={len(tracked)}); stale "
        "per-phone entries accumulate forever"
    )
    # The recently-active phone and the just-reacted one are retained.
    assert "+recent" in tracked
    assert "+fresh" in tracked


async def test_reaction_bookkeeping_failure_does_not_fail_an_already_sent_reaction():
    """Post-send rate-limit bookkeeping must not fail a sent reaction (#1030).

    ``_handle_dialogs_react`` sends the reaction (an irreversible Telegram side
    effect) *before* recording it. Recording now reads the live interval setting
    from the DB to prune stale entries; if that read raises after the reaction
    already went out, the exception would bubble to ``_run_loop`` and the command
    would be persisted FAILED — so a retry/recovery re-sends a reaction Telegram
    already saw. The bookkeeping is best-effort: a settings read that blows up
    must not undo a completed send. The in-memory timestamp is still recorded so
    the rate-limit gate keeps working.
    """
    db = _react_db(min_interval="30")
    # The interval read (used only for pruning) fails after the send succeeded.
    db.get_setting.side_effect = RuntimeError("settings DB unavailable")
    pool = _mock_pool()
    pool.is_warming = MagicMock(return_value=False)
    d = _dispatcher(db=db, pool=pool)

    svc_patch, send_reaction = _patch_reaction_service(acquired_phone="+1")
    try:
        result = await d._handle_dialogs_react(
            {"phone": "+1", "chat_id": -100, "message_id": 1, "emoji": "👍"}
        )
    finally:
        svc_patch.stop()

    # The reaction was sent once and the handler returned success, not an error.
    assert send_reaction.await_count == 1
    assert result == {"phone": "+1"}
    # The timestamp is still recorded so the gate enforces spacing next time.
    assert "+1" in d._last_reaction_at_monotonic


# ---------------------------------------------------------------------------
# Phone-bound isolation: a command for account X must run on X's client, two
# commands for different phones must run on different clients, and a command
# with no phone must fail loudly rather than silently mis-route (#1030).
# ---------------------------------------------------------------------------


class _PhoneRoutingClient:
    """A per-phone fake Telethon client that records the phone it belongs to."""

    def __init__(self, phone: str):
        self.phone = phone
        self.sent: list[tuple[object, str]] = []

    async def get_entity(self, identifier):
        return MagicMock(id=identifier, _client_phone=self.phone)

    async def get_input_entity(self, identifier):
        return MagicMock(id=identifier, _client_phone=self.phone)

    async def send_message(self, entity, text, **kwargs):
        # Tag every send with the owning phone so the test can assert isolation.
        # kwargs mirror the real Telethon signature (link_preview etc.).
        self.sent.append((entity, text))
        return MagicMock(id=len(self.sent), _client_phone=self.phone)


class _PhoneRoutingPool:
    """Pool double that hands back a *distinct* client per phone.

    A real class (not MagicMock) so ``explicit_pool_method`` recognises
    ``get_native_client_by_phone`` as implemented and ``TelegramActionService``
    routes through it — proving the requested phone selects the right client.
    """

    def __init__(self, clients: dict[str, _PhoneRoutingClient]):
        self._clients = clients
        self.acquired: list[str] = []
        self.released: list[str] = []

    async def get_native_client_by_phone(self, phone, *, wait_for_flood=False):
        client = self._clients.get(phone)
        if client is None:
            return None
        self.acquired.append(phone)
        return client, phone

    def release_client(self, phone):
        self.released.append(phone)


async def test_dialogs_send_routes_to_the_clients_own_phone():
    """A send for +1 must go out on +1's client, never another account's (#1030)."""
    client_a = _PhoneRoutingClient("+1")
    client_b = _PhoneRoutingClient("+2")
    pool = _PhoneRoutingPool({"+1": client_a, "+2": client_b})
    d = _dispatcher(pool=pool)

    result = await d._handle_dialogs_send({"phone": "+1", "recipient": -100, "text": "hi"})

    assert result["phone"] == "+1"
    assert len(client_a.sent) == 1, "the +1 client must be the one that sent"
    assert client_b.sent == [], "the +2 client must not have been touched"
    assert pool.released == ["+1"], "the acquired client must be released"


async def test_concurrent_sends_for_distinct_phones_use_distinct_clients():
    """Two sends for different phones at once each hit their own client (#1030).

    Guards against the dispatcher cross-wiring accounts under concurrency — a
    +1 command sending through +2's session would post to the wrong account.
    """
    client_a = _PhoneRoutingClient("+1")
    client_b = _PhoneRoutingClient("+2")
    pool = _PhoneRoutingPool({"+1": client_a, "+2": client_b})
    d = _dispatcher(pool=pool)

    await asyncio.gather(
        d._handle_dialogs_send({"phone": "+1", "recipient": -100, "text": "from-1"}),
        d._handle_dialogs_send({"phone": "+2", "recipient": -200, "text": "from-2"}),
    )

    assert [text for _, text in client_a.sent] == ["from-1"]
    assert [text for _, text in client_b.sent] == ["from-2"]
    assert sorted(pool.acquired) == ["+1", "+2"]


async def test_dialogs_send_missing_phone_fails_loudly():
    """A phone-bound command with no phone must raise, not run on a random client.

    The handler reads ``payload["phone"]`` directly, so a missing phone is a
    hard KeyError — surfaced to ``_run_loop`` as a FAILED command rather than
    silently sending from whichever account the pool happens to pick (#1030).
    """
    pool = _PhoneRoutingPool({"+1": _PhoneRoutingClient("+1")})
    d = _dispatcher(pool=pool)

    with pytest.raises(KeyError):
        await d._handle_dialogs_send({"recipient": -100, "text": "orphan"})

    assert pool.acquired == [], "no client should have been acquired without a phone"


async def test_run_loop_marks_missing_phone_command_failed_not_silent():
    """A command with no phone is recorded FAILED, never silently dropped (#1030).

    The poll loop must convert the handler's KeyError into a FAILED status (so an
    operator sees the bad command) instead of letting it kill the loop or pass
    unnoticed.
    """
    db = _mock_db()
    command = TelegramCommand(
        id=11,
        command_type="dialogs.send",
        payload={"recipient": -100, "text": "no phone here"},
    )
    db.repos.telegram_commands.claim_next_command = AsyncMock(return_value=command)
    d = _dispatcher(db=db, pool=_PhoneRoutingPool({}))

    async def _update_and_stop(*args, **kwargs):
        d._stop_event.set()

    db.repos.telegram_commands.update_command = AsyncMock(side_effect=_update_and_stop)

    await d._run_loop()

    db.repos.telegram_commands.update_command.assert_awaited_once()
    kwargs = _last_kwargs(db.repos.telegram_commands.update_command)
    assert kwargs["status"] == TelegramCommandStatus.FAILED
    assert "phone" in kwargs["error"]


async def test_dialogs_mark_read():
    pool = _mock_pool()
    c = _client_mock()
    c.send_read_acknowledge = AsyncMock()
    pool.get_native_client_by_phone.return_value = (c, "+1")
    d = _dispatcher(pool=pool)
    r = await d._handle_dialogs_mark_read({"phone": "+1", "chat_id": -100})
    assert r["phone"] == "+1"


async def test_dialogs_kick():
    pool = _mock_pool()
    c = _client_mock()
    c.kick_participant = AsyncMock()
    pool.get_native_client_by_phone.return_value = (c, "+1")
    d = _dispatcher(pool=pool)
    r = await d._handle_dialogs_kick({"phone": "+1", "chat_id": -100, "user_id": 42})
    assert r["phone"] == "+1"


async def test_dialogs_membership_writes_pass_the_payload_to_the_service():
    """``dialogs.add_member`` / ``dialogs.export_invite`` (#2301): the payload's fields as the
    service takes them — the limits unconverted, for the service to judge — and the link it
    exports comes back."""
    d = _dispatcher()
    with patch.object(dialogs_mixin, "TelegramActionService") as service:
        service.return_value.add_member = AsyncMock(return_value=SimpleNamespace(phone="+1"))
        service.return_value.export_invite = AsyncMock(
            return_value=SimpleNamespace(phone="+1", link="https://t.me/+link")
        )

        added = await d._handle_dialogs_add_member({"phone": "+1", "chat_id": -100, "user_id": 42})
        exported = await d._handle_dialogs_export_invite(
            {"phone": "+1", "chat_id": -100, "title": "QA", "expire_date": "2026-12-20T12:00:00Z", "usage_limit": 5}
        )
        bare = await d._handle_dialogs_export_invite({"phone": "+1", "chat_id": -100, "title": ""})

    assert added == {"phone": "+1"}
    assert exported == {"phone": "+1", "link": "https://t.me/+link"}
    assert bare == {"phone": "+1", "link": "https://t.me/+link"}
    service.return_value.add_member.assert_awaited_once_with(phone="+1", chat_id=-100, user_id=42)
    assert service.return_value.export_invite.await_count == 2
    service.return_value.export_invite.assert_any_await(
        phone="+1", chat_id=-100, title="QA", expire_date="2026-12-20T12:00:00Z", usage_limit=5,
        before_send=None,
    )
    service.return_value.export_invite.assert_any_await(
        phone="+1", chat_id=-100, title=None, expire_date=None, usage_limit=None, before_send=None
    )


async def test_a_queued_export_marks_its_step_where_the_request_leaves():
    """On the step journal (#2141): the handler hands the service the hook that marks the
    ``export_invite`` step, and a run that stopped after it left is not run again."""
    d = _dispatcher()
    steps = cast(Any, SimpleNamespace())
    hook = AsyncMock()
    with (
        patch.object(dialogs_mixin, "TelegramActionService") as service,
        patch.object(dialogs_mixin, "leaving", return_value=hook) as leaving,
    ):
        service.return_value.export_invite = AsyncMock(return_value=SimpleNamespace(phone="+1", link="l"))

        await d._handle_dialogs_export_invite({"phone": "+1", "chat_id": -100}, steps)

    leaving.assert_called_once_with(steps, "export_invite")
    service.return_value.export_invite.assert_awaited_once_with(
        phone="+1", chat_id=-100, title=None, expire_date=None, usage_limit=None, before_send=hook
    )


async def test_dialogs_kick_names_a_user_who_is_not_in_the_chat():
    """#2325: the kick of a user who is not in the chat sends nothing, and the note rides in
    the row's result the way #2116's does."""
    pool = _mock_pool()
    c = _client_mock()
    c.get_participant = AsyncMock(side_effect=UserNotParticipantError(None))
    c.kick_participant = AsyncMock()
    pool.get_native_client_by_phone.return_value = (c, "+1")
    d = _dispatcher(pool=pool)
    r = await d._handle_dialogs_kick({"phone": "+1", "chat_id": -100, "user_id": 42})
    assert r == {"phone": "+1", "detail": "is not a member of -100 — nothing to change"}
    c.kick_participant.assert_not_awaited()


async def test_dialogs_archive_unarchive():
    pool = _mock_pool()
    c = _client_mock()
    c.edit_folder = AsyncMock()
    pool.get_native_client_by_phone.return_value = (c, "+1")
    d = _dispatcher(pool=pool)
    assert (await d._handle_dialogs_archive({"phone": "+1", "chat_id": -100}))["folder_id"] == 1
    assert (await d._handle_dialogs_unarchive({"phone": "+1", "chat_id": -100}))["folder_id"] == 0


async def test_dialogs_participants():
    db = _mock_db()
    pool = _mock_pool()
    c = _client_mock()
    p = MagicMock(id=1, first_name="A", last_name="B", username="u")
    c.get_participants = AsyncMock(return_value=[p])
    pool.get_native_client_by_phone.return_value = (c, "+1")
    d = _dispatcher(db=db, pool=pool)
    r = await d._handle_dialogs_participants({"phone": "+1", "chat_id": -100, "limit": 10, "search": ""})
    assert r["total"] == 1


async def test_dialogs_participants_search_no_cache():
    db = _mock_db()
    pool = _mock_pool()
    c = _client_mock()
    c.get_participants = AsyncMock(return_value=[])
    pool.get_native_client_by_phone.return_value = (c, "+1")
    d = _dispatcher(db=db, pool=pool)
    r = await d._handle_dialogs_participants({"phone": "+1", "chat_id": -100, "search": "x"})
    assert "participants" in r
    db.repos.runtime_snapshots.upsert_snapshot.assert_not_awaited()


async def test_dialogs_read_history_prunes_expired_snapshots_on_write():
    """Every dialogs_history write also sweeps expired rows for scopes nobody
    revisited (orphans that the web-layer's read-triggered delete_snapshot alone
    would never reach) — cycle-review #1299 round 3."""
    from datetime import datetime, timezone

    from tg_agent.models import DIALOGS_HISTORY_SNAPSHOT_TTL_SECONDS

    db = _mock_db()
    db.repos.runtime_snapshots.prune_expired = AsyncMock(return_value=2)
    pool = _mock_pool()
    d = _dispatcher(db=db, pool=pool)

    svc_patch = patch("tg_agent.services.dispatcher.dialogs_mixin.TelegramActionService")
    svc_cls = svc_patch.start()
    try:
        message = MagicMock(
            model_dump=MagicMock(return_value={"id": 1, "text": "hi"}),
            date=datetime.now(timezone.utc),
        )
        svc_cls.return_value.read_history = AsyncMock(
            return_value=MagicMock(phone="+1", dialog_id=-100, messages=[message])
        )
        r = await d._handle_dialogs_read_history({"phone": "+1", "chat_id": -100})
    finally:
        svc_patch.stop()

    assert r["total"] == 1
    db.repos.runtime_snapshots.upsert_snapshot.assert_awaited_once()
    db.repos.runtime_snapshots.prune_expired.assert_awaited_once_with(
        "dialogs_history", DIALOGS_HISTORY_SNAPSHOT_TTL_SECONDS
    )


async def test_channels_add_identifier():
    pool = _mock_pool()
    db = _mock_db()
    pool.resolve_channel.return_value = {"channel_id": -100, "title": "T", "username": "t", "channel_type": "channel"}
    pool.fetch_channel_meta.return_value = {"about": "a", "linked_chat_id": None, "has_comments": False}
    d = _dispatcher(db=db, pool=pool)
    r = await d._handle_channels_add_identifier({"identifier": "@t"})
    assert r["channel_id"] == -100
    added = db.add_channel.await_args.args[0]
    assert added.about == "a"
    db.create_stats_task.assert_awaited_once()


async def test_channels_add_identifier_fail():
    pool = _mock_pool()
    pool.resolve_channel.return_value = None
    d = _dispatcher(pool=pool)
    with pytest.raises(RuntimeError, match=r"resolve failed: '@x' not found"):
        await d._handle_channels_add_identifier({"identifier": "@x"})


async def test_channels_collect_stats_no_collector():
    d = _dispatcher()
    with pytest.raises(RuntimeError, match="collector_unavailable"):
        await d._handle_channels_collect_stats({"channel_pk": 1})


async def test_channels_collect_stats_not_found():
    d = _dispatcher(collector=MagicMock())
    with pytest.raises(RuntimeError, match="channel_not_found"):
        await d._handle_channels_collect_stats({"channel_pk": 999})


async def test_channels_refresh_types():
    from tg_agent.models import Channel

    db = _mock_db()
    pool = _mock_pool()
    db.get_channels.return_value = [Channel(id=1, channel_id=-100, title="T", username="t")]
    pool.resolve_channel.return_value = {"channel_id": -100, "channel_type": "supergroup"}
    d = _dispatcher(db=db, pool=pool)
    r = await d._handle_channels_refresh_types({})
    assert r["updated"] == 1


async def test_channels_refresh_meta():
    from tg_agent.models import Channel

    db = _mock_db()
    pool = _mock_pool()
    db.get_channels.return_value = [Channel(id=1, channel_id=-100, title="T")]
    pool.fetch_channel_meta.return_value = {"about": "a", "linked_chat_id": None, "has_comments": False}
    d = _dispatcher(db=db, pool=pool)
    r = await d._handle_channels_refresh_meta({})
    assert r["updated"] == 1


async def test_channels_import_batch():
    pool = _mock_pool()
    db = _mock_db()
    pool.resolve_channel.return_value = {"channel_id": -100, "title": "T", "username": "t", "channel_type": "channel"}
    pool.fetch_channel_meta.return_value = {"about": "a", "linked_chat_id": None, "has_comments": False}
    d = _dispatcher(db=db, pool=pool)
    r = await d._handle_channels_import_batch({"identifiers": ["@t"]})
    assert r["added"] == 1
    added = db.add_channel.await_args.args[0]
    assert added.about == "a"
    db.create_stats_task.assert_awaited_once()


async def test_channels_import_batch_existing():
    from tg_agent.models import Channel

    db = _mock_db()
    pool = _mock_pool()
    db.get_channels.return_value = [Channel(id=1, channel_id=-100, title="T")]
    pool.resolve_channel.return_value = {"channel_id": -100, "title": "T", "username": "t", "channel_type": "channel"}
    d = _dispatcher(db=db, pool=pool)
    r = await d._handle_channels_import_batch({"identifiers": ["@t"]})
    assert r["skipped"] == 1


async def test_channels_import_batch_fail():
    pool = _mock_pool()
    pool.resolve_channel.return_value = None
    d = _dispatcher(pool=pool)
    r = await d._handle_channels_import_batch({"identifiers": ["@x"]})
    assert r["failed"] == 1


async def test_accounts_toggle():
    from tg_agent.models import Account

    db = _mock_db()
    pool = _mock_pool()
    db.get_accounts.return_value = [Account(id=1, phone="+1", session_string="s", is_active=True)]
    d = _dispatcher(db=db, pool=pool)
    r = await d._handle_accounts_toggle({"account_id": 1})
    assert r["is_active"] is False


async def test_accounts_toggle_not_found():
    d = _dispatcher()
    with pytest.raises(RuntimeError, match="account_not_found"):
        await d._handle_accounts_toggle({"account_id": 999})


async def test_accounts_delete():
    db = _mock_db()
    pool = _mock_pool()
    db.get_accounts.side_effect = AssertionError("delete must not decrypt sessions")
    d = _dispatcher(db=db, pool=pool)
    r = await d._handle_accounts_delete({"account_id": 1, "phone": "+1"})
    assert r["deleted"] is False
    assert r["client_removed"] is True
    pool.remove_client.assert_awaited_once_with("+1")
    db.delete_account.assert_not_awaited()
    db.get_accounts.assert_not_awaited()


async def test_accounts_delete_legacy_payload_uses_summary_fallback():
    db = _mock_db()
    pool = _mock_pool()
    db.get_accounts.side_effect = AssertionError("delete must not decrypt sessions")
    db.get_account_summaries.return_value = [Account(id=1, phone="+1", session_string="")]
    d = _dispatcher(db=db, pool=pool)
    r = await d._handle_accounts_delete({"account_id": 1})
    assert r["deleted"] is True
    assert r["client_removed"] is True
    db.get_account_summaries.assert_awaited_once_with(active_only=False)
    pool.remove_client.assert_awaited_once_with("+1")
    db.delete_account.assert_awaited_once_with(1)
    db.get_accounts.assert_not_awaited()


async def test_forum_topics_refresh():
    db = _mock_db()
    pool = _mock_pool()
    pool.get_forum_topics.return_value = [{"id": 1, "title": "Topic"}]
    d = _dispatcher(db=db, pool=pool)
    r = await d._handle_agent_forum_topics_refresh({"channel_id": -100})
    assert r["count"] == 1


async def test_start_stop():
    d = _dispatcher()
    await d.start()
    assert d._task is not None
    await d.stop()
    assert d._task is None


async def test_start_idempotent():
    d = _dispatcher()
    await d.start()
    t = d._task
    await d.start()
    assert d._task is t
    await d.stop()


async def test_stop_no_task():
    d = _dispatcher()
    await d.stop()


async def test_run_loop_exception():
    from tg_agent.models import TelegramCommand

    db = _mock_db()
    pool = _mock_pool()
    cmd = TelegramCommand(id=1, command_type="bad_type", payload={})
    db.repos.telegram_commands.claim_next_command.return_value = cmd
    d = _dispatcher(db=db, pool=pool)
    # Set stop after first iteration so loop exits after handling the command
    original_claim = db.repos.telegram_commands.claim_next_command

    async def claim_once():
        result = await original_claim()
        d._stop_event.set()
        db.repos.telegram_commands.claim_next_command.return_value = None
        return result

    db.repos.telegram_commands.claim_next_command = claim_once
    await d._run_loop()
    update_call = db.repos.telegram_commands.update_command.call_args
    assert update_call is not None
    from tg_agent.models import TelegramCommandStatus
    assert update_call[1]["status"] == TelegramCommandStatus.FAILED


# --- broadcast_stats ---


async def test_dialogs_broadcast_stats():
    db = _mock_db()
    pool = _mock_pool()
    c = _client_mock()
    stats = MagicMock()
    stats.followers = MagicMock(current=100, previous=90)
    stats.views_per_post = MagicMock(current=50.0, previous=40.0)
    stats.shares_per_post = None
    stats.reactions_per_post = None
    stats.forwards_per_post = None
    period = MagicMock()
    period.min_date = None
    period.max_date = None
    stats.period = period
    stats.enabled_notifications = 0.75
    c.get_broadcast_stats = AsyncMock(return_value=stats)
    pool.get_native_client_by_phone.return_value = (c, "+1")
    d = _dispatcher(db=db, pool=pool)
    r = await d._handle_dialogs_broadcast_stats({"phone": "+1", "chat_id": -100})
    assert r["phone"] == "+1"
    assert "scope" in r


# --- create_channel ---


async def test_dialogs_create_channel():
    pool = _mock_pool()
    c = AsyncMock()
    channel_obj = MagicMock()
    channel_obj.id = 12345
    channel_obj.username = ""
    result_mock = MagicMock()
    result_mock.chats = [channel_obj]
    c.create_channel = AsyncMock(return_value=result_mock)
    c.update_channel_username = AsyncMock()
    pool.get_native_client_by_phone.return_value = (c, "+1")
    d = _dispatcher(pool=pool)
    r = await d._handle_dialogs_create_channel({"phone": "+1", "title": "Test Channel", "about": "desc"})
    assert r["phone"] == "+1"


# --- notifications ---


async def test_notifications_setup_bot():
    db = _mock_db()
    pool = _mock_pool()
    d = _dispatcher(db=db, pool=pool)
    mock_notif = MagicMock()
    mock_bot = MagicMock(bot_username="test_bot", bot_id=42)
    mock_notif.setup_bot = AsyncMock(return_value=mock_bot)
    with patch.object(type(d), "_notification_service", return_value=mock_notif):
        r = await d._handle_notifications_setup_bot({})
    assert r["bot_username"] == "test_bot"


async def test_notifications_delete_bot():
    db = _mock_db()
    pool = _mock_pool()
    d = _dispatcher(db=db, pool=pool)
    mock_notif = MagicMock()
    mock_notif.teardown_bot = AsyncMock()
    with patch.object(type(d), "_notification_service", return_value=mock_notif):
        r = await d._handle_notifications_delete_bot({})
    assert r["deleted"] is True


async def test_notifications_test():
    db = _mock_db()
    pool = _mock_pool()
    d = _dispatcher(db=db, pool=pool)
    with patch.object(mod, "Notifier") as mock_notifier, \
         patch("tg_agent.database.bundles.NotificationBundle") as mock_bundle:
        mock_bundle.from_database.return_value = MagicMock()
        mock_instance = MagicMock()
        mock_instance.notify = AsyncMock(return_value=True)
        mock_notifier.return_value = mock_instance
        r = await d._handle_notifications_test({})
    assert r["sent"] is True
    mock_instance.notify.assert_awaited_once_with("✅ Тест уведомлений: соединение установлено")


async def test_notifications_test_custom_text():
    db = _mock_db()
    pool = _mock_pool()
    d = _dispatcher(db=db, pool=pool)
    with patch.object(mod, "Notifier") as mock_notifier, \
         patch("tg_agent.database.bundles.NotificationBundle") as mock_bundle:
        mock_bundle.from_database.return_value = MagicMock()
        mock_instance = MagicMock()
        mock_instance.notify = AsyncMock(return_value=True)
        mock_notifier.return_value = mock_instance
        r = await d._handle_notifications_test({"text": "hello world"})
    assert r["sent"] is True
    mock_instance.notify.assert_awaited_once_with("hello world")


async def test_notifications_test_failed():
    db = _mock_db()
    pool = _mock_pool()
    d = _dispatcher(db=db, pool=pool)
    with patch.object(mod, "Notifier") as mock_notifier, \
         patch("tg_agent.database.bundles.NotificationBundle") as mock_bundle:
        mock_bundle.from_database.return_value = MagicMock()
        mock_instance = MagicMock()
        mock_instance.notify = AsyncMock(return_value=False)
        mock_notifier.return_value = mock_instance
        with pytest.raises(RuntimeError, match="notification_test_failed"):
            await d._handle_notifications_test({})


# --- photo handlers ---


async def test_photo_send_now():
    db = _mock_db()
    pool = _mock_pool()
    d = _dispatcher(db=db, pool=pool)
    mock_svc = MagicMock()
    mock_item = MagicMock(id=1, batch_id=10, error=None, file_paths=["/img.jpg"])
    mock_svc.send_now = AsyncMock(return_value=mock_item)
    with patch.object(type(d), "_photo_task_service", return_value=mock_svc):
        r = await d._handle_photo_send_now({
            "phone": "+1", "target_dialog_id": -100, "target_title": "T",
            "file_paths": ["/img.jpg"], "mode": "separate",
        })
    assert r["item_id"] == 1


async def test_photo_send_now_partial_send_is_not_a_success():
    """#1981: `photo.send_now` answered `succeeded` while one file was never sent."""
    db = _mock_db()
    pool = _mock_pool()
    d = _dispatcher(db=db, pool=pool)
    mock_svc = MagicMock()
    mock_svc.send_now = AsyncMock(
        return_value=SimpleNamespace(
            id=1, batch_id=10, status="completed", error="partial send failure: boom",
            telegram_message_ids=[501], file_paths=["/a.jpg", "/b.jpg"],
        )
    )
    with (
        patch.object(type(d), "_photo_task_service", return_value=mock_svc),
        pytest.raises(RuntimeError, match=r"1 of 2 photo file\(s\) were not sent: .*boom.*\[501\]"),
    ):
        await d._handle_photo_send_now({
            "phone": "+1", "target_dialog_id": -100, "file_paths": ["/a.jpg", "/b.jpg"],
            "mode": "separate",
        })


@pytest.mark.anyio
@pytest.mark.parametrize("status", [PhotoBatchStatus.RUNNING, PhotoBatchStatus.PENDING])
async def test_photo_send_now_waiting_for_a_live_item_never_reschedules_into_the_past(status):
    """The retry of a command whose item another run holds waits at least its own
    grace: an item's schedule_at is the past deadline the tick took it by
    (#2054), and a run_after in the past put the command into a claim–wait–claim
    spin while every command behind it stood still (the review of 2211)."""
    db = _mock_db()
    pool = _mock_pool()
    d = _dispatcher(db=db, pool=pool)
    mock_svc = MagicMock()
    mock_svc.send_now = AsyncMock(
        return_value=SimpleNamespace(
            id=7, batch_id=3, status=status, error=None,
            schedule_at=datetime.now(timezone.utc) - timedelta(minutes=2),
            telegram_message_ids=[100], file_paths=["/a.jpg", "/b.jpg"],
        )
    )
    with patch.object(type(d), "_photo_task_service", return_value=mock_svc):
        with pytest.raises(TelegramCommandRetryLaterError) as exc:
            await d._handle_photo_send_now({
                "phone": "+1", "target_dialog_id": -100, "file_paths": ["/a.jpg", "/b.jpg"],
                "mode": "separate",
            })
    assert exc.value.run_after >= datetime.now(timezone.utc) + timedelta(seconds=10)


@pytest.mark.anyio
async def test_photo_send_now_waiting_for_a_due_later_item_uses_its_deadline():
    """An item a flood left due later is worth waiting for at its own deadline."""
    db = _mock_db()
    pool = _mock_pool()
    d = _dispatcher(db=db, pool=pool)
    due = datetime.now(timezone.utc) + timedelta(minutes=5)
    mock_svc = MagicMock()
    mock_svc.send_now = AsyncMock(
        return_value=SimpleNamespace(
            id=7, batch_id=3, status=PhotoBatchStatus.PENDING, error=None,
            schedule_at=due, telegram_message_ids=[], file_paths=["/a.jpg"],
        )
    )
    with patch.object(type(d), "_photo_task_service", return_value=mock_svc):
        with pytest.raises(TelegramCommandRetryLaterError) as exc:
            await d._handle_photo_send_now({
                "phone": "+1", "target_dialog_id": -100, "file_paths": ["/a.jpg"],
                "mode": "separate",
            })
    assert exc.value.run_after == due


@pytest.mark.anyio
async def test_photo_send_now_of_a_cancelled_item_is_not_a_success():
    """The item was cancelled between this command's runs (batch-cancel while it
    waited): the command must not answer succeeded — the rest went nowhere and
    what is live is not to be resent (the review of 2211)."""
    db = _mock_db()
    pool = _mock_pool()
    d = _dispatcher(db=db, pool=pool)
    mock_svc = MagicMock()
    mock_svc.send_now = AsyncMock(
        return_value=SimpleNamespace(
            id=9, batch_id=4, status=PhotoBatchStatus.CANCELLED, error=None,
            telegram_message_ids=[100, 200], file_paths=["/a.jpg", "/b.jpg", "/c.jpg"],
        )
    )
    with (
        patch.object(type(d), "_photo_task_service", return_value=mock_svc),
        pytest.raises(
            RuntimeError,
            match=r"photo item #9 was cancelled: 1 of 3 photo file\(s\) were not sent by anyone "
            r"\(message ids \[100, 200\] are live",
        ),
    ):
        await d._handle_photo_send_now({
            "phone": "+1", "target_dialog_id": -100, "file_paths": ["/a.jpg", "/b.jpg", "/c.jpg"],
            "mode": "separate",
        })


async def test_photo_schedule_send():
    db = _mock_db()
    pool = _mock_pool()
    d = _dispatcher(db=db, pool=pool)
    mock_svc = MagicMock()
    mock_item = MagicMock(id=2, batch_id=20, error=None, file_paths=["/img.jpg"])
    mock_svc.schedule_send = AsyncMock(return_value=mock_item)
    with patch.object(type(d), "_photo_task_service", return_value=mock_svc):
        r = await d._handle_photo_schedule_send({
            "phone": "+1", "target_dialog_id": -100, "file_paths": ["/img.jpg"],
            "schedule_at": "2026-06-01T00:00:00",
        })
    assert r["item_id"] == 2


async def test_photo_schedule_send_partial_schedule_is_not_a_success():
    """#1981: what is already queued on Telegram must be named before a retry."""
    db = _mock_db()
    pool = _mock_pool()
    d = _dispatcher(db=db, pool=pool)
    mock_svc = MagicMock()
    mock_svc.schedule_send = AsyncMock(
        return_value=SimpleNamespace(
            id=2, batch_id=20, error="partial schedule failure: flood",
            telegram_message_ids=[501], file_paths=["/a.jpg", "/b.jpg"],
        )
    )
    with (
        patch.object(type(d), "_photo_task_service", return_value=mock_svc),
        pytest.raises(
            RuntimeError, match=r"1 of 2 photo file\(s\) were not scheduled: .*flood.*\[501\].*item #2"
        ),
    ):
        await d._handle_photo_schedule_send({
            "phone": "+1", "target_dialog_id": -100, "file_paths": ["/a.jpg", "/b.jpg"],
            "schedule_at": "2026-06-01T00:00:00",
        })


async def test_photo_schedule_send_published_at_once_is_not_a_success():
    """#2077: Telegram published the photos instead of scheduling them. The
    command fails naming the live ids — nothing is queued to cancel, and a
    retry would post the files a second time."""
    db = _mock_db()
    pool = _mock_pool()
    d = _dispatcher(db=db, pool=pool)
    mock_svc = MagicMock()
    mock_svc.schedule_send = AsyncMock(
        side_effect=SchedulePublishedImmediatelyError([901], item_id=2)
    )
    with (
        patch.object(type(d), "_photo_task_service", return_value=mock_svc),
        pytest.raises(SchedulePublishedImmediatelyError, match=r"\[901\].*item #2.*not to be scheduled again"),
    ):
        await d._handle_photo_schedule_send({
            "phone": "+1", "target_dialog_id": -100, "file_paths": ["/a.jpg"],
            "schedule_at": "2026-06-01T00:00:00",
        })


# --- an ad-hoc photo command refused before dispatch stays terminal (#2100 review) ---
#
# PhotoTaskService.send_now / schedule_send write the item and its batch as
# failed before the refusal leaves them. Requeueing the command would deliver
# from a second batch and leave rows that ask for a retry of a post that is out
# (#864, #1981): the queue retries nothing whose row already says failed.


@pytest.mark.parametrize(
    ("command_type", "service_method"),
    [("photo.send_now", "send_now"), ("photo.schedule_send", "schedule_send")],
)
async def test_ad_hoc_photo_command_refused_before_dispatch_stays_terminal(db, command_type, service_method):
    repo = db.repos.telegram_commands
    command_id = await repo.create_command(
        TelegramCommand(
            command_type=command_type,
            payload={
                "phone": "+1", "target_dialog_id": -100, "file_paths": ["/a.jpg"],
                "schedule_at": "2030-06-01T00:00:00",
            },
        )
    )
    service = MagicMock()
    service.send_now = AsyncMock(side_effect=TelegramRateLimitedError("+1", "flood_wait", 599.0))
    service.schedule_send = AsyncMock(side_effect=TelegramRateLimitedError("+1", "flood_wait", 599.0))
    d = TelegramCommandDispatcher(db, _mock_pool())

    with patch.object(type(d), "_photo_task_service", return_value=service):
        await d._run_iteration()

    getattr(service, service_method).assert_awaited_once()
    stored = await repo.get_command(command_id)
    assert stored is not None
    assert stored.status == TelegramCommandStatus.FAILED
    assert stored.run_after is None
    # The receipt line: what refused, that nothing left, and when to come back.
    assert stored.error == "refused by the local flood guard; retry in 599s"


async def test_photo_run_due():
    db = _mock_db()
    pool = _mock_pool()
    d = _dispatcher(db=db, pool=pool)
    mock_task_svc = MagicMock()
    mock_task_svc.run_due = AsyncMock(return_value=3)
    mock_task_svc.last_run_failed = 0
    mock_task_svc.last_run_deferred = 0
    mock_task_svc.last_run_settled = 0
    mock_auto_svc = MagicMock()
    mock_auto_svc.run_due = AsyncMock(return_value=1)
    with patch.object(type(d), "_photo_task_service", return_value=mock_task_svc), \
         patch.object(type(d), "_photo_auto_upload_service", return_value=mock_auto_svc):
        r = await d._handle_photo_run_due({})
    assert r["processed_items"] == 3
    assert r["processed_jobs"] == 1
    assert r["failed_items"] == 0
    assert r["deferred_items"] == 0


async def test_photo_run_due_reports_items_that_were_not_sent():
    """#1969: the receipt says how many claimed items were not sent; #2054: the
    ones a flood left pending again are counted apart from the failures."""
    db = _mock_db()
    pool = _mock_pool()
    d = _dispatcher(db=db, pool=pool)
    mock_task_svc = MagicMock()
    mock_task_svc.run_due = AsyncMock(return_value=3)
    mock_task_svc.last_run_failed = 2
    mock_task_svc.last_run_deferred = 1
    mock_task_svc.last_run_settled = 0
    mock_auto_svc = MagicMock()
    mock_auto_svc.run_due = AsyncMock(return_value=1)
    with patch.object(type(d), "_photo_task_service", return_value=mock_task_svc), \
         patch.object(type(d), "_photo_auto_upload_service", return_value=mock_auto_svc):
        r = await d._handle_photo_run_due({})
    assert r == {
        "processed_items": 3,
        "failed_items": 2,
        "deferred_items": 1,
        "settled_items": 0,
        "processed_jobs": 1,
    }


async def test_photo_run_due_names_the_scheduled_posts_confirmed_in_the_chat():
    """#2330: a scheduled photo item past its time is no due work (#2076); the
    run reads the chat for it and completes it. The receipt counts those apart
    from the items it sent."""
    db = _mock_db()
    pool = _mock_pool()
    d = _dispatcher(db=db, pool=pool)
    mock_task_svc = MagicMock()
    mock_task_svc.run_due = AsyncMock(return_value=0)
    mock_task_svc.last_run_failed = 0
    mock_task_svc.last_run_deferred = 0
    mock_task_svc.last_run_settled = 1
    mock_auto_svc = MagicMock()
    mock_auto_svc.run_due = AsyncMock(return_value=0)
    with patch.object(type(d), "_photo_task_service", return_value=mock_task_svc), \
         patch.object(type(d), "_photo_auto_upload_service", return_value=mock_auto_svc):
        r = await d._handle_photo_run_due({})
    assert r == {
        "processed_items": 0,
        "failed_items": 0,
        "deferred_items": 0,
        "settled_items": 1,
        "processed_jobs": 0,
    }


async def test_photo_run_due_dry_run_returns_plan_without_sending():
    """dry_run payload previews auto jobs, serializes them, and never runs the item path."""
    from tg_agent.models import PhotoSendMode
    from tg_agent.services.photo_auto_upload_service import PhotoAutoPreview

    db = _mock_db()
    pool = _mock_pool()
    d = _dispatcher(db=db, pool=pool)
    mock_task_svc = MagicMock()
    mock_task_svc.run_due = AsyncMock(return_value=99)
    preview = PhotoAutoPreview(
        job_id=4,
        target_dialog_id=-100777,
        target_title="Chan",
        target_type="channel",
        send_mode=PhotoSendMode.ALBUM,
        files=["/x/1.jpg", "/x/2.jpg"],
    )
    mock_auto_svc = MagicMock()
    mock_auto_svc.run_due = AsyncMock(return_value=[preview])
    with patch.object(type(d), "_photo_task_service", return_value=mock_task_svc), \
         patch.object(type(d), "_photo_auto_upload_service", return_value=mock_auto_svc):
        r = await d._handle_photo_run_due({"dry_run": True})
    assert r["dry_run"] is True
    assert r["jobs"] == [
        {
            "job_id": 4,
            "target_dialog_id": -100777,
            "target_title": "Chan",
            "target_type": "channel",
            "send_mode": "album",
            "files": ["/x/1.jpg", "/x/2.jpg"],
        }
    ]
    mock_auto_svc.run_due.assert_awaited_once_with(dry_run=True)
    mock_task_svc.run_due.assert_not_awaited()


# --- moderation_publish_run ---


async def test_moderation_publish_run_not_found():
    db = _mock_db()
    pool = _mock_pool()
    d = _dispatcher(db=db, pool=pool)
    with pytest.raises(RuntimeError, match="run_not_found"):
        await d._handle_moderation_publish_run({"run_id": 999, "pipeline_id": 1})


# --- run_loop success path ---


async def test_run_loop_success():
    from tg_agent.models import TelegramCommand, TelegramCommandStatus

    db = _mock_db()
    pool = _mock_pool()
    cmd = TelegramCommand(id=2, command_type="dialogs.cache_clear", payload={})
    db.repos.telegram_commands.claim_next_command.return_value = cmd

    d = _dispatcher(db=db, pool=pool)

    async def claim_once():
        d._stop_event.set()
        db.repos.telegram_commands.claim_next_command.return_value = None
        return cmd

    db.repos.telegram_commands.claim_next_command = claim_once
    await d._run_loop()
    update_call = db.repos.telegram_commands.update_command.call_args
    assert update_call is not None
    assert update_call[1]["status"] == TelegramCommandStatus.SUCCEEDED


# --- run_loop cancelled path ---


async def test_run_loop_cancelled():
    from tg_agent.models import TelegramCommand, TelegramCommandStatus

    db = _mock_db()
    pool = _mock_pool()
    cmd = TelegramCommand(id=3, command_type="dialogs.cache_clear", payload={})

    d = _dispatcher(db=db, pool=pool)

    call_count = 0

    async def claim_once():
        nonlocal call_count
        call_count += 1
        if call_count == 1:
            return cmd
        return None

    db.repos.telegram_commands.claim_next_command = claim_once

    async def dispatch_then_cancel(command_type, payload):
        d._stop_event.set()
        raise asyncio.CancelledError()

    d._dispatch = dispatch_then_cancel
    update_safely = AsyncMock(side_effect=d._update_command_safely)
    d._update_command_safely = update_safely

    with pytest.raises(asyncio.CancelledError):
        await d._run_loop()

    update_call = db.repos.telegram_commands.update_command.call_args
    assert update_call is not None
    assert update_call[1]["status"] == TelegramCommandStatus.PENDING
    assert update_call[1]["error"] == "cancelled while running; reset for retry"
    assert _last_kwargs(update_safely)["log_action"] == "pending after cancellation"


async def test_run_loop_success_update_busy_does_not_kill_loop():
    from tg_agent.database import DatabaseBusyError
    from tg_agent.models import TelegramCommand

    db = _mock_db()
    pool = _mock_pool()
    cmd = TelegramCommand(id=4, command_type="dialogs.cache_clear", payload={})
    d = _dispatcher(db=db, pool=pool)

    calls = 0

    async def claim_once_then_stop():
        nonlocal calls
        calls += 1
        if calls == 1:
            return cmd
        d._stop_event.set()
        return None

    db.repos.telegram_commands.claim_next_command = claim_once_then_stop
    db.repos.telegram_commands.update_command = AsyncMock(
        side_effect=[
            DatabaseBusyError("Database is busy. Retry the request in a few seconds."),
            None,
        ]
    )
    d._dispatch = AsyncMock(return_value={"result": {}, "payload_update": None})

    with patch.object(mod.asyncio, "sleep", new_callable=AsyncMock) as mock_sleep:
        await d._run_loop()

    assert calls == 2
    assert db.repos.telegram_commands.update_command.await_count == 2
    mock_sleep.assert_any_await(mod.COMMAND_STATUS_UPDATE_BUSY_RETRY_INITIAL_SEC)


async def test_run_loop_cancelled_reraises_when_update_busy():
    from tg_agent.database import DatabaseBusyError
    from tg_agent.models import TelegramCommand

    db = _mock_db()
    pool = _mock_pool()
    cmd = TelegramCommand(id=5, command_type="dialogs.cache_clear", payload={})
    d = _dispatcher(db=db, pool=pool)
    db.repos.telegram_commands.claim_next_command = AsyncMock(return_value=cmd)
    db.repos.telegram_commands.update_command = AsyncMock(
        side_effect=DatabaseBusyError("Database is busy. Retry the request in a few seconds.")
    )
    d._dispatch = AsyncMock(side_effect=asyncio.CancelledError())

    with pytest.raises(asyncio.CancelledError):
        await d._run_loop()

    db.repos.telegram_commands.update_command.assert_awaited_once()


async def test_run_loop_requeues_retry_later_with_contract():
    """RetryLaterError: command returns to PENDING with the handler's full
    retry contract — reason as error, result_payload, original payload and
    run_after preserved verbatim."""
    from tg_agent.models import TelegramCommand, TelegramCommandStatus

    db = _mock_db()
    cmd = TelegramCommand(id=21, command_type="dialogs.cache_clear", payload={"k": "v"})
    db.repos.telegram_commands.claim_next_command = AsyncMock(return_value=cmd)
    d = _dispatcher(db=db, pool=_mock_pool())
    run_after = datetime.now(timezone.utc) + timedelta(seconds=30)
    d._dispatch = AsyncMock(
        side_effect=TelegramCommandRetryLaterError(
            run_after=run_after,
            reason="warm-up",
            result_payload={"progress": "warming"},
        )
    )

    async def _update_and_stop(*args, **kwargs):
        d._stop_event.set()

    db.repos.telegram_commands.update_command = AsyncMock(side_effect=_update_and_stop)
    update_safely = AsyncMock(side_effect=d._update_command_safely)
    d._update_command_safely = update_safely

    await d._run_loop()

    kwargs = _last_kwargs(update_safely)
    assert kwargs["status"] == TelegramCommandStatus.PENDING
    assert kwargs["error"] == "warm-up"
    assert kwargs["result_payload"] == {"progress": "warming"}
    assert kwargs["payload"] == {"k": "v"}
    assert kwargs["run_after"] == run_after
    assert kwargs["log_action"] == "pending for retry"


async def test_run_loop_success_persists_unwrapped_result_and_payload_update():
    """Success path: flat dict is persisted whole (payload_update stripped),
    payload_update lands in payload, log_action is "succeeded"."""
    from tg_agent.models import TelegramCommand, TelegramCommandStatus

    db = _mock_db()
    cmd = TelegramCommand(id=22, command_type="dialogs.cache_clear", payload={})
    db.repos.telegram_commands.claim_next_command = AsyncMock(return_value=cmd)
    d = _dispatcher(db=db, pool=_mock_pool())
    d._dispatch = AsyncMock(
        return_value={"phone": "+1", "status": "ok", "payload_update": {"a": 1}}
    )

    async def _update_and_stop(*args, **kwargs):
        d._stop_event.set()

    db.repos.telegram_commands.update_command = AsyncMock(side_effect=_update_and_stop)
    update_safely = AsyncMock(side_effect=d._update_command_safely)
    d._update_command_safely = update_safely

    await d._run_loop()

    kwargs = _last_kwargs(update_safely)
    assert kwargs["status"] == TelegramCommandStatus.SUCCEEDED
    assert kwargs["result_payload"] == {"phone": "+1", "status": "ok"}
    assert kwargs["payload"] == {"a": 1}
    assert kwargs["log_action"] == "succeeded"


@pytest.mark.parametrize(
    ("exc", "error"),
    [
        (RuntimeError("boom"), "boom"),
        (asyncio.TimeoutError(), "TimeoutError"),
        # #2069: only a refusal that says "not dispatched" is retried on its own.
        # A write the link may have carried is never requeued automatically.
        (RelayDeliveryUnconfirmedError("the relay link broke after the write"), "the relay link broke after the write"),
    ],
)
async def test_run_loop_marks_failure_with_error_and_payload(exc, error):
    """Generic dispatch failure: FAILED with the reason, original payload kept.

    #1968: an exception raised without a message is stored by its class name,
    not as an empty reason.
    """
    from tg_agent.models import TelegramCommand, TelegramCommandStatus

    db = _mock_db()
    cmd = TelegramCommand(id=23, command_type="dialogs.cache_clear", payload={"k": "v"})
    db.repos.telegram_commands.claim_next_command = AsyncMock(return_value=cmd)
    d = _dispatcher(db=db, pool=_mock_pool())
    d._dispatch = AsyncMock(side_effect=exc)

    async def _update_and_stop(*args, **kwargs):
        d._stop_event.set()

    db.repos.telegram_commands.update_command = AsyncMock(side_effect=_update_and_stop)
    update_safely = AsyncMock(side_effect=d._update_command_safely)
    d._update_command_safely = update_safely

    await d._run_loop()

    kwargs = _last_kwargs(update_safely)
    assert kwargs["status"] == TelegramCommandStatus.FAILED
    assert kwargs["error"] == error
    assert kwargs["payload"] == {"k": "v"}
    assert kwargs["log_action"] == "failed after dispatch error"


# --- характеризующие тесты _update_command_safely (#1132: ручной цикл → tenacity) ---
# Фиксируют точный контракт retry до/после замены реализации: экспоненциальную
# лестницу задержек с потолком, retry_busy=False и заглатывание прочих ошибок.


def _busy_error():
    from tg_agent.database import DatabaseBusyError

    return DatabaseBusyError("Database is busy. Retry the request in a few seconds.")


async def test_update_command_safely_busy_backoff_doubles_and_caps():
    """Лестница задержек: INITIAL, 2×, 4×… с потолком MAX; попыток — до успеха."""
    db = _mock_db()
    d = _dispatcher(db=db, pool=_mock_pool())
    failures = 6
    db.repos.telegram_commands.update_command = AsyncMock(
        side_effect=[_busy_error()] * failures + [None]
    )

    with patch.object(mod.asyncio, "sleep", new_callable=AsyncMock) as mock_sleep:
        await d._update_command_safely(
            7, status=TelegramCommandStatus.SUCCEEDED, log_action="succeeded"
        )

    expected = []
    delay = mod.COMMAND_STATUS_UPDATE_BUSY_RETRY_INITIAL_SEC
    for _ in range(failures):
        expected.append(delay)
        delay = min(delay * 2, mod.COMMAND_STATUS_UPDATE_BUSY_RETRY_MAX_SEC)

    assert [c.args[0] for c in mock_sleep.await_args_list] == expected
    assert db.repos.telegram_commands.update_command.await_count == failures + 1


async def test_update_command_safely_busy_without_retry_is_single_shot():
    """retry_busy=False: одна попытка, без sleep, busy заглатывается."""
    db = _mock_db()
    d = _dispatcher(db=db, pool=_mock_pool())
    db.repos.telegram_commands.update_command = AsyncMock(side_effect=_busy_error())

    with patch.object(mod.asyncio, "sleep", new_callable=AsyncMock) as mock_sleep:
        await d._update_command_safely(
            7,
            status=TelegramCommandStatus.FAILED,
            log_action="failed",
            retry_busy=False,
        )

    db.repos.telegram_commands.update_command.assert_awaited_once()
    mock_sleep.assert_not_awaited()


async def test_update_command_safely_swallows_generic_error_without_retry():
    """Не-busy ошибка: одна попытка, без sleep, наружу не пробрасывается."""
    db = _mock_db()
    d = _dispatcher(db=db, pool=_mock_pool())
    db.repos.telegram_commands.update_command = AsyncMock(side_effect=RuntimeError("boom"))

    with patch.object(mod.asyncio, "sleep", new_callable=AsyncMock) as mock_sleep:
        await d._update_command_safely(
            7, status=TelegramCommandStatus.SUCCEEDED, log_action="succeeded"
        )

    db.repos.telegram_commands.update_command.assert_awaited_once()
    mock_sleep.assert_not_awaited()


# ============================================================
# Additional tests for handler edge paths
# ============================================================


# --- _handle_auth_send_code: auth is None ---


async def test_auth_send_code_auth_none():
    d = _dispatcher(auth=None)
    with pytest.raises(RuntimeError, match="auth_not_configured"):
        await d._handle_auth_send_code({"phone": "+1"})


# --- _handle_auth_resend_code: happy path ---


async def test_auth_resend_code_ok():
    auth = MagicMock(is_configured=True)
    auth.resend_code = AsyncMock(return_value={"phone_code_hash": "h2"})
    d = _dispatcher(auth=auth)
    r = await d._handle_auth_resend_code({"phone": "+1"})
    assert r["result"]["phone_code_hash"] == "h2"
    assert r["result"]["phone"] == "+1"


# --- _handle_auth_verify_code: first account is_primary ---


async def test_auth_verify_code_first_account_primary():
    auth = MagicMock(is_configured=True)
    auth.verify_code = AsyncMock(return_value="session_new")
    db = _mock_db()
    pool = _mock_pool()
    new_account = Account(id=2, phone="+1", session_string="session_new", is_primary=True)
    db.get_account_summaries = AsyncMock(return_value=[])
    db.get_live_usable_accounts = AsyncMock(return_value=[new_account])
    db.get_accounts = AsyncMock(side_effect=AssertionError("auth verify must not decrypt unrelated sessions"))
    pool.get_client_by_phone = AsyncMock(return_value=None)
    d = _dispatcher(db=db, pool=pool, auth=auth)
    r = await d._handle_auth_verify_code({"phone": "+1", "code": "123", "phone_code_hash": "h"})
    add_call = db.add_account.call_args
    assert add_call[0][0].is_primary is True
    assert r["result"]["phone"] == "+1"


async def test_auth_verify_code_uses_summaries_when_unrelated_session_degraded():
    auth = MagicMock(is_configured=True)
    auth.verify_code = AsyncMock(return_value="session_new")
    db = _mock_db()
    pool = _mock_pool()
    db.get_account_summaries = AsyncMock(
        return_value=[
            AccountSummary(
                id=1,
                phone="+bad",
                session_status=AccountSessionStatus.DECRYPT_FAILED,
            )
        ]
    )
    db.get_live_usable_accounts = AsyncMock(
        return_value=[Account(id=2, phone="+1", session_string="session_new")]
    )
    db.get_accounts = AsyncMock(side_effect=AssertionError("must not decrypt summaries"))
    pool.get_client_by_phone = AsyncMock(return_value=None)
    d = _dispatcher(db=db, pool=pool, auth=auth)

    await d._handle_auth_verify_code({"phone": "+1", "code": "123", "phone_code_hash": "h"})

    add_call = db.add_account.call_args
    assert add_call[0][0].is_primary is False
    db.get_accounts.assert_not_awaited()


# --- _handle_auth_verify_code: with 2fa password ---


async def test_auth_verify_code_with_2fa():
    auth = MagicMock(is_configured=True)
    auth.verify_code = AsyncMock(return_value="session_2fa")
    db = _mock_db()
    pool = _mock_pool()
    new_account = Account(id=2, phone="+1", session_string="session_2fa", is_primary=True)
    db.get_account_summaries = AsyncMock(return_value=[])
    db.get_live_usable_accounts = AsyncMock(return_value=[new_account])
    db.get_accounts = AsyncMock(side_effect=AssertionError("auth verify must not decrypt unrelated sessions"))
    pool.get_client_by_phone = AsyncMock(return_value=None)
    d = _dispatcher(db=db, pool=pool, auth=auth)
    r = await d._handle_auth_verify_code({
        "phone": "+1", "code": "123", "phone_code_hash": "h", "password_2fa": "mypass",
    })
    auth.verify_code.assert_awaited_once_with("+1", "123", "h", "mypass")
    assert r["result"]["phone"] == "+1"


# --- _handle_scheduler_reconcile: autostart=1 and is_running=True (stop then restart) ---


async def test_scheduler_reconcile_on_was_running():
    db = _mock_db()
    db.get_setting.return_value = "1"
    s = MagicMock(is_running=True, interval_minutes=15)
    s.restart = AsyncMock(return_value=True)
    d = _dispatcher(db=db, scheduler=s)
    r = await d._handle_scheduler_reconcile({})
    assert r["running"] is True
    assert r["interval_minutes"] == 15
    assert r["detail"] == "scheduler restarted from the stored settings; unchanged jobs keep their next run"
    s.restart.assert_awaited_once()


def _scheduler_manager(collect_interval_minutes: int, settings: dict[str, str], *, db_reads_yield: bool = False):
    """A real SchedulerManager on a real AsyncIOScheduler with one pipeline job.

    ``db_reads_yield``: every settings read hands control to the event loop
    first, as a real aiosqlite read does — two coroutines driving the manager
    then interleave across each other's awaits (#2373).
    """
    from tg_agent.config import SchedulerConfig
    from tg_agent.scheduler.service import SchedulerManager

    async def get_setting(key: str) -> str | None:
        if db_reads_yield:
            await asyncio.sleep(0)
        return settings.get(key)

    bundle = MagicMock()
    bundle.get_setting = get_setting
    bundle.set_setting = AsyncMock()
    pipeline = SimpleNamespace(id=7, is_active=True, generate_interval_minutes=60)
    pipeline_bundle = MagicMock()
    pipeline_bundle.get_all = AsyncMock(return_value=[pipeline])
    return SchedulerManager(
        SchedulerConfig(collect_interval_minutes=collect_interval_minutes),
        scheduler_bundle=bundle,
        task_enqueuer=MagicMock(),
        pipeline_bundle=pipeline_bundle,
    )


async def test_scheduler_reconcile_preserves_unchanged_job_deadline():
    """Issue 2230: reconciling a collect_all toggle must not push an untouched
    job's imminent run a full interval away — the deadline is kept."""
    db = _mock_db()
    db.get_setting.return_value = "1"
    # The operator disabled collect_all; the pipeline job is untouched.
    settings = {"scheduler_job_disabled:collect_all": "1"}
    mgr = _scheduler_manager(60, settings)
    await mgr.start()
    assert mgr._scheduler is not None
    imminent = datetime.now(timezone.utc) + timedelta(seconds=25)
    mgr._scheduler.modify_job("content_generate_7", next_run_time=imminent)

    r = await _dispatcher(db=db, scheduler=mgr)._handle_scheduler_reconcile({})
    assert r["running"] is True

    # The toggle itself took effect…
    assert mgr.get_job_next_run("collect_all") is None
    # …and the untouched pipeline kept its imminent deadline instead of a fresh
    # now+60min one.
    after = mgr.get_job_next_run("content_generate_7")
    assert after is not None
    assert abs((after - imminent).total_seconds()) < 15

    await mgr.stop()


async def test_scheduler_reconcile_interval_change_gets_fresh_deadline():
    """Issue 2230, the other branch: a changed interval computes its own
    deadline — the old one is not carried onto the new trigger."""
    db = _mock_db()
    db.get_setting.return_value = "1"
    settings: dict[str, str] = {}
    mgr = _scheduler_manager(60, settings)
    await mgr.start()
    # The operator moved the collect interval to 30 min (scheduler set-interval).
    settings["collect_interval_minutes"] = "30"
    old_deadline = datetime.now(timezone.utc) + timedelta(seconds=25)
    assert mgr._scheduler is not None
    mgr._scheduler.modify_job("collect_all", next_run_time=old_deadline)

    r = await _dispatcher(db=db, scheduler=mgr)._handle_scheduler_reconcile({})
    assert r["running"] is True
    assert r["interval_minutes"] == 30

    after = mgr.get_job_next_run("collect_all")
    assert after is not None
    assert (after - datetime.now(timezone.utc)).total_seconds() > 29 * 60

    await mgr.stop()


# --- _handle_scheduler_reconcile: queued while the worker was down, or while it starts (#2373) ---


def _startup_container(db, scheduler):
    """What ``_start_scheduler`` reads off the runtime container."""
    return SimpleNamespace(runtime_mode="worker", db=db, scheduler=scheduler)


@pytest.mark.anyio
async def test_scheduler_reconcile_claimed_while_the_scheduler_starts_succeeds():
    """Issue 2373: a ``scheduler.reconcile`` queued while the worker was down is
    claimed by the command loop while the bootstrap is still starting the
    scheduler. Two coroutines drove the manager at once and the command failed
    with SchedulerAlreadyRunningError at every such start; serialised, both land
    and the command's row ends ``succeeded``."""
    from tg_agent.runtime import bootstrap

    db = _mock_db()
    db.get_setting.return_value = "1"
    db.repos.telegram_commands.claim_next_command = AsyncMock(
        return_value=TelegramCommand(
            id=1, command_type="scheduler.reconcile", payload={}, requested_by="cli:pipeline.delete"
        )
    )
    mgr = _scheduler_manager(60, {}, db_reads_yield=True)
    d = _dispatcher(db=db, scheduler=mgr)
    startup = asyncio.create_task(
        bootstrap._start_scheduler(_startup_container(db, mgr), runtime_mode="worker", t_start=time.monotonic())
    )
    reconcile = asyncio.create_task(d._run_iteration())
    try:
        await asyncio.gather(startup, reconcile)
        update = db.repos.telegram_commands.update_command.await_args.kwargs
        assert update["status"] is TelegramCommandStatus.SUCCEEDED, update.get("error")
        assert update["result_payload"]["running"] is True
        assert mgr.is_running
        assert mgr._scheduler is not None
        # One scheduler holds every job once — none doubled by the two starts.
        job_ids = sorted(job.id for job in mgr._scheduler.get_jobs())
        assert job_ids == ["collect_all", "content_generate_7", "photo_auto", "photo_due", "ping_due"]
    finally:
        await mgr.stop()


@pytest.mark.anyio
async def test_scheduler_reconcile_on_a_running_scheduler_applies_and_reports(tmp_path):
    """Issue 2373: on a running scheduler the reconcile stays a restart — the
    toggle lands and the scheduler is running after it — and the command's row
    ends ``succeeded`` with a note saying what was done."""
    db = Database(str(tmp_path / "test.db"), session_encryption_secret="test-session-encryption-key")
    await db.initialize()
    try:
        await db.set_setting("scheduler_autostart", "1")
        command_id = await db.repos.telegram_commands.create_command(
            TelegramCommand(command_type="scheduler.reconcile", payload={}, requested_by="cli:scheduler.job-toggle")
        )
        settings: dict[str, str] = {}
        mgr = _scheduler_manager(60, settings)
        await mgr.start()
        # The operator toggled collect_all off while the scheduler was running.
        settings["scheduler_job_disabled:collect_all"] = "1"

        await _dispatcher(db=db, scheduler=mgr)._run_iteration()

        row = await db.repos.telegram_commands.get_command(command_id)
        assert row is not None and row.status == TelegramCommandStatus.SUCCEEDED, row and row.error
        assert row.result_payload == {
            "running": True,
            "interval_minutes": 60,
            "detail": "scheduler restarted from the stored settings; unchanged jobs keep their next run",
        }
        assert mgr.is_running
        assert mgr.get_job_next_run("collect_all") is None
        assert mgr.get_job_next_run("content_generate_7") is not None
    finally:
        await mgr.stop()
        await db.close()


@pytest.mark.anyio
async def test_scheduler_reconcile_autostart_off_on_a_stopped_scheduler_is_a_noop(tmp_path):
    """Issue 2373: autostart off and the scheduler stopped is already the state
    asked for — the reconcile starts nothing and ends ``succeeded``, saying so."""
    db = Database(str(tmp_path / "test.db"), session_encryption_secret="test-session-encryption-key")
    await db.initialize()
    try:
        await db.set_setting("scheduler_autostart", "0")
        command_id = await db.repos.telegram_commands.create_command(
            TelegramCommand(command_type="scheduler.reconcile", payload={}, requested_by="cli:scheduler.stop")
        )
        mgr = _scheduler_manager(60, {})

        await _dispatcher(db=db, scheduler=mgr)._run_iteration()

        row = await db.repos.telegram_commands.get_command(command_id)
        assert row is not None and row.status == TelegramCommandStatus.SUCCEEDED, row and row.error
        assert row.result_payload == {
            "running": False,
            "detail": "scheduler was already stopped (scheduler_autostart is off); nothing to apply",
        }
        assert not mgr.is_running
        assert mgr._scheduler is None
    finally:
        await db.close()


# --- _handle_scheduler_trigger_warm: no scheduler ---


async def test_scheduler_trigger_warm_no_scheduler():
    d = _dispatcher()
    with pytest.raises(RuntimeError, match="scheduler_unavailable"):
        await d._handle_scheduler_trigger_warm({})


# --- _handle_dialogs_cache_clear: pool without invalidate_dialogs_cache ---


async def test_dialogs_cache_clear_no_invalidate_attr():
    db = _mock_db()
    pool = _mock_pool()
    # Remove invalidate_dialogs_cache attribute
    del pool.invalidate_dialogs_cache
    d = _dispatcher(db=db, pool=pool)
    r = await d._handle_dialogs_cache_clear({"phone": "+1"})
    db.repos.dialog_cache.clear_dialogs.assert_awaited_once_with("+1")
    assert r["phone"] == "+1"


# --- _handle_dialogs_cache_clear: no phone clears all ---


async def test_dialogs_cache_clear_no_phone_clears_all():
    db = _mock_db()
    pool = _mock_pool()
    d = _dispatcher(db=db, pool=pool)
    r = await d._handle_dialogs_cache_clear({"phone": ""})
    db.repos.dialog_cache.clear_all_dialogs.assert_awaited_once()
    assert r["phone"] == ""


# --- _handle_channels_refresh_types: resolve returns False (unavailable) ---


async def test_channels_refresh_types_unavailable():
    from tg_agent.models import Channel

    db = _mock_db()
    pool = _mock_pool()
    db.get_channels.return_value = [Channel(id=1, channel_id=-100, title="T", username="t")]
    # Definitive not-found now returns the {"gone": True} sentinel, not False
    # (which resolve_channel never returned — audit #835/8).
    pool.resolve_channel.return_value = {"gone": True}
    d = _dispatcher(db=db, pool=pool)
    r = await d._handle_channels_refresh_types({})
    assert r["deactivated"] == 1
    db.set_channel_active.assert_awaited_once_with(1, False)
    db.set_channel_type.assert_awaited_once_with(-100, "unavailable")


async def test_channels_refresh_types_suppressed_deactivation_is_not_reported():
    from tg_agent.models import Channel

    db = _mock_db()
    pool = _mock_pool()
    db.get_channels.return_value = [Channel(id=1, channel_id=-100, title="T", username="t")]
    db.set_channel_active.return_value = 0
    pool.resolve_channel.return_value = {"gone": True}
    d = _dispatcher(db=db, pool=pool)

    r = await d._handle_channels_refresh_types({})

    assert r == {"updated": 0, "failed": 1, "deactivated": 0, "quarantined": 0}
    db.set_channel_active.assert_awaited_once_with(1, False)
    db.set_channel_type.assert_not_awaited()


# --- _handle_channels_refresh_types: resolve returns None ---


async def test_channels_refresh_types_resolve_none():
    from tg_agent.models import Channel

    db = _mock_db()
    pool = _mock_pool()
    db.get_channels.return_value = [Channel(id=1, channel_id=-100, title="T", username="t")]
    pool.resolve_channel.return_value = None
    d = _dispatcher(db=db, pool=pool)
    r = await d._handle_channels_refresh_types({})
    assert r["failed"] == 1


# --- _handle_channels_refresh_types: resolve raises exception ---


async def test_channels_refresh_types_resolve_exception():
    from tg_agent.models import Channel

    db = _mock_db()
    pool = _mock_pool()
    db.get_channels.return_value = [Channel(id=1, channel_id=-100, title="T", username="t")]
    pool.resolve_channel.side_effect = Exception("net error")
    d = _dispatcher(db=db, pool=pool)
    r = await d._handle_channels_refresh_types({})
    assert r["failed"] == 1


# --- _handle_channels_refresh_types: channel without username uses channel_id ---


async def test_channels_refresh_types_no_username():
    from tg_agent.models import Channel

    db = _mock_db()
    pool = _mock_pool()
    db.get_channels.return_value = [Channel(id=1, channel_id=-100, title="T", username=None)]
    pool.resolve_channel.return_value = {"channel_id": -100, "channel_type": "channel"}
    d = _dispatcher(db=db, pool=pool)
    r = await d._handle_channels_refresh_types({})
    assert r["updated"] == 1
    pool.resolve_channel.assert_awaited_once_with(
        "-100", signal_gone=True, numeric_fallback="-100"
    )


# --- _handle_channels_refresh_types: stale @username must not deactivate a live channel ---


async def test_channels_refresh_types_passes_numeric_fallback():
    """#858 review: refresh-types resolves by @username but must pass the numeric
    channel_id as fallback so a stale username can't deactivate a live channel."""
    from tg_agent.models import Channel

    db = _mock_db()
    pool = _mock_pool()
    db.get_channels.return_value = [Channel(id=1, channel_id=-100, title="T", username="oldname")]
    pool.resolve_channel.return_value = {"channel_id": -100, "channel_type": "channel"}
    d = _dispatcher(db=db, pool=pool)
    r = await d._handle_channels_refresh_types({})
    assert r["updated"] == 1
    pool.resolve_channel.assert_awaited_once_with(
        "oldname", signal_gone=True, numeric_fallback="-100"
    )


# --- _handle_channels_refresh_types: resolve returns info with None channel_type ---


async def test_channels_refresh_types_null_type():
    from tg_agent.models import Channel

    db = _mock_db()
    pool = _mock_pool()
    db.get_channels.return_value = [Channel(id=1, channel_id=-100, title="T", username="t")]
    pool.resolve_channel.return_value = {"channel_id": -100, "channel_type": None}
    d = _dispatcher(db=db, pool=pool)
    r = await d._handle_channels_refresh_types({})
    assert r["failed"] == 1


# --- _handle_channels_refresh_meta: meta is None ---


async def test_channels_refresh_meta_none():
    from tg_agent.models import Channel

    db = _mock_db()
    pool = _mock_pool()
    db.get_channels.return_value = [Channel(id=1, channel_id=-100, title="T")]
    pool.fetch_channel_meta.return_value = None
    d = _dispatcher(db=db, pool=pool)
    r = await d._handle_channels_refresh_meta({})
    assert r["failed"] == 1
    assert r["updated"] == 0


# --- _handle_channels_refresh_meta: fetch raises exception ---


async def test_channels_refresh_meta_exception():
    from tg_agent.models import Channel

    db = _mock_db()
    pool = _mock_pool()
    db.get_channels.return_value = [Channel(id=1, channel_id=-100, title="T")]
    pool.fetch_channel_meta.side_effect = Exception("timeout")
    d = _dispatcher(db=db, pool=pool)
    r = await d._handle_channels_refresh_meta({})
    assert r["failed"] == 1


# --- _handle_channels_collect_stats: with collector and channel found ---


async def test_channels_collect_stats_ok():
    from tg_agent.models import Channel

    db = _mock_db()
    ch = Channel(id=1, channel_id=-100, title="Test")
    db.get_channel_by_pk.return_value = ch
    collector = MagicMock()
    collector.collect_channel_stats = AsyncMock(return_value={"subscribers": 500})
    d = _dispatcher(db=db, collector=collector)
    r = await d._handle_channels_collect_stats({"channel_pk": 1})
    assert r["channel_id"] == -100
    assert r["collected"] is True


# --- _handle_channels_collect_stats: collector stored nothing ---


async def test_channels_collect_stats_nothing_stored_fails_the_command():
    """#1973: the collector answers None when nothing was stored — no available
    account, a resolve deferral, a failed lookup. The queue shows the status and
    the error field only, so `collected: False` under SUCCEEDED read as work done."""
    from tg_agent.models import Channel

    db = _mock_db()
    ch = Channel(id=1, channel_id=-100, title="Test")
    db.get_channel_by_pk.return_value = ch
    collector = MagicMock()
    collector.collect_channel_stats = AsyncMock(return_value=None)
    d = _dispatcher(db=db, collector=collector)
    with pytest.raises(RuntimeError, match="stats_not_collected"):
        await d._handle_channels_collect_stats({"channel_pk": 1})


# --- _handle_channels_add_identifier: no meta ---


async def test_channels_add_identifier_no_meta():
    pool = _mock_pool()
    db = _mock_db()
    pool.resolve_channel.return_value = {
        "channel_id": -200, "title": "T", "username": "t", "channel_type": "channel",
    }
    pool.fetch_channel_meta.return_value = None
    d = _dispatcher(db=db, pool=pool)
    r = await d._handle_channels_add_identifier({"identifier": "@t"})
    assert r["channel_id"] == -200
    db.add_channel.assert_awaited_once()


# --- _handle_channels_add_identifier: deactivate flag ---


async def test_channels_add_identifier_deactivate():
    pool = _mock_pool()
    db = _mock_db()
    pool.resolve_channel.return_value = {
        "channel_id": -300, "title": "T", "username": "t",
        "channel_type": "channel", "deactivate": True,
    }
    pool.fetch_channel_meta.return_value = {"about": "a", "linked_chat_id": None, "has_comments": False}
    d = _dispatcher(db=db, pool=pool)
    await d._handle_channels_add_identifier({"identifier": "@t"})
    added_ch = db.add_channel.call_args[0][0]
    assert added_ch.is_active is False


# --- _handle_channels_import_batch: resolve raises exception ---


async def test_channels_import_batch_resolve_exception():
    pool = _mock_pool()
    pool.resolve_channel.side_effect = Exception("net fail")
    d = _dispatcher(pool=pool)
    r = await d._handle_channels_import_batch({"identifiers": ["@x"]})
    assert r["failed"] == 1
    assert r["details"][0]["status"] == "failed"


# --- _handle_channels_import_batch: empty identifiers ---


async def test_channels_import_batch_empty():
    d = _dispatcher()
    r = await d._handle_channels_import_batch({"identifiers": []})
    assert r["added"] == 0
    assert r["skipped"] == 0
    assert r["failed"] == 0


# --- _handle_dialogs_create_channel: with username ---


async def test_dialogs_create_channel_with_username():
    pool = _mock_pool()
    c = AsyncMock()
    channel_obj = MagicMock()
    channel_obj.id = 12345
    channel_obj.username = ""
    result_mock = MagicMock()
    result_mock.chats = [channel_obj]
    c.create_channel = AsyncMock(return_value=result_mock)
    c.update_channel_username = AsyncMock()
    pool.get_native_client_by_phone.return_value = (c, "+1")
    d = _dispatcher(pool=pool)
    r = await d._handle_dialogs_create_channel({
        "phone": "+1", "title": "Test Channel", "about": "desc", "username": "my_channel",
    })
    assert r["channel_username"] == "my_channel"
    assert "t.me/my_channel" in r["invite_link"]


# --- _handle_dialogs_create_channel: username update fails gracefully ---


async def test_dialogs_create_channel_username_fails():
    pool = _mock_pool()
    c = AsyncMock()
    channel_obj = MagicMock()
    channel_obj.id = 12345
    channel_obj.username = ""
    result_mock = MagicMock()
    result_mock.chats = [channel_obj]

    c.create_channel = AsyncMock(return_value=result_mock)
    c.update_channel_username = AsyncMock(side_effect=Exception("username taken"))
    pool.get_native_client_by_phone.return_value = (c, "+1")
    d = _dispatcher(pool=pool)
    r = await d._handle_dialogs_create_channel({
        "phone": "+1", "title": "Test Channel", "username": "taken_name",
    })
    # Username remains empty since update failed
    assert r["channel_username"] == ""
    assert r["invite_link"] == ""


# --- _handle_dialogs_create_channel: no chats in result ---


async def test_dialogs_create_channel_no_chats():
    pool = _mock_pool()
    c = AsyncMock()
    result_mock = MagicMock()
    result_mock.chats = []
    c.create_channel = AsyncMock(return_value=result_mock)
    c.update_channel_username = AsyncMock()
    pool.get_native_client_by_phone.return_value = (c, "+1")
    d = _dispatcher(pool=pool)
    with pytest.raises(RuntimeError, match="Telegram returned empty response"):
        await d._handle_dialogs_create_channel({"phone": "+1", "title": "Test"})


# --- _handle_dialogs_edit_admin: with title ---


async def test_dialogs_edit_admin_with_title():
    pool = _mock_pool()
    c = _client_mock()
    c.edit_admin = AsyncMock()
    pool.get_native_client_by_phone.return_value = (c, "+1")
    d = _dispatcher(pool=pool)
    await d._handle_dialogs_edit_admin({
        "phone": "+1", "chat_id": -100, "user_id": 42, "is_admin": True, "title": "Editor",
    })
    c.edit_admin.assert_awaited_once_with("entity", "entity", is_admin=True, title="Editor")


# --- _handle_dialogs_edit_admin: default is_admin=False ---


async def test_dialogs_edit_admin_default_not_admin():
    pool = _mock_pool()
    c = _client_mock()
    c.edit_admin = AsyncMock()
    # A demotion has an admin to demote (#2325).
    c.get_participant = AsyncMock(return_value=channel_member(42, admin=True))
    pool.get_native_client_by_phone.return_value = (c, "+1")
    d = _dispatcher(pool=pool)
    await d._handle_dialogs_edit_admin({"phone": "+1", "chat_id": -100, "user_id": 42})
    c.edit_admin.assert_awaited_once_with("entity", "entity", is_admin=False)


# --- _handle_dialogs_edit_permissions: with send_media, no until_date ---


async def test_dialogs_edit_permissions_send_media():
    pool = _mock_pool()
    c = _client_mock()
    c.edit_permissions = AsyncMock()
    pool.get_native_client_by_phone.return_value = (c, "+1")
    d = _dispatcher(pool=pool)
    await d._handle_dialogs_edit_permissions({
        "phone": "+1", "chat_id": -100, "user_id": 42,
        "send_messages": True, "send_media": False,
    })
    c.edit_permissions.assert_awaited_once()
    kwargs = c.edit_permissions.call_args[1]
    assert kwargs["send_messages"] is True
    assert kwargs["send_media"] is False
    assert "until_date" not in kwargs


# --- _handle_dialogs_edit_permissions: no extra fields ---


async def test_dialogs_edit_permissions_minimal():
    pool = _mock_pool()
    c = _client_mock()
    c.edit_permissions = AsyncMock()
    pool.get_native_client_by_phone.return_value = (c, "+1")
    d = _dispatcher(pool=pool)
    await d._handle_dialogs_edit_permissions({"phone": "+1", "chat_id": -100, "user_id": 42})
    c.edit_permissions.assert_awaited_once_with("entity", "entity")


# --- _handle_dialogs_unpin_message: no message_id (None) ---


async def test_dialogs_unpin_message_no_id():
    pool = _mock_pool()
    c = _client_mock()
    c.unpin_message = AsyncMock()
    pool.get_native_client_by_phone.return_value = (c, "+1")
    d = _dispatcher(pool=pool)
    r = await d._handle_dialogs_unpin_message({"phone": "+1", "chat_id": -100})
    c.unpin_message.assert_awaited_once_with("entity", None)
    assert r["phone"] == "+1"


# --- _handle_dialogs_mark_read: with max_id ---


async def test_dialogs_mark_read_with_max_id():
    pool = _mock_pool()
    c = _client_mock()
    c.send_read_acknowledge = AsyncMock()
    pool.get_native_client_by_phone.return_value = (c, "+1")
    d = _dispatcher(pool=pool)
    await d._handle_dialogs_mark_read({"phone": "+1", "chat_id": -100, "max_id": 500})
    c.send_read_acknowledge.assert_awaited_once_with("entity", max_id=500)


# --- _handle_dialogs_participants: no search (caches snapshot) ---


async def test_dialogs_participants_cache_no_search():
    db = _mock_db()
    pool = _mock_pool()
    c = _client_mock()
    p = MagicMock(id=10, first_name="X", last_name="Y", username="z")
    c.get_participants = AsyncMock(return_value=[p])
    pool.get_native_client_by_phone.return_value = (c, "+1")
    d = _dispatcher(db=db, pool=pool)
    r = await d._handle_dialogs_participants({"phone": "+1", "chat_id": -100, "limit": 50})
    assert r["total"] == 1
    assert "participants" not in r
    db.repos.runtime_snapshots.upsert_snapshot.assert_awaited_once()


# --- _handle_dialogs_broadcast_stats: empty stats fallback to raw ---


async def test_dialogs_broadcast_stats_raw_fallback():
    db = _mock_db()
    pool = _mock_pool()
    c = _client_mock()
    stats = MagicMock()
    stats.followers = None
    stats.views_per_post = None
    stats.shares_per_post = None
    stats.reactions_per_post = None
    stats.forwards_per_post = None
    stats.period = None
    stats.enabled_notifications = None
    stats.configure_mock(__str__=lambda self: "raw_stats_data")
    c.get_broadcast_stats = AsyncMock(return_value=stats)
    pool.get_native_client_by_phone.return_value = (c, "+1")
    d = _dispatcher(db=db, pool=pool)
    r = await d._handle_dialogs_broadcast_stats({"phone": "+1", "chat_id": -100})
    assert r["phone"] == "+1"
    snap_call = db.repos.runtime_snapshots.upsert_snapshot.call_args
    snap_payload = snap_call[0][0].payload
    assert "raw" in snap_payload["stats"]


# --- _handle_dialogs_broadcast_stats: attr with no .current (str fallback) ---


async def test_dialogs_broadcast_stats_str_value():
    db = _mock_db()
    pool = _mock_pool()
    c = _client_mock()
    stats = MagicMock()
    stats.followers = "some_string_value"  # no .current attr
    stats.views_per_post = None
    stats.shares_per_post = None
    stats.reactions_per_post = None
    stats.forwards_per_post = None
    stats.period = None
    stats.enabled_notifications = None
    c.get_broadcast_stats = AsyncMock(return_value=stats)
    pool.get_native_client_by_phone.return_value = (c, "+1")
    d = _dispatcher(db=db, pool=pool)
    await d._handle_dialogs_broadcast_stats({"phone": "+1", "chat_id": -100})
    snap_call = db.repos.runtime_snapshots.upsert_snapshot.call_args
    snap_payload = snap_call[0][0].payload
    assert snap_payload["stats"]["followers"] == "some_string_value"


# --- _handle_dialogs_broadcast_stats: with period dates ---


async def test_dialogs_broadcast_stats_with_period():
    from datetime import datetime, timezone

    db = _mock_db()
    pool = _mock_pool()
    c = _client_mock()
    stats = MagicMock()
    stats.followers = None
    stats.views_per_post = None
    stats.shares_per_post = None
    stats.reactions_per_post = None
    stats.forwards_per_post = None
    period = MagicMock()
    period.min_date = datetime(2026, 1, 1, tzinfo=timezone.utc).replace(tzinfo=None)
    period.max_date = datetime(2026, 12, 31, tzinfo=timezone.utc).replace(tzinfo=None)
    stats.period = period
    stats.enabled_notifications = None
    c.get_broadcast_stats = AsyncMock(return_value=stats)
    pool.get_native_client_by_phone.return_value = (c, "+1")
    d = _dispatcher(db=db, pool=pool)
    await d._handle_dialogs_broadcast_stats({"phone": "+1", "chat_id": -100})
    snap_call = db.repos.runtime_snapshots.upsert_snapshot.call_args
    snap_payload = snap_call[0][0].payload
    assert "period" in snap_payload["stats"]
    assert snap_payload["stats"]["period"]["min_date"] == "2026-01-01T00:00:00"


# --- _handle_accounts_connect: with premium fetch ---


async def test_accounts_connect_with_premium():
    from tg_agent.models import Account

    db = _mock_db()
    pool = _mock_pool()
    db.get_accounts.return_value = [Account(id=1, phone="+1", session_string="s", is_primary=True)]
    pool.add_client = AsyncMock()

    session_mock = MagicMock()
    me = MagicMock()
    me.premium = True
    session_mock.fetch_me = AsyncMock(return_value=me)
    pool.get_client_by_phone = AsyncMock(return_value=(session_mock, "+1"))

    d = _dispatcher(db=db, pool=pool)
    r = await d._handle_accounts_connect({"phone": "+1"})
    assert r["is_premium"] is True
    db.update_account_premium.assert_awaited_once_with("+1", True)
    pool.release_client.assert_awaited_once_with("+1")


# --- _handle_accounts_toggle: activate inactive account ---


async def test_accounts_toggle_activate():
    from tg_agent.models import Account

    db = _mock_db()
    pool = _mock_pool()
    db.get_accounts.return_value = [Account(id=2, phone="+2", session_string="s", is_active=False)]
    d = _dispatcher(db=db, pool=pool)
    r = await d._handle_accounts_toggle({"account_id": 2})
    assert r["is_active"] is True
    pool.add_client.assert_awaited_once_with("+2", "s")


# --- _handle_accounts_toggle: add_client failure ---


async def test_accounts_toggle_deactivate_remove_failure():
    from tg_agent.models import Account

    db = _mock_db()
    pool = _mock_pool()
    db.get_accounts.return_value = [Account(id=1, phone="+1", session_string="s", is_active=True)]
    pool.remove_client = AsyncMock(side_effect=Exception("cannot remove"))
    d = _dispatcher(db=db, pool=pool)
    # Should not raise; exception is caught and logged
    r = await d._handle_accounts_toggle({"account_id": 1})
    assert r["is_active"] is False


# --- _handle_accounts_toggle: activate failure ---


async def test_accounts_toggle_activate_add_failure():
    from tg_agent.models import Account

    db = _mock_db()
    pool = _mock_pool()
    db.get_accounts.return_value = [Account(id=2, phone="+2", session_string="s", is_active=False)]
    pool.add_client = AsyncMock(side_effect=Exception("cannot add"))
    d = _dispatcher(db=db, pool=pool)
    # Should not raise; exception is caught and logged
    r = await d._handle_accounts_toggle({"account_id": 2})
    assert r["is_active"] is True



async def test_accounts_toggle_activate_refreshes_premium():
    from tg_agent.models import Account

    db = _mock_db()
    pool = _mock_pool()
    db.get_accounts.return_value = [Account(id=2, phone="+2", session_string="s", is_active=False)]
    session = MagicMock()
    session.fetch_me = AsyncMock(return_value=MagicMock(premium=True))
    pool.get_client_by_phone = AsyncMock(return_value=(session, "+2"))
    d = _dispatcher(db=db, pool=pool)
    r = await d._handle_accounts_toggle({"account_id": 2})
    assert r["is_active"] is True
    db.update_account_premium.assert_awaited_once_with("+2", True)
    pool.release_client.assert_awaited_once_with("+2")


async def test_accounts_toggle_activate_premium_fetch_failure_is_best_effort():
    from tg_agent.models import Account

    db = _mock_db()
    pool = _mock_pool()
    db.get_accounts.return_value = [Account(id=2, phone="+2", session_string="s", is_active=False)]
    session = MagicMock()
    session.fetch_me = AsyncMock(side_effect=Exception("rpc down"))
    pool.get_client_by_phone = AsyncMock(return_value=(session, "+2"))
    d = _dispatcher(db=db, pool=pool)
    r = await d._handle_accounts_toggle({"account_id": 2})
    assert r["is_active"] is True
    db.update_account_premium.assert_not_awaited()
    pool.release_client.assert_awaited_once_with("+2")


async def test_accounts_toggle_deactivate_does_not_touch_premium():
    from tg_agent.models import Account

    db = _mock_db()
    pool = _mock_pool()
    db.get_accounts.return_value = [Account(id=1, phone="+1", session_string="s", is_active=True)]
    d = _dispatcher(db=db, pool=pool)
    await d._handle_accounts_toggle({"account_id": 1})
    pool.get_client_by_phone.assert_not_awaited()
    db.update_account_premium.assert_not_awaited()

# --- _handle_accounts_delete: remove_client failure ---


async def test_accounts_delete_remove_failure():
    db = _mock_db()
    pool = _mock_pool()
    db.get_accounts.side_effect = AssertionError("delete must not decrypt sessions")
    pool.remove_client = AsyncMock(side_effect=Exception("err"))
    d = _dispatcher(db=db, pool=pool)
    r = await d._handle_accounts_delete({"account_id": 1, "phone": "+1"})
    assert r["deleted"] is False
    assert r["client_removed"] is True
    db.delete_account.assert_not_awaited()
    db.get_accounts.assert_not_awaited()


# --- _handle_accounts_delete: account not found (still deletes by id) ---


async def test_accounts_delete_not_found():
    db = _mock_db()
    pool = _mock_pool()
    db.get_accounts.side_effect = AssertionError("delete must not decrypt sessions")
    db.get_account_summaries.return_value = []
    d = _dispatcher(db=db, pool=pool)
    r = await d._handle_accounts_delete({"account_id": 99})
    assert r["deleted"] is True
    pool.remove_client.assert_not_awaited()
    db.delete_account.assert_awaited_once_with(99)
    db.get_accounts.assert_not_awaited()


# --- _handle_moderation_publish_run: pipeline not found ---


async def test_moderation_publish_run_pipeline_not_found():
    db = _mock_db()
    pool = _mock_pool()
    run_mock = MagicMock()
    db.repos.generation_runs.get.return_value = run_mock
    d = _dispatcher(db=db, pool=pool)
    with patch("tg_agent.services.pipeline_service.PipelineService") as mock_ps:
        mock_ps.return_value.get = AsyncMock(return_value=None)
        with pytest.raises(RuntimeError, match="pipeline_invalid"):
            await d._handle_moderation_publish_run({"run_id": 1, "pipeline_id": 1})


# --- _handle_moderation_publish_run: success ---


async def test_moderation_publish_run_success():
    db = _mock_db()
    pool = _mock_pool()
    run_mock = MagicMock()
    db.repos.generation_runs.get.return_value = run_mock
    pipeline_mock = MagicMock()
    d = _dispatcher(db=db, pool=pool)
    with patch("tg_agent.services.pipeline_service.PipelineService") as mock_ps, \
         patch("tg_agent.services.publish_service.PublishService") as mock_pubsvc:
        mock_ps.return_value.get = AsyncMock(return_value=pipeline_mock)
        pub_result = MagicMock(success=True)
        mock_pubsvc.return_value.publish_run = AsyncMock(return_value=[pub_result])
        r = await d._handle_moderation_publish_run({"run_id": 1, "pipeline_id": 1})
    assert r["run_id"] == 1
    assert r["published"] == 1


# --- _handle_moderation_publish_run: publish fails ---


async def test_moderation_publish_run_publish_fails():
    db = _mock_db()
    pool = _mock_pool()
    run_mock = MagicMock()
    db.repos.generation_runs.get.return_value = run_mock
    pipeline_mock = MagicMock()
    d = _dispatcher(db=db, pool=pool)
    with patch("tg_agent.services.pipeline_service.PipelineService") as mock_ps, \
         patch("tg_agent.services.publish_service.PublishService") as mock_pubsvc:
        mock_ps.return_value.get = AsyncMock(return_value=pipeline_mock)
        pub_result = MagicMock(success=False)
        mock_pubsvc.return_value.publish_run = AsyncMock(return_value=[pub_result])
        with pytest.raises(RuntimeError, match="pipeline_run_failed"):
            await d._handle_moderation_publish_run({"run_id": 1, "pipeline_id": 1})


# --- _handle_moderation_publish_run: empty results ---


async def test_moderation_publish_run_empty_results():
    db = _mock_db()
    pool = _mock_pool()
    run_mock = MagicMock()
    db.repos.generation_runs.get.return_value = run_mock
    pipeline_mock = MagicMock()
    d = _dispatcher(db=db, pool=pool)
    with patch("tg_agent.services.pipeline_service.PipelineService") as mock_ps, \
         patch("tg_agent.services.publish_service.PublishService") as mock_pubsvc:
        mock_ps.return_value.get = AsyncMock(return_value=pipeline_mock)
        mock_pubsvc.return_value.publish_run = AsyncMock(return_value=[])
        with pytest.raises(RuntimeError, match="pipeline_run_failed"):
            await d._handle_moderation_publish_run({"run_id": 1, "pipeline_id": 1})


# --- _handle_agent_forum_topics_refresh: empty topics ---


async def test_forum_topics_refresh_empty():
    db = _mock_db()
    pool = _mock_pool()
    pool.get_forum_topics.return_value = []
    d = _dispatcher(db=db, pool=pool)
    r = await d._handle_agent_forum_topics_refresh({"channel_id": -100})
    assert r["count"] == 0
    # No DB writes for empty topics
    db.upsert_forum_topics.assert_not_awaited()


# --- _handle_dialogs_download_media: message not found ---


async def test_download_media_message_not_found(tmp_path, monkeypatch):
    db = Database(str(tmp_path / "test.db"), session_encryption_secret="test-session-encryption-key")
    await db.initialize()
    try:
        pool = MagicMock()
        pool.release_client = AsyncMock()

        client = MagicMock()

        async def empty_iter(*a, **kw):
            return
            yield  # make it an async generator

        client.iter_messages = lambda entity, ids: empty_iter()
        client.get_entity = AsyncMock(return_value=MagicMock())
        client.get_input_entity = AsyncMock(return_value=MagicMock())
        pool.get_native_client_by_phone = AsyncMock(return_value=(client, "+123"))

        dispatcher = TelegramCommandDispatcher(db, pool)

        with pytest.raises(RuntimeError, match="message_not_found"):
            await dispatcher._handle_dialogs_download_media(
                {"phone": "+123", "chat_id": 1, "message_id": 42}
            )
    finally:
        await db.close()


# --- _handle_dialogs_download_media: no media in message ---


async def test_download_media_no_media(tmp_path, monkeypatch):
    db = Database(str(tmp_path / "test.db"), session_encryption_secret="test-session-encryption-key")
    await db.initialize()
    try:
        pool = MagicMock()
        pool.release_client = AsyncMock()

        client = MagicMock()

        msg = MagicMock()

        async def single_msg(*a, **kw):
            yield msg

        client.iter_messages = lambda entity, ids: single_msg()
        client.download_media = AsyncMock(return_value=None)
        client.get_entity = AsyncMock(return_value=MagicMock())
        client.get_input_entity = AsyncMock(return_value=MagicMock())
        pool.get_native_client_by_phone = AsyncMock(return_value=(client, "+123"))

        dispatcher = TelegramCommandDispatcher(db, pool)

        with pytest.raises(RuntimeError, match="no_media"):
            await dispatcher._handle_dialogs_download_media(
                {"phone": "+123", "chat_id": 1, "message_id": 42}
            )
    finally:
        await db.close()


# --- _run_loop: sleep when no command ---


async def test_run_loop_sleeps_on_no_command():
    db = _mock_db()
    pool = _mock_pool()
    d = _dispatcher(db=db, pool=pool)

    claim_count = 0

    async def claim_none_then_stop():
        nonlocal claim_count
        claim_count += 1
        if claim_count >= 2:
            d._stop_event.set()
        return None

    db.repos.telegram_commands.claim_next_command = claim_none_then_stop

    with patch("tg_agent.services.telegram_command_dispatcher.asyncio.sleep", new_callable=AsyncMock) as mock_sleep:
        await d._run_loop()
    # The loop runs twice (claim_count hits 2 and sets _stop_event); each None
    # claim triggers a sleep, so exactly 2 sleeps occur.
    assert mock_sleep.await_count == 2


# --- _handle_dialogs_leave: empty dialogs list ---


async def test_dialogs_leave_empty():
    pool = _mock_pool()
    pool.leave_channels.return_value = {}
    d = _dispatcher(pool=pool)
    r = await d._handle_dialogs_leave({"phone": "+1", "dialogs": []})
    assert r["left"] == 0
    assert r["failed"] == 0


# --- _handle_dialogs_pin_message: with notify=True ---


async def test_dialogs_pin_with_notify():
    pool = _mock_pool()
    c = _client_mock()
    c.pin_message = AsyncMock()
    pool.get_native_client_by_phone.return_value = (c, "+1")
    d = _dispatcher(pool=pool)
    await d._handle_dialogs_pin_message({"phone": "+1", "chat_id": -100, "message_id": 1, "notify": True})
    c.pin_message.assert_awaited_once_with("entity", 1, notify=True)


# --- _notification_target_service ---


async def test_notification_target_service():
    db = _mock_db()
    pool = _mock_pool()
    d = _dispatcher(db=db, pool=pool)
    with patch("tg_agent.services.telegram_command_dispatcher.NotificationTargetService") as mock_nts, \
         patch("tg_agent.database.bundles.NotificationBundle") as mock_bundle:
        mock_bundle.from_database.return_value = MagicMock()
        d._notification_target_service()
        mock_nts.assert_called_once()


# --- _handle_dialogs_send: message without id attr ---


async def test_dialogs_send_message_no_id():
    pool = _mock_pool()
    c = _client_mock()
    c.send_message = AsyncMock(return_value="not_a_message_object")
    pool.get_native_client_by_phone.return_value = (c, "+1")
    d = _dispatcher(pool=pool)
    r = await d._handle_dialogs_send({"phone": "+1", "recipient": "-100", "text": "hi"})
    assert r["message_id"] is None
    pool.release_client.assert_awaited_once_with("+1")


# --- _handle_dialogs_edit_permissions: with until_date ---


async def test_dialogs_edit_permissions_with_until_date():
    pool = _mock_pool()
    c = _client_mock()
    c.edit_permissions = AsyncMock()
    pool.get_native_client_by_phone.return_value = (c, "+1")
    d = _dispatcher(pool=pool)
    await d._handle_dialogs_edit_permissions({
        "phone": "+1", "chat_id": -100, "user_id": 42,
        "until_date": "2026-12-31T23:59:59",
    })
    kwargs = c.edit_permissions.call_args[1]
    assert "until_date" in kwargs


# --- _handle_search_telegram: proxies live Telegram search to the worker (#643) ---


async def test_search_telegram_handler_routes_premium():
    from tg_agent.models import Message, SearchResult

    engine = MagicMock()
    msg = Message(
        channel_id=-100, message_id=1, text="hit",
        date=datetime(2025, 1, 1, tzinfo=timezone.utc),
    )
    engine.search_telegram = AsyncMock(return_value=SearchResult(messages=[msg], total=1, query="q"))
    d = _dispatcher(search_engine=engine)

    out = await d._handle_search_telegram({"mode": "telegram", "query": "q", "limit": 25})

    engine.search_telegram.assert_awaited_once_with("q", limit=25, date_from=None, date_to=None)
    assert out["result"]["total"] == 1
    assert out["result"]["messages"][0]["text"] == "hit"
    # result_payload must round-trip back into a SearchResult
    assert SearchResult.model_validate(out["result"]).messages[0].message_id == 1


async def test_search_telegram_handler_routes_my_chats_and_channel():
    from tg_agent.models import SearchResult

    engine = MagicMock()
    engine.search_my_chats = AsyncMock(return_value=SearchResult(messages=[], total=0, query="q"))
    engine.search_in_channel = AsyncMock(return_value=SearchResult(messages=[], total=0, query="q"))
    d = _dispatcher(search_engine=engine)

    await d._handle_search_telegram({"mode": "my_chats", "query": "q", "limit": 10})
    engine.search_my_chats.assert_awaited_once_with("q", limit=10)

    await d._handle_search_telegram({"mode": "channel", "query": "q", "limit": 10, "channel_id": -100500})
    engine.search_in_channel.assert_awaited_once_with(-100500, "q", limit=10)


async def test_search_telegram_handler_without_engine_raises():
    d = _dispatcher(search_engine=None)
    with pytest.raises(RuntimeError, match="Search engine unavailable"):
        await d._handle_search_telegram({"mode": "telegram", "query": "q"})


async def test_search_telegram_handler_passes_date_window():
    """#1750: the web proxy payload may carry date_from/date_to — forwarded to the engine."""
    from tg_agent.models import SearchResult

    engine = MagicMock()
    engine.search_telegram = AsyncMock(return_value=SearchResult(messages=[], total=0, query="q"))
    d = _dispatcher(search_engine=engine)

    await d._handle_search_telegram({
        "mode": "telegram", "query": "q", "limit": 30,
        "date_from": "2026-10-19", "date_to": "2026-11-02",
    })

    engine.search_telegram.assert_awaited_once_with(
        "q", limit=30, date_from="2026-10-19", date_to="2026-11-02"
    )

    # Empty strings mean "no window" — normalized to None, not passed through.
    await d._handle_search_telegram({
        "mode": "telegram", "query": "q", "limit": 30, "date_from": "", "date_to": "",
    })
    engine.search_telegram.assert_awaited_with("q", limit=30, date_from=None, date_to=None)


async def test_run_loop_logs_search_telegram_command_context(caplog):
    from tg_agent.models import SearchResult

    db = _mock_db()
    pool = _mock_pool()
    engine = MagicMock()
    engine.search_telegram = AsyncMock(return_value=SearchResult(messages=[], total=0, query="q"))
    command = TelegramCommand(
        id=44,
        command_type="search.telegram",
        payload={"mode": "telegram", "query": "q", "limit": 5},
    )
    dispatcher = _dispatcher(db=db, pool=pool, search_engine=engine)

    async def claim_once():
        dispatcher._stop_event.set()
        return command

    db.repos.telegram_commands.claim_next_command = claim_once
    caplog.set_level(logging.INFO, logger="tg_agent.services.telegram_command_dispatcher")

    await dispatcher._run_loop()

    assert "telegram_search_command start command_id=44" in caplog.text
    assert "telegram_search_command success command_id=44" in caplog.text
    assert "query_hash=" in caplog.text
    update_call = db.repos.telegram_commands.update_command.call_args
    assert update_call is not None
    assert update_call[1]["status"] == TelegramCommandStatus.SUCCEEDED


# --- #2066: a live search that failed is not a successful empty one ---


def _flooded_search() -> SearchResult:
    until = datetime.now(timezone.utc) + timedelta(seconds=12)
    detail = f"Flood wait 12s until {until.isoformat()} UTC for +1"
    return SearchResult(
        messages=[],
        total=0,
        query="q",
        error=detail,
        flood_wait=FloodWaitInfo(
            operation="search_my_chats",
            phone="+1",
            wait_seconds=12,
            next_available_at_utc=until,
            detail=detail,
        ),
    )


async def test_search_telegram_flood_wait_is_the_queue_deferral_not_a_result():
    """The engine reports a failed live read as data (``SearchResult.error``);
    the queue speaks in statuses. A flood goes back to the signal every other
    command is deferred by, so the row gets the cause and the deadline."""
    result = _flooded_search()
    engine = MagicMock()
    engine.search_my_chats = AsyncMock(return_value=result)
    d = _dispatcher(search_engine=engine)

    with pytest.raises(HandledFloodWaitError) as caught:
        await d._handle_search_telegram({"mode": "my_chats", "query": "q", "limit": 5})

    assert caught.value.info == result.flood_wait


async def test_search_telegram_other_failure_is_an_error_not_an_empty_success():
    engine = MagicMock()
    engine.search_telegram = AsyncMock(
        return_value=SearchResult(
            messages=[], total=0, query="q", error="Лимит Premium-поиска исчерпан на сегодня."
        )
    )
    d = _dispatcher(search_engine=engine)

    with pytest.raises(RuntimeError, match="исчерпан"):
        await d._handle_search_telegram({"mode": "telegram", "query": "q"})


async def test_run_loop_never_records_a_flooded_search_as_succeeded(db):
    """#2066: the stored row is what `dialogs queue status` and the web read. A
    search Telegram cut short by a FloodWait used to end ``succeeded`` with zero
    results and no error — a complete empty search to every consumer."""
    repo = db.repos.telegram_commands
    result = _flooded_search()
    flood = result.flood_wait
    assert flood is not None
    engine = MagicMock()
    engine.search_my_chats = AsyncMock(return_value=result)
    command_id = await repo.create_command(
        TelegramCommand(
            command_type="search.telegram",
            payload={"mode": "my_chats", "query": "q", "limit": 5},
        )
    )
    d = TelegramCommandDispatcher(db, _mock_pool(), search_engine=engine)

    await d._run_iteration()

    stored = await repo.get_command(command_id)
    assert stored is not None
    assert stored.status == TelegramCommandStatus.PENDING
    assert stored.run_after == flood.next_available_at_utc + timedelta(seconds=1)
    assert stored.error == result.error
    assert stored.result_payload is not None
    assert stored.result_payload["state"] == "waiting_flood_wait"
    assert stored.result_payload["operation"] == "search_my_chats"
    summary = await TelegramCommandService(db).summary()
    assert summary[TelegramCommandStatus.SUCCEEDED] == 0
    assert summary[TelegramCommandStatus.PENDING] == 1


async def test_collection_pause_sets_setting_and_pauses():
    db = _mock_db()
    db.set_setting = AsyncMock()
    queue = MagicMock()
    d = _dispatcher(db=db, collection_queue=queue)
    result = await d._handle_collection_pause({})
    db.set_setting.assert_awaited_once_with("collection_queue_paused", "1")
    queue.pause.assert_called_once_with()
    assert result == {"paused": True}


async def test_collection_resume_sets_setting_and_resumes():
    db = _mock_db()
    db.set_setting = AsyncMock()
    queue = MagicMock()
    d = _dispatcher(db=db, collection_queue=queue)
    result = await d._handle_collection_resume({})
    db.set_setting.assert_awaited_once_with("collection_queue_paused", "0")
    queue.resume.assert_called_once_with()
    assert result == {"paused": False}


async def test_collection_pause_without_queue_still_sets_setting():
    db = _mock_db()
    db.set_setting = AsyncMock()
    d = _dispatcher(db=db, collection_queue=None)
    result = await d._handle_collection_pause({})
    db.set_setting.assert_awaited_once_with("collection_queue_paused", "1")
    assert result == {"paused": True}


async def test_run_loop_survives_busy_error_from_claim():
    """A transient DatabaseBusyError from claim_next_command must NOT kill the
    dispatcher coroutine (regression: "Task exception was never retrieved").
    The loop must back off and continue claiming commands.
    """
    from tg_agent.database import DatabaseBusyError

    db = _mock_db()
    pool = _mock_pool()
    d = _dispatcher(db=db, pool=pool)

    calls = 0

    async def claim_busy_then_stop():
        nonlocal calls
        calls += 1
        if calls == 1:
            raise DatabaseBusyError("Database is busy. Retry the request in a few seconds.")
        d._stop_event.set()
        return None

    db.repos.telegram_commands.claim_next_command = claim_busy_then_stop

    with patch.object(mod.asyncio, "sleep", new_callable=AsyncMock):
        await d._run_loop()

    assert calls == 2


# ── channels.refresh_types deactivation (audit #835/8) ─────────────────────────


class TestRefreshTypesDeactivation:
    @pytest.mark.anyio
    async def test_deactivates_gone_quarantines_review_skips_transient_updates_ok(self):
        from types import SimpleNamespace

        db = MagicMock()
        ch_gone = SimpleNamespace(id=1, channel_id=111, username="gone", title="Gone",
                                  needs_review=False)
        ch_transient = SimpleNamespace(id=2, channel_id=222, username="slow", title="Slow",
                                       needs_review=False)
        ch_ok = SimpleNamespace(id=3, channel_id=333, username="ok", title="Ok",
                                needs_review=False)
        ch_review = SimpleNamespace(id=4, channel_id=444, username="maybe", title="Maybe",
                                    needs_review=False)
        db.get_channels = AsyncMock(return_value=[ch_gone, ch_transient, ch_ok, ch_review])
        db.set_channel_active = AsyncMock()
        db.set_channel_type = AsyncMock()
        db.repos.channels.set_channel_review = AsyncMock()
        db.repos.channels.clear_channel_review = AsyncMock()
        pool = MagicMock()
        pool.resolve_channel = AsyncMock(
            side_effect=[
                {"gone": True},               # definitive not-found -> deactivate
                None,                          # transient failure -> skip, stay active
                {"channel_type": "channel"},   # resolved -> update
                {"review": True, "reason": "numeric_unresolved"},  # uncertain -> quarantine
            ]
        )

        d = TelegramCommandDispatcher(db, pool)
        result = await d._handle_channels_refresh_types({})

        assert result == {"updated": 1, "failed": 1, "deactivated": 1, "quarantined": 1}
        db.set_channel_active.assert_awaited_once_with(1, False)
        # uncertain channel must be quarantined, NOT deactivated
        db.repos.channels.set_channel_review.assert_awaited_once_with(4, "numeric_unresolved")
        assert all(call.args[0] != 4 for call in db.set_channel_active.await_args_list)
        # transient channel must NOT be deactivated
        assert all(call.args[0] != 2 for call in db.set_channel_active.await_args_list)


# ── _unwrap_result_payload (audit #838/9, #838/4) ──────────────────────────────


class TestUnwrapResultPayload:
    def test_uses_envelope_when_present(self):
        assert TelegramCommandDispatcher._unwrap_result_payload({"result": {"a": 1}}) == {"a": 1}

    def test_preserves_flat_dict(self):
        # ~40 handlers return a flat dict; it must be persisted, not dropped to {}.
        flat = {"phone": "+7", "scope": "all", "total": 3, "participants": [{"id": 1}]}
        assert TelegramCommandDispatcher._unwrap_result_payload(flat) == flat

    def test_excludes_reserved_payload_update(self):
        out = TelegramCommandDispatcher._unwrap_result_payload(
            {"updated": 2, "payload_update": {"x": 1}}
        )
        assert out == {"updated": 2}

    def test_non_dict_returns_empty(self):
        assert TelegramCommandDispatcher._unwrap_result_payload(None) == {}

    def test_envelope_non_dict_inner_returns_empty(self):
        assert TelegramCommandDispatcher._unwrap_result_payload({"result": "x"}) == {}
