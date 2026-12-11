"""The gateway's production connection cache with a local transport double (#1868).

Projects reach an account through ``LiveTelegramAccess.connection`` (the relay
hub asks for it on every request): one live connection per account however many
projects use it, one DM handler, and every granted project sees each DM event.
"""

import asyncio
import logging
import time
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any, cast

import pytest
from telethon_floodgate import (
    FloodCircuitBreaker,
    TelegramRateLimitedError,
    TelegramRateLimitGate,
    TelegramRpcDeferredError,
)

from tg_agent.gateway import runtime
from tg_agent.gateway.store import GatewayStore
from tg_agent.gateway.telegram import LiveTelegramAccess
from tg_agent.telegram.session_lock import release_all_session_locks
from tg_shared.auth import TelegramAuth

# real_cli_client: the saved-session connect+authorize funnel is answered offline for
# the ``LocalClient`` each account is served (tests/conftest.py).
pytestmark = [pytest.mark.aiosqlite_serial, pytest.mark.real_cli_client]

PROJECTS = ("11111111-1111-4111-8111-111111111111", "22222222-2222-4222-8222-222222222222")


class LocalClient:
    def __init__(self, *, premium=True):
        self.disconnected = False
        self.handlers = []
        self.premium = premium
        self.me_checks = 0  # fetch_me calls: the live verification of the premium flag

    def add_event_handler(self, callback, builder):
        self.handlers.append(callback)

    async def get_me(self):
        self.me_checks += 1
        return SimpleNamespace(id=10, first_name="Shared", last_name="Account", username="shared",
                               premium=self.premium)

    def is_connected(self):
        return not self.disconnected

    async def disconnect(self):
        self.disconnected = True


class LocalTransport:
    """The gateway's connections as telethon-cli hands them out (#2285): one
    ``LocalClient`` per account, no network. ``serve`` binds a client to an account —
    the key the gateway's pool leases by."""

    def __init__(self, telethon_cli_spy):
        self._spy = telethon_cli_spy

    def serve(self, account: str, client: LocalClient | None = None) -> LocalClient:
        client = client or LocalClient()
        self._spy.bind(account, client)
        return client

    @property
    def connections(self) -> list[LocalClient]:
        """The clients the gateway asked telethon-cli for, in that order."""
        return [client for _namespace, client in self._spy.created]


async def test_projects_share_one_live_connection_and_every_project_sees_each_dm(
    tmp_path, monkeypatch, telethon_cli_spy
):
    monkeypatch.setenv("TGCF_SESSION_LOCK_DIR", str(tmp_path / "locks"))
    store = GatewayStore(tmp_path / "gateway")
    await store.open()
    transport = LocalTransport(telethon_cli_spy)
    access = LiveTelegramAccess(store, TelegramAuth(1, "hash"))
    notified = []

    async def on_event(account):
        notified.append(account)

    access.on_event = on_event
    try:
        account = await store.import_account("+100", "local-transport-session")
        transport.serve(account, LocalClient(premium=False))
        for index, project in enumerate(PROJECTS):
            await store.register_project(project, tmp_path / project, str(index) * 40)
            await store.grant(project, account)

        sessions = await asyncio.gather(*(access.connection(project, account) for project in PROJECTS))

        assert sessions[0].raw_client is sessions[1].raw_client
        assert len(transport.connections) == 1
        assert len(transport.connections[0].handlers) == 2  # NewMessage + MessageDeleted
        event = SimpleNamespace(chat_id=123, message=SimpleNamespace(
            id=7, raw_text="incoming DM", out=False, date=datetime.now(timezone.utc),
        ))
        await transport.connections[0].handlers[0](event)
        await transport.connections[0].handlers[1](SimpleNamespace(chat_id=123, deleted_ids=[7]))
        delivered = [await store.events(project, 0) for project in PROJECTS]
        assert delivered[0] == delivered[1]
        assert delivered[0][0]["payload"]["text"] == "incoming DM"
        assert delivered[0][1]["payload"]["kind"] == "deleted"
        assert notified == [account, account]
        assert (await access.connection(PROJECTS[0], account)).raw_client is sessions[0].raw_client
        assert len(transport.connections) == 1

        await access.close()

        assert transport.connections[0].disconnected
    finally:
        await access.close()
        await store.close()
        release_all_session_locks()


async def test_housekeeping_reconnects_accounts_that_could_not_connect_at_startup(monkeypatch):
    """An account flooded when the gateway started connects once the wait is over."""
    monkeypatch.setattr(runtime, "FLOOD_GUARD_PERSIST_INTERVAL_SEC", 0.01)
    retried = asyncio.Event()
    starts = []

    class Store:
        async def expire_events(self, *, now):
            pass

    class Access:
        async def start(self):
            starts.append(1)
            if len(starts) >= 2:
                retried.set()

    housekeeping = asyncio.create_task(runtime._housekeeping(cast(GatewayStore, Store()), Access()))
    try:
        async with asyncio.timeout(5):
            await retried.wait()
    finally:
        housekeeping.cancel()
        await asyncio.gather(housekeeping, return_exceptions=True)


class _GuardedPool:
    """Real floodgate guards over one gateway account (no Telegram)."""

    def __init__(self):
        self.clients = {"acc1": object(), "acc2": object()}
        self._rate_limit_gate = TelegramRateLimitGate()
        self._flood_breaker = FloodCircuitBreaker()

    def get_resolve_username_backoff_remaining_sec(self, account: str) -> int:
        return 0

    def is_warming(self) -> bool:
        return False

    def flood_cause(self, account: str) -> None:
        return None


async def test_account_status_carries_the_blocked_read_state():
    """#2004: the gateway status op shows WHY an account's reads stall."""
    access = LiveTelegramAccess(cast(GatewayStore, SimpleNamespace(root=None)), TelegramAuth(1, "hash"))
    pool = _GuardedPool()
    cast(Any, access)._pool = pool
    for _ in range(3):
        pool._flood_breaker.record_flood("rpc:GetHistoryRequest", "acc1")
    try:
        blocked = access.account_status("acc1")["read_block"]
        assert blocked is not None
        assert "breaker" in blocked["reason"]
        assert blocked["until"]
        assert access.account_status("acc2")["read_block"] is None
    finally:
        cast(Any, access)._pool = None


async def test_note_read_blocks_logs_one_line_per_transition(caplog):
    access = LiveTelegramAccess(cast(GatewayStore, SimpleNamespace(root=None)), TelegramAuth(1, "hash"))
    pool = _GuardedPool()
    cast(Any, access)._pool = pool
    for _ in range(3):
        pool._flood_breaker.record_flood("rpc:GetHistoryRequest", "acc1")
    with caplog.at_level(logging.INFO, logger="tg_agent.telegram.block_state"):
        access.note_read_blocks()
        access.note_read_blocks()
        warnings = [
            record for record in caplog.records
            if record.name == "tg_agent.telegram.block_state" and record.levelno == logging.WARNING
        ]
        assert len(warnings) == 1  # deduped, never per poll

        pool._flood_breaker.reset(phone="acc1")
        access.note_read_blocks()
        resumed = [
            record for record in caplog.records
            if record.name == "tg_agent.telegram.block_state" and record.levelno == logging.INFO
        ]
        assert len(resumed) == 1
        assert "unblocked" in resumed[0].getMessage()
    cast(Any, access)._pool = None


async def test_a_repeated_account_failure_is_reported_once(tmp_path, monkeypatch, caplog):
    store = GatewayStore(tmp_path / "gateway")
    await store.open()
    access = LiveTelegramAccess(store, TelegramAuth(1, "hash"))

    async def unavailable(project, account):
        raise ConnectionError("network down")

    monkeypatch.setattr(access, "connection", unavailable)
    try:
        with caplog.at_level(logging.DEBUG, logger="tg_agent.gateway.telegram"):
            await access._warm(PROJECTS[0], "acc-1")
            await access._warm(PROJECTS[0], "acc-1")  # the next housekeeping round
        warning, repeat = caplog.records
        assert [warning.levelno, repeat.levelno] == [logging.WARNING, logging.DEBUG]
        # The first report names the account and the cause, with the traceback;
        # the repeat stays a one-line debug note.
        assert "acc-1" in warning.getMessage() and "network down" in warning.getMessage()
        assert warning.exc_info and not repeat.exc_info
    finally:
        await access.close()
        await store.close()


async def test_a_deferred_warm_waits_out_the_gate_window(tmp_path, monkeypatch, caplog):
    """A floodgate deferral paces the warm, not the poll cadence (#1867).

    Every ``status`` request used to respawn the warm the moment the previous
    one died: the gate's "retry in ~Ns" was re-entered every few seconds and
    logged as a failure with a traceback. Now the window from the deferral is
    honored, the deferral is one info line without a traceback.
    """
    store = GatewayStore(tmp_path / "gateway")
    await store.open()
    access = LiveTelegramAccess(store, TelegramAuth(1, "hash"))
    project = PROJECTS[0]
    attempts = []

    async def deferred(project, account):
        attempts.append(1)
        raise TelegramRpcDeferredError(account, "get_users", 500.0, "GetUsersRequest")

    monkeypatch.setattr(access, "connection", deferred)
    try:
        await store.register_project(project, tmp_path / project, "a" * 40)
        account = await store.import_account("+100", "gated-session")
        await store.grant(project, account)
        with caplog.at_level(logging.DEBUG, logger="tg_agent.gateway.telegram"):
            await access.start()
            while account not in access._warm_retry_at:
                await asyncio.sleep(0.01)
            for _ in range(5):  # every poll used to respawn the warm
                await access.start()
            await asyncio.sleep(0.05)
        assert attempts == [1]
        remaining = access._warm_retry_at[account] - time.monotonic()
        assert 499 < remaining <= 500  # the gate's estimate, not the retry floor
        (record,) = [rec for rec in caplog.records if "deferred by the floodgate" in rec.getMessage()]
        assert record.levelno == logging.INFO
        assert not record.exc_info
        # Once the window is out, the next start warms again.
        access._warm_retry_at[account] = 0.0
        await access.start()
        while len(attempts) < 2:
            await asyncio.sleep(0.01)
        assert attempts == [1, 1]
    finally:
        await access.close()
        await store.close()


async def test_a_failed_warm_is_paced_so_status_polls_cannot_storm_it(tmp_path, monkeypatch, caplog):
    """A plain connect failure also paces the warm; the #1875 report is unchanged."""
    store = GatewayStore(tmp_path / "gateway")
    await store.open()
    access = LiveTelegramAccess(store, TelegramAuth(1, "hash"))
    project = PROJECTS[0]
    attempts = []

    async def unavailable(project, account):
        attempts.append(1)
        raise ConnectionError("network down")

    monkeypatch.setattr(access, "connection", unavailable)
    try:
        await store.register_project(project, tmp_path / project, "a" * 40)
        account = await store.import_account("+100", "failing-session")
        await store.grant(project, account)
        with caplog.at_level(logging.DEBUG, logger="tg_agent.gateway.telegram"):
            await access.start()
            while account not in access._warm_retry_at:
                await asyncio.sleep(0.01)
            for _ in range(5):  # every poll used to respawn the warm
                await access.start()
            await asyncio.sleep(0.05)
        assert attempts == [1]
        remaining = access._warm_retry_at[account] - time.monotonic()
        assert 29 < remaining <= 30
        warning = next(rec for rec in caplog.records if rec.levelno == logging.WARNING)
        assert warning.exc_info  # a real failure still carries its traceback
    finally:
        await access.close()
        await store.close()


async def test_startup_connects_are_staggered(tmp_path, monkeypatch, telethon_cli_spy):
    """#1847: the startup account connects space out instead of starting at once.

    The stagger waits inside each connect task, so start() itself returns
    immediately (the housekeeping loop and the status op call it). The stagger
    is 0.5s here: start() must come back well inside that window, while a
    start() that awaited the stagger would take at least 0.5s — decisive on a
    loaded CI runner, unlike scheduling-order assertions."""
    monkeypatch.setattr("tg_agent.gateway.telegram.GATEWAY_CONNECT_STAGGER_SEC", 0.5)
    store = GatewayStore(tmp_path / "gateway")
    await store.open()
    transport = LocalTransport(telethon_cli_spy)
    access = LiveTelegramAccess(store, TelegramAuth(1, "hash"))
    project = PROJECTS[0]
    try:
        await store.register_project(project, tmp_path / project, "a" * 40)
        acc_a = await store.import_account("+100", "a-session")
        acc_b = await store.import_account("+200", "b-session")
        transport.serve(acc_a)
        transport.serve(acc_b)
        await store.grant(project, acc_a)
        await store.grant(project, acc_b)

        delays: list[tuple[str, float]] = []
        original_warm = access._warm

        async def spy_warm(warm_project, account, *, delay: float = 0.0):
            delays.append((account, delay))
            await original_warm(warm_project, account, delay=delay)

        monkeypatch.setattr(access, "_warm", spy_warm)

        started = time.monotonic()
        await asyncio.wait_for(access.start(), timeout=1.0)
        elapsed = time.monotonic() - started
        assert elapsed < 0.25, (
            f"start() took {elapsed:.2f}s — it must not wait inside the 0.5s stagger"
        )
        await asyncio.gather(*access._startup)

        assert [delay for _, delay in delays] == [0.0, pytest.approx(0.5)]
        assert len(transport.connections) == 2
    finally:
        await access.close()
        await store.close()
        release_all_session_locks()


async def test_cold_account_connection_respects_a_pending_flood_write(
    tmp_path, monkeypatch, telethon_cli_spy
):
    monkeypatch.setenv("TGCF_SESSION_LOCK_DIR", str(tmp_path / "locks"))
    store = GatewayStore(tmp_path / "gateway")
    await store.open()
    transport = LocalTransport(telethon_cli_spy)
    access = LiveTelegramAccess(store, TelegramAuth(1, "hash"))
    project = PROJECTS[0]
    try:
        await store.register_project(project, tmp_path / project, "a" * 40)
        ready = await store.import_account("+100", "ready-session")
        waiting = await store.import_account("+200", "waiting-session")
        transport.serve(ready)
        await store.grant(project, ready)
        await store.grant(project, waiting)
        await access.connection(project, ready)
        # The RPC guard creates this attribute on the pool at run time (rpc_guard.py).
        cast(Any, access._pool)._rpc_pending_account_deadlines = {
            waiting: datetime.now(timezone.utc) + timedelta(minutes=10),
        }

        with pytest.raises(TelegramRateLimitedError) as caught:
            await access.connection(project, waiting)

        assert 590 < caught.value.retry_after_sec <= 600
        assert len(transport.connections) == 1
    finally:
        await access.close()
        await store.close()
        release_all_session_locks()


async def _settled(access: LiveTelegramAccess) -> None:
    """Wait for the connect tasks and the premium checks they spawn."""
    while access._startup:
        await asyncio.gather(*tuple(access._startup))


@pytest.mark.parametrize("lane", ["on demand", "startup warm"])
async def test_an_account_has_its_premium_flag_verified_once_per_connection(
    tmp_path, monkeypatch, telethon_cli_spy, lane
):
    """#2052: a connecting account has its cached premium flag verified live (#1749) —
    its own flag, once. Every newcomer used to re-verify all connected accounts:
    n(n+1)/2 fetch_me calls for n accounts, 10 instead of 4 on the live gateway."""
    monkeypatch.setenv("TGCF_SESSION_LOCK_DIR", str(tmp_path / "locks"))
    monkeypatch.setattr("tg_agent.gateway.telegram.GATEWAY_CONNECT_STAGGER_SEC", 0)
    store = GatewayStore(tmp_path / "gateway")
    await store.open()
    transport = LocalTransport(telethon_cli_spy)
    access = LiveTelegramAccess(store, TelegramAuth(1, "hash"))
    project = PROJECTS[0]
    try:
        await store.register_project(project, tmp_path / project, "a" * 40)
        accounts = []
        for n in range(4):
            account = await store.import_account(f"+100{n}", f"{'premium' if n % 2 else 'plain'}-session-{n}")
            await store.grant(project, account)
            transport.serve(account, LocalClient(premium=bool(n % 2)))
            accounts.append(account)
        if lane == "startup warm":
            await access.start()
        else:
            for account in accounts:
                await access.connection(project, account)
        await _settled(access)

        def checks():
            return {account: access.sessions[account].raw_client.me_checks for account in accounts}

        assert checks() == dict.fromkeys(accounts, 1)
        # Each verdict reached the gateway catalog the granted projects mirror.
        flags = {row["phone"]: row["is_premium"] for row in await store.accounts(project)}
        assert flags == {f"+100{n}": n % 2 for n in range(4)}

        # Asking again for an open connection verifies nothing a second time.
        for account in accounts:
            await access.connection(project, account)
        await _settled(access)
        assert checks() == dict.fromkeys(accounts, 1)
        assert len(transport.connections) == 4
    finally:
        await access.close()
        await store.close()
        release_all_session_locks()
