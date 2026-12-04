"""Deterministic concurrency guards for the pool lease lifecycle (#1228)."""

from __future__ import annotations

import ast
import asyncio
from pathlib import Path

import pytest

_LEASE_OWNERSHIP_ALLOWLIST = {
    # These account-scoped adapters return a lease to the existing action/search
    # facade, whose finally boundary calls ScopedPool.release_client. They never
    # create or disconnect their own native clients.
    "tg_agent/gateway/actions.py:get_available_client",
    "tg_agent/gateway/actions.py:get_premium_client",
    "tg_agent/gateway/actions.py:get_client_by_phone",
    "tg_agent/gateway/actions.py:get_native_client_by_phone",
    # These helpers deliberately return the borrowed result to a caller that
    # owns the finally/release boundary.
    "tg_agent/telegram/pool_dialogs.py:_get_client",
    "tg_agent/services/telegram_command_dispatcher.py:_get_client",
    "tg_agent/services/telegram_actions.py:_client",
    "tg_agent/agent/tools/_registry.py:resolve_entity",
    "tg_agent/cli/commands/messages.py:messages_read_impl",
    # messages wait --chat (#1871): one-shot blocking read; `pool.disconnect_all()`
    # in its finally tears the client and lease state down before the process
    # exits (same shape as messages_read_impl).
    "tg_agent/cli/commands/messages.py:messages_wait_incoming_impl",
    # probe_impl (#1622): one-shot CLI card; `pool.disconnect_all()` in its
    # finally tears the client and lease state down before the process exits
    # (same shape as messages_read_impl).
    "tg_agent/cli/commands/channel.py:probe_impl",
    # seeding --live (#1800): one-shot read-only peek; `pool.disconnect_all()`
    # in its finally owns the release (same shape as messages_read_impl).
    "tg_agent/cli/commands/seeding.py:_fetch_live_chat_messages",
    # The collection picker (#2000): hands the leased session to the pass in
    # _collect_channel, whose finally (_finalize_collection_pass) releases it.
    "tg_agent/telegram/collector_mixins/collection.py:_acquire_collection_client",
    # The live searches (#2071): both acquire, then hand the lease to
    # _leased_session, whose finally releases it when the search body exits.
    "tg_agent/search/telegram_search.py:_acquire_search_client",
    "tg_agent/search/telegram_search.py:_acquire_own_account_client",
}


@pytest.mark.mutmut_skip
def test_pool_acquisition_call_sites_have_an_explicit_release_owner():
    """New acquisition call sites must show their lease ownership in source."""
    repo = Path(__file__).parents[1]
    # The web panel lives in packages/tg_webui since #1720 wave 3; keep it covered.
    roots = (repo / "tg_agent", repo / "packages" / "tg_webui" / "src" / "tg_webui")
    violations: list[str] = []
    for path in (p for root in roots for p in root.rglob("*.py") if "__pycache__" not in p.parts):
        tree = ast.parse(path.read_text(encoding="utf-8"))
        relative = path.relative_to(repo).as_posix()
        for node in ast.walk(tree):
            if not isinstance(node, (ast.AsyncFunctionDef, ast.FunctionDef)):
                continue
            has_acquire = any(
                isinstance(call, ast.Call)
                and isinstance(call.func, ast.Attribute)
                and call.func.attr in {
                    "get_available_client",
                    "get_client_by_phone",
                    "get_native_client_by_phone",
                }
                for call in ast.walk(node)
            )
            if not has_acquire:
                continue
            has_release = any(
                isinstance(call, ast.Call)
                and isinstance(call.func, ast.Attribute)
                and call.func.attr == "release_client"
                for call in ast.walk(node)
            )
            owner = f"{relative}:{node.name}"
            if not has_release and owner not in _LEASE_OWNERSHIP_ALLOWLIST:
                violations.append(owner)
    assert violations == [], "lease ownership is undocumented: " + ", ".join(violations)


@pytest.mark.anyio
async def test_phone_lease_barrier_never_mixes_exclusive_and_shared(real_pool_harness_factory):
    """Many simultaneous phone acquisitions have one exclusive owner at most."""
    harness = real_pool_harness_factory()
    phone = "+71230000001"
    await harness.add_account(phone, session_string="lease-stress")
    lease_pool = harness.pool._lease_pool
    barrier = asyncio.Barrier(24)

    async def acquire():
        await barrier.wait()
        return await lease_pool.acquire_by_phone(phone, {phone})

    leases = await asyncio.gather(*(acquire() for _ in range(24)))
    assert all(lease is not None for lease in leases)
    assert sum(not lease.shared for lease in leases if lease is not None) == 1
    assert sum(lease.shared for lease in leases if lease is not None) == 23
    await lease_pool.release(phone)


@pytest.mark.anyio
async def test_failed_backend_acquire_rolls_back_exclusive_reservation(real_pool_harness_factory):
    """An exception after reservation cannot leak _in_use or an active lease."""
    harness = real_pool_harness_factory()
    phone = "+71230000002"
    await harness.add_account(phone, session_string="lease-failure")
    lease = await harness.pool._lease_pool.acquire_by_phone(phone, {phone})
    assert lease is not None and not lease.shared

    async def fail_acquire(*_args, **_kwargs):
        raise RuntimeError("backend unavailable")

    harness.pool._backend_router.acquire_client = fail_acquire
    result = await harness.pool._acquire_from_lease(lease)

    assert result is None
    assert phone not in harness.pool._in_use
    assert phone not in harness.pool._active_leases


@pytest.mark.anyio
async def test_disconnect_all_clears_live_lease_state(real_pool_harness_factory):
    """Teardown removes clients and all lease ownership before returning."""
    harness = real_pool_harness_factory()
    phone = "+71230000003"
    client = harness.queue_cli_client(phone=phone)
    await harness.add_account(phone, session_string="lease-disconnect")
    await harness.initialize_connected_accounts()
    assert await harness.pool.get_client_by_phone(phone) is not None

    await harness.pool.disconnect_all()

    assert harness.pool.clients == {}
    assert harness.pool._in_use == set()
    assert dict(harness.pool._active_leases) == {}
    assert client.disconnect.await_count == 1


@pytest.mark.anyio
async def test_acquisition_started_during_teardown_is_rejected(real_pool_harness_factory):
    """A lease that reaches the pool after teardown starts cannot be returned."""
    harness = real_pool_harness_factory()
    phone = "+71230000004"
    harness.queue_cli_client(phone=phone)
    await harness.add_account(phone, session_string="lease-race")
    await harness.initialize_connected_accounts()

    acquire_entered = asyncio.Event()
    allow_acquire = asyncio.Event()
    teardown_started = asyncio.Event()
    original_acquire = harness.pool._lease_pool.acquire_by_phone

    async def blocked_acquire(*args, **kwargs):
        acquire_entered.set()
        await allow_acquire.wait()
        return await original_acquire(*args, **kwargs)

    harness.pool._lease_pool.acquire_by_phone = blocked_acquire

    original_disconnect = harness.pool.disconnect_all

    async def tracked_disconnect():
        teardown_started.set()
        await original_disconnect()

    harness.pool.disconnect_all = tracked_disconnect
    acquire_task = asyncio.create_task(harness.pool.get_client_by_phone(phone))
    await acquire_entered.wait()
    teardown_task = asyncio.create_task(harness.pool.disconnect_all())
    await teardown_started.wait()
    allow_acquire.set()
    result = await acquire_task
    await teardown_task

    assert result is None
    assert harness.pool._in_use == set()
    assert harness.pool._active_leases == {}


@pytest.mark.anyio
async def test_write_lock_barrier_blocks_autocommit_until_transaction_commits(db):
    """A transaction and execute_write cannot interleave at an await point."""
    transaction_ready = asyncio.Event()
    allow_commit = asyncio.Event()
    autocommit_started = asyncio.Event()
    autocommit_done = asyncio.Event()

    async def transaction_writer():
        async with db.transaction() as conn:
            await conn.execute("INSERT INTO settings (key, value) VALUES (?, ?)", ("tx", "1"))
            transaction_ready.set()
            await allow_commit.wait()

    async def autocommit_writer():
        await transaction_ready.wait()
        autocommit_started.set()
        await db.execute_write("INSERT INTO settings (key, value) VALUES (?, ?)", ("ac", "1"))
        autocommit_done.set()

    tx_task = asyncio.create_task(transaction_writer())
    await transaction_ready.wait()
    ac_task = asyncio.create_task(autocommit_writer())
    await autocommit_started.wait()
    assert not autocommit_done.is_set()
    allow_commit.set()
    await asyncio.gather(tx_task, ac_task)
    rows = await db.execute_fetchall("SELECT key FROM settings WHERE key IN ('tx', 'ac')")
    assert sorted(row["key"] for row in rows) == ["ac", "tx"]
