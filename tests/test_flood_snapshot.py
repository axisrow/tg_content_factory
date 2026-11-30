"""Flood-guard state survives the process (#1868 follow-up).

The proactive gate (category and per-peer windows), the flood circuit breaker
and the process-wide outgoing ceiling used to live only in memory, so every
daemon restart and every daemon-less CLI run started on a full flood budget.
These tests pin the round trip through the DB setting and who may write it.
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import AsyncMock

import pytest
from telethon_floodgate import FloodCircuitBreaker, RateLimitSpec, TelegramRateLimitGate, rate_limiter
from telethon_floodgate.flood_breaker import TelegramOperationSuspendedError

from tg_agent.runtime import worker
from tg_agent.telegram import flood_snapshot
from tg_agent.telegram.client_pool import ClientPool
from tg_agent.telegram.flood_snapshot import (
    FLOOD_GUARD_SNAPSHOT_SETTING,
    restore_flood_guards,
    snapshot_flood_guards,
)
from tg_agent.telegram.outgoing_ceiling import OutgoingRateCeiling
from tg_shared.auth import TelegramAuth

PHONE = "+10000000001"
OTHER = "+10000000002"


def _round_trip(payload: dict) -> dict:
    """What the next process reads back from the settings table."""
    return json.loads(json.dumps(payload))


def _gate(**limits) -> TelegramRateLimitGate:
    return TelegramRateLimitGate(
        category_limits={"history": RateLimitSpec(max_calls=3, window_sec=60.0, jitter_sec=0.0)},
        peer_limits={"send:user": RateLimitSpec(max_calls=1, window_sec=60.0, jitter_sec=0.0)},
        jitter_func=lambda low, high: 0.0,
        **limits,
    )


def test_category_windows_carry_the_spent_budget_into_a_fresh_gate():
    old = _gate()
    for _ in range(3):
        assert old.try_acquire(PHONE, "history") == 0.0
    assert old.try_acquire(PHONE, "history") > 0  # the window is full

    fresh = _gate()
    counts = restore_flood_guards(_round_trip(snapshot_flood_guards(gate=old)), gate=fresh)

    assert counts["categories"] >= 1
    assert fresh.try_acquire(PHONE, "history") > 0  # still spent after the "restart"
    assert fresh.try_acquire(OTHER, "history") == 0.0  # other accounts are untouched


def test_per_peer_windows_survive_too():
    old = _gate()
    assert old.try_acquire(PHONE, "send", peer="user:42") == 0.0

    fresh = _gate()
    counts = restore_flood_guards(_round_trip(snapshot_flood_guards(gate=old)), gate=fresh)

    assert counts["peers"] == 1
    assert fresh.try_acquire(PHONE, "send", peer="user:42") > 0
    assert fresh.try_acquire(PHONE, "send", peer="user:43") == 0.0


def test_an_open_circuit_keeps_its_remaining_cooldown():
    old = FloodCircuitBreaker(threshold=1, cooldown_seconds=300.0)
    old.record_flood("telegram_stream_messages", PHONE)
    payload = _round_trip(snapshot_flood_guards(breaker=old))
    payload["taken_at"] -= 200  # the restart took 200 s

    fresh = FloodCircuitBreaker(threshold=1, cooldown_seconds=300.0)
    assert restore_flood_guards(payload, breaker=fresh)["breaker"] == 1

    with pytest.raises(TelegramOperationSuspendedError) as suspended:
        fresh.check("telegram_stream_messages", PHONE)
    assert 90 < suspended.value.retry_after_sec <= 100
    fresh.check("telegram_stream_messages", OTHER)  # other accounts are not suspended


def test_restoring_never_lengthens_a_cooldown_through_rounding(monkeypatch):
    """CI once saw 100.0004 s of a 100 s pause: the cooldown and the snapshot time
    were rounded to milliseconds, and here both would round up."""
    tick = 2**-11  # ~0.49 ms, exact in binary: no float error below
    now = [5000.0 - 2 * tick]  # wall = now; old monotonic = now - 4000; new = now - 7000
    monkeypatch.setattr(flood_snapshot, "time", SimpleNamespace(time=lambda: now[0]))
    old = FloodCircuitBreaker(threshold=1, cooldown_seconds=300.0, time_func=lambda: now[0] - 4000.0)
    old.record_flood("telegram_stream_messages", PHONE)
    deadline = now[0] + 300.0
    now[0] += tick
    payload = _round_trip(snapshot_flood_guards(breaker=old))

    now[0] += 200.0  # the restart took 200 s
    fresh = FloodCircuitBreaker(threshold=1, cooldown_seconds=300.0, time_func=lambda: now[0] - 7000.0)
    restore_flood_guards(payload, breaker=fresh)

    with pytest.raises(TelegramOperationSuspendedError) as suspended:
        fresh.check("telegram_stream_messages", PHONE)
    assert suspended.value.retry_after_sec <= deadline - now[0]


def test_time_spent_restoring_never_lengthens_a_cooldown(monkeypatch):
    """Time passing between the restore's two clock reads (a large gate restore)
    must count as elapsed, not as extra cooldown."""
    now = [5000.0]  # wall = now; old monotonic = now - 4000; new = now - 7000
    monkeypatch.setattr(flood_snapshot, "time", SimpleNamespace(time=lambda: now[0]))
    old = FloodCircuitBreaker(threshold=1, cooldown_seconds=300.0, time_func=lambda: now[0] - 4000.0)
    old.record_flood("telegram_stream_messages", PHONE)
    deadline = now[0] + 300.0
    payload = _round_trip(snapshot_flood_guards(breaker=old))
    now[0] += 200.0  # the restart took 200 s

    def wall_clock_then_a_slow_step():
        read = now[0]
        now[0] += 1.0
        return read

    monkeypatch.setattr(flood_snapshot, "time", SimpleNamespace(time=wall_clock_then_a_slow_step))
    fresh = FloodCircuitBreaker(threshold=1, cooldown_seconds=300.0, time_func=lambda: now[0] - 7000.0)
    restore_flood_guards(payload, breaker=fresh)

    with pytest.raises(TelegramOperationSuspendedError) as suspended:
        fresh.check("telegram_stream_messages", PHONE)
    assert suspended.value.retry_after_sec <= deadline - now[0]


def test_restoring_never_lengthens_a_gate_wait_through_rounding(monkeypatch):
    tick = 2**-11  # window stamps rounded to milliseconds would round up here
    now = [5000.0 - tick]  # wall = now; old monotonic = now - 4000; new = now - 7000
    monkeypatch.setattr(rate_limiter, "time", SimpleNamespace(time=lambda: now[0]))  # the gate's wall clock
    old = _gate(time_func=lambda: now[0] - 4000.0)
    for _ in range(3):
        assert old.try_acquire(PHONE, "history") == 0.0  # the window is full now
    payload = _round_trip(snapshot_flood_guards(gate=old))

    now[0] += 30.0
    fresh = _gate(time_func=lambda: now[0] - 7000.0)
    restore_flood_guards(payload, gate=fresh)

    assert fresh.try_acquire(PHONE, "history") <= 30.0  # the calls leave the 60 s window in 30 s


def test_a_half_open_trial_of_the_old_process_becomes_a_fresh_trial():
    clock = [1000.0]
    old = FloodCircuitBreaker(threshold=1, cooldown_seconds=10.0, time_func=lambda: clock[0])
    old.record_flood("telegram_send_message", PHONE)
    clock[0] += 11
    old.check("telegram_send_message", PHONE)  # the trial is granted, then the process dies

    fresh = FloodCircuitBreaker(threshold=1, cooldown_seconds=10.0)
    restore_flood_guards(_round_trip(snapshot_flood_guards(breaker=old)), breaker=fresh)

    fresh.check("telegram_send_message", PHONE)  # one caller gets the new trial…
    with pytest.raises(TelegramOperationSuspendedError):
        fresh.check("telegram_send_message", PHONE)  # …everyone else waits for its outcome


def test_flood_counts_below_the_threshold_are_kept():
    old = FloodCircuitBreaker(threshold=2, cooldown_seconds=300.0)
    old.record_flood("telegram_send_message", PHONE)

    fresh = FloodCircuitBreaker(threshold=2, cooldown_seconds=300.0)
    restore_flood_guards(_round_trip(snapshot_flood_guards(breaker=old)), breaker=fresh)
    fresh.record_flood("telegram_send_message", PHONE)  # the second flood trips it

    with pytest.raises(TelegramOperationSuspendedError):
        fresh.check("telegram_send_message", PHONE)


def test_the_process_wide_ceiling_window_survives():
    spec = RateLimitSpec(max_calls=2, window_sec=60.0)
    old = OutgoingRateCeiling(spec)
    old.commit_batch([1, 2])

    fresh = OutgoingRateCeiling(spec)
    assert restore_flood_guards(_round_trip(snapshot_flood_guards(ceiling=old)), ceiling=fresh)["ceiling"] == 1

    assert fresh.peek_batch([1]) > 0


def test_a_malformed_component_is_skipped_and_the_rest_still_apply(caplog):
    old_breaker = FloodCircuitBreaker(threshold=1, cooldown_seconds=300.0)
    old_breaker.record_flood("telegram_send_message", PHONE)
    payload = _round_trip(snapshot_flood_guards(breaker=old_breaker))
    payload["gate"] = {"categories": {"history": "garbage"}}

    fresh_gate, fresh_breaker = _gate(), FloodCircuitBreaker(threshold=1, cooldown_seconds=300.0)
    with caplog.at_level(logging.WARNING):
        counts = restore_flood_guards(payload, gate=fresh_gate, breaker=fresh_breaker)

    assert "gate skipped" in caplog.text
    assert counts["breaker"] == 1
    assert fresh_gate.try_acquire(PHONE, "history") == 0.0


def test_an_unknown_snapshot_format_is_ignored(caplog):
    with caplog.at_level(logging.WARNING):
        counts = restore_flood_guards({"version": 99}, gate=_gate())
    assert not any(counts.values())
    assert "unknown format" in caplog.text


# --------------------------------------------------------------------- pools


async def _restored(pool: ClientPool, db) -> ClientPool:
    """What ``initialize`` does: replay once, remember that it did."""
    pool._flood_guard_restore_task = asyncio.ensure_future(pool.restore_flood_guard_snapshot(db))
    await pool._flood_guard_restore_task
    return pool


async def test_an_owner_pool_persists_and_the_next_one_restores(db):
    first = await _restored(ClientPool(TelegramAuth(1, "hash"), db), db)
    gate = first._rate_limit_gate
    while gate.try_acquire(PHONE, "history") == 0.0:
        pass  # spend the history window

    await first.persist_flood_guard_snapshot()
    second = await _restored(ClientPool(TelegramAuth(1, "hash"), db), db)

    assert json.loads(await db.get_setting(FLOOD_GUARD_SNAPSHOT_SETTING))["version"] == 1
    assert second._rate_limit_gate.try_acquire(PHONE, "history") > 0


async def test_a_pool_that_never_restored_does_not_overwrite_the_snapshot(db):
    owner = await _restored(ClientPool(TelegramAuth(1, "hash"), db), db)
    owner._rate_limit_gate.try_acquire(PHONE, "history")
    await owner.persist_flood_guard_snapshot()
    stored = await db.get_setting(FLOOD_GUARD_SNAPSHOT_SETTING)

    await ClientPool(TelegramAuth(1, "hash"), db).persist_flood_guard_snapshot()

    assert await db.get_setting(FLOOD_GUARD_SNAPSHOT_SETTING) == stored


async def test_a_relayed_pool_neither_restores_nor_writes(db):
    owner = await _restored(ClientPool(TelegramAuth(1, "hash"), db), db)
    while owner._rate_limit_gate.try_acquire(PHONE, "history") == 0.0:
        pass
    await owner.persist_flood_guard_snapshot()
    stored = await db.get_setting(FLOOD_GUARD_SNAPSHOT_SETTING)

    relayed = await _restored(ClientPool(TelegramAuth(1, "hash"), db, relay=object()), db)
    # The owner gates a relayed pool's requests; its local guards stay fresh…
    assert relayed._rate_limit_gate.try_acquire(PHONE, "history") == 0.0
    await relayed.persist_flood_guard_snapshot()
    # …and it never overwrites the owner's snapshot.
    assert await db.get_setting(FLOOD_GUARD_SNAPSHOT_SETTING) == stored


async def test_a_snapshot_that_could_not_be_read_is_reported_and_never_overwritten(db, caplog):
    owner = await _restored(ClientPool(TelegramAuth(1, "hash"), db), db)
    while owner._rate_limit_gate.try_acquire(PHONE, "history") == 0.0:
        pass
    await owner.persist_flood_guard_snapshot()
    stored = await db.get_setting(FLOOD_GUARD_SNAPSHOT_SETTING)

    pool = ClientPool(TelegramAuth(1, "hash"), db)
    pool.clients[PHONE] = cast(Any, object())  # it holds the very account the snapshot covers
    unreadable = SimpleNamespace(get_setting=AsyncMock(side_effect=RuntimeError("database is locked")))
    with caplog.at_level(logging.WARNING):
        await _restored(pool, unreadable)
    await pool.persist_flood_guard_snapshot()

    assert [record.exc_info is not None for record in caplog.records] == [True]
    assert await db.get_setting(FLOOD_GUARD_SNAPSHOT_SETTING) == stored


async def test_owner_pools_on_different_accounts_keep_each_others_spend(db):
    """Two daemon-less CLIs, one account each, both started from the same snapshot."""
    first = await _restored(ClientPool(TelegramAuth(1, "hash"), db), db)
    second = await _restored(ClientPool(TelegramAuth(1, "hash"), db), db)
    first.clients[PHONE] = cast(Any, object())
    second.clients[OTHER] = cast(Any, object())
    while second._rate_limit_gate.try_acquire(OTHER, "history") == 0.0:
        pass
    while first._rate_limit_gate.try_acquire(PHONE, "history") == 0.0:
        pass

    await second.persist_flood_guard_snapshot()
    await first.persist_flood_guard_snapshot()  # saves last, never having seen the other spend
    third = await _restored(ClientPool(TelegramAuth(1, "hash"), db), db)

    assert third._rate_limit_gate.try_acquire(OTHER, "history") > 0
    assert third._rate_limit_gate.try_acquire(PHONE, "history") > 0


def test_a_carried_over_circuit_keeps_its_deadline():
    """Another owner's open circuit, carried into a later snapshot, ends when it did."""
    circuit = {"operation": "telegram_send_message", "phone": OTHER, "state": "open", "fails": 1}
    stored = {"version": 1, "taken_at": 1000.0, "breaker": [{**circuit, "open_for": 300.0}]}

    merged = flood_snapshot.merge_flood_snapshots(stored, {"version": 1, "taken_at": 1100.0}, {PHONE})

    assert merged["breaker"] == [{**circuit, "open_for": 200.0}]


async def test_a_corrupt_setting_never_fails_the_pool(db, caplog):
    await db.set_setting(FLOOD_GUARD_SNAPSHOT_SETTING, "not-json")
    with caplog.at_level(logging.WARNING):
        pool = await _restored(ClientPool(TelegramAuth(1, "hash"), db), db)
    assert "not JSON" in caplog.text
    assert pool._rate_limit_gate.try_acquire(PHONE, "history") == 0.0


async def test_initialize_restores_once_per_pool_lifetime(db, monkeypatch):
    pool = ClientPool(TelegramAuth(1, "hash"), db)
    calls = []

    async def restore(db_arg):
        calls.append(db_arg)

    monkeypatch.setattr(pool, "restore_flood_guard_snapshot", restore)
    await pool.initialize()
    await pool.initialize()

    assert calls == [db]


async def test_the_worker_saves_the_guards_through_its_pool():
    pool = SimpleNamespace(persist_flood_guard_snapshot=AsyncMock(), persist_session_entities=AsyncMock())

    await worker._persist_flood_guards(SimpleNamespace(pool=pool))

    pool.persist_flood_guard_snapshot.assert_awaited_once()
    pool.persist_session_entities.assert_awaited_once()  # channel keys on the same cadence (#1877)


async def test_the_gateway_saves_its_shared_pool_guards():
    from tg_agent.gateway.telegram import LiveTelegramAccess

    access = LiveTelegramAccess(cast(Any, SimpleNamespace()), cast(Any, SimpleNamespace()))
    await access.persist_flood_guards()  # no pool yet: nothing to save, no error
    pool = SimpleNamespace(persist_flood_guard_snapshot=AsyncMock(), persist_session_entities=AsyncMock())
    access._pool = cast(Any, pool)

    await access.persist_flood_guards()

    pool.persist_flood_guard_snapshot.assert_awaited_once()
    pool.persist_session_entities.assert_awaited_once()  # channel keys on the same cadence (#1877)


async def test_breaker_suspensions_reach_the_pick_from_live_state_and_snapshot(db):
    """#2003: the pool's suspension view for the account pick = its own live
    breaker entries with a running cooldown, plus unexpired open entries from
    the stored flood_guard_snapshot — in gateway mode the owner's breaker
    gates relayed requests and only its snapshot reaches this process."""
    owner = ClientPool(TelegramAuth(1, "hash"), db)
    assert owner._lease_pool._suspended_phones is not None
    for _ in range(3):  # threshold floods open the pair for a cooldown
        owner._flood_breaker.record_flood("collect_channel_stream_messages", "+1")
    suspended = await owner._breaker_suspended_phones()
    assert suspended.get("+1", 0.0) > 0.0

    # A relayed pool has no flood evidence of its own; the owner's snapshot
    # carries the suspension across the process boundary.
    relayed = ClientPool(TelegramAuth(1, "hash"), db, relay=object())
    payload = {
        "version": 1,
        "taken_at": time.time(),
        "breaker": [
            {"operation": "collect_channel_stream_messages", "phone": "+2",
             "state": "open", "fails": 3, "open_for": 300.0},
        ],
    }
    await db.execute_write(
        "INSERT INTO settings (key, value) VALUES (?, ?) "
        "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
        (FLOOD_GUARD_SNAPSHOT_SETTING, json.dumps(payload)),
    )
    suspended = await relayed._breaker_suspended_phones()
    assert suspended.get("+2", 0.0) > 0.0
    assert "+1" not in suspended


def test_snapshot_suspended_phones_names_running_suspensions_only():
    """#2003: selection reads the owner's snapshot for "which phones are out
    right now" — an open breaker entry counts while its cooldown runs; an
    expired one and a half-open probe (a trial is due) do not."""
    taken_at = time.time()
    payload = {
        "version": 1,
        "taken_at": taken_at,
        "breaker": [
            {"operation": "collect_channel_stream_messages", "phone": "+1", "state": "open",
             "fails": 3, "open_for": 300.0},
            {"operation": "collect_channel_stream_messages", "phone": "+2", "state": "open",
             "fails": 3, "open_for": 1.0},
            {"operation": "warm", "phone": "+3", "state": "half_open", "fails": 2, "open_for": 0.0},
            {"operation": "warm", "phone": "+4", "state": "closed", "fails": 0, "open_for": 0.0},
        ],
    }
    suspended = flood_snapshot.snapshot_suspended_phones(payload, now=taken_at + 2.0)
    assert suspended == {"+1": 298.0}


def test_snapshot_suspended_phones_empty_on_malformed_payload():
    assert flood_snapshot.snapshot_suspended_phones(None) == {}
    assert flood_snapshot.snapshot_suspended_phones({"version": 99}) == {}
    assert flood_snapshot.snapshot_suspended_phones({"version": 1, "taken_at": "x", "breaker": "y"}) == {}
