"""Blocked-read surfacing (#2004): the pool's guards must be visible.

When the floodgate gate, the flood-guard breaker or a stored read-family pause
blocks a read, the calling surfaces report it: a per-phone reason with a
window estimate, one log line per blocked -> unblocked transition, never per
request. These tests drive the real telethon-floodgate guards and the real
family-flood store — no Telegram, no limiter changes.
"""
from __future__ import annotations

import logging
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

from telethon_floodgate import FloodCircuitBreaker, TelegramRateLimitGate

from tg_agent.telegram.block_state import (
    blocked_accounts_suffix,
    blocked_read_note,
    blocked_read_until,
    log_block_transitions,
    read_block_state,
    stored_family_floods,
)

PHONE = "+70000000001"


def _pool(**overrides) -> SimpleNamespace:
    pool = SimpleNamespace(
        clients={PHONE: object()},
        _rate_limit_gate=TelegramRateLimitGate(),
        _flood_breaker=FloodCircuitBreaker(),
    )
    for name, value in overrides.items():
        setattr(pool, name, value)
    return pool


def _trip_breaker(breaker: FloodCircuitBreaker, operation: str = "rpc:GetHistoryRequest") -> None:
    for _ in range(3):
        breaker.record_flood(operation, PHONE)


def _exhaust_history_window(gate: TelegramRateLimitGate) -> None:
    spec = gate._limiters["history"]
    max_calls = spec._max_calls
    for _ in range(max_calls):
        assert gate.try_acquire(PHONE, "history") == 0.0


def _pause(minutes: int = 10, family: str = "history") -> dict[str, dict[str, datetime]]:
    """A read-family pause of the phone: what ``account_family_floods`` holds."""
    return {PHONE: {family: datetime.now(timezone.utc) + timedelta(minutes=minutes)}}


def test_unblocked_phones_are_absent():
    assert read_block_state(_pool()) == {}


def test_non_dict_clients_yield_no_state():
    assert read_block_state(SimpleNamespace(clients=None)) == {}
    assert read_block_state(SimpleNamespace()) == {}


def test_open_breaker_blocks_with_reason_and_window():
    pool = _pool()
    breaker = pool._flood_breaker
    _trip_breaker(breaker)

    state = read_block_state(pool)
    assert PHONE in state
    entry = state[PHONE]
    assert "breaker" in entry["reason"]
    assert "rpc:GetHistoryRequest" in entry["reason"]
    until = datetime.fromisoformat(entry["until"])
    assert until.tzinfo is not None and until > datetime.now(timezone.utc)


def test_exhausted_history_window_blocks_with_reason():
    pool = _pool()
    _exhaust_history_window(pool._rate_limit_gate)

    state = read_block_state(pool)
    entry = state[PHONE]
    assert "gate" in entry["reason"]
    assert "history" in entry["reason"]
    until = datetime.fromisoformat(entry["until"])
    assert until > datetime.now(timezone.utc)


def test_open_breaker_wins_the_longest_window():
    pool = _pool()
    _trip_breaker(pool._flood_breaker)
    _exhaust_history_window(pool._rate_limit_gate)

    entry = read_block_state(pool)[PHONE]
    breaker_until = datetime.fromisoformat(entry["until"])
    # The breaker cooldown (300s) outlasts the history window (<=30s + 5%
    # jitter, so <=31.5s): the surfaced window must be the one that actually
    # blocks the longest, and 60s separates the two unambiguously.
    assert (breaker_until - datetime.now(timezone.utc)).total_seconds() > 60


def test_peek_spends_no_budget():
    """A status poll must not consume the window it reports."""
    pool = _pool()
    gate = pool._rate_limit_gate
    max_calls = gate._limiters["history"]._max_calls
    for _ in range(max_calls):
        gate.try_acquire(PHONE, "history")

    for _ in range(5):
        read_block_state(pool)
    assert gate.peek_batch(PHONE, [("history", None)]) > 0


async def test_write_breaker_never_surfaces_as_a_read_block():
    """#2004 review: a suspended write RPC does not block reads — the surfaced
    guarantor must not lie by naming a write breaker as "read blocked"."""
    pool = _pool()
    for _ in range(3):
        pool._flood_breaker.record_flood("rpc:SendMessageRequest", PHONE)
    assert read_block_state(pool) == {}
    assert await blocked_read_note(pool, PHONE) is None


async def test_unrelated_read_breaker_surfaces_in_snapshot_not_in_history_note():
    """A suspended GetParticipants is a read block for the snapshot, but the
    collector's history stream never dispatches it — the idle note must not
    blame it for a stream idle."""
    pool = _pool()
    for _ in range(3):
        pool._flood_breaker.record_flood("rpc:GetParticipantsRequest", PHONE)
    assert PHONE in read_block_state(pool)
    assert await blocked_read_note(pool, PHONE) is None


async def test_read_rpc_outside_the_get_prefix_still_classifies_by_the_table():
    """Classification comes from floodgate's read-only table, not a name
    heuristic: ResolveUsernameRequest is a read (snapshot scope) but not one
    of the history stream's message-fetch reads (no idle-note scope)."""
    pool = _pool()
    for _ in range(3):
        pool._flood_breaker.record_flood("rpc:ResolveUsernameRequest", PHONE)
    assert PHONE in read_block_state(pool)
    assert await blocked_read_note(pool, PHONE) is None


async def test_history_breaker_surfaces_in_both():
    pool = _pool()
    for _ in range(3):
        pool._flood_breaker.record_flood("rpc:GetHistoryRequest", PHONE)
    assert PHONE in read_block_state(pool)
    assert await blocked_read_note(pool, PHONE) is not None


async def test_dialog_sweep_gate_window_stays_out_of_the_history_note():
    """The collector stream prices "history", not the sweep bucket: a daily
    sweep pause must not read as "the read was blocked" on a stream idle."""
    pool = _pool()
    sweep_max = pool._rate_limit_gate._limiters["dialog_sweep"]._max_calls
    for _ in range(sweep_max):
        pool._rate_limit_gate.try_acquire(PHONE, "dialog_sweep")

    assert PHONE in read_block_state(pool)
    assert "dialog_sweep" in read_block_state(pool)[PHONE]["reason"]
    assert await blocked_read_note(pool, PHONE) is None


async def test_adapter_level_operation_tags_classify_by_family():
    """Breaker keys that carry an operation tag (adapter-level clients) classify
    through the gate's family table: the stream tag is a history read, the send
    tag is a write and never surfaces as a read block."""
    pool = _pool()
    for _ in range(3):
        pool._flood_breaker.record_flood("telegram_stream_messages", PHONE)
    assert PHONE in read_block_state(pool)
    assert await blocked_read_note(pool, PHONE) is not None

    for _ in range(3):
        pool._flood_breaker.record_flood("telegram_send_message", PHONE)
    entry = read_block_state(pool)[PHONE]
    assert "telegram_send_message" not in entry["reason"]


async def test_unscoped_invoke_wildcard_never_surfaces_as_a_read_block():
    """#2004 review round 2: telegram_invoke_request resolves to the gate's
    "history" category, but its flood is account-wide by policy (it may hide a
    write — flood_scope.UNSCOPED_OPERATIONS). The read-family check must run
    BEFORE the family -> scope mapping, or the wildcard slips into
    blocked_reads and the collector's note as a history read."""
    pool = _pool()
    for _ in range(3):
        pool._flood_breaker.record_flood("telegram_invoke_request", PHONE)
    assert read_block_state(pool) == {}
    assert await blocked_read_note(pool, PHONE) is None


async def test_blocked_read_note_names_reason_phone_window():
    pool = _pool()
    _trip_breaker(pool._flood_breaker)

    note = await blocked_read_note(pool, PHONE)
    assert note is not None
    assert "blocked by gate" in note
    assert "phone +70...0001" in note
    assert "window opens ~" in note


async def test_blocked_read_note_none_when_clear():
    assert await blocked_read_note(_pool(), PHONE) is None
    assert await blocked_read_until(_pool(), PHONE) is None


def _surfacing_records(caplog, level: int) -> list[logging.LogRecord]:
    """Only this module's lines: the tripped breaker logs its own OPEN warning."""
    return [
        record
        for record in caplog.records
        if record.name == "tg_agent.telegram.block_state" and record.levelno == level
    ]


# === the stored family pauses: a read Telegram flood-waited (#1832) ===


def test_family_pause_blocks_with_reason_and_window():
    """A read stopped by a FloodWait is neither a gate window nor a breaker
    entry: it is a family row in the store. The snapshot shows it like any
    other block."""
    entry = read_block_state(_pool(), family_floods=_pause())[PHONE]
    assert "flood wait on history" in entry["reason"]
    assert datetime.fromisoformat(entry["until"]) > datetime.now(timezone.utc)


def test_the_longest_of_family_pause_and_breaker_wins():
    pool = _pool()
    _trip_breaker(pool._flood_breaker)
    # The breaker's cooldown (300s) against a minute-long pause: the breaker.
    assert "breaker" in read_block_state(pool, family_floods=_pause(minutes=1))[PHONE]["reason"]
    # Against a ten-minute pause: the pause.
    assert "flood wait on history" in read_block_state(pool, family_floods=_pause())[PHONE]["reason"]


def test_pause_of_a_disconnected_phone_is_not_surfaced():
    assert read_block_state(_pool(), family_floods={"+70000000009": _pause()[PHONE]}) == {}


def test_family_pause_is_reported_without_guards():
    """The pauses do not depend on the gate or the breaker being there."""
    pool = SimpleNamespace(clients={PHONE: object()})
    assert "flood wait on history" in read_block_state(pool, family_floods=_pause())[PHONE]["reason"]


async def test_history_pause_reaches_the_collector_note_from_the_store(db):
    """The note and the retry time read the store, not the pool's TTL cache: a
    pause another process wrote is named at the idle that follows it."""
    until = datetime.now(timezone.utc) + timedelta(minutes=10)
    await db.repos.accounts.set_family_flood(PHONE, "history", until)
    pool = _pool(_db=db)
    pool._family_floods = {}  # the cache, as stale as after another process's write

    note = await blocked_read_note(pool, PHONE)

    assert note is not None
    assert note == f"blocked by gate: flood wait on history, phone +70...0001, window opens ~{until.isoformat()}"
    assert await blocked_read_until(pool, PHONE) == until
    pauses = await stored_family_floods(pool)
    assert pauses == {PHONE: {"history": until}}
    assert "flood wait on history" in read_block_state(pool, family_floods=pauses)[PHONE]["reason"]


async def test_unrelated_family_pause_is_a_snapshot_block_only(db):
    """A pause on username lookups does not hold the history stream: the
    snapshot reports it, the collector's note does not blame it."""
    until = datetime.now(timezone.utc) + timedelta(minutes=10)
    await db.repos.accounts.set_family_flood(PHONE, "resolve", until)
    pool = _pool(_db=db)

    assert await stored_family_floods(pool) == {PHONE: {"resolve": until}}
    assert "flood wait on resolve" in read_block_state(pool, family_floods={PHONE: {"resolve": until}})[PHONE]["reason"]
    assert await blocked_read_note(pool, PHONE) is None
    assert await blocked_read_until(pool, PHONE) is None


async def test_expired_pause_blocks_nothing(db):
    """An expired row is no block — the store filters it, and so does the state."""
    past = datetime.now(timezone.utc) - timedelta(seconds=1)
    await db.repos.accounts.set_family_flood(PHONE, "history", past)
    pool = _pool(_db=db)

    assert await stored_family_floods(pool) == {}
    assert read_block_state(pool, family_floods={PHONE: {"history": past}}) == {}
    assert await blocked_read_note(pool, PHONE) is None


def _broken_store() -> SimpleNamespace:
    """A family-flood store whose read fails."""
    async def _list_active_family_floods(**_kwargs):
        raise RuntimeError("store down")

    accounts = SimpleNamespace(list_active_family_floods=_list_active_family_floods)
    return SimpleNamespace(repos=SimpleNamespace(accounts=accounts))


async def test_unreadable_store_yields_no_pauses():
    """A diagnostics read never raises: a store that cannot answer leaves the
    surfaces that asked working, without the pauses."""
    pool = _pool(_db=_broken_store())
    assert await stored_family_floods(pool) == {}
    assert await blocked_read_note(pool, PHONE) is None


async def test_pool_without_a_store_has_no_pauses():
    assert await stored_family_floods(_pool()) == {}
    assert await stored_family_floods(SimpleNamespace()) == {}


def test_blocked_accounts_suffix_names_each_account_or_nothing():
    """The pick's own words for each blocked account, phones masked; nothing at
    all without rows — a note without accounts reads exactly as before."""
    until = datetime(2026, 12, 5, 16, 58, tzinfo=timezone.utc)
    rows = (
        ("+70000000001", until, "family: history"),
        ("+70000000002", until, "family: history, breaker suspension"),
    )
    assert blocked_accounts_suffix(rows) == (
        "; family: history, phone +70...0001, window opens ~2026-12-05T16:58:00+00:00"
        "; family: history, breaker suspension, phone +70...0002, window opens ~2026-12-05T16:58:00+00:00"
    )
    assert blocked_accounts_suffix(()) == ""
    assert blocked_accounts_suffix(None) == ""


def test_family_pause_logs_once_per_edge(caplog):
    """A stored pause is a block transition like any other: one line when it
    starts, none while it holds, one when it lifts."""
    pool = _pool()
    with caplog.at_level(logging.INFO, logger="tg_agent.telegram.block_state"):
        log_block_transitions(pool, read_block_state(pool, family_floods=_pause()))
        log_block_transitions(pool, read_block_state(pool, family_floods=_pause()))
        log_block_transitions(pool, read_block_state(pool, family_floods={}))

    blocked = _surfacing_records(caplog, logging.WARNING)
    assert len(blocked) == 1
    assert "flood wait on history" in blocked[0].getMessage()
    assert "+70...0001" in blocked[0].getMessage()
    resumed = _surfacing_records(caplog, logging.INFO)
    assert len(resumed) == 1
    assert "flood wait on history" in resumed[0].getMessage()


def test_transitions_log_once_per_edge(caplog):
    pool = _pool()
    _trip_breaker(pool._flood_breaker)
    current = read_block_state(pool)

    with caplog.at_level(logging.INFO, logger="tg_agent.telegram.block_state"):
        log_block_transitions(pool, current)
        blocked = _surfacing_records(caplog, logging.WARNING)
        assert len(blocked) == 1
        assert "rpc:GetHistoryRequest" in blocked[0].getMessage()
        # Log lines mask the phone (repo convention) but stay attributable.
        assert "+70...0001" in blocked[0].getMessage()

        # Same state again: no line — never per request/per poll.
        log_block_transitions(pool, current)
        assert len(_surfacing_records(caplog, logging.WARNING)) == 1

        # Cleared: exactly one line, and it names the resumed guard.
        log_block_transitions(pool, read_block_state(_pool()))
        resumed = _surfacing_records(caplog, logging.INFO)
        assert len(resumed) == 1
        assert "unblocked" in resumed[0].getMessage()
        assert "+70...0001" in resumed[0].getMessage()


def test_no_transitions_without_state(caplog):
    pool = _pool()
    with caplog.at_level(logging.INFO, logger="tg_agent.telegram.block_state"):
        log_block_transitions(pool, {})
        log_block_transitions(pool, {})
    assert _surfacing_records(caplog, logging.WARNING) == []
    assert _surfacing_records(caplog, logging.INFO) == []


def test_stale_entry_of_disconnected_phone_is_not_surfaced():
    """A breaker entry for a phone that is no longer connected cannot block reads."""
    breaker = FloodCircuitBreaker()
    ghost = "+70000000009"
    for _ in range(3):
        breaker.record_flood("rpc:GetHistoryRequest", ghost)
    pool = _pool(_flood_breaker=breaker)

    assert read_block_state(pool) == {}
