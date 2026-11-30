"""Blocked-read surfacing (#2004): the pool's guards must be visible.

When the floodgate gate or the flood-guard breaker blocks a read, the calling
surfaces report it: a per-phone reason with a window estimate, one log line
per blocked -> unblocked transition, never per request. These tests drive the
real telethon-floodgate guards — no Telegram, no limiter changes.
"""
from __future__ import annotations

import logging
from datetime import datetime, timezone
from types import SimpleNamespace

from telethon_floodgate import FloodCircuitBreaker, TelegramRateLimitGate

from tg_agent.telegram.block_state import (
    blocked_read_note,
    log_block_transitions,
    read_block_state,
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


def test_blocked_read_note_names_reason_phone_window():
    pool = _pool()
    _trip_breaker(pool._flood_breaker)

    note = blocked_read_note(pool, PHONE)
    assert note is not None
    assert "blocked by gate" in note
    assert "phone +70...0001" in note
    assert "window opens ~" in note


def test_blocked_read_note_none_when_clear():
    assert blocked_read_note(_pool(), PHONE) is None


def _surfacing_records(caplog, level: int) -> list[logging.LogRecord]:
    """Only this module's lines: the tripped breaker logs its own OPEN warning."""
    return [
        record
        for record in caplog.records
        if record.name == "tg_agent.telegram.block_state" and record.levelno == level
    ]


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
