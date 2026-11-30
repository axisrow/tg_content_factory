"""Blocked-read surfacing for the pool's existing guards (#2004).

No limiter lives here: the gate and the breaker keep enforcing exactly as
before. This module only READS their state and renders it for the surfaces
that must never stay silent — a blocked read has to name its guard, the phone
and the window estimate instead of surfacing as "stream idle, 0 messages".

Three helpers, one contract:

* :func:`read_block_state` — per-phone blocked state, peek-only: a status poll
  spends no gate slot and claims no breaker probe, so reporting can never
  consume the budget it reports.
* :func:`blocked_read_note` — the one-line reason for one phone, for the
  collector's idle handler and task notes.
* :func:`log_block_transitions` — one line per blocked -> unblocked
  transition, edge-triggered on the heartbeat cadence; a call with an
  unchanged state logs nothing.
"""

from __future__ import annotations

import logging
from datetime import datetime, timedelta, timezone
from typing import Any

from telethon_floodgate import FloodCircuitBreaker, TelegramRateLimitGate

from tg_agent.utils.safe_logging import mask_phone

logger = logging.getLogger(__name__)

# The read categories a blocked account must surface: collection streams price
# "history" (#1418), dialog warm-ups price the sweep bucket. Writes have their
# own surfaces (task deferrals, `account flood-status`).
_BLOCKED_READ_CATEGORIES = ("history", "dialog_sweep")
_BREAKER_BLOCKING_STATES = frozenset({"open", "half_open"})


def read_block_state(pool: Any) -> dict[str, dict[str, Any]]:
    """Per-phone blocked-read state from the pool's gate and breaker.

    Returns ``{phone: {"reason": str, "until": iso-or-None}}`` for the
    connected phones whose reads are blocked or delayed right now. ``until``
    is the guard's own window estimate (ISO UTC); a guard that cannot estimate
    reports ``None`` and the renderer says "unknown" explicitly. Only the
    breaker entries of *connected* phones surface: a stale entry of an
    account this pool no longer holds cannot block a read.
    """
    clients = getattr(pool, "clients", None)
    if not isinstance(clients, dict) or not clients:
        return {}
    gate = getattr(pool, "_rate_limit_gate", None)
    breaker = getattr(pool, "_flood_breaker", None)
    if not isinstance(gate, TelegramRateLimitGate) and not isinstance(breaker, FloodCircuitBreaker):
        return {}
    now = datetime.now(timezone.utc)
    state: dict[str, dict[str, Any]] = {}
    for phone in clients:
        candidates: list[tuple[str, datetime]] = []
        if isinstance(gate, TelegramRateLimitGate):
            for category in _BLOCKED_READ_CATEGORIES:
                try:
                    defer = gate.peek_batch(phone, [(category, None)])
                except Exception:
                    defer = 0.0  # ponytail: a diagnostics read must never raise
                if defer > 0:
                    candidates.append((f"gate {category} window", now + timedelta(seconds=defer)))
        if isinstance(breaker, FloodCircuitBreaker):
            states = getattr(breaker, "_states", None)
            if isinstance(states, dict):
                for (operation, entry_phone), entry_state in states.items():
                    if entry_phone != phone or entry_state not in _BREAKER_BLOCKING_STATES:
                        continue
                    try:
                        remaining = breaker.peek(operation, entry_phone)
                    except Exception:
                        remaining = 0.0
                    if remaining > 0:
                        candidates.append(
                            (f"breaker open: {operation}", now + timedelta(seconds=remaining))
                        )
        if candidates:
            reason, until = max(candidates, key=lambda item: item[1])
            state[str(phone)] = {"reason": reason, "until": until.isoformat()}
    return state


def blocked_read_note(pool: Any, phone: Any) -> str | None:
    """One-line reason the phone's reads are blocked right now, else ``None``.

    Format: ``blocked by gate: <reason>, phone <short-id>, window opens ~<time>``
    — the exact shape the collection task note and the idle log carry (#2004).
    """
    if not isinstance(phone, str) or not phone:
        return None
    entry = read_block_state(pool).get(phone)
    if entry is None:
        return None
    until = entry.get("until")
    window = f"window opens ~{until}" if until else "window opens ~unknown"
    return f"blocked by gate: {entry.get('reason')}, phone {mask_phone(phone)}, {window}"


def log_block_transitions(pool: Any, current: dict[str, dict[str, Any]]) -> None:
    """One line per blocked -> unblocked transition, never per request (#2004).

    Edge-triggered: callers run it on the heartbeat/housekeeping cadence, and
    an unchanged state logs nothing. The previous state rides on the pool
    (one session owner at a time), so a restart re-surfaces a still-active
    block once — a deliberate duplicate, not a per-request mass.
    """
    previous = getattr(pool, "_blocked_reads_prev", None)
    if not isinstance(previous, dict):
        previous = {}
    for phone, entry in current.items():
        reason = str(entry.get("reason"))
        was = previous.get(phone)
        if isinstance(was, dict) and str(was.get("reason")) == reason:
            continue
        until = entry.get("until")
        logger.warning(
            "Read blocked for %s: %s (window opens ~%s)",
            mask_phone(phone),
            reason,
            until or "unknown",
        )
    for phone, entry in previous.items():
        if phone in current:
            continue
        logger.info(
            "Read unblocked for %s: %s resumed",
            mask_phone(phone),
            entry.get("reason"),
        )
    try:
        pool._blocked_reads_prev = current
    except AttributeError:
        pass  # an immutable pool double cannot remember state; surfacing stays read-only
