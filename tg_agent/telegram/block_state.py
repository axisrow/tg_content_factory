"""Blocked-read surfacing for the pool's existing guards (#2004).

No limiter lives here: the gate and the breaker keep enforcing exactly as
before. This module only READS their state and renders it for the surfaces
that must never stay silent — a blocked read has to name its guard, the phone
and the window estimate instead of surfacing as "stream idle, 0 messages".

Two scopes, so the surfaced guarantor never lies (#2004 review):

* the **snapshot** (:func:`read_block_state`) shows every guard that blocks
  reads: both read gate categories and every breaker entry naming a READ
  rpc/operation — a write suspension or an unattributed wildcard never
  claims "read blocked" (writes surface via task deferrals and
  ``account flood-status``);
* the **collector note** (:func:`blocked_read_note`) narrows to the
  history family — the reads the message stream itself dispatches — so a
  daily sweep pause or a suspended GetParticipants cannot be blamed for a
  stream idle.

Four helpers, one contract:

* :func:`read_block_state` — per-phone blocked state, peek-only: a status poll
  spends no gate slot and claims no breaker probe, so reporting can never
  consume the budget it reports.
* :func:`blocked_read_note` — the one-line reason for one phone, for the
  collector's idle handler and task notes.
* :func:`blocked_read_until` — when that block ends, for the retry of a pass
  the idle timeout cut short.
* :func:`log_block_transitions` — one line per blocked -> unblocked
  transition, edge-triggered on the heartbeat cadence; a call with an
  unchanged state logs nothing.
"""

from __future__ import annotations

import logging
from datetime import datetime, timedelta, timezone
from typing import Any

from telethon_floodgate import FloodCircuitBreaker, TelegramRateLimitGate
from telethon_floodgate import rpc_gate as _floodgate_rpc_gate

from tg_agent.telegram.flood_scope import is_read_family, resolve_operation_family
from tg_agent.utils.safe_logging import mask_phone

logger = logging.getLogger(__name__)

# The read gate categories a blocked account must surface: collection streams
# price "history" (#1418), dialog warm-ups price the sweep bucket. Writes have
# their own surfaces (task deferrals, `account flood-status`).
_BLOCKED_READ_CATEGORIES = ("history", "dialog_sweep")
_BREAKER_BLOCKING_STATES = frozenset({"open", "half_open"})

# Read-RPC names, straight from floodgate's dispatch classification (the
# package is pinned <0.2; flood_snapshot reads the same internals). A missing
# table cannot degrade silently: no breaker entry may then claim a read block,
# and the boot log says so once.
_READ_ONLY_RPCS: frozenset[str] = getattr(_floodgate_rpc_gate, "_READ_ONLY_NAMES", frozenset())
if not _READ_ONLY_RPCS:
    logger.warning(
        "floodgate exposes no read-only RPC names; breaker blocks surface via "
        "the gate windows only"
    )

# The message-fetch RPCs the collector's history stream dispatches (the same
# set floodgate's gate prices under "history"). Only a suspension on these may
# read as "the read was blocked" on a stream idle.
_HISTORY_READ_RPCS = frozenset(
    {
        "GetHistoryRequest",
        "SearchRequest",
        "SearchGlobalRequest",
        "GetRepliesRequest",
        "GetScheduledHistoryRequest",
        "GetMessagesRequest",
    }
)


def _breaker_entry_scope(operation: str, gate: Any) -> str | None:
    """How this breaker key blocks reads, or ``None`` when it must never be
    surfaced as one.

    ``rpc:<Name>`` keys classify by floodgate's own read-only table;
    adapter-level operation tags classify through the project's family table
    (``flood_scope``): a send/admin/lifecycle tag is a write, an unattributed
    wildcard is account-wide — both have their own surfaces.
    """
    if operation.startswith("rpc:"):
        name = operation[4:]
        if name in _HISTORY_READ_RPCS:
            return "history"
        if name in _READ_ONLY_RPCS:
            return "read"
        return None
    family = resolve_operation_family(operation, gate=gate)
    # Read-family FIRST: it excludes write families AND unscoped wildcards
    # (telegram_invoke_request resolves to the gate's "history" category, but
    # its flood is account-wide by policy — it may hide a write), so the
    # family -> scope mapping below never sees them.
    if not is_read_family(operation, family):
        return None
    if family == "history":
        return "history"
    return "read"


def _blocked_state(
    pool: Any,
    *,
    categories: tuple[str, ...],
    breaker_scopes: frozenset[str] | None,
) -> dict[str, dict[str, Any]]:
    """Peek-only blocked state for the given gate categories and breaker scopes.

    ``breaker_scopes=None`` admits every read scope (snapshot); a set admits
    only those scopes (the history note). Returns ``{phone: {"reason",
    "until"}}`` for the connected phones whose reads are blocked or delayed
    right now; ``until`` is ISO UTC or ``None`` when the guard cannot estimate
    the window. Only breaker entries of *connected* phones surface: a stale
    entry of an account this pool no longer holds cannot block a read.
    """
    clients = getattr(pool, "clients", None)
    if not isinstance(clients, dict) or not clients:
        return {}
    gate = getattr(pool, "_rate_limit_gate", None)
    breaker = getattr(pool, "_flood_breaker", None)
    if not isinstance(gate, TelegramRateLimitGate) and not isinstance(breaker, FloodCircuitBreaker):
        return {}
    live_gate = gate if isinstance(gate, TelegramRateLimitGate) else None
    now = datetime.now(timezone.utc)
    state: dict[str, dict[str, Any]] = {}
    for phone in clients:
        candidates: list[tuple[str, datetime]] = []
        if isinstance(gate, TelegramRateLimitGate):
            for category in categories:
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
                    scope = _breaker_entry_scope(operation, live_gate)
                    if scope is None or (breaker_scopes is not None and scope not in breaker_scopes):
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


def read_block_state(pool: Any) -> dict[str, dict[str, Any]]:
    """Per-phone blocked-read state from the pool's gate and breaker.

    Every guard that blocks reads: the gate's read categories (history,
    dialog_sweep) plus breaker entries naming a READ rpc/operation — the
    longest window wins. A write suspension never appears here.
    """
    return _blocked_state(pool, categories=_BLOCKED_READ_CATEGORIES, breaker_scopes=None)


def _history_block(pool: Any, phone: Any) -> dict[str, Any] | None:
    """The phone's blocked history reads, history scope only; ``None`` when free."""
    if not isinstance(phone, str) or not phone:
        return None
    return _blocked_state(
        pool, categories=("history",), breaker_scopes=frozenset({"history"})
    ).get(phone)


def blocked_read_note(pool: Any, phone: Any) -> str | None:
    """One-line reason the phone's *history* reads are blocked right now.

    History scope on purpose: the collector's stream dispatches exactly these
    reads, so the note never blames a sweep pause or an unrelated read RPC for
    a stream idle (#2004 review). Format:
    ``blocked by gate: <reason>, phone <short-id>, window opens ~<time>`` —
    never an empty reason; a guard that cannot estimate says "unknown".
    """
    entry = _history_block(pool, phone)
    if entry is None:
        return None
    until = entry.get("until")
    window = f"window opens ~{until}" if until else "window opens ~unknown"
    return f"blocked by gate: {entry.get('reason')}, phone {mask_phone(phone)}, {window}"


def blocked_read_until(pool: Any, phone: Any) -> datetime | None:
    """When the phone's history reads open again, or ``None``.

    ``None`` when nothing blocks them (the note's own scope) or when the guard
    cannot estimate its window. Times the retry of a pass the idle timeout cut
    short: inside the window the same read waits at the same guard again (#2015).
    """
    until = (_history_block(pool, phone) or {}).get("until")
    return datetime.fromisoformat(until) if until else None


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
