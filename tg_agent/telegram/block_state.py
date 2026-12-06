"""Blocked-read surfacing for the pool's existing guards (#2004).

No limiter lives here: the gate, the breaker and the stored family pauses keep
enforcing exactly as before. This module only READS their state and renders it
for the surfaces that must never stay silent — a blocked read has to name its
guard, the phone and the window estimate instead of surfacing as "stream idle,
0 messages".

Three sources, two scopes, so the surfaced guarantor never lies (#2004 review):

* the **snapshot** (:func:`read_block_state`) shows every guard that blocks
  reads: both read gate categories, every breaker entry naming a READ
  rpc/operation and every active family pause — a write suspension or an
  unattributed wildcard never claims "read blocked" (writes surface via task
  deferrals and ``account flood-status``);
* the **collector note** (:func:`blocked_read_note`) narrows to the history
  family — the reads the message stream itself dispatches — so a daily sweep
  pause, a suspended GetParticipants or a paused username lookup cannot be
  blamed for a stream idle.

A family pause is where the pool keeps a read Telegram flood-waited
(``account_family_floods``, #1832). The pick refuses such an account by it
already; the idle note used to miss it, and a paused account surfaced as a
bare "stream idle, 0 messages" (the 05.12 live check). The pauses are read
from the pool's store on every call, not from the pool's TTL cache: another
process may have written them.

Six helpers, one contract:

* :func:`read_block_state` — per-phone blocked state, peek-only: a status poll
  spends no gate slot and claims no breaker probe, so reporting can never
  consume the budget it reports.
* :func:`stored_family_floods` — the family pauses, read fresh; never raises.
* :func:`blocked_read_note` — the one-line reason for one phone, for the
  collector's idle handler and task notes.
* :func:`blocked_read_until` — when that block ends, for the retry of a pass
  the idle timeout cut short.
* :func:`blocked_accounts_suffix` — what blocks each account, for a deferral
  note; the same words as the note above.
* :func:`log_block_transitions` — one line per blocked -> unblocked
  transition, edge-triggered on the heartbeat cadence; a call with an
  unchanged state logs nothing.
"""

from __future__ import annotations

import logging
from collections.abc import Iterable
from datetime import datetime, timedelta, timezone
from typing import Any

from telethon_floodgate import FloodCircuitBreaker, TelegramRateLimitGate
from telethon_floodgate import rpc_gate as _floodgate_rpc_gate

from tg_agent.telegram.flood_scope import family_floods_repo, is_read_family, resolve_operation_family
from tg_agent.utils.datetime import normalize_utc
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


async def stored_family_floods(pool: Any) -> dict[str, dict[str, datetime]]:
    """The pool's stored family pauses, active now: ``{phone: {family: until}}``.

    Read from the store on every call, never from the pool's TTL cache —
    another process may have written the pause (the daemon next to a CLI, an
    operator's row), and the pick that refuses the account reads the same
    rows. Best-effort like every peek here: a pool without the store, or a
    store that cannot answer, yields no pauses and never breaks the surface
    that asked.
    """
    repo = family_floods_repo(getattr(pool, "_db", None))
    if repo is None:
        return {}
    try:
        floods = await repo.list_active_family_floods()
    except Exception:
        logger.debug("Family-flood rows unreadable; the blocked-read state goes without them", exc_info=True)
        return {}
    return floods if isinstance(floods, dict) else {}


def _blocked_state(
    pool: Any,
    *,
    categories: tuple[str, ...],
    breaker_scopes: frozenset[str] | None,
    family_floods: dict[str, dict[str, datetime]] | None = None,
    families: frozenset[str] | None = None,
) -> dict[str, dict[str, Any]]:
    """Peek-only blocked state for the given guards.

    ``breaker_scopes=None`` admits every read scope and ``families=None`` every
    family pause (the snapshot); a set admits only those (the history note).
    Returns ``{phone: {"reason", "until"}}`` for the connected phones whose
    reads are blocked or delayed right now; ``until`` is ISO UTC or ``None``
    when the guard cannot estimate the window. The longest window wins. A
    breaker entry or a pause of an account this pool no longer holds cannot
    block a read.
    """
    clients = getattr(pool, "clients", None)
    if not isinstance(clients, dict) or not clients:
        return {}
    gate = getattr(pool, "_rate_limit_gate", None)
    breaker = getattr(pool, "_flood_breaker", None)
    pauses = family_floods if isinstance(family_floods, dict) else {}
    has_gate = isinstance(gate, TelegramRateLimitGate)
    has_breaker = isinstance(breaker, FloodCircuitBreaker)
    if not has_gate and not has_breaker and not pauses:
        return {}
    live_gate = gate if has_gate else None
    now = datetime.now(timezone.utc)
    state: dict[str, dict[str, Any]] = {}
    for phone in clients:
        candidates: list[tuple[str, datetime]] = []
        if has_gate:
            for category in categories:
                try:
                    defer = gate.peek_batch(phone, [(category, None)])
                except Exception:
                    defer = 0.0  # ponytail: a diagnostics read must never raise
                if defer > 0:
                    candidates.append((f"gate {category} window", now + timedelta(seconds=defer)))
        if has_breaker:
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
        stored = pauses.get(phone)
        for family, until in sorted((stored if isinstance(stored, dict) else {}).items()):
            # An expired row is no block, whichever way it got here.
            deadline = normalize_utc(until) if isinstance(until, datetime) else None
            if deadline is not None and deadline > now and (families is None or family in families):
                candidates.append((f"flood wait on {family}", deadline))
        if candidates:
            reason, until = max(candidates, key=lambda item: item[1])
            state[str(phone)] = {"reason": reason, "until": until.isoformat()}
    return state


def read_block_state(
    pool: Any, family_floods: dict[str, dict[str, datetime]] | None = None
) -> dict[str, dict[str, Any]]:
    """Per-phone blocked-read state from the pool's guards.

    Every guard that blocks reads: the gate's read categories (history,
    dialog_sweep), the breaker entries naming a READ rpc/operation and — given
    what :func:`stored_family_floods` read — the active family pauses; the
    longest window wins. A write suspension never appears here.
    """
    return _blocked_state(
        pool, categories=_BLOCKED_READ_CATEGORIES, breaker_scopes=None, family_floods=family_floods
    )


async def _history_block(pool: Any, phone: Any) -> dict[str, Any] | None:
    """The phone's blocked history reads, history scope only; ``None`` when free."""
    if not isinstance(phone, str) or not phone:
        return None
    return _blocked_state(
        pool,
        categories=("history",),
        breaker_scopes=frozenset({"history"}),
        # A FloodWait on the stream's reads pauses their gate category by name.
        family_floods=await stored_family_floods(pool),
        families=frozenset({"history"}),
    ).get(phone)


def describe_block(reason: str, phone: Any, until: str | None) -> str:
    """One named block: ``<reason>, phone <short-id>, window opens ~<time>``.

    The reason is the guard's own name and the window is never blank: a guard
    that cannot estimate it says "unknown".
    """
    window = f"window opens ~{until}" if until else "window opens ~unknown"
    return f"{reason}, phone {mask_phone(phone)}, {window}"


async def blocked_read_note(pool: Any, phone: Any) -> str | None:
    """One-line reason the phone's *history* reads are blocked right now, or ``None``.

    History scope on purpose: the collector's stream dispatches exactly these
    reads, so the note never blames a sweep pause, a paused lookup or an
    unrelated read RPC for a stream idle (#2004 review). Format:
    ``blocked by gate: <reason>, phone <short-id>, window opens ~<time>``.
    """
    entry = await _history_block(pool, phone)
    if entry is None:
        return None
    return "blocked by gate: " + describe_block(str(entry.get("reason")), phone, entry.get("until"))


async def blocked_read_until(pool: Any, phone: Any) -> datetime | None:
    """When the phone's history reads open again, or ``None``.

    ``None`` when nothing blocks them (the note's own scope) or when the guard
    cannot estimate its window. Times the retry of a pass the idle timeout cut
    short: inside the window the same read waits at the same guard again (#2015).
    """
    until = (await _history_block(pool, phone) or {}).get("until")
    return datetime.fromisoformat(until) if until else None


def blocked_accounts_suffix(accounts: Iterable[tuple[str, datetime, str]] | None) -> str:
    """``; <block>; <block>`` naming what blocks each account — or ``""``.

    ``accounts`` are the (phone, blocked_until, sources) rows of the pick's own
    ruler (``collector_types.format_flooded_accounts``), so the note cannot
    drift from the verdict that refused the account. A deferral note appends
    the result unconditionally: a window without its limiter and its account
    is the bare "all accounts in Flood Wait until T" of #2004.
    """
    blocks = [describe_block(sources, phone, until.isoformat()) for phone, until, sources in accounts or ()]
    return ("; " + "; ".join(blocks)) if blocks else ""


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
