"""Collector cancellation, availability, and run-state helpers (#1137)."""

from __future__ import annotations

import asyncio
import logging
from datetime import datetime, timezone
from inspect import isawaitable
from typing import TYPE_CHECKING, cast

from telethon_floodgate import (
    is_transient_flood_wait_seconds,
    sleep_for_flood_wait_seconds,
)

from tg_agent.telegram.collector_types import (
    AllCollectionClientsFloodedError,
    NoActiveCollectionClientsError,
)
from tg_agent.telegram.flood_scope import COLLECTION_ALLOWED_FAMILIES, LOOKUP_FAMILIES

if TYPE_CHECKING:
    from typing import Any, Protocol, TypeAlias

    from tg_agent.telegram.collector import Collector as _RuntimeCollector

    _RuntimeCollectorType: TypeAlias = type[_RuntimeCollector]

    class Collector(Protocol):
        def __getattribute__(self, name: str, /) -> Any: ...
        def __setattr__(self, name: str, value: Any, /) -> None: ...

logger = logging.getLogger("tg_agent.telegram.collector")


class CancellationMixin:
    # Declared here so the runtime Collector's __init__ annotation (which widens the
    # second element to ``str | int | None`` and allows ``None``) matches the type
    # mypy would otherwise infer from the assignments in this mixin.
    _last_unavailability_log: tuple[str, str | int | None, datetime | None] | None

    def _get_resolve_username_backoff_remaining_sec(self: "Collector", phone: str | None = None) -> int:
        # The pool owns the single source of truth for the resolve backoff
        # (#785). With ``phone`` — that account's window; without — the
        # pool-wide aggregate (0 while any connected account is free, #790).
        return self._pool.get_resolve_username_backoff_remaining_sec(phone)

    async def _lookup_flooded(self: "Collector", phone: str) -> bool:
        """True while Telegram holds ``phone`` in a flood on username lookups.

        Such an account still collects channels whose key is cached (#1879), but
        must not send a lookup: touching the flooded family again can earn a
        longer wait. The per-family row (#1832) lives in the DB, so the resolve
        backoff map above does not know it. Judges by the lookup families
        (#1889), the same set the retry pick blocks on. Doubles without the
        pool method read as not flooded.
        """
        getter = getattr(self._pool, "family_flood_deadline", None)
        if not callable(getter):
            return False
        for family in LOOKUP_FAMILIES:
            deadline = getter(phone, family)
            if isawaitable(deadline):
                deadline = await deadline
            if isinstance(deadline, datetime) and deadline > datetime.now(timezone.utc):
                return True
        return False

    async def _can_rotate_resolve(self: "Collector", attempted_phones: set[str]) -> bool:
        """True if another connected account outside ``attempted_phones`` can
        run a live username resolve right now (#790).

        Prefers the async ``has_rotatable_resolve_phone`` which also rejects
        accounts in a *generic* flood wait (only the DB knows that, so the
        check has to be async). Falls back to the sync resolve-backoff-only
        ``has_resolve_capable_phone`` for test doubles that lack the async
        method.
        """
        has_rotatable = getattr(self._pool, "has_rotatable_resolve_phone", None)
        if callable(has_rotatable):
            result = has_rotatable(exclude=attempted_phones)
            if isawaitable(result):
                result = await result
            return bool(result)
        has_capable = getattr(self._pool, "has_resolve_capable_phone", None)
        if not callable(has_capable):
            return False
        return bool(has_capable(exclude=attempted_phones))

    async def _next_resolve_capable_at(self: "Collector") -> datetime | None:
        """Earliest moment any connected account can live-resolve again (#790).

        Prefers the async pool method, which also accounts for *generic*
        flood waits — in the mixed state (this phone resolve-blocked for
        hours, another phone generically flooded for minutes) the channel
        must retry when the generic flood clears. Falls back to the
        resolve-backoff-only aggregate for doubles lacking the async method.
        """
        getter = getattr(self._pool, "next_resolve_capable_at", None)
        if callable(getter):
            result = getter()
            if isawaitable(result):
                result = await result
            return cast("datetime | None", result)
        return self._pool.get_resolve_username_backoff_until()

    async def lookup_capable_phone_count(self: "Collector") -> int:
        """Connected accounts that can run a live username lookup now (#1879).

        The deferral spacing spends one sustained-budget minute per capable
        account; doubles without the pool method fall back to the worker
        count, the spacing used before.
        """
        counter = getattr(self._pool, "lookup_capable_phone_count", None)
        if callable(counter):
            result = counter()
            if isawaitable(result):
                result = await result
            return max(1, int(cast("Any", result)))
        return self.collection_worker_count()

    async def get_collection_availability(
        self: "Collector",
        allow_families: frozenset[str] | None = None,
        *,
        block_families: frozenset[str] | None = None,
    ):
        availability_fn = getattr(self._pool, "get_stats_availability", None)
        if callable(availability_fn):
            # Judged like collection's own pick, which keeps lookup-flooded
            # accounts (#1879): otherwise "available" meets "no account" and the
            # queue loops on "no active connected clients". The lookup-retry
            # pick passes block_families=LOOKUP_FAMILIES — its report judges by
            # the same lookup ruler, one ruler for both (#1889).
            result = availability_fn(
                allow_families=COLLECTION_ALLOWED_FAMILIES if allow_families is None else allow_families,
                block_families=block_families,
            )
            if asyncio.iscoroutine(result):
                return await result
        return await self._fallback_collection_availability()

    @property
    def is_running(self: "Collector") -> bool:
        return (
            bool(getattr(self, "_running", False))
            or int(getattr(self, "_active_collection_count", 0) or 0) > 0
            or bool(getattr(self, "_stats_running", False))
            or bool(getattr(self, "_stats_all_running", False))
        )

    def _is_collection_cancelled(self: "Collector", cancel_event: asyncio.Event | None = None) -> bool:
        if cancel_event is not None:
            return cancel_event.is_set() or self._cancel_event.is_set()
        return self._cancel_event.is_set()

    def _should_clear_collection_cancel_on_start(self: "Collector", cancel_event: asyncio.Event | None) -> bool:
        return cancel_event is None or not self.is_running

    async def _wait_if_live_runtime_paused(
        self: "Collector",
        *,
        stop_event: asyncio.Event | None = None,
    ) -> bool:
        if self._live_runtime_pause_gate is None:
            return True
        return await self._live_runtime_pause_gate.wait_if_paused(
            stop_event=stop_event or self._cancel_event
        )

    async def _fallback_collection_availability(self: "Collector"):
        connected = bool(getattr(self._pool, "clients", {}))
        if connected:
            return type(
                "Availability",
                (),
                {
                    "state": "available",
                    "retry_after_sec": None,
                    "next_available_at_utc": None,
                },
            )()
        return type(
            "Availability",
            (),
            {
                "state": "no_connected_active",
                "retry_after_sec": None,
                "next_available_at_utc": None,
            },
        )()

    def _log_collection_unavailability_once(
        self: "Collector",
        *,
        state: str,
        retry_after_sec: int | None = None,
        next_available_at: datetime | None = None,
    ) -> None:
        signature = (state, retry_after_sec, next_available_at)
        if self._last_unavailability_log == signature:
            logger.debug(
                "Collection clients still unavailable: state=%s retry_after_sec=%s next_available_at=%s",
                state,
                retry_after_sec,
                next_available_at.isoformat() if next_available_at else None,
            )
            return
        self._last_unavailability_log = signature
        if state == "all_flooded" and retry_after_sec is not None and next_available_at is not None:
            # Designed quiet waiting (#1879): the pool floods over, the deferral
            # is the plan. "No active connected clients" below stays loud — it
            # is the loop signal.
            logger.info(
                "No available clients for collection: all active clients are flood-waited until %s "
                "(retry in %ss)",
                next_available_at.isoformat(),
                retry_after_sec,
            )
            return
        logger.error("No available clients for collection: no active connected clients")

    def _reset_collection_unavailability_log(self: "Collector") -> None:
        self._last_unavailability_log = None

    async def _wait_for_transient_collection_flood(self: "Collector", availability) -> bool:
        retry_after_sec = getattr(availability, "retry_after_sec", None)
        if getattr(availability, "state", None) != "all_flooded":
            return False
        # Explicit None check narrows for the int() below; is_transient_flood_wait_seconds
        # already returns False for None, so behavior is unchanged.
        if retry_after_sec is None or not is_transient_flood_wait_seconds(retry_after_sec):
            return False
        await sleep_for_flood_wait_seconds(
            int(retry_after_sec),
            operation="collect_channel_all_clients_transient_flood_wait",
            logger_=logger,
        )
        self._reset_collection_unavailability_log()
        return True

    async def _raise_collection_unavailability(self: "Collector", availability=None) -> None:
        availability = availability or await self.get_collection_availability()
        self._log_collection_unavailability_once(
            state=availability.state,
            retry_after_sec=availability.retry_after_sec,
            next_available_at=availability.next_available_at_utc,
        )
        if (
            availability.state == "all_flooded"
            and availability.retry_after_sec is not None
            and availability.next_available_at_utc is not None
        ):
            # The per-account rows ride along (#1847): what blocks which
            # account, for the deferral notes (#2004) — the pool's own raisers
            # of this error carry them too.
            raise AllCollectionClientsFloodedError(
                retry_after_sec=availability.retry_after_sec,
                next_available_at=availability.next_available_at_utc,
                accounts=getattr(availability, "accounts", None),
            )
        raise NoActiveCollectionClientsError("No active connected clients")

    async def cancel(self: "Collector") -> None:
        self._cancel_event.set()

    async def cancel_stats(self: "Collector") -> None:
        """Cancel an in-flight STATS_ALL run without touching channel collection."""
        self._stats_cancel_event.set()

    def _is_stats_cancelled(self: "Collector") -> bool:
        # Global shutdown (cancel()) also stops stats; a stats-only cancel does not
        # stop channel collection.
        return self._cancel_event.is_set() or self._stats_cancel_event.is_set()

    @property
    def is_cancelled(self: "Collector") -> bool:
        return self._cancel_event.is_set()
