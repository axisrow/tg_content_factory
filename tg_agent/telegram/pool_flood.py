"""Flood-wait rotation and availability for the Telegram client pool (#1046).

Extracted from the ``ClientPool`` monolith as a composition mixin. Owns the two
flood-wait surfaces the pool exposes:

* **generic account flood-wait** — persisted in ``accounts.flood_wait_until`` and
  honoured by :class:`~tg_agent.telegram.account_lease_pool.AccountLeasePool` during
  account selection; reported via :meth:`FloodRotationMixin.report_flood`.
* **premium-only flood-wait** — stored as its own family row (``premium_search``)
  and mirrored in memory (``_premium_flood_wait_until``), so the pause of a
  premium-search flood outlives the process (#2053). The row pauses that
  search alone, on a pool-owned client too: its RPC guard reports the same
  FloodWait as this family (#2101).

The mixin also answers the "can anyone rotate / when is the next account free"
questions the collector and scheduler ask. It relies on attributes the concrete
``ClientPool`` initialises (``clients``, ``_lease_pool``,
``_premium_flood_wait_until``, ``_db``) and on helpers provided by the lifecycle
mixin / resolve guard (``_connected_phones``, ``_acquire_from_lease``,
``get_resolve_username_backoff_*``). Splitting it out does NOT change behaviour —
the same methods run on the same single ``self``.
"""

from __future__ import annotations

import asyncio
import logging
import time
from datetime import datetime, timedelta, timezone
from typing import TYPE_CHECKING, Any

from telethon_floodgate import (
    FLOOD_WAIT_RETRY_BUFFER_SEC,
    TRANSIENT_FLOOD_WAIT_MAX_SEC,
    is_transient_flood_wait_seconds,
)

from tg_agent.database.live_accounts import load_live_usable_accounts
from tg_agent.telegram.backends import TelegramTransportSession
from tg_agent.telegram.flood_scope import (
    COLLECTION_ALLOWED_FAMILIES,
    LOOKUP_FAMILIES,
    PREMIUM_SEARCH_FAMILY,
    family_floods_repo,
    is_read_family,
)
from tg_agent.telegram.tool_flood_scope import current_tool_flood_scope
from tg_agent.telegram.utils import normalize_utc

if TYPE_CHECKING:
    from tg_agent.database import Database
    from tg_agent.models import Account
    from tg_agent.telegram.account_lease_pool import AccountLease, AccountLeasePool

logger = logging.getLogger(__name__)

# How long a failed premium live re-check suppresses further re-checks (#1749).
PREMIUM_RECHECK_TTL_SEC = 300.0

# How long the in-memory per-family flood map is trusted before re-reading the
# DB (#1832). ponytail: 60s staleness window — an external `account flood-clear`
# (separate CLI process) takes up to a minute to reach a live worker; per-RPC
# reads were rejected as too hot for the dispatch boundary.
FAMILY_FLOOD_CACHE_TTL_SEC = 60.0

# The durable (phone, family) deadline is written once per flood report: later
# dispatches are refused in memory and produce no new report, so a single
# transient store failure would otherwise lose the shared pause at the next
# restart (#2250). ponytail: a few short retries cover the busy-store window;
# a longer outage gives up with a warning and the pause stays memory-only.
FAMILY_FLOOD_WRITE_ATTEMPTS = 4
FAMILY_FLOOD_WRITE_RETRY_DELAY_SEC = 1.0


class FloodRotationMixin:
    """Flood-wait reporting, premium-flood tracking, and availability queries.

    A composition mixin for ``ClientPool``; it depends on state the concrete
    pool initialises in ``__init__`` and on helpers provided by the lifecycle
    mixin / resolve guard. The annotations below declare that cross-mixin
    contract for the type checker (mirrors ``ResolveGuardMixin``).
    """

    # Provided by ClientPool.__init__ / ClientLifecycleMixin / ResolveGuardMixin.
    _db: Database
    _lease_pool: AccountLeasePool
    _premium_flood_wait_until: dict[str, datetime]
    # Per-(phone, family) read-flood deadlines (#1832), TTL-cached from
    # account_family_floods; None until the first load.
    _family_floods: dict[str, dict[str, datetime]] | None = None
    _family_floods_loaded_at: float | None = None
    # None = never checked; a plain 0.0 default reads as "just checked" on
    # hosts whose CLOCK_MONOTONIC counts from a recent boot (fresh CI VMs).
    _premium_recheck_at: float | None = None
    clients: dict[str, object]

    if TYPE_CHECKING:

        def _connected_phones(self) -> set[str]: ...

        def _direct_session(self, phone: str) -> TelegramTransportSession | None: ...

        async def _acquire_from_lease(
            self,
            account_lease: AccountLease,
            *,
            force_native: bool = False,
            report_generic_flood: bool = True,
        ) -> tuple[TelegramTransportSession, str] | None: ...

        async def _get_account_for_phone(
            self, phone: str, *, active_only: bool = True
        ) -> Account | None: ...

        # Signatures mirror ResolveGuardMixin exactly: ClientPool inherits all
        # four mixins, so a divergent stub here would make mypy flag the method
        # as incompatibly redefined across base classes (#1046).
        def get_resolve_username_backoff_remaining_sec(
            self, phone: str | None = None
        ) -> int: ...

        def get_resolve_username_backoff_until(
            self, phone: str | None = None
        ) -> datetime | None: ...

    async def has_rotatable_resolve_phone(
        self, exclude: set[str] | frozenset[str] = frozenset()
    ) -> bool:
        """True if some connected account outside ``exclude`` can run a live
        username resolve right now (#790).

        Stricter than the sync :meth:`has_resolve_capable_phone`, which only
        knows the resolve-backoff map: this also rejects accounts in a *generic*
        flood wait (``accounts.flood_wait_until``, known only to the DB) and
        accounts already leased out. The collector uses it to decide whether
        rotating a channel to another account can actually succeed — avoiding a
        rotate-into-dead-end that would otherwise abort the whole run.
        """
        excluded = {str(p) for p in exclude}
        # First narrow to phones that are not in resolve backoff (sync), then
        # let the lease pool reject generic-flooded / in-use ones (async).
        candidates = {
            phone
            for phone in self._connected_phones() - excluded
            if self.get_resolve_username_backoff_remaining_sec(phone) == 0
        }
        if not candidates:
            return False
        # The lookup ruler (#1889): a flood on an unrelated read family does not
        # refuse a resolve, so it must not veto the rotate.
        return await self._lease_pool.available_exclusive_count(
            candidates, block_families=LOOKUP_FAMILIES
        ) > 0

    async def next_resolve_capable_at(self) -> datetime | None:
        """Earliest UTC moment any connected account can run a live username
        resolve again (#790).

        Per phone the readiness is ``max(resolve backoff, generic
        accounts.flood_wait_until, per-family resolve flood (#1832))``; the
        result is the minimum across connected phones. Returns ``None`` when
        some account is capable right now (even if transiently leased) or when
        nothing is connected — the caller then falls back to its own deadline.
        """
        connected = self._connected_phones()
        if not connected:
            return None
        now = datetime.now(timezone.utc)
        accounts = await load_live_usable_accounts(self._db, active_only=True)
        generic: dict[str, datetime] = {}
        for account in accounts:
            until = normalize_utc(getattr(account, "flood_wait_until", None))
            if until is not None:
                generic[account.phone] = until
        family_floods: dict[str, dict[str, datetime]] = {}
        repo = family_floods_repo(self._db)
        if repo is not None:
            family_floods = await repo.list_active_family_floods()
        earliest: datetime | None = None
        for phone in connected:
            deadlines = [
                until
                for until in (
                    self.get_resolve_username_backoff_until(phone),
                    generic.get(phone),
                    *(family_floods.get(phone, {}).get(family) for family in LOOKUP_FAMILIES),
                )
                if until is not None and until > now
            ]
            if not deadlines:
                return None
            ready = max(deadlines)
            if earliest is None or ready < earliest:
                earliest = ready
        return earliest

    async def lookup_capable_phone_count(self) -> int:
        """How many connected accounts can run a live username lookup now (#1879).

        The denominator of the deferral spacing: retry slots spread the
        sustained lookup budget (#1877) over the accounts that can actually
        spend it, not over every worker slot. An account counts when its
        in-memory resolve backoff, its generic flood wait and its per-family
        resolve flood (#1832) are all inactive — other read families do not
        refuse a lookup. The family set is LOOKUP_FAMILIES, the same ruler the
        retry pick blocks on (#1889).
        """
        connected = self._connected_phones()
        if not connected:
            return 0
        now = datetime.now(timezone.utc)
        accounts = await load_live_usable_accounts(self._db, active_only=True)
        generic_flooded: set[str] = set()
        for account in accounts:
            until = normalize_utc(getattr(account, "flood_wait_until", None))
            if until is not None and until > now:
                generic_flooded.add(account.phone)
        family_floods: dict[str, dict[str, datetime]] = {}
        repo = family_floods_repo(self._db)
        if repo is not None:
            family_floods = await repo.list_active_family_floods()
        capable = 0
        for phone in connected:
            if self.get_resolve_username_backoff_remaining_sec(phone) > 0:
                continue
            if phone in generic_flooded:
                continue
            # list_active_family_floods returns only still-active deadlines.
            if any(family_floods.get(phone, {}).get(family) is not None for family in LOOKUP_FAMILIES):
                continue
            capable += 1
        return capable

    async def gateway_flood_blocked_phones(
        self, *, warm_family: str | None = None
    ) -> set[str]:
        """Accounts the session OWNER holds a flood window for (#1847).

        A relayed pool restores no flood-guard state of its own — the owner's
        snapshot is authoritative — so its local DB can be blind to windows the
        owner earned before this process even started. Before a startup mass
        request (the dialog warm sweep) spends real RPCs on such an account,
        ask the owner: one ``status`` call returns per-account windows
        (``flood_until`` epoch, ``family_floods``). Only ``warm_family``-family
        and account-wide windows block here; a flood on an unrelated read
        family must not stop a sweep that does not need it (#1832/#1879).

        Best-effort: any failure returns an empty set — the sweep falls back to
        its local knowledge, never blocked by a diagnostics fetch.
        """
        relay = vars(self).get("_relay")
        if relay is None or not warm_family:
            return set()
        try:
            status = await asyncio.wait_for(relay.call("status"), timeout=3.0)
        except Exception:
            logger.debug("gateway flood windows unavailable; continuing on local state", exc_info=True)
            return set()
        rows = status.get("accounts") if isinstance(status, dict) else None
        if not isinstance(rows, list):
            return set()
        now = datetime.now(timezone.utc)
        blocked: set[str] = set()
        for row in rows:
            if not isinstance(row, dict):
                continue
            phone = str(row.get("phone") or "")
            if not phone:
                continue
            flood_until = row.get("flood_until")
            try:
                account_until = (
                    datetime.fromtimestamp(float(flood_until), timezone.utc)
                    if flood_until
                    else None
                )
            except (TypeError, ValueError):
                account_until = None
            if account_until is not None and account_until > now:
                blocked.add(phone)
                continue
            families = row.get("family_floods")
            if not isinstance(families, dict):
                continue
            for family, epoch in families.items():
                try:
                    family_until = datetime.fromtimestamp(float(epoch), timezone.utc)
                except (TypeError, ValueError):
                    continue
                if family == warm_family and family_until > now:
                    blocked.add(phone)
                    break
        return blocked

    async def available_stats_client_count(self) -> int:
        return await self._lease_pool.available_exclusive_count(self._connected_phones())

    async def available_collection_client_count(self) -> int:
        # Same accounts as collection's own pick (#1879).
        return await self._lease_pool.available_exclusive_count(
            self._connected_phones(), allow_families=COLLECTION_ALLOWED_FAMILIES
        )

    async def get_premium_client(self) -> tuple[TelegramTransportSession, str] | None:
        """Get first available premium client.

        Premium-only flood waits are tracked separately from generic account flood waits.
        """
        blocked_phones = await self._premium_flooded_phones()
        # +1: a healed stale flag (#1749) gets its own acquisition attempt.
        for _ in range(max(1, len(self.clients)) + 1):
            lease = await self._lease_pool.acquire_premium(
                self._connected_phones(),
                blocked_phones=blocked_phones,
            )
            if lease is None:
                # Stored is_premium flags go stale (#1749): the mirror never
                # downgrades them, but nothing refreshed them live either. One
                # TTL-cached fetch_me pass over connected accounts before
                # refusing a premium-gated operation.
                if await self._recheck_stale_premium_flags(blocked_phones):
                    continue
                return None
            result = await self._acquire_from_lease(
                lease,
                report_generic_flood=False,
            )
            if result is not None:
                return result
        return None

    async def _recheck_stale_premium_flags(self, blocked_phones: set[str]) -> bool:
        """Live re-check of stored-False premium flags over connected accounts (#1749).

        Returns True when a flag healed so the caller can retry acquisition.
        TTL-cached: when a pass finds no Premium, further passes are suppressed
        for ``PREMIUM_RECHECK_TTL_SEC`` so refusals stay cheap.
        """
        now = time.monotonic()
        if self._premium_recheck_at is not None and now - self._premium_recheck_at < PREMIUM_RECHECK_TTL_SEC:
            return False
        self._premium_recheck_at = now
        healed = False
        accounts = await load_live_usable_accounts(self._db, active_only=True)
        for account in accounts:
            if account.is_premium or account.phone not in self.clients:
                continue
            if account.phone in blocked_phones:
                continue
            session = self._direct_session(account.phone)
            if session is None:
                continue
            try:
                me = await asyncio.wait_for(session.fetch_me(), timeout=5.0)
            except Exception as e:
                logger.warning("Premium re-check failed for %s: %s", account.phone, e, exc_info=True)
                continue
            if bool(getattr(me, "premium", False)):
                await self._db.update_account_premium(account.phone, True)
                healed = True
        return healed

    async def get_premium_unavailability_reason(self) -> str:
        await self._premium_flooded_phones()
        accounts = await load_live_usable_accounts(self._db, active_only=True)
        premium = [acc for acc in accounts if acc.is_premium]
        if not premium:
            return "Нет аккаунтов с Telegram Premium. Добавьте Premium-аккаунт в настройках."
        connected = [acc for acc in premium if acc.phone in self.clients]
        if not connected:
            return "Premium-аккаунт не подключён. Перезапустите сервер."
        now = datetime.now(timezone.utc)
        blocked = [
            phone
            for phone, until in self._premium_flood_wait_until.items()
            if phone in {acc.phone for acc in connected} and until > now
        ]
        if blocked and len(blocked) == len(connected):
            return "Premium-аккаунты временно недоступны из-за Flood Wait."
        return "Premium-аккаунт недоступен."

    async def get_stats_availability(
        self,
        *,
        allow_families: frozenset[str] = frozenset(),
        block_families: frozenset[str] | None = None,
        phones: set[str] | None = None,
    ):
        """Describe client availability for batch scheduling decisions.

        Pass the ``allow_families`` of the pick it stands for (#1879) — or the
        ``block_families`` of the lookup-retry pick (#1889). ``block_families``
        wins when both are given. ``phones`` narrows the report to those
        accounts: a pick pinned to one account is reported by it alone (#2071).
        """
        # Imported lazily-by-name from the host module to avoid a circular import
        # of the StatsClientAvailability dataclass at module load time.
        from tg_agent.telegram.client_pool import StatsClientAvailability

        state, retry_after_sec, next_available_at_utc, accounts = (
            await self._lease_pool.snapshot_stats_availability(
                phones if phones is not None else self._connected_phones(),
                allow_families=allow_families,
                block_families=block_families,
            )
        )
        return StatsClientAvailability(
            state=state,
            retry_after_sec=retry_after_sec,
            next_available_at_utc=next_available_at_utc,
            accounts=accounts,
        )

    async def get_premium_stats_availability(self):
        """Describe premium client availability including premium-only flood waits."""
        from tg_agent.telegram.client_pool import StatsClientAvailability

        accounts = await load_live_usable_accounts(self._db, active_only=True)
        now = datetime.now(timezone.utc)
        await self._premium_flooded_phones()
        connected_premium = [
            acc
            for acc in accounts
            if acc.is_premium and acc.phone in self.clients
        ]
        if not connected_premium:
            return StatsClientAvailability(state="no_connected_active")

        earliest: datetime | None = None
        for account in connected_premium:
            premium_until = self._premium_flood_wait_until.get(account.phone)
            if premium_until is None or premium_until <= now:
                return StatsClientAvailability(state="available")
            if earliest is None or premium_until < earliest:
                earliest = premium_until

        if earliest is None:
            return StatsClientAvailability(state="no_connected_active")

        retry_after_sec = max(1, int((earliest - now).total_seconds()))
        return StatsClientAvailability(
            state="all_flooded",
            retry_after_sec=retry_after_sec,
            next_available_at_utc=earliest,
        )

    def _attribute_tool_flood(self, phone: str, wait_seconds: int) -> None:
        """Attribute a real flood to the agent tool that dispatched it (#1851).

        Called from the two flood reporters — the single funnel both
        transports reach — so the tool-keyed breaker learns about floods the
        tool handler converts into text results. The scope flag is set on
        the shared scope object, which the tool boundary settles on. A flood
        on another phone (rotation) is not attributed; the hook never raises.
        """
        scope = current_tool_flood_scope()
        if scope is None or scope.phone != phone:
            return
        scope.flooded = True
        record = getattr(getattr(self, "_flood_breaker", None), "record_flood", None)
        if callable(record):
            record(scope.tool_name, phone)
        note = getattr(getattr(self, "_rate_limit_gate", None), "note_flood", None)
        if callable(note):
            note(phone, float(wait_seconds))

    async def _breaker_suspended_phones(self) -> dict[str, float]:
        """Phones the floodgate breaker currently suspends, with seconds left (#2003).

        The account pick consults this so collection rotates onto a clean
        account instead of one Telegram is actively throttling (the 30.11
        incident: a history breaker open on the workhorse silently blocked the
        whole night queue while other accounts idled). Two sources, one
        meaning — "this phone cannot serve a request right now": this pool's
        live breaker entries with a running cooldown, and — on a relayed pool
        — the session owner's view over the ``breaker.suspended`` relay op,
        since the owner's breaker gates every relayed request and its state
        never crosses the process boundary otherwise. An owner without the op
        (older build) degrades to the flood-wait rule with a debug note.
        Best-effort: an unreadable source reads as "nothing suspended". This
        is selection order only — no new limiter layer over the gate (#1331).
        """
        suspended: dict[str, float] = {}
        breaker: Any = getattr(self, "_flood_breaker", None)
        open_until = getattr(breaker, "_open_until", None)
        if isinstance(open_until, dict) and callable(getattr(breaker, "_time", None)):
            now = breaker._time()
            for key, deadline in open_until.items():
                try:
                    remaining = float(deadline) - float(now)
                except (TypeError, ValueError):
                    continue
                if remaining > 0.0:
                    phone = str(key[1]) if isinstance(key, tuple) and len(key) == 2 else str(key)
                    suspended[phone] = max(suspended.get(phone, 0.0), remaining)
        relay = vars(self).get("_relay")
        if relay is not None:
            try:
                remote = await relay.call("breaker.suspended")
            except Exception:
                logger.debug(
                    "breaker-suspension view: the session owner answered no breaker view",
                    exc_info=True,
                )
                remote = {}
            if isinstance(remote, dict):
                for phone, remaining in remote.items():
                    try:
                        remaining_f = float(remaining)
                    except (TypeError, ValueError):
                        continue
                    suspended[str(phone)] = max(suspended.get(str(phone), 0.0), remaining_f)
        return suspended

    async def report_flood(
        self,
        phone: str,
        wait_seconds: int,
        *,
        rpc: str | None = None,
        operation: str | None = None,
    ) -> None:
        """Mark account as flood-waited (account-wide, all surfaces).

        ``rpc``/``operation`` name the request that earned the window (#1847
        diagnostics): kept in memory for the pool's lifetime, surfaced via
        :meth:`flood_cause` and the flood log line.
        """
        self._attribute_tool_flood(phone, wait_seconds)
        until = datetime.now(timezone.utc) + timedelta(seconds=wait_seconds)
        deadlines = getattr(self, "_rpc_account_deadlines", None)
        if not isinstance(deadlines, dict):
            deadlines = self._rpc_account_deadlines = {}
        until = max(normalize_utc(deadlines.get(phone)) or until, until)
        deadlines[phone] = until
        self._remember_flood_cause(
            phone,
            until,
            reach=datetime.now(timezone.utc) + timedelta(seconds=wait_seconds),
            rpc=rpc,
            operation=operation,
        )
        await self._db.update_account_flood(phone, until)
        level = logging.INFO if is_transient_flood_wait_seconds(wait_seconds) else logging.WARNING
        cause = " ".join(part for part in (rpc, operation) if part)
        logger.log(
            level,
            "Flood wait for %s: %d seconds (until %s)%s",
            phone,
            wait_seconds,
            until,
            f" via {cause}" if cause else "",
        )

    def _remember_flood_cause(
        self,
        phone: str,
        until: datetime,
        *,
        reach: datetime,
        rpc: str | None = None,
        operation: str | None = None,
    ) -> None:
        """Keep the in-memory (rpc, operation, until) behind the account-wide window.

        The longest active window wins: a fresh cause replaces the stored one
        only when its own window (``reach`` = now + wait_seconds, before the
        deadline merge) reaches at least as far — otherwise the older, longer
        flood is still what blocks the account (#1847).
        """
        causes = getattr(self, "_flood_cause", None)
        if not isinstance(causes, dict):
            causes = self._flood_cause = {}
        previous = causes.get(phone)
        if isinstance(previous, dict):
            previous_until = normalize_utc(previous.get("until"))
            if previous_until is not None and previous_until > reach:
                return
        causes[phone] = {"rpc": rpc, "operation": operation, "until": until}

    def flood_cause(self, phone: str) -> str | None:
        """RPC/operation that earned the active account-wide flood, else None."""
        causes = getattr(self, "_flood_cause", None)
        entry = causes.get(phone) if isinstance(causes, dict) else None
        if not isinstance(entry, dict):
            return None
        until = normalize_utc(entry.get("until"))
        if until is None or until <= datetime.now(timezone.utc):
            return None
        parts = [part for part in (entry.get("rpc"), entry.get("operation")) if part]
        return ", ".join(parts) or None

    async def report_family_flood(
        self, phone: str, wait_seconds: int, family: str, *, operation: str | None = None
    ) -> None:
        """Record a READ-family flood per (phone, family), leaving writes free (#1832).

        Write-family floods never land here (the boundary reports them
        account-wide via :meth:`report_flood`); the guard keeps the historical
        behavior for any operation whose flood cannot be scoped narrower.
        Stores without the family slice keep the conservative
        account-wide report instead of dropping the flood.
        """
        if not is_read_family(operation or "", family):
            await self.report_flood(phone, wait_seconds)
            return
        repo = family_floods_repo(self._db)
        if repo is None:
            await self.report_flood(phone, wait_seconds)
            return
        # True read-family path: attribute here — the report_flood fallback
        # above attributes on its own, so the hook fires exactly once.
        self._attribute_tool_flood(phone, wait_seconds)
        until = datetime.now(timezone.utc) + timedelta(seconds=wait_seconds)
        previous = await self.family_flood_deadline(phone, family)
        until = max(previous or until, until)
        cache = self._family_floods
        if cache is None:
            cache = self._family_floods = {}
        cache.setdefault(phone, {})[family] = until
        await self._persist_family_flood(repo, phone, family, until)
        level = logging.INFO if is_transient_flood_wait_seconds(wait_seconds) else logging.WARNING
        logger.log(
            level,
            "Flood wait (%s family) for %s: %d seconds (until %s); account stays writable",
            family,
            phone,
            wait_seconds,
            until,
        )

    async def _persist_family_flood(self, repo: Any, phone: str, family: str, until: datetime) -> None:
        """Store the durable (phone, family) deadline, retrying a transient failure.

        The in-memory cache already holds *until*: losing the durable row to one
        failed write would drop the shared pause at the next restart — nothing
        rewrites the row, because later dispatches are refused in memory and
        never report again (#2250). The write is idempotent, so a retry can only
        help; on giving up the caller's in-memory state still gates this
        process.
        """
        for attempt in range(1, FAMILY_FLOOD_WRITE_ATTEMPTS + 1):
            try:
                await repo.set_family_flood(phone, family, until)
                return
            except Exception:
                if attempt == FAMILY_FLOOD_WRITE_ATTEMPTS:
                    logger.warning(
                        "Family flood deadline (%s, %s) until %s could not be stored after "
                        "%d attempts; the pause is held in memory only and a restart loses it",
                        phone,
                        family,
                        until,
                        FAMILY_FLOOD_WRITE_ATTEMPTS,
                        exc_info=True,
                    )
                    return
                await asyncio.sleep(FAMILY_FLOOD_WRITE_RETRY_DELAY_SEC)

    async def family_flood_deadline(self, phone: str, family: str) -> datetime | None:
        """Active per-family flood deadline for *phone*, TTL-cached from the DB.

        Returns None when the family is not flooded. The cache is authoritative
        between reloads: this process is the only writer of new floods, and an
        external ``account flood-clear`` propagates within
        FAMILY_FLOOD_CACHE_TTL_SEC. Stores without the family slice report no
        family floods.
        """
        now = time.monotonic()
        if (
            self._family_floods is None
            or self._family_floods_loaded_at is None
            or now - self._family_floods_loaded_at >= FAMILY_FLOOD_CACHE_TTL_SEC
        ):
            repo = family_floods_repo(self._db)
            self._family_floods = await repo.list_active_family_floods() if repo is not None else {}
            self._family_floods_loaded_at = now
        deadline = (self._family_floods or {}).get(phone, {}).get(family)
        if deadline is not None and deadline <= datetime.now(timezone.utc):
            return None
        return normalize_utc(deadline)

    async def report_premium_flood(self, phone: str, wait_seconds: int) -> None:
        """Mark account as premium-search flood-waited without touching generic account state.

        The pause is stored with the other read-family floods (#2053), so it
        outlives this process: a new pool knows it before its first pick.
        """
        now = datetime.now(timezone.utc)
        until = now + timedelta(seconds=wait_seconds)
        self._premium_flood_wait_until[phone] = until
        # Eager cleanup of expired entries
        expired = [p for p, u in self._premium_flood_wait_until.items() if u <= now and p != phone]
        for p in expired:
            del self._premium_flood_wait_until[p]
        repo = family_floods_repo(getattr(self, "_db", None))
        if repo is not None:
            await self._persist_family_flood(repo, phone, PREMIUM_SEARCH_FAMILY, until)
        logger.warning(
            "Premium flood wait for %s: %d seconds (until %s)",
            phone,
            wait_seconds,
            until,
        )

    async def clear_flood(self, phone: str) -> None:
        await self._db.update_account_flood(phone, None)
        repo = family_floods_repo(self._db)
        if repo is not None and callable(getattr(repo, "clear_family_floods", None)):
            await repo.clear_family_floods(phone)
        if self._family_floods is not None:
            self._family_floods.pop(phone, None)
        causes = getattr(self, "_flood_cause", None)
        if isinstance(causes, dict):
            causes.pop(phone, None)

    def clear_premium_flood(self, phone: str) -> None:
        self._premium_flood_wait_until.pop(phone, None)

    async def _premium_flooded_phones(self) -> set[str]:
        """Phones under a premium-search pause.

        This process's reports plus the stored ones (#2053), read at every
        premium pick: another process — a CLI next to the daemon — may have
        reported the wait.
        """
        repo = family_floods_repo(getattr(self, "_db", None))
        if repo is not None:
            now = datetime.now(timezone.utc)
            stored = await repo.list_active_family_floods(now=now)
            for phone, families in stored.items():
                until = normalize_utc(families.get(PREMIUM_SEARCH_FAMILY))
                if until is not None and until > self._premium_flood_wait_until.get(phone, now):
                    self._premium_flood_wait_until[phone] = until
        now = datetime.now(timezone.utc)
        expired = [
            phone
            for phone, until in self._premium_flood_wait_until.items()
            if until <= now
        ]
        for phone in expired:
            self._premium_flood_wait_until.pop(phone, None)
        return set(self._premium_flood_wait_until)

    async def _await_transient_flood(self, phone: str) -> None:
        """Sleep out a transient (<=60s) flood-wait on *phone* before acquiring.

        Centralizes "flood before the operation" handling for the by-phone write
        path: get_available_client rotates past flood, but a pinned phone cannot,
        so without this it fails outright. Only waits transient floods (matching
        run_with_flood_wait_retry's threshold); longer floods fall through and the
        caller still gets None. Re-reads the account after sleeping in case the
        flood was cleared meanwhile.
        """
        account = await self._get_account_for_phone(phone)
        if account is None:
            return
        flood_until = normalize_utc(account.flood_wait_until)
        now = datetime.now(timezone.utc)
        if not flood_until or flood_until <= now:
            return
        remaining = (flood_until - now).total_seconds()
        if remaining > TRANSIENT_FLOOD_WAIT_MAX_SEC:
            return  # too long to wait inline; let the caller get None as before
        logger.info("Waiting %.1fs for transient flood-wait on %s", remaining, phone)
        await asyncio.sleep(remaining + FLOOD_WAIT_RETRY_BUFFER_SEC)
