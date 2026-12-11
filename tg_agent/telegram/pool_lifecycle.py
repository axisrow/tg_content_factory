"""Client lifecycle, acquisition, and auth/StringSession wiring (#1046).

Extracted from the ``ClientPool`` monolith as a composition mixin. Covers the
connection lifecycle of per-account Telegram sessions and the account-leasing
machinery the rest of the pool builds on:

* **lifecycle** — ``initialize`` / ``add_client`` / ``remove_client`` /
  ``disconnect_all`` / ``reconnect_phone`` / ``force_reconnect_phone`` and the
  MTProto security-watchdog reconnect callback (#556).
* **acquisition** — ``get_available_client`` (flood-wait rotation entry point),
  ``get_client_by_phone`` / ``get_native_client_by_phone``, the lease-stack
  ``release_client`` (LIFO teardown, #838/#868), and the internal
  ``_acquire_from_lease`` / ``_acquire_phone_lease`` helpers.
* **auth / StringSession** — ``_connect_account`` materialises a stored session
  through the backend router; ``add_client`` registers a freshly authed
  StringSession (``_session_overrides``). The pool↔DB ordering invariant
  (``db.add_account`` before ``pool.add_client``, #449) lives in the callers;
  this mixin keeps ``add_client`` side-effect-symmetric with ``remove_client``.
* **primary selection** — ``get_users_info`` reports the primary account first,
  tied to the is-primary partial unique index (#733).

Behaviour is unchanged by the split: the same methods run on the same single
``self`` and mutate the same per-instance attributes the test harnesses poke at
(``clients``, ``_in_use``, ``_active_leases``, ``_session_overrides`` …).
"""

from __future__ import annotations

import asyncio
import base64
import io
import logging
from datetime import datetime, timezone
from typing import TYPE_CHECKING, cast

from telethon_floodgate import TelegramRateLimitedError, run_with_flood_wait

from tg_agent.config import CATCH_UP_MIN_INTERVAL_SEC
from tg_agent.database.live_accounts import load_live_usable_accounts
from tg_agent.models import Account, TelegramUserInfo
from tg_agent.telegram.account_lease_pool import AccountLease
from tg_agent.telegram.backends import (
    BackendClientLease,
    TelegramTransportSession,
    TelethonCliRequiredError,
)
from tg_agent.telegram.utils import normalize_utc
from tg_agent.utils.safe_logging import mask_phone

if TYPE_CHECKING:
    from collections.abc import Iterable

    from tg_agent.database import Database
    from tg_agent.telegram.account_lease_pool import AccountLeasePool
    from tg_agent.telegram.backends import BackendRouter
    from tg_agent.telegram.mtproto_watchdog import MTProtoSecurityWatchdog

logger = logging.getLogger(__name__)

REMOVE_CLIENT_DISCONNECT_TIMEOUT_SEC = 5.0


def _reset_stale_time_offset(phone: str, client: object) -> None:
    """Clear a corrupted Telethon ``time_offset`` before reconnecting (#1873).

    ``MTProtoState.reset()`` — which Telethon runs on its own auto-reconnect —
    does not touch ``time_offset``, and every pool reconnect path reuses the
    *same* raw client, so one corrupted offset (a message processed 30-40 s
    late at the moment of a bad-msg notification sets it to ≈ -40 s; anything
    ≤ -30 s makes every incoming update get dropped as «very new» — the #556
    brick) survives disconnect + connect and defeats the watchdog recovery.

    Resetting to 0 = trust the host clock, the state a brand-new client starts
    in: with a correct clock incoming messages are accepted at once, and a
    genuinely wrong clock re-syncs on the first bad-msg notification as
    usual. ``_last_msg_id`` goes too — that is what Telethon itself does
    whenever ``update_time_offset`` changes the offset.

    Defensive on purpose: a ``RelayTelegramClient``'s ``RelaySender`` has no
    ``_state`` (the offset lives in the gateway's own pool, which runs this
    same helper on its real clients), and a Telethon upgrade could rename the
    attribute chain — then this is a no-op, not a crash.
    """
    state = getattr(getattr(client, "_sender", None), "_state", None)
    if state is None:
        return
    offset = getattr(state, "time_offset", 0)
    if not isinstance(offset, (int, float)) or offset == 0:
        return
    logger.warning(
        "Resetting corrupted Telethon time_offset for %s: %ds → 0 before "
        "reconnect — a stale offset survives reconnects and bricks the "
        "connection (#1873)",
        mask_phone(phone),
        offset,
    )
    state.time_offset = 0  # type: ignore[attr-defined]
    state._last_msg_id = 0  # type: ignore[attr-defined]


class ClientLifecycleMixin:
    """Connection lifecycle, lease acquisition/release, auth, primary selection.

    A composition mixin for ``ClientPool``; relies on state the concrete pool
    initialises in ``__init__``. The annotations below declare that contract for
    the type checker (mirrors ``ResolveGuardMixin``).
    """

    # Provided by ClientPool.__init__.
    _db: Database
    _lock: asyncio.Lock
    _in_use: set[str]
    _lease_pool: AccountLeasePool
    _backend_router: BackendRouter
    _session_overrides: dict[str, str]
    # phone → the refusal that stopped this round's connect before anything was sent:
    # a local-limit deferral with a deadline (#2138) or telethon-cli's own (#2285).
    _connect_deferrals: dict[str, TelegramRateLimitedError | TelethonCliRequiredError]
    _active_leases: dict[str, list[BackendClientLease]]
    _dialogs_fetched: set[str]
    clients: dict[str, object]
    init_timeout: float

    if TYPE_CHECKING:
        # Optional / lazily-present attributes (test doubles may build the pool
        # via __new__); accessed through getattr() at runtime but declared here
        # for the type checker.
        _mtproto_watchdog: MTProtoSecurityWatchdog
        _warming_task: asyncio.Task | None
        _catch_up_task: asyncio.Task | None
        _dialog_refresh_tasks: dict[tuple[str, str], asyncio.Task[list[dict]]]

        def invalidate_dialogs_cache(self, phone: str | None = None) -> None: ...

        def reset_dialogs_warm(self, phone: str) -> None: ...

        def clear_premium_flood(self, phone: str) -> None: ...

        async def _await_transient_flood(self, phone: str) -> None: ...

        # NB: force_reconnect_phone is a *real* method of this mixin (defined
        # below), so it must NOT be re-declared as a stub here — a stub plus the
        # real def is a mypy no-redef error within the same class (#1046).

        # Signature mirrors ResolveGuardMixin exactly: ClientPool inherits all
        # four mixins, so a divergent stub here would make mypy flag the method
        # as incompatibly redefined across base classes (#1046).
        async def restore_resolve_username_backoff(
            self, db: object, *, phones: Iterable[str] | None = None
        ) -> None: ...

        async def restore_resolve_limiter_snapshot(self, db: object) -> None: ...

        async def persist_resolve_limiter_snapshot(self) -> None: ...

        # FloodSnapshotMixin (flood_snapshot.py), same signatures.
        async def restore_flood_guard_snapshot(self, db: object) -> None: ...

        async def persist_flood_guard_snapshot(self) -> None: ...

        # EntityStoreMixin (entity_store.py), same signatures.
        async def restore_session_entities(self, phone: str, raw_client: object) -> None: ...

        async def persist_session_entities(self, phone: str | None = None) -> None: ...

    def _connected_phones(self) -> set[str]:
        return set(self.clients.keys())

    async def get_default_phone(self) -> str | None:
        """The default account (#1480): the primary, else the first connected one.

        A read whose scope belongs to one account — its own dialogs — pins
        its pick to this phone, so it never moves to another account (#2071).
        """
        # Imported here: account_service imports the pool.
        from tg_agent.services.account_service import resolve_default_phone

        return await resolve_default_phone(self._db, connected=self._connected_phones())

    # -- updates catch-up (#1852) --------------------------------------------
    # Telegram does not re-deliver updates that arrived while a client was
    # offline, and Telethon only requests a difference on its own after ~15
    # minutes without updates — so the pool asks for one explicitly wherever
    # it sees a connection come back, plus an optional periodic sweep.

    async def _catch_up_after_reconnect(self, phone: str, client: object) -> None:
        """Fetch the difference after a reconnect; never fails the reconnect.

        The reconnect itself already succeeded — losing that fact to a
        catch-up error would make the caller report a healthy client as
        broken. Any exception is logged; when the periodic sweep is enabled
        it retries shortly anyway.
        """
        try:
            await client.catch_up()  # type: ignore[attr-defined]
            logger.debug("Post-reconnect catch-up done for %s", mask_phone(phone))
        except Exception:
            logger.warning(
                "Post-reconnect catch-up failed for %s", mask_phone(phone), exc_info=True
            )

    def _start_periodic_catch_up(self) -> None:
        """Start the periodic updates sweep when ``catch_up_interval_sec`` > 0.

        Covers the reconnects the pool never sees: Telethon re-establishes
        dropped transport connections internally, so those gaps get no
        explicit catch-up from the reconnect paths. Each sweep is one
        getDifference per connected account; with nothing missed the server
        returns an empty difference, which is why the 30-second floor is
        enforced here (a config.yaml value bypasses the env parser's clamp).
        """
        if vars(self).get("_relay") is not None:
            return  # a relayed pool receives no updates; the owner catches up
        interval = 0.0
        raw = getattr(getattr(self, "_runtime_config", None), "catch_up_interval_sec", 0.0)
        try:
            interval = float(raw)
        except (TypeError, ValueError):
            interval = 0.0
        if interval <= 0:
            return
        interval = max(interval, CATCH_UP_MIN_INTERVAL_SEC)
        existing = getattr(self, "_catch_up_task", None)
        if existing is not None and not existing.done():
            return
        self._catch_up_task = asyncio.create_task(
            self._periodic_catch_up(interval), name="pool-periodic-catch-up"
        )

    async def _periodic_catch_up(self, interval: float) -> None:
        """Sweep all connected accounts for missed updates every ``interval``."""
        while True:
            await asyncio.sleep(interval)
            connected = [
                (phone, session)
                for phone, session in list(self.clients.items())
                if isinstance(session, TelegramTransportSession)
                and session.raw_client.is_connected()
            ]
            for phone, session in connected:
                try:
                    await session.raw_client.catch_up()
                except Exception:
                    logger.warning(
                        "Update catch-up failed for %s", mask_phone(phone), exc_info=True
                    )

    def _direct_session(self, phone: str) -> TelegramTransportSession | None:
        candidate = self.clients.get(phone)
        if isinstance(candidate, TelegramTransportSession):
            return candidate
        return None

    async def _get_account_for_phone(
        self,
        phone: str,
        *,
        active_only: bool = True,
    ) -> Account | None:
        account = await self._lease_pool.get_account(phone, active_only=active_only)
        if account is not None:
            return account
        session_string = self._session_overrides.get(phone)
        if session_string is None:
            return None
        # The override bridges the window between auth and the DB write. Once a
        # row exists it is authoritative: a stale override must not lease an
        # account the operator has switched off (#1315).
        if active_only and await self._lease_pool.get_account(phone, active_only=False) is not None:
            return None
        return Account(phone=phone, session_string=session_string, is_active=True)

    async def initialize(self, *, phones: Iterable[str] | None = None) -> None:
        """Load active accounts and validate that their sessions are usable."""
        self._disconnecting = False
        watchdog = getattr(self, "_mtproto_watchdog", None)
        if watchdog is not None:
            watchdog.install(asyncio.get_running_loop())
        accounts = await load_live_usable_accounts(self._db, active_only=True)
        # Restore after loading accounts: the legacy single-deadline migration
        # needs the known phones to apply the old global backoff per-phone.
        await self.restore_resolve_username_backoff(
            self._db, phones=[acc.phone for acc in accounts]
        )
        # Sustained-volume windows replay too: the previous process's resolve
        # volume stays against the fresh limiter's budget (floodgate #26).
        # Restore once per pool lifetime. Replaying our own recently persisted
        # snapshot on a repeated initialize would count every resolve twice.
        # Share the task so concurrent initializers both wait before connecting.
        restore = getattr(self, "_resolve_limiter_restore_task", None)
        if restore is None:
            restore = self._resolve_limiter_restore_task = asyncio.create_task(
                self.restore_resolve_limiter_snapshot(self._db)
            )
        await asyncio.shield(restore)
        # The proactive gate, breaker and outgoing ceiling replay the same way,
        # once per pool lifetime (their merge does not de-duplicate stamps).
        flood_restore = getattr(self, "_flood_guard_restore_task", None)
        if flood_restore is None:
            flood_restore = self._flood_guard_restore_task = asyncio.create_task(
                self.restore_flood_guard_snapshot(self._db)
            )
        await asyncio.shield(flood_restore)
        if phones is not None:
            allowed_phones = {str(phone) for phone in phones if str(phone)}
            accounts = [acc for acc in accounts if acc.phone in allowed_phones]
        new_accounts = [acc for acc in accounts if acc.phone not in self.clients]
        self._connect_deferrals.clear()

        async def _connect_one(acc: Account) -> BackendClientLease | None:
            try:
                lease = await self._connect_account(acc)
                logger.info("Connected account: %s (primary=%s)", acc.phone, acc.is_primary)
                return lease
            except TelegramRateLimitedError as e:
                # A local-limit refusal before anything was sent — the gate
                # deferring the connect's first RPC, a guard's family pause
                # (#2138). A reason with a deadline, not a broken account:
                # keep it for the caller (a CLI whose whole pool comes back
                # empty names it instead of advising `account add`), log one
                # quiet line — no traceback chronicle for a transient state.
                self._connect_deferrals[acc.phone] = e
                logger.warning(
                    "Connect of %s deferred by the local flood guard: %s", mask_phone(acc.phone), e
                )
                return None
            except TelethonCliRequiredError as e:
                # telethon-cli is the one way to Telegram (#2285): its refusal is why
                # this account is not connected. Kept like a deferral, so the CLI
                # reports the reason instead of advising `account add` — this one has
                # no deadline to wait out. One line: the message is the whole reason.
                self._connect_deferrals[acc.phone] = e
                logger.error("Connect of %s refused: %s", mask_phone(acc.phone), e)
                return None
            except Exception as e:
                logger.error("Failed to connect %s: %s", acc.phone, e, exc_info=True)
                return None

        if new_accounts:
            tasks = {asyncio.create_task(_connect_one(acc)): acc for acc in new_accounts}
            done, pending = await asyncio.wait(tasks.keys(), timeout=self.init_timeout)
            for task in done:
                acc = tasks[task]
                lease = task.result()
                if lease is None:
                    continue
                await self._backend_router.release(lease)
            if pending:
                phones = []
                for task in pending:
                    acc = tasks[task]
                    phones.append(acc.phone)
                    logger.warning("Account %s init timed out — skipping", acc.phone)
                    task.cancel()
                await asyncio.wait(pending, timeout=3.0)
                for phone in phones:
                    if phone in self.clients:
                        try:
                            session = cast(TelegramTransportSession, self.clients[phone])
                            # close() is a no-op (disconnect_on_close=False), so
                            # disconnect the underlying Telethon client directly to
                            # cancel its background tasks (_send_loop, _recv_loop).
                            await asyncio.wait_for(
                                session.raw_client.disconnect(), timeout=3.0,
                            )
                        except Exception:
                            pass
                        del self.clients[phone]
        # Premium flags are a cached Telegram fact (#1749): verified live with a
        # cheap fetch_me for ALL connected accounts at every pool start — new
        # and previously connected — so a stale stored flag cannot survive it.
        if vars(self).get("_relay") is None:
            # The owner already verified the flags at its own start.
            await self._refresh_premium_flags(stored={acc.phone: acc.is_premium for acc in accounts})
        self._start_periodic_catch_up()

    async def _refresh_premium_flags(self, *, stored: dict[str, bool] | None = None) -> None:
        """Live ``is_premium`` refresh via fetch_me for every connected account (#1749).

        The stored flag is a cache of a Telegram fact; a gateway project's mirror
        takes it from the gateway, which runs this check on connect. Best-effort
        and parallel: a failed fetch keeps the previous value and logs a warning.
        """
        checks = [self._refresh_premium_flag(phone, stored.get(phone) if stored else None)
                  for phone in sorted(self.clients)]
        if checks:
            await asyncio.gather(*checks)

    async def _refresh_premium_flag(self, phone: str, stored_premium: bool | None) -> None:
        session = self._direct_session(phone)
        if session is None:
            return
        try:
            me = await asyncio.wait_for(session.fetch_me(), timeout=5.0)
            is_premium = bool(getattr(me, "premium", False))
            if stored_premium == is_premium:
                return
            await self._db.update_account_premium(phone, is_premium)
        except Exception as e:
            logger.warning("Failed to fetch premium status for %s: %s", phone, e, exc_info=True)

    async def get_available_client(
        self,
        *,
        exclude_phones: set[str] | frozenset[str] = frozenset(),
        prefer: str | None = None,
        allow_families: frozenset[str] = frozenset(),
        block_families: frozenset[str] | None = None,
    ) -> tuple[TelegramTransportSession, str] | None:
        """Get first available client not in flood wait. Returns (client, phone) or None.

        ``exclude_phones`` skips specific accounts — used by the collector to
        rotate a username resolve away from accounts already in resolve
        backoff (#790). ``prefer`` is tried first while it is free (#1877).
        A flood in one of ``allow_families`` does not skip an account (#1879);
        ``block_families`` narrows the ruler to those families only (#1889) and
        wins when both are given.
        """
        if getattr(self, "_disconnecting", False):
            return None
        for _ in range(max(1, len(self.clients))):
            candidates = self._connected_phones() - set(exclude_phones)
            if not candidates:
                return None
            lease = await self._lease_pool.acquire_available(
                candidates, prefer=prefer, allow_families=allow_families, block_families=block_families
            )
            if lease is None:
                return None
            result = await self._acquire_from_lease(lease)
            if result is not None:
                return result
        return None

    async def get_client_by_phone(
        self,
        phone: str,
        *,
        wait_for_flood: bool = False,
    ) -> tuple[TelegramTransportSession, str] | None:
        """Get a specific active connected client when it is not flood-waited.

        wait_for_flood=True sleeps out a transient (<=60s) flood-wait on the phone
        instead of returning None immediately — for write callers that pin a phone.
        A longer window is refused with ``TelegramRateLimitedError`` naming the
        time left (#2054): nothing was dispatched, and a bare None let every
        queue read "flooded for ten more minutes" as a final failure.
        """
        if getattr(self, "_disconnecting", False):
            return None
        lease = await self._acquire_phone_lease(phone, wait_for_flood=wait_for_flood)
        if lease is None:
            if wait_for_flood:
                await self._refuse_if_flood_waited(phone)
            return None
        return await self._acquire_from_lease(lease)

    async def get_native_client_by_phone(
        self,
        phone: str,
        *,
        wait_for_flood: bool = False,
    ) -> tuple[TelegramTransportSession, str] | None:
        """Get a specific flood-aware client for a stateful flow.

        The client is ephemeral — a second connection that is never the pooled session
        and is gone with its release. Its name predates #2285: like every client the
        pool owns, it is built through telethon-cli; there is no native backend.
        """
        if getattr(self, "_disconnecting", False):
            return None
        lease = await self._acquire_phone_lease(phone, wait_for_flood=wait_for_flood)
        if lease is None:
            if wait_for_flood:
                await self._refuse_if_flood_waited(phone)
            return None
        result = await self._acquire_from_lease(lease, force_native=True)
        if result is None:
            return None
        return result

    async def release_client(
        self,
        phone: str,
        *,
        session: TelegramTransportSession | None = None,
    ) -> None:
        """Mark client as no longer in active use.

        Ownership ends at this method: callers invoke it in ``finally`` after
        every successful pool acquisition. The active-lease pop and
        exclusive-marker release stay under ``ClientPool._lock``; do not move
        the nested lease-pool call outside that critical section.

        When ``session`` is supplied, release that exact lease rather than
        relying on stack order. This is required for abortable ephemeral
        operations: another caller may acquire a later lease for the same phone
        before this caller finishes.

        When the lease stack mixes an ephemeral lease
        (disconnect_on_release=True) and a direct-pool lease, prefer releasing the
        disconnect-on-release one so the ephemeral client/connection is torn down
        promptly instead of lingering until an unrelated caller releases (#838/8).
        """
        lease = None
        async with self._lock:
            stack = self._active_leases.get(phone)
            if stack:
                if session is None:
                    # Legacy callers release by phone and retain the historical
                    # LIFO behavior.
                    lease = stack.pop()
                else:
                    for index in range(len(stack) - 1, -1, -1):
                        if stack[index].session is session:
                            lease = stack.pop(index)
                            break
                    if lease is None:
                        logger.warning("Could not find exact lease for %s; leaving leases untouched", phone)
                        return
                if not stack:
                    self._active_leases.pop(phone, None)
            # Drop the exclusive _in_use marker in the SAME critical section that
            # pops the lease stack, holding ClientPool._lock across the nested
            # _lease_pool.release (which takes AccountLeasePool._lock). With both
            # locks held there is no window in which a concurrent acquirer — the
            # fallback in _acquire_phone_lease (ClientPool._lock) OR
            # AccountLeasePool.acquire_by_phone (AccountLeasePool._lock) — can
            # observe a stale exclusive marker, grab a shared lease, and then let
            # a later caller take exclusive once this discard completes: that
            # sequence puts shared+exclusive on one session concurrently (#1181).
            # Lock order ClientPool._lock -> AccountLeasePool._lock has no reverse
            # holder (AccountLeasePool never calls back into ClientPool), so the
            # nesting cannot deadlock.
            if not self._active_leases.get(phone):
                await self._lease_pool.release(phone)
        if lease is not None and lease.disconnect_on_release:
            await self._backend_router.release(lease)

    async def add_client(self, phone: str, session_string: str) -> None:
        """Register a new account as connected and validate its stored session."""
        self._session_overrides[phone] = session_string
        # Re-auth with a (possibly new) StringSession starts from an empty
        # in-memory entity cache, so any prior warm flag is stale (#1043).
        self.reset_dialogs_warm(phone)
        self.invalidate_dialogs_cache(phone)
        account = Account(phone=phone, session_string=session_string, is_active=True)
        lease = await self._connect_account(account)
        await self._backend_router.release(lease)

    async def reconnect_phone(self, phone: str) -> bool:
        """Attempt to reconnect a disconnected client. Returns True on success."""
        session = cast(TelegramTransportSession | None, self.clients.get(phone))
        if session is None:
            logger.warning(
                "Reconnect of %s: no client in the pool (removed or never connected)",
                mask_phone(phone),
            )
            return False
        try:
            client = session.raw_client
            if not client.is_connected():
                logger.info("Reconnecting client for %s", phone)
                _reset_stale_time_offset(phone, client)
                await client.connect()
                await self._catch_up_after_reconnect(phone, client)
            # NB: no warm-flag reset here. A reconnect reuses the *same*
            # session object, and the StringSession entity cache
            # (``session._entities``, the fallback that resolves numeric
            # PeerChannels) lives in that object and survives disconnect +
            # connect. Re-warming would be a needless round-trip and a
            # FloodWait risk (#1043). Long-lived drift is covered by the
            # warm-flag TTL instead.
            return client.is_connected()
        except Exception:
            logger.exception("Failed to reconnect client for %s", phone)
            return False

    async def force_reconnect_phone(self, phone: str) -> bool:
        """Disconnect and reconnect a client even when it looks connected.

        Needed for the MTProto security brick (#556): the transport stays
        formally connected while every incoming message is dropped, so
        :meth:`reconnect_phone`'s ``is_connected()`` guard never fires.
        """
        session = cast(TelegramTransportSession | None, self.clients.get(phone))
        if session is None:
            logger.warning(
                "Force reconnect of %s: no client in the pool (removed or never connected)",
                mask_phone(phone),
            )
            return False
        try:
            client = session.raw_client
            try:
                await asyncio.wait_for(
                    client.disconnect(), timeout=REMOVE_CLIENT_DISCONNECT_TIMEOUT_SEC
                )
            except asyncio.TimeoutError:
                logger.warning("Timeout disconnecting %s during force reconnect", mask_phone(phone))
            _reset_stale_time_offset(phone, client)
            await client.connect()
            # NB: no warm-flag reset here either. force_reconnect (the #556
            # MTProto-brick recovery) tears down and re-establishes the
            # transport on the *same* session object, so the StringSession
            # entity cache (``session._entities``) survives — numeric
            # PeerChannel resolves keep working without a re-warm (#1043).
            if not client.is_connected():
                logger.warning(
                    "Force reconnect of %s failed: transport did not come back "
                    "after connect()",
                    mask_phone(phone),
                )
                return False
            if not await client.is_user_authorized():
                logger.error("Force reconnect of %s: session no longer authorized", mask_phone(phone))
                return False
            await self._catch_up_after_reconnect(phone, client)
            return True
        except Exception:
            logger.exception("Force reconnect failed for %s", mask_phone(phone))
            return False

    async def _on_mtproto_security_brick(self, phone: str) -> None:
        """Watchdog callback: the client is dropping every incoming message."""
        logger.warning(
            "MTProto security errors detected on %s — forcing reconnect",
            mask_phone(phone),
        )
        ok = await self.force_reconnect_phone(phone)
        logger.warning(
            "MTProto watchdog reconnect of %s %s",
            mask_phone(phone),
            "succeeded" if ok else "FAILED",
        )

    def get_mtproto_watchdog_stats(self) -> dict[str, int]:
        """Reconnects the watchdog has triggered, keyed by phone."""
        return self._mtproto_watchdog.get_stats()

    async def remove_client(self, phone: str) -> None:
        await self.persist_session_entities(phone)  # its channel keys outlive the client (#1877)
        # getattr: test doubles build the pool via __new__ without __init__.
        watchdog = getattr(self, "_mtproto_watchdog", None)
        if watchdog is not None:
            watchdog.unregister_phone(phone)
        self._session_overrides.pop(phone, None)
        async with self._lock:
            leases = list(self._active_leases.pop(phone, []))
            client = self.clients.pop(phone, None)
            await self._lease_pool.release(phone)
        self.reset_dialogs_warm(phone)
        self.invalidate_dialogs_cache(phone)
        self.clear_premium_flood(phone)
        for lease in reversed(leases):
            if lease.disconnect_on_release:
                try:
                    await asyncio.wait_for(
                        self._backend_router.release(lease),
                        timeout=REMOVE_CLIENT_DISCONNECT_TIMEOUT_SEC,
                    )
                except asyncio.TimeoutError:
                    logger.warning("Timeout releasing live lease for %s", phone)
                except Exception:
                    logger.debug("Failed to release live lease for %s", phone, exc_info=True)
        if isinstance(client, TelegramTransportSession):
            try:
                await asyncio.wait_for(
                    client.raw_client.disconnect(),
                    timeout=REMOVE_CLIENT_DISCONNECT_TIMEOUT_SEC,
                )
            except asyncio.TimeoutError:
                logger.warning("Timeout disconnecting session for %s", phone)
            except Exception:
                logger.debug("Failed to disconnect session for %s", phone, exc_info=True)

    async def disconnect_all(self) -> None:
        self._disconnecting = True
        # Snapshot the resolve limiter before teardown: sustained volume spent
        # in this process stays against the budget across the restart
        # (floodgate #26). Best-effort; fires before clients disconnect so a
        # failing DB write cannot block the teardown path.
        await self.persist_resolve_limiter_snapshot()
        await self.persist_flood_guard_snapshot()
        await self.persist_session_entities()
        # Detach the watchdog handler from the global telethon.tgcf logger so
        # a torn-down pool is not kept alive by it (#817 review F1); a later
        # initialize() re-installs it. getattr: doubles built via __new__.
        watchdog = getattr(self, "_mtproto_watchdog", None)
        if watchdog is not None:
            watchdog.uninstall()
        # Cancel long-lived background tasks the pool spawned (warm_all_dialogs,
        # per-(phone,mode) dialog refresh) so they don't keep running — and
        # operating on a disconnected client — after teardown (audit #836/11).
        bg_tasks: list[asyncio.Task] = []
        warming = getattr(self, "_warming_task", None)
        if warming is not None and not warming.done() and warming is not asyncio.current_task():
            warming.cancel()
            bg_tasks.append(warming)
        refresh_tasks = getattr(self, "_dialog_refresh_tasks", None)
        if isinstance(refresh_tasks, dict):
            for task in list(refresh_tasks.values()):
                if not task.done():
                    task.cancel()
                    bg_tasks.append(task)
            refresh_tasks.clear()
        catch_up_task = getattr(self, "_catch_up_task", None)
        if (
            catch_up_task is not None
            and not catch_up_task.done()
            and catch_up_task is not asyncio.current_task()
        ):
            catch_up_task.cancel()
            bg_tasks.append(catch_up_task)
        if bg_tasks:
            await asyncio.gather(*bg_tasks, return_exceptions=True)
        had_clients = bool(self.clients)
        for phone in list(self.clients):
            try:
                await asyncio.wait_for(self.remove_client(phone), timeout=5.0)
            except asyncio.TimeoutError:
                logger.warning("Timeout disconnecting %s, forcing cleanup", phone)
                async with self._lock:
                    self.clients.pop(phone, None)
                    self._active_leases.pop(phone, None)
                    await self._lease_pool.release(phone)
                self.reset_dialogs_warm(phone)
            except Exception:
                logger.debug("Error disconnecting %s", phone, exc_info=True)
        relay = vars(self).get("_relay")
        if relay is not None:
            await relay.close()
        # Allow Telethon internal tasks (_send_loop, _recv_loop) to finish
        elif had_clients:
            await asyncio.sleep(0.25)

    async def _acquire_phone_lease(
        self, phone: str, *, wait_for_flood: bool = False
    ) -> AccountLease | None:
        """Acquire a phone atomically across lease-pool and pool fallback paths.

        No caller may reverse the lease-pool-lock then pool-lock order or
        inspect ``_in_use`` between the two phases.
        """
        if wait_for_flood:
            await self._await_transient_flood(phone)

        lease = await self._lease_pool.acquire_by_phone(phone, self._connected_phones())
        if lease is not None:
            return lease

        if phone not in self.clients:
            return None
        account = await self._get_account_for_phone(phone)
        if account is None:
            return None
        flood_until = normalize_utc(account.flood_wait_until)
        if flood_until and flood_until > datetime.now(timezone.utc):
            return None
        async with self._lock:
            if phone not in self._in_use:
                self._in_use.add(phone)
                return AccountLease(account=account, shared=False)
        return AccountLease(account=account, shared=True)

    async def _refuse_if_flood_waited(self, phone: str) -> None:
        """Refuse for a caller that asked to wait out a flood it cannot wait out.

        Same refusal type as the RPC gate and the gateway's own flood pre-check,
        so every "deferred before dispatch" handler covers it.
        """
        account = await self._get_account_for_phone(phone)
        deadline = normalize_utc(account.flood_wait_until) if account is not None else None
        now = datetime.now(timezone.utc)
        if deadline is None or deadline <= now:
            return
        remaining = (deadline - now).total_seconds()
        raise TelegramRateLimitedError(
            phone,
            "flood_wait",
            remaining,
            message=(
                f"account {phone} is flood-waited until {deadline.isoformat()}; "
                f"nothing was dispatched, retry in {remaining:.0f}s"
            ),
        )

    async def _acquire_from_lease(
        self,
        account_lease: AccountLease,
        *,
        force_native: bool = False,
        report_generic_flood: bool = True,
    ) -> tuple[TelegramTransportSession, str] | None:
        phone = account_lease.account.phone
        if getattr(self, "_disconnecting", False):
            if not account_lease.shared:
                async with self._lock:
                    await self._lease_pool.release(phone)
            return None
        # force_native (the name predates #2285 — there is no native backend) bypasses the
        # persistent pool session: callers need a separate, short-lived connection.
        direct_session = None if force_native else self._direct_session(phone)

        # Auto-reconnect: if the cached session's connection dropped (Stream closed),
        # attempt to reconnect before using it; fall back to a fresh client from the
        # backend (telethon-cli) on failure.
        if direct_session is not None and not direct_session.raw_client.is_connected():
            logger.warning("Client for %s disconnected, attempting auto-reconnect", phone)
            try:
                _reset_stale_time_offset(phone, direct_session.raw_client)
                await direct_session.raw_client.connect()
                await self._catch_up_after_reconnect(phone, direct_session.raw_client)
            except Exception:
                logger.exception("Auto-reconnect failed for %s, falling back to backend", phone)
                self.clients.pop(phone, None)
                direct_session = None

        lease: BackendClientLease | None = None
        installed_pooled_session = False
        try:
            if direct_session is not None:
                context_session = direct_session.with_flood_context(
                    phone=phone,
                    pool=self,
                    logger_=logger,
                    report_flood_wait=report_generic_flood,
                )
                lease = BackendClientLease(
                    phone=phone,
                    session=context_session,
                    backend_name="direct",
                    disconnect_on_release=False,
                )
            else:
                lease = await self._backend_router.acquire_client(
                    account_lease.account,
                    force_native=force_native,
                )
                lease.session = lease.session.with_flood_context(
                    phone=phone,
                    pool=self,
                    logger_=logger,
                    report_flood_wait=report_generic_flood,
                )
                if not force_native:
                    # Store persistent session for future direct reuse.
                    # force_native sessions are short-lived and must not replace the pool session.
                    #
                    # This branch installs a *fresh* backend client (the cached
                    # direct session was absent or its auto-reconnect failed
                    # above): a new session object with an empty in-memory entity
                    # cache. Drop the warm flag so the next numeric-PeerChannel
                    # collection re-warms instead of skipping against the empty
                    # cache (#1043) — same hazard as add_client's re-auth.
                    self.reset_dialogs_warm(phone)
                    await self.restore_session_entities(phone, lease.session.raw_client)
                    self.clients[phone] = TelegramTransportSession(
                        lease.session.raw_client,
                        disconnect_on_close=False,
                        phone=phone,
                        pool=self,
                        logger_=logger,
                    )
                    installed_pooled_session = True
                    lease.disconnect_on_release = False

            async with self._lock:
                if getattr(self, "_disconnecting", False):
                    raise RuntimeError("client pool is disconnecting")
                self._active_leases[phone].append(lease)
            return lease.session, phone
        except Exception as exc:
            logger.error("Failed to acquire client for %s: %s", phone, exc)
            if not account_lease.shared:
                async with self._lock:
                    await self._lease_pool.release(phone)
            if lease is not None and lease.disconnect_on_release:
                try:
                    await self._backend_router.release(lease)
                except Exception:
                    logger.debug("Failed to release broken lease for %s", phone, exc_info=True)
            elif lease is not None and installed_pooled_session:
                # The pool may begin teardown after installing a replacement
                # session but before the lease-stack append.  The persistent
                # flag is already false in this branch, so backend release
                # alone would leave the raw client and its tasks alive.
                try:
                    await lease.session.raw_client.disconnect()
                except Exception:
                    logger.debug("Failed to disconnect abandoned client for %s", phone, exc_info=True)
            elif lease is not None and direct_session is not None and getattr(self, "_disconnecting", False):
                # A direct session may finish reconnecting after teardown has
                # removed it from ``clients``.  It is a borrowed lease, so
                # backend release is a no-op; disconnect the raw client here.
                try:
                    await direct_session.raw_client.disconnect()
                except Exception:
                    logger.debug("Failed to disconnect reconnected client for %s", phone, exc_info=True)
            # Only evict the pooled session when a *pooled* acquisition failed:
            # either its direct session was reconnect-broken above (direct_session
            # set to None on line ~485) or a fresh non-force acquire raised. A
            # force_native acquire uses an ephemeral session and sets
            # direct_session=None unconditionally (line ~474) WITHOUT touching
            # self.clients, so popping here would evict a healthy pooled client
            # (and leak it, since it never gets disconnected) — #1242.
            # Ephemeral leases never own ``self.clients``;
            # preserve the pooled session on every force_native failure (#1385).
            if not force_native and direct_session is None:
                self.clients.pop(phone, None)
            return None

    async def _connect_account(self, account: Account) -> BackendClientLease:
        lease = await self._backend_router.acquire_client(account)
        lease.session = lease.session.with_flood_context(
            phone=account.phone,
            pool=self,
            logger_=logger,
        )
        # Its stored channel keys first: a collector may take the client the moment it is published (#1877).
        await self.restore_session_entities(account.phone, lease.session.raw_client)
        # Store persistent transport session so _direct_session() can reuse the connection
        self.clients[account.phone] = TelegramTransportSession(
            lease.session.raw_client,
            disconnect_on_close=False,
            phone=account.phone,
            pool=self,
            logger_=logger,
        )
        lease.disconnect_on_release = False
        return lease

    async def get_users_info(self, include_avatar: bool = True) -> list[TelegramUserInfo]:
        """Get info about all connected Telegram accounts.

        Direct sessions (self.clients) are borrowed refs with disconnect_on_close=False —
        they must NOT be released here; the pool owns their lifetime.
        Only the fallback lease (when no direct session is available) requires explicit release.

        Args:
            include_avatar: If True (default), download and encode profile photos as base64.
                           Set to False for CLI usage to skip unnecessary 15s I/O per account.
        """
        accounts = await load_live_usable_accounts(self._db, active_only=True)
        primary_phones = {a.phone for a in accounts if a.is_primary}
        result: list[TelegramUserInfo] = []

        for phone in sorted(self.clients):
            session = self._direct_session(phone)
            lease: BackendClientLease | None = None
            try:
                if session is None:
                    account = await self._get_account_for_phone(phone, active_only=False)
                    if account is None:
                        continue
                    lease = await self._backend_router.acquire_client(account)
                    session = lease.session

                me = await run_with_flood_wait(
                    session.fetch_me(),
                    operation="get_users_info_fetch_me",
                    phone=phone,
                    pool=self,
                    logger_=logger,
                    timeout=15.0,
                )
                avatar_base64 = None
                if include_avatar:
                    try:
                        buf = io.BytesIO()
                        downloaded = await run_with_flood_wait(
                            session.fetch_profile_photo("me", file=buf),
                            operation="get_users_info_fetch_profile_photo",
                            phone=phone,
                            pool=self,
                            logger_=logger,
                            timeout=15.0,
                        )
                        if downloaded:
                            buf.seek(0)
                            encoded = base64.b64encode(buf.read()).decode()
                            avatar_base64 = f"data:image/jpeg;base64,{encoded}"
                    except Exception:
                        logger.debug("Failed to download avatar for %s", phone)

                result.append(
                    TelegramUserInfo(
                        phone=phone,
                        first_name=me.first_name or "",
                        last_name=me.last_name or "",
                        username=me.username,
                        is_primary=phone in primary_phones,
                        is_premium=getattr(me, "premium", False) or False,
                        avatar_base64=avatar_base64,
                    )
                )
            except Exception as e:
                logger.error("Failed to get info for %s: %s", phone, e)
            finally:
                if lease is not None:
                    await self._backend_router.release(lease)

        result.sort(key=lambda u: (not u.is_primary, u.phone))
        return result
