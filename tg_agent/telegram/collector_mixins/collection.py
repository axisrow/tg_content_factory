"""Collector message collection and channel filtering helpers (#1137)."""

from __future__ import annotations

import asyncio
import logging
from collections import Counter
from collections.abc import Awaitable, Callable
from datetime import datetime, timedelta, timezone
from functools import partial
from inspect import isawaitable
from typing import TYPE_CHECKING, cast

from telethon.errors import (
    FloodWaitError,
    TypeNotFoundError,
    UsernameInvalidError,
    UsernameNotOccupiedError,
)
from telethon.tl.types import PeerChannel
from telethon_floodgate import (
    GLOBAL_RESOLVE_BACKOFF_THRESHOLD_SEC,
    HandledFloodWaitError,
    TelegramRateLimitedError,
    UsernameResolveFloodWaitDeferredError,
    UsernameResolveRateLimitedError,
    coerce_flood_wait_seconds,
    is_transient_flood_wait_seconds,
    run_with_flood_wait,
    sleep_for_flood_wait_seconds,
)

from tg_agent.database import DatabaseBusyError
from tg_agent.filters.criteria import (
    KEEP_TAG,
    LOW_SUBSCRIBER_RATIO_CHAT_THRESHOLD,
    LOW_SUBSCRIBER_RATIO_THRESHOLD,
    LOW_UNIQUENESS_THRESHOLD,
    PRECHECK_CROSS_DUPE_MIN_SAMPLE,
    PRECHECK_CROSS_DUPE_RATIO,
    PRECHECK_CROSS_DUPE_SAMPLE,
)
from tg_agent.models import Channel, Message
from tg_agent.settings_utils import parse_int_setting
from tg_agent.telegram.backends import adapt_transport_session
from tg_agent.telegram.block_state import blocked_read_note, blocked_read_until
from tg_agent.telegram.collector_message_parse import extract_forward_from_channel_id, get_media_type_for
from tg_agent.telegram.collector_resolve import (
    RESOLVE_USERNAME_OPERATION,
    ResolveOutcome,
    _peer_for_channel_type,
    _transient_miss,
    resolve_channel_entity,
)
from tg_agent.telegram.collector_types import (
    _ACQUIRE_RETRY,
    ROW_CURSOR_RUN,
    AllCollectionClientsFloodedError,
    ChannelCollectionTerminalError,
    CollectionPassState,
    CollectionPersistenceError,
    CollectionRun,
    CollectionStreamIdleError,
    NoActiveCollectionClientsError,
    _format_channel_log_name,
    unknown_tl_type_note,
)
from tg_agent.telegram.flood_scope import COLLECTION_ALLOWED_FAMILIES, LOOKUP_FAMILIES
from tg_agent.utils.datetime import normalize_utc
from tg_agent.utils.errors import error_text
from tg_agent.utils.safe_logging import mask_phone

if TYPE_CHECKING:
    from typing import Any, Protocol, TypeAlias

    from tg_agent.telegram.collector import Collector as _RuntimeCollector

    _RuntimeCollectorType: TypeAlias = type[_RuntimeCollector]

    class Collector(Protocol):
        def __getattribute__(self, name: str, /) -> Any: ...
        def __setattr__(self, name: str, value: Any, /) -> None: ...

logger = logging.getLogger("tg_agent.telegram.collector")

PERSISTED_ID_VERIFY_CHUNK_SIZE = 500
NOTIFICATION_BACKLOG_LOOKBACK_HOURS = 24.0


class SampleChannelError(RuntimeError):
    """A live `collect sample` read failed (#1927) — no client, flood wait,
    proactive rate limit, or an unresolvable peer. Distinct from an empty read
    (channel exists, zero messages), which stays ``[]`` so the CLI can keep
    "No messages found." a valid exit-0 answer."""


def _unwritten(
    state: CollectionPassState,
    stage: str,
    exc: BaseException | None = None,
    *,
    unsaved: int = 0,
    cursor: int | None = None,
) -> CollectionPersistenceError:
    """Keep the first write a pass could not make as its reason (#2149).

    What the pass stored before it is read off the state, so the reason says
    where the cursor sits. A later failure of the same pass stays in the log.
    Answers the reason kept — the first one, should a later write fail too.
    """
    if state.persistence_error is None:
        state.persistence_error = CollectionPersistenceError(
            stage=stage,
            unsaved=unsaved,
            collected=state.total_before + state.collected_count,
            cursor=cursor,
            cause=exc,
        )
    return state.persistence_error


def _pass_end(failure: Exception | None, state: CollectionPassState) -> str:
    """What the pass hands on instead of the check's error (#2172) — in the
    order ``_collect_channel`` raises its verdicts. A pass with no verdict
    says that and no more: it may be complete, read on, rotate after a flood
    wait or a schema drift, stop under a paused runtime or be cancelled — the
    pass goes on, and the queue's own lines say which."""
    if failure is not None:
        return f"it failed with {type(failure).__name__}: {error_text(failure)}"
    if state.persistence_error is not None:
        return f"it could not write what it read: {state.persistence_error}"
    if state.stream_idle_timeout:
        return "the stream went silent before the end of the history"
    return "it reports no failure"


class CollectionMixin:
    @property
    def delay_between_channels_sec(self: "Collector") -> int:
        return self._config.delay_between_channels_sec

    def collection_worker_count(self: "Collector") -> int:
        configured = int(getattr(self._config, "collection_worker_count", 0) or 0)
        connected = len(getattr(self._pool, "clients", {}) or {})
        if configured <= 0:
            return max(1, min(connected, 10)) if connected > 0 else 1
        if connected <= 0:
            return max(1, configured)
        return max(1, min(configured, connected))

    async def available_collection_slot_count(self: "Collector") -> int:
        counter = getattr(self._pool, "available_collection_client_count", None)
        if callable(counter):
            try:
                count = cast("Any", counter())
                if asyncio.iscoroutine(count):
                    count = await count
                return max(0, int(count))
            except Exception:
                logger.debug("Failed to read available collection client slots", exc_info=True)
        return self.collection_worker_count()

    async def available_collection_worker_count(self: "Collector") -> int:
        configured = int(getattr(self._config, "collection_worker_count", 0) or 0)
        connected = len(getattr(self._pool, "clients", {}) or {})
        available = await self.available_collection_slot_count()
        if available > 0:
            limit = configured if configured > 0 else 10
            return max(1, min(limit, available))
        if connected <= 0:
            return max(1, configured) if configured > 0 else 1
        return 1

    async def _load_min_subscribers_filter(self: "Collector") -> int:
        return parse_int_setting(
            await self._db.get_setting("min_subscribers_filter"),
            setting_name="min_subscribers_filter",
            default=0,
            logger=logger,
        )

    async def _is_auto_delete_enabled(self: "Collector") -> bool:
        """Check if auto_delete_on_collect is enabled (cached per collection run)."""
        cached = getattr(self, "_auto_delete_cached", None)
        if cached is not None:
            return cached
        setting = await self._db.get_setting("auto_delete_on_collect")
        result = setting == "1"
        self._auto_delete_cached = result
        return result

    async def _handle_meta_change_review(
        self: "Collector",
        channel: Channel,
        new_username: str | None,
        new_title: str | None,
        *,
        log_prefix: str,
    ) -> bool:
        """Apply meta-change detection: update channel meta, merge filter
        flags, create a pending rename event for user review.

        Returns True if a meta change was detected (caller should stop
        further processing for this channel in the collect path). Returns
        False if nothing changed.

        Does NOT call _maybe_auto_delete: messages are preserved until
        the user explicitly resolves the rename event on /channels/renames.
        """
        meta_flags: list[str] = []
        if new_username != channel.username:
            meta_flags.append("username_changed")
        if new_title != channel.title:
            meta_flags.append("title_changed")
        if not meta_flags:
            # A repaired legacy row can still have a NULL username even after
            # Telegram successfully resolved it as private. Record that the
            # current metadata is trustworthy so the provenance backfill can
            # process it on the next startup.
            if channel.username_state == "unknown":
                await self._db.update_channel_meta(
                    channel.channel_id, username=new_username, title=new_title
                )
            return False

        logger.warning(
            "%s: channel %d meta changed (%s → %s / %s → %s), "
            "marking filtered %s — awaiting user decision",
            log_prefix,
            channel.channel_id,
            channel.username,
            new_username,
            channel.title,
            new_title,
            meta_flags,
        )
        existing_flags = {
            f.strip()
            for f in (channel.filter_flags or "").split(",")
            if f.strip()
        }
        # Order: 1) create event (idempotent), 2) mark filtered,
        # 3) update meta LAST.  A crash before step 3 means the next
        # run re-detects the same diff — create_rename_event is
        # idempotent so no duplicate is created.
        await self._db.create_rename_event(
            channel_id=channel.channel_id,
            old_title=channel.title,
            new_title=new_title,
            old_username=channel.username,
            new_username=new_username,
        )
        await self._db.set_channels_filtered_bulk(
            [(channel.channel_id, ",".join(sorted(existing_flags | set(meta_flags))))]
        )
        await self._db.update_channel_meta(
            channel.channel_id, username=new_username, title=new_title
        )
        return True

    async def _maybe_auto_delete(self: "Collector", channel_id: int) -> bool:
        """Purge messages from filtered channel if auto_delete_on_collect is enabled."""
        if not await self._is_auto_delete_enabled():
            return False
        channel_lookup = self._db.get_channel_by_channel_id(channel_id)
        channel = await channel_lookup if isawaitable(channel_lookup) else channel_lookup
        if not isinstance(channel, Channel):
            channel = None
        # Provenance (#1316): a human decision wins regardless of how it was
        # recorded. The "manual" flag covers the operator sticky flag, but the
        # private-channel provenance backfill (#1410) marks channels
        # filtered_origin='human' without touching filter_flags — check the
        # origin column itself so their messages are never auto-purged.
        if channel and (
            channel.filtered_origin == "human"
            or "manual" in {
                flag.strip() for flag in (channel.filter_flags or "").split(",") if flag.strip()
            }
        ):
            logger.info("Skipping auto-purge for human-provenance channel %d", channel_id)
            return False
        try:
            deleted = await self._db.delete_messages_for_channel(channel_id)
            logger.info(
                "Auto-purged %d messages from filtered channel %d during collection",
                deleted,
                channel_id,
            )
            return True
        except Exception:
            logger.exception("Failed to auto-purge channel %d", channel_id)
            return False

    async def _stop_if_channel_filtered(self: "Collector", channel_id: int) -> bool:
        """Stop a collection pass when a concurrent human filter is now active."""
        current = await self._db.get_channel_by_channel_id(channel_id)
        if current is not None and current.is_filtered:
            logger.info(
                "Pre-filter: channel %d was filtered during collection setup, skipping",
                channel_id,
            )
            return True
        return False

    async def _resolve_channel_input_entity(
        self: "Collector",
        session,
        *,
        channel_id: int,
        username: str,
        phone: str,
        cache_only: bool = False,
    ) -> tuple[object, str]:
        """The channel's InputPeer and where its key came from (#1877):
        ``cache:id``, ``cache:username`` or ``live``."""
        try:
            return await session.resolve_cached_input_entity(PeerChannel(channel_id)), "cache:id"
        except (AttributeError, ValueError, TypeError):
            pass

        try:
            cached = await session.resolve_cached_input_entity(username)
        except (AttributeError, ValueError, TypeError):
            cached = None
        if cached is not None and getattr(cached, "channel_id", None) == channel_id:
            return cached, "cache:username"

        if cache_only:
            # Resolve backoff on this account (#552/#790): the cache missed and
            # we must not hit the live API on this phone. The caller decides
            # whether to rotate to another account or defer the channel.
            raise UsernameResolveRateLimitedError(
                phone, self._get_resolve_username_backoff_remaining_sec(phone)
            )

        raw_client = None
        if isinstance(getattr(type(session), "raw_client", None), property):
            raw_client = session.raw_client
        live_input_resolver = getattr(raw_client, "get_input_entity", None)
        def _session_resolver(name: str):
            if getattr(type(session), name, None) is not None:
                return getattr(session, name)
            return vars(session).get(name)

        if live_input_resolver is None:
            live_input_resolver = _session_resolver("get_input_entity")
        if live_input_resolver is None:
            live_input_resolver = _session_resolver("resolve_input_entity")
        if live_input_resolver is None:
            live_input_resolver = session.get_entity

        # Only the live API fallback is rate-limited (#551) — the cached
        # resolves above are free and must stay free. The shared pool guard
        # enforces the per-account budget and the global FloodWait backoff, so
        # a burned window defers the channel instead of firing the call that
        # would trigger a multi-hour flood wait.
        entity = await self._pool.run_live_username_resolve(
            lambda: live_input_resolver(username),
            phone=phone,
            username=username,
            operation=RESOLVE_USERNAME_OPERATION,
            logger_=logger,
            timeout=30.0,
            channel_id=channel_id,
        )
        return entity, "live"

    async def collect_single_channel(
        self: "Collector",
        channel: Channel,
        *,
        full: bool = False,
        progress_callback: Callable[[int], Awaitable[None]] | None = None,
        force: bool = False,
        cancel_event: asyncio.Event | None = None,
        archive_until: datetime | None = None,
        resume_from: int | None = None,
    ) -> int:
        """Collect messages from a single channel. If full=True, reset last_collected_id to 0.

        This is the canonical entry point for is_filtered checks in the
        collection path.  Other callers (CollectionQueue, CLI, web routes)
        may also guard against filtered channels earlier for better UX,
        but this check is the authoritative gate.

        A pass the stream idle timeout cuts short does not return a count: it
        raises :class:`CollectionStreamIdleError` once everything it read is
        saved (#2015). A pass that could not write what it read raises
        :class:`CollectionPersistenceError` (#2149). A stream that ended at
        a failed flush reads on once its batch is stored (#2160). A
        cancelled or stopping run returns as before.

        A pass that notifies for nothing and reports to no task moves the
        channel's cursor with every batch it stores (#2171): a process killed
        mid-pass leaves it where the next run of the channel reads on, and only
        what was not flushed is read again.

        What was posted before the channel's initial collection began is the
        channel's archive, and no pass notifies for it — whoever runs that
        pass (#2164). A pass that starts with an empty cursor begins the
        collection and writes the moment on the channel before it reads — a
        ``full`` one too: on a channel never collected before, ``full`` is
        that collection. Every later pass, of this task or of another, reads
        the archive silently and stops at the first post dated at or after the
        mark, which is left to the next regular collection.

        ``archive_until`` is the mark of a ``full`` task (#2130): what the task
        reads is archive, and no pass of it notifies. The task reads up to its
        mark — the channel's boundary is not where a ``full`` task stops — and
        a collection that begins under such a mark begins at it, not at the
        moment of the pass.

        A ``full`` read cut short after it saved goes on from what it stored,
        never from the row's cursor — that only moves forward, and on a channel
        collected before it sits above the read (#2055). The place goes to the
        task on the exception the run ends with, and ``resume_from`` is that
        place on the task's next pass: the read starts after it instead of at
        the bottom, where a new one starts.
        """
        if channel.is_filtered and not force:
            logger.info(
                "Skipping collection for channel %d: channel is filtered",
                channel.channel_id,
            )
            return 0
        if self._should_clear_collection_cancel_on_start(cancel_event):
            self._cancel_event.clear()
        self._auto_delete_cached = None
        self._active_collection_count = int(getattr(self, "_active_collection_count", 0) or 0) + 1
        try:
            if channel.last_collected_id == 0 and channel.archive_until is None:
                # The channel begins its initial collection — a ``full`` run on
                # a channel never collected before is that collection too.
                channel = await self._begin_channel_archive(channel, began=archive_until)
            run = ROW_CURSOR_RUN
            if full or resume_from is not None:
                # The read collects through a copy with no cursor and no
                # boundary; one continued from a saved place starts there.
                channel = Channel(
                    **{**channel.model_dump(), "last_collected_id": resume_from or 0, "archive_until": None}
                )
                run = CollectionRun(own_place=True)
            min_subs = await self._load_min_subscribers_filter()
            try:
                return await self._collect_channel(
                    channel,
                    progress_callback=progress_callback,
                    force=force,
                    min_subs=min_subs,
                    cancel_event=cancel_event,
                    archive_until=archive_until,
                    run=run,
                )
            except Exception as exc:
                run.report(exc)
                raise
        finally:
            self._active_collection_count = max(0, self._active_collection_count - 1)

    async def _begin_channel_archive(
        self: "Collector", channel: Channel, *, began: datetime | None = None
    ) -> Channel:
        """The channel begins its initial collection (#2164): the moment is the
        boundary of its archive from now on.

        Written before anything is read, so a worker that stops inside the
        pass leaves it where the next pass finds it. ``began`` is the mark of a
        task that began this collection before the channel had a boundary
        (#2158): the boundary is that moment, not this one, so a post published
        while the task waited is not archive.
        """
        began = began or datetime.now(timezone.utc)
        await self._db.repos.channels.set_channel_archive_until(channel.channel_id, began)
        return channel.model_copy(update={"archive_until": began})

    async def collect_all_channels(self: "Collector") -> dict:
        """Collect messages from all active channels. Returns stats."""
        async with self._lock:
            self._cancel_event.clear()
            self._auto_delete_cached = None
            self._active_collection_count += 1
            stats: Counter[str] = Counter({"channels": 0, "messages": 0, "errors": 0})

            try:
                channels = await self._db.get_channels(active_only=True, include_filtered=False)
                if not channels:
                    logger.info("No active unfiltered channels to collect")
                    return dict(stats)
                logger.info("Found %d active unfiltered channels to collect", len(channels))

                min_subs = await self._load_min_subscribers_filter()

                for channel in channels:
                    if self._cancel_event.is_set():
                        logger.info("Collection cancelled")
                        break
                    try:
                        collected = await self._collect_channel(channel, min_subs=min_subs)
                        stats["channels"] += 1
                        stats["messages"] += collected
                        await asyncio.sleep(self._config.delay_between_channels_sec)
                    except (AllCollectionClientsFloodedError, NoActiveCollectionClientsError) as e:
                        logger.error("Stopping collection: %s", e)
                        stats["errors"] += 1
                        break
                    except UsernameResolveFloodWaitDeferredError as e:
                        logger.warning(
                            "Channel %s deferred until %s (resolve flood backoff active); "
                            "continuing run cache-only",
                            channel.channel_id,
                            e.next_available_at.isoformat(),
                        )
                        stats["deferred"] += 1
                        continue
                    except UsernameResolveRateLimitedError as e:
                        logger.warning(
                            "Channel %s deferred until %s: resolve_username rate-limited on %s",
                            channel.channel_id,
                            e.run_after_with_buffer().isoformat(),
                            e.phone,
                        )
                        stats["deferred"] += 1
                        continue
                    except ChannelCollectionTerminalError as verdict:
                        # A verdict about the channel, not a failed pass: the
                        # resolver read nothing and left the row to the operator.
                        logger.warning("Channel %s skipped: %s", channel.channel_id, verdict)
                    except Exception as e:
                        tl_note = unknown_tl_type_note(e)
                        if tl_note:
                            logger.warning(
                                "Skipping channel %s: Telegram schema is newer than Telethon — %s",
                                channel.channel_id,
                                tl_note,
                            )
                        else:
                            logger.error("Error collecting channel %s: %s", channel.channel_id, e)
                        stats["errors"] += 1
            finally:
                self._active_collection_count = max(0, self._active_collection_count - 1)

        logger.info(
            "Collection done: %d channels, %d messages, %d errors",
            stats["channels"],
            stats["messages"],
            stats["errors"],
        )
        return dict(stats)

    @staticmethod
    def _get_media_type(msg) -> str | None:
        """Determine media type from a Telethon message."""
        return get_media_type_for(msg)

    async def _acquire_collection_client(self: "Collector", channel: Channel, attempted_resolve_phones: set[str]):
        """Pick a client for `channel`, adapt its session, and decide cache-only
        resolve mode. No dialog-list read here (#2000): the session store answers
        a known peer offline, and a real miss goes through resolve_entity_with_warm.

        Returns ``(session, phone, resolve_cache_only)`` on success — the caller
        owns the release boundary (``_finalize_collection_pass``) — or
        ``_ACQUIRE_RETRY`` to tell the collection loop to retry (transient flood
        wait). Raises the collection-unavailability error when no client can be
        used.
        """
        channel_id = channel.channel_id
        # An account flooded on username lookups only still collects (#1879):
        # cache-only below keeps it from sending a lookup.
        allowed = COLLECTION_ALLOWED_FAMILIES

        # For private groups (no username):
        #   1. preferred_phone from DB (persists across restarts)
        #   2. in-memory map built by warm_all_dialogs()
        #   3. if warming is still in progress — wait, then re-check map
        #   4. fall back to any available phone (new channel, no info yet)
        if not channel.username:
            preferred = channel.preferred_phone or self._pool.get_phone_for_channel(
                channel_id
            )
            if not preferred and self._pool.is_warming():
                await self._pool.wait_for_warm(timeout=30.0)
                preferred = self._pool.get_phone_for_channel(channel_id)
            if preferred:
                result = await self._pool.get_client_by_phone(preferred)
                if result is None:
                    # The preferred phone alone is unavailable (flood-waited,
                    # in-use, or gone) — rotate to any other available account
                    # rather than treating this as a global "no clients" outage.
                    # Raising here would surface NoActiveCollectionClientsError,
                    # which drains the entire in-memory collection queue in
                    # collection_queue.py — one busy preferred phone must not
                    # wipe every other channel's pending task (#1245).
                    result = await self._pool.get_available_client(allow_families=allowed)
            else:
                result = await self._pool.get_available_client(allow_families=allowed)
        elif attempted_resolve_phones:
            # A retry after a failed lookup must land on an account that can
            # look up (#1879): the lookup's own families and account-wide
            # floods block. An unrelated read family does not refuse a lookup
            # (#1889), so it must not veto the pick — the ruler
            # lookup_capable_phone_count already applies.
            result = await self._pool.get_available_client(
                exclude_phones=set(attempted_resolve_phones),
                block_families=LOOKUP_FAMILIES,
            )
        else:
            # Any account can read a username channel. A deliberately set
            # preferred_phone (origin 'human') goes first while it is free and
            # unflooded; an auto-discovered one (#1327 self-heal, warm sweep)
            # does not pin the pick (#2003) — with several clean accounts a
            # long queue must spread across them instead of concentrating on
            # one workhorse until Telegram floods it, and the lease pool's
            # round robin does exactly that when no preference is passed.
            # (Post-#1829 the session store answers a known peer on any
            # account, so an auto pin no longer saves a lookup.)
            prefer = (
                channel.preferred_phone
                if channel.preferred_phone_origin == "human"
                else None
            )
            result = await self._pool.get_available_client(
                prefer=prefer,
                allow_families=allowed,
            )

        if result is None:
            # Judged by the rule the pick used: the retry pick reports by the
            # same lookup ruler (#1889), so "no pick" cannot meet an "available"
            # report — that mismatch is what looped the queue (#1879).
            availability = await self.get_collection_availability(
                block_families=LOOKUP_FAMILIES if attempted_resolve_phones else None
            )
            if await self._wait_for_transient_collection_flood(availability):
                return _ACQUIRE_RETRY
            await self._raise_collection_unavailability(availability)
            raise AssertionError("unreachable: _raise_collection_unavailability always raises")

        session, phone = result
        self._reset_collection_unavailability_log()
        session = adapt_transport_session(session, disconnect_on_close=False, phone=phone, pool=self._pool)

        # Per-account resolve backoff (#552/#790) or a Telegram flood on lookups
        # (#1879): the channel runs in cache-only mode on this phone — a cached
        # InputPeer still collects for free, a cache miss rotates to another
        # account or defers the channel (handled at the resolve call site).
        resolve_cache_only = False
        if channel.username:
            backoff_remaining_sec = self._get_resolve_username_backoff_remaining_sec(
                phone
            )
            if backoff_remaining_sec > 0 or await self._lookup_flooded(phone):
                resolve_cache_only = True
                # DEBUG (#1877): most channels collect from a cached key; the
                # ones that cannot are logged where they rotate or defer.
                logger.debug(
                    "Channel %d (%s): %s backoff active on %s for %ss — "
                    "cache-only resolve",
                    channel_id,
                    channel.username,
                    RESOLVE_USERNAME_OPERATION,
                    mask_phone(phone),
                    backoff_remaining_sec,
                )
        return session, phone, resolve_cache_only

    async def _handle_post_collection_flood(
        self: "Collector",
        channel: Channel,
        phone: str,
        flood_wait_sec: int,
        flood_wait_operation: str | None,
        attempted_resolve_phones: set[str],
        total_collected: int,
        collected_count: int,
        run: CollectionRun = ROW_CURSOR_RUN,
    ) -> tuple[str, int, Channel]:
        """Decide what to do after a collection pass ended on a FloodWait.

        Returns ``(kind, total_collected, channel)`` where kind is:
          * ``"continue"`` — retry the collection loop with the returned
            (possibly advanced) total_collected and (possibly re-read) channel;
            a run that keeps its own place continues at the place the cut pass
            stored (``run.resume``), not at the re-read row's cursor (#2055);
          * ``"return"`` — stop; caller returns ``total_collected + collected_count``.
        Raises ``UsernameResolveFloodWaitDeferredError`` when a long resolve flood
        must defer the channel and no free account can take it.
        """
        channel_id = channel.channel_id
        if flood_wait_operation == RESOLVE_USERNAME_OPERATION:
            if is_transient_flood_wait_seconds(flood_wait_sec):
                await sleep_for_flood_wait_seconds(
                    flood_wait_sec,
                    operation=RESOLVE_USERNAME_OPERATION,
                    phone=phone,
                    logger_=logger,
                )
                return ("continue", total_collected, channel)
            # Only a *long* resolve flood freezes live resolves — and
            # only for the flooded account (#552/#790). A medium resolve
            # flood skips just this channel so one blip does not stall
            # the whole pool.
            if flood_wait_sec <= GLOBAL_RESOLVE_BACKOFF_THRESHOLD_SEC:
                logger.warning(
                    "%s short FloodWait %ss on %s; skipping channel %d "
                    "(no backoff)",
                    RESOLVE_USERNAME_OPERATION,
                    flood_wait_sec,
                    phone,
                    channel_id,
                )
                return ("return", total_collected, channel)
            # The pool already recorded this long flood for the phone
            # inside run_live_username_resolve (>300s threshold); read
            # back the active deadline rather than re-setting a second
            # window (#785).
            next_available_at = self._pool.get_resolve_username_backoff_until(phone)
            if next_available_at is None and flood_wait_sec > GLOBAL_RESOLVE_BACKOFF_THRESHOLD_SEC:
                next_available_at = self._pool.set_resolve_username_backoff(
                    flood_wait_sec, phone=phone
                )
                persist_backoff = getattr(self._pool, "persist_resolve_username_backoff", None)
                if callable(persist_backoff):
                    maybe_awaitable = persist_backoff()
                    if isawaitable(maybe_awaitable):
                        await maybe_awaitable
                logger.warning(
                    "%s: defensive backoff set to %s on %s (was None, flood_wait_sec=%d)",
                    RESOLVE_USERNAME_OPERATION,
                    next_available_at.isoformat(),
                    mask_phone(phone),
                    flood_wait_sec,
                )
            if next_available_at is None:
                next_available_at = datetime.now(timezone.utc) + timedelta(
                    seconds=flood_wait_sec
                )
            # Rotate the channel to a free account within the same pass
            # when one exists; defer only when every account is in
            # backoff (#790).
            attempted_resolve_phones.add(phone)
            if await self._can_rotate_resolve(attempted_resolve_phones):
                logger.warning(
                    "%s got FloodWait %ss on %s; backoff on that account "
                    "until %s — rotating channel %d to another account",
                    RESOLVE_USERNAME_OPERATION,
                    flood_wait_sec,
                    mask_phone(phone),
                    next_available_at.isoformat(),
                    channel_id,
                )
                return ("continue", total_collected + collected_count, channel)
            capable_at = await self._next_resolve_capable_at()
            if capable_at is not None:
                next_available_at = capable_at
            logger.warning(
                "%s got FloodWait %ss on %s; pausing username resolves on "
                "that account until %s (no free account to rotate to)",
                RESOLVE_USERNAME_OPERATION,
                flood_wait_sec,
                mask_phone(phone),
                next_available_at.isoformat(),
            )
            if self._notifier:
                await self._notifier.notify(
                    f"FloodWait {flood_wait_sec}s on {phone}, "
                    f"channel {channel_id} — pausing username resolves on "
                    f"this account until {next_available_at.isoformat()}"
                )
            # wait_seconds must describe the same deadline as
            # next_available_at (the aggregate min across accounts may
            # be earlier than this phone's own flood) — callers and the
            # stats path surface both, so they cannot diverge.
            defer_wait_sec = max(
                0,
                int(
                    (
                        next_available_at - datetime.now(timezone.utc)
                    ).total_seconds()
                ),
            )
            raise UsernameResolveFloodWaitDeferredError(
                wait_seconds=defer_wait_sec,
                next_available_at=next_available_at,
            )

        if self._notifier and flood_wait_sec > self._config.max_flood_wait_sec:
            await self._notifier.notify(
                f"FloodWait {flood_wait_sec}s on {phone}, "
                f"channel {channel_id} — rotating to another account"
            )
        # Re-read channel from DB to get updated last_collected_id.
        # Use get_channel_by_pk (no filtering) — collection
        # already started, so we must finish even if the
        # channel was filtered in the meantime.
        updated = None
        if channel.id is not None:
            updated = await self._db.get_channel_by_pk(channel.id)
        if updated:
            return ("continue", total_collected + collected_count, run.resume(updated))
        return ("return", total_collected, channel)

    async def _verify_persisted_ids(self: "Collector", channel_id: int, expected_ids: set[int]) -> set[int]:
        """Return which of ``expected_ids`` are actually present in ``messages``.

        Queried in ``PERSISTED_ID_VERIFY_CHUNK_SIZE``-sized ``IN (...)`` chunks to
        keep the SQL parameter count bounded. Extracted from ``_flush_batch``
        (#1045) so the flush path's control flow stays readable; behavior is
        unchanged.
        """
        persisted_ids: set[int] = set()
        expected_id_list = list(expected_ids)
        for start in range(0, len(expected_id_list), PERSISTED_ID_VERIFY_CHUNK_SIZE):
            chunk = expected_id_list[start : start + PERSISTED_ID_VERIFY_CHUNK_SIZE]
            placeholders = ",".join("?" for _ in chunk)
            cur = await self._db.execute(
                f"SELECT message_id FROM messages WHERE channel_id = ? "
                f"AND message_id IN ({placeholders})",
                (channel_id, *chunk),
            )
            rows = await cur.fetchall()
            persisted_ids.update(row["message_id"] for row in rows)
        return persisted_ids

    async def _flush_collection_batch(
        self: "Collector", state: CollectionPassState, batch: list[Message]
    ) -> bool:
        """Persist and verify one batch before recording any progress.

        ``False`` ends the stream. With ``state.persistence_error`` set, a write
        failed and the pass reports it (#2149): the batch is not stored whole,
        or — the batch emptied — stored, only its progress not written. Without
        one, the run is stopping under a paused runtime and returns as before;
        that batch is emptied too, being stored and counted (#2161). A batch
        nothing of which is looked at again after the pass moves the channel's
        cursor at once (#2171).
        """
        if not batch:
            return True

        expected_ids = {message.message_id for message in batch}
        try:
            await self._db.insert_messages_batch(batch)
        except DatabaseBusyError as exc:
            # Transient lock — the batch is not stored whole, so the stream
            # ends with the reason kept (#2149); last_collected_id is
            # untouched, and the leftover flush gives the batch one more
            # attempt when the stream ends.
            logger.warning(
                "Channel %d (%s): DB busy during flush; the batch is retried when the stream ends",
                state.channel_id,
                state.channel_log_name,
            )
            _unwritten(state, "messages", exc, unsaved=len(batch))
            return False
        except Exception as exc:
            # Any other write failure is the same unwritten batch (#2149): the
            # reason names it, the cursor stays, and the pass verdict is not a
            # success. A cached-only batch whose tag clear rolled back must
            # not read as stored — its rows exist (a live search cached them),
            # so the ID verification alone would pass while `--purge-cache`
            # could still delete the posts the cursor then covered (#2415
            # review).
            logger.warning(
                "Channel %d (%s): the batch write failed (%s); the batch is retried when the stream ends",
                state.channel_id,
                state.channel_log_name,
                exc,
            )
            _unwritten(state, "messages", exc, unsaved=len(batch))
            return False
        persisted_ids = await self._verify_persisted_ids(state.channel_id, expected_ids)
        missing_ids = expected_ids - persisted_ids
        if missing_ids:
            logger.error(
                "Failed to persist %d/%d messages for channel %d (%s); "
                "last persisted id remains %d",
                len(missing_ids),
                len(expected_ids),
                state.channel_id,
                state.channel_log_name,
                state.persisted_max_msg_id,
            )
            _unwritten(state, "messages", unsaved=len(missing_ids))
            return False

        state.persisted_max_msg_id = max(state.persisted_max_msg_id, max(expected_ids))
        state.collected_count += len(batch)
        if not state.saw_topic_message and any(m.topic_id is not None for m in batch):
            state.saw_topic_message = True
        # Only retain objects when they are needed downstream (notifications).
        # A pass reading the channel's archive notifies for none of it (#2164).
        if state.should_notify and state.stream_outcome.archive != "archive":
            state.notification_messages.extend(batch)
        elif state.progress_callback is None:
            # A one-shot pass that notifies for nothing (#2171): nothing depends on
            # this batch being read again, so the channel's cursor follows it at
            # once — a process killed mid-pass leaves it where the next one
            # continues. A task's pass keeps the cursor for the end of the pass:
            # the count of a worker that died is started over because its next
            # pass reads the batches again (#2017).
            await self._checkpoint_cursor(state)
        logger.info(
            "Channel %d (%s): persisted %d messages, total %d, account=%s",
            state.channel_id,
            state.channel_log_name,
            len(batch),
            state.collected_count,
            mask_phone(state.phone),
        )
        if state.progress_callback:
            try:
                await state.progress_callback(state.total_before + state.collected_count)
            except Exception as exc:
                # The batch is stored and counted: flushing it again would
                # count it twice, so the stream ends here with nothing left.
                batch.clear()
                logger.error(
                    "Channel %d (%s): %d messages stored, but the task's progress "
                    "was not written: %s",
                    state.channel_id,
                    state.channel_log_name,
                    state.collected_count,
                    exc,
                )
                _unwritten(state, "progress", exc)
                return False
        if not await self._wait_if_live_runtime_paused(stop_event=state.cancel_event):
            # The batch is stored and counted: the stream ends here, and the
            # leftover flush must not count it a second time (#2161).
            batch.clear()
            return False
        return True

    async def _checkpoint_cursor(self: "Collector", state: CollectionPassState) -> None:
        """Move the channel's cursor to what the pass stored so far (#2171).

        Written for a channel that still exists, like the pass's own write. A
        checkpoint the database refuses is not the pass's failure: the write at
        the end of the pass is (#2149), and until then the cursor simply sits
        lower.
        """
        try:
            if await self._channel_still_exists(state.channel_id):
                await self._db.update_channel_last_id(state.channel_id, state.persisted_max_msg_id)
        except Exception:
            logger.debug(
                "Channel %d (%s): cursor checkpoint at %d not written",
                state.channel_id,
                state.channel_log_name,
                state.persisted_max_msg_id,
            )

    async def _notify_collection_pass(
        self: "Collector", state: CollectionPassState, channel_username: str | None, *,
        failure: Exception | None,
    ) -> None:
        """Check persisted notifications after finalization; translate on every pass.

        The check is a best effort (#2172). It runs before the pass hands on
        its verdict, so a failure of its own — the rules could not be read —
        is logged with what ended the pass and never raised in its place: the
        queue reads the pass's own verdict. What it did not check waits for
        the 24-hour rescan. ``failure`` is the exception that ended the pass.

        A quiet pass runs the check too (#2025): with no new posts it carries
        no matches of its own, but the rescan over this channel is what
        retries a send an earlier pass's Bot API refused — on a quiet channel
        nothing else ever would.
        """
        await self._maybe_enqueue_auto_translate()
        if not state.should_notify:
            return
        for message in state.notification_messages:
            message.channel_username = channel_username
        try:
            await self._check_notification_queries(
                state.notification_messages, backlog_channel_ids=[state.channel_id]
            )
        except Exception as exc:
            logger.error(
                "Channel %d (%s): the notification check failed: %s. The pass's own outcome stands: %s. "
                "The matches of its %d message(s) wait for the 24-hour rescan",
                state.channel_id,
                state.channel_log_name,
                error_text(exc),
                _pass_end(failure, state),
                len(state.notification_messages),
                exc_info=True,
            )
        state.notification_messages = []

    async def _finalize_collection_pass(
        self: "Collector", *, state: CollectionPassState,
        flush_batch: Callable[[list[Message]], Awaitable[bool]], session,
    ) -> bool:
        """Flush the tail, advance the verified cursor and release the client.

        Read state after the flush, so a final partial batch contributes its
        cursor. Each cleanup operation retains its independent error handling,
        and a write that fails is kept as the pass's reason (#2149) — the first
        one; the rest stay in the log.
        """
        state.stop_due_to_persistence_error = state.stream_outcome.stop_due_to_persistence_error
        # Flush remaining messages — each operation is protected independently so
        # a failure in one doesn't prevent the other from executing.
        try:
            if state.messages_batch:
                if not await self._channel_still_exists(state.channel_id):
                    state.messages_batch = []
                else:
                    # The batch the stream could not flush gets one more
                    # attempt here: its outcome is the pass's.
                    state.persistence_error = None
                    state.stop_due_to_persistence_error = not await flush_batch(state.messages_batch)
        except Exception as flush_err:
            logger.error(
                "Failed to flush %d messages for channel %d: %s",
                len(state.messages_batch),
                state.channel_id,
                flush_err,
            )
            _unwritten(state, "messages", flush_err, unsaved=len(state.messages_batch))
            state.stop_due_to_persistence_error = True
        try:
            if state.persisted_max_msg_id > state.min_id and await self._channel_still_exists(state.channel_id):
                await self._db.update_channel_last_id(state.channel_id, state.persisted_max_msg_id)
        except Exception as update_err:
            logger.error(
                "Failed to update last_collected_id for " "channel %d: %s",
                state.channel_id,
                update_err,
            )
            # The cursor stayed where the round began, so what the round stored
            # is read and counted again by the next pass: it is no base for the
            # retry's count, whichever write is the pass's reason (#2170).
            _unwritten(state, "cursor", update_err, cursor=state.persisted_max_msg_id).read_again = (
                state.collected_count
            )
        await self._release_collection_client(
            state.phone,
            session,
            retire=state.stream_outcome.retire_client,
        )
        return state.stop_due_to_persistence_error

    async def _collect_channel(
        self: "Collector",
        channel: Channel,
        progress_callback: Callable[[int], Awaitable[None]] | None = None,
        force: bool = False,
        min_subs: int = 0,
        cancel_event: asyncio.Event | None = None,
        archive_until: datetime | None = None,
        run: CollectionRun = ROW_CURSOR_RUN,
    ) -> int:
        """Collect new messages from a single channel. Returns count.

        A pass the stream idle timeout cuts short raises
        :class:`CollectionStreamIdleError` instead, a pass that could not
        write what it read :class:`CollectionPersistenceError` (see
        :meth:`collect_single_channel`).

        ``run`` is where the passes of the whole run continue from: one that
        keeps its own place is told where every pass stored (``run.saved``)
        and continues there after a FloodWait or a rotation, never at the
        row's cursor (#2055).
        """
        total_collected = 0
        # A run that began with an empty cursor reads the archive in every
        # iteration of its own, a rotation to another account included (#2130):
        # the cursor a cut iteration advanced must not turn the next one into
        # a notifying pass.
        started_empty = channel.last_collected_id == 0
        # The channel's archive boundary (#2164). A pass marked by a ``full``
        # task reads archive whole, not up to it; the stream keeps the boundary
        # out of such a pass.
        archive_boundary = channel.archive_until
        # Accounts that already failed a live resolve for this channel in this
        # pass (resolve backoff / limiter / fresh long flood). Used to rotate
        # the channel to a different account instead of deferring it while a
        # free account exists (#790).
        attempted_resolve_phones: set[str] = set()
        # Phones that already hit a TL schema-drift parse failure for this
        # channel in this pass (#1471) — bounds the account rotation below.
        schema_drift_phones: set[str] = set()

        while True:
            if self._is_collection_cancelled(cancel_event):
                return total_collected

            channel_id = channel.channel_id
            min_id = channel.last_collected_id

            acquired = await self._acquire_collection_client(channel, attempted_resolve_phones)
            if acquired is _ACQUIRE_RETRY:
                continue
            session, phone, resolve_cache_only = acquired

            is_first_run = channel.last_collected_id == 0
            # The task's archive, whatever the cursor says: a run that began
            # empty, or a task the queue marked as one that did (#2130).
            reads_archive = started_empty or archive_until is not None
            state = CollectionPassState(
                channel_id=channel_id, min_id=min_id, phone=phone,
                channel_log_name=_format_channel_log_name(channel),
                total_before=total_collected, is_first_run=is_first_run,
                should_notify=self._notifier is not None and not reads_archive,
                progress_callback=progress_callback, cancel_event=cancel_event,
            )
            flush_batch = partial(self._flush_collection_batch, state)
            limit = None
            # An exception that ended the pass (#2159): what the pass saved is
            # checked against the rules below, once it is stored, and the
            # exception goes on after that.
            failure: Exception | None = None

            try:
                outcome = await self._resolve_channel_entity(
                    channel,
                    session,
                    phone,
                    channel_id,
                    resolve_cache_only,
                    attempted_resolve_phones,
                )
                if outcome.channel is not None:
                    channel = outcome.channel
                if outcome.action == "retry":
                    continue
                if outcome.action == "stop":
                    return total_collected
                if outcome.flood_wait_sec is not None:
                    # FloodWait during resolve: record it and fall through to the
                    # finally + post-collection flood handler (skip pre-filters/stream).
                    state.flood_wait_sec = outcome.flood_wait_sec
                    state.flood_wait_operation = outcome.flood_wait_operation
                else:
                    entity = outcome.entity
                    # After the resolve, once per collected channel: key= tells a
                    # cached access hash from a live lookup (#1877).
                    logger.info(
                        "Collecting channel %d (%s), first_run=%s, archive=%s, boundary=%s, min_id=%d, "
                        "limit=%s, account=%s, key=%s",
                        channel_id, state.channel_log_name, is_first_run, reads_archive,
                        archive_boundary is not None and archive_until is None, min_id, limit,
                        mask_phone(phone), outcome.source or "numeric",
                    )
                    if not await self._apply_pre_collection_filters(
                        channel,
                        channel_id,
                        session,
                        entity,
                        is_first_run=state.is_first_run,
                        force=force,
                        min_subs=min_subs,
                        cancel_event=cancel_event,
                        phone=phone,
                    ):
                        return total_collected

                    await run_with_flood_wait(
                        self._stream_channel_messages(
                            session=session,
                            entity=entity,
                            min_id=state.min_id,
                            limit=limit,
                            channel=channel,
                            channel_id=channel_id,
                            cancel_event=cancel_event,
                            messages_batch=state.messages_batch,
                            flush_batch=flush_batch,
                            outcome=state.stream_outcome,
                            archive_until=archive_until,
                            archive_boundary=archive_boundary,
                        ),
                        operation="collect_channel_stream_messages",
                        phone=phone,
                        pool=self._pool,
                        logger_=logger,
                    )

            except (UsernameNotOccupiedError, UsernameInvalidError):
                logger.warning(
                    "Channel %d (%s): username not found, deactivating",
                    channel_id,
                    channel.username,
                )
                if channel.id:
                    await self._db.set_channel_active(channel.id, False)
                raise
            except TypeNotFoundError as exc:
                # #1471: the server serialized a TL object this Telethon schema
                # cannot parse (SchemaDriftError after the #1549 translation).
                # The response bytes are not self-delimiting, so nothing local
                # can salvage that request — but Telegram rolls the new types
                # out unevenly across its frontend servers, so the same channel
                # usually parses on another account. Rotate once per account;
                # when none is left, re-raise so the existing drift handling
                # (warning note, queue retry pass) takes over unchanged.
                if phone in schema_drift_phones:
                    raise
                schema_drift_phones.add(phone)
                attempted_resolve_phones.add(phone)
                if not await self._can_rotate_resolve(attempted_resolve_phones):
                    raise
                state.schema_drift_exc = exc
                logger.warning(
                    "Channel %d (%s): Telegram schema newer than Telethon on %s (%s) "
                    "— rotating to another account",
                    channel_id,
                    state.channel_log_name,
                    mask_phone(phone),
                    unknown_tl_type_note(exc) or "unknown TL type",
                )
            except HandledFloodWaitError as exc:
                state.flood_wait_sec = exc.info.wait_seconds
                state.flood_wait_operation = state.flood_wait_operation or exc.info.operation
            except asyncio.TimeoutError:
                blocked = await blocked_read_note(self._pool, state.phone)
                if blocked is not None:
                    # #2004: "stream idle, 0 messages" is never the only symptom
                    # of a blocked account — name the guard, the phone and the
                    # window, and hand the reason to the task surface.
                    logger.warning(
                        "Channel %d (%s): no new message for %.1fs (stream idle); "
                        "the read was blocked: %s",
                        channel_id,
                        channel.username or channel.title or "",
                        self._config.collection_stream_timeout_sec,
                        blocked,
                    )
                    state.blocked_note = blocked
                else:
                    logger.warning(
                        "Channel %d (%s): no new message for %.1fs (stream idle); "
                        "stopping this pass and releasing the client",
                        channel_id,
                        channel.username or channel.title or "",
                        self._config.collection_stream_timeout_sec,
                    )
                state.stream_idle_timeout = True
            except Exception as exc:
                failure = exc
            finally:
                state.stop_due_to_persistence_error = await self._finalize_collection_pass(
                    state=state, flush_batch=flush_batch, session=session,
                )

            # The pass is over and what it stored is final: a run that keeps
            # its own place continues from there (#2055).
            run.saved(state)

            # The finally block above already flushed any pending batch and
            # advanced last_collected_id past the messages that persisted this
            # pass. Run the notification check ONCE for them before any exit
            # branch — the next pass's min_id filter will never re-stream them,
            # so without this their search-query matches would be lost forever.
            # The pass drains its notification buffer on success, so this is idempotent
            # and exactly-once across every exit path below: stop/idle return
            # (#1127/#1168), FloodWait rotation/return (#1169), normal completion,
            # and a pass an exception ended (#2159).
            await self._notify_collection_pass(state, channel.username, failure=failure)

            if failure is not None:
                # What the pass saved is stored and the cursor sits past it: no
                # later pass reads it again, so it is checked here or never.
                raise failure

            if state.persistence_error is not None and not self._is_collection_cancelled(cancel_event):
                # The pass could not write what it read, or move the cursor
                # past it: not a finished pass (#2149). The cursor sits past
                # the stored part only, so the next pass reads the rest again.
                # A cancelled or stopping run returns as before — its caller
                # owns the cancel.
                raise state.persistence_error

            if state.stream_idle_timeout:
                # The pass stopped before the end of the history. What it read
                # is saved and the cursor sits past it; the tail was never
                # delivered, so a live run reports the cut to its task (#2015)
                # and is continued from the saved place. A cancelled or stopping
                # run returns as before — its caller owns the cancel.
                if self._is_collection_cancelled(cancel_event):
                    return total_collected + state.collected_count
                retry_at = await blocked_read_until(self._pool, state.phone) if state.blocked_note else None
                raise CollectionStreamIdleError(
                    collected=total_collected + state.collected_count,
                    timeout_sec=self._config.collection_stream_timeout_sec,
                    blocked=state.blocked_note,
                    retry_at=retry_at,
                )

            if state.stop_due_to_persistence_error:
                # The runtime paused and the run is stopping. Message data is
                # never lost (the finally flushed + advanced).
                return total_collected + state.collected_count

            if state.stream_outcome.stop_due_to_persistence_error:
                # The stream ended at a flush that failed, and the leftover
                # flush stored that batch: the tail was never requested. Read
                # on from the cursor that flush moved, as a rotation does —
                # not as if the history ended there (#2160). A batch the
                # leftover flush could not store was raised above; a run
                # stopping under a paused runtime returned above.
                total_collected += state.collected_count
                channel = channel.model_copy(update={"last_collected_id": state.persisted_max_msg_id})
                continue

            if state.schema_drift_exc is not None:
                # Rotate AFTER the finally: the leftover flush just advanced
                # last_collected_id past everything persisted this pass, so
                # re-reading the channel keeps the retry min_id exact (same
                # pattern as the FloodWait rotation below).
                total_collected += state.collected_count
                drifted = await self._db.get_channel_by_channel_id(channel_id)
                if drifted is None:
                    raise state.schema_drift_exc
                channel = run.resume(drifted)
                continue

            # Handle FloodWait AFTER finally has flushed progress.
            # Rotate regular collection FloodWaits to another account
            # regardless of wait duration — report_flood() was already
            # called, so the next get_available_client() call will skip
            # the flooded account. Username-resolve FloodWaits are handled
            # below with a process-local backoff instead.
            # Only skip the channel if the channel no longer exists in DB.
            if state.flood_wait_sec is not None:
                kind, total_collected, channel = await self._handle_post_collection_flood(
                    channel,
                    phone,
                    state.flood_wait_sec,
                    state.flood_wait_operation,
                    attempted_resolve_phones,
                    total_collected,
                    state.collected_count,
                    run,
                )
                if kind == "continue":
                    continue
                return total_collected + state.collected_count

            await self._post_collection_actions(
                channel_id,
                is_first_run=state.is_first_run,
                force=force,
                collected_count=state.collected_count,
                saw_topic_message=state.saw_topic_message,
            )

            return total_collected + state.collected_count

    async def _post_collection_actions(
        self: "Collector",
        channel_id: int,
        *,
        is_first_run: bool,
        force: bool,
        collected_count: int,
        saw_topic_message: bool,
    ) -> None:
        """Post-collection side effects: refresh forum topics when topic messages
        were seen, and apply the first-run low-uniqueness filter. Split out of
        ``_collect_channel`` (#923); no control flow, pure side effects."""
        # Update forum topics in DB if messages with topic_id were collected
        if saw_topic_message:
            cached = await self._db.get_forum_topics(channel_id)
            if not cached:
                try:
                    topics = await self._pool.get_forum_topics(channel_id)
                    if topics:
                        await self._db.upsert_forum_topics(channel_id, topics)
                except Exception as e:
                    logger.warning(
                        "Failed to update forum topics for %d: %s",
                        channel_id,
                        e,
                        exc_info=True,
                    )

        if (
            is_first_run
            and not force
            and collected_count >= 50
            and not await self._is_keep_channel(channel_id)
        ):
            cur = await self._db.execute(
                "SELECT COUNT(*) as total,"
                " COUNT(DISTINCT substr(text,1,100)) as uniq"
                " FROM messages WHERE channel_id = ?"
                " AND text IS NOT NULL AND length(text) > 10"
                " AND forward_from_channel_id IS NULL",
                (channel_id,),
            )
            row = await cur.fetchone()
            if row and row["total"] >= 50:
                ratio = row["uniq"] / row["total"] * 100
                if ratio < LOW_UNIQUENESS_THRESHOLD:
                    await self._db.set_channels_filtered_bulk([(channel_id, "low_uniqueness")])
                    logger.warning(
                        "Post-collection: channel %d low_uniqueness" " %.1f%%, marked filtered",
                        channel_id,
                        ratio,
                    )

    async def _resolve_channel_entity(
        self: "Collector",
        channel: Channel,
        session,
        phone: str,
        channel_id: int,
        resolve_cache_only: bool,
        attempted_resolve_phones: set[str],
    ) -> ResolveOutcome:
        """Resolve a channel's Telegram entity for collection.

        Thin delegate to :func:`collector_resolve.resolve_channel_entity`; the
        logic (username→numeric fallback, resolve rate-limit rotation,
        preferred-phone rediscovery, flood-wait encoding) lives there (#1045).
        """
        return await resolve_channel_entity(
            self,
            channel,
            session,
            phone,
            channel_id,
            resolve_cache_only,
            attempted_resolve_phones,
        )

    async def _is_keep_channel(self: "Collector", channel_id: int) -> bool:
        """Keep-тег (#1516): канал выведен из авто-метрик фильтрации — тот же
        контракт, что apply_filters/precheck (#1497). Rename-детекция
        (username/title_changed) guard'ом не покрывается: это защита от подмены
        канала, а не метрика кураторства."""
        rows = await self._db.repos.channels.fetch_channels_with_tag(KEEP_TAG)
        return channel_id in {row["channel_id"] for row in rows}

    async def _apply_pre_collection_filters(
        self: "Collector",
        channel: Channel,
        channel_id: int,
        session,
        entity,
        *,
        is_first_run: bool,
        force: bool,
        min_subs: int,
        cancel_event: asyncio.Event | None,
        phone: str,
    ) -> bool:
        """Pre-collection filtering before any messages are streamed: manual
        min-subscriber, subscriber/message ratio, and first-run cross-channel
        duplicate precheck. Returns True to proceed, False when a filter was
        applied (caller returns); suppressed automatic decisions proceed.
        A precheck ``HandledFloodWaitError`` propagates
        to ``_collect_channel``'s outer handler unchanged. Split out of
        ``_collect_channel`` (#923)."""
        # Keep-эскроу (#1516): тег выводит канал из всех авто-метрик пречека
        # (min_subs, ratio, cross-dupe) — сбор продолжается.
        if await self._is_keep_channel(channel_id):
            return True
        # Превентивная фильтрация по subscriber_ratio до загрузки сообщений.
        # Пропускается при force=True (ручной запуск не должен менять фильтр-статус).
        if not force:
            stats_list = await self._db.get_channel_stats(channel_id, limit=1)
            subscriber_count = stats_list[0].subscriber_count if stats_list else None
            if subscriber_count is not None:
                if min_subs > 0 and subscriber_count < min_subs:
                    filter_result = await self._db.set_channels_filtered_bulk(
                        [(channel_id, "low_subscriber_manual")]
                    )
                    if filter_result.applied:
                        logger.info(
                            "Pre-filter: channel %d subscribers %d < %d, skipping",
                            channel_id,
                            subscriber_count,
                            min_subs,
                        )
                        await self._maybe_auto_delete(channel_id)
                        return False
                    if filter_result.suppressed and await self._stop_if_channel_filtered(channel_id):
                        return False
                cur = await self._db.execute(
                    "SELECT COUNT(*) FROM messages WHERE channel_id = ?",
                    (channel_id,),
                )
                row = await cur.fetchone()
                message_count = row[0] if row else 0
                if message_count > 0:
                    is_broadcast = channel.channel_type in (
                        "channel",
                        "monoforum",
                    )
                    threshold = (
                        LOW_SUBSCRIBER_RATIO_THRESHOLD
                        if is_broadcast
                        else LOW_SUBSCRIBER_RATIO_CHAT_THRESHOLD
                    )
                    ratio = subscriber_count / message_count
                    if ratio < threshold:
                        filter_result = await self._db.set_channels_filtered_bulk(
                            [(channel_id, "low_subscriber_ratio")]
                        )
                        if filter_result.applied:
                            logger.info(
                                "Pre-filter: channel %d ratio %.4f < %.2f, skipping",
                                channel_id,
                                ratio,
                                threshold,
                            )
                            await self._maybe_auto_delete(channel_id)
                            return False
                        if filter_result.suppressed and await self._stop_if_channel_filtered(channel_id):
                            return False

        # Pre-check: sample 10 posts to detect cross-channel duplicates.
        if is_first_run and not force:
            # #2005: wait for the sustained history slot AHEAD of the precheck
            # timer.  A gate wait inside the stream would hit run_with_flood_wait's
            # 60s timeout, skip the precheck for good, and the main stream would
            # still advance last_collected_id — the channel would never be
            # first-run again and cross_channel_spam never evaluated (a dropped
            # request).  Same hoist as _stream_channel_messages.
            precheck_wait = getattr(session, "await_history_sustained_slot", None)
            if callable(precheck_wait):
                waiting = precheck_wait(cancel_event=cancel_event)
                if isawaitable(waiting):
                    await waiting
            try:
                sample_prefixes = await run_with_flood_wait(
                    self._precheck_sample(
                        session,
                        entity,
                        PRECHECK_CROSS_DUPE_SAMPLE,
                        cancel_event=cancel_event,
                    ),
                    operation="collect_channel_precheck_sample",
                    phone=phone,
                    pool=self._pool,
                    logger_=logger,
                    timeout=60.0,
                )
            except asyncio.TimeoutError:
                logger.warning(
                    "Precheck timed out for channel %d, skipping precheck",
                    channel_id,
                )
                sample_prefixes = []
            # HandledFloodWaitError is intentionally NOT caught here: it propagates
            # to _collect_channel's outer `except HandledFloodWaitError`, which sets
            # flood_wait_sec/operation. operation resolves to exc.info.operation,
            # identical to the old inline assignment this block used to do.
            unique_prefixes = list(dict.fromkeys(sample_prefixes))
            if len(unique_prefixes) >= PRECHECK_CROSS_DUPE_MIN_SAMPLE:
                repo = self._db.filter_repo
                matches = await repo.count_matching_prefixes_in_other_channels(
                    channel_id, unique_prefixes
                )
                if matches / len(unique_prefixes) >= PRECHECK_CROSS_DUPE_RATIO:
                    filter_result = await self._db.set_channels_filtered_bulk(
                        [(channel_id, "cross_channel_spam")]
                    )
                    if filter_result.applied:
                        logger.info(
                            "Pre-filter: channel %d has %d/%d cross-dupe messages, skipping",
                            channel_id,
                            matches,
                            len(unique_prefixes),
                        )
                        await self._maybe_auto_delete(channel_id)
                        return False
                    if filter_result.suppressed and await self._stop_if_channel_filtered(channel_id):
                        return False
        return True

    async def _discover_phone_for_channel(
        self: "Collector",
        channel_id: int,
        exclude: str,
        channel_type: str | None = None,
        *,
        verdict: dict[str, bool] | None = None,
    ) -> str | None:
        """Try all connected phones (except `exclude`) to find one with access to channel_id.

        Used when a private group was added after startup warming and its phone is not
        yet in the pool's channel→phone map. Returns the first phone that can resolve
        the entity, or None if no account has access.

        ``verdict["conclusive"]`` (when a dict is passed) says why nothing was found:
        ``True`` only when every other active account is connected and answered
        with a peer miss, ``False`` as soon as one was not connected, unavailable,
        flooded or failed otherwise — a transient failure proves nothing about the
        channel.
        """
        connected = self._pool.connected_phones()
        conclusive = True
        if verdict is not None:
            # An active account out of the pool (it failed to connect, or sat out
            # a flood wait at startup) may well be the one that knows the channel.
            active = {account.phone for account in await self._db.get_account_summaries(active_only=True)}
            conclusive = not (active - connected - {exclude})
        for candidate in connected - {exclude}:
            result = await self._pool.get_client_by_phone(candidate)
            if result is None:
                conclusive = False
                continue
            session, p = result
            session = adapt_transport_session(session, disconnect_on_close=False, phone=p, pool=self._pool)
            try:
                peer = _peer_for_channel_type(channel_type, channel_id)
                try:
                    await session.resolve_entity(peer)
                except (ValueError, TypeError):
                    # No dialog-list read in discovery (#2000): one bounded fetch
                    # by bare id answers a peer the account joined after its last
                    # sweep (#1772). None from it is a server-verified miss.
                    fetcher = getattr(session, "fetch_peer_by_id", None)
                    if fetcher is None or await fetcher(peer) is None:
                        raise
                    await session.resolve_entity(peer)
                return p
            except HandledFloodWaitError as exc:
                # Transport already reported the flood (phone+pool were bound on the
                # session), so just log and move on.
                conclusive = False
                logger.warning(
                    "_discover_phone_for_channel: flood wait on %s: %s", mask_phone(p), exc.info.detail
                )
                continue
            except FloodWaitError as exc:
                # Keep this compatibility branch for sessions supplied by tests or
                # external callers that bypass the bound transport adapter.
                conclusive = False
                wait_seconds = coerce_flood_wait_seconds(getattr(exc, "seconds", 0))
                await self._pool.report_flood(p, wait_seconds)
                logger.warning(
                    "_discover_phone_for_channel: flood wait on %s: %ds", mask_phone(p), wait_seconds
                )
                continue
            except (ValueError, TypeError) as miss:
                # This account does not know the peer — the only answer that
                # counts as evidence about the channel itself; a request that
                # kept failing is not that answer.
                if _transient_miss(miss):
                    conclusive = False
                continue
            except Exception:
                conclusive = False
                continue
            finally:
                await self._pool.release_client(p)
        if verdict is not None:
            verdict["conclusive"] = conclusive
        return None

    async def _precheck_sample(
        self: "Collector",
        session,
        entity,
        limit: int,
        *,
        cancel_event: asyncio.Event | None = None,
    ) -> list[str]:
        """Sample up to `limit` messages for cross-channel precheck.

        Форварды не сэмплируются: атрибуция — не кочевание текста (решение
        владельца 16.10.26).
        """
        prefixes: list[str] = []
        async for msg in session.stream_messages(
            entity,
            limit=limit,
            wait_time=self._config.delay_between_requests_sec,
        ):
            if self._is_collection_cancelled(cancel_event):
                break
            if msg.text and len(msg.text) > 10 and extract_forward_from_channel_id(msg) is None:
                prefixes.append(msg.text[:100])
        return prefixes

    async def _maybe_enqueue_auto_translate(self: "Collector") -> None:
        """Enqueue a TRANSLATE_BATCH after collection if auto-translate is enabled.

        The settings toggle was previously inert — nothing read it (audit #836/6).
        Deduplicated so at most one TRANSLATE_BATCH is pending/running at a time.
        """
        try:
            from tg_agent.models import CollectionTaskType, TranslateBatchTaskPayload
            from tg_agent.services.translation_service import (
                TRANSLATION_AUTO_ON_COLLECT,
                TRANSLATION_SOURCE_FILTER,
                TRANSLATION_TARGET_LANG,
            )

            if (await self._db.get_setting(TRANSLATION_AUTO_ON_COLLECT)) != "1":
                return
            tasks = getattr(getattr(self._db, "repos", None), "tasks", None)
            if tasks is None:
                return
            if await tasks.has_active_task(CollectionTaskType.TRANSLATE_BATCH):
                return
            target = (await self._db.get_setting(TRANSLATION_TARGET_LANG)) or "en"
            source_raw = (await self._db.get_setting(TRANSLATION_SOURCE_FILTER)) or ""
            source_filter = [s.strip() for s in source_raw.split(",") if s.strip()]
            await tasks.create_generic_task(
                CollectionTaskType.TRANSLATE_BATCH,
                title="Auto-translate after collect",
                payload=TranslateBatchTaskPayload(target_lang=target, source_filter=source_filter),
            )
        except Exception:
            logger.warning("auto-translate enqueue failed", exc_info=True)

    async def _check_notification_queries(
        self: "Collector", messages: list[Message], backlog_channel_ids: list[int] | None = None
    ) -> None:
        """Check messages against active notification queries and send batched notifications.

        ``backlog_channel_ids`` names channels whose 24-hour backlog is
        re-presented even when ``messages`` is empty — the quiet pass of a
        channel whose refused send only the rescan can retry (#2025).
        """
        if not self._notifier:
            return

        queries = await self._db.get_notification_queries(active_only=True)
        if not queries:
            return

        from tg_agent.services.notification_matcher import NotificationMatcher

        get_channels = getattr(self._db, "get_channels", None)
        channels = []
        if get_channels:
            import inspect

            maybe_channels = get_channels()
            channels = await maybe_channels if inspect.isawaitable(maybe_channels) else maybe_channels
            if not isinstance(channels, list):
                channels = []

        repos = getattr(self._db, "repos", None)
        notified_store = getattr(repos, "notified_messages", None)

        # Re-present recently persisted messages for the involved channels next to
        # the freshly-collected batch, so a notification that failed to send on an
        # earlier pass is retried — the dedup ledger prevents duplicates. This
        # decouples delivery from the forward-only collection cursor (audit #838/1).
        candidates = list(messages)
        if notified_store is not None:
            channel_ids = {m.channel_id for m in messages if m.channel_id is not None}
            channel_ids.update(backlog_channel_ids or [])
            get_recent = getattr(getattr(repos, "messages", None), "get_recent_for_channels", None)
            # #2159: what was posted before a channel's initial collection began
            # is archive its first run stored without a ledger row — no rescan
            # re-presents it.
            boundaries = {c.channel_id: c.archive_until for c in channels if getattr(c, "archive_until", None)}
            # Only replay the 24h backlog once the ledger already has rows for these channels.
            # On the very first pass after the table is created the ledger is empty, and the
            # backlog would otherwise re-present every already-delivered match as un-notified,
            # producing a duplicate-notification burst on upgrade (the ledger that is supposed to
            # prevent duplicates has nothing recorded yet). Empty ledger => fresh-only candidates,
            # i.e. the pre-#838/1 first-pass behavior; the rescan kicks in once delivery is tracked.
            ledger_seeded = False
            has_any = getattr(notified_store, "has_any", None)
            if channel_ids and callable(has_any):
                try:
                    ledger_seeded = await cast("Any", has_any(list(channel_ids)))
                except Exception:
                    logger.warning("notification ledger has_any check failed", exc_info=True)
                    ledger_seeded = False
            # #2192, #2209: an empty ledger is not "nothing to retry" on a quiet
            # pass (#2025: the rescan is the quiet pass's job). A channel that
            # wrote its archive boundary at its initial collection (#2130) has
            # the archive kept out of the rescan (#2159), so a match above it
            # without a ledger row is a refused delivery; a channel without a
            # boundary — one collected before #2130, `_begin_channel_archive`
            # writes it only on an empty cursor — has no pre-ledger delivery in
            # its 24h window either (the ledger shipped 2026-06-15, #850), and
            # its whole window is re-presented. The fallback runs on a quiet
            # pass alone: on a pass with fresh candidates it would re-present
            # posts a silent `full` backfill read to the top and merged into
            # the fresh notification.
            if not ledger_seeded and not messages and channel_ids:
                ledger_seeded = True
            if ledger_seeded and channel_ids and callable(get_recent):
                try:
                    backlog = await cast("Any", get_recent(list(channel_ids), NOTIFICATION_BACKLOG_LOOKBACK_HOURS))
                except Exception:
                    logger.warning("notification backlog rescan failed", exc_info=True)
                    backlog = []
                seen = {(m.channel_id, m.message_id) for m in candidates}
                for m in backlog:
                    key = (m.channel_id, m.message_id)
                    until = boundaries.get(m.channel_id)
                    if key not in seen and (until is None or normalize_utc(m.date) >= until):
                        seen.add(key)
                        candidates.append(m)

        matcher = NotificationMatcher(
            self._notifier, channels=channels, notified_store=notified_store
        )
        await matcher.match_and_notify(candidates, queries)

    async def _channel_still_exists(self: "Collector", channel_id: int) -> bool:
        return await self._db.get_channel_by_channel_id(channel_id) is not None

    async def sample_channel(self: "Collector", channel_id: int, limit: int = 10) -> list[dict]:
        """Fetch the last `limit` messages from a channel for preview. No DB writes.

        Raises `SampleChannelError` when the live read fails (#1927); an empty
        list means the read succeeded and the channel genuinely has no messages.
        """
        result = await self._pool.get_available_client()
        if result is None:
            logger.error("No available clients for sample collection")
            raise SampleChannelError("No available Telegram accounts for sampling.")

        session, phone = result
        session = adapt_transport_session(session, disconnect_on_close=False, phone=phone, pool=self._pool)
        try:
            try:
                # The pool's resolver: a real miss is one bounded fetch or, as
                # the last resort, one sweep — not a list read before every
                # sample (#2000).
                entity = await self._pool.resolve_entity_with_warm(
                    session,
                    phone,
                    PeerChannel(channel_id),
                    operation="sample_channel_resolve_entity",
                    timeout=30.0,
                )
            except (asyncio.TimeoutError, ValueError, LookupError) as exc:
                logger.warning("Could not resolve entity for channel %d", channel_id)
                raise SampleChannelError(
                    f"Could not resolve channel {channel_id} from any connected account."
                ) from exc
            except HandledFloodWaitError as exc:
                raise SampleChannelError(f"Telegram flood wait: {exc.info.detail}") from exc

            previews: list[dict] = []
            async def _collect_previews() -> None:
                async for msg in session.stream_messages(
                    entity,
                    limit=limit,
                    wait_time=self._config.delay_between_requests_sec,
                ):
                    if self._cancel_event.is_set():
                        break
                    text = msg.text or ""
                    previews.append(
                        {
                            "message_id": msg.id,
                            "date": msg.date,
                            "text_preview": text[:100] if text else None,
                            "media_type": self._get_media_type(msg),
                        }
                    )

            await run_with_flood_wait(
                _collect_previews(),
                operation="sample_channel_stream_messages",
                phone=phone,
                pool=self._pool,
                logger_=logger,
            )

            return previews
        except HandledFloodWaitError as exc:
            raise SampleChannelError(f"Telegram flood wait: {exc.info.detail}") from exc
        except TelegramRateLimitedError as exc:
            logger.info(
                "sample_channel: proactive %s rate limit for %d; retry in %.1fs",
                exc.category,
                channel_id,
                exc.retry_after_sec,
            )
            raise SampleChannelError(
                f"Telegram rate limit ({exc.category}); retry in {exc.retry_after_sec:.0f}s."
            ) from exc
        finally:
            await self._pool.release_client(phone)
