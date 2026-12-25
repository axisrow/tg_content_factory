"""Dialog cache, entity resolution, and channel routing for the pool (#1046).

Extracted from the ``ClientPool`` monolith as a composition mixin. This is the
largest connected cluster of the old class — the entity-cache machinery that the
flood-wait rotation and lifecycle mixins feed into:

* **channel ↔ phone routing** — the in-memory ``_channel_phone_map`` plus its
  persisted ``preferred_phone`` mirror (``remember_/forget_channel_phone``),
  used to route a (possibly private) channel to the account that can see it.
* **dialog cache** — the in-process TTL cache and the DB-backed cache, the
  background refresh tasks, and ``warm_all_dialogs`` (entity-cache preheating;
  StringSession loses the entity cache between restarts, see CLAUDE.md
  "Entity cache").
* **entity resolution** — ``resolve_entity_with_warm`` (the single warm-then-
  retry source of truth), ``resolve_channel`` / ``resolve_any_entity``
  (incl. the #858/#875 gone-vs-review detection), ``fetch_channel_meta``,
  ``get_dialogs_for_phone`` / ``get_dialogs``, ``get_forum_topics`` and
  ``leave_channels``.

Behaviour is unchanged by the split: the same methods run on the same single
``self`` and share the per-instance caches the rest of the pool reads.
"""

from __future__ import annotations

import asyncio
import json
import logging
import re
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Any, Protocol, cast

from telethon.errors import (
    ChannelInvalidError,
    ChannelPrivateError,
    ChatAdminRequiredError,
    FloodWaitError,
    UsernameInvalidError,
    UsernameNotOccupiedError,
)
from telethon.tl.types import Channel as TLChannel
from telethon.tl.types import (
    ChannelForbidden,
    InputPeerChannel,
    InputPeerChat,
    InputPeerSelf,
    InputPeerUser,
    PeerChannel,
    PeerChat,
    PeerUser,
    TypeInputPeer,
)
from telethon_floodgate import (
    TRANSIENT_FLOOD_WAIT_RETRY_BUDGET_SEC,
    HandledFloodWaitError,
    TelegramRateLimitedError,
    is_blocking_flood_wait_until,
    is_transient_flood_wait_seconds,
    run_with_flood_wait,
    run_with_flood_wait_retry,
)

from tg_agent.database.live_accounts import load_live_usable_accounts
from tg_agent.parsers import bare_channel_id, marked_channel_id
from tg_agent.telegram.backends import (
    TelegramTransportSession,
    adapt_transport_session,
)
from tg_agent.telegram.collector_resolve import _dead_username_code, _transient_miss
from tg_agent.telegram.collector_types import AllCollectionClientsFloodedError
from tg_agent.telegram.dialog_removal import (
    DONE,
    FAILED,
    OWN_CHANNEL,
    OWN_CHANNEL_REASON,
    REFUSED,
    DialogRemoval,
    RemovalOutcomes,
    classify_removal_failure,
)
from tg_agent.telegram.dialog_snapshots import DialogSnapshotWriter
from tg_agent.telegram.flood_scope import LOOKUP_FAMILIES
from tg_agent.telegram.rpc_guard import describe_rpc_failure
from tg_agent.telegram.utils import marked_peer_id, normalize_utc
from tg_agent.utils.datetime import parse_utc_datetime
from tg_agent.utils.errors import error_text

if TYPE_CHECKING:
    from tg_agent.database import Database
    from tg_agent.models import Channel
    from tg_agent.telegram.client_pool import ClientPool, StatsClientAvailability

logger = logging.getLogger(__name__)

# One public-post-link normalizer for every entity-resolution entry point
# (#2251): Telethon's parse_username accepts t.me/<user> but returns no
# username for t.me/<user>/<post>, so a post URL must be stripped to its
# channel before it reaches get_entity. resolve_channel, resolve_any_entity
# and resolve_entity_with_warm all route through this one rule.
_POST_LINK_RE = re.compile(r"(t\.me/[^/\s]+)/\d+$")


def normalize_post_link(identifier: str) -> str:
    """Strip a trailing post id: ``https://t.me/channel/123`` → ``https://t.me/channel``."""
    return _POST_LINK_RE.sub(r"\1", identifier)


def probe_peer_id(entity: object) -> int | None:
    """The channel a resolved entity names — or ``None`` for a user or a bot (#2326).

    A channel, a basic group and a ``ChannelForbidden`` — a private channel this
    account cannot read — carry a ``title`` and their id; a user (the account's
    own id, a bot) carries neither and names no channel. The id is known from
    the resolve on: it is the card's ``channel_id``, and the one every refusal
    after the resolve carries.
    """
    return getattr(entity, "id", None) if hasattr(entity, "title") else None


def probe_peer_refusal(entity: object) -> str | None:
    """Why a resolved entity cannot be probed as a channel — or ``None`` when it can (#2326).

    ``channel probe`` reads a card through ``channels.getFullChannel`` and the
    entity's history, which take a channel or supergroup alone: a user — the
    account's own id, a bot — has no ``title`` and fails the request's cast
    with ``TypeError: Cannot cast InputPeerUser to any kind of InputChannel``
    after the resolve already succeeded. That is a refusal the caller names
    before any request leaves. A ``ChannelForbidden`` is a private channel
    this account cannot read (the answer ``resolve_entity_with_warm`` gives
    for one).
    """
    if isinstance(entity, ChannelForbidden):
        return "private channel the account cannot read"
    if probe_peer_id(entity) is None:
        return "not a channel: a user or a bot has no card to probe"
    return None


def probe_card_refusal(exc: BaseException) -> str:
    """The reason a ``channel probe`` card read failed, worded once (#2326).

    A flood refusal — Telegram's or the local guard's — goes through
    :func:`describe_rpc_failure`: the RPC, the delivery verdict and the retry
    deadline, never the exception text. ``ChannelPrivateError`` /
    ``ChatAdminRequiredError`` are a private channel or one the account was
    banned from — the request left, the answer is Telegram's own. Anything
    else is its ``error_text``.
    """
    if isinstance(exc, (HandledFloodWaitError, TelegramRateLimitedError)):
        return describe_rpc_failure(exc)
    if isinstance(exc, (ChannelPrivateError, ChatAdminRequiredError)):
        return f"private channel the account cannot read ({error_text(exc)})"
    return error_text(exc)


async def resolve_live_read_peer(pool: ClientPool, client: object, phone: str, target: object, local: Channel | None):
    """Resolve a read on the selected account, verifying a cold channel by its stored username."""
    async def resolve(peer):
        return await pool.resolve_entity_with_warm(client, phone, peer, operation="cli_messages_read_resolve")

    try:
        return await resolve(target)
    except (ChannelInvalidError, ValueError) as miss:
        # Telethon translates CHANNEL_INVALID for a cold input peer into this ValueError.
        if isinstance(miss, ValueError) and not error_text(miss).startswith("Could not find the input entity for "):
            raise
        if (local is None or not isinstance(target, PeerChannel)
                or local.username_state != "known" or not local.username):
            raise
    entity = await resolve("@" + local.username.lstrip("@"))
    if not isinstance(entity, TLChannel) or marked_peer_id(entity) != marked_channel_id(local.channel_id):
        raise ValueError("Stored username no longer identifies the requested channel")
    return entity


WARM_ALL_PHONES_TOTAL_SEC = 150.0
WARM_STAGGER_DELAY_SEC = 1.0
# The startup skip counts a completed sweep as fresh for as long as the periodic
# refresh job waits between sweeps by default (1440 minutes, scheduler/service.py).
# It used to borrow the dialog cache's own staleness TTL (one hour), so a worker
# restarted later than that re-read every account's whole dialog list — about 24
# pages on a large account — for a refresh the periodic job already owns.
STARTUP_SWEEP_FRESH_SEC = 24 * 3600.0
# The flood family of the sweep itself (telegram_warm_dialog_cache): only an
# active flood here skips an account's warm-up (#1832, #1879).
WARM_DIALOG_FAMILY = "dialogs"

# Resumable dialog sweep (#1359).  A full sweep over a few thousand dialogs does
# not finish in one pass: Telegram throttles it mid-way regardless of how much
# time we allow.  So the pass timeout only bounds a SINGLE pass, and the sweep
# resumes from the last position until one of the three limits below trips.
DIALOG_FETCH_PASS_TIMEOUT_SEC = 180.0
DIALOG_FETCH_TOTAL_BUDGET_SEC = 300.0
DIALOG_FETCH_MAX_PASSES = 12
DIALOG_FETCH_UPSERT_CHUNK = 200
# How long a saved partial-sweep boundary may drive a resume (#2272). The
# rerun the CLI advises waits out a blocking flood, whose deadline can reach a
# day; past this window the boundary is spent, because dialogs joined since the
# interrupted pass sit AHEAD of it and resuming would silently skip them.
DIALOG_SWEEP_RESUME_TTL_SEC = 24 * 3600.0


class ForumTopicsError(RuntimeError):
    """A live `dialogs topics` read failed (#1927) — no available account,
    flood wait, proactive rate limit, or an inaccessible channel. Distinct from
    an empty read (forum exists, zero topics), which stays ``[]`` so the CLI
    can fall back to the stored rows and keep "no topics" a valid answer."""


class _ChannelEntity(Protocol):
    id: int
    title: str


@dataclass
class DialogFetchStats:
    raw_dialogs: int = 0
    channels: int = 0
    groups: int = 0
    dms: int = 0
    bots: int = 0
    partial: bool = False
    passes: int = 0
    resumed: bool = False
    # Rows actually written to dialog_cache, as opposed to how many dialogs the
    # caller happens to be holding: a channels_only sweep writes none, and a
    # degraded result carries the previous snapshot (#1350).
    saved: int = 0


@dataclass
class _DialogCursor:
    """Position of a dialog sweep, so a truncated pass can be resumed.

    Mirrors what Telethon's ``_DialogsIter`` tracks internally: the top message
    of the last dialog seen plus that dialog's input peer.
    """

    offset_date: Any = None
    offset_id: int = 0
    offset_peer: Any = None

    @property
    def is_start(self) -> bool:
        return self.offset_peer is None

    def as_kwargs(self) -> dict[str, Any]:
        if self.is_start:
            return {}
        return {
            "offset_date": self.offset_date,
            "offset_id": self.offset_id,
            "offset_peer": self.offset_peer,
            # Pinned dialogs are returned ahead of the offset on every request;
            # Telethon excludes them once it starts paginating, and so must we.
            "ignore_pinned": True,
        }


def _advance_cursor(cursor: _DialogCursor, dialog: Any) -> None:
    """Record the sweep position from a dialog, mirroring Telethon exactly.

    Telethon splits the cursor across two different dialogs
    (``_DialogsIter._load_next_chunk``)::

        offset_id   = last_message.id     # last dialog that HAS a message
        offset_date = last_message.date   #   (found by scanning in reverse)
        offset_peer = self.buffer[-1].input_entity   # last dialog, period

    So ``offset_peer`` advances for EVERY dialog, while ``offset_id``/
    ``offset_date`` advance only for message-bearing ones. Updating all three
    together (only on message-bearing dialogs) leaves offset_peer behind
    Telethon's whenever a chunk ends with message-less dialogs: the resumed
    request replays an already-seen tail, makes no progress, and the sweep
    stops early -- defeating the resumption this exists for.

    The strict isinstance checks keep this a no-op against MagicMock dialogs in
    tests, which fail loudly rather than silently drifting.
    """
    input_entity = getattr(dialog, "input_entity", None)
    if not isinstance(input_entity, TypeInputPeer):
        # Telethon requires a real InputPeer as the offset anchor. Refuse
        # untyped/test doubles rather than silently sending an unusable cursor.
        return
    # Advances for every dialog, exactly like Telethon's buffer[-1].
    cursor.offset_peer = input_entity
    message = getattr(dialog, "message", None)
    message_id = getattr(message, "id", None)
    message_date = getattr(message, "date", None)
    if not isinstance(message_id, int) or not isinstance(message_date, datetime):
        # No message here: keep the previous id/date, like Telethon's reverse
        # scan for the last message-bearing dialog.
        return
    cursor.offset_id = message_id
    cursor.offset_date = message_date


def _cursor_payload(cursor: _DialogCursor) -> dict | None:
    """JSON-safe snapshot of a sweep position (#2272), or None at the start.

    Only the four InputPeer kinds Telethon's dialog iterator anchors on are
    serialized; anything else refuses so a resume never sends an unusable peer.
    """
    if cursor.is_start:
        return None
    peer = cursor.offset_peer
    if isinstance(peer, InputPeerSelf):
        peer_payload: dict[str, Any] = {"cls": "InputPeerSelf"}
    elif isinstance(peer, InputPeerChannel):
        peer_payload = {
            "cls": "InputPeerChannel",
            "channel_id": peer.channel_id,
            "access_hash": peer.access_hash,
        }
    elif isinstance(peer, InputPeerUser):
        peer_payload = {
            "cls": "InputPeerUser",
            "user_id": peer.user_id,
            "access_hash": peer.access_hash,
        }
    elif isinstance(peer, InputPeerChat):
        peer_payload = {"cls": "InputPeerChat", "chat_id": peer.chat_id}
    else:
        return None
    date = cursor.offset_date
    return {
        "offset_id": cursor.offset_id,
        "offset_date": date.isoformat() if isinstance(date, datetime) else None,
        "offset_peer": json.dumps(peer_payload),
    }


def _cursor_from_payload(row: dict) -> _DialogCursor | None:
    """Rebuild a saved sweep position; None when it cannot be trusted.

    A boundary that fails to rebuild is discarded, never half-used: the sweep
    starts fresh rather than resuming from an unusable peer.
    """
    try:
        peer_data = json.loads(row["offset_peer"])
        cls = peer_data["cls"]
        if cls == "InputPeerSelf":
            peer: TypeInputPeer = InputPeerSelf()
        elif cls == "InputPeerChannel":
            peer = InputPeerChannel(
                channel_id=int(peer_data["channel_id"]),
                access_hash=int(peer_data["access_hash"]),
            )
        elif cls == "InputPeerUser":
            peer = InputPeerUser(
                user_id=int(peer_data["user_id"]),
                access_hash=int(peer_data["access_hash"]),
            )
        elif cls == "InputPeerChat":
            peer = InputPeerChat(chat_id=int(peer_data["chat_id"]))
        else:
            return None
        date = parse_utc_datetime(row.get("offset_date")) if row.get("offset_date") else None
        return _DialogCursor(
            offset_date=date,
            offset_id=int(row.get("offset_id") or 0),
            offset_peer=peer,
        )
    except (TypeError, ValueError, KeyError, json.JSONDecodeError):
        return None


class DialogFetchResult(list[dict]):
    """Dialogs returned by a live fetch, including whether it was complete."""

    def __init__(
        self, dialogs: list[dict], *, partial: bool = False, saved: int = 0
    ) -> None:
        super().__init__(dialogs)
        self.partial = partial
        # Rows actually persisted by this fetch. Callers must report THIS, not
        # len(self): a channels_only sweep persists nothing, and a degraded
        # result is the previous snapshot, so announcing its length as "saved"
        # is the same misleading success #1350 was filed against.
        self.saved = saved


@dataclass
class DialogCacheEntry:
    fetched_at_monotonic: float
    dialogs: list[dict]


async def cached_input_peer(session: object, peer: object) -> object | None:
    """Answer an InputPeer from the local session store, or ``None`` (#1842).

    A lookup the session store can answer dispatches no request, so it must
    not pay the gates that protect network resolves: the per-account
    username budget (``run_live_username_resolve``) and the resolve-family
    flood check at the transport boundary (#1832). Without this step a
    write by a cached ``@username`` spent a budget unit per call, and a
    resolve-side FloodWait still blocked publishing to known peers.

    ``None`` means "the store cannot answer" — the caller continues on its
    regular, gated path, unchanged. Only real InputPeer objects are
    returned: a test double's stray return value never counts as a hit.
    """
    lookup = getattr(session, "resolve_cached_input_entity", None)
    if lookup is None:
        return None
    try:
        cached = await lookup(peer)
    except (AttributeError, ValueError, TypeError):
        return None
    # 0xc91c90b6 == crc32(b'InputPeer') — Telethon's InputPeer family tag.
    return cached if getattr(cached, "SUBCLASS_OF_ID", None) == 0xC91C90B6 else None


class _OwnChannelLeaveError(Exception):
    """A leave step found that this account created the channel (#2341).

    Raised inside ``leave_channels`` before ``remove_dialog``: nothing was sent.
    The loop's own arm turns it into the ``own_channel`` outcome (#2337).
    """


#: No client could be taken for the account — it is disconnecting, in use or
#: flood-waited — so nothing was tried for any dialog of the list.
_NO_CLIENT_REASON = "no available client for the account"


def _log_removal(method: str, cid: int, removal: DialogRemoval) -> None:
    """One line per dialog a removal did not finish, in the outcome's own word.

    Called from the ``except`` arm that classified it. An outcome the vocabulary
    names carries its whole reason in ``reason``: the line is that reason, and
    never a traceback — a deferral with its deadline is an answer, not an
    exception to read a stack for (#2337). Only ``failed``, an error nothing
    classifies, keeps the stack: it is the one outcome a trace explains.
    """
    if removal.status == DONE:
        return
    if removal.status == FAILED:
        logger.warning("%s: failed for %d: %s", method, cid, removal.reason, exc_info=True)
    elif removal.status == REFUSED:
        logger.warning("%s: refused for %d: %s", method, cid, removal.reason)
    else:  # a deferral or a miss: the reason is the whole line
        logger.warning("%s: %d %s", method, cid, removal.reason)


class DialogsMixin:
    """Dialog cache, entity resolution, channel↔phone routing, dialog fetch.

    A composition mixin for ``ClientPool``; relies on state the concrete pool
    initialises in ``__init__`` and on acquisition helpers from the lifecycle
    mixin (``get_available_client`` / ``get_client_by_phone`` / ``release_client``
    / ``is_warming`` / ``wait_for_warm``). The annotations below declare that
    contract for the type checker (mirrors ``ResolveGuardMixin``).
    """

    # Provided by ClientPool.__init__.
    _db: Database
    _channel_phone_map: dict[int, str]
    _dialogs_fetched: set[str]
    _dialogs_fetched_at_monotonic: dict[str, float]
    _dialogs_warm_ttl_sec: float
    _monotonic: Callable[[], float]
    _dialogs_cache: dict[tuple[str, str], DialogCacheEntry]
    _dialogs_cache_ttl_sec: float
    _dialogs_db_cache_ttl_sec: float
    _dialog_refresh_tasks: dict[tuple[str, str], asyncio.Task[list[dict]]]
    _warming_task: asyncio.Task | None
    clients: dict[str, object]

    if TYPE_CHECKING:

        def _connected_phones(self) -> set[str]: ...

        async def get_available_client(
            self,
            *,
            exclude_phones: set[str] | frozenset[str] = frozenset(),
            prefer: str | None = None,
            allow_families: frozenset[str] = frozenset(),
            block_families: frozenset[str] | None = None,
        ) -> tuple[TelegramTransportSession, str] | None: ...

        async def get_client_by_phone(
            self, phone: str, *, wait_for_flood: bool = False
        ) -> tuple[TelegramTransportSession, str] | None: ...

        async def release_client(self, phone: str, *, session: TelegramTransportSession | None = None) -> None: ...

        async def run_live_username_resolve(self, *args: object, **kwargs: object) -> object: ...

        # FloodRotationMixin (pool_flood.py), same signature.
        async def gateway_flood_blocked_phones(self, *, warm_family: str | None = None) -> set[str]: ...

        async def get_stats_availability(
            self,
            *,
            allow_families: frozenset[str] = frozenset(),
            block_families: frozenset[str] | None = None,
            phones: set[str] | None = None,
        ) -> StatsClientAvailability: ...

        @staticmethod
        def _is_live_username_peer(peer: object) -> bool: ...

    # ------------------------------------------------------------------ #
    # channel ↔ phone routing
    # ------------------------------------------------------------------ #
    def _warm_timestamps(self) -> dict[str, float]:
        """The phone → monotonic-warm-time map, lazily created.

        getattr-tolerant so test doubles that build the pool via ``__new__``
        (and set only ``_dialogs_fetched``) still work — mirrors the
        ``getattr(self, "_mtproto_watchdog", None)`` pattern used elsewhere.
        """
        stamps = getattr(self, "_dialogs_fetched_at_monotonic", None)
        if stamps is None:
            stamps = {}
            self._dialogs_fetched_at_monotonic = stamps
        return stamps

    def is_dialogs_fetched(self, phone: str) -> bool:
        """Return True if the entity cache for this phone is warm and still fresh.

        The warm flag carries a TTL (``_dialogs_warm_ttl_sec``): once it expires
        the flag is treated as cold (and self-cleared) so the next collection
        pass re-warms a long-lived worker's stale entity cache (#1043). Within
        the TTL the answer stays True, so the hot path still warms at most once
        per phone per window — no perf regression. A flag set without a
        timestamp (legacy / direct ``_dialogs_fetched`` mutation) never expires.
        """
        if phone not in self._dialogs_fetched:
            return False
        warmed_at = self._warm_timestamps().get(phone)
        ttl = getattr(self, "_dialogs_warm_ttl_sec", None)
        clock = getattr(self, "_monotonic", time.monotonic)
        if warmed_at is not None and ttl is not None and (clock() - warmed_at) > ttl:
            self.reset_dialogs_warm(phone)
            return False
        return True

    def mark_dialogs_fetched(self, phone: str) -> None:
        """Mark that get_dialogs() has been called for this phone, stamping the
        warm time so the TTL in :meth:`is_dialogs_fetched` can age it out."""
        self._dialogs_fetched.add(phone)
        clock = getattr(self, "_monotonic", time.monotonic)
        self._warm_timestamps()[phone] = clock()

    def reset_dialogs_warm(self, phone: str) -> None:
        """Invalidate the per-phone entity-cache warm flag.

        Called on live re-auth (``add_client`` swaps in a *new* StringSession,
        whose in-memory entity cache is empty) and on teardown
        (``remove_client`` / ``disconnect_all``). A bare reconnect of the same
        session object does NOT call this: the StringSession entity cache
        (``session._entities``, the fallback that resolves numeric
        ``PeerChannel``) survives ``disconnect()`` + ``connect()``, so re-warming
        there would be a needless round-trip and a FloodWait risk (#1043).
        """
        self._dialogs_fetched.discard(phone)
        self._warm_timestamps().pop(phone, None)
        getattr(self, "_metadata_warm_cursors", {}).pop(phone, None)

    def connected_phones(self) -> set[str]:
        """Return the set of currently connected phone numbers."""
        return self._connected_phones()

    def get_phone_for_channel(self, channel_id: int) -> str | None:
        """Return the phone known to have channel_id in its dialogs, or None."""
        return self._channel_phone_map.get(channel_id)

    def register_channel_phone(self, channel_id: int, phone: str) -> None:
        """Cache the discovered phone for a channel (for post-startup additions)."""
        self._channel_phone_map[channel_id] = phone

    def clear_channel_phone(self, channel_id: int) -> None:
        """Remove cached phone mapping for a channel (used during error recovery)."""
        self._channel_phone_map.pop(channel_id, None)

    async def _sweep_already_completed(self, phone: str) -> bool:
        """Is there a completed dialog sweep cached for this account in the last day?

        A fact about a sweep that actually happened and was persisted, so it
        survives restarts -- unlike the in-process ``_dialogs_fetched`` flag.
        The window is ``STARTUP_SWEEP_FRESH_SEC``, not the dialog cache's
        staleness TTL: the periodic job refreshes the list, a restart does not
        need to.

        Deliberately NOT inferred from the session's entity cache being
        non-empty: pool init calls ``fetch_me`` before the warm task and
        Telethon persists that self-user, so a brand-new session already holds
        one entity. Treating that as "warm" would skip discovery exactly where
        it is needed most.

        Skipping also skips the channel->phone mapping the sweep builds, so the
        cached dialogs are replayed into that map here -- from the DB, with no
        Telegram call.
        """
        repo = getattr(getattr(self._db, "repos", None), "dialog_cache", None)
        if repo is None:
            return False
        try:
            cached_at = await repo.get_cached_at(phone)
            if cached_at is None:
                return False
            # A partial walk deliberately keeps the OLD cached_at (#1360/#1347),
            # so a fragment reads as stale here and is re-swept rather than
            # mistaken for a finished sweep.
            age_sec = (datetime.now(timezone.utc) - cached_at).total_seconds()
            if age_sec > STARTUP_SWEEP_FRESH_SEC:
                return False
            cached = await repo.list_dialogs(phone)
        except Exception as exc:  # defensive: never block warming
            logger.warning(
                "warm_all_dialogs: cannot read sweep state for %s: %s", phone, error_text(exc), exc_info=True
            )
            return False
        if not cached:
            return False
        await self._remember_channels_from_snapshot(phone, cached)
        return True

    async def _remember_channels_from_snapshot(self, phone: str, rows: list[dict]) -> int:
        """Replay a dialog snapshot into the channel→phone map.

        Channels and groups only: a dm, bot or saved-messages row is a user. A
        channel already mapped keeps its account. Returns how many were mapped.
        """
        mapped = 0
        for dialog in rows:
            channel_id = dialog.get("channel_id")
            if not channel_id or channel_id in self._channel_phone_map:
                continue
            if dialog.get("channel_type") in ("dm", "bot", "saved"):
                continue
            await self.remember_channel_phone(int(channel_id), phone)
            mapped += 1
        return mapped

    async def remember_channel_phone(
        self,
        channel_id: int,
        phone: str,
        *,
        known_preferred: str | None = None,
        force: bool = False,
    ) -> None:
        """Cache channel→phone in memory and persist to DB.

        By default persists only if no preferred is set yet (same gate as
        warm_all_dialogs), avoiding clobbering a valid value from previous error
        recovery. Pass ``known_preferred`` when the caller already read the DB
        value to skip a redundant SELECT. Pass ``force=True`` to overwrite a
        stale preferred with an account that just confirmably resolved the channel
        (e.g. a successful fallback when the stored preferred was unavailable).
        Best-effort: a failed DB write only means rediscovery repeats next pass.

        One rule for every caller (#2003): a ``force`` write never lands on a
        row whose origin is 'human' — a deliberate operator override is not
        un-done by automation (warm sweep, resolve self-heal, meta refresh,
        rediscovery fallbacks). The in-memory map still learns the working
        account; retiring a stale override is ``forget_channel_phone``'s job.
        """
        self.register_channel_phone(channel_id, phone)
        if known_preferred and not force:
            return
        try:
            existing, existing_origin = await self._db.repos.channels.get_preferred_phone_with_origin(
                channel_id
            )
            if existing is None and known_preferred is not None:
                existing = known_preferred
            if force and existing_origin == "human":
                logger.info(
                    "Channel %d: keeping the operator-set preferred_phone; not overwriting with %s",
                    channel_id,
                    phone,
                )
                force = False
            should_write = existing != phone if force else not existing
            if should_write:
                await self._db.repos.channels.update_channel_preferred_phone(
                    channel_id, phone
                )
        except Exception:
            # exc_info keeps the traceback for DB-lock diagnosis (#676).
            logger.debug(
                "remember_channel_phone: failed to read or persist preferred_phone "
                "for channel %d",
                channel_id,
                exc_info=True,
            )

    async def forget_channel_phone(
        self, channel_id: int, *, only_if_phone: str | None = None
    ) -> None:
        """Drop the channel→phone mapping in memory and clear preferred in DB.

        Used during error recovery when the routed account turned out to be stale
        (lost access / can no longer resolve), so the next pass rediscovers a
        working account. The in-memory map (which pointed at the failed account)
        is always cleared. Pass ``only_if_phone`` to clear the DB preferred_phone
        only when it still matches the account that just failed — avoids erasing a
        valid persisted mapping when the in-memory map was stale but the DB row
        points at a different, working account. Best-effort: a failed DB write
        only repeats next pass.
        """
        self.clear_channel_phone(channel_id)
        try:
            if only_if_phone is not None:
                # Atomic compare-and-clear (single conditional UPDATE, no SELECT):
                # a concurrent task that persisted a new valid owner between a
                # read and the write is not clobbered to NULL (#1245 dual-review).
                await self._db.repos.channels.clear_preferred_phone_if_matches(
                    channel_id, only_if_phone
                )
            else:
                await self._db.repos.channels.update_channel_preferred_phone(
                    channel_id, None
                )
        except Exception:
            # A failed DB clear of a stale preferred_phone must stay visible at
            # WARNING, not DEBUG: this is the single point that clears the mirror
            # during error recovery, and silently swallowing the write failure
            # would hide a channel pinned to a dead account (#676). The write
            # failure itself is rare (DB locked/error), so WARNING does not add
            # routine noise to the other recovery callers.
            logger.warning(
                "forget_channel_phone: failed to clear stale preferred_phone "
                "for channel %d",
                channel_id,
                exc_info=True,
            )

    # ------------------------------------------------------------------ #
    # warm / dialog cache
    # ------------------------------------------------------------------ #
    def is_warming(self) -> bool:
        """True while warm_all_dialogs() is still running."""
        return self._warming_task is not None and not self._warming_task.done()

    async def wait_for_warm(self, timeout: float = 30.0) -> None:
        """Wait for warm_all_dialogs() to finish, up to `timeout` seconds."""
        if self._warming_task is None or self._warming_task.done():
            return
        try:
            await asyncio.wait_for(asyncio.shield(self._warming_task), timeout=timeout)
        except (asyncio.TimeoutError, asyncio.CancelledError):
            pass

    async def warm_all_dialogs(self, *, skip_already_swept: bool = False) -> None:
        """Warm entity cache for all connected phones and persist channel→phone to DB.

        Records which channels are accessible from which account so that
        private-group collection can target the right phone without guessing.
        Stores self._warming_task so the collector can wait during a race.

        The sweep is the snapshot sweep (``get_dialogs_for_phone``): its completed
        result is written to ``dialog_cache``, and that snapshot is the record the
        startup skip reads. It is resumable, so a list that needs more than half a
        minute is finished rather than dropped. A sweep that stops early — a
        flood, a timeout — leaves no record and is not logged as warmed (#2000).

        ``skip_already_swept`` is for the STARTUP call only: it skips accounts
        whose full sweep is already cached, which is what stops the warm-up from
        re-running on every restart (67 times in one day → a 14.8h ban,
        #1330/#1368). The PERIODIC job must never pass it: that job exists to
        refresh a long-lived worker's stale entity cache and pick up newly
        joined channels (the ``is_dialogs_fetched`` TTL, #1043), so skipping
        there would silently turn the refresh into a permanent no-op.
        """
        self._warming_task = asyncio.current_task()
        deadline = time.monotonic() + WARM_ALL_PHONES_TOTAL_SEC
        now = datetime.now(timezone.utc)
        flood_waited: set[str] = set()
        try:
            accounts = await load_live_usable_accounts(self._db, active_only=True)
            flood_waited = {
                account.phone
                for account in accounts
                if is_blocking_flood_wait_until(
                    normalize_utc(getattr(account, "flood_wait_until", None)),
                    now=now,
                )
            }
            # Family-scoped read floods block the sweep only when the sweep's
            # own family is flooded (#1832): warm_dialog_cache is a "dialogs"
            # read. A flood on username lookups (#1879) or history must not
            # stop the cache from warming — the collector runs cache-only on
            # exactly such accounts.
            family_floods = await self._db.repos.accounts.list_active_family_floods(now=now)
            flood_waited |= {
                phone for phone, families in family_floods.items() if WARM_DIALOG_FAMILY in families
            }
        except Exception:
            logger.debug("warm_all_dialogs: failed to load flood-wait status", exc_info=True)
        # Windows the session OWNER holds (gateway mode): a relayed pool's local
        # DB can be blind to them after a gateway restart, and sweeping an
        # account the owner knows is flooded re-earns the wait on real RPCs
        # (#1847). Best-effort; local knowledge still applies.
        gateway_blocked = await self.gateway_flood_blocked_phones(warm_family=WARM_DIALOG_FAMILY)
        if gateway_blocked:
            logger.info(
                "warm_all_dialogs: session owner holds flood windows for %d account(s): %s",
                len(gateway_blocked),
                ", ".join(sorted(gateway_blocked)),
            )
            flood_waited |= gateway_blocked
        phones_list = list(self._connected_phones())
        for idx, phone in enumerate(phones_list):
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                logger.info("warm_all_dialogs: budget exhausted after %d phones", idx)
                break
            if idx > 0:
                await asyncio.sleep(WARM_STAGGER_DELAY_SEC)
            if phone in flood_waited:
                logger.info("warm_all_dialogs: skip %s because active flood-wait is stored", phone)
                continue
            try:
                # Skip the warm-up only when a PREVIOUS SWEEP ACTUALLY COMPLETED
                # for this account, which dialog_cache records explicitly. The
                # in-process "already warmed" flag is lost on restart, so without
                # a persisted fact the warm-up re-ran on every start: 67 times in
                # one day, which is what flood-waited an account into a 14.8h ban
                # (#1330/#1368).
                #
                # Deliberately NOT inferred from the session's entity cache being
                # non-empty: pool init calls fetch_me before this task runs and
                # Telethon persists that self-user, so even a brand-new session
                # holds one entity. Treating that as "warm" would skip discovery
                # exactly where it is needed most, and also skip the
                # channel->phone mapping below.
                if skip_already_swept and await self._sweep_already_completed(phone):
                    self.mark_dialogs_fetched(phone)
                    logger.info(
                        "warm_all_dialogs: skip %s, a full dialog sweep is already cached", phone
                    )
                    continue
                # The snapshot sweep is the one sweep that writes dialog_cache —
                # the record the skip above reads. It acquires and releases the
                # client itself.
                dialogs = await self.get_dialogs_for_phone(
                    phone, include_dm=True, mode="full", refresh=True
                )
                if not isinstance(dialogs, DialogFetchResult):
                    # With refresh=True a plain list comes back on one path only:
                    # get_dialogs_for_phone found no client for this account.
                    logger.warning(
                        "warm_all_dialogs: no client for %s, its dialog list is not read", phone
                    )
                    continue
                if dialogs.partial:
                    logger.warning(
                        "warm_all_dialogs: sweep of %s incomplete (%d dialogs kept); "
                        "the next start reads the list again",
                        phone,
                        len(dialogs),
                    )
                    continue
                mapped = await self._remember_channels_from_snapshot(phone, dialogs)
                logger.info(
                    "warm_all_dialogs: warmed %s (%d dialogs, %d channels mapped)",
                    phone,
                    len(dialogs),
                    mapped,
                )
            except TelegramRateLimitedError as exc:
                logger.info(
                    "warm_all_dialogs: proactive %s rate limit on %s; retry in %.1fs, moving to next phone",
                    exc.category,
                    phone,
                    exc.retry_after_sec,
                )
            except (HandledFloodWaitError, FloodWaitError) as exc:
                # A flood that surfaces as an exception — a relayed flood is
                # rebuilt on the client (relay.py:928) — is a designed pace
                # signal, not a failure: the flood-family line above already
                # logged it. One line, no traceback (#1887).
                logger.warning(
                    "warm_all_dialogs: Flood wait %ss on %s; moving to next phone",
                    getattr(exc, "seconds", None)
                    or getattr(getattr(exc, "info", None), "wait_seconds", "?"),
                    phone,
                )
            except Exception as e:
                # The line names the failure even when ``str()`` is empty (a
                # TimeoutError): "failed for +…: " was the whole reason in the
                # worker log (2026-11-28); the traceback below it is the detail.
                logger.warning(
                    "warm_all_dialogs: failed for %s: %s", phone, error_text(e), exc_info=True
                )

    def invalidate_dialogs_cache(self, phone: str | None = None) -> None:
        if phone is None:
            self._dialogs_cache.clear()
            return
        keys = [key for key in self._dialogs_cache if key[0] == phone]
        for key in keys:
            del self._dialogs_cache[key]

    def _mark_degraded_cached_dialogs(
        self,
        dialogs: list[dict],
        *,
        source: str,
        age_sec: float | None = None,
    ) -> list[dict]:
        marked = [dict(dialog) for dialog in dialogs]
        for dialog in marked:
            dialog["_degraded"] = True
            dialog["_cache_source"] = source
            if age_sec is not None:
                dialog["_cache_age_sec"] = int(age_sec)
        return marked

    async def _get_db_cached_dialogs(
        self,
        phone: str,
        mode: str,
        *,
        allow_stale: bool = False,
        mark_degraded: bool = False,
    ) -> list[dict] | None:
        full_dialogs = await self._db.repos.dialog_cache.list_dialogs(phone)
        if not full_dialogs:
            return None
        # A partial sweep deliberately keeps the PREVIOUS cached_at
        # (#1360/#1347), so a truncated fragment reads as stale here and is
        # re-fetched instead of being served as a fresh complete snapshot.
        cached_at = await self._db.repos.dialog_cache.get_cached_at(phone)
        age_sec = None
        if cached_at is not None:
            age_sec = (datetime.now(timezone.utc) - cached_at).total_seconds()
            if age_sec > self._dialogs_db_cache_ttl_sec and not allow_stale:
                logger.info(
                    "_get_db_cached_dialogs: stale cache for %s age=%.0fs > ttl=%.0fs, forcing refresh",
                    phone,
                    age_sec,
                    self._dialogs_db_cache_ttl_sec,
                )
                return None
        source = "stale_db_cache" if mark_degraded else "db_cache"
        if mode == "channels_only":
            filtered = [
                dict(dialog)
                for dialog in full_dialogs
                if dialog.get("channel_type") not in ("dm", "bot", "saved")
            ]
            if mark_degraded:
                filtered = self._mark_degraded_cached_dialogs(
                    filtered,
                    source=source,
                    age_sec=age_sec,
                )
            self._store_cached_dialogs(phone, mode, filtered)
            self._store_cached_dialogs(phone, "full", full_dialogs)
            return filtered
        self._store_cached_dialogs(phone, "full", full_dialogs)
        dialogs = [dict(dialog) for dialog in full_dialogs]
        if mark_degraded:
            dialogs = self._mark_degraded_cached_dialogs(
                dialogs,
                source=source,
                age_sec=age_sec,
            )
        return dialogs

    def _get_cached_dialogs(self, phone: str, mode: str) -> list[dict] | None:
        entry = self._dialogs_cache.get((phone, mode))
        if entry is not None:
            age = time.monotonic() - entry.fetched_at_monotonic
            if age <= self._dialogs_cache_ttl_sec:
                return [dict(dialog) for dialog in entry.dialogs]
            self._dialogs_cache.pop((phone, mode), None)

        if mode == "channels_only":
            full_entry = self._dialogs_cache.get((phone, "full"))
            if full_entry is not None:
                age = time.monotonic() - full_entry.fetched_at_monotonic
                if age > self._dialogs_cache_ttl_sec:
                    self._dialogs_cache.pop((phone, "full"), None)
                    return None
                filtered = [
                    dict(dialog)
                    for dialog in full_entry.dialogs
                    if dialog.get("channel_type") not in ("dm", "bot", "saved")
                ]
                self._store_cached_dialogs(phone, mode, filtered)
                return filtered
            return None
        return None

    def _store_cached_dialogs(self, phone: str, mode: str, dialogs: list[dict]) -> None:
        self._dialogs_cache[(phone, mode)] = DialogCacheEntry(
            fetched_at_monotonic=time.monotonic(),
            dialogs=[dict(dialog) for dialog in dialogs],
        )

    async def _get_cached_dialog(self, phone: str, dialog_id: int) -> dict | None:
        # dialog_cache stores bare-positive ids; a Telegram-marked
        # ``-100<bare>`` argument must still find the row (#1829).
        dialog_id = bare_channel_id(dialog_id)
        full_entry = self._dialogs_cache.get((phone, "full"))
        if full_entry is not None:
            age = time.monotonic() - full_entry.fetched_at_monotonic
            if age <= self._dialogs_cache_ttl_sec:
                for dialog in full_entry.dialogs:
                    if int(dialog.get("channel_id", 0)) == dialog_id:
                        return dict(dialog)
            else:
                self._dialogs_cache.pop((phone, "full"), None)
        return await self._db.repos.dialog_cache.get_dialog(phone, dialog_id)

    # ------------------------------------------------------------------ #
    # entity resolution
    # ------------------------------------------------------------------ #
    async def resolve_entity_with_warm(
        self,
        session: TelegramTransportSession | object,
        phone: str,
        peer: object,
        *,
        operation: str = "resolve_entity_with_warm",
        timeout: float = 30.0,
        warm_timeout: float = 60.0,
        use_input_entity: bool = False,
        reuse_warm_cache: bool = False,
    ) -> object:
        """Resolve a Telegram entity, warming the dialog cache once on a cache miss.

        A peer referenced by numeric id may not be in the cold entity cache yet
        (e.g. a freshly created group not in get_dialogs). The single source of
        truth for the warm-then-retry pattern: resolve → on (ValueError, TypeError)
        warm_dialog_cache() + mark_dialogs_fetched() → retry once. Flood-aware via
        run_with_flood_wait. Set use_input_entity=True to return an InputPeer
        (resolve_input_entity) instead of a full entity.
        """
        session = adapt_transport_session(session, disconnect_on_close=False, phone=phone, pool=self)
        if isinstance(peer, str):
            # A public post URL resolves its containing channel (#2251):
            # Telethon's parse_username accepts no t.me/<user>/<post> form.
            peer = normalize_post_link(peer)
        if use_input_entity:
            # Cache first (#1842): a known peer costs no request, so it skips
            # the username budget and the resolve-family flood check below.
            cached = await cached_input_peer(session, peer)
            if cached is not None:
                return cached
        resolver = session.resolve_input_entity if use_input_entity else session.resolve_entity
        is_live_username = self._is_live_username_peer(peer)

        async def _resolve(current_operation: str) -> object:
            if is_live_username:
                return await self.run_live_username_resolve(
                    lambda: resolver(peer),
                    phone=phone,
                    username=str(peer),
                    operation=current_operation,
                    logger_=logger,
                    timeout=timeout,
                )
            return await run_with_flood_wait(
                resolver(peer),
                operation=current_operation,
                phone=phone,
                pool=self,
                logger_=logger,
                timeout=timeout,
            )

        try:
            return await _resolve(operation)
        except (ValueError, TypeError) as exc:
            if isinstance(exc.__cause__, (UsernameNotOccupiedError, UsernameInvalidError)):
                # Telegram's definitive "nobody owns this name" answer (the
                # same cause collector_resolve._dead_username_code reads): the
                # name is in no dialog list either, so neither a by-id fetch
                # nor a sweep can find it.
                raise
            # A missing peer after a completed warm is not fixed by fetching
            # every dialog again for each channel in a bulk read — whoever the
            # caller is (#2000): the collector's by-id paths used to re-read the
            # whole list for every dead row until the rate gate refused.
            if self.is_dialogs_fetched(phone):
                # A complete sweep ran inside the TTL, so re-warming would
                # find nothing new — except a peer the account JOINED after
                # it (#1772). One bounded server-side fetch by bare id
                # answers exactly that, without a GetDialogs sweep; a miss
                # is now server-verified instead of assumed from the warm
                # flag. Test doubles may not carry the fetcher — the old
                # immediate raise stays their contract.
                fetcher = getattr(session, "fetch_peer_by_id", None)
                fetched = await fetcher(peer) if fetcher is not None else None
                if fetched is not None:
                    # The fetch persisted the entity into the session store,
                    # so the retry resolves like a post-warm retry.
                    return await _resolve(f"{operation}_after_fetch")
                raise
            cursors: dict[str, _DialogCursor] | None = None
            cursor: _DialogCursor | None = None
            previous_position = None
            if reuse_warm_cache:
                cursors = getattr(self, "_metadata_warm_cursors", None)
                if cursors is None:
                    cursors = self._metadata_warm_cursors = {}
                cursor = cursors.setdefault(phone, _DialogCursor())
                previous_position = (cursor.offset_id, cursor.offset_peer)

                async def warm():
                    async for dialog in session.stream_dialogs(**cursor.as_kwargs()):
                        _advance_cursor(cursor, dialog)

                warming = warm()
            else:
                warming = session.warm_dialog_cache()
            try:
                await run_with_flood_wait(
                    warming,
                    operation=f"{operation}_warm_dialog_cache",
                    phone=phone,
                    pool=self,
                    logger_=logger,
                    timeout=warm_timeout,
                )
            except asyncio.TimeoutError:
                if (
                    reuse_warm_cache
                    and cursor is not None
                    and (cursor.offset_id, cursor.offset_peer) != previous_position
                ):
                    # Yield the dispatcher after a productive timed chunk;
                    # the next receipt resumes from this saved page.
                    raise TelegramRateLimitedError(phone, "metadata_warm_resume", 1.0) from None
                raise
            except TelegramRateLimitedError as exc:
                logger.info(
                    "resolve_entity_with_warm(%s): proactive %s rate limit on %s; retry in %.1fs",
                    operation,
                    exc.category,
                    phone,
                    exc.retry_after_sec,
                )
                raise
            if reuse_warm_cache and cursors is not None:
                cursors.pop(phone, None)
            self.mark_dialogs_fetched(phone)
            return await _resolve(f"{operation}_after_warm")

    async def resolve_dialog_entity(
        self,
        session: TelegramTransportSession | object,
        phone: str,
        dialog_id: int,
        target_type: str | None = None,
        *,
        allow_warm: bool = True,
    ):
        session = adapt_transport_session(session, disconnect_on_close=False, phone=phone, pool=self)
        # Normalize once at the resolver boundary (#1829): the Telegram-marked
        # ``-100<bare>`` form must build ``PeerChannel(bare)``, not
        # ``PeerChannel(100<bare>)`` — a peer that exists nowhere and turns
        # every lookup into a miss (and every miss into a dialog sweep). The
        # existing helper strips exactly the marker and leaves bare ids of any
        # form untouched, incl. legacy small-group ids that start with 100.
        dialog_id = bare_channel_id(dialog_id)
        if target_type is None:
            dialog = await self._get_cached_dialog(phone, dialog_id)
            cached_type = str(dialog.get("channel_type") or "") if dialog else ""
            if cached_type in {"dm", "bot", "saved", "group"}:
                target_type = cached_type
        if target_type in ("dm", "bot", "saved"):
            peer = PeerUser(dialog_id)
        elif target_type == "group":
            # Legacy small groups are PeerChat, not PeerChannel.
            peer = PeerChat(abs(dialog_id))
        else:
            peer = PeerChannel(abs(dialog_id))
        # Cache first (#1842): the session store answers a known peer without a
        # request, so the lookup must not run under the gated resolve tag — a
        # resolve-family flood (#1832) would refuse it and block the write.
        cached = await cached_input_peer(session, peer)
        if cached is not None:
            return cached
        if allow_warm:
            try:
                return await self.resolve_entity_with_warm(
                    session,
                    phone,
                    peer,
                    operation="resolve_dialog_entity_peer",
                    use_input_entity=True,
                )
            except (ValueError, TypeError):
                pass
        else:
            # Cache-only probe (#1830): every candidate kind is checked
            # against the session store before ANY candidate may warm. A
            # miss here is a plain ValueError — no dialog sweep.
            try:
                return await run_with_flood_wait(
                    session.resolve_cached_input_entity(peer),
                    operation="resolve_dialog_entity_cached",
                    phone=phone,
                    pool=self,
                    logger_=logger,
                    timeout=30.0,
                )
            except (ValueError, TypeError):
                raise

        dialog = await self._get_cached_dialog(phone, dialog_id)
        username = dialog.get("username") if dialog else None
        if username:
            return await self.run_live_username_resolve(
                lambda: session.resolve_input_entity(username),
                operation="resolve_dialog_entity_username",
                phone=phone,
                username=str(username),
                logger_=logger,
                timeout=30.0,
            )

        return await run_with_flood_wait(
            session.resolve_input_entity(peer),
            operation="resolve_dialog_entity_peer_fallback",
            phone=phone,
            pool=self,
            logger_=logger,
            timeout=30.0,
        )

    async def resolve_channel(
        self,
        identifier: str,
        *,
        signal_gone: bool = False,
        numeric_fallback: str | None = None,
        channel_type: str | None = None,
        propagate_throttle: bool = False,
    ) -> dict | None:
        """Resolve channel by @username or t.me/ link. Returns dict with channel info.

        When ``signal_gone`` is True, a *definitive* not-found (username no longer
        occupied/invalid) returns the sentinel ``{"gone": True}`` instead of None,
        so callers like ``channel refresh-types`` can deactivate the channel — while
        a *transient* failure (timeout / flood / no client) still returns None and
        the channel is left active (audit #835/8). The sentinel carries ``code``
        — the name of Telegram's username error — when the lookup was a username
        Telethon reported vacant or invalid; the code rides along a gone or
        review sentinel answered by the ``numeric_fallback`` retry too, so a
        caller that keeps the row active can stamp it terminal (#2363).

        ``numeric_fallback`` guards against deactivating a *live* channel whose stored
        @username merely went stale: a ``UsernameNotOccupiedError`` only proves the
        username is no longer occupied, not that the channel row is dead — the channel
        keeps a stable numeric id and may have just renamed/dropped its @username. When
        the primary (username) resolution returns the gone sentinel and a distinct
        ``numeric_fallback`` is given, resolution is retried by that numeric id; only a
        *second* definitive not-found yields ``{"gone": True}``. A successful numeric
        resolution returns the live channel dict, so refresh-types leaves it active
        (#858 review).

        ChannelForbidden is NOT treated as gone: it is an access/permission error
        (the *resolving* account is not a member of a private/restricted channel),
        not a deletion — a genuinely deleted channel raises an exception. Resolution
        uses an arbitrary available account (no preferred-account routing), so a live
        private channel collectible via another account must NOT be deactivated just
        because this account can't see it (#858 review). It returns None -> SKIP.

        Raises:
            RuntimeError("no_client") — no connected/available Telegram accounts.
        """
        # A purely numeric identifier (channel has no @username) has no separate
        # username-gone signal to escalate from: route its first lookup through the
        # owning account directly, and treat an untrusted numeric miss as review
        # (uncertain → quarantine) rather than a silent skip (#875 redesign).
        primary_numeric = signal_gone and identifier.lstrip("-").isdigit()
        owner_phone = await self._owner_phone_for(identifier) if primary_numeric else None
        result = await self._resolve_channel_once(
            identifier,
            signal_gone=signal_gone,
            gone_phone=owner_phone,
            review_on_uncertain=primary_numeric,
            channel_type=channel_type,
            propagate_throttle=propagate_throttle,
        )
        # Stale-username guard: a gone-by-username verdict is not proof the channel is
        # dead — retry by the stable numeric id before signalling gone (#858 review).
        if (
            signal_gone
            and isinstance(result, dict)
            and result.get("gone")
            and numeric_fallback
            and numeric_fallback != identifier
        ):
            # The numeric retry may only CONFIRM gone when it runs on the account that
            # actually owns/collects the channel: a bare PeerChannel lookup on an
            # arbitrary account raises a *local* cache-miss ValueError (no cached
            # access_hash) that is indistinguishable from deletion, so confirming gone
            # from an arbitrary account would falsely deactivate a live channel that is
            # collected by a different account (#875 review). Route the retry through the
            # owning account; when the miss cannot be trusted as gone (owner unknown or
            # unavailable) the numeric lookup yields the review sentinel — the channel is
            # quarantined for human review instead of silently deactivated or skipped
            # (#875 redesign).
            retry_owner = await self._owner_phone_for(numeric_fallback)
            retry = await self._resolve_channel_once(
                numeric_fallback,
                signal_gone=signal_gone,
                gone_phone=retry_owner,
                review_on_uncertain=True,
                channel_type=channel_type,
                propagate_throttle=propagate_throttle,
            )
            code = result.get("code")
            if code and isinstance(retry, dict) and not retry.get("channel_id"):
                # Gone or uncertain by the id as well: the name's own verdict
                # rides along, so a caller that keeps the row active stamps it
                # with the code (#2363).
                return {**retry, "code": code}
            return retry
        return result

    async def _owner_phone_for(self, identifier: str) -> str | None:
        """Phone known to own/collect the numeric channel id, or None.

        Checks the in-memory channel→phone map first (populated by warm_all_dialogs),
        then the persisted preferred_phone. Returns None for a non-numeric identifier.
        """
        if not identifier.lstrip("-").isdigit():
            return None
        cid = bare_channel_id(int(identifier))
        phone = self.get_phone_for_channel(cid)
        if phone:
            return phone
        try:
            return await self._db.repos.channels.get_preferred_phone(cid)
        except Exception:
            logger.debug("resolve_channel: preferred_phone lookup failed for %d", cid, exc_info=True)
            return None

    async def _resolve_channel_once(
        self,
        identifier: str,
        *,
        signal_gone: bool = False,
        gone_phone: str | None = None,
        review_on_uncertain: bool = False,
        channel_type: str | None = None,
        propagate_throttle: bool = False,
    ) -> dict | None:
        gone: dict | None = {"gone": True} if signal_gone else None
        # When ``review_on_uncertain`` is set, an ambiguous numeric not-found (cache-miss
        # vs deletion) that cannot be trusted as gone is surfaced as a quarantine sentinel
        # instead of a silent None, so the channel is flagged for human review rather than
        # left invisibly active (#875 redesign). Only meaningful under signal_gone.
        review: dict | None = (
            {"review": True, "reason": "numeric_unresolved"}
            if signal_gone and review_on_uncertain
            else None
        )

        # Normalize post links: https://t.me/channel/123 → https://t.me/channel
        identifier = normalize_post_link(identifier)

        # Use PeerChannel for numeric IDs so Telethon treats them as channels, not users.
        # Strip the Bot-API -100 prefix for negative ids (mirror resolve_any_entity) so a
        # -100<bare> input resolves the correct peer, not PeerChannel(100<bare>). Stored
        # channel_id is bare-positive, but a caller may still pass a -100-style string.
        numeric_peer = identifier.lstrip("-").isdigit()
        if numeric_peer:
            if channel_type == "group":
                # Legacy small groups are PeerChat, not PeerChannel (same rule as
                # collector_resolve._peer_for_channel_type) — resolving their id
                # as PeerChannel raises even for a member account (#1765 review).
                peer = PeerChat(abs(int(identifier)))
            else:
                peer = PeerChannel(bare_channel_id(int(identifier)))
        else:
            peer = identifier

        # A numeric not-found may be trusted as "gone" ONLY when this lookup runs on the
        # account that owns the channel (gone_phone) — an arbitrary account's bare-peer
        # miss is just a local cache-miss, not a deletion (#875 review).
        gone_trusted = numeric_peer and gone_phone is not None

        last_flood_error: HandledFloodWaitError | None = None
        used_owner = False
        for _attempt in range(3):
            if gone_phone is not None:
                result = await self.get_client_by_phone(gone_phone)
                if not result:
                    if propagate_throttle:
                        # Abort only when the WHOLE pool is flooded; a single
                        # unavailable owner must fall through to the review
                        # sentinel so the caller can still resolve by other
                        # means (e.g. a username fallback that needs no
                        # membership — #1769 review).
                        availability = await self.get_stats_availability()
                        if availability.state == "all_flooded":
                            raise AllCollectionClientsFloodedError(
                                cast(int, availability.retry_after_sec),
                                cast(datetime, availability.next_available_at_utc),
                                accounts=availability.accounts,
                            )
                    # The owning account is unavailable (flood/disconnected): we cannot
                    # trustworthily confirm gone, so do NOT deactivate. Flag for review
                    # (uncertain) instead of a silent skip when asked (#875 redesign).
                    logger.info(
                        "resolve_channel: owner account for '%s' unavailable; not confirming gone",
                        identifier,
                    )
                    return review
                used_owner = True
            else:
                # The lookup ruler (#1889) on the first pick too (#2059):
                # only the account-wide flood and the lookup's own families
                # block — a pause on an unrelated read family (history) does
                # not refuse a username resolve.
                result = await self.get_available_client(block_families=LOOKUP_FAMILIES)
            if not result:
                # The report judges by the pick's own ruler (#1879/#1889): what
                # blocks the lookup is what the refusal names.
                availability = await self.get_stats_availability(block_families=LOOKUP_FAMILIES)
                if propagate_throttle:
                    if availability.state == "all_flooded":
                        raise AllCollectionClientsFloodedError(
                            cast(int, availability.retry_after_sec),
                            cast(datetime, availability.next_available_at_utc),
                            accounts=availability.accounts,
                        )
                if last_flood_error is not None:
                    raise last_flood_error
                if availability.state == "all_flooded" and availability.next_available_at_utc is not None:
                    # Accounts exist but every one of them is paused for this
                    # lookup: a reason with a deadline (#2059), not "no
                    # accounts" — the account-wide flood and the lookup's own
                    # families are all that can hold it back.
                    phone, _, sources = availability.accounts[0]
                    retry_after = cast(int, availability.retry_after_sec)
                    logger.warning(
                        "resolve_channel: username lookup deferred for '%s': %s (%s) until %s",
                        identifier,
                        phone,
                        sources,
                        availability.next_available_at_utc.isoformat(),
                    )
                    raise TelegramRateLimitedError(
                        phone,
                        "resolve",
                        retry_after,
                        message=(
                            f"username resolve deferred: every connected account is paused by the "
                            f"local flood guard ({sources}) until "
                            f"{availability.next_available_at_utc.isoformat()}; retry in {retry_after}s"
                        ),
                    )
                logger.warning("resolve_channel: no available client for '%s'", identifier)
                raise RuntimeError("no_client")
            session, phone = result
            try:
                entity = await self.resolve_entity_with_warm(
                    session, phone, peer, operation="resolve_channel", reuse_warm_cache=propagate_throttle,
                )
                if isinstance(entity, ChannelForbidden):
                    # Access denied for THIS account, not a deletion — never deactivate
                    # (the channel may be live and collectible via another account). #858
                    return None
                if not hasattr(entity, "title"):
                    logger.info("resolve_channel: '%s' is a user, not a channel/group", identifier)
                    return None
                channel_type, deactivate = self._classify_entity(entity)
                # Self-heal the channel→phone map: remember the account that just
                # resolved this channel so the next pass routes there directly. Mirrors
                # fetch_channel_meta — only on the gone-detection path (signal_gone), where
                # owner routing matters; a plain lookup stays side-effect-free.
                if signal_gone and numeric_peer:
                    await self.remember_channel_phone(
                        bare_channel_id(int(identifier)), phone, force=not used_owner
                    )
                channel_entity = cast(_ChannelEntity, entity)
                return {
                    "channel_id": channel_entity.id,
                    "title": channel_entity.title,
                    "username": getattr(entity, "username", None),
                    "channel_type": channel_type,
                    "deactivate": deactivate,
                    "created_at": getattr(entity, "date", None),
                }
            except asyncio.TimeoutError:
                logger.warning("resolve_channel: get_entity timed out for '%s'", identifier)
                return None
            except HandledFloodWaitError as exc:
                if propagate_throttle:
                    raise
                last_flood_error = exc
                logger.info(
                    "resolve_channel: rotating client after flood wait for '%s': %s",
                    identifier,
                    exc.info.detail,
                )
                continue
            except (UsernameNotOccupiedError, UsernameInvalidError) as e:
                logger.warning("resolve_channel: username not found '%s': %s", identifier, e)
                # The error name tells an invalid name (terminal, #1787) from a vacant one.
                return {**gone, "code": type(e).__name__} if gone else None
            except ChannelPrivateError as e:
                # Access denied for THIS account, not a deletion — never deactivate
                # (the channel may be live and collectible via another account). #858
                logger.info("resolve_channel: access denied for '%s': %s", identifier, e)
                # If the routed owner account lost access, its mapping is stale — drop it
                # so the next pass rediscovers a working account (mirror fetch_channel_meta).
                if used_owner and numeric_peer:
                    await self.forget_channel_phone(
                        bare_channel_id(int(identifier)), only_if_phone=phone
                    )
                return None
            except (ChannelInvalidError, ValueError, TypeError) as e:
                # A vacant name leaves Telethon's get_entity as a ValueError chained
                # from UsernameNotOccupiedError: the typed arm above, in the shape it
                # has live (#2317). The same definitive not-found, read off the cause.
                username_code = _dead_username_code(e)
                if username_code is not None:
                    logger.warning("resolve_channel: username not found '%s': %s", identifier, e)
                    return {**gone, "code": username_code} if gone else None
                # A numeric peer that Telethon cannot resolve raises a plain
                # ValueError("Could not find the input entity ...") / ChannelInvalidError.
                # This confirms "gone" ONLY when the lookup ran on the OWNING account
                # (gone_trusted): there, a post-warm miss means the channel is really
                # deleted. On an arbitrary account the same ValueError is just a local
                # cache-miss (no cached access_hash) and must NOT deactivate a live
                # channel collected elsewhere (#875 review) — surface it for human review
                # instead of a silent skip. A username peer always keeps the old None
                # (transient/parse error). A gone-by-name verdict riding into this
                # numeric fallback does not lower the bar (#2344/#2317 review): a
                # ValueError("Request was unsuccessful …") on the owner is an
                # exhausted transient request, not a peer miss — the collector's
                # _transient_miss rule — and deactivating on it would kill a live
                # channel; the uncertain verdict surfaces instead.
                logger.warning("resolve_channel: could not resolve '%s': %s", identifier, e)
                if gone_trusted and not _transient_miss(e):
                    return gone
                return review if numeric_peer else None
            except TelegramRateLimitedError as exc:
                if propagate_throttle:
                    raise
                logger.info(
                    "resolve_channel: proactive %s rate limit for '%s' on %s; retry in %.1fs, rotating client",
                    exc.category,
                    identifier,
                    phone,
                    exc.retry_after_sec,
                )
                continue
            except Exception as e:
                logger.warning("resolve_channel: failed to resolve '%s': %s", identifier, error_text(e), exc_info=True)
                return None
            finally:
                await self.release_client(phone)
        if last_flood_error is not None:
            logger.warning("resolve_channel: all clients flood-waited for '%s'", identifier)
            raise last_flood_error
        logger.warning("resolve_channel: all attempts failed for '%s' (no available clients)", identifier)
        return None

    async def resolve_any_entity(self, identifier: str, phone: str | None = None) -> dict | None:
        """Resolve any Telegram entity by @username, t.me/ link, or numeric ID.

        Unlike resolve_channel, this returns users, bots, channels, groups, and mini-apps.
        If phone is given, tries that account first, then falls back to any available client.
        Returns dict with channel_id, title, username, channel_type or None on failure.

        Raises:
            HandledFloodWaitError, TelegramRateLimitedError — every attempt was refused
                (a local guard or Telegram's flood wait). A refusal is not a miss: it
                leaves as itself, with its deadline (#2150).
            asyncio.TimeoutError, ConnectionError — the lookup could not complete (a
                stalled warm-up, a serialized transport failure). A failed lookup is
                not a miss either: it leaves as itself (#2236).
            RuntimeError("no_client") — no connected/available Telegram account.
        """
        identifier = normalize_post_link(identifier)
        if identifier.lstrip("-").isdigit():
            raw_id = int(identifier)
            if raw_id > 0:
                # Positive IDs are users/bots
                peer: str | PeerChannel | PeerUser = PeerUser(raw_id)
            else:
                # Negative IDs are groups/channels in Bot API format (-100XXXXXXXXX).
                # Strip the -100 prefix to get the Telethon MTProto channel ID.
                str_abs = str(abs(raw_id))
                channel_id = int(str_abs[3:]) if str_abs.startswith("100") else abs(raw_id)
                peer = PeerChannel(channel_id)
        else:
            peer = identifier

        async def _get_client() -> tuple[TelegramTransportSession, str] | None:
            if phone:
                result = await self.get_client_by_phone(phone)
                if result:
                    return result
            return await self.get_available_client()

        # A refusal waits for the end of the rotation: the next account may
        # answer. Only when every attempt was refused does it leave as itself —
        # a lookup a local guard held back is not a miss (#2150).
        last_refusal: HandledFloodWaitError | TelegramRateLimitedError | None = None
        for _attempt in range(3):
            result = await _get_client()
            if not result:
                if last_refusal is not None:
                    raise last_refusal
                raise RuntimeError("no_client")
            session, used_phone = result
            try:
                entity = await self.resolve_entity_with_warm(
                    session, used_phone, peer, operation="resolve_any_entity"
                )
                if isinstance(entity, ChannelForbidden):
                    return None
                return self._entity_to_dict(entity)
            except (asyncio.TimeoutError, ConnectionError) as exc:
                # A warm-up or resolve that could not finish is not a miss (#2236):
                # the transport failure leaves as itself and the caller surfaces it
                # as the diagnostic — a retry after recovery resolves the same id.
                logger.warning("resolve_any_entity: %s for '%s'", error_text(exc), identifier)
                raise
            except HandledFloodWaitError as exc:
                last_refusal = exc
                continue
            except (UsernameNotOccupiedError, UsernameInvalidError, ValueError) as e:
                # An entity Telethon cannot find — a definitive miss (#2150). Its
                # get_entity answers with a plain ValueError, never the typed error: a
                # name nobody holds leaves the client as `No user has "…" as username`,
                # chained from UsernameNotOccupiedError (the typed errors stay in the
                # arm for a transport that raises them itself), a name it cannot parse
                # as `Cannot find any entity corresponding to …`, a numeric peer still
                # unknown after the warm as `Could not find the input entity for …`.
                # An ordinary miss is one line, never a traceback (#2317).
                logger.warning("resolve_any_entity: could not resolve '%s': %s", identifier, error_text(e))
                return None
            except TelegramRateLimitedError as exc:
                logger.info(
                    "resolve_any_entity: proactive %s rate limit for '%s' on %s; retry in %.1fs, rotating client",
                    exc.category,
                    identifier,
                    used_phone,
                    exc.retry_after_sec,
                )
                last_refusal = exc
                continue
            except Exception as e:
                logger.warning(
                    "resolve_any_entity: failed to resolve '%s': %s", identifier, error_text(e), exc_info=True
                )
                return None
            finally:
                await self.release_client(used_phone)
        if last_refusal is not None:
            raise last_refusal
        return None

    def _entity_to_dict(self, entity) -> dict:
        """Map a resolved Telegram entity to the resolve_any_entity result dict."""
        if hasattr(entity, "title"):
            # Channel or Chat
            channel_type, deactivate = self._classify_entity(entity)
            return {
                "channel_id": entity.id,
                "title": entity.title,
                "username": getattr(entity, "username", None),
                "channel_type": channel_type,
                "deactivate": deactivate,
            }
        # User or Bot
        first = getattr(entity, "first_name", "") or ""
        last = getattr(entity, "last_name", "") or ""
        title = (first + " " + last).strip() or str(entity.id)
        is_bot = getattr(entity, "bot", False)
        return {
            "channel_id": entity.id,
            "title": title,
            "username": getattr(entity, "username", None),
            "channel_type": "bot" if is_bot else "dm",
            "deactivate": False,
        }

    @staticmethod
    def _classify_entity(entity) -> tuple[str, bool]:
        """Return (channel_type, deactivate) for a Telegram channel/group entity."""
        if getattr(entity, "scam", False):
            channel_type = "scam"
        elif getattr(entity, "fake", False):
            channel_type = "fake"
        elif getattr(entity, "restricted", False):
            channel_type = "restricted"
        elif getattr(entity, "monoforum", False):
            channel_type = "monoforum"
        elif getattr(entity, "forum", False):
            channel_type = "forum"
        elif getattr(entity, "gigagroup", False):
            channel_type = "gigagroup"
        elif getattr(entity, "megagroup", False):
            channel_type = "supergroup"
        elif getattr(entity, "broadcast", False):
            channel_type = "channel"
        else:
            channel_type = "group"
        return channel_type, channel_type in ("scam", "fake", "restricted")

    async def fetch_channel_meta(
        self, channel_id: int, channel_type: str | None, *, propagate_throttle: bool = False
    ) -> dict | None:
        """Fetch about, linked_chat_id, has_comments for a channel or group.

        Channels/supergroups go through GetFullChannel; legacy basic groups go
        through GetFullChat (PeerChat peer, #1765 review) — their ``about`` is
        real data, while linked_chat_id/has_comments don't apply and come back
        as None/False. Returns dict with keys: about, linked_chat_id,
        has_comments. Returns None on failure.
        """
        is_group = channel_type == "group"

        # Route to the account that can actually see this (possibly private)
        # channel instead of a random available one (#808). Mirrors
        # Collector._collect_channel: in-memory map → DB preferred_phone →
        # wait_for_warm → fall back to any available client.
        db_preferred: str | None = None
        preferred = self.get_phone_for_channel(channel_id)
        if not preferred:
            try:
                db_preferred = await self._db.repos.channels.get_preferred_phone(channel_id)
            except Exception:
                logger.debug(
                    "fetch_channel_meta: failed to read preferred_phone for channel_id %s",
                    channel_id,
                    exc_info=True,
                )
            preferred = db_preferred
        if not preferred and self.is_warming():
            await self.wait_for_warm(timeout=30.0)
            preferred = self.get_phone_for_channel(channel_id)

        used_preferred = False
        result = None
        if preferred:
            result = await self.get_client_by_phone(preferred)
            used_preferred = result is not None
        if result is None:
            result = await self.get_available_client()
        if not result:
            if propagate_throttle:
                availability = await self.get_stats_availability()
                if availability.state == "all_flooded":
                    raise AllCollectionClientsFloodedError(
                        cast(int, availability.retry_after_sec),
                        cast(datetime, availability.next_available_at_utc),
                        accounts=availability.accounts,
                    )
            logger.warning("fetch_channel_meta: no available client for channel_id %s", channel_id)
            return None

        session, phone = result
        session = adapt_transport_session(session, disconnect_on_close=False, phone=phone, pool=self)
        try:
            entity = await self.resolve_entity_with_warm(
                session,
                phone,
                PeerChat(abs(channel_id)) if is_group else PeerChannel(channel_id),
                operation="fetch_channel_meta",
                reuse_warm_cache=propagate_throttle,
            )
            resolved = cast(_ChannelEntity, entity)
            full = await run_with_flood_wait(
                session.fetch_full_chat(resolved.id)
                if is_group
                else session.fetch_full_channel(resolved),
                operation="fetch_channel_meta_full",
                phone=phone,
                pool=self,
                logger_=logger,
                timeout=30.0,
            )
            about = full.full_chat.about if full and full.full_chat else None
            # ChatFull has no linked_chat_id — getattr keeps groups at None/False.
            linked_chat_id = (
                getattr(full.full_chat, "linked_chat_id", None)
                if full and full.full_chat and not is_group
                else None
            )
            has_comments = linked_chat_id is not None
            # Self-heal the channel→phone map on success: remember which account
            # resolved this channel so the next bulk pass routes there directly.
            # When we fell back to a different account than the stored preferred,
            # that preferred was stale/unavailable — force-update the DB to the
            # account that just confirmably worked. When we used the preferred
            # account, just fill the DB if it was empty (the warm_all_dialogs gate).
            await self.remember_channel_phone(
                channel_id,
                phone,
                known_preferred=db_preferred,
                force=not used_preferred,
            )
            return {
                "about": about,
                "linked_chat_id": linked_chat_id,
                "has_comments": has_comments,
            }
        except asyncio.TimeoutError:
            logger.warning(
                "fetch_channel_meta: get_entity timed out for channel_id %s", channel_id
            )
            return None
        except HandledFloodWaitError as exc:
            if propagate_throttle:
                raise
            logger.info(
                "fetch_channel_meta: flood wait for channel_id %s: %s",
                channel_id,
                exc.info.detail,
            )
            return None
        except (ChannelPrivateError, ChatAdminRequiredError):
            logger.debug(
                "fetch_channel_meta: access denied for channel_id %s (expected for private channels)",
                channel_id,
            )
            # If the preferred account lost access, drop the stale mapping so the
            # next pass rediscovers. Leave it alone on the available-client path —
            # we'd be erasing a good record on a guess. Clear the DB only if it
            # still points at the account that just failed (the in-memory map may
            # be stale while the DB holds a different, valid account).
            if used_preferred:
                await self.forget_channel_phone(channel_id, only_if_phone=phone)
            return None
        except (ValueError, TypeError):
            # Telethon raises ValueError("Could not find the input entity ...")
            # when no warmed account can resolve the peer. Not unexpected during
            # bulk passes — keep it at DEBUG so it doesn't drown the logs (#808).
            logger.debug(
                "fetch_channel_meta: entity unresolved for channel_id %s "
                "(not in any warmed account)",
                channel_id,
            )
            # A stored preferred phone that can no longer resolve the entity is
            # stale (membership change) — clear it so the next pass rediscovers
            # instead of pinning the same dead account (Codex review on #809).
            # Clear the DB only if it still matches the failed account.
            if used_preferred:
                await self.forget_channel_phone(channel_id, only_if_phone=phone)
            return None
        except TelegramRateLimitedError as exc:
            if propagate_throttle:
                raise
            logger.info(
                "fetch_channel_meta: proactive %s rate limit for channel_id %s; retry in %.1fs",
                exc.category,
                channel_id,
                exc.retry_after_sec,
            )
            return None
        except Exception as e:
            logger.warning(
                "fetch_channel_meta: failed to fetch full meta for channel_id %s: %s",
                channel_id,
                error_text(e),
                exc_info=True,
            )
            return None
        finally:
            await self.release_client(phone)

    # ------------------------------------------------------------------ #
    # dialog fetching
    # ------------------------------------------------------------------ #
    async def get_dialogs_for_phone(
        self,
        phone: str,
        include_dm: bool = False,
        mode: str = "channels_only",
        refresh: bool = False,
    ) -> list[dict]:
        """Get all dialogs for a specific connected account."""
        cache_mode = "full" if include_dm or mode == "full" else "channels_only"
        if refresh:
            logger.info(
                "get_dialogs_for_phone: manual refresh for %s mode=%s",
                phone,
                cache_mode,
            )
        else:
            cached = self._get_cached_dialogs(phone, cache_mode)
            if cached is not None:
                logger.info(
                    "get_dialogs_for_phone: cache hit for %s mode=%s count=%d",
                    phone,
                    cache_mode,
                    len(cached),
                )
                return cached
            db_cached = await self._get_db_cached_dialogs(phone, cache_mode)
            if db_cached is not None:
                logger.info(
                    "get_dialogs_for_phone: db cache hit for %s mode=%s count=%d",
                    phone,
                    cache_mode,
                    len(db_cached),
                )
                return db_cached
            logger.info(
                "get_dialogs_for_phone: cache miss for %s mode=%s source=telegram",
                phone,
                cache_mode,
            )

        stale_cached = await self._get_db_cached_dialogs(
            phone,
            cache_mode,
            allow_stale=True,
            mark_degraded=True,
        )
        if not isinstance(getattr(self, "_dialog_refresh_tasks", None), dict):
            self._dialog_refresh_tasks = {}
        key = (phone, cache_mode)
        task = self._dialog_refresh_tasks.get(key)
        if task is None or task.done():
            task = asyncio.create_task(
                self._fetch_dialogs_for_phone(phone, include_dm, mode, cache_mode)
            )
            self._dialog_refresh_tasks[key] = task
        else:
            logger.info("get_dialogs_for_phone: joining in-flight refresh for %s mode=%s", phone, cache_mode)
        try:
            result = await task
            # A flood/rate-limit can stop the first pass before Telegram yields
            # any dialogs. In that case the fetch returns an empty partial
            # result, so hand back the stale snapshot rather than making a
            # previously populated account look empty (#1379).
            if (
                isinstance(result, DialogFetchResult)
                and result.partial
                and not result
                and stale_cached is not None
            ):
                logger.warning(
                    "get_dialogs_for_phone: degraded stale cache for %s mode=%s after empty partial sweep "
                    "-- dialog_cache was NOT updated",
                    phone,
                    cache_mode,
                )
                return DialogFetchResult(stale_cached, partial=True, saved=result.saved)
            return result
        except Exception as exc:
            # Flood waits must reach the command dispatcher so it can persist
            # the deadline and retry the refresh, rather than recording a
            # successful empty result while leaving the cache stale.
            if isinstance(exc, (HandledFloodWaitError, TelegramRateLimitedError)):
                raise
            if stale_cached is not None:
                # Log the exception itself, not just its class name: this branch
                # swallows the only evidence of why a live sweep died, and a bare
                # "after ValueError" is not diagnosable from production logs.
                logger.warning(
                    "get_dialogs_for_phone: degraded stale cache for %s mode=%s after %s: %s "
                    "-- dialog_cache was NOT updated",
                    phone,
                    cache_mode,
                    type(exc).__name__,
                    exc,
                    exc_info=True,
                )
                # The live fetch died (FloodWait, network, ...) and we are handing
                # back a STALE snapshot. Flag it exactly like a partial refresh so
                # callers never report "refreshed: N total" over untouched cache
                # (#1350: the flood path bypassed the partial flag and stayed silent).
                return DialogFetchResult(stale_cached, partial=True)
            if isinstance(exc, RuntimeError) and str(exc) == "no_client":
                return []
            raise
        finally:
            if self._dialog_refresh_tasks.get(key) is task and task.done():
                self._dialog_refresh_tasks.pop(key, None)

    async def _flush_dialog_chunk(self, phone: str, pending: list[dict]) -> int:
        """Persist accumulated dialogs mid-sweep so progress survives an abort.

        Returns how many rows were actually written, so callers can report the
        truth rather than the length of whatever list they happen to hold: a
        ``channels_only`` sweep never fills ``pending`` at all, and a degraded
        result carries the OLD cache. Both used to be announced as "saved".

        Failures are logged, never raised: losing a chunk is bad, losing the
        whole sweep because the write failed is worse.
        """
        if not pending:
            return 0
        chunk = list(pending)
        pending.clear()
        try:
            await self._db.repos.dialog_cache.upsert_dialogs(phone, chunk)
            return len(chunk)
        except Exception:
            logger.warning(
                "_flush_dialog_chunk: upsert failed for %s (%d rows)",
                phone,
                len(chunk),
                exc_info=True,
            )
            return 0

    async def _load_sweep_resume(
        self, phone: str, cache_mode: str
    ) -> tuple[_DialogCursor, list[dict]] | None:
        """The saved boundary of this account's interrupted full sweep (#2272), and the rows saved before it.

        The CLI advises rerunning `dialogs refresh` after a blocking flood; the
        rerun is a new process whose sweep would otherwise start at offset 0
        and re-read every page the interrupted pass already saved. Only the
        full sweep persists partial rows, so only it resumes. A boundary older
        than the TTL is discarded: dialogs joined since the interrupted pass
        sit ahead of it, and resuming would silently skip them. Best effort: a
        sweep that cannot read its resume state starts fresh.
        """
        if cache_mode != "full":
            return None
        try:
            row = await self._db.repos.dialog_cache.get_sweep_cursor(phone)
            if row is None:
                return None
            updated = parse_utc_datetime(row.get("updated_at") or "")
            if (
                updated is not None
                and (datetime.now(timezone.utc) - updated).total_seconds()
                > DIALOG_SWEEP_RESUME_TTL_SEC
            ):
                await self._db.repos.dialog_cache.clear_sweep_cursor(phone)
                return None
            cursor = _cursor_from_payload(row)
            if cursor is None:
                return None
            head = await self._db.repos.dialog_cache.list_dialogs(phone)
            if not head:
                # The rows the boundary was saving are gone (cache-clear): the
                # boundary alone resumes nothing.
                await self._db.repos.dialog_cache.clear_sweep_cursor(phone)
                return None
            return cursor, head
        except Exception:
            logger.debug(
                "get_dialogs_for_phone: cannot read sweep resume state for %s",
                phone,
                exc_info=True,
            )
            return None

    async def _store_sweep_boundary(self, phone: str, snapshot: DialogSnapshotWriter) -> None:
        """Persist the boundary a partial sweep stopped at (#2272).

        A completed snapshot replaces the cache wholesale — ``replace_dialogs``
        retires the boundary in its transaction — so only the partial path
        writes here. Best effort: losing a boundary costs a re-read next run,
        never a wrong result.
        """
        if snapshot.cache_mode != "full":
            return
        cursor = snapshot.cursor
        if cursor is None or cursor.is_start:
            return
        payload = _cursor_payload(cursor)
        if payload is None:
            return
        try:
            await self._db.repos.dialog_cache.save_sweep_cursor(phone, payload)
        except Exception:
            logger.warning(
                "get_dialogs_for_phone: could not save the sweep boundary for %s",
                phone,
                exc_info=True,
            )

    async def _sweep_dialogs_for_phone(
        self, session: TelegramTransportSession, acquired_phone: str, *,
        include_dm: bool, mode: str, snapshot: DialogSnapshotWriter, started_at: float,
        resume: tuple[_DialogCursor, list[dict]] | None = None,
    ) -> None:
        """Traverse resumable pages under the existing pass and total budgets."""
        stats = snapshot.stats
        items = snapshot.items
        cursor = resume[0] if resume is not None else _DialogCursor()
        # A resumed sweep seeds the ids the interrupted pass already saved, so
        # the boundary page it re-reads drops the overlap instead of writing
        # the head rows twice into the completed snapshot (#2272).
        seen_ids: set[int] = (
            {int(row["channel_id"]) for row in resume[1] if isinstance(row["channel_id"], int)}
            if resume is not None
            else set()
        )
        try:
            me = await session.fetch_me()
            my_id: int | None = me.id
        except Exception:
            my_id = None


        async def _iter() -> None:
            async for dialog in session.stream_dialogs(**cursor.as_kwargs()):
                stats.raw_dialogs += 1
                entity = dialog.entity
                # Advance BEFORE any filtering: the sweep position must not
                # depend on whether this dialog ends up in ``items``.
                _advance_cursor(cursor, dialog)
                entity_id = getattr(entity, "id", None)
                if entity_id in seen_ids:
                    # Resuming re-reads the boundary page; drop the overlap.
                    continue
                if isinstance(entity_id, int):
                    seen_ids.add(entity_id)
                if dialog.is_channel or dialog.is_group:
                    channel_type, deactivate = self._classify_entity(entity)
                    if channel_type in (
                        "channel",
                        "monoforum",
                        "scam",
                        "fake",
                        "restricted",
                    ):
                        stats.channels += 1
                    if channel_type in ("supergroup", "group", "gigagroup", "forum"):
                        stats.groups += 1
                    await snapshot.record(
                        {
                            "channel_id": entity.id,
                            "title": dialog.title,
                            "username": getattr(entity, "username", None),
                            "channel_type": channel_type,
                            "deactivate": deactivate,
                            "is_own": getattr(entity, "creator", False),
                            "created_at": getattr(entity, "date", None),
                        }
                    )
                elif include_dm or mode == "full":
                    is_bot = getattr(entity, "bot", False)
                    is_saved = my_id is not None and entity.id == my_id
                    if is_bot:
                        stats.bots += 1
                    else:
                        stats.dms += 1
                    await snapshot.record(
                        {
                            "channel_id": entity.id,
                            "title": "Избранное (Saved Messages)" if is_saved else dialog.title,
                            "username": getattr(entity, "username", None),
                            "channel_type": "saved" if is_saved else ("bot" if is_bot else "dm"),
                            "deactivate": False,
                            "is_own": False,
                            "created_at": getattr(entity, "date", None),
                            # DM recovery reads a never-archived dialog only if it is newer.
                            "last_message_date": getattr(dialog, "date", None),
                        }
                    )

        def _guarded_pass() -> Any:
            """Build one pass as a Task rather than a bare coroutine.

            run_with_flood_wait_retry evaluates the factory as a call
            ARGUMENT, so anything raising before the await -- the rate-limit
            gate, or a patched wait_for -- would leave a bare coroutine
            unawaited ("coroutine was never awaited"). A Task is always
            owned by the loop and gets cancelled instead of leaking.
            """
            return asyncio.ensure_future(_iter())

        deadline = started_at + DIALOG_FETCH_TOTAL_BUDGET_SEC
        while True:
            remaining_budget = deadline - time.perf_counter()
            if remaining_budget <= 0:
                stats.partial = True
                logger.warning(
                    "get_dialogs_for_phone: sweep budget exhausted for %s before pass (%d dialogs)",
                    acquired_phone,
                    len(items),
                )
                break
            stats.passes += 1
            seen_before = len(seen_ids)
            try:
                # _iter is passed as a FACTORY (via _guarded_pass): a retried
                # pass restarts from the cursor, not from the beginning.
                # The retry helper's timeout and transient-wait budget are
                # per invocation. Bound the whole invocation as well, so a
                # retry cannot spend another pass timeout plus its wait
                # budget after the sweep's total deadline (#1379).
                pass_timeout = min(DIALOG_FETCH_PASS_TIMEOUT_SEC, remaining_budget)
                retry_budget = min(
                    TRANSIENT_FLOOD_WAIT_RETRY_BUDGET_SEC,
                    max(0, int(remaining_budget)),
                )
                async with asyncio.timeout(remaining_budget):
                    await run_with_flood_wait_retry(
                        _guarded_pass,
                        operation="get_dialogs_for_phone",
                        phone=acquired_phone,
                        pool=self,
                        logger_=logger,
                        timeout=pass_timeout,
                        transient_wait_budget_sec=retry_budget,
                    )
                if stats.passes > 1 and len(seen_ids) == seen_before:
                    # A resumed pass that yields nothing new has not proven
                    # the sweep is complete -- it only proves this pass got
                    # nowhere. Claiming success here would let a truncated
                    # snapshot overwrite the cache as if it were full.
                    logger.warning(
                        "get_dialogs_for_phone: resumed pass returned nothing new for %s; "
                        "keeping the sweep partial (%d dialogs)",
                        acquired_phone,
                        len(items),
                    )
                    break
                stats.partial = False
                break
            except asyncio.TimeoutError:
                stats.partial = True
                reason = "timeout"
            except TelegramRateLimitedError as exc:
                # Our own gate refused the next pass. DIALOGS_SPEC allows a
                # single stream_dialogs per minute and slots cannot be
                # reserved beyond max_calls, so this is expected once the
                # sweep needs a second pass. Stop and keep what we have --
                # the caller reruns refresh, which is why the partial
                # warning says exactly that.
                stats.partial = True
                logger.info(
                    "get_dialogs_for_phone: next pass rate-limited for %s "
                    "(retry in %.1fs); keeping %d dialogs",
                    acquired_phone,
                    exc.retry_after_sec,
                    len(items),
                )
                break
            except HandledFloodWaitError as exc:
                stats.partial = True
                reason = f"flood_wait:{exc.info.wait_seconds}s"
                if not is_transient_flood_wait_seconds(exc.info.wait_seconds):
                    logger.warning(
                        "get_dialogs_for_phone: blocking %s for %s after %d dialogs; "
                        "keeping partial progress",
                        reason,
                        acquired_phone,
                        len(items),
                    )
                    break

            if cursor.is_start or len(seen_ids) == seen_before:
                # Nothing new came back — resuming again would spin forever.
                logger.warning(
                    "get_dialogs_for_phone: no progress after %s for %s (%d dialogs)",
                    reason,
                    acquired_phone,
                    len(items),
                )
                break
            if stats.passes >= DIALOG_FETCH_MAX_PASSES or time.perf_counter() >= deadline:
                logger.warning(
                    "get_dialogs_for_phone: sweep budget exhausted for %s after %s "
                    "(passes=%d, %d dialogs)",
                    acquired_phone,
                    reason,
                    stats.passes,
                    len(items),
                )
                break
            stats.resumed = True
            logger.info(
                "get_dialogs_for_phone: resuming %s after %s (pass %d, %d dialogs so far)",
                acquired_phone,
                reason,
                stats.passes,
                len(items),
            )
        # The position every exit left the sweep at (#2272): the caller saves it
        # when the sweep ended partial, so the next process resumes from here.
        snapshot.cursor = cursor

    async def _fetch_dialogs_for_phone(
        self,
        phone: str,
        include_dm: bool,
        mode: str,
        cache_mode: str,
    ) -> list[dict]:
        result = await self.get_client_by_phone(phone)
        if not result:
            raise RuntimeError("no_client")
        session, acquired_phone = result
        session = adapt_transport_session(session, disconnect_on_close=False, phone=acquired_phone, pool=self)
        started_at = time.perf_counter()
        stats = DialogFetchStats()
        snapshot = DialogSnapshotWriter(
            cast("ClientPool", self), acquired_phone, cache_mode, stats, chunk_size=DIALOG_FETCH_UPSERT_CHUNK
        )
        try:
            resume = await self._load_sweep_resume(acquired_phone, cache_mode)
            if resume is not None:
                # #2272: the head the interrupted pass saved is part of the
                # completed snapshot; the tail streams after the boundary. The
                # rows go into items directly — they are already persisted and
                # must not re-upsert.
                snapshot.items.extend(resume[1])
            await self._sweep_dialogs_for_phone(
                session, acquired_phone, include_dm=include_dm, mode=mode,
                snapshot=snapshot, started_at=started_at, resume=resume,
            )
            elapsed_ms = int((time.perf_counter() - started_at) * 1000)
            logger.info(
                "get_dialogs_for_phone: phone=%s mode=%s duration_ms=%d "
                "raw=%d channels=%d groups=%d dms=%d bots=%d "
                "passes=%d resumed=%s partial=%s result=%d",
                acquired_phone,
                cache_mode,
                elapsed_ms,
                stats.raw_dialogs,
                stats.channels,
                stats.groups,
                stats.dms,
                stats.bots,
                stats.passes,
                stats.resumed,
                stats.partial,
                len(snapshot.items),
            )
            await snapshot.finish()
            if stats.partial:
                await self._store_sweep_boundary(acquired_phone, snapshot)
            return DialogFetchResult(snapshot.items, partial=stats.partial, saved=stats.saved)
        finally:
            await snapshot.flush_remaining()
            await self.release_client(acquired_phone)

    async def leave_channels(self, phone: str, dialogs: list[tuple[int, str]]) -> RemovalOutcomes:
        """Leave/unsubscribe from a list of dialogs for the given account.

        dialogs: list of (channel_id, channel_type) where channel_type comes from
        get_dialogs_for_phone (e.g. "channel", "supergroup", "dm", "bot").

        Each dialog is resolved through ``resolve_entity_with_warm`` (warms the
        cold StringSession entity cache on a cache miss — #1176) and the whole
        leave step runs under ``run_with_flood_wait_retry``: a transient flood
        (≤60s) is awaited and retried in place. A *blocking* flood is no longer a
        ``break`` — the current dialog is marked deferred and the loop keeps
        going so the remaining dialogs still get a chance (#1176).

        The creator of a channel/supergroup does not leave it (#2341): Telegram
        would take the account out for good. A ``PeerChannel`` is resolved to its
        full entity — one ``channels.getChannels`` where the session store knows
        the peer — and ``creator`` is read off it before ``remove_dialog``: the
        outcome is ``own_channel`` and no leave request is sent. DMs, bots, Saved
        Messages and legacy groups keep the cached InputPeer of #1842, which
        costs no request (a user has no ``creator``).

        Marked ``-100<bare>`` channel/supergroup ids are normalised with
        ``bare_channel_id`` when building peers, while ``outcomes`` stays keyed
        by the id as passed (#2336) — and take the channel route whatever type
        came with them (2382 review): a queued payload may carry a stale type,
        and ``PeerChat(bare)`` is a real basic group.

        Returns the booleans — ``True`` for a dialog that was left — carrying
        each dialog's typed outcome (``RemovalOutcomes``, #2337): a request a
        local guard held back is ``deferred_by_gate`` with its deadline, never
        ``failed``; a chat the account is not in is ``not_a_member`` and an id
        that names nothing ``not_found``.
        """
        result = await self.get_client_by_phone(phone)
        if not result:
            outcomes = RemovalOutcomes()
            for cid, _ in dialogs:
                outcomes.record(cid, DialogRemoval(False, FAILED, _NO_CLIENT_REASON))
            return outcomes
        session, phone = result
        session = adapt_transport_session(session, disconnect_on_close=False, phone=phone, pool=self)
        outcomes = RemovalOutcomes()
        try:
            for cid, ctype in dialogs:
                if cid < 0 and bare_channel_id(cid) != abs(cid):
                    # A marked ``-100<bare>`` id is a channel whatever type came
                    # with it: ``PeerChat(bare)`` names a real basic group.
                    ctype = "channel"
                try:
                    if ctype in ("dm", "bot", "saved"):
                        peer = PeerUser(cid)
                        full_entity = False
                    elif ctype == "group":
                        # Legacy small groups are PeerChat, not PeerChannel.
                        peer = PeerChat(bare_channel_id(cid))
                        full_entity = False
                    else:
                        # Marked ``-100<bare>`` channel/supergroup ids must build
                        # ``PeerChannel(bare)``, not ``PeerChannel(100<bare>)`` (#2336).
                        peer = PeerChannel(bare_channel_id(cid))
                        full_entity = True

                    async def _remove_dialog(
                        peer: object = peer, cid: int = cid, full_entity: bool = full_entity
                    ) -> None:
                        entity = await self.resolve_entity_with_warm(
                            session,
                            phone,
                            peer,
                            operation=f"leave_channels:{cid}",
                            # Only a channel entity carries ``creator`` (#2341).
                            use_input_entity=not full_entity,
                        )
                        if getattr(entity, "creator", False):
                            raise _OwnChannelLeaveError
                        await session.remove_dialog(entity)

                    await run_with_flood_wait_retry(
                        _remove_dialog,
                        operation=f"leave_channels:{cid}",
                        phone=phone,
                        pool=self,
                        logger_=logger,
                    )
                    outcomes.record(cid, DialogRemoval(True, DONE))
                    await asyncio.sleep(0.3)
                except _OwnChannelLeaveError:
                    # This account created the channel (#2341): nothing was sent,
                    # and the loop goes on with the remaining dialogs.
                    removal = DialogRemoval(False, OWN_CHANNEL, OWN_CHANNEL_REASON)
                    logger.warning(
                        "leave_channels: %d is a channel this account created — not left; "
                        "transfer ownership or delete it",
                        cid,
                    )
                    outcomes.record(cid, removal)
                except HandledFloodWaitError as exc:
                    # Blocking flood (>60s) — defer THIS dialog, keep going (#1176).
                    removal = classify_removal_failure(exc)
                    _log_removal("leave_channels", cid, removal)
                    outcomes.record(cid, removal)
                except Exception as exc:
                    # A request a local guard held back is a deferral with its
                    # deadline, a chat the account is not in a miss — neither is
                    # a failure (#2337); the vocabulary names what this is.
                    removal = classify_removal_failure(exc)
                    _log_removal("leave_channels", cid, removal)
                    outcomes.record(cid, removal)
        finally:
            await self.release_client(phone)
        self.invalidate_dialogs_cache(phone)
        await self._db.repos.dialog_cache.clear_dialogs(phone)
        return outcomes

    async def delete_dialogs(self, phone: str, dialogs: list[tuple[int, str]]) -> RemovalOutcomes:
        """Fully delete a list of dialogs for the given account.

        Unlike ``leave_channels`` (which only drops the dialog from the account's
        list — and sends nothing for the *creator* of a channel/supergroup, who is
        refused before the leave request, #2341), this deletes whatever Telethon
        allows for each type:

        * channel/supergroup/gigagroup/forum → ``channels.DeleteChannelRequest``
          (full destruction; only the creator may do this)
        * legacy small group → ``messages.DeleteChatRequest``
        * dm/bot/saved → ``delete_dialog`` (clears the conversation history)

        dialogs: list of (channel_id, channel_type) as produced by
        ``get_dialogs_for_phone``. Marked ``-100<bare>`` channel/supergroup ids
        are normalised with ``bare_channel_id`` when building peers, while
        ``outcomes`` stays keyed by the id as passed (#2336) — and take the
        channel route whatever type came with them (2382 review): a queued
        payload may carry a stale type, and ``delete_chat(bare)`` is the
        request that deletes a basic group.

        Returns the booleans — ``True`` for a dialog that was deleted — with
        each dialog's typed outcome, classified as ``leave_channels`` does
        (#2337): a request a local guard held back is ``deferred_by_gate`` with
        its deadline, never ``failed``.
        """
        result = await self.get_client_by_phone(phone)
        if not result:
            outcomes = RemovalOutcomes()
            for cid, _ in dialogs:
                outcomes.record(cid, DialogRemoval(False, FAILED, _NO_CLIENT_REASON))
            return outcomes
        session, phone = result
        session = adapt_transport_session(session, disconnect_on_close=False, phone=phone, pool=self)
        outcomes = RemovalOutcomes()
        try:
            for cid, ctype in dialogs:
                if cid < 0 and bare_channel_id(cid) != abs(cid):
                    # A marked ``-100<bare>`` id is a channel whatever type came
                    # with it: ``PeerChat(bare)`` names a real basic group.
                    ctype = "channel"
                try:
                    if ctype in ("dm", "bot", "saved"):
                        peer: object = PeerUser(cid)
                    elif ctype == "group":
                        # Legacy small groups are PeerChat, not PeerChannel.
                        peer = PeerChat(bare_channel_id(cid))
                    else:
                        # Marked ``-100<bare>`` channel/supergroup ids must build
                        # ``PeerChannel(bare)``, not ``PeerChannel(100<bare>)`` (#2336).
                        peer = PeerChannel(bare_channel_id(cid))

                    async def _delete(peer: object = peer, ctype: str = ctype, cid: int = cid) -> None:
                        # Resolve the entity only where it is actually needed. A legacy
                        # group is deleted by bare chat_id (DeleteChatRequest), so a
                        # needless resolve_entity here would fail deletion for a group
                        # whose entity can't be resolved (migrated to supergroup, stale
                        # entity cache).
                        if ctype == "group":
                            await session.delete_chat(bare_channel_id(cid))
                            return
                        entity = await self.resolve_entity_with_warm(
                            session,
                            phone,
                            peer,
                            operation=f"delete_dialogs:{cid}",
                            use_input_entity=True,
                        )
                        if ctype in ("dm", "bot", "saved"):
                            await session.remove_dialog(entity)
                        else:
                            await session.delete_channel(entity)

                    await run_with_flood_wait_retry(
                        _delete,
                        operation=f"delete_dialogs:{cid}",
                        phone=phone,
                        pool=self,
                        logger_=logger,
                    )
                    outcomes.record(cid, DialogRemoval(True, DONE))
                    await asyncio.sleep(0.3)
                except HandledFloodWaitError as exc:
                    # Blocking flood (>60s) — defer THIS dialog, keep going (#1176).
                    removal = classify_removal_failure(exc)
                    _log_removal("delete_dialogs", cid, removal)
                    outcomes.record(cid, removal)
                except Exception as exc:
                    # A request a local guard held back is a deferral with its
                    # deadline, a chat the account is not in a miss — neither is
                    # a failure (#2337); the vocabulary names what this is.
                    removal = classify_removal_failure(exc)
                    _log_removal("delete_dialogs", cid, removal)
                    outcomes.record(cid, removal)
        finally:
            await self.release_client(phone)
        self.invalidate_dialogs_cache(phone)
        await self._db.repos.dialog_cache.clear_dialogs(phone)
        return outcomes

    async def get_forum_topics(self, channel_id: int, *, prefer: str | None = None) -> list[dict]:
        """Fetch forum topics for a forum-type channel.

        Resolves the channel by id through the pool's resolver: a known peer is
        answered from the session store, a real miss gets one bounded fetch or,
        as the last resort, one sweep — no dialog-list read up front (#2000).
        Falls back to the stored username when the id resolves to nothing.
        ``prefer`` is the account tried first while it is free (the CLI ``--phone``).

        Raises `ForumTopicsError` when the live read fails (#1927); an empty list
        means the read succeeded and the channel genuinely has no topics.
        """
        result = await self.get_available_client(prefer=prefer)
        if result is None:
            logger.warning("get_forum_topics: no available client for channel %d", channel_id)
            raise ForumTopicsError("No available Telegram accounts for the live topics read.")
        session, phone = result
        session = adapt_transport_session(session, disconnect_on_close=False, phone=phone, pool=self)
        try:
            try:
                entity = await self.resolve_entity_with_warm(
                    session,
                    phone,
                    PeerChannel(channel_id),
                    operation="get_forum_topics_resolve_channel_id",
                    timeout=10.0,
                    reuse_warm_cache=True,
                )
            except (ValueError, TypeError, asyncio.TimeoutError):
                # Last resort — resolve by username from DB
                channel = await self._db.get_channel_by_channel_id(channel_id)
                if channel and channel.username:
                    entity = await self.run_live_username_resolve(
                        lambda: session.resolve_entity(channel.username),
                        operation="get_forum_topics_resolve_username",
                        phone=phone,
                        username=str(channel.username),
                        logger_=logger,
                        timeout=10.0,
                    )
                else:
                    raise LookupError(
                        f"Cannot resolve entity for channel {channel_id}: "
                        "not in cache and no username in DB"
                    ) from None
            response = await run_with_flood_wait(
                session.fetch_forum_topics(entity, limit=100),
                operation="get_forum_topics_fetch_topics",
                phone=phone,
                pool=self,
                logger_=logger,
                timeout=30.0,
            )
            return [
                {
                    "id": t.id,
                    "title": t.title,
                    "icon_emoji_id": getattr(t, "icon_emoji_id", None),
                    "date": (t.date.isoformat() if getattr(t, "date", None) else None),
                }
                for t in response.topics
                if hasattr(t, "title")
            ]
        except ChannelInvalidError as e:
            logger.info("get_forum_topics unavailable for channel %d: %s", channel_id, e)
            raise ForumTopicsError(
                f"Channel {channel_id} is not accessible from the connected account (may not be a forum)."
            ) from e
        except TelegramRateLimitedError as exc:
            logger.info(
                "get_forum_topics: proactive %s rate limit for channel %d; retry in %.1fs",
                exc.category,
                channel_id,
                exc.retry_after_sec,
            )
            raise ForumTopicsError(
                f"Telegram rate limit ({exc.category}); retry in {exc.retry_after_sec:.0f}s."
            ) from exc
        except HandledFloodWaitError as exc:
            raise ForumTopicsError(f"Telegram flood wait: {exc.info.detail}") from exc
        except Exception as e:
            logger.warning(
                "get_forum_topics failed for channel %d: %s", channel_id, error_text(e), exc_info=True
            )
            raise ForumTopicsError(
                f"Live forum-topics read failed for channel {channel_id}: {error_text(e)}"
            ) from e
        finally:
            await self.release_client(phone)

    async def get_dialogs(self) -> list[dict]:
        """Get list of subscribed channels and groups."""
        accounts = await load_live_usable_accounts(self._db, active_only=True)
        now = datetime.now(timezone.utc)
        for acc in accounts:
            flood_until = normalize_utc(acc.flood_wait_until)
            if flood_until and flood_until > now:
                continue
            if acc.phone in self.clients:
                return await self.get_dialogs_for_phone(acc.phone, mode="channels_only")
        return []
