from __future__ import annotations

import asyncio
import inspect
import logging
import time
from abc import ABC, abstractmethod
from collections.abc import AsyncGenerator, AsyncIterator, Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from types import ModuleType, SimpleNamespace
from typing import Any, Literal, NamedTuple, cast

from telethon import TelegramClient
from telethon.errors import FloodWaitError
from telethon.tl.functions.channels import (
    GetAdminLogRequest,
    GetParticipantsRequest,
)
from telethon.tl.functions.channels import (
    GetMessagesRequest as GetChannelMessagesRequest,
)
from telethon.tl.functions.messages import (
    GetDialogsRequest,
    GetHistoryRequest,
    GetMessagesRequest,
    GetRepliesRequest,
    GetScheduledHistoryRequest,
    SearchGlobalRequest,
    SearchRequest,
    SendMediaRequest,
    SendMultiMediaRequest,
)
from telethon.tl.functions.photos import GetUserPhotosRequest
from telethon.tl.types import (
    InputChannel,
    InputPeerChannel,
    InputPeerChat,
    UpdateNewChannelMessage,
    UpdateNewMessage,
    UpdateShort,
)
from telethon.utils import get_input_user
from telethon_floodgate import (
    FloodCircuitBreaker,
    HandledFloodWaitError,
    TelegramPeerRateLimitedError,
    TelegramRateLimitedError,
    TelegramRateLimitGate,
    handle_flood_wait,
)
from telethon_floodgate.peer import peer_key

from tg_agent.models import Account
from tg_agent.telegram.flood_scope import is_read_family, resolve_operation_family
from tg_agent.telegram.mtproto_watchdog import bind_telethon_base_logger
from tg_agent.telegram.outgoing_ceiling import OutgoingRateCeiling
from tg_agent.telegram.reactions import normalize_outgoing_reaction_emoji
from tg_agent.telegram.rpc_guard import (
    FLOOD_ERRORS,
    bind_rpc_guard,
    detach_unowned_rpc_gate,
    diagnostic_fields,
    dispose_rpc_guard,
    has_rpc_guard,
    rpc_operation,
    wait_rpc_report,
)
from tg_agent.telegram.schema_drift import translate_schema_drift
from tg_agent.telegram.session_lock import acquire_session_lock
from tg_agent.utils.errors import error_text
from tg_shared.auth import TelegramAuth
from tg_shared.session_materializer import SessionMaterializer

# telethon-cli is the required way to Telegram (#2285) and a declared dependency. A missing
# or broken install must not be an import crash of this module: the names stay, read as
# None, and ``require_telethon_cli`` refuses the operation with a reason — before anything
# is built or sent. ``_TELETHON_CLI_IMPORT_ERROR`` carries that reason; empty once imported.
_TELETHON_CLI_IMPORT_ERROR = ""
try:
    from telethon_cli import registry as telethon_cli_registry
    from telethon_cli import runtime as telethon_cli_runtime
except ImportError as exc:
    telethon_cli_registry = telethon_cli_runtime = None
    _TELETHON_CLI_IMPORT_ERROR = error_text(exc)

logger = logging.getLogger(__name__)

STREAM_ITERATOR_CLOSE_TIMEOUT_SEC = 10.0

# Operation tags the gateway access layer uses that telethon-floodgate's
# _OPERATION_CATEGORIES does not register yet. Without a row here, each tag
# falls through ``TelegramRateLimitGate.category_for`` into the permissive
# "default" bucket with the "not registered in _OPERATION_CATEGORIES"
# warning (#1784). Resolution order in ``_reserve_gate_slot``: explicit
# category argument -> this table -> the floodgate table, so the floodgate
# table stays authoritative and this table only fills its gaps; a row is
# dropped once a floodgate release registers the tag itself.
# tests/test_gate_operation_categories.py fails when an access-layer tag is
# missing from both tables — the static half of the #1784 audit.
_GATE_OPERATION_CATEGORIES: dict[str, str] = {
    # Mutating peer-message operations: the budget family of their
    # registered siblings (pin_message/edit_message price "send").
    "telegram_unpin_message": "send",
    "telegram_delete_messages": "send",
    "telegram_delete_scheduled_messages": "send",
    # Pressing a bot's callback button is a per-peer write of the same shape
    # as the reaction family (#2297): one RPC per press, send's budget.
    "telegram_press_callback_button": "send",
    # Saving a draft is a per-peer write of the same shape as edit_message.
    "telegram_save_draft": "send",
    # Dialog removal is a lifecycle mutation like delete_channel/delete_chat;
    # the tight lifecycle budget is deliberate for bulk-leave shapes.
    "telegram_remove_dialog": "channel_lifecycle",
    # Cheap one-shot meta reads: the broad default bucket IS the honest
    # budget; rows are explicit so they stay silent and one-line adjustable.
    # (telegram_fetch_me has no row: floodgate 0.1.8 absorbed it into the
    # pass-through "resolve" family — the agree-test below fails if the row
    # is re-added.)
    "telegram_fetch_peer_by_id": "default",
    "telegram_is_bot": "default",
    "telegram_is_user_authorized": "default",
    "telegram_get_peer_id": "default",
    "telegram_get_permissions": "default",
    "telegram_get_drafts": "default",
    "telegram_stream_drafts": "default",
    "telegram_get_all_drafts": "default",
    "telegram_set_receive_updates": "default",
    "telegram_run_until_disconnected": "default",
    "telegram_catch_up": "default",
    "telegram_end_takeout": "default",
    "telegram_inline_query": "default",
    # Best-effort, high-volume-by-design read acks must not pay send prices.
    "telegram_send_read_acknowledge": "default",
    # Reaction-user lookups fan out one RPC per reacted message (#1826); the
    # broad default bucket IS the honest budget — they are read acks of the
    # same best-effort shape, and the process ceiling paces the fan-out.
    "telegram_fetch_reaction_users": "default",
    # (telegram_invoke_request has no row either: floodgate 0.1.8 prices it
    # at the calibrated "history" family.)
    # Media/profile/participants/admin-log transfers: no production
    # calibration exists for these RPC families, and inventing budgets here
    # would only collide with the calibrated families sharing those buckets.
    # Deliberate default until calibrated against real logs (floodgate-side).
    "telegram_fetch_profile_photo": "default",
    "telegram_get_profile_photos": "default",
    "telegram_stream_profile_photos": "default",
    "telegram_download_media": "default",
    "telegram_download_file": "default",
    "telegram_stream_download": "default",
    "telegram_upload_file": "default",
    "telegram_get_participants": "default",
    # One member's standing in a chat (#2154): the participants read's own bucket.
    "telegram_get_participant": "default",
    # One invite link re-checked for its chat (#2165): the join request
    # follower's read — the standing read's own shape, one link, no entity.
    "telegram_check_chat_invite": "default",
    "telegram_stream_participants": "default",
    "telegram_get_admin_log": "default",
    "telegram_stream_admin_log": "default",
    # Membership writes (#2301): the family of their registered siblings ``telegram_edit_admin``
    # and ``telegram_kick_participant``. A FloodWait on one pauses the whole account, never a
    # read family alone — and a read family's pause does not refuse the write.
    "telegram_add_member": "admin_action",
    "telegram_export_invite": "admin_action",
}

# Physical page-request types Telethon 1.45 dispatches through
# ``iterator.client`` on every pagination step of its message iterators
# (_IterMessages / _IDsIter): ordinary history, in-chat search, global
# search, topic replies, the scheduled-history one-shot and the ID-chunk
# variants (chat-scoped and channel-scoped).  One bound proxy classifies
# pages by the actual request instead of binding a single RPC (#1827).
_MESSAGE_PAGE_REQUESTS: tuple[type, ...] = (
    GetHistoryRequest,
    SearchRequest,
    SearchGlobalRequest,
    GetRepliesRequest,
    GetScheduledHistoryRequest,
    GetMessagesRequest,
    GetChannelMessagesRequest,
)

# Iterator methods whose pages Telethon dispatches through the
# ``RequestIter.client`` attribute; a proxy exposes these so Telethon's
# ``get_*`` conveniences (``iter_*(...).collect()``) receive the same
# per-page gate as the explicit stream paths (#1827).
_PROXY_BOUND_ITERATORS = frozenset(
    {"iter_dialogs", "iter_participants", "iter_profile_photos", "iter_admin_log"}
)


def _is_native_telethon_method(client: Any, name: str, native: Any) -> bool:
    """True when ``client.<name>`` is still the unoverridden Telethon method."""
    return isinstance(client, TelegramClient) and getattr(getattr(client, name), "__func__", None) is native


def _is_telethons_own(client: Any, name: str) -> bool:
    """True when ``client.<name>`` is Telethon's own method, on whatever client
    carries it: such a method puts its request through ``client(request)``."""
    return getattr(getattr(client, name, None), "__func__", None) is getattr(TelegramClient, name)


class _PageGateClient:
    """Proxy a Telethon client so paginated requests pass transport gating.

    Telethon's ``RequestIter`` objects dispatch every page request through
    their ``client`` attribute.  Gating only the surrounding iterator
    therefore reserves one slot but leaves later page RPCs unprotected.
    The enclosing ``_run``/``_stream`` reserves the logical-operation slot,
    while every page request is dispatched through ``_run`` too: dialogs
    pages draw their own bounded page budget (``page_category``), all other
    supported read families (history, search, topic replies, scheduled/ID
    variants, participants, profile photos, admin logs) charge only the
    process-wide ceiling (``page_category=None`` -> ``gate_reserved=True``),
    keeping the #1418 per-account history calibration on logical streams
    and not inventing per-account quotas for uncalibrated RPC families
    (#1827).

    The proxy also exposes Telethon's paginated ``iter_*`` methods, so the
    ``get_*`` conveniences (which run ``iter_*(...).collect()``) receive the
    same per-page gate when driven through a proxy instance.
    """

    def __init__(
        self,
        session: TelegramTransportSession,
        client: Any,
        operation: str,
        *,
        request_types: tuple[type, ...],
        page_category: str | None,
    ) -> None:
        self._session = session
        self._client = client
        self._operation = operation
        self._request_types = request_types
        self._page_category = page_category

    def __getattr__(self, name: str) -> Any:
        if name in _PROXY_BOUND_ITERATORS:
            def bound_iter(*args: Any, **kwargs: Any) -> Any:
                iterator = getattr(self._client, name)(*args, **kwargs)
                return _bind_page_request_gate(
                    iterator,
                    self._session,
                    self._operation,
                    request_types=self._request_types,
                    page_category=self._page_category,
                )

            return bound_iter
        return getattr(self._client, name)

    def __call__(self, request: Any) -> Any:
        if has_rpc_guard(self._client):
            return self._client(request)
        # Telethon keeps this client on emitted Dialog/Draft/Message objects.
        # Those objects may later use the client for unrelated requests; only
        # the iterator's own page requests belong to the page budget.
        if not isinstance(request, self._request_types):
            return self._client(request)
        awaitable = self._client(request)
        # Pages outsource ALL breaker accounting to the enclosing stream
        # (check and record): re-checking the same (operation, phone) key
        # mid-stream would reject the stream's own half-open probe and strand
        # it — the stream can then never report back.
        #
        # Accepted trade (final review round on #1444): without a per-page
        # check, an admitted stream keeps pulling pages after another caller
        # trips their shared key OPEN.  For dialogs that scenario needs two
        # concurrent same-phone sweeps, which pool_dialogs prevents by
        # joining the in-flight refresh (pool_dialogs.py:1370); for history
        # the base never checked pages at all.  Restore per-page checks when
        # telethon-floodgate grows an OPEN-only, non-claiming peek.
        if self._page_category is not None:
            return self._session._run(
                self._operation,
                awaitable,
                gate_category=self._page_category,
                record_flood_breaker=False,
                check_flood_breaker=False,
            )
        return self._session._run(
            self._operation,
            awaitable,
            gate_reserved=True,
            record_flood_breaker=False,
            check_flood_breaker=False,
        )


def _bind_page_request_gate(
    iterator: Any,
    session: TelegramTransportSession,
    operation: str,
    *,
    request_types: tuple[type, ...],
    page_category: str | None,
) -> Any:
    """Bind a page-request proxy to a Telethon ``RequestIter`` when possible."""
    if has_rpc_guard(session._client):
        return iterator
    pool = getattr(session, "_pool", None)
    phone = getattr(session, "_phone", None)
    if (
        pool is None
        or phone is None
        or not isinstance(getattr(pool, "_rate_limit_gate", None), TelegramRateLimitGate)
    ):
        return iterator
    client = getattr(iterator, "client", None)
    if client is not session._client:
        return iterator
    try:
        iterator.client = _PageGateClient(
            session,
            client,
            operation,
            request_types=request_types,
            page_category=page_category,
        )
    except (AttributeError, TypeError):
        # Third-party/fake iterators may expose a read-only client attribute.
        # The surrounding transport gate remains in force in that case.
        return iterator
    return iterator


# A schedule that stays a schedule (#2077).
#
# Telegram publishes a ``schedule_date`` less than ten seconds ahead at once and
# answers with the update of a normal message (core.telegram.org/api/scheduled-
# messages). A caller that asked to schedule and keeps that id as the handle of
# a scheduled item holds a post that is already live: nothing can cancel it,
# and the item reads "scheduled". So the lead is required before ``send_file``
# starts, so a time that is already too close costs no upload, and again where
# the request leaves — after the upload and the gate waits that eat it — and
# the answer is read: a message Telegram published at once surfaces as
# ``SchedulePublishedImmediatelyError`` with its live ids, never as the return
# value of a schedule.

#: Telegram publishes a ``schedule_date`` closer than this at once.
TELEGRAM_IMMEDIATE_SCHEDULE_SEC = 10
#: The lead a schedule still has where its request leaves: Telegram's window
#: plus slack for the local clock and the way to the server.
MIN_SCHEDULE_LEAD_SEC = 15

_SCHEDULED_SENDS = (SendMediaRequest, SendMultiMediaRequest)
_PUBLISHED_UPDATES = (UpdateNewMessage, UpdateNewChannelMessage)


class ScheduleLeadTooShortError(ValueError):
    """The time is too close: Telegram would publish the message at once. Nothing was sent."""

    def __init__(self, seconds_left: float) -> None:
        when = "in the past" if seconds_left < 0 else f"only {seconds_left:.1f}s away"
        super().__init__(
            f"the scheduled time is {when}, and Telegram publishes a schedule less than "
            f"{TELEGRAM_IMMEDIATE_SCHEDULE_SEC}s ahead at once: nothing was sent. "
            f"Schedule at least {MIN_SCHEDULE_LEAD_SEC}s ahead, or send now."
        )


class SchedulePublishedImmediatelyError(RuntimeError):
    """Telegram published a scheduled send at once: the ids are of live messages, not of a schedule."""

    def __init__(
        self,
        message_ids: list[int],
        *,
        item_id: int | None = None,
        messages: Sequence[Any] | None = None,
    ) -> None:
        self.message_ids = list(message_ids)
        self.item_id = item_id
        # The published messages themselves, when the raise site held them (#2470) —
        # the registry reads the media class off them. A re-wrap that names the ids
        # alone (photo_task_service) carries none.
        self.messages = list(messages) if messages is not None else []
        record = f" (photo item #{item_id})" if item_id is not None else ""
        super().__init__(
            f"Telegram published {len(message_ids)} message(s) at once instead of scheduling them: "
            f"message ids {list(message_ids)} are live{record} — the scheduled time was too close "
            "for Telegram, or the local clock runs behind. They are not to be scheduled again; "
            "delete them to take the post back."
        )


def _now() -> float:
    return time.time()


def _unix(value: Any) -> float:
    """The time Telegram reads off a schedule — Telethon serializes it the same way."""
    if isinstance(value, datetime):
        return value.replace(tzinfo=value.tzinfo or timezone.utc).timestamp()
    if isinstance(value, timedelta):
        return _now() + value.total_seconds()
    if isinstance(value, (int, float)):
        return value
    raise TypeError(f"Cannot interpret {value!r} as a date.")


def require_schedule_lead(schedule_date: Any) -> None:
    """Refuse a schedule Telegram would publish at once — nothing has left yet."""
    left = _unix(schedule_date) - _now()
    if left < MIN_SCHEDULE_LEAD_SEC:
        raise ScheduleLeadTooShortError(left)


def messages_published_at_once(result: Any) -> list[Any]:
    """The messages in ``result`` that Telegram published instead of scheduling.

    A schedule is answered with ``updateNewScheduledMessage``; a message published
    at once with the normal ``updateNewMessage`` / ``updateNewChannelMessage``.
    """
    updates: list[Any] = list(getattr(result, "updates", ()))
    if isinstance(result, UpdateShort):
        updates.append(result.update)
    return [update.message for update in updates if isinstance(update, _PUBLISHED_UPDATES)]


def published_at_once(result: Any) -> list[int]:
    """Ids of the messages in ``result`` that Telegram published instead of scheduling."""
    return [message.id for message in messages_published_at_once(result)]


# A cancel is confirmed by the clock as well as by the answer (#2076).
#
# Telegram answers ``messages.deleteScheduledMessages`` with the bare removal
# of the scheduled id both for a cancel that happened and for a post that went
# out before the request: seen live 7 and 12 seconds past the schedule time,
# with the photo in the chat. Past the time the answer alone says nothing, and
# the local clock is what is left.

#: How long before a schedule's time the answer to its cancel must come for a
#: bare removal to confirm it. The slack is for the local clock against
#: Telegram's and for the fraction of a second Telegram drops off a schedule
#: date: the post can be out while less than this is left on the local clock.
CANCEL_CONFIRM_LEAD_SEC = 10


def schedule_time_reached(schedule_date: Any) -> bool:
    """Whether a schedule's time is reached by the local clock: less than
    ``CANCEL_CONFIRM_LEAD_SEC`` away, or past."""
    return _unix(schedule_date) - _now() < CANCEL_CONFIRM_LEAD_SEC


class _ScheduleDispatch:
    """Stands in for the client while its ``send_file`` schedules — or, given
    ``before_send``, while a send on the step journal goes out.

    Telethon's ``send_file`` — and the helper that sends an album — put their
    request on the wire through ``self(request)``; everything else they use
    is the client's own.
    """

    def __init__(self, client: Any, *, before_send: Callable[[], Awaitable[None]] | None = None) -> None:
        self._client = client
        self._before_send = before_send

    def __getattr__(self, name: str) -> Any:
        attr = getattr(self._client, name)
        if name == "_send_album":
            # The helper must run on this stand-in too, or its request leaves unchecked.
            return attr.__func__.__get__(self, type(self))
        return attr

    async def __call__(self, request: Any) -> Any:
        creating = isinstance(request, _SCHEDULED_SENDS)
        if creating and request.schedule_date:
            require_schedule_lead(request.schedule_date)
        if creating and self._before_send is not None:
            # Where the request that creates the messages leaves, after the
            # upload: a stop before it sent nothing (#2141).
            await self._before_send()
        if creating and request.schedule_date:
            result = await self._client(request)
            published = messages_published_at_once(result)
            if published:
                # The messages ride the error: the registry reads the media
                # class off them where they are in hand (#2470).
                raise SchedulePublishedImmediatelyError(
                    [message.id for message in published], messages=published
                )
            return result
        return await self._client(request)


def scheduled_send_file(client: Any, entity: Any, files: Any, **kwargs: Any) -> Any:
    """The awaitable of ``client.send_file(entity, files, **kwargs)``, its ``schedule`` guarded.

    The lead is checked here, so a time that is already too close costs no
    upload, and again where the request leaves. ``before_send`` is awaited
    there too, before the request that creates the messages.
    """
    before_send = kwargs.pop("before_send", None)
    if kwargs.get("schedule") is not None:
        require_schedule_lead(kwargs["schedule"])
    send = getattr(type(client), "send_file", None)
    if not inspect.isfunction(send):
        raise TypeError(
            f"{type(client).__name__}.send_file is not a method of its class: "
            "a schedule cannot be checked where its request leaves"
        )
    return send(_ScheduleDispatch(client, before_send=before_send), entity, files, **kwargs)


async def fetch_message_reaction_users_raw(client: Any, peer: Any, message_id: int, *, limit: int) -> Any:
    """Fetch raw Telegram reaction-user rows for a message."""
    from telethon.tl.functions.messages import GetMessageReactionsListRequest

    return await client(
        GetMessageReactionsListRequest(
            peer=peer,
            id=int(message_id),
            limit=limit,
        )
    )


async def transcribe_audio_raw(client: Any, peer: Any, message_id: int) -> Any:
    """Issue one native Premium ``messages.transcribeAudio`` request (#1545).

    Long recordings come back ``pending=True``; the caller polls by re-invoking
    this until the transcript matures or its attempt budget runs out.
    """
    from telethon.tl.functions.messages import TranscribeAudioRequest

    return await client(TranscribeAudioRequest(peer=peer, msg_id=int(message_id)))


async def _disconnect_client_safely(client: Any, *, phone: str) -> None:
    try:
        result = client.disconnect()
        if inspect.isawaitable(result):
            await result
    except Exception:
        logger.debug("Failed to disconnect partially acquired client for %s", phone, exc_info=True)
    finally:
        await dispose_rpc_guard(client)


class BackendAcquireError(RuntimeError):
    """Raised when a backend cannot provide a usable authorized client."""


class TelethonCliRequiredError(RuntimeError):
    """telethon-cli is the one way to Telegram (#2285), and this operation cannot have it.

    Raised before anything is built or sent: the CLI is missing or cannot build the
    client, a configuration asks for another backend, or the client it built would send
    its first request unprotected. The text says what to do.
    """


def require_telethon_cli() -> ModuleType:
    """Refuse an operation that would reach Telegram without a usable telethon-cli (#2285).

    A static check — it reads what this process imported — called where an operation
    begins: a pool that owns its connections is built, a client is acquired, an admin
    grant asks the CLI's registry. The refusal always comes before any request. Returns
    telethon-cli's runtime module, the one ``create_client`` is called on.
    """
    if telethon_cli_runtime is None:
        raise TelethonCliRequiredError(
            "telethon-cli is required for every Telegram operation and could not be imported: "
            f"{_TELETHON_CLI_IMPORT_ERROR}. Nothing was sent to Telegram. "
            "Install it with: pip install telethon-cli"
        )
    if not callable(getattr(telethon_cli_runtime, "create_client", None)):
        raise TelethonCliRequiredError(
            "telethon-cli is required for every Telegram operation, and the installed one offers no "
            "runtime.create_client. Nothing was sent to Telegram. Upgrade it with: "
            "pip install -U telethon-cli"
        )
    return telethon_cli_runtime


class UnsupportedBackendOperationError(RuntimeError):
    """Raised when a backend cannot support the requested transport/mode."""


#: The rights ``chats edit-admin`` can grant in a channel — telethon-cli's own names for
#: the flags of ``channels.editAdmin``. An explicit grant is a value for each of them.
CHANNEL_ADMIN_RIGHTS: tuple[str, ...] = (
    "change_info",
    "post_messages",
    "edit_messages",
    "delete_messages",
    "ban_users",
    "invite_users",
    "pin_messages",
    "add_admins",
    "manage_call",
    "anonymous",
)


def explicit_admin_rights(rights: Mapping[str, bool]) -> dict[str, bool]:
    """The whole set an explicit grant sends: each right of ``CHANNEL_ADMIN_RIGHTS`` with the
    value it was given, ``False`` for every one left out (#2282)."""
    return {name: rights.get(name, False) for name in CHANNEL_ADMIN_RIGHTS}


def require_explicit_admin_grant_support() -> None:
    """Refuse an explicit admin grant unless the installed telethon-cli carries both of its
    operations (#2282): ``chats edit-admin`` taking every right of ``CHANNEL_ADMIN_RIGHTS``,
    and ``chats get-permissions`` to read them back. A package without one cannot carry the
    grant — nothing is sent, and no wider grant stands in for it."""
    require_telethon_cli()
    offered = {
        command.name: command
        for command in cast(ModuleType, telethon_cli_registry).discover_public_commands()
        if command.group == "chats"
    }
    lacking = [f"chats {name.replace('_', '-')}" for name in ("edit_admin", "get_permissions") if name not in offered]
    if "edit_admin" in offered:
        lacking += [
            f"chats edit-admin({right}=)"
            for right in CHANNEL_ADMIN_RIGHTS
            if right not in offered["edit_admin"].signature.parameters
        ]
    if lacking:
        raise UnsupportedBackendOperationError(
            "the installed telethon-cli cannot carry an explicit admin grant — it offers no "
            + ", ".join(lacking)
            + ". Nothing was sent and no wider grant stands in: it needs a telethon-cli that offers them."
        )


class MembershipTargetError(ValueError):
    """(#2301) A membership write was asked for a target that cannot carry it — a chat that is
    no basic group, supergroup or channel, or a member that is no user. Nothing was sent."""


def _group_or_channel(peer: Any) -> Any:
    """The peer a membership write addresses: a basic group's or a channel's (#2301). Anything
    else is refused here, before a request leaves — Telethon would reject it while sending,
    which counts as a request sent."""
    if not isinstance(peer, (InputPeerChat, InputPeerChannel)):
        raise MembershipTargetError(f"{peer!r} is not a group or a channel: nothing was sent")
    return peer


def _member(peer: Any) -> Any:
    """The user a membership write adds, as ``InputUser``; refused the same way when no user."""
    try:
        return get_input_user(peer)
    except TypeError:
        raise MembershipTargetError(f"{peer!r} is not a user: nothing was sent") from None


def require_membership_write_support(operation: Literal["add_member", "export_invite"]) -> None:
    """Refuse a membership write unless the installed telethon-cli lists its public command
    (#2301): ``chats add-member`` for ``add_member``, ``chats export-invite`` for ``export_invite``.
    The request itself is raw RPC on the pool's client; the public command is what says the
    dependency carries the operation (#2282's rule). A package without it cannot — nothing is
    sent."""
    require_telethon_cli()
    offered = {
        command.name
        for command in cast(ModuleType, telethon_cli_registry).discover_public_commands()
        if command.group == "chats"
    }
    if operation not in offered:
        raise UnsupportedBackendOperationError(
            f"the installed telethon-cli offers no chats {operation.replace('_', '-')} command, so it "
            f"cannot carry this membership write. Nothing was sent: it needs a telethon-cli that "
            f"offers the command."
        )


class _GatedMessageIterator:
    """Async-iterator proxy that keeps the callable client floodgate requires.

    ``wrap_messages_iterator`` refuses iterators whose ``client`` is not
    callable (Telethon iterators carry it, a bare generator cannot) — without
    it every tg_messenger history read through this adapter died with
    'TypeError: message iterator must expose a callable client' (#1806).
    All page-gate binding on the raw iterator stays intact.
    """

    def __init__(self, generator: AsyncGenerator[Any, Any], client: Any) -> None:
        self._generator = generator
        self.client = lambda: client

    def __aiter__(self) -> AsyncIterator[Any]:
        return self

    async def __anext__(self) -> Any:
        return await self._generator.__anext__()

    def aclose(self) -> Any:
        return self._generator.aclose()


class ScheduledDeletion(NamedTuple):
    """What Telegram's answer to ``messages.deleteScheduledMessages`` says.

    ``removed`` are scheduled ids that were deleted. ``sent`` maps a scheduled
    id to the real ids of the posts that went out in its place, because the
    schedule time came before the request (#2076). A requested id that is in
    neither is not accounted for.
    """

    removed: list[int]
    sent: dict[int, list[int]]


def read_scheduled_deletion(result: Any) -> ScheduledDeletion:
    """Read Telegram's answer to ``messages.deleteScheduledMessages``.

    The answer is an ``Updates`` box: ``updates`` and ``updatesCombined`` carry
    the update in ``updates``, ``updateShort`` in ``update``. An answer without
    the update says nothing — it is not a confirmation (#2076).

    One ``updateDeleteScheduledMessages`` can carry the flush of several
    scheduled messages, not only the requested ones. Telegram puts a message's
    scheduled id and its real id at the same index of ``messages`` and
    ``sent_messages``, which is what tells whose post is whose.
    """
    from telethon.tl.types import UpdateDeleteScheduledMessages

    removed: list[int] = []
    sent: dict[int, list[int]] = {}
    for update in getattr(result, "updates", None) or [getattr(result, "update", None)]:
        if not isinstance(update, UpdateDeleteScheduledMessages):
            continue
        real_ids = list(update.sent_messages or [])
        if not real_ids:
            removed.extend(update.messages)
        elif len(real_ids) == len(update.messages):
            for scheduled_id, real_id in zip(update.messages, real_ids, strict=True):
                sent[scheduled_id] = [real_id]
        else:
            # Not a shape the documentation describes: which scheduled message
            # went out as which post is unknown, so each may be any of them.
            for scheduled_id in update.messages:
                sent[scheduled_id] = real_ids
    return ScheduledDeletion(removed, sent)


class TelegramTransportSession:
    """Thin operation adapter that keeps raw Telethon calls inside backend code."""

    # Class-level sleeper for the #2005 sustained-history wait so harness
    # tests can retarget it for every session at once; an explicit
    # ``gate_wait_sleep`` kwarg wins per instance (the OutgoingRateCeiling
    # ``sleep_func`` precedent).
    gate_wait_sleep: Callable[[float], Awaitable[None]] = asyncio.sleep

    def __init__(
        self,
        client: Any,
        *,
        disconnect_on_close: bool = True,
        phone: str | None = None,
        pool: Any | None = None,
        logger_: logging.Logger | None = None,
        report_flood_wait: bool = True,
        gate_wait_sleep: Callable[[float], Awaitable[None]] | None = None,
    ):
        self._client = client
        self._disconnect_on_close = disconnect_on_close
        self._phone = phone
        self._pool = pool
        self._logger = logger_ or logger
        self._report_flood_wait = report_flood_wait
        # Class-attr access (not self.) so a test patching the class attribute
        # with a plain function stays a plain function, not a bound method.
        self._gate_wait_sleep = gate_wait_sleep or type(self).gate_wait_sleep
        bind_rpc_guard(client, pool, phone)

    @property
    def raw_client(self) -> Any:
        return self._client

    def with_flood_context(
        self,
        *,
        phone: str | None = None,
        pool: Any | None = None,
        logger_: logging.Logger | None = None,
        report_flood_wait: bool = True,
    ) -> TelegramTransportSession:
        return TelegramTransportSession(
            self._client,
            disconnect_on_close=self._disconnect_on_close,
            phone=phone,
            pool=pool,
            logger_=logger_ or self._logger,
            report_flood_wait=report_flood_wait,
            gate_wait_sleep=self._gate_wait_sleep,
        )

    async def _handled_flood(
        self, exc: Any, operation: str, **handle_kwargs: Any
    ) -> HandledFloodWaitError:
        """Record the flood and wrap it with the guard's attribution (#1828).

        One stamping site for every branch: ``rpc``/``rpc_category``/``source``
        come from the dispatch guard, ``delivery_state`` from the outer
        ``rpc_operation`` context — so a resolve-side flood inside a send
        reports the resolve RPC and "not dispatched", while a send-side one
        reports SendMessage and "uncertain".
        """
        info = await handle_flood_wait(exc, operation=operation, phone=self._phone, **handle_kwargs)
        info.rpc, info.source = getattr(exc, "rpc", None), getattr(exc, "source", None) or "telegram"
        info.delivery_state = diagnostic_fields(exc).get("delivery_state")
        translated = cast(Any, HandledFloodWaitError(info))
        translated.flood_reported = bool(getattr(exc, "flood_reported", False))
        translated.rpc = info.rpc
        translated.rpc_category = getattr(exc, "rpc_category", None)
        translated.source = info.source
        return translated

    async def _translate_flood_wait(self, exc: Exception, operation: str) -> HandledFloodWaitError:
        """Convert a raw Telethon FloodWaitError into a HandledFloodWaitError.

        Re-raises ``exc`` unchanged when it is not a FloodWaitError or when no
        phone is bound. Otherwise records the flood wait and returns the wrapped
        error for the caller to ``raise ... from exc``.

        Read-family floods (#1832) are reported per (phone, family) via
        ``pool.report_family_flood`` and never touch the account-wide
        ``accounts.flood_wait_until``, so a multi-hour wait earned by a
        username resolve, a dialog sweep or a history read cannot freeze
        publishing from the same account. Write-family floods keep the
        historical account-wide report; unattributed pools (no
        ``report_family_flood``) fall back to it too.
        """

        if not isinstance(exc, FLOOD_ERRORS):
            raise exc
        if self._phone is None:
            raise exc
        if await wait_rpc_report(exc):
            return await self._handled_flood(exc, operation, logger_=self._logger)
        family = resolve_operation_family(
            operation,
            gate=self._pool_gate(),
            app_categories=_GATE_OPERATION_CATEGORIES,
        )
        if self._report_flood_wait and is_read_family(operation, family):
            info_exc = await self._handled_flood(
                exc, operation, pool=None, logger_=self._logger
            )
            info = info_exc.info
            reporter = getattr(self._pool, "report_family_flood", None)
            if callable(reporter):
                reported = reporter(self._phone, info.wait_seconds, family, operation=operation)
                if inspect.isawaitable(reported):
                    await reported
            else:
                # Pool without the family slice: keep the conservative
                # account-wide report instead of dropping the flood signal.
                fallback = getattr(self._pool, "report_flood", None)
                if callable(fallback):
                    reported = fallback(self._phone, info.wait_seconds)
                    if inspect.isawaitable(reported):
                        await reported
            return info_exc
        return await self._handled_flood(
            exc, operation,
            pool=self._pool if self._report_flood_wait else None,
            logger_=self._logger,
        )

    def _resolve_gate_category(self, operation: str, explicit: str | None) -> str | None:
        """The category a gate reservation would price this operation under.

        Same resolution order as ``_reserve_gate_slot``: explicit argument ->
        the access-layer gap table -> the floodgate table. ``None`` when no
        gate is bound (unbound sessions and test-double pools are no-op safe).
        """
        gate = getattr(self._pool, "_rate_limit_gate", None)
        if not isinstance(gate, TelegramRateLimitGate):
            return None
        return explicit or _GATE_OPERATION_CATEGORIES.get(operation) or gate.category_for(operation)

    async def await_history_sustained_slot(
        self,
        *,
        operation: str = "telegram_stream_messages",
        category: str | None = None,
        cancel_event: Any = None,
    ) -> None:
        """Delay the caller while the phone's sustained history hour is full (#2005).

        The sustained tier of the ``history`` bucket prices the whole hour
        (1500 ops, log-derived — see ``HISTORY_CALIBRATED_SPEC``).  When it is
        full the caller WAITS for a slot instead of being refused: collection
        continues, just slower, and no request is dropped.  Burst-scale defers
        (the #1418 24/30s calibration) return immediately — refusing those and
        letting the collector defer the task stays the designed behavior; a
        defer longer than the pool's ``_history_sustained_defer_bound_sec``
        can only be the sustained tier (the honest defer is the wider tier's,
        floodgate ``_peek_retry``).

        The wait only peeks (``peek_batch`` records nothing): the caller's own
        ``_reserve_gate_slot`` spends the slot once the wait ends, so waiting
        burns no budget anywhere.  Chunks keep ``reset()``/cancellation
        responsive, mirroring the package's ``acquire`` sleep cap.
        """
        if self._pool is None or self._phone is None:
            return
        if self._resolve_gate_category(operation, category) != "history":
            return
        gate = getattr(self._pool, "_rate_limit_gate", None)
        bound = getattr(self._pool, "_history_sustained_defer_bound_sec", None)
        if not isinstance(gate, TelegramRateLimitGate):
            return
        # The attribute is plain float on the project's pool; anything else
        # (a MagicMock auto-attribute in tests, garbage) means "not bound" —
        # degrade to the raise-only behavior.
        if not isinstance(bound, (int, float)) or isinstance(bound, bool):
            return
        retry = gate.peek_batch(self._phone, [("history", None)])
        if retry <= bound:
            return
        self._logger.info(
            "%s: sustained history hour on %s is full; waiting %.0fs for a slot "
            "instead of refusing (#2005)",
            operation,
            self._phone,
            retry,
        )
        # Once the sustained tier is the one that refused, the wait runs until
        # the slot actually opens — the tail of the defer can dip below the
        # bound while the hour is still full, and raising then would skip the
        # very request this exists to delay.
        while True:
            if cancel_event is not None and cancel_event.is_set():
                return
            retry = gate.peek_batch(self._phone, [("history", None)])
            if retry <= 0.0:
                return
            await self._gate_wait_sleep(
                min(retry, TelegramRateLimitGate.ACQUIRE_SLEEP_CAP_SEC)
            )

    async def _run(self, operation: str, awaitable: Any, **kwargs: Any) -> Any:
        with rpc_operation(operation) as current:
            current.tracked = current.tracked or has_rpc_guard(self._client)
            return await self._run_impl(operation, awaitable, **kwargs)

    async def _run_impl(
        self,
        operation: str,
        awaitable: Any,
        *,
        gate_reserved: bool = False,
        gate_category: str | None = None,
        gate_peer: str | None = None,
        record_flood_breaker: bool = True,
        check_flood_breaker: bool = True,
    ) -> Any:
        try:
            # Ceiling FIRST (dual review on #1444): every limit must hold at
            # DISPATCH time.  Waiting after the gate had spent per-account and
            # per-peer slots lets independently permitted calls bundle into a
            # burst the peer bucket already consumed (two same-peer sends
            # firing in the same instant after a shared ceiling wait).
            # Waiting first, then re-checking gate and breaker synchronously
            # right before the RPC, keeps both accurate; a gate refusal after
            # the wait surrenders its ceiling slot to window expiry — an
            # accepted cost, refusals are rare since the #1418 calibration.
            await self._await_outgoing_ceiling()
            if check_flood_breaker:
                self._check_flood_breaker(operation)
            await self._check_family_flood(operation)
            if not gate_reserved:
                # #2005: a full sustained history hour delays the caller here,
                # before the reservation — raise-only burst behavior is intact.
                await self.await_history_sustained_slot(operation=operation, category=gate_category)
                self._reserve_gate_slot(operation, category=gate_category, peer=gate_peer)
        except BaseException:
            close = getattr(awaitable, "close", None)
            if close is not None:
                close()
            raise
        try:
            result = await awaitable
        except HandledFloodWaitError:
            if record_flood_breaker:
                self._record_flood_breaker(operation, flooded=True)
            raise
        except Exception as exc:
            # _translate_flood_wait re-raises non-flood errors unchanged.
            try:
                translated = await self._translate_flood_wait(exc, operation)
            except Exception as untranslated:
                # #1549: TypeNotFoundError is a TL-schema mismatch, not a
                # missing entity — re-raise as SchemaDriftError so it stops
                # reading as "no such chat".
                drifted = translate_schema_drift(untranslated, operation)
                if drifted is untranslated:
                    # Unchanged: raise it as it is. `raise exc from exc` would
                    # replace the error's own cause with itself, and callers
                    # read that cause (Telethon's "nobody owns this name"
                    # ValueError carries the RPC error).
                    raise
                raise drifted from untranslated
            if record_flood_breaker:
                self._record_flood_breaker(
                    operation, flooded=isinstance(translated, HandledFloodWaitError)
                )
            raise translated from exc
        if record_flood_breaker:
            self._record_flood_breaker(operation, flooded=False)
        return result

    async def _stream(self, operation: str, iterator: AsyncIterator[Any]) -> AsyncGenerator[Any, Any]:
        stream = self._stream_impl(operation, iterator)
        try:
            while True:
                with rpc_operation(operation) as current:
                    current.tracked = current.tracked or has_rpc_guard(self._client)
                    try:
                        item = await anext(stream)
                    except StopAsyncIteration:
                        return
                yield item
        finally:
            await stream.aclose()

    async def _stream_impl(self, operation: str, iterator: AsyncIterator[Any]) -> AsyncGenerator[Any, Any]:
        try:
            # Same ceiling-first order as _run (see there for the rationale).
            await self._await_outgoing_ceiling()
            self._check_flood_breaker(operation)
            await self._check_family_flood(operation)
            # #2005: same sustained-hour wait as _run, before the reservation.
            await self.await_history_sustained_slot(operation=operation)
            self._reserve_gate_slot(operation)
        except BaseException:
            close = getattr(iterator, "aclose", None)
            if close is not None:
                result = close()
                if inspect.isawaitable(result):
                    await result
            raise
        try:
            try:
                async for item in iterator:
                    yield item
            finally:
                aclose = getattr(iterator, "aclose", None)
                if aclose is not None:
                    result = aclose()
                    if inspect.isawaitable(result):
                        try:
                            await asyncio.wait_for(
                                result, timeout=STREAM_ITERATOR_CLOSE_TIMEOUT_SEC
                            )
                        except asyncio.TimeoutError:
                            self._logger.warning(
                                "%s: iterator close timed out after %.1fs",
                                operation,
                                STREAM_ITERATOR_CLOSE_TIMEOUT_SEC,
                            )
                        except Exception:
                            self._logger.debug("%s: iterator close failed", operation, exc_info=True)
        except HandledFloodWaitError:
            self._record_flood_breaker(operation, flooded=True)
            raise
        except Exception as exc:
            # Same non-flood re-raise + schema-drift translation as _run (#1549).
            try:
                translated = await self._translate_flood_wait(exc, operation)
            except Exception as untranslated:
                drifted = translate_schema_drift(untranslated, operation)
                if drifted is untranslated:
                    raise
                raise drifted from untranslated
            self._record_flood_breaker(
                operation, flooded=isinstance(translated, HandledFloodWaitError)
            )
            raise translated from exc
        else:
            # A stream that drained without flooding clears the account's
            # accumulated flood waits for this operation.
            self._record_flood_breaker(operation, flooded=False)

    def _reserve_gate_slot(
        self,
        operation: str,
        *,
        slots: int = 1,
        category: str | None = None,
        peer: str | None = None,
    ) -> None:
        """Reserve a proactive slot; unbound adapter sessions remain no-op safe."""
        if self._pool is None or self._phone is None:
            return
        if has_rpc_guard(self._client) and operation not in {
            "telegram_stream_messages", "telegram_stream_dialogs", "telegram_warm_dialog_cache",
            "telegram_fetch_me", "telegram_invoke_request",
        }:
            return
        gate = getattr(self._pool, "_rate_limit_gate", None)
        if not isinstance(gate, TelegramRateLimitGate):
            return
        # Access-layer rows fill the floodgate table's gaps before the
        # package lookup runs: category_for warns on unregistered tags, so a
        # known-gap tag must resolve here, not fall through (#1784).
        category = (
            category
            or _GATE_OPERATION_CATEGORIES.get(operation)
            or gate.category_for(operation)
        )
        if peer is not None:
            retry_after = gate.try_acquire(self._phone, category, slots=slots, peer=peer)
        elif slots == 1:
            retry_after = gate.try_acquire(self._phone, category)
        else:
            retry_after = gate.try_acquire(self._phone, category, slots=slots)
        if retry_after > 0:
            if peer is not None:
                self._logger.info(
                    "%s: per-peer %s rate-limited for %s; retry in %.1fs",
                    operation,
                    peer,
                    self._phone,
                    retry_after,
                )
                raise TelegramPeerRateLimitedError(self._phone, peer, retry_after)
            raise TelegramRateLimitedError(self._phone, category, retry_after)

    async def _await_outgoing_ceiling(self) -> None:
        """Pace this call through the pool's process-wide outgoing ceiling.

        WAITS instead of refusing (#1417) — unlike the per-account gate, no
        caller needs a new exception handler.  Unbound adapter sessions remain
        no-op safe, mirroring ``_reserve_gate_slot``.
        """
        if has_rpc_guard(self._client) or self._pool is None or self._phone is None:
            return
        ceiling = getattr(self._pool, "_outgoing_ceiling", None)
        if not isinstance(ceiling, OutgoingRateCeiling):
            return
        await ceiling.acquire()

    def _flood_breaker(self) -> FloodCircuitBreaker | None:
        """The pool's breaker, when this session is bound to one."""
        if self._pool is None or self._phone is None:
            return None
        breaker = getattr(self._pool, "_flood_breaker", None)
        return breaker if isinstance(breaker, FloodCircuitBreaker) else None

    def _pool_gate(self) -> TelegramRateLimitGate | None:
        """The pool's proactive gate, when this session is bound to one."""
        if self._pool is None:
            return None
        gate = getattr(self._pool, "_rate_limit_gate", None)
        return gate if isinstance(gate, TelegramRateLimitGate) else None

    async def _check_family_flood(self, operation: str) -> None:
        """Refuse pre-dispatch when this operation's read family is flooded (#1832).

        Same refusal type as the proactive gate — ``TelegramRateLimitedError`` —
        so every shared "operation unavailable, move on" handler covers it.
        Write families are NOT checked here: their account-wide state is
        enforced at client acquisition (lease pool / ``flood_wait_until``).
        """
        if self._pool is None or self._phone is None:
            return
        family = resolve_operation_family(
            operation,
            gate=self._pool_gate(),
            app_categories=_GATE_OPERATION_CATEGORIES,
        )
        if not is_read_family(operation, family):
            return
        deadline_getter = getattr(self._pool, "family_flood_deadline", None)
        if not callable(deadline_getter):
            return
        deadline = deadline_getter(self._phone, family)
        if inspect.isawaitable(deadline):
            deadline = await deadline
        if not isinstance(deadline, datetime):
            return
        if deadline.tzinfo is None:
            deadline = deadline.replace(tzinfo=timezone.utc)
        now = datetime.now(timezone.utc)
        if deadline <= now:
            return
        retry_after = (deadline - now).total_seconds()
        self._logger.info(
            "%s: %s family flooded on %s until %s; refused locally",
            operation,
            family,
            self._phone,
            deadline.isoformat(),
        )
        raise TelegramRateLimitedError(self._phone, family, retry_after)

    def _check_flood_breaker(self, operation: str) -> None:
        """Refuse the call when this operation is suspended for this account.

        Telegram publishes no rate limits to pre-empt, so this reacts to being
        throttled rather than trying to predict it (#1330/#1368).
        """
        if has_rpc_guard(self._client):
            return
        breaker = self._flood_breaker()
        if breaker is not None:
            breaker.check(operation, self._phone)

    def _record_flood_breaker(self, operation: str, *, flooded: bool) -> None:
        if has_rpc_guard(self._client):
            return
        breaker = self._flood_breaker()
        if breaker is None:
            return
        if flooded:
            breaker.record_flood(operation, self._phone)
        else:
            breaker.record_success(operation, self._phone)

    def reserve_rate_limit_slots(self, operation: str, *, slots: int = 1) -> None:
        """Atomically reserve slots before a compound Telegram operation."""
        self._reserve_gate_slot(operation, slots=slots)

    async def close(self) -> None:
        if self._disconnect_on_close:
            try:
                await self._client.disconnect()
            finally:
                await dispose_rpc_guard(self._client)

    async def abort(self) -> None:
        """Disconnect the underlying client, cancelling pending requests."""
        disconnect = getattr(self._client, "disconnect", None)
        if disconnect is None:
            return
        result = disconnect()
        if inspect.isawaitable(result):
            await result

    async def fetch_me(self) -> Any:
        return await self._run("telegram_fetch_me", self._client.get_me())

    async def fetch_profile_photo(self, entity: Any, *, file: Any) -> Any:
        return await self._run(
            "telegram_fetch_profile_photo",
            self._client.download_profile_photo(entity, file=file),
        )

    async def resolve_entity(self, peer: Any) -> Any:
        return await self._run("telegram_resolve_entity", self._client.get_entity(peer))

    async def get_entity(self, peer: Any) -> Any:
        return await self.resolve_entity(peer)

    async def resolve_input_entity(self, peer: Any) -> Any:
        return await self._run(
            "telegram_resolve_input_entity",
            self._client.get_input_entity(peer),
        )

    async def get_input_entity(self, peer: Any) -> Any:
        return await self.resolve_input_entity(peer)

    async def resolve_cached_input_entity(self, peer: Any) -> Any:
        """Resolve an InputPeer from Telethon's local session cache only."""
        try:
            session = object.__getattribute__(self._client, "session")
            resolver = session.get_input_entity
        except AttributeError as exc:
            raise ValueError("No local entity cache is available") from exc
        result = resolver(peer)
        if inspect.isawaitable(result):
            return await result
        return result

    async def fetch_peer_by_id(self, peer: Any) -> Any:
        """One bounded server-side fetch of a peer by its bare numeric id (#1772).

        channels.getChannels / messages.getChats / users.getUsers with
        access_hash=0: a single lightweight RPC — no GetDialogs sweep. Telethon
        persists entities from every response into the session store, so a
        resolve retried right after this finds the peer. Returns None (a
        *verified* miss for this account) when: the peer is not numeric, the
        client cannot serve raw requests, or Telegram answers CHANNEL_INVALID /
        CHANNEL_PRIVATE — anything else (floods, server errors, transport
        errors) propagates so the caller's machinery stays in charge: a
        terminal verdict may rest on a miss, never on Telegram's bad hour.
        """
        try:
            from telethon.errors import BadRequestError
            from telethon.tl.functions.channels import GetChannelsRequest
            from telethon.tl.functions.messages import GetChatsRequest
            from telethon.tl.functions.users import GetUsersRequest
            from telethon.tl.types import (
                Channel,
                Chat,
                InputChannel,
                InputUser,
                PeerChannel,
                PeerChat,
                PeerUser,
                User,
            )
        except ImportError:
            # Telethon not available (e.g. test env with stub backend).
            return None
        numeric = (
            getattr(peer, "channel_id", None)
            or getattr(peer, "chat_id", None)
            or getattr(peer, "user_id", None)
        )
        if not isinstance(numeric, int) or not callable(self._client):
            return None
        if isinstance(peer, PeerChannel):
            request = GetChannelsRequest(id=[InputChannel(numeric, access_hash=0)])
            response_field, wanted_type = "chats", Channel
        elif isinstance(peer, PeerChat):
            request = GetChatsRequest(id=[numeric])
            response_field, wanted_type = "chats", Chat
        elif isinstance(peer, PeerUser):
            request = GetUsersRequest(id=[InputUser(numeric, access_hash=0)])
            response_field, wanted_type = "users", User
        else:
            return None
        try:
            response = await self._run("telegram_fetch_peer_by_id", self._client(request))
        except BadRequestError:
            # CHANNEL_INVALID / CHANNEL_PRIVATE / …: the server answered that
            # this account cannot see the peer. A verified miss, not a
            # transport failure (#1772) — the caller keeps its miss semantics.
            return None
        for item in getattr(response, response_field, None) or []:
            # ChannelForbidden entries fail the isinstance check and are
            # skipped: access denied is not a resolution.
            if isinstance(item, wanted_type) and getattr(item, "id", None) == numeric:
                return item
        return None

    async def warm_dialog_cache(self) -> Any:
        operation = "telegram_warm_dialog_cache"
        get_dialogs = self._client.get_dialogs
        if (
            _is_native_telethon_method(self._client, "get_dialogs", TelegramClient.get_dialogs)
            and self._pool is not None
            and self._phone is not None
        ):
            # ``get_dialogs`` is implemented as ``iter_dialogs().collect()``.
            # Call the Telethon implementation with a proxy so every
            # paginated GetDialogsRequest, not just the logical operation, is
            # subject to the same per-phone gate.
            proxy = _PageGateClient(
                self,
                self._client,
                operation,
                request_types=(GetDialogsRequest,),
                page_category="dialogs_page",
            )
            awaitable = TelegramClient.get_dialogs(cast(Any, proxy))
        else:
            awaitable = get_dialogs()
        return await self._run(operation, awaitable)

    async def get_dialogs(self) -> Any:
        return await self.warm_dialog_cache()

    def stream_dialogs(self, **kwargs: Any) -> AsyncIterator[Any]:
        """Stream dialogs, optionally resuming from an offset.

        ``kwargs`` are forwarded to Telethon's ``iter_dialogs`` so a caller can
        resume a truncated sweep (``offset_date`` / ``offset_id`` /
        ``offset_peer``).  Passing none of them keeps the original behaviour:
        every dialog from the start, archived ones included (``folder=None``).
        """
        operation = "telegram_stream_dialogs"
        iterator = self._client.iter_dialogs(**kwargs)
        _bind_page_request_gate(
            iterator,
            self,
            operation,
            request_types=(GetDialogsRequest,),
            page_category="dialogs_page",
        )
        return self._stream(operation, iterator)

    def iter_dialogs(self) -> AsyncIterator[Any]:
        return self.stream_dialogs()

    def stream_messages(self, entity: Any, **kwargs: Any) -> AsyncIterator[Any]:
        operation = "telegram_stream_messages"
        iterator = self._client.iter_messages(entity, **kwargs)
        # Message pages are ceiling-only (gate_reserved=True inside the
        # proxy): the #1418 history calibration (24/30s) prices LOGICAL
        # streams, so per-account gating stays on the enclosing operation
        # while every physical page RPC — history, in-chat/global search,
        # topic replies, scheduled/ID variants — draws a process-wide
        # ceiling slot instead of bypassing it (#1827).  No per-account
        # quota is invented for uncalibrated page families.
        _bind_page_request_gate(
            iterator,
            self,
            operation,
            request_types=_MESSAGE_PAGE_REQUESTS,
            page_category=None,
        )
        return _GatedMessageIterator(self._stream(operation, iterator), self._client)

    def iter_messages(self, entity: Any, **kwargs: Any) -> AsyncIterator[Any]:
        return self.stream_messages(entity, **kwargs)

    async def publish_files(
        self,
        entity: Any,
        files: Any,
        *,
        caption: str | None = None,
        schedule: Any = None,
        reply_to: int | None = None,
        force_document: bool = False,
        silent: bool = False,
        before_send: Callable[[], Awaitable[None]] | None = None,
    ) -> Any:
        """Send ``files``; ``before_send`` is awaited where the request that creates
        the messages leaves (#2141) — after the upload, on Telethon's own
        ``send_file``. A double whose send does not pass through itself is
        marked before the whole call."""
        peer = peer_key(entity)
        options = {}
        if reply_to is not None:
            options["reply_to"] = reply_to
        if force_document:
            options["force_document"] = True
        if silent:
            options["silent"] = True
        marked_there = before_send if _is_telethons_own(self._client, "send_file") else None
        if before_send is not None and marked_there is None:
            await before_send()
        if schedule is not None or marked_there is not None:
            # A schedule is checked where its request leaves (#2077): the upload and
            # the gate waits before it can eat the lead, and Telegram publishes a
            # schedule less than ten seconds ahead at once.
            awaitable = scheduled_send_file(
                self._client, entity, files, caption=caption, schedule=schedule, before_send=marked_there, **options
            )
        else:
            awaitable = self._client.send_file(entity, files, caption=caption, schedule=schedule, **options)
        return await self._run("telegram_publish_files", awaitable, gate_peer=peer)

    async def send_message(self, entity: Any, message: Any, **kwargs: Any) -> Any:
        peer = peer_key(entity)
        return await self._run(
            "telegram_send_message",
            self._client.send_message(entity, message, **kwargs),
            gate_peer=peer,
        )

    async def forward_messages(self, entity: Any, messages: Any, from_peer: Any) -> Any:
        peer = peer_key(entity)
        return await self._run(
            "telegram_forward_messages",
            self._client.forward_messages(entity, messages, from_peer),
            gate_peer=peer,
        )

    async def edit_message(self, entity: Any, message: int, text: str, **kwargs: Any) -> Any:
        peer = peer_key(entity)
        return await self._run(
            "telegram_edit_message",
            self._client.edit_message(entity, message, text, **kwargs),
            gate_peer=peer,
        )

    async def pin_message(self, entity: Any, message: Any, *, notify: bool = False) -> Any:
        return await self._run(
            "telegram_pin_message",
            self._client.pin_message(entity, message, notify=notify),
        )

    async def unpin_message(self, entity: Any, message: Any = None) -> Any:
        return await self._run(
            "telegram_unpin_message",
            self._client.unpin_message(entity, message),
        )

    async def delete_messages(self, entity: Any, message_ids: list[int]) -> Any:
        return await self._run(
            "telegram_delete_messages",
            self._client.delete_messages(entity, message_ids),
        )

    async def delete_scheduled_messages(self, entity: Any, message_ids: list[int]) -> ScheduledDeletion:
        """Cancel server-side scheduled messages and read Telegram's answer (Telethon raw API)."""
        try:
            from telethon.tl.functions.messages import DeleteScheduledMessagesRequest
        except ImportError:
            # Telethon not available (e.g. test env with stub backend).
            return ScheduledDeletion([], {})
        return read_scheduled_deletion(
            await self._run(
                "telegram_delete_scheduled_messages",
                self._client(DeleteScheduledMessagesRequest(peer=entity, id=list(message_ids))),
            )
        )

    async def send_reaction(self, entity: Any, message_id: int, emoji: str | None) -> Any:
        """Set or clear a reaction to a message using the Telethon raw API."""
        try:
            from telethon.tl.functions.messages import SendReactionRequest
            from telethon.tl.types import ReactionEmoji, TypeReaction

            normalized_emoji = normalize_outgoing_reaction_emoji(emoji, allow_clear=True)
            reaction: list[TypeReaction] = []
            if normalized_emoji is not None:
                reaction.append(ReactionEmoji(emoticon=normalized_emoji))
            return await self._run(
                "telegram_send_reaction",
                self._client(
                    SendReactionRequest(
                        peer=entity,
                        msg_id=message_id,
                        reaction=reaction,
                    )
                ),
            )
        except ImportError:
            # Telethon not available (e.g. test env with stub backend)
            return None

    async def press_callback_button(self, entity: Any, message_id: int, data: bytes) -> Any:
        """Press a callback inline button with the Telethon raw API (#2297).

        ``None`` when the bot kept silent: the callback query reached Telegram either
        way — telethon's own ``MessageButton.click`` reads the same timeout as
        delivered, and so does this.
        """
        try:
            from telethon.errors import BotResponseTimeoutError
            from telethon.tl.functions.messages import GetBotCallbackAnswerRequest
        except ImportError:
            # Telethon not available (e.g. test env with stub backend)
            return None
        try:
            return await self._run(
                "telegram_press_callback_button",
                self._client(GetBotCallbackAnswerRequest(peer=entity, msg_id=int(message_id), data=data)),
            )
        except BotResponseTimeoutError:
            return None

    async def fetch_message_reaction_users(self, peer: Any, message_id: int, *, limit: int) -> Any:
        """One gated ``messages.getReactionsList`` dispatch (#1826).

        Reaction-user lookups fan out one RPC per reacted message; routing
        them through the raw client bypassed both the per-account budget and
        the process ceiling.  Ceiling and breaker semantics are ``_run``'s;
        local refusals raise :class:`TelegramRateLimitedError`, Telegram
        floods surface as :class:`HandledFloodWaitError` after the pool
        report — callers must not read either as "no reaction data".
        """
        from telethon.tl.functions.messages import GetMessageReactionsListRequest

        return await self._run(
            "telegram_fetch_reaction_users",
            self._client(
                GetMessageReactionsListRequest(
                    peer=peer,
                    id=int(message_id),
                    limit=limit,
                )
            ),
        )

    async def create_channel(
        self,
        *,
        title: str,
        about: str = "",
        broadcast: bool = True,
        megagroup: bool = False,
        _rate_limit_reserved: bool = False,
    ) -> Any:
        """Create a Telegram channel/chat using the Telethon raw API."""
        from telethon.tl.functions.channels import CreateChannelRequest

        return await self._run(
            "telegram_create_channel",
            self._client(
                CreateChannelRequest(
                    title=title,
                    about=about,
                    broadcast=broadcast,
                    megagroup=megagroup,
                )
            ),
            gate_reserved=_rate_limit_reserved,
        )

    async def update_channel_username(
        self,
        channel: Any,
        username: str,
        *,
        _rate_limit_reserved: bool = False,
    ) -> Any:
        """Set a public username for a channel using the Telethon raw API."""
        from telethon.tl.functions.channels import UpdateUsernameRequest

        return await self._run(
            "telegram_update_channel_username",
            self._client(UpdateUsernameRequest(channel, username)),
            gate_reserved=_rate_limit_reserved,
        )

    async def join_channel(self, channel: Any) -> Any:
        """Join a public channel or megagroup using the Telethon raw API."""
        from telethon.tl.functions.channels import JoinChannelRequest

        return await self._run("telegram_join_channel", self._client(JoinChannelRequest(channel)))

    async def import_chat_invite(self, invite_hash: str) -> Any:
        """Join a private chat/channel through an invite hash."""
        from telethon.tl.functions.messages import ImportChatInviteRequest

        return await self._run(
            "telegram_import_chat_invite",
            self._client(ImportChatInviteRequest(invite_hash)),
        )

    async def download_media(self, message: Any, *, file: Any = None) -> Any:
        return await self._run(
            "telegram_download_media",
            self._client.download_media(message, file=file),
        )

    async def get_participants(self, entity: Any, *, limit: int | None = None, search: str = "") -> Any:
        kwargs: dict[str, Any] = {}
        if limit is not None:
            kwargs["limit"] = limit
        if search:
            kwargs["search"] = search
        awaitable = self._collect_with_page_gate(
            "get_participants",
            TelegramClient.get_participants,
            "telegram_get_participants",
            (GetParticipantsRequest,),
            entity,
            **kwargs,
        )
        return await self._run("telegram_get_participants", awaitable)

    async def get_participant(self, entity: Any, participant: Any = None) -> Any:
        """One ``channels.getParticipant`` (#2154): the standing in the channel or supergroup
        ``entity`` of the account itself — ``participant`` unset — or of the user it names
        (#2325; TL: the participant is an input peer).

        Telethon resolves both arguments on the call, on a relayed client too: the
        channel becomes an ``InputChannel`` and ``InputPeerSelf`` stands for the account.
        """
        from telethon.tl.functions.channels import GetParticipantRequest
        from telethon.tl.types import InputPeerSelf

        peer = InputPeerSelf() if participant is None else participant
        return await self._run(
            "telegram_get_participant",
            self._client(GetParticipantRequest(channel=entity, participant=peer)),
        )

    def _collect_with_page_gate(
        self,
        client_method_name: str,
        native: Any,
        operation: str,
        request_types: tuple[type, ...],
        entity: Any,
        **kwargs: Any,
    ) -> Any:
        """Drive a native Telethon ``get_*`` collect through a page-gate proxy.

        ``get_*`` conveniences run ``iter_*(...).collect()``: without the
        proxy the pages inside a collect bypass every gate except the outer
        logical admission (#1827).  A non-native or unbound client keeps the
        plain call path.
        """
        client_method = getattr(self._client, client_method_name)
        if (
            _is_native_telethon_method(self._client, client_method_name, native)
            and self._pool is not None
            and self._phone is not None
        ):
            proxy = _PageGateClient(
                self,
                self._client,
                operation,
                request_types=request_types,
                page_category=None,
            )
            return native(proxy, entity, **kwargs)
        return client_method(entity, **kwargs)

    def stream_participants(self, entity: Any, **kwargs: Any) -> AsyncIterator[Any]:
        operation = "telegram_stream_participants"
        iterator = self._client.iter_participants(entity, **kwargs)
        _bind_page_request_gate(
            iterator,
            self,
            operation,
            request_types=(GetParticipantsRequest,),
            page_category=None,
        )
        return self._stream(operation, iterator)

    def iter_participants(self, entity: Any, **kwargs: Any) -> AsyncIterator[Any]:
        return self.stream_participants(entity, **kwargs)

    async def edit_admin(self, entity: Any, user: Any, **kwargs: Any) -> Any:
        return await self._run(
            "telegram_edit_admin",
            self._client.edit_admin(entity, user, **kwargs),
        )

    async def edit_admin_rights(
        self, entity: Any, user: Any, rights: Mapping[str, bool], *, title: str | None = None
    ) -> None:
        """An explicit grant (#2282): every right of ``CHANNEL_ADMIN_RIGHTS`` goes out with the
        value it was given and each one left out as ``False``. ``is_admin`` is not sent — it is
        what an unnamed right takes, and alone it is every right."""
        await self.edit_admin(entity, user, title=title, **explicit_admin_rights(rights))

    async def edit_permissions(self, entity: Any, user: Any, until_date: Any = None, **kwargs: Any) -> Any:
        if until_date is not None:
            kwargs["until_date"] = until_date
        return await self._run(
            "telegram_edit_permissions",
            self._client.edit_permissions(entity, user, **kwargs),
        )

    async def kick_participant(self, entity: Any, user: Any) -> Any:
        return await self._run(
            "telegram_kick_participant",
            self._client.kick_participant(entity, user),
        )

    async def add_member(self, chat: Any, user: Any) -> Any:
        """Add one user to a chat (#2301): ``messages.addChatUser`` for a basic group, with no
        history of it forwarded to the newcomer; ``channels.inviteToChannel`` for a supergroup or
        a channel. Both peers are resolved and checked before a request leaves."""
        from telethon.tl.functions.channels import InviteToChannelRequest
        from telethon.tl.functions.messages import AddChatUserRequest

        peer = _group_or_channel(await self.resolve_input_entity(chat))
        member = _member(await self.resolve_input_entity(user))
        if isinstance(peer, InputPeerChat):
            request: Any = AddChatUserRequest(chat_id=peer.chat_id, user_id=member, fwd_limit=0)
        else:
            request = InviteToChannelRequest(InputChannel(peer.channel_id, peer.access_hash), [member])
        return await self._run("telegram_add_member", self._client(request))

    async def export_invite(
        self,
        chat: Any,
        *,
        title: str | None = None,
        expire_date: datetime | None = None,
        usage_limit: int | None = None,
        before_send: Callable[[], Awaitable[None]] | None = None,
    ) -> Any:
        """Export a new invite link of a chat (#2301), ``messages.exportChatInvite``: named by
        ``title``, ending at ``expire_date`` (an aware moment — Telethon writes its Unix time on
        the wire), admitting ``usage_limit`` accounts — without the limits the link never expires
        and admits anyone. Every call exports a new link; the links a chat already has are not
        read. ``before_send`` is awaited where the request leaves, after the chat is resolved
        (#2141): a run stopped before that has exported nothing and may run again."""
        from telethon.tl.functions.messages import ExportChatInviteRequest

        peer = _group_or_channel(await self.resolve_input_entity(chat))
        if before_send is not None:
            await before_send()
        return await self._run(
            "telegram_export_invite",
            self._client(
                ExportChatInviteRequest(peer, title=title, expire_date=expire_date, usage_limit=usage_limit)
            ),
        )

    async def edit_folder(self, entity: Any, folder: int) -> Any:
        return await self._run(
            "telegram_edit_folder",
            self._client.edit_folder(entity, folder),
        )

    async def send_read_acknowledge(self, entity: Any, *, max_id: int | None = None) -> Any:
        kwargs: dict[str, Any] = {}
        if max_id is not None:
            kwargs["max_id"] = max_id
        return await self._run(
            "telegram_send_read_acknowledge",
            self._client.send_read_acknowledge(entity, **kwargs),
        )

    # --- base ---

    def set_proxy(self, proxy: Any) -> None:
        self._client.set_proxy(proxy)

    # --- uploads ---

    async def upload_file(self, file: Any, **kwargs: Any) -> Any:
        return await self._run("telegram_upload_file", self._client.upload_file(file, **kwargs))

    # --- downloads ---

    async def download_file(self, input_location: Any, file: Any = None, **kwargs: Any) -> Any:
        return await self._run(
            "telegram_download_file",
            self._client.download_file(input_location, file, **kwargs),
        )

    def stream_download(self, file: Any, **kwargs: Any) -> AsyncIterator[Any]:
        return self._stream(
            "telegram_stream_download",
            self._client.iter_download(file, **kwargs),
        )

    # --- dialogs ---

    def stream_drafts(self) -> AsyncIterator[Any]:
        return self._stream("telegram_stream_drafts", self._client.iter_drafts())

    async def get_drafts(self) -> Any:
        return await self._run("telegram_get_drafts", self._client.get_drafts())

    async def get_all_drafts(self) -> Any:
        """Raw messages.GetAllDraftsRequest: the raw entities are needed for
        message_html round-trips (#1854) — the client.get_drafts() wrapper
        drops them on the floor (telethon's Draft keeps only markdown-unparsed
        text)."""
        from telethon.tl.functions.messages import GetAllDraftsRequest

        return await self._run("telegram_get_all_drafts", self._client(GetAllDraftsRequest()))

    async def save_draft(
        self,
        entity: Any,
        message: str,
        *,
        entities: list | None = None,
        reply_to: int | None = None,
        no_webpage: bool = False,
    ) -> Any:
        """Raw messages.SaveDraftRequest — telethon 1.45 has no client.edit_draft (#1854)."""
        from telethon.tl.functions.messages import SaveDraftRequest
        from telethon.tl.types import InputReplyToMessage

        peer = await self.resolve_input_entity(entity)
        reply_to_peer = InputReplyToMessage(reply_to_msg_id=int(reply_to)) if reply_to is not None else None
        return await self._run(
            "telegram_save_draft",
            self._client(
                SaveDraftRequest(
                    peer=peer,
                    message=message,
                    no_webpage=no_webpage,
                    reply_to=reply_to_peer,
                    entities=list(entities) if entities else None,
                )
            ),
        )

    def conversation(self, entity: Any, **kwargs: Any) -> Any:
        return self._client.conversation(entity, **kwargs)

    # --- users ---

    async def is_bot(self) -> bool:
        return await self._run("telegram_is_bot", self._client.is_bot())

    async def is_user_authorized(self) -> bool:
        return await self._run(
            "telegram_is_user_authorized",
            self._client.is_user_authorized(),
        )

    async def get_me(self) -> Any:
        return await self.fetch_me()

    async def get_peer_id(self, peer: Any) -> int:
        return await self._run("telegram_get_peer_id", self._client.get_peer_id(peer))

    # --- chats ---

    def stream_admin_log(self, entity: Any, **kwargs: Any) -> AsyncIterator[Any]:
        operation = "telegram_stream_admin_log"
        iterator = self._client.iter_admin_log(entity, **kwargs)
        _bind_page_request_gate(
            iterator,
            self,
            operation,
            request_types=(GetAdminLogRequest,),
            page_category=None,
        )
        return self._stream(operation, iterator)

    async def get_admin_log(self, entity: Any, **kwargs: Any) -> Any:
        awaitable = self._collect_with_page_gate(
            "get_admin_log",
            TelegramClient.get_admin_log,
            "telegram_get_admin_log",
            (GetAdminLogRequest,),
            entity,
            **kwargs,
        )
        return await self._run("telegram_get_admin_log", awaitable)

    def stream_profile_photos(self, entity: Any, **kwargs: Any) -> AsyncIterator[Any]:
        operation = "telegram_stream_profile_photos"
        iterator = self._client.iter_profile_photos(entity, **kwargs)
        _bind_page_request_gate(
            iterator,
            self,
            operation,
            # Telethon 1.45 pages USER photos via photos.GetUserPhotos but
            # CHANNEL/CHAT photo history via messages.Search with the
            # chat-photos filter — both are this iterator's physical pages.
            request_types=(GetUserPhotosRequest, SearchRequest),
            page_category=None,
        )
        return self._stream(operation, iterator)

    async def get_profile_photos(self, entity: Any, **kwargs: Any) -> Any:
        awaitable = self._collect_with_page_gate(
            "get_profile_photos",
            TelegramClient.get_profile_photos,
            "telegram_get_profile_photos",
            (GetUserPhotosRequest, SearchRequest),
            entity,
            **kwargs,
        )
        return await self._run("telegram_get_profile_photos", awaitable)

    def action(self, entity: Any, action: str, **kwargs: Any) -> Any:
        return self._client.action(entity, action, **kwargs)

    async def get_permissions(self, entity: Any, user: Any = None) -> Any:
        return await self._run(
            "telegram_get_permissions",
            self._client.get_permissions(entity, user),
        )

    # --- updates ---

    async def set_receive_updates(self, enabled: bool) -> None:
        await self._run("telegram_set_receive_updates", self._client.set_receive_updates(enabled))

    async def run_until_disconnected(self) -> None:
        await self._run("telegram_run_until_disconnected", self._client.run_until_disconnected())

    def on(self, event: Any) -> Any:
        return self._client.on(event)

    def add_event_handler(self, callback: Any, event: Any = None) -> None:
        self._client.add_event_handler(callback, event)

    def remove_event_handler(self, callback: Any, event: Any = None) -> bool:
        return self._client.remove_event_handler(callback, event)

    def list_event_handlers(self) -> list:
        return self._client.list_event_handlers()

    async def catch_up(self) -> None:
        await self._run("telegram_catch_up", self._client.catch_up())

    # --- bots ---

    async def inline_query(self, bot: Any, query: str, **kwargs: Any) -> Any:
        return await self._run(
            "telegram_inline_query",
            self._client.inline_query(bot, query, **kwargs),
        )

    # --- buttons ---

    def build_reply_markup(self, buttons: Any) -> Any:
        return self._client.build_reply_markup(buttons)

    # --- account ---

    def takeout(self, **kwargs: Any) -> Any:
        return self._client.takeout(**kwargs)

    async def end_takeout(self, success: bool) -> None:
        await self._run("telegram_end_takeout", self._client.end_takeout(success))

    # --- existing ---

    async def remove_dialog(self, entity: Any) -> None:
        await self._run("telegram_remove_dialog", self._client.delete_dialog(entity))

    async def delete_channel(self, entity: Any) -> None:
        """Permanently delete a channel/supergroup (only the creator may do this)."""
        from telethon.tl.functions.channels import DeleteChannelRequest

        await self._run(
            "telegram_delete_channel",
            self._client(DeleteChannelRequest(channel=entity)),
        )

    async def delete_chat(self, chat_id: int) -> None:
        """Permanently delete a legacy small group."""
        from telethon.tl.functions.messages import DeleteChatRequest

        await self._run(
            "telegram_delete_chat",
            self._client(DeleteChatRequest(chat_id=chat_id)),
        )

    async def invoke_request(self, request: Any) -> Any:
        return await self._run("telegram_invoke_request", self._client(request))

    async def __call__(self, request: Any) -> Any:
        return await self.invoke_request(request)

    async def lookup_search_posts_flood(self, query: str = "") -> Any:
        from telethon.tl.functions.channels import CheckSearchPostsFloodRequest

        return await self.invoke_request(CheckSearchPostsFloodRequest(query=query))

    async def search_posts_batch(
        self,
        query: str,
        *,
        offset_rate: int,
        offset_peer: Any,
        offset_id: int,
        limit: int,
    ) -> Any:
        from telethon.tl.functions.channels import SearchPostsRequest

        return await self.invoke_request(
            SearchPostsRequest(
                query=query,
                offset_rate=offset_rate,
                offset_peer=offset_peer,
                offset_id=offset_id,
                limit=limit,
            )
        )

    async def fetch_full_channel(self, entity: Any) -> Any:
        from telethon.tl.functions.channels import GetFullChannelRequest

        return await self.invoke_request(GetFullChannelRequest(entity))

    async def fetch_full_chat(self, entity: Any) -> Any:
        from telethon.tl.functions.messages import GetFullChatRequest

        return await self.invoke_request(GetFullChatRequest(entity))

    async def get_broadcast_stats(self, entity: Any) -> Any:
        from telethon.tl.functions.stats import GetBroadcastStatsRequest

        return await self.invoke_request(GetBroadcastStatsRequest(channel=entity))

    async def get_message_stats(self, entity: Any, msg_id: int) -> Any:
        """One post's statistics (#2453): ``stats.getMessageStats`` — admin-only, read-only."""
        from telethon.tl.functions.stats import GetMessageStatsRequest

        return await self.invoke_request(GetMessageStatsRequest(channel=entity, msg_id=int(msg_id)))

    async def load_async_graph(self, token: str) -> Any:
        """A statistics graph Telegram has not drawn yet (#2453): ``stats.loadAsyncGraph`` —
        read-only, takes the token alone, no entity."""
        from telethon.tl.functions.stats import LoadAsyncGraphRequest

        return await self.invoke_request(LoadAsyncGraphRequest(token=str(token)))

    async def fetch_forum_topics(self, entity: Any, *, limit: int = 100) -> Any:
        from telethon.tl.functions.messages import GetForumTopicsRequest

        return await self.invoke_request(
            GetForumTopicsRequest(
                peer=entity,
                offset_date=None,
                offset_id=0,
                offset_topic=0,
                limit=limit,
            )
        )

    async def fetch_forum_topic(self, entity: Any, topic_id: int) -> Any:
        """One forum topic by its id (#2284): ``messages.getForumTopicsByID``.

        The answer (``messages.ForumTopics``) carries a live ``ForumTopic`` or a
        ``ForumTopicDeleted`` for the id; an id that is no topic of the chat it
        refuses. Judged by the caller, as ``fetch_forum_topics`` is.
        """
        from telethon.tl.functions.messages import GetForumTopicsByIDRequest

        return await self.invoke_request(
            GetForumTopicsByIDRequest(peer=entity, topics=[int(topic_id)])
        )

    async def check_chat_invite(self, invite_hash: str) -> Any:
        """A read-only lookup of an invite link (#2165): ``messages.checkChatInvite`` —
        what the link names now, and the chat it stood for once the account is in it
        (``ChatInviteAlready`` carries the chat). The hash alone: no entity, no join —
        the request follower asks the link a join request was sent through, and never
        presses one. Whatever the link refuses raises, for the caller to report.
        """
        from telethon.tl.functions.messages import CheckChatInviteRequest

        return await self._run(
            "telegram_check_chat_invite",
            self._client(CheckChatInviteRequest(hash=str(invite_hash))),
        )


def adapt_transport_session(
    candidate: Any,
    *,
    disconnect_on_close: bool = False,
    phone: str | None = None,
    pool: Any | None = None,
) -> TelegramTransportSession:
    if isinstance(candidate, TelegramTransportSession):
        # Preserve the object identity: callers and tests may instrument the
        # leased session methods.  Binding is per leased account, so updating
        # this adapter is safe and avoids losing those wrappers.
        if phone is not None:
            candidate._phone = phone
        if pool is not None:
            candidate._pool = pool
        bind_rpc_guard(candidate._client, candidate._pool, candidate._phone)
        return candidate
    return TelegramTransportSession(
        candidate,
        disconnect_on_close=disconnect_on_close,
        phone=phone,
        pool=pool,
    )


@dataclass
class BackendClientLease:
    phone: str
    session: TelegramTransportSession
    backend_name: str
    disconnect_on_release: bool = True


class TelegramBackend(ABC):
    name: str

    @abstractmethod
    async def acquire_client(self, account: Account, *, ephemeral: bool = False) -> BackendClientLease:
        """``ephemeral``: a short-lived client for a stateful flow — a second connection
        that never replaces the pooled one (#817)."""
        raise NotImplementedError

    async def release(self, lease: BackendClientLease) -> None:
        if lease.disconnect_on_release:
            await lease.session.close()


class TelethonCliBackend(TelegramBackend):
    """Builds every client this process owns through telethon-cli (#1681, #2285).

    There is no other backend: whatever this one cannot do stops the operation with a
    :class:`TelethonCliRequiredError` before a request leaves.
    """

    name = "telethon_cli"

    def __init__(
        self,
        auth: TelegramAuth,
        materializer: SessionMaterializer,
        transport: str = "hybrid",
        client_logger_provider: Callable[[str], logging.Logger] | None = None,
        client_preparer: Callable[[Any, Account], None] | None = None,
    ):
        self._auth = auth
        self.client_preparer = client_preparer
        self._materializer = materializer
        self._transport = transport
        # Per-phone Telethon base loggers for the MTProto watchdog (#556).
        self.client_logger_provider = client_logger_provider

    def _protect(self, account: Account, client: Any) -> None:
        """Put ``client`` under flood protection before its first request, or refuse it (#2285).

        The one seam this project keeps for telethon-cli #8, landed as telethon-cli #9:
        ``create_client`` now attaches the CLI's own per-command gate before it returns
        the client — fail-closed, its refusal raised there in telethon-cli's own words —
        and this seam hands that attach off. The contract:

        * in — the client ``telethon_cli.runtime.create_client`` just built, not yet
          connected; the CLI's per-command gate (a fresh in-memory one, none of this
          app's budgets) is detached here and the pool's dispatch guard binds in its
          place, before connect — exactly one gate at the dispatch boundary, the shared
          one with this app's flood/backoff/resolve/process budgets (#1681). Nothing
          runs in between: the client is not connected until below;
        * protection raised — the pool's dispatch guard is on the client
          (``has_rpc_guard``);
        * a live Telethon client that comes out unprotected never connects. Transport
          doubles keep the adapter-level gating (``bind_rpc_guard``'s own rule).
        """
        try:
            detach_unowned_rpc_gate(client)
        except Exception as exc:
            raise TelethonCliRequiredError(
                "telethon-cli left its own floodgate on the client and it could not be "
                f"handed off to the pool guard: {error_text(exc)}. Nothing was sent to "
                "Telegram."
            ) from exc
        try:
            if self.client_preparer is not None:
                self.client_preparer(client, account)
        except Exception as exc:
            raise TelethonCliRequiredError(
                "telethon-cli built the Telegram client, but its flood protection could not be "
                f"initialized: {error_text(exc)}. Nothing was sent to Telegram."
            ) from exc
        if isinstance(client, TelegramClient) and not has_rpc_guard(client):
            raise TelethonCliRequiredError(
                "telethon-cli built the Telegram client, but its flood protection did not attach: "
                "nothing was sent to Telegram. The client is refused rather than sent unprotected; "
                "check that tg-agent, tg-shared and telethon-cli are the versions this release pins."
            )

    async def acquire_client(self, account: Account, *, ephemeral: bool = False) -> BackendClientLease:
        # #2285: everything that can refuse the operation comes first, before a client exists.
        runtime = require_telethon_cli()
        if self._transport == "subprocess":
            raise TelethonCliRequiredError(
                "cli_transport 'subprocess' cannot carry a live Telegram client, and telethon-cli is "
                "required for every Telegram operation. Nothing was sent to Telegram. Set "
                "TG_CLI_TRANSPORT to in_process or hybrid."
            )

        session_path = self._materializer.materialize(account.phone, account.session_string)
        env_file = self._materializer.ensure_empty_env_file()
        namespace = SimpleNamespace(
            api_id=self._auth.api_id,
            api_hash=self._auth.api_hash,
            session=session_path,
            password=None,
            env_file=env_file,
        )
        client: TelegramClient | None = None
        try:
            try:
                client = cast(TelegramClient, runtime.create_client(namespace))
            except Exception as exc:
                # The CLI would not build the client — its configuration, a session file it
                # cannot open. Its own reason is the actionable one (telethon-cli words it).
                raise TelethonCliRequiredError(
                    "telethon-cli could not build the Telegram client: "
                    f"{error_text(exc)}. Nothing was sent to Telegram."
                ) from exc
            # create_client() forwards no TelegramClient kwargs but the proxy its own
            # config carries, and MTProtoSender captures both in its __init__ — a write to
            # the client after the constructor changes nothing. So no pool client gets
            # connection_retries=None, retry_delay=2 (what the native backend removed in
            # #2285 used to pass): Telethon's default stays (5 attempts 1 s apart) until
            # telethon-cli exposes the kwargs (#1681).
            client.flood_sleep_threshold = 0
            self._protect(account, client)
            # Network-level MTProto proxy (TG_PROXY → Telethon proxy= dict);
            # safe before connect(). Unrelated to _PageGateClient,
            # whose "proxy" is a request wrapper, not a network route.
            if self._auth.proxy is not None:
                client.set_proxy(self._auth.proxy)
            # An ephemeral client (a stateful flow's second connection) is short-lived and
            # never replaces the pooled one: the per-phone watchdog logger would
            # misattribute its security warnings to the phone and reconnect the healthy
            # pooled client (#817).
            if not ephemeral and self.client_logger_provider is not None:
                # create_client() does not expose Telethon's base_logger=, and
                # MTProtoSender captures its logger in __init__ — rebind both
                # BEFORE connect() so the watchdog sees this client (#556). This
                # is the one private write left on a CLI-built client (#1681).
                bind_telethon_base_logger(
                    client, self.client_logger_provider(account.phone)
                )
            # The strict saved-session funnel (#2238): Telethon's own
            # is_user_authorized swallows a probe FloodWait into a cached
            # False, which ended a throttled connect as "Session is no longer
            # valid". The funnel raises no verdict for a wait — the FloodWait
            # propagates and the handler below translates it. No private
            # client writes beyond the logger rebind above (the #1681 pin).
            if not await self._auth.connect_and_authorize_saved_session(
                client, phone=account.phone
            ):
                await _disconnect_client_safely(client, phone=account.phone)
                client = None
                raise BackendAcquireError(f"Session is no longer valid for {account.phone}")
            return BackendClientLease(
                phone=account.phone,
                session=TelegramTransportSession(client),
                backend_name=self.name,
            )
        except FloodWaitError as exc:
            # The saved-session probe's FloodWait propagates from the strict
            # funnel (#2238) — a wait with a deadline, not a broken session.
            # The pool defers with the retry deadline instead of a dead-session verdict.
            # The wait is Telegram's answer (#2271): the refusal carries the RPC
            # it named and the telegram source, so the receipt names the server's
            # wait, never a local flood-guard refusal.
            if client is not None:
                await _disconnect_client_safely(client, phone=account.phone)
            refusal = TelegramRateLimitedError(account.phone, "auth", float(exc.seconds))
            request = getattr(exc, "request", None)
            if request is not None:
                cast(Any, refusal).rpc = type(request).__name__
            cast(Any, refusal).source = "telegram"
            raise refusal from exc
        except Exception:
            if client is not None:
                await _disconnect_client_safely(client, phone=account.phone)
            raise


class RelayBackend(TelegramBackend):
    """Clients without an auth key: the session owner's connection does the I/O (#1868)."""

    name = "relay"

    def __init__(
        self,
        connection: Any,
        *,
        api_id: int = 0,
        api_hash: str = "",
        client_preparer: Callable[[Any, Account], None] | None = None,
    ):
        self._connection = connection
        self._api_id = api_id
        self._api_hash = api_hash
        self.client_preparer = client_preparer

    async def acquire_client(self, account: Account, *, ephemeral: bool = False) -> BackendClientLease:
        from tg_agent.telegram.relay import RelayAccountUnavailableError, RelayTelegramClient

        if account.phone not in self._connection.phones and account.phone not in (
            await self._connection.refresh_phones()
        ):
            raise RelayAccountUnavailableError(
                f"the session owner has no live connection for {account.phone}"
            )
        client = RelayTelegramClient(self._connection, account.phone, self._api_id, self._api_hash)
        if self.client_preparer is not None:
            self.client_preparer(client, account)
        client.flood_sleep_threshold = 0
        await client.connect()
        # Cached peers resolve offline, like on the owner's own session — native
        # leases too: sends, publishing and live reads take those.
        await client.load_owner_entities()
        return BackendClientLease(
            phone=account.phone,
            session=TelegramTransportSession(client),
            backend_name=self.name,
        )


class BackendRouter:
    """Hands every client this process owns to one backend: telethon-cli (#2285).

    A session-owner relay, when present, takes every request instead — the owner's
    connection is the one that reaches Telegram, and in its own process it is built
    through the CLI backend by this same router.
    """

    def __init__(
        self,
        *,
        primary: TelegramBackend,
        relay: RelayBackend | None = None,
    ):
        self._primary = primary
        self._relay = relay
        if relay is None:
            # Refused here, once, before any account is touched (#2285): the reason
            # reaches the operator as this error, not as one failure line per account.
            require_telethon_cli()

    async def acquire_client(
        self,
        account: Account,
        *,
        force_native: bool = False,
    ) -> BackendClientLease:
        """``force_native`` — the name predates #2285 — asks for an ephemeral client: a
        short-lived second connection that never replaces the pooled session."""
        if self._relay is not None:
            # A relayed pool never touches the auth key: no lock, no session
            # file, no client of its own — the owner holds the only connection.
            return await self._relay.acquire_client(account, ephemeral=force_native)
        # Cross-process guard (#1548): two processes must never open MTProto
        # connections with the same auth key (AuthKeyDuplicatedError risk).
        # Waits out the holder within the configured grace, then raises
        # SessionLockError naming the holder PID. No-op for a fresh/empty
        # session string (interactive auth flows), re-entrant in-process.
        await acquire_session_lock(account.session_string, phone=account.phone)
        # No fallback (#2285): a failure of the CLI is the operation's failure. An
        # AuthKeyDuplicatedError in particular is never retried on a second client
        # of the same auth key.
        return await self._primary.acquire_client(account, ephemeral=force_native)

    async def release(self, lease: BackendClientLease) -> None:
        if lease.backend_name == "direct":
            return  # persistent session, nothing to release
        if self._relay is not None and lease.backend_name == self._relay.name:
            await self._relay.release(lease)
            return
        await self._primary.release(lease)
