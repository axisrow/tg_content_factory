"""Shared Collector sentinels and exceptions (#1137)."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Iterable
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, cast

from telethon.errors import TypeNotFoundError

from tg_agent.models import Channel, Message
from tg_agent.utils.errors import error_text

_UNKNOWN_TL_TYPE_NOTE = "unknown Telegram TL type, waiting for Telethon update"


def unknown_tl_type_note(exc: BaseException) -> str | None:
    """Note for a Telegram TL type newer than the installed Telethon schema, else ``None``.

    The response cannot be parsed (unknown object length) and nothing local can fix it —
    callers skip the channel with a warning instead of an ERROR traceback. The constructor
    id tells different unknown types apart in the DB/log.
    """
    if not isinstance(exc, TypeNotFoundError):
        return None
    ctor = getattr(exc, "invalid_constructor_id", None)
    return f"{_UNKNOWN_TL_TYPE_NOTE} (constructor 0x{ctor:08x})" if isinstance(ctor, int) else _UNKNOWN_TL_TYPE_NOTE


# Sentinel returned by Collector._acquire_collection_client to tell the
# collection loop to retry (transient flood wait or dialog-prefetch flood) —
# the moral equivalent of the inline `continue` it replaced.
_ACQUIRE_RETRY = object()


class _StreamOutcome:
    """Mutable out-params for ``Collector._stream_channel_messages``.

    The streaming loop can be aborted mid-way by a FloodWait/idle-timeout raised
    from inside the Telethon iterator. These flags are written **in place** (not
    returned) so the caller's ``finally`` still sees them even when the streamer
    raised before returning — exactly the visibility the old ``nonlocal`` block
    had. ``messages_batch`` is shared the same way (the caller passes its list
    and the streamer mutates it in place via ``append``/``clear``).
    """

    __slots__ = ("archive", "retire_client", "stop_due_to_persistence_error")

    def __init__(self) -> None:
        # #2164: what the pass reads where the channel has an archive it may not
        # have read to its end — ``None`` where there is nothing to decide, else
        # ``"archive"`` from the first post dated before the boundary, or
        # ``"new"`` from the first one dated at or after it.
        self.archive: str | None = None
        self.retire_client = False
        self.stop_due_to_persistence_error = False



@dataclass(slots=True)
class CollectionPassState:
    """Mutable progress owned by exactly one account's collection pass."""

    channel_id: int
    min_id: int
    phone: str
    channel_log_name: str
    total_before: int
    is_first_run: bool
    should_notify: bool
    progress_callback: Callable[[int], Awaitable[None]] | None = None
    cancel_event: asyncio.Event | None = None
    messages_batch: list[Message] = field(default_factory=list)
    notification_messages: list[Message] = field(default_factory=list)
    collected_count: int = 0
    saw_topic_message: bool = False
    persisted_max_msg_id: int = field(init=False)
    flood_wait_sec: int | None = None
    flood_wait_operation: str | None = None
    schema_drift_exc: TypeNotFoundError | None = None
    stop_due_to_persistence_error: bool = False
    stream_idle_timeout: bool = False
    # Why the read was blocked, when the idle timeout fired under a gate
    # window, a breaker suspension or a stored family pause (#2004) — carried
    # to the task note.
    blocked_note: str | None = None
    stream_outcome: _StreamOutcome = field(default_factory=_StreamOutcome)
    # The first write the pass could not make (#2149); the pass raises it
    # once its client is released. A later one adds nothing the log lacks.
    persistence_error: CollectionPersistenceError | None = None

    def __post_init__(self) -> None:
        self.persisted_max_msg_id = self.min_id


@dataclass(slots=True)
class CollectionRun:
    """Where the passes of one collection run continue (#2055).

    A ``full`` read starts at the bottom while the channel row's cursor may sit
    at the top, and the cursor only moves forward: the row never says how far
    such a read got. The run does — ``saved_at`` is the id the last pass's
    stored messages end with, where the next one starts. Only a run that keeps
    its own place has it: a ``full`` read, or one continued from a saved place
    (``own_place``). Every other run continues from the row's cursor, as before.
    """

    own_place: bool = False
    saved_at: int | None = None

    def saved(self, state: CollectionPassState) -> None:
        """A pass of the run is over: remember where its stored messages end."""
        if self.own_place:
            self.saved_at = state.persisted_max_msg_id

    def resume(self, channel: Channel) -> Channel:
        """The channel the next pass starts from after one was cut short: the
        row as re-read, at the place the cut pass stored — not at the row's
        cursor, which may sit above it. No place yet — the row's own cursor."""
        if not self.own_place or self.saved_at is None:
            return channel
        return channel.model_copy(update={"last_collected_id": self.saved_at})

    def report(self, exc: Exception) -> None:
        """The run ended with ``exc``: tell its task where the next pass starts
        (``cut_pass_place`` reads it). Nothing saved — nothing to say."""
        if self.own_place and self.saved_at:
            cast(Any, exc).collection_resume_from = self.saved_at


#: The run of a pass that starts from the channel row's cursor: it keeps no place of its own.
ROW_CURSOR_RUN = CollectionRun()


def cut_pass_place(exc: BaseException) -> int | None:
    """Where the cut pass of a run saved, as :meth:`CollectionRun.report` left it
    on the exception that ended the run, or ``None`` when it said nothing. Only
    an id above zero is read — the attribute is set on exceptions of any class."""
    saved_at = getattr(exc, "collection_resume_from", None)
    return saved_at if isinstance(saved_at, int) and saved_at > 0 else None


def _format_channel_log_name(channel: Channel) -> str:
    username = (channel.username or "").strip().lstrip("@")
    if username:
        return f"@{username}"

    title = (channel.title or "").strip()
    return title or "no username"


class ChannelCollectionTerminalError(Exception):
    """The channel cannot be collected again until an operator fixes its row.

    ``code`` is one of ``collection_queue.TERMINAL_USERNAME_CODES``: the queue
    stamps the channel with it and the bulk enqueue defers the row instead of
    spending another resolve on it every round (#1783, #1805). Deliberately not
    a ``ValueError`` — the resolver treats that as a peer miss and would swallow
    the verdict.
    """

    def __init__(self, code: str, detail: str = "") -> None:
        super().__init__(f"{code}: {detail}" if detail else code)
        self.code = code


class NoActiveStatsClientsError(RuntimeError):
    """Raised when there are no active connected clients for stats collection."""


class CollectionStreamIdleError(Exception):
    """A collection pass the stream idle timeout cut short (#2015).

    Raised after the pass flushed what it read: those messages are stored and
    the pass's place sits past them, so nothing read is lost — what remains is
    the tail the silent stream never delivered. A task that owns such a pass is
    not complete; it continues from that place — the channel row's cursor
    where it could follow it, the payload's ``resume_from`` where it could not
    (#2055).

    ``collected`` is how many messages this pass saved, ``timeout_sec`` the
    idle cap that fired, ``blocked`` the guard that held the read (#2004) or
    ``None``, and ``retry_at`` the moment that guard's window opens — ``None``
    for a stream that went silent on its own.
    """

    def __init__(
        self,
        *,
        collected: int,
        timeout_sec: float,
        blocked: str | None = None,
        retry_at: datetime | None = None,
    ) -> None:
        reason = f"Stream idle timeout: no new message for {timeout_sec:g} s"
        if blocked is not None:
            reason += f"; the read was blocked: {blocked}"
        super().__init__(f"{reason}; {collected} message(s) saved by this pass, the tail was not read")
        self.collected = collected
        self.timeout_sec = timeout_sec
        self.blocked = blocked
        self.retry_at = retry_at


class CollectionPersistenceError(Exception):
    """A collection pass could not write what it read to the database (#2149).

    Raised instead of a count, so no task completes as if the pass had stored
    everything. The channel's ``last_collected_id`` never sits past a message
    that is not stored: the next pass reads the unsaved part again.

    The reason is built from ``stage`` — the write that failed: ``"messages"``
    (read messages were not stored whole), ``"progress"`` (the task's count) or
    ``"cursor"`` (the channel's ``last_collected_id``) —, ``unsaved`` (how many
    read messages are not stored) and ``cursor`` (the ``last_collected_id`` that
    could not be written); these three are not kept. The object carries
    ``collected`` — how many this pass stored before the failed write — and
    ``cause``, the database error, or ``None`` when the insert only left the
    messages missing: it logs its own error and answers 0.

    ``read_again`` is how many of ``collected`` the next pass reads once more.
    The pass sets it when the cursor write of its round failed, whichever
    write is kept as the reason — an earlier refusal included: the cursor
    stayed where the round began, below what the round stored, and that part
    is no base for the retry's count (#2170).
    """

    def __init__(
        self,
        *,
        stage: str,
        unsaved: int = 0,
        collected: int = 0,
        cursor: int | None = None,
        cause: BaseException | None = None,
    ) -> None:
        if stage == "messages":
            failed = f"{unsaved} message(s) read by this pass were not stored"
            rest = f"; {collected} stored before them" if collected else ""
        elif stage == "progress":
            failed = "the task's progress could not be written"
            rest = f"; {collected} message(s) read by this pass are stored"
        elif stage == "cursor":
            failed = f"the channel's last_collected_id could not be moved to {cursor}"
            rest = f"; {collected} message(s) read by this pass are stored and will be read again"
        else:
            raise ValueError(f"unknown persistence stage: {stage}")
        if cause is not None:
            # The reason reaches a task row: a message-less error is named by
            # its class and a long one is capped (#1968).
            failed += f" ({error_text(cause)})"
        super().__init__(f"Write failed: {failed}{rest}")
        self.collected = collected
        self.cause = cause
        self.read_again = 0  # the pass sets it when its cursor write failed


class NoActiveCollectionClientsError(RuntimeError):
    """Raised when there are no active connected clients for message collection."""


def format_flooded_accounts(
    accounts: Iterable[tuple[str, datetime, str]] | None,
) -> str:
    """Per-account flood windows for the pool-exhausted errors (#1847).

    ``accounts`` is (phone, blocked_until, sources) rows — sources names what
    blocks the account ("account-wide", "family: <name>", "unknown"). Empty
    input renders as "" so callers can append unconditionally.
    """
    if not accounts:
        return ""
    lines = ["Per-account flood windows (#1847):"]
    for phone, until, sources in accounts:
        lines.append(f"  {phone}: until {until.isoformat()} ({sources})")
    return "\n" + "\n".join(lines)


class AllStatsClientsFloodedError(RuntimeError):
    """Raised when all active connected clients are in flood-wait."""

    def __init__(
        self,
        retry_after_sec: int,
        next_available_at: datetime,
        accounts: Iterable[tuple[str, datetime, str]] | None = None,
    ):
        super().__init__(
            "All active clients are flood-waited until "
            f"{next_available_at.isoformat()} (retry in {retry_after_sec}s)"
            + format_flooded_accounts(accounts)
        )
        self.retry_after_sec = retry_after_sec
        self.next_available_at = next_available_at


class AllCollectionClientsFloodedError(RuntimeError):
    """Raised when all active connected clients are in flood-wait.

    ``accounts`` keeps the per-account rows (phone, blocked_until, sources) of
    the pick's own ruler (#1847) — what blocks which account until when. The
    deferral notes name them; a window without its limiter and its account is
    the bare "all accounts in Flood Wait" (#2004).
    """

    def __init__(
        self,
        retry_after_sec: int,
        next_available_at: datetime,
        accounts: Iterable[tuple[str, datetime, str]] | None = None,
    ):
        super().__init__(
            "All active clients are flood-waited until "
            f"{next_available_at.isoformat()} (retry in {retry_after_sec}s)"
            + format_flooded_accounts(accounts)
        )
        self.retry_after_sec = retry_after_sec
        self.next_available_at = next_available_at
        self.accounts: tuple[tuple[str, datetime, str], ...] = tuple(accounts or ())
