"""``messages wait --chat``: the settled incoming-message long-poll (#1871).

One blocking call replaces the blind ``messages read --live`` polling loop: the
process subscribes to live ``NewMessage`` updates, collects a *settled burst*
(every new message in the chat resets the ``--settle-ms`` timer, so "file +
text" or three rapid lines arrive as one record) and exits.

Two producers feed the same collector:

- **Session-owner relay** (worker daemon or gateway live): the CLI never sees
  updates — only the owner's connection receives them. A ``wait.messages``
  relay op attaches a temporary Telethon handler on the owner's client and
  pushes matches over the existing relay push channel. The op's window follows
  the same two deadlines as the collector (``first_wait_sec``, then the settle
  tail re-armed by every pushed match), so a long burst is not cut short. The
  subscriber's exit ends the op with a ``wait.stop``; the window is the backstop
  for a caller that could not send it.
- **No daemon**: this process holds the only connection, so the handler is
  attached to its own client directly (the ``dm_listener`` pattern: async
  callback, exceptions never escape into the recv loop).

The ``--timeout`` deadline applies to the *first* matching message; the settle
tail after it may run past the deadline by design — that is the debounce.

The join watch of ``dialogs join`` (#2154) reuses both producers for a window of
its own: :func:`chat_events` is the subscription, and :func:`collect_window`
keeps every arrival until the window closes — there the first message must not
end the wait, an anti-bot's challenge follows other messages into the chat.
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from typing import Any

logger = logging.getLogger(__name__)

DEFAULT_SETTLE_MS = 6000
DEFAULT_WAIT_TIMEOUT_SEC = 60

PUSH_KIND = "wait.message"

#: The fields the join watch reads (#2154). They ride a push only when the subscriber
#: asked for them (``watch_fields``): a CLI on an older build builds its record from the
#: first seven keys and has no place for these.
WATCH_FIELDS = ("sender_id", "is_bot", "has_buttons", "mentioned")

#: How much longer than the waiting CLI's own deadline the session owner keeps
#: a relayed wait alive (#1981): a push still has to reach the CLI. The CLI's
#: disconnect ends the op first whenever it is done waiting.
RELAY_GRACE_SEC = 5.0

#: How long a subscriber's exit waits for the owner to confirm its ``wait.stop``:
#: best effort — an owner without the op, or a link that is already gone, leaves
#: the op to its own window.
STOP_TIMEOUT_SEC = 2.0


class WaitTimeoutError(Exception):
    """No matching incoming message arrived within ``--timeout``."""


class WaitWindowClosedError(Exception):
    """The session owner ended the listening window while this subscriber still waited
    (#2188): nothing is pushed any more, and a queue that only went silent would read
    as a quiet chat. Raised by the collector of a subscription that asked to be told."""

    def __init__(self) -> None:
        super().__init__("the session owner stopped listening before the window ended")


@dataclass(frozen=True)
class NormalizedIncoming:
    """One matching incoming message, serialized identically on both paths."""

    phone: str
    chat_id: int | None
    chat_title: str | None
    message_id: int | None
    sender_name: str | None
    text: str | None
    date: str | None
    # What the join watch reads to tell an anti-bot's challenge (#2154). They
    # came after this record's first users: a session owner on an older build
    # pushes without them, and the defaults keep such a record loadable.
    sender_id: int | None = None
    #: ``None`` when the update named no author entity to tell a bot by.
    is_bot: bool | None = None
    #: Always a bool on this build — ``None`` marks a record of an older owner.
    has_buttons: bool | None = None
    #: Telegram's own "this message mentions the account that received it".
    mentioned: bool | None = None

    @property
    def blind(self) -> bool:
        """A session owner that predates the watch fields sent this record: it cannot
        say whether the author is a bot. Never read it as "not a bot" (#2154)."""
        return self.has_buttons is None

    def as_item(self, *, watch_fields: bool = False) -> dict:
        """The push record: the first seven keys, plus :data:`WATCH_FIELDS` when asked."""
        item = asdict(self)
        if not watch_fields:
            for field in WATCH_FIELDS:
                del item[field]
        return item


#: Why a burst record lists a sender as unknown (#1986).
SENDER_UNKNOWN_REASON = (
    "the message came without its sender entity and the account's session holds no name for it"
)

#: A session entity row is ``(id, hash, username, phone, name)``: the layout of
#: Telethon's ``MemorySession``, which ``FreshEntityStringSession`` indexes by id.
_ROW_USERNAME, _ROW_NAME = 2, 4


def sender_name(message: Any) -> str | None:
    sender = getattr(message, "sender", None)
    if sender is None:
        return _session_sender_name(message)
    username = getattr(sender, "username", None)
    if username:
        return f"@{username}"
    name = " ".join(
        part
        for part in (getattr(sender, "first_name", None), getattr(sender, "last_name", None))
        if part
    ).strip()
    return name or getattr(sender, "title", None) or None


def _session_sender_name(message: Any) -> str | None:
    """Name of a sender Telegram sent no entity for (#1986).

    A private-chat message arrives as ``UpdateShortMessage``, without
    ``users`` — so ``message.sender`` is ``None`` on any cache state, on the
    direct path and on the owner's alike. The row the account's session keeps
    for that user (every answer that named them writes one) is the only name at
    hand without a request. No request is made here: it would be a
    ``GetUsersRequest`` out of the hourly ``default`` budget (#1985), the same
    bucket the account connects through.
    """
    session = getattr(getattr(message, "_client", None), "session", None)
    rows = getattr(session, "_row_by_id", None)
    row = rows.get(getattr(message, "sender_id", None)) if isinstance(rows, dict) else None
    if row is None:
        return None
    return f"@{row[_ROW_USERNAME]}" if row[_ROW_USERNAME] else row[_ROW_NAME] or None


def matches_chat(event: Any, chat_id: int | None) -> bool:
    """``chat_id=None`` is the explicit "any chat" mode (``--chat any``)."""
    if chat_id is None:
        return True
    return getattr(event, "chat_id", None) == chat_id


def _is_bot(message: Any) -> bool | None:
    """Whether the author is a bot; ``None`` when the update named no author entity."""
    sender = getattr(message, "sender", None)
    return bool(getattr(sender, "bot", False)) if sender is not None else None


def _has_inline_buttons(message: Any) -> bool:
    """Whether the message carries an inline keyboard (TL ``replyInlineMarkup``).

    Read off the markup itself: Telethon's ``Message.buttons`` also wants the chat
    and the bot resolved, and answers ``None`` without them.
    """
    from telethon.tl.types import ReplyInlineMarkup  # lazy: this module stays telethon-free

    return isinstance(getattr(message, "reply_markup", None), ReplyInlineMarkup)


def normalize_incoming(phone: str, event: Any) -> NormalizedIncoming | None:
    """Keep incoming (``out=False``) user messages; drop own and service ones."""
    message = getattr(event, "message", None)
    if message is None or getattr(message, "out", False):
        return None
    if getattr(message, "action", None) is not None:
        return None
    date = getattr(message, "date", None)
    chat = getattr(event, "chat", None)
    return NormalizedIncoming(
        phone=phone,
        chat_id=getattr(event, "chat_id", None),
        chat_title=getattr(chat, "title", None),
        message_id=getattr(message, "id", None),
        sender_name=sender_name(message),
        text=getattr(message, "text", None),
        date=date.isoformat() if date is not None else None,
        sender_id=getattr(message, "sender_id", None),
        is_bot=_is_bot(message),
        has_buttons=_has_inline_buttons(message),
        mentioned=bool(getattr(message, "mentioned", False)),
    )


@dataclass(frozen=True)
class IncomingBurst:
    """One settled burst, the JSON record shape of the issue (#1871)."""

    chat_id: int | None
    name: str | None
    phone: str
    message_count: int
    first_message_id: int | None
    last_message_id: int | None
    message_ids: list[int | None]
    texts: list[str | None]
    senders: list[str | None]
    dates: list[str | None]

    def to_json(self) -> dict:
        record = {
            "event": True,
            "chat_id": self.chat_id,
            "name": self.name,
            "phone": self.phone,
            "message_count": self.message_count,
            "first_message_id": self.first_message_id,
            "last_message_id": self.last_message_id,
            "message_ids": self.message_ids,
            "texts": self.texts,
            "senders": self.senders,
            "dates": self.dates,
        }
        if None in self.senders:
            record["senders_unknown"] = SENDER_UNKNOWN_REASON
        return record


def _as_incoming(item: Any) -> NormalizedIncoming:
    if isinstance(item, BaseException):
        raise item
    if isinstance(item, NormalizedIncoming):
        return item
    return NormalizedIncoming(**item)


def build_burst(items: list[Any]) -> IncomingBurst:
    incoming = [_as_incoming(item) for item in items]
    first = incoming[0]
    return IncomingBurst(
        chat_id=first.chat_id,
        name=first.chat_title,
        phone=first.phone,
        message_count=len(incoming),
        first_message_id=incoming[0].message_id,
        last_message_id=incoming[-1].message_id,
        message_ids=[item.message_id for item in incoming],
        texts=[item.text for item in incoming],
        senders=[item.sender_name for item in incoming],
        dates=[item.date for item in incoming],
    )


def _chat_of(item: Any) -> int | None:
    if isinstance(item, NormalizedIncoming):
        return item.chat_id
    return item.get("chat_id")


async def wait_burst(
    queue: asyncio.Queue,
    *,
    timeout: float,
    settle_ms: int,
) -> IncomingBurst:
    """First match before the deadline, then collect until the chat is quiet.

    Raises :class:`WaitTimeoutError` when nothing matches in time; re-raises any
    exception a producer dropped into the queue (relay failure, unknown op).
    The burst is the FIRST message's chat only: in ``--chat any`` mode items
    from other conversations are consumed and dropped, and only matching
    arrivals reset the settle timer — a busy inbox cannot stretch one burst.
    """
    deadline = time.monotonic() + max(timeout, 0.0)
    try:
        first = await asyncio.wait_for(queue.get(), timeout=max(deadline - time.monotonic(), 0.0))
    except TimeoutError:
        raise WaitTimeoutError from None
    if isinstance(first, BaseException):
        raise first
    items = [first]
    settle_sec = max(settle_ms, 0) / 1000.0
    settle_deadline = time.monotonic() + settle_sec
    while True:
        remaining = settle_deadline - time.monotonic()
        if remaining <= 0:
            break
        try:
            item = await asyncio.wait_for(queue.get(), timeout=remaining)
        except TimeoutError:
            break
        if isinstance(item, BaseException):
            raise item
        if _chat_of(item) != _chat_of(first):
            continue
        items.append(item)
        settle_deadline = time.monotonic() + settle_sec
    return build_burst(items)


async def collect_window(
    queue: asyncio.Queue, *, seconds: float, stop: Callable[[NormalizedIncoming], bool] | None = None
) -> list[tuple[datetime, NormalizedIncoming]]:
    """Every arrival until ``seconds`` pass, each with the moment it arrived.

    The join watch's collector (#2154): unlike :func:`wait_burst`, the first message
    does not end the wait — an anti-bot's challenge follows other messages into the
    chat. ``stop`` names the one arrival that does end it early (#2297): it is kept, as
    the last one read, and what was queued behind it stays in the queue. Re-raises any
    exception a producer dropped into the queue.
    """
    deadline = time.monotonic() + max(seconds, 0.0)
    arrivals: list[tuple[datetime, NormalizedIncoming]] = []

    def _keep(item: Any) -> bool:
        """One arrival joins the window; whether it is the one that ends it."""
        record = _as_incoming(item)
        arrivals.append((datetime.now(timezone.utc), record))
        return stop is not None and stop(record)

    while (remaining := deadline - time.monotonic()) > 0:
        try:
            item = await asyncio.wait_for(queue.get(), timeout=remaining)
        except TimeoutError:
            break
        if isinstance(item, BaseException):
            raise item
        if _keep(item):
            return arrivals
    # A late reading keeps what the window already received (#2288): under load the
    # deadline can pass before this collector's first turn, or the queued arrival's
    # wakeup can land behind the deadline's own callback in the same busy loop turn —
    # an arrival delivered within the window is never dropped by the reading.
    while not queue.empty():
        item = queue.get_nowait()
        if isinstance(item, BaseException):
            raise item
        if _keep(item):
            break
    return arrivals


def attach_local_listener(
    client: Any,
    phone: str,
    chat_id: int | None,
    queue: asyncio.Queue,
) -> Callable[[], None]:
    """Attach the Telethon handler for the no-daemon path; returns the detacher.

    Imports ``telethon.events`` lazily: the module itself stays telethon-free so
    CLI layers can import it without tripping the import-linter contracts.
    """
    from telethon import events

    new_message = events.NewMessage()

    async def _handler(event: Any) -> None:
        # Async callback: telethon 1.45 awaits every handler unconditionally
        # (#1477). Body wrapped so nothing escapes into the recv loop.
        try:
            if not matches_chat(event, chat_id):
                return
            item = normalize_incoming(phone, event)
            if item is not None:
                queue.put_nowait(item)
        except Exception:
            logger.exception("messages wait: failed to process an incoming event")

    client.add_event_handler(_handler, new_message)

    def _detach() -> None:
        try:
            client.remove_event_handler(_handler, new_message)
        except Exception:
            logger.debug("messages wait: detach raised", exc_info=True)

    return _detach


@asynccontextmanager
async def chat_events(
    pool: Any,
    *,
    phone: str,
    chat_id: int | None,
    first_wait_sec: float,
    settle_sec: float,
    client: Any | None = None,
    watch_fields: bool = False,
    tell_when_closed: bool = False,
) -> AsyncIterator[asyncio.Queue]:
    """New messages of ``chat_id`` on ``phone``'s connection, in one queue, for as long
    as the caller keeps the context open.

    Whoever owns the connection feeds the queue. Through a live relay (worker daemon
    or gateway) the ``wait.messages`` op pushes the matches: an owner on the burst
    contract (#1981) is served ``first_wait_sec`` and then the settle tail that every
    pushed match re-arms, an older one the single fixed window ``timeout_sec``. The
    caller's exit ends the op with a ``wait.stop`` — its handler comes off the owner at
    once, on a connection that stays open as much as on a CLI that exits; an owner
    without the op keeps it to its window, the backstop. Without a relay this process
    holds the connection and a Telethon handler feeds the queue directly: ``client`` is
    that connection when the caller already has it, else the pool's own. A failure of
    the relayed op is dropped into the queue for the collector to raise; so is
    :class:`WaitWindowClosedError` when the owner's window ends while this subscriber
    still waits and it asked ``tell_when_closed`` — for a subscriber whose wait is over
    by then that end is not news. ``watch_fields`` asks the owner for
    :data:`WATCH_FIELDS` on every pushed record — an owner that does not know the flag
    sends without them.
    """
    queue: asyncio.Queue = asyncio.Queue()
    connection = getattr(pool, "relay", None)
    if connection is None:
        session = client if client is not None else getattr(pool, "clients", {}).get(phone)
        detach = attach_local_listener(getattr(session, "raw_client", session), phone, chat_id, queue)
        try:
            yield queue
        finally:
            detach()
        return

    active = True
    request: list[int] = []  # the op's request id once its frame is on the wire

    def _on_push(message: dict) -> None:
        if active and message.get("push") == PUSH_KIND:
            queue.put_nowait({k: v for k, v in message.items() if k != "push"})

    async def _subscribe() -> None:
        try:
            await connection.call(
                "wait.messages",
                phone=phone,
                chat_id=chat_id,
                first_wait_sec=first_wait_sec,
                settle_sec=settle_sec,
                timeout_sec=first_wait_sec + settle_sec + RELAY_GRACE_SEC,
                watch_fields=watch_fields,
                on_request=request.append,
            )
        except asyncio.CancelledError:
            raise
        except BaseException as exc:  # noqa: BLE001 - delivered through the queue
            if active:
                queue.put_nowait(exc)
        else:
            # The owner's window is over and this subscriber still waits: told, not
            # outwaited — nothing is listening, and a queue that only went silent
            # reads as a quiet chat.
            if active and tell_when_closed:
                queue.put_nowait(WaitWindowClosedError())

    connection.on_push(_on_push)
    op_task = asyncio.create_task(_subscribe())
    try:
        yield queue
    finally:
        # The caller is done, and so is the op on the owner: a `wait.stop` it answers by
        # cancelling the job, which takes the handler off. Kept, that handler outlives
        # the window on a connection that stays open (a project worker, an agent in it),
        # held by every message the account receives. Best effort: an owner without the
        # op, or a link that is gone, keeps the window — the backstop it is.
        active = False
        forget = getattr(connection, "off_push", None)
        if forget is not None:
            forget(_on_push)
        stop = getattr(connection, "stop_wait", None)
        if request and stop is not None:
            try:
                async with asyncio.timeout(STOP_TIMEOUT_SEC):
                    await stop(request[0])
            except Exception:  # noqa: BLE001 - the op is the owner's to keep, never the exit's to fail
                logger.debug("messages wait: the owner did not take the wait.stop", exc_info=True)
        op_task.cancel()
