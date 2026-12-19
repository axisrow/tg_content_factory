"""Live dialog history reads via the tg_messenger library — no second connection.

Reuses tg_messenger's `StandaloneTelegramClient.history()` for its model mapping
and flood-wait retry, but never lets it open its own MTProto connection: opening
a second Telethon client on the same session in parallel with our live
`ClientPool` connection risks desyncing the account's MTProto state (see
`tg_agent/telegram/mtproto_watchdog.py` for the "silent brick" failure this project
has already hit once). Instead we pass a ``client_factory`` that hands back the
already-connected client leased from our pool — zero new connections.

Two hard invariants for callers of this module:
- Never call ``connect()``/``disconnect()`` on the wrapped client — disconnect
  would tear down the pool's live connection.
- Never use ``listen*()`` — it attaches event handlers to a client we don't own.

Only history reads are used: the page read `history()` is made of (taken raw
for the album id, #2343), `history_since`, and for a forum topic the iterator
both are built on. tg_messenger's `Message` model never leaves this module —
everything is mapped into our own `DialogMessage` (`tg_agent/models.py`) so an
upstream tg_messenger release can't change our web/CLI output shape. The album
id is the one field read off the raw Telethon message: tg_messenger's model keeps
no `grouped_id`, so the chat read takes the raw page the way the topic read and
`history_since` already take its internals.

On caching: the client is built per call, so tg_messenger's per-instance history
TTL cache never gets a hit and every call reaches Telegram. That is deliberate —
repeat reads are absorbed one level up by `runtime_snapshots` (the web handler
serves a cached snapshot and only enqueues a worker command on a miss), so a
second cache here would just add a staleness window we don't control.
"""
from __future__ import annotations

from datetime import datetime
from typing import Any

from telethon_floodgate import run_with_flood_wait_retry
from tg_messenger.core.client import StandaloneTelegramClient
from tg_messenger.core.flood import run_with_flood_wait_retry as _messenger_flood_retry
from tg_messenger.core.models import Message as _TgMessengerMessage

from tg_agent.models import DialogMessage
from tg_agent.telegram.utils import message_grouped_id


def _client_factory(client: object):
    """Return a factory tg_messenger calls once, ignoring its own session args."""

    def _factory(*_args, **_kwargs):
        return client

    return _factory


# tg_messenger refuses empty credentials before it builds a client. Here the
# client is always injected and never built from them, and a gateway project
# has none of its own — the gateway holds them (#1868).
_UNUSED_API_ID = 1
_UNUSED_API_HASH = "injected-client"


def _standalone(client: object, api_id: int, api_hash: str) -> StandaloneTelegramClient:
    return StandaloneTelegramClient(
        api_id or _UNUSED_API_ID,
        (api_hash or "").strip() or _UNUSED_API_HASH,
        external_session="",
        client_factory=_client_factory(client),
    )


def _to_dialog_message(msg: _TgMessengerMessage, raw: object) -> DialogMessage:
    """Map tg_messenger's model onto ours, with the album id off ``raw`` — the
    Telethon message the model was mapped from (#2343): tg_messenger's ``Message``
    keeps no ``grouped_id``, only its ``IncomingEvent.album_id`` does."""
    media_type = msg.media.kind if msg.media is not None else None
    sender_name = None
    if msg.sender is not None:
        sender_name = " ".join(
            part for part in (msg.sender.first_name, msg.sender.last_name) if part
        ).strip() or msg.sender.username or None
    return DialogMessage(
        id=msg.id,
        dialog_id=msg.dialog_id,
        sender_id=msg.sender_id,
        sender_name=sender_name,
        out=msg.out,
        date=msg.date,
        text=msg.text,
        media_type=media_type,
        reply_to_id=msg.reply_to_id,
        is_forward=msg.is_forward,
        grouped_id=message_grouped_id(raw),
    )


async def read_dialog_history(
    client: object,
    *,
    api_id: int,
    api_hash: str,
    peer: int,
    limit: int = 50,
    offset_id: int = 0,
    reply_to: int | None = None,
) -> list[DialogMessage]:
    """Read a dialog's message history using an already-connected pool client.

    ``client`` must be a live, connected Telethon client leased from our
    `ClientPool` (e.g. via `TelegramActionService._client`). This function does
    not connect, disconnect, or attach event handlers to it.

    ``reply_to`` reads one forum topic instead (#2284): the same page of the
    topic's thread — ``messages.getReplies`` under the topic's root id, the read
    `messages read --live --topic-id` makes — never the chat's history. The root
    itself is a service message and is not among the replies. Oldest first, like
    the chat read.
    """
    standalone = _standalone(client, api_id, api_hash)
    if reply_to is None:
        # The page as Telethon answered it, newest first: the album id lives on
        # the raw message alone, and the public ``history()`` hands back only
        # tg_messenger's model (#2343). These are the two steps its own
        # ``_fetch_history`` takes, under tg_messenger's own retry policy — a
        # blocking flood still leaves as the error it always did — minus the
        # TTL cache around them, which never hits a client built per call.
        raw = await _messenger_flood_retry(
            lambda: standalone._collect_history(peer, limit, offset_id), operation="history"
        )
    else:
        raw = await run_with_flood_wait_retry(
            lambda: _collect_replies(standalone, peer, reply_to, limit, offset_id),
            operation="history",
        )
    return [_to_dialog_message(standalone._to_message(m, dialog_id=int(peer)), m) for m in reversed(raw)]


async def _collect_replies(standalone: Any, peer: Any, reply_to: int, limit: int,
                           offset_id: int) -> list:
    """One page of a topic, newest first — the shape ``_collect_history`` hands
    the chat read, on the thread alone.

    tg_messenger has no public topic read: ``_iter_messages`` and ``_to_message``
    are its internals, taken the way ``read_dialog_history_since`` takes them —
    both calls are local and fail loudly on an incompatible upgrade
    (AttributeError), never silently.
    """
    await standalone._warm_entity(peer)
    return [
        m
        async for m in standalone._iter_messages(
            peer, limit=limit, offset_id=offset_id, reply_to=reply_to
        )
    ]


async def read_dialog_history_since(
    client: object,
    *,
    api_id: int,
    api_hash: str,
    peer: Any,
    min_id: int = 0,
    limit: int = 200,
    offset_date: datetime | None = None,
) -> list[DialogMessage]:
    """Read messages OLDEST-FIRST, strictly above ``min_id`` — catch-up page.

    ``offset_date`` (with ``min_id=0``) starts the page after that moment instead:
    a dialog with no known message id yet.

    Это тот же «намеренно некэшированный путь», что tg_messenger `history_since`
    (создан ровно для синхронизации по водяному знаку; никакого TTL-кэша), но с
    обратным порядком выдачи: страница начинается от водяного знака, а не от
    новейших. Догон #1428 читает диапазон непрерывно вверх — курсор всегда
    остаётся точной нижней границей прочитанного, budget-обрыв не создаёт зазор
    (новейшие-страницы при живом диалоге навсегда отсекали бы старый край).
    Паттерн инкрементального коллектора проекта: ``min_id`` + ``reverse=True``.
    Same invariants: no connect/disconnect, no event handlers on a client we
    don't own; Message-модель tg_messenger не покидает модуль.
    """
    standalone = _standalone(client, api_id, api_hash)
    # iter_messages и _to_message — внутренности адаптера: публичного
    # reverse-варианта у history_since нет, а обходить наш водяной знак
    # через кэширующий history() нельзя. Оба вызова локальны и громко падают
    # при несовместимом апгрейде пакета (AttributeError), не молча.
    raw = await run_with_flood_wait_retry(
        lambda: _collect_forward(standalone, peer, min_id, limit, offset_date),
        operation="history_since",
    )
    return [_to_dialog_message(standalone._to_message(m, dialog_id=int(peer)), m) for m in raw]


async def _collect_forward(standalone: Any, peer: Any, min_id: int, limit: int,
                           offset_date: datetime | None = None) -> list:
    since = {"offset_date": offset_date} if offset_date is not None else {}
    return [
        m
        async for m in standalone._client.iter_messages(
            peer, limit=limit, min_id=min_id, reverse=True, **since
        )
    ]
