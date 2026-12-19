from __future__ import annotations

from typing import Any

from tg_agent.utils.datetime import normalize_utc

__all__ = [
    "MESSAGE_ID_RANGE_END",
    "chat_id_and_type",
    "is_channel_peer_id",
    "marked_peer_id",
    "message_id_out_of_range",
    "normalize_utc",
]

#: Where the message-id range ends for a request (#2319). Telegram carries
#: message ids as 32-bit signed integers, and Telethon sends a forward cursor
#: as ``min_id + 1``: an id at or above this value cannot be sent, and nothing
#: has it — it names no message.
MESSAGE_ID_RANGE_END = 2**31 - 1


def message_id_out_of_range(value: int | None) -> bool:
    """Whether a message id is at or above the end of the range a request can name (#2319).

    Telethon hands such an id to its serializer unchecked, and the read fails
    there — ``'i' format requires …`` — before any request leaves. ``None``
    (the option not given) is in range.
    """
    return value is not None and value >= MESSAGE_ID_RANGE_END


def is_channel_peer_id(chat_id: int | None) -> bool:
    """Whether a marked chat id names a channel or a supergroup.

    That is the ``-100…`` form (``-(1e12 + bare id)``); a basic group's id carries no
    marker and a user's is positive. The ``channels.*`` requests — ``getParticipant``
    among them — serve channels and supergroups alone (#2154).
    """
    return chat_id is not None and chat_id <= -1_000_000_000_000


def chat_id_and_type(entity: Any) -> tuple[int | None, str]:
    """Classify a resolved peer for the sent/observed stores (#1893).

    Returns ``(chat_id, chat_type)`` in the ``observed_deletions`` shape: the
    marked ``-100…`` id for channels/supergroups, NULL for DMs and small
    groups — Telegram names no chat there in deletion updates and ids are
    account-global, so those rows carry NULL to join on exactly.
    """
    from telethon import utils
    from telethon.tl.types import InputPeerSelf

    if isinstance(entity, InputPeerSelf):
        # Saved Messages: the session hands out the id-less self peer for the
        # account's own id, so there is nothing to cast — and a DM row stores
        # NULL for the chat anyway (#1936).
        return None, "dm"
    marked = int(utils.get_peer_id(entity))
    if marked >= 0:
        return None, "dm"
    if is_channel_peer_id(marked):
        return marked, "channel"
    return None, "group"


def marked_peer_id(entity: Any) -> int:
    """The marked id Telethon reports on live events (#1871).

    Unlike :func:`chat_id_and_type` (built for the deletion stores, NULL for
    DMs), this keeps every peer's id: positive for users, ``-100…`` for
    channels/supergroups — exactly the ``event.chat_id`` shape the incoming
    wait matches against.
    """
    from telethon import utils

    return int(utils.get_peer_id(entity))
