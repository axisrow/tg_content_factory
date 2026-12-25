from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from tg_agent.utils.datetime import normalize_utc
from tg_agent.utils.introspection import explicit_pool_method

__all__ = [
    "DialogKind",
    "MESSAGE_ID_RANGE_END",
    "chat_id_and_type",
    "describe_dialog",
    "entity_title",
    "is_channel_peer_id",
    "marked_dialog_type",
    "marked_peer_id",
    "message_grouped_id",
    "message_id_out_of_range",
    "normalize_utc",
]

#: The top of the range a request can carry a message id in (#2319). Telegram
#: carries message ids as 32-bit signed integers, and Telethon packs them
#: unchecked: an id above this value cannot be sent. An id that names a message
#: goes out as it is, so this value itself is still carriable (#2496); a forward
#: cursor is not — Telethon sends it as ``min_id + 1``, so for a cursor this
#: value names no message.
MESSAGE_ID_RANGE_END = 2**31 - 1


def message_id_out_of_range(value: int | None) -> bool:
    """Whether a message id is at or above the end of the range a request can name (#2319).

    Telethon hands such an id to its serializer unchecked, and the read fails
    there — ``'i' format requires …`` — before any request leaves. ``None``
    (the option not given) is in range. A cursor's rule: an id that names a
    message is carried up to the end itself and is judged at the CLI boundary
    (``checked_message_id``, #2496).
    """
    return value is not None and value >= MESSAGE_ID_RANGE_END


def is_channel_peer_id(chat_id: int | None) -> bool:
    """Whether a marked chat id names a channel or a supergroup.

    That is the ``-100…`` form (``-(1e12 + bare id)``); a basic group's id carries no
    marker and a user's is positive. The ``channels.*`` requests — ``getParticipant``
    among them — serve channels and supergroups alone (#2154).
    """
    return chat_id is not None and chat_id <= -1_000_000_000_000


def marked_dialog_type(marked_id: int) -> str:
    """The class a marked dialog id names (#2360): ``dm`` for a user id,
    ``channel`` for the ``-100…`` form (a channel or a supergroup), ``group``
    for a basic chat's ``-<chat id>`` — the classes :func:`chat_id_and_type`
    reads off a resolved entity, answered from the id alone."""
    if marked_id >= 0:
        return "dm"
    return "channel" if is_channel_peer_id(marked_id) else "group"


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
    kind = marked_dialog_type(marked)
    # The deletion stores key a channel alone; a DM and a basic group carry NULL.
    return (marked, kind) if kind == "channel" else (None, kind)


def marked_peer_id(entity: Any) -> int:
    """The marked id Telethon reports on live events (#1871).

    Unlike :func:`chat_id_and_type` (built for the deletion stores, NULL for
    DMs), this keeps every peer's id: positive for users, ``-100…`` for
    channels/supergroups — exactly the ``event.chat_id`` shape the incoming
    wait matches against.
    """
    from telethon import utils

    return int(utils.get_peer_id(entity))


def message_grouped_id(msg: Any) -> int | None:
    """The album a Telethon message belongs to (#2343): its ``grouped_id``, the
    same value on every message of an album; ``None`` for a single post — and
    for a message that carries no such attribute at all (a test double)."""
    grouped_id = getattr(msg, "grouped_id", None)
    return int(grouped_id) if grouped_id is not None else None


@dataclass(frozen=True)
class DialogKind:
    """What a read can say about the chat it read (#2360)."""

    #: The dialog cache's ``channel_type`` — ``channel``, ``supergroup``,
    #: ``dm``, ``bot``, ``saved`` … as the dialog sweep classified it — else
    #: the class the marked id names: ``channel``, ``group``, ``dm``.
    dialog_type: str
    #: The chat's name; ``None`` when nothing at hand carries one.
    title: str | None = None


def entity_title(entity: Any) -> str | None:
    """The name a resolved entity carries: the ``title`` of a channel, a
    supergroup or a chat, a user's first and last name. An input peer — what a
    write-side resolve answers — carries none."""
    title = getattr(entity, "title", None)
    if title:
        return title
    name = " ".join(
        part
        for part in (getattr(entity, "first_name", None), getattr(entity, "last_name", None))
        if part
    ).strip()
    return name or None


#: The peer family of every ``channel_type`` the dialog sweep writes, in the
#: vocabulary of :func:`marked_dialog_type`: a user (``dm``, ``bot``,
#: ``saved``), a basic chat (``group``) and a channel-side peer — the values
#: of ``ClientPool._classify_entity``. A type outside this table names no family.
_DIALOG_CACHE_FAMILIES = {
    "dm": "dm",
    "bot": "dm",
    "saved": "dm",
    "group": "group",
    "channel": "channel",
    "supergroup": "channel",
    "forum": "channel",
    "gigagroup": "channel",
    "monoforum": "channel",
    "scam": "channel",
    "fake": "channel",
    "restricted": "channel",
}


def _cache_says(dialog: Any, fallback: DialogKind, dialog_id: int) -> DialogKind:
    """The cache's say over the peer's own — a row is trusted by its shape and its family.

    The dialog cache keeps a mapping whose ``channel_id`` is an int; anything
    else (a row of another shape, one without an id) is not a cached dialog
    and names nothing. The lookup strips the marker before it compares ids
    (#1829) and Telegram's id ranges overlap, so the row it answers may be
    another chat under the same bare number — the account's DM with id 42 for
    the channel ``-1000000000042``. A row whose ``channel_type`` names another
    peer family than ``dialog_id`` does (:func:`marked_dialog_type`), or none
    at all, is not the chat read and names nothing either, its title
    included. Only a ``str`` title counts; an absent one keeps the peer's
    answer.
    """
    if not isinstance(dialog, Mapping) or not isinstance(dialog.get("channel_id"), int):
        return fallback
    dialog_type = dialog.get("channel_type")
    if not isinstance(dialog_type, str) or _DIALOG_CACHE_FAMILIES.get(dialog_type) != marked_dialog_type(dialog_id):
        return fallback
    title = dialog.get("title")
    return DialogKind(dialog_type, title if isinstance(title, str) and title else fallback.title)


async def describe_dialog(pool: Any, phone: str, entity: Any, dialog_id: int) -> DialogKind:
    """Name the chat a read addressed (#2360): its type and its title.

    The type is the class the marked ``dialog_id`` names
    (:func:`marked_dialog_type`) — the entity is not cast a second time: the
    read that answers the id has resolved the peer already, and anything
    standing in for one names nothing more. The title is the name the entity
    carries (:func:`entity_title`) — an input peer, what a write-side resolve
    answers, carries none.

    The dialog cache of the account that read — the list ``dialogs list``
    prints, a local read that makes no Telegram request — knows the type the
    dialog sweep classified the chat as (a bot, Saved Messages, a supergroup)
    and its title. A row of another shape, or of another peer family than
    ``dialog_id``, is not trusted (:func:`_cache_says`): the lookup compares
    bare ids, so a row can be another chat under the same number.
    A pool that does not expose the lookup (a test double) is asked for nothing.

    ``dialog_id`` is the marked id the read answers — ``-100…`` for channels
    and supergroups, a user id for private chats — the cache keeps the bare
    form and the lookup strips the marker itself.
    """
    kind = DialogKind(marked_dialog_type(dialog_id), entity_title(entity))
    lookup = explicit_pool_method(pool, "_get_cached_dialog")
    if lookup is None:
        return kind
    return _cache_says(await lookup(phone, dialog_id), kind, dialog_id)
