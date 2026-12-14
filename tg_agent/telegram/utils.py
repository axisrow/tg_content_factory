from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from tg_agent.utils.datetime import normalize_utc
from tg_agent.utils.introspection import explicit_pool_method

__all__ = [
    "DialogKind",
    "chat_id_and_type",
    "describe_dialog",
    "entity_title",
    "is_channel_peer_id",
    "marked_peer_id",
    "normalize_utc",
]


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


@dataclass(frozen=True)
class DialogKind:
    """What a read can say about the chat it read (#2360)."""

    #: The dialog cache's ``channel_type`` — ``channel``, ``supergroup``,
    #: ``dm``, ``bot``, ``saved`` … as the dialog sweep classified it — else
    #: the resolved peer's class: ``channel``, ``group``, ``dm``.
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


async def describe_dialog(pool: Any, phone: str, entity: Any, dialog_id: int) -> DialogKind:
    """Name the chat a read addressed (#2360): its type and its title.

    The dialog cache of the account that read — the list ``dialogs list``
    prints, a local read that makes no Telegram request — knows the type the
    dialog sweep classified the chat as (a bot, Saved Messages, a supergroup)
    and its title. A dialog it does not hold keeps what the resolved entity
    says: its class (:func:`chat_id_and_type`) and the name it carries
    (:func:`entity_title`). A pool that does not expose the lookup (a test
    double) is asked for nothing.

    ``dialog_id`` is the marked id the read answers — ``-100…`` for channels
    and supergroups, a user id for private chats — the cache keeps the bare
    form and the lookup strips the marker itself.
    """
    kind = DialogKind(chat_id_and_type(entity)[1], entity_title(entity))
    lookup = explicit_pool_method(pool, "_get_cached_dialog")
    if lookup is None:
        return kind
    dialog = await lookup(phone, dialog_id)
    if not dialog:
        return kind
    return DialogKind(dialog.get("channel_type") or kind.dialog_type, dialog.get("title") or kind.title)
