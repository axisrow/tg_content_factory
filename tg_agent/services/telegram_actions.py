"""Shared Telegram business actions used by CLI, web, agent tools, and pipelines."""
from __future__ import annotations

import asyncio
import inspect
import logging
import random
import tempfile
from collections.abc import Awaitable, Callable, Mapping
from contextlib import AsyncExitStack, asynccontextmanager
from dataclasses import dataclass, replace
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Literal
from urllib.parse import parse_qs, urlparse

from telethon.errors import (
    BadRequestError,
    ChannelPrivateError,
    InviteRequestSentError,
    MessageNotModifiedError,
    UserNotParticipantError,
)
from telethon.tl.types import (
    ChannelParticipantAdmin,
    ChannelParticipantBanned,
    ChannelParticipantCreator,
    ChannelParticipantLeft,
    ChannelParticipantSelf,
    ForumTopic,
    InlineButtonTypeCallback,
    InputPeerChannel,
    InputPeerChat,
    InputPeerSelf,
    InputPeerUser,
    PeerChat,
    ReplyInlineMarkup,
)
from telethon.utils import get_input_peer
from telethon_floodgate import (
    HandledFloodWaitError,
    TelegramRpcDeferredError,
    run_with_flood_wait,
)

from tg_agent.database import Database
from tg_agent.models import MessagesResult
from tg_agent.parsers import bare_channel_id
from tg_agent.services.sent_registry import record_deletion, record_send
from tg_agent.telegram.backends import (
    MembershipTargetError,
    explicit_admin_rights,
    require_explicit_admin_grant_support,
    require_membership_write_support,
)
from tg_agent.telegram.client_pool import ClientPool
from tg_agent.telegram.dialog_removal import DialogRemoval, outcomes_of
from tg_agent.telegram.dm_history import read_dialog_history
from tg_agent.telegram.outgoing_text import parse_outgoing_text, unparse_outgoing_html
from tg_agent.telegram.transcription import (
    ENGINES,
    engine_config_error,
    is_transcribable,
    marked_chat_id,
    transcribe_cached,
)
from tg_agent.telegram.utils import describe_dialog, is_channel_peer_id, marked_peer_id, normalize_utc
from tg_agent.utils.datetime import parse_required_datetime
from tg_agent.utils.errors import error_text
from tg_agent.utils.introspection import explicit_pool_method
from tg_agent.utils.sanitize import sanitize_user_content
from tg_shared.media import get_media_type

logger = logging.getLogger(__name__)


def _ensure_resolved_dir(path: str | Path) -> Path:
    output_path = Path(path)
    output_path.mkdir(parents=True, exist_ok=True)
    return output_path.resolve()


def _resolve_path(path: str) -> Path:
    return Path(path).resolve()


def _move_into(directory: Path, path: Path) -> Path:
    """Move *path* into *directory* under its own name — or ``name (i)`` for the
    first ``i`` that is free, the rule Telethon follows when it names a download
    itself — and return where it landed. A file that is already there stays."""
    stem, suffix = path.stem, path.suffix
    landed = directory / path.name
    index = 1
    while landed.is_file():
        landed = directory / f"{stem} ({index}){suffix}"
        index += 1
    path.replace(landed)
    return landed

# Broadcast-stats per-post metric attributes, shared so the CLI and the agent
# tool always render the same set of fields (parity — issue #567).
BROADCAST_STAT_FIELDS: tuple[str, ...] = (
    "followers",
    "views_per_post",
    "shares_per_post",
    "reactions_per_post",
    "forwards_per_post",
)


class TelegramActionError(RuntimeError):
    """Base exception for shared Telegram action failures."""


class TelegramActionClientUnavailableError(TelegramActionError):
    """Raised when no usable Telegram client can be acquired."""


class TelegramActionEntityResolutionError(TelegramActionError):
    """Raised when a chat/user identifier cannot be resolved for an action."""


class TelegramActionMessageNotFoundError(TelegramActionError):
    """Raised when a requested Telegram message cannot be found."""


class TelegramActionNoMediaError(TelegramActionError):
    """Raised when a requested Telegram message has no downloadable media."""


class TelegramActionTopicNotFoundError(TelegramActionError):
    """(#2284) The id is no live forum topic of the chat: absent, deleted, or a chat
    that is no forum. Nothing was exported for it."""

    def __init__(self, chat_id: Any, topic_id: int, reason: str | None = None) -> None:
        why = f"Telegram refused the lookup: {reason}" if reason else "absent, deleted, or the chat is no forum"
        super().__init__(f"Topic {topic_id} of {chat_id} is not a forum topic ({why}); it was not exported")
        self.chat_id = chat_id
        self.topic_id = topic_id


class TelegramActionPathEscapeError(TelegramActionError):
    """Raised when a media download returns a path outside the requested directory."""


class AdminRightsError(TelegramActionError):
    """An explicit admin grant (#2282) did not land as the named rights alone, or could not be
    shown to have landed. ``str()`` says which — and whether anything went out."""


class TelegramActionCreatorError(TelegramActionError):
    """(#2325) The user a kick, a restriction or a demotion was aimed at created the chat — the
    one standing none of them can change. Nothing was sent."""


#: The one admin flag no grant names and none can take away: Telegram sets it beside any right
#: it grants — the Bot API's ``can_manage_chat``, implied by every other administrator
#: privilege; the live record of a post-only bot in #2282 read ``other, post_messages``. The
#: read-back reports it and never holds it against a grant.
IMPLIED_ADMIN_RIGHT = "other"


def enabled_admin_rights(rights: Mapping[str, bool]) -> list[str]:
    """The rights that are on, by name: the form Telegram's record is shown in."""
    return sorted(name for name, value in rights.items() if value)


def compared_admin_rights(rights: Mapping[str, bool]) -> list[str]:
    """The rights that are on, by name, ``IMPLIED_ADMIN_RIGHT`` apart: the form a grant and its
    read-back compare in. Every other flag of the installed layer counts — a right no grant can
    name (stories, topics, …) on beside the grant is a wider record all the same."""
    return [name for name in enabled_admin_rights(rights) if name != IMPLIED_ADMIN_RIGHT]


def held_admin_rights(permissions: Any) -> dict[str, bool]:
    """The admin flags a ``chats get-permissions`` answer carries, every flag of the installed
    TL layer among them; a plain member holds none."""
    admin_rights = getattr(getattr(permissions, "participant", None), "admin_rights", None)
    if admin_rights is None:
        return {}
    return {name: bool(value) for name, value in admin_rights.to_dict().items() if name != "_"}


# The join limit (#2154): an account makes at most JOIN_LIMIT joins — the ones
# Telegram answered — in JOIN_LIMIT_WINDOW. The third is refused before any
# request; `force` is the only way past it.
JOIN_LIMIT = 2
JOIN_LIMIT_WINDOW = timedelta(hours=24)

# A reserved slot is the join between the limit's check and Telegram's answer
# (#2198): its row keeps the slot taken while the join is in flight. A join
# that never comes back — its process died mid-call — frees the slot when the
# reservation is no longer fresh.
JOIN_RESERVATION_TTL = timedelta(minutes=15)


class JoinLimitExceededError(TelegramActionError):
    """The account already made its joins in the window; nothing was sent to Telegram."""

    def __init__(self, phone: str, joins: list[dict]) -> None:
        hours = JOIN_LIMIT_WINDOW.total_seconds() / 3600
        lines = [f"Join limit: account {phone} already made {len(joins)} joins in the last {hours:g} h:"]
        for row in joins:
            # No chat id: a request by an invite link — what it was asked by is its only name.
            chat = f"chat {bare_channel_id(row['chat_id'])}" if row["chat_id"] is not None else (
                row.get("target") or "by invite link"
            )
            lines.append(f"  {row['at'][:16].replace('T', ' ')} UTC  {row['event']:<9}  {chat}")
        super().__init__("\n".join(lines))
        self.phone = phone
        self.joins = joins


class TelegramActionForeignMessageError(TelegramActionError):
    """(#2195) A requested message belongs to another conversation of this
    account; nothing was deleted."""

    def __init__(self, chat_id: Any, foreign: list[int]) -> None:
        ids = ", ".join(str(value) for value in sorted(foreign))
        super().__init__(f"Message id(s) {ids} are not in chat {chat_id}; nothing was deleted.")
        self.chat_id = chat_id
        self.foreign_ids = sorted(foreign)


class MemberNotAddedError(TelegramActionError):
    """(#2301) Telegram answered the add and listed the member among the invitees it could not add:
    its privacy settings may forbid adding it, and an invite link reaches it instead."""

    def __init__(self, chat_id: Any, user_id: Any) -> None:
        super().__init__(
            f"{user_id} was not added to {chat_id}: Telegram lists it among the invitees it could "
            f"not add (its privacy settings may forbid adding it — an invite link reaches it)."
        )
        self.chat_id, self.user_id = chat_id, user_id


class InviteLimitError(TelegramActionError):
    """(#2301) A limit of an invite link that cannot go out as given: a usage limit that is no
    integer in 1…2**31 - 1, or an end that is no datetime, lies in the past or past 2038. An
    omitted limit is no limit and is never refused. ``field`` names the limit."""

    def __init__(self, field: str, reason: str) -> None:
        super().__init__(f"{field} {reason}; nothing was sent")
        self.field, self.reason = field, reason


#: The largest count and the latest Unix time Telethon writes for a link: a signed 32-bit integer.
INVITE_LIMIT_MAX = 2**31 - 1
_INVITE_LAST_MOMENT = datetime.fromtimestamp(INVITE_LIMIT_MAX, timezone.utc)


def checked_invite_limits(expire_date: Any, usage_limit: Any) -> tuple[datetime | None, int | None]:
    """The limits of an invite link as the request takes them (#2301), or :class:`InviteLimitError`.

    ``None`` is an omitted limit — no end, no cap. A supplied one has to be what Telegram can take:
    a limit outside the 32-bit range fails while the request is being encoded, which counts as a
    request sent, and a moment in the past is Telegram's refusal. One check for every way a link
    is asked for: the CLI refuses a bad limit as a usage error before the command opens anything,
    and the service runs it again, so a queued command cannot go around it.
    """
    if usage_limit is not None and (type(usage_limit) is not int or not 1 <= usage_limit <= INVITE_LIMIT_MAX):
        raise InviteLimitError(
            "usage_limit", f"must be an integer in 1…{INVITE_LIMIT_MAX}, not {usage_limit!r}"
        )
    moment = expire_date
    if moment is not None:
        if isinstance(moment, str):
            try:
                moment = parse_required_datetime(moment)
            except ValueError:
                raise InviteLimitError(
                    "expire_date", f"must be an ISO datetime, not {expire_date!r}"
                ) from None
        if not isinstance(moment, datetime):
            raise InviteLimitError("expire_date", f"must be an ISO datetime, not {expire_date!r}")
        moment = normalize_utc(moment)
        if not datetime.now(timezone.utc) < moment <= _INVITE_LAST_MOMENT:
            raise InviteLimitError("expire_date", "must be in the future and before 2038")
    return moment, usage_limit


def _written_number(value: Any) -> str:
    """``value`` as it was written, when it is a number or a string; ``""`` for anything else."""
    return str(value).strip() if isinstance(value, (int, str)) else ""


def _numeric_id(value: Any) -> int | None:
    """``value`` as the integer it was written as, or ``None`` for anything that is no number — a
    username, a link, ``me``, a phone number."""
    text = _written_number(value)
    if text.isdigit() or (text.startswith("-") and text[1:].isdigit()):
        return int(text)
    return None


def _negative_number(value: Any) -> bool:
    """True when ``value`` is a number below zero. A user's id is positive in Telegram; a negative
    id names a chat."""
    number = _numeric_id(value)
    return number is not None and number < 0


def basic_group_id(identifier: Any) -> int | None:
    """The bare id of a basic group when ``identifier`` is written like one: a number below zero
    without the channel marker (#2301). The marked ``-100…`` form and a bare positive id name a
    channel — they answer ``None`` and keep the lookup they have."""
    if not _negative_number(identifier):
        return None
    value = int(_written_number(identifier))
    return None if is_channel_peer_id(value) else -value


def _chat_mismatch(identifier: Any, resolved: Any) -> str | None:
    """Why what a chat id resolved to is not the chat the id names, or ``None`` when it is (#2301).

    Telegram's id ranges overlap, and the pool's numeric lookup reads the peer's kind off the
    dialog cache by the bare id — and, on a miss, falls back to a username cached for it. So the
    marked ``-100…`` of a channel answered a basic group cached under the same bare id, a group's
    id a channel, and a name that moved answered whoever holds it now. A membership write has to
    reach the conversation that was asked for: an id with a marker is held to its kind and its
    id, a bare positive one to its id.
    """
    value = _numeric_id(identifier)
    if value is None:
        return None
    try:
        peer = get_input_peer(resolved)
    except TypeError:
        return None  # nothing that stands for a peer: the transport refuses it on its own
    bare = bare_channel_id(value)
    if value < 0:
        if is_channel_peer_id(value):
            if isinstance(peer, InputPeerChannel) and peer.channel_id == bare:
                return None
            return "its -100… marker names a channel"
        if isinstance(peer, InputPeerChat) and peer.chat_id == bare:
            return None
        return "a negative id without the marker names a basic group"
    if (isinstance(peer, InputPeerChat) and peer.chat_id == bare) or (
        isinstance(peer, InputPeerChannel) and peer.channel_id == bare
    ):
        return None
    return "its id names a chat, not a user"


def _user_mismatch(identifier: Any, resolved: Any) -> str | None:
    """Why a numeric member id did not resolve to the user it names, or ``None`` when it did (#2301).

    On a miss the pool's numeric lookup falls back to a username cached for the id, and a name
    that moved adds whoever holds it now.
    """
    value = _numeric_id(identifier)
    if value is None or value < 0:
        return None
    try:
        peer = get_input_peer(resolved)
    except TypeError:
        return None
    if isinstance(peer, InputPeerUser) and peer.user_id == value:
        return None
    if isinstance(peer, InputPeerUser):
        return f"it answered user {peer.user_id}"
    return "it answered something that is no user"


# An account's standing in a chat, as one ``channels.getParticipant`` answers it (#2154).
MEMBER: Literal["member"] = "member"
RESTRICTED: Literal["restricted"] = "restricted"
LEFT: Literal["left"] = "left"
Standing = Literal["member", "restricted", "left"]


def membership_of(participant: Any) -> Standing:
    """The standing a ``channels.getParticipant`` answer names, by the TL schema.

    ``channelParticipantBanned`` is a member the chat restricts while ``left`` is
    false, and one who is gone once it is true; ``channelParticipantLeft`` left. Every
    other participant type — the ordinary member, the self, an admin, the creator —
    is a member.
    """
    if isinstance(participant, ChannelParticipantLeft):
        return LEFT
    if isinstance(participant, ChannelParticipantBanned):
        return LEFT if participant.left else RESTRICTED
    return MEMBER


@dataclass(frozen=True)
class MemberStanding:
    """(#2325) What one ``channels.getParticipant`` says about the user a kick, a restriction or
    a demotion is aimed at, read before the edit's request leaves."""

    membership: Standing
    is_admin: bool
    is_creator: bool


def _marked_id(entity: Any) -> int | None:
    """The marked chat id of a joined peer; ``None`` where the answer names no peer.

    Best effort on purpose: the join already happened when this runs, so a
    peer the transport does not describe is journaled without an id, never a
    failed join.
    """
    try:
        marked = marked_peer_id(entity)
    except Exception:
        return None
    return marked if type(marked) is int else None


def _chat_id_from_updates(updates: Any) -> int | None:
    """The joined chat's marked id out of an invite answer's ``updates`` (#2448).

    The answer to ``messages.importChatInvite`` often names the chat only by the
    peer of the service message about the join — ``chats`` left empty — and an id
    nobody dug out left every invite join without its watch window. Best effort
    like :func:`_marked_id`: a peer nothing at hand describes is skipped, and a
    user id is no chat — the join landed in a group, never a dialog. The relayed
    answer may nest the update list one shape deeper (an Updates where the list
    belongs, live on 2026-12-26) — unwrapped once, and whatever else unwalkable
    costs the id alone, never the join it already answered (#2173).
    """
    try:
        entries = getattr(updates, "updates", None)
        if entries is not None and not isinstance(entries, (list, tuple)):
            entries = getattr(entries, "updates", None)
        for update in entries or []:
            peer = getattr(getattr(update, "message", None), "peer_id", None)
            marked = _marked_id(peer) if peer is not None else None
            if marked is not None and marked < 0:
                return marked
    except Exception:
        return None
    return None


def _asks_standing(entity: Any) -> bool:
    """Whether ``channels.getParticipant`` serves the chat ``entity``: channels and supergroups
    alone (#2154). A basic group, a user and Saved Messages have no standing to ask — an edit
    there goes out as it did — and a peer whose id cannot be read is asked all the same."""
    marked = _marked_id(entity)
    return marked is None or is_channel_peer_id(marked)


# The outcome of an edit that had nothing to change (#2116): the message already
# carried the requested content, so nothing was sent and the goal is reached.
EDIT_ALREADY_APPLIED_NOTE = "already applied — nothing to change"


@dataclass(frozen=True)
class TelegramActionResult:
    phone: str
    # Set when the action succeeded by having nothing to do — for the caller to
    # show or store. None for an action that went out.
    note: str | None = None


#: What a press matches a challenge's button by (#2297): the first inline callback
#: button whose text contains any of these, case-insensitive. A challenge's button
#: answers the check; anything else on the message is never pressed. Bots label the
#: check differently per group — the journal's `pressed` rows of the pair extend this
#: list with what the account pressed in the chat before, so one press — the automatic
#: one, or a manual `dialogs press --text …` on a challenge that waits — teaches the
#: chat's label.
AUTO_PRESS_NEEDLES = (
    "не бот",
    "не робот",
    "проверк",
    "not a bot",
    "я человек",
    "i'm human",
)

#: The automatic press waits this long after the challenge's arrival — an answer inside
#: the same second it arrived reads as automation, one after a couple of seconds as a
#: hand. The time the watch's own tail already took (the standing check, a slow read)
#: is part of it: the press never waits a fresh pause behind a challenge that waited.
_AUTO_PRESS_DELAY_SEC = (2.0, 5.0)


async def _pause_before_press(challenge_at: datetime) -> None:
    """Wait out the pause, counted from the moment the challenge arrived: a challenge
    that already waited is pressed the sooner for it, never later than its pause."""
    due = challenge_at + timedelta(seconds=random.uniform(*_AUTO_PRESS_DELAY_SEC))
    left = (due - datetime.now(timezone.utc)).total_seconds()
    if left > 0:
        await asyncio.sleep(left)


async def _press_needles(
    text: str | None, repo: Any | None, phone: str, chat_id: int | None,
) -> tuple[str, ...]:
    """The needles one press matches by: an explicit text stands alone; otherwise the
    built-in needles plus what this account pressed in this chat before — the pair's
    `pressed` rows, whatever its status is now, keep the pressed label, so a button the
    built-ins miss is recognized by the next join of the chat after one press named
    it. A read the store refuses costs the learned needle only, never the press."""
    if text:
        return (text,)
    needles = list(AUTO_PRESS_NEEDLES)
    if repo is not None and chat_id is not None:
        try:
            needles.extend(await repo.pressed_labels(phone=phone, chat_id=chat_id))
        except Exception as exc:
            logger.warning("pressed-label read failed for %s in %s: %s", phone, chat_id, error_text(exc))
    return tuple(needles)


async def _waiting_challenge(repo: Any, phone: str, chat_id: int) -> dict | None:
    """The pair's status row while the chat's check still waits for its press — a
    `challenge`, or a `restricted` row under one: the join checks' own and a re-check's
    alike (#2297) — else ``None``. Every such row of this build names the challenge's
    message, so a press is told apart from a press of some other button of the chat; a
    row an older build wrote names none, and a press by hand over it is not journaled —
    a re-check closes the pair all the same. A read the store refuses reads as none:
    the press goes out, journaled as nothing."""
    try:
        rows = await repo.latest_per_chat(phone=phone, events=("challenge", "restricted"))
    except Exception as exc:
        logger.warning("challenge-row read failed for %s in %s: %s", phone, chat_id, error_text(exc))
        return None
    return next((row for row in rows if row.get("chat_id") == chat_id and row.get("bot_username")), None)


def press_journal_note(reason: str) -> str:
    """What a refused ``pressed`` row leaves the caller to say (#2173): the button was
    pressed — the press went out — and only the record that says so is missing."""
    return (
        "The challenge's button was pressed, but its `pressed` row of the join journal was not "
        f"written: {reason} — `dialogs join-status` will not show the press. "
        "The press is not missing: do not press the button again for it."
    )


def _match_callback_button(
    message: Any, needles: tuple[str, ...]
) -> tuple[bytes | None, str | None, tuple[str, ...]]:
    """The first callback button of *message* whose text contains any of *needles*
    (case-insensitive), as ``(callback_data, button_text, all_button_texts)``.

    Only inline markup is read, and only callback buttons match: a reply
    keyboard's button would send a message in the account's name instead, and a
    URL button opens a link — neither is what a challenge expects. The offered
    texts come back either way, so a miss can report what was there.
    """
    markup = getattr(message, "reply_markup", None)
    texts: list[str] = []
    if isinstance(markup, ReplyInlineMarkup):
        for row in markup.rows or []:
            for button in row.buttons or []:
                label = str(getattr(button, "text", "") or "")
                texts.append(label)
                kind = getattr(button, "type", None)
                if isinstance(kind, InlineButtonTypeCallback) and any(
                    needle.lower() in label.lower() for needle in needles
                ):
                    return kind.data, label, tuple(texts)
    return None, None, tuple(texts)


@dataclass(frozen=True)
class PressCallbackResult:
    phone: str
    pressed_text: str | None = None
    # What the message offered instead, when no button matched.
    button_texts: tuple[str, ...] = ()
    # Why nothing was pressed: no inline callback button matched.
    error: str | None = None
    # The press went out, but its `pressed` row was not written (#2173).
    journal_error: str | None = None


@dataclass(frozen=True)
class SendMessageResult:
    phone: str
    message_id: int | None
    # Marked id of the chat the message landed in when Telegram rerouted it:
    # a comment lands in the channel's linked discussion group (#1946). None
    # for a send that landed where it was addressed.
    chat_id: int | None = None


@dataclass(frozen=True)
class DraftListResult:
    phone: str
    drafts: list[dict[str, Any]]


@dataclass(frozen=True)
class CountActionResult:
    phone: str
    count: int


@dataclass(frozen=True)
class ForwardMessagesResult:
    phone: str
    count: int
    message_ids: tuple[int, ...]


@dataclass(frozen=True)
class ParticipantsResult:
    phone: str
    participants: list[Any]


@dataclass(frozen=True)
class BroadcastStatsResult:
    phone: str
    stats: Any


@dataclass(frozen=True)
class MessageStatsResult:
    """One post's statistics (#2453), as ``stats.getMessageStats`` answered it."""

    phone: str
    stats: Any


@dataclass(frozen=True)
class AsyncGraphResult:
    """A statistics graph loaded by its async token (#2453)."""

    phone: str
    graph: Any


@dataclass(frozen=True)
class ExportInviteResult:
    phone: str
    # The link Telegram exported — a new one on every call (#2301).
    link: str


@dataclass(frozen=True)
class AdminRightsResult:
    phone: str
    # What Telegram holds for the user after the grant, as ``channels.getParticipant``
    # answered it: every admin flag of the installed TL layer — a right no grant through
    # this route can name included.
    rights: dict[str, bool]


@dataclass(frozen=True)
class CreateChannelResult:
    phone: str
    channel_id: int | None
    channel_title: str
    channel_username: str
    invite_link: str
    username_error: str | None = None


@dataclass(frozen=True)
class JoinDialogResult:
    phone: str
    target: str
    via_invite: bool
    # "requested": the chat admits members by request and Telegram took ours —
    # an outcome of the join, not a join yet (#2154).
    status: str = "joined"
    chat_id: int | None = None
    # Why a record of the join could not be kept after Telegram answered (#2173).
    # ``journal_error``: the join_log row — the limit's memory — was not written,
    # so the limit does not count the join and `dialogs join-status` will not
    # list it. ``cache_error``: the dialog cache was not cleared. None when kept.
    journal_error: str | None = None
    cache_error: str | None = None
    # What the watch that followed the join said (#2187): the verdict (a
    # ``join_watch.JoinWatch`` — typed loosely here, the watch imports this module) and,
    # when the window itself failed, why. The join happened either way (#2173's rule).
    watch: Any | None = None
    watch_error: str | None = None
    # The challenge's button, pressed automatically after the verdict (#2297).
    # ``pressed_text``: what was pressed. ``press_error``: why nothing was — set only
    # when no press went out; the check still needs its press, and a caller can run
    # `dialogs press` instead. An error never fails the join.
    pressed_text: str | None = None
    press_error: str | None = None
    # The press went out, but its ``pressed`` row was not written (#2173): a record
    # to reconcile — never a press that is lacking.
    press_journal_error: str | None = None

    def notes(self) -> list[str]:
        """What the caller is told on top of the join's own line (#2173): a join
        Telegram answered is reported as happened — never as a clean success with
        its record missing, never as a failure a caller would run again."""
        notes: list[str] = []
        if self.journal_error is not None:
            answered, again = (
                ("acknowledged the join", "join")
                if self.status == "joined"
                else ("took the join request", "request")
            )
            notes.append(
                f"Join journal not written, the record needs reconciliation: {self.journal_error}. "
                f"Telegram {answered}, but the join limit does not count it and `dialogs join-status` "
                f"will not list it. Do not send a second {again} to recover the record."
            )
        if self.cache_error is not None:
            # No promise of the chat in `dialogs list`: a request that waits for an
            # admin has not joined it.
            notes.append(
                f"Dialog cache not cleared after the join: {self.cache_error} — run "
                f"`dialogs refresh --phone {self.phone}` before trusting `dialogs list`."
            )
        if self.press_error is not None:
            notes.append(
                f"The challenge's button was not pressed automatically: {self.press_error} — "
                "the check still needs a human (`dialogs press` names the offered buttons)."
            )
        if self.press_journal_error is not None:
            notes.append(press_journal_note(self.press_journal_error))
        return notes


@dataclass(frozen=True)
class DownloadMediaResult:
    phone: str
    path: str


@dataclass(frozen=True)
class MediaDownloadOutcome:
    """Result of a size-aware media download (issue #834).

    ``skipped=True`` means the file was left undownloaded (over the size
    threshold); ``path`` is then None and ``reason``/``size_bytes`` explain it.
    ``rel_path`` is relative to the export root so JSON/HTML can link it.
    """

    phone: str
    kind: str
    subdir: str
    path: str | None = None
    rel_path: str | None = None
    size_bytes: int | None = None
    skipped: bool = False
    reason: str | None = None


# media kind → Telegram Desktop subdirectory name. Round-video "video notes" go
# to video_messages/ (distinct from regular video_files/) to match TG Desktop.
_MEDIA_SUBDIRS = {
    "photo": "photos",
    "video": "video_files",
    "video_note": "video_messages",
    "voice": "voice_messages",
    "file": "files",
}


def classify_media_kind(message: Any) -> str:
    """Best-effort Telegram-Desktop media class for a message."""
    if getattr(message, "photo", None):
        return "photo"
    if getattr(message, "voice", None):
        return "voice"
    # Check video_note before video — TG Desktop files round videos separately.
    if getattr(message, "video_note", None):
        return "video_note"
    if getattr(message, "video", None):
        return "video"
    mime = getattr(getattr(message, "file", None), "mime_type", None) or ""
    if mime.startswith("image/"):
        return "photo"
    if mime.startswith("video/"):
        return "video"
    return "file"


def media_subdir(kind: str) -> str:
    return _MEDIA_SUBDIRS.get(kind, "files")


def _serialize_drafts(updates: Any) -> list[dict[str, Any]]:
    """Flatten a messages.GetAllDrafts Updates reply into plain dicts (#1854).

    Follows axisrow/telegram-mcp#364's get_drafts: a formatted draft also gets
    ``message_html`` (html.unparse of the draft's raw entities) that round-trips
    through save_draft(parse_mode="html"); ``message`` stays the plain text.
    Entity title/username come from the same reply's users/chats lists, so a
    listing costs no per-peer resolves.
    """
    from telethon import types, utils

    users = getattr(updates, "users", None) or []
    chats = getattr(updates, "chats", None) or []
    peers: dict[int, Any] = {}
    for entity in [*users, *chats]:
        try:
            peers[utils.get_peer_id(entity)] = entity
        except (ValueError, TypeError):
            continue

    drafts: list[dict[str, Any]] = []
    for update in getattr(updates, "updates", None) or []:
        if not isinstance(update, types.UpdateDraftMessage) or update.draft is None:
            continue
        draft = update.draft
        message = getattr(draft, "message", "") or ""
        entities = getattr(draft, "entities", None) or []
        if not message and not entities:
            continue
        peer_id = utils.get_peer_id(update.peer)
        entry: dict[str, Any] = {
            "peer_id": peer_id,
            "message": sanitize_user_content(message, preserve_emoji=True),
        }
        entity = peers.get(peer_id)
        if entity is not None:
            for field in ("title", "username", "first_name"):
                value = getattr(entity, field, None)
                if value:
                    entry[field] = value
        if entities:
            entry["message_html"] = sanitize_user_content(
                unparse_outgoing_html(message, entities), max_length=16384, preserve_emoji=True
            )
        date = getattr(draft, "date", None)
        if date:
            entry["date"] = date.isoformat()
        entry["no_webpage"] = bool(getattr(draft, "no_webpage", False))
        reply = getattr(draft, "reply_to", None)
        reply_id = getattr(reply, "reply_to_msg_id", None) if reply is not None else None
        if reply_id:
            entry["reply_to_msg_id"] = reply_id
        drafts.append(entry)
    return drafts


@dataclass(frozen=True)
class _DialogsRemoved:
    """What a leave/delete list came to, per dialog (#2337).

    ``results`` keeps the booleans every caller that only counts has read:
    ``True`` for a dialog that was left / deleted. ``outcomes`` is the typed
    outcome of each dialog — a deferral with its deadline, a chat the account is
    not in, a refusal — and is derived from the booleans when a pool answers
    without them (a plain ``True`` went out, a plain ``False`` failed).
    """

    phone: str
    results: dict[Any, bool]
    outcomes: dict[Any, DialogRemoval]

    @property
    def success_count(self) -> int:
        """The dialogs that were left / deleted."""
        return sum(1 for value in self.results.values() if value)

    @property
    def failed_count(self) -> int:
        """The dialogs that failed — a refusal Telegram gave, an error. A
        deferral and an own channel are not failures: nothing was sent for them
        (they are read off ``outcomes``)."""
        return sum(1 for removal in self.outcomes.values() if removal.failed)


class LeaveDialogsResult(_DialogsRemoved):
    """What ``dialogs leave`` came to: ``True`` in ``results`` is a dialog left."""


class DeleteDialogsResult(_DialogsRemoved):
    """What ``dialogs delete`` came to: ``True`` in ``results`` is a dialog deleted."""


def _dialogs_removed(result_type: type[_DialogsRemoved], phone: str, results: Mapping[Any, bool]) -> _DialogsRemoved:
    """Build a leave/delete result from the pool's answer, typed outcomes included."""
    return result_type(phone=phone, results=dict(results), outcomes=outcomes_of(results))


class TelegramActionService:
    """Typed facade for Telegram-side business actions.

    Interface layers should adapt inputs/outputs and delegate Telegram execution
    here instead of directly assembling raw Telethon requests.
    """

    def __init__(self, pool: ClientPool, db: Database | None = None):
        self._pool = pool
        # When present, every successful send/forward lands one row in the
        # sent-messages registry (#1893), and every resolved delete its rows in
        # the deletion journal (#1950); None keeps bare constructions (tests,
        # ad-hoc use) legal without an account.
        self._db = db

    @staticmethod
    def _require_explicit_operation(client: Any, name: str) -> Any:
        operation = getattr(client, name, None)
        if operation is None:
            raise AttributeError(f"client does not implement {name}")
        if not hasattr(type(client), name) and name not in getattr(client, "__dict__", {}):
            raise AttributeError(f"client does not implement {name}")
        return operation

    @staticmethod
    def _has_explicit_pool_operation(pool: Any, name: str) -> bool:
        return explicit_pool_method(pool, name) is not None

    @staticmethod
    def _looks_numeric_identifier(value: Any) -> bool:
        if not isinstance(value, str):
            return isinstance(value, int)
        stripped = value.strip()
        if not stripped:
            return False
        if stripped[0] == "-":
            return stripped[1:].isdigit()
        # A leading '+' is a PHONE number, not a Telegram id (#1830 review):
        # numeric-id attempts can never resolve it, so it must reach the
        # string path where Telethon resolves contacts.
        return stripped.isdigit()

    @staticmethod
    def _strip_tg_url_noise(value: str) -> str:
        return value.strip().split("?", 1)[0].split("#", 1)[0].rstrip("/")

    @classmethod
    def _extract_invite_hash(cls, value: Any) -> str | None:
        if not isinstance(value, str):
            return None
        raw = value.strip()
        if not raw:
            return None

        if raw.startswith("tg://join"):
            parsed = urlparse(raw)
            invite = parse_qs(parsed.query).get("invite", [""])[0].strip()
            return invite or None

        cleaned = cls._strip_tg_url_noise(raw)
        parsed = urlparse(cleaned if "://" in cleaned else f"https://{cleaned}")
        if parsed.netloc.lower() in {"t.me", "www.t.me", "telegram.me", "www.telegram.me"}:
            parts = [part for part in parsed.path.split("/") if part]
            if not parts:
                return None
            if parts[0] == "joinchat" and len(parts) >= 2:
                return parts[1] or None
            if parts[0].startswith("+"):
                return parts[0].lstrip("+") or None

        if raw.startswith("+") and len(raw) > 1 and "/" not in raw:
            return raw.lstrip("+") or None
        return None

    @classmethod
    def _normalize_public_join_target(cls, value: Any) -> str:
        raw = str(value or "").strip()
        cleaned = cls._strip_tg_url_noise(raw)
        if "://" in cleaned:
            parse_value = cleaned
        elif cleaned.startswith(("t.me/", "www.t.me/", "telegram.me/", "www.telegram.me/")):
            parse_value = f"https://{cleaned}"
        else:
            parse_value = ""
        parsed = urlparse(parse_value)
        if parsed.netloc.lower() in {"t.me", "www.t.me", "telegram.me", "www.telegram.me"}:
            parts = [part for part in parsed.path.split("/") if part]
            if parts and parts[0] == "s":
                parts = parts[1:]
            if parts:
                username = parts[0].strip()
                if username and username not in {"c", "joinchat"} and not username.startswith("+"):
                    return username if username.startswith("@") else f"@{username}"
        return raw

    async def _invalidate_dialog_cache(self, phone: str) -> None:
        invalidate = getattr(self._pool, "invalidate_dialogs_cache", None)
        if callable(invalidate):
            result = invalidate(phone)
            if inspect.isawaitable(result):
                await result
        db = getattr(self._pool, "_db", None)
        repo = getattr(getattr(db, "repos", None), "dialog_cache", None)
        clear_dialogs = getattr(repo, "clear_dialogs", None)
        if callable(clear_dialogs):
            result = clear_dialogs(phone)
            if inspect.isawaitable(result):
                await result

    @asynccontextmanager
    async def _client(
        self,
        *,
        phone: str | None,
        native: bool,
        allow_any: bool = False,
    ):
        acquired_phone: str | None = None
        if phone:
            if native and self._has_explicit_pool_operation(self._pool, "get_native_client_by_phone"):
                result = await self._pool.get_native_client_by_phone(phone, wait_for_flood=True)
            elif self._has_explicit_pool_operation(self._pool, "get_client_by_phone"):
                result = await self._pool.get_client_by_phone(phone, wait_for_flood=True)
            else:
                result = None
        elif allow_any and self._has_explicit_pool_operation(self._pool, "get_available_client"):
            result = await self._pool.get_available_client()
        else:
            result = None
        if result is None:
            raise TelegramActionClientUnavailableError("client unavailable")
        session, acquired_phone = result
        try:
            yield session, acquired_phone
        finally:
            if acquired_phone is not None:
                release = getattr(self._pool, "release_client", None)
                if release is not None:
                    result = release(acquired_phone)
                    if inspect.isawaitable(result):
                        await result

    async def _resolve_entity(
        self,
        client: Any,
        *,
        phone: str,
        identifier: Any,
        is_user: bool = False,
    ) -> Any:
        """Resolve an action entity through one shared path.

        Numeric dialog IDs use ClientPool.resolve_dialog_entity when the pool
        exposes it explicitly, so CLI/web/agent behavior can share the same
        cache-warming path. Other identifiers fall back to Telethon's get_entity.
        """
        if self._looks_numeric_identifier(identifier) and self._has_explicit_pool_operation(
            self._pool, "resolve_dialog_entity"
        ):
            dialog_id = int(str(identifier).strip())
            target_types = ("dm",) if is_user else (None, "dm")
            # Pass 1 — cache-only (#1830): every candidate kind is checked
            # against the session store BEFORE any candidate may warm, so a
            # numeric user id known to the session answers with zero RPCs
            # and zero sweeps.
            for target_type in target_types:
                try:
                    entity = await self._pool.resolve_dialog_entity(
                        client,
                        phone,
                        dialog_id,
                        target_type,
                        allow_warm=False,
                    )
                except HandledFloodWaitError:
                    raise
                # A curated local refusal (#1828) is diagnostic, not a resolver
                # failure: wrap only genuine misses below. Typed resolver
                # refusals (UsernameResolveRateLimitedError, the gateway's
                # flood pre-check) keep their TelegramActionEntityResolutionError
                # wrap — their str() already carries the deadline.
                except TelegramRpcDeferredError:
                    raise
                except (ValueError, TypeError, KeyError):
                    continue
                except Exception as exc:
                    raise TelegramActionEntityResolutionError(
                        f"Ошибка: не удалось получить entity для {identifier}: {exc}"
                    ) from exc
                if entity is not None:
                    return entity
            # Pass 2 — at most ONE warm attempt, with the preferred candidate;
            # remaining candidates stay cache-only (#1830): one action never
            # pays more than one dialog sweep. A rate-limited warm refusal
            # cannot skip cache candidates — they already ran in pass 1.
            for index, target_type in enumerate(target_types):
                try:
                    entity = await self._pool.resolve_dialog_entity(
                        client,
                        phone,
                        dialog_id,
                        target_type,
                        allow_warm=index == 0,
                    )
                except HandledFloodWaitError:
                    raise
                except TelegramRpcDeferredError:
                    raise
                except (ValueError, TypeError, KeyError):
                    continue
                except Exception as exc:
                    raise TelegramActionEntityResolutionError(
                        f"Ошибка: не удалось получить entity для {identifier}: {exc}"
                    ) from exc
                if entity is not None:
                    return entity
            # Both candidates failed: the string fallback below would repeat
            # the same misses and pay another sweep for it (#1830).
            raise TelegramActionEntityResolutionError(
                f"Ошибка: не удалось получить entity для {identifier}"
            )

        try:
            if self._has_explicit_pool_operation(self._pool, "resolve_entity_with_warm"):
                # Centralized cache-warming resolve so a freshly created chat
                # (cold entity cache) resolves on retry instead of failing.
                # Writes only need an InputPeer (#1831): get_input_entity
                # answers from the session store without a request, while the
                # full get_entity pays a network resolve on every call — one
                # unit of the 60/h username budget per write.
                return await self._pool.resolve_entity_with_warm(
                    client,
                    phone,
                    identifier,
                    operation="telegram_actions_resolve",
                    use_input_entity=True,
                )
            return await client.get_input_entity(identifier)
        except HandledFloodWaitError:
            raise
        except TelegramRpcDeferredError:
            raise
        except Exception as exc:
            raise TelegramActionEntityResolutionError(
                f"Ошибка: не удалось найти чат/пользователя '{identifier}': {exc}"
            ) from exc

    async def _resolve_membership_chat(self, client: Any, *, phone: str, identifier: Any) -> Any:
        """The chat a membership write addresses (#2301): what ``_resolve_entity`` answers, held to
        the chat the id names, with the id of a basic group reachable without a ``dialog_cache``
        row.

        The pool's numeric lookup takes a basic group only off such a row; without one it tries
        the id as a channel and as a user, and a group Telethon knows as a chat cannot be found.
        When its candidates miss, the chat is asked for by its id: one ``messages.getChats`` that
        answers only if Telegram returns that very chat — a lookup that costs no request would
        not do, since Telethon casts any ``PeerChat`` to its input peer unchecked.

        What it answers is not taken on trust (``_chat_mismatch``): the lookup reads the peer's
        kind off the dialog cache by the bare id and falls back to a username cached for it, so
        the answer can be another conversation than the one the id names.
        """
        group_id = basic_group_id(identifier)
        try:
            resolved = await self._resolve_entity(client, phone=phone, identifier=identifier)
        except TelegramActionEntityResolutionError:
            if group_id is None or not callable(inspect.getattr_static(client, "fetch_peer_by_id", None)):
                raise
            resolved = await client.fetch_peer_by_id(PeerChat(group_id))
            if resolved is None:
                raise
        why = _chat_mismatch(identifier, resolved)
        if why is not None:
            raise TelegramActionEntityResolutionError(
                f"{identifier} resolved to another chat than its id names ({why}); nothing was sent"
            )
        return resolved

    async def send_reaction(
        self,
        *,
        phone: str | None,
        chat_id: Any,
        message_id: int,
        emoji: str | None,
        native: bool = True,
        allow_any: bool = False,
        resolve_entity: bool = True,
    ) -> TelegramActionResult:
        async with self._client(phone=phone, native=native, allow_any=allow_any) as (client, acquired_phone):
            entity = (
                await self._resolve_entity(client, phone=acquired_phone, identifier=chat_id)
                if resolve_entity
                else chat_id
            )
            await client.send_reaction(entity, int(message_id), emoji)
            return TelegramActionResult(phone=acquired_phone)

    async def press_callback_button(
        self,
        *,
        phone: str | None,
        chat_id: Any,
        message_id: int,
        text: str | None = None,
        native: bool = True,
    ) -> PressCallbackResult:
        """Press the callback button of *message_id* as the account (#2297). With no
        *text*, the press matches the built-in anti-bot needles plus what this account
        pressed in this chat before (:func:`_press_needles`); with one, it matches by
        that substring alone. Nothing is pressed when no inline callback button
        matches — the offered button texts come back on the result, and ``error``
        says why not.

        A press by hand is journaled as the automatic one is while the pair's
        challenge waits for it and the press is the challenge's own message:
        ``pressed`` with the challenge's bot, so a re-check closes the pair ``clean``
        and the row keeps the label. Another button of the chat — some bot's menu —
        is pressed without a row. A row the database refused comes back as
        ``journal_error`` — the press went out either way."""
        async with self._client(phone=phone, native=native) as (client, acquired_phone):
            entity = await self._resolve_entity(client, phone=acquired_phone, identifier=chat_id)
            marked = _marked_id(entity)
            repo = self._db.repos.join_log if self._db is not None else None
            waiting = (
                await _waiting_challenge(repo, acquired_phone, marked)
                if repo is not None and marked is not None
                else None
            )
            return await self._press_callback_with_client(
                client, acquired_phone, entity=entity, message_id=message_id, text=text,
                chat_id=marked, bot_username=str(waiting["bot_username"]) if waiting is not None else None,
                journal=waiting is not None and waiting.get("message_id") == message_id,
            )

    async def _press_callback_with_client(
        self,
        client,
        acquired_phone: str,
        *,
        entity,
        message_id: int,
        text: str | None = None,
        chat_id: int | None = None,
        bot_username: str | None = None,
        journal: bool = True,
    ) -> PressCallbackResult:
        """The press itself over an already-acquired client. Shared by
        :meth:`press_callback_button` and :meth:`join_dialog`'s automatic press,
        which must not lease the account's client a second time — the pool hands
        out an ephemeral connection for one. *chat_id* is the journal's marked id of
        the chat: the pair's pressed labels are read by it, and a journaled press is
        written under it."""
        repo = self._db.repos.join_log if self._db is not None else None
        needles = await _press_needles(text, repo, acquired_phone, chat_id)
        message = await self._fetch_message_with_flood_wait(
            client, acquired_phone, entity, message_id,
            operation_prefix="telegram_action_press_callback",
        )
        data, pressed_text, button_texts = _match_callback_button(message, needles)
        if data is None:
            offered = ", ".join(button_texts) if button_texts else "none"
            detail = (
                f"no callback button matching {text!r}" if text
                else "no callback button that looks like an anti-bot check"
            )
            return PressCallbackResult(
                phone=acquired_phone,
                button_texts=button_texts,
                error=f"{detail}; the message's buttons: {offered}",
            )
        await client.press_callback_button(entity, int(message_id), data)
        journal_error = (
            await self._journal_pressed(acquired_phone, chat_id, bot_username, int(message_id), pressed_text)
            if journal else None
        )
        return PressCallbackResult(
            phone=acquired_phone, pressed_text=pressed_text, journal_error=journal_error,
        )

    async def ensure_client(
        self,
        *,
        phone: str,
        native: bool = True,
    ) -> TelegramActionResult:
        async with self._client(phone=phone, native=native) as (_client, acquired_phone):
            return TelegramActionResult(phone=acquired_phone)

    async def send_message(
        self,
        *,
        phone: str,
        recipient: Any,
        text: str,
        link_preview: bool = False,
        reply_to: int | None = None,
        is_user: bool = False,
        silent: bool = False,
        comment_to: int | None = None,
        parse_mode: str | None = None,
        verify_reply_to: bool = False,
        source: str = "unknown",
        ref: str | None = None,
        before_send: Callable[[], Awaitable[None]] | None = None,
    ) -> SendMessageResult:
        # Operator channels never render web previews on links (#1584-adjacent
        # digest flow: a bare URL silently produced one); opt in explicitly.
        # reply_to (seeding publisher #1757): message id of the replica this
        # one answers; omitted for a top-level message so existing callers'
        # RPC shape is unchanged. is_user (#1830): callers addressing a DM
        # peer by numeric id must say so — otherwise the resolver tries a
        # channel first and pays a dialog sweep for it. silent (upstream #395
        # port, #1856): send without a notification sound. comment_to
        # (#1903): the recipient is a channel and the text becomes a comment
        # under its post — Telethon resolves the linked discussion group
        # (GetDiscussionMessageRequest) and replies to the top message.
        # parse_mode (#1937): omitted, the client's default Markdown parses
        # the text; given, the text is parsed here and the client is told not
        # to — `plain` sends it verbatim. Parsed before any Telegram request:
        # an unknown mode raises here and costs no resolve.
        # before_send (#2141): awaited where the request leaves — the step
        # journal's marker; after every resolve and read above.
        entities: list | None = None
        if parse_mode is not None:
            text, entities = parse_outgoing_text(text, parse_mode)
        # verify_reply_to (#1940): read the reply target before sending —
        # for ids that did not come from this process's own sends.
        async with self._client(phone=phone, native=True) as (client, acquired_phone):
            entity = await self._resolve_entity(
                client, phone=acquired_phone, identifier=recipient, is_user=is_user
            )
            if verify_reply_to and reply_to is not None:
                # Telegram drops an unknown reply id without a word and delivers
                # a plain message, so the target is read before anything goes
                # out. Callers answering a message they have just posted
                # themselves (the seeding publisher) skip the read.
                try:
                    await self._fetch_message_with_flood_wait(
                        client,
                        acquired_phone,
                        entity,
                        int(reply_to),
                        operation_prefix="telegram_action_send_reply_to",
                    )
                except TelegramActionMessageNotFoundError as exc:
                    raise TelegramActionMessageNotFoundError(
                        f"Reply target #{reply_to} not found in {recipient}: nothing was sent."
                    ) from exc
            options: dict[str, Any] = {"link_preview": link_preview}
            if reply_to is not None:
                options["reply_to"] = reply_to
            if silent:
                options["silent"] = True
            if comment_to is not None:
                options["comment_to"] = comment_to
            if parse_mode is not None:
                # An empty list is "provided": Telethon skips its own parsing.
                options["formatting_entities"] = entities or []
            if before_send is not None:
                await before_send()
            message = await client.send_message(entity, text, **options)
            message_id = getattr(message, "id", None)
            # A comment physically lands in the linked discussion group, so the
            # registry row must carry the group's chat: its id space owns the
            # message id and the deletion joins match on it (#1903 review).
            # recipient/text keep the channel context the caller asked for.
            landed_peer = (
                message.peer_id
                if comment_to is not None and getattr(message, "peer_id", None) is not None
                else None
            )
            row_ref = ref
            if comment_to is not None and row_ref is None:
                # A comment row names the post it answers (#1946).
                row_ref = str(comment_to)
            await record_send(
                self._db,
                phone=acquired_phone,
                entity=landed_peer if landed_peer is not None else entity,
                recipient=recipient,
                message_ids=[message_id] if message_id is not None else [],
                text=text,
                source=source,
                ref=row_ref,
                chat_type="comment" if landed_peer is not None else None,
            )
            return SendMessageResult(
                phone=acquired_phone,
                message_id=message_id,
                chat_id=marked_peer_id(landed_peer) if landed_peer is not None else None,
            )

    async def edit_message(
        self,
        *,
        phone: str,
        chat_id: Any,
        message_id: int,
        text: str,
        link_preview: bool = False,
    ) -> TelegramActionResult:
        async with self._client(phone=phone, native=True) as (client, acquired_phone):
            entity = await self._resolve_entity(client, phone=acquired_phone, identifier=chat_id)
            try:
                await client.edit_message(entity, int(message_id), text, link_preview=link_preview)
            except MessageNotModifiedError:
                # #2116: Telegram's own verdict that the message already carries this
                # content — text, formatting and preview alike, which no local
                # comparison of the text would tell. The goal of the edit is reached,
                # so it is a success that says nothing was sent. A deferred command
                # used to end ``failed`` here when its text reached the message while
                # it waited; every other refusal stays an error.
                return TelegramActionResult(phone=acquired_phone, note=EDIT_ALREADY_APPLIED_NOTE)
            return TelegramActionResult(phone=acquired_phone)

    async def edit_message_media(
        self,
        *,
        phone: str,
        chat_id: Any,
        message_id: int,
        file: str,
        text: str | None = None,
        parse_mode: str | None = None,
    ) -> TelegramActionResult:
        # Ported from axisrow/telegram-mcp#398 (edit_message_media, merged
        # 2026-11-10): replace the media attachment of a sent message without
        # reposting. An omitted ``text`` keeps the current caption and its
        # formatting entities (a read-then-edit — a concurrent caption change
        # from another client can be overwritten; pass ``text`` explicitly to
        # pin its value); an empty ``text`` clears the caption. Upstream's MP4
        # video-attribute parser is deliberately not ported yet. See
        # THIRD_PARTY_NOTICES.md.
        def _resolve_media_file(raw: str) -> Path:
            return Path(raw).expanduser().resolve()

        resolved_path = await asyncio.to_thread(_resolve_media_file, file)
        if not resolved_path.is_file():
            raise FileNotFoundError(f"Файл для замены вложения не найден: {file}")
        mode = (parse_mode or "").strip().lower() or None
        if mode is not None and mode not in {"plain", "md", "markdown", "html"}:
            raise ValueError(
                f"parse_mode='{parse_mode}' не поддерживается. Используйте 'md', 'html' или 'plain'."
            )
        async with self._client(phone=phone, native=True) as (client, acquired_phone):
            entity = await self._resolve_entity(client, phone=acquired_phone, identifier=chat_id)
            kwargs: dict[str, Any] = {"file": str(resolved_path)}
            if text is None:
                # Caption preservation needs the current message's text +
                # entities; an explicit text (including "") skips the read.
                current = await self._fetch_message_with_flood_wait(
                    client,
                    acquired_phone,
                    entity,
                    int(message_id),
                    operation_prefix="telegram_action_edit_message_media",
                )
                new_text = getattr(current, "message", "") or ""
                kwargs["parse_mode"] = None
                kwargs["formatting_entities"] = list(getattr(current, "entities", None) or [])
            else:
                new_text = text
                if mode == "plain":
                    kwargs["parse_mode"] = None
                elif mode is not None:
                    kwargs["parse_mode"] = mode
                # mode None (not given) passes nothing: Telethon keeps its
                # default (Markdown) parsing, same as upstream captions.
            await client.edit_message(entity, int(message_id), new_text, **kwargs)
            return TelegramActionResult(phone=acquired_phone)

    async def save_draft(
        self,
        *,
        phone: str,
        chat_id: Any,
        text: str,
        parse_mode: str | None = None,
        reply_to: int | None = None,
        no_webpage: bool = False,
    ) -> TelegramActionResult:
        # Ported from axisrow/telegram-mcp#364 (save_draft parse_mode): the
        # markup pre-parses into real Telegram entities so a draft keeps its
        # formatting in the chat's input box; a bad parse_mode raises before
        # any client work, never producing a request. See
        # THIRD_PARTY_NOTICES.md.
        parsed, entities = parse_outgoing_text(text, parse_mode)
        async with self._client(phone=phone, native=True) as (client, acquired_phone):
            entity = await self._resolve_entity(client, phone=acquired_phone, identifier=chat_id)
            await client.save_draft(
                entity, parsed, entities=entities, reply_to=reply_to, no_webpage=no_webpage
            )
            return TelegramActionResult(phone=acquired_phone)

    async def list_drafts(self, *, phone: str) -> DraftListResult:
        async with self._client(phone=phone, native=True) as (client, acquired_phone):
            updates = await client.get_all_drafts()
            return DraftListResult(phone=acquired_phone, drafts=_serialize_drafts(updates))

    async def delete_messages(
        self,
        *,
        phone: str | None,
        chat_id: Any,
        message_ids: list[int],
        native: bool = True,
        allow_any: bool = False,
        resolve_entity: bool = True,
    ) -> CountActionResult:
        async with self._client(phone=phone, native=native, allow_any=allow_any) as (client, acquired_phone):
            entity = (
                await self._resolve_entity(client, phone=acquired_phone, identifier=chat_id)
                if resolve_entity
                else chat_id
            )
            ids = [int(value) for value in message_ids]
            if resolve_entity:
                await self._refuse_foreign_messages(client, entity, chat_id, ids)
            await client.delete_messages(entity, ids)
            # In Saved Messages and private chats the deletion travels only in
            # this request's answer — no update reaches the gateway's capture —
            # so the deleting process journals it (#1950). A skipped resolve
            # may hand a bare dialog id, which the store would class as a DM
            # (#1946): no row beats a wrong row.
            if resolve_entity:
                await record_deletion(
                    self._db, phone=acquired_phone, entity=entity, message_ids=ids
                )
            return CountActionResult(phone=acquired_phone, count=len(ids))

    async def _refuse_foreign_messages(self, client, entity: Any, chat_id: Any, ids: list[int]) -> None:
        """Every requested id must be vouched for by this conversation (#2195).

        A private-chat delete carries no chat id — Telegram takes it from the
        message itself, so a wrong id deletes in the message's own conversation,
        not the one the caller named. The messages are read back in the
        conversation first; an id the read does not answer — a message of
        another conversation (Telethon's own read yields ``None`` for one) or a
        message that no longer exists, which a peer-less delete could hit just
        as blindly — refuses the whole command before anything is deleted, as
        does a message whose peer names another conversation. A channel-scoped
        delete cannot miss (``channels.deleteMessages`` carries the channel)
        and is not verified; a conversation that cannot be judged deletes as
        before — best effort like ``_marked_id``, an unjudgeable target never
        breaks the delete. Saved Messages are not such a conversation: their
        id is one request, and a request that failed ends the command here
        (#2214)."""
        if not ids:
            return
        target = await self._conversation_id(client, entity)
        if target is None or is_channel_peer_id(target):
            return
        found: set[int] = set()
        foreign: list[int] = []
        async for message in client.iter_messages(entity, ids=ids):
            if message is None:
                continue
            message_id = int(message.id)
            found.add(message_id)
            peer = getattr(message, "peer_id", None)
            if peer is None:
                continue
            try:
                if marked_peer_id(peer) != target:
                    foreign.append(message_id)
            except Exception:
                continue  # a peer the transport does not describe — Telegram decides
        unverified = [value for value in ids if value not in found] + sorted(foreign)
        if unverified:
            raise TelegramActionForeignMessageError(chat_id, unverified)

    @staticmethod
    async def _conversation_id(client, entity: Any) -> int | None:
        """The marked id of the conversation ``entity`` names, or ``None`` when
        it cannot be judged (#2195).

        Saved Messages alone are judged by a request — the account's own
        profile — and a request that failed did not find the conversation
        unjudgeable (#2214): let through, the peer-less delete would have taken
        each id where it lived. Its failure leaves as itself, before any
        message is touched."""
        if isinstance(entity, InputPeerSelf):
            me = await client.get_me()
            if me is None:
                raise TelegramActionEntityResolutionError(
                    "Saved Messages could not be verified: the account's own profile is unavailable; "
                    "nothing was deleted."
                )
            return int(me.id)
        try:
            return marked_peer_id(entity)
        except Exception:
            return None

    async def forward_messages(
        self,
        *,
        phone: str,
        from_chat: Any,
        to_chat: Any,
        message_ids: list[int],
        native: bool = True,
        resolve_entities: bool = True,
        collapse_single_message_id: bool = False,
        source: str = "unknown",
        ref: str | None = None,
        before_send: Callable[[], Awaitable[None]] | None = None,
    ) -> ForwardMessagesResult:
        async with self._client(phone=phone, native=native) as (client, acquired_phone):
            from_entity = (
                await self._resolve_entity(client, phone=acquired_phone, identifier=from_chat)
                if resolve_entities
                else from_chat
            )
            to_entity = (
                await self._resolve_entity(client, phone=acquired_phone, identifier=to_chat)
                if resolve_entities
                else to_chat
            )
            ids = [int(value) for value in message_ids]
            messages: Any = ids[0] if collapse_single_message_id and len(ids) == 1 else ids
            if before_send is not None:
                await before_send()
            forwarded = await client.forward_messages(to_entity, messages, from_entity)
            if not isinstance(forwarded, (list, tuple)):
                forwarded = [forwarded] if forwarded is not None else []
            delivered = [m for m in forwarded if m is not None and hasattr(m, "id")]
            forwarded_ids = tuple(int(m.id) for m in delivered)
            # The row follows the delivered message (#1946): a caller that skips
            # the resolve may hand a bare dialog id (the pipeline forward node),
            # which the store would class as a DM.
            landed_peer = next(
                (getattr(m, "peer_id", None) for m in forwarded if getattr(m, "peer_id", None) is not None),
                None,
            )
            await record_send(
                self._db,
                phone=acquired_phone,
                entity=landed_peer if landed_peer is not None else to_entity,
                recipient=to_chat,
                message_ids=list(forwarded_ids),
                text=None,
                # Each forwarded message names its own class (#2470) — a mixed
                # forward is one row per message, each what it is.
                media_type=[get_media_type(m) for m in delivered],
                source=source,
                ref=ref,
            )
            # `count` is what Telegram confirmed, as `message_ids` is — a caller
            # that reports the requested count reports messages that may not exist (#1974).
            return ForwardMessagesResult(
                phone=acquired_phone, count=len(forwarded_ids), message_ids=forwarded_ids
            )

    async def pin_message(
        self,
        *,
        phone: str,
        chat_id: Any,
        message_id: int,
        notify: bool = False,
    ) -> TelegramActionResult:
        async with self._client(phone=phone, native=True) as (client, acquired_phone):
            entity = await self._resolve_entity(client, phone=acquired_phone, identifier=chat_id)
            await client.pin_message(entity, int(message_id), notify=notify)
            return TelegramActionResult(phone=acquired_phone)

    async def unpin_message(
        self,
        *,
        phone: str,
        chat_id: Any,
        message_id: int | None = None,
    ) -> TelegramActionResult:
        async with self._client(phone=phone, native=True) as (client, acquired_phone):
            entity = await self._resolve_entity(client, phone=acquired_phone, identifier=chat_id)
            await client.unpin_message(entity, int(message_id) if message_id is not None else None)
            return TelegramActionResult(phone=acquired_phone)

    async def mark_read(
        self,
        *,
        phone: str,
        chat_id: Any,
        max_id: int | None = None,
    ) -> TelegramActionResult:
        async with self._client(phone=phone, native=True) as (client, acquired_phone):
            entity = await self._resolve_entity(client, phone=acquired_phone, identifier=chat_id)
            await client.send_read_acknowledge(entity, max_id=int(max_id) if max_id is not None else None)
            return TelegramActionResult(phone=acquired_phone)

    async def set_dialog_folder(
        self,
        *,
        phone: str,
        chat_id: Any,
        folder_id: int,
    ) -> TelegramActionResult:
        async with self._client(phone=phone, native=True) as (client, acquired_phone):
            entity = await self._resolve_entity(client, phone=acquired_phone, identifier=chat_id)
            await client.edit_folder(entity, int(folder_id))
            return TelegramActionResult(phone=acquired_phone)

    async def get_participants(
        self,
        *,
        phone: str,
        chat_id: Any,
        limit: int = 200,
        search: str = "",
    ) -> ParticipantsResult:
        async with self._client(phone=phone, native=True) as (client, acquired_phone):
            entity = await self._resolve_entity(client, phone=acquired_phone, identifier=chat_id)
            participants = await client.get_participants(entity, limit=int(limit), search=search)
            return ParticipantsResult(phone=acquired_phone, participants=list(participants))

    async def chat_membership(self, *, phone: str, chat_id: Any) -> Standing:
        """The account's standing in a chat by one ``channels.getParticipant`` for itself
        (#2154): ``member``, ``restricted`` (a ban the chat put on this account) or ``left``."""
        async with self._client(phone=phone, native=True) as (client, acquired_phone):
            entity = await self._resolve_entity(client, phone=acquired_phone, identifier=chat_id)
            get_participant = self._require_explicit_operation(client, "get_participant")
            try:
                answer = await get_participant(entity)
            except (UserNotParticipantError, ChannelPrivateError):
                # Not in the chat — or shut out of it so completely that Telegram will
                # not even name its participant: either way the account is out of it.
                return LEFT
            return membership_of(answer.participant)

    async def check_chat_invite(self, *, phone: str, invite_hash: str) -> Any:
        """What an invite link names now (#2165): ``messages.checkChatInvite`` — a
        read-only lookup for the join request follower (#2154), never a join. The answer
        carries the chat once the account is in it; anything else is still a wait.
        Whatever the link refuses raises, for the caller to report."""
        async with self._client(phone=phone, native=True) as (client, acquired_phone):
            return await client.check_chat_invite(invite_hash)

    async def read_history(
        self,
        *,
        phone: str,
        chat_id: Any,
        limit: int = 50,
        offset_id: int = 0,
        topic_id: int | None = None,
    ) -> MessagesResult:
        """Read live dialog history via tg_messenger, reusing the pool's own client.

        Messages come back oldest first (the order ``dialogs read`` prints)
        and ``offset_id`` is exclusive — only messages with a smaller id. A
        caller walking pages starts the next one at the page's smallest id,
        not at its last element (#2064).

        ``topic_id`` reads one forum topic of the chat instead of its history
        (#2284): the page is the topic's thread alone, asked for under the
        topic's id on every request. The page says nothing about whether the
        topic is there — :meth:`get_forum_topic` does.

        The result names the chat it read (#2360): ``dialog_id`` is its marked
        id, ``dialog_type`` its class — refined by the account's dialog cache,
        which also answers ``dialog_title`` — all of it without a request.

        See `tg_agent/telegram/dm_history.py` for why this never opens a second
        Telethon connection on the same session.
        """
        async with self._client(phone=phone, native=True) as (client, acquired_phone):
            entity = await self._resolve_entity(client, phone=acquired_phone, identifier=chat_id)
            peer = await client.get_peer_id(entity)
            # ClientPool.__init__ always sets _auth, and api_id/api_hash are
            # public properties on it — a getattr chain with 0/"" fallbacks would
            # only defer the failure into tg_messenger's credential validation.
            auth = self._pool._auth
            api_id = auth.api_id
            api_hash = auth.api_hash
            messages = await read_dialog_history(
                client,
                api_id=api_id,
                api_hash=api_hash,
                peer=peer,
                limit=limit,
                offset_id=offset_id,
                reply_to=topic_id,
            )
            # The resolve above answers an input peer, which carries no title:
            # the type is the marked id's class, the title the dialog cache's.
            dialog = await describe_dialog(self._pool, acquired_phone, entity, peer)
            return MessagesResult(
                phone=acquired_phone,
                dialog_id=peer,
                messages=messages,
                dialog_type=dialog.dialog_type,
                dialog_title=dialog.title,
            )

    async def get_forum_topic(self, *, phone: str, chat_id: Any, topic_id: int) -> TelegramActionResult:
        """One forum topic by its id (#2284): the export's check that the topic it
        was asked for is a live topic of the chat.

        The page of an id that is no topic comes back as empty as the page of a
        topic nobody posted in, so no page can tell them apart. One
        ``messages.getForumTopicsByID`` can: its answer carries a live
        ``ForumTopic`` for the id, or a ``ForumTopicDeleted``, or Telegram refuses
        the lookup. Only the first is returned; the rest raise
        :class:`TelegramActionTopicNotFoundError`, so nothing is ever exported
        for them. A flood wait is no verdict of Telegram's and passes as itself.
        """
        async with self._client(phone=phone, native=True) as (client, acquired_phone):
            entity = await self._resolve_entity(client, phone=acquired_phone, identifier=chat_id)
            try:
                answer = await client.fetch_forum_topic(entity, topic_id)
            except BadRequestError as exc:
                # MSG_ID_INVALID for an id that is no topic, CHANNEL_PRIVATE for a
                # chat this account cannot read: the lookup's own refusal. Floods
                # are FloodError, not bad requests — they never come this way.
                raise TelegramActionTopicNotFoundError(chat_id, topic_id, error_text(exc)) from exc
            if any(isinstance(topic, ForumTopic) and topic.id == topic_id for topic in answer.topics):
                return TelegramActionResult(phone=acquired_phone)
            raise TelegramActionTopicNotFoundError(chat_id, topic_id)

    async def get_broadcast_stats(
        self,
        *,
        phone: str,
        chat_id: Any,
    ) -> BroadcastStatsResult:
        async with self._client(phone=phone, native=True) as (client, acquired_phone):
            entity = await self._resolve_entity(client, phone=acquired_phone, identifier=chat_id)
            stats = await client.get_broadcast_stats(entity)
            return BroadcastStatsResult(phone=acquired_phone, stats=stats)

    async def get_message_stats(
        self,
        *,
        phone: str,
        chat_id: Any,
        message_id: int,
    ) -> MessageStatsResult:
        """One post's statistics (#2453) — admin-only, read-only, one request."""
        async with self._client(phone=phone, native=True) as (client, acquired_phone):
            entity = await self._resolve_entity(client, phone=acquired_phone, identifier=chat_id)
            stats = await client.get_message_stats(entity, message_id)
            return MessageStatsResult(phone=acquired_phone, stats=stats)

    async def load_async_graph(self, *, phone: str, token: str) -> AsyncGraphResult:
        """A graph Telegram has not drawn yet (#2453): one ``stats.loadAsyncGraph`` for the
        token — read-only, no entity resolved."""
        async with self._client(phone=phone, native=True) as (client, acquired_phone):
            graph = await client.load_async_graph(token)
            return AsyncGraphResult(phone=acquired_phone, graph=graph)

    async def _member_standing(self, client: Any, entity: Any, user: Any) -> MemberStanding | None:
        """The standing of ``user`` in the chat ``entity`` by the one ``channels.getParticipant``
        (#2154), as a kick, a restriction or a demotion reads it before its request leaves
        (#2325): a user who was never in the chat answers ``LEFT`` like one who is gone. ``None``
        for a chat the request does not serve — a basic group has no standing to ask.

        The account asking about itself gets ``channelParticipantSelf``, which carries no rights
        of its own, so the chat entity says whether it created the chat or administers it — the
        read ``set_admin_rights`` judges a grant by (#2282).
        """
        if not _asks_standing(entity):
            return None
        get_participant = self._require_explicit_operation(client, "get_participant")
        try:
            participant = (await get_participant(entity, user)).participant
        except UserNotParticipantError:
            return MemberStanding(LEFT, is_admin=False, is_creator=False)
        if isinstance(participant, ChannelParticipantSelf):
            channel = await client.get_entity(entity)
            creator = bool(getattr(channel, "creator", False))
            is_admin = creator or getattr(channel, "admin_rights", None) is not None
            return MemberStanding(MEMBER, is_admin=is_admin, is_creator=creator)
        is_creator = isinstance(participant, ChannelParticipantCreator)
        return MemberStanding(
            membership_of(participant),
            is_admin=is_creator or isinstance(participant, ChannelParticipantAdmin),
            is_creator=is_creator,
        )

    async def _judge_target(
        self,
        client: Any,
        entity: Any,
        user: Any,
        *,
        chat_id: Any,
        user_id: Any,
        refusal: str,
        demotion: bool = False,
    ) -> str | None:
        """(#2325) What a kick, a restriction or a demotion must find in its target before its
        request leaves: a member who is not the creator — and, for a demotion, an admin. The
        target's standing is read first, as a delete reads its ids (#2195). An answer that leaves
        nothing to do is the note the caller shows in place of its success line; ``None`` means
        the edit applies. The creator raises :class:`TelegramActionCreatorError`, ``refusal``
        saying why for this edit. A read that cannot be made is no verdict: it passes as itself.
        """
        standing = await self._member_standing(client, entity, user)
        if standing is None:
            return None
        if standing.membership == LEFT:
            return f"is not a member of {chat_id} — nothing to change"
        if standing.is_creator:
            raise TelegramActionCreatorError(
                f"{user_id} is the creator of {chat_id} — {refusal}. Nothing was sent."
            )
        if demotion and not standing.is_admin:
            return f"is not an admin in {chat_id} — nothing to demote"
        return None

    async def edit_admin(
        self,
        *,
        phone: str,
        chat_id: Any,
        user_id: Any,
        is_admin: bool,
        title: str | None = None,
    ) -> TelegramActionResult:
        """The plain toggle: ``is_admin=True`` grants every right, ``False`` demotes (#2282 names
        the explicit grant). A demotion reads its target first (#2325): a user who is not in the
        chat, or who is no admin, has nothing to demote and nothing is sent; the creator is
        refused. A promotion is not read — a broadcast channel takes an admin who is not a member."""
        async with self._client(phone=phone, native=True) as (client, acquired_phone):
            entity = await self._resolve_entity(client, phone=acquired_phone, identifier=chat_id)
            user = await self._resolve_entity(client, phone=acquired_phone, identifier=user_id, is_user=True)
            if not is_admin:
                note = await self._judge_target(
                    client, entity, user, chat_id=chat_id, user_id=user_id, demotion=True,
                    refusal="a creator cannot be demoted",
                )
                if note is not None:
                    return TelegramActionResult(phone=acquired_phone, note=note)
            kwargs: dict[str, Any] = {"is_admin": bool(is_admin)}
            if title:
                kwargs["title"] = title
            await client.edit_admin(entity, user, **kwargs)
            return TelegramActionResult(phone=acquired_phone)

    async def set_admin_rights(
        self,
        *,
        phone: str,
        chat_id: Any,
        user_id: Any,
        rights: Mapping[str, bool],
        title: str | None = None,
    ) -> AdminRightsResult:
        """An explicit admin grant in a channel the account created (#2282).

        The named rights go out and nothing else: every other assignable right is sent
        off, and ``is_admin``'s full grant is never used. Telegram's own record is read
        back after the grant and is the answer — a record other than the grant is an
        error, never a success. ``other`` alone is not held against it: Telegram sets
        that flag itself beside any right it grants, and the answer carries it as recorded.
        """
        require_explicit_admin_grant_support()
        async with self._client(phone=phone, native=True) as (client, acquired_phone):
            peer = await self._resolve_entity(client, phone=acquired_phone, identifier=chat_id)
            channel = await client.get_entity(peer)
            if not (getattr(channel, "broadcast", False) and getattr(channel, "creator", False)):
                # A supergroup has no posting right to give and a basic group knows
                # ``is_admin`` alone: the named rights exist in a broadcast channel only.
                raise AdminRightsError(
                    f"{chat_id} is not a broadcast channel this account created — an explicit grant "
                    f"runs on one alone. Nothing was sent."
                )
            user = await self._resolve_entity(client, phone=acquired_phone, identifier=user_id, is_user=True)
            # Both operations are asked for before the grant leaves: a right that cannot
            # be read back is not given.
            grant = self._require_explicit_operation(client, "edit_admin_rights")
            read_back = self._require_explicit_operation(client, "get_permissions")
            wanted = explicit_admin_rights(rights)
            await grant(channel, user, wanted, title=title)
            try:
                held = held_admin_rights(await read_back(channel, user))
            except Exception as exc:
                raise AdminRightsError(
                    f"The admin rights of {user_id} in {chat_id} were sent, but Telegram's record could "
                    f"not be read back: {error_text(exc)}. Whether they landed as requested is unknown "
                    f"— read the rights before granting again."
                ) from exc
            if compared_admin_rights(held) != enabled_admin_rights(wanted):
                raise AdminRightsError(
                    f"Telegram recorded other rights than requested for {user_id} in {chat_id}. "
                    f"Requested: {', '.join(enabled_admin_rights(wanted)) or 'none'}. "
                    f"Recorded: {', '.join(enabled_admin_rights(held)) or 'none'}. The recorded rights "
                    f"are in effect and nothing wider was sent — demote, or grant again, deliberately."
                )
            return AdminRightsResult(acquired_phone, held)

    async def edit_permissions(
        self,
        *,
        phone: str,
        chat_id: Any,
        user_id: Any,
        until_date: Any = None,
        send_messages: bool | None = None,
        send_media: bool | None = None,
    ) -> TelegramActionResult:
        """A restriction of a member of a channel or supergroup (#2325: a user who is not in the
        chat has nothing to restrict and nothing is sent; the creator is refused)."""
        async with self._client(phone=phone, native=True) as (client, acquired_phone):
            entity = await self._resolve_entity(client, phone=acquired_phone, identifier=chat_id)
            user = await self._resolve_entity(client, phone=acquired_phone, identifier=user_id, is_user=True)
            note = await self._judge_target(
                client, entity, user, chat_id=chat_id, user_id=user_id,
                refusal="a creator's permissions cannot be changed",
            )
            if note is not None:
                return TelegramActionResult(phone=acquired_phone, note=note)
            kwargs: dict[str, Any] = {}
            if until_date is not None:
                kwargs["until_date"] = until_date
            if send_messages is not None:
                kwargs["send_messages"] = send_messages
            if send_media is not None:
                kwargs["send_media"] = send_media
            await client.edit_permissions(entity, user, **kwargs)
            return TelegramActionResult(phone=acquired_phone)

    async def kick_participant(
        self,
        *,
        phone: str,
        chat_id: Any,
        user_id: Any,
    ) -> TelegramActionResult:
        """A kick of a member of a channel or supergroup (#2325): Telegram takes the request for
        a user who is not in the chat and changes nothing, so the standing is read first and the
        answer is the note, not a kick. The creator — the one user no kick can remove — is
        refused before any request. A basic group is not asked (#2154)."""
        async with self._client(phone=phone, native=True) as (client, acquired_phone):
            entity = await self._resolve_entity(client, phone=acquired_phone, identifier=chat_id)
            user = await self._resolve_entity(client, phone=acquired_phone, identifier=user_id, is_user=True)
            note = await self._judge_target(
                client, entity, user, chat_id=chat_id, user_id=user_id, refusal="a creator cannot be kicked",
            )
            if note is not None:
                return TelegramActionResult(phone=acquired_phone, note=note)
            await client.kick_participant(entity, user)
            return TelegramActionResult(phone=acquired_phone)

    async def add_member(self, *, phone: str, chat_id: Any, user_id: Any) -> TelegramActionResult:
        """Add one user to a basic group, a supergroup or a channel (#2301). The account needs the
        right to add members there: Telegram's refusal is the failure. A chat that is none of
        them, or a member that is no user, is refused with nothing sent.

        A member is named by a positive id or a username. A negative numeric id names a chat, and
        the numeric lookup would strip its marker and take the bare id for a user's — so it is
        refused before anything is resolved. What the lookups answer is then held to what was
        asked (``_user_mismatch``, ``_chat_mismatch``): a numeric member id has to resolve to
        that user, the chat to the conversation its id names. An answer that lists the member
        among the invitees Telegram could not add is :class:`MemberNotAddedError`, not a success.
        """
        if _negative_number(user_id):
            raise MembershipTargetError(
                f"{user_id} is not a user: a negative id names a chat; nothing was sent"
            )
        require_membership_write_support("add_member")
        async with self._client(phone=phone, native=True) as (client, acquired_phone):
            chat = await self._resolve_membership_chat(client, phone=acquired_phone, identifier=chat_id)
            user = await self._resolve_entity(client, phone=acquired_phone, identifier=user_id, is_user=True)
            why = _user_mismatch(user_id, user)
            if why is not None:
                raise MembershipTargetError(f"{user_id} is not the user the lookup answered: {why}; nothing was sent")
            added = await client.add_member(chat, user)
            # `messages.invitedUsers` names who could not be added (a privacy setting that forbids
            # it): one member was asked for, and one it did not take is the whole result.
            if getattr(added, "missing_invitees", None):
                raise MemberNotAddedError(chat_id, user_id)
            return TelegramActionResult(phone=acquired_phone)

    async def export_invite(
        self,
        *,
        phone: str,
        chat_id: Any,
        title: str | None = None,
        expire_date: Any = None,
        usage_limit: Any = None,
        before_send: Callable[[], Awaitable[None]] | None = None,
    ) -> ExportInviteResult:
        """Export a new invite link of a basic group, a supergroup or a channel (#2301): named by
        ``title``, ending at ``expire_date`` (an ISO string or a datetime; a naive one is UTC),
        admitting ``usage_limit`` accounts — without the limits the link never expires and admits
        anyone. A limit Telegram cannot take is :class:`InviteLimitError` before a client is taken.

        ``before_send`` is awaited where the request leaves (#2141): a queued export keeps a step
        journal, and a run that stopped after its request left is not run again — a second run is
        a second link.
        """
        expire_date, usage_limit = checked_invite_limits(expire_date, usage_limit)
        require_membership_write_support("export_invite")
        async with self._client(phone=phone, native=True) as (client, acquired_phone):
            chat = await self._resolve_membership_chat(client, phone=acquired_phone, identifier=chat_id)
            exported = await client.export_invite(
                chat,
                title=title,
                expire_date=expire_date,
                usage_limit=usage_limit,
                before_send=before_send,
            )
            return ExportInviteResult(acquired_phone, exported.link)

    async def _fetch_message_with_flood_wait(
        self,
        client,
        acquired_phone: str,
        entity,
        message_id: int,
        *,
        operation_prefix: str,
    ):
        """Resolve a single message by id under ``run_with_flood_wait``, or raise.

        Shared body of :meth:`download_media` / :meth:`download_media_sized`:
        fetch the one message via ``iter_messages(ids=...)`` under the flood-wait
        wrapper, then raise :class:`TelegramActionMessageNotFoundError` when the
        id no longer exists. Returns the resolved message object.
        """
        message = None

        async def _lookup_message() -> None:
            nonlocal message
            async for current_message in client.iter_messages(entity, ids=int(message_id)):
                message = current_message
                break

        await run_with_flood_wait(
            _lookup_message(),
            operation=f"{operation_prefix}_lookup",
            phone=acquired_phone,
            pool=self._pool,
        )
        if message is None:
            raise TelegramActionMessageNotFoundError("message_not_found")
        return message

    async def download_media(
        self,
        *,
        phone: str,
        chat_id: Any,
        message_id: int,
        output_dir: str | Path,
        operation_prefix: str = "telegram_action_download_media",
    ) -> DownloadMediaResult:
        output_resolved = await asyncio.to_thread(_ensure_resolved_dir, output_dir)
        async with self._client(phone=phone, native=True) as (client, acquired_phone):
            entity = await self._resolve_entity(client, phone=acquired_phone, identifier=chat_id)
            message = await self._fetch_message_with_flood_wait(
                client, acquired_phone, entity, message_id, operation_prefix=operation_prefix
            )
            path = await run_with_flood_wait(
                client.download_media(message, file=str(output_resolved)),
                operation=operation_prefix,
                phone=acquired_phone,
                pool=self._pool,
            )
            if not path:
                raise TelegramActionNoMediaError("no_media")
            resolved = await asyncio.to_thread(_resolve_path, path)
            if resolved != output_resolved and output_resolved not in resolved.parents:
                raise TelegramActionPathEscapeError("path_escape")
            return DownloadMediaResult(phone=acquired_phone, path=str(resolved))

    async def download_media_sized(
        self,
        *,
        phone: str,
        chat_id: Any,
        message_id: int,
        output_dir: str | Path,
        max_size_bytes: int | None = None,
        operation_prefix: str = "telegram_action_download_media_sized",
    ) -> MediaDownloadOutcome:
        """Download a message's media into a typed subdir, skipping oversized files.

        Files larger than ``max_size_bytes`` (when set) are NOT downloaded; the
        returned outcome records the reason and original size so the export can
        show a Telegram-style "(File exceeds maximum size…)" placeholder (#834).
        """
        root_resolved = await asyncio.to_thread(_ensure_resolved_dir, output_dir)
        async with self._client(phone=phone, native=True) as (client, acquired_phone):
            entity = await self._resolve_entity(client, phone=acquired_phone, identifier=chat_id)
            message = await self._fetch_message_with_flood_wait(
                client, acquired_phone, entity, message_id, operation_prefix=operation_prefix
            )
            if getattr(message, "media", None) is None:
                raise TelegramActionNoMediaError("no_media")

            kind = classify_media_kind(message)
            subdir = media_subdir(kind)
            size_bytes = getattr(getattr(message, "file", None), "size", None)

            # When a limit is set, skip files we can't size-check (Telegram omits
            # size for some documents/older media) rather than downloading them
            # unconditionally and risking disk exhaustion (Claude review on #938).
            if max_size_bytes is not None and size_bytes is None:
                return MediaDownloadOutcome(
                    phone=acquired_phone,
                    kind=kind,
                    subdir=subdir,
                    size_bytes=None,
                    skipped=True,
                    reason="size_unknown",
                )
            if max_size_bytes is not None and size_bytes is not None and size_bytes > max_size_bytes:
                return MediaDownloadOutcome(
                    phone=acquired_phone,
                    kind=kind,
                    subdir=subdir,
                    size_bytes=size_bytes,
                    skipped=True,
                    reason="exceeds_max_size",
                )

            dest = root_resolved / subdir
            dest.mkdir(parents=True, exist_ok=True)
            # Telethon writes the target as the bytes arrive and keeps what it got
            # when a transfer dies. It writes into a directory of its own here, and
            # only a finished file moves into the export tree (#2042). The
            # directory goes on any exit but a killed worker, whose leftover
            # says so by name.
            with tempfile.TemporaryDirectory(dir=dest, prefix="partial-") as pending:
                path = await run_with_flood_wait(
                    client.download_media(message, file=pending),
                    operation=operation_prefix,
                    phone=acquired_phone,
                    pool=self._pool,
                )
                if not path:
                    raise TelegramActionNoMediaError("no_media")
                resolved = await asyncio.to_thread(_resolve_path, path)
                if resolved != root_resolved and root_resolved not in resolved.parents:
                    raise TelegramActionPathEscapeError("path_escape")
                landed = await asyncio.to_thread(_move_into, dest, resolved)
            return MediaDownloadOutcome(
                phone=acquired_phone,
                kind=kind,
                subdir=subdir,
                path=str(landed),
                rel_path=str(landed.relative_to(root_resolved)),
                size_bytes=size_bytes,
            )

    async def transcribe_voice(
        self,
        *,
        phone: str | None,
        chat_id: Any,
        message_id: int,
        engine: str,
        db: Database,
    ) -> dict:
        """Transcribe a voice note / video note (#1545).

        Thin orchestration around :mod:`tg_agent.telegram.transcription`: resolve the
        chat + message, guard the media type, then run the cache-first engine
        call (cache lives in the project ``transcripts`` table). ``engine=
        'telegram'`` needs a Premium account, so without an explicit phone the
        existing premium lease picks one. Misconfigured engines fail here,
        before any download. Returns the engine status dict.
        """
        if engine not in ENGINES:
            return {
                "status": "error",
                "error": f"Unknown engine '{engine}'. Expected one of: {', '.join(sorted(ENGINES))}.",
            }
        misconfig = engine_config_error(engine)
        if misconfig:
            return {"status": "error", "error": misconfig}

        resolved_phone = phone
        if engine == "telegram" and not resolved_phone:
            # Premium-lease pick: native transcription requires Premium.
            result = await self._pool.get_premium_client()
            if result is None:
                return {
                    "status": "premium_required",
                    "error": await self._pool.get_premium_unavailability_reason(),
                }
            _, resolved_phone = result
            # The phone is all we needed from the lease; the transcription itself
            # re-acquires the client through the standard ``_client`` path below.
            await self._pool.release_client(resolved_phone)

        async with self._client(phone=resolved_phone, native=True) as (client, acquired_phone):
            entity = await self._resolve_entity(client, phone=acquired_phone, identifier=chat_id)
            message = await self._fetch_message_with_flood_wait(
                client,
                acquired_phone,
                entity,
                message_id,
                operation_prefix="telegram_action_transcribe",
            )
            if not is_transcribable(message):
                return {
                    "status": "error",
                    "error": "В сообщении нет голосового или видеокружка для транскрипции.",
                }
            # Under the project-wide flood-wait wrapper: a FloodWaitError from the
            # native transcribe RPC (or the download) is reported to the pool's
            # flood tracking and re-raised as HandledFloodWaitError for the
            # caller, instead of drowning in a generic status-error dict.
            return await run_with_flood_wait(
                transcribe_cached(client, entity, message, engine, db, marked_chat_id(entity)),
                operation="telegram_action_transcribe",
                phone=acquired_phone,
                pool=self._pool,
            )

    async def leave_dialogs(
        self,
        *,
        phone: str,
        dialogs: list[tuple[int, str]],
    ) -> LeaveDialogsResult:
        leave_channels = getattr(self._pool, "leave_channels", None)
        if leave_channels is None:
            raise TelegramActionClientUnavailableError(
                "client pool does not implement leave_channels"
            )
        results = leave_channels(phone, dialogs)
        if inspect.isawaitable(results):
            results = await results
        return _dialogs_removed(LeaveDialogsResult, phone, results)

    async def delete_dialogs(
        self,
        *,
        phone: str,
        dialogs: list[tuple[int, str]],
    ) -> DeleteDialogsResult:
        delete_dialogs = getattr(self._pool, "delete_dialogs", None)
        if delete_dialogs is None:
            raise TelegramActionClientUnavailableError(
                "client pool does not implement delete_dialogs"
            )
        results = delete_dialogs(phone, dialogs)
        if inspect.isawaitable(results):
            results = await results
        return _dialogs_removed(DeleteDialogsResult, phone, results)

    async def create_channel(
        self,
        *,
        phone: str,
        title: str,
        about: str = "",
        username: str = "",
        broadcast: bool = True,
        megagroup: bool = False,
        before_send: Callable[[], Awaitable[None]] | None = None,
    ) -> CreateChannelResult:
        async with self._client(phone=phone, native=True) as (client, acquired_phone):
            requested_username = (username or "").strip()
            slots_reserved = False
            reserve_slots = inspect.getattr_static(client, "reserve_rate_limit_slots", None)
            if requested_username and callable(reserve_slots):
                # Creating a public channel is one logical action backed by two
                # irreversible Telegram writes. Reserve both before creating so
                # a rate-limit boundary cannot leave an unintended private channel.
                client.reserve_rate_limit_slots("telegram_create_channel", slots=2)
                slots_reserved = True

            create_channel = self._require_explicit_operation(client, "create_channel")
            create_kwargs: dict[str, Any] = {
                "title": title,
                "about": about or "",
                "broadcast": broadcast,
                "megagroup": megagroup,
            }
            if slots_reserved:
                create_kwargs["_rate_limit_reserved"] = True
            if before_send is not None:
                await before_send()
            result = await create_channel(
                **create_kwargs,
            )
            channel = result.chats[0] if getattr(result, "chats", None) else None
            if channel is None:
                raise RuntimeError("Telegram returned empty response")
            channel_id = getattr(channel, "id", None)
            channel_username = getattr(channel, "username", None) or ""
            username_error: str | None = None
            if requested_username and channel_id:
                try:
                    update_channel_username = self._require_explicit_operation(client, "update_channel_username")
                    update_kwargs = {"_rate_limit_reserved": True} if slots_reserved else {}
                    await update_channel_username(channel, requested_username, **update_kwargs)
                    channel_username = requested_username
                except Exception as exc:
                    username_error = error_text(exc)
                    logger.warning(
                        "Could not set username %r for new channel id=%s",
                        requested_username,
                        channel_id,
                    )
            return CreateChannelResult(
                phone=acquired_phone,
                channel_id=channel_id,
                channel_title=title,
                channel_username=channel_username,
                invite_link=f"https://t.me/{channel_username}" if channel_username else "",
                username_error=username_error,
            )

    async def join_dialog(
        self,
        *,
        phone: str,
        target: Any,
        force: bool = False,
        watch_sec: float | None = None,
        auto_press: bool = True,
    ) -> JoinDialogResult:
        """Join a chat — the one funnel of the CLI, the queue and the agent tool (#2154).

        The limit runs first, and its check and the slot's reservation are one
        write (#2198): two joins racing on the account cannot both take the last
        slot, and a join in flight holds its slot until Telegram answers or
        refuses it. A join is journaled when Telegram answers it, so a
        gate-deferred call spends nothing. ``force`` skips the limit, never the
        journal.

        Once Telegram answered, nothing raises: a journal row or a dialog cache the
        database refused comes back on the result (:meth:`JoinDialogResult.notes`),
        because the join happened and a caller told otherwise sends it again (#2173).

        The paths decide the watch (#2187): the CLI passes its ``--watch``, the queue
        and the agent tool the same default, and a caller that asks the standing
        itself passes ``None`` or ``0``. When a watch is asked, its subscription opens
        before the request leaves — an anti-bot answers in the same second as the RPC,
        and a subscription opened after the answer loses the challenge to that race
        every time (#2188). The verdict rides the result (:attr:`watch`); a window
        that failed names why (:attr:`watch_error`) — the join happened either way.

        A watch that saw a challenge ends with the automatic press of its button
        (#2297): the inline callback button whose text contains an auto-press
        needle, pressed 2–5 s after the challenge arrived, while the account's client
        is still leased — and only for a challenge the account can still answer: not
        one it was kicked out for, nor a greeting with no button to press.
        ``auto_press=False`` leaves the check to a human.
        """
        reservation = await self._reserve_join_slot(phone, target=target, force=force)
        try:
            invite_hash = self._extract_invite_hash(target)
            async with self._client(phone=phone, native=True) as (client, acquired_phone):
                status, chat_id = "joined", None
                watch: Any | None = None
                watch_error: str | None = None
                watch_window = None
                # The journal the watch writes to, bound where the handle is known present.
                join_log: Any = None
                if watch_sec is not None and watch_sec > 0 and self._db is not None:
                    # Lazy: the watch module imports this one for the standing constants.
                    from tg_agent.services import join_watch

                    join_log = self._db.repos.join_log
                    watch_window = join_watch.pre_join_watch(self._pool, phone=acquired_phone, watch_sec=watch_sec)
                journal_error = cache_error = None
                async with AsyncExitStack() as stack:
                    window = None
                    if watch_window is not None:
                        window = await stack.enter_async_context(watch_window)
                    try:
                        if invite_hash:
                            import_chat_invite = self._require_explicit_operation(client, "import_chat_invite")
                            updates = await import_chat_invite(invite_hash)
                            try:
                                chats = getattr(updates, "chats", None)
                                if chats is None or isinstance(chats, (list, tuple)):
                                    chat_id = _marked_id(chats[0]) if chats else None
                                    if chat_id is None:
                                        chat_id = _chat_id_from_updates(updates)
                                # Invalid optional metadata must not lose the acknowledged audit row.
                                # Leave the chat id unknown rather than acting on a malformed answer.
                            except Exception:
                                chat_id = None
                        else:
                            target = self._normalize_public_join_target(target)
                            entity = await self._resolve_entity(client, phone=acquired_phone, identifier=target)
                            # Read off the peer before the join: a request that waits for an admin names its chat too.
                            chat_id = _marked_id(entity)
                            join_channel = self._require_explicit_operation(client, "join_channel")
                            await join_channel(entity)
                    except InviteRequestSentError:
                        # Telegram took the request; the membership waits for an admin. By an
                        # invite link the answer names no chat: the row keeps no id until then.
                        status = "requested"
                    joined_at = datetime.now(timezone.utc)
                    result = JoinDialogResult(acquired_phone, str(target), bool(invite_hash), status, chat_id)
                    # The journal first: the cache is a convenience, the row is the limit's memory.
                    journal_error = await self._journal_join(result)
                    # The real row stands in the journal now (or its refusal is on the
                    # result): the reservation's job is done either way — drop it before
                    # the cache clear (#2219), else the window counts the row and the
                    # reservation together and holds the account's second slot hostage.
                    await self._release_reservation(reservation)
                    reservation = None
                    cache_error = await self._clear_dialog_cache(acquired_phone)
                    # A join whose own row was refused runs no watch (#2173): a join not
                    # on record has nothing that follows it.
                    if window is not None and status == "joined" and chat_id is not None and journal_error is None:
                        # Lazy: see above — the watch imports this module.
                        from tg_agent.services import join_watch

                        try:
                            arrivals, watched = await window.collect(joined=joined_at, chat_id=chat_id)
                            watch = await join_watch.evaluate_join_watch(
                                self._pool, join_log, phone=acquired_phone,
                                chat_id=chat_id, joined=joined_at, arrivals=arrivals, watched=watched,
                            )
                        except Exception as exc:
                            watch_error = error_text(exc)
                # The automatic press runs while the client is still leased: a
                # second lease would open an ephemeral connection (#2297). Nothing
                # here raises — the join happened, and the press is its tail.
                pressed_text = press_error = press_journal_error = None
                if auto_press and watch is not None and getattr(watch, "challenge", None) is not None:
                    pressed_text, press_error, press_journal_error = await self._press_challenge(
                        client, acquired_phone, chat_id=chat_id, watch=watch,
                    )
                return replace(
                    result, journal_error=journal_error, cache_error=cache_error,
                    watch=watch, watch_error=watch_error,
                    pressed_text=pressed_text, press_error=press_error,
                    press_journal_error=press_journal_error,
                )
        except BaseException:
            # Nothing happened: the slot goes back before the refusal travels on.
            await self._release_reservation(reservation)
            raise

    async def _reserve_join_slot(self, phone: str, *, target: Any, force: bool) -> int | None:
        """The join limit (#2154) under concurrency (#2198): the check and the
        slot's reservation are one write, so two racing joins cannot both take
        the last slot. Returns the reservation's row id, or ``None`` when no
        slot was taken — no db handle, ``force``, or a database that refused
        the reserve: that one is no refusal of the join, which then runs as the
        read-only check of yesterday, unprotected by a reservation (#2173 keeps
        a join alive on a broken store). An over-the-limit account raises."""
        if self._db is None or force:
            return None
        now = datetime.now(timezone.utc)
        try:
            reserved = await self._db.repos.join_log.reserve_slot(
                phone,
                target=str(target),
                since=now - JOIN_LIMIT_WINDOW,
                limit=JOIN_LIMIT,
                now=now,
                ttl=JOIN_RESERVATION_TTL,
            )
        except Exception as exc:
            # A reserve the database refused is no refusal of the join (#2173):
            # the check falls back to the read-only one of yesterday — the join
            # runs unprotected by a reservation, but still under the limit.
            logger.warning("join slot reserve failed for %s: %s", phone, error_text(exc))
            joins = await self._db.repos.join_log.joins_since(phone, since=now - JOIN_LIMIT_WINDOW)
            if len(joins) >= JOIN_LIMIT:
                raise JoinLimitExceededError(phone, joins) from exc
            return None
        if reserved is None:
            joins = await self._db.repos.join_log.joins_since(phone, since=now - JOIN_LIMIT_WINDOW)
            raise JoinLimitExceededError(phone, joins)
        return reserved

    async def _release_reservation(self, reservation: int | None) -> None:
        """Drop the slot's reservation of a join that did not happen, or whose
        real journal row now stands in its place. A release the database
        refuses leaves the row behind: it goes stale within
        ``JOIN_RESERVATION_TTL`` and never fails the join whose slot it held."""
        if not reservation or self._db is None:
            return
        try:
            await self._db.repos.join_log.release_reservation(reservation)
        except Exception as exc:
            logger.warning("join slot release failed for row %s: %s", reservation, error_text(exc))

    async def _journal_join(self, result: JoinDialogResult) -> str | None:
        """One journal row per join Telegram answered. A row that cannot be written
        never fails the join that already happened, and never passes as written:
        the reason comes back on the result (#2173)."""
        if self._db is None:
            return None
        try:
            await self._db.repos.join_log.record(
                phone=result.phone, chat_id=result.chat_id, target=result.target, event=result.status
            )
        except Exception as exc:
            reason = error_text(exc)
            # One line, no traceback: the caller gets the reason on the result, and
            # the traceback this used to log was the only trace the CLI gave (#2173).
            logger.warning("join_log write failed for the %s join of %s: %s", result.status, result.phone, reason)
            return reason
        return None

    async def _press_challenge(
        self, client, acquired_phone: str, *, chat_id: int | None, watch: Any,
    ) -> tuple[str | None, str | None, str | None]:
        """The automatic press at the tail of a challenged join (#2297), as
        ``(pressed_text, press_error, press_journal_error)``.

        Only a challenge the account can still answer is pressed: not one it was
        kicked out for — the message is not read back in a chat it left — and not a
        bot's greeting that only mentions the newcomer, which has no inline keyboard
        and no button (nothing is read, nothing is said, the verdict is the join's
        end as it was before the press existed). Nothing raises: the join happened,
        and the press is its tail."""
        challenge = watch.challenge
        message_id = challenge.message_id
        if watch.event == "kicked" or challenge.has_buttons is False or not isinstance(message_id, int):
            return None, None, None
        try:
            await _pause_before_press(watch.challenge_at)
            entity = await self._resolve_entity(client, phone=acquired_phone, identifier=chat_id)
            outcome = await self._press_callback_with_client(
                client, acquired_phone, entity=entity, message_id=message_id,
                chat_id=chat_id, bot_username=watch.bot_username,
            )
            return outcome.pressed_text, outcome.error, outcome.journal_error
        except Exception as exc:
            return None, error_text(exc), None

    async def _journal_pressed(
        self, phone: str, chat_id: int | None, bot_username: str | None, message_id: int,
        pressed_text: str,
    ) -> str | None:
        """One journal row per successful press (#2297): the pair's chain reads
        ``challenge`` → ``pressed`` → (a re-check's) ``clean``, and the row keeps the
        pressed label — the needle a later press of this chat matches by. A refused
        row comes back as the press's error — the press happened, and the record must
        say so (#2173)."""
        if self._db is None:
            return None
        try:
            await self._db.repos.join_log.record(
                phone=phone, chat_id=chat_id, event="pressed",
                bot_username=bot_username, message_id=message_id, text=pressed_text,
            )
        except Exception as exc:
            reason = error_text(exc)
            logger.warning("join_log write failed for the pressed event of %s: %s", phone, reason)
            return reason
        return None

    async def _clear_dialog_cache(self, phone: str) -> str | None:
        """Invalidate the account's dialog cache after a join. A cache that could not
        be cleared is logged and named, never raised over the join that happened
        (#2173): a database that refused the journal row refuses this write too."""
        try:
            await self._invalidate_dialog_cache(phone)
        except Exception as exc:
            reason = error_text(exc)
            logger.warning("dialog cache clear failed after the join of %s: %s", phone, reason)
            return reason
        return None
