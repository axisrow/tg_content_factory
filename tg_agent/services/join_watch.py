"""What follows a join (#2154): the anti-bot watch window, the account's standing in the
chat, and the journal rows both leave behind.

Every join path — ``dialogs join``, the queued ``dialogs.join``, the agent tool —
subscribes before the join request leaves and collects the window after Telegram's
answer (#2187, #2188): ``join_dialog`` enters :func:`pre_join_watch` around the request,
and :func:`evaluate_join_watch` turns the arrivals and the account's standing into the
journal rows. The worker sweeps the join requests still waiting for an admin
(:func:`sweep_pending_requests`) and the collection queue asks the standing alone when
it finds one approved; a chat whose request waits is gated before a pass.
``dialogs join-status --refresh`` re-checks the chats an account is in. The journal is
the alert — nothing is pushed anywhere.
"""

from __future__ import annotations

import asyncio
import inspect
import logging
import time
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Literal

from tg_agent.database.repositories.join_log import MEMBER_EVENTS, JoinLogRepository
from tg_agent.parsers import bare_channel_id, marked_channel_id, normalize_identifier
from tg_agent.services.telegram_actions import (
    LEFT,
    MEMBER,
    RESTRICTED,
    Standing,
    TelegramActionClientUnavailableError,
    TelegramActionService,
)
from tg_agent.telegram import incoming_wait
from tg_agent.telegram.incoming_wait import NormalizedIncoming
from tg_agent.telegram.utils import is_channel_peer_id, marked_peer_id
from tg_agent.utils.errors import error_text
from tg_agent.utils.sanitize import sanitize_user_content

logger = logging.getLogger(__name__)

#: How long ``dialogs join`` listens to the chat after the join (owner decision: 50 s).
#: The ``clean`` rows of the journal, with their ``watched_sec``, say whether less would do.
DEFAULT_WATCH_SEC = 50.0

#: How long the subscription opened before the join request allows the request itself to
#: take (#2188): the owner's relay window is a backstop, the caller's exit ends it first.
_JOIN_HEADROOM_SEC = 30.0

#: How much of a challenge's text the journal keeps.
_CHALLENGE_TEXT = 200

_OLD_OWNER = (
    "the session owner predates the watch fields and cannot tell a bot's message from any "
    "other (restart it once: tg-agent restart)"
)

#: The verdict's tail for a basic group: ``channels.getParticipant`` serves channels and
#: supergroups alone, so its standing is neither asked nor missed.
_NO_STANDING = "standing not asked: a basic group has none"


def is_challenge(item: NormalizedIncoming) -> bool:
    """Whether one arrival is a candidate for the join challenge.

    A challenge is a bot's message that is addressed to this account — Telegram's
    ``mentioned`` flag, true for a name or @username mention as the receiving account
    sees it — or that carries inline buttons. Not every bot's message is one: a chat
    can hold bots of its own (levels, XP) that speak to nobody in particular.
    """
    return bool(item.is_bot and (item.has_buttons or item.mentioned))


def challenge_in(arrivals: list[tuple[datetime, NormalizedIncoming]]) -> tuple[datetime, NormalizedIncoming] | None:
    """Prefer the first bot mention, falling back to the first inline keyboard (#2495)."""
    fallback = None
    for at, item in arrivals:
        if not is_challenge(item):
            continue
        if item.mentioned:
            return at, item
        if fallback is None:
            fallback = at, item
    return fallback


def _ends_at_challenge(chat_id: int | None) -> Callable[[NormalizedIncoming], bool]:
    """Only an addressed challenge is decisive. A keyboard alone may be a greeting."""
    return lambda item: item.chat_id == chat_id and is_challenge(item) and bool(item.mentioned)


@dataclass(frozen=True)
class JoinWatch:
    """What followed a join: the window's verdict and the account's standing in the chat.

    ``event`` is the journal's word for the pair now — ``challenge``, ``restricted``,
    ``kicked`` or ``clean`` — or ``None`` when nothing could be said. ``line`` is the
    verdict a caller prints last; ``problems`` say why the check is not complete: the
    journal keeps no row of it, or not the whole of it.
    """

    joined: datetime
    watched_sec: float
    membership: Standing | None
    challenge: NormalizedIncoming | None = None
    challenge_at: datetime | None = None
    status_error: str | None = None
    blind: bool = False
    #: The verdict rows the database refused (#2173): learned, but not on record.
    journal_errors: tuple[str, ...] = ()

    @property
    def bot_username(self) -> str | None:
        return self.challenge.sender_name if self.challenge is not None else None

    @property
    def delay_sec(self) -> float | None:
        if self.challenge_at is None:
            return None
        # A challenge that arrived while the request was still in flight (#2188) is
        # counted from the answer: zero, never a negative "before the join".
        return max((self.challenge_at - self.joined).total_seconds(), 0.0)

    @property
    def event(self) -> str | None:
        if self.membership == LEFT:
            return "kicked"
        if self.membership == RESTRICTED:
            return "restricted"
        if self.challenge is not None:
            return "challenge"
        # A window that ran and could see bots, over a standing that was asked and says
        # member: no challenge came. Without a window the member needs no row — ``joined``
        # was just written; without the answer (not asked, or not answered) ``clean`` would
        # vouch for a membership nothing verified.
        return "clean" if self.watched_sec > 0 and not self.blind and self.membership == MEMBER else None

    @property
    def problems(self) -> tuple[str, ...]:
        problems: list[str] = []
        if self.blind:
            problems.append(_OLD_OWNER)
        if self.status_error is not None:
            problems.append(f"the account's standing in the chat was not checked: {self.status_error}")
        if self.membership == LEFT:
            problems.append("the account is already out of the chat — kicked or banned right after the join")
        return (*problems, *self.journal_errors)

    @property
    def exit_code(self) -> int:
        return 1 if self.problems else 0

    @property
    def line(self) -> str:
        if self.membership == LEFT:
            return "kicked — the account is already out of the chat"
        if self.membership == RESTRICTED:
            if self.challenge is None:
                return "restricted — the chat limits this account"
            return f"restricted — {self._challenge()} needs a human check"
        if self.challenge is not None:
            head = f"{self._challenge()} — needs a human check"
        elif self.blind:
            head = "unknown — the session owner predates the watch fields"
        elif self.watched_sec > 0:
            head = f"clean — no challenge in {self.watched_sec:g} s"
        else:
            head = "unknown"
        if self.membership == MEMBER:
            standing = "member"
        elif self.status_error is not None:
            standing = f"standing not checked: {self.status_error}"
        else:
            standing = _NO_STANDING
        return f"{head}; {standing}"

    def _challenge(self) -> str:
        """The challenge in a line: its bot and the seconds it took to arrive."""
        return f"challenge from {self.bot_username} after {self.delay_sec:g} s"


async def watch_join(
    pool: Any,
    repo: JoinLogRepository,
    *,
    phone: str,
    chat_id: int,
    joined: datetime,
    watch_sec: float = DEFAULT_WATCH_SEC,
) -> JoinWatch:
    """Listen to ``chat_id`` for ``watch_sec`` after a join — or until the chat's first
    bot mention — then ask for the account's standing there, and journal both.
    ``watch_sec=0`` asks the standing alone.

    A relay that fails under the window raises; nothing is journaled then. A basic
    group has no standing to ask — ``channels.getParticipant`` serves channels and
    supergroups alone — so there the window's verdict is the whole of it.

    The journal: a challenge is its own row with the bot and the seconds it took; so
    are a restriction and an account already out of the chat. ``clean`` is a member
    with no challenge, vouched for by the standing: the window's length on its row is
    what the owner calibrates the default on. A standing that was not answered
    journals no ``clean`` — the pair stays ``joined`` until a check vouches for it. A
    row the database refused comes back in ``problems`` (#2173): a verdict that is
    not on record does not pass for one. A window of a session owner too old for
    the watch fields is journaled as nothing: it is not a clean one.
    """
    arrivals: list[tuple[datetime, NormalizedIncoming]] = []
    watched = 0.0
    if watch_sec > 0:
        arrivals, watched = await _listen(pool, phone=phone, chat_id=chat_id, seconds=watch_sec)
    return await evaluate_join_watch(
        pool, repo, phone=phone, chat_id=chat_id, joined=joined, arrivals=arrivals, watched=watched,
    )


async def evaluate_join_watch(
    pool: Any,
    repo: JoinLogRepository,
    *,
    phone: str,
    chat_id: int,
    joined: datetime,
    arrivals: list[tuple[datetime, NormalizedIncoming]],
    watched: float,
) -> JoinWatch:
    """The tail every join watch shares (#2187): the challenge among the arrivals, the
    account's standing in the chat, and both on the journal. Fed by :func:`watch_join`'s
    own window and by :class:`PreJoinWindow` — the subscription ``join_dialog`` opens
    before the request leaves (#2188) — alike.

    The journal and the verdict keep their rules: a challenge is its own row with the
    bot and the seconds it took (never a negative one — a challenge that arrived while
    the request was still in flight is counted from the answer, #2188); so are a
    restriction and an account already out of the chat. ``clean`` is a member with no
    challenge, vouched for by the standing, over a window that could see bots. A
    standing that was not answered journals no ``clean`` — the pair stays ``joined``
    until a check vouches for it. A row the database refused comes back in
    ``problems`` (#2173): a verdict that is not on record does not pass for one. A
    window of a session owner too old for the watch fields is journaled as nothing:
    it is not a clean one.
    """
    blind = any(item.blind for _, item in arrivals)
    challenge_at = challenge = None
    refused: tuple[str, ...] = ()
    if found := challenge_in(arrivals):
        challenge_at, challenge = found
        refused = _refusal("challenge", await _journal(
            repo, phone=phone, chat_id=chat_id, event="challenge", at=challenge_at,
            bot_username=challenge.sender_name,
            delay_sec=max((challenge_at - joined).total_seconds(), 0.0),
            message_id=challenge.message_id,
            text=sanitize_user_content(challenge.text, max_length=_CHALLENGE_TEXT, preserve_emoji=True),
        ))
    if is_channel_peer_id(chat_id):
        membership, status_error = await _standing(pool, phone=phone, chat_id=chat_id)
    else:
        membership, status_error = None, None  # a basic group: nothing to ask, nothing missed
    # The pair's status is its latest row: a restriction keeps the challenge's bot,
    # delay and message, so `dialogs join-status` still names what needs the human
    # check and a press by hand of it is known for the challenge's own (#2297).
    refused += await _journal_standing(
        repo, phone=phone, chat_id=chat_id, membership=membership,
        clean=challenge is None and watched > 0 and not blind and membership == MEMBER,
        bot_username=challenge.sender_name if challenge else None,
        delay_sec=max((challenge_at - joined).total_seconds(), 0.0) if challenge_at else None,
        message_id=challenge.message_id if challenge else None,
        watched_sec=watched or None,
    )
    return JoinWatch(
        joined=joined, watched_sec=watched, membership=membership, challenge=challenge,
        challenge_at=challenge_at, status_error=status_error, blind=blind, journal_errors=refused,
    )


class PreJoinWindow:
    """The arrivals of a watch whose subscription opened before the join RPC (#2188).

    The subscription is up while the request is still in flight, so a challenge that
    lands in the same second as Telegram's answer is already in the queue — the race a
    subscription opened after the answer lost every time (#2188). Every chat is
    subscribed: a join by an invite link names its chat only in the answer, and a
    public one could subscribe targeted only after the resolve — one uniform
    subscription serves both, and :meth:`collect` keeps the joined chat's arrivals
    alone. The window ends at the joined chat's first bot mention or at
    ``joined + watch_sec``. Arrivals between subscription and the answer count too.
    """

    def __init__(self, queue: asyncio.Queue, *, watch_sec: float):
        self._queue = queue
        self._watch_sec = watch_sec

    async def collect(
        self, *, joined: datetime, chat_id: int
    ) -> tuple[list[tuple[datetime, NormalizedIncoming]], float]:
        """Drain the queue until the window's end — the joined chat's first bot mention,
        or its time — and how long it ran, over the joined chat's arrivals alone.
        Raises ``WaitWindowClosedError`` when the owner stopped listening first: the
        window did not run, and the caller says so — never a verdict over a window
        nobody listened to."""
        remaining = (joined + timedelta(seconds=self._watch_sec) - datetime.now(timezone.utc)).total_seconds()
        arrivals = await incoming_wait.collect_window(
            self._queue, seconds=max(remaining, 0.001), stop=_ends_at_challenge(chat_id)
        )
        watched = max((datetime.now(timezone.utc) - joined).total_seconds(), 0.0)
        return [(at, item) for at, item in arrivals if item.chat_id == chat_id], watched


@asynccontextmanager
async def pre_join_watch(
    pool: Any, *, phone: str, watch_sec: float
) -> AsyncIterator[PreJoinWindow]:
    """The watch's subscription, entered around the join RPC itself (#2188): open, send
    the request, collect after the answer. The owner's relay window covers the
    request's own headroom on top of the watch; the caller's exit ends it with a
    ``wait.stop`` — the window is the backstop. A request that outlasted the headroom
    finds that window over: :meth:`PreJoinWindow.collect` raises then, and no verdict
    is journaled. An owner that predates the watch fields is told so by the records it
    pushes, never read as a clean window."""
    async with incoming_wait.chat_events(
        pool, phone=phone, chat_id=None,
        first_wait_sec=_JOIN_HEADROOM_SEC + watch_sec, settle_sec=watch_sec, watch_fields=True,
        tell_when_closed=True,
    ) as queue:
        yield PreJoinWindow(queue, watch_sec=watch_sec)


async def follow_join_request(
    pool: Any, repo: JoinLogRepository, *, channel_id: int
) -> Literal["none", "waiting", "joined"]:
    """What the collection queue asks before a pass over a channel (#2154): does a join
    request of this chat still wait for an admin?

    ``none`` — no pair of the chat waits; read on. ``waiting`` — the requester is not
    a member yet, and the pass waits with it. ``joined`` — an admin approved it since:
    ``joined`` is journaled — naming the request it completes, so the limit does not
    count it again — with the standing the same request answered, and the requester
    is remembered as an account that can read the chat
    (``remember_channel_phone``). The pick follows a remembered account for a chat
    without a @username; a chat with one is readable by any account and its pick is
    not pinned (#2003). A row the database refused is logged (there is no caller to
    tell in the queue): the next pass then finds the request again and writes the row
    anew. Raises whatever stopped the standing check.
    """
    request = await repo.latest_request(marked_channel_id(channel_id))
    if request is None:
        return "none"
    phone, chat_id = request["phone"], request["chat_id"]
    if phone not in getattr(pool, "clients", {}):
        raise TelegramActionClientUnavailableError(f"account {phone} is not connected")
    membership = await TelegramActionService(pool).chat_membership(phone=phone, chat_id=chat_id)
    if membership == LEFT:
        return "waiting"
    await _journal(
        repo, phone=phone, chat_id=chat_id, target=request.get("target"),
        event="joined", at=datetime.now(timezone.utc), approves_request=request["id"],
    )
    await _remember_reader(pool, channel_id, phone)
    # No window here: the approval is noticed minutes after it happened, and the
    # challenge — if any — came and went with it. Only the standing is journaled.
    await _journal_standing(repo, phone=phone, chat_id=chat_id, membership=membership)
    return "joined"


def _invite_hash(target: Any) -> str | None:
    """The invite hash a journal row's ``target`` carries, or ``None``: a request by an
    invite link names no chat, and the link is the only way to its chat (#2165)."""
    if not isinstance(target, str):
        return None
    value, kind = normalize_identifier(target.strip())
    return value if kind == "invite" else None


async def follow_invite_request(pool: Any, repo: JoinLogRepository, *, row: dict) -> str | None:
    """What a join request sent through an invite link says now (#2165): the row names
    no chat — the link it was asked by is the only way to its chat — so
    ``messages.checkChatInvite`` asks the link read-only, and the chat it names is
    confirmed by the standing before anything is journaled.

    ``joined`` — naming the request it completes, so the limit does not count it again
    — is what the account's being a member vouches for, never the link's answer alone
    (Telegram may name the chat to an account whose request is still pending): a
    standing that says out journals nothing, and the pair waits as before. The
    requester is remembered as an account that can read the chat, and the standing's
    own rows follow — a mute the anti-bot left is said by them, as an approval the
    queue journals is. The approval row names the request (``approves_request``), so
    the pair the request held alone — a request by an invite link has no chat to
    group into — stops reading as a wait: :meth:`latest_per_chat` leaves a settled
    request out. A link that refuses raises, for the caller to report; a chat the
    link names that ``getParticipant`` does not serve (a basic group) is left alone.

    Returns ``None`` when the pair was settled or still waits — nothing for the caller
    to report — else the reason the sweep's problems or the refresh's unchecked list
    names: what Telegram refused, or a row the database refused (#2173)."""
    phone = row["phone"]
    invite = _invite_hash(row.get("target"))
    if invite is None:
        return None  # nothing on the row names a chat: nothing to ask
    if phone not in getattr(pool, "clients", {}):
        return f"account {phone} is not connected — chat {row['target']} not checked"
    service = TelegramActionService(pool)
    answer = await service.check_chat_invite(phone=phone, invite_hash=invite)
    chat = getattr(answer, "chat", None)
    try:
        marked = marked_peer_id(chat) if chat is not None else None
    except Exception:
        marked = None
    if marked is None or not is_channel_peer_id(marked):
        return None  # the request still waits — or the chat has no standing to ask
    membership = await service.chat_membership(phone=phone, chat_id=marked)
    if membership == LEFT:
        return None
    # No window here, as with an approval the queue noticed: the challenge — if any —
    # came and went while the request waited. Only the standing is journaled.
    refused = _refusal("joined", await _journal(
        repo, phone=phone, chat_id=marked, target=row.get("target"), event="joined",
        at=datetime.now(timezone.utc), approves_request=row["id"],
    ))
    await _remember_reader(pool, bare_channel_id(marked), phone)
    refused += await _journal_standing(repo, phone=phone, chat_id=marked, membership=membership)
    return "; ".join(refused) or None


async def sweep_pending_requests(pool: Any, repo: JoinLogRepository) -> list[str]:
    """One pass over every join request still waiting for an admin (#2187). The
    collection queue asks :func:`follow_join_request` only inside a pass over the chat;
    the worker process runs this sweep with or without one, so an approval that lands
    between passes is journaled the same way — ``joined`` naming the request, the
    standing it answered, the requester remembered as an account that can read the
    chat. A request by an invite link names no chat: :func:`follow_invite_request`
    asks the link it was asked by. Returns what could not be checked and why; a
    failure of one chat never stops the others."""
    problems: list[str] = []
    for row in await repo.latest_per_chat(limit=50, events=("requested",)):
        chat_id = row["chat_id"]
        if not is_channel_peer_id(chat_id):
            if chat_id is None:
                # A request by an invite link: the link it was asked by is its chat's
                # only name (#2165). Nothing it says or refuses is a verdict on the
                # request — a settled pair is, a wait and a refusal are said.
                try:
                    problem = await follow_invite_request(pool, repo, row=row)
                except Exception as exc:
                    problems.append(f"chat {row['target']}: {error_text(exc)}")
                else:
                    if problem is not None:
                        problems.append(problem)
            continue
        if row["phone"] not in getattr(pool, "clients", {}):
            problems.append(f"account {row['phone']} is not connected — chat {chat_id} not checked")
            continue
        try:
            await follow_join_request(pool, repo, channel_id=bare_channel_id(chat_id))
        except Exception as exc:
            problems.append(f"chat {chat_id}: {error_text(exc)}")
    return problems


async def refresh_join_status(
    pool: Any, repo: JoinLogRepository, *, phone: str | None = None, limit: int = 200
) -> list[tuple[dict, str]]:
    """Re-check the pairs the accounts are in or asked to join (#2154) and journal what
    changed: one ``channels.getParticipant`` per pair. Returns the pairs the refresh did
    not settle with the reason — not checked, or checked but with the row the database
    refused (#2173); their rows stay as they were.

    A pair whose standing differs from its status gets its rows: a member is ``clean``
    — a restriction the admin lifted is on record then — a restricted account
    ``restricted`` (under a pending challenge, with its bot and delay), an account
    that is out ``kicked``. A pair in ``challenge`` whose account is still a member
    keeps it: the human check is not ours to confirm. A request still waiting is
    left to the queue; one the queue never looked at — another account of the chat
    is a member — is journaled as the queue would have, ``joined`` with the request
    it completes and the requester remembered. A request by an invite link is asked
    through the link itself (:func:`follow_invite_request`, #2165). A row that names
    no chat and no link, and a basic group, are left alone: the first has nothing
    that could update it, the second no standing to ask.
    """
    unchecked: list[tuple[dict, str]] = []
    for row in await repo.latest_per_chat(phone=phone, limit=limit, events=(*MEMBER_EVENTS, "requested")):
        phone_of, chat_id = row["phone"], row["chat_id"]
        if not is_channel_peer_id(chat_id):
            if chat_id is None:
                try:
                    problem = await follow_invite_request(pool, repo, row=row)
                except Exception as exc:
                    unchecked.append((row, error_text(exc)))
                else:
                    if problem is not None:
                        unchecked.append((row, problem))
            continue
        if phone_of not in getattr(pool, "clients", {}):
            unchecked.append((row, "account not connected"))
            continue
        membership, error = await _standing(pool, phone=phone_of, chat_id=chat_id)
        if membership is None:
            unchecked.append((row, error or "standing not checked"))
            continue
        problem = await _journal_refreshed(repo, pool, row, membership)
        if problem is not None:
            unchecked.append((row, problem))
    return unchecked


async def _journal_refreshed(repo: JoinLogRepository, pool: Any, row: dict, membership: Standing) -> str | None:
    """The rows a re-check adds to one pair, or the problem of a row the database refused
    (#2173).

    An approved request gets what the queue writes: the row names the request it
    completes and carries what the join was asked by, and the requester is remembered
    as an account that can read the chat. A mute under a pending challenge keeps the
    bot, the delay and the challenge's message on its own row — and so does one under
    a pressed challenge (#2297): the press's row keeps the bot and the message, so the
    table keeps naming the check and a press by hand is still known for the challenge's.
    """
    phone_of, chat_id = row["phone"], row["chat_id"]
    requested = row["event"] == "requested"
    for event in _refreshed_events(row["event"], membership):
        challenge = {
            "bot_username": row["bot_username"], "delay_sec": row["delay_sec"], "message_id": row["message_id"],
        }
        refused = await _journal(
            repo, phone=phone_of, chat_id=chat_id, event=event,
            **(challenge if row["event"] in ("challenge", "pressed") else {}),
            **({"approves_request": row["id"], "target": row["target"]} if requested else {}),
        )
        if refused:
            return _refusal(event, refused)[0]
        if requested:
            await _remember_reader(pool, bare_channel_id(chat_id), phone_of)
    return None


async def _remember_reader(pool: Any, channel_id: int, phone: str) -> None:
    """Remember the account as one that can read the chat (``remember_channel_phone``):
    the pick follows it for a chat without a @username."""
    remember = getattr(pool, "remember_channel_phone", None)
    if callable(remember):
        result = remember(channel_id, phone)
        if inspect.isawaitable(result):
            await result


async def _journal_standing(
    repo: JoinLogRepository, *, phone: str, chat_id: int, membership: Standing | None, clean: bool = False,
    **carried: Any,
) -> tuple[str, ...]:
    """The row a standing adds to a pair: ``kicked`` for an account that is out,
    ``restricted`` for one the chat limits, ``clean`` for a window that saw no challenge
    (``clean``) — nothing for a member without a window (its ``joined`` row was just
    written), nor under a challenge that already said what needs the human check.
    ``carried`` is the challenge's bot, delay and message, and the window's length: a
    status row under a challenge names the challenge's message, so a press by hand of
    it is known for the challenge's own (#2297). Returns what there is to say of a row
    the database refused.
    """
    if membership == LEFT:
        event = "kicked"
    elif membership == RESTRICTED:
        event = "restricted"
    elif clean:
        event = "clean"
    else:
        return ()
    return _refusal(event, await _journal(repo, phone=phone, chat_id=chat_id, event=event, **carried))


def _refusal(event: str, reason: str | None) -> tuple[str, ...]:
    """What a refused journal row leaves the caller to know (#2173): the verdict was
    learned, but it is not on record."""
    if reason is None:
        return ()
    return (
        f"the `{event}` row of the join journal was not written: {reason} — "
        "`dialogs join-status` will not show it",
    )


def _refreshed_events(status: str, membership: Standing) -> tuple[str, ...]:
    """The rows a re-check adds to a pair in ``status`` found ``membership``; ``()`` when
    nothing changed. ``status`` is one of :data:`~tg_agent.database.repositories.join_log.MEMBER_EVENTS`,
    or ``requested``.

    A member found again — never checked, or muted the last time — is ``clean``: a
    lifted restriction reaches the journal (criterion 5 of #2154), and the pair stops
    asking for a human check it no longer needs. A pair in ``challenge`` keeps it.
    A pair whose challenge button was pressed — by the join's automatic press, or by
    ``dialogs press`` (#2297) — is re-checked the same way: the press claims the check
    was passed, and the standing vouches.
    """
    if status == "requested":
        # A request the queue never looked at (another account of the chat is a member):
        # its approval is on record here. One still waiting is left to the queue.
        if membership == MEMBER:
            return ("joined",)
        return ("joined", "restricted") if membership == RESTRICTED else ()
    if membership == LEFT:
        return ("kicked",)
    if membership == RESTRICTED:
        return () if status == "restricted" else ("restricted",)
    return ("clean",) if status in ("joined", "restricted", "pressed") else ()


async def _listen(
    pool: Any, *, phone: str, chat_id: int, seconds: float
) -> tuple[list[tuple[datetime, NormalizedIncoming]], float]:
    """The chat's arrivals of a ``seconds`` window and how long it lasted.

    The settle tail is the window itself. The owner re-arms its hold to
    ``settle_sec + grace`` at every pushed match (#1981): with no tail, an owner that
    woke on a re-arm would close the window seconds after the chat's first message and
    a challenge that follows would never be pushed — read as a clean window.
    """
    async with incoming_wait.chat_events(
        pool, phone=phone, chat_id=chat_id, first_wait_sec=seconds, settle_sec=seconds, watch_fields=True
    ) as queue:
        started = time.monotonic()
        arrivals = await incoming_wait.collect_window(queue, seconds=seconds, stop=_ends_at_challenge(chat_id))
        return arrivals, time.monotonic() - started


async def _standing(pool: Any, *, phone: str, chat_id: int) -> tuple[Standing | None, str | None]:
    """The account's standing in the chat, or ``None`` and the reason it was not asked."""
    try:
        return await TelegramActionService(pool).chat_membership(phone=phone, chat_id=chat_id), None
    except Exception as exc:
        return None, error_text(exc)


async def _journal(repo: JoinLogRepository, **fields: Any) -> str | None:
    """One journal row. A row that cannot be written never passes as written (#2173): the
    reason comes back to the caller, and the log keeps one line of it — no traceback,
    as with the join's own row."""
    try:
        await repo.record(**fields)
    except Exception as exc:
        reason = error_text(exc)
        logger.warning(
            "join_log write failed for the %s event of %s: %s", fields.get("event"), fields.get("phone"), reason
        )
        return reason
    return None
