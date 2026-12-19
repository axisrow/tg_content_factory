"""The per-dialog outcome of ``dialogs leave`` / ``dialogs delete`` (#2337).

A removal that did not happen is not one thing. A request the local gate held
back was never sent and has a deadline; Telegram's own flood wait has one too; a
chat the account is already out of, and an id that names nothing, are misses —
the account is not in the chat, which is the goal; a channel this account
created is not left on purpose (#2341). Each gets its own status and its own
line, so a caller never reads a deferral as a leave Telegram refused.

The vocabulary lives here and every surface reads it: the pool classifies the
exception once (``classify_removal_failure``), the CLI prints ``line`` in its
table, the queue handler stores ``as_queue_word`` and the agent tool lists the
same words.
"""
from __future__ import annotations

import math
from dataclasses import dataclass

from telethon.errors import ChannelInvalidError, ChannelPrivateError, RPCError, UserNotParticipantError
from telethon_floodgate import HandledFloodWaitError, TelegramRateLimitedError

from tg_agent.utils.errors import error_text

#: The removal went out: the dialog was left / deleted.
DONE = "done"
#: A channel this account created is not left (#2341): nothing was sent.
OWN_CHANNEL = "own_channel"
#: An id that names nothing the account can see.
NOT_FOUND = "not_found"
#: The account is not in the chat — it already left, or has no access to it.
NOT_A_MEMBER = "not_a_member"
#: A local guard held the request back before anything left; nothing was sent.
DEFERRED_BY_GATE = "deferred_by_gate"
#: Telegram answered a flood wait too long to wait out in place (#1176).
DEFERRED_BY_FLOOD = "deferred_by_flood"
#: Telegram itself refused the removal.
REFUSED = "refused"
#: An error none of the above names.
FAILED = "failed"

#: The outcomes that end the command with exit 1: the dialog is still there and
#: the caller has something to do about it — wait out the deadline, transfer
#: ownership, or read the reason. ``not_found`` and ``not_a_member`` do not: the
#: account is not in the chat, which is the goal.
UNFINISHED_STATUSES = frozenset({OWN_CHANNEL, DEFERRED_BY_GATE, DEFERRED_BY_FLOOD, REFUSED, FAILED})

#: The outcomes the summary line counts as failures. A deferral and an own
#: channel are reported on their own lines and keep the command at exit 1, but
#: nothing failed: nothing was sent for them.
FAILURE_STATUSES = frozenset({REFUSED, FAILED})

#: ``dialogs leave`` on a channel this account created: the reason, and what to
#: do instead. One wording for the table, the queue and the agent tool.
OWN_CHANNEL_REASON = "the account created this channel — transfer ownership or use dialogs delete"

_MISS_PREFIX = "Could not find the input entity for "


def retry_in_words(seconds: float) -> str:
    """``retry in 91 s`` for a deadline 90.7 s away.

    Rounded up, never down: a caller that retries at the stated second finds
    the window open. ``max(0, …)`` keeps a deadline that just passed readable.
    """
    return f"retry in {max(0, math.ceil(seconds))} s"


@dataclass(frozen=True)
class DialogRemoval:
    """What became of one dialog of a leave/delete list.

    ``ok`` is the boolean every caller that only counts has read all along
    (``results``): True only for a removal that went out.
    """

    ok: bool
    status: str
    reason: str | None = None

    @property
    def unfinished(self) -> bool:
        """The dialog is still there and the command does not end in success."""
        return self.status in UNFINISHED_STATUSES

    @property
    def failed(self) -> bool:
        """A real failure — what the summary line counts."""
        return self.status in FAILURE_STATUSES

    def line(self, verb: str) -> str:
        """The per-dialog word of the result table (``left`` / ``deleted``).

        A removal that went out is the verb alone. Everything else is its own
        word with its reason where it has one — never the bare ``failed`` of an
        outcome that says more.
        """
        if self.status == DONE:
            return verb
        if self.status == OWN_CHANNEL:
            return f"not {verb}: {self.reason}"
        if self.status in (DEFERRED_BY_GATE, DEFERRED_BY_FLOOD, NOT_FOUND, NOT_A_MEMBER):
            return self.reason or self.status
        return f"{self.status}: {self.reason}"

    def as_queue_word(self) -> str:
        """``<status>: <reason>`` — the value the queued command stores per dialog."""
        return f"{self.status}: {self.reason}" if self.reason else self.status


def classify_removal_failure(exc: BaseException) -> DialogRemoval:
    """Name what became of a removal whose step raised ``exc``.

    The order is the point. ``HandledFloodWaitError`` is its own type, outside
    the refusal family. ``TelegramRpcDeferredError`` is a
    ``TelegramRateLimitedError``: the guard refused the whole batch before
    anything left, and the deadline it carries is the whole answer; a plain
    ``TelegramRateLimitedError`` is the transport's own proactive refusal — the
    same deferral, by its category. Then the two misses Telegram answers for a
    chat the account is not in and for an id that names nothing; then a refusal
    Telegram itself gave; everything else is a failure.
    """
    if isinstance(exc, HandledFloodWaitError):
        wait = retry_in_words(exc.info.wait_seconds)
        return DialogRemoval(False, DEFERRED_BY_FLOOD, f"deferred by Telegram flood wait, {wait}")
    if isinstance(exc, TelegramRateLimitedError):
        reason = f"deferred by gate: {exc.category}, {retry_in_words(exc.retry_after_sec)}"
        return DialogRemoval(False, DEFERRED_BY_GATE, reason)
    if isinstance(exc, (UserNotParticipantError, ChannelPrivateError)):
        return DialogRemoval(False, NOT_A_MEMBER, "already not a member")
    if isinstance(exc, ChannelInvalidError) or (
        isinstance(exc, ValueError) and error_text(exc).startswith(_MISS_PREFIX)
    ):
        return DialogRemoval(False, NOT_FOUND, "not found")
    if isinstance(exc, RPCError):
        return DialogRemoval(False, REFUSED, error_text(exc))
    return DialogRemoval(False, FAILED, error_text(exc))


class RemovalOutcomes(dict[int, bool]):
    """The booleans of a leave/delete list, carrying each dialog's outcome.

    A ``dict[int, bool]`` — the contract every caller and every pool double
    answers — with the typed outcome of each dialog beside it. An outcome
    enters through :meth:`record` alone, which writes both, so the items are
    always ``outcome.ok`` and the two cannot disagree.
    """

    outcomes: dict[int, DialogRemoval]

    def __init__(self) -> None:
        super().__init__()
        self.outcomes = {}

    def record(self, cid: int, removal: DialogRemoval) -> None:
        self.outcomes[cid] = removal
        self[cid] = removal.ok


def outcomes_of(results: dict[int, bool]) -> dict[int, DialogRemoval]:
    """The outcome of each dialog of a leave/delete answer.

    The pool's own map carries them. A plain boolean map — an older pool, a
    double — is read as every caller read it before #2337: ``True`` is a removal
    that went out and ``False`` a failure.
    """
    own = getattr(results, "outcomes", None)
    if isinstance(own, dict):
        return dict(own)
    return {
        cid: DialogRemoval(True, DONE) if ok else DialogRemoval(False, FAILED, "failed")
        for cid, ok in results.items()
    }
