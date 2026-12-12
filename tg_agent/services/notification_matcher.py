from __future__ import annotations

import asyncio
import logging
import re
from dataclasses import dataclass, field
from typing import Protocol

import regex

from tg_agent.models import Channel, Message, SearchQuery, exclusion_matches
from tg_agent.parsers import bare_channel_id
from tg_agent.telegram.notifier import Notifier
from tg_agent.utils.search_query_chat_filter import chat_filter_matches_message

logger = logging.getLogger(__name__)

# User-supplied notification regexes run against third-party channel text (up to
# ~4096 chars) on the worker's event loop. A pathological pattern like ``(a+)+$``
# would backtrack exponentially inside a synchronous C call and freeze the loop —
# heartbeat, collection queue and snapshots all stall, and an asyncio timeout
# can't help because the loop itself is blocked (#1240). The `regex` engine
# enforces this wall-clock ceiling *inside* its matching loop, aborting a runaway
# pattern with a plain ``TimeoutError`` instead. Kept small so a hostile pattern
# can't stall a whole backlog pass (the 24h backlog is re-presented every pass and
# dry-run scans the full window), yet comfortably above the worst-case wall time
# of a legitimate match.
_REGEX_TIMEOUT_SECONDS = 0.25


class NotifiedStore(Protocol):
    """Persistence port for notification dedup (decouples delivery from the
    collection cursor — audit #838/1)."""

    async def filter_unnotified(
        self, query_id: int, channel_id: int, message_ids: list[int]
    ) -> set[int]: ...

    async def record(self, query_id: int, channel_id: int, message_ids: list[int]) -> None: ...

    async def confirm(self, query_id: int, channel_id: int, message_ids: list[int]) -> None: ...

    async def unrecord(self, query_id: int, channel_id: int, message_ids: list[int]) -> None: ...


def message_matches_query(sq: SearchQuery, msg: Message, channels: list[Channel] | None = None) -> bool:
    """True if *msg* matches notification query *sq*.

    Shared by the live matcher and the dry-run preview so both use the exact same
    semantics (regex via a timeout-guarded ``regex.search``, plain via substring,
    exclusions via ``exclusion_matches`` — the rule the saved-query search applies
    in SQL too, #2047) instead of diverging (audit #838/3 keys off this predicate).
    """
    if not msg.text:
        return False
    if not chat_filter_matches_message(sq.chat_filter, msg, channels=channels or []):
        return False
    if sq.max_length is not None and len(msg.text) >= sq.max_length:
        return False
    if exclusion_matches(msg.text, sq.exclude_patterns_list):
        return False
    if sq.is_regex:
        try:
            return bool(regex.search(sq.query, msg.text, regex.IGNORECASE, timeout=_REGEX_TIMEOUT_SECONDS))
        except TimeoutError:
            # Catastrophic backtracking (or just a very heavy pattern) — bail out
            # without matching so the loop keeps ticking. Logged because a repeated
            # timeout signals either a malicious pattern or one worth rewriting.
            logger.warning(
                "Notification regex timed out after %.3gs (possible ReDoS); query id=%s pattern=%r",
                _REGEX_TIMEOUT_SECONDS,
                sq.id,
                sq.query,
            )
            return False
        except regex.error:
            return False
    if sq.is_fts:
        return _fts_query_matches(sq.query, msg.text)
    return sq.query.lower() in msg.text.lower()


def dry_run_matches(
    messages: list[Message], sq: SearchQuery, channels: list[Channel] | None = None
) -> tuple[list[Message], int]:
    """Preview matches for *sq* using the production predicate (not FTS).

    Returns (matched_messages, count) so the dry-run preview agrees with what the
    live NotificationMatcher would actually fire on (audit #838/3).
    """
    matched = [m for m in messages if message_matches_query(sq, m, channels)]
    return matched, len(matched)


async def dry_run_counts(db, queries: list[SearchQuery], since: str | None) -> dict[int | None, int]:
    """Exact dry-run match counts per query over the whole window collected since *since*.

    Single shared engine for the CLI, web and agent dry-run surfaces (CLI/Web/agent parity):
    pages through ALL messages in the window via iter_messages_collected_since and counts via
    the production predicate, so the preview is uncapped and uses the same regex/substring
    semantics the live NotificationMatcher would (#838/3 + its 5000-cap review). Returns
    {sq.id: total}; an empty/absent window yields 0 for every query.
    """
    totals: dict[int | None, int] = {sq.id: 0 for sq in queries}
    if not since or not queries:
        return totals
    channels = await db.get_channels()
    async for page in db.repos.messages.iter_messages_collected_since(since):
        for sq in queries:
            for m in page:
                if message_matches_query(sq, m, channels):
                    totals[sq.id] += 1
    return totals


@dataclass
class _QueryMatch:
    name: str
    messages: list[Message] = field(default_factory=list)


class NotificationMatcher:
    """Match messages against notification queries and send batched notifications."""

    def __init__(
        self,
        notifier: Notifier,
        *,
        channels: list[Channel] | None = None,
        notified_store: NotifiedStore | None = None,
    ):
        self._notifier = notifier
        self._channels = channels or []
        self._notified_store = notified_store

    async def match_and_notify(
        self,
        messages: list[Message],
        queries: list[SearchQuery],
    ) -> dict[int, int]:
        """Match messages against queries and notify. Returns {sq_id: notified_count}.

        Only matches not already recorded in the dedup store fire. The ledger
        rows are written before the send (#2199): a delivery whose ledger write
        failed used to leave no row behind, and the next pass's rescan delivered
        the same alert again. A send that is refused or raises releases the
        reservation, so the matches stay eligible for retry on the next pass
        (the collector re-presents recent messages via a backlog scan); a failed
        reservation sends nothing and raises — the caller logs it.
        """
        if not messages or not queries:
            return {}

        matched: dict[int, _QueryMatch] = {}
        for msg in messages:
            if not msg.text:
                continue
            for sq in queries:
                if sq.id is None:
                    continue
                if not message_matches_query(sq, msg, self._channels):
                    continue
                qm = matched.get(sq.id)
                if qm is None:
                    matched[sq.id] = _QueryMatch(name=sq.name or sq.query, messages=[msg])
                else:
                    qm.messages.append(msg)

        result: dict[int, int] = {}
        for sq_id, qm in matched.items():
            fresh = await self._filter_fresh(sq_id, qm.messages)
            if not fresh:
                continue
            count = len(fresh)
            first = fresh[0]
            preview = (first.text or "")[:200]
            link = _make_message_link(first)
            if count == 1:
                text = f"Query '{qm.name}' matched in channel:\n{preview}\n{link}"
            else:
                text = f"Query '{qm.name}' matched {count} times. First:\n{preview}\n{link}"

            reserved = await self._reserve(sq_id, fresh)
            try:
                sent = await self._notifier.notify(text)
            except asyncio.CancelledError:
                # The send may already be on its way to Telegram (#1239's window):
                # release the reservation so the alert is not silenced forever,
                # say so loudly, and let the cancellation through.
                await self._release(sq_id, reserved)
                logger.error(
                    "Notification send cancelled for query id=%s (%d matches): delivery unconfirmed, "
                    "the reservation was released and the pass repeats it",
                    sq_id,
                    count,
                )
                raise
            except Exception:
                await self._release(sq_id, reserved)
                raise
            if sent:
                await self._confirm(sq_id, reserved)
                result[sq_id] = count
            else:
                await self._release(sq_id, reserved)
                logger.warning(
                    "Notification send failed for query id=%s (%d matches); will retry next pass",
                    sq_id,
                    count,
                )

        return result

    async def _confirm(self: "NotificationMatcher", sq_id: int, written: list[tuple[int, list[int]]]) -> None:
        """Stamp the delivered send's reservation confirmed (#2209 2b).

        The stamp is what keeps the row out of worker-start release: an unstamped
        row reads as a hard kill at the reserve/send junction, and the next start
        redelivers its alert — the duplicate risk the owner accepted. A stamp the
        database refuses never turns a delivered send into a failure; it is
        logged loudly and the row rides that same accepted risk.
        """
        if self._notified_store is None:
            return
        for channel_id, ids in written:
            try:
                await self._notified_store.confirm(sq_id, channel_id, ids)
            except Exception:
                logger.error(
                    "Notification ledger confirm failed for query id=%s channel %s (%d matches): "
                    "the delivery stands, but the row reads unconfirmed and worker-start "
                    "release will redeliver it",
                    sq_id,
                    channel_id,
                    len(ids),
                    exc_info=True,
                )

    async def _reserve(self: "NotificationMatcher", sq_id: int, messages: list[Message]) -> list[tuple[int, list[int]]]:
        """Write the ledger rows before the send (#2199).

        Returns the (channel_id, message_ids) groups written. A write that
        fails releases every registered group — nothing was sent, and a
        reservation left behind would silence those alerts — and re-raises.

        A group is registered for that release before its write is awaited
        (#2218): a cancellation that lands after the ledger committed but
        before the write answered used to release zero groups, and the
        committed row silenced an alert that never went out; a write that
        fails may have committed part of its group for the same reason (the
        connection is autocommit). A registered group that committed nothing
        is released too — its removal matches no row.
        """
        if self._notified_store is None:
            return []
        by_channel: dict[int, list[int]] = {}
        for m in messages:
            by_channel.setdefault(m.channel_id, []).append(m.message_id)
        reserved: list[tuple[int, list[int]]] = []
        try:
            for channel_id, ids in by_channel.items():
                # Registered first: the write may commit without ever answering.
                reserved.append((channel_id, ids))
                await self._notified_store.record(sq_id, channel_id, ids)
        except asyncio.CancelledError:
            await self._release(sq_id, reserved)
            logger.error(
                "Notification ledger reservation cancelled for query id=%s: %d group(s) released, "
                "nothing was sent",
                sq_id,
                len(reserved),
            )
            raise
        except Exception:
            await self._release(sq_id, reserved)
            raise
        return reserved

    async def _release(self: "NotificationMatcher", sq_id: int, reserved: list[tuple[int, list[int]]]) -> None:
        """Remove reservation rows whose send did not happen or was refused —
        the matches stay eligible for the retry (#2025, #2199).

        A row that cannot be removed is logged loudly: left in, it silences
        the alert's retry. Never raises over the outcome it describes.
        """
        if self._notified_store is None:
            return
        for channel_id, ids in reserved:
            try:
                await self._notified_store.unrecord(sq_id, channel_id, ids)
            except Exception:
                logger.error(
                    "Notification ledger release failed for query id=%s channel %s (%d matches): "
                    "the retry may be suppressed",
                    sq_id,
                    channel_id,
                    len(ids),
                    exc_info=True,
                )

    async def _filter_fresh(self, sq_id: int, messages: list[Message]) -> list[Message]:
        if self._notified_store is None:
            return messages
        by_channel: dict[int, list[Message]] = {}
        for m in messages:
            by_channel.setdefault(m.channel_id, []).append(m)
        keep_keys: set[tuple[int, int]] = set()
        for channel_id, msgs in by_channel.items():
            new_ids = await self._notified_store.filter_unnotified(
                sq_id, channel_id, [m.message_id for m in msgs]
            )
            keep_keys.update((channel_id, mid) for mid in new_ids)
        return [m for m in messages if (m.channel_id, m.message_id) in keep_keys]


def _make_message_link(msg: Message) -> str:
    """Build a t.me link for the message."""
    if msg.channel_username:
        return f"https://t.me/{msg.channel_username}/{msg.message_id}"
    return f"https://t.me/c/{bare_channel_id(msg.channel_id)}/{msg.message_id}"


# FTS5's default tokenizer splits text on non-alphanumeric runs; approximate it
# with a Unicode word-token regex so matching respects token boundaries instead
# of raw substrings (a bare `cat` must not match inside `concatenate`).
_FTS_TOKEN_RE = re.compile(r"\w+", re.UNICODE)


def _contains_consecutive(
    tokens: list[str], phrase: list[str], prefix_last: bool = False
) -> bool:
    """True if ``phrase`` appears as a run of consecutive entries in ``tokens``.

    With ``prefix_last`` the final phrase entry matches as a token prefix —
    FTS5's quoted-prefix form ``"one tw"*`` (2200 review round 2)."""
    n, m = len(tokens), len(phrase)
    if m == 0 or m > n:
        return False
    for i in range(n - m + 1):
        if tokens[i : i + m - 1] == phrase[:-1] and (
            tokens[i + m - 1] == phrase[-1]
            or (prefix_last and tokens[i + m - 1].startswith(phrase[-1]))
        ):
            return True
    return False


_FTS_ALT_SEGMENT_RE = re.compile(r'"([^"]*)"(\*)?|([^"]+)')


def _fts_alt_matches(alt: str, tokens: list[str], token_set: frozenset[str]) -> bool:
    """Match a single OR-alternative against the message's token list.

    Mirrors FTS5 token semantics rather than substring containment:
    - each quoted segment ("apple banana") is a phrase — a run of consecutive
      tokens; several phrases and bare terms in one alternative combine with
      implicit AND (2200 review: `"new york" "real estate"` is two phrases,
      not one 4-token run);
    - bare terms are implicit-AND — each must equal a whole token (any position);
    - a trailing ``*`` makes a term a token prefix (``app*`` matches ``apple``).
    """
    saw_requirement = False
    for segment in _FTS_ALT_SEGMENT_RE.finditer(alt.strip()):
        quoted = segment.group(1)
        if quoted is not None:
            phrase = _FTS_TOKEN_RE.findall(quoted.lower())
            if not phrase:
                continue
            saw_requirement = True
            if not _contains_consecutive(tokens, phrase, prefix_last=bool(segment.group(2))):
                return False
            continue
        for raw in segment.group(3).split():
            is_prefix = raw.endswith("*")
            words = _FTS_TOKEN_RE.findall(raw.lower())
            if not words:
                continue
            saw_requirement = True
            term = words[0]
            if is_prefix:
                if not any(t.startswith(term) for t in token_set):
                    return False
            elif term not in token_set:
                return False
    return saw_requirement


_FTS_AND_RE = re.compile(r"\bAND\b", re.IGNORECASE)
_FTS_OR_RE = re.compile(r"\bOR\b", re.IGNORECASE)


def _split_outside_quotes(query: str, operator: re.Pattern[str]) -> list[str]:
    """Split *query* at *operator* matches outside double quotes (#2200).

    A quoted phrase is a literal search string: FTS5 treats the ``AND``/``OR``
    inside ``"research and development"`` as phrase tokens, not operators. The
    former unconditional ``re.split`` tore such phrases apart and the pieces
    matched as bare terms, notifying for reordered words the saved search never
    returns.
    """
    parts: list[str] = []
    buf: list[str] = []
    in_quote = False
    i = 0
    while i < len(query):
        ch = query[i]
        if ch == '"':
            in_quote = not in_quote
            buf.append(ch)
            i += 1
            continue
        if not in_quote:
            match = operator.match(query, i)
            if match:
                parts.append("".join(buf))
                buf = []
                i = match.end()
                continue
        buf.append(ch)
        i += 1
    parts.append("".join(buf))
    return parts


def _fts_query_matches(fts_query: str, text: str) -> bool:
    """Approximate FTS5 boolean query matching against plain text.

    Best-effort only — it models AND / OR / quoted-phrase / prefix-``*`` semantics
    but NOT the rarer query operators: ``+`` (phrase adjacency, treated here as
    unordered AND), ``NOT``/``NEAR``, and column filters are not approximated. A
    saved notification query using them may diverge from the real search (a ``+``
    query can over-notify, a ``NOT`` query can under-notify). Fully replicating the
    FTS5 query grammar is out of scope for the live matcher.
    """
    tokens = _FTS_TOKEN_RE.findall(text.lower())
    token_set = frozenset(tokens)
    parts = _split_outside_quotes(fts_query, _FTS_AND_RE)
    for part in parts:
        part = part.strip().strip("()")
        alternatives = _split_outside_quotes(part, _FTS_OR_RE)
        if not any(_fts_alt_matches(alt, tokens, token_set) for alt in alternatives):
            return False
    return True
