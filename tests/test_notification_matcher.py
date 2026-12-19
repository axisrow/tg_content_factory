"""Tests for src/services/notification_matcher.py"""

from __future__ import annotations

import asyncio
import time
from datetime import datetime, timezone
from unittest.mock import AsyncMock

import pytest

from tg_agent.models import Message, SearchQuery
from tg_agent.services.notification_matcher import (
    _REGEX_TIMEOUT_SECONDS,
    NotificationMatcher,
    _fts_query_matches,
    _make_message_link,
    message_matches_query,
)


def make_message(
    text: str,
    channel_id: int = -1001234567890,
    message_id: int = 123,
    channel_username: str | None = None,
) -> Message:
    return Message(
        channel_id=channel_id,
        message_id=message_id,
        text=text,
        channel_username=channel_username,
        date=datetime(2024, 1, 1, tzinfo=timezone.utc),
    )


def make_query(
    query: str,
    sq_id: int = 1,
    is_regex: bool = False,
    is_fts: bool = False,
    exclude_patterns: str = "",
    max_length: int | None = None,
    chat_filter: str = "",
) -> SearchQuery:
    return SearchQuery(
        id=sq_id,
        query=query,
        is_regex=is_regex,
        is_fts=is_fts,
        exclude_patterns=exclude_patterns,
        max_length=max_length,
        chat_filter=chat_filter,
        interval_minutes=60,
    )


# === match_and_notify tests ===


@pytest.mark.anyio
async def test_match_and_notify_empty_messages():
    """Empty message list returns {}."""
    notifier = AsyncMock()
    matcher = NotificationMatcher(notifier)

    result = await matcher.match_and_notify([], [make_query("test")])

    assert result == {}
    notifier.notify.assert_not_called()


@pytest.mark.anyio
async def test_match_and_notify_empty_queries():
    """Empty query list returns {}."""
    notifier = AsyncMock()
    matcher = NotificationMatcher(notifier)

    result = await matcher.match_and_notify([make_message("test")], [])

    assert result == {}
    notifier.notify.assert_not_called()


@pytest.mark.anyio
async def test_match_and_notify_plain_text_match():
    """Plain text query matches message text."""
    notifier = AsyncMock()
    matcher = NotificationMatcher(notifier)

    messages = [make_message("Hello world example")]
    queries = [make_query("world")]

    result = await matcher.match_and_notify(messages, queries)

    assert result == {1: 1}
    notifier.notify.assert_awaited_once()


@pytest.mark.anyio
async def test_match_and_notify_case_insensitive():
    """Matching is case-insensitive."""
    notifier = AsyncMock()
    matcher = NotificationMatcher(notifier)

    messages = [make_message("HELLO WORLD")]
    queries = [make_query("hello")]

    result = await matcher.match_and_notify(messages, queries)

    assert result == {1: 1}


@pytest.mark.anyio
async def test_match_and_notify_regex_query():
    """Regex query matches via a timeout-guarded regex.search."""
    notifier = AsyncMock()
    matcher = NotificationMatcher(notifier)

    messages = [make_message("Order #12345 confirmed")]
    queries = [make_query(r"order #\d+", is_regex=True)]

    result = await matcher.match_and_notify(messages, queries)

    assert result == {1: 1}


@pytest.mark.anyio
async def test_match_and_notify_regex_error_falls_through():
    """Invalid regex in query does not crash."""
    notifier = AsyncMock()
    matcher = NotificationMatcher(notifier)

    messages = [make_message("some text")]
    # Invalid regex pattern
    queries = [make_query(r"[invalid(", is_regex=True)]

    result = await matcher.match_and_notify(messages, queries)

    assert result == {}  # No match due to regex error


# A pattern with nested quantifiers whose backtracking is exponential in the
# length of a run of 'a' — the textbook ReDoS trigger (#1240).
_EVIL_REGEX = r"(a+)+$"
_EVIL_TEXT = "a" * 4096 + "!"


def test_message_matches_query_redos_pattern_does_not_hang():
    """A catastrophic-backtracking regex over a long channel text must bail out
    fast (via the engine timeout) instead of freezing the event loop.

    Guards the predicate directly — this is the synchronous C call that would
    block the worker's loop, so we assert on wall-clock time, not on awaits."""
    sq = make_query(_EVIL_REGEX, is_regex=True)
    msg = make_message(_EVIL_TEXT)

    start = time.perf_counter()
    matched = message_matches_query(sq, msg)
    elapsed = time.perf_counter() - start

    assert matched is False  # timed out -> treated as no match, never raises
    # The engine timeout checks periodically, so allow generous overshoot over the
    # configured budget while still proving we don't spin for seconds.
    assert elapsed < _REGEX_TIMEOUT_SECONDS + 1.0, f"regex ran {elapsed:.2f}s — loop would freeze"


@pytest.mark.anyio
async def test_match_and_notify_redos_pattern_falls_through(caplog):
    """A ReDoS query fires no notification and logs a timeout warning."""
    notifier = AsyncMock()
    matcher = NotificationMatcher(notifier)

    messages = [make_message(_EVIL_TEXT)]
    queries = [make_query(_EVIL_REGEX, is_regex=True)]

    start = time.perf_counter()
    with caplog.at_level("WARNING"):
        result = await matcher.match_and_notify(messages, queries)
    elapsed = time.perf_counter() - start

    assert result == {}
    notifier.notify.assert_not_called()
    assert elapsed < _REGEX_TIMEOUT_SECONDS + 1.0
    assert any("timed out" in r.message for r in caplog.records)


def test_message_matches_query_regex_still_matches_normal_pattern():
    """The timeout guard must not change semantics for well-behaved patterns."""
    sq = make_query(r"order #\d+", is_regex=True)
    assert message_matches_query(sq, make_message("Order #42 shipped")) is True
    assert message_matches_query(sq, make_message("no order here")) is False


@pytest.mark.anyio
async def test_match_and_notify_fts_query_and():
    """FTS5 AND logic - both terms required."""
    notifier = AsyncMock()
    matcher = NotificationMatcher(notifier)

    # Only message with both terms should match
    messages = [
        make_message("apple only"),
        make_message("banana only"),
        make_message("apple and banana together"),
    ]
    queries = [make_query("apple AND banana", is_fts=True)]

    result = await matcher.match_and_notify(messages, queries)

    assert result == {1: 1}  # Only one message matched


@pytest.mark.anyio
async def test_match_and_notify_fts_query_or():
    """FTS5 OR logic - any term matches."""
    notifier = AsyncMock()
    matcher = NotificationMatcher(notifier)

    messages = [
        make_message("apple fruit"),
        make_message("banana fruit"),
        make_message("orange fruit"),
    ]
    # Explicit OR between terms
    queries = [make_query("apple OR banana", is_fts=True)]

    result = await matcher.match_and_notify(messages, queries)

    # apple and banana should match (2 messages)
    assert result.get(1, 0) == 2


@pytest.mark.anyio
async def test_match_and_notify_excludes_by_pattern():
    """Messages matching exclude patterns are skipped."""
    notifier = AsyncMock()
    matcher = NotificationMatcher(notifier)

    messages = [
        make_message("hello spam world"),
        make_message("hello good world"),
    ]
    queries = [make_query("hello", exclude_patterns="spam")]

    result = await matcher.match_and_notify(messages, queries)

    assert result == {1: 1}  # Only non-spam message


@pytest.mark.anyio
async def test_match_and_notify_max_length_filter():
    """Messages at/above max_length are skipped."""
    notifier = AsyncMock()
    matcher = NotificationMatcher(notifier)

    short_text = "hello world"
    long_text = "hello world " * 20

    messages = [
        make_message(short_text),
        make_message(long_text),
    ]
    queries = [make_query("hello", max_length=50)]

    result = await matcher.match_and_notify(messages, queries)

    # Only short message should match
    assert result == {1: 1}


@pytest.mark.anyio
async def test_match_and_notify_respects_chat_filter():
    """Chat filters limit live notification matches."""
    notifier = AsyncMock()
    matcher = NotificationMatcher(notifier)

    messages = [
        make_message("hello one", channel_id=1, message_id=1),
        make_message("hello two", channel_id=2, message_id=2),
    ]
    queries = [make_query("hello", chat_filter="2")]

    result = await matcher.match_and_notify(messages, queries)

    assert result == {1: 1}


@pytest.mark.anyio
async def test_match_and_notify_tme_s_link_chat_filter():
    """t.me/s/{username} chat filters match the referenced channel."""
    notifier = AsyncMock()
    matcher = NotificationMatcher(notifier)

    messages = [
        make_message("hello one", channel_id=1, message_id=1, channel_username="public_chat"),
        make_message("hello two", channel_id=2, message_id=2, channel_username="other_chat"),
    ]
    queries = [make_query("hello", chat_filter="https://t.me/s/public_chat/123")]

    result = await matcher.match_and_notify(messages, queries)

    assert result == {1: 1}


@pytest.mark.anyio
async def test_match_and_notify_unknown_chat_filter_matches_nothing():
    """A non-empty unknown chat filter must not fall back to all chats."""
    notifier = AsyncMock()
    matcher = NotificationMatcher(notifier)

    messages = [make_message("hello one", channel_id=1, message_id=1)]
    queries = [make_query("hello", chat_filter="missing_chat")]

    result = await matcher.match_and_notify(messages, queries)

    assert result == {}


@pytest.mark.anyio
async def test_match_and_notify_message_no_text():
    """Messages with None text are skipped."""
    notifier = AsyncMock()
    matcher = NotificationMatcher(notifier)

    no_text = Message(channel_id=-100, message_id=1, text=None, date=datetime(2024, 1, 1, tzinfo=timezone.utc))
    messages = [make_message("valid text"), no_text]
    queries = [make_query("valid")]

    result = await matcher.match_and_notify(messages, queries)

    assert result == {1: 1}


@pytest.mark.anyio
async def test_match_and_notify_counts_multiple_matches():
    """One query matching multiple messages counts correctly."""
    notifier = AsyncMock()
    matcher = NotificationMatcher(notifier)

    messages = [
        make_message("hello one", message_id=1),
        make_message("hello two", message_id=2),
        make_message("hello three", message_id=3),
    ]
    queries = [make_query("hello")]

    result = await matcher.match_and_notify(messages, queries)

    assert result == {1: 3}
    # Should send notification with count
    call_args = notifier.notify.call_args[0][0]
    assert "3 times" in call_args


@pytest.mark.anyio
async def test_match_and_notify_multiple_queries():
    """Multiple queries each produce separate counts."""
    notifier = AsyncMock()
    matcher = NotificationMatcher(notifier)

    messages = [
        make_message("apple fruit"),
        make_message("banana fruit"),
    ]
    queries = [
        make_query("apple", sq_id=1),
        make_query("banana", sq_id=2),
    ]

    result = await matcher.match_and_notify(messages, queries)

    assert result == {1: 1, 2: 1}


# === _make_message_link tests ===


def test_make_message_link_with_username():
    """t.me/{username}/{message_id} when channel_username is set."""
    msg = make_message("test", channel_username="mychannel", message_id=456)
    link = _make_message_link(msg)

    assert link == "https://t.me/mychannel/456"


def test_make_message_link_legacy_marked_id():
    """Telethon marked form -100<bare> is normalised to the bare id."""
    msg = make_message("test", channel_id=-1001234567890, message_id=789)
    link = _make_message_link(msg)

    # -1001234567890 -> bare_id = 1234567890 (strip -100 marker)
    assert link == "https://t.me/c/1234567890/789"


def test_make_message_link_bare_positive_id():
    """Bare-positive stored ids are used verbatim (storage convention)."""
    msg = make_message("test", channel_id=1234567890, message_id=789)
    link = _make_message_link(msg)

    assert link == "https://t.me/c/1234567890/789"


def test_make_message_link_bare_id_starting_with_100():
    """Regression #633-9: ids starting with 100 must NOT be truncated."""
    # 1001900182 is a real-shaped bare id; the old code stripped the leading
    # "100" and produced a broken https://t.me/c/1900182/... link.
    msg = make_message("test", channel_id=1001900182, message_id=789)
    link = _make_message_link(msg)

    assert link == "https://t.me/c/1001900182/789"


# === _fts_query_matches pure function tests ===


def test_fts_query_matches_single_term():
    """Single term matching."""
    assert _fts_query_matches("hello", "hello world") is True
    assert _fts_query_matches("goodbye", "hello world") is False


def test_fts_query_matches_and():
    """AND logic requires all parts."""
    assert _fts_query_matches("hello AND world", "hello world") is True
    assert _fts_query_matches("hello AND goodbye", "hello world") is False


def test_fts_query_matches_case_insensitive():
    """FTS matching is case-insensitive."""
    assert _fts_query_matches("HELLO", "hello world") is True


def test_fts_implicit_and_two_bare_terms():
    """Regression #971: bare space is FTS5 implicit-AND, not a phrase.

    Both words must be present (any position) — matching how the saved search
    actually executes via SQLite FTS5 — instead of being treated as one
    contiguous substring.
    """
    assert _fts_query_matches("apple banana", "apple here and banana there") is True
    assert _fts_query_matches("apple banana", "only apple here") is False


def test_fts_quoted_phrase_stays_contiguous():
    """A quoted phrase must still match contiguously, not as implicit-AND."""
    assert _fts_query_matches('"apple banana"', "an apple banana split") is True
    assert _fts_query_matches('"apple banana"', "apple here and banana there") is False


def test_fts_bare_term_respects_token_boundaries():
    """Regression: a bare term matches whole tokens, not substrings (Codex P2).

    SQLite FTS5 `MATCH 'cat dog'` does NOT match `concatenate dog` — `cat` is a
    substring of `concatenate` but not a token. The approximation must agree, or
    notifications fire for messages the saved search would never return.
    """
    assert _fts_query_matches("cat dog", "concatenate dog") is False
    assert _fts_query_matches("cat dog", "a cat and a dog") is True


def test_fts_prefix_star_matches_token_prefix():
    """A trailing `*` keeps FTS prefix semantics (`app*` matches `apple`)."""
    assert _fts_query_matches("app*", "an apple a day") is True
    assert _fts_query_matches("cat", "category list") is False
    assert _fts_query_matches("zzz*", "plain text only") is False


def test_fts_quoted_phrase_with_and_is_literal():
    """Regression #2200: `and` inside a quoted phrase is a phrase token, not an operator.

    SQLite FTS5 parses `"research and development"` as one contiguous phrase;
    the old matcher split on AND before it looked at quotes, degrading the phrase
    to bare terms — the notification then fired for reordered words the saved
    search never returns."""
    assert _fts_query_matches('"research and development"', "Our research and development team") is True
    assert _fts_query_matches('"research and development"', "Development team reports on new research") is False
    assert _fts_query_matches('"research AND development"', "our RESEARCH and DEVELOPMENT works") is True
    assert _fts_query_matches('"research AND development"', "research was separate from development") is False


def test_fts_quoted_phrase_with_or_is_literal():
    """Regression #2200: `or` inside a quoted phrase must not become an OR operator."""
    assert _fts_query_matches('"rock or roll"', "it was rock or roll music") is True
    assert _fts_query_matches('"rock or roll"', "rock music and later roll") is False


def test_fts_boolean_operators_outside_quotes_keep_working():
    """Boolean AND/OR outside quoted phrases keep their existing behaviour (#2200)."""
    assert _fts_query_matches('"apple banana" AND cherry', "apple banana cherry pie") is True
    assert _fts_query_matches('"apple banana" AND cherry', "apple banana split") is False
    assert _fts_query_matches('"rock and roll" OR jazz', "smooth jazz evening") is True
    assert _fts_query_matches('"rock and roll" OR jazz', "only rock here") is False


def test_fts_alternative_of_two_quoted_phrases_is_implicit_and():
    """Regression (2200 review): an alternative of several quoted phrases is
    implicit-AND of phrases, not one long token run.

    FTS5 parses `"rock and roll" "hall of fame"` as two phrases; matching them
    as one consecutive 6-token run silently dropped matches where the phrases
    sit apart in the text. Same for operator-less phrases ("new york"
    "real estate")."""
    assert _fts_query_matches('"rock and roll" "hall of fame"', "rock and roll museum and the hall of fame") is True
    assert _fts_query_matches('"rock and roll" "hall of fame"', "rock and roll museum opened downtown") is False
    assert _fts_query_matches('"new york" "real estate"', "real estate prices in new york") is True
    assert _fts_query_matches('"new york" "real estate"', "new york apartments only") is False


def test_fts_alternative_phrase_with_bare_term_is_implicit_and():
    """A quoted phrase plus bare terms in one alternative: phrase adjacency and
    the bare term are required together (FTS5 implicit AND)."""
    assert _fts_query_matches('"hall of fame" basketball', "basketball hall of fame inducted") is True
    assert _fts_query_matches('"hall of fame" basketball', "hall of fame tennis open") is False


def test_fts_quoted_prefix_star():
    """Regression (2200 review round 2): `"app"*` is FTS5's quoted-prefix — a
    phrase whose LAST token matches as a prefix. The segment parser dropped the
    star after the closing quote and matched the phrase exactly, silently
    losing real matches. A star INSIDE the quotes stays an exact token."""
    assert _fts_query_matches('"app"*', "an apple a day") is True
    assert _fts_query_matches('"app"*', "a cat") is False
    assert _fts_query_matches('"one tw"*', "one two three") is True
    assert _fts_query_matches('"one tw"*', "one three") is False
    assert _fts_query_matches('"app*"', "an apple a day") is False


# === audit #838/1 dedup + retry, #836/12 display name ===


class _FakeNotifiedStore:
    def __init__(self):
        self.recorded: set[tuple[int, int, int]] = set()
        self.confirmed: set[tuple[int, int, int]] = set()

    async def filter_unnotified(self, query_id, channel_id, message_ids):
        return {mid for mid in message_ids if (query_id, channel_id, mid) not in self.recorded}

    async def record(self, query_id, channel_id, message_ids):
        for mid in message_ids:
            self.recorded.add((query_id, channel_id, mid))

    async def confirm(self, query_id, channel_id, message_ids):
        for mid in message_ids:
            self.confirmed.add((query_id, channel_id, mid))

    async def unrecord(self, query_id, channel_id, message_ids):
        for mid in message_ids:
            self.recorded.discard((query_id, channel_id, mid))

    async def has_any(self, channel_ids):
        cids = set(channel_ids)
        return any(cid in cids for (_q, cid, _m) in self.recorded)


@pytest.mark.anyio
async def test_dedup_skips_already_notified_message():
    notifier = AsyncMock()
    store = _FakeNotifiedStore()
    matcher = NotificationMatcher(notifier, notified_store=store)
    messages = [make_message("hello world", message_id=10)]
    queries = [make_query("world")]

    first = await matcher.match_and_notify(messages, queries)
    assert first == {1: 1}
    assert notifier.notify.await_count == 1

    # Same message on a later pass must NOT re-notify.
    second = await matcher.match_and_notify(messages, queries)
    assert second == {}
    assert notifier.notify.await_count == 1


@pytest.mark.anyio
async def test_failed_send_is_not_recorded_and_retries():
    notifier = AsyncMock()
    notifier.notify = AsyncMock(side_effect=[False, True])
    store = _FakeNotifiedStore()
    matcher = NotificationMatcher(notifier, notified_store=store)
    messages = [make_message("hello world", message_id=10)]
    queries = [make_query("world")]

    # First send fails -> not recorded, not counted.
    first = await matcher.match_and_notify(messages, queries)
    assert first == {}
    assert store.recorded == set()

    # Second pass re-presents the same message -> retried and now recorded.
    second = await matcher.match_and_notify(messages, queries)
    assert second == {1: 1}
    assert (1, -1001234567890, 10) in store.recorded


@pytest.mark.anyio
async def test_notification_uses_query_name_not_raw_query():
    notifier = AsyncMock()
    matcher = NotificationMatcher(notifier)
    sq = SearchQuery(id=1, query="прода(ю|жа)", name="Лиды на продажу", is_regex=True, interval_minutes=60)
    messages = [make_message("продаю квартиру")]

    await matcher.match_and_notify(messages, [sq])

    sent_text = notifier.notify.await_args.args[0]
    assert "Лиды на продажу" in sent_text
    assert "прода(ю|жа)" not in sent_text


# === the ledger row is a reservation written before the send (#2199) ===


@pytest.mark.anyio
async def test_ledger_write_failure_skips_the_send_and_raises():
    """#2199: a failed ledger write sends nothing and surfaces — it is never
    swallowed behind a confirmed delivery."""
    notifier = AsyncMock()
    store = _FakeNotifiedStore()

    async def _broken_record(query_id, channel_id, message_ids):
        raise RuntimeError("database is busy")

    store.record = _broken_record
    matcher = NotificationMatcher(notifier, notified_store=store)

    with pytest.raises(RuntimeError, match="database is busy"):
        await matcher.match_and_notify([make_message("hello world", message_id=10)], [make_query("world")])

    notifier.notify.assert_not_called()
    assert store.recorded == set()


@pytest.mark.anyio
async def test_a_send_that_raises_releases_the_reservation():
    """A send that raises (not merely refuses) must leave no reservation
    behind — a kept row would silence the retry."""
    notifier = AsyncMock()
    notifier.notify = AsyncMock(side_effect=RuntimeError("transport gone"))
    store = _FakeNotifiedStore()
    matcher = NotificationMatcher(notifier, notified_store=store)

    with pytest.raises(RuntimeError, match="transport gone"):
        await matcher.match_and_notify([make_message("hello world", message_id=10)], [make_query("world")])

    assert store.recorded == set()


@pytest.mark.anyio
async def test_a_cancelled_send_releases_the_reservation_and_raises(caplog):
    """`Notifier.notify()` re-raises `asyncio.CancelledError` (a BaseException,
    invisible to `except Exception`): a cancelled send must release the
    reservation and say so — a kept row would silence an alert that never went
    out, and the queue worker's task.cancel() lands exactly here."""
    notifier = AsyncMock()
    notifier.notify = AsyncMock(side_effect=asyncio.CancelledError)
    store = _FakeNotifiedStore()
    matcher = NotificationMatcher(notifier, notified_store=store)

    with pytest.raises(asyncio.CancelledError), caplog.at_level("ERROR"):
        await matcher.match_and_notify([make_message("hello world", message_id=10)], [make_query("world")])

    assert store.recorded == set()
    assert any("cancelled" in r.message for r in caplog.records)


@pytest.mark.anyio
async def test_a_cancelled_reservation_releases_what_it_wrote():
    """A cancellation mid-reserve must not leave the groups already written:
    those posts would be treated as delivered by the next rescan."""
    notifier = AsyncMock()
    store = _FakeNotifiedStore()

    async def _half_cancelled_record(query_id, channel_id, message_ids):
        if channel_id == 2:
            raise asyncio.CancelledError
        for mid in message_ids:
            store.recorded.add((query_id, channel_id, mid))

    store.record = _half_cancelled_record
    matcher = NotificationMatcher(notifier, notified_store=store)
    messages = [
        make_message("hello one", channel_id=1, message_id=1),
        make_message("hello two", channel_id=2, message_id=2),
    ]

    with pytest.raises(asyncio.CancelledError):
        await matcher.match_and_notify(messages, [make_query("hello")])

    notifier.notify.assert_not_called()
    assert store.recorded == set()


@pytest.mark.anyio
async def test_a_cancelled_reservation_after_commit_does_not_suppress_the_next_delivery(db, monkeypatch, caplog):
    """#2218: a cancellation between the ledger COMMIT and the awaited write's
    return to the matcher. A group registered for cleanup only once the write
    answers released zero groups here, and the committed row silenced an alert
    that never went out. The alert stays eligible for retry; the first retry
    sends it exactly once and the next pass leaves the delivered alert alone."""
    message = make_message("news")
    query = make_query("news")
    notifier = AsyncMock()
    store = db.repos.notified_messages
    matcher = NotificationMatcher(notifier, notified_store=store)
    committed = asyncio.Event()
    real_commit = db.db.commit

    async def commit_then_wait():
        await real_commit()
        if committed.is_set():  # the reservation's own commit alone parks
            return
        committed.set()
        await asyncio.Future()  # cancelled here: committed, not yet returned

    with monkeypatch.context() as patch:
        patch.setattr(db.db, "commit", commit_then_wait)
        first = asyncio.create_task(matcher.match_and_notify([message], [query]))
        try:
            async with asyncio.timeout(5):
                await committed.wait()
        finally:
            first.cancel()
            with pytest.raises(asyncio.CancelledError):
                await first

    async def unnotified() -> set[int]:
        return await store.filter_unnotified(query.id, message.channel_id, [message.message_id])

    assert notifier.notify.await_count == 0
    assert await unnotified() == {message.message_id}
    assert "1 group(s) released, nothing was sent" in caplog.text

    retry = NotificationMatcher(notifier, notified_store=store)
    assert await retry.match_and_notify([message], [query]) == {query.id: 1}
    assert notifier.notify.await_count == 1
    assert await retry.match_and_notify([message], [query]) == {}
    assert notifier.notify.await_count == 1
    assert await unnotified() == set()


@pytest.mark.anyio
async def test_a_failed_release_is_logged_and_does_not_mask_the_outcome(caplog):
    """An `unrecord` that refuses must not mask the send's outcome: the
    refusal is answered, the release failure is logged loudly."""
    notifier = AsyncMock()
    notifier.notify = AsyncMock(return_value=False)
    store = _FakeNotifiedStore()

    async def _broken_unrecord(query_id, channel_id, message_ids):
        raise RuntimeError("database is busy")

    store.unrecord = _broken_unrecord
    matcher = NotificationMatcher(notifier, notified_store=store)

    result = await matcher.match_and_notify([make_message("hello world", message_id=10)], [make_query("world")])

    assert result == {}
    assert (1, make_message("x").channel_id, 10) in store.recorded  # release failed: the row stays
    assert any("release failed" in r.message for r in caplog.records)


@pytest.mark.anyio
async def test_a_partial_ledger_write_releases_what_it_wrote():
    """A multi-channel reservation that fails halfway releases the groups
    already written — a half-written reservation would silence those alerts."""
    notifier = AsyncMock()
    store = _FakeNotifiedStore()

    async def _half_broken_record(query_id, channel_id, message_ids):
        if channel_id == 2:
            raise RuntimeError("database is busy")
        for mid in message_ids:
            store.recorded.add((query_id, channel_id, mid))

    store.record = _half_broken_record
    matcher = NotificationMatcher(notifier, notified_store=store)
    messages = [
        make_message("hello one", channel_id=1, message_id=1),
        make_message("hello two", channel_id=2, message_id=2),
    ]

    with pytest.raises(RuntimeError, match="database is busy"):
        await matcher.match_and_notify(messages, [make_query("hello")])

    notifier.notify.assert_not_called()
    assert store.recorded == set()


@pytest.mark.anyio
async def test_a_reservation_that_committed_partly_is_released_with_the_failure():
    """#2218, the failure half: a group registered for release only once its
    write answered stayed behind when the write committed part of it and then
    failed. The write connection is autocommit, so an insert refused at row i
    leaves rows 1..i-1 as reservations nothing answers for; registered before
    the write, the group goes with the failure."""
    notifier = AsyncMock()
    store = _FakeNotifiedStore()

    async def _partly_committed_record(query_id, channel_id, message_ids):
        store.recorded.add((query_id, channel_id, message_ids[0]))
        raise RuntimeError("database is locked")

    store.record = _partly_committed_record
    matcher = NotificationMatcher(notifier, notified_store=store)
    messages = [
        make_message("hello one", message_id=1),
        make_message("hello two", message_id=2),
    ]

    with pytest.raises(RuntimeError, match="database is locked"):
        await matcher.match_and_notify(messages, [make_query("hello")])

    notifier.notify.assert_not_called()
    assert store.recorded == set()


# === a delivered send confirms the reservation (#2209 2b) ===


@pytest.mark.anyio
async def test_a_delivered_send_confirms_the_reservation():
    """#2209 (2b): the send answered, so its reservation is stamped confirmed —
    worker-start release leaves delivered rows alone. A reservation left without
    the stamp (a hard kill at the junction) is what the release redelivers."""
    notifier = AsyncMock()
    notifier.notify = AsyncMock(return_value=True)
    store = _FakeNotifiedStore()
    matcher = NotificationMatcher(notifier, notified_store=store)

    result = await matcher.match_and_notify([make_message("hello world", message_id=10)], [make_query("world")])

    assert result == {1: 1}
    assert store.confirmed == {(1, make_message("x").channel_id, 10)}


@pytest.mark.anyio
async def test_a_refused_send_confirms_nothing():
    """A send the Bot API refused releases the reservation and confirms nothing:
    the retry stays eligible, no row claims a delivery that did not happen."""
    notifier = AsyncMock()
    notifier.notify = AsyncMock(return_value=False)
    store = _FakeNotifiedStore()
    matcher = NotificationMatcher(notifier, notified_store=store)

    result = await matcher.match_and_notify([make_message("hello world", message_id=10)], [make_query("world")])

    assert result == {}
    assert store.confirmed == set()


@pytest.mark.anyio
async def test_a_failed_confirm_is_logged_and_keeps_the_delivered_result(caplog):
    """A confirm that the database refused must not turn a delivered send into
    a failure: the delivery stands, the missing stamp is logged loudly — the row
    is what worker-start release redelivers (the accepted duplicate)."""
    notifier = AsyncMock()
    notifier.notify = AsyncMock(return_value=True)
    store = _FakeNotifiedStore()

    async def _broken_confirm(query_id, channel_id, message_ids):
        raise RuntimeError("database is busy")

    store.confirm = _broken_confirm
    matcher = NotificationMatcher(notifier, notified_store=store)

    result = await matcher.match_and_notify([make_message("hello world", message_id=10)], [make_query("world")])

    assert result == {1: 1}
    assert (1, make_message("x").channel_id, 10) in store.recorded  # the row stays
    # The full formatted line: the pinned wording names the query and the channel
    # a redelivery would repeat — not a bare "something failed".
    assert (
        "Notification ledger confirm failed for query id=1 "
        f"channel {make_message('x').channel_id} (1 matches): the delivery stands, "
        "but the row reads unconfirmed and worker-start release will redeliver it"
    ) in caplog.text


# === audit #838/3: dry-run uses production predicate, not FTS ===


def test_dry_run_matches_regex_query():
    from tg_agent.services.notification_matcher import dry_run_matches

    msgs = [
        make_message("продаю квартиру срочно", message_id=1),
        make_message("просто текст", message_id=2),
    ]
    regex_q = SearchQuery(id=1, query="прода(ю|жа)", is_regex=True, interval_minutes=60)
    matched, total = dry_run_matches(msgs, regex_q)
    assert total == 1
    assert matched[0].message_id == 1


def test_dry_run_matches_partial_substring():
    from tg_agent.services.notification_matcher import dry_run_matches

    msgs = [
        make_message("теплоход отправляется", message_id=1),
        make_message("самолёт", message_id=2),
    ]
    # "теплох" is a partial substring (not a whole FTS token) — must still match.
    partial_q = SearchQuery(id=2, query="теплох", interval_minutes=60)
    matched, total = dry_run_matches(msgs, partial_q)
    assert total == 1
    assert matched[0].message_id == 1
