"""Tests for MessagesRepository."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest

from tg_agent.database.repositories.channels import ChannelsRepository
from tg_agent.database.repositories.messages import (
    MessagesRepository,
    _normalize_date_to,
    _normalize_username,
)
from tg_agent.models import Channel, Message, SearchParams, SearchQuery
from tg_agent.security.session_cipher import SessionCipher


@pytest.fixture
async def channels_repo(db):
    """Create channels repository instance."""
    return ChannelsRepository(db.db, database=db)


def make_message(
    channel_id: int,
    message_id: int,
    text: str = "Test message",
    date: datetime | None = None,
    **kwargs,
) -> Message:
    """Create a test Message."""
    return Message(
        channel_id=channel_id,
        message_id=message_id,
        text=text,
        date=date or datetime.now(timezone.utc),
        **kwargs,
    )


async def test_inserted_messages_are_visible_to_search_embeddings_and_analytics(db):
    """An inserted batch is visible through every repository component exactly once."""
    channel_id = 87654
    await db.repos.channels.add_channel(Channel(channel_id=channel_id, title="Repository components"))
    repository = db.repos.messages
    message = make_message(channel_id, 7, "componentneedle", views=10)
    assert await repository.insert_messages_batch([message]) == 1
    assert await repository.insert_messages_batch([message]) == 0

    page = await repository.search_messages(SearchParams(query="componentneedle"))
    assert page.total == 1
    assert len(page.messages) == 1
    message_id = page.messages[0].id
    assert message_id is not None
    assert await repository.get_by_id(message_id) == await repository.get_message_by_id(message_id)

    assert await repository.upsert_message_embeddings([(message_id, [1.0, 0.0])]) == 1
    matches, total = await repository.search_semantic_messages([1.0, 0.0], channel_id=channel_id)
    assert total == 1
    assert [match.id for match in matches] == [message_id]
    assert await repository.count_embeddings() == 1
    assert (await repository.get_stats())["messages"] == 1


# insert_message tests


async def test_insert_message_success(messages_repo):
    """Test inserting a message successfully."""
    msg = make_message(1, 100, "Hello world")
    result = await messages_repo.insert_message(msg)
    assert result is True


async def test_insert_message_duplicate_ignored(messages_repo):
    """Test that duplicate messages are ignored."""
    msg = make_message(1, 100, "First")
    await messages_repo.insert_message(msg)

    msg2 = make_message(1, 100, "Second")  # Same channel_id + message_id
    result = await messages_repo.insert_message(msg2)
    assert result is False

    # Verify only one message exists
    messages, total = await messages_repo.search_messages(SearchParams())
    assert total == 1
    assert messages[0].text == "First"


async def test_insert_message_with_all_fields(messages_repo):
    """Test inserting message with all optional fields."""
    msg = Message(
        channel_id=1,
        message_id=100,
        sender_id=12345,
        sender_name="John Doe",
        text="Full message",
        media_type="photo",
        topic_id=5,
        date=datetime(2026, 3, 16, 12, 0, 0, tzinfo=timezone.utc),
    )
    result = await messages_repo.insert_message(msg)
    assert result is True

    messages, _ = await messages_repo.search_messages(SearchParams())
    assert messages[0].sender_id == 12345
    assert messages[0].sender_name == "John Doe"
    assert messages[0].media_type == "photo"
    assert messages[0].topic_id == 5


async def test_insert_message_sender_identity_round_trips(messages_repo):
    msg = Message(
        channel_id=1,
        message_id=102,
        sender_id=12345,
        sender_name="John Doe",
        sender_first_name="John",
        sender_last_name="Doe",
        sender_username="@jdoe",
        text="Identity message",
        date=datetime(2026, 3, 16, 12, 0, 0, tzinfo=timezone.utc),
    )
    assert await messages_repo.insert_message(msg) is True

    messages, _ = await messages_repo.search_messages(SearchParams())
    stored = messages[0]
    assert stored.sender_id == 12345
    assert stored.sender_name == "John Doe"
    assert stored.sender_first_name == "John"
    assert stored.sender_last_name == "Doe"
    assert stored.sender_username == "jdoe"


async def test_insert_message_with_structured_facets(messages_repo):
    """Structured message classification fields should round-trip through storage."""
    msg = Message(
        channel_id=1,
        message_id=101,
        text="Alice joined via invite link",
        media_type="service",
        message_kind="service",
        service_action_raw="MessageActionChatJoinedByLink",
        service_action_semantic="join",
        service_action_payload_json='{"inviter_id": 42}',
        sender_kind="user",
        date=datetime(2026, 3, 16, 12, 5, 0, tzinfo=timezone.utc),
    )
    result = await messages_repo.insert_message(msg)
    assert result is True

    messages, _ = await messages_repo.search_messages(SearchParams())
    stored = next(m for m in messages if m.message_id == 101)
    assert stored.message_kind == "service"
    assert stored.service_action_raw == "MessageActionChatJoinedByLink"
    assert stored.service_action_semantic == "join"
    assert stored.service_action_payload_json == '{"inviter_id": 42}'
    assert stored.sender_kind == "user"


# insert_messages_batch tests


async def test_insert_messages_batch_empty(messages_repo):
    """Test batch insert with empty list."""
    count = await messages_repo.insert_messages_batch([])
    assert count == 0


async def test_insert_messages_batch_multiple(messages_repo):
    """Test batch inserting multiple messages."""
    messages = [
        make_message(1, 100, "Message 1"),
        make_message(1, 101, "Message 2"),
        make_message(2, 100, "Message 3"),
    ]
    count = await messages_repo.insert_messages_batch(messages)
    assert count == 3

    _, total = await messages_repo.search_messages(SearchParams())
    assert total == 3


async def test_insert_messages_batch_with_duplicates(messages_repo):
    """Test batch insert ignores duplicates."""
    # Insert first batch
    await messages_repo.insert_messages_batch([make_message(1, 100, "Original")])

    # Insert batch with duplicate
    messages = [
        make_message(1, 100, "Duplicate"),  # This should be ignored
        make_message(1, 101, "New"),
    ]
    await messages_repo.insert_messages_batch(messages)

    messages_list, total = await messages_repo.search_messages(SearchParams())
    assert total == 2
    texts = {m.text for m in messages_list}
    assert "Original" in texts
    assert "New" in texts


async def test_insert_messages_batch_refreshes_duplicate_stats(messages_repo):
    await messages_repo.insert_messages_batch(
        [
            make_message(
                1,
                100,
                "Original",
                views=10,
                forwards=1,
                reply_count=2,
                reactions_json='[{"emoji": "👍", "count": 1}]',
                detected_lang="ru",
            )
        ]
    )
    rows = await messages_repo._db.execute(
        "SELECT id FROM messages WHERE channel_id = ? AND message_id = ?",
        (1, 100),
    )
    message_db_id = (await rows.fetchone())["id"]
    await messages_repo.update_translation(message_db_id, "en", "Cached translation")

    count = await messages_repo.insert_messages_batch(
        [
            make_message(
                1,
                100,
                "Duplicate text should not replace original",
                views=25,
                forwards=3,
                reply_count=4,
                reactions_json='[{"emoji": "👍", "count": 9}]',
                detected_lang="uk",
            )
        ]
    )

    assert count == 0
    messages, total = await messages_repo.search_messages(SearchParams())
    assert total == 1
    stored = messages[0]
    assert stored.text == "Original"
    assert stored.views == 25
    assert stored.forwards == 3
    assert stored.reply_count == 4
    assert stored.reactions_json == '[{"emoji": "👍", "count": 9}]'
    assert stored.detected_lang == "uk"
    assert stored.translation_en == "Cached translation"
    cur = await messages_repo._db.execute(
        "SELECT count FROM message_reactions WHERE channel_id = ? AND message_id = ? AND emoji = ?",
        (1, 100, "👍"),
    )
    reaction = await cur.fetchone()
    assert reaction["count"] == 9


async def test_insert_messages_batch_sender_identity_round_trips(messages_repo):
    messages = [
        make_message(
            1,
            110,
            "First",
            sender_id=1,
            sender_name="Alice Smith",
            sender_first_name="Alice",
            sender_last_name="Smith",
            sender_username="alice",
        ),
        make_message(
            1,
            111,
            "Second",
            sender_id=2,
            sender_name="Bob",
            sender_first_name="Bob",
            sender_username="@bob",
        ),
    ]
    assert await messages_repo.insert_messages_batch(messages) == 2

    stored, total = await messages_repo.search_messages(SearchParams())
    assert total == 2
    by_id = {message.message_id: message for message in stored}
    assert by_id[110].sender_first_name == "Alice"
    assert by_id[110].sender_last_name == "Smith"
    assert by_id[110].sender_username == "alice"
    assert by_id[111].sender_first_name == "Bob"
    assert by_id[111].sender_last_name is None
    assert by_id[111].sender_username == "bob"


# _normalize_date_from tests


def test_normalize_date_from_none():
    """Test normalizing None date_from."""
    result = MessagesRepository._normalize_date_from(None)
    assert result is None


def test_normalize_date_from_value():
    """Test normalizing date_from with value."""
    result = MessagesRepository._normalize_date_from("2026-03-16")
    assert result == "2026-03-16"


def test_normalize_date_from_non_canonical_day():
    """--date-from 2026-10-5 must behave exactly like 2026-10-05 (#1593)."""
    assert MessagesRepository._normalize_date_from("2026-10-5") == "2026-10-05"


def test_normalize_date_from_garbage_rejected():
    """Non-date garbage must raise, not reach SQL as a string (#1593)."""
    with pytest.raises(ValueError):
        MessagesRepository._normalize_date_from("yesterday")


def test_normalize_date_from_impossible_date_rejected():
    """Out-of-calendar values must raise, not silently empty the window (#1593)."""
    with pytest.raises(ValueError):
        MessagesRepository._normalize_date_from("2026-13-45")


def test_normalize_date_from_offset_normalized_to_utc():
    """An offset datetime bound normalizes to the same UTC instant (#1666).

    Bounds reach the SQL comparison as ISO TEXT against stored ``m.date``;
    a raw ``+03:00`` offset compares lexicographically against ``+00:00``
    values and silently drops the boundary message.
    """
    assert (
        MessagesRepository._normalize_date_from("2026-10-20T13:00:00+03:00")
        == "2026-10-20T10:00:00+00:00"
    )


# _normalize_date_to tests


def test_normalize_date_to_none():
    """Test normalizing None date_to."""
    result, op = MessagesRepository._normalize_date_to(None)
    assert result is None
    assert op == "<="


def test_normalize_date_to_datetime_keeps_exact_precision():
    """Full ISO datetime bounds are supported and compare exactly (#1593).

    Naive input is treated as UTC, matching ``normalize_utc`` (#1666).
    """
    result, op = MessagesRepository._normalize_date_to("2026-03-16T12:00:00")
    assert result == "2026-03-16T12:00:00+00:00"
    assert op == "<="


def test_normalize_date_to_date_only():
    """Test normalizing date_to with date-only format."""
    result, op = MessagesRepository._normalize_date_to("2026-03-16")
    assert result == "2026-03-17"  # Next day for inclusive filter
    assert op == "<"


def test_normalize_date_to_non_canonical_day():
    """--date-to 2026-10-5 must behave exactly like 2026-10-05 (#1593)."""
    result, op = MessagesRepository._normalize_date_to("2026-10-5")
    assert result == "2026-10-06"
    assert op == "<"


def test_normalize_date_to_garbage_rejected():
    """Non-date garbage must raise, not silently widen the window (#1593)."""
    with pytest.raises(ValueError):
        MessagesRepository._normalize_date_to("yesterday")


def test_normalize_date_to_module_function():
    """Test the module-level _normalize_date_to function."""
    # Module function returns (operator, value), unlike the method
    op, result = _normalize_date_to("2026-03-16")
    assert result == "2026-03-17"  # Next day for inclusive filter
    assert op == "<"


def test_normalize_date_to_module_function_rejects_garbage():
    with pytest.raises(ValueError):
        _normalize_date_to("2026-10-5T99:99")


# search_messages tests


async def test_search_messages_empty(messages_repo):
    """Test searching when no messages exist."""
    messages, total = await messages_repo.search_messages(SearchParams())
    assert messages == []
    assert total == 0


async def test_search_messages_all(messages_repo):
    """Test getting all messages."""
    await messages_repo.insert_messages_batch(
        [
            make_message(1, 100, "First"),
            make_message(1, 101, "Second"),
        ]
    )

    messages, total = await messages_repo.search_messages(SearchParams())
    assert len(messages) == 2
    assert total == 2


async def test_search_equivalent_tz_bounds_find_boundary_message(messages_repo):
    """Equivalent UTC/offset bounds return identical results; the exact
    boundary message survives --date-from, --date-to and their combination (#1666)."""
    await messages_repo.insert_message(
        make_message(
            1,
            200,
            "audit beta morning",
            date=datetime(2026, 10, 20, 10, 0, 0, tzinfo=timezone.utc),
        )
    )
    utc_bound = "2026-10-20T10:00:00+00:00"
    offset_bound = "2026-10-20T13:00:00+03:00"  # same instant as utc_bound
    for date_from, date_to in [
        (utc_bound, None),
        (offset_bound, None),
        (None, utc_bound),
        (None, offset_bound),
        (utc_bound, utc_bound),
        (offset_bound, offset_bound),
    ]:
        messages, total = await messages_repo.search_messages(
            SearchParams(query="morning", date_from=date_from, date_to=date_to)
        )
        assert total == 1, f"date_from={date_from!r} date_to={date_to!r}"
        assert messages[0].text == "audit beta morning"


async def test_search_messages_by_channel(messages_repo):
    """Test filtering by channel_id."""
    await messages_repo.insert_messages_batch(
        [
            make_message(1, 100, "Channel 1"),
            make_message(2, 100, "Channel 2"),
            make_message(1, 101, "Channel 1 again"),
        ]
    )

    messages, total = await messages_repo.search_messages(SearchParams(channel_id=1))
    assert len(messages) == 2
    assert total == 2
    assert all(m.channel_id == 1 for m in messages)


async def test_search_messages_by_topic(messages_repo):
    """Test filtering by topic_id."""
    await messages_repo.insert_messages_batch(
        [
            make_message(1, 100, "No topic", topic_id=None),
            make_message(1, 101, "Topic 5", topic_id=5),
            make_message(1, 102, "Topic 6", topic_id=6),
        ]
    )

    messages, total = await messages_repo.search_messages(SearchParams(topic_id=5))
    assert len(messages) == 1
    assert total == 1
    assert messages[0].topic_id == 5


async def test_search_messages_by_date_from(messages_repo):
    """Test filtering by date_from."""
    await messages_repo.insert_messages_batch(
        [
            make_message(1, 100, "Old", date=datetime(2026, 3, 10, tzinfo=timezone.utc)),
            make_message(1, 101, "New", date=datetime(2026, 3, 16, tzinfo=timezone.utc)),
        ]
    )

    messages, total = await messages_repo.search_messages(SearchParams(date_from="2026-03-15"))
    assert len(messages) == 1
    assert messages[0].text == "New"


async def test_search_messages_non_canonical_dates_match_canonical(messages_repo):
    """#1593: '2026-10-5' used to reach SQL as a raw string; lexicographic
    comparison dropped every date_from row and over-included date_to ones."""
    await messages_repo.insert_messages_batch(
        [
            make_message(1, 100, "Before", date=datetime(2026, 10, 1, tzinfo=timezone.utc)),
            make_message(1, 101, "On", date=datetime(2026, 10, 5, tzinfo=timezone.utc)),
            make_message(1, 102, "After", date=datetime(2026, 10, 12, tzinfo=timezone.utc)),
        ]
    )

    canonical_from, total_from = await messages_repo.search_messages(
        SearchParams(date_from="2026-10-05")
    )
    relaxed_from, total_relaxed = await messages_repo.search_messages(
        SearchParams(date_from="2026-10-5")
    )
    assert sorted(m.text for m in canonical_from) == ["After", "On"]
    assert total_relaxed == total_from
    assert sorted(m.text for m in relaxed_from) == sorted(m.text for m in canonical_from)

    canonical_to, _ = await messages_repo.search_messages(SearchParams(date_to="2026-10-05"))
    relaxed_to, _ = await messages_repo.search_messages(SearchParams(date_to="2026-10-5"))
    assert sorted(m.text for m in canonical_to) == ["Before", "On"]
    assert sorted(m.text for m in relaxed_to) == sorted(m.text for m in canonical_to)


async def test_search_messages_by_date_to(messages_repo):
    """Test filtering by date_to (inclusive)."""
    await messages_repo.insert_messages_batch(
        [
            make_message(1, 100, "Old", date=datetime(2026, 3, 10, tzinfo=timezone.utc)),
            make_message(1, 101, "New", date=datetime(2026, 3, 16, tzinfo=timezone.utc)),
        ]
    )

    # Should include messages up to 2026-03-10
    messages, total = await messages_repo.search_messages(SearchParams(date_to="2026-03-10"))
    assert len(messages) == 1
    assert messages[0].text == "Old"


async def test_search_messages_by_date_range(messages_repo):
    """Test filtering by date range."""
    await messages_repo.insert_messages_batch(
        [
            make_message(1, 100, "Before", date=datetime(2026, 3, 5, tzinfo=timezone.utc)),
            make_message(1, 101, "In range", date=datetime(2026, 3, 10, tzinfo=timezone.utc)),
            make_message(1, 102, "After", date=datetime(2026, 3, 20, tzinfo=timezone.utc)),
        ]
    )

    messages, total = await messages_repo.search_messages(SearchParams(date_from="2026-03-08", date_to="2026-03-15"))
    assert len(messages) == 1
    assert messages[0].text == "In range"


async def test_search_messages_by_min_length(messages_repo):
    """Test filtering by min_length."""
    await messages_repo.insert_messages_batch(
        [
            make_message(1, 100, "Short"),
            make_message(1, 101, "This is a longer message"),
        ]
    )

    messages, total = await messages_repo.search_messages(SearchParams(min_length=10))
    assert len(messages) == 1
    assert messages[0].text == "This is a longer message"


async def test_search_messages_by_max_length(messages_repo):
    """Test filtering by max_length."""
    await messages_repo.insert_messages_batch(
        [
            make_message(1, 100, "Short"),
            make_message(1, 101, "This is a longer message"),
        ]
    )

    messages, total = await messages_repo.search_messages(SearchParams(max_length=10))
    assert len(messages) == 1
    assert messages[0].text == "Short"


async def test_search_messages_length_bounds_are_inclusive(messages_repo):
    """A message exactly at min_length/max_length stays in the results (#1667)."""
    await messages_repo.insert_messages_batch(
        [
            make_message(1, 100, "abc"),
            make_message(1, 101, "abcde"),
            make_message(1, 102, "abcdefg"),
        ]
    )

    for params, expected in (
        (SearchParams(min_length=5), ["abcde", "abcdefg"]),
        (SearchParams(max_length=5), ["abc", "abcde"]),
        (SearchParams(min_length=5, max_length=5), ["abcde"]),
    ):
        messages, _total = await messages_repo.search_messages(params)
        assert sorted(m.text for m in messages) == expected


async def test_search_messages_pagination(messages_repo):
    """Test pagination with limit and offset."""
    for i in range(10):
        await messages_repo.insert_message(make_message(1, 100 + i, f"Message {i}"))

    # First page: total is a lower bound (offset + len) since #766, has_more
    # signals the next page instead of an exact COUNT.
    page = await messages_repo.search_messages(SearchParams(limit=3, offset=0))
    messages = page.messages
    assert len(messages) == 3
    assert page.total == 3
    assert page.has_more is True

    # Second page
    messages2, _ = await messages_repo.search_messages(SearchParams(limit=3, offset=3))
    assert len(messages2) == 3

    # Verify different messages
    ids1 = {m.message_id for m in messages}
    ids2 = {m.message_id for m in messages2}
    assert ids1.isdisjoint(ids2)


async def test_search_messages_excludes_filtered_channels(messages_repo, channels_repo):
    """Test that messages from filtered channels are excluded."""
    from tg_agent.models import Channel

    await channels_repo.add_channel(Channel(channel_id=1, title="Unfiltered"))
    await channels_repo.add_channel(Channel(channel_id=2, title="Filtered"))

    # Mark channel 2 as filtered
    channels = await channels_repo.get_channels()
    filtered_pk = next(c.id for c in channels if c.channel_id == 2)
    await channels_repo.set_channel_filtered(filtered_pk, True)

    await messages_repo.insert_messages_batch(
        [
            make_message(1, 100, "From unfiltered"),
            make_message(2, 100, "From filtered"),
        ]
    )

    messages, total = await messages_repo.search_messages(SearchParams())
    assert total == 1
    assert messages[0].channel_id == 1


async def test_search_messages_fts(messages_repo):
    """Test FTS search."""
    await messages_repo.insert_messages_batch(
        [
            make_message(1, 100, "Hello world"),
            make_message(1, 101, "Goodbye universe"),
            make_message(1, 102, "Hello again"),
        ]
    )

    messages, total = await messages_repo.search_messages(SearchParams(query="hello", is_fts=True))
    assert total == 2
    assert all("hello" in m.text.lower() for m in messages)


async def test_search_messages_plain_search(messages_repo):
    """Test plain text search (non-FTS)."""
    await messages_repo.insert_messages_batch(
        [
            make_message(1, 100, "Hello world"),
            make_message(1, 101, "Goodbye universe"),
        ]
    )

    # Plain search should still work via FTS with quoting
    messages, total = await messages_repo.search_messages(SearchParams(query="Hello", is_fts=False))
    assert total == 1


# _build_fts_match tests


def test_build_fts_match_fts_mode():
    """Test FTS match building in FTS mode."""
    result = MessagesRepository._build_fts_match("test query", is_fts=True)
    assert result == "test query"


def test_build_fts_match_plain_mode():
    """Test FTS match building in plain mode."""
    result = MessagesRepository._build_fts_match("test query", is_fts=False)
    assert result == '"test query"'


def test_build_fts_match_escapes_quotes():
    """Test that quotes are escaped in plain mode."""
    result = MessagesRepository._build_fts_match('test "quoted" query', is_fts=False)
    assert result == '"test ""quoted"" query"'


# count_fts_matches_for_query tests


async def test_count_fts_matches_for_query(messages_repo):
    """Test counting FTS matches for a search query."""
    sq = SearchQuery(interval_minutes=60, query="hello", is_fts=True)

    await messages_repo.insert_messages_batch(
        [
            make_message(1, 100, "Hello world"),
            make_message(1, 101, "Hello there"),
            make_message(1, 102, "Goodbye"),
        ]
    )

    count = await messages_repo.count_fts_matches_for_query(sq)
    assert count == 2


async def test_count_fts_matches_for_query_with_max_length(messages_repo):
    """Test counting FTS matches with max_length filter."""
    sq = SearchQuery(interval_minutes=60, query="hello", is_fts=True, max_length=15)

    await messages_repo.insert_messages_batch(
        [
            make_message(1, 100, "Hello world"),  # 11 chars
            make_message(1, 101, "Hello there, this is a very long message"),  # Too long
        ]
    )

    count = await messages_repo.count_fts_matches_for_query(sq)
    assert count == 1


async def test_count_fts_matches_for_query_with_exclude_patterns(messages_repo):
    """Test counting FTS matches with exclude patterns."""
    sq = SearchQuery(interval_minutes=60, query="hello", is_fts=True, exclude_patterns="spam")

    await messages_repo.insert_messages_batch(
        [
            make_message(1, 100, "Hello world"),
            make_message(1, 101, "Hello spam message"),
        ]
    )

    count = await messages_repo.count_fts_matches_for_query(sq)
    assert count == 1


async def test_count_fts_matches_for_query_with_chat_filter(messages_repo):
    """Test counting FTS matches restricted to selected chats."""
    sq = SearchQuery(interval_minutes=60, query="hello", is_fts=True, chat_filter="1")

    await messages_repo.insert_messages_batch(
        [
            make_message(1, 100, "Hello world"),
            make_message(2, 101, "Hello there"),
        ]
    )

    count = await messages_repo.count_fts_matches_for_query(sq)
    assert count == 1


# get_fts_daily_stats_for_query tests


async def test_get_fts_daily_stats_for_query(messages_repo):
    """Test getting daily FTS stats for a query."""
    sq = SearchQuery(interval_minutes=60, query="test", is_fts=True)

    today = datetime.now(timezone.utc)
    yesterday = today - timedelta(days=1)

    await messages_repo.insert_messages_batch(
        [
            make_message(1, 100, "test message", date=today),
            make_message(1, 101, "test again", date=today),
            make_message(1, 102, "test yesterday", date=yesterday),
        ]
    )

    stats = await messages_repo.get_fts_daily_stats_for_query(sq, days=7)
    assert len(stats) >= 1
    assert all(hasattr(s, "day") and hasattr(s, "count") for s in stats)


# get_fts_daily_stats_batch tests


async def test_get_fts_daily_stats_batch(messages_repo):
    """Test batch FTS daily stats."""
    sq1 = SearchQuery(interval_minutes=60, id=1, query="hello", is_fts=True)
    sq2 = SearchQuery(interval_minutes=60, id=2, query="world", is_fts=True)

    await messages_repo.insert_messages_batch(
        [
            make_message(1, 100, "Hello world"),
            make_message(1, 101, "Hello again"),
        ]
    )

    result = await messages_repo.get_fts_daily_stats_batch([sq1, sq2], days=7)

    assert 1 in result
    assert 2 in result


async def test_get_fts_daily_stats_batch_with_chat_filter(messages_repo):
    """Test batch FTS daily stats respects chat filters per query."""
    sq1 = SearchQuery(interval_minutes=60, id=1, query="hello", is_fts=True, chat_filter="10")
    sq2 = SearchQuery(interval_minutes=60, id=2, query="hello", is_fts=True, chat_filter="20")

    await messages_repo.insert_messages_batch(
        [
            make_message(10, 100, "Hello one"),
            make_message(20, 101, "Hello two"),
        ]
    )

    result = await messages_repo.get_fts_daily_stats_batch([sq1, sq2], days=7)

    assert sum(s.count for s in result[1]) == 1
    assert sum(s.count for s in result[2]) == 1


async def test_get_fts_daily_stats_batch_empty(messages_repo):
    """Test batch FTS stats with empty list."""
    result = await messages_repo.get_fts_daily_stats_batch([], days=7)
    assert result == {}


# validate_fts_query tests


async def test_validate_fts_query_refuses_what_fts5_cannot_parse(messages_repo):
    """An operator without its right side is refused with SQLite's own reason; a finished query passes (#2027)."""
    with pytest.raises(ValueError, match="invalid FTS5 query: fts5: syntax error"):
        await messages_repo.validate_fts_query("qaorchid AND")

    await messages_repo.validate_fts_query("qaorchid AND qairis")


async def test_validate_fts_query_without_index_has_nothing_to_check(messages_repo, monkeypatch):
    """No FTS5 index means the quoted LIKE fallback, which parses nothing: any text is accepted (#2027)."""
    monkeypatch.setattr(messages_repo, "_fts_available", False)

    await messages_repo.validate_fts_query("qaorchid AND")


# delete_messages_for_channel tests


async def test_delete_messages_for_channel(messages_repo):
    """Test deleting all messages for a channel."""
    await messages_repo.insert_messages_batch(
        [
            make_message(1, 100, "Channel 1"),
            make_message(1, 101, "Channel 1"),
            make_message(2, 100, "Channel 2"),
        ]
    )

    count = await messages_repo.delete_messages_for_channel(1)
    assert count == 2

    _, total = await messages_repo.search_messages(SearchParams())
    assert total == 1


async def test_delete_messages_for_channel_nonexistent(messages_repo):
    """Test deleting messages for non-existent channel."""
    count = await messages_repo.delete_messages_for_channel(999)
    assert count == 0


# get_stats tests


async def test_get_stats(messages_repo, channels_repo):
    """Test getting database stats."""
    from tg_agent.database.repositories.accounts import AccountsRepository
    from tg_agent.database.repositories.search_queries import SearchQueriesRepository
    from tg_agent.models import Account, Channel

    accounts_repo = AccountsRepository(
        messages_repo._db,
        session_cipher=SessionCipher("test-session-encryption-key"),
        database=messages_repo._database,
    )
    queries_repo = SearchQueriesRepository(messages_repo._db, database=messages_repo._database)

    # Add some data
    await accounts_repo.add_account(Account(phone="+123", session_string="s1"))
    await channels_repo.add_channel(Channel(channel_id=1, title="Test"))
    await messages_repo.insert_message(make_message(1, 100, "Test"))
    await queries_repo.add(SearchQuery(interval_minutes=60, query="test"))

    stats = await messages_repo.get_stats()
    assert stats["accounts"] == 1
    assert stats["channels"] == 1
    assert stats["messages"] == 1
    assert stats["search_queries"] == 1


async def test_get_stats_empty(messages_repo):
    """Test getting stats from empty database."""
    stats = await messages_repo.get_stats()
    assert stats["accounts"] == 0
    assert stats["channels"] == 0
    assert stats["messages"] == 0
    assert stats["search_queries"] == 0


# get_recent_for_channels tests
# Regression: join must be m.channel_id = c.channel_id, NOT c.id.
# Using c.id would silently return 0 for any channel whose DB pk differs
# from its Telegram channel_id — which broke react pipelines dry-run-count.


async def test_get_recent_for_channels_joins_on_channel_id_not_pk(
    messages_repo, channels_repo
):
    """Ensure join uses Telegram channel_id — would fail if joined on c.id."""
    from tg_agent.models import Channel

    # Seed a few dummy channels first so the target channel gets pk > 1,
    # making the bug deterministic (pk 3 ≠ channel_id 2900000103).
    await channels_repo.add_channel(Channel(channel_id=1001, title="Dummy 1"))
    await channels_repo.add_channel(Channel(channel_id=1002, title="Dummy 2"))
    target_pk = await channels_repo.add_channel(
        Channel(channel_id=2900000103, title="Example Community")
    )
    assert target_pk != 2900000103  # pk ≠ channel_id → the bug's trigger

    now = datetime.now(timezone.utc)
    await messages_repo.insert_message(
        make_message(channel_id=2900000103, message_id=1, text="fresh", date=now)
    )
    await messages_repo.insert_message(
        make_message(
            channel_id=2900000103,
            message_id=2,
            text="old",
            date=now - timedelta(hours=48),
        )
    )

    rows = await messages_repo.get_recent_for_channels([2900000103], since_hours=24)
    assert len(rows) == 1
    assert rows[0].text == "fresh"


async def test_get_recent_for_channels_empty_ids(messages_repo):
    """Empty channel_ids returns [] without hitting the DB."""
    assert await messages_repo.get_recent_for_channels([], since_hours=24) == []


async def test_has_messages_since_counts_what_the_collector_read_past(messages_repo):
    """Whether a channel holds a post dated at or after a moment and below its
    cursor (#2164): what a regular pass stored — not a post above the cursor,
    where only a search could have left it."""
    since = datetime(2026, 6, 1, tzinfo=timezone.utc)
    await messages_repo.insert_messages_batch(
        [
            make_message(channel_id=2900000103, message_id=1, text="before", date=since - timedelta(seconds=1)),
            make_message(channel_id=2900000103, message_id=2, text="at", date=since),
        ]
    )

    assert not await messages_repo.has_messages_since(2900000103, since, up_to=1)
    assert await messages_repo.has_messages_since(2900000103, since, up_to=2)
    assert not await messages_repo.has_messages_since(2900000103, since + timedelta(seconds=1), up_to=2)
    assert not await messages_repo.has_messages_since(99999, since, up_to=2)


# premium_search_query tag + cleanup tests


async def _premium_tag(messages_repo, channel_id: int, message_id: int) -> str | None:
    cur = await messages_repo._db.execute(
        "SELECT premium_search_query FROM messages WHERE channel_id = ? AND message_id = ?",
        (channel_id, message_id),
    )
    row = await cur.fetchone()
    return row[0] if row else None


async def test_insert_batch_tags_new_rows_with_premium_search_query(messages_repo):
    """Premium search tags freshly inserted rows with the query string."""
    msgs = [make_message(10, 1, "a"), make_message(10, 2, "b")]
    inserted = await messages_repo.insert_messages_batch(msgs, premium_search_query="тест")
    assert inserted == 2
    assert await _premium_tag(messages_repo, 10, 1) == "тест"
    assert await _premium_tag(messages_repo, 10, 2) == "тест"


async def test_insert_batch_without_query_leaves_tag_null(messages_repo):
    """A normal batch insert (no query) leaves premium_search_query NULL."""
    await messages_repo.insert_messages_batch([make_message(11, 1, "a")])
    assert await _premium_tag(messages_repo, 11, 1) is None


async def test_premium_tag_not_applied_to_pre_existing_messages(messages_repo):
    """INSERT OR IGNORE skips existing rows, so a later search never tags user data."""
    # Pre-existing user message (e.g. collected by the worker), no tag.
    await messages_repo.insert_message(make_message(12, 1, "collected by user"))
    assert await _premium_tag(messages_repo, 12, 1) is None

    # A Premium search returns the same message_id; it must NOT overwrite the row.
    inserted = await messages_repo.insert_messages_batch(
        [make_message(12, 1, "from search"), make_message(12, 2, "new from search")],
        premium_search_query="тест",
    )
    assert inserted == 1  # only the genuinely new row was inserted
    assert await _premium_tag(messages_repo, 12, 1) is None  # user row untouched
    assert await _premium_tag(messages_repo, 12, 2) == "тест"  # new row tagged


async def test_normal_collection_clears_stale_premium_tag(messages_repo):
    """A cache row becomes user data once normal collection sees the same message."""
    await messages_repo.insert_messages_batch(
        [make_message(12, 3, "from premium search")],
        premium_search_query="тест",
    )
    assert await _premium_tag(messages_repo, 12, 3) == "тест"

    inserted = await messages_repo.insert_messages_batch(
        [make_message(12, 3, "collected by worker")]
    )
    assert inserted == 0
    assert await _premium_tag(messages_repo, 12, 3) is None

    assert await messages_repo.delete_premium_search_results("тест") == 0
    cur = await messages_repo._db.execute(
        "SELECT text FROM messages WHERE channel_id = ? AND message_id = ?",
        (12, 3),
    )
    row = await cur.fetchone()
    assert row is not None


async def test_collection_write_clears_tag_a_concurrent_search_wrote_in_its_window(tmp_path):
    """#2415 review: the prefetch can go stale against a concurrent live search.

    Two connections on one file. The collection write prefetches existing keys
    (sees nothing), a live search on the second connection commits its tagged
    row inside that window, and only then the collection INSERT runs. INSERT
    OR IGNORE skipped the row and the prefetch-driven refresh never saw the
    key, so the row kept the search tag and `--purge-cache` deleted a
    collected post. The collection write now clears the tag in the same
    transaction as the insert, so the post survives the purge.
    """
    from tg_agent.database import Database

    db_path = str(tmp_path / "race.db")
    collection_db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    search_db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    try:
        await collection_db.initialize()
        await search_db.initialize()
        collection_repo = MessagesRepository(collection_db.db, database=collection_db)
        search_repo = MessagesRepository(search_db.db, database=search_db)

        original_prefetch = collection_repo._existing_message_keys

        async def prefetch_then_concurrent_search(messages):
            keys = await original_prefetch(messages)
            # The live search lands between the prefetch and the INSERT.
            await search_repo.insert_messages_batch(
                [make_message(21, 1, "search hit")], premium_search_query="тест"
            )
            return keys

        with pytest.MonkeyPatch.context() as mp:
            mp.setattr(
                collection_repo, "_existing_message_keys", prefetch_then_concurrent_search
            )
            inserted = await collection_repo.insert_messages_batch(
                [make_message(21, 1, "collected by worker")]
            )

        assert inserted == 0  # the row already existed; the conflict de-tagged it
        assert await _premium_tag(collection_repo, 21, 1) is None
        # The collected post survives the purge that removes the search's hits.
        assert await search_repo.delete_premium_search_results("тест") == 0
        cur = await collection_repo._db.execute(
            "SELECT text FROM messages WHERE channel_id = ? AND message_id = ?",
            (21, 1),
        )
        assert (await cur.fetchone())[0] == "search hit"
    finally:
        await search_db.close()
        await collection_db.close()


async def test_delete_premium_search_results_removes_only_tagged(messages_repo):
    """Cleanup deletes only rows tagged with the query, leaving everything else."""
    await messages_repo.insert_message(make_message(13, 1, "user data with тест inside"))
    await messages_repo.insert_messages_batch(
        [make_message(13, 2, "search hit"), make_message(14, 1, "search hit 2")],
        premium_search_query="тест",
    )
    await messages_repo.insert_messages_batch(
        [make_message(15, 1, "other search")], premium_search_query="другое"
    )

    deleted = await messages_repo.delete_premium_search_results("тест")
    assert deleted == 2

    # Tagged-by-"тест" rows gone; user row and the "другое" row survive.
    assert await _premium_tag(messages_repo, 13, 2) is None
    assert await _premium_tag(messages_repo, 14, 1) is None
    cur = await messages_repo._db.execute("SELECT channel_id, message_id FROM messages ORDER BY channel_id, message_id")
    remaining = {(r[0], r[1]) for r in await cur.fetchall()}
    assert remaining == {(13, 1), (15, 1)}


async def test_delete_premium_search_results_no_match_returns_zero(messages_repo):
    """Purging an unknown query deletes nothing and reports zero."""
    await messages_repo.insert_message(make_message(16, 1, "untagged"))
    assert await messages_repo.delete_premium_search_results("nothing") == 0
    cur = await messages_repo._db.execute("SELECT COUNT(*) FROM messages")
    assert (await cur.fetchone())[0] == 1


# search_messages page contract (#766): no exact COUNT, LIMIT N+1 / has_more


async def test_search_messages_has_more_true_when_results_exceed_limit(messages_repo):
    """LIMIT N+1 probe: more rows than the limit → has_more=True, total is a lower bound."""
    for i in range(3):
        await messages_repo.insert_message(make_message(1, 100 + i, f"hello {i}"))

    page = await messages_repo.search_messages(SearchParams(limit=2))

    assert len(page.messages) == 2
    assert page.has_more is True
    assert page.total == 2  # offset + len(messages): lower bound, not an exact COUNT


async def test_search_messages_has_more_false_on_last_page(messages_repo):
    """On the last page total == offset + len(messages) is exact."""
    for i in range(3):
        await messages_repo.insert_message(make_message(1, 100 + i, f"hello {i}"))

    page = await messages_repo.search_messages(SearchParams(limit=2, offset=2))

    assert len(page.messages) == 1
    assert page.has_more is False
    assert page.total == 3


async def test_search_messages_tuple_unpacking_still_works(messages_repo):
    """Legacy `messages, total = ...` unpacking must keep working (#766)."""
    await messages_repo.insert_message(make_message(1, 100, "hello"))

    messages, total = await messages_repo.search_messages(SearchParams())

    assert len(messages) == 1
    assert total == 1


async def test_search_messages_does_not_execute_count(messages_repo, monkeypatch):
    """The expensive COUNT(*) is gone from all three branches (#766):
    FTS, LIKE fallback and the empty-query browse."""
    for i in range(3):
        await messages_repo.insert_message(make_message(1, 100 + i, f"hello {i}"))

    executed: list[str] = []
    orig_execute = messages_repo._db.execute

    async def spy(sql, *args, **kwargs):
        executed.append(sql)
        return await orig_execute(sql, *args, **kwargs)

    monkeypatch.setattr(messages_repo._db, "execute", spy)

    if messages_repo._fts_available:
        await messages_repo.search_messages(SearchParams(query="hello", limit=2))
    monkeypatch.setattr(messages_repo, "_fts_available", False)
    await messages_repo.search_messages(SearchParams(query="hello", limit=2))
    await messages_repo.search_messages(SearchParams(limit=2))

    counts = [sql for sql in executed if "count(" in sql.lower()]
    assert not counts, f"COUNT query still executed: {counts}"


# insert_messages_batch assertion killers (mutmut survivor triage, 12.10.26):
# each test pins a behavior a surviving mutation silently broke.


async def test_insert_messages_batch_persists_forward_from_channel_id(messages_repo, db):
    """Батч-вставка сохраняет forward_from_channel_id — данные cross-channel citations."""
    msg = make_message(1, 100, forward_from_channel_id=-1001234)
    await messages_repo.insert_messages_batch([msg])
    cur = await db.execute(
        "SELECT forward_from_channel_id FROM messages WHERE channel_id = 1 AND message_id = 100"
    )
    row = await cur.fetchone()
    assert row is not None
    assert row["forward_from_channel_id"] == -1001234


async def test_insert_messages_batch_reactions_survive_neighbor_without_reactions(messages_repo, db):
    """Реакции позднего сообщения не теряются, если раньше в партии есть сообщение без реакций."""
    plain = make_message(1, 200, text="no reactions here")
    with_reactions = make_message(1, 201, reactions_json='[{"emoji": "🔥", "count": 3}]')
    await messages_repo.insert_messages_batch([plain, with_reactions])
    cur = await db.execute(
        "SELECT emoji, count FROM message_reactions WHERE channel_id = 1 AND message_id = 201"
    )
    rows = await cur.fetchall()
    assert [(r["emoji"], r["count"]) for r in rows] == [("🔥", 3)]


async def test_insert_messages_batch_generic_failure_raises_for_a_collection_write(
    messages_repo, monkeypatch
):
    """Сбой коллекционной записи (не DatabaseBusyError) выходит исключением
    (#2415 review): строки могли уже существовать — их записал параллельный
    живой поиск — и `return 0` позволил бы верификации по ID пройти поверх
    откатанного снятия тега, а курсору — проехать над строками, которые
    `--purge-cache` затем удалит."""
    import contextlib

    @contextlib.asynccontextmanager
    async def boom_transaction():
        class BoomConn:
            async def executemany(self, sql, data):
                raise ValueError("disk on fire")

        yield BoomConn()

    monkeypatch.setattr(messages_repo._database, "transaction", boom_transaction)
    with pytest.raises(ValueError, match="disk on fire"):
        await messages_repo.insert_messages_batch([make_message(1, 300)])


async def test_insert_messages_batch_generic_failure_returns_zero_for_a_search_write(
    messages_repo, monkeypatch
):
    """Сбой поисковой вставки (не DatabaseBusyError) по-прежнему возвращает 0 —
    вызывающий не видит ложный успех, а тегам ничто не угрожает."""

    async def boom(sql, data):
        raise ValueError("disk on fire")

    monkeypatch.setattr(messages_repo._database, "executemany_write", boom)
    result = await messages_repo.insert_messages_batch(
        [make_message(1, 301)], premium_search_query="тест"
    )
    assert result == 0


async def test_insert_messages_batch_negative_rowcount_falls_back_to_batch_len(messages_repo, monkeypatch):
    """rowcount < 0 от драйвера заменяется на len(messages), а не возвращается как -1."""
    import contextlib
    from types import SimpleNamespace

    @contextlib.asynccontextmanager
    async def negative_rowcount_transaction():
        cursor = SimpleNamespace(rowcount=-1)

        class FakeConn:
            async def executemany(self, sql, data):
                return cursor

            async def execute(self, sql, params=()):
                return None

        yield FakeConn()

    monkeypatch.setattr(messages_repo._database, "transaction", negative_rowcount_transaction)
    result = await messages_repo.insert_messages_batch(
        [make_message(1, 400), make_message(1, 401)]
    )
    assert result == 2


def test_normalize_username_preserves_leading_x():
    """lstrip('@') снимает только '@': ведущие буквы имени не трогаются."""
    assert _normalize_username("@Xavier") == "Xavier"
