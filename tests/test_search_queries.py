from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest

from tg_agent.database.bundles import SearchQueryBundle
from tg_agent.models import Channel, Message, SearchQuery
from tg_agent.services.notification_matcher import message_matches_query
from tg_agent.services.search_query_service import SearchQueryService


@pytest.fixture
def bundle(db):
    return SearchQueryBundle.from_database(db)


@pytest.fixture
def svc(bundle):
    return SearchQueryService(bundle)


async def _insert_messages(db, texts, channel_id=100, base_date=None, username=None):
    """Helper: add a channel and insert messages with given texts."""
    if base_date is None:
        base_date = datetime.now(timezone.utc)
    ch = Channel(channel_id=channel_id, title="test", username=username)
    await db.repos.channels.add_channel(ch)
    for i, text in enumerate(texts):
        msg = Message(
            channel_id=channel_id,
            message_id=i + 1,
            text=text,
            date=base_date + timedelta(seconds=i),
        )
        await db.repos.messages.insert_message(msg)


@pytest.mark.anyio
async def test_add_and_list(svc):
    sq_id = await svc.add("аренда квартир", 30)
    assert sq_id > 0

    items = await svc.list_queries()
    assert len(items) == 1
    assert items[0].query == "аренда квартир"
    assert items[0].interval_minutes == 30


@pytest.mark.anyio
async def test_toggle(svc):
    sq_id = await svc.add("query", 60)
    items = await svc.list_queries()
    assert items[0].is_active is True

    await svc.toggle(sq_id)
    items = await svc.list_queries()
    assert items[0].is_active is False


@pytest.mark.anyio
async def test_delete(svc):
    sq_id = await svc.add("query", 60)
    await svc.delete(sq_id)
    items = await svc.list_queries()
    assert len(items) == 0


@pytest.mark.anyio
async def test_record_stat_and_daily_stats(bundle, svc):
    sq_id = await svc.add("query", 60)
    await bundle.record_stat(sq_id, 42)
    stats = await svc.get_daily_stats(sq_id, days=30)
    assert len(stats) == 1
    assert stats[0].count == 42


@pytest.mark.anyio
async def test_record_stat_deduplication(bundle, svc):
    sq_id = await svc.add("query", 60)
    await bundle.record_stat(sq_id, 10)
    await bundle.record_stat(sq_id, 20)
    stats = await svc.get_daily_stats(sq_id, days=30)
    assert len(stats) == 1
    assert stats[0].count == 20  # overwritten, not accumulated


@pytest.mark.anyio
async def test_get_with_stats_from_fts(svc, bundle, db):
    await _insert_messages(db, ["hello world", "hello again", "goodbye"])

    await svc.add("hello", 60)
    # Also add a non-tracking query to ensure it gets empty stats
    await svc.add("goodbye", 60, track_stats=False)

    items = await svc.get_with_stats()
    assert len(items) == 2
    # "hello" matches 2 messages
    hello_item = next(i for i in items if i["query"].query == "hello")
    assert hello_item["total_30d"] == 2
    assert len(hello_item["daily_stats"]) >= 1
    # non-tracking query should have empty stats
    goodbye_item = next(i for i in items if i["query"].query == "goodbye")
    assert goodbye_item["total_30d"] == 0
    assert goodbye_item["daily_stats"] == []


@pytest.mark.anyio
async def test_get_last_recorded_at_all(bundle):
    repo = bundle.search_queries
    sq = SearchQuery(query="test", interval_minutes=60)
    sq_id = await repo.add(sq)
    await repo.record_stat(sq_id, 5)

    result = await repo.get_last_recorded_at_all()
    assert sq_id in result
    assert result[sq_id] is not None


@pytest.mark.anyio
async def test_fts_daily_stats_groups_by_day(bundle, db):
    now = datetime.now(timezone.utc)
    yesterday = now - timedelta(days=1)
    ch = Channel(channel_id=200, title="ch")
    await db.repos.channels.add_channel(ch)
    # 2 messages today, 1 yesterday
    for i, (text, dt) in enumerate(
        [
            ("alpha one", now),
            ("alpha two", now),
            ("alpha old", yesterday),
        ]
    ):
        msg = Message(channel_id=200, message_id=i + 1, text=text, date=dt)
        await db.repos.messages.insert_message(msg)

    sq = SearchQuery(query="alpha", interval_minutes=60)
    sq_id = await bundle.add(sq)
    sq = await bundle.get_by_id(sq_id)
    stats = await bundle.get_fts_daily_stats_for_query(sq, days=30)
    assert len(stats) == 2
    total = sum(s.count for s in stats)
    assert total == 3


@pytest.mark.anyio
async def test_run_once_counts_today_only(svc, db):
    now = datetime.now(timezone.utc)
    old = now - timedelta(days=5)
    await _insert_messages(db, ["target msg"], channel_id=300, base_date=now)
    ch2 = Channel(channel_id=301, title="ch2")
    await db.repos.channels.add_channel(ch2)
    msg = Message(channel_id=301, message_id=1, text="target old", date=old)
    await db.repos.messages.insert_message(msg)

    sq_id = await svc.add("target", 60)
    count = await svc.run_once(sq_id)
    # run_once uses days=1, so only today's message counts
    assert count == 1


@pytest.mark.anyio
async def test_update_query(svc):
    sq_id = await svc.add("original", 60)
    result = await svc.update(
        sq_id,
        "updated",
        30,
        is_regex=True,
        notify_on_collect=True,
        track_stats=False,
    )
    assert result is True

    sq = await svc.get(sq_id)
    assert sq.query == "updated"
    assert sq.interval_minutes == 30
    assert sq.is_regex is True
    assert sq.notify_on_collect is True
    assert sq.track_stats is False


@pytest.mark.anyio
async def test_update_nonexistent(svc):
    result = await svc.update(999, "q", 60)
    assert result is False


@pytest.mark.anyio
async def test_fts_daily_stats_day_boundary(bundle, db):
    # Issue #1665 class: messages on the boundary date but chronologically
    # older than the window must not be counted (ISO 'T' dates compared
    # against a space-separated datetime('now') boundary).
    now = datetime.now(timezone.utc)
    window_start = now - timedelta(days=1)
    midnight = datetime.combine(
        window_start.date(), datetime.min.time(), tzinfo=timezone.utc
    )
    ch = Channel(channel_id=200, title="ch")
    await db.repos.channels.add_channel(ch)
    for i, (text, dt) in enumerate(
        [
            ("alpha fresh", now - timedelta(hours=1)),
            ("alpha boundary midnight", midnight),
            ("alpha boundary minute", window_start - timedelta(minutes=1)),
        ]
    ):
        msg = Message(channel_id=200, message_id=i + 1, text=text, date=dt)
        await db.repos.messages.insert_message(msg)

    sq = SearchQuery(query="alpha", interval_minutes=60)
    sq_id = await bundle.add(sq)
    sq = await bundle.get_by_id(sq_id)

    stats = await bundle.get_fts_daily_stats_for_query(sq, days=1)
    assert len(stats) == 1
    assert stats[0].count == 1

    batch = await bundle.get_fts_daily_stats_batch([sq], days=1)
    assert len(batch[sq_id]) == 1
    assert batch[sq_id][0].count == 1


@pytest.mark.anyio
async def test_fts_boolean_query(bundle, db):
    """FTS5 boolean query with OR/AND should match correctly."""
    await _insert_messages(
        db,
        [
            "аренда мотобайк на месяц",
            "продажа скутер недорого",
            "снять байк в Пхукете",
            "ремонт велосипеда",
        ],
    )
    sq = SearchQuery(query="(байк OR мотобайк OR скутер) AND (аренда OR снять)", is_fts=True, interval_minutes=60)
    sq_id = await bundle.add(sq)
    sq = await bundle.get_by_id(sq_id)
    count = await bundle.count_fts_matches_for_query(sq)
    # "аренда мотобайк" and "снять байк" match; "продажа скутер" has no rent word
    assert count == 2


@pytest.mark.anyio
async def test_exclude_patterns(bundle, db):
    """Exclude patterns should filter out matching messages."""
    await _insert_messages(
        db,
        [
            "аренда байка дешево",
            "аренда байка СПАМ реклама",
            "аренда байка нормальное объявление",
        ],
    )
    sq = SearchQuery(query="аренда", exclude_patterns="СПАМ\nреклама", interval_minutes=60)
    sq_id = await bundle.add(sq)
    sq = await bundle.get_by_id(sq_id)
    count = await bundle.count_fts_matches_for_query(sq)
    # "СПАМ реклама" message excluded (contains both patterns, but one is enough)
    assert count == 2


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("texts", "exclude", "kept"),
    [
        # LIKE read the underscore as "any character" (#2047).
        (["release build_prod ready", "release build-prod ready"], "build_prod", ["release build-prod ready"]),
        (["gain 100%", "gain 100 percent"], "100%", ["gain 100 percent"]),
        # LIKE folds case for ASCII only.
        (["Спам здесь", "чисто"], "спам", ["чисто"]),
        (["SPAM here", "clean"], "spam", ["clean"]),
        # A pattern is a literal: the search used to strip a trailing star.
        (["ad* literal", "an ad", "clean"], "ad*", ["an ad", "clean"]),
        # Several patterns: one match is enough.
        (["spam offer", "ads offer", "clean"], "spam\nads", ["clean"]),
        # Blank lines are not patterns.
        (["anything", "clean"], "\n  \n", ["anything", "clean"]),
    ],
)
async def test_exclusion_is_the_same_for_search_and_notifications(db, texts, exclude, kept):
    """One stored exclusion, one meaning for the saved-query search and the notification matcher."""
    await _insert_messages(db, [f"hit {text}" for text in texts])
    sq = SearchQuery(query="hit", exclude_patterns=exclude, interval_minutes=60)
    expected = {i + 1 for i, text in enumerate(texts) if text in kept}

    found, total = await db.repos.messages.search_messages_for_query(sq, limit=10)
    assert {m.message_id for m in found} == expected
    assert total == len(expected)

    collected = [
        Message(channel_id=100, message_id=i + 1, text=f"hit {text}", date=datetime.now(timezone.utc))
        for i, text in enumerate(texts)
    ]
    assert {m.message_id for m in collected if message_matches_query(sq, m)} == expected


@pytest.mark.anyio
async def test_max_length_filter(bundle, db):
    """max_length should filter out messages with text >= max_length."""
    await _insert_messages(
        db,
        [
            "short",
            "a" * 500,
        ],
    )
    sq = SearchQuery(query="short OR " + "a" * 10, is_fts=True, max_length=100, interval_minutes=60)
    sq_id = await bundle.add(sq)
    sq = await bundle.get_by_id(sq_id)
    stats = await bundle.get_fts_daily_stats_for_query(sq, days=30)
    total = sum(s.count for s in stats)
    assert total == 1  # only "short" passes length filter


@pytest.mark.anyio
async def test_chat_filter_limits_fts_stats(bundle, db):
    await _insert_messages(db, ["target in one"], channel_id=401)
    await _insert_messages(db, ["target in two"], channel_id=402)

    sq = SearchQuery(query="target", chat_filter="401", interval_minutes=60)
    sq_id = await bundle.add(sq)
    sq = await bundle.get_by_id(sq_id)
    stats = await bundle.get_fts_daily_stats_for_query(sq, days=30)

    assert sum(s.count for s in stats) == 1


@pytest.mark.anyio
async def test_chat_filter_tme_s_link_limits_fts_stats(bundle, db):
    await _insert_messages(db, ["target in public"], channel_id=405, username="public_chat")
    await _insert_messages(db, ["target in other"], channel_id=406, username="other_chat")

    sq = SearchQuery(query="target", chat_filter="https://t.me/s/public_chat/123", interval_minutes=60)
    sq_id = await bundle.add(sq)
    sq = await bundle.get_by_id(sq_id)
    stats = await bundle.get_fts_daily_stats_for_query(sq, days=30)

    assert sum(s.count for s in stats) == 1


@pytest.mark.anyio
async def test_validate_chat_filter_tme_s_link_resolves_channel(svc, db):
    await db.repos.channels.add_channel(Channel(channel_id=407, title="Public", username="public_chat"))

    validation = await svc.validate_chat_filter("https://t.me/s/public_chat/123")

    assert validation.invalid_tokens == ()
    assert validation.unknown_tokens == ()
    assert validation.matched_channel_ids == (407,)


@pytest.mark.anyio
async def test_unknown_chat_filter_matches_nothing(bundle, db):
    await _insert_messages(db, ["target in one"], channel_id=411)

    sq = SearchQuery(query="target", chat_filter="definitely_unknown", interval_minutes=60)
    sq_id = await bundle.add(sq)
    sq = await bundle.get_by_id(sq_id)
    stats = await bundle.get_fts_daily_stats_for_query(sq, days=30)

    assert sum(s.count for s in stats) == 0


@pytest.mark.anyio
@pytest.mark.parametrize(
    "chat_filter",
    [
        "1234567890",
        # The form docs/features/search.md documents: the same channel, marked.
        "-1001234567890",
        "@somechannel",
        "https://t.me/c/1234567890/1",
    ],
)
async def test_each_form_of_the_chat_id_filters_to_that_channel(svc, bundle, db, chat_filter):
    """One channel spelled four ways: the search, the stats, the validation and the
    notification matcher all take it as that channel (#2029).

    The marked ``-100…`` form was kept as typed: it matched no stored id, so the
    query found nothing while ``add`` only warned "не найдены"."""
    await _insert_messages(db, ["target here"], channel_id=1234567890, username="somechannel")
    await _insert_messages(db, ["target elsewhere"], channel_id=1234567891, username="otherchannel")

    sq_id = await svc.add("target", 60, chat_filter=chat_filter)
    sq = await bundle.get_by_id(sq_id)

    # Which channel was found, not only how much: the other channel's message
    # carries the word too.
    found, total = await db.repos.messages.search_messages_for_query(sq, limit=10)
    assert [m.channel_id for m in found] == [1234567890]
    assert total == 1
    assert await svc.run_once(sq_id) == 1
    item = (await svc.get_with_stats())[0]
    assert (item["total_30d"], item["chat_filter_channel_id"], item["chat_filter_warnings"]) == (
        1,
        1234567890,
        "",
    )

    validation = await svc.validate_chat_filter(chat_filter)
    assert validation.unknown_tokens == ()
    assert validation.invalid_tokens == ()
    assert validation.matched_channel_ids == (1234567890,)

    channels = await db.get_channels()
    now = datetime.now(timezone.utc)
    own = Message(channel_id=1234567890, message_id=1, text="target here", date=now)
    foreign = Message(channel_id=1234567891, message_id=1, text="target here", date=now)
    assert message_matches_query(sq, own, channels)
    assert not message_matches_query(sq, foreign, channels)


@pytest.mark.anyio
async def test_a_marked_id_the_store_does_not_know_is_still_unknown(svc, db):
    """The form is accepted, not every id: next to a known marked id an unknown one
    is still reported "не найдены" — a mistyped ``-100…`` must not pass in silence (#2029)."""
    await db.repos.channels.add_channel(Channel(channel_id=1234567890, title="Known"))

    validation = await svc.validate_chat_filter("-1001234567890, -1001234567892")

    assert validation.matched_channel_ids == (1234567890,)
    assert validation.unknown_tokens == ("-1001234567892",)


@pytest.mark.anyio
async def test_fts_collector_matching():
    """Test the _fts_query_matches function."""
    from tg_agent.services.notification_matcher import _fts_query_matches

    assert _fts_query_matches(
        "(байк OR мотобайк) AND (аренда OR снять)",
        "хочу снять байк на неделю",
    )
    assert not _fts_query_matches(
        "(байк OR мотобайк) AND (аренда OR снять)",
        "продажа байка",
    )
    assert _fts_query_matches("аренда квартир", "аренда квартир в центре")
    assert not _fts_query_matches("аренда квартир", "продажа домов")


@pytest.mark.anyio
async def test_fts_query_matches_wildcards():
    """Test _fts_query_matches handles FTS5 trailing wildcards."""
    from tg_agent.services.notification_matcher import _fts_query_matches

    # Single wildcard term
    assert _fts_query_matches("байк*", "аренда байка на день")
    assert _fts_query_matches("байк*", "байки в аренду")
    assert not _fts_query_matches("байк*", "аренда машины")

    # Full user query with wildcards in both AND groups
    query = "(байк* OR мотобайк* OR мотоцикл* OR скутер*) AND (аренд* OR сня* OR взя*)"
    assert _fts_query_matches(query, "хочу снять байк на неделю")
    assert _fts_query_matches(query, "аренда мотоцикла в Бали")
    assert _fts_query_matches(query, "взять скутер напрокат")
    assert not _fts_query_matches(query, "продажа байка")
    assert not _fts_query_matches(query, "аренда квартиры")

    # Simple wildcard
    assert _fts_query_matches("джомтьен*", "пляж джомтьена")
    assert not _fts_query_matches("джомтьен*", "паттайя центр")

    # Bare wildcard should not match everything
    assert not _fts_query_matches("* AND байк*", "аренда квартиры")


@pytest.mark.anyio
async def test_exclude_patterns_list_property():
    sq = SearchQuery(query="test", exclude_patterns="foo\nbar\n  baz  \n\n", interval_minutes=60)
    assert sq.exclude_patterns_list == ["foo", "bar", "baz"]

    sq2 = SearchQuery(query="test", exclude_patterns="", interval_minutes=60)
    assert sq2.exclude_patterns_list == []


@pytest.mark.anyio
async def test_interval_minutes_validation():
    with pytest.raises(ValueError):
        SearchQuery(query="q", interval_minutes=0)
