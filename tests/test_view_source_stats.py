"""Live-fetch layer of the per-source view analysis (#2453) — offline synthetic stands."""

from __future__ import annotations

import asyncio
import json
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest
from telethon import TelegramClient, types
from telethon.sessions import MemorySession
from telethon.tl.functions.stats import GetMessageStatsRequest, LoadAsyncGraphRequest

from tg_agent.models import Channel, Message
from tg_agent.services.telegram_actions import TelegramActionService
from tg_agent.services.view_source_stats import (
    MAX_MESSAGE_STATS_POSTS,
    PostCandidate,
    ViewSourceStatsService,
    candidates_from_store,
    cumulative_series_from_datajson,
)

HOUR = timedelta(hours=1)
# The spike: 2026-01-02 10:00–16:00 UTC, hourly bins on every graph below.
START = datetime(2026, 1, 2, 10, tzinfo=UTC)
END = START + 6 * HOUR
ZONE = "Asia/Tokyo"
PHONE = "+79000000001"
OLDER_DATE = datetime(2026, 1, 1, 12, tzinfo=UTC)


def _datajson(
    stamps: list[datetime], *columns: list[int], names: list[str] | None = None
) -> str:
    """A ``statsGraph.json`` payload: per-bin counts, first column the stamps."""
    graph: dict[str, Any] = {
        "columns": [[int(stamp.timestamp()) for stamp in stamps], *columns]
    }
    if names is not None:
        graph["names"] = names
    return json.dumps({"graph": graph})


def _bins(first: datetime, *columns: list[int]) -> list[datetime]:
    return [first + index * HOUR for index in range(len(columns[0]))]


def _bin_graph(first: datetime, counts: list[int]) -> Any:
    """One per-bin views graph, hourly from ``first``."""
    return _graph(_datajson(_bins(first, counts), counts))


def _graph(data: Any) -> Any:
    return SimpleNamespace(json=SimpleNamespace(data=data))


# A channel views graph with a Newsfeed spike inside the window; Search flat.
NEWSFEED_BINS = [500] * 6 + [2000] * 6 + [500] * 2
SEARCH_BINS = [300] * 14
BROADCAST = SimpleNamespace(
    views_graph=_graph(
        _datajson(
            _bins(START - 6 * HOUR, NEWSFEED_BINS, SEARCH_BINS),
            NEWSFEED_BINS,
            SEARCH_BINS,
            names=["Newsfeed", "Search"],
        )
    ),
)
# An older post, published the day before, growing 10x inside the window.
OLDER_COUNTS = [100] * 22 + [1000] * 6 + [100] * 2
OLDER = PostCandidate(
    message_id=1900000107,
    date=OLDER_DATE,
    link="https://t.me/c1900000107/1900000107",
    forwards=7,
    reactions_total=300,
)
OLDER_STATS = SimpleNamespace(
    views_graph=_bin_graph(OLDER_DATE, OLDER_COUNTS),
    reactions_by_emotion_graph=_bin_graph(OLDER_DATE, [0] * 22 + [50] * 6 + [0] * 2),
)
# The most reactions of all — published the day before, its reactions all came
# before the window, and not one view was gained inside it.
QUIET = PostCandidate(message_id=1900000110, date=datetime(2026, 1, 1, 9, tzinfo=UTC), reactions_total=1000)
QUIET_STATS = SimpleNamespace(
    views_graph=_bin_graph(QUIET.date, [100] * 25 + [0] * 6 + [100] * 2),
    reactions_by_emotion_graph=_bin_graph(QUIET.date, [40] * 25 + [0] * 8),
)
# Telegram has not drawn its chart yet: an async token, loaded on demand.
ASYNC = PostCandidate(message_id=1900000109, date=datetime(2026, 1, 2, 11, tzinfo=UTC))
ASYNC_TOKEN = "async-token-2453"
ASYNC_STATS = SimpleNamespace(views_graph=SimpleNamespace(token=ASYNC_TOKEN))
# Its graph answered an error: reported unavailable, never a zero.
BROKEN = PostCandidate(message_id=1900000111, date=OLDER_DATE)
BROKEN_STATS = SimpleNamespace(views_graph=SimpleNamespace(message="STATS_GRAPH_INVALID"))


class _FakeActions:
    """The action service double: synthetic stats answers, async tokens recorded."""

    def __init__(self) -> None:
        self.broadcast = BROADCAST
        self.per_post: dict[int, Any] = {
            OLDER.message_id: OLDER_STATS,
            QUIET.message_id: QUIET_STATS,
            ASYNC.message_id: ASYNC_STATS,
            BROKEN.message_id: BROKEN_STATS,
        }
        self.loaded: dict[str, Any] = {
            ASYNC_TOKEN: _bin_graph(START + HOUR, [400] * 4 + [100] * 2)
        }
        self.tokens: list[str] = []

    async def get_broadcast_stats(self, *, phone: str, chat_id: Any) -> Any:
        return SimpleNamespace(stats=self.broadcast)

    async def get_message_stats(self, *, phone: str, chat_id: Any, message_id: int) -> Any:
        return SimpleNamespace(stats=self.per_post[message_id])

    async def load_async_graph(self, *, phone: str, token: str) -> Any:
        self.tokens.append(token)
        return SimpleNamespace(graph=self.loaded[token])


async def collect(posts=(), actions: Any | None = None) -> dict:
    service = ViewSourceStatsService(actions if actions is not None else _FakeActions())
    return await service.collect_report(
        phone=PHONE,
        chat_id="@t2453ch",
        window_start=START,
        window_end=END,
        timezone=ZONE,
        posts=posts,
    )


def test_per_bin_counts_become_counters_at_the_bin_starts():
    stamps = [datetime(2026, 1, 1, tzinfo=UTC) + index * HOUR for index in range(4)]
    series = cumulative_series_from_datajson(_datajson(stamps, [10, 20, 30, 40]))
    assert len(series) == 1 and "series_1" in series
    counter = series["series_1"]
    assert [(at, value) for at, value in counter.points] == [
        (stamps[0], 0),
        (stamps[1], 10),
        (stamps[2], 30),
        (stamps[3], 60),  # the bin starting here sits past the final stamp
    ]
    assert counter.granularity_sec == 3600


def test_labels_are_taken_from_the_graph_and_unknown_ones_survive():
    stamps = [datetime(2026, 1, 1, tzinfo=UTC) + index * HOUR for index in range(3)]
    series = cumulative_series_from_datajson(
        _datajson(stamps, [1, 2, 3], [3, 4, 5], [5, 6, 7], names=["Newsfeed", "Search"])
    )
    assert set(series) == {"Newsfeed", "Search", "series_3"}  # one more column than named


def test_mismatched_graph_columns_are_refused():
    stamps = [datetime(2026, 1, 1, tzinfo=UTC), datetime(2026, 1, 1, 1, tzinfo=UTC)]
    with pytest.raises(ValueError):
        cumulative_series_from_datajson(_datajson(stamps, [1, 2, 3]))


async def test_the_report_ranks_by_observed_gain_and_tells_reaction_timing():
    report = await collect([QUIET, BROKEN, ASYNC, OLDER])  # not the rank order

    sources = {source["source"]: source for source in report["channel_sources"]}
    assert (sources["Newsfeed"]["gain"], sources["Newsfeed"]["baseline_gain"]) == (12000, 3000)
    assert (sources["Search"]["gain"], sources["Search"]["baseline_gain"]) == (1800, 1800)
    assert report["attribution"] == "not_determined"

    by_id = {post["message_id"]: post for post in report["posts"]}
    ranked = [post["message_id"] for post in report["posts"] if post["rank"] is not None]
    # The older post gained 6000 in the window, the async-loaded fresh one 1700 —
    # the rank is the observed view gain, the reactions of QUIET rank nothing.
    assert ranked == [OLDER.message_id, ASYNC.message_id]
    older = by_id[OLDER.message_id]
    assert (older["views"]["gain"], older["views"]["baseline_gain"]) == (6000, 600)
    assert older["reactions"]["timing"] == "during"
    assert (by_id[QUIET.message_id]["views"]["gain"], by_id[QUIET.message_id]["rank"]) == (0, None)
    quiet_reactions = by_id[QUIET.message_id]["reactions"]
    assert (quiet_reactions["timing"], quiet_reactions["before"]) == ("before", 1000)
    fresh = by_id[ASYNC.message_id]
    assert (fresh["views"]["gain"], fresh["published_before_window"]) == (1700, False)
    assert by_id[BROKEN.message_id]["views"]["coverage"] == "insufficient"
    assert by_id[BROKEN.message_id]["views"]["reason"] == "graph_unavailable"


async def test_an_async_chart_is_loaded_by_its_token_once():
    actions = _FakeActions()
    report = await collect([ASYNC, BROKEN], actions)
    assert actions.tokens == [ASYNC_TOKEN]
    by_id = {post["message_id"]: post for post in report["posts"]}
    assert by_id[ASYNC.message_id]["views"]["coverage"] == "full"


async def test_empty_candidates_report_insufficient_evidence():
    report = await collect()
    assert report["posts"] == []
    assert (report["conclusion"], report["timezone"]) == ("insufficient_evidence", ZONE)


async def test_the_bounded_candidate_set_is_refused_before_any_request():
    flood = [
        PostCandidate(message_id=1900000100 + index, date=OLDER_DATE)
        for index in range(MAX_MESSAGE_STATS_POSTS + 1)
    ]
    with pytest.raises(ValueError, match=str(MAX_MESSAGE_STATS_POSTS)):
        await collect(flood)


async def test_a_post_without_a_views_graph_reads_unavailable():
    bare = PostCandidate(message_id=1900000112, date=OLDER_DATE)
    actions = _FakeActions()
    actions.per_post[bare.message_id] = SimpleNamespace()  # an empty stats answer
    report = await collect([bare], actions)
    assert report["posts"][0]["views"]["reason"] == "graph_unavailable"
    assert report["posts"][0]["reactions"] == {
        "timing": "unknown", "total": None, "before": None, "during": None, "after": None,
    }


# --- the transport one-liners: real Telethon client over a fake sender, as the
# membership-write tests do; what it dispatches is the request Telethon builds.


def _channel() -> Any:
    # A real entity: the TL request resolves it in place, and a Channel with an
    # access hash answers from the entity itself, asking the session nothing.
    return types.Channel(
        id=2453,
        title="t2453 channel",
        photo=types.ChatPhotoEmpty(),
        date=OLDER_DATE,
        access_hash=7,
    )


def _live_client(dispatched: list, answer) -> TelegramClient:
    client = TelegramClient(MemorySession(), 1, "offline", flood_sleep_threshold=0)

    def send(request, ordered: bool = False):
        dispatched.append(request)
        future = asyncio.get_running_loop().create_future()
        future.set_result(answer(request))
        return future

    client._sender.send = send  # type: ignore[method-assign]
    return client


def _transport(dispatched: list, answer) -> Any:
    from tg_agent.telegram.backends import TelegramTransportSession

    return TelegramTransportSession(_live_client(dispatched, answer))


async def test_get_message_stats_sends_the_request_of_the_post():
    dispatched: list = []
    sent_stats = SimpleNamespace()
    session = _transport(dispatched, lambda request: sent_stats)
    result = await session.get_message_stats(_channel(), 1900000107)
    assert result is sent_stats
    assert len(dispatched) == 1
    request = dispatched[0]
    assert isinstance(request, GetMessageStatsRequest)
    assert request.msg_id == 1900000107


async def test_load_async_graph_sends_the_token_alone():
    dispatched: list = []
    sent_graph = SimpleNamespace()
    session = _transport(dispatched, lambda request: sent_graph)
    result = await session.load_async_graph(ASYNC_TOKEN)
    assert result is sent_graph
    request = dispatched[0]
    assert isinstance(request, LoadAsyncGraphRequest)
    assert request.token == ASYNC_TOKEN


async def test_the_action_service_routes_get_message_stats_through_the_pool():
    dispatched: list = []
    session = _transport(dispatched, lambda request: SimpleNamespace())
    # explicit_pool_method counts instance attributes alone (a bare MagicMock
    # fabricates any name), so every operation the pool exposes is assigned here
    # — the membership-write tests' pattern.
    pool = MagicMock()
    pool.clients = {PHONE: object()}
    pool.get_native_client_by_phone = AsyncMock(return_value=(session, PHONE))
    pool.release_client = AsyncMock()
    pool.resolve_entity_with_warm = AsyncMock(return_value=_channel())
    service = TelegramActionService(pool)
    result = await service.get_message_stats(
        phone=PHONE, chat_id="@t2453ch", message_id=1900000107
    )
    assert result.phone == PHONE
    assert isinstance(dispatched[0], GetMessageStatsRequest)
    pool.release_client.assert_awaited_once_with(PHONE)


# --- the candidate set read off the local store: window + lookback, on the
# in-memory database; the live read stays a fake, nothing leaves the process.


async def _seed_channel(db, *, channel_id: int, username: str | None) -> None:
    await db.add_channel(Channel(channel_id=channel_id, title="t2453", username=username))


def _post(
    channel_id: int,
    message_id: int,
    date: datetime,
    *,
    forwards: int | None = None,
    reactions: str | None = None,
) -> Message:
    return Message(
        channel_id=channel_id,
        message_id=message_id,
        date=date,
        text="t2453",
        forwards=forwards,
        reactions_json=reactions,
    )


async def test_candidates_come_from_the_window_and_the_lookback(db):
    channel_id = 1900000107
    await _seed_channel(db, channel_id=channel_id, username="t2453_public")
    lookback = 12 * HOUR
    posts = [
        _post(channel_id, 101, datetime(2026, 1, 1, 12, tzinfo=UTC)),  # older than the lookback
        _post(channel_id, 102, datetime(2026, 1, 2, 5, tzinfo=UTC)),  # inside the lookback
        _post(channel_id, 103, datetime(2026, 1, 2, 12, tzinfo=UTC)),  # inside the window
        _post(channel_id, 104, datetime(2026, 1, 2, 20, tzinfo=UTC)),  # after the window
    ]
    await db.insert_messages_batch(posts)

    candidates = await candidates_from_store(
        db,
        channel_id=channel_id,
        window_start=START,
        window_end=END,
        lookback=lookback,
    )

    assert [candidate.message_id for candidate in candidates] == [103, 102]  # newest first
    assert [candidate.link for candidate in candidates] == [
        "https://t.me/t2453_public/103",
        "https://t.me/t2453_public/102",
    ]


async def test_a_window_spelled_in_another_zone_reads_the_same_posts(db):
    """#1666: the store holds aware-UTC ``m.date`` stamps and the window comparison is
    lexicographic — bounds spelled in the report's zone are normalized to UTC at the
    store boundary, or a non-UTC --timezone silently mis-windows the candidate set
    (the review finding on the raw ``.isoformat()``)."""
    from datetime import timezone as dt_timezone

    channel_id = 1900000109
    await _seed_channel(db, channel_id=channel_id, username="t2453_public")
    await db.insert_messages_batch(
        [
            # 2026-01-02T00:30+09 == 2026-01-01T15:30Z: one hour inside the
            # Tokyo window [2026-01-02T00:00+09, 2026-01-03T00:00+09).
            _post(channel_id, 301, datetime(2026, 1, 1, 15, 30, tzinfo=UTC)),
            # 2026-01-02T20:00Z == 2026-01-03T05:00+09: five hours past its end.
            _post(channel_id, 302, datetime(2026, 1, 2, 20, tzinfo=UTC)),
        ]
    )

    tokyo = dt_timezone(timedelta(hours=9))
    candidates = await candidates_from_store(
        db,
        channel_id=channel_id,
        window_start=datetime(2026, 1, 2, tzinfo=tokyo),  # == 2026-01-01T15:00Z
        window_end=datetime(2026, 1, 3, tzinfo=tokyo),  # == 2026-01-02T15:00Z
        lookback=timedelta(0),
    )

    assert [candidate.message_id for candidate in candidates] == [301]


async def test_the_candidate_limit_takes_the_newest(db):
    channel_id = 1900000108
    await _seed_channel(db, channel_id=channel_id, username=None)
    await db.insert_messages_batch(
        [
            _post(channel_id, 201, START - 3 * HOUR),
            _post(channel_id, 202, START - 2 * HOUR),
            _post(
                channel_id,
                203,
                START - HOUR,
                forwards=5,
                reactions='[{"emoji": "👍", "count": 3}, {"emoji": "🔥", "count": 4}]',
            ),
        ]
    )

    candidates = await candidates_from_store(
        db, channel_id=channel_id, window_start=START, window_end=END,
        lookback=24 * HOUR, limit=2,
    )

    assert [candidate.message_id for candidate in candidates] == [203, 202]
    newest = candidates[0]
    # A private channel names its posts by the t.me/c link; the store's aggregates ride along.
    assert newest.link == f"https://t.me/c/{channel_id}/203"
    assert (newest.forwards, newest.reactions_total) == (5, 7)


async def test_store_candidates_feed_the_report_end_to_end(db):
    channel_id = 1900000107
    await _seed_channel(db, channel_id=channel_id, username="t2453_public")
    await db.insert_messages_batch(
        [_post(channel_id, 102, datetime(2026, 1, 2, 5, tzinfo=UTC), forwards=2)]
    )
    candidates = await candidates_from_store(
        db, channel_id=channel_id, window_start=START, window_end=END, lookback=12 * HOUR,
    )
    actions = _FakeActions()
    actions.per_post[102] = SimpleNamespace(
        views_graph=_bin_graph(datetime(2026, 1, 2, 5, tzinfo=UTC), [50] * 5 + [500] * 6 + [50] * 19)
    )
    report = await ViewSourceStatsService(actions).collect_report(
        phone=PHONE, chat_id=channel_id, window_start=START, window_end=END,
        timezone=ZONE, posts=candidates,
    )
    assert [post["message_id"] for post in report["posts"]] == [102]
    assert (report["posts"][0]["views"]["gain"], report["posts"][0]["forwards"]) == (3000, 2)
