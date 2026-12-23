"""Offline seam of the per-source view analysis (#2453) — synthetic graphs only."""

from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import pytest

from tg_agent.services.view_source_analysis import (
    CumulativeSeries,
    GraphStatus,
    PostViewStats,
    analyze_view_sources,
)

UTC = timezone.utc
ZONE = "Asia/Tokyo"  # +09:00: the window is spelled in it, every graph below in UTC
HOUR = timedelta(hours=1)
# The spike: 2026-01-02 10:00–16:00 UTC; its baseline is the six hours before.
START = datetime(2026, 1, 2, 10, tzinfo=UTC)
END = START + 6 * HOUR
DAY = datetime(2026, 1, 1, tzinfo=UTC)  # publication day of the older posts
OLDER_DATE = DAY + timedelta(hours=12)  # publication time shared by the older posts


def _hourly(first: datetime, deltas: list[int]) -> CumulativeSeries:
    """Cumulative hourly graph from 0: ``deltas[i]`` is the growth in hour ``first + i``."""
    points = [(first, 0)]
    for index, delta in enumerate(deltas):
        points.append((first + (index + 1) * HOUR, points[-1][1] + delta))
    return CumulativeSeries(granularity_sec=3600, points=points)


CHANNEL = {
    "Newsfeed": _hourly(START - 6 * HOUR, [500] * 6 + [2000] * 6 + [500] * 2),
    "Search": _hourly(START - 6 * HOUR, [300] * 14),
}
# An older post that was growing slowly until the window, then 10x faster.
GROWING = PostViewStats(
    message_id=1900000107,
    link="https://t.me/c1900000107/1900000107",
    forwards=7,
    views=_hourly(DAY + timedelta(hours=12), [100] * 22 + [1000] * 6 + [100] * 2),
    reactions=_hourly(DAY + timedelta(hours=12), [0] * 22 + [50] * 6 + [0] * 2),
    date=OLDER_DATE,
)
# Its reactions only appear after the surge is over.
LATE_REACTIONS = PostViewStats(
    message_id=1900000108,
    date=OLDER_DATE,
    views=_hourly(DAY + timedelta(hours=12), [100] * 22 + [300] * 6 + [100] * 2),
    reactions=_hourly(DAY + timedelta(hours=12), [0] * 28 + [200] * 2),
)
# Published inside the window: it did not exist at the window's start.
FRESH = PostViewStats(
    message_id=1900000109,
    date=START + 2 * HOUR,
    views=_hourly(START + 2 * HOUR, [400] * 4 + [100] * 2),
)
# The most reactions of all, and not one view gained while the channel spiked.
QUIET = PostViewStats(
    message_id=1900000110,
    date=DAY + timedelta(hours=9),
    forwards=1,
    reactions_total=1000,
    views=_hourly(DAY + timedelta(hours=9), [100] * 25 + [0] * 6 + [100] * 2),
    reactions=_hourly(DAY + timedelta(hours=9), [40] * 25 + [0] * 8),
)
# Reactions known as a later total alone: when they came is not known.
TOTAL_ONLY = PostViewStats(
    message_id=1900000111,
    date=OLDER_DATE,
    reactions_total=90000,
    views=_hourly(DAY + timedelta(hours=12), [100] * 22 + [250] * 6 + [100] * 2),
)


def _report(posts, sources=None):
    zone = ZoneInfo(ZONE)
    return analyze_view_sources(
        channel_sources=CHANNEL if sources is None else sources,
        posts=posts,
        window_start=START.astimezone(zone),
        window_end=END.astimezone(zone),
        timezone=ZONE,
    )


def test_rank_follows_the_view_gain_in_the_window():
    report = _report([QUIET, TOTAL_ONLY, FRESH, GROWING, LATE_REACTIONS])  # not the rank order

    assert [post["message_id"] for post in report["posts"]] == [
        GROWING.message_id,  # 6000
        LATE_REACTIONS.message_id,  # 1800
        FRESH.message_id,  # 1600
        TOTAL_ONLY.message_id,  # 1500
        QUIET.message_id,  # 0: unranked
    ]
    older = report["posts"][0]
    assert (older["rank"], older["published_before_window"], older["link"], older["forwards"]) == (
        1,
        True,
        "https://t.me/c1900000107/1900000107",
        7,
    )
    assert (older["views"]["coverage"], older["views"]["gain"], older["views"]["baseline_gain"]) == ("full", 6000, 600)
    assert older["views"]["reason"] is None

    fresh = report["posts"][2]
    assert (fresh["rank"], fresh["published_before_window"]) == (3, False)
    assert (fresh["views"]["gain"], fresh["views"]["baseline_gain"]) == (1600, None)


def test_reaction_timing_comes_from_the_series_or_stays_unknown():
    report = _report([GROWING, LATE_REACTIONS, FRESH, TOTAL_ONLY])
    timings = {post["message_id"]: post["reactions"] for post in report["posts"]}
    assert timings[GROWING.message_id]["timing"] == "during"
    assert (timings[LATE_REACTIONS.message_id]["timing"], timings[LATE_REACTIONS.message_id]["after"]) == ("after", 400)
    assert timings[TOTAL_ONLY.message_id] == {
        "timing": "unknown", "total": 90000, "before": None, "during": None, "after": None,
    }


def test_reactions_alone_do_not_rank_a_post():
    report = _report([QUIET, GROWING])
    quiet = report["posts"][1]
    assert quiet["message_id"] == QUIET.message_id and quiet["rank"] is None
    assert (quiet["views"]["gain"], quiet["views"]["coverage"]) == (0, "full")
    assert (quiet["reactions"]["timing"], quiet["reactions"]["before"]) == ("before", 1000)


def test_channel_sources_are_totals_apart_from_the_posts():
    report = _report([GROWING, QUIET])
    assert [(source["source"], source["gain"], source["baseline_gain"]) for source in report["channel_sources"]] == [
        ("Newsfeed", 12000, 3000),
        ("Search", 1800, 1800),
    ]
    assert report["attribution"] == "not_determined"
    assert report["ranking"] == "observed_view_gain_in_window"
    assert report["conclusion"] == "ranked_candidates"
    # No post carries a share of a channel source.
    assert set(report["posts"][0]) == {
        "message_id", "date", "link", "published_before_window", "views", "forwards", "reactions", "rank",
    }


def test_the_report_names_the_zone_and_prints_the_times_in_it():
    report = _report([GROWING])
    assert report["posts"][0]["date"] == "2026-01-01T21:00:00+09:00"
    assert report["timezone"] == ZONE
    assert (report["window_start"], report["window_end"], report["baseline_start"]) == (
        "2026-01-02T19:00:00+09:00",
        "2026-01-03T01:00:00+09:00",
        "2026-01-02T13:00:00+09:00",
    )


def test_no_measured_post_is_an_insufficient_evidence_verdict():
    assert _report([])["posts"] == []
    assert _report([])["conclusion"] == "insufficient_evidence"


@pytest.mark.parametrize(
    ("views", "reason"),
    [
        (CumulativeSeries(status=GraphStatus.UNAVAILABLE), "graph_unavailable"),
        (
            CumulativeSeries(status=GraphStatus.PARTIAL, granularity_sec=3600, points=[(START, 0), (END, 5)]),
            "graph_partial",  # the async graph was not loaded
        ),
        (CumulativeSeries(granularity_sec=86400, points=[(DAY, 0), (DAY + 24 * HOUR, 900)]), "granularity_too_coarse"),
        (_hourly(START + timedelta(minutes=30), [10] * 6), "window_not_on_time_bins"),  # bins off the window edges
        (_hourly(START, [10] * 3), "window_not_on_time_bins"),  # the history stops inside the window
    ],
)
def test_an_unmeasured_gain_is_a_reason_never_a_zero(views, reason):
    report = _report(
        [PostViewStats(message_id=1900000107, date=DAY, views=views)],
        sources={"Newsfeed": CumulativeSeries(status=GraphStatus.UNAVAILABLE)},
    )
    post = report["posts"][0]
    assert post["rank"] is None
    assert post["views"]["gain"] is None and post["views"]["baseline_gain"] is None
    assert (post["views"]["coverage"], post["views"]["reason"]) == ("insufficient", reason)
    assert report["channel_sources"] == [
        {
            "coverage": "insufficient",
            "status": "unavailable",
            "granularity_sec": None,
            "gain": None,
            "baseline_gain": None,
            "reason": "graph_unavailable",
            "source": "Newsfeed",
        }
    ]
    assert report["conclusion"] == "insufficient_evidence"


@pytest.mark.parametrize(
    "window",
    [
        {"window_start": START.replace(tzinfo=None)},  # naive: no instant to align by
        {"window_end": START},  # an empty window
        {"timezone": "Mars/Olympus_Mons"},
    ],
)
def test_a_window_without_a_zone_or_a_length_is_refused(window):
    call = {
        "channel_sources": CHANNEL,
        "posts": [],
        "window_start": START,
        "window_end": END,
        "timezone": ZONE,
        **window,
    }
    with pytest.raises((ValueError, ZoneInfoNotFoundError)):
        analyze_view_sources(**call)


def test_an_unordered_series_is_refused():
    with pytest.raises(ValueError, match="strictly ascending"):
        CumulativeSeries(points=[(END, 1), (START, 2)])
