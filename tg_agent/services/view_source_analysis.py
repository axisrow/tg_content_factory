"""Offline seam of the per-source traffic analysis (#2453).

Aligns a channel's per-source cumulative view series with per-post view series
over one window and ranks the posts by the views each observably gained there.
Pure: no database, no Telegram. The caller hands in series it already
normalized — the read-only ``stats.getBroadcastStats`` / ``stats.getMessageStats``
answers, an async graph either loaded or reported ``partial``.

What it never does:

* interpolate: a gain is read only where the graph is complete and sampled at
  both window edges, anything else is ``insufficient`` with a reason — never a 0;
* attribute: the post API exposes no per-source breakdown, so channel source
  totals and post totals are reported apart and no post gets a share of a
  source's views — the rank is by observed view gain alone;
* order reactions by a later total: their timing is read off a time-resolved
  series alone, an aggregate count alone says ``unknown``.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import datetime
from enum import StrEnum
from typing import Literal
from zoneinfo import ZoneInfo

from pydantic import BaseModel, Field, field_validator

Coverage = Literal["full", "insufficient"]
ReactionTiming = Literal["unknown", "none", "before", "during", "after", "mixed"]
_PHASES: tuple[ReactionTiming, ...] = ("before", "during", "after")  # around the window


class GraphStatus(StrEnum):
    COMPLETE = "complete"
    PARTIAL = "partial"  # an async graph not loaded, a history cut short
    UNAVAILABLE = "unavailable"  # a graph error, no admin rights


class CumulativeSeries(BaseModel):
    """A cumulative counter sampled at bin starts: ``(instant, value)``, ascending."""

    status: GraphStatus = GraphStatus.COMPLETE
    granularity_sec: int | None = Field(default=None, ge=1)
    points: list[tuple[datetime, int]] = Field(default_factory=list)

    @field_validator("points")
    @classmethod
    def _ascending(cls, points: list[tuple[datetime, int]]) -> list[tuple[datetime, int]]:
        instants = [at for at, _value in points]
        if any(at.utcoffset() is None for at in instants):
            raise ValueError("series instants must be timezone-aware")
        if instants != sorted(set(instants)):
            raise ValueError("series instants must be strictly ascending")
        return points


class PostViewStats(BaseModel):
    """One candidate post: its view graph and what is known of its reactions."""

    message_id: int
    date: datetime
    link: str | None = None
    views: CumulativeSeries
    forwards: int | None = None
    reactions_total: int | None = None
    reactions: CumulativeSeries | None = None

    @field_validator("date")
    @classmethod
    def _aware(cls, value: datetime) -> datetime:
        if value.utcoffset() is None:
            raise ValueError("post date must be timezone-aware")
        return value


class Gain(BaseModel):
    """One graph read over the window; a ``None`` gain is not measured."""

    coverage: Coverage
    status: GraphStatus
    granularity_sec: int | None
    gain: int | None = None
    baseline_gain: int | None = None
    reason: str | None = None


class SourceGain(Gain):
    source: str


class ReactionCounts(BaseModel):
    timing: ReactionTiming
    total: int | None = None
    before: int | None = None
    during: int | None = None
    after: int | None = None


class PostGain(BaseModel):
    message_id: int
    date: datetime
    link: str | None
    published_before_window: bool
    views: Gain
    forwards: int | None
    reactions: ReactionCounts
    rank: int | None = None


class ViewSourceReport(BaseModel):
    timezone: str
    window_start: datetime
    window_end: datetime
    baseline_start: datetime
    channel_sources: list[SourceGain]
    posts: list[PostGain]
    ranking: str
    attribution: str
    conclusion: Literal["ranked_candidates", "insufficient_evidence"]


def _read(samples: Mapping[datetime, int], at: datetime, *, born: datetime | None = None) -> int | None:
    """The counter at ``at``, or ``None`` when no sample vouches for it.

    A post reads 0 before ``born`` — it did not exist — the one value read
    without a sample.
    """
    if born is not None and at < born:
        return 0
    return samples.get(at)


def _change(
    samples: Mapping[datetime, int],
    start: datetime,
    end: datetime,
    *,
    born: datetime | None = None,
) -> int | None:
    """Cumulative change over ``[start, end)``: ``None`` unless both edges are read."""
    first = _read(samples, start, born=born)
    last = _read(samples, end, born=born)
    if first is None or last is None:
        return None
    return last - first


def _gain(
    series: CumulativeSeries,
    window_start: datetime,
    window_end: datetime,
    baseline_start: datetime,
    *,
    born: datetime | None = None,
) -> Gain:
    """The window's gain, and the gain of the equal window before it when the
    post was already published at that window's start (else no baseline)."""
    reason = None
    window_sec = (window_end - window_start).total_seconds()
    if series.status is not GraphStatus.COMPLETE:
        reason = f"graph_{series.status.value}"
    elif series.granularity_sec is not None and series.granularity_sec > window_sec:
        reason = "granularity_too_coarse"
    samples = dict(series.points)
    gain = None if reason else _change(samples, window_start, window_end, born=born)
    if gain is None and reason is None:
        reason = "window_not_on_time_bins"
    baseline = (
        _change(samples, baseline_start, window_start)
        if gain is not None and (born is None or born <= baseline_start)
        else None
    )
    return Gain(
        coverage="insufficient" if gain is None else "full",
        status=series.status,
        granularity_sec=series.granularity_sec,
        gain=gain,
        baseline_gain=baseline,
        reason=reason,
    )


def _reactions(post: PostViewStats, window_start: datetime, window_end: datetime) -> ReactionCounts:
    """Reaction counts by phase, and when they came — off a time-resolved series alone."""
    series = post.reactions
    unknown = ReactionCounts(timing="unknown", total=post.reactions_total)
    if series is None or series.status is not GraphStatus.COMPLETE:
        return unknown
    samples = dict(series.points)
    before = _read(samples, window_start, born=post.date)
    at_end = samples.get(window_end)
    if before is None or at_end is None:
        return unknown
    during = at_end - before
    after = samples[max(samples)] - at_end
    return ReactionCounts(
        timing=_timing(before, during, after),
        total=post.reactions_total,
        before=before,
        during=during,
        after=after,
    )


def _timing(before: int, during: int, after: int) -> ReactionTiming:
    """When the reactions came relative to the window: ``mixed`` across phases."""
    came = (before > 0, during > 0, after > 0)
    if came.count(True) == 1:
        return _PHASES[came.index(True)]
    return "mixed" if any(came) else "none"


def _rank_key(post: PostGain) -> tuple[int, int]:
    """Greatest gain first; a tie goes to the lower message id."""
    return -(post.views.gain or 0), post.message_id


def analyze_view_sources(
    *,
    channel_sources: Mapping[str, CumulativeSeries],
    posts: Sequence[PostViewStats],
    window_start: datetime,
    window_end: datetime,
    timezone: str,
) -> dict:
    """JSON-ready report of one window: the channel's source gains apart from the
    posts, the posts ranked by the views they gained in the window.

    The window is ``[window_start, window_end)``; its baseline is the equally
    long window right before it. A post published inside the window reads 0 at
    the window's start and gets no baseline. The report names ``timezone`` and
    prints the window and the post dates in it.
    """
    if window_start.utcoffset() is None or window_end.utcoffset() is None:
        raise ValueError("window_start and window_end must be timezone-aware")
    if window_end <= window_start:
        raise ValueError("window_end must be after window_start")
    zone = ZoneInfo(timezone)  # an unknown zone is a refusal, not an echoed label
    window_start = window_start.astimezone(zone)
    window_end = window_end.astimezone(zone)
    baseline_start = window_start - (window_end - window_start)

    post_gains = [
        PostGain(
            message_id=post.message_id,
            date=post.date.astimezone(zone),
            link=post.link,
            published_before_window=post.date < window_start,
            views=_gain(post.views, window_start, window_end, baseline_start, born=post.date),
            forwards=post.forwards,
            # ponytail: forwards stay an aggregate alone and posts are not yet compared
            # with peers of the same age — add both when the fetch step brings them.
            reactions=_reactions(post, window_start, window_end),
        )
        for post in posts
    ]
    ranked = sorted(
        (post for post in post_gains if post.views.gain is not None and post.views.gain > 0),
        key=_rank_key,
    )
    for position, post in enumerate(ranked, start=1):
        post.rank = position
    return ViewSourceReport(
        timezone=timezone,
        window_start=window_start,
        window_end=window_end,
        baseline_start=baseline_start,
        channel_sources=[
            SourceGain(source=source, **_gain(series, window_start, window_end, baseline_start).model_dump())
            for source, series in channel_sources.items()
        ],
        posts=[*ranked, *(post for post in post_gains if post.rank is None)],
        ranking="observed_view_gain_in_window",
        attribution="not_determined",
        conclusion="ranked_candidates" if ranked else "insufficient_evidence",
    ).model_dump(mode="json")
