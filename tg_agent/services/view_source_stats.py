"""Read-only fetch and normalization of Telegram channel/post statistics (#2453).

Bridges the live stats API — ``stats.getBroadcastStats``, ``stats.getMessageStats`` and
``stats.loadAsyncGraph`` for Telegram's async charts — to the offline seam in
:mod:`tg_agent.services.view_source_analysis`. Every call is one explicit on-demand
export under an already-authorized admin account: read-only requests through the
pool's own guards and flood budgets, no writes, no polling, no view counters touched.

The composer returns the analysis report of the seam verbatim: a gain is read only
where a graph is complete and sampled at both window edges, and nothing here invents
per-post source attribution or reaction order that the API did not answer.
"""

from __future__ import annotations

import json
import statistics
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

from tg_agent.parsers import bare_channel_id
from tg_agent.services.telegram_actions import TelegramActionService
from tg_agent.services.view_source_analysis import (
    CumulativeSeries,
    GraphStatus,
    PostViewStats,
    analyze_view_sources,
)

#: The candidate-post bound (#2453: "a bounded set of candidate posts"): one
#: ``stats.getMessageStats`` request per post, so the export never fans out unbounded.
MAX_MESSAGE_STATS_POSTS = 50


@dataclass(frozen=True)
class PostCandidate:
    """What the caller already knows of a post before the fetch: its id and timing
    (from the store or a link) and the aggregates it carries — the live read adds
    the view series and, when the layer answers one, the reaction series."""

    message_id: int
    date: datetime
    link: str | None = None
    forwards: int | None = None
    reactions_total: int | None = None


def cumulative_series_from_datajson(data: str | Mapping[str, Any]) -> dict[str, CumulativeSeries]:
    """A stats graph's ``DataJSON`` payload as cumulative counters by series label.

    Telegram's statistics graphs carry per-bin counts (views *during* the bin), while
    the analysis reads cumulative counters sampled at bin starts: the counter at
    ``stamp[i]`` is the sum of every bin that ended there, so the first stamp reads 0
    and the last bin sits past the final stamp. Live verification of the per-bin shape
    is the owner's (no admin account in this workspace) — pinned by tests, revisit on
    the live run. Labels come from the graph JSON's ``names`` (Newsfeed, Search, …);
    unknown labels are preserved verbatim, an unlabeled column reads ``series_<n>``.
    """
    payload = json.loads(data) if isinstance(data, str) else dict(data)
    graph = payload.get("graph", payload)
    columns = graph.get("columns") or []
    if not columns:
        return {}
    stamps = [int(stamp) for stamp in columns[0]]
    names = graph.get("names") or []
    series: dict[str, CumulativeSeries] = {}
    for index, values in enumerate(columns[1:]):
        if len(values) != len(stamps):
            raise ValueError(
                f"stats graph column {index} has {len(values)} values for {len(stamps)} stamps"
            )
        running = 0
        points: list[tuple[datetime, int]] = []
        for stamp, value in zip(stamps, values, strict=True):
            # value AT the bin start: every bin that ended there (Telegram answers
            # per-bin counts — see the docstring).
            points.append((datetime.fromtimestamp(stamp, tz=UTC), running))
            running += int(value)
        gaps = [later - earlier for earlier, later in zip(stamps, stamps[1:], strict=False)]
        granularity = int(statistics.median(gaps)) if gaps else None
        label = names[index] if index < len(names) else f"series_{index + 1}"
        series[str(label)] = CumulativeSeries(granularity_sec=granularity, points=points)
    return series


def _combined(labeled: dict[str, CumulativeSeries]) -> CumulativeSeries | None:
    """One counter out of a graph's labeled columns: their point-wise sum. Every column
    is cumulative from the same first stamp, so the sum is the cumulative of the summed
    bins — a post's total views when the layer answers a breakdown no per-post report
    needs separate."""
    if not labeled:
        return None
    if len(labeled) == 1:
        return next(iter(labeled.values()))
    merged: dict[datetime, int] = {}
    granularity: int | None = None
    for part in labeled.values():
        granularity = part.granularity_sec or granularity
        for at, value in part.points:
            merged[at] = merged.get(at, 0) + value
    return CumulativeSeries(granularity_sec=granularity, points=sorted(merged.items()))


def _stats_graph_fields(stats: Any) -> dict[str, Any]:
    """The stats-graph fields a stats answer carries, by their field name. The TL layer
    differs in what a response carries (#2453), so nothing is hard-coded beyond the
    shape: a stats graph is a ``json``-bearing, ``token``-bearing or ``message``-bearing
    value."""
    fields = stats.to_dict() if callable(getattr(stats, "to_dict", None)) else vars(stats)
    return {name: value for name, value in fields.items() if _looks_like_stats_graph(value)}


def _post_link(channel_id: int, message_id: int, username: str | None) -> str:
    """The t.me link of a stored post, as the notification matcher builds it."""
    if username:
        return f"https://t.me/{username}/{message_id}"
    return f"https://t.me/c/{bare_channel_id(channel_id)}/{message_id}"


async def candidates_from_store(
    db: Any,
    *,
    channel_id: int,
    window_start: datetime,
    window_end: datetime,
    lookback: timedelta,
    limit: int = MAX_MESSAGE_STATS_POSTS,
) -> list[PostCandidate]:
    """The candidate posts of one export, read off the local store (#2453: "a bounded
    set of candidate posts, including a configurable lookback before the start date"):
    every post of the channel published in ``[window_start - lookback, window_end)``,
    newest ``limit`` first. The store only names the candidates and carries their
    aggregates — the live read adds the series; ``limit`` is the same bound
    :meth:`ViewSourceStatsService.collect_report` refuses above."""
    rows = await db.repos.messages.list_candidate_posts(
        channel_id, since=window_start - lookback, until=window_end, limit=limit
    )
    return [
        PostCandidate(
            message_id=row["message_id"],
            date=row["date"],
            link=_post_link(row["channel_id"], row["message_id"], row["username"]),
            forwards=row["forwards"],
            reactions_total=row["reactions_total"],
        )
        for row in rows
    ]


class ViewSourceStatsService:
    """Composes one on-demand report: the channel's source-labeled view series plus the
    candidate posts' view and reaction series, ranked by the offline seam."""

    def __init__(self, actions: TelegramActionService) -> None:
        self._actions = actions

    async def collect_report(
        self,
        *,
        phone: str,
        chat_id: Any,
        window_start: datetime,
        window_end: datetime,
        timezone: str,
        posts: Sequence[PostCandidate],
    ) -> dict[str, Any]:
        """One export over ``[window_start, window_end)`` in ``timezone`` (#2453). One
        ``stats.getBroadcastStats``, one ``stats.getMessageStats`` per candidate (bounded
        by :data:`MAX_MESSAGE_STATS_POSTS`) and one ``stats.loadAsyncGraph`` per async
        graph — all read-only through the action service's own account."""
        if len(posts) > MAX_MESSAGE_STATS_POSTS:
            raise ValueError(
                f"{len(posts)} candidate posts exceed the bounded set of "
                f"{MAX_MESSAGE_STATS_POSTS}; narrow the window or the lookback first"
            )
        broadcast = (await self._actions.get_broadcast_stats(phone=phone, chat_id=chat_id)).stats
        channel_sources = await self._labeled_views(getattr(broadcast, "views_graph", None), phone=phone)
        candidates = [post async for post in self._post_view_stats(posts, phone=phone, chat_id=chat_id)]
        return analyze_view_sources(
            channel_sources=channel_sources,
            posts=candidates,
            window_start=window_start,
            window_end=window_end,
            timezone=timezone,
        )

    async def _post_view_stats(
        self, posts: Sequence[PostCandidate], *, phone: str, chat_id: Any
    ):
        for post in posts:
            stats = (
                await self._actions.get_message_stats(
                    phone=phone, chat_id=chat_id, message_id=post.message_id
                )
            ).stats
            views_graph = self._graph_by_name(stats, "views_graph")
            views = _combined(await self._labeled_series(views_graph, phone=phone))
            reactions_graph = self._graph_by_name(stats, "reaction")
            reactions = _combined(await self._labeled_series(reactions_graph, phone=phone))
            yield PostViewStats(
                message_id=post.message_id,
                date=post.date,
                link=post.link,
                forwards=post.forwards,
                reactions_total=post.reactions_total,
                views=views or CumulativeSeries(status=GraphStatus.UNAVAILABLE),
                reactions=reactions,
            )

    async def _labeled_views(self, graph: Any, *, phone: str) -> dict[str, CumulativeSeries]:
        """The channel's views graph as source-labeled counters (Newsfeed, Search, …);
        a graph that answered nothing reads one ``views`` source marked unavailable —
        reported, never a zero (#2453)."""
        labeled = await self._labeled_series(graph, phone=phone)
        return labeled or {"views": CumulativeSeries(status=GraphStatus.UNAVAILABLE)}

    async def _labeled_series(self, graph: Any, *, phone: str) -> dict[str, CumulativeSeries]:
        """A ``StatsGraph`` as labeled cumulative counters; an async graph (``statsGraphAsync``,
        Telegram has not drawn it yet) is loaded by its token on demand — one read-only
        request per graph; an error graph answers as empty, which the caller reports."""
        token = getattr(graph, "token", None)
        if token is not None:
            loaded = await self._actions.load_async_graph(phone=phone, token=str(token))
            return await self._labeled_series(loaded.graph, phone=phone)
        data = getattr(getattr(graph, "json", None), "data", None)
        if data is None:
            return {}
        return cumulative_series_from_datajson(data)

    @staticmethod
    def _graph_by_name(stats: Any, fragment: str) -> Any:
        """The stats-graph field whose name carries ``fragment`` (``views_graph``,
        ``reactions_by_emotion_graph``): a response without one answers ``None``, and
        the timing it covers is reported unknown — not guessed."""
        for name, value in _stats_graph_fields(stats).items():
            if fragment in name:
                return value
        return None


def _looks_like_stats_graph(value: Any) -> bool:
    return (
        value is not None
        and (
            getattr(value, "json", None) is not None
            or getattr(value, "token", None) is not None
            or getattr(value, "message", None) is not None
        )
    )
