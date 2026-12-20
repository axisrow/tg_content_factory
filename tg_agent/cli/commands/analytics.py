from __future__ import annotations

import argparse
import asyncio
import json
from datetime import datetime, timezone

import typer

from tg_agent.cli import runtime
from tg_agent.cli.commands.common import (
    _NEG_ID_POSITIONAL,
    MAX_CLI_LIMIT,
    AnalyticsGenre,
    AnalyticsUseful,
    apply_startup,
    cli_error,
    positive_count,
    resolve_date_bounds,
    run_async,
    stored_channel_id,
)
from tg_agent.filters.authority import (
    DEFAULT_WINDOW_DAYS,
    apply_tier_tags,
    assign_tiers,
    collect_window_posts,
    compute_authority,
)
from tg_agent.filters.criteria import USEFULNESS_SAMPLE_SIZE
from tg_agent.filters.usefulness import TIER_ORDER, score_channel
from tg_agent.utils.errors import error_text

#: The longest ``--days`` window a report counts back from today (#2351).
#: ``analytics daily`` walks one row per day back from today and ``analytics
#: authority`` cuts its window out of the dates, and a ``datetime`` has no day
#: before 0001-01-01: a longer window overflowed the arithmetic in a traceback.
#: The reach grows by a day each day; it is read once, as the commands are declared.
MAX_ANALYTICS_DAYS = (datetime.now(timezone.utc) - datetime(1, 1, 1, tzinfo=timezone.utc)).days

# --------------------------------------------------------------------------- #
# Per-action impls (epic #959, Wave 4 — issue #1124)
#
# Each ``*_impl`` owns its own ``runtime.init_db`` + ``finally: db.close()`` so it
# can be called directly from the Typer command bodies in ``typer_commands.py``.
# The thin ``run(args)`` adapter at the bottom keeps the argparse path working:
# it reads the resolved flags off the Namespace (via ``getattr`` with the same
# defaults the parser declared, so partial-Namespace test fakes keep working —
# grabli #1117) and forwards to the matching ``*_impl``.
# --------------------------------------------------------------------------- #


async def top_impl(config_path: str, *, limit: int, date_from: str | None, date_to: str | None) -> None:
    """Top messages by reactions."""
    limit = min(positive_count(limit, "--limit"), 100)
    _, db = await runtime.init_db(config_path)
    try:
        rows = await db.get_top_messages(limit=limit, date_from=date_from, date_to=date_to)
        if not rows:
            print("No messages with reactions found.")
            return
        print(f"{'#':<4} {'Reactions':<10} {'Date':<18} {'Channel':<30} {'Text'}")
        print("-" * 90)
        for i, row in enumerate(rows, 1):
            channel = (
                row.get("channel_title")
                or row.get("channel_username")
                or str(row.get("channel_id", ""))
            )
            text = (row.get("text") or "")[:60].replace("\n", " ")
            date = str(row.get("date", ""))[:16]
            print(f"{i:<4} {row['total_reactions']:<10} {date:<18} {channel:<30} {text}")
    finally:
        await db.close()


async def content_types_impl(config_path: str, *, date_from: str | None, date_to: str | None) -> None:
    """Engagement by content type."""
    _, db = await runtime.init_db(config_path)
    try:
        rows = await db.get_engagement_by_media_type(date_from=date_from, date_to=date_to)
        if not rows:
            print("No data.")
            return
        print(f"{'Content type':<20} {'Messages':<12} {'Avg reactions'}")
        print("-" * 50)
        for row in rows:
            print(
                f"{row['content_type']:<20} {row['message_count']:<12}"
                f" {row['avg_reactions']:.1f}"
            )
    finally:
        await db.close()


async def hourly_impl(config_path: str, *, date_from: str | None, date_to: str | None) -> None:
    """Hourly activity patterns."""
    _, db = await runtime.init_db(config_path)
    try:
        rows = await db.get_hourly_activity(date_from=date_from, date_to=date_to)
        if not rows:
            print("No data.")
            return
        print(f"{'Hour (UTC)':<14} {'Messages':<12} {'Avg reactions'}")
        print("-" * 40)
        for row in rows:
            print(
                f"{row['hour']:02d}:00        {row['message_count']:<12}"
                f" {row['avg_reactions']:.1f}"
            )
    finally:
        await db.close()


async def summary_impl(config_path: str) -> None:
    """Content generation summary."""
    _, db = await runtime.init_db(config_path)
    try:
        from tg_agent.services.content_analytics_service import ContentAnalyticsService

        svc = ContentAnalyticsService(db)
        s = await svc.get_summary()
        print("Content generation summary:")
        print(f"  Total generations: {s.get('total_generations', 0)}")
        print(f"  Published:         {s.get('total_published', 0)}")
        print(f"  Pending:           {s.get('total_pending', 0)}")
        print(f"  Rejected:          {s.get('total_rejected', 0)}")
        print(f"  Pipelines:         {s.get('pipelines_count', 0)}")
    finally:
        await db.close()


async def pipeline_stats_impl(config_path: str, *, pipeline_id: int | None) -> None:
    """Per-pipeline statistics."""
    _, db = await runtime.init_db(config_path)
    try:
        from tg_agent.services.content_analytics_service import ContentAnalyticsService

        svc = ContentAnalyticsService(db)
        stats = await svc.get_pipeline_stats(pipeline_id=pipeline_id)
        if not stats:
            print("No pipeline stats found.")
            return
        fmt = "{:<30} {:<8} {:<8} {:<8} {:<8} {:<8}"
        print(fmt.format("Pipeline", "Total", "Publ.", "Reject", "Pending", "Rate"))
        print("-" * 78)
        for s in stats:
            print(fmt.format(
                s.pipeline_name[:30],
                str(s.total_generations),
                str(s.total_published),
                str(s.total_rejected),
                str(s.pending_moderation),
                f"{s.success_rate:.0f}%",
            ))
    finally:
        await db.close()


async def daily_impl(config_path: str, *, days: int, pipeline_id: int | None) -> None:
    """Daily generation stats."""
    days = positive_count(days, "--days")
    _, db = await runtime.init_db(config_path)
    try:
        from tg_agent.services.content_analytics_service import ContentAnalyticsService

        svc = ContentAnalyticsService(db)
        rows = await svc.get_daily_stats(days=days, pipeline_id=pipeline_id)
        if not rows:
            print("No data.")
            return
        fmt = "{:<14} {:<12} {:<12}"
        print(fmt.format("Date", "Generated", "Published"))
        print("-" * 38)
        for row in rows:
            if isinstance(row, dict):
                date = row.get("date", "")
                generated = row.get("generations", row.get("count", 0))
                published = row.get("publications", row.get("published", 0))
            else:
                date = getattr(row, "date", "")
                generated = getattr(row, "generations", 0)
                published = getattr(row, "publications", 0)
            print(fmt.format(str(date), str(generated), str(published)))
    finally:
        await db.close()


async def trending_topics_impl(config_path: str, *, days: int, limit: int) -> None:
    """Trending topics/keywords."""
    days = positive_count(days, "--days")
    limit = positive_count(limit, "--limit")
    _, db = await runtime.init_db(config_path)
    try:
        from tg_agent.services.trend_service import TrendService

        svc = TrendService(db)
        topics = await svc.get_trending_topics(days=days, limit=limit)
        if not topics:
            print("No trending topics found.")
            return
        fmt = "{:<4} {:<40} {:<10}"
        print(fmt.format("#", "Keyword", "Count"))
        print("-" * 54)
        for i, t in enumerate(topics, 1):
            print(fmt.format(str(i), str(t.keyword)[:40], str(t.count)))
    finally:
        await db.close()


async def trending_channels_impl(config_path: str, *, days: int, limit: int) -> None:
    """Top channels by activity."""
    days = positive_count(days, "--days")
    limit = positive_count(limit, "--limit")
    _, db = await runtime.init_db(config_path)
    try:
        from tg_agent.services.trend_service import TrendService

        svc = TrendService(db)
        channels = await svc.get_trending_channels(days=days, limit=limit)
        if not channels:
            print("No channel data found.")
            return
        fmt = "{:<4} {:<40} {:<10}"
        print(fmt.format("#", "Channel", "Messages"))
        print("-" * 54)
        for i, ch in enumerate(channels, 1):
            message_count = getattr(ch, "message_count", getattr(ch, "count", 0))
            print(fmt.format(str(i), str(ch.title)[:40], str(message_count)))
    finally:
        await db.close()


async def velocity_impl(config_path: str, *, days: int) -> None:
    """Message volume per day."""
    days = positive_count(days, "--days")
    _, db = await runtime.init_db(config_path)
    try:
        from tg_agent.services.trend_service import TrendService

        svc = TrendService(db)
        velocity = await svc.get_message_velocity(days=days)
        if not velocity:
            print("No velocity data found.")
            return
        fmt = "{:<14} {:<10}"
        print(fmt.format("Date", "Messages"))
        print("-" * 24)
        for v in velocity:
            print(fmt.format(str(v.date), str(v.count)))
    finally:
        await db.close()


async def peak_hours_impl(config_path: str) -> None:
    """Peak activity hours."""
    _, db = await runtime.init_db(config_path)
    try:
        from tg_agent.services.trend_service import TrendService

        svc = TrendService(db)
        hours = await svc.get_peak_hours()
        if not hours:
            print("No peak hours data found.")
            return
        print(f"{'Hour (UTC)':<14} {'Messages'}")
        print("-" * 30)
        for h in hours:
            bar = "█" * max(1, h.count // 10)
            print(f"{h.hour:02d}:00         {h.count} {bar}")
    finally:
        await db.close()


async def calendar_impl(config_path: str, *, limit: int, pipeline_id: int | None) -> None:
    """Upcoming scheduled publications."""
    limit = positive_count(limit, "--limit")
    _, db = await runtime.init_db(config_path)
    try:
        from tg_agent.services.content_calendar_service import ContentCalendarService

        svc = ContentCalendarService(db)
        events = await svc.get_upcoming(limit=limit, pipeline_id=pipeline_id)
        if not events:
            print("No upcoming publications.")
            return
        fmt = "{:<8} {:<20} {:<12} {:<20} {}"
        print(fmt.format("Run ID", "Pipeline", "Status", "Scheduled", "Preview"))
        print("-" * 90)
        for e in events:
            scheduled = str(e.scheduled_time or e.created_at)[:19]
            print(fmt.format(
                str(e.run_id),
                str(e.pipeline_name)[:20],
                str(e.moderation_status),
                scheduled,
                str(e.preview)[:40],
            ))
    finally:
        await db.close()


async def trending_emojis_impl(config_path: str, *, days: int, limit: int) -> None:
    """Trending emojis in messages."""
    days = positive_count(days, "--days")
    limit = positive_count(limit, "--limit")
    _, db = await runtime.init_db(config_path)
    try:
        from tg_agent.services.trend_service import TrendService

        emojis = await TrendService(db).get_trending_emojis(days=days, limit=limit)
        if not emojis:
            print("No emoji reactions found.")
        else:
            print(f"Top {limit} emoji reactions (last {days} days):\n")
            for item in emojis:
                print(f"  {item.emoji}  {item.count}")
    finally:
        await db.close()


async def channel_impl(config_path: str, *, channel_id: int, days: int) -> None:
    """Per-channel statistics overview."""
    days = positive_count(days, "--days")
    _, db = await runtime.init_db(config_path)
    try:
        from tg_agent.services.channel_analytics_service import ChannelAnalyticsService

        svc = ChannelAnalyticsService(db)
        # The report follows the row, not its title: a collected channel may carry
        # none (#2041). A row the store does not know is the miss (#1951). The
        # argument names the row in either spelling, and the report reads by the
        # row's own id (#2358).
        stored = await stored_channel_id(db, channel_id)
        if stored is None:
            cli_error(f"Channel {channel_id} not found")
        channel_id = stored
        ov = await svc.get_channel_overview(channel_id, days=days)
        print(f"Channel: {ov.title or ov.username or channel_id}")
        print(f"Username: {ov.username or '-'}")
        print(f"Subscribers: {ov.subscriber_count if ov.subscriber_count is not None else '-'}")
        if ov.subscriber_delta_week is not None:
            print(f"  Delta week: {'+' if ov.subscriber_delta_week >= 0 else ''}{ov.subscriber_delta_week}")
        if ov.subscriber_delta_month is not None:
            print(f"  Delta month: {'+' if ov.subscriber_delta_month >= 0 else ''}{ov.subscriber_delta_month}")
        print(f"ERR: {ov.err:.2f}%" if ov.err is not None else "ERR: -")
        print(f"ERR24: {ov.err24:.2f}%" if ov.err24 is not None else "ERR24: -")
        print(f"Posts total: {ov.total_posts}")
        print(f"  today / week / period({days}d): {ov.posts_today} / {ov.posts_week} / {ov.posts_month}")
        print(f"Avg views: {ov.avg_views if ov.avg_views is not None else '-'}")
        print(f"Avg forwards: {ov.avg_forwards if ov.avg_forwards is not None else '-'}")
        print(f"Avg reactions: {ov.avg_reactions if ov.avg_reactions is not None else '-'}")

        # Citation stats
        cit = await svc.get_citation_stats(channel_id)
        print("\nCitations (forwards):")
        print(f"  Total: {cit.total_forwards}  Posts: {cit.post_count}  Avg/post: {cit.avg_forwards}")

        # Cross-channel citations
        cross = await svc.get_cross_channel_citations(channel_id, days=days, limit=10)
        if cross:
            print(f"\nCross-channel citations (last {days}d):")
            fmt = "  {:<30} {:<10} {}"
            print(fmt.format("Source", "Citations", "Last date"))
            for row in cross:
                name = row["source_title"] or row["source_username"] or str(row["source_channel_id"])
                print(fmt.format(name[:30], str(row["citation_count"]), (row["latest_date"] or "")[:10]))
        else:
            print(f"\nNo cross-channel citations in last {days}d.")

        # Heatmap (compact text representation)
        heatmap = await svc.get_heatmap(channel_id, days=days)
        if heatmap:
            print(f"\nHeatmap (hour x weekday, last {days}d):")
            # SQLite %w: 0=Sun; reorder to Mon-first
            wd_order = [1, 2, 3, 4, 5, 6, 0]
            wd_labels = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"]
            heat_map = {}
            max_cnt = 1
            for r in heatmap:
                heat_map[(r["weekday"], r["hour"])] = r["count"]
                if r["count"] > max_cnt:
                    max_cnt = r["count"]
            header = "       " + " ".join(f"{h:02d}" for h in range(24))
            print(header)
            for idx, wd in enumerate(wd_order):
                cells = []
                for h in range(24):
                    cnt = heat_map.get((wd, h), 0)
                    pct = cnt / max_cnt if max_cnt else 0
                    if cnt == 0:
                        cells.append("  .")
                    elif pct < 0.33:
                        cells.append("  -")
                    elif pct < 0.66:
                        cells.append("  +")
                    else:
                        cells.append("  *")
                print(f"  {wd_labels[idx]:>3}  " + " ".join(cells))
        else:
            print(f"\nNo heatmap data for last {days}d.")
    finally:
        await db.close()


async def channel_rating_impl(
    config_path: str, *, useful: str | None, genre: str | None, limit: int
) -> None:
    """Channel ratings (usefulness × genre)."""
    limit = min(positive_count(limit, "--limit"), 1000)
    _, db = await runtime.init_db(config_path)
    try:
        from tg_agent.services.channel_analysis_service import ChannelAnalysisService

        svc = ChannelAnalysisService(db)
        ratings = await svc.list_ratings(useful=useful, genre=genre, limit=limit)
        if not ratings:
            print("No channel ratings found.")
            return
        print(f"{'channel_id':<14} {'useful':<8} {'genre':<11} {'conf':<5} {'title'}")
        print("-" * 80)
        for r in ratings:
            title = (r.title or r.username or str(r.channel_id))[:30]
            print(f"{r.channel_id:<14} {r.useful:<8} {r.genre:<11} {r.confidence:<5.2f} {title}")
    finally:
        await db.close()


async def channel_rate_impl(
    config_path: str, *, channel_id: int, model: str | None, sample_size: int
) -> None:
    """Run the LLM judge on one channel and upsert its rating (usefulness × genre).

    Calibration-only: the production usefulness report never calls the LLM.
    """
    config, db = await runtime.init_db(config_path)
    try:
        # Write path (#994): run the LLM judge for one channel and upsert
        # its verdict into channel_ratings. The read-only `channel-rating`
        # branch only lists existing verdicts; this is the single entry point
        # that invokes ChannelAnalysisService.classify_channel.
        from tg_agent.services.channel_analysis_service import ChannelAnalysisService
        from tg_agent.services.provider_service import build_provider_service

        # A channel the store does not know is a miss — not a channel without posts
        # (#1951). The argument names the row in either spelling (#2358).
        stored = await stored_channel_id(db, channel_id)
        if stored is None:
            cli_error(f"Channel {channel_id} not found")
        channel_id = stored

        # build_provider_service snapshots os.environ once and loads DB
        # providers; the registry no longer reads env itself (#1050).
        provider_service = await build_provider_service(db, config)
        if not provider_service.has_providers():
            cli_error(
                "LLM provider is not configured. Add one with `provider add` "
                "or set an API key env var (e.g. OPENAI_API_KEY)."
            )

        # A mistyped --model must NOT silently fall back to the stub
        # provider and persist a meaningless verdict — fail loudly instead
        # (cycle-review #994, both reviewers flagged this as the top risk).
        try:
            provider_callable = provider_service.resolve_provider_callable(model)
        except ValueError as exc:
            cli_error(error_text(exc))

        svc = ChannelAnalysisService(db)
        # Guard against an empty channel before spending a provider call:
        # no posts would otherwise persist a defaulted "useless/original"
        # verdict (n_total=0) that looks valid but carries zero signal.
        # Cap the sample upper bound so a huge --sample-size can't build a
        # prompt that trips token limits / OOM.
        sample_size = min(max(1, sample_size), 200)
        posts = await svc.sample_posts(channel_id, sample_size)
        if not posts:
            print(f"Channel {channel_id} has no text posts to judge; skipping.")
            return

        try:
            rating = await svc.classify_channel(
                channel_id,
                provider_callable=provider_callable,
                sample_size=sample_size,
            )
        except Exception as exc:  # provider/network/parse failure
            cli_error(f"Judge failed for channel {channel_id}: {error_text(exc)}")

        name = rating.title or rating.username or str(rating.channel_id)
        print(f"Channel {rating.channel_id} ({name}):")
        print(f"  useful:     {rating.useful}")
        print(f"  genre:      {rating.genre}")
        print(f"  confidence: {rating.confidence:.2f}")
        print(f"  reason:     {rating.reason or '-'}")
        print(f"  posts seen: {rating.n_total}")
        # Оси калибровки «полезное vs вода» — могут отсутствовать (старая рубрика).
        print(f"  water_score: {rating.water_score if rating.water_score is not None else '-'}")
        if rating.authorship:
            a = rating.authorship
            print(
                f"  authorship: own={a.get('own', 0):.0f}% "
                f"quality_retell={a.get('quality_retell', 0):.0f}% "
                f"rewrite={a.get('rewrite', 0):.0f}%"
            )
        else:
            print("  authorship: -")
    finally:
        await db.close()


async def usefulness_impl(config_path: str, *, limit: int, as_json: bool) -> None:
    """Контент-рейтинг каналов «полезное vs вода» — детерминированный, без LLM.

    Прод-путь сценария 4: эвристики по сэмплу последних постов (штампы/канцелярит
    по Ильяхову + профиль авторскости own/quality_retell/rewrite). Read-only: каналы и
    сообщения не пишутся, провайдер не вызывается. LLM-судья (`channel-rate`) —
    отдельный калибровочный контур и сюда не входит.
    """
    limit = positive_count(limit, "--limit")
    _, db = await runtime.init_db(config_path)
    try:
        samples = await db.filter_repo.fetch_recent_post_samples(
            sample_size=USEFULNESS_SAMPLE_SIZE
        )
        # The notice is for the text report alone: under --json an empty report
        # is the JSON document of no rows, printed below (#2348).
        if not samples and not as_json:
            print("No channels with collected posts found.")
            return
        meta = {
            ch.channel_id: ch
            for ch in await db.get_channels(active_only=False, include_filtered=True)
        }
        rows: list[dict] = []
        for channel_id, posts in samples.items():
            score = score_channel(posts).to_dict()
            channel = meta.get(channel_id)
            rows.append(
                {
                    "channel_id": channel_id,
                    "title": channel.title if channel else None,
                    "username": channel.username if channel else None,
                    "flags": channel.filter_flags if channel else "",
                    **score,
                }
            )
        rows.sort(key=lambda r: (TIER_ORDER[r["tier"]], -r["water_score"], -r["rewrite_share"]))
        # No more rows than there are: a --limit below 1 was refused at the entry (#2369).
        limit = min(limit, len(rows))
        rows = rows[:limit]

        if as_json:
            print(json.dumps(rows, ensure_ascii=False, indent=2))
            return
        header = (
            f"{'channel_id':<14} {'tier':<8} {'W%':>5} {'own%':>5} {'qret%':>5} "
            f"{'rew%':>5} {'posts':>5}  title"
        )
        print(header)
        print("-" * len(header))
        for r in rows:
            title = r["title"] or r["username"] or str(r["channel_id"])
            print(
                f"{r['channel_id']:<14} {r['tier']:<8} {r['water_score']:>5.1f} "
                f"{r['own_share']:>5.1f} {r['quality_retell_share']:>5.1f} "
                f"{r['rewrite_share']:>5.1f} "
                f"{r['n_posts']:>5}  {title[:40]}"
            )
    finally:
        await db.close()


async def authority_impl(
    config_path: str, *, days: int, apply: bool, as_json: bool, limit: int
) -> None:
    """Per-channel authority rating (scoop/noise) + теги тиров auth:A/B/C (#1748).

    Офлайн по собранным постам окна: scoop_rate (кто первый напечатал кластер
    почти-дубликатов), noise_rate (вода/реклама/механика), volume;
    score = scoop_rate * (1 - noise_rate), тиры — терцилями score по пригодным
    каналам. Потребитель метрики — LLM-кураторство дайджеста: тема проходит,
    если её напечатали ≥2 канала тира A/B, эхи тира C покрытием не считаются.
    Без --apply только отчёт (dry-run); --apply сливает тиры в теги каналов,
    не трогая прочие теги (например keep). Без живого Telegram и LLM.
    """
    days = positive_count(days, "--days")
    limit = positive_count(limit, "--limit")
    _, db = await runtime.init_db(config_path)
    try:
        posts = await collect_window_posts(db, days=days)
        # The notice is for the text report alone: under --json an empty window
        # is the envelope with zero counts and no rows (#2348), and --apply
        # writes no tag over it.
        if not posts and not as_json:
            print(f"No posts found in the last {days} days.")
            return
        ratings = compute_authority(posts)
        tiers = assign_tiers(ratings)
        applied = 0
        if apply and tiers:
            applied = sum(
                1 for r in await apply_tier_tags(db, tiers, dry_run=False) if r["written"]
            )
        meta = {
            ch.channel_id: ch
            for ch in await db.get_channels(active_only=False, include_filtered=True)
        }
        rows: list[dict] = []
        for cid, r in ratings.items():
            channel = meta.get(cid)
            rows.append(
                {
                    "channel_id": cid,
                    "title": channel.title if channel else None,
                    "username": channel.username if channel else None,
                    "volume": r.volume,
                    "noise_count": r.noise_count,
                    "noise_rate": round(r.noise_rate, 4),
                    "participations": r.participations,
                    "scoops": r.scoops,
                    "scoop_rate": round(r.scoop_rate, 4),
                    "score": round(r.score, 4),
                    "tier": tiers.get(cid),
                }
            )
        rows.sort(key=lambda x: (-x["score"], -x["volume"]))
        tier_counts = {"A": 0, "B": 0, "C": 0}
        for tier in tiers.values():
            tier_counts[tier] += 1
        limit = min(limit, len(rows))
        shown = rows[:limit]
        if as_json:
            print(
                json.dumps(
                    {
                        "window_days": days,
                        "posts": len(posts),
                        "channels": len(rows),
                        "tiers": tier_counts,
                        "applied": applied,
                        "rows": shown,
                    },
                    ensure_ascii=False,
                    indent=2,
                )
            )
            return
        mode = "applied" if apply else "dry-run"
        print(
            f"authority window={days}d posts={len(posts)} channels={len(rows)} "
            f"tiers A/B/C={tier_counts['A']}/{tier_counts['B']}/{tier_counts['C']} "
            f"tags_written={applied} ({mode})"
        )
        header = (
            f"{'channel_id':<14} {'tier':<4} {'vol':>5} {'noise':>5} {'n%':>5} "
            f"{'parts':>6} {'scoop':>5} {'s%':>5} {'score':>6}  title"
        )
        print(header)
        print("-" * len(header))
        for r in shown:
            title = r["title"] or r["username"] or str(r["channel_id"])
            print(
                f"{r['channel_id']:<14} {r['tier'] or '-':<4} {r['volume']:>5} "
                f"{r['noise_count']:>5} {r['noise_rate']:>5.2f} {r['participations']:>6} "
                f"{r['scoops']:>5} {r['scoop_rate']:>5.2f} {r['score']:>6.2f}  {title[:40]}"
            )
    finally:
        await db.close()


# --------------------------------------------------------------------------- #
# argparse adapter — thin dispatch over the *_impl functions
# --------------------------------------------------------------------------- #

def run(args: argparse.Namespace) -> None:
    """Dispatch the parsed argparse Namespace to the matching ``*_impl``.

    Reads each flag with ``getattr`` and the parser's declared default so the
    partial Namespaces built by the command tests keep resolving (grabli #1117).
    The Typer command bodies in ``typer_commands.py`` call the ``*_impl``
    functions directly, bypassing this adapter.
    """
    action = getattr(args, "analytics_action", None) or "top"
    config_path = args.config
    date_from = getattr(args, "date_from", None)
    date_to = getattr(args, "date_to", None)

    if action == "top":
        coro = top_impl(
            config_path,
            limit=getattr(args, "limit", 20),
            date_from=date_from,
            date_to=date_to,
        )
    elif action == "content-types":
        coro = content_types_impl(config_path, date_from=date_from, date_to=date_to)
    elif action == "hourly":
        coro = hourly_impl(config_path, date_from=date_from, date_to=date_to)
    elif action == "summary":
        coro = summary_impl(config_path)
    elif action == "pipeline-stats":
        coro = pipeline_stats_impl(config_path, pipeline_id=getattr(args, "pipeline_id", None))
    elif action == "daily":
        coro = daily_impl(
            config_path,
            days=getattr(args, "days", 30),
            pipeline_id=getattr(args, "pipeline_id", None),
        )
    elif action == "trending-topics":
        coro = trending_topics_impl(
            config_path, days=getattr(args, "days", 7), limit=getattr(args, "limit", 20)
        )
    elif action == "trending-channels":
        coro = trending_channels_impl(
            config_path, days=getattr(args, "days", 7), limit=getattr(args, "limit", 20)
        )
    elif action == "velocity":
        coro = velocity_impl(config_path, days=getattr(args, "days", 30))
    elif action == "peak-hours":
        coro = peak_hours_impl(config_path)
    elif action == "calendar":
        coro = calendar_impl(
            config_path,
            limit=getattr(args, "limit", 20),
            pipeline_id=getattr(args, "pipeline_id", None),
        )
    elif action == "trending-emojis":
        coro = trending_emojis_impl(
            config_path, days=getattr(args, "days", 7), limit=getattr(args, "limit", 20)
        )
    elif action == "channel":
        coro = channel_impl(config_path, channel_id=args.channel_id, days=getattr(args, "days", 30))
    elif action == "channel-rating":
        coro = channel_rating_impl(
            config_path,
            useful=getattr(args, "useful", None),
            genre=getattr(args, "genre", None),
            limit=getattr(args, "limit", 50),
        )
    elif action == "usefulness":
        coro = usefulness_impl(
            config_path,
            limit=getattr(args, "limit", 100),
            as_json=getattr(args, "json", False),
        )
    elif action == "channel-rate":
        coro = channel_rate_impl(
            config_path,
            channel_id=args.channel_id,
            model=getattr(args, "model", None),
            sample_size=getattr(args, "sample_size", 40),
        )
    elif action == "authority":
        coro = authority_impl(
            config_path,
            days=getattr(args, "days", DEFAULT_WINDOW_DAYS),
            apply=getattr(args, "apply", False),
            as_json=getattr(args, "json", False),
            limit=getattr(args, "limit", 100),
        )
    else:
        coro = top_impl(
            config_path,
            limit=getattr(args, "limit", 20),
            date_from=date_from,
            date_to=date_to,
        )

    asyncio.run(coro)


# --------------------------------------------------------------------------- #
# analytics → top / content-types / hourly / summary / daily / pipeline-stats /
#   trending-topics / trending-channels / velocity / peak-hours / calendar /
#   trending-emojis / channel / channel-rating / channel-rate / authority
# --------------------------------------------------------------------------- #

analytics_app = typer.Typer(no_args_is_help=True, help="Message analytics")


@analytics_app.command("top")
def analytics_top(
    ctx: typer.Context,
    limit: int = typer.Option(20, "--limit", min=1, help="Number of results (default: 20)"),
    date_from: str | None = typer.Option(None, "--date-from", help="Start date (YYYY-MM-DD)"),
    date_to: str | None = typer.Option(None, "--date-to", help="End date (YYYY-MM-DD)"),
) -> None:
    """Top messages by reactions."""
    apply_startup(ctx)
    date_from, date_to = resolve_date_bounds(date_from, date_to)
    run_async(top_impl(ctx.obj.config, limit=limit, date_from=date_from, date_to=date_to))


@analytics_app.command("content-types")
def analytics_content_types(
    ctx: typer.Context,
    date_from: str | None = typer.Option(None, "--date-from", help="Start date (YYYY-MM-DD)"),
    date_to: str | None = typer.Option(None, "--date-to", help="End date (YYYY-MM-DD)"),
) -> None:
    """Engagement by content type."""
    apply_startup(ctx)
    date_from, date_to = resolve_date_bounds(date_from, date_to)
    run_async(content_types_impl(ctx.obj.config, date_from=date_from, date_to=date_to))


@analytics_app.command("hourly")
def analytics_hourly(
    ctx: typer.Context,
    date_from: str | None = typer.Option(None, "--date-from", help="Start date (YYYY-MM-DD)"),
    date_to: str | None = typer.Option(None, "--date-to", help="End date (YYYY-MM-DD)"),
) -> None:
    """Hourly activity patterns."""
    apply_startup(ctx)
    date_from, date_to = resolve_date_bounds(date_from, date_to)
    run_async(hourly_impl(ctx.obj.config, date_from=date_from, date_to=date_to))


@analytics_app.command("summary")
def analytics_summary(ctx: typer.Context) -> None:
    """Content generation summary."""
    apply_startup(ctx)
    run_async(summary_impl(ctx.obj.config))


@analytics_app.command("daily")
def analytics_daily(
    ctx: typer.Context,
    days: int = typer.Option(
        30, "--days", min=1, max=MAX_ANALYTICS_DAYS, help="Number of days (default: 30)"
    ),
    pipeline_id: int | None = typer.Option(None, "--pipeline-id"),
) -> None:
    """Daily generation stats."""
    apply_startup(ctx)
    run_async(daily_impl(ctx.obj.config, days=days, pipeline_id=pipeline_id))


@analytics_app.command("pipeline-stats")
def analytics_pipeline_stats(
    ctx: typer.Context,
    pipeline_id: int | None = typer.Option(None, "--pipeline-id"),
) -> None:
    """Per-pipeline statistics."""
    apply_startup(ctx)
    run_async(pipeline_stats_impl(ctx.obj.config, pipeline_id=pipeline_id))


@analytics_app.command("trending-topics")
def analytics_trending_topics(
    ctx: typer.Context,
    days: int = typer.Option(7, "--days", min=1, help="Number of days (default: 7)"),
    limit: int = typer.Option(20, "--limit", min=1),
) -> None:
    """Trending topics/keywords."""
    apply_startup(ctx)
    run_async(trending_topics_impl(ctx.obj.config, days=days, limit=limit))


@analytics_app.command("trending-channels")
def analytics_trending_channels(
    ctx: typer.Context,
    days: int = typer.Option(7, "--days", min=1, help="Number of days (default: 7)"),
    limit: int = typer.Option(20, "--limit", min=1),
) -> None:
    """Top channels by activity."""
    apply_startup(ctx)
    run_async(trending_channels_impl(ctx.obj.config, days=days, limit=limit))


@analytics_app.command("velocity")
def analytics_velocity(
    ctx: typer.Context,
    days: int = typer.Option(30, "--days", min=1, help="Number of days (default: 30)"),
) -> None:
    """Message volume per day."""
    apply_startup(ctx)
    run_async(velocity_impl(ctx.obj.config, days=days))


@analytics_app.command("peak-hours")
def analytics_peak_hours(ctx: typer.Context) -> None:
    """Peak activity hours."""
    apply_startup(ctx)
    run_async(peak_hours_impl(ctx.obj.config))


@analytics_app.command("calendar")
def analytics_calendar(
    ctx: typer.Context,
    limit: int = typer.Option(20, "--limit", min=1, max=MAX_CLI_LIMIT),
    pipeline_id: int | None = typer.Option(None, "--pipeline-id"),
) -> None:
    """Upcoming scheduled publications."""
    apply_startup(ctx)
    run_async(calendar_impl(ctx.obj.config, limit=limit, pipeline_id=pipeline_id))


@analytics_app.command("trending-emojis")
def analytics_trending_emojis(
    ctx: typer.Context,
    days: int = typer.Option(
        7, "--days", min=1, max=MAX_ANALYTICS_DAYS, help="Number of days (default: 7)"
    ),
    limit: int = typer.Option(20, "--limit", min=1, max=MAX_CLI_LIMIT),
) -> None:
    """Trending emojis in messages."""
    apply_startup(ctx)
    run_async(trending_emojis_impl(ctx.obj.config, days=days, limit=limit))


@analytics_app.command("channel", context_settings=_NEG_ID_POSITIONAL)
def analytics_channel(
    ctx: typer.Context,
    channel_id: int = typer.Argument(
        ..., help="Channel id: bare (1001900183) or Telegram-marked (-1001001900183)"
    ),
    days: int = typer.Option(30, "--days", min=1, help="Time window in days (default: 30)"),
) -> None:
    """Per-channel statistics overview."""
    apply_startup(ctx)
    run_async(channel_impl(ctx.obj.config, channel_id=channel_id, days=days))


@analytics_app.command("channel-rating")
def analytics_channel_rating(
    ctx: typer.Context,
    useful: AnalyticsUseful | None = typer.Option(None, "--useful", help="Filter by usefulness axis"),
    genre: AnalyticsGenre | None = typer.Option(None, "--genre", help="Filter by genre axis"),
    limit: int = typer.Option(50, "--limit", min=1, help="Max rows (default: 50)"),
) -> None:
    """Channel ratings (usefulness × genre)."""
    apply_startup(ctx)
    run_async(
        channel_rating_impl(
            ctx.obj.config,
            useful=useful.value if useful else None,
            genre=genre.value if genre else None,
            limit=limit,
        )
    )


@analytics_app.command("channel-rate", context_settings=_NEG_ID_POSITIONAL)
def analytics_channel_rate(
    ctx: typer.Context,
    channel_id: int = typer.Argument(
        ..., help="Channel id: bare (1001900183) or Telegram-marked (-1001001900183)"
    ),
    model: str | None = typer.Option(None, "--model", help="LLM model/provider name"),
    sample_size: int = typer.Option(
        40, "--sample-size", help="Number of recent posts to sample for the judge (default: 40)"
    ),
) -> None:
    """CALIBRATION ONLY: run the LLM judge on one channel (provider spend).

    Прод-рейтинг считается без LLM (`analytics usefulness`); вердикты судьи —
    ground truth для калибровки его порогов (сценарий 4, 22.10.26).
    """
    apply_startup(ctx)
    run_async(
        channel_rate_impl(
            ctx.obj.config, channel_id=channel_id, model=model, sample_size=sample_size
        )
    )


@analytics_app.command("usefulness")
def analytics_usefulness(
    ctx: typer.Context,
    limit: int = typer.Option(100, "--limit", min=1, help="Max rows (default: 100)"),
    as_json: bool = typer.Option(False, "--json", help="Output as JSON"),
) -> None:
    """Content-usefulness rating per channel (water vs useful) — no LLM."""
    apply_startup(ctx)
    run_async(usefulness_impl(ctx.obj.config, limit=limit, as_json=as_json))


@analytics_app.command("authority")
def analytics_authority(
    ctx: typer.Context,
    days: int = typer.Option(
        DEFAULT_WINDOW_DAYS,
        "--days",
        min=1,
        max=MAX_ANALYTICS_DAYS,
        help="Collection window in days (default: 30)",
    ),
    apply: bool = typer.Option(
        False, "--apply", help="Write tier tags (auth:A/B/C) to channels; default is a dry-run"
    ),
    as_json: bool = typer.Option(False, "--json", help="Output as JSON"),
    limit: int = typer.Option(100, "--limit", min=1, help="Max rows (default: 100)"),
) -> None:
    """Per-channel authority rating (scoop/noise) — digest source tiers (#1748).

    Offline over collected posts; default prints a dry-run report, --apply
    merges tier tags (auth:A/B/C) into existing channel tags.
    """
    apply_startup(ctx)
    run_async(
        authority_impl(ctx.obj.config, days=days, apply=apply, as_json=as_json, limit=limit)
    )
