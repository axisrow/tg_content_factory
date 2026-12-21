"""Upper bounds on CLI count options prevent downstream OverflowError (#2451, #2455)."""

from __future__ import annotations

import inspect
import time

import pytest
from apscheduler.triggers.interval import IntervalTrigger
from typer.testing import CliRunner

from tg_agent.cli.commands.analytics import (
    MAX_ANALYTICS_DAYS,
    analytics_calendar,
    analytics_trending_channels,
    analytics_trending_emojis,
)
from tg_agent.cli.commands.common import MAX_CLI_LIMIT, MAX_INTERVAL_MINUTES
from tg_agent.cli.commands.dialogs import dialogs_join_status, dialogs_sent_list
from tg_agent.cli.commands.dm import archive_list, drafts_list, journal_list
from tg_agent.cli.commands.filter import filter_analyze
from tg_agent.cli.commands.image import image_generated
from tg_agent.cli.commands.messages import messages_sent
from tg_agent.cli.commands.photo_loader import (
    photo_loader_auto_create,
    photo_loader_auto_update,
    photo_loader_items,
)
from tg_agent.cli.commands.ping import ping_create, ping_update
from tg_agent.cli.commands.pipeline import (
    pipeline_add,
    pipeline_dry_run_count,
    pipeline_edit,
    pipeline_generate,
    pipeline_generate_stream,
    pipeline_moderation_list,
    pipeline_queue,
    pipeline_run,
    pipeline_runs,
)
from tg_agent.cli.commands.search_query import search_query_add, search_query_edit
from tg_agent.cli.commands.seeding import (
    add_command as seeding_add,
)
from tg_agent.cli.commands.seeding import (
    list_command as seeding_list,
)
from tg_agent.cli.commands.seeding import (
    samples_command as seeding_samples,
)
from tg_agent.cli.commands.seeding import (
    schedule_command as seeding_schedule,
)
from tg_agent.cli.commands.seeding import (
    stats_command as seeding_stats,
)
from tg_agent.cli.commands.seeding import (
    validate_command as seeding_validate,
)
from tg_agent.cli.commands.translate import translate_detect, translate_run
from tg_agent.cli.typer_app import app
from tg_agent.cli.typer_commands import search


@pytest.mark.parametrize(
    ("fn", "param_name", "expected_max", "expected_min"),
    [
        (search, "limit", MAX_CLI_LIMIT, 1),
        (search, "min_length", MAX_CLI_LIMIT, None),
        (search, "max_length", MAX_CLI_LIMIT, 1),
        (messages_sent, "limit", MAX_CLI_LIMIT, 1),
        (dialogs_sent_list, "limit", MAX_CLI_LIMIT, 1),
        (dialogs_join_status, "limit", MAX_CLI_LIMIT, 1),
        (analytics_calendar, "limit", MAX_CLI_LIMIT, 1),
        (analytics_trending_emojis, "days", MAX_ANALYTICS_DAYS, 1),
        (analytics_trending_emojis, "limit", MAX_CLI_LIMIT, 1),
        (analytics_trending_channels, "limit", MAX_CLI_LIMIT, 1),
        (pipeline_moderation_list, "limit", MAX_CLI_LIMIT, 1),
        (photo_loader_items, "limit", MAX_CLI_LIMIT, 1),
        (image_generated, "limit", MAX_CLI_LIMIT, 1),
        # --2455: dm listings page the store with LIMIT/OFFSET bindings.
        (drafts_list, "limit", MAX_CLI_LIMIT, 1),
        (journal_list, "limit", MAX_CLI_LIMIT, 1),
        (journal_list, "offset", MAX_CLI_LIMIT, 0),
        (archive_list, "limit", MAX_CLI_LIMIT, 1),
        # --2455: pipeline listings and the run context window reach SQL LIMIT.
        (pipeline_runs, "limit", MAX_CLI_LIMIT, 1),
        (pipeline_queue, "limit", MAX_CLI_LIMIT, 1),
        (pipeline_run, "limit", MAX_CLI_LIMIT, 1),
        (pipeline_generate_stream, "limit", MAX_CLI_LIMIT, 1),
        # --2455: interval/ab-variants keep their #2445 service floor; the option
        # carries only the upper bound the consumer needs.
        (pipeline_add, "interval", MAX_INTERVAL_MINUTES, None),
        (pipeline_edit, "interval", MAX_INTERVAL_MINUTES, None),
        (pipeline_add, "ab_variants", MAX_CLI_LIMIT, 1),
        (pipeline_edit, "ab_variants", MAX_CLI_LIMIT, None),
        (pipeline_generate, "ab_variants", MAX_CLI_LIMIT, 1),
        # --2455: the since window feeds datetime arithmetic (dry-run-count confirmed).
        (pipeline_add, "since_value", MAX_ANALYTICS_DAYS, None),
        (pipeline_dry_run_count, "since_value", MAX_ANALYTICS_DAYS, None),
        # --2455: store reads and backfills with LIMIT bindings.
        (seeding_list, "limit", MAX_CLI_LIMIT, 1),
        (search_query_add, "interval", MAX_INTERVAL_MINUTES, 1),
        (search_query_add, "max_length", MAX_CLI_LIMIT, 1),
        (search_query_edit, "interval", MAX_INTERVAL_MINUTES, 1),
        (search_query_edit, "max_length", MAX_CLI_LIMIT, 1),
        (translate_detect, "batch_size", MAX_CLI_LIMIT, 1),
        (translate_run, "limit", MAX_CLI_LIMIT, 1),
        (filter_analyze, "sample_size", MAX_CLI_LIMIT, None),
        (photo_loader_auto_create, "interval", MAX_INTERVAL_MINUTES, None),
        (photo_loader_auto_update, "interval", MAX_INTERVAL_MINUTES, None),
        # --2455: days windows that feed timedelta/datetime arithmetic.
        (seeding_stats, "days", MAX_ANALYTICS_DAYS, 1),
        (seeding_samples, "days", MAX_ANALYTICS_DAYS, 1),
        (seeding_validate, "days", MAX_ANALYTICS_DAYS, 1),
        (seeding_add, "days", MAX_ANALYTICS_DAYS, 1),
        (seeding_schedule, "days", MAX_ANALYTICS_DAYS, 1),
        (ping_create, "days", MAX_ANALYTICS_DAYS, 1),
        (ping_update, "days", MAX_ANALYTICS_DAYS, 1),
    ],
)
def test_cli_count_options_declare_upper_bound(
    fn, param_name: str, expected_max: int, expected_min: int | None
):
    option = inspect.signature(fn).parameters[param_name].default
    assert option.max == expected_max
    assert option.min == expected_min


#: One past ``MAX_CLI_LIMIT`` — the first value the option refuses.
HUGE = str(2**63 - 1)

#: Inside the store ceiling but past the scheduler's ``IntervalTrigger``: a
#: pipeline/search-query/photo interval this long puts ``now + timedelta``
#: past year 9999, which overflows the consumer, not the store (review round 1).
SCHEDULER_BREAKING_MINUTES = str(10**12)


@pytest.mark.parametrize(
    "argv",
    [
        ["search", "needle", "--limit", HUGE],
        ["search", "needle", "--min-length", HUGE],
        ["search", "needle", "--max-length", HUGE],
        ["messages", "sent", "--limit", HUGE],
        ["dialogs", "sent-list", "--limit", HUGE],
        ["dialogs", "join-status", "--limit", HUGE],
        ["analytics", "calendar", "--limit", HUGE],
        ["analytics", "trending-emojis", "--days", HUGE],
        ["analytics", "trending-emojis", "--limit", HUGE],
        ["analytics", "trending-channels", "--limit", HUGE],
        ["pipeline", "moderation-list", "--limit", HUGE],
        ["photo-loader", "items", "--limit", HUGE],
        ["image", "generated", "--limit", HUGE],
        # --2455.
        ["dm", "drafts", "list", "--limit", HUGE],
        ["dm", "journal", "list", "--limit", HUGE],
        ["dm", "journal", "list", "--offset", HUGE],
        ["dm", "archive", "list", "--limit", HUGE],
        ["pipeline", "runs", "1", "--limit", HUGE],
        ["pipeline", "queue", "1", "--limit", HUGE],
        ["pipeline", "run", "1", "--limit", HUGE],
        ["pipeline", "generate-stream", "1", "--limit", HUGE],
        ["pipeline", "add", "p", "--interval", HUGE],
        ["pipeline", "edit", "1", "--interval", HUGE],
        # Below the store ceiling but past the scheduler's IntervalTrigger:
        # now + timedelta(minutes=N) would land past year 9999 (review round 1).
        ["pipeline", "add", "p", "--interval", SCHEDULER_BREAKING_MINUTES],
        ["search-query", "add", "probe", "--interval", SCHEDULER_BREAKING_MINUTES],
        ["photo-loader", "auto-update", "1", "--interval", SCHEDULER_BREAKING_MINUTES],
        ["pipeline", "add", "p", "--ab-variants", HUGE],
        ["pipeline", "edit", "1", "--ab-variants", HUGE],
        ["pipeline", "generate", "1", "--ab-variants", HUGE],
        ["pipeline", "dry-run-count", "--source", "1900000107", "--since-value", HUGE],
        ["pipeline", "dry-run-count", "--source", "1900000107", "--since-value", HUGE, "--since-unit", "m"],
        ["pipeline", "add", "p", "--since-value", HUGE],
        ["seeding", "list", "--limit", HUGE],
        ["seeding", "stats", "1900000107", "--days", HUGE],
        ["seeding", "samples", "--chat", "1900000107", "--days", HUGE],
        ["seeding", "validate", "scenario.json", "--chat", "1900000107", "--days", HUGE],
        [
            "seeding", "add", "scenario.json", "--chat", "1900000107", "--thread", "1",
            "--start-at", "2026-12-25T10:00:00+00:00", "--days", HUGE,
        ],
        ["seeding", "schedule", "1", "--days", HUGE],
        ["search-query", "add", "probe", "--interval", HUGE],
        ["search-query", "add", "probe", "--max-length", HUGE],
        ["search-query", "edit", "1", "--interval", HUGE],
        ["search-query", "edit", "1", "--max-length", HUGE],
        ["translate", "detect", "--batch-size", HUGE],
        ["translate", "run", "--limit", HUGE],
        ["filter", "analyze", "--sample-size", HUGE],
        [
            "photo-loader", "auto-create", "--phone", "+79000000001", "--target",
            "1900000107", "--folder", "probe", "--interval", HUGE,
        ],
        ["photo-loader", "auto-update", "1", "--interval", HUGE],
        [
            "ping", "create", "--phone", "+79000000001", "--username", "probe_user",
            "--text", "hi", "--days", HUGE,
        ],
        ["ping", "update", "1", "--days", HUGE],
    ],
)
def test_cli_refuses_huge_count_values_with_exit_2(argv: list[str]):
    result = CliRunner().invoke(app, argv)
    assert result.exit_code == 2


def test_max_interval_minutes_builds_an_interval_trigger_in_the_farthest_zone(
    monkeypatch: pytest.MonkeyPatch,
):
    """The constant's own consumer constructs at UTC+14 (round-2 review).

    ``IntervalTrigger`` adds the interval to ``datetime.now`` in the process's
    local zone, so a ceiling computed against UTC must carry headroom for the
    zone offset; ``MAX_INTERVAL_MINUTES`` reserves two days.
    """
    if not hasattr(time, "tzset"):
        pytest.skip("no tzset on this platform")
    zone_before = time.tzname
    monkeypatch.setenv("TZ", "Pacific/Kiritimati")  # UTC+14 — the farthest offset
    time.tzset()
    try:
        IntervalTrigger(minutes=MAX_INTERVAL_MINUTES)
    finally:
        # Undo BEFORE tzset: monkeypatch's own undo runs in teardown, after this
        # finally — a tzset() over the still-patched TZ re-reads it and keeps
        # this pytest worker in UTC+14 for every later test (round-3 review).
        monkeypatch.undo()
        time.tzset()
        assert time.tzname == zone_before
