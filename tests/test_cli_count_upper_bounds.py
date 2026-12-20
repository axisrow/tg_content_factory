"""Upper bounds on CLI count options prevent downstream OverflowError (#2451)."""

from __future__ import annotations

import inspect

import pytest
from typer.testing import CliRunner

from tg_agent.cli.commands.analytics import (
    MAX_ANALYTICS_DAYS,
    analytics_calendar,
    analytics_trending_emojis,
)
from tg_agent.cli.commands.common import MAX_CLI_LIMIT
from tg_agent.cli.commands.dialogs import dialogs_join_status, dialogs_sent_list
from tg_agent.cli.commands.image import image_generated
from tg_agent.cli.commands.messages import messages_sent
from tg_agent.cli.commands.photo_loader import photo_loader_items
from tg_agent.cli.commands.pipeline import pipeline_moderation_list
from tg_agent.cli.typer_app import app
from tg_agent.cli.typer_commands import search


@pytest.mark.parametrize(
    ("fn", "param_name", "expected_max"),
    [
        (search, "limit", MAX_CLI_LIMIT),
        (messages_sent, "limit", MAX_CLI_LIMIT),
        (dialogs_sent_list, "limit", MAX_CLI_LIMIT),
        (dialogs_join_status, "limit", MAX_CLI_LIMIT),
        (analytics_calendar, "limit", MAX_CLI_LIMIT),
        (analytics_trending_emojis, "days", MAX_ANALYTICS_DAYS),
        (analytics_trending_emojis, "limit", MAX_CLI_LIMIT),
        (pipeline_moderation_list, "limit", MAX_CLI_LIMIT),
        (photo_loader_items, "limit", MAX_CLI_LIMIT),
        (image_generated, "limit", MAX_CLI_LIMIT),
    ],
)
def test_cli_count_options_declare_upper_bound(fn, param_name: str, expected_max: int):
    option = inspect.signature(fn).parameters[param_name].default
    assert option.min == 1
    assert option.max == expected_max


#: One past ``MAX_CLI_LIMIT`` — the first value the option refuses.
HUGE = str(2**63 - 1)


@pytest.mark.parametrize(
    "argv",
    [
        ["search", "needle", "--limit", HUGE],
        ["messages", "sent", "--limit", HUGE],
        ["dialogs", "sent-list", "--limit", HUGE],
        ["dialogs", "join-status", "--limit", HUGE],
        ["analytics", "calendar", "--limit", HUGE],
        ["analytics", "trending-emojis", "--days", HUGE],
        ["analytics", "trending-emojis", "--limit", HUGE],
        ["pipeline", "moderation-list", "--limit", HUGE],
        ["photo-loader", "items", "--limit", HUGE],
        ["image", "generated", "--limit", HUGE],
    ],
)
def test_cli_refuses_huge_count_values_with_exit_2(argv: list[str]):
    result = CliRunner().invoke(app, argv)
    assert result.exit_code == 2
