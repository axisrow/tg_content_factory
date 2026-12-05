"""``search-query --chats`` with the documented ``-100…`` chat id, end to end (#2029).

``docs/features/search.md`` shows ``--chats "@chat1, -1001234567890"``. The marked
form reached the stored filter as typed and named no stored channel there: ``add``
exited 0 with a "не найдены" warning and ``run`` counted nothing.

Fake/harness only: no live Telegram, a tmp-dir DB through ``cli_env``, the
production Typer ``app`` over ``CliRunner``.
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
from unittest.mock import AsyncMock, patch

import pytest
from typer.testing import CliRunner

from tg_agent.cli.typer_app import app
from tg_agent.models import Channel, Message

pytestmark = pytest.mark.aiosqlite_serial

#: Bare ids as the store keeps them; ``-100<bare>`` is each one's marked form.
CHANNEL = 1234567890
NEIGHBOUR = 1234567891


def _seed(db) -> None:
    """Two channels carrying the word; the counts differ, so a run's count says which one was filtered to."""
    now = datetime.now(timezone.utc)
    for channel_id, username, texts in (
        (CHANNEL, "somechannel", ["target here", "target again"]),
        (NEIGHBOUR, "otherchannel", ["target elsewhere"]),
    ):
        asyncio.run(db.add_channel(Channel(channel_id=channel_id, title=username, username=username)))
        for i, text in enumerate(texts):
            asyncio.run(db.insert_message(Message(channel_id=channel_id, message_id=i + 1, text=text, date=now)))


def test_marked_chat_id_filters_to_its_channel_from_add_and_edit(cli_env):
    _seed(cli_env)
    runner = CliRunner()

    # Every command body closes the DB in its ``finally``; one flow, one open DB.
    with patch.object(cli_env, "close", new=AsyncMock()):
        added = runner.invoke(app, ["search-query", "add", "target", "--chats", f"-100{CHANNEL}"])
        assert added.exit_code == 0, added.output
        assert "Added search query id=1: target" in added.output
        assert "Warning" not in added.output, added.output

        ran = runner.invoke(app, ["search-query", "run", "1"])
        assert ran.exit_code == 0, ran.output
        assert "Search query id=1 executed: 2 matches found." in ran.output

        # ``edit`` keeps Click's strict option checking (no _NEG_ID_POSITIONAL):
        # the marked id must still arrive as the value of ``--chats``.
        edited = runner.invoke(app, ["search-query", "edit", "1", "--chats", f"-100{NEIGHBOUR}"])
        assert edited.exit_code == 0, edited.output
        assert "Updated search query id=1" in edited.output
        assert "Warning" not in edited.output, edited.output

        ran = runner.invoke(app, ["search-query", "run", "1"])
        assert ran.exit_code == 0, ran.output
        assert "Search query id=1 executed: 1 matches found." in ran.output

        got = runner.invoke(app, ["search-query", "get", "1"])
        assert got.exit_code == 0, got.output
        assert f"Chats: -100{NEIGHBOUR}" in got.output
        assert "Warning" not in got.output, got.output
