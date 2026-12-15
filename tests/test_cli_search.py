"""Tests for CLI search: date-window filters and json/text output formats.

The digest workflow (skills/tg-agent/digest.md) pulls its 24h window through
``search --date-from --date-to --format json`` — these tests pin that contract.
"""
from __future__ import annotations

import asyncio
import csv
import io
import json
from datetime import datetime, timezone
from unittest.mock import AsyncMock, patch

import pytest
import typer

from tests.helpers import cli_add_channel as _add_channel
from tests.helpers import cli_ns as _ns
from tg_agent.models import Message

FRESH = datetime(2025, 1, 1, 12, 0, 0, tzinfo=timezone.utc)
OLD = datetime(2024, 12, 30, 12, 0, 0, tzinfo=timezone.utc)
pytestmark = pytest.mark.aiosqlite_serial


def _add_message(db, message_id: int, text: str, date: datetime, media_type: str | None = None) -> None:
    asyncio.run(
        db.insert_message(
            Message(
                channel_id=100, message_id=message_id, text=text, date=date, media_type=media_type
            )
        )
    )


def _seed(db) -> None:
    _add_channel(db, channel_id=100, title="DigestCh")
    _add_message(db, 1, "новый релиз нейросети от OpenAI", FRESH)
    _add_message(db, 2, "старая новость про нейросети", OLD)


def _run_search(**overrides) -> None:
    """Invoke the argparse-path ``run()``; unset attrs fall back to run()'s defaults."""
    from tg_agent.cli.commands.search import run

    kwargs = {"query": "нейросети", "mode": "local"}
    kwargs.update(overrides)
    run(_ns(**kwargs))


def test_search_json_respects_date_window(cli_env, capsys):
    _seed(cli_env)

    _run_search(date_from="2025-01-01", date_to="2025-01-01", output_format="json")

    data = json.loads(capsys.readouterr().out)
    assert data["error"] is None
    assert data["total"] == 1
    assert data["has_more"] is False
    assert data["query"] == "нейросети"
    assert len(data["messages"]) == 1
    hit = data["messages"][0]
    assert hit["message_id"] == 1
    assert hit["date"].startswith("2025-01-01")
    assert hit["channel_title"] == "DigestCh"
    assert "нейросети от OpenAI" in hit["text"]


def test_search_json_without_window_returns_all(cli_env, capsys):
    _seed(cli_env)

    _run_search(output_format="json")

    data = json.loads(capsys.readouterr().out)
    assert {item["message_id"] for item in data["messages"]} == {1, 2}


def test_search_text_format_unchanged(cli_env, capsys):
    _seed(cli_env)

    _run_search(date_from="2025-01-01", date_to="2025-01-01")

    out = capsys.readouterr().out
    assert "Found" in out
    assert "нейросети от OpenAI" in out
    assert "старая новость" not in out
    assert '"message_id"' not in out  # stays text, not json


def test_search_date_window_rejected_for_windowless_live_modes(cli_env, capsys):
    # my_chats/channel take no date bounds — refused BEFORE any pool init, not
    # silently ignored (#1350 class): exit 1, the reason on stderr, nothing on
    # stdout (#2240). --mode telegram accepts the window since #1750.
    init_pool = AsyncMock(side_effect=AssertionError("a pool was opened"))
    with patch("tg_agent.cli.runtime.init_pool", init_pool), pytest.raises(typer.Exit) as excinfo:
        _run_search(mode="my_chats", date_from="2025-01-01")

    assert excinfo.value.exit_code == 1
    captured = capsys.readouterr()
    assert captured.out == ""
    assert "only supported with modes" in captured.err
    init_pool.assert_not_awaited()


def test_search_batch_json_envelope_per_query(cli_env, capsys):
    # Batch sweep: several keywords in ONE call, per-query envelope preserved —
    # total/has_more/error are the digest workflow's completeness signal.
    _seed(cli_env)

    _run_search(query=["нейросети", "OpenAI"], output_format="json")

    data = json.loads(capsys.readouterr().out)
    assert set(data) == {"queries"}
    first, second = data["queries"]
    assert first["query"] == "нейросети"
    assert first["total"] == 2
    assert first["has_more"] is False
    assert first["error"] is None
    assert {m["message_id"] for m in first["messages"]} == {1, 2}
    assert second["query"] == "OpenAI"
    assert second["total"] == 1
    assert [m["message_id"] for m in second["messages"]] == [1]


def test_search_batch_requires_json_format(cli_env, capsys):
    # A batch asked in another format is refused, not a silent exit 0 (#2240).
    _seed(cli_env)

    with pytest.raises(typer.Exit) as excinfo:
        _run_search(query=["нейросети", "OpenAI"])

    assert excinfo.value.exit_code == 1
    captured = capsys.readouterr()
    assert captured.out == ""
    assert "requires --format json" in captured.err


# ---------------------------------------------------------------------------
# issue #2320: a hit's `id` is the Telegram message id in json and csv alike —
# it used to be the row primary key, unlike every live output.
# ---------------------------------------------------------------------------

IDS_POST_ID = 5001


def _store_key(db, message_id: int) -> int:
    """The primary key of the row ``message_id`` is stored under."""
    rows = asyncio.run(db.repos.messages.get_messages_by_channel_message_ids([(100, message_id)]))
    assert len(rows) == 1
    return rows[0].id


def _seed_hit_apart_from_its_key(db) -> int:
    """One more hit whose Telegram id is not its row key; the key is returned."""
    _add_message(db, IDS_POST_ID, "нейросети под другим id", FRESH)
    key = _store_key(db, IDS_POST_ID)
    assert key != IDS_POST_ID  # the fixture keeps the two id spaces apart
    return key


def test_search_json_id_is_the_telegram_message_id(cli_env, capsys):
    """#2320: `id` is the Telegram message id — the value `messages read` and the
    live outputs carry, the one `dialogs delete-message` takes — with
    `message_id` beside it and the store key in `row_id`."""
    _seed(cli_env)
    key = _seed_hit_apart_from_its_key(cli_env)

    _run_search(output_format="json")

    hit = next(m for m in json.loads(capsys.readouterr().out)["messages"] if m["message_id"] == IDS_POST_ID)
    assert hit["id"] == IDS_POST_ID
    assert hit["row_id"] == key


def test_search_csv_id_is_the_telegram_message_id(cli_env, capsys):
    """#2320: the CSV `id` column is the Telegram message id too; the store key
    has a `row_id` column of its own."""
    _seed(cli_env)
    key = _seed_hit_apart_from_its_key(cli_env)

    _run_search(output_format="csv")

    rows = csv.DictReader(io.StringIO(capsys.readouterr().out))
    row = next(r for r in rows if r["message_id"] == str(IDS_POST_ID))
    assert row["id"] == str(IDS_POST_ID)
    assert row["row_id"] == str(key)


# ---------------------------------------------------------------------------
# issue #2361: the stored media_type reaches the hit — a photo post and a
# text post no longer render alike.
# ---------------------------------------------------------------------------

MEDIA_POST_ID = 5002


def _seed_photo_and_text_post(db) -> None:
    """One photo post without a caption beside the text hits, under one keyword."""
    _add_message(db, MEDIA_POST_ID, "нейросети", FRESH, media_type="photo")


def test_search_json_hit_carries_the_stored_media_type(cli_env, capsys):
    """#2361: a hit's `media_type` is the stored value — `photo` for a photo
    post, `null` for a text post — appended after the existing fields."""
    _seed(cli_env)
    _seed_photo_and_text_post(cli_env)

    _run_search(output_format="json")

    hits = {m["message_id"]: m for m in json.loads(capsys.readouterr().out)["messages"]}
    assert hits[MEDIA_POST_ID]["media_type"] == "photo"
    assert hits[MEDIA_POST_ID]["text"] == "нейросети"  # a photo with a caption is a photo still
    assert hits[1]["media_type"] is None
    assert list(hits[MEDIA_POST_ID])[-1] == "media_type"  # additive: last key


def test_search_csv_has_a_media_type_column(cli_env, capsys):
    """#2361: the CSV header carries `media_type`, appended last; a photo post's
    cell is `photo`, a text post's is empty."""
    _seed(cli_env)
    _seed_photo_and_text_post(cli_env)

    _run_search(output_format="csv")

    lines = capsys.readouterr().out.splitlines()
    assert lines[0].split(",")[-1] == "media_type"
    rows = {r["message_id"]: r for r in csv.DictReader(io.StringIO("\n".join(lines)))}
    assert rows[str(MEDIA_POST_ID)]["media_type"] == "photo"
    assert rows["1"]["media_type"] == ""
