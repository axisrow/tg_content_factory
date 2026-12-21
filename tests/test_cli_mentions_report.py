"""Tests for `mentions report`: keyword mentions as a client-ready report (#2151)."""

from __future__ import annotations

import asyncio
import json
from datetime import datetime, timezone

import pytest
import typer

from tests.helpers import plain_terminal_text


def _seed_channel(db, pk, channel_id, *, username=None, title=None, is_filtered=False, channel_type="channel"):
    from tg_agent.models import Channel

    asyncio.run(
        db.add_channel(
            Channel(
                id=pk,
                channel_id=channel_id,
                title=title,
                username=username,
                channel_type=channel_type,
            )
        )
    )
    if is_filtered:
        asyncio.run(db.repos.channels.set_channel_filtered(pk, True))


def _seed_message(db, channel_id, message_id, text, *, date=None, topic_id=None, sender_name=None):
    from tg_agent.models import Message

    asyncio.run(
        db.repos.messages.insert_message(
            Message(
                channel_id=channel_id,
                message_id=message_id,
                text=text,
                topic_id=topic_id,
                sender_name=sender_name,
                date=date or datetime(2026, 12, 5, 14, 3, tzinfo=timezone.utc),
            )
        )
    )


def _report(**kwargs):
    from tg_agent.cli.commands.mentions import mention_report_impl

    kwargs.setdefault("query", "gt-oil")
    asyncio.run(mention_report_impl("config.yaml", **kwargs))


def test_substring_match_is_case_insensitive_and_cyrillic(cli_env, cli_db, capsys):
    _seed_channel(cli_db, 1, 1900000107, username="kgm_club", title="KGM Club")
    _seed_message(cli_db, 1900000107, 41, "Залил GT-OIL 5w30, впечатления позитивные")
    _seed_message(cli_db, 1900000107, 42, "АКПП гудит после замены масла GT-Oil")
    _seed_message(cli_db, 1900000107, 43, "Ничего про бренды")

    _report(query="GT-Oil")

    out = capsys.readouterr().out
    assert "#41" in out
    assert "#42" in out
    assert "#43" not in out


def test_json_envelope_carries_links_and_aggregates(cli_env, cli_db, capsys):
    _seed_channel(cli_db, 1, 1900000107, username="kgm_club", title="KGM Club")
    _seed_channel(cli_db, 2, 1900000108, username="oil_chat", title="Oil Chat")
    _seed_message(cli_db, 1900000107, 41, "про GT-OIL", topic_id=45, sender_name="Вася")
    _seed_message(cli_db, 1900000107, 42, "ещё GT-OIL", topic_id=1)
    _seed_message(cli_db, 1900000108, 7, "GT-OIL тоже тут")

    _report(output_format="json")

    envelope = json.loads(capsys.readouterr().out)
    assert envelope["total"] == 3
    assert envelope["has_more"] is False
    assert envelope["mode"] == "substring"
    counts = {row["channel"]: row["count"] for row in envelope["channels"]}
    assert counts == {"@kgm_club": 2, "@oil_chat": 1}
    by_id = {m["message_id"]: m for m in envelope["mentions"]}
    # The hit's `id` is the Telegram message id, `row_id` the store key (#2320).
    assert by_id[41]["id"] == 41
    assert by_id[41]["row_id"] is not None
    assert by_id[41]["url"] == "https://t.me/kgm_club/45/41"
    assert by_id[41]["topic_title"] is None
    assert by_id[41]["sender_name"] == "Вася"
    # The General topic is linked like a plain message.
    assert by_id[42]["url"] == "https://t.me/kgm_club/42"
    assert by_id[7]["url"] == "https://t.me/oil_chat/7"


def test_a_chat_without_username_has_no_link(cli_env, cli_db, capsys):
    _seed_channel(cli_db, 1, 1900000107, title="Private Club")
    _seed_message(cli_db, 1900000107, 41, "про GT-OIL")

    _report(output_format="json")

    envelope = json.loads(capsys.readouterr().out)
    assert envelope["mentions"][0]["url"] is None


def test_deletion_is_marked(cli_env, cli_db, capsys):
    _seed_channel(cli_db, 1, 1900000107, username="kgm_club")
    _seed_message(cli_db, 1900000107, 41, "про GT-OIL")
    _seed_message(cli_db, 1900000107, 42, "тоже GT-OIL")
    # Deletions are recorded under the marked chat spelling (#1926).
    asyncio.run(cli_db.repos.observed_deletions.record_many("+79000000001", -1001900000107, [41]))

    _report(output_format="json")
    envelope = json.loads(capsys.readouterr().out)
    by_id = {m["message_id"]: m for m in envelope["mentions"]}
    assert by_id[41]["deleted_at"] is not None
    assert by_id[42]["deleted_at"] is None


def test_exclude_deleted_drops_the_marked_mention(cli_env, cli_db, capsys):
    _seed_channel(cli_db, 1, 1900000107, username="kgm_club")
    _seed_message(cli_db, 1900000107, 41, "про GT-OIL")
    _seed_message(cli_db, 1900000107, 42, "тоже GT-OIL")
    asyncio.run(cli_db.repos.observed_deletions.record_many("+79000000001", -1001900000107, [41]))

    _report(output_format="json", exclude_deleted=True)

    envelope = json.loads(capsys.readouterr().out)
    assert [m["message_id"] for m in envelope["mentions"]] == [42]


def test_deleted_mention_is_marked_in_text(cli_env, cli_db, capsys):
    _seed_channel(cli_db, 1, 1900000107, username="kgm_club")
    _seed_message(cli_db, 1900000107, 41, "про GT-OIL")
    asyncio.run(cli_db.repos.observed_deletions.record_many("+79000000001", -1001900000107, [41]))

    _report()

    assert "deleted=" in capsys.readouterr().out


def test_a_deletion_of_another_chat_never_marks(cli_env, cli_db, capsys):
    _seed_channel(cli_db, 1, 1900000107, username="kgm_club")
    _seed_message(cli_db, 1900000107, 41, "про GT-OIL")
    asyncio.run(cli_db.repos.observed_deletions.record_many("+79000000001", -1001900000108, [41]))

    _report(output_format="json")

    envelope = json.loads(capsys.readouterr().out)
    assert envelope["mentions"][0]["deleted_at"] is None


def test_md_document_shape(cli_env, cli_db, capsys):
    _seed_channel(cli_db, 1, 1900000107, username="kgm_club", title="KGM Club")
    _seed_message(cli_db, 1900000107, 41, "первая строка\nсовпадение GT-OIL тут\nтретья строка", topic_id=45)
    _seed_message(cli_db, 1900000107, 42, "лабораторный анализ отработки GT-OIL")

    _report(output_format="md", query="GT-OIL")

    out = capsys.readouterr().out
    assert "# Упоминания «GT-OIL»" in out
    assert "Период:" in out
    assert "Найдено: 2 упоминание(й)" in out
    assert "## Сводка по чатам" in out
    assert "| @kgm_club | 2 |" in out
    assert "## Упоминания" in out
    assert "https://t.me/kgm_club/45/41" in out
    assert "> совпадение GT-OIL тут" in out
    assert "> третья строка" in out


def test_date_window_filters(cli_env, cli_db, capsys):
    _seed_channel(cli_db, 1, 1900000107, username="kgm_club")
    _seed_message(cli_db, 1900000107, 41, "GT-OIL в декабре", date=datetime(2026, 12, 5, tzinfo=timezone.utc))
    _seed_message(cli_db, 1900000107, 42, "GT-OIL в ноябре", date=datetime(2026, 11, 5, tzinfo=timezone.utc))

    _report(output_format="json", date_from="2026-12-01", date_to="2026-12-31")

    envelope = json.loads(capsys.readouterr().out)
    assert [m["message_id"] for m in envelope["mentions"]] == [41]


def test_channel_scope_narrows_the_report(cli_env, cli_db, capsys):
    _seed_channel(cli_db, 1, 1900000107, username="kgm_club")
    _seed_channel(cli_db, 2, 1900000108, username="oil_chat")
    _seed_message(cli_db, 1900000107, 41, "GT-OIL тут")
    _seed_message(cli_db, 1900000108, 7, "GT-OIL и тут")

    _report(channel="@kgm_club")

    out = capsys.readouterr().out
    assert "#41" in out
    assert "#7" not in out


def test_unknown_channel_is_refused(cli_env, cli_db, capsys):
    with pytest.raises(typer.Exit) as excinfo:
        _report(channel="@no_such_chat")
    assert excinfo.value.exit_code == 1
    captured = capsys.readouterr()
    assert captured.out == ""
    assert "@no_such_chat" in plain_terminal_text(captured.err)


def test_missing_query_is_refused(cli_env, cli_db, capsys):
    with pytest.raises(typer.Exit) as excinfo:
        _report(query="   ")
    assert excinfo.value.exit_code == 1
    captured = capsys.readouterr()
    assert captured.out == ""
    assert "query is required" in plain_terminal_text(captured.err)


def test_fts_without_index_is_refused(cli_env, cli_db, capsys, monkeypatch):
    monkeypatch.setattr(cli_db.repos.messages, "_fts_available", False)
    with pytest.raises(typer.Exit) as excinfo:
        _report(fts=True)
    assert excinfo.value.exit_code == 1
    captured = capsys.readouterr()
    assert captured.out == ""
    assert "--fts" in plain_terminal_text(captured.err)


def test_fts_match_when_index_available(cli_env, cli_db, capsys):
    if not cli_db.repos.messages.fts_available:
        pytest.skip("FTS5 unavailable in this build")
    _seed_channel(cli_db, 1, 1900000107, username="kgm_club")
    _seed_message(cli_db, 1900000107, 41, "залил GT-OIL и доволен")
    _seed_message(cli_db, 1900000107, 42, "масло другое")

    _report(query='"GT-OIL"', fts=True, output_format="json")

    envelope = json.loads(capsys.readouterr().out)
    assert envelope["mode"] == "fts"
    assert [m["message_id"] for m in envelope["mentions"]] == [41]


def test_truncated_page_warns_on_stderr(cli_env, cli_db, capsys):
    _seed_channel(cli_db, 1, 1900000107, username="kgm_club")
    _seed_message(cli_db, 1900000107, 41, "GT-OIL раз")
    _seed_message(cli_db, 1900000107, 42, "GT-OIL два")

    _report(limit=1)

    captured = capsys.readouterr()
    assert "#41" in captured.out or "#42" in captured.out
    assert "truncated" in plain_terminal_text(captured.err)


def test_filtered_channels_stay_out(cli_env, cli_db, capsys):
    _seed_channel(cli_db, 1, 1900000107, username="kgm_club", is_filtered=True)
    _seed_message(cli_db, 1900000107, 41, "GT-OIL")

    _report()
    assert "#41" not in capsys.readouterr().out


def test_all_includes_filtered_channels(cli_env, cli_db, capsys):
    _seed_channel(cli_db, 1, 1900000107, username="kgm_club", is_filtered=True)
    _seed_message(cli_db, 1900000107, 41, "GT-OIL")

    _report(include_filtered=True)
    assert "#41" in capsys.readouterr().out


def test_context_window_around_the_hit(cli_env, cli_db, capsys):
    _seed_channel(cli_db, 1, 1900000107, username="kgm_club")
    _seed_message(
        cli_db,
        1900000107,
        41,
        "строка один\nстрока два\nсовпадение GT-OIL\nстрока четыре\nстрока пять",
    )

    _report(context=1)

    out = capsys.readouterr().out
    assert "совпадение GT-OIL" in out
    assert "строка два" in out
    assert "строка один" not in out


def test_empty_text_answer(cli_env, cli_db, capsys):
    _seed_channel(cli_db, 1, 1900000107, username="kgm_club")

    _report()
    assert "0 in 0 chat(s)" in capsys.readouterr().out


def test_empty_json_answer(cli_env, cli_db, capsys):
    _seed_channel(cli_db, 1, 1900000107, username="kgm_club")

    _report(output_format="json")
    envelope = json.loads(capsys.readouterr().out)
    assert envelope["total"] == 0
    assert envelope["mentions"] == []
    assert envelope["channels"] == []


def test_empty_md_answer(cli_env, cli_db, capsys):
    _seed_channel(cli_db, 1, 1900000107, username="kgm_club")

    _report(output_format="md")
    out = capsys.readouterr().out
    assert "Найдено: 0" in out
    assert "Упоминаний не найдено." in out
