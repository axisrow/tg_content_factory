"""Tests for `messages sent`: the outgoing-send registry report (#1893)."""

from __future__ import annotations

import asyncio
import json
from datetime import datetime, timedelta, timezone

from tests.helpers import plain_terminal_text


def _seed(db, phone, chat_id, message_id, *, chat_type="channel", source="dialogs_send", sent_at=None):
    asyncio.run(
        db.repos.sent_messages.record_many(
            phone, chat_id, [message_id], chat_type=chat_type, source=source, sent_at=sent_at
        )
    )


def _sent(**kwargs):
    from tg_agent.cli.commands.messages import messages_sent_impl

    asyncio.run(messages_sent_impl("config.yaml", **kwargs))


def _row(capsys):
    return capsys.readouterr().out


def test_registry_rows_are_listed_newest_first(cli_env, cli_db, capsys):
    _seed(cli_db, "+7001", -100123, 41, sent_at=datetime.now(timezone.utc) - timedelta(hours=2))
    _seed(cli_db, "+7002", None, 7, chat_type="dm", source="dm_draft")

    _sent()

    out = _row(capsys)
    assert "message_id=7" in out
    assert "via=+7002" in out
    assert "source=dm_draft" in out
    assert out.index("message_id=7") < out.index("message_id=41")


def test_deletion_status_is_shown_per_row(cli_env, cli_db, capsys):
    _seed(cli_db, "+7001", -100123, 41)
    asyncio.run(cli_db.repos.observed_deletions.record_many("+7001", -100123, [41]))

    _sent()

    out = _row(capsys)
    assert "status=deleted" in out


def test_a_phone_filter_narrows_the_report(cli_env, cli_db, capsys):
    _seed(cli_db, "+7001", -100123, 41, source="dialogs_send")
    _seed(cli_db, "+7002", None, 7, chat_type="dm", source="dm_draft")

    _sent(phone="+7002")

    out = _row(capsys)
    assert "message_id=7" in out
    assert "message_id=41" not in out


def test_a_source_filter_narrows_the_report(cli_env, cli_db, capsys):
    _seed(cli_db, "+7001", -100123, 41, source="dialogs_send")
    _seed(cli_db, "+7002", None, 7, chat_type="dm", source="dm_draft")

    _sent(source="dialogs_send")

    out = _row(capsys)
    assert "message_id=41" in out
    assert "message_id=7" not in out


def test_json_output_is_a_list_of_dicts(cli_env, cli_db, capsys):
    _seed(cli_db, "+7001", -100123, 41)

    _sent(output_format="json")

    rows = json.loads(_row(capsys))
    assert rows[0]["message_id"] == 41
    assert rows[0]["phone"] == "+7001"


# --------------------------------------------------------------------------- #
# #2470: a registry row names the media class it sent — captured at the send
# boundary, the same key and vocabulary as `messages read` / `search` (#2361).
# --------------------------------------------------------------------------- #


def test_a_photo_send_is_a_photo_in_the_json_report(cli_env, cli_db, capsys):
    """A photo send through a registering path is recorded with its media class
    at the boundary — the registry outlives the collected copy (#2470)."""
    from types import SimpleNamespace
    from unittest.mock import AsyncMock, MagicMock

    from telethon import types

    from tg_agent.services.telegram_actions import TelegramActionService

    stamp = datetime.now(timezone.utc)
    photo = types.MessageMediaPhoto(
        photo=types.Photo(id=1, access_hash=1, file_reference=b"", date=stamp, sizes=[], dc_id=1)
    )
    client = AsyncMock()
    peer = types.PeerChannel(channel_id=123)
    client.get_entity = AsyncMock(return_value=peer)
    client.get_input_entity = AsyncMock(return_value=peer)
    client.forward_messages = AsyncMock(
        return_value=[SimpleNamespace(id=41, media=photo)]
    )
    pool = MagicMock()
    pool.get_native_client_by_phone = AsyncMock(return_value=(client, "+7001"))
    pool.get_available_client = AsyncMock(return_value=(client, "+7001"))
    pool.release_client = AsyncMock()

    asyncio.run(
        TelegramActionService(pool, db=cli_db).forward_messages(
            phone="+7001", from_chat="@src", to_chat="@dst", message_ids=[9],
            source="dialogs_forward",
        )
    )

    _sent(output_format="json")

    rows = json.loads(_row(capsys))
    assert rows[0]["media_type"] == "photo"


def test_a_text_send_is_none_in_the_json_report(cli_env, cli_db, capsys):
    """A send without media carries None — a text post and a photo post are
    told apart by the same key (#2470)."""
    _seed(cli_db, "+7002", None, 7, chat_type="dm", source="dm_draft")

    _sent(output_format="json")

    rows = json.loads(_row(capsys))
    assert rows[0]["media_type"] is None


def test_a_bare_channel_id_matches_a_marked_registry_row(cli_env, cli_db, capsys):
    """#1926: the bare id `messages read` prints must find the -100… store row."""
    _seed(cli_db, "+7001", -1001900000107, 41)

    _sent(chat=1900000107)
    assert "message_id=41" in _row(capsys)


def test_a_marked_channel_id_still_matches_its_row(cli_env, cli_db, capsys):
    """#1926 keeps the original form working: the store's own -100… shape."""
    _seed(cli_db, "+7001", -1001900000107, 41)

    _sent(chat=-1001900000107)
    assert "message_id=41" in _row(capsys)


def test_a_comment_row_names_the_post_it_answers(cli_env, cli_db, capsys):
    """#1946: a comment lives in the channel's discussion group; the row says so."""
    asyncio.run(
        cli_db.repos.sent_messages.record_many(
            "+7001", -100123, [777], chat_type="comment", source="dialogs_send",
            recipient="-100555", ref="42",
        )
    )

    _sent()

    out = _row(capsys)
    assert "chat=-100123 type=comment" in out
    assert "to=-100555" in out
    assert "comment_on=42" in out


def test_empty_registry_prints_placeholder(cli_env, cli_db, capsys):
    _sent()

    assert "No sent messages" in _row(capsys)


# --------------------------------------------------------------------------- #
# #2347: a mistyped --source is a usage error, never «No sent messages.»
# --------------------------------------------------------------------------- #


def _sent_result(cli_env, *argv):
    """The Typer command's result: exit 2 for a usage error is decided at that layer."""
    from unittest.mock import AsyncMock, patch

    from typer.testing import CliRunner

    from tg_agent.cli.typer_app import app

    # The command body closes the DB in its ``finally``; one DB for every call of a test.
    with patch.object(cli_env, "close", new=AsyncMock()):
        return CliRunner().invoke(app, ["messages", "sent", *argv])


def test_a_mistyped_source_is_a_usage_error_not_an_empty_report(cli_env, cli_db):
    """#2347: the feature names are declared on the command, so ``dialogs_sned`` is
    refused with exit 2 while the real name still narrows the report."""
    _seed(cli_db, "+79000000001", -1001900000107, 41, source="dialogs_send")

    listed = _sent_result(cli_env, "--source", "dialogs_send")
    assert listed.exit_code == 0, listed.output
    assert "message_id=41" in listed.stdout

    typo = _sent_result(cli_env, "--source", "dialogs_sned")

    assert typo.exit_code == 2
    # Rich draws the usage error — on CI with every dash of the flag styled apart and
    # wrapped in a box: the refusal is read without the rendering (#2347).
    shown = plain_terminal_text(typo.output)
    assert "--source" in shown and "dialogs_sned" in shown
    assert "No sent messages." not in typo.stdout
