"""Tests for Telegram dialogs CLI actions and tool error paths."""

from __future__ import annotations

import argparse
import json
import re
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
import typer
from typer.testing import CliRunner

from tests.helpers import channel_member
from tg_agent.config import AppConfig
from tg_agent.database import Database

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

#: The CSI escape sequences Rich draws with: every styled span opens and closes
#: with one.
_CSI_ESCAPES = re.compile(r"\x1b\[[0-?]*[ -/]*[@-~]")
#: Box drawing and block elements — the frame of a Rich panel (│ ─ ╭ ╰ and the like).
_BOX_CHARACTERS = re.compile(r"[─-▟]")


def plain_terminal_text(text: str) -> str:
    """*text* as one line with its terminal rendering taken out (#2347).

    Typer shows a usage error through Rich, and on CI the console is forced to
    a terminal (``GITHUB_ACTIONS``, like ``FORCE_COLOR``): the flag is drawn
    with every dash styled apart — a reset lands between the two of
    ``--format`` — and the message is wrapped inside a box at the console
    width, so no phrase of it is a substring of the raw output. Escape
    sequences are dropped, the box characters removed and the whitespace
    collapsed; what is left reads as the plain message, whatever the width or
    the colour it was drawn with. The exit code stays the assertion that does
    not depend on the rendering at all.
    """
    unframed = _BOX_CHARACTERS.sub("", _CSI_ESCAPES.sub("", text))
    return " ".join(unframed.split())


def _make_mock_db():
    db = MagicMock(spec=Database)
    db.repos = MagicMock()
    db._db_path = ":memory:"
    db._session_encryption_secret = None
    return db


def _make_pool_with_clients(phones=None):
    phones = phones or ["+1111"]
    pool = MagicMock()
    pool.clients = {p: MagicMock() for p in phones}
    pool.get_native_client_by_phone = AsyncMock(return_value=None)
    pool.get_available_client = AsyncMock(return_value=None)
    pool.get_forum_topics = AsyncMock(return_value=[])
    pool.invalidate_dialogs_cache = MagicMock()
    pool.disconnect_all = AsyncMock()
    pool._dialogs_cache = {}
    pool._dialogs_cache_ttl_sec = 300
    return pool




def _text(result) -> str:
    """Extract text from tool result payload."""
    if isinstance(result, dict):
        return result["content"][0]["text"]
    if hasattr(result, "content"):
        return result.content[0].text if hasattr(result.content[0], "text") else str(result.content[0])
    return str(result)




# ===========================================================================
# 1. cli/commands/test.py — read/write check functions
# ===========================================================================




class TestMyTelegramActions:
    """Test dialogs CLI actions by mocking pool/db and calling run()."""

    def _run_action(self, action, pool=None, db=None, extra_args=None):
        from tg_agent.cli.commands import dialogs

        pool = pool or _make_pool_with_clients()
        db = db or _make_mock_db()
        db.get_forum_topics = AsyncMock(return_value=[])
        db.get_account_summaries = AsyncMock(return_value=[])  # default-phone pick (#1480)
        db.close = AsyncMock()
        db.repos.dialog_cache = MagicMock()
        db.repos.dialog_cache.clear_dialogs = AsyncMock()
        db.repos.dialog_cache.clear_all_dialogs = AsyncMock()
        db.repos.dialog_cache.get_all_phones = AsyncMock(return_value=[])
        db.repos.dialog_cache.count_dialogs = AsyncMock(return_value=0)
        db.repos.dialog_cache.get_cached_at = AsyncMock(return_value=None)

        args_dict = {
            "config": "config.yaml",
            "dialogs_action": action,
            "phone": "+1111",
            "yes": True,
        }
        if extra_args:
            args_dict.update(extra_args)
        args = argparse.Namespace(**args_dict)

        config = AppConfig()

        async def fake_init_db(cfg):
            return config, db

        async def fake_init_pool(cfg, d, **_kwargs):
            return cfg, pool

        with (
            patch("tg_agent.cli.commands.dialogs.runtime.init_db", side_effect=fake_init_db),
            patch("tg_agent.cli.commands.dialogs.runtime.init_pool", side_effect=fake_init_pool),
        ):
            dialogs.run(args)

    def test_refresh_action(self, capsys):
        pool = _make_pool_with_clients()
        db = _make_mock_db()
        db.close = AsyncMock()
        with patch(
            "tg_agent.cli.commands.dialogs.ChannelService.get_my_dialogs",
            new_callable=AsyncMock,
            return_value=[{"channel_id": 1, "title": "t"}],
        ):
            self._run_action("refresh", pool=pool, db=db)
        out = capsys.readouterr().out
        assert "refreshed" in out.lower() or "1 total" in out.lower()

    def test_list_action(self, capsys):
        pool = _make_pool_with_clients()
        db = _make_mock_db()
        db.close = AsyncMock()
        with patch(
            "tg_agent.cli.commands.dialogs.ChannelService.get_my_dialogs",
            new_callable=AsyncMock,
            return_value=[
                {
                    "channel_type": "channel",
                    "title": "Test",
                    "username": "test_ch",
                    "already_added": True,
                    "channel_id": 1,
                },
            ],
        ):
            self._run_action("list", pool=pool, db=db)
        out = capsys.readouterr().out
        assert "Test" in out

    def test_list_no_dialogs(self, capsys):
        pool = _make_pool_with_clients()
        db = _make_mock_db()
        db.close = AsyncMock()
        with patch(
            "tg_agent.cli.commands.dialogs.ChannelService.get_my_dialogs",
            new_callable=AsyncMock,
            return_value=[],
        ):
            # No cached dialogs is an error naming the fix (#1923), not an empty list.
            with pytest.raises(typer.Exit) as excinfo:
                self._run_action("list", pool=pool, db=db)
        assert excinfo.value.exit_code == 1
        assert "dialogs refresh" in capsys.readouterr().err

    def test_list_no_accounts(self, capsys):
        pool = _make_pool_with_clients()
        pool.clients = {}
        with pytest.raises(typer.Exit):
                self._run_action("list", pool=pool)
        err = capsys.readouterr().err

        # The action's Namespace pins --phone +1111 (#2237): an empty (filtered)
        # pool names that account, not the project. The project-wide line is
        # `test_list_phone_not_connected`'s sibling for an unpinned run.
        assert "Account +1111 not connected" in err

    def test_list_phone_not_connected(self, capsys):
        pool = _make_pool_with_clients(["+2222"])
        with pytest.raises(typer.Exit):
            self._run_action("list", pool=pool, extra_args={"phone": "+9999"})
        err = capsys.readouterr().err

        assert "not connected" in err

    def test_topics_action(self, capsys):
        pool = _make_pool_with_clients()
        pool.get_forum_topics = AsyncMock(return_value=[
            {"id": 1, "title": "General", "icon_emoji_id": None, "date": "2025-01-01"},
        ])
        self._run_action("topics", pool=pool, extra_args={"channel_id": 123})
        out = capsys.readouterr().out
        assert "General" in out

    def test_topics_empty(self, capsys):
        pool = _make_pool_with_clients()
        pool.get_forum_topics = AsyncMock(return_value=[])
        db = _make_mock_db()
        db.close = AsyncMock()
        db.get_forum_topics = AsyncMock(return_value=[])
        self._run_action("topics", pool=pool, db=db, extra_args={"channel_id": 123})
        out = capsys.readouterr().out
        assert "No forum topics" in out

    def test_send_action(self, capsys):
        pool = _make_pool_with_clients()
        mock_client = AsyncMock()
        pool.get_native_client_by_phone = AsyncMock(return_value=(mock_client, "+1111"))
        self._run_action("send", pool=pool, extra_args={"recipient": "@user", "text": "hello"})
        out = capsys.readouterr().out
        assert "sent" in out.lower()

    def test_send_action_silent(self, capsys):
        pool = _make_pool_with_clients()
        mock_client = AsyncMock()
        pool.get_native_client_by_phone = AsyncMock(return_value=(mock_client, "+1111"))
        self._run_action(
            "send", pool=pool,
            extra_args={"recipient": "@user", "text": "hello", "silent": True},
        )
        _, kwargs = mock_client.send_message.await_args
        assert kwargs.get("silent") is True

    def test_send_no_client(self, capsys):
        pool = _make_pool_with_clients()
        pool.get_native_client_by_phone = AsyncMock(return_value=None)
        with pytest.raises(typer.Exit):
            self._run_action("send", pool=pool, extra_args={"recipient": "@user", "text": "hello"})
        err = capsys.readouterr().err

        assert "unavailable" in err.lower()

    def test_forward_action(self, capsys):
        pool = _make_pool_with_clients()
        mock_client = AsyncMock()
        # Telegram confirms both requested messages (#1974: the echo counts these).
        mock_client.forward_messages = AsyncMock(return_value=[MagicMock(id=11), MagicMock(id=12)])
        pool.get_native_client_by_phone = AsyncMock(return_value=(mock_client, "+1111"))
        self._run_action(
            "forward", pool=pool,
            extra_args={"from_chat": "@a", "to_chat": "@b", "message_ids": ["1,2"]},
        )
        out = capsys.readouterr().out
        assert "forwarded 2 message(s)" in out.lower()

    def test_forward_no_valid_ids(self, capsys):
        pool = _make_pool_with_clients()
        # #1965: an id that does not parse refuses the request — stderr, exit 1.
        with pytest.raises(typer.Exit):
            self._run_action(
                "forward", pool=pool,
                extra_args={"from_chat": "@a", "to_chat": "@b", "message_ids": ["abc"]},
            )
        captured = capsys.readouterr()
        assert "Invalid message ID: 'abc'" in captured.err
        assert "Invalid message ID" not in captured.out

    def test_edit_message_action(self, capsys):
        pool = _make_pool_with_clients()
        mock_client = AsyncMock()
        pool.get_native_client_by_phone = AsyncMock(return_value=(mock_client, "+1111"))
        self._run_action(
            "edit-message", pool=pool,
            extra_args={"chat_id": "@ch", "message_id": 42, "text": "new text"},
        )
        out = capsys.readouterr().out
        assert "edited" in out.lower()

    def test_edit_message_media_action(self, capsys, tmp_path):
        pool = _make_pool_with_clients()
        mock_client = AsyncMock()
        pool.get_native_client_by_phone = AsyncMock(return_value=(mock_client, "+1111"))

        async def _iter_messages(entity, ids):
            yield SimpleNamespace(id=42, message="old caption", entities=[])

        mock_client.iter_messages = MagicMock(return_value=_iter_messages("@ch", 42))
        media = tmp_path / "replacement.png"
        media.write_text("x")
        self._run_action(
            "edit-message-media", pool=pool,
            extra_args={
                "chat_id": "@ch",
                "message_id": 42,
                "file": str(media),
                "text": None,
                "parse_mode": None,
            },
        )
        out = capsys.readouterr().out
        assert "replaced" in out.lower()

    def test_edit_message_media_missing_file(self, capsys, tmp_path):
        pool = _make_pool_with_clients()
        mock_client = AsyncMock()
        pool.get_native_client_by_phone = AsyncMock(return_value=(mock_client, "+1111"))
        with pytest.raises(typer.Exit):
            self._run_action(
                "edit-message-media", pool=pool,
                extra_args={
                    "chat_id": "@ch",
                    "message_id": 42,
                    "file": str(tmp_path / "nope.png"),
                    "text": None,
                    "parse_mode": None,
                },
            )
        err = capsys.readouterr().err
        assert "nope.png" in err

    def test_delete_message_action(self, capsys):
        pool = _make_pool_with_clients()
        mock_client = AsyncMock()
        pool.get_native_client_by_phone = AsyncMock(return_value=(mock_client, "+1111"))
        # The production shape of a message lookup (#2195): a plain call returning
        # an async iterator whose every id belongs to this conversation.
        async def _iter_messages(conversation, ids=None, **_kwargs):
            for _message_id in ids or ():
                yield SimpleNamespace(id=_message_id, peer_id=conversation)

        mock_client.iter_messages = _iter_messages
        self._run_action(
            "delete-message", pool=pool,
            extra_args={"chat_id": "@ch", "message_ids": ["1,2,3"]},
        )
        out = capsys.readouterr().out
        assert "deleted" in out.lower()

    def test_pin_message_action(self, capsys):
        pool = _make_pool_with_clients()
        mock_client = AsyncMock()
        pool.get_native_client_by_phone = AsyncMock(return_value=(mock_client, "+1111"))
        self._run_action(
            "pin-message", pool=pool,
            extra_args={"chat_id": "@ch", "message_id": 42, "notify": False},
        )
        out = capsys.readouterr().out
        assert "pinned" in out.lower()

    def test_draft_save_action(self, capsys):
        pool = _make_pool_with_clients()
        mock_client = AsyncMock()
        pool.get_native_client_by_phone = AsyncMock(return_value=(mock_client, "+1111"))
        self._run_action(
            "draft-save", pool=pool,
            extra_args={
                "chat_id": "@ch",
                "text": "<b>bold</b>",
                "parse_mode": "html",
                "reply_to": None,
                "no_webpage": False,
            },
        )
        out = capsys.readouterr().out
        assert "Draft saved" in out

    def test_draft_save_bad_parse_mode(self, capsys):
        pool = _make_pool_with_clients()
        mock_client = AsyncMock()
        pool.get_native_client_by_phone = AsyncMock(return_value=(mock_client, "+1111"))
        with pytest.raises(typer.Exit):
            self._run_action(
                "draft-save", pool=pool,
                extra_args={
                    "chat_id": "@ch",
                    "text": "x",
                    "parse_mode": "rich",
                    "reply_to": None,
                    "no_webpage": False,
                },
            )
        err = capsys.readouterr().err
        assert "parse_mode" in err

    def test_draft_save_empty_text_is_refused(self, capsys):
        """An empty SaveDraftRequest deletes the existing draft (TL semantics) —
        the CLI must refuse like the agent tool instead of clearing silently
        (review finding on the #1863 handler)."""
        pool = _make_pool_with_clients()
        mock_client = AsyncMock()
        pool.get_native_client_by_phone = AsyncMock(return_value=(mock_client, "+1111"))
        with pytest.raises(typer.Exit):
            self._run_action(
                "draft-save", pool=pool,
                extra_args={
                    "chat_id": "@ch",
                    "text": "   ",
                    "parse_mode": None,
                    "reply_to": None,
                    "no_webpage": False,
                },
            )
        err = capsys.readouterr().err
        assert "Empty draft text" in err
        mock_client.save_draft.assert_not_awaited()

    def _drafts_updates(self):
        from telethon import types as tt

        bold = tt.MessageEntityBold(offset=0, length=4)
        return tt.Updates(
            updates=[tt.UpdateDraftMessage(peer=tt.PeerUser(42), draft=tt.DraftMessage(
                message="01 CASE", date=None, entities=[bold]))],
            users=[tt.User(id=42, first_name="Alice", username="alice42")],
            chats=[],
            date=None,
            seq=0,
        )

    def test_draft_list_action(self, capsys):
        pool = _make_pool_with_clients()
        mock_client = AsyncMock()
        pool.get_native_client_by_phone = AsyncMock(return_value=(mock_client, "+1111"))
        mock_client.get_all_drafts = AsyncMock(return_value=self._drafts_updates())
        self._run_action(
            "draft-list", pool=pool,
            extra_args={"format": "text", "wait": False},
        )
        out = capsys.readouterr().out
        assert "alice42" in out
        assert "01 CASE" in out
        assert "html:" in out

    def test_draft_list_json_format(self, capsys):
        import json as json_mod

        pool = _make_pool_with_clients()
        mock_client = AsyncMock()
        pool.get_native_client_by_phone = AsyncMock(return_value=(mock_client, "+1111"))
        mock_client.get_all_drafts = AsyncMock(return_value=self._drafts_updates())
        self._run_action(
            "draft-list", pool=pool,
            extra_args={"format": "json", "wait": False},
        )
        payload = json_mod.loads(capsys.readouterr().out)
        assert payload["count"] == 1
        assert payload["drafts"][0]["peer_id"] == 42

    def test_draft_list_rejects_csv_format_as_usage_error(self):
        """``dialogs draft-list --format csv`` is a usage error, not the text layout (#2327)."""
        from telethon import types as tt

        from tg_agent.cli.typer_commands import app

        phone = "+79000000001"
        pool = _make_pool_with_clients([phone])
        mock_client = AsyncMock()
        pool.get_native_client_by_phone = AsyncMock(return_value=(mock_client, phone))
        bold = tt.MessageEntityBold(offset=0, length=4)
        mock_client.get_all_drafts = AsyncMock(
            return_value=tt.Updates(
                updates=[
                    tt.UpdateDraftMessage(
                        peer=tt.PeerUser(900000001),
                        draft=tt.DraftMessage(message="01 CASE", date=None, entities=[bold]),
                    )
                ],
                users=[tt.User(id=900000001, first_name="TestUser", username="user_001")],
                chats=[],
                date=None,
                seq=0,
            )
        )
        db = _make_mock_db()
        db.close = AsyncMock()
        config = AppConfig()
        init_db = AsyncMock(return_value=(config, db))
        init_pool = AsyncMock(return_value=(config, pool))
        runner = CliRunner()

        with (
            patch("tg_agent.cli.commands.dialogs.apply_startup"),
            patch("tg_agent.cli.commands.dialogs.runtime.init_db", init_db),
            patch("tg_agent.cli.commands.dialogs.runtime.init_pool", init_pool),
        ):
            bad = runner.invoke(app, ["dialogs", "draft-list", "--phone", phone, "--format", "csv"])
            assert bad.exit_code == 2
            assert bad.stdout == ""
            shown = plain_terminal_text(bad.output)
            assert "--format" in shown and "csv" in shown
            assert "text" in shown and "json" in shown
            init_db.assert_not_awaited()
            init_pool.assert_not_awaited()
            mock_client.get_all_drafts.assert_not_awaited()

            # Positive controls: the two documented formats still work through Typer.
            text_res = runner.invoke(app, ["dialogs", "draft-list", "--phone", phone, "--format", "text"])
            assert text_res.exit_code == 0, text_res.output
            assert "peer_id=900000001" in text_res.stdout
            assert "01 CASE" in text_res.stdout

            json_res = runner.invoke(app, ["dialogs", "draft-list", "--phone", phone, "--format", "json"])
            assert json_res.exit_code == 0, json_res.output
            payload = json.loads(json_res.stdout)
            assert payload["count"] == 1
            assert payload["drafts"][0]["peer_id"] == 900000001

    def test_unpin_message_action(self, capsys):
        pool = _make_pool_with_clients()
        mock_client = AsyncMock()
        pool.get_native_client_by_phone = AsyncMock(return_value=(mock_client, "+1111"))
        self._run_action(
            "unpin-message", pool=pool,
            extra_args={"chat_id": "@ch", "message_id": None},
        )
        out = capsys.readouterr().out
        assert "unpinned" in out.lower()

    def test_download_media_action(self, capsys):
        pool = _make_pool_with_clients()
        mock_client = AsyncMock()
        mock_client.download_media = AsyncMock(return_value="/tmp/file.jpg")

        async def fake_iter(*a, **kw):
            yield SimpleNamespace(id=1)

        mock_client.iter_messages = fake_iter
        pool.get_native_client_by_phone = AsyncMock(return_value=(mock_client, "+1111"))
        self._run_action(
            "download-media", pool=pool,
            extra_args={"chat_id": "@ch", "message_id": 1, "output_dir": "/tmp"},
        )
        out = capsys.readouterr().out
        assert "downloaded" in out.lower() or "file" in out.lower()

    def test_transcribe_action_prints_transcript(self, capsys):
        pool = _make_pool_with_clients()
        with patch("tg_agent.cli.commands.dialogs.TelegramActionService") as service_cls:
            service_cls.return_value.transcribe_voice = AsyncMock(
                return_value={
                    "status": "ok",
                    "text": "текст голосового",
                    "source": "groq",
                    "cached": False,
                    "lang": "ru",
                    "duration": 23,
                }
            )
            self._run_action(
                "transcribe", pool=pool,
                extra_args={"chat_id": "@ch", "message_id": 42, "engine": "groq"},
            )
        out = capsys.readouterr().out
        assert "текст голосового" in out
        assert "groq" in out
        assert "not verbatim" in out

    def test_transcribe_action_marks_cache_hits(self, capsys):
        pool = _make_pool_with_clients()
        with patch("tg_agent.cli.commands.dialogs.TelegramActionService") as service_cls:
            service_cls.return_value.transcribe_voice = AsyncMock(
                return_value={
                    "status": "ok", "text": "повтор", "source": "groq",
                    "cached": True, "lang": None, "duration": 23,
                }
            )
            self._run_action(
                "transcribe", pool=pool,
                extra_args={"chat_id": "@ch", "message_id": 42, "engine": "groq"},
            )
        out = capsys.readouterr().out
        assert "повтор" in out and "cached" in out

    def test_transcribe_action_premium_required_is_a_clear_message(self, capsys):
        """#2334: a clear message, and a failed command — the reason on stderr, exit 1."""
        pool = _make_pool_with_clients()
        with (
            patch("tg_agent.cli.commands.dialogs.TelegramActionService") as service_cls,
            pytest.raises(typer.Exit) as excinfo,
        ):
            service_cls.return_value.transcribe_voice = AsyncMock(
                return_value={
                    "status": "premium_required",
                    "error": "Нет аккаунтов с Telegram Premium.",
                }
            )
            self._run_action(
                "transcribe", pool=pool,
                extra_args={"chat_id": "@ch", "message_id": 42, "engine": "telegram"},
            )
        assert excinfo.value.exit_code == 1
        captured = capsys.readouterr()
        assert "Premium" in captured.err
        assert captured.out == ""

    def test_transcribe_action_engine_error_is_a_clear_message(self, capsys):
        """#2334: a clear message, and a failed command — the reason on stderr, exit 1."""
        pool = _make_pool_with_clients()
        with (
            patch("tg_agent.cli.commands.dialogs.TelegramActionService") as service_cls,
            pytest.raises(typer.Exit) as excinfo,
        ):
            service_cls.return_value.transcribe_voice = AsyncMock(
                return_value={
                    "status": "error",
                    "error": "GROQ_API_KEY is not configured on this server.",
                }
            )
            self._run_action(
                "transcribe", pool=pool,
                extra_args={"chat_id": "@ch", "message_id": 42, "engine": "groq"},
            )
        assert excinfo.value.exit_code == 1
        captured = capsys.readouterr()
        assert "GROQ_API_KEY" in captured.err
        assert captured.out == ""

    def test_transcribe_action_service_error_is_caught(self, capsys):
        pool = _make_pool_with_clients()
        with patch("tg_agent.cli.commands.dialogs.TelegramActionService") as service_cls:
            service_cls.return_value.transcribe_voice = AsyncMock(
                side_effect=RuntimeError("boom")
            )
            with pytest.raises(typer.Exit):
                self._run_action(
                    "transcribe", pool=pool,
                    extra_args={"chat_id": "@ch", "message_id": 42, "engine": "groq"},
                )
        err = capsys.readouterr().err

        assert "Error transcribing" in err

    def test_transcribe_action_engine_defaults_from_env(self, capsys, monkeypatch):
        monkeypatch.setenv("TELEGRAM_TRANSCRIBE_ENGINE", "whisper")
        pool = _make_pool_with_clients()
        with patch("tg_agent.cli.commands.dialogs.TelegramActionService") as service_cls:
            service_cls.return_value.transcribe_voice = AsyncMock(
                return_value={"status": "ok", "text": "локально", "source": "whisper", "cached": False}
            )
            self._run_action(
                "transcribe", pool=pool,
                extra_args={"chat_id": "@ch", "message_id": 42, "engine": None},
            )
            await_args = service_cls.return_value.transcribe_voice.await_args
            assert await_args is not None
            assert await_args.kwargs["engine"] == "whisper"

    def test_transcribe_action_telegram_without_phone_lets_premium_lease_pick(self, capsys):
        """No explicit --phone + engine=telegram → phone=None reaches the service
        so the premium lease picks a premium account (review on #1561)."""
        pool = _make_pool_with_clients()
        with patch("tg_agent.cli.commands.dialogs.TelegramActionService") as service_cls:
            service_cls.return_value.transcribe_voice = AsyncMock(
                return_value={"status": "ok", "text": "нативно", "source": "telegram", "cached": False}
            )
            self._run_action(
                "transcribe", pool=pool,
                extra_args={"chat_id": "@ch", "message_id": 42, "engine": "telegram", "phone": None},
            )
            await_args = service_cls.return_value.transcribe_voice.await_args
            assert await_args is not None
            assert await_args.kwargs["phone"] is None
            assert await_args.kwargs["engine"] == "telegram"

    def test_transcribe_action_explicit_phone_is_honored_for_telegram(self, capsys):
        pool = _make_pool_with_clients()
        with patch("tg_agent.cli.commands.dialogs.TelegramActionService") as service_cls:
            service_cls.return_value.transcribe_voice = AsyncMock(
                return_value={"status": "ok", "text": "нативно", "source": "telegram", "cached": False}
            )
            self._run_action(
                "transcribe", pool=pool,
                extra_args={"chat_id": "@ch", "message_id": 42, "engine": "telegram", "phone": "+1111"},
            )
            await_args = service_cls.return_value.transcribe_voice.await_args
            assert await_args is not None
            assert await_args.kwargs["phone"] == "+1111"

    def test_participants_action(self, capsys):
        pool = _make_pool_with_clients()
        mock_client = AsyncMock()
        p1 = SimpleNamespace(id=1, first_name="A", last_name="B", username="ab")
        mock_client.get_participants = AsyncMock(return_value=[p1])
        pool.get_native_client_by_phone = AsyncMock(return_value=(mock_client, "+1111"))
        self._run_action(
            "participants", pool=pool,
            extra_args={"chat_id": "@ch", "limit": 10, "search": ""},
        )
        out = capsys.readouterr().out
        assert "Total" in out

    def test_participants_empty(self, capsys):
        pool = _make_pool_with_clients()
        mock_client = AsyncMock()
        mock_client.get_participants = AsyncMock(return_value=[])
        pool.get_native_client_by_phone = AsyncMock(return_value=(mock_client, "+1111"))
        self._run_action(
            "participants", pool=pool,
            extra_args={"chat_id": "@ch", "limit": 10, "search": ""},
        )
        out = capsys.readouterr().out
        assert "No participants" in out

    def test_edit_admin_action(self, capsys):
        pool = _make_pool_with_clients()
        mock_client = AsyncMock()
        pool.get_native_client_by_phone = AsyncMock(return_value=(mock_client, "+1111"))
        self._run_action(
            "edit-admin", pool=pool,
            extra_args={"chat_id": "@ch", "user_id": "@u", "is_admin": True, "title": "mod"},
        )
        out = capsys.readouterr().out
        assert "updated" in out.lower()

    def test_edit_permissions_action(self, capsys):
        pool = _make_pool_with_clients()
        mock_client = AsyncMock()
        mock_client.get_participant = AsyncMock(return_value=channel_member(42))  # a member (#2325)
        pool.get_native_client_by_phone = AsyncMock(return_value=(mock_client, "+1111"))
        self._run_action(
            "edit-permissions", pool=pool,
            extra_args={
                "chat_id": "@ch", "user_id": "@u",
                "send_messages": "true", "send_media": None, "until_date": None,
            },
        )
        out = capsys.readouterr().out
        assert "updated" in out.lower()

    def test_edit_permissions_no_flags(self, capsys):
        pool = _make_pool_with_clients()
        mock_client = AsyncMock()
        pool.get_native_client_by_phone = AsyncMock(return_value=(mock_client, "+1111"))
        with pytest.raises(typer.Exit):
                self._run_action(
                    "edit-permissions", pool=pool,
                    extra_args={
                        "chat_id": "@ch", "user_id": "@u",
                        "send_messages": None, "send_media": None, "until_date": None,
                    },
                )
        err = capsys.readouterr().err
        assert "specify" in err.lower() or "error" in err.lower()

    def test_kick_action(self, capsys):
        pool = _make_pool_with_clients()
        mock_client = AsyncMock()
        mock_client.get_participant = AsyncMock(return_value=channel_member(42))  # a member (#2325)
        pool.get_native_client_by_phone = AsyncMock(return_value=(mock_client, "+1111"))
        self._run_action("kick", pool=pool, extra_args={"chat_id": "@ch", "user_id": "@u"})
        out = capsys.readouterr().out
        assert "kicked" in out.lower()

    def test_broadcast_stats_action(self, capsys):
        pool = _make_pool_with_clients()
        mock_client = AsyncMock()
        mock_stats = SimpleNamespace(
            followers=SimpleNamespace(current=100, previous=90),
            views_per_post=None, shares_per_post=None,
            reactions_per_post=None, forwards_per_post=None,
            period=SimpleNamespace(min_date="2025-01-01", max_date="2025-01-31"),
            enabled_notifications=SimpleNamespace(current=80),
        )
        mock_client.get_broadcast_stats = AsyncMock(return_value=mock_stats)
        pool.get_native_client_by_phone = AsyncMock(return_value=(mock_client, "+1111"))
        self._run_action("broadcast-stats", pool=pool, extra_args={"chat_id": "@ch"})
        out = capsys.readouterr().out
        assert "followers" in out.lower() or "100" in out

    def test_archive_action(self, capsys):
        pool = _make_pool_with_clients()
        mock_client = AsyncMock()
        pool.get_native_client_by_phone = AsyncMock(return_value=(mock_client, "+1111"))
        self._run_action("archive", pool=pool, extra_args={"chat_id": "@ch"})
        out = capsys.readouterr().out
        assert "archived" in out.lower()

    def test_unarchive_action(self, capsys):
        pool = _make_pool_with_clients()
        mock_client = AsyncMock()
        pool.get_native_client_by_phone = AsyncMock(return_value=(mock_client, "+1111"))
        self._run_action("unarchive", pool=pool, extra_args={"chat_id": "@ch"})
        out = capsys.readouterr().out
        assert "unarchived" in out.lower()

    def test_mark_read_action(self, capsys):
        pool = _make_pool_with_clients()
        mock_client = AsyncMock()
        pool.get_native_client_by_phone = AsyncMock(return_value=(mock_client, "+1111"))
        self._run_action("mark-read", pool=pool, extra_args={"chat_id": "@ch", "max_id": None})
        out = capsys.readouterr().out
        assert "marked" in out.lower() or "read" in out.lower()

    def test_cache_clear_with_phone(self, capsys):
        pool = _make_pool_with_clients()
        self._run_action("cache-clear", pool=pool, extra_args={"phone": "+1111"})
        out = capsys.readouterr().out
        assert "cleared" in out.lower()

    def test_cache_clear_all(self, capsys):
        pool = _make_pool_with_clients()
        self._run_action("cache-clear", pool=pool, extra_args={"phone": None})
        out = capsys.readouterr().out
        assert "cleared" in out.lower()

    def test_cache_status_empty(self, capsys):
        pool = _make_pool_with_clients()
        pool._dialogs_cache = {}
        db = _make_mock_db()
        db.close = AsyncMock()
        db.repos.dialog_cache = MagicMock()
        db.repos.dialog_cache.get_all_phones = AsyncMock(return_value=[])
        self._run_action("cache-status", pool=pool, db=db)
        out = capsys.readouterr().out
        assert "no cached" in out.lower() or "cached" in out.lower()


# ===========================================================================
# 3. agent/tools/messaging.py — tool handlers (via make_mcp_server)
# ===========================================================================




class TestMyTelegramToolErrors:
    @pytest.fixture
    def mytg_setup(self):
        mock_db = MagicMock(spec=Database)
        mock_db.repos = MagicMock()
        from tg_agent.models import Account
        mock_db.get_accounts = AsyncMock(return_value=[
            Account(id=1, phone="+1111", session_string="s", is_active=True, is_primary=True),
        ])
        mock_db.get_setting = AsyncMock(return_value=None)
        mock_db.repos.settings = MagicMock()
        mock_db.repos.settings.get = AsyncMock(return_value=None)
        mock_db.repos.tool_permissions = MagicMock()
        mock_db.repos.tool_permissions.get_by_phone = AsyncMock(return_value=None)
        pool = MagicMock()
        pool.get_native_client_by_phone = AsyncMock(return_value=None)
        pool.invalidate_dialogs_cache = MagicMock()

        captured_tools = []
        with patch(
            "tg_agent.agent.tools.create_sdk_mcp_server",
            side_effect=lambda **kw: captured_tools.extend(kw.get("tools", [])),
        ):
            from tg_agent.agent.tools import make_mcp_server
            make_mcp_server(mock_db, client_pool=pool)
        return {t.name: t.handler for t in captured_tools if hasattr(t, "handler")}, mock_db, pool

    async def test_list_dialogs_exception(self, mytg_setup):
        handlers, _, _ = mytg_setup
        with patch("tg_agent.services.channel_service.ChannelService.get_my_dialogs",
                    new_callable=AsyncMock, side_effect=RuntimeError("fail")):
            result = await handlers["search_dialogs"]({"phone": "+1111"})
            assert "ошибка" in _text(result).lower()

    async def test_refresh_dialogs_exception(self, mytg_setup):
        handlers, _, _ = mytg_setup
        with patch("tg_agent.services.channel_service.ChannelService.get_my_dialogs",
                    new_callable=AsyncMock, side_effect=RuntimeError("fail")):
            result = await handlers["refresh_dialogs"]({"phone": "+1111"})
            assert "ошибка" in _text(result).lower()

    async def test_create_channel_no_title(self, mytg_setup):
        handlers, _, _ = mytg_setup
        result = await handlers["create_telegram_channel"]({
            "phone": "+1111", "title": "", "confirm": True,
        })
        assert "обязател" in _text(result).lower()

    async def test_create_channel_client_none(self, mytg_setup):
        handlers, _, _ = mytg_setup
        result = await handlers["create_telegram_channel"]({
            "phone": "+1111", "title": "Test", "confirm": True,
        })
        assert "не найден" in _text(result).lower()

    async def test_create_channel_exception(self, mytg_setup):
        handlers, _, pool = mytg_setup
        mock_client = AsyncMock(side_effect=RuntimeError("net"))
        pool.get_native_client_by_phone = AsyncMock(return_value=(mock_client, "+1111"))
        result = await handlers["create_telegram_channel"]({
            "phone": "+1111", "title": "Test", "confirm": True,
        })
        assert "ошибка" in _text(result).lower()

    async def test_leave_dialogs_exception(self, mytg_setup):
        handlers, _, pool = mytg_setup
        pool.leave_channels = AsyncMock(side_effect=RuntimeError("fail"))
        result = await handlers["leave_dialogs"]({
            "phone": "+1111", "dialog_ids": "1,2", "confirm": True,
        })
        assert "ошибка" in _text(result).lower()

    async def test_get_forum_topics_exception(self, mytg_setup):
        handlers, mock_db, _ = mytg_setup
        mock_db.get_forum_topics = AsyncMock(side_effect=RuntimeError("fail"))
        result = await handlers["get_forum_topics"]({"channel_id": 123})
        assert "ошибка" in _text(result).lower()

    async def test_clear_dialog_cache_exception(self, mytg_setup):
        handlers, mock_db, _ = mytg_setup
        mock_db.repos.dialog_cache = MagicMock()
        mock_db.repos.dialog_cache.clear_dialogs = AsyncMock(side_effect=RuntimeError("fail"))
        result = await handlers["clear_dialog_cache"]({
            "phone": "+1111", "confirm": True,
        })
        assert "ошибка" in _text(result).lower()


# ===========================================================================
# 19. agent/tools/photo_loader.py — error paths
# ===========================================================================




class TestMyTelegramNoAccounts:
    """Cover the 'no connected accounts' and 'client unavailable' branches."""

    def _run_action(self, action, pool=None, db=None, extra_args=None):
        from tg_agent.cli.commands import dialogs

        pool = pool or _make_pool_with_clients()
        db = db or _make_mock_db()
        db.get_forum_topics = AsyncMock(return_value=[])
        db.get_account_summaries = AsyncMock(return_value=[])  # default-phone pick (#1480)
        db.close = AsyncMock()
        db.repos.dialog_cache = MagicMock()
        db.repos.dialog_cache.clear_dialogs = AsyncMock()
        db.repos.dialog_cache.clear_all_dialogs = AsyncMock()
        db.repos.dialog_cache.get_all_phones = AsyncMock(return_value=[])
        db.repos.dialog_cache.count_dialogs = AsyncMock(return_value=0)
        db.repos.dialog_cache.get_cached_at = AsyncMock(return_value=None)

        args_dict = {
            "config": "config.yaml",
            "dialogs_action": action,
            "phone": None,
            "yes": True,
        }
        if extra_args:
            args_dict.update(extra_args)
        args = argparse.Namespace(**args_dict)

        config = AppConfig()

        async def fake_init_db(cfg):
            return config, db

        async def fake_init_pool(cfg, d, **_kwargs):
            return cfg, pool

        with (
            patch("tg_agent.cli.commands.dialogs.runtime.init_db", side_effect=fake_init_db),
            patch("tg_agent.cli.commands.dialogs.runtime.init_pool", side_effect=fake_init_pool),
        ):
            dialogs.run(args)

    def test_delete_no_accounts(self, capsys):
        pool = MagicMock()
        pool.clients = {}
        pool.disconnect_all = AsyncMock()
        db = _make_mock_db()
        db.close = AsyncMock()
        with pytest.raises(typer.Exit):
                self._run_action("delete-message", pool=pool, db=db,
                                 extra_args={"chat_id": "@ch", "message_ids": ["1"]})
        assert "no connected" in capsys.readouterr().err.lower()

    def test_pin_no_accounts(self, capsys):
        pool = MagicMock()
        pool.clients = {}
        pool.disconnect_all = AsyncMock()
        db = _make_mock_db()
        db.close = AsyncMock()
        with pytest.raises(typer.Exit):
                self._run_action("pin-message", pool=pool, db=db,
                                 extra_args={"chat_id": "@ch", "message_id": 1})
        assert "no connected" in capsys.readouterr().err.lower()

    def test_unpin_no_accounts(self, capsys):
        pool = MagicMock()
        pool.clients = {}
        pool.disconnect_all = AsyncMock()
        db = _make_mock_db()
        db.close = AsyncMock()
        with pytest.raises(typer.Exit):
                self._run_action("unpin-message", pool=pool, db=db,
                                 extra_args={"chat_id": "@ch", "message_id": 1})
        assert "no connected" in capsys.readouterr().err.lower()

    def test_download_no_accounts(self, capsys):
        pool = MagicMock()
        pool.clients = {}
        pool.disconnect_all = AsyncMock()
        db = _make_mock_db()
        db.close = AsyncMock()
        with pytest.raises(typer.Exit):
                self._run_action("download-media", pool=pool, db=db,
                                 extra_args={"chat_id": "@ch", "message_id": 1})
        assert "no connected" in capsys.readouterr().err.lower()

    def test_participants_no_accounts(self, capsys):
        pool = MagicMock()
        pool.clients = {}
        pool.disconnect_all = AsyncMock()
        db = _make_mock_db()
        db.close = AsyncMock()
        with pytest.raises(typer.Exit):
                self._run_action("participants", pool=pool, db=db,
                                 extra_args={"chat_id": "@ch", "limit": 10, "search": ""})
        assert "no connected" in capsys.readouterr().err.lower()

    def test_edit_admin_no_accounts(self, capsys):
        pool = MagicMock()
        pool.clients = {}
        pool.disconnect_all = AsyncMock()
        db = _make_mock_db()
        db.close = AsyncMock()
        with pytest.raises(typer.Exit):
                self._run_action("edit-admin", pool=pool, db=db,
                                 extra_args={"chat_id": "@ch", "user_id": "@u", "is_admin": True, "title": None})
        assert "no connected" in capsys.readouterr().err.lower()

    def test_edit_permissions_no_accounts(self, capsys):
        pool = MagicMock()
        pool.clients = {}
        pool.disconnect_all = AsyncMock()
        db = _make_mock_db()
        db.close = AsyncMock()
        with pytest.raises(typer.Exit):
                self._run_action("edit-permissions", pool=pool, db=db,
                                 extra_args={
                                     "chat_id": "@ch", "user_id": "@u",
                                     "send_messages": False, "send_media": None, "until_date": None,
                                 })
        assert "no connected" in capsys.readouterr().err.lower()

    def test_kick_no_accounts(self, capsys):
        pool = MagicMock()
        pool.clients = {}
        pool.disconnect_all = AsyncMock()
        db = _make_mock_db()
        db.close = AsyncMock()
        with pytest.raises(typer.Exit):
                self._run_action("kick", pool=pool, db=db,
                                 extra_args={"chat_id": "@ch", "user_id": "@u"})
        assert "no connected" in capsys.readouterr().err.lower()

    def test_broadcast_stats_no_accounts(self, capsys):
        pool = MagicMock()
        pool.clients = {}
        pool.disconnect_all = AsyncMock()
        db = _make_mock_db()
        db.close = AsyncMock()
        with pytest.raises(typer.Exit):
                self._run_action("broadcast-stats", pool=pool, db=db,
                                 extra_args={"chat_id": "@ch"})
        assert "no connected" in capsys.readouterr().err.lower()

    def test_archive_no_accounts(self, capsys):
        pool = MagicMock()
        pool.clients = {}
        pool.disconnect_all = AsyncMock()
        db = _make_mock_db()
        db.close = AsyncMock()
        with pytest.raises(typer.Exit):
                self._run_action("archive", pool=pool, db=db,
                                 extra_args={"chat_id": "@ch"})
        assert "no connected" in capsys.readouterr().err.lower()

    def test_unarchive_no_accounts(self, capsys):
        pool = MagicMock()
        pool.clients = {}
        pool.disconnect_all = AsyncMock()
        db = _make_mock_db()
        db.close = AsyncMock()
        with pytest.raises(typer.Exit):
                self._run_action("unarchive", pool=pool, db=db,
                                 extra_args={"chat_id": "@ch"})
        assert "no connected" in capsys.readouterr().err.lower()

    def test_mark_read_no_accounts(self, capsys):
        pool = MagicMock()
        pool.clients = {}
        pool.disconnect_all = AsyncMock()
        db = _make_mock_db()
        db.close = AsyncMock()
        with pytest.raises(typer.Exit):
                self._run_action("mark-read", pool=pool, db=db,
                                 extra_args={"chat_id": "@ch", "max_id": None})
        assert "no connected" in capsys.readouterr().err.lower()


# ===========================================================================
# 26. cli/commands/dialogs.py — additional action branches
# ===========================================================================




class TestMyTelegramMoreBranches:
    def _run_action(self, action, pool=None, db=None, extra_args=None):
        from tg_agent.cli.commands import dialogs

        pool = pool or _make_pool_with_clients()
        db = db or _make_mock_db()
        db.get_forum_topics = AsyncMock(return_value=[])
        db.get_account_summaries = AsyncMock(return_value=[])  # default-phone pick (#1480)
        db.close = AsyncMock()
        db.repos.dialog_cache = MagicMock()
        db.repos.dialog_cache.clear_dialogs = AsyncMock()
        db.repos.dialog_cache.clear_all_dialogs = AsyncMock()
        db.repos.dialog_cache.get_all_phones = AsyncMock(return_value=[])
        db.repos.dialog_cache.count_dialogs = AsyncMock(return_value=0)
        db.repos.dialog_cache.get_cached_at = AsyncMock(return_value=None)

        args_dict = {
            "config": "config.yaml",
            "dialogs_action": action,
            "phone": "+1111",
            "yes": True,
        }
        if extra_args:
            args_dict.update(extra_args)
        args = argparse.Namespace(**args_dict)

        config = AppConfig()

        async def fake_init_db(cfg):
            return config, db

        async def fake_init_pool(cfg, d, **_kwargs):
            return cfg, pool

        with (
            patch("tg_agent.cli.commands.dialogs.runtime.init_db", side_effect=fake_init_db),
            patch("tg_agent.cli.commands.dialogs.runtime.init_pool", side_effect=fake_init_pool),
        ):
            dialogs.run(args)

    def test_forward_phone_not_connected(self, capsys):
        pool = _make_pool_with_clients(["+2222"])  # only +2222 connected
        db = _make_mock_db()
        db.close = AsyncMock()
        with pytest.raises(typer.Exit):
            self._run_action(
                "forward", pool=pool, db=db,
                extra_args={
                    "phone": "+1111",  # not in pool.clients
                    "from_chat": "@a", "to_chat": "@b",
                    "message_ids": ["1"], "yes": True,
                },
            )
        err = capsys.readouterr().err

        assert "not connected" in err.lower()

    def test_edit_message_phone_not_connected(self, capsys):
        pool = _make_pool_with_clients(["+2222"])
        db = _make_mock_db()
        db.close = AsyncMock()
        with pytest.raises(typer.Exit):
            self._run_action(
                "edit-message", pool=pool, db=db,
                extra_args={
                    "phone": "+1111",
                    "chat_id": "@ch", "message_id": 1, "text": "x", "yes": True,
                },
            )
        err = capsys.readouterr().err

        assert "not connected" in err.lower()

    def test_delete_message_phone_not_connected(self, capsys):
        pool = _make_pool_with_clients(["+2222"])
        db = _make_mock_db()
        db.close = AsyncMock()
        with pytest.raises(typer.Exit):
            self._run_action(
                "delete-message", pool=pool, db=db,
                extra_args={
                    "phone": "+1111",
                    "chat_id": "@ch", "message_ids": ["1"], "yes": True,
                },
            )
        err = capsys.readouterr().err

        assert "not connected" in err.lower()

    def test_pin_message_phone_not_connected(self, capsys):
        pool = _make_pool_with_clients(["+2222"])
        db = _make_mock_db()
        db.close = AsyncMock()
        with pytest.raises(typer.Exit):
            self._run_action(
                "pin-message", pool=pool, db=db,
                extra_args={
                    "phone": "+1111",
                    "chat_id": "@ch", "message_id": 1, "yes": True,
                },
            )
        err = capsys.readouterr().err

        assert "not connected" in err.lower()

    def test_unpin_message_phone_not_connected(self, capsys):
        pool = _make_pool_with_clients(["+2222"])
        db = _make_mock_db()
        db.close = AsyncMock()
        with pytest.raises(typer.Exit):
            self._run_action(
                "unpin-message", pool=pool, db=db,
                extra_args={
                    "phone": "+1111",
                    "chat_id": "@ch", "message_id": 1, "yes": True,
                },
            )
        err = capsys.readouterr().err

        assert "not connected" in err.lower()

    def test_download_media_phone_not_connected(self, capsys):
        pool = _make_pool_with_clients(["+2222"])
        db = _make_mock_db()
        db.close = AsyncMock()
        with pytest.raises(typer.Exit):
            self._run_action(
                "download-media", pool=pool, db=db,
                extra_args={
                    "phone": "+1111",
                    "chat_id": "@ch", "message_id": 1, "yes": True,
                },
            )
        err = capsys.readouterr().err

        assert "not connected" in err.lower()

    def test_participants_phone_not_connected(self, capsys):
        pool = _make_pool_with_clients(["+2222"])
        db = _make_mock_db()
        db.close = AsyncMock()
        with pytest.raises(typer.Exit):
            self._run_action(
                "participants", pool=pool, db=db,
                extra_args={
                    "phone": "+1111",
                    "chat_id": "@ch", "limit": 10, "search": "", "yes": True,
                },
            )
        err = capsys.readouterr().err

        assert "not connected" in err.lower()

    def test_edit_admin_phone_not_connected(self, capsys):
        pool = _make_pool_with_clients(["+2222"])
        db = _make_mock_db()
        db.close = AsyncMock()
        with pytest.raises(typer.Exit):
            self._run_action(
                "edit-admin", pool=pool, db=db,
                extra_args={
                    "phone": "+1111",
                    "chat_id": "@ch", "user_id": "@u",
                    "is_admin": True, "title": None, "yes": True,
                },
            )
        err = capsys.readouterr().err

        assert "not connected" in err.lower()

    def test_edit_permissions_phone_not_connected(self, capsys):
        pool = _make_pool_with_clients(["+2222"])
        db = _make_mock_db()
        db.close = AsyncMock()
        with pytest.raises(typer.Exit):
            self._run_action(
                "edit-permissions", pool=pool, db=db,
                extra_args={
                    "phone": "+1111",
                    "chat_id": "@ch", "user_id": "@u",
                    "send_messages": False, "send_media": None,
                    "until_date": None, "yes": True,
                },
            )
        err = capsys.readouterr().err

        assert "not connected" in err.lower()

    def test_kick_phone_not_connected(self, capsys):
        pool = _make_pool_with_clients(["+2222"])
        db = _make_mock_db()
        db.close = AsyncMock()
        with pytest.raises(typer.Exit):
            self._run_action(
                "kick", pool=pool, db=db,
                extra_args={
                    "phone": "+1111",
                    "chat_id": "@ch", "user_id": "@u", "yes": True,
                },
            )
        err = capsys.readouterr().err

        assert "not connected" in err.lower()

    def test_broadcast_stats_phone_not_connected(self, capsys):
        pool = _make_pool_with_clients(["+2222"])
        db = _make_mock_db()
        db.close = AsyncMock()
        with pytest.raises(typer.Exit):
            self._run_action(
                "broadcast-stats", pool=pool, db=db,
                extra_args={
                    "phone": "+1111",
                    "chat_id": "@ch", "yes": True,
                },
            )
        err = capsys.readouterr().err

        assert "not connected" in err.lower()

    def test_archive_phone_not_connected(self, capsys):
        pool = _make_pool_with_clients(["+2222"])
        db = _make_mock_db()
        db.close = AsyncMock()
        with pytest.raises(typer.Exit):
            self._run_action(
                "archive", pool=pool, db=db,
                extra_args={
                    "phone": "+1111",
                    "chat_id": "@ch", "yes": True,
                },
            )
        err = capsys.readouterr().err

        assert "not connected" in err.lower()

    def test_unarchive_phone_not_connected(self, capsys):
        pool = _make_pool_with_clients(["+2222"])
        db = _make_mock_db()
        db.close = AsyncMock()
        with pytest.raises(typer.Exit):
            self._run_action(
                "unarchive", pool=pool, db=db,
                extra_args={
                    "phone": "+1111",
                    "chat_id": "@ch", "yes": True,
                },
            )
        err = capsys.readouterr().err

        assert "not connected" in err.lower()

    def test_mark_read_phone_not_connected(self, capsys):
        pool = _make_pool_with_clients(["+2222"])
        db = _make_mock_db()
        db.close = AsyncMock()
        with pytest.raises(typer.Exit):
            self._run_action(
                "mark-read", pool=pool, db=db,
                extra_args={
                    "phone": "+1111",
                    "chat_id": "@ch", "max_id": None, "yes": True,
                },
            )
        err = capsys.readouterr().err

        assert "not connected" in err.lower()


# ===========================================================================
# 28. Messaging tools — final edge cases for 90%
# ===========================================================================




class TestMyTelegramToolPhoneGates:
    @pytest.fixture
    def mytg_phone_err(self):
        mock_db = MagicMock(spec=Database)
        mock_db.repos = MagicMock()
        mock_db.get_accounts = AsyncMock(return_value=[])  # no accounts
        mock_db.repos.settings = MagicMock()
        mock_db.repos.settings.get = AsyncMock(return_value=None)
        mock_db.repos.tool_permissions = MagicMock()
        mock_db.repos.tool_permissions.get_by_phone = AsyncMock(return_value=None)
        pool = MagicMock()
        pool.get_native_client_by_phone = AsyncMock(return_value=None)
        pool.invalidate_dialogs_cache = MagicMock()

        captured_tools = []
        with patch(
            "tg_agent.agent.tools.create_sdk_mcp_server",
            side_effect=lambda **kw: captured_tools.extend(kw.get("tools", [])),
        ):
            from tg_agent.agent.tools import make_mcp_server
            make_mcp_server(mock_db, client_pool=pool)
        return {t.name: t.handler for t in captured_tools if hasattr(t, "handler")}, mock_db

    async def test_list_dialogs_phone_err(self, mytg_phone_err):
        handlers, _ = mytg_phone_err
        r = await handlers["search_dialogs"]({"phone": ""})
        assert "аккаунт" in _text(r).lower()

    async def test_refresh_dialogs_phone_err(self, mytg_phone_err):
        handlers, _ = mytg_phone_err
        r = await handlers["refresh_dialogs"]({"phone": ""})
        assert "аккаунт" in _text(r).lower()

    async def test_leave_dialogs_phone_err(self, mytg_phone_err):
        handlers, _ = mytg_phone_err
        r = await handlers["leave_dialogs"]({"phone": "", "dialog_ids": "1", "confirm": True})
        assert "аккаунт" in _text(r).lower()

    async def test_create_channel_phone_err(self, mytg_phone_err):
        handlers, _ = mytg_phone_err
        r = await handlers["create_telegram_channel"]({
            "phone": "", "title": "Test", "confirm": True,
        })
        assert "аккаунт" in _text(r).lower()


# ---------------------------------------------------------------------------
# === COVERAGE PUSH BATCH 2 ===
# Target: push 6 modules to 90%+ coverage
# ---------------------------------------------------------------------------


# ---- collection_queue.py coverage (lines 86, 97-98, 136, 142-146, 175-181) ----


