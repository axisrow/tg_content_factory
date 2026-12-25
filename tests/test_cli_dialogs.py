"""Tests for CLI dialogs commands."""
from __future__ import annotations

import asyncio
import csv
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
import typer

from tests.helpers import cli_ns as _ns
from tg_agent.cli.commands.dialogs import run_with_dependencies
from tg_agent.config import AppConfig
from tg_agent.telegram.pool_dialogs import ForumTopicsError

pytestmark = pytest.mark.aiosqlite_serial


def _mock_pool():
    pool = MagicMock()
    pool.clients = {"+1234567890": MagicMock()}
    pool.disconnect_all = AsyncMock()
    pool.get_forum_topics = AsyncMock(return_value=[])
    pool.get_native_client_by_phone = AsyncMock(return_value=None)
    pool.get_dialogs_for_phone = AsyncMock(return_value=[
        {"channel_id": 100111, "title": "My Channel", "username": "mychan",
         "channel_type": "channel", "already_added": False},
    ])
    pool.leave_channels = AsyncMock(return_value={100111: True})
    pool.delete_dialogs = AsyncMock(return_value={100111: True})
    return pool


def _run(args, pool, cli_db):
    """Run CLI command with mocked pool."""
    config = AppConfig()

    async def fake_init_db(_):
        return config, cli_db

    async def fake_init_pool(_, __, **_kwargs):
        from tg_shared.auth import TelegramAuth
        return TelegramAuth(0, ""), pool

    with patch("tg_agent.cli.commands.dialogs.runtime.init_db", side_effect=fake_init_db), \
         patch("tg_agent.cli.commands.dialogs.runtime.init_pool", side_effect=fake_init_pool):
        run_with_dependencies(args)


def _run_capturing(args, pool, cli_db, captured):
    """Run one dialogs action with an init_pool that records its kwargs (#2237)."""
    config = AppConfig()

    async def fake_init_db(_):
        return config, cli_db

    async def fake_init_pool(_, __, **kwargs):
        captured.update(kwargs)
        from tg_shared.auth import TelegramAuth
        return TelegramAuth(0, ""), pool

    with patch("tg_agent.cli.commands.dialogs.runtime.init_db", side_effect=fake_init_db), \
         patch("tg_agent.cli.commands.dialogs.runtime.init_pool", side_effect=fake_init_pool):
        run_with_dependencies(args)


def test_cli_dialogs_pinned_phone_initializes_only_that_account(cli_db):
    """#2237: a dialogs action with an explicit --phone initializes only that
    account — an unrelated account's stuck startup must not gate it, and the
    pinned account's connect refusal is the failure reason (init_pool #2138)."""
    pool = _mock_pool()
    pool.resolve_any_entity = AsyncMock(return_value={
        "channel_id": 456, "title": "Resolved", "username": None, "channel_type": "channel",
    })
    captured: dict = {}

    _run_capturing(
        _ns(dialogs_action="resolve", identifier="-100456", phone="+1234567890"),
        pool, cli_db, captured,
    )

    assert captured.get("phones") == ["+1234567890"]
    assert pool.resolve_any_entity.await_count == 1


def test_cli_dialogs_without_phone_initializes_all(cli_db):
    """#2237 control: no --phone keeps the whole-pool initialization."""
    pool = _mock_pool()
    pool.resolve_any_entity = AsyncMock(return_value={
        "channel_id": 456, "title": "Resolved", "username": None, "channel_type": "channel",
    })
    captured: dict = {}

    _run_capturing(
        _ns(dialogs_action="resolve", identifier="-100456", phone=None),
        pool, cli_db, captured,
    )

    assert captured.get("phones") is None
    assert pool.resolve_any_entity.await_count == 1


def test_cli_dialogs_list(cli_db, capsys):
    """Test `dialogs list` command prints dialog table."""
    import asyncio

    pool = _mock_pool()

    # channel_service.get_my_dialogs() now reads from dialog_cache by default
    # (live pool calls only happen on --refresh, owned by the worker).
    async def _seed():
        await cli_db.repos.dialog_cache.replace_dialogs(
            "+1234567890",
            [
                {
                    "channel_id": 100111,
                    "title": "My Channel",
                    "username": "mychan",
                    "channel_type": "channel",
                    "is_dm": False,
                }
            ],
        )

    asyncio.run(_seed())

    _run(_ns(dialogs_action="list", phone="+1234567890"), pool, cli_db)
    out = capsys.readouterr().out
    assert "My Channel" in out
    assert "mychan" in out


def test_cli_dialogs_list_no_accounts(cli_db, capsys):
    """Test `dialogs list` with no connected accounts."""
    pool = _mock_pool()
    pool.clients = {}
    with pytest.raises(typer.Exit):
        _run(_ns(dialogs_action="list", phone=None), pool, cli_db)
    err = capsys.readouterr().err

    assert "No connected accounts" in err


def _seed_account(db, phone, *, is_primary=False):
    from tg_agent.models import Account

    return db.add_account(Account(phone=phone, session_string="sess", is_primary=is_primary))


def test_cli_dialogs_list_defaults_to_db_primary(cli_db, capsys):
    """Without --phone the DB primary account wins, not the sorted-first one (#1480).

    Sorted lexicographically '+10000000001' comes first, but '+90000000009' is
    primary; the dialog cache is seeded only for the primary, so the old
    sorted-first pick printed 'No dialogs found.'"""
    import asyncio

    pool = _mock_pool()
    pool.clients = {"+10000000001": MagicMock(), "+90000000009": MagicMock()}

    async def _seed():
        await _seed_account(cli_db, "+10000000001")
        await _seed_account(cli_db, "+90000000009", is_primary=True)
        await cli_db.repos.dialog_cache.replace_dialogs(
            "+90000000009",
            [
                {
                    "channel_id": 100111,
                    "title": "Primary Channel",
                    "username": "primchan",
                    "channel_type": "channel",
                    "is_dm": False,
                }
            ],
        )

    asyncio.run(_seed())
    _run(_ns(dialogs_action="list", phone=None), pool, cli_db)
    out = capsys.readouterr().out
    assert "Primary Channel" in out


def test_cli_dialogs_list_falls_back_to_connected_when_primary_down(cli_db, capsys):
    """Primary in DB but not connected -> first connected phone is used."""
    import asyncio

    pool = _mock_pool()
    pool.clients = {"+10000000001": MagicMock()}

    async def _seed():
        await _seed_account(cli_db, "+90000000009", is_primary=True)
        await cli_db.repos.dialog_cache.replace_dialogs(
            "+10000000001",
            [
                {
                    "channel_id": 100222,
                    "title": "Fallback Channel",
                    "username": "fbchan",
                    "channel_type": "channel",
                    "is_dm": False,
                }
            ],
        )

    asyncio.run(_seed())
    _run(_ns(dialogs_action="list", phone=None), pool, cli_db)
    out = capsys.readouterr().out
    assert "Fallback Channel" in out


def test_cli_dialogs_list_phone_not_connected(cli_db, capsys):
    """Test `dialogs list` with phone that is not connected."""
    pool = _mock_pool()
    with pytest.raises(typer.Exit):
        _run(_ns(dialogs_action="list", phone="+9999999999"), pool, cli_db)
    err = capsys.readouterr().err

    assert "not connected" in err


def test_cli_dialogs_refresh(cli_db, capsys):
    """Test `dialogs refresh` command."""
    pool = _mock_pool()
    _run(_ns(dialogs_action="refresh", phone="+1234567890"), pool, cli_db)
    out = capsys.readouterr().out
    assert "refreshed" in out.lower()


def test_cli_dialogs_refresh_no_accounts(cli_db, capsys):
    """Test `dialogs refresh` with no connected accounts."""
    pool = _mock_pool()
    pool.clients = {}
    with pytest.raises(typer.Exit):
        _run(_ns(dialogs_action="refresh", phone=None), pool, cli_db)
    err = capsys.readouterr().err

    assert "No connected accounts" in err


def test_cli_dialogs_leave(cli_db, capsys):
    """Test `dialogs leave` with auto-confirm."""
    pool = _mock_pool()
    _run(
        _ns(dialogs_action="leave", phone="+1234567890",
            dialog_ids=["100111"], yes=True),
        pool, cli_db,
    )
    out = capsys.readouterr().out
    assert "left" in out


def test_cli_dialogs_delete(cli_db, capsys):
    """Test `dialogs delete` with auto-confirm."""
    pool = _mock_pool()
    _run(
        _ns(dialogs_action="delete", phone="+1234567890",
            dialog_ids=["100111"], yes=True),
        pool, cli_db,
    )
    out = capsys.readouterr().out
    assert "deleted" in out
    pool.delete_dialogs.assert_awaited_once()


def test_cli_dialogs_leave_marked_id_uses_cached_title_and_type(cli_db, capsys):
    """#2336: `dialogs leave -100<bare>` looks up the bare-positive dialog cache row
    for preview title and channel_type, keeping the marked id in outcomes."""
    bare_id, marked_id = 1900182000, -1001900182000
    asyncio.run(
        cli_db.repos.dialog_cache.replace_dialogs(
            "+1234567890",
            [{"channel_id": bare_id, "title": "Marked Group", "username": None, "channel_type": "supergroup"}],
        )
    )
    pool = _mock_pool()
    pool.leave_channels = AsyncMock(return_value={marked_id: True})
    with patch("builtins.input", return_value="y"):
        _run(
            _ns(dialogs_action="leave", phone="+1234567890",
                dialog_ids=[str(marked_id)], yes=False),
            pool, cli_db,
        )
    out = capsys.readouterr().out
    assert f"{marked_id}  Marked Group  (supergroup)" in out
    assert f"{marked_id}: left" in out
    pool.leave_channels.assert_awaited_once_with("+1234567890", [(marked_id, "supergroup")])


def test_cli_dialogs_delete_marked_id_uses_cached_title_and_type(cli_db, capsys):
    """#2336: `dialogs delete -100<bare>` looks up the bare-positive dialog cache row
    for preview title and channel_type, keeping the marked id in outcomes."""
    bare_id, marked_id = 1900182000, -1001900182000
    asyncio.run(
        cli_db.repos.dialog_cache.replace_dialogs(
            "+1234567890",
            [{"channel_id": bare_id, "title": "Marked Group", "username": None, "channel_type": "supergroup"}],
        )
    )
    pool = _mock_pool()
    pool.delete_dialogs = AsyncMock(return_value={marked_id: True})
    with patch("builtins.input", return_value="y"):
        _run(
            _ns(dialogs_action="delete", phone="+1234567890",
                dialog_ids=[str(marked_id)], yes=False),
            pool, cli_db,
        )
    out = capsys.readouterr().out
    assert f"{marked_id}  Marked Group  (supergroup)" in out
    assert f"{marked_id}: deleted" in out
    pool.delete_dialogs.assert_awaited_once_with("+1234567890", [(marked_id, "supergroup")])


def test_cli_dialogs_join(cli_db, capsys):
    """Test `dialogs join` with auto-confirm."""
    pool = _mock_pool()
    client = AsyncMock()
    client.get_entity = AsyncMock(return_value="entity")
    # Writes resolve cache-first (#1831): the join hands over the input entity.
    client.get_input_entity = AsyncMock(return_value="entity")
    client.join_channel = AsyncMock()
    pool.get_native_client_by_phone = AsyncMock(return_value=(client, "+1234567890"))
    pool.release_client = AsyncMock()

    _run(
        _ns(dialogs_action="join", phone="+1234567890", target="@prog_ai", yes=True),
        pool,
        cli_db,
    )

    out = capsys.readouterr().out
    assert "Joined/subscribed" in out
    client.join_channel.assert_awaited_once_with("entity")


def test_cli_dialogs_topics(cli_db, capsys):
    """Test `dialogs topics` with no topics."""
    pool = _mock_pool()
    pool.get_forum_topics = AsyncMock(return_value=[])
    _run(_ns(dialogs_action="topics", channel_id=100111), pool, cli_db)
    out = capsys.readouterr().out
    assert "No forum topics" in out


def test_cli_dialogs_topics_with_data(cli_db, capsys):
    """Test `dialogs topics` returns topic list."""
    pool = _mock_pool()
    pool.get_forum_topics = AsyncMock(return_value=[
        {"id": 1, "title": "General", "icon_emoji_id": None, "date": "2025-01-01"},
    ])
    _run(_ns(dialogs_action="topics", channel_id=100111), pool, cli_db)
    out = capsys.readouterr().out
    assert "General" in out
    assert "(live)" in out


def test_cli_dialogs_topics_store_rows_labeled_when_live_empty(cli_db, capsys):
    """#1927: rows served from the store say so; a valid empty live read keeps exit 0."""
    pool = _mock_pool()
    pool.get_forum_topics = AsyncMock(return_value=[])

    async def _seed():
        await cli_db.upsert_forum_topics(100111, [{"id": 2, "title": "Ideas"}])

    asyncio.run(_seed())
    _run(_ns(dialogs_action="topics", channel_id=100111), pool, cli_db)
    out = capsys.readouterr().out
    assert "Ideas" in out
    assert "(stored)" in out


@pytest.mark.parametrize(
    ("reason", "needle"),
    [
        ("Telegram flood wait: 30s (history)", "flood wait"),
        ("Telegram rate limit (history); retry in 12s.", "rate limit"),
    ],
)
def test_cli_dialogs_topics_live_failure_fails_loudly(cli_db, capsys, reason, needle):
    """#1927: a failed live read is not "No forum topics found … not a forum" —
    the reason goes to stderr with a non-zero exit."""
    pool = _mock_pool()
    pool.get_forum_topics = AsyncMock(side_effect=ForumTopicsError(reason))
    with pytest.raises(typer.Exit):
        _run(_ns(dialogs_action="topics", channel_id=100111), pool, cli_db)
    captured = capsys.readouterr()
    assert needle in captured.err
    assert "No forum topics" not in captured.out


def test_cli_dialogs_topics_live_failure_without_a_message_names_the_class(cli_db, capsys):
    """A failed live read always says why: an exception raised without a message
    shows its class name, not an empty reason."""
    pool = _mock_pool()
    pool.get_forum_topics = AsyncMock(side_effect=ForumTopicsError())
    with pytest.raises(typer.Exit):
        _run(_ns(dialogs_action="topics", channel_id=100111), pool, cli_db)
    captured = capsys.readouterr()
    assert "ForumTopicsError" in captured.err
    assert "No forum topics" not in captured.out


def test_cli_dialogs_topics_live_failure_still_shows_stored_rows(cli_db, capsys):
    """#1927: live read failed + stored rows → labeled rows on stdout, reason on stderr, exit 1."""
    pool = _mock_pool()
    pool.get_forum_topics = AsyncMock(
        side_effect=ForumTopicsError("Telegram flood wait: 30s (history)")
    )

    async def _seed():
        await cli_db.upsert_forum_topics(100111, [{"id": 2, "title": "Ideas"}])

    asyncio.run(_seed())
    with pytest.raises(typer.Exit):
        _run(_ns(dialogs_action="topics", channel_id=100111), pool, cli_db)
    captured = capsys.readouterr()
    assert "Ideas" in captured.out
    assert "stored" in captured.out
    assert "flood wait" in captured.err


def test_cli_dialogs_topics_live_failure_names_the_reason_once(cli_db, capsys):
    """The pool's generic failure already says "Live forum-topics read failed for
    channel …"; the CLI line prefixed it with the same words (review of #1996)."""
    pool = _mock_pool()
    reason = "Live forum-topics read failed for channel 100111: RuntimeError"
    pool.get_forum_topics = AsyncMock(side_effect=ForumTopicsError(reason))
    with pytest.raises(typer.Exit):
        _run(_ns(dialogs_action="topics", channel_id=100111), pool, cli_db)
    captured = capsys.readouterr()
    assert captured.err.strip() == reason
    assert "No forum topics" not in captured.out


def test_cli_dialogs_topics_live_failure_with_stored_rows_names_the_reason_once(cli_db, capsys):
    """Stored rows print under a header that says the live read failed; the reason
    itself is on stderr — once."""
    pool = _mock_pool()
    reason = "Live forum-topics read failed for channel 100111: RuntimeError"
    pool.get_forum_topics = AsyncMock(side_effect=ForumTopicsError(reason))

    async def _seed():
        await cli_db.upsert_forum_topics(100111, [{"id": 2, "title": "Ideas"}])

    asyncio.run(_seed())
    with pytest.raises(typer.Exit):
        _run(_ns(dialogs_action="topics", channel_id=100111), pool, cli_db)
    captured = capsys.readouterr()
    assert "Forum topics for channel 100111 (stored — live read failed):" in captured.out
    assert "Ideas" in captured.out
    assert captured.err.strip() == reason


def test_cli_dialogs_send_no_client(cli_db, capsys):
    """Test `dialogs send` when client unavailable."""
    pool = _mock_pool()
    pool.get_native_client_by_phone = AsyncMock(return_value=None)
    with pytest.raises(typer.Exit):
        _run(
            _ns(dialogs_action="send", phone="+1234567890",
                recipient="100111", text="hello", yes=True),
            pool, cli_db,
        )
    err = capsys.readouterr().err

    assert "unavailable" in err.lower()


def test_cli_dialogs_send_comment_to_echoes_the_landing_chat(cli_db, capsys):
    """`dialogs send --comment-to` plumbs the post id into the service (#1903) and
    names the chat the comment landed in — the discussion group, not the channel (#1946)."""
    pool = _mock_pool()
    with patch(
        "tg_agent.cli.commands.dialogs.TelegramActionService.send_message",
        new=AsyncMock(return_value=SimpleNamespace(phone="+1234567890", message_id=7, chat_id=-100222)),
    ) as fake_send:
        _run(
            _ns(dialogs_action="send", phone="+1234567890",
                recipient="100111", text="comment text", comment_to=55, yes=True),
            pool, cli_db,
        )
    kwargs = fake_send.call_args.kwargs
    assert kwargs["comment_to"] == 55
    assert kwargs["recipient"] == "100111"
    assert kwargs["text"] == "comment text"
    out = capsys.readouterr().out
    assert "sent to chat -100222" in out
    assert "post #55" in out
    assert "message_id=7" in out


def test_cli_dialogs_send_reply_to_passes_the_message_id(cli_db, capsys):
    """`dialogs send --reply-to` plumbs the in-chat message id (#1902)."""
    pool = _mock_pool()
    with patch(
        "tg_agent.cli.commands.dialogs.TelegramActionService.send_message",
        new=AsyncMock(return_value=SimpleNamespace(phone="+1234567890", message_id=7, chat_id=None)),
    ) as fake_send:
        _run(
            _ns(dialogs_action="send", phone="+1234567890",
                recipient="100111", text="answering", reply_to=55, yes=True),
            pool, cli_db,
        )
    kwargs = fake_send.call_args.kwargs
    assert kwargs["reply_to"] == 55
    assert kwargs["comment_to"] is None
    assert kwargs["parse_mode"] is None
    assert kwargs["verify_reply_to"] is True  # a CLI reply reads its target first (#1940)
    out = capsys.readouterr().out
    assert "sent" in out.lower()


def test_cli_dialogs_send_reply_to_missing_target_exits_1(cli_db, capsys):
    """#1940: a reply target that is not in the chat is a failure, not a sent message."""
    from tg_agent.services.telegram_actions import TelegramActionMessageNotFoundError

    pool = _mock_pool()
    with patch(
        "tg_agent.cli.commands.dialogs.TelegramActionService.send_message",
        new=AsyncMock(
            side_effect=TelegramActionMessageNotFoundError(
                "Reply target #55 not found in 100111: nothing was sent."
            )
        ),
    ):
        with pytest.raises(typer.Exit) as excinfo:
            _run(
                _ns(dialogs_action="send", phone="+1234567890",
                    recipient="100111", text="answering", reply_to=55, yes=True),
                pool, cli_db,
            )
    assert excinfo.value.exit_code == 1
    captured = capsys.readouterr()
    assert "Reply target #55 not found" in captured.err
    assert "nothing was sent" in captured.err
    assert "Message sent" not in captured.out


def test_cli_dialogs_send_parse_mode_passes_through(cli_db, capsys):
    """`dialogs send --parse-mode` plumbs the markup choice into the service (#1937)."""
    pool = _mock_pool()
    with patch(
        "tg_agent.cli.commands.dialogs.TelegramActionService.send_message",
        new=AsyncMock(return_value=SimpleNamespace(phone="+1234567890", message_id=7, chat_id=None)),
    ) as fake_send:
        _run(
            _ns(dialogs_action="send", phone="+1234567890",
                recipient="100111", text="a[0](x)", parse_mode="plain", yes=True),
            pool, cli_db,
        )
    assert fake_send.call_args.kwargs["parse_mode"] == "plain"


def test_cli_dialogs_send_reply_to_and_comment_to_are_refused(cli_db, capsys):
    """A comment's reply target belongs to Telegram — the combo is refused."""
    pool = _mock_pool()
    with patch(
        "tg_agent.cli.commands.dialogs.TelegramActionService.send_message",
        new=AsyncMock(return_value=SimpleNamespace(phone="+1234567890", message_id=7, chat_id=None)),
    ) as fake_send:
        with pytest.raises(typer.Exit):
            _run(
                _ns(dialogs_action="send", phone="+1234567890",
                    recipient="100111", text="x", comment_to=1, reply_to=2, yes=True),
                pool, cli_db,
            )
    fake_send.assert_not_called()
    err = capsys.readouterr().err
    assert "mutually exclusive" in err


def test_cli_dialogs_archive_history_runs_backfill(cli_db, capsys):
    """#1453: `dialogs archive-history` зовёт бэкфилл и печатает итог+разбивку.
    Дочитанный архив — код 0 (команда возвращается без `typer.Exit`)."""
    pool = _mock_pool()
    with (
        patch(
            "tg_agent.cli.commands.dialogs.backfill_account",
            new_callable=AsyncMock,
            return_value={"dialogs": 2, "archived": 5, "errors": 0},
        ) as fake_backfill,
    ):
        _run(_ns(dialogs_action="archive-history", phone="+1234567890", chat_id=None), pool, cli_db)

    out = capsys.readouterr().out
    assert "archived_now=5" in out
    assert "errors=0" in out
    assert "incomplete" not in out
    assert "incoming=0" in out  # пустой cli_db — счётчики из архива
    assert fake_backfill.await_args is not None
    assert fake_backfill.await_args.args[2] == "+1234567890"
    assert fake_backfill.await_args.kwargs["chat_ids"] is None


def test_cli_dialogs_archive_history_single_chat(cli_db, capsys):
    """--chat-id сужает прогон до одного диалога."""
    pool = _mock_pool()
    with (
        patch(
            "tg_agent.cli.commands.dialogs.backfill_account",
            new_callable=AsyncMock,
            return_value={"dialogs": 1, "archived": 3, "errors": 0},
        ) as fake_backfill,
    ):
        _run(_ns(dialogs_action="archive-history", phone="+1234567890", chat_id="4242"), pool, cli_db)

    assert fake_backfill.await_args is not None
    assert fake_backfill.await_args.kwargs["chat_ids"] == {4242}


def test_cli_dialogs_archive_history_rejects_non_numeric_chat_id(cli_db, capsys):
    """Не-числовой --chat-id — дружелюбное сообщение, а не traceback (ревью #1455)."""
    pool = _mock_pool()
    with (
        patch("tg_agent.cli.commands.dialogs.backfill_account", new_callable=AsyncMock) as fake_backfill,
    ):
        with pytest.raises(typer.Exit):
            _run(_ns(dialogs_action="archive-history", phone="+1234567890", chat_id="abc"), pool, cli_db)

    err = capsys.readouterr().err

    assert "Invalid --chat-id" in err
    fake_backfill.assert_not_awaited()


def test_cli_dialogs_export_history_runs_export(tmp_path, cli_db, capsys):
    """#1855: `dialogs export-history` зовёт экспорт с распарсенными id и
    печатает итоговую строку."""
    from tg_agent.services.chat_history_export import ChatHistoryExportReport

    pool = _mock_pool()
    report = ChatHistoryExportReport(
        output_path=str(tmp_path / "h.json"),
        chats_processed=2,
        chats_skipped=1,
        messages_exported=7,
    )
    with (
        patch(
            "tg_agent.cli.commands.dialogs.export_chat_history",
            new_callable=AsyncMock,
            return_value=report,
        ) as fake_export,
    ):
        _run(
            _ns(
                dialogs_action="export-history",
                phone="+1234567890",
                chat_ids="100111, @other",
                output=str(tmp_path / "h.json"),
                limit=None,
                offset_date=None,
                resume=True,
                topic_id=None,
            ),
            pool,
            cli_db,
        )

    out = capsys.readouterr().out
    assert "Exported 2 chat(s), skipped 1" in out
    assert fake_export.await_args is not None
    assert fake_export.await_args.kwargs["chat_identifiers"] == ["100111", "@other"]
    assert fake_export.await_args.kwargs["phone"] == "+1234567890"
    assert fake_export.await_args.kwargs["resume"] is True


@pytest.mark.parametrize(
    ("report_kwargs", "line"),
    [
        (
            {"chats_processed": 2, "chats_skipped": 1, "messages_exported": 7},
            "Exported 2 chat(s), skipped 1 (already exported), 7 messages",
        ),
        (
            {"chats_processed": 0, "chats_skipped": 0, "messages_exported": 0, "chats_empty": 1},
            "Exported 0 chat(s), skipped 0 (already exported), 0 messages, 1 empty",
        ),
    ],
    ids=["nothing-empty", "an-empty-result"],
)
def test_cli_dialogs_export_history_line_separates_empty_results(
    tmp_path, cli_db, capsys, report_kwargs, line
):
    """#2346: a chat from which nothing was kept is `N empty` in the summary
    line, not one of the `Exported N chat(s)`; a run with no empty result
    prints the line it always did."""
    from tg_agent.services.chat_history_export import ChatHistoryExportReport

    pool = _mock_pool()
    output = str(tmp_path / "h.json")
    report = ChatHistoryExportReport(output_path=output, **report_kwargs)
    with (
        patch(
            "tg_agent.cli.commands.dialogs.export_chat_history",
            new_callable=AsyncMock,
            return_value=report,
        ) as fake_export,
    ):
        _run(
            _ns(
                dialogs_action="export-history",
                phone="+1234567890",
                chat_ids="100111",
                output=output,
                limit=None,
                offset_date=None,
                resume=True,
                topic_id=None,
            ),
            pool,
            cli_db,
        )

    assert fake_export.await_args is not None
    assert capsys.readouterr().out.strip() == f"{line} -> {output}"


def test_cli_dialogs_export_history_rejects_bad_offset_date(tmp_path, cli_db, capsys):
    """Мусорная --offset-date — дружелюбное сообщение, а не traceback."""
    pool = _mock_pool()
    with (
        patch(
            "tg_agent.cli.commands.dialogs.export_chat_history",
            new_callable=AsyncMock,
            side_effect=ValueError("--offset-date must be ISO"),
        ),
    ):
        with pytest.raises(typer.Exit):
            _run(
                _ns(
                    dialogs_action="export-history",
                    phone="+1234567890",
                    chat_ids="100111",
                    output=str(tmp_path / "h.json"),
                    limit=None,
                    offset_date="garbage",
                    resume=True,
                    topic_id=None,
                ),
                pool,
                cli_db,
            )

    err = capsys.readouterr().err
    assert "offset-date" in err


def test_cli_dialogs_export_history_passes_the_topic(tmp_path, cli_db, capsys):
    """#2284: `--topic-id` достигает экспорта, и итоговая строка говорит, что
    экспортирован топик, а не чат."""
    from tg_agent.services.chat_history_export import ChatHistoryExportReport

    pool = _mock_pool()
    report = ChatHistoryExportReport(
        output_path=str(tmp_path / "t.json"),
        chats_processed=1,
        chats_skipped=0,
        messages_exported=2,
    )
    with (
        patch(
            "tg_agent.cli.commands.dialogs.export_chat_history",
            new_callable=AsyncMock,
            return_value=report,
        ) as fake_export,
    ):
        _run(
            _ns(
                dialogs_action="export-history",
                phone="+1234567890",
                chat_ids="100111",
                output=str(tmp_path / "t.json"),
                limit=None,
                offset_date=None,
                resume=True,
                topic_id=11,
            ),
            pool,
            cli_db,
        )

    assert fake_export.await_args is not None
    assert fake_export.await_args.kwargs["topic_id"] == 11
    out = capsys.readouterr().out
    assert "Exported 1 topic(s), skipped 0 (already exported), 2 messages" in out
    assert "chat(s)" not in out


def test_cli_dialogs_export_history_missing_topic_fails_the_command(tmp_path, cli_db, capsys):
    """#2284: топик, который Telegram не подтверждает, — exit 1 с причиной на
    stderr; на stdout ничего не сказано «экспортировано»."""
    from tg_agent.services.telegram_actions import TelegramActionTopicNotFoundError

    pool = _mock_pool()
    with (
        patch(
            "tg_agent.cli.commands.dialogs.export_chat_history",
            new_callable=AsyncMock,
            side_effect=TelegramActionTopicNotFoundError("100111", 11),
        ),
    ):
        with pytest.raises(typer.Exit) as excinfo:
            _run(
                _ns(
                    dialogs_action="export-history",
                    phone="+1234567890",
                    chat_ids="100111",
                    output=str(tmp_path / "t.json"),
                    limit=None,
                    offset_date=None,
                    resume=True,
                    topic_id=11,
                ),
                pool,
                cli_db,
            )

    assert excinfo.value.exit_code == 1
    captured = capsys.readouterr()
    assert "Topic 11" in captured.err and "100111" in captured.err
    assert captured.out == ""


def test_cli_dialogs_export_history_topic_rides_parsed(tmp_path):
    """#2284: `--topic-id` разбирается Typer'ом и доезжает до действия; без
    опции он не задан."""
    from typer.testing import CliRunner

    from tg_agent.cli.typer_app import app

    output = str(tmp_path / "t.json")
    with (
        patch("tg_agent.cli.commands.dialogs._dispatch", new=MagicMock()) as dispatch,
        patch("tg_agent.cli.commands.dialogs.run_async", new=MagicMock()),
    ):
        CliRunner().invoke(app, ["dialogs", "export-history", "100111", "--topic-id", "11", "--output", output])
        named = dispatch.call_args.args[0]
        CliRunner().invoke(app, ["dialogs", "export-history", "100111", "--output", output])

    assert (named.topic_id, named.chat_ids) == (11, "100111")
    assert dispatch.call_args.args[0].topic_id is None


def test_cli_dialogs_export_history_no_resume_rides_parsed(tmp_path):
    """#2346: `--no-resume` reaches the action as ``resume=False`` and the
    default as ``True`` — for a file written before this fix it is the way to
    read a chat the file holds again."""
    from typer.testing import CliRunner

    from tg_agent.cli.typer_app import app

    output = str(tmp_path / "h.json")
    with (
        patch("tg_agent.cli.commands.dialogs._dispatch", new=MagicMock()) as dispatch,
        patch("tg_agent.cli.commands.dialogs.run_async", new=MagicMock()),
    ):
        CliRunner().invoke(app, ["dialogs", "export-history", "100111", "--output", output, "--no-resume"])
        CliRunner().invoke(app, ["dialogs", "export-history", "100111", "--output", output])

    assert dispatch.call_args_list[0].args[0].resume is False
    assert dispatch.call_args.args[0].resume is True


_ARCHIVE_RERUN_ADVICE = (
    "ПРОГОН НЕ ЗАВЕРШЁН: архив неполный, причины — в stderr. "
    "Запусти команду ещё раз — бэкфилл продолжится с курсоров архива."
)


def test_cli_dialogs_archive_history_a_stopped_run_fails_the_command(cli_db, capsys, monkeypatch):
    """#2058: a run the history gate stopped read no dialog and errored none —
    `errors=0` — and is still exit 1. The summary says `incomplete`, the stop is
    one line on stderr with its retry deadline, the rerun advice is printed. The
    real backfill, not a stats double."""
    from tests.test_dm_archive import (
        _dialog,
        _FakeMessage,
        _FakePool,
        _FakeRawClient,
        _FakeSnapshot,
        _ScriptedGate,
        _stub_history_since,
    )
    from tg_agent.telegram import dm_archive

    monkeypatch.setattr(dm_archive, "read_dialog_history_since", _stub_history_since({42: [_FakeMessage(10)]}))
    pool = _FakePool(_FakeRawClient(), _FakeSnapshot([_dialog(42)]))
    pool._rate_limit_gate = _ScriptedGate(0.01, 7.0)
    args = _ns(dialogs_action="archive-history", phone="+111", chat_id=None)

    with pytest.raises(typer.Exit) as excinfo:
        _run(args, pool, cli_db)

    assert excinfo.value.exit_code == 1
    captured = capsys.readouterr()
    assert captured.err == (
        "dm_archive: +111 chat 42 (ЧАТ): the history gate is saturated — stopped here, "
        "this and the later dialogs were not read; retry in 7s\n"
    )
    assert "dialogs=1 archived_now=0 errors=0 incomplete | total incoming=0 outgoing=0" in captured.out
    assert _ARCHIVE_RERUN_ADVICE in captured.out


def _archive_history_behind_the_cli(monkeypatch, *, paused: bool, chat_id: str | None = None):
    """The real backfill behind the CLI (#2058): one dialog of five messages,
    read in pages of two, next to a channel the account is in (#2162). ``paused``
    refuses the second page the way a `history` pause does — at the dispatch
    guard, nothing sent, with a retry deadline.

    Returns the CLI ``args``, the pool and the list of ``min_id`` of every read.
    """
    from telethon_floodgate import TelegramRpcDeferredError

    from tests.test_dm_archive import (
        _dialog,
        _FakeMessage,
        _FakePool,
        _FakeRawClient,
        _FakeSnapshot,
        _stub_history_since,
    )
    from tg_agent.telegram import dm_archive

    monkeypatch.setattr(dm_archive, "BACKFILL_PAGE_LIMIT", 2)
    page = _stub_history_since({42: [_FakeMessage(n) for n in (1, 2, 3, 4, 5)]})
    reads: list[int] = []

    async def _read(cl, *, api_id, api_hash, peer, min_id=0, limit=500):
        reads.append(min_id)
        if paused and min_id == 2:
            raise TelegramRpcDeferredError(
                "+111", "history_since", 563.0, "GetHistoryRequest", budget="flood_backoff"
            )
        return await page(cl, api_id=api_id, api_hash=api_hash, peer=peer, min_id=min_id, limit=limit)

    monkeypatch.setattr(dm_archive, "read_dialog_history_since", _read)
    # The snapshot rows carry bare ids, the way the dialog sweep writes them.
    pool = _FakePool(
        _FakeRawClient(), _FakeSnapshot([_dialog(42), _dialog(1234567890, "channel", "КАНАЛ")])
    )
    args = _ns(dialogs_action="archive-history", phone="+111", chat_id=chat_id)
    return args, pool, reads


def test_cli_dialogs_archive_history_a_refused_dialog_fails_the_command(cli_db, capsys, caplog, monkeypatch):
    """#2058: a `history` pause stops a dialog after its first page. Exit 1 — the
    reason and the retry deadline on stderr as one line, no traceback — and the
    summary says the archive is incomplete."""
    args, pool, reads = _archive_history_behind_the_cli(monkeypatch, paused=True)

    with pytest.raises(typer.Exit) as excinfo:
        _run(args, pool, cli_db)

    assert excinfo.value.exit_code == 1
    captured = capsys.readouterr()
    assert captured.err == (
        "dm_archive: +111 chat 42 (ЧАТ) was not read to the end: "
        "local throttling by flood_backoff, rpc=GetHistoryRequest, not dispatched; "
        "retry in 563s\n"
    )
    assert "archived_now=2 errors=1 incomplete | total incoming=2 outgoing=0" in captured.out
    assert _ARCHIVE_RERUN_ADVICE in captured.out
    assert "Traceback" not in captured.err + caplog.text
    assert reads == [0, 2]  # the first page stored, the second one refused


def test_cli_dialogs_archive_history_a_complete_run_exits_zero(cli_db, capsys, monkeypatch):
    """#2058: every dialog read to its end is exit 0 — the command returns, the
    summary carries no `incomplete`, nothing goes to stderr."""
    args, pool, reads = _archive_history_behind_the_cli(monkeypatch, paused=False)

    _run(args, pool, cli_db)

    captured = capsys.readouterr()
    assert captured.err == ""
    assert "archived_now=5 errors=0 | total incoming=5 outgoing=0" in captured.out
    assert "incomplete" not in captured.out
    assert "НЕ ЗАВЕРШЁН" not in captured.out
    assert reads == [0, 2, 4]


def test_cli_dialogs_archive_history_a_requested_personal_dialog_exits_zero(cli_db, capsys, monkeypatch):
    """#2162: `--chat-id` naming a personal dialog the run reads to its end is the
    complete run of the test above — exit 0, nothing on stderr."""
    args, pool, reads = _archive_history_behind_the_cli(monkeypatch, paused=False, chat_id="42")

    _run(args, pool, cli_db)

    captured = capsys.readouterr()
    assert captured.err == ""
    assert "dialogs=1 archived_now=5 errors=0 | total incoming=5 outgoing=0" in captured.out
    assert "incomplete" not in captured.out
    assert "НЕ ЗАВЕРШЁН" not in captured.out
    assert reads == [0, 2, 4]


@pytest.mark.parametrize(
    ("requested", "line"),
    [
        (
            777,
            "Invalid --chat-id: 777 — not a personal dialog of +111: the id is not in the account's "
            "dialog list (a typo, another account's dialog or a deleted dialog); the option takes a user ID.\n",
        ),
        (
            1234567890,
            "Invalid --chat-id: 1234567890 — not a personal dialog of +111: it is in the account's "
            "dialog list as a channel; the option takes a user ID.\n",
        ),
        (
            -1001234567890,
            "Invalid --chat-id: -1001234567890 — not a personal dialog of +111: it is in the account's "
            "dialog list as a channel; the option takes a user ID.\n",
        ),
    ],
    ids=["absent-from-the-dialog-list", "a-channel-of-the-account", "a-channel-asked-for-marked"],
)
def test_cli_dialogs_archive_history_a_requested_dialog_that_is_not_personal_fails_the_command(
    cli_db, capsys, caplog, monkeypatch, requested, line
):
    """#2162: `--chat-id` naming a channel the account is in — by its bare id or
    by the marked `-100…` one — or an id its dialog list does not hold, read
    nothing and answered `dialogs=0 … errors=0`, exit 0. Exit 1 — the reason is
    one line on stderr, no traceback — and no summary: nothing was read, so
    there is no run to report, and `incomplete` with its rerun advice stays
    with a run that stopped and continues from its cursors."""
    args, pool, reads = _archive_history_behind_the_cli(monkeypatch, paused=False, chat_id=str(requested))

    with pytest.raises(typer.Exit) as excinfo:
        _run(args, pool, cli_db)

    assert excinfo.value.exit_code == 1
    captured = capsys.readouterr()
    assert captured.err == line
    assert "Archive for" not in captured.out
    assert "НЕ ЗАВЕРШЁН" not in captured.out
    assert "Traceback" not in captured.err + caplog.text
    assert reads == []


# ---------------------------------------------------------------------------
# #1617 — `dialogs read --format csv` must keep text over 500 chars whole
# ---------------------------------------------------------------------------


def test_print_dm_messages_csv_keeps_full_text(capsys):
    from datetime import datetime, timezone

    from tg_agent.cli.commands.dialogs import _print_dm_messages
    from tg_agent.models import DialogMessage, MessagesResult

    long_text = "START|" + "0123456789" * 55 + "|END: this part must survive CSV export"
    msgs = [
        DialogMessage(
            id=1,
            dialog_id=100,
            sender_id=42,
            sender_name="tester",
            date=datetime(2026, 10, 20, 12, 0, tzinfo=timezone.utc),
            text=long_text,
        )
    ]
    _print_dm_messages(MessagesResult(phone="+79000000001", dialog_id=100, messages=msgs), "csv")
    out = capsys.readouterr().out
    row = next(csv.reader(out.splitlines()[1:]))
    assert row[5] == long_text


# ---------------------------------------------------------------------------
# #2360 — a machine-readable `dialogs read` names the chat it read: the marked
# dialog id (the key of `dialogs export-history`; the `chat_id` of
# `dialogs sent-list` for a channel or supergroup) with the type and title the
# read has; the CSV also gains the `reply_to_id` the JSON branch emits.
# ---------------------------------------------------------------------------

READ_PHONE = "+79000000001"
READ_MARKED_ID = -1001900000107
_CHAT_FIELDS = ["dialog_id", "dialog_type", "dialog_title"]
#: The JSON keys: the existing ones in their order, the chat's, the album's last (#2343).
_READ_JSON_KEYS = [
    "id", "sender_id", "sender_name", "out", "date", "text", "media_type",
    "reply_to_id", "is_forward", *_CHAT_FIELDS, "grouped_id",
]
#: The CSV header: the existing columns in their places, the new ones last.
_READ_CSV_HEADER = [
    "id", "sender_id", "sender_name", "out", "date", "text", "media_type",
    "is_forward", "reply_to_id", *_CHAT_FIELDS, "grouped_id",
]


def _read_history_result(**kind):
    """Two messages of one chat as ``read_history`` answers them, naming the chat."""
    from datetime import datetime, timezone

    from tg_agent.models import DialogMessage, MessagesResult

    at = datetime(2026, 10, 20, 12, 0, tzinfo=timezone.utc)
    return MessagesResult(
        phone=READ_PHONE,
        dialog_id=READ_MARKED_ID,
        messages=[
            DialogMessage(
                id=11, dialog_id=READ_MARKED_ID, sender_id=9000000042, sender_name="Ann",
                date=at, text="first",
            ),
            DialogMessage(
                id=12, dialog_id=READ_MARKED_ID, sender_id=9000000042, out=True,
                date=at, text="answer", reply_to_id=11,
            ),
        ],
        **{"dialog_type": "supergroup", "dialog_title": "Probe Room", **kind},
    )


def _run_read_over(cli_db, fmt, result):
    """One ``dialogs read`` over a ``read_history`` double answering ``result``."""
    pool = _mock_pool()
    pool.clients = {READ_PHONE: MagicMock()}
    read_history = AsyncMock(return_value=result)
    with patch("tg_agent.cli.commands.dialogs.TelegramActionService") as service:
        service.return_value.read_history = read_history
        _run(
            _ns(dialogs_action="read", chat_id="@probe_room", phone=None, limit=50, offset_id=0, format=fmt),
            pool, cli_db,
        )
    read_history.assert_awaited_once_with(
        phone=READ_PHONE, chat_id="@probe_room", limit=50, offset_id=0
    )


def _run_read(cli_db, fmt, **kind):
    """One ``dialogs read`` over a ``read_history`` double that names its chat."""
    _run_read_over(cli_db, fmt, _read_history_result(**kind))


def test_cli_dialogs_read_json_names_the_chat_it_read(cli_db, capsys):
    """#2360: every JSON row carries the marked dialog id of the chat it was read
    from with the read's type and title, after the existing fields in their order."""
    _run_read(cli_db, "json")

    items = json.loads(capsys.readouterr().out)
    assert [list(item) for item in items] == [_READ_JSON_KEYS] * 2
    for item in items:
        assert item["dialog_id"] == READ_MARKED_ID
        assert item["dialog_type"] == "supergroup"
        assert item["dialog_title"] == "Probe Room"
    assert items[1]["reply_to_id"] == 11


def test_cli_dialogs_read_csv_names_the_chat_and_the_reply(cli_db, capsys):
    """#2360: the CSV gains the dialog columns and the ``reply_to_id`` the JSON
    branch emits; the existing columns keep their places (the text stays sixth)."""
    _run_read(cli_db, "csv")

    header, *rows = csv.reader(capsys.readouterr().out.splitlines())
    assert header == _READ_CSV_HEADER
    assert [row[5] for row in rows] == ["first", "answer"]
    # The trailing empty cell is the album's column, absent for a single post (#2343).
    assert [row[8:] for row in rows] == [
        ["", str(READ_MARKED_ID), "supergroup", "Probe Room", ""],
        ["11", str(READ_MARKED_ID), "supergroup", "Probe Room", ""],
    ]


def test_cli_dialogs_read_json_leaves_an_unnamed_chat_null(cli_db, capsys):
    """#2360: a chat nothing names stays null in the JSON — never the string "None"."""
    _run_read(cli_db, "json", dialog_type=None, dialog_title=None)
    item = json.loads(capsys.readouterr().out)[0]
    assert (item["dialog_id"], item["dialog_type"], item["dialog_title"]) == (READ_MARKED_ID, None, None)


def test_cli_dialogs_read_csv_leaves_an_unnamed_chat_empty(cli_db, capsys):
    """#2360: a chat nothing names is an empty CSV cell, as an absent reply is."""
    _run_read(cli_db, "csv", dialog_type=None, dialog_title=None)
    header, row, _ = csv.reader(capsys.readouterr().out.splitlines())
    assert row[header.index("dialog_id"):] == [str(READ_MARKED_ID), "", "", ""]


def test_cli_dialogs_read_text_output_gains_no_field(cli_db, capsys):
    """#2360: the text output is unchanged — the new fields are machine-readable alone."""
    _run_read(cli_db, "text")

    out = capsys.readouterr().out
    assert "Total: 2 messages" in out
    assert "dialog_id" not in out


# ---------------------------------------------------------------------------
# #2343 — an album is told apart in `dialogs read`: the photos of one album
# carry one `grouped_id` — Telegram's id of the album, the same on each — and a
# single post none; the field comes last in the JSON and in the CSV.
# ---------------------------------------------------------------------------

ALBUM_ID = 5900000001


def _album_history_result():
    """Three photos of one album and a single photo as ``read_history`` answers them."""
    from datetime import datetime, timezone

    from tg_agent.models import DialogMessage, MessagesResult

    at = datetime(2026, 10, 20, 12, 0, tzinfo=timezone.utc)
    return MessagesResult(
        phone=READ_PHONE,
        dialog_id=READ_MARKED_ID,
        messages=[
            DialogMessage(
                id=21, dialog_id=READ_MARKED_ID, sender_id=9000000042, date=at,
                text=None, media_type="photo", grouped_id=ALBUM_ID,
            ),
            DialogMessage(
                id=22, dialog_id=READ_MARKED_ID, sender_id=9000000042, date=at,
                text=None, media_type="photo", grouped_id=ALBUM_ID,
            ),
            DialogMessage(
                id=23, dialog_id=READ_MARKED_ID, sender_id=9000000042, date=at,
                text="album caption", media_type="photo", grouped_id=ALBUM_ID,
            ),
            DialogMessage(
                id=24, dialog_id=READ_MARKED_ID, sender_id=9000000042, date=at,
                text=None, media_type="photo",
            ),
        ],
        dialog_type="supergroup",
        dialog_title="Probe Room",
    )


def test_cli_dialogs_read_json_names_the_album(cli_db, capsys):
    """#2343: the photos of an album carry one `grouped_id` — the same value on
    each — as the last key; a single photo's is null."""
    _run_read_over(cli_db, "json", _album_history_result())

    items = json.loads(capsys.readouterr().out)
    assert [list(item) for item in items] == [_READ_JSON_KEYS] * 4
    assert [item["grouped_id"] for item in items] == [ALBUM_ID, ALBUM_ID, ALBUM_ID, None]
    assert {item["media_type"] for item in items} == {"photo"}


def test_cli_dialogs_read_csv_names_the_album(cli_db, capsys):
    """#2343: the CSV's last column is `grouped_id` — the album id on each of the
    album's rows, an empty cell on a single post's, as an absent reply renders."""
    _run_read_over(cli_db, "csv", _album_history_result())

    header, *rows = csv.reader(capsys.readouterr().out.splitlines())
    assert header == _READ_CSV_HEADER
    assert [row[header.index("grouped_id")] for row in rows] == [str(ALBUM_ID)] * 3 + [""]
