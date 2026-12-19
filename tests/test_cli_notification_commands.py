"""Tests for src/cli/commands/notification.py — CLI notification subcommands."""
from __future__ import annotations

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
import typer
from typer.testing import CliRunner

from tests.helpers import cli_ns, fake_asyncio_run, make_cli_db
from tg_agent.cli.commands.notification import run
from tg_agent.cli.typer_app import app


def _args(**overrides):
    defaults = {"config": "config.yaml"}
    defaults.update(overrides)
    return cli_ns(**defaults)


def make_notification_config():
    cfg = MagicMock()
    cfg.notifications.bot_name_prefix = "tgcf_"
    cfg.notifications.bot_username_prefix = "tgcf_"
    return cfg


def _make_pool():
    pool = MagicMock()
    pool.disconnect_all = AsyncMock()
    return pool


# ---------------------------------------------------------------------------
# setup
# ---------------------------------------------------------------------------


def test_setup(capsys):
    db = make_cli_db()
    pool = _make_pool()
    config = make_notification_config()
    mock_svc = MagicMock()
    mock_svc.setup_bot = AsyncMock(return_value=MagicMock(bot_username="test_bot", bot_token="123:abc"))
    mock_ts = MagicMock()
    with patch("tg_agent.cli.commands.notification.runtime.init_db", AsyncMock(return_value=(config, db))), \
         patch("tg_agent.cli.commands.notification.runtime.init_pool", AsyncMock(return_value=(MagicMock(), pool))), \
         patch("tg_agent.cli.commands.notification.NotificationService", return_value=mock_svc), \
         patch("tg_agent.cli.commands.notification.NotificationTargetService", return_value=mock_ts), \
         patch("asyncio.run", fake_asyncio_run):
        run(_args(notification_action="setup"))
    out = capsys.readouterr().out
    assert "test_bot" in out


# ---------------------------------------------------------------------------
# status
# ---------------------------------------------------------------------------


def test_status_no_bot(capsys):
    db = make_cli_db()
    pool = _make_pool()
    config = make_notification_config()
    mock_svc = MagicMock()
    mock_svc.get_status = AsyncMock(return_value=None)
    mock_ts = MagicMock()
    with patch("tg_agent.cli.commands.notification.runtime.init_db", AsyncMock(return_value=(config, db))), \
         patch("tg_agent.cli.commands.notification.runtime.init_pool", AsyncMock(return_value=(MagicMock(), pool))), \
         patch("tg_agent.cli.commands.notification.NotificationService", return_value=mock_svc), \
         patch("tg_agent.cli.commands.notification.NotificationTargetService", return_value=mock_ts), \
         patch("asyncio.run", fake_asyncio_run):
        run(_args(notification_action="status"))
    assert "No notification bot" in capsys.readouterr().out


def test_status_with_bot(capsys):
    db = make_cli_db()
    pool = _make_pool()
    config = make_notification_config()
    mock_svc = MagicMock()
    mock_svc.get_status = AsyncMock(return_value=MagicMock(bot_username="test_bot", bot_id=42, created_at="2024-01-01"))
    mock_ts = MagicMock()
    with patch("tg_agent.cli.commands.notification.runtime.init_db", AsyncMock(return_value=(config, db))), \
         patch("tg_agent.cli.commands.notification.runtime.init_pool", AsyncMock(return_value=(MagicMock(), pool))), \
         patch("tg_agent.cli.commands.notification.NotificationService", return_value=mock_svc), \
         patch("tg_agent.cli.commands.notification.NotificationTargetService", return_value=mock_ts), \
         patch("asyncio.run", fake_asyncio_run):
        run(_args(notification_action="status"))
    assert "test_bot" in capsys.readouterr().out


def test_status_target_unavailable_prints_diagnostic(capsys):
    db = make_cli_db()
    pool = _make_pool()
    config = make_notification_config()
    target_status = SimpleNamespace(
        mode="primary",
        state="disconnected",
        message="Аккаунт +123 не подключён.",
        configured_phone=None,
        effective_phone="+123",
    )
    mock_svc = MagicMock()
    mock_svc.get_status = AsyncMock(side_effect=AssertionError("get_status should not be called"))
    mock_ts = MagicMock()
    mock_ts.describe_target = AsyncMock(return_value=target_status)
    with patch("tg_agent.cli.commands.notification.runtime.init_db", AsyncMock(return_value=(config, db))), \
         patch("tg_agent.cli.commands.notification.runtime.init_pool", AsyncMock(return_value=(MagicMock(), pool))), \
         patch("tg_agent.cli.commands.notification.NotificationService", return_value=mock_svc), \
         patch("tg_agent.cli.commands.notification.NotificationTargetService", return_value=mock_ts), \
         patch("asyncio.run", fake_asyncio_run):
        run(_args(notification_action="status"))

    out = capsys.readouterr().out
    assert "Notification target unavailable" in out
    assert "disconnected" in out
    assert "+123" in out
    assert "Аккаунт +123 не подключён." in out
    mock_svc.get_status.assert_not_awaited()


def test_status_target_unavailable_accepts_sync_status(capsys):
    db = make_cli_db()
    pool = _make_pool()
    config = make_notification_config()
    target_status = SimpleNamespace(
        mode="selected",
        state="missing",
        message="Выбранный аккаунт уведомлений удалён.",
        configured_phone="+456",
        effective_phone=None,
    )
    mock_svc = MagicMock()
    mock_svc.get_status = AsyncMock(side_effect=AssertionError("get_status should not be called"))
    mock_ts = MagicMock()
    mock_ts.describe_target = MagicMock(return_value=target_status)
    with patch("tg_agent.cli.commands.notification.runtime.init_db", AsyncMock(return_value=(config, db))), \
         patch("tg_agent.cli.commands.notification.runtime.init_pool", AsyncMock(return_value=(MagicMock(), pool))), \
         patch("tg_agent.cli.commands.notification.NotificationService", return_value=mock_svc), \
         patch("tg_agent.cli.commands.notification.NotificationTargetService", return_value=mock_ts), \
         patch("asyncio.run", fake_asyncio_run):
        run(_args(notification_action="status"))

    out = capsys.readouterr().out
    assert "Notification target unavailable" in out
    assert "missing" in out
    assert "+456" in out
    assert "Выбранный аккаунт уведомлений удалён." in out
    mock_svc.get_status.assert_not_awaited()


# ---------------------------------------------------------------------------
# delete
# ---------------------------------------------------------------------------


def test_delete(capsys):
    db = make_cli_db()
    pool = _make_pool()
    config = make_notification_config()
    mock_svc = MagicMock()
    mock_svc.teardown_bot = AsyncMock()
    mock_ts = MagicMock()
    with patch("tg_agent.cli.commands.notification.runtime.init_db", AsyncMock(return_value=(config, db))), \
         patch("tg_agent.cli.commands.notification.runtime.init_pool", AsyncMock(return_value=(MagicMock(), pool))), \
         patch("tg_agent.cli.commands.notification.NotificationService", return_value=mock_svc), \
         patch("tg_agent.cli.commands.notification.NotificationTargetService", return_value=mock_ts), \
         patch("asyncio.run", fake_asyncio_run):
        run(_args(notification_action="delete"))
    assert "deleted" in capsys.readouterr().out.lower()


def _run_with(mock_svc, **args):
    """Run one notification command against *mock_svc*; returns the pool it closed."""
    pool = _make_pool()
    with patch("tg_agent.cli.commands.notification.runtime.init_db",
               AsyncMock(return_value=(make_notification_config(), make_cli_db()))), \
         patch("tg_agent.cli.commands.notification.runtime.init_pool", AsyncMock(return_value=(MagicMock(), pool))), \
         patch("tg_agent.cli.commands.notification.NotificationService", return_value=mock_svc), \
         patch("tg_agent.cli.commands.notification.NotificationTargetService", return_value=MagicMock()), \
         patch("asyncio.run", fake_asyncio_run):
        try:
            run(_args(**args))
        finally:
            assert pool.disconnect_all.await_count == 1
    return pool


@pytest.mark.parametrize(
    ("deleted_now", "line"),
    [
        (True, "Notification bot deleted."),
        (False, "Notification bot no longer existed in Telegram; local record removed."),
    ],
    ids=["deleted-now", "already-gone"],
)
def test_delete_says_whether_botfather_deleted_the_bot(deleted_now, line, capsys):
    """A bot Telegram no longer had is not reported as deleted: only its record went."""
    mock_svc = MagicMock()
    mock_svc.teardown_bot = AsyncMock(return_value=deleted_now)

    _run_with(mock_svc, notification_action="delete")

    out = capsys.readouterr().out.splitlines()
    assert out[-1] == line


@pytest.mark.parametrize(
    ("action", "method", "label"),
    [
        ("setup", "setup_bot", "Error creating notification bot"),
        ("status", "get_status", "Error reading notification bot status"),
        ("delete", "teardown_bot", "Error deleting notification bot"),
        ("test", "send_notification", "Error sending test notification"),
    ],
)
def test_a_failed_command_prints_one_line_and_exits_1(action, method, label, capsys):
    """Errors are one line on stderr with exit 1, not a Python traceback (#1486)."""
    mock_svc = MagicMock()
    setattr(mock_svc, method, AsyncMock(side_effect=RuntimeError("BotFather did not answer")))

    with pytest.raises(typer.Exit) as exc_info:
        _run_with(mock_svc, notification_action=action, message="hi")

    assert exc_info.value.exit_code == 1
    assert capsys.readouterr().err == f"{label}: BotFather did not answer\n"


def test_a_failure_without_a_message_is_named_by_its_type(capsys):
    mock_svc = MagicMock()
    mock_svc.teardown_bot = AsyncMock(side_effect=TimeoutError())

    with pytest.raises(typer.Exit):
        _run_with(mock_svc, notification_action="delete")

    assert capsys.readouterr().err == "Error deleting notification bot: TimeoutError\n"


# ---------------------------------------------------------------------------
# test
# ---------------------------------------------------------------------------


def test_test_notification(capsys):
    db = make_cli_db()
    pool = _make_pool()
    config = make_notification_config()
    mock_svc = MagicMock()
    mock_svc.send_notification = AsyncMock()
    mock_ts = MagicMock()
    with patch("tg_agent.cli.commands.notification.runtime.init_db", AsyncMock(return_value=(config, db))), \
         patch("tg_agent.cli.commands.notification.runtime.init_pool", AsyncMock(return_value=(MagicMock(), pool))), \
         patch("tg_agent.cli.commands.notification.NotificationService", return_value=mock_svc), \
         patch("tg_agent.cli.commands.notification.NotificationTargetService", return_value=mock_ts), \
         patch("asyncio.run", fake_asyncio_run):
        run(_args(notification_action="test", message="Custom test"))
    mock_svc.send_notification.assert_called_with("Custom test")


# ---------------------------------------------------------------------------
# set-account
# ---------------------------------------------------------------------------


def test_set_account(capsys):
    # The number must be an account of the project (#2364); no pool is opened for it.
    db = _account_db("+1234567890")
    pool = _make_pool()
    config = make_notification_config()
    mock_svc = MagicMock()
    mock_ts = MagicMock()
    mock_ts.set_configured_phone = AsyncMock()
    with patch("tg_agent.cli.commands.notification.runtime.init_db", AsyncMock(return_value=(config, db))), \
         patch("tg_agent.cli.commands.notification.runtime.init_pool", AsyncMock(return_value=(MagicMock(), pool))), \
         patch("tg_agent.cli.commands.notification.NotificationService", return_value=mock_svc), \
         patch("tg_agent.cli.commands.notification.NotificationTargetService", return_value=mock_ts), \
         patch("asyncio.run", fake_asyncio_run):
        run(_args(notification_action="set-account", phone="+1234567890"))
    assert "+1234567890" in capsys.readouterr().out


# ---------------------------------------------------------------------------
# set-account: the phone is an account of the project (#2364)
# ---------------------------------------------------------------------------

ACCOUNT = "+79000000002"  # the project's one account
STRANGER = "+79000000009"  # a number that is not an account of the project


def _account_db(*phones):
    """A CLI db whose account store holds exactly ``phones``."""
    db = make_cli_db()
    db.get_account_summaries = AsyncMock(return_value=[SimpleNamespace(phone=phone) for phone in phones])
    return db


def _target():
    """The target service `set-account` writes the setting through."""
    target = MagicMock()
    target.set_configured_phone = AsyncMock()
    return target


def _init_pool():
    """What opening a pool answers, for a command that would: none is expected here."""
    return AsyncMock(return_value=(MagicMock(), _make_pool()))


def _set_account(db, init_pool, target, phone):
    """`notification set-account` over *db* and *target*; ``init_pool`` stands in for a pool."""
    where = "tg_agent.cli.commands.notification."
    with (
        patch(where + "runtime.init_db", AsyncMock(return_value=(make_notification_config(), db))),
        patch(where + "runtime.init_pool", init_pool),
        patch(where + "NotificationService", return_value=MagicMock()),
        patch(where + "NotificationTargetService", return_value=target),
        patch("asyncio.run", fake_asyncio_run),
    ):
        run(_args(notification_action="set-account", phone=phone))


def test_set_account_refuses_a_phone_that_is_no_account(capsys):
    """#2364: the setting was switched to a number that is no account, at exit 0 —
    and only `notification status` said the chosen account was gone. The number is
    refused where it is given, from the account store: nothing is written."""
    init_pool = _init_pool()
    target = _target()

    with pytest.raises(typer.Exit) as exc_info:
        _set_account(_account_db(ACCOUNT), init_pool, target, STRANGER)

    assert exc_info.value.exit_code == 1
    captured = capsys.readouterr()
    assert captured.err == f"Account {STRANGER} is not an account of this project. See `account list`.\n"
    assert captured.out == ""
    target.set_configured_phone.assert_not_awaited()
    init_pool.assert_not_awaited()


def test_set_account_is_written_from_the_store_without_a_connection(capsys):
    """The setting is the account store's answer alone: no pool is opened, so the
    target can be chosen while the daemon or the gateway is down or the account is
    flooded — `notification status` is what reports a disconnected account."""
    init_pool = _init_pool()
    target = _target()

    _set_account(_account_db(ACCOUNT), init_pool, target, ACCOUNT)

    assert capsys.readouterr().out == f"Notification bot account set to: {ACCOUNT}\n"
    target.set_configured_phone.assert_awaited_once_with(ACCOUNT)
    init_pool.assert_not_awaited()


def test_set_account_leaves_the_setting_alone_for_a_number_that_is_no_account(cli_env):
    """The issue's own steps, end to end over the real service and store: the
    refusal, no pool opened, and the setting `notification status` reads stays as it was."""
    init_pool = _init_pool()
    with (
        patch.object(cli_env, "close", new=AsyncMock()),
        patch("tg_agent.cli.runtime.init_pool", init_pool),
    ):
        result = CliRunner().invoke(app, ["notification", "set-account", "--phone", STRANGER])

    assert result.exit_code == 1
    assert f"Account {STRANGER} is not an account of this project." in result.stderr
    assert result.stdout == ""
    init_pool.assert_not_awaited()
    assert asyncio.run(cli_env.repos.settings.get_setting("notification_account_phone")) is None


# ---------------------------------------------------------------------------
# dry-run
# ---------------------------------------------------------------------------


def test_dry_run_no_queries(capsys):
    db = make_cli_db()
    pool = _make_pool()
    config = make_notification_config()
    db.repos.tasks = MagicMock()
    db.repos.tasks.get_last_completed_collect_task = AsyncMock(return_value=None)
    mock_svc = MagicMock()
    mock_ts = MagicMock()
    with patch("tg_agent.cli.commands.notification.runtime.init_db", AsyncMock(return_value=(config, db))), \
         patch("tg_agent.cli.commands.notification.runtime.init_pool", AsyncMock(return_value=(MagicMock(), pool))), \
         patch("tg_agent.cli.commands.notification.NotificationService", return_value=mock_svc), \
         patch("tg_agent.cli.commands.notification.NotificationTargetService", return_value=mock_ts), \
         patch("asyncio.run", fake_asyncio_run):
        run(_args(notification_action="dry-run"))
    assert "No active" in capsys.readouterr().out


def test_dry_run_with_queries(capsys):
    sq = MagicMock(id=1, name="TestQ", query="test")
    db = make_cli_db(
        get_notification_queries=AsyncMock(return_value=[sq]),
        search_messages_for_query_since=AsyncMock(return_value=([], 5)),
    )
    pool = _make_pool()
    config = make_notification_config()
    db.repos.tasks = MagicMock()
    db.repos.tasks.get_last_completed_collect_task = AsyncMock(return_value=None)
    db.repos.settings.get_setting = AsyncMock(return_value=None)
    mock_svc = MagicMock()
    mock_ts = MagicMock()
    with patch("tg_agent.cli.commands.notification.runtime.init_db", AsyncMock(return_value=(config, db))), \
         patch("tg_agent.cli.commands.notification.runtime.init_pool", AsyncMock(return_value=(MagicMock(), pool))), \
         patch("tg_agent.cli.commands.notification.NotificationService", return_value=mock_svc), \
         patch("tg_agent.cli.commands.notification.NotificationTargetService", return_value=mock_ts), \
         patch("asyncio.run", fake_asyncio_run):
        run(_args(notification_action="dry-run"))
    out = capsys.readouterr().out
    assert "TestQ" in out or "test" in out
