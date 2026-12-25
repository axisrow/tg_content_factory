"""CLI-тесты группы `ping` (#1415): CRUD — DB-only, run-due — на фейковом пуле.

Паттерн — как в test_dm_reply_drafts: `impl` закрывает БД в finally, каждый
вызов начинается с переоткрытия fixture-инстанса; `runtime.init_db` (и для
run-due `runtime.init_pool`) патчится на cli_db.
"""

from __future__ import annotations

import asyncio
import logging
import re
import sys
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
import typer
from telethon_floodgate import TelegramRateLimitedError
from typer.testing import CliRunner

from tests.helpers import vacant_username_miss
from tg_agent.cli.commands import ping as ping_cli
from tg_agent.cli.typer_app import app
from tg_agent.database.repositories.accounts import AccountSessionDecryptError
from tg_agent.models import (
    Account,
    AccountSessionStatus,
    CollectionTaskType,
    DialogMessage,
    MessagesResult,
    PingMonitor,
)
from tg_agent.services.telegram_actions import TelegramActionService

NOW = datetime(2026, 10, 17, 12, 0, tzinfo=timezone.utc)


def _reopen(db):
    """Переоткрыть закрытый fixture-инстанс для инспекции (паттерн handoff-тестов)."""
    if db._connection.db is None:
        asyncio.run(db.initialize())


def _seed_legacy_fixture(db) -> None:
    """The account and the DM dialog the CRUD fixtures below name: #2364 checks
    both where they are given, so a create over an empty store is refused."""
    if asyncio.run(db.get_account_summaries(active_only=False)):
        return
    asyncio.run(db.add_account(Account(phone="+1234", session_string="")))
    asyncio.run(
        db.repos.dialog_cache.replace_dialogs(
            "+1234",
            [{"channel_id": 777, "title": "Contact", "username": None, "channel_type": "dm"}],
        )
    )


def _run_ping_impl(coro_factory, cli_db, capsys, *, config_path="cfg"):
    """impl закрывает БД в finally — каждый вызов начинает с переоткрытия."""
    _reopen(cli_db)
    _seed_legacy_fixture(cli_db)

    async def fake_init_db(_):
        return None, cli_db

    with patch("tg_agent.cli.commands.ping.runtime.init_db", side_effect=fake_init_db):
        ping_cli.run_async(coro_factory())
    return capsys.readouterr().out


def _monitors(db):
    _reopen(db)
    return asyncio.run(db.repos.ping_monitors.list())


def test_cli_create_writes_monitor(cli_db, capsys):
    out = _run_ping_impl(
        lambda: ping_cli.create_impl(
            "cfg",
            phone="+1234",
            dialog_id=777,
            username=None,
            text="привет, как ты?",
            days=14,
            title="Иван",
        ),
        cli_db,
        capsys,
    )

    assert "Created ping monitor #1" in out
    monitors = _monitors(cli_db)
    assert len(monitors) == 1
    assert monitors[0].phone == "+1234"
    assert monitors[0].dialog_id == 777
    assert monitors[0].dialog_title == "Иван"
    assert monitors[0].silence_threshold_days == 14
    assert monitors[0].nudge_text == "привет, как ты?"


def test_cli_create_rejects_duplicate(cli_db, capsys):
    def _create():
        return ping_cli.create_impl(
            "cfg", phone="+1234", dialog_id=777, username=None, text="ping", days=30, title=None,
        )

    _run_ping_impl(_create, cli_db, capsys)
    # A refused create keeps exit 1; its reason belongs on stderr like every miss (#1951).
    with pytest.raises(typer.Exit) as excinfo:
        _run_ping_impl(_create, cli_db, capsys)
    assert excinfo.value.exit_code == 1
    assert "already monitored" in capsys.readouterr().err
    assert len(_monitors(cli_db)) == 1


def test_cli_create_requires_dialog_or_username(cli_db, capsys):
    with pytest.raises(typer.Exit):
        _run_ping_impl(
            lambda: ping_cli.create_impl(
                "cfg", phone="+1234", dialog_id=None, username=None,
                text="ping", days=30, title=None,
            ),
            cli_db,
            capsys,
        )
    assert _monitors(cli_db) == []


def test_cli_create_resolves_username_via_pool(cli_db, capsys):
    pool = MagicMock()
    # With a live pool the account must be connected too (#2364).
    pool.clients = {"+1234": object()}
    pool.get_client_by_phone = AsyncMock(return_value=(MagicMock(), "+1234"))
    pool.resolve_any_entity = AsyncMock(
        return_value={"channel_id": 555, "title": "@friend", "channel_type": "dm"}
    )
    pool.disconnect_all = AsyncMock()

    async def fake_init_db(_):
        return None, cli_db

    async def fake_init_pool(_config, _db, **_kwargs):
        return None, pool

    _reopen(cli_db)
    _seed_legacy_fixture(cli_db)
    with (
        patch("tg_agent.cli.commands.ping.runtime.init_db", side_effect=fake_init_db),
        patch("tg_agent.cli.commands.ping.runtime.init_pool", side_effect=fake_init_pool),
    ):
        ping_cli.run_async(
            ping_cli.create_impl(
                "cfg", phone="+1234", dialog_id=None, username="@friend",
                text="ping", days=30, title=None,
            )
        )

    out = capsys.readouterr().out
    assert "Created ping monitor #1" in out
    monitors = _monitors(cli_db)
    assert monitors[0].dialog_id == 555
    assert monitors[0].dialog_title == "@friend"
    pool.disconnect_all.assert_awaited_once()


def test_cli_create_vacant_username_is_a_miss_without_a_traceback(cli_db, capsys, caplog):
    """#2317: `ping create --username` resolves through the same `resolve_any_entity`
    arm as `dialogs resolve`. A name nobody holds — Telethon's plain ValueError, not
    the typed error — is the ordinary miss there too: `could not resolve`, exit 1,
    no monitor, and the log names it in one line instead of a traceback."""
    from tg_agent.telegram.client_pool import ClientPool

    pool = ClientPool(MagicMock(api_id=1, api_hash="hash", proxy=None), MagicMock())
    pool.clients = {"+79000000001": object()}  # #2364: connected in this pool
    pool.get_client_by_phone = AsyncMock(return_value=(MagicMock(), "+79000000001"))
    pool.release_client = AsyncMock()
    pool.disconnect_all = AsyncMock()
    pool.resolve_entity_with_warm = AsyncMock(  # type: ignore[method-assign]
        side_effect=vacant_username_miss("nobody_2317")
    )

    async def fake_init_db(_):
        return None, cli_db

    async def fake_init_pool(_config, _db, **_kwargs):
        return None, pool

    _reopen(cli_db)
    # #2364: the phone the command pins must be an account of this project.
    asyncio.run(cli_db.add_account(Account(phone="+79000000001", session_string="sess")))
    with (
        patch("tg_agent.cli.commands.ping.runtime.init_db", side_effect=fake_init_db),
        patch("tg_agent.cli.commands.ping.runtime.init_pool", side_effect=fake_init_pool),
        caplog.at_level("WARNING", logger="tg_agent.telegram.pool_dialogs"),
        pytest.raises(typer.Exit) as excinfo,
    ):
        ping_cli.run_async(
            ping_cli.create_impl(
                "cfg", phone="+79000000001", dialog_id=None, username="@nobody_2317",
                text="ping", days=30, title=None,
            )
        )

    assert excinfo.value.exit_code == 1
    captured = capsys.readouterr()
    assert captured.out == ""
    assert captured.err == "Error: could not resolve: @nobody_2317\n"
    assert "Traceback" not in captured.err + caplog.text
    assert _monitors(cli_db) == []
    pool.disconnect_all.assert_awaited_once()


def test_cli_create_username_refused_is_not_could_not_resolve(cli_db, capsys):
    """#2150: a lookup the guard refused leaves `create_impl` for main()'s
    `Refused:` receipt (exit 1). It is not folded into "could not resolve",
    and no monitor is written for it."""
    from telethon_floodgate import TelegramRateLimitedError

    pool = MagicMock()
    pool.clients = {"+1234": object()}
    # connected: the refusal below is the lookup's own
    pool.get_client_by_phone = AsyncMock(return_value=(MagicMock(), "+1234"))
    pool.resolve_any_entity = AsyncMock(side_effect=TelegramRateLimitedError("+1234", "default", 497.0))
    pool.disconnect_all = AsyncMock()

    async def fake_init_db(_):
        return None, cli_db

    async def fake_init_pool(_config, _db, **_kwargs):
        return None, pool

    _reopen(cli_db)
    _seed_legacy_fixture(cli_db)
    with (
        patch("tg_agent.cli.commands.ping.runtime.init_db", side_effect=fake_init_db),
        patch("tg_agent.cli.commands.ping.runtime.init_pool", side_effect=fake_init_pool),
        pytest.raises(TelegramRateLimitedError) as excinfo,
    ):
        ping_cli.run_async(
            ping_cli.create_impl(
                "cfg", phone="+1234", dialog_id=None, username="@friend",
                text="ping", days=30, title=None,
            )
        )

    assert excinfo.value.category == "default"
    assert "could not resolve" not in capsys.readouterr().err
    assert _monitors(cli_db) == []
    pool.disconnect_all.assert_awaited_once()


@pytest.mark.parametrize(
    "failure",
    [
        ConnectionError("offline GetDialogs request timed out"),
        asyncio.TimeoutError(),
    ],
    ids=["connection-error", "timeout"],
)
def test_cli_create_username_transport_failure_is_curated(cli_db, capsys, failure):
    """#2236: a lookup the transport could not complete raises out of the
    resolver — create prints one curated line (the prefix `dialogs resolve`
    uses), exit 1, no traceback, no monitor. A refusal keeps its own receipt
    (the test above); a miss stays `could not resolve`."""
    pool = MagicMock()
    pool.clients = {"+1234": object()}
    # connected: the failure below is the lookup's own
    pool.get_client_by_phone = AsyncMock(return_value=(MagicMock(), "+1234"))
    pool.resolve_any_entity = AsyncMock(side_effect=failure)
    pool.disconnect_all = AsyncMock()

    async def fake_init_db(_):
        return None, cli_db

    async def fake_init_pool(_config, _db, **_kwargs):
        return None, pool

    _reopen(cli_db)
    _seed_legacy_fixture(cli_db)
    with (
        patch("tg_agent.cli.commands.ping.runtime.init_db", side_effect=fake_init_db),
        patch("tg_agent.cli.commands.ping.runtime.init_pool", side_effect=fake_init_pool),
        pytest.raises(typer.Exit) as excinfo,
    ):
        ping_cli.run_async(
            ping_cli.create_impl(
                "cfg", phone="+1234", dialog_id=None, username="@friend",
                text="ping", days=30, title=None,
            )
        )

    assert excinfo.value.exit_code == 1
    err = capsys.readouterr().err
    assert "Error resolving entity" in err
    assert "could not resolve" not in err
    assert _monitors(cli_db) == []
    pool.disconnect_all.assert_awaited_once()


def test_cli_list_prints_monitors(cli_db, capsys):
    _run_ping_impl(
        lambda: ping_cli.create_impl(
            "cfg", phone="+1234", dialog_id=777, username=None, text="ping", days=30, title=None,
        ),
        cli_db,
        capsys,
    )

    out = _run_ping_impl(
        lambda: ping_cli.list_impl("cfg", active_only=False), cli_db, capsys
    )

    assert "+1234" in out
    assert "777" in out


def test_cli_update_changes_fields(cli_db, capsys):
    def _create():
        return ping_cli.create_impl(
            "cfg", phone="+1234", dialog_id=777, username=None, text="old", days=30, title=None,
        )

    _run_ping_impl(_create, cli_db, capsys)
    out = _run_ping_impl(
        lambda: ping_cli.update_impl(
            "cfg", monitor_id=1, text="новый текст", days=7, active=False, inactive=True,
        ),
        cli_db,
        capsys,
    )

    assert "Updated ping monitor #1" in out
    monitor = _monitors(cli_db)[0]
    assert monitor.nudge_text == "новый текст"
    assert monitor.silence_threshold_days == 7
    assert monitor.is_active is False


def test_cli_update_unknown_monitor_exits(cli_db, capsys):
    with pytest.raises(typer.Exit):
        _run_ping_impl(
            lambda: ping_cli.update_impl(
                "cfg", monitor_id=99, text=None, days=None, active=False, inactive=False,
            ),
            cli_db,
            capsys,
        )
    assert "not found" in capsys.readouterr().err


def test_cli_delete_removes_monitor(cli_db, capsys):
    def _create():
        return ping_cli.create_impl(
            "cfg", phone="+1234", dialog_id=777, username=None, text="ping", days=30, title=None,
        )

    _run_ping_impl(_create, cli_db, capsys)
    out = _run_ping_impl(
        lambda: ping_cli.delete_impl("cfg", monitor_id=1), cli_db, capsys
    )

    assert "Deleted ping monitor #1" in out
    assert _monitors(cli_db) == []


def test_cli_run_due_invokes_service_and_reports(cli_db, capsys):
    def _create():
        return ping_cli.create_impl(
            "cfg", phone="+1234", dialog_id=777, username=None, text="ping", days=30, title=None,
        )

    _run_ping_impl(_create, cli_db, capsys)

    pool = MagicMock()
    pool.disconnect_all = AsyncMock()
    actions = MagicMock(spec=TelegramActionService)
    actions.read_history = AsyncMock(
        return_value=MessagesResult(
            phone="+1234",
            dialog_id=777,
            messages=[
                DialogMessage(
                    id=1, dialog_id=777, out=True, date=NOW - timedelta(days=40), text="..."
                )
            ],
        )
    )
    actions.send_message = AsyncMock()

    async def fake_init_db(_):
        return None, cli_db

    async def fake_init_pool(_config, _db, **_kwargs):
        return None, pool

    _reopen(cli_db)
    with (
        patch("tg_agent.cli.commands.ping.runtime.init_db", side_effect=fake_init_db),
        patch("tg_agent.cli.commands.ping.runtime.init_pool", side_effect=fake_init_pool),
        patch(
            "tg_agent.cli.commands.ping.worker_handoff.serve_is_running", return_value=False
        ),
        # run_due_impl импортирует TelegramActionService локально — патчим источник.
        patch("tg_agent.services.telegram_actions.TelegramActionService", return_value=actions),
    ):
        ping_cli.run_async(ping_cli.run_due_impl("cfg"))

    out = capsys.readouterr().out
    assert "Checked 1 ping monitor(s)." in out
    actions.send_message.assert_awaited_once_with(
        phone="+1234", recipient=777, text="ping", is_user=True, source="ping", ref="1"
    )
    pool.disconnect_all.assert_awaited_once()


def test_cli_run_due_in_a_gateway_project_respects_the_dialog_owner(cli_db, capsys):
    """Gateway project, no daemon: automatic replies in the dialog belong to another project."""
    def _create():
        return ping_cli.create_impl(
            "cfg", phone="+1234", dialog_id=777, username=None, text="ping", days=30, title=None,
        )

    _run_ping_impl(_create, cli_db, capsys)

    relay = MagicMock()
    relay.call = AsyncMock(return_value="other")
    pool = MagicMock(relay=relay)
    pool.disconnect_all = AsyncMock()
    actions = MagicMock(spec=TelegramActionService)
    actions.read_history = AsyncMock(
        return_value=MessagesResult(
            phone="+1234",
            dialog_id=777,
            messages=[DialogMessage(id=1, dialog_id=777, out=True, date=NOW - timedelta(days=40), text="...")],
        )
    )
    actions.send_message = AsyncMock()

    async def fake_init_db(_):
        return SimpleNamespace(gateway={"project_id": "project-a"}), cli_db

    async def fake_init_pool(_config, _db, **_kwargs):
        return None, pool

    _reopen(cli_db)
    with (
        patch("tg_agent.cli.commands.ping.runtime.init_db", side_effect=fake_init_db),
        patch("tg_agent.cli.commands.ping.runtime.init_pool", side_effect=fake_init_pool),
        patch("tg_agent.cli.commands.ping.worker_handoff.serve_is_running", return_value=False),
        patch("tg_agent.services.telegram_actions.TelegramActionService", return_value=actions),
        patch("tg_agent.gateway.catalog.gateway_account_id", AsyncMock(return_value="account-p")),
    ):
        ping_cli.run_async(ping_cli.run_due_impl("cfg"))

    actions.send_message.assert_not_awaited()
    relay.call.assert_awaited_once_with("reply_owner.state", account_id="account-p", dialog_id=777)
    # The refusal is on the row for `ping list` (#2340) — it used to leave `error` empty.
    assert "+1234" in _monitors(cli_db)[0].error
    assert "gateway reply-owner +1234 777" in _monitors(cli_db)[0].error


def test_cli_run_due_hands_off_to_running_worker(cli_db, capsys):
    """Живой демон: run-due ставит PING_DUE задачу, своего пула не открывает."""
    def _create():
        return ping_cli.create_impl(
            "cfg", phone="+1234", dialog_id=777, username=None, text="ping", days=30, title=None,
        )

    _run_ping_impl(_create, cli_db, capsys)

    pool = MagicMock()
    pool.disconnect_all = AsyncMock()

    async def fake_init_db(_):
        return None, cli_db

    async def fake_init_pool(_config, _db, **_kwargs):
        raise AssertionError("must not open a pool while the daemon owns the sessions")

    _reopen(cli_db)
    with (
        patch("tg_agent.cli.commands.ping.runtime.init_db", side_effect=fake_init_db),
        patch("tg_agent.cli.commands.ping.runtime.init_pool", side_effect=fake_init_pool),
        patch(
            "tg_agent.cli.commands.ping.worker_handoff.serve_is_running", return_value=True
        ),
    ):
        ping_cli.run_async(ping_cli.run_due_impl("cfg"))

    out = capsys.readouterr().out
    assert "PING_DUE task #" in out
    assert "the worker will run it" in out
    pool.disconnect_all.assert_not_awaited()
    _reopen(cli_db)
    assert asyncio.run(cli_db.repos.tasks.has_active_task(CollectionTaskType.PING_DUE))


# --------------------------------------------------------------------------- #
# #2364: the account and the dialog are checked where they are given
# --------------------------------------------------------------------------- #

ACCOUNT = "+79000000001"  # the project's one account
STRANGER = "+79000000009"  # a number that is not an account of the project
CONTACT = 900000001  # a personal dialog of ACCOUNT (a user id)
NOBODY = 900000002  # an id that is no dialog of ACCOUNT
NEWS = 1900182  # a broadcast channel in ACCOUNT's dialog list (bare id)
FORUM = 2000000001  # a supergroup in ACCOUNT's dialog list


def _seed_account_dialogs(db, dialogs=((CONTACT, "dm", "Contact"),)) -> None:
    """ACCOUNT with this dialog cache; no other number is an account."""
    _reopen(db)
    asyncio.run(db.add_account(Account(phone=ACCOUNT, session_string="")))
    asyncio.run(
        db.repos.dialog_cache.replace_dialogs(
            ACCOUNT,
            [
                {"channel_id": dialog_id, "title": title, "username": None, "channel_type": kind}
                for dialog_id, kind, title in dialogs
            ],
        )
    )


def _create(*, phone=ACCOUNT, dialog_id=None, username=None):
    return ping_cli.create_impl(
        "cfg", phone=phone, dialog_id=dialog_id, username=username, text="ping", days=30, title=None,
    )


def _pool(*phones, resolve=None):
    """A pool double: ``phones`` are its connected accounts, ``resolve`` is what a lookup answers."""
    pool = MagicMock()
    pool.clients = dict.fromkeys(phones, object())
    pool.disconnect_all = AsyncMock()
    pool.resolve_any_entity = AsyncMock(return_value=resolve)
    # A connected account with no flood wait leases normally (#2364 review).
    pool.get_client_by_phone = AsyncMock(return_value=(MagicMock(), phones[0] if phones else None))
    return pool


def _run(coro, db, *, pool=None, open_pool=None):
    """Run a create body over *db*; ``open_pool`` is what opening a pool answers
    (by default ``pool``)."""
    _reopen(db)

    async def fake_init_db(_):
        return None, db

    if open_pool is None:

        async def open_pool(_config, _db, **_kwargs):
            return None, pool

    with (
        patch("tg_agent.cli.commands.ping.runtime.init_db", side_effect=fake_init_db),
        patch("tg_agent.cli.commands.ping.runtime.init_pool", side_effect=open_pool),
    ):
        ping_cli.run_async(coro)


def test_cli_create_refuses_a_phone_that_is_no_account(cli_db, capsys):
    """#2364: `--phone` is checked where it is given. A number that is no account
    got a monitor that `run-due` could only fail with `client unavailable` — at exit 0."""
    with pytest.raises(typer.Exit) as excinfo:
        _run(_create(phone=STRANGER, dialog_id=CONTACT), cli_db)

    assert excinfo.value.exit_code == 1
    captured = capsys.readouterr()
    assert f"Account {STRANGER} is not an account of this project." in captured.err
    assert captured.out == ""
    assert _monitors(cli_db) == []


def test_cli_create_refuses_a_dialog_the_account_does_not_have(cli_db, capsys):
    """The issue's second step: an id that is no dialog is named, not stored as a healthy monitor."""
    _seed_account_dialogs(cli_db)

    with pytest.raises(typer.Exit) as excinfo:
        _run(_create(dialog_id=NOBODY), cli_db)

    assert excinfo.value.exit_code == 1
    captured = capsys.readouterr()
    assert f"Dialog {NOBODY} is not a dialog of account {ACCOUNT}" in captured.err
    assert f"`dialogs refresh --phone {ACCOUNT}`" in captured.err
    assert captured.out == ""
    assert _monitors(cli_db) == []


@pytest.mark.parametrize(
    ("dialog_id", "kind"),
    [
        (-1001900000107, "channel"),
        (-1900183, "group"),
        (NEWS, "channel"),
        (FORUM, "supergroup"),
    ],
    ids=["marked-channel", "marked-group", "bare-channel", "bare-supergroup"],
)
def test_cli_create_refuses_a_channel_or_group_dialog_id(cli_db, capsys, dialog_id, kind):
    """A channel or group id is a usage error naming the type — by the marked form
    of the id, or by the dialog cache, where a bare channel id is told from a user
    id by nothing else. The nudge path resolves with `is_user=True`: it can never
    reach a channel, and a bare channel id read as a user id asks for a user who
    may exist."""
    _seed_account_dialogs(
        cli_db,
        dialogs=((CONTACT, "dm", "Contact"), (NEWS, "channel", "News"), (FORUM, "supergroup", "Forum")),
    )

    with pytest.raises(typer.BadParameter) as excinfo:
        _run(_create(dialog_id=dialog_id), cli_db)

    assert kind in excinfo.value.message
    assert excinfo.value.param_hint == "--dialog-id"
    assert _monitors(cli_db) == []


def test_cli_create_refuses_a_username_that_is_no_person(cli_db, capsys):
    """The comment's `--username @<a public channel>`: the resolver answers the
    `Channel` entity, and its id is not stored as a DM."""
    _seed_account_dialogs(cli_db)
    pool = _pool(
        ACCOUNT,
        resolve={"channel_id": NEWS, "title": "News", "username": "news", "channel_type": "channel"},
    )

    with pytest.raises(typer.BadParameter) as excinfo:
        _run(_create(username="@news"), cli_db, pool=pool)

    assert "channel" in excinfo.value.message
    assert excinfo.value.param_hint == "--username"
    assert _monitors(cli_db) == []
    pool.disconnect_all.assert_awaited_once()


def test_cli_create_username_refuses_a_phone_that_is_no_account_before_the_pool_opens(cli_db, capsys):
    """The refusal makes no Telegram request: the number is named before any account connects."""

    async def open_pool(_config, _db):
        raise AssertionError("the phone is checked before the pool is built")

    with pytest.raises(typer.Exit) as excinfo:
        _run(_create(phone=STRANGER, username="@friend"), cli_db, open_pool=open_pool)

    assert excinfo.value.exit_code == 1
    captured = capsys.readouterr()
    assert f"Account {STRANGER} is not an account of this project." in captured.err
    assert captured.out == ""
    assert _monitors(cli_db) == []


def test_cli_create_username_refuses_an_account_that_is_not_connected(cli_db, capsys):
    """With a live pool `is an account` is also connected (#2237): the lookup used to
    fall back to any available client and store the monitor under a phone with none."""
    _seed_account_dialogs(cli_db)
    pool = _pool()

    with pytest.raises(typer.Exit) as excinfo:
        _run(_create(username="@friend"), cli_db, pool=pool)

    assert excinfo.value.exit_code == 1
    captured = capsys.readouterr()
    assert f"Account {ACCOUNT} not connected." in captured.err
    assert captured.out == ""
    pool.resolve_any_entity.assert_not_awaited()
    assert _monitors(cli_db) == []
    pool.disconnect_all.assert_awaited_once()


def test_cli_create_username_names_a_deferred_connect_as_the_wait(cli_db, capsys):
    """#2238: a connect the flood guard deferred leaves as itself for main()'s
    `Refused:` line with the deadline — never as `not connected`."""
    _seed_account_dialogs(cli_db)
    pool = _pool()
    deferral = TelegramRateLimitedError(ACCOUNT, "default", 497.0)
    pool._connect_deferrals = {ACCOUNT: deferral}

    with pytest.raises(TelegramRateLimitedError) as excinfo:
        _run(_create(username="@friend"), cli_db, pool=pool)

    assert excinfo.value is deferral
    assert "not connected" not in capsys.readouterr().err
    assert _monitors(cli_db) == []
    pool.disconnect_all.assert_awaited_once()


def test_cli_create_username_refuses_a_flood_waited_account_without_a_traceback(cli_db, capsys):
    """#2364 review: ACCOUNT is connected but its account-wide flood wait is
    active — the resolve's own lease attempt leaves as a bare
    RuntimeError("no_client"), a traceback before. Only that exact refusal
    becomes the pinned account's verdict with its future deadline; the healthy
    STRANGER — whose session nothing here can read, as the summaries need no
    session material — is never taken and no monitor row is created. The
    command itself acquires no lease: the resolver owns it."""
    _reopen(cli_db)
    wait_until = datetime.now(timezone.utc) + timedelta(minutes=7)
    asyncio.run(cli_db.add_account(Account(phone=ACCOUNT, session_string="")))
    # The neighbour's session is a genuinely undecryptable value (#2364 review
    # blocker): add_account would encrypt a plain string into a row its own
    # key reads, so the corrupted ciphertext is written raw — the pattern of
    # tests/test_session_string_io_1143. Before the CLI runs, the fixture is
    # pinned: the summaries judge STRANGER DECRYPT_FAILED without decrypting,
    # and the strict reader would refuse the store outright.
    asyncio.run(
        cli_db.execute_write(
            "INSERT INTO accounts (phone, session_string, is_active) VALUES (?, ?, 1)"
            " ON CONFLICT(phone) DO UPDATE SET session_string = excluded.session_string",
            (STRANGER, "enc:v2:not-decryptable"),
        )
    )
    summaries = asyncio.run(cli_db.get_account_summaries())
    by_phone = {s.phone: s for s in summaries}
    assert by_phone[ACCOUNT].session_status == AccountSessionStatus.OK
    assert by_phone[STRANGER].session_status == AccountSessionStatus.DECRYPT_FAILED
    with pytest.raises(AccountSessionDecryptError):
        asyncio.run(cli_db.get_accounts())
    asyncio.run(
        cli_db.execute_write(
            "UPDATE accounts SET flood_wait_until = ? WHERE phone = ?",
            (wait_until.isoformat(), ACCOUNT),
        )
    )

    pool = _pool(ACCOUNT)  # connected in this pool
    pool.get_client_by_phone = AsyncMock(
        side_effect=AssertionError("create_impl must not acquire a lease on its own")
    )
    pool.get_available_client = AsyncMock(side_effect=AssertionError("must not fall back to B"))
    pool.resolve_any_entity = AsyncMock(side_effect=RuntimeError("no_client"))

    with pytest.raises(typer.Exit) as excinfo:
        _run(_create(username="@nobody_2317"), cli_db, pool=pool)

    assert excinfo.value.exit_code == 1
    captured = capsys.readouterr()
    assert captured.out == ""
    assert f"Account {ACCOUNT} is in a flood wait until" in captured.err
    assert "Traceback" not in captured.err
    assert STRANGER not in captured.err
    pool.get_client_by_phone.assert_not_awaited()
    pool.get_available_client.assert_not_awaited()
    assert _monitors(cli_db) == []
    pool.disconnect_all.assert_awaited_once()


def test_cli_create_username_names_an_expired_wait_as_unavailable(cli_db, capsys):
    """#2364 review: a deadline already past is no wait — the clean
    unavailable-account refusal stands, no deadline is shown."""
    _reopen(cli_db)
    expired = datetime.now(timezone.utc) - timedelta(minutes=7)
    asyncio.run(cli_db.add_account(Account(phone=ACCOUNT, session_string="")))
    asyncio.run(
        cli_db.execute_write(
            "UPDATE accounts SET flood_wait_until = ? WHERE phone = ?",
            (expired.isoformat(), ACCOUNT),
        )
    )

    pool = _pool(ACCOUNT)
    pool.resolve_any_entity = AsyncMock(side_effect=RuntimeError("no_client"))

    with pytest.raises(typer.Exit) as excinfo:
        _run(_create(username="@nobody_2317"), cli_db, pool=pool)

    assert excinfo.value.exit_code == 1
    captured = capsys.readouterr()
    assert f"Account {ACCOUNT} is not connected/available." in captured.err
    assert "flood wait" not in captured.err
    assert _monitors(cli_db) == []


def test_cli_create_username_leaves_the_lease_to_the_resolver(cli_db, capsys):
    """The command acquires no lease of its own (#2364 review): a normal
    lookup succeeds through the resolver's own balanced acquire-release, and
    nothing in create_impl touches the pool's lease API."""
    _seed_account_dialogs(cli_db)
    pool = _pool(ACCOUNT, resolve={"channel_id": CONTACT, "title": "Contact", "channel_type": "dm"})
    pool.get_client_by_phone = AsyncMock(
        side_effect=AssertionError("create_impl must not acquire a lease on its own")
    )

    _run(_create(username="@contact"), cli_db, pool=pool)

    assert "Created ping monitor" in capsys.readouterr().out
    pool.get_client_by_phone.assert_not_awaited()


def _flat(rendered: str) -> str:
    """A usage error as a person reads it: no colour, the box drawn as spaces, one line.
    Rich colours the box under CI and wraps it at the terminal's width — a raw ``in``
    on the rendering holds on one machine and fails on another."""
    text = re.sub(r"\x1b\[[0-9;]*m", "", rendered)
    return " ".join(re.sub(r"[╭╮╰╯│─╱]", " ", text).split())


def _ping(cli_env, *argv):
    # The command body closes the DB in its ``finally``; one DB for every call of a test.
    with patch.object(cli_env, "close", new=AsyncMock()):
        return CliRunner().invoke(app, ["ping", "create", *argv])


@pytest.mark.parametrize(
    ("option", "value", "kind"),
    [
        ("--dialog-id", str(NEWS), "channel"),
        ("--dialog-id", "-1001900000107", "channel"),
        ("--username", "@news", "channel"),
    ],
    ids=["dialog-id", "marked-dialog-id", "username"],
)
def test_a_channel_is_a_usage_error_on_the_terminal(cli_env, option, value, kind):
    """Exit 2 as the terminal renders it. The type is read off the flattened text
    and the message off the error raised outside the standalone mode."""
    _seed_account_dialogs(cli_env, dialogs=((NEWS, "channel", "News"),))
    pool = _pool(
        ACCOUNT,
        resolve={"channel_id": NEWS, "title": "News", "username": "news", "channel_type": "channel"},
    )
    argv = ["--phone", ACCOUNT, option, value, "--text", "ping"]

    with patch("tg_agent.cli.runtime.init_pool", AsyncMock(return_value=(None, pool))):
        shown = _ping(cli_env, *argv)
        raised = CliRunner().invoke(app, ["ping", "create", *argv], standalone_mode=False)

    assert shown.exit_code == 2
    assert shown.stdout == ""
    shown_text = _flat(shown.output)
    assert f"Invalid value for {option}" in shown_text
    assert kind in shown_text
    assert isinstance(raised.exception, typer.BadParameter)
    assert raised.exception.param_hint == option
    assert _monitors(cli_env) == []


def test_cli_create_accepts_a_phone_a_fresh_gateway_grant_attached(cli_db, monkeypatch):
    """#2364 review: the account mirror answers the check, and a stale mirror
    judged a grant attached after the last sync «not an account of this
    project». The catalog is refreshed where the reference is judged; offline,
    the cached copy decides, as before."""
    from tg_agent.cli import runtime
    from tg_agent.cli.commands.common import require_account_phone

    refreshed = {"count": 0}

    async def _fresh_grant(_config, db, **_kwargs):
        refreshed["count"] += 1
        await db.add_account(Account(phone=STRANGER, session_string="session-1", is_primary=False))
        return [{"phone": STRANGER}]

    async def _offline(_config, _db, **_kwargs):
        refreshed["count"] += 1
        return None  # the gateway is down: the cached mirror keeps what it had

    gateway_config = SimpleNamespace(gateway={"root": "/tmp/qa-gateway"})

    # Offline: the refresh answers nothing new, the cached mirror still refuses.
    monkeypatch.setattr(runtime, "refresh_gateway_catalog", _offline)
    with pytest.raises(typer.Exit) as refused:
        asyncio.run(require_account_phone(gateway_config, cli_db, STRANGER))
    assert refused.value.exit_code == 1
    assert refreshed["count"] == 1

    # A grant lands in the mirror between the syncs: the refresh brings it, the
    # phone that was no account of the project is one now.
    monkeypatch.setattr(runtime, "refresh_gateway_catalog", _fresh_grant)
    asyncio.run(require_account_phone(gateway_config, cli_db, STRANGER))
    assert refreshed["count"] == 2

    # A project with no gateway section refreshes nothing: the store alone answers.
    refreshed["count"] = 0
    asyncio.run(require_account_phone(SimpleNamespace(), cli_db, STRANGER))
    assert refreshed["count"] == 0


def test_require_account_phone_never_launches_a_stopped_gateway(cli_db, tmp_path, monkeypatch):
    """#2364 review: the pre-check refresh goes through an already-running
    gateway alone. A stopped one is not started — ``ensure_gateway`` would
    connect its active accounts before the phone is judged — and the cached
    mirror answers instead. The real refresh is on the hook, not a mock of it."""
    from tg_agent.cli.commands.common import require_account_phone
    from tg_agent.gateway import runtime as gateway_runtime

    asyncio.run(cli_db.add_account(Account(phone="+79000000001", session_string="sess")))

    def _forbidden(*_args, **_kwargs):
        raise AssertionError("a stopped gateway must not be launched by the phone check")

    monkeypatch.setattr(gateway_runtime, "ensure_gateway", _forbidden)
    gateway_config = SimpleNamespace(gateway={"root": str(tmp_path / "quiet-gateway")})

    # The gateway is down (no endpoint record): the mirror judges, unknown refused.
    with pytest.raises(typer.Exit) as refused:
        asyncio.run(require_account_phone(gateway_config, cli_db, "+79000000009"))
    assert refused.value.exit_code == 1

    # And a phone the mirror knows passes with the gateway still down.
    asyncio.run(require_account_phone(gateway_config, cli_db, "+79000000001"))


# --------------------------------------------------------------------------- #
# #2365: a failed check is reported by run-due and shown by list
# --------------------------------------------------------------------------- #

NO_DIALOG = "Cannot find any entity corresponding to 900000002"  # what the live history read raises


def _seed_monitors(db, *dialog_ids) -> None:
    """ACCOUNT watching each dialog id, written straight through the repository: a
    monitor outlives the dialog it names (#2364 refuses the create, not a later loss)."""
    _reopen(db)
    for dialog_id in dialog_ids:
        asyncio.run(
            db.repos.ping_monitors.create(
                PingMonitor(phone=ACCOUNT, dialog_id=dialog_id, silence_threshold_days=30, nudge_text="ping")
            )
        )


def _actions(*, unreadable=()):
    """A `TelegramActionService` double: the history of an unreadable dialog raises
    the reason the live path stores, every other dialog answers an empty history."""
    actions = MagicMock(spec=TelegramActionService)
    actions.send_message = AsyncMock()

    async def read_history(**kwargs):
        if kwargs["chat_id"] in unreadable:
            raise ValueError(f"Cannot find any entity corresponding to {kwargs['chat_id']}")
        return MessagesResult(phone=kwargs["phone"], dialog_id=kwargs["chat_id"], messages=[])

    actions.read_history = AsyncMock(side_effect=read_history)
    return actions


def _run_due(db, *, actions):
    """Run `run_due_impl` over *db* without a daemon, on a pool double; answer the pool."""
    pool = MagicMock()
    pool.disconnect_all = AsyncMock()

    async def fake_init_db(_):
        return None, db

    async def fake_init_pool(_config, _db):
        return None, pool

    _reopen(db)
    with (
        patch("tg_agent.cli.commands.ping.runtime.init_db", side_effect=fake_init_db),
        patch("tg_agent.cli.commands.ping.runtime.init_pool", side_effect=fake_init_pool),
        patch("tg_agent.cli.commands.ping.worker_handoff.serve_is_running", return_value=False),
        # run_due_impl imports TelegramActionService locally — the source is patched.
        patch("tg_agent.services.telegram_actions.TelegramActionService", return_value=actions),
    ):
        ping_cli.run_async(ping_cli.run_due_impl("cfg"))
    return pool


def test_cli_run_due_reports_a_failed_check_and_exits_one(cli_db, capsys):
    """#2365: a monitor whose check failed is counted in the summary, named with its
    reason on stderr, and the exit is 1. It used to be a traceback and `Checked 0
    ping monitor(s).` at exit 0; the row keeps the reason for `ping list`."""
    _seed_monitors(cli_db, CONTACT, NOBODY)

    with pytest.raises(typer.Exit) as excinfo:
        _run_due(cli_db, actions=_actions(unreadable=(NOBODY,)))

    assert excinfo.value.exit_code == 1
    captured = capsys.readouterr()
    assert "Checked 2 ping monitor(s): 1 ok, 1 failed." in captured.out
    assert f"Ping monitor #2 (phone {ACCOUNT}, dialog {NOBODY}): {NO_DIALOG}" in captured.err
    assert [monitor.error for monitor in _monitors(cli_db)] == ["", NO_DIALOG]


def test_cli_run_due_prints_one_single_line_diagnostic_with_console_logging(cli_db, capsys):
    _seed_monitors(cli_db, NOBODY)
    actions = _actions()
    actions.read_history.side_effect = ValueError("history failed\n  channel unavailable")
    service_logger = logging.getLogger("tg_agent.services.ping_monitor_service")
    console = logging.StreamHandler(sys.stderr)
    service_logger.addHandler(console)
    try:
        with pytest.raises(typer.Exit) as excinfo:
            _run_due(cli_db, actions=actions)
    finally:
        service_logger.removeHandler(console)

    assert excinfo.value.exit_code == 1
    assert capsys.readouterr().err.splitlines() == [
        f"Ping monitor #1 (phone {ACCOUNT}, dialog {NOBODY}): history failed channel unavailable"
    ]
    assert [monitor.error for monitor in _monitors(cli_db)] == ["history failed channel unavailable"]


def test_cli_run_due_clean_run_keeps_its_summary_and_exit_zero(cli_db, capsys):
    """A run without a failure is unchanged (#2365): its summary, nothing on stderr,
    no non-zero exit, the pool closed."""
    _seed_monitors(cli_db, CONTACT)

    pool = _run_due(cli_db, actions=_actions())

    captured = capsys.readouterr()
    assert captured.out.strip() == "Checked 1 ping monitor(s)."
    assert captured.err == ""
    pool.disconnect_all.assert_awaited_once()


def test_cli_list_shows_the_error_the_row_keeps(cli_db, capsys):
    """#2365: `ping list` printed a monitor whose check failed like a healthy one —
    the row stored the reason all along. A monitor without one shows `-`."""
    _seed_monitors(cli_db, CONTACT, NOBODY)
    _reopen(cli_db)
    asyncio.run(cli_db.repos.ping_monitors.update(2, error=NO_DIALOG))

    out = _run_ping_impl(lambda: ping_cli.list_impl("cfg", active_only=False), cli_db, capsys)

    lines = out.splitlines()
    assert lines[0].split()[-1] == "Error"
    rows = {line.split()[0]: line.split() for line in lines[2:]}
    assert rows["1"][7:] == ["yes", "-"]  # Active, then the Error column
    assert rows["2"][7:] == ["yes", *NO_DIALOG.split()]


# --------------------------------------------------------------------------- #
# #2340: a gateway project pings a personal dialog nobody claimed
# --------------------------------------------------------------------------- #

GW_ACCOUNT = "19000001-0000-4000-8000-000000000001"  # the gateway's id for ACCOUNT


def _run_due_in_a_gateway_project(db, *, actions, answer, account_id=GW_ACCOUNT):
    """Run `run_due_impl` without a daemon in a project bound to the shared gateway:
    the pool is a relay double whose `reply_owner.state` answers ``answer`` (the
    gateway's, or a bare ``True``/``False`` as an older build answers), and
    ``account_id`` is what the mirrored catalog holds for ACCOUNT (``None``: not an
    account of this project)."""
    relay = MagicMock()
    relay.call = AsyncMock(return_value=answer)
    pool = MagicMock(relay=relay)
    pool.disconnect_all = AsyncMock()

    async def fake_init_db(_):
        return SimpleNamespace(gateway={"project_id": "project-a"}), db

    async def fake_init_pool(_config, _db):
        return None, pool

    _reopen(db)
    with (
        patch("tg_agent.cli.commands.ping.runtime.init_db", side_effect=fake_init_db),
        patch("tg_agent.cli.commands.ping.runtime.init_pool", side_effect=fake_init_pool),
        patch("tg_agent.cli.commands.ping.worker_handoff.serve_is_running", return_value=False),
        patch("tg_agent.services.telegram_actions.TelegramActionService", return_value=actions),
        patch("tg_agent.gateway.catalog.gateway_account_id", AsyncMock(return_value=account_id)),
    ):
        ping_cli.run_async(ping_cli.run_due_impl("cfg"))
    return relay


def _silent_dialog_actions(*dialog_ids):
    """A `TelegramActionService` double: each dialog's last message is ours and 40 days
    old — due for a ping; every other dialog answers an empty history."""
    actions = MagicMock(spec=TelegramActionService)
    actions.send_message = AsyncMock()

    async def read_history(**kwargs):
        messages = (
            [DialogMessage(id=1, dialog_id=kwargs["chat_id"], out=True, date=NOW - timedelta(days=40), text="...")]
            if kwargs["chat_id"] in dialog_ids
            else []
        )
        return MessagesResult(phone=kwargs["phone"], dialog_id=kwargs["chat_id"], messages=messages)

    actions.read_history = AsyncMock(side_effect=read_history)
    return actions


def test_cli_run_due_in_a_gateway_project_pings_an_unclaimed_personal_dialog(cli_db):
    """#2340: a monitor the operator created for a dialog of the account is the
    operator's decision. Nobody ran `gateway reply-owner` for it, and the ping goes
    out: the guard judges a personal dialog by the account's grant, not by a claim."""
    _seed_monitors(cli_db, CONTACT)
    actions = _silent_dialog_actions(CONTACT)

    relay = _run_due_in_a_gateway_project(cli_db, actions=actions, answer="unclaimed")

    actions.send_message.assert_awaited_once_with(
        phone=ACCOUNT, recipient=CONTACT, text="ping", is_user=True, source="ping", ref="1"
    )
    relay.call.assert_awaited_once_with("reply_owner.state", account_id=GW_ACCOUNT, dialog_id=CONTACT)
    assert _monitors(cli_db)[0].error == ""


def test_cli_run_due_in_a_gateway_project_refuses_a_dialog_another_project_owns(cli_db):
    """The refusal that stays: the reason is on the row naming `gateway reply-owner`,
    nothing is sent, and the run itself is a clean check — not a failed one."""
    _seed_monitors(cli_db, CONTACT)
    actions = _silent_dialog_actions(CONTACT)

    _run_due_in_a_gateway_project(cli_db, actions=actions, answer="other")

    actions.send_message.assert_not_awaited()
    monitor = _monitors(cli_db)[0]
    assert monitor.error == (
        f"another project owns automatic replies in this dialog; "
        f"gateway reply-owner {ACCOUNT} {CONTACT} claims it for this project once it is released"
    )
    assert monitor.last_nudge_sent_at is None


def test_cli_run_due_in_a_gateway_project_refuses_an_unclaimed_channel(cli_db):
    """A dialog that is no personal one keeps needing the claim: nobody's channel is
    not made pingable by an unclaimed row, and the reason names the dialog's kind. A
    bare channel id is told from a user id by the dialog cache alone (#2364)."""
    _seed_account_dialogs(cli_db, dialogs=((NEWS, "channel", "News"),))
    _seed_monitors(cli_db, NEWS)
    actions = _silent_dialog_actions(NEWS)

    _run_due_in_a_gateway_project(cli_db, actions=actions, answer="unclaimed")

    actions.send_message.assert_not_awaited()
    error = _monitors(cli_db)[0].error
    assert "it is a channel" in error
    assert f"gateway reply-owner {ACCOUNT} {NEWS}" in error


def test_cli_run_due_in_a_gateway_project_refuses_a_marked_channel_by_its_form(cli_db):
    """The marked ``-100…`` form names a channel with no cache to ask: a monitor that
    predates #2364 is still not pinged, and the reason names the kind."""
    marked = -1001900000107
    _seed_monitors(cli_db, marked)
    actions = _silent_dialog_actions(marked)

    _run_due_in_a_gateway_project(cli_db, actions=actions, answer="unclaimed")

    actions.send_message.assert_not_awaited()
    assert "it is a channel" in _monitors(cli_db)[0].error


def test_cli_run_due_in_a_gateway_project_sends_nothing_where_the_history_answers_a_channel(cli_db):
    """#2340 review: a monitor on a channel's bare id — one made before #2364, or a stale
    one — names a positive number the dialog cache holds no row for, so the id's form
    says a personal dialog and the unclaimed check would pass it. But the history read
    resolves the number as the channel it is and says so with the marked id: the
    messages are not used, the gateway is not asked, and nothing goes out — the nudge
    path asks for a user, and a user under that number is somebody else."""
    bare = 2000000001
    _seed_monitors(cli_db, bare)
    actions = _silent_dialog_actions(bare)
    actions.read_history = AsyncMock(
        return_value=MessagesResult(
            phone=ACCOUNT,
            dialog_id=-1002000000001,
            dialog_type="channel",
            messages=[
                DialogMessage(id=1, dialog_id=-1002000000001, out=True, date=NOW - timedelta(days=40), text="...")
            ],
        )
    )

    relay = _run_due_in_a_gateway_project(cli_db, actions=actions, answer="unclaimed")

    actions.send_message.assert_not_awaited()
    relay.call.assert_not_awaited()
    assert _monitors(cli_db)[0].error == (
        f"the history of dialog {bare} was read as a channel (-1002000000001), not as the personal "
        "dialog the monitor names: a ping goes to a user alone; `ping delete 1` removes the monitor"
    )


def test_cli_run_due_in_a_gateway_project_names_an_account_the_catalog_does_not_hold(cli_db):
    """The account is not one this gateway project was granted: the refusal names it,
    and the gateway is not asked — it could answer nothing about a foreign account."""
    _seed_monitors(cli_db, CONTACT)
    actions = _silent_dialog_actions(CONTACT)

    relay = _run_due_in_a_gateway_project(cli_db, actions=actions, answer="unclaimed", account_id=None)

    actions.send_message.assert_not_awaited()
    relay.call.assert_not_awaited()
    assert _monitors(cli_db)[0].error == f"account {ACCOUNT} is not an account of this gateway project"


def test_cli_run_due_in_a_gateway_project_does_not_blame_another_project_for_an_older_gateway(cli_db):
    """A gateway of an older build answers a bare `False` for both refusals: the row
    says this project does not own automatic replies there and names the claim —
    it does not assert another project's ownership the answer cannot vouch for."""
    _seed_monitors(cli_db, CONTACT)
    actions = _silent_dialog_actions(CONTACT)

    _run_due_in_a_gateway_project(cli_db, actions=actions, answer=False)

    actions.send_message.assert_not_awaited()
    error = _monitors(cli_db)[0].error
    assert "does not own automatic replies" in error
    assert "another project" not in error
    assert f"gateway reply-owner {ACCOUNT} {CONTACT}" in error


def test_cli_run_due_in_a_gateway_project_pings_when_an_older_gateway_says_owner(cli_db):
    """#2340 review: a legacy gateway answers the bare bool, and ``True`` is
    ownership — a valid owner used to get the fallback refusal after the client
    alone was upgraded. Both boolean results are pinned: ``True`` pings."""
    _seed_monitors(cli_db, CONTACT)
    actions = _silent_dialog_actions(CONTACT)

    _run_due_in_a_gateway_project(cli_db, actions=actions, answer=True)

    actions.send_message.assert_awaited_once_with(
        phone=ACCOUNT, recipient=CONTACT, text="ping", is_user=True, source="ping", ref="1"
    )
    assert _monitors(cli_db)[0].error == ""
