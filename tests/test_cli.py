"""CLI smoke tests — every command exercised via run(args) with mocked runtime."""

from __future__ import annotations

import argparse
import asyncio
import json
import subprocess
import sys
from datetime import datetime, timezone
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
import typer

from tests.helpers import cli_add_channel as _add_channel
from tests.helpers import cli_ns as _ns
from tests.helpers import fake_tg_tui_modules
from tg_agent.config import AppConfig
from tg_agent.database import Database
from tg_agent.models import Account, CollectionTaskStatus, Message

NOW = datetime(2025, 1, 1, 12, 0, 0, tzinfo=timezone.utc)
pytestmark = pytest.mark.aiosqlite_serial


@pytest.fixture
def cli_env_with_pool(cli_env):
    """Additionally patch runtime.init_pool to return a pool with no clients."""
    fake_pool = AsyncMock()
    fake_pool.clients = {}
    fake_pool.disconnect_all = AsyncMock()

    async def fake_init_pool(config, db, **_kwargs):
        from tg_shared.auth import TelegramAuth

        return TelegramAuth(0, ""), fake_pool

    with patch("tg_agent.cli.runtime.init_pool", side_effect=fake_init_pool):
        yield cli_env


def _add_account(db: Database, phone: str = "+70001112233") -> int:
    return asyncio.run(db.add_account(Account(phone=phone, session_string="sess")))



def _add_message(db: Database, channel_id: int = 100, message_id: int = 1, text: str = "hello"):
    asyncio.run(
        db.insert_message(
            Message(channel_id=channel_id, message_id=message_id, text=text, date=NOW)
        )
    )


def _query_db(db, sql: str, params: tuple = ()) -> list[dict]:
    """Read DB state after cli run() has closed the aiosqlite connection."""
    import sqlite3

    conn = sqlite3.connect(db._db_path)
    conn.row_factory = sqlite3.Row
    try:
        return [dict(r) for r in conn.execute(sql, params).fetchall()]
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# account
# ---------------------------------------------------------------------------


class TestCLIAccount:
    def test_toggle(self, cli_env, capsys):
        pk = _add_account(cli_env)
        from tg_agent.cli.commands.account import run

        run(_ns(account_action="toggle", id=pk))
        assert "active=False" in capsys.readouterr().out

    def test_toggle_not_found(self, cli_env, capsys):
        from tg_agent.cli.commands.account import run

        with pytest.raises(typer.Exit) as excinfo:
            run(_ns(account_action="toggle", id=999))
        assert excinfo.value.exit_code == 1
        assert "not found" in capsys.readouterr().err

    def test_delete(self, cli_env, capsys):
        pk = _add_account(cli_env)
        from tg_agent.cli.commands.account import run

        run(_ns(account_action="delete", id=pk))
        assert "Deleted" in capsys.readouterr().out

    def test_delete_not_found(self, cli_env, capsys):
        from tg_agent.cli.commands.account import run

        with pytest.raises(typer.Exit) as excinfo:
            run(_ns(account_action="delete", id=999))
        assert excinfo.value.exit_code == 1
        assert "not found" in capsys.readouterr().err

    def test_delete_notification_account_with_notify_to(self, cli_env, capsys):
        pk = _add_account(cli_env, phone="+70001112233")
        _add_account(cli_env, phone="+70001112234")
        _add_account(cli_env, phone="+70001112235")
        asyncio.run(cli_env.set_setting("notification_account_phone", "+70001112233"))
        from tg_agent.cli.commands.account import run

        run(_ns(account_action="delete", id=pk, notify_to="+70001112235"))
        out = capsys.readouterr().out
        assert "Deleted" in out
        assert "переназначены на +70001112235" in out
        rows = _query_db(
            cli_env, "SELECT value FROM settings WHERE key=?", ("notification_account_phone",)
        )
        assert rows[0]["value"] == "+70001112235"

    def test_delete_notification_account_auto_single_remaining(self, cli_env, capsys):
        pk = _add_account(cli_env, phone="+70001112233")
        _add_account(cli_env, phone="+70001112234")
        asyncio.run(cli_env.set_setting("notification_account_phone", "+70001112233"))
        from tg_agent.cli.commands.account import run

        run(_ns(account_action="delete", id=pk))
        out = capsys.readouterr().out
        assert "Deleted" in out
        assert "переназначены на +70001112234" in out
        rows = _query_db(
            cli_env, "SELECT value FROM settings WHERE key=?", ("notification_account_phone",)
        )
        assert rows[0]["value"] == "+70001112234"

    def test_delete_notification_account_clears_without_choice(self, cli_env, capsys):
        """Non-TTY, several remaining, no --notify-to: setting falls back to Primary."""
        pk = _add_account(cli_env, phone="+70001112233")
        _add_account(cli_env, phone="+70001112234")
        _add_account(cli_env, phone="+70001112235")
        asyncio.run(cli_env.set_setting("notification_account_phone", "+70001112233"))
        from tg_agent.cli.commands.account import run

        with patch("sys.stdin") as stdin_mock:
            stdin_mock.isatty.return_value = False
            run(_ns(account_action="delete", id=pk))
        out = capsys.readouterr().out
        assert "Deleted" in out
        assert "сброшен" in out
        rows = _query_db(
            cli_env, "SELECT value FROM settings WHERE key=?", ("notification_account_phone",)
        )
        assert rows[0]["value"] == ""

    def test_delete_notification_account_invalid_notify_to_aborts(self, cli_env, capsys):
        pk = _add_account(cli_env, phone="+70001112233")
        _add_account(cli_env, phone="+70001112234")
        asyncio.run(cli_env.set_setting("notification_account_phone", "+70001112233"))
        from tg_agent.cli.commands.account import run

        with pytest.raises(typer.Exit):
            run(_ns(account_action="delete", id=pk, notify_to="+9999"))
        captured = capsys.readouterr()
        assert "ERROR" in captured.err
        assert "не удалён" in captured.err
        assert captured.out == ""
        rows = _query_db(cli_env, "SELECT COUNT(*) AS cnt FROM accounts WHERE id=?", (pk,))
        assert rows[0]["cnt"] == 1
        rows = _query_db(
            cli_env, "SELECT value FROM settings WHERE key=?", ("notification_account_phone",)
        )
        assert rows[0]["value"] == "+70001112233"

    def test_delete_notification_account_interactive_prompt(self, cli_env, capsys):
        pk = _add_account(cli_env, phone="+70001112233")
        _add_account(cli_env, phone="+70001112234")
        _add_account(cli_env, phone="+70001112235")
        asyncio.run(cli_env.set_setting("notification_account_phone", "+70001112233"))
        from tg_agent.cli.commands.account import run

        with (
            patch("sys.stdin") as stdin_mock,
            patch("builtins.input", return_value="2"),
        ):
            stdin_mock.isatty.return_value = True
            run(_ns(account_action="delete", id=pk))
        out = capsys.readouterr().out
        assert "Deleted" in out
        assert "переназначены на +70001112235" in out
        rows = _query_db(
            cli_env, "SELECT value FROM settings WHERE key=?", ("notification_account_phone",)
        )
        assert rows[0]["value"] == "+70001112235"

    def test_delete_notification_account_prompt_eof_falls_back(self, cli_env, capsys):
        """Ctrl-D in the interactive prompt applies the auto-rule instead of crashing."""
        pk = _add_account(cli_env, phone="+70001112233")
        _add_account(cli_env, phone="+70001112234")
        _add_account(cli_env, phone="+70001112235")
        asyncio.run(cli_env.set_setting("notification_account_phone", "+70001112233"))
        from tg_agent.cli.commands.account import run

        with (
            patch("sys.stdin") as stdin_mock,
            patch("builtins.input", side_effect=EOFError),
        ):
            stdin_mock.isatty.return_value = True
            run(_ns(account_action="delete", id=pk))
        out = capsys.readouterr().out
        assert "Deleted" in out
        assert "сброшен" in out
        rows = _query_db(
            cli_env, "SELECT value FROM settings WHERE key=?", ("notification_account_phone",)
        )
        assert rows[0]["value"] == ""

    def test_info_shows_live_account_profile(self, cli_env_with_pool, capsys):
        """account info: shows connected account profile diagnostics."""
        from tg_agent.models import TelegramUserInfo

        db = cli_env_with_pool
        phone = "+10009998877"
        _add_account(db, phone=phone)

        user_info = TelegramUserInfo(
            phone=phone,
            first_name="Alice",
            last_name="Smith",
            username="alice",
            is_primary=True,
        )

        fake_pool = AsyncMock(
            clients={phone: MagicMock()},
            get_users_info=AsyncMock(return_value=[user_info]),
            disconnect_all=AsyncMock(),
        )
        init_pool_mock = AsyncMock(return_value=(MagicMock(), fake_pool))
        with patch("tg_agent.cli.runtime.init_pool", new=init_pool_mock):
            from tg_agent.cli.commands.account import run

            run(_ns(account_action="info", phone=None))

        out = capsys.readouterr().out
        assert phone in out
        assert "Alice Smith" in out
        assert "@alice" in out
        assert "Live Telegram accounts (1)" in out

    def test_info_filter_by_phone(self, cli_env_with_pool, capsys):
        """account info --phone: only shows matching account."""
        from tg_agent.models import TelegramUserInfo

        db = cli_env_with_pool
        phone1 = "+10009998877"
        phone2 = "+10001112233"
        _add_account(db, phone=phone1)
        _add_account(db, phone=phone2)

        users = [
            TelegramUserInfo(phone=phone1, first_name="Alice"),
            TelegramUserInfo(phone=phone2, first_name="Bob"),
        ]

        fake_pool = AsyncMock(
            clients={phone1: MagicMock(), phone2: MagicMock()},
            get_users_info=AsyncMock(return_value=users),
            disconnect_all=AsyncMock(),
        )
        init_pool_mock = AsyncMock(return_value=(MagicMock(), fake_pool))
        with patch("tg_agent.cli.runtime.init_pool", new=init_pool_mock):
            from tg_agent.cli.commands.account import run

            run(_ns(account_action="info", phone=phone1))

        out = capsys.readouterr().out
        assert phone1 in out
        assert phone2 not in out
        assert init_pool_mock.await_args is not None
        assert init_pool_mock.await_args.kwargs == {"phones": (phone1,)}

    def test_info_no_connected_accounts(self, cli_env_with_pool, capsys):
        """account info: prints shared no-live-profile diagnostics."""
        fake_pool = AsyncMock(
            clients={},
            get_users_info=AsyncMock(return_value=[]),
            disconnect_all=AsyncMock(),
        )
        init_pool_mock = AsyncMock(return_value=(MagicMock(), fake_pool))
        with patch("tg_agent.cli.runtime.init_pool", new=init_pool_mock):
            from tg_agent.cli.commands.account import run

            run(_ns(account_action="info", phone=None))

        assert "Live Telegram accounts not found" in capsys.readouterr().out

    def test_info_connected_runtime_with_empty_profiles(self, cli_env_with_pool, capsys):
        """account info does not treat connected phones as disconnected when profile fetch is empty."""
        phone = "+10009998877"
        _add_account(cli_env_with_pool, phone=phone)
        fake_pool = AsyncMock(
            clients={phone: MagicMock()},
            get_users_info=AsyncMock(return_value=[]),
            disconnect_all=AsyncMock(),
        )
        init_pool_mock = AsyncMock(return_value=(MagicMock(), fake_pool))
        with patch("tg_agent.cli.runtime.init_pool", new=init_pool_mock):
            from tg_agent.cli.commands.account import run

            run(_ns(account_action="info", phone=None))

        out = capsys.readouterr().out
        assert "Runtime connected phones" in out
        assert phone in out
        assert "do not treat this as disconnected" in out

    def test_flood_status_no_flood(self, cli_env, capsys):
        _add_account(cli_env, phone="+10001112233")
        from tg_agent.cli.commands.account import run

        run(_ns(account_action="flood-status"))
        out = capsys.readouterr().out
        assert "+10001112233" in out
        assert "OK" in out

    def test_flood_status_with_flood(self, cli_env, capsys):
        import re
        from datetime import datetime, timedelta, timezone

        phone = "+10001112244"
        _add_account(cli_env, phone=phone)
        until = datetime.now(timezone.utc) + timedelta(seconds=300)
        asyncio.run(cli_env.update_account_flood(phone, until))
        from tg_agent.cli.commands.account import run

        run(_ns(account_action="flood-status"))
        out = capsys.readouterr().out
        assert phone in out
        assert re.search(r"\d+s", out)

    def test_flood_status_no_accounts(self, cli_env, capsys):
        from tg_agent.cli.commands.account import run

        run(_ns(account_action="flood-status"))
        assert "No accounts found." in capsys.readouterr().out

    def test_flood_clear(self, cli_env, capsys):
        from datetime import datetime, timedelta, timezone

        phone = "+10001112255"
        _add_account(cli_env, phone=phone)
        until = datetime.now(timezone.utc) + timedelta(seconds=120)
        asyncio.run(cli_env.update_account_flood(phone, until))
        from tg_agent.cli.commands.account import run

        run(_ns(account_action="flood-clear", phone=phone))
        assert "cleared" in capsys.readouterr().out

    def test_flood_clear_not_found(self, cli_env, capsys):
        from tg_agent.cli.commands.account import run

        with pytest.raises(typer.Exit) as excinfo:
            run(_ns(account_action="flood-clear", phone="+19990000000"))
        assert excinfo.value.exit_code == 1
        assert "not found" in capsys.readouterr().err


# ---------------------------------------------------------------------------
# channel (DB-only)
# ---------------------------------------------------------------------------


class TestCLIChannelDB:
    def test_delete(self, cli_env, capsys):
        pk = _add_channel(cli_env, channel_id=200, title="DelCh")
        from tg_agent.cli.commands.channel import run

        run(_ns(channel_action="delete", identifier=str(pk)))
        assert "Deleted" in capsys.readouterr().out

    def test_toggle(self, cli_env, capsys):
        pk = _add_channel(cli_env, channel_id=201, title="TogCh")
        from tg_agent.cli.commands.channel import run

        run(_ns(channel_action="toggle", identifier=str(pk)))
        assert "active=" in capsys.readouterr().out

    def test_toggle_not_found(self, cli_env, capsys):
        from tg_agent.cli.commands.channel import run

        # A missing target is a failure: exit 1, the reason on stderr (#1933).
        with pytest.raises(typer.Exit) as excinfo:
            run(_ns(channel_action="toggle", identifier="99999"))
        assert excinfo.value.exit_code == 1
        assert "not found" in capsys.readouterr().err


# ---------------------------------------------------------------------------
# channel (pool-requiring)
# ---------------------------------------------------------------------------


class TestCLIChannelPool:
    @pytest.mark.parametrize(
        ("impl", "kwargs"),
        [
            ("add_impl", {"identifier": "@testchan"}),
            ("import_impl", {"source": "@a,@b"}),
            ("refresh_types_impl", {}),
            ("refresh_meta_impl", {"all_channels": True, "identifier": None}),
            ("refresh_card_impl", {"all_channels": True, "identifier": None}),
            ("add_bulk_impl", {"phone": "+10000000001", "dialog_ids": "1,2"}),
            ("probe_impl", {"identifier": "@testchan"}),
            ("collect_impl", {"identifier": "99999", "full": False}),
        ],
    )
    def test_no_clients_is_a_refusal(self, impl, kwargs, cli_env_with_pool, capsys):
        """#1965: the reason goes to stderr and the command exits 1 — not to the log with exit 0."""
        from tg_agent.cli.commands import channel

        with pytest.raises(typer.Exit) as excinfo:
            asyncio.run(getattr(channel, impl)("config.yaml", **kwargs))
        assert excinfo.value.exit_code == 1
        captured = capsys.readouterr()
        assert "No connected accounts" in captured.err
        assert "No connected accounts" not in captured.out

    def test_stats_no_args(self, cli_env_with_pool, capsys, caplog):
        from tg_agent.cli.commands.channel import run

        # stats_impl no longer opens a pool (#1569) — it just asks for a target (#1965).
        with pytest.raises(typer.Exit):
            run(_ns(channel_action="stats", identifier=None, all=False))
        assert "Specify a channel identifier or use --all" in capsys.readouterr().err

    def test_import_no_identifiers(self, cli_env_with_pool, capsys):
        from tg_agent.cli.commands.channel import run

        with pytest.raises(typer.Exit):
            run(_ns(channel_action="import", source=""))
        assert "No identifiers found" in capsys.readouterr().err

    def test_import_source_over_filename_limit_parses_as_a_list(self):
        """#2137: a list longer than the filesystem name limit is parsed, not a
        traceback — os.stat inside is_file() must not leak ENAMETOOLONG."""
        from tg_agent.cli.commands.channel import _parse_channel_import_source

        source = ",".join(f"-1000000000{i}" for i in range(24))
        assert len(source) > 255
        assert _parse_channel_import_source(source) == source.split(",")

    def test_import_source_from_a_file_still_parses_the_file(self, tmp_path):
        from tg_agent.cli.commands.channel import _parse_channel_import_source

        source = tmp_path / "ids.txt"
        source.write_text("@durov, @telegram\n@somechannel", encoding="utf-8")
        assert _parse_channel_import_source(str(source)) == [
            "@durov",
            "@telegram",
            "@somechannel",
        ]


class TestCLIChannelRefusals:
    """#1965: a refusal or a miss in ``channel`` is a reason on stderr with exit 1."""

    @pytest.fixture
    def pool_with_client(self):
        pool = AsyncMock()
        pool.clients = {"+70001112233": MagicMock()}
        pool.disconnect_all = AsyncMock()

        async def fake_init_pool(config, db, **_kwargs):
            from tg_shared.auth import TelegramAuth

            return TelegramAuth(0, ""), pool

        with patch("tg_agent.cli.runtime.init_pool", side_effect=fake_init_pool):
            yield pool

    @pytest.mark.parametrize(
        ("resolve", "fragment"),
        [
            ({"return_value": None}, "Could not resolve channel: @missing"),
            ({"side_effect": RuntimeError("no_client")}, "No connected accounts"),
        ],
    )
    def test_add_names_why_nothing_was_added(
        self, resolve, fragment, cli_env, pool_with_client, capsys
    ):
        from tg_agent.cli.commands.channel import add_impl

        pool_with_client.resolve_channel = AsyncMock(**resolve)
        with pytest.raises(typer.Exit) as excinfo:
            asyncio.run(add_impl("config.yaml", identifier="@missing"))
        assert excinfo.value.exit_code == 1
        captured = capsys.readouterr()
        assert fragment in captured.err
        assert captured.out == ""

    def test_reject_outside_the_queue(self, cli_env, capsys):
        from tg_agent.cli.commands.channel import reject_impl

        with pytest.raises(typer.Exit) as excinfo:
            asyncio.run(reject_impl("config.yaml", identifier="99999"))
        assert excinfo.value.exit_code == 1
        assert "is not in the approval queue" in capsys.readouterr().err

    def test_import_names_the_count_it_could_not_add(
        self, cli_env, pool_with_client, capsys
    ):
        from tg_agent.cli.commands.channel import import_impl

        pool_with_client.resolve_channel = AsyncMock(return_value=None)
        with pytest.raises(typer.Exit) as excinfo:
            asyncio.run(import_impl("config.yaml", source="@a,@b"))
        assert excinfo.value.exit_code == 1
        captured = capsys.readouterr()
        assert "Failed: 2" in captured.out
        assert "2 of 2 channel(s) could not be imported." in captured.err

    @pytest.mark.parametrize(
        ("kwargs", "fragment"),
        [
            (
                {"all_channels": True, "identifier": None, "max_channels": 0},
                "--max-channels must be a positive integer",
            ),
            (
                {"all_channels": False, "identifier": None, "max_channels": None},
                "Specify a channel identifier or use --all",
            ),
        ],
    )
    def test_stats_refuses_the_request(self, kwargs, fragment, cli_env, capsys):
        from tg_agent.cli.commands.channel import stats_impl

        with pytest.raises(typer.Exit) as excinfo:
            asyncio.run(stats_impl("config.yaml", **kwargs))
        assert excinfo.value.exit_code == 1
        assert fragment in capsys.readouterr().err

    @pytest.mark.parametrize("impl", ["refresh_meta_impl", "refresh_card_impl"])
    def test_refresh_needs_a_target(self, impl, cli_env, pool_with_client, capsys):
        from tg_agent.cli.commands import channel

        with pytest.raises(typer.Exit) as excinfo:
            asyncio.run(getattr(channel, impl)("config.yaml", all_channels=False, identifier=None))
        assert excinfo.value.exit_code == 1
        assert "Please provide --all or a channel identifier" in capsys.readouterr().err

    def test_add_bulk_names_an_account_that_is_not_connected(
        self, cli_env, pool_with_client, capsys
    ):
        from tg_agent.cli.commands.channel import add_bulk_impl

        with pytest.raises(typer.Exit) as excinfo:
            asyncio.run(add_bulk_impl("config.yaml", phone="+19999999999", dialog_ids="1"))
        assert excinfo.value.exit_code == 1
        assert "Account +19999999999 not connected." in capsys.readouterr().err

    @pytest.mark.parametrize(
        ("dialog_ids", "fragment"),
        [("abc", "Invalid dialog ID: 'abc'"), (",", "No valid dialog IDs provided.")],
    )
    def test_add_bulk_refuses_ids_that_do_not_parse(
        self, dialog_ids, fragment, cli_env, pool_with_client, capsys
    ):
        from tg_agent.cli.commands.channel import add_bulk_impl

        with pytest.raises(typer.Exit) as excinfo:
            asyncio.run(
                add_bulk_impl("config.yaml", phone="+70001112233", dialog_ids=dialog_ids)
            )
        assert excinfo.value.exit_code == 1
        assert fragment in capsys.readouterr().err

    def test_collect_on_a_filtered_channel_is_still_queued(self, cli_env, capsys):
        """An explicit ``channel collect`` forces the channel: the task is queued,
        nothing on stderr, exit 0 — only ``collect --channel-id`` refuses a filtered
        channel. Real service, no mock: the refusal this replaces could not be
        reached (#1965 review)."""
        from tg_agent.cli.commands import channel

        pk = _add_channel(cli_env, channel_id=300, title="Filtered")
        asyncio.run(cli_env.set_channel_filtered(pk, True, origin="human"))
        asyncio.run(channel._handoff_collect_to_worker(cli_env, identifier="300", full=False, wait=False))
        captured = capsys.readouterr()
        assert "поставлена в очередь воркера ('Filtered')" in captured.out
        assert captured.err == ""
        tasks = asyncio.run(cli_env.get_collection_tasks(limit=50))
        assert [task.channel_id for task in tasks] == [300]

    def test_add_bulk_names_the_ids_that_are_not_in_the_dialogs(
        self, cli_env, pool_with_client, capsys
    ):
        from tg_agent.cli.commands.channel import add_bulk_impl

        pool_with_client.fetch_channel_meta = AsyncMock(return_value=None)
        asyncio.run(
            cli_env.repos.dialog_cache.replace_dialogs(
                "+70001112233",
                [{"channel_id": 1, "title": "One", "username": None, "channel_type": "channel"}],
            )
        )
        with pytest.raises(typer.Exit) as excinfo:
            asyncio.run(add_bulk_impl("config.yaml", phone="+70001112233", dialog_ids="1,2"))
        assert excinfo.value.exit_code == 1
        captured = capsys.readouterr()
        assert "Added: 1, Skipped: 0, Failed: 1" in captured.out
        assert "1 of 2 dialog id(s) are not in this account's dialogs." in captured.err

    def test_add_bulk_adds_a_repeated_dialog_once(self, cli_env, pool_with_client, capsys):
        """#2354: a dialog named twice in ``--dialog-ids`` is one channel asked
        for — added once and counted once, not "added" and then "skipped" as if
        it had been in the base before the run."""
        from tg_agent.cli.commands.channel import add_bulk_impl

        pool_with_client.fetch_channel_meta = AsyncMock(return_value=None)
        asyncio.run(
            cli_env.repos.dialog_cache.replace_dialogs(
                "+70001112233",
                [{"channel_id": 1, "title": "One", "username": None, "channel_type": "channel"}],
            )
        )
        with patch.object(cli_env, "add_channel", wraps=cli_env.add_channel) as add_channel:
            asyncio.run(add_bulk_impl("config.yaml", phone="+70001112233", dialog_ids="1,1"))
        captured = capsys.readouterr()
        assert "Added: 1, Skipped: 0, Failed: 0" in captured.out
        assert captured.err == ""
        assert add_channel.call_count == 1

    def test_add_bulk_names_a_repeated_missing_dialog_once(
        self, cli_env, pool_with_client, capsys
    ):
        """The miss is one miss as well (#2354): ``1 of 1``, not ``2 of 2``."""
        from tg_agent.cli.commands.channel import add_bulk_impl

        pool_with_client.fetch_channel_meta = AsyncMock(return_value=None)
        asyncio.run(
            cli_env.repos.dialog_cache.replace_dialogs(
                "+70001112233",
                [{"channel_id": 1, "title": "One", "username": None, "channel_type": "channel"}],
            )
        )
        with pytest.raises(typer.Exit) as excinfo:
            asyncio.run(add_bulk_impl("config.yaml", phone="+70001112233", dialog_ids="2,2"))
        assert excinfo.value.exit_code == 1
        captured = capsys.readouterr()
        assert "Added: 0, Skipped: 0, Failed: 1" in captured.out
        assert "1 of 1 dialog id(s) are not in this account's dialogs." in captured.err

    def test_add_bulk_takes_a_marked_channel_id(
        self, cli_env, pool_with_client, capsys
    ):
        """#2336: a marked ``-100<bare>`` dialog id — the form `dialogs join-status`
        prints — finds the bare-positive dialog cache row and is added."""
        from tg_agent.cli.commands.channel import add_bulk_impl

        pool_with_client.fetch_channel_meta = AsyncMock(return_value=None)
        asyncio.run(
            cli_env.repos.dialog_cache.replace_dialogs(
                "+70001112233",
                [{"channel_id": 1900182000, "title": "Marked", "username": None, "channel_type": "channel"}],
            )
        )
        asyncio.run(add_bulk_impl("config.yaml", phone="+70001112233", dialog_ids="-1001900182000"))
        captured = capsys.readouterr()
        assert "OK: Marked (1900182000)" in captured.out
        assert "Added: 1, Skipped: 0, Failed: 0" in captured.out
        assert captured.err == ""

    @pytest.mark.parametrize(
        ("channel_type", "title"),
        [("dm", "A Person"), ("group", "A Chat")],
    )
    def test_add_bulk_refuses_a_marked_id_whose_number_is_another_peer(
        self, cli_env, pool_with_client, capsys, channel_type, title
    ):
        """#2337 review: a marked ``-100…`` id is always a channel/supergroup. With
        only a DM — or a legacy basic group — numbered the same in the cache, the
        marked id names a channel the cache does not hold: that row is a
        different peer, nothing is imported and no stats are queued."""
        from tg_agent.cli.commands.channel import add_bulk_impl

        pool_with_client.fetch_channel_meta = AsyncMock(return_value=None)
        asyncio.run(
            cli_env.repos.dialog_cache.replace_dialogs(
                "+70001112233",
                [{"channel_id": 107, "title": title, "username": None, "channel_type": channel_type}],
            )
        )
        with pytest.raises(typer.Exit) as excinfo:
            asyncio.run(
                add_bulk_impl("config.yaml", phone="+70001112233", dialog_ids="-1000000000107")
            )
        assert excinfo.value.exit_code == 1
        captured = capsys.readouterr()
        assert "SKIP: -1000000000107 — not found in dialogs" in captured.out
        assert "Added: 0, Skipped: 0, Failed: 1" in captured.out
        # Nothing was written: the persist path (its metadata fetch) never ran.
        pool_with_client.fetch_channel_meta.assert_not_awaited()

    def test_add_bulk_does_not_import_a_channel_under_a_basic_group_id(
        self, cli_env, pool_with_client, capsys
    ):
        """#2382 review, the other direction: an unmarked ``-<n>`` is a basic
        group's id — a CHANNEL cached under the same number is another peer. It is
        not imported and no stats are queued for it."""
        from tg_agent.cli.commands.channel import add_bulk_impl

        pool_with_client.fetch_channel_meta = AsyncMock(return_value=None)
        asyncio.run(
            cli_env.repos.dialog_cache.replace_dialogs(
                "+70001112233",
                [{"channel_id": 107, "title": "A Channel", "username": None, "channel_type": "channel"}],
            )
        )
        with pytest.raises(typer.Exit) as excinfo:
            asyncio.run(add_bulk_impl("config.yaml", phone="+70001112233", dialog_ids="-107"))
        assert excinfo.value.exit_code == 1
        captured = capsys.readouterr()
        assert "SKIP: -107 — not found in dialogs" in captured.out
        assert "Added: 0, Skipped: 0, Failed: 1" in captured.out
        # Nothing was written: the persist path (its metadata fetch) never ran.
        pool_with_client.fetch_channel_meta.assert_not_awaited()

    def test_add_bulk_takes_a_basic_group_by_its_own_negative_id(
        self, cli_env, pool_with_client, capsys
    ):
        """#2337 review, the control: a basic group's own ``-<n>`` id is not a
        marked one — it names the group the cache holds, and the group is added."""
        from tg_agent.cli.commands.channel import add_bulk_impl

        pool_with_client.fetch_channel_meta = AsyncMock(return_value=None)
        asyncio.run(
            cli_env.repos.dialog_cache.replace_dialogs(
                "+70001112233",
                [{"channel_id": 107, "title": "A Chat", "username": None, "channel_type": "group"}],
            )
        )
        asyncio.run(add_bulk_impl("config.yaml", phone="+70001112233", dialog_ids="-107"))
        captured = capsys.readouterr()
        assert "OK: A Chat (107)" in captured.out
        assert "Added: 1, Skipped: 0, Failed: 0" in captured.out
        assert captured.err == ""

    def test_add_bulk_accepts_the_marked_dialog_id(
        self, cli_env, pool_with_client, capsys
    ):
        """#2358: a dialog id in Telegram's marked ``-100<bare>`` spelling names the
        dialog the cache keeps under the bare id; it used to be a SKIP/Failed."""
        from tg_agent.cli.commands.channel import add_bulk_impl

        pool_with_client.fetch_channel_meta = AsyncMock(return_value=None)
        asyncio.run(
            cli_env.repos.dialog_cache.replace_dialogs(
                "+70001112233",
                [{"channel_id": 1001900192, "title": "One", "username": None, "channel_type": "channel"}],
            )
        )
        asyncio.run(add_bulk_impl("config.yaml", phone="+70001112233", dialog_ids="-1001001900192"))
        captured = capsys.readouterr()
        assert "Added: 1, Skipped: 0, Failed: 0" in captured.out
        assert captured.err == ""
        # The command closed the store it was given; reopen it to read the row back.
        if cli_env._connection.db is None:
            asyncio.run(cli_env.initialize())
        stored = asyncio.run(cli_env.get_channels())
        assert [ch.channel_id for ch in stored] == [1001900192]

    @pytest.mark.parametrize(
        ("task", "fragment"),
        [
            (None, "исчезла из очереди"),
            (
                MagicMock(status=CollectionTaskStatus.FAILED, error="boom", note=None),
                "завершилась ошибкой: boom",
            ),
            (
                MagicMock(status=CollectionTaskStatus.FAILED, error=None, note=None),
                "завершилась ошибкой: причина не записана",
            ),
            (MagicMock(status=CollectionTaskStatus.CANCELLED, error=None, note=None), "отменена"),
            (MagicMock(status=CollectionTaskStatus.RUNNING, error=None, note=None), "всё ещё в статусе"),
        ],
    )
    def test_collect_wait_reports_a_task_that_did_not_complete(
        self, task, fragment, cli_env, capsys
    ):
        from tg_agent.cli.commands import channel

        cli_env.get_collection_task = AsyncMock(return_value=task)
        with patch.object(channel, "_HANDOFF_WAIT_TIMEOUT_SEC", 0), pytest.raises(typer.Exit) as excinfo:
            asyncio.run(channel._wait_for_task(cli_env, 1))
        assert excinfo.value.exit_code == 1
        assert fragment in capsys.readouterr().err

    def test_collect_wait_on_a_completed_task_exits_0(self, cli_env, capsys):
        from tg_agent.cli.commands import channel

        task = MagicMock(status=CollectionTaskStatus.COMPLETED, error=None, note=None, messages_collected=5)
        cli_env.get_collection_task = AsyncMock(return_value=task)
        asyncio.run(channel._wait_for_task(cli_env, 1))
        captured = capsys.readouterr()
        assert "Собрано 5 сообщений." in captured.out
        assert captured.err == ""


class TestCLIChannelAddBulkDialogTypes:
    """#2318: ``channel add-bulk`` adds what ``channel add`` adds — a dialog that is
    neither a channel nor a group (a private chat, a bot, Saved Messages) is
    skipped by name and leaves no row and no stats task; a dialog the cache
    marks deactivated is added the way ``channel add`` adds it."""

    PHONE = "+70001112233"
    CHANNEL_ID = 1900000107
    BOT_ID = 2900000103
    SERVICE_ID = 777000
    OWN_ID = 900000001

    @pytest.fixture
    def pool_with_client(self):
        pool = AsyncMock()
        pool.clients = {self.PHONE: MagicMock()}
        pool.disconnect_all = AsyncMock()
        pool.fetch_channel_meta = AsyncMock(return_value=None)

        async def fake_init_pool(config, db, **_kwargs):
            from tg_shared.auth import TelegramAuth

            return TelegramAuth(0, ""), pool

        with patch("tg_agent.cli.runtime.init_pool", side_effect=fake_init_pool):
            yield pool

    def _dialogs(self):
        return [
            {
                "channel_id": self.CHANNEL_ID,
                "title": "Synthetic Channel",
                "username": "synthetic_channel_2318",
                "channel_type": "channel",
                "deactivate": False,
            },
            {"channel_id": self.BOT_ID, "title": "Synthetic Bot", "username": None, "channel_type": "bot"},
            {"channel_id": self.SERVICE_ID, "title": "Telegram", "username": None, "channel_type": "dm"},
            {"channel_id": self.OWN_ID, "title": "Saved", "username": None, "channel_type": "saved"},
        ]

    def _add_bulk(self, cli_env, dialogs, dialog_ids):
        """Seed the account's dialog cache, run ``channel add-bulk`` and read back
        what it left: (exit code, channel ids of the rows, stats task channel ids).
        The command closes the database on its way out, so the file is read
        directly."""
        from tg_agent.cli.commands.channel import add_bulk_impl

        asyncio.run(cli_env.repos.dialog_cache.replace_dialogs(self.PHONE, dialogs))
        try:
            asyncio.run(add_bulk_impl("config.yaml", phone=self.PHONE, dialog_ids=dialog_ids))
        except typer.Exit as exc:
            exit_code = exc.exit_code
        else:
            exit_code = 0
        rows = _query_db(cli_env, "SELECT channel_id FROM channels ORDER BY channel_id")
        stats_ids = sorted(
            cid
            for row in _query_db(
                cli_env, "SELECT payload FROM collection_tasks WHERE task_type = 'stats_all'"
            )
            for cid in json.loads(row["payload"])["channel_ids"]
        )
        return exit_code, [row["channel_id"] for row in rows], stats_ids

    @pytest.mark.parametrize(
        ("dialog_id", "channel_type"),
        [
            (2900000103, "bot"),
            (777000, "dm"),
            (900000001, "saved"),
        ],
    )
    def test_a_dialog_that_is_no_channel_or_group_is_skipped_by_name(
        self, dialog_id, channel_type, cli_env, pool_with_client, capsys
    ):
        """A bot, a service chat and Saved Messages are in the dialogs but are
        not tracked: each is a SKIP line naming its type, no row, no stats task,
        and the channel asked for beside them is added."""
        exit_code, channel_ids, stats_ids = self._add_bulk(
            cli_env, self._dialogs(), f"{self.CHANNEL_ID},{dialog_id}"
        )
        captured = capsys.readouterr()
        assert f"SKIP: {dialog_id} — not a channel or group ({channel_type})" in captured.out
        assert f"OK: Synthetic Channel ({self.CHANNEL_ID})" in captured.out
        assert "Added: 1, Skipped: 1, Failed: 0" in captured.out
        assert captured.err == ""
        assert exit_code == 0
        assert channel_ids == [self.CHANNEL_ID]
        assert stats_ids == [self.CHANNEL_ID]

    def test_only_non_channel_dialogs_add_nothing_and_queue_nothing(
        self, cli_env, pool_with_client, capsys
    ):
        """The issue's own steps: every requested id is a private chat — nothing
        is written, no stats task is queued, and the summary says so."""
        exit_code, channel_ids, stats_ids = self._add_bulk(
            cli_env,
            self._dialogs(),
            f"{self.BOT_ID},{self.SERVICE_ID},{self.OWN_ID}",
        )
        captured = capsys.readouterr()
        assert captured.out.count("SKIP: ") == 3
        assert "OK: " not in captured.out
        assert "Added: 0, Skipped: 3, Failed: 0" in captured.out
        assert captured.err == ""
        assert exit_code == 0
        assert channel_ids == []
        assert stats_ids == []

    @pytest.mark.parametrize("channel_type", ["scam", "fake", "restricted"])
    def test_a_deactivated_dialog_is_added_inactive(
        self, channel_type, cli_env, pool_with_client, capsys
    ):
        """The cache's deactivate flag is honoured as ``channel add`` honours it:
        the row is written inactive, named as a warning, and no stats task is
        queued for it."""
        dialogs = [
            {
                "channel_id": 2000000001,
                "title": "Synthetic Flagged",
                "username": "synthetic_flagged_2318",
                "channel_type": channel_type,
                "deactivate": True,
            }
        ]
        exit_code, channel_ids, stats_ids = self._add_bulk(cli_env, dialogs, "2000000001")
        captured = capsys.readouterr()
        assert f"WARN ({channel_type}): Synthetic Flagged (2000000001)" in captured.out
        assert "Added: 1, Skipped: 0, Failed: 0" in captured.out
        assert captured.err == ""
        assert exit_code == 0
        assert channel_ids == [2000000001]
        active = _query_db(cli_env, "SELECT is_active FROM channels WHERE channel_id = 2000000001")
        assert active[0]["is_active"] == 0
        assert stats_ids == []


# ---------------------------------------------------------------------------
# filter
# ---------------------------------------------------------------------------


class TestCLIFilter:
    def test_analyze_empty(self, cli_env, capsys):
        from tg_agent.cli.commands.filter import run

        run(_ns(filter_action="analyze"))
        assert "No channels found" in capsys.readouterr().out

    def test_apply_empty(self, cli_env, capsys):
        from tg_agent.cli.commands.filter import run

        run(_ns(filter_action="apply"))
        assert "Applied filters: 0" in capsys.readouterr().out

    def test_reset(self, cli_env, capsys):
        from tg_agent.cli.commands.filter import run

        run(_ns(filter_action="reset"))
        assert "All channel filters have been reset" in capsys.readouterr().out

    def test_precheck(self, cli_env, capsys):
        from tg_agent.cli.commands.filter import run

        run(_ns(filter_action="precheck"))
        assert "Pre-filter applied" in capsys.readouterr().out

    def test_purge_no_filtered(self, cli_env, capsys):
        from tg_agent.cli.commands.filter import run

        run(_ns(filter_action="purge", pks=None, yes=True))
        assert "No filtered channels affected." in capsys.readouterr().out

    def test_purge_filtered_channel(self, cli_env, capsys):
        ch_pk = _add_channel(cli_env, channel_id=999, title="FilteredCh")
        asyncio.run(cli_env.set_channel_filtered(ch_pk, True))
        _add_message(cli_env, channel_id=999, message_id=1, text="to be deleted")

        from tg_agent.cli.commands.filter import run

        run(_ns(filter_action="purge", pks=None, yes=True))
        out = capsys.readouterr().out
        assert "1 channels" in out
        assert "FilteredCh" in out

        rows = _query_db(cli_env, "SELECT COUNT(*) AS cnt FROM messages WHERE channel_id=?", (999,))
        assert rows[0]["cnt"] == 0  # messages deleted

        rows = _query_db(cli_env, "SELECT COUNT(*) AS cnt FROM channels WHERE channel_id=?", (999,))
        assert rows[0]["cnt"] == 1  # channel row retained

    def test_purge_with_pks(self, cli_env, capsys):
        ch1_pk = _add_channel(cli_env, channel_id=990, title="PurgeCh1")
        ch2_pk = _add_channel(cli_env, channel_id=991, title="PurgeCh2")
        asyncio.run(cli_env.set_channel_filtered(ch1_pk, True))
        asyncio.run(cli_env.set_channel_filtered(ch2_pk, True))
        _add_message(cli_env, channel_id=990, message_id=1)
        _add_message(cli_env, channel_id=991, message_id=1)

        from tg_agent.cli.commands.filter import run

        run(_ns(filter_action="purge", pks=str(ch1_pk), yes=True))
        out = capsys.readouterr().out
        assert "PurgeCh1" in out
        assert "PurgeCh2" not in out

        rows = _query_db(cli_env, "SELECT COUNT(*) AS cnt FROM messages WHERE channel_id=?", (990,))
        assert rows[0]["cnt"] == 0  # ch1 messages deleted

        rows = _query_db(cli_env, "SELECT COUNT(*) AS cnt FROM messages WHERE channel_id=?", (991,))
        assert rows[0]["cnt"] == 1  # ch2 messages untouched

    def test_hard_delete_requires_dev_mode(self, cli_env, capsys):
        """A refusal is a failure: exit 1, the reason on stderr (#1955)."""
        from tg_agent.cli.commands.filter import run

        with pytest.raises(typer.Exit) as excinfo:
            run(_ns(filter_action="hard-delete", pks=None, yes=True))
        assert excinfo.value.exit_code == 1
        assert "developer mode" in capsys.readouterr().err

    def test_hard_delete_removes_channel(self, cli_env, capsys):
        asyncio.run(cli_env.set_setting("agent_dev_mode_enabled", "1"))
        ch_pk = _add_channel(cli_env, channel_id=888, title="ToDelete")
        asyncio.run(cli_env.set_channel_filtered(ch_pk, True))

        from tg_agent.cli.commands.filter import run

        run(_ns(filter_action="hard-delete", pks=None, yes=True))
        out = capsys.readouterr().out
        # _print_result prints channel title when deletion succeeds
        assert "ToDelete" in out
        assert "1 channels" in out

        rows = _query_db(cli_env, "SELECT COUNT(*) AS cnt FROM channels WHERE channel_id=?", (888,))
        assert rows[0]["cnt"] == 0  # channel deleted

    def test_hard_delete_no_filtered(self, cli_env, capsys):
        asyncio.run(cli_env.set_setting("agent_dev_mode_enabled", "1"))
        _add_channel(cli_env, channel_id=887, title="NotFiltered")

        from tg_agent.cli.commands.filter import run

        run(_ns(filter_action="hard-delete", pks=None, yes=True))
        assert "No filtered channels to delete." in capsys.readouterr().out


# ---------------------------------------------------------------------------
# search
# ---------------------------------------------------------------------------


class TestCLISearch:
    def test_local_empty(self, cli_env, capsys):
        from tg_agent.cli.commands.search import run

        ns = _ns(
            query="nonexistent",
            limit=20,
            mode="local",
            channel_id=None,
            min_length=None,
            max_length=None,
            fts=False,
        )
        run(ns)
        assert "Found 0 results" in capsys.readouterr().out

    def test_local_with_data(self, cli_env, capsys):
        _add_channel(cli_env, channel_id=300, title="SearchCh")
        _add_message(cli_env, channel_id=300, message_id=1, text="important message")
        from tg_agent.cli.commands.search import run

        ns = _ns(
            query="important",
            limit=20,
            mode="local",
            channel_id=None,
            min_length=None,
            max_length=None,
            fts=False,
        )
        run(ns)
        out = capsys.readouterr().out
        assert "Found" in out
        assert "important" in out

    def test_semantic_with_data(self, cli_env, monkeypatch, capsys):
        _add_channel(cli_env, channel_id=301, title="SemanticCh")
        _add_message(cli_env, channel_id=301, message_id=1, text="Bitcoin outlook")
        rows = asyncio.run(cli_env.execute_fetchall("SELECT id FROM messages ORDER BY id"))
        emb = [(int(rows[0]["id"]), [1.0, 0.0])]
        asyncio.run(cli_env.repos.messages.upsert_message_embeddings(emb))
        asyncio.run(cli_env.repos.messages.upsert_message_embedding_json(emb))

        from tg_agent.cli.commands.search import run
        from tg_agent.services.embedding_service import EmbeddingService

        monkeypatch.setattr(
            EmbeddingService,
            "index_pending_messages",
            AsyncMock(return_value=0),
        )
        monkeypatch.setattr(
            EmbeddingService,
            "embed_query",
            AsyncMock(return_value=[1.0, 0.0]),
        )
        # The command asks for a built provider first (#2322): this store has none.
        monkeypatch.setattr(EmbeddingService, "require_provider", AsyncMock(return_value=None))

        ns = _ns(
            query="bitcoin",
            limit=20,
            mode="semantic",
            channel_id=None,
            min_length=None,
            max_length=None,
            fts=False,
        )
        run(ns)
        out = capsys.readouterr().out
        assert "Found" in out
        assert "Bitcoin outlook" in out

    def test_index_now(self, cli_env, monkeypatch, capsys):
        from tg_agent.cli.commands.search import run
        from tg_agent.services.embedding_service import EmbeddingService

        monkeypatch.setattr(
            EmbeddingService,
            "index_pending_messages",
            AsyncMock(return_value=3),
        )
        # The command asks for a built provider first (#2322): this store has none.
        monkeypatch.setattr(EmbeddingService, "require_provider", AsyncMock(return_value=None))

        ns = _ns(query="", limit=20, mode="local", index_now=True, reset_index=False)
        run(ns)

        assert "Indexed 3 messages for semantic search." in capsys.readouterr().out


class TestCLIAgentDbProviders:
    def test_chat_refreshes_db_backed_provider_cache_before_initialize(
        self,
        cli_env,
        cli_init_patch,
        capsys,
    ):
        from tg_agent.agent.provider_registry import ProviderRuntimeConfig
        from tg_agent.cli.commands.agent import run
        from tg_agent.services.agent_provider_service import ProviderConfigService

        config = AppConfig()
        config.security.session_encryption_key = "provider-secret"
        service = ProviderConfigService(cli_env, config)
        asyncio.run(
            service.save_provider_configs(
                [
                    ProviderRuntimeConfig(
                        provider="openai",
                        enabled=True,
                        priority=0,
                        selected_model="gpt-4.1-mini",
                        secret_fields={"api_key": "db-key"},
                    )
                ]
            )
        )

        thread_id = asyncio.run(cli_env.create_agent_thread("cli chat"))

        def fake_init_chat_model(*, model, model_provider, **kwargs):
            assert model_provider == "openai"
            assert model == "gpt-4.1-mini"
            assert kwargs["api_key"] == "db-key"
            return MagicMock(model_provider=model_provider)

        fake_agent = MagicMock(run=MagicMock(return_value="ok-from-db-provider"))

        with (
            cli_init_patch(cli_env, "tg_agent.cli.runtime.init_db", config=config),
            patch("langchain.chat_models.init_chat_model", side_effect=fake_init_chat_model),
            patch("deepagents.create_deep_agent", return_value=fake_agent),
        ):
            run(_ns(agent_action="chat", thread_id=thread_id, prompt="hello", model=None))

        assert "ok-from-db-provider" in capsys.readouterr().out


# ---------------------------------------------------------------------------
# search-query
# ---------------------------------------------------------------------------


def _add_search_query(
    db: Database,
    query: str = "test query",
    interval: int = 60,
    is_fts: bool = False,
    notify: bool = False,
    track_stats: bool = True,
) -> int:
    from tg_agent.database.bundles import SearchQueryBundle
    from tg_agent.services.search_query_service import SearchQueryService

    async def _add():
        svc = SearchQueryService(SearchQueryBundle.from_database(db))
        return await svc.add(
            query,
            interval,
            is_fts=is_fts,
            notify_on_collect=notify,
            track_stats=track_stats,
        )

    return asyncio.run(_add())


def _sq_ns(**kwargs) -> argparse.Namespace:
    defaults = dict(
        search_query_action=None,
        query=None,
        interval=60,
        id=None,
        regex=False,
        fts=False,
        notify=False,
        track_stats=True,
        exclude_patterns="",
        max_length=None,
        days=30,
    )
    defaults.update(kwargs)
    return _ns(**defaults)


class TestCLISearchQuery:
    def test_add(self, cli_env, capsys):
        from tg_agent.cli.commands.search_query import run

        run(_sq_ns(search_query_action="add", query="new query"))
        assert "Added search query" in capsys.readouterr().out

    def test_add_with_fts_and_notify(self, cli_env, capsys):
        from tg_agent.cli.commands.search_query import run

        run(_sq_ns(search_query_action="add", query="foo OR bar", fts=True, notify=True))
        assert "Added search query" in capsys.readouterr().out

    def test_add_no_track_stats(self, cli_env, capsys):
        from tg_agent.cli.commands.search_query import run

        run(_sq_ns(search_query_action="add", query="test", track_stats=False))
        assert "Added search query" in capsys.readouterr().out

    def test_edit(self, cli_env, capsys):
        sq_id = _add_search_query(cli_env, query="original")
        from tg_agent.cli.commands.search_query import run

        run(
            _sq_ns(
                search_query_action="edit",
                id=sq_id,
                query="updated",
                regex=None,
                fts=None,
                notify=None,
                track_stats=None,
                exclude_patterns=None,
                max_length=None,
                interval=None,
            )
        )
        assert "Updated search query" in capsys.readouterr().out

    def test_toggle(self, cli_env, capsys):
        sq_id = _add_search_query(cli_env, query="toggle_me")
        from tg_agent.cli.commands.search_query import run

        run(_sq_ns(search_query_action="toggle", id=sq_id))
        assert "Toggled search query" in capsys.readouterr().out

    def test_delete(self, cli_env, capsys):
        sq_id = _add_search_query(cli_env, query="to_delete")
        from tg_agent.cli.commands.search_query import run

        run(_sq_ns(search_query_action="delete", id=sq_id))
        assert "Deleted search query" in capsys.readouterr().out

    def test_stats_no_data(self, cli_env, capsys):
        sq_id = _add_search_query(cli_env, query="bitcoin")
        from tg_agent.cli.commands.search_query import run

        run(_sq_ns(search_query_action="stats", id=sq_id, days=30))
        assert "No stats found." in capsys.readouterr().out

    def test_stats_with_data(self, cli_env, capsys):
        from tg_agent.database.bundles import SearchQueryBundle

        sq_id = _add_search_query(cli_env, query="bitcoin")

        async def _record():
            bundle = SearchQueryBundle.from_database(cli_env)
            await bundle.record_stat(sq_id, 42)

        asyncio.run(_record())

        from tg_agent.cli.commands.search_query import run

        run(_sq_ns(search_query_action="stats", id=sq_id, days=30))
        assert "42" in capsys.readouterr().out


# ---------------------------------------------------------------------------
# collect
# ---------------------------------------------------------------------------


class TestCLICollect:
    def test_no_clients(self, cli_env_with_pool, capsys):
        from tg_agent.cli.commands.collect import run

        # No account to collect with is a failure, not a logged no-op (#1951).
        with pytest.raises(typer.Exit) as excinfo:
            run(_ns(channel_id=None))
        assert excinfo.value.exit_code == 1
        assert "No connected accounts" in capsys.readouterr().err

    def test_sample_no_clients(self, cli_env_with_pool, capsys):
        from tg_agent.cli.commands.collect import run

        # The same state as `collect` above: no account is a failure, not a logged no-op (#1951).
        with pytest.raises(typer.Exit) as excinfo:
            run(_ns(collect_action="sample", channel_id=-100123, limit=5))
        assert excinfo.value.exit_code == 1
        assert "No connected accounts" in capsys.readouterr().err

    def test_sample_returns_previews(self, cli_env_with_pool, capsys):
        from datetime import datetime, timezone
        from unittest.mock import AsyncMock, patch

        from tg_agent.cli.commands.collect import run

        fake_previews = [
            {
                "message_id": 42,
                "date": datetime(2024, 6, 1, 12, 0, tzinfo=timezone.utc),
                "text_preview": "Hello world",
                "media_type": None,
            },
            {
                "message_id": 41,
                "date": datetime(2024, 6, 1, 11, 0, tzinfo=timezone.utc),
                "text_preview": None,
                "media_type": "photo",
            },
        ]

        fake_pool = AsyncMock()
        fake_pool.clients = {"dummy": object()}
        fake_pool.disconnect_all = AsyncMock()

        async def fake_init_pool(config, db, **_kwargs):
            from tg_shared.auth import TelegramAuth

            return TelegramAuth(0, ""), fake_pool

        with (
            patch("tg_agent.cli.runtime.init_pool", side_effect=fake_init_pool),
            patch(
                "tg_agent.telegram.collector.Collector.sample_channel",
                new=AsyncMock(return_value=fake_previews),
            ),
        ):
            run(_ns(collect_action="sample", channel_id=-100123, limit=2))

        out = capsys.readouterr().out
        assert "Sampling" in out
        assert "#42" in out
        assert "Hello world" in out
        assert "#41" in out
        assert "photo" in out

    def test_sample_no_messages(self, cli_env_with_pool, capsys):
        from unittest.mock import AsyncMock, patch

        from tg_agent.cli.commands.collect import run

        fake_pool = AsyncMock()
        fake_pool.clients = {"dummy": object()}
        fake_pool.disconnect_all = AsyncMock()

        async def fake_init_pool(config, db, **_kwargs):
            from tg_shared.auth import TelegramAuth

            return TelegramAuth(0, ""), fake_pool

        with (
            patch("tg_agent.cli.runtime.init_pool", side_effect=fake_init_pool),
            patch(
                "tg_agent.telegram.collector.Collector.sample_channel",
                new=AsyncMock(return_value=[]),
            ),
        ):
            run(_ns(collect_action="sample", channel_id=-100123, limit=10))

        out = capsys.readouterr().out
        assert "No messages found" in out

    @pytest.mark.parametrize(
        ("reason", "needle"),
        [
            ("Telegram flood wait: 30s (history)", "flood wait"),
            ("Telegram rate limit (history); retry in 12s.", "rate limit"),
        ],
    )
    def test_sample_failure_fails_loudly(self, cli_env_with_pool, capsys, reason, needle):
        """#1927: a failed live sample is not "No messages found." — the reason
        goes to stderr with a non-zero exit."""
        from tg_agent.cli.commands.collect import run
        from tg_agent.telegram.collector_mixins.collection import SampleChannelError

        fake_pool = AsyncMock()
        fake_pool.clients = {"dummy": object()}
        fake_pool.disconnect_all = AsyncMock()

        async def fake_init_pool(config, db, **_kwargs):
            from tg_shared.auth import TelegramAuth

            return TelegramAuth(0, ""), fake_pool

        with (
            patch("tg_agent.cli.runtime.init_pool", side_effect=fake_init_pool),
            patch(
                "tg_agent.telegram.collector.Collector.sample_channel",
                new=AsyncMock(side_effect=SampleChannelError(reason)),
            ),
        ):
            with pytest.raises(typer.Exit):
                run(_ns(collect_action="sample", channel_id=-100123, limit=10))

        captured = capsys.readouterr()
        assert needle in captured.err
        assert "No messages found" not in captured.out


# ---------------------------------------------------------------------------
# scheduler
# ---------------------------------------------------------------------------


class TestCLIScheduler:
    def test_trigger_hands_off_without_clients(self, cli_env_with_pool, capsys):
        """trigger enqueues the worker command; no connected accounts is fine (#1568)."""
        from tg_agent.cli.commands.scheduler import run

        run(_ns(scheduler_action="trigger"))

        out = capsys.readouterr().out
        assert "scheduler.trigger_collection" in out
        assert "Command #" in out
        assert "No connected accounts" not in out


# ---------------------------------------------------------------------------
# server control
# ---------------------------------------------------------------------------


class TestCLIServerControl:
    def test_stop_command(self, capsys):
        from tg_agent.cli.commands.server_control import run_stop
        from tg_agent.cli.process_control import StopOutcome, StopResult

        with patch(
            "tg_agent.cli.commands.server_control.stop_server",
            return_value=StopOutcome(
                StopResult.STOPPED,
                "Server stopped (PID 123).",
            ),
        ):
            run_stop(_ns(command="stop"))

        out = capsys.readouterr().out
        assert "Server stopped" in out

    def test_stop_command_not_running_is_not_error(self, capsys):
        from tg_agent.cli.commands.server_control import run_stop
        from tg_agent.cli.process_control import StopOutcome, StopResult

        with patch(
            "tg_agent.cli.commands.server_control.stop_server",
            return_value=StopOutcome(
                StopResult.NOT_RUNNING,
                "Server is not running (no PID file: data/tg_search.pid).",
            ),
        ):
            run_stop(_ns(command="stop"))

        out = capsys.readouterr().out
        assert "not running" in out

    def test_stop_command_exits_for_unmanaged_process(self):
        from tg_agent.cli.commands.server_control import run_stop
        from tg_agent.cli.process_control import StopOutcome, StopResult

        with patch(
            "tg_agent.cli.commands.server_control.stop_server",
            return_value=StopOutcome(
                StopResult.UNMANAGED,
                "PID 321 is not a managed tg_agent.main serve process.",
            ),
        ):
            with pytest.raises(SystemExit, match="1"):
                run_stop(_ns(command="stop"))

    def test_stop_command_exits_for_timeout(self):
        from tg_agent.cli.commands.server_control import run_stop
        from tg_agent.cli.process_control import StopOutcome, StopResult

        with patch(
            "tg_agent.cli.commands.server_control.stop_server",
            return_value=StopOutcome(
                StopResult.TIMEOUT,
                "Timed out waiting for server PID 321 to stop.",
            ),
        ):
            with pytest.raises(SystemExit, match="1"):
                run_stop(_ns(command="stop"))

    def test_restart_command_starts_worker_after_stop(self, capsys):
        from tg_agent.cli.commands.server_control import run_restart
        from tg_agent.cli.process_control import StopOutcome, StopResult

        with patch(
            "tg_agent.cli.commands.server_control.stop_server",
            return_value=StopOutcome(
                StopResult.STOPPED,
                "Server stopped (PID 123).",
            ),
        ):
            with patch("tg_agent.cli.commands.worker.serve_worker") as mock_worker:
                run_restart(_ns(command="restart"))

        out = capsys.readouterr().out
        assert "Server stopped" in out
        # restart becomes the worker daemon — the automation-first default has
        # no web panel (serve is the explicit legacy entry point).
        mock_worker.assert_called_once_with("config.yaml")

    def test_restart_command_starts_worker_when_not_running(self, capsys):
        from tg_agent.cli.commands.server_control import run_restart
        from tg_agent.cli.process_control import StopOutcome, StopResult

        with patch(
            "tg_agent.cli.commands.server_control.stop_server",
            return_value=StopOutcome(
                StopResult.NOT_RUNNING,
                "Server is not running (no PID file: data/tg_search.pid).",
            ),
        ):
            with patch("tg_agent.cli.commands.worker.serve_worker") as mock_worker:
                run_restart(_ns(command="restart"))

        out = capsys.readouterr().out
        assert "not running" in out
        mock_worker.assert_called_once_with("config.yaml")

    def test_restart_command_exits_for_timeout(self):
        from tg_agent.cli.commands.server_control import run_restart
        from tg_agent.cli.process_control import StopOutcome, StopResult

        with patch(
            "tg_agent.cli.commands.server_control.stop_server",
            return_value=StopOutcome(
                StopResult.TIMEOUT,
                "Timed out waiting for server PID 321 to stop.",
            ),
        ):
            with pytest.raises(SystemExit, match="1"):
                run_restart(_ns(command="restart", web_pass=None))

    def test_stop_command_exits_for_process_control_error(self):
        from tg_agent.cli.commands.server_control import run_stop
        from tg_agent.cli.process_control import ProcessControlError

        with patch(
            "tg_agent.cli.commands.server_control.stop_server",
            side_effect=ProcessControlError("broken pid file"),
        ):
            with pytest.raises(SystemExit, match="1"):
                run_stop(_ns(command="stop"))

    def test_restart_command_exits_for_process_control_error(self):
        from tg_agent.cli.commands.server_control import run_restart
        from tg_agent.cli.process_control import ProcessControlError

        with patch(
            "tg_agent.cli.commands.server_control.stop_server",
            side_effect=ProcessControlError("broken pid file"),
        ):
            with pytest.raises(SystemExit, match="1"):
                run_restart(_ns(command="restart", web_pass=None))

    def test_parser_stop_and_restart(self):
        from unittest.mock import patch

        from typer.testing import CliRunner

        from tg_agent.cli.typer_app import app

        runner = CliRunner()

        with patch("tg_agent.cli.typer_commands.server_control_cmd.stop_web") as mock_stop:
            result = runner.invoke(app, ["stop"])
        assert result.exit_code == 0, result.output
        mock_stop.assert_called_once()

        with patch("tg_agent.cli.typer_commands.server_control_cmd.restart_web") as mock_restart:
            result = runner.invoke(app, ["restart"])
        assert result.exit_code == 0, result.output
        mock_restart.assert_called_once()


# ---------------------------------------------------------------------------
# test command
# ---------------------------------------------------------------------------


class TestCLITest:
    def test_read(self, cli_env, capsys):
        from tg_agent.cli.commands.test import run

        run(_ns(command="test", test_action="read"))
        out = capsys.readouterr().out
        assert "PASS" in out
        assert "db_init" in out

    def test_write(self, cli_env, capsys):
        from tg_agent.cli.commands.test import run

        run(_ns(command="test", test_action="write"))
        out = capsys.readouterr().out
        assert "Write Tests" in out

    def test_all(self, cli_env_with_pool, capsys):
        from tg_agent.cli.commands.test import run

        run(_ns(command="test", test_action="all"))
        out = capsys.readouterr().out
        assert "Read Tests" in out
        assert "Write Tests" in out
        assert "Telegram Live Tests" in out

    def test_parser_namespace(self):
        from unittest.mock import patch

        from typer.testing import CliRunner

        from tg_agent.cli.typer_app import app

        runner = CliRunner()

        for action in ("read", "all", "telegram", "benchmark"):
            with patch("tg_agent.cli.typer_commands.test_cmd.run_impl") as mock_run:
                result = runner.invoke(app, ["test", action])
            assert result.exit_code == 0, result.output
            mock_run.assert_called_once()
            assert mock_run.call_args.args[1] == action

    def test_benchmark(self, capsys, monkeypatch):
        from tg_agent.cli.commands import test as test_cmd

        monkeypatch.setenv("RUN_CLI_REAL_TG_LIVE", "1")
        monkeypatch.setenv("CLI_REAL_TG_PHONE", "+70000000000")
        monkeypatch.setenv("ANTHROPIC_API_KEY", "live-key")
        monkeypatch.setenv("AGENT_FALLBACK_MODEL", "openai:gpt-4.1-mini")
        monkeypatch.setenv("ENV", "DEV")

        completed = subprocess.CompletedProcess(args=["pytest"], returncode=0)
        with (
            patch(
                "tg_agent.cli.commands.test.subprocess.run",
                side_effect=[completed, completed, completed],
            ) as run_mock,
            patch(
                "tg_agent.cli.commands.test.time.perf_counter",
                side_effect=[100.0, 112.0, 200.0, 206.0, 300.0, 304.0],
            ),
        ):
            test_cmd.run(_ns(command="test", test_action="benchmark"))

        out = capsys.readouterr().out
        assert "serial_full_suite" in out
        assert "parallel_safe_suite" in out
        assert "aiosqlite_serial_suite" in out
        assert "two_pass_total: 10.00s" in out
        assert "speedup_vs_serial: 1.20x" in out
        assert run_mock.call_count == 3
        assert run_mock.call_args_list[0].args[0] == test_cmd.SERIAL_PYTEST_COMMAND
        assert run_mock.call_args_list[1].args[0] == test_cmd.PARALLEL_SAFE_PYTEST_COMMAND
        assert run_mock.call_args_list[2].args[0] == test_cmd.AIOSQLITE_SERIAL_PYTEST_COMMAND
        assert run_mock.call_args_list[0].kwargs["cwd"] == test_cmd.REPO_ROOT
        env = run_mock.call_args_list[0].kwargs["env"]
        assert "RUN_CLI_REAL_TG_LIVE" not in env
        assert "CLI_REAL_TG_PHONE" not in env
        assert "ANTHROPIC_API_KEY" not in env
        assert "AGENT_FALLBACK_MODEL" not in env
        assert "ENV" not in env

    def test_benchmark_fails_on_failed_subprocess(self, capsys):
        from tg_agent.cli.commands.test import run

        failed = subprocess.CompletedProcess(args=["pytest"], returncode=2)
        with (
            patch("tg_agent.cli.commands.test.subprocess.run", return_value=failed),
            patch(
                "tg_agent.cli.commands.test.time.perf_counter",
                side_effect=[10.0, 11.0],
            ),
            pytest.raises(SystemExit, match="2"),
        ):
            run(_ns(command="test", test_action="benchmark"))

        out = capsys.readouterr().out
        assert "Benchmark step failed: serial_full_suite exited with code 2" in out

    def test_sqlite_backup_copy_includes_committed_wal_data(self, tmp_path):
        import sqlite3

        from tg_agent.cli.commands.test import _backup_sqlite_db

        source_path = tmp_path / "source.db"
        target_path = tmp_path / "target.db"
        conn = sqlite3.connect(source_path)
        try:
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT NOT NULL)")
            conn.execute("INSERT INTO items (name) VALUES ('live')")
            conn.commit()

            _backup_sqlite_db(str(source_path), str(target_path))

            copied = sqlite3.connect(target_path)
            try:
                rows = copied.execute("SELECT name FROM items").fetchall()
            finally:
                copied.close()
        finally:
            conn.close()

        assert rows == [("live",)]


# ---------------------------------------------------------------------------
# agent
# ---------------------------------------------------------------------------


def _create_thread(db: Database, title: str = "CLI Thread") -> int:
    return asyncio.run(db.create_agent_thread(title))


def _save_agent_msg(db: Database, thread_id: int, role: str, content: str):
    asyncio.run(db.save_agent_message(thread_id, role, content))


class TestCLIAgent:
    def test_threads_empty(self, cli_env, capsys):
        from tg_agent.cli.commands.agent import run

        run(_ns(agent_action="threads"))
        assert "Нет тредов" in capsys.readouterr().out

    def test_threads_with_data(self, cli_env, capsys):
        _create_thread(cli_env, "MyThread")
        from tg_agent.cli.commands.agent import run

        run(_ns(agent_action="threads"))
        assert "MyThread" in capsys.readouterr().out

    def test_thread_create(self, cli_env, capsys):
        from tg_agent.cli.commands.agent import run

        run(_ns(agent_action="thread-create", title="New Thread"))
        assert "Создан тред" in capsys.readouterr().out

    def test_thread_create_default_title(self, cli_env, capsys):
        from tg_agent.cli.commands.agent import run

        run(_ns(agent_action="thread-create", title=None))
        out = capsys.readouterr().out
        assert "Создан тред" in out
        assert "Новый тред" in out

    def test_thread_delete(self, cli_env, capsys):
        tid = _create_thread(cli_env)
        from tg_agent.cli.commands.agent import run

        run(_ns(agent_action="thread-delete", thread_id=tid))
        assert "удалён" in capsys.readouterr().out

    def test_thread_rename(self, cli_env, capsys):
        tid = _create_thread(cli_env, "Old Title")
        from tg_agent.cli.commands.agent import run

        run(_ns(agent_action="thread-rename", thread_id=tid, title="New Title"))
        out = capsys.readouterr().out
        assert "переименован" in out
        assert "New Title" in out

    def test_thread_rename_truncates(self, cli_env, capsys):
        tid = _create_thread(cli_env)
        from tg_agent.cli.commands.agent import run

        long_title = "A" * 200
        run(_ns(agent_action="thread-rename", thread_id=tid, title=long_title))
        out = capsys.readouterr().out
        assert "переименован" in out
        # Title truncated to 100
        assert "A" * 100 in out
        assert "A" * 101 not in out

    def test_messages_empty(self, cli_env, capsys):
        tid = _create_thread(cli_env)
        from tg_agent.cli.commands.agent import run

        run(_ns(agent_action="messages", thread_id=tid, limit=None))
        assert "Нет сообщений" in capsys.readouterr().out

    def test_messages_with_data(self, cli_env, capsys):
        tid = _create_thread(cli_env)
        _save_agent_msg(cli_env, tid, "user", "Hello agent")
        _save_agent_msg(cli_env, tid, "assistant", "Hello human")
        from tg_agent.cli.commands.agent import run

        run(_ns(agent_action="messages", thread_id=tid, limit=None))
        out = capsys.readouterr().out
        assert "Hello agent" in out
        assert "Hello human" in out
        assert "[user]" in out
        assert "[assistant]" in out

    def test_messages_with_limit(self, cli_env, capsys):
        tid = _create_thread(cli_env)
        _save_agent_msg(cli_env, tid, "user", "First message")
        _save_agent_msg(cli_env, tid, "assistant", "Second message")
        _save_agent_msg(cli_env, tid, "user", "Third message")
        from tg_agent.cli.commands.agent import run

        run(_ns(agent_action="messages", thread_id=tid, limit=1))
        out = capsys.readouterr().out
        assert "Third message" in out
        assert "First message" not in out

    def test_context_thread_not_found(self, cli_env, capsys):
        from tg_agent.cli.commands.agent import run

        run(
            _ns(
                agent_action="context",
                thread_id=99999,
                channel_id=100,
                limit=100000,
                topic_id=None,
            )
        )
        assert "не найден" in capsys.readouterr().out

    def test_context_injects(self, cli_env, capsys):
        tid = _create_thread(cli_env)
        _add_channel(cli_env, channel_id=400, title="CtxChan")
        _add_message(cli_env, channel_id=400, message_id=1, text="context msg one")
        _add_message(cli_env, channel_id=400, message_id=2, text="context msg two")
        from tg_agent.cli.commands.agent import run

        run(
            _ns(
                agent_action="context",
                thread_id=tid,
                channel_id=400,
                limit=100000,
                topic_id=None,
            )
        )
        out = capsys.readouterr().out
        assert "КОНТЕКСТ: CtxChan" in out
        assert "2 сообщений" in out

    def test_context_with_topic_id(self, cli_env, capsys):
        tid = _create_thread(cli_env)
        _add_channel(cli_env, channel_id=401, title="TopicChan")
        # Add forum topic so name is resolved
        asyncio.run(cli_env.upsert_forum_topics(401, [{"id": 42, "title": "Обсуждение"}]))
        from tg_agent.cli.commands.agent import run

        run(
            _ns(
                agent_action="context",
                thread_id=tid,
                channel_id=401,
                limit=100,
                topic_id=42,
            )
        )
        out = capsys.readouterr().out
        assert 'тема "Обсуждение"' in out

    def test_context_with_unknown_topic_id(self, cli_env, capsys):
        tid = _create_thread(cli_env)
        _add_channel(cli_env, channel_id=402, title="TopicChan2")
        from tg_agent.cli.commands.agent import run

        run(
            _ns(
                agent_action="context",
                thread_id=tid,
                channel_id=402,
                limit=100,
                topic_id=99,
            )
        )
        out = capsys.readouterr().out
        assert "тема #99" in out

    def test_chat_with_model(self, cli_env, capsys, monkeypatch):
        from unittest.mock import MagicMock
        from unittest.mock import patch as _patch

        from claude_agent_sdk import AssistantMessage, ResultMessage, TextBlock

        from tg_agent.cli.commands.agent import run

        monkeypatch.setenv("ANTHROPIC_API_KEY", "test-claude-key")

        text_block = TextBlock(text="model reply")
        assistant_msg = MagicMock(spec=AssistantMessage)
        assistant_msg.content = [text_block]
        result_msg = MagicMock(spec=ResultMessage)

        captured_opts = {}

        async def mock_query(prompt, options):
            captured_opts["model"] = getattr(options, "model", None)
            yield assistant_msg
            yield result_msg

        with _patch("tg_agent.agent.backends.claude_sdk.query", mock_query):
            run(
                _ns(
                    agent_action="chat",
                    prompt="hello",
                    thread_id=None,
                    model="claude-haiku-4-5-20251001",
                )
            )

        out = capsys.readouterr().out
        assert "model reply" in out
        assert captured_opts.get("model") == "claude-haiku-4-5-20251001"

    def test_test_escaping_uses_runtime_config_for_db_providers(
        self,
        cli_db,
        cli_init_patch,
        capsys,
    ):
        from tg_agent.agent.provider_registry import ProviderRuntimeConfig
        from tg_agent.cli.commands.agent import run
        from tg_agent.services.agent_provider_service import ProviderConfigService

        config = AppConfig()
        config.security.session_encryption_key = "provider-secret"
        service = ProviderConfigService(cli_db, config)
        asyncio.run(
            service.save_provider_configs(
                [
                    ProviderRuntimeConfig(
                        provider="openai",
                        enabled=True,
                        priority=0,
                        selected_model="gpt-4.1-mini",
                        secret_fields={"api_key": "openai-key"},
                    )
                ]
            )
        )

        with (
            cli_init_patch(cli_db, "tg_agent.cli.runtime.init_db", config=config),
            patch(
                "tg_agent.agent.manager.DeepagentsBackend._build_agent",
                return_value=MagicMock(run=MagicMock(return_value="ok")),
            ),
        ):
            run(_ns(agent_action="test-escaping"))

        out = capsys.readouterr().out
        assert "пропуск" not in out
        assert "Итого: 10 passed, 0 failed" in out

    def test_parser_agent_subcommands(self):
        from unittest.mock import MagicMock, patch

        from typer.testing import CliRunner

        from tg_agent.cli.typer_app import app

        runner = CliRunner()

        with (
            patch("tg_agent.cli.typer_commands.agent_cmd.thread_rename_impl", new_callable=MagicMock) as mock_rename,
            patch("tg_agent.cli.typer_commands.run_async", side_effect=lambda coro: coro.close()),
        ):
            result = runner.invoke(app, ["agent", "thread-rename", "5", "New Name"])
        assert result.exit_code == 0, result.output
        assert mock_rename.call_args.kwargs["thread_id"] == 5
        assert mock_rename.call_args.kwargs["title"] == "New Name"

        with (
            patch("tg_agent.cli.typer_commands.agent_cmd.messages_impl", new_callable=MagicMock) as mock_messages,
            patch("tg_agent.cli.typer_commands.run_async", side_effect=lambda coro: coro.close()),
        ):
            result = runner.invoke(app, ["agent", "messages", "3", "--limit", "10"])
        assert result.exit_code == 0, result.output
        assert mock_messages.call_args.kwargs["thread_id"] == 3
        assert mock_messages.call_args.kwargs["limit"] == 10

        with (
            patch("tg_agent.cli.typer_commands.agent_cmd.context_impl", new_callable=MagicMock) as mock_context,
            patch("tg_agent.cli.typer_commands.run_async", side_effect=lambda coro: coro.close()),
        ):
            result = runner.invoke(
                app, ["agent", "context", "7", "--channel-id", "100", "--topic-id", "42"]
            )
        assert result.exit_code == 0, result.output
        assert mock_context.call_args.kwargs["thread_id"] == 7
        assert mock_context.call_args.kwargs["channel_id"] == 100
        assert mock_context.call_args.kwargs["topic_id"] == 42

        for argv, expected_prompt, expected_model in [
            (
                ["agent", "chat", "--prompt", "hi", "--model", "claude-haiku-4-5-20251001"],
                "hi",
                "claude-haiku-4-5-20251001",
            ),
            (["agent", "chat", "-p", "hi"], "hi", None),
            (["agent", "chat"], None, None),
        ]:
            # The optional TUI is asked for ahead of `apply_startup` (#1959,
            # #2420): the wiring test stands the package in for the no-prompt case.
            with (
                patch("tg_agent.cli.typer_commands.agent_cmd.chat_impl", new_callable=MagicMock) as mock_chat,
                patch("tg_agent.cli.typer_commands.run_async", side_effect=lambda coro: coro.close()),
                patch.dict(sys.modules, fake_tg_tui_modules(MagicMock())),
            ):
                result = runner.invoke(app, argv)
            assert result.exit_code == 0, result.output
            assert mock_chat.call_args.kwargs["prompt"] == expected_prompt
            if expected_model is not None:
                assert mock_chat.call_args.kwargs["model"] == expected_model


# ---------------------------------------------------------------------------
# dialogs topics
# ---------------------------------------------------------------------------


class TestCLIDialogsTopics:
    def test_topics_from_pool(self, cli_env_with_pool, capsys):
        """Topics fetched from Telegram pool are displayed in a table."""
        from tg_agent.cli.commands.dialogs import run

        fp = AsyncMock()
        fp.clients = {}
        fp.disconnect_all = AsyncMock()
        fp.get_forum_topics = AsyncMock(
            return_value=[
                {
                    "id": 1,
                    "title": "General",
                    "icon_emoji_id": None,
                    "date": "2025-01-01T00:00:00+00:00",
                },
                {
                    "id": 2,
                    "title": "Dev",
                    "icon_emoji_id": 12345,
                    "date": "2025-02-01T00:00:00+00:00",
                },
            ]
        )

        async def fake_init_pool(config, db, **_kwargs):
            from tg_shared.auth import TelegramAuth

            return TelegramAuth(0, ""), fp

        with patch("tg_agent.cli.runtime.init_pool", side_effect=fake_init_pool):
            run(_ns(dialogs_action="topics", channel_id=500, phone=None))

        out = capsys.readouterr().out
        assert "General" in out
        assert "Dev" in out
        assert "12345" in out
        assert "2025-01-01" in out

    def test_topics_fallback_to_db(self, cli_env_with_pool, capsys):
        """When pool returns no topics, falls back to DB cache."""
        from tg_agent.cli.commands.dialogs import run

        _add_channel(cli_env_with_pool, channel_id=501, title="ForumChan")
        asyncio.run(
            cli_env_with_pool.upsert_forum_topics(
                501,
                [
                    {"id": 10, "title": "Cached Topic"},
                ],
            )
        )

        fp = AsyncMock()
        fp.clients = {}
        fp.disconnect_all = AsyncMock()
        fp.get_forum_topics = AsyncMock(return_value=[])  # pool returns nothing

        async def fake_init_pool(config, db, **_kwargs):
            from tg_shared.auth import TelegramAuth

            return TelegramAuth(0, ""), fp

        with patch("tg_agent.cli.runtime.init_pool", side_effect=fake_init_pool):
            run(_ns(dialogs_action="topics", channel_id=501, phone=None))

        out = capsys.readouterr().out
        assert "Cached Topic" in out

    def test_topics_not_forum(self, cli_env_with_pool, capsys):
        """Channel with no topics prints a descriptive message."""
        from tg_agent.cli.commands.dialogs import run

        fp = AsyncMock()
        fp.clients = {}
        fp.disconnect_all = AsyncMock()
        fp.get_forum_topics = AsyncMock(return_value=[])

        async def fake_init_pool(config, db, **_kwargs):
            from tg_shared.auth import TelegramAuth

            return TelegramAuth(0, ""), fp

        with patch("tg_agent.cli.runtime.init_pool", side_effect=fake_init_pool):
            run(_ns(dialogs_action="topics", channel_id=999, phone=None))

        out = capsys.readouterr().out
        assert "No forum topics" in out

    def test_parser_topics_subcommand(self):
        """Typer surface correctly handles the dialogs topics subcommand."""
        from unittest.mock import MagicMock, patch

        from typer.testing import CliRunner

        from tg_agent.cli.typer_app import app

        runner = CliRunner()

        mock_dispatch = MagicMock()
        with (
            patch("tg_agent.cli.typer_commands.dialogs_cmd._dispatch", mock_dispatch),
            patch("tg_agent.cli.typer_commands.run_async", side_effect=lambda coro: coro.close()),
        ):
            result = runner.invoke(app, ["dialogs", "topics", "--channel-id", "123"])
        assert result.exit_code == 0, result.output
        ns = mock_dispatch.call_args.args[0]
        assert ns.dialogs_action == "topics"
        assert ns.channel_id == 123
        assert ns.phone is None

        mock_dispatch = MagicMock()
        with (
            patch("tg_agent.cli.typer_commands.dialogs_cmd._dispatch", mock_dispatch),
            patch("tg_agent.cli.typer_commands.run_async", side_effect=lambda coro: coro.close()),
        ):
            result = runner.invoke(
                app, ["dialogs", "topics", "--channel-id", "456", "--phone", "+10001112233"]
            )
        assert result.exit_code == 0, result.output
        ns = mock_dispatch.call_args.args[0]
        assert ns.channel_id == 456
        assert ns.phone == "+10001112233"


class TestCLIParityParser:
    def test_new_parity_subcommands_parse(self):
        """The #303 parity sub-commands parse on the Typer surface with the right flags."""
        from unittest.mock import MagicMock, patch

        from typer.testing import CliRunner

        from tg_agent.cli.typer_app import app

        runner = CliRunner()

        # account add (no --code) → send-code path
        with (
            patch("tg_agent.cli.typer_commands.account_cmd.send_code_impl", new_callable=MagicMock) as mock_send,
            patch("tg_agent.cli.typer_commands.run_async", side_effect=lambda coro: coro.close()),
        ):
            result = runner.invoke(app, ["account", "add", "--phone", "+1000"])
        assert result.exit_code == 0, result.output
        assert mock_send.call_args.kwargs["phone"] == "+1000"

        # account add (with --code) → verify-code path
        with (
            patch("tg_agent.cli.typer_commands.account_cmd.verify_code_impl", new_callable=MagicMock) as mock_verify,
            patch("tg_agent.cli.typer_commands.run_async", side_effect=lambda coro: coro.close()),
        ):
            result = runner.invoke(app, ["account", "add", "--phone", "+1000", "--code", "12345"])
        assert result.exit_code == 0, result.output
        assert mock_verify.call_args.kwargs["code"] == "12345"

        # search-query get <id>
        with (
            patch("tg_agent.cli.typer_commands.search_query_cmd.get_impl", new_callable=MagicMock) as mock_get,
            patch("tg_agent.cli.typer_commands.run_async", side_effect=lambda coro: coro.close()),
        ):
            result = runner.invoke(app, ["search-query", "get", "7"])
        assert result.exit_code == 0, result.output
        assert mock_get.call_args.kwargs["query_id"] == 7

        # pipeline moderation-list / moderation-view dispatch via Namespace
        mock_dispatch = MagicMock()
        with (
            patch("tg_agent.cli.typer_commands.pipeline_cmd._dispatch", mock_dispatch),
            patch("tg_agent.cli.typer_commands.run_async", side_effect=lambda coro: coro.close()),
        ):
            result = runner.invoke(
                app, ["pipeline", "moderation-list", "--pipeline-id", "3", "--limit", "5"]
            )
        assert result.exit_code == 0, result.output
        ns = mock_dispatch.call_args.args[0]
        assert ns.pipeline_action == "moderation-list"
        assert ns.pipeline_id == 3
        assert ns.limit == 5

        mock_dispatch = MagicMock()
        with (
            patch("tg_agent.cli.typer_commands.pipeline_cmd._dispatch", mock_dispatch),
            patch("tg_agent.cli.typer_commands.run_async", side_effect=lambda coro: coro.close()),
        ):
            result = runner.invoke(app, ["pipeline", "moderation-view", "9"])
        assert result.exit_code == 0, result.output
        ns = mock_dispatch.call_args.args[0]
        assert ns.pipeline_action == "moderation-view"
        assert ns.run_id == 9

        # photo-loader items --batch-id
        with (
            patch("tg_agent.cli.typer_commands.photo_loader_cmd.items_impl", new_callable=MagicMock) as mock_items,
            patch("tg_agent.cli.typer_commands.run_async", side_effect=lambda coro: coro.close()),
        ):
            result = runner.invoke(app, ["photo-loader", "items", "--batch-id", "4"])
        assert result.exit_code == 0, result.output
        assert mock_items.call_args.kwargs["batch_id"] == 4

        # dialogs resolve @example --phone dispatches via Namespace
        mock_dispatch = MagicMock()
        with (
            patch("tg_agent.cli.typer_commands.dialogs_cmd._dispatch", mock_dispatch),
            patch("tg_agent.cli.typer_commands.run_async", side_effect=lambda coro: coro.close()),
        ):
            result = runner.invoke(app, ["dialogs", "resolve", "@example", "--phone", "+1000"])
        assert result.exit_code == 0, result.output
        ns = mock_dispatch.call_args.args[0]
        assert ns.dialogs_action == "resolve"
        assert ns.identifier == "@example"
        assert ns.phone == "+1000"

        # image generated --limit
        with (
            patch("tg_agent.cli.typer_commands.image_cmd.generated_impl", new_callable=MagicMock) as mock_generated,
            patch("tg_agent.cli.typer_commands.run_async", side_effect=lambda coro: coro.close()),
        ):
            result = runner.invoke(app, ["image", "generated", "--limit", "3"])
        assert result.exit_code == 0, result.output
        assert mock_generated.call_args.kwargs["limit"] == 3
