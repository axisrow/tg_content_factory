from __future__ import annotations

import argparse
import asyncio
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

# Pre-import pydantic.root_model to prevent lazy-import conflict
# between pydantic v2 and mcp SDK when both are installed.
import pydantic.root_model  # noqa: F401
import pytest
import typer
from telethon_floodgate import FloodWaitInfo, HandledFloodWaitError

from tests.helpers import telethon_miss, vacant_username_miss
from tg_agent.config import AppConfig
from tg_agent.models import Channel, ChannelStats, CollectionTaskStatus, StatsAllTaskPayload

pytestmark = pytest.mark.aiosqlite_serial


def _ns(**kwargs) -> argparse.Namespace:
    defaults = {"config": "config.yaml"}
    defaults.update(kwargs)
    return argparse.Namespace(**defaults)


def _chan(channel_id, title, username="", ch_type="channel", deactivate=False):
    return {
        "channel_id": channel_id,
        "title": title,
        "username": username,
        "channel_type": ch_type,
        "deactivate": deactivate,
    }


def _ensure_db_open(db):
    """Re-open cli_db if the CLI command closed its connection."""
    if db._connection.db is None:
        asyncio.run(db.initialize())


@pytest.fixture
def cli_env(cli_db, cli_init_patch):
    with cli_init_patch(
        cli_db,
        "tg_agent.cli.commands.channel.runtime.init_db",
        "tg_agent.cli.commands.test.runtime.init_db",
        config=AppConfig(),
    ):
        yield cli_db


@pytest.fixture
def cli_env_with_mock_pool(cli_env):
    mock_pool = AsyncMock()
    mock_pool.clients = {"+70001112233": MagicMock()}
    mock_pool.disconnect_all = AsyncMock()
    mock_pool.release_client = AsyncMock()
    mock_pool.fetch_channel_meta = AsyncMock(return_value=None)

    mock_client = AsyncMock()
    mock_client.get_dialogs = AsyncMock()
    mock_pool.get_available_client = AsyncMock(
        return_value=(mock_client, "+70001112233"),
    )

    async def fake_init_pool(config, db, **_kwargs):
        from tg_shared.auth import TelegramAuth

        return TelegramAuth(0, ""), mock_pool

    with patch(
        "tg_agent.cli.commands.channel.runtime.init_pool",
        side_effect=fake_init_pool,
    ):
        yield cli_env, mock_pool


class TestCLIChannelExtended:
    def test_add_success(self, cli_env_with_mock_pool, capsys):
        db, pool = cli_env_with_mock_pool
        pool.resolve_channel.return_value = _chan(
            12345,
            "New Channel",
            "new_chan",
        )
        from tg_agent.cli.commands.channel import run

        run(_ns(channel_action="add", identifier="@new_chan"))
        out = capsys.readouterr().out
        assert "Added channel: New Channel (12345)" in out

        # Verify it was added to DB
        _ensure_db_open(db)
        ch = asyncio.run(db.get_channel_by_channel_id(12345))
        assert ch is not None
        assert ch.title == "New Channel"

    def test_add_deactivated(self, cli_env_with_mock_pool, capsys):
        db, pool = cli_env_with_mock_pool
        pool.resolve_channel.return_value = _chan(
            67890,
            "Scam Channel",
            "scam_chan",
            "scam",
            True,
        )
        from tg_agent.cli.commands.channel import run

        run(_ns(channel_action="add", identifier="@scam_chan"))
        out = capsys.readouterr().out
        assert "WARN: deactivated, type=scam" in out

        _ensure_db_open(db)
        ch = asyncio.run(db.get_channel_by_channel_id(67890))
        assert ch is not None
        assert ch.is_active is False

    def test_import_success(self, cli_env_with_mock_pool, capsys):
        db, pool = cli_env_with_mock_pool
        pool.resolve_channel.side_effect = [
            _chan(1, "Ch1", "u1"),
            _chan(2, "Ch2", "u2"),
        ]
        from tg_agent.cli.commands.channel import run

        run(_ns(channel_action="import", source="u1, u2"))
        out = capsys.readouterr().out
        assert "Added: 2" in out
        assert "OK: u1 — Ch1 (1)" in out
        assert "OK: u2 — Ch2 (2)" in out

    def test_import_with_skips_and_fails(self, cli_env_with_mock_pool, capsys):
        db, pool = cli_env_with_mock_pool
        # Add one existing channel
        asyncio.run(db.add_channel(Channel(channel_id=1, title="Ch1")))

        pool.resolve_channel.side_effect = [
            _chan(1, "Ch1", "u1"),
            None,  # Failed to resolve
            _chan(3, "Ch3", "u3"),
        ]
        from tg_agent.cli.commands.channel import run

        # #1965: the table stays on stdout; the identifier that failed fails the command.
        with pytest.raises(typer.Exit) as excinfo:
            run(_ns(channel_action="import", source="u1, u2, u3"))
        assert excinfo.value.exit_code == 1
        out = capsys.readouterr().out
        assert "Added: 1" in out
        assert "Skipped: 1" in out
        assert "Failed: 1" in out

    def test_stats_single_queues_worker_command(self, cli_env, capsys):
        """`channel stats <id>` hands off to the worker; no own pool (#1569)."""
        db = cli_env
        pk = asyncio.run(db.add_channel(Channel(channel_id=100, title="StatsChan")))

        init_pool = AsyncMock()
        with patch("tg_agent.cli.commands.channel.runtime.init_pool", init_pool):
            from tg_agent.cli.commands.channel import run

            run(_ns(channel_action="stats", identifier=str(pk), all=False))

        init_pool.assert_not_awaited()
        assert "Queued stats collection" in capsys.readouterr().out

        _ensure_db_open(db)
        commands = asyncio.run(db.repos.telegram_commands.list_commands(limit=5))
        assert [c.command_type for c in commands] == ["channels.collect_stats"]
        assert commands[0].payload == {"channel_pk": pk}

    def test_stats_all_queues_stats_task(self, cli_env, capsys):
        """`channel stats --all` refreshes missing AND stale stats (#1569 review).

        Same selection as the old collector path: channels without any stats,
        plus ones older than ``stats_all_skip_fresh_hours`` — never-collected
        first, then oldest. Fresh snapshots stay untouched.
        """
        db = cli_env
        asyncio.run(db.add_channel(Channel(channel_id=111, title="NoStats")))
        asyncio.run(db.add_channel(Channel(channel_id=444, title="StaleStats")))
        asyncio.run(db.add_channel(Channel(channel_id=222, title="FreshStats")))
        asyncio.run(
            db.save_channel_stats(ChannelStats(channel_id=444, subscriber_count=10))
        )
        asyncio.run(
            db.save_channel_stats(ChannelStats(channel_id=222, subscriber_count=10))
        )
        stale_ts = (datetime.now(timezone.utc) - timedelta(hours=48)).isoformat()
        asyncio.run(
            db.execute_write(
                "UPDATE channel_stats SET collected_at = ? WHERE channel_id = ?",
                (stale_ts, 444),
            )
        )

        init_pool = AsyncMock()
        with patch("tg_agent.cli.commands.channel.runtime.init_pool", init_pool):
            from tg_agent.cli.commands.channel import run

            run(_ns(channel_action="stats", identifier=None, all=True))

        init_pool.assert_not_awaited()
        out = capsys.readouterr().out
        assert "Queued stats task" in out
        # Default per-run cap is 10 — both candidates fit under it.
        assert "1 more stale channels" not in out

        _ensure_db_open(db)
        task = asyncio.run(db.get_active_stats_task())
        assert task is not None
        assert task.payload.channel_ids == [111, 444]

    def test_stats_all_skips_when_task_already_active(self, cli_env, capsys):
        """An active STATS_ALL task must not get a duplicate (#1569 race)."""
        db = cli_env
        asyncio.run(db.add_channel(Channel(channel_id=333, title="Ch")))
        asyncio.run(db.create_stats_task(StatsAllTaskPayload(channel_ids=[333])))

        with patch("tg_agent.cli.commands.channel.runtime.init_pool", AsyncMock()):
            from tg_agent.cli.commands.channel import run

            run(_ns(channel_action="stats", identifier=None, all=True))

        out = capsys.readouterr().out
        assert "already active" in out

        _ensure_db_open(db)
        tasks = asyncio.run(db.get_collection_tasks(limit=10))
        stats_tasks = [t for t in tasks if t.task_type.value == "stats_all"]
        assert len(stats_tasks) == 1

    def test_refresh_types_success(self, cli_env_with_mock_pool, capsys):
        db, pool = cli_env_with_mock_pool
        asyncio.run(
            db.add_channel(
                Channel(
                    channel_id=101,
                    title="T1",
                    username="u1",
                    is_active=True,
                )
            )
        )
        asyncio.run(
            db.add_channel(
                Channel(
                    channel_id=102,
                    title="T2",
                    username="u2",
                    is_active=True,
                )
            )
        )

        pool.resolve_channel.side_effect = [
            _chan(101, "T1", "u1", "supergroup"),
            _chan(102, "T2", "u2", "scam", True),
        ]

        from tg_agent.cli.commands.channel import run

        run(_ns(channel_action="refresh-types"))

        out = capsys.readouterr().out
        assert "OK: T1 → supergroup" in out
        assert "DEACTIVATED (scam): T2" in out

        _ensure_db_open(db)
        ch1 = asyncio.run(db.get_channel_by_channel_id(101))
        assert ch1.channel_type == "supergroup"
        ch2 = asyncio.run(db.get_channel_by_channel_id(102))
        assert ch2.is_active is False

    def test_add_no_client_error(self, cli_env_with_mock_pool, capsys):
        db, pool = cli_env_with_mock_pool
        pool.resolve_channel.side_effect = RuntimeError("no_client")
        from tg_agent.cli.commands.channel import run

        # #1965: the reason goes to stderr and the command exits 1.
        with pytest.raises(typer.Exit):
            run(_ns(channel_action="add", identifier="@any"))
        assert "No connected accounts" in capsys.readouterr().err

    def test_add_general_error(self, cli_env_with_mock_pool, capsys):
        db, pool = cli_env_with_mock_pool
        pool.resolve_channel.side_effect = Exception("boom")
        from tg_agent.cli.commands.channel import run

        with pytest.raises(typer.Exit):
            run(_ns(channel_action="add", identifier="@any"))
        assert "Could not resolve channel" in capsys.readouterr().err

    def test_import_from_file(self, cli_env_with_mock_pool, capsys, tmp_path):
        db, pool = cli_env_with_mock_pool
        import_file = tmp_path / "channels.txt"
        import_file.write_text("@chan1\n@chan2")

        pool.resolve_channel.side_effect = [
            _chan(10, "C1", "chan1"),
            _chan(20, "C2", "chan2"),
        ]
        from tg_agent.cli.commands.channel import run

        run(_ns(channel_action="import", source=str(import_file)))
        out = capsys.readouterr().out
        assert "Added: 2" in out

    def test_import_from_file_keeps_a_bare_username(self, cli_env_with_mock_pool, capsys, tmp_path):
        """#2039: a file is read like the text argument — a bare username is not dropped."""
        db, pool = cli_env_with_mock_pool
        import_file = tmp_path / "channels.txt"
        import_file.write_text("@ml_notes_example\ndev_spot_example")

        pool.resolve_channel.side_effect = [
            _chan(10, "C1", "ml_notes_example"),
            _chan(20, "C2", "dev_spot_example"),
        ]
        from tg_agent.cli.commands.channel import run

        run(_ns(channel_action="import", source=str(import_file)))
        out = capsys.readouterr().out
        assert "OK: @ml_notes_example — C1 (10)" in out
        assert "OK: dev_spot_example — C2 (20)" in out
        assert "Total: 2, Added: 2, Skipped: 0, Failed: 0" in out

        _ensure_db_open(db)
        assert {ch.channel_id for ch in asyncio.run(db.get_channels())} == {10, 20}

    def test_import_from_csv_does_not_take_the_header_for_a_channel(
        self, cli_env_with_mock_pool, capsys, tmp_path
    ):
        """#2106: a single-column csv opens with the row naming its column. Like
        Telegram, the resolver answers the header too — by its shape it is a
        channel — and must never be asked for it."""
        db, pool = cli_env_with_mock_pool
        import_file = tmp_path / "channels.csv"
        import_file.write_text("username\n@chan_one\n@chan_two")

        asked: list[str] = []

        async def resolve(identifier: str):
            asked.append(identifier)
            return _chan(100 + len(asked), f"Chan {len(asked)}", identifier.lstrip("@"))

        pool.resolve_channel.side_effect = resolve
        from tg_agent.cli.commands.channel import run

        run(_ns(channel_action="import", source=str(import_file)))
        out = capsys.readouterr().out
        assert asked == ["@chan_one", "@chan_two"]
        assert "Total: 2, Added: 2, Skipped: 0, Failed: 0" in out

        _ensure_db_open(db)
        assert {ch.channel_id for ch in asyncio.run(db.get_channels())} == {101, 102}

    def test_import_from_csv_header_does_not_fail_the_command(
        self, cli_env_with_mock_pool, capsys, tmp_path
    ):
        """A header that is no channel at all is not a failed identifier: the two
        rows of the file are imported and the command exits 0."""
        db, pool = cli_env_with_mock_pool
        import_file = tmp_path / "channels.csv"
        import_file.write_text("Канал\n@chan_one\n@chan_two")

        channels = {
            "@chan_one": _chan(10, "C1", "chan_one"),
            "@chan_two": _chan(20, "C2", "chan_two"),
        }
        pool.resolve_channel.side_effect = lambda identifier: channels.get(identifier)
        from tg_agent.cli.commands.channel import run

        run(_ns(channel_action="import", source=str(import_file)))
        out = capsys.readouterr().out
        assert "FAIL" not in out
        assert "Total: 2, Added: 2, Skipped: 0, Failed: 0" in out

        _ensure_db_open(db)
        assert {ch.channel_id for ch in asyncio.run(db.get_channels())} == {10, 20}

    def test_import_no_client_error(self, cli_env_with_mock_pool, capsys):
        db, pool = cli_env_with_mock_pool
        pool.resolve_channel.side_effect = RuntimeError("no_client")
        from tg_agent.cli.commands.channel import run

        # #1965: the summary stays on stdout; the account is the reason, on stderr.
        with pytest.raises(typer.Exit) as excinfo:
            run(_ns(channel_action="import", source="@any"))
        assert excinfo.value.exit_code == 1
        captured = capsys.readouterr()
        assert "Failed: 1" in captured.out
        assert (
            "1 of 1 channel(s) could not be imported — no connected account." in captured.err
        )

    def test_import_paused_lookup_stops_and_names_the_refusal(self, cli_env_with_mock_pool, capsys):
        """#2059: a paused lookup will not free up mid-import — the loop stops
        like the no-account case (one pick, not one per identifier) and the
        closing line names the refusal with its deadline."""
        from telethon_floodgate import TelegramRateLimitedError

        db, pool = cli_env_with_mock_pool
        pool.resolve_channel.side_effect = TelegramRateLimitedError(
            "+70000000001",
            "resolve",
            3600,
            message="username resolve deferred: every connected account is paused "
            "by the local flood guard (family: resolve) until "
            "2026-12-06T12:00:00+00:00; retry in 3600s",
        )
        from tg_agent.cli.commands.channel import run

        with pytest.raises(typer.Exit) as excinfo:
            run(_ns(channel_action="import", source="@any,@other"))
        assert excinfo.value.exit_code == 1
        captured = capsys.readouterr()
        assert "Failed: 2" in captured.out
        assert pool.resolve_channel.await_count == 1, "one pick, not one per identifier"
        assert "could not be imported: username resolve deferred" in captured.err
        assert "retry in 3600s" in captured.err

    def test_stats_unknown_identifier(self, cli_env, capsys):
        # A missing target is a failure: exit 1, the reason on stderr (#1933).
        with patch("tg_agent.cli.commands.channel.runtime.init_pool", AsyncMock()):
            from tg_agent.cli.commands.channel import run

            with pytest.raises(typer.Exit) as excinfo:
                run(_ns(channel_action="stats", identifier="99999", all=False))
        assert excinfo.value.exit_code == 1
        assert "Channel '99999' not found" in capsys.readouterr().err

    def test_refresh_types_resolve_exception(self, cli_env_with_mock_pool, capsys):
        db, pool = cli_env_with_mock_pool
        asyncio.run(
            db.add_channel(
                Channel(channel_id=101, title="T1", is_active=True),
            )
        )
        pool.resolve_channel.side_effect = Exception("resolve error")
        from tg_agent.cli.commands.channel import run

        run(_ns(channel_action="refresh-types"))
        out = capsys.readouterr().out
        assert "Skipped: 1" in out

    def test_refresh_types_not_found(self, cli_env_with_mock_pool, capsys):
        db, pool = cli_env_with_mock_pool
        asyncio.run(
            db.add_channel(
                Channel(channel_id=101, title="T1", is_active=True),
            )
        )
        # Definitive not-found returns the {"gone": True} sentinel (audit #835/8).
        pool.resolve_channel.return_value = {"gone": True}
        from tg_agent.cli.commands.channel import run

        run(_ns(channel_action="refresh-types"))
        out = capsys.readouterr().out
        assert "DEACTIVATED: T1" in out

    def test_refresh_types_preserves_human_reactivation(self, cli_env_with_mock_pool, capsys):
        db, pool = cli_env_with_mock_pool
        pk = asyncio.run(
            db.add_channel(
                Channel(channel_id=101, title="T1", is_active=True),
            )
        )
        # A later automatic "gone" result must not override an operator's
        # explicit decision to keep the channel active.
        asyncio.run(db.set_channel_active(pk, False, origin="human"))
        asyncio.run(db.set_channel_active(pk, True, origin="human"))
        pool.resolve_channel.return_value = {"gone": True}

        from tg_agent.cli.commands.channel import run

        run(_ns(channel_action="refresh-types"))
        out = capsys.readouterr().out
        assert "DEACTIVATED: T1" not in out
        assert "Skipped: 1" in out

        _ensure_db_open(db)
        channel = asyncio.run(db.get_channel_by_pk(pk))
        assert channel is not None
        assert channel.is_active is True

    def test_refresh_types_defers_terminal_stamped_rows(self, cli_env_with_mock_pool, capsys):
        """#2363: the bulk pass honours the terminal stamp like the bulk enqueue
        and refresh-card --all do — a stamped row is resolved by no run."""
        db, pool = cli_env_with_mock_pool
        asyncio.run(
            db.add_channel(
                Channel(channel_id=103, title="Live", username="live103", is_active=True)
            )
        )
        dead_pk = asyncio.run(
            db.add_channel(
                Channel(channel_id=104, title="Dead", username="dead104", is_active=True)
            )
        )
        asyncio.run(
            db.repos.channels.set_channel_terminal(
                dead_pk, "UsernameNotOccupiedError", datetime.now(timezone.utc)
            )
        )
        pool.resolve_channel.side_effect = [_chan(103, "Live", "live103", "channel")]

        from tg_agent.cli.commands.channel import run

        run(_ns(channel_action="refresh-types"))
        out = capsys.readouterr().out
        assert "Deferred (terminal stamps): 1" in out
        assert "OK: Live" in out
        assert pool.resolve_channel.await_count == 1
        assert pool.resolve_channel.await_args.args[0] == "live103"

    def test_refresh_types_gone_kept_active_by_an_operator_is_stamped_terminal(
        self, cli_env_with_mock_pool, capsys
    ):
        """#2363: a gone row the operator kept active carries the stamp the pool's
        answer names — otherwise every pass resolves the dead name again."""
        db, pool = cli_env_with_mock_pool
        pk = asyncio.run(
            db.add_channel(
                Channel(channel_id=105, title="Kept", username="kept105", is_active=True),
            )
        )
        asyncio.run(db.set_channel_active(pk, False, origin="human"))
        asyncio.run(db.set_channel_active(pk, True, origin="human"))
        pool.resolve_channel.return_value = {"gone": True, "code": "UsernameNotOccupiedError"}

        from tg_agent.cli.commands.channel import run

        run(_ns(channel_action="refresh-types"))
        assert "Skipped: 1" in capsys.readouterr().out

        _ensure_db_open(db)
        channel = asyncio.run(db.get_channel_by_pk(pk))
        assert channel is not None
        assert channel.is_active is True  # the operator's decision stands
        assert channel.terminal_code == "UsernameNotOccupiedError"
        assert channel.terminal_at is not None

    def test_refresh_types_quarantine_with_a_dead_username_is_stamped_terminal(
        self, cli_env_with_mock_pool, capsys
    ):
        """#2363: the owner cannot confirm the id, but the stored username is
        dead — quarantined as before (#875) and stamped, so the next pass defers it."""
        db, pool = cli_env_with_mock_pool
        pk = asyncio.run(
            db.add_channel(
                Channel(channel_id=106, title="Quarantined", username="dead106", is_active=True),
            )
        )
        pool.resolve_channel.return_value = {
            "review": True, "reason": "numeric_unresolved", "code": "UsernameNotOccupiedError",
        }

        from tg_agent.cli.commands.channel import run

        run(_ns(channel_action="refresh-types"))
        out = capsys.readouterr().out
        assert "QUARANTINE: Quarantined (@dead106) — numeric_unresolved" in out
        assert "stamped terminal (UsernameNotOccupiedError)" in out

        _ensure_db_open(db)
        channel = asyncio.run(db.get_channel_by_pk(pk))
        assert channel is not None
        assert channel.needs_review is True
        assert channel.terminal_code == "UsernameNotOccupiedError"

    def test_refresh_types_gone_without_a_username_verdict_is_not_stamped(
        self, cli_env_with_mock_pool, capsys
    ):
        """A username-less row gone on its owner is one account's answer (#1245):
        kept active by the operator as before, and never stamped by this pass."""
        db, pool = cli_env_with_mock_pool
        pk = asyncio.run(
            db.add_channel(
                Channel(channel_id=107, title="Nameless", is_active=True),
            )
        )
        asyncio.run(db.set_channel_active(pk, True, origin="human"))
        pool.resolve_channel.return_value = {"gone": True}

        from tg_agent.cli.commands.channel import run

        run(_ns(channel_action="refresh-types"))
        assert "Skipped: 1" in capsys.readouterr().out

        _ensure_db_open(db)
        channel = asyncio.run(db.get_channel_by_pk(pk))
        assert channel is not None
        assert channel.is_active is True
        assert channel.terminal_code is None

    def test_refresh_types_flood_wait_stamps_nothing(self, cli_env_with_mock_pool, capsys):
        """A refused lookup is no verdict (#2150): the row is skipped, not stamped."""
        db, pool = cli_env_with_mock_pool
        pk = asyncio.run(
            db.add_channel(
                Channel(channel_id=108, title="Flooded", username="flooded108", is_active=True),
            )
        )
        pool.resolve_channel.side_effect = HandledFloodWaitError(FloodWaitInfo(
            operation="resolve_channel", phone="+79000000001", wait_seconds=5,
            next_available_at_utc=datetime.now(timezone.utc), detail="flood 5s",
        ))

        from tg_agent.cli.commands.channel import run

        run(_ns(channel_action="refresh-types"))
        assert "Skipped: 1" in capsys.readouterr().out

        _ensure_db_open(db)
        channel = asyncio.run(db.get_channel_by_pk(pk))
        assert channel is not None
        assert channel.terminal_code is None
        assert channel.channel_type is None

    @pytest.mark.parametrize("numeric_live", [True, False], ids=["live-by-its-id", "gone-by-its-id"])
    def test_refresh_types_stale_username_is_classified_not_skipped(
        self, cli_env_with_mock_pool, capsys, numeric_live
    ):
        """#2317: a row whose stored @username belongs to nobody printed `SKIP … type
        still unknown`. Telethon reports the vacated name as a ValueError, the typed arm
        never matched, and without the gone sentinel the #858 numeric fallback never
        ran. With the real resolver behind the CLI the row is classified: live by its
        id (`OK`), or deactivated once the owning account confirms the id is gone."""
        from tg_agent.telegram.client_pool import ClientPool

        db, _mock_pool = cli_env_with_mock_pool
        asyncio.run(
            db.add_channel(
                Channel(channel_id=1900000131, title="T1", username="nobody_2317", is_active=True)
            )
        )

        live = SimpleNamespace(id=1900000131, title="T1", broadcast=True, megagroup=False,
                               gigagroup=False, forum=False, monoforum=False, scam=False,
                               fake=False, restricted=False)

        async def resolve_entity_with_warm(_session, _phone, peer, **_kwargs):
            if isinstance(peer, str):
                raise vacant_username_miss("nobody_2317")
            if numeric_live:
                return live
            raise telethon_miss(
                "Could not find the input entity for PeerChannel(channel_id=1900000131)."
            )

        session = MagicMock()
        pool = ClientPool(MagicMock(api_id=1, api_hash="hash", proxy=None), MagicMock())
        pool.clients = {"+79000000001": session}
        pool.get_available_client = AsyncMock(return_value=(session, "+79000000001"))
        pool.get_client_by_phone = AsyncMock(return_value=(session, "+79000000001"))
        pool.release_client = AsyncMock()
        pool.remember_channel_phone = AsyncMock()
        pool._owner_phone_for = AsyncMock(return_value="+79000000001")
        pool.resolve_entity_with_warm = AsyncMock(  # type: ignore[method-assign]
            side_effect=resolve_entity_with_warm
        )
        pool.disconnect_all = AsyncMock()

        async def fake_init_pool(config, db_, **_kwargs):
            from tg_shared.auth import TelegramAuth

            return TelegramAuth(0, ""), pool

        from tg_agent.cli.commands.channel import run

        with patch("tg_agent.cli.commands.channel.runtime.init_pool", side_effect=fake_init_pool):
            run(_ns(channel_action="refresh-types"))

        out = capsys.readouterr().out
        assert "SKIP: T1" not in out
        _ensure_db_open(db)
        ch = asyncio.run(db.get_channel_by_channel_id(1900000131))
        if numeric_live:
            assert "OK: T1 → channel" in out
            assert ch.is_active is True
        else:
            assert "DEACTIVATED: T1 (@nobody_2317) — not found" in out
            assert ch.is_active is False

    def test_collect_success(self, cli_env_with_mock_pool, capsys):
        db, pool = cli_env_with_mock_pool
        ch_id = asyncio.run(
            db.add_channel(
                Channel(channel_id=103, title="CollectMe"),
            )
        )

        with patch(
            "tg_agent.cli.commands.channel.Collector",
        ) as mock_collector:
            inst = mock_collector.return_value
            inst.collect_single_channel = AsyncMock(return_value=42)

            from tg_agent.cli.commands.channel import run

            run(_ns(channel_action="collect", identifier=str(ch_id)))

        out = capsys.readouterr().out
        assert "Collected 42 messages" in out
        inst.collect_single_channel.assert_awaited_once()
        assert inst.collect_single_channel.call_args.kwargs["full"] is False
        assert inst.collect_single_channel.call_args.kwargs["force"] is True

        # Verify task status
        _ensure_db_open(db)
        tasks = asyncio.run(db.get_collection_tasks(limit=1))
        assert tasks[0].status == CollectionTaskStatus.COMPLETED
        assert tasks[0].messages_collected == 42

    def test_import_deactivated(self, cli_env_with_mock_pool, capsys):
        db, pool = cli_env_with_mock_pool
        pool.resolve_channel.return_value = _chan(
            99,
            "Deactivated",
            "u99",
            "scam",
            True,
        )
        from tg_agent.cli.commands.channel import run

        run(_ns(channel_action="import", source="u99"))
        out = capsys.readouterr().out
        assert "WARN (scam): u99" in out

    def test_stats_no_identifier_error(self, cli_env_with_mock_pool, capsys):
        from tg_agent.cli.commands.channel import run

        with pytest.raises(typer.Exit):
            run(_ns(channel_action="stats", identifier=None, all=False))
        assert "Specify a channel identifier or use --all" in capsys.readouterr().err

    def test_stats_not_found(self, cli_env_with_mock_pool, capsys):
        db, pool = cli_env_with_mock_pool
        from tg_agent.cli.commands.channel import run

        with pytest.raises(typer.Exit) as excinfo:
            run(
                _ns(
                    channel_action="stats",
                    identifier="999",
                    all=False,
                )
            )
        assert excinfo.value.exit_code == 1
        assert "not found" in capsys.readouterr().err

    def test_collect_not_found(self, cli_env_with_mock_pool, capsys):
        db, pool = cli_env_with_mock_pool
        from tg_agent.cli.commands.channel import run

        with pytest.raises(typer.Exit) as excinfo:
            run(_ns(channel_action="collect", identifier="999"))
        assert excinfo.value.exit_code == 1
        assert "not found" in capsys.readouterr().err

    def test_refresh_types_prefetch_error(self, cli_env_with_mock_pool, capsys):
        db, pool = cli_env_with_mock_pool

        async def _test():
            mock_client, _ = await pool.get_available_client()
            mock_client.get_dialogs.side_effect = Exception(
                "prefetch failed",
            )

        asyncio.run(_test())

        from tg_agent.cli.commands.channel import run

        run(_ns(channel_action="refresh-types"))
        # Should continue even if prefetch fails
        assert "Active channels to check" in capsys.readouterr().out

    def test_refresh_types_with_null_type(self, cli_env_with_mock_pool, capsys):
        db, pool = cli_env_with_mock_pool
        asyncio.run(
            db.add_channel(
                Channel(
                    channel_id=105,
                    title="NullType",
                    channel_type=None,
                )
            )
        )
        pool.resolve_channel.return_value = _chan(
            105,
            "NullType",
            "u105",
        )
        from tg_agent.cli.commands.channel import run

        run(_ns(channel_action="refresh-types"))
        out = capsys.readouterr().out
        assert "missing type: 1" in out

    def test_collect_error(self, cli_env_with_mock_pool, capsys):
        db, _pool = cli_env_with_mock_pool
        ch_id = asyncio.run(
            db.add_channel(
                Channel(channel_id=103, title="CollectMe"),
            )
        )
        with patch(
            "tg_agent.cli.commands.channel.Collector",
        ) as mock_collector:
            inst = mock_collector.return_value
            inst.collect_single_channel = AsyncMock(
                side_effect=Exception("collect fail"),
            )
            from tg_agent.cli.commands.channel import run

            with pytest.raises(Exception, match="collect fail"):
                run(
                    _ns(
                        channel_action="collect",
                        identifier=str(ch_id),
                    )
                )
        _ensure_db_open(db)
        tasks = asyncio.run(db.get_collection_tasks(limit=1))
        assert tasks[0].status == CollectionTaskStatus.FAILED
        assert "collect fail" in tasks[0].error

    def test_collect_username_resolve_rate_limited_reschedules(self, cli_env_with_mock_pool, capsys):
        db, _pool = cli_env_with_mock_pool
        ch_id = asyncio.run(
            db.add_channel(
                Channel(channel_id=104, title="CollectRateLimited"),
            )
        )

        from tg_agent.telegram.collector import UsernameResolveRateLimitedError

        inst = None
        with patch("tg_agent.cli.commands.channel.Collector") as mock_collector:
            inst = mock_collector.return_value
            inst.collect_single_channel = AsyncMock(
                side_effect=UsernameResolveRateLimitedError("+7001", 28)
            )
            from tg_agent.cli.commands.channel import run

            run(
                _ns(
                    channel_action="collect",
                    identifier=str(ch_id),
                )
            )

        out = capsys.readouterr().out
        assert "resolve_username rate-limited" in out
        assert inst is not None
        inst.collect_single_channel.assert_awaited_once()
        _ensure_db_open(db)
        tasks = asyncio.run(db.get_collection_tasks(limit=1))
        assert tasks[0].status == CollectionTaskStatus.PENDING
        assert tasks[0].run_after is not None
        assert "resolve_username rate-limited" in (tasks[0].note or "")

    def test_collect_username_resolve_flood_wait_reschedules(self, cli_env_with_mock_pool, capsys):
        # A long resolve FloodWait raises UsernameResolveFloodWaitDeferredError out of
        # collect_single_channel; the collect handler must defer (PENDING + run_after),
        # not fall into the broad Exception handler and mark the task FAILED.
        from datetime import datetime, timedelta, timezone

        db, _pool = cli_env_with_mock_pool
        ch_id = asyncio.run(
            db.add_channel(
                Channel(channel_id=105, title="CollectFloodWaitDeferred"),
            )
        )

        from tg_agent.telegram.collector import UsernameResolveFloodWaitDeferredError

        next_available_at = datetime.now(timezone.utc) + timedelta(minutes=30)
        inst = None
        with patch("tg_agent.cli.commands.channel.Collector") as mock_collector:
            inst = mock_collector.return_value
            inst.collect_single_channel = AsyncMock(
                side_effect=UsernameResolveFloodWaitDeferredError(
                    wait_seconds=1800,
                    next_available_at=next_available_at,
                )
            )
            from tg_agent.cli.commands.channel import run

            run(
                _ns(
                    channel_action="collect",
                    identifier=str(ch_id),
                )
            )

        out = capsys.readouterr().out
        assert "resolve_username Flood Wait" in out
        assert inst is not None
        inst.collect_single_channel.assert_awaited_once()
        _ensure_db_open(db)
        tasks = asyncio.run(db.get_collection_tasks(limit=1))
        assert tasks[0].status == CollectionTaskStatus.PENDING
        assert tasks[0].error is None
        assert tasks[0].run_after is not None
        assert tasks[0].run_after >= next_available_at
        assert "Flood Wait на resolve_username" in (tasks[0].note or "")


class TestCLITestExtended:
    def test_read_checks_with_errors(self, cli_env, capsys):
        # Mock db methods to raise exceptions
        cli_env.get_stats = AsyncMock(
            side_effect=Exception("stats fail"),
        )
        cli_env.get_accounts = AsyncMock(
            side_effect=Exception("acc fail"),
        )
        cli_env.get_channels_with_counts = AsyncMock(
            side_effect=Exception("chan fail"),
        )

        from tg_agent.cli.commands.test import run

        init_db_mock = AsyncMock(return_value=(AppConfig(), cli_env))
        with (
            patch(
                "tg_agent.cli.commands.test.runtime.init_db",
                side_effect=init_db_mock,
            ),
            pytest.raises(SystemExit),
        ):
            run(_ns(command="test", test_action="read"))
        out = capsys.readouterr().out
        assert "stats fail" in out
        assert "acc fail" in out
        assert "chan fail" in out

    def test_write_checks_with_empty_db(self, cli_env, capsys):
        # Empty DB (no accounts, no channels)
        from tg_agent.cli.commands.test import run

        init_db_mock = AsyncMock(
            return_value=(AppConfig(), cli_env),
        )
        with patch(
            "tg_agent.cli.commands.test.runtime.init_db",
            side_effect=init_db_mock,
        ):
            run(_ns(command="test", test_action="write"))
        out = capsys.readouterr().out
        # In current test setup, it might not skip if we don't
        # ensure the DB copy is also empty.
        # But we'll at least cover the code paths.
        assert "write_db_copy" in out

    def test_telegram_live_checks_no_accounts(
        self,
        cli_env_with_mock_pool,
        capsys,
    ):
        db, pool = cli_env_with_mock_pool
        pool.clients = {}  # No accounts

        from tg_agent.cli.commands.test import run

        init_db = AsyncMock(return_value=(AppConfig(), db))
        init_pool = AsyncMock(return_value=(None, pool))
        with patch(
            "tg_agent.cli.commands.test.runtime.init_db",
            side_effect=init_db,
        ):
            with patch(
                "tg_agent.cli.commands.test.runtime.init_pool",
                side_effect=init_pool,
            ):
                run(_ns(command="test", test_action="telegram"))
        out = capsys.readouterr().out
        assert "tg_pool_init" in out

    def test_telegram_live_checks_full_mock(
        self,
        cli_env_with_mock_pool,
        capsys,
    ):
        db, pool = cli_env_with_mock_pool
        # Add channel to avoid skips
        asyncio.run(
            db.add_channel(
                Channel(
                    channel_id=1,
                    title="Ch1",
                    username="u1",
                    is_active=True,
                )
            )
        )

        # Mock various Telegram calls
        pool.get_users_info.return_value = [MagicMock(phone="+7999")]
        pool.get_dialogs.return_value = [{"id": 1, "title": "D1"}]
        pool.resolve_channel.return_value = {
            "channel_id": 1,
            "title": "Ch1",
        }

        mock_client, _ = asyncio.run(pool.get_available_client())
        mock_client.get_entity.return_value = MagicMock(id=1)

        # Mock iter_messages
        async def mock_iter(*args, **kwargs):
            m = MagicMock()
            m.id = 100
            m.text = "test msg"
            m.sender_id = 123
            from datetime import datetime, timezone

            m.date = datetime.now(timezone.utc)
            m.media = None
            sender_patch = patch(
                "tg_agent.telegram.collector.Collector._get_sender_name",
                return_value="Test Sender",
            )
            media_patch = patch(
                "tg_agent.telegram.collector.Collector._get_media_type",
                return_value="text",
            )
            with sender_patch, media_patch:
                yield m

        mock_client.iter_messages = mock_iter

        with patch(
            "tg_agent.telegram.collector.Collector",
        ) as mock_collector:
            inst = mock_collector.return_value
            inst.collect_channel_stats = AsyncMock(
                return_value=MagicMock(subscriber_count=100),
            )

            with patch(
                "tg_agent.search.engine.SearchEngine",
            ) as mock_engine:
                engine_inst = mock_engine.return_value
                engine_inst.search_my_chats = AsyncMock(
                    return_value=MagicMock(total=5, error=None, flood_wait=None),
                )
                engine_inst.search_in_channel = AsyncMock(
                    return_value=MagicMock(total=3, error=None, flood_wait=None),
                )
                engine_inst.search_telegram = AsyncMock(
                    return_value=MagicMock(
                        total=0,
                        error="Premium needed",
                        flood_wait=None,
                    ),
                )
                engine_inst.check_search_quota = AsyncMock(
                    return_value={"left": 10},
                )

                from tg_agent.cli.commands.test import run

                init_db = AsyncMock(
                    return_value=(AppConfig(), db),
                )
                init_pool = AsyncMock(
                    return_value=(None, pool),
                )
                with patch(
                    "tg_agent.cli.commands.test.runtime.init_db",
                    side_effect=init_db,
                ):
                    with patch(
                        "tg_agent.cli.commands.test.runtime.init_pool",
                        side_effect=init_pool,
                    ):
                        run(
                            _ns(
                                command="test",
                                test_action="telegram",
                            )
                        )

        out = capsys.readouterr().out
        assert "tg_users_info" in out
        assert "tg_get_dialogs" in out
        assert "tg_resolve_channel" in out
        assert "tg_warm_dialog_cache" in out
        assert "tg_iter_messages" in out
        assert "tg_channel_stats" in out
        assert "tg_search_my_chats" in out
        assert "tg_search_premium" in out
        assert "tg_search_quota" in out

    def test_telegram_live_checks_skip_remaining_steps_after_flood_wait(
        self,
        cli_env_with_mock_pool,
        capsys,
    ):
        db, pool = cli_env_with_mock_pool
        asyncio.run(
            db.add_channel(
                Channel(
                    channel_id=1,
                    title="Ch1",
                    username="u1",
                    is_active=True,
                )
            )
        )

        pool.get_users_info.return_value = [MagicMock(phone="+7999")]
        pool.get_dialogs.return_value = [{"id": 1, "title": "D1"}]
        pool.resolve_channel.return_value = {
            "channel_id": 1,
            "title": "Ch1",
        }

        mock_client, _ = asyncio.run(pool.get_available_client())
        mock_client.get_entity.return_value = MagicMock(id=1)

        async def mock_iter(*args, **kwargs):
            m = MagicMock()
            m.id = 100
            m.text = "test msg"
            m.sender_id = 123
            from datetime import datetime, timezone

            m.date = datetime.now(timezone.utc)
            m.media = None
            sender_patch = patch(
                "tg_agent.telegram.collector.Collector._get_sender_name",
                return_value="Test Sender",
            )
            media_patch = patch(
                "tg_agent.telegram.collector.Collector._get_media_type",
                return_value="text",
            )
            with sender_patch, media_patch:
                yield m

        mock_client.iter_messages = mock_iter

        with patch("tg_agent.telegram.collector.Collector") as mock_collector:
            inst = mock_collector.return_value
            inst.collect_channel_stats = AsyncMock(
                return_value=MagicMock(subscriber_count=100),
            )

            with patch("tg_agent.search.engine.SearchEngine") as mock_engine:
                engine_inst = mock_engine.return_value
                from datetime import datetime, timezone

                flood_wait = FloodWaitInfo(
                    operation="tg_search_my_chats",
                    phone="+7999",
                    wait_seconds=61,
                    next_available_at_utc=datetime.now(timezone.utc),
                    detail="Flood wait 61s until 2026-03-19T03:00:00+00:00 UTC for +7999",
                )
                engine_inst.search_my_chats = AsyncMock(
                    return_value=MagicMock(
                        total=0,
                        error=flood_wait.detail,
                        flood_wait=flood_wait,
                    ),
                )
                engine_inst.search_in_channel = AsyncMock(
                    return_value=MagicMock(total=3, error=None, flood_wait=None),
                )
                engine_inst.search_telegram = AsyncMock(
                    return_value=MagicMock(total=1, error=None, flood_wait=None),
                )
                engine_inst.check_search_quota = AsyncMock(return_value={"left": 10})
                pool.get_stats_availability = AsyncMock(
                    return_value=MagicMock(
                        state="all_flooded",
                        retry_after_sec=61,
                        next_available_at_utc=datetime.now(timezone.utc),
                    )
                )

                from tg_agent.cli.commands.test import run

                init_db = AsyncMock(return_value=(AppConfig(), db))
                init_pool = AsyncMock(return_value=(None, pool))
                with patch(
                    "tg_agent.cli.commands.test.runtime.init_db",
                    side_effect=init_db,
                ):
                    with patch(
                        "tg_agent.cli.commands.test.runtime.init_pool",
                        side_effect=init_pool,
                    ):
                        run(
                            _ns(
                                command="test",
                                test_action="telegram",
                            )
                        )

        out = capsys.readouterr().out
        assert "tg_search_my_chats" in out
        assert "all clients are flood-waited" in out
        assert "tg_search_in_channel" not in out
        engine_inst.search_in_channel.assert_not_called()
        engine_inst.search_telegram.assert_not_called()
        engine_inst.check_search_quota.assert_not_called()
        assert pool.clients["+70001112233"].flood_sleep_threshold == 0

    def test_telegram_live_checks_waits_for_short_warm_dialog_flood(
        self,
        cli_env_with_mock_pool,
        capsys,
    ):
        from telethon.errors import FloodWaitError

        db, pool = cli_env_with_mock_pool
        asyncio.run(
            db.add_channel(
                Channel(
                    channel_id=1,
                    title="Ch1",
                    username="u1",
                    is_active=True,
                )
            )
        )

        pool.get_users_info.return_value = [MagicMock(phone="+7999")]
        pool.get_dialogs.return_value = [{"id": 1, "title": "D1"}]
        pool.resolve_channel.return_value = {
            "channel_id": 1,
            "title": "Ch1",
        }

        phone = "+70001112233"
        mock_client, _ = asyncio.run(pool.get_available_client())
        mock_client.get_entity.return_value = MagicMock(id=1)

        flood = FloodWaitError(request=None, capture=0)
        flood.seconds = 5
        mock_client.get_dialogs.side_effect = [flood, []]
        from datetime import datetime, timezone

        pool.get_available_client.side_effect = [
            (mock_client, phone),
            (mock_client, phone),
            (mock_client, phone),
        ]
        pool.get_stats_availability = AsyncMock(
            return_value=MagicMock(
                state="all_flooded",
                retry_after_sec=5,
                next_available_at_utc=datetime.now(timezone.utc),
            )
        )

        async def mock_iter(*args, **kwargs):
            m = MagicMock()
            m.id = 100
            m.text = "test msg"
            m.sender_id = 123
            from datetime import datetime, timezone

            m.date = datetime.now(timezone.utc)
            m.media = None
            sender_patch = patch(
                "tg_agent.telegram.collector.Collector._get_sender_name",
                return_value="Test Sender",
            )
            media_patch = patch(
                "tg_agent.telegram.collector.Collector._get_media_type",
                return_value="text",
            )
            with sender_patch, media_patch:
                yield m

        mock_client.iter_messages = mock_iter

        with patch("tg_agent.telegram.collector.Collector") as mock_collector:
            inst = mock_collector.return_value
            inst.collect_channel_stats = AsyncMock(
                return_value=MagicMock(subscriber_count=100),
            )

            with patch("tg_agent.search.engine.SearchEngine") as mock_engine:
                engine_inst = mock_engine.return_value
                engine_inst.search_my_chats = AsyncMock(
                    return_value=MagicMock(total=5, error=None, flood_wait=None),
                )
                engine_inst.search_in_channel = AsyncMock(
                    return_value=MagicMock(total=3, error=None, flood_wait=None),
                )
                engine_inst.search_telegram = AsyncMock(
                    return_value=MagicMock(total=0, error="Premium needed", flood_wait=None),
                )
                engine_inst.check_search_quota = AsyncMock(return_value={"left": 10})

                from tg_agent.cli.commands.test import run

                init_db = AsyncMock(return_value=(AppConfig(), db))
                init_pool = AsyncMock(return_value=(None, pool))
                sleep_mock = AsyncMock()
                with patch(
                    "tg_agent.cli.commands.test.runtime.init_db",
                    side_effect=init_db,
                ):
                    with patch(
                        "tg_agent.cli.commands.test.runtime.init_pool",
                        side_effect=init_pool,
                    ):
                        with patch(
                            "tg_agent.cli.commands.test.asyncio.sleep",
                            sleep_mock,
                        ):
                            run(
                                _ns(
                                    command="test",
                                    test_action="telegram",
                                )
                            )

        out = capsys.readouterr().out
        assert "tg_warm_dialog_cache" in out
        assert "PASS" in out
        sleep_mock.assert_awaited_once_with(6)
        pool.report_flood.assert_awaited_once_with(phone, 5)

    def test_telegram_live_checks_retries_search_step_on_single_account_flood(
        self,
        cli_env_with_mock_pool,
        capsys,
    ):
        db, pool = cli_env_with_mock_pool
        asyncio.run(
            db.add_channel(
                Channel(
                    channel_id=1,
                    title="Ch1",
                    username="u1",
                    is_active=True,
                )
            )
        )

        pool.get_users_info.return_value = [MagicMock(phone="+7999")]
        pool.get_dialogs.return_value = [{"id": 1, "title": "D1"}]
        pool.resolve_channel.return_value = {
            "channel_id": 1,
            "title": "Ch1",
        }
        pool.get_stats_availability = AsyncMock(
            return_value=MagicMock(
                state="available",
                retry_after_sec=None,
                next_available_at_utc=None,
            )
        )

        mock_client, _ = asyncio.run(pool.get_available_client())
        mock_client.get_entity.return_value = MagicMock(id=1)

        async def mock_iter(*args, **kwargs):
            m = MagicMock()
            m.id = 100
            m.text = "test msg"
            m.sender_id = 123
            from datetime import datetime, timezone

            m.date = datetime.now(timezone.utc)
            m.media = None
            sender_patch = patch(
                "tg_agent.telegram.collector.Collector._get_sender_name",
                return_value="Test Sender",
            )
            media_patch = patch(
                "tg_agent.telegram.collector.Collector._get_media_type",
                return_value="text",
            )
            with sender_patch, media_patch:
                yield m

        mock_client.iter_messages = mock_iter

        with patch("tg_agent.telegram.collector.Collector") as mock_collector:
            inst = mock_collector.return_value
            inst.collect_channel_stats = AsyncMock(
                return_value=MagicMock(subscriber_count=100),
            )

            with patch("tg_agent.search.engine.SearchEngine") as mock_engine:
                engine_inst = mock_engine.return_value
                from datetime import datetime, timezone

                flood_wait = FloodWaitInfo(
                    operation="tg_search_my_chats",
                    phone="+7999",
                    wait_seconds=17,
                    next_available_at_utc=datetime.now(timezone.utc),
                    detail="Flood wait 17s until 2026-03-19T03:00:00+00:00 UTC for +7999",
                )
                engine_inst.search_my_chats = AsyncMock(
                    side_effect=[
                        MagicMock(total=0, error=flood_wait.detail, flood_wait=flood_wait),
                        MagicMock(total=2, error=None, flood_wait=None),
                    ]
                )
                engine_inst.search_in_channel = AsyncMock(
                    return_value=MagicMock(total=3, error=None, flood_wait=None),
                )
                engine_inst.search_telegram = AsyncMock(
                    return_value=MagicMock(total=1, error=None, flood_wait=None),
                )
                engine_inst.check_search_quota = AsyncMock(return_value={"left": 10})

                from tg_agent.cli.commands.test import run

                init_db = AsyncMock(return_value=(AppConfig(), db))
                init_pool = AsyncMock(return_value=(None, pool))
                with patch(
                    "tg_agent.cli.commands.test.runtime.init_db",
                    side_effect=init_db,
                ):
                    with patch(
                        "tg_agent.cli.commands.test.runtime.init_pool",
                        side_effect=init_pool,
                    ):
                        run(
                            _ns(
                                command="test",
                                test_action="telegram",
                            )
                        )

        out = capsys.readouterr().out
        assert "tg_search_my_chats" in out
        assert "2 results" in out
        assert engine_inst.search_my_chats.await_count == 2
        engine_inst.search_in_channel.assert_awaited_once()

    def test_telegram_live_checks_waits_and_retries_search_step_when_all_clients_temporarily_busy(
        self,
        cli_env_with_mock_pool,
        capsys,
    ):
        db, pool = cli_env_with_mock_pool
        asyncio.run(
            db.add_channel(
                Channel(
                    channel_id=1,
                    title="Ch1",
                    username="u1",
                    is_active=True,
                )
            )
        )

        pool.get_users_info.return_value = [MagicMock(phone="+7999")]
        pool.get_dialogs.return_value = [{"id": 1, "title": "D1"}]
        pool.resolve_channel.return_value = {
            "channel_id": 1,
            "title": "Ch1",
        }
        from datetime import datetime, timezone

        pool.get_stats_availability = AsyncMock(
            side_effect=[
                MagicMock(
                    state="all_flooded",
                    retry_after_sec=5,
                    next_available_at_utc=datetime.now(timezone.utc),
                ),
                MagicMock(
                    state="available",
                    retry_after_sec=None,
                    next_available_at_utc=None,
                ),
            ]
        )

        mock_client, _ = asyncio.run(pool.get_available_client())
        mock_client.get_entity.return_value = MagicMock(id=1)

        async def mock_iter(*args, **kwargs):
            m = MagicMock()
            m.id = 100
            m.text = "test msg"
            m.sender_id = 123
            from datetime import datetime, timezone

            m.date = datetime.now(timezone.utc)
            m.media = None
            sender_patch = patch(
                "tg_agent.telegram.collector.Collector._get_sender_name",
                return_value="Test Sender",
            )
            media_patch = patch(
                "tg_agent.telegram.collector.Collector._get_media_type",
                return_value="text",
            )
            with sender_patch, media_patch:
                yield m

        mock_client.iter_messages = mock_iter

        with patch("tg_agent.telegram.collector.Collector") as mock_collector:
            inst = mock_collector.return_value
            inst.collect_channel_stats = AsyncMock(
                return_value=MagicMock(subscriber_count=100),
            )

            with patch("tg_agent.search.engine.SearchEngine") as mock_engine:
                engine_inst = mock_engine.return_value
                engine_inst.search_my_chats = AsyncMock(
                    side_effect=[
                        MagicMock(
                            total=0,
                            error="Нет доступных Telegram-аккаунтов. Проверьте подключение.",
                            flood_wait=None,
                        ),
                        MagicMock(total=2, error=None, flood_wait=None),
                    ]
                )
                engine_inst.search_in_channel = AsyncMock(
                    return_value=MagicMock(total=3, error=None, flood_wait=None),
                )
                engine_inst.search_telegram = AsyncMock(
                    return_value=MagicMock(total=1, error=None, flood_wait=None),
                )
                engine_inst.check_search_quota = AsyncMock(return_value={"left": 10})

                from tg_agent.cli.commands.test import run

                init_db = AsyncMock(return_value=(AppConfig(), db))
                init_pool = AsyncMock(return_value=(None, pool))
                sleep_mock = AsyncMock()
                with patch(
                    "tg_agent.cli.commands.test.runtime.init_db",
                    side_effect=init_db,
                ):
                    with patch(
                        "tg_agent.cli.commands.test.runtime.init_pool",
                        side_effect=init_pool,
                    ):
                        with patch(
                            "tg_agent.cli.commands.test.asyncio.sleep",
                            sleep_mock,
                        ):
                            run(
                                _ns(
                                    command="test",
                                    test_action="telegram",
                                )
                            )

        out = capsys.readouterr().out
        assert "tg_search_my_chats" in out
        assert "2 results" in out
        assert "all clients are flood-waited" not in out or "PASS" in out
        assert engine_inst.search_my_chats.await_count == 2
        sleep_mock.assert_awaited_once_with(6)
        engine_inst.search_in_channel.assert_awaited_once()

    def test_telegram_live_checks_waits_for_short_premium_flood_even_with_regular_clients(
        self,
        cli_env_with_mock_pool,
        capsys,
    ):
        db, pool = cli_env_with_mock_pool
        asyncio.run(
            db.add_channel(
                Channel(
                    channel_id=1,
                    title="Ch1",
                    username="u1",
                    is_active=True,
                )
            )
        )

        pool.get_users_info.return_value = [MagicMock(phone="+7999")]
        pool.get_dialogs.return_value = [{"id": 1, "title": "D1"}]
        pool.resolve_channel.return_value = {
            "channel_id": 1,
            "title": "Ch1",
        }
        pool.get_stats_availability = AsyncMock(
            return_value=MagicMock(
                state="available",
                retry_after_sec=None,
                next_available_at_utc=None,
            )
        )
        from datetime import datetime, timezone

        pool.get_premium_stats_availability = AsyncMock(
            return_value=MagicMock(
                state="all_flooded",
                retry_after_sec=12,
                next_available_at_utc=datetime.now(timezone.utc),
            )
        )

        mock_client, _ = asyncio.run(pool.get_available_client())
        mock_client.get_entity.return_value = MagicMock(id=1)

        async def mock_iter(*args, **kwargs):
            m = MagicMock()
            m.id = 100
            m.text = "test msg"
            m.sender_id = 123
            from datetime import datetime, timezone

            m.date = datetime.now(timezone.utc)
            m.media = None
            sender_patch = patch(
                "tg_agent.telegram.collector.Collector._get_sender_name",
                return_value="Test Sender",
            )
            media_patch = patch(
                "tg_agent.telegram.collector.Collector._get_media_type",
                return_value="text",
            )
            with sender_patch, media_patch:
                yield m

        mock_client.iter_messages = mock_iter

        with patch("tg_agent.telegram.collector.Collector") as mock_collector:
            inst = mock_collector.return_value
            inst.collect_channel_stats = AsyncMock(
                return_value=MagicMock(subscriber_count=100),
            )

            with patch("tg_agent.search.engine.SearchEngine") as mock_engine:
                engine_inst = mock_engine.return_value
                flood_wait = FloodWaitInfo(
                    operation="search_telegram",
                    phone="+7999",
                    wait_seconds=12,
                    next_available_at_utc=datetime.now(timezone.utc),
                    detail="Flood wait 12s until 2026-03-19T03:00:00+00:00 UTC for +7999",
                )
                engine_inst.search_my_chats = AsyncMock(
                    return_value=MagicMock(total=5, error=None, flood_wait=None),
                )
                engine_inst.search_in_channel = AsyncMock(
                    return_value=MagicMock(total=3, error=None, flood_wait=None),
                )
                engine_inst.search_telegram = AsyncMock(
                    side_effect=[
                        MagicMock(total=0, error=flood_wait.detail, flood_wait=flood_wait),
                        MagicMock(total=2, error=None, flood_wait=None),
                    ]
                )
                engine_inst.check_search_quota = AsyncMock(return_value={"left": 10})

                from tg_agent.cli.commands.test import run

                init_db = AsyncMock(return_value=(AppConfig(), db))
                init_pool = AsyncMock(return_value=(None, pool))
                sleep_mock = AsyncMock()
                with patch(
                    "tg_agent.cli.commands.test.runtime.init_db",
                    side_effect=init_db,
                ):
                    with patch(
                        "tg_agent.cli.commands.test.runtime.init_pool",
                        side_effect=init_pool,
                    ):
                        with patch(
                            "tg_agent.cli.commands.test.asyncio.sleep",
                            sleep_mock,
                        ):
                            run(
                                _ns(
                                    command="test",
                                    test_action="telegram",
                                )
                            )

        out = capsys.readouterr().out
        assert "tg_search_premium" in out
        assert "2 results" in out
        assert engine_inst.search_telegram.await_count == 2
        sleep_mock.assert_awaited_once_with(13)
