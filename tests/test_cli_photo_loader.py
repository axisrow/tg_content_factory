"""Tests for photo_loader CLI commands."""
from __future__ import annotations

import argparse
import asyncio
from collections.abc import Callable
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
import typer
from telethon_floodgate import TelegramRateLimitedError

from tg_agent.database import Database
from tg_agent.database.bundles import PhotoLoaderBundle
from tg_agent.models import Account, PhotoSendMode
from tg_agent.services.photo_task_service import CancelItemResult

pytestmark = pytest.mark.aiosqlite_serial

_PHOTO_LOADER_INIT_DB_TARGET = "tg_agent.cli.commands.photo_loader.runtime.init_db"


def _ns(**kwargs) -> argparse.Namespace:
    defaults = {"config": "config.yaml"}
    defaults.update(kwargs)
    return argparse.Namespace(**defaults)


def _setup_photo_db(db: Database) -> None:
    """Setup database with account for photo tests."""
    asyncio.run(db.add_account(Account(phone="+100", session_string="sess")))


def test_resolve_target_numeric(tmp_path, capsys):
    """Test _resolve_target with numeric ID."""
    from tg_agent.cli.commands.photo_loader import _resolve_target

    pool = MagicMock()
    result = asyncio.run(_resolve_target("-1001234567890", pool))
    assert result.dialog_id == -1001234567890


def test_resolve_target_username(tmp_path, capsys):
    """Test _resolve_target with username."""
    from tg_agent.cli.commands.photo_loader import _resolve_target

    pool = MagicMock()
    pool.resolve_channel = AsyncMock(
        return_value={
            "channel_id": -1001234567890,
            "title": "Test Channel",
            "channel_type": "channel",
        }
    )
    result = asyncio.run(_resolve_target("@testchannel", pool))
    assert result.dialog_id == -1001234567890
    assert result.title == "Test Channel"


def test_resolve_target_not_found(tmp_path, capsys):
    """Test _resolve_target when target cannot be resolved."""
    from tg_agent.cli.commands.photo_loader import _resolve_target

    pool = MagicMock()
    pool.resolve_channel = AsyncMock(return_value=None)

    try:
        asyncio.run(_resolve_target("@nonexistent", pool))
        raise AssertionError("Should have raised ValueError")
    except ValueError as e:
        assert "Could not resolve target" in str(e)


def test_parse_schedule_at_with_tz():
    """Test _parse_schedule_at with timezone."""
    from tg_agent.cli.commands.photo_loader import _parse_schedule_at

    dt = _parse_schedule_at("2024-01-15T10:30:00+03:00")
    assert dt.tzinfo is not None


def test_parse_schedule_at_without_tz():
    """Test _parse_schedule_at without timezone (local)."""
    from tg_agent.cli.commands.photo_loader import _parse_schedule_at

    dt = _parse_schedule_at("2024-01-15T10:30:00")
    assert dt.tzinfo is not None


def test_dialogs_action(tmp_path, cli_init_patch, capsys):
    """Test dialogs action prints dialog list."""
    db_path = str(tmp_path / "photo_dialogs.db")
    db = Database(db_path)
    asyncio.run(db.initialize())
    _setup_photo_db(db)

    async def fake_init_pool(_config, _db, **_kwargs):
        pool = MagicMock()
        pool.disconnect_all = AsyncMock()
        return MagicMock(), pool

    with (
        cli_init_patch(db, _PHOTO_LOADER_INIT_DB_TARGET),
        patch("tg_agent.cli.commands.photo_loader.runtime.init_pool", side_effect=fake_init_pool),
    ):
        from tg_agent.cli.commands.photo_loader import run

        with patch("tg_agent.cli.commands.photo_loader.ChannelService") as mock_channel_service:
            mock_instance = MagicMock()
            mock_instance.get_my_dialogs = AsyncMock(
                return_value=[
                    {"channel_id": 100, "channel_type": "channel", "title": "Test Channel"},
                    {"channel_id": 200, "channel_type": "chat", "title": "Test Chat"},
                ]
            )
            mock_channel_service.return_value = mock_instance

            run(_ns(photo_loader_action="dialogs", phone="+100"))

    out = capsys.readouterr().out
    assert "100" in out
    assert "Test Channel" in out


@pytest.mark.parametrize(
    ("clients", "reason"),
    [
        ({}, "No connected accounts."),
        ({"+200": object()}, "Account +100 not connected."),
        ({"+100": object()}, "dialog cache was never built"),
    ],
)
def test_dialogs_action_with_an_empty_cache_names_the_reason(
    tmp_path, cli_init_patch, capsys, clients, reason
):
    """#1977: the list is the dialog cache (#1923) — before any refresh it is empty,
    and silence with exit 0 reads as "this account has no dialogs". The cache read is
    an exact match on the phone, so a phone that is not a connected account reads
    empty too: it gets the `dialogs list` refusal, not a fix that cannot build
    anything."""
    db_path = str(tmp_path / "photo_dialogs_empty.db")
    db = Database(db_path)
    asyncio.run(db.initialize())
    _setup_photo_db(db)

    async def fake_init_pool(_config, _db, **_kwargs):
        pool = MagicMock()
        pool.clients = clients
        pool.disconnect_all = AsyncMock()
        return MagicMock(), pool

    with (
        cli_init_patch(db, _PHOTO_LOADER_INIT_DB_TARGET),
        patch("tg_agent.cli.commands.photo_loader.runtime.init_pool", side_effect=fake_init_pool),
        patch("tg_agent.cli.commands.photo_loader.ChannelService") as mock_channel_service,
        pytest.raises(typer.Exit) as excinfo,
    ):
        mock_instance = MagicMock()
        mock_instance.get_my_dialogs = AsyncMock(return_value=[])
        mock_channel_service.return_value = mock_instance

        from tg_agent.cli.commands.photo_loader import run

        run(_ns(photo_loader_action="dialogs", phone="+100"))

    assert excinfo.value.exit_code == 1
    captured = capsys.readouterr()
    assert reason in captured.err
    # The unbuilt-cache text and its fix are named for a real account only.
    assert ("photo-loader refresh" in captured.err) == ("+100" in clients)
    assert captured.out == ""


def test_refresh_action_fails_on_partial_sweep(tmp_path, cli_init_patch, capsys):
    """A partial refresh exits 1 and says what it saved, not "refreshed" (#1350, #1974).

    `dialogs refresh` was taught to honour the flag; this second CLI surface
    printed "Dialogs refreshed: N total." unconditionally, reproducing the exact
    silent success on `photo-loader refresh`. The line counts the rows the sweep
    wrote (#1359), not the dialogs it handed back.
    """
    from tg_agent.telegram.pool_dialogs import DialogFetchResult

    db_path = str(tmp_path / "photo_refresh_partial.db")
    db = Database(db_path)
    asyncio.run(db.initialize())
    _setup_photo_db(db)

    async def fake_init_pool(_config, _db, **_kwargs):
        pool = MagicMock()
        pool.clients = {"+100": object()}  # connected, as --phone must be (#2364)
        pool.disconnect_all = AsyncMock()
        return MagicMock(), pool

    with (
        cli_init_patch(db, _PHOTO_LOADER_INIT_DB_TARGET),
        patch("tg_agent.cli.commands.photo_loader.runtime.init_pool", side_effect=fake_init_pool),
    ):
        from tg_agent.cli.commands.photo_loader import run

        with patch("tg_agent.cli.commands.photo_loader.ChannelService") as mock_channel_service:
            mock_instance = MagicMock()
            mock_instance.get_my_dialogs = AsyncMock(
                # A dead sweep hands back the old snapshot: one dialog held,
                # no row written by this fetch.
                return_value=DialogFetchResult(
                    [{"channel_id": 100, "channel_type": "channel", "title": "Test Channel"}],
                    partial=True,
                    saved=0,
                )
            )
            mock_channel_service.return_value = mock_instance

            # #1974: the line says to run the refresh again — the exit code agrees.
            with pytest.raises(typer.Exit) as excinfo:
                run(_ns(photo_loader_action="refresh", phone="+100"))

    assert excinfo.value.exit_code == 1
    captured = capsys.readouterr()
    assert (
        "Dialog refresh did not complete: 0 dialog(s) saved to dialog_cache, "
        "stale entries were kept. Run the refresh again to continue." in captured.err
    )
    assert "Dialogs refreshed:" not in captured.out


def test_refresh_action_reports_success_on_complete_sweep(tmp_path, cli_init_patch, capsys):
    """The happy path must still report success (guards against over-warning)."""
    db_path = str(tmp_path / "photo_refresh_full.db")
    db = Database(db_path)
    asyncio.run(db.initialize())
    _setup_photo_db(db)

    async def fake_init_pool(_config, _db, **_kwargs):
        pool = MagicMock()
        pool.clients = {"+100": object()}  # connected, as --phone must be (#2364)
        pool.disconnect_all = AsyncMock()
        return MagicMock(), pool

    with (
        cli_init_patch(db, _PHOTO_LOADER_INIT_DB_TARGET),
        patch("tg_agent.cli.commands.photo_loader.runtime.init_pool", side_effect=fake_init_pool),
    ):
        from tg_agent.cli.commands.photo_loader import run

        with patch("tg_agent.cli.commands.photo_loader.ChannelService") as mock_channel_service:
            mock_instance = MagicMock()
            mock_instance.get_my_dialogs = AsyncMock(
                return_value=[{"channel_id": 100, "channel_type": "channel", "title": "T"}]
            )
            mock_channel_service.return_value = mock_instance

            run(_ns(photo_loader_action="refresh", phone="+100"))

    out = capsys.readouterr().out
    assert "Dialogs refreshed: 1 total." in out
    assert "WARNING" not in out


def _create_fake_services(task_methods=None, auto_methods=None):
    """Create fake service classes with proper __init__."""

    class FakePhotoTaskService:
        # What a run with every item sent leaves behind (#1969) — and with no
        # scheduled post found in the chat (#2330).
        last_run_failed = 0
        last_run_deferred = 0
        last_run_settled = 0
        last_run_errors: list[str] = []
        last_run_unclaimed = None

        def __init__(self, *args, **kwargs):
            pass

    if task_methods:
        for name, method in task_methods.items():
            setattr(FakePhotoTaskService, name, method)

    class FakePhotoAutoUploadService:
        def __init__(self, *args, **kwargs):
            pass

    if auto_methods:
        for name, method in auto_methods.items():
            setattr(FakePhotoAutoUploadService, name, method)

    return FakePhotoTaskService, FakePhotoAutoUploadService


def test_send_action(tmp_path, cli_init_patch, capsys):
    """Test send action sends photo immediately."""
    db_path = str(tmp_path / "photo_send.db")
    db = Database(db_path)
    asyncio.run(db.initialize())
    _setup_photo_db(db)

    async def fake_init_pool(_config, _db, **_kwargs):
        pool = MagicMock()
        pool.clients = {"+100": object()}  # connected, as --phone must be (#2364)
        pool.resolve_channel = AsyncMock(
            return_value={"channel_id": -100, "title": "Target", "channel_type": "channel"}
        )
        pool.disconnect_all = AsyncMock()
        return MagicMock(), pool

    # A clean item carries no error — only a partial send sets it (#1943).
    fake_task, fake_auto = _create_fake_services(
        task_methods={"send_now": AsyncMock(return_value=MagicMock(id=1, status="sent", error=None))}
    )

    with (
        cli_init_patch(db, _PHOTO_LOADER_INIT_DB_TARGET),
        patch("tg_agent.cli.commands.photo_loader.runtime.init_pool", side_effect=fake_init_pool),
        patch("tg_agent.cli.commands.photo_loader.PhotoTaskService", fake_task),
        patch("tg_agent.cli.commands.photo_loader.PhotoAutoUploadService", fake_auto),
    ):
        from tg_agent.cli.commands.photo_loader import run

        run(
            _ns(
                photo_loader_action="send",
                phone="+100",
                target="-100",
                files=["/tmp/test.jpg"],
                mode="album",
                caption=None,
            )
        )

    out = capsys.readouterr().out
    assert "Sent photo item #1" in out


def test_photo_loader_send_reports_a_gate_refusal(tmp_path, cli_init_patch, capsys):
    """#1985: a photo upload the flood gate deferred left ``photo-loader send``
    as a Python traceback. It is a refusal with a reason: the curated line on
    stderr, exit 1."""
    from telethon_floodgate import TelegramRpcDeferredError

    from tg_agent.cli.main import main

    db_path = str(tmp_path / "photo_send_refused.db")
    db = Database(db_path)
    asyncio.run(db.initialize())
    _setup_photo_db(db)

    async def fake_init_pool(_config, _db, **_kwargs):
        pool = MagicMock()
        pool.clients = {"+100": object()}  # connected, as --phone must be (#2364)
        pool.disconnect_all = AsyncMock()
        return MagicMock(), pool

    refusal = TelegramRpcDeferredError(
        "+100", "rpc_upload", 192.2, "UploadMediaRequest", category="upload"
    )
    fake_task, fake_auto = _create_fake_services(
        task_methods={"send_now": AsyncMock(side_effect=refusal)}
    )

    with (
        cli_init_patch(db, _PHOTO_LOADER_INIT_DB_TARGET),
        patch("tg_agent.cli.commands.photo_loader.runtime.init_pool", side_effect=fake_init_pool),
        patch("tg_agent.cli.commands.photo_loader.PhotoTaskService", fake_task),
        patch("tg_agent.cli.commands.photo_loader.PhotoAutoUploadService", fake_auto),
        patch(
            "sys.argv",
            ["main.py", "photo-loader", "send", "--phone", "+100", "--target", "100", "--files", "a.jpg"],
        ),
        pytest.raises(SystemExit) as excinfo,
    ):
        main()

    assert excinfo.value.code == 1
    captured = capsys.readouterr()
    assert "Refused: local throttling by gate, rpc=UploadMediaRequest, not dispatched" in captured.err
    assert "Traceback" not in captured.err + captured.out
    assert "Sent photo item" not in captured.out


def test_schedule_send_action(tmp_path, cli_init_patch, capsys):
    """Test schedule-send action schedules photo."""
    db_path = str(tmp_path / "photo_schedule.db")
    db = Database(db_path)
    asyncio.run(db.initialize())
    _setup_photo_db(db)

    async def fake_init_pool(_config, _db, **_kwargs):
        pool = MagicMock()
        pool.clients = {"+100": object()}  # connected, as --phone must be (#2364)
        pool.resolve_channel = AsyncMock(
            return_value={"channel_id": -100, "title": "Target", "channel_type": "channel"}
        )
        pool.disconnect_all = AsyncMock()
        return MagicMock(), pool

    fake_task, fake_auto = _create_fake_services(
        task_methods={
            "schedule_send": AsyncMock(
                return_value=MagicMock(id=2, status="scheduled", error=None, file_paths=["/tmp/test.jpg"])
            )
        }
    )

    with (
        cli_init_patch(db, _PHOTO_LOADER_INIT_DB_TARGET),
        patch("tg_agent.cli.commands.photo_loader.runtime.init_pool", side_effect=fake_init_pool),
        patch("tg_agent.cli.commands.photo_loader.PhotoTaskService", fake_task),
        patch("tg_agent.cli.commands.photo_loader.PhotoAutoUploadService", fake_auto),
    ):
        from tg_agent.cli.commands.photo_loader import run

        run(
            _ns(
                photo_loader_action="schedule-send",
                phone="+100",
                target="-100",
                files=["/tmp/test.jpg"],
                mode="album",
                at="2024-12-31T12:00:00",
                caption=None,
            )
        )

    out = capsys.readouterr().out
    assert "Scheduled photo item #2" in out


def test_schedule_send_action_exits_one_on_a_partial_schedule(tmp_path, cli_init_patch, capsys):
    """#1981: one file was not scheduled. What was is queued on Telegram — a
    caller that reruns the whole request publishes it twice."""
    db_path = str(tmp_path / "photo_schedule_partial.db")
    db = Database(db_path)
    asyncio.run(db.initialize())
    _setup_photo_db(db)

    async def fake_init_pool(_config, _db, **_kwargs):
        pool = MagicMock()
        pool.clients = {"+100": object()}  # connected, as --phone must be (#2364)
        pool.disconnect_all = AsyncMock()
        return MagicMock(), pool

    fake_task, fake_auto = _create_fake_services(
        task_methods={
            "schedule_send": AsyncMock(
                return_value=MagicMock(
                    id=2,
                    status="scheduled",
                    error="partial schedule failure: flood wait",
                    telegram_message_ids=[501],
                    file_paths=["/tmp/a.jpg", "/tmp/b.jpg"],
                )
            )
        }
    )

    with (
        cli_init_patch(db, _PHOTO_LOADER_INIT_DB_TARGET),
        patch("tg_agent.cli.commands.photo_loader.runtime.init_pool", side_effect=fake_init_pool),
        patch("tg_agent.cli.commands.photo_loader.PhotoTaskService", fake_task),
        patch("tg_agent.cli.commands.photo_loader.PhotoAutoUploadService", fake_auto),
        pytest.raises(typer.Exit) as excinfo,
    ):
        from tg_agent.cli.commands.photo_loader import run

        run(
            _ns(
                photo_loader_action="schedule-send",
                phone="+100",
                target="-100",
                files=["/tmp/a.jpg", "/tmp/b.jpg"],
                mode="album",
                at="2024-12-31T12:00:00",
                caption=None,
            )
        )

    assert excinfo.value.exit_code == 1
    captured = capsys.readouterr()
    assert "Scheduled photo item #2" not in captured.out
    assert "1 of 2 file(s) scheduled, message ids [501]; partial schedule failure: flood wait" in captured.err
    assert "cancel" in captured.err


def _run_schedule_send(tmp_path, db_name: str, cli_init_patch, capsys, side_effect) -> tuple:
    """``photo-loader schedule-send`` over a task service whose ``schedule_send``
    raises ``side_effect``: the exit code and what the command printed."""
    from tg_agent.cli.main import main

    db = Database(str(tmp_path / db_name))
    asyncio.run(db.initialize())
    _setup_photo_db(db)

    async def fake_init_pool(_config, _db, **_kwargs):
        pool = MagicMock()
        pool.clients = {"+100": object()}  # connected, as --phone must be (#2364)
        pool.disconnect_all = AsyncMock()
        return MagicMock(), pool

    fake_task, fake_auto = _create_fake_services(task_methods={"schedule_send": AsyncMock(side_effect=side_effect)})
    with (
        cli_init_patch(db, _PHOTO_LOADER_INIT_DB_TARGET),
        patch("tg_agent.cli.commands.photo_loader.runtime.init_pool", side_effect=fake_init_pool),
        patch("tg_agent.cli.commands.photo_loader.PhotoTaskService", fake_task),
        patch("tg_agent.cli.commands.photo_loader.PhotoAutoUploadService", fake_auto),
        patch(
            "sys.argv",
            [
                "main.py", "photo-loader", "schedule-send",
                "--phone", "+100", "--target", "100", "--files", "a.jpg",
                "--at", "2026-12-04T12:00:00",
            ],
        ),
        pytest.raises(SystemExit) as excinfo,
    ):
        main()

    captured = capsys.readouterr()
    return excinfo.value.code, captured.out, captured.err


def test_schedule_send_reports_a_time_too_close(tmp_path, cli_init_patch, capsys):
    """#2077: a time Telegram would publish at once. Nothing was sent — the
    reason on stderr and exit 1, not ``status=scheduled`` and not a traceback."""
    from tg_agent.telegram.backends import ScheduleLeadTooShortError

    code, out, err = _run_schedule_send(
        tmp_path, "photo_schedule_too_close.db", cli_init_patch, capsys, ScheduleLeadTooShortError(7.0)
    )

    assert code == 1
    assert "Error: the scheduled time is only 7.0s away" in err
    assert "nothing was sent" in err
    assert "Scheduled photo item" not in out
    assert "Traceback" not in out + err


def test_schedule_send_reports_photos_published_at_once(tmp_path, cli_init_patch, capsys):
    """#2077: Telegram published the photos instead of scheduling them. The
    command fails naming the live ids — nothing is queued to cancel, and a
    rerun would post the files a second time."""
    from tg_agent.telegram.backends import SchedulePublishedImmediatelyError

    code, out, err = _run_schedule_send(
        tmp_path, "photo_schedule_published.db", cli_init_patch, capsys,
        SchedulePublishedImmediatelyError([901], item_id=2),
    )

    assert code == 1
    assert "message ids [901] are live" in err
    assert "photo item #2" in err
    assert "Scheduled photo item" not in out
    assert "cancel" not in err
    assert "Traceback" not in out + err


def test_batch_create_action(tmp_path, cli_init_patch, capsys):
    """Test batch-create action creates photo batch."""
    db_path = str(tmp_path / "photo_batch_create.db")
    db = Database(db_path)
    asyncio.run(db.initialize())
    _setup_photo_db(db)

    async def fake_init_pool(_config, _db, **_kwargs):
        pool = MagicMock()
        pool.clients = {"+100": object()}  # connected, as --phone must be (#2364)
        pool.resolve_channel = AsyncMock(
            return_value={"channel_id": -100, "title": "Target", "channel_type": "channel"}
        )
        pool.disconnect_all = AsyncMock()
        return MagicMock(), pool

    fake_task, fake_auto = _create_fake_services(
        task_methods={
            "load_manifest": lambda self, path: [{"file": "test.jpg"}],
            "create_batch": AsyncMock(return_value=3),
        }
    )

    with (
        cli_init_patch(db, _PHOTO_LOADER_INIT_DB_TARGET),
        patch("tg_agent.cli.commands.photo_loader.runtime.init_pool", side_effect=fake_init_pool),
        patch("tg_agent.cli.commands.photo_loader.PhotoTaskService", fake_task),
        patch("tg_agent.cli.commands.photo_loader.PhotoAutoUploadService", fake_auto),
    ):
        from tg_agent.cli.commands.photo_loader import run

        run(
            _ns(
                photo_loader_action="batch-create",
                phone="+100",
                target="-100",
                manifest="/tmp/manifest.json",
                caption=None,
            )
        )

    out = capsys.readouterr().out
    assert "Created photo batch #3" in out


def _run_batch_create(tmp_path, db_name: str, cli_init_patch, capsys, manifest: str) -> tuple:
    """``photo-loader batch-create --manifest`` over the real task service: the
    exit code and what the command printed."""
    from tg_agent.cli.main import main

    db = Database(str(tmp_path / db_name))
    asyncio.run(db.initialize())
    _setup_photo_db(db)
    _seed_project_account(db)

    async def fake_init_pool(_config, _db, *, phones=None):
        assert phones == ["+79000000001"]
        pool = MagicMock()
        pool.disconnect_all = AsyncMock()
        pool.clients = {"+79000000001": object()}
        return MagicMock(), pool

    with (
        cli_init_patch(db, _PHOTO_LOADER_INIT_DB_TARGET),
        patch("tg_agent.cli.commands.photo_loader.runtime.init_pool", side_effect=fake_init_pool),
        patch(
            "sys.argv",
            [
                "main.py", "photo-loader", "batch-create",
                "--phone", "+79000000001", "--target", "100", "--manifest", manifest,
            ],
        ),
        pytest.raises(SystemExit) as excinfo,
    ):
        main()

    captured = capsys.readouterr()
    return excinfo.value.code, captured.out, captured.err


def _photo_batch_count(db_path: str) -> int:
    """Batches stored at *db_path*, read on a connection of its own."""
    db = Database(db_path)
    asyncio.run(db.initialize())
    try:
        return len(asyncio.run(PhotoLoaderBundle.from_database(db).list_batches()))
    finally:
        asyncio.run(db.close())


@pytest.mark.parametrize(
    ("suffix", "body", "reason"),
    [
        pytest.param(
            ".yaml",
            "files: [\n",
            "is not valid YAML: expected the node content, but found '<stream end>' "
            "(line 2, column 1)",
            id="broken-yaml",
        ),
        pytest.param(
            ".json",
            '{"files": [',
            "is not valid JSON: Expecting value: line 1 column 12 (char 11)",
            id="broken-json",
        ),
        pytest.param(
            ".yaml",
            "- a.png\n",
            "entry #1 must be a mapping with a 'files' list, not str",
            id="list-of-strings",
        ),
        pytest.param(
            ".json",
            '[{"files": "a.png", "at": "2027-01-01T10:00:00"}]',
            "'files' of entry #1 must be a list of file paths, not str",
            id="files-is-a-string",
        ),
        pytest.param(
            ".yaml",
            "- files: null\n",
            "'files' of entry #1 must be a list of file paths, not null",
            id="files-null-yaml",
        ),
        pytest.param(
            ".json",
            '[{"files": null}]',
            "'files' of entry #1 must be a list of file paths, not null",
            id="files-null-json",
        ),
    ],
)
def test_batch_create_refuses_a_broken_manifest(tmp_path, cli_init_patch, capsys, suffix, body, reason):
    """#2351: a manifest that cannot be parsed ended in a ParserError / a
    JSONDecodeError, a list of strings in ``AttributeError: 'str' object has no
    attribute 'get'``, and ``files: "a.png"`` was walked character by character
    and refused as ``File not found: …/a``. Each is one Error line naming the
    manifest, exit 1, and no batch is stored."""
    manifest = tmp_path / f"manifest{suffix}"
    manifest.write_text(body, encoding="utf-8")
    db_name = "photo_batch_broken.db"

    code, out, err = _run_batch_create(tmp_path, db_name, cli_init_patch, capsys, str(manifest))

    assert code == 1
    assert out == ""
    assert err.count("\n") == 1
    assert err.startswith(f"Error: Manifest {manifest}"), err
    assert reason in err
    assert _photo_batch_count(str(tmp_path / db_name)) == 0


@pytest.mark.parametrize(
    ("name", "body", "line"),
    [
        pytest.param("missing.yaml", None, "Error: Manifest not found: {manifest}\n", id="missing"),
        pytest.param(
            "mapping.yaml", "files:\n  - a.png\n", "Error: Manifest must be a list\n", id="mapping"
        ),
    ],
)
def test_batch_create_keeps_its_refusals_of_an_absent_or_non_list_manifest(
    tmp_path, cli_init_patch, capsys, name, body, line
):
    """The two shapes the command already refused cleanly keep their lines."""
    manifest = tmp_path / name
    if body is not None:
        manifest.write_text(body, encoding="utf-8")

    code, out, err = _run_batch_create(
        tmp_path, "photo_batch_kept.db", cli_init_patch, capsys, str(manifest)
    )

    assert code == 1
    assert out == ""
    assert err == line.format(manifest=manifest)


def test_publish_action(tmp_path, cli_init_patch, capsys):
    """Test publish action moves held batch items into the due queue."""
    db_path = str(tmp_path / "photo_publish.db")
    db = Database(db_path)
    asyncio.run(db.initialize())
    _setup_photo_db(db)

    async def fake_init_pool(_config, _db, **_kwargs):
        pool = MagicMock()
        pool.disconnect_all = AsyncMock()
        return MagicMock(), pool

    publish_batch = AsyncMock(return_value=2)
    fake_task, fake_auto = _create_fake_services(
        task_methods={"publish_batch": publish_batch},
    )

    with (
        cli_init_patch(db, _PHOTO_LOADER_INIT_DB_TARGET),
        patch("tg_agent.cli.commands.photo_loader.runtime.init_pool", side_effect=fake_init_pool),
        patch("tg_agent.cli.commands.photo_loader.PhotoTaskService", fake_task),
        patch("tg_agent.cli.commands.photo_loader.PhotoAutoUploadService", fake_auto),
        # The batch is checked before any success is printed (#1965).
        patch(
            "tg_agent.cli.commands.photo_loader.PhotoLoaderBundle.from_database",
            return_value=MagicMock(get_batch=AsyncMock(return_value=MagicMock(id=3))),
        ),
    ):
        from tg_agent.cli.commands.photo_loader import run

        run(_ns(photo_loader_action="publish", id=3))

    out = capsys.readouterr().out
    assert "Published photo batch #3: items=2" in out
    publish_batch.assert_awaited_once_with(3)


def test_batch_list_action(tmp_path, cli_init_patch, capsys):
    """Test batch-list action lists batches."""
    db_path = str(tmp_path / "photo_batch_list.db")
    db = Database(db_path)
    asyncio.run(db.initialize())
    _setup_photo_db(db)

    async def fake_init_pool(_config, _db, **_kwargs):
        pool = MagicMock()
        pool.disconnect_all = AsyncMock()
        return MagicMock(), pool

    fake_task, fake_auto = _create_fake_services(
        task_methods={
            "list_batches": AsyncMock(
                return_value=[
                    MagicMock(id=1, phone="+100", target_dialog_id=-100, status="completed"),
                    MagicMock(id=2, phone="+100", target_dialog_id=-200, status="pending"),
                ]
            )
        }
    )

    with (
        cli_init_patch(db, _PHOTO_LOADER_INIT_DB_TARGET),
        patch("tg_agent.cli.commands.photo_loader.runtime.init_pool", side_effect=fake_init_pool),
        patch("tg_agent.cli.commands.photo_loader.PhotoTaskService", fake_task),
        patch("tg_agent.cli.commands.photo_loader.PhotoAutoUploadService", fake_auto),
    ):
        from tg_agent.cli.commands.photo_loader import run

        run(_ns(photo_loader_action="batch-list"))

    out = capsys.readouterr().out
    assert "#1" in out
    assert "#2" in out


def test_auto_create_action(tmp_path, cli_init_patch, capsys):
    """Test auto-create action creates auto upload job."""
    db_path = str(tmp_path / "photo_auto_create.db")
    db = Database(db_path)
    asyncio.run(db.initialize())
    _setup_photo_db(db)

    async def fake_init_pool(_config, _db, **_kwargs):
        pool = MagicMock()
        pool.clients = {"+100": object()}  # connected, as --phone must be (#2364)
        pool.resolve_channel = AsyncMock(
            return_value={"channel_id": -100, "title": "Target", "channel_type": "channel"}
        )
        pool.disconnect_all = AsyncMock()
        return MagicMock(), pool

    fake_task, fake_auto = _create_fake_services(auto_methods={"create_job": AsyncMock(return_value=4)})

    with (
        cli_init_patch(db, _PHOTO_LOADER_INIT_DB_TARGET),
        patch("tg_agent.cli.commands.photo_loader.runtime.init_pool", side_effect=fake_init_pool),
        patch("tg_agent.cli.commands.photo_loader.PhotoTaskService", fake_task),
        patch("tg_agent.cli.commands.photo_loader.PhotoAutoUploadService", fake_auto),
    ):
        from tg_agent.cli.commands.photo_loader import run

        run(
            _ns(
                photo_loader_action="auto-create",
                phone="+100",
                target="-100",
                folder="/tmp/photos",
                mode="separate",
                caption=None,
                interval=60,
            )
        )

    out = capsys.readouterr().out
    assert "Created auto job #4" in out


def _exit_code(run, args: argparse.Namespace) -> int:
    """``run(args)`` and the exit code it ends with: a refusal of
    ``_run_with_services`` leaves through ``SystemExit``."""
    try:
        run(args)
    except SystemExit as exc:
        return int(exc.code)
    return 0


def _seed_project_account(db: Database, phone: str = "+79000000001") -> None:
    """Seed the account a test's ``--phone`` names (#2364): the option must
    name an account of the project, refused before any row is written."""
    asyncio.run(db.add_account(Account(phone=phone, session_string="sess")))


@pytest.mark.parametrize("spelling", ["trailing-slash", "case"])
def test_auto_create_refuses_a_second_job_for_the_same_folder(tmp_path, cli_init_patch, capsys, spelling):
    """#2367: the setup command run again on the folder of a job of the same
    account and target added a second job — `Created auto job #2`, exit 0 —
    `run-due --dry-run` listed the folder's file once per job, and the run
    posted it once per job. The second job is refused: exit 1, the reason on
    stderr, and the plan lists the file once — with a trailing slash, and with
    the folder typed in another case (one directory on macOS and Windows,
    which armed the second job the same way). The real service and store."""
    folder = tmp_path / "shots"
    folder.mkdir()
    (folder / "photo.png").write_bytes(b"\x89PNG")
    db_path = str(tmp_path / "photo_auto_create_twice.db")
    db = Database(db_path)
    asyncio.run(db.initialize())
    _seed_project_account(db)

    async def fake_init_pool(_config, _db, **_kwargs):
        # `--target me` is the account's own Saved Messages (the issue's setup).
        session = MagicMock()
        session.get_me = AsyncMock(return_value=MagicMock(id=1900000107))
        pool = MagicMock()
        pool.clients = {"+79000000001": object()}  # #2364: connected in this pool
        pool.get_client_by_phone = AsyncMock(return_value=(session, "+79000000001"))
        pool.release_client = AsyncMock()
        pool.disconnect_all = AsyncMock()
        return MagicMock(), pool

    with (
        cli_init_patch(db, _PHOTO_LOADER_INIT_DB_TARGET),
        patch("tg_agent.cli.commands.photo_loader.runtime.init_pool", side_effect=fake_init_pool),
    ):
        from tg_agent.cli.commands.photo_loader import run

        def create(folder_option: str, interval: int) -> int:
            return _exit_code(
                run,
                _ns(
                    photo_loader_action="auto-create",
                    phone="+79000000001",
                    target="me",
                    folder=folder_option,
                    mode="album",
                    caption=None,
                    interval=interval,
                ),
            )

        assert create(str(folder), 5) == 0
        # The re-run: another interval, and the folder spelled another way.
        again = folder.with_name(folder.name.upper()) if spelling == "case" else Path(f"{folder}/")
        if not again.is_dir():  # `SHOTS` is `shots` only where the filesystem does not tell them apart
            pytest.skip("the filesystem here tells SHOTS from shots: two folders, not one")
        second = create(str(again), 60)
        run(_ns(photo_loader_action="run-due", item_id=None, dry_run=True))

    captured = capsys.readouterr()
    assert captured.out.count("    - ") == 1  # the plan lists each file of the folder once
    assert captured.out.count("Created auto job") == 1
    assert second == 1
    assert "Error: Auto job #1 already watches folder" in captured.err
    assert "Traceback" not in captured.err


def test_auto_update_refuses_the_folder_of_another_job(tmp_path, cli_init_patch, capsys):
    """#2367 (a comment): `auto-update <id> --folder <the folder of another
    job>` answered `Updated auto job` and left two jobs of one account and
    target on one directory. It is refused the same way and the job keeps its
    folder. The real service and store."""
    first, second = tmp_path / "first", tmp_path / "second"
    for folder in (first, second):
        folder.mkdir()
    db_path = str(tmp_path / "photo_auto_update_folder.db")
    db = Database(db_path)
    asyncio.run(db.initialize())
    _seed_project_account(db)

    async def fake_init_pool(_config, _db, **_kwargs):
        pool = MagicMock()
        pool.clients = {"+79000000001": object()}  # #2364: connected in this pool
        pool.disconnect_all = AsyncMock()
        return MagicMock(), pool

    with (
        cli_init_patch(db, _PHOTO_LOADER_INIT_DB_TARGET),
        patch("tg_agent.cli.commands.photo_loader.runtime.init_pool", side_effect=fake_init_pool),
    ):
        from tg_agent.cli.commands.photo_loader import run

        for folder in (first, second):
            run(
                _ns(
                    photo_loader_action="auto-create",
                    phone="+79000000001",
                    target="-1002000000001",
                    folder=str(folder),
                    mode="album",
                    caption=None,
                    interval=5,
                )
            )
        code = _exit_code(run, _ns(photo_loader_action="auto-update", id=2, folder=str(first)))

    asyncio.run(db.initialize())  # the handler closed its own connection
    moved = asyncio.run(db.repos.photo_loader.get_auto_job(2))

    assert moved is not None and moved.folder_path == str(second)
    captured = capsys.readouterr()
    assert code == 1
    assert "Updated auto job" not in captured.out
    assert "Error: Auto job #1 already watches folder" in captured.err
    assert "Traceback" not in captured.err


def test_auto_create_refuses_an_empty_folder(tmp_path, cli_init_patch, capsys, monkeypatch):
    """#2376: `auto-create --folder ""` was accepted — `Created auto job #N` on
    the working directory of the command, whose top-level images the next due
    pass uploaded. It is a usage error (exit 2), as an empty `--files` is for
    `send`: the pool is not opened and no job exists. The real service and
    store."""
    monkeypatch.chdir(tmp_path)  # the issue's scratch directory; it holds an image
    (tmp_path / "photo.png").write_bytes(b"\x89PNG")
    db_path = str(tmp_path / "photo_auto_create_empty_folder.db")
    db = Database(db_path)

    async def fake_init_pool(_config, _db, **_kwargs):
        pool = MagicMock()
        pool.disconnect_all = AsyncMock()
        return MagicMock(), pool

    with (
        cli_init_patch(db, _PHOTO_LOADER_INIT_DB_TARGET),
        patch(
            "tg_agent.cli.commands.photo_loader.runtime.init_pool", side_effect=fake_init_pool
        ) as init_pool,
    ):
        from tg_agent.cli.commands.photo_loader import run

        with pytest.raises(typer.BadParameter) as raised:
            run(
                _ns(
                    photo_loader_action="auto-create",
                    phone="+79000000001",
                    target="-1002000000001",
                    folder="",
                    mode="album",
                    caption=None,
                    interval=60,
                )
            )

    assert raised.value.exit_code == 2
    assert "Invalid value for --folder" in raised.value.format_message()
    init_pool.assert_not_called()  # refused before anything was opened
    asyncio.run(db.initialize())  # the handler never opened it
    assert asyncio.run(db.repos.photo_loader.list_auto_jobs()) == []
    assert capsys.readouterr().out == ""


def test_auto_update_refuses_an_empty_folder(tmp_path, cli_init_patch, capsys, monkeypatch):
    """#2376: `auto-update <id> --folder ""` moved the job onto the working
    directory of the command the same way. It is a usage error (exit 2) — for a
    blank value too — and the job keeps its folder. The real service and store."""
    monkeypatch.chdir(tmp_path)
    (tmp_path / "photo.png").write_bytes(b"\x89PNG")
    folder = tmp_path / "shots"
    folder.mkdir()
    db_path = str(tmp_path / "photo_auto_update_empty_folder.db")
    db = Database(db_path)
    asyncio.run(db.initialize())
    _seed_project_account(db)

    async def fake_init_pool(_config, _db, **_kwargs):
        pool = MagicMock()
        pool.clients = {"+79000000001": object()}  # #2364: connected in this pool
        pool.disconnect_all = AsyncMock()
        return MagicMock(), pool

    with (
        cli_init_patch(db, _PHOTO_LOADER_INIT_DB_TARGET),
        patch("tg_agent.cli.commands.photo_loader.runtime.init_pool", side_effect=fake_init_pool),
    ):
        from tg_agent.cli.commands.photo_loader import run

        run(
            _ns(
                photo_loader_action="auto-create",
                phone="+79000000001",
                target="-1002000000001",
                folder=str(folder),
                mode="album",
                caption=None,
                interval=5,
            )
        )
        codes = []
        for blank in ("", "  "):
            with pytest.raises(typer.BadParameter) as raised:
                run(_ns(photo_loader_action="auto-update", id=1, folder=blank))
            codes.append(raised.value.exit_code)

    asyncio.run(db.initialize())  # the handler closed its own connection
    job = asyncio.run(db.repos.photo_loader.get_auto_job(1))

    assert job is not None and job.folder_path == str(folder)
    assert codes == [2, 2]
    assert "Updated auto job" not in capsys.readouterr().out


# --------------------------------------------------------------------------- #
# #2364: --phone is an account of the project, and connected in this pool
# --------------------------------------------------------------------------- #

ACCOUNT = "+79000000003"  # the project's one account
STRANGER = "+79000000009"  # a number that is not an account of the project

#: The commands that act for `--phone` alone (a numeric target never asks the
#: pool), with the rest of a minimal valid invocation.
_PINNED_ACTIONS = {
    "refresh": {},
    "send": {"target": "-1001900182", "files": ["/tmp/test.jpg"], "mode": "album", "caption": None},
    "schedule-send": {
        "target": "-1001900182",
        "files": ["/tmp/test.jpg"],
        "at": "2030-12-31T12:00:00",
        "mode": "album",
        "caption": None,
    },
    "batch-create": {"target": "-1001900182", "manifest": "/tmp/manifest.json", "caption": None},
    "auto-create": {
        "target": "-1001900182",
        "folder": "/tmp/photos",
        "interval": 60,
        "mode": "album",
        "caption": None,
    },
}


def _photo_cli(tmp_path, *, accounts=(), clients=()):
    """A photo-loader CLI over a real store holding ``accounts`` and a pool whose
    connected accounts are ``clients``; the services are fakes that record every write."""
    db = Database(str(tmp_path / "photo_phone.db"))
    asyncio.run(db.initialize())
    for phone in accounts:
        asyncio.run(db.add_account(Account(phone=phone, session_string="sess")))
    sent = MagicMock(id=1, status="sent", error=None, file_paths=["/tmp/test.jpg"])
    scheduled = MagicMock(id=2, status="scheduled", error=None, file_paths=["/tmp/test.jpg"])
    fake_task, fake_auto = _create_fake_services(
        task_methods={
            "send_now": AsyncMock(return_value=sent),
            "schedule_send": AsyncMock(return_value=scheduled),
            "load_manifest": lambda self, path: [{"files": ["/tmp/test.jpg"], "at": "2026-12-31T12:00:00"}],
            "create_batch": AsyncMock(return_value=3),
        },
        auto_methods={"create_job": AsyncMock(return_value=4)},
    )
    pool = MagicMock()
    pool.clients = dict.fromkeys(clients, object())
    pool.disconnect_all = AsyncMock()
    return db, fake_task, fake_auto, pool, AsyncMock(return_value=(MagicMock(), pool))


def _run_photo_cli(action, phone, db, cli_init_patch, fake_task, fake_auto, init_pool):
    from tg_agent.cli.commands.photo_loader import run

    with (
        cli_init_patch(db, _PHOTO_LOADER_INIT_DB_TARGET),
        patch("tg_agent.cli.commands.photo_loader.runtime.init_pool", init_pool),
        patch("tg_agent.cli.commands.photo_loader.PhotoTaskService", fake_task),
        patch("tg_agent.cli.commands.photo_loader.PhotoAutoUploadService", fake_auto),
        patch("tg_agent.cli.commands.photo_loader.ChannelService") as channel_service,
    ):
        channel_service.return_value.get_my_dialogs = AsyncMock(
            return_value=[{"channel_id": 1900182, "channel_type": "channel", "title": "News"}]
        )
        run(_ns(photo_loader_action=action, phone=phone, **_PINNED_ACTIONS[action]))


def _nothing_written(fake_task, fake_auto):
    for name in ("send_now", "schedule_send", "create_batch"):
        getattr(fake_task, name).assert_not_awaited()
    fake_auto.create_job.assert_not_awaited()


@pytest.mark.parametrize("action", sorted(_PINNED_ACTIONS))
def test_a_phone_that_is_no_account_creates_nothing(tmp_path, cli_init_patch, capsys, action):
    """#2364, the comment's repro: a batch for a dead phone was `Created` with exit 0
    and its item failed only at the due tick, taking the PHOTO_DUE task down with
    it. The number is refused before any account connects and before a row is written."""
    db, fake_task, fake_auto, _pool, init_pool = _photo_cli(tmp_path)  # no account at all

    with pytest.raises(typer.Exit) as excinfo:
        _run_photo_cli(action, STRANGER, db, cli_init_patch, fake_task, fake_auto, init_pool)

    assert excinfo.value.exit_code == 1
    captured = capsys.readouterr()
    assert captured.err == f"Account {STRANGER} is not an account of this project. See `account list`.\n"
    assert captured.out == ""
    init_pool.assert_not_awaited()
    _nothing_written(fake_task, fake_auto)


@pytest.mark.parametrize("action", sorted(_PINNED_ACTIONS))
def test_an_account_that_is_not_connected_creates_nothing(tmp_path, cli_init_patch, capsys, action):
    """With a live pool `is an account` is also connected (#2237): an account this
    process has no client for gets no row the worker would fail with `no_client`."""
    db, fake_task, fake_auto, pool, init_pool = _photo_cli(tmp_path, accounts=(ACCOUNT,), clients=())

    with pytest.raises(typer.Exit) as excinfo:
        _run_photo_cli(action, ACCOUNT, db, cli_init_patch, fake_task, fake_auto, init_pool)

    assert excinfo.value.exit_code == 1
    captured = capsys.readouterr()
    assert captured.err == f"Account {ACCOUNT} not connected.\n"
    assert captured.out == ""
    _nothing_written(fake_task, fake_auto)
    pool.disconnect_all.assert_awaited_once()


def test_a_deferred_connect_is_the_wait_not_a_dead_account(tmp_path, cli_init_patch):
    """#2238: a connect the flood guard deferred leaves as itself for main()'s
    `Refused:` line with the deadline — never as `not connected`."""
    db, fake_task, fake_auto, pool, init_pool = _photo_cli(tmp_path, accounts=(ACCOUNT,), clients=())
    deferral = TelegramRateLimitedError(ACCOUNT, "default", 497.0)
    pool._connect_deferrals = {ACCOUNT: deferral}

    with pytest.raises(TelegramRateLimitedError) as excinfo:
        _run_photo_cli("batch-create", ACCOUNT, db, cli_init_patch, fake_task, fake_auto, init_pool)

    assert excinfo.value is deferral
    _nothing_written(fake_task, fake_auto)


def test_the_requested_account_names_its_own_verdict_over_another_accounts_deadline(
    tmp_path, cli_init_patch, capsys
):
    """#2364 review: with the requested account A inactive and only account B's
    connect deferred, the unfiltered pool answered with B's `Refused:` deadline.
    The pinned initialization judges A alone, and A's own `not connected` is
    the refusal — through the real init_pool logic, two accounts on the store."""
    from telethon_floodgate import TelegramRpcDeferredError

    dead, deferred_one = "+79000000003", "+79000000009"
    db = Database(str(tmp_path / "pinned_pool.db"))
    asyncio.run(db.initialize())
    asyncio.run(db.add_account(Account(phone=dead, session_string="sess", is_active=False)))
    asyncio.run(db.add_account(Account(phone=deferred_one, session_string="sess")))

    deferred_b = TelegramRpcDeferredError(deferred_one, "GetStateRequest", 77.0, "GetStateRequest")

    class PinnedPool:
        """The real initialize contract: only the requested phones are touched,
        and only their own connects leave deferrals on the record."""

        def __init__(self, *_args, **_kwargs):
            self.clients = {}
            self._connect_deferrals = {}
            self.requested = None
            self.disconnect_all = AsyncMock()

        async def initialize(self, phones=None):
            self.requested = list(phones) if phones is not None else None
            for phone in self.requested or [dead, deferred_one]:
                if phone == deferred_one:
                    self._connect_deferrals[deferred_one] = deferred_b

    with (
        cli_init_patch(db, _PHOTO_LOADER_INIT_DB_TARGET),
        patch("tg_agent.cli.runtime.ClientPool", PinnedPool),
        pytest.raises(typer.Exit) as excinfo,
    ):
        from tg_agent.cli.commands.photo_loader import run

        run(
            _ns(
                photo_loader_action="auto-create",
                phone=dead,
                target="-1002000000001",
                folder=str(tmp_path / "shots"),
                mode="album",
                caption=None,
                interval=60,
            )
        )

    assert excinfo.value.exit_code == 1
    captured = capsys.readouterr()
    assert f"Account {dead} not connected." in captured.err
    assert deferred_one not in captured.err
    assert "77" not in captured.err  # B's deadline never reached the output


def test_auto_list_action(tmp_path, cli_init_patch, capsys):
    """Test auto-list action lists auto jobs."""
    db_path = str(tmp_path / "photo_auto_list.db")
    db = Database(db_path)
    asyncio.run(db.initialize())
    _setup_photo_db(db)

    async def fake_init_pool(_config, _db, **_kwargs):
        pool = MagicMock()
        pool.disconnect_all = AsyncMock()
        return MagicMock(), pool

    fake_task, fake_auto = _create_fake_services(
        auto_methods={
            "unreadable_jobs": AsyncMock(return_value=[]),  # no row the model refuses (#2355)
            "list_jobs": AsyncMock(
                return_value=[
                    MagicMock(
                        id=1,
                        target_dialog_id=-100,
                        folder_path="/tmp/photos",
                        interval_minutes=60,
                        is_active=True,
                        error=None,
                    ),
                    MagicMock(
                        id=2,
                        target_dialog_id=-100,
                        folder_path="/tmp/gone",
                        interval_minutes=60,
                        is_active=True,
                        error="Folder not found: /tmp/gone\nfound nowhere else",
                    ),
                ]
            )
        }
    )

    with (
        cli_init_patch(db, _PHOTO_LOADER_INIT_DB_TARGET),
        patch("tg_agent.cli.commands.photo_loader.runtime.init_pool", side_effect=fake_init_pool),
        patch("tg_agent.cli.commands.photo_loader.PhotoTaskService", fake_task),
        patch("tg_agent.cli.commands.photo_loader.PhotoAutoUploadService", fake_auto),
    ):
        from tg_agent.cli.commands.photo_loader import run

        run(_ns(photo_loader_action="auto-list"))

    out = capsys.readouterr().out
    assert "#1 target=-100 folder=/tmp/photos interval=60 active=True\n" in out  # a healthy job reads as before
    # A job that could not run says why — the first line of its stored reason (#2048).
    assert "#2 target=-100 folder=/tmp/gone interval=60 active=True error=Folder not found: /tmp/gone" in out
    assert "found nowhere else" not in out


def test_auto_toggle_action(tmp_path, cli_init_patch, capsys):
    """Test auto-toggle action toggles job active state."""
    db_path = str(tmp_path / "photo_auto_toggle.db")
    db = Database(db_path)
    asyncio.run(db.initialize())
    _setup_photo_db(db)

    async def fake_init_pool(_config, _db, **_kwargs):
        pool = MagicMock()
        pool.disconnect_all = AsyncMock()
        return MagicMock(), pool

    fake_task, fake_auto = _create_fake_services(
        auto_methods={
            "get_job": AsyncMock(return_value=MagicMock(id=1, is_active=True)),
            "update_job": AsyncMock(return_value=None),
        }
    )

    with (
        cli_init_patch(db, _PHOTO_LOADER_INIT_DB_TARGET),
        patch("tg_agent.cli.commands.photo_loader.runtime.init_pool", side_effect=fake_init_pool),
        patch("tg_agent.cli.commands.photo_loader.PhotoTaskService", fake_task),
        patch("tg_agent.cli.commands.photo_loader.PhotoAutoUploadService", fake_auto),
    ):
        from tg_agent.cli.commands.photo_loader import run

        run(_ns(photo_loader_action="auto-toggle", id=1))

    out = capsys.readouterr().out
    assert "Toggled auto job #1" in out


def test_auto_toggle_not_found(tmp_path, cli_init_patch, capsys):
    """Test auto-toggle with non-existent job."""
    db_path = str(tmp_path / "photo_auto_toggle_nf.db")
    db = Database(db_path)
    asyncio.run(db.initialize())
    _setup_photo_db(db)

    async def fake_init_pool(_config, _db, **_kwargs):
        pool = MagicMock()
        pool.disconnect_all = AsyncMock()
        return MagicMock(), pool

    fake_task, fake_auto = _create_fake_services(auto_methods={"get_job": AsyncMock(return_value=None)})

    with (
        cli_init_patch(db, _PHOTO_LOADER_INIT_DB_TARGET),
        patch("tg_agent.cli.commands.photo_loader.runtime.init_pool", side_effect=fake_init_pool),
        patch("tg_agent.cli.commands.photo_loader.PhotoTaskService", fake_task),
        patch("tg_agent.cli.commands.photo_loader.PhotoAutoUploadService", fake_auto),
    ):
        from tg_agent.cli.commands.photo_loader import run

        with pytest.raises(typer.Exit):
            run(_ns(photo_loader_action="auto-toggle", id=999))

    assert "not found" in capsys.readouterr().err


def test_run_due_action(tmp_path, cli_init_patch, capsys):
    """Test run-due action processes due items and jobs."""
    db_path = str(tmp_path / "photo_run_due.db")
    db = Database(db_path)
    asyncio.run(db.initialize())
    _setup_photo_db(db)

    async def fake_init_pool(_config, _db, **_kwargs):
        pool = MagicMock()
        pool.disconnect_all = AsyncMock()
        return MagicMock(), pool

    fake_task, fake_auto = _create_fake_services(
        task_methods={"run_due": AsyncMock(return_value=5)},
        auto_methods={"run_due": AsyncMock(return_value=2)},
    )

    with (
        cli_init_patch(db, _PHOTO_LOADER_INIT_DB_TARGET),
        patch("tg_agent.cli.commands.photo_loader.runtime.init_pool", side_effect=fake_init_pool),
        patch("tg_agent.cli.commands.photo_loader.PhotoTaskService", fake_task),
        patch("tg_agent.cli.commands.photo_loader.PhotoAutoUploadService", fake_auto),
    ):
        from tg_agent.cli.commands.photo_loader import run

        run(_ns(photo_loader_action="run-due"))

    out = capsys.readouterr().out
    assert "items=5" in out
    assert "auto_jobs=2" in out


def test_run_due_action_names_the_items_that_were_not_sent(tmp_path, cli_init_patch, capsys):
    """#1969: a claimed item whose send failed is not reported as processed."""
    db_path = str(tmp_path / "photo_run_due_failed.db")
    db = Database(db_path)
    asyncio.run(db.initialize())
    _setup_photo_db(db)

    async def fake_init_pool(_config, _db, **_kwargs):
        pool = MagicMock()
        pool.disconnect_all = AsyncMock()
        return MagicMock(), pool

    fake_task, fake_auto = _create_fake_services(
        task_methods={"run_due": AsyncMock(return_value=2)},
        auto_methods={"run_due": AsyncMock(return_value=0)},
    )
    fake_task.last_run_failed = 1
    fake_task.last_run_errors = ["item #9: send failed"]

    with (
        cli_init_patch(db, _PHOTO_LOADER_INIT_DB_TARGET),
        patch("tg_agent.cli.commands.photo_loader.runtime.init_pool", side_effect=fake_init_pool),
        patch("tg_agent.cli.commands.photo_loader.PhotoTaskService", fake_task),
        patch("tg_agent.cli.commands.photo_loader.PhotoAutoUploadService", fake_auto),
        pytest.raises(typer.Exit) as excinfo,
    ):
        from tg_agent.cli.commands.photo_loader import run

        run(_ns(photo_loader_action="run-due"))

    assert excinfo.value.exit_code == 1
    captured = capsys.readouterr()
    assert "items=2" in captured.out
    assert "failed=1" in captured.out
    assert "1 of 2 due photo item(s) were not sent: item #9: send failed" in captured.err


def test_run_due_action_names_the_items_a_flood_left_waiting(tmp_path, cli_init_patch, capsys):
    """#2054: an item a flood kept from being sent is pending again, due after the
    window — said on the summary: neither reported as sent nor exit 1."""
    db_path = str(tmp_path / "photo_run_due_deferred.db")
    db = Database(db_path)
    asyncio.run(db.initialize())
    _setup_photo_db(db)

    async def fake_init_pool(_config, _db, **_kwargs):
        pool = MagicMock()
        pool.disconnect_all = AsyncMock()
        return MagicMock(), pool

    fake_task, fake_auto = _create_fake_services(
        task_methods={"run_due": AsyncMock(return_value=2)},
        auto_methods={"run_due": AsyncMock(return_value=0)},
    )
    fake_task.last_run_deferred = 1
    fake_task.last_run_errors = [
        "item #9: deferred until 2026-12-04T12:10:00+00:00: refused by the local flood guard; retry in 599s"
    ]

    with (
        cli_init_patch(db, _PHOTO_LOADER_INIT_DB_TARGET),
        patch("tg_agent.cli.commands.photo_loader.runtime.init_pool", side_effect=fake_init_pool),
        patch("tg_agent.cli.commands.photo_loader.PhotoTaskService", fake_task),
        patch("tg_agent.cli.commands.photo_loader.PhotoAutoUploadService", fake_auto),
    ):
        from tg_agent.cli.commands.photo_loader import run

        run(_ns(photo_loader_action="run-due"))

    captured = capsys.readouterr()
    assert "items=2" in captured.out
    assert "failed=0" in captured.out
    assert "deferred=1" in captured.out
    assert "item #9: deferred until 2026-12-04T12:10:00+00:00" in captured.err


def test_run_due_action_names_the_auto_jobs_that_failed(tmp_path, cli_init_patch, capsys):
    """#2048: an auto job that could not run does not stop the jobs behind it.
    The ones that ran are reported; then the command fails naming the other."""
    db_path = str(tmp_path / "photo_run_due_auto_failed.db")
    db = Database(db_path)
    asyncio.run(db.initialize())
    _setup_photo_db(db)

    async def fake_init_pool(_config, _db, **_kwargs):
        pool = MagicMock()
        pool.disconnect_all = AsyncMock()
        return MagicMock(), pool

    async def _run_auto(*, on_progress: Callable[[int, int], None] | None = None, dry_run=False):
        assert dry_run is False and on_progress is not None
        on_progress(1, 2)  # the healthy job went out; the one with the folder gone did not
        raise ValueError("1 of 2 due auto job(s) failed: job #2: Folder not found: /gone")

    fake_task, fake_auto = _create_fake_services(
        task_methods={"run_due": AsyncMock(return_value=0)},
        auto_methods={"run_due": AsyncMock(side_effect=_run_auto)},
    )

    with (
        cli_init_patch(db, _PHOTO_LOADER_INIT_DB_TARGET),
        patch("tg_agent.cli.commands.photo_loader.runtime.init_pool", side_effect=fake_init_pool),
        patch("tg_agent.cli.commands.photo_loader.PhotoTaskService", fake_task),
        patch("tg_agent.cli.commands.photo_loader.PhotoAutoUploadService", fake_auto),
        pytest.raises(SystemExit) as excinfo,
    ):
        from tg_agent.cli.commands.photo_loader import run

        run(_ns(photo_loader_action="run-due"))

    assert excinfo.value.code == 1
    captured = capsys.readouterr()
    assert "[1/2] auto job processed" in captured.out
    assert captured.err.strip() == "Error: 1 of 2 due auto job(s) failed: job #2: Folder not found: /gone"


def test_run_due_action_prints_progress(tmp_path, cli_init_patch, capsys):
    """run-due prints plain [N/M] progress lines when services report progress."""
    db_path = str(tmp_path / "photo_run_due_progress.db")
    db = Database(db_path)
    asyncio.run(db.initialize())
    _setup_photo_db(db)

    async def fake_init_pool(_config, _db, **_kwargs):
        pool = MagicMock()
        pool.disconnect_all = AsyncMock()
        return MagicMock(), pool

    async def _run_items(*, item_id=None, on_progress: Callable[[int, int], None] | None = None):
        assert item_id is None
        assert on_progress is not None
        on_progress(1, 2)
        on_progress(2, 2)
        return 2

    async def _run_auto(*, on_progress: Callable[[int, int], None] | None = None, dry_run=False):
        assert dry_run is False
        assert on_progress is not None
        on_progress(1, 1)
        return 1

    fake_task, fake_auto = _create_fake_services(
        task_methods={"run_due": AsyncMock(side_effect=_run_items)},
        auto_methods={"run_due": AsyncMock(side_effect=_run_auto)},
    )

    with (
        cli_init_patch(db, _PHOTO_LOADER_INIT_DB_TARGET),
        patch("tg_agent.cli.commands.photo_loader.runtime.init_pool", side_effect=fake_init_pool),
        patch("tg_agent.cli.commands.photo_loader.PhotoTaskService", fake_task),
        patch("tg_agent.cli.commands.photo_loader.PhotoAutoUploadService", fake_auto),
    ):
        from tg_agent.cli.commands.photo_loader import run

        run(_ns(photo_loader_action="run-due"))

    out = capsys.readouterr().out
    assert "[1/2] photo item processed" in out
    assert "[2/2] photo item processed" in out
    assert "Progress: 2/2 photo items processed." in out
    assert "[1/1] auto job processed" in out
    assert "Progress: 1/1 auto jobs processed." in out


def test_run_due_action_with_item_id_skips_auto_jobs(tmp_path, cli_init_patch, capsys):
    """Test run-due --item-id only processes the requested item."""
    db_path = str(tmp_path / "photo_run_due_item.db")
    db = Database(db_path)
    asyncio.run(db.initialize())
    _setup_photo_db(db)

    async def fake_init_pool(_config, _db, **_kwargs):
        pool = MagicMock()
        pool.disconnect_all = AsyncMock()
        return MagicMock(), pool

    run_due = AsyncMock(return_value=1)
    auto_run_due = AsyncMock(return_value=2)
    fake_task, fake_auto = _create_fake_services(
        task_methods={"run_due": run_due},
        auto_methods={"run_due": auto_run_due},
    )

    with (
        cli_init_patch(db, _PHOTO_LOADER_INIT_DB_TARGET),
        patch("tg_agent.cli.commands.photo_loader.runtime.init_pool", side_effect=fake_init_pool),
        patch("tg_agent.cli.commands.photo_loader.PhotoTaskService", fake_task),
        patch("tg_agent.cli.commands.photo_loader.PhotoAutoUploadService", fake_auto),
    ):
        from tg_agent.cli.commands.photo_loader import run

        run(_ns(photo_loader_action="run-due", item_id=77))

    out = capsys.readouterr().out
    assert "items=1" in out
    assert "auto_jobs=0" in out
    run_due.assert_awaited_once()
    assert run_due.await_args is not None
    assert run_due.await_args.kwargs["item_id"] == 77
    assert callable(run_due.await_args.kwargs["on_progress"])
    auto_run_due.assert_not_awaited()


def test_run_due_dry_run_previews_without_running_items(tmp_path, cli_init_patch, capsys):
    """run-due --dry-run prints the auto-job plan, asks auto.run_due(dry_run=True),
    and never touches the photo-item path (which has no dry-run): the items are
    previewed from the store alone (#2330)."""
    from tg_agent.services.photo_auto_upload_service import PhotoAutoPreview
    from tg_agent.services.photo_task_service import DuePreview

    db_path = str(tmp_path / "photo_run_due_dry.db")
    db = Database(db_path)
    asyncio.run(db.initialize())
    _setup_photo_db(db)

    async def fake_init_pool(_config, _db, **_kwargs):
        pool = MagicMock()
        pool.disconnect_all = AsyncMock()
        return MagicMock(), pool

    preview = PhotoAutoPreview(
        job_id=3,
        target_dialog_id=-100500,
        target_title="My Channel",
        target_type="channel",
        send_mode=PhotoSendMode.ALBUM,
        files=["/photos/a.jpg", "/photos/b.png"],
    )
    task_run_due = AsyncMock(return_value=9)
    auto_run_due = AsyncMock(return_value=[preview])
    fake_task, fake_auto = _create_fake_services(
        task_methods={
            "run_due": task_run_due,
            "preview_due": AsyncMock(return_value=DuePreview(0, [])),
        },
        auto_methods={"run_due": auto_run_due},
    )

    with (
        cli_init_patch(db, _PHOTO_LOADER_INIT_DB_TARGET),
        patch("tg_agent.cli.commands.photo_loader.runtime.init_pool", side_effect=fake_init_pool),
        patch("tg_agent.cli.commands.photo_loader.PhotoTaskService", fake_task),
        patch("tg_agent.cli.commands.photo_loader.PhotoAutoUploadService", fake_auto),
    ):
        from tg_agent.cli.commands.photo_loader import run

        run(_ns(photo_loader_action="run-due", dry_run=True))

    out = capsys.readouterr().out
    assert "dry-run" in out
    assert "job #3" in out
    assert "My Channel" in out
    assert "/photos/a.jpg" in out
    assert "/photos/b.png" in out
    assert "2 file(s)" in out
    # The auto path is asked for a preview, the item path is never run.
    auto_run_due.assert_awaited_once_with(dry_run=True)
    task_run_due.assert_not_awaited()


def test_auto_delete_action(tmp_path, cli_init_patch, capsys):
    """Test auto-delete action deletes job."""
    db_path = str(tmp_path / "photo_auto_delete.db")
    db = Database(db_path)
    asyncio.run(db.initialize())
    _setup_photo_db(db)

    async def fake_init_pool(_config, _db, **_kwargs):
        pool = MagicMock()
        pool.disconnect_all = AsyncMock()
        return MagicMock(), pool

    fake_task, fake_auto = _create_fake_services(
        auto_methods={
            "get_job": AsyncMock(return_value=MagicMock(id=1, is_active=True)),
            "delete_job": AsyncMock(return_value=None),
        }
    )

    with (
        cli_init_patch(db, _PHOTO_LOADER_INIT_DB_TARGET),
        patch("tg_agent.cli.commands.photo_loader.runtime.init_pool", side_effect=fake_init_pool),
        patch("tg_agent.cli.commands.photo_loader.PhotoTaskService", fake_task),
        patch("tg_agent.cli.commands.photo_loader.PhotoAutoUploadService", fake_auto),
    ):
        from tg_agent.cli.commands.photo_loader import run

        run(_ns(photo_loader_action="auto-delete", id=1))

    out = capsys.readouterr().out
    assert "Deleted auto job #1" in out


@pytest.mark.parametrize(
    ("result", "note_on_stderr"),
    [
        pytest.param(CancelItemResult(True), False, id="nothing-left-on-the-row"),
        pytest.param(CancelItemResult(True, "message ids [901] are live"), True, id="a-live-photo-named-on-the-row"),
    ],
)
def test_batch_cancel_action(tmp_path, cli_init_patch, capsys, result, note_on_stderr):
    """Test batch-cancel action cancels item. What the cancelled row still
    holds — a photo of it that is already out (#2077) — is repeated on stderr
    (#2076)."""
    db_path = str(tmp_path / "photo_batch_cancel.db")
    db = Database(db_path)
    asyncio.run(db.initialize())
    _setup_photo_db(db)

    async def fake_init_pool(_config, _db, **_kwargs):
        pool = MagicMock()
        pool.disconnect_all = AsyncMock()
        return MagicMock(), pool

    fake_task, fake_auto = _create_fake_services(
        task_methods={"cancel_item_result": AsyncMock(return_value=result)}
    )

    with (
        cli_init_patch(db, _PHOTO_LOADER_INIT_DB_TARGET),
        patch("tg_agent.cli.commands.photo_loader.runtime.init_pool", side_effect=fake_init_pool),
        patch("tg_agent.cli.commands.photo_loader.PhotoTaskService", fake_task),
        patch("tg_agent.cli.commands.photo_loader.PhotoAutoUploadService", fake_auto),
    ):
        from tg_agent.cli.commands.photo_loader import run

        run(_ns(photo_loader_action="batch-cancel", id=1))

    captured = capsys.readouterr()
    assert "Cancelled" in captured.out
    assert ("message ids [901] are live" in captured.err) is note_on_stderr


def test_auto_update_action(tmp_path, cli_init_patch, capsys):
    """Test auto-update action updates job."""
    db_path = str(tmp_path / "photo_auto_update.db")
    db = Database(db_path)
    asyncio.run(db.initialize())
    _setup_photo_db(db)

    async def fake_init_pool(_config, _db, **_kwargs):
        pool = MagicMock()
        pool.disconnect_all = AsyncMock()
        return MagicMock(), pool

    fake_task, fake_auto = _create_fake_services(
        auto_methods={
            "get_job": AsyncMock(return_value=MagicMock(id=1, is_active=True)),
            "update_job": AsyncMock(return_value=None),
        }
    )

    with (
        cli_init_patch(db, _PHOTO_LOADER_INIT_DB_TARGET),
        patch("tg_agent.cli.commands.photo_loader.runtime.init_pool", side_effect=fake_init_pool),
        patch("tg_agent.cli.commands.photo_loader.PhotoTaskService", fake_task),
        patch("tg_agent.cli.commands.photo_loader.PhotoAutoUploadService", fake_auto),
    ):
        from tg_agent.cli.commands.photo_loader import run

        run(
            _ns(
                photo_loader_action="auto-update",
                id=1,
                folder="/new/path",
                mode="album",
                caption="New caption",
                interval=30,
                active=True,
                paused=False,
            )
        )

    out = capsys.readouterr().out
    assert "Updated auto job #1" in out


# The one line a row stored at 0 says about itself.
_REASON = "interval_minutes: Input should be greater than or equal to 1"
_AUTO_JOB_DB = "photo_auto_jobs.db"


@pytest.fixture
def auto_job_stand(tmp_path, cli_init_patch, monkeypatch):
    """The real service and store behind ``photo-loader run`` for several
    commands in one test.

    A command closes the database it was given, so every command opens its own
    connection to the same file (``fresh_database=True``); ``seed`` is the
    test's own connection, for the rows it writes and reads itself. The pool
    needs no account: the commands of #2355 take their target as a numeric id."""
    seed = Database(str(tmp_path / _AUTO_JOB_DB))
    asyncio.run(seed.initialize())
    # #2364: the phone the commands pass must be an account of the project;
    # the pool stays faked — these commands take their target as a numeric id.
    _seed_project_account(seed)

    async def fake_init_pool(_config, _db, **_kwargs):
        pool = MagicMock()
        pool.clients = {"+79000000001": object()}  # #2364: connected in this pool
        pool.disconnect_all = AsyncMock()
        return MagicMock(), pool

    from tg_agent.cli.commands.photo_loader import run

    stand = SimpleNamespace(seed=seed, run=run)

    def _create(folder: Path, interval: int) -> int:
        return _exit_code(
            run,
            _ns(
                photo_loader_action="auto-create",
                phone="+79000000001",
                target="-1002000000001",
                folder=str(folder),
                mode="album",
                caption=None,
                interval=interval,
            ),
        )

    stand.create = _create
    with (
        cli_init_patch(seed, _PHOTO_LOADER_INIT_DB_TARGET, fresh_database=True),
        patch("tg_agent.cli.commands.photo_loader.runtime.init_pool", side_effect=fake_init_pool),
    ):
        try:
            yield stand
        finally:
            asyncio.run(seed.close())


def _auto_job_folder(tmp_path: Path, name: str) -> Path:
    folder = tmp_path / name
    folder.mkdir()
    (folder / "photo.png").write_bytes(b"\x89PNG")
    return folder


async def _poison_interval(seed: Database, job_id: int) -> None:
    """Store job ``job_id`` with the interval the model forbids — the row as
    ``auto-update --interval 0`` wrote it before #2355: a raw write past the
    model, by the SQL of the old command."""
    await seed.execute_write("UPDATE photo_auto_upload_jobs SET interval_minutes = ? WHERE id = ?", (0, job_id))


def _auto_job_ids(seed: Database) -> list[int | None]:
    return [job.id for job in asyncio.run(seed.repos.photo_loader.list_auto_jobs())]


def test_auto_update_refuses_an_interval_the_model_forbids(auto_job_stand, tmp_path, capsys):
    """#2355: `auto-update <id> --interval 0` answered `Updated auto job #1` and
    left a row no command could read. It is refused as `auto-create` refuses it:
    exit 1, the reason on stderr, nothing on stdout, the job unchanged. The real
    service and store."""
    folder = _auto_job_folder(tmp_path, "shots")
    assert auto_job_stand.create(folder, 60) == 0

    code = _exit_code(auto_job_stand.run, _ns(photo_loader_action="auto-update", id=1, interval=0))

    job = asyncio.run(auto_job_stand.seed.repos.photo_loader.get_auto_job(1))
    captured = capsys.readouterr()

    assert job is not None and job.interval_minutes == 60
    assert code == 1
    assert captured.out.count("Created auto job") == 1 and "Updated auto job" not in captured.out
    assert "Error: " in captured.err and "interval_minutes" in captured.err
    assert "Traceback" not in captured.err


def test_a_row_nobody_can_parse_stops_no_command(auto_job_stand, tmp_path, capsys):
    """#2355: with a row stored at the interval the model forbids, every command
    after it — `auto-list`, `run-due --dry-run`, the repair, the delete — ended
    with the validation error, exit 1. Each one works again: the list names the
    jobs it can read, the plan is the healthy job's, the repair and the delete
    take the row. The real service and store."""
    run = auto_job_stand.run
    assert auto_job_stand.create(_auto_job_folder(tmp_path, "shots"), 60) == 0
    assert auto_job_stand.create(_auto_job_folder(tmp_path, "other"), 5) == 0
    # The row as the command wrote it before this rule: a raw write past the model.
    asyncio.run(_poison_interval(auto_job_stand.seed, 1))

    listed = _exit_code(run, _ns(photo_loader_action="auto-list"))
    planned = _exit_code(run, _ns(photo_loader_action="run-due", item_id=None, dry_run=True))
    repaired = _exit_code(run, _ns(photo_loader_action="auto-update", id=1, interval=60))
    removed = _exit_code(run, _ns(photo_loader_action="auto-delete", id=1))
    left = _auto_job_ids(auto_job_stand.seed)

    captured = capsys.readouterr()
    assert (listed, planned, repaired, removed) == (0, 0, 0, 0)
    assert "1 validation error" not in captured.err and "Traceback" not in captured.err
    assert f"#1 unreadable: its row does not read ({_REASON})" in captured.out  # the row, named
    assert "#2 target=" in captured.out  # the list names the healthy job too
    # The plan is the healthy job's alone: a row that does not read has no plan
    # to preview, and the dry run does not fail for it.
    assert captured.out.count("    - ") == 1 and "other/photo.png" in captured.out
    assert "Updated auto job #1" in captured.out and "Deleted auto job #1" in captured.out
    assert left == [2]


def test_auto_list_says_why_a_row_cannot_be_read(auto_job_stand, tmp_path, capsys):
    """#2355: a row that cannot be rebuilt is reported in the list with its
    reason — as a job that could not run is — instead of taking the list down."""
    assert auto_job_stand.create(_auto_job_folder(tmp_path, "shots"), 60) == 0
    asyncio.run(_poison_interval(auto_job_stand.seed, 1))

    code = _exit_code(auto_job_stand.run, _ns(photo_loader_action="auto-list"))

    captured = capsys.readouterr()
    assert code == 0
    assert "#1 unreadable: " in captured.out and _REASON in captured.out


async def _poison_send_mode(seed: Database, job_id: int) -> None:
    """Store job ``job_id`` with a send mode the enum has no member for — the
    raw ``PhotoSendMode(row)`` conversion raised a bare ValueError no reader
    caught (#2355 review)."""
    await seed.execute_write(
        "UPDATE photo_auto_upload_jobs SET send_mode = ? WHERE id = ?", ("no-such-mode", job_id)
    )


async def _poison_timestamp(seed: Database, job_id: int) -> None:
    """Store job ``job_id`` with a ``last_run_at`` no parser accepts."""
    await seed.execute_write(
        "UPDATE photo_auto_upload_jobs SET last_run_at = ? WHERE id = ?", ("not-a-date", job_id)
    )


def test_a_row_the_enum_and_the_clock_reject_stops_no_command(auto_job_stand, tmp_path, capsys):
    """#2355 review: the raw conversions of a row — the enum lookup and the
    timestamp parser — raised a bare ValueError, which escaped the per-row
    normalization and killed the list, the plan and the delete lockout. Every
    row read goes through the model now: the listing skips and names, the
    plan is the healthy sibling's, the delete takes the row."""
    run = auto_job_stand.run
    assert auto_job_stand.create(_auto_job_folder(tmp_path, "shots"), 60) == 0
    assert auto_job_stand.create(_auto_job_folder(tmp_path, "other"), 5) == 0
    asyncio.run(_poison_send_mode(auto_job_stand.seed, 1))
    asyncio.run(_poison_timestamp(auto_job_stand.seed, 1))

    listed = _exit_code(run, _ns(photo_loader_action="auto-list"))
    planned = _exit_code(run, _ns(photo_loader_action="run-due", item_id=None, dry_run=True))
    removed = _exit_code(run, _ns(photo_loader_action="auto-delete", id=1))
    left = _auto_job_ids(auto_job_stand.seed)

    captured = capsys.readouterr()
    assert (listed, planned, removed) == (0, 0, 0)
    assert "Traceback" not in captured.err and "ValueError" not in captured.err
    assert "#1 unreadable: " in captured.out
    assert "#2 target=" in captured.out  # the healthy sibling is named too
    assert captured.out.count("    - ") == 1 and "other/photo.png" in captured.out
    assert "Deleted auto job #1" in captured.out
    assert left == [2]


def test_repairing_an_unreadable_job_refuses_the_folder_a_job_created_meanswhile(
    auto_job_stand, tmp_path, capsys
):
    """#2355 review: job A stored at interval 0 is unreadable, so creating job
    B on its folder succeeds — and repairing A with `--interval 60` skipped
    the twin check (an interval-only change reads no folder) and armed both
    on one folder. The repair checks the stored identity: the twin is named,
    the broken row stays as it was. A repair that pauses the job posts
    nothing and is refused by nothing."""
    run = auto_job_stand.run
    folder = _auto_job_folder(tmp_path, "shots")
    assert auto_job_stand.create(folder, 60) == 0
    asyncio.run(_poison_interval(auto_job_stand.seed, 1))
    # B on the same folder: A is unreadable, the twin check cannot see it.
    assert auto_job_stand.create(folder, 5) == 0

    repaired = _exit_code(run, _ns(photo_loader_action="auto-update", id=1, interval=60))

    async def _rows() -> list[tuple]:
        cur = await auto_job_stand.seed.execute(
            "SELECT id, interval_minutes, is_active FROM photo_auto_upload_jobs ORDER BY id"
        )
        return [(r["id"], r["interval_minutes"], r["is_active"]) for r in await cur.fetchall()]

    state = asyncio.run(_rows())

    captured = capsys.readouterr()
    assert repaired == 1
    assert "already watches folder" in captured.err
    assert (1, 0, 1) in state  # the refused repair left the broken row as it was

    # A repair that pauses the job posts nothing: it is refused by nothing, and
    # it is the way out of the collision.
    paused = _exit_code(
        run,
        _ns(photo_loader_action="auto-update", id=1, interval=60, paused=True),
    )
    state = asyncio.run(_rows())
    captured = capsys.readouterr()
    assert paused == 0
    assert (1, 60, 0) in state
