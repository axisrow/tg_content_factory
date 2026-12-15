"""Tests for photo_loader CLI commands."""
from __future__ import annotations

import argparse
import asyncio
from collections.abc import Callable
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
import typer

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

    async def fake_init_pool(_config, _db):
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

    async def fake_init_pool(_config, _db):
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

    async def fake_init_pool(_config, _db):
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

    async def fake_init_pool(_config, _db):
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
        # What a run with every item sent leaves behind (#1969).
        last_run_failed = 0
        last_run_deferred = 0
        last_run_errors: list[str] = []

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

    async def fake_init_pool(_config, _db):
        pool = MagicMock()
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

    async def fake_init_pool(_config, _db):
        pool = MagicMock()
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

    async def fake_init_pool(_config, _db):
        pool = MagicMock()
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

    async def fake_init_pool(_config, _db):
        pool = MagicMock()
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

    async def fake_init_pool(_config, _db):
        pool = MagicMock()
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

    async def fake_init_pool(_config, _db):
        pool = MagicMock()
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

    async def fake_init_pool(_config, _db):
        pool = MagicMock()
        pool.disconnect_all = AsyncMock()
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

    async def fake_init_pool(_config, _db):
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

    async def fake_init_pool(_config, _db):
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

    async def fake_init_pool(_config, _db):
        pool = MagicMock()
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


def test_auto_list_action(tmp_path, cli_init_patch, capsys):
    """Test auto-list action lists auto jobs."""
    db_path = str(tmp_path / "photo_auto_list.db")
    db = Database(db_path)
    asyncio.run(db.initialize())
    _setup_photo_db(db)

    async def fake_init_pool(_config, _db):
        pool = MagicMock()
        pool.disconnect_all = AsyncMock()
        return MagicMock(), pool

    fake_task, fake_auto = _create_fake_services(
        auto_methods={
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

    async def fake_init_pool(_config, _db):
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

    async def fake_init_pool(_config, _db):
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

    async def fake_init_pool(_config, _db):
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

    async def fake_init_pool(_config, _db):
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

    async def fake_init_pool(_config, _db):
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

    async def fake_init_pool(_config, _db):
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

    async def fake_init_pool(_config, _db):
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

    async def fake_init_pool(_config, _db):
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
    and never touches the photo-item path (which has no dry-run)."""
    from tg_agent.services.photo_auto_upload_service import PhotoAutoPreview

    db_path = str(tmp_path / "photo_run_due_dry.db")
    db = Database(db_path)
    asyncio.run(db.initialize())
    _setup_photo_db(db)

    async def fake_init_pool(_config, _db):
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
        task_methods={"run_due": task_run_due},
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

    async def fake_init_pool(_config, _db):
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

    async def fake_init_pool(_config, _db):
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

    async def fake_init_pool(_config, _db):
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
