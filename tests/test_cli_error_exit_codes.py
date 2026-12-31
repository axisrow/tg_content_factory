"""CLI failures must exit non-zero with the error on stderr (#1486).

Automation-first exit-code contract: a failed command raises ``typer.Exit``
(message on stderr, non-zero code); stdout stays for results. Empty-but-valid
results ("No messages found.") deliberately keep exit 0 — they are not failures
and are asserted as such by the existing behaviour tests.

Written red against the print-and-return pattern (errors exited 0) and pinning
the fixed behaviour: each driver runs the real ``*_impl`` body and asserts the
``typer.Exit`` plus the stderr fragment a script would match on.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import os
import re
import sys
from datetime import datetime, timedelta, timezone
from functools import partial
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
import typer
from telethon_floodgate import (
    FloodWaitInfo,
    HandledFloodWaitError,
    TelegramRateLimitedError,
    TelegramRpcDeferredError,
)

from tests.helpers import cli_add_channel, telethon_miss, vacant_username_miss
from tg_agent.cli.commands import (
    account,
    agent,
    analytics,
    channel,
    collect,
    dialogs,
    photo_loader,
    ping,
    scheduler,
    search_query,
    translate,
)
from tg_agent.cli.commands import filter as filter_commands
from tg_agent.cli.pipeline import crud, generation, graph, moderation, responses
from tg_agent.cli.pipeline import requests as pipeline_requests
from tg_agent.config import AppConfig
from tg_agent.database.bundles import PipelineBundle, SearchQueryBundle
from tg_agent.models import Account, Message
from tg_agent.services.photo_task_service import CancelItemResult
from tg_agent.services.pipeline_service import PipelineScopeError, PipelineService
from tg_agent.services.search_query_service import SearchQueryService
from tg_agent.services.telegram_actions import (
    TelegramActionClientUnavailableError,
    TelegramActionNoMediaError,
)
from tg_agent.telegram.dialog_removal import OWN_CHANNEL_REASON, DialogRemoval

try:
    # The helper lands in tests/helpers.py with PR #2387; the copy below serves until then.
    from tests.helpers import plain_terminal_text
except ImportError:
    _CSI_ESCAPES = re.compile(r"\x1b\[[0-?]*[ -/]*[@-~]")
    _BOX_CHARACTERS = re.compile(r"[─-▟]")

    def plain_terminal_text(text: str) -> str:
        """*text* as one line with its terminal rendering taken out (#2347)."""
        unframed = _BOX_CHARACTERS.sub("", _CSI_ESCAPES.sub("", text))
        return " ".join(unframed.split())



pytestmark = pytest.mark.aiosqlite_serial

PHONE = "+10000000001"


def _flood_info(seconds: int = 90) -> FloodWaitInfo:
    return FloodWaitInfo(
        operation="cli_test",
        phone=PHONE,
        wait_seconds=seconds,
        next_available_at_utc=datetime.now(timezone.utc) + timedelta(seconds=seconds),
        detail="тестовый флуд",
    )


def _ns(**kw) -> argparse.Namespace:
    return argparse.Namespace(**kw)


def _assert_exit(excinfo, capsys, fragment: str, code: int = 1) -> None:
    assert excinfo.value.exit_code == code
    err = capsys.readouterr().err
    assert fragment in err


# ---------------------------------------------------------------------------
# messages read --live
# ---------------------------------------------------------------------------


def _live_pool(**kw):
    pool = MagicMock()
    pool.clients = kw.get("clients", {PHONE: object()})
    pool.disconnect_all = AsyncMock()
    pool.get_native_client_by_phone = AsyncMock(
        return_value=kw.get("native", (MagicMock(), PHONE))
    )
    if "resolve" in kw:
        pool.resolve_entity_with_warm = AsyncMock(side_effect=kw["resolve"])
    else:
        pool.resolve_entity_with_warm = AsyncMock(return_value=SimpleNamespace(id=1))
    return pool


def _run_live_impl(pool, *, identifier="@dlg", phone: str | None = PHONE):
    async def fake_init_pool(_, __, **_kwargs):
        return MagicMock(), pool

    from tg_agent.cli.commands.messages import messages_read_impl

    with patch("tg_agent.cli.runtime.init_pool", side_effect=fake_init_pool):
        asyncio.run(
            messages_read_impl(
                "config.yaml",
                identifier=identifier,
                limit=10,
                live=True,
                phone=phone,
            )
        )


async def _empty_iter():
    return
    yield  # pragma: no cover


async def _boom_iter():
    raise RuntimeError("boom")
    yield  # pragma: no cover


class TestMessagesLiveExitCodes:
    def test_no_connected_accounts(self, cli_env, capsys):
        pool = _live_pool(clients={})
        with pytest.raises(typer.Exit) as excinfo:
            _run_live_impl(pool, phone=None)
        _assert_exit(excinfo, capsys, "No connected accounts.")

    def test_pinned_phone_empty_pool_names_the_account(self, cli_env, capsys):
        """#2237: an explicit --phone on the (filtered) pool that came back
        empty names the account — "No connected accounts." would read as the
        project having none."""
        pool = _live_pool(clients={})
        with pytest.raises(typer.Exit) as excinfo:
            _run_live_impl(pool)
        _assert_exit(excinfo, capsys, f"Account {PHONE} not connected")

    def test_session_lock_names_holder(self, cli_env, capsys, monkeypatch, tmp_path):
        """#2493: a live read reaches the real pool and reports the competing lock on stderr."""
        from tg_agent.cli.main import main
        from tg_agent.telegram.session_lock import SessionLock

        session = "locked-test-session"
        asyncio.run(cli_env.add_account(Account(phone=PHONE, session_string=session, is_active=True)))
        lock_dir = tmp_path / "locks"
        monkeypatch.setenv("TGCF_SESSION_LOCK_DIR", str(lock_dir))
        monkeypatch.setenv("TGCF_SESSION_LOCK_GRACE_SECONDS", "0")
        monkeypatch.setattr(sys, "argv", ["tg-agent", "messages", "read", "me", "--live", "--phone", PHONE])
        holder = SessionLock(PHONE, f"string:{session}", lock_dir=lock_dir)
        holder.acquire()
        try:
            with pytest.raises(SystemExit) as excinfo:
                main()
        finally:
            holder.release()

        assert excinfo.value.code == 1
        captured = capsys.readouterr()
        assert captured.out == ""
        assert f"held by PID {os.getpid()}" in captured.err
        assert "retry" in captured.err
        assert "not connected" not in captured.err
        assert "Traceback" not in captured.err
        assert session not in captured.err

    def test_phone_not_connected(self, cli_env, capsys):
        pool = _live_pool(clients={PHONE: object()})
        with pytest.raises(typer.Exit) as excinfo:
            _run_live_impl(pool, phone="+19999999999")
        _assert_exit(excinfo, capsys, "Account +19999999999 not connected")

    def test_connect_deferral_names_the_wait(self, cli_env, capsys):
        """#2238: a connect the flood guard deferred is a wait with a deadline.

        The requested phone never connected because its authorization probe
        flood-waited (#2238) — the command re-raises the stored refusal (main()
        renders the curated `Refused:` line) instead of "Account … not
        connected.", which reads a throttled session as a dead one."""
        pool = _live_pool(clients={"+19999999999": object()})
        deferral = TelegramRateLimitedError(PHONE, "auth", 120.0)
        pool._connect_deferrals = {PHONE: deferral}
        with pytest.raises(TelegramRateLimitedError) as excinfo:
            _run_live_impl(pool)
        assert excinfo.value is deferral

    def test_client_unavailable(self, cli_env, capsys):
        pool = _live_pool(native=None)
        with pytest.raises(typer.Exit) as excinfo:
            _run_live_impl(pool)
        _assert_exit(excinfo, capsys, f"Client for {PHONE} unavailable")

    def test_resolve_failure(self, cli_env, capsys):
        from tg_agent.models import Account

        asyncio.run(cli_env.add_account(Account(phone=PHONE, session_string="s", is_primary=True)))
        pool = _live_pool(resolve=ValueError("Cannot find any entity"))
        with pytest.raises(typer.Exit) as excinfo:
            _run_live_impl(pool)
        _assert_exit(excinfo, capsys, f"Cannot resolve '@dlg' via account {PHONE}")

    def test_resolve_failure_without_a_message_names_the_class(self, cli_env, capsys):
        """``asyncio.TimeoutError()`` has an empty str(): the reason is its class, never ": ."."""
        from tg_agent.models import Account

        asyncio.run(cli_env.add_account(Account(phone=PHONE, session_string="s", is_primary=True)))
        pool = _live_pool(resolve=asyncio.TimeoutError())
        with pytest.raises(typer.Exit) as excinfo:
            _run_live_impl(pool)
        _assert_exit(excinfo, capsys, f"Cannot resolve '@dlg' via account {PHONE}: TimeoutError.")

    def test_flood_wait(self, cli_env, capsys):
        pool = _live_pool()
        fake_client = MagicMock()
        fake_client.iter_messages = MagicMock(return_value=_empty_iter())
        pool.get_native_client_by_phone = AsyncMock(return_value=(fake_client, PHONE))

        async def _raise_flood(coro, **_):
            # Consume the unread coroutine before failing, or its GC shows up
            # as an unraisable warning attributed to a later test. The old
            # aclose-only probe silently no-oped — coroutine objects have
            # close(), not aclose() — so _read_messages leaked and flaked
            # random later serial-lane tests (#1471 CI).
            coro.close()
            raise HandledFloodWaitError(_flood_info())

        flood_patch = patch(
            "tg_agent.cli.commands.messages.run_with_flood_wait",
            new=_raise_flood,
        )
        with pytest.raises(typer.Exit) as excinfo, flood_patch:
            _run_live_impl(pool)
        _assert_exit(excinfo, capsys, "Flood wait")

    def test_read_error(self, cli_env, capsys):
        pool = _live_pool()
        fake_client = MagicMock()
        fake_client.iter_messages = MagicMock(return_value=_boom_iter())
        pool.get_native_client_by_phone = AsyncMock(return_value=(fake_client, PHONE))
        with pytest.raises(typer.Exit) as excinfo:
            _run_live_impl(pool)
        _assert_exit(excinfo, capsys, "Error reading messages")


# ---------------------------------------------------------------------------
# dialogs
# ---------------------------------------------------------------------------


def _dlg_pool(**kw):
    pool = MagicMock()
    pool.clients = kw.get("clients", {PHONE: object()})
    if "resolve_any" in kw:
        pool.resolve_any_entity = AsyncMock(side_effect=kw["resolve_any"])
    return pool


def _dlg_args(**kw) -> argparse.Namespace:
    kw.setdefault("phone", PHONE)
    return argparse.Namespace(**kw)


def _dlg_pool_resolving(miss: BaseException):
    """A real pool whose resolver answers `miss` for the pinned phone: the arm
    `dialogs resolve` reads is the pool's own (`resolve_any_entity`)."""
    from tg_agent.telegram.client_pool import ClientPool

    pool = ClientPool(MagicMock(api_id=1, api_hash="hash", proxy=None), MagicMock())
    pool.clients = {PHONE: object()}
    pool.get_client_by_phone = AsyncMock(return_value=(MagicMock(), PHONE))
    pool.release_client = AsyncMock()
    pool.resolve_entity_with_warm = AsyncMock(side_effect=miss)  # type: ignore[method-assign]
    return pool


class TestDialogsExitCodes:
    @pytest.mark.parametrize(
        ("clients", "phone", "fragment"),
        [
            ({}, None, "No connected accounts."),
            ({PHONE: object()}, "+19999999999", "Account +19999999999 not connected"),
            # #2237: under the phone filter an empty pool means THIS account
            # did not connect — name it, not the project.
            ({}, "+19999999999", "Account +19999999999 not connected"),
        ],
    )
    def test_resolve_phone_choke_point(self, clients, phone, fragment, capsys):
        from tg_agent.cli.commands.dialogs import _resolve_phone

        with pytest.raises(typer.Exit) as excinfo:
            asyncio.run(
                _resolve_phone(MagicMock(), _dlg_pool(clients=clients), _dlg_args(phone=phone))
            )
        _assert_exit(excinfo, capsys, fragment)

    def test_resolve_phone_connect_deferral_names_the_wait(self, capsys):
        """#2238: the dialogs choke point re-raises the stored connect refusal."""
        from tg_agent.cli.commands.dialogs import _resolve_phone

        pool = _dlg_pool(clients={"+19999999999": object()})
        deferral = TelegramRateLimitedError(PHONE, "auth", 120.0)
        pool._connect_deferrals = {PHONE: deferral}
        with pytest.raises(TelegramRateLimitedError) as excinfo:
            asyncio.run(_resolve_phone(MagicMock(), pool, _dlg_args(phone=PHONE)))
        assert excinfo.value is deferral

    @pytest.mark.parametrize(
        ("side_effect", "fragment"),
        [
            (RuntimeError("no_client left"), "No connected accounts."),
            (RuntimeError("db gone"), "Error resolving entity"),
        ],
    )
    def test_resolve_entity_error(self, side_effect, fragment, capsys):
        from tg_agent.cli.commands.dialogs import _dialogs_resolve

        pool = _dlg_pool(resolve_any=side_effect)
        with pytest.raises(typer.Exit) as excinfo:
            asyncio.run(_dialogs_resolve(_dlg_args(identifier="@dlg"), MagicMock(), pool))
        _assert_exit(excinfo, capsys, fragment)

    def test_resolve_entity_not_found(self, capsys):
        from tg_agent.cli.commands.dialogs import _dialogs_resolve

        pool = _dlg_pool()
        pool.resolve_any_entity = AsyncMock(return_value=None)
        with pytest.raises(typer.Exit) as excinfo:
            asyncio.run(_dialogs_resolve(_dlg_args(identifier="@dlg"), MagicMock(), pool))
        _assert_exit(excinfo, capsys, "Entity '@dlg' not found")

    @pytest.mark.parametrize(
        ("identifier", "miss"),
        [
            ("@nobody_2317", vacant_username_miss("nobody_2317")),
            ("9000000123", telethon_miss("Could not find the input entity for PeerUser(user_id=9000000123).")),
        ],
        ids=["vacant-name", "numeric-id"],
    )
    def test_resolve_entity_a_telethon_miss_is_one_line_without_a_traceback(self, identifier, miss, capsys, caplog):
        """#2317: a miss Telethon reports as a plain ValueError — a name nobody holds,
        a numeric id no account knows — is the definitive miss: the one `not found`
        line on stderr, exit 1, and the log names it in one line, never a traceback."""
        from tg_agent.cli.commands.dialogs import _dialogs_resolve

        pool = _dlg_pool_resolving(miss)
        with caplog.at_level("WARNING", logger="tg_agent.telegram.pool_dialogs"), pytest.raises(typer.Exit) as excinfo:
            asyncio.run(_dialogs_resolve(_dlg_args(identifier=identifier), MagicMock(), pool))
        assert excinfo.value.exit_code == 1
        captured = capsys.readouterr()
        assert captured.out == ""
        assert captured.err == f"Entity '{identifier}' not found.\n"
        assert "Traceback" not in captured.err + caplog.text

    @pytest.mark.parametrize(
        ("refusal", "family"),
        [
            (
                TelegramRpcDeferredError(
                    PHONE, "rpc_default", 496.6, "GetUsersRequest", category="default", budget="flood_backoff"
                ),
                "family default",
            ),
            (TelegramRateLimitedError(PHONE, "default", 496.6), "family default"),
            (HandledFloodWaitError(_flood_info(497)), None),
        ],
        ids=["rpc-guard", "family-pause", "telegram-flood-wait"],
    )
    def test_resolve_entity_refused_is_not_a_miss(self, refusal, family, capsys):
        """#2150: a lookup the guard refused is a refusal, never "not found" —
        one curated line with the deadline, exit 1, and no raw phone."""
        from tg_agent.cli.commands.dialogs import _dialogs_resolve

        pool = _dlg_pool(resolve_any=refusal)
        with pytest.raises(typer.Exit) as excinfo:
            asyncio.run(_dialogs_resolve(_dlg_args(identifier="me"), MagicMock(), pool))
        assert excinfo.value.exit_code == 1
        err = capsys.readouterr().err
        assert err.startswith("Resolve refused")
        assert "retry in 49" in err
        assert "not found" not in err
        assert "Error resolving entity" not in err
        assert PHONE not in err
        if family is not None:
            assert err.startswith("Resolve refused (family default): ")
        else:
            assert err.startswith("Resolve refused: ")

    @pytest.mark.parametrize(
        ("failure", "fragment"),
        [
            (ConnectionError("offline GetDialogs request timed out"), "offline GetDialogs request timed out"),
            (asyncio.TimeoutError(), "TimeoutError"),
        ],
        ids=["connection-error", "timeout"],
    )
    def test_resolve_entity_transport_failure_is_not_a_miss(self, failure, fragment, capsys):
        """#2236: a warm-up that could not finish is a failed lookup, never
        "not found" — the connection/timeout is the command's diagnostic."""
        from tg_agent.cli.commands.dialogs import _dialogs_resolve

        pool = _dlg_pool(resolve_any=failure)
        with pytest.raises(typer.Exit) as excinfo:
            asyncio.run(_dialogs_resolve(_dlg_args(identifier="-100456"), MagicMock(), pool))
        assert excinfo.value.exit_code == 1
        err = capsys.readouterr().err
        assert fragment in err
        assert "not found" not in err

    @pytest.mark.parametrize(
        ("exc", "fragment"),
        [
            (TelegramActionClientUnavailableError("no client"), f"Client for {PHONE} unavailable"),
            (HandledFloodWaitError(_flood_info()), "Flood wait"),
            (RuntimeError("asr down"), "Error transcribing"),
        ],
    )
    def test_transcribe_errors(self, exc, fragment, capsys):
        from tg_agent.cli.commands import dialogs

        svc = MagicMock()
        svc.transcribe_voice = AsyncMock(side_effect=exc)
        with pytest.raises(typer.Exit) as excinfo, patch.object(
            dialogs, "TelegramActionService", return_value=svc
        ):
            asyncio.run(
                dialogs._dialogs_transcribe(
                    _dlg_args(engine="groq", chat_id=100, message_id=7),
                    MagicMock(),
                    _dlg_pool(),
                )
            )
        _assert_exit(excinfo, capsys, fragment)

    @pytest.mark.parametrize(
        ("result", "fragment"),
        [
            (
                {"status": "error", "error": "В сообщении нет голосового или видеокружка для транскрипции."},
                "нет голосового или видеокружка",
            ),
            (
                {
                    "status": "error",
                    "error": "GROQ_API_KEY is not configured on this server. Use another engine or set GROQ_API_KEY.",
                },
                "GROQ_API_KEY is not configured",
            ),
            (
                {
                    "status": "error",
                    "error": "Unknown engine 'foobar'. Expected one of: groq, openai, telegram, whisper.",
                },
                "Unknown engine 'foobar'",
            ),
            (
                {"status": "premium_required", "error": "Нет аккаунтов с Telegram Premium."},
                "Нет аккаунтов с Telegram Premium",
            ),
            ({"status": "premium_required"}, "Telegram Premium"),
            ({"status": "pending"}, "pending"),
            ({"status": "error"}, "Transcription failed."),
            ({"status": "weird"}, "Transcription failed."),
        ],
        ids=[
            "no-voice-note",
            "engine-not-configured",
            "unknown-engine",
            "premium-required",
            "premium-required-without-reason",
            "pending",
            "failed-without-reason",
            "unknown-status",
        ],
    )
    def test_transcribe_without_a_transcript_exits_non_zero(self, result, fragment, capsys):
        """#2334: a status that transcribed nothing — no voice note at the message
        id, an engine unknown or not configured, no Premium account, a transcript
        Telegram still holds as pending, a failure — is a failed command: exit 1,
        the reason on stderr, nothing on stdout. Exit 0 with the explanation
        printed read as a successful transcription that happens to have no text."""
        from tg_agent.cli.commands import dialogs

        svc = MagicMock()
        svc.transcribe_voice = AsyncMock(return_value=result)
        with pytest.raises(typer.Exit) as excinfo, patch.object(
            dialogs, "TelegramActionService", return_value=svc
        ):
            asyncio.run(
                dialogs._dialogs_transcribe(
                    _dlg_args(engine="groq", chat_id=100, message_id=7),
                    MagicMock(),
                    _dlg_pool(),
                )
            )
        assert excinfo.value.exit_code == 1
        captured = capsys.readouterr()
        assert fragment in captured.err
        assert captured.out == ""

    def test_transcribe_with_a_transcript_stays_exit_zero(self, capsys):
        """#2334: a produced transcript is the exit-0 answer — its text on stdout,
        nothing on stderr."""
        from tg_agent.cli.commands import dialogs

        svc = MagicMock()
        svc.transcribe_voice = AsyncMock(
            return_value={"status": "ok", "text": "текст голосового", "source": "groq", "cached": False}
        )
        with patch.object(dialogs, "TelegramActionService", return_value=svc):
            asyncio.run(
                dialogs._dialogs_transcribe(
                    _dlg_args(engine="groq", chat_id=100, message_id=7),
                    MagicMock(),
                    _dlg_pool(),
                )
            )
        captured = capsys.readouterr()
        assert "текст голосового" in captured.out
        assert "not verbatim" in captured.out
        assert captured.err == ""

    def test_download_media_without_media_exits_non_zero(self, capsys):
        """#2334: a message without media is a failed download — exit 1, the reason
        on stderr — not `No media in this message.` on stdout with exit 0; a
        missing message id already exits 1."""
        from tg_agent.cli.commands import dialogs

        svc = MagicMock()
        svc.download_media = AsyncMock(side_effect=TelegramActionNoMediaError("no_media"))
        args = _dlg_args(chat_id=100, message_id=7, output_dir=".")
        with pytest.raises(typer.Exit) as excinfo, patch.object(
            dialogs, "TelegramActionService", return_value=svc
        ):
            asyncio.run(dialogs._dialogs_download_media(args, MagicMock(), _dlg_pool()))
        assert excinfo.value.exit_code == 1
        captured = capsys.readouterr()
        assert "No media in this message." in captured.err
        assert captured.out == ""

    def test_edit_permissions_requires_a_flag(self, capsys):
        from tg_agent.cli.commands.dialogs import _dialogs_edit_permissions

        args = _dlg_args(
            yes=True,
            chat_id=100,
            user_id=5,
            send_messages=None,
            send_media=None,
            until_date=None,
        )
        with pytest.raises(typer.Exit) as excinfo:
            asyncio.run(_dialogs_edit_permissions(args, MagicMock(), _dlg_pool()))
        _assert_exit(excinfo, capsys, "specify at least one flag")

    def test_archive_history_invalid_chat_id(self, capsys):
        from tg_agent.cli.commands import dialogs

        args = _dlg_args(config="config.yaml", chat_id="not-a-number")
        with patch.object(dialogs.runtime, "validated_config", return_value=AppConfig()):
            with pytest.raises(typer.Exit) as excinfo:
                asyncio.run(dialogs._dialogs_archive_history(args, MagicMock(), _dlg_pool()))
        _assert_exit(excinfo, capsys, "Invalid --chat-id")

    def test_create_channel_empty_response(self, capsys):
        from tg_agent.cli.commands import dialogs

        svc = MagicMock()
        svc.create_channel = AsyncMock(
            side_effect=RuntimeError("Telegram returned empty response — updates empty")
        )
        args = _dlg_args(dialogs_action="create-channel", title="T", about=None, username=None)
        with pytest.raises(typer.Exit) as excinfo, patch.object(
            dialogs, "TelegramActionService", return_value=svc
        ):
            asyncio.run(dialogs._dialogs_create_channel(args, MagicMock(), _dlg_pool()))
        _assert_exit(excinfo, capsys, "Telegram returned empty response")


# ---------------------------------------------------------------------------
# account (SSO export/import, auth codes)
# ---------------------------------------------------------------------------


class TestAccountExitCodes:
    @pytest.mark.parametrize(
        ("kwargs", "fragment"),
        [
            ({}, "provide exactly one of --id or --phone"),
            ({"id": 1, "phone": PHONE}, "provide exactly one of --id or --phone"),
            ({"id": 999}, "Account id=999 not found"),
        ],
    )
    def test_export_session_errors(self, cli_env, kwargs, fragment, capsys):
        from tg_agent.cli.commands.account import _run_export_session

        with pytest.raises(typer.Exit) as excinfo:
            asyncio.run(_run_export_session(_ns(json=False, **kwargs), cli_env))
        _assert_exit(excinfo, capsys, fragment)

    def test_export_session_no_session_string(self, capsys):
        from tg_agent.cli.commands.account import _run_export_session

        db_stub = MagicMock()
        db_stub.get_account_summaries = AsyncMock(
            return_value=[SimpleNamespace(id=1, phone=PHONE)]
        )
        db_stub.repos.accounts.get_decrypted_session = AsyncMock(return_value="")
        with pytest.raises(typer.Exit) as excinfo:
            asyncio.run(_run_export_session(_ns(json=False, phone=PHONE), db_stub))
        _assert_exit(excinfo, capsys, "has no session string to export")

    @pytest.mark.parametrize(
        ("kwargs", "fragment"),
        [
            ({"phone": None, "session_string": None}, "provide --phone and a session string"),
            ({"phone": PHONE, "session_string": "garbage"}, "invalid Telegram session string"),
        ],
    )
    def test_import_errors(self, cli_env, kwargs, fragment, capsys):
        from tg_agent.cli.commands.account import _run_import

        with pytest.raises(typer.Exit) as excinfo:
            asyncio.run(_run_import(_ns(**kwargs), cli_env))
        _assert_exit(excinfo, capsys, fragment)

    def test_send_code_without_credentials(self, cli_env, capsys):
        from tg_agent.cli.commands.account import send_code_impl

        with pytest.raises(typer.Exit) as excinfo:
            asyncio.run(send_code_impl("config.yaml", phone=PHONE, api_id=0, api_hash=None))
        _assert_exit(excinfo, capsys, "API credentials not configured")

    def test_send_code_send_failure(self, cli_env, capsys):
        from tg_agent.cli.commands import account

        auth = MagicMock()
        auth.send_code = AsyncMock(side_effect=RuntimeError("tg down"))
        auth.cleanup = AsyncMock()
        with pytest.raises(typer.Exit) as excinfo, patch.object(
            account, "TelegramAuth", return_value=auth
        ):
            asyncio.run(account.send_code_impl("config.yaml", phone=PHONE, api_id=1, api_hash="h"))
        _assert_exit(excinfo, capsys, "Error sending auth code")

    def test_verify_code_without_pending_auth(self, cli_env, capsys):
        from tg_agent.cli.commands.account import verify_code_impl

        with pytest.raises(typer.Exit) as excinfo:
            asyncio.run(
                verify_code_impl("config.yaml", phone=PHONE, code="12345", api_id=0, api_hash=None)
            )
        _assert_exit(excinfo, capsys, "No pending auth")


class TestAccountInfoExitCodes:
    @staticmethod
    def _info_pool(**kw):
        pool = MagicMock()
        pool.clients = kw.get("clients", {PHONE: object()})
        pool.disconnect_all = AsyncMock()
        pool.get_users_info = AsyncMock(**kw.get("users", {"return_value": []}))
        return pool

    @staticmethod
    def _run_info_impl(pool, *, phone=PHONE):
        async def fake_init_pool(_, __, phones=None):
            return MagicMock(), pool

        with patch("tg_agent.cli.runtime.init_pool", side_effect=fake_init_pool):
            asyncio.run(account.info_impl("config.yaml", phone=phone))

    def test_profile_fetch_timeout_fails_the_command(self, cli_env, capsys):
        """#2239: only the profile RPC timed out — a failed probe, not a success.

        Exit 1, the reason on stderr; the connected-account diagnostic (#537)
        stays on stdout so a script can still see what the runtime holds."""
        pool = self._info_pool(users={"side_effect": asyncio.TimeoutError()})
        with pytest.raises(typer.Exit) as excinfo:
            self._run_info_impl(pool)
        assert excinfo.value.exit_code == 1
        captured = capsys.readouterr()
        assert "Runtime connected phones" in captured.out
        assert "TimeoutError" in captured.err

    def test_profile_fetch_timeout_fails_without_a_phone_filter(self, cli_env, capsys):
        pool = self._info_pool(users={"side_effect": asyncio.TimeoutError()})
        with pytest.raises(typer.Exit) as excinfo:
            self._run_info_impl(pool, phone=None)
        assert excinfo.value.exit_code == 1
        captured = capsys.readouterr()
        assert "Runtime connected phones" in captured.out
        assert "TimeoutError" in captured.err

    def test_empty_profiles_with_connected_phones_stay_exit_zero(self, cli_env, capsys):
        """A fetch that succeeded and returned nothing is the #537 state report —
        empty-but-valid, exit 0, not a failure."""
        pool = self._info_pool(users={"return_value": []})
        self._run_info_impl(pool)
        captured = capsys.readouterr()
        assert "profiles unavailable" in captured.out
        assert "do not treat this as disconnected" in captured.out


# ---------------------------------------------------------------------------
# settings / provider / export / scheduler / filter / photo-loader
# ---------------------------------------------------------------------------


class TestSettingsExitCodes:
    @pytest.mark.parametrize(
        ("kwargs", "fragment"),
        [
            ({"min_uniqueness": 150.0}, "Invalid --min-uniqueness"),
            ({"min_sub_ratio": 0.0}, "Invalid --min-sub-ratio"),
            ({"max_cross_dupe": -1.0}, "Invalid --max-cross-dupe"),
            ({"min_cyrillic": 200.0}, "Invalid --min-cyrillic"),
        ],
    )
    def test_filter_criteria_invalid_value(self, kwargs, fragment, capsys):
        from tg_agent.cli.commands.settings import filter_criteria_impl

        with pytest.raises(typer.Exit) as excinfo:
            asyncio.run(filter_criteria_impl("config.yaml", **kwargs))
        _assert_exit(excinfo, capsys, fragment)

    def test_filter_criteria_stdout_stays_clean(self, capsys):
        """The refusal goes to stderr — stdout stays clean for results."""
        from tg_agent.cli.commands.settings import filter_criteria_impl

        with pytest.raises(typer.Exit):
            asyncio.run(filter_criteria_impl("config.yaml", min_uniqueness=150.0))
        assert capsys.readouterr().out == ""

    @pytest.mark.parametrize(
        ("key", "value", "fragment"),
        [
            # A typo read as ``false`` lifted the pause (#2050).
            ("collection_queue_paused", "ture", "Invalid value 'ture' for collection_queue_paused"),
            # A raw 0 was stored and became a pass every second (#2051).
            ("collect_interval_minutes", "0", "Invalid value '0' for collect_interval_minutes"),
            ("warm_dialogs_interval_minutes", "abc", "Invalid value 'abc' for warm_dialogs_interval_minutes"),
        ],
    )
    def test_set_refuses_a_value_the_runtime_cannot_honor(self, key, value, fragment, capsys):
        from tg_agent.cli.commands.settings import set_impl

        init_db = AsyncMock()
        with (
            patch("tg_agent.cli.commands.settings.runtime.init_db", new=init_db),
            pytest.raises(typer.Exit) as excinfo,
        ):
            asyncio.run(set_impl("config.yaml", key=key, value=value))
        _assert_exit(excinfo, capsys, fragment)
        init_db.assert_not_awaited()  # refused before the database is opened


class TestProviderExitCodes:
    def test_add_unknown_provider(self, cli_env, capsys):
        from tg_agent.cli.commands.provider import add_impl

        with pytest.raises(typer.Exit) as excinfo:
            asyncio.run(add_impl("config.yaml", name="nope", api_key="k"))
        _assert_exit(excinfo, capsys, "Unknown provider: nope")

    def test_delete_without_encryption_key(self, cli_env, capsys):
        """cli_db has no SESSION_ENCRYPTION_KEY env — provider writes are refused."""
        from tg_agent.cli.commands.provider import delete_impl

        with pytest.raises(typer.Exit) as excinfo:
            asyncio.run(delete_impl("config.yaml", name="openai"))
        _assert_exit(excinfo, capsys, "SESSION_ENCRYPTION_KEY is required to manage providers")

    def test_probe_unconfigured_provider(self, cli_env, capsys):
        from tg_agent.cli.commands.provider import probe_impl

        with pytest.raises(typer.Exit) as excinfo:
            asyncio.run(probe_impl("config.yaml", name="openai"))
        _assert_exit(excinfo, capsys, "not configured")


class TestExportExitCodes:
    def test_telegram_requires_channel_id(self, cli_env, capsys):
        from tg_agent.cli.commands.export import telegram_impl

        with pytest.raises(typer.Exit) as excinfo:
            asyncio.run(telegram_impl("config.yaml", channel_id=None))
        _assert_exit(excinfo, capsys, "--channel-id is required")

    def test_unknown_format(self, cli_env, capsys):
        from tg_agent.cli.commands.export import export_impl

        asyncio.run(
            cli_env.insert_message(
                Message(
                    channel_id=100,
                    message_id=1,
                    text="seed",
                    date=datetime(2026, 1, 1, tzinfo=timezone.utc),
                )
            )
        )
        with pytest.raises(typer.Exit) as excinfo:
            asyncio.run(export_impl("config.yaml", fmt="bogus"))
        _assert_exit(excinfo, capsys, "Unknown format: bogus")


class TestSchedulerExitCodes:
    def test_set_interval_unknown_job(self, cli_env, capsys):
        from tg_agent.cli.commands.scheduler import set_interval_impl

        with pytest.raises(typer.Exit) as excinfo:
            asyncio.run(set_interval_impl("config.yaml", job_id="bogus", minutes=30))
        _assert_exit(excinfo, capsys, "Unknown job_id 'bogus'")

    def test_set_interval_missing_search_query(self, cli_env, capsys):
        from tg_agent.cli.commands.scheduler import set_interval_impl

        with pytest.raises(typer.Exit) as excinfo:
            asyncio.run(set_interval_impl("config.yaml", job_id="sq_999", minutes=30))
        _assert_exit(excinfo, capsys, "Search query 999 not found")


class TestFilterExitCodes:
    @pytest.mark.parametrize(
        ("kwargs", "fragment"),
        [
            ({"pk": 1, "set_flag": None, "unset_flag": None}, "exactly one action"),
            ({"pk": 1, "set_flag": "bogus", "unset_flag": None}, "Unknown operator flag"),
        ],
    )
    def test_flag_usage_errors(self, kwargs, fragment, capsys):
        from tg_agent.cli.commands.filter import flag_impl

        with pytest.raises(typer.Exit) as excinfo:
            asyncio.run(flag_impl("config.yaml", **kwargs))
        _assert_exit(excinfo, capsys, fragment)


class TestPhotoLoaderExitCodes:
    def test_auto_toggle_missing_job(self, capsys):
        from tg_agent.cli.commands import photo_loader

        async def fake_run(config_path, body):
            services = SimpleNamespace(
                auto=SimpleNamespace(get_job=AsyncMock(return_value=None))
            )
            await body(services)

        with pytest.raises(typer.Exit) as excinfo, patch.object(
            photo_loader, "_run_with_services", new=fake_run
        ):
            asyncio.run(photo_loader.auto_toggle_impl("config.yaml", job_id=5))
        _assert_exit(excinfo, capsys, "Auto job #5 not found")

    def test_send_partial_failure_names_what_went_out_and_exits_1(self, capsys):
        """#1943: some files live, some failed — the report says which, and exits 1."""
        from tg_agent.cli.commands import photo_loader

        item = SimpleNamespace(
            id=157,
            status="completed",
            error="partial send failure: [Errno 13] Permission denied: 'b.png'",
            telegram_message_ids=[635],
            file_paths=["a.png", "b.png"],
        )

        async def fake_run(config_path, body, **kwargs):
            services = SimpleNamespace(
                pool=None, tasks=SimpleNamespace(send_now=AsyncMock(return_value=item))
            )
            await body(services)

        with pytest.raises(typer.Exit) as excinfo, patch.object(
            photo_loader, "_run_with_services", new=fake_run
        ):
            asyncio.run(
                photo_loader.send_impl("config.yaml", phone="+1", target="100", files=["a.png", "b.png"])
            )
        assert excinfo.value.exit_code == 1
        captured = capsys.readouterr()
        assert "1 of 2 file(s) published, message ids [635]" in captured.err
        assert "Permission denied" in captured.err
        assert captured.out == ""

    def test_send_clean_item_keeps_the_success_line(self, capsys):
        from tg_agent.cli.commands import photo_loader

        item = SimpleNamespace(id=7, status="completed", error=None)

        async def fake_run(config_path, body, **kwargs):
            services = SimpleNamespace(
                pool=None, tasks=SimpleNamespace(send_now=AsyncMock(return_value=item))
            )
            await body(services)

        with patch.object(photo_loader, "_run_with_services", new=fake_run):
            asyncio.run(photo_loader.send_impl("config.yaml", phone="+1", target="100", files=["a.png"]))
        assert "Sent photo item #7 status=completed" in capsys.readouterr().out

    def test_items_listing_shows_the_stored_error(self, capsys):
        """#1943: the reason of a partial send is the part a reader needs."""
        from tg_agent.cli.commands import photo_loader

        items = [
            SimpleNamespace(
                id=157, batch_id=124, phone="+1", target_dialog_id=100, status="completed",
                error="partial send failure: boom",
            ),
            SimpleNamespace(
                id=158, batch_id=124, phone="+1", target_dialog_id=100, status="cancelled", error=None
            ),
        ]

        async def fake_run(config_path, body):
            services = SimpleNamespace(tasks=SimpleNamespace(list_items=AsyncMock(return_value=items)))
            await body(services)

        with patch.object(photo_loader, "_run_with_services", new=fake_run):
            asyncio.run(photo_loader.items_impl("config.yaml"))
        partial, clean, *rest = capsys.readouterr().out.splitlines()
        assert partial == "#157 batch=124 phone=+1 target=100 status=completed error=partial send failure: boom"
        assert clean == "#158 batch=124 phone=+1 target=100 status=cancelled"
        assert rest == []


# ---------------------------------------------------------------------------
# exit-code wave 4 (#1965): misses and refusals that still answered on
# stdout — or in the log — with exit 0
# ---------------------------------------------------------------------------


def _channel_service_cls(dialogs_info=()):
    """A ChannelService stand-in whose dialog list is awaitable."""
    svc = MagicMock()
    svc.get_my_dialogs = AsyncMock(return_value=list(dialogs_info))
    return lambda *_args: svc


_LEAVE_DELETE = [("_dialogs_leave", "leave_dialogs"), ("_dialogs_delete", "delete_dialogs")]

# (handler, service method, the table's verb, the summary line) of #2337's outcome tests.
_LEAVE_DELETE_OUTCOME_CASES = [
    ("_dialogs_leave", "leave_dialogs", "left", "Done: 1 left, 0 failed."),
    ("_dialogs_delete", "delete_dialogs", "deleted", "Done: 1 deleted, 0 failed."),
]


class TestExitCodesWave4:
    # -- photo-loader: a missing batch / job is not a success -----------------

    @pytest.mark.parametrize(
        ("impl", "fragment"),
        [
            ("publish_impl", "Photo batch #5 not found"),
            ("auto_update_impl", "Auto job #5 not found"),
            ("auto_delete_impl", "Auto job #5 not found"),
        ],
    )
    def test_photo_loader_names_a_missing_target(self, impl, fragment, capsys):
        from tg_agent.cli.commands import photo_loader

        write = AsyncMock()
        services = SimpleNamespace(
            bundle=SimpleNamespace(get_batch=AsyncMock(return_value=None)),
            tasks=SimpleNamespace(publish_batch=write),
            auto=SimpleNamespace(
                get_job=AsyncMock(return_value=None), update_job=write, delete_job=write
            ),
        )

        async def fake_run(config_path, body):
            await body(services)

        kwargs = {"batch_id": 5} if impl == "publish_impl" else {"job_id": 5}
        with pytest.raises(typer.Exit) as excinfo, patch.object(
            photo_loader, "_run_with_services", new=fake_run
        ):
            asyncio.run(getattr(photo_loader, impl)("config.yaml", **kwargs))
        write.assert_not_awaited()
        _assert_exit_clean(excinfo, capsys, fragment)

    # -- scheduler: an unknown job id is refused, not toggled -----------------

    def test_job_toggle_unknown_job_writes_nothing(self, cli_env, capsys):
        """Any id used to be accepted: a junk setting was written and success printed."""
        from tg_agent.cli.commands.scheduler import job_toggle_impl

        record = AsyncMock()
        cli_env.repos.settings.record_setting_decision = record
        with pytest.raises(typer.Exit) as excinfo:
            asyncio.run(job_toggle_impl("config.yaml", job_id="nope"))
        _assert_exit_clean(excinfo, capsys, "Unknown job_id 'nope'")
        record.assert_not_awaited()

    def test_job_toggle_knows_a_record_job_only_when_the_record_exists(self, cli_env, capsys):
        """`content_generate_<id>` / `sq_<id>` name a job only for a record that is there."""
        from tg_agent.cli.commands.scheduler import job_toggle_impl

        pipeline_id = asyncio.run(_seed_pipeline(cli_env))
        asyncio.run(job_toggle_impl("config.yaml", job_id=f"pipeline_run_{pipeline_id}"))
        assert f"Job 'content_generate_{pipeline_id}' disabled." in capsys.readouterr().out

        if cli_env._connection.db is None:  # the command above closed its db
            asyncio.run(cli_env.initialize())
        sq_id = asyncio.run(
            SearchQueryService(SearchQueryBundle.from_database(cli_env)).add("джомтьен*")
        )
        asyncio.run(job_toggle_impl("config.yaml", job_id=f"sq_{sq_id}"))
        assert f"Job 'sq_{sq_id}' disabled." in capsys.readouterr().out

    @pytest.mark.parametrize(
        "job_id", ["content_generate_999", "sq_999", "sq_abc", "content_generate_x", "photo_due_"]
    )
    def test_job_toggle_refuses_an_id_without_a_record(self, job_id, cli_env, capsys):
        from tg_agent.cli.commands.scheduler import job_toggle_impl

        if cli_env._connection.db is None:  # a parametrized case before this one closed it
            asyncio.run(cli_env.initialize())
        with pytest.raises(typer.Exit) as excinfo:
            asyncio.run(job_toggle_impl("config.yaml", job_id=job_id))
        _assert_exit_clean(excinfo, capsys, f"Unknown job_id '{job_id}'")

        # -- dialogs: a destructive request is checked whole before it runs ------

    @pytest.mark.parametrize(("handler_name", "method"), _LEAVE_DELETE)
    def test_leave_delete_refuse_the_whole_request_on_an_invalid_id(
        self, handler_name, method, capsys
    ):
        """A typo in one id must not leave the request half-executed."""
        from tg_agent.cli.commands import dialogs

        svc = MagicMock()
        action = AsyncMock()
        setattr(svc, method, action)
        args = _dlg_args(dialog_ids=["100", "abc"], yes=True)
        with pytest.raises(typer.Exit) as excinfo, patch.object(
            dialogs, "TelegramActionService", return_value=svc
        ):
            asyncio.run(
                getattr(dialogs, handler_name)(
                    args, MagicMock(), _dlg_pool(), channel_service_cls=_channel_service_cls()
                )
            )
        action.assert_not_awaited()
        _assert_exit_clean(excinfo, capsys, "Invalid dialog ID: 'abc'")

    @pytest.mark.parametrize(("handler_name", "method"), _LEAVE_DELETE)
    def test_leave_delete_without_a_valid_id_exit_1(self, handler_name, method, capsys):
        """A token that is not an id is named; an empty list is named as such."""
        from tg_agent.cli.commands import dialogs

        svc = MagicMock()
        action = AsyncMock()
        setattr(svc, method, action)
        args = _dlg_args(dialog_ids=[","], yes=True)
        with pytest.raises(typer.Exit) as excinfo, patch.object(
            dialogs, "TelegramActionService", return_value=svc
        ):
            asyncio.run(
                getattr(dialogs, handler_name)(
                    args, MagicMock(), _dlg_pool(), channel_service_cls=_channel_service_cls()
                )
            )
        action.assert_not_awaited()
        _assert_exit_clean(excinfo, capsys, "No valid dialog IDs provided.")

    @pytest.mark.parametrize(
        ("handler_name", "done"),
        [
            ("_dialogs_leave", "Done: 1 left, 1 failed."),
            ("_dialogs_delete", "Done: 1 deleted, 1 failed."),
        ],
    )
    def test_leave_delete_name_the_failed_dialogs(self, handler_name, done, capsys):
        """The table stays on stdout; the dialogs that failed go to stderr."""
        from tg_agent.cli.commands import dialogs

        svc = MagicMock()
        result = SimpleNamespace(
            results={100: True, 200: False},
            outcomes={100: DialogRemoval(True, "done"), 200: DialogRemoval(False, "failed", "boom")},
            success_count=1,
            failed_count=1,
        )
        svc.leave_dialogs = AsyncMock(return_value=result)
        svc.delete_dialogs = AsyncMock(return_value=result)
        args = _dlg_args(dialog_ids=["100,200"], yes=True)
        with pytest.raises(typer.Exit) as excinfo, patch.object(
            dialogs, "TelegramActionService", return_value=svc
        ):
            asyncio.run(
                getattr(dialogs, handler_name)(
                    args, MagicMock(), _dlg_pool(), channel_service_cls=_channel_service_cls()
                )
            )
        assert excinfo.value.exit_code == 1
        captured = capsys.readouterr()
        assert done in captured.out
        assert "200" in captured.err
        assert "100" not in captured.err

    @pytest.mark.parametrize(("handler_name", "method", "verb", "done"), _LEAVE_DELETE_OUTCOME_CASES)
    def test_leave_delete_deferred_by_the_local_gate_prints_the_deadline(
        self, handler_name, method, verb, done, capsys
    ):
        """#2337: a removal the local gate refused is a deferral with its deadline
        on the result line — not `failed` — and the command exits 1 with the id
        and the reason on stderr."""
        from tg_agent.cli.commands import dialogs

        deferred = DialogRemoval(False, "deferred_by_gate", "deferred by gate: channel_lifecycle, retry in 91 s")
        svc = MagicMock()
        result = SimpleNamespace(
            results={100: True, 200: False},
            outcomes={100: DialogRemoval(True, "done"), 200: deferred},
            success_count=1,
            failed_count=0,
        )
        setattr(svc, method, AsyncMock(return_value=result))
        args = _dlg_args(dialog_ids=["100,200"], yes=True)
        with pytest.raises(typer.Exit) as excinfo, patch.object(
            dialogs, "TelegramActionService", return_value=svc
        ):
            asyncio.run(
                getattr(dialogs, handler_name)(
                    args, MagicMock(), _dlg_pool(), channel_service_cls=_channel_service_cls()
                )
            )
        assert excinfo.value.exit_code == 1
        captured = capsys.readouterr()
        deferred_line = "deferred by gate: channel_lifecycle, retry in 91 s"
        assert f"  200: {deferred_line}" in captured.out
        assert done in captured.out
        assert "200: failed" not in captured.out
        assert captured.err.strip() == f"1 of 2 dialog(s) not {verb}: 200 ({deferred_line})"

    @pytest.mark.parametrize(("handler_name", "method", "verb"), [case[:3] for case in _LEAVE_DELETE_OUTCOME_CASES])
    def test_leave_delete_a_chat_the_account_is_not_in_is_exit_0(self, handler_name, method, verb, capsys):
        """#2337: a chat already left and an id that names nothing are misses, not
        failures: their own line, exit 0, nothing on stderr."""
        from tg_agent.cli.commands import dialogs

        svc = MagicMock()
        result = SimpleNamespace(
            results={100: False, 200: False},
            outcomes={
                100: DialogRemoval(False, "not_a_member", "already not a member"),
                200: DialogRemoval(False, "not_found", "not found"),
            },
            success_count=0,
            failed_count=0,
        )
        setattr(svc, method, AsyncMock(return_value=result))
        args = _dlg_args(dialog_ids=["100,200"], yes=True)
        with patch.object(dialogs, "TelegramActionService", return_value=svc):
            asyncio.run(
                getattr(dialogs, handler_name)(
                    args, MagicMock(), _dlg_pool(), channel_service_cls=_channel_service_cls()
                )
            )
        captured = capsys.readouterr()
        lines = captured.out.splitlines()
        assert "  100: already not a member" in lines
        assert "  200: not found" in lines
        assert f"Done: 0 {verb}, 0 failed." in lines
        assert not [line for line in lines if line.strip().endswith(": failed")]
        assert captured.err == ""

    @pytest.mark.parametrize(("handler_name", "method", "verb", "done"), _LEAVE_DELETE_OUTCOME_CASES)
    def test_leave_delete_name_each_undone_dialog_with_its_reason(
        self, handler_name, method, verb, done, capsys
    ):
        """#2337: stderr lists every dialog the command did not finish, each with
        its own word — an own channel, a deferral, a refusal and a failure in one
        run — and the summary counts the failures alone."""
        from tg_agent.cli.commands import dialogs

        svc = MagicMock()
        result = SimpleNamespace(
            results={100: False, 200: False, 300: False, 400: True},
            outcomes={
                100: DialogRemoval(False, "own_channel", OWN_CHANNEL_REASON),
                200: DialogRemoval(False, "deferred_by_gate", "deferred by gate: channel_lifecycle, retry in 91 s"),
                300: DialogRemoval(False, "refused", "Chat admin required"),
                400: DialogRemoval(True, "done"),
            },
            success_count=1,
            failed_count=1,
        )
        setattr(svc, method, AsyncMock(return_value=result))
        args = _dlg_args(dialog_ids=["100,200,300,400"], yes=True)
        with pytest.raises(typer.Exit) as excinfo, patch.object(
            dialogs, "TelegramActionService", return_value=svc
        ):
            asyncio.run(
                getattr(dialogs, handler_name)(
                    args, MagicMock(), _dlg_pool(), channel_service_cls=_channel_service_cls()
                )
            )
        assert excinfo.value.exit_code == 1
        captured = capsys.readouterr()
        assert f"  100: not {verb}: {OWN_CHANNEL_REASON}" in captured.out
        assert "  300: refused: Chat admin required" in captured.out
        # One refusal is the one failure; the own channel and the deferral are not counted as failures.
        assert f"Done: 1 {verb}, 1 failed." in captured.out
        err = captured.err.strip()
        assert err == (
            f"3 of 4 dialog(s) not {verb}: "
            f"100 (not {verb}: {OWN_CHANNEL_REASON}), "
            "200 (deferred by gate: channel_lifecycle, retry in 91 s), "
            "300 (refused: Chat admin required)"
        )

    @pytest.mark.parametrize(
        ("message_ids", "fragment"),
        [([","], "No valid message IDs provided."), (["9,abc"], "Invalid message ID: 'abc'")],
    )
    def test_delete_message_refuses_invalid_ids_before_any_request(
        self, message_ids, fragment, capsys
    ):
        from tg_agent.cli.commands import dialogs

        svc = MagicMock()
        with pytest.raises(typer.Exit) as excinfo, patch.object(
            dialogs, "TelegramActionService", return_value=svc
        ):
            asyncio.run(
                dialogs._dialogs_delete_message(
                    _dlg_args(chat_id="me", message_ids=message_ids, yes=True), MagicMock(), _dlg_pool()
                )
            )
        svc.delete_messages.assert_not_called()
        _assert_exit_clean(excinfo, capsys, fragment)

    # -- dm drafts and stop: the reason leaves stdout -------------------------

    @pytest.mark.parametrize(
        ("impl", "kwargs", "fragment"),
        [
            (
                "create_impl",
                {"incoming_dm_id": 7, "text": "hi", "phone": None, "chat_id": None},
                "укажите --phone и --chat-id",
            ),
            ("decide_impl", {"draft_id": 7, "decision": "approved"}, "не найден"),
            ("send_impl", {"draft_id": 7}, "не найден"),
        ],
    )
    def test_dm_drafts_refusal_goes_to_stderr(self, impl, kwargs, fragment, cli_env, capsys):
        from tg_agent.cli.commands import dm

        with pytest.raises(typer.Exit) as excinfo:
            asyncio.run(getattr(dm, impl)("config.yaml", **kwargs))
        _assert_exit_clean(excinfo, capsys, fragment)

    def test_stop_refusal_goes_to_stderr(self, capsys):
        from tg_agent.cli.commands import server_control

        outcome = SimpleNamespace(
            result=server_control.StopResult.UNMANAGED,
            message="PID 1 is not a managed tg-agent daemon process.",
        )
        with (
            patch.object(server_control, "pid_file_candidates", return_value=["x.pid"]),
            patch.object(server_control, "stop_server", return_value=outcome),
            pytest.raises(SystemExit) as excinfo,
        ):
            server_control._stop_managed_server("config.yaml", "stopping")
        assert excinfo.value.code == 1
        captured = capsys.readouterr()
        assert captured.out == "stopping\n"
        assert "not a managed tg-agent daemon process" in captured.err


# ---------------------------------------------------------------------------
# a missing target is a failure, not a no-op with exit 0 (#1933)
# ---------------------------------------------------------------------------


def _assert_exit_clean(excinfo, capsys, fragment: str) -> None:
    """Exit 1, the reason on stderr, nothing on stdout."""
    assert excinfo.value.exit_code == 1
    captured = capsys.readouterr()
    assert fragment in captured.err
    assert captured.out == ""


async def _drive(handler, command, db):
    """Call a pipeline handler the way the dispatcher does: real store, real service."""
    svc = PipelineService(PipelineBundle.from_database(db))
    await handler(command, db, AppConfig(), svc)


def _pipeline_driver(handler, command):
    return partial(_drive, handler, command)


class TestMissingTargetExitCodes:
    """A write or action command aimed at a target that does not exist exits 1 (#1933).

    Written red against the real store: 23 commands were run with an id absent from
    every table; 21 exited 0 and five printed a success line for a change that never
    happened. Each driver runs the real ``*_impl`` body over an empty ``cli_db``.
    """

    @pytest.mark.parametrize(
        ("fragment", "driver"),
        [
            pytest.param(
                "Search query id=999 not found",
                lambda db: search_query.get_impl("c", query_id=999),
                id="search-query get",
            ),
            pytest.param(
                "Search query id=999 not found",
                lambda db: search_query.edit_impl("c", query_id=999, query="x"),
                id="search-query edit",
            ),
            pytest.param(
                "Search query id=999 not found",
                lambda db: search_query.delete_impl("c", query_id=999),
                id="search-query delete",
            ),
            pytest.param(
                "Tag 'ghost' not found",
                lambda db: channel.tag_delete_impl(db, name="ghost"),
                id="channel tag delete",
            ),
            pytest.param(
                "Channel pk=999 not found",
                lambda db: channel.tag_set_impl(db, pk=999, tags="x"),
                id="channel tag set",
            ),
            pytest.param(
                "Channel pk=999 not found",
                lambda db: channel.tag_get_impl(db, pk=999),
                id="channel tag get",
            ),
            pytest.param(
                "Channel '999' not found",
                lambda db: channel.delete_impl("c", identifier="999"),
                id="channel delete",
            ),
            pytest.param(
                "Channel '999' not found",
                lambda db: channel.toggle_impl("c", identifier="999"),
                id="channel toggle",
            ),
            pytest.param(
                "Channel '999' not found",
                lambda db: channel.review_confirm_impl("c", identifier="999"),
                id="channel review-confirm",
            ),
            pytest.param(
                "Channel '999' not found",
                lambda db: channel.review_keep_impl("c", identifier="999"),
                id="channel review-keep",
            ),
            pytest.param(
                "Channel '999' not found",
                lambda db: channel.stats_impl(
                    "c", all_channels=False, identifier="999", max_channels=None
                ),
                id="channel stats",
            ),
            pytest.param(
                "Channel '999' not found",
                lambda db: channel._handoff_collect_to_worker(
                    db, identifier="999", full=False, wait=False
                ),
                id="channel collect",
            ),
            pytest.param(
                "Task 999 not found or already completed.",
                lambda db: scheduler.task_cancel_impl("c", task_id=999),
                id="scheduler task-cancel",
            ),
            pytest.param(
                "Command #999 not found or not pending",
                lambda db: dialogs._dialogs_queue(
                    _ns(queue_action="cancel", command_id=999, yes=True), db, None
                ),
                id="dialogs queue cancel",
            ),
            pytest.param(
                "Pipeline id=999 not found",
                _pipeline_driver(crud._pipeline_edit, pipeline_requests.PipelineEditCommand(id=999)),
                id="pipeline edit",
            ),
            pytest.param(
                "Pipeline id=999 not found",
                _pipeline_driver(crud._pipeline_toggle, pipeline_requests.PipelineToggleCommand(id=999)),
                id="pipeline toggle",
            ),
            pytest.param(
                "Pipeline id=999 not found",
                _pipeline_driver(crud._pipeline_delete, pipeline_requests.PipelineDeleteCommand(id=999)),
                id="pipeline delete",
            ),
            pytest.param(
                "Pipeline id=999 not found",
                _pipeline_driver(
                    crud._pipeline_refinement_steps, pipeline_requests.PipelineRefinementStepsCommand(id=999)
                ),
                id="pipeline refinement-steps",
            ),
            pytest.param(
                "Pipeline id=999 not found",
                _pipeline_driver(crud._pipeline_export, pipeline_requests.PipelineExportCommand(id=999)),
                id="pipeline export",
            ),
            pytest.param(
                "Ping monitor #999 not found",
                lambda db: ping.delete_impl("c", monitor_id=999),
                id="ping delete",
            ),
            pytest.param(
                "Тред #999 не найден.",
                lambda db: agent.thread_rename_impl("c", thread_id=999, title="x"),
                id="agent thread-rename",
            ),
        ],
    )
    def test_missing_target_exits_1(self, cli_env, capsys, fragment, driver):
        with pytest.raises(typer.Exit) as excinfo:
            asyncio.run(driver(cli_env))
        _assert_exit_clean(excinfo, capsys, fragment)

    def test_photo_batch_cancel_miss(self, capsys):
        async def fake_run(config_path, body):
            services = SimpleNamespace(
                tasks=SimpleNamespace(
                    cancel_item_result=AsyncMock(
                        return_value=CancelItemResult(False, "it is not scheduled or queued")
                    )
                )
            )
            await body(services)

        with pytest.raises(typer.Exit) as excinfo, patch.object(
            photo_loader, "_run_with_services", new=fake_run
        ):
            asyncio.run(photo_loader.batch_cancel_impl("config.yaml", item_id=999))
        _assert_exit_clean(excinfo, capsys, "not cancelled: it is not scheduled or queued")

    def test_search_query_add_invalid_regex_exits_1(self, cli_env, capsys):
        # A refused write is a failure, not a printed error with exit 0 (#1942).
        with pytest.raises(typer.Exit) as excinfo:
            asyncio.run(search_query.add_impl("c", query="[", is_regex=True))
        _assert_exit_clean(excinfo, capsys, "invalid regex")

    def test_search_query_add_unfinished_fts_query_exits_1(self, cli_env, capsys):
        """An FTS5 operator without its right side is refused, not saved to break
        the list (#2027); the table is read after the refusal — nothing was written."""
        with patch.object(cli_env, "close", new=AsyncMock()):
            with pytest.raises(typer.Exit) as excinfo:
                asyncio.run(search_query.add_impl("c", query="qaorchid AND", is_fts=True))
            _assert_exit_clean(excinfo, capsys, "invalid FTS5 query: fts5: syntax error")
            assert asyncio.run(cli_env.repos.search_queries.get_all()) == []

    def test_search_query_add_without_fts_flag_keeps_operator_looking_text(self, cli_env, capsys):
        """Only ``--fts`` text is FTS5 syntax: the same words as a plain query are a phrase."""
        with patch.object(cli_env, "close", new=AsyncMock()):
            asyncio.run(search_query.add_impl("c", query="qaorchid AND", is_fts=False))
            stored = asyncio.run(cli_env.repos.search_queries.get_all())
        assert [sq.query for sq in stored] == ["qaorchid AND"]
        assert "Added search query" in capsys.readouterr().out


# ---------------------------------------------------------------------------
# second wave (#1951): the handlers the first fix did not reach
# ---------------------------------------------------------------------------


def _render(call):
    """Wrap a synchronous renderer for the driver table."""

    async def _run(db):
        call()

    return _run


def _collect_driver(channel_id: int):
    async def _run(db):
        # Next to a running daemon the command only looks the channel up.
        with patch(
            "tg_agent.cli.commands.collect.worker_handoff.serve_is_running", return_value=True
        ):
            await collect.collect_impl("c", channel_id=channel_id)

    return _run


def _scratch_run(body):
    """Run ``body(db, run_id)`` with a generation run that belongs to no pipeline."""

    async def _run(db):
        run_id = await db.repos.generation_runs.create_run(None, "prompt")
        await body(db, run_id)

    return _run


# A pipeline holding ``source_0``, ``llm_generate_0`` and ``publish_0`` in a row.
DAG_GRAPH = {
    "nodes": [
        {"id": "source_0", "type": "source", "name": "source", "config": {}},
        {"id": "llm_generate_0", "type": "llm_generate", "name": "llm_generate", "config": {"prompt_template": "x"}},
        {"id": "publish_0", "type": "publish", "name": "publish", "config": {}},
    ],
    "edges": [
        {"from": "source_0", "to": "llm_generate_0"},
        {"from": "llm_generate_0", "to": "publish_0"},
    ],
}


async def _seed_pipeline(db, pipeline_json: dict | None = None) -> int:
    """A pipeline with no sources and no targets — ``import_json`` skips their validation."""
    svc = PipelineService(PipelineBundle.from_database(db))
    return await svc.import_json(
        {"name": "P", "prompt_template": "x", "source_ids": [], "target_refs": [], "pipeline_json": pipeline_json or {}}
    )


class TestMissingTargetExitCodesWave2:
    """A missing target exits 1 in the handlers the first fix did not reach (#1951).

    Written red against the real store: 36 commands ran with an id absent from
    every table; 34 printed the miss on stdout and 33 of them exited 0. Each
    driver runs the real handler body over an empty ``cli_db``.
    """

    @pytest.mark.parametrize(
        ("fragment", "driver"),
        [
            pytest.param(
                "Pipeline id=999 not found",
                _pipeline_driver(graph._pipeline_filter, pipeline_requests.PipelineFilterSetCommand(id=999)),
                id="pipeline filter set",
            ),
            pytest.param(
                "Pipeline id=999 not found",
                _pipeline_driver(graph._pipeline_filter, pipeline_requests.PipelineFilterShowCommand(id=999)),
                id="pipeline filter show",
            ),
            pytest.param(
                "Pipeline id=999 not found",
                _pipeline_driver(graph._pipeline_filter, pipeline_requests.PipelineFilterClearCommand(id=999)),
                id="pipeline filter clear",
            ),
            pytest.param(
                "Pipeline id=999 not found",
                _pipeline_driver(
                    graph._pipeline_node,
                    pipeline_requests.PipelineNodeRemoveCommand(pipeline_id=999, node_id="n1"),
                ),
                id="pipeline node remove",
            ),
            pytest.param(
                "Pipeline id=999 not found",
                _pipeline_driver(
                    graph._pipeline_node,
                    pipeline_requests.PipelineNodeReplaceCommand(pipeline_id=999, node_id="n1", node_spec="source"),
                ),
                id="pipeline node replace",
            ),
            pytest.param(
                "Pipeline id=999 not found",
                _pipeline_driver(
                    graph._pipeline_node, pipeline_requests.PipelineNodeAddCommand(pipeline_id=999, node_spec="source")
                ),
                id="pipeline node add",
            ),
            pytest.param(
                "Pipeline id=999 not found",
                _pipeline_driver(
                    graph._pipeline_edge,
                    pipeline_requests.PipelineEdgeAddCommand(pipeline_id=999, from_node="a", to_node="b"),
                ),
                id="pipeline edge add",
            ),
            pytest.param(
                "Pipeline id=999 not found",
                _pipeline_driver(
                    graph._pipeline_edge,
                    pipeline_requests.PipelineEdgeRemoveCommand(pipeline_id=999, from_node="a", to_node="b"),
                ),
                id="pipeline edge remove",
            ),
            pytest.param(
                "Pipeline id=999 not found",
                _pipeline_driver(graph._pipeline_graph, pipeline_requests.PipelineGraphCommand(id=999)),
                id="pipeline graph",
            ),
            pytest.param(
                "Pipeline id=999 not found",
                _pipeline_driver(moderation._pipeline_queue, pipeline_requests.PipelineQueueCommand(id=999)),
                id="pipeline queue",
            ),
            pytest.param(
                "Run id=999 not found",
                _pipeline_driver(moderation._pipeline_approve, pipeline_requests.PipelineApproveCommand(run_id=999)),
                id="pipeline approve",
            ),
            pytest.param(
                "Run id=999 not found",
                _pipeline_driver(moderation._pipeline_reject, pipeline_requests.PipelineRejectCommand(run_id=999)),
                id="pipeline reject",
            ),
            pytest.param(
                "Run id=999 not found",
                _pipeline_driver(
                    moderation._pipeline_resolve_unconfirmed,
                    pipeline_requests.PipelineResolveUnconfirmedCommand(run_id=999, target="t"),
                ),
                id="pipeline resolve-unconfirmed",
            ),
            pytest.param(
                "Run id=999 not found",
                _pipeline_driver(moderation._pipeline_publish, pipeline_requests.PipelinePublishCommand(run_id=999)),
                id="pipeline publish",
            ),
            pytest.param(
                "Pipeline id=999 not found",
                _pipeline_driver(generation._pipeline_run, pipeline_requests.PipelineRunCommand(id=999)),
                id="pipeline run",
            ),
            pytest.param(
                "Pipeline id=999 not found",
                _pipeline_driver(generation._pipeline_generate, pipeline_requests.PipelineGenerateCommand(id=999)),
                id="pipeline generate",
            ),
            pytest.param(
                "Pipeline id=999 not found",
                _pipeline_driver(
                    generation._pipeline_generate_stream,
                    pipeline_requests.PipelineGenerateStreamCommand(id=999),
                ),
                id="pipeline generate-stream",
            ),
            pytest.param(
                "Pipeline id=999 not found",
                _pipeline_driver(generation._pipeline_runs, pipeline_requests.PipelineRunsCommand(id=999)),
                id="pipeline runs",
            ),
            pytest.param(
                "Run id=999 not found",
                _pipeline_driver(generation._pipeline_variants, pipeline_requests.PipelineVariantsCommand(run_id=999)),
                id="pipeline variants",
            ),
            pytest.param(
                "999 not found",
                _pipeline_driver(
                    generation._pipeline_select_variant,
                    pipeline_requests.PipelineSelectVariantCommand(run_id=999, index=0),
                ),
                id="pipeline select-variant",
            ),
            pytest.param(
                # Never looked the run up: the service answered variant 0 for a missing one.
                "Run id=999 not found",
                _pipeline_driver(
                    generation._pipeline_auto_select, pipeline_requests.PipelineAutoSelectCommand(run_id=999)
                ),
                id="pipeline auto-select",
            ),
            pytest.param(
                "Pipeline id=999 not found",
                _render(
                    lambda: responses.render_pipeline_show(pipeline_requests.PipelineShowCommand(id=999), None)
                ),
                id="pipeline show",
            ),
            pytest.param(
                "Run id=999 not found",
                _render(
                    lambda: responses.render_pipeline_run_show(
                        pipeline_requests.PipelineRunShowCommand(run_id=999), None
                    )
                ),
                id="pipeline run-show",
            ),
            pytest.param(
                "Run id=999 not found",
                _pipeline_driver(
                    moderation._pipeline_moderation_view,
                    pipeline_requests.PipelineModerationViewCommand(run_id=999),
                ),
                id="pipeline moderation-view",
            ),
            pytest.param(
                "Channel pk=999 not found",
                lambda db: filter_commands.toggle_impl("c", pk=999),
                id="filter toggle",
            ),
            pytest.param(
                "Channel pk=999 not found",
                lambda db: filter_commands.flag_impl("c", pk=999, set_flag="manual"),
                id="filter flag",
            ),
            pytest.param("Channel 999 not found in DB", _collect_driver(999), id="collect --channel-id"),
            pytest.param(
                "Account id=999 not found",
                lambda db: account.toggle_impl("c", account_id=999),
                id="account toggle",
            ),
            pytest.param(
                "Account id=999 not found",
                lambda db: account.delete_impl("c", account_id=999),
                id="account delete",
            ),
            pytest.param(
                f"Account {PHONE} not found",
                lambda db: account.flood_clear_impl("c", phone=PHONE),
                id="account flood-clear",
            ),
            pytest.param(
                "Ping monitor #999 not found",
                lambda db: ping.update_impl(
                    "c", monitor_id=999, text=None, days=None, active=False, inactive=True
                ),
                id="ping update",
            ),
            pytest.param(
                "Channel 999 not found",
                lambda db: analytics.channel_impl("c", channel_id=999, days=7),
                id="analytics channel",
            ),
            pytest.param(
                "Message id=999 not found",
                lambda db: translate.message_impl("c", message_id=999),
                id="translate message",
            ),
            pytest.param(
                "Search query id=999 not found",
                lambda db: search_query.stats_impl("c", query_id=999),
                id="search-query stats",
            ),
        ],
    )
    def test_missing_target_exits_1(self, cli_env, capsys, fragment, driver):
        with pytest.raises(typer.Exit) as excinfo:
            asyncio.run(driver(cli_env))
        _assert_exit_clean(excinfo, capsys, fragment)

    @pytest.mark.parametrize(
        ("username", "header"),
        [("example_channel", "Channel: example_channel"), (None, "Channel: 2900000104")],
        ids=["username", "bare id"],
    )
    def test_a_channel_without_a_title_is_reported_not_missed(self, cli_env, capsys, username, header):
        """The report follows the row, not its title (#2041).

        A collected channel may carry no title — ``title=NULL`` is a valid state of
        the model — while its posts are in the store. The same channel was refused
        with "Channel … not found", indistinguishable from an id the store never saw.
        """
        from tg_agent.models import Channel

        asyncio.run(cli_env.add_channel(Channel(channel_id=2900000104, title=None, username=username)))
        asyncio.run(
            cli_env.insert_message(
                Message(channel_id=2900000104, message_id=1, text="post", date=datetime.now(timezone.utc))
            )
        )

        asyncio.run(analytics.channel_impl("c", channel_id=2900000104, days=30))

        out = capsys.readouterr().out
        assert header in out
        assert "Username: " + (username or "-") in out
        assert "Posts total: 1" in out


class TestRefusedArgumentExitCodesWave2:
    """A refused argument is a failure too — never `Error:` on stdout with exit 0 (#1951)."""

    def test_pipeline_node_add_invalid_spec(self, cli_env, capsys):
        driver = _pipeline_driver(
            graph._pipeline_node, pipeline_requests.PipelineNodeAddCommand(pipeline_id=999, node_spec="n1")
        )
        with pytest.raises(typer.Exit) as excinfo:
            asyncio.run(driver(cli_env))
        _assert_exit_clean(excinfo, capsys, "Invalid node spec")

    @pytest.mark.parametrize(
        ("kwargs", "fragment"),
        [
            (dict(name="x"), "--prompt-template is required"),
            (dict(name="x", prompt_template="p"), "--source is required"),
            (dict(name="x", prompt_template="p", source=[1]), "--target is required"),
            (dict(name="", prompt_template="p", source=[1], target=["phone|1"]), "не может быть пустым"),
        ],
    )
    def test_pipeline_add(self, cli_env, capsys, kwargs, fragment):
        driver = _pipeline_driver(crud._pipeline_add, pipeline_requests.PipelineAddCommand(**kwargs))
        with pytest.raises(typer.Exit) as excinfo:
            asyncio.run(driver(cli_env))
        _assert_exit_clean(excinfo, capsys, fragment)

    def test_pipeline_ai_edit_failure(self, cli_env, capsys):
        driver = _pipeline_driver(
            crud._pipeline_ai_edit, pipeline_requests.PipelineAiEditCommand(id=999, instruction="x")
        )
        with pytest.raises(typer.Exit) as excinfo:
            asyncio.run(driver(cli_env))
        _assert_exit_clean(excinfo, capsys, "не найден")

    def test_search_query_edit_invalid_regex(self, cli_env, capsys):
        async def _seed(db):
            return await SearchQueryService(SearchQueryBundle.from_database(db)).add("джомтьен*")

        query_id = asyncio.run(_seed(cli_env))
        with pytest.raises(typer.Exit) as excinfo:
            asyncio.run(search_query.edit_impl("c", query_id=query_id, query="[", is_regex=True))
        _assert_exit_clean(excinfo, capsys, "invalid regex")

    def test_search_query_edit_unfinished_fts_query(self, cli_env, capsys):
        """Editing a query to text FTS5 cannot parse is refused; the old text stays (#2027)."""
        async def _seed(db):
            return await SearchQueryService(SearchQueryBundle.from_database(db)).add(
                "qaorchid AND qairis", is_fts=True
            )

        query_id = asyncio.run(_seed(cli_env))
        with patch.object(cli_env, "close", new=AsyncMock()):
            with pytest.raises(typer.Exit) as excinfo:
                asyncio.run(
                    search_query.edit_impl("c", query_id=query_id, query="qaorchid AND", is_fts=True)
                )
            _assert_exit_clean(excinfo, capsys, "invalid FTS5 query")
            kept = asyncio.run(cli_env.repos.search_queries.get_by_id(query_id))
        assert kept.query == "qaorchid AND qairis"

    def test_ping_create_requires_a_target(self, cli_env, capsys):
        with pytest.raises(typer.Exit) as excinfo:
            asyncio.run(
                ping.create_impl(
                    "c", phone=PHONE, dialog_id=None, username=None, text="x", days=3, title=None
                )
            )
        _assert_exit_clean(excinfo, capsys, "--dialog-id or --username is required")

    def test_dialogs_react_requires_an_emoji(self, capsys):
        pool = MagicMock()
        pool._get_account_for_phone = AsyncMock(return_value=None)
        with patch.object(dialogs, "_resolve_phone", new=AsyncMock(return_value=PHONE)):
            with pytest.raises(typer.Exit) as excinfo:
                asyncio.run(dialogs._dialogs_react(_ns(clear=False, emoji=None), None, pool))
        _assert_exit_clean(excinfo, capsys, "emoji is required")

    def test_resolve_unconfirmed_names_an_untouched_target(self, cli_env, capsys):
        async def body(db, run_id):
            command = pipeline_requests.PipelineResolveUnconfirmedCommand(run_id=run_id, target="t")
            await _drive(moderation._pipeline_resolve_unconfirmed, command, db)

        with pytest.raises(typer.Exit) as excinfo:
            asyncio.run(_scratch_run(body)(cli_env))
        _assert_exit_clean(excinfo, capsys, "is not unconfirmed")

    def test_publish_names_a_run_without_pipeline(self, cli_env, capsys):
        async def body(db, run_id):
            await _drive(
                moderation._pipeline_publish,
                pipeline_requests.PipelinePublishCommand(run_id=run_id),
                db,
            )

        with pytest.raises(typer.Exit) as excinfo:
            asyncio.run(_scratch_run(body)(cli_env))
        _assert_exit_clean(excinfo, capsys, "has no pipeline")

    def test_publish_names_a_failed_target_and_closes_the_pool(self, cli_env, capsys):
        """A publish that failed is not a success line — and its pool is closed on the way out."""
        from tg_agent.services.publish_service import PublishResult

        pool = SimpleNamespace(clients={PHONE: object()}, disconnect_all=AsyncMock())
        publish_run = AsyncMock(return_value=[PublishResult(success=False, error="chat not found")])
        services: Any = SimpleNamespace(publish_service=lambda _db, _pool: SimpleNamespace(publish_run=publish_run))

        async def body(db):
            svc = PipelineService(PipelineBundle.from_database(db))
            pipeline_id = await _seed_pipeline(db)
            run_id = await db.repos.generation_runs.create_run(pipeline_id, "prompt")
            with patch(
                "tg_agent.cli.pipeline.moderation.runtime.init_pool",
                new=AsyncMock(return_value=(AppConfig(), pool)),
            ):
                await moderation._pipeline_publish(
                    pipeline_requests.PipelinePublishCommand(run_id=run_id),
                    db,
                    AppConfig(),
                    svc,
                    services=services,
                )

        with pytest.raises(typer.Exit) as excinfo:
            asyncio.run(body(cli_env))
        captured = capsys.readouterr()
        assert excinfo.value.exit_code == 1
        assert captured.out == ""
        assert "Failed to publish run id=" in captured.err
        assert "chat not found" in captured.err
        pool.disconnect_all.assert_awaited_once()

    @pytest.mark.parametrize(
        ("kwargs", "fragment"),
        [
            (dict(name="x", node_specs=["source"], edge=["bad"]), "Invalid edge format"),
            (dict(name="x", node_specs=["source"], node_configs=["source_0=["]), "Invalid JSON in --node-config"),
        ],
    )
    def test_pipeline_add_graph_validation(self, cli_env, capsys, kwargs, fragment):
        driver = _pipeline_driver(crud._pipeline_add, pipeline_requests.PipelineAddCommand(**kwargs))
        with pytest.raises(typer.Exit) as excinfo:
            asyncio.run(driver(cli_env))
        _assert_exit_clean(excinfo, capsys, fragment)

    @pytest.mark.parametrize(
        ("steps_json", "fragment"),
        [("[", "Invalid JSON:"), ('{"step": 1}', "must be a JSON array")],
    )
    def test_refinement_steps_refuse_bad_json(self, cli_env, capsys, steps_json, fragment):
        async def body(db):
            command = pipeline_requests.PipelineRefinementStepsCommand(
                id=await _seed_pipeline(db), steps_json=steps_json
            )
            await _drive(crud._pipeline_refinement_steps, command, db)

        with pytest.raises(typer.Exit) as excinfo:
            asyncio.run(body(cli_env))
        _assert_exit_clean(excinfo, capsys, fragment)

    def test_pipeline_import_names_the_validation_error(self, cli_env, capsys, tmp_path):
        bad = tmp_path / "pipeline.json"
        bad.write_text('{"name": "", "prompt_template": "x"}', encoding="utf-8")
        driver = _pipeline_driver(crud._pipeline_import, pipeline_requests.PipelineImportCommand(file=str(bad)))
        with pytest.raises(typer.Exit) as excinfo:
            asyncio.run(driver(cli_env))
        _assert_exit_clean(excinfo, capsys, "Validation error:")

    def test_pipeline_from_template_names_a_missing_template(self, cli_env, capsys):
        driver = _pipeline_driver(
            crud._pipeline_from_template,
            pipeline_requests.PipelineFromTemplateCommand(template_id=999, name="x"),
        )
        with pytest.raises(typer.Exit) as excinfo:
            asyncio.run(driver(cli_env))
        _assert_exit_clean(excinfo, capsys, "не найден")

    def test_ping_create_names_an_unresolvable_username(self, cli_env, capsys):
        # The account is checked before the lookup: an account of the project, connected (#2364).
        asyncio.run(cli_env.add_account(Account(phone=PHONE, session_string="")))
        pool = SimpleNamespace(
            clients={PHONE: object()}, resolve_any_entity=AsyncMock(return_value=None), disconnect_all=AsyncMock()
        )
        with patch(
            "tg_agent.cli.commands.ping.runtime.init_pool",
            new=AsyncMock(return_value=(AppConfig(), pool)),
        ):
            with pytest.raises(typer.Exit) as excinfo:
                asyncio.run(
                    ping.create_impl(
                        "c", phone=PHONE, dialog_id=None, username="@ghost", text="x", days=3, title=None
                    )
                )
        _assert_exit_clean(excinfo, capsys, "could not resolve")

    @pytest.mark.parametrize(
        ("handler", "command_of", "fragment"),
        [
            pytest.param(
                graph._pipeline_node,
                lambda pid: pipeline_requests.PipelineNodeAddCommand(pipeline_id=pid, node_spec="source:id=source_0"),
                "Node 'source_0' already exists in pipeline id=",
                id="node add with a taken id",
            ),
            pytest.param(
                graph._pipeline_edge,
                lambda pid: pipeline_requests.PipelineEdgeAddCommand(
                    pipeline_id=pid, from_node="source_0", to_node="ghost"
                ),
                "Node 'ghost' not found in pipeline id=",
                id="edge add with an unknown endpoint",
            ),
            pytest.param(
                graph._pipeline_node,
                lambda pid: pipeline_requests.PipelineNodeReplaceCommand(
                    pipeline_id=pid, node_id="source_0", node_spec="publish:id=publish_0"
                ),
                "Node 'publish_0' already exists in pipeline id=",
                id="node replace onto a taken id",
            ),
        ],
    )
    def test_graph_edit_names_what_was_wrong(self, cli_env, capsys, handler, command_of, fragment):
        """A refused graph edit names the real reason — a node that exists is not "not found" (#1951)."""

        async def body(db):
            await _drive(handler, command_of(await _seed_pipeline(db, DAG_GRAPH)), db)

        with pytest.raises(typer.Exit) as excinfo:
            asyncio.run(body(cli_env))
        _assert_exit_clean(excinfo, capsys, fragment)

    def test_bulk_approve_with_every_id_missing(self, cli_env, capsys):
        driver = _pipeline_driver(
            moderation._pipeline_bulk_approve, pipeline_requests.PipelineBulkApproveCommand(run_ids=[999])
        )
        with pytest.raises(typer.Exit) as excinfo:
            asyncio.run(driver(cli_env))
        captured = capsys.readouterr()
        assert excinfo.value.exit_code == 1
        assert captured.out == "Bulk approved: 0/1\n"
        assert "run id=999 not found" in captured.err


# ---------------------------------------------------------------------------
# third wave (#1955): the filter commands and the gateway account branches
# ---------------------------------------------------------------------------

_FILTER = "tg_agent.cli.commands.filter"


async def _seed_channel(db, channel_id: int) -> int:
    from tg_agent.models import Channel

    return await db.add_channel(Channel(channel_id=channel_id, title="Scratch"))


class TestFilterMissExitCodes:
    """A filter command aimed at nothing, or at less of a list than it was given, fails (#1955).

    None of these bodies is run against the real store: `purge` and `hard-delete` delete.
    """

    @pytest.mark.parametrize(
        ("pks", "bad"),
        [
            pytest.param("abc", "abc", id="abc"),
            pytest.param("12,abc", "abc", id="12,abc"),
            # A doubled sign is not a number either: `int()` refuses it (#1955 review).
            pytest.param("12,--7", "--7", id="12,--7"),
        ],
    )
    def test_a_malformed_pks_list_is_refused_as_a_whole(self, cli_env, capsys, pks, bad):
        with patch(f"{_FILTER}.ChannelAnalyzer") as analyzer:
            analyzer.return_value.reset_filters_for_pks = AsyncMock()
            with pytest.raises(typer.Exit) as excinfo:
                asyncio.run(filter_commands.reset_impl("c", pks=pks))
        # The bad token is named, and the good one next to it is not acted on either.
        _assert_exit_clean(excinfo, capsys, f"Invalid pk(s) in --pks: {bad}")
        analyzer.return_value.reset_filters_for_pks.assert_not_awaited()

    def test_an_empty_pks_list_is_refused(self, cli_env, capsys):
        with pytest.raises(typer.Exit) as excinfo:
            asyncio.run(filter_commands.reset_impl("c", pks=" , "))
        _assert_exit_clean(excinfo, capsys, "No valid PKs provided")

    @pytest.mark.parametrize(
        ("impl", "kwargs"),
        [
            pytest.param(filter_commands.reset_impl, {}, id="filter reset"),
            pytest.param(filter_commands.purge_impl, {"yes": False}, id="filter purge"),
            pytest.param(filter_commands.hard_delete_impl, {"yes": False}, id="filter hard-delete"),
        ],
    )
    def test_a_missing_pk_stops_the_command_before_anything_runs(self, cli_env, capsys, impl, kwargs):
        """The one pk the store lacks is named; the prompt, the service and the analyzer never run."""
        asyncio.run(cli_env.set_setting("agent_dev_mode_enabled", "1"))  # so `hard-delete` reaches the lookup
        kept = asyncio.run(_seed_channel(cli_env, 4242))

        with (
            patch(f"{_FILTER}.sync_prompt", side_effect=AssertionError("prompted")) as prompt,
            patch(f"{_FILTER}._build_deletion_service") as build,
            patch(f"{_FILTER}.ChannelAnalyzer") as analyzer,
        ):
            analyzer.return_value.reset_filters_for_pks = AsyncMock()
            with pytest.raises(typer.Exit) as excinfo:
                asyncio.run(impl("c", pks=f"{kept},999", **kwargs))
        _assert_exit_clean(excinfo, capsys, "Channel pk(s) not found: 999")
        prompt.assert_not_called()
        build.assert_not_called()
        analyzer.return_value.reset_filters_for_pks.assert_not_awaited()

    def test_purge_messages_names_a_missing_channel(self, cli_env, capsys):
        with patch(f"{_FILTER}.sync_prompt", side_effect=AssertionError("prompted")) as prompt:
            with pytest.raises(typer.Exit) as excinfo:
                asyncio.run(filter_commands.purge_messages_impl("c", channel_id=999, yes=False))
        _assert_exit_clean(excinfo, capsys, "Channel 999 not found")
        prompt.assert_not_called()

    def test_purge_messages_reaches_a_channel_awaiting_approval(self, cli_env, capsys):
        """A pending channel is in the store with its cached messages: it is found, not missed.

        `get_channels()` hides the pending-approval rows (#1313); the miss check reads by id.
        """
        from tg_agent.models import Channel

        asyncio.run(
            cli_env.add_channel(Channel(channel_id=4242, title="Discovered", approval_state="pending"))
        )
        asyncio.run(
            cli_env.insert_message(
                Message(channel_id=4242, message_id=1, text="cached", date=datetime.now(timezone.utc))
            )
        )

        asyncio.run(filter_commands.purge_messages_impl("c", channel_id=4242, yes=True))

        assert "Deleted 1 messages for channel Discovered (4242)." in capsys.readouterr().out

    def test_purge_messages_marked_id_reaches_the_bare_channel(self, cli_env, capsys):
        """#2358: ``--channel-id -100<bare>`` is the row stored bare — found before the
        prompt, and the messages deleted are that channel's."""
        from tg_agent.models import Channel

        asyncio.run(cli_env.add_channel(Channel(channel_id=1001900191, title="MarkedPurge")))
        asyncio.run(
            cli_env.insert_message(
                Message(channel_id=1001900191, message_id=1, text="cached", date=datetime.now(timezone.utc))
            )
        )
        with patch(f"{_FILTER}.sync_prompt", side_effect=AssertionError("--yes given")) as prompt:
            asyncio.run(filter_commands.purge_messages_impl("c", channel_id=-1001001900191, yes=True))
        prompt.assert_not_called()
        assert "Deleted 1 messages for channel MarkedPurge (1001900191)." in capsys.readouterr().out

    def test_purge_messages_marked_id_of_a_missing_channel_is_refused_before_the_prompt(
        self, cli_env, capsys
    ):
        """The refusal of an unknown id stays ahead of the prompt, in the marked spelling too."""
        with patch(f"{_FILTER}.sync_prompt", side_effect=AssertionError("prompted")) as prompt:
            with pytest.raises(typer.Exit) as excinfo:
                asyncio.run(
                    filter_commands.purge_messages_impl("c", channel_id=-1001001999999, yes=False)
                )
        _assert_exit_clean(excinfo, capsys, "Channel -1001001999999 not found")
        prompt.assert_not_called()

    def test_hard_delete_without_developer_mode_exits_1(self, cli_env, capsys):
        with pytest.raises(typer.Exit) as excinfo:
            asyncio.run(filter_commands.hard_delete_impl("c", pks=None, yes=True))
        _assert_exit_clean(excinfo, capsys, "requires developer mode")

    def test_a_failed_channel_fails_the_purge(self, cli_env, capsys):
        """The report keeps its `Errors` block on stdout; the command itself does not pass."""
        from tg_agent.services.filter_deletion_service import PurgeResult

        pk = asyncio.run(_seed_channel(cli_env, 4242))
        result = PurgeResult(purged_count=1, purged_titles=["Scratch"], errors=["pk=7: disk I/O error"])
        service = SimpleNamespace(purge_channels_by_pks=AsyncMock(return_value=result))
        with patch(f"{_FILTER}._build_deletion_service", return_value=service):
            with pytest.raises(typer.Exit) as excinfo:
                asyncio.run(filter_commands.purge_impl("c", pks=str(pk), yes=True))
        captured = capsys.readouterr()
        assert excinfo.value.exit_code == 1
        assert "Purged messages from 1 channels" in captured.out
        assert "disk I/O error" in captured.err


# ---------------------------------------------------------------------------
# a generation that did not happen is a failure (#1952)
# ---------------------------------------------------------------------------


class TestFailedGenerationExitCodes:
    """`pipeline run|generate` printed why nothing was generated — and exited 0."""

    @pytest.mark.parametrize(
        ("handler", "command_of"),
        [
            pytest.param(
                generation._pipeline_run,
                lambda pid: pipeline_requests.PipelineRunCommand(id=pid),
                id="pipeline run",
            ),
            pytest.param(
                generation._pipeline_generate,
                lambda pid: pipeline_requests.PipelineGenerateCommand(id=pid),
                id="pipeline generate",
            ),
            pytest.param(
                generation._pipeline_generate_stream,
                lambda pid: pipeline_requests.PipelineGenerateStreamCommand(id=pid),
                id="pipeline generate-stream",
            ),
        ],
    )
    def test_no_llm_provider_exits_1(self, cli_env, capsys, handler, command_of):
        """Refused before a pool is opened."""
        no_provider = AsyncMock(return_value=SimpleNamespace(has_providers=lambda: False))

        async def body(db):
            command = command_of(await _seed_pipeline(db, DAG_GRAPH))
            svc = PipelineService(PipelineBundle.from_database(db))
            with (
                patch("tg_agent.services.provider_service.build_provider_service", new=no_provider),
                patch(
                    "tg_agent.cli.pipeline.generation.runtime.init_pool",
                    new=AsyncMock(side_effect=AssertionError("pool opened")),
                ),
            ):
                await handler(command, db, AppConfig(), svc)

        with pytest.raises(typer.Exit) as excinfo:
            asyncio.run(body(cli_env))
        _assert_exit_clean(excinfo, capsys, "LLM provider is not configured")

    @pytest.mark.parametrize(
        ("handler", "command_of"),
        [
            pytest.param(
                generation._pipeline_run,
                lambda pid: pipeline_requests.PipelineRunCommand(id=pid),
                id="pipeline run",
            ),
            pytest.param(
                generation._pipeline_generate,
                lambda pid: pipeline_requests.PipelineGenerateCommand(id=pid),
                id="pipeline generate",
            ),
        ],
    )
    def test_a_failed_generation_exits_1_and_closes_the_pool(self, cli_env, capsys, handler, command_of):
        """The pool is closed on the way out: the dispatcher disconnects only a pool a handler returns."""
        pool = SimpleNamespace(disconnect_all=AsyncMock())
        failing = SimpleNamespace(generate=AsyncMock(side_effect=RuntimeError("provider is down")))
        with_provider = AsyncMock(return_value=SimpleNamespace(has_providers=lambda: True))

        async def body(db):
            command = command_of(await _seed_pipeline(db, DAG_GRAPH))
            svc = PipelineService(PipelineBundle.from_database(db))
            services = SimpleNamespace(
                search_engine=lambda _db: object(),
                generation_service=lambda *_args, **_kwargs: failing,
            )
            with (
                patch("tg_agent.services.provider_service.build_provider_service", new=with_provider),
                patch(
                    "tg_agent.cli.pipeline.generation.runtime.init_pool",
                    new=AsyncMock(return_value=(AppConfig(), pool)),
                ),
            ):
                await handler(command, db, AppConfig(), svc, services=services)

        with pytest.raises(typer.Exit) as excinfo:
            asyncio.run(body(cli_env))
        _assert_exit_clean(excinfo, capsys, "Generation failed")
        pool.disconnect_all.assert_awaited_once()

    def test_a_scope_failure_of_the_stream_exits_1_before_a_run(self, cli_env, capsys):
        """The third failure path of the stream: the `error` event is the report, no run exists."""
        reason = "Could not resolve source scope"
        with_provider = AsyncMock(
            return_value=SimpleNamespace(
                has_providers=lambda: True, resolve_provider_callable=lambda _model: AsyncMock()
            )
        )
        pid = asyncio.run(_seed_pipeline(cli_env, DAG_GRAPH))

        async def body(db):
            svc = PipelineService(PipelineBundle.from_database(db))
            services: Any = SimpleNamespace(search_engine=lambda _db: object())
            with (
                patch("tg_agent.services.provider_service.build_provider_service", new=with_provider),
                patch.object(svc, "get_retrieval_scope", new=AsyncMock(side_effect=PipelineScopeError(reason))),
            ):
                await generation._pipeline_generate_stream(
                    pipeline_requests.PipelineGenerateStreamCommand(id=pid),
                    db,
                    AppConfig(),
                    svc,
                    services=services,
                )

        with pytest.raises(typer.Exit) as excinfo:
            asyncio.run(body(cli_env))
        assert excinfo.value.exit_code == 1
        lines = capsys.readouterr().out.splitlines()
        assert json.loads(lines[-1]) == {"event": "error", "error": reason}
        assert asyncio.run(cli_env.repos.generation_runs.list_by_pipeline(pid)) == []


# ---------------------------------------------------------------------------
# fifth wave (#2370): a refusal or a not-done that printed its reason and
# exited 0
# ---------------------------------------------------------------------------


def _init_pool_patch(pool):
    """Route ``runtime.init_pool`` to *pool* for one command."""
    return patch("tg_agent.cli.runtime.init_pool", new=AsyncMock(return_value=(AppConfig(), pool)))


def _meta_pool(meta_by_id: dict[int, dict | None]) -> MagicMock:
    """A pool double with one connected client and a scripted ``fetch_channel_meta``."""
    pool = MagicMock()
    pool.clients = {PHONE: object()}
    pool.disconnect_all = AsyncMock()
    pool.fetch_channel_meta = AsyncMock(side_effect=lambda cid, *_a, **_k: meta_by_id.get(cid))
    return pool


async def _seed_legacy_pipeline(db) -> int:
    """A pipeline with no graph at all — the pre-DAG "legacy pipeline"."""
    svc = PipelineService(PipelineBundle.from_database(db))
    return await svc.import_json(
        {"name": "Legacy", "prompt_template": "x", "source_ids": [], "target_refs": []}
    )


# A pipeline holding ``source_0`` and ``fetch_0`` in a row: no node asks an LLM
# (a graph-less pipeline is the chain backend, which always does).
ACTION_DAG_GRAPH = {
    "nodes": [
        {"id": "source_0", "type": "source", "name": "source", "config": {}},
        {"id": "fetch_0", "type": "fetch_messages", "name": "fetch", "config": {}},
    ],
    "edges": [{"from": "source_0", "to": "fetch_0"}],
}


class TestExitCodesWave5:
    """#2370: a refusal or a not-done answered on stdout with exit 0.

    Each driver runs the real ``*_impl`` body over ``cli_env`` and asserts the
    exit code and the stderr line a script would match on; the success path of
    a command keeps its line and exit 0 (asserted beside, or by its own test).
    """

    # -- channel refresh-meta: a row that was not refreshed is not a success ----

    def test_refresh_meta_single_names_the_channel_it_could_not_refresh(self, cli_env, capsys):
        cli_add_channel(cli_env, channel_id=1900000107, title="Unreachable")
        write = AsyncMock()
        with (
            _init_pool_patch(_meta_pool({})),
            patch("tg_agent.database.facade.Database.update_channel_full_meta", new=write, create=True),
            pytest.raises(typer.Exit) as excinfo,
        ):
            asyncio.run(channel.refresh_meta_impl("c", all_channels=False, identifier="1900000107"))
        assert excinfo.value.exit_code == 1
        captured = capsys.readouterr()
        assert captured.out == ""
        assert "Failed to fetch metadata for Unreachable (1900000107)" in plain_terminal_text(captured.err)
        write.assert_not_awaited()

    def test_refresh_meta_all_fails_on_the_channels_it_could_not_refresh(self, cli_env, capsys):
        """The per-channel lines and the summary stay on stdout; the count fails the command."""
        cli_add_channel(cli_env, channel_id=1900000107, title="Reachable")
        cli_add_channel(cli_env, channel_id=1900000108, title="Unreachable")
        meta = {"about": "a", "linked_chat_id": None, "has_comments": False}
        write = AsyncMock()
        with (
            _init_pool_patch(_meta_pool({1900000107: meta})),
            patch("tg_agent.database.facade.Database.update_channel_full_meta", new=write, create=True),
            pytest.raises(typer.Exit) as excinfo,
        ):
            asyncio.run(channel.refresh_meta_impl("c", all_channels=True, identifier=None))
        assert excinfo.value.exit_code == 1
        captured = capsys.readouterr()
        assert "OK: Reachable" in captured.out
        assert "SKIP: Unreachable" in captured.out
        assert "Refreshed: 1, Failed: 1" in captured.out
        assert "1 of 2 channel(s) were not refreshed" in plain_terminal_text(captured.err)
        assert write.await_count == 1

    def test_refresh_meta_all_with_every_channel_refreshed_exits_0(self, cli_env, capsys):
        cli_add_channel(cli_env, channel_id=1900000107, title="Reachable")
        meta = {"about": "a", "linked_chat_id": None, "has_comments": False}
        with (
            _init_pool_patch(_meta_pool({1900000107: meta})),
            patch("tg_agent.database.facade.Database.update_channel_full_meta", create=True, new=AsyncMock()),
        ):
            asyncio.run(channel.refresh_meta_impl("c", all_channels=True, identifier=None))
        captured = capsys.readouterr()
        assert "Refreshed: 1, Failed: 0" in captured.out
        assert captured.err == ""

    # -- channel collect / collect --channel-id: a pending row is a refusal ----

    @staticmethod
    def _assert_pending_refusal(excinfo, capsys, identifier: str) -> None:
        assert excinfo.value.exit_code == 1
        captured = capsys.readouterr()
        assert captured.out == ""
        err = plain_terminal_text(captured.err)
        assert f"Channel '{identifier}' is pending approval ('PendMe')" in err
        assert f"`channel toggle {identifier}`" in err
        assert f"`channel reject {identifier}`" in err

    @pytest.mark.parametrize("running", [False, True], ids=["without-daemon", "with-daemon"])
    def test_channel_collect_on_a_pending_row_exits_1(self, cli_env, capsys, running):
        """The #1701 wording stays — on stderr, with exit 1: nothing is collected or queued."""
        cli_add_channel(cli_env, channel_id=1900000109, title="PendMe", approval_state="pending")
        pool = MagicMock()
        pool.clients = {PHONE: object()}
        pool.disconnect_all = AsyncMock()
        with (
            patch("tg_agent.cli.commands.channel.worker_handoff.serve_is_running", return_value=running),
            _init_pool_patch(pool),
            pytest.raises(typer.Exit) as excinfo,
        ):
            asyncio.run(channel.collect_impl("c", identifier="1900000109", full=False))
        self._assert_pending_refusal(excinfo, capsys, "1900000109")
        if cli_env._connection.db is None:  # the command closed its db
            asyncio.run(cli_env.initialize())
        assert asyncio.run(cli_env.get_collection_tasks(limit=10)) == []

    @pytest.mark.parametrize("running", [False, True], ids=["without-daemon", "with-daemon"])
    def test_collect_channel_id_on_a_pending_row_exits_1(self, cli_env, capsys, running):
        """`collect --channel-id` asks the same helper (#1701): the same refusal, the same exit."""
        cli_add_channel(cli_env, channel_id=1900000110, title="PendMe", approval_state="pending")
        pool = MagicMock()
        pool.clients = {PHONE: object()}
        pool.disconnect_all = AsyncMock()
        with (
            patch("tg_agent.cli.commands.collect.worker_handoff.serve_is_running", return_value=running),
            _init_pool_patch(pool),
            patch("tg_agent.cli.commands.collect.Collector"),
            pytest.raises(typer.Exit) as excinfo,
        ):
            asyncio.run(collect.collect_impl("c", channel_id=1900000110))
        self._assert_pending_refusal(excinfo, capsys, "1900000110")

    # -- dialogs create-channel: the channel exists, without the name asked ----

    def test_create_channel_without_the_username_it_was_asked_for_exits_1(self, capsys):
        """What was created stays on stdout — a retry must not create a second one — and
        the reason on stderr names its id too."""
        from tg_agent.cli.commands import dialogs

        svc = MagicMock()
        svc.create_channel = AsyncMock(
            return_value=SimpleNamespace(
                channel_id=1900000123,
                channel_username="",
                invite_link="",
                username_error="USERNAME_INVALID (caused by UpdateUsernameRequest)",
            )
        )
        args = _dlg_args(dialogs_action="create-channel", title="T", about=None, username="qa_name_taken")
        with pytest.raises(typer.Exit) as excinfo, patch.object(
            dialogs, "TelegramActionService", return_value=svc
        ):
            asyncio.run(dialogs._dialogs_create_channel(args, MagicMock(), _dlg_pool()))
        assert excinfo.value.exit_code == 1
        captured = capsys.readouterr()
        assert "Created channel id=1900000123 title='T'" in captured.out
        err = plain_terminal_text(captured.err)
        assert "Could not set username @qa_name_taken" in err
        assert "USERNAME_INVALID (caused by UpdateUsernameRequest)" in err
        assert "1900000123" in err

    def test_create_channel_with_the_username_it_was_asked_for_exits_0(self, capsys):
        from tg_agent.cli.commands import dialogs

        svc = MagicMock()
        svc.create_channel = AsyncMock(
            return_value=SimpleNamespace(
                channel_id=1900000124,
                channel_username="qa_name_1900000124",
                invite_link="https://t.me/qa_name_1900000124",
                username_error=None,
            )
        )
        args = _dlg_args(
            dialogs_action="create-channel", title="T", about=None, username="qa_name_1900000124"
        )
        with patch.object(dialogs, "TelegramActionService", return_value=svc):
            asyncio.run(dialogs._dialogs_create_channel(args, MagicMock(), _dlg_pool()))
        captured = capsys.readouterr()
        assert "Username set: @qa_name_1900000124" in captured.out
        assert captured.err == ""

    def test_create_channel_with_a_padded_username_is_a_success(self, capsys):
        """#2370 review: the service strips the username it assigns and answers the
        stripped value — the comparison against the untrimmed option exited 1 and
        said the channel was created without the name Telegram did set, calling the
        operator to retry a completed creation. Normalized once, before dispatch."""
        from tg_agent.cli.commands import dialogs

        svc = MagicMock()
        svc.create_channel = AsyncMock(
            return_value=SimpleNamespace(
                channel_id=1900000125,
                channel_username="qa_name_1900000125",
                invite_link="https://t.me/qa_name_1900000125",
                username_error=None,
            )
        )
        args = _dlg_args(
            dialogs_action="create-channel", title="T", about=None, username="  qa_name_1900000125 "
        )
        with patch.object(dialogs, "TelegramActionService", return_value=svc):
            asyncio.run(dialogs._dialogs_create_channel(args, MagicMock(), _dlg_pool()))
        captured = capsys.readouterr()
        assert svc.create_channel.await_args.kwargs["username"] == "qa_name_1900000125"
        assert "Username set: @qa_name_1900000125" in captured.out
        assert captured.err == ""

    # -- pipeline filter: a legacy pipeline has no filter to write, show, clear --

    @pytest.mark.parametrize(
        "command_type",
        [
            pipeline_requests.PipelineFilterSetCommand,
            pipeline_requests.PipelineFilterShowCommand,
            pipeline_requests.PipelineFilterClearCommand,
        ],
        ids=["set", "show", "clear"],
    )
    def test_pipeline_filter_on_a_legacy_pipeline_exits_1(self, cli_env, capsys, command_type):
        requested = {"keywords": ["x"]} if command_type is pipeline_requests.PipelineFilterSetCommand else {}
        legacy_id = asyncio.run(_seed_legacy_pipeline(cli_env))
        driver = _pipeline_driver(graph._pipeline_filter, command_type(id=legacy_id, **requested))
        with pytest.raises(typer.Exit) as excinfo:
            asyncio.run(driver(cli_env))
        _assert_exit_clean(excinfo, capsys, f"Pipeline id={legacy_id} has no graph (legacy pipeline)")

    # -- pipeline generate-stream: nothing to stream is not an empty stream ----

    def test_generate_stream_of_a_pipeline_without_llm_nodes_exits_1(self, cli_env, capsys):
        """A prose sentence was the whole answer of a JSON-Lines stream, with exit 0:
        the refusal is a plain stderr line — stdout carries neither a record nor prose."""
        with_provider = AsyncMock(return_value=SimpleNamespace(has_providers=lambda: True))
        pid = asyncio.run(_seed_pipeline(cli_env, ACTION_DAG_GRAPH))

        async def body(db):
            svc = PipelineService(PipelineBundle.from_database(db))
            with patch("tg_agent.services.provider_service.build_provider_service", new=with_provider):
                await generation._pipeline_generate_stream(
                    pipeline_requests.PipelineGenerateStreamCommand(id=pid),
                    db,
                    AppConfig(),
                    svc,
                    services=SimpleNamespace(search_engine=lambda _db: object()),
                )

        with pytest.raises(typer.Exit) as excinfo:
            asyncio.run(body(cli_env))
        _assert_exit_clean(excinfo, capsys, "Pipeline has no LLM nodes; nothing to stream.")

    # -- photo-loader run-due --item-id: the named item was not run ------------

    def test_run_due_names_the_item_it_was_asked_for_and_did_not_run(self, capsys):
        """`--item-id` answered "not due", "already done" and "no such item" with one
        `items=0` line and exit 0; the service's reason is the command's, on stderr."""
        from tg_agent.cli.commands import photo_loader

        tasks = SimpleNamespace(
            run_due=AsyncMock(return_value=0),
            last_run_failed=0,
            last_run_errors=[],
            last_run_deferred=0,
            last_run_settled=0,
            last_run_unclaimed="Photo item #77 was not run: it is completed already.",
        )

        async def fake_run(config_path, body):
            await body(SimpleNamespace(tasks=tasks))

        with pytest.raises(typer.Exit) as excinfo, patch.object(
            photo_loader, "_run_with_services", new=fake_run
        ):
            asyncio.run(photo_loader.run_due_impl("config.yaml", item_id=77))
        _assert_exit_clean(excinfo, capsys, "Photo item #77 was not run: it is completed already.")
