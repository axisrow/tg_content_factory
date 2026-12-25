"""Tests for dialogs CLI and web action paths."""

from __future__ import annotations

import asyncio
import json
import re
from datetime import datetime, timedelta, timezone
from itertools import islice
from pathlib import Path
from types import MethodType, SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
import typer
from telethon import TelegramClient, errors, functions, types
from telethon.errors import FloodWaitError, MessageNotModifiedError
from telethon.sessions import MemorySession
from telethon.tl.types import PeerChannel
from telethon.utils import get_peer_id
from telethon_floodgate import FloodWaitInfo, HandledFloodWaitError, TelegramRpcDeferredError

from tests.helpers import channel_member, cli_ns
from tg_agent.config import AppConfig, TelegramRuntimeConfig
from tg_agent.models import Account
from tg_agent.services.telegram_actions import (
    TelegramActionService,
    TelegramActionTopicNotFoundError,
)
from tg_agent.telegram.backends import TelegramTransportSession
from tg_agent.telegram.client_pool import ClientPool
from tg_shared.auth import TelegramAuth

# ---------------------------------------------------------------------------
# Shared helpers
# ---------------------------------------------------------------------------

_PHONE = "+79001234567"


class _FakeGatedIterator:
    """Telethon-RequestIter stand-in: floodgate 0.1.2 требует callable .client."""

    def __init__(self, agen, client):
        self._agen = agen
        self.client = client

    def __aiter__(self):
        return self

    async def __anext__(self):
        return await self._agen.__anext__()

_SVC_DIALOGS = "tg_agent.services.channel_service.ChannelService.get_my_dialogs"

# A channel the account created: the sweep records ``is_own`` from ``entity.creator``
# (#2341). Synthetic id per rule #1453.
_OWN_ID = 1900000107
_OWN_DIALOG = {
    "channel_id": _OWN_ID,
    "title": "Own Channel",
    "username": None,
    "channel_type": "channel",
    "deactivate": False,
    "is_own": True,
}

_FAKE_DIALOGS = [
    {
        "channel_id": -100111,
        "title": "My Channel",
        "username": "mychan",
        "channel_type": "channel",
        "deactivate": False,
        "is_own": False,
    },
    {
        "channel_id": -100222,
        "title": "My Group",
        "username": None,
        "channel_type": "supergroup",
        "deactivate": False,
        "is_own": False,
    },
]


def _mock_pool(*, clients=None, native_result=None, get_forum_topics=None):
    """Build a mock ClientPool with common defaults."""
    mock_client = AsyncMock()
    # A kick, a restriction or a demotion reads its target's standing first (#2325): an
    # ordinary member, so the edit goes out as it did.
    mock_client.get_participant = AsyncMock(return_value=channel_member(1))
    # The production shape of a message lookup (#2195): a plain call returning
    # an async iterator whose every id belongs to this conversation.
    async def _iter_messages(conversation, ids=None, **_kwargs):
        for _message_id in ids or ():
            yield SimpleNamespace(id=_message_id, peer_id=conversation)

    mock_client.iter_messages = _iter_messages
    pool = MagicMock()
    pool.clients = clients if clients is not None else {_PHONE: mock_client}
    pool.get_native_client_by_phone = AsyncMock(
        return_value=(mock_client, _PHONE) if native_result is None else native_result,
    )
    pool.invalidate_dialogs_cache = MagicMock()
    pool.leave_channels = AsyncMock(return_value={})
    pool.get_forum_topics = AsyncMock(
        return_value=get_forum_topics if get_forum_topics is not None else [],
    )
    pool._get_account_for_phone = AsyncMock(return_value=None)
    pool.disconnect_all = AsyncMock()
    pool._dialogs_cache = {}
    pool._dialogs_cache_ttl_sec = 60.0
    return pool, mock_client


def _run_cli(action, pool, db, extra_ns=None):
    """Run a CLI action with mocked runtime."""
    ns_kwargs = {"dialogs_action": action}
    if extra_ns:
        ns_kwargs.update(extra_ns)
    ns = cli_ns(**ns_kwargs)

    async def fake_init_db(_):
        return AppConfig(), db

    async def fake_init_pool(config, database, **_kwargs):
        from tg_shared.auth import TelegramAuth
        return TelegramAuth(0, ""), pool

    with (
        patch("tg_agent.cli.runtime.init_db", side_effect=fake_init_db),
        patch("tg_agent.cli.runtime.init_pool", side_effect=fake_init_pool),
    ):
        from tg_agent.cli.commands.dialogs import run
        run(ns)


def _guarded_pool(db, dispatched, tmp_path):
    """A real ClientPool on ``db`` with one connected account: a real Telethon
    client over a fake sender, so the RPC guard binds as in production (#2150).

    The sender answers ``users.getUsers`` with the account itself and reports
    every username as unoccupied; each request that reaches it is appended to
    ``dispatched``.
    """
    client = TelegramClient(MemorySession(), 1, "offline", flood_sleep_threshold=0)

    def send(request, ordered=False):
        dispatched.append(request)
        future = asyncio.get_running_loop().create_future()
        if isinstance(request, functions.users.GetUsersRequest):
            future.set_result([types.User(id=999, access_hash=999, first_name="Self", is_self=True)])
        else:
            future.set_exception(errors.UsernameNotOccupiedError(request))
        return future

    client._sender.send = send
    # Never connected in a test: the pool would otherwise try to reconnect it.
    client.is_connected = MagicMock(return_value=True)
    pool = ClientPool(
        TelegramAuth(0, ""),
        db,
        runtime_config=TelegramRuntimeConfig(session_cache_dir=str(tmp_path / "sessions")),
    )
    pool.clients[_PHONE] = TelegramTransportSession(client, phone=_PHONE, pool=pool)
    pool.disconnect_all = AsyncMock()
    return pool


# =========================================================================
# CLI Tests
# =========================================================================


class TestCliList:
    """CLI dialogs list."""

    def test_list_no_accounts(self, cli_db, capsys):
        pool, _ = _mock_pool(clients={})
        with pytest.raises(typer.Exit):
            _run_cli("list", pool, cli_db)
        assert "No connected accounts." in capsys.readouterr().err

    def test_list_phone_not_connected(self, cli_db, capsys):
        pool, _ = _mock_pool()
        with pytest.raises(typer.Exit):
            _run_cli("list", pool, cli_db, {"phone": "+000"})
        assert "not connected" in capsys.readouterr().err

    def test_list_without_a_cache_names_the_fix(self, cli_db, capsys):
        """#1923: empty means the cache was never built — not that the account has no dialogs."""
        pool, _ = _mock_pool()
        with patch(_SVC_DIALOGS, new_callable=AsyncMock, return_value=[]):
            with pytest.raises(typer.Exit) as excinfo:
                _run_cli("list", pool, cli_db, {"phone": _PHONE})
        assert excinfo.value.exit_code == 1
        err = capsys.readouterr().err
        assert f"No cached dialogs for {_PHONE}" in err
        assert f"dialogs refresh --phone {_PHONE}" in err

    def test_list_states_the_cache_snapshot_date(self, cli_db, capsys):
        """#1923: the rows are a cached snapshot — the output says how old it is."""
        pool, _ = _mock_pool()
        asyncio.run(cli_db.repos.dialog_cache.replace_dialogs(_PHONE, _FAKE_DIALOGS))
        with patch(_SVC_DIALOGS, new_callable=AsyncMock, return_value=_FAKE_DIALOGS):
            _run_cli("list", pool, cli_db, {"phone": _PHONE})
        out = capsys.readouterr().out
        today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
        assert f"Cached dialogs for {_PHONE}: 2, snapshot of {today}" in out
        assert "My Channel" in out

    def test_list_with_dialogs(self, cli_db, capsys):
        pool, _ = _mock_pool()
        with patch(_SVC_DIALOGS, new_callable=AsyncMock, return_value=_FAKE_DIALOGS):
            _run_cli("list", pool, cli_db, {"phone": _PHONE})
        out = capsys.readouterr().out
        assert "My Channel" in out
        assert "@mychan" in out
        assert "My Group" in out

    def test_list_default_phone(self, cli_db, capsys):
        pool, _ = _mock_pool()
        with patch(_SVC_DIALOGS, new_callable=AsyncMock, return_value=_FAKE_DIALOGS):
            _run_cli("list", pool, cli_db, {"phone": None})
        assert "My Channel" in capsys.readouterr().out

    def test_list_dialog_without_username(self, cli_db, capsys):
        dialogs = [
            {
                "channel_id": -100222,
                "title": "No Username Group",
                "channel_type": "supergroup",
                "deactivate": False,
                "is_own": False,
                "already_added": False,
            }
        ]
        pool, _ = _mock_pool()
        with patch(_SVC_DIALOGS, new_callable=AsyncMock, return_value=dialogs):
            _run_cli("list", pool, cli_db, {"phone": _PHONE})
        out = capsys.readouterr().out
        assert "No Username Group" in out


class TestCliRefresh:
    """CLI dialogs refresh."""

    def test_refresh_no_accounts(self, cli_db, capsys):
        pool, _ = _mock_pool(clients={})
        with pytest.raises(typer.Exit):
            _run_cli("refresh", pool, cli_db, {"phone": None})
        assert "No connected accounts." in capsys.readouterr().err

    def test_refresh_phone_not_connected(self, cli_db, capsys):
        pool, _ = _mock_pool()
        with pytest.raises(typer.Exit):
            _run_cli("refresh", pool, cli_db, {"phone": "+000"})
        assert "not connected" in capsys.readouterr().err

    def test_refresh_ok(self, cli_db, capsys):
        pool, _ = _mock_pool()
        with patch(_SVC_DIALOGS, new_callable=AsyncMock, return_value=_FAKE_DIALOGS):
            _run_cli("refresh", pool, cli_db, {"phone": _PHONE})
        assert "Dialogs refreshed: 2 total." in capsys.readouterr().out

    def test_refresh_partial_is_a_failure_with_its_numbers(self, cli_db, capsys):
        """#1974: the line says the refresh has to be run again — the exit code agrees."""
        pool, _ = _mock_pool()
        partial_result = type("PartialDialogs", (list,), {"partial": True})([{"channel_id": 1}])
        with (
            patch(
                "tg_agent.services.channel_service.ChannelService.get_my_dialogs",
                new_callable=AsyncMock,
                return_value=partial_result,
            ),
            pytest.raises(typer.Exit) as excinfo,
        ):
            _run_cli("refresh", pool, cli_db, {"phone": _PHONE})
        assert excinfo.value.exit_code == 1
        captured = capsys.readouterr()
        # #1359: partial progress IS saved now, so the line reports what was
        # kept rather than claiming the cache went untouched.
        assert "завершился частично" in captured.err
        assert "устаревшие записи не удалялись" in captured.err
        assert "Dialogs refreshed:" not in captured.out


class TestCliCacheClear:
    """CLI dialogs cache-clear."""

    def test_cache_clear_single_phone(self, cli_db, capsys):
        pool, _ = _mock_pool()
        pool.invalidate_dialogs_cache = MagicMock()
        asyncio.run(cli_db.repos.dialog_cache.replace_dialogs(_PHONE, _FAKE_DIALOGS))
        _run_cli("cache-clear", pool, cli_db, {"phone": _PHONE})
        out = capsys.readouterr().out
        assert f"Cache cleared for {_PHONE}." in out
        pool.invalidate_dialogs_cache.assert_called_once_with(_PHONE)

    def test_cache_clear_all(self, cli_db, capsys):
        pool, _ = _mock_pool()
        pool.invalidate_dialogs_cache = MagicMock()
        _run_cli("cache-clear", pool, cli_db, {"phone": None})
        out = capsys.readouterr().out
        assert "Cache cleared for all accounts." in out
        pool.invalidate_dialogs_cache.assert_called_once_with()


class TestCliCacheStatus:
    """CLI dialogs cache-status."""

    def test_cache_status_no_cache(self, cli_db, capsys):
        pool, _ = _mock_pool()
        _run_cli("cache-status", pool, cli_db)
        assert "No cached dialogs." in capsys.readouterr().out

    def test_cache_status_with_db_entries(self, cli_db, capsys):
        pool, _ = _mock_pool()
        asyncio.run(cli_db.repos.dialog_cache.replace_dialogs(_PHONE, _FAKE_DIALOGS))
        _run_cli("cache-status", pool, cli_db)
        out = capsys.readouterr().out
        assert _PHONE in out
        assert "DB entries" in out


class TestCliResolve:
    """`dialogs resolve` on a real pool: the RPC guard is bound as in production."""

    def test_refused_by_a_paused_family_names_the_reason(self, cli_db, tmp_path, capsys):
        """#2150: `account_family_floods` holds the account's ``default`` family,
        as it did on the live stand, and `dialogs resolve me` is refused by the
        local guard. The command says so — the reason, the family, the deadline
        — and exits 1. It used to answer "Entity 'me' not found."."""
        asyncio.run(cli_db.add_account(Account(phone=_PHONE, session_string="s", is_primary=True)))
        asyncio.run(
            cli_db.repos.accounts.set_family_flood(
                _PHONE, "default", datetime.now(timezone.utc) + timedelta(minutes=10)
            )
        )
        dispatched = []
        pool = _guarded_pool(cli_db, dispatched, tmp_path)

        with pytest.raises(typer.Exit) as excinfo:
            _run_cli("resolve", pool, cli_db, {"identifier": "me"})

        assert excinfo.value.exit_code == 1
        captured = capsys.readouterr()
        assert captured.out == ""
        assert captured.err.startswith("Resolve refused (family default): ")
        assert "local throttling by flood_backoff" in captured.err
        assert "rpc=GetUsersRequest" in captured.err
        assert "not dispatched" in captured.err
        assert re.search(r"retry in (59\d|600)s", captured.err)
        assert "not found" not in captured.err
        # The curated line names no account.
        assert _PHONE not in captured.err
        # The guard held the request: nothing reached the sender.
        assert dispatched == []

    def test_a_true_miss_stays_not_found(self, cli_db, tmp_path, capsys):
        """Nothing paused, a name nobody holds: the miss reads as before."""
        asyncio.run(cli_db.add_account(Account(phone=_PHONE, session_string="s", is_primary=True)))
        dispatched = []
        pool = _guarded_pool(cli_db, dispatched, tmp_path)

        with pytest.raises(typer.Exit) as excinfo:
            _run_cli("resolve", pool, cli_db, {"identifier": "@nobody"})

        assert excinfo.value.exit_code == 1
        captured = capsys.readouterr()
        assert "Entity '@nobody' not found." in captured.err
        assert "refused" not in captured.err
        assert [type(request).__name__ for request in dispatched] == ["ResolveUsernameRequest"]

    def test_resolves_when_nothing_is_paused(self, cli_db, tmp_path, capsys):
        """The same pool with no paused family answers: the harness is live, and
        the fix refuses nothing on its own."""
        asyncio.run(cli_db.add_account(Account(phone=_PHONE, session_string="s", is_primary=True)))
        dispatched = []
        pool = _guarded_pool(cli_db, dispatched, tmp_path)

        _run_cli("resolve", pool, cli_db, {"identifier": "me"})

        out = capsys.readouterr().out
        assert "Title: Self" in out
        assert "ID: 999" in out
        assert [type(request).__name__ for request in dispatched] == ["GetUsersRequest"]


class TestCliSend:
    """CLI dialogs send."""

    def test_send_no_accounts(self, cli_db, capsys):
        pool, _ = _mock_pool(clients={})
        with pytest.raises(typer.Exit):
            _run_cli("send", pool, cli_db, {"phone": None, "recipient": "@user", "text": "hi", "yes": True})
        assert "No connected accounts." in capsys.readouterr().err

    def test_send_not_connected(self, cli_db, capsys):
        pool, _ = _mock_pool()
        with pytest.raises(typer.Exit):
            _run_cli("send", pool, cli_db, {"phone": "+000", "recipient": "@user", "text": "hi", "yes": True})
        assert "not connected" in capsys.readouterr().err

    def test_send_confirmed(self, cli_db, capsys):
        pool, client = _mock_pool()
        client.get_entity = AsyncMock(return_value=SimpleNamespace(id=123))
        client.get_input_entity = AsyncMock(return_value=SimpleNamespace(id=123))
        client.send_message = AsyncMock(return_value=SimpleNamespace(id=42))
        _run_cli("send", pool, cli_db, {"phone": _PHONE, "recipient": "@user", "text": "hello", "yes": True})
        out = capsys.readouterr().out
        assert "Message sent to @user. message_id=42" in out
        # The sending account rides along: `messages wait --phone` keys on it (deletion capture).
        assert f"via {_PHONE}" in out

    def test_send_without_a_confirmed_id_is_not_a_sent_message(self, cli_db, capsys):
        """#1974: no id in the answer — no registry row, so no `Message sent` with exit 0."""
        pool, client = _mock_pool()
        client.get_entity = AsyncMock(return_value=SimpleNamespace(id=123))
        client.get_input_entity = AsyncMock(return_value=SimpleNamespace(id=123))
        client.send_message = AsyncMock(return_value=None)
        with pytest.raises(typer.Exit) as excinfo:
            _run_cli("send", pool, cli_db, {"phone": _PHONE, "recipient": "@user", "text": "hello", "yes": True})
        assert excinfo.value.exit_code == 1
        captured = capsys.readouterr()
        assert "Delivery unconfirmed" in captured.err
        # A blind retry would duplicate a message that did go out.
        assert "Check the chat before retrying" in captured.err
        # One reason, not a second "Error sending message" on top of it.
        assert captured.err.count("\n") == 1
        assert "Message sent" not in captured.out

    def test_send_abort(self, cli_db, capsys):
        pool, client = _mock_pool()
        with patch("builtins.input", return_value="n"):
            _run_cli("send", pool, cli_db, {"phone": _PHONE, "recipient": "@user", "text": "hello", "yes": False})
        assert "Aborted." in capsys.readouterr().out

    def test_send_confirm_yes(self, cli_db, capsys):
        pool, client = _mock_pool()
        client.get_entity = AsyncMock(return_value=SimpleNamespace(id=123))
        client.get_input_entity = AsyncMock(return_value=SimpleNamespace(id=123))
        client.send_message = AsyncMock(return_value=SimpleNamespace(id=42))
        with patch("builtins.input", return_value="y"):
            _run_cli("send", pool, cli_db, {"phone": _PHONE, "recipient": "@user", "text": "hello", "yes": False})
        assert "Message sent to @user. message_id=42" in capsys.readouterr().out

    def test_send_client_unavailable(self, cli_db, capsys):
        pool, _ = _mock_pool(native_result=None)
        pool.get_native_client_by_phone = AsyncMock(return_value=None)
        with pytest.raises(typer.Exit):
            _run_cli("send", pool, cli_db, {"phone": _PHONE, "recipient": "@user", "text": "hi", "yes": True})
        assert "unavailable" in capsys.readouterr().err

    def test_send_error(self, cli_db, capsys):
        pool, client = _mock_pool()
        client.get_entity = AsyncMock(side_effect=RuntimeError("entity error"))
        client.get_input_entity = AsyncMock(side_effect=RuntimeError("entity error"))
        with pytest.raises(typer.Exit):
            _run_cli("send", pool, cli_db, {"phone": _PHONE, "recipient": "@user", "text": "hi", "yes": True})
        assert "Error sending message" in capsys.readouterr().err

    def test_send_refused_flood_names_the_rpc(self, cli_db, capsys):
        """#1828: a flood refusal renders the curated line, not a bare flood."""
        pool, client = _mock_pool()
        client.get_input_entity = AsyncMock(return_value=SimpleNamespace(id=123))
        info = FloodWaitInfo(
            operation="telegram_send_message", phone=_PHONE, wait_seconds=3600,
            next_available_at_utc=datetime.now(timezone.utc) + timedelta(seconds=3600),
            detail="Flood wait 3600s", rpc="ResolveUsernameRequest", source="telegram",
            delivery_state="not_sent",
        )
        client.send_message = AsyncMock(side_effect=HandledFloodWaitError(info))
        with pytest.raises(typer.Exit):
            _run_cli("send", pool, cli_db, {"phone": _PHONE, "recipient": "@user", "text": "hi", "yes": True})
        err = capsys.readouterr().err
        assert "Send refused:" in err
        assert "Telegram FloodWait" in err
        assert "rpc=ResolveUsernameRequest" in err
        assert "not dispatched" in err
        assert "retry in 3600s" in err

    def test_send_refused_local_throttling_survives_resolve_wrapping(self, cli_db, capsys):
        """#1828 review: a resolve-side local refusal must not be swallowed into
        TelegramActionEntityResolutionError — the curated line reaches stderr."""
        pool, client = _mock_pool()
        client.get_input_entity = AsyncMock(side_effect=TelegramRpcDeferredError(
            _PHONE, "rpc_resolve", 42.0, "ResolveUsernameRequest",
            category="resolve", budget="resolve_username",
        ))
        with pytest.raises(typer.Exit):
            _run_cli("send", pool, cli_db, {"phone": _PHONE, "recipient": "@user", "text": "hi", "yes": True})
        err = capsys.readouterr().err
        assert "Send refused:" in err
        assert "local throttling by resolve_username" in err
        assert "rpc=ResolveUsernameRequest" in err
        assert "not dispatched" in err
        assert "retry in 42s" in err

    def test_send_long_text_preview(self, cli_db, capsys):
        pool, client = _mock_pool()
        client.get_entity = AsyncMock(return_value=SimpleNamespace(id=1))
        client.get_input_entity = AsyncMock(return_value=SimpleNamespace(id=1))
        client.send_message = AsyncMock()
        long_text = "x" * 300
        with patch("builtins.input", return_value="y"):
            _run_cli("send", pool, cli_db, {"phone": _PHONE, "recipient": "@u", "text": long_text, "yes": False})
        out = capsys.readouterr().out
        assert "..." in out


class TestCliForward:
    """CLI dialogs forward."""

    def test_forward_no_accounts(self, cli_db, capsys):
        pool, _ = _mock_pool(clients={})
        with pytest.raises(typer.Exit):
            _run_cli("forward", pool, cli_db, {
                "phone": None, "from_chat": "A", "to_chat": "B", "message_ids": ["1,2"], "yes": True,
            })
        assert "No connected accounts." in capsys.readouterr().err

    def test_forward_no_valid_ids(self, cli_db, capsys):
        pool, _ = _mock_pool()
        with pytest.raises(typer.Exit):
            _run_cli("forward", pool, cli_db, {
                "phone": _PHONE, "from_chat": "A", "to_chat": "B", "message_ids": ["abc"], "yes": True,
            })
        assert "Invalid message ID: 'abc'" in capsys.readouterr().err

    def test_forward_ok(self, cli_db, capsys):
        pool, client = _mock_pool()
        client.get_entity = AsyncMock(return_value=SimpleNamespace(id=1))
        client.get_input_entity = AsyncMock(return_value=SimpleNamespace(id=1))
        client.forward_messages = AsyncMock(
            return_value=[SimpleNamespace(id=11), SimpleNamespace(id=12)]
        )
        _run_cli("forward", pool, cli_db, {
            "phone": _PHONE, "from_chat": "A", "to_chat": "B", "message_ids": ["1,2"], "yes": True,
        })
        assert "Forwarded 2 message(s)" in capsys.readouterr().out

    def test_forward_with_an_unconfirmed_message_exits_1(self, cli_db, capsys):
        """#1974: the echo counts what Telegram confirmed, not what was asked for."""
        pool, client = _mock_pool()
        client.get_entity = AsyncMock(return_value=SimpleNamespace(id=1))
        client.get_input_entity = AsyncMock(return_value=SimpleNamespace(id=1))
        client.forward_messages = AsyncMock(return_value=[SimpleNamespace(id=11)])
        with pytest.raises(typer.Exit) as excinfo:
            _run_cli("forward", pool, cli_db, {
                "phone": _PHONE, "from_chat": "A", "to_chat": "B", "message_ids": ["1,2"], "yes": True,
            })
        assert excinfo.value.exit_code == 1
        captured = capsys.readouterr()
        assert (
            "Forwarded 1 of 2 message(s) from A to B: the rest were not confirmed" in captured.err
        )
        assert "check the chat before retrying" in captured.err
        assert "forwarded_ids=11" in captured.err
        # One reason, not a second "Error forwarding messages" on top of it.
        assert captured.err.count("\n") == 1
        assert "Forwarded" not in captured.out

    def test_forward_of_a_repeated_id_is_one_message(self, cli_db, capsys):
        """#2354: a post named twice is one message asked for. Telegram forwards
        it once and the echo counts one — the repeat used to be a message "not
        confirmed": exit 1 and advice to retry over a complete delivery."""
        pool, client = _mock_pool()
        client.get_entity = AsyncMock(return_value=SimpleNamespace(id=1))
        client.get_input_entity = AsyncMock(return_value=SimpleNamespace(id=1))
        client.forward_messages = AsyncMock(return_value=[SimpleNamespace(id=11)])
        _run_cli("forward", pool, cli_db, {
            "phone": _PHONE, "from_chat": "A", "to_chat": "B", "message_ids": ["7,7"], "yes": True,
        })
        captured = capsys.readouterr()
        assert "Forwarded 1 message(s) from A to B. forwarded_ids=11" in captured.out
        assert captured.err == ""
        client.forward_messages.assert_awaited_once()
        assert client.forward_messages.await_args.args[1] == [7]

    def test_forward_preview_counts_a_repeated_id_once(self, cli_db, capsys):
        """The preview describes the one thing that was asked (#2354)."""
        pool, _ = _mock_pool()
        with patch("builtins.input", return_value="n"):
            _run_cli("forward", pool, cli_db, {
                "phone": _PHONE, "from_chat": "A", "to_chat": "B", "message_ids": ["7", "7"], "yes": False,
            })
        assert "Forward 1 message(s) from A to B: [7]" in capsys.readouterr().out

    def test_forward_abort(self, cli_db, capsys):
        pool, _ = _mock_pool()
        with patch("builtins.input", return_value="n"):
            _run_cli("forward", pool, cli_db, {
                "phone": _PHONE, "from_chat": "A", "to_chat": "B", "message_ids": ["1"], "yes": False,
            })
        assert "Aborted." in capsys.readouterr().out

    def test_forward_client_unavailable(self, cli_db, capsys):
        pool, _ = _mock_pool()
        pool.get_native_client_by_phone = AsyncMock(return_value=None)
        with pytest.raises(typer.Exit):
            _run_cli("forward", pool, cli_db, {
                "phone": _PHONE, "from_chat": "A", "to_chat": "B", "message_ids": ["1"], "yes": True,
            })
        assert "unavailable" in capsys.readouterr().err

    def test_forward_error(self, cli_db, capsys):
        pool, client = _mock_pool()
        client.get_entity = AsyncMock(side_effect=RuntimeError("err"))
        client.get_input_entity = AsyncMock(side_effect=RuntimeError("err"))
        with pytest.raises(typer.Exit):
            _run_cli("forward", pool, cli_db, {
                "phone": _PHONE, "from_chat": "A", "to_chat": "B", "message_ids": ["1"], "yes": True,
            })
        assert "Error forwarding" in capsys.readouterr().err


class TestCliEditMessage:
    """CLI dialogs edit-message."""

    def test_edit_message_ok(self, cli_db, capsys):
        pool, client = _mock_pool()
        client.get_entity = AsyncMock(return_value=SimpleNamespace(id=1))
        client.get_input_entity = AsyncMock(return_value=SimpleNamespace(id=1))
        client.edit_message = AsyncMock()
        _run_cli("edit-message", pool, cli_db, {
            "phone": _PHONE, "chat_id": "@ch", "message_id": 42, "text": "new text", "yes": True,
        })
        assert "edited" in capsys.readouterr().out

    def test_edit_message_already_applied_is_a_success(self, cli_db, capsys):
        """#2116: the message already carries the text — the direct path answers
        like the queue does: nothing to change, and no error."""
        pool, client = _mock_pool()
        client.get_entity = AsyncMock(return_value=SimpleNamespace(id=1))
        client.get_input_entity = AsyncMock(return_value=SimpleNamespace(id=1))
        client.edit_message = AsyncMock(side_effect=MessageNotModifiedError(None))
        _run_cli("edit-message", pool, cli_db, {
            "phone": _PHONE, "chat_id": "@ch", "message_id": 42, "text": "same text", "yes": True,
        })
        assert "Message #42 already applied — nothing to change." in capsys.readouterr().out

    def test_edit_message_abort(self, cli_db, capsys):
        pool, _ = _mock_pool()
        with patch("builtins.input", return_value="n"):
            _run_cli("edit-message", pool, cli_db, {
                "phone": _PHONE, "chat_id": "@ch", "message_id": 42, "text": "new", "yes": False,
            })
        assert "Aborted." in capsys.readouterr().out

    def test_edit_message_client_unavailable(self, cli_db, capsys):
        pool, _ = _mock_pool()
        pool.get_native_client_by_phone = AsyncMock(return_value=None)
        with pytest.raises(typer.Exit):
            _run_cli("edit-message", pool, cli_db, {
                "phone": _PHONE, "chat_id": "@ch", "message_id": 42, "text": "t", "yes": True,
            })
        assert "unavailable" in capsys.readouterr().err

    def test_edit_message_error(self, cli_db, capsys):
        pool, client = _mock_pool()
        client.get_entity = AsyncMock(side_effect=RuntimeError("oops"))
        client.get_input_entity = AsyncMock(side_effect=RuntimeError("oops"))
        with pytest.raises(typer.Exit):
            _run_cli("edit-message", pool, cli_db, {
                "phone": _PHONE, "chat_id": "@ch", "message_id": 42, "text": "t", "yes": True,
            })
        assert "Error editing" in capsys.readouterr().err

    def test_edit_message_no_accounts(self, cli_db, capsys):
        pool, _ = _mock_pool(clients={})
        with pytest.raises(typer.Exit):
            _run_cli("edit-message", pool, cli_db, {
                "phone": None, "chat_id": "@ch", "message_id": 42, "text": "t", "yes": True,
            })
        assert "No connected accounts." in capsys.readouterr().err


class TestCliDeleteMessage:
    """CLI dialogs delete-message."""

    def test_delete_message_ok(self, cli_db, capsys):
        pool, client = _mock_pool()
        client.get_entity = AsyncMock(return_value=SimpleNamespace(id=1))
        client.get_input_entity = AsyncMock(return_value=SimpleNamespace(id=1))
        client.delete_messages = AsyncMock()
        _run_cli("delete-message", pool, cli_db, {
            "phone": _PHONE, "chat_id": "@ch", "message_ids": ["1,2"], "yes": True,
        })
        assert "Deleted 2 message(s)" in capsys.readouterr().out

    async def test_delete_message_journals_the_deletion(self, db, capsys):
        """#1950: the CLI hands its db to the service, so the deletion is journaled
        for the deleting account — `messages sent` / `messages wait` stop
        answering alive for a message the CLI removed itself."""
        from telethon import types

        from tg_agent.cli.commands.dialogs import _dialogs_delete_message

        pool, client = _mock_pool()
        self_peer = types.InputPeerSelf()
        client.get_entity = AsyncMock(return_value=self_peer)
        client.get_input_entity = AsyncMock(return_value=self_peer)
        # Saved Messages are judged by the account's own profile (#2214): it answers.
        client.get_me = AsyncMock(return_value=SimpleNamespace(id=101))
        client.delete_messages = AsyncMock()

        await _dialogs_delete_message(
            cli_ns(dialogs_action="delete-message", phone=_PHONE, chat_id="me", message_ids=["9"], yes=True),
            db,
            pool,
        )

        assert "Deleted 1 message(s)" in capsys.readouterr().out
        found = await db.repos.observed_deletions.lookup_deletion(9, phone=_PHONE)
        assert found is not None and found[:2] == (_PHONE, None)

    def test_delete_message_of_a_repeated_id_deletes_and_counts_one(self, cli_db, capsys):
        """#2354: a message named twice is deleted once and the line says one —
        the repeat used to be counted as a second deleted message."""
        pool, client = _mock_pool()
        client.get_entity = AsyncMock(return_value=SimpleNamespace(id=1))
        client.get_input_entity = AsyncMock(return_value=SimpleNamespace(id=1))
        client.delete_messages = AsyncMock()
        _run_cli("delete-message", pool, cli_db, {
            "phone": _PHONE, "chat_id": "@ch", "message_ids": ["7", "7"], "yes": True,
        })
        assert "Deleted 1 message(s)." in capsys.readouterr().out
        client.delete_messages.assert_awaited_once()
        assert client.delete_messages.await_args.args[1] == [7]

    def test_delete_message_no_valid_ids(self, cli_db, capsys):
        pool, _ = _mock_pool()
        with pytest.raises(typer.Exit):
            _run_cli("delete-message", pool, cli_db, {
                "phone": _PHONE, "chat_id": "@ch", "message_ids": ["abc"], "yes": True,
            })
        assert "Invalid message ID: 'abc'" in capsys.readouterr().err

    def test_delete_message_abort(self, cli_db, capsys):
        pool, _ = _mock_pool()
        with patch("builtins.input", return_value="n"):
            _run_cli("delete-message", pool, cli_db, {
                "phone": _PHONE, "chat_id": "@ch", "message_ids": ["1"], "yes": False,
            })
        assert "Aborted." in capsys.readouterr().out

    def test_delete_message_error(self, cli_db, capsys):
        pool, client = _mock_pool()
        client.get_entity = AsyncMock(side_effect=RuntimeError("err"))
        client.get_input_entity = AsyncMock(side_effect=RuntimeError("err"))
        with pytest.raises(typer.Exit):
            _run_cli("delete-message", pool, cli_db, {
                "phone": _PHONE, "chat_id": "@ch", "message_ids": ["1"], "yes": True,
            })
        assert "Error deleting" in capsys.readouterr().err


class TestCliPinUnpin:
    """CLI dialogs pin-message / unpin-message."""

    def test_pin_ok(self, cli_db, capsys):
        pool, client = _mock_pool()
        client.get_entity = AsyncMock(return_value=SimpleNamespace(id=1))
        client.get_input_entity = AsyncMock(return_value=SimpleNamespace(id=1))
        client.pin_message = AsyncMock()
        _run_cli("pin-message", pool, cli_db, {
            "phone": _PHONE, "chat_id": "@ch", "message_id": 10, "notify": False, "yes": True,
        })
        assert "pinned" in capsys.readouterr().out

    def test_pin_abort(self, cli_db, capsys):
        pool, _ = _mock_pool()
        with patch("builtins.input", return_value="n"):
            _run_cli("pin-message", pool, cli_db, {
                "phone": _PHONE, "chat_id": "@ch", "message_id": 10, "notify": False, "yes": False,
            })
        assert "Aborted." in capsys.readouterr().out

    def test_pin_client_unavailable(self, cli_db, capsys):
        pool, _ = _mock_pool()
        pool.get_native_client_by_phone = AsyncMock(return_value=None)
        with pytest.raises(typer.Exit):
            _run_cli("pin-message", pool, cli_db, {
                "phone": _PHONE, "chat_id": "@ch", "message_id": 10, "notify": False, "yes": True,
            })
        assert "unavailable" in capsys.readouterr().err

    def test_pin_error(self, cli_db, capsys):
        pool, client = _mock_pool()
        client.get_entity = AsyncMock(side_effect=RuntimeError("err"))
        client.get_input_entity = AsyncMock(side_effect=RuntimeError("err"))
        with pytest.raises(typer.Exit):
            _run_cli("pin-message", pool, cli_db, {
                "phone": _PHONE, "chat_id": "@ch", "message_id": 10, "notify": False, "yes": True,
            })
        assert "Error pinning" in capsys.readouterr().err

    def test_unpin_ok(self, cli_db, capsys):
        pool, client = _mock_pool()
        client.get_entity = AsyncMock(return_value=SimpleNamespace(id=1))
        client.get_input_entity = AsyncMock(return_value=SimpleNamespace(id=1))
        client.unpin_message = AsyncMock()
        _run_cli("unpin-message", pool, cli_db, {
            "phone": _PHONE, "chat_id": "@ch", "message_id": 10, "yes": True,
        })
        assert "unpinned" in capsys.readouterr().out

    def test_unpin_all(self, cli_db, capsys):
        pool, client = _mock_pool()
        client.get_entity = AsyncMock(return_value=SimpleNamespace(id=1))
        client.get_input_entity = AsyncMock(return_value=SimpleNamespace(id=1))
        client.unpin_message = AsyncMock()
        _run_cli("unpin-message", pool, cli_db, {
            "phone": _PHONE, "chat_id": "@ch", "message_id": None, "yes": True,
        })
        assert "unpinned" in capsys.readouterr().out

    def test_unpin_abort(self, cli_db, capsys):
        pool, _ = _mock_pool()
        with patch("builtins.input", return_value="n"):
            _run_cli("unpin-message", pool, cli_db, {
                "phone": _PHONE, "chat_id": "@ch", "message_id": None, "yes": False,
            })
        assert "Aborted." in capsys.readouterr().out

    def test_unpin_error(self, cli_db, capsys):
        pool, client = _mock_pool()
        client.get_entity = AsyncMock(side_effect=RuntimeError("err"))
        client.get_input_entity = AsyncMock(side_effect=RuntimeError("err"))
        with pytest.raises(typer.Exit):
            _run_cli("unpin-message", pool, cli_db, {
                "phone": _PHONE, "chat_id": "@ch", "message_id": None, "yes": True,
            })
        assert "Error unpinning" in capsys.readouterr().err


class TestCliParticipants:
    """CLI dialogs participants."""

    def test_participants_ok(self, cli_db, capsys):
        pool, client = _mock_pool()
        p1 = SimpleNamespace(id=1, first_name="Alice", last_name="B", username="alice")
        p2 = SimpleNamespace(id=2, first_name="Bob", last_name=None, username=None)
        client.get_entity = AsyncMock(return_value=SimpleNamespace(id=1))
        client.get_input_entity = AsyncMock(return_value=SimpleNamespace(id=1))
        client.get_participants = AsyncMock(return_value=[p1, p2])
        _run_cli("participants", pool, cli_db, {
            "phone": _PHONE, "chat_id": "@ch", "limit": 200, "search": "",
        })
        out = capsys.readouterr().out
        assert "Alice" in out
        assert "Bob" in out
        assert "Total: 2" in out

    def test_participants_full_page_is_not_a_total(self, cli_db, capsys):
        """#1923: a page that filled the limit says nothing about the chat's size."""
        pool, client = _mock_pool()
        client.get_entity = AsyncMock(return_value=SimpleNamespace(id=1))
        client.get_input_entity = AsyncMock(return_value=SimpleNamespace(id=1))
        page = [SimpleNamespace(id=i, first_name=f"P{i}", last_name=None, username=None) for i in range(3)]
        client.get_participants = AsyncMock(return_value=page)
        _run_cli("participants", pool, cli_db, {
            "phone": _PHONE, "chat_id": "@ch", "limit": 3, "search": "",
        })
        out = capsys.readouterr().out
        assert "Total:" not in out
        assert "Showing 3 participants (--limit 3 reached" in out

    def test_participants_empty(self, cli_db, capsys):
        pool, client = _mock_pool()
        client.get_entity = AsyncMock(return_value=SimpleNamespace(id=1))
        client.get_input_entity = AsyncMock(return_value=SimpleNamespace(id=1))
        client.get_participants = AsyncMock(return_value=[])
        _run_cli("participants", pool, cli_db, {
            "phone": _PHONE, "chat_id": "@ch", "limit": 200, "search": "",
        })
        assert "No participants found." in capsys.readouterr().out

    def test_participants_error(self, cli_db, capsys):
        pool, client = _mock_pool()
        client.get_entity = AsyncMock(side_effect=RuntimeError("err"))
        client.get_input_entity = AsyncMock(side_effect=RuntimeError("err"))
        with pytest.raises(typer.Exit):
            _run_cli("participants", pool, cli_db, {
                "phone": _PHONE, "chat_id": "@ch", "limit": 200, "search": "",
            })
        assert "Error fetching participants" in capsys.readouterr().err

    def test_participants_no_accounts(self, cli_db, capsys):
        pool, _ = _mock_pool(clients={})
        with pytest.raises(typer.Exit):
            _run_cli("participants", pool, cli_db, {
                "phone": None, "chat_id": "@ch", "limit": 200, "search": "",
            })
        assert "No connected accounts." in capsys.readouterr().err


class TestCliRead:
    """CLI dialogs read — live history via tg_messenger (src/telegram/dm_history.py)."""

    def _client_with_history(self, messages):
        from tg_shared.auth import TelegramAuth

        pool, client = _mock_pool()
        pool._auth = TelegramAuth(12345, "fakehash")
        client.get_entity = AsyncMock(return_value=SimpleNamespace(id=1))
        client.get_input_entity = AsyncMock(return_value=SimpleNamespace(id=1))
        client.get_peer_id = AsyncMock(return_value=-100777)
        # tg-messenger 0.1.1: warm-entity resolve перед iter_messages.
        client.get_input_entity = AsyncMock(return_value=SimpleNamespace(id=1))

        def _iter_messages(peer, limit=50, offset_id=0):
            async def _gen():
                for m in messages:
                    yield m

            # floodgate 0.1.2: итератор обязан нести callable .client.
            return _FakeGatedIterator(_gen(), client)

        client.iter_messages = MagicMock(side_effect=_iter_messages)
        return pool, client

    def test_read_ok(self, cli_db, capsys):
        import datetime as dt

        msg = SimpleNamespace(
            id=5, sender_id=42, out=False, date=dt.datetime(2026, 1, 1, tzinfo=dt.timezone.utc),
            text="hello there", media=None, reply_to=None, forward=None, sender=None,
        )
        pool, _ = self._client_with_history([msg])
        _run_cli("read", pool, cli_db, {
            "phone": _PHONE, "chat_id": "@ch", "limit": 50, "offset_id": 0, "format": "text",
        })
        out = capsys.readouterr().out
        assert "hello there" in out
        assert "Total: 1 messages" in out

    def test_read_full_page_is_not_a_total(self, cli_db, capsys):
        """#1923: `Total` is the chat's count — a page that filled the limit is not it."""
        import datetime as dt

        page = [
            SimpleNamespace(
                id=i, sender_id=42, out=False, date=dt.datetime(2026, 1, 1, tzinfo=dt.timezone.utc),
                text=f"m{i}", media=None, reply_to=None, forward=None, sender=None,
            )
            for i in range(3)
        ]
        pool, _ = self._client_with_history(page)
        _run_cli("read", pool, cli_db, {
            "phone": _PHONE, "chat_id": "@ch", "limit": 3, "offset_id": 0, "format": "text",
        })
        out = capsys.readouterr().out
        assert "Total:" not in out
        assert "Read: 3 messages" in out

    @pytest.mark.parametrize("fmt", ["json", "csv"])
    def test_read_full_page_in_a_machine_format_says_so_on_stderr(self, cli_db, capsys, fmt):
        """#2345: json/csv have no `Read:`/`Total:` header — a full page is one stderr line."""
        import datetime as dt

        page = [
            SimpleNamespace(
                id=i + 1, sender_id=42, out=False, date=dt.datetime(2026, 1, 1, tzinfo=dt.timezone.utc),
                text=f"m{i}", media=None, reply_to=None, forward=None, sender=None,
            )
            for i in range(3)
        ]
        pool, _ = self._client_with_history(page)
        _run_cli("read", pool, cli_db, {
            "phone": _PHONE, "chat_id": "@ch", "limit": 3, "offset_id": 0, "format": fmt,
        })
        captured = capsys.readouterr()
        assert all(f"m{i}" in captured.out for i in range(3))
        assert captured.err.splitlines() == [
            "Warning: --limit 3 reached; the chat may have more messages "
            "(older ones: --offset-id <the oldest id shown>, or raise --limit)."
        ]

    @pytest.mark.parametrize("fmt", ["json", "csv"])
    def test_read_short_page_in_a_machine_format_says_nothing(self, cli_db, capsys, fmt):
        """A page that came back short is the whole history: no line, as the text mode's `Total:`."""
        import datetime as dt

        msg = SimpleNamespace(
            id=5, sender_id=42, out=False, date=dt.datetime(2026, 1, 1, tzinfo=dt.timezone.utc),
            text="hello there", media=None, reply_to=None, forward=None, sender=None,
        )
        pool, _ = self._client_with_history([msg])
        _run_cli("read", pool, cli_db, {
            "phone": _PHONE, "chat_id": "@ch", "limit": 3, "offset_id": 0, "format": fmt,
        })
        captured = capsys.readouterr()
        assert "hello there" in captured.out
        assert captured.err == ""

    def test_read_json_format(self, cli_db, capsys):
        import datetime as dt

        msg = SimpleNamespace(
            id=5, sender_id=42, out=True, date=dt.datetime(2026, 1, 1, tzinfo=dt.timezone.utc),
            text="hi", media=None, reply_to=None, forward=None, sender=None,
        )
        pool, _ = self._client_with_history([msg])
        _run_cli("read", pool, cli_db, {
            "phone": _PHONE, "chat_id": "@ch", "limit": 50, "offset_id": 0, "format": "json",
        })
        import json as json_mod
        items = json_mod.loads(capsys.readouterr().out)
        assert items == [{
            "id": 5, "sender_id": 42, "sender_name": None, "out": True,
            "date": "2026-01-01T00:00:00+00:00", "text": "hi",
            "media_type": None, "reply_to_id": None, "is_forward": False,
            # The chat the read addressed (#2360): the marked id the client answers
            # and its class — the double's id is no `-100…` channel id — with no
            # title at hand: the entity is no Telegram peer and no dialog is cached.
            "dialog_id": -100777, "dialog_type": "group", "dialog_title": None,
            # The album the message belongs to (#2343); none for a single message.
            "grouped_id": None,
        }]

    def test_read_json_names_the_album_of_the_messages(self, cli_db, capsys):
        """#2343: the album id is read off the Telethon message — tg_messenger's
        `Message` keeps none — so the photos of an album answer one `grouped_id`
        and a single photo none, oldest first like the page."""
        import datetime as dt

        album = 5900000001
        photos = [
            SimpleNamespace(
                id=i, sender_id=42, out=False, date=dt.datetime(2026, 1, 1, tzinfo=dt.timezone.utc),
                text=None, media=object(), photo=object(), reply_to=None, forward=None,
                sender=None, grouped_id=album,
            )
            for i in (7, 6, 5)
        ]
        single = SimpleNamespace(
            id=4, sender_id=42, out=False, date=dt.datetime(2026, 1, 1, tzinfo=dt.timezone.utc),
            text=None, media=object(), photo=object(), reply_to=None, forward=None,
            sender=None, grouped_id=None,
        )
        pool, _ = self._client_with_history([*photos, single])
        _run_cli("read", pool, cli_db, {
            "phone": _PHONE, "chat_id": "@ch", "limit": 50, "offset_id": 0, "format": "json",
        })

        items = json.loads(capsys.readouterr().out)
        assert [(item["id"], item["media_type"], item["grouped_id"]) for item in items] == [
            (4, "photo", None), (5, "photo", album), (6, "photo", album), (7, "photo", album),
        ]
        assert [list(item)[-1] for item in items] == ["grouped_id"] * 4

    def test_read_no_accounts(self, cli_db, capsys):
        pool, _ = _mock_pool(clients={})
        with pytest.raises(typer.Exit):
            _run_cli("read", pool, cli_db, {
                "phone": None, "chat_id": "@ch", "limit": 50, "offset_id": 0, "format": "text",
            })
        assert "No connected accounts." in capsys.readouterr().err

    def test_read_error(self, cli_db, capsys):
        from tg_shared.auth import TelegramAuth

        pool, client = _mock_pool()
        pool._auth = TelegramAuth(12345, "fakehash")
        client.get_entity = AsyncMock(side_effect=RuntimeError("boom"))
        client.get_input_entity = AsyncMock(side_effect=RuntimeError("boom"))
        with pytest.raises(typer.Exit):
            _run_cli("read", pool, cli_db, {
                "phone": _PHONE, "chat_id": "@ch", "limit": 50, "offset_id": 0, "format": "text",
            })
        assert "Error reading history" in capsys.readouterr().err

    def _pool_with_dialog_funnel(self, messages):
        """The read harness with the pool's numeric funnel explicit, as the real pool's
        is: it records the dialog id the action funnel is asked for."""
        pool, _client = self._client_with_history(messages)
        entity = SimpleNamespace(id=1)
        pool.resolve_dialog_entity = AsyncMock(return_value=entity)
        pool.resolve_entity_with_warm = AsyncMock(return_value=entity)
        return pool

    def _read(self, pool, cli_db, chat_id):
        _run_cli("read", pool, cli_db, {
            "phone": _PHONE, "chat_id": chat_id, "limit": 50, "offset_id": 0, "format": "text",
        })

    def test_read_a_stored_channel_pk_reads_that_channel(self, cli_db, capsys):
        """#2359: `dialogs read <pk>` — the local pk of a stored channel row — reads that
        channel: its action funnel is handed the row's channel id, the one `dialogs read
        <channel id>` reads. The pk used to go in as a bare id, tried as `PeerChannel(pk)`
        and then as `PeerUser(pk)`."""
        import datetime as dt

        from tg_agent.models import Channel

        msg = SimpleNamespace(
            id=5, sender_id=42, out=False, date=dt.datetime(2026, 1, 1, tzinfo=dt.timezone.utc),
            text="hello there", media=None, reply_to=None, forward=None, sender=None,
        )
        pool = self._pool_with_dialog_funnel([msg])
        pk = asyncio.run(cli_db.add_channel(Channel(channel_id=1900000107, title="PkCh")))
        assert pk != 1900000107

        self._read(pool, cli_db, str(pk))

        assert pool.resolve_dialog_entity.await_args.args[2] == 1900000107
        assert "hello there" in capsys.readouterr().out

    def test_read_a_stored_username_is_resolved_live(self, cli_db, capsys):
        """#2359: the name branch of the stored-channel lookup. `dialogs read @name` with a
        stored row answering that name asks the pool for the string as given — a stored
        username may be stale, and the row stands in for a number alone."""
        import datetime as dt

        from tg_agent.models import Channel

        msg = SimpleNamespace(
            id=5, sender_id=42, out=False, date=dt.datetime(2026, 1, 1, tzinfo=dt.timezone.utc),
            text="hello there", media=None, reply_to=None, forward=None, sender=None,
        )
        pool = self._pool_with_dialog_funnel([msg])
        asyncio.run(
            cli_db.add_channel(Channel(channel_id=1900000107, title="PkCh", username="pkch"))
        )

        self._read(pool, cli_db, "@pkch")

        pool.resolve_dialog_entity.assert_not_awaited()
        assert pool.resolve_entity_with_warm.await_args.args[2] == "@pkch"
        assert "hello there" in capsys.readouterr().out


class TestCliExportHistory:
    """CLI dialogs export-history over the real read seam (#2064).

    Only the Telethon iterator is synthetic. Everything downstream is real:
    TelegramActionService, read_dialog_history and tg_messenger's ``history()``,
    which hands a page back oldest first.
    """

    def _pool_over_history(self, total, *, flood_on_call=None, albums=None):
        """A pool whose client serves a Telegram-faithful history:
        ``iter_messages`` yields newest→oldest, at most ``limit`` a page,
        strictly below the exclusive ``offset_id``. ``albums`` is ``{message
        id: album id}`` — the ``grouped_id`` an album's photos share (#2343).
        Returns the pool and the list every requested ``offset_id`` lands in."""
        from tg_shared.auth import TelegramAuth

        pool, client = _mock_pool()
        pool._auth = TelegramAuth(12345, "fakehash")
        # Telethon's own marking turns the peer into the dialog id (-100<bare>).
        peer = PeerChannel(777)
        client.get_entity = AsyncMock(return_value=peer)
        client.get_input_entity = AsyncMock(return_value=peer)
        client.get_peer_id = AsyncMock(side_effect=get_peer_id)
        albums = albums or {}
        messages = [
            SimpleNamespace(
                id=i, sender_id=42, out=False,
                date=datetime(2026, 1, 1, tzinfo=timezone.utc),
                text=f"m{i}", media=None, reply_to=None, forward=None, sender=None,
                grouped_id=albums.get(i),
            )
            for i in range(total, 0, -1)
        ]
        offsets: list[int] = []

        def _iter_messages(peer, limit=50, offset_id=0):
            offsets.append(offset_id)
            flood = FloodWaitError(request=None, capture=68) if len(offsets) == flood_on_call else None

            async def _gen():
                if flood is not None:
                    raise flood
                older = (m for m in messages if not offset_id or m.id < offset_id)
                for message in islice(older, limit):
                    yield message

            return _FakeGatedIterator(_gen(), client)

        client.iter_messages = MagicMock(side_effect=_iter_messages)
        return pool, offsets

    def _export(self, pool, cli_db, out, limit=None, chat="@ch"):
        _run_cli("export-history", pool, cli_db, {
            "phone": _PHONE, "chat_ids": chat, "output": str(out),
            "limit": limit, "offset_date": None, "resume": True, "topic_id": None,
        })

    @staticmethod
    def _exported_ids(out):
        chats = json.loads(out.read_text(encoding="utf-8"))["chats"]
        return [record["id"] for record in chats["-1000000000777"]["messages"]]

    def test_each_page_is_read_once(self, cli_db, tmp_path, capsys):
        """130 messages are two reads and 130 rows. The walk used to page from
        the newest id of a page it got oldest first: 32 reads, 3199 rows."""
        pool, offsets = self._pool_over_history(130)
        out = tmp_path / "history.json"

        self._export(pool, cli_db, out)

        assert offsets == [0, 31]
        assert self._exported_ids(out) == list(range(130, 0, -1))
        assert "skipped 0 (already exported), 130 messages" in capsys.readouterr().out

    def test_limit_counts_the_newest_messages(self, cli_db, tmp_path):
        """`--limit 110` is the 110 newest messages of 250 — not 110 rows of
        which nine were doubles (#2064)."""
        pool, offsets = self._pool_over_history(250)
        out = tmp_path / "limited.json"

        self._export(pool, cli_db, out, limit=110)

        assert offsets == [0, 151]
        assert self._exported_ids(out) == list(range(250, 140, -1))

    def test_resume_of_the_bare_id_reads_no_page(self, cli_db, tmp_path, capsys):
        """#2081: the read answers the marked id, and that is the file's key;
        the bare id that was asked for finds it without a page."""
        pool, offsets = self._pool_over_history(3)
        out = tmp_path / "resumed.json"

        self._export(pool, cli_db, out, chat="777")
        self._export(pool, cli_db, out, chat="777")

        assert offsets == [0]
        assert "skipped 1 (already exported), 0 messages" in capsys.readouterr().out

    def test_a_wider_limit_reads_the_chat_again(self, cli_db, tmp_path, capsys):
        """#2346: the file holds the chat read with `--limit 5`; `--limit 100`
        asks for what that entry does not cover — the chat is read again and
        the file holds the whole history. The same request once more is
        skipped without a page."""
        pool, offsets = self._pool_over_history(12)
        out = tmp_path / "history.json"

        self._export(pool, cli_db, out, limit=5, chat="777")
        self._export(pool, cli_db, out, limit=100, chat="777")

        assert offsets == [0, 0]
        assert self._exported_ids(out) == list(range(12, 0, -1))
        assert "Exported 1 chat(s), skipped 0 (already exported), 12 messages" in capsys.readouterr().out

        self._export(pool, cli_db, out, limit=100, chat="777")

        assert offsets == [0, 0]
        assert "skipped 1 (already exported), 0 messages" in capsys.readouterr().out

    def test_the_export_keeps_an_album_together(self, cli_db, tmp_path, capsys):
        """#2343: the photos of an album are written with the `grouped_id` they
        share — the last field of a record — and a single post with none, so the
        file no longer lists three photos of one album as unrelated single photos."""
        album = 5900000001
        pool, _ = self._pool_over_history(5, albums={3: album, 4: album, 5: album})
        out = tmp_path / "album.json"

        self._export(pool, cli_db, out)

        records = json.loads(out.read_text(encoding="utf-8"))["chats"]["-1000000000777"]["messages"]
        assert [(record["id"], record["grouped_id"]) for record in records] == [
            (5, album), (4, album), (3, album), (2, None), (1, None),
        ]
        assert [list(record)[-1] for record in records] == ["grouped_id"] * 5
        assert "5 messages" in capsys.readouterr().out

    def test_blocking_flood_on_a_later_page_fails_the_export(self, cli_db, tmp_path, capsys):
        """A 68 s FloodWait ends the export with exit 1 after the refused
        request — nothing is retried or worked around, and the chat is not
        left in the file as exported."""
        pool, offsets = self._pool_over_history(130, flood_on_call=2)
        out = tmp_path / "flooded.json"

        with pytest.raises(typer.Exit):
            self._export(pool, cli_db, out)

        err = capsys.readouterr().err
        assert len(offsets) == 2
        assert "Error exporting history:" in err
        assert "flood wait 68s" in err
        assert not out.exists()


def _live_topic(topic_id: int) -> types.ForumTopic:
    """A topic as ``messages.getForumTopicsByID`` answers a live one."""
    return types.ForumTopic(
        id=topic_id,
        date=datetime(2026, 1, 1, tzinfo=timezone.utc),
        peer=types.PeerChannel(777),
        title="Announcements",
        icon_color=0,
        top_message=topic_id,
        read_inbox_max_id=0,
        read_outbox_max_id=0,
        unread_count=0,
        unread_mentions_count=0,
        unread_reactions_count=0,
        unread_poll_votes_count=0,
        from_id=types.PeerUser(42),
        notify_settings=types.PeerNotifySettings(),
    )


def _forum_topics(*topics: Any) -> types.messages.ForumTopics:
    return types.messages.ForumTopics(
        topics=list(topics), messages=[], chats=[], users=[], pts=0, count=len(topics)
    )


#: The dialog id Telethon's own marking gives ``PeerChannel(777)``.
_FORUM = "-1000000000777"


def _pool_over_forum(threads=None, *, lookup=None, phone: str | None = _PHONE, albums=None):
    """A pool whose one account reaches Telegram through a real transport
    session (#2284).

    ``threads`` is ``{topic id: [message ids, newest first]}``, the key
    ``None`` being the chat's own history; ``lookup`` answers the topic lookup
    (a live topic for every id unless given one); ``phone`` is what the session
    is bound to; ``albums`` is ``{message id: album id}`` — the ``grouped_id``
    an album's photos share (#2343). Synthetic: the Telethon iterator and the
    client's raw call. Returns the pool and what was asked of the client —
    ``pages``: the ``(offset_id, topic id)`` of every page; ``lookups``: the
    topic ids of every lookup; ``others``: the type of every other request.
    """
    from tg_shared.auth import TelegramAuth

    pool, client = _mock_pool()
    pool._auth = TelegramAuth(12345, "fakehash")
    peer = PeerChannel(777)
    client.get_entity = AsyncMock(return_value=peer)
    client.get_input_entity = AsyncMock(return_value=peer)
    client.get_peer_id = AsyncMock(side_effect=get_peer_id)
    albums = albums or {}
    pages: list[tuple[int, int | None]] = []
    lookups: list[list[int]] = []
    others: list[str] = []

    def _iter_messages(peer, limit=50, offset_id=0, reply_to=None):
        pages.append((offset_id, reply_to))
        thread = (threads or {}).get(reply_to, [])

        async def _gen():
            older = (
                message_id for message_id in thread if not offset_id or message_id < offset_id
            )
            for message_id in islice(older, limit):
                yield SimpleNamespace(
                    id=message_id, sender_id=42, out=False,
                    date=datetime(2026, 1, 1, tzinfo=timezone.utc),
                    text=f"m{message_id}", media=None, reply_to=None, forward=None, sender=None,
                    grouped_id=albums.get(message_id),
                )

        return _FakeGatedIterator(_gen(), client)

    def _answer(request):
        if not isinstance(request, functions.messages.GetForumTopicsByIDRequest):
            others.append(type(request).__name__)
            raise AssertionError(f"unexpected request {type(request).__name__}")
        lookups.append(list(request.topics))
        if lookup is not None:
            return lookup(request)
        return _forum_topics(*(_live_topic(topic_id) for topic_id in request.topics))

    client.iter_messages = MagicMock(side_effect=_iter_messages)
    client.side_effect = _answer
    session = TelegramTransportSession(client, phone=phone, pool=pool)
    pool.get_native_client_by_phone = AsyncMock(return_value=(session, _PHONE))
    return pool, pages, lookups, others


class TestCliExportHistoryTopic:
    """CLI dialogs export-history --topic-id over the real seams (#2284).

    Synthetic: the Telethon iterator and the client's raw call. Real: the
    transport session (the page stream and ``messages.getForumTopicsByID``),
    TelegramActionService, read_dialog_history, tg_messenger's iterator gate
    and the export.
    """

    #: Two topics of the forum, their posts interlaced in the chat's ids.
    _THREADS = {11: [30, 10], 22: [29, 11], None: [30, 29, 11, 10]}

    def _export(self, pool, cli_db, out, topic_id):
        _run_cli("export-history", pool, cli_db, {
            "phone": _PHONE, "chat_ids": _FORUM, "output": str(out),
            "limit": None, "offset_date": None, "resume": True, "topic_id": topic_id,
        })

    @staticmethod
    def _exported(out) -> dict:
        return {
            topic: [record["id"] for record in entry["messages"]]
            for topic, entry in json.loads(out.read_text(encoding="utf-8"))["topics"][_FORUM].items()
        }

    def test_the_export_reads_the_thread_alone_and_confirms_the_topic(self, cli_db, tmp_path, capsys):
        pool, pages, lookups, others = _pool_over_forum(self._THREADS)
        out = tmp_path / "topic.json"

        self._export(pool, cli_db, out, 11)

        assert self._exported(out) == {"11": [30, 10]}
        assert pages == [(0, 11)]
        assert lookups == [[11]]
        assert others == []
        assert "Exported 1 topic(s), skipped 0 (already exported), 2 messages" in capsys.readouterr().out

    def test_an_album_in_the_topic_keeps_its_album_id(self, cli_db, tmp_path, capsys):
        """#2343: the topic read names the album like the chat read — the photos
        of one album in the thread share their `grouped_id` in the file."""
        album = 5900000001
        pool, _, _, _ = _pool_over_forum({11: [30, 21, 20, 10]}, albums={20: album, 21: album})
        out = tmp_path / "topic-album.json"

        self._export(pool, cli_db, out, 11)

        records = json.loads(out.read_text(encoding="utf-8"))["topics"][_FORUM]["11"]["messages"]
        assert [(record["id"], record["grouped_id"]) for record in records] == [
            (30, None), (21, album), (20, album), (10, None),
        ]

    def test_a_long_topic_is_paged_on_its_own_thread(self, cli_db, tmp_path):
        """250 posts of one topic with another topic's posts between them in the
        chat's ids: three pages, each asked of the topic below the smallest id
        of the page before — no gap and no double where the pages meet, and
        none of the other topic's posts."""
        threads = {
            11: list(range(500, 0, -2)), 22: list(range(499, 0, -2)), None: list(range(500, 0, -1)),
        }
        pool, pages, lookups, others = _pool_over_forum(threads)
        out = tmp_path / "long.json"

        self._export(pool, cli_db, out, 11)

        assert self._exported(out) == {"11": list(range(500, 0, -2))}
        assert pages == [(0, 11), (302, 11), (102, 11)]
        assert (lookups, others) == ([[11]], [])

    def test_a_missing_topic_fails_the_export_and_writes_nothing(self, cli_db, tmp_path, capsys):
        """The page of the missing id came back — empty, and of the thread
        alone. The lookup is what refuses it: exit 1, the reason on stderr, no
        file, and never a page of the chat."""
        pool, pages, lookups, _ = _pool_over_forum(
            self._THREADS, lookup=lambda request: _forum_topics(types.ForumTopicDeleted(id=11))
        )
        out = tmp_path / "missing.json"

        with pytest.raises(typer.Exit) as excinfo:
            self._export(pool, cli_db, out, 11)

        assert excinfo.value.exit_code == 1
        captured = capsys.readouterr()
        assert f"Topic 11 of {_FORUM} is not a forum topic" in captured.err
        assert "it was not exported" in captured.err
        assert captured.out == ""
        assert not out.exists()
        assert (pages, lookups) == ([(0, 11)], [[11]])

    def test_each_topic_of_the_chat_resumes_on_its_own(self, cli_db, tmp_path, capsys):
        """Topic 11, then 22 into the same file, then both again: each keeps
        its posts and each re-run is skipped with no page and no lookup."""
        pool, pages, lookups, _ = _pool_over_forum(self._THREADS)
        out = tmp_path / "forum.json"

        for topic_id in (11, 22, 11, 22):
            self._export(pool, cli_db, out, topic_id)

        assert self._exported(out) == {"11": [30, 10], "22": [29, 11]}
        assert pages == [(0, 11), (0, 22)]
        assert lookups == [[11], [22]]
        assert capsys.readouterr().out.count("skipped 1 (already exported), 0 messages") == 2


class TestForumTopicLookup:
    """``TelegramActionService.get_forum_topic`` (#2284): the export's check that
    the id it was asked for is a live topic of the chat — one
    ``messages.getForumTopicsByID``, and only a live ``ForumTopic`` passes."""

    async def test_a_live_topic_passes_on_one_request(self):
        pool, _, lookups, others = _pool_over_forum()

        result = await TelegramActionService(pool).get_forum_topic(
            phone=_PHONE, chat_id=_FORUM, topic_id=11
        )

        assert result.phone == _PHONE
        assert (lookups, others) == ([[11]], [])

    @pytest.mark.parametrize(
        "answer",
        [
            lambda request: _forum_topics(types.ForumTopicDeleted(id=request.topics[0])),
            lambda request: _forum_topics(),
            lambda request: _forum_topics(_live_topic(request.topics[0] + 11)),
        ],
        ids=["deleted", "absent", "another-topic"],
    )
    async def test_no_live_topic_of_that_id_in_the_answer_is_not_found(self, answer):
        """Deleted, not carried at all, or another topic's record in its place:
        only the live topic of the id asked for confirms it."""
        pool, _, lookups, _ = _pool_over_forum(lookup=answer)

        with pytest.raises(TelegramActionTopicNotFoundError) as caught:
            await TelegramActionService(pool).get_forum_topic(
                phone=_PHONE, chat_id=_FORUM, topic_id=11
            )

        assert (caught.value.chat_id, caught.value.topic_id) == (_FORUM, 11)
        assert "Topic 11" in str(caught.value) and "it was not exported" in str(caught.value)
        assert lookups == [[11]]

    @pytest.mark.parametrize(
        "refusal",
        [errors.MsgIdInvalidError, errors.ChannelPrivateError],
        ids=["no-such-id", "chat-not-readable"],
    )
    async def test_telegrams_refusal_of_the_lookup_is_not_found_naming_it(self, refusal):
        def _refuse(request):
            raise refusal(request=request)

        pool, _, lookups, _ = _pool_over_forum(lookup=_refuse)

        with pytest.raises(TelegramActionTopicNotFoundError) as caught:
            await TelegramActionService(pool).get_forum_topic(
                phone=_PHONE, chat_id=_FORUM, topic_id=11
            )

        assert type(caught.value.__cause__) is refusal
        assert "Telegram refused the lookup" in str(caught.value)
        assert lookups == [[11]]

    @pytest.mark.parametrize(
        ("make", "expected", "bound"),
        [
            (lambda request: FloodWaitError(request=request, capture=68), HandledFloodWaitError, True),
            (lambda request: FloodWaitError(request=request, capture=68), FloodWaitError, False),
            (lambda request: errors.RpcCallFailError(request=request), errors.RpcCallFailError, True),
        ],
        ids=["flood-wait", "raw-flood-wait", "server-error"],
    )
    async def test_what_telegram_did_not_answer_is_no_verdict(self, make, expected, bound):
        """A wait or a failing server says nothing about the topic: it passes
        as itself (a phone-bound session translates the wait), never as found
        and never as missing."""

        def _raise(request):
            raise make(request)

        pool, _, lookups, _ = _pool_over_forum(lookup=_raise, phone=_PHONE if bound else None)

        with pytest.raises(expected):
            await TelegramActionService(pool).get_forum_topic(
                phone=_PHONE, chat_id=_FORUM, topic_id=11
            )

        assert lookups == [[11]]


class TestCliEditAdmin:
    """CLI dialogs edit-admin."""

    def test_edit_admin_ok(self, cli_db, capsys):
        pool, client = _mock_pool()
        client.get_entity = AsyncMock(return_value=SimpleNamespace(id=1))
        client.get_input_entity = AsyncMock(return_value=SimpleNamespace(id=1))
        client.edit_admin = AsyncMock()
        _run_cli("edit-admin", pool, cli_db, {
            "phone": _PHONE, "chat_id": "@ch", "user_id": "@u", "is_admin": True, "title": "Boss", "yes": True,
        })
        assert "Admin rights updated" in capsys.readouterr().out

    def test_edit_admin_abort(self, cli_db, capsys):
        pool, _ = _mock_pool()
        with patch("builtins.input", return_value="n"):
            _run_cli("edit-admin", pool, cli_db, {
                "phone": _PHONE, "chat_id": "@ch", "user_id": "@u", "is_admin": True, "title": None, "yes": False,
            })
        assert "Aborted." in capsys.readouterr().out

    def test_edit_admin_error(self, cli_db, capsys):
        pool, client = _mock_pool()
        client.get_entity = AsyncMock(side_effect=RuntimeError("err"))
        client.get_input_entity = AsyncMock(side_effect=RuntimeError("err"))
        with pytest.raises(typer.Exit):
            _run_cli("edit-admin", pool, cli_db, {
                "phone": _PHONE, "chat_id": "@ch", "user_id": "@u", "is_admin": True, "title": None, "yes": True,
            })
        assert "Error editing admin" in capsys.readouterr().err


class TestCliEditPermissions:
    """CLI dialogs edit-permissions."""

    def test_edit_permissions_ok(self, cli_db, capsys):
        pool, client = _mock_pool()
        client.get_entity = AsyncMock(return_value=SimpleNamespace(id=1))
        client.get_input_entity = AsyncMock(return_value=SimpleNamespace(id=1))
        client.edit_permissions = AsyncMock()
        _run_cli("edit-permissions", pool, cli_db, {
            "phone": _PHONE, "chat_id": "@ch", "user_id": "@u",
            "send_messages": "true", "send_media": None, "until_date": None, "yes": True,
        })
        assert "Permissions updated" in capsys.readouterr().out

    def test_edit_permissions_no_flags(self, cli_db, capsys):
        pool, _ = _mock_pool()
        with pytest.raises(typer.Exit):
            _run_cli("edit-permissions", pool, cli_db, {
                "phone": _PHONE, "chat_id": "@ch", "user_id": "@u",
                "send_messages": None, "send_media": None, "until_date": None, "yes": True,
            })
        assert "specify at least one flag" in capsys.readouterr().err

    def test_edit_permissions_with_until_date(self, cli_db, capsys):
        pool, client = _mock_pool()
        client.get_entity = AsyncMock(return_value=SimpleNamespace(id=1))
        client.get_input_entity = AsyncMock(return_value=SimpleNamespace(id=1))
        client.edit_permissions = AsyncMock()
        _run_cli("edit-permissions", pool, cli_db, {
            "phone": _PHONE, "chat_id": "@ch", "user_id": "@u",
            "send_messages": "true", "send_media": "false", "until_date": "2025-12-31", "yes": True,
        })
        assert "Permissions updated" in capsys.readouterr().out

    def test_edit_permissions_error(self, cli_db, capsys):
        pool, client = _mock_pool()
        client.get_entity = AsyncMock(side_effect=RuntimeError("err"))
        client.get_input_entity = AsyncMock(side_effect=RuntimeError("err"))
        with pytest.raises(typer.Exit):
            _run_cli("edit-permissions", pool, cli_db, {
                "phone": _PHONE, "chat_id": "@ch", "user_id": "@u",
                "send_messages": "true", "send_media": None, "until_date": None, "yes": True,
            })
        assert "Error editing permissions" in capsys.readouterr().err


class TestCliKick:
    """CLI dialogs kick."""

    def test_kick_ok(self, cli_db, capsys):
        pool, client = _mock_pool()
        client.get_entity = AsyncMock(return_value=SimpleNamespace(id=1))
        client.get_input_entity = AsyncMock(return_value=SimpleNamespace(id=1))
        client.kick_participant = AsyncMock()
        _run_cli("kick", pool, cli_db, {
            "phone": _PHONE, "chat_id": "@ch", "user_id": "@u", "yes": True,
        })
        assert "kicked" in capsys.readouterr().out

    def test_kick_abort(self, cli_db, capsys):
        pool, _ = _mock_pool()
        with patch("builtins.input", return_value="n"):
            _run_cli("kick", pool, cli_db, {
                "phone": _PHONE, "chat_id": "@ch", "user_id": "@u", "yes": False,
            })
        assert "Aborted." in capsys.readouterr().out

    def test_kick_error(self, cli_db, capsys):
        pool, client = _mock_pool()
        client.get_entity = AsyncMock(side_effect=RuntimeError("err"))
        client.get_input_entity = AsyncMock(side_effect=RuntimeError("err"))
        with pytest.raises(typer.Exit):
            _run_cli("kick", pool, cli_db, {
                "phone": _PHONE, "chat_id": "@ch", "user_id": "@u", "yes": True,
            })
        assert "Error kicking" in capsys.readouterr().err


class TestCliArchiveUnarchiveMarkRead:
    """CLI dialogs archive, unarchive, mark-read."""

    def test_archive_ok(self, cli_db, capsys):
        pool, client = _mock_pool()
        client.get_entity = AsyncMock(return_value=SimpleNamespace(id=1))
        client.get_input_entity = AsyncMock(return_value=SimpleNamespace(id=1))
        client.edit_folder = AsyncMock()
        _run_cli("archive", pool, cli_db, {"phone": _PHONE, "chat_id": "@ch"})
        assert "archived" in capsys.readouterr().out

    def test_archive_error(self, cli_db, capsys):
        pool, client = _mock_pool()
        client.get_entity = AsyncMock(side_effect=RuntimeError("err"))
        client.get_input_entity = AsyncMock(side_effect=RuntimeError("err"))
        with pytest.raises(typer.Exit):
            _run_cli("archive", pool, cli_db, {"phone": _PHONE, "chat_id": "@ch"})
        assert "Error archiving" in capsys.readouterr().err

    def test_archive_no_accounts(self, cli_db, capsys):
        pool, _ = _mock_pool(clients={})
        with pytest.raises(typer.Exit):
            _run_cli("archive", pool, cli_db, {"phone": None, "chat_id": "@ch"})
        assert "No connected accounts." in capsys.readouterr().err

    def test_archive_client_unavailable(self, cli_db, capsys):
        pool, _ = _mock_pool()
        pool.get_native_client_by_phone = AsyncMock(return_value=None)
        with pytest.raises(typer.Exit):
            _run_cli("archive", pool, cli_db, {"phone": _PHONE, "chat_id": "@ch"})
        assert "unavailable" in capsys.readouterr().err

    def test_unarchive_ok(self, cli_db, capsys):
        pool, client = _mock_pool()
        client.get_entity = AsyncMock(return_value=SimpleNamespace(id=1))
        client.get_input_entity = AsyncMock(return_value=SimpleNamespace(id=1))
        client.edit_folder = AsyncMock()
        _run_cli("unarchive", pool, cli_db, {"phone": _PHONE, "chat_id": "@ch"})
        assert "unarchived" in capsys.readouterr().out

    def test_unarchive_error(self, cli_db, capsys):
        pool, client = _mock_pool()
        client.get_entity = AsyncMock(side_effect=RuntimeError("err"))
        client.get_input_entity = AsyncMock(side_effect=RuntimeError("err"))
        with pytest.raises(typer.Exit):
            _run_cli("unarchive", pool, cli_db, {"phone": _PHONE, "chat_id": "@ch"})
        assert "Error unarchiving" in capsys.readouterr().err

    def test_mark_read_ok(self, cli_db, capsys):
        pool, client = _mock_pool()
        client.get_entity = AsyncMock(return_value=SimpleNamespace(id=1))
        client.get_input_entity = AsyncMock(return_value=SimpleNamespace(id=1))
        client.send_read_acknowledge = AsyncMock()
        _run_cli("mark-read", pool, cli_db, {"phone": _PHONE, "chat_id": "@ch", "max_id": None})
        assert "marked as read" in capsys.readouterr().out

    def test_mark_read_with_max_id(self, cli_db, capsys):
        pool, client = _mock_pool()
        client.get_entity = AsyncMock(return_value=SimpleNamespace(id=1))
        client.get_input_entity = AsyncMock(return_value=SimpleNamespace(id=1))
        client.send_read_acknowledge = AsyncMock()
        _run_cli("mark-read", pool, cli_db, {"phone": _PHONE, "chat_id": "@ch", "max_id": 100})
        assert "marked as read" in capsys.readouterr().out

    def test_mark_read_error(self, cli_db, capsys):
        pool, client = _mock_pool()
        client.get_entity = AsyncMock(side_effect=RuntimeError("err"))
        client.get_input_entity = AsyncMock(side_effect=RuntimeError("err"))
        with pytest.raises(typer.Exit):
            _run_cli("mark-read", pool, cli_db, {"phone": _PHONE, "chat_id": "@ch", "max_id": None})
        assert "Error marking" in capsys.readouterr().err

    def test_react_missing_emoji_exits_nonzero(self, cli_db, capsys):
        pool, _ = _mock_pool()
        with pytest.raises(typer.Exit) as exc_info:
            _run_cli(
                "react",
                pool,
                cli_db,
                {"phone": _PHONE, "chat_id": "@ch", "message_id": 1, "emoji": None, "clear": False, "yes": True},
            )
        assert exc_info.value.exit_code == 1
        assert "emoji is required unless --clear is used" in capsys.readouterr().err

    def test_press_ok(self, cli_db, capsys):
        from telethon.tl.types import (
            InlineButtonTypeCallback,
            InlineButtonTypeUrl,
            KeyboardInlineButton,
            KeyboardInlineButtonRow,
            ReplyInlineMarkup,
        )

        pool, client = _mock_pool()
        client.get_input_entity = AsyncMock(return_value=SimpleNamespace(id=1))
        markup = ReplyInlineMarkup(rows=[KeyboardInlineButtonRow(buttons=[
            KeyboardInlineButton("Я не бот!", InlineButtonTypeCallback(b"yes")),
            KeyboardInlineButton("Правила", InlineButtonTypeUrl(url="https://t.me/x")),
        ])])

        async def _iter_messages(entity, ids=None, **_kwargs):
            yield SimpleNamespace(id=501, reply_markup=markup)

        client.iter_messages = _iter_messages
        client.press_callback_button = AsyncMock()
        _run_cli("press", pool, cli_db, {
            "phone": _PHONE, "chat_id": "@ch", "message_id": 501, "text": "не бот", "yes": True,
        })
        assert "Pressed 'Я не бот!'" in capsys.readouterr().out
        client.press_callback_button.assert_awaited_once_with(SimpleNamespace(id=1), 501, b"yes")

    def test_press_without_a_match_exits_nonzero(self, cli_db, capsys):
        from telethon.tl.types import (
            InlineButtonTypeCallback,
            KeyboardInlineButton,
            KeyboardInlineButtonRow,
            ReplyInlineMarkup,
        )

        pool, client = _mock_pool()
        client.get_input_entity = AsyncMock(return_value=SimpleNamespace(id=1))
        markup = ReplyInlineMarkup(rows=[KeyboardInlineButtonRow(buttons=[
            KeyboardInlineButton("Подтвердить", InlineButtonTypeCallback(b"ok")),
        ])])

        async def _iter_messages(entity, ids=None, **_kwargs):
            yield SimpleNamespace(id=501, reply_markup=markup)

        client.iter_messages = _iter_messages
        client.press_callback_button = AsyncMock()
        with pytest.raises(typer.Exit):
            _run_cli("press", pool, cli_db, {
                "phone": _PHONE, "chat_id": "@ch", "message_id": 501, "text": "не бот", "yes": True,
            })
        err = capsys.readouterr().err
        assert "no callback button matching" in err and "Подтвердить" in err
        client.press_callback_button.assert_not_awaited()

    def test_press_of_a_challenge_whose_row_the_database_refused_keeps_its_line_and_exits_nonzero(
        self, cli_db, capsys
    ):
        """(#2297) #2173 for the row of a manual press: the press went out — its line
        stays on stdout — the record it could not keep is named on stderr, and the exit
        code is not a clean one's; nothing says the press is missing."""
        from telethon.tl.types import (
            InlineButtonTypeCallback,
            KeyboardInlineButton,
            KeyboardInlineButtonRow,
            ReplyInlineMarkup,
        )

        marked = int(f"-100{2000000001}")  # the journal stores a chat id marked
        asyncio.run(cli_db.repos.join_log.record(phone=_PHONE, chat_id=marked, event="joined"))
        asyncio.run(cli_db.repos.join_log.record(
            phone=_PHONE, chat_id=marked, event="challenge", bot_username="@keeper_bot", message_id=501,
        ))
        pool, client = _mock_pool()
        client.get_input_entity = AsyncMock(return_value=PeerChannel(2000000001))
        markup = ReplyInlineMarkup(rows=[KeyboardInlineButtonRow(buttons=[
            KeyboardInlineButton("Я не бот!", InlineButtonTypeCallback(b"yes")),
        ])])

        async def _iter_messages(entity, ids=None, **_kwargs):
            yield SimpleNamespace(id=501, reply_markup=markup)

        client.iter_messages = _iter_messages
        client.press_callback_button = AsyncMock()
        record = cli_db.repos.join_log.record

        async def _refuse_pressed(**fields):
            if fields["event"] == "pressed":
                raise RuntimeError("disk full")
            return await record(**fields)

        with patch.object(cli_db.repos.join_log, "record", side_effect=_refuse_pressed):
            with pytest.raises(typer.Exit) as exc_info:
                _run_cli("press", pool, cli_db, {
                    "phone": _PHONE, "chat_id": "@ch", "message_id": 501, "text": "не бот", "yes": True,
                })
        out, err = capsys.readouterr()
        assert exc_info.value.exit_code == 1
        assert "Pressed 'Я не бот!'" in out
        assert "was pressed" in err and "disk full" in err
        assert "not pressed automatically" not in err


class TestCliTopics:
    """CLI dialogs topics."""

    def test_topics_from_pool(self, cli_db, capsys):
        topics = [{"id": 1, "title": "General", "icon_emoji_id": None, "date": "2025-01-01"}]
        pool, _ = _mock_pool(get_forum_topics=topics)
        _run_cli("topics", pool, cli_db, {"channel_id": -100111})
        out = capsys.readouterr().out
        assert "General" in out

    def test_topics_from_db_fallback(self, cli_db, capsys):
        pool, _ = _mock_pool(get_forum_topics=[])
        topics = [{"id": 2, "title": "DB Topic", "icon_emoji_id": 42, "date": None}]
        with patch.object(cli_db, "get_forum_topics", new_callable=AsyncMock, return_value=topics):
            _run_cli("topics", pool, cli_db, {"channel_id": -100111})
        out = capsys.readouterr().out
        assert "DB Topic" in out

    def test_topics_not_found(self, cli_db, capsys):
        pool, _ = _mock_pool(get_forum_topics=[])
        with patch.object(cli_db, "get_forum_topics", new_callable=AsyncMock, return_value=[]):
            _run_cli("topics", pool, cli_db, {"channel_id": -100111})
        assert "No forum topics found" in capsys.readouterr().out


class TestCliDownloadMedia:
    """CLI dialogs download-media."""

    def test_download_media_ok(self, cli_db, capsys):
        pool, client = _mock_pool()
        client.get_entity = AsyncMock(return_value=SimpleNamespace(id=1))
        client.get_input_entity = AsyncMock(return_value=SimpleNamespace(id=1))
        msg = SimpleNamespace(id=1, media=True)

        async def _iter_messages(entity, ids):
            yield msg

        client.iter_messages = MagicMock(return_value=_iter_messages(None, None))
        client.download_media = AsyncMock(return_value="/tmp/photo.jpg")
        _run_cli("download-media", pool, cli_db, {
            "phone": _PHONE, "chat_id": "@ch", "message_id": 1, "output_dir": "/tmp",
        })
        expected_path = str(Path("/tmp/photo.jpg").resolve())
        assert f"Downloaded: {expected_path}" in capsys.readouterr().out

    def test_download_media_no_media(self, cli_db, capsys):
        pool, client = _mock_pool()
        client.get_entity = AsyncMock(return_value=SimpleNamespace(id=1))
        client.get_input_entity = AsyncMock(return_value=SimpleNamespace(id=1))
        msg = SimpleNamespace(id=1, media=None)

        async def _iter_messages(entity, ids):
            yield msg

        client.iter_messages = MagicMock(return_value=_iter_messages(None, None))
        client.download_media = AsyncMock(return_value=None)
        # #2334: nothing downloaded is a failed command, not an exit-0 note.
        with pytest.raises(typer.Exit) as excinfo:
            _run_cli("download-media", pool, cli_db, {
                "phone": _PHONE, "chat_id": "@ch", "message_id": 1, "output_dir": "/tmp",
            })
        assert excinfo.value.exit_code == 1
        captured = capsys.readouterr()
        assert "No media in this message." in captured.err
        assert captured.out == ""

    def test_download_media_message_not_found(self, cli_db, capsys):
        pool, client = _mock_pool()
        client.get_entity = AsyncMock(return_value=SimpleNamespace(id=1))
        client.get_input_entity = AsyncMock(return_value=SimpleNamespace(id=1))

        async def _iter_messages(entity, ids):
            return
            yield  # make it an async generator

        client.iter_messages = MagicMock(return_value=_iter_messages(None, None))
        with pytest.raises(typer.Exit):
            _run_cli("download-media", pool, cli_db, {
                "phone": _PHONE, "chat_id": "@ch", "message_id": 1, "output_dir": "/tmp",
            })
        assert "not found" in capsys.readouterr().err

    def test_download_media_error(self, cli_db, capsys):
        pool, client = _mock_pool()
        client.get_entity = AsyncMock(side_effect=RuntimeError("err"))
        client.get_input_entity = AsyncMock(side_effect=RuntimeError("err"))
        with pytest.raises(typer.Exit):
            _run_cli("download-media", pool, cli_db, {
                "phone": _PHONE, "chat_id": "@ch", "message_id": 1, "output_dir": "/tmp",
            })
        assert "Error downloading media" in capsys.readouterr().err


class TestCliBroadcastStats:
    """CLI dialogs broadcast-stats."""

    def test_broadcast_stats_ok(self, cli_db, capsys):
        pool, client = _mock_pool()
        client.get_entity = AsyncMock(return_value=SimpleNamespace(id=1))
        client.get_input_entity = AsyncMock(return_value=SimpleNamespace(id=1))
        stats = SimpleNamespace(
            followers=SimpleNamespace(current=1000, previous=900),
            views_per_post=SimpleNamespace(current=500, previous=400),
            shares_per_post=100,
            reactions_per_post=None,
            forwards_per_post=None,
            period=SimpleNamespace(min_date="2025-01-01", max_date="2025-01-31"),
            enabled_notifications=0.8,
        )
        client.get_broadcast_stats = AsyncMock(return_value=stats)
        _run_cli("broadcast-stats", pool, cli_db, {
            "phone": _PHONE, "chat_id": "@ch",
        })
        out = capsys.readouterr().out
        assert "followers: 1000" in out
        assert "period:" in out
        assert "enabled_notifications" in out

    def test_broadcast_stats_error(self, cli_db, capsys):
        pool, client = _mock_pool()
        client.get_entity = AsyncMock(side_effect=RuntimeError("err"))
        client.get_input_entity = AsyncMock(side_effect=RuntimeError("err"))
        with pytest.raises(typer.Exit):
            _run_cli("broadcast-stats", pool, cli_db, {
                "phone": _PHONE, "chat_id": "@ch",
            })
        assert "Error fetching broadcast stats" in capsys.readouterr().err

    def test_broadcast_stats_no_accounts(self, cli_db, capsys):
        pool, _ = _mock_pool(clients={})
        with pytest.raises(typer.Exit):
            _run_cli("broadcast-stats", pool, cli_db, {
                "phone": None, "chat_id": "@ch",
            })
        assert "No connected accounts." in capsys.readouterr().err


class TestCliLeave:
    """CLI dialogs leave."""

    def test_leave_ok(self, cli_db, capsys):
        pool, _ = _mock_pool()
        pool.leave_channels = AsyncMock(return_value={-100111: True})
        with (
            patch(_SVC_DIALOGS, new_callable=AsyncMock, return_value=_FAKE_DIALOGS),
        ):
            _run_cli("leave", pool, cli_db, {
                "phone": _PHONE, "dialog_ids": ["-100111"], "yes": True,
            })
        out = capsys.readouterr().out
        assert "1 left" in out

    def test_leave_marked_channel_id_resolves_bare_peer_and_uses_cached_type(self, cli_db, capsys):
        """#2336: a marked ``-100<bare>`` channel/supergroup id (≥ 10^12) matches the
        bare-positive dialog cache for the preview title/type, resolves ``PeerChannel(bare)``
        in the pool, and reports the id the user typed."""
        bare_id = 1900182000
        marked_id = -1001900182000
        cached = [
            {
                "channel_id": bare_id,
                "title": "Marked Supergroup",
                "username": None,
                "channel_type": "supergroup",
                "deactivate": False,
                "is_own": False,
            }
        ]
        pool, mock_client = _mock_pool()
        mock_client.delete_dialog = AsyncMock()
        pool.get_client_by_phone = AsyncMock(return_value=(mock_client, _PHONE))
        pool.release_client = AsyncMock()
        pool._db = cli_db
        entity = SimpleNamespace(id=bare_id, creator=False)
        resolved_peers: list[object] = []

        async def _resolve(session, phone, peer, *, operation, use_input_entity):
            resolved_peers.append(peer)
            if peer != PeerChannel(bare_id):
                raise ValueError(f"Could not find the input entity for {peer!r}")
            return entity

        pool.resolve_entity_with_warm = _resolve
        pool.leave_channels = MethodType(ClientPool.leave_channels, pool)

        with (
            patch(_SVC_DIALOGS, new_callable=AsyncMock, return_value=cached),
            patch("tg_agent.telegram.pool_dialogs.asyncio.sleep", AsyncMock()),
            patch("builtins.input", return_value="y"),
        ):
            _run_cli("leave", pool, cli_db, {
                "phone": _PHONE, "dialog_ids": [str(marked_id)], "yes": False,
            })

        out = capsys.readouterr().out
        assert f"{marked_id}  Marked Supergroup  (supergroup)" in out
        assert f"{marked_id}: left" in out
        assert "Done: 1 left, 0 failed." in out
        assert resolved_peers == [PeerChannel(bare_id)]
        mock_client.delete_dialog.assert_awaited_once_with(entity)

    @pytest.mark.parametrize("action", ["leave", "delete"])
    def test_unmarked_negative_id_over_a_cached_channel_refuses_the_list(self, action, cli_db, capsys):
        """#2382 review: ``-107`` is a basic group's id — a CHANNEL cached under the
        same number is not what it names, and the #2336 fallback would hand the
        pool ``PeerChannel(107)``, that very channel (``dialogs delete`` would
        delete it). The list is refused whole before the prompt and before any
        request, as an own channel is (#1965). An id the cache does not hold at
        all keeps the fallback — whether an unmarked negative may name a channel
        then is the owner's call; so does a channel row kept under the very id
        typed (``test_leave_of_a_repeated_dialog_leaves_once``)."""
        cached_channel = {
            "channel_id": 107,
            "title": "Channel 107",
            "username": None,
            "channel_type": "channel",
            "deactivate": False,
            "is_own": False,
        }
        pool, _ = _mock_pool()
        pool.leave_channels = AsyncMock(return_value={})
        pool.delete_dialogs = AsyncMock(return_value={})
        with (
            patch(_SVC_DIALOGS, new_callable=AsyncMock, return_value=[cached_channel, _FAKE_DIALOGS[1]]),
            patch("builtins.input", return_value="y") as prompt,
            pytest.raises(typer.Exit) as excinfo,
        ):
            _run_cli(action, pool, cli_db, {
                "phone": _PHONE, "dialog_ids": ["-107", "-100222"], "yes": False,
            })

        assert excinfo.value.exit_code == 1
        prompt.assert_not_called()
        pool.leave_channels.assert_not_awaited()
        pool.delete_dialogs.assert_not_awaited()
        captured = capsys.readouterr()
        assert captured.out == ""
        assert captured.err.strip() == (
            "-107 (bare 107, marked -1000000000107): a basic group's id that shares its number "
            "with a channel/supergroup of this account — ambiguous, nothing was done. "
            "Name the channel by its bare id or the marked form."
        )

    def test_leave_unmarked_negative_id_is_never_read_as_the_own_channel(self, cli_db, capsys):
        """#2382 review: an unmarked ``-<n>`` is a basic group's id — the own-channel
        preflight does not take it for the channel cached under that number, so the
        refusal never advises deleting "the channel the account created" over it.
        The list is still refused before the prompt and before any request: over
        the cached own channel the id is ambiguous."""
        unmarked = -_OWN_ID
        pool, _ = _mock_pool()
        with (
            patch(_SVC_DIALOGS, new_callable=AsyncMock, return_value=[_OWN_DIALOG]),
            pytest.raises(typer.Exit) as excinfo,
        ):
            _run_cli("leave", pool, cli_db, {
                "phone": _PHONE, "dialog_ids": [str(unmarked)], "yes": True,
            })

        assert excinfo.value.exit_code == 1
        pool.leave_channels.assert_not_awaited()
        captured = capsys.readouterr()
        assert captured.out == ""
        assert "created it" not in captured.err
        assert (
            f"{unmarked} (bare {_OWN_ID}, marked -1001900000107): a basic group's id that shares "
            "its number with a channel/supergroup of this account — ambiguous, nothing was done."
        ) in captured.err

    def test_leave_marked_own_channel_refused_before_the_prompt(self, cli_db, capsys):
        """#2336 + #2341 review: a marked id of an own channel is normalized to the
        bare key the preflight judges — the whole list is refused before the prompt
        and before any request, never half-run with the pool refusing its item."""
        marked_own = -(1_000_000_000_000 + _OWN_ID)
        pool, mock_client = _mock_pool()
        mock_client.delete_dialog = AsyncMock()

        with (
            patch(_SVC_DIALOGS, new_callable=AsyncMock, return_value=[_OWN_DIALOG]),
            pytest.raises(typer.Exit) as excinfo,
        ):
            _run_cli("leave", pool, cli_db, {
                "phone": _PHONE, "dialog_ids": [str(marked_own)], "yes": True,
            })

        assert excinfo.value.exit_code == 1
        mock_client.delete_dialog.assert_not_awaited()
        captured = capsys.readouterr()
        assert captured.out == ""
        assert f"{marked_own} Own Channel" in captured.err
        assert "the creator does not leave" in captured.err

    def test_leave_deferred_by_the_local_gate_prints_the_deadline(self, cli_db, capsys, caplog):
        """#2337: the issue's own steps — the gate's window closed, the leave is
        refused before anything leaves. The result line says so with the
        deadline, the command exits 1 with the id and the reason on stderr, and
        no traceback is logged."""
        pool, mock_client = _mock_pool()
        pool.get_client_by_phone = AsyncMock(return_value=(mock_client, _PHONE))
        pool.release_client = AsyncMock()
        pool._db = cli_db
        pool.resolve_entity_with_warm = AsyncMock(return_value=SimpleNamespace(id=_OWN_ID, creator=False))
        mock_client.delete_dialog = AsyncMock(
            side_effect=TelegramRpcDeferredError(
                _PHONE, "rpc_channel_lifecycle", 90.7, "LeaveChannelRequest",
                category="channel_lifecycle", budget="gate",
            )
        )
        pool.leave_channels = MethodType(ClientPool.leave_channels, pool)
        cached = [_OWN_DIALOG | {"is_own": False, "title": "Joined Channel"}]

        with (
            patch(_SVC_DIALOGS, new_callable=AsyncMock, return_value=cached),
            patch("tg_agent.telegram.pool_dialogs.asyncio.sleep", AsyncMock()),
            caplog.at_level("WARNING", logger="tg_agent.telegram.pool_dialogs"),
            pytest.raises(typer.Exit) as excinfo,
        ):
            _run_cli("leave", pool, cli_db, {
                "phone": _PHONE, "dialog_ids": [str(_OWN_ID)], "yes": True,
            })

        assert excinfo.value.exit_code == 1
        mock_client.delete_dialog.assert_awaited_once()
        captured = capsys.readouterr()
        out = captured.out.splitlines()
        assert f"  {_OWN_ID}: deferred by gate: channel_lifecycle, retry in 91 s" in out
        assert "Done: 0 left, 0 failed." in out
        assert not [line for line in out if line.strip().endswith(": failed")]
        assert captured.err.strip() == (
            f"1 of 1 dialog(s) not left: {_OWN_ID} (deferred by gate: channel_lifecycle, retry in 91 s)"
        )
        # The log carries the same line and no traceback under it.
        pool_records = [r for r in caplog.records if r.name == "tg_agent.telegram.pool_dialogs"]
        assert [r.getMessage() for r in pool_records] == [
            f"leave_channels: {_OWN_ID} deferred by gate: channel_lifecycle, retry in 91 s"
        ]
        assert [r.getMessage() for r in pool_records if r.exc_info is not None] == []

    def test_leave_a_chat_the_account_is_already_out_of_exits_0(self, cli_db, capsys, caplog):
        """#2337 (comment): `dialogs leave <a chat the account already left>`
        answered `UserNotParticipantError` as `failed`, exit 1; the account is
        not in the chat, which is the goal — `already not a member`, exit 0."""
        from telethon.errors import UserNotParticipantError

        pool, mock_client = _mock_pool()
        pool.get_client_by_phone = AsyncMock(return_value=(mock_client, _PHONE))
        pool.release_client = AsyncMock()
        pool._db = cli_db
        pool.resolve_entity_with_warm = AsyncMock(return_value=SimpleNamespace(id=_OWN_ID, creator=False))
        mock_client.delete_dialog = AsyncMock(side_effect=UserNotParticipantError(request=None))
        pool.leave_channels = MethodType(ClientPool.leave_channels, pool)
        cached = [_OWN_DIALOG | {"is_own": False}]

        with (
            patch(_SVC_DIALOGS, new_callable=AsyncMock, return_value=cached),
            patch("tg_agent.telegram.pool_dialogs.asyncio.sleep", AsyncMock()),
            caplog.at_level("WARNING", logger="tg_agent.telegram.pool_dialogs"),
        ):
            _run_cli("leave", pool, cli_db, {
                "phone": _PHONE, "dialog_ids": [str(_OWN_ID)], "yes": True,
            })

        captured = capsys.readouterr()
        out = captured.out.splitlines()
        assert f"  {_OWN_ID}: already not a member" in out
        assert "Done: 0 left, 0 failed." in out
        assert captured.err == ""
        assert not [r.getMessage() for r in caplog.records if r.exc_info is not None]

    def test_leave_an_id_that_names_nothing_is_not_found(self, cli_db, capsys):
        """#2337 (comment): `dialogs leave <an id that names nothing>` answered
        `Could not find the input entity` as `failed`, exit 1; it is `not
        found`, exit 0."""
        pool, mock_client = _mock_pool()
        pool.get_client_by_phone = AsyncMock(return_value=(mock_client, _PHONE))
        pool.release_client = AsyncMock()
        pool._db = cli_db
        unknown_id = _OWN_ID + 3

        async def _resolve(session, phone, peer, *, operation, use_input_entity):
            raise ValueError(f"Could not find the input entity for {peer!r}")

        pool.resolve_entity_with_warm = _resolve
        pool.leave_channels = MethodType(ClientPool.leave_channels, pool)

        with (
            patch(_SVC_DIALOGS, new_callable=AsyncMock, return_value=[]),
            patch("tg_agent.telegram.pool_dialogs.asyncio.sleep", AsyncMock()),
        ):
            _run_cli("leave", pool, cli_db, {
                "phone": _PHONE, "dialog_ids": [str(unknown_id)], "yes": True,
            })

        captured = capsys.readouterr()
        out = captured.out.splitlines()
        assert f"  {unknown_id}: not found" in out
        assert "Done: 0 left, 0 failed." in out
        assert captured.err == ""
        mock_client.delete_dialog.assert_not_awaited()

    def test_delete_deferred_by_the_local_gate_prints_the_deadline(self, cli_db, capsys, caplog):
        """#2337 (comment): `dialogs delete` met the same local deferral on
        `DeleteChannelRequest` and printed `failed`; it prints the deferral with
        its deadline and exits 1."""
        pool, mock_client = _mock_pool()
        invoked: list[object] = []

        async def _invoke(request):
            invoked.append(request)
            raise TelegramRpcDeferredError(
                _PHONE, "rpc_channel_lifecycle", 190.9, "DeleteChannelRequest",
                category="channel_lifecycle", budget="gate",
            )

        mock_client.side_effect = _invoke
        pool.get_client_by_phone = AsyncMock(return_value=(mock_client, _PHONE))
        pool.release_client = AsyncMock()
        pool._db = cli_db
        pool.resolve_entity_with_warm = AsyncMock(return_value=SimpleNamespace(id=_OWN_ID, creator=True))
        pool.delete_dialogs = MethodType(ClientPool.delete_dialogs, pool)
        cached = [_OWN_DIALOG]

        with (
            patch(_SVC_DIALOGS, new_callable=AsyncMock, return_value=cached),
            patch("tg_agent.telegram.pool_dialogs.asyncio.sleep", AsyncMock()),
            caplog.at_level("WARNING", logger="tg_agent.telegram.pool_dialogs"),
            pytest.raises(typer.Exit) as excinfo,
        ):
            _run_cli("delete", pool, cli_db, {
                "phone": _PHONE, "dialog_ids": [str(_OWN_ID)], "yes": True,
            })

        assert excinfo.value.exit_code == 1
        assert len(invoked) == 1  # not retried in place (#2117: nothing was dispatched)
        captured = capsys.readouterr()
        out = captured.out.splitlines()
        assert f"  {_OWN_ID}: deferred by gate: channel_lifecycle, retry in 191 s" in out
        assert "Done: 0 deleted, 0 failed." in out
        assert not [line for line in out if line.strip().endswith(": failed")]
        assert captured.err.strip() == (
            f"1 of 1 dialog(s) not deleted: {_OWN_ID} (deferred by gate: channel_lifecycle, retry in 191 s)"
        )
        assert not [r.getMessage() for r in caplog.records if r.exc_info is not None]

    def test_leave_marked_channel_id_ignores_dm_cache_collision(self, cli_db, capsys):
        """#2336: a marked ``-100<bare>`` channel id must not inherit ``dm`` from a
        cached user dialog that happens to share the same bare number."""
        bare_id = 1900182000
        marked_id = -1001900182000
        cached = [
            {
                "channel_id": bare_id,
                "title": "Alice",
                "username": None,
                "channel_type": "dm",
                "deactivate": False,
                "is_own": False,
            }
        ]
        pool, _ = _mock_pool()
        pool.leave_channels = AsyncMock(return_value={marked_id: True})

        with patch(_SVC_DIALOGS, new_callable=AsyncMock, return_value=cached):
            _run_cli("leave", pool, cli_db, {
                "phone": _PHONE, "dialog_ids": [str(marked_id)], "yes": True,
            })

        pool.leave_channels.assert_awaited_once_with(_PHONE, [(marked_id, "channel")])

    def test_leave_abort(self, cli_db, capsys):
        pool, _ = _mock_pool()
        with (
            patch(_SVC_DIALOGS, new_callable=AsyncMock, return_value=_FAKE_DIALOGS),
            patch("builtins.input", return_value="n"),
        ):
            _run_cli("leave", pool, cli_db, {
                "phone": _PHONE, "dialog_ids": ["-100111"], "yes": False,
            })
        assert "Aborted." in capsys.readouterr().out

    def test_leave_invalid_ids(self, cli_db, capsys):
        pool, _ = _mock_pool()
        with pytest.raises(typer.Exit):
            _run_cli("leave", pool, cli_db, {
                "phone": _PHONE, "dialog_ids": ["abc"], "yes": True,
            })
        assert "Invalid dialog ID: 'abc'" in capsys.readouterr().err

    def test_leave_partial_invalid_ids(self, cli_db, capsys):
        """#1965: a typo in one id refuses the whole request — nothing is left."""
        pool, _ = _mock_pool()
        pool.leave_channels = AsyncMock(return_value={-100111: True})
        with (
            patch(_SVC_DIALOGS, new_callable=AsyncMock, return_value=_FAKE_DIALOGS),
            pytest.raises(typer.Exit),
        ):
            _run_cli("leave", pool, cli_db, {
                "phone": _PHONE, "dialog_ids": ["-100111,abc"], "yes": True,
            })
        pool.leave_channels.assert_not_awaited()
        captured = capsys.readouterr()
        assert "Invalid dialog ID" in captured.err
        assert "1 left" not in captured.out

    @pytest.mark.parametrize("yes", [True, False])
    def test_leave_own_channel_refused_before_the_prompt(self, yes, cli_db, capsys):
        """#2341: the creator of a channel does not leave it. The dialog cache's
        ``is_own`` refuses the whole list (#1965) — before the prompt, before any
        request — and the reason says what to do instead."""
        pool, _ = _mock_pool()
        with (
            patch(_SVC_DIALOGS, new_callable=AsyncMock, return_value=[_OWN_DIALOG, _FAKE_DIALOGS[1]]),
            patch("builtins.input", return_value="y") as prompt,
            pytest.raises(typer.Exit) as excinfo,
        ):
            _run_cli("leave", pool, cli_db, {
                "phone": _PHONE, "dialog_ids": [str(_OWN_ID), "-100222"], "yes": yes,
            })
        assert excinfo.value.exit_code == 1
        pool.leave_channels.assert_not_awaited()
        prompt.assert_not_called()
        captured = capsys.readouterr()
        assert captured.out == ""
        assert captured.err.strip() == (
            f"{_OWN_ID} Own Channel: this account created it — the creator does not leave. "
            "Transfer ownership first, or delete it with `dialogs delete`. Nothing was done."
        )

    def test_leave_names_every_own_channel_of_the_list(self, cli_db, capsys):
        """#2341: two own channels among the ids — the refusal names both."""
        pool, _ = _mock_pool()
        second_own = _OWN_DIALOG | {"channel_id": _OWN_ID + 1, "title": "Second Own Channel"}
        with (
            patch(_SVC_DIALOGS, new_callable=AsyncMock, return_value=[_OWN_DIALOG, second_own]),
            pytest.raises(typer.Exit) as excinfo,
        ):
            _run_cli("leave", pool, cli_db, {
                "phone": _PHONE, "dialog_ids": [str(_OWN_ID), str(_OWN_ID + 1), "-100222"],
                "yes": True,
            })
        assert excinfo.value.exit_code == 1
        pool.leave_channels.assert_not_awaited()
        captured = capsys.readouterr()
        assert captured.out == ""
        assert captured.err.strip() == (
            f"{_OWN_ID} Own Channel, {_OWN_ID + 1} Second Own Channel: this account created them — "
            "the creator does not leave. Transfer ownership first, or delete them with "
            "`dialogs delete`. Nothing was done."
        )

    def test_leave_cached_legacy_group_with_is_own_blocks_nothing(self, cli_db, capsys):
        """#2341: a cached legacy ``group`` row with ``is_own=True`` is a ``PeerChat`` —
        its creator may leave, so the preflight restricts to channel-like rows and the
        list goes out (the pool refuses nothing for it either)."""
        pool, _ = _mock_pool()
        pool.leave_channels = AsyncMock(return_value={-100333: True})
        own_group = {
            "channel_id": -100333,
            "title": "Own Legacy Group",
            "username": None,
            "channel_type": "group",
            "deactivate": False,
            "is_own": True,
        }
        with (
            patch(_SVC_DIALOGS, new_callable=AsyncMock, return_value=[own_group, _FAKE_DIALOGS[1]]),
            patch("builtins.input", return_value="y") as prompt,
        ):
            _run_cli("leave", pool, cli_db, {
                "phone": _PHONE, "dialog_ids": ["-100333"], "yes": True,
            })
        prompt.assert_not_called()
        pool.leave_channels.assert_awaited_once()
        captured = capsys.readouterr()
        assert "created it" not in captured.err
        assert "Done: 1 left" in captured.out

    def test_leave_of_a_repeated_dialog_leaves_once(self, cli_db, capsys):
        """#2354: a dialog named twice is left by one request and counted once."""
        pool, _ = _mock_pool()
        pool.leave_channels = AsyncMock(return_value={-100111: True})
        with patch(_SVC_DIALOGS, new_callable=AsyncMock, return_value=_FAKE_DIALOGS):
            _run_cli("leave", pool, cli_db, {
                "phone": _PHONE, "dialog_ids": ["-100111,-100111"], "yes": True,
            })
        pool.leave_channels.assert_awaited_once_with(_PHONE, [(-100111, "channel")])
        assert "Done: 1 left, 0 failed." in capsys.readouterr().out

    def test_leave_no_accounts(self, cli_db, capsys):
        pool, _ = _mock_pool(clients={})
        with pytest.raises(typer.Exit):
            _run_cli("leave", pool, cli_db, {
                "phone": None, "dialog_ids": ["1"], "yes": True,
            })
        assert "No connected accounts." in capsys.readouterr().err

    def test_leave_a_cached_group_created_by_the_account_passes_the_preflight(self, cli_db, capsys):
        """#2337 review: the sweep records ``is_own`` from ``entity.creator`` for a
        legacy basic ``group`` too. Its creator the pool addresses as a
        ``PeerChat`` and can simply leave — no ownership to transfer — so the
        preflight does not block the list over it and the live path runs."""
        pool, _ = _mock_pool()
        own_group = {
            "channel_id": 1900000107,
            "title": "Own Basic Group",
            "username": None,
            "channel_type": "group",
            "deactivate": False,
            "is_own": True,
        }
        pool.leave_channels = AsyncMock(return_value={1900000107: True, -100222: True})
        with patch(_SVC_DIALOGS, new_callable=AsyncMock, return_value=[own_group, _FAKE_DIALOGS[1]]):
            _run_cli("leave", pool, cli_db, {
                "phone": _PHONE, "dialog_ids": ["1900000107", "-100222"], "yes": True,
            })
        captured = capsys.readouterr()
        assert "created it" not in captured.err
        pool.leave_channels.assert_awaited_once()
        assert "1900000107: left" in captured.out


class TestCliDelete:
    """CLI dialogs delete — a dialog named twice is one deletion (#2354)."""

    def _pool_deleting_over_a_transport(self):
        """A pool whose ``delete_dialogs`` is the real per-dialog loop, on a
        transport that answers the first ``channels.deleteChannel`` of a chat and
        refuses the next one — the channel is gone by then. Each request that
        reaches the transport is appended to the returned list."""
        from functools import partial

        from tg_agent.telegram.client_pool import ClientPool

        pool, _ = _mock_pool()
        requests: list = []

        async def _invoke(request):
            if requests:
                raise RuntimeError("CHANNEL_PRIVATE")
            requests.append(request)
            return SimpleNamespace()

        client = MagicMock(side_effect=_invoke)
        pool.get_client_by_phone = AsyncMock(return_value=(client, _PHONE))
        pool.release_client = AsyncMock()
        pool.resolve_entity_with_warm = AsyncMock(return_value=SimpleNamespace())
        pool._db = MagicMock()
        pool._db.repos.dialog_cache.clear_dialogs = AsyncMock()
        pool.delete_dialogs = partial(ClientPool.delete_dialogs, pool)
        return pool, requests

    def test_a_repeated_dialog_is_deleted_by_one_request(self, cli_db, capsys):
        """The live shape of #2354's comment: ``dialogs delete CH CH`` sent two
        ``channels.deleteChannel`` requests — the first deleted the channel, the
        second was refused — and the refusal overwrote the success in a dict
        keyed by the id: ``failed``, exit 1, over a deletion that happened. The
        repeat is collapsed before the request: one request, one ``deleted``
        line, exit 0."""
        from telethon.tl.functions.channels import DeleteChannelRequest

        pool, requests = self._pool_deleting_over_a_transport()
        with (
            patch(_SVC_DIALOGS, new_callable=AsyncMock, return_value=_FAKE_DIALOGS),
            patch("tg_agent.telegram.pool_dialogs.asyncio.sleep", AsyncMock()),
        ):
            _run_cli("delete", pool, cli_db, {
                "phone": _PHONE, "dialog_ids": ["-100111", "-100111"], "yes": True,
            })
        assert [type(request) for request in requests] == [DeleteChannelRequest]
        captured = capsys.readouterr()
        assert "  -100111: deleted" in captured.out
        assert "Done: 1 deleted, 0 failed." in captured.out
        assert captured.err == ""

    def test_delete_preview_counts_a_repeated_dialog_once(self, cli_db, capsys):
        """The confirmation names one dialog, not the token twice (#2354).

        The dialog is a marked-form channel id (the #2391-review family rule
        reads an unmarked small negative as a basic group's id, never a
        channel), so the dialog list carries the marked form the input spells."""
        pool, _ = _mock_pool()
        channel_id = -1001900000111
        pool.delete_dialogs = AsyncMock(return_value={channel_id: True})
        dialogs = [
            {
                "channel_id": channel_id,
                "title": "My Channel",
                "username": "mychan",
                "channel_type": "channel",
                "deactivate": False,
                "is_own": False,
            }
        ]
        marked = str(channel_id)
        with (
            patch(_SVC_DIALOGS, new_callable=AsyncMock, return_value=dialogs),
            patch("builtins.input", return_value="n"),
        ):
            _run_cli("delete", pool, cli_db, {
                "phone": _PHONE, "dialog_ids": [marked, marked], "yes": False,
            })
        out = capsys.readouterr().out
        assert "About to PERMANENTLY DELETE 1 dialog(s):" in out
        assert out.count(marked) == 1
        assert "My Channel" in out
        pool.delete_dialogs.assert_not_awaited()


class TestCliCreateChannel:
    """CLI dialogs create-channel."""

    def test_create_channel_ok(self, cli_db, capsys):
        pool, client = _mock_pool()
        channel = SimpleNamespace(id=12345, username="newchan")
        mock_result = SimpleNamespace(chats=[channel])
        client.create_channel = AsyncMock(return_value=mock_result)
        client.update_channel_username = AsyncMock()

        with patch("tg_agent.cli.commands.dialogs.pool", pool, create=True):
            _run_cli("create-channel", pool, cli_db, {
                "phone": _PHONE, "title": "New Channel", "about": "test", "username": "",
            })
        out = capsys.readouterr().out
        assert "Created channel" in out

    def test_create_group_ok(self, cli_db, capsys):
        pool, client = _mock_pool()
        group = SimpleNamespace(id=54321, username="")
        mock_result = SimpleNamespace(chats=[group])
        client.create_channel = AsyncMock(return_value=mock_result)
        client.update_channel_username = AsyncMock()

        with patch("tg_agent.cli.commands.dialogs.pool", pool, create=True):
            _run_cli("create-group", pool, cli_db, {
                "phone": _PHONE, "title": "New Group", "about": "test",
            })
        out = capsys.readouterr().out
        assert "Created group" in out
        client.create_channel.assert_awaited_once_with(
            title="New Group",
            about="test",
            broadcast=False,
            megagroup=True,
        )
        client.update_channel_username.assert_not_awaited()

    def test_create_channel_no_accounts(self, cli_db, capsys):
        pool, _ = _mock_pool(clients={})
        with pytest.raises(typer.Exit):
            _run_cli("create-channel", pool, cli_db, {
                "phone": None, "title": "Ch", "about": "", "username": "",
            })
        assert "No connected accounts." in capsys.readouterr().err


class TestDialogsQueueStatusLog:
    """``dialogs queue status`` — generic queue log prints phone or explicit
    "unassigned", never a bare ``-`` (#1581)."""

    async def test_missing_phone_prints_unassigned(self, db, capsys):
        from tg_agent.cli.commands.dialogs import _dialogs_queue
        from tg_agent.models import TelegramCommand

        await db.repos.telegram_commands.create_command(
            TelegramCommand(command_type="dm.send_reply", payload={"draft_id": 1})
        )
        args = cli_ns(
            dialogs_action="queue",
            queue_action="status",
            command_type=None,
            phone=None,
            limit=20,
        )

        await _dialogs_queue(args, db, None)

        out = capsys.readouterr().out
        assert "phone=unassigned" in out
        assert "phone=-" not in out

    async def test_failed_command_prints_its_error(self, db, capsys):
        """#1934: `status=failed` without the stored reason is a dead end."""
        from tg_agent.cli.commands.dialogs import _dialogs_queue
        from tg_agent.models import TelegramCommand, TelegramCommandStatus

        failed_id = await db.repos.telegram_commands.create_command(
            TelegramCommand(command_type="dialogs.react", payload={"phone": "+1"})
        )
        await db.repos.telegram_commands.update_command(
            failed_id,
            status=TelegramCommandStatus.FAILED,
            error="Invalid reaction provided (caused by SendReactionRequest)\nsecond line",
        )
        ok_id = await db.repos.telegram_commands.create_command(
            TelegramCommand(command_type="dialogs.refresh", payload={"phone": "+1"})
        )
        await db.repos.telegram_commands.update_command(ok_id, status=TelegramCommandStatus.SUCCEEDED)

        await _dialogs_queue(
            cli_ns(
                dialogs_action="queue",
                queue_action="status",
                command_type=None,
                phone=None,
                limit=20,
            ),
            db,
            None,
        )

        rows = {line.split()[0]: line for line in capsys.readouterr().out.splitlines() if line.startswith("#")}
        assert rows[f"#{failed_id}"] == (
            f"#{failed_id} dialogs.react status=failed phone=+1 run_after=- "
            "error=Invalid reaction provided (caused by SendReactionRequest)"
        )
        assert rows[f"#{ok_id}"] == f"#{ok_id} dialogs.refresh status=succeeded phone=+1 run_after=-"

    async def test_an_already_applied_edit_prints_its_detail(self, db, capsys):
        """#2116: a success that sent nothing is named on the line, not left as a bare
        `succeeded`; an edit that went out prints no detail."""
        from tg_agent.cli.commands.dialogs import _dialogs_queue
        from tg_agent.models import TelegramCommand, TelegramCommandStatus

        applied_id = await db.repos.telegram_commands.create_command(
            TelegramCommand(command_type="dialogs.edit_message", payload={"phone": "+1"})
        )
        await db.repos.telegram_commands.update_command(
            applied_id,
            status=TelegramCommandStatus.SUCCEEDED,
            result_payload={"phone": "+1", "detail": "already applied — nothing to change"},
        )
        edited_id = await db.repos.telegram_commands.create_command(
            TelegramCommand(command_type="dialogs.edit_message", payload={"phone": "+1"})
        )
        await db.repos.telegram_commands.update_command(
            edited_id, status=TelegramCommandStatus.SUCCEEDED, result_payload={"phone": "+1"}
        )

        await _dialogs_queue(
            cli_ns(
                dialogs_action="queue",
                queue_action="status",
                command_type=None,
                phone=None,
                limit=20,
            ),
            db,
            None,
        )

        rows = {line.split()[0]: line for line in capsys.readouterr().out.splitlines() if line.startswith("#")}
        assert rows[f"#{applied_id}"] == (
            f"#{applied_id} dialogs.edit_message status=succeeded phone=+1 run_after=- "
            "detail=already applied — nothing to change"
        )
        assert rows[f"#{edited_id}"] == f"#{edited_id} dialogs.edit_message status=succeeded phone=+1 run_after=-"
