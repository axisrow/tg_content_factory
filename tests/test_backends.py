"""Tests for TelegramTransportSession — full telethon-cli coverage."""

from __future__ import annotations

import logging
import sqlite3
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest
from telethon import TelegramClient
from telethon.crypto import AuthKey
from telethon.errors import BotResponseTimeoutError, FloodWaitError, TypeNotFoundError, UnauthorizedError
from telethon.sessions import StringSession
from telethon.tl.functions.updates import GetStateRequest
from telethon_cli import runtime as telethon_cli_runtime
from telethon_cli.errors import CLIError
from telethon_floodgate import (
    HandledFloodWaitError,
    TelegramRateLimitGate,
    attach_rpc_gate,
)

from tests.helpers import AsyncIterMessages, FakeCliTelethonClient
from tg_agent.models import Account
from tg_agent.telegram import backends as backends_module
from tg_agent.telegram.backends import (
    BackendClientLease,
    BackendRouter,
    RelayBackend,
    TelegramTransportSession,
    TelethonCliBackend,
    TelethonCliRequiredError,
    fetch_message_reaction_users_raw,
)
from tg_agent.telegram.collector_types import unknown_tl_type_note
from tg_agent.telegram.reactions import TelegramReactionInvalidError
from tg_agent.telegram.rpc_guard import bind_rpc_guard, has_rpc_guard
from tg_agent.telegram.schema_drift import SchemaDriftError
from tg_shared.auth import TelegramAuth
from tg_shared.session_materializer import SessionMaterializer

# The suite stubs ``create_client`` for every test (tests/conftest.py); the
# session contract below runs the real one, taken here before the stub lands.
_REAL_CREATE_CLIENT = telethon_cli_runtime.create_client


def _session(**kwargs) -> TelegramTransportSession:
    return TelegramTransportSession(FakeCliTelethonClient(**kwargs))


def test_with_flood_context_returns_distinct_session_without_mutating_original():
    pool = object()
    original = _session()

    contextual = original.with_flood_context(
        phone="+7000",
        pool=pool,
        report_flood_wait=False,
    )

    assert contextual is not original
    assert contextual.raw_client is original.raw_client
    assert original._phone is None
    assert original._pool is None
    assert original._report_flood_wait is True
    assert contextual._phone == "+7000"
    assert contextual._pool is pool
    assert contextual._report_flood_wait is False


# --- Batch 1: Messages (#184, #185, #186, #190) ---


@pytest.mark.anyio
async def test_forward_messages():
    result = SimpleNamespace(id=99)
    session = _session(forward_messages_side_effect=lambda *a: result)
    got = await session.forward_messages("target", [1, 2], "source")
    assert got is result
    session.raw_client.forward_messages.assert_awaited_once_with("target", [1, 2], "source")


@pytest.mark.anyio
async def test_edit_message():
    result = SimpleNamespace(id=1, message="edited")
    session = _session(edit_message_side_effect=lambda *a, **kw: result)
    got = await session.edit_message("chat", 1, "edited")
    assert got is result
    session.raw_client.edit_message.assert_awaited_once()


@pytest.mark.anyio
async def test_publish_files_silent_reaches_send_file():
    sent = SimpleNamespace(id=1)
    session = _session(send_file_side_effect=lambda *a, **kw: sent)
    got = await session.publish_files("chat", "p.png", silent=True)
    assert got is sent
    session.raw_client.send_file.assert_awaited_once_with(
        "chat", "p.png", caption=None, schedule=None, silent=True
    )


@pytest.mark.anyio
async def test_publish_files_without_silent_keeps_kwargs_unchanged():
    sent = SimpleNamespace(id=2)
    session = _session(send_file_side_effect=lambda *a, **kw: sent)
    got = await session.publish_files("chat", "p.png")
    assert got is sent
    session.raw_client.send_file.assert_awaited_once_with("chat", "p.png", caption=None, schedule=None)


@pytest.mark.anyio
async def test_pin_message():
    session = _session(pin_message_side_effect=lambda *a, **kw: None)
    await session.pin_message("chat", 42, notify=True)
    session.raw_client.pin_message.assert_awaited_once_with("chat", 42, notify=True)


@pytest.mark.anyio
async def test_unpin_message():
    session = _session(unpin_message_side_effect=lambda *a: None)
    await session.unpin_message("chat", 42)
    session.raw_client.unpin_message.assert_awaited_once_with("chat", 42)


@pytest.mark.anyio
async def test_unpin_message_all():
    session = _session(unpin_message_side_effect=lambda *a: None)
    await session.unpin_message("chat")
    session.raw_client.unpin_message.assert_awaited_once_with("chat", None)


@pytest.mark.anyio
async def test_delete_messages():
    session = _session(delete_messages_side_effect=lambda *a: [SimpleNamespace(pts_count=2)])
    result = await session.delete_messages("chat", [1, 2])
    session.raw_client.delete_messages.assert_awaited_once_with("chat", [1, 2])
    assert result is not None


@pytest.mark.anyio
async def test_send_reaction_invokes_raw_api_with_emoji():
    session = _session()

    await session.send_reaction("chat", 42, "❤️")

    request = session.raw_client.invoke.await_args.args[0]
    assert request.peer == "chat"
    assert request.msg_id == 42
    assert [reaction.emoticon for reaction in request.reaction] == ["❤"]


@pytest.mark.anyio
async def test_send_reaction_invokes_raw_api_with_empty_vector_to_clear():
    session = _session()

    await session.send_reaction("chat", 42, None)

    request = session.raw_client.invoke.await_args.args[0]
    assert request.peer == "chat"
    assert request.msg_id == 42
    assert request.reaction == []


@pytest.mark.anyio
async def test_send_reaction_rejects_unsupported_emoji_before_raw_api():
    session = _session()

    with pytest.raises(TelegramReactionInvalidError):
        await session.send_reaction("chat", 42, "✅")

    session.raw_client.invoke.assert_not_awaited()


@pytest.mark.anyio
async def test_press_callback_button_invokes_the_callback_query():
    """(#2297) The press is one raw ``messages.getBotCallbackAnswer`` under the session's run."""
    session = _session()

    await session.press_callback_button("chat", 42, b"yes")

    request = session.raw_client.invoke.await_args.args[0]
    assert (request.peer, request.msg_id, request.data) == ("chat", 42, b"yes")


@pytest.mark.anyio
async def test_a_bot_that_keeps_silent_still_counts_the_press_as_delivered():
    """Telethon's own ``MessageButton.click`` reads the timeout as delivered: the
    callback query reached Telegram either way."""
    session = _session(invoke_side_effect=BotResponseTimeoutError(None))

    assert await session.press_callback_button("chat", 42, b"yes") is None

    session.raw_client.invoke.assert_awaited_once()


@pytest.mark.anyio
async def test_fetch_message_reaction_users_raw_invokes_request():
    client = FakeCliTelethonClient()

    await fetch_message_reaction_users_raw(client, "chat", 42, limit=10)

    call = client.invoke.await_args
    assert call is not None
    request = call.args[0]
    assert request.peer == "chat"
    assert request.id == 42
    assert request.limit == 10


# --- Batch 2: Media (#187) ---


@pytest.mark.anyio
async def test_download_media():
    session = _session(download_media_side_effect=lambda *a, **kw: "/tmp/photo.jpg")
    result = await session.download_media(SimpleNamespace(id=1), file="/tmp/photo.jpg")
    assert result == "/tmp/photo.jpg"
    session.raw_client.download_media.assert_awaited_once()


@pytest.mark.anyio
async def test_transport_session_reports_flood_from_awaitable():
    """Read-family flood (resolve): scoped report, account-wide column untouched (#1832)."""
    err = FloodWaitError(request=None, capture=0)
    err.seconds = 5
    pool = AsyncMock()
    pool._rate_limit_gate = TelegramRateLimitGate()
    session = TelegramTransportSession(
        FakeCliTelethonClient(entity_resolver=lambda _arg: err),
        phone="+7000",
        pool=pool,
    )

    with pytest.raises(HandledFloodWaitError) as exc_info:
        await session.get_entity("@channel")

    assert exc_info.value.info.wait_seconds == 5
    pool.report_family_flood.assert_awaited_once_with(
        "+7000", 5, "resolve", operation="telegram_resolve_entity"
    )
    pool.report_flood.assert_not_awaited()


@pytest.mark.anyio
async def test_transport_session_reports_flood_from_stream():
    """Read-family flood (history stream): scoped report (#1832)."""
    err = FloodWaitError(request=None, capture=0)
    err.seconds = 7

    class FloodingIterator:
        def __aiter__(self):
            return self

        async def __anext__(self):
            raise err

    pool = AsyncMock()
    pool._rate_limit_gate = TelegramRateLimitGate()
    session = TelegramTransportSession(
        FakeCliTelethonClient(iter_messages_factory=lambda *a, **kw: FloodingIterator()),
        phone="+7001",
        pool=pool,
    )

    with pytest.raises(HandledFloodWaitError) as exc_info:
        async for _msg in session.iter_messages("entity"):
            pass

    assert exc_info.value.info.wait_seconds == 7
    pool.report_family_flood.assert_awaited_once_with(
        "+7001", 7, "history", operation="telegram_stream_messages"
    )
    pool.report_flood.assert_not_awaited()


@pytest.mark.anyio
async def test_transport_session_closes_stream_iterator_on_flood():
    err = FloodWaitError(request=None, capture=0)
    err.seconds = 7

    class FloodingIterator:
        closed = False

        def __aiter__(self):
            return self

        async def __anext__(self):
            raise err

        async def aclose(self):
            self.closed = True

    iterator = FloodingIterator()
    pool = AsyncMock()
    session = TelegramTransportSession(
        FakeCliTelethonClient(iter_messages_factory=lambda *a, **kw: iterator),
        phone="+7001",
        pool=pool,
    )

    with pytest.raises(HandledFloodWaitError):
        async for _msg in session.iter_messages("entity"):
            pass

    assert iterator.closed is True
    pool.report_family_flood.assert_awaited_once()
    pool.report_flood.assert_not_awaited()


@pytest.mark.anyio
async def test_transport_session_reports_flood_from_raw_request():
    err = FloodWaitError(request=None, capture=0)
    err.seconds = 9
    pool = AsyncMock()
    session = TelegramTransportSession(
        FakeCliTelethonClient(invoke_side_effect=err),
        phone="+7002",
        pool=pool,
    )

    with pytest.raises(HandledFloodWaitError) as exc_info:
        await session(object())

    assert exc_info.value.info.wait_seconds == 9
    pool.report_flood.assert_awaited_once_with("+7002", 9)


# --- Batch 3: Participants (#188, #189) ---


@pytest.mark.anyio
async def test_get_participants():
    users = [SimpleNamespace(id=1, username="alice"), SimpleNamespace(id=2, username="bob")]
    session = _session(get_participants_side_effect=lambda *a, **kw: users)
    result = await session.get_participants("chat", limit=10, search="a")
    assert len(result) == 2
    session.raw_client.get_participants.assert_awaited_once()


@pytest.mark.anyio
async def test_stream_participants():
    users = [SimpleNamespace(id=1), SimpleNamespace(id=2)]
    session = _session(iter_participants_factory=lambda *a, **kw: AsyncIterMessages(users))
    collected = []
    async for u in session.stream_participants("chat"):
        collected.append(u)
    assert len(collected) == 2


@pytest.mark.anyio
async def test_edit_admin():
    session = _session(edit_admin_side_effect=lambda *a, **kw: None)
    await session.edit_admin("chat", "user", is_admin=True)
    session.raw_client.edit_admin.assert_awaited_once()


@pytest.mark.anyio
async def test_edit_permissions():
    session = _session(edit_permissions_side_effect=lambda *a, **kw: None)
    await session.edit_permissions("chat", "user", view_messages=False)
    session.raw_client.edit_permissions.assert_awaited_once()


@pytest.mark.anyio
async def test_kick_participant():
    session = _session(kick_participant_side_effect=lambda *a: None)
    await session.kick_participant("chat", "user")
    session.raw_client.kick_participant.assert_awaited_once_with("chat", "user")


# --- Batch 4: Stats, Folder, Read Acknowledge (#191, #192, #193) ---


@pytest.mark.anyio
async def test_edit_folder():
    session = _session(edit_folder_side_effect=lambda *a: None)
    await session.edit_folder("chat", 1)
    session.raw_client.edit_folder.assert_awaited_once_with("chat", 1)


@pytest.mark.anyio
async def test_send_read_acknowledge():
    session = _session(send_read_acknowledge_side_effect=lambda *a, **kw: True)
    result = await session.send_read_acknowledge("chat", max_id=100)
    assert result is True
    session.raw_client.send_read_acknowledge.assert_awaited_once()


@pytest.mark.anyio
async def test_send_read_acknowledge_no_max_id():
    session = _session(send_read_acknowledge_side_effect=lambda *a, **kw: True)
    await session.send_read_acknowledge("chat")
    session.raw_client.send_read_acknowledge.assert_awaited_once()


# --- base ---


def test_set_proxy():
    session = _session()
    session.set_proxy({"proxy_type": "socks5", "addr": "127.0.0.1", "port": 1080})
    session.raw_client.set_proxy.assert_called_once()


# --- uploads ---


@pytest.mark.anyio
async def test_upload_file():
    result = SimpleNamespace(id=42)
    session = _session(upload_file_side_effect=lambda *a, **kw: result)
    got = await session.upload_file("/tmp/photo.jpg")
    assert got is result
    session.raw_client.upload_file.assert_awaited_once()


# --- downloads ---


@pytest.mark.anyio
async def test_download_file():
    session = _session(download_file_side_effect=lambda *a, **kw: b"data")
    result = await session.download_file(SimpleNamespace(id=1), "/tmp/out.bin")
    assert result == b"data"


@pytest.mark.anyio
async def test_stream_download():
    chunks = [b"chunk1", b"chunk2"]
    session = _session(iter_download_factory=lambda *a, **kw: AsyncIterMessages(chunks))
    collected = []
    async for chunk in session.stream_download(SimpleNamespace(id=1)):
        collected.append(chunk)
    assert len(collected) == 2


# --- dialogs ---


@pytest.mark.anyio
async def test_stream_drafts():
    drafts = [SimpleNamespace(text="draft1")]
    session = _session(iter_drafts_factory=lambda: AsyncIterMessages(drafts))
    collected = []
    async for d in session.stream_drafts():
        collected.append(d)
    assert len(collected) == 1


@pytest.mark.anyio
async def test_get_drafts():
    drafts = [SimpleNamespace(text="hi")]
    session = _session(get_drafts_side_effect=lambda: drafts)
    result = await session.get_drafts()
    assert len(result) == 1


def test_conversation():
    mock_conv = MagicMock()
    session = _session(conversation_factory=lambda *a, **kw: mock_conv)
    result = session.conversation("bot")
    assert result is mock_conv


# --- users ---


@pytest.mark.anyio
async def test_is_bot():
    session = _session(is_bot_result=False)
    result = await session.is_bot()
    assert result is False


@pytest.mark.anyio
async def test_is_user_authorized():
    session = _session(authorized=True)
    result = await session.is_user_authorized()
    assert result is True


@pytest.mark.anyio
async def test_get_peer_id():
    session = _session(get_peer_id_side_effect=lambda p: 123456)
    result = await session.get_peer_id("@username")
    assert result == 123456


# --- chats ---


@pytest.mark.anyio
async def test_stream_admin_log():
    events = [SimpleNamespace(id=1), SimpleNamespace(id=2)]
    session = _session(iter_admin_log_factory=lambda *a, **kw: AsyncIterMessages(events))
    collected = []
    async for e in session.stream_admin_log("chat"):
        collected.append(e)
    assert len(collected) == 2


@pytest.mark.anyio
async def test_get_admin_log():
    events = [SimpleNamespace(id=1)]
    session = _session(get_admin_log_side_effect=lambda *a, **kw: events)
    result = await session.get_admin_log("chat")
    assert len(result) == 1


@pytest.mark.anyio
async def test_stream_profile_photos():
    photos = [SimpleNamespace(id=1)]
    session = _session(iter_profile_photos_factory=lambda *a, **kw: AsyncIterMessages(photos))
    collected = []
    async for p in session.stream_profile_photos("user"):
        collected.append(p)
    assert len(collected) == 1


@pytest.mark.anyio
async def test_get_profile_photos():
    photos = [SimpleNamespace(id=1), SimpleNamespace(id=2)]
    session = _session(get_profile_photos_side_effect=lambda *a, **kw: photos)
    result = await session.get_profile_photos("user")
    assert len(result) == 2


def test_action():
    session = _session(action_side_effect=lambda *a, **kw: MagicMock())
    result = session.action("chat", "typing")
    assert result is not None


@pytest.mark.anyio
async def test_get_permissions():
    perms = SimpleNamespace(send_messages=True, send_media=False)
    session = _session(get_permissions_side_effect=lambda *a: perms)
    result = await session.get_permissions("chat", "user")
    assert result.send_messages is True


# --- updates ---


@pytest.mark.anyio
async def test_set_receive_updates():
    session = _session(set_receive_updates_side_effect=lambda *a: None)
    await session.set_receive_updates(True)
    session.raw_client.set_receive_updates.assert_awaited_once()


@pytest.mark.anyio
async def test_run_until_disconnected():
    session = _session(run_until_disconnected_side_effect=lambda: None)
    await session.run_until_disconnected()
    session.raw_client.run_until_disconnected.assert_awaited_once()


def test_on():
    session = _session()
    session.on("event")
    session.raw_client.on.assert_called_once_with("event")


def test_add_event_handler():
    session = _session()

    def _cb():
        pass

    session.add_event_handler(_cb, "event")
    session.raw_client.add_event_handler.assert_called_once_with(_cb, "event")


def test_remove_event_handler():
    session = _session()

    def _cb():
        pass

    result = session.remove_event_handler(_cb, "event")
    session.raw_client.remove_event_handler.assert_called_once_with(_cb, "event")
    assert result is True


def test_list_event_handlers():
    session = _session()
    result = session.list_event_handlers()
    assert result == []


@pytest.mark.anyio
async def test_catch_up():
    session = _session(catch_up_side_effect=lambda: None)
    await session.catch_up()
    session.raw_client.catch_up.assert_awaited_once()


# --- bots ---


@pytest.mark.anyio
async def test_inline_query():
    results = [SimpleNamespace(id="1", title="result")]
    session = _session(inline_query_side_effect=lambda *a, **kw: results)
    got = await session.inline_query("@bot", "query")
    assert len(got) == 1


# --- buttons ---


def test_build_reply_markup():
    markup = SimpleNamespace(rows=[])
    session = _session(build_reply_markup_side_effect=lambda b: markup)
    result = session.build_reply_markup([["btn1"]])
    assert result is markup


# --- account ---


def test_takeout():
    ctx = MagicMock()
    session = _session(takeout_side_effect=lambda **kw: ctx)
    result = session.takeout(finalize=True)
    assert result is ctx


@pytest.mark.anyio
async def test_end_takeout():
    session = _session(end_takeout_side_effect=lambda s: None)
    await session.end_takeout(True)
    session.raw_client.end_takeout.assert_awaited_once_with(True)


@pytest.mark.anyio
async def test_delete_chat_uses_legacy_chat_request():
    session = _session(invoke_side_effect=lambda request: request)

    await session.delete_chat(333)

    from telethon.tl.functions.messages import DeleteChatRequest

    request = session.raw_client.invoke.await_args.args[0]
    assert isinstance(request, DeleteChatRequest)
    assert request.chat_id == 333


# --- stats (invoke_request) ---


@pytest.mark.anyio
async def test_get_broadcast_stats():
    stats = SimpleNamespace(period=SimpleNamespace(min_date=0, max_date=0))
    session = _session(invoke_side_effect=lambda req: stats)
    result = await session.get_broadcast_stats("channel")
    assert result is stats
    session.raw_client.invoke.assert_awaited_once()


# --- flood_sleep_threshold (#495) ---


class _FakeMaterializer(SessionMaterializer):
    """SessionMaterializer double: passthrough paths, no filesystem work."""

    def materialize(self, phone: str, session_string: str) -> str:
        return str(self.cache_dir / "session")

    def ensure_empty_env_file(self) -> str:
        return str(self.cache_dir / ".env")


@pytest.mark.anyio
async def test_telethon_cli_backend_disables_flood_auto_sleep(monkeypatch, tmp_path):
    """TelethonCliBackend.acquire_client must also set flood_sleep_threshold=0 (#495)."""
    fake_client = FakeCliTelethonClient()
    monkeypatch.setattr(
        "tg_agent.telegram.backends.telethon_cli_runtime.create_client",
        lambda namespace: fake_client,
    )

    backend = TelethonCliBackend(TelegramAuth(1, "hash"), _FakeMaterializer(tmp_path))

    lease = await backend.acquire_client(
        Account(phone="+70001112233", session_string="session-xyz")
    )

    assert fake_client.flood_sleep_threshold == 0
    assert lease.phone == "+70001112233"
    assert lease.backend_name == "telethon_cli"


@pytest.mark.anyio
async def test_telethon_cli_backend_applies_proxy_before_connect(monkeypatch, tmp_path):
    """TG_PROXY travels through TelethonCliBackend as a pre-connect set_proxy call."""
    fake_client = FakeCliTelethonClient()
    fake_client.set_proxy = MagicMock()
    monkeypatch.setattr(
        "tg_agent.telegram.backends.telethon_cli_runtime.create_client",
        lambda namespace: fake_client,
    )

    proxy = {"proxy_type": "socks5", "addr": "h", "port": 1080, "rdns": True}
    backend = TelethonCliBackend(TelegramAuth(1, "hash", proxy), _FakeMaterializer(tmp_path))

    lease = await backend.acquire_client(
        Account(phone="+70001112233", session_string="session-xyz")
    )

    fake_client.set_proxy.assert_called_once_with(proxy)
    assert lease.backend_name == "telethon_cli"


@pytest.mark.anyio
async def test_telethon_cli_backend_disconnects_partial_client_on_acquire_error(monkeypatch, tmp_path):
    fake_client = FakeCliTelethonClient(probe_result=sqlite3.OperationalError("database is locked"))
    monkeypatch.setattr(
        "tg_agent.telegram.backends.telethon_cli_runtime.create_client",
        lambda namespace: fake_client,
    )

    backend = TelethonCliBackend(TelegramAuth(1, "hash"), _FakeMaterializer(tmp_path))

    with pytest.raises(sqlite3.OperationalError, match="database is locked"):
        await backend.acquire_client(
            Account(phone="+70001112233", session_string="session-xyz")
        )

    fake_client.disconnect.assert_awaited_once()


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("probe_result", "expected"),
    [
        (
            FloodWaitError(request=GetStateRequest(), capture=120),
            None,
        ),
        (
            UnauthorizedError(request=None, message="AUTH_KEY_UNREGISTERED"),
            "Session is no longer valid for +70001112233",
        ),
    ],
    ids=["floodwait_is_a_refusal", "unauthorized_keeps_the_verdict"],
)
async def test_telethon_cli_backend_probe_verdicts_are_separate(
    monkeypatch, tmp_path, probe_result, expected
):
    """#2238 on the telethon-cli path: a probe FloodWait is a wait with a
    deadline (the shared refusal root the pool defers on), never the
    invalid-session verdict — that stays reserved for revoked authorization.
    #2271: the wait is Telegram's answer, so the refusal carries the RPC it
    named and the telegram source — never a local-guard verdict."""
    from telethon_floodgate import TelegramRateLimitedError

    from tg_agent.telegram.backends import BackendAcquireError

    fake_client = FakeCliTelethonClient(probe_result=probe_result)
    monkeypatch.setattr(
        "tg_agent.telegram.backends.telethon_cli_runtime.create_client",
        lambda namespace: fake_client,
    )

    backend = TelethonCliBackend(TelegramAuth(1, "hash"), _FakeMaterializer(tmp_path))

    if expected is None:
        with pytest.raises(TelegramRateLimitedError) as excinfo:
            await backend.acquire_client(
                Account(phone="+70001112233", session_string="session-xyz")
            )
        assert excinfo.value.phone == "+70001112233"
        assert excinfo.value.category == "auth"
        assert excinfo.value.retry_after_sec == 120.0
        assert excinfo.value.__cause__ is probe_result
        assert not isinstance(excinfo.value, BackendAcquireError)
        # #2271: server wait, not a local flood-guard refusal.
        assert excinfo.value.__dict__.get("rpc") == "GetStateRequest"
        assert excinfo.value.__dict__.get("source") == "telegram"
    else:
        with pytest.raises(BackendAcquireError, match="Session is no longer valid"):
            await backend.acquire_client(
                Account(phone="+70001112233", session_string="session-xyz")
            )
    fake_client.disconnect.assert_awaited_once()


# ------------------------------------------------------------------
# Mutation slice #6 killer tests: proactive gate reservation contract
# ------------------------------------------------------------------


def _gated_session(gate):
    session = TelegramTransportSession(FakeCliTelethonClient())
    return session.with_flood_context(
        phone="+7000", pool=SimpleNamespace(_rate_limit_gate=gate)
    )


def test_reserve_gate_slot_passes_phone_category_and_slots():
    """The gate sees the session phone, the resolved category and the slot
    count: slots=1 reserves bare, slots>1 carries the count, per-peer always
    carries it (#mutation slice 6)."""
    from telethon_floodgate import TelegramRateLimitGate

    gate = TelegramRateLimitGate()
    gate.category_for = MagicMock(return_value="send")
    gate.try_acquire = MagicMock(return_value=0)
    session = _gated_session(gate)

    session._reserve_gate_slot("telegram_op")
    gate.try_acquire.assert_called_once_with("+7000", "send")

    gate.try_acquire.reset_mock()
    session._reserve_gate_slot("telegram_op", slots=3)
    gate.try_acquire.assert_called_once_with("+7000", "send", slots=3)

    gate.try_acquire.reset_mock()
    session._reserve_gate_slot("telegram_op", category="send_peer", peer="@chan")
    gate.try_acquire.assert_called_once_with("+7000", "send_peer", slots=1, peer="@chan")


def test_reserve_gate_slot_boundary_and_raised_contracts():
    """Any positive retry_after defers — including exactly 1 — and the raised
    errors carry phone + peer/category + retry seconds (#mutation slice 6)."""
    from telethon_floodgate import TelegramRateLimitGate

    from tg_agent.telegram.backends import TelegramPeerRateLimitedError, TelegramRateLimitedError

    gate = TelegramRateLimitGate()
    gate.category_for = MagicMock(return_value="send")
    gate.try_acquire = MagicMock(return_value=1)
    session = _gated_session(gate)

    with pytest.raises(TelegramPeerRateLimitedError) as peer_exc:
        session._reserve_gate_slot("op", category="send_peer", peer="@chan")
    assert peer_exc.value.phone == "+7000"
    assert peer_exc.value.peer == "@chan"
    assert peer_exc.value.retry_after_sec == 1

    gate.try_acquire.return_value = 7
    with pytest.raises(TelegramRateLimitedError) as cat_exc:
        session._reserve_gate_slot("op")
    assert cat_exc.value.phone == "+7000"
    assert cat_exc.value.category == "send"
    assert cat_exc.value.retry_after_sec == 7

    # retry_after == 0 → reserved, nothing raised.
    gate.try_acquire.return_value = 0
    session._reserve_gate_slot("op")


# --- Schema drift: TypeNotFoundError ≠ «нет такого чата» (#1549) ---


@pytest.mark.anyio
async def test_transport_session_translates_type_not_found_error_to_schema_drift():
    err = TypeNotFoundError(0x1C32B11C, b"\x1c\xb12\x1c")
    pool = AsyncMock()
    session = TelegramTransportSession(
        FakeCliTelethonClient(entity_resolver=lambda _arg: err),
        phone="+7003",
        pool=pool,
    )

    with pytest.raises(SchemaDriftError) as exc_info:
        await session.get_entity("@channel")

    text = str(exc_info.value)
    # Самоописывающее сообщение вместо телетоновского «Could not find …».
    assert "schema mismatch" in text
    assert "NOT a missing user or chat" in text
    assert "during telegram_resolve_entity" in text
    assert "Could not find a matching Constructor ID" not in text
    assert exc_info.value.invalid_constructor_id == 0x1C32B11C
    # Регресс: isinstance-классификаторы (unknown_tl_type_note в коллекторе) не сломаны.
    assert isinstance(exc_info.value, TypeNotFoundError)
    assert unknown_tl_type_note(exc_info.value) is not None


@pytest.mark.anyio
async def test_transport_session_translates_schema_drift_from_stream():
    err = TypeNotFoundError(0x1C32B11C, b"\x1c\xb12\x1c")

    class DriftIterator:
        def __aiter__(self):
            return self

        async def __anext__(self):
            raise err

    pool = AsyncMock()
    session = TelegramTransportSession(
        FakeCliTelethonClient(iter_messages_factory=lambda *a, **kw: DriftIterator()),
        phone="+7004",
        pool=pool,
    )

    with pytest.raises(SchemaDriftError) as exc_info:
        async for _msg in session.iter_messages("entity"):
            pass

    assert "schema mismatch during telegram_stream_messages" in str(exc_info.value)
    pool.report_flood.assert_not_awaited()


@pytest.mark.anyio
async def test_transport_session_leaves_entity_not_found_errors_untouched():
    # Настоящее «нет такой сущности» (ValueError от Telethon) схемным дрифтом
    # не маскируется — проходит через _run как было.
    err = ValueError("Could not find the input entity for PeerChannel(123)")
    pool = AsyncMock()
    session = TelegramTransportSession(
        FakeCliTelethonClient(entity_resolver=lambda _arg: err),
        phone="+7005",
        pool=pool,
    )

    with pytest.raises(ValueError) as exc_info:
        await session.get_entity("@channel")

    assert "input entity" in str(exc_info.value)
    assert not isinstance(exc_info.value, SchemaDriftError)


# --- one backend for every client: telethon-cli (#1681, #2285) ---
#
# The router hands every client to the telethon-cli backend, an ephemeral one
# included, and a session-owner relay, when present, takes every request. A
# failure of the CLI is the operation's failure: nothing else is built. All of
# it offline — transport doubles at the create_client seam, and, for the session
# contract, the real telethon-cli and Telethon with the connect step stubbed.

PHONE_1681 = "+15550000001"
SESSION_1681 = "session-1681"


def _account_1681() -> Account:
    return Account(phone=PHONE_1681, session_string=SESSION_1681, is_active=True)


class _RecordingBackend:
    """Backend behaviour double: records its calls, answers a lease or raises ``error``."""

    name: str
    error: Exception | None
    calls: list[tuple[Account, bool]]
    released: list[BackendClientLease]

    def __init__(self, error: Exception | None = None) -> None:
        self.error = error
        self.calls = []
        self.released = []

    async def acquire_client(self, account: Account, *, ephemeral: bool = False):
        self.calls.append((account, ephemeral))
        if self.error is not None:
            raise self.error
        return BackendClientLease(
            phone=account.phone,
            session=TelegramTransportSession(SimpleNamespace()),
            backend_name=self.name,
        )

    async def release(self, lease: BackendClientLease) -> None:
        self.released.append(lease)


class _RecordingPrimary(_RecordingBackend, TelethonCliBackend):
    name = "telethon_cli"


def _calls(backend: _RecordingBackend) -> list[tuple[str, bool]]:
    return [(account.phone, ephemeral) for account, ephemeral in backend.calls]


def _without_telethon_cli(monkeypatch) -> None:
    """The process telethon-cli could not be imported into: what the module keeps of it."""
    monkeypatch.setattr(backends_module, "telethon_cli_runtime", None)
    monkeypatch.setattr(backends_module, "_TELETHON_CLI_IMPORT_ERROR", "No module named 'telethon_cli'")


@pytest.fixture
def session_lock_calls(monkeypatch) -> list[str]:
    """The cross-process session lock (#1548) as a recording no-op."""
    calls: list[str] = []

    async def _record(session_string: str, *, phone: str) -> None:
        calls.append(session_string)

    monkeypatch.setattr(backends_module, "acquire_session_lock", _record)
    return calls


@pytest.mark.anyio
@pytest.mark.parametrize("force_native", [False, True])
async def test_router_hands_every_client_to_telethon_cli(force_native, session_lock_calls):
    """Whatever an operator configured and whatever the lease is for (#2285): the
    telethon-cli backend builds it — an ephemeral one (``force_native``, the name
    predates #2285) included. Exactly one backend runs, the session lock is taken
    once per direct acquire, and the release returns to the backend that built the
    lease."""
    primary = _RecordingPrimary()
    router = BackendRouter(primary=primary)

    lease = await router.acquire_client(_account_1681(), force_native=force_native)
    await router.release(lease)

    assert lease.backend_name == "telethon_cli"
    assert (_calls(primary), primary.released) == ([(PHONE_1681, force_native)], [lease])
    assert session_lock_calls == [SESSION_1681]


@pytest.mark.anyio
async def test_a_failed_cli_acquire_is_the_operations_failure(session_lock_calls):
    """No fallback (#2285): the CLI's refusal is the operation's failure. The native
    client factory would answer this acquire with the suite's own ``AssertionError``
    (tests/conftest.py) — a different exception, so reaching it fails this test."""
    refusal = TelethonCliRequiredError("telethon-cli could not build the Telegram client")
    router = BackendRouter(primary=_RecordingPrimary(error=refusal))

    with pytest.raises(TelethonCliRequiredError, match="could not build") as caught:
        await router.acquire_client(_account_1681())

    assert caught.value is refusal
    assert session_lock_calls == [SESSION_1681]


@pytest.mark.anyio
async def test_a_pool_that_owns_its_connections_is_refused_without_telethon_cli(monkeypatch):
    """The refusal comes where the operation begins — the router is built, before any
    account is touched — and says what to do. The backend is never asked."""
    _without_telethon_cli(monkeypatch)
    primary = _RecordingPrimary()

    with pytest.raises(TelethonCliRequiredError, match="pip install telethon-cli") as caught:
        BackendRouter(primary=primary)

    assert "required for every Telegram operation" in str(caught.value)
    assert "No module named 'telethon_cli'" in str(caught.value)
    assert primary.calls == []


@pytest.mark.anyio
async def test_the_backend_refuses_before_it_builds_anything_without_the_cli(monkeypatch):
    _without_telethon_cli(monkeypatch)
    materializer = MagicMock()
    materializer.materialize.side_effect = AssertionError("a session was materialized")

    with pytest.raises(TelethonCliRequiredError, match="required for every Telegram operation"):
        await TelethonCliBackend(TelegramAuth(1, "hash"), materializer).acquire_client(_account_1681())

    materializer.materialize.assert_not_called()
    materializer.ensure_empty_env_file.assert_not_called()


class _RelayConnection:
    """The session owner's connection as RelayBackend sees it: no network, one call."""

    is_open = True

    def __init__(self) -> None:
        self.phones = {PHONE_1681}
        self.calls: list[tuple[str, dict]] = []

    async def refresh_phones(self) -> list[str]:
        return [PHONE_1681]

    async def call(self, op: str, **fields):
        self.calls.append((op, fields))
        return []


@pytest.mark.anyio
@pytest.mark.parametrize("force_native", [False, True])
async def test_relay_takes_every_request_when_present(force_native, session_lock_calls):
    """A relayed pool never touches the auth key (#1868): whatever force_native says,
    the session owner's connection serves the account. No session lock, no direct
    backend runs, and the release closes the relayed client through the relay
    backend alone."""
    primary = _RecordingPrimary()
    connection = _RelayConnection()
    router = BackendRouter(
        primary=primary,
        relay=RelayBackend(connection, api_id=1, api_hash="hash"),
    )

    lease = await router.acquire_client(_account_1681(), force_native=force_native)
    raw = lease.session.raw_client

    assert lease.backend_name == "relay"
    assert raw.is_connected() and raw.flood_sleep_threshold == 0
    assert connection.calls == [("entities", {"phone": PHONE_1681})]

    await router.release(lease)

    assert not raw.is_connected()
    assert (primary.calls, session_lock_calls) == ([], [])


@pytest.mark.anyio
async def test_a_relayed_pool_needs_no_telethon_cli(monkeypatch):
    """The owner's connection is the one that reaches Telegram, and the owner builds
    it through telethon-cli in its own process: a relayed pool opens without the CLI."""
    _without_telethon_cli(monkeypatch)
    primary = _RecordingPrimary()

    router = BackendRouter(primary=primary, relay=RelayBackend(_RelayConnection(), api_id=1, api_hash="hash"))
    lease = await router.acquire_client(_account_1681())

    assert lease.backend_name == "relay"
    assert primary.calls == []


def _synthetic_session_string() -> str:
    """A structurally valid StringSession: a made-up key and a documentation address."""
    session = StringSession()
    session.set_dc(2, "203.0.113.1", 443)
    session.auth_key = AuthKey(b"\x01" * 256)
    return session.save()


def _guarding_preparer(phone: str):
    """The pool's preparer as a real ``ClientPool`` passes it — ``bind_rpc_guard``, on the
    smallest pool shape the guard reads — for a backend built without a pool (#2285: a
    live client is refused unless the preparer left the guard on it)."""
    pool = SimpleNamespace(_rate_limit_gate=TelegramRateLimitGate())

    def _prepare(client: Any, account: Account) -> None:
        bind_rpc_guard(client, pool, phone)

    return _prepare


async def _acquire_real_client(monkeypatch, tmp_path, *, base_logger=None):
    """``TelethonCliBackend.acquire_client`` on the real telethon-cli
    ``create_client`` and the real ``SessionMaterializer``, the connect step
    stubbed out: the real stack, no network. Call from a test marked
    ``real_materializer``. Returns the lease and the namespace telethon-cli got."""
    for name in (
        "TG_API_ID",
        "TG_API_HASH",
        "TG_SESSION",
        "TG_PASSWORD",
        "TG_PROXY",
        "TELETHON_API_ID",
        "TELETHON_API_HASH",
        "TELETHON_SESSION",
        "TELETHON_PASSWORD",
        "TELETHON_PROXY",
    ):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("XDG_CONFIG_HOME", str(tmp_path / "xdg"))  # no user-level telethon-cli config
    namespaces: list[SimpleNamespace] = []

    def _create_client(namespace):
        namespaces.append(namespace)
        return _REAL_CREATE_CLIENT(namespace)

    monkeypatch.setattr(telethon_cli_runtime, "create_client", _create_client)
    # The connect+authorize funnel stubbed as a whole (#2238): the strict probe
    # replaces the Telethon is_user_authorized swallow, and the real stack must
    # not touch the network.
    monkeypatch.setattr(
        TelegramAuth, "connect_and_authorize_saved_session", AsyncMock(return_value=True)
    )
    backend = TelethonCliBackend(
        TelegramAuth(12345, "test_hash"),
        SessionMaterializer(tmp_path / "sessions"),
        client_logger_provider=None if base_logger is None else (lambda phone: base_logger),
        client_preparer=_guarding_preparer(PHONE_1681),
    )

    lease = await backend.acquire_client(
        Account(phone=PHONE_1681, session_string=_synthetic_session_string())
    )
    return lease, namespaces[0]


@pytest.mark.anyio
@pytest.mark.real_materializer
async def test_cli_backend_opens_the_materialized_db_session(monkeypatch, tmp_path):
    """The session source stays the project DB: the account's session string is
    materialized into the session cache, and the client telethon-cli builds opens
    exactly that file with that key. telethon-cli's own login store takes no
    part — no 2FA password, an empty env file instead of the project ``.env``."""
    lease, namespace = await _acquire_real_client(monkeypatch, tmp_path)
    session = lease.session.raw_client.session
    assert isinstance(lease.session.raw_client, TelegramClient) and session is not None
    try:
        cache = tmp_path / "sessions"
        assert (namespace.api_id, namespace.api_hash) == (12345, "test_hash")
        assert namespace.session == str(cache / "15550000001")
        assert namespace.password is None
        assert namespace.env_file == str(cache / ".telethon-cli.env")

        assert Path(session.filename) == cache / "15550000001.session"
        assert session.auth_key.key == b"\x01" * 256
        assert (session.dc_id, session.server_address, session.port) == (2, "203.0.113.1", 443)
    finally:
        await lease.session.close()


@pytest.mark.anyio
@pytest.mark.real_materializer
async def test_cli_client_keeps_telethon_default_reconnect_budget(monkeypatch, tmp_path):
    """What the #1681 audit found, against the installed Telethon. The native
    path builds its clients with ``connection_retries=None, retry_delay=2``; the
    CLI path cannot: ``create_client()`` forwards no TelegramClient kwargs, and
    MTProtoSender captures both in its own ``__init__`` — Telethon's default
    stays (5 attempts 1 s apart). Flip this test once telethon-cli forwards the
    kwargs and the backend passes them. The watchdog logger is bound all the
    same: the sender reads its logger on every line."""
    base = logging.getLogger("telethon.tgcf.test1681")
    lease, _namespace = await _acquire_real_client(monkeypatch, tmp_path, base_logger=base)
    client = lease.session.raw_client
    # Telethon annotates connection_retries as int, though None (unlimited) is documented.
    native = TelegramClient(
        StringSession(), 1, "x", connection_retries=None, retry_delay=2  # type: ignore[arg-type]
    )
    try:
        assert (client._sender._retries, client._sender._delay) == (5, 1)
        assert (native._sender._retries, native._sender._delay) == (None, 2)
        assert client._sender._log.name == f"{base.name}.network.mtprotosender"
    finally:
        await lease.session.close()


class _PrivateWriteSpy:
    """A client double recording every private (underscored) attribute write
    made on it: the private surface a backend leaves on a client."""

    private_writes: list[str]
    flood_sleep_threshold: int  # the public knob, set through __init__
    _log: logging.Logger  # what bind_telethon_base_logger leaves behind

    def __init__(self, **public: Any) -> None:
        object.__setattr__(self, "private_writes", [])
        for name, value in public.items():
            setattr(self, name, value)

    def __setattr__(self, name: str, value: Any) -> None:
        if name.startswith("_"):
            self.private_writes.append(name)
        object.__setattr__(self, name, value)

    async def __call__(self, request):
        """The strict saved-session probe calls the client with its RPC (#2238)."""
        return None


@pytest.mark.anyio
@pytest.mark.parametrize("watchdog_logger", [False, True])
async def test_cli_backend_leaves_only_the_watchdog_logger_on_a_client(
    monkeypatch, tmp_path, watchdog_logger
):
    """#1681 wants no private Telethon write on clients built through
    telethon-cli. One remains and is pinned here: ``create_client()`` exposes no
    ``base_logger=``, so the MTProto watchdog (#556) needs
    ``bind_telethon_base_logger`` — the client's loggers mapping and the
    sender's logger. Everything else is public API; a new private write fails
    here. The pool's RPC guard keeps its own marker on the client and is not in
    this picture."""
    client = _PrivateWriteSpy(
        flood_sleep_threshold=60,
        connect=AsyncMock(),
        is_user_authorized=AsyncMock(return_value=True),
    )
    sender = _PrivateWriteSpy()
    object.__setattr__(client, "_sender", sender)  # what Telethon's __init__ leaves behind
    monkeypatch.setattr(telethon_cli_runtime, "create_client", lambda namespace: client)
    base = logging.getLogger("telethon.tgcf.test1681")
    backend = TelethonCliBackend(
        TelegramAuth(1, "hash"),
        _FakeMaterializer(tmp_path),
        client_logger_provider=(lambda phone: base) if watchdog_logger else None,
    )

    lease = await backend.acquire_client(_account_1681())

    assert lease.backend_name == "telethon_cli"
    assert client.flood_sleep_threshold == 0
    expected = ["_log"] if watchdog_logger else []
    assert (client.private_writes, sender.private_writes) == (expected, expected)
    if watchdog_logger:
        assert sender._log.name == f"{base.name}.network.mtprotosender"


# --- telethon-cli is required (#2285): refused before a request, never unprotected ---
#
# The seam this project holds for telethon-cli #8 — landed as #9 — is
# ``TelethonCliBackend._protect``: in goes the client ``create_client`` built, already
# carrying the CLI's own per-command gate; the seam hands that attach off to the pool's
# dispatch guard (``has_rpc_guard``) — one shared gate before connect — and a live
# client whose hand-off or protection fails never connects.


def _live_client() -> tuple[TelegramClient, AsyncMock, AsyncMock]:
    """A real Telethon client that must never reach the network in these tests, with the
    two calls a connect would make as recording doubles: the client, ``connect`` and
    ``is_user_authorized``."""
    client = TelegramClient(StringSession(), 1, "offline")
    connect, authorized = AsyncMock(), AsyncMock()
    client.connect = connect  # type: ignore[method-assign]
    client.is_user_authorized = authorized  # type: ignore[method-assign]
    return client, connect, authorized


@pytest.mark.anyio
async def test_a_live_client_without_flood_protection_never_connects(monkeypatch, tmp_path):
    client, connect, authorized = _live_client()
    monkeypatch.setattr(telethon_cli_runtime, "create_client", lambda namespace: client)
    backend = TelethonCliBackend(TelegramAuth(1, "hash"), _FakeMaterializer(tmp_path))

    with pytest.raises(TelethonCliRequiredError, match="flood protection did not attach"):
        await backend.acquire_client(_account_1681())

    connect.assert_not_awaited()
    authorized.assert_not_awaited()


@pytest.mark.anyio
async def test_a_prepared_live_client_is_guarded_before_it_connects(monkeypatch, tmp_path):
    client, _connect, _authorized = _live_client()
    monkeypatch.setattr(telethon_cli_runtime, "create_client", lambda namespace: client)
    backend = TelethonCliBackend(
        TelegramAuth(1, "hash"), _FakeMaterializer(tmp_path), client_preparer=_guarding_preparer(PHONE_1681)
    )
    guarded_when_connecting = []

    async def _connecting(self, client, *, phone=""):
        guarded_when_connecting.append(has_rpc_guard(client))
        return True

    monkeypatch.setattr(TelegramAuth, "connect_and_authorize_saved_session", _connecting)

    lease = await backend.acquire_client(_account_1681())

    assert lease.backend_name == "telethon_cli"
    assert guarded_when_connecting == [True]
    await lease.session.close()


@pytest.mark.anyio
async def test_a_protection_that_cannot_initialize_leaves_nothing_to_connect(monkeypatch, tmp_path):
    client, connect, _authorized = _live_client()
    monkeypatch.setattr(telethon_cli_runtime, "create_client", lambda namespace: client)
    failure = ValueError("Owned Telethon clients must preserve the native dispatch contract")

    def _refuse(client, account):
        raise failure

    backend = TelethonCliBackend(TelegramAuth(1, "hash"), _FakeMaterializer(tmp_path), client_preparer=_refuse)

    with pytest.raises(TelethonCliRequiredError, match="could not be initialized") as caught:
        await backend.acquire_client(_account_1681())

    assert str(failure) in str(caught.value)
    assert caught.value.__cause__ is failure
    connect.assert_not_awaited()


def _attach_cli_gate(client: TelegramClient) -> Any:
    """The attach telethon-cli #9 makes inside ``create_client``: its own fresh
    per-command gate, keyed by the session, before the client is returned."""
    return attach_rpc_gate(client, TelegramRateLimitGate(), "cli-session", gate_wait_max_sec=60.0)


@pytest.mark.anyio
async def test_the_cli_gate_is_handed_off_to_the_pool_guard(monkeypatch, tmp_path):
    """telethon-cli #9 attaches its own per-command gate inside create_client. The
    pool's guard replaces it before connect — exactly one attachment left on the
    client, the shared one that carries this app's budgets (#1681). Nothing is sent
    in between: the funnel's connect is the only step the client is ever handed to."""
    client, connect, _authorized = _live_client()
    cli_gate = _attach_cli_gate(client)
    monkeypatch.setattr(telethon_cli_runtime, "create_client", lambda namespace: client)
    backend = TelethonCliBackend(
        TelegramAuth(1, "hash"), _FakeMaterializer(tmp_path), client_preparer=_guarding_preparer(PHONE_1681)
    )
    monkeypatch.setattr(
        TelegramAuth, "connect_and_authorize_saved_session", AsyncMock(return_value=True)
    )

    lease = await backend.acquire_client(_account_1681())

    guard = client._tg_owned_rpc_guard
    assert has_rpc_guard(client)
    # Exactly one floodgate attachment, and it is the pool's: the CLI's own gate is
    # detached, the marker holds the owned guard's handle.
    assert client._telethon_floodgate_dispatch is guard.handle
    assert guard.handle is not cli_gate
    connect.assert_not_awaited()
    await lease.session.close()


@pytest.mark.anyio
async def test_an_unrecognized_foreign_attach_refuses_the_client(monkeypatch, tmp_path):
    """A gate marker that is not the shared gate's handle cannot be handed off; the
    pool's guard then cannot bind over it and the client is refused, never connected
    unprotected — the same fail-closed verdict a second attach has always raised."""
    client, connect, _authorized = _live_client()
    client._telethon_floodgate_dispatch = object()  # an attach this process cannot name
    monkeypatch.setattr(telethon_cli_runtime, "create_client", lambda namespace: client)
    backend = TelethonCliBackend(
        TelegramAuth(1, "hash"), _FakeMaterializer(tmp_path), client_preparer=_guarding_preparer(PHONE_1681)
    )

    with pytest.raises(TelethonCliRequiredError, match="could not be initialized"):
        await backend.acquire_client(_account_1681())

    connect.assert_not_awaited()


@pytest.mark.anyio
async def test_a_hand_off_that_fails_refuses_before_anything_is_sent(monkeypatch, tmp_path):
    client, connect, _authorized = _live_client()
    _attach_cli_gate(client)
    monkeypatch.setattr(
        backends_module,
        "detach_unowned_rpc_gate",
        MagicMock(side_effect=RuntimeError("detach boom")),
    )
    monkeypatch.setattr(telethon_cli_runtime, "create_client", lambda namespace: client)
    backend = TelethonCliBackend(
        TelegramAuth(1, "hash"), _FakeMaterializer(tmp_path), client_preparer=_guarding_preparer(PHONE_1681)
    )

    with pytest.raises(TelethonCliRequiredError, match="handed off") as caught:
        await backend.acquire_client(_account_1681())

    assert "Nothing was sent to Telegram" in str(caught.value)
    connect.assert_not_awaited()


@pytest.mark.anyio
@pytest.mark.real_materializer
async def test_the_real_cli_client_ends_guarded_by_the_pool_guard_alone(monkeypatch, tmp_path):
    """The real telethon-cli ``create_client`` — whatever it attaches (its own gate on
    #9 and later, nothing before) — ends with exactly one floodgate attachment on the
    lease's client: the pool's OwnedRpcGuard, bound before connect. The funnel is
    stubbed, so nothing reaches the network."""
    lease, _namespace = await _acquire_real_client(monkeypatch, tmp_path)
    client = lease.session.raw_client
    try:
        assert isinstance(client, TelegramClient) and has_rpc_guard(client)
        assert client._telethon_floodgate_dispatch is client._tg_owned_rpc_guard.handle
    finally:
        await lease.session.close()


@pytest.mark.anyio
async def test_a_client_the_cli_cannot_build_is_an_actionable_refusal(monkeypatch, tmp_path):
    """telethon-cli words its own refusals (a proxy without python-socks, conflicting
    environment): the backend keeps the words, and nothing is sent."""
    refusal = CLIError("A proxy is configured but python-socks is not installed")
    monkeypatch.setattr(telethon_cli_runtime, "create_client", MagicMock(side_effect=refusal))
    backend = TelethonCliBackend(TelegramAuth(1, "hash"), _FakeMaterializer(tmp_path))

    with pytest.raises(TelethonCliRequiredError, match="python-socks is not installed") as caught:
        await backend.acquire_client(_account_1681())

    assert "Nothing was sent to Telegram" in str(caught.value)
    assert caught.value.__cause__ is refusal


@pytest.mark.anyio
async def test_subprocess_transport_is_refused_before_anything_is_built():
    materializer = MagicMock()
    backend = TelethonCliBackend(TelegramAuth(1, "hash"), materializer, transport="subprocess")

    with pytest.raises(TelethonCliRequiredError, match="TG_CLI_TRANSPORT") as caught:
        await backend.acquire_client(_account_1681())

    assert "Nothing was sent to Telegram" in str(caught.value)
    materializer.materialize.assert_not_called()
    materializer.ensure_empty_env_file.assert_not_called()


@pytest.mark.anyio
async def test_an_ephemeral_client_gets_no_watchdog_logger(monkeypatch, tmp_path):
    """#817 on the one backend there is: a short-lived client never replaces the pooled
    one, and the per-phone watchdog logger would misattribute its warnings to the
    phone — reconnecting the healthy pooled client."""
    provider = MagicMock()
    monkeypatch.setattr(telethon_cli_runtime, "create_client", lambda namespace: FakeCliTelethonClient())
    backend = TelethonCliBackend(
        TelegramAuth(1, "hash"), _FakeMaterializer(tmp_path), client_logger_provider=provider
    )

    await backend.acquire_client(_account_1681(), ephemeral=True)

    provider.assert_not_called()

    await backend.acquire_client(_account_1681())

    provider.assert_called_once_with(PHONE_1681)
