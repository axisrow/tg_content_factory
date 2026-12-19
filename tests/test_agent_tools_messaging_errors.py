"""Tests for src/agent/tools/messaging.py — exception paths, validation, entity resolution."""
from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from tests.agent_tools_helpers import _get_tool_handlers, _text
from tests.helpers import channel_member
from tg_agent.database import Database


class SnapshotClientPool:
    def __init__(self):
        self.clients = {"+79001234567": object()}

    def connected_phones(self):
        return set(self.clients)


class DisconnectingIterClient:
    def __init__(self, entity, messages):
        self.entity = entity
        self.messages = list(messages)
        self.disconnected = False

    async def get_entity(self, cid):
        if self.disconnected:
            raise RuntimeError("client disconnected before get_entity")
        return self.entity

    async def disconnect(self):
        self.disconnected = True

    async def iter_messages(self, entity, **kwargs):
        if self.disconnected:
            raise RuntimeError("client disconnected before iter_messages")
        for message in self.messages:
            yield message


class DisconnectingReleasePool:
    def __init__(self, phone, client):
        self.clients = {phone: object()}
        self.client = client
        self.release_calls = []

    async def get_native_client_by_phone(self, phone):
        return self.client, phone

    async def release_client(self, phone):
        self.release_calls.append(phone)
        await self.client.disconnect()


@pytest.fixture
def mock_db():
    db = MagicMock(spec=Database)
    db.get_accounts = AsyncMock(return_value=[
        SimpleNamespace(id=1, phone="+79001234567", is_primary=True)
    ])
    return db


@pytest.fixture
def mock_pool():
    pool = MagicMock()
    # resolve_entity (#1187) and resolve_photo_target (#1179) release the lease
    # they acquire; mock pools that flow through them need an awaitable release.
    pool.release_client = AsyncMock()
    return pool


def _make_client():
    """Create a mock Telethon-like client."""
    client = MagicMock()
    client.send_message = AsyncMock()
    client.edit_message = AsyncMock()
    client.delete_messages = AsyncMock()
    # The production shape of a message lookup (#2195): a plain call returning
    # an async iterator whose every id belongs to this conversation.
    async def _iter_messages(conversation, ids=None, **_kwargs):
        for _message_id in ids or ():
            yield SimpleNamespace(id=_message_id, peer_id=conversation)

    client.iter_messages = _iter_messages
    client.forward_messages = AsyncMock()
    client.pin_message = AsyncMock()
    client.unpin_message = AsyncMock()
    client.download_media = AsyncMock(return_value="/tmp/test.png")
    client.get_participants = AsyncMock(return_value=[])
    client.edit_admin = AsyncMock()
    client.edit_permissions = AsyncMock()
    client.kick_participant = AsyncMock()
    # A kick, a restriction or a demotion reads its target's standing first (#2325): an
    # ordinary member, so the edit goes out as it did.
    client.get_participant = AsyncMock(return_value=channel_member(1))
    client.get_broadcast_stats = AsyncMock()
    client.edit_folder = AsyncMock()
    client.send_read_acknowledge = AsyncMock()
    return client


def _setup_resolve_entity(pool, client, entity=None):
    """Configure pool to return a working client+entity pair."""
    if entity is None:
        entity = SimpleNamespace(id=100)
    async def _get_native(phone, **_kwargs):
        return client, phone

    async def _get_regular(phone, **_kwargs):
        return MagicMock(), phone

    pool.get_native_client_by_phone = AsyncMock(side_effect=_get_native)
    pool.get_client_by_phone = AsyncMock(side_effect=_get_regular)
    # Non-numeric path: writes resolve cache-first (#1831), so the input
    # entity is the resolver entry — the full entity stays for parity.
    client.get_input_entity = AsyncMock(return_value=entity)
    client.get_entity = AsyncMock(return_value=entity)
    return entity


# ---------------------------------------------------------------------------
# send_message — exception path (lines 60-61)
# ---------------------------------------------------------------------------


class TestSendMessageExceptions:
    @pytest.mark.anyio
    async def test_send_exception(self, mock_db, mock_pool):
        client = _make_client()
        _setup_resolve_entity(mock_pool, client)
        client.send_message = AsyncMock(side_effect=Exception("rate limited"))

        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers["send_message"]({
            "phone": "+79001234567",
            "recipient": "@test",
            "text": "Hello",
            "confirm": True,
        })

        text = _text(result)
        assert "Ошибка отправки сообщения" in text
        assert "rate limited" in text


# ---------------------------------------------------------------------------
# edit_message — exception path (lines 104-105)
# ---------------------------------------------------------------------------


class TestEditMessageExceptions:
    @pytest.mark.anyio
    async def test_edit_exception(self, mock_db, mock_pool):
        client = _make_client()
        _setup_resolve_entity(mock_pool, client)
        client.edit_message = AsyncMock(side_effect=Exception("not owner"))

        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers["edit_message"]({
            "phone": "+79001234567",
            "chat_id": "@test",
            "message_id": 42,
            "text": "Updated",
            "confirm": True,
        })

        text = _text(result)
        assert "Ошибка редактирования сообщения" in text
        assert "not owner" in text


# ---------------------------------------------------------------------------
# delete_message — validation + exception (lines 135, 150-151)
# ---------------------------------------------------------------------------


class TestDeleteMessageValidation:
    @pytest.mark.anyio
    async def test_no_valid_ids(self, mock_db, mock_pool):
        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers["delete_message"]({
            "phone": "+79001234567",
            "chat_id": "@test",
            "message_ids": "abc,def",
            "confirm": True,
        })
        assert "не указаны валидные message_ids" in _text(result)

    @pytest.mark.anyio
    async def test_delete_exception(self, mock_db, mock_pool):
        client = _make_client()
        _setup_resolve_entity(mock_pool, client)
        client.delete_messages = AsyncMock(side_effect=Exception("forbidden"))

        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers["delete_message"]({
            "phone": "+79001234567",
            "chat_id": "@test",
            "message_ids": "1,2",
            "confirm": True,
        })

        text = _text(result)
        assert "Ошибка удаления сообщений" in text
        assert "forbidden" in text


# ---------------------------------------------------------------------------
# forward_messages — to_entity resolve error + exception (lines 196, 199-200)
# ---------------------------------------------------------------------------


class TestForwardMessagesErrors:
    @pytest.mark.anyio
    async def test_to_entity_resolve_error(self, mock_db, mock_pool):
        client = _make_client()
        # First resolve (from_chat) succeeds, second (to_chat) fails
        call_count = 0

        async def side_effect_get_entity(cid):
            nonlocal call_count
            call_count += 1
            if call_count == 1:
                return SimpleNamespace(id=100)
            raise Exception("not found")

        client.get_entity = side_effect_get_entity
        mock_pool.get_native_client_by_phone = AsyncMock(return_value=(client, None))

        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers["forward_messages"]({
            "phone": "+79001234567",
            "from_chat": "@from",
            "to_chat": "@missing",
            "message_ids": "1,2",
            "confirm": True,
        })

        text = _text(result)
        assert "не удалось найти" in text

    @pytest.mark.anyio
    async def test_forward_exception(self, mock_db, mock_pool):
        client = _make_client()
        _setup_resolve_entity(mock_pool, client)
        client.forward_messages = AsyncMock(side_effect=Exception("flood"))

        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers["forward_messages"]({
            "phone": "+79001234567",
            "from_chat": "@from",
            "to_chat": "@to",
            "message_ids": "1",
            "confirm": True,
        })

        text = _text(result)
        assert "Ошибка пересылки" in text
        assert "flood" in text


# ---------------------------------------------------------------------------
# pin_message — exception (lines 240-241)
# ---------------------------------------------------------------------------


class TestPinMessageExceptions:
    @pytest.mark.anyio
    async def test_pin_exception(self, mock_db, mock_pool):
        client = _make_client()
        _setup_resolve_entity(mock_pool, client)
        client.pin_message = AsyncMock(side_effect=Exception("no rights"))

        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers["pin_message"]({
            "phone": "+79001234567",
            "chat_id": "@test",
            "message_id": 10,
            "notify": True,
            "confirm": True,
        })

        text = _text(result)
        assert "Ошибка закрепления сообщения" in text


# ---------------------------------------------------------------------------
# unpin_message — exception (lines 280-281)
# ---------------------------------------------------------------------------


class TestUnpinMessageExceptions:
    @pytest.mark.anyio
    async def test_unpin_exception(self, mock_db, mock_pool):
        client = _make_client()
        _setup_resolve_entity(mock_pool, client)
        client.unpin_message = AsyncMock(side_effect=Exception("error"))

        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers["unpin_message"]({
            "phone": "+79001234567",
            "chat_id": "@test",
            "confirm": True,
        })

        text = _text(result)
        assert "Ошибка открепления сообщения" in text


# ---------------------------------------------------------------------------
# download_media — no message found + path outside dir + exception (lines 327, 329-330)
# ---------------------------------------------------------------------------


class TestDownloadMediaErrors:
    @pytest.mark.anyio
    async def test_message_not_found(self, mock_db, mock_pool):
        client = _make_client()
        _setup_resolve_entity(mock_pool, client)

        async def empty_iter(*a, **kw):
            return
            yield  # make it an async generator

        client.iter_messages = empty_iter

        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers["download_media"]({
            "phone": "+79001234567",
            "chat_id": "@test",
            "message_id": 999,
        })

        assert "не найдено" in _text(result)

    @pytest.mark.anyio
    async def test_no_media_in_message(self, mock_db, mock_pool):
        client = _make_client()
        _setup_resolve_entity(mock_pool, client)
        client.download_media = AsyncMock(return_value=None)

        msg = SimpleNamespace(id=5, text="hello", media=None)

        async def single_msg(*a, **kw):
            yield msg

        client.iter_messages = single_msg

        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers["download_media"]({
            "phone": "+79001234567",
            "chat_id": "@test",
            "message_id": 5,
        })

        assert "нет медиа" in _text(result)

    @pytest.mark.anyio
    async def test_download_exception(self, mock_db, mock_pool):
        client = _make_client()
        _setup_resolve_entity(mock_pool, client)
        client.download_media = AsyncMock(side_effect=Exception("timeout"))

        msg = SimpleNamespace(id=5, text="hello", media="photo")

        async def single_msg(*a, **kw):
            yield msg

        client.iter_messages = single_msg

        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers["download_media"]({
            "phone": "+79001234567",
            "chat_id": "@test",
            "message_id": 5,
        })

        text = _text(result)
        assert "Ошибка загрузки медиа" in text


# ---------------------------------------------------------------------------
# get_participants — exception (lines 376-377)
# ---------------------------------------------------------------------------


class TestGetParticipantsExceptions:
    @pytest.mark.anyio
    async def test_exception_returns_error(self, mock_db, mock_pool):
        client = _make_client()
        _setup_resolve_entity(mock_pool, client)
        client.get_participants = AsyncMock(side_effect=Exception("not a group"))

        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers["get_participants"]({
            "phone": "+79001234567",
            "chat_id": "@test",
        })

        text = _text(result)
        assert "Ошибка получения участников" in text

    @pytest.mark.anyio
    async def test_with_participants(self, mock_db, mock_pool):
        client = _make_client()
        _setup_resolve_entity(mock_pool, client)

        participant = SimpleNamespace(
            id=42, first_name="John", last_name="Doe", username="johndoe"
        )
        client.get_participants = AsyncMock(return_value=[participant])

        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers["get_participants"]({
            "phone": "+79001234567",
            "chat_id": "@test",
            "limit": 50,
            "search": "john",
        })

        text = _text(result)
        assert "John Doe" in text
        assert "@johndoe" in text

    @pytest.mark.anyio
    async def test_empty_participants(self, mock_db, mock_pool):
        client = _make_client()
        _setup_resolve_entity(mock_pool, client)
        client.get_participants = AsyncMock(return_value=[])

        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers["get_participants"]({
            "phone": "+79001234567",
            "chat_id": "@test",
        })

        assert "Участники не найдены" in _text(result)


# ---------------------------------------------------------------------------
# edit_admin — user resolve error + exception (lines 421, 427-428)
# ---------------------------------------------------------------------------


class TestEditAdminErrors:
    @pytest.mark.anyio
    async def test_user_resolve_error(self, mock_db, mock_pool):
        client = _make_client()
        call_count = 0

        async def side_effect_get_entity(cid):
            nonlocal call_count
            call_count += 1
            if call_count == 1:
                return SimpleNamespace(id=100)  # chat entity
            raise Exception("user not found")

        client.get_entity = side_effect_get_entity
        mock_pool.get_native_client_by_phone = AsyncMock(return_value=(client, None))

        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers["edit_admin"]({
            "phone": "+79001234567",
            "chat_id": "@test",
            "user_id": "@missing_user",
            "is_admin": True,
            "confirm": True,
        })

        text = _text(result)
        assert "не удалось найти" in text

    @pytest.mark.anyio
    async def test_edit_admin_exception(self, mock_db, mock_pool):
        client = _make_client()
        _setup_resolve_entity(mock_pool, client)
        client.edit_admin = AsyncMock(side_effect=Exception("no rights"))

        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers["edit_admin"]({
            "phone": "+79001234567",
            "chat_id": "@test",
            "user_id": "@user",
            "is_admin": True,
            "confirm": True,
        })

        text = _text(result)
        assert "Ошибка изменения прав администратора" in text

    @pytest.mark.anyio
    async def test_demote_user(self, mock_db, mock_pool):
        client = _make_client()
        _setup_resolve_entity(mock_pool, client)
        # A demotion has an admin to demote (#2325).
        client.get_participant = AsyncMock(return_value=channel_member(1, admin=True))

        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers["edit_admin"]({
            "phone": "+79001234567",
            "chat_id": "@test",
            "user_id": "@user",
            "is_admin": False,
            "title": "Ex-admin",
            "confirm": True,
        })

        text = _text(result)
        assert "Права администратора обновлены" in text
        client.edit_admin.assert_awaited_once()
        call_kwargs = client.edit_admin.await_args.kwargs
        assert call_kwargs["is_admin"] is False
        assert call_kwargs["title"] == "Ex-admin"


# ---------------------------------------------------------------------------
# edit_permissions — validation + errors (lines 465, 480, 489-490)
# ---------------------------------------------------------------------------


class TestEditPermissionsErrors:
    @pytest.mark.anyio
    async def test_missing_chat_and_user_id(self, mock_db, mock_pool):
        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers["edit_permissions"]({
            "phone": "+79001234567",
            "send_messages": True,
            "confirm": True,
        })
        assert "chat_id и user_id обязательны" in _text(result)

    @pytest.mark.anyio
    async def test_user_resolve_error(self, mock_db, mock_pool):
        client = _make_client()
        call_count = 0

        async def side_effect_get_entity(cid):
            nonlocal call_count
            call_count += 1
            if call_count == 1:
                return SimpleNamespace(id=100)
            raise Exception("no such user")

        client.get_entity = side_effect_get_entity
        mock_pool.get_native_client_by_phone = AsyncMock(return_value=(client, None))

        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers["edit_permissions"]({
            "phone": "+79001234567",
            "chat_id": "@test",
            "user_id": "@ghost",
            "send_messages": True,
            "confirm": True,
        })

        text = _text(result)
        assert "не удалось найти" in text

    @pytest.mark.anyio
    async def test_edit_permissions_exception(self, mock_db, mock_pool):
        client = _make_client()
        _setup_resolve_entity(mock_pool, client)
        client.edit_permissions = AsyncMock(side_effect=Exception("denied"))

        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers["edit_permissions"]({
            "phone": "+79001234567",
            "chat_id": "@test",
            "user_id": "@user",
            "send_messages": False,
            "confirm": True,
        })

        text = _text(result)
        assert "Ошибка изменения ограничений" in text

    @pytest.mark.anyio
    async def test_no_flags_set_returns_error(self, mock_db, mock_pool):
        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers["edit_permissions"]({
            "phone": "+79001234567",
            "chat_id": "@test",
            "user_id": "@user",
            "confirm": True,
        })
        assert "укажите хотя бы один флаг" in _text(result)

    @pytest.mark.anyio
    async def test_with_until_date(self, mock_db, mock_pool):
        client = _make_client()
        _setup_resolve_entity(mock_pool, client)

        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers["edit_permissions"]({
            "phone": "+79001234567",
            "chat_id": "@test",
            "user_id": "@user",
            "send_messages": False,
            "until_date": "2025-12-31T23:59:59",
            "confirm": True,
        })

        text = _text(result)
        assert "Ограничения обновлены" in text


# ---------------------------------------------------------------------------
# kick_participant — user resolve error + exception (lines 529, 532-533)
# ---------------------------------------------------------------------------


class TestKickParticipantErrors:
    @pytest.mark.anyio
    async def test_user_resolve_error(self, mock_db, mock_pool):
        client = _make_client()
        call_count = 0

        async def side_effect_get_entity(cid):
            nonlocal call_count
            call_count += 1
            if call_count == 1:
                return SimpleNamespace(id=100)
            raise Exception("unknown user")

        client.get_entity = side_effect_get_entity
        mock_pool.get_native_client_by_phone = AsyncMock(return_value=(client, None))

        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers["kick_participant"]({
            "phone": "+79001234567",
            "chat_id": "@test",
            "user_id": "@ghost",
            "confirm": True,
        })

        text = _text(result)
        assert "не удалось найти" in text

    @pytest.mark.anyio
    async def test_kick_exception(self, mock_db, mock_pool):
        client = _make_client()
        _setup_resolve_entity(mock_pool, client)
        client.kick_participant = AsyncMock(side_effect=Exception("no admin"))

        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers["kick_participant"]({
            "phone": "+79001234567",
            "chat_id": "@test",
            "user_id": "@user",
            "confirm": True,
        })

        text = _text(result)
        assert "Ошибка исключения участника" in text


# ---------------------------------------------------------------------------
# get_broadcast_stats — exception (lines 589-590)
# ---------------------------------------------------------------------------


class TestGetBroadcastStatsErrors:
    @pytest.mark.anyio
    async def test_exception_returns_error(self, mock_db, mock_pool):
        client = _make_client()
        _setup_resolve_entity(mock_pool, client)
        client.get_broadcast_stats = AsyncMock(side_effect=Exception("not admin"))

        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers["get_broadcast_stats"]({
            "phone": "+79001234567",
            "chat_id": "@test",
        })

        text = _text(result)
        assert "Ошибка получения статистики" in text

    @pytest.mark.anyio
    async def test_with_stats(self, mock_db, mock_pool):
        client = _make_client()
        _setup_resolve_entity(mock_pool, client)

        stat_val = SimpleNamespace(current=1000, previous=800)
        stats = SimpleNamespace(
            followers=stat_val,
            views_per_post=stat_val,
            shares_per_post=None,
            reactions_per_post=None,
            forwards_per_post=None,
            period=SimpleNamespace(min_date="2025-01-01", max_date="2025-01-31"),
            enabled_notifications=True,
        )
        client.get_broadcast_stats = AsyncMock(return_value=stats)

        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers["get_broadcast_stats"]({
            "phone": "+79001234567",
            "chat_id": "@test",
        })

        text = _text(result)
        assert "1000" in text
        assert "800" in text
        assert "period" in text

    @pytest.mark.anyio
    async def test_stats_no_fields_falls_to_raw(self, mock_db, mock_pool):
        client = _make_client()
        _setup_resolve_entity(mock_pool, client)

        stats = SimpleNamespace(
            followers=None,
            views_per_post=None,
            shares_per_post=None,
            reactions_per_post=None,
            forwards_per_post=None,
            period=None,
            enabled_notifications=None,
        )
        client.get_broadcast_stats = AsyncMock(return_value=stats)

        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers["get_broadcast_stats"]({
            "phone": "+79001234567",
            "chat_id": "@test",
        })

        text = _text(result)
        assert "raw" in text


# ---------------------------------------------------------------------------
# archive_chat — exception (lines 626-627)
# ---------------------------------------------------------------------------


class TestArchiveChatExceptions:
    @pytest.mark.anyio
    async def test_archive_exception(self, mock_db, mock_pool):
        client = _make_client()
        _setup_resolve_entity(mock_pool, client)
        client.edit_folder = AsyncMock(side_effect=Exception("already archived"))

        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers["archive_chat"]({
            "phone": "+79001234567",
            "chat_id": "@test",
            "confirm": True,
        })

        text = _text(result)
        assert "Ошибка архивирования" in text


# ---------------------------------------------------------------------------
# unarchive_chat — exception (lines 663-664)
# ---------------------------------------------------------------------------


class TestUnarchiveChatExceptions:
    @pytest.mark.anyio
    async def test_unarchive_exception(self, mock_db, mock_pool):
        client = _make_client()
        _setup_resolve_entity(mock_pool, client)
        client.edit_folder = AsyncMock(side_effect=Exception("not archived"))

        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers["unarchive_chat"]({
            "phone": "+79001234567",
            "chat_id": "@test",
            "confirm": True,
        })

        text = _text(result)
        assert "Ошибка разархивирования" in text


# ---------------------------------------------------------------------------
# mark_read — exception (lines 698-699)
# ---------------------------------------------------------------------------


class TestMarkReadExceptions:
    @pytest.mark.anyio
    async def test_mark_read_exception(self, mock_db, mock_pool):
        client = _make_client()
        _setup_resolve_entity(mock_pool, client)
        client.send_read_acknowledge = AsyncMock(side_effect=Exception("error"))

        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers["mark_read"]({
            "phone": "+79001234567",
            "chat_id": "@test",
            "max_id": 100,
        })

        text = _text(result)
        assert "Ошибка отметки сообщений" in text

    @pytest.mark.anyio
    async def test_mark_read_success(self, mock_db, mock_pool):
        client = _make_client()
        _setup_resolve_entity(mock_pool, client)

        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers["mark_read"]({
            "phone": "+79001234567",
            "chat_id": "@test",
            "max_id": 50,
        })

        text = _text(result)
        assert "отмечены как прочитанные" in text


# ---------------------------------------------------------------------------
# read_messages — full tool coverage (lines 715-757)
# ---------------------------------------------------------------------------


class TestReadMessagesTool:
    @pytest.mark.anyio
    async def test_no_pool_returns_error(self, mock_db):
        handlers = _get_tool_handlers(mock_db, client_pool=None)
        result = await handlers["read_messages"]({"chat_id": "@test"})
        assert "требует Telegram-клиент" in _text(result)

    @pytest.mark.anyio
    async def test_snapshot_runtime_returns_live_runtime_limit(self, mock_db):
        handlers = _get_tool_handlers(mock_db, client_pool=SnapshotClientPool())
        result = await handlers["read_messages"]({"chat_id": "@test"})
        text = _text(result)
        assert "live Telegram runtime" in text
        assert "snapshot" in text

    @pytest.mark.anyio
    async def test_missing_chat_id(self, mock_db, mock_pool):
        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers["read_messages"]({
            "phone": "+79001234567",
        })
        assert "chat_id обязателен" in _text(result)

    @pytest.mark.anyio
    async def test_with_messages(self, mock_db, mock_pool):
        client = _make_client()
        _setup_resolve_entity(mock_pool, client)

        msg = SimpleNamespace(
            id=1, sender_id=42, date=None, text="Hello world"
        )

        async def iter_msgs(*a, **kw):
            yield msg

        client.iter_messages = iter_msgs

        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers["read_messages"]({
            "phone": "+79001234567",
            "chat_id": "@test",
            "limit": 10,
        })

        text = _text(result)
        assert "Hello world" in text
        assert "1 сообщений" in text
        assert "реакции:" not in text

    @pytest.mark.anyio
    async def test_read_messages_uses_resolved_client_before_release(self, mock_db):
        entity = SimpleNamespace(id=100)
        msg = SimpleNamespace(id=1, sender_id=42, date=None, text="lease stays live")
        client = DisconnectingIterClient(entity, [msg])
        pool = DisconnectingReleasePool("+79001234567", client)

        handlers = _get_tool_handlers(mock_db, client_pool=pool)
        result = await handlers["read_messages"]({
            "phone": "+79001234567",
            "chat_id": "@test",
            "limit": 10,
        })

        text = _text(result)
        assert "lease stays live" in text
        assert "Ошибка чтения сообщений" not in text
        assert client.disconnected
        assert pool.release_calls == ["+79001234567"]

    @pytest.mark.anyio
    async def test_with_message_reactions(self, mock_db, mock_pool):
        client = _make_client()
        _setup_resolve_entity(mock_pool, client)

        msg = SimpleNamespace(
            id=1,
            sender_id=42,
            date=None,
            text="Popular post",
            reactions=SimpleNamespace(
                results=[
                    SimpleNamespace(reaction=SimpleNamespace(emoticon="👍"), count=5),
                    SimpleNamespace(reaction=SimpleNamespace(emoticon="❤️"), count=2),
                ]
            ),
        )

        async def iter_msgs(*a, **kw):
            yield msg

        client.iter_messages = iter_msgs

        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers["read_messages"]({
            "phone": "+79001234567",
            "chat_id": "@test",
            "limit": 10,
        })

        text = _text(result)
        assert "Popular post | реакции: 👍 5 ❤️ 2" in text

    @pytest.mark.anyio
    async def test_with_reaction_users_flag(self, mock_db, mock_pool):
        client = AsyncMock()
        _setup_resolve_entity(mock_pool, client)

        msg = SimpleNamespace(
            id=1,
            sender_id=42,
            date=None,
            text="Popular post",
            reactions=SimpleNamespace(
                results=[
                    SimpleNamespace(reaction=SimpleNamespace(emoticon="👍"), count=5),
                ]
            ),
        )

        async def iter_msgs(*a, **kw):
            yield msg

        client.iter_messages = iter_msgs
        client.return_value = SimpleNamespace(
            count=1,
            next_offset=None,
            reactions=[
                SimpleNamespace(
                    peer_id=SimpleNamespace(user_id=55),
                    reaction=SimpleNamespace(emoticon="👍"),
                ),
            ],
            users=[SimpleNamespace(id=55, username="ivan", first_name="Ivan", last_name="Petrov")],
            chats=[],
        )

        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers["read_messages"]({
            "phone": "+79001234567",
            "chat_id": "@test",
            "limit": 10,
            "include_reaction_users": True,
            "reaction_users_limit": 10,
        })

        text = _text(result)
        assert "Popular post | реакции: 👍 5 | поставили: 👍 @ivan" in text
        assert client.await_args.args[0].id == 1
        assert client.await_args.args[0].limit == 10

    @pytest.mark.anyio
    async def test_reaction_users_unavailable_does_not_break_read(self, mock_db, mock_pool):
        client = AsyncMock(side_effect=RuntimeError("forbidden"))
        _setup_resolve_entity(mock_pool, client)

        msg = SimpleNamespace(
            id=1,
            sender_id=42,
            date=None,
            text="Popular post",
            reactions=SimpleNamespace(
                results=[
                    SimpleNamespace(reaction=SimpleNamespace(emoticon="👍"), count=5),
                ]
            ),
        )

        async def iter_msgs(*a, **kw):
            yield msg

        client.iter_messages = iter_msgs

        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers["read_messages"]({
            "phone": "+79001234567",
            "chat_id": "@test",
            "limit": 10,
            "include_reaction_users": True,
        })

        text = _text(result)
        assert "Popular post | реакции: 👍 5" in text
        assert "пользователи реакций недоступны" in text

    @pytest.mark.anyio
    async def test_reaction_users_budget_refusal_keeps_partial_output(self, mock_db, mock_pool):
        """A local budget refusal must not discard the read (#1826 review).

        The message stays in the output without reaction users, the fan-out
        stops (the second message is never processed), and the truncation is
        explicit instead of surfacing as a generic read error.
        """
        from telethon_floodgate import TelegramRateLimitedError

        client = AsyncMock(side_effect=TelegramRateLimitedError("+79001234567", "default", 12.0))
        _setup_resolve_entity(mock_pool, client)

        def _msg(mid):
            return SimpleNamespace(
                id=mid,
                sender_id=42,
                date=None,
                text="Popular post",
                reactions=SimpleNamespace(
                    results=[SimpleNamespace(reaction=SimpleNamespace(emoticon="👍"), count=5)],
                ),
            )

        async def iter_msgs(*a, **kw):
            yield _msg(1)
            yield _msg(2)

        client.iter_messages = iter_msgs

        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers["read_messages"]({
            "phone": "+79001234567",
            "chat_id": "@test",
            "limit": 10,
            "include_reaction_users": True,
        })

        text = _text(result)
        assert "Ошибка чтения сообщений" not in text
        assert "Popular post | реакции: 👍 5" in text
        assert "поставили" not in text
        assert "Пользователи реакций неполные" in text
        assert "#2" not in text  # fan-out stopped at the refusal
        assert "Итого: 1 сообщений." in text

    @pytest.mark.anyio
    async def test_none_phone_uses_available_connected_account(self, mock_db, mock_pool):
        client = _make_client()
        _setup_resolve_entity(mock_pool, client)
        mock_pool.clients = {"+79001234567": object()}
        mock_db.get_accounts = AsyncMock(return_value=[
            SimpleNamespace(
                id=1,
                phone="+79001234567",
                is_primary=True,
                is_active=True,
                flood_wait_until=None,
            )
        ])

        msg = SimpleNamespace(id=1, sender_id=42, date=None, text="Hello from default")

        async def iter_msgs(*a, **kw):
            yield msg

        client.iter_messages = iter_msgs

        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers["read_messages"]({
            "phone": None,
            "chat_id": "@test",
            "limit": 10,
        })

        text = _text(result)
        assert "Hello from default" in text
        mock_pool.get_native_client_by_phone.assert_awaited_with("+79001234567")

    @pytest.mark.anyio
    async def test_explicit_disconnected_phone_does_not_fallback(self, mock_db, mock_pool):
        mock_pool.clients = {"+79000000002": object()}
        mock_db.get_accounts = AsyncMock(return_value=[
            SimpleNamespace(
                id=1,
                phone="+79000000001",
                is_primary=True,
                is_active=True,
                flood_wait_until=None,
            ),
            SimpleNamespace(
                id=2,
                phone="+79000000002",
                is_primary=False,
                is_active=True,
                flood_wait_until=None,
            ),
        ])

        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers["read_messages"]({
            "phone": "+79000000001",
            "chat_id": "@test",
        })

        text = _text(result)
        assert "не подключён" in text
        assert "+79000000002" in text

    @pytest.mark.anyio
    async def test_numeric_chat_title_fallback(self, mock_db, mock_pool):
        client = _make_client()
        entity = SimpleNamespace(id=111802)
        _setup_resolve_entity(mock_pool, client, entity=entity)
        mock_pool.clients = {"+79001234567": object()}
        mock_pool.resolve_dialog_entity = AsyncMock(side_effect=[None, None, entity])
        mock_db.get_accounts = AsyncMock(return_value=[
            SimpleNamespace(
                id=1,
                phone="+79001234567",
                is_primary=True,
                is_active=True,
                flood_wait_until=None,
            )
        ])

        msg = SimpleNamespace(id=1, sender_id=42, date=None, text="From numeric title")

        async def iter_msgs(*a, **kw):
            yield msg

        client.iter_messages = iter_msgs

        ch_svc = MagicMock()
        ch_svc.get_my_dialogs = AsyncMock(return_value=[
            {"title": "802", "channel_id": 111802, "channel_type": "group"}
        ])

        with patch("tg_agent.services.channel_service.ChannelService", return_value=ch_svc):
            handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
            result = await handlers["read_messages"]({
                "phone": None,
                "chat_id": "802",
                "limit": 10,
            })

        text = _text(result)
        assert "From numeric title" in text
        assert "111802" in text
        ch_svc.get_my_dialogs.assert_awaited_once_with("+79001234567")

    @pytest.mark.anyio
    async def test_no_text_messages(self, mock_db, mock_pool):
        client = _make_client()
        _setup_resolve_entity(mock_pool, client)

        msg = SimpleNamespace(id=1, sender_id=42, date=None, text=None)

        async def iter_msgs(*a, **kw):
            yield msg

        client.iter_messages = iter_msgs

        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers["read_messages"]({
            "phone": "+79001234567",
            "chat_id": "@test",
        })

        assert "Сообщений с текстом не найдено" in _text(result)

    @pytest.mark.anyio
    async def test_with_date_and_sender(self, mock_db, mock_pool):
        from datetime import datetime, timezone

        client = _make_client()
        _setup_resolve_entity(mock_pool, client)

        msg = SimpleNamespace(
            id=5,
            sender_id=42,
            date=datetime(2025, 6, 15, 12, 30, tzinfo=timezone.utc),
            text="Dated message",
        )

        async def iter_msgs(*a, **kw):
            yield msg

        client.iter_messages = iter_msgs

        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers["read_messages"]({
            "phone": "+79001234567",
            "chat_id": "@test",
            "limit": 100,
        })

        text = _text(result)
        assert "2025-06-15 12:30" in text
        assert "[sender id=42]" in text

    @pytest.mark.anyio
    async def test_with_sender_entity_identity(self, mock_db, mock_pool):
        client = _make_client()
        _setup_resolve_entity(mock_pool, client)

        msg = SimpleNamespace(
            id=5,
            sender_id=42,
            sender=SimpleNamespace(
                id=42,
                first_name="Ivan",
                last_name="Petrov",
                username="ivanp",
            ),
            date=None,
            text="Identity message",
        )

        async def iter_msgs(*a, **kw):
            yield msg

        client.iter_messages = iter_msgs

        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers["read_messages"]({
            "phone": "+79001234567",
            "chat_id": "@test",
        })

        text = _text(result)
        assert "[sender id=42, first_name=Ivan, last_name=Petrov, username=@ivanp]" in text

    @pytest.mark.anyio
    async def test_sender_lookup_fallback_and_cache(self, mock_db, mock_pool):
        client = _make_client()
        _setup_resolve_entity(mock_pool, client)
        sender = SimpleNamespace(id=42, first_name="Ivan", last_name="", username="ivanp")
        msg1 = SimpleNamespace(id=1, sender_id=42, date=None, text="One")
        msg1.get_sender = AsyncMock(return_value=sender)
        msg2 = SimpleNamespace(id=2, sender_id=42, date=None, text="Two")
        msg2.get_sender = AsyncMock(return_value=sender)

        async def iter_msgs(*a, **kw):
            yield msg1
            yield msg2

        client.iter_messages = iter_msgs

        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers["read_messages"]({
            "phone": "+79001234567",
            "chat_id": "@test",
        })

        text = _text(result)
        assert "first_name=Ivan" in text
        assert "username=@ivanp" in text
        msg1.get_sender.assert_awaited_once()
        msg2.get_sender.assert_not_called()

    @pytest.mark.anyio
    async def test_sender_lookup_error_keeps_message_text(self, mock_db, mock_pool):
        client = _make_client()
        _setup_resolve_entity(mock_pool, client)
        msg = SimpleNamespace(id=1, sender_id=42, date=None, text="Still visible")
        msg.get_sender = AsyncMock(side_effect=RuntimeError("lookup failed"))

        async def iter_msgs(*a, **kw):
            yield msg

        client.iter_messages = iter_msgs

        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers["read_messages"]({
            "phone": "+79001234567",
            "chat_id": "@test",
        })

        text = _text(result)
        assert "Still visible" in text
        assert "[sender id=42]" in text

    @pytest.mark.anyio
    async def test_exception_returns_error(self, mock_db, mock_pool):
        client = _make_client()
        _setup_resolve_entity(mock_pool, client)

        def _raise(*args, **kwargs):
            raise Exception("flood")

        client.iter_messages = _raise

        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers["read_messages"]({
            "phone": "+79001234567",
            "chat_id": "@test",
        })

        text = _text(result)
        assert "Ошибка чтения сообщений" in text

    @pytest.mark.anyio
    async def test_invalid_limit_defaults_to_100(self, mock_db, mock_pool):
        client = _make_client()
        _setup_resolve_entity(mock_pool, client)

        msg = SimpleNamespace(id=1, sender_id=42, date=None, text="Hi")

        async def iter_msgs(*a, **kw):
            yield msg

        client.iter_messages = iter_msgs

        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers["read_messages"]({
            "phone": "+79001234567",
            "chat_id": "@test",
            "limit": "not_a_number",
        })

        text = _text(result)
        # Should still work with default limit=100
        assert "1 сообщений" in text

    @pytest.mark.anyio
    async def test_character_budget_truncation(self, mock_db, mock_pool):
        client = _make_client()
        _setup_resolve_entity(mock_pool, client)

        long_text = "x" * 1000
        messages = []
        for i in range(200):
            messages.append(SimpleNamespace(
                id=i, sender_id=42, date=None, text=long_text
            ))

        msg_iter = iter(messages)

        async def iter_msgs(*a, **kw):
            for m in msg_iter:
                yield m

        client.iter_messages = iter_msgs

        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers["read_messages"]({
            "phone": "+79001234567",
            "chat_id": "@test",
            "limit": 500,
        })

        text = _text(result)
        assert "обрезан" in text


# ---------------------------------------------------------------------------
# Additional validation coverage
# ---------------------------------------------------------------------------


class TestSendValidation:
    @pytest.mark.anyio
    async def test_missing_recipient(self, mock_db, mock_pool):
        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers["send_message"]({
            "phone": "+79001234567",
            "text": "Hello",
            "confirm": True,
        })
        assert "recipient и text обязательны" in _text(result)

    @pytest.mark.anyio
    async def test_missing_text(self, mock_db, mock_pool):
        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers["send_message"]({
            "phone": "+79001234567",
            "recipient": "@test",
            "confirm": True,
        })
        assert "recipient и text обязательны" in _text(result)


class TestEditValidation:
    @pytest.mark.anyio
    async def test_missing_fields(self, mock_db, mock_pool):
        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers["edit_message"]({
            "phone": "+79001234567",
            "confirm": True,
        })
        assert "chat_id, message_id и text обязательны" in _text(result)


class TestDeleteValidation:
    @pytest.mark.anyio
    async def test_missing_fields(self, mock_db, mock_pool):
        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers["delete_message"]({
            "phone": "+79001234567",
            "confirm": True,
        })
        assert "chat_id и message_ids обязательны" in _text(result)


class TestForwardValidation:
    @pytest.mark.anyio
    async def test_missing_fields(self, mock_db, mock_pool):
        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers["forward_messages"]({
            "phone": "+79001234567",
            "confirm": True,
        })
        assert "from_chat, to_chat и message_ids обязательны" in _text(result)

    @pytest.mark.anyio
    async def test_no_valid_ids(self, mock_db, mock_pool):
        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers["forward_messages"]({
            "phone": "+79001234567",
            "from_chat": "@a",
            "to_chat": "@b",
            "message_ids": "abc",
            "confirm": True,
        })
        assert "не указаны валидные message_ids" in _text(result)


class TestPinValidation:
    @pytest.mark.anyio
    async def test_missing_fields(self, mock_db, mock_pool):
        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers["pin_message"]({
            "phone": "+79001234567",
            "confirm": True,
        })
        assert "chat_id и message_id обязательны" in _text(result)


class TestUnpinValidation:
    @pytest.mark.anyio
    async def test_missing_chat_id(self, mock_db, mock_pool):
        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers["unpin_message"]({
            "phone": "+79001234567",
            "confirm": True,
        })
        assert "chat_id обязателен" in _text(result)


class TestDownloadValidation:
    @pytest.mark.anyio
    async def test_missing_fields(self, mock_db, mock_pool):
        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers["download_media"]({
            "phone": "+79001234567",
            "chat_id": "@test",
        })
        assert "chat_id и message_id обязательны" in _text(result)


class TestParticipantsValidation:
    @pytest.mark.anyio
    async def test_missing_chat_id(self, mock_db, mock_pool):
        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers["get_participants"]({
            "phone": "+79001234567",
        })
        assert "chat_id обязателен" in _text(result)


class TestEditAdminValidation:
    @pytest.mark.anyio
    async def test_missing_fields(self, mock_db, mock_pool):
        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers["edit_admin"]({
            "phone": "+79001234567",
            "confirm": True,
        })
        assert "chat_id и user_id обязательны" in _text(result)


class TestKickValidation:
    @pytest.mark.anyio
    async def test_missing_fields(self, mock_db, mock_pool):
        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers["kick_participant"]({
            "phone": "+79001234567",
            "confirm": True,
        })
        assert "chat_id и user_id обязательны" in _text(result)


class TestBroadcastStatsValidation:
    @pytest.mark.anyio
    async def test_missing_chat_id(self, mock_db, mock_pool):
        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers["get_broadcast_stats"]({
            "phone": "+79001234567",
        })
        assert "chat_id обязателен" in _text(result)


class TestArchiveValidation:
    @pytest.mark.anyio
    async def test_missing_chat_id(self, mock_db, mock_pool):
        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers["archive_chat"]({
            "phone": "+79001234567",
            "confirm": True,
        })
        assert "chat_id обязателен" in _text(result)


class TestUnarchiveValidation:
    @pytest.mark.anyio
    async def test_missing_chat_id(self, mock_db, mock_pool):
        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers["unarchive_chat"]({
            "phone": "+79001234567",
            "confirm": True,
        })
        assert "chat_id обязателен" in _text(result)


class TestMarkReadValidation:
    @pytest.mark.anyio
    async def test_missing_chat_id(self, mock_db, mock_pool):
        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers["mark_read"]({
            "phone": "+79001234567",
        })
        assert "chat_id обязателен" in _text(result)


# ---------------------------------------------------------------------------
# Confirmation gate tests for messaging tools
# ---------------------------------------------------------------------------


class TestConfirmationGates:
    @pytest.mark.anyio
    async def test_send_requires_confirm(self, mock_db, mock_pool):
        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers["send_message"]({
            "phone": "+79001234567",
            "recipient": "@test",
            "text": "Hi",
        })
        assert "confirm=true" in _text(result).lower()

    @pytest.mark.anyio
    async def test_edit_requires_confirm(self, mock_db, mock_pool):
        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers["edit_message"]({
            "phone": "+79001234567",
            "chat_id": "@test",
            "message_id": 1,
            "text": "Hi",
        })
        assert "confirm=true" in _text(result).lower()

    @pytest.mark.anyio
    async def test_delete_requires_confirm(self, mock_db, mock_pool):
        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers["delete_message"]({
            "phone": "+79001234567",
            "chat_id": "@test",
            "message_ids": "1",
        })
        assert "confirm=true" in _text(result).lower()

    @pytest.mark.anyio
    async def test_forward_requires_confirm(self, mock_db, mock_pool):
        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers["forward_messages"]({
            "phone": "+79001234567",
            "from_chat": "@a",
            "to_chat": "@b",
            "message_ids": "1",
        })
        assert "confirm=true" in _text(result).lower()

    @pytest.mark.anyio
    async def test_pin_requires_confirm(self, mock_db, mock_pool):
        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers["pin_message"]({
            "phone": "+79001234567",
            "chat_id": "@test",
            "message_id": 1,
        })
        assert "confirm=true" in _text(result).lower()

    @pytest.mark.anyio
    async def test_unpin_requires_confirm(self, mock_db, mock_pool):
        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers["unpin_message"]({
            "phone": "+79001234567",
            "chat_id": "@test",
        })
        assert "confirm=true" in _text(result).lower()

    @pytest.mark.anyio
    async def test_archive_requires_confirm(self, mock_db, mock_pool):
        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers["archive_chat"]({
            "phone": "+79001234567",
            "chat_id": "@test",
        })
        assert "confirm=true" in _text(result).lower()

    @pytest.mark.anyio
    async def test_unarchive_requires_confirm(self, mock_db, mock_pool):
        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers["unarchive_chat"]({
            "phone": "+79001234567",
            "chat_id": "@test",
        })
        assert "confirm=true" in _text(result).lower()

    @pytest.mark.anyio
    async def test_edit_admin_requires_confirm(self, mock_db, mock_pool):
        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers["edit_admin"]({
            "phone": "+79001234567",
            "chat_id": "@test",
            "user_id": "@user",
        })
        assert "confirm=true" in _text(result).lower()

    @pytest.mark.anyio
    async def test_edit_permissions_requires_confirm(self, mock_db, mock_pool):
        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers["edit_permissions"]({
            "phone": "+79001234567",
            "chat_id": "@test",
            "user_id": "@user",
            "send_messages": True,
        })
        assert "confirm=true" in _text(result).lower()

    @pytest.mark.anyio
    async def test_kick_requires_confirm(self, mock_db, mock_pool):
        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers["kick_participant"]({
            "phone": "+79001234567",
            "chat_id": "@test",
            "user_id": "@user",
        })
        assert "confirm=true" in _text(result).lower()
