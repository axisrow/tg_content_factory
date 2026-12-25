"""Tests for agent tools: dialogs.py MCP tools."""
from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from telethon.errors import InviteRequestSentError
from telethon.tl.types import (
    ChannelParticipantSelf,
    InlineButtonTypeCallback,
    KeyboardInlineButton,
    KeyboardInlineButtonRow,
    PeerChannel,
    ReplyInlineMarkup,
)

from tests.agent_tools_helpers import _get_tool_handlers, _text
from tests.test_telegram_actions_press import (
    CLUB,
    MARKED,
    PHONE,
    _inline_markup,
    _journal,
    _pressable_pool,
    _PressableClient,
)
from tg_agent.services.join_watch import _JOIN_HEADROOM_SEC
from tg_agent.telegram.dialog_removal import DialogRemoval


class SnapshotClientPool:
    def __init__(self):
        self.clients = {"+79001234567": object()}

    def connected_phones(self):
        return set(self.clients)


class TestDialogsToolSearchDialogs:
    @pytest.mark.anyio
    async def test_no_pool(self, mock_db):
        handlers = _get_tool_handlers(mock_db, client_pool=None)
        result = await handlers["search_dialogs"]({"phone": "+7123456"})
        assert "CLI-режиме" in _text(result)

    @pytest.mark.anyio
    async def test_empty_dialogs(self, mock_db):
        mock_db.get_accounts = AsyncMock(
            return_value=[SimpleNamespace(phone="+79001234567", is_primary=True)]
        )
        mock_db.get_setting = AsyncMock(return_value=None)
        mock_pool = MagicMock()
        ch_svc = MagicMock()
        ch_svc.get_my_dialogs = AsyncMock(return_value=[])
        with patch("tg_agent.services.channel_service.ChannelService", return_value=ch_svc):
            handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
            result = await handlers["search_dialogs"]({"phone": "+79001234567"})
        assert "не найдены" in _text(result)

    @pytest.mark.anyio
    async def test_with_dialogs(self, mock_db):
        mock_db.get_accounts = AsyncMock(
            return_value=[SimpleNamespace(phone="+79001234567", is_primary=True)]
        )
        mock_db.get_setting = AsyncMock(return_value=None)
        mock_pool = MagicMock()
        dialogs = [
            {"title": "My Channel", "channel_id": 111, "channel_type": "channel"},
            {"title": "My Group", "channel_id": 222, "channel_type": "group"},
        ]
        ch_svc = MagicMock()
        ch_svc.get_my_dialogs = AsyncMock(return_value=dialogs)
        with patch("tg_agent.services.channel_service.ChannelService", return_value=ch_svc):
            handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
            result = await handlers["search_dialogs"]({"phone": "+79001234567"})
        text = _text(result)
        assert "My Channel" in text
        assert "id=111" in text

    @pytest.mark.anyio
    async def test_numeric_query_can_match_title(self, mock_db):
        mock_db.get_accounts = AsyncMock(
            return_value=[SimpleNamespace(phone="+79001234567", is_primary=True)]
        )
        mock_db.get_setting = AsyncMock(return_value=None)
        mock_pool = MagicMock()
        dialogs = [
            {"title": "802", "channel_id": 111802, "channel_type": "group"},
            {"title": "Other", "channel_id": 802, "channel_type": "group"},
        ]
        ch_svc = MagicMock()
        ch_svc.get_my_dialogs = AsyncMock(return_value=dialogs)
        with patch("tg_agent.services.channel_service.ChannelService", return_value=ch_svc):
            handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
            result = await handlers["search_dialogs"]({
                "phone": "+79001234567",
                "search": "802",
            })
        text = _text(result)
        assert "802" in text
        assert "id=111802" in text
        assert "id=802" in text

    @pytest.mark.anyio
    async def test_empty_phone_uses_available_connected_account(self, mock_db):
        future = datetime.now(timezone.utc) + timedelta(hours=1)
        mock_db.get_accounts = AsyncMock(return_value=[
            SimpleNamespace(
                phone="+79000000001",
                is_primary=True,
                is_active=True,
                flood_wait_until=future,
            ),
            SimpleNamespace(
                phone="+79000000002",
                is_primary=False,
                is_active=True,
                flood_wait_until=None,
            ),
        ])
        mock_db.get_setting = AsyncMock(return_value=None)
        mock_pool = MagicMock()
        mock_pool.clients = {"+79000000001": object(), "+79000000002": object()}
        dialogs = [{"title": "Available", "channel_id": 222, "channel_type": "channel"}]
        ch_svc = MagicMock()
        ch_svc.get_my_dialogs = AsyncMock(return_value=dialogs)
        with patch("tg_agent.services.channel_service.ChannelService", return_value=ch_svc):
            handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
            result = await handlers["search_dialogs"]({"phone": None})
        text = _text(result)
        assert "Available" in text
        ch_svc.get_my_dialogs.assert_awaited_once_with("+79000000002")

    @pytest.mark.anyio
    async def test_snapshot_mode_marks_cached_source(self, mock_db):
        mock_db.get_accounts = AsyncMock(return_value=[
            SimpleNamespace(
                phone="+79001234567",
                is_primary=True,
                is_active=True,
                flood_wait_until=None,
            )
        ])
        mock_db.get_setting = AsyncMock(return_value=None)
        ch_svc = MagicMock()
        ch_svc.get_my_dialogs = AsyncMock(return_value=[
            {"title": "Cached Snapshot", "channel_id": 10, "channel_type": "channel"}
        ])

        with patch("tg_agent.services.channel_service.ChannelService", return_value=ch_svc):
            handlers = _get_tool_handlers(mock_db, client_pool=SnapshotClientPool())
            result = await handlers["search_dialogs"]({"phone": "+79001234567"})

        text = _text(result)
        assert "Cached Snapshot" in text
        assert "worker snapshot / cached" in text


class TestDialogsToolRefreshDialogs:
    @pytest.mark.anyio
    async def test_no_pool(self, mock_db):
        handlers = _get_tool_handlers(mock_db, client_pool=None)
        result = await handlers["refresh_dialogs"]({"phone": "+7123456"})
        assert "CLI-режиме" in _text(result)

    @pytest.mark.anyio
    async def test_refresh_success(self, mock_db):
        mock_db.get_accounts = AsyncMock(
            return_value=[SimpleNamespace(phone="+79001234567", is_primary=True)]
        )
        mock_db.get_setting = AsyncMock(return_value=None)
        mock_pool = MagicMock()
        ch_svc = MagicMock()
        ch_svc.get_my_dialogs = AsyncMock(
            return_value=[{"title": "X", "channel_id": 1, "channel_type": "channel"}]
        )
        with patch("tg_agent.services.channel_service.ChannelService", return_value=ch_svc):
            handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
            result = await handlers["refresh_dialogs"]({"phone": "+79001234567"})
        text = _text(result)
        assert "обновлены" in text
        assert "1" in text

    @pytest.mark.anyio
    async def test_snapshot_mode_is_live_runtime_limited(self, mock_db):
        handlers = _get_tool_handlers(mock_db, client_pool=SnapshotClientPool())
        result = await handlers["refresh_dialogs"]({"phone": "+79001234567"})
        text = _text(result)
        assert "live Telegram runtime" in text
        assert "snapshot" in text


class TestDialogsToolLeaveDialogs:
    @pytest.mark.anyio
    async def test_no_pool(self, mock_db):
        handlers = _get_tool_handlers(mock_db, client_pool=None)
        result = await handlers["leave_dialogs"]({"phone": "+7123456", "dialog_ids": "1,2"})
        assert "CLI-режиме" in _text(result)

    @pytest.mark.anyio
    async def test_missing_dialog_ids(self, mock_db):
        mock_db.get_accounts = AsyncMock(
            return_value=[SimpleNamespace(phone="+79001234567", is_primary=True)]
        )
        mock_db.get_setting = AsyncMock(return_value=None)
        mock_pool = MagicMock()
        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers["leave_dialogs"](
            {"phone": "+79001234567", "dialog_ids": "", "confirm": True}
        )
        assert "dialog_ids обязателен" in _text(result)

    @pytest.mark.anyio
    async def test_requires_confirmation(self, mock_db):
        mock_db.get_accounts = AsyncMock(
            return_value=[SimpleNamespace(phone="+79001234567", is_primary=True)]
        )
        mock_db.get_setting = AsyncMock(return_value=None)
        mock_pool = MagicMock()
        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers["leave_dialogs"](
            {"phone": "+79001234567", "dialog_ids": "1,2", "confirm": False}
        )
        assert "Подтвердите" in _text(result)

    @pytest.mark.anyio
    async def test_resolves_channel_type_per_dialog(self, mock_db):
        """leave_dialogs must resolve each dialog's channel_type (audit #837/7) so
        DMs/bots/legacy-groups route to the right Peer instead of PeerChannel."""
        mock_db.get_accounts = AsyncMock(
            return_value=[SimpleNamespace(phone="+79001234567", is_primary=True)]
        )
        mock_db.get_setting = AsyncMock(return_value=None)
        ch_svc = MagicMock()
        ch_svc.get_my_dialogs = AsyncMock(
            return_value=[
                {"channel_id": 900000001, "channel_type": "bot", "title": "B"},
                {"channel_id": 1900182000, "channel_type": "supergroup", "title": "S"},
            ]
        )
        action = MagicMock()
        action.leave_dialogs = AsyncMock(
            return_value=SimpleNamespace(success_count=2, results={900000001: True, -1001900182000: True})
        )
        with (
            patch("tg_agent.services.channel_service.ChannelService", return_value=ch_svc),
            patch("tg_agent.agent.tools.dialogs.TelegramActionService", return_value=action),
        ):
            handlers = _get_tool_handlers(mock_db, client_pool=MagicMock())
            await handlers["leave_dialogs"](
                {"phone": "+79001234567", "dialog_ids": "900000001,-1001900182000,1900182999", "confirm": True}
            )
        passed = dict(action.leave_dialogs.await_args.kwargs["dialogs"])
        assert passed[900000001] == "bot"
        assert passed[-1001900182000] == "supergroup"
        # An id absent from the dialog listing (stale/empty cache, or a manually supplied id)
        # must fall back to "channel" -> PeerChannel, NOT a guessed "dm" -> PeerUser. Channel
        # ids here are bare-positive, so guessing "dm" for an unknown positive id would try to
        # remove the wrong peer (the same numeric id as a user). Regression for #842 review.
        assert passed[1900182999] == "channel"

    @pytest.mark.anyio
    async def test_refuses_an_unmarked_negative_id_over_a_cached_channel(self, mock_db):
        """#2382 review: ``-107`` is a basic group's id; a channel cached under the
        same number is not what it names, and the fallback would hand the pool
        ``PeerChannel(107)``. The tool refuses before the service is asked, so no
        dialog of the list is touched."""
        mock_db.get_accounts = AsyncMock(
            return_value=[SimpleNamespace(phone="+79001234567", is_primary=True)]
        )
        mock_db.get_setting = AsyncMock(return_value=None)
        ch_svc = MagicMock()
        ch_svc.get_my_dialogs = AsyncMock(
            return_value=[
                {"channel_id": 107, "channel_type": "channel", "title": "C"},
                {"channel_id": 1900182000, "channel_type": "supergroup", "title": "S"},
            ]
        )
        action = MagicMock()
        action.leave_dialogs = AsyncMock()
        with (
            patch("tg_agent.services.channel_service.ChannelService", return_value=ch_svc),
            patch("tg_agent.agent.tools.dialogs.TelegramActionService", return_value=action),
        ):
            handlers = _get_tool_handlers(mock_db, client_pool=MagicMock())
            result = await handlers["leave_dialogs"](
                {"phone": "+79001234567", "dialog_ids": "-107,1900182000", "confirm": True}
            )
        action.leave_dialogs.assert_not_awaited()
        text = _text(result)
        assert "ничего не отправлено" in text
        assert "голым id 107" in text
        assert "-1000000000107" in text

    @pytest.mark.anyio
    async def test_addresses_a_channel_row_kept_under_the_id_typed(self, mock_db):
        """The other side of that rule: a channel row the cache keeps under the
        very id typed is the peer the caller names — not a conflict, the #2336
        fallback answers it as before."""
        mock_db.get_accounts = AsyncMock(
            return_value=[SimpleNamespace(phone="+79001234567", is_primary=True)]
        )
        mock_db.get_setting = AsyncMock(return_value=None)
        ch_svc = MagicMock()
        ch_svc.get_my_dialogs = AsyncMock(
            return_value=[{"channel_id": -100111, "channel_type": "channel", "title": "C"}]
        )
        action = MagicMock()
        action.leave_dialogs = AsyncMock(
            return_value=SimpleNamespace(success_count=1, results={-100111: True})
        )
        with (
            patch("tg_agent.services.channel_service.ChannelService", return_value=ch_svc),
            patch("tg_agent.agent.tools.dialogs.TelegramActionService", return_value=action),
        ):
            handlers = _get_tool_handlers(mock_db, client_pool=MagicMock())
            await handlers["leave_dialogs"](
                {"phone": "+79001234567", "dialog_ids": "-100111", "confirm": True}
            )
        assert action.leave_dialogs.await_args.kwargs["dialogs"] == [(-100111, "channel")]

    @pytest.mark.anyio
    async def test_lists_each_dialog_the_gate_deferred_with_its_deadline(self, mock_db):
        """#2337: a leave the local gate refused before anything left is listed
        per dialog with its deadline — not folded into a failure count."""
        mock_db.get_accounts = AsyncMock(
            return_value=[SimpleNamespace(phone="+79001234567", is_primary=True)]
        )
        mock_db.get_setting = AsyncMock(return_value=None)
        ch_svc = MagicMock()
        ch_svc.get_my_dialogs = AsyncMock(return_value=[])
        deferred = DialogRemoval(False, "deferred_by_gate", "deferred by gate: channel_lifecycle, retry in 91 s")
        action = MagicMock()
        action.leave_dialogs = AsyncMock(
            return_value=SimpleNamespace(
                success_count=1, results={1900000109: False, 1900000110: True},
                outcomes={1900000109: deferred, 1900000110: DialogRemoval(True, "done")},
            )
        )
        with (
            patch("tg_agent.services.channel_service.ChannelService", return_value=ch_svc),
            patch("tg_agent.agent.tools.dialogs.TelegramActionService", return_value=action),
        ):
            handlers = _get_tool_handlers(mock_db, client_pool=MagicMock())
            result = await handlers["leave_dialogs"](
                {"phone": "+79001234567", "dialog_ids": "1900000109,1900000110", "confirm": True}
            )
        text = _text(result)
        assert "1/2" in text
        assert "1900000109: deferred by gate: channel_lifecycle, retry in 91 s" in text
        assert "1900000110" not in text.split("1/2", 1)[1]


class TestDialogsToolDeleteDialogs:
    @pytest.mark.anyio
    async def test_no_pool(self, mock_db):
        handlers = _get_tool_handlers(mock_db, client_pool=None)
        result = await handlers["delete_dialogs"]({"phone": "+7123456", "dialog_ids": "1,2"})
        assert "CLI-режиме" in _text(result)

    @pytest.mark.anyio
    async def test_requires_confirmation(self, mock_db):
        mock_db.get_accounts = AsyncMock(
            return_value=[SimpleNamespace(phone="+79001234567", is_primary=True)]
        )
        mock_db.get_setting = AsyncMock(return_value=None)
        handlers = _get_tool_handlers(mock_db, client_pool=MagicMock())
        result = await handlers["delete_dialogs"](
            {"phone": "+79001234567", "dialog_ids": "1,2", "confirm": False}
        )
        assert "Подтвердите" in _text(result)

    @pytest.mark.anyio
    async def test_resolves_channel_type_per_dialog(self, mock_db):
        """delete_dialogs resolves each dialog's channel_type so the backend picks
        the right TL request (DeleteChannel/DeleteChat/delete_dialog)."""
        mock_db.get_accounts = AsyncMock(
            return_value=[SimpleNamespace(phone="+79001234567", is_primary=True)]
        )
        mock_db.get_setting = AsyncMock(return_value=None)
        ch_svc = MagicMock()
        ch_svc.get_my_dialogs = AsyncMock(
            return_value=[
                {"channel_id": 777, "channel_type": "group", "title": "G"},
                {"channel_id": 1900182000, "channel_type": "supergroup", "title": "S"},
            ]
        )
        action = MagicMock()
        action.delete_dialogs = AsyncMock(
            return_value=SimpleNamespace(success_count=2, results={777: True, -1001900182000: True})
        )
        with (
            patch("tg_agent.services.channel_service.ChannelService", return_value=ch_svc),
            patch("tg_agent.agent.tools.dialogs.TelegramActionService", return_value=action),
        ):
            handlers = _get_tool_handlers(mock_db, client_pool=MagicMock())
            await handlers["delete_dialogs"](
                {"phone": "+79001234567", "dialog_ids": "777,-1001900182000,1900182999", "confirm": True}
            )
        passed = dict(action.delete_dialogs.await_args.kwargs["dialogs"])
        assert passed[777] == "group"
        assert passed[-1001900182000] == "supergroup"
        # Unknown id falls back to "channel" (parity with leave).
        assert passed[1900182999] == "channel"

    @pytest.mark.anyio
    async def test_refuses_an_unmarked_negative_id_over_a_cached_channel(self, mock_db):
        """#2382 review: ``-107`` is a basic group's id; a channel cached under the
        same number is not what it names — ``dialogs delete`` of it would delete
        that channel. The tool refuses before the service is asked, so no dialog
        of the list is touched."""
        mock_db.get_accounts = AsyncMock(
            return_value=[SimpleNamespace(phone="+79001234567", is_primary=True)]
        )
        mock_db.get_setting = AsyncMock(return_value=None)
        ch_svc = MagicMock()
        ch_svc.get_my_dialogs = AsyncMock(
            return_value=[
                {"channel_id": 107, "channel_type": "supergroup", "title": "S"},
                {"channel_id": 1900182000, "channel_type": "channel", "title": "C"},
            ]
        )
        action = MagicMock()
        action.delete_dialogs = AsyncMock()
        with (
            patch("tg_agent.services.channel_service.ChannelService", return_value=ch_svc),
            patch("tg_agent.agent.tools.dialogs.TelegramActionService", return_value=action),
        ):
            handlers = _get_tool_handlers(mock_db, client_pool=MagicMock())
            result = await handlers["delete_dialogs"](
                {"phone": "+79001234567", "dialog_ids": "-107,1900182000", "confirm": True}
            )
        action.delete_dialogs.assert_not_awaited()
        text = _text(result)
        assert "ничего не отправлено" in text
        assert "голым id 107" in text
        assert "-1000000000107" in text

    @pytest.mark.anyio
    async def test_lists_each_dialog_that_was_not_deleted_with_its_word(self, mock_db):
        """#2337: a delete the local gate refused, a chat that is already gone
        and one Telegram refused are each named with their own word."""
        mock_db.get_accounts = AsyncMock(
            return_value=[SimpleNamespace(phone="+79001234567", is_primary=True)]
        )
        mock_db.get_setting = AsyncMock(return_value=None)
        ch_svc = MagicMock()
        ch_svc.get_my_dialogs = AsyncMock(return_value=[])
        action = MagicMock()
        action.delete_dialogs = AsyncMock(
            return_value=SimpleNamespace(
                success_count=0,
                results={1900000109: False, 1900000110: False, 1900000111: False},
                outcomes={
                    1900000109: DialogRemoval(
                        False, "deferred_by_gate", "deferred by gate: channel_lifecycle, retry in 191 s"
                    ),
                    1900000110: DialogRemoval(False, "not_found", "not found"),
                    1900000111: DialogRemoval(False, "refused", "Chat admin required"),
                },
            )
        )
        with (
            patch("tg_agent.services.channel_service.ChannelService", return_value=ch_svc),
            patch("tg_agent.agent.tools.dialogs.TelegramActionService", return_value=action),
        ):
            handlers = _get_tool_handlers(mock_db, client_pool=MagicMock())
            result = await handlers["delete_dialogs"](
                {"phone": "+79001234567", "dialog_ids": "1900000109,1900000110,1900000111", "confirm": True}
            )
        text = _text(result)
        assert "0/3" in text
        assert "1900000109: deferred by gate: channel_lifecycle, retry in 191 s" in text
        assert "1900000110: not found" in text
        assert "1900000111: refused: Chat admin required" in text


JOIN_TOOL_NAMES = ("join_channel", "join_chat", "subscribe_channel")


class _SessionOwner:
    """A session owner over the relay: keeps the wait op open and, given ``record``,
    pushes it 0.02 s after the subscription — the joined chat's anti-bot challenge."""

    challenge = {
        "phone": "+79001234567", "chat_id": -1002000000001, "chat_title": "Club", "message_id": 501,
        "sender_name": "@keeper_bot", "text": "Ann, press the button", "date": None,
        "sender_id": 9201, "is_bot": True, "has_buttons": True, "mentioned": True,
    }

    def __init__(self, record: dict | None = None):
        self.record = record
        self.calls: list[tuple[str, dict]] = []
        self._push: Any = None

    def on_push(self, handler) -> None:
        self._push = handler

    async def call(self, op, **fields):
        self.calls.append((op, fields))
        if self.record is not None:
            asyncio.get_running_loop().call_later(0.02, self._push, {"push": "wait.message", **self.record})
        await asyncio.sleep(30)


class TestDialogsToolJoinChannel:
    @pytest.mark.anyio
    @pytest.mark.parametrize("tool_name", JOIN_TOOL_NAMES)
    async def test_no_pool(self, mock_db, tool_name):
        handlers = _get_tool_handlers(mock_db, client_pool=None)
        result = await handlers[tool_name]({"phone": "+7123456", "target": "@prog_ai"})
        assert "CLI-режиме" in _text(result)

    @pytest.mark.anyio
    @pytest.mark.parametrize("tool_name", JOIN_TOOL_NAMES)
    async def test_missing_target(self, mock_db, tool_name):
        mock_db.get_accounts = AsyncMock(
            return_value=[SimpleNamespace(phone="+79001234567", is_primary=True)]
        )
        mock_db.get_setting = AsyncMock(return_value=None)
        handlers = _get_tool_handlers(mock_db, client_pool=MagicMock())
        result = await handlers[tool_name]({"phone": "+79001234567", "confirm": True})
        assert "target обязателен" in _text(result)

    @pytest.mark.anyio
    @pytest.mark.parametrize("tool_name", JOIN_TOOL_NAMES)
    async def test_requires_confirmation(self, mock_db, tool_name):
        mock_db.get_accounts = AsyncMock(
            return_value=[SimpleNamespace(phone="+79001234567", is_primary=True)]
        )
        mock_db.get_setting = AsyncMock(return_value=None)
        handlers = _get_tool_handlers(mock_db, client_pool=MagicMock())
        result = await handlers[tool_name](
            {"phone": "+79001234567", "target": "@prog_ai", "confirm": False}
        )
        assert "Подтвердите" in _text(result)

    @pytest.mark.anyio
    @pytest.mark.parametrize("tool_name", JOIN_TOOL_NAMES)
    async def test_with_confirm_success(self, mock_db, tool_name):
        mock_db.get_accounts = AsyncMock(
            return_value=[SimpleNamespace(phone="+79001234567", is_primary=True)]
        )
        mock_db.get_setting = AsyncMock(return_value=None)
        mock_client = AsyncMock()
        mock_client.get_entity = AsyncMock(return_value="entity")
        mock_client.get_input_entity = AsyncMock(return_value="entity")
        mock_client.join_channel = AsyncMock()
        mock_pool = MagicMock()
        mock_pool.get_native_client_by_phone = AsyncMock(return_value=(mock_client, "+79001234567"))
        mock_pool.release_client = AsyncMock()
        mock_pool.relay = _SessionOwner()  # a session owner that serves the watch's op
        # The tool goes through the join funnel (#2154): an empty journal lets the join through.
        mock_db.repos.join_log = SimpleNamespace(joins_since=AsyncMock(return_value=[]), record=AsyncMock())

        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers[tool_name](
            {"phone": "+79001234567", "target": "@prog_ai", "confirm": True}
        )

        text = _text(result)
        assert "подписан/вступил" in text and "не удалось" not in text
        mock_client.join_channel.assert_awaited_once_with("entity")

    @staticmethod
    def _pressable_join(mock_db, monkeypatch, *, record: AsyncMock | None = None) -> MagicMock:
        """The join tool's doubles for a join that is challenged at once and whose
        challenge message can be read back and pressed (#2297): the pool over them.
        ``record`` is what the journal's write answers."""
        mock_db.get_accounts = AsyncMock(
            return_value=[SimpleNamespace(phone="+79001234567", is_primary=True)]
        )
        mock_db.get_setting = AsyncMock(return_value=None)
        peer = PeerChannel(2000000001)
        mock_client = AsyncMock()
        mock_client.get_entity = AsyncMock(return_value=peer)
        mock_client.get_input_entity = AsyncMock(return_value=peer)
        mock_client.join_channel = AsyncMock()
        mock_client.get_participant = AsyncMock(return_value=SimpleNamespace(
            participant=ChannelParticipantSelf(user_id=1, inviter_id=1, date=datetime(2026, 12, 5, tzinfo=timezone.utc))
        ))
        # The auto-press reads the challenge's message again and presses it (#2297).
        markup = ReplyInlineMarkup(rows=[KeyboardInlineButtonRow(buttons=[
            KeyboardInlineButton("Я не бот!", InlineButtonTypeCallback(b"yes")),
        ])])

        async def _iter_messages(entity, ids=None, **_kwargs):
            yield SimpleNamespace(id=501, reply_markup=markup)

        mock_client.iter_messages = _iter_messages
        mock_client.press_callback_button = AsyncMock()
        monkeypatch.setattr("tg_agent.services.telegram_actions._pause_before_press", AsyncMock())
        mock_pool = MagicMock()
        mock_pool.get_native_client_by_phone = AsyncMock(return_value=(mock_client, "+79001234567"))
        mock_pool.release_client = AsyncMock()
        mock_pool.relay = _SessionOwner(_SessionOwner.challenge)
        mock_db.repos.join_log = SimpleNamespace(
            joins_since=AsyncMock(return_value=[]), record=record if record is not None else AsyncMock()
        )
        return mock_pool

    @pytest.mark.anyio
    @pytest.mark.parametrize("tool_name", JOIN_TOOL_NAMES)
    async def test_the_watch_verdict_rides_the_answer(self, mock_db, tool_name, monkeypatch):
        """(#2187) The tool runs the same watch as the CLI, for the module's default
        window, and the anti-bot's challenge of that window is its verdict; the journal
        keeps the join and the challenge — and the press that follows the verdict (#2297)."""
        mock_pool = self._pressable_join(mock_db, monkeypatch)

        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        # A second, not the 50 s a live call holds — but a whole second: a loaded CI
        # runner must not starve the event loop past the window before the push lands.
        with patch("tg_agent.agent.tools.dialogs.DEFAULT_WATCH_SEC", 1.0):
            result = await handlers[tool_name](
                {"phone": "+79001234567", "target": "@third", "confirm": True}
            )

        text = _text(result)
        assert "подписан/вступил" in text and "не удалось" not in text
        assert "Вердикт: challenge from @keeper_bot after" in text
        assert "Нажато автоматически: 'Я не бот!'" in text
        # The subscription opened before the request, for the default window's length.
        ((op, fields),) = mock_pool.relay.calls
        assert op == "wait.messages" and fields["first_wait_sec"] == _JOIN_HEADROOM_SEC + 1.0
        journal = mock_db.repos.join_log.record.await_args_list
        assert [call.kwargs["event"] for call in journal] == ["joined", "challenge", "pressed"]

    @pytest.mark.anyio
    @pytest.mark.parametrize("tool_name", JOIN_TOOL_NAMES)
    async def test_a_pressed_button_whose_row_was_refused_is_not_told_as_unpressed(
        self, mock_db, tool_name, monkeypatch
    ):
        """(#2297, review) #2173 for the pressed row: the answer says the button was
        pressed and names the record that is missing. An answer that called the press
        lacking would have the agent press again."""

        async def _refuse_pressed(**fields):
            if fields["event"] == "pressed":
                raise RuntimeError("disk full")

        mock_pool = self._pressable_join(mock_db, monkeypatch, record=AsyncMock(side_effect=_refuse_pressed))
        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)

        with patch("tg_agent.agent.tools.dialogs.DEFAULT_WATCH_SEC", 1.0):
            result = await handlers[tool_name](
                {"phone": "+79001234567", "target": "@third", "confirm": True}
            )

        text = _text(result)
        assert "Вердикт: challenge from @keeper_bot after" in text
        assert "Нажато автоматически: 'Я не бот!'" in text
        assert "was pressed" in text and "disk full" in text
        assert "не удалось" not in text and "not pressed automatically" not in text

    @pytest.mark.anyio
    @pytest.mark.parametrize("tool_name", JOIN_TOOL_NAMES)
    async def test_with_confirm_reports_a_join_whose_row_was_not_written(self, mock_db, tool_name):
        """Telegram answered and the journal row was refused (#2173): the join is
        still reported as happened, and the missing record follows it."""
        mock_db.get_accounts = AsyncMock(
            return_value=[SimpleNamespace(phone="+79001234567", is_primary=True)]
        )
        mock_db.get_setting = AsyncMock(return_value=None)
        mock_client = AsyncMock()
        mock_client.get_entity = AsyncMock(return_value="entity")
        mock_client.get_input_entity = AsyncMock(return_value="entity")
        mock_client.join_channel = AsyncMock()
        mock_pool = MagicMock()
        mock_pool.get_native_client_by_phone = AsyncMock(return_value=(mock_client, "+79001234567"))
        mock_pool.release_client = AsyncMock()
        mock_db.repos.join_log = SimpleNamespace(
            joins_since=AsyncMock(return_value=[]), record=AsyncMock(side_effect=RuntimeError("disk full"))
        )

        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers[tool_name](
            {"phone": "+79001234567", "target": "@prog_ai", "confirm": True}
        )

        text = _text(result)
        assert "подписан/вступил" in text and "Ошибка подписки" not in text
        assert "Join journal not written, the record needs reconciliation: disk full." in text
        assert "Do not send a second join to recover the record." in text

    @pytest.mark.anyio
    @pytest.mark.parametrize("tool_name", JOIN_TOOL_NAMES)
    async def test_with_confirm_reports_a_sent_join_request(self, mock_db, tool_name):
        """A request that waits for an admin is not a join (#2154)."""
        mock_db.get_accounts = AsyncMock(
            return_value=[SimpleNamespace(phone="+79001234567", is_primary=True)]
        )
        mock_db.get_setting = AsyncMock(return_value=None)
        mock_client = AsyncMock()
        mock_client.get_entity = AsyncMock(return_value="entity")
        mock_client.get_input_entity = AsyncMock(return_value="entity")
        mock_client.join_channel = AsyncMock(side_effect=InviteRequestSentError(None))
        mock_pool = MagicMock()
        mock_pool.get_native_client_by_phone = AsyncMock(return_value=(mock_client, "+79001234567"))
        mock_pool.release_client = AsyncMock()
        mock_db.repos.join_log = SimpleNamespace(joins_since=AsyncMock(return_value=[]), record=AsyncMock())

        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers[tool_name](
            {"phone": "+79001234567", "target": "@prog_ai", "confirm": True}
        )

        text = _text(result)
        assert "подал заявку на вступление" in text and "подписан/вступил" not in text

    @pytest.mark.anyio
    @pytest.mark.parametrize("tool_name", JOIN_TOOL_NAMES)
    async def test_the_join_limit_refuses_before_telegram(self, mock_db, tool_name):
        """Two joins in 24 h: the third is refused before any request (#2154)."""
        mock_db.get_accounts = AsyncMock(
            return_value=[SimpleNamespace(phone="+79001234567", is_primary=True)]
        )
        mock_db.get_setting = AsyncMock(return_value=None)
        mock_client = AsyncMock()
        mock_client.get_input_entity = AsyncMock(return_value="entity")
        mock_client.join_channel = AsyncMock()
        mock_pool = MagicMock()
        mock_pool.get_native_client_by_phone = AsyncMock(return_value=(mock_client, "+79001234567"))
        mock_pool.release_client = AsyncMock()
        joins = [{"chat_id": -100111, "event": "joined", "at": "2026-12-06T06:00:00+00:00"},
                 {"chat_id": -100222, "event": "requested", "at": "2026-12-06T07:00:00+00:00"}]
        mock_db.repos.join_log = SimpleNamespace(joins_since=AsyncMock(return_value=joins), record=AsyncMock())

        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers[tool_name](
            {"phone": "+79001234567", "target": "@prog_ai", "confirm": True}
        )

        text = _text(result)
        assert "Лимит вступлений" in text and "--force" in text
        mock_client.join_channel.assert_not_awaited()


class TestDialogsToolPressCallbackButton:
    """(#2497) The agent's one-off press of an anti-bot's check button — `dialogs press`
    for an agent session: the service's own press, with the store beside it."""

    @staticmethod
    def _pressable(message: Any) -> tuple[MagicMock, _PressableClient]:
        """The service's pool over a client whose every read answers *message*; the
        chat's marked id resolves to its peer."""
        client = _PressableClient(message)
        return _pressable_pool(client), client

    @pytest.mark.anyio
    async def test_no_pool(self, mock_db):
        handlers = _get_tool_handlers(mock_db, client_pool=None)
        result = await handlers["press_callback_button"]({"phone": PHONE, "chat_id": "@third", "message_id": 501})
        assert "CLI-режиме" in _text(result)

    @pytest.mark.anyio
    async def test_requires_confirmation(self, mock_db):
        pool, client = self._pressable(SimpleNamespace(reply_markup=_inline_markup(("Я не бот!", b"yes"))))
        handlers = _get_tool_handlers(mock_db, client_pool=pool)
        result = await handlers["press_callback_button"](
            {"phone": PHONE, "chat_id": "@third", "message_id": 501}
        )
        assert "Подтвердите" in _text(result)
        assert client.presses == []

    @pytest.mark.anyio
    async def test_missing_arguments_are_named(self, mock_db):
        handlers = _get_tool_handlers(mock_db, client_pool=MagicMock())
        without_chat = await handlers["press_callback_button"]({"phone": PHONE, "message_id": 501, "confirm": True})
        assert "chat_id обязателен" in _text(without_chat)
        without_message = await handlers["press_callback_button"](
            {"phone": PHONE, "chat_id": "@third", "confirm": True}
        )
        assert "message_id" in _text(without_message) and "целым числом" in _text(without_message)

    @pytest.mark.anyio
    async def test_a_fractional_message_id_is_refused(self, mock_db):
        """The reaction tool's guard (#736): a fractional id is not truncated onto another
        message, whose button would be pressed instead."""
        pool, client = self._pressable(SimpleNamespace(reply_markup=_inline_markup(("Я не бот!", b"yes"))))
        handlers = _get_tool_handlers(mock_db, client_pool=pool)
        result = await handlers["press_callback_button"](
            {"phone": PHONE, "chat_id": "@third", "message_id": 501.7, "confirm": True}
        )
        assert "целым числом" in _text(result)
        assert client.presses == []

    @pytest.mark.anyio
    async def test_a_miss_names_the_offered_buttons_and_presses_nothing(self, db):
        pool, client = self._pressable(
            SimpleNamespace(reply_markup=_inline_markup(("Правила", None), ("Подтвердить", b"ok")))
        )
        handlers = _get_tool_handlers(db, client_pool=pool)
        result = await handlers["press_callback_button"](
            {"phone": PHONE, "chat_id": "@third", "message_id": 501, "confirm": True}
        )
        text = _text(result)
        assert "no callback button that looks like an anti-bot check" in text
        assert "Правила" in text and "Подтвердить" in text
        assert client.presses == []

    @pytest.mark.anyio
    async def test_the_press_is_the_service_s_over_the_store(self, db):
        """The store rides along, as it does for `dialogs press`: a label this account
        pressed in this chat before is a needle — the built-ins miss "Открой дверь" —
        and the press of the waiting challenge's own message is journaled `pressed`
        with the challenge's bot."""
        for event, fields in (
            ("joined", {}),
            ("pressed", {"bot_username": "@keeper_bot", "message_id": 9, "text": "Открой дверь"}),
            ("challenge", {"bot_username": "@keeper_bot", "message_id": 11}),
        ):
            await db.repos.join_log.record(phone=PHONE, chat_id=MARKED, event=event, **fields)
        pool, client = self._pressable(SimpleNamespace(reply_markup=_inline_markup(("Открой дверь", b"door"))))
        handlers = _get_tool_handlers(db, client_pool=pool)

        result = await handlers["press_callback_button"](
            {"phone": PHONE, "chat_id": str(MARKED), "message_id": 11, "confirm": True}
        )

        assert "Нажата кнопка 'Открой дверь' на сообщении #11" in _text(result)
        assert client.presses == [(PeerChannel(CLUB), 11, b"door")]
        rows = await _journal(db)
        assert [row["event"] for row in rows] == ["joined", "pressed", "challenge", "pressed"]
        assert (rows[-1]["chat_id"], rows[-1]["bot_username"], rows[-1]["message_id"], rows[-1]["text"]) == (
            MARKED, "@keeper_bot", 11, "Открой дверь",
        )

    @pytest.mark.anyio
    async def test_a_pressed_button_whose_row_the_database_refused_is_not_told_as_unpressed(self, db):
        """#2173 for the tool's answer: the button was pressed — said so — and the record
        that is missing is named. An answer that called the press lacking would have the
        agent press again."""
        for event, fields in (("joined", {}), ("challenge", {"bot_username": "@keeper_bot", "message_id": 11})):
            await db.repos.join_log.record(phone=PHONE, chat_id=MARKED, event=event, **fields)
        pool, client = self._pressable(SimpleNamespace(reply_markup=_inline_markup(("Я не бот!", b"yes"))))
        record = db.repos.join_log.record

        async def _refuse_pressed(**fields):
            if fields["event"] == "pressed":
                raise RuntimeError("disk full")
            return await record(**fields)

        with patch.object(db.repos.join_log, "record", side_effect=_refuse_pressed):
            handlers = _get_tool_handlers(db, client_pool=pool)
            result = await handlers["press_callback_button"](
                {"phone": PHONE, "chat_id": str(MARKED), "message_id": 11, "confirm": True}
            )

        text = _text(result)
        assert "Нажата кнопка 'Я не бот!' на сообщении #11" in text
        assert client.presses == [(PeerChannel(CLUB), 11, b"yes")]
        assert "was pressed" in text and "disk full" in text
        assert "не нажата" not in text


class TestDialogsToolGetForumTopics:
    @pytest.mark.anyio
    async def test_missing_channel_id(self, mock_db):
        handlers = _get_tool_handlers(mock_db)
        result = await handlers["get_forum_topics"]({})
        assert "channel_id обязателен" in _text(result)

    @pytest.mark.anyio
    async def test_empty_topics(self, mock_db):
        mock_db.get_forum_topics = AsyncMock(return_value=[])
        handlers = _get_tool_handlers(mock_db)
        result = await handlers["get_forum_topics"]({"channel_id": 123})
        assert "не найдены" in _text(result)

    @pytest.mark.anyio
    async def test_with_topics(self, mock_db):
        # Реальный контракт ChannelsRepository.get_forum_topics: ключ "id" (#1552).
        topics = [
            {"id": 1, "title": "General"},
            {"id": 2, "title": "Off-topic"},
        ]
        mock_db.get_forum_topics = AsyncMock(return_value=topics)
        handlers = _get_tool_handlers(mock_db)
        result = await handlers["get_forum_topics"]({"channel_id": 123})
        text = _text(result)
        assert "General" in text
        assert "Off-topic" in text
        assert "id=1" in text

    @pytest.mark.anyio
    async def test_error(self, mock_db):
        mock_db.get_forum_topics = AsyncMock(side_effect=Exception("no access"))
        handlers = _get_tool_handlers(mock_db)
        result = await handlers["get_forum_topics"]({"channel_id": 123})
        assert "Ошибка" in _text(result)


class TestDialogsToolClearDialogCache:
    @pytest.mark.anyio
    async def test_requires_confirmation(self, mock_db):
        mock_db.get_setting = AsyncMock(return_value=None)
        handlers = _get_tool_handlers(mock_db)
        result = await handlers["clear_dialog_cache"]({"phone": "+79001234567", "confirm": False})
        assert "Подтвердите" in _text(result)

    @pytest.mark.anyio
    async def test_clears_for_phone(self, mock_db):
        mock_db.get_setting = AsyncMock(return_value=None)
        mock_db.repos = MagicMock()
        mock_db.repos.dialog_cache.clear_dialogs = AsyncMock()
        mock_pool = MagicMock()
        mock_pool.invalidate_dialogs_cache = MagicMock()
        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers["clear_dialog_cache"]({"phone": "+79001234567", "confirm": True})
        assert "очищен" in _text(result)
        mock_db.repos.dialog_cache.clear_dialogs.assert_awaited_once_with("+79001234567")

    @pytest.mark.anyio
    async def test_clears_all_when_no_phone(self, mock_db):
        mock_db.get_setting = AsyncMock(return_value=None)
        mock_db.repos = MagicMock()
        mock_db.repos.dialog_cache.clear_all_dialogs = AsyncMock()
        handlers = _get_tool_handlers(mock_db)
        result = await handlers["clear_dialog_cache"]({"phone": "", "confirm": True})
        assert "очищен" in _text(result)
        mock_db.repos.dialog_cache.clear_all_dialogs.assert_awaited_once()

    @pytest.mark.anyio
    async def test_no_phone_requires_explicit_phone_when_acl_configured(self, mock_db):
        mock_db.get_setting = AsyncMock(return_value='{"phone": {"clear_dialog_cache": true}}')
        mock_db.repos = MagicMock()
        mock_db.repos.dialog_cache.clear_all_dialogs = AsyncMock()
        handlers = _get_tool_handlers(mock_db)

        result = await handlers["clear_dialog_cache"]({"phone": "", "confirm": True})

        assert "Укажите phone" in _text(result)
        mock_db.repos.dialog_cache.clear_all_dialogs.assert_not_awaited()


class TestDialogsToolGetCacheStatus:
    @pytest.mark.anyio
    async def test_empty_cache(self, mock_db):
        mock_db.repos = MagicMock()
        mock_db.repos.dialog_cache.get_all_phones = AsyncMock(return_value=[])
        handlers = _get_tool_handlers(mock_db)
        result = await handlers["get_cache_status"]({})
        assert "пуст" in _text(result)

    @pytest.mark.anyio
    async def test_with_cache_entries(self, mock_db):
        from datetime import datetime, timezone

        mock_db.repos = MagicMock()
        mock_db.repos.dialog_cache.get_all_phones = AsyncMock(return_value=["+79001234567"])
        mock_db.repos.dialog_cache.count_dialogs = AsyncMock(return_value=42)
        mock_db.repos.dialog_cache.get_cached_at = AsyncMock(
            return_value=datetime(2026, 1, 1, 12, 0, 0, tzinfo=timezone.utc)
        )
        handlers = _get_tool_handlers(mock_db)
        result = await handlers["get_cache_status"]({})
        text = _text(result)
        assert "+79001234567" in text
        assert "42" in text
        assert "2026-01-01" in text

    @pytest.mark.anyio
    async def test_error(self, mock_db):
        mock_db.repos = MagicMock()
        mock_db.repos.dialog_cache.get_all_phones = AsyncMock(side_effect=Exception("cache err"))
        handlers = _get_tool_handlers(mock_db)
        result = await handlers["get_cache_status"]({})
        assert "Ошибка" in _text(result)
