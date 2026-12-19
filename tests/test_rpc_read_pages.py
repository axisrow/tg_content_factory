"""Count real Telethon page and retry dispatches, independently of gates."""
import asyncio
from datetime import datetime, timezone
from typing import Any, cast

import pytest
from telethon import TelegramClient, errors, functions, types
from telethon.sessions import MemorySession

from tests.test_rpc_guard_integration import PHONE, make_pool
from tg_agent.telegram.backends import TelegramTransportSession
from tg_agent.telegram.dm_history import read_dialog_history


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["history", "search", "replies", "search_retry"])
async def test_every_physical_page_and_internal_retry_spends_one_ceiling_slot(mode, monkeypatch):
    client = TelegramClient(MemorySession(), 1, "offline")
    pool = make_pool()
    sent = []
    failed = False

    def send(request, ordered=False):
        nonlocal failed
        sent.append(request)
        future = asyncio.get_running_loop().create_future()
        if mode == "search_retry" and not failed:
            failed = True
            future.set_exception(errors.RpcCallFailError(request=request))
            return future
        assert isinstance(request, (functions.messages.GetHistoryRequest,
                                    functions.messages.SearchRequest, functions.messages.GetRepliesRequest))
        high = min(250, (request.offset_id or 251) - 1)
        messages: list[types.TypeMessage] = [
            types.Message(id=mid, peer_id=types.PeerChannel(100), message="body",
                          date=datetime.now(timezone.utc))
            for mid in range(high, max(0, high - request.limit), -1)
        ]
        future.set_result(types.messages.MessagesSlice(count=250, messages=messages,
                                                       chats=[], users=[], topics=[]))
        return future

    async def instant_sleep(seconds):
        pass

    monkeypatch.setattr(asyncio, "sleep", instant_sleep)
    client._sender.send = send
    session = TelegramTransportSession(client, phone=PHONE, pool=pool)
    options: dict[str, Any] = {"limit": 250, "wait_time": 0}
    if mode.startswith("search"):
        options["search"] = "body"
    if mode == "replies":
        options["reply_to"] = 500
    messages = [message async for message in session.stream_messages(types.InputPeerChannel(100, 100), **options)]
    assert [message.id for message in messages] == list(range(250, 0, -1))
    assert len(sent) == (4 if mode == "search_retry" else 3)
    assert pool._outgoing_ceiling._limiter.used("process") == len(sent)
    assert pool._rate_limit_gate.snapshot(PHONE)["categories"]["history"]["used"] == 1
    assert pool._resolve_rate_limiter.used(PHONE) == 0


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("options", "request_type"),
    [({}, functions.messages.GetHistoryRequest), ({"reply_to": 11}, functions.messages.GetRepliesRequest)],
    ids=["chat", "topic"],
)
async def test_read_dialog_history_asks_every_page_of_its_scope_alone(options, request_type):
    """#2284: through the real Telethon iterator a topic page is one
    ``messages.getReplies`` under the topic's id from the exclusive
    ``offset_id`` — never a page of the chat's history — and the chat read is
    what it was."""
    client = TelegramClient(MemorySession(), 1, "offline")
    cast(Any, client.session).process_entities([
        types.Channel(
            id=100, access_hash=100, title="Forum", photo=types.ChatPhotoEmpty(),
            date=datetime.now(timezone.utc), megagroup=True, forum=True,
        )
    ])
    pool = make_pool()
    # Telethon moves a page request's offset on once its page has come back, so
    # the scope a request left with is read off it as it is dispatched.
    sent: list[tuple[str, int | None, int | None]] = []

    def send(request, ordered=False):
        sent.append((type(request).__name__, request.offset_id, getattr(request, "msg_id", None)))
        future = asyncio.get_running_loop().create_future()
        if not isinstance(request, request_type):
            future.set_exception(AssertionError(type(request).__name__))
            return future
        high = min(250, (request.offset_id or 251) - 1)
        page: list[types.TypeMessage] = [
            types.Message(id=mid, peer_id=types.PeerChannel(100), message="body",
                          date=datetime.now(timezone.utc))
            for mid in range(high, max(0, high - request.limit), -1)
        ]
        future.set_result(types.messages.MessagesSlice(count=250, messages=page,
                                                       chats=[], users=[], topics=[]))
        return future

    client._sender.send = send
    session = TelegramTransportSession(client, phone=PHONE, pool=pool)

    messages = await read_dialog_history(
        session, api_id=1, api_hash="offline", peer=-1000000000100, limit=100, offset_id=151, **options
    )

    assert [message.id for message in messages] == list(range(51, 151))
    assert sent == [(request_type.__name__, 151, options.get("reply_to"))]
