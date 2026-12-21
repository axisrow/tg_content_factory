from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import Sequence
from contextlib import contextmanager
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
import typer
from telethon.errors import FloodWaitError
from telethon_floodgate import TelegramRateLimitedError

from tests.helpers import AsyncIterMessages, FakeCliTelethonClient, make_channel_entity
from tg_agent.cli.commands.search import search_impl
from tg_agent.cli.main import main
from tg_agent.config import AppConfig
from tg_agent.database import Database
from tg_agent.models import Account, Channel, Message
from tg_agent.search import telegram_search as telegram_search_module
from tg_agent.search.engine import SearchEngine
from tg_agent.services.embedding_service import EmbeddingService
from tg_agent.telegram import pool_flood


@pytest.mark.anyio
async def test_search_local_empty(db):
    engine = SearchEngine(db)
    result = await engine.search_local("test")
    assert result.total == 0
    assert result.messages == []
    assert result.query == "test"


@pytest.mark.anyio
async def test_search_local_with_results(db):
    messages = [
        Message(
            channel_id=-100123,
            message_id=1,
            text="Important news about crypto",
            date=datetime.now(timezone.utc),
        ),
        Message(
            channel_id=-100123,
            message_id=2,
            text="Weather forecast today",
            date=datetime.now(timezone.utc),
        ),
    ]
    await db.insert_messages_batch(messages)

    engine = SearchEngine(db)
    result = await engine.search_local("crypto")
    assert result.total == 1
    assert "crypto" in (result.messages[0].text or "")


@pytest.mark.anyio
async def test_search_local_pagination(db):
    messages = [
        Message(
            channel_id=-100123,
            message_id=i,
            text=f"Test message number {i}",
            date=datetime.now(timezone.utc),
        )
        for i in range(20)
    ]
    await db.insert_messages_batch(messages)

    engine = SearchEngine(db)
    result = await engine.search_local("Test", limit=5, offset=0)
    assert len(result.messages) == 5
    # total is a lower bound since #766 (offset + page size), has_more marks
    # the remaining pages instead of an exact COUNT.
    assert result.total == 5
    assert result.has_more is True

    last_page = await engine.search_local("Test", limit=5, offset=15)
    assert len(last_page.messages) == 5
    assert last_page.has_more is False
    assert last_page.total == 20


@pytest.mark.anyio
async def test_search_local_maps_channel_title(db):
    from tg_agent.models import Channel

    await db.add_channel(Channel(channel_id=-100123, title="Crypto News", username="crypto_news"))
    messages = [
        Message(
            channel_id=-100123,
            message_id=1,
            text="Bitcoin update",
            date=datetime.now(timezone.utc),
        ),
    ]
    await db.insert_messages_batch(messages)

    engine = SearchEngine(db)
    result = await engine.search_local("Bitcoin")
    assert result.total == 1
    assert result.messages[0].channel_title == "Crypto News"
    assert result.messages[0].channel_username == "crypto_news"


@pytest.mark.anyio
async def test_search_semantic_with_results(db, monkeypatch):
    await db.insert_messages_batch(
        [
            Message(
                channel_id=-100123,
                message_id=1,
                text="Bitcoin sentiment is rising",
                date=datetime.now(timezone.utc),
            ),
            Message(
                channel_id=-100123,
                message_id=2,
                text="Rainy weather all week",
                date=datetime.now(timezone.utc),
            ),
        ]
    )
    rows = await db.execute_fetchall("SELECT id, text FROM messages ORDER BY id")
    ids_by_text = {row["text"]: int(row["id"]) for row in rows}
    embeddings = [
        (ids_by_text["Bitcoin sentiment is rising"], [1.0, 0.0]),
        (ids_by_text["Rainy weather all week"], [0.0, 1.0]),
    ]
    await db.repos.messages.upsert_message_embeddings(embeddings)
    await db.repos.messages.upsert_message_embedding_json(embeddings)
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

    engine = SearchEngine(db)
    result = await engine.search_semantic("bitcoin")

    assert result.total >= 1
    assert result.messages[0].text == "Bitcoin sentiment is rising"


def _make_mock_api_message(channel_id=100123, msg_id=42, text="Test message about AI"):
    from telethon.tl.types import PeerChannel

    msg = MagicMock()
    msg.peer_id = PeerChannel(channel_id=channel_id)
    msg.id = msg_id
    msg.from_id = None
    msg.message = text
    msg.date = datetime.now(timezone.utc)
    msg.media = None
    msg.views = 123
    msg.forwards = 4
    msg.replies = SimpleNamespace(replies=5)
    msg.reactions = None
    return msg


def _make_search_response(messages, chats=None, users=None):
    response = MagicMock()
    response.messages = messages
    response.chats = chats or []
    response.users = users or []
    response.next_rate = None
    return response


def _make_resolved_message(
    chat_id=100123,
    chat_title="My Chat",
    chat_username: str | None = "my_chat",
    msg_id=42,
    text="resolved message",
    sender_id=999,
    sender_first="John",
    sender_last="Doe",
):
    chat = MagicMock()
    chat.id = chat_id
    chat.title = chat_title
    chat.username = chat_username

    sender = MagicMock()
    sender.id = sender_id
    sender.first_name = sender_first
    sender.last_name = sender_last
    sender.title = ""

    msg = MagicMock()
    msg.id = msg_id
    msg.chat = chat
    msg.sender = sender
    msg.message = text
    msg.text = text
    msg.date = datetime.now(timezone.utc)
    msg.media = None
    msg.views = 123
    msg.forwards = 4
    msg.replies = SimpleNamespace(replies=5)
    msg.reactions = None
    return msg


async def _connect_search_account(
    harness,
    *,
    phone: str,
    session_string: str,
    client: FakeCliTelethonClient,
    is_premium: bool = False,
):
    harness.queue_cli_client(phone=phone, client=client)
    await harness.add_account(
        phone=phone,
        session_string=session_string,
        is_primary=True,
        is_premium=is_premium,
    )
    await harness.initialize_connected_accounts()


@pytest.mark.anyio
async def test_search_telegram_returns_results(db, real_pool_harness_factory):
    mock_msg = _make_mock_api_message()
    mock_chat = MagicMock()
    mock_chat.id = 100123
    mock_chat.title = "Test Channel"
    mock_chat.username = "test_channel"

    response = _make_search_response([mock_msg], chats=[mock_chat])
    harness = real_pool_harness_factory()
    await _connect_search_account(
        harness,
        phone="+1234567890",
        session_string="premium-session",
        is_premium=True,
        client=FakeCliTelethonClient(
            me=SimpleNamespace(premium=True),
            invoke_side_effect=lambda request: response,
        ),
    )

    engine = SearchEngine(db, pool=harness.pool)
    result = await engine.search_telegram("AI", limit=10)

    assert result.total == 1
    assert result.query == "AI"
    assert result.messages[0].message_id == 42
    assert result.messages[0].text == "Test message about AI"
    assert result.messages[0].channel_title == "Test Channel"
    assert result.messages[0].id is not None
    assert result.messages[0].views == 123
    assert result.messages[0].forwards == 4
    assert result.messages[0].reply_count == 5


@pytest.mark.anyio
async def test_search_telegram_ignores_quota_probe_failure_when_search_succeeds(
    db,
    real_pool_harness_factory,
):
    mock_msg = _make_mock_api_message()
    mock_chat = MagicMock()
    mock_chat.id = 100123
    mock_chat.title = "Test Channel"
    mock_chat.username = "test_channel"

    response = _make_search_response([mock_msg], chats=[mock_chat])

    def _invoke(request):
        if request.__class__.__name__ == "CheckSearchPostsFloodRequest":
            raise RuntimeError("quota unavailable")
        return response

    harness = real_pool_harness_factory()
    await _connect_search_account(
        harness,
        phone="+1234567890",
        session_string="premium-session",
        is_premium=True,
        client=FakeCliTelethonClient(
            me=SimpleNamespace(premium=True),
            invoke_side_effect=_invoke,
        ),
    )

    engine = SearchEngine(db, pool=harness.pool)
    result = await engine.search_telegram("AI", limit=10)

    assert result.total == 1
    assert result.error is None
    assert result.messages[0].message_id == 42


@pytest.mark.anyio
async def test_search_telegram_quota_timeout_returns_diagnostic_error_and_releases_client(
    db,
    real_pool_harness_factory,
    monkeypatch,
    caplog,
):
    monkeypatch.setattr(telegram_search_module, "PREMIUM_SEARCH_RPC_TIMEOUT_SEC", 0.01)
    caplog.set_level(logging.WARNING, logger="tg_agent.search.telegram_search")

    request_names: list[str] = []

    async def _invoke(request):
        request_names.append(request.__class__.__name__)
        if request.__class__.__name__ == "CheckSearchPostsFloodRequest":
            await asyncio.sleep(0.1)
        return _make_search_response([])

    harness = real_pool_harness_factory()
    phone = "+1234567890"
    client = FakeCliTelethonClient(me=SimpleNamespace(premium=True))
    client.invoke = AsyncMock(side_effect=_invoke)
    await _connect_search_account(
        harness,
        phone=phone,
        session_string="premium-session",
        is_premium=True,
        client=client,
    )

    engine = SearchEngine(db, pool=harness.pool)
    result = await engine.search_telegram("slow quota", limit=10)

    assert result.total == 0
    assert result.error is not None
    assert "stage=quota" in result.error
    assert request_names == ["CheckSearchPostsFloodRequest"]
    assert "premium_search timeout stage=quota" in caplog.text
    assert "slow quota" not in caplog.text
    assert phone not in caplog.text
    assert "+12...7890" in caplog.text

    leased = await harness.pool.get_premium_client()
    assert leased is not None
    _, leased_phone = leased
    await harness.pool.release_client(leased_phone)


@pytest.mark.anyio
async def test_search_telegram_rpc_timeout_returns_diagnostic_error_and_releases_client(
    db,
    real_pool_harness_factory,
    monkeypatch,
    caplog,
):
    monkeypatch.setattr(telegram_search_module, "PREMIUM_SEARCH_RPC_TIMEOUT_SEC", 0.01)
    caplog.set_level(logging.WARNING, logger="tg_agent.search.telegram_search")

    async def _invoke(request):
        if request.__class__.__name__ == "CheckSearchPostsFloodRequest":
            return SimpleNamespace(total_daily=100, remains=10, wait_till=None, query_is_free=False)
        await asyncio.sleep(0.1)
        return _make_search_response([])

    harness = real_pool_harness_factory()
    phone = "+1234567890"
    client = FakeCliTelethonClient(me=SimpleNamespace(premium=True))
    client.invoke = AsyncMock(side_effect=_invoke)
    await _connect_search_account(
        harness,
        phone=phone,
        session_string="premium-session",
        is_premium=True,
        client=client,
    )

    engine = SearchEngine(db, pool=harness.pool)
    result = await engine.search_telegram("slow rpc", limit=10)

    assert result.total == 0
    assert result.error is not None
    assert "stage=telegram_rpc" in result.error
    assert "premium_search timeout stage=telegram_rpc" in caplog.text
    assert "slow rpc" not in caplog.text
    assert phone not in caplog.text
    assert "+12...7890" in caplog.text

    leased = await harness.pool.get_premium_client()
    assert leased is not None
    _, leased_phone = leased
    await harness.pool.release_client(leased_phone)


@pytest.mark.anyio
# mutmut_skip: green in the normal lanes and in sandbox isolation, but the
# serial sandbox stats run leaks the unmasked "Connected account" pool record
# into this test's caplog (leaky-leftover class in [tool.mutmut]) and the
# phone-not-in-caplog pin dies on a healthy code path.
@pytest.mark.mutmut_skip
async def test_search_telegram_success_logs_safe_diagnostics(
    db,
    real_pool_harness_factory,
    caplog,
):
    mock_msg = _make_mock_api_message()
    mock_chat = MagicMock()
    mock_chat.id = 100123
    mock_chat.title = "Test Channel"
    mock_chat.username = "test_channel"

    response = _make_search_response([mock_msg], chats=[mock_chat])
    harness = real_pool_harness_factory()
    phone = "+1234567890"
    await _connect_search_account(
        harness,
        phone=phone,
        session_string="premium-session",
        is_premium=True,
        client=FakeCliTelethonClient(
            me=SimpleNamespace(premium=True),
            invoke_side_effect=lambda request: response,
        ),
    )

    caplog.set_level(logging.INFO, logger="tg_agent.search.telegram_search")
    engine = SearchEngine(db, pool=harness.pool)
    result = await engine.search_telegram("AI", limit=10)

    assert result.total == 1
    assert "premium_search start mode=telegram" in caplog.text
    assert "premium_search success" in caplog.text
    assert "query_hash=" in caplog.text
    assert "AI" not in caplog.text
    assert phone not in caplog.text
    assert "+12...7890" in caplog.text


@pytest.mark.anyio
async def test_search_telegram_caches_to_db(db, real_pool_harness_factory):
    mock_msg = _make_mock_api_message(channel_id=100456, msg_id=7, text="cached search result")
    mock_chat = MagicMock()
    mock_chat.id = 100456
    mock_chat.title = "Cache Channel"
    mock_chat.username = None

    response = _make_search_response([mock_msg], chats=[mock_chat])
    harness = real_pool_harness_factory()
    await _connect_search_account(
        harness,
        phone="+1234567890",
        session_string="premium-session",
        is_premium=True,
        client=FakeCliTelethonClient(
            me=SimpleNamespace(premium=True),
            invoke_side_effect=lambda request: response,
        ),
    )

    engine = SearchEngine(db, pool=harness.pool)
    await engine.search_telegram("cached", limit=5)

    messages, total = await db.search_messages(query="cached", limit=10, offset=0)
    assert total == 1
    assert messages[0].text == "cached search result"


@pytest.mark.anyio
async def test_search_telegram_preserves_sender_identity(db, real_pool_harness_factory):
    from telethon.tl.types import PeerUser

    mock_msg = _make_mock_api_message(channel_id=100457, msg_id=8, text="identity search result")
    mock_msg.from_id = PeerUser(user_id=999)
    mock_chat = MagicMock()
    mock_chat.id = 100457
    mock_chat.title = "Identity Channel"
    mock_chat.username = None
    mock_user = SimpleNamespace(id=999, first_name="John", last_name="Doe", username="@jdoe")

    response = _make_search_response([mock_msg], chats=[mock_chat], users=[mock_user])
    harness = real_pool_harness_factory()
    await _connect_search_account(
        harness,
        phone="+1234567890",
        session_string="premium-session",
        is_premium=True,
        client=FakeCliTelethonClient(
            me=SimpleNamespace(premium=True),
            invoke_side_effect=lambda request: response,
        ),
    )

    engine = SearchEngine(db, pool=harness.pool)
    result = await engine.search_telegram("identity", limit=5)

    assert result.total == 1
    assert result.messages[0].sender_id == 999
    assert result.messages[0].sender_name == "John Doe"
    assert result.messages[0].sender_first_name == "John"
    assert result.messages[0].sender_last_name == "Doe"
    assert result.messages[0].sender_username == "jdoe"
    messages, total = await db.search_messages(query="identity", limit=10, offset=0)
    assert total == 1
    assert messages[0].sender_username == "jdoe"


@pytest.mark.anyio
async def test_search_telegram_no_pool(db):
    engine = SearchEngine(db, pool=None)
    result = await engine.search_telegram("anything")

    assert result.total == 0
    assert result.messages == []
    assert result.query == "anything"
    assert result.error == "Нет подключённых Telegram-аккаунтов."


@pytest.mark.anyio
async def test_search_telegram_no_premium(db, real_pool_harness_factory):
    harness = real_pool_harness_factory()
    engine = SearchEngine(db, pool=harness.pool)
    result = await engine.search_telegram("query")

    assert result.total == 0
    assert result.messages == []
    assert "Premium" in result.error


@pytest.mark.anyio
async def test_search_telegram_flood_wait_does_not_mark_generic_account_flood(
    db,
    real_pool_harness_factory,
):
    def _raise_flood(_request):
        err = FloodWaitError(request=None, capture=0)
        err.seconds = 45
        raise err

    harness = real_pool_harness_factory()
    phone = "+1234567890"
    await _connect_search_account(
        harness,
        phone=phone,
        session_string="premium-session",
        is_premium=True,
        client=FakeCliTelethonClient(
            me=SimpleNamespace(premium=True),
            invoke_side_effect=_raise_flood,
        ),
    )

    engine = SearchEngine(db, pool=harness.pool)
    result = await engine.search_telegram("query")

    assert result.total == 0
    assert result.flood_wait is not None
    accounts = await db.get_accounts(active_only=True)
    flooded = next(account for account in accounts if account.phone == phone)
    assert flooded.flood_wait_until is None
    unavailable_reason = await harness.pool.get_premium_unavailability_reason()
    assert "Flood Wait" in unavailable_reason


@pytest.mark.anyio
async def test_check_search_quota_flood_wait_returns_none_and_marks_premium_flood(
    db,
    real_pool_harness_factory,
):
    def _raise_flood(_request):
        err = FloodWaitError(request=None, capture=0)
        err.seconds = 21
        raise err

    harness = real_pool_harness_factory()
    phone = "+1234567890"
    await _connect_search_account(
        harness,
        phone=phone,
        session_string="premium-session",
        is_premium=True,
        client=FakeCliTelethonClient(
            me=SimpleNamespace(premium=True),
            invoke_side_effect=_raise_flood,
        ),
    )

    engine = SearchEngine(db, pool=harness.pool)
    quota = await engine.check_search_quota("query")

    assert quota is None
    accounts = await db.get_accounts(active_only=True)
    flooded = next(account for account in accounts if account.phone == phone)
    assert flooded.flood_wait_until is None
    unavailable_reason = await harness.pool.get_premium_unavailability_reason()
    assert "Flood Wait" in unavailable_reason


@pytest.mark.anyio
async def test_search_my_chats_runtime_error_returns_search_result(
    db,
    real_pool_harness_factory,
):
    async def _broken_iter(*args, **kwargs):
        raise RuntimeError("telegram api failure")
        yield

    harness = real_pool_harness_factory()
    await _connect_search_account(
        harness,
        phone="+1234567890",
        session_string="session-1",
        client=FakeCliTelethonClient(
            dialogs=[],
            iter_messages_factory=_broken_iter,
        ),
    )

    engine = SearchEngine(db, pool=harness.pool)
    result = await engine.search_my_chats("query")

    assert result.total == 0
    assert "telegram api failure" in result.error


@pytest.mark.anyio
async def test_search_my_chats_returns_results(db, real_pool_harness_factory):
    mock_msg = _make_resolved_message()
    harness = real_pool_harness_factory()
    await _connect_search_account(
        harness,
        phone="+1234567890",
        session_string="session-1",
        client=FakeCliTelethonClient(
            dialogs=[],
            iter_messages_factory=lambda *args, **kwargs: AsyncIterMessages([mock_msg]),
        ),
    )

    engine = SearchEngine(db, pool=harness.pool)
    result = await engine.search_my_chats("resolved", limit=10)

    assert result.total == 1
    assert result.messages[0].message_id == 42
    assert result.messages[0].text == "resolved message"
    assert result.messages[0].channel_title == "My Chat"


@pytest.mark.anyio
async def test_search_my_chats_reads_no_dialog_list(
    db,
    real_pool_harness_factory,
):
    """A search does not read the dialog list first, on a cold phone too.

    Every live search used to sweep the account's whole list unless the warm
    flag was fresh (#2000).
    """
    mock_msg = _make_resolved_message()
    harness = real_pool_harness_factory()
    phone = "+1234567890"
    client = FakeCliTelethonClient(
        dialogs=[],
        iter_messages_factory=lambda *args, **kwargs: AsyncIterMessages([mock_msg]),
    )
    await _connect_search_account(
        harness,
        phone=phone,
        session_string="session-1",
        client=client,
    )

    engine = SearchEngine(db, pool=harness.pool)
    result = await engine.search_my_chats("resolved", limit=10)

    assert result.total == 1
    client.get_dialogs.assert_not_awaited()


@pytest.mark.anyio
async def test_search_my_chats_reports_flood_wait_and_marks_account(
    db,
    real_pool_harness_factory,
):
    async def _flood_iter(*args, **kwargs):
        err = FloodWaitError(request=None, capture=0)
        err.seconds = 33
        raise err
        yield

    harness = real_pool_harness_factory()
    phone = "+1234567890"
    await _connect_search_account(
        harness,
        phone=phone,
        session_string="session-1",
        client=FakeCliTelethonClient(
            dialogs=[],
            iter_messages_factory=_flood_iter,
        ),
    )

    engine = SearchEngine(db, pool=harness.pool)
    result = await engine.search_my_chats("query")

    assert result.total == 0
    assert result.flood_wait is not None
    assert result.flood_wait.wait_seconds == 33
    assert "Flood wait 33s" in (result.error or "")
    # #1832: the search (history-family) flood scopes to the family — the
    # account-wide write timer stays unset and the family row is recorded.
    accounts = await db.get_accounts(active_only=True)
    flooded = next(account for account in accounts if account.phone == phone)
    assert flooded.flood_wait_until is None
    family_floods = await db.repos.accounts.list_active_family_floods(phone=phone)
    assert phone in family_floods and "history" in family_floods[phone]


@pytest.mark.anyio
async def test_search_my_chats_no_pool(db):
    engine = SearchEngine(db, pool=None)
    result = await engine.search_my_chats("anything")

    assert result.total == 0
    assert result.error == "Нет подключённых Telegram-аккаунтов."


@pytest.mark.anyio
async def test_search_my_chats_no_clients(db, real_pool_harness_factory):
    harness = real_pool_harness_factory()
    engine = SearchEngine(db, pool=harness.pool)
    result = await engine.search_my_chats("query")

    assert result.total == 0
    assert result.error == "Нет доступных Telegram-аккаунтов. Проверьте подключение."


# ---------------------------------------------------------------------------
# A search of an account's own dialogs stays on that account (#2071)
# ---------------------------------------------------------------------------

PRIMARY_PHONE = "+1234567890"
OTHER_PHONE = "+1098765432"


def _own_dialogs_client(text: str, *, chat_id: int = 100123) -> FakeCliTelethonClient:
    return FakeCliTelethonClient(
        dialogs=[],
        iter_messages_factory=lambda *args, **kwargs: AsyncIterMessages(
            [_make_resolved_message(chat_id=chat_id, text=text)]
        ),
    )


async def _connect_second_account(harness, client: FakeCliTelethonClient) -> None:
    harness.queue_cli_client(phone=OTHER_PHONE, client=client)
    await harness.add_account(phone=OTHER_PHONE, session_string="session-2")
    await harness.initialize_connected_accounts()


@pytest.mark.anyio
async def test_search_my_chats_stays_on_the_primary_under_a_resolve_flood(
    db,
    real_pool_harness_factory,
):
    """A person's own dialogs belong to one account (#2071).

    A FloodWait on username lookups is not this search's — it resolves
    nothing — so the primary account keeps serving it. Twice, because the pick
    is pinned rather than rotated, and once more through the channel mode
    without a channel, which is the same read. The lookup pause stays in place.
    """
    primary_client = _own_dialogs_client("from the primary")
    other_client = _own_dialogs_client("from the other account", chat_id=200456)
    harness = real_pool_harness_factory()
    await _connect_search_account(
        harness,
        phone=PRIMARY_PHONE,
        session_string="session-1",
        client=primary_client,
    )
    await _connect_second_account(harness, other_client)
    await harness.pool.report_family_flood(PRIMARY_PHONE, 120, "resolve")

    engine = SearchEngine(db, pool=harness.pool)
    for _ in range(2):
        result = await engine.search_my_chats("query")
        assert result.error is None
        assert [message.text for message in result.messages] == ["from the primary"]
    result = await engine.search_in_channel(None, "query")
    assert result.error is None
    assert [message.text for message in result.messages] == ["from the primary"]

    assert other_client.iter_messages.call_count == 0
    floods = await db.repos.accounts.list_active_family_floods(phone=PRIMARY_PHONE)
    assert "resolve" in floods.get(PRIMARY_PHONE, {})


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("pause", "source"),
    [("history", "family: history"), ("account-wide", "account-wide")],
)
async def test_search_my_chats_reports_the_primary_pause_and_reads_no_other_account(
    db,
    real_pool_harness_factory,
    pause,
    source,
):
    """When the primary account itself cannot read, the search says so and
    stops (#2071): another account's dialogs are a different scope, not a
    fallback."""
    primary_client = FakeCliTelethonClient(dialogs=[])
    other_client = _own_dialogs_client("from the other account", chat_id=200456)
    harness = real_pool_harness_factory()
    await _connect_search_account(
        harness,
        phone=PRIMARY_PHONE,
        session_string="session-1",
        client=primary_client,
    )
    await _connect_second_account(harness, other_client)
    if pause == "history":
        await harness.pool.report_family_flood(PRIMARY_PHONE, 300, "history")
    else:
        await harness.pool.report_flood(PRIMARY_PHONE, 300)

    result = await SearchEngine(db, pool=harness.pool).search_my_chats("query")

    assert result.messages == [] and result.total == 0
    assert result.flood_wait is not None
    assert 0 < result.flood_wait.wait_seconds <= 300
    assert result.error is not None
    assert PRIMARY_PHONE in result.error and source in result.error
    assert primary_client.iter_messages.call_count == 0
    assert other_client.iter_messages.call_count == 0
    assert not harness.pool._in_use


@pytest.mark.anyio
async def test_search_my_chats_follows_the_default_account_rule(db, real_pool_harness_factory):
    """The pick is pinned to the default account (#1480): the primary, and when
    that one is not connected the first connected account."""
    other_client = _own_dialogs_client("from the other account", chat_id=200456)
    harness = real_pool_harness_factory()
    await _connect_search_account(
        harness,
        phone=PRIMARY_PHONE,
        session_string="session-1",
        client=FakeCliTelethonClient(dialogs=[]),
    )
    await _connect_second_account(harness, other_client)
    await harness.pool.remove_client(PRIMARY_PHONE)

    for _ in range(2):
        result = await SearchEngine(db, pool=harness.pool).search_my_chats("query")
        assert result.error is None
        assert [message.text for message in result.messages] == ["from the other account"]


# ---------------------------------------------------------------------------
# A channel search keeps the account that resolved the channel (#2290)
# ---------------------------------------------------------------------------

CLOSED_CHANNEL_ID = 1900000107
_NO_SUCH_PEER = ValueError("Could not find the input entity for PeerChannel")


def _closed_channel_account(text: str, *, member: bool = True, entity_resolver=None) -> FakeCliTelethonClient:
    """A closed channel is read by its members alone: another account cannot resolve the peer."""
    return FakeCliTelethonClient(
        dialogs=[],
        entity_resolver=entity_resolver
        or (
            (lambda _peer: make_channel_entity(CLOSED_CHANNEL_ID))
            if member
            else (lambda _peer: _NO_SUCH_PEER)
        ),
        iter_messages_factory=lambda *args, **kwargs: AsyncIterMessages(
            [
                _make_resolved_message(
                    chat_id=CLOSED_CHANNEL_ID,
                    chat_title="Closed Test Channel",
                    chat_username=None,
                    text=text,
                )
            ]
        ),
    )


def test_cli_batch_channel_search_keeps_the_account_that_resolved_the_channel(
    tmp_path,
    telethon_cli_spy,
    capsys,
):
    """#2290. The lease pool's round robin handed the batch's second query to the
    next account — no member of the closed channel, which could not resolve it —
    while the same term alone, on a fresh pool, asked the primary, a member."""
    db_path = str(tmp_path / "cli.db")
    member = _closed_channel_account("found", member=True)
    outsider = _closed_channel_account("found", member=False)
    telethon_cli_spy.bind(PRIMARY_PHONE, member)
    telethon_cli_spy.bind(OTHER_PHONE, outsider)
    asyncio.run(
        _seed_cli_db(
            db_path,
            Account(phone=PRIMARY_PHONE, session_string="session-1", is_primary=True),
            Account(phone=OTHER_PHONE, session_string="session-2"),
        )
    )
    config = _cli_config(tmp_path)
    options = dict(mode="channel", channel_id=CLOSED_CHANNEL_ID)

    # The control: the second term alone — a fresh pool asks the primary, a member.
    code, out, err = _run_search_cli(db_path, config, capsys, query="second", **options)
    assert code == 0 and err == ""
    assert [hit["text"] for hit in json.loads(out)["messages"]] == ["found"]

    # The batch of both terms: the same store, the same two accounts. The outsider
    # is compared with its own count before the batch — the control's metadata
    # fetch for the channel it discovered takes any available account (#808),
    # which is not the batch's doing.
    asked = (outsider.get_entity.call_count, outsider.get_dialogs.call_count)
    code, out, err = _run_search_cli(db_path, config, capsys, query=["first", "second"], **options)
    envelopes = json.loads(out)["queries"]
    assert [envelope["error"] for envelope in envelopes] == [None, None]
    assert [[hit["text"] for hit in envelope["messages"]] for envelope in envelopes] == [["found"], ["found"]]
    assert code == 0 and err == ""
    assert (outsider.get_entity.call_count, outsider.get_dialogs.call_count) == asked
    assert outsider.iter_messages.call_count == 0


@pytest.mark.anyio
async def test_channel_search_forgets_an_account_that_stopped_resolving_the_channel(
    db,
    real_pool_harness_factory,
):
    """The remembered account outlives its access only until its own miss: the
    query after it picks afresh instead of asking the same account again."""
    reading = True

    def _member_resolver(_peer):
        nonlocal reading
        return make_channel_entity(CLOSED_CHANNEL_ID) if reading else _NO_SUCH_PEER

    member = _closed_channel_account("found", entity_resolver=_member_resolver)
    outsider = _closed_channel_account("found", member=False)
    harness = real_pool_harness_factory()
    await _connect_search_account(
        harness, phone=PRIMARY_PHONE, session_string="session-1", client=member
    )
    await _connect_second_account(harness, outsider)
    engine = SearchEngine(db, pool=harness.pool)

    assert (await engine.search_in_channel(CLOSED_CHANNEL_ID, "first")).error is None
    reading = False
    assert (await engine.search_in_channel(CLOSED_CHANNEL_ID, "second")).error is not None
    asked = member.get_entity.call_count, outsider.get_entity.call_count

    await engine.search_in_channel(CLOSED_CHANNEL_ID, "third")

    assert member.get_entity.call_count == asked[0]  # the account that missed is not asked again
    assert outsider.get_entity.call_count > asked[1]  # the pick moved on


@pytest.mark.anyio
@pytest.mark.parametrize(
    "unanswered",
    [
        asyncio.TimeoutError(),
        TelegramRateLimitedError("+70000000009", "resolve", 5.0),
        ValueError("Request was unsuccessful 6 time(s)"),
    ],
    ids=["timeout", "refusal", "transient"],
)
async def test_channel_search_keeps_the_remembered_account_through_an_unanswered_resolve(
    db,
    real_pool_harness_factory,
    unanswered,
):
    """A resolve that did not answer is not a miss (#2150): the account stays
    remembered, and the next query asks it again instead of rotating away.
    Telethon's «Request was unsuccessful» is such an answer although it is a
    ValueError (#1245)."""
    unanswered_now = False

    def _member_resolver(_peer):
        nonlocal unanswered_now
        return unanswered if unanswered_now else make_channel_entity(CLOSED_CHANNEL_ID)

    member = _closed_channel_account("found", entity_resolver=_member_resolver)
    outsider = _closed_channel_account("found", member=False)
    harness = real_pool_harness_factory()
    await _connect_search_account(
        harness, phone=PRIMARY_PHONE, session_string="session-1", client=member
    )
    await _connect_second_account(harness, outsider)
    engine = SearchEngine(db, pool=harness.pool)

    assert (await engine.search_in_channel(CLOSED_CHANNEL_ID, "first")).error is None
    unanswered_now = True
    assert (await engine.search_in_channel(CLOSED_CHANNEL_ID, "second")).error is not None
    unanswered_now = False
    asked = outsider.get_entity.call_count

    result = await engine.search_in_channel(CLOSED_CHANNEL_ID, "third")

    assert result.error is None
    assert [message.text for message in result.messages] == ["found"]
    assert outsider.get_entity.call_count == asked  # the member was asked again, not another account


EXTRA_PHONES = ("+79000000001", "+79000000002")


@pytest.mark.anyio
async def test_channel_search_keeps_the_remembered_account_when_another_account_misses(
    db,
    real_pool_harness_factory,
):
    """A miss by another account says nothing about the remembered one (#1245). While
    the reading account's lease is taken, the pick moves on and that account misses;
    the reading account stays remembered for the query after it."""
    member = _closed_channel_account("found", member=True)
    outsiders = [_closed_channel_account("found", member=False) for _ in range(3)]
    harness = real_pool_harness_factory()
    await _connect_search_account(
        harness, phone=PRIMARY_PHONE, session_string="session-1", client=member
    )
    for phone, outsider in zip((OTHER_PHONE, *EXTRA_PHONES), outsiders, strict=True):
        harness.queue_cli_client(phone=phone, client=outsider)
        await harness.add_account(phone=phone, session_string=f"session-{phone}")
        await harness.initialize_connected_accounts()
    engine = SearchEngine(db, pool=harness.pool)

    assert (await engine.search_in_channel(CLOSED_CHANNEL_ID, "first")).error is None
    # A collection pass of this channel holds the reading account's lease.
    taken = await harness.pool.get_client_by_phone(PRIMARY_PHONE)
    assert taken is not None
    assert (await engine.search_in_channel(CLOSED_CHANNEL_ID, "second")).error is not None
    asked = [outsider.get_entity.call_count for outsider in outsiders]
    await harness.pool.release_client(PRIMARY_PHONE)

    result = await engine.search_in_channel(CLOSED_CHANNEL_ID, "third")

    assert result.error is None
    assert [message.text for message in result.messages] == ["found"]
    assert [outsider.get_entity.call_count for outsider in outsiders] == asked  # nobody else was asked


PUBLIC_CHANNEL_ID = 2000000001


def _public_channel_account(text: str, msg_id: int) -> FakeCliTelethonClient:
    """A channel with a username: every account resolves it; this one answers with ``text``."""
    return FakeCliTelethonClient(
        dialogs=[],
        entity_resolver=lambda _peer: make_channel_entity(PUBLIC_CHANNEL_ID, username="public_channel"),
        iter_messages_factory=lambda *args, **kwargs: AsyncIterMessages(
            [
                _make_resolved_message(
                    chat_id=PUBLIC_CHANNEL_ID,
                    chat_title="Public Test Channel",
                    chat_username="public_channel",
                    msg_id=msg_id,
                    text=text,
                )
            ]
        ),
    )


@pytest.mark.anyio
async def test_channel_search_lets_a_username_channel_keep_the_round_robin(db, real_pool_harness_factory):
    """Only a channel without a username is bound to one account. One with a username
    is readable from every account, so consecutive queries keep taking their turn
    over them — and the history budget of each — as they did before."""
    first = _public_channel_account("from the first account", msg_id=81)
    second = _public_channel_account("from the second account", msg_id=82)
    harness = real_pool_harness_factory()
    await _connect_search_account(
        harness, phone=PRIMARY_PHONE, session_string="session-1", client=first
    )
    await _connect_second_account(harness, second)
    # The channel is known to the store: the first query discovers nothing, so
    # no metadata read takes a pick between the two queries.
    await db.add_channel(
        Channel(channel_id=PUBLIC_CHANNEL_ID, title="Public Test Channel", username="public_channel")
    )
    engine = SearchEngine(db, pool=harness.pool)

    results = [await engine.search_in_channel(PUBLIC_CHANNEL_ID, query) for query in ("first", "second")]

    assert [result.error for result in results] == [None, None]
    assert [[message.text for message in result.messages] for result in results] == [
        ["from the first account"],
        ["from the second account"],
    ]


# ---------------------------------------------------------------------------
# The Premium search pause belongs to the account, not to the process (#2053)
# ---------------------------------------------------------------------------

_QUOTA_OK = SimpleNamespace(total_daily=100, remains=10, wait_till=None, query_is_free=False)


def _premium_transport(
    calls: list[str],
    *,
    flooded: str,
    wait: int,
    flood_once: bool = False,
    messages: Sequence = (),
    chats: Sequence = (),
) -> FakeCliTelethonClient:
    """A Premium account's transport: ``flooded`` waits, everything else answers.

    It keeps refusing ``flooded`` — the issue's stub server — unless
    ``flood_once`` is set. ``SearchPostsRequest`` answers ``messages`` and their ``chats``.
    """
    refusing = True

    def _invoke(request):
        nonlocal refusing
        name = request.__class__.__name__
        calls.append(name)
        if name == flooded and refusing:
            if flood_once:
                refusing = False
            err = FloodWaitError(request=None, capture=0)
            err.seconds = wait
            raise err
        if name == "CheckSearchPostsFloodRequest":
            return _QUOTA_OK
        return _make_search_response(list(messages), chats=list(chats))

    return FakeCliTelethonClient(
        me=SimpleNamespace(premium=True), invoke_side_effect=_invoke
    )


async def _connect_premium_account(harness, client: FakeCliTelethonClient) -> None:
    await _connect_search_account(
        harness,
        phone=PRIMARY_PHONE,
        session_string="premium-session",
        is_premium=True,
        client=client,
    )


async def _restart_pool(real_pool_harness_factory, client: FakeCliTelethonClient):
    """A new process over the same SQLite: a fresh pool, the same transport."""
    restarted = real_pool_harness_factory()
    restarted.queue_cli_client(phone=PRIMARY_PHONE, client=client)
    await restarted.initialize_connected_accounts()
    return restarted.pool


@pytest.mark.anyio
@pytest.mark.parametrize("flooded", ["CheckSearchPostsFloodRequest", "SearchPostsRequest"])
async def test_premium_search_pause_is_kept_by_a_new_pool(
    db,
    real_pool_harness_factory,
    flooded,
):
    """A restarted worker is a new pool over the same SQLite (#2053). Until the
    deadline it refuses the search locally: no quota probe and no search
    reaches the transport."""
    calls: list[str] = []
    client = _premium_transport(calls, flooded=flooded, wait=90)
    harness = real_pool_harness_factory()
    await _connect_premium_account(harness, client)
    first = await SearchEngine(db, pool=harness.pool).search_telegram("query")
    assert first.flood_wait is not None and first.flood_wait.wait_seconds == 90
    await harness.pool.disconnect_all()  # the process ends

    restarted = await _restart_pool(real_pool_harness_factory, client)
    # Each fresh pool knows the pause before its first pick; its reports say so.
    assert "Flood Wait" in await restarted.get_premium_unavailability_reason()
    fresh = await _restart_pool(real_pool_harness_factory, client)
    assert (await fresh.get_premium_stats_availability()).state == "all_flooded"
    reached = len(calls)
    second = await SearchEngine(db, pool=restarted).search_telegram("query")

    assert len(calls) == reached, "the new pool asked Telegram again before the deadline"
    assert second.messages == []
    assert second.error is not None and "Flood Wait" in second.error


class _WallClock(datetime):
    """The pool's wall clock for the premium pause, turned by the test.

    ``pool_flood`` reads every deadline of that pause through its own
    ``datetime``; moving the clock is how a test passes the deadline without
    sleeping through it.
    """

    offset = timedelta(0)

    @classmethod
    def now(cls, tz=None):
        return datetime.now(tz) + cls.offset


@pytest.mark.anyio
async def test_premium_search_pause_ends_with_its_deadline(
    db,
    real_pool_harness_factory,
    monkeypatch,
):
    """The stored pause is a deadline, not a lock (#2053): once it passes, the
    new pool searches again."""
    monkeypatch.setattr(pool_flood, "datetime", _WallClock)
    calls: list[str] = []
    client = _premium_transport(calls, flooded="SearchPostsRequest", wait=90, flood_once=True)
    harness = real_pool_harness_factory()
    await _connect_premium_account(harness, client)
    first = await SearchEngine(db, pool=harness.pool).search_telegram("query")
    assert first.flood_wait is not None
    await harness.pool.disconnect_all()
    restarted = await _restart_pool(real_pool_harness_factory, client)
    reached = len(calls)

    paused = await SearchEngine(db, pool=restarted).search_telegram("query")
    assert len(calls) == reached
    assert paused.error is not None and "Flood Wait" in paused.error

    monkeypatch.setattr(_WallClock, "offset", timedelta(seconds=91))
    result = await SearchEngine(db, pool=restarted).search_telegram("query")

    assert result.error is None
    assert calls[reached:] == ["CheckSearchPostsFloodRequest", "SearchPostsRequest"]


@pytest.mark.anyio
async def test_premium_search_pause_is_stored_and_leaves_other_picks_alone(
    db,
    real_pool_harness_factory,
):
    """The pause is stored with the other family floods and gates the premium
    pick alone (#2053): a general lease or a collection run on the same account
    is not this response's concern."""
    harness = real_pool_harness_factory()
    await _connect_premium_account(harness, FakeCliTelethonClient(me=SimpleNamespace(premium=True)))
    await harness.pool.report_premium_flood(PRIMARY_PHONE, 90)

    floods = await db.repos.accounts.list_active_family_floods(phone=PRIMARY_PHONE)
    assert set(floods.get(PRIMARY_PHONE, {})) == {"premium_search"}
    assert floods[PRIMARY_PHONE]["premium_search"] > datetime.now(timezone.utc)

    assert await harness.pool.get_premium_client() is None
    leased = await harness.pool.get_available_client()
    assert leased is not None and leased[1] == PRIMARY_PHONE
    await harness.pool.release_client(PRIMARY_PHONE)
    assert await harness.pool.available_collection_client_count() == 1


# ---------------------------------------------------------------------------
# The same facts through the real CLI (#2071, #2053): every run opens and
# closes its own pool over the same SQLite file.
# ---------------------------------------------------------------------------

_CLI_SECRET = "test-session-encryption-key"


def _cli_config(tmp_path) -> AppConfig:
    config = AppConfig()
    config.telegram.api_id = 12345
    config.telegram.api_hash = "test_hash"
    config.telegram_runtime.session_cache_dir = str(tmp_path / "sessions")
    return config


async def _seed_cli_db(db_path: str, *accounts: Account, family_floods=()) -> None:
    db = Database(db_path, session_encryption_secret=_CLI_SECRET)
    await db.initialize()
    try:
        for account in accounts:
            await db.add_account(account)
        for phone, family, seconds in family_floods:
            await db.repos.accounts.set_family_flood(
                phone, family, datetime.now(timezone.utc) + timedelta(seconds=seconds)
            )
    finally:
        await db.close()


@contextmanager
def _cli_db(db_path: str, config: AppConfig):
    """``runtime.init_db`` hands the command its own connection to the disposable store.

    A connection the command leaves open is closed on the way out: its aiosqlite
    thread would keep the pytest process from exiting (a hang, not a failure).
    """
    opened: list[Database] = []

    async def _init_db(_config_path):
        db = Database(db_path, session_encryption_secret=_CLI_SECRET)
        await db.initialize()
        opened.append(db)
        return config, db

    with patch("tg_agent.cli.runtime.init_db", side_effect=_init_db):
        try:
            yield
        finally:
            for db in opened:
                if db._connection.db is not None:
                    asyncio.run(db.close())


def _run_search_cli(db_path: str, config: AppConfig, capsys, **options) -> tuple[int, str, str]:
    """One real CLI run — its own SQLite connection and its own pool: (exit code, stdout, stderr)."""
    code = 0
    with _cli_db(db_path, config):
        try:
            asyncio.run(search_impl("config.yaml", output_format="json", **options))
        except typer.Exit as exc:
            code = exc.exit_code
    captured = capsys.readouterr()
    return code, captured.out, captured.err


def test_cli_premium_search_pause_is_kept_by_the_next_run(tmp_path, telethon_cli_spy, capsys):
    """#2053 at the CLI: a new run used to ask Telegram again while most of the
    pause was still left."""
    db_path = str(tmp_path / "cli.db")
    calls: list[str] = []
    client = _premium_transport(calls, flooded="SearchPostsRequest", wait=90)
    telethon_cli_spy.bind(PRIMARY_PHONE, client)
    asyncio.run(
        _seed_cli_db(
            db_path,
            Account(
                phone=PRIMARY_PHONE,
                session_string="premium-session",
                is_primary=True,
                is_premium=True,
            ),
        )
    )
    config = _cli_config(tmp_path)

    code, out, err = _run_search_cli(db_path, config, capsys, query="query", mode="telegram")
    assert code == 1
    assert json.loads(out)["flood_wait"] == 90
    assert calls == ["CheckSearchPostsFloodRequest", "SearchPostsRequest"]

    code, out, err = _run_search_cli(db_path, config, capsys, query="query", mode="telegram")
    assert calls == ["CheckSearchPostsFloodRequest", "SearchPostsRequest"]
    assert code == 1
    envelope = json.loads(out)
    assert envelope["messages"] == [] and "Flood Wait" in envelope["error"]
    assert "Flood Wait" in err


# ---------------------------------------------------------------------------
# A live hit names its media (#2361)
#
# Two wirings set the class on a live hit — the Premium search builds its
# hits itself, the channel read converts them — and neither had a test
# reading it.
# ---------------------------------------------------------------------------


def test_cli_premium_search_hit_carries_the_media_class_of_the_live_message(
    tmp_path, telethon_cli_spy, capsys
):
    """#2361: a Premium-search hit carries the media class read off the live message —
    `photo` for a photo post, `null` for a text post — as the last field, in the
    vocabulary the store outputs print."""
    from telethon.tl.types import MessageMediaPhoto

    channel = MagicMock()
    channel.id = 1900000109
    channel.title = "Synthetic Channel"
    channel.username = None
    photo = _make_mock_api_message(channel_id=1900000109, msg_id=7001, text="a caption")
    photo.media = MessageMediaPhoto(photo=MagicMock(), ttl_seconds=None)
    text_post = _make_mock_api_message(channel_id=1900000109, msg_id=7002, text="plain words")
    db_path = str(tmp_path / "cli.db")
    calls: list[str] = []
    client = _premium_transport(
        calls, flooded="NothingIsFloodedRequest", wait=0, messages=[photo, text_post], chats=[channel]
    )
    telethon_cli_spy.bind(PRIMARY_PHONE, client)
    asyncio.run(
        _seed_cli_db(
            db_path,
            Account(
                phone=PRIMARY_PHONE,
                session_string="premium-session",
                is_primary=True,
                is_premium=True,
            ),
        )
    )
    config = _cli_config(tmp_path)

    code, out, err = _run_search_cli(db_path, config, capsys, query="needle", mode="telegram")

    assert code == 0, err
    hits = {hit["message_id"]: hit for hit in json.loads(out)["messages"]}
    assert hits[7001]["media_type"] == "photo"
    assert hits[7002]["media_type"] is None
    assert list(hits[7001])[-1] == "media_type"  # additive: last key


def test_cli_channel_search_hit_carries_the_media_class_of_the_live_message(
    tmp_path, telethon_cli_spy, capsys
):
    """#2361: the channel search converts its hits by another wiring; run through
    `main()`, a photo hit prints `photo` as the last key, a text hit `null`."""
    from telethon.tl.types import MessageMediaPhoto

    photo = _hit(703, text="a needle under a photo")
    photo.media = MessageMediaPhoto(photo=MagicMock(), ttl_seconds=None)
    text_post = _hit(704)
    db_path = str(tmp_path / "cli.db")
    asyncio.run(_seed_search_store(db_path))
    config = _search_account(db_path, tmp_path, telethon_cli_spy, photo, text_post)

    code = _run_search_command(
        db_path,
        config,
        _PURGE_WORD,
        "--mode",
        "channel",
        "--channel-id",
        str(_PURGE_CHANNEL),
        "--limit",
        "50",
        "--format",
        "json",
    )
    captured = capsys.readouterr()

    assert code == 0, captured.err
    hits = {hit["message_id"]: hit for hit in json.loads(captured.out)["messages"]}
    assert hits[703]["media_type"] == "photo"
    assert hits[704]["media_type"] is None
    assert list(hits[703])[-1] == "media_type"  # additive: last key


@pytest.mark.parametrize("pause_family", ["resolve", "history"])
def test_cli_my_chats_search_stays_on_the_primary_account(
    tmp_path,
    telethon_cli_spy,
    capsys,
    pause_family,
):
    """#2071 at the CLI: a lookup pause leaves the primary searchable. A pause
    that is this search's own comes back as the envelope's ``error`` and
    ``flood_wait`` with exit 1, never as another account's hits."""
    db_path = str(tmp_path / "cli.db")
    primary_client = _own_dialogs_client("from the primary")
    other_client = _own_dialogs_client("from the other account", chat_id=200456)
    telethon_cli_spy.bind(PRIMARY_PHONE, primary_client)
    telethon_cli_spy.bind(OTHER_PHONE, other_client)
    asyncio.run(
        _seed_cli_db(
            db_path,
            Account(phone=PRIMARY_PHONE, session_string="session-1", is_primary=True),
            Account(phone=OTHER_PHONE, session_string="session-2"),
            family_floods=[(PRIMARY_PHONE, pause_family, 300)],
        )
    )
    config = _cli_config(tmp_path)

    code, out, err = _run_search_cli(db_path, config, capsys, query="query", mode="my_chats")

    assert other_client.iter_messages.call_count == 0
    envelope = json.loads(out)
    if pause_family == "resolve":
        assert code == 0 and err == ""
        assert envelope["error"] is None
        assert [hit["text"] for hit in envelope["messages"]] == ["from the primary"]
    else:
        assert code == 1
        assert envelope["messages"] == [] and "history" in envelope["error"]
        assert 0 < envelope["flood_wait"] <= 300
        assert primary_client.iter_messages.call_count == 0


# ---------------------------------------------------------------------------
# A refused preflight is not an empty answer (#2240)
#
# Through ``main()``: the exit code a process gets, and the streams it reads.
# ---------------------------------------------------------------------------

CHANNEL_SEARCH = ("no matches", "--mode", "channel", "--channel-id", "123", "--format", "json")


def _run_search_command(db_path: str, config: AppConfig, *argv: str) -> int:
    """``tg-agent search …`` the way a process runs it: the exit code ``main()`` answers with."""
    with _cli_db(db_path, config), patch("sys.argv", ["tg-agent", "search", *argv]):
        try:
            main()
        except SystemExit as exc:
            return int(exc.code or 0)
    return 0


def _authorized_store(db_path: str, telethon_cli_spy) -> FakeCliTelethonClient:
    """One configured account whose transport answers a read with nothing — that client."""
    client = FakeCliTelethonClient(dialogs=[])
    telethon_cli_spy.bind(PRIMARY_PHONE, client)
    asyncio.run(
        _seed_cli_db(
            db_path,
            Account(phone=PRIMARY_PHONE, session_string="session-1", is_primary=True),
        )
    )
    return client


def test_cli_channel_search_with_no_matches_is_an_empty_answer(tmp_path, telethon_cli_spy, capsys):
    """The control: the search ran on an authorized account and nothing matched — exit 0 and its envelope."""
    db_path = str(tmp_path / "cli.db")
    client = _authorized_store(db_path, telethon_cli_spy)

    code = _run_search_command(db_path, _cli_config(tmp_path), *CHANNEL_SEARCH)

    captured = capsys.readouterr()
    assert code == 0
    assert captured.err == ""
    envelope = json.loads(captured.out)
    assert envelope["total"] == 0
    assert envelope["messages"] == []
    assert envelope["error"] is None
    assert client.iter_messages.call_count == 1  # asked, and answered with nothing


def _seed_cli_channel(db_path: str, channel: Channel) -> int:
    """A stored channel row in the disposable CLI store; the row's pk."""
    db = Database(db_path, session_encryption_secret=_CLI_SECRET)

    async def _seed() -> int:
        await db.initialize()
        try:
            return await db.add_channel(channel)
        finally:
            await db.close()

    return asyncio.run(_seed())


def test_cli_channel_search_with_a_channel_pk_reads_that_channel(tmp_path, telethon_cli_spy, capsys):
    """#2359: ``--channel-id`` given the local pk of a stored channel row is that
    channel — the search reads the row's peer, the one ``messages read <pk> --live``
    addresses (#2249) — never a bare user id built from the pk. The old answer was
    «Не удалось найти канал <pk> (нет username для fallback)» with exit 1."""
    from telethon.tl.types import PeerChannel

    db_path = str(tmp_path / "cli.db")
    client = _authorized_store(db_path, telethon_cli_spy)
    pk = _seed_cli_channel(db_path, Channel(channel_id=1900000107, title="PkCh"))

    code, out, err = _run_search_cli(
        db_path, _cli_config(tmp_path), capsys, query="no matches", mode="channel", channel_id=pk
    )

    assert code == 0 and err == ""
    envelope = json.loads(out)
    assert envelope["error"] is None
    assert envelope["total"] == 0
    assert client.get_entity.call_args.args[0] == PeerChannel(1900000107)
    assert client.iter_messages.call_count == 1


def test_cli_search_refuses_a_date_window_before_any_account_is_asked(tmp_path, telethon_cli_spy, capsys):
    """A window on a mode that has none is refused before a pool is built: no client, no request."""
    db_path = str(tmp_path / "cli.db")
    _authorized_store(db_path, telethon_cli_spy)

    code = _run_search_command(db_path, _cli_config(tmp_path), *CHANNEL_SEARCH, "--date-from", "2026-12-01")

    captured = capsys.readouterr()
    assert code == 1
    assert captured.out == ""
    assert "--date-from/--date-to are only supported with modes:" in captured.err
    assert "(got 'channel')." in captured.err
    assert telethon_cli_spy.created == []


@pytest.mark.parametrize("mode", ["channel", "my_chats", "telegram"])
def test_cli_search_without_an_account_exits_nonzero(mode, tmp_path, telethon_cli_spy, capsys):
    """A live mode with no configured account is a failure — never a silent success."""
    db_path = str(tmp_path / "cli.db")
    asyncio.run(_seed_cli_db(db_path))

    code = _run_search_command(db_path, _cli_config(tmp_path), "no matches", "--mode", mode, "--format", "json")

    captured = capsys.readouterr()
    assert code == 1
    assert captured.out == ""
    assert "No connected accounts." in captured.err
    assert telethon_cli_spy.created == []


# ---------------------------------------------------------------------------
# The hits of a live search are a purgeable cache (#2333)
#
# The issue's own steps through ``main()``: a live `--mode channel` (or
# `my_chats`) search caches its hits, then `--purge-cache` removes them. Posts
# the worker collected are never a search cache.
# ---------------------------------------------------------------------------

_PURGE_PHONE = "+79000000001"
_PURGE_CHANNEL = 1900000107
_PURGE_WORD = "needle"


def _hit(msg_id: int, text: str = "a needle among the posts"):
    return _make_resolved_message(
        chat_id=_PURGE_CHANNEL,
        chat_title="Synthetic Channel",
        chat_username=None,
        msg_id=msg_id,
        text=text,
    )


def _collected(msg_id: int) -> Message:
    """A post as the worker stores it."""
    return Message(
        channel_id=_PURGE_CHANNEL,
        message_id=msg_id,
        text=f"collected post {msg_id} about {_PURGE_WORD}",
        date=datetime(2026, 10, 1, 12, tzinfo=timezone.utc),
    )


async def _seed_search_store(
    db_path: str,
    *,
    collected: list[Message] = (),
    tagged: str | None = None,
    tagged_messages: list[Message] = (),
) -> None:
    """A known channel with rows as the worker (no mark) or an earlier search (the query mark) left them."""
    db = Database(db_path, session_encryption_secret=_CLI_SECRET)
    await db.initialize()
    try:
        await db.add_channel(Channel(channel_id=_PURGE_CHANNEL, title="Synthetic Channel"))
        if collected:
            await db.repos.messages.insert_messages_batch(collected)
        if tagged_messages:
            await db.repos.messages.insert_messages_batch(tagged_messages, premium_search_query=tagged)
    finally:
        await db.close()


# ---------------------------------------------------------------------------
# A semantic search with no embeddings provider is a refusal (#2322)
#
# "No embeddings provider" is the state of every fresh project: the embedding
# client cannot be built, and that failure is local — no request leaves. The
# command says so and exits 1; it does not print a traceback (#2240's shape).
# ---------------------------------------------------------------------------

#: No key anywhere: the store has none, the config carries none, the provider
#: package reads none from the environment.
_PROVIDER_KEYS = ("OPENAI_API_KEY", "OPENAI_ADMIN_KEY", "LLM_API_KEY")


def _no_embeddings_provider(monkeypatch) -> None:
    for name in _PROVIDER_KEYS:
        monkeypatch.delenv(name, raising=False)


async def _embeddings_stored(db_path: str) -> int:
    """How many embeddings the disposable store holds."""
    db = Database(db_path, session_encryption_secret=_CLI_SECRET)
    await db.initialize()
    try:
        cur = await db.execute("SELECT COUNT(*) AS cnt FROM message_embeddings_json")
        row = await cur.fetchone()
        return int(row["cnt"]) if row else 0
    finally:
        await db.close()


async def _stored_marks(db_path: str) -> dict[int, str | None]:
    """``{message_id: search mark}`` of every stored row of the channel."""
    db = Database(db_path, session_encryption_secret=_CLI_SECRET)
    await db.initialize()
    try:
        rows = await db.execute_fetchall(
            "SELECT message_id, premium_search_query FROM messages WHERE channel_id = ?",
            (_PURGE_CHANNEL,),
        )
    finally:
        await db.close()
    return {row["message_id"]: row["premium_search_query"] for row in rows}


async def _pending_channel_ids(db_path: str) -> list[int]:
    """The ids in the approval queue (#1313)."""
    db = Database(db_path, session_encryption_secret=_CLI_SECRET)
    await db.initialize()
    try:
        pending = await db.repos.channels.list_pending_approval()
    finally:
        await db.close()
    return [channel.channel_id for channel in pending]


def _search_account(db_path: str, tmp_path, telethon_cli_spy, *messages) -> AppConfig:
    """One configured account whose every dialog read answers with *messages*; the store's CLI config."""
    asyncio.run(
        _seed_cli_db(
            db_path,
            Account(phone=_PURGE_PHONE, session_string="session-1", is_primary=True),
        )
    )
    telethon_cli_spy.bind(
        _PURGE_PHONE,
        FakeCliTelethonClient(
            dialogs=[],
            iter_messages_factory=lambda *args, **kwargs: AsyncIterMessages(list(messages)),
        ),
    )
    return _cli_config(tmp_path)


def _channel_search(db_path: str, config: AppConfig, capsys) -> list[int]:
    """The issue's first step; the message ids its envelope returned."""
    code = _run_search_command(
        db_path,
        config,
        _PURGE_WORD,
        "--mode",
        "channel",
        "--channel-id",
        str(_PURGE_CHANNEL),
        "--limit",
        "50",
        "--format",
        "json",
    )
    captured = capsys.readouterr()
    assert code == 0
    assert captured.err == ""
    return [hit["message_id"] for hit in json.loads(captured.out)["messages"]]


def _purge_cache(db_path: str, config: AppConfig, capsys) -> tuple[int, str, str]:
    """The issue's second step — ``tg-agent search <word> --purge-cache`` — as a process runs it."""
    code = _run_search_command(db_path, config, _PURGE_WORD, "--purge-cache", "--format", "json")
    captured = capsys.readouterr()
    return code, captured.out, captured.err


def test_cli_purge_cache_removes_the_hits_of_a_live_channel_search(tmp_path, telethon_cli_spy, capsys):
    """#2333: a `--mode channel` search marks its hits with the query, so `--purge-cache` finds them."""
    db_path = str(tmp_path / "cli.db")
    asyncio.run(_seed_search_store(db_path))
    config = _search_account(db_path, tmp_path, telethon_cli_spy, _hit(501))

    assert _channel_search(db_path, config, capsys) == [501]
    assert asyncio.run(_stored_marks(db_path)) == {501: _PURGE_WORD}

    code, out, err = _purge_cache(db_path, config, capsys)

    assert code == 0
    assert err == ""
    assert "Purged 1 cached message(s)" in out
    assert f"for '{_PURGE_WORD}'" in out
    assert asyncio.run(_stored_marks(db_path)) == {}


def test_cli_purge_cache_removes_the_hits_of_a_live_my_chats_search(tmp_path, telethon_cli_spy, capsys):
    """The comment's variant: the `--mode my_chats` search caches through the same helper."""
    db_path = str(tmp_path / "cli.db")
    config = _search_account(db_path, tmp_path, telethon_cli_spy, _hit(601), _hit(602))

    code = _run_search_command(db_path, config, _PURGE_WORD, "--mode", "my_chats", "--format", "json")

    assert code == 0
    assert len(json.loads(capsys.readouterr().out)["messages"]) == 2

    code, out, err = _purge_cache(db_path, config, capsys)

    assert code == 0
    assert err == ""
    assert "Purged 2 cached message(s)" in out
    assert asyncio.run(_stored_marks(db_path)) == {}
    # The chat the search discovered stays in the approval queue (#1313): the
    # purge is about cached messages — `channel reject` owns a pending row.
    assert asyncio.run(_pending_channel_ids(db_path)) == [_PURGE_CHANNEL]


def test_cli_purge_cache_keeps_a_collected_post_the_search_matched(tmp_path, telethon_cli_spy, capsys):
    """A post the worker collected before the search is user data: INSERT OR IGNORE never tags it."""
    db_path = str(tmp_path / "cli.db")
    asyncio.run(_seed_search_store(db_path, collected=[_collected(501)]))
    config = _search_account(db_path, tmp_path, telethon_cli_spy, _hit(501, "collected post 501"), _hit(502))

    assert _channel_search(db_path, config, capsys) == [501, 502]

    code, out, err = _purge_cache(db_path, config, capsys)

    assert code == 0
    assert "Purged 1 cached message(s)" in out
    assert asyncio.run(_stored_marks(db_path)) == {501: None}


def test_cli_purge_cache_keeps_a_hit_the_collection_refreshed(tmp_path, telethon_cli_spy, capsys):
    """A hit the worker's collection reads afterwards becomes user data: its mark is cleared."""
    db_path = str(tmp_path / "cli.db")
    asyncio.run(_seed_search_store(db_path))
    config = _search_account(db_path, tmp_path, telethon_cli_spy, _hit(501))

    assert _channel_search(db_path, config, capsys) == [501]
    asyncio.run(_seed_search_store(db_path, collected=[_collected(501)]))  # the worker's pass

    code, out, err = _purge_cache(db_path, config, capsys)

    assert code == 0
    assert "Purged 0 cached message(s)" in out
    assert asyncio.run(_stored_marks(db_path)) == {501: None}


def test_cli_live_search_keeps_the_mark_an_earlier_search_left(tmp_path, telethon_cli_spy, capsys):
    """The comment's second finding: a repeated live search must not clear the mark of a row."""
    db_path = str(tmp_path / "cli.db")
    asyncio.run(_seed_search_store(db_path, tagged=_PURGE_WORD, tagged_messages=[_collected(501)]))
    config = _search_account(db_path, tmp_path, telethon_cli_spy, _hit(501))

    assert _channel_search(db_path, config, capsys) == [501]

    code, out, err = _purge_cache(db_path, config, capsys)

    assert code == 0
    assert "Purged 1 cached message(s)" in out
    assert asyncio.run(_stored_marks(db_path)) == {}


async def _store_one_message(db_path: str) -> int:
    """One collected post — something for ``--index-now`` to embed. Its row id."""
    db = Database(db_path, session_encryption_secret=_CLI_SECRET)
    await db.initialize()
    try:
        await db.insert_messages_batch(
            [Message(channel_id=1001900182, message_id=1, text="collected post", date=datetime.now(timezone.utc))]
        )
        cur = await db.execute("SELECT id FROM messages")
        return int((await cur.fetchone())["id"])
    finally:
        await db.close()


async def _store_one_embedding(db_path: str) -> None:
    """One collected post with its indexed embedding — what a configured project has."""
    message_id = await _store_one_message(db_path)
    db = Database(db_path, session_encryption_secret=_CLI_SECRET)
    await db.initialize()
    try:
        await db.repos.messages.upsert_message_embedding_json([(message_id, [0.1, 0.2])])
    finally:
        await db.close()


#: The three ways the issue asks for an embedding with no provider to make one.
_NO_PROVIDER_ARGV = {
    "semantic": ("word", "--mode", "semantic", "--format", "json"),
    "hybrid": ("word", "--mode", "hybrid", "--format", "json"),
    "index-now": ("--index-now",),
}


@pytest.mark.parametrize("argv", list(_NO_PROVIDER_ARGV.values()), ids=list(_NO_PROVIDER_ARGV))
def test_cli_semantic_without_an_embeddings_provider_is_a_refusal(argv, tmp_path, monkeypatch, capsys):
    """semantic, hybrid and --index-now on a project with no provider: one line on stderr, exit 1,
    empty stdout, no traceback — and nothing indexed."""
    _no_embeddings_provider(monkeypatch)
    db_path = str(tmp_path / "cli.db")
    asyncio.run(_seed_cli_db(db_path))

    code = _run_search_command(db_path, _cli_config(tmp_path), *argv)

    captured = capsys.readouterr()
    assert code == 1
    assert captured.out == ""
    assert "Traceback" not in captured.err
    assert len(captured.err.strip().splitlines()) == 1
    assert "Semantic search is not configured" in captured.err
    assert "settings semantic" in captured.err
    assert asyncio.run(_embeddings_stored(db_path)) == 0


def test_cli_index_now_with_reset_keeps_the_index_without_a_provider(tmp_path, monkeypatch, capsys):
    """The refusal comes before --reset-index drops what the project already has."""
    _no_embeddings_provider(monkeypatch)
    db_path = str(tmp_path / "cli.db")
    asyncio.run(_seed_cli_db(db_path))
    asyncio.run(_store_one_embedding(db_path))

    code = _run_search_command(db_path, _cli_config(tmp_path), "--index-now", "--reset-index")

    captured = capsys.readouterr()
    assert code == 1
    assert captured.out == ""
    assert "Semantic search is not configured" in captured.err
    assert asyncio.run(_embeddings_stored(db_path)) == 1


class _RefusingEmbeddings:
    """A built client whose every request is refused — a key the provider rejects."""

    async def aembed_query(self, query: str) -> list[float]:
        raise RuntimeError("401 invalid api key")

    async def aembed_documents(self, texts: list[str]) -> list[list[float]]:
        raise RuntimeError("401 invalid api key")


@pytest.mark.parametrize("argv", list(_NO_PROVIDER_ARGV.values()), ids=list(_NO_PROVIDER_ARGV))
def test_cli_semantic_with_a_failing_provider_is_a_refusal(argv, tmp_path, monkeypatch, capsys):
    """The same path with a provider that is configured and fails the request: the provider's
    reason on stderr, exit 1, empty stdout — not the SDK's traceback."""
    db_path = str(tmp_path / "cli.db")
    asyncio.run(_seed_cli_db(db_path))
    asyncio.run(_store_one_message(db_path))  # --index-now embeds only what is pending
    monkeypatch.setattr(EmbeddingService, "_get_embeddings", AsyncMock(return_value=_RefusingEmbeddings()))

    code = _run_search_command(db_path, _cli_config(tmp_path), *argv)

    captured = capsys.readouterr()
    assert code == 1
    assert captured.out == ""
    assert "Traceback" not in captured.err
    assert len(captured.err.strip().splitlines()) == 1
    assert "invalid api key" in captured.err
    assert "not configured" not in captured.err
    assert asyncio.run(_embeddings_stored(db_path)) == 0


def test_cli_local_search_needs_no_embeddings_provider(tmp_path, monkeypatch, capsys):
    """The control: the keyword mode is untouched by the missing provider — exit 0 and its envelope."""
    _no_embeddings_provider(monkeypatch)
    db_path = str(tmp_path / "cli.db")
    asyncio.run(_seed_cli_db(db_path))

    code = _run_search_command(db_path, _cli_config(tmp_path), "word", "--mode", "local", "--format", "json")

    captured = capsys.readouterr()
    assert code == 0
    assert captured.err == ""
    assert json.loads(captured.out)["error"] is None


# ---------------------------------------------------------------------------
# ``--channel-id`` is never taken and dropped (#2374)
#
# The issue's own steps through ``main()``: two channels carry the word, and a
# search pinned to one of them answers with that channel's posts alone — in
# every mode that reads a channel. The modes and the side tasks that read none
# refuse the option before the store is opened.
# ---------------------------------------------------------------------------

_NEIGHBOUR_CHANNEL = 1900000108
#: The marked ``-100<bare>`` spelling of the pinned channel.
_MARKED_CHANNEL = -(_PURGE_CHANNEL + 1000000000000)


async def _seed_two_channels(db_path: str) -> None:
    """The issue's store: the pinned channel and a neighbour, two posts carrying the word each."""
    db = Database(db_path, session_encryption_secret=_CLI_SECRET)
    await db.initialize()
    try:
        for channel_id, title in ((_PURGE_CHANNEL, "Pinned Channel"), (_NEIGHBOUR_CHANNEL, "Neighbour Channel")):
            await db.add_channel(Channel(channel_id=channel_id, title=title))
            await db.repos.messages.insert_messages_batch([
                Message(
                    channel_id=channel_id,
                    message_id=msg_id,
                    text=f"{_PURGE_WORD} post {msg_id} of {title}",
                    date=datetime(2026, 10, 1, 12, tzinfo=timezone.utc),
                )
                for msg_id in (1, 2)
            ])
    finally:
        await db.close()


class _FixedEmbeddings:
    """A built client that answers every text with the same unit vector: the ranking is flat,
    so the channel filter alone decides which posts an answer carries."""

    async def aembed_query(self, query: str) -> list[float]:
        return [1.0, 0.0]

    async def aembed_documents(self, texts: list[str]) -> list[list[float]]:
        return [[1.0, 0.0] for _ in texts]


def _fixed_embeddings():
    return patch.object(EmbeddingService, "_get_embeddings", AsyncMock(return_value=_FixedEmbeddings()))


def _answered_channels(db_path: str, config: AppConfig, capsys, *argv: str) -> list[int]:
    """The channels one keyword search answers with, sorted — hit by hit."""
    code = _run_search_command(db_path, config, _PURGE_WORD, "--format", "json", *argv)
    captured = capsys.readouterr()
    assert code == 0, captured.err
    assert captured.err == ""
    return sorted(hit["channel_id"] for hit in json.loads(captured.out)["messages"])


@pytest.mark.parametrize("mode", ["local", "semantic", "hybrid"])
@pytest.mark.parametrize("channel_id", [_PURGE_CHANNEL, _MARKED_CHANNEL], ids=["bare", "marked"])
def test_cli_search_channel_id_keeps_the_answer_to_that_channel(mode, channel_id, tmp_path, capsys):
    """#2374: the default mode took ``--channel-id`` and answered with every channel's posts
    that carried the word — three of five hits were the neighbour's — and semantic and hybrid
    took the option the same way. Each answers with the pinned channel alone, in either
    spelling of its id; the same search without the option still spans both channels (the
    control), so the pinned answer is the filter's doing and not the store's."""
    db_path = str(tmp_path / "cli.db")
    asyncio.run(_seed_two_channels(db_path))
    config = _cli_config(tmp_path)

    with _fixed_embeddings():
        if mode != "local":
            code = _run_search_command(db_path, config, "--index-now")
            captured = capsys.readouterr()
            assert code == 0, captured.err
            assert "Indexed 4 messages" in captured.out

        pinned = _answered_channels(db_path, config, capsys, "--mode", mode, "--channel-id", str(channel_id))
        control = _answered_channels(db_path, config, capsys, "--mode", mode)

    assert pinned == [_PURGE_CHANNEL, _PURGE_CHANNEL]
    assert control == [_PURGE_CHANNEL, _PURGE_CHANNEL, _NEIGHBOUR_CHANNEL, _NEIGHBOUR_CHANNEL]


@pytest.mark.parametrize("mode", ["telegram", "my_chats"])
def test_cli_search_refuses_channel_id_on_a_mode_that_reads_none(mode, tmp_path, telethon_cli_spy, capsys):
    """``--mode telegram`` searches all of Telegram and ``my_chats`` the account's own dialogs —
    neither is scoped by a channel, and both took ``--channel-id`` and dropped it: the Premium
    search spent its daily quota on an answer of every channel's posts. Refused like a date
    window the mode has none (#2240): exit 1, the reason on stderr, nothing on stdout, and no
    client is built — no request leaves."""
    db_path = str(tmp_path / "cli.db")
    client = _authorized_store(db_path, telethon_cli_spy)

    code = _run_search_command(
        db_path,
        _cli_config(tmp_path),
        _PURGE_WORD,
        "--mode",
        mode,
        "--channel-id",
        str(_PURGE_CHANNEL),
        "--format",
        "json",
    )

    captured = capsys.readouterr()
    assert code == 1
    assert captured.out == ""
    assert "--channel-id is only supported with modes:" in captured.err
    assert f"(got '{mode}')." in captured.err
    assert telethon_cli_spy.created == []
    assert client.iter_messages.call_count == 0


@pytest.mark.parametrize(
    ("flag", "ran"),
    [("--purge-cache", "Purged 1 cached message(s)"), ("--index-now", "Indexed 2 messages")],
)
def test_cli_search_refuses_channel_id_on_a_side_task(flag, ran, tmp_path, capsys):
    """``--purge-cache`` and ``--index-now`` are no search: they take no channel. With
    ``--channel-id`` each ran over the whole store all the same. Refused before the store is
    opened — nothing purged, nothing indexed; without the option each runs and reports its
    effect (the control)."""
    db_path = str(tmp_path / "cli.db")
    asyncio.run(
        _seed_search_store(db_path, collected=[_collected(1)], tagged=_PURGE_WORD, tagged_messages=[_collected(2)])
    )
    query = (_PURGE_WORD,) if flag == "--purge-cache" else ()
    marks = asyncio.run(_stored_marks(db_path))

    with _fixed_embeddings():  # a provider stands, so --index-now has every reason to run
        code = _run_search_command(db_path, _cli_config(tmp_path), *query, flag, "--channel-id", str(_PURGE_CHANNEL))

        captured = capsys.readouterr()
        assert code == 1
        assert captured.out == ""
        assert f"--channel-id is not read with {flag}" in captured.err
        assert asyncio.run(_stored_marks(db_path)) == marks  # nothing purged
        assert asyncio.run(_embeddings_stored(db_path)) == 0  # nothing indexed

        # The control: without the option the task runs and reports its effect.
        code = _run_search_command(db_path, _cli_config(tmp_path), *query, flag)
        captured = capsys.readouterr()
        assert code == 0, captured.err
        assert ran in captured.out


@pytest.mark.anyio
async def test_search_in_channel_returns_results(db, real_pool_harness_factory):
    mock_msg = _make_resolved_message(chat_id=200456, chat_title="Target Channel")
    harness = real_pool_harness_factory()
    await _connect_search_account(
        harness,
        phone="+1234567890",
        session_string="session-1",
        client=FakeCliTelethonClient(
            dialogs=[],
            entity_resolver=lambda _peer: MagicMock(),
            iter_messages_factory=lambda *args, **kwargs: AsyncIterMessages([mock_msg]),
        ),
    )

    engine = SearchEngine(db, pool=harness.pool)
    result = await engine.search_in_channel(200456, "resolved", limit=10)

    assert result.total == 1
    assert result.messages[0].channel_id == 200456
    assert result.messages[0].channel_title == "Target Channel"


@pytest.mark.anyio
async def test_search_in_channel_all_channels(db, real_pool_harness_factory):
    mock_msg = _make_resolved_message(chat_id=300789, chat_title="All Chats Result")
    harness = real_pool_harness_factory()
    await _connect_search_account(
        harness,
        phone="+1234567890",
        session_string="session-1",
        client=FakeCliTelethonClient(
            dialogs=[],
            iter_messages_factory=lambda *args, **kwargs: AsyncIterMessages([mock_msg]),
        ),
    )

    engine = SearchEngine(db, pool=harness.pool)
    result = await engine.search_in_channel(None, "query", limit=10)

    assert result.total == 1
    assert result.error is None
    assert result.messages[0].channel_title == "All Chats Result"


@pytest.mark.anyio
async def test_search_in_channel_entity_not_found(db, real_pool_harness_factory):
    harness = real_pool_harness_factory()
    await _connect_search_account(
        harness,
        phone="+1234567890",
        session_string="session-1",
        client=FakeCliTelethonClient(
            dialogs=[],
            entity_resolver=lambda _peer: ValueError("entity not found"),
        ),
    )

    engine = SearchEngine(db, pool=harness.pool)
    result = await engine.search_in_channel(999999, "query")

    assert result.total == 0
    assert "Не удалось найти канал" in result.error


@pytest.mark.anyio
async def test_search_in_channel_username_fallback_rejects_owner_mismatch(
    db,
    real_pool_harness_factory,
):
    """#2248: the stored username moved to another channel — the search refuses
    instead of returning and caching that other channel's posts."""
    from telethon.tl.types import PeerChannel

    from tg_agent.models import Channel

    async def _seed():
        await db.add_channel(
            Channel(channel_id=9001, title="Audit News", username="audit_news")
        )

    await _seed()

    def _resolver(peer):
        # Cold cache miss on the numeric lookup; the vacated username now
        # belongs to channel 9002.
        if isinstance(peer, PeerChannel):
            raise ValueError("entity not found")
        if peer == "audit_news":
            return SimpleNamespace(id=9002, title="Hijacked Name", username="audit_news")
        raise ValueError(f"unexpected peer {peer!r}")

    client = FakeCliTelethonClient(
        dialogs=[],
        entity_resolver=_resolver,
        iter_messages_factory=lambda *args, **kwargs: AsyncIterMessages([]),
    )
    harness = real_pool_harness_factory()
    await _connect_search_account(
        harness,
        phone="+1234567890",
        session_string="session-1",
        client=client,
    )

    engine = SearchEngine(db, pool=harness.pool)
    result = await engine.search_in_channel(9001, "fixture", limit=1)

    assert result.total == 0
    assert result.error is not None
    assert "9001" in result.error
    assert "9002" in result.error
    client.iter_messages.assert_not_called()


@pytest.mark.anyio
async def test_search_in_channel_username_fallback_owner_match_searches(
    db,
    real_pool_harness_factory,
):
    """#2248 control: a fallback whose username still resolves to the requested
    channel searches and returns that channel's post."""
    from telethon.tl.types import PeerChannel

    from tg_agent.models import Channel

    async def _seed():
        await db.add_channel(
            Channel(channel_id=9001, title="Audit News", username="audit_news")
        )

    await _seed()

    def _resolver(peer):
        if isinstance(peer, PeerChannel):
            raise ValueError("entity not found")
        if peer == "audit_news":
            return SimpleNamespace(id=9001, title="Audit News", username="audit_news")
        raise ValueError(f"unexpected peer {peer!r}")

    mock_msg = _make_resolved_message(
        chat_id=9001, chat_title="Audit News", chat_username="audit_news", msg_id=701
    )
    client = FakeCliTelethonClient(
        dialogs=[],
        entity_resolver=_resolver,
        iter_messages_factory=lambda *args, **kwargs: AsyncIterMessages([mock_msg]),
    )
    harness = real_pool_harness_factory()
    await _connect_search_account(
        harness,
        phone="+1234567890",
        session_string="session-1",
        client=client,
    )

    engine = SearchEngine(db, pool=harness.pool)
    result = await engine.search_in_channel(9001, "fixture", limit=1)

    assert result.total == 1
    assert result.error is None
    assert result.messages[0].channel_id == 9001
    assert result.messages[0].message_id == 701


@pytest.mark.anyio
async def test_search_in_channel_runtime_error_returns_search_result(
    db,
    real_pool_harness_factory,
):
    async def _broken_iter(*args, **kwargs):
        raise RuntimeError("channel search failure")
        yield

    harness = real_pool_harness_factory()
    await _connect_search_account(
        harness,
        phone="+1234567890",
        session_string="session-1",
        client=FakeCliTelethonClient(
            dialogs=[],
            entity_resolver=lambda _peer: MagicMock(),
            iter_messages_factory=_broken_iter,
        ),
    )

    engine = SearchEngine(db, pool=harness.pool)
    result = await engine.search_in_channel(999999, "query")

    assert result.total == 0
    assert "channel search failure" in result.error


# ---------------------------------------------------------------------------
# A live search writes no channel row it should not (#2362)
# ---------------------------------------------------------------------------


def _make_private_chat_message(user_id=900000001, *, msg_id=7, text="bot only word"):
    """A hit of a private chat: ``msg.chat`` is a Telegram ``User`` (no ``title``)."""
    from telethon.tl.types import User

    chat = User(id=user_id, first_name="Bot", last_name=None, username=None, bot=True)
    msg = MagicMock()
    msg.id = msg_id
    msg.chat = chat
    msg.sender = chat
    msg.message = text
    msg.text = text
    msg.date = datetime.now(timezone.utc)
    msg.media = None
    msg.views = None
    msg.forwards = None
    msg.replies = None
    msg.reactions = None
    return msg


def _make_channel_chat_message(channel_id=1900000107, *, msg_id=9, text="channel only word", title="T"):
    """A hit of a broadcast channel: ``msg.chat`` carries the channel flags."""
    from telethon.tl.types import Channel

    chat = Channel(
        id=channel_id, title=title, photo=None, date=None, access_hash=0, broadcast=True
    )
    msg = MagicMock()
    msg.id = msg_id
    msg.chat = chat
    msg.sender = chat
    msg.message = text
    msg.text = text
    msg.date = datetime.now(timezone.utc)
    msg.media = None
    msg.views = 11
    msg.forwards = 1
    msg.replies = SimpleNamespace(replies=0)
    msg.reactions = None
    return msg


@pytest.mark.anyio
async def test_search_my_chats_hit_of_a_private_chat_stores_no_channel_row(
    db, real_pool_harness_factory
):
    """A private chat is not a channel: its hit is stored, no pending row is created.

    The search used to file the bot's user id as a ``channels`` row with
    ``channel_type`` NULL and ``approval_state='pending'`` — a row ``channel
    toggle`` then approved into a collectible channel (#2362).
    """
    harness = real_pool_harness_factory()
    msg = _make_private_chat_message()
    await _connect_search_account(
        harness,
        phone="+79000000001",
        session_string="session-1",
        client=FakeCliTelethonClient(
            dialogs=[],
            iter_messages_factory=lambda *args, **kwargs: AsyncIterMessages([msg]),
        ),
    )

    engine = SearchEngine(db, pool=harness.pool)
    result = await engine.search_my_chats("bot", limit=10)

    assert result.total == 1
    assert result.messages[0].channel_id == 900000001
    assert await db.repos.messages.get_messages_by_channel_message_ids([(900000001, 7)]) != []
    assert await db.repos.channels.get_channel_by_channel_id(900000001) is None
    assert await db.repos.channels.list_pending_approval() == []


@pytest.mark.anyio
async def test_search_in_channel_hit_keeps_the_stored_channel_type(db, real_pool_harness_factory):
    """A hit of a tracked channel does not erase its stored ``channel_type``.

    The search built the ``Channel`` from the hit with ``channel_type=None`` and
    the upsert wrote that NULL over the stored ``channel`` (#2362).
    """
    from tg_agent.models import Channel

    pk = await db.add_channel(
        Channel(
            channel_id=1900000107,
            title="Tracked",
            username="tracked_qa",
            channel_type="channel",
        )
    )
    harness = real_pool_harness_factory()
    msg = _make_channel_chat_message()
    await _connect_search_account(
        harness,
        phone="+79000000001",
        session_string="session-1",
        client=FakeCliTelethonClient(
            dialogs=[],
            entity_resolver=lambda _peer: MagicMock(),
            iter_messages_factory=lambda *args, **kwargs: AsyncIterMessages([msg]),
        ),
    )

    engine = SearchEngine(db, pool=harness.pool)
    result = await engine.search_in_channel(1900000107, "channel", limit=1)

    assert result.total == 1
    stored = await db.repos.channels.get_channel_by_pk(pk)
    assert stored is not None
    assert stored.channel_type == "channel"
    assert stored.approval_state == "approved"


@pytest.mark.anyio
async def test_search_hit_does_not_switch_a_parked_row_back_on(db, real_pool_harness_factory):
    """A row automation parked inactive (``active_origin='auto'``) stays inactive.

    Only a human decision survived the upsert's ``is_active`` clause; a row
    parked by automation was re-activated by the next search hit (#2362).
    """
    from tg_agent.models import Channel

    pk = await db.add_channel(
        Channel(
            channel_id=1900000107,
            title="Parked",
            username="parked_qa",
            channel_type="channel",
            is_active=False,
        )
    )
    harness = real_pool_harness_factory()
    msg = _make_channel_chat_message(title="Renamed")
    await _connect_search_account(
        harness,
        phone="+79000000001",
        session_string="session-1",
        client=FakeCliTelethonClient(
            dialogs=[],
            entity_resolver=lambda _peer: MagicMock(),
            iter_messages_factory=lambda *args, **kwargs: AsyncIterMessages([msg]),
        ),
    )

    engine = SearchEngine(db, pool=harness.pool)
    result = await engine.search_in_channel(1900000107, "channel", limit=1)

    assert result.total == 1
    stored = await db.repos.channels.get_channel_by_pk(pk)
    assert stored is not None
    assert stored.is_active is False
    assert stored.active_origin == "auto"
    assert stored.channel_type == "channel"


@pytest.mark.anyio
async def test_search_semantic_unavailable_returns_friendly_error(db):
    engine = SearchEngine(db)
    engine._search_bundle = SimpleNamespace(vec_available=False, numpy_available=False)
    result = await engine.search_semantic("paris")
    assert result.messages == []
    assert result.total == 0
    assert result.error and "Семантический поиск недоступен" in result.error


@pytest.mark.anyio
async def test_search_hybrid_unavailable_returns_friendly_error(db):
    engine = SearchEngine(db)
    engine._search_bundle = SimpleNamespace(vec_available=False, numpy_available=False)
    result = await engine.search_hybrid("paris")
    assert result.messages == []
    assert result.total == 0
    assert result.error and "Семантический поиск недоступен" in result.error


@pytest.mark.anyio
async def test_require_provider_with_both_backends_disabled_is_the_typed_refusal(db):
    """#2322 review: with neither backend available, `_get_embeddings` raised a
    bare RuntimeError — it escaped the CLI's refusal arm, which catches the
    typed errors alone, and the preflight answered with a traceback. The typed
    refusal is raised (and stays a RuntimeError, so the callers that catch one
    keep catching it)."""
    from tg_agent.services.embedding_service import EmbeddingsNotConfiguredError

    service = EmbeddingService(db)
    service._search = SimpleNamespace(vec_available=False, numpy_available=False)
    with pytest.raises(EmbeddingsNotConfiguredError) as excinfo:
        await service.require_provider()
    assert isinstance(excinfo.value, RuntimeError)
    assert "Semantic search is unavailable" in str(excinfo.value)


def test_cli_semantic_refusal_is_one_line_and_keeps_the_hint(tmp_path, telethon_cli_spy, capsys, monkeypatch):
    """#2322 review: the provider's words go into the refusal flattened and
    bounded — ``error_text`` kept internal newlines and truncated the whole
    message at 500 characters, which broke the one-line diagnostic and could
    cut the `settings semantic` guidance off its end."""
    from tg_agent.services.embedding_service import CONFIGURE_EMBEDDINGS_HINT

    def _boom(model_ref, **_kwargs):
        raise ValueError("provider exploded:\n" + "inner traceback line\n" * 40)

    monkeypatch.setattr("langchain.embeddings.init_embeddings", _boom)
    db_path = str(tmp_path / "cli.db")
    asyncio.run(_seed_cli_db(db_path))

    code = _run_search_command(db_path, _cli_config(tmp_path), "needle", "--mode", "semantic", "--format", "json")

    captured = capsys.readouterr()
    assert code == 1
    assert captured.out == ""
    err = captured.err
    assert "Traceback" not in err and "provider exploded" in err
    assert err.strip().count("\n") == 0  # one line, however multiline the details were
    assert CONFIGURE_EMBEDDINGS_HINT in err  # the guidance survives the bound


def _set_semantic_backend(engine, *, vec=False, numpy=False):
    # SearchBundle is a frozen dataclass — rebuild it with the desired availability flags
    # instead of mutating in place.
    engine._search_bundle = replace(engine._search_bundle, vec_available=vec, numpy_available=numpy)


@pytest.mark.anyio
async def test_has_semantic_index_false_when_backend_unavailable(db):
    # No semantic backend at all → never index-usable, even with embeddings present.
    await db.insert_messages_batch(
        [Message(channel_id=-100123, message_id=1, text="hi", date=datetime.now(timezone.utc))]
    )
    await db.repos.messages.upsert_message_embeddings([(1, [0.1, 0.2, 0.3])])
    engine = SearchEngine(db)
    _set_semantic_backend(engine, vec=False, numpy=False)
    assert await engine.has_semantic_index() is False


@pytest.mark.anyio
async def test_has_semantic_index_false_when_no_embeddings_indexed(db):
    # Backend importable (numpy) but nothing indexed → must report False so retrieval
    # falls back to local search and never embeds the query via an external provider.
    engine = SearchEngine(db)
    _set_semantic_backend(engine, numpy=True)
    assert await db.repos.messages.count_embeddings() == 0
    assert await engine.has_semantic_index() is False


@pytest.mark.anyio
async def test_has_semantic_index_true_after_embeddings_indexed(db):
    await db.insert_messages_batch(
        [Message(channel_id=-100123, message_id=1, text="hi", date=datetime.now(timezone.utc))]
    )
    await db.repos.messages.upsert_message_embeddings([(1, [0.1, 0.2, 0.3])])
    engine = SearchEngine(db)
    _set_semantic_backend(engine, numpy=True)
    assert await db.repos.messages.count_embeddings() == 1
    assert await engine.has_semantic_index() is True


# ── Embeddings API key at rest (issue #1597) ─────────────────────────────


@pytest.mark.anyio
async def test_runtime_config_decrypts_stored_api_key(db):
    """The embeddings key is stored enc:v2; the service must read it back as plaintext."""
    from tg_agent.security import SessionCipher
    from tg_agent.services.embedding_service import EMBEDDINGS_API_KEY_SETTING

    cipher = SessionCipher("test-session-encryption-key")
    await db.set_setting(EMBEDDINGS_API_KEY_SETTING, cipher.encrypt("sk-plain-123"))
    service = EmbeddingService(db)
    cfg = await service._runtime_config()
    assert cfg.api_key == "sk-plain-123"


@pytest.mark.anyio
async def test_runtime_config_encrypted_key_without_cipher_raises(tmp_path):
    """An encrypted stored key without SESSION_ENCRYPTION_KEY must fail loudly, not send ciphertext."""
    from tg_agent.database import Database
    from tg_agent.security import SessionCipher
    from tg_agent.services.embedding_service import EMBEDDINGS_API_KEY_SETTING

    raw_cipher = SessionCipher("test-session-encryption-key")
    database = Database(str(tmp_path / "nockey.db"), session_encryption_secret=None)
    await database.initialize()
    try:
        await database.set_setting(
            EMBEDDINGS_API_KEY_SETTING, raw_cipher.encrypt("sk-plain-123")
        )
        service = EmbeddingService(database)
        with pytest.raises(RuntimeError, match="SESSION_ENCRYPTION_KEY"):
            await service._runtime_config()
    finally:
        await database.close()


@pytest.mark.anyio
async def test_runtime_config_key_mismatch_is_the_same_configured_gap(tmp_path):
    """#2322 review: an embeddings key stored under a DIFFERENT configured key
    decrypts to a key_mismatch payload error — a ValueError, which the wrap
    must translate the same way as the missing-key RuntimeError, or the CLI
    answers a traceback."""
    from tg_agent.database import Database
    from tg_agent.security import SessionCipher
    from tg_agent.services.embedding_service import (
        EMBEDDINGS_API_KEY_SETTING,
        EmbeddingsNotConfiguredError,
    )

    writer = SessionCipher("test-session-encryption-key")
    database = Database(
        str(tmp_path / "mismatch.db"), session_encryption_secret="another-key-entirely"
    )
    try:
        await database.initialize()
        # The row was written under one key; the runtime runs with another.
        await database.set_setting(EMBEDDINGS_API_KEY_SETTING, writer.encrypt("sk-plain-123"))
        service = EmbeddingService(database)
        with pytest.raises(EmbeddingsNotConfiguredError, match="not configured"):
            await service._runtime_config()
    finally:
        await database.close()


@pytest.mark.anyio
async def test_runtime_config_plaintext_key_still_read(tmp_path):
    """Legacy plaintext keys keep working (decrypt passthrough)."""
    from tg_agent.database import Database
    from tg_agent.services.embedding_service import EMBEDDINGS_API_KEY_SETTING

    database = Database(str(tmp_path / "plain.db"), session_encryption_secret=None)
    await database.initialize()
    try:
        await database.set_setting(EMBEDDINGS_API_KEY_SETTING, "sk-legacy-plain")
        service = EmbeddingService(database)
        cfg = await service._runtime_config()
        assert cfg.api_key == "sk-legacy-plain"
    finally:
        await database.close()


# ---------------------------------------------------------------------------
# Date-window filter on the premium global search (#1750)
# ---------------------------------------------------------------------------


def _fake_post(msg_id: int, date, *, channel: bool = True):
    """A minimal Telethon-like channel post for _search_posts_global."""
    from types import SimpleNamespace

    from telethon.tl.types import PeerChannel

    return SimpleNamespace(
        id=msg_id,
        date=date,
        peer_id=PeerChannel(channel_id=100) if channel else None,
        message=f"post {msg_id}",
        from_id=None,
        views=10,
        forwards=1,
        replies=None,
        reactions=None,
        media=None,
    )


class _FakeSearchSession:
    """Serves queued batches from search_posts_batch, recording the raw calls."""

    def __init__(self, batches):
        from types import SimpleNamespace

        # SUBCLASS_OF_ID = crc32(b'InputPeer') — makes telethon's get_input_peer
        # accept the fake chat so pagination can build the offset peer.
        chat = SimpleNamespace(id=100, title="Test", username="testch", SUBCLASS_OF_ID=0xC91C90B6)
        self._batches = [SimpleNamespace(messages=b, chats=[chat], users=[], next_rate=i + 1)
                         for i, b in enumerate(batches[:-1])]
        self._batches.append(SimpleNamespace(messages=batches[-1], chats=[chat], users=[], next_rate=None))
        self.calls: list[dict] = []

    async def search_posts_batch(self, query, *, offset_rate, offset_peer, offset_id, limit):
        self.calls.append({"offset_rate": offset_rate, "offset_id": offset_id, "limit": limit})
        return self._batches.pop(0)


@pytest.mark.anyio
async def test_search_posts_global_window_filter_and_pagination():
    from datetime import datetime
    from datetime import timezone as tz

    from tg_agent.search.telegram_search import TelegramSearch

    def d(day, hour=0):
        return datetime(2026, 11, day, hour, tzinfo=tz.utc)

    # Batch sizes must match batch_limit (=limit - kept) so pagination continues.
    session = _FakeSearchSession([
        [_fake_post(1, d(1, 10), channel=False), _fake_post(2, d(1, 12))],  # both dropped
        [_fake_post(3, d(3, 9))],
    ])
    search = TelegramSearch(None, None)
    messages, _channels = await search._search_posts_global(
        session, "key", limit=2, min_date=d(2), max_date=d(6),
    )
    assert [m.message_id for m in messages] == [3]
    assert len(session.calls) == 2  # pagination continued after the fully-filtered batch


@pytest.mark.anyio
async def test_search_posts_global_short_page_with_next_rate_continues():
    """A short page carrying next_rate is not the end of the feed (#2245).

    The issue's shape: page 1 is short (1 post vs batch_limit=10), all of it
    outside the date window, next_rate is set — the loop must request the
    continuation where the matching posts live. limit is a maximum, so page
    fullness never signals exhaustion; only an unset next_rate does.
    """
    from datetime import datetime
    from datetime import timezone as tz

    from tg_agent.search.telegram_search import TelegramSearch

    def d(day, hour=0):
        return datetime(2026, 11, day, hour, tzinfo=tz.utc)

    session = _FakeSearchSession([
        [_fake_post(7, d(5))],  # short page, fully out of the window
        [_fake_post(73, d(10, 10)), _fake_post(72, d(10, 12))],
    ])
    search = TelegramSearch(None, None)
    messages, _ = await search._search_posts_global(
        session, "key", limit=10, min_date=d(10), max_date=d(11),
    )
    assert [m.message_id for m in messages] == [73, 72]
    assert len(session.calls) == 2


@pytest.mark.anyio
async def test_search_posts_global_without_window_keeps_everything():
    from datetime import datetime
    from datetime import timezone as tz

    from tg_agent.search.telegram_search import TelegramSearch

    d = lambda day: datetime(2026, 11, day, tzinfo=tz.utc)  # noqa: E731
    session = _FakeSearchSession([[_fake_post(1, d(1)), _fake_post(2, d(9))]])
    search = TelegramSearch(None, None)
    messages, _ = await search._search_posts_global(session, "key", limit=10)
    assert [m.message_id for m in messages] == [1, 2]


def test_live_date_bounds_semantics():
    from datetime import datetime
    from datetime import timezone as tz

    from tg_agent.search.engine import _live_date_bounds

    min_d, max_d = _live_date_bounds("2026-10-19", "2026-11-2")
    assert min_d == datetime(2026, 10, 19, tzinfo=tz.utc)
    # date-only "to" is inclusive of the whole day (mirrors DB-mode #1593 semantics)
    assert max_d == datetime(2026, 11, 3, tzinfo=tz.utc)

    iso_min, iso_max = _live_date_bounds("2026-10-20T13:00:00+03:00", "2026-10-21T00:00:00Z")
    assert iso_min == datetime(2026, 10, 20, 10, tzinfo=tz.utc)
    assert iso_max == datetime(2026, 10, 21, tzinfo=tz.utc)

    assert _live_date_bounds(None, None) == (None, None)
    with pytest.raises(ValueError):
        _live_date_bounds("not-a-date", None)


@pytest.mark.anyio
async def test_engine_search_telegram_routes_parsed_bounds(monkeypatch):
    from datetime import datetime
    from datetime import timezone as tz

    from tg_agent.search.engine import SearchEngine

    engine = object.__new__(SearchEngine)  # skip __init__: no DB/pool needed for routing
    captured: dict = {}

    async def fake_search(query, limit, min_date=None, max_date=None):
        captured.update(query=query, limit=limit, min_date=min_date, max_date=max_date)

    engine._telegram = SimpleNamespace(search_telegram=fake_search)  # routing target only
    await engine.search_telegram("key", limit=7, date_from="2026-10-19", date_to="2026-11-02")
    assert captured == {
        "query": "key",
        "limit": 7,
        "min_date": datetime(2026, 10, 19, tzinfo=tz.utc),
        "max_date": datetime(2026, 11, 3, tzinfo=tz.utc),
    }


@pytest.mark.aiosqlite_serial
@pytest.mark.parametrize("count, expected_more", [(0, False), (1, False), (2, True)])
@pytest.mark.parametrize("queries", [("needle",), ("needle", "another")])
def test_cli_channel_search_reports_full_pages(
    tmp_path, telethon_cli_spy, capsys, count, expected_more, queries
):
    """Real CLI/pool/persistence path exposes a lower bound for every query."""
    db_path = str(tmp_path / "cli.db")
    client = _authorized_store(db_path, telethon_cli_spy)
    messages = [_make_resolved_message(chat_id=123, msg_id=i + 1) for i in range(count)]
    client.iter_messages.side_effect = lambda *args, **kwargs: AsyncIterMessages(messages)
    code = _run_search_command(
        db_path, _cli_config(tmp_path), *queries, "--mode", "channel",
        "--channel-id", "123", "--limit", "2", "--format", "json",
    )
    captured = capsys.readouterr()
    assert code == 0, captured.err
    result = json.loads(captured.out)
    pages = [result] if len(queries) == 1 else result["queries"]
    assert len(pages) == len(queries)
    for page in pages:
        assert len(page["messages"]) == count
        assert page["total"] == count
        assert page["has_more"] is expected_more
