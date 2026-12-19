import asyncio
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from telethon.errors import FloodWaitError, UsernameInvalidError

from tests.helpers import AsyncIterEmpty, FakeCliTelethonClient, telethon_miss, vacant_username_miss
from tg_agent.models import Account, Channel
from tg_agent.telegram.backends import TelegramTransportSession
from tg_agent.telegram.client_pool import ClientPool


@pytest.fixture
def mock_db():
    db = MagicMock()
    db.get_accounts = AsyncMock(return_value=[])
    db.update_account_flood = AsyncMock()
    db.update_account_premium = AsyncMock()
    db.get_channel_by_channel_id = AsyncMock()
    db.repos.dialog_cache.list_dialogs = AsyncMock(return_value=[])
    db.repos.dialog_cache.replace_dialogs = AsyncMock()
    db.repos.dialog_cache.clear_dialogs = AsyncMock()
    db.repos.accounts.list_active_family_floods = AsyncMock(return_value={})
    db.repos.accounts.set_family_flood = AsyncMock()
    db.repos.accounts.clear_family_floods = AsyncMock()
    return db


@pytest.fixture
def mock_auth():
    auth = MagicMock()
    auth.api_id = 12345
    auth.api_hash = "hash"
    auth.proxy = None
    # The saved-session connect+authorize funnel of the telethon-cli backend (#2285).
    auth.connect_and_authorize_saved_session = AsyncMock(return_value=True)
    return auth


@pytest.mark.anyio
async def test_client_pool_initialize_success(mock_db, mock_auth, telethon_cli_spy):
    acc = Account(
        phone="+7999",
        session_string="sess",
        is_active=True,
        is_primary=True,
        is_premium=False,
    )
    mock_db.get_accounts.return_value = [acc]

    mock_client = AsyncMock()
    mock_client.is_user_authorized = AsyncMock(return_value=True)
    mock_client.get_me = AsyncMock(return_value=MagicMock(premium=True))
    telethon_cli_spy.default_client = mock_client

    pool = ClientPool(mock_auth, mock_db)
    await pool.initialize()

    assert "+7999" in pool.clients
    mock_db.update_account_premium.assert_called_once_with("+7999", True)


@pytest.mark.anyio
async def test_get_available_client_rotation(mock_db, mock_auth):
    acc1 = Account(phone="+7001", is_active=True, session_string="s1")
    acc2 = Account(phone="+7002", is_active=True, session_string="s2")
    mock_db.get_accounts.return_value = [acc1, acc2]

    pool = ClientPool(mock_auth, mock_db)
    pool.clients = {
        "+7001": TelegramTransportSession(MagicMock(), disconnect_on_close=False),
        "+7002": TelegramTransportSession(MagicMock(), disconnect_on_close=False),
    }

    # First client
    res1 = await pool.get_available_client()
    assert res1[1] == "+7001"
    assert "+7001" in pool._in_use

    # Second client
    res2 = await pool.get_available_client()
    assert res2[1] == "+7002"

    # Fallback when all in use
    res3 = await pool.get_available_client()
    assert res3 is not None  # Should return one of them even if in use


@pytest.mark.anyio
async def test_get_available_client_flood_waited(mock_db, mock_auth, telethon_cli_spy):
    future = datetime.now(timezone.utc) + timedelta(minutes=10)
    acc1 = Account(phone="+7001", is_active=True, session_string="s1", flood_wait_until=future)
    acc2 = Account(phone="+7002", is_active=True, session_string="s2")
    mock_db.get_accounts.return_value = [acc1, acc2]
    telethon_cli_spy.default_client = FakeCliTelethonClient()

    pool = ClientPool(mock_auth, mock_db)
    pool.clients = {"+7001": MagicMock(), "+7002": MagicMock()}

    res = await pool.get_available_client()
    assert res[1] == "+7002"


@pytest.mark.anyio
async def test_available_collection_client_count_counts_only_exclusive_usable_accounts(mock_db, mock_auth):
    future = datetime.now(timezone.utc) + timedelta(minutes=10)
    mock_db.get_accounts.return_value = [
        Account(phone="+7001", is_active=True, session_string="s1"),
        Account(phone="+7002", is_active=True, session_string="s2", flood_wait_until=future),
        Account(phone="+7003", is_active=True, session_string="s3"),
    ]

    pool = ClientPool(mock_auth, mock_db)
    pool.clients = {
        "+7001": MagicMock(),
        "+7002": MagicMock(),
        "+7003": MagicMock(),
    }
    pool._in_use.add("+7001")

    assert await pool.available_collection_client_count() == 1


@pytest.mark.anyio
async def test_get_premium_client_unavailable(mock_db, mock_auth):
    acc = Account(phone="+7001", is_active=True, is_premium=False, session_string="s1")
    mock_db.get_accounts.return_value = [acc]
    pool = ClientPool(mock_auth, mock_db)

    res = await pool.get_premium_client()
    assert res is None

    reason = await pool.get_premium_unavailability_reason()
    assert "Нет аккаунтов с Telegram Premium" in reason


@pytest.mark.anyio
async def test_get_premium_client_skips_premium_flood_waited(mock_db, mock_auth, telethon_cli_spy):
    acc1 = Account(phone="+7001", is_active=True, is_premium=True, session_string="s1")
    acc2 = Account(phone="+7002", is_active=True, is_premium=True, session_string="s2")
    mock_db.get_accounts.return_value = [acc1, acc2]
    telethon_cli_spy.default_client = FakeCliTelethonClient()

    pool = ClientPool(mock_auth, mock_db)
    pool.clients = {"+7001": MagicMock(), "+7002": MagicMock()}
    await pool.report_premium_flood("+7001", 120)

    res = await pool.get_premium_client()
    assert res is not None
    assert res[1] == "+7002"
    mock_db.update_account_flood.assert_not_called()


@pytest.mark.anyio
async def test_get_premium_unavailability_reason_reports_premium_flood(mock_db, mock_auth):
    acc = Account(phone="+7001", is_active=True, is_premium=True, session_string="s1")
    mock_db.get_accounts.return_value = [acc]

    pool = ClientPool(mock_auth, mock_db)
    pool.clients = {"+7001": MagicMock()}
    await pool.report_premium_flood("+7001", 120)

    reason = await pool.get_premium_unavailability_reason()
    assert "Flood Wait" in reason


@pytest.mark.anyio
async def test_get_stats_availability_all_flooded(mock_db, mock_auth):
    future = datetime.now(timezone.utc) + timedelta(seconds=100)
    acc = Account(phone="+7001", is_active=True, session_string="s1", flood_wait_until=future)
    mock_db.get_accounts.return_value = [acc]

    pool = ClientPool(mock_auth, mock_db)
    pool.clients = {"+7001": MagicMock()}

    stats = await pool.get_stats_availability()
    assert stats.state == "all_flooded"
    assert stats.retry_after_sec >= 99


@pytest.mark.anyio
async def test_get_premium_stats_availability_all_flooded(mock_db, mock_auth):
    premium = Account(phone="+7001", is_active=True, is_premium=True, session_string="s1")
    regular = Account(phone="+7002", is_active=True, is_premium=False, session_string="s2")
    mock_db.get_accounts.return_value = [premium, regular]

    pool = ClientPool(mock_auth, mock_db)
    pool.clients = {"+7001": MagicMock(), "+7002": MagicMock()}
    await pool.report_premium_flood("+7001", 25)

    stats = await pool.get_premium_stats_availability()
    assert stats.state == "all_flooded"
    assert stats.retry_after_sec >= 24


@pytest.mark.anyio
async def test_resolve_channel_flood_rotation(mock_db, mock_auth):
    acc1 = Account(phone="+7001", is_active=True, session_string="s1")
    acc2 = Account(phone="+7002", is_active=True, session_string="s2")
    mock_db.get_accounts.return_value = [acc1, acc2]

    c1 = AsyncMock()
    c1.get_entity.side_effect = FloodWaitError(10)
    c2 = AsyncMock()
    c2.get_entity.return_value = MagicMock(id=123, title="Title", broadcast=True)

    pool = ClientPool(mock_auth, mock_db)
    pool.clients = {"+7001": c1, "+7002": c2}

    # We mock get_available_client to force rotation
    with patch.object(pool, "get_available_client", side_effect=[(c1, "+7001"), (c2, "+7002")]):
        res = await pool.resolve_channel("@test")
        assert res["channel_id"] == 123
        # #1832: the resolve flood scopes to its family, the account stays writable.
        mock_db.repos.accounts.set_family_flood.assert_called_once()
        mock_db.update_account_flood.assert_not_called()


@pytest.mark.anyio
async def test_resolve_channel_errors(mock_db, mock_auth):
    acc = Account(phone="+7001", is_active=True, session_string="s1")
    mock_db.get_accounts.return_value = [acc]
    client = MagicMock()
    client.is_connected = MagicMock(return_value=True)
    client.get_entity = AsyncMock()
    pool = ClientPool(mock_auth, mock_db)
    pool.clients = {"+7001": TelegramTransportSession(client, disconnect_on_close=False)}

    # Timeout
    client.get_entity.side_effect = asyncio.TimeoutError()
    assert await pool.resolve_channel("@t") is None

    # Username errors
    client.get_entity.side_effect = UsernameInvalidError("inv")
    assert await pool.resolve_channel("@t") is None

    # No client
    mock_db.get_accounts.return_value = []
    with pytest.raises(RuntimeError, match="no_client"):
        await pool.resolve_channel("@t")


@pytest.mark.anyio
@pytest.mark.parametrize("method", ["resolve_channel", "resolve_any_entity"])
async def test_resolve_failure_without_a_message_names_the_class(method, mock_db, mock_auth, caplog):
    """``RuntimeError()`` prints as "": the warning still says what failed.

    "failed to resolve '@t': " with nothing after the colon was the whole reason —
    the defect #1994 fixed on the warm-up line; its review named these two sites.
    """
    acc = Account(phone="+7001", is_active=True, session_string="s1")
    mock_db.get_accounts.return_value = [acc]
    client = MagicMock()
    client.is_connected = MagicMock(return_value=True)
    client.get_entity = AsyncMock(side_effect=RuntimeError())
    pool = ClientPool(mock_auth, mock_db)
    pool.clients = {"+7001": TelegramTransportSession(client, disconnect_on_close=False)}

    with caplog.at_level("WARNING", logger="tg_agent.telegram.pool_dialogs"):
        assert await getattr(pool, method)("@t") is None

    assert [r.getMessage() for r in caplog.records if "failed to resolve" in r.getMessage()] == [
        f"{method}: failed to resolve '@t': RuntimeError"
    ]


@pytest.mark.anyio
async def test_get_forum_topics_failure_without_a_message_names_the_class(mock_db, mock_auth, caplog):
    """A live topics read that fails with a message-less exception raises a reason
    that names the class — not "…for channel 1: " (same defect as #1994)."""
    from telethon.tl.functions.messages import GetForumTopicsRequest

    from tg_agent.telegram.pool_dialogs import ForumTopicsError

    acc = Account(phone="+7001", is_active=True, session_string="s1")
    mock_db.get_accounts.return_value = [acc]
    client = AsyncMock()
    client.is_connected = MagicMock(return_value=True)
    client.get_entity = AsyncMock(return_value=MagicMock(id=1))

    def _answer(request):
        if isinstance(request, GetForumTopicsRequest):
            raise RuntimeError()
        return MagicMock(id=1)

    client.side_effect = _answer
    pool = ClientPool(mock_auth, mock_db)
    pool.clients = {"+7001": TelegramTransportSession(client, disconnect_on_close=False)}

    with caplog.at_level("WARNING", logger="tg_agent.telegram.pool_dialogs"):
        with pytest.raises(ForumTopicsError, match=r"read failed for channel 1: RuntimeError$"):
            await pool.get_forum_topics(1)

    assert "get_forum_topics failed for channel 1: RuntimeError" in caplog.text


@pytest.mark.anyio
async def test_fetch_channel_meta_failure_without_a_message_names_the_class(mock_db, mock_auth, caplog):
    """A meta fetch that fails with a message-less exception still names the class
    in the warning — not "…channel_id 1: " (same defect as #1994, review follow-up)."""
    acc = Account(phone="+7001", is_active=True, session_string="s1")
    mock_db.get_accounts.return_value = [acc]
    mock_db.repos.channels.get_preferred_phone = AsyncMock(return_value=None)
    client = MagicMock()
    client.is_connected = MagicMock(return_value=True)
    client.get_entity = AsyncMock(side_effect=RuntimeError())
    pool = ClientPool(mock_auth, mock_db)
    pool.clients = {"+7001": TelegramTransportSession(client, disconnect_on_close=False)}

    with caplog.at_level("WARNING", logger="tg_agent.telegram.pool_dialogs"):
        assert await pool.fetch_channel_meta(1, "channel") is None

    # records, not caplog.text: the CLI entry point wraps the root handlers, pytest's capture
    # handler included, in RedactingFormatter (#1998 restores them after each test)
    assert [r.getMessage() for r in caplog.records if "failed to fetch full meta" in r.getMessage()] == [
        "fetch_channel_meta: failed to fetch full meta for channel_id 1: RuntimeError"
    ]


@pytest.mark.anyio
async def test_sweep_state_read_failure_without_a_message_names_the_class(mock_db, mock_auth, caplog):
    """A sweep-state read that fails with a message-less exception still names the
    class in the warning — not "…for +7001: " (same defect as #1994, review follow-up)."""
    mock_db.repos.dialog_cache.get_cached_at = AsyncMock(side_effect=RuntimeError())
    pool = ClientPool(mock_auth, mock_db)

    with caplog.at_level("WARNING", logger="tg_agent.telegram.pool_dialogs"):
        assert await pool._sweep_already_completed("+7001") is False

    # records, not caplog.text: the CLI entry point wraps the root handlers, pytest's capture
    # handler included, in RedactingFormatter (#1998 restores them after each test)
    assert [r.getMessage() for r in caplog.records if "cannot read sweep state" in r.getMessage()] == [
        "warm_all_dialogs: cannot read sweep state for +7001: RuntimeError"
    ]


@pytest.mark.anyio
async def test_get_users_info_with_avatar(mock_db, mock_auth):
    acc = Account(phone="+7001", is_active=True, is_primary=True, session_string="s1")
    mock_db.get_accounts.return_value = [acc]
    client = MagicMock()
    client.is_connected = MagicMock(return_value=True)
    client.get_me = AsyncMock(return_value=MagicMock(first_name="F", last_name="L", username="u"))
    client.download_profile_photo = AsyncMock(return_value=True)

    pool = ClientPool(mock_auth, mock_db)
    pool.clients = {"+7001": TelegramTransportSession(client, disconnect_on_close=False)}

    with patch("io.BytesIO", return_value=MagicMock(read=lambda: b"imgdata")):
        info = await pool.get_users_info()
        assert len(info) == 1
        assert info[0].phone == "+7001"
        assert "data:image/jpeg;base64" in info[0].avatar_base64


@pytest.mark.anyio
async def test_get_users_info_avatar_flood_does_not_mark_generic_account(mock_db, mock_auth):
    acc = Account(phone="+7001", is_active=True, is_primary=True, session_string="s1")
    mock_db.get_accounts.return_value = [acc]
    client = MagicMock()
    client.is_connected = MagicMock(return_value=True)
    client.get_me = AsyncMock(return_value=MagicMock(first_name="F", last_name="L", username="u"))
    flood = FloodWaitError(request=None, capture=0)
    flood.seconds = 33
    client.download_profile_photo = AsyncMock(side_effect=flood)

    pool = ClientPool(mock_auth, mock_db)
    pool.clients = {"+7001": TelegramTransportSession(client, disconnect_on_close=False)}

    info = await pool.get_users_info()

    assert len(info) == 1
    assert info[0].phone == "+7001"
    assert info[0].avatar_base64 is None
    mock_db.update_account_flood.assert_called_once()


@pytest.mark.anyio
async def test_leave_channels_flood(mock_db, mock_auth):
    """Transient FloodWait(5s) during leave is retried in place (#1176): the dialog
    succeeds on the 2nd attempt and the remaining dialog is still processed (no break).
    """
    acc = Account(phone="+7001", is_active=True, session_string="s1")
    mock_db.get_accounts.return_value = [acc]
    client = MagicMock()
    client.is_connected = MagicMock(return_value=True)
    client.get_input_entity = AsyncMock(return_value=MagicMock())
    # A channel leave resolves the full entity and reads ``creator`` off it (#2341):
    # this account is a plain member of both dialogs.
    client.get_entity = AsyncMock(return_value=SimpleNamespace(creator=False))
    delete_calls = {"n": 0}

    async def _delete_dialog(entity):
        delete_calls["n"] += 1
        if delete_calls["n"] == 1:
            err = FloodWaitError(request=None, capture=0)
            err.seconds = 5
            raise err

    client.delete_dialog = _delete_dialog

    pool = ClientPool(mock_auth, mock_db)
    pool.clients = {"+7001": TelegramTransportSession(client, disconnect_on_close=False)}

    with (
        patch("telethon_floodgate.flood_wait.asyncio.sleep", AsyncMock()),
        patch("tg_agent.telegram.pool_dialogs.asyncio.sleep", AsyncMock()),
    ):
        res = await pool.leave_channels("+7001", [(123, "channel"), (456, "channel")])
    assert res[123] is True
    assert res[456] is True
    mock_db.update_account_flood.assert_called_once()


@pytest.mark.anyio
async def test_get_forum_topics_cache_hit_and_miss(mock_db, mock_auth):
    acc = Account(phone="+7001", is_active=True, session_string="s1")
    mock_db.get_accounts.return_value = [acc]
    client = AsyncMock()
    client.is_connected = MagicMock(return_value=True)
    client.get_entity = AsyncMock()
    client.return_value = MagicMock(topics=[MagicMock(id=10, title="T1")])
    # A miss on the id sends the resolver through one sweep of the list first:
    # an empty stream lets that finish without a page.
    client.iter_dialogs = MagicMock(return_value=AsyncIterEmpty())
    pool = ClientPool(mock_auth, mock_db)
    pool.clients = {"+7001": TelegramTransportSession(client, disconnect_on_close=False)}

    # Cache hit
    client.get_entity.return_value = MagicMock(id=1)
    topics = await pool.get_forum_topics(1)
    assert topics[0]["title"] == "T1"

    # Cache miss (ValueError), one empty sweep, then the retry by id succeeds
    client.get_entity.side_effect = [ValueError(), MagicMock(id=1)]
    mock_db.get_channel_by_channel_id.return_value = Channel(channel_id=1, username="u1")
    topics = await pool.get_forum_topics(1)
    assert len(topics) == 1


@pytest.mark.anyio
async def test_get_dialogs_timeout(mock_db, mock_auth):
    acc = Account(phone="+7001", is_active=True, session_string="s1")
    mock_db.get_accounts.return_value = [acc]
    client = MagicMock()
    client.is_connected = MagicMock(return_value=True)

    async def slow_iter():
        await asyncio.sleep(0.1)
        yield MagicMock()

    client.iter_dialogs = slow_iter
    pool = ClientPool(mock_auth, mock_db)
    pool.clients = {"+7001": TelegramTransportSession(client, disconnect_on_close=False)}

    with patch("asyncio.wait_for", side_effect=asyncio.TimeoutError):
        res = await pool.get_dialogs()
        assert res == []


@pytest.mark.anyio
async def test_get_dialogs_for_phone_sets_is_own(mock_db, mock_auth):
    acc = Account(phone="+7001", is_active=True, session_string="s1")
    mock_db.get_accounts.return_value = [acc]

    own_entity = MagicMock(
        id=101,
        username="ownchan",
        creator=True,
        megagroup=False,
        broadcast=True,
        gigagroup=False,
        forum=False,
        monoforum=False,
        scam=False,
        fake=False,
        restricted=False,
    )
    other_entity = MagicMock(
        id=202,
        username="otherchan",
        creator=False,
        megagroup=False,
        broadcast=True,
        gigagroup=False,
        forum=False,
        monoforum=False,
        scam=False,
        fake=False,
        restricted=False,
    )

    own_dialog = MagicMock(
        entity=own_entity,
        title="Own",
        is_channel=True,
        is_group=False,
    )
    other_dialog = MagicMock(
        entity=other_entity,
        title="Other",
        is_channel=True,
        is_group=False,
    )

    async def iter_dialogs():
        yield own_dialog
        yield other_dialog

    client = MagicMock()
    client.iter_dialogs.return_value = iter_dialogs()

    pool = ClientPool(mock_auth, mock_db)
    pool.clients = {"+7001": TelegramTransportSession(client, disconnect_on_close=False)}

    dialogs = await pool.get_dialogs_for_phone("+7001")

    assert dialogs[0]["is_own"] is True
    assert dialogs[1]["is_own"] is False


def _make_group_entity(channel_id: int, title: str):
    return MagicMock(
        id=channel_id,
        title=title,
        username=None,
        creator=True,
        megagroup=True,
        broadcast=False,
        gigagroup=False,
        forum=False,
        monoforum=False,
        scam=False,
        fake=False,
        restricted=False,
    )


@pytest.mark.anyio
async def test_resolve_any_entity_warms_cache_on_cold_lookup(mock_db, mock_auth):
    """A freshly created group (cold entity cache) resolves after warming dialogs."""
    entity = _make_group_entity(777, "sbx-tmp-group")

    session = MagicMock()
    # First resolve raises (cache miss), warm succeeds, second resolve returns entity.
    session.resolve_entity = AsyncMock(side_effect=[ValueError("no entity"), entity])
    session.warm_dialog_cache = AsyncMock(return_value=None)

    pool = ClientPool(mock_auth, mock_db)
    pool.get_client_by_phone = AsyncMock(return_value=(session, "+7001"))
    pool.release_client = AsyncMock()
    pool.mark_dialogs_fetched = MagicMock()

    with patch(
        "tg_agent.telegram.pool_dialogs.adapt_transport_session",
        side_effect=lambda candidate, **_kwargs: candidate,
    ):
        result = await pool.resolve_any_entity("-100777", phone="+7001")

    assert result is not None
    assert result["channel_id"] == 777
    assert result["title"] == "sbx-tmp-group"
    assert session.resolve_entity.await_count == 2
    session.warm_dialog_cache.assert_awaited_once()
    pool.mark_dialogs_fetched.assert_called_once_with("+7001")


@pytest.mark.anyio
@pytest.mark.parametrize(
    "warm_failure",
    [
        ConnectionError("offline GetDialogs request timed out"),
        asyncio.TimeoutError(),
    ],
    ids=["connection-error", "timeout"],
)
async def test_resolve_any_entity_warm_failure_is_not_a_miss(mock_db, mock_auth, warm_failure):
    """#2236: a warm-up that could not finish is not a definitive miss — the
    transport failure leaves as itself, so the CLI surfaces it; a retry after
    recovery resolves the same id."""
    session = MagicMock()
    session.resolve_entity = AsyncMock(side_effect=ValueError("no entity"))
    session.warm_dialog_cache = AsyncMock(side_effect=warm_failure)

    pool = ClientPool(mock_auth, mock_db)
    pool.get_client_by_phone = AsyncMock(return_value=(session, "+7001"))
    pool.release_client = AsyncMock()

    with patch(
        "tg_agent.telegram.pool_dialogs.adapt_transport_session",
        side_effect=lambda candidate, **_kwargs: candidate,
    ):
        with pytest.raises(type(warm_failure)):
            await pool.resolve_any_entity("-100456", phone="+7001")


@pytest.mark.anyio
async def test_resolve_any_entity_completed_warm_miss_stays_none(mock_db, mock_auth):
    """#2236 control: a warm that completed and still finds nothing is the
    definitive miss — `None`, and the CLI keeps its not-found message."""
    session = MagicMock()
    session.resolve_entity = AsyncMock(side_effect=ValueError("Cannot find any entity"))
    session.warm_dialog_cache = AsyncMock(return_value=None)

    pool = ClientPool(mock_auth, mock_db)
    pool.get_client_by_phone = AsyncMock(return_value=(session, "+7001"))
    pool.release_client = AsyncMock()
    pool.mark_dialogs_fetched = MagicMock()

    with patch(
        "tg_agent.telegram.pool_dialogs.adapt_transport_session",
        side_effect=lambda candidate, **_kwargs: candidate,
    ):
        assert await pool.resolve_any_entity("-100999", phone="+7001") is None


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("identifier", "miss"),
    [
        ("@nobody_2317", vacant_username_miss("nobody_2317")),
        ("https://t.me/nobody_2317", vacant_username_miss("nobody_2317")),
        ("zzz$$$", telethon_miss('Cannot find any entity corresponding to "zzz$$$"')),
        (
            "9000000123",
            telethon_miss(
                "Could not find the input entity for PeerUser(user_id=9000000123). Please read "
                "https://docs.telethon.dev/en/stable/concepts/entities.html to find out more details."
            ),
        ),
    ],
    ids=["vacant-name", "vacant-t-me-link", "unparseable-name", "numeric-id-after-the-warm"],
)
async def test_resolve_any_entity_a_telethon_miss_is_one_line_not_a_traceback(
    mock_db, mock_auth, caplog, identifier, miss
):
    """#2317: an ordinary miss — the vacant name Telethon reports as a ValueError
    chained from UsernameNotOccupiedError (the typed arm never sees it), a name it
    cannot parse, a numeric peer still unknown after the warm — is `None` and one
    WARNING line. It used to fall through to the generic arm, whose traceback made a
    miss read like a crash."""
    session = MagicMock()
    session.resolve_entity = AsyncMock(side_effect=miss)
    session.warm_dialog_cache = AsyncMock(return_value=None)

    pool = ClientPool(mock_auth, mock_db)
    pool.get_client_by_phone = AsyncMock(return_value=(session, "+79000000001"))
    pool.release_client = AsyncMock()

    with (
        patch(
            "tg_agent.telegram.pool_dialogs.adapt_transport_session",
            side_effect=lambda candidate, **_kwargs: candidate,
        ),
        caplog.at_level("WARNING", logger="tg_agent.telegram.pool_dialogs"),
    ):
        assert await pool.resolve_any_entity(identifier, phone="+79000000001") is None

    lines = [r.getMessage() for r in caplog.records if r.name == "tg_agent.telegram.pool_dialogs"]
    assert "Traceback" not in caplog.text
    assert lines == [f"resolve_any_entity: could not resolve '{identifier}': {miss}"]


@pytest.mark.anyio
async def test_resolve_any_entity_no_warm_on_direct_hit(mock_db, mock_auth):
    """When the entity resolves immediately, the cache is not warmed (regression)."""
    entity = _make_group_entity(888, "already-cached")

    session = MagicMock()
    session.resolve_entity = AsyncMock(return_value=entity)
    session.warm_dialog_cache = AsyncMock(return_value=None)

    pool = ClientPool(mock_auth, mock_db)
    pool.get_client_by_phone = AsyncMock(return_value=(session, "+7001"))
    pool.release_client = AsyncMock()
    pool.mark_dialogs_fetched = MagicMock()

    with patch(
        "tg_agent.telegram.pool_dialogs.adapt_transport_session",
        side_effect=lambda candidate, **_kwargs: candidate,
    ):
        result = await pool.resolve_any_entity("-100888", phone="+7001")

    assert result is not None
    assert result["channel_id"] == 888
    assert session.resolve_entity.await_count == 1
    session.warm_dialog_cache.assert_not_awaited()
    pool.mark_dialogs_fetched.assert_not_called()


@pytest.mark.anyio
async def test_resolve_entity_with_warm_retries_after_warm(mock_db, mock_auth):
    """Centralized resolver: cache miss -> warm -> retry returns the entity."""
    entity = _make_group_entity(555, "fresh")
    session = MagicMock()
    session.resolve_entity = AsyncMock(side_effect=[ValueError("cold"), entity])
    session.warm_dialog_cache = AsyncMock(return_value=None)

    pool = ClientPool(mock_auth, mock_db)
    pool.mark_dialogs_fetched = MagicMock()

    with patch(
        "tg_agent.telegram.pool_dialogs.adapt_transport_session",
        side_effect=lambda candidate, **_kwargs: candidate,
    ):
        result = await pool.resolve_entity_with_warm(session, "+7001", object())

    assert result is entity
    assert session.resolve_entity.await_count == 2
    session.warm_dialog_cache.assert_awaited_once()
    pool.mark_dialogs_fetched.assert_called_once_with("+7001")


@pytest.mark.anyio
async def test_resolve_entity_with_warm_uses_input_entity_resolver(mock_db, mock_auth):
    """use_input_entity=True routes through resolve_input_entity (for dialog peers)."""
    input_peer = MagicMock()
    session = MagicMock()
    session.resolve_input_entity = AsyncMock(return_value=input_peer)
    session.resolve_entity = AsyncMock()
    session.warm_dialog_cache = AsyncMock(return_value=None)

    pool = ClientPool(mock_auth, mock_db)
    pool.mark_dialogs_fetched = MagicMock()

    with patch(
        "tg_agent.telegram.pool_dialogs.adapt_transport_session",
        side_effect=lambda candidate, **_kwargs: candidate,
    ):
        result = await pool.resolve_entity_with_warm(
            session, "+7001", object(), use_input_entity=True
        )

    assert result is input_peer
    session.resolve_input_entity.assert_awaited_once()
    session.resolve_entity.assert_not_awaited()
    session.warm_dialog_cache.assert_not_awaited()


@pytest.mark.anyio
async def test_guarded_numeric_miss_resolves_via_bounded_probe(mock_db, mock_auth):
    """#1772: a peer joined after the last warm resolves through one bounded
    server-side fetch — no GetDialogs sweep, no TTL wait."""
    from telethon.tl.types import PeerChannel

    entity = _make_group_entity(999, "joined after warm")
    session = MagicMock()
    session.resolve_entity = AsyncMock(side_effect=[ValueError("cold"), entity])
    session.fetch_peer_by_id = AsyncMock(return_value=entity)
    session.warm_dialog_cache = AsyncMock()

    pool = ClientPool(mock_auth, mock_db)
    pool._dialogs_fetched = {"+7001"}  # fresh warm flag: the guard fires

    with patch(
        "tg_agent.telegram.pool_dialogs.adapt_transport_session",
        side_effect=lambda candidate, **_kwargs: candidate,
    ):
        result = await pool.resolve_entity_with_warm(
            session, "+7001", PeerChannel(999), reuse_warm_cache=True
        )

    assert result is entity
    session.fetch_peer_by_id.assert_awaited_once_with(PeerChannel(999))
    session.resolve_entity.assert_awaited()  # retry after the fetch
    session.warm_dialog_cache.assert_not_awaited()


@pytest.mark.anyio
async def test_guarded_numeric_miss_stays_a_miss_after_verified_probe(mock_db, mock_auth):
    """#1772: a probe miss is server-verified — the old immediate raise, no sweep."""
    from telethon.tl.types import PeerChannel

    session = MagicMock()
    session.resolve_entity = AsyncMock(side_effect=ValueError("cold"))
    session.fetch_peer_by_id = AsyncMock(return_value=None)
    session.warm_dialog_cache = AsyncMock()

    pool = ClientPool(mock_auth, mock_db)
    pool._dialogs_fetched = {"+7001"}

    with patch(
        "tg_agent.telegram.pool_dialogs.adapt_transport_session",
        side_effect=lambda candidate, **_kwargs: candidate,
    ):
        with pytest.raises(ValueError):
            await pool.resolve_entity_with_warm(
                session, "+7001", PeerChannel(999), reuse_warm_cache=True
            )

    session.fetch_peer_by_id.assert_awaited_once()
    session.resolve_entity.assert_awaited_once()
    session.warm_dialog_cache.assert_not_awaited()


class _NobodyAnswers:
    """A client answering an entity lookup the way Telethon reports a vacant name,
    and counting what else is asked of it."""

    def __init__(self):
        self.dialog_reads = 0
        self.requests = 0

    async def __call__(self, request):
        self.requests += 1
        return None

    async def get_entity(self, peer):
        from telethon.errors import UsernameNotOccupiedError

        try:
            raise UsernameNotOccupiedError(request=None)
        except UsernameNotOccupiedError as rpc:
            raise ValueError('No user has "gone" as username') from rpc

    async def get_dialogs(self, *args, **kwargs):
        self.dialog_reads += 1
        return []


@pytest.mark.anyio
@pytest.mark.parametrize("warm", [False, True], ids=["cold", "warm"])
async def test_a_name_nobody_owns_is_not_searched_in_the_dialog_list(mock_db, mock_auth, warm):
    """Telegram's "nobody owns this name" is final: no by-id fetch, no sweep.

    Telethon reports a vacant name as a ValueError chained from the RPC error,
    and the error crosses the session adapter on its way (a bare session double
    hid that the adapter used to drop the cause). The chain read the whole
    dialog list before asking the same question again — in every CLI process,
    which always starts with a cold cache.
    """
    client = _NobodyAnswers()
    pool = ClientPool(mock_auth, mock_db)
    pool._dialogs_fetched = {"+7001"} if warm else set()

    with pytest.raises(ValueError):
        await pool.resolve_entity_with_warm(
            TelegramTransportSession(client, phone="+7001"), "+7001", "@gone"
        )

    assert client.dialog_reads == 0
    assert client.requests == 0


@pytest.mark.anyio
async def test_guarded_miss_without_fetcher_keeps_immediate_raise(mock_db, mock_auth):
    """Test doubles without the fetcher keep the pre-#1772 contract."""
    from types import SimpleNamespace

    from telethon.tl.types import PeerChannel

    session = SimpleNamespace(resolve_entity=AsyncMock(side_effect=ValueError("cold")))

    pool = ClientPool(mock_auth, mock_db)
    pool._dialogs_fetched = {"+7001"}

    with patch(
        "tg_agent.telegram.pool_dialogs.adapt_transport_session",
        side_effect=lambda candidate, **_kwargs: candidate,
    ):
        with pytest.raises(ValueError):
            await pool.resolve_entity_with_warm(
                session, "+7001", PeerChannel(999), reuse_warm_cache=True
            )

    session.resolve_entity.assert_awaited_once()


@pytest.mark.anyio
async def test_await_transient_flood_sleeps_for_short_flood(mock_db, mock_auth):
    """A transient (<=60s) flood is slept out before acquiring a pinned phone."""
    until = datetime.now(timezone.utc) + timedelta(seconds=20)
    acc = Account(phone="+7001", is_active=True, session_string="s", flood_wait_until=until)

    pool = ClientPool(mock_auth, mock_db)
    pool._get_account_for_phone = AsyncMock(return_value=acc)

    with patch("tg_agent.telegram.pool_flood.asyncio.sleep", new=AsyncMock()) as sleep_mock:
        await pool._await_transient_flood("+7001")

    sleep_mock.assert_awaited_once()
    assert sleep_mock.await_args.args[0] >= 20  # waits the remaining flood + buffer


@pytest.mark.anyio
async def test_await_transient_flood_skips_long_flood(mock_db, mock_auth):
    """A long (>60s) flood is not slept out — caller still gets None as before."""
    until = datetime.now(timezone.utc) + timedelta(seconds=600)
    acc = Account(phone="+7001", is_active=True, session_string="s", flood_wait_until=until)

    pool = ClientPool(mock_auth, mock_db)
    pool._get_account_for_phone = AsyncMock(return_value=acc)

    with patch("tg_agent.telegram.pool_flood.asyncio.sleep", new=AsyncMock()) as sleep_mock:
        await pool._await_transient_flood("+7001")

    sleep_mock.assert_not_awaited()


@pytest.mark.anyio
async def test_await_transient_flood_noop_when_clear(mock_db, mock_auth):
    """No flood -> no sleep."""
    acc = Account(phone="+7001", is_active=True, session_string="s", flood_wait_until=None)

    pool = ClientPool(mock_auth, mock_db)
    pool._get_account_for_phone = AsyncMock(return_value=acc)

    with patch("tg_agent.telegram.pool_flood.asyncio.sleep", new=AsyncMock()) as sleep_mock:
        await pool._await_transient_flood("+7001")

    sleep_mock.assert_not_awaited()
