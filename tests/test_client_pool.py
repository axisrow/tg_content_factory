from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from typing import cast
from unittest.mock import AsyncMock, MagicMock

import pytest
from telethon.errors import FloodWaitError

from tests.helpers import FakeCliTelethonClient, make_channel_entity
from tg_agent.database.repositories.accounts import AccountSessionDecryptError
from tg_agent.models import Account
from tg_agent.telegram.client_pool import ClientPool
from tg_agent.telegram.flood_scope import LOOKUP_FAMILIES


def _channel_entity(
    channel_id: int,
    *,
    title: str = "Test Channel",
    username: str | None = "test_chan",
):
    return make_channel_entity(channel_id, title=title, username=username)


@pytest.mark.anyio
async def test_pool_initialize_no_accounts(real_pool_harness_factory):
    harness = real_pool_harness_factory()
    await harness.initialize_connected_accounts()
    assert len(harness.pool.clients) == 0


@pytest.mark.anyio
async def test_pool_initialize_with_only_degraded_accounts_does_not_raise():
    db = MagicMock()
    db.get_live_usable_accounts = AsyncMock(return_value=[])
    db.get_accounts = AsyncMock(side_effect=AccountSessionDecryptError(phone="+7000", status="key_mismatch"))
    db.update_account_premium = AsyncMock()
    auth = MagicMock(api_id=12345, api_hash="hash")

    pool = ClientPool(auth, db)

    await pool.initialize()

    assert pool.clients == {}
    db.get_live_usable_accounts.assert_awaited_once_with(active_only=True)
    db.get_accounts.assert_not_awaited()


@pytest.mark.anyio
async def test_pool_initialize_with_mixed_degraded_and_good_connects_good(telethon_cli_spy):
    good = Account(phone="+70000000001", session_string="s1", is_active=True, is_primary=True)
    db = MagicMock()
    db.get_live_usable_accounts = AsyncMock(return_value=[good])
    db.get_accounts = AsyncMock(side_effect=AccountSessionDecryptError(phone="+bad", status="key_mismatch"))
    db.update_account_premium = AsyncMock()
    auth = MagicMock(api_id=12345, api_hash="hash")
    # The strict connect funnel (#2238): the mock auth answers it authorized,
    # like the fake client's is_user_authorized=True did before the funnel.
    auth.connect_and_authorize_saved_session = AsyncMock(return_value=True)
    telethon_cli_spy.bind("+70000000001", FakeCliTelethonClient())

    pool = ClientPool(auth, db)

    await pool.initialize()

    assert "+70000000001" in pool.clients
    db.get_accounts.assert_not_awaited()


@pytest.mark.anyio
async def test_pool_initialize_records_gate_deferral_not_no_accounts():
    """#2138: a local-limit refusal at connect (the gate deferring the first
    RPC) is kept as a deferral with its deadline, not swallowed into a generic
    failed connect that reads downstream as "no accounts"."""
    from telethon_floodgate import TelegramRpcDeferredError

    good = Account(phone="+70000000001", session_string="s1", is_active=True, is_primary=True)
    db = MagicMock()
    db.get_live_usable_accounts = AsyncMock(return_value=[good])
    db.update_account_premium = AsyncMock()
    pool = ClientPool(MagicMock(api_id=12345, api_hash="hash"), db)
    deferred = TelegramRpcDeferredError(
        "+70000000001", "GetChannelsRequest", 98.0, "GetChannelsRequest",
    )
    pool._connect_account = AsyncMock(side_effect=deferred)  # type: ignore[method-assign]

    await pool.initialize()

    assert pool.clients == {}
    assert pool._connect_deferrals == {"+70000000001": deferred}


@pytest.mark.anyio
async def test_pool_initialize_generic_connect_failure_is_not_a_deferral():
    """#2138 acceptance: a genuine connect error (bad auth, network) is signed
    as before — no deferral is recorded for it."""
    good = Account(phone="+70000000001", session_string="s1", is_active=True, is_primary=True)
    db = MagicMock()
    db.get_live_usable_accounts = AsyncMock(return_value=[good])
    db.update_account_premium = AsyncMock()
    pool = ClientPool(MagicMock(api_id=12345, api_hash="hash"), db)
    pool._connect_account = AsyncMock(side_effect=RuntimeError("auth key invalid"))  # type: ignore[method-assign]

    await pool.initialize()

    assert pool.clients == {}
    assert pool._connect_deferrals == {}


@pytest.mark.anyio
async def test_pool_initialize_completes_with_accounts(real_pool_harness_factory):
    """initialize() with working accounts completes quickly."""
    import time

    harness = real_pool_harness_factory()
    harness.queue_cli_client(phone="+70000000001", client=FakeCliTelethonClient())
    await harness.add_account("+70000000001", session_string="s1", is_primary=True)

    t0 = time.monotonic()
    await harness.initialize_connected_accounts()
    elapsed = time.monotonic() - t0

    assert "+70000000001" in harness.pool.clients
    assert elapsed < 5.0, f"initialize took {elapsed:.1f}s, expected < 5s"


@pytest.mark.anyio
async def test_pool_initialize_skips_hanging_connect(real_pool_harness_factory, caplog):
    """Account whose _connect_account hangs is skipped after timeout."""
    import asyncio
    import time

    harness = real_pool_harness_factory()

    # Good account
    harness.queue_cli_client(phone="+70000000001", client=FakeCliTelethonClient())
    await harness.add_account("+70000000001", session_string="s1", is_primary=True)

    # Bad account — will hang on connect
    hanging_client = FakeCliTelethonClient()

    async def _hang(*a, **kw):
        await asyncio.sleep(9999)

    hanging_client.connect = _hang
    harness.queue_cli_client(phone="+70000000002", client=hanging_client)
    await harness.add_account("+70000000002", session_string="s2")

    harness.pool.init_timeout = 1.0

    t0 = time.monotonic()
    await harness.pool.initialize()
    elapsed = time.monotonic() - t0

    # Good account should have connected; hanging one skipped by internal timeout
    assert "+70000000001" in harness.pool.clients
    assert "+70000000002" not in harness.pool.clients
    assert elapsed < 5.0


@pytest.mark.anyio
async def test_pool_initialize_handles_fetch_me_error(real_pool_harness_factory, caplog):
    """Account whose get_me raises an error is handled gracefully."""
    from unittest.mock import AsyncMock

    harness = real_pool_harness_factory()
    client = FakeCliTelethonClient()
    client.get_me = AsyncMock(side_effect=RuntimeError("auth failed"))
    harness.queue_cli_client(phone="+70000000001", client=client)
    await harness.add_account("+70000000001", session_string="s1", is_primary=True)

    await harness.initialize_connected_accounts()

    assert "+70000000001" in harness.pool.clients
    assert "Failed to fetch premium status" in caplog.text


@pytest.mark.anyio
async def test_pool_get_available_no_clients(real_pool_harness_factory):
    harness = real_pool_harness_factory()
    result = await harness.pool.get_available_client()
    assert result is None


@pytest.mark.anyio
async def test_stats_availability_no_connected_active(real_pool_harness_factory):
    harness = real_pool_harness_factory()
    await harness.add_account("+70000000001", session_string="s1", is_primary=True)

    availability = await harness.pool.get_stats_availability()
    assert availability.state == "no_connected_active"
    assert availability.retry_after_sec is None


@pytest.mark.anyio
async def test_stats_availability_all_flooded(real_pool_harness_factory):
    harness = real_pool_harness_factory()
    harness.queue_cli_client(phone="+70000000002", client=FakeCliTelethonClient())
    await harness.add_account("+70000000002", session_string="s2", is_primary=True)
    await harness.initialize_connected_accounts()

    until = datetime.now(timezone.utc) + timedelta(seconds=120)
    await harness.db.update_account_flood("+70000000002", until)

    availability = await harness.pool.get_stats_availability()
    assert availability.state == "all_flooded"
    assert availability.retry_after_sec is not None
    assert availability.retry_after_sec >= 1
    assert availability.next_available_at_utc is not None


@pytest.mark.anyio
async def test_pool_report_flood(real_pool_harness_factory):
    harness = real_pool_harness_factory()
    await harness.add_account("+71234567890", session_string="session1", is_primary=True)

    await harness.pool.report_flood("+71234567890", 120)

    accounts = await harness.db.get_accounts()
    assert accounts[0].flood_wait_until is not None


@pytest.mark.anyio
async def test_pool_disconnect_all_releases_active_leases(real_pool_harness_factory):
    harness = real_pool_harness_factory()
    cli_client = harness.queue_cli_client(
        phone="+71234567890",
        client=FakeCliTelethonClient(),
    )
    await harness.add_account("+71234567890", session_string="session1", is_primary=True)
    await harness.initialize_connected_accounts()

    acquired = await harness.pool.get_client_by_phone("+71234567890")
    assert acquired is not None

    await harness.pool.disconnect_all()

    assert len(harness.pool.clients) == 0
    # disconnect_all disconnects the persistent pool session exactly once
    assert cli_client.disconnect.await_count == 1


@pytest.mark.anyio
async def test_pool_skips_flooded_returns_next(real_pool_harness_factory):
    harness = real_pool_harness_factory()
    harness.queue_cli_client(phone="+70001111111", client=FakeCliTelethonClient())
    harness.queue_cli_client(phone="+70002222222", client=FakeCliTelethonClient())
    await harness.add_account("+70001111111", session_string="s1", is_primary=True)
    await harness.add_account("+70002222222", session_string="s2")
    await harness.initialize_connected_accounts()

    await harness.pool.report_flood("+70001111111", 120)

    result = await harness.pool.get_available_client()
    assert result is not None
    assert result[1] == "+70002222222"


@pytest.mark.anyio
async def test_lookup_retry_ruler_reaches_the_pool_proxies(real_pool_harness_factory):
    """#1889: ``block_families`` must reach the lease pool through both pool
    proxies, ``get_available_client`` and ``get_stats_availability``. A kwarg
    dropped in either turns the pick strict again while its report keeps the
    lookup ruler: "no pick" then meets an "available" report — the mismatch
    that looped the queue (#1879)."""
    harness = real_pool_harness_factory()
    harness.queue_cli_client(phone="+70001111111", client=FakeCliTelethonClient())
    harness.queue_cli_client(phone="+70002222222", client=FakeCliTelethonClient())
    await harness.add_account("+70001111111", session_string="s1", is_primary=True)
    await harness.add_account("+70002222222", session_string="s2")
    await harness.initialize_connected_accounts()
    pool = harness.pool
    await pool.report_family_flood("+70001111111", 3600, "resolve")
    await pool.report_family_flood("+70002222222", 3600, "dialogs_page")

    # A dialogs_page flood does not refuse a lookup: the retry pick away from
    # the resolve-flooded account lands on the other one — which the resolve
    # family still blocks.
    result = await pool.get_available_client(exclude_phones={"+70001111111"}, block_families=LOOKUP_FAMILIES)
    assert result is not None and result[1] == "+70002222222"
    assert await pool.get_available_client(exclude_phones={"+70002222222"}, block_families=LOOKUP_FAMILIES) is None

    # One ruler for the pick and its report. The strict default still refuses
    # the account, so "available" below is the lookup ruler at work.
    assert (await pool.get_stats_availability()).state == "all_flooded"
    assert (await pool.get_stats_availability(block_families=LOOKUP_FAMILIES)).state == "available"


@pytest.mark.anyio
async def test_get_available_client_bounded_rotations_returns_none(real_pool_harness_factory):
    """#1029: get_available_client rotates at most len(clients) times before
    giving up. If backend acquisition fails on every rotation, the loop must NOT
    spin forever — it returns None after exactly one attempt per connected client.

    Without the ``for _ in range(max(1, len(self.clients)))`` bound this would
    loop indefinitely (each acquire_available keeps returning a lease that
    _acquire_from_lease then fails to honour)."""
    harness = real_pool_harness_factory()
    for phone in ("+70010000001", "+70010000002", "+70010000003"):
        harness.queue_cli_client(phone=phone, client=FakeCliTelethonClient())
        await harness.add_account(phone, session_string=f"s-{phone}")
    await harness.initialize_connected_accounts()
    assert len(harness.pool.clients) == 3

    # Every backend acquisition fails — simulates e.g. all sessions bricked.
    calls = {"n": 0}

    async def _always_fail(account_lease, **kwargs):
        calls["n"] += 1
        # Release the lease the way the real _acquire_from_lease does on failure,
        # so the next rotation can re-select an account instead of starving.
        if not account_lease.shared:
            await harness.pool._lease_pool.release(account_lease.account.phone)
        return None

    harness.pool._acquire_from_lease = _always_fail  # type: ignore[method-assign]

    result = await harness.pool.get_available_client()

    assert result is None
    # Bounded: one acquisition attempt per connected client, never more.
    assert calls["n"] == 3


@pytest.mark.anyio
async def test_get_available_client_recovers_on_later_rotation(real_pool_harness_factory):
    """#1029: a transient backend failure on the first rotation must not abort
    the whole call — get_available_client retries the next account and succeeds,
    proving the rotation loop is a real fallback, not a single shot."""
    harness = real_pool_harness_factory()
    for phone in ("+70011000001", "+70011000002"):
        harness.queue_cli_client(phone=phone, client=FakeCliTelethonClient())
        await harness.add_account(phone, session_string=f"s-{phone}")
    await harness.initialize_connected_accounts()

    real_acquire = harness.pool._acquire_from_lease
    calls = {"n": 0}

    async def _fail_first_then_real(account_lease, **kwargs):
        calls["n"] += 1
        if calls["n"] == 1:
            if not account_lease.shared:
                await harness.pool._lease_pool.release(account_lease.account.phone)
            return None
        return await real_acquire(account_lease, **kwargs)

    harness.pool._acquire_from_lease = _fail_first_then_real  # type: ignore[method-assign]

    result = await harness.pool.get_available_client()

    assert result is not None
    # Recovered on the second rotation.
    assert calls["n"] == 2


@pytest.mark.anyio
async def test_resolve_channel_returns_raw_id(real_pool_harness_factory):
    harness = real_pool_harness_factory()
    client = harness.queue_cli_client(
        phone="+71234567890",
        client=FakeCliTelethonClient(
            entity_resolver=lambda _peer: _channel_entity(1900000000),
        ),
    )
    await harness.add_account("+71234567890", session_string="session1", is_primary=True)
    await harness.initialize_connected_accounts()

    result = await harness.pool.resolve_channel("@test_chan")

    assert result is not None
    assert result["channel_id"] == 1900000000
    assert result["title"] == "Test Channel"
    assert result["username"] == "test_chan"
    client.get_entity.assert_awaited_with("@test_chan")


@pytest.mark.anyio
async def test_resolve_channel_no_client_raises(real_pool_harness_factory):
    harness = real_pool_harness_factory()

    with pytest.raises(RuntimeError, match="no_client"):
        await harness.pool.resolve_channel("@test_chan")


@pytest.mark.anyio
async def test_resolve_channel_entity_not_found_returns_none(real_pool_harness_factory):
    harness = real_pool_harness_factory()
    harness.queue_cli_client(
        phone="+71234567890",
        client=FakeCliTelethonClient(
            entity_resolver=lambda _peer: ValueError("No user has ..."),
        ),
    )
    await harness.add_account("+71234567890", session_string="session1", is_primary=True)
    await harness.initialize_connected_accounts()

    result = await harness.pool.resolve_channel("@nonexistent")
    assert result is None


@pytest.mark.anyio
async def test_resolve_channel_flood_rotates(real_pool_harness_factory):
    harness = real_pool_harness_factory()
    flood_err = FloodWaitError(request=None, capture=0)
    flood_err.seconds = 60
    harness.queue_cli_client(
        phone="+70001111111",
        client=FakeCliTelethonClient(
            entity_resolver=lambda _peer: flood_err,
        ),
    )
    harness.queue_cli_client(
        phone="+70002222222",
        client=FakeCliTelethonClient(
            entity_resolver=lambda _peer: _channel_entity(123456, title="Test", username="test"),
        ),
    )
    await harness.add_account("+70001111111", session_string="s1", is_primary=True)
    await harness.add_account("+70002222222", session_string="s2")
    await harness.initialize_connected_accounts()

    result = await harness.pool.resolve_channel("@test")

    assert result is not None
    assert result["channel_id"] == 123456


@pytest.mark.anyio
async def test_resolve_channel_rate_limit_rotates(real_pool_harness_factory, monkeypatch):
    """#1330/#1334 follow-up: a proactive rate-limit deferral during the
    resolve_entity_with_warm warm-fallback must rotate to the next client,
    exactly like a real FloodWaitError does (test_resolve_channel_flood_rotates)
    — not crash resolve_channel or leak a bare TelegramRateLimitedError."""
    harness = real_pool_harness_factory()
    # First get_entity call raises ValueError (cache miss) so resolve_entity_with_warm
    # takes the warm_dialog_cache() fallback branch — that's where the gate is checked.
    limited_client = FakeCliTelethonClient(
        entity_resolver=lambda _peer: ValueError("Could not find the input entity"),
    )
    ok_client = FakeCliTelethonClient(
        entity_resolver=lambda _peer: _channel_entity(123456, title="Test", username="test"),
    )
    harness.queue_cli_client(phone="+70001111111", client=limited_client)
    harness.queue_cli_client(phone="+70002222222", client=ok_client)
    await harness.add_account("+70001111111", session_string="s1", is_primary=True)
    await harness.add_account("+70002222222", session_string="s2")
    await harness.initialize_connected_accounts()

    real_try_acquire = harness.pool._rate_limit_gate.try_acquire

    def try_acquire_limited(phone, category):
        if phone == "+70001111111":
            return 45.0
        return real_try_acquire(phone, category)

    monkeypatch.setattr(harness.pool._rate_limit_gate, "try_acquire", try_acquire_limited)

    result = await harness.pool.resolve_channel("@test")

    assert result is not None
    assert result["channel_id"] == 123456
    # The limited client's get_dialogs() (behind warm_dialog_cache()) must never
    # actually run — the gate should have deferred it before hitting Telegram.
    limited_client.get_dialogs.assert_not_awaited()


@pytest.mark.anyio
async def test_resolve_channel_username_ignores_unrelated_family_pause(real_pool_harness_factory):
    """#2059: a stored history-family pause must not veto the username-lookup
    pick — the #1889 lookup ruler (only the account-wide flood and the
    lookup's own families block) applies to the first pick too, so channel
    add by @name proceeds on the connected account."""
    harness = real_pool_harness_factory()
    harness.queue_cli_client(
        phone="+70001111111",
        client=FakeCliTelethonClient(
            entity_resolver=lambda _peer: _channel_entity(123456, title="Test", username="test"),
        ),
    )
    await harness.add_account("+70001111111", session_string="s1", is_primary=True)
    await harness.initialize_connected_accounts()
    await harness.pool.report_family_flood("+70001111111", 3600, "history")

    result = await harness.pool.resolve_channel("@test_chan")

    assert result is not None
    assert result["channel_id"] == 123456


@pytest.mark.anyio
async def test_resolve_channel_refuses_with_reason_when_lookup_paused(real_pool_harness_factory):
    """#2059: when the lookup's own family is paused, resolve_channel names
    the local refusal with its deadline (the `Refused:` receipt family of
    main()) instead of the no-accounts signature."""
    from telethon_floodgate import TelegramRateLimitedError

    harness = real_pool_harness_factory()
    harness.queue_cli_client(
        phone="+70001111111",
        client=FakeCliTelethonClient(
            entity_resolver=lambda _peer: _channel_entity(123456, title="Test", username="test"),
        ),
    )
    await harness.add_account("+70001111111", session_string="s1", is_primary=True)
    await harness.initialize_connected_accounts()
    await harness.pool.report_family_flood("+70001111111", 3600, "resolve")

    with pytest.raises(TelegramRateLimitedError) as excinfo:
        await harness.pool.resolve_channel("@test_chan")

    assert 0 < excinfo.value.retry_after_sec <= 3600


@pytest.mark.anyio
async def test_resolve_channel_user_returns_none(real_pool_harness_factory):
    harness = real_pool_harness_factory()
    harness.queue_cli_client(
        phone="+71234567890",
        client=FakeCliTelethonClient(
            entity_resolver=lambda _peer: SimpleNamespace(id=999, first_name="Alex"),
        ),
    )
    await harness.add_account("+71234567890", session_string="session1", is_primary=True)
    await harness.initialize_connected_accounts()

    result = await harness.pool.resolve_channel("@alex_example")
    assert result is None


@pytest.mark.anyio
async def test_get_premium_client_fallback_when_in_use(real_pool_harness_factory):
    harness = real_pool_harness_factory()
    harness.queue_cli_client(
        phone="+70001111111",
        client=FakeCliTelethonClient(me=SimpleNamespace(premium=True)),
    )
    await harness.add_account(
        "+70001111111",
        session_string="s1",
        is_primary=True,
        is_premium=True,
    )
    await harness.initialize_connected_accounts()

    first = await harness.pool.get_premium_client()
    second = await harness.pool.get_premium_client()

    assert first is not None
    assert second is not None
    assert first[1] == "+70001111111"
    assert second[1] == "+70001111111"


@pytest.mark.anyio
async def test_resolve_channel_strips_post_id_from_url(real_pool_harness_factory):
    harness = real_pool_harness_factory()
    client = harness.queue_cli_client(
        phone="+71234567890",
        client=FakeCliTelethonClient(
            entity_resolver=lambda _peer: _channel_entity(
                555,
                title="Example Club",
                username="example_club",
            ),
        ),
    )
    await harness.add_account("+71234567890", session_string="session1", is_primary=True)
    await harness.initialize_connected_accounts()

    result = await harness.pool.resolve_channel("https://t.me/example_club/24")

    assert result is not None
    assert result["channel_id"] == 555
    client.get_entity.assert_awaited_with("https://t.me/example_club")


def _post_url_resolver(peer: object) -> object:
    """Mirror the installed Telethon parse_username (1.46): a bare
    ``t.me/<user>`` resolves, a post URL ``t.me/<user>/<id>`` returns no
    username and get_entity raises (issue #2251)."""
    from telethon import utils as tg_utils

    username, _ = tg_utils.parse_username(str(peer))
    if username is None:
        raise ValueError(f"Could not find the input entity for {peer!r}")
    return _channel_entity(555, title="News Channel", username=username)


@pytest.mark.anyio
async def test_resolve_entity_with_warm_resolves_public_post_url(real_pool_harness_factory):
    """#2251: messages read --live forwards a public post URL through the
    resolve_entity_with_warm funnel. Telethon's own parser accepts no post
    URL, so the funnel must strip the post id like resolve_channel and
    resolve_any_entity already do — the URL and the username then read the
    same page."""
    harness = real_pool_harness_factory()
    fake = FakeCliTelethonClient(entity_resolver=_post_url_resolver)
    harness.queue_cli_client(
        phone="+71234567890",
        client=fake,
    )
    await harness.add_account("+71234567890", session_string="session1", is_primary=True)
    await harness.initialize_connected_accounts()

    client, phone = await harness.pool.get_client_by_phone("+71234567890")
    assert phone == "+71234567890"

    entity = await harness.pool.resolve_entity_with_warm(
        client, "+71234567890", "https://t.me/durov/583", operation="cli_messages_read_resolve"
    )

    assert entity is not None
    fake.get_entity.assert_awaited_with("https://t.me/durov")


# ---------------------------------------------------------------------------
# warm_all_dialogs: fail-fast on FloodWait, per-phone timeout, overall budget
# ---------------------------------------------------------------------------


async def _setup_warm_harness(harness, phones_and_clients):
    """Add accounts and initialize, returning {phone: FakeCliTelethonClient}."""
    for phone, client in phones_and_clients.items():
        harness.queue_cli_client(phone=phone, client=client)
        await harness.add_account(phone, session_string=f"s-{phone}", is_primary=(phone == list(phones_and_clients)[0]))
    await harness.initialize_connected_accounts()
    return phones_and_clients


def _stream(*items, delay: float = 0.0, hang: bool = False, on_read=None):
    """An ``iter_dialogs`` factory: how a fake account's dialog list is read.

    The warm-up reads the list through the snapshot sweep, i.e. page by page via
    ``iter_dialogs``. Yields ``items`` (an exception item is raised instead),
    after ``delay`` — or never returns when ``hang`` is set.
    """
    def _factory(*args, **kwargs):
        async def _iter():
            if on_read is not None:
                on_read()
            if hang:
                await asyncio.Event().wait()
            if delay:
                await asyncio.sleep(delay)
            for item in items:
                if isinstance(item, BaseException):
                    raise item
                yield item
        return _iter()
    return _factory


def _reads(client) -> int:
    """How many times a fake account's dialog list was read."""
    return client.iter_dialogs.call_count


def _flood(seconds: int) -> FloodWaitError:
    """A Telegram FloodWait of ``seconds`` (Telethon's error carries it in ``.seconds``)."""
    error = FloodWaitError(request=None, capture=0)
    error.seconds = seconds
    return error


@pytest.mark.anyio
async def test_warm_logs_a_surfaced_flood_wait_without_a_traceback(
    real_pool_harness_factory, monkeypatch, caplog
):
    """#1887: a FloodWait during the sweep is a designed pace signal — the sweep
    reports it once (the flood-family line) and stops; the warm-up says the sweep
    is incomplete. No traceback."""
    import logging

    monkeypatch.setattr("tg_agent.telegram.pool_dialogs.WARM_STAGGER_DELAY_SEC", 0.0)
    harness = real_pool_harness_factory()
    flood_client = FakeCliTelethonClient(iter_dialogs_factory=_stream(_flood(3600)))

    await _setup_warm_harness(harness, {"+70000000001": flood_client})

    with caplog.at_level(logging.INFO, logger="tg_agent.telegram.pool_dialogs"):
        await harness.pool.warm_all_dialogs()

    warm_lines = [r for r in caplog.records if r.getMessage().startswith("warm_all_dialogs:")]
    assert [r.getMessage() for r in warm_lines] == [
        "warm_all_dialogs: sweep of +70000000001 incomplete (0 dialogs kept); "
        "the next start reads the list again"
    ], "the flood is the sweep's to report: one line here, no failure"
    assert warm_lines[0].exc_info is None, "a routine flood must not render a traceback"
    assert _reads(flood_client) == 1


@pytest.mark.anyio
async def test_warm_flood_on_one_phone_does_not_block_the_others(real_pool_harness_factory, monkeypatch):
    """A blocking FloodWait on one phone leaves it for the next start; the other
    phones are still processed, without a sleep."""
    import time

    monkeypatch.setattr("tg_agent.telegram.pool_dialogs.WARM_STAGGER_DELAY_SEC", 0.0)

    harness = real_pool_harness_factory()
    fw_client = FakeCliTelethonClient(iter_dialogs_factory=_stream(_flood(3600)))
    ok_client = FakeCliTelethonClient(dialogs=[])

    await _setup_warm_harness(harness, {
        "+70000000001": fw_client,
        "+70000000002": ok_client,
    })

    t0 = time.monotonic()
    await harness.pool.warm_all_dialogs()
    elapsed = time.monotonic() - t0

    assert elapsed < 5.0, f"warm took {elapsed:.1f}s, a blocking flood must not be slept out"
    assert _reads(ok_client) == 1


@pytest.mark.anyio
async def test_warm_rate_limit_gate_skips_phone_and_continues(real_pool_harness_factory, monkeypatch, caplog):
    """#1330: a proactive dialogs rejection must rotate without calling Telegram."""
    from telethon_floodgate import TelegramRateLimitedError

    monkeypatch.setattr("tg_agent.telegram.pool_dialogs.WARM_STAGGER_DELAY_SEC", 0.0)
    harness = real_pool_harness_factory()
    limited_client = FakeCliTelethonClient(dialogs=[])
    ok_client = FakeCliTelethonClient(dialogs=[])
    limited_phone = "+70000000001"

    await _setup_warm_harness(
        harness,
        {
            limited_phone: limited_client,
            "+70000000002": ok_client,
        },
    )
    # The gate refuses this phone's sweep before a page is requested.
    real_sweep = harness.pool.get_dialogs_for_phone

    async def _sweep(phone, *args, **kwargs):
        if phone == limited_phone:
            raise TelegramRateLimitedError(phone, "dialogs", 58.2)
        return await real_sweep(phone, *args, **kwargs)

    monkeypatch.setattr(harness.pool, "get_dialogs_for_phone", _sweep)

    caplog.clear()
    with caplog.at_level("INFO", logger="tg_agent.telegram.pool_dialogs"):
        await harness.pool.warm_all_dialogs()

    assert _reads(limited_client) == 0
    assert _reads(ok_client) == 1
    assert "proactive dialogs rate limit" in caplog.text


@pytest.mark.anyio
async def test_warm_runs_despite_a_lookup_only_family_flood(
    real_pool_harness_factory, monkeypatch, caplog
):
    """#1879: a resolve-family flood does not stop the dialog sweep.

    The sweep is a "dialogs" read; skipping an account Telegram holds only on
    username lookups leaves the entity cache cold exactly where the collector
    then runs cache-only.
    """
    monkeypatch.setattr("tg_agent.telegram.pool_dialogs.WARM_STAGGER_DELAY_SEC", 0.0)
    harness = real_pool_harness_factory()
    resolve_flooded = FakeCliTelethonClient(dialogs=[])
    ok = FakeCliTelethonClient(dialogs=[])

    await _setup_warm_harness(
        harness,
        {
            "+70000000001": resolve_flooded,
            "+70000000002": ok,
        },
    )
    await harness.pool.report_family_flood("+70000000001", 3600, "resolve")

    with caplog.at_level("INFO", logger="tg_agent.telegram.pool_dialogs"):
        await harness.pool.warm_all_dialogs()

    assert _reads(resolve_flooded) == 1
    assert _reads(ok) == 1
    assert "because active flood-wait is stored" not in caplog.text


@pytest.mark.anyio
async def test_warm_skips_phone_with_a_dialogs_family_flood(
    real_pool_harness_factory, monkeypatch, caplog
):
    """#1832/#1879: the sweep's own family flooded — no Telegram call, skip."""
    monkeypatch.setattr("tg_agent.telegram.pool_dialogs.WARM_STAGGER_DELAY_SEC", 0.0)
    harness = real_pool_harness_factory()
    dialogs_flooded = FakeCliTelethonClient(dialogs=[])
    ok = FakeCliTelethonClient(dialogs=[])

    await _setup_warm_harness(
        harness,
        {
            "+70000000001": dialogs_flooded,
            "+70000000002": ok,
        },
    )
    await harness.pool.report_family_flood("+70000000001", 3600, "dialogs")

    with caplog.at_level("INFO", logger="tg_agent.telegram.pool_dialogs"):
        await harness.pool.warm_all_dialogs()

    assert _reads(dialogs_flooded) == 0
    assert _reads(ok) == 1
    assert "because active flood-wait is stored" in caplog.text


@pytest.mark.anyio
async def test_warm_single_phone_timeout(real_pool_harness_factory, monkeypatch, caplog):
    """A hanging list read is cut off by the sweep's pass timeout and does not
    block the other phones; the line names the phone and nothing claims a warm
    (#2000)."""
    import time

    monkeypatch.setattr("tg_agent.telegram.pool_dialogs.DIALOG_FETCH_PASS_TIMEOUT_SEC", 0.2)
    monkeypatch.setattr("tg_agent.telegram.pool_dialogs.WARM_STAGGER_DELAY_SEC", 0.0)

    harness = real_pool_harness_factory()
    hang_client = FakeCliTelethonClient(iter_dialogs_factory=_stream(hang=True))
    ok_client = FakeCliTelethonClient(dialogs=[])

    await _setup_warm_harness(harness, {
        "+70000000001": hang_client,
        "+70000000002": ok_client,
    })

    with caplog.at_level("WARNING", logger="tg_agent.telegram.pool_dialogs"):
        t0 = time.monotonic()
        await harness.pool.warm_all_dialogs()
        elapsed = time.monotonic() - t0

    # The pass timeout on the first phone, near-instant on the second
    assert elapsed < 10.0, f"warm took {elapsed:.1f}s, expected < 10s"
    assert _reads(ok_client) == 1
    incomplete = [r.getMessage() for r in caplog.records if "incomplete" in r.getMessage()]
    assert incomplete, "the cut-off sweep must say so"
    assert "+70000000001" in incomplete[0]
    assert not harness.pool.is_dialogs_fetched("+70000000001")


@pytest.mark.anyio
async def test_warm_names_a_message_less_failure(real_pool_harness_factory, monkeypatch, caplog):
    """#1994: a failure raised without a message still names its class.

    "failed for +…: " with nothing after the colon was the whole reason in the
    worker log (2026-11-28).
    """
    monkeypatch.setattr("tg_agent.telegram.pool_dialogs.WARM_STAGGER_DELAY_SEC", 0.0)
    harness = real_pool_harness_factory()
    client = FakeCliTelethonClient(dialogs=[])
    await _setup_warm_harness(harness, {"+70000000001": client})

    async def _lost(*args, **kwargs):
        raise asyncio.TimeoutError()

    monkeypatch.setattr(harness.pool, "get_dialogs_for_phone", _lost)

    with caplog.at_level("WARNING", logger="tg_agent.telegram.pool_dialogs"):
        await harness.pool.warm_all_dialogs()

    failed = [r for r in caplog.records if "failed for" in r.getMessage()]
    assert failed, "expected a warm failure warning"
    assert failed[0].exc_info is not None
    assert failed[0].getMessage().rstrip().endswith(": TimeoutError")


@pytest.mark.anyio
async def test_warm_overall_budget_exhausted(real_pool_harness_factory, monkeypatch):
    """Overall budget stops processing remaining phones."""
    import time

    # The per-phone dialog work takes 0.2 s and the overall budget is 0.3 s:
    # the first phone consumes most of it, the second is the last to start
    # before it runs out.
    monkeypatch.setattr("tg_agent.telegram.pool_dialogs.WARM_ALL_PHONES_TOTAL_SEC", 0.3)
    monkeypatch.setattr("tg_agent.telegram.pool_dialogs.WARM_STAGGER_DELAY_SEC", 0.0)

    harness = real_pool_harness_factory()

    clients = {
        f"+7000000000{i}": FakeCliTelethonClient(iter_dialogs_factory=_stream(delay=0.2))
        for i in range(1, 5)
    }

    await _setup_warm_harness(harness, clients)

    t0 = time.monotonic()
    await harness.pool.warm_all_dialogs()
    elapsed = time.monotonic() - t0

    assert elapsed < 8.0, f"warm took {elapsed:.1f}s, budget should cap it"
    # Not all 4 phones should have been called
    called_count = sum(1 for c in clients.values() if _reads(c) > 0)
    assert called_count < 4, f"all {called_count} phones called, budget should have stopped early"


@pytest.mark.anyio
async def test_warm_stagger_between_phones(real_pool_harness_factory, monkeypatch):
    """Phones are staggered with a small delay between them."""
    import time

    # 0.15s stagger (was 0.3s, #1091): 3× tolerance floor (0.05s) keeps
    # margin at 33% — robust on loaded CI runners without adding wall-clock.
    stagger = 0.15
    monkeypatch.setattr("tg_agent.telegram.pool_dialogs.WARM_STAGGER_DELAY_SEC", stagger)

    harness = real_pool_harness_factory()

    timestamps: list[float] = []

    clients = {
        f"+7000000000{i}": FakeCliTelethonClient(
            iter_dialogs_factory=_stream(on_read=lambda: timestamps.append(time.monotonic()))
        )
        for i in range(1, 4)
    }

    await _setup_warm_harness(harness, clients)
    await harness.pool.warm_all_dialogs()

    # 3 phones → 2 gaps between them
    assert len(timestamps) == 3, f"expected 3 timestamps, got {len(timestamps)}"
    gap1 = timestamps[1] - timestamps[0]
    gap2 = timestamps[2] - timestamps[1]
    # Each gap should be at least the stagger delay (0.3s)
    assert gap1 >= stagger - 0.05, f"gap1={gap1:.2f}s, expected >= {stagger}s"
    assert gap2 >= stagger - 0.05, f"gap2={gap2:.2f}s, expected >= {stagger}s"
    # But no stagger before the first phone — total ~ 2*stagger, not 3
    total_elapsed = timestamps[-1] - timestamps[0]
    assert total_elapsed < 3 * stagger, f"total={total_elapsed:.2f}s, should be ~2*stagger"


# ---------------------------------------------------------------------------
# warm_all_dialogs: skip phones whose full sweep is already cached
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_warm_skips_phone_with_a_completed_sweep(real_pool_harness_factory, monkeypatch, db):
    """An account whose full sweep is already cached must not be swept again (#1330).

    The in-process "already warmed" flag is lost on restart, so the warm-up
    re-ran on every start: 67 times in one day, which flood-waited an account
    into a 14.8h ban. dialog_cache records a completed sweep persistently.
    """
    monkeypatch.setattr("tg_agent.telegram.pool_dialogs.WARM_STAGGER_DELAY_SEC", 0.0)

    harness = real_pool_harness_factory()
    swept_client = FakeCliTelethonClient(dialogs=[])
    fresh_client = FakeCliTelethonClient(dialogs=[])

    await _setup_warm_harness(harness, {
        "+70000000001": swept_client,
        "+70000000002": fresh_client,
    })

    # Only the first phone has a recent full snapshot on record.
    await db.repos.dialog_cache.replace_dialogs(
        "+70000000001",
        [{"channel_id": -100777, "channel_type": "channel", "title": "Known"}],
    )

    await harness.pool.warm_all_dialogs(skip_already_swept=True)

    assert _reads(swept_client) == 0
    assert _reads(fresh_client) == 1
    assert harness.pool.is_dialogs_fetched("+70000000001")
    # Skipping must not lose the channel->phone mapping the sweep would build:
    # it is replayed from the cache, without a Telegram call.
    assert harness.pool._channel_phone_map.get(-100777) == "+70000000001"


@pytest.mark.anyio
async def test_warm_runs_for_a_fresh_session_holding_only_its_self_entity(
    real_pool_harness_factory, monkeypatch, db
):
    """A brand-new session must still be swept (#1330).

    Pool init calls fetch_me before this task runs and Telethon persists that
    self-user, so a fresh session's entity table is NOT empty. Inferring "warm"
    from table non-emptiness skipped discovery exactly where it is needed most.
    """
    monkeypatch.setattr("tg_agent.telegram.pool_dialogs.WARM_STAGGER_DELAY_SEC", 0.0)

    harness = real_pool_harness_factory()
    client = FakeCliTelethonClient(dialogs=[])
    await _setup_warm_harness(harness, {"+70000000001": client})

    # No snapshot on record for this phone, whatever its entity cache holds.
    assert await db.repos.dialog_cache.get_cached_at("+70000000001") is None

    await harness.pool.warm_all_dialogs(skip_already_swept=True)
    assert _reads(client) == 1


def test_startup_opts_into_the_skip_but_the_scheduler_does_not():
    """Wiring guard: only the startup call passes skip_already_swept.

    The skip is what stops the warm-up re-running on every restart, so bootstrap
    must opt in — and the scheduler must not, or the periodic refresh silently
    becomes a no-op (#1043/#1330).
    """
    import inspect

    from tg_agent.runtime import bootstrap
    from tg_agent.scheduler import service as scheduler_service

    bootstrap_src = inspect.getsource(bootstrap)
    assert "warm_all_dialogs(skip_already_swept=True)" in bootstrap_src

    scheduler_src = inspect.getsource(scheduler_service)
    assert "skip_already_swept" not in scheduler_src


@pytest.mark.anyio
async def test_periodic_warm_never_skips_even_with_a_fresh_snapshot(
    real_pool_harness_factory, monkeypatch, db
):
    """The scheduled refresh must sweep unconditionally (#1043).

    The periodic job exists to re-warm a long-lived worker's stale entity cache
    and to pick up newly joined channels. If it honoured the startup skip, the
    refresh would become a permanent no-op for every account that has a cached
    snapshot — silently disabling the very job that keeps routing current. Only
    the startup call passes skip_already_swept.
    """
    monkeypatch.setattr("tg_agent.telegram.pool_dialogs.WARM_STAGGER_DELAY_SEC", 0.0)

    harness = real_pool_harness_factory()
    client = FakeCliTelethonClient(dialogs=[])
    await _setup_warm_harness(harness, {"+70000000001": client})

    await db.repos.dialog_cache.replace_dialogs(
        "+70000000001",
        [{"channel_id": -100777, "channel_type": "channel", "title": "Known"}],
    )
    # Startup would skip this phone ...
    await harness.pool.warm_all_dialogs(skip_already_swept=True)
    assert _reads(client) == 0

    # ... but the periodic job (default args, as the scheduler calls it) must not.
    await harness.pool.warm_all_dialogs()
    assert _reads(client) == 1


@pytest.mark.anyio
async def test_warm_runs_again_after_a_partial_sweep(real_pool_harness_factory, monkeypatch, db):
    """A truncated sweep must not count as a finished one.

    upsert_dialogs deliberately keeps the previous cached_at (#1360/#1347), so a
    fragment written over an old snapshot stays stale — and the warm-up must
    still run instead of treating the incomplete rows as a done sweep.
    """
    monkeypatch.setattr("tg_agent.telegram.pool_dialogs.WARM_STAGGER_DELAY_SEC", 0.0)

    harness = real_pool_harness_factory()
    client = FakeCliTelethonClient(dialogs=[])
    await _setup_warm_harness(harness, {"+70000000001": client})

    # An OLD snapshot, then a partial walk that reaches only one new dialog.
    await db.execute_write(
        "INSERT INTO dialog_cache (phone, dialog_id, title, channel_type, cached_at) "
        "VALUES (?, ?, ?, ?, ?)",
        ("+70000000001", -100777, "A", "channel", "2026-01-01T00:00:00+00:00"),
    )
    await db.repos.dialog_cache.upsert_dialogs(
        "+70000000001", [{"channel_id": -100778, "channel_type": "channel", "title": "B"}]
    )

    await harness.pool.warm_all_dialogs(skip_already_swept=True)
    assert _reads(client) == 1


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("age", "swept_again"),
    [(timedelta(hours=2), False), (timedelta(hours=25), True)],
    ids=["two-hours-old", "a-day-old"],
)
async def test_startup_skips_a_completed_sweep_until_it_is_a_day_old(
    real_pool_harness_factory, monkeypatch, db, age, swept_again
):
    """A restart hours after the last completed sweep must not sweep again.

    The startup skip used the dialog cache's own staleness TTL (one hour), so
    every restart later than that re-read the whole dialog list of every
    account — about 24 pages on a large one — for a refresh the periodic job
    already owns. A completed sweep counts as fresh at startup for as long as
    that job waits between sweeps; older than that, it is swept again.
    """
    monkeypatch.setattr("tg_agent.telegram.pool_dialogs.WARM_STAGGER_DELAY_SEC", 0.0)

    harness = real_pool_harness_factory()
    client = FakeCliTelethonClient(dialogs=[])
    await _setup_warm_harness(harness, {"+70000000001": client})

    swept_at = datetime.now(timezone.utc) - age
    await db.execute_write(
        "INSERT INTO dialog_cache (phone, dialog_id, title, channel_type, cached_at) "
        "VALUES (?, ?, ?, ?, ?)",
        ("+70000000001", -100777, "A", "channel", swept_at.strftime("%Y-%m-%dT%H:%M:%S+00:00")),
    )

    await harness.pool.warm_all_dialogs(skip_already_swept=True)

    assert _reads(client) == (1 if swept_again else 0)
    if not swept_again:
        # The skip keeps what the sweep would have built: the warm flag and the
        # channel->phone map, replayed from the cache.
        assert harness.pool.is_dialogs_fetched("+70000000001")
        assert harness.pool._channel_phone_map.get(-100777) == "+70000000001"


def _dialog_message() -> SimpleNamespace:
    return SimpleNamespace(id=7, date=datetime(2026, 1, 1, tzinfo=timezone.utc))


def _channel_dialog(channel_id: int, title: str = "Chan") -> SimpleNamespace:
    return SimpleNamespace(
        entity=make_channel_entity(channel_id, title=title),
        title=title,
        is_channel=True,
        is_group=False,
        is_user=False,
        message=_dialog_message(),
    )


def _dm_dialog(user_id: int, title: str = "Ann") -> SimpleNamespace:
    entity = SimpleNamespace(id=user_id, first_name=title, last_name="", username=None, bot=False)
    return SimpleNamespace(
        entity=entity, title=title, is_channel=False, is_group=False, is_user=True, message=_dialog_message()
    )


@pytest.mark.anyio
async def test_startup_sweep_leaves_a_fresh_snapshot_and_makes_the_next_start_skip(
    real_pool_harness_factory, monkeypatch, db
):
    """The warm-up's own sweep is what the startup skip reads (#2000).

    The warm-up used to read the list without writing it anywhere, so the skip —
    which reads the stored snapshot — never fired and every restart re-read every
    account. One sweep now leaves the snapshot, maps its channels, and the next
    start reads nothing.
    """
    monkeypatch.setattr("tg_agent.telegram.pool_dialogs.WARM_STAGGER_DELAY_SEC", 0.0)
    harness = real_pool_harness_factory()
    phone = "+70000000001"
    client = FakeCliTelethonClient(
        iter_dialogs_factory=_stream(_channel_dialog(4242, "Known"), _dm_dialog(555001, "Ann"))
    )
    await _setup_warm_harness(harness, {phone: client})

    await harness.pool.warm_all_dialogs(skip_already_swept=True)

    rows = await db.repos.dialog_cache.list_dialogs(phone)
    assert [(row["channel_id"], row["channel_type"]) for row in rows] == [
        (4242, "channel"),
        (555001, "dm"),
    ]
    swept_at = await db.repos.dialog_cache.get_cached_at(phone)
    assert swept_at is not None and datetime.now(timezone.utc) - swept_at < timedelta(minutes=1)
    assert harness.pool._channel_phone_map.get(4242) == phone
    assert 555001 not in harness.pool._channel_phone_map

    # A restart within the day: the same call reads nothing.
    await harness.pool.warm_all_dialogs(skip_already_swept=True)
    assert _reads(client) == 1


@pytest.mark.anyio
async def test_startup_incomplete_sweep_is_not_a_sweep(
    real_pool_harness_factory, monkeypatch, caplog
):
    """A sweep that stopped early must not read as done: nothing says "warmed",
    the line says why, and the account is not marked warm."""
    from tg_agent.telegram.pool_dialogs import DialogFetchResult

    monkeypatch.setattr("tg_agent.telegram.pool_dialogs.WARM_STAGGER_DELAY_SEC", 0.0)
    harness = real_pool_harness_factory()
    client = FakeCliTelethonClient(dialogs=[])
    await _setup_warm_harness(harness, {"+70000000001": client})

    async def _cut_short(phone, *args, **kwargs):
        return DialogFetchResult([{"channel_id": 1, "title": "A", "channel_type": "channel"}], partial=True)

    monkeypatch.setattr(harness.pool, "get_dialogs_for_phone", _cut_short)

    with caplog.at_level("WARNING", logger="tg_agent.telegram.pool_dialogs"):
        await harness.pool.warm_all_dialogs()

    assert not [r.getMessage() for r in caplog.records if "warmed" in r.getMessage()]
    incomplete = [r.getMessage() for r in caplog.records if "incomplete" in r.getMessage()]
    assert incomplete and "+70000000001" in incomplete[0]
    assert not harness.pool.is_dialogs_fetched("+70000000001")


class _FakeGatewayRelay:
    """Minimal RelayConnection double: serves the ``status`` op, records calls."""

    def __init__(self, accounts: list[dict] | Exception):
        self._accounts = accounts
        self.status_calls = 0

    async def call(self, op: str, **_fields):
        assert op == "status"
        self.status_calls += 1
        if isinstance(self._accounts, Exception):
            raise self._accounts
        return {"accounts": self._accounts}


@pytest.mark.anyio
async def test_warm_skips_accounts_the_gateway_holds_flooded(
    real_pool_harness_factory, monkeypatch, caplog
):
    """#1847: a relayed pool's local DB can be blind to windows the gateway
    earned before this process started. The startup sweep must ask the owner
    and skip such accounts instead of re-earning the wait on real RPCs."""
    import logging

    monkeypatch.setattr("tg_agent.telegram.pool_dialogs.WARM_STAGGER_DELAY_SEC", 0.0)
    harness = real_pool_harness_factory()
    flooded = FakeCliTelethonClient(dialogs=[])
    ok = FakeCliTelethonClient(dialogs=[])

    await _setup_warm_harness(
        harness,
        {
            "+70000000001": flooded,
            "+70000000002": ok,
        },
    )
    soon = datetime.now(timezone.utc).timestamp() + 6 * 3600
    relay = _FakeGatewayRelay([
        {"phone": "+70000000001", "flood_until": soon, "family_floods": {}},
        {"phone": "+70000000002", "flood_until": None, "family_floods": {}},
    ])
    harness.pool._relay = relay

    with caplog.at_level(logging.INFO, logger="tg_agent.telegram.pool_dialogs"):
        await harness.pool.warm_all_dialogs()

    assert _reads(flooded) == 0
    assert _reads(ok) == 1
    assert "session owner holds flood windows" in caplog.text


@pytest.mark.anyio
async def test_warm_skips_gateway_dialogs_family_flood_but_not_resolve(
    real_pool_harness_factory, monkeypatch
):
    """The gateway filter obeys the same family rule as the local one (#1832):
    the sweep's own family blocks, an unrelated read family must not."""
    monkeypatch.setattr("tg_agent.telegram.pool_dialogs.WARM_STAGGER_DELAY_SEC", 0.0)
    harness = real_pool_harness_factory()
    dialogs_flooded = FakeCliTelethonClient(dialogs=[])
    resolve_flooded = FakeCliTelethonClient(dialogs=[])

    await _setup_warm_harness(
        harness,
        {
            "+70000000001": dialogs_flooded,
            "+70000000002": resolve_flooded,
        },
    )
    soon = datetime.now(timezone.utc).timestamp() + 6 * 3600
    harness.pool._relay = _FakeGatewayRelay([
        {"phone": "+70000000001", "flood_until": None, "family_floods": {"dialogs": soon}},
        {"phone": "+70000000002", "flood_until": None, "family_floods": {"resolve": soon}},
    ])

    await harness.pool.warm_all_dialogs()

    assert _reads(dialogs_flooded) == 0
    assert _reads(resolve_flooded) == 1


@pytest.mark.anyio
async def test_warm_proceeds_when_the_gateway_status_fails(
    real_pool_harness_factory, monkeypatch
):
    """A broken relay must not block the sweep: fall back to local knowledge."""
    monkeypatch.setattr("tg_agent.telegram.pool_dialogs.WARM_STAGGER_DELAY_SEC", 0.0)
    harness = real_pool_harness_factory()
    client = FakeCliTelethonClient(dialogs=[])
    await _setup_warm_harness(harness, {"+70000000001": client})
    harness.pool._relay = _FakeGatewayRelay(ConnectionError("gateway gone"))

    await harness.pool.warm_all_dialogs()

    assert _reads(client) == 1


@pytest.mark.anyio
async def test_report_flood_records_the_causing_request(real_pool_harness_factory):
    """#1847 diagnostics: the account-wide flood remembers which RPC earned it,
    forgets it when the window expires or the flood is cleared."""
    harness = real_pool_harness_factory()
    await harness.add_account("+71234567890", session_string="session1", is_primary=True)

    assert harness.pool.flood_cause("+71234567890") is None
    await harness.pool.report_flood(
        "+71234567890", 3600, rpc="SendMessageRequest", operation="dialogs_send"
    )
    assert harness.pool.flood_cause("+71234567890") == "SendMessageRequest, dialogs_send"

    # A shorter, newer flood does not overwrite the longer window's cause.
    await harness.pool.report_flood("+71234567890", 30, rpc="SmallRequest")
    assert harness.pool.flood_cause("+71234567890") == "SendMessageRequest, dialogs_send"

    await harness.pool.clear_flood("+71234567890")
    assert harness.pool.flood_cause("+71234567890") is None


@pytest.mark.anyio
async def test_all_flooded_error_lists_per_account_windows(real_pool_harness_factory):
    """#1847: the pool-exhausted error carries one line per blocked account with
    its window and what blocks it; the aggregate first line stays unchanged."""
    from tg_agent.telegram.collector_types import AllCollectionClientsFloodedError

    harness = real_pool_harness_factory()
    harness.queue_cli_client(phone="+70000000002", client=FakeCliTelethonClient())
    await harness.add_account("+70000000002", session_string="s2", is_primary=True)
    await harness.initialize_connected_accounts()
    now = datetime.now(timezone.utc)
    await harness.db.update_account_flood("+70000000002", now + timedelta(hours=6))
    await harness.pool.report_family_flood("+70000000002", 120, "history")

    availability = await harness.pool.get_stats_availability()
    assert availability.state == "all_flooded"
    assert availability.accounts, "per-account rows must be populated"

    error = AllCollectionClientsFloodedError(
        cast(int, availability.retry_after_sec),
        cast(datetime, availability.next_available_at_utc),
        accounts=availability.accounts,
    )
    message = str(error)
    assert message.startswith("All active clients are flood-waited until ")
    assert "Per-account flood windows (#1847):" in message
    assert "+70000000002: until " in message
    assert "account-wide" in message
    assert "family: history" in message
