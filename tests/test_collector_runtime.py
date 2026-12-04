from __future__ import annotations

from datetime import datetime, timezone
from types import SimpleNamespace
from typing import Any, cast

import pytest
from telethon.errors import FloodWaitError
from telethon.tl.types import InputPeerChannel, PeerChannel
from telethon_floodgate import UsernameResolveRateLimitedError

from tests.helpers import AsyncIterMessages, FakeCliTelethonClient
from tg_agent.config import SchedulerConfig
from tg_agent.models import Channel
from tg_agent.telegram.collector import Collector


def _resolved_channel_entity(channel_id: int, username: str | None = None):
    return SimpleNamespace(
        id=channel_id,
        username=username,
        title="Runtime Channel",
        broadcast=True,
        megagroup=False,
        gigagroup=False,
        forum=False,
        monoforum=False,
        scam=False,
        fake=False,
        restricted=False,
    )


def _message(msg_id: int, text: str = "msg"):
    return SimpleNamespace(
        id=msg_id,
        text=text,
        message=text,
        date=datetime.now(timezone.utc),
        media=None,
        sender=SimpleNamespace(first_name="First", last_name="Last"),
        sender_id=None,
        forwards=5,
        views=100,
        reactions=SimpleNamespace(results=[SimpleNamespace(count=10)]),
    )


@pytest.mark.anyio
async def test_collect_single_channel_retries_on_flood_with_second_account(
    db,
    real_pool_harness_factory,
):
    await db.add_channel(Channel(channel_id=123, title="Ch", username="ch"))
    channel = (await db.get_channels())[0]

    async def _flood_iter(*args, **kwargs):
        err = FloodWaitError(request=None, capture=0)
        err.seconds = 5
        raise err
        yield

    harness = real_pool_harness_factory()
    harness.queue_cli_client(
        phone="+7001",
        client=FakeCliTelethonClient(
            entity_resolver=lambda _peer: _resolved_channel_entity(123, "ch"),
            iter_messages_factory=_flood_iter,
        ),
    )
    harness.queue_cli_client(
        phone="+7002",
        client=FakeCliTelethonClient(
            entity_resolver=lambda _peer: _resolved_channel_entity(123, "ch"),
            iter_messages_factory=lambda *args, **kwargs: AsyncIterMessages([_message(11)]),
        ),
    )
    await harness.add_account("+7001", session_string="session-a", is_primary=True)
    await harness.add_account("+7002", session_string="session-b")
    await harness.initialize_connected_accounts()

    collector = Collector(harness.pool, db, SchedulerConfig())
    collected = await collector.collect_single_channel(channel)

    assert collected == 1
    accounts = await db.get_accounts()
    flooded = next(account for account in accounts if account.phone == "+7001")
    # #1832: the history-stream flood scopes to the family; the account-wide
    # write timer stays unset so publishing from this account keeps working.
    assert flooded.flood_wait_until is None
    family_floods = await harness.db.repos.accounts.list_active_family_floods(
        phone="+7001"
    )
    assert "+7001" in family_floods and "history" in family_floods["+7001"]


@pytest.mark.anyio
async def test_collect_single_channel_persists_sender_identity(db, real_pool_harness_factory):
    await db.add_channel(Channel(channel_id=123, title="Ch", username="ch"))
    channel = (await db.get_channels())[0]
    msg = _message(11, "identity")
    msg.sender_id = 77
    msg.sender = SimpleNamespace(
        id=77,
        first_name="Ivan",
        last_name="Petrov",
        username="@ivanp",
    )

    harness = real_pool_harness_factory()
    harness.queue_cli_client(
        phone="+7000",
        client=FakeCliTelethonClient(
            entity_resolver=lambda _peer: _resolved_channel_entity(123, "ch"),
            iter_messages_factory=lambda *args, **kwargs: AsyncIterMessages([msg]),
        ),
    )
    await harness.add_account("+7000", session_string="session-identity", is_primary=True)
    await harness.initialize_connected_accounts()

    collector = Collector(harness.pool, db, SchedulerConfig())
    collected = await collector.collect_single_channel(channel, force=True)

    assert collected == 1
    messages, total = await db.search_messages(channel_id=123)
    assert total == 1
    assert messages[0].sender_id == 77
    assert messages[0].sender_name == "Ivan Petrov"
    assert messages[0].sender_first_name == "Ivan"
    assert messages[0].sender_last_name == "Petrov"
    assert messages[0].sender_username == "ivanp"


@pytest.mark.anyio
async def test_collect_channel_stats_uses_transport_session_and_persists_stats(
    db,
    real_pool_harness_factory,
):
    await db.add_channel(Channel(channel_id=-100123, title="Test", username="test_chan"))
    channel = (await db.get_channels())[0]

    entity = _resolved_channel_entity(-100123, "test_chan")
    full = SimpleNamespace(full_chat=SimpleNamespace(participants_count=5000))
    messages = [_message(1), _message(2), _message(3)]

    def _invoke(request):
        return full

    harness = real_pool_harness_factory()
    harness.queue_cli_client(
        phone="+7000",
        client=FakeCliTelethonClient(
            entity_resolver=lambda _peer: entity,
            invoke_side_effect=_invoke,
            iter_messages_factory=lambda *args, **kwargs: AsyncIterMessages(messages),
        ),
    )
    await harness.add_account("+7000", session_string="session-stats", is_primary=True)
    await harness.initialize_connected_accounts()

    collector = Collector(harness.pool, db, SchedulerConfig())
    stats = await collector.collect_channel_stats(channel)

    assert stats is not None
    assert stats.subscriber_count == 5000
    assert stats.avg_views == 100.0
    assert stats.avg_forwards == 5.0
    assert stats.avg_reactions == 10.0

    saved = await db.get_channel_stats(-100123)
    assert len(saved) == 1
    assert saved[0].subscriber_count == 5000


def _resolved_bot_entity(user_id: int, username: str | None = None):
    """A Telegram User entity (bot) — no ``title`` attribute."""
    return SimpleNamespace(
        id=user_id,
        username=username,
        first_name="BotUser",
        last_name=None,
        bot=True,
    )


@pytest.mark.anyio
async def test_collect_channel_stats_deactivates_bot_channel(
    db,
    real_pool_harness_factory,
):
    """A channel whose username resolves to a bot (User entity without ``title``)
    must be deactivated and typed as ``'bot'`` instead of silently failing
    on every stats run forever.
    """
    await db.add_channel(Channel(channel_id=-100999, title="Bot Channel", username="some_bot"))
    channel = (await db.get_channels())[0]

    entity = _resolved_bot_entity(-100999, "some_bot")

    harness = real_pool_harness_factory()
    harness.queue_cli_client(
        phone="+7000",
        client=FakeCliTelethonClient(
            entity_resolver=lambda _peer: entity,
        ),
    )
    await harness.add_account("+7000", session_string="session-bot-test", is_primary=True)
    await harness.initialize_connected_accounts()

    collector = Collector(harness.pool, db, SchedulerConfig())
    result = await collector.collect_channel_stats(channel)

    # Stats must not be collected for a bot
    assert result is None

    # Channel must be deactivated — not left in eternal "no stats" limbo
    updated = (await db.get_channels())[0]
    assert updated.is_active is False

    # Channel type must be explicitly 'bot' for visibility in UI/CLI
    assert updated.channel_type == "bot"

    # No stats row should exist for a bot
    saved = await db.get_channel_stats(-100999)
    assert len(saved) == 0


@pytest.mark.anyio
async def test_collect_channel_stats_deactivates_dm_user_channel(
    db,
    real_pool_harness_factory,
):
    """A channel whose ID resolves to a regular user (not a bot) must be
    deactivated and typed as ``'dm'`` — whatever Telegram returns.
    """
    await db.add_channel(Channel(channel_id=-100998, title="DM Channel"))
    channel = (await db.get_channels())[0]

    user_entity = SimpleNamespace(
        id=-100998,
        username=None,
        first_name="Plain",
        last_name="User",
        bot=False,  # not a bot — just a regular user
    )

    harness = real_pool_harness_factory()
    harness.queue_cli_client(
        phone="+7000",
        client=FakeCliTelethonClient(
            entity_resolver=lambda _peer: user_entity,
        ),
    )
    await harness.add_account("+7000", session_string="session-dm-test", is_primary=True)
    await harness.initialize_connected_accounts()

    collector = Collector(harness.pool, db, SchedulerConfig())
    result = await collector.collect_channel_stats(channel)

    assert result is None

    updated = (await db.get_channels())[0]
    assert updated.is_active is False
    assert updated.channel_type == "dm"

    saved = await db.get_channel_stats(-100998)
    assert len(saved) == 0


@pytest.mark.anyio
async def test_collect_channel_stats_warms_cache_for_uncached_numeric_id(
    db,
    real_pool_harness_factory,
):
    """A channel without username whose numeric id is missing from the cold
    entity cache (StringSession lost it across restart) must warm the dialog
    cache once and retry — not fail forever on "Could not find the input
    entity" and keep the channel re-entering stats payloads (#794 regression).
    """
    await db.add_channel(Channel(channel_id=-100777, title="Uncached"))
    channel = (await db.get_channels())[0]

    entity = _resolved_channel_entity(-100777)
    full = SimpleNamespace(full_chat=SimpleNamespace(participants_count=4200))
    messages = [_message(1), _message(2)]

    # Cold cache: first resolve raises like Telethon does on a cache miss;
    # after warm_dialog_cache() (get_dialogs) the retry succeeds.
    calls = {"n": 0}

    def _resolver(_peer):
        calls["n"] += 1
        if calls["n"] == 1:
            raise ValueError(
                "Could not find the input entity for PeerChannel(channel_id=-100777)"
            )
        return entity

    harness = real_pool_harness_factory()
    harness.queue_cli_client(
        phone="+7000",
        client=FakeCliTelethonClient(
            entity_resolver=_resolver,
            invoke_side_effect=lambda request: full,
            iter_messages_factory=lambda *a, **k: AsyncIterMessages(messages),
        ),
    )
    await harness.add_account("+7000", session_string="session-warm", is_primary=True)
    await harness.initialize_connected_accounts()

    collector = Collector(harness.pool, db, SchedulerConfig())
    stats = await collector.collect_channel_stats(channel)

    # Warm-then-retry: resolve called exactly twice (1st raises on cache miss,
    # 2nd succeeds after warm_dialog_cache()).
    assert calls["n"] == 2
    assert stats is not None
    assert stats.subscriber_count == 4200

    updated = (await db.get_channels())[0]
    assert updated.is_active is True

    saved = await db.get_channel_stats(-100777)
    assert len(saved) == 1


@pytest.mark.anyio
async def test_collect_channel_stats_marks_unresolvable_numeric_id_for_review(
    db,
    real_pool_harness_factory,
):
    """A channel without username that cannot be resolved is kept active and
    marked for review rather than silently discarded (#1348).
    """
    await db.add_channel(Channel(channel_id=-100666, title="Ghost"))
    channel = (await db.get_channels())[0]

    def _resolver(_peer):
        raise ValueError(
            "Could not find the input entity for PeerChannel(channel_id=-100666)"
        )

    harness = real_pool_harness_factory()
    harness.queue_cli_client(
        phone="+7000",
        client=FakeCliTelethonClient(entity_resolver=_resolver),
    )
    await harness.add_account("+7000", session_string="session-ghost", is_primary=True)
    await harness.initialize_connected_accounts()

    collector = Collector(harness.pool, db, SchedulerConfig())
    result = await collector.collect_channel_stats(channel)

    assert result is None

    updated = (await db.get_channels())[0]
    assert updated.is_active is True
    assert updated.needs_review is True
    assert updated.review_reason == "stats_entity_unresolved"

    saved = await db.get_channel_stats(-100666)
    assert len(saved) == 0


@pytest.mark.anyio
async def test_collect_channel_stats_marks_username_fallback_failure_for_review(
    db,
    real_pool_harness_factory,
):
    """When username and numeric-id resolution fail, keep the channel active
    and mark it for review rather than silently discarding it (#1348).
    """
    await db.add_channel(Channel(channel_id=-100555, title="Stale", username="old_name"))
    channel = (await db.get_channels())[0]

    def _resolver_username(_peer):
        # First call: resolve username → raise UsernameNotOccupiedError
        raise ValueError("No user has \"old_name\" as username")

    def _resolver_fallback(_peer):
        # Second call: resolve PeerChannel → also fail
        raise ValueError("Could not find the input entity for PeerChannel(channel_id=-100555)")

    harness = real_pool_harness_factory()
    harness.queue_cli_client(
        phone="+7000",
        client=FakeCliTelethonClient(
            entity_resolver=_resolver_username,
            input_entity_resolver=_resolver_fallback,
        ),
    )
    await harness.add_account("+7000", session_string="session-stale", is_primary=True)
    await harness.initialize_connected_accounts()

    collector = Collector(harness.pool, db, SchedulerConfig())
    result = await collector.collect_channel_stats(channel)

    assert result is None

    updated = (await db.get_channels())[0]
    assert updated.is_active is True
    assert updated.needs_review is True
    assert updated.review_reason == "stats_entity_unresolved"

    saved = await db.get_channel_stats(-100555)
    assert len(saved) == 0


@pytest.mark.anyio
async def test_collect_channel_stats_transient_error_skips_without_deactivation(
    db,
    real_pool_harness_factory,
):
    """A transient failure (timeout, connection drop — anything that is not a
    ValueError/TypeError entity miss) must skip the stats run WITHOUT
    deactivating the channel (#815 review follow-up): the channel is valid,
    only this attempt failed.
    """
    await db.add_channel(Channel(channel_id=-100777, title="Flaky"))
    channel = (await db.get_channels())[0]

    def _resolver(_peer):
        raise RuntimeError("connection reset mid-request")

    harness = real_pool_harness_factory()
    harness.queue_cli_client(
        phone="+7000",
        client=FakeCliTelethonClient(entity_resolver=_resolver),
    )
    await harness.add_account("+7000", session_string="session-flaky", is_primary=True)
    await harness.initialize_connected_accounts()

    collector = Collector(harness.pool, db, SchedulerConfig())
    result = await collector.collect_channel_stats(channel)

    assert result is None

    updated = (await db.get_channels())[0]
    assert updated.is_active is True

    saved = await db.get_channel_stats(-100777)
    assert len(saved) == 0


def _username_lookups(client) -> list:
    """Calls that looked a channel up by its username (a str argument)."""
    calls = [*client.get_input_entity.await_args_list, *client.get_entity.await_args_list]
    return [call for call in calls if call.args and isinstance(call.args[0], str)]


async def _pool_flooded_on_lookups(harness_factory, cached):
    """Two connected accounts, both under a Telegram flood on username lookups only (#1879)."""
    harness = harness_factory()
    clients = []
    for phone in ("+7001", "+7002"):
        client = FakeCliTelethonClient(
            entity_resolver=lambda _peer: _resolved_channel_entity(123, "ch"),
            iter_messages_factory=lambda *args, **kwargs: AsyncIterMessages([_message(11)]),
        )
        # Telethon's local entity cache: the transport session reads client.session.
        cast(Any, client).session = SimpleNamespace(get_input_entity=cached)
        harness.queue_cli_client(phone=phone, client=client)
        clients.append(client)
    await harness.add_account("+7001", session_string="session-a", is_primary=True)
    await harness.add_account("+7002", session_string="session-b")
    await harness.initialize_connected_accounts()
    for phone in ("+7001", "+7002"):
        await harness.pool.report_family_flood(phone, 3600, "resolve")
    return harness, clients


@pytest.mark.anyio
async def test_lookup_flood_on_every_account_still_collects_a_channel_with_a_known_key(
    db, real_pool_harness_factory
):
    """#1879: a flood on username lookups alone kept every account out of collection
    and looped the queue on 'no active connected clients'. A cached key needs no
    lookup: the channel is collected, and no lookup is sent."""
    await db.add_channel(Channel(channel_id=123, title="Ch", username="ch"))
    channel = (await db.get_channels())[0]

    def _cached(peer):
        if isinstance(peer, PeerChannel) and peer.channel_id == 123:
            return InputPeerChannel(channel_id=123, access_hash=5)
        raise ValueError("not cached")

    harness, clients = await _pool_flooded_on_lookups(real_pool_harness_factory, _cached)
    collector = Collector(harness.pool, db, SchedulerConfig())

    assert await collector.collect_single_channel(channel) == 1
    assert [call for client in clients for call in _username_lookups(client)] == []


@pytest.mark.anyio
async def test_lookup_flood_on_every_account_defers_a_channel_without_a_key(
    db, real_pool_harness_factory
):
    """#1879: without a cached key the channel waits for the first account that can
    look it up again — no lookup on the flooded accounts, no 'no clients' loop."""
    await db.add_channel(Channel(channel_id=123, title="Ch", username="ch"))
    channel = (await db.get_channels())[0]

    def _not_cached(_peer):
        raise ValueError("not cached")

    harness, clients = await _pool_flooded_on_lookups(real_pool_harness_factory, _not_cached)
    collector = Collector(harness.pool, db, SchedulerConfig())

    with pytest.raises(UsernameResolveRateLimitedError) as exc_info:
        await collector.collect_single_channel(channel)

    # The retry waits for the earliest lookup flood to end (an hour here).
    assert exc_info.value.retry_after_sec > 3000
    assert [call for client in clients for call in _username_lookups(client)] == []


@pytest.mark.anyio
async def test_sustained_history_cap_delays_collection_without_dropping_it(
    db, real_pool_harness_factory, monkeypatch
):
    """#2005: a pass under a full sustained history hour still completes.

    Cap of four history ops per account-hour.  The first pass is first-run:
    its precheck sample stream and the main stream spend two slots (the gate
    is installed after initialize_connected_accounts, so connect-time traffic
    never touches it).  The window is then filled to the cap by hand, and the
    second pass — no longer first-run, so no precheck — must wait for its main
    stream slot BEFORE stream_messages (the stream.py hoist): no gate sleep
    inside the main stream, and message 12 still lands (delayed, never
    refused, nothing dropped).  Before the fix the second pass raised
    TelegramRateLimitedError (task defer = skip).
    """
    from dataclasses import replace

    from telethon_floodgate import TelegramRateLimitGate

    from tests.helpers import AsyncIterEmpty
    from tg_agent.telegram.backends import TelegramTransportSession
    from tg_agent.telegram.client_pool import HISTORY_CALIBRATED_SPEC

    await db.add_channel(Channel(channel_id=123, title="Ch", username="ch"))
    channel = (await db.get_channels())[0]

    # Pages are keyed by min_id: the cross-channel precheck samples with no
    # min_id (served nothing), the first incremental pass streams from 0
    # (message 11), the post-wait pass streams from 11 (message 12).  The
    # delay ledger is snapshotted when the main stream's page is served: with
    # the stream.py hoist every gate sleep of the pass happened before it.
    served_pages = {"precheck": False, "main_first": False, "main_second": False}
    delays_at_main: dict[str, int] = {}

    def _iter_factory(*args, **kwargs):
        min_id = kwargs.get("min_id")
        if min_id is None:
            served_pages["precheck"] = True
            return AsyncIterEmpty()
        if min_id < 11:
            served_pages["main_first"] = True
            delays_at_main["first"] = len(delays)
            return AsyncIterMessages([_message(11)])
        served_pages["main_second"] = True
        delays_at_main["second"] = len(delays)
        return AsyncIterMessages([_message(12)])

    class _GateClock:
        def __init__(self) -> None:
            self.now = 1000.0

        def __call__(self) -> float:
            return self.now

    clock = _GateClock()
    delays: list[float] = []

    async def _advancing_sleep(delay: float) -> None:
        delays.append(delay)
        clock.now += delay

    harness = real_pool_harness_factory()
    harness.queue_cli_client(
        phone="+7001",
        client=FakeCliTelethonClient(
            entity_resolver=lambda _peer: _resolved_channel_entity(123, "ch"),
            iter_messages_factory=_iter_factory,
        ),
    )
    # Patch BEFORE account init: sessions created at connect-time capture the
    # sleeper in their constructor, and a session with the real asyncio.sleep
    # would spend wall-clock minutes inside the sustained wait.
    monkeypatch.setattr(TelegramTransportSession, "gate_wait_sleep", _advancing_sleep)
    await harness.add_account("+7001", session_string="session-a", is_primary=True)
    await harness.initialize_connected_accounts()

    gate = TelegramRateLimitGate(
        category_limits={
            "history": replace(
                HISTORY_CALIBRATED_SPEC, sustained_max_calls=4, sustained_window_sec=3600.0
            )
        },
        time_func=clock,
        jitter_func=lambda low, high: 0.0,
    )
    harness.pool._rate_limit_gate = gate

    collector = Collector(harness.pool, db, SchedulerConfig())
    got1 = await collector.collect_single_channel(channel)
    assert got1 == 1
    assert delays == [], "an open hour window never waits"
    assert served_pages["precheck"], "the precheck sample is still requested"

    # Fill the hour by hand: two more slots (precheck + main of the first
    # pass are already spent), so the second pass's main stream is over cap.
    for _ in range(2):
        assert gate.try_acquire("+7001", "history") == 0.0

    # Fresh row: the first pass advanced last_collected_id to 11 in the DB.
    channel = (await db.get_channels())[0]
    got2 = await collector.collect_single_channel(channel)
    assert got2 == 1
    assert delays, "the sustained hit must delay the second pass, not skip it"
    assert sum(delays) >= 3600.0, "the wait covers the sustained hour"
    assert served_pages["main_second"], "the post-wait pass streamed its page"
    assert delays_at_main["second"] == len(delays), (
        "every gate sleep of the pass happened before stream_messages — "
        "deleting the stream.py hoist parks the wait inside the stream"
    )

    stored = await db.repos.messages.get_messages_by_channel_message_ids(
        [(123, 11), (123, 12)]
    )
    assert {msg.message_id for msg in stored} == {11, 12}, "no request is dropped"


@pytest.mark.anyio
async def test_first_run_precheck_waits_for_the_sustained_slot_before_its_timer(
    db, real_pool_harness_factory, monkeypatch
):
    """#2005 review: the first-run precheck waits AHEAD of its 60s timer.

    Under a full sustained hour the precheck stream must not sleep inside
    ``run_with_flood_wait(timeout=60)``: the timer would skip the precheck for
    good, the main stream would still advance last_collected_id, and the
    channel would never be first-run again — cross_channel_spam never
    evaluated (a dropped request, which #2005 rules out).  The wait belongs
    before the timer starts; the sample is still requested.
    """
    from dataclasses import replace

    from telethon_floodgate import TelegramRateLimitGate

    from tests.helpers import AsyncIterEmpty
    from tg_agent.telegram.backends import TelegramTransportSession
    from tg_agent.telegram.client_pool import HISTORY_CALIBRATED_SPEC
    from tg_agent.telegram.collector import Collector

    await db.add_channel(Channel(channel_id=123, title="Ch", username="ch"))
    channel = (await db.get_channels())[0]

    served_pages = {"precheck": False, "main": False}

    def _iter_factory(*args, **kwargs):
        min_id = kwargs.get("min_id")
        if min_id is None:
            served_pages["precheck"] = True
            return AsyncIterEmpty()
        served_pages["main"] = True
        return AsyncIterMessages([_message(11)])

    class _GateClock:
        def __init__(self) -> None:
            self.now = 1000.0

        def __call__(self) -> float:
            return self.now

    clock = _GateClock()
    delays: list[float] = []
    # One sleeper for the whole test, patched BEFORE account init (sessions
    # are per-account singletons created at connect).  The precheck marker
    # flips a mode flag; a gate sleep while it is on is the bug this pins.
    mode = {"inside_precheck": False}
    inside = {"sleeps_inside": 0}

    async def _marker_sleep(delay: float) -> None:
        if mode["inside_precheck"]:
            inside["sleeps_inside"] += 1
        delays.append(delay)
        clock.now += delay

    harness = real_pool_harness_factory()
    harness.queue_cli_client(
        phone="+7001",
        client=FakeCliTelethonClient(
            entity_resolver=lambda _peer: _resolved_channel_entity(123, "ch"),
            iter_messages_factory=_iter_factory,
        ),
    )
    monkeypatch.setattr(TelegramTransportSession, "gate_wait_sleep", _marker_sleep)
    await harness.add_account("+7001", session_string="session-a", is_primary=True)
    await harness.initialize_connected_accounts()

    gate = TelegramRateLimitGate(
        category_limits={
            "history": replace(
                HISTORY_CALIBRATED_SPEC, sustained_max_calls=4, sustained_window_sec=3600.0
            )
        },
        time_func=clock,
        jitter_func=lambda low, high: 0.0,
    )
    harness.pool._rate_limit_gate = gate
    # The hour is already full before the first-run pass: its precheck must
    # wait for a slot, but outside the 60s precheck timer.
    for _ in range(4):
        assert gate.try_acquire("+7001", "history") == 0.0

    # Mark the precheck stream: a gate sleep while it runs is the bug.
    original_precheck = Collector._precheck_sample

    async def _marked_precheck(self, *args, **kwargs):
        mode["inside_precheck"] = True
        try:
            return await original_precheck(self, *args, **kwargs)
        finally:
            mode["inside_precheck"] = False

    monkeypatch.setattr(Collector, "_precheck_sample", _marked_precheck)

    collector = Collector(harness.pool, db, SchedulerConfig())
    assert await collector.collect_single_channel(channel) == 1
    assert delays, "a full sustained hour must delay the pass"
    assert served_pages["precheck"], "the precheck sample is still requested"
    assert served_pages["main"], "the pass still streamed the channel"
    assert inside["sleeps_inside"] == 0, (
        "no gate sleep inside the precheck stream — the wait belongs before "
        "its timer, or the timer skips the precheck and drops the request"
    )
