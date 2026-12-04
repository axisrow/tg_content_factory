"""Tests for AccountLeasePool flood wait logic."""

from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock

import pytest

from tg_agent.models import Account
from tg_agent.telegram.account_lease_pool import AccountLeasePool
from tg_agent.telegram.flood_scope import LOOKUP_FAMILIES


@pytest.fixture
async def pool(db):
    return AccountLeasePool(db, set())


@pytest.mark.anyio
async def test_acquire_available_skips_active_flood(db, pool):
    """Account with future flood_wait_until is not returned."""
    await db.add_account(Account(phone="+70001", session_string="s1", is_active=True))
    future = datetime.now(timezone.utc) + timedelta(hours=1)
    await db.update_account_flood("+70001", future)

    result = await pool.acquire_available({"+70001"})
    assert result is None


@pytest.mark.anyio
async def test_acquire_available_clears_expired_flood(db, pool):
    """Expired flood_wait_until is cleared from DB and account is returned."""
    await db.add_account(Account(phone="+70002", session_string="s2", is_active=True))
    past = datetime.now(timezone.utc) - timedelta(hours=1)
    await db.update_account_flood("+70002", past)

    result = await pool.acquire_available({"+70002"})

    # Account should be returned despite having a non-null flood_wait_until
    assert result is not None
    assert result.account.phone == "+70002"

    # DB value should be cleared
    accounts = await db.get_accounts()
    acc = next(a for a in accounts if a.phone == "+70002")
    assert acc.flood_wait_until is None


@pytest.mark.anyio
async def test_acquire_available_returns_non_flooded_when_one_flooded(db):
    """With two accounts, the flooded one is skipped and the other returned."""
    pool = AccountLeasePool(db, set())

    await db.add_account(Account(phone="+70003", session_string="s3", is_active=True))
    await db.add_account(Account(phone="+70004", session_string="s4", is_active=True))

    future = datetime.now(timezone.utc) + timedelta(hours=1)
    await db.update_account_flood("+70003", future)

    result = await pool.acquire_available({"+70003", "+70004"})
    assert result is not None
    assert result.account.phone == "+70004"


@pytest.mark.anyio
async def test_available_exclusive_count_skips_flooded_disconnected_and_in_use(db):
    phones = ["+70031", "+70032", "+70033", "+70034"]
    for phone in phones:
        await db.add_account(Account(phone=phone, session_string=phone, is_active=True))
    await db.update_account_flood("+70032", datetime.now(timezone.utc) + timedelta(hours=1))

    pool = AccountLeasePool(db, {"+70033"})

    count = await pool.available_exclusive_count({"+70031", "+70032", "+70033"})

    assert count == 1


@pytest.mark.anyio
async def test_is_flood_waited_returns_false_for_expired(db):
    """_is_flood_waited correctly ignores expired timestamps."""
    past = datetime.now(timezone.utc) - timedelta(seconds=1)
    account = Account(phone="+70005", session_string="s5", is_active=True, flood_wait_until=past)
    assert not AccountLeasePool._is_flood_waited(account)


@pytest.mark.anyio
async def test_is_flood_waited_returns_true_for_future(db):
    """_is_flood_waited correctly detects active flood wait."""
    future = datetime.now(timezone.utc) + timedelta(hours=1)
    account = Account(phone="+70006", session_string="s6", is_active=True, flood_wait_until=future)
    assert AccountLeasePool._is_flood_waited(account)


@pytest.mark.anyio
async def test_acquire_available_round_robin_distributes(db, pool):
    """Sequential acquire/release calls cycle through all available accounts."""
    phones = ["+71001", "+71002", "+71003"]
    for p in phones:
        await db.add_account(Account(phone=p, session_string=p, is_active=True))
    connected = set(phones)

    seen: list[str] = []
    for _ in range(4):
        lease = await pool.acquire_available(connected)
        assert lease is not None
        seen.append(lease.account.phone)
        await pool.release(lease.account.phone)

    # First three calls hit each phone exactly once.
    assert set(seen[:3]) == set(phones)
    # Fourth call wraps around to the first phone.
    assert seen[3] == seen[0]


@pytest.mark.anyio
async def test_preferred_account_goes_first_only_while_free_and_unflooded(db):
    """#1877: a username channel's own account — it holds the access hash — is
    taken first; a busy or flooded one yields to the usual rotation."""
    phones = ["+73001", "+73002", "+73003"]
    for p in phones:
        await db.add_account(Account(phone=p, session_string=p, is_active=True))
    pool = AccountLeasePool(db, set())
    connected = set(phones)

    for _ in range(3):  # the round robin would have moved on after the first lease
        lease = await pool.acquire_available(connected, prefer="+73002")
        assert lease is not None and lease.account.phone == "+73002"
        await pool.release("+73002")

    busy = AccountLeasePool(db, {"+73002"})
    lease = await busy.acquire_available(connected, prefer="+73002")
    assert lease is not None and lease.account.phone != "+73002" and not lease.shared

    await db.update_account_flood("+73002", datetime.now(timezone.utc) + timedelta(hours=1))
    lease = await pool.acquire_available(connected, prefer="+73002")
    assert lease is not None and lease.account.phone != "+73002"


@pytest.mark.anyio
async def test_round_robin_skips_in_use(db):
    """Phones already in_use are skipped by the round-robin walk."""
    phones = ["+72001", "+72002", "+72003"]
    for p in phones:
        await db.add_account(Account(phone=p, session_string=p, is_active=True))

    pool = AccountLeasePool(db, {"+72002"})
    connected = set(phones)

    lease1 = await pool.acquire_available(connected)
    assert lease1 is not None
    assert lease1.account.phone == "+72001"
    await pool.release("+72001")

    # cursor now sits at +72001; next exclusive should skip +72002 (in_use)
    # and return +72003.
    lease2 = await pool.acquire_available(connected)
    assert lease2 is not None
    assert lease2.account.phone == "+72003"


@pytest.mark.anyio
async def test_round_robin_skips_flood_waited(db, pool):
    """Flood-waited accounts are skipped during round-robin selection."""
    phones = ["+73001", "+73002", "+73003"]
    for p in phones:
        await db.add_account(Account(phone=p, session_string=p, is_active=True))

    future = datetime.now(timezone.utc) + timedelta(hours=1)
    await db.update_account_flood("+73002", future)
    connected = set(phones)

    seen: list[str] = []
    for _ in range(2):
        lease = await pool.acquire_available(connected)
        assert lease is not None
        seen.append(lease.account.phone)
        await pool.release(lease.account.phone)

    assert set(seen) == {"+73001", "+73003"}
    assert "+73002" not in seen


@pytest.mark.anyio
async def test_round_robin_skips_disconnected(db, pool):
    """Phones missing from connected_phones are skipped."""
    phones = ["+74001", "+74002", "+74003"]
    for p in phones:
        await db.add_account(Account(phone=p, session_string=p, is_active=True))

    connected = {"+74001", "+74003"}

    seen: list[str] = []
    for _ in range(2):
        lease = await pool.acquire_available(connected)
        assert lease is not None
        seen.append(lease.account.phone)
        await pool.release(lease.account.phone)

    assert set(seen) == {"+74001", "+74003"}


@pytest.mark.anyio
async def test_round_robin_survives_account_change(db, pool):
    """Cursor based on phone (not index) survives account list mutations."""
    a_id = await db.add_account(Account(phone="+75001", session_string="A", is_active=True))
    b_id = await db.add_account(Account(phone="+75002", session_string="B", is_active=True))
    c_id = await db.add_account(Account(phone="+75003", session_string="C", is_active=True))
    assert a_id and b_id and c_id

    connected = {"+75001", "+75002", "+75003"}

    lease1 = await pool.acquire_available(connected)
    assert lease1 is not None
    assert lease1.account.phone == "+75001"
    await pool.release("+75001")

    # Remove B from the DB. Cursor (last_phone="+75001") should still find A's
    # position in the new list (now [A, C]) and advance to C.
    await db.delete_account(b_id)

    lease2 = await pool.acquire_available(connected)
    assert lease2 is not None
    assert lease2.account.phone == "+75003"


@pytest.mark.anyio
async def test_cursor_unchanged_when_all_flooded(db, pool):
    """When no exclusive account is available, cursor must not advance."""
    phones = ["+76001", "+76002", "+76003"]
    for p in phones:
        await db.add_account(Account(phone=p, session_string=p, is_active=True))

    future = datetime.now(timezone.utc) + timedelta(hours=1)
    for p in phones:
        await db.update_account_flood(p, future)

    connected = set(phones)

    # All accounts flooded → exclusive returns None (no cursor advance), then
    # falls through to shared (which DOES return one, but shared also must
    # not advance the cursor).
    result = await pool.acquire_available(connected)
    # shared is allowed to return any flooded account — actually no, shared
    # also skips flood-waited; so result is None.
    assert result is None
    assert pool._last_phone is None

    # Clear flood on the middle phone. Next acquire returns it (cursor was
    # never moved, so the walk starts from index 0; +76002 is the first
    # eligible candidate).
    await db.update_account_flood("+76002", None)
    lease = await pool.acquire_available(connected)
    assert lease is not None
    assert lease.account.phone == "+76002"


@pytest.mark.anyio
async def test_shared_fallback_uses_round_robin_order(db):
    """When every account is in use, shared leases still rotate instead of preferring primary."""
    phones = ["+77001", "+77002", "+77003"]
    for p in phones:
        await db.add_account(Account(phone=p, session_string=p, is_active=True))

    pool = AccountLeasePool(db, set(phones))
    connected = set(phones)

    seen: list[str] = []
    for _ in range(4):
        lease = await pool.acquire_available(connected)
        assert lease is not None
        assert lease.shared is True
        seen.append(lease.account.phone)

    assert seen[:3] == phones
    assert seen[3] == phones[0]


@pytest.mark.anyio
async def test_mixed_flooded_leased_free_returns_only_free_exclusive(db):
    """#1029: with one flooded, one already-leased (in_use) and one free account,
    acquire_available must return the FREE one as an exclusive (non-shared) lease.
    Covers the mixed-state path the existing single-condition tests miss."""
    phones = ["+78001", "+78002", "+78003"]
    for p in phones:
        await db.add_account(Account(phone=p, session_string=p, is_active=True))

    # +78001 flooded, +78002 already leased out, +78003 free.
    await db.update_account_flood("+78001", datetime.now(timezone.utc) + timedelta(hours=1))
    pool = AccountLeasePool(db, {"+78002"})

    lease = await pool.acquire_available(set(phones))
    assert lease is not None
    assert lease.account.phone == "+78003"
    assert lease.shared is False


@pytest.mark.anyio
async def test_mixed_flood_plus_all_others_leased_falls_back_to_shared_non_flooded(db):
    """#1029: when the only free account is flooded and every non-flooded account
    is already leased, acquire_available must fall back to a SHARED lease on a
    non-flooded account — never on the flooded one. Flooded accounts are excluded
    in BOTH the exclusive and shared passes."""
    phones = ["+78101", "+78102", "+78103"]
    for p in phones:
        await db.add_account(Account(phone=p, session_string=p, is_active=True))

    # +78101 flooded (and free); +78102, +78103 leased but NOT flooded.
    await db.update_account_flood("+78101", datetime.now(timezone.utc) + timedelta(hours=1))
    pool = AccountLeasePool(db, {"+78102", "+78103"})

    lease = await pool.acquire_available(set(phones))
    assert lease is not None
    assert lease.shared is True
    # The flooded account must never be handed out, even as a shared fallback.
    assert lease.account.phone != "+78101"
    assert lease.account.phone in {"+78102", "+78103"}


@pytest.mark.anyio
async def test_all_flooded_returns_none_even_when_some_free(db):
    """#1029: if every connected account is flood-waited, acquire_available
    returns None regardless of in_use state — flood is a hard gate in both
    passes, so there is nothing to hand out."""
    phones = ["+78201", "+78202", "+78203"]
    for p in phones:
        await db.add_account(Account(phone=p, session_string=p, is_active=True))
    future = datetime.now(timezone.utc) + timedelta(hours=1)
    for p in phones:
        await db.update_account_flood(p, future)

    pool = AccountLeasePool(db, set())  # all free, but all flooded
    assert await pool.acquire_available(set(phones)) is None


@pytest.mark.anyio
async def test_lookup_flood_keeps_an_account_only_where_lookups_are_allowed(db):
    """#1879: collection may use an account flooded on username lookups only; a
    history flood keeps the account out of every pick made by this rule (the
    lookup-retry pick judges by the lookup families alone, #1889)."""
    for phone in ("+70041", "+70042"):
        await db.add_account(Account(phone=phone, session_string=phone, is_active=True))
    until = datetime.now(timezone.utc) + timedelta(hours=1)
    await db.repos.accounts.set_family_flood("+70041", "resolve", until)
    await db.repos.accounts.set_family_flood("+70042", "history", until)
    pool = AccountLeasePool(db, set())
    connected = {"+70041", "+70042"}
    lookups_allowed = frozenset({"resolve"})

    assert await pool.available_exclusive_count(connected) == 0
    assert await pool.available_exclusive_count(connected, allow_families=lookups_allowed) == 1
    assert await pool.acquire_available(connected) is None
    lease = await pool.acquire_available(connected, allow_families=lookups_allowed)
    assert lease is not None and lease.account.phone == "+70041"


@pytest.mark.anyio
async def test_availability_agrees_with_the_pick_under_family_floods(db):
    """#1879: the report said 'available' while the pick skipped family-flooded
    accounts, so collection raised 'no active connected clients' in a loop."""
    for phone in ("+70051", "+70052"):
        await db.add_account(Account(phone=phone, session_string=phone, is_active=True))
    now = datetime.now(timezone.utc)
    await db.repos.accounts.set_family_flood("+70051", "resolve", now + timedelta(hours=2))
    await db.repos.accounts.set_family_flood("+70052", "resolve", now + timedelta(hours=1))
    pool = AccountLeasePool(db, set())
    connected = {"+70051", "+70052"}

    state, retry_after_sec, earliest, rows = await pool.snapshot_stats_availability(connected)
    assert state == "all_flooded"
    assert earliest is not None and abs((earliest - (now + timedelta(hours=1))).total_seconds()) < 5
    assert retry_after_sec is not None and 3500 < retry_after_sec <= 3600
    # Per-account detail (#1847): both rows name the family that blocks them.
    assert {row[0] for row in rows} == {"+70051", "+70052"}
    assert all("family: resolve" in row[2] for row in rows)

    allowed = await pool.snapshot_stats_availability(connected, allow_families=frozenset({"resolve"}))
    assert allowed == ("available", None, None, ())


@pytest.mark.anyio
async def test_lookup_retry_pick_blocks_only_its_own_family(db):
    """#1889: the retry pick asks "can this account look up now" — a flood on an
    unrelated read family must not take an account out of that pick. Only the
    account-wide flood and the resolve family block; that is the ruler
    ``lookup_capable_phone_count`` already applies."""
    for phone in ("+70061", "+70062", "+70063"):
        await db.add_account(Account(phone=phone, session_string=phone, is_active=True))
    now = datetime.now(timezone.utc)
    await db.repos.accounts.set_family_flood("+70061", "dialogs_page", now + timedelta(hours=3))
    await db.repos.accounts.set_family_flood("+70062", "resolve", now + timedelta(hours=2))
    pool = AccountLeasePool(db, set())
    connected = {"+70061", "+70062", "+70063"}

    assert await pool.available_exclusive_count(connected, block_families=LOOKUP_FAMILIES) == 2
    lease = await pool.acquire_available(connected, block_families=LOOKUP_FAMILIES)
    assert lease is not None and lease.account.phone in {"+70061", "+70063"}
    await pool.release(lease.account.phone)

    # The account-wide flood still blocks under the same ruler.
    await db.update_account_flood("+70061", now + timedelta(minutes=30))
    assert await pool.available_exclusive_count(connected, block_families=LOOKUP_FAMILIES) == 1
    lease = await pool.acquire_available(connected, block_families=LOOKUP_FAMILIES)
    assert lease is not None and lease.account.phone == "+70063"


@pytest.mark.anyio
async def test_availability_agrees_with_the_pick_under_mixed_family_floods(db):
    """#1889: one ruler for the retry pick and its report — the report judges by
    the lookup ruler, so an unrelated family flood cannot turn "an account can
    look up" into "all flooded until that family's deadline"."""
    for phone in ("+70071", "+70072"):
        await db.add_account(Account(phone=phone, session_string=phone, is_active=True))
    now = datetime.now(timezone.utc)
    await db.repos.accounts.set_family_flood("+70071", "resolve", now + timedelta(hours=2))
    await db.repos.accounts.set_family_flood("+70072", "dialogs_page", now + timedelta(hours=1))
    pool = AccountLeasePool(db, set())
    connected = {"+70071", "+70072"}

    state, retry_after_sec, earliest, _rows = await pool.snapshot_stats_availability(
        connected, block_families=LOOKUP_FAMILIES
    )
    assert (state, retry_after_sec, earliest) == ("available", None, None)

    # Every account genuinely unable to look up: the report stays all_flooded,
    # and the unrelated family's deadline must not enter the estimate.
    await db.repos.accounts.set_family_flood("+70072", "resolve", now + timedelta(minutes=30))
    state, retry_after_sec, earliest, _rows = await pool.snapshot_stats_availability(
        connected, block_families=LOOKUP_FAMILIES
    )
    assert state == "all_flooded"
    assert earliest is not None and abs((earliest - (now + timedelta(minutes=30))).total_seconds()) < 5


@pytest.mark.anyio
async def test_acquire_available_skips_breaker_suspended(db):
    """#2003: a phone whose floodgate breaker carries a running suspension is
    out of the pick — a clean account collects instead of one Telegram is
    actively throttling (the 30.11 incident: the whole queue sat on a phone
    whose history breaker was open while other accounts idled)."""
    for phone in ("+74001", "+74002"):
        await db.add_account(Account(phone=phone, session_string=phone, is_active=True))
    suspended = AsyncMock(return_value={"+74001": 300.0})
    pool = AccountLeasePool(db, set(), suspended_phones=suspended)

    lease = await pool.acquire_available({"+74001", "+74002"})
    assert lease is not None and lease.account.phone == "+74002"

    # Only suspended accounts: no pick — same verdict as all-flooded.
    all_suspended = AsyncMock(return_value={"+74001": 300.0, "+74002": 120.0})
    pool = AccountLeasePool(db, set(), suspended_phones=all_suspended)
    assert await pool.acquire_available({"+74001", "+74002"}) is None


@pytest.mark.anyio
async def test_breaker_suspensions_in_pick_count_and_report_share_one_rule(db):
    """#1879 lesson, #2003: the pick, the exclusive-count ruler and the
    availability report must agree on what a breaker suspension does — the
    report says all_flooded with the suspension's own deadline, never
    'available' while the pick would return None."""
    for phone in ("+74011", "+74012"):
        await db.add_account(Account(phone=phone, session_string=phone, is_active=True))
    connected = {"+74011", "+74012"}
    pool = AccountLeasePool(db, set(), suspended_phones=AsyncMock(return_value={"+74011": 300.0}))

    assert await pool.available_exclusive_count(connected) == 1
    state, _retry, _earliest, _rows = await pool.snapshot_stats_availability(connected)
    assert state == "available"

    all_suspended = AsyncMock(return_value={"+74011": 300.0, "+74012": 120.0})
    pool = AccountLeasePool(db, set(), suspended_phones=all_suspended)
    assert await pool.available_exclusive_count(connected) == 0
    state, retry_after_sec, earliest, rows = await pool.snapshot_stats_availability(connected)
    assert state == "all_flooded"
    assert retry_after_sec is not None and 119 <= retry_after_sec <= 120
    assert {row[0] for row in rows} == connected
    assert all("breaker" in row[2] for row in rows)


@pytest.mark.anyio
async def test_general_pick_ignores_the_premium_search_pause(db):
    """#2053: the Premium search's pause gates its own pick alone. Stored like
    every other family flood, it must not take the account out of the general
    or the collection pick — nor out of their report."""
    await db.add_account(Account(phone="+70081", session_string="+70081", is_active=True))
    until = datetime.now(timezone.utc) + timedelta(hours=1)
    await db.repos.accounts.set_family_flood("+70081", "premium_search", until)
    pool = AccountLeasePool(db, set())
    connected = {"+70081"}

    assert await pool.available_exclusive_count(connected) == 1
    assert await pool.available_exclusive_count(connected, allow_families=LOOKUP_FAMILIES) == 1
    lease = await pool.acquire_available(connected)
    assert lease is not None and lease.account.phone == "+70081"
    await pool.release("+70081")
    assert await pool.snapshot_stats_availability(connected) == ("available", None, None, ())

    # Any other family still keeps the account out of the general pick.
    await db.repos.accounts.set_family_flood("+70081", "history", until)
    assert await pool.available_exclusive_count(connected) == 0
