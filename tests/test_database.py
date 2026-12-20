import asyncio
import json
import sqlite3
from datetime import datetime, timedelta, timezone

import aiosqlite
import pytest

from tg_agent.database import Database, DatabaseBusyError
from tg_agent.database.repositories.messages import MessagesRepository
from tg_agent.models import (
    Account,
    AccountSessionStatus,
    Channel,
    CollectionTaskStatus,
    CollectionTaskType,
    Message,
    SearchQuery,
    StatsAllTaskPayload,
)


@pytest.mark.anyio
async def test_add_and_get_accounts(db):
    acc = Account(phone="+71234567890", session_string="session1", is_primary=True)
    await db.add_account(acc)

    accounts = await db.get_accounts()
    assert len(accounts) == 1
    assert accounts[0].phone == "+71234567890"
    assert accounts[0].is_primary is True


@pytest.mark.anyio
async def test_facade_preferred_phone_write_is_the_operator_path(db):
    """#2003: writes through the Database facade are operator actions, so the
    origin stamps 'human' — while the pool/collector write to the repository
    directly and stamp 'auto'. The collection pick honors only 'human'."""
    channel = Channel(channel_id=-100555, title="Rotates")
    await db.add_channel(channel)
    await db.update_channel_preferred_phone(channel.channel_id, "+7111")

    stored = await db.get_channel_by_channel_id(channel.channel_id)
    assert stored.preferred_phone == "+7111"
    assert stored.preferred_phone_origin == "human"


@pytest.mark.anyio
async def test_remember_channel_phone_never_force_overwrites_a_deliberate_pin(db):
    """#2003 review root fix: every system caller (warm sweep, resolve
    self-heal, meta refresh, rediscovery) funnels into remember_channel_phone,
    so the origin guard lives there — a force write lands on 'auto' rows but
    never on an operator's 'human' pin; forget_channel_phone stays the way a
    stale override is retired."""
    from tg_agent.telegram.client_pool import ClientPool
    from tg_shared.auth import TelegramAuth

    channel = Channel(channel_id=-100777, title="Pinned")
    await db.add_channel(channel)
    await db.update_channel_preferred_phone(channel.channel_id, "+7010")
    pool = ClientPool(TelegramAuth(1, "hash"), db)

    # A forced self-heal from a rotated account: the human pin survives.
    await pool.remember_channel_phone(channel.channel_id, "+7011", known_preferred="+7010", force=True)
    stored = await db.get_channel_by_channel_id(channel.channel_id)
    assert stored.preferred_phone == "+7010"
    assert stored.preferred_phone_origin == "human"
    # The in-memory map still learned the working account.
    assert pool.get_phone_for_channel(channel.channel_id) == "+7011"

    # The same force write rotates an 'auto' row as before.
    await db.repos.channels.update_channel_preferred_phone(channel.channel_id, "+7010", origin="auto")
    await pool.remember_channel_phone(channel.channel_id, "+7011", known_preferred="+7010", force=True)
    stored = await db.get_channel_by_channel_id(channel.channel_id)
    assert stored.preferred_phone == "+7011"
    assert stored.preferred_phone_origin == "auto"


@pytest.mark.anyio
async def test_account_upsert(db):
    acc = Account(phone="+71234567890", session_string="session1")
    await db.add_account(acc)
    acc2 = Account(phone="+71234567890", session_string="session2")
    await db.add_account(acc2)

    accounts = await db.get_accounts()
    assert len(accounts) == 1
    assert accounts[0].session_string == "session2"


@pytest.mark.anyio
async def test_account_upsert_reactivates_without_overwriting_primary(db):
    await db.add_account(
        Account(
            phone="+71234567891",
            session_string="session1",
            is_primary=True,
            is_active=False,
        )
    )

    await db.add_account(
        Account(
            phone="+71234567891",
            session_string="session2",
            is_primary=False,
            is_active=True,
        )
    )

    accounts = await db.get_accounts()
    assert len(accounts) == 1
    assert accounts[0].session_string == "session2"
    assert accounts[0].is_active is True
    assert accounts[0].is_primary is True


@pytest.mark.anyio
async def test_add_account_second_primary_is_demoted(db):
    """#733: when a primary already exists, a second account requesting primary
    is stored as non-primary (atomic derivation), so the single-primary invariant
    holds even if two callers both pass is_primary=True."""
    await db.add_account(Account(phone="+70000000001", session_string="s1", is_primary=True))
    await db.add_account(Account(phone="+70000000002", session_string="s2", is_primary=True))

    accounts = await db.get_accounts()
    primaries = [a for a in accounts if a.is_primary]
    assert len(primaries) == 1
    assert primaries[0].phone == "+70000000001"


@pytest.mark.anyio
async def test_single_primary_partial_index_rejects_raw_double_primary(db):
    """#733: the partial unique index idx_accounts_single_primary is the hard
    backstop — a raw write that forces a second is_primary=1 row must fail even
    if it bypasses add_account's atomic derivation."""
    await db.add_account(Account(phone="+70000000003", session_string="s1", is_primary=True))
    with pytest.raises(sqlite3.IntegrityError):
        await db.execute_write(
            "INSERT INTO accounts (phone, session_string, is_primary) VALUES (?, ?, 1)",
            ("+70000000004", "s2"),
        )


@pytest.mark.anyio
async def test_concurrent_add_primary_yields_exactly_one(db):
    """#1029 / #733 race: two coroutines each adding an account with
    is_primary=True concurrently must NOT both win. The atomic CASE/NOT EXISTS
    derivation inside the INSERT (and the partial unique index behind it) means
    exactly one ends up primary even when the inserts interleave."""
    await asyncio.gather(
        db.add_account(Account(phone="+70000010001", session_string="s1", is_primary=True)),
        db.add_account(Account(phone="+70000010002", session_string="s2", is_primary=True)),
    )

    accounts = await db.get_accounts()
    primaries = [a for a in accounts if a.is_primary]
    assert len(primaries) == 1


@pytest.mark.anyio
async def test_delete_primary_reassigns_to_remaining_account(db):
    """#1029: deleting the primary account must auto-promote the lowest-id
    remaining account so the system never sits with zero primary while other
    accounts exist. Regression guard for the delete→reassign half of the
    one-primary invariant (delete_account → _promote_primary_if_none)."""
    primary_id = await db.add_account(
        Account(phone="+70000020001", session_string="s1", is_primary=True)
    )
    await db.add_account(Account(phone="+70000020002", session_string="s2"))
    await db.add_account(Account(phone="+70000020003", session_string="s3"))

    await db.delete_account(primary_id)

    accounts = await db.get_accounts()
    assert all(a.phone != "+70000020001" for a in accounts)
    primaries = [a for a in accounts if a.is_primary]
    assert len(primaries) == 1
    # Lowest remaining id wins.
    assert primaries[0].phone == "+70000020002"


@pytest.mark.anyio
async def test_delete_last_account_leaves_no_primary(db):
    """#1029: deleting the only account must not crash trying to promote a
    non-existent successor — zero accounts means zero primary, cleanly."""
    only_id = await db.add_account(
        Account(phone="+70000030001", session_string="s1", is_primary=True)
    )

    await db.delete_account(only_id)

    accounts = await db.get_accounts()
    assert accounts == []


@pytest.mark.anyio
async def test_delete_non_primary_does_not_change_primary(db):
    """#1029: deleting a NON-primary account must leave the existing primary
    untouched (the reassign only fires when the primary slot is empty)."""
    primary_id = await db.add_account(
        Account(phone="+70000040001", session_string="s1", is_primary=True)
    )
    secondary_id = await db.add_account(Account(phone="+70000040002", session_string="s2"))
    assert primary_id and secondary_id

    await db.delete_account(secondary_id)

    accounts = await db.get_accounts()
    primaries = [a for a in accounts if a.is_primary]
    assert len(primaries) == 1
    assert primaries[0].phone == "+70000040001"


@pytest.mark.anyio
async def test_agent_message_write_retries_when_database_is_locked_once(db, monkeypatch):
    thread_id = await db.create_agent_thread("Retry")
    assert db.db is not None

    real_execute = db.db.execute
    calls = 0

    async def flaky_execute(sql, params=()):
        nonlocal calls
        if sql.startswith("INSERT INTO agent_messages"):
            calls += 1
            if calls == 1:
                raise sqlite3.OperationalError("database is locked")
        return await real_execute(sql, params)

    db._busy_retry_delays_sec = (0,)
    monkeypatch.setattr(db.db, "execute", flaky_execute)

    await db.save_agent_message(thread_id, "user", "hello")

    messages = await db.get_agent_messages(thread_id)
    assert calls == 2
    assert [m["content"] for m in messages] == ["hello"]


@pytest.mark.anyio
async def test_agent_message_write_raises_database_busy_after_retries(db, monkeypatch):
    thread_id = await db.create_agent_thread("Retry")
    assert db.db is not None

    real_execute = db.db.execute
    calls = 0

    async def locked_execute(sql, params=()):
        nonlocal calls
        if sql.startswith("INSERT INTO agent_messages"):
            calls += 1
            raise sqlite3.OperationalError("database is locked")
        return await real_execute(sql, params)

    db._busy_retry_delays_sec = (0, 0)
    monkeypatch.setattr(db.db, "execute", locked_execute)

    with pytest.raises(DatabaseBusyError, match="Database is busy"):
        await db.save_agent_message(thread_id, "user", "hello")

    assert calls == 3
    assert await db.get_agent_messages(thread_id) == []


# --- характеризующие тесты _with_busy_retry (#1132: ручной цикл → tenacity) ---
# Фиксируют точный контракт retry до/после замены реализации: лестницу задержек,
# число попыток, сквозной проброс не-busy ошибок и цепочку исключений.


@pytest.mark.anyio
async def test_busy_retry_sleeps_exact_configured_ladder(db, monkeypatch):
    """При исчерпании попыток спим ровно _busy_retry_delays_sec, по порядку.

    Никакой экспоненты/джиттера: лестница фиксированная, попыток len(delays)+1.
    """
    calls = 0

    async def always_locked():
        nonlocal calls
        calls += 1
        raise sqlite3.OperationalError("database is locked")

    slept: list[float] = []

    async def fake_sleep(delay):
        slept.append(delay)

    db._busy_retry_delays_sec = (0.05, 0.2, 0.7)
    monkeypatch.setattr("asyncio.sleep", fake_sleep)

    with pytest.raises(DatabaseBusyError, match="Database is busy"):
        await db._with_busy_retry("test op", always_locked)

    assert calls == 4
    assert slept == [0.05, 0.2, 0.7]


@pytest.mark.anyio
async def test_busy_retry_returns_action_result_after_transient_busy(db, monkeypatch):
    """Успех после transient-busy: результат action возвращается, спали ровно delays[0].

    Также неявно защищает ``_wrap_async``: action возвращает ``sentinel`` только если
    coroutine реально await'нулась. Без адаптера tenacity вернул бы не-await'нутый
    coroutine объекта ``flaky``, и ``result is sentinel`` упал бы — поэтому этот тест
    краснеет, если убрать ``_wrap_async`` (#1132). См. ``test_busy_retry_sleeps_...``
    для тайминга и ``test_busy_retry_chains_last_busy_error_as_cause`` для цепочки.
    """
    sentinel = object()
    calls = 0

    async def flaky():
        nonlocal calls
        calls += 1
        if calls == 1:
            raise sqlite3.OperationalError("database table is locked")
        return sentinel

    slept: list[float] = []

    async def fake_sleep(delay):
        slept.append(delay)

    db._busy_retry_delays_sec = (0.05, 0.2)
    monkeypatch.setattr("asyncio.sleep", fake_sleep)

    assert await db._with_busy_retry("test op", flaky) is sentinel
    assert calls == 2
    assert slept == [0.05]


@pytest.mark.anyio
async def test_busy_retry_reraises_non_busy_operational_error_immediately(db, monkeypatch):
    """Не-busy OperationalError пробрасывается сразу: без повторов и без sleep."""
    calls = 0

    async def broken():
        nonlocal calls
        calls += 1
        raise sqlite3.OperationalError("no such table: nope")

    async def fail_sleep(delay):  # pragma: no cover - защита от ложного retry
        raise AssertionError("non-busy error must not be retried")

    monkeypatch.setattr("asyncio.sleep", fail_sleep)

    with pytest.raises(sqlite3.OperationalError, match="no such table"):
        await db._with_busy_retry("test op", broken)

    assert calls == 1


@pytest.mark.anyio
async def test_busy_retry_chains_last_busy_error_as_cause(db, monkeypatch):
    """DatabaseBusyError связан цепочкой (__cause__) с последней busy-ошибкой."""
    last_error = sqlite3.OperationalError("database is locked")

    async def always_locked():
        raise last_error

    async def fake_sleep(delay):
        return None

    db._busy_retry_delays_sec = (0,)
    monkeypatch.setattr("asyncio.sleep", fake_sleep)

    with pytest.raises(DatabaseBusyError) as exc_info:
        await db._with_busy_retry("test op", always_locked)

    assert exc_info.value.__cause__ is last_error


@pytest.mark.anyio
async def test_account_session_encrypted_at_rest(tmp_path):
    db_path = str(tmp_path / "encrypted.db")
    database = Database(db_path, session_encryption_secret="test-encryption-secret")
    await database.initialize()

    await database.add_account(Account(phone="+71230000000", session_string="session_plain"))

    cur = await database.execute(
        "SELECT session_string FROM accounts WHERE phone = ?",
        ("+71230000000",),
    )
    row = await cur.fetchone()
    assert row is not None
    assert row["session_string"] != "session_plain"
    assert row["session_string"].startswith("enc:v2:")

    accounts = await database.get_accounts()
    assert accounts[0].session_string == "session_plain"
    await database.close()


@pytest.mark.anyio
async def test_account_session_write_requires_encryption_key(tmp_path):
    database = Database(str(tmp_path / "encryption_required.db"), session_encryption_secret=None)
    await database.initialize()

    account = Account(phone="+71230000002", session_string="session_plain")
    with pytest.raises(RuntimeError, match="SESSION_ENCRYPTION_KEY"):
        await database.add_account(account)
    with pytest.raises(RuntimeError, match="SESSION_ENCRYPTION_KEY"):
        await database.repos.accounts.add_account_if_absent(account)

    cur = await database.execute(
        "SELECT session_string FROM accounts WHERE phone = ?",
        (account.phone,),
    )
    assert await cur.fetchone() is None
    await database.close()


@pytest.mark.anyio
async def test_plaintext_sessions_migrate_on_init(tmp_path):
    """Plaintext sessions are encrypted during initialize(), not get_accounts()."""
    db_path = str(tmp_path / "plaintext_migration.db")

    legacy_db = Database(db_path, session_encryption_secret="migration-secret")
    await legacy_db.initialize()
    await legacy_db.add_account(Account(phone="+71230000001", session_string="legacy_plaintext"))
    await legacy_db.execute(
        "UPDATE accounts SET session_string = ? WHERE phone = ?",
        ("legacy_plaintext", "+71230000001"),
    )
    await legacy_db.db.commit()
    await legacy_db.close()

    encrypted_db = Database(db_path, session_encryption_secret="migration-secret")
    await encrypted_db.initialize()

    # Migration already happened during initialize(); verify DB state first.
    cur = await encrypted_db.execute(
        "SELECT session_string FROM accounts WHERE phone = ?",
        ("+71230000001",),
    )
    row = await cur.fetchone()
    assert row is not None
    assert row["session_string"].startswith("enc:v2:")

    # get_accounts() returns decrypted value.
    accounts = await encrypted_db.get_accounts()

    assert accounts[0].session_string == "legacy_plaintext"
    await encrypted_db.close()


@pytest.mark.anyio
async def test_migrate_sessions_skips_bad_row_without_blocking_readonly_startup(tmp_path):
    """Unsupported encrypted rows stay visible through the metadata API."""
    db_path = str(tmp_path / "rollback_migration.db")

    db = Database(db_path, session_encryption_secret="migration-secret")
    await db.initialize()
    await db.add_account(Account(phone="+71230000010", session_string="good_session"))
    # Insert a bad row directly — unsupported enc version
    await db.execute(
        "INSERT INTO accounts (phone, session_string) VALUES (?, ?)",
        ("+71230000011", "enc:v99:garbage"),
    )
    await db.db.commit()
    await db.close()

    encrypted_db = Database(db_path, session_encryption_secret="some-key")
    try:
        await encrypted_db.initialize()
        summaries = await encrypted_db.get_account_summaries()
        by_phone = {item.phone: item for item in summaries}
        assert by_phone["+71230000011"].session_status == AccountSessionStatus.UNSUPPORTED_VERSION
    finally:
        await encrypted_db.close()

    # Verify the bad row was left untouched while the plaintext row migrated.
    async with aiosqlite.connect(db_path) as conn:
        conn.row_factory = aiosqlite.Row
        cur = await conn.execute("SELECT phone, session_string FROM accounts ORDER BY phone")
        rows = await cur.fetchall()
        assert len(rows) == 2
        assert rows[0]["session_string"].startswith("enc:v2:")
        assert rows[1]["session_string"] == "enc:v99:garbage"


@pytest.mark.anyio
async def test_initialize_without_key_reports_encrypted_sessions_as_degraded(tmp_path):
    db_path = str(tmp_path / "no_key_degraded.db")

    encrypted_db = Database(db_path, session_encryption_secret="strict-key")
    await encrypted_db.initialize()
    await encrypted_db.add_account(Account(phone="+71230000003", session_string="encrypted"))
    await encrypted_db.close()

    db_without_key = Database(db_path, session_encryption_secret=None)
    try:
        await db_without_key.initialize()
        summaries = await db_without_key.get_account_summaries()
        assert summaries[0].session_status == AccountSessionStatus.MISSING_KEY
        with pytest.raises(RuntimeError, match="SESSION_ENCRYPTION_KEY|status=missing_key"):
            await db_without_key.get_accounts()
    finally:
        await db_without_key.close()


@pytest.mark.anyio
async def test_add_and_get_channels(db):
    ch = Channel(channel_id=-1001234567890, title="Test Channel", username="@test")
    await db.add_channel(ch)

    channels = await db.get_channels()
    assert len(channels) == 1
    assert channels[0].channel_id == -1001234567890


@pytest.mark.anyio
async def test_get_channel_by_pk(db):
    ch = Channel(channel_id=-1002233445566, title="Lookup Channel", username="@lookup")
    await db.add_channel(ch)

    channels = await db.get_channels()
    found = await db.get_channel_by_pk(channels[0].id)
    assert found is not None
    assert found.channel_id == -1002233445566
    assert found.title == "Lookup Channel"


@pytest.mark.anyio
async def test_get_channel_by_pk_returns_none_for_unknown_id(db):
    found = await db.get_channel_by_pk(999999)
    assert found is None


@pytest.mark.anyio
async def test_set_channels_filtered_bulk_and_reset(db):
    await db.add_channel(Channel(channel_id=-1007001, title="One", username="one"))
    await db.add_channel(Channel(channel_id=-1007002, title="Two", username="two"))

    updated = await db.set_channels_filtered_bulk(
        [(-1007001, "low_uniqueness"), (-1007002, "non_cyrillic,chat_noise")]
    )
    assert updated == 2

    channels = await db.get_channels()
    by_channel_id = {channel.channel_id: channel for channel in channels}
    assert by_channel_id[-1007001].is_filtered is True
    assert by_channel_id[-1007001].filter_flags == "low_uniqueness"
    assert by_channel_id[-1007002].is_filtered is True
    assert by_channel_id[-1007002].filter_flags == "non_cyrillic,chat_noise"

    reset_count = await db.reset_all_channel_filters()
    assert reset_count == 2

    channels = await db.get_channels()
    by_channel_id = {channel.channel_id: channel for channel in channels}
    assert by_channel_id[-1007001].is_filtered is False
    assert by_channel_id[-1007001].filter_flags == ""
    assert by_channel_id[-1007002].is_filtered is False
    assert by_channel_id[-1007002].filter_flags == ""


@pytest.mark.anyio
async def test_insert_message_deduplication(db):
    msg = Message(
        channel_id=-1001234567890,
        message_id=1,
        text="Hello world",
        date=datetime.now(timezone.utc),
    )
    first = await db.insert_message(msg)
    second = await db.insert_message(msg)
    assert first is True
    assert second is False
    # Second insert should be ignored (dedup)
    messages, total = await db.search_messages()
    assert total == 1


@pytest.mark.anyio
async def test_batch_insert(db):
    messages = [
        Message(
            channel_id=-100123,
            message_id=i,
            text=f"Message {i}",
            date=datetime.now(timezone.utc),
        )
        for i in range(10)
    ]
    count = await db.insert_messages_batch(messages)
    assert count == 10

    results, total = await db.search_messages()
    assert total == 10


@pytest.mark.anyio
async def test_fresh_schema_has_sender_identity_columns(db):
    cur = await db.execute("PRAGMA table_info(messages)")
    columns = {row["name"] for row in await cur.fetchall()}
    assert "sender_first_name" in columns
    assert "sender_last_name" in columns
    assert "sender_username" in columns


@pytest.mark.anyio
async def test_sender_identity_fields_round_trip_via_database(db):
    msg = Message(
        channel_id=-100123,
        message_id=77,
        sender_id=42,
        sender_name="Jane Roe",
        sender_first_name="Jane",
        sender_last_name="Roe",
        sender_username="@janeroe",
        text="Identity fields",
        date=datetime.now(timezone.utc),
    )
    assert await db.insert_message(msg) is True

    results, total = await db.search_messages()
    assert total == 1
    assert results[0].sender_first_name == "Jane"
    assert results[0].sender_last_name == "Roe"
    assert results[0].sender_username == "janeroe"


@pytest.mark.anyio
async def test_search_messages(db):
    messages = [
        Message(
            channel_id=-100123,
            message_id=1,
            text="Bitcoin price is rising",
            date=datetime.now(timezone.utc),
        ),
        Message(
            channel_id=-100123,
            message_id=2,
            text="Ethereum update today",
            date=datetime.now(timezone.utc),
        ),
        Message(
            channel_id=-100123,
            message_id=3,
            text="Bitcoin hits new ATH",
            date=datetime.now(timezone.utc),
        ),
    ]
    await db.insert_messages_batch(messages)

    results, total = await db.search_messages(query="Bitcoin")
    assert total == 2
    assert all("Bitcoin" in (m.text or "") for m in results)


@pytest.mark.anyio
async def test_reactions_store_message_date_on_insert(db):
    """Reactions carry their parent message's date so analytics filter by recency
    without joining messages (#760) — both the single and batch insert paths."""
    msg_date = datetime(2026, 6, 1, 12, 0, 0, tzinfo=timezone.utc)

    # Single-insert path (_upsert_reactions).
    await db.insert_message(
        Message(
            channel_id=-100500,
            message_id=1,
            text="single",
            date=msg_date,
            reactions_json='[{"emoji": "\U0001f44d", "count": 7}]',
        )
    )
    # Batch-insert path (insert_messages_batch).
    await db.insert_messages_batch(
        [
            Message(
                channel_id=-100500,
                message_id=2,
                text="batch",
                date=msg_date,
                reactions_json='[{"emoji": "❤️", "count": 3}]',
            )
        ]
    )

    rows = await db.execute_fetchall(
        "SELECT emoji, date FROM message_reactions ORDER BY message_id"
    )
    by_emoji = {r["emoji"]: r["date"] for r in rows}
    assert by_emoji["\U0001f44d"] == msg_date.isoformat()
    assert by_emoji["❤️"] == msg_date.isoformat()


@pytest.mark.anyio
async def test_trending_emojis_end_to_end_via_reaction_date(db):
    """End-to-end check that the new mr.date-filtered get_trending_emojis SQL runs
    against a real DB (#760) — not just the mocked TrendService unit test. Recent
    reactions are aggregated; rows outside the window are excluded."""
    from tg_agent.services.trend_service import TrendService

    recent = datetime.now(timezone.utc)
    old = recent - timedelta(days=400)

    await db.insert_messages_batch(
        [
            Message(
                channel_id=-100777,
                message_id=1,
                text="recent",
                date=recent,
                reactions_json='[{"emoji": "\U0001f525", "count": 9}]',
            ),
            Message(
                channel_id=-100777,
                message_id=2,
                text="old",
                date=old,
                reactions_json='[{"emoji": "\U0001f422", "count": 50}]',
            ),
        ]
    )

    result = await TrendService(db).get_trending_emojis(days=7, limit=15)
    emojis = {e.emoji: e.count for e in result}
    assert emojis.get("\U0001f525") == 9  # recent reaction is counted
    assert "\U0001f422" not in emojis  # the 400-day-old reaction is outside the window


@pytest.mark.anyio
async def test_search_messages_date_to_includes_entire_day(db):
    await db.insert_messages_batch(
        [
            Message(
                channel_id=-100123,
                message_id=1,
                text="Morning",
                date=datetime(2025, 3, 6, 0, 0, tzinfo=timezone.utc),
            ),
            Message(
                channel_id=-100123,
                message_id=2,
                text="Evening",
                date=datetime(2025, 3, 6, 23, 59, tzinfo=timezone.utc),
            ),
            Message(
                channel_id=-100123,
                message_id=3,
                text="Next day",
                date=datetime(2025, 3, 7, 0, 0, tzinfo=timezone.utc),
            ),
        ]
    )

    results, total = await db.search_messages(date_to="2025-03-06")

    assert total == 2
    assert {message.message_id for message in results} == {1, 2}


@pytest.mark.anyio
async def test_search_messages_full_iso_date_to_remains_precise(db):
    await db.insert_messages_batch(
        [
            Message(
                channel_id=-100123,
                message_id=1,
                text="Before cutoff",
                date=datetime(2025, 3, 6, 11, 59, tzinfo=timezone.utc),
            ),
            Message(
                channel_id=-100123,
                message_id=2,
                text="After cutoff",
                date=datetime(2025, 3, 6, 12, 1, tzinfo=timezone.utc),
            ),
        ]
    )

    results, total = await db.search_messages(date_to="2025-03-06T12:00:00+00:00")

    assert total == 1
    assert results[0].message_id == 1


@pytest.mark.anyio
async def test_notification_queries_crud(db):
    sq = SearchQuery(query="bitcoin", is_regex=False, notify_on_collect=True)
    repo = db.repos.search_queries
    sq_id = await repo.add(sq)
    assert sq_id > 0

    queries = await db.get_notification_queries(active_only=False)
    assert len(queries) == 1
    assert queries[0].query == "bitcoin"

    await repo.delete(sq_id)
    queries = await db.get_notification_queries(active_only=False)
    assert len(queries) == 0


@pytest.mark.anyio
async def test_stats(db):
    stats = await db.get_stats()
    assert stats["accounts"] == 0
    assert stats["channels"] == 0
    assert stats["messages"] == 0
    assert stats["search_queries"] == 0


@pytest.mark.anyio
async def test_storage_stats_reports_sqlite_page_health(db):
    storage = await db.get_storage_stats()
    assert storage["page_size"] > 0
    assert storage["page_count"] >= 1
    assert storage["freelist_count"] >= 0
    assert 0 <= storage["freelist_percent"] <= 100
    assert storage["vacuum_recommended"] is False
    assert storage["auto_vacuum"] == 0
    assert storage["journal_mode"] in {"wal", "memory"}


@pytest.mark.anyio
async def test_storage_stats_flags_a_large_freelist(tmp_path):
    file_db = Database(str(tmp_path / "storage.db"), read_pool_size=1)
    await file_db.initialize()
    try:
        assert file_db._db is not None
        await file_db._db.execute("CREATE TABLE vacuum_probe (payload BLOB)")
        await file_db._db.execute("INSERT INTO vacuum_probe VALUES (?)", (b"x" * 1024 * 1024,))
        await file_db._db.execute("DELETE FROM vacuum_probe")
        storage = await file_db.get_storage_stats()
        assert storage["file_size_bytes"] is not None
        assert storage["vacuum_recommended"] is True
    finally:
        await file_db.close()


@pytest.mark.anyio
async def test_storage_stats_handles_missing_file(tmp_path, monkeypatch):
    file_db = Database(str(tmp_path / "storage.db"), read_pool_size=1)
    await file_db.initialize()
    try:
        def _missing_file(_path):
            raise OSError("gone")

        monkeypatch.setattr("tg_agent.database.facade.os.path.getsize", _missing_file)
        assert (await file_db.get_storage_stats())["file_size_bytes"] is None
    finally:
        await file_db.close()


@pytest.mark.anyio
async def test_get_set_setting(db):
    assert await db.get_setting("nonexistent") is None
    await db.set_setting("tg_api_id", "12345")
    assert await db.get_setting("tg_api_id") == "12345"
    await db.set_setting("tg_api_id", "99999")  # upsert
    assert await db.get_setting("tg_api_id") == "99999"


@pytest.mark.anyio
async def test_stats_with_data(db):
    acc = Account(phone="+71234567890", session_string="s1", is_primary=True)
    await db.add_account(acc)
    ch = Channel(channel_id=-100123, title="Test Channel")
    await db.add_channel(ch)
    msgs = [
        Message(
            channel_id=-100123,
            message_id=i,
            text=f"Msg {i}",
            date=datetime.now(timezone.utc),
        )
        for i in range(1, 4)
    ]
    await db.insert_messages_batch(msgs)
    repo = db.repos.search_queries
    await repo.add(SearchQuery(query="test"))

    stats = await db.get_stats()
    assert stats["accounts"] == 1
    assert stats["channels"] == 1
    assert stats["messages"] == 3
    assert stats["search_queries"] == 1


@pytest.mark.anyio
async def test_account_premium_field(db):
    acc = Account(phone="+71234567890", session_string="s1", is_premium=True)
    await db.add_account(acc)

    accounts = await db.get_accounts()
    assert len(accounts) == 1
    assert accounts[0].is_premium is True


@pytest.mark.anyio
async def test_update_account_premium(db):
    acc = Account(phone="+71234567890", session_string="s1", is_premium=False)
    await db.add_account(acc)

    await db.update_account_premium("+71234567890", True)
    accounts = await db.get_accounts()
    assert accounts[0].is_premium is True

    await db.update_account_premium("+71234567890", False)
    accounts = await db.get_accounts()
    assert accounts[0].is_premium is False


@pytest.mark.anyio
async def test_account_upsert_updates_premium(db):
    acc = Account(phone="+71234567890", session_string="s1", is_premium=False)
    await db.add_account(acc)

    acc2 = Account(phone="+71234567890", session_string="s2", is_premium=True)
    await db.add_account(acc2)

    accounts = await db.get_accounts()
    assert len(accounts) == 1
    assert accounts[0].is_premium is True
    assert accounts[0].session_string == "s2"


@pytest.mark.anyio
async def test_insert_message_with_media_type(db):
    msg = Message(
        channel_id=-100123,
        message_id=1,
        text=None,
        media_type="photo",
        date=datetime.now(timezone.utc),
    )
    inserted = await db.insert_message(msg)
    assert inserted is True

    messages, total = await db.search_messages()
    assert total == 1
    assert messages[0].media_type == "photo"
    assert messages[0].text is None


@pytest.mark.anyio
async def test_batch_insert_with_media_type(db):
    messages = [
        Message(
            channel_id=-100123,
            message_id=1,
            text="Hello",
            media_type=None,
            date=datetime.now(timezone.utc),
        ),
        Message(
            channel_id=-100123,
            message_id=2,
            text=None,
            media_type="video",
            date=datetime.now(timezone.utc),
        ),
        Message(
            channel_id=-100123,
            message_id=3,
            text="With photo",
            media_type="photo",
            date=datetime.now(timezone.utc),
        ),
    ]
    count = await db.insert_messages_batch(messages)
    assert count > 0

    results, total = await db.search_messages()
    assert total == 3
    media_types = {m.message_id: m.media_type for m in results}
    assert media_types[1] is None
    assert media_types[2] == "video"
    assert media_types[3] == "photo"


@pytest.mark.anyio
async def test_migrate_adds_media_type_column(tmp_path):
    """Migration adds media_type column to existing DB without it."""
    db_path = str(tmp_path / "migrate_test.db")

    # Create DB with old schema (no media_type)
    async with aiosqlite.connect(db_path) as conn:
        await conn.executescript("""
            CREATE TABLE IF NOT EXISTS messages (
                id INTEGER PRIMARY KEY,
                channel_id INTEGER NOT NULL,
                message_id INTEGER NOT NULL,
                sender_id INTEGER,
                sender_name TEXT,
                text TEXT,
                date TEXT NOT NULL,
                collected_at TEXT DEFAULT (datetime('now')),
                UNIQUE(channel_id, message_id)
            );
            CREATE TABLE IF NOT EXISTS accounts (
                id INTEGER PRIMARY KEY,
                phone TEXT UNIQUE NOT NULL,
                session_string TEXT NOT NULL,
                is_primary INTEGER DEFAULT 0,
                is_active INTEGER DEFAULT 1,
                flood_wait_until TEXT,
                created_at TEXT DEFAULT (datetime('now'))
            );
            CREATE TABLE IF NOT EXISTS channels (
                id INTEGER PRIMARY KEY,
                channel_id INTEGER UNIQUE NOT NULL,
                title TEXT,
                username TEXT,
                is_active INTEGER DEFAULT 1,
                last_collected_id INTEGER DEFAULT 0,
                added_at TEXT DEFAULT (datetime('now'))
            );
            CREATE TABLE IF NOT EXISTS keywords (
                id INTEGER PRIMARY KEY,
                pattern TEXT NOT NULL,
                is_regex INTEGER DEFAULT 0,
                is_active INTEGER DEFAULT 1
            );
            CREATE TABLE IF NOT EXISTS settings (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL
            );
        """)
        await conn.commit()

    # Now initialize with Database — should run migration
    database = Database(db_path)
    await database.initialize()

    # Verify media_type column exists
    cur = await database.execute("PRAGMA table_info(messages)")
    columns = {row["name"] for row in await cur.fetchall()}
    assert "media_type" in columns

    # Verify we can insert with media_type
    msg = Message(
        channel_id=-100123,
        message_id=1,
        text="test",
        media_type="sticker",
        date=datetime.now(timezone.utc),
    )
    await database.insert_message(msg)
    messages, total = await database.search_messages()
    assert total == 1
    assert messages[0].media_type == "sticker"

    await database.close()


@pytest.mark.anyio
async def test_add_channel_with_channel_type(db):
    ch = Channel(channel_id=-100123, title="Test", username="test", channel_type="channel")
    await db.add_channel(ch)

    channels = await db.get_channels()
    assert len(channels) == 1
    assert channels[0].channel_type == "channel"


@pytest.mark.anyio
async def test_channel_type_upsert(db):
    ch = Channel(channel_id=-100123, title="Test", username="test", channel_type=None)
    await db.add_channel(ch)

    ch2 = Channel(channel_id=-100123, title="Test Updated", username="test", channel_type="group")
    await db.add_channel(ch2)

    channels = await db.get_channels()
    assert len(channels) == 1
    assert channels[0].channel_type == "group"
    assert channels[0].title == "Test Updated"


@pytest.mark.anyio
async def test_channel_upsert_reactivates_existing_channel(db):
    await db.add_channel(
        Channel(channel_id=-100124, title="Test", username="test", is_active=False)
    )
    await db.add_channel(
        Channel(channel_id=-100124, title="Test Updated", username="test", is_active=True)
    )

    channels = await db.get_channels()
    assert len(channels) == 1
    assert channels[0].title == "Test Updated"
    assert channels[0].is_active is True


@pytest.mark.anyio
async def test_migrate_adds_channel_type_column(tmp_path):
    """Migration adds channel_type column to existing channels table."""
    db_path = str(tmp_path / "migrate_channel_type_test.db")

    async with aiosqlite.connect(db_path) as conn:
        await conn.executescript("""
            CREATE TABLE IF NOT EXISTS accounts (
                id INTEGER PRIMARY KEY,
                phone TEXT UNIQUE NOT NULL,
                session_string TEXT NOT NULL,
                is_primary INTEGER DEFAULT 0,
                is_active INTEGER DEFAULT 1,
                is_premium INTEGER DEFAULT 0,
                flood_wait_until TEXT,
                created_at TEXT DEFAULT (datetime('now'))
            );
            CREATE TABLE IF NOT EXISTS channels (
                id INTEGER PRIMARY KEY,
                channel_id INTEGER UNIQUE NOT NULL,
                title TEXT,
                username TEXT,
                is_active INTEGER DEFAULT 1,
                last_collected_id INTEGER DEFAULT 0,
                added_at TEXT DEFAULT (datetime('now'))
            );
            CREATE TABLE IF NOT EXISTS messages (
                id INTEGER PRIMARY KEY,
                channel_id INTEGER NOT NULL,
                message_id INTEGER NOT NULL,
                sender_id INTEGER,
                sender_name TEXT,
                text TEXT,
                media_type TEXT,
                date TEXT NOT NULL,
                collected_at TEXT DEFAULT (datetime('now')),
                UNIQUE(channel_id, message_id)
            );
            CREATE TABLE IF NOT EXISTS keywords (
                id INTEGER PRIMARY KEY,
                pattern TEXT NOT NULL,
                is_regex INTEGER DEFAULT 0,
                is_active INTEGER DEFAULT 1
            );
            CREATE TABLE IF NOT EXISTS settings (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL
            );
        """)
        await conn.execute(
            "INSERT INTO channels (channel_id, title) VALUES (?, ?)",
            (-100123, "Old Channel"),
        )
        await conn.commit()

    database = Database(db_path)
    await database.initialize()

    cur = await database.execute("PRAGMA table_info(channels)")
    columns = {row["name"] for row in await cur.fetchall()}
    assert "channel_type" in columns
    assert "is_filtered" in columns
    assert "filter_flags" in columns

    channels = await database.get_channels()
    assert len(channels) == 1
    assert channels[0].channel_type is None
    assert channels[0].is_filtered is False
    assert channels[0].filter_flags == ""

    ch = Channel(channel_id=-100456, title="New", channel_type="group")
    await database.add_channel(ch)
    channels = await database.get_channels()
    assert any(c.channel_type == "group" for c in channels)

    await database.close()


@pytest.mark.anyio
async def test_migrate_filter_columns_idempotent(tmp_path):
    db_path = str(tmp_path / "migrate_filter_columns_idempotent.db")

    async with aiosqlite.connect(db_path) as conn:
        await conn.executescript("""
            CREATE TABLE IF NOT EXISTS accounts (
                id INTEGER PRIMARY KEY,
                phone TEXT UNIQUE NOT NULL,
                session_string TEXT NOT NULL,
                is_primary INTEGER DEFAULT 0,
                is_active INTEGER DEFAULT 1,
                flood_wait_until TEXT,
                created_at TEXT DEFAULT (datetime('now'))
            );
            CREATE TABLE IF NOT EXISTS channels (
                id INTEGER PRIMARY KEY,
                channel_id INTEGER UNIQUE NOT NULL,
                title TEXT,
                username TEXT,
                is_active INTEGER DEFAULT 1,
                last_collected_id INTEGER DEFAULT 0,
                added_at TEXT DEFAULT (datetime('now'))
            );
            CREATE TABLE IF NOT EXISTS messages (
                id INTEGER PRIMARY KEY,
                channel_id INTEGER NOT NULL,
                message_id INTEGER NOT NULL,
                sender_id INTEGER,
                sender_name TEXT,
                text TEXT,
                media_type TEXT,
                date TEXT NOT NULL,
                collected_at TEXT DEFAULT (datetime('now')),
                UNIQUE(channel_id, message_id)
            );
            CREATE TABLE IF NOT EXISTS keywords (
                id INTEGER PRIMARY KEY,
                pattern TEXT NOT NULL,
                is_regex INTEGER DEFAULT 0,
                is_active INTEGER DEFAULT 1
            );
            CREATE TABLE IF NOT EXISTS settings (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL
            );
        """)
        await conn.commit()

    database = Database(db_path)
    await database.initialize()
    await database.close()

    database = Database(db_path)
    await database.initialize()

    cur = await database.execute("PRAGMA table_info(channels)")
    columns = {row["name"] for row in await cur.fetchall()}
    assert "is_filtered" in columns
    assert "filter_flags" in columns

    await database.close()


@pytest.mark.anyio
async def test_migrate_adds_is_premium_column(tmp_path):
    """Migration adds is_premium column to existing accounts table without it."""
    db_path = str(tmp_path / "migrate_premium_test.db")

    async with aiosqlite.connect(db_path) as conn:
        await conn.executescript("""
            CREATE TABLE IF NOT EXISTS accounts (
                id INTEGER PRIMARY KEY,
                phone TEXT UNIQUE NOT NULL,
                session_string TEXT NOT NULL,
                is_primary INTEGER DEFAULT 0,
                is_active INTEGER DEFAULT 1,
                flood_wait_until TEXT,
                created_at TEXT DEFAULT (datetime('now'))
            );
            CREATE TABLE IF NOT EXISTS channels (
                id INTEGER PRIMARY KEY,
                channel_id INTEGER UNIQUE NOT NULL,
                title TEXT,
                username TEXT,
                is_active INTEGER DEFAULT 1,
                last_collected_id INTEGER DEFAULT 0,
                added_at TEXT DEFAULT (datetime('now'))
            );
            CREATE TABLE IF NOT EXISTS messages (
                id INTEGER PRIMARY KEY,
                channel_id INTEGER NOT NULL,
                message_id INTEGER NOT NULL,
                sender_id INTEGER,
                sender_name TEXT,
                text TEXT,
                media_type TEXT,
                date TEXT NOT NULL,
                collected_at TEXT DEFAULT (datetime('now')),
                UNIQUE(channel_id, message_id)
            );
            CREATE TABLE IF NOT EXISTS keywords (
                id INTEGER PRIMARY KEY,
                pattern TEXT NOT NULL,
                is_regex INTEGER DEFAULT 0,
                is_active INTEGER DEFAULT 1
            );
            CREATE TABLE IF NOT EXISTS settings (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL
            );
        """)
        # Insert an account without is_premium column
        await conn.execute(
            "INSERT INTO accounts (phone, session_string) VALUES (?, ?)",
            ("+71111111111", "session_old"),
        )
        await conn.commit()

    database = Database(db_path)
    await database.initialize()

    cur = await database.execute("PRAGMA table_info(accounts)")
    columns = {row["name"] for row in await cur.fetchall()}
    assert "is_premium" in columns

    accounts = await database.get_accounts()
    assert len(accounts) == 1
    assert accounts[0].is_premium is False

    await database.close()


@pytest.mark.anyio
async def test_stats_task_claim_and_continuation(db):
    now = datetime.now(timezone.utc)
    payload = StatsAllTaskPayload(channel_ids=[-1001, -1002])
    tid = await db.create_stats_task(
        payload,
        run_after=now,
    )

    claimed = await db.repos.tasks.claim_next_due_generic_task(
        now, [CollectionTaskType.STATS_ALL.value]
    )
    assert claimed is not None
    assert claimed.id == tid
    assert claimed.task_type == CollectionTaskType.STATS_ALL
    assert claimed.status == CollectionTaskStatus.RUNNING
    assert isinstance(claimed.payload, StatsAllTaskPayload)
    assert claimed.payload.task_kind == CollectionTaskType.STATS_ALL.value

    # Test reschedule_stats_task: reschedule same task back to pending
    from datetime import timedelta

    await db.reschedule_stats_task(
        tid,
        payload=StatsAllTaskPayload(channel_ids=[-1001, -1002], next_index=1, channels_ok=1),
        run_after=now + timedelta(minutes=5),
        messages_collected=1,
    )
    rescheduled = await db.get_collection_task(tid)
    assert rescheduled is not None
    assert rescheduled.status == CollectionTaskStatus.PENDING
    assert isinstance(rescheduled.payload, StatsAllTaskPayload)
    assert rescheduled.payload.next_index == 1


@pytest.mark.anyio
async def test_requeue_running_stats_tasks_on_startup(db):
    tid = await db.create_stats_task(StatsAllTaskPayload(channel_ids=[]))
    await db.update_collection_task(tid, CollectionTaskStatus.RUNNING)

    requeued = await db.repos.tasks.requeue_running_generic_tasks_on_startup(
        datetime.now(timezone.utc), [CollectionTaskType.STATS_ALL.value]
    )
    assert requeued == 1

    task = await db.get_collection_task(tid)
    assert task is not None
    assert task.status == CollectionTaskStatus.PENDING
    assert task.run_after is not None


@pytest.mark.anyio
async def test_stats_payload_round_trip_serialization(db):
    payload = StatsAllTaskPayload(channel_ids=[-1001], next_index=3, channels_ok=2, channels_err=1)
    task_id = await db.create_stats_task(payload)

    task = await db.get_collection_task(task_id)
    assert task is not None
    assert task.task_type == CollectionTaskType.STATS_ALL
    assert isinstance(task.payload, StatsAllTaskPayload)
    assert task.payload.model_dump() == payload.model_dump()


@pytest.mark.anyio
async def test_cancel_collection_task_preserves_typed_status(db):
    task_id = await db.create_collection_task(-100123, "Channel")
    cancelled = await db.cancel_collection_task(task_id, note="cancelled in test")

    task = await db.get_collection_task(task_id)
    assert cancelled is True
    assert task is not None
    assert task.task_type == CollectionTaskType.CHANNEL_COLLECT
    assert task.status == CollectionTaskStatus.CANCELLED
    assert task.note == "cancelled in test"


@pytest.mark.anyio
async def test_migration_preserves_legacy_collection_task_data(tmp_path):
    db_path = tmp_path / "legacy_tasks.db"
    stats_payload = (
        '{"task_kind":"stats_all","channel_ids":[],'
        '"next_index":0,"batch_size":20,"channels_ok":0,"channels_err":0}'
    )
    conn = await aiosqlite.connect(db_path)
    try:
        conn.row_factory = aiosqlite.Row
        await conn.executescript("""
            CREATE TABLE collection_tasks (
                id INTEGER PRIMARY KEY,
                channel_id INTEGER NOT NULL,
                channel_title TEXT,
                status TEXT DEFAULT 'pending',
                messages_collected INTEGER DEFAULT 0,
                error TEXT,
                run_after TEXT,
                payload TEXT,
                parent_task_id INTEGER,
                created_at TEXT DEFAULT (datetime('now')),
                started_at TEXT,
                completed_at TEXT
            );
            """)
        await conn.execute(
            "INSERT INTO collection_tasks"
            " (id, channel_id, channel_title, status, payload)"
            " VALUES (?, ?, ?, ?, ?)",
            (1, 0, "Stats", "pending", stats_payload),
        )
        await conn.execute(
            "INSERT INTO collection_tasks"
            " (id, channel_id, channel_title, status, payload)"
            " VALUES (?, ?, ?, ?, ?)",
            (2, -1001, "Channel", "pending", None),
        )
        await conn.commit()
    finally:
        await conn.close()

    database = Database(str(db_path))
    await database.initialize()

    stats_task = await database.get_collection_task(1)
    channel_task = await database.get_collection_task(2)
    assert stats_task is not None
    assert channel_task is not None
    assert stats_task.task_type == CollectionTaskType.STATS_ALL
    assert stats_task.channel_id is None
    assert channel_task.task_type == CollectionTaskType.CHANNEL_COLLECT
    assert channel_task.channel_id == -1001

    await database.close()


@pytest.mark.anyio
async def test_delete_messages_for_channel(db):
    ch1 = Channel(channel_id=-100301, title="Channel 1")
    ch2 = Channel(channel_id=-100302, title="Channel 2")
    await db.add_channel(ch1)
    await db.add_channel(ch2)

    await db.insert_messages_batch(
        [
            Message(
                channel_id=-100301, message_id=i, text=f"msg {i}", date=datetime.now(timezone.utc)
            )
            for i in range(1, 6)
        ]
    )
    await db.insert_messages_batch(
        [
            Message(
                channel_id=-100302, message_id=i, text=f"msg {i}", date=datetime.now(timezone.utc)
            )
            for i in range(1, 4)
        ]
    )

    deleted = await db.delete_messages_for_channel(-100301)
    assert deleted == 5

    # Only ch2 messages remain
    results, total = await db.search_messages()
    assert total == 3
    assert all(m.channel_id == -100302 for m in results)


@pytest.mark.anyio
async def test_search_excludes_filtered_channels(db):
    ch_ok = Channel(channel_id=-100311, title="Good Channel")
    ch_bad = Channel(channel_id=-100312, title="Filtered Channel")
    await db.add_channel(ch_ok)
    await db.add_channel(ch_bad)
    await db.set_channels_filtered_bulk([(-100312, "low_uniqueness")])

    await db.insert_messages_batch(
        [
            Message(
                channel_id=-100311,
                message_id=1,
                text="good message",
                date=datetime.now(timezone.utc),
            ),
        ]
    )
    await db.insert_messages_batch(
        [
            Message(
                channel_id=-100312,
                message_id=1,
                text="filtered message",
                date=datetime.now(timezone.utc),
            ),
        ]
    )

    results, total = await db.search_messages()
    assert total == 1
    assert results[0].channel_id == -100311

    results_fts, total_fts = await db.search_messages(query="message")
    assert total_fts == 1
    assert results_fts[0].channel_id == -100311


@pytest.mark.anyio
async def test_update_channel_meta(db):
    """update_channel_meta updates username and title, leaving other fields intact."""
    ch = Channel(channel_id=9999001, title="Original Title", username="original_user")
    await db.add_channel(ch)

    await db.update_channel_meta(9999001, username="new_user", title="New Title")

    stored = await db.get_channel_by_channel_id(9999001)
    assert stored is not None
    assert stored.username == "new_user"
    assert stored.title == "New Title"
    # Other fields must remain untouched
    assert stored.is_active is True
    assert stored.is_filtered is False


@pytest.mark.aiosqlite_serial
@pytest.mark.anyio
async def test_migrate_adds_reactions_json_column(tmp_path):
    """Migration adds reactions_json (and entities_json, same mechanism) to an
    existing DB without them."""
    db_path = str(tmp_path / "migrate_reactions.db")

    conn = await aiosqlite.connect(db_path)
    try:
        await conn.executescript("""
            CREATE TABLE IF NOT EXISTS messages (
                id INTEGER PRIMARY KEY,
                channel_id INTEGER NOT NULL,
                message_id INTEGER NOT NULL,
                sender_id INTEGER,
                sender_name TEXT,
                text TEXT,
                media_type TEXT,
                topic_id INTEGER,
                date TEXT NOT NULL,
                collected_at TEXT DEFAULT (datetime('now')),
                UNIQUE(channel_id, message_id)
            );
            CREATE TABLE IF NOT EXISTS accounts (
                id INTEGER PRIMARY KEY,
                phone TEXT UNIQUE NOT NULL,
                session_string TEXT NOT NULL,
                is_primary INTEGER DEFAULT 0,
                is_active INTEGER DEFAULT 1,
                flood_wait_until TEXT,
                created_at TEXT DEFAULT (datetime('now'))
            );
            CREATE TABLE IF NOT EXISTS channels (
                id INTEGER PRIMARY KEY,
                channel_id INTEGER UNIQUE NOT NULL,
                title TEXT,
                username TEXT,
                is_active INTEGER DEFAULT 1,
                last_collected_id INTEGER DEFAULT 0,
                added_at TEXT DEFAULT (datetime('now'))
            );
            CREATE TABLE IF NOT EXISTS settings (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL
            );
        """)
        await conn.commit()
    finally:
        await conn.close()

    database = Database(db_path)
    await database.initialize()

    cur = await database.execute("PRAGMA table_info(messages)")
    columns = {row["name"] for row in await cur.fetchall()}
    assert "reactions_json" in columns
    assert "entities_json" in columns

    msg = Message(
        channel_id=-100123,
        message_id=1,
        text="test",
        reactions_json='[{"emoji": "👍", "count": 5}]',
        date=datetime.now(timezone.utc),
    )
    await database.insert_message(msg)
    messages, total = await database.search_messages()
    assert total == 1
    assert messages[0].reactions_json == '[{"emoji": "👍", "count": 5}]'

    await database.close()


@pytest.mark.anyio
async def test_reactions_json_roundtrip(db):
    """reactions_json is persisted and retrieved via search_messages."""
    await db.add_channel(Channel(channel_id=-100999, title="ReactTest"))
    msg = Message(
        channel_id=-100999,
        message_id=42,
        text="hello",
        reactions_json='[{"emoji": "❤️", "count": 3}]',
        date=datetime.now(timezone.utc),
    )
    await db.insert_message(msg)

    messages, total = await db.search_messages(channel_id=-100999)
    assert total == 1
    assert messages[0].reactions_json == '[{"emoji": "❤️", "count": 3}]'


@pytest.mark.anyio
async def test_reactions_json_null_when_absent(db):
    """reactions_json is None when message has no reactions."""
    await db.add_channel(Channel(channel_id=-100998, title="NoReact"))
    msg = Message(
        channel_id=-100998,
        message_id=1,
        text="no reactions",
        date=datetime.now(timezone.utc),
    )
    await db.insert_message(msg)

    messages, _ = await db.search_messages(channel_id=-100998)
    assert messages[0].reactions_json is None


@pytest.mark.anyio
async def test_entities_json_roundtrip(db):
    """entities_json is persisted and retrieved via search_messages (#1547)."""
    await db.add_channel(Channel(channel_id=-100997, title="EntityTest"))
    msg = Message(
        channel_id=-100997,
        message_id=7,
        text="hello",
        entities_json='[{"length": 5, "offset": 0, "type": "bold"}]',
        date=datetime.now(timezone.utc),
    )
    await db.insert_message(msg)

    messages, total = await db.search_messages(channel_id=-100997)
    assert total == 1
    assert messages[0].entities_json == '[{"length": 5, "offset": 0, "type": "bold"}]'


@pytest.mark.anyio
async def test_entities_json_null_when_absent(db):
    """entities_json stays None for messages without serialized entities."""
    await db.add_channel(Channel(channel_id=-100996, title="NoEntities"))
    msg = Message(
        channel_id=-100996,
        message_id=1,
        text="plain",
        date=datetime.now(timezone.utc),
    )
    await db.insert_message(msg)

    messages, _ = await db.search_messages(channel_id=-100996)
    assert messages[0].entities_json is None


@pytest.mark.anyio
async def test_search_and_trending_emojis_work_with_entities_json(db):
    """Acceptance #1547: search and analytics trending-emojis keep working on
    rows carrying the new entities_json field."""
    await db.add_channel(Channel(channel_id=-100995, title="TrendEntities"))
    await db.insert_message(
        Message(
            channel_id=-100995,
            message_id=1,
            text="Bitcoin with emoji",
            entities_json='[{"length": 7, "offset": 0, "type": "bold"}]',
            reactions_json='[{"emoji": "👍", "count": 2}]',
            date=datetime.now(timezone.utc),
        )
    )

    results, total = await db.search_messages(query="Bitcoin")
    assert total == 1
    assert results[0].entities_json is not None

    trending = await db.get_trending_emojis(limit=10)
    assert {"emoji": "👍", "count": 2} in trending


@pytest.mark.anyio
async def test_masked_link_url_reaches_db_and_reads(db):
    """Acceptance #1492: a MessageEntityTextUrl collected from a Telethon msg
    survives to storage and is available on reads; the stored plain text keeps
    its old format — only the visible label, no appended URL."""
    from types import SimpleNamespace

    from telethon.tl.types import MessageEntityTextUrl

    from tg_agent.telegram.collector_message_parse import build_message_from_telethon

    await db.add_channel(Channel(channel_id=-100994, title="MaskedLinks"))
    raw = SimpleNamespace(
        id=42,
        text="Read more",
        message="Read more",
        media=None,
        sender_id=None,
        sender=None,
        post=True,
        action=None,
        reply_to=None,
        fwd_from=None,
        views=None,
        forwards=None,
        replies=None,
        date=datetime(2025, 1, 1, tzinfo=timezone.utc),
        reactions=None,
        entities=[
            MessageEntityTextUrl(offset=0, length=9, url="https://example.internal/post")
        ],
    )
    await db.insert_message(build_message_from_telethon(raw, channel_id=-100994))

    messages, _ = await db.search_messages(channel_id=-100994)
    assert messages[0].text == "Read more"
    assert messages[0].entities_json is not None
    entities = json.loads(messages[0].entities_json)
    assert entities == [
        {
            "length": 9,
            "offset": 0,
            "type": "text_url",
            "url": "https://example.internal/post",
        }
    ]


def test_rows_to_messages_tolerates_legacy_rows_without_entities_json():
    """Regression #1547: rows persisted before the entities_json column read
    back with entities_json=None instead of raising."""
    row = {
        "id": 1,
        "channel_id": -100123,
        "message_id": 5,
        "sender_id": None,
        "sender_name": None,
        "text": "legacy",
        "media_type": None,
        "topic_id": None,
        "reactions_json": None,
        "views": None,
        "forwards": None,
        "reply_count": None,
        "date": "2026-01-01T00:00:00+00:00",
        "collected_at": None,
        "channel_title": None,
        "channel_username": None,
    }
    [msg] = MessagesRepository._rows_to_messages([row])
    assert msg.entities_json is None


# ---------------------------------------------------------------------------
# message_reactions table tests
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_message_reactions_populated_on_insert(db):
    """insert_message populates message_reactions from reactions_json."""
    await db.add_channel(Channel(channel_id=-100111, title="ReactNorm"))
    msg = Message(
        channel_id=-100111,
        message_id=1,
        text="react test",
        reactions_json='[{"emoji": "👍", "count": 5}, {"emoji": "❤️", "count": 2}]',
        date=datetime.now(timezone.utc),
    )
    await db.insert_message(msg)

    cur = await db.execute(
        "SELECT emoji, count FROM message_reactions WHERE channel_id = ? AND message_id = ?",
        (-100111, 1),
    )
    rows = await cur.fetchall()
    result = {r["emoji"]: r["count"] for r in rows}
    assert result == {"👍": 5, "❤️": 2}


@pytest.mark.anyio
async def test_message_reactions_not_populated_when_no_reactions(db):
    """insert_message does not create message_reactions rows when reactions_json is None."""
    await db.add_channel(Channel(channel_id=-100112, title="NoReactNorm"))
    msg = Message(
        channel_id=-100112,
        message_id=1,
        text="no reactions",
        date=datetime.now(timezone.utc),
    )
    await db.insert_message(msg)

    cur = await db.execute(
        "SELECT COUNT(*) AS cnt FROM message_reactions WHERE channel_id = ?", (-100112,)
    )
    row = await cur.fetchone()
    assert row["cnt"] == 0


@pytest.mark.anyio
async def test_message_reactions_batch_insert(db):
    """insert_messages_batch populates message_reactions for all messages with reactions."""
    await db.add_channel(Channel(channel_id=-100113, title="BatchReact"))
    messages = [
        Message(
            channel_id=-100113,
            message_id=i,
            text=f"msg {i}",
            reactions_json=f'[{{"emoji": "🔥", "count": {i * 10}}}]',
            date=datetime.now(timezone.utc),
        )
        for i in range(1, 4)
    ]
    await db.insert_messages_batch(messages)

    cur = await db.execute(
        "SELECT SUM(count) AS total FROM message_reactions WHERE channel_id = ?",
        (-100113,),
    )
    row = await cur.fetchone()
    assert row["total"] == 10 + 20 + 30


@pytest.mark.anyio
async def test_get_trending_emojis(db):
    """get_trending_emojis returns emojis sorted by total count."""
    await db.add_channel(Channel(channel_id=-100114, title="Trending"))
    messages = [
        Message(
            channel_id=-100114,
            message_id=1,
            text="a",
            reactions_json='[{"emoji": "👍", "count": 10}, {"emoji": "❤️", "count": 3}]',
            date=datetime.now(timezone.utc),
        ),
        Message(
            channel_id=-100114,
            message_id=2,
            text="b",
            reactions_json='[{"emoji": "👍", "count": 5}, {"emoji": "🔥", "count": 20}]',
            date=datetime.now(timezone.utc),
        ),
    ]
    await db.insert_messages_batch(messages)

    trending = await db.get_trending_emojis(limit=3)
    assert len(trending) == 3
    emojis = [t["emoji"] for t in trending]
    # 🔥=20, 👍=15, ❤️=3
    assert emojis[0] == "🔥"
    assert emojis[1] == "👍"
    assert trending[0]["count"] == 20
    assert trending[1]["count"] == 15


@pytest.mark.anyio
async def test_get_top_reacted_messages(db):
    """get_top_reacted_messages returns messages ordered by total reactions."""
    await db.add_channel(Channel(channel_id=-100115, title="TopReact"))
    messages = [
        Message(
            channel_id=-100115,
            message_id=1,
            text="low",
            reactions_json='[{"emoji": "👍", "count": 2}]',
            date=datetime.now(timezone.utc),
        ),
        Message(
            channel_id=-100115,
            message_id=2,
            text="high",
            reactions_json='[{"emoji": "🔥", "count": 50}, {"emoji": "❤️", "count": 10}]',
            date=datetime.now(timezone.utc),
        ),
        Message(
            channel_id=-100115,
            message_id=3,
            text="mid",
            reactions_json='[{"emoji": "😂", "count": 7}]',
            date=datetime.now(timezone.utc),
        ),
    ]
    await db.insert_messages_batch(messages)

    top = await db.get_top_reacted_messages(limit=2, channel_id=-100115)
    assert len(top) == 2
    # message 2 has 60 total, message 3 has 7
    assert top[0].message_id == 2
    assert top[1].message_id == 3


@pytest.mark.anyio
async def test_get_top_messages_empty(db):
    """get_top_messages returns empty list when no messages with reactions exist."""
    result = await db.get_top_messages(limit=10)
    assert result == []


@pytest.mark.anyio
async def test_get_top_messages_sorted_by_reactions(db):
    """get_top_messages returns messages sorted by total reaction count descending."""
    await db.add_channel(Channel(channel_id=-100500, title="TopTest"))
    msgs = [
        Message(
            channel_id=-100500,
            message_id=1,
            text="low",
            reactions_json='[{"emoji": "👍", "count": 2}]',
            date=datetime(2025, 1, 1, tzinfo=timezone.utc),
        ),
        Message(
            channel_id=-100500,
            message_id=2,
            text="high",
            reactions_json='[{"emoji": "❤️", "count": 10}, {"emoji": "🔥", "count": 5}]',
            date=datetime(2025, 1, 2, tzinfo=timezone.utc),
        ),
        Message(
            channel_id=-100500,
            message_id=3,
            text="no reactions",
            date=datetime(2025, 1, 3, tzinfo=timezone.utc),
        ),
    ]
    for m in msgs:
        await db.insert_message(m)

    result = await db.get_top_messages(limit=10)
    assert len(result) == 2  # message without reactions excluded
    assert result[0]["message_id"] == 2
    assert result[0]["total_reactions"] == 15
    assert result[1]["message_id"] == 1
    assert result[1]["total_reactions"] == 2


@pytest.mark.anyio
async def test_get_top_messages_date_filter(db):
    """get_top_messages respects date_from/date_to filters."""
    await db.add_channel(Channel(channel_id=-100501, title="DateFilter"))
    msgs = [
        Message(
            channel_id=-100501,
            message_id=1,
            text="old",
            reactions_json='[{"emoji": "👍", "count": 5}]',
            date=datetime(2024, 6, 1, tzinfo=timezone.utc),
        ),
        Message(
            channel_id=-100501,
            message_id=2,
            text="new",
            reactions_json='[{"emoji": "👍", "count": 3}]',
            date=datetime(2025, 3, 1, tzinfo=timezone.utc),
        ),
    ]
    for m in msgs:
        await db.insert_message(m)

    result = await db.get_top_messages(limit=10, date_from="2025-01-01")
    assert len(result) == 1
    assert result[0]["message_id"] == 2


@pytest.mark.anyio
async def test_get_engagement_by_media_type(db):
    """get_engagement_by_media_type groups messages by media type with counts."""
    await db.add_channel(Channel(channel_id=-100502, title="MediaTypes"))
    msgs = [
        Message(
            channel_id=-100502,
            message_id=1,
            text="text msg",
            media_type=None,
            reactions_json='[{"emoji": "👍", "count": 4}]',
            date=datetime(2025, 1, 1, tzinfo=timezone.utc),
        ),
        Message(
            channel_id=-100502,
            message_id=2,
            text="photo msg",
            media_type="photo",
            reactions_json='[{"emoji": "❤️", "count": 6}]',
            date=datetime(2025, 1, 2, tzinfo=timezone.utc),
        ),
        Message(
            channel_id=-100502,
            message_id=3,
            text="another text",
            media_type=None,
            date=datetime(2025, 1, 3, tzinfo=timezone.utc),
        ),
    ]
    for m in msgs:
        await db.insert_message(m)

    result = await db.get_engagement_by_media_type()
    content_types = {r["content_type"]: r for r in result}
    assert "text" in content_types
    assert "photo" in content_types
    assert content_types["text"]["message_count"] == 2
    assert content_types["photo"]["message_count"] == 1


@pytest.mark.anyio
async def test_get_hourly_activity(db):
    """get_hourly_activity groups messages by hour with correct counts."""
    await db.add_channel(Channel(channel_id=-100503, title="Hourly"))
    msgs = [
        Message(
            channel_id=-100503,
            message_id=1,
            text="morning",
            date=datetime(2025, 1, 1, 9, 0, tzinfo=timezone.utc),
        ),
        Message(
            channel_id=-100503,
            message_id=2,
            text="morning2",
            date=datetime(2025, 1, 2, 9, 30, tzinfo=timezone.utc),
        ),
        Message(
            channel_id=-100503,
            message_id=3,
            text="evening",
            date=datetime(2025, 1, 1, 20, 0, tzinfo=timezone.utc),
        ),
    ]
    for m in msgs:
        await db.insert_message(m)

    result = await db.get_hourly_activity()
    hours = {r["hour"]: r for r in result}
    assert 9 in hours
    assert hours[9]["message_count"] == 2
    assert 20 in hours
    assert hours[20]["message_count"] == 1


class _SQLRecorder:
    """Proxy around the raw connection that records every executed SQL string."""

    def __init__(self, inner):
        self._inner = inner
        self.statements: list[str] = []

    def __getattr__(self, name):
        return getattr(self._inner, name)

    async def execute(self, sql, parameters=()):
        self.statements.append(sql)
        return await self._inner.execute(sql, parameters)


@pytest.mark.anyio
async def test_analytics_queries_do_not_scan_reactions_json(db):
    """top/content-types/hourly must aggregate message_reactions, not json_each
    over every messages row — a full json_each scan times out on 18M-row DBs (#826)."""
    await db.add_channel(Channel(channel_id=-100504, title="NoScan"))
    await db.insert_message(
        Message(
            channel_id=-100504,
            message_id=1,
            text="msg",
            reactions_json='[{"emoji": "👍", "count": 3}]',
            date=datetime(2025, 1, 1, tzinfo=timezone.utc),
        )
    )

    recorder = _SQLRecorder(db._messages._db)
    db._messages._db = recorder
    try:
        await db.get_top_messages(limit=5)
        await db.get_top_messages(limit=5, date_from="2025-01-01", date_to="2025-12-31")
        await db.get_engagement_by_media_type()
        await db.get_engagement_by_media_type(date_from="2025-01-01")
        await db.get_hourly_activity()
        await db.get_hourly_activity(date_to="2025-12-31")
    finally:
        db._messages._db = recorder._inner

    offenders = [sql for sql in recorder.statements if "json_each" in sql]
    assert not offenders, f"analytics queries still scan reactions_json via json_each: {offenders}"


@pytest.mark.anyio
async def test_get_engagement_avg_counts_zero_reaction_messages(db):
    """avg_reactions denominator is ALL messages of the type, including ones without reactions."""
    await db.add_channel(Channel(channel_id=-100505, title="AvgSemantics"))
    msgs = [
        Message(
            channel_id=-100505,
            message_id=1,
            text="text with reactions",
            media_type=None,
            reactions_json='[{"emoji": "👍", "count": 4}]',
            date=datetime(2025, 1, 1, tzinfo=timezone.utc),
        ),
        Message(
            channel_id=-100505,
            message_id=2,
            text="text without reactions",
            media_type=None,
            date=datetime(2025, 1, 2, tzinfo=timezone.utc),
        ),
        Message(
            channel_id=-100505,
            message_id=3,
            text="photo",
            media_type="photo",
            reactions_json='[{"emoji": "❤️", "count": 6}]',
            date=datetime(2025, 1, 3, tzinfo=timezone.utc),
        ),
    ]
    for m in msgs:
        await db.insert_message(m)

    result = await db.get_engagement_by_media_type()
    by_type = {r["content_type"]: r for r in result}
    assert by_type["text"]["avg_reactions"] == pytest.approx(2.0)  # (4 + 0) / 2
    assert by_type["photo"]["avg_reactions"] == pytest.approx(6.0)
    # ordered by message_count descending
    assert [r["content_type"] for r in result] == ["text", "photo"]


@pytest.mark.anyio
async def test_get_hourly_activity_avg_counts_zero_reaction_messages(db):
    """hourly avg_reactions averages over all messages in the hour, zeros included."""
    await db.add_channel(Channel(channel_id=-100506, title="HourlyAvg"))
    msgs = [
        Message(
            channel_id=-100506,
            message_id=1,
            text="reacted",
            reactions_json='[{"emoji": "👍", "count": 3}]',
            date=datetime(2025, 1, 1, 9, 0, tzinfo=timezone.utc),
        ),
        Message(
            channel_id=-100506,
            message_id=2,
            text="silent",
            date=datetime(2025, 1, 2, 9, 30, tzinfo=timezone.utc),
        ),
    ]
    for m in msgs:
        await db.insert_message(m)

    result = await db.get_hourly_activity()
    hours = {r["hour"]: r for r in result}
    assert hours[9]["message_count"] == 2
    assert hours[9]["avg_reactions"] == pytest.approx(1.5)  # (3 + 0) / 2


@pytest.mark.anyio
async def test_get_top_messages_excludes_filtered_channels(db):
    """Messages from is_filtered channels never reach the top list."""
    await db.add_channel(Channel(channel_id=-100507, title="Visible"))
    await db.add_channel(Channel(channel_id=-100508, title="Filtered"))
    await db.set_channels_filtered_bulk([(-100508, "low_uniqueness")])
    await db.insert_message(
        Message(
            channel_id=-100507,
            message_id=1,
            text="visible",
            reactions_json='[{"emoji": "👍", "count": 2}]',
            date=datetime(2025, 1, 1, tzinfo=timezone.utc),
        )
    )
    await db.insert_message(
        Message(
            channel_id=-100508,
            message_id=1,
            text="hidden",
            reactions_json='[{"emoji": "🔥", "count": 100}]',
            date=datetime(2025, 1, 1, tzinfo=timezone.utc),
        )
    )

    result = await db.get_top_messages(limit=10)
    assert [r["channel_id"] for r in result] == [-100507]


@pytest.mark.anyio
async def test_reaction_refresh_removes_stale_emoji_rows(db):
    """Re-collecting a message with fewer reactions must drop vanished emoji rows
    from message_reactions so analytics mirror the current reactions_json."""
    await db.add_channel(Channel(channel_id=-100509, title="StaleSingle"))
    base = dict(channel_id=-100509, message_id=1, text="msg", date=datetime(2025, 1, 1, tzinfo=timezone.utc))
    await db.insert_message(
        Message(**base, reactions_json='[{"emoji": "👍", "count": 5}, {"emoji": "🔥", "count": 2}]')
    )
    # Same Telegram message re-collected after the 🔥 reactions were removed
    await db.insert_message(Message(**base, reactions_json='[{"emoji": "👍", "count": 3}]'))

    result = await db.get_top_messages(limit=10)
    assert len(result) == 1
    assert result[0]["total_reactions"] == 3  # not 3 + stale 🔥=2

    cur = await db.execute(
        "SELECT emoji, count FROM message_reactions WHERE channel_id = ? AND message_id = ?",
        (-100509, 1),
    )
    rows = await cur.fetchall()
    assert [(r["emoji"], r["count"]) for r in rows] == [("👍", 3)]


@pytest.mark.anyio
async def test_reaction_refresh_batch_removes_stale_emoji_rows(db):
    """insert_messages_batch refresh path must also drop vanished emoji rows."""
    await db.add_channel(Channel(channel_id=-100510, title="StaleBatch"))
    base = dict(channel_id=-100510, message_id=1, text="msg", date=datetime(2025, 1, 1, tzinfo=timezone.utc))
    await db.insert_messages_batch(
        [Message(**base, reactions_json='[{"emoji": "👍", "count": 5}, {"emoji": "🔥", "count": 2}]')]
    )
    await db.insert_messages_batch([Message(**base, reactions_json='[{"emoji": "👍", "count": 3}]')])

    result = await db.get_top_messages(limit=10)
    assert len(result) == 1
    assert result[0]["total_reactions"] == 3

    cur = await db.execute(
        "SELECT emoji, count FROM message_reactions WHERE channel_id = ? AND message_id = ?",
        (-100510, 1),
    )
    rows = await cur.fetchall()
    assert [(r["emoji"], r["count"]) for r in rows] == [("👍", 3)]


@pytest.mark.anyio
async def test_reaction_refresh_with_empty_list_clears_rows(db):
    """An explicit empty reactions list ('[]') clears message_reactions for the message."""
    await db.add_channel(Channel(channel_id=-100511, title="StaleEmpty"))
    base = dict(channel_id=-100511, message_id=1, text="msg", date=datetime(2025, 1, 1, tzinfo=timezone.utc))
    await db.insert_message(Message(**base, reactions_json='[{"emoji": "👍", "count": 5}]'))
    await db.insert_message(Message(**base, reactions_json="[]"))

    assert await db.get_top_messages(limit=10) == []
    cur = await db.execute(
        "SELECT COUNT(*) AS cnt FROM message_reactions WHERE channel_id = ? AND message_id = ?",
        (-100511, 1),
    )
    row = await cur.fetchone()
    assert row["cnt"] == 0


@pytest.mark.anyio
async def test_reaction_refresh_null_snapshot_clears_rows_single(db):
    """Re-collecting a post whose reactions were all removed: the parser reports
    the fresh full snapshot as reactions_json=None (#2232), and the refresh must
    clear both the stored JSON and the normalized rows — the post leaves the
    ranking instead of staying ranked by its stale count."""
    await db.add_channel(Channel(channel_id=-100512, title="StaleNullSingle"))
    base = dict(channel_id=-100512, message_id=1, text="msg", date=datetime(2025, 1, 1, tzinfo=timezone.utc))
    await db.insert_message(Message(**base, reactions_json='[{"emoji": "👍", "count": 5}]'))
    await db.insert_message(Message(**base, reactions_json=None))

    assert await db.get_top_messages(limit=10) == []
    cur = await db.execute(
        "SELECT reactions_json FROM messages WHERE channel_id = ? AND message_id = ?",
        (-100512, 1),
    )
    assert (await cur.fetchone())["reactions_json"] is None
    cur = await db.execute(
        "SELECT COUNT(*) AS cnt FROM message_reactions WHERE channel_id = ? AND message_id = ?",
        (-100512, 1),
    )
    assert (await cur.fetchone())["cnt"] == 0


@pytest.mark.anyio
async def test_reaction_refresh_null_snapshot_clears_rows_batch(db):
    """Batch refresh (full channel read, #2232): a message whose fresh snapshot
    has no reactions drops its stale rows, while a neighbor recollected with a
    real reaction list keeps refreshing as before."""
    await db.add_channel(Channel(channel_id=-100513, title="StaleNullBatch"))
    base = dict(channel_id=-100513, message_id=1, text="msg", date=datetime(2025, 1, 1, tzinfo=timezone.utc))
    neighbor = dict(channel_id=-100513, message_id=2, text="nbr", date=datetime(2025, 1, 1, tzinfo=timezone.utc))
    await db.insert_messages_batch(
        [
            Message(**base, reactions_json='[{"emoji": "👍", "count": 5}]'),
            Message(**neighbor, reactions_json='[{"emoji": "🔥", "count": 2}]'),
        ]
    )
    await db.insert_messages_batch(
        [
            Message(**base, reactions_json=None),
            Message(**neighbor, reactions_json='[{"emoji": "🔥", "count": 4}]'),
        ]
    )

    result = await db.get_top_messages(limit=10)
    assert len(result) == 1
    assert result[0]["total_reactions"] == 4
    cur = await db.execute(
        "SELECT COUNT(*) AS cnt FROM message_reactions WHERE channel_id = ? AND message_id = ?",
        (-100513, 1),
    )
    assert (await cur.fetchone())["cnt"] == 0


@pytest.mark.aiosqlite_serial
@pytest.mark.anyio
async def test_migration_creates_message_reactions_without_backfill(tmp_path):
    """Schema-only migration creates message_reactions but does not rewrite existing rows."""
    db_path = str(tmp_path / "migrate_reactions_norm.db")

    # Build a DB without the message_reactions table but with reactions_json data
    conn = await aiosqlite.connect(db_path)
    try:
        await conn.executescript("""
            CREATE TABLE IF NOT EXISTS messages (
                id INTEGER PRIMARY KEY,
                channel_id INTEGER NOT NULL,
                message_id INTEGER NOT NULL,
                sender_id INTEGER,
                sender_name TEXT,
                text TEXT,
                media_type TEXT,
                topic_id INTEGER,
                reactions_json TEXT,
                date TEXT NOT NULL,
                collected_at TEXT DEFAULT (datetime('now')),
                UNIQUE(channel_id, message_id)
            );
            CREATE TABLE IF NOT EXISTS accounts (
                id INTEGER PRIMARY KEY,
                phone TEXT UNIQUE NOT NULL,
                session_string TEXT NOT NULL,
                is_primary INTEGER DEFAULT 0,
                is_active INTEGER DEFAULT 1,
                flood_wait_until TEXT,
                created_at TEXT DEFAULT (datetime('now'))
            );
            CREATE TABLE IF NOT EXISTS channels (
                id INTEGER PRIMARY KEY,
                channel_id INTEGER UNIQUE NOT NULL,
                title TEXT,
                username TEXT,
                is_active INTEGER DEFAULT 1,
                last_collected_id INTEGER DEFAULT 0,
                added_at TEXT DEFAULT (datetime('now'))
            );
            CREATE TABLE IF NOT EXISTS settings (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL
            );
        """)
        await conn.execute(
            "INSERT INTO messages (channel_id, message_id, text, reactions_json, date) "
            "VALUES (?, ?, ?, ?, datetime('now'))",
            (-100200, 1, "backfill test", '[{"emoji": "party", "count": 7}]'),
        )
        await conn.commit()
    finally:
        await conn.close()

    database = Database(db_path)
    await database.initialize()

    cur = await database.execute(
        "SELECT emoji, count FROM message_reactions WHERE channel_id = ? AND message_id = ?",
        (-100200, 1),
    )
    assert await cur.fetchall() == []

    await database.close()


@pytest.mark.aiosqlite_serial
@pytest.mark.anyio
async def test_migrate_adds_engagement_columns(tmp_path):
    """Migration adds views, forwards, reply_count columns to existing DB without them."""
    db_path = str(tmp_path / "migrate_engagement.db")

    conn = await aiosqlite.connect(db_path)
    try:
        await conn.executescript("""
            CREATE TABLE IF NOT EXISTS messages (
                id INTEGER PRIMARY KEY,
                channel_id INTEGER NOT NULL,
                message_id INTEGER NOT NULL,
                sender_id INTEGER,
                sender_name TEXT,
                text TEXT,
                media_type TEXT,
                topic_id INTEGER,
                reactions_json TEXT,
                date TEXT NOT NULL,
                collected_at TEXT DEFAULT (datetime('now')),
                UNIQUE(channel_id, message_id)
            );
            CREATE TABLE IF NOT EXISTS accounts (
                id INTEGER PRIMARY KEY,
                phone TEXT UNIQUE NOT NULL,
                session_string TEXT NOT NULL,
                is_primary INTEGER DEFAULT 0,
                is_active INTEGER DEFAULT 1,
                flood_wait_until TEXT,
                created_at TEXT DEFAULT (datetime('now'))
            );
            CREATE TABLE IF NOT EXISTS channels (
                id INTEGER PRIMARY KEY,
                channel_id INTEGER UNIQUE NOT NULL,
                title TEXT,
                username TEXT,
                is_active INTEGER DEFAULT 1,
                last_collected_id INTEGER DEFAULT 0,
                added_at TEXT DEFAULT (datetime('now'))
            );
            CREATE TABLE IF NOT EXISTS settings (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL
            );
        """)
        await conn.commit()
    finally:
        await conn.close()

    database = Database(db_path)
    await database.initialize()

    cur = await database.execute("PRAGMA table_info(messages)")
    columns = {row["name"] for row in await cur.fetchall()}
    assert "views" in columns
    assert "forwards" in columns
    assert "reply_count" in columns

    await database.close()


@pytest.mark.anyio
async def test_engagement_stats_roundtrip(db):
    """views, forwards, reply_count are persisted and retrieved via search_messages."""
    await db.add_channel(Channel(channel_id=-100777, title="EngageTest"))
    msg = Message(
        channel_id=-100777,
        message_id=10,
        text="popular post",
        views=1234,
        forwards=56,
        reply_count=7,
        date=datetime.now(timezone.utc),
    )
    await db.insert_message(msg)

    messages, total = await db.search_messages(channel_id=-100777)
    assert total == 1
    assert messages[0].views == 1234
    assert messages[0].forwards == 56
    assert messages[0].reply_count == 7


@pytest.mark.anyio
async def test_engagement_stats_null_when_absent(db):
    """views, forwards, reply_count are None when not provided."""
    await db.add_channel(Channel(channel_id=-100776, title="NoEngageTest"))
    msg = Message(
        channel_id=-100776,
        message_id=1,
        text="plain post",
        date=datetime.now(timezone.utc),
    )
    await db.insert_message(msg)

    messages, _ = await db.search_messages(channel_id=-100776)
    assert messages[0].views is None
    assert messages[0].forwards is None
    assert messages[0].reply_count is None


@pytest.mark.anyio
async def test_insert_messages_batch_does_not_swallow_busy(db, monkeypatch):
    """A DatabaseBusyError during the batch write must propagate, not be
    swallowed into a silent return 0 that the collector then misreads as a
    'Failed to persist N/N messages' persistence error."""
    msgs = [
        Message(channel_id=1, message_id=1, text="x", date=datetime.now(timezone.utc)),
    ]

    async def busy_writer(*args, **kwargs):
        raise DatabaseBusyError("Database is busy. Retry the request in a few seconds.")

    # The collection path (no query tag) writes through the transaction now:
    # a busy refusal at its BEGIN/executemany propagates the same way.
    import contextlib

    @contextlib.asynccontextmanager
    async def busy_transaction():
        class BusyConn:
            async def executemany(self, sql, data):
                await busy_writer(sql, data)

        yield BusyConn()

    async def fake_executemany_write(sql, data):
        await busy_writer(sql, data)

    monkeypatch.setattr(db, "executemany_write", fake_executemany_write)
    monkeypatch.setattr(db, "transaction", busy_transaction)

    with pytest.raises(DatabaseBusyError):
        await db.insert_messages_batch(msgs)
