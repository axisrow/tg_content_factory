from __future__ import annotations

import json

import aiosqlite
import pytest

from tg_agent.database.migrations import (
    SCHEMA_REPAIR_INDEXES,
    _backfill_messages_fts_if_empty,
    _ensure_initial_analyze,
    _migrate_tool_permission_key,
    _migrate_vec_to_portable,
    _migrate_zai_empty_base_url_to_coding,
    _migrate_zai_legacy_base_url,
    backfill_account_active_origin,
    backfill_private_channel_provenance,
    backfill_run_rejection_origin,
    convert_legacy_search_quarantine,
    run_migrations,
)


async def _connect(path: str) -> aiosqlite.Connection:
    conn = await aiosqlite.connect(path)
    conn.row_factory = aiosqlite.Row
    return conn


async def _table_names(conn: aiosqlite.Connection) -> set[str]:
    cur = await conn.execute("SELECT name FROM sqlite_master WHERE type='table'")
    return {row["name"] for row in await cur.fetchall()}


async def _columns(conn: aiosqlite.Connection, table: str) -> set[str]:
    cur = await conn.execute(f"PRAGMA table_info({table})")
    return {row["name"] for row in await cur.fetchall()}


async def _fetchone(cur: aiosqlite.Cursor) -> aiosqlite.Row:
    row = await cur.fetchone()
    assert row is not None
    return row


@pytest.mark.anyio
@pytest.mark.aiosqlite_serial
async def test_run_migrations_creates_missing_schema_tables(tmp_path):
    conn = await _connect(str(tmp_path / "fresh.db"))
    try:
        result = await run_migrations(conn)
        assert isinstance(result, bool)

        tables = await _table_names(conn)
        for table in (
            "generation_runs",
            "notification_bots",
            "agent_threads",
            "agent_messages",
            "message_embeddings_json",
            "generated_images",
            "pipeline_templates",
        ):
            assert table in tables
    finally:
        await conn.close()


@pytest.mark.anyio
@pytest.mark.aiosqlite_serial
async def test_private_channel_provenance_backfill_is_idempotent_and_preserves_filter(tmp_path):
    conn = await _connect(str(tmp_path / "private-provenance.db"))
    try:
        await run_migrations(conn)
        await conn.execute(
            "INSERT INTO channels (channel_id, title, username, is_filtered, filter_flags) "
            "VALUES (?, ?, ?, ?, ?)",
            (1900000101, "802", None, 1, "low_uniqueness"),
        )
        await conn.execute(
            "INSERT INTO channels (channel_id, title, username) VALUES (?, ?, ?)",
            (12345, "Private", ""),
        )
        await conn.commit()

        # Clear the marker to exercise the backfill against these legacy rows.
        await conn.execute(
            "DELETE FROM settings WHERE key = '_migration_private_channel_provenance_v1'"
        )
        await conn.commit()
        filtered = await backfill_private_channel_provenance(conn)
        assert [row["channel_id"] for row in filtered] == [1900000101]
        cur = await conn.execute(
            "SELECT is_filtered, filtered_origin FROM channels WHERE channel_id = 1900000101"
        )
        row = await _fetchone(cur)
        assert (row["is_filtered"], row["filtered_origin"]) == (1, "human")
        decisions = await conn.execute_fetchall(
            "SELECT reason FROM decisions WHERE entity_key = 1900000101"
        )
        assert [decision["reason"] for decision in decisions] == [
            "backfill: private group, owner-supplied"
        ]

        assert await backfill_private_channel_provenance(conn) == []
        decisions = await conn.execute_fetchall(
            "SELECT id FROM decisions WHERE entity_key = 1900000101"
        )
        assert len(list(decisions)) == 1
    finally:
        await conn.close()


@pytest.mark.anyio
@pytest.mark.aiosqlite_serial
async def test_run_migrations_adds_missing_columns_and_indexes(tmp_path):
    conn = await _connect(str(tmp_path / "legacy.db"))
    try:
        await conn.executescript("""
            CREATE TABLE settings (key TEXT PRIMARY KEY, value TEXT NOT NULL);
            CREATE TABLE accounts (
                id INTEGER PRIMARY KEY,
                phone TEXT UNIQUE NOT NULL,
                session_string TEXT NOT NULL
            );
            CREATE TABLE channels (
                id INTEGER PRIMARY KEY,
                channel_id INTEGER UNIQUE NOT NULL,
                title TEXT
            );
            CREATE TABLE messages (
                id INTEGER PRIMARY KEY,
                channel_id INTEGER NOT NULL,
                message_id INTEGER NOT NULL,
                text TEXT,
                date TEXT NOT NULL,
                UNIQUE(channel_id, message_id)
            );
            CREATE TABLE collection_tasks (
                id INTEGER PRIMARY KEY,
                channel_id INTEGER,
                status TEXT DEFAULT 'pending'
            );
            CREATE TABLE search_queries (
                id INTEGER PRIMARY KEY,
                name TEXT NOT NULL,
                query TEXT NOT NULL
            );
            CREATE TABLE content_pipelines (
                id INTEGER PRIMARY KEY,
                name TEXT NOT NULL,
                prompt_template TEXT NOT NULL
            );
            CREATE TABLE pipeline_targets (
                id INTEGER PRIMARY KEY,
                pipeline_id INTEGER NOT NULL,
                phone TEXT NOT NULL,
                target_dialog_id INTEGER NOT NULL
            );
            CREATE TABLE generation_runs (
                id INTEGER PRIMARY KEY,
                pipeline_id INTEGER,
                status TEXT NOT NULL DEFAULT 'pending'
            );
            CREATE TABLE sent_messages (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                phone TEXT NOT NULL,
                chat_id INTEGER,
                message_id INTEGER NOT NULL,
                chat_type TEXT NOT NULL,
                recipient TEXT,
                text TEXT,
                source TEXT NOT NULL,
                ref TEXT,
                sent_at TEXT NOT NULL
            );
        """)
        await conn.execute(
            "INSERT INTO messages (channel_id, message_id, date) VALUES (-1001, 1, '2025-01-01')"
        )
        await conn.execute(
            "INSERT INTO settings (key, value) VALUES ('agent_prompt_template', 'legacy')"
        )
        await conn.commit()

        await run_migrations(conn)
        await run_migrations(conn)

        assert {"is_primary", "is_premium", "flood_wait_until"} <= await _columns(conn, "accounts")
        # #733: single-primary partial unique index is created on legacy DBs.
        cur = await conn.execute(
            "SELECT name FROM sqlite_master WHERE type='index' AND name = ?",
            ("idx_accounts_single_primary",),
        )
        assert await cur.fetchone() is not None
        assert {"preferred_phone", "channel_type", "is_filtered"} <= await _columns(conn, "channels")
        assert {
            "forward_from_channel_id",
            "detected_lang",
            "translation_en",
            "translation_custom",
        } <= await _columns(conn, "messages")
        assert {"task_type", "run_after", "payload", "parent_task_id"} <= await _columns(
            conn, "collection_tasks"
        )
        assert {"publish_times", "refinement_steps", "pipeline_json", "account_phone"} <= await _columns(
            conn, "content_pipelines"
        )
        assert {"image_url", "moderation_status", "quality_score", "variants"} <= await _columns(
            conn, "generation_runs"
        )
        # #2470: the registry carries the media class captured at the send boundary.
        assert {"media_type"} <= await _columns(conn, "sent_messages")

        cur = await conn.execute(
            "SELECT name FROM sqlite_master WHERE type='index' AND name = ?",
            ("idx_collection_tasks_type_status_run_after",),
        )
        assert await cur.fetchone() is not None

        cur = await conn.execute("SELECT value FROM settings WHERE key = 'agent_prompt_template'")
        row = await _fetchone(cur)
        assert row["value"] == "legacy"
    finally:
        await conn.close()


@pytest.mark.anyio
@pytest.mark.aiosqlite_serial
async def test_run_migrations_does_not_treat_repaired_username_as_private(tmp_path):
    conn = await _connect(str(tmp_path / "legacy-no-username.db"))
    try:
        await conn.executescript(
            """
            CREATE TABLE settings (key TEXT PRIMARY KEY, value TEXT NOT NULL);
            CREATE TABLE channels (
                id INTEGER PRIMARY KEY,
                channel_id INTEGER UNIQUE NOT NULL,
                title TEXT,
                is_filtered INTEGER DEFAULT 0,
                filtered_origin TEXT NOT NULL DEFAULT 'auto'
            );
            """
        )
        await conn.execute(
            "INSERT INTO channels (channel_id, title) VALUES (?, ?)",
            (987654, "Legacy channel"),
        )
        await conn.commit()

        await run_migrations(conn)

        cur = await conn.execute(
            "SELECT filtered_origin FROM channels WHERE channel_id = ?", (987654,)
        )
        row = await _fetchone(cur)
        assert row["filtered_origin"] == "auto"
        marker = await conn.execute(
            "SELECT value FROM settings WHERE key = '_migration_private_channel_provenance_v1'"
        )
        assert await marker.fetchone() is None

        # A later Telegram refresh can make individual repaired rows
        # trustworthy; the migration must retry those rows instead of being
        # permanently disabled by the schema-repair marker.
        await conn.execute(
            "UPDATE channels SET username = 'public', username_state = 'known' "
            "WHERE channel_id = ?",
            (987654,),
        )
        await conn.execute(
            "INSERT INTO channels "
            "(channel_id, title, username, username_state) VALUES (?, ?, ?, ?)",
            (987655, "Private later", None, "unknown"),
        )
        await conn.commit()
        await run_migrations(conn)

        await conn.execute(
            "UPDATE channels SET username_state = 'known' WHERE channel_id = ?",
            (987655,),
        )
        await conn.commit()
        await run_migrations(conn)
        cur = await conn.execute(
            "SELECT filtered_origin FROM channels WHERE channel_id = ?", (987655,)
        )
        assert (await _fetchone(cur))["filtered_origin"] == "human"
    finally:
        await conn.close()


@pytest.mark.anyio
@pytest.mark.aiosqlite_serial
async def test_run_migrations_creates_settings_before_repair_marker_lookup(tmp_path):
    conn = await _connect(str(tmp_path / "partial-schema.db"))
    try:
        await conn.execute(
            "CREATE TABLE channels ("
            "id INTEGER PRIMARY KEY, channel_id INTEGER UNIQUE NOT NULL, "
            "title TEXT, username TEXT, filtered_origin TEXT NOT NULL DEFAULT 'auto'"
            ")"
        )
        await conn.commit()

        await run_migrations(conn)

        cur = await conn.execute(
            "SELECT value FROM settings WHERE key = '_migration_private_channel_provenance_v1'"
        )
        assert await cur.fetchone() is not None
    finally:
        await conn.close()


@pytest.mark.anyio
@pytest.mark.aiosqlite_serial
async def test_legacy_search_quarantine_converts_only_never_collected_rows(tmp_path):
    """#1313: #1308's is_active=0 search rows become pending; real deactivations stay."""
    conn = await _connect(str(tmp_path / "approval-legacy.db"))
    try:
        await run_migrations(conn)
        await conn.executescript(
            """
            INSERT INTO channels (channel_id, title, is_active) VALUES (1, 'Search found', 0);
            INSERT INTO channels (channel_id, title, is_active, last_collected_id)
                VALUES (2, 'Gone after collecting', 0, 42);
            INSERT INTO channels (channel_id, title, is_active, active_origin)
                VALUES (3, 'Owner switched off', 0, 'human');
            DELETE FROM settings WHERE key = '_migration_channel_approval_legacy_v1';
            """
        )
        await conn.commit()

        converted = await convert_legacy_search_quarantine(conn)

        assert converted == 1
        cur = await conn.execute(
            "SELECT channel_id, is_active, approval_state FROM channels ORDER BY channel_id"
        )
        rows = await cur.fetchall()
        states = {row["channel_id"]: (row["is_active"], row["approval_state"]) for row in rows}
        assert states[1] == (1, "pending")
        assert states[2] == (0, "approved")
        assert states[3] == (0, "approved")
        cur = await conn.execute(
            "SELECT new_value, origin FROM decisions WHERE entity = 'channel' "
            "AND field = 'approval_state'"
        )
        decisions = await cur.fetchall()
        assert [(d["new_value"], d["origin"]) for d in decisions] == [("pending", "migration")]

        # One-shot: the marker makes a rerun a no-op.
        assert await convert_legacy_search_quarantine(conn) == 0
    finally:
        await conn.close()


@pytest.mark.anyio
@pytest.mark.aiosqlite_serial
async def test_disabled_accounts_backfill_as_operator_decisions(tmp_path):
    """#1315: is_active=0 has no automatic writer, so legacy disabled accounts are human."""
    conn = await _connect(str(tmp_path / "account-origin.db"))
    try:
        await run_migrations(conn)
        await conn.executescript(
            """
            INSERT INTO accounts (phone, session_string, is_active) VALUES ('+1', 's', 0);
            INSERT INTO accounts (phone, session_string, is_active) VALUES ('+2', 's', 1);
            DELETE FROM settings WHERE key = '_migration_account_active_origin_v1';
            """
        )
        await conn.commit()

        assert await backfill_account_active_origin(conn) == 1

        cur = await conn.execute("SELECT phone, active_origin FROM accounts ORDER BY phone")
        assert {r["phone"]: r["active_origin"] for r in await cur.fetchall()} == {
            "+1": "human",
            "+2": "auto",
        }
        cur = await conn.execute(
            "SELECT entity_name, origin FROM decisions WHERE entity = 'account'"
        )
        assert [(r["entity_name"], r["origin"]) for r in await cur.fetchall()] == [("+1", "migration")]
        # One-shot: a later auto-disabled row (none exist today) is not swept up.
        await conn.execute("UPDATE accounts SET is_active = 0 WHERE phone = '+2'")
        await conn.commit()
        assert await backfill_account_active_origin(conn) == 0
    finally:
        await conn.close()


@pytest.mark.anyio
@pytest.mark.aiosqlite_serial
async def test_rejected_runs_backfill_as_operator_decisions(tmp_path):
    """#1315: legacy rejections become human so automation cannot re-approve them."""
    conn = await _connect(str(tmp_path / "run-origin.db"))
    try:
        await run_migrations(conn)
        await conn.executescript(
            """
            INSERT INTO generation_runs (id, moderation_status) VALUES (1, 'rejected');
            INSERT INTO generation_runs (id, moderation_status) VALUES (2, 'approved');
            DELETE FROM settings WHERE key = '_migration_generation_run_rejection_origin_v1';
            """
        )
        await conn.commit()

        assert await backfill_run_rejection_origin(conn) == 1

        cur = await conn.execute("SELECT id, moderation_origin FROM generation_runs ORDER BY id")
        assert [(r["id"], r["moderation_origin"]) for r in await cur.fetchall()] == [
            (1, "human"),
            (2, "auto"),
        ]
        cur = await conn.execute(
            "SELECT entity_key, origin FROM decisions WHERE entity = 'generation_run'"
        )
        assert [(r["entity_key"], r["origin"]) for r in await cur.fetchall()] == [(1, "migration")]
        assert await backfill_run_rejection_origin(conn) == 0
    finally:
        await conn.close()


@pytest.mark.anyio
@pytest.mark.aiosqlite_serial
async def test_run_migrations_dedupes_multiple_primary_accounts(tmp_path):
    """#733: a legacy DB corrupted with >1 primary account is collapsed to a
    single primary (lowest id wins) before the single-primary unique index is
    created — otherwise the index creation would fail."""
    conn = await _connect(str(tmp_path / "double_primary.db"))
    try:
        await conn.executescript("""
            CREATE TABLE settings (key TEXT PRIMARY KEY, value TEXT NOT NULL);
            CREATE TABLE accounts (
                id INTEGER PRIMARY KEY,
                phone TEXT UNIQUE NOT NULL,
                session_string TEXT NOT NULL,
                is_primary INTEGER DEFAULT 0
            );
        """)
        await conn.execute(
            "INSERT INTO accounts (id, phone, session_string, is_primary) VALUES (1, '+71', 's1', 1)"
        )
        await conn.execute(
            "INSERT INTO accounts (id, phone, session_string, is_primary) VALUES (2, '+72', 's2', 1)"
        )
        await conn.commit()

        await run_migrations(conn)

        cur = await conn.execute("SELECT id FROM accounts WHERE is_primary = 1")
        primaries = [row["id"] for row in await cur.fetchall()]
        assert primaries == [1], "lowest-id primary kept, others demoted"

        cur = await conn.execute(
            "SELECT name FROM sqlite_master WHERE type='index' AND name = ?",
            ("idx_accounts_single_primary",),
        )
        assert await cur.fetchone() is not None
    finally:
        await conn.close()


@pytest.mark.anyio
@pytest.mark.aiosqlite_serial
async def test_run_migrations_rebuilds_legacy_collection_tasks_channel_id_notnull(tmp_path):
    conn = await _connect(str(tmp_path / "legacy_collection_tasks.db"))
    try:
        await conn.executescript("""
            CREATE TABLE collection_tasks (
                id INTEGER PRIMARY KEY,
                channel_id INTEGER NOT NULL,
                channel_title TEXT,
                status TEXT DEFAULT 'pending',
                messages_collected INTEGER DEFAULT 0,
                created_at TEXT DEFAULT (datetime('now'))
            );
        """)
        await conn.execute(
            "INSERT INTO collection_tasks (id, channel_id, channel_title) VALUES (1, 0, 'All')"
        )
        await conn.execute(
            "INSERT INTO collection_tasks (id, channel_id, channel_title) VALUES (2, -1001, 'Chan')"
        )
        await conn.execute(
            "INSERT INTO collection_tasks (id, channel_id, channel_title) VALUES (3, 777, 'Other')"
        )
        await conn.commit()

        await run_migrations(conn)

        cur = await conn.execute("PRAGMA table_info(collection_tasks)")
        columns = {row["name"]: row for row in await cur.fetchall()}
        assert bool(columns["channel_id"]["notnull"]) is False
        assert "task_type" in columns

        cur = await conn.execute("SELECT channel_id, task_type FROM collection_tasks WHERE id = 1")
        row = await _fetchone(cur)
        assert row["channel_id"] is None
        assert row["task_type"] == "stats_all"

        # Regression (#868 review): the rebuild copies the snapshot, drops, and renames
        # under ONE BEGIN IMMEDIATE — every original row must survive the swap, not just
        # the first. (The snapshot-then-swap window was previously outside the lock, so a
        # concurrent writer could be lost; here we at least lock down full data retention.)
        cur = await conn.execute("SELECT id, channel_id FROM collection_tasks ORDER BY id")
        rows = {r["id"]: r["channel_id"] for r in await cur.fetchall()}
        assert rows == {1: None, 2: -1001, 3: 777}

        await conn.execute(
            "INSERT INTO collection_tasks (channel_id, channel_title, task_type) "
            "VALUES (NULL, 'Stats', 'stats_all')"
        )
        await conn.commit()

        # Idempotent: re-running migrations on the already-rebuilt table is a no-op
        # (channel_id is now nullable, so the rebuild branch is skipped) and must not
        # drop the row just inserted or leave a dangling transaction.
        await run_migrations(conn)
        cur = await conn.execute("SELECT COUNT(*) AS c FROM collection_tasks")
        assert (await _fetchone(cur))["c"] == 4
    finally:
        await conn.close()


_LEGACY_DM_JOURNAL = """
    CREATE TABLE incoming_dms (
        id INTEGER PRIMARY KEY,
        phone TEXT NOT NULL,
        chat_id INTEGER NOT NULL,
        message_id INTEGER NOT NULL,
        text TEXT,
        message_date TEXT,
        received_at TEXT DEFAULT (datetime('now')),
        processed INTEGER NOT NULL DEFAULT 0,
        UNIQUE(phone, chat_id, message_id)
    );
    CREATE TABLE dm_reply_drafts (
        id INTEGER PRIMARY KEY,
        incoming_dm_id INTEGER NOT NULL UNIQUE,
        phone TEXT NOT NULL,
        chat_id INTEGER NOT NULL,
        reply_text TEXT NOT NULL,
        status TEXT NOT NULL DEFAULT 'draft',
        created_at TEXT DEFAULT (datetime('now')),
        updated_at TEXT DEFAULT (datetime('now')),
        sent_message_id INTEGER
    );
"""
_PHONE = "+79000000001"


@pytest.mark.anyio
@pytest.mark.aiosqlite_serial
async def test_run_migrations_never_hand_a_journal_id_to_two_messages(tmp_path):
    """#2078: a reply draft outlives the 24-hour journal row it answers and points at
    it by id. A plain rowid restarts from 1 once the prune has emptied the journal,
    so a new message was answered to as "already drafted"."""
    conn = await _connect(str(tmp_path / "legacy_incoming_dms.db"))
    try:
        await conn.executescript(_LEGACY_DM_JOURNAL + """
            INSERT INTO incoming_dms (phone, chat_id, message_id, text, received_at)
                VALUES ('+79000000001', 555, 9, 'same chat, newer than the draft on its number',
                        datetime('now'));
            INSERT INTO incoming_dms (phone, chat_id, message_id, text, received_at)
                VALUES ('+79000000001', 555, 7, 'answered by its own draft', datetime('now', '-1 hour'));
            INSERT INTO incoming_dms (phone, chat_id, message_id, text, received_at)
                VALUES ('+79000000001', 900, 3, 'another chat than the draft on its number',
                        datetime('now', '-5 minutes'));
            INSERT INTO dm_reply_drafts (incoming_dm_id, phone, chat_id, reply_text, status, created_at)
                VALUES (1, '+79000000001', 555, 'answer to a message that left the journal', 'sent',
                        datetime('now', '-2 days'));
            INSERT INTO dm_reply_drafts (incoming_dm_id, phone, chat_id, reply_text, status, created_at)
                VALUES (2, '+79000000001', 555, 'its own draft', 'approved', datetime('now', '-30 minutes'));
            INSERT INTO dm_reply_drafts (incoming_dm_id, phone, chat_id, reply_text, status, created_at)
                VALUES (3, '+79000000001', 901, 'answer in another chat', 'draft', datetime('now', '-1 minute'));
            INSERT INTO dm_reply_drafts (incoming_dm_id, phone, chat_id, reply_text, status, created_at)
                VALUES (5, '+79000000001', 556, 'answer to one more that left', 'draft',
                        datetime('now', '-3 days'));
        """)
        await conn.commit()

        await run_migrations(conn)

        cur = await conn.execute("SELECT sql FROM sqlite_master WHERE name='incoming_dms'")
        assert "AUTOINCREMENT" in (await _fetchone(cur))[0]
        # A row whose number a draft holds that is older than the row or answers another
        # conversation is not that draft's incoming: it moves past every id the drafts use.
        cur = await conn.execute("SELECT id, chat_id, message_id FROM incoming_dms ORDER BY id")
        assert [(row["id"], row["chat_id"], row["message_id"]) for row in await cur.fetchall()] == [
            (2, 555, 7), (6, 555, 9), (8, 900, 3)]
        cur = await conn.execute("SELECT incoming_dm_id, reply_text FROM dm_reply_drafts ORDER BY incoming_dm_id")
        assert [(tuple(row)) for row in await cur.fetchall()] == [
            (1, "answer to a message that left the journal"), (2, "its own draft"),
            (3, "answer in another chat"), (5, "answer to one more that left")]

        await conn.executemany(
            "INSERT INTO incoming_dms (phone, chat_id, message_id) VALUES ('+79000000001', 555, ?)", [(11,), (12,)]
        )
        cur = await conn.execute("SELECT id, message_id FROM incoming_dms WHERE message_id IN (11, 12) ORDER BY id")
        assert [(row["id"], row["message_id"]) for row in await cur.fetchall()] == [(9, 11), (10, 12)]

        # Idempotent, and the canonical schema's index is back on the rebuilt table.
        await run_migrations(conn)
        cur = await conn.execute(
            "SELECT name FROM sqlite_master WHERE type='index' AND tbl_name='incoming_dms'"
        )
        assert "idx_incoming_dms_received_at" in {row["name"] for row in await cur.fetchall()}
        cur = await conn.execute("SELECT COUNT(*) AS c FROM incoming_dms WHERE id=6")
        assert (await _fetchone(cur))["c"] == 1
    finally:
        await conn.close()


@pytest.mark.anyio
@pytest.mark.aiosqlite_serial
async def test_run_migrations_start_the_journal_above_the_drafts_of_pruned_rows(tmp_path):
    """#2078: the counter does not stop at the rows still in the journal. A draft keeps
    the id of the row the prune took — with an empty journal that id came back."""
    conn = await _connect(str(tmp_path / "legacy_emptied_incoming_dms.db"))
    try:
        await conn.executescript(_LEGACY_DM_JOURNAL + f"""
            INSERT INTO dm_reply_drafts (incoming_dm_id, phone, chat_id, reply_text, status)
                VALUES (1, '{_PHONE}', 555, 'the first answer ever', 'sent'),
                       (5, '{_PHONE}', 556, 'answer to the fifth message', 'draft');
        """)
        await conn.commit()

        await run_migrations(conn)
        await conn.executemany(
            "INSERT INTO incoming_dms (phone, chat_id, message_id) VALUES (?, 555, ?)",
            [(_PHONE, 100), (_PHONE, 101)],
        )

        cur = await conn.execute("SELECT id, message_id FROM incoming_dms ORDER BY id")
        assert [(row["id"], row["message_id"]) for row in await cur.fetchall()] == [(6, 100), (7, 101)]
    finally:
        await conn.close()


@pytest.mark.anyio
@pytest.mark.aiosqlite_serial
async def test_legacy_data_migration_helpers_preserve_upgrade_contracts(tmp_path):
    conn = await _connect(str(tmp_path / "legacy_helpers.db"))
    try:
        provider_payload = json.dumps(
            [
                {"provider": "zai", "plain_fields": {"base_url": "https://api.z.ai/api/anthropic"}},
                {"provider": "zai", "plain_fields": {"base_url": ""}},
            ]
        )
        permissions_payload = json.dumps({"list_dialogs": False})
        await conn.executescript("""
            CREATE TABLE settings (key TEXT PRIMARY KEY, value TEXT NOT NULL);
            CREATE TABLE message_embeddings (message_id INTEGER PRIMARY KEY, embedding BLOB NOT NULL);
            CREATE TABLE vec_messages (message_id INTEGER PRIMARY KEY, embedding TEXT);
        """)
        await conn.execute(
            "INSERT INTO settings (key, value) VALUES ('agent_deepagents_providers_v1', ?)",
            (provider_payload,),
        )
        await conn.execute(
            "INSERT INTO settings (key, value) VALUES ('agent_tool_permissions', ?)",
            (permissions_payload,),
        )
        await conn.execute(
            "INSERT INTO vec_messages (message_id, embedding) VALUES (1, '[0.1, 0.2]')"
        )
        await conn.commit()

        await _migrate_vec_to_portable(conn)
        await _migrate_zai_legacy_base_url(conn)
        await _migrate_zai_empty_base_url_to_coding(conn)
        await _migrate_tool_permission_key(conn, "list_dialogs", "search_dialogs")

        cur = await conn.execute("SELECT COUNT(*) AS cnt FROM message_embeddings")
        assert (await _fetchone(cur))["cnt"] == 0
        cur = await conn.execute("SELECT value FROM settings WHERE key = 'agent_deepagents_providers_v1'")
        provider_rows = json.loads((await _fetchone(cur))["value"])
        assert provider_rows[0]["plain_fields"]["base_url"] == "https://api.z.ai/api/paas/v4"
        assert provider_rows[1]["plain_fields"]["base_url"] == "https://api.z.ai/api/coding/paas/v4"
        cur = await conn.execute("SELECT value FROM settings WHERE key = 'agent_tool_permissions'")
        permissions = json.loads((await _fetchone(cur))["value"])
        assert permissions == {"search_dialogs": False}
    finally:
        await conn.close()


@pytest.mark.anyio
@pytest.mark.aiosqlite_serial
async def test_legacy_ledger_rows_are_grandfathered_as_confirmed(tmp_path):
    """#2209 (2b): ledger rows that predate the confirmed-send stamp are legacy
    deliveries — stamping them at the upgrade keeps the first restart after it
    from redelivering old alerts (the accepted-duplicate semantics apply to
    reservations written AFTER the upgrade, released by startup recovery). A
    reservation written after the upgrade stays unconfirmed: re-running the
    migrations must never stamp it — the worker-start release owns it."""
    conn = await _connect(str(tmp_path / "legacy_ledger.db"))
    try:
        await conn.executescript("""
            CREATE TABLE notified_messages (
                query_id    INTEGER NOT NULL,
                channel_id  INTEGER NOT NULL,
                message_id  INTEGER NOT NULL,
                notified_at TEXT NOT NULL DEFAULT (datetime('now')),
                PRIMARY KEY (query_id, channel_id, message_id)
            );
        """)
        await conn.execute(
            "INSERT INTO notified_messages (query_id, channel_id, message_id, notified_at) "
            "VALUES (1, 100, 1, '2026-01-01 00:00:00')"
        )
        await conn.commit()

        await run_migrations(conn)

        cur = await conn.execute("SELECT confirmed_at FROM notified_messages WHERE message_id = 1")
        row = await _fetchone(cur)
        assert row["confirmed_at"] == "2026-01-01 00:00:00"

        # Idempotent: a post-upgrade reservation stays unconfirmed across
        # re-runs, so only startup recovery releases it.
        await conn.execute(
            "INSERT INTO notified_messages (query_id, channel_id, message_id) VALUES (1, 100, 2)"
        )
        await conn.commit()
        await run_migrations(conn)
        cur = await conn.execute("SELECT confirmed_at FROM notified_messages WHERE message_id = 2")
        row = await _fetchone(cur)
        assert row["confirmed_at"] is None
    finally:
        await conn.close()


@pytest.mark.anyio
@pytest.mark.aiosqlite_serial
async def test_a_crashed_upgrade_still_stamps_legacy_rows(tmp_path):
    """The crash window between the column's ALTER and the stamp (#2209 review).

    The ALTER commits on its own (autocommit), so a crash after it and before
    the stamp leaves the column in place with every legacy row unstamped — and
    the worker-start release would then read each legacy delivery as an
    unconfirmed reservation and redeliver the channel's whole 24 h window. The
    stamp is therefore gated by its settings marker, not by the column's
    presence: a crashed upgrade stamps on the next startup.
    """
    conn = await _connect(str(tmp_path / "crashed_upgrade.db"))
    try:
        await conn.executescript("""
            CREATE TABLE settings (key TEXT PRIMARY KEY, value TEXT NOT NULL);
            CREATE TABLE notified_messages (
                query_id    INTEGER NOT NULL,
                channel_id  INTEGER NOT NULL,
                message_id  INTEGER NOT NULL,
                notified_at TEXT NOT NULL DEFAULT (datetime('now')),
                confirmed_at TEXT,
                PRIMARY KEY (query_id, channel_id, message_id)
            );
        """)
        await conn.execute(
            "INSERT INTO notified_messages (query_id, channel_id, message_id, notified_at) "
            "VALUES (1, 100, 1, '2026-01-01 00:00:00')"
        )
        await conn.commit()

        await run_migrations(conn)

        cur = await conn.execute("SELECT confirmed_at FROM notified_messages WHERE message_id = 1")
        assert (await _fetchone(cur))["confirmed_at"] == "2026-01-01 00:00:00"
        cur = await conn.execute(
            "SELECT value FROM settings WHERE key = '_migration_notification_ledger_confirm_stamp_v1'"
        )
        assert await cur.fetchone() is not None
    finally:
        await conn.close()


async def _fts_match_ids(conn: aiosqlite.Connection, query: str) -> list[int]:
    cur = await conn.execute(
        "SELECT rowid FROM messages_fts WHERE messages_fts MATCH ? ORDER BY rowid",
        (query,),
    )
    return [row["rowid"] for row in await cur.fetchall()]


async def _index_names(conn: aiosqlite.Connection, table: str) -> set[str]:
    cur = await conn.execute(
        "SELECT name FROM sqlite_master WHERE type='index' AND tbl_name = ?",
        (table,),
    )
    return {row["name"] for row in await cur.fetchall()}


@pytest.mark.anyio
@pytest.mark.aiosqlite_serial
async def test_backfill_rebuilds_empty_fts_for_existing_messages(tmp_path):
    """An empty FTS index over a non-empty messages table is repopulated (#760)."""
    conn = await _connect(str(tmp_path / "stale_fts.db"))
    try:
        await run_migrations(conn)

        # Insert messages, then wipe the FTS index to simulate a database whose
        # rows predate messages_fts (or a dump/restore that never indexed them).
        await conn.execute(
            "INSERT INTO messages (channel_id, message_id, date, text) VALUES (?, ?, ?, ?)",
            (111, 1, "2026-01-01T00:00:00", "привет мир"),
        )
        await conn.execute(
            "INSERT INTO messages (channel_id, message_id, date, text) VALUES (?, ?, ?, ?)",
            (111, 2, "2026-01-02T00:00:00", "погода сегодня хорошая"),
        )
        await conn.execute("INSERT INTO messages_fts(messages_fts) VALUES('delete-all')")
        await conn.commit()
        assert await _fts_match_ids(conn, "привет") == []  # index is now empty

        await _backfill_messages_fts_if_empty(conn)
        await conn.commit()

        assert await _fts_match_ids(conn, "привет") == [1]
        assert await _fts_match_ids(conn, "погода") == [2]
    finally:
        await conn.close()


@pytest.mark.anyio
@pytest.mark.aiosqlite_serial
async def test_run_migrations_drops_obsolete_idx_messages_text(tmp_path):
    """idx_messages_text is a ~21 GB dead weight (#760): dropped on existing DBs,
    never recreated, and the other messages indexes are left intact."""
    conn = await _connect(str(tmp_path / "with_text_index.db"))
    try:
        # Stand up a legacy DB that still carries the obsolete index.
        await conn.executescript("""
            CREATE TABLE settings (key TEXT PRIMARY KEY, value TEXT NOT NULL);
            CREATE TABLE messages (
                id INTEGER PRIMARY KEY,
                channel_id INTEGER NOT NULL,
                message_id INTEGER NOT NULL,
                text TEXT,
                date TEXT NOT NULL,
                UNIQUE(channel_id, message_id)
            );
            CREATE INDEX idx_messages_text ON messages(text);
        """)
        await conn.commit()
        assert "idx_messages_text" in await _index_names(conn, "messages")

        await run_migrations(conn)

        indexes = await _index_names(conn, "messages")
        # The obsolete index is gone and the schema does not recreate it.
        assert "idx_messages_text" not in indexes
        # The still-useful indexes the schema does declare are untouched.
        assert {"idx_messages_channel_date", "idx_messages_date"} <= indexes
    finally:
        await conn.close()


@pytest.mark.anyio
@pytest.mark.aiosqlite_serial
async def test_backfill_is_idempotent_and_skips_populated_index(tmp_path):
    """Re-running the backfill must not duplicate rows or error on a full index."""
    conn = await _connect(str(tmp_path / "populated_fts.db"))
    try:
        await run_migrations(conn)
        await conn.execute(
            "INSERT INTO messages (channel_id, message_id, date, text) VALUES (?, ?, ?, ?)",
            (222, 1, "2026-01-01T00:00:00", "уникальное слово"),
        )
        await conn.commit()

        # Trigger already indexed the row; backfill should detect a populated
        # index and skip the rebuild entirely.
        await _backfill_messages_fts_if_empty(conn)
        await _backfill_messages_fts_if_empty(conn)
        await conn.commit()

        assert await _fts_match_ids(conn, "уникальное") == [1]
    finally:
        await conn.close()


@pytest.mark.anyio
@pytest.mark.aiosqlite_serial
async def test_backfill_noop_on_empty_messages(tmp_path):
    """No messages → nothing to index, and no error."""
    conn = await _connect(str(tmp_path / "empty.db"))
    try:
        await run_migrations(conn)
        await _backfill_messages_fts_if_empty(conn)
        assert await _fts_match_ids(conn, "что угодно") == []
    finally:
        await conn.close()


@pytest.mark.anyio
@pytest.mark.aiosqlite_serial
async def test_run_migrations_idx_messages_text_drop_is_idempotent(tmp_path):
    """A fresh DB never has the index; running migrations twice must not error."""
    conn = await _connect(str(tmp_path / "fresh_no_index.db"))
    try:
        await run_migrations(conn)
        await run_migrations(conn)
        assert "idx_messages_text" not in await _index_names(conn, "messages")
    finally:
        await conn.close()


@pytest.mark.anyio
@pytest.mark.aiosqlite_serial
async def test_run_migrations_backfills_message_reactions_date(tmp_path):
    """Legacy reaction rows get their date filled from the parent message (#760),
    and the date-emoji index is created."""
    conn = await _connect(str(tmp_path / "legacy_reactions.db"))
    try:
        # Legacy schema: message_reactions WITHOUT a date column.
        await conn.executescript("""
            CREATE TABLE settings (key TEXT PRIMARY KEY, value TEXT NOT NULL);
            CREATE TABLE messages (
                id INTEGER PRIMARY KEY,
                channel_id INTEGER NOT NULL,
                message_id INTEGER NOT NULL,
                text TEXT,
                date TEXT NOT NULL,
                UNIQUE(channel_id, message_id)
            );
            CREATE TABLE message_reactions (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                channel_id INTEGER NOT NULL,
                message_id INTEGER NOT NULL,
                emoji TEXT NOT NULL,
                count INTEGER NOT NULL DEFAULT 0,
                UNIQUE(channel_id, message_id, emoji)
            );
        """)
        await conn.execute(
            "INSERT INTO messages (channel_id, message_id, date, text) VALUES (?, ?, ?, ?)",
            (100, 1, "2026-06-01T12:00:00", "hi"),
        )
        await conn.execute(
            "INSERT INTO message_reactions (channel_id, message_id, emoji, count) VALUES (?, ?, ?, ?)",
            (100, 1, "👍", 5),
        )
        await conn.commit()

        await run_migrations(conn)

        # Column added, index created, legacy row backfilled from the message.
        assert "date" in await _columns(conn, "message_reactions")
        cur = await conn.execute(
            "SELECT name FROM sqlite_master WHERE type='index' AND name = ?",
            ("idx_message_reactions_date_emoji",),
        )
        assert await cur.fetchone() is not None
        cur = await conn.execute(
            "SELECT date FROM message_reactions WHERE channel_id = 100 AND message_id = 1"
        )
        assert (await _fetchone(cur))["date"] == "2026-06-01T12:00:00"

        # Backfill is gated: a second run is a no-op (flag set) and does not error.
        await run_migrations(conn)
        cur = await conn.execute(
            "SELECT value FROM settings WHERE key = '_migration_reactions_date_backfill_v1'"
        )
        assert (await _fetchone(cur))["value"] == "1"

        # Regression (PR #945 review): the date-emoji index must NOT be built up
        # front with the other repair indexes — that would force the 6.8M-row
        # backfill UPDATE to maintain it per row. It is created by the backfill
        # function itself, after the UPDATE.
        assert not any("idx_message_reactions_date_emoji" in s for s in SCHEMA_REPAIR_INDEXES)
    finally:
        await conn.close()


@pytest.mark.anyio
@pytest.mark.aiosqlite_serial
async def test_run_migrations_relabels_linked_channel_post_copies(tmp_path):
    """Copies of a linked channel's posts in its discussion group were stored as
    members (``sender_kind='user'``, #1793): the one-off backfill makes them
    ``'channel'`` and leaves real members alone."""
    conn = await _connect(str(tmp_path / "linked_channel.db"))
    try:
        await run_migrations(conn)
        await conn.execute("DELETE FROM settings WHERE key = '_migration_linked_channel_sender_kind_v1'")
        await conn.executemany(
            "INSERT INTO channels (channel_id, channel_type, linked_chat_id) VALUES (?, ?, ?)",
            [(100, "supergroup", 200), (200, "channel", 100)],
        )
        insert = (
            "INSERT INTO messages (channel_id, message_id, sender_id, forward_from_channel_id, sender_kind, date)"
            " VALUES (?, ?, ?, ?, ?, '2026-11-01T00:00:00')"
        )
        await conn.executemany(
            insert,
            [
                (100, 1, 200, 200, "user"),  # copy of the linked channel's own post
                (100, 2, 200, 300, "user"),  # copy of its repost of another channel
                (100, 3, 555, None, "user"),  # member
                (100, 4, 556, 300, "user"),  # member forwarding a channel post
                (100, 5, None, None, "anonymous_admin"),
                (400, 1, 500, 500, "user"),  # auto-copy in a chat with no linked_chat_id on record
            ],
        )
        await conn.commit()

        await run_migrations(conn)

        cur = await conn.execute("SELECT channel_id, message_id, sender_kind FROM messages")
        kinds = {(row["channel_id"], row["message_id"]): row["sender_kind"] for row in await cur.fetchall()}
        assert kinds == {
            (100, 1): "channel",
            (100, 2): "channel",
            (100, 3): "user",
            (100, 4): "user",
            (100, 5): "anonymous_admin",
            (400, 1): "channel",
        }

        # One-off: the full-table scan does not repeat on every boot.
        await conn.execute(insert, (100, 6, 200, 200, "user"))
        await conn.commit()
        await run_migrations(conn)
        cur = await conn.execute("SELECT sender_kind FROM messages WHERE channel_id = 100 AND message_id = 6")
        row = await _fetchone(cur)
        assert row["sender_kind"] == "user"
    finally:
        await conn.close()


@pytest.mark.anyio
@pytest.mark.aiosqlite_serial
async def test_reactions_date_index_recreated_when_flag_set_but_index_missing(tmp_path):
    """Regression (PR #945 cycle-2 review): the date-emoji index creation must NOT
    be gated by the backfill flag. A DB carrying the flag but missing the index
    (version skew / partial repair) must still get the index recreated, since the
    backfill function is now the only creation path."""
    conn = await _connect(str(tmp_path / "flag_no_index.db"))
    try:
        await run_migrations(conn)
        # Simulate version skew: flag is set, but the index was dropped.
        await conn.execute("DROP INDEX IF EXISTS idx_message_reactions_date_emoji")
        await conn.execute(
            "INSERT OR REPLACE INTO settings (key, value) "
            "VALUES ('_migration_reactions_date_backfill_v1', '1')"
        )
        await conn.commit()
        cur = await conn.execute(
            "SELECT name FROM sqlite_master WHERE type='index' AND name = ?",
            ("idx_message_reactions_date_emoji",),
        )
        assert await cur.fetchone() is None  # index gone, flag still set

        await run_migrations(conn)

        # Index is recreated despite the flag being set (UPDATE stays skipped).
        cur = await conn.execute(
            "SELECT name FROM sqlite_master WHERE type='index' AND name = ?",
            ("idx_message_reactions_date_emoji",),
        )
        assert await cur.fetchone() is not None
    finally:
        await conn.close()


@pytest.mark.anyio
@pytest.mark.aiosqlite_serial
async def test_fts_backfill_no_crash_when_docsize_shadow_missing(tmp_path):
    """Regression (CI): _backfill_messages_fts_if_empty must not raise on a schema
    where messages_fts exists but its messages_fts_docsize shadow table does not
    (partial/legacy schema, or a SQLite without the expected FTS5 layout). Probing
    the shadow table directly would raise 'no such table'."""
    conn = await _connect(str(tmp_path / "fts_no_docsize.db"))
    try:
        # A plain (non-virtual) messages_fts with no docsize shadow table.
        await conn.executescript("""
            CREATE TABLE messages_fts (text TEXT);
            CREATE TABLE messages (
                id INTEGER PRIMARY KEY,
                channel_id INTEGER NOT NULL,
                message_id INTEGER NOT NULL,
                date TEXT NOT NULL,
                text TEXT
            );
        """)
        await conn.commit()

        # Must return cleanly instead of raising OperationalError.
        await _backfill_messages_fts_if_empty(conn)
    finally:
        await conn.close()


@pytest.mark.anyio
@pytest.mark.aiosqlite_serial
async def test_initial_analyze_seeds_planner_statistics(tmp_path):
    """The one-off ANALYZE populates sqlite_stat1 on a DB with data so the planner
    is no longer blind (#760), and the settings gate makes it idempotent."""
    conn = await _connect(str(tmp_path / "no_stats.db"))
    try:
        await run_migrations(conn)
        # Give the indexed table enough rows that ANALYZE records statistics.
        await conn.executemany(
            "INSERT INTO messages (channel_id, message_id, date, text) VALUES (?, ?, ?, ?)",
            [(777, i, "2026-01-01T00:00:00", f"row {i}") for i in range(50)],
        )
        await conn.commit()

        # run_migrations already set the gate (and ran ANALYZE on the then-empty
        # table). Clear the gate and re-run so ANALYZE records real statistics for
        # the now-populated table.
        await conn.execute("DELETE FROM settings WHERE key = '_migration_analyze_v1'")
        await conn.commit()

        await _ensure_initial_analyze(conn)
        await conn.commit()

        # sqlite_stat1 now holds actual row-count statistics for messages.
        cur = await conn.execute(
            "SELECT count(*) AS n FROM sqlite_stat1 WHERE tbl = 'messages'"
        )
        assert (await _fetchone(cur))["n"] > 0
        cur = await conn.execute("SELECT value FROM settings WHERE key = '_migration_analyze_v1'")
        assert (await _fetchone(cur))["value"] == "1"  # gate set

        # Second call short-circuits on the gate and must not error.
        await _ensure_initial_analyze(conn)
    finally:
        await conn.close()
