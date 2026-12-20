from __future__ import annotations

import aiosqlite
import pytest

from tg_agent.database.migrations import (
    _no_rowid_reuse_for_pipelines_and_runs,
    ensure_columns,
    ensure_indexes,
    run_migrations,
    table_columns,
)


@pytest.fixture
async def fresh_db():
    db = await aiosqlite.connect(":memory:")
    db.row_factory = aiosqlite.Row
    yield db
    await db.close()


async def _columns(db: aiosqlite.Connection, table: str) -> set[str]:
    cur = await db.execute(f"PRAGMA table_info({table})")
    return {row["name"] for row in await cur.fetchall()}


@pytest.mark.anyio
async def test_table_columns_returns_empty_for_missing_table(fresh_db):
    assert await table_columns(fresh_db, "missing_table") == set()


@pytest.mark.anyio
async def test_ensure_columns_adds_only_missing_columns(fresh_db):
    await fresh_db.execute("CREATE TABLE sample (id INTEGER PRIMARY KEY, existing TEXT)")
    await ensure_columns(
        fresh_db,
        "sample",
        {
            "existing": "existing TEXT",
            "added": "added INTEGER DEFAULT 0",
        },
    )
    await ensure_columns(fresh_db, "sample", {"added": "added INTEGER DEFAULT 0"})

    cols = await _columns(fresh_db, "sample")
    assert cols == {"id", "existing", "added"}


@pytest.mark.anyio
async def test_ensure_indexes_is_idempotent(fresh_db):
    await fresh_db.execute("CREATE TABLE sample (id INTEGER PRIMARY KEY, value TEXT)")
    await ensure_indexes(
        fresh_db,
        ("CREATE INDEX IF NOT EXISTS idx_sample_value ON sample(value)",),
    )
    await ensure_indexes(
        fresh_db,
        ("CREATE INDEX IF NOT EXISTS idx_sample_value ON sample(value)",),
    )
    cur = await fresh_db.execute("SELECT name FROM sqlite_master WHERE type='index' AND name='idx_sample_value'")
    assert await cur.fetchone() is not None


@pytest.mark.anyio
async def test_run_migrations_repairs_minimal_legacy_schema(fresh_db):
    await fresh_db.executescript("""
        CREATE TABLE messages (
            id INTEGER PRIMARY KEY,
            channel_id INTEGER NOT NULL,
            message_id INTEGER NOT NULL,
            text TEXT,
            date TEXT NOT NULL,
            UNIQUE(channel_id, message_id)
        );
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
        CREATE TABLE collection_tasks (
            id INTEGER PRIMARY KEY,
            channel_id INTEGER,
            status TEXT DEFAULT 'pending'
        );
        CREATE TABLE settings (
            key TEXT PRIMARY KEY,
            value TEXT NOT NULL
        );
    """)
    await run_migrations(fresh_db)

    assert {
        "sender_first_name",
        "sender_last_name",
        "sender_username",
        "media_type",
        "topic_id",
        "reactions_json",
        "views",
        "forwards",
        "reply_count",
        "detected_lang",
        "translation_en",
        "translation_custom",
        "forward_from_channel_id",
    } <= await _columns(fresh_db, "messages")
    assert {"is_premium", "flood_wait_until"} <= await _columns(fresh_db, "accounts")
    assert {"channel_type", "preferred_phone"} <= await _columns(fresh_db, "channels")
    assert {"task_type", "run_after", "payload", "parent_task_id", "idempotency_key"} <= await _columns(
        fresh_db, "collection_tasks"
    )


@pytest.mark.anyio
async def test_task_idempotency_key_migration_is_nullable_unique_and_repeatable(fresh_db):
    await fresh_db.executescript("""
        CREATE TABLE collection_tasks (
            id INTEGER PRIMARY KEY,
            channel_id INTEGER,
            status TEXT DEFAULT 'pending'
        );
        INSERT INTO collection_tasks (id) VALUES (1), (2);
    """)
    await run_migrations(fresh_db)
    cur = await fresh_db.execute("SELECT idempotency_key FROM collection_tasks ORDER BY id")
    assert [row[0] for row in await cur.fetchall()] == [None, None]
    await fresh_db.execute("INSERT INTO collection_tasks (idempotency_key) VALUES ('send-1')")
    await fresh_db.commit()

    await run_migrations(fresh_db)
    cur = await fresh_db.execute("SELECT id FROM collection_tasks WHERE idempotency_key = 'send-1'")
    assert (await cur.fetchone())[0] == 3
    with pytest.raises(aiosqlite.IntegrityError):
        await fresh_db.execute("INSERT INTO collection_tasks (idempotency_key) VALUES ('send-1')")


@pytest.mark.anyio
async def test_run_migrations_adds_the_unconfirmed_nudge_marker_to_legacy_ping_monitors(fresh_db):
    """#2063: a ping_monitors table from before the marker keeps its rows and gains the column."""
    await fresh_db.executescript("""
        CREATE TABLE ping_monitors (
            id INTEGER PRIMARY KEY,
            phone TEXT NOT NULL,
            dialog_id INTEGER NOT NULL,
            dialog_title TEXT,
            is_active INTEGER NOT NULL DEFAULT 1,
            silence_threshold_days INTEGER NOT NULL DEFAULT 30,
            nudge_text TEXT NOT NULL,
            cycle_count INTEGER NOT NULL DEFAULT 0,
            last_checked_at TEXT,
            last_incoming_message_at TEXT,
            last_outgoing_message_at TEXT,
            last_nudge_sent_at TEXT,
            error TEXT,
            created_at TEXT DEFAULT (datetime('now')),
            UNIQUE(phone, dialog_id)
        );
        INSERT INTO ping_monitors (id, phone, dialog_id, nudge_text) VALUES (1, '+100', 777, 'hi');
    """)

    await run_migrations(fresh_db)

    assert "nudge_unconfirmed_at" in await _columns(fresh_db, "ping_monitors")
    cur = await fresh_db.execute("SELECT phone, nudge_unconfirmed_at FROM ping_monitors WHERE id = 1")
    assert tuple(await cur.fetchone()) == ("+100", None)
    await run_migrations(fresh_db)


@pytest.mark.anyio
async def test_run_migrations_adds_the_claim_holder_to_a_legacy_auto_upload_ledger(fresh_db):
    """#2114: a ledger from before a claim kept its holder gains the columns; the
    claim an old version left reads as held by nobody."""
    await fresh_db.executescript("""
        CREATE TABLE photo_auto_upload_jobs (
            id INTEGER PRIMARY KEY,
            phone TEXT NOT NULL,
            target_dialog_id INTEGER NOT NULL,
            target_title TEXT,
            target_type TEXT,
            folder_path TEXT NOT NULL,
            send_mode TEXT NOT NULL DEFAULT 'album',
            caption TEXT,
            interval_minutes INTEGER NOT NULL DEFAULT 60,
            is_active INTEGER NOT NULL DEFAULT 1,
            error TEXT,
            last_run_at TEXT,
            last_seen_marker TEXT,
            created_at TEXT DEFAULT (datetime('now'))
        );
        INSERT INTO photo_auto_upload_jobs (id, phone, target_dialog_id, folder_path) VALUES (1, '+100', 777, '/tmp/p');
        CREATE TABLE photo_auto_upload_files (
            id INTEGER PRIMARY KEY,
            job_id INTEGER NOT NULL,
            file_path TEXT NOT NULL,
            sent_at TEXT DEFAULT (datetime('now')),
            UNIQUE(job_id, file_path),
            FOREIGN KEY (job_id) REFERENCES photo_auto_upload_jobs(id)
        );
        INSERT INTO photo_auto_upload_files (job_id, file_path, sent_at) VALUES (1, '/tmp/p/a.jpg', NULL);
    """)

    await run_migrations(fresh_db)

    assert {"claim_pid", "claim_start_identity"} <= await _columns(fresh_db, "photo_auto_upload_files")
    cur = await fresh_db.execute("SELECT file_path, claim_pid, claim_start_identity FROM photo_auto_upload_files")
    assert tuple(await cur.fetchone()) == ("/tmp/p/a.jpg", None, None)
    await run_migrations(fresh_db)


@pytest.mark.anyio
async def test_run_migrations_adds_the_claim_holder_to_legacy_photo_batch_items(fresh_db):
    """#2125: an item table from before a RUNNING row kept its holder gains the
    columns; the rows an old version left read as held by nobody."""
    await fresh_db.executescript("""
        CREATE TABLE photo_batches (
            id INTEGER PRIMARY KEY,
            phone TEXT NOT NULL,
            target_dialog_id INTEGER NOT NULL,
            send_mode TEXT NOT NULL DEFAULT 'album',
            status TEXT NOT NULL DEFAULT 'pending',
            created_at TEXT DEFAULT (datetime('now'))
        );
        INSERT INTO photo_batches (id, phone, target_dialog_id) VALUES (1, '+100', 777);
        CREATE TABLE photo_batch_items (
            id INTEGER PRIMARY KEY,
            batch_id INTEGER,
            phone TEXT NOT NULL,
            target_dialog_id INTEGER NOT NULL,
            file_paths TEXT NOT NULL,
            send_mode TEXT NOT NULL DEFAULT 'album',
            caption TEXT,
            schedule_at TEXT,
            status TEXT NOT NULL DEFAULT 'pending',
            error TEXT,
            telegram_message_ids TEXT,
            created_at TEXT DEFAULT (datetime('now')),
            started_at TEXT,
            completed_at TEXT,
            FOREIGN KEY (batch_id) REFERENCES photo_batches(id)
        );
        INSERT INTO photo_batch_items (id, batch_id, phone, target_dialog_id, file_paths, status)
            VALUES (1, 1, '+100', 777, '/tmp/p/a.jpg', 'running');
    """)

    await run_migrations(fresh_db)

    assert {"claim_pid", "claim_start_identity"} <= await _columns(fresh_db, "photo_batch_items")
    cur = await fresh_db.execute("SELECT id, claim_pid, claim_start_identity FROM photo_batch_items")
    assert tuple(await cur.fetchone()) == (1, None, None)
    await run_migrations(fresh_db)


@pytest.mark.anyio
async def test_run_migrations_creates_schema_owned_tables(fresh_db):
    await run_migrations(fresh_db)
    cur = await fresh_db.execute("SELECT name FROM sqlite_master WHERE type='table'")
    tables = {row["name"] for row in await cur.fetchall()}
    assert {
        "search_queries",
        "photo_batches",
        "photo_auto_upload_jobs",
        "generation_runs",
        "notification_bots",
        "agent_threads",
        "agent_messages",
        "message_reactions",
        "message_embeddings_json",
        "generated_images",
        "pipeline_templates",
        "tags",
        "channel_tags",
        "channel_rename_events",
    } <= tables


@pytest.mark.anyio
async def test_run_migrations_preserves_legacy_data_without_rewrites(fresh_db):
    await fresh_db.executescript("""
        CREATE TABLE settings (key TEXT PRIMARY KEY, value TEXT NOT NULL);
        CREATE TABLE messages (
            id INTEGER PRIMARY KEY,
            channel_id INTEGER NOT NULL,
            message_id INTEGER NOT NULL,
            text TEXT,
            reactions_json TEXT,
            forward_from_channel_id INTEGER,
            date TEXT NOT NULL,
            UNIQUE(channel_id, message_id)
        );
    """)
    await fresh_db.execute(
        "INSERT INTO settings (key, value) VALUES ('agent_prompt_template', 'old template')"
    )
    await fresh_db.execute(
        """
        INSERT INTO messages (
            channel_id, message_id, text, reactions_json, forward_from_channel_id, date
        ) VALUES (-100, 1, 'hello', '[{"emoji":"like","count":2}]', -100123456, '2025-01-01')
        """
    )
    await fresh_db.commit()

    await run_migrations(fresh_db)

    cur = await fresh_db.execute("SELECT value FROM settings WHERE key = 'agent_prompt_template'")
    assert (await cur.fetchone())["value"] == "old template"
    cur = await fresh_db.execute("SELECT forward_from_channel_id FROM messages")
    assert (await cur.fetchone())["forward_from_channel_id"] == -100123456
    cur = await fresh_db.execute("SELECT COUNT(*) AS cnt FROM message_reactions")
    assert (await cur.fetchone())["cnt"] == 0


@pytest.mark.anyio
async def test_rowid_reuse_rebuild_keeps_a_legacy_pipeline_and_its_children(fresh_db):
    """#2350 review: a legacy table rebuilds whole — the plain ``INTEGER PRIMARY
    KEY`` DDL carries rows, ALTER-added columns, the index and the child rows of
    both pipeline tables across the AUTOINCREMENT rebuild; the id of a deleted
    top row is never handed out again, and a second start is a no-op."""
    await fresh_db.executescript("""
        CREATE TABLE content_pipelines (
            id INTEGER PRIMARY KEY,
            name TEXT NOT NULL,
            is_active INTEGER DEFAULT 1
        );
        ALTER TABLE content_pipelines ADD COLUMN last_error TEXT;
        CREATE TABLE generation_runs (
            id INTEGER PRIMARY KEY,
            pipeline_id INTEGER REFERENCES content_pipelines(id),
            status TEXT
        );
        CREATE INDEX idx_content_pipelines_active ON content_pipelines(is_active, id);
    """)
    await fresh_db.execute(
        "INSERT INTO content_pipelines (id, name, is_active, last_error) VALUES"
        " (1, 'first', 1, NULL), (2, 'highest', 0, 'boom')"
    )
    await fresh_db.execute(
        "INSERT INTO generation_runs (id, pipeline_id, status) VALUES (1, 2, 'completed')"
    )
    await fresh_db.commit()

    await _no_rowid_reuse_for_pipelines_and_runs(fresh_db)

    # Every row and the column order survived the copy.
    cur = await fresh_db.execute(
        "SELECT id, name, is_active, last_error FROM content_pipelines ORDER BY id"
    )
    assert [tuple(row) for row in await cur.fetchall()] == [
        (1, "first", 1, None),
        (2, "highest", 0, "boom"),
    ]
    cur = await fresh_db.execute("PRAGMA table_info(content_pipelines)")
    assert [row[1] for row in await cur.fetchall()] == [
        "id",
        "name",
        "is_active",
        "last_error",
    ]

    # Both tables are AUTOINCREMENT now, the index and the children stand.
    for table in ("content_pipelines", "generation_runs"):
        cur = await fresh_db.execute(
            "SELECT sql FROM sqlite_master WHERE type='table' AND name=?", (table,)
        )
        assert "AUTOINCREMENT" in (await cur.fetchone())[0]
    cur = await fresh_db.execute(
        "SELECT 1 FROM sqlite_master WHERE type='index' AND name='idx_content_pipelines_active'"
    )
    assert await cur.fetchone() is not None
    cur = await fresh_db.execute(
        "SELECT COUNT(*) AS cnt FROM generation_runs WHERE pipeline_id = 2"
    )
    assert (await cur.fetchone())["cnt"] == 1

    # The deleted top row's id is retired: the next insert takes a fresh one.
    # (The migration left foreign keys on — the child goes first.)
    await fresh_db.execute("DELETE FROM generation_runs WHERE pipeline_id = 2")
    await fresh_db.execute("DELETE FROM content_pipelines WHERE id = 2")
    await fresh_db.execute("INSERT INTO content_pipelines (name) VALUES ('next')")
    await fresh_db.commit()
    cur = await fresh_db.execute("SELECT id, name FROM content_pipelines ORDER BY id")
    assert [tuple(row) for row in await cur.fetchall()] == [(1, "first"), (3, "next")]

    # A second start skips both tables: the data is exactly what it left.
    await _no_rowid_reuse_for_pipelines_and_runs(fresh_db)
    cur = await fresh_db.execute("SELECT id FROM content_pipelines ORDER BY id")
    assert [row[0] for row in await cur.fetchall()] == [1, 3]
    cur = await fresh_db.execute("SELECT name FROM sqlite_sequence WHERE name = 'content_pipelines'")
    assert await cur.fetchone() is not None
