# Channel and group access keys of pool sessions (#1877, tg_agent/telegram/entity_store.py).
# One table for the project DB and the gateway's (pool_storage.CACHE_SCHEMA). `account`
# is the pool's account key (a phone; the account UUID in the gateway), `auth_key_id` the
# login the key belongs to, `date` epoch seconds of the last write.
SESSION_ENTITIES_SQL = (
    "CREATE TABLE IF NOT EXISTS session_entities (account TEXT NOT NULL, auth_key_id TEXT NOT NULL, "
    "id INTEGER NOT NULL, hash INTEGER NOT NULL, username TEXT, phone TEXT, name TEXT, "
    "date INTEGER NOT NULL, PRIMARY KEY (account, id))"
)

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS accounts (
    id INTEGER PRIMARY KEY,
    phone TEXT UNIQUE NOT NULL,
    session_string TEXT NOT NULL,
    is_primary INTEGER DEFAULT 0,
    is_active INTEGER DEFAULT 1,
    active_origin TEXT NOT NULL DEFAULT 'auto',
    flood_wait_until TEXT,
    is_premium INTEGER DEFAULT 0,
    created_at TEXT DEFAULT (datetime('now'))
);

-- At most one primary account (#733): partial unique index on is_primary = 1.
CREATE UNIQUE INDEX IF NOT EXISTS idx_accounts_single_primary
    ON accounts(is_primary) WHERE is_primary = 1;

CREATE TABLE IF NOT EXISTS channels (
    id INTEGER PRIMARY KEY,
    channel_id INTEGER UNIQUE NOT NULL,
    title TEXT,
    username TEXT,
    is_active INTEGER DEFAULT 1,
    active_origin TEXT NOT NULL DEFAULT 'auto',
    last_collected_id INTEGER DEFAULT 0,
    -- The moment the channel's initial collection began (#2164): what was
    -- posted before it is archive — never notified, never rescanned.
    archive_until TEXT,
    added_at TEXT DEFAULT (datetime('now')),
    channel_type TEXT,
    is_filtered INTEGER DEFAULT 0,
    filtered_origin TEXT NOT NULL DEFAULT 'auto',
    username_state TEXT NOT NULL DEFAULT 'known',
    approval_state TEXT NOT NULL DEFAULT 'approved',
    filter_flags TEXT DEFAULT '',
    about TEXT,
    linked_chat_id INTEGER,
    has_comments INTEGER DEFAULT 0,
    created_at TEXT,
    preferred_phone TEXT,
    preferred_phone_origin TEXT,
    needs_review INTEGER DEFAULT 0,
    review_reason TEXT,
    terminal_code TEXT,
    terminal_at TEXT
);

CREATE TABLE IF NOT EXISTS messages (
    id INTEGER PRIMARY KEY,
    channel_id INTEGER NOT NULL,
    message_id INTEGER NOT NULL,
    sender_id INTEGER,
    sender_name TEXT,
    sender_first_name TEXT,
    sender_last_name TEXT,
    sender_username TEXT,
    text TEXT,
    message_kind TEXT,
    media_type TEXT,
    service_action_raw TEXT,
    service_action_semantic TEXT,
    service_action_payload_json TEXT,
    sender_kind TEXT,
    topic_id INTEGER,
    reactions_json TEXT,
    entities_json TEXT,
    views INTEGER,
    forwards INTEGER,
    reply_count INTEGER,
    date TEXT NOT NULL,
    collected_at TEXT DEFAULT (datetime('now')),
    forward_from_channel_id INTEGER,
    detected_lang TEXT,
    translation_en TEXT,
    translation_custom TEXT,
    translation_custom_lang TEXT,
    premium_search_query TEXT,
    UNIQUE(channel_id, message_id)
);

CREATE TABLE IF NOT EXISTS settings (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS decisions (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    entity      TEXT NOT NULL,
    entity_key  INTEGER,
    entity_name TEXT,
    field       TEXT NOT NULL,
    old_value   TEXT,
    new_value   TEXT,
    origin      TEXT NOT NULL,
    actor       TEXT,
    reason      TEXT,
    created_at  TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE INDEX IF NOT EXISTS idx_decisions_entity
    ON decisions(entity, entity_key, field, id DESC);

CREATE TABLE IF NOT EXISTS collection_tasks (
    id INTEGER PRIMARY KEY,
    channel_id INTEGER,
    channel_title TEXT,
    channel_username TEXT,
    task_type TEXT NOT NULL DEFAULT 'channel_collect',
    status TEXT DEFAULT 'pending',
    messages_collected INTEGER DEFAULT 0,
    error TEXT,
    note TEXT,
    run_after TEXT,
    payload TEXT,
    parent_task_id INTEGER,
    created_at TEXT DEFAULT (datetime('now')),
    started_at TEXT,
    completed_at TEXT,
    last_progress_at TEXT,
    result_payload TEXT,
    idempotency_key TEXT,
    claimed_by TEXT,
    claimed_at TEXT,
    generation INTEGER NOT NULL DEFAULT 0,
    -- The holder pair (#2478): the process a RUNNING claim belongs to — the
    -- queue's worker or a one-shot `channel collect` — so the startup reset
    -- frees only dead holders' rows (#2125's rule for photo items). Cleared
    -- by nothing: it is overwritten at the next claim, and only RUNNING rows
    -- are ever judged.
    claim_pid INTEGER,
    claim_start_identity TEXT
);

-- The generation counter (#2349 review): one row, advanced by
-- CollectionTasksRepository._next_generation with UPDATE … RETURNING — a
-- monotonic, never-reused identity for every insert into collection_tasks,
-- unlike the plain rowid SQLite hands out again after a delete.
CREATE TABLE IF NOT EXISTS collection_task_generation (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    value INTEGER NOT NULL DEFAULT 0
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_collection_tasks_idempotency_key
    ON collection_tasks(idempotency_key);

CREATE TABLE IF NOT EXISTS telegram_commands (
    id INTEGER PRIMARY KEY,
    command_type TEXT NOT NULL,
    payload TEXT,
    status TEXT NOT NULL DEFAULT 'pending',
    requested_by TEXT,
    created_at TEXT DEFAULT (datetime('now')),
    started_at TEXT,
    run_after TEXT,
    finished_at TEXT,
    error TEXT,
    result_payload TEXT
);

CREATE INDEX IF NOT EXISTS idx_collection_tasks_created_id
    ON collection_tasks(created_at DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_telegram_commands_status_id
    ON telegram_commands(status, id);
CREATE INDEX IF NOT EXISTS idx_telegram_commands_status_run_after_id
    ON telegram_commands(status, run_after, id);
CREATE INDEX IF NOT EXISTS idx_telegram_commands_created_id
    ON telegram_commands(created_at DESC, id DESC);

-- The step journal of a task on the shared recovery contract (#2141): per
-- step whether Telegram confirmed it (with the ids) or it left without an
-- answer. One row per task a run holds, `(owner_kind, owner_id)`; it goes
-- with the task's clean terminal write, and a row that ends failed keeps it.
CREATE TABLE IF NOT EXISTS task_journals (
    owner_kind TEXT NOT NULL,
    owner_id INTEGER NOT NULL,
    journal TEXT NOT NULL DEFAULT '{}',
    updated_at TEXT,
    PRIMARY KEY (owner_kind, owner_id)
);

CREATE TABLE IF NOT EXISTS runtime_snapshots (
    snapshot_type TEXT NOT NULL,
    scope TEXT NOT NULL DEFAULT 'global',
    payload TEXT NOT NULL DEFAULT '{}',
    updated_at TEXT DEFAULT (datetime('now')),
    PRIMARY KEY (snapshot_type, scope)
);

-- `id` never repeats (AUTOINCREMENT): a reply draft outlives the 24h journal row
-- it answers and points at it by id. A plain rowid restarts from 1 once the prune
-- has emptied the journal, and the next message answered to an old draft (#2078).
CREATE TABLE IF NOT EXISTS incoming_dms (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    phone TEXT NOT NULL,
    chat_id INTEGER NOT NULL,
    message_id INTEGER NOT NULL,
    text TEXT,
    message_date TEXT,
    received_at TEXT DEFAULT (datetime('now')),
    processed INTEGER NOT NULL DEFAULT 0,
    UNIQUE(phone, chat_id, message_id)
);

CREATE INDEX IF NOT EXISTS idx_incoming_dms_received_at
    ON incoming_dms(received_at);

-- Отдельный курсор догона пропущенного DM (#1428): живые вставки в журнал
-- двигают MAX(message_id) и отсекали бы ещё не дочитанное на уровне запроса;
-- курсор знает только догон и сдвигается после успешного persist страницы.
CREATE TABLE IF NOT EXISTS dm_catchup_cursors (
    phone TEXT NOT NULL,
    chat_id INTEGER NOT NULL,
    cursor INTEGER NOT NULL DEFAULT 0,
    updated_at TEXT DEFAULT (datetime('now')),
    PRIMARY KEY (phone, chat_id)
);

-- Глубина полной выгрузки архива (#2044): тот же урок, что у курсора догона.
-- Курсор бэкфилла `dialogs archive-history` знает только бэкфилл; MAX(message_id)
-- диалога двигают слушатель, догон и шлюзовой потребитель, и одна запись
-- слушателя закрывала всю старую историю. reached_id — верх прочитанного снизу;
-- без строки выгрузка не начиналась (читать с старейшего).
CREATE TABLE IF NOT EXISTS dm_backfill_cursors (
    phone TEXT NOT NULL,
    chat_id INTEGER NOT NULL,
    reached_id INTEGER NOT NULL DEFAULT 0,
    updated_at TEXT DEFAULT (datetime('now')),
    PRIMARY KEY (phone, chat_id)
);

-- Постоянный архив личных сообщений, ОБЕ стороны (#1453). В отличие от
-- журнала incoming_dms у архива нет TTL/prune: владелец запросил вечное
-- хранение полной переписки; журнальная планка приватности 24ч не тронута.
CREATE TABLE IF NOT EXISTS dm_messages (
    id INTEGER PRIMARY KEY,
    phone TEXT NOT NULL,
    chat_id INTEGER NOT NULL,
    message_id INTEGER NOT NULL,
    out INTEGER NOT NULL DEFAULT 0,
    text TEXT,
    message_date TEXT,
    received_at TEXT DEFAULT (datetime('now')),
    UNIQUE(phone, chat_id, message_id)
);

CREATE INDEX IF NOT EXISTS idx_dm_messages_chat_date
    ON dm_messages(phone, chat_id, message_date);

-- Черновики ответов на входящие DM (#1429, эпик #1416 этап 2.4): автомат
-- готовит — владелец подтверждает. Статусная машина по образцу
-- generation_runs.moderation_status: draft|approved|rejected|sending|sent;
-- `sending` — атомарный клейм (lease) перед необратимой отправкой, охраняется
-- WHERE-гардами, а не проверками в коде. phone/chat_id копируются из
-- входящего сообщения: журнальная строка incoming_dms живёт 24ч и может быть
-- вычищена prune'ом раньше, чем апрувнутый черновик уйдёт в отправку.
-- UNIQUE(incoming_dm_id) — один черновик на входящее сообщение.
CREATE TABLE IF NOT EXISTS dm_reply_drafts (
    id INTEGER PRIMARY KEY,
    incoming_dm_id INTEGER NOT NULL UNIQUE,
    phone TEXT NOT NULL,
    chat_id INTEGER NOT NULL,
    reply_text TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'draft',
    created_at TEXT DEFAULT (datetime('now')),
    updated_at TEXT DEFAULT (datetime('now')),
    sent_message_id INTEGER,
    attempt_version INTEGER NOT NULL DEFAULT 0
);

CREATE INDEX IF NOT EXISTS idx_dm_reply_drafts_status
    ON dm_reply_drafts(status, id);

CREATE TABLE IF NOT EXISTS channel_ratings (
    channel_id INTEGER PRIMARY KEY,
    title TEXT,
    username TEXT,
    useful TEXT NOT NULL,
    genre TEXT NOT NULL,
    confidence REAL DEFAULT 0,
    reason TEXT,
    emoji_trash_score REAL,
    flag_count INTEGER DEFAULT 0,
    n_total INTEGER DEFAULT 0,
    water_score REAL,
    authorship_json TEXT,
    updated_at TEXT DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS search_log (
    id INTEGER PRIMARY KEY,
    phone TEXT NOT NULL,
    query TEXT NOT NULL,
    results_count INTEGER DEFAULT 0,
    created_at TEXT DEFAULT (datetime('now'))
);

CREATE INDEX IF NOT EXISTS idx_search_log_phone_date
    ON search_log(phone, created_at);
CREATE TABLE IF NOT EXISTS channel_stats (
    id INTEGER PRIMARY KEY,
    channel_id INTEGER NOT NULL,
    subscriber_count INTEGER,
    avg_views REAL,
    avg_reactions REAL,
    avg_forwards REAL,
    collected_at TEXT DEFAULT (datetime('now')),
    FOREIGN KEY (channel_id) REFERENCES channels(channel_id)
);

CREATE INDEX IF NOT EXISTS idx_channel_stats_channel_date
    ON channel_stats(channel_id, collected_at);
CREATE INDEX IF NOT EXISTS idx_channel_stats_lookup
    ON channel_stats(channel_id, collected_at DESC, id DESC);
-- NOTE: there is intentionally no index on messages(text). A B-tree index on the
-- full message text cannot serve LIKE '%..%' (leading wildcard => full scan
-- regardless), and full-text search goes through messages_fts, not this column.
-- The old idx_messages_text cost ~21 GB on a 48 GB production DB and slowed every
-- insert while saving ~1.5% on the rarely-used LIKE fallback; it is dropped by a
-- migration (see _drop_obsolete_indexes in migrations.py). See issue #760.
CREATE INDEX IF NOT EXISTS idx_messages_channel_date ON messages(channel_id, date);
CREATE INDEX IF NOT EXISTS idx_messages_date ON messages(date);
CREATE INDEX IF NOT EXISTS idx_messages_premium_search_query
    ON messages(premium_search_query) WHERE premium_search_query IS NOT NULL;

CREATE VIRTUAL TABLE IF NOT EXISTS messages_fts USING fts5(
    text,
    content=messages,
    content_rowid=id,
    tokenize="unicode61"
);

CREATE TRIGGER IF NOT EXISTS messages_fts_ai AFTER INSERT ON messages BEGIN
    INSERT INTO messages_fts(rowid, text) VALUES (new.id, new.text);
END;

CREATE TRIGGER IF NOT EXISTS messages_fts_ad AFTER DELETE ON messages BEGIN
    INSERT INTO messages_fts(messages_fts, rowid, text) VALUES ('delete', old.id, old.text);
END;

CREATE TABLE IF NOT EXISTS search_queries (
    id               INTEGER PRIMARY KEY,
    name             TEXT NOT NULL,
    query            TEXT NOT NULL,
    is_regex         INTEGER DEFAULT 0,
    is_fts           INTEGER DEFAULT 0,
    is_active        INTEGER DEFAULT 1,
    notify_on_collect INTEGER DEFAULT 0,
    track_stats      INTEGER DEFAULT 1,
    interval_minutes INTEGER NOT NULL DEFAULT 60,
    exclude_patterns TEXT DEFAULT '',
    max_length       INTEGER DEFAULT NULL,
    chat_filter      TEXT DEFAULT '',
    created_at       TEXT DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS search_query_stats (
    id          INTEGER PRIMARY KEY,
    query_id    INTEGER NOT NULL,
    match_count INTEGER NOT NULL DEFAULT 0,
    recorded_at TEXT DEFAULT (datetime('now')),
    FOREIGN KEY (query_id) REFERENCES search_queries(id)
);

CREATE INDEX IF NOT EXISTS idx_sqs_query_date
    ON search_query_stats(query_id, recorded_at);

CREATE TABLE IF NOT EXISTS notification_bots (
    id INTEGER PRIMARY KEY,
    tg_user_id INTEGER NOT NULL UNIQUE,
    tg_username TEXT,
    bot_id INTEGER,
    bot_username TEXT NOT NULL,
    bot_token TEXT NOT NULL,
    created_at TEXT DEFAULT (datetime('now'))
);

-- Dedup ledger for sent notifications: decouples delivery from the collection
-- cursor so a transient send failure is retried (and never double-notified) on a
-- later pass instead of silently losing the matched lead (audit #838/1).
-- confirmed_at is the delivery stamp (#2209 2b): NULL = a reservation whose send
-- was never confirmed — a hard kill between reserve and send — released by the
-- worker-start recovery so the alert repeats (the accepted duplicate).
CREATE TABLE IF NOT EXISTS notified_messages (
    query_id    INTEGER NOT NULL,
    channel_id  INTEGER NOT NULL,
    message_id  INTEGER NOT NULL,
    notified_at TEXT NOT NULL DEFAULT (datetime('now')),
    confirmed_at TEXT,
    PRIMARY KEY (query_id, channel_id, message_id)
);

CREATE TABLE IF NOT EXISTS forum_topics (
    id INTEGER PRIMARY KEY,
    channel_id INTEGER NOT NULL,
    topic_id INTEGER NOT NULL,
    title TEXT NOT NULL,
    updated_at TEXT DEFAULT (datetime('now')),
    UNIQUE(channel_id, topic_id)
);

CREATE TABLE IF NOT EXISTS photo_batches (
    id INTEGER PRIMARY KEY,
    phone TEXT NOT NULL,
    target_dialog_id INTEGER NOT NULL,
    target_title TEXT,
    target_type TEXT,
    send_mode TEXT NOT NULL DEFAULT 'album',
    caption TEXT,
    status TEXT NOT NULL DEFAULT 'pending',
    error TEXT,
    created_at TEXT DEFAULT (datetime('now')),
    last_run_at TEXT
);

CREATE TABLE IF NOT EXISTS photo_batch_items (
    id INTEGER PRIMARY KEY,
    batch_id INTEGER,
    phone TEXT NOT NULL,
    target_dialog_id INTEGER NOT NULL,
    target_title TEXT,
    target_type TEXT,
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
    -- Who is sending a RUNNING item (#2125): the pid and the start identity of
    -- the process that claimed it. NULL reads as held by nobody and is requeued
    -- at the worker's start, as before.
    claim_pid INTEGER,
    claim_start_identity TEXT,
    FOREIGN KEY (batch_id) REFERENCES photo_batches(id)
);

CREATE INDEX IF NOT EXISTS idx_photo_batch_items_status_schedule
    ON photo_batch_items(status, schedule_at);
CREATE INDEX IF NOT EXISTS idx_photo_batch_items_batch_id
    ON photo_batch_items(batch_id);
CREATE INDEX IF NOT EXISTS idx_photo_batch_items_created_id
    ON photo_batch_items(created_at DESC, id DESC);

CREATE TABLE IF NOT EXISTS dialog_batch_operations (
    id INTEGER PRIMARY KEY,
    phone TEXT NOT NULL,
    op_type TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'pending',
    created_at TEXT DEFAULT (datetime('now')),
    finished_at TEXT,
    lease_owner TEXT,
    lease_until TEXT
);

CREATE TABLE IF NOT EXISTS dialog_batch_items (
    id INTEGER PRIMARY KEY,
    batch_id INTEGER NOT NULL,
    phone TEXT NOT NULL,
    dialog_id INTEGER NOT NULL,
    channel_type TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'pending',
    error TEXT,
    attempts INTEGER NOT NULL DEFAULT 0,
    created_at TEXT DEFAULT (datetime('now')),
    finished_at TEXT,
    lease_owner TEXT,
    lease_until TEXT,
    FOREIGN KEY (batch_id) REFERENCES dialog_batch_operations(id)
);
CREATE INDEX IF NOT EXISTS idx_dialog_batch_items_claim
    ON dialog_batch_items(status, id);
CREATE INDEX IF NOT EXISTS idx_dialog_batch_items_batch
    ON dialog_batch_items(batch_id, id);

CREATE TABLE IF NOT EXISTS photo_auto_upload_jobs (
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

CREATE TABLE IF NOT EXISTS photo_auto_upload_files (
    id INTEGER PRIMARY KEY,
    job_id INTEGER NOT NULL,
    file_path TEXT NOT NULL,
    sent_at TEXT DEFAULT (datetime('now')),
    claim_pid INTEGER,
    claim_start_identity TEXT,
    UNIQUE(job_id, file_path),
    FOREIGN KEY (job_id) REFERENCES photo_auto_upload_jobs(id)
);

CREATE TABLE IF NOT EXISTS ping_monitors (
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
    nudge_unconfirmed_at TEXT,
    error TEXT,
    created_at TEXT DEFAULT (datetime('now')),
    UNIQUE(phone, dialog_id)
);
CREATE INDEX IF NOT EXISTS idx_ping_monitors_active ON ping_monitors(is_active, id);


CREATE TABLE IF NOT EXISTS dialog_cache (
    id INTEGER PRIMARY KEY,
    phone TEXT NOT NULL,
    dialog_id INTEGER NOT NULL,
    title TEXT,
    username TEXT,
    channel_type TEXT NOT NULL,
    deactivate INTEGER NOT NULL DEFAULT 0,
    is_own INTEGER NOT NULL DEFAULT 0,
    cached_at TEXT NOT NULL DEFAULT (datetime('now')),
    UNIQUE(phone, dialog_id)
);

CREATE INDEX IF NOT EXISTS idx_dialog_cache_phone
    ON dialog_cache(phone);


-- The saved boundary of an interrupted full dialog sweep (#2272): a blocking
-- flood ends the sweep partial and the CLI advises rerunning it; the rerun is
-- a new process, and this row is where it continues from. One row per phone,
-- cleared when the sweep completes (replace_dialogs) or the cache is cleared.
CREATE TABLE IF NOT EXISTS dialog_sweeps (
    phone TEXT PRIMARY KEY,
    offset_id INTEGER NOT NULL DEFAULT 0,
    offset_date TEXT,
    offset_peer TEXT,
    updated_at TEXT NOT NULL
);


CREATE TABLE IF NOT EXISTS content_pipelines (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    name TEXT NOT NULL,
    prompt_template TEXT NOT NULL,
    llm_model TEXT,
    image_model TEXT,
    publish_mode TEXT NOT NULL DEFAULT 'moderated',
    generation_backend TEXT NOT NULL DEFAULT 'chain',
    is_active INTEGER NOT NULL DEFAULT 1,
    last_generated_id INTEGER NOT NULL DEFAULT 0,
    generate_interval_minutes INTEGER NOT NULL DEFAULT 60,
    publish_times TEXT,
    refinement_steps TEXT,
    pipeline_json TEXT,
    account_phone TEXT,
    ab_num_variants INTEGER NOT NULL DEFAULT 1,
    ab_auto_select INTEGER NOT NULL DEFAULT 0,
    created_at TEXT DEFAULT (datetime('now'))
);

CREATE INDEX IF NOT EXISTS idx_content_pipelines_active
    ON content_pipelines(is_active, id);

CREATE TABLE IF NOT EXISTS generation_runs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    pipeline_id INTEGER,
    status TEXT NOT NULL DEFAULT 'pending',
    prompt TEXT,
    generated_text TEXT,
    metadata TEXT,
    created_at TEXT DEFAULT (datetime('now')),
    updated_at TEXT,
    image_url TEXT,
    moderation_status TEXT DEFAULT 'pending',
    moderation_origin TEXT NOT NULL DEFAULT 'auto',
    published_at TEXT,
    quality_score REAL,
    quality_issues TEXT,
    variants TEXT,
    selected_variant INTEGER
);

CREATE TABLE IF NOT EXISTS pipeline_sources (
    id INTEGER PRIMARY KEY,
    pipeline_id INTEGER NOT NULL,
    channel_id INTEGER NOT NULL,
    created_at TEXT DEFAULT (datetime('now')),
    UNIQUE(pipeline_id, channel_id),
    FOREIGN KEY (pipeline_id) REFERENCES content_pipelines(id) ON DELETE CASCADE,
    FOREIGN KEY (channel_id) REFERENCES channels(channel_id) ON DELETE RESTRICT
);

CREATE INDEX IF NOT EXISTS idx_pipeline_sources_pipeline
    ON pipeline_sources(pipeline_id);

CREATE TABLE IF NOT EXISTS pipeline_targets (
    id INTEGER PRIMARY KEY,
    pipeline_id INTEGER NOT NULL,
    phone TEXT NOT NULL,
    target_dialog_id INTEGER NOT NULL,
    target_title TEXT,
    target_type TEXT,
    created_at TEXT DEFAULT (datetime('now')),
    UNIQUE(pipeline_id, phone, target_dialog_id),
    FOREIGN KEY (pipeline_id) REFERENCES content_pipelines(id) ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS idx_pipeline_targets_pipeline
    ON pipeline_targets(pipeline_id);

CREATE TABLE IF NOT EXISTS message_reactions (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    channel_id INTEGER NOT NULL,
    message_id INTEGER NOT NULL,
    emoji TEXT NOT NULL,
    count INTEGER NOT NULL DEFAULT 0,
    -- Denormalized copy of the parent message's `date`. Reaction analytics filter
    -- by recency; without a date here the period filter lives on `messages` and
    -- forces a full JOIN of all reactions against messages (trending-emojis took
    -- ~3m43s on a 6.8M-row table). With it the query filters reactions directly via
    -- idx_message_reactions_date_emoji and drops the JOIN. See issue #760.
    -- Safe to denormalize: messages.date is immutable (never UPDATEd). So far only
    -- get_trending_emojis uses it; other reaction queries (get_top_messages,
    -- engagement) still JOIN messages but measured fast, so were left unchanged —
    -- they can switch to mr.date if they ever become a bottleneck.
    date TEXT,
    FOREIGN KEY (channel_id, message_id)
        REFERENCES messages(channel_id, message_id) ON DELETE CASCADE,
    UNIQUE(channel_id, message_id, emoji)
);

CREATE INDEX IF NOT EXISTS idx_message_reactions_channel_msg
    ON message_reactions(channel_id, message_id);
CREATE INDEX IF NOT EXISTS idx_message_reactions_emoji
    ON message_reactions(emoji);
-- NOTE: idx_message_reactions_date_emoji is created by _backfill_message_reactions_date
-- in migrations.py, AFTER the one-off date backfill — not here. Building it up front
-- would force the 6.8M-row backfill UPDATE to maintain the index per row (write
-- amplification). On a fresh DB the migration also creates it (over an empty/just-filled
-- table, so it's cheap). See issue #760 / PR #945 review.
CREATE INDEX IF NOT EXISTS idx_messages_collected_at ON messages(collected_at);
-- Covering index for analytics GROUP BY media_type with the is_filtered
-- channel join: without it the count query full-scans the messages table (#826).
CREATE INDEX IF NOT EXISTS idx_messages_media_type ON messages(media_type, channel_id);

-- NOTE: the legacy denormalized `pipelines` table (schema v1, with JSON
-- `source_channel_ids`/`targets` columns) was superseded by the normalized
-- `content_pipelines` + `pipeline_sources` + `pipeline_targets` tables above and
-- is no longer created here. `run_migrations()` drops the empty leftover table
-- from older databases (see tg_agent/database/migrations.py).

CREATE TABLE IF NOT EXISTS message_embeddings (
    message_id INTEGER PRIMARY KEY,
    embedding  BLOB NOT NULL
);

CREATE TABLE IF NOT EXISTS message_embeddings_json (
    message_id INTEGER PRIMARY KEY,
    embedding  TEXT NOT NULL,
    dims       INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS generated_images (
    id INTEGER PRIMARY KEY,
    prompt TEXT NOT NULL,
    model TEXT,
    image_url TEXT,
    local_path TEXT,
    created_at TEXT DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS pipeline_templates (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    name TEXT NOT NULL,
    description TEXT,
    category TEXT,
    template_json TEXT NOT NULL,
    is_builtin INTEGER DEFAULT 0,
    created_at TEXT DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS tags (
    id   INTEGER PRIMARY KEY AUTOINCREMENT,
    name TEXT UNIQUE NOT NULL
);

CREATE TABLE IF NOT EXISTS channel_tags (
    channel_pk INTEGER NOT NULL REFERENCES channels(id) ON DELETE CASCADE,
    tag_id     INTEGER NOT NULL REFERENCES tags(id) ON DELETE CASCADE,
    PRIMARY KEY (channel_pk, tag_id)
);

CREATE TABLE IF NOT EXISTS channel_rename_events (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    channel_id  INTEGER NOT NULL,
    old_title   TEXT,
    new_title   TEXT,
    old_username TEXT,
    new_username TEXT,
    created_at  TEXT DEFAULT (datetime('now')),
    decided_at  TEXT,
    decision    TEXT
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_channel_rename_events_pending
    ON channel_rename_events(channel_id) WHERE decision IS NULL;

CREATE TABLE IF NOT EXISTS agent_threads (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    title      TEXT NOT NULL DEFAULT 'Новый тред',
    created_at TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS agent_messages (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    thread_id  INTEGER NOT NULL REFERENCES agent_threads(id) ON DELETE CASCADE,
    role       TEXT NOT NULL CHECK(role IN ('user', 'assistant')),
    content    TEXT NOT NULL,
    created_at TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS pipeline_action_log (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    pipeline_id INTEGER NOT NULL,
    node_id     TEXT NOT NULL,
    action      TEXT NOT NULL,
    channel_id  INTEGER NOT NULL,
    message_id  INTEGER NOT NULL,
    target      TEXT,
    created_at  TEXT NOT NULL DEFAULT (datetime('now'))
);
-- The dedup UNIQUE key is split by target scope: per-target rows must each
-- persist (a message forwarded to A must not block logging it to B, #1537),
-- while NULL-target rows (react/delete: once per message) keep the old
-- single-row dedup — plain UNIQUE treats NULLs as distinct, so the NULL
-- branch needs its own partial index.

-- Voice/video-note transcripts (#1545), one row per (chat, message, engine):
-- ``source`` is in the primary key so a cheap telegram transcript can never
-- shadow an explicitly requested groq/openai/whisper one (the native engine
-- drops the recording's last segment, and the loss is invisible in the text).
-- chat_id is the Telethon marked id (channels -100…, chats -…, users +…).
CREATE TABLE IF NOT EXISTS transcripts (
    chat_id INTEGER NOT NULL,
    message_id INTEGER NOT NULL,
    source TEXT NOT NULL,
    text TEXT NOT NULL,
    duration INTEGER,
    lang TEXT,
    created_at TEXT NOT NULL,
    PRIMARY KEY (chat_id, message_id, source)
);

-- Инкрементальный справочник текст-статистики фильтратора (#1679): text/date
-- сообщения неизменяемы после вставки, поэтому per-channel агрегаты можно
-- поддерживать дельтами при вставке вместо пяти полных сканов на каждый
-- `filter analyze`. `channel_prefix_stats` обслуживает и uniqueness
-- (COUNT(*) на канал), и cross-dupe (length(prefix)>10 ⟺ length(text)>10).
-- До backfill (`filter analyze --rebuild`) справочник пуст — анализатор идёт
-- по прежнему SQL-пути; флаг `filter_stats_populated` в settings включает
-- быстрый путь.
CREATE TABLE IF NOT EXISTS channel_text_stats (
    channel_id INTEGER PRIMARY KEY,
    total_all INTEGER NOT NULL DEFAULT 0,
    total_text INTEGER NOT NULL DEFAULT 0,
    total_text_no_fwd INTEGER NOT NULL DEFAULT 0,
    short INTEGER NOT NULL DEFAULT 0,
    cyr INTEGER NOT NULL DEFAULT 0,
    short_link INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS channel_prefix_stats (
    channel_id INTEGER NOT NULL,
    prefix TEXT NOT NULL,
    first_date TEXT NOT NULL,
    cnt INTEGER NOT NULL DEFAULT 1,
    PRIMARY KEY (channel_id, prefix)
);

-- Движок посева диалогов (#1755, эпик #1751): тред = один сеанс оживления чата.
-- chat_channel_id — Telegram channel_id чата (JOIN-конвенция c.channel_id).
CREATE TABLE IF NOT EXISTS seeding_threads (
    id INTEGER PRIMARY KEY,
    chat_channel_id INTEGER NOT NULL,
    personas_json TEXT NOT NULL DEFAULT '{}',
    status TEXT NOT NULL DEFAULT 'draft',
    composer_run_ref TEXT,
    created_at TEXT DEFAULT (datetime('now')),
    updated_at TEXT
);

CREATE TABLE IF NOT EXISTS seeding_messages (
    id INTEGER PRIMARY KEY,
    thread_id INTEGER NOT NULL,
    position INTEGER NOT NULL,
    account_phone TEXT NOT NULL,
    persona_name TEXT NOT NULL,
    text TEXT NOT NULL,
    reply_to_position INTEGER,
    planned_at TEXT,
    sent_at TEXT,
    tg_message_id INTEGER,
    status TEXT NOT NULL DEFAULT 'draft',
    error_text TEXT,
    created_at TEXT DEFAULT (datetime('now')),
    updated_at TEXT,
    FOREIGN KEY (thread_id) REFERENCES seeding_threads(id) ON DELETE CASCADE,
    UNIQUE(thread_id, position)
);

CREATE INDEX IF NOT EXISTS idx_seeding_messages_thread
    ON seeding_messages(thread_id, position);
CREATE INDEX IF NOT EXISTS idx_seeding_messages_due
    ON seeding_messages(status, planned_at);

-- Per-(phone, family) read-side flood deadlines (#1832): a FloodWait on a read
-- family (resolve/history/default/...) scopes HERE and never freezes
-- accounts.flood_wait_until, so publishing stays available. Write-family
-- floods (send/channel_lifecycle) keep the account-wide column only.
CREATE TABLE IF NOT EXISTS account_family_floods (
    phone TEXT NOT NULL,
    family TEXT NOT NULL,
    until TEXT NOT NULL,
    updated_at TEXT DEFAULT (datetime('now')),
    PRIMARY KEY (phone, family)
);

-- Message deletions observed by the session owner (gateway events, deletion
-- capture): one row per deleted message id. chat_id is NULL for private/small
-- group chats, where Telegram names no chat and ids are account-global; the
-- unique index normalizes that to 0 so a replayed event inserts nothing.
CREATE TABLE IF NOT EXISTS observed_deletions (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    phone TEXT NOT NULL,
    chat_id INTEGER,
    message_id INTEGER NOT NULL,
    deleted_at TEXT NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS observed_deletions_unique
    ON observed_deletions(phone, IFNULL(chat_id, 0), message_id);
-- The lookup always leads on message_id (`messages wait`); the unique index
-- above only serves phone-prefixed lookups.
CREATE INDEX IF NOT EXISTS observed_deletions_message ON observed_deletions(message_id);
CREATE INDEX IF NOT EXISTS observed_deletions_age ON observed_deletions(deleted_at);

-- Sent-messages registry (#1893): one row per outgoing message we sent, written
-- by the send layer itself (telegram_actions / publish / photo publish). chat_id
-- mirrors observed_deletions' shape — marked -100… for channels/supergroups,
-- NULL for DM/small-group — so the deletion status join matches on (message_id,
-- chat shape); the observer's phone deliberately does NOT match for channels —
-- the account that sees a channel deletion is a peer pool account, not the
-- sender (#1898). NULL-chat rows are the exception: their message ids are
-- per-account sequences, so there the phone must match. Accounting table:
-- kept forever, no prune.
-- Not recorded on purpose: notifier/setup_bot service alerts to the owner's own
-- bot — infrastructure, not client content.
CREATE TABLE IF NOT EXISTS sent_messages (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    phone TEXT NOT NULL,
    chat_id INTEGER,
    message_id INTEGER NOT NULL,
    chat_type TEXT NOT NULL,
    recipient TEXT,
    text TEXT,
    media_type TEXT,
    source TEXT NOT NULL,
    ref TEXT,
    sent_at TEXT NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS sent_messages_unique
    ON sent_messages(phone, IFNULL(chat_id, 0), message_id);
CREATE INDEX IF NOT EXISTS sent_messages_sent_at ON sent_messages(sent_at);
-- Join journal (#2154): one row per event of an account's join of a chat —
-- `joined`/`requested` when Telegram answered (what the limit of 2 joins / 24 h
-- per account counts; a gate-deferred call writes nothing). chat_id mirrors
-- sent_messages (marked -100…); target is what the join was asked by (the
-- registry's `recipient`, #1893): a request by an invite link names no chat.
-- approves_request: on the `joined` row the collection queue writes when an
-- admin approved a request — the id of that `requested` row; the limit does
-- not count that row again. NULL on every other row.
-- The latest row of an (account, chat) pair is its status. Kept forever.
CREATE TABLE IF NOT EXISTS join_log (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    phone TEXT NOT NULL,
    chat_id INTEGER,
    target TEXT,
    event TEXT NOT NULL,
    at TEXT NOT NULL,
    bot_username TEXT,
    delay_sec REAL,
    watched_sec REAL,
    message_id INTEGER,
    text TEXT,
    approves_request INTEGER
);
CREATE INDEX IF NOT EXISTS join_log_phone_at ON join_log(phone, at);
""" + SESSION_ENTITIES_SQL + ";\n"
