# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Positioning (automation-first, set 2026-09-30; was "dependency for coding agents", 2026-09)

tg-agent is an **automation-first Telegram engine**: the contract consumers are programs —
coding agents (Claude Code, OpenCode, Codex) get full-spectrum Telegram access through the
`tg-agent` CLI plus the skill in `skills/tg-agent/` (plugin manifests in `.claude-plugin/`).
No human-facing surface is part of the contract: humans are not consumers of this product —
nobody looks at screens; every consumer is a program.

- **Native path — CLI first.** New capabilities are designed, implemented and tested as CLI
  commands (incl. real-TG manifest coverage) before any other surface. If a change affects the
  agent-facing surface, update `skills/tg-agent/SKILL.md` / `skills/tg-agent/reference.md` in
  the same PR.
- **Deprecated, optional (automation-first contract, 2026-09-30):** web dashboard, TUI, embedded
  agent chat (`agent …`). They keep running but receive **no investment**: no features and no
  proactive bug fixes — fixes only on an explicit owner request. They are **not removed** (owner
  decision, 2026-11-20): the web panel and the TUI live in their own packages that are installed
  additionally (`tg-webui`, `tg-tui`), and the core keeps their entry points (`serve`,
  `agent chat`). Do not delete these surfaces or their hooks.
- **Removed (#1868; owner decision, 2026-11-20):** the stdio MCP bridge (`mcp-server`) and the
  Codex/ADK agent backends — its only consumers. The in-process MCP tool registry
  (`make_mcp_server`, used by the Claude backend) and Codex as an image provider stay.
- **Not legacy:** the worker runtime (collection queue, scheduler, dispatchers, snapshots, the
  session-owner relay) — it is the engine behind scheduled collection and queued sends, and
  the owner every other process runs its Telegram requests through.
- Keep `.claude-plugin/plugin.json` `version` in sync with `pyproject.toml` on release.

## Commands

```bash
# Install dev dependencies
pip install -e ".[dev]"

# Install the monorepo shared package — the factory imports tg_shared at
# runtime (#1421 wave A), so without this step the CLI/daemon dies with
# ModuleNotFoundError: tg_shared (pytest alone is covered by the root
# conftest.py sys.path shim). A declared pyproject dependency lands when
# tg-shared is published (#1424 wave).
pip install -e packages/tg_shared

# Optional legacy surfaces live in their own repos / PyPI packages (ex-#1720):
# the interactive agent-chat TUI (`agent chat` without a prompt) needs
# tg-tui (github.com/axisrow/tg_tui, PyPI 0.0.1), the web panel (`serve`) needs
# tg-webui (github.com/axisrow/tg_webui, PyPI 0.0.1; needs tg-shared, not yet
# on PyPI). The core never imports them (import-linter contracts) and declares
# none of their deps (jinja2, python-multipart, itsdangerous, qrcode, textual);
# tests/test_core_without_surfaces.py and the CI core-wheel smoke
# (scripts/smoke_core_wheel.py) pin that. Their tests live in their own repos.
pip install tg-tui   # or: pip install -e ../tg_tui
pip install tg-webui  # or: pip install -e ../tg_webui

# Dependency-touching PRs must regenerate the lockfile: the committed uv.lock
# is the full-closure graph the CI dependency-review gate diffs against
# (#1706); a stale lock reds static-checks. Installs stay on pip.
uv lock

# Verify that the project is installed (required by isolated tooling such as
# mutmut; the distribution name is tg-agent, not the repository name).
python -m pip show tg-agent

# If console-entrypoint tests fail with ModuleNotFoundError: No module named
# 'src', the editable install predates the #1582 src/ -> tg_agent/ rename.
# tests/test_local_install_consistency.py fails with the diagnosis; repair:
pip install -e ".[dev]"

# Managed daemon (automation-first default) — stop any previous daemon and run
# the worker runtime in this process. No web panel, no WEB_PASS. The PID file
# makes `stop`/`restart` work; the relay endpoint next to the DB
# (<db>.relay.json, 0600) lets CLI processes run on its connections. After
# upgrading tg-agent restart it once: an older daemon serves no relay.
python -m tg_agent.main restart

# Same worker runtime without the stop-first step (e.g. under tmux/systemd).
python -m tg_agent.main worker

# Legacy web panel (deprecated, optional tg-webui package) — uvicorn + embedded
# worker by default. For split deployments (Docker/k8s) pass --no-worker and run
# `worker`. The embedded worker serves no CLI relay: live CLI commands next to a
# running `serve` are refused at once — use the worker daemon for them.
python -m tg_agent.main serve [--web-pass PASS] [--no-worker]

# Lint (the monorepo packages are linted too, as in CI)
ruff check tg_agent/ tests/ packages/ conftest.py

# Auto-fix lint issues
ruff check --fix tg_agent/ tests/ packages/ conftest.py

# Run parallel-safe tests (-n auto is capped at 4 workers by root conftest.py;
# override via TGCF_PYTEST_XDIST_WORKERS; single-test runs with :: force 1 worker).
# The tg_shared package tests (#1421) live outside tests/ — include that root.
pytest tests/ packages/tg_shared/tests -v -m "not aiosqlite_serial" -n auto

# Run aiosqlite-backed tests sequentially within each file, with independent files in parallel
pytest tests/ -q -m aiosqlite_serial -n auto --dist=loadfile

# Run a single test
pytest tests/test_local_install_consistency.py -v

# Benchmark serial vs safe mixed-mode suite execution
python -m tg_agent.main test benchmark

# Mutation testing (run only after the editable install above).
# NOTE: the flat-`src` layout that broke stock PyPI mutmut is gone (the import
# package was renamed to tg_agent, #1448); the strip_src_prefix fork is still
# the installed tool until the upstream PR (boxed/mutmut,
# fix/strip-src-prefix-knob) lands. Setup + sandbox details: [tool.mutmut] in
# pyproject.toml. `rm -rf mutants` before a rerun (mutmut never prunes).
mutmut run
```

Full CLI reference:

```bash
python -m tg_agent.main [--config CONFIG] serve [--web-pass PASS]
python -m tg_agent.main [--config CONFIG] worker
python -m tg_agent.main [--config CONFIG] collect [--channel-id ID] | collect sample
python -m tg_agent.main [--config CONFIG] search "query" [--limit N] [--mode MODE]

python -m tg_agent.main messages read <identifier> [--limit N] [--live] [--phone PHONE] [--query TEXT] [--date-from DATE] [--date-to DATE] [--topic-id ID] [--offset-id ID] [--after-id ID] [--format text|json|csv]
python -m tg_agent.main messages wait --message-id N [--phone PHONE] [--chat CHAT_ID] [--timeout S]   # was my sent message deleted? local store only, exit 0 deleted / 1 alive (deletion capture)
python -m tg_agent.main messages wait --chat ID|@USER|PHONE|any [--settle-ms MS] [--timeout S] [--json] [--phone PHONE]   # incoming long-poll (#1871): one blocking call, settled burst JSON on event, exit 0 / timeout exit 1
python -m tg_agent.main messages sent [--phone PHONE] [--chat CHAT_ID] [--source SRC] [--date-from DATE] [--date-to DATE] [--limit N] [--format text|json|csv]   # sent-messages registry report (#1893): what/when/account/source + deletion status; local store only
python -m tg_agent.main channel list|add|delete|toggle|collect|stats|refresh-types|refresh-meta|refresh-card|import|add-bulk|list-for-import|tag (tag list|add|delete|set|get)
python -m tg_agent.main filter analyze|apply|reset|precheck|toggle|purge|purge-messages|hard-delete
python -m tg_agent.main account list|info|toggle|set-primary|delete|send-code|verify-code|add|flood-status|flood-clear
python -m tg_agent.main global enable|disable|status   # shared account store (~/.tg-agent, TG_AGENT_GLOBAL_DIR); per-project .tg-agent-global marker (#1683)
python -m tg_agent.main key set|clear|status   # machine-level SESSION_ENCRYPTION_KEY in the OS secret store (opt-in; env/config wins) (#1699)
python -m tg_agent.main scheduler start|trigger|status|stop|job-toggle|set-interval|task-cancel|clear-pending|queue-pause|queue-resume
python -m tg_agent.main notification setup|status|delete|test|dry-run|set-account
python -m tg_agent.main test all|read|write|telegram|benchmark
python -m tg_agent.main test-db build   # fixture test DB from committed seeds (#1770); the runtime auto-switches to it when the real DB is absent (warning "test mode is on"; TGCF_DISABLE_TEST_DB_FALLBACK=1 opts out)

python -m tg_agent.main stop|restart   # restart = stop + run the worker daemon; --force = provenance escape hatch
python -m tg_agent.main daemon status  # read-only daemon provenance check (up/down, PID, store, executable; #1714)
python -m tg_agent.main search-query list|get|add|edit|delete|toggle|run|stats
python -m tg_agent.main pipeline list|show|add|dry-run-count|edit|delete|toggle|run|generate|generate-stream|runs|run-show|queue|moderation-list|moderation-view|publish|approve|reject|bulk-approve|bulk-reject|refinement-steps|export|import|templates|from-template|ai-edit|filter|node|edge|graph
python -m tg_agent.main photo-loader dialogs|refresh|send|schedule-send|batch-create|batch-list|items|batch-cancel|auto-create|auto-list|auto-update|auto-toggle|auto-delete|run-due
python -m tg_agent.main dialogs list|refresh|resolve|leave|join|topics|cache-clear|cache-status|sent-list|join-status|send|forward|edit-message|delete-message|create-channel|create-group|pin-message|react|unpin-message|download-media|transcribe|participants|edit-admin|edit-permissions|kick|broadcast-stats|archive|unarchive|mark-read|queue|queue status|queue cancel|queue clear-pending
python -m tg_agent.main dialogs sent-list [--chat ID|@USERNAME] [--phone PHONE] [--source SRC] [--date-from DATE] [--date-to DATE] [--limit N] [--format table|json]   # sent-messages registry with t.me links (#2122); local store only
python -m tg_agent.main dialogs join TARGET [--phone PHONE] [--yes] [--force] [--watch SEC]   # at most 2 joins per account in 24 h (#2154); then --watch seconds (default 50, 0 = off) of the chat and the account's standing there — the last line is the verdict (clean / challenge / restricted / kicked)
python -m tg_agent.main dialogs join-status [--phone PHONE] [--limit N] [--format table|json] [--refresh]   # join journal: the latest event of each account x chat pair (#2154); local store only — --refresh re-checks each joined chat on Telegram
python -m tg_agent.main dm drafts list|create|approve|reject|send
python -m tg_agent.main seeding samples|stats|validate|thread-create|add|list|show|approve|schedule|cancel|status   # chat seeding (эпик #1751): composer (#1756, samples = real speech #1793) + publisher (#1757)
python -m tg_agent.main agent threads|thread-create|thread-delete|chat|thread-rename|thread-stop|messages|context|test-escaping|test-tools
python -m tg_agent.main analytics top|content-types|hourly|summary|daily|pipeline-stats|trending-topics|trending-channels|velocity|peak-hours|calendar|trending-emojis|channel|channel-rating|channel-rate|usefulness|authority
python -m tg_agent.main provider list|add|delete|probe|refresh|test-all
python -m tg_agent.main export json|csv|rss
python -m tg_agent.main translate stats|detect|run|message
python -m tg_agent.main settings get|set|info|server-time|agent|filter-criteria|reactions|semantic   # agent = agent backend/prompt (auto|claude|deepagents)
python -m tg_agent.main style init|list|show --channel <id>   # local-only per-channel style specs (~/.tg-agent/designs, never committed)
python -m tg_agent.main telegraph login --short-name "..."   # one-time: createAccount, token → settings (enc:v2, masked)
python -m tg_agent.main telegraph create --title "..." --file article.md [--author-name N] [--author-url U] [--format text|json]   # telegra.ph page from markdown (#1703)
python -m tg_agent.main debug logs|memory|timing
python -m tg_agent.main image generate|models|providers|generated
```

CLI command for Telegram dialogs management is `dialogs`.

## Architecture

Three layers: **CLI (native surface; web/TUI/agent-chat are legacy, optional)** → **Telegram + Search + Scheduler + Agent/Pipeline** → **SQLite**

- **Runtime split (web ↔ worker)**: the worker runtime is assembled in `tg_agent/runtime/bootstrap.py` into `RuntimeContainer`; the legacy web panel is the optional package `tg-webui` ([github.com/axisrow/tg_webui](https://github.com/axisrow/tg_webui), PyPI 0.0.1; import name `tg_webui`), which adds presentation state through the `AppContainer` subclass in `tg_webui/container.py` and builds it in `tg_webui/bootstrap.py`. The core must not import `tg_webui` (import-linter `runtime_no_web_imports`; only `cli/commands/serve.py` loads it lazily and exits 1 with an install hint when it is missing): runtime data paths live in `tg_agent/paths.py`, request timing in `tg_agent/utils/timing.py`, the snapshot shims in `tg_agent/runtime/snapshots.py`. The **default daemon is worker-only** (automation-first): `restart`/`worker` run the standalone worker (`tg_agent/runtime/worker.py`) with the managed PID file, the session-owner relay and no web surface. `serve` is the legacy panel entry: it hosts uvicorn and spawns an `EmbeddedWorker` (`tg_webui/embedded_worker.py`) next to the web container; `--no-worker` runs only the web side (Docker/k8s split deployments). The embedded worker serves no relay, so live CLI commands next to a running `serve` are refused at once.
  - Web container (`runtime_mode="web"`) uses snapshot shims (`SnapshotClientPool`, `SnapshotCollector`, `SnapshotSchedulerManager` in `tg_agent/runtime/snapshots.py`). It does NOT open Telegram connections; UI actions enqueue work into `collection_tasks` / `telegram_commands` / task tables and read `runtime_snapshots` to render status.
  - Worker container (`runtime_mode="worker"`, either embedded or standalone via `tg_agent/runtime/worker.py`) owns the live `ClientPool`, `CollectionQueue`, `UnifiedDispatcher`, `TelegramCommandDispatcher`, `SchedulerManager` and the DM listener, and publishes `runtime_snapshots` (heartbeat, accounts_status, scheduler_status, …) that the CLI and the web side read.
  - In web-mode `collection_queue = None` and `CollectionService` falls back to writing a PENDING row — the worker picks those up at startup via `CollectionQueue.requeue_startup_tasks()` and on its DB pull.
- **Session-owner relay (#1868)** (`tg_agent/telegram/relay.py`): one process owns an account's Telegram connection — the worker daemon, or the shared gateway — and serves a loopback relay (127.0.0.1, random port, token; endpoint file `<db>.relay.json`, 0600). Every other process builds an ordinary `ClientPool(relay=connection)`: its `RelayTelegramClient`s have no auth key, serialize each MTProto request (`bytes(request)`), the owner runs it on its connection behind its floodgate guards, and the raw answer is parsed client-side by the request's own reader. One authorization, one connection, one flood budget, the native code path everywhere. `cli/runtime.init_pool` routes: gateway project → gateway relay; live local daemon → daemon relay; otherwise the CLI connects itself. An older daemon/gateway (no relay, other protocol or TL layer) is a hard error asking for a restart. Requests that would end the shared session (`auth.*`, phone/2FA/TTL changes, session resets — wrapped or not) are refused by `check_allowed`; BotFather conversations (they need updates, which only the owner receives) run on the owner via the `botfather.*` relay ops.
- **Queue wake (#1868)** (`tg_agent/runtime/wake.py`): `@wake.notifies(queue)` on the enqueue repository methods sets per-subscriber events in the worker; a CLI enqueue wakes the daemon over its relay (`wake` op). The dispatcher/collection loops wait on the event with `asyncio.timeout`; their poll is only a safety net.
- CLI (`tg_agent/main.py` → `tg_agent/cli/commands/`) is the primary entry point and the product contract for coding agents (see Positioning); Web (the optional `tg-webui` package) is a legacy parallel entry to the same logic — keep it working, do not extend
- Telegram layer: `ClientPool` manages multi-account connections, `Collector` fetches messages, `Notifier` sends alerts
- Search layer: `SearchEngine` (local DB), `AISearchEngine` (LLM-powered)
- Scheduler: APScheduler wrapper (`tg_agent/scheduler/manager.py`) triggers periodic collection
- DB: single SQLite file via aiosqlite; schema in `tg_agent/database/schema.py`, migrations in `tg_agent/database/migrations.py`, connection in `tg_agent/database/connection.py`
- Filters: `ChannelAnalyzer` (`tg_agent/filters/analyzer.py`) scores channels by uniqueness, subscriber ratio, cross-channel spam, language; thresholds in `tg_agent/filters/criteria.py`
- Collection service (`tg_agent/services/collection_service.py`): orchestration layer between web/CLI and Collector/Queue — handles enqueue logic, stats collection
- Parsers (`tg_agent/parsers.py`): identifier extraction for channel import — t.me links, @usernames, negative IDs; file parsing (txt/csv/xlsx)
- Notification bot: personal bot created via BotFather through a connected account (`tg_agent/telegram/notifier.py`)
- **Agent system**: two backends selected in `AgentManager.get_runtime_status()` (`tg_agent/agent/manager.py`) — auto-selection prefers `deepagents` when usable DB provider configs exist, then `claude-agent-sdk` (needs `ANTHROPIC_API_KEY` / `CLAUDE_CODE_OAUTH_TOKEN`), then `deepagents` again; `agent_backend_override` (dev mode; `settings agent --backend auto|claude|deepagents`, the old `claude-agent-sdk` spelling is stored as `claude`) forces one. Content pipelines (`content_generation_service.py`, `cli/pipeline/generation.py`) build their own manager and call `chat_stream(thread_id=0, …)`. The Codex/ADK backends and the stdio `mcp-server` bridge they ran on were removed in #1868; `AgentRuntimeStatus.codex_available`/`adk_available` stay as always-False fields because the optional tg-webui agent page reads them
- **Agent chat is legacy** (2026-09, see Positioning): the in-process agent chat (`agent …` CLI group, TUI, web `/agent`) — frozen: keep functional, no new features. The interactive TUI is the optional package `tg-tui` ([github.com/axisrow/tg_tui](https://github.com/axisrow/tg_tui), PyPI 0.0.1; `tg_tui.app.AgentTuiApp`); `agent chat` without a prompt imports it lazily and exits 1 with an install hint when it is missing; the core must not import `tg_tui` (import-linter `core_no_tui_imports`)
- **Provider system**: `ProviderService` auto-registers LLM providers from env vars (`OPENAI_API_KEY`, `COHERE_API_KEY`, `OLLAMA_BASE`, etc.); the text/LLM adapters in `tg_agent/services/provider_adapters.py` are lightweight HTTP wrappers (no heavy SDK deps). The image adapters in the same file use official SDKs where they are cheap and clearer (see Image generation below) — the principle is "no *heavy* SDK", not "no SDK at all"
- **Content pipelines**: `PipelineService` + `ContentGenerationService` orchestrate generate → image → draft → notify → publish flow; tracked via `generation_runs` DB table
- **Image generation**: `ImageGenerationService` routes to provider-specific adapters (Together/HuggingFace/OpenAI/Replicate/Codex) via `provider:model_id` convention; auto-registers from env vars; adapters defined in `tg_agent/services/provider_adapters.py`. Since #958 the OpenAI/Together/Replicate adapters drive official SDKs (`openai` for both OpenAI and Together's OpenAI-compatible endpoint; `replicate` `async_run` replacing the manual poll loop); HuggingFace stays on raw aiohttp on purpose (its SDK returns a `PIL.Image`, pulling Pillow, vs saving the raw bytes); Codex uses the `openai_codex` SDK. `openai` is a direct dep (already transitive via langchain-openai); `replicate` is lightweight (httpx+pydantic)
- **UnifiedDispatcher** (`tg_agent/services/unified_dispatcher.py`): polls DB for generic tasks (CONTENT_GENERATE, CONTENT_PUBLISH, PIPELINE_RUN, PHOTO_DUE, etc.) and dispatches to handler methods; recovers interrupted tasks on startup
- **Photo publishing**: `PhotoAutoUploadService` / `PhotoPublishService` / `PhotoTaskService` — separate upload, schedule, publish tasks tracked in DB
- **Agent tools**: `tg_agent/agent/tools/` — modular tool files (channels, search, pipelines, images, etc.); `_registry.py` provides `require_confirmation()` gate for destructive ops and `normalize_phone()`; `react_agent.py` is ReAct fallback when claude-agent-sdk is unavailable; `manager.py` orchestrates backend selection
- **Agent tool permissions**: `TOOL_CATEGORIES` in `tg_agent/agent/tools/permissions.py` classifies every tool as read/write/delete; per-phone ACL overrides stored in DB setting `agent_tool_permissions` (JSON); `get_all_allowed_tools()` derives MCP-prefixed allow-list
- **S3 storage**: `tg_agent/services/s3_store.py` — optional S3-compatible backend for media (images); used by `ImageGenerationService` when S3 config is present

### Database access pattern

Repositories are accessed via `db.repos.<repo_name>.<method>()`. The `Database` facade exposes a `repos` bundle:

```python
db.repos.channels.get_all()
db.repos.generation_runs.list_pending_moderation(pipeline_id=1)
db.repos.settings.get("key")
```

Each repository has a `_to_<model>(row)` static helper that maps `aiosqlite.Row` → Pydantic model, including safe `.keys()` checks for nullable/optional columns added by migrations.

**Connection-wide write lock (issue #569).** A process shares one `aiosqlite.Connection` (autocommit + WAL). All DML must go through one of two locked helpers on `Database` so coroutines on the same connection cannot interleave writes and commit each other's open transactions prematurely:

- `async with db.transaction() as conn` — multi-statement writes; runs `BEGIN IMMEDIATE`, holds `Database._write_lock` for the whole block, commits on clean exit and rolls back on exception.
- `await db.execute_write(sql, params)` / `await db.executemany_write(sql, seq)` — single-statement autocommit writes; acquires the same lock for the duration of execute+commit.

Reads (`SELECT`) stay lock-free. Repositories accept `database: Database | None = None` and call `self._database.transaction()` / `self._database.execute_write()`. Direct `await self._db.commit()` in repositories is a regression — use the helpers.

### Web app wiring

- `tg_webui/assembly.py` (in the tg-webui repo, `src/`) — `register_routes()` imports and mounts all routers; `configure_app()` binds the `AppContainer` to `app.state.*`
- `tg_webui/container.py` — `AppContainer` inherits shared services from `tg_agent/runtime/container.py` and adds templates/timing state; injected into FastAPI `app.state` at startup; accessed in routes via `tg_webui/deps.py` helpers (`deps.get_db()`, `deps.get_templates()`, etc.)

## Key Patterns

- **Entity cache**: a peer the session store knows is answered from it, with no request. Collection reads no dialog list up front (#2000): a real miss goes through `resolve_entity_with_warm` — one sweep when none ran inside the warm TTL, otherwise one bounded `fetch_peer_by_id`. The worker's start and the daily job are the only regular list reads (`warm_all_dialogs`), and the start skips an account whose `dialog_cache` snapshot is less than a day old. Do not add a warm-up before a resolve or on a warm-flag TTL: it cost one sweep of every account about once an hour
- **Flood wait rotation**: `ClientPool.get_available_client()` skips accounts where `flood_wait_until` is in the future; falls back if all clients are in-use
- **Config key dropping**: `_walk_and_substitute` in config.py — if a YAML value is purely `${ENV_VAR}` and that var is empty/absent, the key is dropped entirely (not set to "")
- **Incremental collection**: `min_id = channel.last_collected_id`, `reverse=True`; after the loop, `last_collected_id` is updated to `max(seen message_ids)`
- **Batch insert**: `INSERT OR IGNORE` + `UNIQUE(channel_id, message_id)` — duplicates silently skipped
- **Cancellation**: `Collector._cancel_event` is an `asyncio.Event`, checked every 10 messages in the iter loop and at each channel boundary
- **Session tokens**: custom HMAC-SHA256 signed tokens in `tg_webui/session.py` — payload is `{user, exp}`, secret persisted in DB settings table, cookie max-age 30 days (`Secure` on HTTPS)
- **CollectionQueue** (`tg_agent/collection_queue.py`): `asyncio.Queue` + single worker task, task status (`pending/running/completed/failed/cancelled`) tracked in DB
- **DB migrations**: `_migrate()` in `tg_agent/database/migrations.py` uses `PRAGMA table_info` to detect missing columns and issues `ALTER TABLE ADD COLUMN` as needed
- **Keyword matching**: plain text (case-insensitive substring) and regex (`re.IGNORECASE`)
- **Saved-query exclusions are one rule (#2047)**: `exclusion_matches` / `split_exclude_patterns` in `tg_agent/models.py` — a pattern is a literal, case-insensitive substring. The notification matcher calls them directly; the saved-query SQL calls the same functions through the `sq_excluded` SQLite UDF (`tg_agent/database/udf.py`), registered on every connection in `open_connection`. Do not add a second `LIKE`/substring implementation (two drifted apart), and open SQLite connections for saved-query searches only through `open_connection`
- **Channel filters**: `ChannelAnalyzer` checks `low_uniqueness`, `low_subscriber_ratio`, `cross_channel_spam`, `non_cyrillic`, `chat_noise`, `auto_feed`; filtered channels skipped during collection unless `force=True`
- **Channel creation date**: `channels.created_at` stores Telegram `entity.date` (channel creation timestamp); captured via `resolve_channel()` and `get_dialogs_for_phone()`; distinct from `added_at` (when added to the system)
- **Collection service**: `enqueue_channel_by_pk(pk, force)` respects `is_filtered` flag; `enqueue_all_channels()` uses `full=False` for incremental collection
- **Hour x Weekday Heatmap**: `db.repos.messages.get_hour_weekday_heatmap(channel_id, days)` → `[{hour, weekday, count}]`; weekday 0=Sunday per SQLite `%w`; service wrapper: `ChannelAnalyticsService.get_heatmap()`; CLI: `analytics channel`; Web: `/analytics/channels/api/heatmap`
- **Cross-Channel Citations**: `db.repos.messages.get_cross_channel_citations(channel_id, days)` → sources by `forward_from_channel_id` with JOIN to channels for title/username enrichment; stored as positive MTProto channel ID
- **Image adapter convention**: `ImageAdapter = Callable[[str, str], Awaitable[str | None]]` — signature is `(prompt, model_id) → URL/path`; model string format `provider:model_id` (e.g. `together:black-forest-labs/FLUX.1-schnell`); without prefix falls back to first registered adapter
- **Content pipeline flow**: CONTENT_GENERATE task → `ContentGenerationService.generate()` → LLM text → optional image → `generation_runs` record → if AUTO publish mode, enqueues CONTENT_PUBLISH → `PublishService.publish_run()` sends to target channel
- **Write-target resolution (#1829–#1831, #1841–#1843)**: a write only needs an InputPeer. Known peers are answered from the session store first — `cached_input_peer()` in `tg_agent/telegram/pool_dialogs.py` — and that hit must not pay the gates of network resolves (the per-account username budget, the resolve-family flood check); only a miss takes the gated path. Numeric ids are normalized with `bare_channel_id`. Pool clients use `FreshEntityStringSession` (`tg_shared.sessions`): one current row per peer and per username, so a moved username resolves to its current owner.
- **A schedule stays a schedule (#2077)**: Telegram publishes a `schedule_date` less than 10 s ahead at once and answers with the update of a normal message. `TelegramTransportSession.publish_files(schedule=…)` is the only way a schedule leaves: it runs Telethon's `send_file` on `_ScheduleDispatch` (`tg_agent/telegram/backends.py`), which requires a lead of `MIN_SCHEDULE_LEAD_SEC` (15 s) before the upload and again where the request leaves (the upload and the gate waits eat it), and raises `SchedulePublishedImmediatelyError` with the live ids when the answer shows a published message. `ScheduleLeadTooShortError` (a `ValueError`) means nothing was sent. A photo Telegram published at once is delivered — a registry row and a `completed` item — never a cancel handle. Do not add a second `send_file(…, schedule=…)` call site.
- **A due item keeps what went out (#2080)**: `PhotoTaskService._run_claimed_item` writes the ids of each album group on the row before the next group is tried. A refusal after part of the item went out leaves it `failed` with those ids and a reason naming them (`N of M file(s) published, message ids …`); only a refusal nothing went out for is deferred (#2054). No verb re-runs a `failed` due item — a retry or requeue verb must skip what the row already holds, or it publishes that part twice.
- **An auto-upload file is claimed before it is sent (#2046)**: `claim_auto_files` inserts the ledger row without `sent_at` (taken), `mark_auto_file_sent` stamps it, and the run gives back what it did not send (`finally`). A claim outlives its process, so the worker's start (`PhotoTaskService.recover_running`) frees the claims a dead run left — only those: the row keeps the holder (`claim_pid`, `claim_start_identity`), and a run alive at the start, a manual `run-due` under the daemon's restart, keeps its claims (#2114). Do not send an auto job's files on a path that skips the claim. One job's failure does not stop `PhotoAutoUploadService.run_due` (#2048): the reason goes on that job's row, and the run raises at the end naming the failed jobs.
- **A RUNNING item is held while its process lives (#2125)**: `claim_next_due_item` and the ad-hoc RUNNING item of `send_now` keep the same holder pair as the file claims, and `requeue_running_items_on_startup` returns to `pending` only the items of a process that is gone (or rows nobody vouches for — the legacy ones). A manual `run-due` alive at the worker's start keeps its item; the tick claims nothing of it. Do not requeue a RUNNING item anywhere a holder's liveness has not been judged.
- **A collection task's count is the sum of its passes (#2017)**: `collection_tasks.messages_collected` is what the task saved over all its passes, and every report (`channel collect --wait`, the task row, the jobs read model) reads that one column. A deferral keeps it — `reschedule_collection_task` writes it only when given a value — and a pass adds its own count to what the row held at its start (`CollectionQueue._saved_before`); a `full` pass re-reads from the top and counts that part again, so it adds to nothing. The queue's `COMPLETED` and `FAILED` writes pass `close_deferral=True` (clears `run_after`, replaces the note); a cancel leaves the row as it was. The row is a base only after a pass ended: the channel's cursor moves when a pass ends, so a worker that died inside a pass left flushed messages the next pass reads again — `reset_orphaned_running_tasks` zeroes the count and the task counts from zero again. A deferral after a cursor write a busy database refused keeps only what the cursor sits past: the retry reads the rest again and counts it once more (`CollectionPersistenceError.read_again`, #2170) — a task that ends `failed` there still says all it stored. Do not reset the count on any other deferral, write a pass's own count as the task's, or carry a count over a RUNNING row whose worker is gone.
- **An initial collection belongs to the channel (#2130, #2164)**: the decision to notify is never derived from `last_collected_id` alone. What was posted before the channel's initial collection began is archive, and no pass notifies for it — whoever reads it: the task that began it, the next task after a `failed` or `cancelled` one, a command rerun without a daemon. The collector writes the boundary (`channels.archive_until`) before the first pass reads. A later pass whose first unread post is older than the boundary reads silently and stops at the first post dated at or after it, which is left to the next regular collection — until a regular pass has stored a post of its own. A `full` run on a channel never collected before is that channel's initial collection too — it writes the boundary, at its task's mark when it has one — and then reads to its own end: the mark on its task row (PR #2158), or the top of the history without a queue. The channel's boundary is not where a `full` run stops, and a `full` run on a channel with a cursor writes nothing. The 24-hour notification rescan re-presents nothing dated before the boundary (#2159), and a pass an exception ended checks its saved posts before the exception goes on. That check is a best effort on every exit (#2172): its own failure is logged with what ended the pass and never raised in its place — the queue reads the pass's own verdict, and a regular pass it failed on is `completed`, not read again above the posts the check missed. Do not clear the boundary when the archive is read — the rescan needs it — and do not add a second place for it.
- **A pass that could not write what it read is not a success (#2149)**: `_flush_collection_batch` and `_finalize_collection_pass` keep the first write the pass could not make (messages not stored whole, the task's progress, the channel's cursor) on `CollectionPassState.persistence_error`, and `_collect_channel` raises it as `CollectionPersistenceError` once the client is released — only where the pass would otherwise return a count; a cancelled run and a pass failing for another reason end as before. The queue ends such a task `failed` with the reason at once (no retry pass, no #1895 pause: the database is not the channel's fault); a busy one (`_is_transient_busy_error` on the cause) is deferred and read again from the cursor, bounded like the idle pass. The cursor still never passes an unstored message. Do not log-and-return a count from a failed insert, cursor or progress write, and do not flush a stored batch twice: one whose progress write failed is emptied before the stream ends, because a second flush would count it again — and so is one stored just before the run stops under a paused runtime (#2161), whose second count lived on the task row past a worker's restart.
- **A stream a refused flush ended reads on (#2160)**: a batch `_flush_collection_batch` refuses ends the stream, and `_finalize_collection_pass` gives that batch one more attempt. Stored, the pass is not done — the tail was never requested — so `_collect_channel` goes round again from the cursor the leftover flush moved, as it does after a FloodWait or a schema-drift rotation; refused again, the pass reports it (#2149). Do not return a count for a stream that stopped at a failed flush: a 6-post channel read in batches of 2 ended `completed` with 2 while posts 3–6 were never requested, and `channel collect --wait` printed the 2 as the result.
- **A retry is not a failure (#2134)**: a collection pass that failed with an ordinary error and still has retry budget goes back to `pending` in one write — the reason on its note (`Retry pass k/3: <reason>`), the deadline in `run_after`. `_handle_collection_exception` writes `failed` only as the final outcome: the budget spent, or a channel that cannot come back. Do not write a terminal status before a deferral: for the few milliseconds between the two writes the row read as a finished task with `completed_at` set — `channel collect --wait` exits 1 on it, `scheduler queue-status` counts it — and a stop in that gap lost the retry.
- **Collection identity and terminal verdicts (#1769, #1779, #1783, #1805)**: the collector resolver (`tg_agent/telegram/collector_resolve.py`) never streams a peer it cannot tie to the tracked row — a username-resolved peer must be a channel with the stored id (`_username_owner_mismatch`), otherwise nothing is read. Rows nothing can recover are reported as `ChannelCollectionTerminalError(code)`: `UsernameChannelIdMismatch` (a reoccupied username; also quarantined for review), the vacant-username codes, `HistoryNumericUnresolved` (a numeric id every connected account misses). `CollectionQueue` stamps `terminal_code`/`terminal_at` and the bulk enqueue defers the row for `collection_terminal_defer_days` (30). Only a peer miss is evidence: a flooded or unavailable account, or an owner recorded on another account, keeps the failure transient (review flag, no stamp)
- **Flood families (#1832, #1844)**: a read-side FloodWait is recorded per (account, family) and leaves the account writable; write-family floods stay account-wide (`tg_agent/telegram/flood_scope.py`). Both stores implement the slice — `AccountsRepository` and the gateway's `GatewayPoolStorage`. In gateway mode the gateway's guards gate every relayed request; `account flood-status|flood-clear` read and clear the gateway's state (#1845). Collection keeps an account flooded only on username lookups (`COLLECTION_ALLOWED_FAMILIES`) and runs it cache-only. Each pick and the availability report standing for it share one rule (`AccountLeasePool._blocked_until`) — when they disagreed, the queue looped on "no active connected clients" (#1879): the first pick judges by the collection rule (`allow_families`); the lookup-retry pick, its report and the rotate decision by what can look up right now (`block_families=LOOKUP_FAMILIES` in `tg_agent/telegram/flood_scope.py` — only the account-wide flood and the lookup's own families block, #1889)
- **Flood-guard state across processes (#1868)** (`tg_agent/telegram/flood_snapshot.py`): the pool's `TelegramRateLimitGate` (category + per-peer windows, incl. the sustained tier), `FloodCircuitBreaker` and `OutgoingRateCeiling` are snapshotted with wall-clock stamps into the `flood_guard_snapshot` setting — on teardown and every 30 s by the worker/gateway — and replayed once per pool lifetime in `initialize()` (the replay merges without de-duplication: never twice). Only the session owner writes/restores (a relayed pool is gated by the owner), and a pool that never restored never overwrites the snapshot. The resolve limiter keeps its own `resolve_rate_limiter_snapshot`.
- **A blocked read names its guard (#2004)** (`tg_agent/telegram/block_state.py`): the gate's read windows, the breaker's read entries and the stored family pauses are the three reasons a read waits, and this module is the one place that reads them to say why — `blocked by gate: <reason>, phone <short-id>, window opens ~<time>` on the task row, the stderr line and `accounts_status.blocked_reads`. The family pauses are read from the pool's store on every call, never from the pool's TTL cache: another process may write them. A deferral by the pick names what blocks each account from the pick's own rows (`AllCollectionClientsFloodedError.accounts`, the #1847 sources). An idle stream asks for the reason before it reports a bare timeout; do not add a second wording for a block.
- **A connecting gateway account verifies only its own premium flag (#2052)**: `LiveTelegramAccess.connection` runs `_refresh_premium_flag` for the account it just connected — once per connection (#1749's live re-check, persisted into the gateway catalog). Do not call `_refresh_premium_flags()` there: every newcomer re-checked all connected accounts, n(n+1)/2 `fetch_me` calls at startup (10 instead of 4 on the live gateway). A pool that connects its accounts in one `initialize()` keeps the single sweep per start.
- **A refusal is not dispatched wherever its guard ran (#2117)**: a `TelegramRateLimitedError` is raised before any Telegram call. The relayed client's guard counts a request as a write when it hands it to the session owner; when the owner's refusal comes back, `OwnedRpcGuard._result` takes that write back, and an operation no guard of this process tracks ends in a dispatch refusal as `not_sent`. `rebuild_error` names the account by the key the request used (the project's phone), never by the owner's (a gateway store id). `delivery uncertain` stays for a write still in flight and for a timeout after a dispatched send.
- **The Premium search pause is an account row (#2053)**: `report_premium_flood` stores the wait as a `premium_search` family row of `account_family_floods` — the durable place of every other read-family pause — and the premium pick, its unavailability reason and its availability report read the stored rows back (`FloodRotationMixin._premium_flooded_phones`). The row itself gates the premium pick alone: the general account ruler skips `PREMIUM_SEARCH_FAMILY`. A pool-owned client's guard scopes the same FloodWait to that family too (#2101): telethon-floodgate lists neither premium search RPC as read-only, so `OwnedRpcGuard` maps `PREMIUM_SEARCH_RPCS` to the family itself — in memory, at the dispatch boundary and in the durable report (`_family_scoped`); without it one search's FloodWait paused the whole account. No second store or snapshot component for it.
- **A read of an account's own dialogs keeps its account (#2071)**: `search --mode my_chats` — and `--mode channel` without an id, the same read — pins its pick to the default account (`ClientPool.get_default_phone`, the #1480 rule) and judges it by `OWN_DIALOGS_FAMILIES` (`history`) alone. A FloodWait on username lookups must not move a person's chats to another account; when the account itself cannot read, the result is its pause (`error` + `flood_wait`), never another account's dialogs.
- **Destructive tool confirmation**: agent tools that delete data require `confirm=true` argument; `require_confirmation()` in `_registry.py` returns a warning response if not confirmed
- **Error text (#1968, #1982)**: a failure never stores or surfaces an empty reason — every exception text that reaches a stored row, a result field, or an event payload goes through `error_text(exc)` (`tg_agent/utils/errors.py`), so a message-less exception surfaces its class name; guard: `tests/test_error_text_convention.py`
- **Notification outcomes (#2060, #2061, #2063)**: `Notifier.notify()` answers `True` only for a delivered or unconfirmed send. A Bot API 429's `retry_after` and the wait a Telegram refusal names are remembered as deadlines — sends inside them are postponed (not sent, not a breaker failure) and `Notifier.retry_after_sec` says when to come back. A MODERATED draft alert that did not go out is kept as a `DRAFT_NOTIFY` task (one per run: the idempotency key `draft-notify:<run_id>`), due after that wait and dropped without sending once the run is moderated. A DM ping whose send answered without a message id is recorded in `ping_monitors.nudge_unconfirmed_at`; the next check reads a page of history and sends it only when nothing of ours landed after the attempt.
- **Decision provenance (#1307)**: automation decides only where automation decided before; operator decisions are never silently overridden. Every decision field carries an `*_origin` column (`channels.active_origin`, `channels.filtered_origin`, `accounts.active_origin`, `generation_runs.moderation_origin`), and every human write appends old/new values to the `decisions` journal. Writes go through the guarded repository methods (`set_channel_active`, `set_channel_filtered`, `set_filtered_bulk`, `reset_all_channel_filters`, `set_account_active`, `set_moderation_status`) whose SQL carries `(? = 'human' OR <origin> != 'human')`: an `origin='auto'` write on a human-owned row is suppressed (and the suppression journaled as evidence), while `origin='human'` always applies. Set `origin='human'` only for a real operator action (CLI flag/toggle, web action, approval queue); everything else stays `origin='auto'`. Never add raw SQL writes to these columns outside the guarded repo methods — `tests/test_provenance_conventions.py` fails any new unpinned site — and never purge messages of `filtered_origin='human'` channels (collector `_maybe_auto_delete` skips them).
- **DM journal ids never repeat (#2078)**: `incoming_dms.id` is `AUTOINCREMENT`. A reply draft (`dm_reply_drafts.incoming_dm_id`) outlives the 24 h journal row it points at; a plain rowid restarted from 1 once the prune emptied the journal, and the next message inherited that draft. Legacy tables are rebuilt by `_never_reuse_incoming_dm_ids` (counter seeded above every id a draft references)
- **Gateway DM consumer** (`tg_agent/gateway/event_consumer.py`, #2070/#2072): a full journal page (`EVENT_PAGE`) means the tail goes on — the consumer reads the next page at once and waits for a push or the poll only on a short page. History recovery confirms the journal boundary (cursor + acknowledgement) only when every active granted account was read: an account on a flood wait is not asked before the wait ends, and one without a client or with a cut-short sweep keeps the recovery unfinished (in memory: floor, seen-until, accounts done) with `resync_required` on, until a later poll reads that account alone. The "seen until" a recovery reads on from is each account's own (`latest_message_dates()`, #2102): one project-wide date let one account's newer messages hide a conversation another account missed; only an account with nothing archived falls back to the project's newest
- **A DM cursor is never an archive maximum (#2044, the #1428 lesson)**: `dialogs archive-history` resumes from `dm_backfill_cursors` (`DmMessagesRepository.backfill_cursor`), which only the backfill moves — for a dialog it was stopped in and for one it read to the end alike. `dm_messages.MAX(message_id)` is moved by the listener, the catch-up and the gateway consumer: one listener record used to close the whole old history behind it, and a finished dialog started from the newest archived message skipped what nobody archived in between (ignored dialogs, Saved Messages). The archive lists fresh by `message_date`, not by arrival (#2040)
- **An incomplete DM archive is not a success (#2058)**: `dialogs archive-history` exits 1 when a dialog was not read to its end or the run stopped — a partial snapshot, a saturated `history` gate. `backfill_account` (`tg_agent/telegram/dm_archive.py`) returns what it did not read instead of logging it: one line in `stats["failed"]` per unread dialog and per stop, and `incomplete`, both set only by its `_fail` — the command prints the lines on stderr and puts `incomplete` into its summary line. A refusal or a pause is described by `describe_rpc_failure` (the RPC, `not dispatched`, the retry deadline); a stop on a saturated `history` gate names the wait of its last probe (`_acquire_history_slot` returns 0.0 for a taken slot, else the wait). A skipped dialog reported from the logger with a count in the summary read as a complete archive: a backup that checks the exit code never retried
- **A requested dialog that is not a personal one is an invalid request (#2162)**: `dialogs archive-history --chat-id` takes the user ID of a personal dialog of the account — a person, a bot, Saved Messages. A group or a channel the account is in, or an id absent from its fresh dialog list, used to narrow the run to nothing and answer `dialogs=0 … errors=0`, exit 0. `backfill_account` raises `NotPersonalDialogError` on that snapshot, before any history is read (one foreign id in `chat_ids` refuses the whole request), and the command answers like a non-numeric id: one line on stderr (`Invalid --chat-id: … — not a personal dialog of …`), exit 1, no summary. The requested ids are compared bare (`bare_channel_id`, as the other id options do), so the marked `-100…` spelling of a channel names its type; the check and the narrowing share that bare set — an id that passes the one is read by the other. Do not report it through `_fail` — `incomplete` and the rerun advice tell the consumer to run the command again, and a rerun finds the same dialog list
- **A step that left for Telegram is never sent again blind (#2067, #2141)**: `dialogs.send`, `dialogs.forward_messages`, `dialogs.create_channel` (`STEP_JOURNALED_COMMAND_TYPES`) keep a step journal (`task_journals`, `TaskJournalMixin` + `StepJournal`): the service marks the step where its request leaves (`before_send`), a refusal — an RPC error, a flood wait, a local guard — drops the mark, and so does a failure the dispatch guard saw end before it dispatched anything (its verdict is on the exception, `diagnostic_fields(exc)["delivery_state"] == "not_sent"` — a stop inside the guard's own wait; `delivery_of` reads both); a failure that says nothing about what Telegram did leaves it unknown. A command stopped before its request left therefore runs again and happens once; one stopped after it left ends `failed` with `delivery uncertain` — not retried, not called sent: the message may already be out, the channel already created. The journal is written at the claim, goes with the clean terminal write, and a row without one (left by the older version) keeps the once-only rule. A queue joins the contract by mixing the mixin, journalling at its claim and marking its steps where their requests leave. A draft rejection cancels its queued `dm.send_reply` in the same transaction (#2036): a re-approval queues nothing, only a new `dm drafts send` does
- **An edit Telegram does not modify is a success (#2116)**: `TelegramActionService.edit_message` answers `MESSAGE_NOT_MODIFIED` with `TelegramActionResult(note=EDIT_ALREADY_APPLIED_NOTE)` — the message already carries the requested content, the goal of the edit is reached. The queue handler keeps the note as `result_payload.detail` (`dialogs queue status` prints `detail=`) and the row is `succeeded`; there is no separate status. Do not compare the text locally before an edit: the text goes through the client's Markdown parse, so a comparison is not exact, and a read before every write couples the write to the read flood families
- **A join is limited and journaled (#2154)**: every join — `dialogs join`, the queued `dialogs.join`, the `join_channel` agent tools — runs through `TelegramActionService.join_dialog`. An account makes at most two joins in 24 h (the `joined`/`requested` rows of `join_log`); the third is refused before the pool is asked for a client, and `force` (CLI `--force`, the queue payload) skips the limit, never the journal. The row is written when Telegram answers, so a call a local gate deferred spends nothing. One join is one row for the limit: the `joined` row that completes the account's own `requested` row of the same chat (an admin's approval) is not counted again — that row names its request (`approves_request`) and `joins_since` reads the mark alone, never the journal's shape (a declined request followed by the account's own join is a join). `InviteRequestSentError` is the result's `requested` status, not an error: a chat that admits by request has not been joined. The latest row of an (account, chat) pair is its status — `dialogs join-status` reads it. Do not call `join_channel`/`import_chat_invite` from a second site
- **An acknowledged join is reported with what its record could not keep (#2173)**: once Telegram answered, `join_dialog` raises for nothing. A journal row or a dialog cache clear the database refused comes back on the result (`JoinDialogResult.journal_error` / `cache_error`, worded once in `notes()`): the CLI keeps the join's line on stdout, prints the notes on stderr and exits 1; the queue row stays `succeeded` with them as `detail`; the agent tool appends them. A refused row is not counted by the limit and is not in `dialogs join-status` — never send a second join to recover it, and never raise over a join that happened: a caller told `Error joining` sends it again
- **What follows a join is watched and journaled (#2154)**: `dialogs join` opens a `--watch` window (default 50 s, `0` off) right after Telegram answered — `incoming_wait.chat_events` subscribes to the chat's new messages on whichever process owns the connection (the `wait.messages` relay op, or a handler on the pool's own client) and `collect_window` keeps every arrival until the window closes (the relay op's settle tail is the window itself: the owner re-arms its hold to `settle_sec + grace` at every push, so an early message cannot close the window); then `TelegramActionService.chat_membership` asks the account's standing with one `channels.getParticipant` (`TelegramTransportSession.get_participant`, a gate operation of its own, `telegram_get_participant` in the `default` bucket; at the RPC boundary the guard tags `GetParticipantRequest` `rpc_default` and scopes its FloodWait to the family — drop both rows once floodgate registers it) — for a channel or supergroup alone: a basic group's id carries no `-100` marker and has no standing to ask. The record's watch fields (`sender_id`, `is_bot`, `has_buttons`, `mentioned`) ride a relay push only for a subscriber that asks for them (`watch_fields`): a CLI on an older build reads seven keys. The journal gets `challenge` (a bot's message that mentions the account or carries inline buttons — not every bot's message) with the bot and `delay_sec`, then `restricted`, `kicked` or `clean` with `watched_sec`; `clean` is a member with no challenge vouched for by the standing — a standing that was not answered journals none; the latest row is the pair's status, so a restriction keeps the challenge's bot and delay on its own row. The last line of `dialogs join` is the verdict; the queued `dialogs.join` and the `join_channel` tools join without the check. A window served by a session owner too old for the record's watch fields is never read as clean: said, exit 1, nothing journaled. A chat whose join request waits for an admin is gated before every collection pass (`CollectionQueue._await_join_request` → `join_watch.follow_join_request`): not a member yet — the task is deferred 5 min and the channel never earns the `ChannelPrivateError` streak; approved — `joined` is journaled, the standing alone is asked (no window: the challenge came and went before the queue noticed), and the requester is remembered as an account that can read the chat (`remember_channel_phone`): the pick follows it for a chat without a @username; a chat with one is readable by any account and its pick is not pinned (#2003). `dialogs join-status --refresh` re-checks the pairs in member states and the waiting requests (one request per chat) and journals what changed — a lifted restriction is `clean`, a request approved where the queue never looked (another account of the chat is a member) is `joined`; a basic group is left alone. A verdict row the database refuses comes back to the caller (`join_watch._journal` returns the reason — #2173's rule for the join's own row): a problem of the verdict, an incomplete refresh; in the queue it is logged, and the next pass finds the request again and writes the row anew. Do not add a second `channels.getParticipant` call site, and never press the button for the user — that check is the human's
- **HTMX progressive enhancement**: collect routes check `HX-Request` header to return HTML fragments vs redirects
- **Frontend policy — HTMX vs fetch()**:
  - **HTMX** — for operations where the server returns an HTML fragment to swap into the DOM (server-driven swaps): collect buttons, badge updates, form submissions with DOM replacement
  - **fetch()** — only for: (1) JSON endpoints without DOM replacement, (2) streaming/SSE responses (agent chat, image gen), (3) complex client-side logic before/after the request
  - PR review rule: reject fetch() where HTMX fits, and vice versa
- **Identifier parsing**: `parse_identifiers()` splits text by comma/semicolon/newline; `extract_identifiers()` regex-extracts t.me links, @usernames, negative IDs; `parse_file()` handles txt/csv/xlsx
- **aiosqlite connection cleanup**: in tests using raw `aiosqlite.connect()`, always wrap in `try/finally` with `await conn.close()` — an unclosed worker-thread blocks pytest process exit
- **SQL in triple-quoted strings**: Python does NOT concatenate adjacent string literals inside `"""..."""`; for values with quotes use parameterized `execute()` with `?`-placeholders, not inline values in `executescript()`
- **JOIN on `channels`**: always `ON x.channel_id = c.channel_id`. `channels.id` is the DB primary key and is used only in dedicated pk-lookups (`get_by_pk`, `set_channel_type`, `delete_channel`). Every sidecar table (`messages`, `channel_stats`, `generated_images`, `forward_from_channel_id`, etc.) stores the Telegram channel_id, so joining on `c.id` silently returns zero rows for any channel whose pk differs from its Telegram id. Enforced by `tests/test_sql_conventions.py`.
- **pytest-timeout**: global 120s timeout configured in `pyproject.toml` (`timeout = 120`) as a deadlock guard; dependency `pytest-timeout` in `[dev]`
- **Warnings are errors**: `filterwarnings = ["error"]` in `pyproject.toml`; CI has a dedicated step that fails if this is ever relaxed — fix warnings, don't suppress them
- **Test parallelism split**: root `conftest.py` auto-marks tests as `aiosqlite_serial` if they use the `cli_db` fixture or contain `import aiosqlite` (raw aiosqlite calls); the marked lane runs `-n auto --dist=loadfile` (sequential within each file, independent files in parallel), everything else runs with `-n auto` (`--dist=loadfile`, worker count capped at 4 by default, `TGCF_PYTEST_XDIST_WORKERS` to override; `::`-style single-test invocations and real-TG gate envs force 1 worker). Locally `-n auto` reserves one core (`cpu - 1`, no load term — the #780 load-aware throttle was removed in #1463: load average is a queue signal, not free CPU, and it collapsed `-n auto` to 1 worker on busy machines); on CI (the `CI` env var is set) every runner core is used (#944), so `-n auto` reaches the full cap
- **`db` fixture is `:memory:`**: `tests/conftest.py` provides `db` as `Database(":memory:")`. The `real_pool_harness_factory` fixture depends on `db` and passes it to the harness. Any fixture/test that calls `real_pool_harness_factory()` **must** accept `db` as a parameter and use that same instance — creating a separate `Database(tmp_path / "test.db")` would give the code under test and the harness different DB instances, breaking account lookups.

## Conventions

- Review = the standard AO review cycle for all PRs, including pool/lease/session/security layers (`ao review trigger` on the current head → address inline findings → push; re-review after fixes). No extra second-reviewer requirement (dual Claude+Codex retired 2026-10-16); reconcile reviewer disagreement against the code and prefer the deeper analysis.
- **CLI-first**: the CLI is the product contract for coding agents; every new capability lands as a CLI command first (with tests + real-TG manifest coverage) and updates `skills/tg-agent/SKILL.md` / `reference.md` when it changes the agent-facing surface. Legacy surfaces (see Positioning) are frozen — parity with them is no longer a requirement
- Async everywhere (asyncio)
- Pydantic v2 models (`model_validate`, not `parse_obj`)
- Config via `config.yaml` with `${ENV_VAR}` substitution
- Web auth (legacy web panel): HTTP Basic Auth (password only via `WEB_PASS`, username hardcoded as "admin")
- ruff for linting: line-length=120, target py311, rules E/F/I/N/W
- Tests: pytest-asyncio with `asyncio_mode="auto"`
- Session strings stored as `enc:v2:*` when `SESSION_ENCRYPTION_KEY` is set; startup fails fast if encrypted rows exist without key
- `SESSION_ENCRYPTION_KEY` resolution (#1699): config.yaml/env → opt-in OS secret store (`tg-agent key set`; macOS Keychain / Windows Credential Manager / secret-tool, 0600-file fallback in the global store root) → warning + degraded pool. Both former raw env read sites (config loader and `Database.__init__` default) route through the shared resolvers (`resolve_session_encryption_secret` / `resolve_session_secret_from_env_or_store`); `TG_AGENT_SECRET_STORE=off` disables the store layer (tests set it for hermeticity)

## CI

- GitHub Actions: `.github/workflows/ci.yml` — runs on push to `main` and on all PRs; branch names containing `+` are rejected. Split into **parallel jobs** (#1090, #1097 §5) that fan out for speed: `check-branch-name` (PR only), `lint` (ruff), `static-checks` (gates below), `tests`. This parallel split is the CI speedup that landed. Structure is regression-guarded by `tests/test_ci_workflow_structure.py`.
- **Dependency review gate (#1704)**: a `dependency-review` job (PR only) blocks PRs introducing a dependency — **direct or transitive** — with known CVE/malware advisories (`fail-on-severity: moderate`, blocking, unlike the advisory pip-audit). Raise the threshold to `high` if it gets noisy; never make it advisory.
- **Lockfile (#1706)**: the committed `uv.lock` (uv workspace, root + `packages/*`) is the full-closure dependency graph the review gate diffs against. Installs stay on pip; any PR touching dependencies must regenerate it (`uv lock`) — a stale lock reds `static-checks` (`uv lock --check`).
- **Test gate (#1090)**: the `tests` job runs the **full** suite on both PR and main — smoke first, then parallel (`-n auto -m "not aiosqlite_serial"`), then the serial lane (`-m aiosqlite_serial -n auto --dist=loadfile`), with coverage. (pytest-testmon selective runs were evaluated and dropped: testmon only deselects single-process and crashes under xdist+coverage, so a testmon PR gate would run single-process without coverage — often *slower* than the full `-n auto` sweep on this large suite, not faster. The parallel-job split is the real win.)
- Import architecture contracts: `lint-imports --config .importlinter` — CLI/web/agent-tools entrypoints must not import `telethon` directly (raw Telethon stays behind the telegram layer); the core imports the optional `tg_webui`/`tg_tui` packages only lazily, from `serve` and `agent chat`
- CI enforces `filterwarnings = ["error"]` in `pyproject.toml` (dedicated check step in `static-checks`)
- Code-health tooling in `static-checks`: `scripts/code_health.py --fail-on F` (blocking cyclomatic-complexity gate, radon+vulture). Advisory scans (`continue-on-error`): jscpd duplication, `pip-audit` (dependency CVEs, #1053/#1097 §4), bandit. **Doc-coverage (interrogate, #1072) is NOT in CI** — it stays a local script (`scripts/doc_coverage.py`); "no docstring" ≠ "dead code (uncalled, vulture)" — independent signals, different PRs.
- Other workflows: `real-provider.yml` (opt-in live provider smoke), `docs.yml` (mkdocs → GitHub Pages), `release.yml`

## Real Telegram Testing

- Default rule: tests stay fake/harness-first; real Telegram is never the default path; live tests are opt-in via gate env vars only
- Real-CLI integration suite: `tests/cli_real_tg_integration/` (subdirs by category: `safe_ro`, `safe_write`, `mutation_safe`, `mutating`, `heavy`, `manual`, `dangerous`, …) with a `command_manifest.py`; every CLI leaf command must be either covered or manifested — invariants enforced by `test_real_telegram_policy.py`
- Any live Telegram pytest must use `real_telegram_sandbox` plus a `real_tg_*` marker
- Mutating flows such as BotFather, photo send, auth, and `leave_channels` must not be converted to generic live pytest cases

### pytest markers
- `aiosqlite_serial` — auto-applied by conftest; its lane runs `-n auto --dist=loadfile`, i.e. serially within each file (raw aiosqlite or `cli_db` fixture)
- `native_backend_allowed` — explicitly exercises native Telethon allowlist flows
- `real_tg_safe` — opt-in read-only sandbox; gate: `RUN_REAL_TELEGRAM_SAFE=1`
- `real_tg_mutation_safe` — opt-in bounded operator-approved mutations; gate: `RUN_REAL_TELEGRAM_MUTATION_SAFE=1`
- `real_tg_manual` — opt-in mutating sandbox, manual only; gate: `RUN_REAL_TELEGRAM_MANUAL=1`
- `real_tg_never` — must never request a real Telegram client
- `telegram_unit` — pure unit test, no transport wiring
- `real_materializer` — uses real `SessionMaterializer` instead of stub
- `real_provider_smoke` — opt-in live LLM/image provider API smoke
- `codex_image_live` / `codex_cli_live` — opt-in live Codex SDK/CLI tests; gates: `RUN_CODEX_IMAGE_LIVE=1` / `RUN_CODEX_CLI_LIVE=1`
- `e2e` — end-to-end browser test using Playwright

### Test levels (unit / integration / smoke / e2e)
A second classification axis layered on top of the markers above, **auto-applied** at collection time by `_infer_test_level` in root `conftest.py` — no manual annotation needed. Run a level with `pytest -m <level>`. An explicit hand-written level marker on a test/module always wins over the heuristic.
- `unit` — pure logic, **no DB at all**, no HTTP/file-IO/subprocess; fast. Default when nothing else matches.
- `integration` — exercises a real in-process subsystem: **any `Database` including `:memory:`** (fixtures `db`/`cli_db`, or file-backed DB built inline), the FastAPI app over ASGI (`build_web_app`/`build_web_container`/`ASGITransport`, fixtures `client`/`base_app`/…), repositories (`tests/repositories/`), or a real subprocess/session-file path. (Web route tests live in the tg-webui repo since the extraction.)
- `smoke` — curated fast **offline** preflight over real critical paths (`tests/test_smoke_preflight.py` + `@pytest.mark.smoke` spots); orthogonal to level (a smoke test is usually also `integration`). Live API smoke (`real_provider_smoke`/`codex_*`) also carries `smoke` but stays opt-in (skipped without its gate). CI runs `pytest -m smoke` first as a sub-second sanity gate.
- `e2e` — long/full real-surface flows: the tg-webui repo's `tests/e2e/` (Playwright) plus all `real_tg_*` live CLI suites.
- **Classification is per-test, not per-file**: a file may hold both `unit` (mock-only) and `integration` (DB-touching) tests — each gets its level from its own fixtures/body. Detection order (first match wins): e2e path/marker → live-smoke marker → `tests/routes`|`tests/repositories` path → integration fixture → file-DB (`aiosqlite_serial`) signal → per-test AST source scan (`_INTEGRATION_SOURCE_TOKENS`) → else `unit`. Adding a new way to stand up a subsystem inline may need a token added to `_INTEGRATION_SOURCE_TOKENS`.
- Invariant (enforced by `tests/test_test_levels.py`): every collected test carries exactly one level; `unit ∩ integration = ∅`; nothing is left unlevelled.
