from __future__ import annotations

CLI_REAL_TG_COMMAND_CASES_BY_CATEGORY: dict[str, set[tuple[str, ...]]] = {
    "safe_ro": {
        ("account", "flood-status"),
        ("account", "info"),
        ("account", "list"),
        ("agent", "messages"),
        ("agent", "threads"),
        ("analytics", "calendar"),
        ("analytics", "channel"),
        ("analytics", "channel-rating"),
        ("analytics", "content-types"),
        ("analytics", "daily"),
        ("analytics", "hourly"),
        ("analytics", "peak-hours"),
        ("analytics", "pipeline-stats"),
        ("analytics", "summary"),
        ("analytics", "top"),
        ("analytics", "trending-channels"),
        ("analytics", "trending-emojis"),
        ("analytics", "trending-topics"),
        ("analytics", "usefulness"),
        ("analytics", "velocity"),
        ("channel", "candidates"),
        ("channel", "list"),
        ("channel", "probe"),
        ("channel", "stats"),
        ("channel", "tag", "get"),
        ("channel", "tag", "list"),
        ("channel", "view-sources"),
        ("collect", "sample"),
        ("debug", "errors"),
        ("debug", "logs"),
        ("debug", "memory"),
        ("debug", "timing"),
        ("dialogs", "broadcast-stats"),
        ("dialogs", "cache-status"),
        ("dialogs", "export-history"),
        ("dialogs", "list"),
        ("dialogs", "read"),
        ("dialogs", "resolve"),
        ("dialogs", "topics"),
        ("export", "csv"),
        ("export", "json"),
        ("export", "rss"),
        ("filter", "analyze"),
        ("filter", "precheck"),
        ("image", "generated"),
        ("image", "providers"),
        ("messages", "read"),
        ("notification", "dry-run"),
        ("notification", "status"),
        ("photo-loader", "dialogs"),
        ("pipeline", "dry-run-count"),
        ("pipeline", "filter", "show"),
        ("pipeline", "graph"),
        ("pipeline", "list"),
        ("pipeline", "moderation-list"),
        ("pipeline", "moderation-view"),
        ("pipeline", "queue"),
        ("pipeline", "run-show"),
        ("pipeline", "runs"),
        ("pipeline", "show"),
        ("pipeline", "templates"),
        ("provider", "list"),
        ("scheduler", "status"),
        ("scheduler", "queue-status"),
        ("search",),
        ("search-query", "get"),
        ("search-query", "list"),
        ("search-query", "stats"),
        ("settings", "get"),
        ("settings", "info"),
        ("settings", "server-time"),
        ("test", "read"),
        ("translate", "stats"),
    },
    "safe_write": {
        ("agent", "chat"),
        ("agent", "threads"),
        ("channel", "add"),
        ("channel", "add-bulk"),
        ("dialogs", "download-media"),
        ("photo-loader", "refresh"),
        ("pipeline", "export"),
    },
    "mutating": {
        ("channel", "refresh-meta"),
        ("scheduler", "start"),
        ("scheduler", "trigger"),
    },
    "mutation_safe": {
        ("dialogs", "archive"),
        ("dialogs", "delete-message"),
        ("dialogs", "edit-message"),
        ("dialogs", "forward"),
        ("dialogs", "mark-read"),
        ("dialogs", "participants"),
        ("dialogs", "pin-message"),
        ("dialogs", "react"),
        ("dialogs", "send"),
        ("dialogs", "unarchive"),
        ("dialogs", "unpin-message"),
        ("notification", "test"),
        ("photo-loader", "run-due"),
        ("photo-loader", "schedule-send"),
        ("photo-loader", "send"),
        ("pipeline", "approve"),
        ("pipeline", "moderation-list"),
        ("pipeline", "publish"),
        ("pipeline", "run"),
        ("search",),
    },
    "process_control": {
        ("restart",),
        ("serve",),
        ("stop",),
        ("worker",),
    },
    "manual": {
        ("dialogs", "create-channel"),
        ("dialogs", "create-group"),
    },
    "dangerous": set(),
    "heavy": {
        ("channel", "collect"),
        ("channel", "refresh-meta", "--all"),
        ("channel", "refresh-types"),
        ("channel", "stats", "--all"),
        ("collect",),
        ("dialogs", "refresh"),
        ("test", "all"),
        ("test", "benchmark"),
        ("test", "telegram"),
    },
}

CLI_REAL_TG_CLEANUP_COMMAND_CASES: set[tuple[str, ...]] = {
    ("agent", "thread-delete"),
    ("agent", "threads"),
    ("dialogs", "archive"),
    ("dialogs", "delete"),
    ("dialogs", "delete-message"),
    ("dialogs", "edit-message"),
    ("dialogs", "leave"),
    ("dialogs", "pin-message"),
    ("dialogs", "react"),
    ("dialogs", "unarchive"),
    ("dialogs", "unpin-message"),
    ("photo-loader", "batch-cancel"),
    ("scheduler", "clear-pending"),
    ("search",),
}

CLI_REAL_TG_MANUAL_OR_EXCLUDED_COMMANDS: dict[tuple[str, ...], str] = {
    ("daemon", "status"): (
        "read-only provenance view of the managed daemon PID files (#1714); "
        "no live Telegram, covered by offline CLI tests"
    ),
    ("init",): (
        "first-run skeleton creation at a local project root — file-only, "
        "no Telegram; covered by offline CLI tests (#2437)"
    ),
    ("account", "attach"): "project grant mutation; two-project gateway acceptance scenario",
    ("account", "detach"): "project grant mutation; two-project gateway acceptance scenario",
    ("global", "migrate"): "legacy database migration; offline snapshots and interrupted-migration acceptance",
    ("gateway", "start"): "machine-wide daemon lifecycle; subprocess gateway acceptance",
    ("gateway", "status"): "machine-wide daemon status; subprocess gateway acceptance",
    ("gateway", "stop"): "machine-wide daemon lifecycle, requires --shared; subprocess gateway acceptance",
    ("gateway", "restart"): "machine-wide daemon lifecycle, requires --shared; subprocess gateway acceptance",
    ("gateway", "reply-owner"): "exclusive project DM ownership; gateway integration acceptance",
    ("gateway", "account", "list"): "shared account metadata; gateway integration acceptance",
    ("gateway", "account", "enable"): "shared account mutation requiring --shared; dedicated test accounts only",
    ("gateway", "account", "disable"): "shared account mutation requiring --shared; dedicated test accounts only",
    ("gateway", "account", "delete"): "shared session removal requiring --shared; dedicated test accounts only",
    ("gateway", "account", "import"): "shared session import requiring --shared; dedicated test accounts only",
    ("gateway", "account", "export-session"): "explicit secret export requiring --shared; offline fixture only",
    ("gateway", "account", "replace-session"): "shared session replacement; dedicated test accounts only",
    ("key", "clear"): (
        "local OS secret-store delete (Keychain/Credential Manager/secret-tool); "
        "no live Telegram, covered by offline CLI tests with a faked backend (#1699)"
    ),
    ("key", "set"): (
        "local OS secret-store write (Keychain/Credential Manager/secret-tool); "
        "no live Telegram, covered by offline CLI tests with a faked backend (#1699)"
    ),
    ("key", "status"): (
        "list-only local OS secret-store read; no live Telegram, "
        "covered by offline CLI tests with a faked backend (#1699)"
    ),
    ("dm", "journal", "list"): "list-only local incoming_dms journal view — DB-only read (#1580)",
    ("dm", "archive", "list"): "list-only local dm_messages archive view — DB-only read (#1580)",
    ("mentions", "report"): (
        "local-store keyword mention report with t.me links; DB-only, no "
        "Telegram, covered by offline CLI tests (#2151)"
    ),
    ("messages", "wait"): (
        "two modes: --message-id = deletion verdict over the local "
        "observed_deletions store (DB-only poll, no Telegram requests, "
        "deletion capture); --chat = incoming-message settled-burst long-poll "
        "(#1871, live — burst/filter/timeout logic covered offline with fake "
        "clients, the wait.messages relay op by relay harness tests)"
    ),
    ("messages", "sent"): (
        "sent-messages registry report over the local store (send rows + "
        "observed_deletions join) — DB-only read, no Telegram requests (#1893)"
    ),
    ("dm", "drafts", "approve"): "local dm_reply_drafts decision — DB-only mutation (#1429)",
    ("dm", "drafts", "create"): "local dm_reply_drafts upsert — DB-only mutation (#1429)",
    ("dm", "drafts", "list"): "list-only local dm_reply_drafts view (#1429)",
    ("dm", "drafts", "reject"): "local dm_reply_drafts decision — DB-only mutation (#1429)",
    ("dm", "drafts", "send"): (
        "enqueues the worker-only dm.send_reply command (DB-only mutation); the "
        "Telegram send itself and the chat-history check that precedes the resend "
        "of an unconfirmed draft are covered by dispatcher tests with a fake client "
        "(#1429, #2377)"
    ),
    ("dm", "status"): (
        "list-only local view of runtime_snapshots + settings (#1581); "
        "no live Telegram, covered by offline CLI tests"
    ),
    ("dialogs", "archive-history"): (
        "bulk history backfill into the local dm_messages archive (#1453); "
        "reads live Telegram for the whole account and requires the worker "
        "stopped — covered by unit/integration tests, not a gated live case"
    ),
    ("dialogs", "sent-list"): (
        "sent-messages registry report with message links over the local store "
        "(send rows + the local channel catalogs) — DB-only read, no Telegram "
        "requests (#2122)"
    ),
    ("dialogs", "join-status"): (
        "join journal report — the latest event of each account x chat pair over "
        "the local store — DB-only read, no Telegram requests (#2154); --refresh "
        "re-checks each joined chat with one channels.getParticipant (covered "
        "offline with a fake transport)"
    ),
    ("export", "telegram"): (
        "offline DB→file export (writes a data/exports tree, needs --channel-id); "
        "no live Telegram, covered by unit/integration tests"
    ),
    ("account", "add"): "manual account onboarding/session import",
    ("account", "delete"): "dangerous live account deletion; intentionally blocked from live testing",
    ("account", "export-session"): (
        "exports a decrypted StringSession (full account access); DB+crypto only, no live "
        "Telegram, covered by unit tests — kept out of live suite as a secret-handling op (#828)"
    ),
    ("account", "flood-clear"): "local flood state mutation",
    ("account", "import"): (
        "imports an account from a ready StringSession (full account access); DB+crypto only, "
        "no live Telegram, covered by unit tests — secret-handling op kept out of live suite (#828)"
    ),
    ("account", "send-code"): "Telegram auth flow",
    ("account", "set-primary"): "local account state mutation",
    ("account", "toggle"): "local account state mutation",
    ("account", "verify-code"): "Telegram auth flow",
    ("agent", "context"): "local agent-thread mutation requiring chosen target",
    ("agent", "test-escaping"): "diagnostic aggregate, not a leaf operator smoke",
    ("agent", "test-tools"): "diagnostic aggregate, not a leaf operator smoke",
    ("agent", "thread-create"): "local agent-thread mutation",
    ("agent", "thread-delete"): "cleanup-only live CLI command; deletes agent thread rows",
    ("agent", "thread-rename"): "local agent-thread mutation",
    ("agent", "thread-stop"): "local agent-stream cancel + last-exchange rollback (DB-only)",
    ("analytics", "authority"): (
        "offline authority rating over collected posts (scoop/noise, #1748); "
        "DB-only read by default, --apply merges auth:* tier tags into local "
        "channel tags; no live Telegram, covered by offline CLI tests"
    ),
    ("analytics", "channel-rate"): (
        "LLM-judge run: provider spend + channel_ratings DB write; no live Telegram. "
        "Covered by unit/integration tests with a fake provider_callable (#994)"
    ),
    ("channel", "delete"): "local channel delete mutation",
    ("channel", "import"): "bulk local channel write",
    ("channel", "list-for-import"): "list-only but depends on mutable dialog cache / live dialogs",
    ("channel", "review-confirm"): "local channel deactivate mutation; DB-only, no Telegram",
    ("channel", "review-keep"): "local channel state mutation; DB-only, no Telegram",
    ("channel", "review-list"): "list-only local quarantine view; DB-only, no Telegram",
    ("channel", "pending-list"): "list-only local approval queue view; DB-only, no Telegram",
    ("channel", "refresh-card"): (
        "refreshes local channel metadata from live Telegram reads (title/username/"
        "about/type/linked/comments); DB-only writes, covered by integration tests "
        "with fake pools (test_cli_channel_refresh_card.py); live run is a separate "
        "owner-approved step (#1764)"
    ),
    ("channel", "reject"): "local approval-queue rejection mutation; DB-only, no Telegram",
    ("channel", "tag", "add"): "local tag write",
    ("channel", "tag", "delete"): "local tag delete mutation",
    ("channel", "tag", "set"): "local channel tag write",
    ("channel", "toggle"): "local channel state mutation",
    ("dialogs", "cache-clear"): "local dialog cache mutation",
    ("dialogs", "transcribe"): (
        "downloads media and spends a third-party STT provider or a Premium RPC; "
        "covered by unit/integration tests with fakes, live provider calls are "
        "real_provider_smoke-gated (#1545)"
    ),
    ("dialogs", "edit-admin"): "Telegram-visible admin mutation",
    ("dialogs", "edit-message-media"): (
        "Telegram-visible post mutation (replaces a sent message's media attachment); "
        "covered by offline unit/integration tests with fakes (test_telegram_actions_service.py, "
        "test_regression_dialogs_cli.py, test_agent_tools_messaging.py)"
    ),
    ("dialogs", "draft-save"): (
        "account-local draft write (nothing is sent to anyone); covered by offline "
        "unit/integration tests with fakes (test_telegram_drafts.py, test_regression_dialogs_cli.py, "
        "test_agent_tools_messaging.py)"
    ),
    ("dialogs", "draft-list"): (
        "read-only account draft listing; covered by offline tests with fakes "
        "(test_telegram_drafts.py, test_regression_dialogs_cli.py)"
    ),
    ("dialogs", "edit-permissions"): "Telegram-visible permissions mutation",
    ("dialogs", "join"): "Telegram-visible join/subscribe action",
    ("dialogs", "press"): "Telegram-visible callback-button press (an anti-bot's check)",
    ("dialogs", "kick"): "Telegram-visible participant mutation",
    ("dialogs", "add-member"): "Telegram-visible membership mutation",
    ("dialogs", "export-invite"): "Telegram-visible invite-link creation",
    ("dialogs", "delete"): "cleanup-only live CLI command; permanently deletes a channel/group created during the test",
    ("dialogs", "leave"): (
        "not run live: since #2341 the creator of a channel is refused and the scratch "
        "cleanups delete instead; covered by offline CLI tests (test_dialogs_cli_and_web_actions.py)"
    ),
    ("dialogs", "queue", "cancel"): "local telegram_commands queue cancel — DB-only mutation",
    ("dialogs", "queue", "clear-pending"): "local telegram_commands queue cancel — DB-only mutation",
    ("dialogs", "queue", "status"): "list-only but depends on mutable telegram_commands queue",
    ("filter", "apply"): "local filter mutation",
    ("filter", "backfill-private"): (
        "local provenance migration/report; covered by migration and CLI unit tests"
    ),
    ("filter", "hard-delete"): "local hard delete mutation",
    ("filter", "flag"): "local filter mutation (sticky operator flag #1499)",
    ("filter", "purge"): "local message deletion",
    ("filter", "purge-messages"): "local message deletion",
    ("filter", "reset"): "local filter mutation",
    ("filter", "suspects"): (
        "local read-only whitelist/blacklist contradiction report; covered by repo and CLI unit tests"
    ),
    ("filter", "toggle"): "local filter mutation",
    ("global", "disable"): (
        "local project→store switch: removes the .tg-agent-global marker; file-only, "
        "no live Telegram, covered by offline CLI tests (#1683)"
    ),
    ("global", "enable"): (
        "local project→store switch: writes the marker and optionally seeds the global "
        "store from local DB rows (ciphertext copy); DB/file-only, no live Telegram, "
        "covered by offline CLI tests (#1683)"
    ),
    ("global", "status"): (
        "list-only local config view (marker + resolved store paths); no live Telegram, "
        "covered by offline CLI tests (#1683)"
    ),
    ("image", "generate"): "provider spend/write operation",
    ("image", "models"): "provider/network enumeration",
    ("notification", "delete"): "BotFather/stateful notification mutation",
    ("notification", "set-account"): "local notification setting mutation",
    ("notification", "setup"): "BotFather/stateful notification mutation",
    ("photo-loader", "auto-create"): "local auto-upload write",
    ("photo-loader", "auto-delete"): "local auto-upload delete mutation",
    ("photo-loader", "auto-list"): "list-only but depends on mutable photo-loader setup",
    ("photo-loader", "auto-toggle"): "local auto-upload mutation",
    ("photo-loader", "auto-update"): "local auto-upload mutation",
    ("photo-loader", "batch-cancel"): "Telegram-visible cleanup helper; used only via cli_run_direct",
    ("photo-loader", "batch-create"): "local photo batch write",
    ("photo-loader", "publish"): "local photo batch publish; HELD to PENDING DB-only flip, no Telegram call",
    ("photo-loader", "batch-list"): "list-only but depends on mutable photo-loader setup",
    ("photo-loader", "items"): "list-only but depends on mutable photo-loader setup",
    ("ping", "create"): "local ping_monitors write; --username path resolves via live client",
    ("ping", "delete"): "local ping monitor delete mutation",
    ("ping", "list"): "list-only local ping monitor view",
    ("ping", "run-due"): (
        "reads live DM history and may send real ping messages; covered by "
        "unit/integration tests with fakes — manual only (#1415)"
    ),
    ("ping", "update"): "local ping monitor mutation",
    ("pipeline", "add"): "local pipeline write",
    ("pipeline", "ai-edit"): "provider spend/write operation",
    ("pipeline", "auto-select"): "provider spend (quality scoring) + local run mutation",
    ("pipeline", "bulk-approve"): "local moderation mutation",
    ("pipeline", "resolve-unconfirmed"): "local moderation mutation",
    ("pipeline", "bulk-reject"): "local moderation mutation",
    ("pipeline", "delete"): "local pipeline delete mutation",
    ("pipeline", "edge", "add"): "local pipeline graph write",
    ("pipeline", "edge", "remove"): "local pipeline graph write",
    ("pipeline", "edit"): "local pipeline write",
    ("pipeline", "filter", "clear"): "local pipeline filter write",
    ("pipeline", "filter", "set"): "local pipeline filter write",
    ("pipeline", "from-template"): "local pipeline write",
    ("pipeline", "generate"): "provider spend/write operation",
    ("pipeline", "generate-stream"): "provider spend/write operation",
    ("pipeline", "import"): "local pipeline write",
    ("pipeline", "node", "add"): "local pipeline graph write",
    ("pipeline", "node", "remove"): "local pipeline graph write",
    ("pipeline", "node", "replace"): "local pipeline graph write",
    ("pipeline", "refinement-steps"): "local pipeline write",
    ("pipeline", "reject"): "local moderation mutation",
    ("pipeline", "select-variant"): "local run mutation (sets selected A/B variant)",
    ("pipeline", "toggle"): "local pipeline state mutation",
    ("pipeline", "variants"): "list-only but depends on a prior provider-spend A/B run",
    ("provider", "add"): "local provider secret/config write",
    ("provider", "delete"): "local provider config delete",
    ("provider", "probe"): "external provider network call",
    ("provider", "refresh"): "external provider network call and local write",
    ("provider", "test-all"): "external provider network calls",
    ("scheduler", "clear-pending"): "unsafe standalone live smoke; deletes all pending channel collection tasks",
    ("scheduler", "job-toggle"): "local scheduler setting mutation",
    ("scheduler", "queue-pause"): "local scheduler setting mutation",
    ("scheduler", "queue-resume"): "local scheduler setting mutation",
    ("scheduler", "set-interval"): "local scheduler setting mutation",
    ("scheduler", "stop"): "local scheduler setting mutation",
    ("scheduler", "task-cancel"): "local task mutation",
    ("search-query", "add"): "local search query write",
    ("search-query", "delete"): "local search query delete",
    ("search-query", "edit"): "local search query write",
    ("search-query", "run"): "live/provider-backed search execution",
    ("search-query", "toggle"): "local search query mutation",
    ("settings", "agent"): "local settings write",
    ("settings", "filter-criteria"): "local settings write",
    ("settings", "reactions"): "local settings write",
    ("settings", "semantic"): "local settings write",
    ("settings", "set"): "local settings write",
    ("style", "init"): (
        "bootstraps a local-only style spec under ~/.tg-agent/designs (file-only, "
        "never committed, #1687); covered by offline CLI tests"
    ),
    ("plugin", "list"): "local installed-package catalogue; no live Telegram (#1710)",
    ("plugin", "run"): "operator-installed tools have arbitrary effects; schema/ACL and digest covered offline (#1710)",
    ("style", "list"): "list-only local style spec view; file-only, no live Telegram (#1687)",
    ("style", "show"): "list-only local style spec view; file-only, no live Telegram (#1687)",
    ("test-db", "build"): (
        "local fixture DB assembly from committed seed files; no Telegram (#1770)"
    ),
    ("telegraph", "create"): (
        "external telegra.ph HTTP POST — no Telegram; covered by offline "
        "unit/integration tests with a fake HTTP session (#1703)"
    ),
    ("telegraph", "login"): (
        "external telegra.ph createAccount + local encrypted settings write; "
        "no Telegram, covered by offline CLI tests with a fake HTTP session (#1703)"
    ),
    ("seeding", "stats"): (
        "list-only chat-statistics profile read from collected messages; "
        "DB-only by default, opt-in --live reads the last messages from Telegram "
        "read-only (nothing saved), covered by offline CLI tests (#1756, #1800)"
    ),
    ("seeding", "samples"): (
        "list-only real-speech samples (conversation windows + sender voices) read from "
        "collected messages; DB-only by default, opt-in --live reads the last messages "
        "from Telegram read-only (nothing saved), covered by offline CLI tests (#1793, #1800)"
    ),
    ("seeding", "validate"): (
        "file-only scenario validation against the learned chat stats; "
        "no Telegram, covered by offline CLI tests (#1756)"
    ),
    ("seeding", "thread-create"): (
        "local seeding_threads draft write; DB-only, no Telegram, "
        "covered by offline CLI tests (#1756)"
    ),
    ("seeding", "add"): (
        "local seeding_messages draft write; DB-only, no Telegram, "
        "covered by offline CLI tests (#1756)"
    ),
    ("seeding", "list"): "list-only local seeding threads view; DB-only, no live Telegram (#1756)",
    ("seeding", "show"): "list-only local seeding thread view; DB-only, no live Telegram (#1756)",
    ("seeding", "approve"): (
        "local seeding status transitions draft→scheduled/approved; DB-only, no Telegram, "
        "covered by offline CLI tests (#1757)"
    ),
    ("seeding", "schedule"): (
        "local safety rails + status transitions + SEED_DUE task row; DB-only, no Telegram, "
        "covered by offline CLI tests (#1757)"
    ),
    ("seeding", "cancel"): (
        "local seeding status transitions to cancelled; DB-only, no Telegram, "
        "covered by offline CLI tests (#1757)"
    ),
    ("seeding", "status"): (
        "list-only local seeding publisher summary; DB-only, no live Telegram (#1757)"
    ),
    ("test", "write"): "diagnostic aggregate with local DB writes",
    ("translate", "detect"): "local message backfill mutation",
    ("translate", "message"): "provider/network translation",
    ("translate", "run"): "provider/network translation and local write",
}
