---
name: tg-agent
description: Full-spectrum Telegram actions via the tg-agent CLI — channels, collection, search, chats and messages (send, edit, delete, forward, media, participants, admins), content pipelines, analytics. Use when the user asks to do anything in Telegram, manage Telegram channels/chats/content, or mentions tg-agent.
allowed-tools: Bash(tg-agent *)
---

# tg-agent — Telegram actions for coding agents

`tg-agent` is a personal Telegram automation CLI. Once installed and authorized, it lets you
act on the user's Telegram for them: read and send messages, manage channels and chats,
download media, run LLM content pipelines, and inspect analytics. Full command catalog:
[reference.md](reference.md).

## Setup check (run once per session)

```bash
tg-agent --version
```

- If missing: `pip install tg-agent`, then the user must provide Telegram API credentials
  (`TG_API_ID`, `TG_API_HASH` from my.telegram.org) in `.env` at the project root — the CLI
  never takes the project from the working directory (#1959): name the root via
  `--root`/`TG_AGENT_ROOT` (a fresh project: create the directory, put a `config.yaml` there —
  `{}` is enough — export the variable, put `.env` there), or `~/.tg-agent` is used once it
  holds `config.yaml`; without a root every command exits 1 with a one-line cause.
  Set a private `SESSION_ENCRYPTION_KEY` there before adding/importing accounts; retain it
  to decrypt stored sessions. Generate one with `python -c "import secrets; print(secrets.token_urlsafe(32))"`.
  The key is required for account writes; sessions are never stored in plaintext.
  Multi-project machines: the key may live ONCE in the OS secret store instead of per-project
  `.env` copies — `tg-agent key set` (macOS Keychain / Windows Credential Manager / secret-tool;
  `key status` / `key clear` manage it). An explicit env/config key still wins; nothing is
  stored unless the owner runs `key set`.
- Check an account is authorized: `tg-agent account list`. If none, the user authorizes one in
  two steps — the commands prompt for nothing, the phone goes on the command line:
  `tg-agent account add --phone <PHONE>` sends the login code (alias of `account send-code`);
  `tg-agent account add --phone <PHONE> --code <CODE>` verifies it (alias of
  `account verify-code`; `--password` when two-step verification is on). A bare `account add`
  is a usage error (exit 2). Never try to automate the code entry.
- Fresh project shows `No accounts found`? Accounts are per-project by default. Attach the
  project to the machine-wide account gateway once with `tg-agent global enable --account
  <PHONE>` (repeatable; requires explicit grants) — shared accounts become visible without
  re-logging in. Only accounts are shared: the project database stays project-local (#1724,
  global auth never implies a global DB). Legacy plain-path `.tg-agent-global` markers are
  inert; replace one with `enable`, check with `global status`. In such a project a shared
  account has two switches (#2242): this project's own (`account toggle`; the `Project`
  column of `account list`) and the gateway's master switch (`gateway account
  enable|disable --shared`; the `Shared` column) — the account is usable while both are on.
- `.env` is picked up from the project root, which the CLI resolves deterministically and
  never from the current directory (#1959): a deliberate `--config` makes its directory the
  root — it must name an existing file; otherwise `--root`/`TG_AGENT_ROOT` names it; otherwise
  `~/.tg-agent` when configured. Without a root the command fails with a one-line cause
  instead of inventing state.
- Every project needs a `config.yaml`, whichever way the root is named (#2420). A missing
  file, an empty / whitespace-only / comment-only one, an explicit `null`, a scalar or a list,
  malformed YAML, an unreadable file or a value the configuration refuses exit 1 from every
  command of that root — `worker`, `serve` and `settings set` included — with one line on
  stderr and a stable identifier: `Error: [CONFIG_NOT_FOUND]: <abs path>: no config file
  there …`, `Error: [CONFIG_EMPTY]: <abs path>: the file is empty …`, `Error: [CONFIG_INVALID]:
  <abs path>: <reason>`. Nothing is created (no database, no `data/`, no log) and no defaults
  or neighbouring project are tried — an empty result with exit 0 now always means a valid
  project. A project that never had a config file keeps working once it holds one: write
  `{}` to opt into the defaults (environment-driven values included), or a real config.
  `--help` (root and subcommand) and `--version` need no configuration.
- `config.yaml` is read from the same root. A key or section nothing reads is ignored with one
  WARNING on stderr naming the key and the file — the value you meant is not applied (a typo
  such as `colect_interval_minutes`). A value the configuration refuses —
  `scheduler.collect_interval_minutes` below 1 — exits 1 from every command that loads it, the
  worker and `serve` included: `Error: [CONFIG_INVALID]: <file>: invalid configuration —
  scheduler.collect_interval_minutes = -5: …` (#2353). So does a file that cannot be read
  or parsed, that is not a mapping of sections, and a `TG_PROXY` of an unsupported scheme
  in `.env` — one `Error: [CONFIG_INVALID]: …` line naming the file or the variable (#2351);
  a root the process cannot write into fails every command of that root the same way — fix
  the file or the root, do not retry. `stop`, `restart` (its stop half) and
  `daemon status` keep working on such a file: the refusal is logged as a warning and the
  daemon is looked up beside the `database.path` the file still names — the default one
  when the file cannot be read or parsed (#2420 keeps that: they are control commands, not
  work against the project's database). Boolean switches set with `settings set` (`auto_delete_filtered`,
  `auto_delete_on_collect`, `translation_auto_on_collect`, `agent_dev_mode_enabled`, beside
  the pause gate and the scheduler keys) take true/false, yes/no, 1/0, on/off and are stored
  as `1`/`0`; any other spelling exits 1.
- `database.path` in `config.yaml` must name a SQLite file in a directory the process can
  write: an empty value, a directory or an unwritable directory makes every command that
  opens the database (and `worker`/`restart`, before anything is written or stopped) exit 1 with
  `Error: config database.path …` on stderr and create nothing (#2352). `:memory:` lives
  in one process only — the next command starts empty — so never keep data in it.
- If Telegram connections time out (MTProto IPs blocked on this network), set
  `TG_PROXY=socks5://user:pass@host:port` (no-auth `socks5://host:port`, or
  `http://host:port`) in `.env`. Unset/empty = direct connection. Another scheme
  (`ftp://`) is refused — `Error: TG_PROXY: unsupported scheme 'ftp' (expected
  socks5:// or http://)`, exit 1, in every command of the root (#2351).

## How to run commands

```bash
tg-agent <group> <command> [args]
```

Use `tg-agent <group> --help` and `tg-agent <group> <command> --help` liberally — flags are
not repeated here. Many commands support `--format json` for parseable output. Count options
take 1 or more: `--limit 0` / `--limit -1` (and `--days 0`, `--ab-variants 0`, `--max-tokens 0`;
`--offset` starts at 0) is a usage
error — exit 2, nothing on stdout (#2369) — never an empty or a cut answer (the exceptions are
in [reference.md](reference.md)). The bounded count options of #2451 and #2455 — `search`,
`messages sent`, `dialogs sent-list` / `join-status`, `analytics calendar` / `trending-emojis` /
`trending-channels`, `pipeline moderation-list` / `runs` / `queue` / `run` / `generate-stream`,
`dm drafts` / `journal` / `archive list`, `seeding list`, `translate`, `filter analyze`,
`search-query` intervals and length caps, `photo-loader` items and auto-upload intervals,
`image generated` — have a ceiling: a count above 9223372036854775806 (a `--days` window or
`pipeline --since-value` — past the analytics window maximum; a `--interval` — past the
scheduler's tighter ceiling, where `now + timedelta` leaves year 9999) is the same usage error.
A message id a `dialogs` command names (`MESSAGE_ID`, the `MESSAGE_IDS` list of
`forward`/`delete-message`, `--message-id` of `unpin-message`, `--reply-to`, `--comment-to`) is 1 up
to 2147483647: outside it is the same usage error, before any client is taken (#2496) — an
in-range id that names no message is still Telegram's refusal.

Task → group (details in [reference.md](reference.md)):

| Task | Group |
|------|-------|
| Fresh checkout with no collected DB (fixture test mode, #1770) | automatic: when `database.path` is absent the runtime builds `data/test/tg_search_test.db` from committed seeds (sanitized @prog_ai + @vAIbecoding, >=1000 messages) and logs a `test mode is on` warning — every command then runs on the fixture. Rebuild manually with `test-db build`; `TGCF_DISABLE_TEST_DB_FALLBACK=1` opts out |
| AI news digest (structured, schema-first) | [digest.md](digest.md) — window search → schema JSON → format per request → publish on approval |
| Chat seeding: compose dialogues for own chats, then publish on explicit approval | [seeding.md](seeding.md) — real chat speech is the prompt input (`seeding samples`: conversation windows + sender voices; composing method in [seeding-voice.md](seeding-voice.md)), stats bound the timing; drafts (`samples → stats → scenario → validate → add`), then `seeding approve` + `seeding schedule` per run — each publish run needs the owner's explicit consent |
| Per-channel posting style specs (local-only, never committed) | `style init|list|show --channel <id>` — voice specs live in `~/.tg-agent/designs/`; bootstrap a missing one, read it before rendering for a channel |
| Publish an article as a telegra.ph page (long-form behind a TG post) | `telegraph login --short-name N` once (stores the account token in settings), then `telegraph create --title "..." --file article.md [--format json]` — prints the page URL to pair with `dialogs send` |
| Channel discovery by keywords (premium search) | [discovery.md](discovery.md) — keyword sweep → candidates short-list → toggle on explicit approval |
| Read message history | `messages read <id> [--query TEXT --date-from D --date-to D --topic-id ID --limit N --format json]`; incremental: `messages read <id> --live --after-id N --format json` → `{"messages": […], "newest_id": N, "has_more": bool}` — loop with `--after-id <newest_id>`; the envelope names the chat it read (`dialog_id` is the marked id, #2360); `id` is the Telegram message id in every mode (#2320) — the store JSON/CSV add `row_id` (the store key), as do `search --format json|csv` and `export json|csv`; the store output also carries `media_type` (#2361: `photo`, `video`, `document` …, `null` for a text post — text mode marks it `[media: photo]`), as do `search --format json|csv` and `export json|csv`; the live JSON's records carry `media_type` in that vocabulary and `grouped_id` (the album a message belongs to, `null` for a single post) as their last two fields (#2343); a DB page that `--limit` cut is one `Warning: truncated at --limit N` line on stderr in json/csv (stdout unchanged, exit 0 — `export json|csv|rss` and `search --format csv` print the same line; a full `dialogs read` page in json/csv gets a `Warning: --limit N reached` line) |
| Check whether a sent message was deleted (bot cleaners) | `messages wait --message-id N [--phone P] [--chat ID] [--timeout S]` — local store, no Telegram calls; exit 0 = deleted, 1 = alive |
| Wait for a peer's reply (event-driven, no polling loop) | `messages wait --chat ID|@USER|PHONE|any [--settle-ms 6000] [--timeout 60] [--json]` — one blocking call; rapid messages arrive as ONE settled burst (`message_count`, `texts`); exit 0 = burst JSON, 1 = `{"event": false, "reason": …}` (timeout, or a refusal: a chat the account cannot resolve) |
| Client reports: everything we sent (what/when/account/feature + deletion status) | `messages sent [--phone P] [--chat ID] [--source SRC] [--date-from D --date-to D] [--format csv]` — local store, no Telegram calls |
| Client reports with links: every send with its t.me link (channel post, forum topic, comment) | `dialogs sent-list [--chat ID|@user] [--phone P] [--source SRC] [--date-from D --date-to D] [--limit N] [--format table|json]` — local store, no Telegram calls; a forum reply gets its topic once the chat is collected; JSON items carry `text_truncated` beside the 100-character `text` |
| Join a chat — at most 2 joins per account in 24 h, then an anti-bot watch of up to 50 s | `dialogs join <target> [--phone P] [--force] [--watch S] [--no-auto-press]` — a third join is refused before any Telegram request (exit 1; stderr names the two joins), `--force` is the only bypass and only on the user's explicit word; `Join request sent …` (exit 0) means the chat admits by request and it is not a join yet. The watch ends at the chat's first challenge or after `--watch` seconds (default 50; `0` skips the check). A challenge's check button — an inline callback button that reads like one — is pressed from the account 2–5 s after the challenge (`Auto-pressed '…' on the challenge's button.` comes before the verdict) unless `--no-auto-press`; tell the user it was pressed. The **last line is the verdict**: `clean …; member`, `challenge from @bot after N s — needs a human check` or `restricted …`, or `kicked …` (exit 1). **Exit 1 with a verdict on stdout** means the join happened but is not complete: the challenge's button was not pressed (stderr says why — no matching button names the offered ones; `dialogs press <chat> <message-id> [--text T]` presses by hand), the account is already out, or a part of the join's record was not kept — a journal row that was not written is not counted by the limit and is not in `join-status`, so never send a second join to recover the record; a dialog cache that was not cleared needs `dialogs refresh`; a pressed button whose `pressed` row was not written is still pressed — do not press it again for the record |
| Join journal: the latest event of each account x chat pair | `dialogs join-status [--phone P] [--limit N] [--format table|json]` — local store, no Telegram calls; `--refresh` re-checks each joined chat and each waiting join request on Telegram (one request per chat) and journals what changed; a pair in `pressed` (the challenge's button was pressed — by the join or by `dialogs press`) closes `clean` once the account is a member; a request sent through an invite link is followed through the link itself (#2165) — `joined` only when the account's standing confirms the chat the link names |
| Search collected history | `search "query" ["query2" ...] [--limit N --mode local|semantic|hybrid|telegram|my_chats|channel] [--channel-id ID]` — 2+ queries = batch JSON; `--date-from D --date-to D` window works on DB modes and `telegram` (client-side filter there — see [reference.md](reference.md) #1750 note); `--channel-id` scopes the DB modes to one stored channel and names the channel of `--mode channel` (#2374); a refused request (a date window on `my_chats`/`channel`, `--channel-id` on `telegram`/`my_chats` or with `--purge-cache`/`--index-now`, no connected account, no query, no embeddings provider for `semantic`/`hybrid`/`--index-now`) exits 1 with the reason on stderr — an empty result is exit 0 with `total: 0`; in json/csv a hit's `id` is the Telegram message id and `row_id` the store key (#2320), and `media_type` is the last field (#2361); `id` is unique within one channel only — key a hit across channels by `channel_id` with `id`, or by `row_id` |
| Client mention report: keyword mentions with t.me links, per-chat counts, ready to send | `mentions report "keyword" [--channel ID|@user] [--date-from D --date-to D] [--exclude-deleted] [--context N] [--format text|json|md]` (#2151) — local store only, no Telegram calls; every mention carries its link (`t.me/<user>/<topic>/<msg>`, General topic linked plain; a chat without a username has no link — its ids are printed); deletions the sessions observed are marked (`deleted_at`, journal keeps 7 days), `--exclude-deleted` drops them; `--format md` is the client document (заголовок, период, сводка по чатам, список со ссылками), `--format json` the machine envelope (`total`/`has_more` — a page cut at `--limit` warns on stderr); matching is case-insensitive substring by default, `--fts` switches to the FTS5 index (raw boolean syntax, refused without the index) |
| Search-discovered channel candidates (premium search cache) | `channel candidates [--json]`, full queue `channel pending-list`; decide per candidate: `channel toggle` (approve) / `channel reject` |
| Explain a view spike: channel traffic sources + which posts gained views in a window | `channel view-sources <id|@user> --date-from DT --date-to DT [--timezone TZ] [--lookback-hours N] [--limit N] [--phone P]` (#2453) — read-only live stats under an admin account: source series (Newsfeed, Search, …) and candidate posts (the tracked channel's posts of `[window - lookback, window)`, newest 50) ranked by observed view gain; a gain no graph vouches for is `insufficient` with a reason — never a zero; JSON on stdout, `conclusion: insufficient_evidence` is a valid answer |
| Channels: list, add, collect, stats, import | `channel`, `filter` |
| Chats: read, send, edit, forward, media, participants, admins — real actions, see Safety | `dialogs` |
| Comment on a channel post (lands in the linked discussion group) | `dialogs send <channel> <text> --comment-to <post_id>` — recipient must be a channel; find the post id first (`messages read <channel> --limit N` or the collected store) |
| Reply to a specific message inside a chat (DM/group/channel) | `dialogs send <chat> <text> --reply-to <message_id>` — in-chat reply reference; find the id via `messages read <chat> --limit N`; not combinable with `--comment-to` |
| Incoming-DM reply drafts: prepare → owner approves → worker sends (queue, no double-send) | `dm drafts` |
| Incoming-DM subsystem state: listener/catch-up liveness, unprocessed journal, effective settings | `dm status` |
| Dormant-DM friendly pings: monitor silent 1:1 chats, auto re-ping on a decaying schedule | `ping` |
| Content factory (LLM pipelines, images) | `pipeline`, `photo-loader` |
| Analytics, notifications, scheduling, accounts, settings | `analytics`, `notification`, `scheduler`, `account`, `settings` |
| Shared account store across projects (attach/detach/status) | `global` |
| Installed plugin tools: activation status, run a tool | `plugin` — `plugin list [--json]`, `plugin run TOOL [flags from schema] [--with-pool]`; output is JSON, details in [reference.md](reference.md) |

## Safety — this is the user's real Telegram

`dialogs *` commands perform **real actions** from the user's account to real chats.
Sending a wrong message or kicking a wrong member is not reversible by you.

- **Read-only** (`dialogs list/read/topics/participants`, `dialogs draft-list`, `dialogs sent-list`, `dialogs join-status` (`--refresh`: one read request per joined chat, journal rows written locally), `channel *`,
  `search`, `messages read`, `messages wait`, `messages sent`, `analytics`): run freely. Exception: `analytics channel-rate` runs
  an LLM judge — provider spend + DB write, calibration tool for `analytics usefulness`
  (content rating «полезное vs вода», deterministic and free); don't batch channel-rate
  without the user asking for it. `analytics authority` is also deterministic and free
  (dry-run by default); its `--apply` writes local auth:A/B/C channel tags — a local
  state change, run it only when the task asks for tier tags (#1748).
- **Visible actions** (`send`, `forward`, `edit-message`, `edit-message-media`,
  `delete-message`, `react`, `press`, `pin-message`, `download-media`, `draft-save`): only when the
  user explicitly asked for this action. Confirm target chat + content before first send in
  a task. `dialogs press CHAT MESSAGE_ID [--text T]` presses an inline callback button from
  the account (an anti-bot's check by default; asks unless `--yes`; exit 1 names the offered
  buttons when none matched). `dialogs join` presses a challenge's check button by itself
  unless `--no-auto-press` (#2297) — say so when asking for the join.
- **Destructive / hard to undo** (`delete`, `kick`, `leave`, `edit-admin`, `edit-permissions`,
  `add-member`, `create-channel`, `create-group`, `channel delete`, `filter purge*`/`hard-delete`): always ask
  an explicit yes/no confirmation naming the exact target before running, even if the user
  described the intent. `dialogs delete` is permanent (DeleteChannel/DeleteChat/DeleteHistory): on
  an owned channel it deletes the channel itself for all members, not just a local entry; on a
  private dialog (`dm`, `bot`) it clears the conversation history for this account, not just the
  list entry; on Saved Messages (`saved`) it clears the whole Saved Messages history. `dialogs
  leave` never leaves a channel/supergroup this account created (#2341): refused whole before the prompt
  when the dialog cache knows it (exit 1, nothing sent), otherwise that channel's line is
  `not left: the account created this channel — …` with no leave request — transfer ownership
  first, or `dialogs delete` when the channel should go. On a private dialog or Saved Messages
  `dialogs leave` sends that same DeleteHistory (#2372): the chat is not merely "left" — its
  history goes for this account, all of Saved Messages for `saved`. The type decides, not the
  verb: read it in the preview before answering, or in `dialogs list` before `--yes` (it skips
  the preview). A chat the user only wants out of the way takes `dialogs archive`, which touches
  no history. Read the table per dialog and by the exit code, not by the word `failed` (#2337):
  `deferred by gate: channel_lifecycle, retry in 91 s`
  is a request the local rate guard held back — nothing was sent, wait out the deadline and run
  the command again; `already not a member` and `not found` are misses and exit 0 (the account is
  not in the chat); `refused: …` / `failed: …` exit 1 with the reason. Every outcome but the verb
  itself is listed on stderr with its reason when the command exits 1.
  `dialogs edit-admin` without `--rights` grants **all** admin rights; for a grant that is
  less than that — a bot that should only publish in a channel — pass the rights:
  `dialogs edit-admin CHAT @bot --rights post_messages --yes` switches every other right off
  and reads back what Telegram recorded (exit 1 when the record differs; `other` in the record
  is Telegram's own beside any right — printed, not counted). `kick`, `edit-permissions` and a
  demote (`edit-admin --no-admin`) read the target's standing first (#2325):
  `<user> is not a member of <chat> — nothing to change.` (exit 0) means nothing was sent and
  nothing needed to be — do not retry it; the creator of the chat is refused with exit 1.
  `dialogs add-member CHAT USER` adds one user or bot to a group or channel and confirms
  unless `--yes`: name the chat and the user exactly, as for `kick`.
- **Invite links** (`dialogs export-invite CHAT`, #2301): exports a **new** link and prints
  `Invite link for CHAT: https://t.me/+…` — existing links are not read. `--title`,
  `--expire-date ISO` (a naive one is UTC), `--usage-limit N`; without them the link never
  expires and admits anyone. Treat the printed link as a credential: prefer
  `--usage-limit 1 --expire-date …` for a one-off, and do not paste it where the user did
  not ask for it.
- **No bulk messaging** (broadcast to many chats) unless the user spelled out the exact
  recipient list and content.
- On `FloodWait` errors: stop and wait the reported seconds (or tell the user); do not retry
  in a loop.
- First run on a clean machine: when a command fails with the `no tg-agent root` cause,
  the fix is `tg-agent init` — it creates the default root (`~/.tg-agent/config.yaml`
  skeleton) and prints the onboarding steps; it refuses to overwrite an existing config
  without `--force` (#2437).
- A tool may return a local floodgate deferral reply («Локальный floodgate откладывает
  "…": повторите через N сек/мин … НЕ повторяйте вызов немедленно (код: FLOODGATE-ERR-…»)
  before any Telegram work happens (#1851): schedule the retry after the stated delay or
  switch accounts; retrying sooner just returns the same deferral. Disable with env
  `TG_AGENT_FLOODGATE=0`. The local guards' spent budget (rate windows incl. the
  hour-long ones, open flood breakers, the outgoing ceiling) survives a daemon restart
  and carries over between CLI runs without a daemon, so restarting is not a way around a
  deferral. Next to a running daemon (or gateway) its guards gate every command.

## Background collection

One-off: `tg-agent channel collect <id>` runs a collection synchronously and
exits. Continuous/scheduled collection needs the long-lived daemon: `tg-agent restart`
stops any previous daemon and starts the worker runtime — no web panel, no WEB_PASS
required, managed via a PID file (`tg-agent stop` halts it). Check scheduler state with
`tg-agent scheduler status`. Check the daemon itself with `tg-agent daemon status`
(read-only: up/down + provenance — do this before any stop/restart; a stop from a
directory that does not own the daemon is refused, and a failed restart says so loudly).
See [reference.md](reference.md) → "Daemon lifecycle".

While the daemon runs it owns every account connection, and live commands run on that
connection through its local relay — `messages read --live`, every `dialogs` action,
`account info`, `search --mode telegram`, `channel add`/`import`/`probe`, `pipeline
run`/`generate`/`publish`, … all work next to the daemon exactly as without it (same
output, synchronous, no second login). Collection (`channel collect`, `collect`) and
`ping run-due` go to the daemon's own queues. After upgrading tg-agent, restart the daemon
once (`tg-agent restart`): an older daemon serves no relay, and live commands fail at once
with exit 1 (`Error: The running tg-agent daemon (PID N) does not serve the CLI relay …`).
Details: [reference.md](reference.md) → "Live commands next to the running daemon" and
"scheduling & background".

## Legacy surfaces — do not use for integration

The web panel, TUI and embedded agent chat (`tg-agent agent chat`) still work,
but their development is paused indefinitely (bug fixes only). For coding agents the CLI
above is the only supported interface. The MCP server (`mcp-server`) and the Codex/ADK
agent backends were removed in #1868.
Interactive `tg-agent agent chat` (no prompt) needs the optional `tg-tui` package
(`pip install tg-tui`); without it the command exits 1 with an install hint.
One-shot `agent chat -p "..."` works without it. Likewise `tg-agent serve` needs the
optional `tg-webui` package (`pip install tg-webui`) and exits 1 with an
install hint without it; the worker daemon (`restart`/`worker`) never needs it.

