# CLI Reference

> `tg-agent` (ставится с пакетом) = `python -m tg_agent.main`; ниже команды показаны в `python -m`-форме. Каталог для агентов: `skills/tg-agent/reference.md`.

```
python -m tg_agent.main [--config CONFIG] <command> [subcommand] [options]
```

## worker / restart / stop / daemon status

```bash
python -m tg_agent.main init [--force]   # первый запуск (#2437): скелет config.yaml в ~/.tg-agent (или --root/--config) + следующие шаги
python -m tg_agent.main restart          # stop any previous daemon, then run the worker in this process
python -m tg_agent.main worker           # same worker runtime without the stop-first step (tmux/systemd)
python -m tg_agent.main stop [--force]   # stop the managed daemon (--force: operator provenance escape hatch)
python -m tg_agent.main daemon status    # read-only: up/down, PID, PID file, store, executable
```

`init` — путь первого запуска (#2437): резолвер #1959 отказывается изобретать
state и требует готовый root, а `init` его создаёт. Цель — как в резолвере:
явный `--config` (сам файл; его каталог становится root), затем
`--root`/`TG_AGENT_ROOT`, затем `~/.tg-agent`. Заодно создаётся пустой файл
настроенной базы — fallback тестовой БД #1770 не перехватывает новый проект.
Существующий конфиг не перезаписывается молча: отказ, либо явный `--force`
(с печатной пометкой). Напечатанные шаги переносят выбранный `--root`/`--config`
в каждую следующую команду (включая `SESSION_ENCRYPTION_KEY` — без него
`account add` отказывает до отправки кода). Любая другая команда при
отсутствующем root по-прежнему отвечает exit 1 с причиной и хинтом
«первый запуск? → tg-agent init» — machine-readable форма не менялась.

The worker daemon runs scheduled collection, the queues and dispatchers under a
managed PID file. While it runs it owns every account's Telegram connection and
serves a local relay (127.0.0.1, random port, token in `<db>.relay.json`, 0600):
live commands (`messages read --live`, every `dialogs` action, `account info`,
`search --mode telegram`, `channel add|import|probe`, `pipeline run|generate|publish`, …)
run on the daemon's connection — same output, no second login, nothing queued.
Collection (`collect`, `channel collect`) and `ping run-due` are handed to the
daemon's queues, and an enqueue wakes the worker at once. Without a daemon every
live command connects the account itself. In gateway mode (`global enable`) the shared
gateway is the session owner instead.

After upgrading tg-agent, restart the daemon once (`restart`) — and the shared
gateway (`gateway restart --shared`): an older one serves no relay and live
commands next to it fail at once with that hint. The optional web panel (`serve`,
tg-webui) runs an embedded worker that serves no relay: live commands next to
it are refused at once, and `stop` / `restart` replace it with the worker. The
panel and the `agent` group (embedded chat, TUI, threads) are deprecated optional
surfaces; `mcp-server` was removed in #1868.

## gateway

```bash
python -m tg_agent.main global enable --account PHONE   # attach this project to the shared gateway
python -m tg_agent.main gateway start | status
python -m tg_agent.main gateway account list                       # the shared accounts, master switch only
python -m tg_agent.main gateway account enable --shared PHONE     # the master switch: every attached project
python -m tg_agent.main gateway account disable --shared PHONE
python -m tg_agent.main gateway stop --shared | restart --shared
```

The shared gateway owns the shared accounts' connections and serves the same
kind of relay to every attached project; such a project needs no session key of
its own.

A shared account has two switches (#2242). `gateway account enable|disable
--shared` is the gateway's master switch and reaches every attached project;
`account toggle` run in an attached project flips that project's own switch
alone. The account is usable in a project while both are on — `account list`
shows both (`Project`, `Shared`) beside their conjunction (`Active`). To have an
account on in one project alone, switch it off in the other projects first, then
enable the master switch.

## collect

```bash
python -m tg_agent.main collect [--channel-id ID]
python -m tg_agent.main collect sample CHANNEL_ID [--limit N]
```

## search

```bash
python -m tg_agent.main search "query" ["query2" ...] [--limit N] [--mode MODE] [--channel-id ID] [--date-from YYYY-MM-DD] [--date-to YYYY-MM-DD] [--format text|json|csv]
```

Modes (`--mode`): `local` (default), `semantic`, `hybrid`, `telegram`, `my_chats`, `channel`.

`--channel-id` scopes `local`/`semantic`/`hybrid` to one stored channel — the
answer never carries other channels' posts — and names the channel of
`--mode channel`; the id is taken bare (`1234567890`) or marked
(`-1001234567890`), the same channel either way. The option is never dropped
in silence: with `telegram` or `my_chats`, or with `--purge-cache`/`--index-now`,
the command exits 1 with the reason on stderr before the store is opened
(#2374) — a live search of one channel is `--mode channel --channel-id ID`.

`--date-from`/`--date-to` work on `local`/`semantic`/`hybrid` (SQL window) and
`telegram`; `my_chats`/`channel` reject them. On `telegram` the window is a
**client-side filter** over the premium global search output — the RPC itself
carries no date bounds (schema layer 225), so period coverage is best-effort,
not exhaustive (#1750). A window that ends before it starts (`--date-from`
after `--date-to`) is a usage error, exit 2 with the reason on stderr, on every
command that takes the pair — it is not an empty result (#2321).

`my_chats` searches the default account's own dialogs and stays on that
account: a FloodWait on username lookups does not move it to another account,
and a pause of the account itself comes back as `error` plus `flood_wait`
with exit 1 (#2071). A FloodWait of the `telegram` mode is stored per account
and honoured by every later run until its deadline (#2053). A live search
caches its hits and discovers channel rows only for the hits of channels and
groups — a hit of a private chat files no row for the user id — and a row the
project already tracks keeps its `channel_type`, `is_active` and approval
state through a search (#2362).

A CSV page that `--limit` cut is announced with one `Warning: truncated at
--limit N …` line on stderr (exit 0); the JSON envelope carries `has_more`
instead and prints no such line (#2345).

## messages

```bash
python -m tg_agent.main messages read IDENTIFIER [--limit N] [--live] [--phone PHONE] [--query TEXT] [--date-from YYYY-MM-DD] [--date-to YYYY-MM-DD] [--topic-id ID] [--offset-id ID] [--format text|json|csv]
```

`--format json|csv` of a DB read has no `Total:` header, so a page that
`--limit` cut is announced with one `Warning: truncated at --limit N …` line
on stderr — exit 0, stdout unchanged (#2345).

## channel

```bash
python -m tg_agent.main channel list
python -m tg_agent.main channel add IDENTIFIER
python -m tg_agent.main channel delete IDENTIFIER
python -m tg_agent.main channel toggle IDENTIFIER
python -m tg_agent.main channel collect IDENTIFIER
python -m tg_agent.main channel stats [IDENTIFIER] [--all]
python -m tg_agent.main channel refresh-types
python -m tg_agent.main channel refresh-meta [IDENTIFIER] [--all]
python -m tg_agent.main channel refresh-card [IDENTIFIER] [--all]
python -m tg_agent.main channel import FILE_OR_TEXT
python -m tg_agent.main channel add-bulk --phone PHONE --dialog-ids ID1,ID2,...
python -m tg_agent.main channel tag list
python -m tg_agent.main channel tag add NAME
python -m tg_agent.main channel tag delete NAME
python -m tg_agent.main channel tag set PK TAG1,TAG2
python -m tg_agent.main channel tag get PK
```

## filter

```bash
python -m tg_agent.main filter analyze
python -m tg_agent.main filter apply
python -m tg_agent.main filter reset
python -m tg_agent.main filter precheck
python -m tg_agent.main filter toggle PK
python -m tg_agent.main filter purge [--pks PK1,PK2]
python -m tg_agent.main filter purge-messages --channel-id ID [--yes]
python -m tg_agent.main filter hard-delete [--pks PK1,PK2] [--yes]
```

## search-query

```bash
python -m tg_agent.main search-query list
python -m tg_agent.main search-query get ID
python -m tg_agent.main search-query add "query" [--interval MINUTES] [--regex] [--fts] [--notify]
python -m tg_agent.main search-query edit ID [--query TEXT] [--interval MINUTES]
python -m tg_agent.main search-query delete ID
python -m tg_agent.main search-query toggle ID
python -m tg_agent.main search-query run ID
python -m tg_agent.main search-query stats ID [--days N]
```

## pipeline

```bash
python -m tg_agent.main pipeline list
python -m tg_agent.main pipeline show ID
python -m tg_agent.main pipeline add NAME --prompt-template TEXT --source CHANNEL_ID --target PHONE|DIALOG_ID [--source CHANNEL_ID ...] [--target PHONE|DIALOG_ID ...]
python -m tg_agent.main pipeline edit ID [--name TEXT] [--prompt-template TEXT]
python -m tg_agent.main pipeline delete ID
python -m tg_agent.main pipeline toggle ID
python -m tg_agent.main pipeline run ID [--limit N] [--max-tokens N] [--preview | --publish]
python -m tg_agent.main pipeline generate ID [--model MODEL] [--ab-variants N] [--max-tokens N] [--preview]
python -m tg_agent.main pipeline runs ID [--limit N] [--status pending|running|completed|failed]
python -m tg_agent.main pipeline run-show RUN_ID
python -m tg_agent.main pipeline queue ID [--limit N]
python -m tg_agent.main pipeline moderation-list [--pipeline-id ID] [--limit N] [--publishing]
python -m tg_agent.main pipeline moderation-view RUN_ID
python -m tg_agent.main pipeline publish RUN_ID
python -m tg_agent.main pipeline approve RUN_ID
python -m tg_agent.main pipeline reject RUN_ID
python -m tg_agent.main pipeline bulk-approve RUN_ID [RUN_ID ...]
python -m tg_agent.main pipeline bulk-reject RUN_ID [RUN_ID ...]
python -m tg_agent.main pipeline refinement-steps ID [--set JSON]
python -m tg_agent.main pipeline filter set ID [--message-kind KIND ...] [--service-action ACTION ...] [--media-type TYPE ...] [--sender-kind KIND ...] [--keyword TEXT ...] [--regex PATTERN] [--forwarded true|false] [--has-text true|false]
python -m tg_agent.main pipeline filter show ID
python -m tg_agent.main pipeline filter clear ID
```

`pipeline run --limit N` is how many source messages the run reads as its context (#2445): it replaces the
`limit` of every `fetch_messages` / `retrieve_context` node of the graph and the 8 a chain pipeline
retrieves; without it the pipeline's own limits stand. The count options of the group — `--limit`,
`--ab-variants`, `--max-tokens` — take 1 or more: 0 or a negative value is a usage error (exit 2, nothing
written or run), never a 0 replaced by one variant or by the default budget (#2447).

## image

```bash
python -m tg_agent.main image generate "prompt" [--model provider:model_id]
python -m tg_agent.main image models --provider PROVIDER [--query TEXT]
python -m tg_agent.main image providers
python -m tg_agent.main image generated [--limit N]
```

## account

```bash
python -m tg_agent.main account list             # gateway project: + the Project and Shared switches
python -m tg_agent.main account info [--phone PHONE]
python -m tg_agent.main account toggle ID        # gateway project: this project's own switch (#2242)
python -m tg_agent.main account delete ID
python -m tg_agent.main account add --phone PHONE [--api-id ID] [--api-hash HASH]
python -m tg_agent.main account add --phone PHONE --code CODE [--password PASSWORD]
python -m tg_agent.main account flood-status
python -m tg_agent.main account flood-clear --phone PHONE

# SSO: перенос аккаунта между инстансами (session string = полный доступ!)
python -m tg_agent.main account export-session --help
python -m tg_agent.main account import --help
```

!!! danger "export-session / import раскрывают session string"
    Session string эквивалентна паролю аккаунта, поэтому справочник не приводит
    формы вызова с аргументами: обе команды выше печатают её через `--help`.
    Перенос и правила безопасности (HTTPS, audit, защита от перезаписи)
    — в гайде [Operators → SSO Session Transfer](../operators/sso-session-transfer.md).

## scheduler

```bash
python -m tg_agent.main scheduler start
python -m tg_agent.main scheduler trigger
python -m tg_agent.main scheduler status
python -m tg_agent.main scheduler stop
python -m tg_agent.main scheduler job-toggle JOB_ID
python -m tg_agent.main scheduler set-interval JOB_ID MINUTES
python -m tg_agent.main scheduler task-cancel TASK_ID
python -m tg_agent.main scheduler clear-pending
```

## dialogs

```bash
python -m tg_agent.main dialogs list [--phone PHONE]
python -m tg_agent.main dialogs refresh [--phone PHONE]
python -m tg_agent.main dialogs resolve IDENTIFIER [--phone PHONE]
python -m tg_agent.main dialogs leave DIALOG_ID [DIALOG_ID ...] [--phone PHONE] [--yes]   # a channel/supergroup this account created is refused — a cache match stops the whole list before any request; a live match the cache missed is refused by that item alone; a legacy group never blocks (#2341); each dialog is reported by its outcome — a deferral by the local gate names its deadline, a chat the account is not in exits 0 (#2337)
python -m tg_agent.main dialogs delete DIALOG_ID [DIALOG_ID ...] [--phone PHONE] [--yes]   # permanent: an owned channel itself, a private dialog's history, all of Saved Messages (#2372)
python -m tg_agent.main dialogs topics --channel-id ID [--phone PHONE]
python -m tg_agent.main dialogs export-history CHAT_IDS --output FILE [--limit N] [--offset-date ISO] [--topic-id ID] [--no-resume] [--phone PHONE]   # live chat history to a JSON file that doubles as resume state — a chat is skipped only when the file holds it read with a --limit/--offset-date covering the run (#2346), --no-resume keeps the other chats; --topic-id takes one forum topic of each chat (#2284)
python -m tg_agent.main dialogs cache-status
python -m tg_agent.main dialogs cache-clear [--phone PHONE]
python -m tg_agent.main dialogs send RECIPIENT TEXT [--phone PHONE] [--yes]
python -m tg_agent.main dialogs react CHAT_ID MESSAGE_ID EMOJI [--phone PHONE]
python -m tg_agent.main dialogs forward FROM_CHAT TO_CHAT MESSAGE_ID [MESSAGE_ID ...] [--phone PHONE] [--yes]
python -m tg_agent.main dialogs edit-message CHAT_ID MESSAGE_ID TEXT [--phone PHONE] [--yes]
python -m tg_agent.main dialogs delete-message CHAT_ID MESSAGE_ID [MESSAGE_ID ...] [--phone PHONE] [--yes]
python -m tg_agent.main dialogs pin-message CHAT_ID MESSAGE_ID [--phone PHONE] [--notify] [--yes]
python -m tg_agent.main dialogs unpin-message CHAT_ID [--message-id ID] [--phone PHONE] [--yes]
python -m tg_agent.main dialogs download-media CHAT_ID MESSAGE_ID [--phone PHONE] [--output-dir DIR]
python -m tg_agent.main dialogs participants CHAT_ID [--phone PHONE] [--limit N] [--search QUERY]
python -m tg_agent.main dialogs edit-admin CHAT_ID USER_ID [--phone PHONE] [--title TITLE] [--is-admin|--no-admin] [--rights RIGHT[,RIGHT ...]] [--yes]
python -m tg_agent.main dialogs edit-permissions CHAT_ID USER_ID [--phone PHONE] [--until-date ISO_DATE] [--send-messages BOOL] [--send-media BOOL] [--yes]
python -m tg_agent.main dialogs kick CHAT_ID USER_ID [--phone PHONE] [--yes]
python -m tg_agent.main dialogs add-member CHAT USER [--phone PHONE] [--yes]
python -m tg_agent.main dialogs export-invite CHAT [--phone PHONE] [--title TITLE] [--expire-date ISO_DATETIME] [--usage-limit N]
python -m tg_agent.main dialogs broadcast-stats CHAT_ID [--phone PHONE]
python -m tg_agent.main dialogs archive CHAT_ID [--phone PHONE]
python -m tg_agent.main dialogs unarchive CHAT_ID [--phone PHONE]
python -m tg_agent.main dialogs mark-read CHAT_ID [--phone PHONE] [--max-id ID]
python -m tg_agent.main dialogs create-channel --title TITLE [--about TEXT] [--username USERNAME] [--phone PHONE]
```

`dialogs` is the documented CLI command for Telegram dialogs management.

Every `dialogs` action that names a message takes its id in `1…2147483647`: the `MESSAGE_ID`
of `react`, `edit-message`, `edit-message-media`, `pin-message`, `press`, `download-media` and
`transcribe`, the `MESSAGE_ID …` list of `forward` and `delete-message` (every id), the
`--message-id` of `unpin-message`, the `--reply-to`/`--comment-to` of `send` and the
`--reply-to` of `draft-save`. An id outside it is a usage error, exit 2, before any client is
taken — the argument (`MESSAGE_ID`, `MESSAGE_IDS` or the option), the range and the id are
named: Telegram carries a message id as a 32-bit integer, and `pin-message CHAT 0` would unpin
every message of the chat (#2496). An in-range id that names no message is still Telegram's
refusal.

`dialogs edit-admin` promotes with every admin right by default. `--rights` grants an
explicit set instead (`change_info, post_messages, edit_messages, delete_messages, ban_users,
invite_users, pin_messages, add_admins, manage_call, anonymous`): every right not named is
switched off, the grant runs in a broadcast channel this account created alone, and the
rights Telegram recorded are read back and printed — the ten, and the flags beyond them that
are on. `other` is Telegram's own: it sets that flag beside any right it grants, so a post-only
bot's record reads `other, post_messages` and is a success. A record that differs from the
request, or cannot be read, exits 1 and names both sets (#2282).

`dialogs leave` and `dialogs delete` act by the dialog's cached type, not by the verb: a
channel/supergroup this account created is refused by `leave` (above) and deleted itself for
all members by `delete`; a private dialog (`dm`, `bot`) and Saved Messages (`saved`) get the
same request from both — the conversation history is cleared for this account, and for
`saved` that is all of Saved Messages (#2372). The preview before the prompt names each id's
type; `--yes` skips it, so read the types in `dialogs list` first.

`dialogs add-member` adds one user or bot to a basic group, a supergroup or a channel
(`messages.addChatUser` / `channels.inviteToChannel`); the account needs the right to add
members there, and the command asks for confirmation unless `--yes`. A chat that is none of
them, or a member that is not a user, is refused with nothing sent. A member is named by a
positive id or a username — a negative id names a chat. A basic group is accepted by its id even
when the dialog cache holds no row for it. The command exits 1 when Telegram lists the member
among the invitees it could not add: its privacy settings may forbid adding it, and an invite
link reaches it. Neither command takes a lookup's answer on trust: Telegram's id ranges overlap
and the account's dialog cache is read by the bare id, so a channel's marked `-100…` can answer
a basic group cached under the same bare id, and a numeric id a username that moved to another
account — an answer that is not what the id names is refused with nothing sent. `dialogs export-invite`
exports a **new** invite link of a group or channel (`messages.exportChatInvite`) and prints
`Invite link for CHAT: https://t.me/+…`: `--title` names the link, `--expire-date` (an ISO
datetime; a naive one is UTC) is when it stops working, `--usage-limit` is how many accounts can
join through it — without them the link never expires and admits anyone. Every run exports a
new link; the links a chat already has are not read. A limit Telethon could not take is a usage
error, exit 2: a usage limit that is not an integer in `1…2147483647`, or an end that is not an
ISO datetime, is in the past or past 2038. A queued `dialogs.export_invite` command is checked
the same way, and is not run again after an interruption that left its request out — a second
run would be a second link.
Both commands need a telethon-cli that lists `chats add-member` / `chats export-invite`; an
older package is refused with nothing sent (#2301).

`dialogs kick`, `dialogs edit-permissions` and a demotion (`dialogs edit-admin --no-admin`) read
the target's standing in the chat before any request leaves, as `delete-message` reads its ids
before it deletes (#2195): a user who is not in the chat answers
`<user> is not a member of <chat> — nothing to change.` (exit 0, nothing sent — Telegram would
take the request and change nothing), a demotion of a member who is no admin
`… — nothing to demote.`, and the creator of the chat is refused with exit 1
(`<user> is the creator of <chat> — a creator cannot be kicked. Nothing was sent.`). A promotion
(`--is-admin`) is not read first; a basic group is sent as before (#2325).

## notification

```bash
python -m tg_agent.main notification setup
python -m tg_agent.main notification status
python -m tg_agent.main notification delete
python -m tg_agent.main notification test [--message TEXT]
python -m tg_agent.main notification dry-run
python -m tg_agent.main notification set-account --phone PHONE
```

`notification setup` / `delete` run their BotFather conversation on the session
owner (the worker daemon or the shared gateway, when one runs) — the only
process that receives BotFather's replies.

`notification delete` exits 0 both when BotFather deletes the bot and when
Telegram no longer has it (then only the stale local record is removed, and the
output says so). A failed `setup` / `status` / `delete` / `test` prints one line
on stderr and exits 1.

## photo-loader

```bash
python -m tg_agent.main photo-loader dialogs --phone PHONE
python -m tg_agent.main photo-loader refresh --phone PHONE
python -m tg_agent.main photo-loader send --phone PHONE --target DIALOG_ID --files FILE [FILE ...] [--mode album|separate] [--caption TEXT]
python -m tg_agent.main photo-loader schedule-send --phone PHONE --target DIALOG_ID --files FILE [FILE ...] --at ISO_DATETIME [--mode album|separate] [--caption TEXT]
python -m tg_agent.main photo-loader batch-create --phone PHONE --target DIALOG_ID --manifest FILE [--caption TEXT]
python -m tg_agent.main photo-loader publish BATCH_ID
python -m tg_agent.main photo-loader batch-list
python -m tg_agent.main photo-loader items [--batch-id ID] [--limit N]
python -m tg_agent.main photo-loader batch-cancel ID
python -m tg_agent.main photo-loader auto-create --phone PHONE --target DIALOG_ID --folder PATH --interval MINUTES [--mode album|separate] [--caption TEXT]
python -m tg_agent.main photo-loader auto-list
python -m tg_agent.main photo-loader auto-update ID [--folder PATH] [--interval MINUTES] [--mode album|separate] [--caption TEXT] [--active|--paused]
python -m tg_agent.main photo-loader auto-toggle ID
python -m tg_agent.main photo-loader auto-delete ID
python -m tg_agent.main photo-loader run-due
```

## analytics

```bash
python -m tg_agent.main analytics top [--limit N] [--date-from YYYY-MM-DD] [--date-to YYYY-MM-DD]
python -m tg_agent.main analytics content-types [--date-from YYYY-MM-DD] [--date-to YYYY-MM-DD]
python -m tg_agent.main analytics hourly [--date-from YYYY-MM-DD] [--date-to YYYY-MM-DD]
python -m tg_agent.main analytics summary
python -m tg_agent.main analytics daily [--days N] [--pipeline-id ID]
python -m tg_agent.main analytics pipeline-stats [--pipeline-id ID]
python -m tg_agent.main analytics trending-topics [--days N] [--limit N]
python -m tg_agent.main analytics trending-channels [--days N] [--limit N]
python -m tg_agent.main analytics velocity [--days N]
python -m tg_agent.main analytics peak-hours
python -m tg_agent.main analytics calendar [--limit N] [--pipeline-id ID]
python -m tg_agent.main analytics trending-emojis [--days N] [--limit N]
```

The calendar and trending-emojis count options are bounded — `--limit` up to 9223372036854775806
and `trending-emojis --days` up to the analytics window maximum; a value past its bound is a
usage error, exit 2, before the report runs (#2451). The rest of the CLI carries bounds where a
huge value overflows a store binding or the date arithmetic (#2455): the `--limit`/`--offset`
page options of `dm drafts|journal|archive list`, `seeding list`, `pipeline runs|queue`,
`pipeline run|generate-stream`, `translate run|detect --batch-size`, `filter analyze
--sample-size`, `--ab-variants` of `pipeline add|edit|generate`,
`search --min-length|--max-length`, `search-query add|edit --max-length`; the `--interval` of
`pipeline add|edit`, `search-query add|edit` and `photo-loader auto-create|auto-update` is
bounded where its consumer (`now + timedelta(minutes=N)`: the scheduler trigger, the
photo-due check) overflows past year 9999; every `--days` window
that feeds the date arithmetic (`seeding stats|samples|validate|add|schedule`, `ping
create|update`) and `pipeline add|dry-run-count --since-value` rides the analytics window
maximum. Options whose huge value overflows nothing (`analytics top|usefulness|authority
--limit` and the SQL-date-modifier `--days`) stay unbounded; `export json|csv|rss --limit`
clamps to 10000 and says so.

## provider

```bash
python -m tg_agent.main provider list
python -m tg_agent.main provider add NAME --api-key KEY [--base-url URL]
python -m tg_agent.main provider delete NAME
python -m tg_agent.main provider probe NAME
python -m tg_agent.main provider refresh [NAME]
python -m tg_agent.main provider test-all
```

## export

```bash
python -m tg_agent.main export json [--channel-id ID] [--limit N] [--output FILE]
python -m tg_agent.main export csv [--channel-id ID] [--limit N] [--output FILE]
python -m tg_agent.main export rss [--channel-id ID] [--limit N] [--output FILE]
```

A page that `--limit` cut is announced with one `Warning: truncated at
--limit N …` line on stderr — exit 0, stdout and the file hold the cut page
(#2345). `--limit` above 10000 is clamped to 10000 and says so on stderr.

## translate

```bash
python -m tg_agent.main translate stats
python -m tg_agent.main translate detect [--batch-size N]
python -m tg_agent.main translate run [--target LANG] [--source-filter LANGS] [--limit N]
python -m tg_agent.main translate message MESSAGE_ID [--target LANG]
```

## settings

```bash
python -m tg_agent.main settings get [--key KEY]
python -m tg_agent.main settings set KEY VALUE
python -m tg_agent.main settings info
python -m tg_agent.main settings agent [--backend auto|claude|deepagents] [--prompt-template TEMPLATE]
python -m tg_agent.main settings filter-criteria [--min-uniqueness N] [--min-sub-ratio N] [--max-cross-dupe N] [--min-cyrillic N]
python -m tg_agent.main settings reactions [--min-interval SECONDS]
python -m tg_agent.main settings semantic [--provider PROVIDER] [--model MODEL] [--api-key KEY]
```

`settings agent` configures the content-pipeline agent (pipelines with
`--generation-backend deep_agents`): the backend override applies only with
developer mode on (`settings set agent_dev_mode_enabled 1`); the old spelling
`claude-agent-sdk` is accepted as `claude`.

`settings set` stores a key the runtime reads as `== "1"` in that spelling alone:
`collection_queue_paused`, `scheduler_autostart`, `scheduler_job_disabled:<job>`,
`auto_delete_filtered`, `auto_delete_on_collect`, `translation_auto_on_collect` and
`agent_dev_mode_enabled` take true/false, yes/no, 1/0 and on/off and become `1`/`0`; any
other spelling exits 1 with the reason on stderr and nothing is stored (#2050, #2353). The
interval keys `collect_interval_minutes` and `warm_dialogs_interval_minutes` take a whole
number of minutes within 1–1440 the same way (#2051).

A key or section of `config.yaml` that nothing reads is ignored with one WARNING on stderr
naming the key and the file; a value the configuration refuses —
`scheduler.collect_interval_minutes` below 1 — exits 1 from every command that loads it,
`worker` and `serve` included, with `Error: <file>: invalid configuration — <key> = <value>: …`
(#2353). `stop`, `restart` (its stop half) and `daemon status` need the root's paths alone:
on such a file they log the refusal as a warning and keep working, looking the daemon up beside
the `database.path` the file still names.

A `config.yaml` that cannot be read or parsed, that holds no mapping of sections, and a
`TG_PROXY` of an unsupported scheme are refused the same way — `Error: Cannot read config
file <file>: …`, `Error: Invalid YAML in config file <file>: … (line, column)`, `Error:
<file>: invalid configuration — the file holds one list value, …`, `Error: TG_PROXY:
unsupported scheme …` — exit 1 (#2351). `stop`, `restart` (its stop half) and `daemon status`
keep working on such a file too: when it names no database path the daemon is looked up at
the default store.

## debug

```bash
python -m tg_agent.main debug logs [--limit N]
python -m tg_agent.main debug memory
python -m tg_agent.main debug timing
```

## test

```bash
python -m tg_agent.main test all
python -m tg_agent.main test read
python -m tg_agent.main test write
python -m tg_agent.main test telegram
python -m tg_agent.main test benchmark
```
