"""Typer leaf commands for the CLI (epic #959 — the argparse→Typer migration).

This module declares every CLI command on the Typer ``app`` from the Wave-0
scaffold (``tg_agent/cli/typer_app.py``). Since the Final wave (#1125) removed the
argparse framework, ``app`` is the single source of truth for the CLI surface —
``tg_agent/cli/main.py`` simply runs it.

Design:

* **Type-hints are the schema.** Each command declares its flags / arguments as
  Typer ``Option`` / ``Argument`` parameters (identical names, defaults and
  behaviour to the original argparse parser). No ``add_argument``.
* **One async bridge.** Async command bodies funnel through ``run_async`` (one
  ``asyncio.run`` per process); the shared bodies live in ``commands/*.py`` as
  plain ``async def`` ``*_impl`` functions called from here.
* **Startup side effects are per-command.** Each command calls ``apply_startup``
  as its first line (export ``TG_CONFIG_PATH`` / dotenv / logging / data dirs),
  keeping a ``subcommand --help`` side-effect-free — see ``typer_app`` for why
  those must not live in the ``@app.callback()``.
"""

from __future__ import annotations

import typer

from tg_agent.cli.commands import account as account_cmd
from tg_agent.cli.commands import agent as agent_cmd
from tg_agent.cli.commands import analytics as analytics_cmd
from tg_agent.cli.commands import channel as channel_cmd
from tg_agent.cli.commands import collect as collect_cmd
from tg_agent.cli.commands import debug as debug_cmd
from tg_agent.cli.commands import dialogs as dialogs_cmd
from tg_agent.cli.commands import export as export_cmd
from tg_agent.cli.commands import filter as filter_cmd
from tg_agent.cli.commands import global_store as global_store_cmd
from tg_agent.cli.commands import image as image_cmd
from tg_agent.cli.commands import init as init_cmd
from tg_agent.cli.commands import messages as messages_cmd
from tg_agent.cli.commands import notification as notification_cmd
from tg_agent.cli.commands import photo_loader as photo_loader_cmd
from tg_agent.cli.commands import pipeline as pipeline_cmd
from tg_agent.cli.commands import provider as provider_cmd
from tg_agent.cli.commands import scheduler as scheduler_cmd
from tg_agent.cli.commands import search as search_cmd
from tg_agent.cli.commands import search_query as search_query_cmd
from tg_agent.cli.commands import serve as serve_cmd
from tg_agent.cli.commands import server_control as server_control_cmd
from tg_agent.cli.commands import settings as settings_cmd
from tg_agent.cli.commands import test as test_cmd
from tg_agent.cli.commands import translate as translate_cmd
from tg_agent.cli.commands import worker as worker_cmd
from tg_agent.cli.commands.account import account_app
from tg_agent.cli.commands.agent import agent_app
from tg_agent.cli.commands.analytics import analytics_app
from tg_agent.cli.commands.channel import channel_app
from tg_agent.cli.commands.collect import collect_app
from tg_agent.cli.commands.common import (
    _NEG_ID_POSITIONAL,
    MAX_CLI_LIMIT,
    AnalyticsGenre,
    AnalyticsUseful,
    ExportFormat,
    GenerationBackend,
    OutputFormat,
    PhotoMode,
    PublishMode,
    SearchMode,
    SinceUnit,
    TriBool,
    resolve_date_bounds,
)
from tg_agent.cli.commands.daemon_control import daemon_app
from tg_agent.cli.commands.debug import debug_app
from tg_agent.cli.commands.dialogs import dialogs_app
from tg_agent.cli.commands.dm import dm_app
from tg_agent.cli.commands.export import export_app
from tg_agent.cli.commands.filter import filter_app
from tg_agent.cli.commands.gateway import gateway_app
from tg_agent.cli.commands.global_store import global_app
from tg_agent.cli.commands.image import image_app
from tg_agent.cli.commands.key import key_app
from tg_agent.cli.commands.mentions import mentions_app
from tg_agent.cli.commands.messages import messages_app
from tg_agent.cli.commands.notification import notification_app
from tg_agent.cli.commands.photo_loader import photo_loader_app
from tg_agent.cli.commands.ping import ping_app
from tg_agent.cli.commands.pipeline import pipeline_app
from tg_agent.cli.commands.plugin import plugin_app
from tg_agent.cli.commands.provider import provider_app
from tg_agent.cli.commands.scheduler import scheduler_app
from tg_agent.cli.commands.search_query import search_query_app
from tg_agent.cli.commands.seeding import seeding_app
from tg_agent.cli.commands.settings import settings_app
from tg_agent.cli.commands.style import style_app
from tg_agent.cli.commands.telegraph import telegraph_app
from tg_agent.cli.commands.test import test_app
from tg_agent.cli.commands.test_db import test_db_app
from tg_agent.cli.commands.translate import translate_app
from tg_agent.cli.typer_app import CliState, app, apply_startup, run_async

_COMMAND_MODULE_ALIASES_FOR_TEST_PATCHING = (
    account_cmd,
    agent_cmd,
    analytics_cmd,
    channel_cmd,
    collect_cmd,
    debug_cmd,
    dialogs_cmd,
    export_cmd,
    filter_cmd,
    global_store_cmd,
    image_cmd,
    messages_cmd,
    notification_cmd,
    photo_loader_cmd,
    pipeline_cmd,
    provider_cmd,
    scheduler_cmd,
    search_query_cmd,
    settings_cmd,
    test_cmd,
    translate_cmd,
)

_COMMON_TYPER_NAMES_FOR_COMPAT = (
    _NEG_ID_POSITIONAL,
    AnalyticsGenre,
    AnalyticsUseful,
    ExportFormat,
    GenerationBackend,
    OutputFormat,
    PhotoMode,
    PublishMode,
    SearchMode,
    SinceUnit,
    TriBool,
)



# --------------------------------------------------------------------------- #
# serve / worker
# --------------------------------------------------------------------------- #


@app.command()
def serve(
    ctx: typer.Context,
    web_pass: str | None = typer.Option(None, "--web-pass", help="Web panel password (overrides config)"),
    no_worker: bool = typer.Option(
        False,
        "--no-worker",
        help=(
            "Do not spawn the embedded Telegram worker inside this process. "
            "Use this when you run `python -m tg_agent.main worker` in a separate "
            "process / container (Docker, k8s). Without this flag the serve "
            "command runs both the web app and the worker in one process — "
            "clicking 'Collect' in the UI immediately triggers collection."
        ),
    ),
) -> None:
    """Start web server."""
    # The optional-package check precedes the root resolution: a core-only
    # install must get the tg-webui install hint (exit 1) no matter where it
    # runs and whether a project root exists (#1959; the core-wheel smoke
    # pins this from a bare directory).
    serve_cmd._load_web_surface()
    apply_startup(ctx, rotate_log=True)
    serve_cmd.serve_web(ctx.obj.config, web_pass=web_pass, no_worker=no_worker)


@app.command()
def worker(ctx: typer.Context) -> None:
    """Start the Telegram worker runtime (managed daemon: PID file, no web panel)."""
    apply_startup(ctx, rotate_log=True)
    worker_cmd.serve_worker(ctx.obj.config)


# --------------------------------------------------------------------------- #
# init — first-run onboarding (#2437)
# --------------------------------------------------------------------------- #


@app.command()
def init(
    ctx: typer.Context,
    force: bool = typer.Option(
        False,
        "--force",
        help="Overwrite an existing config.yaml with the skeleton (default: refuse).",
    ),
) -> None:
    """Create the default project root (~/.tg-agent/config.yaml) and print next steps.

    The one command that runs before ``apply_startup``: it exists to create the
    root the #1959 resolver demands. Target: a deliberate ``--config`` (global
    option; the file itself, its parent becomes the root), then ``--root``/
    ``TG_AGENT_ROOT``, then ``~/.tg-agent``.
    """
    state = ctx.ensure_object(CliState)
    # Deliberately no apply_startup here (#2437): init must work exactly where
    # root resolution fails — it creates what the resolver looks for.
    init_cmd.init_impl(
        root=state.root,
        config=state.config if state.config_explicit else None,
        force=force,
    )


# --------------------------------------------------------------------------- #
# stop / restart
# --------------------------------------------------------------------------- #


@app.command()
def stop(
    ctx: typer.Context,
    force: bool = typer.Option(
        False,
        "--force",
        help=(
            "Operator escape hatch (#1714): stop even when provenance "
            "verification refuses (daemon owned by another project or a legacy "
            "PID file without an owner record). The PID must still be a live "
            "managed tg-agent daemon process."
        ),
    ),
) -> None:
    """Stop the managed daemon (worker or legacy serve) started by this app."""
    # A control command (#2420): the way to stop a daemon that already runs
    # must not depend on a readable config file.
    apply_startup(ctx, control=True)
    server_control_cmd.stop_web(ctx.obj.config, force=force)


@app.command()
def restart(ctx: typer.Context) -> None:
    """Restart the managed daemon: stop, then run the worker (no web panel)."""
    # The stop half is a control command; the worker half loads the file
    # strictly on its own (#2420) and refuses a broken one.
    apply_startup(ctx, control=True)
    server_control_cmd.restart_web(ctx.obj.config)


# --------------------------------------------------------------------------- #
# collect (+ collect sample)
# --------------------------------------------------------------------------- #

app.add_typer(collect_app, name="collect")


# --------------------------------------------------------------------------- #
# search
# --------------------------------------------------------------------------- #


@app.command(context_settings=_NEG_ID_POSITIONAL)
def search(
    ctx: typer.Context,
    query: list[str] = typer.Argument(
        None, help="Search query (repeat positionally for batch mode: search \"q1\" \"q2\")"
    ),
    limit: int = typer.Option(20, "--limit", min=1, max=MAX_CLI_LIMIT, help="Max results"),
    mode: SearchMode = typer.Option(
        SearchMode.local,
        "--mode",
        help="Search mode: local, semantic, hybrid, telegram (alias: tg), my_chats, channel",
    ),
    channel_id: int | None = typer.Option(
        None,
        "--channel-id",
        help="Channel ID (bare or -100… marked): scopes local/semantic/hybrid to one stored channel; "
        "required for --mode=channel, where a stored channel's pk names that channel (#2359); "
        "refused with the other modes and with --purge-cache/--index-now (#2374)",
    ),
    min_length: int | None = typer.Option(None, "--min-length", max=MAX_CLI_LIMIT, help="Min message length"),
    max_length: int | None = typer.Option(None, "--max-length", min=1, max=MAX_CLI_LIMIT, help="Max message length"),
    fts: bool = typer.Option(False, "--fts", help="Use FTS5 boolean syntax"),
    all_channels: bool = typer.Option(
        False, "--all", help="Search all channels including filtered ones"
    ),
    date_from: str | None = typer.Option(
        None, "--date-from", help="Start date YYYY-MM-DD (modes: local/semantic/hybrid/telegram)"
    ),
    date_to: str | None = typer.Option(
        None, "--date-to", help="End date YYYY-MM-DD, inclusive (modes: local/semantic/hybrid/telegram)"
    ),
    output_format: OutputFormat = typer.Option(
        OutputFormat.text, "--format", help="Output format (default: text)"
    ),
    index_now: bool = typer.Option(
        False, "--index-now", help="Run semantic embeddings indexing/backfill before exiting"
    ),
    reset_index: bool = typer.Option(
        False, "--reset-index", help="Drop semantic vector index before --index-now"
    ),
    purge_cache: bool = typer.Option(
        False,
        "--purge-cache",
        help="Delete messages cached by a previous live search (telegram/my_chats/channel) for <query> and exit",
    ),
) -> None:
    """Search messages."""
    apply_startup(ctx)
    date_from, date_to = resolve_date_bounds(date_from, date_to)
    # Single query keeps the exact str path/output; 2+ queries = batch mode.
    query_value = query if query and len(query) > 1 else (query[0] if query else "")
    run_async(
        search_cmd.search_impl(
            ctx.obj.config,
            query=query_value,
            limit=limit,
            mode=mode.value,
            channel_id=channel_id,
            min_length=min_length,
            max_length=max_length,
            fts=fts,
            include_filtered=all_channels,
            date_from=date_from,
            date_to=date_to,
            output_format=output_format.value,
            index_now=index_now,
            reset_index=reset_index,
            purge_cache=purge_cache,
        )
    )


# --------------------------------------------------------------------------- #
# messages read
# --------------------------------------------------------------------------- #

app.add_typer(messages_app, name="messages")


# --------------------------------------------------------------------------- #
# debug → logs / memory / timing
# --------------------------------------------------------------------------- #

app.add_typer(debug_app, name="debug")


# --------------------------------------------------------------------------- #
# export → json / csv / rss / telegram
# --------------------------------------------------------------------------- #

app.add_typer(export_app, name="export")


# --------------------------------------------------------------------------- #
# translate → stats / detect / run / message
# --------------------------------------------------------------------------- #

app.add_typer(translate_app, name="translate")


# --------------------------------------------------------------------------- #
# image → generate / models / providers / generated
# --------------------------------------------------------------------------- #

app.add_typer(image_app, name="image")


# --------------------------------------------------------------------------- #
# provider → list / add / delete / probe / refresh / test-all
# --------------------------------------------------------------------------- #

app.add_typer(provider_app, name="provider")


# --------------------------------------------------------------------------- #
# notification → setup / status / delete / test / dry-run / set-account
# --------------------------------------------------------------------------- #

app.add_typer(notification_app, name="notification")


# --------------------------------------------------------------------------- #
# analytics → top / content-types / hourly / summary / daily / pipeline-stats /
#   trending-topics / trending-channels / velocity / peak-hours / calendar /

app.add_typer(analytics_app, name="analytics")


# --------------------------------------------------------------------------- #
# channel → list / add / delete / toggle / collect / stats / refresh-types /
#   refresh-meta / review-list / review-confirm / review-keep / import /

app.add_typer(channel_app, name="channel")


# --------------------------------------------------------------------------- #
# dialogs → list / refresh / resolve / leave / join / topics / cache-clear /
#   cache-status / send / forward / edit-message / delete-message /

app.add_typer(dialogs_app, name="dialogs")


# --------------------------------------------------------------------------- #
# dm → drafts (list / create / approve / reject / send) — этап 2.4 #1429
# --------------------------------------------------------------------------- #

app.add_typer(dm_app, name="dm")


# --------------------------------------------------------------------------- #
# ping → create / list / update / delete / run-due — #1415
# --------------------------------------------------------------------------- #

app.add_typer(ping_app, name="ping")


# --------------------------------------------------------------------------- #
# pipeline → list / show / add / dry-run-count / edit / delete / toggle / run /
#   generate / generate-stream / runs / run-show / variants / select-variant /

app.add_typer(pipeline_app, name="pipeline")


# --------------------------------------------------------------------------- #
# search-query → list / get / add / edit / delete / toggle / run / stats
# --------------------------------------------------------------------------- #

app.add_typer(search_query_app, name="search-query")


# --------------------------------------------------------------------------- #
# filter → analyze / apply / reset / precheck / toggle / purge / purge-messages
#          / hard-delete

app.add_typer(filter_app, name="filter")


# --------------------------------------------------------------------------- #
# settings → get / set / info / server-time / agent / filter-criteria
#            / reactions / semantic

app.add_typer(settings_app, name="settings")


# --------------------------------------------------------------------------- #
# scheduler → start / trigger / status / stop / job-toggle / set-interval
#             / task-cancel / clear-pending / queue-pause / queue-resume
#             / queue-status

app.add_typer(scheduler_app, name="scheduler")


# --------------------------------------------------------------------------- #
# account → list / info / toggle / set-primary / delete / send-code /
#           verify-code / add / flood-status / flood-clear / export-session /

app.add_typer(account_app, name="account")


# --------------------------------------------------------------------------- #
# agent → threads / thread-create / thread-delete / chat / thread-rename /
#         thread-stop / messages / context / test-escaping / test-tools

app.add_typer(agent_app, name="agent")


# --------------------------------------------------------------------------- #
# photo-loader → dialogs / refresh / send / schedule-send / batch-create /
#                publish / batch-list / items / batch-cancel / auto-create / auto-list /

app.add_typer(photo_loader_app, name="photo-loader")


# --------------------------------------------------------------------------- #
# global → enable / disable / status — shared account store (#1683)
# --------------------------------------------------------------------------- #

app.add_typer(global_app, name="global")

app.add_typer(gateway_app, name="gateway")

app.add_typer(daemon_app, name="daemon")


# --------------------------------------------------------------------------- #
# key → set / clear / status — machine-level session key in the OS store (#1699)
# --------------------------------------------------------------------------- #

app.add_typer(key_app, name="key")


# --------------------------------------------------------------------------- #
# style → init / list / show — local-only per-channel style specs (#1687)
# --------------------------------------------------------------------------- #

app.add_typer(style_app, name="style")


# --------------------------------------------------------------------------- #
# seeding → samples / stats / validate / thread-create / add / list / show —
# composer (#1756, samples #1793); approve / schedule / cancel / status —
# publisher (#1757)
# --------------------------------------------------------------------------- #

app.add_typer(seeding_app, name="seeding")


# --------------------------------------------------------------------------- #
# telegraph → create — telegra.ph page creation (#1703)
# --------------------------------------------------------------------------- #

app.add_typer(telegraph_app, name="telegraph")


# --------------------------------------------------------------------------- #
# mentions → report — keyword mentions as a client-ready report (#2151)
# --------------------------------------------------------------------------- #

app.add_typer(mentions_app, name="mentions")


# --------------------------------------------------------------------------- #
# test → all / read / write / telegram / benchmark
# --------------------------------------------------------------------------- #

app.add_typer(test_app, name="test")
app.add_typer(test_db_app, name="test-db")

app.add_typer(plugin_app, name="plugin")
