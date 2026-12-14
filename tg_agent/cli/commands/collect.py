from __future__ import annotations

import argparse
import asyncio
from collections.abc import Callable

import typer

from tg_agent.cli import runtime, worker_handoff
from tg_agent.cli.commands.channel import _handoff_collect_to_worker, report_pending_approval, stamp_terminal_verdict
from tg_agent.cli.commands.common import (
    _NEG_ID_POSITIONAL,
    CollectStoppedError,
    apply_startup,
    cli_error,
    interrupted_collect_advice,
    positive_count,
    run_async,
    stop_on_termination,
    stopped_collect_error,
)
from tg_agent.database.bundles import ChannelBundle
from tg_agent.parsers import bare_channel_id
from tg_agent.services.collection_service import CollectionService
from tg_agent.services.join_watch import follow_join_request
from tg_agent.services.task_enqueuer import TaskEnqueuer
from tg_agent.telegram.block_state import blocked_accounts_suffix
from tg_agent.telegram.collector import (
    AllCollectionClientsFloodedError,
    CollectionPersistenceError,
    CollectionStreamIdleError,
    Collector,
    UsernameResolveFloodWaitDeferredError,
    UsernameResolveRateLimitedError,
)
from tg_agent.telegram.collector_mixins.collection import SampleChannelError
from tg_agent.telegram.collector_types import ChannelCollectionTerminalError
from tg_agent.utils.errors import error_text


def print_resolve_backoff_warning(pool) -> None:
    """Print active per-account resolve_username backoffs, if any (#790)."""
    get_remaining: Callable[[str], int] | None = getattr(pool, "get_resolve_username_backoff_remaining_sec", None)
    if not callable(get_remaining):
        return
    active: dict[str, int] = {}
    for phone in getattr(pool, "clients", {}) or {}:
        try:
            remaining = int(get_remaining(phone))
        except TypeError:
            return
        except ValueError:
            continue
        if remaining > 0:
            active[str(phone)] = remaining
    if not active:
        return
    parts = ", ".join(f"{phone} ({sec}s left)" for phone, sec in sorted(active.items()))
    print(
        f"Warning: resolve_username Flood Wait active on: {parts}. "
        "Username channels are rotated to free accounts; if every account is "
        "blocked they are deferred."
    )


async def collect_impl(
    config_path: str, *, channel_id: int | None = None, full: bool = False
) -> None:
    """Run one-shot collection: a single ``--channel-id`` or enqueue all channels.

    Shared async body for both CLI entry points — the argparse ``run`` wrapper
    below and the Typer ``collect`` command (``tg_agent/cli/typer_commands.py``).
    Driven through the single async-bridge ``run_async`` by its callers, so
    there is no local ``asyncio.run`` in the migrated path.

    With a live daemon both modes hand work to the worker's collection queue
    (same DB-only PENDING-row path as ``channel collect``): collection is the
    daemon's job, sequenced by its queue (#1569). The enqueue-all hand-off needs
    no pool at all. Without a daemon this process collects itself.
    """
    config, db = await runtime.init_db(config_path)
    # The store keeps the bare id; ``--channel-id`` takes either spelling (#2358).
    if channel_id:
        channel_id = bare_channel_id(channel_id)
    if worker_handoff.serve_is_running(config):
        # Live daemon owns the sessions — queue DB-only, never open a second
        # pool (#1569). Same refusals as the direct path below.
        try:
            if channel_id:
                channels = await db.get_channels()
                channel = next((ch for ch in channels if ch.channel_id == channel_id), None)
                if channel is None:
                    # A pending-approval row is the refusal itself (#1701): it exits 1 there.
                    await report_pending_approval(db, str(channel_id))
                    cli_error(f"Channel {channel_id} not found in DB")
                if channel.is_filtered:
                    cli_error(f"Channel {channel_id} is filtered and excluded from collection")
                else:
                    await _handoff_collect_to_worker(
                        db, identifier=str(channel_id), full=full, wait=False
                    )
            else:
                collection_service = CollectionService(
                    ChannelBundle.from_database(db), None, collection_queue=None
                )
                result = await TaskEnqueuer(db, collection_service).enqueue_all_channels()
                print(
                    f"Enqueued {result.queued_count} channels "
                    f"(skipped {result.skipped_existing_count}, "
                    f"total {result.total_candidates}). "
                    "The running worker executes them."
                )
        finally:
            await db.close()
        return
    _, pool = await runtime.init_pool(config, db)
    try:
        if not pool.clients:
            cli_error(runtime.NO_ACCOUNTS_HINT)

        collector = Collector(pool, db, config.scheduler)

        if channel_id:
            channels = await db.get_channels()
            channel = next((ch for ch in channels if ch.channel_id == channel_id), None)
            if not channel:
                # A pending-approval row is the refusal itself (#1701): it exits 1 there.
                await report_pending_approval(db, str(channel_id))
                cli_error(f"Channel {channel_id} not found in DB")
            if channel.is_filtered:
                cli_error(f"Channel {channel_id} is filtered and excluded from collection")
            # The live queue gates a chat whose join request still waits for an admin
            # before every pass (#2154); a one-shot collect without a daemon runs the
            # same gate itself (#2187).
            try:
                verdict = await follow_join_request(pool, db.repos.join_log, channel_id=channel.channel_id)
            except Exception as exc:
                cli_error(f"Не удалось проверить заявку на вступление: {error_text(exc)}")
            if verdict == "waiting":
                cli_error(
                    "Заявка на вступление в этот чат ждёт одобрения администратора — сбор отложен. "
                    "Повторите после одобрения; статус заявки — `dialogs join-status --refresh`."
                )
            try:
                with stop_on_termination() as stop:
                    count = await collector.collect_single_channel(channel, full=full, cancel_event=stop)
                if stop.is_set():
                    raise CollectStoppedError(count)
            except CollectStoppedError as cut:
                # What the pass read is saved and the cursor sits past it; the
                # tail was not read (#2171).
                cli_error(stopped_collect_error(channel_id, full=bool(full), collected=cut.collected))
            except UsernameResolveFloodWaitDeferredError as exc:
                retry_at = exc.next_available_at.astimezone().isoformat()
                print(f"Username resolve Flood Wait active until {retry_at}; try again later.")
                return
            except UsernameResolveRateLimitedError as exc:
                retry_at = exc.run_after_with_buffer().astimezone().isoformat()
                print(
                    "resolve_username rate-limited "
                    f"on {exc.phone}; deferred until {retry_at}."
                )
                return
            except AllCollectionClientsFloodedError as exc:
                retry_at = exc.next_available_at.astimezone().isoformat()
                print(
                    f"All accounts are flood-waited until {retry_at} "
                    f"(retry in {exc.retry_after_sec}s)"
                    f"{blocked_accounts_suffix(exc.accounts)}; try again later."
                )
                return
            except ChannelCollectionTerminalError as exc:
                await stamp_terminal_verdict(db, channel, exc)
                cli_error(f"Channel {channel_id} cannot be collected: {error_text(exc)}")
            except CollectionStreamIdleError as exc:
                # Not a completed read: what it read is saved, the tail is not (#2015).
                cli_error(
                    f"Channel {channel_id} was not read to the end: {error_text(exc)}; "
                    f"{interrupted_collect_advice(full=bool(full), collected=exc.collected)}"
                )
            except CollectionPersistenceError as exc:
                # Not a completed collect either: what the pass read is not
                # stored whole, or the cursor did not move past it (#2149).
                cli_error(f"Channel {channel_id} was not collected to the store: {error_text(exc)}")
            print(f"Collected {count} messages from channel {channel_id}")
        else:
            channel_bundle = ChannelBundle.from_database(db)
            collection_service = CollectionService(
                channel_bundle, collector, collection_queue=None
            )
            task_enqueuer = TaskEnqueuer(db, collection_service)
            result = await task_enqueuer.enqueue_all_channels(
                resolve_backoff_remaining_sec=pool.get_resolve_username_backoff_remaining_sec(),
            )
            print(
                f"Enqueued {result.queued_count} channels "
                f"(skipped {result.skipped_existing_count}, "
                f"total {result.total_candidates}). "
                f"Start the worker (`tg-agent restart`) to execute them."
            )
            print_resolve_backoff_warning(pool)
    finally:
        await pool.disconnect_all()
        await db.close()


async def collect_sample_impl(config_path: str, *, channel_id: int, limit: int = 10) -> None:
    """Preview the last *limit* messages of a channel without saving to DB.

    Shared async body for the ``collect sample`` sub-command (both CLI entry
    points). Driven through ``run_async`` by its callers.
    """
    limit = positive_count(limit, "--limit")
    config, db = await runtime.init_db(config_path)
    _, pool = await runtime.init_pool(config, db)
    try:
        if not pool.clients:
            cli_error(runtime.NO_ACCOUNTS_HINT)

        collector = Collector(pool, db, config.scheduler)

        print(f"Sampling last {limit} messages from channel {channel_id}...\n")
        try:
            previews = await collector.sample_channel(channel_id, limit=limit)
        except SampleChannelError as exc:
            cli_error(f"Sample failed for channel {channel_id}: {error_text(exc)}")

        if not previews:
            print("No messages found.")
            return

        for msg in previews:
            date_str = msg["date"].strftime("%Y-%m-%d %H:%M") if msg["date"] else "no date"
            media = msg["media_type"] or "-"
            text = msg["text_preview"] or ""
            preview = repr(text) if text else "(no text)"
            print(f"#{msg['message_id']:<8} {date_str}  {media:<12} {preview}")
    finally:
        await pool.disconnect_all()
        await db.close()


def run(args: argparse.Namespace) -> None:
    if getattr(args, "collect_action", None) == "sample":
        asyncio.run(
            collect_sample_impl(
                args.config, channel_id=args.channel_id, limit=getattr(args, "limit", 10)
            )
        )
        return
    asyncio.run(
        collect_impl(
            args.config,
            channel_id=getattr(args, "channel_id", None),
            full=bool(getattr(args, "full", False)),
        )
    )


# --------------------------------------------------------------------------- #
# collect (+ collect sample)
# --------------------------------------------------------------------------- #

collect_app = typer.Typer(no_args_is_help=False, help="Run one-shot collection")


@collect_app.callback(invoke_without_command=True)
def collect(
    ctx: typer.Context,
    channel_id: int | None = typer.Option(
        None,
        "--channel-id",
        help="Collect single channel by channel id, bare or marked -100… (incremental by default)",
    ),
    full: bool = typer.Option(
        False,
        "--full",
        help="For --channel-id, explicitly backfill the full channel history",
    ),
) -> None:
    """Run one-shot collection (no sub-command = collect all / single channel)."""
    # The ``sample`` sub-command has its own body; only run the top-level
    # collection when no sub-command was invoked.
    if ctx.invoked_subcommand is not None:
        return
    apply_startup(ctx)
    run_async(collect_impl(ctx.obj.config, channel_id=channel_id, full=full))


@collect_app.command("sample", context_settings=_NEG_ID_POSITIONAL)
def collect_sample(
    ctx: typer.Context,
    channel_id: int = typer.Argument(..., help="Channel ID (numeric)"),
    limit: int = typer.Option(10, "--limit", min=1, help="Number of messages to preview (default: 10)"),
) -> None:
    """Preview last N messages without saving to DB."""
    apply_startup(ctx)
    run_async(collect_sample_impl(ctx.obj.config, channel_id=channel_id, limit=limit))
