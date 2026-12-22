from __future__ import annotations

import argparse
import asyncio
import logging
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import NoReturn
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import typer
from telethon_floodgate import (
    TRANSIENT_FLOOD_WAIT_MAX_SEC,
    HandledFloodWaitError,
    TelegramRateLimitedError,
    run_with_flood_wait,
)

from tg_agent.cli import runtime, worker_handoff
from tg_agent.cli.commands.common import (
    _NEG_ID_POSITIONAL,
    MAX_ANALYTICS_DAYS,
    CollectStoppedError,
    apply_startup,
    caller_path,
    cli_error,
    interrupted_collect_advice,
    marked_id_misses_cached_peer,
    positive_count,
    raise_connect_deferral,
    requested_ids,
    resolve_channel,
    run_async,
    stop_on_termination,
    stopped_collect_error,
    stored_channel_peer,
)
from tg_agent.collection_queue import TERMINAL_CODE_MISMATCH, TERMINAL_USERNAME_CODES
from tg_agent.filters.probe import ProbeMessage, probe_channel_snapshots
from tg_agent.models import Channel, CollectionTaskStatus, StatsAllTaskPayload
from tg_agent.parsers import bare_channel_id, deduplicate_identifiers, parse_file, parse_identifiers
from tg_agent.services.account_service import resolve_default_phone
from tg_agent.services.channel_onboarding import (
    channel_from_resolved_info,
    channel_with_meta,
    enqueue_stats_for_new_channels,
    fetch_channel_meta,
)
from tg_agent.services.channel_service import ChannelService
from tg_agent.services.collection_service import (
    _terminal_defer_active,
    terminal_defer_days,
)
from tg_agent.services.join_watch import follow_join_request
from tg_agent.services.telegram_actions import TelegramActionService
from tg_agent.services.telegram_command_service import TelegramCommandService
from tg_agent.services.view_source_stats import (
    MAX_MESSAGE_STATS_POSTS,
    ViewSourceStatsService,
    candidates_from_store,
)
from tg_agent.telegram.backends import adapt_transport_session
from tg_agent.telegram.block_state import blocked_accounts_suffix
from tg_agent.telegram.collector import (
    RESOLVE_USERNAME_BACKOFF_BUFFER_SEC,
    AllCollectionClientsFloodedError,
    CollectionPersistenceError,
    CollectionStreamIdleError,
    Collector,
    UsernameResolveFloodWaitDeferredError,
    UsernameResolveRateLimitedError,
)
from tg_agent.telegram.collector_resolve import TRANSIENT_REVIEW_REASONS
from tg_agent.telegram.collector_types import ChannelCollectionTerminalError
from tg_agent.telegram.pool_dialogs import probe_card_refusal, probe_peer_id, probe_peer_refusal
from tg_agent.utils.datetime import parse_date_bound
from tg_agent.utils.errors import error_text
from tg_agent.utils.json import safe_json_dumps


async def _persist_new_channel(db, pool, info, existing_ids, stats_channel_ids, build):
    """Shared import/add-bulk step: dedup against existing_ids; for a new channel
    fetch meta, build it via `build(info, meta)`, persist, and track it for stats.
    Returns the added Channel, or None if it already existed. Callers own the
    resolution source and the per-row console output."""
    if info["channel_id"] in existing_ids:
        return None
    meta = await fetch_channel_meta(pool, int(info["channel_id"]), info.get("channel_type"))
    channel = build(info, meta)
    await db.add_channel(channel)
    existing_ids.add(info["channel_id"])
    if channel.is_active:
        stats_channel_ids.append(channel.channel_id)
    return channel


def _parse_channel_import_source(source: str) -> list[str]:
    source_path = Path(source)
    try:
        is_file = source_path.is_file()
    except OSError:
        # #2137: an identifier list longer than the fs name limit (255 bytes on
        # macOS) makes os.stat raise ENAMETOOLONG — it is a list, not a file.
        is_file = False
    if is_file:
        return parse_file(source_path.read_bytes(), source_path.name)
    return parse_identifiers(source)


# --------------------------------------------------------------------------- #
# channel tag (nested depth-2 group) — pure-db helpers
#
# The tag sub-actions act on an already-open ``db`` so they can be called both
# from the Typer command bodies (which open / close the db around them) and from
# the legacy ``_handle_tag`` dispatcher kept for the direct-call command tests.
# --------------------------------------------------------------------------- #


async def tag_list_impl(db) -> None:
    """``channel tag list`` — list every tag name."""
    tags = await db.repos.channels.list_all_tags()
    if not tags:
        print("No tags found.")
        return
    for tag in tags:
        print(f"  {tag}")


async def tag_add_impl(db, *, name: str) -> None:
    """``channel tag add`` — create a tag."""
    if not name.strip():
        cli_error("Tag name is empty.")
    if not await db.repos.channels.create_tag(name):
        # INSERT OR IGNORE: the tag is already there — an idempotent no-op,
        # reported as what it is (#1942).
        print(f"Tag '{name}' already exists.")
        return
    print(f"Tag '{name}' created.")


async def tag_delete_impl(db, *, name: str) -> None:
    """``channel tag delete`` — delete a tag."""
    if not await db.repos.channels.delete_tag(name):
        cli_error(f"Tag '{name}' not found")
    print(f"Tag '{name}' deleted.")


async def tag_set_impl(db, *, pk: int, tags: str) -> None:
    """``channel tag set`` — replace a channel's tags (comma-separated)."""
    if await db.get_channel_by_pk(pk) is None:
        cli_error(f"Channel pk={pk} not found")
    tag_names = [t.strip() for t in tags.split(",") if t.strip()]
    await db.repos.channels.set_channel_tags(pk, tag_names)
    print(f"Tags for channel pk={pk} set to: {', '.join(tag_names)}")


async def tag_get_impl(db, *, pk: int) -> None:
    """``channel tag get`` — show a channel's tags."""
    if await db.get_channel_by_pk(pk) is None:
        cli_error(f"Channel pk={pk} not found")
    tags = await db.repos.channels.get_channel_tags(pk)
    if not tags:
        print(f"No tags for channel pk={pk}.")
    else:
        print(f"Tags for channel pk={pk}: {', '.join(tags)}")


async def _handle_tag(args: argparse.Namespace, db) -> None:
    """Legacy nested dispatcher for ``channel tag`` over an open ``db``.

    Kept for the argparse ``run(args)`` adapter and the direct-call command
    tests; the Typer leaves call the ``tag_*_impl`` helpers directly.
    """
    tag_action = getattr(args, "tag_action", None)
    if not tag_action:
        print("Usage: channel tag {list|add|delete|set|get}")
        return

    if tag_action == "list":
        await tag_list_impl(db)
    elif tag_action == "add":
        await tag_add_impl(db, name=args.name)
    elif tag_action == "delete":
        await tag_delete_impl(db, name=args.name)
    elif tag_action == "set":
        await tag_set_impl(db, pk=args.pk, tags=args.tags)
    elif tag_action == "get":
        await tag_get_impl(db, pk=args.pk)


async def _tag_impl(config_path: str, tag_action: str | None, **kwargs) -> None:
    """Open a db, run one ``channel tag`` sub-action, then close.

    Wraps the pure-db tag helpers with the connection lifecycle so the Typer
    leaves get the same own-your-init_db shape as the other channel impls.
    """
    _, db = await runtime.init_db(config_path)
    try:
        if tag_action == "list":
            await tag_list_impl(db)
        elif tag_action == "add":
            await tag_add_impl(db, name=kwargs["name"])
        elif tag_action == "delete":
            await tag_delete_impl(db, name=kwargs["name"])
        elif tag_action == "set":
            await tag_set_impl(db, pk=kwargs["pk"], tags=kwargs["tags"])
        elif tag_action == "get":
            await tag_get_impl(db, pk=kwargs["pk"])
        else:
            print("Usage: channel tag {list|add|delete|set|get}")
    finally:
        await db.close()


# --------------------------------------------------------------------------- #
# channel leaf impls (epic #959, Wave 4 — issue #1124)
#
# Each ``*_impl`` owns its own ``runtime.init_db`` + lazy ``runtime.init_pool``
# and a single ``finally`` that disconnects the pool (if opened) and closes the
# db — replicating the original monolithic ``run(args)`` lifecycle exactly. The
# Typer command bodies call these directly; the ``run(args)`` adapter at the
# bottom forwards the parsed argparse Namespace (grabli #1117 partial fakes).
# --------------------------------------------------------------------------- #


async def list_impl(
    config_path: str, *, pending: bool = False, all_channels: bool = False
) -> None:
    """``channel list`` — table of every channel with counts and latest stats.

    ``--pending`` shows only the approval queue (#1313), ``--all`` adds its rows
    to the regular table marked in the Approval column (#1701) — visibility for
    the owner's manual review, not an automatic decision.
    """
    _, db = await runtime.init_db(config_path)
    try:
        show_approval = pending or all_channels
        if show_approval:
            channels = [
                ch
                for ch in await db.get_channels_with_counts(include_pending=True)
                if not pending or ch.approval_state == "pending"
            ]
        else:
            channels = await db.get_channels_with_counts()
        if not channels:
            print("No channels are awaiting approval." if pending else "No channels found.")
            return
        latest_stats = await db.get_latest_stats_for_all()
        fmt = (
            "{:<5} {:<15} {:<25} {:<12} {:<8} {:<10} "
            "{:<12} {:<12} {:<10} {:<10} {:<10} {:<20}"
        )
        header = (
            "ID",
            "Channel ID",
            "Title",
            "Username",
            "Active",
            "Messages",
            "Last msg ID",
            "Subscribers",
            "Avg views",
            "Avg react.",
            "Avg fwd.",
            "Filter",
        )
        if show_approval:
            fmt += " {:<10}"
            header = (*header, "Approval")
        print(fmt.format(*header))
        print("-" * 145)
        for ch in channels:
            if ch.is_filtered:
                filt = ch.filter_flags if ch.filter_flags else "Yes"
            else:
                filt = "-"
            st = latest_stats.get(ch.channel_id)
            sub = st.subscriber_count if st and st.subscriber_count is not None else "—"
            avg_v = f"{st.avg_views:.0f}" if st and st.avg_views is not None else "—"
            avg_r = (
                f"{st.avg_reactions:.0f}" if st and st.avg_reactions is not None else "—"
            )
            avg_f = f"{st.avg_forwards:.0f}" if st and st.avg_forwards is not None else "—"
            row = [
                ch.id or 0,
                ch.channel_id,
                (ch.title or "—")[:25],
                (ch.username or "—")[:12],
                "Yes" if ch.is_active else "No",
                ch.message_count,
                ch.last_collected_id,
                sub,
                avg_v,
                avg_r,
                avg_f,
                filt,
            ]
            if show_approval:
                row.append("pending" if ch.approval_state == "pending" else "-")
            print(fmt.format(*row))
    finally:
        await db.close()


async def add_impl(config_path: str, *, identifier: str) -> None:
    """``channel add`` — resolve and persist a channel by identifier."""
    config, db = await runtime.init_db(config_path)
    pool = None
    try:
        _, pool = await runtime.init_pool(config, db)
        if not pool.clients:
            cli_error(runtime.NO_ACCOUNTS_HINT)
        try:
            info = await pool.resolve_channel(identifier.strip())
        except (HandledFloodWaitError, TelegramRateLimitedError):
            # A local-limit refusal (a paused lookup family, an exhausted
            # flood rotation) is a reason with a deadline (#2059): both are
            # RuntimeError subclasses, so the arms below would swallow it
            # into "could not resolve" — let it reach main()'s `Refused:`
            # receipt instead. The no-accounts hint stays for its own case.
            raise
        except RuntimeError as exc:
            if str(exc) == "no_client":
                cli_error(runtime.NO_ACCOUNTS_HINT)
            logging.warning("Could not resolve channel '%s': %s", identifier, exc)
            info = None
        except Exception as exc:
            logging.warning("Could not resolve channel '%s': %s", identifier, exc)
            info = None
        if not info:
            # Nothing was added: a miss is reported as one (#1965).
            cli_error(f"Could not resolve channel: {identifier}")

        existing = await db.get_channel_by_channel_id(int(info["channel_id"]))
        meta = await fetch_channel_meta(pool, int(info["channel_id"]), info.get("channel_type"))
        deactivate = info.get("deactivate", False)
        channel = channel_from_resolved_info(info, meta)
        await db.add_channel(channel)
        was_pending = False
        if existing is not None and existing.approval_state == "pending":
            # The upsert keeps the discovery row's approval_state, so a manual add
            # used to leave the channel pending-but-invisible (#1701/#1700). An
            # explicit `channel add` IS the operator's decision: lift the gate
            # through the guarded method (human origin, journaled).
            was_pending = True
            await db.repos.channels.approve_channel(
                existing.id or 0, actor="cli", reason="channel add"
            )
        if existing is None and channel.is_active:
            await enqueue_stats_for_new_channels(
                db.create_stats_task,
                [channel.channel_id],
                context="cli channel add",
            )
        msg = f"Added channel: {info['title']} ({info['channel_id']})"
        if deactivate:
            msg += f" [WARN: deactivated, type={info['channel_type']}]"
        print(msg)
        if was_pending:
            print(
                "Was pending approval — approved by this add "
                "(see `channel pending-list` for the rest of the queue)."
            )
    finally:
        if pool:
            await pool.disconnect_all()
        await db.close()


async def delete_impl(config_path: str, *, identifier: str) -> None:
    """``channel delete`` — remove a channel resolved locally by identifier."""
    _, db = await runtime.init_db(config_path)
    try:
        channels = await db.get_channels()
        ch = resolve_channel(channels, identifier)
        if not ch:
            cli_error(f"Channel '{identifier}' not found")
        await db.delete_channel(ch.id)
        print(f"Deleted channel '{ch.title}' (pk={ch.id})")
    finally:
        await db.close()


async def toggle_impl(config_path: str, *, identifier: str) -> None:
    """``channel toggle`` — flip a channel's active flag.

    For a pending-approval channel (the discovery flow) the toggle is the
    owner's approval gesture: it approves the candidate (#1313) instead of
    flipping ``is_active`` — pending rows are already active-but-gated.
    """
    _, db = await runtime.init_db(config_path)
    try:
        channels = await db.get_channels()
        ch = resolve_channel(channels, identifier)
        if not ch:
            pending = await db.repos.channels.list_pending_approval()
            ch = resolve_channel(pending, identifier)
            if not ch:
                cli_error(f"Channel '{identifier}' not found")
            await db.repos.channels.approve_channel(
                ch.id, actor="cli", reason="channel toggle"
            )
            print(f"Channel '{ch.title}' (pk={ch.id}): approved")
            return
        new_state = not ch.is_active
        await db.set_channel_active(ch.id, new_state, origin="human", actor="cli")
        print(f"Channel '{ch.title}' (pk={ch.id}): active={new_state}")
    finally:
        await db.close()


async def review_list_impl(config_path: str, *, terminal: bool = False) -> None:
    """``channel review-list`` — channels quarantined for human review.

    ``--terminal`` instead lists channels stamped with a terminal
    username-failure (#1783): dead/reoccupied usernames the bulk enqueue
    defers. ``UsernameChannelIdMismatch`` rows are the loudest — their stored
    username now points at someone else's channel.
    """
    _, db = await runtime.init_db(config_path)
    try:
        if terminal:
            stamped = await db.repos.channels.list_terminal_channels()
            if not stamped:
                print("No channels carry a terminal username-failure stamp.")
            else:
                print(f"Channels with terminal username failures: {len(stamped)}")
                for ch in stamped:
                    marker = (
                        "!! reoccupied" if ch.terminal_code == "UsernameChannelIdMismatch" else "  "
                    )
                    stamp = ch.terminal_at.isoformat() if ch.terminal_at else "?"
                    print(
                        f"  {marker} {ch.id}\t{ch.title} "
                        f"(@{ch.username or ch.channel_id})\t"
                        f"{ch.terminal_code}\t{stamp}"
                    )
            return
        pending = await db.repos.channels.list_channels_for_review()
        if not pending:
            print("No channels are quarantined for review.")
        else:
            print(f"Channels quarantined for review: {len(pending)}")
            for ch in pending:
                print(
                    f"  {ch.id}\t{ch.title} "
                    f"(@{ch.username or ch.channel_id})\t— {ch.review_reason}"
                )
    finally:
        await db.close()


async def review_confirm_impl(config_path: str, *, identifier: str) -> None:
    """``channel review-confirm`` — confirm a quarantined channel is dead."""
    _, db = await runtime.init_db(config_path)
    try:
        channels = await db.get_channels()
        ch = resolve_channel(channels, identifier)
        if not ch:
            cli_error(f"Channel '{identifier}' not found")
        # The verb answers a flag: a channel the collector quarantined, or one
        # stamped with a terminal username failure (#1783). A healthy channel
        # has nothing to confirm — deactivating it here would be a mutation
        # nobody asked for, reported as "removed from review" (#1979).
        if not (ch.needs_review or ch.terminal_code):
            cli_error(
                f"Channel '{identifier}' is not under review and carries no terminal "
                "stamp: nothing to confirm"
            )
        await db.set_channel_active(ch.id, False, origin="human", actor="cli")
        await db.set_channel_type(ch.channel_id, "unavailable")
        await db.repos.channels.clear_channel_review(ch.id)
        print(f"DEACTIVATED: {ch.title} (pk={ch.id}) — confirmed dead, removed from review")
    finally:
        await db.close()


async def review_keep_impl(config_path: str, *, identifier: str) -> None:
    """``channel review-keep`` — clear a channel's review flag, keep it active."""
    _, db = await runtime.init_db(config_path)
    try:
        channels = await db.get_channels()
        ch = resolve_channel(channels, identifier)
        if not ch:
            cli_error(f"Channel '{identifier}' not found")
        if not ch.needs_review:
            cli_error(f"Channel '{identifier}' is not under review: nothing to clear")
        await db.repos.channels.clear_channel_review(ch.id)
        if ch.is_active:
            print(f"KEPT ACTIVE: {ch.title} (pk={ch.id}) — cleared from review")
        else:
            # The command does not touch `is_active`; the line must not claim it did (#1979).
            print(
                f"REVIEW CLEARED: {ch.title} (pk={ch.id}) — the channel stays inactive; "
                f"`channel toggle {ch.id}` re-enables it"
            )
    finally:
        await db.close()


async def pending_list_impl(config_path: str) -> None:
    """``channel pending-list`` — the approval queue (#1314)."""
    _, db = await runtime.init_db(config_path)
    try:
        pending = await db.repos.channels.list_pending_approval()
        if not pending:
            print("No channels are awaiting approval.")
            return
        print(f"Channels awaiting approval: {len(pending)}")
        for ch in pending:
            print(f"pk={ch.id}\t{ch.title} (@{ch.username or ch.channel_id})")
    finally:
        await db.close()


async def reject_impl(config_path: str, *, identifier: str) -> None:
    """``channel reject`` — reject a pending-approval channel.

    The owner's refusal: the pending row (and its cached messages, which only
    exist because search stored them) is deleted; the decision itself stays in
    the ``decisions`` journal (#1313).
    """
    _, db = await runtime.init_db(config_path)
    try:
        pending = await db.repos.channels.list_pending_approval()
        ch = resolve_channel(pending, identifier)
        if not ch:
            cli_error(f"Channel '{identifier}' is not in the approval queue")
        await db.repos.channels.reject_channel(ch.id, actor="cli", reason="channel reject")
        print(f"REJECTED: {ch.title} (pk={ch.id}) — removed from the approval queue")
    finally:
        await db.close()


async def import_impl(config_path: str, *, source: str) -> None:
    """``channel import`` — bulk-add channels from a file or identifier list."""
    config, db = await runtime.init_db(config_path)
    pool = None
    try:
        identifiers = await asyncio.to_thread(_parse_channel_import_source, source)

        identifiers = deduplicate_identifiers(identifiers)
        if not identifiers:
            cli_error("No identifiers found in source.")

        _, pool = await runtime.init_pool(config, db)
        if not pool.clients:
            cli_error(runtime.NO_ACCOUNTS_HINT)

        existing = await db.get_channels()
        existing_ids = {ch.channel_id for ch in existing}

        added = skipped = failed = 0
        no_account = False
        lookup_refusal: HandledFloodWaitError | TelegramRateLimitedError | None = None
        stats_channel_ids: list[int] = []
        for ident in identifiers:
            try:
                info = await pool.resolve_channel(ident.strip())
            except (HandledFloodWaitError, TelegramRateLimitedError) as exc:
                # A paused lookup will not free up mid-import (#2059): stop
                # like the no-account case — one pick, not one per identifier
                # — and the closing line names the refusal and its deadline.
                lookup_refusal = exc
                failed += len(identifiers) - added - skipped - failed
                break
            except RuntimeError as exc:
                if str(exc) == "no_client":
                    # Nothing further can be resolved: the rest counts as failed.
                    failed += len(identifiers) - added - skipped - failed
                    no_account = True
                    break
                logging.warning("Failed to resolve '%s': %s", ident, exc)
                info = None
            except Exception as exc:
                logging.warning("Failed to resolve '%s': %s", ident, exc)
                info = None

            if not info:
                print(f"FAIL: {ident} — could not resolve")
                failed += 1
                continue

            channel = await _persist_new_channel(
                db, pool, info, existing_ids, stats_channel_ids,
                channel_from_resolved_info,
            )
            if channel is None:
                print(f"SKIP: {ident} — already exists ({info.get('title', '')})")
                skipped += 1
                continue

            deactivate = info.get("deactivate", False)
            status = f"WARN ({info['channel_type']})" if deactivate else "OK"
            print(f"{status}: {ident} — {info.get('title', '')} ({info['channel_id']})")
            added += 1

        await enqueue_stats_for_new_channels(
            db.create_stats_task,
            stats_channel_ids,
            context="cli channel import",
        )
        print(
            f"\nTotal: {len(identifiers)}, Added: {added}, "
            f"Skipped: {skipped}, Failed: {failed}"
        )
        if failed:
            # The table stays on stdout; what was not imported fails the command (#1965).
            if lookup_refusal is not None:
                cli_error(
                    f"{failed} of {len(identifiers)} channel(s) could not be imported: "
                    f"{error_text(lookup_refusal)}"
                )
            reason = " — no connected account" if no_account else ""
            cli_error(f"{failed} of {len(identifiers)} channel(s) could not be imported{reason}.")
    finally:
        if pool:
            await pool.disconnect_all()
        await db.close()


def _stats_stale_channel_ids(channels: list[Channel], latest_stats: dict, skip_fresh_hours: int) -> list[int]:
    """Channel ids needing a stats refresh, oldest collection first.

    Same selection semantics as ``Collector.collect_all_stats`` (#1569 review):
    everything without stats at all, plus anything whose latest snapshot is
    older than ``stats_all_skip_fresh_hours`` — so a mature DB keeps getting
    refreshes instead of becoming a permanent no-op once every channel has a
    snapshot. Ordered never-collected first, then oldest ``collected_at``.
    """
    now = datetime.now(timezone.utc)
    cutoff = now - timedelta(hours=skip_fresh_hours) if skip_fresh_hours > 0 else None

    def _collected_at(channel: Channel) -> datetime:
        latest = latest_stats.get(channel.channel_id)
        collected_at = (latest.collected_at if latest else None) or datetime.min.replace(
            tzinfo=timezone.utc
        )
        if collected_at.tzinfo is None:
            collected_at = collected_at.replace(tzinfo=timezone.utc)
        return collected_at

    stale = [
        ch
        for ch in channels
        if ch.channel_id not in latest_stats or cutoff is None or _collected_at(ch) < cutoff
    ]
    stale.sort(key=lambda ch: (ch.channel_id in latest_stats, _collected_at(ch)))
    return [ch.channel_id for ch in stale]


async def stats_impl(config_path: str, *, all_channels: bool, identifier: str | None, max_channels: int | None) -> None:
    """``channel stats`` — queue stats collection instead of opening a pool.

    The worker owns the Telegram sessions; the web panel already runs this same
    work through ``channels.collect_stats`` commands and STATS_ALL tasks. The CLI
    now uses those queues too, so a live daemon never races a second pool (#1569).
    """
    config, db = await runtime.init_db(config_path)
    try:
        if all_channels:
            if max_channels is not None and max_channels <= 0:
                cli_error("--max-channels must be a positive integer")
            if await db.get_active_stats_task():
                print("A stats task is already active; not queueing a duplicate.")
                return
            channels = await db.repos.channels.get_channels(
                active_only=True, include_filtered=False
            )
            # A terminal-stamped row is left out of the task like every bulk
            # pass leaves it out (#2363): its stats cannot be collected from a
            # dead name, and the retry would burn a resolve on every run.
            channels = await _defer_terminal_rows(db, channels)
            latest_stats = await db.get_latest_stats_for_all()
            skip_fresh_hours = int(
                getattr(config.scheduler, "stats_all_skip_fresh_hours", 24) or 0
            )
            channel_ids = _stats_stale_channel_ids(channels, latest_stats, skip_fresh_hours)
            if not channel_ids:
                print("All active channels already have fresh stats.")
                return
            if max_channels is not None:
                limit = max_channels
            else:
                limit = max(
                    1, int(getattr(config.scheduler, "stats_all_max_channels_per_run", 10) or 10)
                )
            remaining = max(0, len(channel_ids) - limit)
            task_id = await db.create_stats_task(
                StatsAllTaskPayload(channel_ids=channel_ids[:limit])
            )
            print(
                f"Queued stats task #{task_id} for {min(len(channel_ids), limit)} channels; "
                "the running worker collects it."
            )
            if remaining:
                print(
                    f"{remaining} more stale channels remain — rerun 'channel stats --all' "
                    "after this task completes."
                )
            return
        if not identifier:
            cli_error("Specify a channel identifier or use --all")
        channels = await db.get_channels()
        ch = resolve_channel(channels, identifier)
        if not ch:
            cli_error(f"Channel '{identifier}' not found")
        cmd_id = await TelegramCommandService(db).enqueue(
            "channels.collect_stats",
            payload={"channel_pk": ch.id},
            requested_by="cli:channel.stats",
        )
        print(
            f"Queued stats collection for channel {ch.channel_id} ({ch.title}) "
            f"as command #{cmd_id}; the running worker collects it. "
            "Fresh numbers appear in 'channel list'."
        )
    finally:
        await db.close()


async def _defer_terminal_rows(db, channels: list[Channel]) -> list[Channel]:
    """Drop the rows whose terminal stamp still holds (#1787, #2363).

    Every bulk pass over the active channels — refresh-card, refresh-types,
    refresh-meta, the STATS_ALL enqueue — shares the bulk enqueue's window:
    re-attempting a stamped row burns a resolve on a dead name and head-of-line
    blocks the pass on the shared budget. A single-channel request never comes
    here: an operator asking for one channel gets the refresh regardless.
    """
    defer_window = await terminal_defer_days(db)
    now = datetime.now(timezone.utc)
    kept = [ch for ch in channels if not _terminal_defer_active(ch, defer_window, now)]
    if len(kept) != len(channels):
        print(f"Deferred (terminal stamps): {len(channels) - len(kept)}", flush=True)
    return kept


async def refresh_types_impl(config_path: str) -> None:
    """``channel refresh-types`` — re-resolve channel types for all active channels."""
    config, db = await runtime.init_db(config_path)
    pool = None
    try:
        _, pool = await runtime.init_pool(config, db)
        if not pool.clients:
            cli_error(runtime.NO_ACCOUNTS_HINT)
        channels = await _defer_terminal_rows(db, await db.get_channels(active_only=True))
        null_type = [ch for ch in channels if ch.channel_type is None]
        print(f"Active channels to check: {len(channels)} (missing type: {len(null_type)})")
        # No dialog list up front (#2000): each resolve is answered from the
        # session store, and a real miss goes through the pool's resolver.
        updated = failed = deactivated = quarantined = 0
        for ch in channels:
            if ch.id is None:  # rows read from the DB always carry their pk
                continue
            identifier = ch.username or str(ch.channel_id)
            try:
                # numeric_fallback so a stale @username doesn't deactivate a
                # live channel — gone is retried by numeric id first (#858 review).
                info = await pool.resolve_channel(
                    identifier, signal_gone=True, numeric_fallback=str(ch.channel_id)
                )
            except Exception as e:
                logging.warning("Failed to resolve %s: %s", identifier, e)
                info = None
            # The pool names a stored username that is vacant or can never
            # resolve again (``code`` on its gone/review answer, #2363). A row
            # that stays active after this pass carries the stamp, so the bulk
            # passes defer it instead of resolving the dead name on every run;
            # a deactivated one is out of them already.
            dead_name = (info or {}).get("code")
            if dead_name not in TERMINAL_USERNAME_CODES:
                dead_name = None
            # Uncertain (cache-miss vs deleted, owner unknown/unavailable) →
            # quarantine for human review, never silent deactivation (#875 redesign).
            if info and info.get("review"):
                await db.repos.channels.set_channel_review(ch.id, info.get("reason", "uncertain"))
                if dead_name:
                    await _stamp_terminal(db, ch, dead_name)
                print(
                    f"QUARANTINE: {ch.title} (@{ch.username or ch.channel_id}) "
                    f"— {info.get('reason', 'uncertain')}"
                    + (f"; stamped terminal ({dead_name})" if dead_name else "")
                )
                quarantined += 1
                continue
            # Definitive not-found → deactivate; transient None → skip and
            # leave active (audit #835/8; old `if info is False` was dead).
            if info and info.get("gone"):
                if await db.set_channel_active(ch.id, False) == 0:
                    # An operator's explicit active decision suppresses the
                    # automatic deactivation. Do not report it as applied or
                    # overwrite the channel type with ``unavailable``.
                    if dead_name:
                        await _stamp_terminal(db, ch, dead_name)
                    failed += 1
                    continue
                await db.set_channel_type(ch.channel_id, "unavailable")
                print(
                    f"DEACTIVATED: {ch.title} (@{ch.username or ch.channel_id}) — not found"
                )
                deactivated += 1
                continue
            if not info or info.get("channel_type") is None:
                print(f"SKIP: {ch.title} ({ch.channel_id}) — type still unknown")
                failed += 1
                continue
            if info.get("deactivate"):
                if await db.set_channel_active(ch.id, False) == 0:
                    # The automatic decision was suppressed by an operator
                    # decision; leave the existing type and report a skip.
                    failed += 1
                    continue
                await db.set_channel_type(ch.channel_id, info["channel_type"])
                print(f"DEACTIVATED ({info['channel_type']}): {ch.title}")
                deactivated += 1
                continue
            # Resolved live: clear any stale quarantine flag (channel recovered).
            if getattr(ch, "needs_review", False):
                await db.repos.channels.clear_channel_review(ch.id)
            await db.set_channel_type(ch.channel_id, info["channel_type"])
            print(f"OK: {ch.title} → {info['channel_type']}")
            updated += 1
        print(
            f"\nUpdated: {updated}, Deactivated: {deactivated}, "
            f"Quarantined: {quarantined}, Skipped: {failed}"
        )
    finally:
        if pool:
            await pool.disconnect_all()
        await db.close()


async def refresh_meta_impl(config_path: str, *, all_channels: bool, identifier: str | None) -> None:
    """``channel refresh-meta`` — refresh about/linked-chat/comments metadata."""
    config, db = await runtime.init_db(config_path)
    pool = None
    try:
        _, pool = await runtime.init_pool(config, db)
        if not pool.clients:
            cli_error(runtime.NO_ACCOUNTS_HINT)
        if all_channels:
            # Refresh all active channels; a terminal-stamped row is deferred
            # like every bulk pass defers one (#2363).
            channels = await _defer_terminal_rows(db, await db.get_channels(active_only=True))
            print(f"Active channels to refresh: {len(channels)}")
            ok = failed = 0
            for ch in channels:
                meta = await pool.fetch_channel_meta(ch.channel_id, ch.channel_type)
                if meta:
                    await db.update_channel_full_meta(
                        ch.channel_id,
                        about=meta["about"],
                        linked_chat_id=meta["linked_chat_id"],
                        has_comments=meta["has_comments"],
                    )
                    print(
                        f"OK: {ch.title} (about_len={len(meta['about'] or '')}, "
                        f"linked={meta['linked_chat_id']}, comments={meta['has_comments']})"
                    )
                    ok += 1
                else:
                    print(f"SKIP: {ch.title}")
                    failed += 1
            print(f"\nRefreshed: {ok}, Failed: {failed}")
            if failed:
                # The lines stay on stdout; the rows that were not refreshed fail the command (#2370).
                cli_error(f"{failed} of {len(channels)} channel(s) were not refreshed.")
        elif identifier:
            # Refresh single channel
            channels = await db.get_channels()
            ch = resolve_channel(channels, identifier)
            if not ch:
                cli_error(f"Channel '{identifier}' not found")
            meta = await pool.fetch_channel_meta(ch.channel_id, ch.channel_type)
            if meta:
                await db.update_channel_full_meta(
                    ch.channel_id,
                    about=meta["about"],
                    linked_chat_id=meta["linked_chat_id"],
                    has_comments=meta["has_comments"],
                )
                print(f"OK: Updated {ch.title}")
                print(f"  about={meta['about'][:60] if meta['about'] else 'N/A'}...")
                print(f"  linked_chat_id={meta['linked_chat_id']}")
                print(f"  has_comments={meta['has_comments']}")
            else:
                # The metadata was not refreshed: a not-done is a refusal (#2370).
                cli_error(f"Failed to fetch metadata for {ch.title} ({ch.channel_id})")
        else:
            cli_error("Please provide --all or a channel identifier")
    finally:
        if pool:
            await pool.disconnect_all()
        await db.close()


def _skip_tail(stamped: str | None, untouched: str) -> str:
    """A SKIP line's tail: a row the card fallback stamped names the stamp
    (#2363) — its card is untouched, its terminal stamp is not."""
    if stamped:
        return f"stamped terminal ({stamped}); the bulk passes defer the row"
    return untouched


async def _stamp_terminal(db, ch: Channel, code: str) -> None:
    """Write the #1783 terminal username-failure stamp (#1787).

    Metadata only — same contract as the collection path's stamp: the bulk
    enqueue and the bulk refresh-card pass both defer the row for the window,
    an explicit operator request still goes through. A mismatch code mirrors
    the collection path's quarantine (``_handle_terminal_username_error``):
    the stamp defers the row from both bulk consumers, so collection would
    never re-detect the drift to quarantine it itself.
    """
    assert ch.id is not None, "a stamped row comes from the DB and carries a pk"
    now = datetime.now(timezone.utc)
    await db.repos.channels.set_channel_terminal(ch.id, code, now)
    if code == TERMINAL_CODE_MISMATCH:
        await db.repos.channels.set_channel_review(
            ch.id,
            f"UsernameChannelIdMismatch: @{ch.username or ch.channel_id} "
            f"now resolves to another channel ({now:%Y-%m-%d})",
        )


async def _resolve_card_miss_fallback(db, pool, ch, *, numeric_review_reason, resolve_kwargs):
    """Numeric-miss handling: username fallback with id verification.

    The #1768 fallback (stored @username, no membership needed), the #1787
    terminal stamps and the #1791 review-sentinel marking in one place —
    extracted from ``_refresh_channel_card`` to keep both under the
    complexity gate. Returns ``(status, info, terminal_code)``: ``info`` is
    the id-verified card to continue with (status ``None``), or the terminal
    status string (``owner_unavailable``/``unavailable``) with ``info=None``
    when the row's card is left untouched. ``terminal_code`` names the stamp
    the fallback wrote on the row, or ``None``: a stored username nobody owns
    or that can never resolve again is terminal (#1787, #2363) whoever
    answers the numeric id.
    """
    if not ch.username:
        if numeric_review_reason:
            if ch.id:
                await db.repos.channels.set_channel_review(ch.id, numeric_review_reason)
            return "owner_unavailable", None, None
        return "unavailable", None, None
    # Numeric-miss fallback on the stored @username: ResolveUsername needs no
    # account membership, unlike a bare PeerChannel lookup (#1768). Write only
    # after the resolved id matches the stored one — a username reoccupied by
    # another channel must never leak a foreign card onto this row.
    info = await pool.resolve_channel(ch.username, signal_gone=True, **resolve_kwargs)
    stamped = (info or {}).get("code")
    if stamped not in TERMINAL_USERNAME_CODES:
        stamped = None
    if stamped:
        # The stored name is vacant or can never resolve again: terminal (#1787,
        # #2363), so the bulk passes defer the row instead of re-burning the
        # resolve budget.
        await _stamp_terminal(db, ch, stamped)
    resolved = (
        abs(int(info.get("channel_id") or 0))
        if info and not info.get("gone") and not info.get("review") else 0
    )
    if not resolved:
        if numeric_review_reason:
            if ch.id:
                await db.repos.channels.set_channel_review(ch.id, numeric_review_reason)
            return "owner_unavailable", None, stamped
        return "unavailable", None, stamped
    if info.get("channel_type") in ("user", "bot"):
        # Telegram id ranges overlap: a username reoccupied by a USER can
        # collide with the stored channel id. Never write a person's card
        # onto a channel row (#1769 review). The identity drift is also
        # terminal (#1787).
        logging.warning(
            "refresh-card: @%s now belongs to a %s, not a channel; row untouched",
            ch.username, info.get("channel_type"),
        )
        await _stamp_terminal(db, ch, "UsernameChannelIdMismatch")
        return "unavailable", None, "UsernameChannelIdMismatch"
    if resolved != abs(ch.channel_id):
        logging.warning(
            "refresh-card: @%s now resolves to channel %d, not stored %d; row untouched",
            ch.username, resolved, ch.channel_id,
        )
        await _stamp_terminal(db, ch, "UsernameChannelIdMismatch")
        return "unavailable", None, "UsernameChannelIdMismatch"
    return None, info, None


async def _refresh_channel_card(db, pool, ch) -> tuple[str, list[str], str | None]:
    """Refresh one channel row's open metadata from Telegram (#1764, #1765 review).

    Resolves by the STABLE numeric ID (a stale @username must never be the
    lookup key — its staleness is the reason the command exists) and passes the
    stored channel type so legacy groups resolve as PeerChat.
    Both sources are fetched BEFORE any write; confirmed fields then go to the
    DB in ONE atomic ``update_channel_card`` statement — a write failure can
    never leave a half-updated row. Returns ``(status, changed_fields,
    terminal_code)`` — the last is the stamp a skipped row carries (#1787,
    #2363), ``None`` otherwise — where status is:

    - ``"updated"`` — full confirmed card applied;
    - ``"partial"`` — entity fields (title/username/type) confirmed and
      applied, but the about/linked/comments part was unavailable: stored
      values are kept, not erased;
    - ``"unavailable"`` — nothing fresh could be obtained (gone sentinel,
      uncertain resolution, transient failure): the row's card is left
      untouched. A numeric-miss falls back to the stored @username (resolving
      by name needs no account membership), written only when the resolved id
      matches the stored channel; a username reoccupied by another channel, or
      one nobody owns, leaves the card untouched and stamps the row.

    Confirmed absence IS written (e.g. a dropped @username → NULL). Operator
    settings (active/filtered/approval) are never modified. Unexpected
    transport errors propagate — the caller counts a failure.
    """
    numeric = str(ch.channel_id)
    resolve_kwargs: dict = {"channel_type": ch.channel_type, "propagate_throttle": True}
    info = await pool.resolve_channel(
        numeric, signal_gone=True, numeric_fallback=numeric, **resolve_kwargs
    )
    # A review sentinel means the owner is unavailable everywhere (uncertain
    # numeric resolve) — transient, not dead (#1791). Marked for review at the
    # return sites below; healed by the auto-clear on a later verified card.
    numeric_review_reason = info.get("reason") if info and info.get("review") else None
    miss = not info or info.get("gone") or info.get("review")
    if miss:
        status, info, terminal_code = await _resolve_card_miss_fallback(
            db, pool, ch, numeric_review_reason=numeric_review_reason,
            resolve_kwargs=resolve_kwargs,
        )
        if status is not None:
            return status, [], terminal_code
    assert info is not None  # every miss path returned above

    changes: list[str] = []
    new_username = info.get("username")
    new_title = info.get("title") or None
    new_type = info.get("channel_type") or None
    if new_username != ch.username:
        changes.append("username")
    if new_title != (ch.title or None):
        changes.append("title")
    if new_type and new_type != ch.channel_type:
        changes.append("type")

    # Fetch the full-channel part before writing anything, so the confirmed
    # entity fields never hit the DB without their about/linked companions
    # being decided too (single-statement write below, #1765 review point 3).
    partial = False
    meta = await fetch_channel_meta(
        pool, ch.channel_id, new_type or ch.channel_type, propagate_throttle=True,
    )
    meta_present = meta is not None
    if meta_present:
        assert meta is not None  # narrows the dict for the readers below
        meta_changes = [
            field
            for field, old, new in (
                ("about", ch.about, meta.get("about")),
                ("linked_chat_id", ch.linked_chat_id, meta.get("linked_chat_id")),
                ("has_comments", ch.has_comments, bool(meta.get("has_comments"))),
            )
            if old != new
        ]
        changes.extend(meta_changes)
    else:
        # Both pools now return a group's about via GetFullChat, so a None here
        # is a genuine partial fetch for every channel type (#1767 review).
        partial = True

    # Backfill-only created_at (COALESCE in SQL); an existing value is never
    # overwritten. One atomic write for every confirmed field.
    await db.repos.channels.update_channel_card(
        ch.channel_id,
        username=new_username,
        title=new_title,
        channel_type=new_type,
        created_at=info.get("created_at"),
        about=meta.get("about") if meta_present else None,
        linked_chat_id=meta.get("linked_chat_id") if meta_present else None,
        has_comments=bool(meta.get("has_comments")) if meta_present else False,
        meta_present=meta_present,
    )
    if ch.id and ch.review_reason in TRANSIENT_REVIEW_REASONS:
        # Transient markers heal on a verified card (#1791) — same auto-clear as
        # the collector's success path; operator quarantines survive untouched.
        await db.repos.channels.clear_channel_review(ch.id)
    return ("partial" if partial else "updated"), changes, None


async def refresh_card_impl(config_path: str, *, all_channels: bool, identifier: str | None) -> None:
    """``channel refresh-card`` — refresh all open channel metadata (#1764).

    Per channel: title, username, type, about, linked chat, comments flag and
    a created_at backfill — everything Telegram reliably returns for the
    stored fields. Counters: updated (incl. partial), skipped (nothing fresh
    obtained), failed (transport error); one channel's error never stops or
    hides the others.
    """
    config, db = await runtime.init_db(config_path)
    pool = None
    try:
        _, pool = await runtime.init_pool(config, db)
        if not pool.clients:
            cli_error(runtime.NO_ACCOUNTS_HINT)
        if all_channels:
            # Terminal-stamped rows are deferred for the same window as the bulk
            # enqueue (#1787): re-attempting burns a resolve on a dead name and
            # head-of-line blocks the pass on the shared budget. A single-
            # channel request (below) ignores stamps — an operator asking for
            # one channel gets the refresh regardless.
            channels = await _defer_terminal_rows(db, await db.get_channels(active_only=True))
        elif identifier:
            found = resolve_channel(await db.get_channels(), identifier)
            if not found:
                cli_error(f"Channel '{identifier}' not found")
            channels = [found]
        else:
            cli_error("Please provide --all or a channel identifier")
        print(f"Channels to refresh: {len(channels)}", flush=True)
        updated = partial_count = skipped = failed = 0
        owner_unavailable = 0

        def _stop_with_unprocessed(at_index: int, reason: str) -> typer.Exit:
            print(f"STOP: {reason}", flush=True)
            print(f"Updated: {updated} (partial: {partial_count}), "
                  f"Skipped: {skipped}, Failed: {failed}", flush=True)
            print(f"Unprocessed: {len(channels) - at_index}; IDs: "
                  + ", ".join(str(row.channel_id) for row in channels[at_index:]), flush=True)
            return typer.Exit(1)

        for index, ch in enumerate(channels):
            try:
                while True:
                    try:
                        status, changes, stamped = await _refresh_channel_card(db, pool, ch)
                        break
                    except (UsernameResolveRateLimitedError, UsernameResolveFloodWaitDeferredError) as exc:
                        # #1774: account-local username budget. Short waits retry
                        # in place; long budgets stop the run with the remaining
                        # IDs instead of failing every channel one by one.
                        # NB: this branch must precede the TelegramRateLimitedError
                        # one — floodgate 0.1.6 made UsernameResolve* subclasses of
                        # TelegramRateLimitedError (#11), so a later narrow branch
                        # would never fire.
                        delay = (exc.retry_after_sec if isinstance(exc, UsernameResolveRateLimitedError)
                                 else exc.wait_seconds)
                        if delay > TRANSIENT_FLOOD_WAIT_MAX_SEC:
                            raise _stop_with_unprocessed(index, f"{ch.channel_id} — {error_text(exc)}") from exc
                        print(f"WAIT: {ch.channel_id} — username resolve budget; retry in {delay:.1f}s", flush=True)
                        await asyncio.sleep(delay + 1)
                    except TelegramRateLimitedError as exc:
                        delay = max(0.1, exc.retry_after_sec)
                        print(f"WAIT: {ch.channel_id} — local {exc.category}; retry in {delay:.1f}s", flush=True)
                        await asyncio.sleep(delay)
                    except (HandledFloodWaitError, AllCollectionClientsFloodedError) as exc:
                        delay = exc.info.wait_seconds if isinstance(exc, HandledFloodWaitError) else exc.retry_after_sec
                        wait_seconds = getattr(exc, "wait_seconds", delay)
                        if wait_seconds > TRANSIENT_FLOOD_WAIT_MAX_SEC:
                            raise _stop_with_unprocessed(index, f"{ch.channel_id} — {error_text(exc)}") from exc
                        print(f"WAIT: {ch.channel_id} — retry in {delay:.1f}s", flush=True)
                        await asyncio.sleep(max(0.1, delay) + 1)
            except typer.Exit:
                raise
            except Exception as e:
                logging.warning(
                    "refresh-card: failed to fetch card for %s (%s): %s",
                    ch.title,
                    ch.channel_id,
                    e,
                    exc_info=True,
                )
                print(f"FAILED: {ch.title} ({ch.channel_id}) — {error_text(e)}; row untouched", flush=True)
                failed += 1
                continue
            if status == "owner_unavailable":
                print(
                    f"SKIP (owner unavailable): {ch.title} ({ch.channel_id}) — "
                    + _skip_tail(stamped, "marked for review; row untouched"),
                    flush=True,
                )
                owner_unavailable += 1
                skipped += 1
            elif status == "unavailable":
                print(
                    f"SKIP: {ch.title} ({ch.channel_id}) — "
                    + _skip_tail(stamped, "no fresh data (gone/uncertain/transient); row untouched"),
                    flush=True,
                )
                skipped += 1
            elif status == "partial":
                print(
                    f"OK (partial): {ch.title} ({ch.channel_id}) — "
                    f"{', '.join(changes) if changes else 'no changes'}; "
                    "about/linked unavailable, kept as stored",
                    flush=True,
                )
                partial_count += 1
                updated += 1
            else:
                detail = f"changed: {', '.join(changes)}" if changes else "already current"
                print(f"OK: {ch.title} ({ch.channel_id}) — {detail}", flush=True)
                updated += 1
        print(
            f"\nUpdated: {updated} (partial: {partial_count}), "
            f"Skipped: {skipped}, Failed: {failed}\n"
            f"Owner unavailable: {owner_unavailable}"
        )
        if skipped or failed:
            # The report stays on stdout; a row the pass left untouched is a
            # not-done and fails the command (#2370). A partial card is one of
            # the updated: its confirmed fields were written.
            cli_error(
                f"{skipped + failed} of {len(channels)} channel(s) were not refreshed: "
                f"skipped {skipped}, failed {failed}; their rows are untouched."
            )
    finally:
        if pool:
            await pool.disconnect_all()
        await db.close()


# A dialog the cache types as a private chat, a bot or Saved Messages is a user,
# not a channel or a group (#2318): `channel add` refuses it (`resolve_channel` —
# a user has no title) and no pass can read its history as a channel's, so
# `channel add-bulk` tracks none of them.
_NON_CHANNEL_DIALOG_TYPES = frozenset({"dm", "bot", "saved"})


async def add_bulk_impl(config_path: str, *, phone: str, dialog_ids: str) -> None:
    """``channel add-bulk`` — add channels from an account's dialogs by id list."""
    config, db = await runtime.init_db(config_path)
    pool = None
    try:
        _, pool = await runtime.init_pool(config, db)
        if not pool.clients:
            cli_error(runtime.NO_ACCOUNTS_HINT)
        if phone not in pool.clients:
            raise_connect_deferral(pool, phone)
            cli_error(f"Account {phone} not connected.")
        parsed_ids = requested_ids([dialog_ids], cast=int, what="dialog ID")
        svc = ChannelService(db, pool, None)  # type: ignore[arg-type]
        dialogs_info = await svc.get_my_dialogs(phone)
        info_map = {d["channel_id"]: d for d in dialogs_info}
        existing = await db.get_channels()
        existing_ids = {ch.channel_id for ch in existing}
        added = skipped = failed = 0
        stats_channel_ids: list[int] = []
        def _build_dialog_channel(i, meta):
            channel = Channel(
                channel_id=int(i["channel_id"]),
                title=i["title"],
                username=i.get("username"),
                channel_type=i.get("channel_type"),
                is_active=not i.get("deactivate", False),
                filtered_origin="human" if not i.get("username") else "auto",
                created_at=i.get("created_at"),
            )
            return channel_with_meta(channel, meta)

        for did in parsed_ids:
            # The dialog cache keeps bare-positive ids: a marked ``-100<bare>`` id
            # (the form `dialogs join-status` prints) finds its row too (#2336).
            # The same type check as `_resolve_dialog_targets` (#2336): a marked
            # id whose only bare-number match is a DM, a bot, Saved Messages or
            # a legacy group names a channel the cache does not hold — that row
            # is a different peer and is never imported.
            info = info_map.get(bare_channel_id(did))
            if info is not None and marked_id_misses_cached_peer(did, info.get("channel_type")):
                info = None
            if not info:
                print(f"SKIP: {did} — not found in dialogs")
                failed += 1
                continue
            channel_type = info.get("channel_type")
            if channel_type in _NON_CHANNEL_DIALOG_TYPES:
                # In the dialogs, but not a channel or a group: nothing is
                # written and no stats task is queued for it (#2318).
                print(f"SKIP: {did} — not a channel or group ({channel_type})")
                skipped += 1
                continue
            channel = await _persist_new_channel(
                db, pool, info, existing_ids, stats_channel_ids, _build_dialog_channel
            )
            if channel is None:
                print(f"SKIP: {did} — already exists ({info.get('title', '')})")
                skipped += 1
                continue
            status = f"WARN ({channel_type})" if info.get("deactivate") else "OK"
            print(f"{status}: {info.get('title', did)} ({info['channel_id']})")
            added += 1
        await enqueue_stats_for_new_channels(
            db.create_stats_task,
            stats_channel_ids,
            context="cli channel add-bulk",
        )
        print(f"\nAdded: {added}, Skipped: {skipped}, Failed: {failed}")
        if failed:
            # The table stays on stdout; the ids that added nothing fail the command (#1965).
            cli_error(
                f"{failed} of {len(parsed_ids)} dialog id(s) are not in this account's dialogs."
            )
    finally:
        if pool:
            await pool.disconnect_all()
        await db.close()


async def list_for_import_impl(config_path: str, *, as_json: bool) -> None:
    """``channel list-for-import`` — dialogs with an already-added flag."""
    config, db = await runtime.init_db(config_path)
    pool = None
    try:
        _, pool = await runtime.init_pool(config, db)
        svc = ChannelService(db, pool, None)  # type: ignore[arg-type]
        dialogs = await svc.get_dialogs_with_added_flags()
        if not dialogs:
            # The list is the dialog cache, not a live read (#1923): empty means
            # the cache was never built, not that the accounts have no dialogs
            # (#1977). A JSON reader still gets its array.
            if as_json:
                print("[]")
            # `dialogs refresh` builds one account (`--phone` defaults to the
            # primary one) and nothing refreshes every account at once.
            cli_error(
                "No cached dialogs: the dialog cache was never built. "
                "Build it with `dialogs refresh --phone PHONE` for each account (phones: `account list`)."
            )
        if as_json:
            import json as _json

            print(_json.dumps(dialogs, ensure_ascii=False, default=str))
            return
        fmt = "{:<15} {:<35} {:<20} {:<8} {:<12}"
        print(fmt.format("Channel ID", "Title", "Username", "Added", "Type"))
        print("-" * 92)
        for d in dialogs:
            print(
                fmt.format(
                    str(d.get("channel_id", "—")),
                    str(d.get("title") or "—")[:35],
                    str(d.get("username") or "—")[:20],
                    "Yes" if d.get("already_added") else "No",
                    str(d.get("channel_type") or "—")[:12],
                )
            )
    finally:
        if pool:
            await pool.disconnect_all()
        await db.close()


async def candidates_impl(
    config_path: str, *, as_json: bool = False, limit: int = 50, query: str = ""
) -> None:
    """``channel candidates`` — search-discovered channels awaiting approval.

    Premium search (``search --mode telegram``) caches discovered channels as
    pending rows of the approval queue (#1313) and tags their cached messages
    with the query that found them; this read-only listing surfaces those
    candidates so a human can pick which ones to approve with ``channel
    toggle``. The INNER JOIN on tagged messages is the origin marker — a
    pending channel without premium-search messages is not a search candidate.

    *query* filters by case-insensitive substring on title/username BEFORE the
    limit is applied (#1753): without it, fresh one-post candidates get pushed
    out of ``--limit`` by old high-volume channels.
    """
    limit = positive_count(limit, "--limit")
    _, db = await runtime.init_db(config_path)
    try:
        rows = await db.execute_fetchall(
            """SELECT c.channel_id, c.title, c.username,
                      COUNT(m.id) AS n_msgs,
                      MAX(m.date) AS last_seen
               FROM channels c
               JOIN messages m
                 ON m.channel_id = c.channel_id
                AND m.premium_search_query IS NOT NULL
               WHERE c.approval_state = 'pending' AND c.is_filtered = 0
               GROUP BY c.channel_id
               ORDER BY n_msgs DESC, c.channel_id DESC""",
        )
        if query:
            needle = query.lower()
            rows = [
                row
                for row in rows
                if needle in (row["title"] or "").lower()
                or needle in (row["username"] or "").lower()
            ]
        rows = rows[:limit]
        if not rows:
            print("[]" if as_json else "No search-discovered candidate channels.")
            return
        # Exact query list per channel — GROUP_CONCAT can't carry a custom
        # separator with DISTINCT, and a comma inside a typed search query
        # must not split into two bogus entries.
        channel_ids = [row["channel_id"] for row in rows]
        placeholders = ",".join("?" * len(channel_ids))
        qrows = await db.execute_fetchall(
            f"""SELECT DISTINCT channel_id, premium_search_query
                FROM messages
                WHERE premium_search_query IS NOT NULL
                  AND channel_id IN ({placeholders})""",
            tuple(channel_ids),
        )
        queries_by_channel: dict[int, list[str]] = {}
        for qrow in qrows:
            queries_by_channel.setdefault(qrow["channel_id"], []).append(
                qrow["premium_search_query"]
            )
        if as_json:
            payload = [
                {
                    "channel_id": row["channel_id"],
                    "title": row["title"],
                    "username": row["username"],
                    "messages": row["n_msgs"],
                    "queries": queries_by_channel.get(row["channel_id"], []),
                    "last_seen": row["last_seen"],
                }
                for row in rows
            ]
            print(safe_json_dumps(payload))
            return
        fmt = "{:<15} {:<35} {:<22} {:<6} {:<8} {:<21} {:<30}"
        print(fmt.format("Channel ID", "Title", "Username", "Msgs", "Queries", "Last seen", "Query list"))
        print("-" * 140)
        for row in rows:
            queries = queries_by_channel.get(row["channel_id"], [])
            print(
                fmt.format(
                    str(row["channel_id"]),
                    (row["title"] or "—")[:35],
                    ("@" + row["username"]) if row["username"] else "—",
                    row["n_msgs"],
                    len(queries),
                    (row["last_seen"] or "—")[:19],
                    ", ".join(queries)[:30],
                )
            )
    finally:
        await db.close()


def _probe_refusal(as_json: bool, identifier: str, channel_id: int | None, message: str) -> NoReturn:
    """A failed ``channel probe``: one JSON object on stdout under ``--json``, else one
    stderr line — exit 1 either way (#2326).

    The object names the identifier as given, the ``channel_id`` when one is known
    (a stored row the number named, or the channel the resolve answered — a
    private one included) and the ``error`` reason, and carries nothing else — a
    caller parses it where a raw traceback over an empty stdout used to land.
    The text form is the way ``channel add`` refuses: ``cli_error``.
    """
    if as_json:
        payload: dict = {"identifier": identifier}
        if channel_id is not None:
            payload["channel_id"] = channel_id
        payload["error"] = message
        print(safe_json_dumps(payload, indent=2))
        raise typer.Exit(1)
    cli_error(message)


async def _probe_card(session, client, pool, phone, entity, *, limit: int) -> tuple[int | None, list]:
    """The live part of ``channel probe``: the subscriber count and the last ``limit`` posts."""
    full = await run_with_flood_wait(
        session.fetch_full_channel(entity),
        operation="channel_probe_full",
        phone=phone,
        pool=pool,
        timeout=30.0,
    )
    participants = full.full_chat.participants_count if full and full.full_chat else None

    collected: list = []

    async def _read() -> None:
        async for msg in client.iter_messages(entity, limit=limit):
            collected.append(msg)

    await run_with_flood_wait(
        _read(), operation="channel_probe_read", phone=phone, pool=pool
    )
    return participants, collected


async def _probe_entity(pool, client, phone, peer, identifier: str, channel_id, as_json: bool):
    """Resolve ``identifier``'s peer and answer the entity a card can be read from,
    with the channel it names: the stored row's id, else the resolved one's.

    The id is taken here, right after the resolve, so the card and every refusal
    after it name the channel — a private channel the resolve forbids included.

    A failed resolve, a flood refusal, or an entity that is not a channel — a
    user, a bot, a private channel this account cannot read — is the command's
    refusal (#2326), raised from here; nothing is read from the entity then.
    """
    try:
        entity = await pool.resolve_entity_with_warm(
            client, phone, peer, operation="channel_probe_resolve"
        )
    except (HandledFloodWaitError, TelegramRateLimitedError) as exc:
        # A refusal is not a miss (#2150): a local gate or Telegram's own
        # wait stopped the lookup — a reason with a deadline.
        _probe_refusal(as_json, identifier, channel_id, probe_card_refusal(exc))
    except Exception as exc:
        _probe_refusal(
            as_json, identifier, channel_id,
            f"Could not resolve channel {identifier}: {error_text(exc)}",
        )
    if channel_id is None:
        # Known from the resolve on, whatever the card read answers; a user or
        # a bot names no channel.
        channel_id = probe_peer_id(entity)
    not_channel = probe_peer_refusal(entity)
    if not_channel is not None:
        # The way `channel add` refuses one — before any request leaves.
        _probe_refusal(as_json, identifier, channel_id, f"{identifier}: {not_channel}")
    return entity, channel_id


async def probe_impl(
    config_path: str, *, identifier: str, limit: int = 300, as_json: bool = False
) -> None:
    """``channel probe`` — quality card from a LIVE sample, without adding the channel.

    Reads the last ``limit`` posts straight from Telegram (no channels/messages
    rows are written), fetches the subscriber count via GetFullChannelRequest,
    and runs the analyzer's own thresholds over the sample
    (``tg_agent/filters/probe.py``). Metrics that need collected history
    (cross-channel spam, subscriber/message ratio) are reported as not checked.
    ``--json`` names what it probed (#2360): ``channel_id`` is the resolved
    entity's id, beside ``identifier`` as it was typed.
    """
    limit = positive_count(limit, "--limit")
    config, db = await runtime.init_db(config_path)
    pool = None
    # None until a stored row or the resolve names a channel.
    channel_id: int | None = None
    try:
        # A number naming a stored channel row — its pk, or its channel id in
        # either spelling — is that channel (#2359): the card is read from the
        # row's peer, never from a bare user id built from the number, and the
        # report names that channel (#2326). A number naming no row stays a
        # dialog id; a name resolves live. Read before any request leaves, so
        # a refusal — the account lease's included — can name the channel the
        # number meant.
        channels = await db.get_channels()
        peer = stored_channel_peer(channels, identifier)
        local = resolve_channel(channels, identifier) if peer is not None else None
        channel_id = local.channel_id if local is not None else None
        if peer is None:
            peer = int(identifier) if identifier.lstrip("-").isdigit() else identifier
        _, pool = await runtime.init_pool(config, db)
        if not pool.clients:
            cli_error(runtime.NO_ACCOUNTS_HINT)
        phone = await resolve_default_phone(db, connected=set(pool.clients))
        if phone is None:
            cli_error(runtime.NO_ACCOUNTS_HINT)
        result = await pool.get_native_client_by_phone(phone)
        if result is None:
            cli_error(f"Client for {phone} unavailable (flood-wait or not connected).")
        client, _ = result
        entity, channel_id = await _probe_entity(pool, client, phone, peer, identifier, channel_id, as_json)
        session = adapt_transport_session(
            client, disconnect_on_close=False, phone=phone, pool=pool
        )
        try:
            participants, collected = await _probe_card(session, client, pool, phone, entity, limit=limit)
        except Exception as exc:
            # main() renders only a few classes cleanly: anything else that
            # escapes here is a raw traceback over an empty --json stdout.
            _probe_refusal(as_json, identifier, channel_id, probe_card_refusal(exc))
        snapshots = [
            ProbeMessage(
                text=msg.text,
                views=msg.views,
                is_forward=bool(msg.fwd_from),
                urls=tuple(
                    url
                    for url in (getattr(e, "url", None) for e in (msg.entities or ()))
                    if url
                ),
            )
            for msg in collected
        ]
        username = getattr(entity, "username", None)
        title = getattr(entity, "title", None) or identifier
        is_broadcast = bool(getattr(entity, "broadcast", False))
        raw_min_subs = await db.get_setting("min_subscribers_filter")
        try:
            min_subscribers = int(raw_min_subs) if raw_min_subs else None
        except (TypeError, ValueError):
            min_subscribers = None

        card = probe_channel_snapshots(
            snapshots,
            participants_count=participants,
            username=username,
            min_subscribers=min_subscribers,
            # Chat small groups have no .broadcast attr → chat, like the analyzer.
            is_broadcast=is_broadcast,
        )
        if as_json:
            print(
                safe_json_dumps(
                    {
                        "identifier": identifier,
                        # The id of what was probed (#2326, #2360): the stored row's
                        # channel id for a number that names one, else the resolved
                        # entity's id — the form `channel list` prints.
                        "channel_id": channel_id,
                        "title": title,
                        "username": username,
                        "participants_count": participants,
                        "sample_limit": limit,
                        **card,
                    },
                    indent=2,
                )
            )
            return
        print(
            f"{title} (@{username or '—'}) — "
            f"{participants if participants is not None else '?'} subscribers, "
            f"last {card['total']} posts"
        )
        if card["insufficient"]:
            print(f"  NOTE: sample below {card['min_sample']} posts — verdicts are weak.")
        for name, flag in card["flags"].items():
            mark = "FLAG" if flag["hit"] else ("—" if flag["hit"] is not None else "n/a")
            print(f"  {name:<20} {mark:>4}  {flag['detail']}")
        print(f"  not checked (needs collected history): {', '.join(card['not_checked'])}")
        hits = [n for n, f in card["flags"].items() if f["hit"]]
        if hits:
            print(f"  flags: {', '.join(hits)}")
    except typer.Exit:
        raise
    except (HandledFloodWaitError, TelegramRateLimitedError) as exc:
        # A refusal of the account setup — the connect, the lease — is a reason
        # with a deadline too, not a success (it printed `Flood wait:` and
        # exited 0), and under --json not an empty stdout (#2326).
        _probe_refusal(as_json, identifier, channel_id, probe_card_refusal(exc))
    finally:
        if pool:
            await pool.disconnect_all()
        await db.close()


def _window_bound(value: str, zone: ZoneInfo, option: str) -> datetime:
    """One ``--date-from``/``--date-to`` edge of ``channel view-sources`` (#2453):
    a ``YYYY-MM-DD`` reads as that day's midnight in ``zone``, a naive ISO datetime
    as the zone's own time, an aware one as given — the spike is spelled in the
    zone the report prints. Anything else is a usage error, before anything opens."""
    try:
        day = parse_date_bound(value)
        return datetime(day.year, day.month, day.day, tzinfo=zone)
    except ValueError:
        pass
    try:
        moment = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        raise typer.BadParameter(
            f"invalid window bound {value!r}: expected YYYY-MM-DD or an ISO datetime",
            param_hint=option,
        ) from None
    if moment.tzinfo is None:
        return moment.replace(tzinfo=zone)
    return moment


async def view_sources_impl(
    config_path: str,
    *,
    identifier: str,
    date_from: str,
    date_to: str,
    timezone_name: str,
    lookback_hours: int,
    limit: int,
    phone: str | None,
) -> None:
    """``channel view-sources`` — the on-demand, read-only view-source export (#2453).

    One ``stats.getBroadcastStats`` for the channel's per-source view series and one
    ``stats.getMessageStats`` per candidate post (the store's posts of
    ``[window - lookback, window)``, newest first), ranked by the views each observably
    gained in the window. The report is JSON on stdout: a gain nobody vouches for is
    ``insufficient`` with a reason there, never a zero — the envelope is the answer,
    including an empty one. A refused request (a bad zone, an empty window, no account)
    is one stderr line with exit 1 and nothing on stdout.
    """
    limit = positive_count(limit, "--limit")
    try:
        zone = ZoneInfo(timezone_name)
    except ZoneInfoNotFoundError:
        cli_error(f"Unknown --timezone: {timezone_name} — expected an IANA zone name.")
    window_start = _window_bound(date_from, zone, "--date-from")
    window_end = _window_bound(date_to, zone, "--date-to")
    if window_end <= window_start:
        cli_error(f"--date-to must be after --date-from (got {date_from} … {date_to}).")

    config, db = await runtime.init_db(config_path)
    pool = None
    try:
        # A number naming a stored channel row — its pk, or its channel id in either
        # spelling — is that channel (#2359): the row's own id is what both the store
        # candidates read (#2358: the SQL sees the row's spelling) and the live stats
        # request address; a name resolves live as given.
        stored = resolve_channel(await db.get_channels(), identifier)
        chat_id = stored.channel_id if stored is not None else identifier
        _, pool = await runtime.init_pool(config, db, phones=[phone] if phone else None)
        if not pool.clients:
            cli_error(runtime.NO_ACCOUNTS_HINT)
        if phone is None:
            phone = await resolve_default_phone(db, connected=set(pool.clients))
        if phone is None:
            cli_error(runtime.NO_ACCOUNTS_HINT)
        candidates = []
        if stored is not None:
            candidates = await candidates_from_store(
                db,
                channel_id=stored.channel_id,
                window_start=window_start,
                window_end=window_end,
                lookback=timedelta(hours=lookback_hours),
                limit=limit,
            )
        report = await ViewSourceStatsService(TelegramActionService(pool)).collect_report(
            phone=phone,
            chat_id=chat_id,
            window_start=window_start,
            window_end=window_end,
            timezone=timezone_name,
            posts=candidates,
        )
        print(safe_json_dumps(report, indent=2))
    except typer.Exit:
        raise
    except (HandledFloodWaitError, TelegramRateLimitedError) as exc:
        cli_error(probe_card_refusal(exc))
    except Exception as exc:
        cli_error(f"Error collecting view sources: {error_text(exc)}")
    finally:
        if pool:
            await pool.disconnect_all()
        await db.close()


_HANDOFF_POLL_INTERVAL_SEC = 2.0
_HANDOFF_WAIT_TIMEOUT_SEC = 900.0
_TERMINAL_TASK_STATUSES = (
    CollectionTaskStatus.COMPLETED,
    CollectionTaskStatus.FAILED,
    CollectionTaskStatus.CANCELLED,
)


async def report_pending_approval(db, identifier: str) -> None:
    """If *identifier* matches a pending-approval channel, refuse: explain why it can't
    be collected and how to approve/reject it (#1701) — on stderr, with exit 1, because
    the collection did not start (#2370). Returns only when the identifier names no
    pending channel; the call sites report their own "not found" (#1933) then."""
    pending = await db.repos.channels.list_pending_approval()
    ch = resolve_channel(pending, identifier)
    if not ch:
        return
    cli_error(
        f"Channel '{identifier}' is pending approval ('{ch.title}'): approve it with "
        f"`channel toggle {identifier}`, or remove it with `channel reject {identifier}`."
    )


async def _handoff_collect_to_worker(
    db,
    *,
    identifier: str,
    full: bool,
    wait: bool,
) -> None:
    """Enqueue a channel for the running worker instead of collecting here.

    The worker picks up the pending row using its own Telegram connection.
    """
    channels = await db.get_channels()
    ch = resolve_channel(channels, identifier)
    if not ch:
        # A pending-approval row is the refusal itself (#1701): it exits 1 there.
        await report_pending_approval(db, identifier)
        cli_error(f"Channel '{identifier}' not found")

    task_id, created = await db.repos.tasks.get_or_create_collection_task(
        ch.channel_id, ch.title, channel_username=ch.username, payload={"full": full, "force": True}
    )
    if created:
        print(f"Сервер запущен: задача #{task_id} поставлена в очередь воркера ('{ch.title}').")
    else:
        print(f"Канал '{ch.title}' уже стоит в очереди или собирается — новая задача не создана.")
        if wait:
            print(f"Ожидание уже идущей задачи #{task_id}.")
    if wait:
        await _wait_for_task(db, task_id)


async def _wait_for_task(db, task_id: int) -> None:
    """Poll a queued task until it reaches a terminal status.

    The worker writes incremental progress via ``update_collection_task_progress``,
    so the count moves while collection runs. A deferred task (FloodWait) carries
    its reason in ``note``; that is surfaced rather than silently waiting.
    """
    deadline = asyncio.get_running_loop().time() + _HANDOFF_WAIT_TIMEOUT_SEC
    last_note: str | None = None

    while True:
        task = await db.get_collection_task(task_id)
        if task is None:
            cli_error(f"Задача #{task_id} исчезла из очереди.")

        if task.note and task.note != last_note:
            last_note = task.note
            print(f"  {task.note}")

        if task.status in _TERMINAL_TASK_STATUSES:
            if task.status == CollectionTaskStatus.COMPLETED:
                print(f"Собрано {task.messages_collected} сообщений.")
            elif task.status == CollectionTaskStatus.FAILED:
                # A failure without a stored reason is said to have none — not shown as "…: None".
                cli_error(
                    f"Задача #{task_id} завершилась ошибкой: {task.error or 'причина не записана'}"
                )
            else:
                cli_error(f"Задача #{task_id} отменена.")
            return

        if asyncio.get_running_loop().time() >= deadline:
            # `--wait` promised a finished collection; it did not get one (#1965).
            cli_error(
                f"Задача #{task_id} всё ещё в статусе '{task.status}' "
                f"после {int(_HANDOFF_WAIT_TIMEOUT_SEC)}с ожидания; "
                "она продолжит выполняться в воркере."
            )

        await asyncio.sleep(_HANDOFF_POLL_INTERVAL_SEC)


async def collect_impl(
    config_path: str,
    *,
    identifier: str,
    full: bool,
    wait: bool = False,
) -> None:
    """``channel collect`` — one-shot collection of a single channel.

    With a live daemon the channel goes to its collection queue (collection is
    the daemon's job, sequenced there); ``--wait`` polls the task. Without a
    daemon this process collects itself: SIGTERM and SIGHUP then stop the pass
    instead of the process (#2171), and ``--full`` continues a first collection
    an earlier run left unfinished instead of reading from the top.
    """
    config, db = await runtime.init_db(config_path)
    if worker_handoff.serve_is_running(config):
        try:
            await _handoff_collect_to_worker(db, identifier=identifier, full=full, wait=wait)
        finally:
            await db.close()
        return

    pool = None
    try:
        _, pool = await runtime.init_pool(config, db)
        if not pool.clients:
            cli_error(runtime.NO_ACCOUNTS_HINT)
        channels = await db.get_channels()
        ch = resolve_channel(channels, identifier)
        if not ch:
            # A pending-approval row is the refusal itself (#1701): it exits 1 there.
            await report_pending_approval(db, identifier)
            cli_error(f"Channel '{identifier}' not found")
        # The live queue gates a chat whose join request still waits for an admin before
        # every pass (#2154); a one-shot collect without a daemon runs the same gate
        # itself (#2187) — an approval since is journaled, a waiting one is not read.
        try:
            verdict = await follow_join_request(pool, db.repos.join_log, channel_id=ch.channel_id)
        except Exception as exc:
            cli_error(f"Не удалось проверить заявку на вступление: {error_text(exc)}")
        if verdict == "waiting":
            cli_error(
                "Заявка на вступление в этот чат ждёт одобрения администратора — сбор отложен. "
                "Повторите после одобрения; статус заявки — `dialogs join-status --refresh`."
            )
        stopped = await _unfinished_first_collection(db, ch) if full else None
        task_id = await db.create_collection_task(ch.channel_id, ch.title)
        await db.update_collection_task(task_id, CollectionTaskStatus.RUNNING)
        if stopped is not None:
            print(
                f"Task #{stopped} did not complete: continuing the channel's first collection "
                f"from message {ch.last_collected_id}"
            )
        collector = Collector(pool, db, config.scheduler)
        try:
            with stop_on_termination() as stop:
                count = await collector.collect_single_channel(
                    ch,
                    full=bool(full) and stopped is None,
                    force=True,
                    cancel_event=stop,
                    archive_until=datetime.now(timezone.utc) if stopped is not None else None,
                )
            if stop.is_set():
                raise CollectStoppedError(count)
            await db.update_collection_task(
                task_id,
                CollectionTaskStatus.COMPLETED,
                messages_collected=count,
            )
            print(f"Collected {count} messages from channel {ch.channel_id}")
        except CollectStoppedError as cut:
            # What the pass read is saved and the cursor sits past it; the tail
            # was not read.
            reason = stopped_collect_error(ch.channel_id, full=bool(full), collected=cut.collected)
            await db.update_collection_task(
                task_id, CollectionTaskStatus.FAILED, messages_collected=cut.collected, error=reason
            )
            cli_error(reason)
        except UsernameResolveFloodWaitDeferredError as exc:
            run_after = exc.next_available_at + timedelta(
                seconds=RESOLVE_USERNAME_BACKOFF_BUFFER_SEC
            )
            note = (
                "Отложено: Flood Wait на resolve_username до "
                f"{run_after.astimezone().isoformat()}"
            )
            await db.reschedule_collection_task(task_id, run_after=run_after, note=note)
            print(
                "Collection deferred: resolve_username Flood Wait "
                f"until {run_after.astimezone().isoformat()}"
            )
        except UsernameResolveRateLimitedError as exc:
            run_after = exc.run_after_with_buffer()
            note = (
                "Отложено: resolve_username rate-limited до "
                f"{run_after.astimezone().isoformat()}"
            )
            await db.reschedule_collection_task(task_id, run_after=run_after, note=note)
            print(
                "Collection deferred: resolve_username rate-limited "
                f"on {exc.phone} until {run_after.astimezone().isoformat()}"
            )
        except AllCollectionClientsFloodedError as exc:
            run_after = exc.next_available_at
            # The window and what blocks each account — the pick's own verdict
            # (#1847); the window alone named neither (#2004).
            note = (
                "Отложено: все аккаунты в Flood Wait до "
                f"{run_after.astimezone().isoformat()}"
                f"{blocked_accounts_suffix(exc.accounts)}"
            )
            await db.reschedule_collection_task(task_id, run_after=run_after, note=note)
            print(
                "Collection deferred: all accounts flood-waited until "
                f"{run_after.astimezone().isoformat()} "
                f"(retry in {exc.retry_after_sec}s)"
                f"{blocked_accounts_suffix(exc.accounts)}"
            )
        except ChannelCollectionTerminalError as exc:
            await db.update_collection_task(task_id, CollectionTaskStatus.FAILED, error=error_text(exc))
            await stamp_terminal_verdict(db, ch, exc)
            cli_error(f"Channel {ch.channel_id} cannot be collected: {error_text(exc)}")
        except CollectionStreamIdleError as exc:
            # A read the idle timeout cut short is not a completed collect: what
            # it read is saved, the tail is not (#2015). Nothing retries it in
            # this process, so the task and the command say so.
            await db.update_collection_task(
                task_id,
                CollectionTaskStatus.FAILED,
                messages_collected=exc.collected,
                error=error_text(exc),
            )
            cli_error(
                f"Channel {ch.channel_id} was not read to the end: {error_text(exc)}; "
                f"{interrupted_collect_advice(full=bool(full), collected=exc.collected)}"
            )
        except CollectionPersistenceError as exc:
            # Not a completed collect either: what the pass read is not stored
            # whole, or the cursor did not move past it (#2149). The cursor
            # sits past the stored part only, so a rerun reads the rest.
            await db.update_collection_task(
                task_id,
                CollectionTaskStatus.FAILED,
                messages_collected=exc.collected,
                error=error_text(exc),
            )
            cli_error(f"Channel {ch.channel_id} was not collected to the store: {error_text(exc)}")
        except Exception as exc:
            await db.update_collection_task(
                task_id,
                CollectionTaskStatus.FAILED,
                error=error_text(exc),
            )
            raise
    finally:
        if pool:
            await pool.disconnect_all()
        await db.close()


async def _unfinished_first_collection(db, channel: Channel) -> int | None:
    """The task of a run that left the channel's first collection unfinished (#2171).

    ``--full`` reads from the top — unless this answers with the channel's
    latest task: no stored post is dated at or after the channel's archive
    boundary (the collection has not reached it), and no collect of the
    channel has completed yet. A `--full` backfill cut short on a channel
    whose first collection is over is a backfill still, whatever its own row
    says. The run is continued from the stored cursor instead, and what it
    reads is archive still: it notifies for none of it.
    """
    if channel.last_collected_id == 0 or channel.archive_until is None:
        return None
    reached = await db.repos.messages.has_messages_since(
        channel.channel_id, channel.archive_until, up_to=channel.last_collected_id
    )
    if reached:
        return None
    # The channel's own rows, all of them: a bulk collect writes newer rows
    # for other channels.
    runs = await db.repos.tasks.fetch_channel_task_status_pairs(channel.channel_id)
    if not runs or any(status == CollectionTaskStatus.COMPLETED for _task_id, status in runs):
        return None
    return runs[0][0]


async def stamp_terminal_verdict(db, channel, exc: ChannelCollectionTerminalError) -> None:
    """Stamp the row as the collection queue does, so bulk collection defers it (#1783)."""
    if exc.code in TERMINAL_USERNAME_CODES and channel.id is not None:
        await _stamp_terminal(db, channel, exc.code)


# --------------------------------------------------------------------------- #
# argparse adapter — thin dispatch over the *_impl functions
# --------------------------------------------------------------------------- #


def run(args: argparse.Namespace) -> None:
    """Dispatch the parsed argparse Namespace to the matching channel ``*_impl``.

    Reads each flag with ``getattr`` and the parser's declared default so the
    partial Namespaces built by the command tests keep resolving (grabli #1117).
    The Typer command bodies in ``typer_commands.py`` call the ``*_impl``
    functions directly, bypassing this adapter.
    """
    action = getattr(args, "channel_action", None)
    config_path = args.config

    if action == "list":
        coro = list_impl(
            config_path,
            pending=getattr(args, "pending", False),
            all_channels=getattr(args, "all", False),
        )
    elif action == "add":
        coro = add_impl(config_path, identifier=args.identifier)
    elif action == "delete":
        coro = delete_impl(config_path, identifier=args.identifier)
    elif action == "toggle":
        coro = toggle_impl(config_path, identifier=args.identifier)
    elif action == "review-list":
        coro = review_list_impl(config_path, terminal=getattr(args, "terminal", False))
    elif action == "review-confirm":
        coro = review_confirm_impl(config_path, identifier=args.identifier)
    elif action == "review-keep":
        coro = review_keep_impl(config_path, identifier=args.identifier)
    elif action == "pending-list":
        coro = pending_list_impl(config_path)
    elif action == "reject":
        coro = reject_impl(config_path, identifier=args.identifier)
    elif action == "import":
        coro = import_impl(config_path, source=args.source)
    elif action == "stats":
        coro = stats_impl(
            config_path,
            all_channels=getattr(args, "all", False),
            identifier=getattr(args, "identifier", None),
            max_channels=getattr(args, "max_channels", None),
        )
    elif action == "refresh-types":
        coro = refresh_types_impl(config_path)
    elif action == "refresh-meta":
        coro = refresh_meta_impl(
            config_path,
            all_channels=getattr(args, "all", False),
            identifier=getattr(args, "identifier", None),
        )
    elif action == "add-bulk":
        coro = add_bulk_impl(config_path, phone=args.phone, dialog_ids=args.dialog_ids)
    elif action == "list-for-import":
        coro = list_for_import_impl(config_path, as_json=getattr(args, "json", False))
    elif action == "candidates":
        coro = candidates_impl(
            config_path,
            as_json=getattr(args, "json", False),
            limit=getattr(args, "limit", 50),
            query=getattr(args, "query", ""),
        )
    elif action == "tag":
        coro = _tag_impl(
            config_path,
            getattr(args, "tag_action", None),
            name=getattr(args, "name", None),
            pk=getattr(args, "pk", None),
            tags=getattr(args, "tags", None),
        )
    elif action == "collect":
        coro = collect_impl(
            config_path,
            identifier=args.identifier,
            full=bool(getattr(args, "full", False)),
            wait=bool(getattr(args, "wait", False)),
        )
    else:
        coro = list_impl(config_path)

    asyncio.run(coro)


# --------------------------------------------------------------------------- #
# channel → list / add / delete / toggle / collect / stats / refresh-types /
#   refresh-meta / review-list / review-confirm / review-keep / pending-list /
#   reject / import /
#   add-bulk / list-for-import / candidates / tag (NESTED depth-2: list/add/delete/set/get)
# --------------------------------------------------------------------------- #

channel_app = typer.Typer(no_args_is_help=True, help="Channel management")

# Nested depth-2 group: ``channel tag`` is its own Typer added onto the channel
# sub-app via ``add_typer`` — the exact path ``channel tag <action>`` is the
# fragile frozen invariant of Wave 4.
channel_tag_app = typer.Typer(no_args_is_help=True, help="Manage channel tags")
channel_app.add_typer(channel_tag_app, name="tag")


@channel_app.command("list")
def channel_list(
    ctx: typer.Context,
    pending: bool = typer.Option(
        False, "--pending", help="Show only channels awaiting approval (the queue)"
    ),
    all_channels: bool = typer.Option(
        False, "--all", help="Include pending channels, marked in the Approval column"
    ),
) -> None:
    """List channels (add --pending/--all to review the approval queue)."""
    apply_startup(ctx)
    run_async(list_impl(ctx.obj.config, pending=pending, all_channels=all_channels))


@channel_app.command("add", context_settings=_NEG_ID_POSITIONAL)
def channel_add(
    ctx: typer.Context,
    identifier: str = typer.Argument(..., help="Username, link, or numeric ID"),
) -> None:
    """Add a channel."""
    apply_startup(ctx)
    run_async(add_impl(ctx.obj.config, identifier=identifier))


@channel_app.command("delete", context_settings=_NEG_ID_POSITIONAL)
def channel_delete(
    ctx: typer.Context,
    identifier: str = typer.Argument(..., help="Channel pk, channel_id, or @username"),
) -> None:
    """Delete a channel."""
    apply_startup(ctx)
    run_async(delete_impl(ctx.obj.config, identifier=identifier))


@channel_app.command("toggle", context_settings=_NEG_ID_POSITIONAL)
def channel_toggle(
    ctx: typer.Context,
    identifier: str = typer.Argument(..., help="Channel pk, channel_id, or @username"),
) -> None:
    """Toggle channel active state.

    Also manages the approval queue: a pending-approval channel is approved by
    this command (instead of toggled), so `channel toggle <id>` is how a
    discovery/search candidate enters collection. See also `channel
    pending-list` and `channel reject`.
    """
    apply_startup(ctx)
    run_async(toggle_impl(ctx.obj.config, identifier=identifier))


@channel_app.command("collect", context_settings=_NEG_ID_POSITIONAL)
def channel_collect(
    ctx: typer.Context,
    identifier: str = typer.Argument(..., help="Channel pk, channel_id, or @username"),
    full: bool = typer.Option(False, "--full", help="Explicitly backfill the full channel history"),
    wait: bool = typer.Option(
        False, "--wait", help="When handed to the worker, poll until the task finishes"
    ),
) -> None:
    """Collect a single channel one-shot.

    Hands the channel to the running daemon's collection queue when one is live.
    """
    apply_startup(ctx)
    run_async(collect_impl(ctx.obj.config, identifier=identifier, full=full, wait=wait))


@channel_app.command("stats", context_settings=_NEG_ID_POSITIONAL)
def channel_stats(
    ctx: typer.Context,
    identifier: str | None = typer.Argument(None, help="Channel pk, channel_id, or @username"),
    all_channels: bool = typer.Option(False, "--all", help="Collect stats for all active channels"),
    max_channels: int | None = typer.Option(
        None, "--max-channels", help="Maximum active channels to process in this bounded stats-all run"
    ),
) -> None:
    """Collect channel stats."""
    apply_startup(ctx)
    run_async(
        stats_impl(
            ctx.obj.config, all_channels=all_channels, identifier=identifier, max_channels=max_channels
        )
    )


@channel_app.command("refresh-types")
def channel_refresh_types(ctx: typer.Context) -> None:
    """Re-resolve channel types for all active channels."""
    apply_startup(ctx)
    run_async(refresh_types_impl(ctx.obj.config))


@channel_app.command("refresh-meta", context_settings=_NEG_ID_POSITIONAL)
def channel_refresh_meta(
    ctx: typer.Context,
    identifier: str | None = typer.Argument(None, help="Channel pk, channel_id, or @username (omit for all)"),
    all_channels: bool = typer.Option(False, "--all", help="Refresh metadata for all active channels"),
) -> None:
    """Refresh channel metadata."""
    apply_startup(ctx)
    run_async(
        refresh_meta_impl(ctx.obj.config, all_channels=all_channels, identifier=identifier)
    )


@channel_app.command("refresh-card", context_settings=_NEG_ID_POSITIONAL)
def channel_refresh_card(
    ctx: typer.Context,
    identifier: str | None = typer.Argument(None, help="Channel pk, channel_id, or @username (omit for all)"),
    all_channels: bool = typer.Option(False, "--all", help="Refresh metadata for all active channels"),
) -> None:
    """Refresh all open channel metadata from Telegram (title, username, about, type, linked chat, comments)."""
    apply_startup(ctx)
    run_async(
        refresh_card_impl(ctx.obj.config, all_channels=all_channels, identifier=identifier)
    )


@channel_app.command("view-sources", context_settings=_NEG_ID_POSITIONAL)
def channel_view_sources(
    ctx: typer.Context,
    identifier: str = typer.Argument(..., help="Channel pk, channel_id, or @username"),
    date_from: str = typer.Option(
        ..., "--date-from", help="Window start: YYYY-MM-DD or ISO datetime, in --timezone"
    ),
    date_to: str = typer.Option(
        ..., "--date-to", help="Window end, exclusive: YYYY-MM-DD or ISO datetime, in --timezone"
    ),
    timezone_name: str = typer.Option(
        "UTC", "--timezone", help="IANA zone the window is spelled in and the report prints"
    ),
    lookback_hours: int = typer.Option(
        24,
        "--lookback-hours",
        min=0,
        max=MAX_ANALYTICS_DAYS * 24,
        help="Candidate lookback before the window start, in hours",
    ),
    limit: int = typer.Option(
        MAX_MESSAGE_STATS_POSTS,
        "--limit",
        min=1,
        max=MAX_MESSAGE_STATS_POSTS,
        help="Candidate posts to fetch stats for (newest first)",
    ),
    phone: str | None = typer.Option(
        None, "--phone", help="Account to read the stats with (an admin of the channel)"
    ),
) -> None:
    """Export the channel's traffic sources and per-post view trends (#2453).

    Read-only live stats under an admin account: channel source series
    (Newsfeed, Search, …) apart from the candidate posts, each ranked by the
    views it observably gained in the window. JSON on stdout.
    """
    apply_startup(ctx)
    run_async(
        view_sources_impl(
            ctx.obj.config,
            identifier=identifier,
            date_from=date_from,
            date_to=date_to,
            timezone_name=timezone_name,
            lookback_hours=lookback_hours,
            limit=limit,
            phone=phone,
        )
    )


@channel_app.command("review-list")
def channel_review_list(
    ctx: typer.Context,
    terminal: bool = typer.Option(
        False,
        "--terminal",
        help="List channels stamped with a terminal username failure (#1783) "
        "instead of the review quarantine",
    ),
) -> None:
    """List channels quarantined for review (or --terminal username failures)."""
    apply_startup(ctx)
    run_async(review_list_impl(ctx.obj.config, terminal=terminal))


@channel_app.command("review-confirm", context_settings=_NEG_ID_POSITIONAL)
def channel_review_confirm(
    ctx: typer.Context,
    identifier: str = typer.Argument(..., help="Channel pk, channel_id, or @username"),
) -> None:
    """Confirm a quarantined channel is dead and deactivate it."""
    apply_startup(ctx)
    run_async(review_confirm_impl(ctx.obj.config, identifier=identifier))


@channel_app.command("review-keep", context_settings=_NEG_ID_POSITIONAL)
def channel_review_keep(
    ctx: typer.Context,
    identifier: str = typer.Argument(..., help="Channel pk, channel_id, or @username"),
) -> None:
    """Clear a channel's review flag and keep it active."""
    apply_startup(ctx)
    run_async(review_keep_impl(ctx.obj.config, identifier=identifier))


@channel_app.command("pending-list")
def channel_pending_list(ctx: typer.Context) -> None:
    """List channels awaiting approval (#1314)."""
    apply_startup(ctx)
    run_async(pending_list_impl(ctx.obj.config))


@channel_app.command("reject", context_settings=_NEG_ID_POSITIONAL)
def channel_reject(
    ctx: typer.Context,
    identifier: str = typer.Argument(..., help="Channel pk, channel_id, or @username"),
) -> None:
    """Reject a channel from the approval queue (deletes the pending row)."""
    apply_startup(ctx)
    run_async(reject_impl(ctx.obj.config, identifier=identifier))


@channel_app.command("import", context_settings=_NEG_ID_POSITIONAL)
def channel_import(
    ctx: typer.Context,
    source: str = typer.Argument(..., help="Path to .txt/.csv file, or comma-separated identifiers"),
) -> None:
    """Bulk-import channels from a file or identifier list."""
    # SOURCE is dual-mode: a caller-relative file anchors to the invocation
    # directory (pre-chdir, #1959); an identifier list passes through as-is.
    if Path(source).exists():
        source = caller_path(source)
    apply_startup(ctx)
    run_async(import_impl(ctx.obj.config, source=source))


@channel_app.command("add-bulk")
def channel_add_bulk(
    ctx: typer.Context,
    phone: str = typer.Option(..., "--phone", help="Account phone"),
    dialog_ids: str = typer.Option(
        ..., "--dialog-ids", help="Comma-separated dialog ids to add as channels (bare or marked -100…)"
    ),
) -> None:
    """Add channels from an account's dialogs by id list."""
    apply_startup(ctx)
    run_async(add_bulk_impl(ctx.obj.config, phone=phone, dialog_ids=dialog_ids))


@channel_app.command("list-for-import")
def channel_list_for_import(
    ctx: typer.Context,
    as_json: bool = typer.Option(False, "--json", help="Output as JSON instead of a table"),
) -> None:
    """List dialogs with an already-added flag."""
    apply_startup(ctx)
    run_async(list_for_import_impl(ctx.obj.config, as_json=as_json))


@channel_app.command("candidates")
def channel_candidates(
    ctx: typer.Context,
    as_json: bool = typer.Option(False, "--json", help="Output as JSON instead of a table"),
    limit: int = typer.Option(50, "--limit", min=1, help="Max candidates to show"),
    query: str = typer.Option(
        "", "--query", help="Case-insensitive substring filter on title/username (applied before --limit)"
    ),
) -> None:
    """List search-discovered channels awaiting activation (see ``channel toggle``)."""
    apply_startup(ctx)
    run_async(candidates_impl(ctx.obj.config, as_json=as_json, limit=limit, query=query))


@channel_app.command("probe", context_settings=_NEG_ID_POSITIONAL)
def channel_probe(
    ctx: typer.Context,
    identifier: str = typer.Argument(
        ..., help="Channel @username, t.me link, or numeric ID (a tracked channel's pk included)"
    ),
    limit: int = typer.Option(
        300, "--limit", min=1, help="How many recent posts to sample (default: 300)"
    ),
    as_json: bool = typer.Option(
        False, "--json", help="Output as JSON (a refusal is a JSON object with an error key, exit 1)"
    ),
) -> None:
    """Quality card from a LIVE sample — without adding the channel to the DB."""
    apply_startup(ctx)
    run_async(probe_impl(ctx.obj.config, identifier=identifier, limit=limit, as_json=as_json))


# ---- nested: channel tag <action> ---------------------------------------- #


@channel_tag_app.command("list")
def channel_tag_list(ctx: typer.Context) -> None:
    """List all channel tags."""
    apply_startup(ctx)
    run_async(_tag_impl(ctx.obj.config, "list"))


@channel_tag_app.command("add")
def channel_tag_add(
    ctx: typer.Context,
    name: str = typer.Argument(..., help="Tag name"),
) -> None:
    """Create a channel tag."""
    apply_startup(ctx)
    run_async(_tag_impl(ctx.obj.config, "add", name=name))


@channel_tag_app.command("delete")
def channel_tag_delete(
    ctx: typer.Context,
    name: str = typer.Argument(..., help="Tag name"),
) -> None:
    """Delete a channel tag."""
    apply_startup(ctx)
    run_async(_tag_impl(ctx.obj.config, "delete", name=name))


@channel_tag_app.command("set")
def channel_tag_set(
    ctx: typer.Context,
    pk: int = typer.Argument(..., help="Channel primary key"),
    tags: str = typer.Argument(..., help="Comma-separated tag names"),
) -> None:
    """Replace a channel's tags."""
    apply_startup(ctx)
    run_async(_tag_impl(ctx.obj.config, "set", pk=pk, tags=tags))


@channel_tag_app.command("get")
def channel_tag_get(
    ctx: typer.Context,
    pk: int = typer.Argument(..., help="Channel primary key"),
) -> None:
    """Show a channel's tags."""
    apply_startup(ctx)
    run_async(_tag_impl(ctx.obj.config, "get", pk=pk))
