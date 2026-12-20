from __future__ import annotations

import argparse
import asyncio
import csv
import io
import json
import sys
from datetime import datetime, timezone
from email.utils import format_datetime
from pathlib import Path
from typing import Literal, cast

import typer

from tg_agent.cli import runtime
from tg_agent.cli.commands.common import (
    ExportFormat,
    apply_startup,
    caller_path,
    cli_error,
    positive_count,
    resolve_date_bounds,
    run_async,
    stored_channel_id,
    warn_truncated_page,
)
from tg_agent.utils.errors import error_text
from tg_agent.utils.files import DirectoryHeldError, replace_files
from tg_agent.utils.text_safety import csv_safe_cell, escape_xml_text

ExportMediaFormat = Literal["json", "html", "both"]

#: The most messages one flat export reads. A larger ``--limit`` is clamped to
#: it — announced, not applied silently (#2345).
EXPORT_MAX_LIMIT = 10000


def _rfc822(dt: datetime | None) -> str:
    if dt is None:
        return format_datetime(datetime.now(timezone.utc))
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return format_datetime(dt)


async def export_impl(
    config_path: str,
    *,
    fmt: str,
    channel_id: int | None = None,
    limit: int = 200,
    output: str | None = None,
) -> None:
    """Export messages from the local DB as ``fmt`` (json/csv/rss)."""
    capped_limit = min(positive_count(limit, "--limit"), 10000)
    _, db = await runtime.init_db(config_path)
    try:
        include_filtered = False
        if channel_id is not None:
            # An export that names a channel is a read of that channel: the filter
            # flag hides it from the cross-channel export, not from its own history
            # (#2375, the #1917 rule of `messages read`). Either id form names it,
            # and one that names no stored channel is refused as `export telegram`
            # refuses it (#2018) — before anything is read or written. The row's
            # own id is what goes on: the SQL behind the lookup matches its
            # spelling (#2358).
            stored_id = await stored_channel_id(db, channel_id)
            if stored_id is None:
                cli_error(f"Error: channel {channel_id} not found.")
            channel_id = stored_id
            include_filtered = True

        if limit > EXPORT_MAX_LIMIT:
            # #2345: the clamp is said, not applied silently.
            print(
                f"Warning: --limit {limit} is above the export maximum; {EXPORT_MAX_LIMIT} was used.",
                file=sys.stderr,
            )
        capped_limit = max(1, min(limit, EXPORT_MAX_LIMIT))

        page = await db.search_messages(
            channel_id=channel_id,
            limit=capped_limit,
            include_filtered=include_filtered,
        )
        messages = page.messages
        if not messages:
            # #2018: a known empty selection keeps its "No messages found." notice
            # on stderr when it prints to stdout, and with --output it becomes an
            # empty export, so the file always mirrors the run that reported success.
            if not output:
                print("No messages found.", file=sys.stderr)
                return

        if fmt == "json":
            content = _export_json(messages)
        elif fmt == "csv":
            content = _export_csv(messages)
        elif fmt == "rss":
            content = _export_rss(messages)
        else:
            cli_error(f"Unknown format: {fmt}")

        written, left_out = _written_records(fmt, messages)
        if output:
            target = Path(output)
            # A missing directory is named as such (#2351): the write itself
            # would answer with the name of the temporary file it stages. The
            # database is closed on the way out, as after every refusal here.
            if not target.parent.is_dir():
                cli_error(f"Error: cannot write {output}: directory {target.parent} does not exist.")
            try:
                replace_files(target.parent, [(target.name, content)])
            except OSError as exc:
                # An unwritable directory, a directory where the file must
                # land, another export still writing here: one line, not a
                # traceback (#2351).
                cli_error(f"Error: cannot write {output}: {exc.strerror or error_text(exc)}")
            print(f"Exported {written} messages to {output}", file=sys.stderr)
        else:
            print(content, end="")
        if left_out:
            print(
                f"Warning: {left_out} of {len(messages)} messages without text were left out of the feed.",
                file=sys.stderr,
            )
        if page.has_more:
            # The page was cut by --limit and the format cannot say it (#2345).
            warn_truncated_page(
                limit=capped_limit,
                shown=written,
                bound=page.total,
                cap=EXPORT_MAX_LIMIT,
                what="export",
            )
    finally:
        await db.close()


def _refuse_media_options_without_media(wait: bool, max_file_size: int | None) -> None:
    """Refuse ``--wait`` / ``--max-file-size`` on an export without ``--with-media`` (#2348).

    Both are read by the media export alone (``_enqueue_media_export``); the
    offline export ignores them. Called before the store is opened, so a
    command whose flags do not hold reads, writes and queues nothing — the
    shape of ``_refuse_db_only_filters_live`` (#2252).
    """
    ignored = [
        flag
        for flag, given in (("--wait", wait), ("--max-file-size", max_file_size is not None))
        if given
    ]
    if ignored:
        cli_error(
            f"Media-export options: {' '.join(ignored)} — read only with --with-media "
            "(the offline export downloads nothing). Add --with-media or drop them."
        )


async def telegram_impl(
    config_path: str,
    *,
    channel_id: int | None = None,
    export_format: str = "json",
    with_media: bool = False,
    wait: bool = False,
    max_file_size: int | None = None,
    date_from: str | None = None,
    date_to: str | None = None,
    limit: int = 5000,
    output: str | None = None,
) -> None:
    """Export a channel in Telegram-Desktop-compatible JSON/HTML tree form."""
    from tg_agent.services.export_service import run_offline_export

    limit = positive_count(limit, "--limit")
    # The guard is for the export without --with-media (#2348): a media export
    # is exactly where both options are read.
    if not with_media:
        _refuse_media_options_without_media(wait, max_file_size)
    _, db = await runtime.init_db(config_path)
    try:
        if not channel_id:
            cli_error("Error: --channel-id is required for telegram export.")
        # Either spelling names the row; the export runs by the row's own id (#2358).
        # #2018: an unknown channel is refused here, before a task is queued, so every
        # form of the command reports it the same way.
        stored = await stored_channel_id(db, int(channel_id))
        if stored is None:
            cli_error(f"Error: channel {channel_id} not found.")
        channel_id = stored

        if with_media:
            # Media download needs the live worker (owns the ClientPool); enqueue an
            # EXPORT task and optionally wait for it.
            await _enqueue_media_export(
                db,
                channel_id=channel_id,
                export_format=export_format,
                max_file_size=max_file_size,
                date_from=date_from,
                date_to=date_to,
                limit=limit,
                output=output,
                wait=wait,
            )
            return

        try:
            summary = await run_offline_export(
                db,
                channel_id,
                fmt=export_format,
                date_from=date_from,
                date_to=date_to,
                limit=int(limit),
                out_dir=output,
            )
        except DirectoryHeldError as exc:
            # Another export is still publishing into this directory (#2092):
            # a reason, not a crash.
            cli_error(f"Error: {error_text(exc)}")
        assert summary is not None  # the channel was found above; None means unknown
        print(
            f"Exported {summary.message_count} messages to {summary.out_dir} "
            f"(files: {', '.join(summary.files)}; media skipped: {summary.media_skipped})",
            file=sys.stderr,
        )
        if summary.truncated:
            print(
                f"Warning: channel has more than {limit} messages; exported the oldest "
                f"{summary.message_count} (raise --limit to include more).",
                file=sys.stderr,
            )
    finally:
        await db.close()


async def _enqueue_media_export(
    db,
    *,
    channel_id: int,
    export_format: str,
    max_file_size: int | None,
    date_from: str | None,
    date_to: str | None,
    limit: int,
    output: str | None,
    wait: bool,
) -> None:
    from tg_agent.models import CollectionTaskType, ExportTaskPayload

    # The task runs in the worker, whose cwd is not the caller's: pin a relative
    # --output to this process before the path crosses the boundary (#2068).
    out_dir = await asyncio.to_thread(lambda: str(Path(output).resolve())) if output else None

    payload = ExportTaskPayload(
        channel_id=channel_id,
        fmt=cast(ExportMediaFormat, export_format),
        with_media=True,
        max_file_size_mb=max_file_size,
        date_from=date_from,
        date_to=date_to,
        limit=int(limit),
        out_dir=out_dir,
        requested_by="cli",
    )
    task_id = await db.repos.tasks.create_generic_task(
        CollectionTaskType.EXPORT, title=f"export channel {channel_id} (media)", payload=payload
    )
    print(
        f"Enqueued media export task #{task_id}; the worker will download media and build the tree.",
        file=sys.stderr,
    )
    if wait:
        await _poll_export_task(db, task_id)


async def _poll_export_task(db, task_id: int, *, timeout: float = 600.0, interval: float = 2.0) -> None:
    from tg_agent.models import CollectionTaskStatus

    terminal = {CollectionTaskStatus.COMPLETED, CollectionTaskStatus.FAILED, CollectionTaskStatus.CANCELLED}
    waited = 0.0
    while waited < timeout:
        task = await db.repos.tasks.get_collection_task(task_id)
        if task and task.status in terminal:
            if task.status == CollectionTaskStatus.COMPLETED:
                print(f"Export task #{task_id} completed: {task.note or ''}", file=sys.stderr)
                return
            detail = task.error or task.note or ""
            print(f"Export task #{task_id} {task.status.value}: {detail}", file=sys.stderr)
            # Non-zero exit so scripts using --wait can detect failure (#939 review).
            sys.exit(1)
        await asyncio.sleep(interval)
        waited += interval
    print(
        f"Export task #{task_id} still pending after {int(timeout)}s — is the worker running?",
        file=sys.stderr,
    )
    # Distinct exit code so scripts can tell a timeout apart from a task failure
    # (exit 1) and from success (exit 0) — #939 review.
    sys.exit(2)


def _export_json(messages) -> str:
    """Flat JSON export: ``id`` is the Telegram message id, ``row_id`` the store key (#2320).

    ``media_type`` (#2361) is the stored media class — ``photo``, ``video``,
    ``document`` … ; ``None`` for a text post — the last field.
    """
    items = []
    for msg in messages:
        items.append({
            "id": msg.message_id,
            "channel_id": msg.channel_id,
            "message_id": msg.message_id,
            "date": str(msg.date) if msg.date else None,
            "text": msg.text,
            "views": msg.views,
            "forwards": msg.forwards,
            "row_id": msg.id,
            "media_type": msg.media_type,
        })
    return json.dumps(items, ensure_ascii=False, indent=2)


def _export_csv(messages) -> str:
    """Flat CSV export: ``id`` is the Telegram message id, ``row_id`` the store key (#2320).

    ``media_type`` (#2361) is the last column; a text post leaves its cell empty.
    """
    buf = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow(
        ["id", "channel_id", "message_id", "date", "text", "views", "forwards", "row_id", "media_type"]
    )
    for msg in messages:
        writer.writerow([
            msg.message_id, msg.channel_id, msg.message_id,
            str(msg.date) if msg.date else "",
            csv_safe_cell(msg.text or ""),
            msg.views, msg.forwards,
            msg.id,
            msg.media_type or "",
        ])
    return buf.getvalue()


def _rss_text(msg) -> str:
    """The text an RSS item is built from — empty for a record the feed leaves out."""
    return (msg.text or "").strip()


def _written_records(fmt: str, messages) -> tuple[int, int]:
    """How many records the export carries, and how many the format leaves out (#2345).

    The RSS feed is built from text alone: a record without text is no item,
    and the summary says so instead of counting the page it was handed.
    """
    if fmt != "rss":
        return len(messages), 0
    left_out = sum(1 for msg in messages if not _rss_text(msg))
    return len(messages) - left_out, left_out


def _export_rss(messages) -> str:
    items: list[str] = []
    for msg in messages:
        text = _rss_text(msg)
        if not text:
            continue
        msg_id = msg.message_id or ""
        ch_id = msg.channel_id or ""
        pub_date = _rfc822(msg.date)
        item_title = text[:80].replace("\n", " ")
        guid = f"tg-msg-{ch_id}-{msg_id}"
        items.append(
            f"  <item>\n"
            f"    <title>{escape_xml_text(item_title)}</title>\n"
            f"    <description>{escape_xml_text(text[:500])}</description>\n"
            f"    <pubDate>{pub_date}</pubDate>\n"
            f"    <guid isPermaLink='false'>{guid}</guid>\n"
            f"  </item>"
        )

    return (
        '<?xml version="1.0" encoding="UTF-8"?>\n'
        '<rss version="2.0">\n'
        "  <channel>\n"
        "    <title>TG Content Factory Export</title>\n"
        "    <description>Exported Telegram messages</description>\n"
        f"    <lastBuildDate>{_rfc822(None)}</lastBuildDate>\n"
        + "\n".join(items)
        + "\n  </channel>\n</rss>"
    )


def run(args: argparse.Namespace) -> None:
    """Thin argparse adapter over the ``*_impl`` bodies (legacy dispatch path).

    The production CLI routes ``export`` through the Typer ``app`` (#1122); this
    wrapper keeps the argparse leaf audit and command-level tests working.
    """
    action = args.export_action
    if action == "telegram":
        asyncio.run(
            telegram_impl(
                args.config,
                channel_id=getattr(args, "channel_id", None),
                export_format=getattr(args, "export_format", "json"),
                with_media=getattr(args, "with_media", False),
                wait=getattr(args, "wait", False),
                max_file_size=getattr(args, "max_file_size", None),
                date_from=getattr(args, "date_from", None),
                date_to=getattr(args, "date_to", None),
                limit=getattr(args, "limit", 5000),
                output=getattr(args, "output", None),
            )
        )
    else:
        asyncio.run(
            export_impl(
                args.config,
                fmt=action,
                channel_id=getattr(args, "channel_id", None),
                limit=getattr(args, "limit", 200),
                output=getattr(args, "output", None),
            )
        )


# --------------------------------------------------------------------------- #
# export → json / csv / rss / telegram
# --------------------------------------------------------------------------- #

export_app = typer.Typer(no_args_is_help=True, help="Export collected messages")


def _export_flat(
    ctx: typer.Context,
    fmt: str,
    channel_id: int | None,
    limit: int,
    output: str | None,
) -> None:
    """Shared body for the flat json/csv/rss export sub-commands."""
    if output is not None:
        output = caller_path(output)  # caller-relative, pre-chdir (#1959)
    apply_startup(ctx)
    run_async(
        export_impl(
            ctx.obj.config,
            fmt=fmt,
            channel_id=channel_id,
            limit=limit,
            output=output,
        )
    )


@export_app.command("json")
def export_json(
    ctx: typer.Context,
    channel_id: int | None = typer.Option(
        None, "--channel-id", help="Filter by channel id (bare or marked -100…)"
    ),
    limit: int = typer.Option(200, "--limit", min=1, help="Max messages (default: 200; at most 10000)"),
    output: str | None = typer.Option(None, "--output", "-o", help="Output file (default: stdout)"),
) -> None:
    """Export as JSON."""
    _export_flat(ctx, "json", channel_id, limit, output)


@export_app.command("csv")
def export_csv(
    ctx: typer.Context,
    channel_id: int | None = typer.Option(
        None, "--channel-id", help="Filter by channel id (bare or marked -100…)"
    ),
    limit: int = typer.Option(200, "--limit", min=1, help="Max messages (default: 200; at most 10000)"),
    output: str | None = typer.Option(None, "--output", "-o", help="Output file (default: stdout)"),
) -> None:
    """Export as CSV."""
    _export_flat(ctx, "csv", channel_id, limit, output)


@export_app.command("rss")
def export_rss(
    ctx: typer.Context,
    channel_id: int | None = typer.Option(
        None, "--channel-id", help="Filter by channel id (bare or marked -100…)"
    ),
    limit: int = typer.Option(200, "--limit", min=1, help="Max messages (default: 200; at most 10000)"),
    output: str | None = typer.Option(None, "--output", "-o", help="Output file (default: stdout)"),
) -> None:
    """Export as RSS."""
    _export_flat(ctx, "rss", channel_id, limit, output)


@export_app.command("telegram")
def export_telegram(
    ctx: typer.Context,
    channel_id: int | None = typer.Option(
        None, "--channel-id", help="Telegram channel id to export, bare or marked -100… (required)"
    ),
    export_format: ExportFormat = typer.Option(ExportFormat.json, "--format", help="Output format (default: json)"),
    with_media: bool = typer.Option(
        False, "--with-media", help="Download media artifacts (enqueues a worker task)"
    ),
    wait: bool = typer.Option(
        False, "--wait", help="With --with-media: poll the enqueued task until it finishes"
    ),
    max_file_size: int | None = typer.Option(
        None,
        "--max-file-size",
        help="Skip files larger than N MB (with --with-media; default: from settings or 3)",
    ),
    date_from: str | None = typer.Option(None, "--date-from", help="Start date YYYY-MM-DD"),
    date_to: str | None = typer.Option(None, "--date-to", help="End date YYYY-MM-DD"),
    limit: int = typer.Option(5000, "--limit", min=1, help="Max messages (default: 5000)"),
    output: str | None = typer.Option(
        None, "--output", "-o",
        help="Output directory (default: data/exports/ChatExport_<date>_<channel>)",
    ),
) -> None:
    """Export as Telegram-Desktop JSON/HTML."""
    if output is not None:
        output = caller_path(output)  # caller-relative, pre-chdir (#1959)
    apply_startup(ctx)
    date_from, date_to = resolve_date_bounds(date_from, date_to)
    run_async(
        telegram_impl(
            ctx.obj.config,
            channel_id=channel_id,
            export_format=export_format.value,
            with_media=with_media,
            wait=wait,
            max_file_size=max_file_size,
            date_from=date_from,
            date_to=date_to,
            limit=limit,
            output=output,
        )
    )
