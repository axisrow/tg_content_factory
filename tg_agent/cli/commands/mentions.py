"""`mentions report`: keyword mentions in the local store as a client-ready report (#2151).

Every consumer question of the form "что говорит Telegram про <бренд>" used to
be a manual SQL pass: query the corpus, dig chat_id/message_id out of the rows,
hand-assemble ``t.me/<username>/<topic>/<msg>`` links, format. The command does
that in one step over the collected corpus only — no Telegram request, the
store is the whole world here (the live premium search cannot see groups, and
the organic chatter the report is for lives in groups).

* every mention carries its t.me link (forum topics name their thread;
  a chat without a username has no public address — its ids are printed);
* deletions observed by the session owner's sessions are marked (the journal
  keeps seven days — older deletions are not on record);
* ``--format md`` is the client document: header, period, per-chat summary,
  the mentions with links; ``--format json`` is the machine envelope.

Filtered channels stay out unless ``--all``, as in ``search``.
"""

from __future__ import annotations

from collections import Counter
from enum import Enum

import typer

from tg_agent.cli import runtime
from tg_agent.cli.commands.common import (
    MAX_CLI_LIMIT,
    apply_startup,
    cli_error,
    positive_count,
    resolve_channel,
    resolve_date_bounds,
    run_async,
    warn_truncated_page,
)
from tg_agent.parsers import marked_channel_id
from tg_agent.utils.errors import error_text
from tg_agent.utils.json import safe_json_dumps

#: A General topic (1) is linked like a plain message — the thread number in
#: the link would name nothing (the same rule ``sent_message_url`` applies).
_GENERAL_TOPIC = 1

#: A mention context longer than this is cut around the match, not printed whole.
_SNIPPET_LINE_CAP = 200

_CONTEXT_LIMIT = 20


class MentionsReportFormat(str, Enum):
    """Output shapes of ``mentions report`` — the flag holds (#2348)."""

    text = "text"
    json = "json"
    md = "md"


def _snippet(text: str | None, needle: str, context: int) -> str:
    """The ± *context* lines around the first line carrying the keyword.

    The hit line itself is cut to ± ``_SNIPPET_LINE_CAP`` characters around the
    match; without a literal hit (an FTS query with operators) the window
    opens at the head of the text.
    """
    lines = (text or "").splitlines()
    lowered_needle = needle.lower()
    hit = next(
        (i for i, line in enumerate(lines) if lowered_needle in line.lower()), None
    )
    if hit is None:
        return "\n".join(lines[: context + 1])
    line = lines[hit]
    pos = line.lower().find(lowered_needle)
    if pos >= 0 and len(line) > _SNIPPET_LINE_CAP * 2:
        lo = max(0, pos - _SNIPPET_LINE_CAP)
        hi = min(len(line), pos + len(lowered_needle) + _SNIPPET_LINE_CAP)
        line = ("…" if lo > 0 else "") + line[lo:hi] + ("…" if hi < len(line) else "")
    lo = max(0, hit - context)
    hi = min(len(lines), hit + context + 1)
    return "\n".join(lines[lo:hi])


def _mention_url(channel_id: int, username: str | None, topic_id: int | None, message_id: int) -> str | None:
    """The t.me link of a stored mention; ``None`` when no link can name it.

    ``t.me/<username>/[<topic>/]<message_id>`` for a chat with a username —
    the same shape ``sent_message_url`` builds (#2122), the General topic
    linked like a plain message. A chat without a username has no public
    address: its ids are the address (the same rule the registry report
    applies), and the channel id is printed beside every mention.
    """
    thread = topic_id if topic_id and topic_id != _GENERAL_TOPIC else None
    middle = f"{thread}/" if thread else ""
    if username:
        return f"https://t.me/{username}/{middle}{message_id}"
    return None


def _channel_label(username: str | None, title: str | None, channel_id: int) -> str:
    if username:
        return f"@{username}"
    return title or str(channel_id)


def _fmt_dt(value) -> str:
    return value.strftime("%Y-%m-%d %H:%M") if value else ""


def _deleted_stamp(
    deleted_map: dict[tuple[int | None, int], str], channel_id: int, message_id: int
) -> str | None:
    """The deletion stamp of a mention, under the shape-agreement rule.

    Only a channel-side chat matches: the deletion stores keep channels and
    supergroups under the marked ``-100…`` id (#1926); the NULL-chat rows are
    private/small-group deletions whose ids are per-account — they never mark
    a collected message. ``marked_channel_id`` answers a negative id for
    channel-side bares; a legacy small bare id maps to a marked value no row
    can carry, so it never matches — the honest absence, not a guess.
    """
    return deleted_map.get((marked_channel_id(channel_id), message_id))


async def _build_report(
    db,
    *,
    query: str,
    channel_id: int | None,
    date_from: str | None,
    date_to: str | None,
    include_filtered: bool,
    fts: bool,
    exclude_deleted: bool,
    context: int,
    limit: int,
) -> dict:
    """Run the store read and shape the report payload the renderers share."""
    page = await db.repos.messages.search_mention_page(
        query,
        channel_id=channel_id,
        date_from=date_from,
        date_to=date_to,
        is_fts=fts,
        include_filtered=include_filtered,
        exclude_deleted=exclude_deleted,
        limit=limit,
    )
    deleted_map: dict[tuple[int | None, int], str] = {}
    if not exclude_deleted and page.messages:
        deleted_map = await db.repos.observed_deletions.latest_deleted_by_message(
            [m.message_id for m in page.messages]
        )
    mentions = []
    for msg in page.messages:
        mentions.append(
            {
                "id": msg.message_id,
                "message_id": msg.message_id,
                "row_id": msg.id,
                "channel_id": msg.channel_id,
                "channel_username": msg.channel_username,
                "channel_title": msg.channel_title,
                "topic_id": msg.topic_id,
                "topic_title": msg.topic_title,
                "date": msg.date,
                "sender_name": msg.sender_name,
                "media_type": msg.media_type,
                "url": _mention_url(msg.channel_id, msg.channel_username, msg.topic_id, msg.message_id),
                "snippet": _snippet(msg.text, query, context),
                "text": msg.text,
                "deleted_at": _deleted_stamp(deleted_map, msg.channel_id, msg.message_id),
            }
        )
    counts: Counter[str] = Counter()
    for m in mentions:
        counts[_channel_label(m["channel_username"], m["channel_title"], m["channel_id"])] += 1
    return {
        "query": query,
        "mode": "fts" if fts else "substring",
        "total": len(mentions),
        "has_more": page.has_more,
        "limit": limit,
        "exclude_deleted": exclude_deleted,
        "channels": [
            {"channel": key, "count": count} for key, count in counts.most_common()
        ],
        "mentions": mentions,
    }


def _deleted_count(report: dict) -> int:
    return sum(1 for m in report["mentions"] if m["deleted_at"])


def _render_text(report: dict) -> None:
    deleted = _deleted_count(report)
    print(
        f"Mentions of '{report['query']}': {report['total']} in {len(report['channels'])} chat(s)"
        + (f", deleted: {deleted}" if deleted else "")
    )
    for row in report["channels"]:
        print(f"  {row['channel']}: {row['count']}")
    if not report["mentions"]:
        return
    print()
    for m in report["mentions"]:
        label = _channel_label(m["channel_username"], m["channel_title"], m["channel_id"])
        line = f"[{_fmt_dt(m['date'])}] {label} #{m['message_id']}"
        if m["topic_id"] and m["topic_id"] != _GENERAL_TOPIC:
            line += f" topic:{m['topic_id']}"
        if m["deleted_at"]:
            line += f" deleted={m['deleted_at']}"
        print(line)
        if m["url"]:
            print(f"  {m['url']}")
        snippet = m["snippet"]
        if snippet:
            print(f"  {snippet}".replace("\n", "\n  "))
        print("---")


def _render_md(report: dict) -> None:
    deleted = _deleted_count(report)
    print(f"# Упоминания «{report['query']}»")
    print()
    dates = [m["date"] for m in report["mentions"] if m["date"]]
    if report.get("date_from") or report.get("date_to"):
        period = f"{report.get('date_from') or '…'} — {report.get('date_to') or '…'}"
    elif dates:
        period = f"{_fmt_dt(min(dates))} — {_fmt_dt(max(dates))}"
    else:
        period = "нет данных"
    summary = f"Найдено: {report['total']} упоминание(й) в {len(report['channels'])} чате(ах)"
    if deleted:
        summary += f"; удалённых: {deleted}"
    print(f"- Период: {period}")
    print(f"- {summary}")
    if report["has_more"]:
        print(f"- Внимание: показаны первые {report['limit']} упоминаний, сузьте запрос или период.")
    print()
    print("## Сводка по чатам")
    print()
    if report["channels"]:
        print("| Чат | Упоминаний |")
        print("| --- | --- |")
        for row in report["channels"]:
            print(f"| {row['channel']} | {row['count']} |")
    else:
        print("Упоминаний не найдено.")
    print()
    print("## Упоминания")
    if not report["mentions"]:
        return
    print()
    for m in report["mentions"]:
        label = _channel_label(m["channel_username"], m["channel_title"], m["channel_id"])
        title = m["channel_title"] or ""
        head = f"### {_fmt_dt(m['date'])} — {label}"
        if title and not m["channel_username"]:
            head += f" — {title}"
        head += f" — сообщение #{m['message_id']}"
        if m["deleted_at"]:
            head += " (удалено)"
        print(head)
        print()
        if m["url"]:
            print(f"Ссылка: {m['url']}")
        else:
            print("Ссылка: нет (чат без публичного адреса).")
        if m["topic_title"]:
            print(f"Тема: {m['topic_title']}")
        if m["sender_name"]:
            print(f"Автор: {m['sender_name']}")
        snippet = m["snippet"]
        if snippet:
            print()
            for line in snippet.splitlines():
                print(f"> {line}")
        print()


async def mention_report_impl(
    config_path: str,
    *,
    query: str,
    channel: str | None = None,
    date_from: str | None = None,
    date_to: str | None = None,
    exclude_deleted: bool = False,
    fts: bool = False,
    include_filtered: bool = False,
    context: int = 2,
    limit: int = 1000,
    output_format: str = "text",
) -> None:
    """The shared body of ``mentions report`` — a store-only report (#2151).

    A refused request (no query, an unknown ``--channel``, ``--fts`` without an
    index or with broken syntax, a bad count) is a failed command: the reason
    on stderr, exit 1, nothing on stdout. A report over an empty answer is an
    answer: exit 0 with the (empty) document.
    """
    query = (query or "").strip()
    if not query:
        cli_error("Mention query is required.")
    limit = positive_count(limit, "--limit")
    if context < 0 or context > _CONTEXT_LIMIT:
        cli_error(f"--context must be between 0 and {_CONTEXT_LIMIT} (got {context}).")
    config, db = await runtime.init_db(config_path)
    try:
        channel_id: int | None = None
        if channel:
            stored = resolve_channel(await db.get_channels(), channel)
            if stored is None:
                cli_error(f"Unknown --channel: {channel} names no stored channel.")
            channel_id = stored.channel_id
        if fts:
            if not db.repos.messages.fts_available:
                cli_error("FTS5 index is unavailable; run without --fts (substring semantics).")
            try:
                await db.repos.messages.validate_fts_query(query)
            except ValueError as exc:
                cli_error(error_text(exc))
        report = await _build_report(
            db,
            query=query,
            channel_id=channel_id,
            date_from=date_from,
            date_to=date_to,
            include_filtered=include_filtered,
            fts=fts,
            exclude_deleted=exclude_deleted,
            context=context,
            limit=limit,
        )
        report["date_from"] = date_from
        report["date_to"] = date_to
        if output_format == MentionsReportFormat.json.value:
            print(safe_json_dumps(report, indent=2))
        elif output_format == MentionsReportFormat.md.value:
            _render_md(report)
        else:
            _render_text(report)
        if report["has_more"]:
            warn_truncated_page(limit=limit, shown=report["total"], bound=report["limit"])
    finally:
        await db.close()


# --------------------------------------------------------------------------- #
# mentions → report  (keyword mentions as a client-ready report, #2151)
# --------------------------------------------------------------------------- #

mentions_app = typer.Typer(no_args_is_help=True, help="Keyword mention reports from the local store")


@mentions_app.command("report")
def mentions_report(
    ctx: typer.Context,
    query: str = typer.Argument(..., help="Keyword or phrase (with --fts: raw FTS5 syntax)"),
    channel: str | None = typer.Option(
        None, "--channel", help="Scope to one stored channel: pk, channel id or @username"
    ),
    date_from: str | None = typer.Option(None, "--date-from", help="Start date YYYY-MM-DD"),
    date_to: str | None = typer.Option(None, "--date-to", help="End date YYYY-MM-DD, inclusive"),
    exclude_deleted: bool = typer.Option(
        False, "--exclude-deleted", help="Drop mentions whose deletion the sessions observed"
    ),
    fts: bool = typer.Option(False, "--fts", help="Match with FTS5 index (raw boolean syntax)"),
    all_channels: bool = typer.Option(
        False, "--all", help="Include filtered channels (as in search)"
    ),
    context: int = typer.Option(
        2, "--context", min=0, max=_CONTEXT_LIMIT, help="Context lines around the match"
    ),
    limit: int = typer.Option(
        1000, "--limit", min=1, max=MAX_CLI_LIMIT, help="Max mentions in the report"
    ),
    output_format: MentionsReportFormat = typer.Option(
        MentionsReportFormat.text, "--format", help="Output format (default: text)"
    ),
) -> None:
    """Report keyword mentions from the collected corpus with t.me links."""
    apply_startup(ctx)
    date_from, date_to = resolve_date_bounds(date_from, date_to)
    run_async(
        mention_report_impl(
            ctx.obj.config,
            query=query,
            channel=channel,
            date_from=date_from,
            date_to=date_to,
            exclude_deleted=exclude_deleted,
            fts=fts,
            include_filtered=all_channels,
            context=context,
            limit=limit,
            output_format=output_format.value,
        )
    )
