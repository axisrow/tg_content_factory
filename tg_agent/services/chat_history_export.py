"""Live chat-history export to a structured JSON dataset file (#1855).

One export run turns one or more chats into a single JSON file shaped as
``{"chats": {"<marked dialog id>": {chat_id, chat_title, messages_exported,
messages}}}``. The walk goes newest→oldest in pages of up to
:data:`EXPORT_PAGE_SIZE` messages through the existing ``read_history``
action — the same action the CLI's ``dialogs read`` uses, so the native pool
and the gateway's ``RemoteActionService`` serve it alike and this module adds
no new Telegram RPC surface. A ``limit`` sizes each request to what it still
lacks (#2275).

The output file doubles as resume state: a re-run with ``resume=True``
skips every chat already present under its marked id, so a partial export
(flood-wait break, crash, Ctrl-C) continues instead of starting over. A chat
asked for by numeric id is matched against the file before any request
(#2081): an exported chat costs no page, and one that became unreadable since
does not stop the chats after it. Each checkpoint lands whole or not at all,
so a write the disk refuses leaves the chats exported before it (#2073).

The walker composes only :meth:`TelegramActionService.read_history`, which
both the native pool and the gateway's ``RemoteActionService`` already serve
as an established read operation — this module introduces no new Telegram RPC
surface. Paging by ``offset_id`` mirrors Telegram Desktop's export: each page
asks for the messages older than the previous page's smallest id. That id is
read off the page by value, never by position — the last message of a page
is its newest, because ``read_history`` answers oldest first (#2064).

Read-only by construction: nothing in this module mutates Telegram state.
"""

from __future__ import annotations

import asyncio
import json
import logging
from dataclasses import dataclass
from datetime import datetime, timezone
from operator import attrgetter
from pathlib import Path

from tg_agent.models import DialogMessage
from tg_agent.parsers import bare_channel_id, marked_channel_id
from tg_agent.utils.files import replace_files

logger = logging.getLogger(__name__)

EXPORT_PAGE_SIZE = 100


@dataclass
class ChatHistoryExportReport:
    """Summary of one export run (what the CLI prints)."""

    output_path: str
    chats_processed: int
    chats_skipped: int
    messages_exported: int


def parse_export_offset_date(raw: str | None) -> datetime | None:
    """Parse ``--offset-date``: full ISO timestamp or ``YYYY-MM-DD`` (UTC).

    Returns ``None`` for an empty value; raises ``ValueError`` on anything
    else — an ignored date filter would silently widen the export.
    """
    raw = (raw or "").strip()
    if not raw:
        return None
    try:
        parsed = datetime.fromisoformat(raw.replace("Z", "+00:00"))
    except ValueError:
        try:
            parsed = datetime.strptime(raw, "%Y-%m-%d").replace(tzinfo=timezone.utc)
        except ValueError as exc:
            raise ValueError(
                f"--offset-date must be ISO (YYYY-MM-DD or YYYY-MM-DDTHH:MM:SS), got {raw!r}"
            ) from exc
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed


def _message_record(msg: DialogMessage) -> dict:
    return {
        "id": msg.id,
        "dialog_id": msg.dialog_id,
        "sender_id": msg.sender_id,
        "sender_name": msg.sender_name,
        "out": msg.out,
        "date": msg.date.isoformat() if msg.date else None,
        "text": msg.text,
        "media_type": msg.media_type,
        "reply_to_id": msg.reply_to_id,
        "is_forward": msg.is_forward,
    }


def _page_size(limit: int | None, kept: int, cutoff: datetime | None) -> int:
    """Messages one history request asks for (#2275).

    A bounded export asks for what its limit still lacks, capped at the page
    size: the last page is the remainder, not a full page of which a few
    records are kept. Under ``cutoff`` the walk scans the newer-than-cutoff
    prefix first, and nothing of it is kept — while no record is kept the
    limit says nothing about how much to read, so the pages stay full.
    """
    if limit is None or (cutoff is not None and kept == 0):
        return EXPORT_PAGE_SIZE
    return min(EXPORT_PAGE_SIZE, limit - kept)


async def _walk_chat_history(actions, *, phone: str, chat_id, cutoff: datetime | None,
                             limit: int | None, first_page, page_size: int) -> list[dict]:
    """Continue a page walk newest→oldest; return exported message records.

    ``first_page`` is the already-fetched newest page (its ``dialog_id`` keys
    the chat, so resolution costs no extra request), asked for in
    ``page_size`` messages; each page after it is sized by :func:`_page_size`.
    ``cutoff`` drops the newer-than-cutoff prefix (the walk always starts at
    the newest message, so filtered-out messages can only precede kept ones).
    ``limit`` bounds the number of records kept, not pages fetched.

    The page order is not leaned on: ``read_history`` answers oldest first,
    and its last id read as the oldest made every page re-request all but one
    message of the page before and write each of them again (#2064). A page
    is ordered by id: newest first in the file, the smallest id starts the
    next page.
    """
    records: list[dict] = []
    page = first_page
    requested = page_size
    while True:
        ordered = sorted(page.messages, key=attrgetter("id"), reverse=True)
        for msg in ordered:
            if cutoff is not None and msg.date >= cutoff:
                continue
            records.append(_message_record(msg))
            if limit is not None and len(records) >= limit:
                return records
        # A page short of what it asked for is the end of the history; offset 0
        # would restart it.
        if len(ordered) < requested or ordered[-1].id == 0:
            return records
        requested = _page_size(limit, len(records), cutoff)
        page = await actions.read_history(
            phone=phone,
            chat_id=chat_id,
            limit=requested,
            offset_id=ordered[-1].id,
        )


def _load_prior_export(path: Path) -> dict:
    """Load a previous export file for resume; unreadable → start fresh.

    A corrupted prior file is not silently overwritten with a bare ``{}``:
    the caller logs what it loaded, and the export overwrites the path only
    once its own first chat completes.
    """
    if not path.exists():
        return {}
    try:
        with open(path, "r", encoding="utf-8") as fh:
            prior = json.load(fh)
    except (json.JSONDecodeError, OSError):
        logger.warning("Could not read prior export at %s — starting fresh", path)
        return {}
    return prior if isinstance(prior, dict) else {}


def _exported_keys(identifier: str) -> set[str]:
    """The keys a numeric identifier can be exported under; empty otherwise.

    A chat is keyed by the marked id ``read_history`` answered for it. The
    pool resolves a numeric id offline as a channel, a user or a small group,
    so those three marked forms are known before any request (#2081). A
    username or a link has no offline form: it is resolved by its first page.
    """
    if not (identifier.isdecimal() or identifier.removeprefix("-").isdecimal()):
        return set()
    bare = bare_channel_id(int(identifier))
    return {str(marked_channel_id(bare)), str(bare), str(-bare)}


async def _persist_export(path: Path, result: dict) -> None:
    """Write the export file whole or not at all.

    Called after every processed chat, so a crash/Ctrl-C/failing page mid-run
    keeps everything exported before the failure — the resume promise holds
    for interrupted runs, not only completed ones. The payload is written
    next to the file and renamed into place: a write the disk refuses leaves
    the checkpoint before it as it was (#2073).
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = json.dumps(result, indent=2, ensure_ascii=False)
    await asyncio.to_thread(replace_files, path.parent, [(path.name, payload)])


async def export_chat_history(
    actions,
    *,
    phone: str,
    chat_identifiers: list[str],
    output_path: str | Path,
    resume: bool = True,
    limit: int | None = None,
    offset_date: str | None = None,
) -> ChatHistoryExportReport:
    """Export the history of each chat to one structured JSON file.

    ``actions`` is a :class:`TelegramActionService` (or the gateway's
    duck-typed ``RemoteActionService``) — anything serving ``read_history``.
    Chats are keyed in the file by their marked dialog id; ``chat_title``
    carries the caller's identifier string (no extra entity fetch).
    """
    if limit is not None and limit <= 0:
        raise ValueError("limit must be a positive integer")
    cutoff = parse_export_offset_date(offset_date)
    out = Path(output_path)

    result = _load_prior_export(out) if resume else {}
    result.setdefault("chats", {})
    chats = result["chats"]

    stats = {"processed": 0, "skipped": 0, "messages": 0}
    for identifier in chat_identifiers:
        identifier = identifier.strip()
        if not identifier:
            continue
        # A numeric id is checked against the file before any request (#2081).
        if resume and _exported_keys(identifier) & chats.keys():
            stats["skipped"] += 1
            continue
        # The newest page doubles as chat resolution: its dialog_id is the
        # resume key, so a skipped chat costs one page, not an extra RPC.
        page_size = _page_size(limit, 0, cutoff)
        newest = await actions.read_history(
            phone=phone, chat_id=identifier, limit=page_size, offset_id=0
        )
        numeric_id = str(newest.dialog_id)
        if resume and numeric_id in chats:
            stats["skipped"] += 1
            continue
        records = await _walk_chat_history(
            actions, phone=phone, chat_id=identifier, cutoff=cutoff, limit=limit,
            first_page=newest, page_size=page_size,
        )
        chats[numeric_id] = {
            "chat_id": newest.dialog_id,
            "chat_title": identifier,
            "messages_exported": len(records),
            "messages": records,
        }
        stats["processed"] += 1
        stats["messages"] += len(records)
        # Persist after every chat: an interrupted run keeps its finished chats.
        await _persist_export(out, result)

    return ChatHistoryExportReport(
        output_path=str(out),
        chats_processed=stats["processed"],
        chats_skipped=stats["skipped"],
        messages_exported=stats["messages"],
    )
