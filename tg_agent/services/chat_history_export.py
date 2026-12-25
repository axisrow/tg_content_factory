"""Live chat-history export to a structured JSON dataset file (#1855).

One export run turns one or more chats into a single JSON file shaped as
``{"chats": {"<marked dialog id>": {chat_id, chat_title, messages_exported,
messages, limit, offset_date}}}``. The walk goes newest→oldest in pages of up
to :data:`EXPORT_PAGE_SIZE` messages through the existing ``read_history``
action — the same action the CLI's ``dialogs read`` uses, so the native pool
and the gateway's ``RemoteActionService`` serve it alike. A ``limit`` sizes
each request to what it still lacks (#2275).

The output file doubles as resume state: a re-run with ``resume=True``
skips a chat only when the entry the file holds covers the request (#2346),
so a partial export (flood-wait break, crash, Ctrl-C) continues instead of
starting over. Each entry says what its chat was read with — ``limit`` and
``offset_date`` beside ``messages_exported``, ``null`` for the unbounded
form — and the skip is judged on that (:func:`_covers`): a chat read under
a smaller limit, under an earlier cutoff, to no record, or by a build that
recorded none of it is read again. A chat asked for by numeric id is matched
against the file before any request (#2081): an exported chat costs no page,
and one that became unreadable since does not stop the chats after it. Each
checkpoint lands whole or not at all, so a write the disk refuses leaves the
chats exported before it (#2073). ``resume=False`` turns the skip off for the
chats of the run alone: each replaces its entry, and the file keeps every
other chat and the other scope's map. A chat that kept nothing is an empty
result — recorded, reported as empty, never counted as exported.

With ``topic_id`` the run exports one forum topic of each chat instead
(#2284). The pages are the topic's thread alone — ``read_history(topic_id=…)``,
the same ``messages.getReplies`` walk ``messages read --live --topic-id``
makes — never the chat's history filtered afterwards; ``limit``, the date
cutoff and the request sizes apply to the thread as they do to a chat. The
page of a missing topic is as empty as that of a topic nobody posted in, so
before anything is written :meth:`TelegramActionService.get_forum_topic`
confirms the id, and what it refuses ends the run with nothing exported for
it. A topic has its own place in the file, ``{"topics": {"<marked dialog id>":
{"<topic id>": {chat_id, topic_id, chat_title, messages_exported,
messages}}}}``, and that pair is its resume key: a finished topic stands for
neither its chat's other topics nor the chat itself, and a finished chat for
none of its topics. Neither scope writes the other's map: a file holds
``topics`` once a topic was exported into it, and ``chats`` once a chat was.

The walker composes only :meth:`TelegramActionService.read_history`, which
both the native pool and the gateway's ``RemoteActionService`` already serve
as an established read operation; a topic run adds the one lookup of
:meth:`~TelegramActionService.get_forum_topic` and nothing else. Paging by
``offset_id`` mirrors Telegram Desktop's export: each page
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
from tg_agent.utils.files import update_published_file

logger = logging.getLogger(__name__)

EXPORT_PAGE_SIZE = 100


@dataclass
class ChatHistoryExportReport:
    """Summary of one export run (what the CLI prints).

    ``chats_processed`` counts the locations that kept at least one record;
    ``chats_empty`` those that kept none — an empty chat, or a cutoff that
    removed everything (#2346). An empty result is in the file, and is no
    export for a later run to skip on.
    """

    output_path: str
    chats_processed: int
    chats_skipped: int
    messages_exported: int
    chats_empty: int = 0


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
    """One exported message; ``grouped_id`` — the album it belongs to, ``None``
    for a single post — is the last field (#2343), so the photos of an album
    are told apart from single photos in the file."""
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
        "grouped_id": msg.grouped_id,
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
                             limit: int | None, first_page, page_size: int,
                             topic_id: int | None = None) -> list[dict]:
    """Continue a page walk newest→oldest; return exported message records.

    ``first_page`` is the already-fetched newest page (its ``dialog_id`` keys
    the chat, so resolution costs no extra request), asked for in
    ``page_size`` messages; each page after it is sized by :func:`_page_size`.
    ``cutoff`` drops the newer-than-cutoff prefix (the walk always starts at
    the newest message, so filtered-out messages can only precede kept ones).
    ``limit`` bounds the number of records kept, not pages fetched. ``topic_id``
    keeps every page on the topic's thread (#2284).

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
            topic_id=topic_id,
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


@dataclass(frozen=True)
class _ReadScope:
    """What a chat was read with: at most ``limit`` records, dated before
    ``cutoff``; ``None`` is the unbounded form of either."""

    limit: int | None
    cutoff: datetime | None


def _entry_scope(entry: object) -> _ReadScope | None:
    """The scope an entry says its chat was read with; ``None`` when it cannot.

    An entry written before the scope was recorded carries neither key, and a
    hand-edited one may carry anything: neither can say what the file holds.
    """
    if not isinstance(entry, dict) or "limit" not in entry or "offset_date" not in entry:
        return None
    limit, raw_cutoff = entry["limit"], entry["offset_date"]
    if limit is not None and (type(limit) is not int or limit < 1):
        return None
    cutoff = None
    if raw_cutoff is not None:
        if not isinstance(raw_cutoff, str):
            return None
        try:
            cutoff = datetime.fromisoformat(raw_cutoff)
        except ValueError:
            return None
        if cutoff.tzinfo is None:
            return None
    return _ReadScope(limit=limit, cutoff=cutoff)


def _covers(stored: _ReadScope, asked: _ReadScope, exported: int) -> bool:
    """Do the records of one read hold everything another asks the chat for?

    ``stored`` is the scope an entry was read with and ``exported`` how many
    records it kept; ``asked`` is the scope of the request. A stored limit
    covers one at most as large, a stored cutoff one at or after it. As a
    limit selects the newest records of its own window, the same limit means
    the same records only in the same window: a limit-bound read of a wider
    window may hold nothing but what the request's cutoff drops, so another
    window is covered only by a read that kept the whole of its own — fewer
    records than its limit. A read that kept nothing covers no request: the
    chat may be empty, or the cutoff may have removed everything.
    """
    if exported <= 0:
        return False
    if not (stored.cutoff is None or (asked.cutoff is not None and stored.cutoff >= asked.cutoff)):
        return False
    if not (stored.limit is None or (asked.limit is not None and stored.limit >= asked.limit)):
        return False
    return stored.cutoff == asked.cutoff or stored.limit is None or exported < stored.limit


def _is_exported(entries: dict, dialog_key: str, topic_key: str | None, asked: _ReadScope) -> bool:
    """Is the export at this location already in the file — covering ``asked``?

    ``entries`` is the map of the run's scope: a chat is the entry its marked
    id keys in ``chats``; a topic is the entry its own id keys among its chat's
    topics, so its location is the pair (chat, topic) — one finished topic
    stands for no other, nor for another chat's topic of the same id (#2284).
    The entry must then cover the request (#2346): one that kept nothing, that
    does not say what it was read with, or that was read narrower than the
    request is no export of it, and the location is read again.
    """
    entry = entries.get(dialog_key) if topic_key is None else entries.get(dialog_key, {}).get(topic_key)
    stored = _entry_scope(entry)
    if stored is None:
        return False
    exported = entry.get("messages_exported") if isinstance(entry, dict) else None
    return _covers(stored, asked, exported if type(exported) is int else 0)


async def _persist_export(path: Path, result: dict, touched: list[tuple[str, str, str | None]]) -> None:
    """Apply the run's confirmed locations onto the file's current state.

    Called after every processed chat, so a crash/Ctrl-C/failing page mid-run
    keeps everything exported before the failure — the resume promise holds
    for interrupted runs, not only completed ones. The write is read-merge-
    write (#2478): only the locations this run confirmed itself (``touched``)
    are applied, and everything else the file holds stays. The whole
    read-merge-write holds the publisher lock, in one thread call, so a
    neighbour persist into the same file waits and merges from what this one
    committed — its entries are never dropped by a stale copy (#2481 review).
    A write the disk refuses leaves the checkpoint before it as it was
    (#2073).
    """

    def _merge(current: str | None) -> str:
        try:
            merged = json.loads(current) if current else {}
        except json.JSONDecodeError:
            logger.warning("Could not read prior export at %s — starting fresh", path)
            merged = {}
        if not isinstance(merged, dict):
            merged = {}
        for scope_name, dialog_key, topic_key in touched:
            own = result.get(scope_name, {}).get(dialog_key)
            if own is None:
                continue
            if topic_key is None:
                merged.setdefault(scope_name, {})[dialog_key] = own
            else:
                merged.setdefault(scope_name, {}).setdefault(dialog_key, {})[topic_key] = own[topic_key]
        return json.dumps(merged, indent=2, ensure_ascii=False)

    await asyncio.to_thread(update_published_file, path.parent, path.name, _merge)


async def export_chat_history(
    actions,
    *,
    phone: str,
    chat_identifiers: list[str],
    output_path: str | Path,
    resume: bool = True,
    limit: int | None = None,
    offset_date: str | None = None,
    topic_id: int | None = None,
) -> ChatHistoryExportReport:
    """Export the history of each chat — or of one forum topic of each chat,
    with ``topic_id`` (#2284) — to one structured JSON file.

    ``actions`` is a :class:`TelegramActionService` (or the gateway's
    duck-typed ``RemoteActionService``) — anything serving ``read_history``
    and, for a topic, ``get_forum_topic``.
    Chats are keyed in the file by their marked dialog id; ``chat_title``
    carries the caller's identifier string (no extra entity fetch).
    ``resume`` skips a listed location only when the entry the file holds was
    read with a ``limit`` and a cutoff covering this run's (#2346); without
    it every listed location is read again and replaces its entry. Either
    way the file keeps what it holds for every other location.
    """
    if limit is not None and limit <= 0:
        raise ValueError("limit must be a positive integer")
    if topic_id is not None and topic_id <= 0:
        raise ValueError("--topic-id must be a positive integer (1 is the General topic)")
    cutoff = parse_export_offset_date(offset_date)
    out = Path(output_path)

    # The file is kept whatever ``resume`` says: a `--no-resume` run replaces
    # the entries of its own chats alone and leaves every other chat and the
    # other scope's map as they are (#2346).
    result = _load_prior_export(out)
    # Where the exports of this run live: a chat under its marked id in
    # ``chats``, a topic under its own id among its chat's topics (#2284). The
    # other map is left as the file has it — absent, if nothing wrote it.
    scope = result.setdefault("chats" if topic_id is None else "topics", {})
    topic_key = None if topic_id is None else str(topic_id)
    asked = _ReadScope(limit=limit, cutoff=cutoff)

    stats = {"processed": 0, "skipped": 0, "empty": 0, "messages": 0}
    # The locations this run confirmed itself — the only entries its persist
    # applies, so a neighbour export's confirmed state is never overwritten
    # by this run's stale copy (#2478).
    touched: list[tuple[str, str, str | None]] = []
    for identifier in chat_identifiers:
        identifier = identifier.strip()
        if not identifier:
            continue
        # A numeric id is checked against the file before any request (#2081),
        # where its export lives.
        if resume and any(
            _is_exported(scope, key, topic_key, asked) for key in _exported_keys(identifier)
        ):
            stats["skipped"] += 1
            continue
        # The newest page doubles as chat resolution: its dialog_id is the
        # resume key, so a skipped chat costs one page, not an extra RPC.
        page_size = _page_size(limit, 0, cutoff)
        newest = await actions.read_history(
            phone=phone, chat_id=identifier, limit=page_size, offset_id=0, topic_id=topic_id
        )
        numeric_id = str(newest.dialog_id)
        if resume and _is_exported(scope, numeric_id, topic_key, asked):
            stats["skipped"] += 1
            continue
        if topic_id is not None:
            # The page of an id that is no topic is as empty as that of a topic
            # nobody posted in: the topic is confirmed before anything is written.
            await actions.get_forum_topic(phone=phone, chat_id=identifier, topic_id=topic_id)
        records = await _walk_chat_history(
            actions, phone=phone, chat_id=identifier, cutoff=cutoff, limit=limit,
            first_page=newest, page_size=page_size, topic_id=topic_id,
        )
        entry = {
            "chat_id": newest.dialog_id,
            "chat_title": identifier,
            "messages_exported": len(records),
            "messages": records,
            # What the chat was read with: a later run skips it against these (#2346).
            "limit": limit,
            "offset_date": cutoff.isoformat() if cutoff is not None else None,
        }
        if topic_id is None:
            scope[numeric_id] = entry
        else:
            scope.setdefault(numeric_id, {})[topic_key] = {**entry, "topic_id": topic_id}
        touched.append(("chats" if topic_id is None else "topics", numeric_id, topic_key))
        # A location that kept nothing is an empty result, not an export (#2346).
        stats["processed" if records else "empty"] += 1
        stats["messages"] += len(records)
        # Persist after every chat: an interrupted run keeps its finished chats.
        await _persist_export(out, result, touched)

    return ChatHistoryExportReport(
        output_path=str(out),
        chats_processed=stats["processed"],
        chats_skipped=stats["skipped"],
        chats_empty=stats["empty"],
        messages_exported=stats["messages"],
    )
