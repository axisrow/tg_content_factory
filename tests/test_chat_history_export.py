"""Telegram-Desktop-style live history export (#1855, port of telegram-mcp#384).

The export walks a chat's history newest→oldest in pages over the existing
``read_history`` action (works both for the native pool and the gateway's
RemoteActionService — no new Telegram RPC surface), keeps one JSON file with
a ``chats`` map keyed by the marked dialog id, and can resume: chats already
present in the file are skipped on a re-run. A numeric id is recognized from
the file alone, so the skip costs no read (#2081); each checkpoint lands whole
or not at all (#2073).
"""

from __future__ import annotations

import json
from datetime import datetime, timezone

import pytest
from telethon.errors import FloodWaitError

from tests.export_helpers import disk_full
from tg_agent.models import DialogMessage, MessagesResult
from tg_agent.services.chat_history_export import (
    export_chat_history,
    parse_export_offset_date,
)


def _msg(msg_id: int, *, dialog_id: int = 1001, date: datetime | None = None) -> DialogMessage:
    return DialogMessage(
        id=msg_id,
        dialog_id=dialog_id,
        sender_id=42,
        sender_name="Alice",
        out=False,
        date=date or datetime(2026, 1, 1, 12, 0, tzinfo=timezone.utc),
        text=f"hello {msg_id}",
        media_type=None,
        reply_to_id=None,
        is_forward=False,
    )


class FakeActions:
    """Duck-typed TelegramActionService: paginates a per-chat message store.

    The store is newest first, as Telegram yields it; a page is at most
    ``limit`` messages strictly below the exclusive ``offset_id``. By default
    it comes back oldest first — the order the real ``read_history`` answers
    (tg_messenger ``history()`` reverses the page), which the export walker
    used to misread (#2064).
    """

    def __init__(
        self,
        messages_by_chat: dict[int, list[DialogMessage]],
        *,
        chronological: bool = True,
        refuse: set[str] | None = None,
    ):
        self._store = messages_by_chat
        self._chronological = chronological
        # Identifiers whose every read ends in a flood wait; the test keeps the
        # set and changes it between runs.
        self.refuse = refuse if refuse is not None else set()
        self.calls: list[dict] = []

    async def read_history(self, *, phone, chat_id, limit=50, offset_id=0):
        self.calls.append(
            {"chat_id": chat_id, "limit": limit, "offset_id": offset_id}
        )
        if chat_id in self.refuse:
            raise FloodWaitError(request=None, capture=68)
        dialog_id = self.resolve[chat_id]
        messages = self._store.get(dialog_id, [])
        page = [m for m in messages if m.id < offset_id] if offset_id else list(messages)
        page = page[:limit]
        if self._chronological:
            page.reverse()
        return MessagesResult(phone=phone, dialog_id=dialog_id, messages=page)

    resolve: dict = {}


def _fake_actions(messages_by_chat, resolve=None, *, chronological=True, refuse=None):
    actions = FakeActions(messages_by_chat, chronological=chronological, refuse=refuse)
    actions.resolve = resolve or {
        f"chat-{k}": k for k in messages_by_chat
    }
    return actions


# ---------------------------------------------------------------------------
# offset_date parsing
# ---------------------------------------------------------------------------


def test_parse_offset_date_accepts_iso_and_date_only():
    assert parse_export_offset_date("2026-01-01T00:00:00Z") == datetime(
        2026, 1, 1, tzinfo=timezone.utc
    )
    assert parse_export_offset_date("2026-01-01") == datetime(
        2026, 1, 1, tzinfo=timezone.utc
    )
    assert parse_export_offset_date(None) is None
    assert parse_export_offset_date("") is None


def test_parse_offset_date_rejects_garbage():
    with pytest.raises(ValueError, match="offset-date"):
        parse_export_offset_date("not-a-date")


# ---------------------------------------------------------------------------
# Pagination and output shape
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("chronological", [True, False], ids=["oldest-first", "newest-first"])
async def test_export_walks_full_history_in_pages(tmp_path, chronological):
    """Pages do not overlap whatever order they come in (#2064): 250 messages
    at 100/page are 3 reads, each starting at the smallest id of the page
    before, and every message is written once, newest first."""
    actions = _fake_actions(
        {1001: [_msg(i) for i in range(250, 0, -1)]}, chronological=chronological
    )
    out = tmp_path / "history.json"

    report = await export_chat_history(
        actions, phone="+7000", chat_identifiers=["chat-1001"], output_path=out
    )

    assert report.chats_processed == 1
    assert report.chats_skipped == 0
    assert report.messages_exported == 250
    assert [call["offset_id"] for call in actions.calls] == [0, 151, 51]
    data = json.loads(out.read_text(encoding="utf-8"))
    chat = data["chats"]["1001"]
    assert chat["chat_id"] == 1001
    assert chat["messages_exported"] == 250
    assert [record["id"] for record in chat["messages"]] == list(range(250, 0, -1))


async def test_export_limit_bounds_messages_per_chat(tmp_path):
    actions = _fake_actions({1002: [_msg(i, dialog_id=1002) for i in range(100, 0, -1)]})
    out = tmp_path / "limited.json"

    report = await export_chat_history(
        actions, phone="+7000", chat_identifiers=["chat-1002"], output_path=out, limit=25
    )

    assert report.messages_exported == 25
    data = json.loads(out.read_text(encoding="utf-8"))
    # The 25 newest (#2064): with the page order misread, the limit kept the
    # page's oldest messages.
    ids = [record["id"] for record in data["chats"]["1002"]["messages"]]
    assert ids == list(range(100, 75, -1))
    # The request asks for the limit alone, not a page of which 75 are dropped (#2275).
    assert [(call["limit"], call["offset_id"]) for call in actions.calls] == [(25, 0)]


async def test_export_limit_requests_only_remaining_messages_on_final_page(tmp_path):
    actions = _fake_actions({1001: [_msg(i) for i in range(200, 0, -1)]})
    out = tmp_path / "limited.json"

    report = await export_chat_history(
        actions, phone="+7000", chat_identifiers=["chat-1001"], output_path=out, limit=110
    )

    assert report.messages_exported == 110
    messages = json.loads(out.read_text(encoding="utf-8"))["chats"]["1001"]["messages"]
    assert [message["id"] for message in messages] == list(range(200, 90, -1))
    assert [(call["limit"], call["offset_id"]) for call in actions.calls] == [(100, 0), (10, 101)]


@pytest.mark.parametrize(
    ("limit", "calls", "ids"),
    [
        (5, [(100, 0), (100, 151)], list(range(100, 95, -1))),
        (110, [(100, 0), (100, 151), (60, 51)], list(range(100, 0, -1))),
    ],
    ids=["small-limit-scans-in-full-pages", "remainder-sizes-the-request"],
)
async def test_export_limit_with_offset_date_scans_the_newer_prefix_in_full_pages(
    tmp_path, limit, calls, ids
):
    """With ``--offset-date`` the newer-than-cutoff prefix is read in full
    pages — a skipped message costs the limit nothing — and the requests
    shrink only once the first kept record says how many remain (#2275)."""
    newer = datetime(2026, 3, 1, tzinfo=timezone.utc)
    actions = _fake_actions(
        {1001: [_msg(i, date=newer if i > 100 else None) for i in range(250, 0, -1)]}
    )
    out = tmp_path / "dated-limit.json"

    report = await export_chat_history(
        actions, phone="+7000", chat_identifiers=["chat-1001"], output_path=out,
        limit=limit, offset_date="2026-02-01",
    )

    assert report.messages_exported == len(ids)
    messages = json.loads(out.read_text(encoding="utf-8"))["chats"]["1001"]["messages"]
    assert [message["id"] for message in messages] == ids
    assert [(call["limit"], call["offset_id"]) for call in actions.calls] == calls


async def test_export_invalid_limit_rejected(tmp_path):
    actions = _fake_actions({})
    with pytest.raises(ValueError, match="limit"):
        await export_chat_history(
            actions, phone="+7000", chat_identifiers=["chat-1"],
            output_path=tmp_path / "x.json", limit=0,
        )


async def test_export_offset_date_keeps_only_older_messages(tmp_path):
    msgs = [
        _msg(10, dialog_id=1003, date=datetime(2026, 3, 1, tzinfo=timezone.utc)),
        _msg(9, dialog_id=1003, date=datetime(2026, 1, 1, tzinfo=timezone.utc)),
    ]
    actions = _fake_actions({1003: msgs})
    out = tmp_path / "dated.json"

    report = await export_chat_history(
        actions, phone="+7000", chat_identifiers=["chat-1003"],
        output_path=out, offset_date="2026-02-01",
    )

    assert report.messages_exported == 1
    data = json.loads(out.read_text(encoding="utf-8"))
    assert data["chats"]["1003"]["messages"][0]["id"] == 9


async def test_export_resume_skips_already_exported_chats(tmp_path):
    actions = _fake_actions({1005: [_msg(1, dialog_id=1005)]})
    out = tmp_path / "resume.json"

    await export_chat_history(
        actions, phone="+7000", chat_identifiers=["chat-1005"], output_path=out
    )
    report = await export_chat_history(
        actions, phone="+7000", chat_identifiers=["chat-1005"], output_path=out
    )

    assert report.chats_processed == 0
    assert report.chats_skipped == 1
    assert report.messages_exported == 0
    # The previous export survived the re-run.
    data = json.loads(out.read_text(encoding="utf-8"))
    assert data["chats"]["1005"]["messages_exported"] == 1


# Three channels, asked for by the id Telethon marks a channel with: -100<bare>.
_MARKED: tuple[str, ...] = ("-1001000009001", "-1001000009002", "-1001000009003")


def _channel_actions(refuse=None):
    """FakeActions serving the three channels, one message each."""
    return _fake_actions(
        {int(marked): [_msg(n, dialog_id=int(marked))] for n, marked in enumerate(_MARKED, 1)},
        resolve={marked: int(marked) for marked in _MARKED},
        refuse=refuse,
    )


@pytest.mark.parametrize(
    ("identifier", "key"),
    [
        ("1000009001", "-1001000009001"),
        ("-1001000009001", "-1001000009001"),
        ("9001", "9001"),
        ("-9001", "-9001"),
    ],
    ids=["bare-channel-id", "marked-channel-id", "user-id", "small-group-id"],
)
async def test_export_resume_knows_a_numeric_id_from_the_file(tmp_path, identifier, key):
    """#2081: the file is keyed by the marked id the read answered. A numeric
    id is matched against it offline, in every form the pool resolves it to —
    a channel (``-100<bare>``), a user (``<bare>``), a small group
    (``-<bare>``) — and the skip costs no read."""
    out = tmp_path / "prior.json"
    prior = {
        "chats": {
            key: {
                "chat_id": int(key), "chat_title": identifier,
                "messages_exported": 0, "messages": [],
            }
        }
    }
    out.write_text(json.dumps(prior), encoding="utf-8")
    actions = _fake_actions({int(key): []}, resolve={identifier: int(key)})

    report = await export_chat_history(
        actions, phone="+7000", chat_identifiers=[identifier], output_path=out
    )

    assert (report.chats_processed, report.chats_skipped) == (0, 1)
    assert actions.calls == []
    assert json.loads(out.read_text(encoding="utf-8")) == prior


@pytest.mark.parametrize("unreadable", [(), (_MARKED[0],)], ids=["intact", "first-chat-unreadable"])
async def test_export_resume_reads_only_the_chats_the_file_lacks(tmp_path, unreadable):
    """#2081: a run stopped at its third chat by a flood wait is resumed with
    one page, for the chat that is missing. The two chats in the file cost no
    read — nor does the first one once it has become unreadable, which used to
    stop the resume before the third chat. A resume of the finished file reads
    nothing."""
    refuse = {_MARKED[2]}
    actions = _channel_actions(refuse)
    chats = list(_MARKED)
    out = tmp_path / "resume.json"

    with pytest.raises(FloodWaitError):
        await export_chat_history(actions, phone="+7000", chat_identifiers=chats, output_path=out)
    actions.calls.clear()
    refuse.discard(_MARKED[2])
    refuse.update(unreadable)

    report = await export_chat_history(actions, phone="+7000", chat_identifiers=chats, output_path=out)

    assert (report.chats_processed, report.chats_skipped) == (1, 2)
    assert [call["chat_id"] for call in actions.calls] == [_MARKED[2]]
    assert set(json.loads(out.read_text(encoding="utf-8"))["chats"]) == set(chats)

    actions.calls.clear()
    report = await export_chat_history(actions, phone="+7000", chat_identifiers=chats, output_path=out)

    assert (report.chats_processed, report.chats_skipped) == (0, 3)
    assert actions.calls == []


async def test_export_no_resume_reexports(tmp_path):
    """With resume off nothing is skipped: a chat the file holds, and the same
    numeric id listed twice in one run, are each read again."""
    actions = _channel_actions()
    out = tmp_path / "fresh.json"

    await export_chat_history(actions, phone="+7000", chat_identifiers=list(_MARKED[:1]), output_path=out)
    actions.calls.clear()
    report = await export_chat_history(
        actions, phone="+7000", chat_identifiers=list(_MARKED[:1] * 2), output_path=out, resume=False
    )

    assert (report.chats_processed, report.chats_skipped) == (2, 0)
    assert len(actions.calls) == 2


async def test_export_empty_chat_writes_empty_list(tmp_path):
    actions = _fake_actions({1007: []})
    out = tmp_path / "empty.json"

    report = await export_chat_history(
        actions, phone="+7000", chat_identifiers=["chat-1007"], output_path=out
    )

    assert report.messages_exported == 0
    data = json.loads(out.read_text(encoding="utf-8"))
    assert data["chats"]["1007"]["messages"] == []


class _BoomOnSecondChat(FakeActions):
    """FakeActions whose walk of the second chat dies mid-run."""

    async def read_history(self, *, phone, chat_id, limit=50, offset_id=0):
        if chat_id == "chat-2002":
            raise RuntimeError("boom")
        return await super().read_history(
            phone=phone, chat_id=chat_id, limit=limit, offset_id=offset_id
        )


async def test_export_persists_each_chat_incrementally(tmp_path):
    """A crash mid-run must not discard chats exported earlier in the run —
    the resume promise holds for interrupted runs, not only completed ones
    (#1862 review)."""
    actions = _BoomOnSecondChat(
        {
            2001: [_msg(1, dialog_id=2001), _msg(2, dialog_id=2001)],
            2002: [_msg(3, dialog_id=2002)],
        }
    )
    actions.resolve = {"chat-2001": 2001, "chat-2002": 2002}
    out = tmp_path / "partial.json"

    with pytest.raises(RuntimeError, match="boom"):
        await export_chat_history(
            actions, phone="+7000", chat_identifiers=["chat-2001", "chat-2002"],
            output_path=out,
        )

    data = json.loads(out.read_text(encoding="utf-8"))
    assert "2001" in data["chats"]
    assert data["chats"]["2001"]["messages_exported"] == 2
    assert "2002" not in data["chats"]


async def test_export_failed_write_keeps_the_last_checkpoint(tmp_path):
    """#2073: the disk refuses the checkpoint that adds the second chat. The
    one before it stays whole, no temporary file is left, and the resume reads
    only the chat that is missing."""
    actions = _channel_actions()
    chats = list(_MARKED[:2])
    out = tmp_path / "checkpoint.json"

    await export_chat_history(actions, phone="+7000", chat_identifiers=chats[:1], output_path=out)
    actions.calls.clear()
    with disk_full(tmp_path), pytest.raises(OSError, match="File too large"):
        await export_chat_history(actions, phone="+7000", chat_identifiers=chats, output_path=out)

    assert set(json.loads(out.read_text(encoding="utf-8"))["chats"]) == set(chats[:1])
    assert [path.name for path in tmp_path.iterdir()] == ["checkpoint.json"]

    actions.calls.clear()
    report = await export_chat_history(actions, phone="+7000", chat_identifiers=chats, output_path=out)

    assert (report.chats_processed, report.chats_skipped) == (1, 1)
    assert [call["chat_id"] for call in actions.calls] == [chats[1]]
    assert set(json.loads(out.read_text(encoding="utf-8"))["chats"]) == set(chats)


async def test_export_multiple_chats_and_subdir_output(tmp_path):
    actions = _fake_actions(
        {
            2001: [_msg(1, dialog_id=2001)],
            2002: [_msg(2, dialog_id=2002), _msg(3, dialog_id=2002)],
        }
    )
    out = tmp_path / "datasets" / "multi.json"

    report = await export_chat_history(
        actions, phone="+7000", chat_identifiers=["chat-2001", "chat-2002"], output_path=out
    )

    assert report.chats_processed == 2
    assert report.messages_exported == 3
    data = json.loads(out.read_text(encoding="utf-8"))
    assert set(data["chats"]) == {"2001", "2002"}
