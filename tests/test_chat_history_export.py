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
from tg_agent.services.telegram_actions import TelegramActionTopicNotFoundError


def _msg(
    msg_id: int, *, dialog_id: int = 1001, date: datetime | None = None, grouped_id: int | None = None
) -> DialogMessage:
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
        grouped_id=grouped_id,
    )


class FakeActions:
    """Duck-typed TelegramActionService: paginates a per-chat message store.

    The store is newest first, as Telegram yields it; a page is at most
    ``limit`` messages strictly below the exclusive ``offset_id``. By default
    it comes back oldest first — the order the real ``read_history`` answers
    (tg_messenger ``history()`` reverses the page), which the export walker
    used to misread (#2064).

    A forum's threads are ``topics`` — ``{dialog id: {topic id: [messages]}}``
    (#2284): a page asked for with ``topic_id`` is served from the thread
    alone. ``get_forum_topic`` refuses the ids in ``missing_topics`` the way
    Telegram's lookup answers no live topic for them.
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
        self.topics: dict[int, dict[int, list[DialogMessage]]] = {}
        self.missing_topics: set[int] = set()
        self.topic_checks: list[int] = []

    async def read_history(self, *, phone, chat_id, limit=50, offset_id=0, topic_id=None):
        self.calls.append(
            {"chat_id": chat_id, "limit": limit, "offset_id": offset_id, "topic_id": topic_id}
        )
        if chat_id in self.refuse:
            raise FloodWaitError(request=None, capture=68)
        dialog_id = self.resolve[chat_id]
        if topic_id is None:
            messages = self._store.get(dialog_id, [])
        else:
            messages = self.topics.get(dialog_id, {}).get(topic_id, [])
        page = [m for m in messages if m.id < offset_id] if offset_id else list(messages)
        page = page[:limit]
        if self._chronological:
            page.reverse()
        return MessagesResult(phone=phone, dialog_id=dialog_id, messages=page)

    async def get_forum_topic(self, *, phone, chat_id, topic_id):
        self.topic_checks.append(topic_id)
        if topic_id in self.missing_topics:
            raise TelegramActionTopicNotFoundError(chat_id, topic_id)
        return None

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
    # Without a topic the file is what it always was (#2284): chats alone.
    assert set(data) == {"chats"}
    chat = data["chats"]["1001"]
    assert chat["chat_id"] == 1001
    assert chat["messages_exported"] == 250
    assert [record["id"] for record in chat["messages"]] == list(range(250, 0, -1))


async def test_export_records_name_the_album(tmp_path):
    """#2343: a record carries the album its message belongs to — `grouped_id`,
    the same on every photo of the album, `null` for a single post — as its
    last field; the file no longer lists an album as unrelated single photos."""
    album = 5900000001
    actions = _fake_actions({
        1001: [_msg(4, grouped_id=album), _msg(3, grouped_id=album), _msg(2), _msg(1)],
    })
    out = tmp_path / "album.json"

    await export_chat_history(
        actions, phone="+7000", chat_identifiers=["chat-1001"], output_path=out
    )

    records = json.loads(out.read_text(encoding="utf-8"))["chats"]["1001"]["messages"]
    assert [list(record)[-1] for record in records] == ["grouped_id"] * 4
    assert [(record["id"], record["grouped_id"]) for record in records] == [
        (4, album), (3, album), (2, None), (1, None),
    ]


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

    async def read_history(self, *, phone, chat_id, limit=50, offset_id=0, topic_id=None):
        if chat_id == "chat-2002":
            raise RuntimeError("boom")
        return await super().read_history(
            phone=phone, chat_id=chat_id, limit=limit, offset_id=offset_id, topic_id=topic_id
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


# ---------------------------------------------------------------------------
# One forum topic (#2284)
# ---------------------------------------------------------------------------

#: One forum — the id Telethon marks a channel with — with two topics. A topic's
#: posts are numbered in the chat's own sequence, so the topics' ids interleave.
_FORUM = -1001900000107
_OTHER_FORUM = -1001900000108
_TOPIC_A = 11
_TOPIC_B = 22


def _forum_actions(
    topics: dict[int, list[DialogMessage]], *, dialog_id: int = _FORUM, chronological: bool = True
) -> FakeActions:
    """FakeActions over a forum. ``topics`` is ``{topic id: [messages]}``; the
    chat's own history holds every post of every topic — what a page asked
    without the topic is answered from."""
    every = sorted(
        (message for messages in topics.values() for message in messages),
        key=lambda message: message.id,
        reverse=True,
    )
    actions = _fake_actions({dialog_id: every}, chronological=chronological)
    actions.resolve = {str(dialog_id): dialog_id}
    actions.topics = {dialog_id: topics}
    return actions


def _posts(count: int, *, first_id: int, step: int = 1) -> list[DialogMessage]:
    """``count`` posts of a topic, newest first, ``step`` apart in the chat's ids."""
    return [
        _msg(message_id, dialog_id=_FORUM)
        for message_id in range(first_id + step * (count - 1), first_id - 1, -step)
    ]


async def _export_topic(actions, out, topic_id, *, identifier=str(_FORUM), **options):
    return await export_chat_history(
        actions, phone="+7000", chat_identifiers=[identifier], output_path=out,
        topic_id=topic_id, **options,
    )


def _exported_topics(out, dialog_id: int = _FORUM) -> dict:
    """``{topic id: [message ids]}`` the file holds for one chat."""
    return {
        int(topic): [record["id"] for record in entry["messages"]]
        for topic, entry in json.loads(out.read_text(encoding="utf-8"))["topics"][str(dialog_id)].items()
    }


async def test_export_topic_reads_its_thread_and_nothing_else_of_the_chat(tmp_path):
    """#2284: `--topic-id` writes the one topic asked for. Every page is asked
    for by the topic — a page that forgot it would be answered from the chat's
    history, where the other topic's posts are."""
    actions = _forum_actions({
        _TOPIC_A: [_msg(30, dialog_id=_FORUM), _msg(10, dialog_id=_FORUM)],
        _TOPIC_B: [_msg(29, dialog_id=_FORUM), _msg(11, dialog_id=_FORUM)],
    })
    out = tmp_path / "topic.json"

    report = await _export_topic(actions, out, _TOPIC_A)

    assert (report.chats_processed, report.chats_skipped, report.messages_exported) == (1, 0, 2)
    data = json.loads(out.read_text(encoding="utf-8"))
    assert set(data) == {"topics"}
    entry = data["topics"][str(_FORUM)][str(_TOPIC_A)]
    assert (entry["chat_id"], entry["topic_id"], entry["chat_title"]) == (_FORUM, _TOPIC_A, str(_FORUM))
    assert [record["id"] for record in entry["messages"]] == [30, 10]
    assert actions.calls == [
        {"chat_id": str(_FORUM), "limit": 100, "offset_id": 0, "topic_id": _TOPIC_A}
    ]
    assert actions.topic_checks == [_TOPIC_A]


@pytest.mark.parametrize("chronological", [True, False], ids=["oldest-first", "newest-first"])
async def test_export_topic_pages_meet_without_a_gap_or_a_duplicate(tmp_path, chronological):
    """250 posts of topic A interlaced with 250 of topic B in the chat's ids:
    three pages, each starting below the smallest id of the page before, and
    the file carries A's ids once each — none of B's where they interleave."""
    actions = _forum_actions(
        {_TOPIC_A: _posts(250, first_id=2, step=2), _TOPIC_B: _posts(250, first_id=1, step=2)},
        chronological=chronological,
    )
    out = tmp_path / "topic.json"

    report = await _export_topic(actions, out, _TOPIC_A)

    assert report.messages_exported == 250
    assert [(call["offset_id"], call["topic_id"]) for call in actions.calls] == [
        (0, _TOPIC_A), (302, _TOPIC_A), (102, _TOPIC_A),
    ]
    assert _exported_topics(out) == {_TOPIC_A: list(range(500, 0, -2))}


async def test_export_topic_limit_bounds_the_topic_and_sizes_each_request(tmp_path):
    """`--limit` is the topic's bound, and every request asks for what the limit
    still lacks (#2275): 110 posts are two requests, of 100 and of 10."""
    actions = _forum_actions({_TOPIC_A: _posts(250, first_id=2, step=2)})
    out = tmp_path / "topic.json"

    report = await _export_topic(actions, out, _TOPIC_A, limit=110)

    assert report.messages_exported == 110
    assert _exported_topics(out) == {_TOPIC_A: list(range(500, 280, -2))}
    assert [(call["limit"], call["offset_id"], call["topic_id"]) for call in actions.calls] == [
        (100, 0, _TOPIC_A), (10, 302, _TOPIC_A),
    ]


async def test_export_topic_keeps_only_what_is_before_the_offset_date(tmp_path):
    newer = datetime(2026, 3, 1, tzinfo=timezone.utc)
    actions = _forum_actions({
        _TOPIC_A: [_msg(i, dialog_id=_FORUM, date=newer if i > 250 else None) for i in range(500, 1, -2)]
    })
    out = tmp_path / "topic.json"

    report = await _export_topic(actions, out, _TOPIC_A, offset_date="2026-02-01")

    assert report.messages_exported == 125
    assert _exported_topics(out) == {_TOPIC_A: list(range(250, 0, -2))}


async def test_topics_of_one_chat_resume_separately(tmp_path):
    """#2284: topic A is exported, then B into the same file, then both are asked
    for again. Each keeps its own posts, and each re-run is skipped without a
    request: a finished topic neither stands in for its chat's other topic nor
    is replaced by it."""
    actions = _forum_actions({
        _TOPIC_A: [_msg(30, dialog_id=_FORUM), _msg(10, dialog_id=_FORUM)],
        _TOPIC_B: [_msg(29, dialog_id=_FORUM), _msg(11, dialog_id=_FORUM)],
    })
    out = tmp_path / "forum.json"

    await _export_topic(actions, out, _TOPIC_A)
    report = await _export_topic(actions, out, _TOPIC_B)

    assert (report.chats_processed, report.chats_skipped) == (1, 0)
    assert _exported_topics(out) == {_TOPIC_A: [30, 10], _TOPIC_B: [29, 11]}

    actions.calls.clear()
    for topic_id in (_TOPIC_A, _TOPIC_B):
        report = await _export_topic(actions, out, topic_id)
        assert (report.chats_processed, report.chats_skipped) == (0, 1)
    assert actions.calls == []
    assert _exported_topics(out) == {_TOPIC_A: [30, 10], _TOPIC_B: [29, 11]}


async def test_a_topic_listed_twice_in_one_run_is_exported_once(tmp_path):
    """The resume key is one in the file and in the run: the entry a run has just
    written is what its second listing is checked against — no page, no lookup."""
    actions = _forum_actions({_TOPIC_A: [_msg(30, dialog_id=_FORUM)]})
    out = tmp_path / "twice.json"

    report = await export_chat_history(
        actions, phone="+7000", chat_identifiers=[str(_FORUM), str(_FORUM)],
        output_path=out, topic_id=_TOPIC_A,
    )

    assert (report.chats_processed, report.chats_skipped, report.messages_exported) == (1, 1, 1)
    assert len(actions.calls) == 1
    assert actions.topic_checks == [_TOPIC_A]


async def test_the_same_topic_id_in_another_chat_is_another_export(tmp_path):
    """The resume key is the pair (chat, topic): topic 11 exported from one
    forum does not stand for topic 11 of another."""
    first = _forum_actions({_TOPIC_A: [_msg(30, dialog_id=_FORUM)]})
    second = _forum_actions(
        {_TOPIC_A: [_msg(7, dialog_id=_OTHER_FORUM)]}, dialog_id=_OTHER_FORUM
    )
    out = tmp_path / "forums.json"

    await _export_topic(first, out, _TOPIC_A)
    report = await _export_topic(second, out, _TOPIC_A, identifier=str(_OTHER_FORUM))

    assert (report.chats_processed, report.chats_skipped, report.messages_exported) == (1, 0, 1)
    assert _exported_topics(out) == {_TOPIC_A: [30]}
    assert _exported_topics(out, _OTHER_FORUM) == {_TOPIC_A: [7]}


async def test_a_topic_neither_stands_for_its_chat_nor_the_chat_for_it(tmp_path):
    """The two scopes are two locations in one file. After a topic export a
    chat-wide run still reads the chat; after it the other topic is still read —
    nothing is skipped across the scopes and nothing is replaced."""
    actions = _forum_actions({
        _TOPIC_A: [_msg(30, dialog_id=_FORUM), _msg(10, dialog_id=_FORUM)],
        _TOPIC_B: [_msg(29, dialog_id=_FORUM), _msg(11, dialog_id=_FORUM)],
    })
    out = tmp_path / "scopes.json"

    await _export_topic(actions, out, _TOPIC_A)
    report = await export_chat_history(
        actions, phone="+7000", chat_identifiers=[str(_FORUM)], output_path=out
    )
    assert (report.chats_processed, report.chats_skipped, report.messages_exported) == (1, 0, 4)
    report = await _export_topic(actions, out, _TOPIC_B)
    assert (report.chats_processed, report.chats_skipped) == (1, 0)

    data = json.loads(out.read_text(encoding="utf-8"))
    assert set(data) == {"chats", "topics"}
    assert [record["id"] for record in data["chats"][str(_FORUM)]["messages"]] == [30, 29, 11, 10]
    assert _exported_topics(out) == {_TOPIC_A: [30, 10], _TOPIC_B: [29, 11]}


@pytest.mark.parametrize("exported_first", [(), (_TOPIC_B,)], ids=["fresh-file", "beside-an-exported-topic"])
async def test_a_missing_topic_is_an_error_and_leaves_no_entry(tmp_path, exported_first):
    """#2284: an id Telegram answers no live topic for is an error — never a
    chat-wide export, never a successful empty topic. What the file held stays,
    byte for byte — absent, when it held nothing."""
    actions = _forum_actions({_TOPIC_B: [_msg(29, dialog_id=_FORUM)]})
    actions.missing_topics.add(_TOPIC_A)
    out = tmp_path / "missing.json"
    for topic_id in exported_first:
        await _export_topic(actions, out, topic_id)
    actions.calls.clear()
    actions.topic_checks.clear()
    before = out.read_bytes() if out.exists() else None

    with pytest.raises(TelegramActionTopicNotFoundError, match=str(_TOPIC_A)):
        await _export_topic(actions, out, _TOPIC_A)

    assert [call["topic_id"] for call in actions.calls] == [_TOPIC_A]
    assert actions.topic_checks == [_TOPIC_A]
    assert (out.read_bytes() if out.exists() else None) == before


async def test_a_confirmed_topic_nobody_posted_in_is_an_empty_export(tmp_path):
    """The page of an empty topic and that of a missing one come back alike:
    the lookup is what tells them apart, and a topic it confirms is recorded."""
    actions = _forum_actions({_TOPIC_A: []})
    out = tmp_path / "empty.json"

    report = await _export_topic(actions, out, _TOPIC_A)

    assert (report.chats_processed, report.messages_exported) == (1, 0)
    assert _exported_topics(out) == {_TOPIC_A: []}
    assert actions.topic_checks == [_TOPIC_A]


@pytest.mark.parametrize("topic_id", [0, -1])
async def test_export_non_positive_topic_id_is_refused_before_any_request(tmp_path, topic_id):
    actions = _forum_actions({_TOPIC_A: [_msg(30, dialog_id=_FORUM)]})
    out = tmp_path / "refused.json"

    with pytest.raises(ValueError, match="topic-id"):
        await _export_topic(actions, out, topic_id)

    assert actions.calls == []
    assert actions.topic_checks == []
    assert not out.exists()


async def test_a_topic_asked_for_by_username_resumes_on_its_one_page(tmp_path):
    """A chat asked for by its username is known to the file only once its page
    answered the dialog id (#2081). That page is the whole cost of finding out:
    an exported topic is neither paged again nor looked up again."""
    actions = _forum_actions({_TOPIC_A: [_msg(30, dialog_id=_FORUM)]})
    actions.resolve["@forum"] = _FORUM
    out = tmp_path / "resume.json"
    await _export_topic(actions, out, _TOPIC_A, identifier="@forum")
    actions.calls.clear()

    report = await _export_topic(actions, out, _TOPIC_A, identifier="@forum")

    assert (report.chats_processed, report.chats_skipped) == (0, 1)
    assert [call["topic_id"] for call in actions.calls] == [_TOPIC_A]
    assert actions.topic_checks == [_TOPIC_A]
