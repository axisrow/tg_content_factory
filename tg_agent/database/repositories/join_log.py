"""Repository for the join journal (#2154).

``TelegramActionService.join_dialog`` writes one row per event of an account's
join of a chat: ``reserved`` while a join is in flight (#2198), ``joined`` and
``requested`` when Telegram answered, later the anti-bot verdicts. The latest
row of an (account, chat) pair is the pair's status.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import TYPE_CHECKING

from tg_agent.database.pool import ReadConnection
from tg_agent.parsers import bare_channel_id
from tg_agent.utils.datetime import utc_isoformat

if TYPE_CHECKING:
    from tg_agent.database.facade import Database

#: The events that reached Telegram — what the join limit counts.
JOIN_EVENTS = ("joined", "requested")

#: The events of a pair whose account is in the chat, or was last seen in it — what
#: ``dialogs join-status --refresh`` re-checks (#2154). A request that still waits and
#: an account that is out are not members. ``pressed`` counts as one (#2297): the
#: challenge's button went out from the account, so it was in the chat to press it.
MEMBER_EVENTS = ("joined", "clean", "challenge", "restricted", "pressed")


class JoinLogRepository:
    """Record join events; answer what an account joined and when."""

    def __init__(
        self,
        db: ReadConnection,
        *,
        database: "Database | None" = None,
    ):
        self._db = db
        self._database = database

    async def record(
        self,
        *,
        phone: str,
        chat_id: int | None,
        event: str,
        at: datetime | None = None,
        target: str | None = None,
        bot_username: str | None = None,
        delay_sec: float | None = None,
        watched_sec: float | None = None,
        message_id: int | None = None,
        text: str | None = None,
        approves_request: int | None = None,
    ) -> int:
        """One event row — ``at`` defaults to now; ``target`` is what the join was asked by;
        ``approves_request`` marks the row as the approval of that ``requested`` row."""
        assert self._database is not None, "JoinLogRepository.record requires a Database reference"
        cur = await self._database.execute_write(
            "INSERT INTO join_log"
            "(phone, chat_id, target, event, at, bot_username, delay_sec, watched_sec, message_id, text,"
            " approves_request)"
            " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (phone, chat_id, target, event, utc_isoformat(at or datetime.now(timezone.utc)),
             bot_username, delay_sec, watched_sec, message_id, text, approves_request),
        )
        return int(cur.lastrowid or 0)

    async def reserve_slot(
        self,
        phone: str,
        *,
        target: str,
        since: datetime,
        limit: int,
        now: datetime,
        ttl: timedelta,
    ) -> int | None:
        """Take the account's next join slot atomically, or ``None`` when the
        limit is full (#2198).

        The limit's check and the slot's row are one write (``BEGIN IMMEDIATE``):
        a concurrent join — in this process or another — cannot slip into the
        same free slot between the count and the insert. The row is an ordinary
        ``join_log`` row with the ``reserved`` event: ``joins_since`` does not
        count it, this check does while the row is fresh (younger than ``ttl``)
        — a join whose process died mid-call frees the slot once its reservation
        is stale. The release is :meth:`release_reservation`.
        """
        assert self._database is not None, "JoinLogRepository.reserve_slot requires a Database reference"
        async with self._database.transaction() as conn:
            marks = ", ".join("?" for _ in JOIN_EVENTS)
            cur = await conn.execute(
                "SELECT COUNT(*) FROM join_log"
                f" WHERE phone = ? AND at >= ? AND event IN ({marks}) AND approves_request IS NULL",
                (phone, utc_isoformat(since), *JOIN_EVENTS),
            )
            counted = await cur.fetchone()
            joins = int(counted[0]) if counted is not None else 0
            cur = await conn.execute(
                "SELECT COUNT(*) FROM join_log WHERE phone = ? AND event = 'reserved' AND at >= ?",
                (phone, utc_isoformat(now - ttl)),
            )
            counted = await cur.fetchone()
            reserved = int(counted[0]) if counted is not None else 0
            if joins + reserved >= limit:
                return None
            cur = await conn.execute(
                "INSERT INTO join_log (phone, chat_id, target, event, at)"
                " VALUES (?, NULL, ?, 'reserved', ?)",
                (phone, target, utc_isoformat(now)),
            )
            return int(cur.lastrowid or 0)

    async def release_reservation(self, row_id: int) -> None:
        """Drop the reservation of a join that did not happen — a refusal before
        Telegram answered — or whose real journal row now stands in its place.
        The ``event = 'reserved'`` guard leaves a real join's row deletable by
        no release."""
        assert self._database is not None, (
            "JoinLogRepository.release_reservation requires a Database reference"
        )
        await self._database.execute_write(
            "DELETE FROM join_log WHERE id = ? AND event = 'reserved'", (row_id,)
        )

    async def joins_since(self, phone: str, *, since: datetime) -> list[dict]:
        """The account's joins at or after ``since``, oldest first — one row per join.

        A join is its ``requested`` or its ``joined`` row. The ``joined`` row that
        completes the account's own request of the same chat — an admin approved it
        (#2154) — is that request's outcome, not a second join: the limit does not
        count it, and an approval a day late spends nothing. The row says so itself
        (``approves_request``): a join of the account's own after a declined request is
        a join like any other.
        """
        marks = ", ".join("?" for _ in JOIN_EVENTS)
        cur = await self._db.execute(
            f"SELECT p.id, p.phone, p.chat_id, p.target, p.event, p.at FROM join_log p"
            f" WHERE p.phone = ? AND p.at >= ? AND p.event IN ({marks}) AND p.approves_request IS NULL"
            " ORDER BY p.at, p.id",
            (phone, utc_isoformat(since), *JOIN_EVENTS),
        )
        return [dict(row) for row in await cur.fetchall()]

    async def latest_per_chat(
        self, *, phone: str | None = None, limit: int = 200, events: tuple[str, ...] | None = None
    ) -> list[dict]:
        """The latest row of each (account, chat) pair, newest first: the pairs' statuses.
        ``events`` keeps only the pairs whose status is one of them.

        A row that names no chat (a request by an invite link) is a pair of its own:
        its key is the row id behind a text prefix, which no chat id can equal. A
        request an approval names (``approves_request``) is settled — the latest event
        of that request's pair is the approval, wherever it was journaled — and no
        longer reads as a pair waiting for an admin for ever (#2165).
        """
        where = " WHERE NOT EXISTS (SELECT 1 FROM join_log a WHERE a.approves_request = j.id)"
        args: list = []
        if events:
            where += f" AND j.event IN ({', '.join('?' for _ in events)})"
            args += tuple(events)
        cur = await self._db.execute(
            "SELECT j.* FROM join_log j JOIN ("
            " SELECT phone, COALESCE(chat_id, 'row:' || id) AS chat, MAX(id) AS id FROM join_log"
            " WHERE (? IS NULL OR phone = ?) GROUP BY phone, chat"
            f") last ON last.id = j.id{where} ORDER BY j.at DESC, j.id DESC LIMIT ?",
            (phone, phone, *args, limit),
        )
        return [dict(row) for row in await cur.fetchall()]

    async def pressed_labels(self, phone: str, chat_id: int) -> list[str]:
        """The labels the account pressed in the chat, newest first and once each
        (#2297) — what a later press of the chat matches a challenge's button by.

        Read by event, not by the pair's status: a pair a re-check closed ``clean``, or
        one standing in a new challenge, keeps what it pressed.
        """
        cur = await self._db.execute(
            "SELECT text FROM join_log WHERE phone = ? AND chat_id = ? AND event = 'pressed'"
            " AND text IS NOT NULL ORDER BY id DESC",
            (phone, chat_id),
        )
        return list(dict.fromkeys(row["text"] for row in await cur.fetchall()))

    async def latest_request(self, chat_id: int) -> dict | None:
        """The newest pair whose status is still a ``requested`` join of the chat (a marked
        ``-100…`` id) — the request the collection queue waits for (#2154) — or ``None``.

        ``None`` too once any account of the chat is a member: the chat is read then,
        and another account's waiting request does not stop it.
        """
        member_marks = ", ".join("?" for _ in MEMBER_EVENTS)
        cur = await self._db.execute(
            "SELECT j.* FROM join_log j JOIN ("
            " SELECT phone, MAX(id) AS id FROM join_log WHERE chat_id = ? GROUP BY phone"
            ") last ON last.id = j.id WHERE j.event = 'requested'"
            " AND NOT EXISTS (SELECT 1 FROM join_log m JOIN ("
            " SELECT phone, MAX(id) AS id FROM join_log WHERE chat_id = ? GROUP BY phone"
            f") mine ON mine.id = m.id WHERE m.event IN ({member_marks}))"
            " ORDER BY j.id DESC LIMIT 1",
            (chat_id, chat_id, *MEMBER_EVENTS),
        )
        row = await cur.fetchone()
        return dict(row) if row is not None else None

    async def describe(self, rows: list[dict]) -> None:
        """Name the chats of :meth:`latest_per_chat` rows in place: ``username``, ``title``.

        A tracked channel (``channels``) names its chat, else any account's ``dialog_cache``
        row as ``sent-list`` does; a chat nothing knows keeps ``None``. No Telegram request.
        """
        ids = sorted({bare_channel_id(row["chat_id"]) for row in rows if row["chat_id"] is not None})
        names: dict[int, dict] = {}
        if ids:
            marks = ", ".join("?" for _ in ids)
            for sql, id_column in (
                (f"SELECT channel_id, username, title FROM channels WHERE channel_id IN ({marks})", "channel_id"),
                (f"SELECT dialog_id, username, title FROM dialog_cache WHERE dialog_id IN ({marks})", "dialog_id"),
            ):
                cur = await self._db.execute(sql, tuple(ids))
                for found in await cur.fetchall():
                    # The first row that carries a username settles the address.
                    info = names.setdefault(found[id_column], {"username": None, "title": found["title"]})
                    if found["username"] and not info["username"]:
                        info["username"] = found["username"]
        for row in rows:
            row.update(username=None, title=None)
            if row["chat_id"] is not None:
                row.update(names.get(bare_channel_id(row["chat_id"]), {}))
