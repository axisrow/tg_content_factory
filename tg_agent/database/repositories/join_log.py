"""Repository for the join journal (#2154).

``TelegramActionService.join_dialog`` writes one row per event of an account's
join of a chat: ``joined`` and ``requested`` when Telegram answered, later the
anti-bot verdicts. The latest row of an (account, chat) pair is the pair's
status.
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import TYPE_CHECKING

from tg_agent.database.pool import ReadConnection
from tg_agent.parsers import bare_channel_id
from tg_agent.utils.datetime import utc_isoformat

if TYPE_CHECKING:
    from tg_agent.database.facade import Database

#: The events that reached Telegram — what the join limit counts.
JOIN_EVENTS = ("joined", "requested")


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
        bot_username: str | None = None,
        delay_sec: float | None = None,
        watched_sec: float | None = None,
        message_id: int | None = None,
        text: str | None = None,
    ) -> int:
        """One event row — ``at`` defaults to now; returns the row id."""
        assert self._database is not None, "JoinLogRepository.record requires a Database reference"
        cur = await self._database.execute_write(
            "INSERT INTO join_log"
            "(phone, chat_id, event, at, bot_username, delay_sec, watched_sec, message_id, text)"
            " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (phone, chat_id, event, utc_isoformat(at or datetime.now(timezone.utc)),
             bot_username, delay_sec, watched_sec, message_id, text),
        )
        return int(cur.lastrowid or 0)

    async def joins_since(self, phone: str, *, since: datetime) -> list[dict]:
        """The account's ``joined``/``requested`` rows at or after ``since``, oldest first."""
        marks = ", ".join("?" for _ in JOIN_EVENTS)
        cur = await self._db.execute(
            f"SELECT id, phone, chat_id, event, at FROM join_log"
            f" WHERE phone = ? AND at >= ? AND event IN ({marks}) ORDER BY at, id",
            (phone, utc_isoformat(since), *JOIN_EVENTS),
        )
        return [dict(row) for row in await cur.fetchall()]

    async def latest_per_chat(self, *, phone: str | None = None, limit: int = 200) -> list[dict]:
        """The latest row of each (account, chat) pair, newest first: the pairs' statuses."""
        cur = await self._db.execute(
            "SELECT j.* FROM join_log j JOIN ("
            " SELECT phone, COALESCE(chat_id, 0) AS chat, MAX(id) AS id FROM join_log"
            " WHERE (? IS NULL OR phone = ?) GROUP BY phone, chat"
            ") last ON last.id = j.id ORDER BY j.at DESC, j.id DESC LIMIT ?",
            (phone, phone, limit),
        )
        return [dict(row) for row in await cur.fetchall()]

    async def describe(self, rows: list[dict]) -> None:
        """Name the chats of :meth:`latest_per_chat` rows in place: ``username``, ``title``.

        A tracked channel (``channels``) names its chat; any other chat keeps
        ``None`` and the report shows its id. No Telegram request.
        """
        ids = sorted({bare_channel_id(row["chat_id"]) for row in rows if row["chat_id"] is not None})
        names: dict[int, tuple] = {}
        if ids:
            marks = ", ".join("?" for _ in ids)
            cur = await self._db.execute(
                f"SELECT channel_id, username, title FROM channels WHERE channel_id IN ({marks})", tuple(ids)
            )
            names = {row["channel_id"]: (row["username"] or None, row["title"]) for row in await cur.fetchall()}
        for row in rows:
            name = names.get(bare_channel_id(row["chat_id"])) if row["chat_id"] is not None else None
            row.update(username=name[0] if name else None, title=name[1] if name else None)
