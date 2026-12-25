"""Repository for the sent-messages registry (#1893).

The send layer records every outgoing message here the moment it is
delivered — what, when, from which account, through which feature. The
deletion fact itself lives in ``observed_deletions`` (deletion capture);
this store only joins it for reports, so nothing is duplicated and the
registry stays a pure accounting of sends.
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import TYPE_CHECKING, Sequence

from tg_agent.database.pool import ReadConnection
from tg_agent.database.repositories.message_analytics import MessageAnalyticsMixin
from tg_agent.parsers import bare_channel_id, marked_channel_id
from tg_agent.utils.datetime import utc_isoformat

if TYPE_CHECKING:
    from tg_agent.database.facade import Database

#: One registry row per message id, as a send leaves it. A row that is there
#: stays as it is.
_INSERT_SQL = (
    "INSERT OR IGNORE INTO sent_messages"
    "(phone, chat_id, message_id, chat_type, recipient, text, media_type, source, ref, sent_at)"
    " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
)


def _per_row_media(
    message_ids: list[int], media_type: Sequence[str | None] | None
) -> list[str | None]:
    """The media class of each sent message (#2470), aligned with the ids.

    ``None`` records NULL for every row — a text send, or a boundary whose
    answer held no message objects. A sequence must name one class per id:
    a mismatch is a caller bug and refuses the write.
    """
    if media_type is None:
        return [None] * len(message_ids)
    classes = list(media_type)
    if len(classes) != len(message_ids):
        raise ValueError(
            f"media_type names {len(classes)} class(es) for {len(message_ids)} message id(s)"
        )
    return classes


def _where_account_and_chat(phone: str, chat_id: int | None) -> tuple[str, list[object]]:
    """``(sql, params)`` naming one account's rows of one chat — the registry's
    own identity without the message id. A private chat keeps no chat id."""
    if chat_id is None:
        return "phone = ? AND chat_id IS NULL", [phone]
    return "phone = ? AND chat_id = ?", [phone, chat_id]


class SentMessagesRepository:
    """Record outgoing sends and answer "what did we send" for reports."""

    def __init__(
        self,
        db: ReadConnection,
        *,
        database: "Database | None" = None,
    ):
        self._db = db
        self._database = database

    async def record_many(
        self,
        phone: str,
        chat_id: int | None,
        message_ids: list[int],
        *,
        chat_type: str,
        source: str,
        recipient: str | None = None,
        text: str | None = None,
        media_type: Sequence[str | None] | None = None,
        ref: str | None = None,
        sent_at: datetime | None = None,
    ) -> int:
        """Fan one delivery out to one row per message id; return rows added.

        ``chat_id`` follows the ``observed_deletions`` shape — the marked
        ``-100…`` form for channels/supergroups, NULL for DMs and small
        groups — so the report join needs no normalization. One
        ``executemany_write`` per batch (one lock + one commit), mirroring
        ``ObservedDeletionsRepository.record_many``. ``media_type`` names one
        class per id in the store's vocabulary (#2470) — ``None`` for a text
        send.
        """
        if not message_ids:
            return 0
        assert self._database is not None, (
            "SentMessagesRepository.record_many requires a Database reference"
        )
        stamp = utc_isoformat(sent_at or datetime.now(timezone.utc))
        media = _per_row_media(message_ids, media_type)
        seq = [
            (phone, chat_id, message_id, chat_type, recipient, text, media_kind, source, ref, stamp)
            for message_id, media_kind in zip(message_ids, media, strict=True)
        ]
        cur = await self._database.executemany_write(_INSERT_SQL, seq)
        return cur.rowcount if cur.rowcount and cur.rowcount > 0 else 0

    async def claim_for_ref(
        self,
        phone: str,
        chat_id: int | None,
        message_ids: list[int],
        *,
        ref: str | None,
        chat_type: str,
        source: str,
        recipient: str | None = None,
        text: str | None = None,
        media_type: Sequence[str | None] | None = None,
        sent_at: datetime | None = None,
    ) -> str | None:
        """Record ``message_ids`` for ``ref``, or say whose they already are
        (#2330 review): the other ref when the registry holds one of the ids
        for it, ``None`` when every id is (now) recorded for ``ref``.

        The confirmation of a scheduled photo asks this with the post it read
        in the chat, before it completes the item. Who holds the ids is read
        and the rows are written in one transaction: the worker's tick and a
        targeted run, each on a connection of its own, confirming one post for
        two items — the first records it, the second reads whose it is. A row
        that is there with no ref takes this one, so every later read finds
        whose the post is. A contested claim writes nothing.
        """
        if not message_ids:
            return None
        assert self._database is not None, (
            "SentMessagesRepository.claim_for_ref requires a Database reference"
        )
        ids = [int(message_id) for message_id in message_ids]
        marks = ", ".join("?" * len(ids))
        scope, scoped = _where_account_and_chat(phone, chat_id)
        stamp = utc_isoformat(sent_at or datetime.now(timezone.utc))
        media = _per_row_media(ids, media_type)
        seq = [
            (phone, chat_id, message_id, chat_type, recipient, text, media_kind, source, ref, stamp)
            for message_id, media_kind in zip(ids, media, strict=True)
        ]
        async with self._database.transaction() as conn:
            cur = await conn.execute(
                f"SELECT message_id, ref FROM sent_messages WHERE {scope} AND message_id IN ({marks})",
                (*scoped, *ids),
            )
            rows = await cur.fetchall()
            held: str | None = next(
                (row["ref"] for row in rows if row["ref"] not in (None, ref)), None
            )
            if held is None:
                await conn.executemany(_INSERT_SQL, seq)
                await conn.execute(
                    f"UPDATE sent_messages SET ref = ? WHERE {scope} AND message_id IN ({marks})"
                    " AND ref IS NULL",
                    (ref, *scoped, *ids),
                )
        return held

    async def list(
        self,
        *,
        phone: str | None = None,
        chat_id: int | None = None,
        message_id: int | None = None,
        source: str | None = None,
        date_from: str | None = None,
        date_to: str | None = None,
        limit: int = 200,
    ) -> list[dict]:
        """Registry rows, newest first, each with its observed deletion status.

        The join mirrors how the deletion pipeline names chats: a registry row
        matches a deletion only when message id AND chat shape agree — a
        channel deletion of the same id never lands on a DM row and vice
        versa. The observer's phone does not participate for channels: the
        account that sees a channel deletion is usually a peer pool account,
        not the sender (#1898), and "any account saw it deleted" is deleted —
        the same semantics as ``messages wait``. NULL-chat rows (dm/
        small-group) are the exception — their message ids are per-account
        sequences, so there the phone must match. The correlated scalar
        subquery rides the ``observed_deletions_message`` index per emitted
        row (a GROUP BY over the whole table would run per report forever —
        both stores are unpruned); MIN collapses multiple observers to the
        earliest ``deleted_at``.
        """
        sql = (
            "SELECT sm.phone, sm.chat_id, sm.message_id, sm.chat_type, sm.recipient,"
            " sm.text, sm.source, sm.ref, sm.sent_at,"
            " (SELECT MIN(od.deleted_at) FROM observed_deletions od"
            "  WHERE od.message_id = sm.message_id AND od.chat_id IS sm.chat_id"
            "  AND (od.chat_id IS NOT NULL OR od.phone = sm.phone)) AS deleted_at,"
            " sm.media_type"
            " FROM sent_messages sm"
            " WHERE 1=1"
        )
        params: list[object] = []
        if phone is not None:
            sql += " AND sm.phone=?"
            params.append(phone)
        if chat_id is not None:
            sql += " AND sm.chat_id=?"
            params.append(chat_id)
        if message_id is not None:
            sql += " AND sm.message_id=?"
            params.append(message_id)
        if source is not None:
            sql += " AND sm.source=?"
            params.append(source)
        if date_from is not None:
            sql += " AND sm.sent_at>=?"
            params.append(MessageAnalyticsMixin._normalize_date_from(date_from))
        if date_to is not None:
            # Date-only bounds go exclusive next-day, ISO datetimes exact —
            # the shared #1593 semantics, one home.
            bound, operator = MessageAnalyticsMixin._normalize_date_to(date_to)
            sql += f" AND sm.sent_at{operator}?"
            params.append(bound)
        sql += " ORDER BY sm.sent_at DESC, sm.id DESC LIMIT ?"
        params.append(limit)
        cur = await self._db.execute(sql, tuple(params))
        rows = await cur.fetchall()
        return [dict(row) for row in rows]

    async def describe(self, rows: list[dict]) -> None:
        """Name the chats of :meth:`list` rows in place: ``title``, ``username``, ``topic_id``.

        The registry keeps a send's ids, not the chat's address (#1893), so a
        report reads the rest from the local catalogs — no Telegram request
        (#2122):

        * ``username``/``title`` — the tracked channel (``channels``), else any
          account's ``dialog_cache`` row, by the bare chat id. A comment row
          lands in the channel's discussion group but is addressed through the
          channel: only the tracked channel whose ``linked_chat_id`` is that
          group names it (#1946) — without one on record the comment has no
          link, and the row's ``recipient`` is what names the channel.
        * ``topic_id`` — the forum topic of the collected copy of the message
          (``messages.topic_id``). The row outlives the copy: until the chat is
          collected, and wherever it is no tracked channel, it is ``None`` and
          the link names the chat and the message alone.
        """
        for row in rows:
            row.update(title=None, username=None, topic_id=None)
        pairs = sorted(
            {(bare_channel_id(row["chat_id"]), row["message_id"]) for row in rows if row["chat_id"] is not None}
        )
        if not pairs:
            return
        ids = sorted({bare for bare, _ in pairs})
        marks = ", ".join("?" for _ in ids)
        cur = await self._db.execute(
            f"SELECT channel_id, username, title, linked_chat_id FROM channels"
            f" WHERE channel_id IN ({marks}) OR linked_chat_id IN ({marks})",
            (*ids, *ids),
        )
        channels: dict[int, dict] = {}
        owners: dict[int, dict] = {}
        for row in await cur.fetchall():
            info = {"username": row["username"] or None, "title": row["title"]}
            channels[row["channel_id"]] = info
            if row["linked_chat_id"]:
                owners[row["linked_chat_id"]] = info
        cur = await self._db.execute(
            f"SELECT dialog_id, username, title FROM dialog_cache WHERE dialog_id IN ({marks})",
            tuple(ids),
        )
        dialogs: dict[int, dict] = {}
        for row in await cur.fetchall():
            # Any account's row names the chat — a public username is not the
            # sender's alone; the first row that carries one settles it.
            info = dialogs.setdefault(row["dialog_id"], {"username": None, "title": row["title"]})
            if row["username"] and not info["username"]:
                info["username"] = row["username"]
        topics: dict[tuple[int, int], int | None] = {}
        # Two parameters per pair: a page of 400 stays below SQLite's portable
        # variable limit, as in message search.
        for start in range(0, len(pairs), 400):
            chunk = pairs[start : start + 400]
            values = ", ".join("(?, ?)" for _ in chunk)
            cur = await self._db.execute(
                f"SELECT channel_id, message_id, topic_id FROM messages"
                f" WHERE (channel_id, message_id) IN (VALUES {values})",
                tuple(value for pair in chunk for value in pair),
            )
            topics.update(
                {(row["channel_id"], row["message_id"]): row["topic_id"] for row in await cur.fetchall()}
            )
        for row in rows:
            if row["chat_id"] is None:
                continue
            bare = bare_channel_id(row["chat_id"])
            if row["chat_type"] == "comment":
                # A comment is addressed through the channel that owns its discussion
                # group — never through the group's own catalog row: that address is
                # not a comment link.
                info = owners.get(bare)
            else:
                info = channels.get(bare) or dialogs.get(bare)
            if info:
                row.update(info)
            row["topic_id"] = topics.get((bare, row["message_id"]))

    async def chat_id_by_username(self, username: str) -> int | None:
        """The marked chat id a ``@username`` names in the local catalogs, or ``None``.

        Only a channel or a supergroup answers. The registry gives a private
        chat, a bot and a basic group no chat id — their rows carry ``NULL`` —
        so an id built from such a row would match nothing, and the empty
        report would read as "nothing was sent".
        """
        handle = username.lstrip("@")
        for sql in (
            "SELECT channel_id AS chat_id FROM channels WHERE username = ? COLLATE NOCASE LIMIT 1",
            "SELECT dialog_id AS chat_id FROM dialog_cache WHERE username = ? COLLATE NOCASE"
            " AND channel_type NOT IN ('dm', 'bot', 'saved', 'group') LIMIT 1",
        ):
            cur = await self._db.execute(sql, (handle,))
            row = await cur.fetchone()
            if row:
                return marked_channel_id(int(row["chat_id"]))
        return None
