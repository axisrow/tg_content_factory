"""The step journal: the shared recovery contract of a task and its steps (#2141).

A task on the contract — a row of ``telegram_commands``; photo items and the
other queues follow — keeps one journal while a run holds it. For every step
that can leave for Telegram the journal says what is confirmed and what left
without an answer. Each step is written the moment it is known, before the
next one starts.

Three outcomes tell a recovery what may run again:

* **not sent** — nothing left: no step, or a step whose refusal came back (its
  entry is dropped again). The task runs again and delivers once.
* **confirmed** — Telegram answered with ids.
* **unknown** — a step left and no answer was stored. It is not run again
  blind and not reported as delivered.

The journal is written at the task's claim and goes with its clean terminal
write; a row that ends failed keeps it as the record of what was confirmed and
what got no answer.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import StrEnum
from typing import TYPE_CHECKING, Any, ClassVar

import aiosqlite

if TYPE_CHECKING:
    from tg_agent.database.facade import Database
    from tg_agent.database.pool import ReadConnection

#: Whose journal a row is: a row of ``telegram_commands``.
COMMAND = "telegram_command"

LEAVING = "leaving"        # the step's request left; no answer stored yet
UNKNOWN = "unknown"        # it left and no answer will come
CONFIRMED = "confirmed"    # Telegram answered; ``ids`` are what it answered

_WRITE_JOURNAL = """
    INSERT INTO task_journals (owner_kind, owner_id, journal, updated_at)
    VALUES (?, ?, ?, ?)
    ON CONFLICT(owner_kind, owner_id) DO UPDATE SET journal = excluded.journal, updated_at = excluded.updated_at
"""
#: The same insert leaving a journal that exists as it is.
_KEEP_JOURNAL = _WRITE_JOURNAL.replace(
    "DO UPDATE SET journal = excluded.journal, updated_at = excluded.updated_at", "DO NOTHING"
)
_DROP_JOURNAL = "DELETE FROM task_journals WHERE owner_kind = ? AND owner_id = ?"
_SELECT_JOURNAL = "SELECT journal FROM task_journals WHERE owner_kind = ? AND owner_id = ?"


class Delivery(StrEnum):
    NOT_SENT = "not_sent"
    CONFIRMED = "confirmed"
    UNKNOWN = "unknown"


class StepLeftError(RuntimeError):
    """A step left in an earlier run and got no answer: it is not sent again."""


@dataclass(frozen=True)
class Step:
    state: str
    ids: tuple[int, ...] = ()
    note: str | None = None     # why a step is unknown
    left_at: str | None = None  # when the step left


@dataclass
class Journal:
    """The steps of one task by key — ``"send"``, ``"forward"``…"""

    steps: dict[str, Step] = field(default_factory=dict)

    @classmethod
    def load(cls, raw: str | None) -> Journal:
        """From the stored JSON; no row (``None``) is a task that has written no step."""
        data: dict[str, Any] = json.loads(raw) if raw else {}
        return cls(
            {
                key: Step(value["state"], tuple(value.get("ids", ())), value.get("note"), value.get("left_at"))
                for key, value in data.items()
            }
        )

    def dump(self) -> str:
        return json.dumps({key: step.__dict__ for key, step in self.steps.items()}, ensure_ascii=False)

    @property
    def ids(self) -> list[int]:
        """The confirmed ids in step order, each once."""
        return list(dict.fromkeys(message_id for step in self.steps.values() for message_id in step.ids))

    def unsettled(self) -> list[str]:
        """The keys that left without an answer."""
        return [key for key, step in self.steps.items() if step.state != CONFIRMED]


class TaskJournalMixin:
    """The journals of this repository's rows, kept in ``task_journals``."""

    if TYPE_CHECKING:
        _db: ReadConnection
        _database: Database | None

    JOURNAL_OWNER: ClassVar[str] = ""

    async def task_journal(self, owner_id: int) -> Journal | None:
        cur = await self._db.execute(_SELECT_JOURNAL, (self.JOURNAL_OWNER, owner_id))
        row = await cur.fetchone()
        return Journal.load(row["journal"]) if row else None

    async def write_journal(self, owner_id: int, journal: Journal | None) -> None:
        """Store the journal — ``None`` drops it."""
        assert self._database is not None, f"{type(self).__name__} requires a Database reference"
        async with self._database.transaction() as conn:
            await self._write_journal(conn, owner_id, journal)

    async def _write_journal(
        self, conn: aiosqlite.Connection, owner_id: int, journal: Journal | None, *, keep: bool = False
    ) -> None:
        """The journal write inside ``conn``'s transaction; ``keep`` leaves a
        journal the row already holds as it is."""
        if journal is None:
            await conn.execute(_DROP_JOURNAL, (self.JOURNAL_OWNER, owner_id))
            return
        await conn.execute(
            _KEEP_JOURNAL if keep else _WRITE_JOURNAL,
            (self.JOURNAL_OWNER, owner_id, journal.dump(), datetime.now(timezone.utc).isoformat()),
        )
