"""The step journal: the shared recovery contract of a task and its steps (#2141).

A task on the contract — a row of ``telegram_commands`` or of
``photo_batch_items``; collection and export follow — keeps one journal while
a run holds it. For every step that can leave for Telegram the journal says
what is confirmed (with the ids Telegram answered) and what left without an
answer. Each step is written the moment it is known, before the next one
starts: a stop after Telegram confirmed ten photos of twelve finds ten
confirmed steps, and the next run sends the two that are owed.

Three outcomes tell a recovery what may run again:

* **not sent** — nothing left: no step, or a step whose refusal came back (its
  entry is dropped again). The task runs again and delivers once.
* **confirmed** — Telegram answered with ids.
* **unknown** — a step left and no answer was stored. It is not run again
  blind and not reported as delivered.

Only the run that holds the task writes its journal: a write asked to be
``only_if_active`` is refused once the task is no longer its run's (cancelled
meanwhile). The journal goes with the task's clean terminal write; a row that
ends failed or with an error keeps it as the record of what was confirmed and
what got no answer.
"""

from __future__ import annotations

import json
from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import StrEnum
from typing import TYPE_CHECKING, Any, ClassVar

import aiosqlite

if TYPE_CHECKING:
    from tg_agent.database.facade import Database
    from tg_agent.database.pool import ReadConnection

#: Whose journal a row is.
COMMAND = "telegram_command"
PHOTO_ITEM = "photo_item"

LEAVING = "leaving"        # the step's request left; no answer stored yet
UNKNOWN = "unknown"        # it left and no answer will come
CONFIRMED = "confirmed"    # Telegram answered; ``ids`` are what it answered

_UPSERT_JOURNAL = """
    INSERT INTO task_journals (owner_kind, owner_id, journal, updated_at)
    SELECT ?, ?, ?, ? {active}
    ON CONFLICT(owner_kind, owner_id) DO UPDATE SET journal = excluded.journal, updated_at = excluded.updated_at
"""
#: The same insert leaving a journal that exists as it is.
_KEEP_JOURNAL = """
    INSERT INTO task_journals (owner_kind, owner_id, journal, updated_at)
    SELECT ?, ?, ?, ? {active} ON CONFLICT(owner_kind, owner_id) DO NOTHING
"""
_DROP_JOURNAL = "DELETE FROM task_journals WHERE owner_kind = ? AND owner_id = ?"
_SELECT_JOURNAL = "SELECT journal FROM task_journals WHERE owner_kind = ? AND owner_id = ?"


class Delivery(StrEnum):
    NOT_SENT = "not_sent"
    CONFIRMED = "confirmed"
    UNKNOWN = "unknown"


class StepLeftError(RuntimeError):
    """A step left in an earlier run and got no answer: it is not sent again."""


class TaskNotActiveError(RuntimeError):
    """The task is no longer its run's — cancelled meanwhile: the rest is not sent."""


@dataclass(frozen=True)
class Step:
    state: str
    ids: tuple[int, ...] = ()
    note: str | None = None     # why a step is unknown
    left_at: str | None = None  # when the step left
    ref: int | None = None      # what the step created — the item of a photo command


@dataclass
class Journal:
    """The steps of one task by key: a file, ``"send"``, the item a command created."""

    steps: dict[str, Step] = field(default_factory=dict)

    @classmethod
    def load(cls, raw: str | None) -> Journal:
        """From the stored JSON; no row (``None``) is a task that has written no step."""
        data: dict[str, Any] = json.loads(raw) if raw else {}
        return cls(
            {
                key: Step(
                    value["state"],
                    tuple(value.get("ids", ())),
                    value.get("note"),
                    value.get("left_at"),
                    value.get("ref"),
                )
                for key, value in data.items()
            }
        )

    def dump(self) -> str:
        return json.dumps({key: step.__dict__ for key, step in self.steps.items()}, ensure_ascii=False)

    @property
    def ids(self) -> list[int]:
        """The confirmed ids in step order, each once — an album group repeats its ids on every file."""
        return list(dict.fromkeys(message_id for step in self.steps.values() for message_id in step.ids))

    def unsettled(self) -> list[str]:
        """The keys that left without an answer."""
        return [key for key, step in self.steps.items() if step.state != CONFIRMED]

    def remaining(self, keys: Iterable[str]) -> list[str]:
        """The keys no confirmed step answers for."""
        return [key for key in keys if key not in self.steps or self.steps[key].state != CONFIRMED]

    def ref(self, key: str) -> int | None:
        step = self.steps.get(key)
        return step.ref if step is not None and step.state == CONFIRMED else None


class TaskJournalMixin:
    """The journals of this repository's rows, kept in ``task_journals``."""

    if TYPE_CHECKING:
        _db: ReadConnection
        _database: Database | None

    JOURNAL_OWNER: ClassVar[str] = ""
    JOURNAL_TABLE: ClassVar[str] = ""
    #: The statuses in which a row is still its run's.
    JOURNAL_ACTIVE: ClassVar[tuple[str, ...]] = ()

    async def task_journal(self, owner_id: int) -> Journal | None:
        cur = await self._db.execute(_SELECT_JOURNAL, (self.JOURNAL_OWNER, owner_id))
        row = await cur.fetchone()
        return Journal.load(row["journal"]) if row else None

    async def task_journals_in(self, *statuses: str) -> dict[int, Journal]:
        """The journals of the rows now in ``statuses`` — the ones a recovery has to judge."""
        cur = await self._db.execute(
            "SELECT j.owner_id, j.journal FROM task_journals j WHERE j.owner_kind = ? AND EXISTS "
            f"(SELECT 1 FROM {self.JOURNAL_TABLE} t WHERE t.id = j.owner_id "
            f"AND t.status IN ({','.join('?' * len(statuses))}))",
            (self.JOURNAL_OWNER, *statuses),
        )
        return {row["owner_id"]: Journal.load(row["journal"]) for row in await cur.fetchall()}

    async def write_journal(
        self,
        owner_id: int,
        journal: Journal | None,
        *,
        data: Sequence[tuple[str, tuple[Any, ...]]] = (),
        only_if_active: bool = False,
    ) -> bool:
        """Store the journal — ``None`` drops it — in one transaction with ``data``, the task row's own writes.

        False when ``only_if_active`` found the task no longer its run's; nothing is written then.
        """
        assert self._database is not None, f"{type(self).__name__} requires a Database reference"
        async with self._database.transaction() as conn:
            for statement, params in data:
                await conn.execute(statement, params)
            return await self._write_journal(conn, owner_id, journal, only_if_active=only_if_active)

    async def _write_journal(
        self,
        conn: aiosqlite.Connection,
        owner_id: int,
        journal: Journal | None,
        *,
        only_if_active: bool = False,
        owner: str | None = None,
        keep: bool = False,
    ) -> bool:
        """The journal write inside ``conn``'s transaction; ``owner`` is another
        queue's row, and ``keep`` leaves a journal that exists as it is."""
        kind = owner or self.JOURNAL_OWNER
        if journal is None:
            await conn.execute(_DROP_JOURNAL, (kind, owner_id))
            return True
        active, guard = "", ()
        if only_if_active:
            marks = ",".join("?" * len(self.JOURNAL_ACTIVE))
            active = f"WHERE EXISTS (SELECT 1 FROM {self.JOURNAL_TABLE} t WHERE t.id = ? AND t.status IN ({marks}))"
            guard = (owner_id, *self.JOURNAL_ACTIVE)
        cur = await conn.execute(
            (_KEEP_JOURNAL if keep else _UPSERT_JOURNAL).format(active=active),
            (kind, owner_id, journal.dump(), datetime.now(timezone.utc).isoformat(), *guard),
        )
        return bool(cur.rowcount)
