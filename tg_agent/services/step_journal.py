"""The journal of the task a run holds (#2141): how its handler and services mark steps."""

from __future__ import annotations

import logging
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from datetime import datetime, timezone

from tg_agent.database.repositories.task_journal import (
    LEAVING,
    UNKNOWN,
    Delivery,
    Journal,
    Step,
    StepLeftError,
    TaskJournalMixin,
)
from tg_agent.telegram.delivery import delivery_of
from tg_agent.utils.errors import error_text

logger = logging.getLogger(__name__)


@dataclass
class StepJournal:
    """The steps of one task as its run sees them: what is confirmed and what
    this run sent that is not answered yet (``in_flight``)."""

    repo: TaskJournalMixin
    owner_id: int
    journal: Journal = field(default_factory=Journal)
    in_flight: list[str] = field(default_factory=list)

    @classmethod
    async def load(cls, repo: TaskJournalMixin, owner_id: int) -> StepJournal:
        stored = await repo.task_journal(owner_id)
        return cls(repo, owner_id, stored or Journal())

    def unsettled(self) -> list[str]:
        return self.journal.unsettled()

    async def leaving(self, *keys: str) -> None:
        """Mark ``keys`` as leaving now; a service awaits this where its request
        leaves. A step that left in an earlier run and got no answer is not
        sent again."""
        if any(key in self.unsettled() for key in keys):
            raise StepLeftError(f"step(s) {list(keys)} left in an earlier run and got no answer: not sent again")
        left_at = datetime.now(timezone.utc).isoformat()
        marked = Journal({**self.journal.steps, **{key: Step(LEAVING, left_at=left_at) for key in keys}})
        await self.repo.write_journal(self.owner_id, marked)
        self.journal, self.in_flight = marked, list(keys)

    async def failed(self, exc: BaseException) -> None:
        """The run ended under ``exc``: the step it had sent is judged by what
        the failure says and is no longer in flight. A refusal drops the step
        (nothing left, it may run again); anything else leaves it unknown,
        with the failure's text as the reason.

        A journal write that fails is logged and left as it is: its marker
        stays, and the next start reads the step as unknown — the safe side.
        """
        keys, self.in_flight = self.in_flight, []
        if not keys:
            return  # this run had nothing out when it ended
        verdict = delivery_of(exc)
        steps = dict(self.journal.steps)
        for key in keys:
            if verdict is Delivery.NOT_SENT:
                steps.pop(key, None)
            else:
                steps[key] = Step(UNKNOWN, note=error_text(exc), left_at=steps[key].left_at)
        self.journal = Journal(steps)
        try:
            await self.repo.write_journal(self.owner_id, self.journal)
        except Exception:
            logger.warning(
                "step journal of %s #%s was not settled: its marker stays",
                self.repo.JOURNAL_OWNER,
                self.owner_id,
                exc_info=True,
            )


def leaving(steps: StepJournal | None, *keys: str) -> Callable[[], Awaitable[None]] | None:
    """The hook a service awaits where its request leaves; ``None`` without a journal."""
    if steps is None:
        return None

    async def _leave() -> None:
        await steps.leaving(*keys)

    return _leave
