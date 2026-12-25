"""The claim a task row holds on a process (#2125): the holder pair as it is
written on the row, judged at recovery, and displayed to an operator.

The pair — ``pid`` and the start identity read when the holder took its claim —
is the liveness token of every claim this project writes: photo batch items and
auto-upload files keep it in columns, publish claims in ``$.publish_claim``. The
mechanics around it were spelled per subsystem; this module is their one place.
The identity read at claim time stays with each caller: the repos resolve
``process_start_identity`` from their own module globals so a test can pin the
no-``ps`` host there — pass it as ``reader`` (the seam
:func:`~tg_agent.utils.process_identity.holder_alive` already has).
"""

from __future__ import annotations

import os
from collections.abc import Callable, Iterable

from tg_agent.utils.process_identity import holder_alive, process_start_identity

#: A (pid, start identity) pair as a row's columns or a JSON claim keep it:
#: the claim's keys are ``pid`` and ``start_identity``.
HolderPair = tuple[int | None, str | None]


def current_holder(
    *, reader: Callable[[int], str | None] = process_start_identity
) -> tuple[int, str | None]:
    """This process as a claim holder: its pid and start identity.

    A host with no way to read the identity (no ``ps`` executable) still claims:
    the pair is written with ``None`` identity, and recovery keeps such a claim
    for manual reconciliation instead of judging a live holder dead (#2344).
    """
    pid = os.getpid()
    try:
        return pid, reader(pid)
    except OSError:
        return pid, None


def claim_holder(claim: object) -> HolderPair | None:
    """The holder pair a JSON claim mapping names; ``None`` where no claim
    lives there — a mapping is missing or is not a mapping."""
    if not isinstance(claim, dict):
        return None
    return claim.get("pid"), claim.get("start_identity")


def holder_judgeable(holder: HolderPair | None) -> bool:
    """Whether liveness has an answer for ``holder``: both halves are on
    record. A pair read as dead without a recorded identity would release a
    live holder's claim (#2344 review), so such a claim is kept instead."""
    return bool(holder) and bool(holder[0]) and bool(holder[1])


def dead_holders(pairs: Iterable[HolderPair]) -> list[HolderPair]:
    """The pairs of ``pairs`` no process running now vouches for — the rows a
    recovery settles (a live holder keeps its row, #2125)."""
    return [(pid, identity) for pid, identity in pairs if not holder_alive(pid, identity)]
