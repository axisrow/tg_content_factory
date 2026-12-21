"""A process start identity must mean the same thing in every locale.

Found on a live run of #1868: the gateway was started under ru_RU and the CLI
ran under C, so ``ps -o lstart`` printed one instant two ways and the live
gateway looked like it was down.
"""

from __future__ import annotations

import os
import subprocess

import pytest

from tg_agent.utils import process_identity
from tg_agent.utils.process_claim import claim_holder, current_holder, dead_holders, holder_judgeable
from tg_agent.utils.process_identity import holder_alive, process_start_identity, same_start_identity

RU = "пятница, 20 ноября 2026 г. 21:58:19"
C = "Fri Nov 20 21:58:19 2026"


def test_start_identity_is_read_in_a_fixed_locale(monkeypatch):
    calls = []

    def run(command, **kwargs):
        calls.append(kwargs)
        return subprocess.CompletedProcess(command, 0, stdout=f"{C}\n", stderr="")

    monkeypatch.setattr(process_identity.sys, "platform", "darwin")
    monkeypatch.setattr(process_identity.subprocess, "run", run)
    monkeypatch.setenv("LC_ALL", "ru_RU.UTF-8")

    assert process_start_identity(4242) == C
    assert calls[0]["env"]["LC_ALL"] == "C"


@pytest.mark.parametrize(
    ("recorded", "current", "same"),
    [
        (C, C, True),
        (RU, C, True),
        ("суббота, 7 ноября 2026 г. 09:05:01", "Sat Nov  7 09:05:01 2026", True),
        (RU, "Fri Nov 20 21:58:20 2026", False),
        ("4242", "4242", True),
        ("4242", "4243", False),
        (None, C, False),
        (RU, None, False),
        ("", "", False),
        ("no digits", "none here", False),
        ("Wed Oct 21 10:12:13 2026", "Sat Nov 21 10:12:13 2026", False),
        ("пятница, 19 ноября 2026 г. 21:58:20", C, False),
    ],
    ids=[
        "identical",
        "record-from-another-locale",
        "single-digit-day",
        "another-start-time",
        "linux-ticks-equal",
        "linux-ticks-differ",
        "nothing-recorded",
        "process-gone",
        "both-empty",
        "no-numbers-to-compare",
        "fixed-locale-record-another-month",
        "locale-record-same-numbers-other-order",
    ],
)
def test_same_start_identity(recorded, current, same):
    assert same_start_identity(recorded, current) is same


def test_holder_alive_names_the_process_of_the_pair():
    """The pair is what says a holder still runs: the same pid under another start time is gone."""
    mine = process_start_identity(os.getpid())
    assert mine is not None  # a live process has one to show

    assert holder_alive(os.getpid(), mine) is True
    assert holder_alive(os.getpid(), "0") is False


@pytest.mark.parametrize(("pid", "recorded"), [(None, "4242"), (4242, None)], ids=["no-pid", "nothing-recorded"])
def test_holder_alive_a_pair_that_names_nothing_is_gone(pid, recorded):
    assert holder_alive(pid, recorded) is False


def test_holder_alive_reads_through_the_reader_it_is_given():
    """A caller reads the identity its own way (the photo loader keeps its module's reader)."""
    asked: list[int] = []

    def read(pid: int) -> str | None:
        asked.append(pid)
        return C

    assert holder_alive(4242, C, current=read) is True
    assert asked == [4242]


def test_holder_alive_where_nothing_can_read_the_identity():
    """A platform without `ps`: the pair names no holder, like a row from before the holder was."""

    def _no_ps(pid: int) -> str | None:
        raise FileNotFoundError("ps")

    assert holder_alive(os.getpid(), C, current=_no_ps) is False


# ── the claim a task row holds on a process (#2125) ──────────────────────────


def test_current_holder_names_this_process():
    pid, identity = current_holder()

    assert pid == os.getpid()
    assert identity == process_start_identity(os.getpid())


def test_current_holder_still_claims_where_nothing_can_read_the_identity():
    """A host without `ps` claims with a ``None`` identity — the holder is on
    record, and recovery keeps such a claim instead of judging it dead (#2344)."""

    def _no_ps(pid: int) -> str | None:
        raise FileNotFoundError("ps")

    pid, identity = current_holder(reader=_no_ps)

    assert pid == os.getpid()
    assert identity is None


@pytest.mark.parametrize(
    ("claim", "holder"),
    [
        ({"pid": 4242, "start_identity": C}, (4242, C)),
        ({"pid": 4242, "start_identity": None}, (4242, None)),
        ({}, (None, None)),
        ("{not a mapping}", None),
        (None, None),
    ],
    ids=["a-pair", "identityless", "empty-mapping", "not-a-mapping", "no-claim"],
)
def test_claim_holder_reads_the_mapping_or_names_no_holder(claim, holder):
    assert claim_holder(claim) == holder


@pytest.mark.parametrize(
    ("holder", "judgeable"),
    [
        ((4242, C), True),
        ((4242, None), False),
        ((None, C), False),
        ((0, C), False),
        (None, False),
    ],
    ids=["a-pair", "no-identity", "no-pid", "pid-zero", "no-holder"],
)
def test_holder_judgeable_needs_both_halves(holder, judgeable):
    """A pair read as dead without a recorded identity would release a live
    holder's claim — liveness answers only where both halves are on record."""
    assert holder_judgeable(holder) is judgeable


def test_dead_holders_keeps_the_pairs_of_the_living():
    mine = (os.getpid(), process_start_identity(os.getpid()))
    gone = (os.getpid(), "0")  # this pid, another start time: the holder is gone

    assert dead_holders([mine, gone, (None, None)]) == [gone, (None, None)]

