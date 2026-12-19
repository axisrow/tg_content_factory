"""OS process creation identity, independent of the CLI import graph."""

import os
import re
import subprocess
import sys
from collections.abc import Callable
from pathlib import Path

_NUMBERS = re.compile(r"\d+")
# `ps -o lstart=` under LC_ALL=C, e.g. "Sat Nov  7 09:05:01 2026".
_C_LOCALE_START = re.compile(r"[A-Z][a-z]{2} [A-Z][a-z]{2} [ \d]\d \d{2}:\d{2}:\d{2} \d{4}")


def process_executable(pid: int) -> str | None:
    try:
        if sys.platform.startswith("linux"):
            value = os.readlink(Path("/proc") / str(pid) / "exe").removesuffix(" (deleted)")
        else:
            result = subprocess.run(["ps", "-o", "comm=", "-p", str(pid)],
                                    capture_output=True, text=True, check=False)
            value = result.stdout.strip() if result.returncode == 0 else ""
        return str(Path(value).resolve()) if value else None
    except OSError:
        return None


def process_start_identity(pid: int) -> str | None:
    if sys.platform.startswith("linux"):
        try:
            fields = (Path("/proc") / str(pid) / "stat").read_text().rsplit(")", 1)[1].split()
            return None if fields[0] == "Z" else fields[19]
        except (OSError, IndexError):
            return None
    # `ps` spells the start time in the caller's locale; a fixed one keeps the
    # identity comparable between processes started from different shells.
    result = subprocess.run(["ps", "-o", "lstart=", "-p", str(pid)], capture_output=True, text=True, check=False,
                            env={**os.environ, "LC_ALL": "C"})
    return result.stdout.strip() or None


def same_start_identity(recorded: object, current: str | None) -> bool:
    """Whether a recorded start identity names the process observed now.

    A record written before the identity was read in a fixed locale holds the
    start time as the writer's locale spelled it. Its numbers (day, year,
    clock) are the same in every spelling, so those are compared in order; only
    the year's place depends on the locale. A record already in the fixed
    locale names the same process only verbatim: the number fallback cannot
    see the month.
    """
    if not recorded or not current:
        return False
    if recorded == current:
        return True
    if _C_LOCALE_START.fullmatch(str(recorded)):
        return False
    numbers = _NUMBERS.findall(str(recorded))
    return bool(numbers) and _year_last(numbers) == _year_last(_NUMBERS.findall(current))


def holder_alive(
    pid: int | None,
    start_identity: str | None,
    *,
    current: Callable[[int], str | None] = process_start_identity,
) -> bool:
    """Whether a recorded holder is a process running now.

    The holder is the #2125 pair — ``pid`` and the start identity read when it
    took its claim — and it is the liveness token of every claim this project
    writes (photo items, auto-upload files, publish claims): a pid alone is
    taken by the next process, and the start identity tells that new occupant
    from the holder. A pair that names nothing — no pid, nothing recorded, or
    nothing to read the identity with (``OSError``) — answers ``False``: the
    holder is gone, as a row from before the holder was written is.
    ``current`` reads the identity observed now.
    """
    if pid is None:
        return False
    try:
        observed = current(pid)
    except OSError:
        return False
    return same_start_identity(start_identity, observed)


def _year_last(numbers: list[str]) -> list[str]:
    return sorted(numbers, key=lambda number: len(number) == 4)
