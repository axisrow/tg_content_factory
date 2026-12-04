"""File writes that either land completely or leave the directory as it was."""

from __future__ import annotations

import os
import sys
import time
from collections.abc import Callable, Iterable, Iterator
from contextlib import contextmanager, nullcontext
from pathlib import Path
from uuid import uuid4

# How long a second publisher waits for the one before it. Publishing takes
# milliseconds; past this the holder is not finishing and the waiter refuses.
_PUBLISH_WAIT_SEC = 30.0
_PUBLISH_POLL_SEC = 0.05


class DirectoryHeldError(OSError):
    """A publisher waited for the directory past ``_PUBLISH_WAIT_SEC`` and gave up."""


if sys.platform == "win32":

    @contextmanager
    def _one_publisher(directory: Path) -> Iterator[None]:
        """No ``flock`` and no opening a directory: publishes there are not serialised."""
        yield
else:
    import fcntl

    @contextmanager
    def _one_publisher(directory: Path) -> Iterator[None]:
        """Hold *directory* for one publisher at a time (#2092).

        The lock is the directory itself, opened read-only and ``flock``ed: it
        leaves nothing behind and the OS drops it when the holder dies. A
        second publisher waits for it, from another thread or another process,
        up to ``_PUBLISH_WAIT_SEC``; then it refuses by name instead of
        hanging on a holder that never lets go.
        """
        handle = os.open(directory, os.O_RDONLY)
        try:
            deadline = time.monotonic() + _PUBLISH_WAIT_SEC
            while True:
                try:
                    fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    break
                except BlockingIOError:
                    if time.monotonic() >= deadline:
                        raise DirectoryHeldError(
                            f"another export is still writing into {directory}; "
                            f"gave up after {_PUBLISH_WAIT_SEC:g} s"
                        ) from None
                    time.sleep(_PUBLISH_POLL_SEC)
            yield
        finally:
            os.close(handle)


def replace_files(
    directory: Path,
    files: Iterable[tuple[str, str]],
    *,
    stale: Callable[[str], bool] | None = None,
) -> list[str]:
    """Put *files* — ``(name, UTF-8 text)`` pairs — into *directory* as one step.

    Each file is first written under a temporary name next to its target; only
    when every one of them is on disk are they renamed into place, which is
    atomic. A write that fails part-way leaves the directory as it was (#2026).
    One publisher at a time holds the directory while it renames, so the files
    of two sets never interleave (#2092).
    *stale* names the files an earlier set left in the directory; those this set
    does not contain are removed once it is in place (#2019). Anything else in
    the directory is never touched.

    Returns the names written, in the order they were given.
    """
    staged: list[tuple[Path, Path]] = []
    try:
        for name, content in files:
            temporary = directory / f"{name}.{uuid4().hex}.tmp"
            staged.append((temporary, directory / name))
            with open(temporary, "x", encoding="utf-8") as handle:
                handle.write(content)
                handle.flush()
                os.fsync(handle.fileno())
        written = {target.name for _, target in staged}
        # One rename is atomic by itself; a set needs the directory to itself (#2092).
        publisher = nullcontext() if len(staged) == 1 and stale is None else _one_publisher(directory)
        with publisher:
            for temporary, target in staged:
                os.replace(temporary, target)
            if stale is not None:
                for path in directory.iterdir():
                    if path.name not in written and stale(path.name) and path.is_file():
                        path.unlink()
    finally:
        for temporary, _ in staged:
            temporary.unlink(missing_ok=True)
    return [target.name for _, target in staged]
