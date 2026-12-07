"""File writes that either land completely or leave the directory as it was."""

from __future__ import annotations

import errno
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


def _guard_destinations(staged: list[tuple[Path, Path]], directory: Path) -> None:
    """Refuse a set whose landing is blocked — before anything is renamed (#2197).

    Every target must be absent or a regular file, and every parent between it
    and *directory* must be a directory (or absent). A directory sitting where
    a file must land raises here, so the old files are never touched; the
    blocker itself is left alone.
    """
    for _, target in staged:
        if target.exists() and not target.is_file():
            raise IsADirectoryError(
                errno.EISDIR, f"cannot publish {target.name}: a directory is in the way", str(target)
            )
        for parent in target.parents:
            if parent == directory:
                break
            if parent.exists() and not parent.is_dir():
                raise NotADirectoryError(
                    errno.ENOTDIR, f"cannot publish under {parent}: not a directory", str(parent)
                )


def commit_files(
    directory: Path,
    staged: list[tuple[Path, Path]],
    *,
    stale: Callable[[str], bool] | None = None,
) -> list[str]:
    """Move *staged* — ``(source, target)`` pairs, both inside *directory*'s
    filesystem — into *directory* as one step (#2197).

    A single file publishes in one atomic rename — it lands or raises with
    the target untouched, nothing to roll back; that step stays one
    ``os.replace`` for the checkpoint and one-file publishers (#2073). A set
    of several files guards every destination first, renames the present
    files aside, renames the set into place, and only after that deletes
    the asides. A rename that fails mid-set puts every aside back, so the
    directory holds exactly what it held before. One publisher at a time
    holds the directory while it commits, so the files of two sets never
    interleave (#2092). *stale* names the files an earlier set left at the
    top level; those this set does not contain are removed once it is in
    place (#2019).

    Returns the top-level names written, in the order they were given.
    """
    with _one_publisher(directory) if len(staged) > 1 or stale is not None else nullcontext():
        _guard_destinations(staged, directory)
        asides: list[tuple[Path, Path]] = []
        landed: list[Path] = []
        try:
            if len(staged) > 1:
                # The aside dance is the set's rollback; a one-file set has
                # none to do — see the docstring.
                for _, target in staged:
                    if target.exists():
                        aside = target.with_name(f"{target.name}.{uuid4().hex}.old")
                        os.replace(target, aside)
                        asides.append((target, aside))
            for source, target in staged:
                target.parent.mkdir(parents=True, exist_ok=True)
                os.replace(source, target)
                landed.append(target)
        except OSError:
            # The set is half in — put the old files back over whatever landed.
            for target, aside in asides:
                os.replace(aside, target)
            restored = {target for target, _ in asides}
            for target in landed:
                if target not in restored:
                    target.unlink(missing_ok=True)
            raise
        # The set is in place: what it replaced is gone (the #2019 semantics,
        # now by deletion of the asides instead of overwrite by rename).
        for _, aside in asides:
            aside.unlink(missing_ok=True)
        if stale is not None:
            written = {target.name for _, target in staged if target.parent == directory}
            for path in directory.iterdir():
                if path.name not in written and stale(path.name) and path.is_file():
                    path.unlink()
    return [target.name for _, target in staged if target.parent == directory]


def replace_files(
    directory: Path,
    files: Iterable[tuple[str, str]],
    *,
    stale: Callable[[str], bool] | None = None,
) -> list[str]:
    """Put *files* — ``(name, UTF-8 text)`` pairs — into *directory* as one step.

    Each file is first written under a temporary name next to its target; only
    when every one of them is on disk are they committed together by
    :func:`commit_files` — guarded destinations, atomic renames, and a set
    that either lands completely or leaves the directory as it was (#2026,
    #2197). One publisher at a time holds the directory while it commits, so
    the files of two sets never interleave (#2092). *stale* names the files an
    earlier set left in the directory; those this set does not contain are
    removed once it is in place (#2019). Anything else in the directory is
    never touched.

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
        return commit_files(directory, staged, stale=stale)
    finally:
        for temporary, _ in staged:
            temporary.unlink(missing_ok=True)


def publish_tree(
    staging: Path,
    target: Path,
    *,
    stale: Callable[[str], bool] = lambda name: False,
) -> list[str]:
    """Move the whole *staging* tree into *target* as one commit (#2196, #2197).

    Every file under *staging* lands at the same path under *target*, replacing
    what is there; the two text-set rules apply on top — a destination a
    directory blocks refuses the whole commit before any rename (#2197), and
    *stale* names the top-level files of an earlier set that this tree does not
    carry, which are removed once it is in place (#2019). What the tree is
    published over — another export's file the same name would otherwise race
    with, a cancelled run's leftovers — is decided here, once, by rename:
    nothing of the target is ever written in place (#2092).

    Returns the top-level names published, in ``sorted`` staging order.
    """
    staged = sorted((path, target / path.relative_to(staging)) for path in staging.rglob("*") if path.is_file())
    return commit_files(target, staged, stale=stale)
