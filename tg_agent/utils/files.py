"""File writes that either land completely or leave the directory as it was."""

from __future__ import annotations

import errno
import json
import os
import sys
import time
from collections.abc import Callable, Iterable, Iterator, Sequence
from contextlib import contextmanager, nullcontext
from pathlib import Path
from uuid import uuid4

# How long a second publisher waits for the one before it. Publishing takes
# milliseconds; past this the holder is not finishing and the waiter refuses.
_PUBLISH_WAIT_SEC = 30.0
_PUBLISH_POLL_SEC = 0.05

# A set of several files goes in by a series of renames, and a publisher can
# die between two of them. Before the first it writes the set down — every
# source, target and backup — in a journal of the directory the set lands in
# (#2212); the next publisher into that directory finishes from it. A commit
# that rolls back renames its journal first: renamed, it says "put back".
_JOURNAL_PREFIX = ".publish-"
_JOURNAL_SUFFIX = ".journal"
_ROLLBACK_SUFFIX = ".rollback"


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


def _guard_destinations(targets: Iterable[Path], directory: Path) -> None:
    """Refuse a set whose landing is blocked — before anything is renamed (#2197).

    Every target must be absent or a regular file, and every parent between it
    and *directory* must be a directory (or absent) that resolves inside
    *directory* — a parent symlinked outside the tree would carry the rename
    with it and overwrite a file there (#2216). A directory sitting where a
    file must land raises here, so the old files are never touched; the
    blocker itself is left alone.
    """
    root = directory.resolve()
    for target in targets:
        if target.exists() and not target.is_file():
            raise IsADirectoryError(
                errno.EISDIR, f"cannot publish {target.name}: a directory is in the way", str(target)
            )
        for parent in target.parents:
            if parent == directory:
                break
            if not parent.exists():
                continue
            if not parent.is_dir():
                raise NotADirectoryError(
                    errno.ENOTDIR, f"cannot publish under {parent}: not a directory", str(parent)
                )
            if not parent.resolve().is_relative_to(root):
                raise PermissionError(
                    errno.EPERM,
                    f"cannot publish under {parent}: it resolves outside {directory}",
                    str(parent),
                )


def _journal(directory: Path, plan: Sequence[tuple[Path | None, Path, Path | None]]) -> Path:
    """Write *plan* — ``(source, target, backup)`` of a set — down before the
    set's first rename (#2212). A file of an earlier set, which goes out with
    this one, has no source: its triple starts with ``None``.

    The names are stored absolute: the publisher that reads them is another
    process, started from anywhere. The file is on disk whole before the
    caller renames anything, so a journal without its last newline was never
    written whole — and no rename ever followed it.
    """

    def absolute(path: Path | None) -> str | None:
        return None if path is None else os.path.abspath(path)

    journal = directory / f"{_JOURNAL_PREFIX}{uuid4().hex}{_JOURNAL_SUFFIX}"
    try:
        with open(journal, "x", encoding="utf-8") as handle:
            handle.write(json.dumps([[absolute(path) for path in triple] for triple in plan]) + "\n")
            handle.flush()
            os.fsync(handle.fileno())
    except OSError:
        journal.unlink(missing_ok=True)  # not left for the next publisher to read
        raise
    return journal


def _put_back(plan: Sequence[tuple[Path | None, Path, Path | None]]) -> None:
    """Put the old files of *plan* back over whatever of the set landed (#2197).

    A backup still aside goes back — a replaced file and a file of an earlier
    set alike; a file that had none and landed is removed. Every step is one
    rename or one unlink that needs no memory of the steps before, so a
    publisher that dies in here leaves the next one the same work (#2212).
    """
    for source, target, aside in plan:
        if aside is None:
            if source is not None and not source.exists():  # landed — its source went into the target
                target.unlink(missing_ok=True)
        elif aside.exists():
            os.replace(aside, target)


def _finish_interrupted(directory: Path) -> None:
    """Finish what dead publishers left in *directory* (#2212).

    Callers hold *directory* — one publisher at a time, where
    :func:`_one_publisher` locks at all — so every journal in it is a dead
    publisher's. A journal names a set its publisher was moving in: the files
    it had not moved in yet are where it staged them, so they go in now, one
    rename each, then its backups go, then the journal. The same journal,
    renamed by a commit that rolls back, names a set its publisher was
    putting back (#2197): :func:`_put_back` goes on where it died, then the
    journal. Every step is one rename or one unlink, so a publisher that
    dies in here is finished the same way. A file whose staged and published
    copies are both gone is refused by name with everything left as it lies:
    the backups are then the previous set's last copies. A journal not
    written whole was never followed by a rename — it goes. A file of an
    earlier set (no source, #2220) goes by either name: still under its own
    where the publisher died before setting it aside, else under its backup's.

    ponytail: the renames after the journal get no directory fsync. They are
    ordered for a killed process; a power loss that loses one leaves a set
    this refuses by name.
    """
    for journal in sorted(directory.glob(f"{_JOURNAL_PREFIX}*{_JOURNAL_SUFFIX}*")):
        text = journal.read_text(encoding="utf-8")
        triplets = json.loads(text) if text.endswith("\n") else []
        plan = [
            (Path(source) if source else None, Path(target), Path(aside) if aside else None)
            for source, target, aside in triplets
        ]
        # The plan was guarded when it was journaled; a destination parent
        # symlinked outside since then must refuse the recovery too (#2216) —
        # every move it names would follow that link.
        _guard_destinations([target for _, target, _ in plan], directory)
        if journal.name.endswith(_ROLLBACK_SUFFIX):
            _put_back(plan)
        else:
            gone = [
                target.name
                for source, target, _ in plan
                if source is not None and not source.exists() and not target.exists()
            ]
            if gone:
                raise FileNotFoundError(
                    errno.ENOENT,
                    f"cannot finish the interrupted commit in {directory}: {len(gone)} of its files are neither "
                    f"staged nor published, {gone[0]} among them; the backups and {journal.name} were left in "
                    f"place — put the files back by hand, or remove that journal and the backups to publish "
                    f"over the tree",
                    str(directory),
                )
            for source, target, _ in plan:
                if source is None:
                    target.unlink(missing_ok=True)
                elif source.exists():
                    target.parent.mkdir(parents=True, exist_ok=True)
                    os.replace(source, target)
            for _, _, aside in plan:
                if aside is not None:
                    aside.unlink(missing_ok=True)
        journal.unlink(missing_ok=True)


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
    ``os.replace`` for the checkpoint and one-file publishers (#2073) — unless
    a file of an earlier set goes out with it. A set of several files guards
    every destination first, renames the present files aside, renames the set
    into place, and only after that deletes the asides. A rename that fails
    mid-set puts every aside back, so the directory holds exactly what it
    held before. One publisher at a time holds the directory while it
    commits, so the files of two sets never interleave (#2092). *stale* names
    the files an earlier set left at the top level; those this set does not
    contain go out with it (#2019): set aside before it lands, journaled
    without a source, removed while every backup is still there — a removal
    the disk refuses puts the set back too (#2220). The earlier set then
    stands as it was, except for a stale file removed before a refused one.

    A publisher can die between those renames. Before the first one the set
    is written down in a journal of *directory*, and the next publisher into
    *directory* finishes first what a dead one left — so the directory holds
    one whole set, never a part of each (#2212, :func:`_finish_interrupted`).
    A rename that fails mid-set rolls back behind the same journal, renamed
    first: a publisher that dies putting the old files back is put back by
    the next one, not finished forward. The journal goes once the set is in
    place and its backups are gone, or back out.

    Returns the top-level names written, in the order they were given.
    """
    with _one_publisher(directory) if len(staged) > 1 or stale is not None else nullcontext():
        _finish_interrupted(directory)
        _guard_destinations([target for _, target in staged], directory)
        written = [target.name for _, target in staged if target.parent == directory]
        removed: list[tuple[None, Path, Path]] = []
        if stale is not None:
            removed = [
                (None, path, path.with_name(f"{path.name}.{uuid4().hex}.old"))
                for path in sorted(directory.iterdir())
                if path.name not in written and stale(path.name) and path.is_file()
            ]
        plan: Sequence[tuple[Path | None, Path, Path | None]] = ()
        journal: Path | None = None
        rollback: Path | None = None
        if len(staged) > 1 or removed:
            # The aside dance is the set's rollback; a one-file set has none
            # to do — see the docstring. The stale files go first.
            present = [target for _, target in staged if target.exists()]
            asides = {target: target.with_name(f"{target.name}.{uuid4().hex}.old") for target in present}
            plan = removed + [(source, target, asides.get(target)) for source, target in staged]
            journal = _journal(directory, plan)
        try:
            for _, target, aside in plan:
                if aside is not None:
                    os.replace(target, aside)
            for source, target in staged:
                target.parent.mkdir(parents=True, exist_ok=True)
                os.replace(source, target)
            # Removed with every backup still there: one the disk refuses to
            # let go puts the set back (#2220). ponytail: of several stale
            # files, those removed before the refused one are not put back.
            for _, _, aside in removed:
                aside.unlink(missing_ok=True)
        except OSError:
            # The set is half in — put the old files back over whatever landed.
            # The journal is renamed first, by one rename: a publisher that
            # dies in here is put back by the next one, not finished (#2212).
            if journal is not None:
                rollback = journal.with_name(f"{journal.name}{_ROLLBACK_SUFFIX}")
                journal.replace(rollback)
            _put_back(plan)
            if rollback is not None:
                rollback.unlink(missing_ok=True)
            raise
        # The set is in place: what it replaced is gone (the #2019 semantics,
        # now by deletion of the asides instead of overwrite by rename). The
        # journal goes last — until then the backups are still its to remove.
        for _, _, aside in plan:
            if aside is not None:
                aside.unlink(missing_ok=True)
        if journal is not None:
            journal.unlink(missing_ok=True)
    return written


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


def update_published_file(
    directory: Path,
    name: str,
    merge: Callable[[str | None], str],
) -> None:
    """Read *directory/name*, merge it, and write it back under one publisher hold.

    The whole read-merge-write sits inside the same ``_one_publisher`` hold
    (#2092), so two writers merging into the same file cannot both read the
    same old text: the second waits and reads what the first committed — a
    load outside the lock leaves a window where the later stale copy drops
    the first writer's entry for good (#2481 review). ``merge`` receives the
    file's current text (``None`` when the file does not exist) and returns
    the next text; the write is :func:`replace_files` — staged, one atomic
    rename for a single file, dead publishers' journals finished first. On
    Windows there is no directory ``flock``: the hold is empty, as everywhere
    the lock exists at all. The flock poll sleeps in the caller's thread —
    an async caller wraps the whole call in one ``asyncio.to_thread`` so the
    event loop never waits on it.
    """
    directory.mkdir(parents=True, exist_ok=True)
    with _one_publisher(directory):
        current = directory / name
        text = current.read_text(encoding="utf-8") if current.exists() else None
        replace_files(directory, [(name, merge(text))])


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
    nothing of the target is ever written in place (#2092). A publisher that
    dies between those renames is finished by the next one into *target*
    (#2212) — from the files it left in *staging*, which the caller removes
    only once this has returned or raised.

    Returns the top-level names published, in ``sorted`` staging order.
    """
    staged = sorted((path, target / path.relative_to(staging)) for path in staging.rglob("*") if path.is_file())
    return commit_files(target, staged, stale=stale)
