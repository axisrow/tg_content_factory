"""File writes that either land completely or leave the directory as it was."""

from __future__ import annotations

import os
from collections.abc import Callable, Iterable
from pathlib import Path
from uuid import uuid4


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
        for temporary, target in staged:
            os.replace(temporary, target)
    finally:
        for temporary, _ in staged:
            temporary.unlink(missing_ok=True)
    written = {target.name for _, target in staged}
    if stale is not None:
        for path in directory.iterdir():
            if path.name not in written and stale(path.name) and path.is_file():
                path.unlink()
    return [target.name for _, target in staged]
