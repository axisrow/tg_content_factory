"""Doubles shared by the export suites."""

from __future__ import annotations

import errno
import fnmatch
import os
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import IO
from unittest.mock import patch


class _DiskFullHandle:
    """A handle to a file on a full disk: ten bytes land, the rest raise EFBIG."""

    def __init__(self, handle: IO) -> None:
        self._handle = handle

    def write(self, data: str) -> int:
        self._handle.write(data[:10])
        raise OSError(errno.EFBIG, "File too large")

    def flush(self) -> None:
        self._handle.flush()

    def fileno(self) -> int:
        return self._handle.fileno()

    def close(self) -> None:
        self._handle.close()

    def __enter__(self) -> _DiskFullHandle:
        return self

    def __exit__(self, *exc: object) -> None:
        self._handle.close()


@contextmanager
def disk_full(under: Path, *names: str) -> Iterator[None]:
    """Fail text writes under *under* with EFBIG once ten bytes are on disk.

    *names* are fnmatch patterns for the file name; without them every file
    matches. This is the shape of #2026, where RLIMIT_FSIZE cut the export
    after its output had begun.
    """
    real_open = open

    def full_disk_open(file, mode="r", *args, **kwargs):
        handle = real_open(file, mode, *args, **kwargs)
        if (
            any(flag in mode for flag in "wxa")
            and isinstance(file, (str, os.PathLike))
            and Path(file).is_relative_to(under)
            and (not names or any(fnmatch.fnmatch(os.path.basename(os.fspath(file)), n) for n in names))
        ):
            return _DiskFullHandle(handle)
        return handle

    # pathlib writes through ``io.open``, which the ``builtins.open`` name does
    # not cover on Python 3.11–3.13: both names get the same stand-in.
    with (
        patch("builtins.open", full_disk_open),
        patch("io.open", full_disk_open),
    ):
        yield
