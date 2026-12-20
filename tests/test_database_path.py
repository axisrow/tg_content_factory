"""The configured ``database.path`` names a place a SQLite file can live at (#2352).

SQLite reads an empty name as a private temporary database: every connection
gets its own copy, the schema lands in one and the next finds no tables, and
every write vanishes with the process. A directory, or a path in a directory
nobody can write, ended as a raw ``unable to open database file`` at the first
connection. ``check_database_path`` is the one rule that refuses all three —
where the runtime resolves its startup path (before the #1770 fallback builds
anything) and at the hand-off to aiosqlite (``open_connection``).

Offline: temporary directories only, no Telegram. The permission cases are
skipped for root, who writes into any directory.
"""

from __future__ import annotations

import os

import pytest

from tg_agent.database.connection import (
    DatabasePathError,
    check_database_path,
    open_connection,
)

_RUNNING_AS_ROOT = hasattr(os, "geteuid") and os.geteuid() == 0
_NOT_FOR_ROOT = pytest.mark.skipif(_RUNNING_AS_ROOT, reason="root writes into any directory")


def test_error_is_a_value_error():
    """A configuration value at fault, not a driver failure."""
    assert issubclass(DatabasePathError, ValueError)


def test_memory_passes():
    """``:memory:`` is the documented single-process database: one connection, by contract."""
    check_database_path(":memory:")


def test_a_file_in_a_writable_directory_passes(tmp_path):
    """The ordinary project: the file is created at first use, its directory may be missing."""
    check_database_path(str(tmp_path / "tg_search.db"))
    check_database_path(str(tmp_path / "data" / "nested" / "tg_search.db"))


def test_empty_is_refused():
    """The issue: an empty name opened a private temporary database per connection."""
    with pytest.raises(DatabasePathError, match="config database.path is empty") as caught:
        check_database_path("")
    assert ":memory:" in str(caught.value)  # the reason says what a single-process database is


def test_directory_is_refused(tmp_path):
    """The comment's first variant: a raw ``unable to open database file`` before."""
    store = tmp_path / "store"
    store.mkdir()
    with pytest.raises(DatabasePathError, match="config database.path .* is a directory"):
        check_database_path(str(store))


def test_a_file_where_a_directory_is_needed_is_refused(tmp_path):
    """``<file>/x.db``: the first existing ancestor is no directory, so nothing can be created."""
    in_the_way = tmp_path / "not-a-dir"
    in_the_way.write_text("x", encoding="utf-8")
    with pytest.raises(DatabasePathError, match="is not a directory"):
        check_database_path(str(in_the_way / "tg_search.db"))


@_NOT_FOR_ROOT
def test_unwritable_directory_is_refused_naming_it(tmp_path):
    """The comment's second variant: the directory exists but nothing can be created in it."""
    locked = tmp_path / "locked"
    locked.mkdir()
    locked.chmod(0o555)
    try:
        with pytest.raises(DatabasePathError, match="not writable") as caught:
            check_database_path(str(locked / "tg_search.db"))
    finally:
        locked.chmod(0o755)
    assert str(locked) in str(caught.value)


@_NOT_FOR_ROOT
def test_missing_directories_are_judged_by_their_first_existing_ancestor(tmp_path):
    """``open_connection`` creates the missing directories: the ancestor they
    would be created under is the one that must be writable."""
    locked = tmp_path / "locked"
    locked.mkdir()
    locked.chmod(0o555)
    try:
        with pytest.raises(DatabasePathError, match="not writable") as caught:
            check_database_path(str(locked / "data" / "tg_search.db"))
    finally:
        locked.chmod(0o755)
    assert str(locked) in str(caught.value)


@_NOT_FOR_ROOT
def test_a_path_that_cannot_be_probed_is_refused_with_the_os_reason(tmp_path):
    """A directory the process cannot even search: SQLite cannot open inside it either."""
    closed = tmp_path / "closed"
    closed.mkdir()
    closed.chmod(0o000)
    try:
        with pytest.raises(DatabasePathError, match="config database.path .*Permission denied"):
            check_database_path(str(closed / "tg_search.db"))
    finally:
        closed.chmod(0o755)


def test_a_nul_byte_in_the_value_is_refused():
    """No file can carry that name: the open would fail in the driver — a reason, not a crash."""
    with pytest.raises(DatabasePathError, match="NUL byte"):
        check_database_path("data/\x00x.db")


async def test_open_connection_refuses_an_empty_name():
    """The unchecked hand-off itself: no private temporary database is ever opened."""
    opened = None
    try:
        with pytest.raises(DatabasePathError, match="is empty"):
            opened = await open_connection("")
    finally:
        # A regression hands the name to aiosqlite: that connection is closed
        # here, or its worker thread outlives the test and the run never exits.
        if opened is not None:
            await opened.close()
