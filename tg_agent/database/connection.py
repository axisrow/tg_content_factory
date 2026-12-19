from __future__ import annotations

import logging
import os
import time
from dataclasses import dataclass
from pathlib import Path
from typing import cast

import aiosqlite

from tg_agent.database.udf import sq_excluded_udf
from tg_agent.utils.errors import error_text

logger = logging.getLogger(__name__)

_PROFILING_ENABLED = os.environ.get("ENV", "PROD").upper() == "DEV"


@dataclass(frozen=True)
class ConnectionTuning:
    """Per-connection SQLite tuning knobs (#760).

    ``cache_size_kb`` is page cache per connection — total committed RAM is
    roughly ``cache_size_kb * (read_pool_size + 1)``, so it stays operator-tunable
    rather than blindly raised. ``mmap_size_mb`` is memory-mapped I/O size; it is
    virtual address space backed by the shared OS page cache (not per-connection
    committed RAM), so a larger default helps big databases at little cost.
    """

    cache_size_kb: int = 64000  # 64 MB page cache per connection
    mmap_size_mb: int = 256  # 256 MB mmap window (was 30 MB) — issue #760
    analysis_limit: int = 400  # rows/index PRAGMA optimize samples (SQLite default)


DEFAULT_TUNING = ConnectionTuning()


class ProfilingConnection:
    """Thin proxy around aiosqlite.Connection that records query timing via ContextVar."""

    __slots__ = ("_conn",)

    def __init__(self, conn: aiosqlite.Connection):
        self._conn = conn

    def __getattr__(self, name):
        return getattr(self._conn, name)

    async def execute(self, sql, parameters=()):
        from tg_agent.utils.timing import get_current_profiler

        profiler = get_current_profiler()
        if profiler is None:
            return await self._conn.execute(sql, parameters)
        t0 = time.perf_counter_ns()
        try:
            return await self._conn.execute(sql, parameters)
        finally:
            profiler.record_db(time.perf_counter_ns() - t0)

    async def execute_fetchall(self, sql, parameters=()):
        from tg_agent.utils.timing import get_current_profiler

        profiler = get_current_profiler()
        if profiler is None:
            return await self._conn.execute_fetchall(sql, parameters)
        t0 = time.perf_counter_ns()
        try:
            return await self._conn.execute_fetchall(sql, parameters)
        finally:
            profiler.record_db(time.perf_counter_ns() - t0)

    async def executemany(self, sql, parameters):
        from tg_agent.utils.timing import get_current_profiler

        profiler = get_current_profiler()
        if profiler is None:
            return await self._conn.executemany(sql, parameters)
        t0 = time.perf_counter_ns()
        try:
            return await self._conn.executemany(sql, parameters)
        finally:
            profiler.record_db(time.perf_counter_ns() - t0)

    async def executescript(self, sql):
        from tg_agent.utils.timing import get_current_profiler

        profiler = get_current_profiler()
        if profiler is None:
            return await self._conn.executescript(sql)
        t0 = time.perf_counter_ns()
        try:
            return await self._conn.executescript(sql)
        finally:
            profiler.record_db(time.perf_counter_ns() - t0)


async def apply_pragmas(
    conn: aiosqlite.Connection, *, role: str = "write", tuning: ConnectionTuning = DEFAULT_TUNING
) -> None:
    """Apply the connection-tuning PRAGMAs shared by every connection (#760).

    ``role="write"`` runs the full set including WAL setup/hygiene; ``role="read"``
    skips the write-only checkpoint PRAGMAs (a read connection never checkpoints)
    but keeps the per-connection cache/mmap/temp tuning so pool readers are as fast
    as the writer.
    """
    await conn.execute("PRAGMA synchronous=NORMAL")
    await conn.execute("PRAGMA foreign_keys=ON")
    await conn.execute(f"PRAGMA cache_size=-{tuning.cache_size_kb}")
    await conn.execute("PRAGMA temp_store=MEMORY")
    await conn.execute(f"PRAGMA mmap_size={tuning.mmap_size_mb * 1024 * 1024}")
    # Bound ANALYZE work so `PRAGMA optimize` (run on close) stays fast on
    # million-row tables yet still refreshes stale planner stats (#760, SQLite
    # recommended default 400).
    await conn.execute(f"PRAGMA analysis_limit={tuning.analysis_limit}")
    if role == "write":
        await conn.execute("PRAGMA journal_mode=WAL")
        # WAL hygiene (#766): make the autocheckpoint threshold explicit and
        # trim a WAL grown by a previous run. PASSIVE never blocks other
        # connections — it simply does nothing while readers hold snapshots.
        await conn.execute("PRAGMA wal_autocheckpoint=1000")
        await conn.execute("PRAGMA wal_checkpoint(PASSIVE)")


def maybe_wrap_profiling(conn: aiosqlite.Connection) -> aiosqlite.Connection:
    """Wrap a connection in ProfilingConnection when profiling is enabled (ENV=DEV)."""
    if _PROFILING_ENABLED:
        return ProfilingConnection(conn)  # type: ignore[return-value]
    return conn


class DatabasePathError(ValueError):
    """``database.path`` names no place a SQLite database file can live at (#2352).

    Raised before anything is opened or created. An empty name is no path at
    all: SQLite opens it as a private temporary database, one per connection —
    the schema lands in one, the next finds no tables, and every write vanishes
    with the process. A directory, or a file in a directory nobody can write,
    ended as a raw ``unable to open database file`` at the first connection.
    """


def check_database_path(db_path: str) -> None:
    """Refuse a ``database.path`` no database can be opened at (#2352).

    ``:memory:`` passes: one connection in one process, by contract (the read
    pool is the write connection). An empty name, a directory, and a file whose
    first existing ancestor is no writable directory raise
    :class:`DatabasePathError`; a path the process cannot probe is refused with
    the OS reason — SQLite cannot open inside it either.

    The one rule, run where the runtime resolves its startup path (before the
    #1770 fallback builds anything) and at the hand-off below, so no caller
    opens a private temporary database.
    """
    if db_path == ":memory:":
        return
    if not db_path:
        raise DatabasePathError(
            "config database.path is empty — SQLite would open a private temporary database: "
            "writes vanish with the process and the next connection finds no tables; set a file "
            "path in config.yaml (data/tg_search.db) or ':memory:' for a database that lives in "
            "one process"
        )
    if "\x00" in db_path:
        raise DatabasePathError(
            f"config database.path {db_path!r} holds a NUL byte — no file can carry that name"
        )
    try:
        path = Path(db_path)
        if path.is_dir():
            raise DatabasePathError(
                f"config database.path {db_path} is a directory — name the database file inside it"
            )
        # open_connection creates the missing directories: the database and its
        # -wal/-shm files land under the first ancestor that exists today.
        parent = path.parent
        while not parent.exists() and parent != parent.parent:
            parent = parent.parent
        if not parent.is_dir():
            raise DatabasePathError(f"config database.path {db_path}: {parent} is not a directory")
        if not os.access(parent, os.W_OK | os.X_OK):
            raise DatabasePathError(
                f"config database.path {db_path}: directory {parent} is not writable — the "
                "database and its -wal/-shm files are created there"
            )
    except DatabasePathError:
        raise
    except OSError as exc:
        raise DatabasePathError(f"config database.path {db_path}: {error_text(exc)}") from exc


async def open_connection(
    db_path: str, *, role: str = "write", tuning: ConnectionTuning = DEFAULT_TUNING
) -> aiosqlite.Connection:
    """Open a single aiosqlite connection with the shared tuning applied.

    Used both for the lone write connection and for each reader in the pool (#760).
    """
    check_database_path(db_path)
    if db_path != ":memory:":
        Path(db_path).parent.mkdir(parents=True, exist_ok=True)
    conn = await aiosqlite.connect(db_path, timeout=10.0, isolation_level=None)
    conn.row_factory = aiosqlite.Row
    await apply_pragmas(conn, role=role, tuning=tuning)
    # The saved-query exclusion rule, the same one the notification matcher
    # applies (#2047); see tg_agent/database/udf.py.
    await conn.create_function("sq_excluded", 2, sq_excluded_udf, deterministic=True)
    return maybe_wrap_profiling(conn)


class DBConnection:
    def __init__(self, db_path: str, *, tuning: ConnectionTuning = DEFAULT_TUNING):
        self._db_path = db_path
        self._tuning = tuning
        self.db: aiosqlite.Connection | None = None

    async def connect(self) -> aiosqlite.Connection:
        self.db = await open_connection(self._db_path, role="write", tuning=self._tuning)
        return self.db

    async def close(self) -> None:
        if self.db:
            db = self.db
            # Refresh planner statistics for tables that changed enough since the
            # last run, so the next process start plans queries well on big DBs
            # (#760). Bounded by PRAGMA analysis_limit; best-effort.
            try:
                await db.execute("PRAGMA optimize")
            except Exception:
                # Best-effort (not data-loss — the close below still runs), but
                # surface it: silently-degrading planner stats are worth an alert
                # (review #940).
                logger.warning("PRAGMA optimize on close failed (best-effort)", exc_info=True)
            await db.close()
            self.db = None

    async def execute(self, sql: str, params: tuple = ()) -> aiosqlite.Cursor:
        assert self.db is not None
        if sql.strip().upper().startswith("BEGIN") and self.db.in_transaction:
            logger.warning("DBConnection.execute: rolling back active transaction before BEGIN")
            await self.db.rollback()
        return await self.db.execute(sql, params)

    async def execute_fetchall(self, sql: str, params: tuple = ()) -> list:
        assert self.db is not None
        # aiosqlite stubs declare Iterable[Row]; at runtime this is a list.
        return cast(list, await self.db.execute_fetchall(sql, params))
