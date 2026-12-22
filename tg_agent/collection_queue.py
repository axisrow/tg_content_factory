from __future__ import annotations

import asyncio
import inspect
import logging
import random
import sqlite3
import time
from datetime import datetime, timedelta, timezone
from typing import Any, NamedTuple, Sequence, cast

from telethon.errors import (
    ChannelPrivateError,
    UsernameInvalidError,
    UsernameNotOccupiedError,
)
from telethon_floodgate import TelegramRateLimitedError

from tg_agent.database import Database, DatabaseBusyError
from tg_agent.database.bundles import ChannelBundle
from tg_agent.database.repositories.join_log import JoinLogRepository
from tg_agent.live_runtime_pause import LiveRuntimePauseGate
from tg_agent.models import Channel, CollectionTaskStatus
from tg_agent.parsers import marked_channel_id
from tg_agent.runtime import wake
from tg_agent.telegram.block_state import blocked_accounts_suffix
from tg_agent.telegram.collector import (
    RESOLVE_USERNAME_BACKOFF_BUFFER_SEC,
    AllCollectionClientsFloodedError,
    CollectionPersistenceError,
    CollectionStreamIdleError,
    Collector,
    NoActiveCollectionClientsError,
    UsernameResolveFloodWaitDeferredError,
    UsernameResolveRateLimitedError,
)
from tg_agent.telegram.collector_types import (
    ChannelCollectionTerminalError,
    cut_pass_place,
    unknown_tl_type_note,
)
from tg_agent.utils.errors import error_text

logger = logging.getLogger(__name__)

# Read-path lock errors reach us as a RAW sqlite3.OperationalError, not
# DatabaseBusyError: repositories read through ReadPoolProxy.execute (tg_agent/database/
# pool.py), which calls conn.execute() directly and never runs _with_busy_retry —
# the only place that normalises a busy lock into DatabaseBusyError. So a busy read
# must be matched by BOTH type and message. Messages mirror facade._SQLITE_BUSY_MESSAGES.
_SQLITE_BUSY_MESSAGES = ("database is locked", "database table is locked", "database is busy")

# Slack added on top of the gate's exact retry_after so the rescheduled run
# does not land a millisecond before the sliding window actually reopens.
GATE_RATE_LIMIT_RETRY_BUFFER_SEC = 5.0

# Consecutive ChannelPrivateError failures (no intervening success or other
# error) before a channel is auto-deactivated (#1451). Owner decision: 3 — a
# single failure can be account-rotation noise on a live channel.
CHANNEL_PRIVATE_DEACTIVATE_THRESHOLD = 3


def _is_transient_busy_error(exc: BaseException) -> bool:
    """True for a transient SQLite lock from either DB path (#1249).

    - ``DatabaseBusyError`` — the normalised write-path busy error.
    - a raw ``sqlite3.OperationalError`` whose message names a lock — the read path
      (``ReadPoolProxy``) surfaces this un-normalised.
    Any other ``OperationalError`` (bad SQL, schema errors) is NOT swallowed.
    """
    if isinstance(exc, DatabaseBusyError):
        return True
    if isinstance(exc, sqlite3.OperationalError):
        message = str(exc).lower()
        return any(part in message for part in _SQLITE_BUSY_MESSAGES)
    return False


# Terminal username-failure codes (#1783): the stored username can never be
# collected again until an operator fixes the row — a dead name, a reoccupied
# name (now someone else's channel), or a resolve that returns nothing usable.
# Each retry burns real resolve budget, so instead of the daily fail-cycle the
# channel is stamped and the bulk enqueue skips it for a defer window.
# The collector's resolver reports them as ChannelCollectionTerminalError
# (collector_resolve.py); the raw telethon pair is terminal too.
# UsernameResolveMiss is no longer produced (it was a code of the gateway
# operation protocol removed in #1868) but stays valid for rows stamped earlier.
# HistoryNumericUnresolved (#1805) is the username-less twin: a bare numeric
# peer-miss with no stored username to recover from burned every account
# every scheduler round (396 stable peers); it was previously deliberately
# non-terminal (#1782, when the fallback could still heal it) — the storm
# proved the no-username subset never heals.
TERMINAL_USERNAME_CODES = frozenset(
    {
        "UsernameInvalidError",
        "UsernameChannelIdMismatch",
        "UsernameResolveMiss",
        "UsernameNotOccupiedError",
        "HistoryNumericUnresolved",
    }
)

# The loudest terminal code: the row's username now points at another channel —
# a data-integrity drift that needs an operator decision, not a retry.
TERMINAL_CODE_MISMATCH = "UsernameChannelIdMismatch"


def _terminal_collection_code(exc: BaseException) -> str | None:
    """Terminal username-failure code carried by ``exc``, else ``None``.

    The collector's resolver decides and wraps: a reoccupied username, a vacant
    one with an unknown id, a numeric id no account knows (#1805). A raw
    ValueError (a peer miss that may still heal) is never terminal; the raw
    telethon pair is.
    """
    if isinstance(exc, ChannelCollectionTerminalError):
        return exc.code if exc.code in TERMINAL_USERNAME_CODES else None
    if isinstance(exc, (UsernameNotOccupiedError, UsernameInvalidError)):
        return type(exc).__name__
    return None


def _resume_from(payload: dict[str, Any]) -> int | None:
    """Where a task's payload says its next pass starts (#2055): the id an
    earlier pass of the ``full`` task saved under, or ``None`` for a task that
    reads from the top. Only an id above zero is read."""
    resume_from = payload.get("resume_from")
    return resume_from if isinstance(resume_from, int) and resume_from > 0 else None


def _reread(exc: BaseException) -> int:
    """How many stored posts the retry of ``exc``'s pass reads once more (#2170).

    A pass that started at the row's cursor and could not move it leaves the
    retry rereading what it stored — that part is no base for the count. A
    pass that kept its own place (#2055) continues above what it stored: its
    retry rereads nothing of it.
    """
    return 0 if cut_pass_place(exc) is not None else getattr(exc, "read_again", 0)


def _requeue_name(task_id: int) -> str:
    """The name of a task's delayed-requeue timer (#2349).

    A clear that names its rows finds the timers of those rows by it and
    cancels no other.
    """
    return f"requeue:{task_id}"


class CollectionFailureOutcome(NamedTuple):
    """Ownership and worker-lifecycle decisions after a collection failure."""

    keep_known_task_id: bool = False
    stop_after_no_clients: bool = False


class CollectionQueue:
    DB_PULL_INTERVAL_SEC = 3.0
    NO_CLIENTS_RETRY_DELAY_SEC = 120
    # A chat whose join request waits for an admin is asked again this often (#2154).
    JOIN_REQUEST_RETRY_SEC = 300.0
    # Retry pass: total collection attempts a task gets (including the original)
    # and the delay before a retry attempt starts — the delayed requeue rides the
    # same reschedule path as the flood/gate retries.
    RETRY_PASS_MAX_ATTEMPTS = 3
    RETRY_PASS_DELAY_SEC = 30.0
    # #1895: a channel whose tasks keep exhausting the retry pass is permanently
    # crashing (e.g. a message the parser cannot serialize) — the hourly
    # scheduled enqueue would retry it forever, one traceback burst per pass.
    # After this many consecutive exhausted passes, enqueue() refuses the
    # channel until a pass completes or the daemon restarts (which ships fixes).
    FAILED_PASS_SKIP_THRESHOLD = 3
    # Username-lookup deferrals take one slot each, this far apart per account:
    # the sustained budget is 60 lookups an hour per account (#1877).
    RESOLVE_RETRY_STEP_SEC = 60.0
    GRACEFUL_SHUTDOWN_TIMEOUT_SEC = 120.0
    FORCE_CANCEL_TIMEOUT_SEC = 10.0
    SHUTDOWN_REQUEUE_NOTE = "Остановка сервиса во время сбора; задача будет продолжена после запуска."
    NO_CLIENTS_REQUEUE_NOTE = "Отложено: нет подключённых активных аккаунтов для сбора."
    STREAM_IDLE_GAVE_UP_NOTE = (
        "Чтение обрывалось таймаутом простоя и при повторах; "
        "сохранённые сообщения на месте, хвост не дочитан"
    )
    _CANCEL_SWEEP_INTERVAL_SEC = 1.0
    _CANCEL_SWEEP_READ_TIMEOUT_SEC = 1.0

    def __init__(
        self,
        collector: Collector,
        channels: ChannelBundle | Database,
        *,
        live_runtime_pause_gate: LiveRuntimePauseGate | None = None,
    ):
        self._collector = collector
        # The join journal (#2154): a chat whose join request waits for an admin is
        # gated before every pass. The queue is given the store either way — a Database
        # or the bundle the runtime assembles from it; a double standing in for the
        # bundle answers anything, so only the real repository opens the gate.
        join_log = channels.repos.join_log if isinstance(channels, Database) else getattr(channels, "join_log", None)
        self._join_log: JoinLogRepository | None = join_log if isinstance(join_log, JoinLogRepository) else None
        if isinstance(channels, Database):
            channels = ChannelBundle.from_database(channels)
        self._channels = channels
        self._queue: asyncio.Queue[tuple[int, Channel, bool, bool, int]] = asyncio.Queue(maxsize=500)
        self._supervisor: asyncio.Task | None = None
        self._workers: list[asyncio.Task] = []
        self._active_task_ids: dict[int, asyncio.Event] = {}
        self._retried_tasks: set[int] = set()
        # Retry pass: task_id -> failed attempts in this run. In-memory on purpose:
        # retry scope is one queue run; FAILED rows must not resurrect after a
        # restart. Kept strictly separate from _channel_private_error_counts.
        self._retry_pass: dict[int, int] = {}
        # #2055: task_id -> where the cut pass of a ``full`` task saved. Set when
        # its pass ends with an exception, read by the deferral that follows;
        # like the retry scope, it lives for one queue run.
        self._full_resume_points: dict[int, int] = {}
        self._channel_private_error_counts: dict[int, int] = {}
        # #1895: channel pk -> consecutive passes whose task exhausted the
        # retry pass and ended FAILED. In-memory like _retry_pass: the skip is
        # an operational pause for this daemon lifetime, not a durable
        # quarantine — restart (or a completed pass) clears it.
        self._channel_failed_pass_counts: dict[int, int] = {}
        self._last_cancel_sweep = 0.0
        self._delayed_requeues: set[asyncio.Task] = set()
        self._known_task_ids: set[int] = set()
        self._pull_task: asyncio.Task | None = None
        self._pull_stop = asyncio.Event()
        self._pull_wake: asyncio.Event | None = None
        self._shutdown_requested = False
        self._shutdown_event = asyncio.Event()
        self._live_runtime_pause_gate = live_runtime_pause_gate
        self._resume_gate = asyncio.Event()
        self._resume_gate.set()
        self._stop_workers = False
        self._resolve_retry_cursor: datetime | None = None

    async def _resolve_retry_at(self, earliest: datetime) -> datetime:
        """The next free username-lookup retry slot at or after ``earliest`` (#1877).

        Every refused task used to wake at the same moment and be refused again
        together. Slots follow the deferral order, so the queue's oldest tasks go
        first; a random offset inside the slot keeps them out of step. One budget
        minute is spread over the accounts that can look up (#1879), not over
        every worker slot — one capable account then gets a slot a minute, not
        four.
        """
        step = self.RESOLVE_RETRY_STEP_SEC / await self._lookup_slot_share()
        slot = earliest
        if self._resolve_retry_cursor is not None:
            slot = max(earliest, self._resolve_retry_cursor + timedelta(seconds=step))
        self._resolve_retry_cursor = slot
        return slot + timedelta(seconds=random.uniform(0, step))

    async def _lookup_slot_share(self) -> int:
        """The retry-step denominator: lookup-capable accounts (#1879), falling
        back to the worker count for collectors without the counter."""
        counter = getattr(self._collector, "lookup_capable_phone_count", None)
        if callable(counter):
            try:
                count = counter()
                if asyncio.iscoroutine(count):
                    count = await count
                return max(1, int(cast("Any", count)))
            except Exception:
                logger.debug(
                    "lookup_capable_phone_count failed; spacing retry slots by workers",
                    exc_info=True,
                )
        return self._target_worker_count()

    async def enqueue(self, channel: Channel, force: bool = False, full: bool = False) -> int | None:
        if channel.id is not None and (
            self._channel_failed_pass_counts.get(channel.id, 0) >= self.FAILED_PASS_SKIP_THRESHOLD
        ):
            # #1895: the channel keeps exhausting every pass; creating another
            # task only burns attempts and floods the log. Recovery: a
            # completed pass (impossible while gated) or a daemon restart.
            return None
        payload = {"full": full}
        if force:
            payload["force"] = True
        task_id = await self._channels.create_collection_task_if_not_active(
            channel.channel_id,
            channel.title,
            channel_username=channel.username,
            payload=payload,
        )
        if task_id is None:
            return None
        if self._shutdown_requested:
            logger.info(
                "Service is shutting down; collection task %d stays PENDING in DB",
                task_id,
            )
            return task_id
        if self._is_live_runtime_paused():
            logger.info(
                "Live runtime paused for agent request; collection task %d stays PENDING in DB",
                task_id,
            )
            return task_id
        try:
            queued = await self._channels.get_collection_task(task_id)
            generation = queued.generation if queued is not None else 0
            self._queue.put_nowait((task_id, channel, force, full, generation))
            self._known_task_ids.add(task_id)
        except asyncio.QueueFull:
            logger.warning(
                "Collection queue full (maxsize=%d); task %d stays PENDING in DB "
                "and will be picked up on the next restart/requeue cycle",
                self._queue.maxsize,
                task_id,
            )
        self._ensure_worker()
        return task_id

    async def cancel_task(
        self, task_id: int, note: str | None = None, *, expect_generation: int | None = None
    ) -> bool:
        cancel_event = self._active_task_ids.get(task_id)
        if cancel_event is not None:
            cancel_event.set()
        self._retry_pass.pop(task_id, None)
        return await self._channels.cancel_collection_task(
            task_id, note=note, expect_generation=expect_generation
        )

    async def clear_pending_tasks(self, task_ids: Sequence[int] | None = None) -> int:
        """Delete the PENDING channel-collect rows and forget them in memory.

        Returns the number of rows deleted.

        Without ``task_ids`` — a caller that clears in-process, or a
        ``collection.clear_pending`` command an older CLI enqueued — every
        PENDING row goes and the memory is drained whole (#1568). With
        ``task_ids`` — the rows the ``scheduler clear-pending`` command saw and
        deleted itself (#2349) — no row is deleted and only those ids leave the
        memory, so a task enqueued after the command keeps its row and its
        turn. The scope is for the memory alone: ``collection_tasks.id`` is a
        plain rowid that SQLite hands to the next insert once its row is gone,
        so a row deleted here by id may be that later task. An id the scope
        drops while its row is still PENDING (one reused in time) is ingested
        again by the DB pull.
        """
        if task_ids is not None:
            forgotten = self._forget_in_memory(set(task_ids))
            # The scoped path deletes no row, but the ids it drops are dead all
            # the same (#2349 review): a pending reconnect retry keeps its
            # marker here, and a task created on the reused id must not fail
            # its first connection error as already retried.
            for task_id in task_ids:
                self._retried_tasks.discard(task_id)
            logger.info(
                "Forgot the cleared collection tasks in memory: %d task id(s) named, "
                "%d queued item(s) and %d delayed requeue(s) dropped; no row deleted",
                len(task_ids),
                forgotten[0],
                forgotten[1],
            )
            return 0
        deleted = len(await self._channels.delete_pending_channel_tasks())
        removed_from_memory = 0
        while True:
            try:
                self._queue.get_nowait()
            except asyncio.QueueEmpty:
                break
            else:
                self._queue.task_done()
                removed_from_memory += 1
        for task in list(self._delayed_requeues):
            task.cancel()
        self._delayed_requeues.clear()
        self._retry_pass.clear()
        # A reconnect requeue leaves its marker on a PENDING row (#2349 review):
        # the marker belongs to the rows the drain deletes — a task created on a
        # reused id must not fail its first connection error as already retried.
        self._retried_tasks.clear()
        self._known_task_ids.clear()
        logger.info(
            "Cleared %d pending collection tasks from DB and %d queued items from memory",
            deleted,
            removed_from_memory,
        )
        return deleted

    def _forget_in_memory(self, task_ids: set[int]) -> tuple[int, int]:
        """Drop the queued items, delayed-requeue timers and retry memory of ``task_ids``.

        Returns how many queued items and requeue timers went. An item of
        another task stays and keeps its turn: the queue is drained and
        refilled with no await in between.
        """
        kept: list[tuple[int, Channel, bool, bool, int]] = []
        dropped_items = 0
        while True:
            try:
                item = self._queue.get_nowait()
            except asyncio.QueueEmpty:
                break
            self._queue.task_done()
            if item[0] in task_ids:
                dropped_items += 1
            else:
                kept.append(item)
        for item in kept:
            self._queue.put_nowait(item)
        requeue_names = {_requeue_name(task_id) for task_id in task_ids}
        dropped_requeues = 0
        for task in list(self._delayed_requeues):
            if task.get_name() in requeue_names and task.cancel():
                dropped_requeues += 1
        for task_id in task_ids:
            self._retry_pass.pop(task_id, None)
            self._known_task_ids.discard(task_id)
        return dropped_items, dropped_requeues

    @property
    def is_paused(self) -> bool:
        return not self._resume_gate.is_set()

    def pause(self) -> None:
        if self._resume_gate.is_set():
            self._resume_gate.clear()
            logger.info(
                "Collection queue (channel_collect) paused; active tasks %s allowed to finish — "
                "the other task types keep running",
                list(self._active_task_ids.keys()),
            )

    def resume(self) -> None:
        if not self._resume_gate.is_set():
            self._resume_gate.set()
            self._ensure_worker()
            logger.info("Collection queue resumed")

    def _target_worker_count(self) -> int:
        getter: Any = getattr(self._collector, "collection_worker_count", None)
        if callable(getter):
            count: Any = getter()
            return max(1, int(count))
        return 1

    async def _available_target_worker_count(self) -> int:
        slot_getter: Any = getattr(self._collector, "available_collection_slot_count", None)
        if callable(slot_getter):
            slots: Any = slot_getter()
            if asyncio.iscoroutine(slots):
                slots = await slots
            active_count = len(self._active_task_ids)
            configured = self._target_worker_count()
            desired = active_count + max(0, int(slots))
            if desired <= 0:
                return 1
            return max(1, active_count, min(configured, desired))

        getter = getattr(self._collector, "available_collection_worker_count", None)
        if callable(getter):
            count: Any = getter()
            if asyncio.iscoroutine(count):
                count = await count
            return max(1, int(count))
        return self._target_worker_count()

    def _ensure_supervisor(self) -> None:
        if self._supervisor is None or self._supervisor.done():
            self._supervisor = asyncio.create_task(self._run_supervisor())

    def _ensure_worker(self) -> None:
        self._ensure_supervisor()

    def _is_live_runtime_paused(self) -> bool:
        return (
            self._live_runtime_pause_gate is not None
            and self._live_runtime_pause_gate.is_paused
        )

    async def _wait_if_live_runtime_paused(self) -> bool:
        if self._live_runtime_pause_gate is None:
            return True
        return await self._live_runtime_pause_gate.wait_if_paused(stop_event=self._shutdown_event)

    def _schedule_requeue_after_delay(
        self,
        *,
        task_id: int,
        channel: Channel,
        force: bool,
        full: bool,
        generation: int,
        run_after,
    ) -> None:
        async def _requeue_later() -> None:
            remaining = max(0.0, run_after.timestamp() - time.time())
            if remaining > 0:
                await asyncio.sleep(remaining)
            if self._shutdown_requested:
                self._known_task_ids.discard(task_id)
                return
            try:
                self._queue.put_nowait((task_id, channel, force, full, generation))
                self._known_task_ids.add(task_id)
            except asyncio.QueueFull:
                logger.warning(
                    "Collection queue full on delayed requeue; task %d stays PENDING "
                    "in DB and will be picked up by the DB pull loop",
                    task_id,
                )
                self._known_task_ids.discard(task_id)
            self._ensure_worker()

        self._known_task_ids.add(task_id)
        task = asyncio.create_task(_requeue_later(), name=_requeue_name(task_id))
        self._delayed_requeues.add(task)
        task.add_done_callback(self._delayed_requeues.discard)

    async def _run_supervisor(self) -> None:
        while not self._shutdown_requested:
            # Сброс на каждом проходе внешнего цикла: выход хвоста по новой
            # работе возобновляет штатный надзор (на main это делала рекреация
            # умершего супервизора — хвост сделал супервизор бессмертным).
            self._stop_workers = False
            while not self._shutdown_requested and not self._stop_workers:
                await self._maybe_arm_cancel_events_from_db()
                if not self._resume_gate.is_set():
                    try:
                        # asyncio.timeout, not wait_for: the 3.11 wait_for can
                        # leak an unreleased waiter when the event fires as the
                        # timeout lands (fixed in 3.12) — the loop then sleeps
                        # forever in an idle loop.
                        async with asyncio.timeout(1.0):
                            await self._resume_gate.wait()
                    except TimeoutError:
                        continue
                    if self._shutdown_requested:
                        break

                self._workers = [w for w in self._workers if not w.done()]
                target = await self._available_target_worker_count()
                while len(self._workers) < target:
                    w = asyncio.create_task(self._run_single_worker())
                    self._workers.append(w)

                if not self._workers:
                    break
                done, _ = await asyncio.wait(
                    self._workers,
                    timeout=1.0,
                    return_when=asyncio.FIRST_COMPLETED,
                )
                if done:
                    for w in done:
                        if w in self._workers:
                            self._workers.remove(w)
                        try:
                            exc = w.exception()
                        except asyncio.CancelledError:
                            continue
                        if exc is not None:
                            logger.exception(
                                "Collection queue worker crashed",
                                exc_info=(type(exc), exc, exc.__traceback__),
                            )
                if not self._queue.empty() and len(self._workers) < target:
                    continue
                if (
                    self._queue.empty()
                    and not self._active_task_ids
                    and not any(not worker.done() for worker in self._workers)
                ):
                    break
            # _stop_workers (нет клиентов) заканчивает штатный надзор, пока
            # чужие сборы ещё живы с удерживаемым клиентом — гасить своп отмены
            # в этом окне нельзя: инцидент 07.10.26 не должен повторяться в нём
            # (включая воркер, который ещё не дошёл до регистрации задачи).
            # Условие выхода из хвоста: shutdown, пришла новая работа (штатный
            # цикл выше продолжит надзор и сбросит _stop_workers — иначе
            # enqueue больше не оживляет диспетчер, регрессия к main) или всё
            # пусто (супервизор завершается; следующий enqueue пересоздаст).
            while (
                not self._shutdown_requested
                and self._queue.empty()
                and (
                    self._active_task_ids
                    or any(not worker.done() for worker in self._workers)
                )
            ):
                await self._maybe_arm_cancel_events_from_db()
                # В хвостовом окне штатный цикл не реапит воркеров — собрать
                # креш, чтобы диагностика не превращалась в GC-предупреждение.
                for w in [w for w in self._workers if w.done()]:
                    self._workers.remove(w)
                    try:
                        exc = w.exception()
                    except asyncio.CancelledError:
                        continue
                    if exc is not None:
                        logger.exception(
                            "Collection queue worker crashed",
                            exc_info=(type(exc), exc, exc.__traceback__),
                        )
                await asyncio.sleep(self._CANCEL_SWEEP_INTERVAL_SEC)
            if self._shutdown_requested or self._queue.empty():
                break

    async def _maybe_arm_cancel_events_from_db(self) -> None:
        """Взвести cancel_events задач, отменённых другим процессом (инцидент
        07.10.26: CLI/БД переворачивают строку в CANCELLED, а in-memory
        cancel_event живёт только здесь — сбор качал историю до конца).

        Не чаще раза в секунду (monotonic-гейт), на каждой итерации супервизора
        включая тики паузы — отмена из БД обязана останавливать активный сбор
        и на паузе (pause() = «активные задачи дожидаются», и их отменяют как
        раз в этот момент). При простое чтений нет: супервизор завершается.
        Один пакетный ids+status SELECT — без материализации строки и
        enum-каста; удалённая строка трактуется как отмена (зомби-сбор без
        записи в БД хуже остановки). Чтение с таймаутом (не блокируем
        супервизор на исчерпанном read-pool), сбой — предупреждением без
        трейсбека и повтор на следующем тике: опрос не должен убивать
        супервизор и топить лог.
        """
        now = time.monotonic()
        if now - self._last_cancel_sweep < self._CANCEL_SWEEP_INTERVAL_SEC:
            return
        # Снимок ДО await: задача, зарегистрированная в _active_task_ids, пока
        # выполняется SELECT, в выборку не попала — «нет в результате» для неё
        # означало бы ложную отмену только что начавшегося сбора.
        queried = {
            task_id: cancel_event
            for task_id, cancel_event in self._active_task_ids.items()
            if not cancel_event.is_set()
        }
        if not queried:
            return
        # Бюджет тика списываем только за реальный опрос: пустой своп не должен
        # отодвигать следующий содержательный на полный интервал.
        self._last_cancel_sweep = now
        try:
            status_pairs = await asyncio.wait_for(
                self._channels.tasks.fetch_task_status_pairs(list(queried)),
                timeout=self._CANCEL_SWEEP_READ_TIMEOUT_SEC,
            )
        except Exception as exc:
            logger.warning("Cancel sweep DB read failed: %s", exc)
            return
        status_by_id = dict(status_pairs)
        for task_id, cancel_event in queried.items():
            if task_id not in status_by_id or (
                status_by_id[task_id] == CollectionTaskStatus.CANCELLED.value
            ):
                cancel_event.set()

    async def _run_single_worker(self) -> None:
        while True:
            if self._shutdown_requested or self._stop_workers:
                break
            if not self._resume_gate.is_set():
                try:
                    # See the supervisor loop above: asyncio.timeout avoids the
                    # 3.11 wait_for unreleased-waiter leak.
                    async with asyncio.timeout(1.0):
                        await self._resume_gate.wait()
                except TimeoutError:
                    continue
                if self._shutdown_requested or self._stop_workers:
                    break
            if not await self._wait_if_live_runtime_paused():
                break
            target = await self._available_target_worker_count()
            if len(self._active_task_ids) >= target:
                break
            try:
                task_id, channel, force, full, queued_generation = await asyncio.wait_for(
                    self._queue.get(), timeout=1.0
                )
            except asyncio.TimeoutError:
                if self._queue.empty():
                    break
                continue
            except asyncio.CancelledError:
                break

            # task_done() bookkeeping has two call sites by design: the skip
            # paths inside _validate_task_pre_dispatch already call it before
            # returning None (and we `continue`, skipping the try/finally below),
            # while the dispatch path below calls it once in the finally block.
            # Exactly one task_done() per dequeued item, never two. The skip paths
            # release the item's id with its slot (#2449), as the finally below does
            # for a dispatched item.
            try:
                validated = await self._validate_task_pre_dispatch(
                    task_id, channel, force, full, queued_generation
                )
            except Exception:
                # A transient read error (e.g. "database is locked") here must not
                # strand the PENDING row: drop it from _known_task_ids so a later
                # _ingest_pending_tasks can re-pick it, and release the queue slot.
                logger.warning("Pre-dispatch validation failed for task %d; will requeue", task_id, exc_info=True)
                self._known_task_ids.discard(task_id)
                self._queue.task_done()
                continue
            if validated is None:
                continue
            channel, stored_payload = validated

            cancel_event = asyncio.Event()
            self._active_task_ids[task_id] = cancel_event
            failure = CollectionFailureOutcome()
            should_stop_workers = False
            # What the earlier passes of this task saved; every count this pass
            # writes is theirs plus its own (#2017).
            saved_before = 0
            try:
                waiting = await self._await_join_request(task_id, channel, force=force, full=full)
                if waiting is not None:
                    # The task is deferred and owned by its delayed requeue: nothing was
                    # read this round, and the count did not move.
                    failure = waiting
                    continue
                # Where the last pass of a ``full`` task saved (#2055): this one reads on from there.
                resume_from = _resume_from(stored_payload)
                saved_before = await self._saved_before(task_id, full, resumed=resume_from is not None)
                archive_until, payload = self._archive_until(stored_payload, full=full)
                # The claim is guarded by the pending state and the generation
                # (#2349 review): the row the validate read may be gone or
                # replaced by now (drain + a reused id), and the write lands
                # over the row the item was queued for only — the read answers
                # the write, nothing is collected for an item that claims
                # nothing.
                claimed = await self._channels.update_collection_task(
                    task_id, CollectionTaskStatus.RUNNING, payload=payload,
                    only_from=CollectionTaskStatus.PENDING, generation=queued_generation,
                )
                if claimed == 0:
                    logger.warning(
                        "Collection task %d is no longer claimable (drained between the read and the claim); "
                        "nothing is collected for it",
                        task_id,
                    )
                    continue
                collect_kwargs = self._build_collect_kwargs(
                    task_id, full=full, force=force, cancel_event=cancel_event, saved_before=saved_before,
                    archive_until=archive_until, resume_from=resume_from,
                )
                count = await self._collector.collect_single_channel(channel, **collect_kwargs)
                await self._handle_collection_completion(
                    task_id, channel, count, cancel_event=cancel_event, force=force, saved_before=saved_before,
                )
                self._retried_tasks.discard(task_id)
                self._retry_pass.pop(task_id, None)
            except Exception as exc:
                failure = await self._handle_collection_exception(
                    exc, task_id=task_id, channel=channel, force=force, full=full,
                    saved_before=saved_before, generation=queued_generation,
                )
            finally:
                self._active_task_ids.pop(task_id, None)
                # Said nothing to a deferral (the task ended for good) — nothing to keep.
                self._full_resume_points.pop(task_id, None)
                if not failure.keep_known_task_id:
                    self._known_task_ids.discard(task_id)
                self._queue.task_done()
                if not failure.keep_known_task_id:
                    # A kept task is still pending: the count did not move (#1877).
                    await self._log_progress()
                if failure.stop_after_no_clients:
                    self._stop_workers = True
                    should_stop_workers = True
            if should_stop_workers:
                break

    async def _log_progress(self) -> None:
        """«Сколько ещё собирать»: остаток незавершённых задач после каждой задачи."""
        try:
            left = await self._channels.tasks.count_active_channel_tasks()
        except Exception:
            return  # ponytail: прогресс-строка косметическая — не роняем воркер
        logger.info("Collection queue progress: %d task(s) left to collect", left)

    async def _await_join_request(
        self, task_id: int, channel: Channel, *, force: bool, full: bool
    ) -> CollectionFailureOutcome | None:
        """A chat whose join request still waits for an admin is not read before the
        approval (#2154): only the requester will be let in, and a pass by any other
        account comes to a ChannelPrivateError that would deactivate the channel.

        Returns the outcome of a task that waits, or ``None`` when the pass goes on —
        no request waits, or one was approved since (``joined`` is journaled and the
        requester remembered as an account that can read the chat).
        """
        if self._join_log is None:
            return None
        # Imported here, not at the top: the queue is the runtime, the watch a service.
        from tg_agent.services import join_watch

        try:
            request = await self._join_log.latest_request(marked_channel_id(channel.channel_id))
        except Exception:
            logger.warning(
                "Join journal unreadable for channel %d; reading it without the request gate",
                channel.channel_id,
                exc_info=True,
            )
            return None
        if request is None:
            return None
        pool = getattr(self._collector, "_pool", None)
        if pool is None:
            return None
        try:
            verdict = await join_watch.follow_join_request(pool, self._join_log, channel_id=channel.channel_id)
        except Exception as exc:
            # The requester's account is busy, flooded or gone, or Telegram refused: the
            # chat waits — never read by another account, never a failed pass.
            verdict, reason = "failed", error_text(exc)
        else:
            reason = ""
        if verdict in ("none", "joined"):
            # Approved since — or approved between the two reads of the journal.
            return None
        run_after = datetime.now(timezone.utc) + timedelta(seconds=self.JOIN_REQUEST_RETRY_SEC)
        note = (
            "Отложено: заявка на вступление ждёт одобрения администратора"
            if verdict == "waiting"
            else f"Отложено: не удалось проверить заявку на вступление: {reason}"
        )
        await self._defer_collection_task(
            task_id, channel, force=force, full=full, run_after=run_after, note=note
        )
        # Said after the deferral is on the row: a refused write leaves no line
        # promising a deferral that did not happen (the failure's own line follows).
        if verdict == "waiting":
            # The designed outcome, once per deferral: a request waits for an admin.
            logger.info(
                "Rescheduled collection task %d for channel %d until %s: the join request waits for an admin",
                task_id, channel.channel_id, run_after.isoformat(),
            )
        else:
            # Not a wait: the requester's standing could not be asked. Said here too,
            # and loudly — a refusal every five minutes (a removed account, a flood)
            # must not read as the designed wait.
            logger.warning(
                "Rescheduled collection task %d for channel %d until %s: the requester's standing "
                "could not be asked: %s",
                task_id, channel.channel_id, run_after.isoformat(), reason,
            )
        return CollectionFailureOutcome(keep_known_task_id=True)

    async def _saved_before(self, task_id: int, full: bool, *, resumed: bool = False) -> int:
        """What the earlier passes of a task saved; the next pass adds to it (#2017).

        A deferral leaves the count on the row, so the row is where it is read
        back — the same after a restart. A ``full`` pass reads from the top and
        counts that part again: it stands for the whole task and adds to nothing.
        One that continues from where an earlier pass of the task saved (#2055)
        adds to what the row holds, like any other continuation.
        """
        if full and not resumed:
            return 0
        task = await self._channels.get_collection_task(task_id)
        return int(task.messages_collected or 0) if task is not None else 0

    @staticmethod
    def _archive_until(
        stored_payload: dict[str, Any], *, full: bool
    ) -> tuple[datetime | None, dict[str, Any] | None]:
        """Where a ``full`` task's archive ends (#2130), and the payload to
        store when the mark is new. ``stored_payload`` is the task row's, as
        read before the dispatch.

        A ``full`` task starts from the top like a first run: its first pass is
        silent by the cursor, a cut one is continued from where its pass saved
        (#2055), so the moment the task began lives on the row — stored before
        the first pass runs, read before every later one.

        An initial collection carries no mark here: its boundary is the
        channel's, written by the collector and read by every pass of the
        channel (#2164). A row marked before that (#2130) keeps its mark.
        """
        payload = dict(stored_payload)
        stored = payload.get("archive_until")
        if stored is not None:
            return datetime.fromisoformat(cast("str", stored)), None
        if not full:
            return None, None
        began = datetime.now(timezone.utc)
        payload["archive_until"] = began.isoformat()
        return began, payload

    def _build_collect_kwargs(
        self, task_id: int, *, full: bool, force: bool, cancel_event: asyncio.Event, saved_before: int = 0,
        archive_until: datetime | None = None, resume_from: int | None = None,
    ) -> dict:
        """Build the kwargs for ``collect_single_channel``, including a progress
        callback bound to ``task_id``, the task's archive mark (#2130), where
        its last pass saved (#2055) and a ``cancel_event``, the last three only
        when the collector's signature accepts them. Split out of
        ``_run_single_worker`` (#922).
        The callback writes the task's count: ``saved_before`` plus this pass's.
        """
        async def _progress(count: int) -> None:
            await self._channels.update_collection_task_progress(task_id, saved_before + count)

        collect_kwargs = {
            "full": full,
            "progress_callback": _progress,
            "force": force,
        }
        try:
            parameters = inspect.signature(self._collector.collect_single_channel).parameters
            has_var_keyword = any(
                parameter.kind == inspect.Parameter.VAR_KEYWORD
                for parameter in parameters.values()
            )
            accepts_cancel_event = "cancel_event" in parameters or has_var_keyword
            accepts_archive_until = "archive_until" in parameters or has_var_keyword
            accepts_resume_from = "resume_from" in parameters or has_var_keyword
        except (TypeError, ValueError):
            # Unintrospectable: a double, never the collector — it takes no mark.
            accepts_cancel_event = True
            accepts_archive_until = False
            accepts_resume_from = False
        if accepts_cancel_event:
            collect_kwargs["cancel_event"] = cancel_event
        if archive_until is not None and accepts_archive_until:
            collect_kwargs["archive_until"] = archive_until
        if resume_from is not None and accepts_resume_from:
            collect_kwargs["resume_from"] = resume_from
        return collect_kwargs

    async def _validate_task_pre_dispatch(
        self, task_id: int, channel: Channel, force: bool, full: bool, generation: int = 0
    ) -> tuple[Channel, dict[str, Any]] | None:
        """Run every pre-dispatch guard for a dequeued task.

        Returns the channel to collect (refreshed from DB when applicable)
        together with the task row's stored payload — this is the read the
        dispatch already makes of that row — or ``None`` when the task must be
        skipped — in which case this method has already marked the queue item
        done, released its id and cancelled/requeued as needed.
        Split out of ``_run_single_worker`` (#922).
        """

        def _skip() -> None:
            # The item ends here, and its id with it (#2449): a skipped item owns nothing,
            # so the DB pull reads the row behind that id again — a task created on a reused
            # id is picked up by the next tick instead of being passed by until a restart.
            # A delayed requeue is the one skip that keeps the id: its timer owns the task.
            self._known_task_ids.discard(task_id)
            self._queue.task_done()

        task = await self._channels.get_collection_task(task_id)
        if task is None:
            logger.info("Task %d skipped: task was deleted before collection", task_id)
            _skip()
            return None
        if task.generation != generation:
            # The row this item was queued for is gone: clear-pending deleted it
            # and SQLite handed its id to another task (#2349 review). The item's
            # generation names the row it was created against — a replacement on
            # the reused id answers a different one, and neither is collected
            # from here.
            logger.warning(
                "Task %d skipped: the queued item names generation %d, its row is generation %d "
                "(the row was drained and its id reused)",
                task_id,
                generation,
                task.generation,
            )
            _skip()
            return None
        if task.channel_id != channel.channel_id:
            # The row this item was queued for is gone: clear-pending deleted it
            # and SQLite handed its id to another task (#2349 review). The item's
            # id now names a row that collects another channel — neither the
            # queued channel nor the row's own is addressed from here.
            logger.warning(
                "Task %d skipped: the queued item names channel %d, its row now names channel %d "
                "(the row was drained and its id reused)",
                task_id,
                channel.channel_id,
                task.channel_id,
            )
            _skip()
            return None
        if task and task.status == CollectionTaskStatus.CANCELLED:
            _skip()
            return None
        if task.run_after is not None:
            remaining = task.run_after.timestamp() - time.time()
            if remaining > 0:
                self._schedule_requeue_after_delay(
                    task_id=task_id,
                    channel=channel,
                    force=force,
                    full=full,
                    generation=task.generation,
                    run_after=task.run_after,
                )
                self._queue.task_done()
                return None

        fresh_channel = None
        if channel.id is not None:
            fresh_channel = await self._channels.get_by_pk(channel.id)
            if fresh_channel is None:
                # The cancel is bound to the row the identity read above answered
                # (#2476): a drain that landed between the two reads hands the id
                # to another task, and a bare-id cancel would flip that one.
                await self._channels.cancel_collection_task(
                    task_id,
                    note="Канал удалён до начала сбора.",
                    expect_generation=task.generation,
                )
                logger.info(
                    "Task %d skipped: channel %d was deleted before collection",
                    task_id,
                    channel.channel_id,
                )
                _skip()
                return None
        if fresh_channel is not None:
            channel = fresh_channel
        if channel.is_filtered and not force:
            await self._channels.cancel_collection_task(
                task_id,
                note="Канал отфильтрован до начала сбора.",
                expect_generation=task.generation,
            )
            logger.info(
                "Task %d skipped: channel %d is filtered",
                task_id,
                channel.channel_id,
            )
            _skip()
            return None

        if self._shutdown_requested:
            _skip()
            return None
        if not channel.is_active:
            await self._channels.cancel_collection_task(
                task_id,
                note="Канал деактивирован до начала сбора.",
                expect_generation=task.generation,
            )
            logger.info(
                "Task %d skipped: channel %d is inactive",
                task_id,
                channel.channel_id,
            )
            _skip()
            return None
        return channel, dict(cast("dict[str, Any]", task.payload or {}))

    async def _handle_collection_completion(
        self, task_id: int, channel: Channel, count: int, *, cancel_event: asyncio.Event, force: bool,
        saved_before: int = 0,
    ) -> None:
        """Persist the terminal status of a finished collection.

        The task's count is what all its passes saved; a finished task carries
        no deferral. Requeues (on shutdown) or cancels when the run was
        cancelled, else marks it COMPLETED with an optional "skipped" note when
        the channel became filtered mid-run. Split out of ``_run_single_worker``
        (#922). A pass the stream idle timeout cut short never gets here: it is
        raised to ``_handle_stream_idle`` — and one that could not write what
        it read to ``_handle_unwritten_pass``.
        """
        # The collect run already succeeded here — messages are saved and
        # last_collected_id is advanced. A transient DatabaseBusyError on these
        # post-read guards must NOT drag the successful task into FAILED (#1249),
        # so treat a busy read as "not cancelled / no skip note" and still mark
        # the task COMPLETED. Mirrors the pre-dispatch busy guard at the top of
        # the worker loop.
        try:
            persisted = await self._channels.get_collection_task(task_id)
        except (DatabaseBusyError, sqlite3.OperationalError) as exc:
            if not _is_transient_busy_error(exc):
                raise
            logger.warning(
                "DB busy reading task %d after successful collect; assuming not cancelled", task_id
            )
            persisted = None
        persisted_cancelled = (
            persisted is not None
            and persisted.status == CollectionTaskStatus.CANCELLED
        )
        collector_cancelled = bool(getattr(self._collector, "is_cancelled", False))
        cancelled = cancel_event.is_set() or persisted_cancelled or collector_cancelled
        if cancelled:
            if self._shutdown_requested and not persisted_cancelled:
                try:
                    await self._reset_task_to_pending_after_shutdown(task_id)
                    logger.info("Task %d requeued after service shutdown interrupted collection", task_id)
                except (ValueError, RuntimeError):
                    logger.debug("Could not reset task %d during shutdown", task_id)
            else:
                await self._channels.cancel_collection_task(
                    task_id,
                    note="Задача отменена во время сбора.",
                )
                logger.info("Task %d cancelled during collection", task_id)
            return
        note = None
        if count == 0 and not force and channel.id is not None:
            try:
                after_ch = await self._channels.get_by_pk(channel.id)
            except (DatabaseBusyError, sqlite3.OperationalError) as exc:
                if not _is_transient_busy_error(exc):
                    raise
                # Busy on the skip-note lookup only costs us the cosmetic
                # "Пропущен: <reason>" note — never fail the completed task (#1249).
                logger.warning(
                    "DB busy reading channel %d for skip note on task %d; completing without note",
                    channel.channel_id,
                    task_id,
                )
                after_ch = None
            if after_ch and after_ch.is_filtered and not channel.is_filtered:
                before_flags = set((channel.filter_flags or "").split(",")) - {""}
                after_flags = set((after_ch.filter_flags or "").split(",")) - {""}
                new_flags = after_flags - before_flags
                reason = next(iter(new_flags), "low_subscriber_ratio")
                note = f"Пропущен: {reason}"
        saved = saved_before + count
        await self._channels.update_collection_task(
            task_id,
            CollectionTaskStatus.COMPLETED,
            messages_collected=saved,
            note=note,
            close_deferral=True,
        )
        if channel.terminal_code and channel.id is not None:
            # The channel collected fine — the terminal stamp is stale (#1783),
            # clear it so the bulk enqueue admits the channel again.
            await self._channels.clear_channel_terminal(channel.id)
        if channel.id is not None:
            self._channel_private_error_counts.pop(channel.id, None)
            self._channel_failed_pass_counts.pop(channel.id, None)  # #1895
        logger.info("Collected %d messages from channel %d", saved, channel.channel_id)

    async def _defer_collection_task(
        self,
        task_id: int,
        channel: Channel,
        *,
        force: bool,
        full: bool,
        run_after: datetime,
        note: str,
        requeue: bool = True,
        messages_collected: int | None = None,
        payload: dict[str, Any] | None = None,
    ) -> None:
        """Persist a deferral before scheduling its in-memory wakeup.

        With no connected clients, leave ownership in the database so the pull
        loop can pick the task up when collection becomes available again.
        The task keeps the count it has: ``messages_collected`` replaces it only
        when given (#2017). ``payload`` replaces the task's stored one, for a
        continuation that must not run like the first attempt.

        A ``full`` task whose pass was cut after it saved is deferred with
        where that pass saved (``resume_from`` on its payload, #2055): the
        deferral is written before the retry can run, so the retry — and one
        after a restart — starts there, never from the top.
        """
        self._retried_tasks.discard(task_id)
        payload = await self._payload_with_resume(task_id, payload)
        await self._channels.reschedule_collection_task(
            task_id, run_after=run_after, note=note, messages_collected=messages_collected, payload=payload,
        )
        if requeue:
            # The row the deferral just wrote carries its own generation (#2349
            # review): the in-memory wakeup claims the row it names — a row that
            # was replaced meanwhile answers a different generation and the
            # claim writes nothing.
            row = await self._channels.get_collection_task(task_id)
            self._schedule_requeue_after_delay(
                task_id=task_id, channel=channel, force=force, full=full,
                generation=row.generation if row is not None else 0, run_after=run_after,
            )

    async def _payload_with_resume(self, task_id: int, payload: dict[str, Any] | None) -> dict[str, Any] | None:
        """``payload`` with the saved place of a cut pass merged in (#2055).

        A pass whose run keeps its own place ended with the place on its
        exception: every deferral of that task writes it — the deferral is on
        the row before the retry can run, so the retry, and one after a
        restart, starts there. ``payload`` given is merged, ``None`` is read
        off the row; nothing to say leaves both as they were.
        """
        saved_at = self._full_resume_points.pop(task_id, None)
        if saved_at is None:
            return payload
        if payload is None:
            task = await self._channels.get_collection_task(task_id)
            payload = dict(cast("dict[str, Any]", (task.payload if task else None) or {}))
        return {**payload, "resume_from": saved_at}

    def _note_full_resume(self, task_id: int, exc: Exception) -> None:
        """A pass whose run keeps its own place was cut after it saved: its task
        reads on from there when a deferral comes (#2055).

        The collector leaves the place on the exception the run ended with
        (``CollectionRun.report``) — only a run that keeps its own place sets
        it, whatever ``full`` the task row now says: an idle deferral sends
        the retry back incremental, and that retry's own cut must move the
        place again, not keep the stale one. The channel row's cursor is not
        the place: it only moves forward, and on a channel collected before
        it sits above the read. A pass that saved nothing says nothing — the
        task keeps reading from the top, as a new one does.
        """
        saved_at = cut_pass_place(exc)
        if saved_at is not None:
            self._full_resume_points[task_id] = saved_at

    async def _handle_collection_exception(
        self, exc: Exception, *, task_id: int, channel: Channel, force: bool, full: bool,
        saved_before: int = 0, generation: int = 0,
    ) -> CollectionFailureOutcome:
        """Handle a failure raised while collecting a single channel.

        Returns named ownership and stop decisions for the worker
        loop's finally block. The ``isinstance`` chain mirrors the original
        except-clause precedence exactly. Split out of ``_run_single_worker`` (#922).
        """
        # Any non-ChannelPrivateError outcome breaks the deactivation streak —
        # including infra outages (flooded accounts, rate limits), so a dead
        # channel must earn its own streak, not ride a busy network's.
        if not isinstance(exc, ChannelPrivateError) and channel.id is not None:
            self._channel_private_error_counts.pop(channel.id, None)
        self._note_full_resume(task_id, exc)
        if isinstance(exc, CollectionStreamIdleError):
            # Neither a failed pass nor a finished one: the stream went silent
            # before the end of the history, and the task says so (#2015).
            return await self._handle_stream_idle(task_id, channel, exc, force=force, saved_before=saved_before)
        if isinstance(exc, CollectionPersistenceError):
            # Neither a finished pass nor a retry-worthy one: the database
            # refused a write, and the task says which (#2149).
            return await self._handle_unwritten_pass(
                task_id, channel, exc, force=force, full=full, saved_before=saved_before
            )
        if isinstance(exc, AllCollectionClientsFloodedError):
            run_after = exc.next_available_at + timedelta(seconds=5)
            # The window and what blocks each account: the pick's own verdict
            # (#1847). The window alone named neither the limiter nor the
            # account (#2004).
            note = (
                "Отложено: все аккаунты во Flood Wait "
                f"до {exc.next_available_at.astimezone(timezone.utc).isoformat()}"
                f"{blocked_accounts_suffix(exc.accounts)}"
            )
            await self._defer_collection_task(
                task_id, channel, force=force, full=full, run_after=run_after, note=note
            )
            # Designed quiet waiting (#1879): one INFO line per task, not a
            # warning mass — only "no active connected clients" stays loud.
            logger.info(
                "Rescheduled collection task %d for channel %d until %s: all clients flooded%s",
                task_id,
                channel.channel_id,
                run_after.isoformat(),
                blocked_accounts_suffix(exc.accounts),
            )
            return CollectionFailureOutcome(keep_known_task_id=True)
        if isinstance(exc, UsernameResolveFloodWaitDeferredError):
            run_after = await self._resolve_retry_at(
                exc.next_available_at + timedelta(seconds=RESOLVE_USERNAME_BACKOFF_BUFFER_SEC)
            )
            note = (
                "Отложено: Flood Wait на resolve_username до "
                f"{run_after.astimezone(timezone.utc).isoformat()}"
            )
            await self._defer_collection_task(
                task_id, channel, force=force, full=full, run_after=run_after, note=note
            )
            logger.info(
                "Rescheduled collection task %d for channel %d until %s: username resolve flood wait",
                task_id,
                channel.channel_id,
                run_after.isoformat(),
            )
            return CollectionFailureOutcome(keep_known_task_id=True)
        if isinstance(exc, UsernameResolveRateLimitedError):
            run_after = await self._resolve_retry_at(exc.run_after_with_buffer())
            note = (
                "Отложено: resolve_username rate-limited до "
                f"{run_after.astimezone(timezone.utc).isoformat()}"
            )
            await self._defer_collection_task(
                task_id, channel, force=force, full=full, run_after=run_after, note=note
            )
            logger.info(
                "Rescheduled collection task %d for channel %d until %s: "
                "username resolve rate-limited on %s",
                task_id,
                channel.channel_id,
                run_after.isoformat(),
                exc.phone,
            )
            return CollectionFailureOutcome(keep_known_task_id=True)
        if isinstance(exc, TelegramRateLimitedError):
            # The calibrated gate (#1418) legitimately binds on peak collector
            # minutes (media 50/min vs the 48/min history cap): deferring the
            # task is the designed outcome, not a failure — mirror the
            # resolve-rate-limited branch above.
            run_after = datetime.now(timezone.utc) + timedelta(
                seconds=exc.retry_after_sec + GATE_RATE_LIMIT_RETRY_BUFFER_SEC
            )
            # Name the limiter that refused: the RPC boundary reports it as the
            # budget (resolve_username, flood_backoff, …); without one it is the gate.
            source = getattr(exc, "budget", None) or "gate"
            limit = "resolve_username" if source == "resolve_username" else f"{source} {exc.category}"
            note = f"Отложено: {limit} rate-limited до {run_after.astimezone(timezone.utc).isoformat()}"
            await self._defer_collection_task(
                task_id, channel, force=force, full=full, run_after=run_after, note=note
            )
            logger.info(
                "Rescheduled collection task %d for channel %d until %s: %s rate-limited on %s",
                task_id,
                channel.channel_id,
                run_after.isoformat(),
                limit,
                exc.phone,
            )
            return CollectionFailureOutcome(keep_known_task_id=True)
        if isinstance(exc, NoActiveCollectionClientsError):
            run_after = datetime.now(timezone.utc) + timedelta(
                seconds=self.NO_CLIENTS_RETRY_DELAY_SEC
            )
            await self._defer_collection_task(
                task_id, channel, force=force, full=full, run_after=run_after,
                note=self.NO_CLIENTS_REQUEUE_NOTE, requeue=False,
            )
            drained_task_ids = self._drain_memory_queue()
            for drained_task_id in drained_task_ids:
                self._known_task_ids.discard(drained_task_id)
            logger.warning(
                "Deferred collection task %d for channel %d until %s: no active connected clients; "
                "left %d queued task(s) pending in DB",
                task_id,
                channel.channel_id,
                run_after.isoformat(),
                len(drained_task_ids),
            )
            return CollectionFailureOutcome(stop_after_no_clients=True)
        if isinstance(exc, ChannelPrivateError):
            await self._handle_channel_private_error(task_id, channel, exc)
            return CollectionFailureOutcome()
        terminal_code = _terminal_collection_code(exc)
        if terminal_code is not None and channel.id is not None:
            await self._handle_terminal_username_error(task_id, channel, terminal_code)
            return CollectionFailureOutcome()
        if isinstance(exc, ConnectionError):
            outcome = await self._try_reconnect_and_requeue(task_id, channel, full, force, exc, generation)
            if outcome == "requeued":
                # Task is PENDING and back in the in-memory queue; keep it owned.
                return CollectionFailureOutcome(keep_known_task_id=True)
            if outcome == "pending":
                # Queue was full: the task is PENDING in the DB. Do NOT overwrite
                # to FAILED — that would strand the retry (the pull loop only
                # re-picks PENDING). keep_known_task_id=False so the worker's
                # finally drops it from _known_task_ids and the pull loop re-picks
                # it (#1248).
                logger.warning(
                    "ConnectionError for channel %d: reconnected but queue full; task %d stays "
                    "PENDING for the DB pull loop",
                    channel.channel_id,
                    task_id,
                )
                return CollectionFailureOutcome()
            self._retried_tasks.discard(task_id)
            await self._update_task_status_shutdown_safe(
                task_id, CollectionTaskStatus.FAILED, error=error_text(exc),
            )
            logger.exception("Collection failed for channel %d (reconnect failed)", channel.channel_id)
            return CollectionFailureOutcome()
        self._retried_tasks.discard(task_id)
        tl_note = unknown_tl_type_note(exc)
        reason = tl_note or error_text(exc)
        if tl_note:
            # Retry pass still applies: Telegram serves new types unevenly across its servers.
            logger.warning(
                "Skipping channel %d: Telegram schema is newer than Telethon — %s", channel.channel_id, tl_note
            )
        else:
            logger.exception("Collection failed for channel %d", channel.channel_id)
        # Every failure that comes this far goes to the retry pass,
        # ChannelInvalidError included: the channel collects once its dialogs are
        # warmed, and a truly dead one exhausts the attempts and stays FAILED. A
        # failure that is not to be retried ends in its own branch above.
        # FAILED is the final outcome only (#2134). A task with retry budget
        # left goes back to PENDING in one write. Written first, the terminal
        # status stood on the row until the deferral landed moments later: a
        # reader in between saw a finished task for a retry already due, and a
        # stop in that gap lost the retry.
        attempts = self._retry_pass.get(task_id, 0) + 1
        if attempts >= self.RETRY_PASS_MAX_ATTEMPTS:
            self._retry_pass.pop(task_id, None)  # exhausted: terminal FAILED
            if channel.id is not None:
                failed_passes = self._channel_failed_pass_counts.get(channel.id, 0) + 1
                self._channel_failed_pass_counts[channel.id] = failed_passes
                if failed_passes >= self.FAILED_PASS_SKIP_THRESHOLD:
                    logger.warning(
                        "Channel %d (pk=%d) failed %d consecutive passes; pausing its "
                        "enqueues until a pass completes or the daemon restarts (#1895)",
                        channel.channel_id,
                        channel.id,
                        failed_passes,
                    )
            await self._update_task_status_shutdown_safe(task_id, CollectionTaskStatus.FAILED, error=reason)
            return CollectionFailureOutcome()
        self._retry_pass[task_id] = attempts
        # Same delayed-requeue path as the flood/gate branches: the delay keeps the
        # retry out of the fresh channels' way; restart-survival and single-pickup
        # semantics are inherited from that machinery.
        run_after = datetime.now(timezone.utc) + timedelta(seconds=self.RETRY_PASS_DELAY_SEC)
        await self._defer_collection_task(
            task_id, channel, force=force, full=full, run_after=run_after,
            note=f"Retry pass {attempts + 1}/{self.RETRY_PASS_MAX_ATTEMPTS}: {reason}",
        )
        logger.warning(
            "Retry pass: task %d re-enqueued for channel %d (attempt %d/%d)",
            task_id,
            channel.channel_id,
            attempts + 1,
            self.RETRY_PASS_MAX_ATTEMPTS,
        )
        return CollectionFailureOutcome(keep_known_task_id=True)

    async def _handle_stream_idle(
        self, task_id: int, channel: Channel, exc: CollectionStreamIdleError, *, force: bool,
        saved_before: int = 0,
    ) -> CollectionFailureOutcome:
        """Continue a pass the stream idle timeout cut short (#2015).

        What the pass read is saved and the pass's place sits past it, so the
        retry starts there, never from the top: a ``full`` task that saved
        something goes back to the queue incremental. One that saved nothing
        moved no cursor and stays ``full``. On a channel the cursor could not
        follow — collected before, a ``full`` read below its cursor — the
        place rides on the payload (#2055). Bounded like the retry pass —
        after ``RETRY_PASS_MAX_ATTEMPTS`` idle passes the task ends FAILED
        with the reason. Under a blocked read the retry waits for the guard's
        window — the later of it and the plain retry delay (#2004).
        """
        # The task's count, in the row now and if the task ends here: what the
        # earlier passes saved plus this pass (#2017).
        saved = saved_before + exc.collected
        attempts = self._retry_pass.get(task_id, 0) + 1
        if attempts >= self.RETRY_PASS_MAX_ATTEMPTS:
            self._retry_pass.pop(task_id, None)
            await self._update_task_status_shutdown_safe(
                task_id,
                CollectionTaskStatus.FAILED,
                messages_collected=saved,
                error=error_text(exc),
                note=self.STREAM_IDLE_GAVE_UP_NOTE,
            )
            logger.warning(
                "Task %d for channel %d gave up after %d idle passes: %s",
                task_id,
                channel.channel_id,
                attempts,
                error_text(exc),
            )
            return CollectionFailureOutcome()
        self._retry_pass[task_id] = attempts
        # Never sooner than the plain retry delay; under a blocked read, not
        # before the guard's window opens (plus the gate's slack) — inside it
        # the same read waits at the same guard again.
        run_after = datetime.now(timezone.utc) + timedelta(seconds=self.RETRY_PASS_DELAY_SEC)
        if exc.retry_at is not None:
            run_after = max(
                run_after,
                exc.retry_at + timedelta(seconds=GATE_RATE_LIMIT_RETRY_BUFFER_SEC),
            )
        note = (
            "Отложено: чтение прервано таймаутом простоя, сохранено "
            f"{exc.collected} сообщ. за этот проход; продолжение с места остановки в "
            f"{run_after.astimezone(timezone.utc).isoformat()} "
            f"(попытка {attempts + 1} из {self.RETRY_PASS_MAX_ATTEMPTS})"
        )
        if exc.blocked:
            note = f"{note}; чтение было заблокировано: {exc.blocked}"
        task = await self._channels.get_collection_task(task_id)
        payload = dict(cast("dict[str, Any]", (task.payload if task else None) or {}))
        # A ``full`` task goes back incremental only once the cut pass saved
        # something. With nothing saved neither cursor nor payload place moved,
        # and an incremental retry would never read the history below them —
        # the task stays ``full`` and reads from the top, as it was asked to.
        if exc.collected:
            payload["full"] = False
        await self._defer_collection_task(
            task_id, channel, force=force, full=bool(payload.get("full", False)), run_after=run_after, note=note,
            messages_collected=saved, payload=payload,
        )
        logger.info(
            "Rescheduled collection task %d for channel %d until %s: the stream went "
            "silent after %d message(s) (attempt %d of %d)",
            task_id,
            channel.channel_id,
            run_after.isoformat(),
            exc.collected,
            attempts + 1,
            self.RETRY_PASS_MAX_ATTEMPTS,
        )
        return CollectionFailureOutcome(keep_known_task_id=True)

    async def _handle_unwritten_pass(
        self,
        task_id: int,
        channel: Channel,
        exc: CollectionPersistenceError,
        *,
        force: bool,
        full: bool,
        saved_before: int = 0,
    ) -> CollectionFailureOutcome:
        """End a pass that could not write what it read (#2149).

        A busy database is waited for: the task is deferred with the reason and
        read again from the cursor, bounded like an idle pass. Any other write
        failure is the task's verdict at once — FAILED with the reason and
        what the pass did store. No retry pass, and no #1895 pause: a database
        that refuses a write is not the channel's fault, and it does not come
        right in thirty seconds.

        A cursor that did not move is the one deferral that drops a count:
        the retry reads what the pass stored above it again and counts that
        part once more, so only what the cursor sits past is a base (#2170) —
        a continued pass's retry reads on from its saved place and rereads
        nothing of it (#2055).
        """
        # What the task saved: the earlier passes plus this one (#2017).
        saved = saved_before + exc.collected
        attempts = self._retry_pass.get(task_id, 0) + 1
        if (
            exc.cause is not None
            and _is_transient_busy_error(exc.cause)
            and attempts < self.RETRY_PASS_MAX_ATTEMPTS
        ):
            self._retry_pass[task_id] = attempts
            run_after = datetime.now(timezone.utc) + timedelta(seconds=self.RETRY_PASS_DELAY_SEC)
            note = (
                f"Отложено: {error_text(exc)}; повтор в "
                f"{run_after.astimezone(timezone.utc).isoformat()} "
                f"(попытка {attempts + 1} из {self.RETRY_PASS_MAX_ATTEMPTS})"
            )
            await self._defer_collection_task(
                task_id, channel, force=force, full=full, run_after=run_after, note=note,
                messages_collected=saved - _reread(exc),
            )
            logger.info(
                "Rescheduled collection task %d for channel %d until %s: the database is "
                "busy (attempt %d of %d)",
                task_id,
                channel.channel_id,
                run_after.isoformat(),
                attempts + 1,
                self.RETRY_PASS_MAX_ATTEMPTS,
            )
            return CollectionFailureOutcome(keep_known_task_id=True)
        self._retry_pass.pop(task_id, None)
        await self._update_task_status_shutdown_safe(
            task_id, CollectionTaskStatus.FAILED, messages_collected=saved, error=error_text(exc)
        )
        logger.warning(
            "Task %d for channel %d failed: the pass could not write what it read: %s",
            task_id,
            channel.channel_id,
            error_text(exc),
        )
        return CollectionFailureOutcome()

    async def _handle_terminal_username_error(
        self, task_id: int, channel: Channel, terminal_code: str
    ) -> None:
        """Stamp a terminal username failure and stop the daily re-enqueue cycle (#1783).

        The channel is NOT deactivated (the numeric-id path may still collect it
        once an account's dialog cache warms): the bulk enqueue skips it for the
        configurable defer window instead. No retry pass — every attempt against
        a dead name burns one real resolve. A reoccupied username additionally
        lands in the review quarantine: the stored row's identity has drifted.
        """
        self._retried_tasks.discard(task_id)
        self._retry_pass.pop(task_id, None)
        pk = channel.id
        if pk is None:  # unreachable: the caller guards, this narrows for type-checkers
            return
        now = datetime.now(timezone.utc)
        await self._channels.set_channel_terminal(pk, terminal_code, now)
        if terminal_code == TERMINAL_CODE_MISMATCH:
            await self._channels.set_channel_review(
                pk,
                f"UsernameChannelIdMismatch: @{channel.username or channel.channel_id} "
                f"now resolves to another channel ({now:%Y-%m-%d})",
            )
        await self._update_task_status_shutdown_safe(
            task_id,
            CollectionTaskStatus.FAILED,
            error=f"{terminal_code}: terminal username failure, bulk re-enqueue deferred",
        )
        logger.warning(
            "Channel %d (pk=%d) terminal username failure %s; stamped %s, "
            "bulk re-enqueue deferred",
            channel.channel_id,
            channel.id,
            terminal_code,
            now.isoformat(),
        )

    async def _handle_channel_private_error(
        self, task_id: int, channel: Channel, exc: ChannelPrivateError
    ) -> None:
        """Count consecutive ChannelPrivateError failures per channel pk (#1451).

        At ``CHANNEL_PRIVATE_DEACTIVATE_THRESHOLD`` auto-deactivate — the same
        ``set_active(False, origin="auto")`` + ``type='unavailable'`` pair the
        resolve-gone path uses (dispatcher channels_mixin). A human active
        decision suppresses the deactivation (rowcount 0): log once and stop
        counting.
        """
        self._retried_tasks.discard(task_id)
        error = f"ChannelPrivateError: {exc}"[:500]
        if channel.id is None:
            await self._update_task_status_shutdown_safe(
                task_id, CollectionTaskStatus.FAILED, error=error
            )
            return
        streak = self._channel_private_error_counts.get(channel.id, 0) + 1
        self._channel_private_error_counts[channel.id] = streak
        # FAILED first: a busy-DB failure below must not strand the task RUNNING.
        await self._update_task_status_shutdown_safe(
            task_id, CollectionTaskStatus.FAILED, error=error
        )
        if streak < CHANNEL_PRIVATE_DEACTIVATE_THRESHOLD:
            return
        self._channel_private_error_counts.pop(channel.id, None)
        if await self._channels.set_active(
            channel.id,
            False,
            reason=f"{CHANNEL_PRIVATE_DEACTIVATE_THRESHOLD} consecutive ChannelPrivateError",
        ) == 0:
            logger.info(
                "Suppressed auto-deactivation of channel %d (pk=%d): rowcount 0 "
                "(operator-kept active or channel row removed)",
                channel.channel_id,
                channel.id,
            )
            return
        await self._channels.set_type(channel.channel_id, "unavailable")
        logger.warning(
            "Channel %d (pk=%d) deactivated after %d consecutive ChannelPrivateError",
            channel.channel_id,
            channel.id,
            CHANNEL_PRIVATE_DEACTIVATE_THRESHOLD,
        )

    async def _run_worker(self) -> None:
        await self._run_single_worker()

    async def _update_task_status_shutdown_safe(
        self, task_id: int, status: CollectionTaskStatus, **kwargs
    ) -> None:
        """Update collection task status, suppressing DB errors during shutdown.

        The queue ends a task here: the write closes its last deferral too —
        the retry time and the note are not left on a task that runs no more (#2017).
        """
        try:
            await self._channels.update_collection_task(task_id, status, close_deferral=True, **kwargs)
        except (ValueError, RuntimeError):
            if not self._shutdown_requested:
                raise
            logger.debug("Could not update task %d status during shutdown", task_id)

    async def _reset_task_to_pending_after_shutdown(self, task_id: int) -> None:
        reset = getattr(self._channels, "reset_collection_task_to_pending", None)
        if callable(reset):
            await cast(Any, reset(task_id, note=self.SHUTDOWN_REQUEUE_NOTE))
            return
        await self._channels.update_collection_task(
            task_id,
            CollectionTaskStatus.PENDING,
            note=self.SHUTDOWN_REQUEUE_NOTE,
        )

    async def _try_reconnect_and_requeue(
        self, task_id: int, channel: Channel, full: bool, force: bool, exc: Exception, generation: int
    ) -> str:
        """Try to recover a ConnectionError by reconnecting and re-queueing.

        Returns one of three outcomes so the caller can react correctly (#1248):
        - ``"requeued"`` — task is PENDING and back in the in-memory queue; the
          caller must NOT overwrite it to FAILED and must keep it in
          ``_known_task_ids`` (the in-memory item owns it).
        - ``"pending"`` — the in-memory queue was full, so the task is PENDING in
          the DB only. The caller must NOT overwrite it to FAILED (that would lose
          the retry: the DB pull loop only re-picks PENDING rows). It must also
          drop the task from ``_known_task_ids`` so the pull loop can re-pick it.
        - ``"failed"`` — reconnect was impossible or already attempted; the caller
          should mark the task FAILED.
        """
        if task_id in self._retried_tasks:
            return "failed"
        pool = getattr(self._collector, "_pool", None)
        if pool is None or not hasattr(pool, "reconnect_phone"):
            return "failed"
        reconnected = False
        for phone in list(pool.clients):
            result = await pool.reconnect_phone(phone)
            reconnected = reconnected or result
        if not reconnected:
            return "failed"
        self._retried_tasks.add(task_id)
        # A cut pass's saved place rides along (#2055): the reconnect retry is a
        # continuation like any deferral's, never a read from the top.
        payload = await self._payload_with_resume(task_id, None)
        await self._channels.update_collection_task(
            task_id, CollectionTaskStatus.PENDING, note="Reconnect retry", payload=payload,
        )
        try:
            self._queue.put_nowait((task_id, channel, force, full, generation))
            self._known_task_ids.add(task_id)
        except asyncio.QueueFull:
            logger.warning(
                "Collection queue full on reconnect requeue; task %d stays PENDING "
                "and will be picked up by the DB pull loop",
                task_id,
            )
            return "pending"
        logger.warning(
            "ConnectionError for channel %d, reconnected and re-queued task %d: %s",
            channel.channel_id, task_id, exc,
        )
        return "requeued"

    async def _ingest_pending_tasks(self) -> int:
        if not self._resume_gate.is_set() or self._is_live_runtime_paused():
            return 0
        availability_getter = getattr(self._collector, "get_collection_availability", None)
        if callable(availability_getter):
            availability = availability_getter()
            if asyncio.iscoroutine(availability):
                availability = await availability
            if getattr(availability, "state", None) == "no_connected_active":
                logger.warning(
                    "[collection-queue] Pending-task ingest throttled: no active connected clients"
                )
                return 0

        pending = await self._channels.get_pending_channel_tasks()
        count = 0
        for task in pending:
            if self._shutdown_requested:
                break
            if task.id is None or task.id in self._known_task_ids:
                continue
            if task.channel_id is None:
                logger.warning("Skipping task %d: channel_id is None", task.id)
                continue
            channel = await self._channels.get_by_channel_id(task.channel_id)
            if channel is None:
                # The cancel is bound to the row the pending-list read answered
                # (#2476): a drain that landed since hands the id to another task,
                # and a bare-id cancel would flip that one — the replacement
                # stays PENDING for the next tick.
                cancelled = await self._channels.cancel_collection_task(
                    task.id, expect_generation=task.generation
                )
                if cancelled:
                    logger.warning(
                        "Cancelled orphaned task %d: channel %d not found",
                        task.id,
                        task.channel_id,
                    )
                else:
                    logger.info(
                        "Task %d skipped: the orphan cancel wrote nothing — the row "
                        "was replaced (drained, id reused) or went terminal between "
                        "the pull's reads",
                        task.id,
                    )
                continue
            # The known-id check above ran before this await; a worker may have
            # finished the task inside the window (terminal status + dropped
            # from ``_known_task_ids``). Re-verify at decision time or a
            # completed run gets collected a second time (CI PR #1885,
            # test_db_pull_does_not_double_ingest: assert 2 == 1).
            task_now = await self._channels.get_collection_task(task.id)
            # The row is queued as this tick read it whole (#2449): one replaced between
            # the two reads — drained, its id handed to another task — is left to the next
            # tick, never queued as the old row's channel with the new row's generation.
            if (
                task_now is None
                or task_now.status != CollectionTaskStatus.PENDING
                or task_now.channel_id != task.channel_id
                or task_now.generation != task.generation
            ):
                continue
            payload = cast(dict[str, Any], task.payload or {})
            force = bool(payload.get("force", False))
            full = bool(payload.get("full", False))
            # No blanket hold for username channels during a resolve backoff
            # (#1877): most of them collect from cached access hashes, and one
            # that needs a live lookup is deferred by the collector's refusal.
            if task.run_after is not None and task.run_after.timestamp() > time.time():
                self._schedule_requeue_after_delay(
                    task_id=task.id,
                    channel=channel,
                    force=force,
                    full=full,
                    generation=task_now.generation,
                    run_after=task.run_after,
                )
            else:
                try:
                    self._queue.put_nowait((task.id, channel, force, full, task_now.generation))
                    self._known_task_ids.add(task.id)
                except asyncio.QueueFull:
                    logger.warning(
                        "Collection queue full during pending-task ingest; task %d stays PENDING "
                        "in DB and will be picked up after the queue drains",
                        task.id,
                    )
                    break
            count += 1
        if count:
            self._ensure_worker()
        return count

    async def requeue_startup_tasks(self) -> int:
        reset_count = await self._channels.reset_orphaned_running_tasks()
        if reset_count:
            logger.info("Reset %d orphaned RUNNING tasks to PENDING", reset_count)

        count = await self._ingest_pending_tasks()
        if count:
            logger.info("Re-enqueued %d pending collection tasks on startup", count)
        return count

    def start_db_pull(self, *, interval: float | None = None) -> None:
        if self._pull_task is not None and not self._pull_task.done():
            return
        self._pull_stop.clear()
        self._pull_task = asyncio.create_task(
            self._db_pull_loop(interval or self.DB_PULL_INTERVAL_SEC),
            name="collection-queue-db-pull",
        )

    async def stop_db_pull(self, timeout: float = 5.0) -> None:
        if self._pull_task is None:
            return
        self._pull_stop.set()
        if self._pull_wake is not None:
            self._pull_wake.set()  # leave the idle wait at once
        try:
            await asyncio.wait_for(self._pull_task, timeout=timeout)
        except asyncio.TimeoutError:
            self._pull_task.cancel()
            try:
                await self._pull_task
            except (asyncio.CancelledError, Exception):
                pass
        self._pull_task = None

    async def _db_pull_loop(self, interval: float) -> None:
        # Woken the moment a task row is inserted (#1868); ``interval`` is now
        # only the safety-net poll.
        self._pull_wake = wake.subscribe(wake.TASKS)
        try:
            while not self._pull_stop.is_set():
                self._pull_wake.clear()
                try:
                    await self._ingest_pending_tasks()
                except Exception:
                    logger.exception("[collection-queue] DB pull failed")
                if self._pull_stop.is_set():
                    break
                await wake.wait(self._pull_wake, interval)
        finally:
            wake.unsubscribe(wake.TASKS, self._pull_wake)
            self._pull_wake = None

    def _drain_memory_queue(self) -> set[int]:
        drained: set[int] = set()
        while True:
            try:
                queued_task_id, *_ = self._queue.get_nowait()
            except asyncio.QueueEmpty:
                break
            self._queue.task_done()
            drained.add(queued_task_id)
        return drained

    async def _cancel_delayed_requeues(self) -> None:
        pending = list(self._delayed_requeues)
        for task in pending:
            task.cancel()
        for task in pending:
            try:
                await task
            except asyncio.CancelledError:
                pass
        self._delayed_requeues.clear()

    async def shutdown(self, *, grace_timeout: float | None = None) -> None:
        self._shutdown_requested = True
        self._shutdown_event.set()
        await self.stop_db_pull()
        await self._cancel_delayed_requeues()

        if self._supervisor and not self._supervisor.done():
            timeout = self.GRACEFUL_SHUTDOWN_TIMEOUT_SEC if grace_timeout is None else grace_timeout
            active_ids = list(self._active_task_ids.keys())
            if active_ids:
                logger.warning(
                    "Останавливаем сервис: ждём завершения %d активной(ых) задачи(ч) сбора "
                    "(до %.0f сек). Новые задачи останутся pending в БД.",
                    len(active_ids),
                    timeout,
                )
            try:
                await asyncio.wait_for(asyncio.shield(self._supervisor), timeout=timeout)
            except asyncio.TimeoutError:
                remaining_ids = list(self._active_task_ids.keys())
                if remaining_ids:
                    logger.warning(
                        "%d активная(ых) задачи(ч) сбора не завершилась за %.0f сек; "
                        "останавливаем сбор и возвращаем в pending.",
                        len(remaining_ids),
                        timeout,
                    )
                await self._collector.cancel()
                for cancel_evt in self._active_task_ids.values():
                    cancel_evt.set()
                self._stop_workers = True
                try:
                    await asyncio.wait_for(
                        asyncio.shield(self._supervisor),
                        timeout=self.FORCE_CANCEL_TIMEOUT_SEC,
                    )
                except asyncio.TimeoutError:
                    for tid in list(self._active_task_ids.keys()):
                        await self._reset_task_to_pending_after_shutdown(tid)
                    self._supervisor.cancel()
                    try:
                        await self._supervisor
                    except asyncio.CancelledError:
                        pass
                    for w in self._workers:
                        if not w.done():
                            w.cancel()
                    await asyncio.gather(*self._workers, return_exceptions=True)
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("Collection queue supervisor failed during shutdown")

        drained = self._drain_memory_queue()
        if drained:
            logger.info(
                "Left %d queued collection task(s) pending in DB for the next worker start",
                len(drained),
            )
        for tid in list(self._active_task_ids.keys()):
            try:
                await self._reset_task_to_pending_after_shutdown(tid)
            except Exception:
                logger.exception("Failed to reset active collection task during shutdown")
        self._active_task_ids.clear()
        self._retried_tasks.clear()
        self._retry_pass.clear()
        self._known_task_ids.clear()
