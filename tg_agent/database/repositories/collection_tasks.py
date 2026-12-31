"""Репозиторий фоновых задач (таблица ``collection_tasks``).

Доступ через `db.repos.tasks`. Одна таблица обслуживает несколько видов работы:
сбор каналов (CHANNEL_COLLECT, тянет `CollectionQueue`), периодические
служебные задачи (STATS_ALL, FILTER_ANALYZE) и «генерические» задачи диспетчера
(PIPELINE_RUN, CONTENT_*, EXPORT…, тянет `UnifiedDispatcher`). Payload хранится
как JSON и десериализуется в типизированную модель по полю ``task_kind``.

Многие методы устойчивы к гонкам и сбоям: атомарный claim через UPDATE…RETURNING,
создание «если нет активной» под BEGIN IMMEDIATE, восстановление
зависших RUNNING-задач на старте, и защита терминального CANCELLED от перезаписи
запоздалым апдейтом воркера (#633).
"""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from typing import TYPE_CHECKING, Any, NamedTuple, Sequence

import aiosqlite

from tg_agent.database.pool import ReadConnection
from tg_agent.models import (
    CollectionTask,
    CollectionTaskStatus,
    CollectionTaskType,
    ContentGenerateTaskPayload,
    ContentPublishTaskPayload,
    ExportTaskPayload,
    FilterAnalyzeTaskPayload,
    PipelineRunTaskPayload,
    SqStatsTaskPayload,
    StatsAllTaskPayload,
    TranslateBatchTaskPayload,
)
from tg_agent.runtime import wake
from tg_agent.utils.datetime import parse_datetime
from tg_agent.utils.json import safe_json_dumps, safe_json_loads_dict
from tg_agent.utils.process_claim import current_holder, dead_holders
from tg_agent.utils.process_identity import process_start_identity

_ALLOWED_PAYLOAD_FILTER_KEYS = frozenset({"sq_id", "pipeline_id"})

#: The task types whose payload names a pipeline in ``$.pipeline_id`` — the rows
#: a pipeline's delete cancels (#2350). DRAFT_NOTIFY names a run instead.
_PIPELINE_TASK_TYPES = (
    CollectionTaskType.PIPELINE_RUN.value,
    CollectionTaskType.CONTENT_GENERATE.value,
    CollectionTaskType.CONTENT_PUBLISH.value,
)

#: The count a task's saved place covers (#2055) — the stored posts at or below
#: its ``resume_from``. Both PENDING-writers of a task with a place reset the
#: count to this: the pass they interrupt is read again from the place, so what
#: it counted is no base (#2017). What the ``ELSE`` branch keeps is each
#: writer's own call.
_PLACE_COVERED_COUNT_SQL = (
    "messages_collected = CASE "
    "WHEN COALESCE(CAST(json_extract(payload, '$.resume_from') AS INTEGER), 0) > 0 THEN ("
    "  SELECT COUNT(*) FROM messages "
    "  WHERE messages.channel_id = collection_tasks.channel_id "
    "  AND messages.message_id <= CAST(json_extract(payload, '$.resume_from') AS INTEGER)"
    ")"
)


class QueueSnapshot(NamedTuple):
    """Срез очереди одного task_type для `scheduler queue-status` (прогресс + ETA)."""

    pending: int
    running: int
    completed_window: int
    failed_window: int
    first_completion_at: str | None

    @property
    def remaining(self) -> int:
        return self.pending + self.running


def _safe_task_type(raw: str) -> CollectionTaskType:
    try:
        return CollectionTaskType(raw)
    except ValueError:
        return CollectionTaskType.CHANNEL_COLLECT


if TYPE_CHECKING:
    from tg_agent.database.facade import Database


class CollectionTasksRepository:
    """CRUD и атомарные переходы статусов фоновых задач (`collection_tasks`)."""

    def __init__(
        self,
        db: ReadConnection,
        *,
        database: "Database | None" = None,
    ):
        self._db = db
        self._database = database

    @staticmethod
    def _deserialize_payload(
        raw: str | None,
    ) -> (
        dict[str, Any] | StatsAllTaskPayload | SqStatsTaskPayload | FilterAnalyzeTaskPayload
        | PipelineRunTaskPayload | ContentGenerateTaskPayload | ContentPublishTaskPayload
        | TranslateBatchTaskPayload | ExportTaskPayload | None
    ):
        if not raw:
            return None
        try:
            parsed = json.loads(raw)
        except json.JSONDecodeError:
            return None
        if not isinstance(parsed, dict):
            return None
        task_kind = parsed.get("task_kind")
        if task_kind == CollectionTaskType.STATS_ALL.value:
            return StatsAllTaskPayload.model_validate(parsed)
        if task_kind == CollectionTaskType.SQ_STATS.value:
            return SqStatsTaskPayload.model_validate(parsed)
        if task_kind == CollectionTaskType.FILTER_ANALYZE.value:
            return FilterAnalyzeTaskPayload.model_validate(parsed)
        if task_kind == CollectionTaskType.PIPELINE_RUN.value:
            return PipelineRunTaskPayload.model_validate(parsed)
        if task_kind == CollectionTaskType.CONTENT_GENERATE.value:
            return ContentGenerateTaskPayload.model_validate(parsed)
        if task_kind == CollectionTaskType.CONTENT_PUBLISH.value:
            return ContentPublishTaskPayload.model_validate(parsed)
        if task_kind == CollectionTaskType.TRANSLATE_BATCH.value:
            return TranslateBatchTaskPayload.model_validate(parsed)
        if task_kind == CollectionTaskType.EXPORT.value:
            return ExportTaskPayload.model_validate(parsed)
        return parsed

    @staticmethod
    def _serialize_payload(
        payload: (
            dict[str, Any]
            | StatsAllTaskPayload
            | SqStatsTaskPayload
            | FilterAnalyzeTaskPayload
            | PipelineRunTaskPayload
            | ContentGenerateTaskPayload
            | ContentPublishTaskPayload
            | TranslateBatchTaskPayload
            | ExportTaskPayload
            | None
        ),
    ) -> str | None:
        if payload is None:
            return None
        if isinstance(
            payload,
            (
                StatsAllTaskPayload,
                SqStatsTaskPayload,
                FilterAnalyzeTaskPayload,
                PipelineRunTaskPayload,
                ContentGenerateTaskPayload,
                ContentPublishTaskPayload,
                TranslateBatchTaskPayload,
                ExportTaskPayload,
            ),
        ):
            return payload.model_dump_json()
        return safe_json_dumps(payload)

    @staticmethod
    def _to_task(row: aiosqlite.Row) -> CollectionTask:
        return CollectionTask(
            id=row["id"],
            channel_id=row["channel_id"],
            channel_title=row["channel_title"],
            channel_username=row["channel_username"],
            task_type=_safe_task_type(row["task_type"]),
            status=CollectionTaskStatus(row["status"]),
            messages_collected=row["messages_collected"],
            error=row["error"],
            note=row["note"],
            run_after=parse_datetime(row["run_after"]),
            payload=CollectionTasksRepository._deserialize_payload(row["payload"]),
            parent_task_id=row["parent_task_id"],
            created_at=parse_datetime(row["created_at"]),
            started_at=parse_datetime(row["started_at"]),
            completed_at=parse_datetime(row["completed_at"]),
            last_progress_at=(
                parse_datetime(row["last_progress_at"])
                if "last_progress_at" in row.keys()
                else None
            ),
            result_payload=(
                safe_json_loads_dict(row["result_payload"])
                if "result_payload" in row.keys()
                else None
            ),
            claimed_by=row["claimed_by"] if "claimed_by" in row.keys() else None,
            claimed_at=(
                parse_datetime(row["claimed_at"]) if "claimed_at" in row.keys() else None
            ),
            generation=(
                int(row["generation"]) if "generation" in row.keys() else 0
            ),
            claim_pid=(
                int(row["claim_pid"]) if "claim_pid" in row.keys() and row["claim_pid"] is not None else None
            ),
            claim_start_identity=(
                row["claim_start_identity"] if "claim_start_identity" in row.keys() else None
            ),
        )

    async def _next_generation(self, *, conn: aiosqlite.Connection | None = None) -> int:
        """The next non-reusable identity for a collection-task insert (#2349 review).

        ``UPDATE … RETURNING`` advances the one-row counter atomically: two
        concurrent inserts answer different numbers, and a delete never hands a
        spent number out again — the counter is monotonic for the life of the
        database, unlike the rowid SQLite reuses. ``conn`` — inside the caller's
        transaction (#2244).
        """
        assert self._database is not None, (
            "CollectionTasksRepository._next_generation requires a Database reference"
        )
        sql = "UPDATE collection_task_generation SET value = value + 1 WHERE id = 1 RETURNING value"
        if conn is not None:
            cur = await conn.execute(sql)
        else:
            cur = await self._database.execute_write(sql)
        row = await cur.fetchone()
        assert row is not None, "the generation counter row is seeded by the schema"
        return int(row["value"])

    @wake.notifies(wake.TASKS)
    async def create_collection_task(
        self,        channel_id: int,
        channel_title: str | None,
        *,
        channel_username: str | None = None,
        run_after: datetime | None = None,
        payload: dict[str, Any] | None = None,
        parent_task_id: int | None = None,
    ) -> int:
        """Поставить задачу сбора канала (CHANNEL_COLLECT); вернуть её id.

        ``run_after`` откладывает запуск (хранится в UTC); если нужна дедупликация
        по уже активной задаче канала — см. :meth:`create_collection_task_if_not_active`.
        """
        assert self._database is not None, (
            "CollectionTasksRepository.create_collection_task requires a Database reference"
        )
        run_after_iso = run_after.astimezone(timezone.utc).isoformat() if run_after else None
        created_at = datetime.now(timezone.utc).isoformat()
        payload_json = self._serialize_payload(payload)
        # ``generation`` is the row's non-reusable identity (#2349 review): a
        # task created on a reused id never shares the generation the queued
        # item carried. MAX over the whole table never falls back, so the
        # counter is monotonic across deletes.
        generation = await self._next_generation()
        cur = await self._database.execute_write(
            "INSERT INTO collection_tasks "
            "(channel_id, channel_title, channel_username, task_type,"
            " run_after, payload, parent_task_id, created_at, generation) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                channel_id,
                channel_title,
                channel_username,
                CollectionTaskType.CHANNEL_COLLECT.value,
                run_after_iso,
                payload_json,
                parent_task_id,
                created_at,
                generation,
            ),
        )
        return cur.lastrowid or 0

    async def create_collection_task_if_not_active(
        self,
        channel_id: int,
        channel_title: str | None,
        *,
        channel_username: str | None = None,
        run_after: datetime | None = None,
        payload: dict[str, Any] | None = None,
        parent_task_id: int | None = None,
    ) -> int | None:
        """Return the new task ID, or None when this channel already has work."""
        task_id, created = await self.get_or_create_collection_task(
            channel_id, channel_title, channel_username=channel_username,
            run_after=run_after, payload=payload, parent_task_id=parent_task_id,
        )
        return task_id if created else None

    async def get_or_create_collection_task(
        self,
        channel_id: int,
        channel_title: str | None,
        *,
        channel_username: str | None = None,
        run_after: datetime | None = None,
        payload: dict[str, Any] | None = None,
        parent_task_id: int | None = None,
    ) -> tuple[int, bool]:
        """Return (task ID, created) from one write transaction, including on a duplicate."""
        assert self._database is not None
        async with self._database.transaction() as conn:
            cur = await conn.execute(
                "SELECT id FROM collection_tasks WHERE channel_id = ? AND task_type = ? "
                "AND status IN (?, ?) ORDER BY id LIMIT 1",
                (channel_id, CollectionTaskType.CHANNEL_COLLECT.value,
                 CollectionTaskStatus.PENDING.value, CollectionTaskStatus.RUNNING.value),
            )
            try:
                existing = await cur.fetchone()
            finally:
                await cur.close()
            if existing is not None:
                return existing[0], False

            generation = await self._next_generation(conn=conn)
            cur = await conn.execute(
                "INSERT INTO collection_tasks "
                "(channel_id, channel_title, channel_username, task_type, "
                "run_after, payload, parent_task_id, created_at, generation) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (channel_id, channel_title, channel_username, CollectionTaskType.CHANNEL_COLLECT.value,
                 run_after.astimezone(timezone.utc).isoformat() if run_after else None,
                 self._serialize_payload(payload), parent_task_id, datetime.now(timezone.utc).isoformat(),
                 generation),
            )
            try:
                task_id = cur.lastrowid
            finally:
                await cur.close()
            assert task_id is not None

        await wake.notify(wake.TASKS)
        return task_id, True

    @wake.notifies(wake.TASKS)
    async def create_stats_task(
        self,
        payload: StatsAllTaskPayload,
        *,
        run_after: datetime | None = None,
        parent_task_id: int | None = None,
    ) -> int:
        """Поставить задачу обновления статистики всех каналов (STATS_ALL); вернуть её id."""
        assert self._database is not None, (
            "CollectionTasksRepository.create_stats_task requires a Database reference"
        )
        run_after_iso = run_after.astimezone(timezone.utc).isoformat() if run_after else None
        created_at = datetime.now(timezone.utc).isoformat()
        generation = await self._next_generation()
        cur = await self._database.execute_write(
            "INSERT INTO collection_tasks "
            "(channel_id, channel_title, channel_username, task_type,"
            " run_after, payload, parent_task_id, created_at, generation) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                None,
                "Обновление статистики",
                None,
                CollectionTaskType.STATS_ALL.value,
                run_after_iso,
                self._serialize_payload(payload),
                parent_task_id,
                created_at,
                generation,
            ),
        )
        return cur.lastrowid or 0

    @wake.notifies(wake.TASKS)
    async def create_filter_analyze_task(self, payload: FilterAnalyzeTaskPayload) -> int | None:
        """Atomically create a filter-analyze task unless one is already active.

        INSERT ... WHERE NOT EXISTS closes the check-then-create race between
        concurrent POSTs (review on #823). Returns the new task id, or ``None``
        when a pending/running task already exists.
        """
        assert self._database is not None, (
            "CollectionTasksRepository.create_filter_analyze_task requires a Database reference"
        )
        created_at = datetime.now(timezone.utc).isoformat()
        generation = await self._next_generation()
        cur = await self._database.execute_write(
            "INSERT INTO collection_tasks "
            "(channel_id, channel_title, channel_username, task_type, payload, created_at, generation) "
            "SELECT ?, ?, ?, ?, ?, ?, ? "
            "WHERE NOT EXISTS ("
            "  SELECT 1 FROM collection_tasks WHERE task_type = ? AND status IN (?, ?)"
            ")",
            (
                None,
                "Обновление фильтров",
                None,
                CollectionTaskType.FILTER_ANALYZE.value,
                self._serialize_payload(payload),
                created_at,
                generation,
                CollectionTaskType.FILTER_ANALYZE.value,
                CollectionTaskStatus.PENDING.value,
                CollectionTaskStatus.RUNNING.value,
            ),
        )
        if cur.rowcount == 1:
            return cur.lastrowid or 0
        return None

    async def get_active_filter_analyze_task(self) -> CollectionTask | None:
        """Самая ранняя активная (pending/running) задача анализа фильтров, либо ``None``."""
        cur = await self._db.execute(
            "SELECT * FROM collection_tasks "
            "WHERE task_type = ? AND status IN (?, ?) "
            "ORDER BY id ASC LIMIT 1",
            (
                CollectionTaskType.FILTER_ANALYZE.value,
                CollectionTaskStatus.PENDING.value,
                CollectionTaskStatus.RUNNING.value,
            ),
        )
        row = await cur.fetchone()
        if row is None:
            return None
        return self._to_task(row)

    async def get_latest_filter_analyze_task(self) -> CollectionTask | None:
        """Самая последняя (по id) задача анализа фильтров в любом статусе, либо ``None``."""
        cur = await self._db.execute(
            "SELECT * FROM collection_tasks WHERE task_type = ? ORDER BY id DESC LIMIT 1",
            (CollectionTaskType.FILTER_ANALYZE.value,),
        )
        row = await cur.fetchone()
        if row is None:
            return None
        return self._to_task(row)

    async def update_collection_task_progress(self, task_id: int, messages_collected: int) -> None:
        """Записать прогресс задачи (число собранных сообщений) и обновить «часы прогресса» (`last_progress_at`)."""
        assert self._database is not None, (
            "CollectionTasksRepository.update_collection_task_progress requires a Database reference"
        )
        now = datetime.now(tz=timezone.utc).isoformat()
        await self._database.execute_write(
            "UPDATE collection_tasks SET messages_collected = ?, last_progress_at = ? WHERE id = ?",
            (messages_collected, now, task_id),
        )

    async def persist_stats_progress(
        self,
        task_id: int,
        *,
        payload: StatsAllTaskPayload,
        messages_collected: int,
    ) -> None:
        """Persist current cursor/counters into the DB row for crash-safe resume."""
        assert self._database is not None, (
            "CollectionTasksRepository.persist_stats_progress requires a Database reference"
        )
        await self._database.execute_write(
            "UPDATE collection_tasks SET messages_collected = ?, payload = ? WHERE id = ?",
            (messages_collected, self._serialize_payload(payload), task_id),
        )

    async def update_collection_task(
        self,
        task_id: int,
        status: CollectionTaskStatus | str,
        messages_collected: int | None = None,
        error: str | None = None,
        note: str | None = None,
        run_after: datetime | None = None,
        result_payload: dict[str, Any] | None = None,
        close_deferral: bool = False,
        payload: dict[str, Any] | None = None,
        only_from: CollectionTaskStatus | None = None,
        generation: int | None = None,
    ) -> int:
        """Update a task's status (and optional fields). Returns affected rowcount,
        so callers can tell a real update apart from a no-op (missing id, or a
        CANCELLED row protected by the guard below).

        ``close_deferral`` also closes what a deferral left open (#2017): the
        stored ``run_after`` is cleared and the note becomes ``note``, or none.
        ``payload`` replaces the task's payload — the queue stores a task's
        archive mark with the status its first pass starts with (#2130).
        ``only_from`` narrows the write to rows in that status (#2349 review):
        a claim of a dequeued item writes RUNNING only over a PENDING row —
        clear-pending deletes rows between the dequeue and this write, and a
        reused rowid must not be flipped RUNNING by a foreign item.
        ``generation`` binds the claim to the row the item was queued for
        (#2349 review): every insert takes MAX(generation)+1, so a task created
        on the reused id answers a different generation and the claim writes
        nothing. A RUNNING write records this process as the claim's holder
        (#2478) — the pair the startup reset judges; non-RUNNING writes leave
        the pair as it is, the next claim overwrites it.
        """
        assert self._database is not None, (
            "CollectionTasksRepository.update_collection_task requires a Database reference"
        )
        status_value = status.value if isinstance(status, CollectionTaskStatus) else status
        now = datetime.now(tz=timezone.utc).isoformat()
        sets = ["status = ?"]
        params: list[Any] = [status_value]
        if status_value == CollectionTaskStatus.RUNNING.value:
            sets.append("started_at = ?")
            params.append(now)
            # Seed the progress clock so a just-started task reads as fresh
            # rather than "stuck since NULL" before its first batch flushes.
            sets.append("last_progress_at = ?")
            params.append(now)
            # The claim names its holder (#2478): the pair the startup reset
            # judges, so a live holder's RUNNING row survives (#2125's rule).
            pid, identity = current_holder(reader=process_start_identity)
            sets.append("claim_pid = ?")
            params.append(pid)
            sets.append("claim_start_identity = ?")
            params.append(identity)
        terminal = (CollectionTaskStatus.COMPLETED.value, CollectionTaskStatus.FAILED.value)
        if status_value in terminal:
            sets.append("completed_at = ?")
            params.append(now)
        if messages_collected is not None:
            sets.append("messages_collected = ?")
            params.append(messages_collected)
        if error is not None:
            sets.append("error = ?")
            params.append(error)
        if note is not None or close_deferral:
            sets.append("note = ?")
            params.append(note)
        if close_deferral:
            sets.append("run_after = NULL")
        if run_after is not None:
            sets.append("run_after = ?")
            params.append(run_after.astimezone(timezone.utc).isoformat())
        if result_payload is not None:
            sets.append("result_payload = ?")
            params.append(safe_json_dumps(result_payload))
        if payload is not None:
            sets.append("payload = ?")
            params.append(self._serialize_payload(payload))
        params.append(task_id)
        # Defense in depth (#633 bug #30): a user-issued CANCELLED is terminal and
        # must not be silently overwritten by a late RUNNING/COMPLETED/FAILED from a
        # worker that lost the in-memory cancel flag in the task-startup race.
        where = "WHERE id = ?"
        if status_value != CollectionTaskStatus.CANCELLED.value:
            where += " AND status != ?"
            params.append(CollectionTaskStatus.CANCELLED.value)
        if only_from is not None:
            where += " AND status = ?"
            params.append(only_from.value)
        if generation is not None:
            where += " AND generation = ?"
            params.append(generation)
        cur = await self._database.execute_write(
            f"UPDATE collection_tasks SET {', '.join(sets)} {where}",
            tuple(params),
        )
        return cur.rowcount or 0

    async def reschedule_collection_task(
        self,
        task_id: int,
        *,
        run_after: datetime,
        note: str | None = None,
        messages_collected: int | None = None,
        payload: dict[str, Any] | TranslateBatchTaskPayload | None = None,
    ) -> None:
        """Вернуть задачу в PENDING с новым ``run_after`` (отложить и сбросить отметки выполнения).

        ``messages_collected`` — сколько задача сохранила; ``None`` оставляет записанное:
        отложение не сбрасывает счётчик задачи, следующий проход прибавляет к нему (#2017).
        ``payload`` заменяет нагрузку задачи, когда продолжение должно идти иначе, чем первый запуск.
        Терминальный CANCELLED не трогается (#633).
        """
        assert self._database is not None, (
            "CollectionTasksRepository.reschedule_collection_task requires a Database reference"
        )
        sets = [
            "status = ?",
            "run_after = ?",
            "started_at = NULL",
            "completed_at = NULL",
            "last_progress_at = NULL",
            "error = NULL",
        ]
        params: list[Any] = [
            CollectionTaskStatus.PENDING.value,
            run_after.astimezone(timezone.utc).isoformat(),
        ]
        if messages_collected is not None:
            sets.append("messages_collected = ?")
            params.append(messages_collected)
        if note is not None:
            sets.append("note = ?")
            params.append(note)
        if payload is not None:
            sets.append("payload = ?")
            params.append(self._serialize_payload(payload))
        params.append(task_id)
        await self._database.execute_write(
            f"UPDATE collection_tasks SET {', '.join(sets)} WHERE id = ? AND status != ?",
            (
                *params,
                CollectionTaskStatus.CANCELLED.value,
            ),
        )

    async def reset_collection_task_to_pending(
        self,
        task_id: int,
        *,
        note: str | None = None,
        expected_claim: CollectionTask | None = None,
    ) -> None:
        """Сбросить задачу в PENDING немедленно, очистив отметки выполнения; CANCELLED не трогается.

        Задача с сохранённым местом (#2055) оставляет счёт, который место
        покрывает: остановленный проход дописал в счёт свои батчи, а повтор
        читает от места снова — тот же двойной счёт, что у погибшего
        воркера (#2017). Задача без места держит свой счёт: её повтор читает
        выше курсора, который остановленный проход подвинул.
        """
        assert self._database is not None, (
            "CollectionTasksRepository.reset_collection_task_to_pending requires a Database reference"
        )
        sets = [
            "status = ?",
            "started_at = NULL",
            "completed_at = NULL",
            "last_progress_at = NULL",
            "error = NULL",
            _PLACE_COVERED_COUNT_SQL + " ELSE messages_collected END",
        ]
        params: list[Any] = [CollectionTaskStatus.PENDING.value]
        if note is not None:
            sets.append("note = ?")
            params.append(note)
        params.append(task_id)
        if expected_claim is None:
            where = "id = ? AND status != ?"
            params.append(CollectionTaskStatus.CANCELLED.value)
        else:
            # One atomic check: a delayed retry must never reset a replacement
            # row, a terminal task, or a later attempt on the same row.
            where = "id = ? AND status = ? AND generation = ? AND claimed_by = ? AND claimed_at IS NULL"
            params.extend((CollectionTaskStatus.RUNNING.value, expected_claim.generation, expected_claim.claimed_by))
            sets.append("claimed_by = NULL")
        await self._database.execute_write(
            f"UPDATE collection_tasks SET {', '.join(sets)} WHERE {where}", tuple(params)
        )

    async def get_collection_task(self, task_id: int) -> CollectionTask | None:
        """Одна задача по id, либо ``None`` если такой нет."""
        cur = await self._db.execute("SELECT * FROM collection_tasks WHERE id = ?", (task_id,))
        row = await cur.fetchone()
        if row is None:
            return None
        return self._to_task(row)

    async def fetch_task_status_pairs(self, task_ids: Sequence[int]) -> list[tuple[int, str]]:
        """Пары (id, статус) для перечисленных id — опрос кросс-процессной отмены.

        Без материализации строки (payload/result_payload JSON и даты не нужны)
        и без каста статуса в enum: неизвестное значение проходит как есть,
        а удалённая строка просто отсутствует в результате.
        """
        if not task_ids:
            return []
        placeholders = ",".join("?" for _ in task_ids)
        cur = await self._db.execute(
            f"SELECT id, status FROM collection_tasks WHERE id IN ({placeholders})",
            list(task_ids),
        )
        return [(row["id"], row["status"] or "") for row in await cur.fetchall()]

    async def get_collection_tasks(self, limit: int = 20) -> list[CollectionTask]:
        """Последние ``limit`` задач любого типа, новые первыми.

        Без постраничности — для неё см. :meth:`get_collection_tasks_paginated`.
        """
        cur = await self._db.execute(
            "SELECT * FROM collection_tasks ORDER BY id DESC LIMIT ?", (limit,)
        )
        rows = await cur.fetchall()
        return [self._to_task(r) for r in rows]

    async def fetch_channel_task_status_pairs(self, channel_id: int) -> list[tuple[int, str]]:
        """``(id, status)`` задач сбора одного канала, новые первыми — все его
        строки, а не окно последних задач проекта (#2171)."""
        cur = await self._db.execute(
            "SELECT id, status FROM collection_tasks WHERE task_type = ? AND channel_id = ? ORDER BY id DESC",
            (CollectionTaskType.CHANNEL_COLLECT.value, channel_id),
        )
        return [(int(row["id"]), str(row["status"])) for row in await cur.fetchall()]

    async def get_collection_tasks_for_jobs_page(
        self,
        *,
        limit: int,
        cursor: tuple[str | None, int] | None = None,
    ) -> tuple[list[CollectionTask], tuple[str | None, int] | None]:
        """Read one created-at ordered jobs page using an indexed keyset cursor."""
        rows = []
        if cursor is None or cursor[0] is not None:
            where = "WHERE created_at IS NOT NULL"
            params: tuple[Any, ...] = ()
            if cursor is not None:
                where += " AND (created_at, id) < (?, ?)"
                params = cursor
            cur = await self._db.execute(
                f"SELECT * FROM collection_tasks {where} ORDER BY created_at DESC, id DESC LIMIT ?",
                (*params, limit),
            )
            rows.extend(await cur.fetchall())
        if len(rows) < limit:
            null_params: tuple[int, ...] = ()
            null_where = "WHERE created_at IS NULL"
            if cursor is not None and cursor[0] is None:
                null_where += " AND id < ?"
                null_params = (cursor[1],)
            cur = await self._db.execute(
                f"SELECT * FROM collection_tasks {null_where} ORDER BY id DESC LIMIT ?",
                (*null_params, limit - len(rows)),
            )
            rows.extend(await cur.fetchall())
        next_cursor = (rows[-1]["created_at"], rows[-1]["id"]) if len(rows) == limit else None
        return [self._to_task(row) for row in rows], next_cursor

    @staticmethod
    def _status_where(status_filter: str | None) -> tuple[str, tuple[Any, ...]]:
        """Build WHERE clause for status filter. Returns (clause, params)."""
        if status_filter == "active":
            return " WHERE status IN (?, ?)", (
                CollectionTaskStatus.PENDING.value,
                CollectionTaskStatus.RUNNING.value,
            )
        if status_filter == "completed":
            return " WHERE status IN (?, ?, ?)", (
                CollectionTaskStatus.COMPLETED.value,
                CollectionTaskStatus.FAILED.value,
                CollectionTaskStatus.CANCELLED.value,
            )
        return "", ()

    async def count_collection_tasks(self, status_filter: str | None = None) -> int:
        """Count tasks matching the given status filter."""
        where, params = self._status_where(status_filter)
        cur = await self._db.execute(f"SELECT COUNT(*) as cnt FROM collection_tasks{where}", params)
        row = await cur.fetchone()
        return row["cnt"] if row else 0

    async def queue_snapshot(
        self,
        task_type: str = CollectionTaskType.CHANNEL_COLLECT.value,
        *,
        window_min: int = 5,
    ) -> QueueSnapshot:
        """Срез очереди `task_type`: активные задачи + завершения за последнее окно.

        Read-only (без `_write_lock`): читается CLI `scheduler queue-status` —
        rate по завершениям за окно, ETA = remaining / rate.
        """
        window_start = (datetime.now(timezone.utc) - timedelta(minutes=window_min)).isoformat()
        cur = await self._db.execute(
            "SELECT"
            " SUM(CASE WHEN status = ? THEN 1 ELSE 0 END) AS pending,"
            " SUM(CASE WHEN status = ? THEN 1 ELSE 0 END) AS running,"
            " SUM(CASE WHEN status = ? AND completed_at >= ? THEN 1 ELSE 0 END) AS completed_win,"
            " SUM(CASE WHEN status = ? AND completed_at >= ? THEN 1 ELSE 0 END) AS failed_win,"
            " MIN(CASE WHEN status IN (?, ?) AND completed_at >= ?"
            "     THEN completed_at END) AS first_completion"
            " FROM collection_tasks WHERE task_type = ?",
            (
                CollectionTaskStatus.PENDING.value,
                CollectionTaskStatus.RUNNING.value,
                CollectionTaskStatus.COMPLETED.value,
                window_start,
                CollectionTaskStatus.FAILED.value,
                window_start,
                CollectionTaskStatus.COMPLETED.value,
                CollectionTaskStatus.FAILED.value,
                window_start,
                task_type,
            ),
        )
        row = await cur.fetchone()
        return QueueSnapshot(
            pending=row["pending"] or 0,
            running=row["running"] or 0,
            completed_window=row["completed_win"] or 0,
            failed_window=row["failed_win"] or 0,
            first_completion_at=row["first_completion"],
        )

    async def get_collection_tasks_paginated(
        self, limit: int = 20, offset: int = 0, status_filter: str | None = None
    ) -> tuple[list[CollectionTask], int]:
        """Get tasks with pagination and optional status filter.

        Returns: (tasks, total_count)
        """
        where, base_params = self._status_where(status_filter)

        # Get total count
        cur = await self._db.execute(
            f"SELECT COUNT(*) as cnt FROM collection_tasks{where}", base_params
        )
        count_row = await cur.fetchone()
        total = count_row["cnt"] if count_row else 0

        # Get paginated results.
        # #1304: for status=active, sort running first, then pending, ascending by id
        # (execution order) — so what's happening now sits at the top of page 1 instead
        # of on the last page of a large batch. status=completed keeps id DESC (newest first).
        order_params: tuple[Any, ...] = ()
        if status_filter == "active":
            order_by = " ORDER BY CASE status WHEN ? THEN 0 ELSE 1 END, id ASC"
            order_params = (CollectionTaskStatus.RUNNING.value,)
        else:
            order_by = " ORDER BY id DESC"
        query = f"SELECT * FROM collection_tasks{where}{order_by} LIMIT ? OFFSET ?"
        cur = await self._db.execute(query, (*base_params, *order_params, limit, offset))
        rows = await cur.fetchall()

        return [self._to_task(r) for r in rows], total

    async def get_active_collection_tasks_for_channel(
        self,
        channel_id: int,
    ) -> list[CollectionTask]:
        """Активные (pending/running) задачи сбора для конкретного канала, по возрастанию id."""
        cur = await self._db.execute(
            "SELECT * FROM collection_tasks "
            "WHERE task_type = ? AND channel_id = ? AND status IN (?, ?) "
            "ORDER BY id ASC",
            (
                CollectionTaskType.CHANNEL_COLLECT.value,
                channel_id,
                CollectionTaskStatus.PENDING.value,
                CollectionTaskStatus.RUNNING.value,
            ),
        )
        rows = await cur.fetchall()
        return [self._to_task(r) for r in rows]

    async def get_channel_ids_with_active_tasks(self) -> set[int]:
        """Множество ``channel_id``, по которым есть активная задача сбора (для дедупликации постановки)."""
        cur = await self._db.execute(
            "SELECT DISTINCT channel_id FROM collection_tasks "
            "WHERE task_type = ? AND status IN (?, ?) AND channel_id IS NOT NULL",
            (
                CollectionTaskType.CHANNEL_COLLECT.value,
                CollectionTaskStatus.PENDING.value,
                CollectionTaskStatus.RUNNING.value,
            ),
        )
        rows = await cur.fetchall()
        return {int(row["channel_id"]) for row in rows}

    async def get_active_stats_task(self) -> CollectionTask | None:
        """Самая ранняя активная (pending/running) задача обновления статистики, либо ``None``."""
        cur = await self._db.execute(
            "SELECT * FROM collection_tasks "
            "WHERE task_type = ? AND status IN (?, ?) "
            "ORDER BY id ASC LIMIT 1",
            (
                CollectionTaskType.STATS_ALL.value,
                CollectionTaskStatus.PENDING.value,
                CollectionTaskStatus.RUNNING.value,
            ),
        )
        row = await cur.fetchone()
        if row is None:
            return None
        return self._to_task(row)

    async def reschedule_stats_task(
        self,
        task_id: int,
        *,
        payload: StatsAllTaskPayload,
        run_after: datetime,
        messages_collected: int,
    ) -> None:
        """Return an in-progress stats task to PENDING with updated payload/run_after."""
        assert self._database is not None, (
            "CollectionTasksRepository.reschedule_stats_task requires a Database reference"
        )
        await self._database.execute_write(
            "UPDATE collection_tasks "
            "SET status = ?, payload = ?, run_after = ?, messages_collected = ?, "
            "    started_at = NULL, completed_at = NULL, error = NULL "
            "WHERE id = ? AND status IN (?, ?)",
            (
                CollectionTaskStatus.PENDING.value,
                self._serialize_payload(payload),
                run_after.astimezone(timezone.utc).isoformat(),
                messages_collected,
                task_id,
                CollectionTaskStatus.PENDING.value,
                CollectionTaskStatus.RUNNING.value,
            ),
        )

    async def get_pending_channel_tasks(self) -> list[CollectionTask]:
        """Ожидающие (pending) задачи сбора в порядке готовности к запуску (по ``run_after``, затем id)."""
        cur = await self._db.execute(
            "SELECT * FROM collection_tasks "
            "WHERE task_type = ? AND status = ? "
            "ORDER BY COALESCE(run_after, ''), id ASC",
            (
                CollectionTaskType.CHANNEL_COLLECT.value,
                CollectionTaskStatus.PENDING.value,
            ),
        )
        rows = await cur.fetchall()
        return [self._to_task(r) for r in rows]

    async def count_active_channel_tasks(self) -> int:
        """Сколько задач сбора каналов ещё не завершено (PENDING + RUNNING).

        Прогресс-строка воркера («сколько ещё собирать»); отложенные по
        ``run_after`` задачи тоже считаются — они ещё впереди.
        """
        cur = await self._db.execute(
            "SELECT COUNT(*) FROM collection_tasks "
            "WHERE task_type = ? AND status IN (?, ?)",
            (
                CollectionTaskType.CHANNEL_COLLECT.value,
                CollectionTaskStatus.PENDING.value,
                CollectionTaskStatus.RUNNING.value,
            ),
        )
        row = await cur.fetchone()
        return int(row[0]) if row is not None else 0

    async def delete_pending_channel_tasks(
        self, task_type: str = CollectionTaskType.CHANNEL_COLLECT.value
    ) -> list[int]:
        """Удалить все ожидающие задачи `task_type` (очистить очередь); вернуть их id по возрастанию.

        SELECT и DELETE — одна операция (`DELETE … RETURNING id`): двумя
        отдельными запросами между ними успевала встать строка, которую DELETE
        удалял мимо списка id — её старый элемент очереди работал бы потом по
        переиспользованному rowid, потому что пре-диспетчерная валидация ищет
        строку по id (#2349). Вызвавший передаёт эти id команде
        `collection.clear_pending`, и воркер забывает из памяти ровно их — что
        бы ни ожидало к моменту, когда он дошёл до команды.
        """
        assert self._database is not None, (
            "CollectionTasksRepository.delete_pending_channel_tasks requires a Database reference"
        )
        cur = await self._database.execute_write(
            "DELETE FROM collection_tasks "
            "WHERE task_type = ? AND status = ? "
            "RETURNING id",
            (
                task_type,
                CollectionTaskStatus.PENDING.value,
            ),
        )
        return sorted(int(row["id"]) for row in await cur.fetchall())

    async def count_active_by_type(self) -> dict[str, tuple[int, int]]:
        """Активные (pending, running) задачи по каждому `task_type` (#2349).

        `scheduler queue-status` описывает очередь `channel_collect`; задачи
        остальных видов (stats_all, seed_due, photo_due…) он перечисляет этой
        строкой — `clear-pending` их не трогает. Тип без активной строки в ответ
        не входит; порядок — по имени типа.
        """
        cur = await self._db.execute(
            "SELECT task_type,"
            " SUM(CASE WHEN status = ? THEN 1 ELSE 0 END) AS pending,"
            " SUM(CASE WHEN status = ? THEN 1 ELSE 0 END) AS running"
            " FROM collection_tasks WHERE status IN (?, ?)"
            " GROUP BY task_type ORDER BY task_type",
            (
                CollectionTaskStatus.PENDING.value,
                CollectionTaskStatus.RUNNING.value,
                CollectionTaskStatus.PENDING.value,
                CollectionTaskStatus.RUNNING.value,
            ),
        )
        return {
            row["task_type"]: (row["pending"] or 0, row["running"] or 0)
            for row in await cur.fetchall()
        }

    async def fail_running_collection_tasks_on_startup(self) -> int:
        """На старте пометить «провисшие» RUNNING-задачи сбора как failed; вернуть число помеченных.

        Вариант, требующий ручного перезапуска; см. :meth:`reset_orphaned_running_tasks`,
        который вместо этого возвращает их в PENDING для авто-восстановления.
        """
        assert self._database is not None, (
            "CollectionTasksRepository.fail_running_collection_tasks_on_startup requires a Database reference"
        )
        now = datetime.now(tz=timezone.utc).isoformat()
        cur = await self._database.execute_write(
            "UPDATE collection_tasks "
            "SET status = 'failed', completed_at = ? "
            "WHERE task_type = ? AND status = ?",
            (
                now,
                CollectionTaskType.CHANNEL_COLLECT.value,
                CollectionTaskStatus.RUNNING.value,
            ),
        )
        return cur.rowcount or 0

    async def reset_orphaned_running_tasks(self) -> int:
        """Free the RUNNING channel-collect claims whose holder is gone.

        Called on startup to recover from ungraceful shutdowns. The claim is
        the holder pair (#2478): a row whose holder no process running now
        vouches for is freed, and so is a row that names no holder — a legacy
        row from before the pair was written. A live holder's RUNNING row —
        a one-shot ``channel collect`` running in a CLI process next to the
        worker's start — keeps its claim, and the queue collects nothing for
        it (#2125's rule for photo items). ``fail_running_collection_tasks_on_startup``
        is the operator's manual variant and stays unconditional by decision.

        A freed row records the pass's third outcome — unknown: the pass that
        held the row ended with no verdict, and neither completed nor failed
        is claimed for it. The count starts over (#2017): a worker that died
        inside a pass left the messages it flushed stored, but the channel's
        cursor moves only when a pass ends, so the next pass reads them again
        — what the dead pass counted is no base for it. A task with a saved
        place (#2055) keeps the count that place covers: its next pass reads
        on from there and counts only what sits above it, so the posts below
        the place — what the task's ended passes saved — stay the base.
        """
        assert self._database is not None, (
            "CollectionTasksRepository.reset_orphaned_running_tasks requires a Database reference"
        )
        cur = await self._database.execute(
            "SELECT DISTINCT claim_pid, claim_start_identity FROM collection_tasks "
            "WHERE task_type = ? AND status = ?",
            (
                CollectionTaskType.CHANNEL_COLLECT.value,
                CollectionTaskStatus.RUNNING.value,
            ),
        )
        gone = dead_holders([(row[0], row[1]) for row in await cur.fetchall()])
        if not gone:
            return 0
        note = (
            "Recovered on startup at "
            f"{datetime.now(tz=timezone.utc).isoformat()}: pass ended unknown (holder gone)"
        )
        freed = 0
        for pid, identity in gone:
            cur = await self._database.execute_write(
                "UPDATE collection_tasks "
                "SET status = ?, started_at = NULL, completed_at = NULL, error = NULL, note = ?, "
                + _PLACE_COVERED_COUNT_SQL
                + " ELSE 0 END "
                "WHERE task_type = ? AND status = ? AND claim_pid IS ? AND claim_start_identity IS ?",
                (
                    CollectionTaskStatus.PENDING.value,
                    note,
                    CollectionTaskType.CHANNEL_COLLECT.value,
                    CollectionTaskStatus.RUNNING.value,
                    pid,
                    identity,
                ),
            )
            freed += cur.rowcount or 0
        return freed

    @wake.notifies(wake.TASKS)
    async def create_generic_task(
        self,
        task_type: CollectionTaskType | str,
        *,
        title: str = "",
        payload: (
            dict[str, Any]
            | StatsAllTaskPayload
            | SqStatsTaskPayload
            | PipelineRunTaskPayload
            | ContentGenerateTaskPayload
            | ContentPublishTaskPayload
            | TranslateBatchTaskPayload
            | ExportTaskPayload
            | None
        ) = None,
        run_after: datetime | None = None,
        parent_task_id: int | None = None,
        idempotency_key: str | None = None,
        conn: aiosqlite.Connection | None = None,
    ) -> int:
        """Enqueue a generic task, or return the existing id for a supplied key.

        Keys are unique across task types and retained for the row's lifetime.
        The first request wins; replays never change the existing task.
        Omitting the key preserves the unconditional-create behavior.

        ``conn`` — write inside the caller's open ``Database.transaction()``
        block on its already-locked connection; the caller's COMMIT makes the
        insert durable (``seeding schedule`` arms SEED_DUE in the same
        transaction as the replica-state transition, #2244). ``execute_write``
        there would deadlock the non-reentrant write lock. The wake still
        fires before the commit — the consumers' poll is the safety net.
        """
        assert self._database is not None, (
            "CollectionTasksRepository.create_generic_task requires a Database reference"
        )
        tt = task_type
        task_type_value = tt.value if isinstance(tt, CollectionTaskType) else tt
        run_after_iso = run_after.astimezone(timezone.utc).isoformat() if run_after else None
        created_at = datetime.now(timezone.utc).isoformat()
        # The counter is advanced on the caller's connection: a caller inside an
        # open transaction (#2244) would deadlock the write lock otherwise.
        generation = await self._next_generation(conn=conn)
        sql = (
            "INSERT INTO collection_tasks "
            "(channel_id, channel_title, channel_username, task_type,"
            " run_after, payload, parent_task_id, created_at, idempotency_key, generation) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?) "
            "ON CONFLICT(idempotency_key) DO NOTHING"
        )
        params = (
            None,
            title or task_type_value,
            None,
            task_type_value,
            run_after_iso,
            self._serialize_payload(payload),
            parent_task_id,
            created_at,
            idempotency_key,
            generation,
        )
        if conn is not None:
            cur = await conn.execute(sql, params)
        else:
            cur = await self._database.execute_write(sql, params)
        if cur.rowcount == 0:
            cur = await self._db.execute(
                "SELECT id FROM collection_tasks WHERE idempotency_key = ?", (idempotency_key,)
            )
            row = await cur.fetchone()
            assert row is not None
            return row["id"]
        return cur.lastrowid or 0

    @wake.notifies(wake.TASKS)
    async def create_generic_task_if_inactive(
        self,
        task_type: CollectionTaskType | str,
        *,
        title: str = "",
        payload: (
            dict[str, Any]
            | StatsAllTaskPayload
            | SqStatsTaskPayload
            | PipelineRunTaskPayload
            | ContentGenerateTaskPayload
            | ContentPublishTaskPayload
            | TranslateBatchTaskPayload
            | ExportTaskPayload
            | None
        ) = None,
        payload_filter_key: str | None = None,
        payload_filter_value: str | int | None = None,
        run_after: datetime | None = None,
        covered_by: datetime | None = None,
        pending_only: bool = False,
        conn: aiosqlite.Connection | None = None,
    ) -> int | None:
        """Atomically enqueue a task unless an active (pending/running) one exists.

        The dedup check and the insert are a single INSERT…SELECT statement, so
        two concurrent enqueuers (web container + worker, separate connections)
        cannot both pass the check and create duplicate active tasks
        (issue #1539) — SQLite serializes the single write across processes.
        Same payload-filter whitelist as has_active_task. Returns the new task
        id, or None when an active task already exists.

        ``covered_by`` narrows the dedup to active tasks that fire at or before
        that moment (``run_after IS NULL`` counts as firing now): such a task
        covers the need — it claims the due work, and the run's own tail
        re-arms what ripens later. An active task firing strictly LATER covers
        nothing and does not suppress the insert (#2244): the startup reconcile
        of the seeding chain arms the earliest persisted schedule even when a
        later SEED_DUE task is already pending.

        ``pending_only`` counts pending rows alone as active: a ``running`` row
        at a worker's start is the dead worker's — the dispatcher fails it right
        after — and it covers nothing (#2357).
        """
        assert self._database is not None, (
            "CollectionTasksRepository.create_generic_task_if_inactive requires a Database reference"
        )
        tt = task_type
        task_type_value = tt.value if isinstance(tt, CollectionTaskType) else tt
        run_after_iso = run_after.astimezone(timezone.utc).isoformat() if run_after else None
        active_statuses = (
            [CollectionTaskStatus.PENDING.value]
            if pending_only
            else [CollectionTaskStatus.PENDING.value, CollectionTaskStatus.RUNNING.value]
        )
        # The counter is advanced on the caller's connection, so a caller inside
        # an open transaction (#2244) never deadlocks the write lock.
        generation = await self._next_generation(conn=conn)
        sql = (
            "INSERT INTO collection_tasks "
            "(channel_id, channel_title, channel_username, task_type,"
            " run_after, payload, parent_task_id, created_at, generation) "
            "SELECT NULL, NULL, NULL, ?, ?, ?, NULL, ?, ? "
            "WHERE NOT EXISTS ("
            "    SELECT 1 FROM collection_tasks "
            f"    WHERE task_type = ? AND status IN ({', '.join('?' for _ in active_statuses)})"
        )
        params: list[Any] = [
            task_type_value,
            run_after_iso,
            self._serialize_payload(payload),
            datetime.now(timezone.utc).isoformat(),
            generation,
            task_type_value,
            *active_statuses,
        ]
        if covered_by is not None:
            sql += " AND (run_after IS NULL OR run_after <= ?)"
            params.append(covered_by.astimezone(timezone.utc).isoformat())
        if payload_filter_key is not None and payload_filter_value is not None:
            if payload_filter_key not in _ALLOWED_PAYLOAD_FILTER_KEYS:
                raise ValueError(f"Invalid payload filter key: {payload_filter_key!r}")
            sql += f" AND json_extract(payload, '$.{payload_filter_key}') = ?"
            params.append(payload_filter_value)
        sql += ")"
        if conn is not None:
            cur = await conn.execute(sql, tuple(params))
        else:
            cur = await self._database.execute_write(sql, tuple(params))
        if cur.rowcount == 0:
            return None
        return cur.lastrowid or 0

    async def claim_next_due_generic_task(
        self,
        now: datetime,
        handled_types: list[str],
        *,
        claimed_by: str | None = None,
        lease_seconds: int | None = None,
    ) -> CollectionTask | None:
        """Атомарно захватить следующую готовую задачу из ``handled_types``, переведя её в RUNNING.

        Один UPDATE…RETURNING исключает гонку двух воркеров за одну задачу. Берётся
        самая старая из готовых задач — PENDING с наступившим (или отсутствующим)
        ``run_after``; возвращает ``None``, если готовых нет или список типов пуст.

        Порядок — по поступлению: среди готовых строк первой идёт самая старая,
        с отложенным повтором или без него. Сортировка по ``run_after`` ставила
        строки без него впереди любой наступившей даты, и поток новых задач
        отодвигал готовый повтор без границы (#2104) — то же правило, что у
        ``TelegramCommandsRepository.claim_next_command`` (#2082).

        С ``claimed_by`` + ``lease_seconds`` (interop API, #1468) захват ещё и
        записывает владельца и его lease, а RUNNING-задача, чей lease истёк
        (``claimed_at <= now - lease_seconds``), снова захватываема — это
        восстановление «осиротевшего» claim, чей держатель умер, не получив ответ.
        Лежащие без владельца RUNNING-строки (``claimed_at IS NULL`` — internal
        claims) так не перехватываются. Без lease-аргументов поведение прежнее:
        только PENDING (контракт диспетчера не менялся).
        """
        if not handled_types:
            return None
        assert self._database is not None, (
            "CollectionTasksRepository.claim requires a Database reference"
        )
        now_iso = now.astimezone(timezone.utc).isoformat()
        placeholders = ", ".join("?" for _ in handled_types)
        # Ready rows go oldest first (#2104): a sort led by ``run_after`` put the
        # rows without one ahead of any due date, and a stream of new tasks kept
        # a due retry waiting without bound.
        oldest_ready_first = "ORDER BY id ASC LIMIT 1"
        if claimed_by is not None:
            assert lease_seconds is not None, "claimed_by requires lease_seconds"
            lease_cutoff = (
                now - timedelta(seconds=lease_seconds)
            ).astimezone(timezone.utc).isoformat()
            cur = await self._database.execute_write(
                f"UPDATE collection_tasks "
                f"SET status = 'running', started_at = ?, last_progress_at = ?, "
                f"completed_at = NULL, claimed_by = ?, claimed_at = ? "
                f"WHERE id = ("
                f"    SELECT id FROM collection_tasks "
                f"    WHERE task_type IN ({placeholders}) "
                f"    AND ("
                f"        (status = ? AND (run_after IS NULL OR run_after <= ?)) "
                f"        OR (status = ? AND claimed_at IS NOT NULL AND claimed_at <= ?)"
                f"    ) "
                f"    {oldest_ready_first}"
                f") RETURNING *",
                (
                    now_iso,
                    now_iso,
                    claimed_by,
                    now_iso,
                    *handled_types,
                    CollectionTaskStatus.PENDING.value,
                    now_iso,
                    CollectionTaskStatus.RUNNING.value,
                    lease_cutoff,
                ),
            )
        else:
            # Stats retries need a distinct owner even if two attempts share
            # a timestamp. NULL claimed_at keeps these internal claims lease-free.
            cur = await self._database.execute_write(
                f"UPDATE collection_tasks "
                f"SET status = 'running', started_at = ?, last_progress_at = ?, completed_at = NULL, "
                "claimed_by = CASE WHEN task_type IN ('stats_all', 'sq_stats') "
                "THEN lower(hex(randomblob(16))) ELSE claimed_by END, "
                "claimed_at = CASE WHEN task_type IN ('stats_all', 'sq_stats') THEN NULL ELSE claimed_at END "
                f"WHERE id = ("
                f"    SELECT id FROM collection_tasks "
                f"    WHERE task_type IN ({placeholders}) "
                f"    AND status = ? "
                f"    AND (run_after IS NULL OR run_after <= ?) "
                f"    {oldest_ready_first}"
                f") RETURNING *",
                (now_iso, now_iso, *handled_types, CollectionTaskStatus.PENDING.value, now_iso),
            )
        row = await cur.fetchone()
        if row is None:
            return None
        return self._to_task(row)

    async def requeue_running_generic_tasks_on_startup(
        self, now: datetime, handled_types: list[str]
    ) -> int:
        """На старте вернуть зависшие RUNNING генерические задачи в PENDING (авто-восстановление); вернуть число."""
        assert self._database is not None, (
            "CollectionTasksRepository.requeue_running_generic_tasks_on_startup requires a Database reference"
        )
        if not handled_types:
            return 0
        now_iso = now.astimezone(timezone.utc).isoformat()
        placeholders = ", ".join("?" for _ in handled_types)
        cur = await self._database.execute_write(
            f"UPDATE collection_tasks "
            "SET status = 'pending', started_at = NULL, run_after = COALESCE(run_after, ?) "
            f"WHERE task_type IN ({placeholders}) AND status = ?",
            (now_iso, *handled_types, CollectionTaskStatus.RUNNING.value),
        )
        return cur.rowcount or 0

    async def fail_running_generic_tasks_on_startup(
        self,
        now: datetime,
        handled_types: list[str],
        *,
        error: str,
        note: str | None = None,
    ) -> int:
        """На старте пометить зависшие RUNNING генерические задачи как failed с заданным ``error``; вернуть число."""
        assert self._database is not None, (
            "CollectionTasksRepository.fail_running_generic_tasks_on_startup requires a Database reference"
        )
        if not handled_types:
            return 0
        now_iso = now.astimezone(timezone.utc).isoformat()
        placeholders = ", ".join("?" for _ in handled_types)
        sets = ["status = ?", "completed_at = ?", "error = ?"]
        params: list[Any] = [
            CollectionTaskStatus.FAILED.value,
            now_iso,
            error,
        ]
        if note is not None:
            sets.append("note = ?")
            params.append(note)
        cur = await self._database.execute_write(
            f"UPDATE collection_tasks "
            f"SET {', '.join(sets)} "
            f"WHERE task_type IN ({placeholders}) AND status = ?",
            (*params, *handled_types, CollectionTaskStatus.RUNNING.value),
        )
        return cur.rowcount or 0

    async def has_active_task(
        self,
        task_type: CollectionTaskType | str,
        *,
        payload_filter_key: str | None = None,
        payload_filter_value: str | int | None = None,
    ) -> bool:
        """Есть ли активная (pending/running) задача данного типа.

        Необязательный фильтр по полю payload (``sq_id``/``pipeline_id`` —
        только из белого списка, иначе ``ValueError``) сужает проверку до
        конкретной сущности, например «уже идёт генерация этого пайплайна».
        """
        tt = task_type
        task_type_value = tt.value if isinstance(tt, CollectionTaskType) else tt
        sql = (
            "SELECT COUNT(*) as cnt FROM collection_tasks "
            "WHERE task_type = ? AND status IN (?, ?)"
        )
        params: list[Any] = [
            task_type_value,
            CollectionTaskStatus.PENDING.value,
            CollectionTaskStatus.RUNNING.value,
        ]
        if payload_filter_key is not None and payload_filter_value is not None:
            if payload_filter_key not in _ALLOWED_PAYLOAD_FILTER_KEYS:
                raise ValueError(f"Invalid payload filter key: {payload_filter_key!r}")
            sql += f" AND json_extract(payload, '$.{payload_filter_key}') = ?"
            params.append(payload_filter_value)
        cur = await self._db.execute(sql, tuple(params))
        row = await cur.fetchone()
        return (row["cnt"] if row else 0) > 0

    async def covering_task(
        self,
        task_type: CollectionTaskType | str,
        *,
        covered_by: datetime,
    ) -> CollectionTask | None:
        """Активная (pending/running) задача типа, стреляющая не позже ``covered_by``; первая из них.

        Такая задача обслужит потребность этого момента (``run_after IS NULL``
        стреляет сейчас): due-работу заберёт, дозревший хвост перевзведёт своим
        хвостом — правило покрытия ``create_generic_task_if_inactive`` (#2244).
        Активная задача более позднего срока ничего не покрывает. Из нескольких
        первой идёт стреляющая раньше; строка без срока (стреляет сейчас) —
        раньше любой датированной: NULL в SQLite меньше любого значения.
        """
        tt = task_type
        task_type_value = tt.value if isinstance(tt, CollectionTaskType) else tt
        cur = await self._db.execute(
            "SELECT * FROM collection_tasks "
            "WHERE task_type = ? AND status IN (?, ?) AND (run_after IS NULL OR run_after <= ?) "
            "ORDER BY run_after ASC, id ASC LIMIT 1",
            (
                task_type_value,
                CollectionTaskStatus.PENDING.value,
                CollectionTaskStatus.RUNNING.value,
                covered_by.astimezone(timezone.utc).isoformat(),
            ),
        )
        row = await cur.fetchone()
        if row is None:
            return None
        return self._to_task(row)

    async def cancel_collection_task(
        self,
        task_id: int,
        note: str | None = None,
        *,
        conn: aiosqlite.Connection | None = None,
        expect_generation: int | None = None,
    ) -> bool:
        """Отменить активную (pending/running) задачу; вернуть ``True``, если что-то отменили.

        Терминальные задачи не трогаются (WHERE по статусу), поэтому ``False``
        означает «нечего было отменять». ``expect_generation`` связывает отмену
        со строкой, о которой вызвавший решил по своему чтению (#2476): каждый
        insert берёт ``MAX(generation)+1`` и удаление номер не выдаёт снова,
        поэтому строка, вставшая на переиспользованный rowid между чтением и
        записью, отвечает другому generation — отмена проходит мимо неё, а не
        переворачивает чужую задачу. Зеркало guard'а клейма
        (``generation=`` в :meth:`update_collection_task`, #2349). ``conn`` —
        запись внутри открытой транзакции вызывающего (``scheduler task-cancel``
        отменяет SEED_DUE и возвращает её реплики в approved одним блоком,
        #2357); без него — автокоммитный ``execute_write``.
        """
        assert self._database is not None, (
            "CollectionTasksRepository.cancel_collection_task requires a Database reference"
        )
        now = datetime.now(tz=timezone.utc).isoformat()
        sets = ["status = 'cancelled'", "completed_at = ?"]
        params: list[Any] = [now]
        if note is not None:
            sets.append("note = ?")
            params.append(note)
        params.append(task_id)
        params.extend([CollectionTaskStatus.PENDING.value, CollectionTaskStatus.RUNNING.value])
        sql = f"UPDATE collection_tasks SET {', '.join(sets)} WHERE id = ? AND status IN (?, ?)"
        if expect_generation is not None:
            sql += " AND generation = ?"
            params.append(expect_generation)
        if conn is not None:
            cur = await conn.execute(sql, tuple(params))
        else:
            cur = await self._database.execute_write(sql, tuple(params))
        return cur.rowcount > 0

    async def cancel_pipeline_tasks(self, pipeline_id: int, *, conn: aiosqlite.Connection) -> int:
        """Отменить активные задачи удаляемого пайплайна; вернуть число. Внутри транзакции вызывающего (#2350).

        Берутся PENDING и RUNNING задачи, которые называют пайплайн
        (:data:`_PIPELINE_TASK_TYPES`, ``$.pipeline_id``), и DRAFT_NOTIFY задачи
        его запусков (``$.run_id``) — поэтому вызов идёт до того, как запуски
        удалены. Причина остаётся в ``note``; терминальный CANCELLED не даёт
        воркеру записать свой вердикт поверх отмены (#633), и
        :meth:`claim_next_due_generic_task` такую строку не берёт — на старте
        воркера задачи завершаются сами, а не с «Pipeline id=… not found».

        ``conn`` — соединение открытой ``Database.transaction()`` удаляющего
        (``ContentPipelinesRepository.delete``): ``execute_write`` внутри неё
        дедлочил бы нереентерабельный write-lock.
        """
        now = datetime.now(tz=timezone.utc).isoformat()
        placeholders = ", ".join("?" for _ in _PIPELINE_TASK_TYPES)
        cur = await conn.execute(
            "UPDATE collection_tasks SET status = 'cancelled', completed_at = ?, note = ? "
            "WHERE status IN (?, ?) AND ("
            f"(task_type IN ({placeholders}) AND json_extract(payload, '$.pipeline_id') = ?) "
            "OR (task_type = ? AND json_extract(payload, '$.run_id') IN "
            "(SELECT id FROM generation_runs WHERE pipeline_id = ?)))",
            (
                now,
                f"Pipeline id={pipeline_id} deleted",
                CollectionTaskStatus.PENDING.value,
                CollectionTaskStatus.RUNNING.value,
                *_PIPELINE_TASK_TYPES,
                pipeline_id,
                CollectionTaskType.DRAFT_NOTIFY.value,
                pipeline_id,
            ),
        )
        return cur.rowcount or 0

    async def get_last_completed_collect_task(self) -> CollectionTask | None:
        """Return the most recently completed channel_collect task."""
        cur = await self._db.execute(
            "SELECT * FROM collection_tasks "
            "WHERE task_type = ? AND status = ? "
            "ORDER BY completed_at DESC LIMIT 1",
            (
                CollectionTaskType.CHANNEL_COLLECT.value,
                CollectionTaskStatus.COMPLETED.value,
            ),
        )
        row = await cur.fetchone()
        if row is None:
            return None
        return self._to_task(row)
