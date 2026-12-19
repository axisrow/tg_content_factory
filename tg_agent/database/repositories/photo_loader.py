"""Репозиторий загрузчика фото: ручные батчи и авто-загрузка из папки.

Доступ через `db.repos.photo_loader`. Обслуживает три таблицы:
`photo_batches` (батч — общая цель/режим отправки), `photo_batch_items`
(конкретные отправки с расписанием и статусом) и `photo_auto_upload_jobs`
(периодическая авто-отправка новых файлов из папки, с леджером уже отправленных
в `photo_auto_upload_files`). Захват готового item на отправку — атомарный
(UPDATE…RETURNING), чтобы две корутины не отправили одно фото дважды.
"""

from __future__ import annotations

import logging
import os
from datetime import datetime, timezone
from typing import TYPE_CHECKING

import aiosqlite
from pydantic import ValidationError

from tg_agent.database.pool import ReadConnection
from tg_agent.database.repositories.task_journal import (
    COMMAND,
    CONFIRMED,
    PHOTO_ITEM,
    Journal,
    Step,
    TaskJournalMixin,
)
from tg_agent.models import (
    PhotoAutoUploadJob,
    PhotoBatch,
    PhotoBatchItem,
    PhotoBatchStatus,
    PhotoSendMode,
)
from tg_agent.utils.datetime import parse_datetime
from tg_agent.utils.errors import error_text
from tg_agent.utils.json import safe_json_dumps, safe_json_loads_list
from tg_agent.utils.process_identity import holder_alive, process_start_identity

logger = logging.getLogger(__name__)


def _json_loads_list(raw: str | None) -> list:
    return safe_json_loads_list(raw)


def _auto_job_row_error(exc: ValidationError) -> str:
    """Причина одной строкой из полей модели: ``interval_minutes: Input should be
    greater than or equal to 1``. Читается из ``errors()`` — структурного ответа
    модели, — а не из её текста: тот занимает пять строк с URL, а какое поле
    виновато, говорит только его вторая строка (#2355)."""
    details = [f"{'.'.join(str(part) for part in error['loc'])}: {error['msg']}" for error in exc.errors()]
    return "; ".join(details) or error_text(exc)


def _start_identity(pid: int) -> str | None:
    """Когда процесс ``pid`` стартовал; ``None`` — там, где спросить нечем (нет `ps`)."""
    try:
        return process_start_identity(pid)
    except OSError:
        return None


def _holder_alive(pid: int | None, start_identity: str | None) -> bool:
    """Жив ли процесс, взявший захват: ``pid`` занят процессом с тем же временем старта."""
    return holder_alive(pid, start_identity, current=_start_identity)


if TYPE_CHECKING:
    from tg_agent.database.facade import Database


_ITEM_IDS_SQL = "UPDATE photo_batch_items SET telegram_message_ids = ? WHERE id = ?"
#: The end of an item; its step journal goes with a clean one.
_ITEM_DONE = (PhotoBatchStatus.COMPLETED, PhotoBatchStatus.FAILED, PhotoBatchStatus.CANCELLED)

#: The first words of the note that ends the reads of the chat for a scheduled
#: item the chat could not confirm (#2330). A row carrying it is listed by no
#: run and named by no preview: nothing reads for it again.
SETTLE_ENDED_NOTE_PREFIX = "The schedule time passed and the chat does not confirm this item's post"


class PhotoLoaderRepository(TaskJournalMixin):
    """CRUD фото-батчей, их элементов и заданий авто-загрузки из папки."""

    JOURNAL_OWNER = PHOTO_ITEM
    JOURNAL_TABLE = "photo_batch_items"
    JOURNAL_ACTIVE = (PhotoBatchStatus.RUNNING.value, PhotoBatchStatus.SCHEDULED.value)

    def __init__(
        self,
        db: ReadConnection,
        *,
        database: "Database | None" = None,
    ):
        self._db = db
        self._database = database

    @staticmethod
    def _to_batch(row: aiosqlite.Row) -> PhotoBatch:
        return PhotoBatch(
            id=row["id"],
            phone=row["phone"],
            target_dialog_id=row["target_dialog_id"],
            target_title=row["target_title"],
            target_type=row["target_type"],
            send_mode=PhotoSendMode(row["send_mode"]),
            caption=row["caption"],
            status=PhotoBatchStatus(row["status"]),
            error=row["error"],
            created_at=parse_datetime(row["created_at"]),
            last_run_at=parse_datetime(row["last_run_at"]),
        )

    @staticmethod
    def _to_item(row: aiosqlite.Row) -> PhotoBatchItem:
        return PhotoBatchItem(
            id=row["id"],
            batch_id=row["batch_id"],
            phone=row["phone"],
            target_dialog_id=row["target_dialog_id"],
            target_title=row["target_title"],
            target_type=row["target_type"],
            file_paths=[str(x) for x in _json_loads_list(row["file_paths"])],
            send_mode=PhotoSendMode(row["send_mode"]),
            caption=row["caption"],
            schedule_at=parse_datetime(row["schedule_at"]),
            status=PhotoBatchStatus(row["status"]),
            error=row["error"],
            telegram_message_ids=[int(x) for x in _json_loads_list(row["telegram_message_ids"])],
            created_at=parse_datetime(row["created_at"]),
            started_at=parse_datetime(row["started_at"]),
            completed_at=parse_datetime(row["completed_at"]),
        )

    @staticmethod
    def _to_auto_job(row: aiosqlite.Row) -> PhotoAutoUploadJob:
        # The raw conversions — an enum by value, the timestamps — raised a
        # bare ValueError, an error class no row reader caught: a row stored
        # with an unknown mode or a malformed timestamp killed the whole list
        # and locked itself out of its own repair (#2355 review). Every field
        # now goes through the model, whose one ValidationError every reader
        # normalizes per row.
        return PhotoAutoUploadJob.model_validate(
            {
                "id": row["id"],
                "phone": row["phone"],
                "target_dialog_id": row["target_dialog_id"],
                "target_title": row["target_title"],
                "target_type": row["target_type"],
                "folder_path": row["folder_path"],
                "send_mode": row["send_mode"],
                "caption": row["caption"],
                "interval_minutes": row["interval_minutes"],
                "is_active": row["is_active"],
                "error": row["error"],
                "last_run_at": row["last_run_at"],
                "last_seen_marker": row["last_seen_marker"],
                "created_at": row["created_at"],
            }
        )

    async def raw_auto_job(self, job_id: int) -> aiosqlite.Row | None:
        """Сырая строка авто-задания, без чтения через модель (#2355 review).

        Ремонт строки, которую модель не принимает, проверяет её stored
        identity — папку, диалог и аккаунт знает строка, а не модель."""
        cur = await self._db.execute("SELECT * FROM photo_auto_upload_jobs WHERE id = ?", (job_id,))
        return await cur.fetchone()

    @staticmethod
    def _batch_insert_params(batch: PhotoBatch) -> tuple:
        return (
            batch.phone,
            batch.target_dialog_id,
            batch.target_title,
            batch.target_type,
            batch.send_mode.value,
            batch.caption,
            batch.status.value,
            batch.error,
        )

    async def create_batch(self, batch: PhotoBatch) -> int:
        """Создать фото-батч (общая цель/режим отправки); вернуть его id."""
        assert self._database is not None, (
            "PhotoLoaderRepository.create_batch requires a Database reference"
        )
        cur = await self._database.execute_write(
            """
            INSERT INTO photo_batches (
                phone, target_dialog_id, target_title, target_type,
                send_mode, caption, status, error
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            self._batch_insert_params(batch),
        )
        return cur.lastrowid or 0

    async def create_batch_with_items(self, batch: PhotoBatch, items: list[PhotoBatchItem]) -> int:
        """Атомарно создать батч вместе со всеми элементами; вернуть id батча.

        Один транзакционный блок (#1601): ошибка на любом элементе откатывает
        и сам батч — частичный батч в HELD не должен переживать неудачный
        batch-create. ``item.batch_id`` игнорируется, элементам проставляется
        реальный id вставленного батча."""
        assert self._database is not None, (
            "PhotoLoaderRepository.create_batch_with_items requires a Database reference"
        )
        async with self._database.transaction() as conn:
            cur = await conn.execute(
                """
                INSERT INTO photo_batches (
                    phone, target_dialog_id, target_title, target_type,
                    send_mode, caption, status, error
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                self._batch_insert_params(batch),
            )
            batch_id = cur.lastrowid or 0
            for item in items:
                await conn.execute(
                    """
                    INSERT INTO photo_batch_items (
                        batch_id, phone, target_dialog_id, target_title, target_type,
                        file_paths, send_mode, caption, schedule_at, status, error, telegram_message_ids
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (batch_id, *self._item_insert_params(item)),
                )
        return batch_id

    async def update_batch(
        self,
        batch_id: int,
        *,
        status: PhotoBatchStatus | None = None,
        error: str | None = None,
        last_run_at: datetime | None = None,
    ) -> None:
        """Частично обновить батч (статус/ошибку/время запуска); ни одного поля — no-op."""
        assert self._database is not None, (
            "PhotoLoaderRepository.update_batch requires a Database reference"
        )
        sets: list[str] = []
        params: list[object] = []
        if status is not None:
            sets.append("status = ?")
            params.append(status.value)
        if error is not None:
            sets.append("error = ?")
            params.append(error)
        if last_run_at is not None:
            sets.append("last_run_at = ?")
            params.append(last_run_at.astimezone(timezone.utc).isoformat())
        if not sets:
            return
        params.append(batch_id)
        await self._database.execute_write(
            f"UPDATE photo_batches SET {', '.join(sets)} WHERE id = ?",
            tuple(params),
        )

    async def publish_batch(self, batch_id: int) -> int:
        """Atomically move HELD items in a batch into the PENDING queue; return affected rows.

        Both the items-flip and the batch-status update run inside one transaction so
        the photo_due cron cannot claim a just-published item between the two writes and
        then have ``_sync_batch_status`` flip the batch to RUNNING only for the second
        write to clobber it back to PENDING. Idempotent: re-publishing a batch with no
        HELD items is a no-op (UPDATE affects zero rows)."""
        assert self._database is not None, (
            "PhotoLoaderRepository.publish_batch requires a Database reference"
        )
        async with self._database.transaction() as conn:
            cur = await conn.execute(
                """
                UPDATE photo_batch_items
                SET status = ?, error = NULL
                WHERE batch_id = ? AND status = ?
                """,
                (
                    PhotoBatchStatus.PENDING.value,
                    batch_id,
                    PhotoBatchStatus.HELD.value,
                ),
            )
            count = cur.rowcount or 0
            if count:
                await conn.execute(
                    """
                    UPDATE photo_batches SET status = ?, error = ?
                    WHERE id = ?
                    """,
                    (PhotoBatchStatus.PENDING.value, "", batch_id),
                )
        return count

    async def get_batch(self, batch_id: int) -> PhotoBatch | None:
        """Один батч по id, либо ``None``."""
        cur = await self._db.execute("SELECT * FROM photo_batches WHERE id = ?", (batch_id,))
        row = await cur.fetchone()
        return self._to_batch(row) if row else None

    async def list_batches(self, limit: int = 50) -> list[PhotoBatch]:
        """Последние ``limit`` батчей, новые первыми."""
        cur = await self._db.execute(
            "SELECT * FROM photo_batches ORDER BY id DESC LIMIT ?",
            (limit,),
        )
        return [self._to_batch(row) for row in await cur.fetchall()]

    @staticmethod
    def _item_insert_params(item: PhotoBatchItem) -> tuple:
        """Параметры INSERT без ``batch_id`` (он подставляется отдельным слотом)."""
        return (
            item.phone,
            item.target_dialog_id,
            item.target_title,
            item.target_type,
            safe_json_dumps(item.file_paths),
            item.send_mode.value,
            item.caption,
            item.schedule_at.astimezone(timezone.utc).isoformat() if item.schedule_at else None,
            item.status.value,
            item.error,
            safe_json_dumps(item.telegram_message_ids),
        )

    async def create_item(self, item: PhotoBatchItem, *, command_id: int | None = None) -> int:
        """Создать элемент батча (одна отправка с файлами и опциональным расписанием); вернуть id.

        Элемент, созданный сразу RUNNING (ад-хок отправка), сразу же отправляется
        этим процессом — как и захват, строка хранит его pid и время старта,
        чтобы старт воркера не вернул элемент в PENDING под живой отправкой
        (#2125). Элементы в отложенных статусах ничьих не считаются.

        ``command_id`` — команда ``photo.*``, заказавшая элемент: журнал шагов
        команды получает id элемента той же транзакцией, и стоп между двумя
        записями не оставляет элемент, который никто не продолжит (#2147)."""
        assert self._database is not None, (
            "PhotoLoaderRepository.create_item requires a Database reference"
        )
        holder = (
            (os.getpid(), _start_identity(os.getpid()))
            if item.status == PhotoBatchStatus.RUNNING
            else (None, None)
        )
        async with self._database.transaction() as conn:
            cur = await conn.execute(
                """
                INSERT INTO photo_batch_items (
                    batch_id, phone, target_dialog_id, target_title, target_type,
                    file_paths, send_mode, caption, schedule_at, status, error, telegram_message_ids,
                    claim_pid, claim_start_identity
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (item.batch_id, *self._item_insert_params(item), *holder),
            )
            item_id = cur.lastrowid or 0
            if command_id is not None:
                await self._write_journal(
                    conn, command_id, Journal({"item": Step(CONFIRMED, ref=item_id)}), owner=COMMAND
                )
        return item_id

    async def get_item(self, item_id: int) -> PhotoBatchItem | None:
        """Один элемент батча по id, либо ``None``."""
        cur = await self._db.execute("SELECT * FROM photo_batch_items WHERE id = ?", (item_id,))
        row = await cur.fetchone()
        return self._to_item(row) if row else None

    async def list_items(self, limit: int = 100) -> list[PhotoBatchItem]:
        """Последние ``limit`` элементов по всем батчам, новые первыми."""
        cur = await self._db.execute(
            "SELECT * FROM photo_batch_items ORDER BY id DESC LIMIT ?",
            (limit,),
        )
        return [self._to_item(row) for row in await cur.fetchall()]

    async def list_items_for_jobs_page(
        self,
        *,
        limit: int,
        cursor: tuple[str | None, int] | None = None,
    ) -> tuple[list[PhotoBatchItem], tuple[str | None, int] | None]:
        """Read one created-at ordered jobs page using an indexed keyset cursor."""
        rows = []
        if cursor is None or cursor[0] is not None:
            where = "WHERE created_at IS NOT NULL"
            params: tuple[object, ...] = ()
            if cursor is not None:
                where += " AND (created_at, id) < (?, ?)"
                params = cursor
            cur = await self._db.execute(
                f"SELECT * FROM photo_batch_items {where} ORDER BY created_at DESC, id DESC LIMIT ?",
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
                f"SELECT * FROM photo_batch_items {null_where} ORDER BY id DESC LIMIT ?",
                (*null_params, limit - len(rows)),
            )
            rows.extend(await cur.fetchall())
        next_cursor = (rows[-1]["created_at"], rows[-1]["id"]) if len(rows) == limit else None
        return [self._to_item(row) for row in rows], next_cursor

    async def count_items(self) -> int:
        """Count all photo items for unified read-model pagination."""
        cur = await self._db.execute("SELECT COUNT(*) AS count FROM photo_batch_items")
        row = await cur.fetchone()
        return int(row["count"]) if row else 0

    async def list_items_for_batch(self, batch_id: int, limit: int | None = None) -> list[PhotoBatchItem]:
        """Элементы одного батча по возрастанию id (порядок отправки); ``limit`` ограничивает выборку."""
        sql = "SELECT * FROM photo_batch_items WHERE batch_id = ? ORDER BY id ASC"
        params: tuple[object, ...] = (batch_id,)
        if limit is not None:
            sql += " LIMIT ?"
            params += (limit,)
        cur = await self._db.execute(sql, params)
        return [self._to_item(row) for row in await cur.fetchall()]

    async def count_items_by_batch_status(self, batch_id: int) -> dict[PhotoBatchStatus, int]:
        """Count batch items grouped by status for live batch progress read-models."""
        cur = await self._db.execute(
            """
            SELECT status, COUNT(*) AS item_count
            FROM photo_batch_items
            WHERE batch_id = ?
            GROUP BY status
            """,
            (batch_id,),
        )
        return {
            PhotoBatchStatus(row["status"]): int(row["item_count"])
            for row in await cur.fetchall()
        }

    async def update_item(
        self,
        item_id: int,
        *,
        status: PhotoBatchStatus | None = None,
        error: str | None = None,
        telegram_message_ids: list[int] | None = None,
        started_at: datetime | None = None,
        completed_at: datetime | None = None,
    ) -> None:
        """Частично обновить элемент батча (статус, ошибка, id отправленных сообщений, тайминги); пусто — no-op."""
        assert self._database is not None, (
            "PhotoLoaderRepository.update_item requires a Database reference"
        )
        sets: list[str] = []
        params: list[object] = []
        if status is not None:
            sets.append("status = ?")
            params.append(status.value)
        if error is not None:
            sets.append("error = ?")
            params.append(error)
        if telegram_message_ids is not None:
            sets.append("telegram_message_ids = ?")
            params.append(safe_json_dumps(telegram_message_ids))
        if started_at is not None:
            sets.append("started_at = ?")
            params.append(started_at.astimezone(timezone.utc).isoformat())
        if completed_at is not None:
            sets.append("completed_at = ?")
            params.append(completed_at.astimezone(timezone.utc).isoformat())
        if not sets:
            return
        params.append(item_id)
        sql = f"UPDATE photo_batch_items SET {', '.join(sets)} WHERE id = ?"
        if status in _ITEM_DONE and error is None:
            # A clean end takes the step journal with it; an item that ended
            # with an error keeps it — what was confirmed, what got no answer (#2147).
            async with self._database.transaction() as conn:
                await conn.execute(sql, tuple(params))
                await self._write_journal(conn, item_id, None)
            return
        await self._database.execute_write(sql, tuple(params))

    async def confirm_item_steps(self, item_id: int, journal: Journal) -> None:
        """Группа файлов подтверждена: id из журнала и сам журнал доходят до строки
        одной транзакцией (#2147). Строка, отменённая тем временем, берёт id того,
        что успело уйти, но журнал не держит."""
        assert self._database is not None, (
            "PhotoLoaderRepository.confirm_item_steps requires a Database reference"
        )
        async with self._database.transaction() as conn:
            await conn.execute(_ITEM_IDS_SQL, (safe_json_dumps(journal.ids), item_id))
            await self._write_journal(conn, item_id, journal, only_if_active=True)

    async def cancel_item(self, item_id: int, *, clear_error: bool = False) -> bool:
        """Отменить ещё не завершённый элемент (held/pending/scheduled/running); вернуть ``True``, если отменили.

        Причина на строке остаётся: на ``scheduled`` она может называть уже опубликованные фото (#2077).
        ``clear_error`` стирает её — вызывающий стирает только причину, записанную его же неудачной попыткой.
        """
        assert self._database is not None, (
            "PhotoLoaderRepository.cancel_item requires a Database reference"
        )
        async with self._database.transaction() as conn:
            cur = await conn.execute(
                """
                UPDATE photo_batch_items
                SET status = ?, completed_at = ?, error = CASE WHEN ? THEN NULL ELSE error END
                WHERE id = ? AND status IN (?, ?, ?, ?)
                """,
                (
                    PhotoBatchStatus.CANCELLED.value,
                    datetime.now(timezone.utc).isoformat(),
                    clear_error,
                    item_id,
                    PhotoBatchStatus.HELD.value,
                    PhotoBatchStatus.PENDING.value,
                    PhotoBatchStatus.SCHEDULED.value,
                    PhotoBatchStatus.RUNNING.value,
                ),
            )
            if cur.rowcount:
                await self._write_journal(conn, item_id, None)  # a cancelled item carries no journal
        return bool(cur.rowcount)

    async def defer_item(self, item_id: int, *, run_after: datetime, error: str) -> None:
        """RUNNING → PENDING с новым сроком: отправка не состоялась, ничего не ушло (#2054)."""
        assert self._database is not None, (
            "PhotoLoaderRepository.defer_item requires a Database reference"
        )
        await self._database.execute_write(
            """
            UPDATE photo_batch_items
            SET status = ?, schedule_at = ?, started_at = NULL, completed_at = NULL, error = ?
            WHERE id = ? AND status = ?
            """,
            (
                PhotoBatchStatus.PENDING.value,
                run_after.astimezone(timezone.utc).isoformat(),
                error,
                item_id,
                PhotoBatchStatus.RUNNING.value,
            ),
        )

    async def list_scheduled_past(
        self, before: datetime, *, limit: int = 20, item_id: int | None = None
    ) -> list[PhotoBatchItem]:
        """``SCHEDULED`` items whose schedule time is at or before ``before`` (#2330).

        A scheduled row is no due work — the claim takes ``pending`` only — so
        these are the ones a due run reads the chat for: their post may be out.
        A row whose reads ended with ``SETTLE_ENDED_NOTE_PREFIX`` on it is left
        out: the run and its preview take this one list. Earliest time first,
        so a bounded run settles the oldest first. With ``item_id`` only that
        item, and only if its time is past."""
        where = (
            "status = ? AND schedule_at IS NOT NULL AND schedule_at <= ? "
            "AND (error IS NULL OR instr(error, ?) = 0)"
        )
        params: list[object] = [
            PhotoBatchStatus.SCHEDULED.value,
            before.astimezone(timezone.utc).isoformat(),
            SETTLE_ENDED_NOTE_PREFIX,
        ]
        if item_id is not None:
            where += " AND id = ?"
            params.append(int(item_id))
        cur = await self._db.execute(
            f"SELECT * FROM photo_batch_items WHERE {where} ORDER BY schedule_at, id LIMIT ?",
            (*params, limit),
        )
        return [self._to_item(row) for row in await cur.fetchall()]

    async def claim_next_due_item(
        self, now: datetime, *, item_id: int | None = None
    ) -> PhotoBatchItem | None:
        """Atomically claim a PENDING due item, transitioning it to RUNNING.

        Without ``item_id`` the earliest due item is picked; with ``item_id`` only
        that specific item is claimed (and only if it is itself due). The claim
        names its holder — the pid and the start identity of this process — so the
        worker's start can tell a live run from a dead one (#2125). Returns the
        claimed row, or ``None`` if nothing matched.
        """
        assert self._database is not None, (
            "PhotoLoaderRepository.claim_next_due_item requires a Database reference"
        )
        now_iso = now.astimezone(timezone.utc).isoformat()
        pid, started = os.getpid(), _start_identity(os.getpid())
        async with self._database.transaction() as conn:
            if item_id is None:
                # Pick which row to claim; the targeted variant already knows its id.
                cur = await conn.execute(
                    """
                    SELECT id FROM photo_batch_items
                    WHERE status = ? AND (schedule_at IS NULL OR schedule_at <= ?)
                    ORDER BY COALESCE(schedule_at, ''), id ASC
                    LIMIT 1
                    """,
                    (PhotoBatchStatus.PENDING.value, now_iso),
                )
                row = await cur.fetchone()
                if row is None:
                    return None
                target_id = row["id"]
            else:
                target_id = int(item_id)
            cur = await conn.execute(
                """
                UPDATE photo_batch_items
                SET status = ?, started_at = ?, completed_at = NULL, error = NULL,
                    claim_pid = ?, claim_start_identity = ?
                WHERE id = ? AND status = ? AND (schedule_at IS NULL OR schedule_at <= ?)
                RETURNING *
                """,
                (
                    PhotoBatchStatus.RUNNING.value,
                    now_iso,
                    pid,
                    started,
                    target_id,
                    PhotoBatchStatus.PENDING.value,
                    now_iso,
                ),
            )
            claimed = await cur.fetchone()
        return self._to_item(claimed) if claimed else None

    async def count_due_items(self, now: datetime, *, item_id: int | None = None) -> int:
        """Count PENDING items due at ``now``; optionally narrow to one item id."""
        now_iso = now.astimezone(timezone.utc).isoformat()
        sql = """
            SELECT COUNT(*) AS item_count
            FROM photo_batch_items
            WHERE status = ? AND (schedule_at IS NULL OR schedule_at <= ?)
        """
        params: list[object] = [PhotoBatchStatus.PENDING.value, now_iso]
        if item_id is not None:
            sql += " AND id = ?"
            params.append(int(item_id))
        cur = await self._db.execute(sql, tuple(params))
        row = await cur.fetchone()
        return int(row["item_count"]) if row else 0

    async def requeue_running_items_on_startup(self, now: datetime) -> int:
        """На старте вернуть зависшие RUNNING-элементы в PENDING (авто-восстановление после сбоя); вернуть число.

        Элемент, который в этот момент отправляет живой процесс — ручной
        `run-due` под рестартом демона — остаётся RUNNING: старт вернул бы его в
        PENDING, тик воркера отправил бы его второй раз (#2125). Элемент
        процесса, которого уже нет, и строка без владельца (старая версия) —
        due снова, как раньше."""
        assert self._database is not None, (
            "PhotoLoaderRepository.requeue_running_items_on_startup requires a Database reference"
        )
        cur = await self._db.execute(
            "SELECT DISTINCT claim_pid, claim_start_identity FROM photo_batch_items WHERE status = ?",
            (PhotoBatchStatus.RUNNING.value,),
        )
        gone = [
            (pid, started) for pid, started in await cur.fetchall() if not _holder_alive(pid, started)
        ]
        if not gone:
            return 0
        cur = await self._database.executemany_write(
            """
            UPDATE photo_batch_items
            SET status = ?, started_at = NULL, completed_at = NULL, error = ?
            WHERE status = ? AND claim_pid IS ? AND claim_start_identity IS ?
            """,
            [
                (
                    PhotoBatchStatus.PENDING.value,
                    f"Recovered on startup at {now.astimezone(timezone.utc).isoformat()}",
                    PhotoBatchStatus.RUNNING.value,
                    pid,
                    started,
                )
                for pid, started in gone
            ],
        )
        return cur.rowcount or 0

    async def create_auto_job(self, job: PhotoAutoUploadJob) -> int:
        """Создать задание авто-загрузки новых файлов из папки по интервалу; вернуть id."""
        assert self._database is not None, (
            "PhotoLoaderRepository.create_auto_job requires a Database reference"
        )
        cur = await self._database.execute_write(
            """
            INSERT INTO photo_auto_upload_jobs (
                phone, target_dialog_id, target_title, target_type, folder_path,
                send_mode, caption, interval_minutes, is_active,
                error, last_run_at, last_seen_marker
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                job.phone,
                job.target_dialog_id,
                job.target_title,
                job.target_type,
                job.folder_path,
                job.send_mode.value,
                job.caption,
                job.interval_minutes,
                1 if job.is_active else 0,
                job.error,
                job.last_run_at.astimezone(timezone.utc).isoformat() if job.last_run_at else None,
                job.last_seen_marker,
            ),
        )
        return cur.lastrowid or 0

    async def update_auto_job(
        self,
        job_id: int,
        *,
        folder_path: str | None = None,
        send_mode: PhotoSendMode | None = None,
        caption: str | None = None,
        interval_minutes: int | None = None,
        is_active: bool | None = None,
        error: str | None = None,
        last_run_at: datetime | None = None,
        last_seen_marker: str | None = None,
    ) -> None:
        """Частично обновить задание авто-загрузки (папка, режим, интервал, активность, маркер…); пусто — no-op."""
        assert self._database is not None, (
            "PhotoLoaderRepository.update_auto_job requires a Database reference"
        )
        sets: list[str] = []
        params: list[object] = []
        if folder_path is not None:
            sets.append("folder_path = ?")
            params.append(folder_path)
        if send_mode is not None:
            sets.append("send_mode = ?")
            params.append(send_mode.value)
        if caption is not None:
            sets.append("caption = ?")
            params.append(caption)
        if interval_minutes is not None:
            # The column takes what it is given; the model does not (`ge=1`).
            # A value past the model is a row no command can read (#2355) —
            # refused here too, so no caller writes one.
            if int(interval_minutes) < 1:
                raise ValueError(
                    f"interval_minutes must be greater than or equal to 1, got {interval_minutes}"
                )
            sets.append("interval_minutes = ?")
            params.append(int(interval_minutes))
        if is_active is not None:
            sets.append("is_active = ?")
            params.append(1 if is_active else 0)
        if error is not None:
            sets.append("error = ?")
            params.append(error)
        if last_run_at is not None:
            sets.append("last_run_at = ?")
            params.append(last_run_at.astimezone(timezone.utc).isoformat())
        if last_seen_marker is not None:
            sets.append("last_seen_marker = ?")
            params.append(last_seen_marker)
        if not sets:
            return
        params.append(job_id)
        await self._database.execute_write(
            f"UPDATE photo_auto_upload_jobs SET {', '.join(sets)} WHERE id = ?",
            tuple(params),
        )

    async def get_auto_job(self, job_id: int) -> PhotoAutoUploadJob | None:
        """Одно задание авто-загрузки по id, либо ``None``.

        Строка, которую модель не принимает, поднимает её ошибку: чтение одного
        задания говорит, что с ним не так, — список же её пропускает (#2355)."""
        cur = await self._db.execute("SELECT * FROM photo_auto_upload_jobs WHERE id = ?", (job_id,))
        row = await cur.fetchone()
        return self._to_auto_job(row) if row else None

    async def _read_auto_jobs(
        self, active_only: bool
    ) -> tuple[list[PhotoAutoUploadJob], list[tuple[int, str]]]:
        """Строки заданий, прочитанные до конца (#2355): те, что модель
        принимает, — и ``(id, причина)`` тех, что она не принимает. Строка,
        которую модель не принимает, не поднимает ошибку здесь: она записана
        мимо модели, и чтение списка не должно останавливаться на ней."""
        sql = "SELECT * FROM photo_auto_upload_jobs"
        params: tuple[object, ...] = ()
        if active_only:
            sql += " WHERE is_active = 1"
        sql += " ORDER BY id DESC"
        cur = await self._db.execute(sql, params)
        jobs: list[PhotoAutoUploadJob] = []
        unreadable: list[tuple[int, str]] = []
        for row in await cur.fetchall():
            try:
                jobs.append(self._to_auto_job(row))
            except ValidationError as exc:
                unreadable.append((int(row["id"]), _auto_job_row_error(exc)))
        return jobs, unreadable

    async def list_auto_jobs(self, active_only: bool = False) -> list[PhotoAutoUploadJob]:
        """Задания авто-загрузки, новые первыми; с ``active_only`` — только активные.

        Строка, которую модель не принимает, пропускается с записью в журнал
        (#2355): одно задание, записанное мимо модели, не лишало бы списка,
        запуска и проверки-на-двойника (#2367) все остальные."""
        jobs, unreadable = await self._read_auto_jobs(active_only)
        for job_id, reason in unreadable:
            logger.warning(
                "Photo auto upload job #%s was skipped: its row does not read (%s). "
                "Put a valid value on it with `photo-loader auto-update %s …`, "
                "or delete it with `photo-loader auto-delete %s`.",
                job_id,
                reason,
                job_id,
                job_id,
            )
        return jobs

    async def unreadable_auto_jobs(self, active_only: bool = False) -> list[tuple[int, str]]:
        """``(id, причина)`` заданий, строку которых модель не принимает, — новые
        первыми (#2355). Список их пропускает; запуск due называет их, чтобы
        строка, мимо которой он прошёл, не осталась незамеченной."""
        return (await self._read_auto_jobs(active_only))[1]

    async def count_auto_jobs(self) -> int:
        """Count configured automatic photo-upload jobs."""
        cur = await self._db.execute("SELECT COUNT(*) AS count FROM photo_auto_upload_jobs")
        row = await cur.fetchone()
        return int(row["count"]) if row else 0

    async def delete_auto_job(self, job_id: int) -> None:
        """Удалить задание авто-загрузки вместе с его леджером отправленных файлов (одной транзакцией).

        Леджер `photo_auto_upload_files` ссылается на задание внешним ключом без
        ON DELETE CASCADE, а соединение работает с `PRAGMA foreign_keys=ON` —
        поэтому child-строки удаляются ПЕРВЫМИ, иначе DELETE родителя падает с
        «FOREIGN KEY constraint failed» (#1134).
        """
        assert self._database is not None, (
            "PhotoLoaderRepository.delete_auto_job requires a Database reference"
        )
        async with self._database.transaction() as conn:
            await conn.execute("DELETE FROM photo_auto_upload_files WHERE job_id = ?", (job_id,))
            await conn.execute("DELETE FROM photo_auto_upload_jobs WHERE id = ?", (job_id,))

    async def has_sent_auto_file(self, job_id: int, file_path: str) -> bool:
        """Взят или отправлен ли файл этим заданием (проверка леджера перед отправкой):
        взятый другим запуском файл не шлётся повторно (#2046)."""
        cur = await self._db.execute(
            "SELECT 1 FROM photo_auto_upload_files WHERE job_id = ? AND file_path = ?",
            (job_id, file_path),
        )
        return bool(await cur.fetchone())

    async def claim_auto_files(self, job_id: int, file_paths: list[str]) -> list[str]:
        """Захватить файлы задания до отправки; вернуть вставленные этим вызовом.

        Строка без ``sent_at`` — файл взят запуском, но ещё не отправлен: другой
        запуск того же задания (фоновый тик под ручным run-due) не получает его и
        не шлёт повторно (#2046). Строка хранит и владельца захвата — pid и время
        старта процесса, — по нему старт воркера отличает живой запуск от
        завершившегося (#2114).

        Захват — момент, когда загрузка началась, и он же её решает: у
        приостановленного задания он не берёт ничего (#2181). Пауза,
        подтверждённая до захвата, останавливает загрузку; после — нет."""
        if not file_paths:
            return []
        assert self._database is not None, (
            "PhotoLoaderRepository.claim_auto_files requires a Database reference"
        )
        pid, started = os.getpid(), _start_identity(os.getpid())
        claimed: list[str] = []
        async with self._database.transaction() as conn:
            for file_path in file_paths:
                cur = await conn.execute(
                    "INSERT OR IGNORE INTO photo_auto_upload_files "
                    "(job_id, file_path, sent_at, claim_pid, claim_start_identity) "
                    "SELECT ?, ?, NULL, ?, ? WHERE EXISTS "
                    "(SELECT 1 FROM photo_auto_upload_jobs WHERE id = ? AND is_active = 1)",
                    (job_id, file_path, pid, started, job_id),
                )
                if cur.rowcount:
                    claimed.append(file_path)
        return claimed

    async def release_auto_files(self, job_id: int, file_paths: list[str]) -> None:
        """Освободить файлы, взятые запуском и не отправленные: следующий запуск
        задания может взять их снова (#2046)."""
        if not file_paths:
            return
        assert self._database is not None, (
            "PhotoLoaderRepository.release_auto_files requires a Database reference"
        )
        placeholders = ", ".join("?" for _ in file_paths)
        await self._database.execute_write(
            "DELETE FROM photo_auto_upload_files "
            f"WHERE job_id = ? AND sent_at IS NULL AND file_path IN ({placeholders})",
            (job_id, *file_paths),
        )

    async def release_abandoned_auto_files(self) -> int:
        """На старте воркера освободить файлы, взятые процессом, которого уже нет; вернуть число.

        Захват переживает процесс, сделавший его, и больше никто его не
        освобождает: без этого такие файлы никогда не были бы отправлены. Живому
        запуску — ручному `run-due` под рестартом демона — захват остаётся: иначе
        тик воркера отправлял тот же файл второй раз (#2114). Строка без
        владельца — захват старой версии, за него никто не ручается —
        освобождается, как раньше."""
        assert self._database is not None, (
            "PhotoLoaderRepository.release_abandoned_auto_files requires a Database reference"
        )
        cur = await self._db.execute(
            "SELECT DISTINCT claim_pid, claim_start_identity FROM photo_auto_upload_files WHERE sent_at IS NULL"
        )
        gone = [
            (pid, started) for pid, started in await cur.fetchall() if not _holder_alive(pid, started)
        ]
        if not gone:
            return 0
        cur = await self._database.executemany_write(
            "DELETE FROM photo_auto_upload_files "
            "WHERE sent_at IS NULL AND claim_pid IS ? AND claim_start_identity IS ?",
            gone,
        )
        return cur.rowcount or 0

    async def mark_auto_file_sent(self, job_id: int, file_path: str) -> None:
        """Отметить файл отправленным в леджере задания (идемпотентно): взятая строка получает время отправки."""
        assert self._database is not None, (
            "PhotoLoaderRepository.mark_auto_file_sent requires a Database reference"
        )
        await self._database.execute_write(
            """
            INSERT INTO photo_auto_upload_files (job_id, file_path, sent_at) VALUES (?, ?, ?)
            ON CONFLICT(job_id, file_path) DO UPDATE SET sent_at = excluded.sent_at
            """,
            (job_id, file_path, datetime.now(timezone.utc).isoformat()),
        )
