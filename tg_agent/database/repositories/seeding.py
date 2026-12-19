"""Хранилище движка посева диалогов (#1755, эпик #1751): треды и реплики.

Переходы статусов охраняются WHERE-гардами (``UPDATE ... WHERE id = ? AND
status IN (легальные источники)``) — по образцу guarded-методов #1307 и
``cancel_item``/``claim_next_due_item`` photo-loader: невалидный переход не
бросает исключение, а возвращает ``False`` и не пишет строку, поэтому гонка
двух потребителей безопасна — второй по гарду получает 0 строк. Прямых
``commit()`` нет: все записи идут через ``execute_write``/``transaction``.
"""

from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import TYPE_CHECKING

import aiosqlite

from tg_agent.database.pool import ReadConnection
from tg_agent.models import (
    CollectionTaskStatus,
    CollectionTaskType,
    SeedingMessage,
    SeedingMessageStatus,
    SeedingThread,
    SeedingThreadProgress,
    SeedingThreadStatus,
)
from tg_agent.utils.datetime import parse_datetime
from tg_agent.utils.json import safe_json_dumps

if TYPE_CHECKING:
    from tg_agent.database.facade import Database


def _iso(dt: datetime | None) -> str | None:
    return dt.astimezone(timezone.utc).isoformat() if dt else None


# Легальные переходы: цель -> множество статусов, из которых она достижима.
# Терминальные статусы (done/failed/cancelled, sent/cancelled) не фигурируют
# как ИСТОЧНИКИ: переход из них не матчит WHERE-гард и даёт 0 строк (False с
# обращением к БД). Цель вне карты (например, обратно в draft) отсекается
# раньше, без обращения к БД.
_THREAD_SOURCES: dict[SeedingThreadStatus, frozenset[SeedingThreadStatus]] = {
    SeedingThreadStatus.SCHEDULED: frozenset({SeedingThreadStatus.DRAFT}),
    SeedingThreadStatus.ACTIVE: frozenset({SeedingThreadStatus.SCHEDULED}),
    SeedingThreadStatus.DONE: frozenset({SeedingThreadStatus.ACTIVE}),
    # Все реплики упали, ни одной не отправлено (#2356): тред, который не
    # отправлял, в done (источник — только active) перейти не мог и оставался
    # scheduled навсегда.
    SeedingThreadStatus.FAILED: frozenset({SeedingThreadStatus.SCHEDULED}),
    SeedingThreadStatus.CANCELLED: frozenset({
        SeedingThreadStatus.DRAFT,
        SeedingThreadStatus.SCHEDULED,
        SeedingThreadStatus.ACTIVE,
    }),
}

_MESSAGE_SOURCES: dict[SeedingMessageStatus, frozenset[SeedingMessageStatus]] = {
    SeedingMessageStatus.APPROVED: frozenset({
        SeedingMessageStatus.DRAFT,
        # Отмена последней SEED_DUE (#2357): scheduled без задачи возвращаются
        # в approved — состояние, которое `seeding schedule` принимает снова.
        SeedingMessageStatus.SCHEDULED,
    }),
    SeedingMessageStatus.SCHEDULED: frozenset({
        SeedingMessageStatus.DRAFT,
        SeedingMessageStatus.APPROVED,
        # Перепланирование после неудачной отправки.
        SeedingMessageStatus.FAILED,
    }),
    # Claim публикатора (#1757): RPC в полёте; повторный due-прогон не может
    # захватить строку повторно — она уже не в `scheduled`.
    SeedingMessageStatus.SENDING: frozenset({SeedingMessageStatus.SCHEDULED}),
    SeedingMessageStatus.SENT: frozenset({SeedingMessageStatus.SCHEDULED, SeedingMessageStatus.SENDING}),
    SeedingMessageStatus.FAILED: frozenset({SeedingMessageStatus.SCHEDULED, SeedingMessageStatus.SENDING}),
    SeedingMessageStatus.CANCELLED: frozenset({
        SeedingMessageStatus.DRAFT,
        SeedingMessageStatus.APPROVED,
        SeedingMessageStatus.SCHEDULED,
        SeedingMessageStatus.FAILED,
    }),
}


class SeedingRepository:
    """CRUD тредов/реплик посева с guarded-переходами статусов и due-выборкой."""

    def __init__(
        self,
        db: ReadConnection,
        *,
        database: "Database | None" = None,
    ):
        self._db = db
        self._database = database

    # ---- threads -----------------------------------------------------------

    @staticmethod
    def _to_thread(row: aiosqlite.Row) -> SeedingThread:
        return SeedingThread(
            id=row["id"],
            chat_channel_id=row["chat_channel_id"],
            personas=json.loads(row["personas_json"]) if row["personas_json"] else {},
            status=SeedingThreadStatus(row["status"]),
            composer_run_ref=row["composer_run_ref"],
            created_at=parse_datetime(row["created_at"]),
            updated_at=parse_datetime(row["updated_at"]),
        )

    @staticmethod
    def _to_message(row: aiosqlite.Row) -> SeedingMessage:
        return SeedingMessage(
            id=row["id"],
            thread_id=row["thread_id"],
            position=row["position"],
            account_phone=row["account_phone"],
            persona_name=row["persona_name"],
            text=row["text"],
            reply_to_position=row["reply_to_position"],
            planned_at=parse_datetime(row["planned_at"]),
            sent_at=parse_datetime(row["sent_at"]),
            tg_message_id=row["tg_message_id"],
            status=SeedingMessageStatus(row["status"]),
            error_text=row["error_text"],
            created_at=parse_datetime(row["created_at"]),
            updated_at=parse_datetime(row["updated_at"]),
        )

    @staticmethod
    def _message_insert_params(msg: SeedingMessage) -> tuple:
        """Параметры INSERT без ``thread_id`` (он подставляется отдельным слотом)."""
        return (
            msg.position,
            msg.account_phone,
            msg.persona_name,
            msg.text,
            msg.reply_to_position,
            _iso(msg.planned_at),
            msg.status.value,
        )

    async def create_thread(self, thread: SeedingThread) -> int:
        """Создать тред посева; вернуть его id."""
        assert self._database is not None, (
            "SeedingRepository.create_thread requires a Database reference"
        )
        cur = await self._database.execute_write(
            """
            INSERT INTO seeding_threads (chat_channel_id, personas_json, status, composer_run_ref)
            VALUES (?, ?, ?, ?)
            """,
            (
                thread.chat_channel_id,
                safe_json_dumps(thread.personas),
                thread.status.value,
                thread.composer_run_ref,
            ),
        )
        return cur.lastrowid or 0

    async def create_messages(self, thread_id: int, messages: list[SeedingMessage]) -> list[int]:
        """Атомарно вставить сценарий реплик в тред; вернуть их id в порядке вставки.

        Один транзакционный блок: дубль ``position`` (UNIQUE(thread_id, position))
        или любая другая ошибка откатывает весь батч — частичный сценарий не
        должен переживать неудачную запись (#1601-паттерн photo-loader).
        ``msg.thread_id`` игнорируется, репликам проставляется реальный ``thread_id``.
        """
        assert self._database is not None, (
            "SeedingRepository.create_messages requires a Database reference"
        )
        ids: list[int] = []
        async with self._database.transaction() as conn:
            for msg in messages:
                cur = await conn.execute(
                    """
                    INSERT INTO seeding_messages (
                        thread_id, position, account_phone, persona_name, text,
                        reply_to_position, planned_at, status
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (thread_id, *self._message_insert_params(msg)),
                )
                ids.append(cur.lastrowid or 0)
        return ids

    async def get_thread(self, thread_id: int) -> SeedingThread | None:
        cur = await self._db.execute("SELECT * FROM seeding_threads WHERE id = ?", (thread_id,))
        row = await cur.fetchone()
        return self._to_thread(row) if row else None

    async def list_threads(
        self, limit: int = 50, *, status: SeedingThreadStatus | None = None
    ) -> list[SeedingThread]:
        """Треды свежими первыми; ``status`` фильтрует в SQL ДО LIMIT.

        Пост-фильтрация по уже срезанному LIMIT молча прячет старые треды
        запрошенного статуса (находка ревью #1763).
        """
        if status is None:
            cur = await self._db.execute(
                "SELECT * FROM seeding_threads ORDER BY id DESC LIMIT ?", (limit,)
            )
        else:
            cur = await self._db.execute(
                "SELECT * FROM seeding_threads WHERE status = ? ORDER BY id DESC LIMIT ?",
                (status.value, limit),
            )
        return [self._to_thread(row) for row in await cur.fetchall()]

    async def list_threads_for_chat(self, chat_channel_id: int) -> list[SeedingThread]:
        cur = await self._db.execute(
            "SELECT * FROM seeding_threads WHERE chat_channel_id = ? ORDER BY id DESC",
            (chat_channel_id,),
        )
        return [self._to_thread(row) for row in await cur.fetchall()]

    async def set_thread_status(self, thread_id: int, status: SeedingThreadStatus) -> bool:
        """Guarded-переход статуса треда; ``False`` — нет треда или переход нелегален."""
        assert self._database is not None, (
            "SeedingRepository.set_thread_status requires a Database reference"
        )
        sources = _THREAD_SOURCES.get(status)
        if not sources:
            return False
        placeholders = ", ".join("?" for _ in sources)
        cur = await self._database.execute_write(
            f"""
            UPDATE seeding_threads
            SET status = ?, updated_at = ?
            WHERE id = ? AND status IN ({placeholders})
            """,
            (
                status.value,
                datetime.now(timezone.utc).isoformat(),
                thread_id,
                *(s.value for s in sources),
            ),
        )
        return (cur.rowcount or 0) > 0

    async def approve_thread(self, thread_id: int) -> int | None:
        """Атомарный апрув владельца (#1757): тред draft→scheduled + все draft-реплики → approved.

        Один транзакционный блок: либо оба перехода, либо ни одного —
        «наполовину апрувнутый» тред недопустим. ``None`` — тред не найден
        или не в draft; иначе число переведённых реплик.

        Тред без draft-реплик не апрувится (#2356): ``0`` и ни одной записи.
        Переход треда писался первым, и отказ команды оставлял после себя тред
        ``scheduled`` с нулём реплик — нечего ни добавить (сценарий пишется
        только в draft), ни запланировать; завершал его лишь ``seeding
        cancel``. Оба решения читаются внутри того же ``BEGIN IMMEDIATE``,
        что и записи, — между чтением и записью никто не вставит реплику.
        """
        assert self._database is not None, (
            "SeedingRepository.approve_thread requires a Database reference"
        )
        now_iso = datetime.now(timezone.utc).isoformat()
        async with self._database.transaction() as conn:
            cur = await conn.execute("SELECT status FROM seeding_threads WHERE id = ?", (thread_id,))
            thread = await cur.fetchone()
            if thread is None or thread["status"] != SeedingThreadStatus.DRAFT.value:
                return None
            cur = await conn.execute(
                "SELECT COUNT(*) AS n FROM seeding_messages WHERE thread_id = ? AND status = ?",
                (thread_id, SeedingMessageStatus.DRAFT.value),
            )
            drafts = await cur.fetchone()
            if drafts is None or int(drafts["n"]) == 0:
                return 0
            cur = await conn.execute(
                "UPDATE seeding_threads SET status = ?, updated_at = ? WHERE id = ? AND status = ?",
                (
                    SeedingThreadStatus.SCHEDULED.value,
                    now_iso,
                    thread_id,
                    SeedingThreadStatus.DRAFT.value,
                ),
            )
            if (cur.rowcount or 0) == 0:
                return None
            cur = await conn.execute(
                "UPDATE seeding_messages SET status = ?, updated_at = ? "
                "WHERE thread_id = ? AND status = ?",
                (
                    SeedingMessageStatus.APPROVED.value,
                    now_iso,
                    thread_id,
                    SeedingMessageStatus.DRAFT.value,
                ),
            )
            return cur.rowcount or 0

    async def cancel_thread(
        self, thread_id: int, *, conn: aiosqlite.Connection | None = None
    ) -> tuple[bool, int]:
        """Отмена треда (#1757): тред → cancelled (из draft/scheduled/active),
        реплики draft/approved/scheduled/failed → cancelled одним блоком.

        Реплики в ``sending``/``sent`` не трогаются: отправка в полёте или уже
        случилась — отменить факт нельзя. ``False`` — тред не найден или уже
        терминален (done/failed/cancelled).

        ``conn`` — запись внутри открытой транзакции вызывающего (``seeding
        cancel`` отменяет тред и осиротевшую SEED_DUE-задачу одним блоком,
        #2357); без него — собственная транзакция.
        """
        assert self._database is not None, (
            "SeedingRepository.cancel_thread requires a Database reference"
        )
        if conn is not None:
            return await self._cancel_thread(thread_id, conn)
        async with self._database.transaction() as own:
            return await self._cancel_thread(thread_id, own)

    async def _cancel_thread(self, thread_id: int, conn: aiosqlite.Connection) -> tuple[bool, int]:
        now_iso = datetime.now(timezone.utc).isoformat()
        cur = await conn.execute(
            "UPDATE seeding_threads SET status = ?, updated_at = ? "
            "WHERE id = ? AND status IN (?, ?, ?)",
            (
                SeedingThreadStatus.CANCELLED.value,
                now_iso,
                thread_id,
                SeedingThreadStatus.DRAFT.value,
                SeedingThreadStatus.SCHEDULED.value,
                SeedingThreadStatus.ACTIVE.value,
            ),
        )
        if (cur.rowcount or 0) == 0:
            return False, 0
        cur = await conn.execute(
            "UPDATE seeding_messages SET status = ?, updated_at = ? "
            "WHERE thread_id = ? AND status IN (?, ?, ?, ?)",
            (
                SeedingMessageStatus.CANCELLED.value,
                now_iso,
                thread_id,
                SeedingMessageStatus.DRAFT.value,
                SeedingMessageStatus.APPROVED.value,
                SeedingMessageStatus.SCHEDULED.value,
                SeedingMessageStatus.FAILED.value,
            ),
        )
        return True, cur.rowcount or 0

    async def release_scheduled_without_task(
        self, *, conn: aiosqlite.Connection | None = None
    ) -> int:
        """scheduled → approved реплик тредов в статусе scheduled, если активной SEED_DUE не
        осталось (#2357); вернуть число.

        Задача SEED_DUE одна на все треды: отменённая (или не перевзведённая)
        задача оставляла реплики ``scheduled`` навсегда — рельсы требовали
        ``approved`` на перепланировании. Возвращаются реплики тредов, которые
        ещё не отправляли: только их ``seeding schedule`` принимает снова (рельсы
        требуют тред в статусе scheduled). Остаток треда в статусе ``active``
        (уже отправлял) остаётся ``scheduled`` — его перевзведёт reconcile
        старта воркера, а остановить его может лишь ``seeding cancel``. Активная
        (pending/running) задача другого треда заберёт due-реплики и перевзведёт
        хвост — реплики остаются. Проверка «тред ещё ничего не отправлял и не
        отправляет» — по треду: хвост не отпускается ни при ``sending`` реплике
        (ран только что отменённой задачи в полёте), ни при ``sent`` — окно
        между guarded-записью ``sent`` и переводом треда в ``active``: отмена,
        влетевшая туда, отпускала остаток ``approved`` под тред, который эта
        отправка вот-вот сделает ``active`` (#2357). Треды, которые ни sending,
        ни sent не держат, освобождаются независимо от чужой отправки.
        ``conn`` — запись внутри транзакции вызывающего (отмена задачи и возврат
        реплик одним блоком); без него — автокоммитный ``execute_write``.
        """
        assert self._database is not None, (
            "SeedingRepository.release_scheduled_without_task requires a Database reference"
        )
        sql = (
            "UPDATE seeding_messages SET status = ?, updated_at = ? "
            "WHERE status = ? AND thread_id IN (SELECT id FROM seeding_threads WHERE status = ?) "
            "AND NOT EXISTS ("
            "    SELECT 1 FROM collection_tasks WHERE task_type = ? AND status IN (?, ?)"
            ") AND NOT EXISTS ("
            "    SELECT 1 FROM seeding_messages AS other"
            "    WHERE other.thread_id = seeding_messages.thread_id"
            "      AND other.status IN (?, ?)"
            ")"
        )
        params = (
            SeedingMessageStatus.APPROVED.value,
            datetime.now(timezone.utc).isoformat(),
            SeedingMessageStatus.SCHEDULED.value,
            SeedingThreadStatus.SCHEDULED.value,
            CollectionTaskType.SEED_DUE.value,
            CollectionTaskStatus.PENDING.value,
            CollectionTaskStatus.RUNNING.value,
            SeedingMessageStatus.SENDING.value,
            SeedingMessageStatus.SENT.value,
        )
        if conn is not None:
            cur = await conn.execute(sql, params)
        else:
            cur = await self._database.execute_write(sql, params)
        return cur.rowcount or 0

    async def count_by_status(
        self, status: SeedingMessageStatus, *, conn: aiosqlite.Connection | None = None
    ) -> int:
        """Число реплик в статусе (всех тредов); ``conn`` — чтение внутри транзакции вызывающего."""
        sql = "SELECT COUNT(*) AS n FROM seeding_messages WHERE status = ?"
        params = (status.value,)
        if conn is not None:
            cur = await conn.execute(sql, params)
        else:
            cur = await self._db.execute(sql, params)
        row = await cur.fetchone()
        return int(row["n"]) if row else 0

    async def cancel_orphan_chain_task(self, *, conn: aiosqlite.Connection) -> int:
        """Ждущие SEED_DUE без единой scheduled-реплики → cancelled (#2357); вернуть число.

        ``seeding cancel`` последнего scheduled-треда: его задача — уже ничья,
        прогон по ней отправил бы ничего, а строка ждала бы своего срока.
        ``running`` не трогается: прогон в полёте сам найдёт пусто и ничего не
        перевзведёт. Только внутри транзакции вызывающего (``conn``): отмена
        треда и этот вердикт читают друг друга до COMMIT.
        """
        cur = await conn.execute(
            "UPDATE collection_tasks SET status = ?, completed_at = ? "
            "WHERE task_type = ? AND status = ? "
            "AND NOT EXISTS (SELECT 1 FROM seeding_messages WHERE status = ?)",
            (
                CollectionTaskStatus.CANCELLED.value,
                datetime.now(timezone.utc).isoformat(),
                CollectionTaskType.SEED_DUE.value,
                CollectionTaskStatus.PENDING.value,
                SeedingMessageStatus.SCHEDULED.value,
            ),
        )
        return cur.rowcount or 0

    # ---- messages ----------------------------------------------------------

    async def get_message(self, message_id: int) -> SeedingMessage | None:
        cur = await self._db.execute("SELECT * FROM seeding_messages WHERE id = ?", (message_id,))
        row = await cur.fetchone()
        return self._to_message(row) if row else None

    async def list_messages_for_thread(self, thread_id: int) -> list[SeedingMessage]:
        """Реплики треда по возрастанию position (порядок диалога)."""
        cur = await self._db.execute(
            "SELECT * FROM seeding_messages WHERE thread_id = ? ORDER BY position ASC",
            (thread_id,),
        )
        return [self._to_message(row) for row in await cur.fetchall()]

    async def list_due_messages(self, now: datetime, limit: int = 10) -> list[SeedingMessage]:
        """Реплики для публикатора: ``scheduled`` с наступившим ``planned_at``.

        Только выборка (двойная отправка исключается guarded-записью исхода:
        второй потребитель по тому же WHERE-гарду получит 0 строк).
        """
        now_iso = now.astimezone(timezone.utc).isoformat()
        cur = await self._db.execute(
            """
            SELECT * FROM seeding_messages
            WHERE status = ? AND planned_at IS NOT NULL AND planned_at <= ?
            ORDER BY planned_at ASC, id ASC
            LIMIT ?
            """,
            (SeedingMessageStatus.SCHEDULED.value, now_iso, limit),
        )
        return [self._to_message(row) for row in await cur.fetchall()]

    async def set_message_status(
        self,
        message_id: int,
        status: SeedingMessageStatus,
        *,
        error_text: str | None = None,
        tg_message_id: int | None = None,
        sent_at: datetime | None = None,
    ) -> bool:
        """Guarded-переход статуса реплики; ``False`` — нет реплики или переход нелегален.

        Для ``SENT`` обязателен ``tg_message_id`` (факт отправки без id сообщения
        невоспроизводим); ``sent_at`` по умолчанию — сейчас. ``error_text``
        пишется только если передан; при перепланировании (``→ SCHEDULED``)
        без нового текста устаревшая ошибка сбрасывается, при ``failed →
        cancelled`` сохраняется как улика.
        """
        assert self._database is not None, (
            "SeedingRepository.set_message_status requires a Database reference"
        )
        if status is SeedingMessageStatus.SENT and tg_message_id is None:
            raise ValueError("set_message_status(SENT) requires tg_message_id")
        sources = _MESSAGE_SOURCES.get(status)
        if not sources:
            return False
        sets = ["status = ?", "updated_at = ?"]
        params: list[object] = [
            status.value,
            datetime.now(timezone.utc).isoformat(),
        ]
        if status is SeedingMessageStatus.SENT:
            sets.append("sent_at = ?")
            params.append(_iso(sent_at or datetime.now(timezone.utc)))
            sets.append("tg_message_id = ?")
            params.append(tg_message_id)
        if error_text is not None:
            sets.append("error_text = ?")
            params.append(error_text)
        elif status is SeedingMessageStatus.SCHEDULED:
            sets.append("error_text = NULL")
        placeholders = ", ".join("?" for _ in sources)
        params.append(message_id)
        params.extend(s.value for s in sources)
        cur = await self._database.execute_write(
            f"""
            UPDATE seeding_messages
            SET {", ".join(sets)}
            WHERE id = ? AND status IN ({placeholders})
            """,
            tuple(params),
        )
        return (cur.rowcount or 0) > 0

    async def get_message_by_position(self, thread_id: int, position: int) -> SeedingMessage | None:
        cur = await self._db.execute(
            "SELECT * FROM seeding_messages WHERE thread_id = ? AND position = ?",
            (thread_id, position),
        )
        row = await cur.fetchone()
        return self._to_message(row) if row else None

    async def claim_next_due_message(self, now: datetime) -> SeedingMessage | None:
        """Атомарный claim самой ранней due-реплики (#1757): scheduled → sending.

        Один транзакционный блок SELECT+UPDATE…WHERE status='scheduled': гонка
        двух потребителей исключена — второй по тому же гарду получит следующую
        строку или ``None``, повторная отправка невозможна. Реплика без
        ``planned_at`` не берётся; порядок — ``planned_at`` ASC, id ASC
        (диалог идёт по расписанию).
        """
        assert self._database is not None, (
            "SeedingRepository.claim_next_due_message requires a Database reference"
        )
        now_iso = now.astimezone(timezone.utc).isoformat()
        async with self._database.transaction() as conn:
            cur = await conn.execute(
                """
                SELECT id FROM seeding_messages
                WHERE status = ? AND planned_at IS NOT NULL AND planned_at <= ?
                ORDER BY planned_at ASC, id ASC
                LIMIT 1
                """,
                (SeedingMessageStatus.SCHEDULED.value, now_iso),
            )
            row = await cur.fetchone()
            if row is None:
                return None
            cur = await conn.execute(
                """
                UPDATE seeding_messages
                SET status = ?, updated_at = ?
                WHERE id = ? AND status = ? AND planned_at IS NOT NULL AND planned_at <= ?
                RETURNING *
                """,
                (
                    SeedingMessageStatus.SENDING.value,
                    now_iso,
                    row["id"],
                    SeedingMessageStatus.SCHEDULED.value,
                    now_iso,
                ),
            )
            claimed = await cur.fetchone()
        return self._to_message(claimed) if claimed else None

    async def schedule_thread_messages(
        self, thread_id: int, *, conn: aiosqlite.Connection | None = None
    ) -> int:
        """approved → scheduled для всех реплик треда с ``planned_at``; вернуть число.

        ``conn`` — запись внутри открытой транзакции вызывающего (``seeding
        schedule``, #2244: переход статусов и SEED_DUE-задача одной
        транзакцией); COMMIT делает её видимой. Без него — автокоммитный
        ``execute_write``. ``execute_write`` внутри чужой транзакции дедлочил
        бы нереентерабельный write-lock.
        """
        assert self._database is not None, (
            "SeedingRepository.schedule_thread_messages requires a Database reference"
        )
        sql = (
            "UPDATE seeding_messages SET status = ?, updated_at = ? "
            "WHERE thread_id = ? AND status = ? AND planned_at IS NOT NULL"
        )
        params = (
            SeedingMessageStatus.SCHEDULED.value,
            datetime.now(timezone.utc).isoformat(),
            thread_id,
            SeedingMessageStatus.APPROVED.value,
        )
        if conn is not None:
            cur = await conn.execute(sql, params)
        else:
            cur = await self._database.execute_write(sql, params)
        return cur.rowcount or 0

    async def count_account_messages_by_day(
        self, phone: str, *, exclude_thread_id: int | None = None
    ) -> dict[str, int]:
        """Реплики аккаунта по UTC-дням (status in approved/scheduled/sent).

        День = первые 10 символов ISO ``planned_at``/``sent_at`` (UTC при записи).
        ``exclude_thread_id`` исключает тред планируемого сценария — валидатор
        рельсов прибавляет его вклад сам.
        """
        sql = (
            "SELECT COALESCE(substr(planned_at, 1, 10), substr(sent_at, 1, 10)) AS day, "
            "COUNT(*) AS n FROM seeding_messages "
            "WHERE account_phone = ? AND COALESCE(planned_at, sent_at) IS NOT NULL AND status IN (?, ?, ?)"
        )
        params: list[object] = [
            phone,
            SeedingMessageStatus.APPROVED.value,
            SeedingMessageStatus.SCHEDULED.value,
            SeedingMessageStatus.SENT.value,
        ]
        if exclude_thread_id is not None:
            sql += " AND thread_id != ?"
            params.append(exclude_thread_id)
        sql += " GROUP BY day"
        cur = await self._db.execute(sql, tuple(params))
        return {row["day"]: int(row["n"]) for row in await cur.fetchall()}

    async def list_sending_thread_ids(self, *, conn: aiosqlite.Connection | None = None) -> list[int]:
        """id тредов с репликами в ``sending``. Читается до ``fail_stuck_sending``:
        старт закрывает и тред, чьи реплики после этого все терминальны, — тем
        же правилом, что и прогон (#2356). ``conn`` — чтение внутри транзакции
        вызывающего (#2244)."""
        sql = "SELECT DISTINCT thread_id FROM seeding_messages WHERE status = ?"
        if conn is not None:
            cur = await conn.execute(sql, (SeedingMessageStatus.SENDING.value,))
        else:
            cur = await self._db.execute(sql, (SeedingMessageStatus.SENDING.value,))
        return [int(row["thread_id"]) for row in await cur.fetchall()]

    async def fail_stuck_sending(
        self, error_text: str, *, conn: aiosqlite.Connection | None = None
    ) -> int:
        """reconcile старта воркера (#1757): все ``sending`` → ``failed``.

        Воркер умер с RPC в полёте: исход неизвестен, автоматическая повторная
        отправка могла бы задублировать сообщение — реплика честно падает с
        ``error_text``, владелец сверяет чат и перепланирует осознанно.
        ``conn`` — запись внутри транзакции вызывающего (#2244): recovery и
        закрытие тредов одним коммитом (#2357 review).
        """
        assert self._database is not None, (
            "SeedingRepository.fail_stuck_sending requires a Database reference"
        )
        now_iso = datetime.now(timezone.utc).isoformat()
        sql = "UPDATE seeding_messages SET status = ?, updated_at = ?, error_text = ? WHERE status = ?"
        params = (
            SeedingMessageStatus.FAILED.value,
            now_iso,
            error_text,
            SeedingMessageStatus.SENDING.value,
        )
        if conn is not None:
            cur = await conn.execute(sql, params)
        else:
            cur = await self._database.execute_write(sql, params)
        return cur.rowcount or 0

    async def settle_finished_threads(self, *, conn: aiosqlite.Connection | None = None) -> int:
        """Довести до конца треды, чьи реплики все терминальны (#2357 review).

        Прерывание между записью реплики и её треда — recovery старта или
        финальная отправка рана — оставляло тред ``scheduled``/``active`` без
        SENDING-реплик и без задачи: settlement не ретраился никогда, тред
        застревал навсегда. Sweep перечитывает кандидатов и закрывает каждый:
        ``done``, если хоть одна реплика отправлена, ``failed`` — если нет,
        тем же правилом, что и прогон (#2356). Реплики не трогаются — повторной
        отправки не существует; путь durable: следующий старт доводит переходы
        до конца. ``set_thread_status`` здесь не зовётся: его write-lock внутри
        открытой транзакции (#2244) дедлочит — обновления идут через ``conn``.
        Возвращает число закрытых тредов.
        """
        assert self._database is not None, (
            "SeedingRepository.settle_finished_threads requires a Database reference"
        )
        sql = """
            SELECT t.id AS thread_id, t.status AS thread_status,
                   COUNT(m.id) AS total,
                   SUM(CASE WHEN m.status = ? THEN 1 ELSE 0 END) AS sent_cnt,
                   SUM(CASE WHEN m.status IN (?, ?, ?) THEN 1 ELSE 0 END) AS terminal_cnt
            FROM seeding_threads t
            JOIN seeding_messages m ON m.thread_id = t.id
            WHERE t.status IN (?, ?, ?)
            GROUP BY t.id
            HAVING total = terminal_cnt AND total > 0
        """
        params = (
            SeedingMessageStatus.SENT.value,
            SeedingMessageStatus.SENT.value,
            SeedingMessageStatus.FAILED.value,
            SeedingMessageStatus.CANCELLED.value,
            SeedingThreadStatus.DRAFT.value,
            SeedingThreadStatus.SCHEDULED.value,
            SeedingThreadStatus.ACTIVE.value,
        )
        if conn is not None:
            cur = await conn.execute(sql, params)
        else:
            cur = await self._db.execute(sql, params)
        rows = await cur.fetchall()
        settled = 0
        now_iso = datetime.now(timezone.utc).isoformat()
        for row in rows:
            thread_id = int(row["thread_id"])
            target = (
                SeedingThreadStatus.DONE
                if int(row["sent_cnt"]) > 0
                else SeedingThreadStatus.FAILED
            )
            if (
                target is SeedingThreadStatus.DONE
                and row["thread_status"] == SeedingThreadStatus.SCHEDULED.value
            ):
                # ``done`` достижим только из ``active`` (#2356): за один sweep
                # два легальных шага — ``active``, затем ``done``.
                step = (
                    "UPDATE seeding_threads SET status = ?, updated_at = ? "
                    "WHERE id = ? AND status = ?"
                )
                step_params = (
                    SeedingThreadStatus.ACTIVE.value,
                    now_iso,
                    thread_id,
                    SeedingThreadStatus.SCHEDULED.value,
                )
                if conn is not None:
                    await conn.execute(step, step_params)
                else:
                    await self._database.execute_write(step, step_params)
            sources = _THREAD_SOURCES.get(target, frozenset())
            placeholders = ", ".join("?" for _ in sources)
            update = (
                f"UPDATE seeding_threads SET status = ?, updated_at = ? "
                f"WHERE id = ? AND status IN ({placeholders})"
            )
            update_params = (
                target.value,
                now_iso,
                thread_id,
                *(s.value for s in sources),
            )
            if conn is not None:
                cur_set = await conn.execute(update, update_params)
            else:
                cur_set = await self._database.execute_write(update, update_params)
            settled += cur_set.rowcount or 0
        return settled

    async def earliest_scheduled_planned_at(
        self, *, conn: aiosqlite.Connection | None = None
    ) -> datetime | None:
        """Ближайший ``planned_at`` среди scheduled (глобально) — для цепочки SEED_DUE.

        ``conn`` — чтение внутри транзакции вызывающего: отдельный read-коннект
        не видит её незакоммиченные переходы (#2244).
        """
        sql = "SELECT MIN(planned_at) AS next_at FROM seeding_messages WHERE status = ?"
        params = (SeedingMessageStatus.SCHEDULED.value,)
        if conn is not None:
            cur = await conn.execute(sql, params)
        else:
            cur = await self._db.execute(sql, params)
        row = await cur.fetchone()
        return parse_datetime(row["next_at"]) if row and row["next_at"] else None

    # ---- агрегаты ----------------------------------------------------------

    async def get_thread_progress(self, thread_id: int) -> SeedingThreadProgress:
        """sent/total (+failed/cancelled) треда одним GROUP BY по статусам."""
        cur = await self._db.execute(
            """
            SELECT COUNT(*) AS total,
                   COALESCE(SUM(status = ?), 0) AS sent,
                   COALESCE(SUM(status = ?), 0) AS failed,
                   COALESCE(SUM(status = ?), 0) AS cancelled
            FROM seeding_messages
            WHERE thread_id = ?
            """,
            (
                SeedingMessageStatus.SENT.value,
                SeedingMessageStatus.FAILED.value,
                SeedingMessageStatus.CANCELLED.value,
                thread_id,
            ),
        )
        row = await cur.fetchone()
        if row is None:
            return SeedingThreadProgress()
        return SeedingThreadProgress(
            total=int(row["total"]),
            sent=int(row["sent"]),
            failed=int(row["failed"]),
            cancelled=int(row["cancelled"]),
        )
