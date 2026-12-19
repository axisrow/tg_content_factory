"""Репозиторий очереди команд Telegram-воркеру (постановка, claim, обновление статуса)."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Any

import aiosqlite

from tg_agent.database.pool import ReadConnection
from tg_agent.database.repositories.task_journal import COMMAND, PHOTO_ITEM, Journal, TaskJournalMixin
from tg_agent.models import PhotoBatchStatus, TelegramCommand, TelegramCommandStatus, photo_batch_status_for
from tg_agent.runtime import wake
from tg_agent.utils.datetime import parse_datetime
from tg_agent.utils.json import safe_json_dumps

#: A photo item a cancelled photo.send_now still owned goes with it: the tick
#: must not send the rest after the operator cancelled the command. The ids of
#: what went out before the cancel stay on the row. No SCHEDULED here: a
#: scheduled post needs the Telegram-side unschedule first (#835/3, #2076) —
#: that is the funnel's precondition, not a bulk UPDATE's. RETURNING names the
#: rows this call cancelled — only they lose their journals and only their
#: batches get re-summed (#2147).
_CANCEL_OWNED_ITEM = """
    UPDATE photo_batch_items
    SET status = ?, completed_at = ?
    WHERE status IN (?, ?, ?)
      AND id IN (
        SELECT json_extract(j.journal, '$.item.ref') FROM task_journals j
        WHERE j.owner_kind = ? AND j.owner_id IN ({ids})
      )
    RETURNING id, batch_id
"""


def _parse_json(raw: str | None) -> dict[str, Any] | None:
    if not raw:
        return None
    try:
        parsed = json.loads(raw)
    except json.JSONDecodeError:
        return None
    return parsed if isinstance(parsed, dict) else None


if TYPE_CHECKING:
    from tg_agent.database.facade import Database


# A command whose one run is one new thing on Telegram: a message in a chat, a channel,
# an invite link. Interrupted before it could store its result, it is not run again — the
# message may already be out, the channel already created, the link already exported, and a
# second run is a second one (#2067, #2301). Everything else is safe to pick up where it
# stopped. `dm.send_reply` decides a re-send at its own draft claim (#1429, `claim_for_send`).
ONCE_ONLY_COMMAND_TYPES = frozenset(
    {"dialogs.send", "dialogs.forward_messages", "dialogs.create_channel", "dialogs.export_invite"}
)
INTERRUPTED_ONCE_ONLY_ERROR = (
    "interrupted before its result was stored; not run again — "
    "the message may already be out, the channel already created or the invite link already exported"
)
INTERRUPTED_ONCE_ONLY_RESULT = {"state": "interrupted", "delivery_state": "uncertain"}

#: The commands whose run keeps a step journal (#2141). What the journal says
#: settles an interrupted run: nothing left — it runs again and happens once;
#: a step that left without an answer — failed, not run again. A row of one of
#: these types that holds no journal was left by the older version and keeps
#: the rule of ``ONCE_ONLY_COMMAND_TYPES``.
STEP_JOURNALED_COMMAND_TYPES = frozenset(
    {
        "dialogs.send",
        "dialogs.forward_messages",
        "dialogs.create_channel",
        "dialogs.export_invite",
        "photo.send_now",
    }
)

_TERMINAL = (TelegramCommandStatus.SUCCEEDED, TelegramCommandStatus.FAILED, TelegramCommandStatus.CANCELLED)


class TelegramCommandsRepository(TaskJournalMixin):
    """Очередь команд Telegram-воркеру (BotFather, отправка, auth и т.п.).

    Web/CLI ставят команды в очередь (`create_command`), воркер атомарно
    забирает их (`claim_next_command`: PENDING → RUNNING под транзакцией) и
    обновляет статус/результат (`update_command`). Поддерживает фильтрацию по
    типу/статусу/телефону и счётчики для панели мониторинга.
    """

    JOURNAL_OWNER = COMMAND
    JOURNAL_TABLE = "telegram_commands"
    JOURNAL_ACTIVE = (TelegramCommandStatus.RUNNING.value,)

    def __init__(
        self,
        db: ReadConnection,
        *,
        database: "Database | None" = None,
    ):
        self._db = db
        self._database = database

    @staticmethod
    def _to_command(row: aiosqlite.Row) -> TelegramCommand:
        return TelegramCommand(
            id=row["id"],
            command_type=row["command_type"],
            payload=_parse_json(row["payload"]) or {},
            status=TelegramCommandStatus(row["status"]),
            requested_by=row["requested_by"],
            created_at=parse_datetime(row["created_at"]),
            started_at=parse_datetime(row["started_at"]),
            run_after=parse_datetime(row["run_after"]),
            finished_at=parse_datetime(row["finished_at"]),
            error=row["error"],
            result_payload=_parse_json(row["result_payload"]),
        )

    @wake.notifies(wake.TELEGRAM_COMMANDS)
    async def create_command(self, command: TelegramCommand) -> int:
        """Поставить команду в очередь воркеру. Возвращает id новой строки."""
        assert self._database is not None, (
            "TelegramCommandsRepository.create_command requires a Database reference"
        )
        cur = await self._database.execute_write(
            """
            INSERT INTO telegram_commands (
                command_type, payload, status, requested_by, run_after, result_payload
            ) VALUES (?, ?, ?, ?, ?, ?)
            """,
            (
                command.command_type,
                safe_json_dumps(command.payload),
                command.status.value,
                command.requested_by,
                command.run_after.astimezone(timezone.utc).isoformat()
                if command.run_after is not None
                else None,
                safe_json_dumps(command.result_payload) if command.result_payload is not None else None,
            ),
        )
        return cur.lastrowid or 0

    async def get_command(self, command_id: int) -> TelegramCommand | None:
        """Прочитать команду по id, либо None если её нет."""
        cur = await self._db.execute(
            "SELECT * FROM telegram_commands WHERE id = ?",
            (command_id,),
        )
        row = await cur.fetchone()
        return self._to_command(row) if row else None

    @staticmethod
    def _filtered_query(
        *,
        command_type: str | None = None,
        status: TelegramCommandStatus | None = None,
        phone: str | None = None,
    ) -> tuple[str, list[Any]]:
        where: list[str] = []
        params: list[Any] = []
        if command_type:
            where.append("command_type = ?")
            params.append(command_type)
        if status is not None:
            where.append("status = ?")
            params.append(status.value)
        if phone:
            where.append("json_extract(payload, '$.phone') = ?")
            params.append(phone)
        clause = f"WHERE {' AND '.join(where)}" if where else ""
        return clause, params

    async def list_commands(
        self,
        *,
        limit: int = 100,
        command_type: str | None = None,
        status: TelegramCommandStatus | None = None,
        phone: str | None = None,
    ) -> list[TelegramCommand]:
        """Список команд (новые сверху) с опциональным фильтром по типу/статусу/телефону."""
        where, params = self._filtered_query(command_type=command_type, status=status, phone=phone)
        cur = await self._db.execute(
            f"SELECT * FROM telegram_commands {where} ORDER BY id DESC LIMIT ?",
            (*params, limit),
        )
        rows = await cur.fetchall()
        return [self._to_command(row) for row in rows]

    async def list_commands_for_jobs_page(
        self,
        *,
        limit: int,
        cursor: tuple[str | None, int] | None = None,
    ) -> tuple[list[TelegramCommand], tuple[str | None, int] | None]:
        """Read one created-at ordered jobs page using an indexed keyset cursor."""
        rows = []
        if cursor is None or cursor[0] is not None:
            where = "WHERE created_at IS NOT NULL"
            params: tuple[Any, ...] = ()
            if cursor is not None:
                where += " AND (created_at, id) < (?, ?)"
                params = cursor
            cur = await self._db.execute(
                f"SELECT * FROM telegram_commands {where} ORDER BY created_at DESC, id DESC LIMIT ?",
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
                f"SELECT * FROM telegram_commands {null_where} ORDER BY id DESC LIMIT ?",
                (*null_params, limit - len(rows)),
            )
            rows.extend(await cur.fetchall())
        next_cursor = (rows[-1]["created_at"], rows[-1]["id"]) if len(rows) == limit else None
        return [self._to_command(row) for row in rows], next_cursor

    async def count_commands(self) -> int:
        """Count all commands for unified read-model pagination."""
        cur = await self._db.execute("SELECT COUNT(*) AS count FROM telegram_commands")
        row = await cur.fetchone()
        return int(row["count"]) if row else 0

    async def count_by_status(
        self,
        *,
        command_type: str | None = None,
        status: TelegramCommandStatus | None = None,
        phone: str | None = None,
    ) -> dict[TelegramCommandStatus, int]:
        """Сколько команд в каждом статусе (под фильтр). Все статусы присутствуют, нулевые — с 0."""
        where, params = self._filtered_query(command_type=command_type, status=status, phone=phone)
        cur = await self._db.execute(
            f"""
            SELECT status, COUNT(*) AS count
            FROM telegram_commands
            {where}
            GROUP BY status
            """,
            tuple(params),
        )
        rows = await cur.fetchall()
        result = {status_value: 0 for status_value in TelegramCommandStatus}
        for row in rows:
            result[TelegramCommandStatus(row["status"])] = int(row["count"] or 0)
        return result

    async def count_result_states(
        self,
        *,
        command_type: str | None = None,
        status: TelegramCommandStatus | None = None,
        phone: str | None = None,
    ) -> dict[str, int]:
        """Распределение по `result_payload.$.state` (под фильтр) — детализация исходов команд.

        Пустые состояния опускаются; ключ — значение `$.state` из JSON-результата.
        """
        where, params = self._filtered_query(command_type=command_type, status=status, phone=phone)
        cur = await self._db.execute(
            f"""
            SELECT COALESCE(json_extract(result_payload, '$.state'), '') AS state, COUNT(*) AS count
            FROM telegram_commands
            {where}
            GROUP BY state
            """,
            tuple(params),
        )
        rows = await cur.fetchall()
        return {str(row["state"]): int(row["count"] or 0) for row in rows if row["state"]}

    async def find_active_by_type(
        self, command_type: str, *, payload: dict[str, Any] | None = None
    ) -> TelegramCommand | None:
        """Return the oldest PENDING/RUNNING command of the given type (and payload, if provided)."""
        cur = await self._db.execute(
            """
            SELECT * FROM telegram_commands
            WHERE command_type = ? AND status IN (?, ?)
            ORDER BY id ASC
            """,
            (
                command_type,
                TelegramCommandStatus.PENDING.value,
                TelegramCommandStatus.RUNNING.value,
            ),
        )
        rows = await cur.fetchall()
        if not rows:
            return None
        if payload is None:
            return self._to_command(rows[0])
        for row in rows:
            row_payload = _parse_json(row["payload"]) or {}
            if row_payload == payload:
                return self._to_command(row)
        return None

    async def cancel_command(self, command_id: int) -> bool:
        """Cancel a single PENDING command.

        Returns True if the row was transitioned PENDING → CANCELLED. RUNNING
        commands are not cancelled here — the dispatcher may already be in the
        middle of a Telegram API call and the row would be overwritten when
        it finishes; cancel from the UI is only safe for not-yet-claimed work.
        """
        assert self._database is not None, (
            "TelegramCommandsRepository.cancel_command requires a Database reference"
        )
        finished_at = datetime.now(timezone.utc).isoformat()
        async with self._database.transaction() as conn:
            cur = await conn.execute(
                """
                UPDATE telegram_commands
                SET status = ?, finished_at = ?, run_after = NULL
                WHERE id = ? AND status = ?
                """,
                (
                    TelegramCommandStatus.CANCELLED.value,
                    finished_at,
                    command_id,
                    TelegramCommandStatus.PENDING.value,
                ),
            )
            if not cur.rowcount:
                return False
            await self._cancel_owned_items(conn, [command_id])
            await self._write_journal(conn, command_id, None)  # a cancelled command carries no journal
            return True

    async def _cancel_owned_items(self, conn: aiosqlite.Connection, command_ids: list[int]) -> None:
        """The photo items these commands own by their journal's ``item`` step are
        cancelled here, before the journals go — a pending ``photo.send_now``
        can hold a live item while it waits for another run's, and the due tick
        would send its rest after the cancel (#2036's shape; the review of 2211).

        The funnel's rules hold: only the rows this call cancelled lose their
        journals — a failed item keeps its record of what got no answer — and
        each cancelled item's batch is re-summed (#837/11), or a cancelled item
        would leave a phantom ``running`` batch behind."""
        if not command_ids:
            return
        marks = ",".join("?" * len(command_ids))
        now = datetime.now(timezone.utc).isoformat()
        cur = await conn.execute(
            _CANCEL_OWNED_ITEM.format(ids=marks),
            (
                PhotoBatchStatus.CANCELLED.value,
                now,
                PhotoBatchStatus.HELD.value,
                PhotoBatchStatus.PENDING.value,
                PhotoBatchStatus.RUNNING.value,
                COMMAND,
                *command_ids,
            ),
        )
        cancelled = await cur.fetchall()
        batch_ids: set[int] = set()
        for row in cancelled:
            await self._write_journal(conn, row["id"], None, owner=PHOTO_ITEM)
            if row["batch_id"] is not None:
                batch_ids.add(row["batch_id"])
        for batch_id in batch_ids:
            items = await conn.execute(
                "SELECT status FROM photo_batch_items WHERE batch_id = ?",
                (batch_id,),
            )
            status = photo_batch_status_for(row["status"] for row in await items.fetchall())
            await conn.execute(
                "UPDATE photo_batches SET status = ?, last_run_at = ? WHERE id = ?",
                (status.value, now, batch_id),
            )

    async def cancel_pending_commands(
        self,
        *,
        command_type: str | None = None,
        phone: str | None = None,
        payload: dict[str, Any] | None = None,
    ) -> int:
        """Bulk-cancel PENDING commands matching the filters. Returns count.

        ``payload`` narrows to commands whose payload equals the given fields.
        """
        assert self._database is not None, (
            "TelegramCommandsRepository.cancel_pending_commands requires a Database reference"
        )
        finished_at = datetime.now(timezone.utc).isoformat()
        where = ["status = ?"]
        params: list[Any] = [TelegramCommandStatus.PENDING.value]
        if command_type:
            where.append("command_type = ?")
            params.append(command_type)
        if phone:
            where.append("json_extract(payload, '$.phone') = ?")
            params.append(phone)
        for field, value in (payload or {}).items():
            where.append("json_extract(payload, '$.' || ?) = ?")
            params.extend((field, value))
        sql = (
            "UPDATE telegram_commands "
            "SET status = ?, finished_at = ?, run_after = NULL "
            f"WHERE {' AND '.join(where)}"
        )
        async with self._database.transaction() as conn:
            cur = await conn.execute(
                sql,
                (
                    TelegramCommandStatus.CANCELLED.value,
                    finished_at,
                    *params,
                ),
            )
            cancelled = await conn.execute(
                # the rows this call cancelled (same stamp)
                "SELECT id FROM telegram_commands WHERE status = ? AND finished_at = ?",
                (TelegramCommandStatus.CANCELLED.value, finished_at),
            )
            ids = [row["id"] for row in await cancelled.fetchall()]
            await self._cancel_owned_items(conn, ids)
            await conn.execute(
                # the journals of the rows this call cancelled (same stamp)
                "DELETE FROM task_journals WHERE owner_kind = ? AND owner_id IN "
                "(SELECT id FROM telegram_commands WHERE status = ? AND finished_at = ?)",
                (COMMAND, TelegramCommandStatus.CANCELLED.value, finished_at),
            )
        return cur.rowcount or 0

    async def reset_running_on_startup(self) -> int:
        """Move RUNNING commands back to PENDING on worker startup.

        Commands can be left in RUNNING if the worker was killed mid-dispatch
        (asyncio.CancelledError re-raise, SIGTERM, etc). Without this reset
        they would stay claimed forever, since claim_next_command only picks
        PENDING rows.

        A once-only command is failed instead of requeued: the worker stopped
        between the command and its result, and a second run would do it twice
        (#2067). A run that keeps a step journal is settled by what it says
        (#2141): a step that left without an answer is unknown — failed, not
        run again — and a run nothing left runs again. Returns how many RUNNING
        rows were settled.
        """
        assert self._database is not None, (
            "TelegramCommandsRepository.reset_running_on_startup requires a Database reference"
        )
        finished_at = datetime.now(timezone.utc).isoformat()
        no_journal = (
            "AND NOT EXISTS (SELECT 1 FROM task_journals j "
            "WHERE j.owner_kind = ? AND j.owner_id = telegram_commands.id)"
        )
        async with self._database.transaction() as conn:
            journaled = await conn.execute(
                "SELECT j.owner_id, j.journal FROM task_journals j WHERE j.owner_kind = ? AND EXISTS "
                "(SELECT 1 FROM telegram_commands t WHERE t.id = j.owner_id AND t.status = ?)",
                (COMMAND, TelegramCommandStatus.RUNNING.value),
            )
            settled = [
                (row["owner_id"], Journal.load(row["journal"]).unsettled()) for row in await journaled.fetchall()
            ]
            unknown = [
                (
                    TelegramCommandStatus.FAILED.value,
                    INTERRUPTED_ONCE_ONLY_ERROR,
                    safe_json_dumps(INTERRUPTED_ONCE_ONLY_RESULT),
                    finished_at,
                    owner_id,
                )
                for owner_id, unsettled in settled
                if unsettled
            ]
            if unknown:
                await conn.executemany(
                    "UPDATE telegram_commands SET status = ?, error = ?, result_payload = ?, finished_at = ?, "
                    "run_after = NULL WHERE id = ?",
                    unknown,
                )
            await conn.executemany(
                "UPDATE telegram_commands SET status = ?, started_at = NULL WHERE id = ?",
                [(TelegramCommandStatus.PENDING.value, owner_id) for owner_id, unsettled in settled if not unsettled],
            )
            failed = await conn.execute(
                f"""
                UPDATE telegram_commands
                SET status = ?, error = ?, result_payload = ?, finished_at = ?, run_after = NULL
                WHERE status = ? AND command_type IN ({','.join('?' * len(ONCE_ONLY_COMMAND_TYPES))})
                  {no_journal}
                """,
                (
                    TelegramCommandStatus.FAILED.value,
                    INTERRUPTED_ONCE_ONLY_ERROR,
                    safe_json_dumps(INTERRUPTED_ONCE_ONLY_RESULT),
                    finished_at,
                    TelegramCommandStatus.RUNNING.value,
                    *sorted(ONCE_ONLY_COMMAND_TYPES),
                    COMMAND,
                ),
            )
            requeued = await conn.execute(
                f"""
                UPDATE telegram_commands
                SET status = ?, started_at = NULL
                WHERE status = ? {no_journal}
                """,
                (TelegramCommandStatus.PENDING.value, TelegramCommandStatus.RUNNING.value, COMMAND),
            )
            return len(settled) + (failed.rowcount or 0) + (requeued.rowcount or 0)

    async def requeue_running_dialogs_on_startup(self) -> int:
        """Requeue interrupted idempotent dialogs delete/leave commands."""
        assert self._database is not None, (
            "TelegramCommandsRepository.requeue_running_dialogs_on_startup requires a Database reference"
        )
        cur = await self._database.execute_write(
            """
            UPDATE telegram_commands
            SET status = ?, started_at = NULL
            WHERE status = ? AND command_type IN (?, ?)
            """,
            (
                TelegramCommandStatus.PENDING.value,
                TelegramCommandStatus.RUNNING.value,
                "dialogs.delete",
                "dialogs.leave",
            ),
        )
        return cur.rowcount or 0

    async def claim_next_command(self) -> TelegramCommand | None:
        """Атомарно забрать следующую готовую команду: PENDING → RUNNING.

        Под транзакцией выбирает старейшую PENDING-строку, у которой `run_after`
        не в будущем, и помечает её RUNNING со `started_at`, чтобы два воркера не
        взяли одну команду. Возвращает обновлённую команду либо None, если очередь
        пуста.

        Порядок — по поступлению: среди готовых строк первой идёт самая старая,
        с отложенным повтором или без него. Сортировка по `run_after` ставила
        строки без него впереди любой наступившей даты, и поток новых команд
        отодвигал готовый повтор без границы (#2082).

        Захват команды из ``STEP_JOURNALED_COMMAND_TYPES`` заводит её журнал
        шагов, если у строки его ещё нет: пустой журнал у RUNNING-строки значит
        «ещё ничего не ушло», а журнал, который строка уже держит, захват не трогает.
        """
        assert self._database is not None, (
            "TelegramCommandsRepository.claim_next_command requires a Database reference"
        )
        now = datetime.now(timezone.utc).isoformat()
        claimed_id: int | None = None
        async with self._database.transaction() as conn:
            cur = await conn.execute(
                """
                SELECT * FROM telegram_commands
                WHERE status = ?
                  AND (run_after IS NULL OR run_after <= ?)
                ORDER BY id ASC
                LIMIT 1
                """,
                (TelegramCommandStatus.PENDING.value, now),
            )
            row = await cur.fetchone()
            if row is None:
                return None
            await conn.execute(
                """
                UPDATE telegram_commands
                SET status = ?, started_at = ?
                WHERE id = ? AND status = ?
                """,
                (
                    TelegramCommandStatus.RUNNING.value,
                    now,
                    row["id"],
                    TelegramCommandStatus.PENDING.value,
                ),
            )
            if row["command_type"] in STEP_JOURNALED_COMMAND_TYPES:
                # The run follows the contract: an empty journal says nothing has left.
                # A journal the row already holds stays — a step that left without an
                # answer must survive the claim to be refused by the handler.
                await self._write_journal(conn, row["id"], Journal(), keep=True)
            claimed_id = row["id"]
        return await self.get_command(claimed_id) if claimed_id is not None else None

    async def update_command(
        self,
        command_id: int,
        *,
        status: TelegramCommandStatus,
        error: str | None = None,
        result_payload: dict[str, Any] | None = None,
        payload: dict[str, Any] | None = None,
        run_after: datetime | None = None,
    ) -> None:
        """Обновить статус команды и сопутствующие поля.

        Терминальные статусы (SUCCEEDED/FAILED/CANCELLED) проставляют `finished_at`.
        Возврат в PENDING (повторная постановка) сбрасывает started_at/finished_at,
        чтобы ретрай показывал свежий запуск, а не прерванную попытку. `result_payload`
        и `finished_at` пишутся через COALESCE — терминальный апдейт без свежего payload
        сохраняет прежнюю диагностику, а не затирает её в NULL (audit #835/15).

        Чистый конец (без ошибки) уносит журнал шагов той же транзакцией; строка,
        окончившаяся с ошибкой, держит его как запись о том, что подтверждено (#2141).
        """
        assert self._database is not None, (
            "TelegramCommandsRepository.update_command requires a Database reference"
        )
        finished_at = None
        if status in {
            TelegramCommandStatus.SUCCEEDED,
            TelegramCommandStatus.FAILED,
            TelegramCommandStatus.CANCELLED,
        }:
            finished_at = datetime.now(timezone.utc).isoformat()
        payload_json = safe_json_dumps(payload) if payload is not None else None
        run_after_iso = run_after.astimezone(timezone.utc).isoformat() if run_after is not None else None
        if status == TelegramCommandStatus.PENDING:
            # Reset started_at when re-queueing so a retried command shows
            # a fresh run timestamp rather than the interrupted attempt's.
            sets = [
                "status = ?",
                "error = ?",
                "result_payload = ?",
                "run_after = ?",
                "started_at = NULL",
                "finished_at = NULL",
            ]
            params: list[Any] = [
                status.value,
                error,
                safe_json_dumps(result_payload) if result_payload is not None else None,
                run_after_iso,
            ]
        else:
            sets = [
                "status = ?",
                "error = ?",
                # COALESCE so a terminal update without a fresh payload (e.g. a
                # FAILED retry) preserves earlier diagnostics instead of wiping
                # them to NULL (audit #835/15) — mirrors the payload/run_after guards.
                "result_payload = COALESCE(?, result_payload)",
                "run_after = NULL",
                "finished_at = COALESCE(?, finished_at)",
            ]
            params = [
                status.value,
                error,
                safe_json_dumps(result_payload) if result_payload is not None else None,
                finished_at,
            ]
        if payload_json is not None:
            sets.append("payload = ?")
            params.append(payload_json)
        params.append(command_id)
        sql = f"UPDATE telegram_commands SET {', '.join(sets)} WHERE id = ?"
        if status in _TERMINAL and not error:
            async with self._database.transaction() as conn:
                await conn.execute(sql, tuple(params))
                await self._write_journal(conn, command_id, None)
            return
        await self._database.execute_write(sql, tuple(params))
