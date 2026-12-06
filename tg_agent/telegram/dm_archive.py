"""Бэкфилл полной истории личных диалогов в архив `dm_messages` (#1453).

Догон #1428 читает только выше курсора `dm_catchup_cursors`, а слушатель
#1426 видит только живые события — глубокая история диалога обоим недостижима.
Бэкфилл дополняет их. Список диалогов каждый прогон берёт СВЕЖИМ — тем же
движком, что `dialogs refresh` (`pool.get_dialogs_for_phone` с `refresh=True`:
гейт `dialogs_page` на каждую страницу, дозагрузка с курсора, полный снапшот
атомарно перезаписывает `dialog_cache`; решение владельца 2026-09-29 —
«не обходить устаревший кэш, а загружать новый»). Тот же проход прогревает
entity-кэш сессии, поэтому numeric-peer чтение истории ниже резолвится
локально, без вторых запросов. История — страницы через готовый
`read_dialog_history_since` (floodgate-ретрай внутри), каждая страница —
в архив, обе стороны (люди, боты и Saved Messages), идемпотентно по
`UNIQUE(phone, chat_id, message_id)`.

Возобновляемость: курсор — верх прочитанного снизу, `dm_backfill_cursors`
(`DmMessagesRepository.backfill_cursor`), и знает его только бэкфилл: и
убитый посреди прогон, и дочитанный до конца диалог следующий прогон
продолжает от него же — одно чтение, когда ничего нового не пришло. Курсором
не может быть максимум message_id архива: его двигают слушатель, догон и
шлюзовой потребитель, и одна запись слушателя закрывала всю старую историю
(#2044). Инвариант `dm_history` соблюдён: никаких connect/disconnect и
обработчиков на клиенте пула.

ЗАПУСК: только при остановленном воркере. Клиент бэкфилла открывает второй
MTProto-коннект на той же сессии — рядом с живым пулом это «silent brick»
(`tg_agent/telegram/mtproto_watchdog.py`).
"""

from __future__ import annotations

import asyncio
import logging
from datetime import datetime, timezone
from typing import Any

from telethon_floodgate import (
    HandledFloodWaitError,
    TelegramRateLimitedError,
    TelegramRateLimitGate,
)

from tg_agent.models import DmMessage
from tg_agent.parsers import bare_channel_id
from tg_agent.telegram.collector_types import unknown_tl_type_note
from tg_agent.telegram.dm_history import read_dialog_history_since
from tg_agent.telegram.rpc_guard import describe_rpc_failure
from tg_agent.utils.errors import error_text

logger = logging.getLogger(__name__)

# Страница истории на запрос: бэкфилл — разовый дренаж, крупная страница
# экономит запросы; догон остаётся на 200 (#1428).
BACKFILL_PAGE_LIMIT = 500

# Личные диалоги архива: люди, боты и заметки себе (Saved Messages —
# решение владельца 2026-09-29; снимок пишет их с типом "saved").
_BACKFILL_DM_TYPES = ("dm", "bot", "saved")

_GATE_HISTORY_CATEGORY = "history"
_GATE_WAIT_ATTEMPTS = 2


class NotPersonalDialogError(ValueError):
    """Запрошенный id — не личный диалог аккаунта (#2162).

    Группа или канал, в которых аккаунт состоит, либо id, которого нет в его
    списке диалогов. Это неверный запрос, а не прерванный прогон: повтор команды
    прочтёт то же самое, поэтому исключение, а не строка `failed` с `incomplete`.
    """


def _reason(exc: BaseException) -> str:
    """Одна строка причины чтения, которого не было.

    Отказ или пауза несут свой срок — курируемая строка (`describe_rpc_failure`,
    #1828); TL-тип новее схемы telethon — ноту с конструктором; прочее — текст
    или имя класса (`error_text`, #1968). Не трейсбек в консоль (#2058).
    """
    if isinstance(exc, (HandledFloodWaitError, TelegramRateLimitedError)):
        return describe_rpc_failure(exc)
    return unknown_tl_type_note(exc) or error_text(exc)


async def _acquire_history_slot(pool: Any, phone: str) -> float:
    """Слот гейта `history`: ждать, а не отказывать (#1417).

    Идея та же, что у догона (`DmCatchupService._acquire_history_slot`), но
    возврат другой: у догона bool и сон после последнего отказа, здесь последняя
    проба не отлёживается — прогон всё равно останавливается на ней (#2058).
    0.0 — слот взят; иначе — сколько секунд гейт просил подождать на последней
    пробе: насыщенный гейт останавливает прогон, и это срок его повтора.
    """
    gate = getattr(pool, "_rate_limit_gate", None)
    if not isinstance(gate, TelegramRateLimitGate):
        return 0.0  # фейки/незабинженный пул — гейтинг no-op, как в backends
    retry_after = gate.try_acquire(phone, _GATE_HISTORY_CATEGORY)
    for _ in range(_GATE_WAIT_ATTEMPTS - 1):
        if retry_after <= 0:
            return 0.0
        logger.info("dm_archive: history-гейт %s на %.1fs; жду", phone, retry_after)
        await asyncio.sleep(retry_after)
        retry_after = gate.try_acquire(phone, _GATE_HISTORY_CATEGORY)
    return max(retry_after, 0.0)


def _requested_personal_ids(
    snapshot: list[dict[str, Any]], phone: str, chat_ids: set[int] | None
) -> set[int] | None:
    """Голые id запрошенных личных диалогов; `None` — сужения нет (#2162).

    Без проверки сужение оставляло прогон пустым — «dialogs=0, errors=0», код 0 —
    и запрошенный диалог не читался. Чужой id (id, которого нет в свежем снимке,
    либо группа или канал из него) — неверный запрос: `NotPersonalDialogError`
    до первого чтения, один такой id делает неверным весь запрос.
    Снимок хранит голые положительные id, а запрос приходит и в помеченном виде
    (`-100<bare>` у канала, `-<id>` у группы) — нормализация та же, что у
    остальных id-опций пула (`bare_channel_id`), и та же у сужения: что прошло
    проверку, то и читается.
    """
    if chat_ids is None:
        return None
    personal = {
        int(dialog["channel_id"]) for dialog in snapshot if dialog.get("channel_type") in _BACKFILL_DM_TYPES
    }
    requested: set[int] = set()
    for chat_id in sorted(chat_ids):
        bare = bare_channel_id(chat_id)
        if bare in personal:
            requested.add(bare)
            continue
        listed_as = next(
            (dialog.get("channel_type") for dialog in snapshot if int(dialog["channel_id"]) == bare),
            None,
        )
        where = (
            f"it is in the account's dialog list as a {listed_as}"
            if listed_as
            else "the id is not in the account's dialog list (a typo, another account's dialog or a deleted dialog)"
        )
        raise NotPersonalDialogError(f"{chat_id} — not a personal dialog of {phone}: {where}")
    return requested


async def backfill_account(
    pool: Any,
    db: Any,
    phone: str,
    *,
    chat_ids: set[int] | None = None,
    progress: bool = True,
) -> dict[str, Any]:
    """Дочитать полную историю личных диалогов аккаунта в архив.

    Личные диалоги = типы dm/bot/saved свежего снимка
    `get_dialogs_for_phone(include_dm=True, mode="full", refresh=True)` —
    тот же движок, что у `dialogs refresh`: гейт на каждую страницу,
    дозагрузка с курсора, полный снапшот; проход заодно прогревает
    entity-кэш сессии. `chat_ids` сужает прогон до конкретных диалогов —
    только личных: id, которого нет в свежем снимке, либо группа или канал из
    него, — неверный запрос, и прогон падает `NotPersonalDialogError` до
    первого чтения (#2162). Id сравниваются в голом виде: помеченная форма
    `-100<bare>` у канала называет его тип, а не «id нет в списке».
    Прогресс печатается по диалогам (CLI-путь синхронный и долгий).

    Возвращает счётчики прогона. Недочитанность (#2058) — не лог, а строки
    `stats["failed"]` (по одной на диалог, который не дочитан, и на остановку
    прогона) с отметкой `incomplete`: CLI печатает их в stderr и выходит с
    кодом 1. Курсор нечитанного не двигается — повтор команды продолжает с того
    же места.
    """
    session = pool.clients.get(phone)
    client = getattr(session, "raw_client", None)
    auth = getattr(pool, "_auth", None)
    if client is None or auth is None:
        raise RuntimeError(f"dm_archive: нет подключенного клиента для {phone}")

    stats: dict[str, Any] = {"dialogs": 0, "archived": 0, "errors": 0}

    def _fail(line: str) -> None:
        # Ключ `failed` появляется только с причинами: полный прогон возвращает
        # прежнюю форму счётчиков.
        stats.setdefault("failed", []).append(line)
        stats["incomplete"] = True

    # Свежий снимок диалогов. Нетранзиентный флуд/лимит — СТОП, а не «следующий
    # чат»: каждый следующий диалог снова триггерил бы листинг (паттерн бана
    # #1330: 67 прогревов → бан 14.8ч). Прогон возобновляемый — повтор команды.
    if progress:
        print(f"dm_archive: {phone}: обновляю список чатов (свежий снимок)…", flush=True)
    try:
        snapshot = await pool.get_dialogs_for_phone(
            phone, include_dm=True, mode="full", refresh=True
        )
    except Exception as exc:
        # Сбой листинга без живого кэша (деградации пула нет — ре-райз):
        # например TL-конструктор вне схемы telethon (инцидент 07.10.26).
        _fail(f"dm_archive: {phone}: the fresh dialog snapshot was not taken: {_reason(exc)}")
        return stats
    if getattr(snapshot, "partial", False):
        # Неполный список (бюджет/флуд/#1379-деградация со старым кэшем):
        # чтение по нему промолчало бы о ненакрытых чатах — честнее стоп.
        _fail(f"dm_archive: {phone}: the fresh dialog snapshot is partial: no history was read")
        return stats

    requested = _requested_personal_ids(snapshot, phone, chat_ids)
    dialogs = [
        dialog
        for dialog in snapshot
        if dialog.get("channel_type") in _BACKFILL_DM_TYPES
        and (requested is None or int(dialog["channel_id"]) in requested)
    ]
    stats["dialogs"] = len(dialogs)
    for dialog in dialogs:
        chat_id = int(dialog["channel_id"])
        # Курсор выгрузки, а не MAX(message_id) архива: максимум двигает любой
        # писатель, и одна запись слушателя закрывала всю старую историю (#2044).
        cursor = await db.repos.dm_messages.backfill_cursor(phone, chat_id)
        name = dialog.get("title") or str(chat_id)
        pages = 0
        archived_before = stats["archived"]
        while True:
            wait_sec = await _acquire_history_slot(pool, phone)
            if wait_sec:
                # Гейт аккаунта насыщен: диалог остаётся на повторный прогон —
                # курсор не двигался, возобновление вернётся ровно сюда. Срок —
                # последняя проба гейта: этот отказ идёт без исключения (#2058).
                _fail(
                    f"dm_archive: {phone} chat {chat_id} ({name}): the history gate is saturated — "
                    f"stopped here, this and the later dialogs were not read; retry in {int(wait_sec)}s"
                )
                return stats
            try:
                messages = await read_dialog_history_since(
                    client,
                    api_id=auth.api_id,
                    api_hash=auth.api_hash,
                    peer=chat_id,
                    min_id=cursor,
                    limit=BACKFILL_PAGE_LIMIT,
                )
            except Exception as exc:
                # Один непарсящийся диалог (TL-тип новее схемы telethon —
                # инцидент 07.10.26) не убивает бэкфилл остальных; отказ и пауза
                # называют свой срок. Курсор не двигался: повтор вернётся сюда.
                _fail(
                    f"dm_archive: {phone} chat {chat_id} ({name}) was not read to the end: {_reason(exc)}"
                )
                stats["errors"] += 1
                break
            for msg in messages:
                inserted = await db.repos.dm_messages.record(
                    DmMessage(
                        phone=phone,
                        chat_id=chat_id,
                        message_id=msg.id,
                        out=msg.out,
                        text=msg.text,
                        message_date=msg.date,
                        received_at=datetime.now(timezone.utc),
                    )
                )
                if inserted:
                    stats["archived"] += 1  # только новые: повторы бэкфилла не «архив»
            pages += 1
            if messages:
                # Курсор знает только бэкфилл: прерванный и дочитанный диалог
                # продолжается от его же верха — какие бы записи ни сделал слушатель.
                cursor = max(msg.id for msg in messages)
                await db.repos.dm_messages.set_backfill_cursor(phone, chat_id, cursor)
            if len(messages) < BACKFILL_PAGE_LIMIT:
                break
        if progress:
            # Новые сообщения этого диалога — сумма строк равна archived_now
            # сводки; бегущий итог прогона здесь читался как «всего в архиве»
            # и расходился с итоговой строкой (#2058).
            print(
                f"dm_archive: {phone} chat {chat_id} ({name}): "
                f"страниц {pages}, новых сообщений {stats['archived'] - archived_before}",
                flush=True,
            )
    return stats
