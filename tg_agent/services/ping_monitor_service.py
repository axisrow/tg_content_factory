"""Дружеский пинг затихшим DM-контактам (issue #1415, MVP).

`PingMonitorService` проверяет активные мониторы и, если последнее сообщение в
диалоге — моё и оно старше порога, шлёт контакт `nudge_text` с затухающей
прогрессией повторов (+1 день, +7, +30, далее каждые 30). Ответ контакта
(последнее сообщение — не моё) сбрасывает прогрессию в 0, мониторинг
продолжается. Пинг, на который транспорт не вернул id сообщения, не считается
ни отправленным, ни неудачей: следующая проверка сверяет историю и лишь потом
решает, повторять ли (#2063). История читается живьём через `TelegramActionService.read_history`
(тот же путь, что `dialogs read`; второе MTProto-соединение не открывается —
см. `tg_agent/telegram/dm_history.py`).

Сервис не зависит от scheduler/CLI-обвязки — только репозиторий БД + действия
Telegram; задуман для переноса в будущий пакет tg_messenger как есть.
"""

from __future__ import annotations

import logging
from collections.abc import Awaitable, Callable
from datetime import datetime, timedelta, timezone

from tg_agent.database.repositories.ping_monitors import PingMonitorRepository
from tg_agent.models import DialogMessage, PingMonitor
from tg_agent.services.telegram_actions import TelegramActionService
from tg_agent.utils.datetime import normalize_utc
from tg_agent.utils.errors import error_text

logger = logging.getLogger(__name__)

# Шаги затухающей прогрессии ПОСЛЕ базового порога: цикл 1 → +1 день,
# цикл 2 → +7 дней, цикл 3 → +30 дней; далее каждые 30 дней, бессрочно.
_PROGRESSION_DAYS = [1, 7, 30]

# Пинг, ушедший без подтверждённого id (#2063): вердикт даёт история. Одной
# страницы хватает — диалог по определению затихший. Отметка попытки ставится
# по нашим часам, а сообщение датирует сервер: запас покрывает расхождение.
_UNCONFIRMED_LOOKBACK = 50
_UNCONFIRMED_CLOCK_SLACK_SEC = 60
_UNCONFIRMED_NOTE = (
    "ping send unconfirmed: the answer carried no message id; "
    "the next check reads the history before any retry"
)


def _next_threshold_days(base_days: int, cycle_count: int) -> int:
    """Порог тишины для следующего пинга: базовый N, потом шаги прогрессии.

    Шаг считается ОТ последнего пинга, не от начала тишины: цикл ≥ 3 замирает
    на 30 днях (последний элемент `_PROGRESSION_DAYS`).
    """
    if cycle_count == 0:
        return base_days
    step = _PROGRESSION_DAYS[min(cycle_count - 1, len(_PROGRESSION_DAYS) - 1)]
    return step


def _landed_nudge(messages: list[DialogMessage], since: datetime) -> datetime | None:
    """Когда наша сторона писала в диалоге не раньше попытки ``since``.

    ``None`` — не писала. Пинг без id считается ушедшим, если после попытки в
    истории появилось моё сообщение: в затихшем 1:1 сразу после отправки пинга
    писать с нашей стороны можем только мы. Текст не сверяется: Markdown пинга в
    истории выглядит иначе, чем `nudge_text`.
    """
    floor = since - timedelta(seconds=_UNCONFIRMED_CLOCK_SLACK_SEC)
    return max(
        (normalize_utc(m.date) for m in messages if m.out and normalize_utc(m.date) >= floor),
        default=None,
    )


class PingMonitorService:
    def __init__(
        self,
        repo: PingMonitorRepository,
        actions: TelegramActionService,
        *,
        auto_reply_guard: Callable[[str, int], Awaitable[bool]] | None = None,
    ):
        self._repo = repo
        self._actions = actions
        # Gateway projects: may this project send automatic messages in a dialog?
        self._auto_reply_guard = auto_reply_guard

    async def create_monitor(self, monitor: PingMonitor) -> int:
        return await self._repo.create(monitor)

    async def get_monitor(self, monitor_id: int) -> PingMonitor | None:
        return await self._repo.get(monitor_id)

    async def list_monitors(self, active_only: bool = False) -> list[PingMonitor]:
        return await self._repo.list(active_only)

    async def update_monitor(self, monitor_id: int, **fields) -> None:
        """Частично обновить монитор; kwargs — как `PingMonitorRepository.update`."""
        await self._repo.update(monitor_id, **fields)

    async def delete_monitor(self, monitor_id: int) -> None:
        await self._repo.delete(monitor_id)

    async def run_due(self) -> int:
        """Проверить все активные мониторы; вернуть число проверенных.

        Ошибка на одном мониторе пишется в его `error` и не прерывает остальные
        (как в `PhotoAutoUploadService.run_job`).
        """
        monitors = await self._repo.list(active_only=True)
        now = datetime.now(timezone.utc)
        checked = 0
        for monitor in monitors:
            try:
                await self._check_monitor(monitor, now)
            except Exception as exc:
                logger.exception(
                    "Ping monitor check failed: monitor_id=%s phone=%s dialog_id=%s",
                    monitor.id,
                    monitor.phone,
                    monitor.dialog_id,
                )
                await self._repo.update(
                    monitor.id or 0, error=error_text(exc), last_checked_at=now
                )
                continue
            checked += 1
        return checked

    async def _check_monitor(self, monitor: PingMonitor, now: datetime) -> None:
        monitor_id = monitor.id or 0
        unconfirmed_since = normalize_utc(monitor.nudge_unconfirmed_at)
        result = await self._actions.read_history(
            phone=monitor.phone,
            chat_id=monitor.dialog_id,
            # Одно сообщение — или страница, когда отправка ждёт вердикта (#2063).
            limit=_UNCONFIRMED_LOOKBACK if unconfirmed_since is not None else 1,
        )
        messages = result.messages
        last = messages[-1] if messages else None
        if unconfirmed_since is not None:
            # Прошлый пинг ушёл без id: вердикт даёт только история (#2063).
            landed = _landed_nudge(messages, unconfirmed_since)
            if landed is not None:
                # Ушёл: состояние «отправлен» по истории. Дальше — обычная
                # проверка: она же увидит ответ контакта, пришедший уже после
                # пинга. Пинг только что был — следующий не положен.
                await self._repo.update(
                    monitor_id,
                    cycle_count=monitor.cycle_count + 1,
                    last_nudge_sent_at=landed,
                    clear_nudge_unconfirmed=True,
                )
                monitor = monitor.model_copy(
                    update={
                        "cycle_count": monitor.cycle_count + 1,
                        "last_nudge_sent_at": landed,
                    }
                )
            else:
                # Не ушёл: проверка ниже отправляет его — единственный повтор.
                await self._repo.update(monitor_id, clear_nudge_unconfirmed=True)
        if last is None:
            await self._repo.update(monitor_id, last_checked_at=now, error="")
            return
        last_date = normalize_utc(last.date)
        if not last.out:
            # Контакт ответил: прогрессия сбрасывается, следующая тишина снова
            # стартует с базового порога N. Пинг не шлём, мониторинг продолжается.
            await self._repo.update(
                monitor_id,
                cycle_count=0,
                last_incoming_message_at=last_date,
                last_checked_at=now,
                error="",
            )
            return
        await self._repo.update(
            monitor_id,
            last_outgoing_message_at=last_date,
            last_checked_at=now,
            error="",
        )
        # Отсчёт от последнего события исходящей стороны: свежая дата моего
        # сообщения или метка прошлого пинга (защита от гонки с кэшем истории).
        anchor_candidates = [last_date, normalize_utc(monitor.last_nudge_sent_at)]
        anchor = max(d for d in anchor_candidates if d is not None)
        threshold = _next_threshold_days(monitor.silence_threshold_days, monitor.cycle_count)
        if anchor + timedelta(days=threshold) > now:
            return
        # Shared gateway: another project may own automatic replies in this
        # dialog; the gateway answers who (#1868 — was enforced per operation).
        if self._auto_reply_guard is not None and not await self._auto_reply_guard(
            monitor.phone, monitor.dialog_id
        ):
            logger.info("ping %s skipped: another project owns automatic replies in this dialog", monitor_id)
            return
        sent = await self._actions.send_message(
            phone=monitor.phone,
            recipient=monitor.dialog_id,
            text=monitor.nudge_text,
            is_user=True,  # DM-диалог: не пробовать канал первым (#1830)
            source="ping",
            ref=str(monitor_id),
        )
        if getattr(sent, "message_id", None) is None:
            # Транспорт ответил без id: ни отправлено, ни неудача (#2063). Отметка
            # стоит отдельно от состояния «отправлен»; слепого повтора нет.
            await self._repo.update(
                monitor_id, nudge_unconfirmed_at=now, error=_UNCONFIRMED_NOTE
            )
            return
        await self._repo.update(
            monitor_id, cycle_count=monitor.cycle_count + 1, last_nudge_sent_at=now
        )
