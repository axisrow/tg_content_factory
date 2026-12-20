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

Проверка, которая не удалась, — неудача прогона, а не непроверенный монитор
(#2365): причина остаётся на строке монитора и возвращается вызывающему
вместе с ним — `ping run-due` и задача PING_DUE читают её.

В проекте на общем шлюзе сторож (``auto_reply_guard``) решает, может ли проект
отправлять автоматические сообщения в диалоге: ``None`` — может, строка —
почему нет (#2340). Причина отказа остаётся на строке монитора (`ping list`
печатает её) и в одной строке лога; диалог, который никто не застолбил, —
собственный чат аккаунта, и пинг в него уходит. Чтение истории должно ответить
тот диалог, что назван в мониторе: положительный id, под которым кэш диалогов
не знает строки, читается как канал — его сообщения не используются и ничего
не уходит (#2340 review).
"""

from __future__ import annotations

import logging
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

from telethon_floodgate import HandledFloodWaitError, TelegramRateLimitedError

from tg_agent.database.repositories.ping_monitors import PingMonitorRepository
from tg_agent.models import PingMonitor
from tg_agent.services.telegram_actions import TelegramActionService
from tg_agent.services.unconfirmed_send import landed_since
from tg_agent.telegram.rpc_guard import describe_rpc_failure
from tg_agent.telegram.utils import marked_dialog_type
from tg_agent.utils.datetime import normalize_utc
from tg_agent.utils.errors import error_text

logger = logging.getLogger(__name__)

# Шаги затухающей прогрессии ПОСЛЕ базового порога: цикл 1 → +1 день,
# цикл 2 → +7 дней, цикл 3 → +30 дней; далее каждые 30 дней, бессрочно.
_PROGRESSION_DAYS = [1, 7, 30]

# Пинг, ушедший без подтверждённого id (#2063): вердикт даёт история. Одной
# страницы хватает — диалог по определению затихший. Сама сверка —
# `landed_since` (`unconfirmed_send`), общая с черновиками ответов (#2377).
_UNCONFIRMED_LOOKBACK = 50
_UNCONFIRMED_NOTE = (
    "ping send unconfirmed: the answer carried no message id; "
    "the next check reads the history before any retry"
)


@dataclass(frozen=True)
class PingCheckFailure:
    """Монитор, проверка которого подняла исключение (#2365): какой и почему.

    ``error`` — тот текст, что лежит на строке монитора (через ``error_text``:
    исключение без сообщения называется своим классом); ``describe`` — одна
    строка, какую печатают `ping run-due` и задача PING_DUE.
    """

    monitor_id: int
    phone: str
    dialog_id: int
    error: str

    def describe(self) -> str:
        return f"monitor #{self.monitor_id} (phone {self.phone}, dialog {self.dialog_id}): {self.error}"


@dataclass(frozen=True)
class PingRunResult:
    """Что сделал один прогон ``run_due`` (#2365).

    Проверка, поднявшая исключение, — неудача прогона: её читают `ping run-due`
    (сводка и код выхода) и задача PING_DUE (FAILED с причиной), и она никогда
    не считается проверенным монитором. ``checked`` — проверки, дошедшие до конца.
    """

    checked: int = 0
    failures: tuple[PingCheckFailure, ...] = ()

    @property
    def failed(self) -> int:
        return len(self.failures)

    @property
    def total(self) -> int:
        return self.checked + self.failed


def _failure_reason(exc: BaseException) -> str:
    """Причина неудавшейся проверки одной строкой.

    Отказ или пауза несут курируемую строку — какой RPC отказал и срок повтора
    (`describe_rpc_failure`, #1828); прочее — текст или имя класса
    (`error_text`, #1968).
    """
    if isinstance(exc, (HandledFloodWaitError, TelegramRateLimitedError)):
        reason = describe_rpc_failure(exc)
    else:
        reason = error_text(exc)
    return " ".join(reason.split())


def _next_threshold_days(base_days: int, cycle_count: int) -> int:
    """Порог тишины для следующего пинга: базовый N, потом шаги прогрессии.

    Шаг считается ОТ последнего пинга, не от начала тишины: цикл ≥ 3 замирает
    на 30 днях (последний элемент `_PROGRESSION_DAYS`).
    """
    if cycle_count == 0:
        return base_days
    step = _PROGRESSION_DAYS[min(cycle_count - 1, len(_PROGRESSION_DAYS) - 1)]
    return step


class PingMonitorService:
    def __init__(
        self,
        repo: PingMonitorRepository,
        actions: TelegramActionService,
        *,
        auto_reply_guard: Callable[[str, int], Awaitable[str | None]] | None = None,
    ):
        self._repo = repo
        self._actions = actions
        # Gateway projects: ``None`` — this project may send automatic messages in the
        # dialog; a string — why it may not (#2340), kept on the row and logged.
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

    async def run_due(self, *, log_failures: bool = True) -> PingRunResult:
        """Проверить все активные мониторы; вернуть исход прогона (#2365).

        Ошибка на одном мониторе пишется в его `error`, входит в отчёт прогона
        и не прерывает остальные (как в `PhotoAutoUploadService.run_job`).
        """
        monitors = await self._repo.list(active_only=True)
        now = datetime.now(timezone.utc)
        checked = 0
        failures: list[PingCheckFailure] = []
        for monitor in monitors:
            monitor_id = monitor.id or 0
            try:
                await self._check_monitor(monitor, now)
            except Exception as exc:
                reason = _failure_reason(exc)
                # The foreground CLI prints the result itself. Background
                # callers retain the per-monitor diagnostic in their log.
                if log_failures:
                    logger.warning(
                        "Ping monitor check failed: monitor_id=%s phone=%s dialog_id=%s: %s",
                        monitor_id,
                        monitor.phone,
                        monitor.dialog_id,
                        reason,
                    )
                await self._repo.update(monitor_id, error=reason, last_checked_at=now)
                failures.append(PingCheckFailure(monitor_id, monitor.phone, monitor.dialog_id, reason))
                continue
            checked += 1
        return PingRunResult(checked=checked, failures=tuple(failures))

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
        if result.dialog_id != monitor.dialog_id:
            # The read resolved the stored id to another peer (#2340 review): a
            # bare channel id the dialog cache holds no row for reads as the
            # channel, while its form says a personal dialog. The messages are
            # not this monitor's, and the nudge path asks for a user — a user
            # under that number is somebody else.
            refusal = (
                f"the history of dialog {monitor.dialog_id} was read as a "
                f"{result.dialog_type or marked_dialog_type(result.dialog_id)} ({result.dialog_id}), "
                f"not as the personal dialog the monitor names: a ping goes to a user alone; "
                f"`ping delete {monitor_id}` removes the monitor"
            )
            logger.warning("ping %s skipped: %s", monitor_id, refusal)
            await self._repo.update(monitor_id, error=refusal)
            return
        last = messages[-1] if messages else None
        if unconfirmed_since is not None:
            # Прошлый пинг ушёл без id: вердикт даёт только история (#2063).
            landed, ambiguous = landed_since(messages, unconfirmed_since)
            if ambiguous:
                # В окне попытки больше одного нашего исходящего — сверка не
                # назовёт, какой из них пинг. Не подтверждать и не ретраить:
                # флаг остаётся, следующий чек сверится по определившейся
                # истории (#2377 review).
                logger.warning(
                    "Ping monitor #%s: the unconfirmed window holds several outgoing messages; "
                    "the check confirms neither and sends nothing — the flag stays",
                    monitor_id,
                )
                await self._repo.update(monitor_id, last_checked_at=now)
                return
            if landed is not None:
                # Ушёл: состояние «отправлен» по истории. Дальше — обычная
                # проверка: она же увидит ответ контакта, пришедший уже после
                # пинга. Пинг только что был — следующий не положен.
                await self._repo.update(
                    monitor_id,
                    cycle_count=monitor.cycle_count + 1,
                    last_nudge_sent_at=normalize_utc(landed.date),
                    clear_nudge_unconfirmed=True,
                )
                monitor = monitor.model_copy(
                    update={
                        "cycle_count": monitor.cycle_count + 1,
                        "last_nudge_sent_at": normalize_utc(landed.date),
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
        # Shared gateway: another project may own automatic replies in this dialog;
        # the gateway answers who (#1868 — was enforced per operation). The guard
        # words a refusal (#2340): it goes on the row — `ping list` prints it — and
        # into one log line. A personal dialog nobody claimed is not a refusal: it is
        # the account's own chat, and it is pinged.
        if self._auto_reply_guard is not None:
            refusal = await self._auto_reply_guard(monitor.phone, monitor.dialog_id)
            if refusal is not None:
                logger.warning("ping %s skipped: %s", monitor_id, refusal)
                await self._repo.update(monitor_id, error=refusal)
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
