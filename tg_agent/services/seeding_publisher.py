"""Публикатор посевных диалогов (#1757, эпик #1751).

SEED_DUE-ран (#1757): воркер атомарно захватывает due-реплики
(``scheduled`` + ``planned_at <= now`` → ``sending``, claim-гард в
репозитории), отправляет от аккаунта реплики через общий send-механизм
(``TelegramActionService.send_message``, reply-цепочка по ``tg_message_id``
предыдущей реплики) и пишет исход guarded-переходом (``sent`` + id/``failed``
+ error). Повторный due-прогон не может задублировать: отправленная реплика
не в ``scheduled``, отправка без ``tg_message_id`` невоспроизводима.

Рельсы безопасности — ``validate_schedule_rails``, этап ``seeding schedule``
(CLI отклоняет сам, не надеясь на композер): аккаунты персон — активные
аккаунты проекта (#2339), запрет ссылок, минимальный зазор между аккаунтами,
дневной лимит реплик на аккаунт, тихие часы чата (выученный профиль, как в
композере #1756).

Автоматизации планировщика НЕТ: SEED_DUE ставится только явными действиями
владельца (``seeding schedule``) или resume-цепочкой уже апрувнутого
расписания (``_enqueue_next_run`` / reconcile старта воркера). Manual-first
до 2–3 чистых прогонов.
"""

from __future__ import annotations

import logging
from collections.abc import Iterable
from datetime import datetime, timedelta, timezone
from typing import TYPE_CHECKING, Any, NamedTuple

from tg_agent.models import (
    CollectionTaskType,
    SeedingMessage,
    SeedingMessageStatus,
    SeedingThreadStatus,
)
from tg_agent.services.seeding_composer import (
    CROSS_PERSONA_MIN_GAP_SECONDS,
    LINK_RE,
    ChatStatistics,
    chat_registered,
    compute_chat_statistics,
    load_chat_messages,
)
from tg_agent.services.telegram_actions import TelegramActionClientUnavailableError
from tg_agent.utils.errors import error_text

if TYPE_CHECKING:
    from tg_agent.database.facade import Database

logger = logging.getLogger(__name__)

#: Дневной лимит реплик на аккаунт по UTC-дням (все треды суммарно).
#: Эпик #1751: аккаунты посева тем же пулом собирают каналы — только
#: консервативные ставки. Публичное имя: тесты пинят значение.
PER_ACCOUNT_DAILY_LIMIT = 12

#: Допуск past-рельса: planned_at старше этого от текущего момента отклоняется.
#: Просроченный префикс SEED_DUE отправил бы залпом (зазор = RPC-латентность),
#: поэтому запоздавший schedule требует пере-create с будущим --start-at.
PAST_SCHEDULE_TOLERANCE_SECONDS = 300

#: Горизонт ``--start-at`` (#2368): старт дальше этого от текущего момента отклоняется
#: там же, где и старт старше past-допуса, — композером (``validate``/``add``), а не
#: лишь рельсами ``schedule``. Публичное имя: тесты пинят значение.
START_AT_MAX_AHEAD_DAYS = 30

#: Потолок зазора догона (#2357). Воркер, вернувшийся после planned_at, шлёт
#: по одной реплике за прогон и вооружает следующий на плановый зазор — не
#: меньше CROSS_PERSONA_MIN_GAP_SECONDS и не больше этого потолка: трёхчасовая
#: пауза сценария не держит хвост три часа, а залпа не бывает. Публичное имя:
#: тесты пинят значение.
CATCH_UP_MAX_GAP_SECONDS = 600

#: Потолок claims за один SEED_DUE-ран. С #2357 один прогон — одна реплика: долг
#: разбирают прогоны, вооружённые на зазор, а не цикл; предел остаётся верхней
#: границей параметра.
_RUN_CLAIM_LIMIT = 50

#: Персистентный пол отправки догона (#2357): setting держит самый ранний момент,
#: когда хвост можно отправлять. Зазор пейсировки жил только в ``run_after``
#: цепочечной задачи — рестарт воркера в зазоре ставил дубль «due now» мимо
#: правильно отложенной задачи, и второй pending SEED_DUE обходил зазор. Пол
#: переживает процесс: пишется вместе с отложенной задачей, читается в claim
#: рана, reconcile вооружает на него же.
SEND_FLOOR_SETTING = "seeding_send_not_before"

_RESTART_ERROR_TEXT = (
    "воркер перезапущен во время отправки; исход RPC неизвестен — "
    "сверь чат вручную и перепланируй осознанно"
)

#: Исходы реплики, после которых она уже не отправится сама. Тред, все реплики
#: которого здесь, закрывается (#2356): ``done`` при одной отправленной, иначе
#: ``failed``.
_TERMINAL_MESSAGE_STATUSES = frozenset({
    SeedingMessageStatus.SENT,
    SeedingMessageStatus.FAILED,
    SeedingMessageStatus.CANCELLED,
})


class PersonaAccounts(NamedTuple):
    """Вердикт гейта аккаунтов персон (#2339)."""

    #: По строке на персону, чей номер не отправит реплику; пусто — отправит каждая.
    unsendable: list[str]
    #: Активные аккаунты проекта — то, что подключает пул и чем отправляет воркер.
    active_phones: list[str]


#: Совет при выключенном аккаунте. В проекте на шлюзе у аккаунта два переключателя (#2242), и
#: ``account toggle`` переворачивает только проектный — под выключенным общим он выключил бы и
#: проектный. Поэтому совет ведёт к ``account list``: проектный включает владелец, общий —
#: администратор шлюза; в проекте без шлюза колонок Project и Shared нет.
_SWITCHED_OFF_ADVICE = (
    "(Active=No; сверь account list: Project=No — включи: account toggle, он переворачивает "
    "только проектный переключатель; Shared=No — аккаунт выключен общим переключателем шлюза, "
    "его включает администратор: gateway account enable --shared; без колонок Project и Shared "
    "— включи: account toggle)"
)


async def check_persona_accounts(
    db: "Database", personas: Iterable[tuple[str, str]]
) -> PersonaAccounts:
    """Каждая персона — на активном аккаунте этого проекта? (#2339)

    ``personas`` — пары «имя, номер». Публикатор отправляет реплику от аккаунта
    её персоны, и пул подключает активные строки ``accounts``. Номер вне их —
    персона композера до сопоставления с реальным аккаунтом посева, или аккаунт
    проекта, записанный без «+» — не отправит ничего, а узнаётся это было лишь
    в воркере: реплика падала в своё плановое время с «client unavailable».
    Строка отказа называет номер; аккаунт проекта, отличающийся лишь «+», —
    тоже, чтобы номер записали так, как его хранит ``account list``. Строка
    выключенного аккаунта советует по переключателям (``_SWITCHED_OFF_ADVICE``).
    """
    accounts = await db.repos.accounts.get_account_summaries()
    by_phone = {account.phone: account for account in accounts}
    unsendable: list[str] = []
    for name, phone in sorted(set(personas)):
        account = by_phone.get(phone)
        if account is None:
            line = f"аккаунт {phone} ({name}) — не аккаунт этого проекта"
            twin = next(
                (
                    known
                    for known in sorted(by_phone)
                    if known != phone and known.lstrip("+") == phone.lstrip("+")
                ),
                None,
            )
            if twin is not None:
                line += f"; в проекте есть {twin} — пиши номер так, как его хранит account list"
            unsendable.append(line)
        elif not account.is_active:
            unsendable.append(
                f"аккаунт {phone} ({name}) — аккаунт проекта выключен {_SWITCHED_OFF_ADVICE}"
            )
    return PersonaAccounts(
        unsendable, sorted(account.phone for account in accounts if account.is_active)
    )


def describe_project_accounts(active_phones: list[str]) -> str:
    """Строка об аккаунтах проекта в отказе гейта аккаунтов (#2339)."""
    if active_phones:
        return f"аккаунты проекта: {', '.join(active_phones)}"
    return "аккаунты проекта: нет (account add)"


async def thread_account_violations(db: "Database", thread_id: int) -> list[str]:
    """Строки отказа по аккаунтам approved-реплик треда (#2339); пусто — отправит каждая.

    Судья расписания в двух местах: первая рельса и — ещё раз — транзакция самой
    постановки. Рельсы идут до дневных счётчиков и загрузки истории чата, и за это
    время другой CLI мог выключить аккаунт или удалить его: под ``BEGIN IMMEDIATE``
    записи решение читается заново, и отказ откатывает постановку целиком.
    """
    messages = await db.repos.seeding.list_messages_for_thread(thread_id)
    accounts = await check_persona_accounts(
        db,
        [
            (m.persona_name, m.account_phone)
            for m in messages
            if m.status is SeedingMessageStatus.APPROVED
        ],
    )
    if not accounts.unsendable:
        return []
    return [*accounts.unsendable, describe_project_accounts(accounts.active_phones)]


def _utc(value: datetime) -> datetime:
    """Наивное время — UTC: так ``--start-at`` читает CLI, а даты — композер."""
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def start_at_window_violation(start_at: datetime, *, now: datetime | None = None) -> str | None:
    """Окно ``--start-at`` (#2368) — общий рельс ``validate`` и ``add``; ``None`` = внутри окна.

    ``_parse_start_at`` принимал любой ISO-datetime, и старт в 2020 или в 2099 отвечал
    «Scenario OK.»: время проверялось лишь тихими часами и каденсом, а past-рельс — на
    ``schedule``, после того как ``add`` и ``approve`` записали реплики. Окно одно для
    обеих команд: не старше допуса past-рельса (``PAST_SCHEDULE_TOLERANCE_SECONDS`` —
    такой черновик ``schedule`` всё равно отклонил бы) и не дальше
    ``START_AT_MAX_AHEAD_DAYS``. Внутри окна ничего не меняется. Отказ называет старт,
    оба края и ту сторону, где старт выпал. ``now`` — точка отсчёта (тесты).
    """
    now = _utc(now or datetime.now(timezone.utc))
    start_utc = _utc(start_at)
    earliest = now - timedelta(seconds=PAST_SCHEDULE_TOLERANCE_SECONDS)
    latest = now + timedelta(days=START_AT_MAX_AHEAD_DAYS)
    if earliest <= start_utc <= latest:
        return None
    side = "в прошлом" if start_utc < earliest else "в будущем"
    return (
        f"--start-at {start_utc:%Y-%m-%d %H:%M} UTC вне окна посева ({side}): старт — не старше "
        f"{PAST_SCHEDULE_TOLERANCE_SECONDS // 60} мин от текущего времени и не дальше "
        f"{START_AT_MAX_AHEAD_DAYS} дней вперёд; сейчас {now:%Y-%m-%d %H:%M} UTC, окно "
        f"{earliest:%Y-%m-%d %H:%M} … {latest:%Y-%m-%d %H:%M} UTC. Передай --start-at внутри окна."
    )


async def validate_schedule_rails(
    db: "Database",
    thread_id: int,
    *,
    days: int = 14,
    now: datetime | None = None,
) -> list[str]:
    """Рельсы безопасности на этапе ``seeding schedule``; пустой список = проход.

    Применяются к апрувнутому (``scheduled`` тред, ``approved`` реплики)
    сценарию с уже проставленным ``planned_at`` (#1756 add): аккаунты персон —
    активные аккаунты проекта (#2339), ссылки, межаккаунтный зазор,
    просроченные planned_at (залповый префикс — ровно машинный паттерн, от
    которого рельсы защищают), дневной лимит на аккаунт (по всем тредам),
    тихие часы выученного профиля чата. CLI отклоняет запуск по непустому
    списку. ``now`` — точка отсчёта past-рельса (тесты).
    """
    repo = db.repos.seeding
    thread = await repo.get_thread(thread_id)
    if thread is None:
        return [f"тред #{thread_id} не найден"]
    if thread.status is not SeedingThreadStatus.SCHEDULED:
        return [
            f"тред #{thread_id} в статусе '{thread.status.value}' — рельсы "
            "применяются после approve (тред scheduled, реплики approved)"
        ]
    messages = await repo.list_messages_for_thread(thread_id)
    if not messages:
        return ["тред без реплик — нечего планировать"]
    wrong_status = [m for m in messages if m.status is not SeedingMessageStatus.APPROVED]
    if wrong_status:
        return [
            f"реплика #{m.position} в статусе '{m.status.value}' — schedule идёт "
            "после approve (все реплики approved)"
            for m in wrong_status
        ]

    violations: list[str] = []
    ordered = sorted(messages, key=lambda m: m.position)
    now = now or datetime.now(timezone.utc)
    past_cutoff = now - timedelta(seconds=PAST_SCHEDULE_TOLERANCE_SECONDS)

    # 0. Аккаунты персон — активные аккаунты этого проекта (#2339): реплику
    # отправляет её аккаунт, и номер вне хранилища аккаунтов не отправит ничего.
    violations.extend(await thread_account_violations(db, thread_id))

    # 1. Ссылки запрещены эпиком (spam-reportable) — ретроспективная проверка:
    # композер мог быть обойдён прямой записью в БД.
    for m in ordered:
        if LINK_RE.search(m.text):
            violations.append(
                f"#{m.position}: ссылки в посевах запрещены (spam-reportable) — убери URL"
            )

    # 2. Просроченные planned_at и минимальный зазор между аккаунтами.
    # Просроченный префикс SEED_DUE забрал бы залпом: реальный межаккаунтный
    # зазор стал бы RPC-латентностью (< 20s) — машинный паттерн.
    prev: SeedingMessage | None = None
    for m in ordered:
        if m.planned_at is None:
            violations.append(
                f"#{m.position}: planned_at не задан — расписание строит `seeding add`"
            )
            prev = m
            continue
        if m.planned_at < past_cutoff:
            violations.append(
                f"#{m.position}: planned_at {m.planned_at.astimezone(timezone.utc):%Y-%m-%d %H:%M} UTC "
                f"в прошлом (больше {PAST_SCHEDULE_TOLERANCE_SECONDS // 60} мин от текущего времени) — "
                "записи уйдут залпом; пере-create тред с будущим --start-at"
            )
        if (
            prev is not None
            and prev.planned_at is not None
            and prev.account_phone != m.account_phone
        ):
            gap = (m.planned_at - prev.planned_at).total_seconds()
            if gap < CROSS_PERSONA_MIN_GAP_SECONDS:
                violations.append(
                    f"#{m.position}: зазор между аккаунтами {prev.account_phone} → "
                    f"{m.account_phone} {gap:.0f}s (< {CROSS_PERSONA_MIN_GAP_SECONDS}s)"
                )
        prev = m

    # 3. Дневной лимит на аккаунт (UTC-дни planned_at, все треды суммарно).
    per_day_this: dict[str, dict[str, int]] = {}
    for m in ordered:
        if m.planned_at is None:
            continue
        day = m.planned_at.astimezone(timezone.utc).strftime("%Y-%m-%d")
        per_day_this.setdefault(m.account_phone, {})
        per_day_this[m.account_phone][day] = per_day_this[m.account_phone].get(day, 0) + 1
    for phone, days_map in sorted(per_day_this.items()):
        existing = await repo.count_account_messages_by_day(phone, exclude_thread_id=thread_id)
        for day, own in sorted(days_map.items()):
            total = existing.get(day, 0) + own
            if total > PER_ACCOUNT_DAILY_LIMIT:
                violations.append(
                    f"аккаунт {phone}, день {day}: {total} реплик "
                    f"(> дневного лимита {PER_ACCOUNT_DAILY_LIMIT}; вне треда уже "
                    f"{existing.get(day, 0)})"
                )

    # 4. Тихие часы — выученный профиль чата, тот же расчёт, что в композере.
    # У незарегистрированного чата профиль всегда пуст (INNER JOIN, #1800):
    # тихими стали бы все 24 часа, и рельса отклонила бы с ложной причиной —
    # называем настоящую причину и тихие часы не считаем.
    if not await chat_registered(db, thread.chat_channel_id):
        violations.append(
            f"чат {thread.chat_channel_id} не зарегистрирован в channels — рельсы "
            "тихих часов требуют собранную историю: tg-agent channel add "
            f"{thread.chat_channel_id} и collect (быстрый взгляд: seeding samples "
            "--live, но для расписания нужен сбор)"
        )
        return violations
    stats = await _learn_chat_stats(db, thread.chat_channel_id, days=days)
    for m in ordered:
        if m.planned_at is None:
            continue
        planned_utc = m.planned_at.astimezone(timezone.utc)
        if planned_utc.hour in stats.quiet_hours:
            violations.append(
                f"#{m.position}: планируемое время {planned_utc:%H:%M} UTC попадает "
                f"в тихие часы чата {stats.quiet_hours}"
            )
    return violations


async def _learn_chat_stats(db: "Database", chat_channel_id: int, *, days: int) -> ChatStatistics:
    """Профиль чата из собранных сообщений (общий ход композера и rails)."""
    messages = await load_chat_messages(db, chat_channel_id, days=days)
    return compute_chat_statistics(
        messages, chat_channel_id=chat_channel_id, window_days=days
    )


class SeedingPublisherService:
    """SEED_DUE-исполнитель: claim → send → guarded-исход → переходы треда.

    ``actions`` — ``TelegramActionService`` (общий send-механизм с
    ``dialogs send``); в тестах — фейк с тем же контрактом ``send_message``.
    """

    def __init__(self, db: "Database", actions: Any) -> None:
        self._db = db
        self._actions = actions

    async def run_due(
        self, *, now: datetime | None = None, limit: int = _RUN_CLAIM_LIMIT
    ) -> int:
        """Отправить due-реплики; вернуть число успешно отправленных.

        Один прогон — одна реплика (#2357). ``now`` фиксирован на старте рана:
        следующие реплики забирает цепочечный SEED_DUE (``_enqueue_next_run``),
        а не тот же цикл — диалог идёт по расписанию, и воркер, вернувшийся
        после planned_at, не отправляет просроченный долг залпом.
        """
        now = now or datetime.now(timezone.utc)
        # The persisted floor guards the claim (#2357): the pacing delay lives
        # in a durable setting, not only in the chain task's run_after — a
        # duplicate SEED_DUE a startup reconcile queued mid-gap, or any task
        # firing early, claims and sends nothing. The task armed at the floor
        # owns the overdue tail; if nothing covers it any more, re-arm it.
        floor = await self._read_send_floor()
        if floor is not None and now < floor:
            await self._enqueue_next_run(dedup_active=True)
            return 0
        sent = 0
        touched: set[int] = set()
        paced_by: SeedingMessage | None = None
        for _ in range(limit):
            msg = await self._db.repos.seeding.claim_next_due_message(now)
            if msg is None:
                break
            touched.add(msg.thread_id)
            paced_by = msg
            if await self._send_claimed(msg):
                sent += 1
            break  # the rest is the next run's, armed on the planned gap
        for thread_id in sorted(touched):
            await self._sync_thread_status(thread_id)
        await self._enqueue_next_run(dedup_active=False, paced_by=paced_by, now=now)
        return sent

    async def _send_claimed(self, msg: SeedingMessage) -> bool:
        assert msg.id is not None
        try:
            tg_message_id = await self._send_one(msg)
        except Exception as exc:
            reason = await self._failure_reason(msg, exc)
            logger.warning(
                "Seeding send failed for message #%s (thread %s, account %s): %s",
                msg.position,
                msg.thread_id,
                msg.account_phone,
                reason,
            )
            await self._db.repos.seeding.set_message_status(
                msg.id,
                SeedingMessageStatus.FAILED,
                error_text=reason,
            )
            return False
        await self._db.repos.seeding.set_message_status(
            msg.id,
            SeedingMessageStatus.SENT,
            tg_message_id=tg_message_id,
        )
        return True

    async def _failure_reason(self, msg: SeedingMessage, exc: Exception) -> str:
        """Причина отказа на строке реплики (#2339): «нет клиента» называет аккаунт,
        от которого реплика должна была уйти. Хранилище знает, чем этот номер не
        подходит проекту (его там нет, он выключен) — иначе аккаунт на месте, и
        это воркер его не подключил.

        Чтение хранилища — диагностика, и только: откажись оно, причина всё равно
        назовёт номер и исходный отказ — реплика падёт, а хвост получит свою
        задачу, как при любом другом сбое отправки."""
        reason = error_text(exc)
        if not isinstance(exc, TelegramActionClientUnavailableError):
            return reason
        not_connected = f"аккаунт {msg.account_phone} не подключён у воркера ({reason})"
        try:
            accounts = await check_persona_accounts(self._db, [(msg.persona_name, msg.account_phone)])
        except Exception as lookup_error:
            logger.warning(
                "Seeding account lookup failed for message #%s (thread %s, account %s): %s",
                msg.position,
                msg.thread_id,
                msg.account_phone,
                error_text(lookup_error),
            )
            return not_connected
        if accounts.unsendable:
            return f"{accounts.unsendable[0]} ({reason})"
        return not_connected

    async def _send_one(self, msg: SeedingMessage) -> int:
        thread = await self._db.repos.seeding.get_thread(msg.thread_id)
        if thread is None:
            raise RuntimeError(f"тред #{msg.thread_id} исчез между claim и отправкой")
        reply_to: int | None = None
        if msg.reply_to_position is not None:
            sibling = await self._db.repos.seeding.get_message_by_position(
                msg.thread_id, msg.reply_to_position
            )
            # Лучший разумный исход: собеседник не отправлен/упал — реплика
            # уходит без reply, а не падает вся цепочка.
            if sibling is not None and sibling.tg_message_id is not None:
                reply_to = sibling.tg_message_id
        result = await self._actions.send_message(
            phone=msg.account_phone,
            recipient=thread.chat_channel_id,
            text=msg.text,
            reply_to=reply_to,
            source="seeding",
            ref=str(msg.id),
        )
        if result.message_id is None:
            raise RuntimeError("send_message вернул сообщение без id")
        return int(result.message_id)

    async def _sync_thread_status(self, thread_id: int) -> None:
        """Переходы треда по факту рана: scheduled→active (есть отправленные),
        →done (все реплики терминальны и хоть одна отправлена), →failed (все
        терминальны, ни одна не отправлена). Тред, которому нечего больше
        отправлять, закрывается сам (#2356): all-failed из scheduled в done
        перейти не мог и оставался scheduled навсегда. Guarded-запись молча
        пропускает лишь гонку — тред уже отменён или переведён другой рукой."""
        messages = await self._db.repos.seeding.list_messages_for_thread(thread_id)
        if not messages:
            return
        sent = any(m.status is SeedingMessageStatus.SENT for m in messages)
        if sent:
            await self._db.repos.seeding.set_thread_status(
                thread_id, SeedingThreadStatus.ACTIVE
            )
        if all(m.status in _TERMINAL_MESSAGE_STATUSES for m in messages):
            await self._db.repos.seeding.set_thread_status(
                thread_id, SeedingThreadStatus.DONE if sent else SeedingThreadStatus.FAILED
            )

    async def _enqueue_next_run(
        self,
        *,
        dedup_active: bool,
        paced_by: SeedingMessage | None = None,
        now: datetime | None = None,
    ) -> int | None:
        """Цепочка уже апрувнутого расписания: следующий SEED_DUE на ближайший
        planned_at (без крона и без участия планировщика).

        ``dedup_active=True`` (reconcile старта воркера) дедуплицирует по
        ПОКРЫТИЮ (#2244): активная задача, стреляющая не позже ближайшего
        ``planned_at``, расписание обслужит (due-реплики заберёт, дозревший
        хвост перевзведёт цепочкой) — а активная задача более позднего срока
        ничего не скрывает: прерванный ``schedule`` без своей задачи получает
        её обратно. Активна здесь — pending alone (#2357): ``running`` на старте
        воркера оставил мёртвый воркер, диспетчер тут же её уронит. ``False``
        (хвост рана — задача этого рана ещё RUNNING, дедуп по активности
        подавил бы вставку) — через idempotency_key.

        ``paced_by`` — реплика только что отправленного прогона, ``now`` — часы
        этого прогона. Пока ближайший ``planned_at`` не наступил, хвост
        вооружается на него, как прежде. Если долг ещё остался, следующий прогон
        ставится на плановый зазор между отправленной и следующей репликой — не
        меньше рельса 20 s и не больше ``CATCH_UP_MAX_GAP_SECONDS`` (#2357):
        воркер, вернувшийся после planned_at, не отправляет просроченный хвост
        залпом — зазором в одну латентность RPC.

        ponytail: ключ ``seed_due_chain:<ts>`` переживает завершённую задачу —
        перепланировка ровно на тот же момент не перезакинет задачу; дыру
        закрывает reconcile старта воркера и повторный ``seeding schedule``.
        """
        next_at = await self._db.repos.seeding.earliest_scheduled_planned_at()
        if next_at is None:
            await self._clear_send_floor()
            return None
        title = "Отправка посевных реплик (SEED_DUE)"
        now = now or datetime.now(timezone.utc)
        run_after = next_at
        if paced_by is not None and next_at <= now:
            assert paced_by.planned_at is not None, "a claimed replica carries its planned_at"
            gap = (next_at - paced_by.planned_at).total_seconds()
            run_after = now + timedelta(
                seconds=max(min(gap, CATCH_UP_MAX_GAP_SECONDS), CROSS_PERSONA_MIN_GAP_SECONDS)
            )
        # Пол переживает процесс (#2357): рестарт в зазоре не ставит дубль
        # «due now» поверх правильно отложенной задачи — reconcile вооружает
        # на тот же пол, и дедуп по покрытию видит отложенную задачу. Пока
        # долг остаётся (armed позже плана), пол обновляется; когда хвоста
        # больше нет, следующий момент — план, и пол снимается.
        floor = await self._read_send_floor()
        if floor is not None and floor > run_after:
            run_after = floor
        if run_after > next_at:
            await self._write_send_floor(run_after)
        else:
            await self._clear_send_floor()
        if dedup_active:
            return await self._db.repos.tasks.create_generic_task_if_inactive(
                CollectionTaskType.SEED_DUE,
                title=title,
                run_after=run_after,
                covered_by=run_after,
                pending_only=True,
            )
        return await self._db.repos.tasks.create_generic_task(
            CollectionTaskType.SEED_DUE,
            title=title,
            run_after=run_after,
            idempotency_key=f"seed_due_chain:{run_after.astimezone(timezone.utc).isoformat()}",
        )

    async def _write_send_floor(self, when: datetime) -> None:
        """Зафиксировать самый ранний момент отправки хвоста (persists, #2357)."""
        await self._db.set_setting(SEND_FLOOR_SETTING, when.astimezone(timezone.utc).isoformat())

    async def _clear_send_floor(self) -> None:
        """Снять пол: долг разобран, следующий момент — плановый (persists, #2357)."""
        await self._db.set_setting(SEND_FLOOR_SETTING, "")

    async def _read_send_floor(self) -> datetime | None:
        """Прочитать пол отправки; пусто/нет setting — пола нет."""
        raw = await self._db.get_setting(SEND_FLOOR_SETTING)
        if not raw:
            return None
        return datetime.fromisoformat(raw)

    async def reconcile_on_startup(self) -> int:
        """reconcile старта воркера (#1757): зависшие ``sending`` → ``failed``
        (повтор мог бы задублировать — исход RPC неизвестен) + перевзвод
        цепочечного SEED_DUE на оставшееся расписание — и на долг, который воркер
        проспал: догон идёт с плановыми зазорами (#2357). Вернуть число упавших.

        Провалив зависшие реплики, старт закрывает и их треды (#2356): такая
        реплика могла быть последней живой — как реплика упавшего прогона, —
        и ни один прогон этот тред больше не тронет.

        Recovery и закрытие недозакрытых тредов — один коммит (#2357 review):
        разрыв между «реплики failed» и «треды обновлены» (сбой записи или
        смерть процесса) раньше оставлял тред ``scheduled`` без SENDING-реплик
        и без задачи, и settlement не ретраился никогда. Внутри транзакции
        ``settle_finished_threads`` доводит до конца и этот разрыв, и такой же
        после финальной отправки рана — реплики не трогаются, повторной
        отправки не существует."""
        async with self._db.transaction() as conn:
            stuck = await self._db.repos.seeding.fail_stuck_sending(_RESTART_ERROR_TEXT, conn=conn)
            settled = await self._db.repos.seeding.settle_finished_threads(conn=conn)
        if stuck:
            logger.warning("Seeding reconcile: %d stuck 'sending' replicas failed on startup", stuck)
        if settled:
            logger.warning(
                "Seeding reconcile: %d thread(s) whose replicas are all terminal closed by the startup sweep",
                settled,
            )
        await self._enqueue_next_run(dedup_active=True)
        return stuck
