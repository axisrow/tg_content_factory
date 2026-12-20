"""Тесты публикатора посевов (#1757): SEED_DUE-ран, идемпотентность, рельсы.

Живых аккаунтов и живой Telegram нет: отправка — фейк с контрактом
``TelegramActionService.send_message``, хранилище — реальный SQLite (fixture
``db``). Идемпотентность = атомарный claim (``scheduled→sending``) +
guarded-исход: повторный due-прогон не может отправить реплику дважды.
"""

from __future__ import annotations

import asyncio
import logging
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

from tg_agent.models import (
    Account,
    Channel,
    CollectionTaskStatus,
    CollectionTaskType,
    Message,
    SeedingMessage,
    SeedingMessageStatus,
    SeedingThread,
    SeedingThreadStatus,
)
from tg_agent.services import seeding_publisher
from tg_agent.services.seeding_composer import CROSS_PERSONA_MIN_GAP_SECONDS
from tg_agent.services.seeding_publisher import (
    PER_ACCOUNT_DAILY_LIMIT,
    SeedingPublisherService,
    _learn_chat_stats,
    check_persona_accounts,
    validate_schedule_rails,
)
from tg_agent.services.telegram_actions import TelegramActionClientUnavailableError

CHAT_ID = -1001234
PHONE_A = "+111"
PHONE_B = "+222"
#: Аккаунт проекта и номер, которого в проекте нет (вид +7900000000N, правило #1453).
PROJECT_PHONE = "+79000000001"
FOREIGN_PHONE = "+79000000009"
#: Совет при выключенном аккаунте: ``account toggle`` переворачивает только проектный
#: переключатель, общий — администратора шлюза (#2242); в проекте без шлюза колонок Project
#: и Shared нет.
SWITCHED_OFF_ADVICE = (
    "(Active=No; сверь account list: Project=No — включи: account toggle, он переворачивает "
    "только проектный переключатель; Shared=No — аккаунт выключен общим переключателем шлюза, "
    "его включает администратор: gateway account enable --shared; без колонок Project и Shared "
    "— включи: account toggle)"
)


class FakeActions:
    """Контракт TelegramActionService.send_message; падает по номеру телефона."""

    def __init__(self, fail_phones: frozenset[str] = frozenset()):
        self.calls: list[dict] = []
        self.fail_phones = fail_phones
        self._next_id = 500

    async def send_message(
        self, *, phone, recipient, text, link_preview=False, reply_to=None, source="unknown", ref=None
    ):
        if phone in self.fail_phones:
            raise RuntimeError("FloodWait 30s")
        self.calls.append(
            {"phone": phone, "recipient": recipient, "text": text, "reply_to": reply_to}
        )
        self._next_id += 1
        return SimpleNamespace(phone=phone, message_id=self._next_id)


def _row(
    position: int,
    *,
    planned_at: datetime,
    phone: str = PHONE_A,
    text: str | None = None,
    reply_to_position: int | None = None,
    status: SeedingMessageStatus = SeedingMessageStatus.DRAFT,
) -> SeedingMessage:
    return SeedingMessage(
        thread_id=0,  # подменяется create_messages
        position=position,
        account_phone=phone,
        persona_name="Аня" if phone == PHONE_A else "Боря",
        text=text or f"реплика номер {position}",
        planned_at=planned_at,
        status=status,
        reply_to_position=reply_to_position,
    )


async def _make_thread(db, *, chat: int = CHAT_ID, personas: dict[str, str] | None = None) -> int:
    return await db.repos.seeding.create_thread(
        SeedingThread(chat_channel_id=chat, personas=personas or {"Аня": PHONE_A})
    )


async def _seed_accounts(db, *phones: str, active: bool = True) -> None:
    """Аккаунты проекта: строка ``accounts`` — то, что подключает пул (#2339)."""
    for phone in phones:
        await db.repos.accounts.add_account(
            Account(phone=phone, session_string="synthetic-session", is_active=active)
        )


async def _approved_thread(
    db, rows: list[SeedingMessage], *, known_accounts: bool = True, **kwargs
) -> int:
    """Тред в состоянии этапа schedule: scheduled + approved реплики.

    ``known_accounts`` — номера реплик заведены в ``accounts`` как аккаунты проекта
    (рельсы с #2339 требуют этого); ``False`` — номер, которого в проекте нет."""
    thread_id = await _make_thread(db, **kwargs)
    if known_accounts:
        await _seed_accounts(db, *(row.account_phone for row in rows))
    await db.repos.seeding.create_messages(thread_id, rows)
    assert await db.repos.seeding.approve_thread(thread_id) == len(rows)
    return thread_id


async def _armed_thread(db, rows: list[SeedingMessage], **kwargs) -> int:
    """Тред, поставленный на расписание: реплики scheduled (вход SEED_DUE-рана)."""
    thread_id = await _approved_thread(db, rows, **kwargs)
    assert await db.repos.seeding.schedule_thread_messages(thread_id) == len(rows)
    return thread_id


class NoClientActions:
    """Контракт ``TelegramActionService.send_message`` при отказе пула дать клиента (#2339):
    то, что поднимает ``TelegramActionService._client`` для номера без подключения."""

    async def send_message(
        self, *, phone, recipient, text, link_preview=False, reply_to=None, source="unknown", ref=None
    ):
        raise TelegramActionClientUnavailableError("client unavailable")


class UnavailableOnceActions(FakeActions):
    """Тот же отказ пула — один раз: следующая отправка уходит."""

    def __init__(self):
        super().__init__()
        self.refused = False

    async def send_message(
        self, *, phone, recipient, text, link_preview=False, reply_to=None, source="unknown", ref=None
    ):
        if not self.refused:
            self.refused = True
            raise TelegramActionClientUnavailableError("client unavailable")
        return await super().send_message(phone=phone, recipient=recipient, text=text, reply_to=reply_to)


async def _seed_chat_profile(db, *, base: datetime) -> None:
    """Канал + сообщения в часах 10..12 UTC — тихие часы = все остальные."""
    await db.repos.channels.add_channel(
        Channel(channel_id=CHAT_ID, title="Тестовый чат", channel_type="supergroup")
    )
    for i, offset_minutes in enumerate((0, 25, 65, 120)):
        await db.repos.messages.insert_message(
            Message(
                channel_id=CHAT_ID,
                message_id=i + 1,
                date=base + timedelta(minutes=offset_minutes),
                text=f"живое сообщение номер {i + 1}",
                sender_id=(i % 2) + 1,
                sender_name="Аня" if i % 2 == 0 else "Боря",
            )
        )


def _at(hour: int, minute: int = 0, second: int = 0) -> datetime:
    return datetime.now(timezone.utc).replace(
        hour=hour, minute=minute, second=second, microsecond=0
    )


# --------------------------------------------------------------------------- #
# SEED_DUE-ран: отправка, идемпотентность, reply-цепочка, переходы
# --------------------------------------------------------------------------- #


@pytest.mark.anyio
async def test_run_due_sends_and_marks_sent_with_tg_id(db):
    past = datetime.now(timezone.utc) - timedelta(minutes=5)
    thread_id = await _armed_thread(db, [_row(1, planned_at=past)])
    actions = FakeActions()

    sent = await SeedingPublisherService(db, actions).run_due()

    assert sent == 1
    assert len(actions.calls) == 1
    call = actions.calls[0]
    assert call["phone"] == PHONE_A
    assert call["recipient"] == CHAT_ID
    msg = await db.repos.seeding.list_messages_for_thread(thread_id)
    assert msg[0].status is SeedingMessageStatus.SENT
    assert msg[0].tg_message_id == 501
    assert msg[0].sent_at is not None


@pytest.mark.anyio
async def test_run_due_twice_does_not_duplicate(db):
    """Повторный due-прогон: отправленная реплика не в scheduled — фейк звался один раз."""
    past = datetime.now(timezone.utc) - timedelta(minutes=5)
    await _armed_thread(db, [_row(1, planned_at=past)])
    publisher = SeedingPublisherService(db, FakeActions())

    assert await publisher.run_due() == 1
    assert await publisher.run_due() == 0
    assert len(publisher._actions.calls) == 1


@pytest.mark.anyio
async def test_claim_moves_to_sending_and_blocks_second_claim(db):
    """Гонка двух потребителей: claim атомарен, вторая рука берёт следующую строку."""
    now = datetime.now(timezone.utc)
    past = now - timedelta(minutes=5)
    thread_id = await _armed_thread(
        db, [_row(1, planned_at=past), _row(2, planned_at=past)]
    )
    first = await db.repos.seeding.claim_next_due_message(now)
    assert first is not None and first.status is SeedingMessageStatus.SENDING
    second = await db.repos.seeding.claim_next_due_message(now)
    assert second is not None and second.id != first.id
    assert await db.repos.seeding.claim_next_due_message(now) is None
    # Future-реплика не берётся.
    (future_id,) = await db.repos.seeding.create_messages(
        thread_id,
        [_row(3, planned_at=now + timedelta(hours=1), status=SeedingMessageStatus.SCHEDULED)],
    )
    assert await db.repos.seeding.claim_next_due_message(now) is None
    assert (await db.repos.seeding.get_message(future_id)).status is SeedingMessageStatus.SCHEDULED


@pytest.mark.anyio
async def test_run_due_only_claims_due_not_future(db):
    now = datetime.now(timezone.utc)
    thread_id = await _armed_thread(
        db,
        [
            _row(1, planned_at=now - timedelta(minutes=5)),
            _row(2, planned_at=now + timedelta(hours=2)),
        ],
    )
    publisher = SeedingPublisherService(db, FakeActions())

    assert await publisher.run_due(now=now) == 1
    messages = await db.repos.seeding.list_messages_for_thread(thread_id)
    assert messages[0].status is SeedingMessageStatus.SENT
    assert messages[1].status is SeedingMessageStatus.SCHEDULED


@pytest.mark.anyio
async def test_send_failure_marks_failed_with_error_and_rest_continue(db):
    """Сбой → failed (+error_text); остальные реплики рана не прерываются — они уходят
    следующим прогоном (#2357: один прогон — одна реплика)."""
    now = datetime.now(timezone.utc)
    past = now - timedelta(minutes=5)
    thread_id = await _armed_thread(
        db,
        [
            _row(1, planned_at=past, phone=PHONE_B),
            _row(2, planned_at=past),
        ],
    )
    actions = FakeActions(fail_phones=frozenset({PHONE_B}))
    publisher = SeedingPublisherService(db, actions)

    assert await publisher.run_due(now=now) == 0
    messages = await db.repos.seeding.list_messages_for_thread(thread_id)
    assert messages[0].status is SeedingMessageStatus.FAILED
    assert "FloodWait" in messages[0].error_text
    assert messages[0].tg_message_id is None
    assert messages[1].status is SeedingMessageStatus.SCHEDULED  # the next run's, not this run's

    assert await publisher.run_due(now=now + timedelta(seconds=CROSS_PERSONA_MIN_GAP_SECONDS)) == 1
    messages = await db.repos.seeding.list_messages_for_thread(thread_id)
    assert messages[1].status is SeedingMessageStatus.SENT


@pytest.mark.anyio
async def test_send_failure_with_empty_message_falls_back_to_class_name(db):
    """Пустой str() исключения не даёт пустого error_text (класс исключения)."""

    class SilentError(Exception):
        pass

    now = datetime.now(timezone.utc)
    past = now - timedelta(minutes=5)
    thread_id = await _armed_thread(db, [_row(1, planned_at=past, phone=PHONE_B)])
    actions = FakeActions(fail_phones=frozenset({PHONE_B}))

    async def raise_silent(**kwargs):
        raise SilentError()

    actions.send_message = raise_silent
    await SeedingPublisherService(db, actions).run_due(now=now)

    msg = (await db.repos.seeding.list_messages_for_thread(thread_id))[0]
    assert msg.status is SeedingMessageStatus.FAILED
    assert msg.error_text == "SilentError"


@pytest.mark.anyio
async def test_a_replica_on_a_number_that_is_no_account_fails_naming_it(db, caplog):
    """#2339: реплика, вооружённая на номере, которого нет среди аккаунтов проекта, падает на
    отправке с «client unavailable» — ни строки, ни лог не говорили, чей это номер. Хранимая причина
    и строка лога называют аккаунт."""
    now = datetime.now(timezone.utc)
    thread_id = await _armed_thread(
        db,
        [_row(1, planned_at=now - timedelta(minutes=5), phone=FOREIGN_PHONE)],
        known_accounts=False,
    )
    reason = f"аккаунт {FOREIGN_PHONE} (Боря) — не аккаунт этого проекта (client unavailable)"

    with caplog.at_level(logging.WARNING, logger="tg_agent.services.seeding_publisher"):
        assert await SeedingPublisherService(db, NoClientActions()).run_due(now=now) == 0

    msg = (await db.repos.seeding.list_messages_for_thread(thread_id))[0]
    assert msg.status is SeedingMessageStatus.FAILED
    assert msg.error_text == reason
    assert (
        f"Seeding send failed for message #1 (thread {thread_id}, account {FOREIGN_PHONE}): {reason}"
        in caplog.text
    )


@pytest.mark.anyio
async def test_a_project_account_left_without_a_client_fails_naming_it_as_not_connected(db):
    """Аккаунт проекта, на который пул не дал клиента (занят, не подключился): причина называет
    его как неподключённый, а не как чужой номер."""
    now = datetime.now(timezone.utc)
    thread_id = await _armed_thread(
        db, [_row(1, planned_at=now - timedelta(minutes=5), phone=PROJECT_PHONE)]
    )

    assert await SeedingPublisherService(db, NoClientActions()).run_due(now=now) == 0

    msg = (await db.repos.seeding.list_messages_for_thread(thread_id))[0]
    assert msg.error_text == f"аккаунт {PROJECT_PHONE} не подключён у воркера (client unavailable)"


@pytest.mark.anyio
async def test_a_failed_account_lookup_leaves_the_refusal_named_and_the_tail_armed(
    db, monkeypatch, caplog
):
    """Ревью #2339: чтение хранилища за причиной отказа — диагностика. Откажи оно — реплика всё
    равно падёт с причиной, где есть номер и исходный отказ, а хвост получит свою задачу:
    ждущая за ней реплика уходит следующим прогоном."""
    now = datetime.now(timezone.utc)
    thread_id = await _armed_thread(
        db,
        [
            _row(1, planned_at=now - timedelta(minutes=5), phone=PROJECT_PHONE),
            _row(2, planned_at=now - timedelta(minutes=5)),
        ],
    )

    async def unreadable(**kwargs):
        raise RuntimeError("disk I/O error")

    monkeypatch.setattr(db.repos.accounts, "get_account_summaries", unreadable)
    publisher = SeedingPublisherService(db, UnavailableOnceActions())

    with caplog.at_level(logging.WARNING, logger="tg_agent.services.seeding_publisher"):
        assert await publisher.run_due(now=now) == 0

    first, second = await db.repos.seeding.list_messages_for_thread(thread_id)
    assert first.status is SeedingMessageStatus.FAILED  # written, not left `sending`
    assert first.error_text == f"аккаунт {PROJECT_PHONE} не подключён у воркера (client unavailable)"
    assert second.status is SeedingMessageStatus.SCHEDULED
    assert "disk I/O error" in caplog.text
    assert [t["status"] for t in await _list_seed_due_tasks(db)] == ["pending"]
    assert await _last_run_after(db) == (now + timedelta(seconds=CROSS_PERSONA_MIN_GAP_SECONDS)).isoformat()

    assert await publisher.run_due(now=now + timedelta(seconds=CROSS_PERSONA_MIN_GAP_SECONDS)) == 1
    second = (await db.repos.seeding.list_messages_for_thread(thread_id))[1]
    assert second.status is SeedingMessageStatus.SENT


@pytest.mark.anyio
async def test_reply_chain_uses_sibling_tg_message_id(db):
    now = datetime.now(timezone.utc)
    past = now - timedelta(minutes=5)
    await _armed_thread(
        db,
        [
            _row(1, planned_at=past),
            _row(2, planned_at=past, reply_to_position=1),
        ],
    )
    publisher = SeedingPublisherService(db, FakeActions())
    await publisher.run_due(now=now)
    # One replica per run (#2357): the reply leaves on the run armed at the 20 s rail.
    await publisher.run_due(now=now + timedelta(seconds=CROSS_PERSONA_MIN_GAP_SECONDS))

    first, second = publisher._actions.calls
    assert first["reply_to"] is None
    assert second["reply_to"] == 501  # tg_message_id первой реплики


@pytest.mark.anyio
async def test_reply_chain_degrades_without_sent_sibling(db):
    """Собеседник не отправлен — реплика уходит без reply, а не падает."""
    now = datetime.now(timezone.utc)
    past = now - timedelta(minutes=5)
    thread_id = await _armed_thread(
        db,
        [
            # Реплика 1 упадёт (фейк-сбой) — у 2 нет tg_message_id для reply.
            _row(1, planned_at=past, phone=PHONE_B),
            _row(2, planned_at=past, reply_to_position=1),
        ],
    )
    actions = FakeActions(fail_phones=frozenset({PHONE_B}))
    publisher = SeedingPublisherService(db, actions)
    await publisher.run_due(now=now)
    await publisher.run_due(now=now + timedelta(seconds=CROSS_PERSONA_MIN_GAP_SECONDS))

    messages = await db.repos.seeding.list_messages_for_thread(thread_id)
    assert messages[0].status is SeedingMessageStatus.FAILED
    assert messages[1].status is SeedingMessageStatus.SENT
    # Ушедший вызов ровно один (реплика 2), reply нет — собеседник не отправлен.
    assert len(actions.calls) == 1
    assert actions.calls[0]["reply_to"] is None


@pytest.mark.anyio
async def test_thread_transitions_active_then_done(db):
    now = datetime.now(timezone.utc)
    past = now - timedelta(minutes=5)
    thread_id = await _armed_thread(
        db, [_row(1, planned_at=past), _row(2, planned_at=past)]
    )
    publisher = SeedingPublisherService(db, FakeActions())
    await publisher.run_due(now=now)  # one replica per run (#2357)

    thread = await db.repos.seeding.get_thread(thread_id)
    assert thread.status is SeedingThreadStatus.ACTIVE

    await publisher.run_due(now=now + timedelta(seconds=CROSS_PERSONA_MIN_GAP_SECONDS))

    thread = await db.repos.seeding.get_thread(thread_id)
    assert thread.status is SeedingThreadStatus.DONE


@pytest.mark.anyio
async def test_thread_ends_failed_when_every_replica_failed(db):
    """Ни одна реплика не ушла (#2356): тред закрывается в ``failed``. С нулём отправленных в
    ``done`` ему было не перейти (легальный источник ``done`` — только ``active``), и он
    оставался ``scheduled`` навсегда: все реплики терминальны, задачи нет, ничего уже не придёт."""
    now = datetime.now(timezone.utc)
    past = now - timedelta(minutes=5)
    thread_id = await _armed_thread(
        db, [_row(position, planned_at=past, phone=PHONE_B) for position in (1, 2, 3)]
    )
    publisher = SeedingPublisherService(db, FakeActions(fail_phones=frozenset({PHONE_B})))

    clock = now
    for _ in range(2):  # one replica per run (#2357)
        assert await publisher.run_due(now=clock) == 0
        clock += timedelta(seconds=CROSS_PERSONA_MIN_GAP_SECONDS)
    # One replica is still waiting: the thread is not settled yet.
    assert (await db.repos.seeding.get_thread(thread_id)).status is SeedingThreadStatus.SCHEDULED

    assert await publisher.run_due(now=clock) == 0

    thread = await db.repos.seeding.get_thread(thread_id)
    assert thread.status.value == "failed"
    assert [m.status for m in await db.repos.seeding.list_messages_for_thread(thread_id)] == (
        [SeedingMessageStatus.FAILED] * 3
    )
    assert await db.repos.seeding.earliest_scheduled_planned_at() is None


@pytest.mark.anyio
async def test_thread_with_a_sent_and_a_failed_replica_ends_done(db):
    """Контраст комментария (#2356): отправленная реплика переводит тред в ``active``, и
    упавшая последняя закрывает его в ``done`` — отправленное не выдаётся за провал."""
    now = datetime.now(timezone.utc)
    past = now - timedelta(minutes=5)
    thread_id = await _armed_thread(
        db, [_row(1, planned_at=past), _row(2, planned_at=past, phone=PHONE_B)]
    )
    publisher = SeedingPublisherService(db, FakeActions(fail_phones=frozenset({PHONE_B})))

    assert await publisher.run_due(now=now) == 1
    assert (await db.repos.seeding.get_thread(thread_id)).status is SeedingThreadStatus.ACTIVE
    assert await publisher.run_due(now=now + timedelta(seconds=CROSS_PERSONA_MIN_GAP_SECONDS)) == 0

    assert (await db.repos.seeding.get_thread(thread_id)).status is SeedingThreadStatus.DONE


@pytest.mark.anyio
async def test_chain_enqueues_next_seed_due_on_remaining_planned_at(db):
    now = datetime.now(timezone.utc)
    future = now + timedelta(hours=2)
    await _armed_thread(
        db,
        [
            _row(1, planned_at=now - timedelta(minutes=5)),
            _row(2, planned_at=future),
        ],
    )
    publisher = SeedingPublisherService(db, FakeActions())
    await publisher.run_due(now=now)

    seed_tasks = await _list_seed_due_tasks(db)
    assert len(seed_tasks) == 1
    assert seed_tasks[0]["run_after"] == future.astimezone(timezone.utc).isoformat()


async def _list_seed_due_tasks(db) -> list[dict]:
    cur = await db.db.execute(
        "SELECT id, task_type, run_after, status FROM collection_tasks "
        "WHERE task_type = 'seed_due' ORDER BY id"
    )
    return [dict(row) for row in await cur.fetchall()]


@pytest.mark.anyio
async def test_chain_skipped_when_nothing_scheduled_left(db):
    now = datetime.now(timezone.utc)
    await _armed_thread(db, [_row(1, planned_at=now - timedelta(minutes=5))])
    publisher = SeedingPublisherService(db, FakeActions())
    await publisher.run_due(now=now)

    assert await _list_seed_due_tasks(db) == []


# --------------------------------------------------------------------------- #
# reconcile старта воркера
# --------------------------------------------------------------------------- #


@pytest.mark.anyio
async def test_reconcile_fails_stuck_sending_without_resend(db):
    """Зависший sending (воркер умер с RPC в полёте) → failed, отправки нет."""
    now = datetime.now(timezone.utc)
    past = now - timedelta(minutes=5)
    thread_id = await _armed_thread(db, [_row(1, planned_at=past)])
    (msg_id,) = [
        m.id for m in await db.repos.seeding.list_messages_for_thread(thread_id)
    ]
    assert await db.repos.seeding.set_message_status(
        msg_id, SeedingMessageStatus.SENDING
    )
    actions = FakeActions()

    stuck = await SeedingPublisherService(db, actions).reconcile_on_startup()

    assert stuck == 1
    assert actions.calls == []
    msg = await db.repos.seeding.get_message(msg_id)
    assert msg.status is SeedingMessageStatus.FAILED
    assert "перезапущен" in msg.error_text


@pytest.mark.anyio
async def test_reconcile_settles_the_threads_of_the_replicas_it_fails(db):
    """Старт воркера (#2356): зависшая ``sending`` — та же последняя живая реплика треда, что и
    реплика упавшего прогона. Провалив её, старт закрывает тред тем же правилом: ``done``, если
    что-то уже ушло, ``failed`` — если нет; иначе он оставался active/scheduled с терминальными
    репликами навсегда — ни один прогон его больше не тронет."""
    now = datetime.now(timezone.utc)
    past = now - timedelta(minutes=5)
    sent_one = await _armed_thread(db, [_row(1, planned_at=past), _row(2, planned_at=past)])
    assert await SeedingPublisherService(db, FakeActions()).run_due(now=now) == 1
    nothing_sent = await _armed_thread(db, [_row(1, planned_at=past)])
    for thread_id in (sent_one, nothing_sent):
        rows = await db.repos.seeding.list_messages_for_thread(thread_id)
        # The dead worker's claim: the replica it never wrote an outcome for.
        assert await db.repos.seeding.set_message_status(rows[-1].id, SeedingMessageStatus.SENDING)

    stuck = await SeedingPublisherService(db, FakeActions()).reconcile_on_startup()

    assert stuck == 2
    assert (await db.repos.seeding.get_thread(sent_one)).status.value == "done"
    assert (await db.repos.seeding.get_thread(nothing_sent)).status.value == "failed"
    messages = await db.repos.seeding.list_messages_for_thread(sent_one)
    assert [m.status for m in messages] == [SeedingMessageStatus.SENT, SeedingMessageStatus.FAILED]


@pytest.mark.anyio
async def test_next_startup_settles_a_thread_a_break_between_recovery_writes_left_unsynced(db):
    """#2357 review: recovery писал реплики и треды двумя коммитами — прерывание между ними
    (сбой записи или смерть процесса после ``fail_stuck_sending``) оставляло тред без
    SENDING-реплик и без задачи, и settlement не ретраился никогда. Теперь sweep идёт в той же
    транзакции; разрыв, смоделированный прямым repo-вызовом (sync не дошёл), доводит следующий
    старт: ``done`` — если что-то уже ушло, ``failed`` — нет; отправки нет ни одной."""
    now = datetime.now(timezone.utc)
    past = now - timedelta(minutes=5)
    sent_one = await _armed_thread(db, [_row(1, planned_at=past), _row(2, planned_at=past)])
    assert await SeedingPublisherService(db, FakeActions()).run_due(now=now) == 1
    nothing_sent = await _armed_thread(db, [_row(1, planned_at=past)])
    for thread_id in (sent_one, nothing_sent):
        rows = await db.repos.seeding.list_messages_for_thread(thread_id)
        assert await db.repos.seeding.set_message_status(rows[-1].id, SeedingMessageStatus.SENDING)

    # The break: the replica write committed, the thread write never happened.
    assert await db.repos.seeding.fail_stuck_sending("перезапущен") == 2
    actions = FakeActions()

    stuck = await SeedingPublisherService(db, actions).reconcile_on_startup()

    assert stuck == 0  # no SENDING rows are left for the plain path
    assert actions.calls == []  # settlement never sends
    assert (await db.repos.seeding.get_thread(sent_one)).status.value == "done"
    assert (await db.repos.seeding.get_thread(nothing_sent)).status.value == "failed"


@pytest.mark.anyio
async def test_startup_settles_a_thread_the_final_send_left_unsynced(db):
    """#2357 review: финал рана — та же двух-записная точка, что recovery: последняя реплика
    записана, тред не успел. Реплики все терминальны, но тред ещё ``scheduled`` — следующий
    старт закрывает его sweep'ом: ``done`` (отправка была), без resend."""
    now = datetime.now(timezone.utc)
    past = now - timedelta(minutes=5)
    thread_id = await _armed_thread(db, [_row(1, planned_at=past), _row(2, planned_at=past)])
    rows = await db.repos.seeding.list_messages_for_thread(thread_id)
    assert (await db.repos.seeding.get_thread(thread_id)).status.value == "scheduled"
    for row in rows:  # both sends landed, the process died before the thread write
        assert await db.repos.seeding.set_message_status(
            row.id, SeedingMessageStatus.SENT, tg_message_id=1000 + row.position
        )
    actions = FakeActions()

    stuck = await SeedingPublisherService(db, actions).reconcile_on_startup()

    assert stuck == 0
    assert actions.calls == []
    assert (await db.repos.seeding.get_thread(thread_id)).status.value == "done"


@pytest.mark.anyio
async def test_reconcile_rearms_seed_due_and_dedups(db):
    now = datetime.now(timezone.utc)
    future = now + timedelta(hours=3)
    await _armed_thread(db, [_row(1, planned_at=future)])
    publisher = SeedingPublisherService(db, FakeActions())

    await publisher.reconcile_on_startup()
    await publisher.reconcile_on_startup()

    tasks = await _list_seed_due_tasks(db)
    assert len(tasks) == 1  # dedup по активной задаче
    assert tasks[0]["status"] == "pending"


@pytest.mark.anyio
async def test_reconcile_rearms_a_schedule_a_dead_worker_left_running(db):
    """Задача ``running`` на старте воркера — мёртвого воркера (#2357): покрытием не считается,
    цепочка перевзводится — иначе диспетчер тут же падал бы её, и тред оставался scheduled
    без задачи до следующего старта, а тот отправлял долг залпом."""
    now = datetime.now(timezone.utc)
    first = now + timedelta(minutes=30)
    await _armed_thread(
        db,
        [_row(1, planned_at=first), _row(2, planned_at=first + timedelta(minutes=5))],
    )
    dead_id = await db.repos.tasks.create_generic_task(CollectionTaskType.SEED_DUE, run_after=first)
    claimed = await db.repos.tasks.claim_next_due_generic_task(first, ["seed_due"])
    assert claimed is not None and claimed.id == dead_id

    await SeedingPublisherService(db, FakeActions()).reconcile_on_startup()

    tasks = await _list_seed_due_tasks(db)
    assert [(t["status"], t["run_after"]) for t in tasks] == [
        ("running", first.astimezone(timezone.utc).isoformat()),
        ("pending", first.astimezone(timezone.utc).isoformat()),
    ]


# --------------------------------------------------------------------------- #
# Догон просроченного расписания (#2357): один прогон — одна реплика
# --------------------------------------------------------------------------- #


async def _last_run_after(db) -> str | None:
    """``run_after`` новейшей SEED_DUE-задачи (ISO, как хранится); ``None`` — задач нет."""
    cur = await db.db.execute(
        "SELECT run_after FROM collection_tasks WHERE task_type = 'seed_due' ORDER BY id DESC LIMIT 1"
    )
    row = await cur.fetchone()
    return row["run_after"] if row else None


@pytest.mark.anyio
async def test_a_late_run_sends_one_replica_and_paces_the_next_one(db):
    """Воркер вернулся после всех planned_at (#2357): прогон отправляет одну реплику, а следующий
    вооружается на плановый зазор — не меньше 20 s, не больше 10 мин — вместо залпа."""
    base = datetime.now(timezone.utc) - timedelta(hours=4)
    far = base + timedelta(seconds=480) + timedelta(hours=3)
    await _armed_thread(
        db,
        [
            _row(1, planned_at=base),
            _row(2, planned_at=base + timedelta(seconds=30)),
            _row(3, planned_at=base + timedelta(seconds=180)),
            _row(4, planned_at=base + timedelta(seconds=480)),
            _row(5, planned_at=far),
            _row(6, planned_at=far),  # одно время на двоих: зазор — рельс 20 s
        ],
    )
    actions = FakeActions()
    publisher = SeedingPublisherService(db, actions)
    now = base + timedelta(hours=4)

    assert await publisher.run_due(now=now) == 1
    assert [c["text"] for c in actions.calls] == ["реплика номер 1"]  # один прогон — одна отправка
    assert await _last_run_after(db) == (now + timedelta(seconds=30)).isoformat()
    # (что отправляет следующий прогон, зазор до его следующего): плановые 150 s и 5 мин;
    # трёхчасовой зазор ограничен десятью минутами; нулевой — не меньше 20 s.
    clock, armed = now, 30
    for text, gap in (
        ("реплика номер 2", 150),
        ("реплика номер 3", 300),
        ("реплика номер 4", 600),
        ("реплика номер 5", 20),
        ("реплика номер 6", None),
    ):
        clock += timedelta(seconds=armed)
        assert await publisher.run_due(now=clock) == 1
        assert actions.calls[-1]["text"] == text
        if gap is None:
            break
        armed = gap
        assert await _last_run_after(db) == (clock + timedelta(seconds=gap)).isoformat()
    assert len(actions.calls) == 6
    assert len(await _list_seed_due_tasks(db)) == 5  # по задаче на прогон; последний не вооружал


# --------------------------------------------------------------------------- #
# Задача отменена (#2357): тред улажен, а не брошен
# --------------------------------------------------------------------------- #


@pytest.mark.anyio
async def test_cancelling_the_last_seed_due_returns_scheduled_replicas_to_approved(db):
    """Отмена последней активной SEED_DUE (#2357): scheduled-реплики возвращаются в approved —
    состояние, которое принимает ``seeding schedule``; чужая активная задача оставляет их."""
    now = datetime.now(timezone.utc)
    thread_id = await _armed_thread(
        db,
        [_row(1, planned_at=now + timedelta(minutes=30)), _row(2, planned_at=now + timedelta(minutes=35))],
    )
    elsewhere = await db.repos.tasks.create_generic_task(
        CollectionTaskType.SEED_DUE, run_after=now + timedelta(hours=3)
    )
    own = await db.repos.tasks.create_generic_task(
        CollectionTaskType.SEED_DUE, run_after=now + timedelta(minutes=30)
    )
    scheduled = [SeedingMessageStatus.SCHEDULED] * 2

    async with db.transaction() as conn:
        assert await db.repos.tasks.cancel_collection_task(own, conn=conn)
        assert await db.repos.seeding.release_scheduled_without_task(conn=conn) == 0  # `elsewhere` жива
    assert [m.status for m in await db.repos.seeding.list_messages_for_thread(thread_id)] == scheduled

    async with db.transaction() as conn:
        assert await db.repos.tasks.cancel_collection_task(elsewhere, conn=conn)
        assert await db.repos.seeding.release_scheduled_without_task(conn=conn) == 2
    assert [m.status for m in await db.repos.seeding.list_messages_for_thread(thread_id)] == [
        SeedingMessageStatus.APPROVED,
        SeedingMessageStatus.APPROVED,
    ]
    assert await db.repos.seeding.schedule_thread_messages(thread_id) == 2  # schedule принимает снова


@pytest.mark.anyio
async def test_cancelling_the_last_seed_due_leaves_an_active_threads_rest_scheduled(db):
    """Тред, который уже отправлял (active), ``seeding schedule`` не примет: его остаток остаётся
    scheduled — перевзведёт его reconcile старта воркера (#2357)."""
    now = datetime.now(timezone.utc)
    thread_id = await _armed_thread(
        db,
        [_row(1, planned_at=now - timedelta(minutes=10)), _row(2, planned_at=now + timedelta(hours=1))],
    )
    await SeedingPublisherService(db, FakeActions()).run_due(now=now)  # the first replica is out
    assert (await db.repos.seeding.get_thread(thread_id)).status is SeedingThreadStatus.ACTIVE
    (task,) = await _list_seed_due_tasks(db)

    async with db.transaction() as conn:
        assert await db.repos.tasks.cancel_collection_task(task["id"], conn=conn)
        assert await db.repos.seeding.release_scheduled_without_task(conn=conn) == 0
        assert (
            await db.repos.seeding.count_by_status(SeedingMessageStatus.SCHEDULED, conn=conn) == 1
        )

    assert [m.status for m in await db.repos.seeding.list_messages_for_thread(thread_id)] == [
        SeedingMessageStatus.SENT,
        SeedingMessageStatus.SCHEDULED,
    ]
    # The next worker start re-arms what is left of the dialogue.
    await SeedingPublisherService(db, FakeActions()).reconcile_on_startup()

    assert [t["status"] for t in await _list_seed_due_tasks(db)] == ["cancelled", "pending"]


@pytest.mark.anyio
async def test_cancelling_the_last_seed_due_mid_send_leaves_the_rest_scheduled(db):
    """Отмена RUNNING-задачи, пока её RPC в полёте (находка ревью #2357): реплика ``sending`` —
    возврат в approved запрещён. Иначе отправка приземляется, тред становится active поверх
    approved-остатка, и хвост рана не находит ничего — остаток не поднялся бы ничем."""

    class _HeldTransport(FakeActions):
        """Держит RPC в полёте, пока тест не отпустит."""

        def __init__(self):
            super().__init__()
            self.entered = asyncio.Event()
            self.gate = asyncio.Event()

        async def send_message(self, **kwargs):
            self.entered.set()
            await self.gate.wait()
            return await super().send_message(**kwargs)

    now = datetime.now(timezone.utc)
    thread_id = await _armed_thread(
        db,
        [
            _row(1, planned_at=now - timedelta(minutes=1)),
            _row(2, planned_at=now + timedelta(hours=1)),
            _row(3, planned_at=now + timedelta(hours=2)),
        ],
    )
    task_id = await db.repos.tasks.create_generic_task(CollectionTaskType.SEED_DUE, run_after=now)
    claimed = await db.repos.tasks.claim_next_due_generic_task(now, ["seed_due"])
    assert claimed is not None and claimed.id == task_id  # the live worker's claim
    transport = _HeldTransport()
    run = asyncio.create_task(SeedingPublisherService(db, transport).run_due(now=now))
    await transport.entered.wait()  # the first replica is `sending`, its RPC in flight
    assert [m.status for m in await db.repos.seeding.list_messages_for_thread(thread_id)] == [
        SeedingMessageStatus.SENDING,
        SeedingMessageStatus.SCHEDULED,
        SeedingMessageStatus.SCHEDULED,
    ]

    async with db.transaction() as conn:
        assert await db.repos.tasks.cancel_collection_task(task_id, conn=conn)
        assert await db.repos.seeding.release_scheduled_without_task(conn=conn) == 0
    assert [m.status for m in await db.repos.seeding.list_messages_for_thread(thread_id)] == [
        SeedingMessageStatus.SENDING,
        SeedingMessageStatus.SCHEDULED,
        SeedingMessageStatus.SCHEDULED,
    ]

    transport.gate.set()
    assert await run == 1  # the send lands: the thread goes active, the run's tail re-arms the rest

    assert (await db.repos.seeding.get_thread(thread_id)).status is SeedingThreadStatus.ACTIVE
    assert [m.status for m in await db.repos.seeding.list_messages_for_thread(thread_id)] == [
        SeedingMessageStatus.SENT,
        SeedingMessageStatus.SCHEDULED,
        SeedingMessageStatus.SCHEDULED,
    ]
    assert [t["status"] for t in await _list_seed_due_tasks(db)] == ["cancelled", "pending"]


@pytest.mark.anyio
async def test_cancelling_the_last_scheduled_thread_takes_its_orphan_chain_task(db):
    """``seeding cancel`` последнего scheduled-треда (#2357): его SEED_DUE-задача, которой нечего
    отправлять, отменяется той же транзакцией; задача, нужная другому треду, остаётся."""
    now = datetime.now(timezone.utc)
    first = await _armed_thread(db, [_row(1, planned_at=now + timedelta(minutes=30))])
    second = await _armed_thread(db, [_row(1, planned_at=now + timedelta(hours=2))])
    chain = await db.repos.tasks.create_generic_task(
        CollectionTaskType.SEED_DUE, run_after=now + timedelta(minutes=30)
    )

    async with db.transaction() as conn:
        assert await db.repos.seeding.cancel_thread(first, conn=conn) == (True, 1)
        assert await db.repos.seeding.cancel_orphan_chain_task(conn=conn) == 0  # `second` ждёт её
    assert (await db.repos.tasks.get_collection_task(chain)).status is CollectionTaskStatus.PENDING

    async with db.transaction() as conn:
        assert await db.repos.seeding.cancel_thread(second, conn=conn) == (True, 1)
        assert await db.repos.seeding.cancel_orphan_chain_task(conn=conn) == 1
    assert (await db.repos.tasks.get_collection_task(chain)).status is CollectionTaskStatus.CANCELLED


# --------------------------------------------------------------------------- #
# Рельсы безопасности (этап schedule)
# --------------------------------------------------------------------------- #


@pytest.mark.anyio
async def test_rails_happy_path_passes(db):
    base = _at(10)
    await _seed_chat_profile(db, base=base)
    thread_id = await _approved_thread(
        db,
        [
            _row(1, planned_at=_at(10, 30)),
            _row(2, planned_at=_at(10, 35), phone=PHONE_B, reply_to_position=1),
        ],
    )
    assert await validate_schedule_rails(db, thread_id, now=base) == []


@pytest.mark.anyio
async def test_rails_reject_links(db):
    base = _at(10)
    await _seed_chat_profile(db, base=base)
    thread_id = await _approved_thread(
        db, [_row(1, planned_at=_at(10, 30), text="смотри https://example.com/post")]
    )
    violations = await validate_schedule_rails(db, thread_id, now=base)
    assert len(violations) == 1
    assert "ссылки" in violations[0] and "#1" in violations[0]


@pytest.mark.anyio
async def test_rails_reject_cross_account_gap(db):
    base = _at(10)
    await _seed_chat_profile(db, base=base)
    thread_id = await _approved_thread(
        db,
        [
            _row(1, planned_at=_at(10, 30)),
            # 10 секунд после реплики 1 — меньше 20s межаккаунтного зазора.
            _row(2, planned_at=_at(10, 30, 10), phone=PHONE_B),
        ],
    )
    violations = await validate_schedule_rails(db, thread_id, now=base)
    assert len(violations) == 1
    assert "зазор" in violations[0]


@pytest.mark.anyio
async def test_rails_reject_overdue_planned_at(db):
    """Past-рельс: просроченный префикс уйдёт залпом (зазор = RPC-латентность)."""
    await _seed_chat_profile(db, base=_at(10))
    # now = 10:30; профиль активен в часах 10..12 → просроченные реплики не
    # задевают рельсу тишины, срабатывает только past-рельс.
    now = _at(10, 30)
    thread_id = await _approved_thread(
        db,
        [
            # 10 минут назад — за пределами допуска 5 минут.
            _row(1, planned_at=_at(10, 20)),
            # 2 минуты назад — в допуске: schedule с небольшим опозданием ок.
            _row(2, planned_at=_at(10, 28)),
        ],
    )
    violations = await validate_schedule_rails(db, thread_id, now=now)
    assert len(violations) == 1
    assert "в прошлом" in violations[0] and "#1" in violations[0]


@pytest.mark.anyio
async def test_rails_reject_daily_limit(db):
    base = _at(10)
    await _seed_chat_profile(db, base=base)
    rows = [
        _row(i + 1, planned_at=_at(10, 30 + i), text=f"уникальная реплика номер {i + 1}")
        for i in range(PER_ACCOUNT_DAILY_LIMIT + 1)
    ]
    thread_id = await _approved_thread(db, rows)
    violations = await validate_schedule_rails(db, thread_id, now=base)
    assert any("дневного лимита" in v for v in violations)


@pytest.mark.anyio
async def test_rails_daily_limit_counts_other_threads(db):
    base = _at(10)
    await _seed_chat_profile(db, base=base)
    other_rows = [
        _row(i + 1, planned_at=_at(11, i), text=f"чужой тред реплика {i + 1}")
        for i in range(9)
    ]
    other_id = await _approved_thread(db, other_rows)
    # Другой тред уходим в scheduled (реплики approved→scheduled), вклад в лимит остаётся.
    assert await db.repos.seeding.schedule_thread_messages(other_id) == 9

    own_rows = [
        _row(i + 1, planned_at=_at(11, 30 + i), text=f"свой тред реплика {i + 1}")
        for i in range(4)
    ]
    thread_id = await _approved_thread(db, own_rows)
    violations = await validate_schedule_rails(db, thread_id, now=base)
    assert any("дневного лимита" in v and "13" in v for v in violations)


@pytest.mark.anyio
async def test_rails_reject_quiet_hours(db):
    base = _at(10)
    await _seed_chat_profile(db, base=base)
    # +14:15 от now=10:00 → 00:15 следующего дня: всегда в будущем и в тихих
    # часах (профиль активен только 10..12 UTC), не зависит от времени прогона.
    thread_id = await _approved_thread(
        db, [_row(1, planned_at=base + timedelta(hours=14, minutes=15))]
    )
    violations = await validate_schedule_rails(db, thread_id, now=base)
    assert len(violations) == 1
    assert "тихие часы" in violations[0]


@pytest.mark.anyio
async def test_rails_refuse_a_number_that_is_no_account_of_the_project(db):
    """#2339: рельса аккаунтов — реплика уходит от аккаунта персоны, и номер, которого нет среди
    аккаунтов проекта, не ставится в расписание. Нарушение называет номер и аккаунты проекта."""
    base = _at(10)
    await _seed_chat_profile(db, base=base)
    thread_id = await _approved_thread(
        db, [_row(1, planned_at=_at(10, 30), phone=FOREIGN_PHONE)], known_accounts=False
    )

    violations = await validate_schedule_rails(db, thread_id, now=base)

    assert violations == [
        f"аккаунт {FOREIGN_PHONE} (Боря) — не аккаунт этого проекта",
        "аккаунты проекта: нет (account add)",
    ]


@pytest.mark.anyio
async def test_rails_name_the_project_account_behind_a_number_spelled_without_the_plus(db):
    """Вариант комментария (#2339): номер подключённого аккаунта без «+» — тот же отказ, и он
    называет аккаунт проекта, который стоит за этим номером."""
    base = _at(10)
    await _seed_chat_profile(db, base=base)
    await _seed_accounts(db, PROJECT_PHONE)
    bare = PROJECT_PHONE.lstrip("+")
    thread_id = await _approved_thread(
        db, [_row(1, planned_at=_at(10, 30), phone=bare)], known_accounts=False
    )

    violations = await validate_schedule_rails(db, thread_id, now=base)

    assert violations == [
        f"аккаунт {bare} (Боря) — не аккаунт этого проекта; в проекте есть {PROJECT_PHONE} — "
        "пиши номер так, как его хранит account list",
        f"аккаунты проекта: {PROJECT_PHONE}",
    ]


@pytest.mark.anyio
async def test_rails_refuse_a_switched_off_account(db):
    """Выключенный аккаунт пул не подключает — рельса отказывает и ему."""
    base = _at(10)
    await _seed_chat_profile(db, base=base)
    await _seed_accounts(db, PROJECT_PHONE, active=False)
    thread_id = await _approved_thread(
        db, [_row(1, planned_at=_at(10, 30), phone=PROJECT_PHONE)], known_accounts=False
    )

    violations = await validate_schedule_rails(db, thread_id, now=base)

    assert violations == [
        f"аккаунт {PROJECT_PHONE} (Боря) — аккаунт проекта выключен {SWITCHED_OFF_ADVICE}",
        "аккаунты проекта: нет (account add)",
    ]


@pytest.mark.anyio
async def test_an_account_off_by_the_shared_gateway_switch_gets_the_switch_advice(db):
    """Ревью #2339: в проекте на шлюзе у аккаунта два переключателя (#2242), и ``account toggle``
    переворачивает только проектный. Под выключенным общим аккаунт читается выключенным при
    включённом проектном — и toggle выключил бы проектный. Отказ гейта и причина упавшей реплики
    посылают к ``account list`` и называют команду общего переключателя — администратора шлюза."""
    now = datetime.now(timezone.utc)
    thread_id = await _armed_thread(
        db, [_row(1, planned_at=now - timedelta(minutes=5), phone=PROJECT_PHONE)]
    )
    # The gateway switched the account off everywhere; this project's own switch is still on.
    await db.repos.accounts.sync_gateway_catalog(
        [
            {
                "id": "acc-" + PROJECT_PHONE, "phone": PROJECT_PHONE, "active": False,
                "project_active": True, "shared_active": False, "flood_until": 0, "is_primary": True,
            }
        ]
    )

    verdict = await check_persona_accounts(db, [("Боря", PROJECT_PHONE)])

    assert verdict.unsendable == [
        f"аккаунт {PROJECT_PHONE} (Боря) — аккаунт проекта выключен {SWITCHED_OFF_ADVICE}"
    ]
    assert verdict.active_phones == []

    assert await SeedingPublisherService(db, NoClientActions()).run_due(now=now) == 0

    msg = (await db.repos.seeding.list_messages_for_thread(thread_id))[0]
    assert msg.error_text == f"{verdict.unsendable[0]} (client unavailable)"


@pytest.mark.anyio
async def test_rails_require_approved_state(db):
    thread_id = await _make_thread(db)
    await db.repos.seeding.create_messages(
        thread_id, [_row(1, planned_at=_at(10, 30))]
    )
    violations = await validate_schedule_rails(db, thread_id)
    assert len(violations) == 1
    assert "approve" in violations[0]


@pytest.mark.anyio
async def test_rails_missing_thread(db):
    assert await validate_schedule_rails(db, 424242) == ["тред #424242 не найден"]


@pytest.mark.anyio
async def test_rails_profile_accepts_marked_chat_id(db):
    """Тихие часы rails учатся и по ``-100<bare>``: хранилище держит голый id."""
    bare = 1234567890
    await db.repos.channels.add_channel(Channel(channel_id=bare, title="Чат", channel_type="supergroup"))
    base = datetime.now(timezone.utc).replace(tzinfo=None, microsecond=0) - timedelta(hours=2)
    for i in range(3):
        await db.repos.messages.insert_message(
            Message(
                channel_id=bare,
                message_id=i + 1,
                date=base + timedelta(minutes=i),
                text=f"живое сообщение {i}",
                sender_id=1,
                sender_name="Аня",
            )
        )

    stats = await _learn_chat_stats(db, -1_000_000_000_000 - bare, days=1)

    assert stats.message_count == 3


# --------------------------------------------------------------------------- #
# Окно --start-at композера (#2368): validate и add применяют past-допуск рельс
# --------------------------------------------------------------------------- #

#: Ровная точка отсчёта окна: границы проверяются до секунды, без хода часов.
_WINDOW_NOW = datetime(2026, 12, 14, 10, 10, tzinfo=timezone.utc)

#: Старты шагов вопроса: на оба ``validate`` отвечал «Scenario OK.» с exit 0.
_PAST_START = datetime(2020, 1, 1, 1, 30, tzinfo=timezone.utc)
_FAR_START = datetime(2099, 1, 1, 1, 30, tzinfo=timezone.utc)


def _window_bounds() -> tuple[datetime, datetime]:
    """Края окна от ``_WINDOW_NOW``: past-допуск рельс назад, горизонт вперёд."""
    earliest = _WINDOW_NOW - timedelta(seconds=seeding_publisher.PAST_SCHEDULE_TOLERANCE_SECONDS)
    latest = _WINDOW_NOW + timedelta(days=seeding_publisher.START_AT_MAX_AHEAD_DAYS)
    return earliest, latest


def test_start_at_window_keeps_the_four_edges_and_refuses_a_second_past_them():
    """Края окна (#2368): ровно на past-допуске и ровно на горизонте — внутри, на секунду дальше —
    отказ. Past-допуск — тот же, что у рельс schedule, горизонт — 30 дней (публичное имя)."""
    assert seeding_publisher.START_AT_MAX_AHEAD_DAYS == 30
    assert seeding_publisher.PAST_SCHEDULE_TOLERANCE_SECONDS == 300
    earliest, latest = _window_bounds()
    edges = [
        (earliest, True),
        (earliest - timedelta(seconds=1), False),
        (latest, True),
        (latest + timedelta(seconds=1), False),
    ]
    for start, inside in edges:
        violation = seeding_publisher.start_at_window_violation(start, now=_WINDOW_NOW)
        assert (violation is None) is inside, (start, violation)


def test_start_at_window_refusal_names_both_bounds_and_the_side():
    """Отказ называет старт, оба края окна (5 мин назад, 30 дней вперёд) и то, с какой стороны он
    выпал — старт в 2099 не проходит молча («at least named»)."""
    earliest, latest = _window_bounds()
    past = seeding_publisher.start_at_window_violation(_PAST_START, now=_WINDOW_NOW)
    ahead = seeding_publisher.start_at_window_violation(_FAR_START, now=_WINDOW_NOW)

    assert past is not None and "в прошлом" in past
    assert ahead is not None and "в будущем" in ahead
    for violation, start in ((past, _PAST_START), (ahead, _FAR_START)):
        assert f"--start-at {start:%Y-%m-%d %H:%M} UTC" in violation
        assert f"{seeding_publisher.PAST_SCHEDULE_TOLERANCE_SECONDS // 60} мин" in violation
        assert f"{seeding_publisher.START_AT_MAX_AHEAD_DAYS} дней" in violation
        assert f"{earliest:%Y-%m-%d %H:%M}" in violation and f"{latest:%Y-%m-%d %H:%M}" in violation


def test_start_at_window_takes_a_naive_start_as_utc():
    """Наивный старт — UTC, как его читает CLI: вердикт тот же, что у aware-старта."""
    inside = _WINDOW_NOW + timedelta(hours=1)
    outside = _WINDOW_NOW - timedelta(days=2)

    for start in (inside, outside):
        naive = seeding_publisher.start_at_window_violation(start.replace(tzinfo=None), now=_WINDOW_NOW)
        assert naive == seeding_publisher.start_at_window_violation(start, now=_WINDOW_NOW)


def test_start_at_window_defaults_to_the_clock():
    """Без ``now`` окно считают от текущего времени: сейчас — внутри, 2020 — нет."""
    assert seeding_publisher.start_at_window_violation(datetime.now(timezone.utc)) is None
    assert seeding_publisher.start_at_window_violation(_PAST_START) is not None
