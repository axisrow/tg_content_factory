"""Тесты PingMonitorService: затухающая прогрессия и правило тишины (#1415).

Прогрессия — чистая функция, юнит без БД. Поведение run_due — на моках бандла и
TelegramActionService (никакой живой Telegram).
"""

from __future__ import annotations

import asyncio
import logging
from datetime import datetime, timedelta, timezone
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from telethon_floodgate import TelegramRateLimitedError

from tg_agent.models import DialogMessage, MessagesResult, PingMonitor
from tg_agent.services.ping_monitor_service import (
    PingMonitorService,
    _next_threshold_days,
)
from tg_agent.services.telegram_actions import SendMessageResult

NOW = datetime(2026, 10, 17, 12, 0, tzinfo=timezone.utc)
# What the live history read of an id that is no dialog raises (#2365).
_NO_DIALOG = "Cannot find any entity corresponding to 900000002"
# One page of history settles a send that awaits its verdict (#2063).
_LOOKBACK = 50


@pytest.fixture(autouse=True)
def _frozen_now():
    """run_due() берёт datetime.now() из своего модуля — замораживаем на NOW."""
    with patch("tg_agent.services.ping_monitor_service.datetime") as fake_dt:
        fake_dt.now.return_value = NOW
        yield


def _monitor(**overrides) -> PingMonitor:
    defaults: dict[str, Any] = dict(
        id=1,
        phone="+1234",
        dialog_id=777,
        silence_threshold_days=30,
        nudge_text="привет, как ты?",
        cycle_count=0,
        is_active=True,
    )
    defaults.update(overrides)
    return PingMonitor(**defaults)


def _repo(monitors: list[PingMonitor] | None = None) -> MagicMock:
    repo = MagicMock()
    repo.create = AsyncMock(return_value=1)
    repo.list = AsyncMock(return_value=monitors or [])
    repo.get = AsyncMock(return_value=None)
    repo.update = AsyncMock()
    repo.delete = AsyncMock()
    return repo


def _actions(last_message: DialogMessage | None, *, dialog_id: int = 777) -> MagicMock:
    """A `TelegramActionService` double: the history read answers ``dialog_id`` — the dialog
    the monitor names, as the live read does (#2340 review: the service judges that)."""
    actions = MagicMock()
    actions.read_history = AsyncMock(
        return_value=MessagesResult(
            phone="+1234",
            dialog_id=dialog_id,
            messages=[last_message] if last_message else [],
        )
    )
    # Подтверждённая отправка: Telegram ответил id сообщения.
    actions.send_message = AsyncMock(return_value=SendMessageResult(phone="+1234", message_id=5001))
    return actions


def _msg(out: bool, minutes_ago: int) -> DialogMessage:
    return DialogMessage(
        id=10,
        dialog_id=777,
        out=out,
        date=NOW - timedelta(minutes=minutes_ago),
        text="...",
    )


# --- затухающая прогрессия (чистая функция) ---


@pytest.mark.parametrize(
    ("base_days", "cycle_count", "expected"),
    [
        (30, 0, 30),   # базовый порог
        (30, 1, 1),    # +1 день после 1-го пинга
        (30, 2, 7),    # +7 дней
        (30, 3, 30),   # +30 дней
        (30, 4, 30),   # далее каждые 30 дней
        (30, 10, 30),  # бессрочно
        (7, 0, 7),     # base_days параметризуем
        (7, 2, 7),     # шаг прогрессии от base не зависит
    ],
)
def test_next_threshold_days_progression(base_days, cycle_count, expected):
    assert _next_threshold_days(base_days, cycle_count) == expected


# --- CRUD-делегирование ---


async def test_crud_delegates_to_repo():
    repo = _repo()
    service = PingMonitorService(repo, MagicMock())
    monitor = _monitor()

    assert await service.create_monitor(monitor) == 1
    repo.create.assert_awaited_once_with(monitor)
    await service.get_monitor(1)
    repo.get.assert_awaited_once_with(1)
    await service.list_monitors(active_only=True)
    repo.list.assert_awaited_once_with(True)
    await service.update_monitor(1, nudge_text="новый")
    repo.update.assert_awaited_once_with(1, nudge_text="новый")
    await service.delete_monitor(1)
    repo.delete.assert_awaited_once_with(1)


# --- run_due: правило тишины ---


async def test_run_due_contact_replied_resets_cycle_without_ping():
    monitor = _monitor(cycle_count=3, silence_threshold_days=30)
    repo = _repo([monitor])
    actions = _actions(_msg(out=False, minutes_ago=5))
    service = PingMonitorService(repo, actions)

    result = await service.run_due()

    assert result.checked == 1
    actions.send_message.assert_not_awaited()
    repo.update.assert_awaited_once_with(
        1,
        cycle_count=0,
        last_incoming_message_at=NOW - timedelta(minutes=5),
        last_checked_at=NOW,
        error="",
    )


async def test_run_due_outgoing_below_threshold_no_ping():
    # Моё сообщение 10 дней назад, базовый порог 30 — тишины ещё недостаточно.
    monitor = _monitor(cycle_count=0, silence_threshold_days=30)
    repo = _repo([monitor])
    actions = _actions(_msg(out=True, minutes_ago=10 * 24 * 60))
    service = PingMonitorService(repo, actions)

    result = await service.run_due()

    assert result.checked == 1
    actions.send_message.assert_not_awaited()
    repo.update.assert_awaited_once_with(
        1,
        last_outgoing_message_at=NOW - timedelta(minutes=10 * 24 * 60),
        last_checked_at=NOW,
        error="",
    )


async def test_run_due_first_ping_after_base_threshold():
    monitor = _monitor(cycle_count=0, silence_threshold_days=30)
    repo = _repo([monitor])
    # Моё сообщение 31 день назад, пингов не было → порог base=30 пройден.
    actions = _actions(_msg(out=True, minutes_ago=31 * 24 * 60))
    service = PingMonitorService(repo, actions)

    result = await service.run_due()

    assert result.checked == 1
    actions.send_message.assert_awaited_once_with(
        phone="+1234", recipient=777, text="привет, как ты?", is_user=True,
        source="ping", ref="1",
    )
    update_kwargs = repo.update.call_args.kwargs
    assert update_kwargs["cycle_count"] == 1
    assert update_kwargs["last_nudge_sent_at"] == NOW
    assert "nudge_unconfirmed_at" not in update_kwargs  # a confirmed send leaves no marker


async def test_run_due_second_ping_one_day_after_first():
    first_ping = NOW - timedelta(days=2)
    monitor = _monitor(cycle_count=1, silence_threshold_days=30, last_nudge_sent_at=first_ping)
    repo = _repo([monitor])
    # Последнее сообщение — мой пинг двухдневной давности; цикл 1 → +1 день.
    actions = _actions(_msg(out=True, minutes_ago=2 * 24 * 60))
    service = PingMonitorService(repo, actions)

    await service.run_due()

    actions.send_message.assert_awaited_once()
    assert repo.update.call_args.kwargs["cycle_count"] == 2


async def test_run_due_second_ping_not_yet_due():
    first_ping = NOW - timedelta(hours=12)
    monitor = _monitor(cycle_count=1, silence_threshold_days=30, last_nudge_sent_at=first_ping)
    repo = _repo([monitor])
    actions = _actions(_msg(out=True, minutes_ago=12 * 60))
    service = PingMonitorService(repo, actions)

    await service.run_due()

    actions.send_message.assert_not_awaited()


async def test_run_due_reply_older_than_recent_own_message_uses_own_message_anchor():
    # Старый пинг (40 дней назад), затем моё новое сообщение 31 день назад:
    # отсчёт — от свежего сообщения, не от старой метки пинга.
    monitor = _monitor(
        cycle_count=1,
        silence_threshold_days=30,
        last_nudge_sent_at=NOW - timedelta(days=40),
    )
    repo = _repo([monitor])
    actions = _actions(_msg(out=True, minutes_ago=31 * 24 * 60))
    service = PingMonitorService(repo, actions)

    await service.run_due()

    actions.send_message.assert_awaited_once()


async def test_run_due_empty_dialog_just_checks_in():
    # Пустая история — ветка успеха: прошлая ошибка (flood wait и т.п.) очищается.
    monitor = _monitor()
    repo = _repo([monitor])
    actions = _actions(None)
    service = PingMonitorService(repo, actions)

    result = await service.run_due()

    assert result.checked == 1
    actions.send_message.assert_not_awaited()
    repo.update.assert_awaited_once_with(1, last_checked_at=NOW, error="")


async def test_run_due_error_on_one_monitor_does_not_stop_others():
    failing = _monitor(id=1)
    healthy = _monitor(id=2)
    repo = _repo([failing, healthy])
    actions = MagicMock()
    call_count = {"n": 0}

    async def read_history(**kwargs):
        call_count["n"] += 1
        if call_count["n"] == 1:
            raise RuntimeError("flood wait")
        return MessagesResult(
            phone="+1234",
            dialog_id=777,
            messages=[_msg(out=True, minutes_ago=40 * 24 * 60)],
        )

    actions.read_history = AsyncMock(side_effect=read_history)
    actions.send_message = AsyncMock()
    service = PingMonitorService(repo, actions)

    result = await service.run_due()

    assert result.checked == 1
    error_calls = [
        c for c in repo.update.call_args_list if c.kwargs.get("error") == "flood wait"
    ]
    assert len(error_calls) == 1
    actions.send_message.assert_awaited_once()  # здоровый монитор дошёл до пинга


async def test_run_due_send_failure_records_error_without_cycle_bump():
    monitor = _monitor()
    repo = _repo([monitor])
    actions = _actions(_msg(out=True, minutes_ago=31 * 24 * 60))
    actions.send_message = AsyncMock(side_effect=RuntimeError("cannot send"))
    service = PingMonitorService(repo, actions)

    result = await service.run_due()

    # Ошибка записи обновления — монитор не считается проверенным, но
    # cycle_count не растёт: ретрай на следующем прогоне снова пришлёт пинг.
    assert result.checked == 0
    last_update = repo.update.call_args.kwargs
    assert last_update["error"] == "cannot send"
    assert "cycle_count" not in last_update


# --- отправка без id: не «доставлено» и не слепой повтор (#2063) ---


def _own(minutes_ago: int, message_id: int = 12) -> DialogMessage:
    """Сообщение с нашей стороны с текстом пинга."""
    return DialogMessage(
        id=message_id,
        dialog_id=777,
        out=True,
        date=NOW - timedelta(minutes=minutes_ago),
        text="привет, как ты?",
    )


def _history(actions: MagicMock, *messages: DialogMessage) -> MagicMock:
    """Тот же двойник `read_history`, что в бою: сообщения от старых к новым."""
    actions.read_history = AsyncMock(
        return_value=MessagesResult(phone="+1234", dialog_id=777, messages=list(messages))
    )
    return actions


def _marker_cleared(repo: MagicMock) -> bool:
    return any(call.kwargs.get("clear_nudge_unconfirmed") for call in repo.update.call_args_list)


def _delivered_state(repo: MagicMock) -> list[dict]:
    """Аргументы обновлений, которые ставили метку отправки."""
    return [c.kwargs for c in repo.update.call_args_list if "last_nudge_sent_at" in c.kwargs]


async def test_send_without_a_message_id_is_kept_apart_from_the_sent_state():
    """#2063: транспорт ответил, но без id сообщения — Telegram не подтвердил
    пинг. Прежний код считал его отправленным: цикл рос, ставилась метка, и
    контакт оставался без пинга на сутки. Теперь исход зафиксирован отдельно."""
    monitor = _monitor()
    repo = _repo([monitor])
    actions = _actions(_msg(out=True, minutes_ago=31 * 24 * 60))
    actions.send_message = AsyncMock(return_value=SendMessageResult(phone="+1234", message_id=None))

    result = await PingMonitorService(repo, actions).run_due()

    assert result.checked == 1
    actions.send_message.assert_awaited_once()
    final = repo.update.call_args.kwargs
    assert final["nudge_unconfirmed_at"] == NOW
    assert "cycle_count" not in final
    assert "last_nudge_sent_at" not in final
    assert final["error"]  # неопределённый исход записан


async def test_next_check_does_not_ping_twice_when_the_nudge_had_landed():
    """Пинг без id на самом деле ушёл: он в истории с датой после попытки.
    Состояние «отправлено» применяется по истории — второго пинга нет."""
    landed_at = NOW - timedelta(minutes=59)
    monitor = _monitor(nudge_unconfirmed_at=NOW - timedelta(hours=1))
    repo = _repo([monitor])
    actions = _history(_actions(None), _msg(out=True, minutes_ago=31 * 24 * 60), _own(59, message_id=13))

    result = await PingMonitorService(repo, actions).run_due()

    assert result.checked == 1
    actions.read_history.assert_awaited_once_with(phone="+1234", chat_id=777, limit=_LOOKBACK)
    actions.send_message.assert_not_awaited()
    delivered = _delivered_state(repo)
    assert [kwargs["cycle_count"] for kwargs in delivered] == [1]
    assert delivered[0]["last_nudge_sent_at"] == landed_at
    assert _marker_cleared(repo)


async def test_several_outgoing_messages_in_the_window_confirm_nothing():
    """#2377 review: the unconfirmed window holds several of our outgoing messages
    (another one on each side of the attempt) — the check cannot name the nudge:
    it confirms neither, sends nothing, and the flag stays for the next check."""
    monitor = _monitor(nudge_unconfirmed_at=NOW - timedelta(hours=1))
    repo = _repo([monitor])
    actions = _history(
        _actions(None),
        _msg(out=True, minutes_ago=31 * 24 * 60),
        _own(61, message_id=11),  # a minute after the attempt: inside the window
        _own(59, message_id=12),  # a minute before it: inside the clock slack
    )

    result = await PingMonitorService(repo, actions).run_due()

    assert result.checked == 1
    assert result.failures == ()
    actions.read_history.assert_awaited_once_with(phone="+1234", chat_id=777, limit=_LOOKBACK)
    actions.send_message.assert_not_awaited()
    assert not _marker_cleared(repo)
    assert _delivered_state(repo) == []


async def test_our_message_sent_long_after_the_attempt_does_not_blur_the_nudge(caplog):
    """#2429 review: the window has a ceiling — the send timeout. The nudge landed
    a minute after the attempt; our later outgoing (the owner's manual reply) is
    not part of the attempt: the nudge is confirmed by its timestamp, no warning
    is written, and the flag is cleared. Before the ceiling such a message made
    every later check ambiguous forever."""
    landed_at = NOW - timedelta(minutes=59)
    monitor = _monitor(nudge_unconfirmed_at=NOW - timedelta(hours=1))
    repo = _repo([monitor])
    actions = _history(
        _actions(None),
        _msg(out=True, minutes_ago=31 * 24 * 60),
        _own(59, message_id=13),  # a minute after the attempt: the nudge
        _own(5, message_id=14),  # an hour later: outside the send-timeout ceiling
    )

    with caplog.at_level("WARNING", logger="tg_agent.services.ping_monitor_service"):
        result = await PingMonitorService(repo, actions).run_due()

    assert result.checked == 1
    assert result.failures == ()
    actions.send_message.assert_not_awaited()
    delivered = _delivered_state(repo)
    assert [kwargs["cycle_count"] for kwargs in delivered] == [1]
    assert delivered[0]["last_nudge_sent_at"] == landed_at
    assert _marker_cleared(repo)
    assert not [
        r
        for r in caplog.records
        if r.name == "tg_agent.services.ping_monitor_service" and r.levelno >= logging.WARNING
    ]


async def test_reply_after_a_landed_unconfirmed_nudge_resets_the_cycle():
    """Пинг ушёл, и контакт уже ответил: отправка по истории, прогрессия сброшена."""
    landed_at = NOW - timedelta(minutes=59)
    reply_at = NOW - timedelta(minutes=5)
    monitor = _monitor(nudge_unconfirmed_at=NOW - timedelta(hours=1))
    repo = _repo([monitor])
    reply = DialogMessage(id=14, dialog_id=777, out=False, date=reply_at, text="...")
    actions = _history(
        _actions(None),
        _msg(out=True, minutes_ago=31 * 24 * 60),
        _own(59, message_id=13),
        reply,
    )

    result = await PingMonitorService(repo, actions).run_due()

    assert result.checked == 1
    actions.send_message.assert_not_awaited()
    delivered = _delivered_state(repo)
    assert delivered[0]["cycle_count"] == 1
    assert delivered[0]["last_nudge_sent_at"] == landed_at
    final = repo.update.call_args.kwargs
    assert final["cycle_count"] == 0
    assert final["last_incoming_message_at"] == reply_at
    assert _marker_cleared(repo)


async def test_next_check_sends_the_nudge_once_when_it_never_landed():
    """Пинга в истории нет — он не ушёл. Один повтор на следующем прогоне."""
    monitor = _monitor(nudge_unconfirmed_at=NOW - timedelta(hours=1))
    repo = _repo([monitor])
    actions = _history(_actions(None), _msg(out=True, minutes_ago=31 * 24 * 60))

    result = await PingMonitorService(repo, actions).run_due()

    assert result.checked == 1
    actions.read_history.assert_awaited_once_with(phone="+1234", chat_id=777, limit=_LOOKBACK)
    actions.send_message.assert_awaited_once()
    final = repo.update.call_args.kwargs
    assert final["cycle_count"] == 1
    assert final["last_nudge_sent_at"] == NOW
    assert _marker_cleared(repo)


async def test_reply_after_an_unconfirmed_nudge_resets_the_cycle_without_pinging():
    """Контакт ответил — вопрос «ушёл ли пинг» снят: прогрессия сбрасывается."""
    monitor = _monitor(cycle_count=2, nudge_unconfirmed_at=NOW - timedelta(hours=1))
    repo = _repo([monitor])
    actions = _history(_actions(None), _msg(out=False, minutes_ago=5))

    result = await PingMonitorService(repo, actions).run_due()

    assert result.checked == 1
    actions.send_message.assert_not_awaited()
    final = repo.update.call_args.kwargs
    assert final["cycle_count"] == 0
    assert _marker_cleared(repo)


async def test_failed_history_read_leaves_the_unconfirmed_nudge_to_the_next_check():
    """Вердикт даёт только история: пока она не прочитана, отметка стоит."""
    monitor = _monitor(nudge_unconfirmed_at=NOW - timedelta(hours=1))
    repo = _repo([monitor])
    actions = _actions(None)
    actions.read_history = AsyncMock(side_effect=RuntimeError("flood wait"))

    result = await PingMonitorService(repo, actions).run_due()

    assert result.checked == 0
    assert repo.update.call_args.kwargs["error"] == "flood wait"
    assert not _marker_cleared(repo)
    actions.send_message.assert_not_awaited()


# --- a check that failed is the run's failure, not an unchecked monitor (#2365) ---


async def test_run_due_reports_a_monitor_whose_check_failed():
    """#2365: a check that raised comes back to the caller — the monitor and the
    reason the row keeps — and is not counted as checked. `ping run-due` and the
    PING_DUE task read it; the other monitors are still checked."""
    failing = _monitor(id=1, phone="+79000000001", dialog_id=900000002)
    healthy = _monitor(id=2, phone="+79000000002", dialog_id=900000003)
    repo = _repo([failing, healthy])
    actions = MagicMock()
    read: list[int] = []

    async def read_history(**kwargs):
        read.append(kwargs["chat_id"])
        if kwargs["chat_id"] == 900000002:
            raise ValueError(_NO_DIALOG)
        return MessagesResult(phone="+79000000002", dialog_id=900000003, messages=[])

    actions.read_history = AsyncMock(side_effect=read_history)
    actions.send_message = AsyncMock()
    service = PingMonitorService(repo, actions)

    result = await service.run_due()

    assert (result.checked, result.failed) == (1, 1)
    assert [failure.describe() for failure in result.failures] == [
        f"monitor #1 (phone +79000000001, dialog 900000002): {_NO_DIALOG}"
    ]
    # The reason is on the row too — `ping list` prints it.
    repo.update.assert_any_call(1, error=_NO_DIALOG, last_checked_at=NOW)
    assert read == [900000002, 900000003]


async def test_run_due_names_the_class_of_a_failure_without_a_message():
    """A message-less exception is its class name — on the row and in the report,
    never an empty reason (#1968)."""
    repo = _repo([_monitor(id=3, phone="+79000000003", dialog_id=900000004)])
    actions = _actions(None)
    actions.read_history = AsyncMock(side_effect=asyncio.TimeoutError())

    result = await PingMonitorService(repo, actions).run_due()

    assert result.failures[0].error == "TimeoutError"
    assert repo.update.call_args.kwargs["error"] == "TimeoutError"


async def test_run_due_describes_a_guard_refusal_with_its_receipt():
    """A check the flood guard refused is reported with the curated receipt — the
    retry deadline (#1828) — on the row and in the report, not the raw text."""
    repo = _repo([_monitor(id=4, phone="+79000000004", dialog_id=900000005)])
    actions = _actions(None)
    actions.read_history = AsyncMock(side_effect=TelegramRateLimitedError("+79000000004", "default", 497.0))

    result = await PingMonitorService(repo, actions).run_due()

    assert result.failures[0].error == "refused by the local flood guard; retry in 497s"
    assert repo.update.call_args.kwargs["error"] == "refused by the local flood guard; retry in 497s"


async def test_run_due_logs_a_failed_check_as_one_line(caplog):
    """The failure is reported, not a traceback in the log: one WARNING line naming
    the monitor and the reason, as `PhotoAutoUploadService.run_job` does."""
    repo = _repo([_monitor(id=1, phone="+79000000001", dialog_id=900000002)])
    actions = _actions(None)
    actions.read_history = AsyncMock(side_effect=ValueError(_NO_DIALOG))
    service = PingMonitorService(repo, actions)

    with caplog.at_level(logging.WARNING, logger="tg_agent.services.ping_monitor_service"):
        await service.run_due()

    records = [r for r in caplog.records if r.name == "tg_agent.services.ping_monitor_service"]
    assert [(r.levelname, r.exc_info) for r in records] == [("WARNING", None)]
    message = records[0].getMessage()
    assert "monitor_id=1" in message
    assert _NO_DIALOG in message


# --- a gateway project: who may ping the dialog (#2340) ---

ACCOUNT = "+79000000001"  # the account a shared gateway grants this project
CONTACT = 900000001  # a personal dialog of ACCOUNT
NEWS = -1001900000107  # a broadcast channel (marked id): no dialog to ping
_REFUSAL = (
    f"another project owns automatic replies in this dialog; "
    f"gateway reply-owner {ACCOUNT} {CONTACT} claims it for this project once it is released"
)


def _guard(answer):
    """A reply-owner guard double: ``answer`` is what it says for every dialog —
    ``None`` (this project may send there) or the reason it may not (#2340)."""

    async def guard(phone, dialog_id):
        return answer

    return guard


async def test_run_due_pings_an_unclaimed_dialog_of_a_granted_account():
    """#2340: a personal dialog nobody claimed is the account's own chat. The guard
    of a gateway project answers None for it, and the ping goes out — it used to be
    refused like a dialog another project owned, with a log line blaming that project."""
    repo = _repo([_monitor(phone=ACCOUNT, dialog_id=CONTACT)])
    actions = _actions(_msg(out=True, minutes_ago=31 * 24 * 60), dialog_id=CONTACT)
    service = PingMonitorService(repo, actions, auto_reply_guard=_guard(None))

    result = await service.run_due()

    assert (result.checked, result.failed) == (1, 0)
    actions.send_message.assert_awaited_once_with(
        phone=ACCOUNT, recipient=CONTACT, text="привет, как ты?", is_user=True,
        source="ping", ref="1",
    )
    assert repo.update.call_args.kwargs["cycle_count"] == 1


async def test_run_due_keeps_the_refusal_of_a_dialog_on_the_row_and_names_it(caplog):
    """#2340: a dialog another project owns is still not pinged, and the refusal is
    visible: the guard's reason on the monitor's row (`ping list` prints it) and in
    one log line. It used to be an INFO line of the service's own wording and a row
    with `error` empty — a healthy monitor that never pinged."""
    repo = _repo([_monitor(phone=ACCOUNT, dialog_id=CONTACT)])
    actions = _actions(_msg(out=True, minutes_ago=31 * 24 * 60), dialog_id=CONTACT)
    service = PingMonitorService(repo, actions, auto_reply_guard=_guard(_REFUSAL))

    with caplog.at_level(logging.WARNING, logger="tg_agent.services.ping_monitor_service"):
        result = await service.run_due()

    assert result.checked == 1  # a refusal is a skip the row reports, not a failed check
    actions.send_message.assert_not_awaited()
    assert repo.update.call_args.kwargs == {"error": _REFUSAL}
    assert "last_nudge_sent_at" not in repo.update.call_args.kwargs
    records = [r for r in caplog.records if r.name == "tg_agent.services.ping_monitor_service"]
    assert [(r.levelname, r.exc_info) for r in records] == [("WARNING", None)]
    assert f"ping 1 skipped: {_REFUSAL}" in records[0].getMessage()


async def test_run_due_is_not_asked_for_a_dialog_that_is_not_due():
    """The guard judges a dialog the threshold made due alone: a quiet chat below it
    ends its check before the gateway is asked."""
    guard = AsyncMock(return_value=_REFUSAL)
    repo = _repo([_monitor(phone=ACCOUNT, dialog_id=CONTACT)])
    actions = _actions(_msg(out=True, minutes_ago=5), dialog_id=CONTACT)
    service = PingMonitorService(repo, actions, auto_reply_guard=guard)

    await service.run_due()

    guard.assert_not_awaited()
    actions.send_message.assert_not_awaited()
    assert repo.update.call_args.kwargs["error"] == ""


async def test_run_due_a_guard_that_cannot_answer_is_a_failed_check():
    """The gateway refusing the check is no skip: the check fails with the reason
    (#2365) — an unanswered question is never read as a permission or a refusal."""
    repo = _repo([_monitor(phone=ACCOUNT, dialog_id=CONTACT)])
    actions = _actions(_msg(out=True, minutes_ago=31 * 24 * 60), dialog_id=CONTACT)

    async def guard(phone, dialog_id):
        raise RuntimeError("gateway unavailable")

    service = PingMonitorService(repo, actions, auto_reply_guard=guard)

    result = await service.run_due()

    assert (result.checked, result.failed) == (0, 1)
    actions.send_message.assert_not_awaited()
    assert repo.update.call_args.kwargs["error"] == "gateway unavailable"


BARE_CHANNEL = 2000000001  # a channel's bare id: a positive number the dialog cache holds no row for


@pytest.mark.parametrize(
    ("read_as", "kind"), [(-1002000000001, "channel"), (-2000000001, "group")], ids=["channel", "group"]
)
@pytest.mark.parametrize("in_gateway_project", [False, True], ids=["standalone", "gateway"])
async def test_run_due_sends_nothing_where_the_history_answers_another_peer(
    in_gateway_project, read_as, kind, caplog
):
    """#2340 review: a positive id the dialog cache does not hold passes for a personal
    dialog by its form alone — and so past the unclaimed check — but the history read
    resolves the number as the channel or the group it is and answers with the marked
    id. Its messages are not used, the gateway is not asked, and nothing is sent: the
    nudge path asks for a user, and a user under that number is somebody else."""
    repo = _repo([_monitor(phone=ACCOUNT, dialog_id=BARE_CHANNEL)])
    actions = _actions(_msg(out=True, minutes_ago=31 * 24 * 60), dialog_id=read_as)
    actions.read_history.return_value = actions.read_history.return_value.model_copy(update={"dialog_type": kind})
    # The cache holds no row for the number: to the guard its form says a personal dialog.
    guard = AsyncMock(return_value=None)
    service = PingMonitorService(repo, actions, auto_reply_guard=guard if in_gateway_project else None)

    with caplog.at_level(logging.WARNING, logger="tg_agent.services.ping_monitor_service"):
        result = await service.run_due()

    refusal = (
        f"the history of dialog {BARE_CHANNEL} was read as a {kind} ({read_as}), not as the personal "
        f"dialog the monitor names: a ping goes to a user alone; `ping delete 1` removes the monitor"
    )
    assert (result.checked, result.failed) == (1, 0)  # a refusal the row reports, not a failed check
    guard.assert_not_awaited()
    actions.send_message.assert_not_awaited()
    assert repo.update.call_args.kwargs == {"error": refusal}
    records = [r for r in caplog.records if r.name == "tg_agent.services.ping_monitor_service"]
    assert [(r.levelname, r.exc_info) for r in records] == [("WARNING", None)]
    assert f"ping 1 skipped: {refusal}" in records[0].getMessage()
