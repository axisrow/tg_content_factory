"""Черновики ответов на DM: атомарный клейм против двойной отправки (#1429).

Три слоя, fake-first (без живого Telegram):
- репозиторий: статусная машина и клейм-троица на реальном SQL (:memory:);
- хендлер воркера: клейм → отправка через фейк TelegramActionService → mark_sent;
- CLI: только постановка команды в очередь, никакой прямой отправки.

Ключевые приёмо-сдаточные инварианты эпика #1416 этапа 2.4: двойной
конкурентный клейм отправляет ровно один раз; апрув после отправки — no-op;
отклонённый черновик не отправляется никогда.
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
import typer
from telethon_floodgate import TelegramRateLimitedError

from tests.helpers import plain_terminal_text
from tg_agent.cli.commands import dm as dm_cli
from tg_agent.config import AppConfig
from tg_agent.database.repositories.dm_reply_drafts import DmReplyDraftsRepository
from tg_agent.models import (
    Account,
    DialogMessage,
    IncomingDm,
    MessagesResult,
    TelegramCommand,
    TelegramCommandStatus,
)
from tg_agent.services.dispatcher import dm_mixin
from tg_agent.services.dispatcher._errors import TelegramCommandRetryLaterError
from tg_agent.services.telegram_actions import TelegramActionClientUnavailableError
from tg_agent.services.telegram_command_dispatcher import TelegramCommandDispatcher
from tg_agent.utils.datetime import normalize_utc


async def _make_draft(db, *, status: str = "draft", incoming_dm_id: int = 1) -> int:
    """Черновик + журнальная строка; статус поднимается только легальными API."""
    await db.repos.incoming_dms.record(
        IncomingDm(
            phone="+10000000001",
            chat_id=555 + incoming_dm_id,
            message_id=incoming_dm_id,
            text="привет",
        )
    )
    draft_id, _ = await db.repos.dm_reply_drafts.create_draft(
        incoming_dm_id=incoming_dm_id,
        phone="+10000000001",
        chat_id=555 + incoming_dm_id,
        reply_text="ответ",
    )
    if status in ("approved", "sending"):
        await db.repos.dm_reply_drafts.decide(draft_id, "approved")
    if status == "rejected":
        await db.repos.dm_reply_drafts.decide(draft_id, "rejected")
    elif status == "sending":
        assert await db.repos.dm_reply_drafts.claim_for_send(draft_id)
    return draft_id


async def _make_unconfirmed_draft(db, *, incoming_dm_id: int = 1) -> int:
    """Черновик там, куда отправка попадает без id (#1981): sending → unconfirmed."""
    draft_id = await _make_draft(db, status="approved", incoming_dm_id=incoming_dm_id)
    assert await db.repos.dm_reply_drafts.claim_for_send(draft_id)
    assert await db.repos.dm_reply_drafts.mark_unconfirmed(draft_id, 0)
    return draft_id


async def _attempt_start(db, draft_id: int) -> datetime:
    """Когда попытка началась — по нашим часам (штамп клейма на строке черновика)."""
    return normalize_utc((await db.repos.dm_reply_drafts.get(draft_id)).updated_at)


def _mock_pool():
    pool = MagicMock()
    pool.clients = {}
    pool.disconnect_all = AsyncMock()
    return pool


# --------------------------------------------------------------------------- #
# Репозиторий: статусная машина
# --------------------------------------------------------------------------- #


async def test_create_draft_is_unique_per_incoming_dm(db):
    drafts = db.repos.dm_reply_drafts
    draft_id, created = await drafts.create_draft(
        incoming_dm_id=1, phone="+1", chat_id=555, reply_text="первый"
    )
    assert created is True

    same_id, created_again = await drafts.create_draft(
        incoming_dm_id=1, phone="+1", chat_id=555, reply_text="второй"
    )
    assert (same_id, created_again) == (draft_id, False)
    # Повторная генерация обновляет текст, пока черновик ещё draft.
    assert (await drafts.get(draft_id)).reply_text == "второй"


async def test_create_draft_never_touches_decided_draft(db):
    drafts = db.repos.dm_reply_drafts
    draft_id, _ = await drafts.create_draft(
        incoming_dm_id=1, phone="+1", chat_id=555, reply_text="одобрен"
    )
    await drafts.decide(draft_id, "approved")

    _, created = await drafts.create_draft(
        incoming_dm_id=1, phone="+1", chat_id=555, reply_text="переписан за спиной"
    )
    assert created is False
    assert (await drafts.get(draft_id)).reply_text == "одобрен"


async def test_double_concurrent_claim_claims_exactly_once(db):
    """Приёмо-сдаточный: два конкурентных клейма — ровно один победитель."""
    drafts = db.repos.dm_reply_drafts
    draft_id = await _make_draft(db, status="approved")

    claims = await asyncio.gather(drafts.claim_for_send(draft_id), drafts.claim_for_send(draft_id))

    assert sorted(claims) == [False, True]
    assert (await drafts.get(draft_id)).status == "sending"


async def test_approve_after_sent_is_idempotent(db):
    """Апрув после отправки не возвращает черновик в очередь отправки."""
    drafts = db.repos.dm_reply_drafts
    draft_id = await _make_draft(db, status="approved")
    assert await drafts.claim_for_send(draft_id)
    assert await drafts.mark_sent(draft_id, 4242)

    assert await drafts.decide(draft_id, "approved") is False

    sent = await drafts.get(draft_id)
    assert sent.status == "sent"
    assert sent.sent_message_id == 4242


async def test_rejected_draft_is_never_claimed(db):
    drafts = db.repos.dm_reply_drafts
    draft_id = await _make_draft(db, status="rejected")

    assert await drafts.claim_for_send(draft_id) is False
    assert (await drafts.get(draft_id)).status == "rejected"


async def test_release_claim_restores_approved_without_overwriting_sent(db):
    drafts = db.repos.dm_reply_drafts
    draft_id = await _make_draft(db, status="approved")

    assert await drafts.claim_for_send(draft_id)
    assert await drafts.release_claim(draft_id) is True
    assert (await drafts.get(draft_id)).status == "approved"
    # Повторный релиз без клейма — no-op.
    assert await drafts.release_claim(draft_id) is False

    # Откат не затирает более позднее состояние: sent поверх sending защищён.
    await drafts.claim_for_send(draft_id)
    await drafts.mark_sent(draft_id, 7)
    assert await drafts.release_claim(draft_id) is False
    assert (await drafts.get(draft_id)).status == "sent"


async def test_mark_sent_requires_active_claim(db):
    drafts = db.repos.dm_reply_drafts
    draft_id = await _make_draft(db, status="draft")

    assert await drafts.mark_sent(draft_id, 1) is False
    assert (await drafts.get(draft_id)).status == "draft"


async def test_decisions_skip_terminal_sending(db):
    """Решение владельца не трогает чужой активный клейм."""
    drafts = db.repos.dm_reply_drafts
    draft_id = await _make_draft(db, status="sending")

    for decision in ("approved", "rejected"):
        assert await drafts.decide(draft_id, decision) is False
    assert (await drafts.get(draft_id)).status == "sending"


async def test_rejecting_a_draft_cancels_its_queued_send(db):
    """#2036: a rejection revokes the send the earlier approval queued. Left pending, that
    command waited through the rejection and was delivered the moment the draft was
    approved again — without a new `send`. Another draft's command is not touched."""
    drafts = db.repos.dm_reply_drafts
    commands = db.repos.telegram_commands
    draft_id = await _make_draft(db, status="approved")
    await _make_draft(db, status="approved", incoming_dm_id=2)
    queued = await commands.create_command(
        TelegramCommand(command_type="dm.send_reply", payload={"draft_id": draft_id, "phone": "+10000000001"})
    )
    neighbours = await commands.create_command(
        TelegramCommand(
            command_type="dm.send_reply", payload={"draft_id": draft_id + 1, "phone": "+10000000001"}
        )
    )

    assert await drafts.decide(draft_id, "rejected") is True

    assert (await commands.get_command(queued)).status == TelegramCommandStatus.CANCELLED
    # The owner thinks better of it: approved again, and the old command stays cancelled.
    assert await drafts.decide(draft_id, "approved") is True
    assert (await commands.get_command(queued)).status == TelegramCommandStatus.CANCELLED
    # The queue hands out the other draft's send alone.
    claimed = await commands.claim_next_command()
    assert claimed is not None and claimed.id == neighbours
    assert await commands.claim_next_command() is None


async def test_reject_closes_an_unconfirmed_draft(db):
    """#2377: the owner who checked the chat closes an unconfirmed draft with `reject`.
    A send queued for it meanwhile is cancelled in the same transaction (#2036); a
    neighbour's command is not touched, and nothing is ever sent for the closed draft."""
    drafts = db.repos.dm_reply_drafts
    commands = db.repos.telegram_commands
    queued_for = await _make_unconfirmed_draft(db, incoming_dm_id=31)
    quiet = await _make_unconfirmed_draft(db, incoming_dm_id=32)
    neighbour = await _make_draft(db, status="approved", incoming_dm_id=33)
    queued = await commands.create_command(
        TelegramCommand(
            command_type="dm.send_reply", payload={"draft_id": queued_for, "phone": "+10000000001"}
        )
    )
    others = await commands.create_command(
        TelegramCommand(
            command_type="dm.send_reply", payload={"draft_id": neighbour, "phone": "+10000000001"}
        )
    )

    # Nothing was queued for the second draft: there is nothing to cancel, and it closes all the same.
    assert [await drafts.decide(d, "rejected") for d in (queued_for, quiet)] == [True, True]

    for draft_id in (queued_for, quiet):
        draft = await drafts.get(draft_id)
        assert (draft.status, draft.sent_message_id) == ("rejected", None)
        assert await drafts.claim_for_send(draft_id) is False
    assert (await commands.get_command(queued)).status == TelegramCommandStatus.CANCELLED
    assert (await commands.get_command(others)).status == TelegramCommandStatus.PENDING


async def test_approve_does_not_reopen_an_unconfirmed_draft(db):
    """An approval is not the verb for an unconfirmed draft: back in `approved`, the
    worker would send it like any approved draft, without the chat check."""
    drafts = db.repos.dm_reply_drafts
    draft_id = await _make_unconfirmed_draft(db, incoming_dm_id=34)

    assert await drafts.decide(draft_id, "approved") is False

    assert (await drafts.get(draft_id)).status == "unconfirmed"


async def test_unconfirmed_draft_keeps_the_stamp_of_its_attempt(db):
    """`mark_unconfirmed` leaves `updated_at` at the claim: the attempt's start by our
    clock is the floor the chat check reads (#2377), as #2063 stamps a ping before
    its send. A stamp taken after the answer would sit behind a slow send."""
    drafts = db.repos.dm_reply_drafts
    draft_id = await _make_draft(db, status="approved", incoming_dm_id=41)
    assert await drafts.claim_for_send(draft_id)
    # The send took a while: the claim's stamp is minutes before the answer came back.
    await db.execute_write(
        "UPDATE dm_reply_drafts SET updated_at = datetime('now', '-5 minutes') WHERE id = ?",
        (draft_id,),
    )
    attempt_start = (await drafts.get(draft_id)).updated_at

    assert await drafts.mark_unconfirmed(draft_id, 0) is True

    assert (await drafts.get(draft_id)).updated_at == attempt_start


async def test_claim_unconfirmed_for_send_claims_exactly_once(db):
    """The resend takes its own atomic claim (#2377): two consumers that both read the
    chat claim once; the ordinary statuses are not claimed by it."""
    drafts = db.repos.dm_reply_drafts
    draft_id = await _make_unconfirmed_draft(db, incoming_dm_id=35)
    checked = (await drafts.get(draft_id)).attempt_version

    claims = await asyncio.gather(
        drafts.claim_unconfirmed_for_send(draft_id, checked),
        drafts.claim_unconfirmed_for_send(draft_id, checked),
    )

    assert sorted(claims) == [False, True]
    assert (await drafts.get(draft_id)).status == "sending"
    for status, incoming_dm_id in (("draft", 36), ("approved", 37), ("rejected", 38)):
        other = await _make_draft(db, status=status, incoming_dm_id=incoming_dm_id)
        assert await drafts.claim_unconfirmed_for_send(other, 0) is False


async def test_a_stale_check_claims_nothing_after_another_consumer_s_new_attempt(db):
    """#2377 review: both checks read the chat and saw no reply; the first sent and
    returned to ``unconfirmed`` with a new attempt, and the second claimed the new
    state by its own old read — the reply went out twice. The claim is bound to the
    attempt version the check inspected; the version moves even within one second
    (it is a counter, not a clock), and a mark bound to a moved version writes
    nothing over the newer attempt."""
    drafts = db.repos.dm_reply_drafts
    draft_id = await _make_unconfirmed_draft(db, incoming_dm_id=61)
    checked_version = (await drafts.get(draft_id)).attempt_version

    assert await drafts.claim_unconfirmed_for_send(draft_id, checked_version) is True
    # The send came back without an id: the draft returns to unconfirmed.
    assert await drafts.mark_unconfirmed(draft_id, checked_version) is True

    # The second consumer's claim, bound to the version its own read inspected.
    assert await drafts.claim_unconfirmed_for_send(draft_id, checked_version) is False

    # A fresh read sees the moved version and claims it; a stale mark writes nothing.
    moved = (await drafts.get(draft_id)).attempt_version
    assert moved == checked_version + 1
    assert await drafts.claim_unconfirmed_for_send(draft_id, moved) is True
    assert await drafts.mark_unconfirmed(draft_id, checked_version) is False


async def test_confirm_landed_closes_an_unconfirmed_draft_with_the_id(db):
    """The chat showed the reply: `unconfirmed → sent` with the id the history gave."""
    drafts = db.repos.dm_reply_drafts
    draft_id = await _make_unconfirmed_draft(db, incoming_dm_id=39)

    assert await drafts.confirm_landed(draft_id, 4242) is True

    draft = await drafts.get(draft_id)
    assert (draft.status, draft.sent_message_id) == ("sent", 4242)
    # A draft that was never sent is not "landed": the write is guarded like the other transitions.
    approved = await _make_draft(db, status="approved", incoming_dm_id=40)
    assert await drafts.confirm_landed(approved, 1) is False
    assert (await drafts.get(approved)).status == "approved"


# --------------------------------------------------------------------------- #
# Хендлер воркера: клейм → отправка → mark_sent
# --------------------------------------------------------------------------- #


def _patched_action(send_message: AsyncMock, read_history: AsyncMock | None = None):
    """TelegramActionService в dm_mixin — единственная точка Telegram-транспорта."""
    svc_cls = MagicMock()
    svc_cls.return_value.send_message = send_message
    if read_history is not None:
        svc_cls.return_value.read_history = read_history
    return patch("tg_agent.services.dispatcher.dm_mixin.TelegramActionService", svc_cls)


def _send_result_mock(phone: str, message_id: int | None):
    return MagicMock(phone=phone, message_id=message_id)


def _history_page(messages: list[DialogMessage], chat_id: int) -> MessagesResult:
    """Одна страница истории диалога, как её возвращает read_history: старые первыми."""
    return MessagesResult(phone="+10000000001", dialog_id=chat_id, messages=messages)


def _chat_message(
    message_id: int, date: datetime, *, out: bool, chat_id: int, text: str = "сообщение"
) -> DialogMessage:
    return DialogMessage(id=message_id, dialog_id=chat_id, out=out, date=date, text=text)


async def test_handler_claims_sends_once_and_marks_sent(db):
    draft_id = await _make_draft(db, status="approved")
    send_message = AsyncMock(return_value=_send_result_mock("+10000000001", 4242))
    dispatcher = TelegramCommandDispatcher(db, _mock_pool())

    with _patched_action(send_message):
        result = await dispatcher._dispatch("dm.send_reply", {"draft_id": draft_id})

    assert result == {
        "draft_id": draft_id,
        "phone": "+10000000001",
        "message_id": 4242,
        "sent": True,
    }
    send_message.assert_awaited_once()
    # The draft's chat_id is a DM peer: the resolver must be told explicitly
    # (#1830) so a numeric id never costs a channel-first dialog sweep.
    send_message.assert_awaited_once_with(
        phone="+10000000001", recipient=556, text="ответ", is_user=True, source="dm_draft", ref="1"
    )
    draft = await db.repos.dm_reply_drafts.get(draft_id)
    assert draft.status == "sent"
    assert draft.sent_message_id == 4242


async def test_handler_rerun_after_sent_does_not_send_again(db):
    """Идемпотентный повтор команды очереди после crash между mark_sent и ack."""
    draft_id = await _make_draft(db, status="approved")
    send_message = AsyncMock(return_value=_send_result_mock("+10000000001", 4242))
    dispatcher = TelegramCommandDispatcher(db, _mock_pool())

    with _patched_action(send_message):
        await dispatcher._dispatch("dm.send_reply", {"draft_id": draft_id})
        rerun = await dispatcher._dispatch("dm.send_reply", {"draft_id": draft_id})

    assert rerun == {"draft_id": draft_id, "already_sent": True}
    send_message.assert_awaited_once()


async def test_handler_concurrent_claims_send_exactly_once(db):
    """Приёмо-сдаточный: два конкурентных потребителя — отправка ровно одна."""
    draft_id = await _make_draft(db, status="approved")
    send_message = AsyncMock(return_value=_send_result_mock("+10000000001", 4242))
    dispatcher = TelegramCommandDispatcher(db, _mock_pool())

    with _patched_action(send_message):
        results = await asyncio.gather(
            dispatcher._dispatch("dm.send_reply", {"draft_id": draft_id}),
            dispatcher._dispatch("dm.send_reply", {"draft_id": draft_id}),
            return_exceptions=True,
        )

    delivered = [r for r in results if not isinstance(r, BaseException)]
    conflict = [r for r in results if isinstance(r, TelegramCommandRetryLaterError)]
    assert len(delivered) == 1
    assert len(conflict) == 1
    send_message.assert_awaited_once()
    assert (await db.repos.dm_reply_drafts.get(draft_id)).status == "sent"


async def test_handler_rejected_draft_never_sends(db):
    draft_id = await _make_draft(db, status="rejected")
    send_message = AsyncMock()
    dispatcher = TelegramCommandDispatcher(db, _mock_pool())

    with _patched_action(send_message), pytest.raises(RuntimeError, match="draft_rejected"):
        await dispatcher._dispatch("dm.send_reply", {"draft_id": draft_id})

    send_message.assert_not_awaited()
    assert (await db.repos.dm_reply_drafts.get(draft_id)).status == "rejected"


async def test_handler_claim_conflict_requeues_not_success(db):
    """Чужой живой клейм — отложенный ретрай, не благополучное завершение."""
    draft_id = await _make_draft(db, status="sending")
    send_message = AsyncMock()
    dispatcher = TelegramCommandDispatcher(db, _mock_pool())

    with (
        _patched_action(send_message),
        pytest.raises(TelegramCommandRetryLaterError, match="claim"),
    ):
        await dispatcher._dispatch("dm.send_reply", {"draft_id": draft_id})

    send_message.assert_not_awaited()
    assert (await db.repos.dm_reply_drafts.get(draft_id)).status == "sending"


async def test_stale_claim_is_reclaimed_by_retry(db):
    """Сирота старше 10 минут реклеймится ретраем без рестарта воркера: живой
    отправитель при 120s send-timeout не может держать лизу дольше (#1566)."""
    drafts = db.repos.dm_reply_drafts
    orphan = await _make_draft(db, status="sending", incoming_dm_id=21)
    fresh_claim = await _make_draft(db, status="sending", incoming_dm_id=22)
    await db.execute_write(
        "UPDATE dm_reply_drafts SET updated_at = datetime('now', '-11 minutes') WHERE id = ?",
        (orphan,),
    )

    assert await drafts.claim_for_send(orphan) is True
    # Свежий чужой клейм не реклеймится — двойная отправка исключена.
    assert await drafts.claim_for_send(fresh_claim) is False
    assert (await drafts.get(orphan)).status == "sending"


async def test_handler_delivers_orphaned_draft_on_retry(db):
    """Сквозной: ретрай команды доставляет осиротевший черновик, а не флапает."""
    draft_id = await _make_draft(db, status="sending", incoming_dm_id=23)
    await db.execute_write(
        "UPDATE dm_reply_drafts SET updated_at = datetime('now', '-11 minutes') WHERE id = ?",
        (draft_id,),
    )
    send_message = AsyncMock(return_value=_send_result_mock("+10000000001", 4242))
    dispatcher = TelegramCommandDispatcher(db, _mock_pool())

    with _patched_action(send_message):
        result = await dispatcher._dispatch("dm.send_reply", {"draft_id": draft_id})

    assert result["message_id"] == 4242
    send_message.assert_awaited_once()
    assert (await db.repos.dm_reply_drafts.get(draft_id)).status == "sent"


async def test_reset_sending_on_startup_releases_abandoned_claim(db):
    """Lease-половина паттерна (#1036): сирота из убитого воркера возвращается
    в approved; живая свежая лиза и sent не трогаются."""
    drafts = db.repos.dm_reply_drafts
    abandoned = await _make_draft(db, status="sending", incoming_dm_id=11)
    live_claim = await _make_draft(db, status="sending", incoming_dm_id=12)
    # Тот же SQL-формат updated_at, что пишет claim (datetime('now')).
    await db.execute_write(
        "UPDATE dm_reply_drafts SET updated_at = datetime('now', '-15 minutes') WHERE id = ?",
        (abandoned,),
    )
    delivered = await _make_draft(db, status="sending", incoming_dm_id=13)
    await drafts.mark_sent(delivered, 5)
    await db.execute_write(
        "UPDATE dm_reply_drafts SET updated_at = datetime('now', '-15 minutes') WHERE id = ?",
        (delivered,),
    )

    released = await drafts.reset_sending_on_startup()

    assert released == 1
    assert (await drafts.get(abandoned)).status == "approved"
    assert (await drafts.get(live_claim)).status == "sending"
    assert (await drafts.get(delivered)).status == "sent"


@pytest.mark.parametrize("error", [ConnectionError, TelegramActionClientUnavailableError])
async def test_handler_send_failure_releases_claim(db, error):
    """Неудачная отправка возвращает черновик в approved, клейм не течёт."""
    draft_id = await _make_draft(db, status="approved")
    send_message = AsyncMock(side_effect=error("network down"))
    dispatcher = TelegramCommandDispatcher(db, _mock_pool())

    with _patched_action(send_message), pytest.raises(error, match="network down"):
        await dispatcher._dispatch("dm.send_reply", {"draft_id": draft_id})

    assert (await db.repos.dm_reply_drafts.get(draft_id)).status == "approved"


@pytest.mark.parametrize("catalog_available", [True, False], ids=["gateway", "local-mirror"])
async def test_handler_uses_active_flood_deadline(db, catalog_available):
    draft_id = await _make_draft(db, status="approved")
    phone = "+10000000001"
    deadline = datetime.now(timezone.utc) + timedelta(seconds=600)
    if catalog_available:
        accounts = AsyncMock(return_value=[{"phone": phone, "active": True, "flood_until": deadline.timestamp()}])
    else:
        await db.add_account(Account(phone=phone, session_string=""))
        await db.update_account_flood(phone, deadline)
        accounts = AsyncMock(side_effect=ConnectionError("gateway unavailable"))
    gateway = SimpleNamespace(accounts=accounts)
    dispatcher = TelegramCommandDispatcher(db, _mock_pool(), gateway=gateway)
    send_message = AsyncMock(side_effect=TelegramActionClientUnavailableError("client unavailable"))

    with _patched_action(send_message), pytest.raises(TelegramCommandRetryLaterError) as caught:
        await dispatcher._dispatch("dm.send_reply", {"draft_id": draft_id})

    assert caught.value.run_after == deadline + timedelta(seconds=1)
    assert (await db.repos.dm_reply_drafts.get(draft_id)).status == "approved"


async def test_handler_defers_a_send_refused_before_dispatch(db):
    draft_id = await _make_draft(db, status="approved")
    dispatcher = TelegramCommandDispatcher(db, _mock_pool())
    send_message = AsyncMock(side_effect=TelegramRateLimitedError("+10000000001", "send", 60))
    before = datetime.now(timezone.utc)

    with _patched_action(send_message), pytest.raises(TelegramCommandRetryLaterError) as caught:
        await dispatcher._dispatch("dm.send_reply", {"draft_id": draft_id})

    assert before + timedelta(seconds=61) <= caught.value.run_after <= (
        datetime.now(timezone.utc) + timedelta(seconds=61)
    )
    assert (await db.repos.dm_reply_drafts.get(draft_id)).status == "approved"


async def test_handler_missing_draft_raises(db):
    dispatcher = TelegramCommandDispatcher(db, _mock_pool())
    with pytest.raises(RuntimeError, match="draft_not_found"):
        await dispatcher._dispatch("dm.send_reply", {"draft_id": 999})


async def test_handler_without_a_message_id_leaves_the_draft_unconfirmed(db):
    """#1981: `sent` means the worker got a message id. A send Telegram did not
    confirm is its own state — named, and never sent again blind. #2377: a repeat
    of the command reads the chat first; the reply there closes the draft as `sent`."""
    draft_id = await _make_draft(db, status="approved")
    send_message = AsyncMock(return_value=_send_result_mock("+10000000001", None))
    dispatcher = TelegramCommandDispatcher(db, _mock_pool())

    with _patched_action(send_message), pytest.raises(RuntimeError, match="draft_delivery_unconfirmed"):
        await dispatcher._dispatch("dm.send_reply", {"draft_id": draft_id})

    draft = await db.repos.dm_reply_drafts.get(draft_id)
    assert draft.status == "unconfirmed"
    assert draft.sent_message_id is None
    landed = _chat_message(
        4242, normalize_utc(draft.updated_at) + timedelta(seconds=2), out=True, chat_id=556, text="ответ"
    )
    history = AsyncMock(
        side_effect=[_history_page([landed], 556), _history_page([], 556)]
    )

    with _patched_action(send_message, history):
        rerun = await dispatcher._dispatch("dm.send_reply", {"draft_id": draft_id})

    assert rerun == {"draft_id": draft_id, "already_sent": True, "message_id": 4242}
    send_message.assert_awaited_once()
    assert (await db.repos.dm_reply_drafts.get(draft_id)).status == "sent"


async def test_unconfirmed_draft_is_not_reopened_by_the_ordinary_verbs(db):
    """No approval and no ordinary claim reopens it: the reply may already be in the
    chat. The verbs that settle it are the worker's checked resend and the owner's reject."""
    drafts = db.repos.dm_reply_drafts
    draft_id = await _make_draft(db, status="sending")

    assert await drafts.mark_unconfirmed(draft_id, 0) is True
    assert await drafts.decide(draft_id, "approved") is False
    assert await drafts.claim_for_send(draft_id) is False
    assert await drafts.release_claim(draft_id) is False
    assert (await drafts.get(draft_id)).status == "unconfirmed"
    assert await drafts.decide(draft_id, "rejected") is True
    assert (await drafts.get(draft_id)).status == "rejected"


async def test_handler_unconfirmed_reply_that_landed_is_closed_not_resent(db):
    """#2377: `send` is run again on an unconfirmed draft and the worker reads the chat
    first. The reply is there — nothing is sent, the draft closes as `sent` with the id
    the history gave, and the registry carries the row the id-less send left missing."""
    draft_id = await _make_unconfirmed_draft(db, incoming_dm_id=51)
    chat_id = 555 + 51
    attempt = await _attempt_start(db, draft_id)
    history = AsyncMock(
        side_effect=[
            _history_page(
                [
                    _chat_message(4242, attempt + timedelta(seconds=2), out=True, chat_id=chat_id, text="ответ"),
                    _chat_message(4243, attempt + timedelta(minutes=3), out=False, chat_id=chat_id),
                ],
                chat_id,
            ),
            _history_page([], chat_id),
        ]
    )
    send_message = AsyncMock()
    dispatcher = TelegramCommandDispatcher(db, _mock_pool())

    with _patched_action(send_message, history):
        result = await dispatcher._dispatch("dm.send_reply", {"draft_id": draft_id})

    assert result == {"draft_id": draft_id, "already_sent": True, "message_id": 4242}
    send_message.assert_not_awaited()
    assert history.await_count == 2
    assert history.await_args.kwargs["phone"] == "+10000000001"
    assert history.await_args.kwargs["chat_id"] == chat_id
    draft = await db.repos.dm_reply_drafts.get(draft_id)
    assert (draft.status, draft.sent_message_id) == ("sent", 4242)
    rows = await db.repos.sent_messages.list(phone="+10000000001", source="dm_draft")
    assert [(row["message_id"], row["ref"], row["text"]) for row in rows] == [(4242, str(draft_id), "ответ")]


async def test_handler_unconfirmed_reply_that_never_landed_is_sent_once(db):
    """Nothing of ours in the chat since the attempt — an earlier reply of ours is
    older than it, the contact's answer is not ours: the reply goes out, exactly once."""
    draft_id = await _make_unconfirmed_draft(db, incoming_dm_id=52)
    chat_id = 555 + 52
    attempt = await _attempt_start(db, draft_id)
    history = AsyncMock(
        return_value=_history_page(
            [
                _chat_message(4200, attempt - timedelta(minutes=5), out=True, chat_id=chat_id),
                _chat_message(4241, attempt + timedelta(seconds=1), out=False, chat_id=chat_id),
            ],
            chat_id,
        )
    )
    send_message = AsyncMock(return_value=_send_result_mock("+10000000001", 4242))
    dispatcher = TelegramCommandDispatcher(db, _mock_pool())

    with _patched_action(send_message, history):
        result = await dispatcher._dispatch("dm.send_reply", {"draft_id": draft_id})

    assert result == {
        "draft_id": draft_id,
        "phone": "+10000000001",
        "message_id": 4242,
        "sent": True,
    }
    send_message.assert_awaited_once()
    history.assert_awaited_once()
    draft = await db.repos.dm_reply_drafts.get(draft_id)
    assert (draft.status, draft.sent_message_id) == ("sent", 4242)


@pytest.mark.parametrize(
    ("refusal", "expected"),
    [
        (ConnectionError("network down"), ConnectionError),
        # A guard's refusal is translated, as for any send: the command waits for its deadline.
        (TelegramRateLimitedError("+10000000001", "send", 60), TelegramCommandRetryLaterError),
    ],
    ids=["unknown-outcome", "local-guard"],
)
async def test_handler_resend_that_did_not_go_out_leaves_the_draft_unconfirmed(db, refusal, expected):
    """The resend fails or a guard refuses it: the draft returns to `unconfirmed`, never
    to `approved` — the next `send` reads the chat again instead of sending blind."""
    draft_id = await _make_unconfirmed_draft(db, incoming_dm_id=58)
    chat_id = 555 + 58
    attempt = await _attempt_start(db, draft_id)
    history = AsyncMock(
        return_value=_history_page(
            [
                _chat_message(4200, attempt - timedelta(minutes=5), out=False, chat_id=chat_id),
                _chat_message(4241, attempt + timedelta(seconds=1), out=False, chat_id=chat_id),
            ],
            chat_id,
        )
    )
    send_message = AsyncMock(side_effect=refusal)
    dispatcher = TelegramCommandDispatcher(db, _mock_pool())

    with _patched_action(send_message, history), pytest.raises(expected):
        await dispatcher._dispatch("dm.send_reply", {"draft_id": draft_id})

    send_message.assert_awaited_once()
    draft = await db.repos.dm_reply_drafts.get(draft_id)
    assert (draft.status, draft.sent_message_id) == ("unconfirmed", None)


async def test_handler_unconfirmed_check_walks_back_to_the_attempt(db):
    """A busy chat: the first page is all newer than the attempt, the page after it
    reaches past it. The walk reads two pages, finds the reply on the second and
    sends nothing."""
    draft_id = await _make_unconfirmed_draft(db, incoming_dm_id=53)
    chat_id = 555 + 53
    attempt = await _attempt_start(db, draft_id)
    history = AsyncMock(
        side_effect=[
            _history_page(
                [
                    _chat_message(5001, attempt + timedelta(seconds=30), out=False, chat_id=chat_id),
                    _chat_message(5002, attempt + timedelta(seconds=60), out=False, chat_id=chat_id),
                    _chat_message(5003, attempt + timedelta(seconds=90), out=False, chat_id=chat_id),
                ],
                chat_id,
            ),
            _history_page(
                [
                    _chat_message(4999, attempt - timedelta(minutes=5), out=False, chat_id=chat_id),
                    _chat_message(5000, attempt + timedelta(seconds=1), out=True, chat_id=chat_id, text="ответ"),
                ],
                chat_id,
            ),
        ]
    )
    send_message = AsyncMock()
    dispatcher = TelegramCommandDispatcher(db, _mock_pool())

    with _patched_action(send_message, history):
        result = await dispatcher._dispatch("dm.send_reply", {"draft_id": draft_id})

    assert result == {"draft_id": draft_id, "already_sent": True, "message_id": 5000}
    send_message.assert_not_awaited()
    assert [call.kwargs["offset_id"] for call in history.await_args_list] == [0, 5001]


async def test_handler_unconfirmed_an_unrelated_earlier_reply_is_not_the_send(db):
    """#2377 review: an earlier reply of ours inside the clock slack is not
    evidence — the window holds it, the reply's text matches none of it, and
    the check refuses as ambiguous instead of recording the foreign id and
    never sending."""
    draft_id = await _make_unconfirmed_draft(db, incoming_dm_id=61)
    chat_id = 555 + 61
    attempt = await _attempt_start(db, draft_id)
    unrelated = _chat_message(
        6001, attempt - timedelta(seconds=30), out=True, chat_id=chat_id, text="другой ответ"
    )
    history = AsyncMock(
        side_effect=[_history_page([unrelated], chat_id), _history_page([], chat_id)]
    )
    send_message = AsyncMock()
    dispatcher = TelegramCommandDispatcher(db, _mock_pool())

    with (
        _patched_action(send_message, history),
        pytest.raises(RuntimeError, match="draft_unconfirmed_ambiguous"),
    ):
        await dispatcher._dispatch("dm.send_reply", {"draft_id": draft_id})

    send_message.assert_not_awaited()
    assert (await db.repos.dm_reply_drafts.get(draft_id)).status == "unconfirmed"


async def test_handler_unconfirmed_the_matching_reply_wins_over_a_bystander(db):
    """#2377 review: the reply matching the draft's text is the send even when
    an unrelated outgoing message of ours shares the window."""
    draft_id = await _make_unconfirmed_draft(db, incoming_dm_id=62)
    chat_id = 555 + 62
    attempt = await _attempt_start(db, draft_id)
    bystander = _chat_message(
        6101, attempt + timedelta(seconds=5), out=True, chat_id=chat_id, text="другое сообщение"
    )
    reply = _chat_message(
        6102, attempt + timedelta(seconds=9), out=True, chat_id=chat_id, text="ответ"
    )
    history = AsyncMock(
        side_effect=[_history_page([bystander, reply], chat_id), _history_page([], chat_id)]
    )
    send_message = AsyncMock()
    dispatcher = TelegramCommandDispatcher(db, _mock_pool())

    with _patched_action(send_message, history):
        result = await dispatcher._dispatch("dm.send_reply", {"draft_id": draft_id})

    assert result == {"draft_id": draft_id, "already_sent": True, "message_id": 6102}
    send_message.assert_not_awaited()


async def test_handler_unconfirmed_two_matching_replies_refuse_as_ambiguous(db):
    """#2377 review (paging): a candidate on the first page does not end the
    walk — a second match on the next page is a real double send, and the
    verdict is ambiguous, never the first one."""
    draft_id = await _make_unconfirmed_draft(db, incoming_dm_id=63)
    chat_id = 555 + 63
    attempt = await _attempt_start(db, draft_id)
    history = AsyncMock(
        side_effect=[
            _history_page(
                [_chat_message(6201, attempt + timedelta(seconds=9), out=True, chat_id=chat_id, text="ответ")],
                chat_id,
            ),
            _history_page(
                [_chat_message(6200, attempt + timedelta(seconds=4), out=True, chat_id=chat_id, text="ответ")],
                chat_id,
            ),
            _history_page([], chat_id),
        ]
    )
    send_message = AsyncMock()
    dispatcher = TelegramCommandDispatcher(db, _mock_pool())

    with (
        _patched_action(send_message, history),
        pytest.raises(RuntimeError, match="draft_unconfirmed_ambiguous"),
    ):
        await dispatcher._dispatch("dm.send_reply", {"draft_id": draft_id})

    send_message.assert_not_awaited()
    assert (await db.repos.dm_reply_drafts.get(draft_id)).status == "unconfirmed"


async def test_handler_unconfirmed_a_page_of_another_dialog_fails_closed(db):
    """#2377 review: the chat check resolves channel-first on a cache miss —
    a page from a dialog that is not the DM the reply sends to says nothing
    about this reply, populated or empty, and the check fails closed before
    using any of it."""
    draft_id = await _make_unconfirmed_draft(db, incoming_dm_id=64)
    attempt = await _attempt_start(db, draft_id)
    foreign = _chat_message(
        6301, attempt + timedelta(seconds=9), out=True, chat_id=-1006301, text="ответ"
    )
    send_message = AsyncMock()
    dispatcher = TelegramCommandDispatcher(db, _mock_pool())

    # A populated page of another dialog.
    history = AsyncMock(return_value=_history_page([foreign], -1006301))
    with (
        _patched_action(send_message, history),
        pytest.raises(RuntimeError, match="draft_unconfirmed_wrong_chat"),
    ):
        await dispatcher._dispatch("dm.send_reply", {"draft_id": draft_id})

    # An empty page of another dialog fails closed the same way.
    history = AsyncMock(return_value=_history_page([], -1006301))
    with (
        _patched_action(send_message, history),
        pytest.raises(RuntimeError, match="draft_unconfirmed_wrong_chat"),
    ):
        await dispatcher._dispatch("dm.send_reply", {"draft_id": draft_id})

    send_message.assert_not_awaited()
    assert (await db.repos.dm_reply_drafts.get(draft_id)).status == "unconfirmed"


async def test_handler_unconfirmed_check_refuses_to_decide_past_its_page_budget(db):
    """A chat too busy to reach the attempt within the page budget: the command fails
    saying so — nothing is sent, and the draft stays unconfirmed for the owner to settle."""
    draft_id = await _make_unconfirmed_draft(db, incoming_dm_id=54)
    chat_id = 555 + 54
    attempt = await _attempt_start(db, draft_id)
    history = AsyncMock(
        side_effect=[
            _history_page(
                [
                    _chat_message(
                        10_000 - page * 50 - n, attempt + timedelta(minutes=10), out=False, chat_id=chat_id
                    )
                    for n in range(50)
                ],
                chat_id,
            )
            for page in range(dm_mixin._UNCONFIRMED_MAX_PAGES + 1)
        ]
    )
    send_message = AsyncMock()
    dispatcher = TelegramCommandDispatcher(db, _mock_pool())

    with (
        _patched_action(send_message, history),
        pytest.raises(RuntimeError, match="draft_unconfirmed_undecided"),
    ):
        await dispatcher._dispatch("dm.send_reply", {"draft_id": draft_id})

    send_message.assert_not_awaited()
    assert history.await_count == dm_mixin._UNCONFIRMED_MAX_PAGES
    assert (await db.repos.dm_reply_drafts.get(draft_id)).status == "unconfirmed"


async def test_handler_unconfirmed_draft_without_an_attempt_stamp_is_not_decided(db):
    """No stamp, no floor: the check cannot say whether the reply landed, so nothing is
    read on a guess and nothing is sent — the command fails saying so."""
    draft_id = await _make_unconfirmed_draft(db, incoming_dm_id=59)
    await db.execute_write("UPDATE dm_reply_drafts SET updated_at = NULL WHERE id = ?", (draft_id,))
    history = AsyncMock()
    send_message = AsyncMock()
    dispatcher = TelegramCommandDispatcher(db, _mock_pool())

    with (
        _patched_action(send_message, history),
        pytest.raises(RuntimeError, match="draft_unconfirmed_undecided"),
    ):
        await dispatcher._dispatch("dm.send_reply", {"draft_id": draft_id})

    history.assert_not_awaited()
    send_message.assert_not_awaited()
    assert (await db.repos.dm_reply_drafts.get(draft_id)).status == "unconfirmed"


async def test_handler_unconfirmed_check_refused_by_a_guard_defers_the_command(db):
    """The chat read is refused by a local guard: nothing was sent and nothing changed.
    The command waits for the guard's deadline, as a refused send does."""
    draft_id = await _make_unconfirmed_draft(db, incoming_dm_id=55)
    history = AsyncMock(side_effect=TelegramRateLimitedError("+10000000001", "history", 60))
    send_message = AsyncMock()
    dispatcher = TelegramCommandDispatcher(db, _mock_pool())
    before = datetime.now(timezone.utc)

    with _patched_action(send_message, history), pytest.raises(TelegramCommandRetryLaterError) as caught:
        await dispatcher._dispatch("dm.send_reply", {"draft_id": draft_id})

    assert before + timedelta(seconds=61) <= caught.value.run_after
    send_message.assert_not_awaited()
    assert (await db.repos.dm_reply_drafts.get(draft_id)).status == "unconfirmed"


async def test_handler_unconfirmed_landed_but_left_unconfirmed_meanwhile(db):
    """The draft moved on between the chat read and the closing write: the command is
    deferred and a retry reads the new state; nothing is sent here."""
    draft_id = await _make_unconfirmed_draft(db, incoming_dm_id=56)
    chat_id = 555 + 56
    attempt = await _attempt_start(db, draft_id)
    landed = _chat_message(4242, attempt + timedelta(seconds=2), out=True, chat_id=chat_id, text="ответ")
    history = AsyncMock(
        side_effect=[_history_page([landed], chat_id), _history_page([], chat_id)]
    )
    send_message = AsyncMock()
    dispatcher = TelegramCommandDispatcher(db, _mock_pool())

    with (
        _patched_action(send_message, history),
        patch.object(DmReplyDraftsRepository, "confirm_landed", AsyncMock(return_value=False)),
        pytest.raises(TelegramCommandRetryLaterError, match="chat check"),
    ):
        await dispatcher._dispatch("dm.send_reply", {"draft_id": draft_id})

    send_message.assert_not_awaited()
    assert (await db.repos.dm_reply_drafts.get(draft_id)).status == "unconfirmed"


async def test_handler_unconfirmed_landed_reports_a_draft_settled_as_sent_meanwhile(db):
    """Another consumer closed it as `sent` first: the answer is the one a rerun after
    a send gets — nothing is sent, and the registry keeps the one row the message has."""
    draft_id = await _make_unconfirmed_draft(db, incoming_dm_id=57)
    chat_id = 555 + 57
    attempt = await _attempt_start(db, draft_id)
    landed = _chat_message(4242, attempt + timedelta(seconds=2), out=True, chat_id=chat_id, text="ответ")
    history = AsyncMock(
        side_effect=[_history_page([landed], chat_id), _history_page([], chat_id)]
    )
    send_message = AsyncMock()
    dispatcher = TelegramCommandDispatcher(db, _mock_pool())

    async def settled_by_someone_else(draft_id_: int, message_id: int) -> bool:
        await db.execute_write(
            "UPDATE dm_reply_drafts SET status = 'sent', sent_message_id = ? WHERE id = ?",
            (message_id, draft_id_),
        )
        return False

    with (
        _patched_action(send_message, history),
        patch.object(
            DmReplyDraftsRepository, "confirm_landed", AsyncMock(side_effect=settled_by_someone_else)
        ),
    ):
        result = await dispatcher._dispatch("dm.send_reply", {"draft_id": draft_id})

    assert result == {"draft_id": draft_id, "already_sent": True}
    send_message.assert_not_awaited()
    rows = await db.repos.sent_messages.list(phone="+10000000001", source="dm_draft")
    assert [row["message_id"] for row in rows] == [4242]


# --------------------------------------------------------------------------- #
# CLI: только очередь, никакой прямой отправки
# --------------------------------------------------------------------------- #


def _reopen(db):
    """Переоткрыть закрытый fixture-инстанс для инспекции (паттерн handoff-тестов)."""
    if db._connection.db is None:
        asyncio.run(db.initialize())


def _run_dm_impl(coro_factory, cli_db, capsys):
    """impl закрывает БД в finally — каждый вызов начинает с переоткрытия."""
    _reopen(cli_db)
    config = AppConfig()

    async def fake_init_db(_):
        return config, cli_db

    with patch("tg_agent.cli.commands.dm.runtime.init_db", side_effect=fake_init_db):
        dm_cli.run_async(coro_factory())
    return capsys.readouterr().out


def _commands(db):
    _reopen(db)
    return asyncio.run(db.repos.telegram_commands.list_commands(limit=10))


def test_cli_send_enqueues_dm_send_reply(cli_db, capsys):
    draft_id = asyncio.run(_make_draft(cli_db, status="approved"))

    out = _run_dm_impl(lambda: dm_cli.send_impl("cfg", draft_id=draft_id), cli_db, capsys)

    assert f"#{draft_id}" in out
    # phone в payload (#1581): generic queue log печатает аккаунт, а не '-'.
    assert [(c.command_type, c.payload, c.status) for c in _commands(cli_db)] == [
        (
            "dm.send_reply",
            {"draft_id": draft_id, "phone": "+10000000001"},
            TelegramCommandStatus.PENDING,
        )
    ]


def test_cli_send_deduplicates_pending_command(cli_db, capsys):
    draft_id = asyncio.run(_make_draft(cli_db, status="approved"))

    _run_dm_impl(lambda: dm_cli.send_impl("cfg", draft_id=draft_id), cli_db, capsys)
    _run_dm_impl(lambda: dm_cli.send_impl("cfg", draft_id=draft_id), cli_db, capsys)

    assert len(_commands(cli_db)) == 1


def test_cli_send_guards_statuses(cli_db, capsys):
    draft_id = asyncio.run(_make_draft(cli_db, status="rejected"))

    # Отклонённый: не approved — команда не ставится (exit 1, причина на stderr, #1965).
    with pytest.raises(typer.Exit):
        _run_dm_impl(lambda: dm_cli.send_impl("cfg", draft_id=draft_id), cli_db, capsys)
    captured = capsys.readouterr()
    assert "нужен апрув" in captured.err
    assert "нужен апрув" not in captured.out
    assert _commands(cli_db) == []

    # Отправленный: идемпотентный повтор без второй команды.
    _reopen(cli_db)
    asyncio.run(cli_db.repos.dm_reply_drafts.decide(draft_id, "approved"))
    _run_dm_impl(lambda: dm_cli.send_impl("cfg", draft_id=draft_id), cli_db, capsys)
    _reopen(cli_db)
    asyncio.run(cli_db.repos.dm_reply_drafts.claim_for_send(draft_id))
    asyncio.run(cli_db.repos.dm_reply_drafts.mark_sent(draft_id, 11))

    out = _run_dm_impl(lambda: dm_cli.send_impl("cfg", draft_id=draft_id), cli_db, capsys)
    assert "уже отправлен" in out
    assert len(_commands(cli_db)) == 1


def test_cli_reject_then_approve_leaves_nothing_for_the_worker_to_send(cli_db, capsys):
    """#2036, the issue's steps with the worker down: approve → send → reject → approve,
    and no second `send`. The re-approval alone must not hand the worker the old command."""
    draft_id = asyncio.run(_make_draft(cli_db, status="approved"))
    _run_dm_impl(lambda: dm_cli.send_impl("cfg", draft_id=draft_id), cli_db, capsys)
    _run_dm_impl(lambda: dm_cli.decide_impl("cfg", draft_id=draft_id, decision="rejected"), cli_db, capsys)
    _run_dm_impl(lambda: dm_cli.decide_impl("cfg", draft_id=draft_id, decision="approved"), cli_db, capsys)

    _reopen(cli_db)
    queued = asyncio.run(cli_db.repos.telegram_commands.claim_next_command())

    assert queued is None
    assert asyncio.run(cli_db.repos.dm_reply_drafts.get(draft_id)).status == "approved"
    # An operator who does want it sent says so again: that is a new command.
    _run_dm_impl(lambda: dm_cli.send_impl("cfg", draft_id=draft_id), cli_db, capsys)
    assert [command.status for command in _commands(cli_db)] == [
        TelegramCommandStatus.PENDING, TelegramCommandStatus.CANCELLED
    ]


def test_cli_send_on_an_unconfirmed_draft_queues_the_chat_check(cli_db, capsys):
    """#2377: `send` on an unconfirmed draft is not refused any more — it queues the
    command whose run reads the chat and sends only what is not there (#1981)."""
    draft_id = asyncio.run(_make_unconfirmed_draft(cli_db))

    out = _run_dm_impl(lambda: dm_cli.send_impl("cfg", draft_id=draft_id), cli_db, capsys)

    assert "без подтверждения" in out
    assert "истори" in out
    assert [(c.command_type, c.payload, c.status) for c in _commands(cli_db)] == [
        (
            "dm.send_reply",
            {"draft_id": draft_id, "phone": "+10000000001"},
            TelegramCommandStatus.PENDING,
        )
    ]


def test_cli_reject_closes_an_unconfirmed_draft(cli_db, capsys):
    """The owner who checked the chat closes it: `unconfirmed → rejected`, exit 0."""
    draft_id = asyncio.run(_make_unconfirmed_draft(cli_db))

    out = _run_dm_impl(
        lambda: dm_cli.decide_impl("cfg", draft_id=draft_id, decision="rejected"), cli_db, capsys
    )

    assert "unconfirmed → rejected" in out
    _reopen(cli_db)
    assert asyncio.run(cli_db.repos.dm_reply_drafts.get(draft_id)).status == "rejected"


def test_cli_approve_on_an_unconfirmed_draft_refuses_and_names_the_verbs(cli_db, capsys):
    """An approval cannot settle the state: the reason on stderr, exit 1, the two verbs
    that can — and the draft untouched."""
    draft_id = asyncio.run(_make_unconfirmed_draft(cli_db))

    with pytest.raises(typer.Exit) as excinfo:
        _run_dm_impl(
            lambda: dm_cli.decide_impl("cfg", draft_id=draft_id, decision="approved"), cli_db, capsys
        )

    assert excinfo.value.exit_code == 1
    captured = capsys.readouterr()
    assert captured.out == ""
    assert "dm drafts send" in captured.err
    assert "dm drafts reject" in captured.err
    _reopen(cli_db)
    assert asyncio.run(cli_db.repos.dm_reply_drafts.get(draft_id)).status == "unconfirmed"


def test_cli_list_shows_the_state_an_unconfirmed_draft_is_in(cli_db, capsys):
    """`list` names the state its verbs settle, and the id once the chat check found the reply."""
    draft_id = asyncio.run(_make_unconfirmed_draft(cli_db))

    out = _run_dm_impl(lambda: dm_cli.list_impl("cfg", status=None, limit=100), cli_db, capsys)
    assert "unconfirmed" in out

    _reopen(cli_db)
    asyncio.run(cli_db.repos.dm_reply_drafts.confirm_landed(draft_id, 4242))
    out = _run_dm_impl(lambda: dm_cli.list_impl("cfg", status=None, limit=100), cli_db, capsys)
    assert "unconfirmed" not in out
    assert "sent" in out
    assert "4242" in out


def test_cli_approve_is_idempotent_report(cli_db, capsys):
    draft_id = asyncio.run(_make_draft(cli_db))

    out = _run_dm_impl(
        lambda: dm_cli.decide_impl("cfg", draft_id=draft_id, decision="approved"),
        cli_db,
        capsys,
    )
    assert "draft → approved" in out

    out = _run_dm_impl(
        lambda: dm_cli.decide_impl("cfg", draft_id=draft_id, decision="approved"),
        cli_db,
        capsys,
    )
    assert "остался в статусе 'approved'" in out


def test_cli_list_prints_drafts(cli_db, capsys):
    asyncio.run(_make_draft(cli_db))

    out = _run_dm_impl(lambda: dm_cli.list_impl("cfg", status=None, limit=100), cli_db, capsys)
    assert "draft" in out


def _drafts_list(cli_db, *argv):
    """The Typer command's result: exit 2 for a usage error is decided at that layer (#2347)."""
    from typer.testing import CliRunner

    from tg_agent.cli.typer_app import app

    _reopen(cli_db)
    config = AppConfig()

    async def fake_init_db(_):
        return config, cli_db

    # The command body closes the DB in its ``finally``; one DB for every call of a test.
    with (
        patch("tg_agent.cli.commands.dm.runtime.init_db", side_effect=fake_init_db),
        patch.object(cli_db, "close", new=AsyncMock()),
    ):
        return CliRunner().invoke(app, ["dm", "drafts", "list", *argv])


def test_cli_list_mistyped_status_is_a_usage_error_not_an_empty_list(cli_db):
    """#2347: ``--status aproved`` is refused with exit 2; the declared name still filters."""
    draft_id = asyncio.run(_make_draft(cli_db))

    listed = _drafts_list(cli_db, "--status", "draft")
    assert listed.exit_code == 0, listed.output
    # The table's first column is the draft id.
    assert {int(line.split()[0]) for line in listed.stdout.splitlines() if line[:1].isdigit()} == {draft_id}

    typo = _drafts_list(cli_db, "--status", "aproved")

    assert typo.exit_code == 2
    # Rich draws the usage error — on CI with every dash of the flag styled apart and
    # wrapped in a box: the refusal is read without the rendering (#2347).
    shown = plain_terminal_text(typo.output)
    assert "--status" in shown and "aproved" in shown
    assert "No reply drafts found." not in typo.stdout


# --------------------------------------------------------------------------- #
# #1581: черновик разбирает журнальную строку; статус слушателя/догона в CLI
# --------------------------------------------------------------------------- #

def test_cli_create_marks_journal_processed(cli_db, capsys):
    """dm drafts create — потребитель флага processed: черновик создан → строка
    журнала разобрана, счётчик unprocessed в статусе слушателя честен."""
    _reopen(cli_db)
    asyncio.run(
        cli_db.repos.incoming_dms.record(
            IncomingDm(phone="+10000000001", chat_id=555, message_id=7, text="привет")
        )
    )

    out = _run_dm_impl(
        lambda: dm_cli.create_impl(
            "cfg", incoming_dm_id=1, text="ответ", phone=None, chat_id=None
        ),
        cli_db,
        capsys,
    )
    assert "создан" in out

    _reopen(cli_db)
    assert asyncio.run(cli_db.repos.incoming_dms.count_unprocessed()) == 0


async def _journal_rotates(db) -> int:
    """The 24h cleanup takes the first message's row; the next message is journaled."""
    await db.execute_write("UPDATE incoming_dms SET received_at = datetime('now', '-25 hours')")
    await db.repos.incoming_dms.prune_expired()
    await db.repos.incoming_dms.record(
        IncomingDm(phone="+10000000001", chat_id=555, message_id=101, text="второе")
    )
    return (await db.repos.incoming_dms.list())[0].id


async def _drafts_and_unprocessed(db):
    drafts = sorted((d.id, d.incoming_dm_id, d.status) for d in await db.repos.dm_reply_drafts.list_drafts())
    return drafts, await db.repos.incoming_dms.count_unprocessed()


def test_cli_create_drafts_a_new_message_after_the_journal_rotated(cli_db, capsys):
    """#2078: черновик переживает свою журнальную строку (24ч). Новое сообщение не
    получает номер строки старого и не наследует его черновик: раньше `create`
    отвечала «уже существует» с exit 0 и помечала новое входящее обработанным без
    его собственного черновика."""
    asyncio.run(
        cli_db.repos.incoming_dms.record(
            IncomingDm(phone="+10000000001", chat_id=555, message_id=100, text="первое")
        )
    )
    _run_dm_impl(
        lambda: dm_cli.create_impl("cfg", incoming_dm_id=1, text="ответ", phone=None, chat_id=None),
        cli_db,
        capsys,
    )
    _run_dm_impl(lambda: dm_cli.decide_impl("cfg", draft_id=1, decision="approved"), cli_db, capsys)
    _reopen(cli_db)
    new_id = asyncio.run(_journal_rotates(cli_db))
    assert asyncio.run(_drafts_and_unprocessed(cli_db)) == ([(1, 1, "approved")], 1)

    out = _run_dm_impl(
        lambda: dm_cli.create_impl(
            "cfg", incoming_dm_id=new_id, text="второй ответ", phone=None, chat_id=None
        ),
        cli_db,
        capsys,
    )

    assert "создан" in out
    _reopen(cli_db)
    assert asyncio.run(_drafts_and_unprocessed(cli_db)) == ([(1, 1, "approved"), (2, new_id, "draft")], 0)


def test_cli_create_refuses_a_phone_that_is_no_account(cli_db, capsys):
    """#2364: `--phone` is checked where it is given. A draft for a number that is
    no account was created at exit 0, approved and queued, and only the worker's
    `dm.send_reply` failed it (`client unavailable`) — putting the draft back to
    `approved` like any queued reply."""
    stranger = "+79000000009"

    with pytest.raises(typer.Exit) as excinfo:
        _run_dm_impl(
            lambda: dm_cli.create_impl(
                "cfg", incoming_dm_id=1, text="ответ", phone=stranger, chat_id=900000001
            ),
            cli_db,
            capsys,
        )

    assert excinfo.value.exit_code == 1
    captured = capsys.readouterr()
    assert f"Account {stranger} is not an account of this project." in captured.err
    assert captured.out == ""
    _reopen(cli_db)
    assert asyncio.run(cli_db.repos.dm_reply_drafts.list_drafts()) == []


def _publish_listener_snapshot(db, *, payload=None):
    from tg_agent.models import RuntimeSnapshot

    return asyncio.run(
        db.repos.runtime_snapshots.upsert_snapshot(
            RuntimeSnapshot(
                snapshot_type="dm_listener_status",
                payload=payload
                or {
                    "running": True,
                    "accounts": {
                        "+10000000001": {
                            "attached": True,
                            "updates_received": 3,
                            "last_update_at": "2026-10-20T12:00:00+00:00",
                            "seconds_since_update": 1.5,
                        }
                    },
                    "unprocessed": 2,
                    "timestamp": "2026-10-20T12:00:00+00:00",
                    "catchup": {
                        "running": False,
                        "last_runs": {
                            "+10000000001": {
                                "dialogs": 4,
                                "stored": 2,
                                "already": 1,
                                "finished_at": "2026-10-20T11:59:00+00:00",
                            }
                        },
                    },
                },
            )
        )
    )


def test_cli_status_reports_snapshot_and_settings(cli_db, capsys):
    """dm status показывает реальное состояние: снимок слушателя + эффективные
    настройки догона (#1581)."""
    _reopen(cli_db)
    _publish_listener_snapshot(cli_db)
    asyncio.run(
        cli_db.set_setting("dm_catchup", '{"mode": "full", "staleness_sec": 60}')
    )

    out = _run_dm_impl(lambda: dm_cli.status_impl("cfg"), cli_db, capsys)

    assert "Running: yes" in out
    assert "Unprocessed: 2" in out
    assert "+10000000001" in out
    assert "Mode: full" in out
    assert "staleness: 60s" in out
    assert "dialogs=4" in out  # исход последнего прохода догона


def test_cli_status_without_snapshot_is_honest(cli_db, capsys):
    out = _run_dm_impl(lambda: dm_cli.status_impl("cfg"), cli_db, capsys)
    assert "No dm_listener_status snapshot" in out
    assert "Mode: journal_only" in out  # настройки читаются и без воркера


def test_cli_status_invalid_settings_loud_error(cli_db, capsys):
    """Битая настройка догона — громкий чистый статус-ошибкой, не молчание."""
    _reopen(cli_db)
    asyncio.run(cli_db.set_setting("dm_catchup", "{битый json"))

    with pytest.raises(typer.Exit):
        _run_dm_impl(lambda: dm_cli.status_impl("cfg"), cli_db, capsys)
    # Причина — на stderr (#1965); снимок слушателя остаётся результатом на stdout.
    captured = capsys.readouterr()
    assert "INVALID" in captured.err
    assert "dm_catchup" in captured.err
    assert "INVALID" not in captured.out


def test_cli_journal_list_prints_rows(cli_db, capsys):
    asyncio.run(_make_draft(cli_db))

    out = _run_dm_impl(
        lambda: dm_cli.journal_list_impl("cfg", limit=100, offset=0), cli_db, capsys
    )
    assert "+10000000001" in out
    assert "Chat" in out


def test_cli_journal_list_empty(cli_db, capsys):
    out = _run_dm_impl(
        lambda: dm_cli.journal_list_impl("cfg", limit=100, offset=0), cli_db, capsys
    )
    assert "empty" in out


def test_cli_archive_list_prints_rows(cli_db, capsys):
    async def _seed():
        from tg_agent.models import DmMessage

        await cli_db.repos.dm_messages.record(
            DmMessage(phone="+10000000001", chat_id=42, message_id=1, out=False, text="архивное")
        )

    asyncio.run(_seed())

    out = _run_dm_impl(
        lambda: dm_cli.archive_list_impl("cfg", phone=None, chat_id=None, limit=100),
        cli_db,
        capsys,
    )
    assert "архивное" in out
    assert "ID" in out and "Dir" in out


def test_cli_archive_list_filters_by_chat(cli_db, capsys):
    async def _seed():
        from tg_agent.models import DmMessage

        await cli_db.repos.dm_messages.record(
            DmMessage(phone="+10000000001", chat_id=42, message_id=1, text="наш")
        )
        await cli_db.repos.dm_messages.record(
            DmMessage(phone="+10000000001", chat_id=43, message_id=2, text="чужой")
        )

    asyncio.run(_seed())

    out = _run_dm_impl(
        lambda: dm_cli.archive_list_impl("cfg", phone=None, chat_id=42, limit=100),
        cli_db,
        capsys,
    )
    assert "наш" in out and "чужой" not in out


def test_cli_archive_list_answers_the_freshest_message_first(cli_db, capsys):
    """#2040: the listener archived a December message; a backfill then stored a November
    page. `--limit 1` answered that page — the insertion order, not the fresh history."""
    async def _seed():
        from tg_agent.models import DmMessage

        await cli_db.repos.dm_messages.record(
            DmMessage(
                phone="+10000000001", chat_id=42, message_id=1, out=False, text="свежее",
                message_date=datetime(2026, 12, 3, 9, 0, tzinfo=timezone.utc),
            )
        )
        await cli_db.repos.dm_messages.record(
            DmMessage(
                phone="+10000000001", chat_id=43, message_id=2, out=True, text="старое",
                message_date=datetime(2026, 11, 21, 9, 0, tzinfo=timezone.utc),
            )
        )

    asyncio.run(_seed())

    out = _run_dm_impl(
        lambda: dm_cli.archive_list_impl("cfg", phone=None, chat_id=None, limit=1), cli_db, capsys
    )

    assert "свежее" in out
    assert "старое" not in out
