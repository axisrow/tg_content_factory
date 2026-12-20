"""DM reply-draft command handler (#1429).

Domain: ``dm.send_reply`` — worker-only delivery of an owner-approved reply
draft. The claim/act/commit order mirrors the moderation publish path: the
atomic DB claim (``status='sending'``) is the one gate against a double send,
the irreversible Telegram write happens only after it wins, and a failed send
releases the claim without overwriting a later state.

An unconfirmed draft (#1981 — Telegram answered the send without a message id)
is settled by the same command (#2377): the owner's next ``send`` makes the
worker read the chat first, and the reply goes out only when nothing of ours
landed there since the attempt.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import TYPE_CHECKING, Any

from telethon_floodgate import TelegramRateLimitedError

from tg_agent.models import DialogMessage, DmReplyDraft
from tg_agent.services.dispatcher._errors import TelegramCommandRetryLaterError
from tg_agent.services.sent_registry import record_send
from tg_agent.services.telegram_actions import TelegramActionClientUnavailableError, TelegramActionService
from tg_agent.services.unconfirmed_send import attempt_floor, landed_since
from tg_agent.utils.datetime import normalize_utc

if TYPE_CHECKING:
    from tg_agent.services.dispatcher._base import _DispatcherProtocol

    _Base = _DispatcherProtocol
else:
    _Base = object

# Повтор команды, чей клейм держит чужой потребитель: живой конкурент успеет
# дойти до mark_sent, и ретрай увидит already_sent.
_CLAIM_CONFLICT_RETRY_SEC = 60

# Сверка чата неподтверждённого черновика (#2377): история читается страницами
# назад до места попытки — чат ответа по определению живой, и одной страницы
# может не хватить. Бюджет — потолок запросов: начало попытки, не достигнутое
# за него, значит «не решить», а не «не дошло».
_UNCONFIRMED_PAGE = 50
_UNCONFIRMED_MAX_PAGES = 10


class DmCommandsMixin(_Base):
    """``dm.*`` command handlers."""

    async def _handle_dm_send_reply(self, payload: dict[str, Any]) -> dict[str, Any]:
        drafts = self._db.repos.dm_reply_drafts
        draft_id = int(payload["draft_id"])
        draft = await drafts.get(draft_id)
        if draft is None:
            raise RuntimeError("draft_not_found")
        # Идемпотентный повтор команды (ретрай очереди после crash между
        # mark_sent и признанием команды): черновик уже доставлен.
        if draft.status == "sent":
            return {"draft_id": draft_id, "already_sent": True}
        if draft.status == "rejected":
            raise RuntimeError("draft_rejected")
        resend = draft.status == "unconfirmed"
        if resend:
            # A send Telegram never confirmed (#1981): the chat decides (#2377) —
            # the reply found there closes the draft, nothing is sent twice.
            settled = await self._settle_unconfirmed(draft, draft_id)
            if settled is not None:
                return settled
            # Нашего в чате нет: ответ уходит — под собственным атомарным клеймом,
            # привязанным к прочитанной версии попытки (#2377 review): конкурентный
            # потребитель, ушедший в новую попытку между этим чтением и клеймом,
            # продвинул версию, и второй клейм получает 0 строк вместо повторной
            # отправки.
            claimed = await drafts.claim_unconfirmed_for_send(draft_id, draft.attempt_version)
        else:
            # Атомарный клейм: второй конкурентный потребитель получает False —
            # двойная отправка невозможна (#1429). Не «успех»: команда уходит в
            # отложенный ретрай, иначе чужой live-клейм завершал бы команду
            # благополучно, а черновик ждал бы живого отправителя.
            claimed = await drafts.claim_for_send(draft_id)
        if not claimed:
            raise TelegramCommandRetryLaterError(
                run_after=datetime.now(timezone.utc) + timedelta(seconds=_CLAIM_CONFLICT_RETRY_SEC),
                reason="draft already claimed by another consumer",
                result_payload={"draft_id": draft_id, "state": "claim_conflict"},
            )
        try:
            result = await TelegramActionService(self._pool, db=self._db).send_message(
                phone=draft.phone,
                recipient=draft.chat_id,
                text=draft.reply_text,
                is_user=True,  # DM-диалог: не пробовать канал первым (#1830)
                source="dm_draft",
                ref=str(draft_id),
            )
        except BaseException as exc:
            if resend:
                # Черновик уже был неподтверждённым, и этот исход не известен
                # точнее: он возвращается туда, где следующий `send` снова
                # сверит чат, — в approved его отправил бы вслепую.
                await drafts.mark_unconfirmed(draft_id, draft.attempt_version)
            else:
                await drafts.release_claim(draft_id)
            if not isinstance(exc, (TelegramRateLimitedError, TelegramActionClientUnavailableError)):
                raise
            deferred = await self._deferred(exc, draft.phone, f"send from {draft.phone}")
            raise deferred from exc
        if result.message_id is None:
            # Telegram answered without a message id (#1981). `sent` claims a
            # delivered message; the reply may or may not be in the chat, so the
            # draft ends in its own state — never sent again blind, and the
            # command fails instead of reporting a delivery nobody confirmed.
            # The owner settles it: `send` again (the chat is read first) or `reject`.
            await drafts.mark_unconfirmed(draft_id, draft.attempt_version)
            raise RuntimeError(
                f"draft_delivery_unconfirmed: draft #{draft_id} was not confirmed by Telegram "
                "(no message id in the answer); check the chat — run `dm drafts send` again "
                "to resend it after the chat is read, or `dm drafts reject` to close it"
            )
        marked = await drafts.mark_sent(draft_id, result.message_id)
        return {
            "draft_id": draft_id,
            "phone": result.phone,
            "message_id": result.message_id,
            "sent": marked,
        }

    async def _settle_unconfirmed(self, draft: DmReplyDraft, draft_id: int) -> dict[str, Any] | None:
        """Чат решает, ушёл ли ответ неподтверждённого черновика (#2377).

        Ответ в истории с момента попытки — черновик закрывается как ``sent`` с
        его id, а реестр отправленных получает строку, которой отправка без id
        не оставила; ничего не отправляется. ``None`` — нашего в чате нет,
        отправка продолжается. Чтение, отказанное локальным гардом, откладывает
        команду на его срок — черновик не тронут; начало попытки, не достигнутое
        за бюджет страниц, — ошибка «не решить», отправки нет.
        """
        if draft.updated_at is None:
            # Без штампа попытки нет пола сверки: «не решить», а не наугад.
            raise RuntimeError(
                f"draft_unconfirmed_undecided: draft #{draft_id} carries no attempt stamp — "
                "nothing was sent"
            )
        try:
            landed, dialog_id, ambiguous = await self._landed_reply(draft, draft.updated_at)
        except (TelegramRateLimitedError, TelegramActionClientUnavailableError) as exc:
            deferred = await self._deferred(exc, draft.phone, f"chat check for draft #{draft_id}")
            raise deferred from exc
        if ambiguous:
            raise RuntimeError(
                f"draft_unconfirmed_ambiguous: the attempt at {normalize_utc(draft.updated_at).isoformat()} "
                "holds outgoing messages in the chat the check cannot name as this reply "
                "(several of ours in the window, or none matching the reply's text) — "
                "nothing was sent and the draft stays unconfirmed"
            )
        if landed is None:
            return None
        # Реестр — первым: строка истинна, пока сообщение в чате, и уникальный
        # индекс держит её одной; закрытие черновика повторяется ретраем.
        await record_send(
            self._db,
            phone=draft.phone,
            entity=dialog_id,
            recipient=draft.chat_id,
            message_ids=[landed.id],
            text=draft.reply_text,
            source="dm_draft",
            ref=str(draft_id),
            sent_at=normalize_utc(landed.date),
        )
        drafts = self._db.repos.dm_reply_drafts
        if not await drafts.confirm_landed(draft_id, landed.id):
            settled = await drafts.get(draft_id)
            if settled is not None and settled.status == "sent":
                # Другой потребитель закрыл его первым — тот же ответ, что и
                # повтор после отправки.
                return {"draft_id": draft_id, "already_sent": True}
            raise TelegramCommandRetryLaterError(
                run_after=datetime.now(timezone.utc) + timedelta(seconds=_CLAIM_CONFLICT_RETRY_SEC),
                reason=f"draft #{draft_id} left unconfirmed during the chat check",
                result_payload={"draft_id": draft_id, "state": "chat_check_conflict"},
            )
        return {"draft_id": draft_id, "already_sent": True, "message_id": landed.id}

    async def _landed_reply(
        self, draft: DmReplyDraft, since: datetime
    ) -> tuple[DialogMessage | None, int, bool]:
        """Читать чат черновика назад до начала попытки: ``(ответ или None, id диалога, двусмысленно)``.

        ``since`` — штамп попытки (начало клейма). Окно собирается по страницам
        до пола попытки или до конца истории — вердикт выносится один раз по
        всему окну: кандидат на первой странице не отменяет второй (#2377
        review). Сверка — ``landed_since`` с текстом ответа как уликой: лишь
        совпадение с ним — ответ; наши исходящие без совпадения —
        двусмысленно. Страница, разрешённая в другой диалог, чем DM, куда
        уходит ответ (канал первым при пустом кэше), — fail closed, её история
        ничего не говорит об этом ответе (#2377 review). Пустая история и
        страница, целиком лежащая раньше начала попытки, — нашего там нет.
        """
        service = TelegramActionService(self._pool, db=self._db)
        floor = attempt_floor(since)
        offset_id = 0
        dialog_id = 0
        window: list[DialogMessage] = []
        reached = False
        for _ in range(_UNCONFIRMED_MAX_PAGES):
            page = await service.read_history(
                phone=draft.phone, chat_id=draft.chat_id, limit=_UNCONFIRMED_PAGE, offset_id=offset_id
            )
            dialog_id = page.dialog_id
            if page.dialog_id != draft.chat_id:
                raise RuntimeError(
                    f"draft_unconfirmed_wrong_chat: the chat check resolved dialog "
                    f"{page.dialog_id}, not the DM {draft.chat_id} the reply sends to — "
                    "its history says nothing about this reply; nothing was sent and "
                    "the draft stays unconfirmed"
                )
            if not page.messages:
                reached = True
                break
            window.extend(page.messages)
            oldest = min(page.messages, key=lambda message: normalize_utc(message.date))
            if normalize_utc(oldest.date) < floor:
                reached = True
                break
            offset_id = min(message.id for message in page.messages)
        if not reached:
            raise RuntimeError(
                f"draft_unconfirmed_undecided: the attempt at {normalize_utc(since).isoformat()} was not "
                f"reached within {_UNCONFIRMED_MAX_PAGES} pages of the chat history — nothing was sent; "
                "the draft stays unconfirmed"
            )
        landed, ambiguous = landed_since(window, since, reply_text=draft.reply_text)
        return landed, dialog_id, ambiguous

    async def _deferred(
        self, exc: Exception, phone: str, subject: str
    ) -> TelegramCommandRetryLaterError:
        """Отказ локального гарда до отправки: команда ждёт его срок, ничего не тронуто.

        Поднимает ``exc`` обратно, когда срока нет: причина не в наводнении.
        """
        if isinstance(exc, TelegramRateLimitedError):
            retry_at = datetime.now(timezone.utc) + timedelta(seconds=max(0, exc.retry_after_sec))
        else:
            retry_at = await self._account_flood_until(phone)
        if retry_at is None:
            raise exc
        return TelegramCommandRetryLaterError(
            run_after=retry_at + timedelta(seconds=1),
            reason=f"{subject} delayed until {retry_at.isoformat()}",
            result_payload={
                "state": "waiting_flood_wait",
                "phone": phone,
                "next_available_at_utc": retry_at.isoformat(),
            },
        )
