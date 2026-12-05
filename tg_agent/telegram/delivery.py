"""What a failure says about a request that already left (#2141)."""

from __future__ import annotations

from telethon import errors
from telethon_floodgate import HandledFloodWaitError, TelegramRateLimitedError

from tg_agent.database.repositories.task_journal import Delivery
from tg_agent.telegram.rpc_guard import diagnostic_fields

#: Answers that say the request was not taken: Telegram answered with an error
#: (a flood wait is one of them), or a local guard refused before any call left.
_REFUSED = (errors.RPCError, HandledFloodWaitError, TelegramRateLimitedError)


def delivery_of(exc: BaseException) -> Delivery:
    """Why a step that left ended without a confirmation.

    A refusal — an RPC error, a flood wait, a local guard's exception (raised
    before any Telegram call) — leaves nothing out: the step may run again.
    So does a failure the dispatch guard saw end before it dispatched
    anything: the guard writes its verdict on the exception (`delivery_state:
    not_sent`, #1828) — a stop while it was still waiting to send. Anything
    else (a lost connection, a timeout after the request left, a stop nobody
    saw) says nothing about what Telegram did with the request: its delivery
    is unknown.
    """
    if isinstance(exc, _REFUSED) or diagnostic_fields(exc).get("delivery_state") == "not_sent":
        return Delivery.NOT_SENT
    return Delivery.UNKNOWN
