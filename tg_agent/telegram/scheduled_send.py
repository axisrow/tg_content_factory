"""A schedule that stays a schedule (#2077).

Telegram publishes a ``schedule_date`` less than ten seconds ahead at once and
answers with the update of a normal message
(core.telegram.org/api/scheduled-messages). A caller that asked to schedule
and keeps that id as the handle of a scheduled item holds a post that is
already live: nothing can cancel it, and the item reads "scheduled". So a
schedule is checked twice — before ``send_file`` starts, so a time that is
already too close costs no upload, and where the request leaves, after the
upload and the gate waits that eat the lead — and the answer is read: a
message Telegram published at once surfaces as
:class:`SchedulePublishedImmediatelyError` with its live ids, never as the
return value of a schedule.
"""
from __future__ import annotations

import inspect
import time
from datetime import datetime, timedelta, timezone
from typing import Any

from telethon.tl.functions.messages import SendMediaRequest, SendMultiMediaRequest
from telethon.tl.types import UpdateNewChannelMessage, UpdateNewMessage, UpdateShort

#: Telegram publishes a ``schedule_date`` closer than this at once.
TELEGRAM_IMMEDIATE_SCHEDULE_SEC = 10
#: The lead a schedule still has where its request leaves: Telegram's window
#: plus slack for the local clock and the way to the server.
MIN_SCHEDULE_LEAD_SEC = 15

_SCHEDULED_SENDS = (SendMediaRequest, SendMultiMediaRequest)
_PUBLISHED_UPDATES = (UpdateNewMessage, UpdateNewChannelMessage)


class ScheduleLeadTooShortError(ValueError):
    """The time is too close: Telegram would publish the message at once. Nothing was sent."""

    def __init__(self, seconds_left: float) -> None:
        self.seconds_left = seconds_left
        when = "in the past" if seconds_left < 0 else f"only {seconds_left:.1f}s away"
        super().__init__(
            f"the scheduled time is {when}, and Telegram publishes a schedule less than "
            f"{TELEGRAM_IMMEDIATE_SCHEDULE_SEC}s ahead at once: nothing was sent. "
            f"Schedule at least {MIN_SCHEDULE_LEAD_SEC}s ahead, or send now."
        )


class SchedulePublishedImmediatelyError(RuntimeError):
    """Telegram published a scheduled send at once: the ids are of live messages, not of a schedule."""

    def __init__(self, message_ids: list[int], *, item_id: int | None = None) -> None:
        self.message_ids = list(message_ids)
        self.item_id = item_id
        record = f" (photo item #{item_id})" if item_id is not None else ""
        super().__init__(
            f"Telegram published {len(message_ids)} message(s) at once instead of scheduling them: "
            f"message ids {list(message_ids)} are live{record} — the scheduled time was too close "
            "for Telegram, or the local clock runs behind. They are not to be scheduled again; "
            "delete them to take the post back."
        )


def _now() -> float:
    return time.time()


def _unix(value: Any) -> float:
    """The time Telegram reads off a schedule — Telethon serializes it the same way."""
    if isinstance(value, datetime):
        return value.replace(tzinfo=value.tzinfo or timezone.utc).timestamp()
    if isinstance(value, timedelta):
        return _now() + value.total_seconds()
    if isinstance(value, (int, float)):
        return value
    raise TypeError(f"Cannot interpret {value!r} as a date.")


def require_schedule_lead(schedule_date: Any) -> None:
    """Refuse a schedule Telegram would publish at once — nothing has left yet."""
    left = _unix(schedule_date) - _now()
    if left < MIN_SCHEDULE_LEAD_SEC:
        raise ScheduleLeadTooShortError(left)


def published_at_once(result: Any) -> list[int]:
    """Ids of the messages in ``result`` that Telegram published instead of scheduling.

    A schedule is answered with ``updateNewScheduledMessage``; a message published
    at once with the normal ``updateNewMessage`` / ``updateNewChannelMessage``.
    """
    updates: list[Any] = list(getattr(result, "updates", ()))
    if isinstance(result, UpdateShort):
        updates.append(result.update)
    return [update.message.id for update in updates if isinstance(update, _PUBLISHED_UPDATES)]


class _ScheduleDispatch:
    """Stands in for the client while its ``send_file`` schedules.

    Telethon's ``send_file`` — and the helper that sends an album — put their
    request on the wire through ``self(request)``; everything else they use
    is the client's own.
    """

    def __init__(self, client: Any) -> None:
        self._client = client

    def __getattr__(self, name: str) -> Any:
        attr = getattr(self._client, name)
        if name == "_send_album":
            # The helper must run on this stand-in too, or its request leaves unchecked.
            return attr.__func__.__get__(self, type(self))
        return attr

    async def __call__(self, request: Any) -> Any:
        if isinstance(request, _SCHEDULED_SENDS) and request.schedule_date:
            require_schedule_lead(request.schedule_date)
            result = await self._client(request)
            published = published_at_once(result)
            if published:
                raise SchedulePublishedImmediatelyError(published)
            return result
        return await self._client(request)


def scheduled_send_file(client: Any, entity: Any, files: Any, **kwargs: Any) -> Any:
    """The awaitable of ``client.send_file(entity, files, **kwargs)``, its ``schedule`` guarded.

    The lead is checked here, so a time that is already too close costs no
    upload, and again where the request leaves.
    """
    require_schedule_lead(kwargs["schedule"])
    send = getattr(type(client), "send_file", None)
    if not inspect.isfunction(send):
        raise TypeError(
            f"{type(client).__name__}.send_file is not a method of its class: "
            "a schedule cannot be checked where its request leaves"
        )
    return send(_ScheduleDispatch(client), entity, files, **kwargs)
