"""The verdict on a send Telegram answered without a message id (#2063, #2377).

Such an answer is neither a delivery nor a refusal: the message may be in the
chat. The sender records when its attempt began — by our clock, before the
request leaves — and the next step reads the dialog's history and asks here
whether anything of ours landed since. In a 1:1 dialog an outgoing message
dated at or after the attempt is that send; the text is not compared, because
the client's Markdown parse makes a stored text and its rendering in the
history differ.

One implementation serves the ping monitor (a nudge it did not confirm, #2063)
and the DM reply-draft dispatcher (an unconfirmed draft whose owner asks to
send it again, #2377). Do not add a second "did it land" rule.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from tg_agent.models import DialogMessage
from tg_agent.utils.datetime import normalize_utc

# Отметка попытки ставится по нашим часам, а сообщение датирует сервер: запас
# покрывает расхождение.
UNCONFIRMED_CLOCK_SLACK_SEC = 60


def attempt_floor(since: datetime) -> datetime:
    """Where a message of the attempt can be dated from: its stamp less the clock slack.

    A caller walking a long history back stops once a page lies entirely before
    this floor — nothing of that attempt is below it.
    """
    return normalize_utc(since) - timedelta(seconds=UNCONFIRMED_CLOCK_SLACK_SEC)


def landed_since(messages: list[DialogMessage], since: datetime) -> DialogMessage | None:
    """The latest of our messages in the dialog dated not before the attempt ``since``.

    ``None`` — our side wrote nothing there since. A send without an id counts as
    delivered when an outgoing message appeared after the attempt: in a 1:1 dialog
    right after the send, only we write from our side.
    """
    floor = attempt_floor(since)
    landed = [message for message in messages if message.out and normalize_utc(message.date) >= floor]
    if not landed:
        return None
    return max(landed, key=lambda message: normalize_utc(message.date))
