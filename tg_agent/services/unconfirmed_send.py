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


def landed_since(messages: list[DialogMessage], since: datetime) -> tuple[DialogMessage | None, bool]:
    """The latest of our messages in the dialog dated not before the attempt ``since``,
    and whether the match is ambiguous.

    One outgoing message of ours after the attempt is the send: in a 1:1 dialog
    right after it, only we write from our side. Several — another of our outgoing
    messages beside the send (a hand-typed reply, the operator's own message) — and
    the window cannot name the one the attempt made: the match names nothing and is
    ambiguous, and the caller keeps the send unconfirmed instead of recording a
    foreign message's id against it (#2377 review). The text is not compared — the
    client's Markdown parse makes a stored text and its rendering in the history
    differ.
    """
    floor = attempt_floor(since)
    landed = [message for message in messages if message.out and normalize_utc(message.date) >= floor]
    if not landed:
        return None, False
    if len(landed) > 1:
        return None, True
    return landed[0], False
