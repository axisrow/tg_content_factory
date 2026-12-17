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

import re
from datetime import datetime, timedelta

from tg_agent.models import DialogMessage
from tg_agent.utils.datetime import normalize_utc

# Отметка попытки ставится по нашим часам, а сообщение датирует сервер: запас
# покрывает расхождение.
UNCONFIRMED_CLOCK_SLACK_SEC = 60

# Отправка укладывается в таймаут запроса (тот же порядок, что SEND_TIMEOUT_SEC
# publish-пути): датированное позже потолка — уже не попытка, а последующее
# исходящее (например, ручной ответ владельца), и в попытке не участвует
# (#2429 review) — иначе оно делало бы каждую проверку неоднозначной навсегда.
UNCONFIRMED_SEND_TIMEOUT_SEC = 120

# Рендер в истории отличается от сохранённого текста разметкой клиента:
# сравнение — по скелету, без markdown-символов и пробельных различий.
_MARKDOWN_SKELETON = re.compile(r"[*_`~\[\]>\\]")


def _skeleton(text: str | None) -> str:
    return " ".join(_MARKDOWN_SKELETON.sub("", text or "").split()).casefold()


def attempt_floor(since: datetime) -> datetime:
    """Where a message of the attempt can be dated from: its stamp less the clock slack.

    A caller walking a long history back stops once a page lies entirely before
    this floor — nothing of that attempt is below it.
    """
    return normalize_utc(since) - timedelta(seconds=UNCONFIRMED_CLOCK_SLACK_SEC)


def attempt_ceiling(since: datetime) -> datetime:
    """Where a message of the attempt can be dated to: its stamp plus the send timeout.

    Everything dated later is not part of the attempt — a candidate neither, and
    no reason to call the window ambiguous (nothing of the attempt is above it).
    """
    return normalize_utc(since) + timedelta(seconds=UNCONFIRMED_SEND_TIMEOUT_SEC)


def landed_since(
    messages: list[DialogMessage],
    since: datetime,
    reply_text: str | None = None,
) -> tuple[DialogMessage | None, bool]:
    """The latest of our messages in the dialog dated inside the attempt window —
    ``attempt_floor(since)`` through ``attempt_ceiling(since)`` — and whether
    the match is ambiguous.

    Without *reply_text* (the ping nudge, #2063): one outgoing message of ours
    in the window is the send — in a 1:1 dialog right after it, only we write
    from our side. Several — another of our outgoing messages beside the send —
    and the window cannot name the one the attempt made: ambiguous, and the
    caller keeps the send unconfirmed instead of recording a foreign message's
    id against it (#2377 review). Our messages dated after the ceiling — a
    later outgoing of ours (the owner's manual reply, another check's nudge) —
    are not part of the attempt and leave it alone (#2429 review); without the
    ceiling such a message made every later check ambiguous forever.

    With *reply_text* (the DM reply draft, #2377 review) a timestamp alone
    proves nothing — an unrelated earlier reply inside the clock slack would be
    the only candidate and would be recorded as this draft's send. The evidence
    is the reply's own text, compared as a skeleton (markdown symbols and
    whitespace folded away — the client's rendering differs from the stored
    text by exactly that): a window message matching it is the send, a window
    with outgoing messages of ours but none matching stays ambiguous, and two
    matches — a real double send — are ambiguous too, never a verdict.
    """
    floor = attempt_floor(since)
    ceiling = attempt_ceiling(since)
    landed = [
        message
        for message in messages
        if message.out and floor <= normalize_utc(message.date) <= ceiling
    ]
    if not landed:
        return None, False
    if reply_text is not None:
        expected = _skeleton(reply_text)
        matching = [message for message in landed if expected and _skeleton(message.text) == expected]
        if len(matching) == 1:
            return matching[0], False
        return None, True
    if len(landed) > 1:
        return None, True
    return landed[0], False
