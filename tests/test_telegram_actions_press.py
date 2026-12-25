"""The callback press (#2297): matching a challenge's button, the service's press,
and the automatic press at the tail of a join. Fake clients only: no live Telegram."""

from __future__ import annotations

import time
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from telethon.tl.types import (
    ChannelParticipantLeft,
    InlineButtonTypeCallback,
    InlineButtonTypeUrl,
    KeyboardInlineButton,
    KeyboardInlineButtonRow,
    PeerChannel,
    PeerUser,
    ReplyInlineMarkup,
)

from tg_agent.services.telegram_actions import (
    AUTO_PRESS_NEEDLES,
    TelegramActionMessageNotFoundError,
    TelegramActionService,
    _match_callback_button,
)

CLUB = 2000000001  # a bare supergroup id; the journal stores it marked
MARKED = -1002000000001
PHONE = "+7001"
ME = 9101
KEEPER = 9201
NOW = datetime(2026, 12, 12, 5, 0, tzinfo=timezone.utc)


def _inline_markup(*buttons: tuple[str, bytes | None]) -> ReplyInlineMarkup:
    """Real TL buttons: a ``(text, data)`` pair is a callback button, a ``None``
    data is a URL one — the press must never reach it."""
    return ReplyInlineMarkup(rows=[KeyboardInlineButtonRow(buttons=[
        KeyboardInlineButton(
            text,
            InlineButtonTypeCallback(data) if data is not None else InlineButtonTypeUrl(url="https://t.me/x"),
        )
        for text, data in buttons
    ])])


# --------------------------------------------------------------------------- #
# the match: only inline callback buttons, by a case-insensitive substring
# --------------------------------------------------------------------------- #


def test_the_matching_callback_button_is_found_case_insensitive():
    message = SimpleNamespace(reply_markup=_inline_markup(("Правила", None), ("Я не бот!", b"yes")))

    data, label, texts = _match_callback_button(message, AUTO_PRESS_NEEDLES)

    assert (data, label) == (b"yes", "Я не бот!")
    assert texts == ("Правила", "Я не бот!")


def test_the_configured_label_of_another_bot_is_a_match_too():
    message = SimpleNamespace(reply_markup=_inline_markup(("Пройти проверку", b"check")))

    data, label, _ = _match_callback_button(message, AUTO_PRESS_NEEDLES)

    assert (data, label) == (b"check", "Пройти проверку")


def test_a_url_button_whose_text_matches_is_never_a_match():
    message = SimpleNamespace(reply_markup=_inline_markup(("Не боти сами себя", None)))

    data, label, texts = _match_callback_button(message, AUTO_PRESS_NEEDLES)

    assert (data, label) == (None, None)
    assert texts == ("Не боти сами себя",)


def test_a_message_without_inline_markup_offers_nothing():
    assert _match_callback_button(SimpleNamespace(reply_markup=None), AUTO_PRESS_NEEDLES) == (None, None, ())


# --------------------------------------------------------------------------- #
# the service press over one account's client
# --------------------------------------------------------------------------- #


class _PressableClient:
    """A client double: ``iter_messages`` yields *message* once; the press is recorded."""

    def __init__(self, message: Any):
        self.message = message
        self.presses: list[tuple[Any, int, bytes]] = []

    async def get_input_entity(self, identifier):
        return PeerChannel(CLUB)

    async def iter_messages(self, entity, **kwargs):
        if self.message is not None:
            yield self.message

    async def press_callback_button(self, entity, message_id, data):
        self.presses.append((entity, message_id, data))
        return SimpleNamespace(alert=False)


def _pool_with_client(client) -> MagicMock:
    pool = MagicMock()
    pool.get_native_client_by_phone = AsyncMock(return_value=(client, PHONE))
    pool.release_client = AsyncMock()
    return pool


@pytest.mark.anyio
async def test_the_service_presses_the_matching_callback_button():
    client = _PressableClient(SimpleNamespace(reply_markup=_inline_markup(("Я не бот!", b"yes"))))

    result = await TelegramActionService(_pool_with_client(client)).press_callback_button(
        phone=PHONE, chat_id="@chat", message_id=501,
    )

    assert (result.phone, result.pressed_text, result.error) == (PHONE, "Я не бот!", None)
    assert client.presses == [(PeerChannel(CLUB), 501, b"yes")]


@pytest.mark.anyio
async def test_a_miss_names_the_offered_buttons_and_presses_nothing():
    client = _PressableClient(SimpleNamespace(reply_markup=_inline_markup(("Подтвердить", b"ok"))))

    result = await TelegramActionService(_pool_with_client(client)).press_callback_button(
        phone=PHONE, chat_id="@chat", message_id=501,
    )

    assert result.pressed_text is None
    assert "no callback button that looks like an anti-bot check" in (result.error or "")
    assert "Подтвердить" in (result.error or "")
    assert client.presses == []


def _pressable_pool(client) -> MagicMock:
    """The service's pool over *client*: the chat's marked id resolves to its peer."""
    pool = _pool_with_client(client)
    pool.resolve_dialog_entity = AsyncMock(return_value=PeerChannel(CLUB))
    return pool


async def _journal(db) -> list[dict]:
    """The account's journal rows, oldest first."""
    cur = await db.repos.join_log._db.execute(
        "SELECT event, chat_id, bot_username, message_id, text FROM join_log"
        " WHERE phone = ? ORDER BY id",
        (PHONE,),
    )
    return [dict(row) for row in await cur.fetchall()]


async def _hanging_challenge(db) -> None:
    """The pair as a join left it when nobody pressed: `joined`, then the challenge on
    message 11."""
    await db.repos.join_log.record(phone=PHONE, chat_id=MARKED, event="joined")
    await db.repos.join_log.record(
        phone=PHONE, chat_id=MARKED, event="challenge", bot_username="@keeper_bot", message_id=11,
    )


@pytest.mark.anyio
async def test_a_label_pressed_in_the_chat_before_is_a_needle(db):
    """The journal's pressed rows teach the chat's label: a button the built-ins miss
    is recognized after one press named it (#2297) — whatever the pair's status is
    now: one a re-check closed `clean` keeps what it pressed."""
    for event, fields in (
        ("joined", {}),
        ("challenge", {"bot_username": "@keeper_bot", "message_id": 11}),
        ("pressed", {"bot_username": "@keeper_bot", "message_id": 11, "text": "Открой дверь"}),
        ("clean", {}),
    ):
        await db.repos.join_log.record(phone=PHONE, chat_id=MARKED, event=event, **fields)
    client = _PressableClient(SimpleNamespace(reply_markup=_inline_markup(("Открой дверь", b"door"))))

    result = await TelegramActionService(_pressable_pool(client), db=db).press_callback_button(
        phone=PHONE, chat_id=MARKED, message_id=11,
    )

    assert (result.pressed_text, result.error, result.journal_error) == ("Открой дверь", None, None)
    assert client.presses == [(PeerChannel(CLUB), 11, b"door")]


@pytest.mark.anyio
async def test_a_manual_press_of_a_hanging_challenge_is_journaled(db):
    """(#2297, review) `dialogs press` is where the miss of the automatic press sends
    the human: its press writes the `pressed` row as the automatic one does — a re-check
    closes the pair `clean`, and the row keeps the label the next join matches by."""
    await _hanging_challenge(db)
    client = _PressableClient(SimpleNamespace(reply_markup=_inline_markup(("Открой дверь", b"door"))))

    result = await TelegramActionService(_pressable_pool(client), db=db).press_callback_button(
        phone=PHONE, chat_id=MARKED, message_id=11, text="дверь",
    )

    assert (result.pressed_text, result.error, result.journal_error) == ("Открой дверь", None, None)
    rows = await _journal(db)
    assert [row["event"] for row in rows] == ["joined", "challenge", "pressed"]
    assert (rows[-1]["chat_id"], rows[-1]["bot_username"], rows[-1]["message_id"], rows[-1]["text"]) == (
        MARKED, "@keeper_bot", 11, "Открой дверь",
    )


@pytest.mark.anyio
async def test_a_press_of_another_message_while_a_challenge_waits_is_not_journaled(db):
    """(#2297, review) The row says that the challenge's own button went out: while the
    pair's challenge waits, another button of the chat — on another message — is
    pressed without one, and teaches no label."""
    await _hanging_challenge(db)  # the challenge on message 11
    client = _PressableClient(SimpleNamespace(reply_markup=_inline_markup(("Меню", b"menu"))))

    result = await TelegramActionService(_pressable_pool(client), db=db).press_callback_button(
        phone=PHONE, chat_id=MARKED, message_id=12, text="меню",
    )

    assert (result.pressed_text, result.journal_error) == ("Меню", None)
    assert [row["event"] for row in await _journal(db)] == ["joined", "challenge"]


@pytest.mark.anyio
async def test_a_press_of_the_challenge_under_a_restriction_is_journaled(db):
    """The pair's status may be the `restricted` a re-check wrote over the challenge: that
    row keeps the challenge's message, so the press of it is known for the challenge's
    own. (The join checks' own `restricted` row is walked end to end in
    `test_dialogs_join_watch.py`: a join, a mute, a press by hand.)"""
    for event, fields in (
        ("joined", {}),
        ("challenge", {"bot_username": "@keeper_bot", "delay_sec": 2.0, "message_id": 11}),
        ("restricted", {"bot_username": "@keeper_bot", "delay_sec": 2.0, "message_id": 11}),
    ):
        await db.repos.join_log.record(phone=PHONE, chat_id=MARKED, event=event, **fields)
    client = _PressableClient(SimpleNamespace(reply_markup=_inline_markup(("Я не бот!", b"yes"))))

    result = await TelegramActionService(_pressable_pool(client), db=db).press_callback_button(
        phone=PHONE, chat_id=MARKED, message_id=11,
    )

    assert (result.pressed_text, result.journal_error) == ("Я не бот!", None)
    assert [row["event"] for row in await _journal(db)] == ["joined", "challenge", "restricted", "pressed"]


@pytest.mark.anyio
async def test_a_press_no_challenge_waits_for_moves_no_pair(db):
    """The row says that a challenge's button went out: some other button of the chat —
    a bot's menu — is pressed without one, and so is one under a mute that is the
    admin's own: a `restricted` row that names no bot is no waiting check."""
    await db.repos.join_log.record(phone=PHONE, chat_id=MARKED, event="joined")
    await db.repos.join_log.record(phone=PHONE, chat_id=MARKED, event="restricted")
    client = _PressableClient(SimpleNamespace(reply_markup=_inline_markup(("Меню", b"menu"))))

    result = await TelegramActionService(_pressable_pool(client), db=db).press_callback_button(
        phone=PHONE, chat_id=MARKED, message_id=5, text="меню",
    )

    assert (result.pressed_text, result.journal_error) == ("Меню", None)
    assert [row["event"] for row in await _journal(db)] == ["joined", "restricted"]


@pytest.mark.anyio
async def test_a_manual_press_whose_row_the_database_refused_is_reported_as_pressed(db):
    """#2173 for the row of a manual press: the press went out — said as pressed — and
    the missing record is named, never passed as written."""
    await _hanging_challenge(db)
    client = _PressableClient(SimpleNamespace(reply_markup=_inline_markup(("Я не бот!", b"yes"))))
    record = db.repos.join_log.record

    async def _refuse_pressed(**fields):
        if fields["event"] == "pressed":
            raise RuntimeError("disk full")
        return await record(**fields)

    with patch.object(db.repos.join_log, "record", side_effect=_refuse_pressed):
        result = await TelegramActionService(_pressable_pool(client), db=db).press_callback_button(
            phone=PHONE, chat_id=MARKED, message_id=11,
        )

    assert (result.pressed_text, result.error) == ("Я не бот!", None)
    assert result.journal_error == "disk full"


@pytest.mark.anyio
async def test_an_explicit_text_matches_by_itself_alone():
    client = _PressableClient(SimpleNamespace(reply_markup=_inline_markup(("Подтвердить", b"ok"))))

    result = await TelegramActionService(_pool_with_client(client)).press_callback_button(
        phone=PHONE, chat_id="@chat", message_id=501, text="Подтвердить",
    )

    assert (result.pressed_text, result.error) == ("Подтвердить", None)
    assert client.presses == [(PeerChannel(CLUB), 501, b"ok")]


@pytest.mark.anyio
async def test_a_message_that_is_gone_is_an_error_not_a_press():
    client = _PressableClient(None)

    with pytest.raises(TelegramActionMessageNotFoundError):
        await TelegramActionService(_pool_with_client(client)).press_callback_button(
            phone=PHONE, chat_id="@chat", message_id=501,
        )

    assert client.presses == []


# --------------------------------------------------------------------------- #
# the automatic press at the tail of a join (#2297)
# --------------------------------------------------------------------------- #


class _JoinTransport:
    """A transport double for one join: it resolves, joins, answers the standing as a
    member, and lets the challenge message be read again by id and pressed."""

    def __init__(self, message: Any):
        self.message = message
        self.presses: list[tuple[Any, int, bytes]] = []

    async def get_input_entity(self, identifier):
        return PeerChannel(CLUB)

    async def join_channel(self, entity):
        pass

    async def get_participant(self, entity, participant=None):
        return SimpleNamespace(
            participant=SimpleNamespace(user_id=ME, inviter_id=ME, date=NOW),
        )

    async def iter_messages(self, entity, **kwargs):
        if self.message is not None:
            yield self.message

    async def press_callback_button(self, entity, message_id, data):
        self.presses.append((entity, message_id, data))
        return SimpleNamespace(alert=False)


class _ScriptedWindow:
    """A watch window whose arrivals are fixed: the subscription is not what is under
    test here, the press that follows the verdict is."""

    def __init__(self, arrivals: list[tuple[datetime, Any]]):
        self.arrivals = arrivals

    async def collect(self, *, joined, chat_id):
        return self.arrivals, 0.1


def _challenge_item(message_id: int = 501) -> Any:
    return SimpleNamespace(
        chat_id=-1000000000001, is_bot=True, has_buttons=True, mentioned=False,
        sender_id=KEEPER, sender_name="@keeper_bot", message_id=message_id,
        text="Are you a bot? Press the button.", blind=False,
    )


def _script_window(
    monkeypatch, arrivals: list[tuple[datetime, Any]], *, pause: bool = True,
) -> None:
    """A watch window of fixed arrivals; the pause before the press is a no-op unless a
    test times the press itself."""

    @asynccontextmanager
    async def _watch(pool, *, phone, watch_sec):
        yield _ScriptedWindow(arrivals)

    monkeypatch.setattr("tg_agent.services.join_watch.pre_join_watch", _watch)
    if pause:
        monkeypatch.setattr("tg_agent.services.telegram_actions._pause_before_press", AsyncMock())


def _count_reads(transport: _JoinTransport) -> list:
    """Where the transport records every read of a message by id."""
    reads: list = []

    async def _iter_messages(entity, ids=None, **_kwargs):
        reads.append(ids)
        yield transport.message

    transport.iter_messages = _iter_messages
    return reads


@pytest.mark.anyio
async def test_a_join_presses_the_challenge_button_automatically(db, monkeypatch):
    transport = _JoinTransport(SimpleNamespace(reply_markup=_inline_markup(("Я не бот!", b"yes"))))
    _script_window(monkeypatch, [(datetime.now(timezone.utc), _challenge_item())])

    result = await TelegramActionService(_pool_with_client(transport), db=db).join_dialog(
        phone=PHONE, target="@chat", watch_sec=50.0,
    )

    assert (result.pressed_text, result.press_error) == ("Я не бот!", None)
    assert transport.presses and transport.presses[0][1:] == (501, b"yes")
    cur = await db.repos.join_log._db.execute(
        "SELECT event, bot_username, message_id, text FROM join_log WHERE phone = ? ORDER BY id", (PHONE,)
    )
    rows = [dict(row) for row in await cur.fetchall()]
    assert [row["event"] for row in rows] == ["joined", "challenge", "pressed"]
    assert (rows[-1]["bot_username"], rows[-1]["message_id"], rows[-1]["text"]) == (
        "@keeper_bot", 501, "Я не бот!",
    )


@pytest.mark.anyio
async def test_auto_press_off_leaves_the_challenge_to_a_human(db, monkeypatch):
    transport = _JoinTransport(SimpleNamespace(reply_markup=_inline_markup(("Я не бот!", b"yes"))))
    _script_window(monkeypatch, [(datetime.now(timezone.utc), _challenge_item())])

    result = await TelegramActionService(_pool_with_client(transport), db=db).join_dialog(
        phone=PHONE, target="@chat", watch_sec=50.0, auto_press=False,
    )

    assert (result.pressed_text, result.press_error) == (None, None)
    assert transport.presses == []
    cur = await db.repos.join_log._db.execute(
        "SELECT event FROM join_log WHERE phone = ? ORDER BY id", (PHONE,)
    )
    assert [row["event"] for row in await cur.fetchall()] == ["joined", "challenge"]


@pytest.mark.anyio
async def test_a_challenge_without_a_matching_button_is_reported_not_pressed(db, monkeypatch):
    transport = _JoinTransport(SimpleNamespace(reply_markup=_inline_markup(("Подтвердить", b"ok"))))
    _script_window(monkeypatch, [(datetime.now(timezone.utc), _challenge_item())])

    result = await TelegramActionService(_pool_with_client(transport), db=db).join_dialog(
        phone=PHONE, target="@chat", watch_sec=50.0,
    )

    assert result.pressed_text is None
    assert "no callback button that looks like an anti-bot check" in (result.press_error or "")
    assert "Подтвердить" in (result.press_error or "")
    assert "buttons" in " ".join(result.notes())
    assert transport.presses == []
    cur = await db.repos.join_log._db.execute(
        "SELECT event FROM join_log WHERE phone = ? ORDER BY id", (PHONE,)
    )
    assert [row["event"] for row in await cur.fetchall()] == ["joined", "challenge"]


@pytest.mark.anyio
async def test_a_press_result_the_database_refused_is_reported_not_passed_as_written(db, monkeypatch):
    """#2173 for the pressed row: the press went out, so the record must say so — the
    button is reported as the pressed one it is, with its missing row named; never as
    a press that did not happen, which would send a caller to press again."""
    transport = _JoinTransport(SimpleNamespace(reply_markup=_inline_markup(("Я не бот!", b"yes"))))
    _script_window(monkeypatch, [(datetime.now(timezone.utc), _challenge_item())])
    record = db.repos.join_log.record

    async def _refuse_pressed(**fields):
        if fields["event"] == "pressed":
            raise RuntimeError("disk full")
        return await record(**fields)

    with patch.object(db.repos.join_log, "record", side_effect=_refuse_pressed):
        result = await TelegramActionService(_pool_with_client(transport), db=db).join_dialog(
            phone=PHONE, target="@chat", watch_sec=50.0,
        )

    assert result.pressed_text == "Я не бот!"
    assert result.press_error is None
    assert result.press_journal_error == "disk full"
    notes = " ".join(result.notes())
    assert "was pressed" in notes and "disk full" in notes
    assert "not pressed automatically" not in notes


@pytest.mark.anyio
async def test_a_challenge_that_already_waited_is_pressed_at_once(db, monkeypatch):
    """(#2297, review) The pause is the challenge's age at the press, not a fresh wait
    behind the window: a challenge read ten seconds ago — a slow standing check, a
    loaded machine — is answered now, not ten seconds past the anti-bot's patience."""
    transport = _JoinTransport(SimpleNamespace(reply_markup=_inline_markup(("Я не бот!", b"yes"))))
    waited = datetime.now(timezone.utc) - timedelta(seconds=10)
    _script_window(monkeypatch, [(waited, _challenge_item())], pause=False)

    started = time.monotonic()
    result = await TelegramActionService(_pool_with_client(transport), db=db).join_dialog(
        phone=PHONE, target="@chat", watch_sec=50.0,
    )

    assert (result.pressed_text, result.press_error) == ("Я не бот!", None)
    assert time.monotonic() - started < 1.0


@pytest.mark.anyio
async def test_the_press_never_comes_before_the_pause_after_the_challenge(db, monkeypatch):
    """The pause is the built-in 2–5 s, drawn once and counted from the arrival."""
    drawn: list[tuple[float, float]] = []

    def _uniform(low: float, high: float) -> float:
        drawn.append((low, high))
        return 0.3

    monkeypatch.setattr("tg_agent.services.telegram_actions.random.uniform", _uniform)
    transport = _JoinTransport(SimpleNamespace(reply_markup=_inline_markup(("Я не бот!", b"yes"))))
    pressed_at: list[datetime] = []
    press = transport.press_callback_button

    async def _press(entity, message_id, data):
        pressed_at.append(datetime.now(timezone.utc))
        return await press(entity, message_id, data)

    transport.press_callback_button = _press
    arrived = datetime.now(timezone.utc)
    _script_window(monkeypatch, [(arrived, _challenge_item())], pause=False)

    result = await TelegramActionService(_pool_with_client(transport), db=db).join_dialog(
        phone=PHONE, target="@chat", watch_sec=50.0,
    )

    assert result.pressed_text == "Я не бот!"
    assert drawn == [(2.0, 5.0)]
    assert (pressed_at[0] - arrived).total_seconds() >= 0.3


@pytest.mark.anyio
async def test_an_account_the_chat_kicked_out_presses_nothing(db, monkeypatch):
    """(#2297, review) A verdict of `kicked` ends the tail: in a chat the account is
    out of there is no button of ours to press — the challenge is not read back, and
    the join ends on its verdict with no word of a press."""
    transport = _JoinTransport(SimpleNamespace(reply_markup=_inline_markup(("Я не бот!", b"yes"))))
    transport.get_participant = AsyncMock(
        return_value=SimpleNamespace(participant=ChannelParticipantLeft(peer=PeerUser(ME)))
    )
    reads = _count_reads(transport)
    _script_window(monkeypatch, [(datetime.now(timezone.utc), _challenge_item())])

    result = await TelegramActionService(_pool_with_client(transport), db=db).join_dialog(
        phone=PHONE, target="@chat", watch_sec=50.0,
    )

    assert result.watch is not None and result.watch.event == "kicked"
    assert (result.pressed_text, result.press_error, result.press_journal_error) == (None, None, None)
    assert reads == [] and transport.presses == []


@pytest.mark.anyio
async def test_a_mention_that_carries_no_button_is_left_to_a_human(db, monkeypatch):
    """(#2297, review) A challenge is a bot's mention too (#2154): a greeting with no
    inline keyboard has nothing to press — no history read, no press, no note, and the
    join ends on its verdict line as it did before the press existed."""
    greeting = SimpleNamespace(**{**vars(_challenge_item()), "has_buttons": False, "mentioned": True})
    transport = _JoinTransport(SimpleNamespace(reply_markup=_inline_markup(("Подтвердить", b"ok"))))
    reads = _count_reads(transport)
    _script_window(monkeypatch, [(datetime.now(timezone.utc), greeting)])

    result = await TelegramActionService(_pool_with_client(transport), db=db).join_dialog(
        phone=PHONE, target="@chat", watch_sec=50.0,
    )

    assert result.watch is not None and result.watch.event == "challenge"
    assert (result.pressed_text, result.press_error, result.press_journal_error) == (None, None, None)
    assert reads == [] and transport.presses == []
    assert result.notes() == []


@pytest.mark.anyio
async def test_a_rejoin_recognizes_the_label_the_chat_was_pressed_with(db, monkeypatch):
    """(#2297, review) The label is read off the pair's pressed rows, whatever its status
    since: a chat whose check was pressed by hand once — and closed `clean` by a
    re-check — is recognized at the account's next join, in the middle of its new challenge."""
    for event, fields in (
        ("joined", {}),
        ("challenge", {"bot_username": "@keeper_bot", "message_id": 9}),
        ("pressed", {"bot_username": "@keeper_bot", "message_id": 9, "text": "Открой дверь"}),
        ("clean", {}),
    ):
        await db.repos.join_log.record(phone=PHONE, chat_id=MARKED, event=event, **fields)
    transport = _JoinTransport(SimpleNamespace(reply_markup=_inline_markup(("Открой дверь", b"door"))))
    _script_window(monkeypatch, [(datetime.now(timezone.utc), _challenge_item())])

    result = await TelegramActionService(_pool_with_client(transport), db=db).join_dialog(
        phone=PHONE, target="@chat", watch_sec=50.0,
    )

    assert (result.pressed_text, result.press_error) == ("Открой дверь", None)
    assert transport.presses[0][1:] == (501, b"door")
