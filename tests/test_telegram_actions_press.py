"""The callback press (#2297): matching a challenge's button, the service's press,
and the automatic press at the tail of a join. Fake clients only: no live Telegram."""

from __future__ import annotations

from contextlib import asynccontextmanager
from datetime import datetime, timezone
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from telethon.tl.types import (
    InlineButtonTypeCallback,
    InlineButtonTypeUrl,
    KeyboardInlineButton,
    KeyboardInlineButtonRow,
    PeerChannel,
    ReplyInlineMarkup,
)

from tg_agent.services.telegram_actions import (
    AUTO_PRESS_NEEDLES,
    PressCallbackResult,
    TelegramActionMessageNotFoundError,
    TelegramActionService,
    _match_callback_button,
)

CLUB = 2000000001  # a bare supergroup id; the journal stores it marked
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


@pytest.mark.anyio
async def test_a_label_pressed_in_the_chat_before_is_a_needle(db):
    """The journal's pressed rows teach the chat's label: a button the built-ins miss
    is recognized after one press named it (#2297)."""
    await db.repos.join_log.record(
        phone=PHONE, chat_id=-1002000000001, event="pressed", bot_username="@keeper_bot",
        message_id=11, text="Открой дверь",
    )
    client = _PressableClient(SimpleNamespace(reply_markup=_inline_markup(("Открой дверь", b"door"))))
    pool = _pool_with_client(client)
    pool.resolve_dialog_entity = AsyncMock(return_value="entity")

    result = await TelegramActionService(pool, db=db).press_callback_button(
        phone=PHONE, chat_id=-1002000000001, message_id=11,
    )

    assert (result.pressed_text, result.error) == ("Открой дверь", None)
    assert client.presses == [("entity", 11, b"door")]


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


def _script_window(monkeypatch, arrivals: list[tuple[datetime, Any]]) -> None:
    @asynccontextmanager
    async def _watch(pool, *, phone, watch_sec):
        yield _ScriptedWindow(arrivals)

    monkeypatch.setattr("tg_agent.services.join_watch.pre_join_watch", _watch)
    monkeypatch.setattr("tg_agent.services.telegram_actions._pause_before_press", AsyncMock())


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
    """#2173 for the pressed row: the press went out, so its record must say so."""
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
    assert "the record must say so" in (result.press_error or "") or "disk full" in (result.press_error or "")
    assert "not pressed automatically" in " ".join(result.notes())
