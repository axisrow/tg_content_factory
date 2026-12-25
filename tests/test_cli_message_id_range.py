"""A message id a `dialogs` command names is checked where the actions stack (#2496).

`dialogs press`, `react`, `edit-message`, `pin-message` and every other action that
names a message took its id unchecked. An id beyond the 32-bit range reached Telethon's
serializer after the account's client was leased and failed there — ``'i' format
requires …``, the failure #2319 reproduced live for ``messages read --after-id`` — and
``pin-message <chat> 0`` did not fail at all: Telethon reads a non-positive id there as
"unpin every message". All of them now ask the one question in ``_dispatch``, the body
both entry points run, before the store and the pool are opened.

The range is the wire's: Telegram carries a message id as a 32-bit signed integer, so
``1…2**31 - 1`` — the top itself included for an id that names a message, unlike the
forward cursor of #2319 (Telethon sends that one as ``min_id + 1``).

Offline only: the production Typer ``app`` over ``CliRunner``; ``runtime.init_db`` and
``init_pool`` replaced by mocks a refused id must never reach; the one run that goes past
the boundary lands on a client double that refuses on the wire what the serializer refuses.
"""

from __future__ import annotations

import asyncio
import inspect
import struct
from types import SimpleNamespace
from typing import cast
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
import typer
from telethon import TelegramClient, errors, types
from telethon.sessions import MemorySession
from telethon.tl.functions.messages import UnpinAllMessagesRequest, UpdatePinnedMessageRequest
from typer.models import ArgumentInfo
from typer.testing import CliRunner

from tests.helpers import cli_ns, plain_terminal_text
from tg_agent.cli.commands import dialogs
from tg_agent.cli.typer_app import app

# --- synthetic identifiers (rule #1453) --- #
CHAT = "@sample_room"
OTHER_CHAT = "@sample_other_room"

#: The top of the range a request can carry a message id in — the #2319 constant —
#: and the first id above it: what the issue typed.
TOP = 2**31 - 1
FIRST_ABOVE = TOP + 1

#: The actions that name one message: the command line with ``{id}`` where the id goes,
#: and the name the usage error gives that argument — a positional as Typer spells it,
#: an option with its dashes.
SINGLE_ID_COMMANDS = [
    pytest.param(["dialogs", "press", CHAT, "{id}", "--yes"], "MESSAGE_ID", id="press"),
    pytest.param(["dialogs", "react", CHAT, "{id}", "👍", "--yes"], "MESSAGE_ID", id="react"),
    pytest.param(
        ["dialogs", "edit-message", CHAT, "{id}", "new text", "--yes"], "MESSAGE_ID", id="edit-message"
    ),
    pytest.param(
        ["dialogs", "edit-message-media", CHAT, "{id}", "shot.png", "--yes"], "MESSAGE_ID",
        id="edit-message-media",
    ),
    pytest.param(["dialogs", "pin-message", CHAT, "{id}", "--yes"], "MESSAGE_ID", id="pin-message"),
    pytest.param(
        ["dialogs", "unpin-message", CHAT, "--message-id", "{id}", "--yes"], "--message-id",
        id="unpin-message",
    ),
    pytest.param(["dialogs", "download-media", CHAT, "{id}"], "MESSAGE_ID", id="download-media"),
    pytest.param(["dialogs", "transcribe", CHAT, "{id}"], "MESSAGE_ID", id="transcribe"),
    pytest.param(
        ["dialogs", "send", CHAT, "hello", "--reply-to", "{id}", "--yes"], "--reply-to", id="send-reply-to"
    ),
    pytest.param(
        ["dialogs", "send", CHAT, "hello", "--comment-to", "{id}", "--yes"], "--comment-to",
        id="send-comment-to",
    ),
    pytest.param(
        ["dialogs", "draft-save", CHAT, "hello", "--reply-to", "{id}"], "--reply-to", id="draft-save-reply-to"
    ),
]

#: The actions that name a list of messages: ``{id}`` takes several tokens.
LIST_ID_COMMANDS = [
    pytest.param(["dialogs", "forward", CHAT, OTHER_CHAT, "{id}", "--yes"], "MESSAGE_IDS", id="forward"),
    pytest.param(["dialogs", "delete-message", CHAT, "{id}", "--yes"], "MESSAGE_IDS", id="delete-message"),
]

NAMED_ID_COMMANDS = [*SINGLE_ID_COMMANDS, *LIST_ID_COMMANDS]

#: The same actions on the argparse ``run(args)`` path: the Namespace each builds, the
#: attribute holding the id and the argument's name.
NAMED_ID_NAMESPACES = [
    pytest.param(
        {"dialogs_action": "press", "chat_id": CHAT, "message_id": 5, "text": "", "phone": None, "yes": True},
        "message_id", "MESSAGE_ID", id="press",
    ),
    pytest.param(
        {"dialogs_action": "react", "chat_id": CHAT, "message_id": 5, "emoji": "👍", "clear": False,
         "phone": None, "yes": True},
        "message_id", "MESSAGE_ID", id="react",
    ),
    pytest.param(
        {"dialogs_action": "edit-message", "chat_id": CHAT, "message_id": 5, "text": "new text",
         "phone": None, "yes": True},
        "message_id", "MESSAGE_ID", id="edit-message",
    ),
    pytest.param(
        {"dialogs_action": "edit-message-media", "chat_id": CHAT, "message_id": 5, "file": "shot.png",
         "text": None, "parse_mode": None, "phone": None, "yes": True},
        "message_id", "MESSAGE_ID", id="edit-message-media",
    ),
    pytest.param(
        {"dialogs_action": "pin-message", "chat_id": CHAT, "message_id": 5, "phone": None, "notify": False,
         "yes": True},
        "message_id", "MESSAGE_ID", id="pin-message",
    ),
    pytest.param(
        {"dialogs_action": "unpin-message", "chat_id": CHAT, "message_id": 5, "phone": None, "yes": True},
        "message_id", "--message-id", id="unpin-message",
    ),
    pytest.param(
        {"dialogs_action": "download-media", "chat_id": CHAT, "message_id": 5, "phone": None, "output_dir": "."},
        "message_id", "MESSAGE_ID", id="download-media",
    ),
    pytest.param(
        {"dialogs_action": "transcribe", "chat_id": CHAT, "message_id": 5, "engine": None, "phone": None},
        "message_id", "MESSAGE_ID", id="transcribe",
    ),
    pytest.param(
        {"dialogs_action": "forward", "from_chat": CHAT, "to_chat": OTHER_CHAT, "message_ids": ["5", "7"],
         "phone": None, "yes": True},
        "message_ids", "MESSAGE_IDS", id="forward",
    ),
    pytest.param(
        {"dialogs_action": "delete-message", "chat_id": CHAT, "message_ids": ["5", "7"], "phone": None,
         "yes": True},
        "message_ids", "MESSAGE_IDS", id="delete-message",
    ),
    pytest.param(
        {"dialogs_action": "send", "recipient": CHAT, "text": "hello", "reply_to": 5, "comment_to": None,
         "phone": None, "silent": False, "parse_mode": None, "yes": True},
        "reply_to", "--reply-to", id="send-reply-to",
    ),
    pytest.param(
        {"dialogs_action": "send", "recipient": CHAT, "text": "hello", "reply_to": None, "comment_to": 5,
         "phone": None, "silent": False, "parse_mode": None, "yes": True},
        "comment_to", "--comment-to", id="send-comment-to",
    ),
    pytest.param(
        {"dialogs_action": "draft-save", "chat_id": CHAT, "text": "hello", "parse_mode": None, "reply_to": 5,
         "no_webpage": False, "phone": None},
        "reply_to", "--reply-to", id="draft-save-reply-to",
    ),
]


def _invoke(argv: list[str], *, stop: Exception | None = None):
    """One run of the production ``app`` over a project that opens nothing.

    ``runtime.init_db`` and ``runtime.init_pool`` are mocks: a refused id must reach
    neither. With *stop* the store's opening raises it instead — the command body was
    reached, and nothing behind the store is needed for that.
    """
    init_db = AsyncMock(side_effect=stop)
    init_pool = AsyncMock()
    with (
        patch("tg_agent.cli.runtime.init_db", init_db),
        patch("tg_agent.cli.runtime.init_pool", init_pool),
    ):
        result = CliRunner().invoke(app, argv)
    return result, init_db, init_pool


def _assert_refused(result, init_db, init_pool, argument: str, bad_id: int) -> None:
    """Exit 2, nothing on stdout, the argument and the range named — nothing was opened."""
    assert result.exit_code == 2, result.output
    assert result.stdout == ""
    text = plain_terminal_text(result.output)
    assert f"Invalid value for {argument}:" in text
    assert f"must be a message id in 1…{TOP}, not {bad_id}" in text
    init_db.assert_not_awaited()
    init_pool.assert_not_awaited()


def _spelled(argv: list[str], **values) -> list[str]:
    return [part.format(**values) for part in argv]


def _with_tokens(argv: list[str], tokens: list[str]) -> list[str]:
    """The command line with its ``{id}`` slot replaced by *tokens* — argv arguments."""
    at = argv.index("{id}")
    return [*argv[:at], *tokens, *argv[at + 1:]]


@pytest.mark.parametrize(("argv", "argument"), NAMED_ID_COMMANDS)
def test_an_id_above_the_range_is_a_usage_error_before_anything_is_opened(argv, argument):
    """The issue's steps — `dialogs press <chat> 2147483648` — on every action that names
    a message: exit 2 with the accepted range named, before the store and the pool. It
    used to lease the account's client and fail in the serializer, exit 1."""
    result, init_db, init_pool = _invoke(_spelled(argv, id=FIRST_ABOVE))

    _assert_refused(result, init_db, init_pool, argument, FIRST_ABOVE)


@pytest.mark.parametrize("bad_id", [0, pytest.param(-1, id="negative")])
def test_pin_message_is_not_given_a_non_positive_id(bad_id):
    """The lower bound is what breaks: Telethon reads a non-positive id on a pin as
    "unpin every message", so `pin-message <chat> 0 --yes` unpinned them all and
    printed `Message #0 pinned.`"""
    result, init_db, init_pool = _invoke(["dialogs", "pin-message", CHAT, str(bad_id), "--yes"])

    _assert_refused(result, init_db, init_pool, "MESSAGE_ID", bad_id)


async def test_telethon_reads_a_non_positive_pin_as_unpin_all():
    """Why the lower bound is checked — on Telethon's own code, not the issue's word: a
    pin of an id that is not positive never names a message, it sends
    `messages.unpinAllMessages` for the chat. Telethon's own client over a fake sender
    that records what reaches it and answers nothing; nothing connects."""
    client = TelegramClient(MemorySession(), 1, "offline", flood_sleep_threshold=0)
    dispatched: list = []

    def send(request, ordered=False):
        dispatched.append(request)
        future = asyncio.get_running_loop().create_future()
        future.set_exception(errors.UsernameNotOccupiedError(request))
        return future

    client._sender.send = send
    client.is_connected = MagicMock(return_value=True)
    peer = types.InputPeerChannel(channel_id=1900000107, access_hash=1)  # synthetic, rule #1453

    with pytest.raises(errors.RPCError):
        await client.pin_message(peer, 0)
    with pytest.raises(errors.RPCError):
        await client.unpin_message(peer, -5)
    with pytest.raises(errors.RPCError):
        await client.pin_message(peer, 5)  # the control: a positive id is the pin itself

    assert [type(request) for request in dispatched] == [
        UnpinAllMessagesRequest, UnpinAllMessagesRequest, UpdatePinnedMessageRequest,
    ]
    assert dispatched[2].id == 5
    assert all(request.peer is peer for request in dispatched)


@pytest.mark.parametrize(("argv", "argument"), LIST_ID_COMMANDS)
@pytest.mark.parametrize("bad_id", [FIRST_ABOVE, 0])
def test_a_list_holding_one_id_outside_the_range_is_refused_as_a_whole(argv, argument, bad_id):
    """`forward` and `delete-message` take a list: one id outside the range refuses the
    list — before the prompt, before anything is opened — whatever good ids sit beside it."""
    for tokens in (["5", str(bad_id), "7"], ["5,{0},7".format(bad_id)]):
        result, init_db, init_pool = _invoke(_with_tokens(argv, tokens))

        _assert_refused(result, init_db, init_pool, argument, bad_id)


@pytest.mark.parametrize(("argv", "_argument"), NAMED_ID_COMMANDS)
def test_the_top_of_the_range_passes_the_boundary(argv, _argument):
    """The scope guard: `2**31 - 1` is not a usage error. An id that names a message goes
    out as it is, so the wire carries the top itself — only a forward cursor, which
    Telethon sends as `min_id + 1`, stops one below it (#2319). The body is reached."""
    result, init_db, _init_pool = _invoke(_spelled(argv, id=TOP), stop=RuntimeError("stop here"))

    assert isinstance(result.exception, RuntimeError), result.output
    init_db.assert_awaited_once()


@pytest.mark.parametrize(
    "argv",
    [
        pytest.param(["dialogs", "unpin-message", CHAT, "--yes"], id="unpin-all"),
        pytest.param(["dialogs", "send", CHAT, "hello", "--yes"], id="plain-send"),
        pytest.param(["dialogs", "draft-save", CHAT, "hello"], id="plain-draft"),
    ],
)
def test_an_id_option_that_is_not_given_passes(argv):
    """``None`` — an option not given — is inside the rule: unpinning every message and a
    plain send or draft are reached as before."""
    result, init_db, _init_pool = _invoke(argv, stop=RuntimeError("stop here"))

    assert isinstance(result.exception, RuntimeError), result.output
    init_db.assert_awaited_once()


#: An id outside the range on either side: the value and its test id.
OUTSIDE = [(FIRST_ABOVE, "first-above"), (2**40, "future-id"), (0, "zero"), (-1, "negative")]

#: Every action by every id outside the range on the argparse path. A list spells an
#: id in digits alone, so a negative one is no id there — the refusal below the table.
ARGPARSE_CASES = [
    pytest.param(row.values[0], row.values[1], row.values[2], bad_id, id=f"{bad}-{row.id}")
    for row in NAMED_ID_NAMESPACES
    for bad_id, bad in OUTSIDE
    if row.values[1] != "message_ids" or bad_id >= 0
]


@pytest.mark.parametrize(("values", "attribute", "argument", "bad_id"), ARGPARSE_CASES)
def test_the_argparse_path_refuses_the_same_ids_before_opening_anything(values, attribute, argument, bad_id):
    """The argparse ``run(args)`` adapter reaches the shared body directly: it refuses
    first, as the Typer path does — one question, both entry points."""
    refused_value = [str(bad_id)] if attribute == "message_ids" else bad_id
    init_db = AsyncMock()
    with patch("tg_agent.cli.runtime.init_db", init_db), pytest.raises(typer.BadParameter) as refused:
        dialogs.run(cli_ns(**{**values, attribute: refused_value}))

    init_db.assert_not_awaited()
    message = refused.value.format_message()
    assert message.startswith(f"Invalid value for {argument}: ")
    assert f"must be a message id in 1…{TOP}, not {bad_id}" in message


#: The list actions on the argparse path: ``(values, attribute)``.
LIST_NAMESPACES = [
    pytest.param(row.values[0], row.values[1], id=row.id)
    for row in NAMED_ID_NAMESPACES
    if row.values[1] == "message_ids"
]


@pytest.mark.parametrize(("values", "attribute"), LIST_NAMESPACES)
def test_a_negative_token_in_a_list_keeps_the_invalid_id_refusal(values, attribute):
    """A list spells an id in digits alone: ``-1`` is no message id there, and the #1965
    refusal stands — exit 1, the token named, nothing was done — only earlier, before
    anything is opened, like the range refusal beside it."""
    init_db = AsyncMock()
    with patch("tg_agent.cli.runtime.init_db", init_db), pytest.raises(typer.Exit) as refused:
        dialogs.run(cli_ns(**{**values, attribute: ["5", "-1", "7"]}))

    assert refused.value.exit_code == 1
    init_db.assert_not_awaited()


@pytest.mark.parametrize("message_id", [TOP, pytest.param(1, id="first")])
def test_an_in_range_id_that_names_no_message_keeps_the_not_found_refusal(cli_env, message_id):
    """An id the wire carries goes out as given: one the chat does not hold is today's
    refusal — the read finds no message, exit 1 — after the client was leased for it."""
    from tests.test_dialogs_cli_and_web_actions import _mock_pool

    pool, client = _mock_pool()
    entity = SimpleNamespace(id=1)
    client.get_entity = AsyncMock(return_value=entity)
    client.get_input_entity = AsyncMock(return_value=entity)
    looked_up = []

    async def _no_message(_entity=None, ids=None, **_kwargs):
        # The serializer's own check: the wire refuses what is above the range.
        struct.pack("i", ids)
        looked_up.append(ids)
        return
        yield  # an async generator that answers nothing: the id names no message

    client.iter_messages = _no_message
    init_pool = AsyncMock(side_effect=lambda config, db, **_kwargs: (MagicMock(), pool))
    with patch("tg_agent.cli.runtime.init_pool", init_pool):
        result = CliRunner().invoke(app, ["dialogs", "press", CHAT, str(message_id), "--yes"])

    assert result.exit_code == 1, result.output
    assert result.stdout == ""
    assert "Error pressing button" in result.output and "message_not_found" in result.output
    assert looked_up == [message_id]
    pool.get_native_client_by_phone.assert_awaited_once()
    client.press_callback_button.assert_not_awaited()


def test_checked_message_id_passes_the_range_and_refuses_the_rest():
    """The one rule: an id is 1 up to the #2319 constant; an option not given passes."""
    from tg_agent.cli.commands.common import checked_message_id

    assert checked_message_id(1, "MESSAGE_ID") == 1
    assert checked_message_id(TOP, "MESSAGE_ID") == TOP
    assert checked_message_id(None, "--reply-to") is None
    for value in (0, -1, FIRST_ABOVE, 2**40):
        with pytest.raises(typer.BadParameter) as refused:
            checked_message_id(value, "MESSAGE_ID")
        assert refused.value.format_message() == (
            f"Invalid value for MESSAGE_ID: must be a message id in 1…{TOP}, not {value}"
        )
    # A Namespace caller may hand the id as text: the same refusal, never a traceback.
    with pytest.raises(typer.BadParameter) as refused:
        checked_message_id(cast("int", "5"), "MESSAGE_ID")
    assert refused.value.format_message() == f"Invalid value for MESSAGE_ID: must be a message id in 1…{TOP}, not '5'"


#: The parameter names a `dialogs` command gives a message id.
_ID_PARAMETERS = frozenset({"message_id", "message_ids", "reply_to", "comment_to"})


def test_every_dialogs_parameter_that_names_a_message_is_checked():
    """The guard: an action that takes a message id joins ``_MESSAGE_ID_ARGS`` with the
    argument's own name, and a stale entry is caught too. The issue's list missed five
    sibling commands of the same file — this is what keeps the next one from slipping."""
    checked = {
        action: {option for _name, option in names} for action, names in dialogs._MESSAGE_ID_ARGS.items()
    }
    declared: dict[str, set[str]] = {}
    for info in dialogs.dialogs_app.registered_commands:
        command, callback = info.name, info.callback
        assert command is not None and callback is not None
        for name, parameter in inspect.signature(callback).parameters.items():
            if name not in _ID_PARAMETERS:
                continue
            positional = isinstance(parameter.default, ArgumentInfo)
            declared.setdefault(command, set()).add(
                name.upper() if positional else "--" + name.replace("_", "-")
            )

    assert checked == declared
