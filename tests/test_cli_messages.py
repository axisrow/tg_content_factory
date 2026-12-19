"""Tests for CLI messages read command."""
from __future__ import annotations

import asyncio
import csv
import io
import json
import re
import struct
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
import typer
from telethon.errors import ChannelInvalidError, ChannelPrivateError
from telethon.tl.types import Channel as TLChannel
from telethon.tl.types import (
    ChatPhotoEmpty,
    Document,
    DocumentAttributeAudio,
    DocumentAttributeVideo,
    InputPeerChannel,
    MessageMediaDocument,
    MessageMediaPhoto,
    MessageMediaWebPage,
    PeerChannel,
)
from telethon.tl.types import User as TLUser

from tests.helpers import AsyncIterMessages, FakeCliTelethonClient, cached_dialog_lookup, make_mock_message
from tests.helpers import cli_add_channel as _add_channel
from tests.helpers import cli_ns as _ns
from tg_agent.cli.main import main
from tg_agent.config import AppConfig
from tg_agent.database import Database
from tg_agent.models import Account, Channel, Message

NOW = __import__("datetime").datetime(
    2025, 1, 1, 12, 0, 0, tzinfo=__import__("datetime").timezone.utc
)
pytestmark = pytest.mark.aiosqlite_serial


def _add_message(db, channel_id=100, message_id=1, text="hello", reactions_json=None, media_type=None):
    __import__("asyncio").run(
        db.insert_message(
            Message(
                channel_id=channel_id,
                message_id=message_id,
                text=text,
                date=NOW,
                reactions_json=reactions_json,
                media_type=media_type,
            )
        )
    )


def test_messages_read_text_format(cli_env, capsys):
    _add_channel(cli_env, channel_id=100, title="MsgCh")
    _add_message(cli_env, channel_id=100, message_id=1, text="test message")

    from tg_agent.cli.commands.messages import run

    run(_ns(
        messages_action="read",
        identifier="100",
        limit=50,
        live=False,
        phone=None,
        query="",
        date_from=None,
        date_to=None,
        topic_id=None,
        offset_id=None,
        output_format="text",
    ))
    out = capsys.readouterr().out
    assert "test message" in out
    assert "Total:" in out
    assert "reactions:" not in out


def test_messages_read_store_accepts_the_marked_channel_id(cli_env, capsys):
    """#2358: the store read resolves the marked ``-100<bare>`` spelling to the
    row stored bare — the same channel ``channel add -100…`` stored a moment ago."""
    _add_channel(cli_env, channel_id=1001900185, title="MarkedCh")
    _add_message(cli_env, channel_id=1001900185, message_id=1, text="stored post")

    from tg_agent.cli.commands.messages import run

    run(_ns(
        messages_action="read",
        identifier="-1001001900185",
        limit=50,
        live=False,
        phone=None,
        query="",
        date_from=None,
        date_to=None,
        topic_id=None,
        offset_id=None,
        output_format="text",
    ))
    captured = capsys.readouterr()
    assert "stored post" in captured.out
    assert captured.err == ""


def test_messages_read_text_format_with_reactions(cli_env, capsys):
    _add_channel(cli_env, channel_id=100, title="MsgCh")
    _add_message(
        cli_env,
        channel_id=100,
        message_id=1,
        text="reacted message",
        reactions_json='[{"emoji": "👍", "count": 5}, {"emoji": "❤️", "count": 2}]',
    )

    from tg_agent.cli.commands.messages import run

    run(_ns(
        messages_action="read",
        identifier="100",
        limit=50,
        live=False,
        phone=None,
        query="",
        date_from=None,
        date_to=None,
        topic_id=None,
        offset_id=None,
        output_format="text",
    ))
    out = capsys.readouterr().out
    assert "reacted message" in out
    assert "reactions: 👍 5 ❤️ 2" in out


def test_messages_read_json_format(cli_env, capsys):
    _add_channel(cli_env, channel_id=100, title="MsgCh")
    _add_message(
        cli_env,
        channel_id=100,
        message_id=1,
        text="json msg",
        reactions_json='[{"emoji": "🔥", "count": 7}]',
    )

    from tg_agent.cli.commands.messages import run

    run(_ns(
        messages_action="read",
        identifier="100",
        limit=50,
        live=False,
        phone=None,
        query="",
        date_from=None,
        date_to=None,
        topic_id=None,
        offset_id=None,
        output_format="json",
    ))
    out = capsys.readouterr().out
    data = json.loads(out)
    assert isinstance(data, list)
    assert any(m["text"] == "json msg" for m in data)
    assert any(m["reactions"] == [{"emoji": "🔥", "count": 7}] for m in data)


def test_messages_read_csv_format(cli_env, capsys):
    _add_channel(cli_env, channel_id=100, title="MsgCh")
    _add_message(
        cli_env,
        channel_id=100,
        message_id=1,
        text="csv msg",
        reactions_json='[{"emoji": "custom:42", "count": 3}]',
    )

    from tg_agent.cli.commands.messages import run

    run(_ns(
        messages_action="read",
        identifier="100",
        limit=50,
        live=False,
        phone=None,
        query="",
        date_from=None,
        date_to=None,
        topic_id=None,
        offset_id=None,
        output_format="csv",
    ))
    out = capsys.readouterr().out
    assert "csv msg" in out
    assert "channel_id" in out
    assert "reactions" in out.splitlines()[0]
    assert "custom:42 3" in out


def test_messages_read_with_query_filter(cli_env, capsys):
    _add_channel(cli_env, channel_id=100, title="MsgCh")
    _add_message(cli_env, channel_id=100, message_id=1, text="important alert")
    _add_message(cli_env, channel_id=100, message_id=2, text="boring stuff")

    from tg_agent.cli.commands.messages import run

    run(_ns(
        messages_action="read",
        identifier="100",
        limit=50,
        live=False,
        phone=None,
        query="important",
        date_from=None,
        date_to=None,
        topic_id=None,
        offset_id=None,
        output_format="json",
    ))
    out = capsys.readouterr().out
    data = json.loads(out)
    assert len(data) >= 1
    assert any("important" in m["text"] for m in data)


def test_messages_read_channel_not_found(cli_env, capsys):
    from tg_agent.cli.commands.messages import run

    with pytest.raises(typer.Exit) as exc_info:
        run(_ns(
            messages_action="read",
            identifier="99999",
            limit=50,
            live=False,
            phone=None,
            query="",
            date_from=None,
            date_to=None,
            topic_id=None,
            offset_id=None,
            output_format="text",
        ))
    captured = capsys.readouterr()
    assert "not found" in captured.err.lower()
    assert captured.out == ""
    assert exc_info.value.exit_code == 1


def test_messages_read_no_messages(cli_env, capsys):
    _add_channel(cli_env, channel_id=100, title="EmptyCh")

    from tg_agent.cli.commands.messages import run

    run(_ns(
        messages_action="read",
        identifier="100",
        limit=50,
        live=False,
        phone=None,
        query="",
        date_from=None,
        date_to=None,
        topic_id=None,
        offset_id=None,
        output_format="text",
    ))
    out = capsys.readouterr().out
    assert "No messages found" in out


def test_messages_read_by_pk(cli_env, capsys):
    pk = _add_channel(cli_env, channel_id=500, title="PkCh")
    _add_message(cli_env, channel_id=500, message_id=1, text="found by pk")

    from tg_agent.cli.commands.messages import run

    run(_ns(
        messages_action="read",
        identifier=str(pk),
        limit=50,
        live=False,
        phone=None,
        query="",
        date_from=None,
        date_to=None,
        topic_id=None,
        offset_id=None,
        output_format="json",
    ))
    out = capsys.readouterr().out
    data = json.loads(out)
    assert any(m["text"] == "found by pk" for m in data)


def test_messages_read_names_a_filtered_channels_history(cli_env, capsys):
    """#1917: the filter flag hides a channel from cross-channel search, not from its own read."""
    pk = _add_channel(cli_env, channel_id=600, title="FilteredCh")
    _add_message(cli_env, channel_id=600, message_id=1, text="still stored")
    asyncio.run(cli_env.repos.channels.set_channel_filtered(pk, True, origin="auto"))

    from tg_agent.cli.commands.messages import run

    run(_ns(
        messages_action="read",
        identifier=str(pk),
        limit=50,
        live=False,
        phone=None,
        query="",
        date_from=None,
        date_to=None,
        topic_id=None,
        offset_id=None,
        output_format="json",
    ))
    data = json.loads(capsys.readouterr().out)
    assert [m["text"] for m in data] == ["still stored"]


# --------------------------------------------------------------------------- #
# --live mode: default account is the DB primary (#1480)
# --------------------------------------------------------------------------- #

NOW_ISO = "2026-10-02T12:00:00+00:00"


async def _fake_iter(items):
    for item in items:
        yield item


def _run_live(cli_db, identifier, *, capsys, resolve_side_effect=None):
    from tg_agent.cli.commands.messages import messages_read_impl

    pool = MagicMock()
    pool.clients = {"+10000000001": object(), "+90000000009": object()}
    fake_client = MagicMock()
    fake_client.iter_messages = MagicMock(
        return_value=_fake_iter([SimpleNamespace(id=7, date=NOW_ISO, sender=None,
                                                 text="live hello", media=None)])
    )
    pool.get_native_client_by_phone = AsyncMock(return_value=(fake_client, "+90000000009"))
    if resolve_side_effect is not None:
        pool.resolve_entity_with_warm = AsyncMock(side_effect=resolve_side_effect)
    else:
        pool.resolve_entity_with_warm = AsyncMock(return_value=SimpleNamespace(id=1))
    pool.disconnect_all = AsyncMock()

    async def fake_init_db(_):
        return AppConfig(), cli_db

    async def fake_init_pool(_, __, **_kwargs):
        return MagicMock(), pool

    with patch("tg_agent.cli.runtime.init_db", side_effect=fake_init_db), \
         patch("tg_agent.cli.runtime.init_pool", side_effect=fake_init_pool):
        asyncio.run(messages_read_impl(
            "config.yaml", identifier=identifier, limit=10, live=True, phone=None,
        ))
    return pool, capsys.readouterr().out


def test_messages_read_live_defaults_to_db_primary(cli_db, capsys):
    """Sorted-first must NOT win: without --phone the DB primary is queried (#1480)."""
    asyncio.run(cli_db.add_account(Account(phone="+10000000001", session_string="a")))
    asyncio.run(cli_db.add_account(Account(phone="+90000000009", session_string="b", is_primary=True)))

    pool, out = _run_live(cli_db, "@somedialog", capsys=capsys)

    assert "live hello" in out
    assert pool.resolve_entity_with_warm.await_args.args[1] == "+90000000009"


def test_messages_read_live_resolve_failure_names_account_and_hints_phone(cli_db, capsys):
    """A resolve failure says which account was queried and hints --phone (#1480).

    Since #1486 it also fails the process: stderr + non-zero exit.
    """
    asyncio.run(cli_db.add_account(Account(phone="+90000000009", session_string="b", is_primary=True)))

    with pytest.raises(typer.Exit) as excinfo:
        _run_live(
            cli_db, "@somedialog", capsys=capsys,
            resolve_side_effect=ValueError("Cannot find any entity"),
        )

    assert excinfo.value.exit_code == 1
    err = capsys.readouterr().err
    assert "Cannot resolve '@somedialog' via account +90000000009" in err
    assert "--phone" in err


def test_messages_read_live_channel_pk_targets_the_channel(cli_db, capsys):
    """#2249: a numeric identifier naming a local channel row is that channel in
    --live — the same peer the marked-ID control addresses — never a bare
    Telegram user id built from the local row pk."""
    pk = _add_channel(cli_db, channel_id=9001, title="PkCh")

    pool, out = _run_live(cli_db, str(pk), capsys=capsys)

    target = pool.resolve_entity_with_warm.await_args.args[2]
    assert isinstance(target, PeerChannel)
    assert target.channel_id == 9001
    assert "live hello" in out


@pytest.mark.parametrize("miss", [
    ChannelInvalidError(None), ValueError("Could not find the input entity for PeerChannel(channel_id=9001)"),
])
def test_live_channel_pk_reads_matching_stored_username(cli_db, capsys, miss):
    pk = asyncio.run(cli_db.add_channel(Channel(channel_id=9001, title="Tracked", username="tracked_news")))
    entity = TLChannel(id=9001, title="Tracked", photo=ChatPhotoEmpty(), date=NOW)
    pool, out = _run_live(cli_db, str(pk), capsys=capsys, resolve_side_effect=[miss, entity])

    numeric, username = pool.resolve_entity_with_warm.await_args_list
    assert numeric.args[2] == PeerChannel(9001)
    assert username.args == (*numeric.args[:2], "@tracked_news")
    client = numeric.args[0]
    assert client.iter_messages.call_args.args == (entity,)
    assert "live hello" in out


@pytest.mark.parametrize("responses", [
    [ChannelInvalidError(None), TLUser(id=9001)],
    [ChannelInvalidError(None), TLChannel(id=9002, title="Other", photo=ChatPhotoEmpty(), date=NOW)],
    [TimeoutError("numeric timeout")],
    [ChannelPrivateError(None)],
])
def test_live_channel_pk_stops_before_history(cli_db, capsys, responses):
    pk = asyncio.run(cli_db.add_channel(Channel(channel_id=9001, title="Tracked", username="tracked_news")))
    calls = []

    def resolve(client, phone, peer, **kwargs):
        calls.append(client)
        response = responses[len(calls) - 1]
        if isinstance(response, Exception):
            raise response
        return response

    with pytest.raises(typer.Exit):
        _run_live(cli_db, str(pk), capsys=capsys, resolve_side_effect=resolve)
    assert len(calls) == len(responses)
    calls[0].iter_messages.assert_not_called()


@pytest.mark.parametrize("identifier", ["9001", "-1000000009001"])
def test_messages_read_live_channel_id_targets_the_channel(cli_db, capsys, identifier):
    """#2249 control: the channel_id spelling resolves to the same peer. #2358: so
    does Telegram's marked ``-100<bare>`` spelling — the row is found, and the
    peer carries the stored bare id, never the marked number sent raw."""
    _add_channel(cli_db, channel_id=9001, title="PkCh")

    pool, out = _run_live(cli_db, identifier, capsys=capsys)

    target = pool.resolve_entity_with_warm.await_args.args[2]
    assert isinstance(target, PeerChannel)
    assert target.channel_id == 9001
    assert getattr(target, "user_id", None) is None


def test_messages_read_live_unknown_numeric_stays_a_dialog_id(cli_db, capsys):
    """#2249 control: a numeric id naming no local row keeps the dialog-id path."""
    pool, out = _run_live(cli_db, "555555", capsys=capsys)

    assert pool.resolve_entity_with_warm.await_args.args[2] == 555555
    assert "live hello" in out


def test_messages_read_live_empty_phone_falls_back_to_default(cli_db, capsys):
    """`--phone ''` (templating agents pass empty strings) must fall back to the
    default account, not hard-error 'Account  not connected.' (#1480 review M1)."""
    asyncio.run(cli_db.add_account(Account(phone="+90000000009", session_string="b", is_primary=True)))

    from tg_agent.cli.commands.messages import messages_read_impl

    pool = MagicMock()
    pool.clients = {"+90000000009": object()}
    fake_client = MagicMock()
    fake_client.iter_messages = MagicMock(
        return_value=_fake_iter([SimpleNamespace(id=7, date=NOW_ISO, sender=None,
                                                 text="empty phone ok", media=None)])
    )
    pool.get_native_client_by_phone = AsyncMock(return_value=(fake_client, "+90000000009"))
    pool.resolve_entity_with_warm = AsyncMock(return_value=SimpleNamespace(id=1))
    pool.disconnect_all = AsyncMock()

    async def fake_init_db(_):
        return AppConfig(), cli_db

    async def fake_init_pool(_, __, **_kwargs):
        return MagicMock(), pool

    with patch("tg_agent.cli.runtime.init_db", side_effect=fake_init_db), \
         patch("tg_agent.cli.runtime.init_pool", side_effect=fake_init_pool):
        asyncio.run(messages_read_impl(
            "config.yaml", identifier="@somedialog", limit=10, live=True, phone="",
        ))

    out = capsys.readouterr().out
    assert "empty phone ok" in out
    assert "not connected" not in out


def _run_live_capturing(cli_db, *, phone):
    """Run one pinned live read with an init_pool that records its kwargs (#2237)."""
    from tg_agent.cli.commands.messages import messages_read_impl

    pool = MagicMock()
    pool.clients = {"+90000000009": object()}
    fake_client = MagicMock()
    fake_client.iter_messages = MagicMock(
        return_value=_fake_iter([SimpleNamespace(id=7, date=NOW_ISO, sender=None,
                                                 text="pinned read ok", media=None)])
    )
    pool.get_native_client_by_phone = AsyncMock(return_value=(fake_client, "+90000000009"))
    pool.resolve_entity_with_warm = AsyncMock(return_value=SimpleNamespace(id=1))
    pool.disconnect_all = AsyncMock()

    captured: dict = {}

    async def fake_init_db(_):
        return AppConfig(), cli_db

    async def fake_init_pool(_, __, **kwargs):
        captured.update(kwargs)
        return MagicMock(), pool

    with patch("tg_agent.cli.runtime.init_db", side_effect=fake_init_db), \
         patch("tg_agent.cli.runtime.init_pool", side_effect=fake_init_pool):
        asyncio.run(messages_read_impl(
            "config.yaml", identifier="@somedialog", limit=10, live=True, phone=phone,
        ))
    return captured, pool


def test_messages_read_live_pinned_phone_initializes_only_that_account(cli_db):
    """#2237: an explicit --phone initializes only that account — an unrelated
    account's stuck startup must not gate the read, and this account's connect
    refusal is the command's failure reason (init_pool re-raises it on the
    filtered empty pool, #2138)."""
    captured, pool = _run_live_capturing(cli_db, phone="+90000000009")

    assert captured.get("phones") == ["+90000000009"]
    assert pool.resolve_entity_with_warm.await_args.args[1] == "+90000000009"


def test_messages_read_live_without_phone_initializes_all(cli_db):
    """#2237 control: no --phone keeps the whole-pool initialization — the
    default-account pick needs the connected set."""
    captured, _pool = _run_live_capturing(cli_db, phone=None)

    assert captured.get("phones") is None


# ---------------------------------------------------------------------------
# issue #1598: --format json/csv must honor the declared format on empty
# results; errors go to stderr with a non-zero exit code; --live rejects
# non-text formats explicitly instead of silently ignoring --format.
# ---------------------------------------------------------------------------


def test_messages_read_json_empty_result_is_valid_json(cli_env, capsys):
    _add_channel(cli_env, channel_id=100, title="EmptyCh")

    from tg_agent.cli.commands.messages import run

    run(_ns(
        messages_action="read",
        identifier="100",
        limit=50,
        live=False,
        phone=None,
        query="",
        date_from=None,
        date_to=None,
        topic_id=None,
        offset_id=None,
        output_format="json",
    ))
    out = capsys.readouterr().out
    assert json.loads(out) == []


def test_messages_read_csv_empty_result_has_header(cli_env, capsys):
    _add_channel(cli_env, channel_id=100, title="EmptyCh")

    from tg_agent.cli.commands.messages import run

    run(_ns(
        messages_action="read",
        identifier="100",
        limit=50,
        live=False,
        phone=None,
        query="",
        date_from=None,
        date_to=None,
        topic_id=None,
        offset_id=None,
        output_format="csv",
    ))
    out = capsys.readouterr().out
    lines = out.splitlines()
    assert lines, "CSV output must not be empty"
    assert lines[0].startswith("id,")


def test_messages_read_channel_not_found_json_stderr_and_exit(cli_env, capsys):
    from tg_agent.cli.commands.messages import run

    with pytest.raises(typer.Exit) as exc_info:
        run(_ns(
            messages_action="read",
            identifier="99999",
            limit=50,
            live=False,
            phone=None,
            query="",
            date_from=None,
            date_to=None,
            topic_id=None,
            offset_id=None,
            output_format="json",
        ))
    captured = capsys.readouterr()
    assert captured.out == ""
    assert "not found" in captured.err.lower()
    assert exc_info.value.exit_code == 1


def test_messages_read_live_rejects_csv_format(cli_env, capsys):
    """Live CSV stays refused (#1598); live JSON became supported in #1872."""
    from tg_agent.cli.commands.messages import run

    with pytest.raises(typer.Exit) as exc_info:
        run(_ns(
            messages_action="read",
            identifier="100",
            limit=50,
            live=True,
            phone=None,
            query="",
            date_from=None,
            date_to=None,
            topic_id=None,
            offset_id=None,
            output_format="csv",
        ))
    captured = capsys.readouterr()
    assert captured.out == ""
    assert "csv" in captured.err.lower()
    assert exc_info.value.exit_code == 1


# ---------------------------------------------------------------------------
# issue #1872: --after-id forward cursor + live JSON envelope
# ---------------------------------------------------------------------------


def _live_msg(i, *, text="m", out=False, mentioned=False, sender=None, reply_to=None,
              media=None, grouped_id=None):
    return SimpleNamespace(
        id=i, date=NOW, sender=sender, text=text, media=media, out=out, mentioned=mentioned,
        reply_to=reply_to, grouped_id=grouped_id,
    )


def _run_live_read(cli_db, identifier, *, capsys, messages, entity, output_format="json",
                   after_id=None, offset_id=None, limit=10, cached_lookup=None):
    """One live read; ``cached_lookup`` is what the pool's dialog-cache lookup answers."""
    from tg_agent.cli.commands.messages import messages_read_impl

    pool = MagicMock()
    pool.clients = {"+90000000009": object()}
    fake_client = MagicMock()
    fake_client.iter_messages = MagicMock(return_value=_fake_iter(messages))
    pool.get_native_client_by_phone = AsyncMock(return_value=(fake_client, "+90000000009"))
    pool.resolve_entity_with_warm = AsyncMock(return_value=entity)
    pool.disconnect_all = AsyncMock()
    if cached_lookup is not None:
        pool._get_cached_dialog = cached_lookup

    async def fake_init_db(_):
        return AppConfig(), cli_db

    async def fake_init_pool(_, __, **_kwargs):
        return MagicMock(), pool

    with patch("tg_agent.cli.runtime.init_db", side_effect=fake_init_db), \
         patch("tg_agent.cli.runtime.init_pool", side_effect=fake_init_pool):
        asyncio.run(messages_read_impl(
            "config.yaml", identifier=identifier, limit=limit, live=True,
            phone="+90000000009", after_id=after_id, offset_id=offset_id,
            output_format=output_format,
        ))
    return fake_client, capsys.readouterr()


def test_messages_read_live_json_after_id_forward_cursor(cli_db, capsys):
    """--after-id fetches forward (min_id+reverse) and emits the cursor envelope."""
    msgs = [
        _live_msg(5, text="first", sender=TLUser(id=4242, first_name="Ann")),
        _live_msg(6, text="second"), _live_msg(7, text="third"),
    ]
    client, captured = _run_live_read(
        cli_db, "@friend", capsys=capsys, messages=msgs,
        entity=TLUser(id=4242, first_name="Ann"), after_id=4,
    )

    kwargs = client.iter_messages.call_args.kwargs
    assert kwargs["min_id"] == 4
    assert kwargs["reverse"] is True
    assert kwargs["limit"] == 11  # limit+1 powers the exact has_more (#1872)
    envelope = json.loads(captured.out)
    assert [m["id"] for m in envelope["messages"]] == [5, 6, 7]
    assert envelope["newest_id"] == 7
    assert envelope["has_more"] is False
    first = envelope["messages"][0]
    assert first["out"] is False
    assert first["addressed"] is True  # private chat: incoming is always addressed
    assert first["sender"] == "Ann"
    assert first["text"] == "first"
    assert first["date"] == NOW.isoformat()
    assert first["reply_to"] is None  # a top-level message


def test_messages_read_live_json_names_the_replied_message(cli_db, capsys):
    """#1938: a reply carries its target; a forum topic's root is a location, not a reply."""
    reply = SimpleNamespace(reply_to_msg_id=41, forum_topic=False)
    in_topic = SimpleNamespace(reply_to_msg_id=900, forum_topic=True)
    # A reply inside a topic keeps forum_topic; the topic's root moves to top_id.
    in_topic_reply = SimpleNamespace(reply_to_msg_id=41, reply_to_top_id=900, forum_topic=True)
    msgs = [_live_msg(5, text="question"), _live_msg(6, text="answer", reply_to=reply),
            _live_msg(7, text="in topic", reply_to=in_topic),
            _live_msg(8, text="answer in topic", reply_to=in_topic_reply)]
    _, captured = _run_live_read(
        cli_db, "@room", capsys=capsys, messages=msgs,
        entity=TLUser(id=4242, first_name="Ann"),
    )

    recs = {m["id"]: m["reply_to"] for m in json.loads(captured.out)["messages"]}
    assert recs == {5: None, 6: 41, 7: None, 8: 41}


def test_messages_read_live_text_marks_the_replied_message(cli_db, capsys):
    """#1938: the text header names the replied message, a top-level one stays as is."""
    reply = SimpleNamespace(reply_to_msg_id=41, forum_topic=False)
    msgs = [_live_msg(5, text="question"), _live_msg(6, text="answer", reply_to=reply)]
    _, captured = _run_live_read(
        cli_db, "@room", capsys=capsys, messages=msgs,
        entity=TLUser(id=4242, first_name="Ann"), output_format="text",
    )

    headers = [line for line in captured.out.splitlines() if line.startswith("[")]
    assert len(headers) == 2
    assert headers[0].endswith("#5")
    assert headers[1].endswith("#6 reply to #41")


def test_messages_read_live_json_after_id_truncates_with_has_more(cli_db, capsys):
    msgs = [_live_msg(i, text=f"m{i}") for i in range(5, 9)]
    _, captured = _run_live_read(
        cli_db, "@friend", capsys=capsys, messages=msgs,
        entity=TLUser(id=4242, first_name="Ann"), after_id=4, limit=2,
    )
    envelope = json.loads(captured.out)
    assert [m["id"] for m in envelope["messages"]] == [5, 6]
    assert envelope["newest_id"] == 6
    assert envelope["has_more"] is True


def test_messages_read_live_json_empty_is_clean_envelope(cli_db, capsys):
    _, captured = _run_live_read(
        cli_db, "@friend", capsys=capsys, messages=[],
        entity=TLUser(id=4242, first_name="Ann"), after_id=99,
    )
    envelope = json.loads(captured.out)
    # The chat is named even by an empty read (#2360); the rest is the #1872 envelope.
    assert {key: value for key, value in envelope.items() if not key.startswith("dialog_")} == {
        "messages": [], "newest_id": None, "has_more": False
    }
    assert envelope["dialog_id"] == 4242


def test_messages_read_live_json_group_addressed_by_mention(cli_db, capsys):
    msgs = [
        _live_msg(5, text="plain"),
        _live_msg(6, text="mention", mentioned=True),
        _live_msg(7, text="mine", out=True),
    ]
    _, captured = _run_live_read(
        cli_db, "@room", capsys=capsys, messages=msgs,
        entity=TLChannel(id=777, title="Room", photo=ChatPhotoEmpty(), date=NOW),
    )
    recs = {m["id"]: m for m in json.loads(captured.out)["messages"]}
    assert recs[5]["addressed"] is False
    assert recs[6]["addressed"] is True
    assert recs[7]["out"] is True
    assert recs[7]["addressed"] is False


def test_messages_read_live_json_sender_username_and_channel_title(cli_db, capsys):
    msgs = [
        _live_msg(5, sender=TLUser(id=1, first_name="A", username="ann")),
        _live_msg(6, sender=TLChannel(id=2, title="News", photo=ChatPhotoEmpty(), date=NOW)),
    ]
    _, captured = _run_live_read(
        cli_db, "@room", capsys=capsys, messages=msgs,
        entity=TLChannel(id=777, title="Room", photo=ChatPhotoEmpty(), date=NOW),
    )
    recs = {m["id"]: m for m in json.loads(captured.out)["messages"]}
    assert recs[5]["sender"] == "@ann"
    assert recs[6]["sender"] == "News"


def test_messages_read_live_text_after_id_stays_text(cli_db, capsys):
    """Text live output keeps its shape and chronological order (#1872, criterion 3)."""
    msgs = [_live_msg(6, text="t6"), _live_msg(5, text="t5")]
    _, captured = _run_live_read(
        cli_db, "@friend", capsys=capsys, messages=msgs,
        entity=TLUser(id=4242, first_name="Ann"), after_id=4, output_format="text",
    )
    out = captured.out
    assert "t5" in out and "t6" in out
    assert out.index("t5") < out.index("t6")
    with pytest.raises(ValueError):
        json.loads(out)


def test_messages_read_after_id_requires_live(cli_env, capsys):
    """--after-id is a live cursor — refused in DB mode (#1872, non-goal)."""
    from tg_agent.cli.commands.messages import run

    with pytest.raises(typer.Exit) as exc_info:
        run(_ns(
            messages_action="read",
            identifier="100",
            limit=50,
            live=False,
            phone=None,
            query="",
            date_from=None,
            date_to=None,
            topic_id=None,
            offset_id=None,
            after_id=5,
            output_format="text",
        ))
    captured = capsys.readouterr()
    assert captured.out == ""
    assert "--after-id" in captured.err
    assert exc_info.value.exit_code == 1


def test_messages_read_live_after_id_offset_id_conflict(cli_env, capsys):
    from tg_agent.cli.commands.messages import run

    with pytest.raises(typer.Exit) as exc_info:
        run(_ns(
            messages_action="read",
            identifier="100",
            limit=50,
            live=True,
            phone=None,
            query="",
            date_from=None,
            date_to=None,
            topic_id=None,
            offset_id=9,
            after_id=5,
            output_format="text",
        ))
    captured = capsys.readouterr()
    assert captured.out == ""
    assert "mutually exclusive" in captured.err
    assert exc_info.value.exit_code == 1


def test_messages_read_live_json_rejects_include_reaction_users(cli_env, capsys):
    from tg_agent.cli.commands.messages import run

    with pytest.raises(typer.Exit) as exc_info:
        run(_ns(
            messages_action="read",
            identifier="100",
            limit=50,
            live=True,
            phone=None,
            query="",
            date_from=None,
            date_to=None,
            topic_id=None,
            offset_id=None,
            after_id=None,
            include_reaction_users=True,
            output_format="json",
        ))
    captured = capsys.readouterr()
    assert captured.out == ""
    assert "--include-reaction-users" in captured.err
    assert exc_info.value.exit_code == 1


# ---------------------------------------------------------------------------
# issue #2252: --query / --date-from / --date-to filter the DB read alone
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("attr", "flag", "value"),
    [
        ("query", "--query", "needle"),
        ("date_from", "--date-from", "2000-01-01"),
        ("date_to", "--date-to", "2000-01-01"),
    ],
)
def test_messages_read_live_rejects_db_only_filters(cli_env, capsys, attr, flag, value):
    """#2252: a DB-only filter on a live read is refused by name, exit 1, before
    the pool is built — it used to reach an unfiltered live history read."""
    from tg_agent.cli.commands.messages import run

    init_pool = AsyncMock(
        side_effect=AssertionError(f"{flag} reached the live read: a Telegram request was next")
    )
    filters = {"query": "", "date_from": None, "date_to": None, attr: value}
    with patch("tg_agent.cli.runtime.init_pool", init_pool), pytest.raises(typer.Exit) as exc_info:
        run(_ns(
            messages_action="read",
            identifier="100",
            limit=1,
            live=True,
            phone=None,
            topic_id=None,
            offset_id=9,
            after_id=None,
            include_reaction_users=False,
            output_format="json",
            **filters,
        ))
    captured = capsys.readouterr()
    assert exc_info.value.exit_code == 1
    assert flag in captured.err
    assert captured.out == ""


def test_messages_read_live_names_every_db_only_filter(cli_env, capsys):
    """#2252: one refusal names every offending option."""
    from tg_agent.cli.commands.messages import run

    with patch("tg_agent.cli.runtime.init_pool", new_callable=AsyncMock) as init_pool, \
         pytest.raises(typer.Exit) as exc_info:
        run(_ns(
            messages_action="read",
            identifier="100",
            limit=1,
            live=True,
            phone=None,
            query="needle",
            date_from="2000-01-01",
            date_to="2000-01-01",
            topic_id=None,
            offset_id=None,
            after_id=None,
            output_format="text",
        ))
    captured = capsys.readouterr()
    assert init_pool.await_count == 0
    assert exc_info.value.exit_code == 1
    for flag in ("--query", "--date-from", "--date-to"):
        assert flag in captured.err
    assert captured.out == ""


# ---------------------------------------------------------------------------
# issue #2319: an id option at or above the message-id range never reaches the
# wire — it names no message, and the page it asks for needs no request.
# ---------------------------------------------------------------------------

#: The CSI escape sequences Rich draws with: every styled span opens and closes
#: with one.
_CSI_ESCAPES = re.compile(r"\x1b\[[0-?]*[ -/]*[@-~]")
#: Box drawing and block elements — the frame of a Rich panel (│ ─ ╭ ╰ and the like).
_BOX_CHARACTERS = re.compile(r"[─-▟]")


def plain_terminal_text(text: str) -> str:
    """*text* as one line with its terminal rendering taken out (#2347).

    Typer shows a usage error through Rich, and on CI the console is forced to
    a terminal (``GITHUB_ACTIONS``, like ``FORCE_COLOR``): the flag is drawn
    with every dash styled apart — a reset lands between the two of
    ``--status`` — and the message is wrapped inside a box at the console
    width, so no phrase of it is a substring of the raw output. Escape
    sequences are dropped, the box characters removed and the whitespace
    collapsed; what is left reads as the plain message, whatever the width or
    the colour it was drawn with. The exit code stays the assertion that does
    not depend on the rendering at all.
    """
    unframed = _BOX_CHARACTERS.sub("", _CSI_ESCAPES.sub("", text))
    return " ".join(unframed.split())


_WIRE_PHONE = "+79000000001"
_WIRE_PEER = InputPeerChannel(channel_id=1900000107, access_hash=1)
_WIRE_USERNAME = "@cursor_chat"
#: The clean empty page: the #1872 envelope, which names the chat it addressed
#: even empty (#2360) — the marked id of ``_WIRE_PEER`` and the class that id
#: names; an input peer carries no title and the account caches no dialog.
_EMPTY_ENVELOPE = {
    "messages": [], "newest_id": None, "has_more": False,
    "dialog_id": -1001900000107, "dialog_type": "channel", "dialog_title": None,
}
#: The issue's two values: a future id, and the top of the 32-bit range.
_ABOVE_THE_RANGE = [
    pytest.param(2**40, id="future-id"),
    pytest.param(2**31 - 1, id="range-top"),
]


def _wire_iter_messages(_entity, **kwargs):
    """``iter_messages`` as the wire sees it (#2319).

    Telethon sends a forward cursor as ``min_id + 1`` in ``offset_id`` and a
    topic as the reply request's ``msg_id``, and its serializer packs both as
    32-bit integers — a wider one fails there, before any request leaves. The
    double refuses the same values with the serializer's own error, so a test
    reads what the live command printed in the issue.
    """
    offset_id = kwargs.get("offset_id", 0)
    if kwargs.get("reverse"):
        offset_id = max(offset_id, kwargs.get("min_id", 0)) + 1
    for value in (offset_id, kwargs.get("reply_to", 0)):
        struct.pack("i", value)
    return AsyncIterMessages([make_mock_message(7, text="stored post")])


def _wire_account(cli_env, telethon_cli_spy) -> FakeCliTelethonClient:
    """One account whose client refuses on the wire what the serializer refuses."""
    asyncio.run(
        cli_env.add_account(Account(phone=_WIRE_PHONE, session_string="session-a", is_primary=True))
    )
    client = FakeCliTelethonClient(
        entity_resolver=lambda _peer: _WIRE_PEER,
        iter_messages_factory=_wire_iter_messages,
    )
    return telethon_cli_spy.bind(_WIRE_PHONE, client)


def _run_cli(argv: list[str]) -> int:
    """``main()`` with *argv* as the process argv: the exit code (0 for a clean return)."""
    with patch("sys.argv", ["tg-agent", *argv]):
        try:
            main()
        except SystemExit as exc:
            return exc.code if isinstance(exc.code, int) else 1
    return 0


def _read_live(*options: str) -> int:
    return _run_cli([
        "messages", "read", _WIRE_USERNAME, "--live", "--format", "json", "--phone", _WIRE_PHONE,
        *options,
    ])


@pytest.mark.parametrize("output_format", ["json", "text"])
@pytest.mark.parametrize("above_range", _ABOVE_THE_RANGE)
def test_messages_read_live_after_id_above_the_range_is_a_clean_empty_page(
    cli_env, telethon_cli_spy, capsys, above_range, output_format
):
    """#2319: a forward cursor at or above the message-id range names no message —
    the clean empty page of #1872, exit 0, no history request. It used to leave
    for the serializer and end with ``'i' format requires …`` on stderr."""
    client = _wire_account(cli_env, telethon_cli_spy)

    code = _run_cli([
        "messages", "read", _WIRE_USERNAME, "--live", "--limit", "3",
        "--after-id", str(above_range), "--format", output_format, "--phone", _WIRE_PHONE,
    ])

    captured = capsys.readouterr()
    assert code == 0
    assert plain_terminal_text(captured.err) == ""
    if output_format == "json":
        assert json.loads(captured.out) == _EMPTY_ENVELOPE
    else:
        assert plain_terminal_text(captured.out) == "No messages found."
    client.iter_messages.assert_not_called()


@pytest.mark.parametrize("above_range", _ABOVE_THE_RANGE)
def test_messages_read_live_topic_id_above_the_range_is_a_clean_empty_page(
    cli_env, telethon_cli_spy, capsys, above_range
):
    """#2319: a topic id at or above the range is no topic — the clean empty page,
    exit 0, no request (the same ``iter_messages`` seam as the forward cursor)."""
    client = _wire_account(cli_env, telethon_cli_spy)

    code = _read_live("--topic-id", str(above_range))

    captured = capsys.readouterr()
    assert code == 0
    assert plain_terminal_text(captured.err) == ""
    assert json.loads(captured.out) == _EMPTY_ENVELOPE
    client.iter_messages.assert_not_called()


@pytest.mark.parametrize("above_range", _ABOVE_THE_RANGE)
def test_messages_read_live_offset_id_above_the_range_reads_from_the_newest(
    cli_env, telethon_cli_spy, capsys, above_range
):
    """#2319: every message is before an offset that high — the page is read from
    the newest, as ``--offset-id 0`` reads it, and the id itself never leaves."""
    client = _wire_account(cli_env, telethon_cli_spy)

    code = _read_live("--offset-id", str(above_range))

    captured = capsys.readouterr()
    assert code == 0
    assert plain_terminal_text(captured.err) == ""
    envelope = json.loads(captured.out)
    assert [m["id"] for m in envelope["messages"]] == [7]
    assert envelope["has_more"] is False
    kwargs = client.iter_messages.call_args.kwargs
    assert "offset_id" not in kwargs
    assert kwargs["limit"] == 51  # limit + 1 powers has_more (#1872)


def test_messages_read_live_last_carryable_cursor_still_reaches_the_wire(cli_env, telethon_cli_spy, capsys):
    """The scope guard: the last cursor the wire carries (2**31 - 2 — Telethon
    sends it as ``min_id + 1``) still goes to Telegram as given."""
    client = _wire_account(cli_env, telethon_cli_spy)
    last = 2**31 - 2

    assert _read_live("--after-id", str(last)) == 0

    kwargs = client.iter_messages.call_args.kwargs
    assert kwargs["min_id"] == last
    assert kwargs["reverse"] is True
    captured = capsys.readouterr()
    assert plain_terminal_text(captured.err) == ""
    assert json.loads(captured.out)["messages"][0]["id"] == 7


def test_messages_read_live_offset_and_topic_inside_the_range_reach_the_wire_unchanged(
    cli_env, telethon_cli_spy, capsys
):
    """The scope guard: an offset and a topic below the range still go to Telegram
    as given — #2319 guards the top of the range alone."""
    client = _wire_account(cli_env, telethon_cli_spy)

    assert _read_live("--offset-id", str(2**31 - 2), "--topic-id", "5") == 0

    kwargs = client.iter_messages.call_args.kwargs
    assert kwargs["offset_id"] == 2**31 - 2
    assert kwargs["reply_to"] == 5
    assert "min_id" not in kwargs
    captured = capsys.readouterr()
    assert plain_terminal_text(captured.err) == ""
    assert json.loads(captured.out)["messages"][0]["id"] == 7


def test_run_wrapper_answers_the_empty_page_for_a_cursor_above_the_range(cli_db, capsys):
    """The argparse ``run`` wrapper shares the body: the same clean page, no request."""
    from tg_agent.cli.commands.messages import run

    pool = MagicMock()
    pool.clients = {_WIRE_PHONE: object()}
    fake_client = MagicMock()
    fake_client.iter_messages = MagicMock(side_effect=_wire_iter_messages)
    pool.get_native_client_by_phone = AsyncMock(return_value=(fake_client, _WIRE_PHONE))
    pool.resolve_entity_with_warm = AsyncMock(return_value=_WIRE_PEER)
    pool.disconnect_all = AsyncMock()

    async def fake_init_db(_):
        return AppConfig(), cli_db

    async def fake_init_pool(_, __, **_kwargs):
        return MagicMock(), pool

    with patch("tg_agent.cli.runtime.init_db", side_effect=fake_init_db), \
         patch("tg_agent.cli.runtime.init_pool", side_effect=fake_init_pool):
        run(_ns(
            messages_action="read",
            identifier=_WIRE_USERNAME,
            limit=10,
            live=True,
            phone=_WIRE_PHONE,
            query="",
            date_from=None,
            date_to=None,
            topic_id=None,
            offset_id=None,
            after_id=2**40,
            output_format="json",
        ))

    captured = capsys.readouterr()
    assert json.loads(captured.out) == _EMPTY_ENVELOPE
    assert plain_terminal_text(captured.err) == ""
    fake_client.iter_messages.assert_not_called()


# ---------------------------------------------------------------------------
# issue #2345: --format json/csv have no `Total: N+` header, so a page --limit
# cut says so on stderr
# ---------------------------------------------------------------------------

#: A channel of the rule's id shape (#1453).
CUT_CHANNEL = 1900000107

#: The one stderr line of a page that `--limit` cut.
CUT_LINE = "Warning: truncated at --limit 1: 1 of 1+ messages included (raise --limit for the rest)."


def _seed_three_posts(db) -> None:
    """A channel with three stored posts."""
    _add_channel(db, channel_id=CUT_CHANNEL, title="CutCh")
    for n in (1, 2, 3):
        _add_message(db, channel_id=CUT_CHANNEL, message_id=n, text=f"post {n}")


def _read_cut_channel(limit: int, output_format: str, capsys):
    from tg_agent.cli.commands.messages import run

    run(_ns(
        messages_action="read",
        identifier=str(CUT_CHANNEL),
        limit=limit,
        live=False,
        phone=None,
        query="",
        date_from=None,
        date_to=None,
        topic_id=None,
        offset_id=None,
        output_format=output_format,
    ))
    return capsys.readouterr()


@pytest.mark.parametrize("fmt", ["json", "csv"])
def test_messages_read_json_and_csv_cut_by_limit_say_so_on_stderr(cli_env, capsys, fmt):
    """#2345: the text mode prints `Total: 1+ messages (showing 1)`; a bare array and a
    CSV grid cannot — the cut is one stderr line, and stdout keeps its schema."""
    _seed_three_posts(cli_env)

    captured = _read_cut_channel(1, fmt, capsys)

    shown = json.loads(captured.out) if fmt == "json" else captured.out.splitlines()[1:]
    assert len(shown) == 1
    assert captured.err.splitlines() == [CUT_LINE]


def test_messages_read_text_cut_keeps_its_total_plus_line_and_no_warning(cli_env, capsys):
    """The text mode already says it on stdout; it gets no second line on stderr."""
    _seed_three_posts(cli_env)

    captured = _read_cut_channel(1, "text", capsys)

    assert "Total: 1+ messages (showing 1)" in captured.out
    assert captured.err == ""


@pytest.mark.parametrize("fmt", ["json", "csv"])
def test_messages_read_json_and_csv_within_the_limit_say_nothing(cli_env, capsys, fmt):
    """A page that holds the channel's whole history is not announced as a cut."""
    _seed_three_posts(cli_env)

    captured = _read_cut_channel(50, fmt, capsys)

    shown = json.loads(captured.out) if fmt == "json" else captured.out.splitlines()[1:]
    assert len(shown) == 3
    assert captured.err == ""


# ---------------------------------------------------------------------------
# issue #2320: `id` names the Telegram message id in both modes — the store
# JSON/CSV used to put the row primary key there — and the store key rides
# beside it as `row_id`.
# ---------------------------------------------------------------------------

IDS_CHANNEL_ID = 1900000107
IDS_POST_ID = 5001


def _store_key(db, message_id: int) -> int:
    """The primary key of the row ``message_id`` of the ids channel is stored under."""
    rows = asyncio.run(
        db.repos.messages.get_messages_by_channel_message_ids([(IDS_CHANNEL_ID, message_id)])
    )
    assert len(rows) == 1
    return rows[0].id


def _read_store(identifier, output_format="json"):
    """One store read of ``messages read`` through the argparse ``run`` wrapper."""
    from tg_agent.cli.commands.messages import run

    run(_ns(
        messages_action="read",
        identifier=identifier,
        limit=10,
        live=False,
        phone=None,
        query="",
        date_from=None,
        date_to=None,
        topic_id=None,
        offset_id=None,
        output_format=output_format,
    ))


def test_messages_read_json_id_is_the_telegram_message_id(cli_env, capsys):
    """#2320: the store JSON's `id` is the Telegram message id — the value the
    live envelope and the text `#N` carry, the one `dialogs delete-message`
    takes — with `message_id` beside it and the store key in `row_id`."""
    pk = _add_channel(cli_env, channel_id=IDS_CHANNEL_ID, title="IdsCh")
    _add_message(cli_env, channel_id=IDS_CHANNEL_ID, message_id=IDS_POST_ID, text="stored post")
    key = _store_key(cli_env, IDS_POST_ID)
    assert key != IDS_POST_ID  # the fixture keeps the two id spaces apart

    _read_store(str(pk))

    record = json.loads(capsys.readouterr().out)[0]
    assert record["id"] == IDS_POST_ID
    assert record["message_id"] == IDS_POST_ID
    assert record["row_id"] == key


def test_messages_read_csv_id_is_the_telegram_message_id(cli_env, capsys):
    """#2320: the store CSV's `id` column is the Telegram message id too; the
    store key has a `row_id` column of its own."""
    pk = _add_channel(cli_env, channel_id=IDS_CHANNEL_ID, title="IdsCh")
    _add_message(cli_env, channel_id=IDS_CHANNEL_ID, message_id=IDS_POST_ID, text="csv post")
    key = _store_key(cli_env, IDS_POST_ID)

    _read_store(str(pk), output_format="csv")

    row = next(csv.DictReader(io.StringIO(capsys.readouterr().out)))
    assert row["id"] == str(IDS_POST_ID)
    assert row["message_id"] == str(IDS_POST_ID)
    assert row["row_id"] == str(key)


def test_messages_read_store_and_live_json_name_one_id(tmp_path, cli_init_patch, capsys):
    """#2320: one post read from the store and live gives one `id` — the
    Telegram message id — whichever mode answered; `row_id` is the store key."""
    seed = Database(
        str(tmp_path / "ids.db"), session_encryption_secret="test-session-encryption-key"
    )
    asyncio.run(seed.initialize())
    try:
        pk = _add_channel(seed, channel_id=IDS_CHANNEL_ID, title="IdsCh")
        _add_message(seed, channel_id=IDS_CHANNEL_ID, message_id=IDS_POST_ID, text="same post")
        key = _store_key(seed, IDS_POST_ID)
        assert key != IDS_POST_ID
        # Each command closes the database it was given: the store read opens
        # its own connection to the seeded file, the live read the seed itself.
        with cli_init_patch(seed, "tg_agent.cli.runtime.init_db", fresh_database=True):
            _read_store(str(pk))
            stored = json.loads(capsys.readouterr().out)[0]
        _, captured = _run_live_read(
            seed, str(pk), capsys=capsys, messages=[_live_msg(IDS_POST_ID, text="same post")],
            entity=TLChannel(id=IDS_CHANNEL_ID, title="IdsCh", photo=ChatPhotoEmpty(), date=NOW),
        )
    finally:
        asyncio.run(seed.close())
    live = json.loads(captured.out)["messages"][0]

    assert live["id"] == IDS_POST_ID
    assert stored["id"] == live["id"]
    assert stored["message_id"] == live["id"]
    assert stored["row_id"] == key


# ---------------------------------------------------------------------------
# issue #2360: the live envelope names the chat it read — a channel, Saved
# Messages and a bot chat used to answer one shape with nothing to tell them
# apart.
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("entity", "dialog_id", "dialog_type", "dialog_title"),
    [
        (
            TLChannel(id=1900000107, title="Room", photo=ChatPhotoEmpty(), date=NOW),
            -1001900000107,
            "channel",
            "Room",
        ),
        (TLUser(id=9000000042, first_name="Ann", last_name="Lee"), 9000000042, "dm", "Ann Lee"),
    ],
    ids=["channel", "private-chat"],
)
def test_messages_read_live_json_names_the_chat_it_read(
    cli_db, capsys, entity, dialog_id, dialog_type, dialog_title
):
    """#2360: the envelope carries the marked dialog id of the chat it read — the
    form `dialogs export-history` and `messages wait --json` use — with its type
    and title, after the fields #1872 pinned."""
    _, captured = _run_live_read(
        cli_db, "@room", capsys=capsys, messages=[_live_msg(5)], entity=entity
    )

    envelope = json.loads(captured.out)
    assert list(envelope) == ["messages", "newest_id", "has_more", "dialog_id", "dialog_type", "dialog_title"]
    named = (envelope["dialog_id"], envelope["dialog_type"], envelope["dialog_title"])
    assert named == (dialog_id, dialog_type, dialog_title)


def test_messages_read_live_json_takes_the_chat_from_the_dialog_cache(cli_db, capsys):
    """#2360: the dialog cache of the account that read names the chat the way
    `dialogs list` does — a user id the cache holds as Saved Messages reads
    `saved`, not one more private chat. The lookup is the pool's own."""
    _, captured = _run_live_read(
        cli_db, "@room", capsys=capsys, messages=[_live_msg(5)],
        entity=TLUser(id=9000000042, first_name="Ann"),
        cached_lookup=cached_dialog_lookup(
            "+90000000009",
            {"channel_id": 9000000042, "channel_type": "saved", "title": "Saved Messages"},
        ),
    )

    envelope = json.loads(captured.out)
    named = (envelope["dialog_id"], envelope["dialog_type"], envelope["dialog_title"])
    assert named == (9000000042, "saved", "Saved Messages")


def test_messages_read_live_json_keeps_the_resolved_chat_where_the_cache_holds_another_peer_family(
    cli_db, capsys
):
    """#2360 review: the pool's lookup strips the marker, so the account's DM cached under
    1900000107 answered for the channel ``-1001900000107`` — the envelope named that read a
    private chat. A row of another peer family is not the chat read: the class the marked id
    names and the resolved peer's own title stand."""
    _, captured = _run_live_read(
        cli_db, "@room", capsys=capsys, messages=[_live_msg(5)],
        entity=TLChannel(id=1900000107, title="Room", photo=ChatPhotoEmpty(), date=NOW),
        cached_lookup=cached_dialog_lookup(
            "+90000000009", {"channel_id": 1900000107, "channel_type": "dm", "title": "Ann"},
        ),
    )

    envelope = json.loads(captured.out)
    named = (envelope["dialog_id"], envelope["dialog_type"], envelope["dialog_title"])
    assert named == (-1001900000107, "channel", "Room")


# ---------------------------------------------------------------------------
# issue #2361: the stored media_type reaches the store output of `messages
# read` — json, csv and text — so a photo post and a text post no longer
# render alike; the live text mode always printed `[media: …]`.
# ---------------------------------------------------------------------------

MEDIA_CHANNEL_ID = 1900000108
MEDIA_POST_ID = 5002


def _seed_photo_and_text_post(db) -> int:
    """A photo post without a caption and a text post in one channel; the pk is returned."""
    pk = _add_channel(db, channel_id=MEDIA_CHANNEL_ID, title="MediaCh")
    _add_message(db, channel_id=MEDIA_CHANNEL_ID, message_id=MEDIA_POST_ID, text=None, media_type="photo")
    _add_message(
        db, channel_id=MEDIA_CHANNEL_ID, message_id=MEDIA_POST_ID + 1, text="text post"
    )
    return pk


def test_messages_read_json_record_carries_the_stored_media_type(cli_env, capsys):
    """#2361: the store JSON's `media_type` is the stored value — `photo` for a
    photo post, `null` for a text post — appended after the existing fields."""
    pk = _seed_photo_and_text_post(cli_env)

    _read_store(str(pk))

    records = {m["message_id"]: m for m in json.loads(capsys.readouterr().out)}
    assert records[MEDIA_POST_ID]["media_type"] == "photo"
    assert records[MEDIA_POST_ID]["text"] is None
    assert records[MEDIA_POST_ID + 1]["media_type"] is None
    assert list(records[MEDIA_POST_ID])[-1] == "media_type"  # additive: last key


def test_messages_read_csv_has_a_media_type_column(cli_env, capsys):
    """#2361: the store CSV carries `media_type` before the `row_id` the #2320
    contract appends, so the sender block #1914 pinned stays last; a photo
    post's cell is `photo`, a text post's is empty."""
    pk = _seed_photo_and_text_post(cli_env)

    _read_store(str(pk), output_format="csv")

    out = capsys.readouterr().out
    columns = out.splitlines()[0].split(",")
    media_at = columns.index("media_type")
    assert columns[media_at + 1 :] == ["row_id", "sender_id", "sender_name", "sender_username", "sender_kind"]
    assert columns[: media_at + 1] == [
        "id", "channel_id", "message_id", "date", "text",
        "topic_id", "topic_title", "views", "forwards", "reactions", "media_type",
    ]
    rows = {r["message_id"]: r for r in csv.DictReader(io.StringIO(out))}
    assert rows[str(MEDIA_POST_ID)]["media_type"] == "photo"
    assert rows[str(MEDIA_POST_ID + 1)]["media_type"] == ""


def test_messages_read_text_marks_a_photo_post(cli_env, capsys):
    """#2361: the store text output names a post's media — `[media: photo]` on
    the preview line, the live text mode's marker — so a photo without a
    caption no longer prints as a text-less post."""
    pk = _seed_photo_and_text_post(cli_env)

    _read_store(str(pk), output_format="text")

    out = capsys.readouterr().out
    assert "[media: photo]" in out
    lines = out.splitlines()
    photo_header = next(i for i, line in enumerate(lines) if f"#{MEDIA_POST_ID}" in line)
    text_header = next(i for i, line in enumerate(lines) if f"#{MEDIA_POST_ID + 1}" in line)
    assert lines[photo_header + 1].strip() == "[media: photo]"
    assert lines[text_header + 1].strip() == "text post"  # a text post keeps no marker
    assert "[media" not in lines[text_header + 1]


# ---------------------------------------------------------------------------
# issue #2343: the live JSON says what the live text says about a message's
# media — `media_type`, in the vocabulary the store output carries (#2361) —
# and names the album a message belongs to (`grouped_id`); a photo without a
# caption used to be a record with `"text": null` and nothing else.
# ---------------------------------------------------------------------------

ALBUM_ID = 5900000001
#: The keys of a live record: the #1872 fields in their order, the new ones last.
_LIVE_RECORD_KEYS = [
    "id", "out", "addressed", "date", "sender", "reply_to", "text", "media_type", "grouped_id",
]


def _document(*attributes):
    """A document message as Telethon hands it over — its kind is in the attributes."""
    return MessageMediaDocument(document=Document(
        id=2000000001, access_hash=7, file_reference=b"", date=NOW, mime_type="application/octet-stream",
        size=5, dc_id=2, attributes=list(attributes),
    ))


def test_messages_read_live_json_names_the_media_and_the_album(cli_db, capsys):
    """#2343: every record carries `media_type` and `grouped_id`, appended after
    the #1872 fields — a photo without a caption is `photo`, the photos of an
    album share one `grouped_id`, a single photo and a text post carry none."""
    msgs = [
        _live_msg(5, text=None, media=MessageMediaPhoto(), grouped_id=ALBUM_ID),
        _live_msg(6, text=None, media=MessageMediaPhoto(), grouped_id=ALBUM_ID),
        _live_msg(7, text="album caption", media=MessageMediaPhoto(), grouped_id=ALBUM_ID),
        _live_msg(8, text=None, media=MessageMediaPhoto()),
        _live_msg(9, text="plain text"),
    ]
    _, captured = _run_live_read(
        cli_db, "@room", capsys=capsys, messages=msgs, entity=TLUser(id=9000000042, first_name="Ann"),
    )

    records = json.loads(captured.out)["messages"]
    assert [list(record) for record in records] == [_LIVE_RECORD_KEYS] * 5
    assert [(r["media_type"], r["grouped_id"], r["text"]) for r in records] == [
        ("photo", ALBUM_ID, None), ("photo", ALBUM_ID, None), ("photo", ALBUM_ID, "album caption"),
        ("photo", None, None), (None, None, "plain text"),
    ]


def test_messages_read_live_json_media_type_is_the_stored_vocabulary(cli_db, capsys):
    """#2343: `media_type` is the vocabulary the store output of this command
    carries (#2361) — the one `search` and `export` print — so the key means the
    same thing in both modes: a voice note, a video and a link preview are told
    apart, where the text marker names the Telethon class `MessageMediaDocument`."""
    msgs = [
        _live_msg(5, media=MessageMediaPhoto()),
        _live_msg(6, media=_document(DocumentAttributeAudio(duration=1, voice=True))),
        _live_msg(7, media=_document(DocumentAttributeVideo(duration=1, w=1, h=1))),
        _live_msg(8, text="see the link", media=MessageMediaWebPage(webpage=None)),
        _live_msg(9, text="plain text"),
    ]
    _, captured = _run_live_read(
        cli_db, "@room", capsys=capsys, messages=msgs, entity=TLUser(id=9000000042, first_name="Ann"),
    )

    assert [r["media_type"] for r in json.loads(captured.out)["messages"]] == [
        "photo", "voice", "video", "web_page", None,
    ]


def test_messages_read_live_text_output_gains_no_field(cli_db, capsys):
    """#2343: the text output is unchanged — the two fields are machine-readable
    alone; the text keeps its `[media: …]` marker."""
    msgs = [_live_msg(5, text=None, media=MessageMediaPhoto(), grouped_id=ALBUM_ID), _live_msg(6, text="t6")]
    _, captured = _run_live_read(
        cli_db, "@room", capsys=capsys, messages=msgs, entity=TLUser(id=9000000042, first_name="Ann"),
        output_format="text",
    )

    out = captured.out
    assert "[media: MessageMediaPhoto]" in out
    assert "media_type" not in out and "grouped_id" not in out
