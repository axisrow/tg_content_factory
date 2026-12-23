"""Tests for src/cli/commands/channel.py — CLI channel subcommands."""

from __future__ import annotations

import argparse
import asyncio
import json
from datetime import datetime, timezone
from types import SimpleNamespace
from typing import ClassVar
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
import typer

from tests.helpers import AsyncIterMessages, fake_asyncio_run, make_cli_config, make_cli_db, plain_terminal_text
from tests.helpers import cli_add_channel as _add_channel
from tests.helpers import cli_ns as _ns
from tg_agent.cli.commands.channel import _handle_tag, run, tag_add_impl, tag_get_impl, tag_set_impl
from tg_agent.database import Database
from tg_agent.models import Message


@pytest.mark.anyio
async def test_channel_add_lets_a_local_refusal_reach_the_receipt(capsys):
    """#2059: `channel add` must not swallow a local-limit refusal into
    "Could not resolve channel" (both refusal classes are RuntimeError
    subclasses, the old arms ate them): the refusal escapes add_impl to
    main()'s curated receipt funnel instead."""
    from types import SimpleNamespace

    from telethon_floodgate import TelegramRateLimitedError

    from tg_agent.cli import runtime
    from tg_agent.cli.commands.channel import add_impl
    from tg_agent.config import AppConfig
    from tg_shared.auth import TelegramAuth

    deferred = TelegramRateLimitedError(
        "+70000000001",
        "resolve",
        3600,
        message="username resolve deferred: every connected account is paused "
        "by the local flood guard; retry in 3600s",
    )
    fake_pool = SimpleNamespace(
        clients={"+70000000001": object()},
        resolve_channel=AsyncMock(side_effect=deferred),
        disconnect_all=AsyncMock(),
    )
    db = MagicMock()
    db.close = AsyncMock()

    async def fake_init_db(_config_path):
        return AppConfig(), db

    async def fake_init_pool(_config, _db, **_kwargs):
        return TelegramAuth(0, ""), fake_pool

    with patch.object(runtime, "init_db", fake_init_db), patch.object(
        runtime, "init_pool", fake_init_pool
    ):
        with pytest.raises(TelegramRateLimitedError) as excinfo:
            await add_impl("unused.yaml", identifier="@somechannel")

    assert excinfo.value is deferred
    # One capture: a second readouterr() returns an empty capture, so half of
    # a chained assertion checks nothing. The old swallowed path printed
    # "Could not resolve channel: ..." to stderr — exclude that signature,
    # not just the hint (cli_error prints to stderr).
    captured = capsys.readouterr()
    assert "Could not resolve channel" not in captured.out + captured.err
    assert "No connected accounts" not in captured.out + captured.err


def _probe_pool(entity):
    """The pool ``probe_impl`` reads through; its resolver records the identifier it
    is asked for."""
    client = SimpleNamespace(
        iter_messages=lambda _entity, *, limit: AsyncIterMessages([
            SimpleNamespace(text="пост", views=10, fwd_from=None, entities=None),
            SimpleNamespace(text="ещё пост", views=12, fwd_from=None, entities=None),
        ]),
    )
    return SimpleNamespace(
        clients={"+79000000001": object()},
        get_native_client_by_phone=AsyncMock(return_value=(client, "+79000000001")),
        resolve_entity_with_warm=AsyncMock(return_value=entity),
        disconnect_all=AsyncMock(),
    )


def _run_probe(pool, identifier: str):
    """``channel probe <identifier>`` over ``pool``; the transport double it read."""
    from tg_agent.cli import runtime
    from tg_agent.cli.commands import channel

    async def fake_init_pool(_config, _db, **_kwargs):
        return MagicMock(), pool

    session = SimpleNamespace(
        fetch_full_channel=AsyncMock(
            return_value=SimpleNamespace(full_chat=SimpleNamespace(participants_count=5))
        )
    )
    with patch.object(runtime, "init_pool", fake_init_pool), patch.object(
        channel, "adapt_transport_session", return_value=session
    ):
        asyncio.run(channel.probe_impl("config.yaml", identifier=identifier))
    return session


def test_channel_probe_with_a_channel_pk_reads_that_channel(cli_env, capsys):
    """#2359: `channel probe <pk>` — the local pk of a stored channel row — reads
    that channel's peer, the one `messages read <pk> --live` addresses (#2249);
    the number used to go to Telegram as a bare user id."""
    from telethon.tl.types import Channel as TLChannel
    from telethon.tl.types import ChatPhotoEmpty, PeerChannel

    pk = _add_channel(cli_env, channel_id=1900000107, title="PkCh")
    entity = TLChannel(
        id=1900000107, title="PkCh", photo=ChatPhotoEmpty(), date=datetime(2026, 1, 1, tzinfo=timezone.utc)
    )
    pool = _probe_pool(entity)

    session = _run_probe(pool, str(pk))

    assert pool.resolve_entity_with_warm.await_args.args[2] == PeerChannel(1900000107)
    assert session.fetch_full_channel.await_args.args[0] is entity
    assert "PkCh (@—) — 5 subscribers, last 2 posts" in capsys.readouterr().out


def test_channel_probe_with_a_stored_username_resolves_live(cli_env, capsys):
    """#2359: the name branch of the stored-channel lookup. `channel probe @name`
    with a stored row answering that name asks the pool for the string as given
    — a stored username may be stale, and the row's peer stands in for a number
    alone."""
    from telethon.tl.types import Channel as TLChannel
    from telethon.tl.types import ChatPhotoEmpty

    from tg_agent.models import Channel

    entity = TLChannel(
        id=1900000107, title="PkCh", username="pkch", photo=ChatPhotoEmpty(),
        date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    )
    pool = _probe_pool(entity)
    asyncio.run(cli_env.add_channel(Channel(channel_id=1900000107, title="PkCh", username="pkch")))

    _run_probe(pool, "@pkch")

    assert pool.resolve_entity_with_warm.await_args.args[2] == "@pkch"
    assert "PkCh (@pkch) — 5 subscribers, last 2 posts" in capsys.readouterr().out


# ---------------------------------------------------------------------------
# channel probe refusals (#2326) — through the Typer command: a failure is a
# refusal, one line on stderr with exit 1, and under --json one JSON object
# {"identifier", "channel_id" (when the channel is known), "error"} and
# nothing else — never a traceback over an empty stdout.
# ---------------------------------------------------------------------------

_PROBE_PHONE = "+79000000001"
_PROBE_USER_ID = 900000001
_PROBE_CHANNEL_ID = 1900000107


def _probe_channel_entity(title="ProbeCh", username=None):
    from telethon.tl.types import Channel as TLChannel
    from telethon.tl.types import ChatPhotoEmpty

    return TLChannel(
        id=_PROBE_CHANNEL_ID,
        title=title,
        username=username,
        photo=ChatPhotoEmpty(),
        date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    )


def _probe_refusal_pool(entity, *, resolve_error=None):
    """A pool double for the refusal tests: its resolver answers *entity* (or
    raises *resolve_error*), the card read goes through a session double whose
    ``fetch_full_channel`` records the entity it was asked for — a user or a
    bot must never reach it (#2326: the request is where the ``Cannot cast
    InputPeerUser to any kind of InputChannel`` traceback came from)."""
    client = SimpleNamespace(
        iter_messages=lambda _entity, *, limit: AsyncIterMessages([
            SimpleNamespace(text="пост", views=10, fwd_from=None, entities=None),
            SimpleNamespace(text="ещё пост", views=12, fwd_from=None, entities=None),
        ]),
    )
    session = SimpleNamespace(
        fetch_full_channel=AsyncMock(
            return_value=SimpleNamespace(full_chat=SimpleNamespace(participants_count=5))
        )
    )
    resolve = (
        AsyncMock(side_effect=resolve_error) if resolve_error is not None
        else AsyncMock(return_value=entity)
    )
    pool = SimpleNamespace(
        clients={_PROBE_PHONE: object()},
        get_native_client_by_phone=AsyncMock(return_value=(client, _PROBE_PHONE)),
        resolve_entity_with_warm=resolve,
        disconnect_all=AsyncMock(),
    )
    return pool, session


def _invoke_probe(pool, session, *args):
    """The Typer ``channel probe`` command over the doubles; the CliRunner result."""
    from typer.testing import CliRunner

    from tg_agent.cli import runtime
    from tg_agent.cli.commands import channel
    from tg_agent.cli.typer_app import app

    async def fake_init_pool(_config, _db, **_kwargs):
        return MagicMock(), pool

    with patch.object(runtime, "init_pool", fake_init_pool), patch.object(
        channel, "adapt_transport_session", return_value=session
    ):
        return CliRunner().invoke(app, ["channel", "probe", *args])


def test_channel_probe_json_reports_a_stored_pk_as_the_channel_it_names(cli_env):
    """#2326: `channel probe <pk> --json` — the card names the channel the pk
    is: the object carries that channel's id (the pk is a local row number,
    never a Telegram user id), beside the identifier as given. The peer asked
    for is the row's own."""
    from telethon.tl.types import PeerChannel

    pk = _add_channel(cli_env, channel_id=_PROBE_CHANNEL_ID, title="PkCh")
    pool, session = _probe_refusal_pool(_probe_channel_entity(title="PkCh"))

    result = _invoke_probe(pool, session, str(pk), "--limit", "35", "--json")

    assert result.exit_code == 0, result.output
    card = json.loads(result.stdout)
    assert pool.resolve_entity_with_warm.await_args.args[2] == PeerChannel(_PROBE_CHANNEL_ID)
    assert card["identifier"] == str(pk)
    assert card["channel_id"] == _PROBE_CHANNEL_ID
    assert card["title"] == "PkCh"
    assert "error" not in card


def test_channel_probe_json_refuses_a_user_id(cli_env):
    """#2326: the account's own user id — `channel probe <OWN_USER_ID> --json`
    answered a `TypeError: Cannot cast InputPeerSelf …` traceback over an
    empty stdout. It is a refusal: one JSON object, exit 1, no card read."""
    from telethon.tl.types import User

    pool, session = _probe_refusal_pool(User(id=_PROBE_USER_ID, is_self=True))

    result = _invoke_probe(pool, session, str(_PROBE_USER_ID), "--limit", "2", "--json")

    assert result.exit_code == 1
    card = json.loads(result.stdout)
    assert card["identifier"] == str(_PROBE_USER_ID)
    assert "channel_id" not in card
    assert "not a channel" in card["error"]
    assert set(card) == {"identifier", "error"}
    session.fetch_full_channel.assert_not_awaited()
    assert "Traceback" not in result.stderr


def test_channel_probe_json_refuses_a_bot_username(cli_env):
    """#2326: `channel probe @<a bot> --json` answered the InputPeerUser cast
    traceback. A bot is not a channel either — refused the same way."""
    from telethon.tl.types import User

    pool, session = _probe_refusal_pool(User(id=900000002, bot=True, username="probe_bot_2326"))

    result = _invoke_probe(pool, session, "@probe_bot_2326", "--limit", "2", "--json")

    assert result.exit_code == 1
    card = json.loads(result.stdout)
    assert card["identifier"] == "@probe_bot_2326"
    assert "channel_id" not in card
    assert "not a channel" in card["error"]
    assert set(card) == {"identifier", "error"}
    session.fetch_full_channel.assert_not_awaited()


def test_channel_probe_json_refuses_an_unresolvable_username(cli_env):
    """#2326 comment: `channel probe https://t.me/<a name nobody uses> --json`
    printed nothing on stdout and `No user has "<name>" as username` on stderr.
    A definitive miss is a refusal with a JSON error object."""
    from telethon.errors import UsernameNotOccupiedError

    miss = ValueError('Cannot find any entity corresponding to "nobody_uses_this_2326"')
    miss.__cause__ = UsernameNotOccupiedError(request=None)
    pool, session = _probe_refusal_pool(None, resolve_error=miss)

    result = _invoke_probe(pool, session, "https://t.me/nobody_uses_this_2326", "--json")

    assert result.exit_code == 1
    card = json.loads(result.stdout)
    assert card["identifier"] == "https://t.me/nobody_uses_this_2326"
    assert card["error"].startswith("Could not resolve channel")
    assert set(card) == {"identifier", "error"}
    session.fetch_full_channel.assert_not_awaited()
    assert "Traceback" not in result.stderr


def test_channel_probe_json_refuses_a_marked_id_that_is_no_channel(cli_env):
    """#2326 comment: `channel probe -100<an id that is no channel> --json` — a
    peer miss after the warm-up — answered a `ValueError: Could not find the
    input entity` traceback. The marked spelling stays in the error object."""
    miss = ValueError(
        "Could not find the input entity for PeerChannel(channel_id=1900000199) (PeerChannel)."
    )
    pool, session = _probe_refusal_pool(None, resolve_error=miss)

    result = _invoke_probe(pool, session, "-1001900000199", "--json")

    assert result.exit_code == 1
    card = json.loads(result.stdout)
    assert card["identifier"] == "-1001900000199"
    assert "Could not find the input entity" in card["error"]
    assert set(card) == {"identifier", "error"}
    assert "Traceback" not in result.stderr


def test_channel_probe_json_refuses_a_private_channel(cli_env):
    """#2326: a private channel the account cannot read is refused — the
    `ChannelPrivateError` of the card read becomes the error object, not a
    traceback. The channel id was known from the request, so the object
    carries it; a row the number named is named by its channel id too."""
    from telethon.errors import ChannelPrivateError

    _add_channel(cli_env, channel_id=_PROBE_CHANNEL_ID, title="PkCh")
    pool, session = _probe_refusal_pool(_probe_channel_entity())
    session.fetch_full_channel = AsyncMock(side_effect=ChannelPrivateError(request=None))

    result = _invoke_probe(pool, session, "1", "--json")

    assert result.exit_code == 1
    card = json.loads(result.stdout)
    assert card["identifier"] == "1"
    assert card["channel_id"] == _PROBE_CHANNEL_ID
    assert "private" in card["error"]
    assert set(card) == {"identifier", "channel_id", "error"}
    assert "Traceback" not in result.stderr


def test_channel_probe_json_names_the_resolved_channel_when_the_card_read_fails(cli_env):
    """#2326 review: a name that resolved to a channel is a channel the probe
    knows before the card is read. A card read that fails after it names that
    channel in the error object — the way a stored row's refusal names its own;
    the id used to be taken only once the card and the history had succeeded,
    so the object left out the id the resolve had just answered."""
    from telethon.errors import ChannelPrivateError

    pool, session = _probe_refusal_pool(_probe_channel_entity(username="probe_ch_2326"))
    session.fetch_full_channel = AsyncMock(side_effect=ChannelPrivateError(request=None))

    result = _invoke_probe(pool, session, "@probe_ch_2326", "--json")

    assert result.exit_code == 1
    card = json.loads(result.stdout)
    assert card["identifier"] == "@probe_ch_2326"
    assert card["channel_id"] == _PROBE_CHANNEL_ID
    assert "private" in card["error"]
    assert set(card) == {"identifier", "channel_id", "error"}
    assert "Traceback" not in result.stderr


def test_channel_probe_json_refuses_a_card_read_that_raised(cli_env):
    """#2326: a legacy basic group answers the resolve but the card request
    (`channels.getFullChannel`) casts with the issue's own `Cannot cast
    InputPeerChat to any kind of InputChannel`; whatever the card read raises
    is the refusal's reason, never a traceback. The stored channel the number
    named is in the object."""
    from telethon.tl.types import Chat, ChatPhotoEmpty

    _add_channel(cli_env, channel_id=_PROBE_CHANNEL_ID, title="Grp")
    pool, session = _probe_refusal_pool(
        Chat(
            id=_PROBE_CHANNEL_ID,
            title="Grp",
            photo=ChatPhotoEmpty(),
            date=datetime(2026, 1, 1, tzinfo=timezone.utc),
            participants_count=3,
            version=0,
        )
    )
    session.fetch_full_channel = AsyncMock(
        side_effect=TypeError("Cannot cast InputPeerChat to any kind of InputChannel.")
    )

    result = _invoke_probe(pool, session, "1", "--json")

    assert result.exit_code == 1
    card = json.loads(result.stdout)
    assert card["identifier"] == "1"
    assert card["channel_id"] == _PROBE_CHANNEL_ID
    assert card["error"] == "Cannot cast InputPeerChat to any kind of InputChannel."
    assert set(card) == {"identifier", "channel_id", "error"}
    assert "Traceback" not in result.stderr


def test_channel_probe_json_refuses_a_private_channel_the_resolve_answers_forbidden(cli_env):
    """#2326: a private channel the account cannot read may be answered by the
    resolve itself as `ChannelForbidden` — refused there, before any request
    leaves, nothing read from it. The refusal names the channel all the same
    (review): a forbidden peer is a channel and carries its id, so one private
    channel gets `channel_id` whether Telegram refuses at the resolve or at the
    card read. A user or a bot still gets none."""
    from telethon.tl.types import ChannelForbidden

    pool, session = _probe_refusal_pool(
        ChannelForbidden(id=_PROBE_CHANNEL_ID, title="ProbeCh", access_hash=0)
    )

    result = _invoke_probe(pool, session, "@probe_private_2326", "--json")

    assert result.exit_code == 1
    card = json.loads(result.stdout)
    assert card["identifier"] == "@probe_private_2326"
    assert card["channel_id"] == _PROBE_CHANNEL_ID
    assert card["error"] == "@probe_private_2326: private channel the account cannot read"
    assert set(card) == {"identifier", "channel_id", "error"}
    session.fetch_full_channel.assert_not_awaited()


def test_channel_probe_json_refuses_a_flood_wait(cli_env):
    """#2326: a flood refusal is reported through `describe_rpc_failure` — the
    curated line with the RPC and the retry deadline — as a JSON error object
    with exit 1. `Flood wait:` used to go to stdout with exit 0, card or not."""
    from telethon_floodgate import FloodWaitInfo, HandledFloodWaitError

    refused = HandledFloodWaitError(FloodWaitInfo(
        operation="channel_probe_full",
        wait_seconds=17,
        next_available_at_utc=datetime(2026, 1, 1, 0, 1, tzinfo=timezone.utc),
        detail="wait",
        rpc="GetFullChannelRequest",
        delivery_state="not_sent",
    ))
    pool, session = _probe_refusal_pool(_probe_channel_entity())
    session.fetch_full_channel = AsyncMock(side_effect=refused)

    result = _invoke_probe(pool, session, "@probe_ch_2326", "--json")

    assert result.exit_code == 1
    card = json.loads(result.stdout)
    assert card["identifier"] == "@probe_ch_2326"
    assert card["error"].startswith("Telegram FloodWait")
    assert "rpc=GetFullChannelRequest" in card["error"]
    assert "retry in 17s" in card["error"]
    # The name resolved to a channel before the refusal: that channel is named.
    assert card["channel_id"] == _PROBE_CHANNEL_ID
    assert set(card) == {"identifier", "channel_id", "error"}
    assert "Flood wait:" not in result.stdout


def test_channel_probe_json_refuses_a_flood_wait_of_the_account_lease(cli_env):
    """#2326: a flood refusal before any read — the account lease — printed
    `Flood wait: …` to stdout and exited 0. It is the same refusal: a JSON
    object naming the channel the pk meant, exit 1."""
    from datetime import datetime as _dt

    from telethon_floodgate import FloodWaitInfo, HandledFloodWaitError

    pk = _add_channel(cli_env, channel_id=_PROBE_CHANNEL_ID, title="PkCh")
    refused = HandledFloodWaitError(FloodWaitInfo(
        operation="acquire_client",
        wait_seconds=17,
        next_available_at_utc=_dt(2026, 1, 1, 0, 1, tzinfo=timezone.utc),
        detail="wait",
        rpc="GetStateRequest",
        delivery_state="not_sent",
    ))
    pool, session = _probe_refusal_pool(_probe_channel_entity())
    pool.get_native_client_by_phone = AsyncMock(side_effect=refused)

    result = _invoke_probe(pool, session, str(pk), "--limit", "2", "--json")

    assert result.exit_code == 1
    card = json.loads(result.stdout)
    assert card["identifier"] == str(pk)
    assert card["channel_id"] == _PROBE_CHANNEL_ID
    assert card["error"].startswith("Telegram FloodWait")
    assert set(card) == {"identifier", "channel_id", "error"}
    assert "Flood wait:" not in result.stdout
    pool.resolve_entity_with_warm.assert_not_awaited()


def test_channel_probe_plain_refusal_is_one_line_on_stderr(cli_env):
    """#2326: without --json the refusal is the way `channel add` refuses —
    one line on stderr, exit 1, nothing on stdout; the entity is not read."""
    from telethon.tl.types import User

    pool, session = _probe_refusal_pool(User(id=_PROBE_USER_ID, is_self=True))

    result = _invoke_probe(pool, session, str(_PROBE_USER_ID), "--limit", "2")

    assert result.exit_code == 1
    assert result.stdout == ""
    assert len(result.stderr.strip().splitlines()) == 1
    assert "not a channel" in result.stderr
    assert "Traceback" not in result.stderr


def test_channel_probe_limit_must_be_positive(cli_env):
    """#2326: `--limit` is a positive integer — `--limit 0` is a usage error
    (exit 2, `positive_count` in probe_impl, #2369), refused before any account
    is asked for; the rendered message is read through plain_terminal_text
    (Rich draws the flag on CI)."""
    from telethon.tl.types import User

    pool, session = _probe_refusal_pool(User(id=_PROBE_USER_ID, is_self=True))

    result = _invoke_probe(pool, session, str(_PROBE_CHANNEL_ID), "--limit", "0", "--json")

    assert result.exit_code == 2
    assert result.stdout == ""
    assert "Invalid value" in plain_terminal_text(result.output)
    pool.get_native_client_by_phone.assert_not_awaited()


# ---------------------------------------------------------------------------
# _handle_tag (pure logic + db mock)
# ---------------------------------------------------------------------------


class TestHandleTag:
    @pytest.mark.anyio
    async def test_no_tag_action_prints_usage(self, capsys):
        args = argparse.Namespace(tag_action=None)
        db = MagicMock()
        await _handle_tag(args, db)
        assert "Usage: channel tag" in capsys.readouterr().out

    @pytest.mark.anyio
    async def test_list_tags_empty(self, capsys):
        args = argparse.Namespace(tag_action="list")
        db = MagicMock()
        db.repos.channels.list_all_tags = AsyncMock(return_value=[])
        await _handle_tag(args, db)
        assert "No tags found." in capsys.readouterr().out

    @pytest.mark.anyio
    async def test_list_tags(self, capsys):
        args = argparse.Namespace(tag_action="list")
        db = MagicMock()
        db.repos.channels.list_all_tags = AsyncMock(return_value=["news", "tech"])
        await _handle_tag(args, db)
        out = capsys.readouterr().out
        assert "news" in out
        assert "tech" in out

    @pytest.mark.anyio
    async def test_add_tag(self, capsys):
        args = argparse.Namespace(tag_action="add", name="sports")
        db = MagicMock()
        db.repos.channels.create_tag = AsyncMock(return_value=True)
        await _handle_tag(args, db)
        assert "Tag 'sports' created." in capsys.readouterr().out
        db.repos.channels.create_tag.assert_awaited_once_with("sports")

    @pytest.mark.anyio
    async def test_add_existing_tag_reports_it(self, capsys):
        """#1942: a duplicate is an idempotent no-op, reported as what it is."""
        args = argparse.Namespace(tag_action="add", name="sports")
        db = MagicMock()
        db.repos.channels.create_tag = AsyncMock(return_value=False)
        await _handle_tag(args, db)
        out = capsys.readouterr().out
        assert "Tag 'sports' already exists." in out
        assert "created" not in out

    @pytest.mark.anyio
    async def test_add_empty_tag_name_exits_1(self, db, capsys):
        """#1942: an empty name creates nothing — a refusal, not a "created" line."""
        with pytest.raises(typer.Exit) as excinfo:
            await tag_add_impl(db, name="   ")
        assert excinfo.value.exit_code == 1
        assert "empty" in capsys.readouterr().err

    @pytest.mark.anyio
    async def test_add_tag_twice_on_a_real_store(self, db, capsys):
        """#1942: the repository reports whether the INSERT touched a row."""
        await tag_add_impl(db, name="audit-tag")
        await tag_add_impl(db, name="audit-tag")
        out = capsys.readouterr().out.splitlines()
        assert out == ["Tag 'audit-tag' created.", "Tag 'audit-tag' already exists."]

    @pytest.mark.anyio
    async def test_delete_tag(self, capsys):
        args = argparse.Namespace(tag_action="delete", name="old")
        db = MagicMock()
        db.repos.channels.delete_tag = AsyncMock()
        await _handle_tag(args, db)
        assert "Tag 'old' deleted." in capsys.readouterr().out
        db.repos.channels.delete_tag.assert_awaited_once_with("old")

    @pytest.mark.anyio
    async def test_set_channel_tags(self, capsys):
        args = argparse.Namespace(tag_action="set", pk=5, tags="a, b, c")
        db = MagicMock()
        db.get_channel_by_pk = AsyncMock(return_value=object())
        db.repos.channels.set_channel_tags = AsyncMock()
        await _handle_tag(args, db)
        out = capsys.readouterr().out
        assert "pk=5" in out
        db.get_channel_by_pk.assert_awaited_once_with(5)
        db.repos.channels.set_channel_tags.assert_awaited_once_with(5, ["a", "b", "c"])

    @pytest.mark.anyio
    async def test_get_channel_tags_empty(self, capsys):
        args = argparse.Namespace(tag_action="get", pk=10)
        db = MagicMock()
        db.get_channel_by_pk = AsyncMock(return_value=object())
        db.repos.channels.get_channel_tags = AsyncMock(return_value=[])
        await _handle_tag(args, db)
        assert "No tags for channel pk=10" in capsys.readouterr().out

    @pytest.mark.anyio
    async def test_get_channel_tags(self, capsys):
        args = argparse.Namespace(tag_action="get", pk=10)
        db = MagicMock()
        db.get_channel_by_pk = AsyncMock(return_value=object())
        db.repos.channels.get_channel_tags = AsyncMock(return_value=["x", "y"])
        await _handle_tag(args, db)
        out = capsys.readouterr().out
        assert "x, y" in out
        assert "pk=10" in out


# ---------------------------------------------------------------------------
# channel tag on a missing channel pk (#1600) — real :memory: db, no mocks
# ---------------------------------------------------------------------------


class TestHandleTagMissingChannel:
    @pytest.mark.anyio
    async def test_set_missing_pk_exits_1_no_traceback(self, db, capsys):
        # A missing target is a failure: exit 1, the reason on stderr (#1933).
        with pytest.raises(typer.Exit) as excinfo:
            await tag_set_impl(db, pk=999, tags="ghost")
        assert excinfo.value.exit_code == 1
        err = capsys.readouterr().err
        assert "not found" in err
        assert "pk=999" in err

    @pytest.mark.anyio
    async def test_get_missing_pk_is_not_found_not_no_tags(self, db, capsys):
        with pytest.raises(typer.Exit) as excinfo:
            await tag_get_impl(db, pk=999)
        assert excinfo.value.exit_code == 1
        assert "not found" in capsys.readouterr().err

    @pytest.mark.anyio
    async def test_get_existing_pk_without_tags_is_not_not_found(self, db, capsys):
        from tg_agent.models import Channel

        pk = await db.add_channel(Channel(channel_id=100, title="Real"))
        await tag_get_impl(db, pk=pk)
        out = capsys.readouterr().out
        assert "not found" not in out


# ---------------------------------------------------------------------------
# channel list — each test calls run() exactly once
# ---------------------------------------------------------------------------


class TestChannelList:
    def test_empty(self, cli_env, capsys):

        run(_ns(channel_action="list"))
        assert "No channels found." in capsys.readouterr().out

    def test_with_channels(self, cli_env, capsys):

        _add_channel(cli_env, channel_id=100, title="TestCh")
        run(_ns(channel_action="list"))
        out = capsys.readouterr().out
        assert "100" in out
        assert "TestCh" in out


# ---------------------------------------------------------------------------
# channel delete — each test calls run() exactly once
# ---------------------------------------------------------------------------


class TestChannelDelete:
    def test_delete_not_found(self, cli_env, capsys):
        # A missing target is a failure: exit 1, the reason on stderr (#1933).
        with pytest.raises(typer.Exit) as excinfo:
            run(_ns(channel_action="delete", identifier="99999"))
        assert excinfo.value.exit_code == 1
        assert "not found" in capsys.readouterr().err

    def test_delete_by_pk(self, cli_env, capsys):

        pk = _add_channel(cli_env, channel_id=200, title="DelMe")
        run(_ns(channel_action="delete", identifier=str(pk)))
        out = capsys.readouterr().out
        assert "Deleted channel" in out
        assert "DelMe" in out

    def test_delete_by_channel_id(self, cli_env, capsys):

        _add_channel(cli_env, channel_id=300, title="DelByID")
        run(_ns(channel_action="delete", identifier="300"))
        out = capsys.readouterr().out
        assert "Deleted channel" in out

    def test_delete_by_marked_channel_id(self, cli_env, capsys):
        """#2358: the marked ``-100<bare>`` spelling names the row stored bare."""
        _add_channel(cli_env, channel_id=1001900183, title="DelMarked")
        run(_ns(channel_action="delete", identifier="-1001001900183"))
        out = capsys.readouterr().out
        assert "Deleted channel" in out
        assert "DelMarked" in out


# ---------------------------------------------------------------------------
# channel toggle — each test calls run() exactly once
# ---------------------------------------------------------------------------


class TestChannelToggle:
    def test_toggle_not_found(self, cli_env, capsys):
        with pytest.raises(typer.Exit) as excinfo:
            run(_ns(channel_action="toggle", identifier="99999"))
        assert excinfo.value.exit_code == 1
        assert "not found" in capsys.readouterr().err

    def test_toggle_deactivates(self, cli_env, capsys):

        pk = _add_channel(cli_env, channel_id=500, title="ToggleMe")
        run(_ns(channel_action="toggle", identifier=str(pk)))
        out = capsys.readouterr().out
        assert "active=False" in out

    def test_toggle_by_marked_channel_id(self, cli_env, capsys):
        """#2358: the marked ``-100<bare>`` spelling names the row stored bare."""
        _add_channel(cli_env, channel_id=1001900184, title="ToggleMarked")
        run(_ns(channel_action="toggle", identifier="-1001001900184"))
        out = capsys.readouterr().out
        assert "active=False" in out


# ---------------------------------------------------------------------------
# channel tag (via run) — each test calls run() exactly once
# ---------------------------------------------------------------------------


class TestChannelTagViaRun:
    def test_tag_list_empty(self, cli_env, capsys):

        run(_ns(channel_action="tag", tag_action="list"))
        assert "No tags found." in capsys.readouterr().out

    def test_tag_add(self, cli_env, capsys):

        run(_ns(channel_action="tag", tag_action="add", name="testtag"))
        assert "Tag 'testtag' created." in capsys.readouterr().out

    def test_tag_delete_missing_exits_1(self, cli_env, capsys):

        # Can't chain run() calls since each closes the DB.
        # A tag that does not exist is a miss, not a delete (#1933).
        with pytest.raises(typer.Exit) as excinfo:
            run(_ns(channel_action="tag", tag_action="delete", name="nonexistent"))
        assert excinfo.value.exit_code == 1
        assert "not found" in capsys.readouterr().err


# ---------------------------------------------------------------------------
# channel import — identifier parsing (no Telegram pool needed)
# ---------------------------------------------------------------------------


class TestChannelImportNoIdentifiers:
    def test_import_empty_source(self, cli_env, capsys):
        """Import with no identifiers is a refused request (#1965)."""

        with pytest.raises(typer.Exit):
            run(_ns(channel_action="import", source=""))
        assert "No identifiers found" in capsys.readouterr().err


# ---------------------------------------------------------------------------
# channel stats — no accounts
# ---------------------------------------------------------------------------


class TestChannelStatsNoAccounts:
    def test_stats_all_no_accounts(self, cli_env, capsys):

        run(_ns(channel_action="stats", all=True))
        # The command will try to init_pool, which fails gracefully
        # Just ensure no crash
        _ = capsys.readouterr().out


# ---------------------------------------------------------------------------
# channel list-for-import — mirrors web GET /channels/dialogs (mocked service)
# ---------------------------------------------------------------------------


class TestChannelListForImport:
    _DIALOGS = [
        {
            "channel_id": 111,
            "title": "Added Ch",
            "username": "added",
            "channel_type": "channel",
            "already_added": True,
        },
        {
            "channel_id": 222,
            "title": "New Ch",
            "username": None,
            "channel_type": "supergroup",
            "already_added": False,
        },
    ]

    def _run(self, args, dialogs=None):
        db = make_cli_db()
        pool = MagicMock()
        pool.disconnect_all = AsyncMock()
        config = make_cli_config()
        svc = MagicMock()
        svc.get_dialogs_with_added_flags = AsyncMock(
            return_value=self._DIALOGS if dialogs is None else dialogs
        )
        with patch(
            "tg_agent.cli.commands.channel.runtime.init_db",
            AsyncMock(return_value=(config, db)),
        ), patch(
            "tg_agent.cli.commands.channel.runtime.init_pool",
            AsyncMock(return_value=(MagicMock(), pool)),
        ), patch(
            "tg_agent.cli.commands.channel.ChannelService", return_value=svc
        ), patch("asyncio.run", fake_asyncio_run):
            run(args)
        return svc

    def test_table_output(self, capsys):
        svc = self._run(_ns(channel_action="list-for-import", json=False))
        svc.get_dialogs_with_added_flags.assert_awaited_once_with()
        out = capsys.readouterr().out
        assert "Added Ch" in out
        assert "New Ch" in out
        assert "111" in out
        assert "222" in out
        # already_added column rendered as Yes/No
        assert "Yes" in out
        assert "No" in out

    def test_json_output(self, capsys):
        self._run(_ns(channel_action="list-for-import", json=True))
        payload = json.loads(capsys.readouterr().out.strip())
        assert {d["channel_id"] for d in payload} == {111, 222}

    def test_unbuilt_cache_is_a_refusal_naming_the_fix(self, capsys):
        """#1977: the list is the dialog cache (#1923) — empty means it was never
        built, not that the accounts have no dialogs."""
        with pytest.raises(typer.Exit) as excinfo:
            self._run(_ns(channel_action="list-for-import", json=False), dialogs=[])
        assert excinfo.value.exit_code == 1
        captured = capsys.readouterr()
        assert "dialog cache was never built" in captured.err
        # A bare `dialogs refresh` builds the primary account only: this list reads
        # every account, so the fix it names is per account.
        assert (
            "Build it with `dialogs refresh --phone PHONE` for each account (phones: `account list`)."
            in captured.err
        )
        assert captured.out == ""

    def test_unbuilt_cache_in_json_keeps_an_empty_list_and_still_exits_1(self, capsys):
        """#1977: a parser gets its array; the exit code and stderr still say why."""
        with pytest.raises(typer.Exit) as excinfo:
            self._run(_ns(channel_action="list-for-import", json=True), dialogs=[])
        assert excinfo.value.exit_code == 1
        captured = capsys.readouterr()
        assert json.loads(captured.out) == []
        assert "dialog cache was never built" in captured.err


# ---------------------------------------------------------------------------
# channel candidates — real :memory: db via cli_env (read-only listing)
# ---------------------------------------------------------------------------


def _seed_messages(db, *, channel_id: int, n: int, query: str | None, start_id: int = 1) -> None:
    from tg_agent.models import Message

    msgs = [
        Message(
            channel_id=channel_id,
            message_id=start_id + i,
            text=f"post {start_id + i}",
            date=datetime(2026, 10, 1, 12, tzinfo=timezone.utc),
        )
        for i in range(n)
    ]
    inserted = asyncio.run(db.repos.messages.insert_messages_batch(msgs, premium_search_query=query))
    assert inserted == n


class TestChannelCandidates:
    def test_lists_search_discovered(self, cli_env, capsys):
        _add_channel(cli_env, channel_id=500, title="Gemini Fan", approval_state="pending")
        _seed_messages(cli_env, channel_id=500, n=3, query="Gemini 3")
        _seed_messages(cli_env, channel_id=500, n=1, start_id=10, query="Gemini 3 Pro")
        run(_ns(channel_action="candidates"))
        out = capsys.readouterr().out
        assert "500" in out
        assert "Gemini Fan" in out
        assert "4" in out  # n_msgs
        assert "Gemini 3" in out  # query list

    def test_excludes_active_untagged_and_filtered(self, cli_env, capsys):
        _add_channel(cli_env, channel_id=600, title="AlreadyActive")
        _seed_messages(cli_env, channel_id=600, n=2, query="Gemini 3")
        _add_channel(cli_env, channel_id=601, title="NoTagMsgs", approval_state="pending")
        _seed_messages(cli_env, channel_id=601, n=2, query=None)
        _add_channel(cli_env, channel_id=602, title="FilteredOut", approval_state="pending")
        # add_channel's INSERT does not set is_filtered (filters land via filter apply)
        asyncio.run(cli_env.execute_write("UPDATE channels SET is_filtered = 1 WHERE channel_id = ?", (602,)))
        _seed_messages(cli_env, channel_id=602, n=2, query="Gemini 3")
        run(_ns(channel_action="candidates"))
        out = capsys.readouterr().out
        assert "600" not in out
        assert "602" not in out

    def test_empty(self, cli_env, capsys):
        run(_ns(channel_action="candidates"))
        assert "No search-discovered candidate channels." in capsys.readouterr().out

    def test_json_output(self, cli_env, capsys):
        _add_channel(cli_env, channel_id=700, title="JsonCh", approval_state="pending")
        _seed_messages(cli_env, channel_id=700, n=2, query="Claude 5")
        run(_ns(channel_action="candidates", json=True))
        payload = json.loads(capsys.readouterr().out.strip())
        assert len(payload) == 1
        row = payload[0]
        assert row["channel_id"] == 700
        assert row["messages"] == 2
        assert row["queries"] == ["Claude 5"]

    def test_json_query_with_comma_stays_one_entry(self, cli_env, capsys):
        _add_channel(cli_env, channel_id=710, title="CommaCh", approval_state="pending")
        _seed_messages(cli_env, channel_id=710, n=1, query="Claude, Gemini")
        _seed_messages(cli_env, channel_id=710, n=1, start_id=10, query="GPT")
        run(_ns(channel_action="candidates", json=True))
        payload = json.loads(capsys.readouterr().out.strip())
        assert sorted(payload[0]["queries"]) == ["Claude, Gemini", "GPT"]

    def test_limit(self, cli_env, capsys):
        for cid in (801, 802, 803):
            _add_channel(cli_env, channel_id=cid, title=f"Ch{cid}", approval_state="pending")
            _seed_messages(cli_env, channel_id=cid, n=1, query="GPT-6")
        run(_ns(channel_action="candidates", limit=2))
        out = capsys.readouterr().out
        assert "803" in out
        assert "802" in out
        assert "801" not in out

    def test_query_filters_by_title_before_limit(self, cli_env, capsys):
        # (#1753) The filter applies BEFORE the limit: a matching one-post
        # candidate must not be displaced by non-matching high-volume channels.
        _add_channel(cli_env, channel_id=810, title="Gemini News", approval_state="pending")
        _seed_messages(cli_env, channel_id=810, n=1, query="gemini")
        for cid in (811, 812):
            _add_channel(cli_env, channel_id=cid, title=f"OldVolume{cid}", approval_state="pending")
            _seed_messages(cli_env, channel_id=cid, n=50, query="gemini")
        run(_ns(channel_action="candidates", limit=2, query="gemini"))
        out = capsys.readouterr().out
        assert "810" in out

    def test_query_filters_by_username_case_insensitive(self, cli_env, capsys):
        _add_channel(cli_env, channel_id=820, title="Заголовок", approval_state="pending")
        asyncio.run(
            cli_env.execute_write(
                "UPDATE channels SET username = ? WHERE channel_id = ?", ("AI_News_Daily", 820)
            )
        )
        _seed_messages(cli_env, channel_id=820, n=1, query="ai")
        _add_channel(cli_env, channel_id=821, title="Другой", approval_state="pending")
        _seed_messages(cli_env, channel_id=821, n=1, query="ai")
        run(_ns(channel_action="candidates", query="news_daily"))
        out = capsys.readouterr().out
        assert "820" in out
        assert "821" not in out

    def test_query_no_match_prints_empty(self, cli_env, capsys):
        _add_channel(cli_env, channel_id=830, title="Gemini Fan", approval_state="pending")
        _seed_messages(cli_env, channel_id=830, n=1, query="gemini")
        run(_ns(channel_action="candidates", query="nonexistent"))
        assert "No search-discovered candidate channels." in capsys.readouterr().out

    def test_query_json_output_filtered(self, cli_env, capsys):
        _add_channel(cli_env, channel_id=840, title="JsonMatch", approval_state="pending")
        _seed_messages(cli_env, channel_id=840, n=1, query="gpt")
        _add_channel(cli_env, channel_id=841, title="JsonOther", approval_state="pending")
        _seed_messages(cli_env, channel_id=841, n=1, query="gpt")
        run(_ns(channel_action="candidates", json=True, query="match"))
        payload = json.loads(capsys.readouterr().out.strip())
        assert [row["channel_id"] for row in payload] == [840]


# ---------------------------------------------------------------------------
# channel pending-list / reject — approval queue surfaces (#1314)
# ---------------------------------------------------------------------------


class TestChannelPendingList:
    def test_empty(self, cli_env, capsys):
        run(_ns(channel_action="pending-list"))
        assert "No channels are awaiting approval." in capsys.readouterr().out

    def test_lists_pending(self, cli_env, capsys):
        _add_channel(cli_env, channel_id=610, title="QueueMe", approval_state="pending")
        run(_ns(channel_action="pending-list"))
        out = capsys.readouterr().out
        assert "Channels awaiting approval: 1" in out
        assert "QueueMe" in out


class TestChannelReject:
    def test_not_in_queue(self, cli_env, capsys):
        with pytest.raises(typer.Exit):
            run(_ns(channel_action="reject", identifier="99999"))
        assert "not in the approval queue" in capsys.readouterr().err

    def test_reject_deletes_row_and_journals(self, cli_env, tmp_path, capsys):
        _add_channel(cli_env, channel_id=620, title="RejectMe", approval_state="pending")
        run(_ns(channel_action="reject", identifier="620"))
        assert "REJECTED" in capsys.readouterr().out

        # DB after: the pending row is gone, the human decision stays journaled.
        async def check():
            fresh = Database(str(tmp_path / "cli_test.db"))
            await fresh.initialize()
            try:
                assert await fresh.repos.channels.list_pending_approval() == []
                decisions = await fresh.repos.decisions.history(
                    entity="channel", entity_key=620
                )
                assert len(decisions) == 1
                decision = decisions[0]
                assert decision.origin == "human"
                assert decision.actor == "cli"
                assert decision.field == "approval_state"
                assert decision.new_value == "rejected"
            finally:
                await fresh.close()

        asyncio.run(check())


# ---------------------------------------------------------------------------
# #2360 — `channel probe --json` answers the id of what it probed
# ---------------------------------------------------------------------------

PROBE_CHANNEL_ID = 1900000107


async def _one_post():
    yield SimpleNamespace(text="post", views=5, fwd_from=None, entities=None)


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("identifier", "channel_id"),
    [
        ("@probechannel", PROBE_CHANNEL_ID),
        ("-1001900000107", PROBE_CHANNEL_ID),
        (str(PROBE_CHANNEL_ID), PROBE_CHANNEL_ID),
    ],
    ids=["username", "marked-id", "bare-id"],
)
async def test_channel_probe_json_answers_the_resolved_channel_id(identifier, channel_id, capsys):
    """#2360: `--json` carries `channel_id` — the resolved entity's id, the stored
    channel id form `channel list` prints — beside `identifier` as typed, so a
    probe by username names an id the next command can use."""
    from telethon.tl.types import Channel, ChatPhotoEmpty

    from tg_agent.cli import runtime
    from tg_agent.cli.commands.channel import probe_impl
    from tg_agent.config import AppConfig

    entity = Channel(
        id=PROBE_CHANNEL_ID, title="Probed", username="probechannel", photo=ChatPhotoEmpty(),
        date=datetime(2025, 1, 1, tzinfo=timezone.utc),
    )
    client = MagicMock()
    client.iter_messages = MagicMock(return_value=_one_post())
    pool = MagicMock()
    pool.clients = {"+79000000001": object()}
    pool.get_native_client_by_phone = AsyncMock(return_value=(client, "+79000000001"))
    pool.resolve_entity_with_warm = AsyncMock(return_value=entity)
    pool.disconnect_all = AsyncMock()
    db = MagicMock()
    db.get_account_summaries = AsyncMock(return_value=[])
    # #2359: the probe asks the store whether the identifier names a channel
    # row; this store holds none.
    db.get_channels = AsyncMock(return_value=[])
    db.get_setting = AsyncMock(return_value=None)
    db.close = AsyncMock()
    full = SimpleNamespace(full_chat=SimpleNamespace(participants_count=321))

    with patch.object(runtime, "init_db", AsyncMock(return_value=(AppConfig(), db))), \
         patch.object(runtime, "init_pool", AsyncMock(return_value=(None, pool))), \
         patch(
             "tg_agent.cli.commands.channel.adapt_transport_session",
             return_value=SimpleNamespace(fetch_full_channel=AsyncMock(return_value=full)),
         ):
        await probe_impl("unused.yaml", identifier=identifier, limit=5, as_json=True)

    document = json.loads(capsys.readouterr().out)
    assert list(document)[:3] == ["identifier", "channel_id", "title"]
    assert document["identifier"] == identifier
    assert document["channel_id"] == channel_id
    assert document["participants_count"] == 321


# ---------------------------------------------------------------------------
# channel view-sources (#2453) — the on-demand JSON export. The stored row's
# own channel id is what both the store candidates and the live stats address
# (#2359/#2358); the report is the JSON envelope on stdout, a refusal is one
# stderr line with exit 1 and nothing on stdout.
# ---------------------------------------------------------------------------


def _view_source_pool(phone: str = "+79000000001") -> SimpleNamespace:
    return SimpleNamespace(clients={phone: object()}, disconnect_all=AsyncMock())


class _StubViewSourceService:
    """The fetch-service double: records what the CLI handed it, answers a fixed report."""

    instances: ClassVar[list] = []

    def __init__(self, actions) -> None:
        self.actions = actions
        self.kwargs: dict | None = None
        _StubViewSourceService.instances.append(self)

    async def collect_report(self, **kwargs) -> dict:
        self.kwargs = kwargs
        return {"conclusion": "ranked_candidates", "posts": []}


async def _seed_view_source_channel(db, *, channel_id: int, title: str) -> int:
    """The channel row and the window posts, awaited — the tests already run in a loop."""
    from tg_agent.models import Channel

    pk = await db.add_channel(Channel(channel_id=channel_id, title=title))
    await db.insert_messages_batch(
        [
            Message(
                channel_id=channel_id,
                message_id=101,
                date=datetime(2025, 12, 31, 12, tzinfo=timezone.utc),
                text="older than the lookback",
            ),
            Message(
                channel_id=channel_id,
                message_id=102,
                date=datetime(2026, 1, 2, 5, tzinfo=timezone.utc),
                text="in the lookback",
            ),
            Message(
                channel_id=channel_id,
                message_id=103,
                date=datetime(2026, 1, 2, 12, tzinfo=timezone.utc),
                text="in the window",
            ),
        ]
    )
    return pk


async def _run_view_sources(cli_env_db, identifier: str, **overrides) -> SimpleNamespace:
    from tg_agent.cli import runtime
    from tg_agent.cli.commands import channel
    from tg_agent.config import AppConfig

    pool = overrides.pop("pool", None) or _view_source_pool()
    phone = overrides.pop("phone", None)
    date_from = overrides.pop("date_from", "2026-01-02")
    date_to = overrides.pop("date_to", "2026-01-03")
    timezone_name = overrides.pop("timezone_name", "UTC")
    _StubViewSourceService.instances = []
    db = MagicMock()
    db.get_channels = AsyncMock(return_value=await cli_env_db.get_channels())
    db.close = AsyncMock()

    async def fake_init_db(_config_path):
        return AppConfig(), cli_env_db

    with patch.object(runtime, "init_db", fake_init_db), patch.object(
        runtime, "init_pool", AsyncMock(return_value=(None, pool))
    ), patch.object(channel, "ViewSourceStatsService", _StubViewSourceService):
        await channel.view_sources_impl(
            "unused.yaml",
            identifier=identifier,
            date_from=date_from,
            date_to=date_to,
            timezone_name=timezone_name,
            lookback_hours=24,
            limit=50,
            phone=phone,
            **overrides,
        )
    return pool


@pytest.mark.anyio
async def test_view_sources_with_a_pk_reads_that_row(cli_env, capsys):
    """#2359/#2358: `channel view-sources <pk>` — the row's own channel id is what
    the store candidates read and the live stats request names; the candidates are
    the store's posts of [window - lookback, window), newest first, and the report
    is the JSON envelope."""
    channel_id = 1900000107
    pk = await _seed_view_source_channel(cli_env, channel_id=channel_id, title="VsCh")

    pool = await _run_view_sources(cli_env, str(pk))

    service = _StubViewSourceService.instances[-1]
    assert service.kwargs["chat_id"] == channel_id
    assert [post.message_id for post in service.kwargs["posts"]] == [103, 102]
    assert (service.kwargs["window_start"], service.kwargs["window_end"]) == (
        datetime(2026, 1, 2, tzinfo=timezone.utc),
        datetime(2026, 1, 3, tzinfo=timezone.utc),
    )
    pool.disconnect_all.assert_awaited_once()
    document = json.loads(capsys.readouterr().out)
    assert document["conclusion"] == "ranked_candidates"


@pytest.mark.anyio
async def test_view_sources_window_and_zone_read_as_one(cli_env, capsys):
    """The window is spelled in --timezone: date edges read as that zone's midnight,
    naive datetimes as the zone's own time — the report's window is the same instants."""
    channel_id = 1900000108
    await _seed_view_source_channel(cli_env, channel_id=channel_id, title="VsTz")

    await _run_view_sources(
        cli_env,
        str(channel_id),
        date_from="2026-01-02T10:00",
        date_to="2026-01-02T16:00",
        timezone_name="Asia/Tokyo",
    )

    service = _StubViewSourceService.instances[-1]
    # 10:00 and 16:00 in +09:00 are 01:00Z and 07:00Z — one window, whatever it is spelled in.
    assert (service.kwargs["window_start"], service.kwargs["window_end"]) == (
        datetime(2026, 1, 2, 1, tzinfo=timezone.utc),
        datetime(2026, 1, 2, 7, tzinfo=timezone.utc),
    )
    assert service.kwargs["timezone"] == "Asia/Tokyo"


@pytest.mark.anyio
async def test_view_sources_pins_the_requested_account(cli_env):
    """#2237: a --phone read initializes only that account, and the stats are asked
    under it — a wrong account's CHAT_ADMIN_REQUIRED would not be the command's answer."""
    channel_id = 1900000109
    await _seed_view_source_channel(cli_env, channel_id=channel_id, title="VsPhone")

    pool = SimpleNamespace(clients={"+79000000007": object()}, disconnect_all=AsyncMock())

    async def pinned_init_pool(_config, _db, *, phones=None):
        assert phones == ["+79000000007"]
        return None, pool

    from tg_agent.cli import runtime
    from tg_agent.cli.commands import channel
    from tg_agent.config import AppConfig

    _StubViewSourceService.instances = []
    with patch.object(runtime, "init_db", AsyncMock(return_value=(AppConfig(), cli_env))), \
         patch.object(runtime, "init_pool", pinned_init_pool), \
         patch.object(channel, "ViewSourceStatsService", _StubViewSourceService):
        await channel.view_sources_impl(
            "unused.yaml",
            identifier=str(channel_id),
            date_from="2026-01-02",
            date_to="2026-01-03",
            timezone_name="UTC",
            lookback_hours=24,
            limit=50,
            phone="+79000000007",
        )

    service = _StubViewSourceService.instances[-1]
    assert service.kwargs["phone"] == "+79000000007"


@pytest.mark.anyio
async def test_view_sources_refuses_before_anything_opens(cli_env, capsys):
    """A bad zone or an empty window is a refusal before the store is opened —
    one line on stderr, exit 1, nothing on stdout (#2351)."""
    from tg_agent.cli import runtime
    from tg_agent.cli.commands import channel

    opened = []

    async def refusing_init_db(_config_path):
        opened.append("db")
        raise AssertionError("the store must not open for a refused request")

    with patch.object(runtime, "init_db", refusing_init_db):
        with pytest.raises(typer.Exit):
            await channel.view_sources_impl(
                "unused.yaml",
                identifier="@nosuch",
                date_from="2026-01-02",
                date_to="2026-01-03",
                timezone_name="Mars/Olympus_Mons",
                lookback_hours=24,
                limit=50,
                phone=None,
            )
        with pytest.raises(typer.Exit):
            await channel.view_sources_impl(
                "unused.yaml",
                identifier="@nosuch",
                date_from="2026-01-03",
                date_to="2026-01-02",
                timezone_name="UTC",
                lookback_hours=24,
                limit=50,
                phone=None,
            )
        with pytest.raises(typer.BadParameter):
            await channel.view_sources_impl(
                "unused.yaml",
                identifier="@nosuch",
                date_from="not-a-date",
                date_to="2026-01-03",
                timezone_name="UTC",
                lookback_hours=24,
                limit=50,
                phone=None,
            )
    assert opened == []
    captured = capsys.readouterr()
    assert captured.out == ""
    assert "Mars/Olympus_Mons" in captured.err


@pytest.mark.anyio
async def test_view_sources_of_an_untracked_channel_asks_sources_alone(cli_env):
    """A channel the store does not track has no candidates — the export asks the
    channel sources and answers an empty posts list, not a refusal."""
    _StubViewSourceService.instances = []
    pool = _view_source_pool()
    from tg_agent.cli import runtime
    from tg_agent.cli.commands import channel
    from tg_agent.config import AppConfig

    db = MagicMock()
    db.get_channels = AsyncMock(return_value=[])
    db.close = AsyncMock()

    with patch.object(runtime, "init_db", AsyncMock(return_value=(AppConfig(), cli_env))), \
         patch.object(runtime, "init_pool", AsyncMock(return_value=(None, pool))), \
         patch.object(channel, "ViewSourceStatsService", _StubViewSourceService):
        await channel.view_sources_impl(
            "unused.yaml",
            identifier="@untracked2453",
            date_from="2026-01-02",
            date_to="2026-01-03",
            timezone_name="UTC",
            lookback_hours=24,
            limit=50,
            phone=None,
        )

    service = _StubViewSourceService.instances[-1]
    assert service.kwargs["chat_id"] == "@untracked2453"
    assert service.kwargs["posts"] == []
