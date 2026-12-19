"""Tests for src/cli/commands/channel.py — CLI channel subcommands."""

from __future__ import annotations

import argparse
import asyncio
import json
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
import typer

from tests.helpers import AsyncIterMessages, fake_asyncio_run, make_cli_config, make_cli_db
from tests.helpers import cli_add_channel as _add_channel
from tests.helpers import cli_ns as _ns
from tg_agent.cli.commands.channel import _handle_tag, run, tag_add_impl, tag_get_impl, tag_set_impl
from tg_agent.database import Database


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
