"""Tests for src/cli/commands/search.py — CLI search subcommands."""
from __future__ import annotations

import json
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
import typer

from tests.helpers import cli_ns, fake_asyncio_run, make_cli_config, make_cli_db
from tg_agent.cli.commands.search import run


def _args(**overrides):
    defaults = {"config": "config.yaml", "mode": "local", "query": "test", "limit": 20,
                "channel_id": None, "min_length": 0, "max_length": None, "fts": False,
                "index_now": False, "reset_index": False}
    defaults.update(overrides)
    return cli_ns(**defaults)


def _make_pool():
    pool = MagicMock()
    pool.clients = {"+1234567890": MagicMock()}
    pool.disconnect_all = AsyncMock()
    return pool


# ---------------------------------------------------------------------------
# index_now
# ---------------------------------------------------------------------------


def _make_embedding_service(**methods) -> MagicMock:
    """A configured embedding service: the provider check the command makes first passes (#2322)."""
    service = MagicMock()
    service.require_provider = AsyncMock()
    for name, value in methods.items():
        setattr(service, name, value)
    return service


def test_index_now(capsys):
    db = make_cli_db()
    config = make_cli_config()
    mock_es = _make_embedding_service(index_pending_messages=AsyncMock(return_value=42))
    with patch("tg_agent.cli.commands.search.runtime.init_db", AsyncMock(return_value=(config, db))), \
         patch("tg_agent.cli.commands.search.EmbeddingService", return_value=mock_es), \
         patch("asyncio.run", fake_asyncio_run):
        run(_args(index_now=True, reset_index=False, query=""))
    assert "42" in capsys.readouterr().out


def test_index_now_with_reset(capsys):
    db = make_cli_db()
    config = make_cli_config()
    mock_es = _make_embedding_service(index_pending_messages=AsyncMock(return_value=10))
    with patch("tg_agent.cli.commands.search.runtime.init_db", AsyncMock(return_value=(config, db))), \
         patch("tg_agent.cli.commands.search.EmbeddingService", return_value=mock_es), \
         patch("asyncio.run", fake_asyncio_run):
        run(_args(index_now=True, reset_index=True, query=""))
    db.repos.messages.reset_embeddings_index.assert_called_once()


def test_index_now_refuses_when_the_secret_cannot_be_read(capsys):
    """#2322 review: an enc:v2 embeddings key without SESSION_ENCRYPTION_KEY
    made get_secret raise a plain RuntimeError the refusal arm never caught —
    semantic, hybrid and --index-now answered with a traceback. The unreadable
    credential is the same `not configured` refusal (exit 1, the recovery hint
    on stderr), and the existing index survives: the reset never runs."""
    db = make_cli_db()
    config = make_cli_config()
    db.settings.get_secret = AsyncMock(
        side_effect=RuntimeError(
            "Setting 'embeddings.api_key' is stored encrypted but SESSION_ENCRYPTION_KEY is not "
            "configured; set SESSION_ENCRYPTION_KEY or re-enter the secret."
        )
    )
    with patch("tg_agent.cli.commands.search.runtime.init_db", AsyncMock(return_value=(config, db))), \
         patch("asyncio.run", fake_asyncio_run), \
         pytest.raises(typer.Exit) as excinfo:
        run(_args(index_now=True, reset_index=True, query=""))

    assert excinfo.value.exit_code == 1
    captured = capsys.readouterr()
    assert captured.out == ""
    assert "SESSION_ENCRYPTION_KEY" in captured.err
    assert "Traceback" not in captured.err
    db.repos.messages.reset_embeddings_index.assert_not_awaited()


# ---------------------------------------------------------------------------
# no query
# ---------------------------------------------------------------------------


def test_no_query(capsys):
    # A search with no query is refused — exit 1 with the reason on stderr —
    # not a silent success (#2240).
    db = make_cli_db()
    config = make_cli_config()
    with patch("tg_agent.cli.commands.search.runtime.init_db", AsyncMock(return_value=(config, db))), \
         patch("asyncio.run", fake_asyncio_run), \
         pytest.raises(typer.Exit) as excinfo:
        run(_args(index_now=False, query=""))

    assert excinfo.value.exit_code == 1
    captured = capsys.readouterr()
    assert captured.out == ""
    assert "Search query is required" in captured.err


def test_empty_query_rejected_before_engine(capsys):
    # Regression pin for the guard cf3bf0f0 silently dropped: an empty query
    # is refused and never instantiates SearchEngine.
    db = make_cli_db()
    config = make_cli_config()
    with patch("tg_agent.cli.commands.search.runtime.init_db", AsyncMock(return_value=(config, db))), \
         patch("tg_agent.cli.commands.search.SearchEngine") as engine_cls, \
         patch("asyncio.run", fake_asyncio_run), \
         pytest.raises(typer.Exit):
        run(_args(index_now=False, query=""))
    assert "Search query is required" in capsys.readouterr().err
    engine_cls.assert_not_called()


@pytest.mark.parametrize("query", ["", ["alpha", "beta"]])
def test_purge_cache_requires_a_single_query(query, capsys):
    # The side task asked wrongly is refused the same way — not a silent exit 0 (#2240).
    db = make_cli_db()
    config = make_cli_config()
    with patch("tg_agent.cli.commands.search.runtime.init_db", AsyncMock(return_value=(config, db))), \
         patch("asyncio.run", fake_asyncio_run), \
         pytest.raises(typer.Exit) as excinfo:
        run(_args(index_now=False, purge_cache=True, query=query))

    assert excinfo.value.exit_code == 1
    captured = capsys.readouterr()
    assert captured.out == ""
    assert "--purge-cache requires a single query" in captured.err
    db.repos.messages.delete_premium_search_results.assert_not_called()
    db.close.assert_awaited_once()


# ---------------------------------------------------------------------------
# local search
# ---------------------------------------------------------------------------


def test_local_search_with_results(capsys):
    db = make_cli_db()
    config = make_cli_config()
    msg = MagicMock(date="2024-01-01", channel_id=100, text="Hello world")
    result = MagicMock(total=1, query="test", messages=[msg], error=None)
    mock_engine = MagicMock()
    mock_engine.search_local = AsyncMock(return_value=result)
    with patch("tg_agent.cli.commands.search.runtime.init_db", AsyncMock(return_value=(config, db))), \
         patch("tg_agent.cli.commands.search.SearchEngine", return_value=mock_engine), \
         patch("asyncio.run", fake_asyncio_run):
        run(_args(mode="local"))
    out = capsys.readouterr().out
    assert "Found 1" in out
    assert "Hello" in out


# ---------------------------------------------------------------------------
# telegram search
# ---------------------------------------------------------------------------


def test_telegram_search_no_clients(capsys):
    # No account to search with is a failure: the hint on stderr, exit 1, and
    # the empty pool is torn down on the way out (#2240).
    db = make_cli_db()
    config = make_cli_config()
    pool = MagicMock()
    pool.clients = {}
    pool.disconnect_all = AsyncMock()
    with patch("tg_agent.cli.commands.search.runtime.init_db", AsyncMock(return_value=(config, db))), \
         patch("tg_agent.cli.commands.search.runtime.init_pool", AsyncMock(return_value=(MagicMock(), pool))), \
         patch("asyncio.run", fake_asyncio_run), \
         pytest.raises(typer.Exit) as excinfo:
        run(_args(mode="telegram"))

    assert excinfo.value.exit_code == 1
    captured = capsys.readouterr()
    assert captured.out == ""
    assert "No connected accounts" in captured.err
    pool.disconnect_all.assert_awaited_once()
    db.close.assert_awaited_once()


def test_telegram_search_with_results(capsys):
    db = make_cli_db()
    config = make_cli_config()
    pool = _make_pool()
    msg = MagicMock(date="2024-01-01", channel_id=100, text="TG result")
    result = MagicMock(total=1, query="test", messages=[msg], error=None)
    mock_engine = MagicMock()
    mock_engine.search_telegram = AsyncMock(return_value=result)
    with patch("tg_agent.cli.commands.search.runtime.init_db", AsyncMock(return_value=(config, db))), \
         patch("tg_agent.cli.commands.search.runtime.init_pool", AsyncMock(return_value=(MagicMock(), pool))), \
         patch("tg_agent.cli.commands.search.SearchEngine", return_value=mock_engine), \
         patch("asyncio.run", fake_asyncio_run):
        run(_args(mode="telegram"))
    assert "TG result" in capsys.readouterr().out


def test_mode_tg_alias_dispatches_to_telegram(capsys):
    # `--mode tg` must behave exactly like `telegram` (#1753)
    db = make_cli_db()
    config = make_cli_config()
    pool = _make_pool()
    msg = MagicMock(date="2024-01-01", channel_id=100, text="TG result")
    result = MagicMock(total=1, query="test", messages=[msg], error=None)
    mock_engine = MagicMock()
    mock_engine.search_telegram = AsyncMock(return_value=result)
    with patch("tg_agent.cli.commands.search.runtime.init_db", AsyncMock(return_value=(config, db))), \
         patch("tg_agent.cli.commands.search.runtime.init_pool", AsyncMock(return_value=(MagicMock(), pool))), \
         patch("tg_agent.cli.commands.search.SearchEngine", return_value=mock_engine), \
         patch("asyncio.run", fake_asyncio_run):
        run(_args(mode="tg"))
    mock_engine.search_telegram.assert_awaited_once()
    assert "TG result" in capsys.readouterr().out


def test_telegram_search_with_dates_reaches_engine(capsys):
    # #1750: --mode telegram accepts the date window and forwards the raw
    # strings to the engine (parsing happens in SearchEngine, not the CLI).
    db = make_cli_db()
    config = make_cli_config()
    pool = _make_pool()
    result = MagicMock(total=0, query="test", messages=[], error=None)
    mock_engine = MagicMock()
    mock_engine.search_telegram = AsyncMock(return_value=result)
    with patch("tg_agent.cli.commands.search.runtime.init_db", AsyncMock(return_value=(config, db))), \
         patch("tg_agent.cli.commands.search.runtime.init_pool", AsyncMock(return_value=(MagicMock(), pool))), \
         patch("tg_agent.cli.commands.search.SearchEngine", return_value=mock_engine), \
         patch("asyncio.run", fake_asyncio_run):
        run(_args(mode="telegram", date_from="2026-10-19", date_to="2026-11-02"))
    mock_engine.search_telegram.assert_awaited_once()
    kwargs = mock_engine.search_telegram.await_args.kwargs
    assert kwargs["date_from"] == "2026-10-19"
    assert kwargs["date_to"] == "2026-11-02"
    assert "only supported with modes" not in capsys.readouterr().err


def test_dates_rejected_on_windowless_live_mode(capsys):
    # my_chats/channel have no window at all — the loud guard must stay: exit 1
    # with the reason on stderr, before the pool is touched (#2240).
    db = make_cli_db()
    config = make_cli_config()
    init_pool = AsyncMock(side_effect=AssertionError("a pool was opened"))
    mock_engine = MagicMock()
    mock_engine.search_my_chats = AsyncMock()
    with patch("tg_agent.cli.commands.search.runtime.init_db", AsyncMock(return_value=(config, db))), \
         patch("tg_agent.cli.commands.search.runtime.init_pool", init_pool), \
         patch("tg_agent.cli.commands.search.SearchEngine", return_value=mock_engine), \
         patch("asyncio.run", fake_asyncio_run), \
         pytest.raises(typer.Exit) as excinfo:
        run(_args(mode="my_chats", date_from="2026-10-19"))
    assert excinfo.value.exit_code == 1
    captured = capsys.readouterr()
    assert captured.out == ""
    assert "only supported with modes" in captured.err
    init_pool.assert_not_awaited()
    db.close.assert_awaited_once()
    mock_engine.search_my_chats.assert_not_awaited()


# ---------------------------------------------------------------------------
# semantic search
# ---------------------------------------------------------------------------


def test_semantic_search(capsys):
    db = make_cli_db()
    config = make_cli_config()
    result = MagicMock(total=0, query="test", messages=[], error=None)
    mock_engine = MagicMock()
    mock_engine.search_semantic = AsyncMock(return_value=result)
    with patch("tg_agent.cli.commands.search.runtime.init_db", AsyncMock(return_value=(config, db))), \
         patch("tg_agent.cli.commands.search.EmbeddingService", return_value=_make_embedding_service()), \
         patch("tg_agent.cli.commands.search.SearchEngine", return_value=mock_engine), \
         patch("asyncio.run", fake_asyncio_run):
        run(_args(mode="semantic", min_length=10, max_length=500))
    assert "Found 0" in capsys.readouterr().out


# ---------------------------------------------------------------------------
# hybrid search
# ---------------------------------------------------------------------------


def test_hybrid_search(capsys):
    db = make_cli_db()
    config = make_cli_config()
    result = MagicMock(total=0, query="test", messages=[], error=None)
    mock_engine = MagicMock()
    mock_engine.search_hybrid = AsyncMock(return_value=result)
    with patch("tg_agent.cli.commands.search.runtime.init_db", AsyncMock(return_value=(config, db))), \
         patch("tg_agent.cli.commands.search.EmbeddingService", return_value=_make_embedding_service()), \
         patch("tg_agent.cli.commands.search.SearchEngine", return_value=mock_engine), \
         patch("asyncio.run", fake_asyncio_run):
        run(_args(mode="hybrid", fts=True, min_length=0, max_length=None))
    assert "Found 0" in capsys.readouterr().out


# ---------------------------------------------------------------------------
# my_chats search
# ---------------------------------------------------------------------------


def test_my_chats_search(capsys):
    db = make_cli_db()
    config = make_cli_config()
    pool = _make_pool()
    result = MagicMock(total=0, query="test", messages=[], error=None)
    mock_engine = MagicMock()
    mock_engine.search_my_chats = AsyncMock(return_value=result)
    with patch("tg_agent.cli.commands.search.runtime.init_db", AsyncMock(return_value=(config, db))), \
         patch("tg_agent.cli.commands.search.runtime.init_pool", AsyncMock(return_value=(MagicMock(), pool))), \
         patch("tg_agent.cli.commands.search.SearchEngine", return_value=mock_engine), \
         patch("asyncio.run", fake_asyncio_run):
        run(_args(mode="my_chats"))
    assert "Found 0" in capsys.readouterr().out


# ---------------------------------------------------------------------------
# channel search
# ---------------------------------------------------------------------------


def test_channel_search(capsys):
    # #2359: the channel mode asks the store whether the number names a channel
    # row; this store holds none, so the id reaches the engine as given.
    db = make_cli_db(get_channels=AsyncMock(return_value=[]))
    config = make_cli_config()
    pool = _make_pool()
    result = MagicMock(total=0, query="test", messages=[], error=None)
    mock_engine = MagicMock()
    mock_engine.search_in_channel = AsyncMock(return_value=result)
    with patch("tg_agent.cli.commands.search.runtime.init_db", AsyncMock(return_value=(config, db))), \
         patch("tg_agent.cli.commands.search.runtime.init_pool", AsyncMock(return_value=(MagicMock(), pool))), \
         patch("tg_agent.cli.commands.search.SearchEngine", return_value=mock_engine), \
         patch("asyncio.run", fake_asyncio_run):
        run(_args(mode="channel", channel_id=100))
    assert "Found 0" in capsys.readouterr().out
    assert mock_engine.search_in_channel.await_args.args[0] == 100


def test_channel_search_normalises_marked_channel_id(capsys):
    # The marked ``-100<bare>`` spelling names the same channel as the bare id
    # the store and the PeerChannel lookup use (#2374): the engine gets it bare.
    # #2359: the channel mode asks the store whether the number names a channel
    # row; this store holds none.
    db = make_cli_db(get_channels=AsyncMock(return_value=[]))
    config = make_cli_config()
    pool = _make_pool()
    result = MagicMock(total=0, query="test", messages=[], has_more=False, error=None)
    mock_engine = MagicMock()
    mock_engine.search_in_channel = AsyncMock(return_value=result)
    with patch("tg_agent.cli.commands.search.runtime.init_db", AsyncMock(return_value=(config, db))), \
         patch("tg_agent.cli.commands.search.runtime.init_pool", AsyncMock(return_value=(MagicMock(), pool))), \
         patch("tg_agent.cli.commands.search.SearchEngine", return_value=mock_engine), \
         patch("asyncio.run", fake_asyncio_run):
        run(_args(mode="channel", channel_id=-1001001900182))
    assert mock_engine.search_in_channel.await_args.args[0] == 1001900182
    assert "Found 0 results" in capsys.readouterr().out


# ---------------------------------------------------------------------------
# #1927 — a failed live search is not "Found 0 results"
# ---------------------------------------------------------------------------


def test_telegram_search_error_fails_loudly(capsys):
    # text mode: the reason goes to stderr with a non-zero exit; stdout keeps
    # no "Found 0 results" that reads as an answer.
    db = make_cli_db()
    config = make_cli_config()
    pool = _make_pool()
    result = MagicMock(total=0, query="test", messages=[], error="Telegram flood wait: 30s")
    mock_engine = MagicMock()
    mock_engine.search_telegram = AsyncMock(return_value=result)
    with pytest.raises(typer.Exit), \
         patch("tg_agent.cli.commands.search.runtime.init_db", AsyncMock(return_value=(config, db))), \
         patch("tg_agent.cli.commands.search.runtime.init_pool", AsyncMock(return_value=(MagicMock(), pool))), \
         patch("tg_agent.cli.commands.search.SearchEngine", return_value=mock_engine), \
         patch("asyncio.run", fake_asyncio_run):
        run(_args(mode="telegram"))
    captured = capsys.readouterr()
    assert "flood wait" in captured.err
    assert "Found 0" not in captured.out


def test_telegram_search_error_json_envelope_carries_flood_wait(capsys):
    # JSON keeps the envelope (error + flood_wait seconds) and still exits non-zero.
    db = make_cli_db()
    config = make_cli_config()
    pool = _make_pool()
    result = MagicMock(
        total=0, query="test", messages=[], has_more=False,
        error="Telegram flood wait: 30s", flood_wait=SimpleNamespace(wait_seconds=30),
    )
    mock_engine = MagicMock()
    mock_engine.search_telegram = AsyncMock(return_value=result)
    with pytest.raises(typer.Exit), \
         patch("tg_agent.cli.commands.search.runtime.init_db", AsyncMock(return_value=(config, db))), \
         patch("tg_agent.cli.commands.search.runtime.init_pool", AsyncMock(return_value=(MagicMock(), pool))), \
         patch("tg_agent.cli.commands.search.SearchEngine", return_value=mock_engine), \
         patch("asyncio.run", fake_asyncio_run):
        run(_args(mode="telegram", output_format="json"))
    captured = capsys.readouterr()
    envelope = json.loads(captured.out)
    assert envelope["error"] == "Telegram flood wait: 30s"
    assert envelope["flood_wait"] == 30
    assert "flood wait" in captured.err


def test_batch_search_failure_exits_non_zero(capsys):
    # batch digest sweep: every envelope keeps its own error; any failure
    # fails the whole command after the payload is printed.
    db = make_cli_db()
    config = make_cli_config()
    ok = MagicMock(total=1, query="alpha", messages=[], has_more=False, error=None, flood_wait=None)
    bad = MagicMock(total=0, query="beta", messages=[], has_more=False,
                    error="Telegram flood wait: 30s",
                    flood_wait=SimpleNamespace(wait_seconds=30))
    mock_engine = MagicMock()

    async def _search(query, **_kw):
        return bad if query == "beta" else ok

    mock_engine.search_telegram = AsyncMock(side_effect=_search)
    with pytest.raises(typer.Exit), \
         patch("tg_agent.cli.commands.search.runtime.init_db", AsyncMock(return_value=(config, db))), \
         patch("tg_agent.cli.commands.search.runtime.init_pool", AsyncMock(return_value=(MagicMock(), _make_pool()))), \
         patch("tg_agent.cli.commands.search.SearchEngine", return_value=mock_engine), \
         patch("asyncio.run", fake_asyncio_run):
        run(_args(mode="telegram", query=["alpha", "beta"], output_format="json"))
    payload = json.loads(capsys.readouterr().out)
    assert payload["queries"][0]["error"] is None
    assert payload["queries"][1]["error"] == "Telegram flood wait: 30s"
    assert payload["queries"][1]["flood_wait"] == 30
