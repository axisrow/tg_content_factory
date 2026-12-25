"""A count option below 1 is a usage error (exit 2), never an empty success (#2369).

``--limit 0`` and ``--limit -1`` used to reach the command bodies: Telethon
answered "no page", SQLite read ``LIMIT 0`` (a negative one as unlimited), and
a few bodies raised the 0 to 1 — each an empty or cut report with exit 0. Every
count option now declares ``min=1`` (``--offset``: ``min=0``), and the shared
bodies refuse the same values on the argparse ``run(args)`` path.

The pipeline counts joined with #2447: ``--ab-variants 0`` was replaced by one
variant on the ``--json-file`` and ``--node`` paths of ``pipeline add`` and by
the stored number on ``pipeline generate``, and ``--max-tokens`` below 1 reached
the provider unchecked.

Offline only: the production Typer ``app`` over ``CliRunner``, a tmp-dir DB
through ``cli_env``, a fake pool where a live read is involved.
"""

from __future__ import annotations

import asyncio
import importlib
import json
import os
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
import typer
from typer.testing import CliRunner

from tests.helpers import cli_add_channel, cli_ns, make_mock_message
from tg_agent.cli.typer_app import app
from tg_agent.models import Account, ContentPipeline, Message, TelegramCommand
from tg_agent.services.provider_service import RuntimeProviderRegistry
from tg_shared.auth import TelegramAuth

# --- plain_terminal_text (#2347) — the helper PR #2387 adds to tests/helpers.py --- #
#
# Copied here until that PR is on this branch: Rich draws a usage error with every
# dash of the flag styled apart and wraps it in a box on CI, so no phrase of it is a
# substring of the raw output.

#: The CSI escape sequences Rich draws with: every styled span opens and closes
#: with one.
_CSI_ESCAPES = re.compile(r"\x1b\[[0-?]*[ -/]*[@-~]")
#: Box drawing and block elements — the frame of a Rich panel (│ ─ ╭ ╰ and the like).
_BOX_CHARACTERS = re.compile(r"[─-▟]")


def plain_terminal_text(text: str) -> str:
    """*text* as one line with its terminal rendering taken out (#2347)."""
    unframed = _BOX_CHARACTERS.sub("", _CSI_ESCAPES.sub("", text))
    return " ".join(unframed.split())


#: A tracked channel, an account and a speaker (synthetic, rule #1453).
NEWS = 1900000107
PHONE = "+79000000001"
SPEAKER = 9000000001
DATE = datetime(2026, 12, 1, 12, 0, 0, tzinfo=timezone.utc)
OLDER, NEWER = "needle: the older stored post", "needle: the newer stored post"
#: What the patched pool build answers a live command in the rows that need none.
_NO_POOL = "no Telegram in this test"

#: Every count option: the command line without the option, the option, and the
#: values below its bound. ``--offset`` starts at 0, so only a negative one is
#: refused; everything else is a count and starts at 1.
COUNT_OPTIONS = [
    (["messages", "read", str(NEWS)], "--limit", ("0", "-1")),
    (["messages", "sent"], "--limit", ("0", "-1")),
    (["search", "needle"], "--limit", ("0", "-1")),
    (["search", "needle"], "--max-length", ("0", "-1")),
    (["search", "needle", "--mode", "channel", "--channel-id", str(NEWS)], "--limit", ("0", "-1")),
    (["pipeline", "runs", "1"], "--limit", ("0", "-1")),
    (["pipeline", "queue", "1"], "--limit", ("0", "-1")),
    (["pipeline", "moderation-list"], "--limit", ("0", "-1")),
    (["pipeline", "run", "1"], "--limit", ("0", "-1")),
    (["pipeline", "generate-stream", "1"], "--limit", ("0", "-1")),
    # Every path of `pipeline add` takes one --ab-variants (#2447).
    (["pipeline", "add", "P", "--prompt-template", "t"], "--ab-variants", ("0", "-1")),
    (["pipeline", "add", "P", "--json-file", "graph.json"], "--ab-variants", ("0", "-1")),
    (["pipeline", "add", "P", "--node", "source"], "--ab-variants", ("0", "-1")),
    (["pipeline", "generate", "1"], "--ab-variants", ("0", "-1")),
    # The edit interval and variant count are counts too (#2464): below 1 they
    # used to fall to the service's PipelineValidationError (exit 1) instead of
    # this boundary — and `add --interval 0` with them.
    (["pipeline", "edit", "1"], "--ab-variants", ("0", "-1")),
    (["pipeline", "edit", "1"], "--interval", ("0", "-1")),
    (["pipeline", "add", "P", "--prompt-template", "t"], "--interval", ("0", "-1")),
    (["pipeline", "run", "1"], "--max-tokens", ("0", "-1")),
    (["pipeline", "generate", "1"], "--max-tokens", ("0", "-1")),
    (["pipeline", "generate-stream", "1"], "--max-tokens", ("0", "-1")),
    (["dm", "drafts", "list"], "--limit", ("0", "-1")),
    (["dm", "journal", "list"], "--limit", ("0", "-1")),
    (["dm", "journal", "list"], "--offset", ("-1",)),
    (["dm", "archive", "list"], "--limit", ("0", "-1")),
    (["photo-loader", "items"], "--limit", ("0", "-1")),
    (["channel", "probe", str(NEWS)], "--limit", ("0", "-1")),
    (["channel", "candidates"], "--limit", ("0", "-1")),
    (["seeding", "list"], "--limit", ("0", "-1")),
    (["image", "generated"], "--limit", ("0", "-1")),
    (["collect", "sample", str(NEWS)], "--limit", ("0", "-1")),
    (["debug", "logs"], "--limit", ("0", "-1")),
    (["analytics", "top"], "--limit", ("0", "-1")),
    (["analytics", "daily"], "--days", ("0", "-1")),
    (["analytics", "trending-topics"], "--days", ("0", "-1")),
    (["analytics", "trending-topics"], "--limit", ("0", "-1")),
    (["analytics", "trending-channels"], "--days", ("0", "-1")),
    (["analytics", "trending-channels"], "--limit", ("0", "-1")),
    (["analytics", "velocity"], "--days", ("0", "-1")),
    (["analytics", "calendar"], "--limit", ("0", "-1")),
    (["analytics", "trending-emojis"], "--days", ("0", "-1")),
    (["analytics", "trending-emojis"], "--limit", ("0", "-1")),
    (["analytics", "channel", str(NEWS)], "--days", ("0", "-1")),
    (["analytics", "channel-rating"], "--limit", ("0", "-1")),
    (["analytics", "usefulness"], "--limit", ("0", "-1")),
    (["analytics", "authority"], "--days", ("0", "-1")),
    (["analytics", "authority"], "--limit", ("0", "-1")),
    (["export", "json"], "--limit", ("0", "-1")),
    (["export", "csv"], "--limit", ("0", "-1")),
    (["export", "rss"], "--limit", ("0", "-1")),
    (["export", "telegram", "--channel-id", str(NEWS)], "--limit", ("0", "-1")),
    (["search-query", "add", "needle"], "--interval", ("0", "-1")),
    (["search-query", "add", "needle"], "--max-length", ("0", "-1")),
    (["search-query", "edit", "1"], "--interval", ("0", "-1")),
    (["search-query", "edit", "1"], "--max-length", ("0", "-1")),
    (["search-query", "stats", "1"], "--days", ("0", "-1")),
    (["dialogs", "read", "me", "--phone", PHONE], "--limit", ("0", "-1")),
    (["dialogs", "participants", "@samplechannel", "--phone", PHONE], "--limit", ("0", "-1")),
    (["dialogs", "export-history", str(NEWS), "--output", "history.json"], "--limit", ("0", "-1")),
    (["dialogs", "queue", "status"], "--limit", ("0", "-1")),
    (["translate", "run"], "--limit", ("0", "-1")),
]


#: One test id per row: the command line and its option.
_ROW_IDS = [f"{' '.join(argv)} {option}" for argv, option, _values in COUNT_OPTIONS]


def _invoke(cli_env, argv, *, pool=None):
    """One run of the production ``app`` over the real tmp-dir DB.

    The command bodies close the DB in their ``finally``; one DB serves every
    call of a test. A live command finds *pool* — or, without one, a pool that
    is never built: the control run of a live row then ends on that refusal.
    """
    # A relative file option means "next to the caller" — the test's own directory
    # here, never the repository (the root conftest puts the cwd back afterwards).
    os.chdir(Path(cli_env._db_path).parent)
    if pool is None:
        init_pool = AsyncMock(side_effect=RuntimeError(_NO_POOL))
    else:

        async def _init_pool(config, db, **_kwargs):
            return MagicMock(), pool

        init_pool = AsyncMock(side_effect=_init_pool)
    with (
        patch.object(cli_env, "close", new=AsyncMock()),
        patch("tg_agent.cli.runtime.init_pool", init_pool),
    ):
        return CliRunner().invoke(app, argv)


def _invoke_without_a_store(argv, cwd):
    """A run of the production ``app`` that must end on the parse.

    Nothing is opened for it — no store, no pool: a usage error is the
    parse's, raised before the command, its ``apply_startup`` and its database
    are reached. *cwd* is the test's own directory, as in ``_invoke``.
    """
    os.chdir(cwd)
    with patch("tg_agent.cli.runtime.init_pool", AsyncMock(side_effect=RuntimeError(_NO_POOL))):
        return CliRunner().invoke(app, argv)


def _assert_usage_error(result, option: str) -> None:
    """Exit 2, nothing on stdout, the option named — read without the rendering."""
    assert result.exit_code == 2, result.output
    assert result.stdout == ""
    # Rich draws the usage error — on CI with every dash of the flag styled apart
    # and wrapped in a box: the refusal is read without the rendering (#2347).
    assert f"Invalid value for '{option}'" in plain_terminal_text(result.output)


@pytest.mark.parametrize(("argv", "option", "_values"), COUNT_OPTIONS, ids=_ROW_IDS)
def test_a_count_option_takes_a_value_inside_its_bound(cli_env, argv, option, _values):
    """The control of the refusal rows below: the same command line with a value
    inside the bound is not a usage error — the exit 2 there is the option's,
    not another parse failure."""
    control = _invoke(cli_env, [*argv, option, "1"])

    assert control.exit_code != 2, control.output


@pytest.mark.parametrize(("argv", "option", "values"), COUNT_OPTIONS, ids=_ROW_IDS)
def test_a_count_option_refuses_a_value_below_its_bound(tmp_path, argv, option, values):
    """Every count option: a value below its bound is exit 2, on the parse.

    No store stands behind these rows — the refusal is the parse's — so they
    take no ``cli_env``: that fixture (``cli_db`` under it) is what files a
    test under ``aiosqlite_serial``, where the refused runs cost about a
    second each. The control above keeps the store.
    """
    for value in values:
        _assert_usage_error(_invoke_without_a_store([*argv, option, value], tmp_path), option)


# --------------------------------------------------------------------------- #
# The issue's own steps: a store and a chat that have content
# --------------------------------------------------------------------------- #


def _seed_channel(db) -> int:
    return cli_add_channel(db, channel_id=NEWS, title="Sample Channel")


def _store(db, text: str, message_id: int, *, hours: int = 0, reactions_json=None) -> None:
    """One stored post of the channel, ``hours`` after the epoch of the fixture."""
    asyncio.run(
        db.insert_message(
            Message(
                channel_id=NEWS,
                message_id=message_id,
                text=text,
                date=DATE + timedelta(hours=hours),
                reactions_json=reactions_json,
            )
        )
    )


def _two_posts(db) -> None:
    _seed_channel(db)
    _store(db, OLDER, 11)
    _store(db, NEWER, 12, hours=1)


def _refuses(cli_env, argv, option, *, pool=None):
    for value in ("0", "-1"):
        _assert_usage_error(_invoke(cli_env, [*argv, option, value], pool=pool), option)


def test_a_stored_read_is_not_an_empty_success_for_a_non_positive_limit(cli_env):
    """`messages read <pk> --limit 0` answered «No messages found.» for a channel with posts."""
    pk = _seed_channel(cli_env)
    _store(cli_env, OLDER, 11)
    _store(cli_env, NEWER, 12, hours=1)
    read = ["messages", "read", str(pk)]

    page = json.loads(_invoke(cli_env, [*read, "--limit", "1", "--format", "json"]).stdout)

    assert [item["text"] for item in page] == [NEWER]
    _refuses(cli_env, read, "--limit")


def test_a_live_read_is_not_an_empty_success_for_a_non_positive_limit(cli_env):
    """`messages read --live me --limit -1` read no page and said «No messages found.»"""
    asyncio.run(cli_env.add_account(Account(phone=PHONE, session_string="session", is_active=True)))
    pool, _client = _live_pool(PHONE, history=[make_mock_message(21, "live needle", None, SPEAKER, date=DATE)])
    read = ["messages", "read", "me", "--live", "--phone", PHONE]

    page = _invoke(cli_env, [*read, "--limit", "1"], pool=pool)

    assert page.exit_code == 0, page.output
    assert "live needle" in page.stdout
    _refuses(cli_env, read, "--limit", pool=pool)


def test_a_dialog_read_is_not_an_empty_success_for_a_non_positive_limit(cli_env):
    """`dialogs read me --limit -1` and `--limit 0` answered «Read: 0 messages»."""
    asyncio.run(cli_env.add_account(Account(phone=PHONE, session_string="session", is_active=True)))
    pool, _client = _live_pool(PHONE, history=[_history_message(31, "dialog needle")])
    read = ["dialogs", "read", "me", "--phone", PHONE]

    page = _invoke(cli_env, [*read, "--limit", "1"], pool=pool)

    assert page.exit_code == 0, page.output
    assert "dialog needle" in page.stdout
    _refuses(cli_env, read, "--limit", pool=pool)


def test_participants_are_not_an_empty_success_for_a_non_positive_limit(cli_env):
    """`dialogs participants <own channel> --limit -1` answered «No participants found.»"""
    asyncio.run(cli_env.add_account(Account(phone=PHONE, session_string="session", is_active=True)))
    pool, _client = _live_pool(
        PHONE,
        participants=[SimpleNamespace(id=SPEAKER, first_name="Sample", last_name=None, username="sample")],
    )
    listed = ["dialogs", "participants", "@samplechannel", "--phone", PHONE]

    page = _invoke(cli_env, [*listed, "--limit", "1"], pool=pool)

    assert page.exit_code == 0, page.output
    assert "Sample" in page.stdout
    _refuses(cli_env, listed, "--limit", pool=pool)


def test_a_search_is_not_an_empty_success_for_a_non_positive_limit(cli_env):
    """`search <word> --limit -1 --format json` built `LIMIT 0` and claimed `has_more: true`."""
    _two_posts(cli_env)
    search = ["search", "needle"]

    page = json.loads(_invoke(cli_env, [*search, "--limit", "1", "--format", "json"]).stdout)

    assert (page["total"], page["has_more"], len(page["messages"])) == (1, True, 1)
    _refuses(cli_env, [*search, "--format", "json"], "--limit")


def test_the_sent_registry_is_not_an_empty_or_unbounded_report_for_a_non_positive_limit(cli_env):
    """`messages sent --limit 0` said «No sent messages.»; `--limit -1` listed every row."""
    for message_id in (41, 42):
        asyncio.run(
            cli_env.repos.sent_messages.record_many(
                PHONE, -100_1900000107, [message_id], chat_type="channel", source="dialogs_send"
            )
        )

    page = _invoke(cli_env, ["messages", "sent", "--limit", "1"])

    assert page.exit_code == 0, page.output
    assert page.stdout.count("message_id=") == 1
    _refuses(cli_env, ["messages", "sent"], "--limit")


# --------------------------------------------------------------------------- #
# The bodies that raised a 0 to 1 (or read it as the default) silently
# --------------------------------------------------------------------------- #


def test_analytics_top_does_not_raise_a_zero_limit_to_one(cli_env):
    """`analytics top --limit 0` answered one row — the limit was raised to 1 silently."""
    _seed_channel(cli_env)
    _store(cli_env, OLDER, 11, reactions_json='[{"emoji": "+", "count": 5}]')
    _store(cli_env, NEWER, 12, hours=1, reactions_json='[{"emoji": "+", "count": 3}]')

    page = _invoke(cli_env, ["analytics", "top", "--limit", "1"])

    assert page.exit_code == 0, page.output
    assert "older stored post" in page.stdout and "newer stored post" not in page.stdout
    _refuses(cli_env, ["analytics", "top"], "--limit")


@pytest.mark.parametrize("fmt", ["json", "csv", "rss"])
def test_an_export_does_not_raise_a_zero_limit_to_one(cli_env, fmt):
    """`export <fmt> --limit 0` exported one message — the limit was raised to 1 silently."""
    _two_posts(cli_env)

    page = _invoke(cli_env, ["export", fmt, "--limit", "1"])

    assert page.exit_code == 0, page.output
    assert "newer stored post" in page.stdout and "older stored post" not in page.stdout
    _refuses(cli_env, ["export", fmt], "--limit")


def test_queue_status_does_not_read_a_zero_limit_as_the_default(cli_env):
    """`dialogs queue status --limit 0` listed the default's rows and `-1` one, both unsaid."""
    for _ in range(3):
        asyncio.run(
            cli_env.repos.telegram_commands.create_command(
                TelegramCommand(command_type="dialogs.react", payload={"phone": PHONE})
            )
        )
    status = ["dialogs", "queue", "status"]

    page = _invoke(cli_env, [*status, "--limit", "1"])

    assert page.exit_code == 0, page.output
    assert len([line for line in page.stdout.splitlines() if line.startswith("#")]) == 1
    _refuses(cli_env, status, "--limit")


# --------------------------------------------------------------------------- #
# #2447: zero was replaced downstream — a refusal leaves the store as it was
# --------------------------------------------------------------------------- #

#: A graph that both `pipeline add --json-file` and `--node` take.
_ADD_GRAPH = {
    "nodes": [
        {"id": "s", "type": "source", "name": "src", "config": {}},
        {"id": "f", "type": "fetch_messages", "name": "fetch", "config": {}},
    ],
    "edges": [{"from_node": "s", "to_node": "f"}],
}

#: The two `pipeline add` paths that skipped the validation of the ordinary one.
_SILENT_ADD_PATHS = [
    pytest.param(["--json-file", "graph.json"], id="json-file"),
    pytest.param(["--node", "source", "--node", "fetch_messages"], id="node"),
]


def _ab_variants(db) -> list[int]:
    """The A/B variant count of every stored pipeline."""
    pipelines = asyncio.run(db.repos.content_pipelines.get_all())
    return [pipeline.ab_num_variants for pipeline in pipelines]


@pytest.mark.parametrize("path", _SILENT_ADD_PATHS)
def test_pipeline_add_refuses_a_non_positive_ab_variants_and_writes_nothing(cli_env, tmp_path, path):
    """`pipeline add … --ab-variants 0` stored 1 variant on the --json-file and --node paths."""
    (tmp_path / "graph.json").write_text(json.dumps(_ADD_GRAPH), encoding="utf-8")
    add = ["pipeline", "add", "Counted", "--inactive", *path]

    control = _invoke(cli_env, [*add, "--ab-variants", "3"])

    assert control.exit_code == 0, control.output
    assert _ab_variants(cli_env) == [3]
    for value in ("0", "-1"):
        _assert_usage_error(_invoke(cli_env, [*add, "--ab-variants", value]), "--ab-variants")
        assert _ab_variants(cli_env) == [3]


def test_pipeline_generate_refuses_a_non_positive_ab_variants_and_runs_nothing(cli_env):
    """`pipeline generate … --ab-variants 0` ran with the stored number of variants."""
    _seed_channel(cli_env)
    pipeline_id = asyncio.run(
        cli_env.repos.content_pipelines.add(
            pipeline=ContentPipeline(
                name="Variants", prompt_template="Write: {source_messages}", llm_model="offline"
            ),
            source_channel_ids=[NEWS],
            targets=[],
        )
    )
    prompts: list[str] = []

    async def offline(prompt: str = "", **_kwargs) -> str:
        prompts.append(prompt)
        return f"answer {len(prompts)}"

    registry = RuntimeProviderRegistry(env={})
    registry.register_provider("offline", offline)

    def generate(*options: str):
        """`pipeline generate <id> <options>` over the production app, without Telegram."""
        os.chdir(Path(cli_env._db_path).parent)
        with (
            patch.object(cli_env, "close", new=AsyncMock()),
            patch("tg_agent.cli.pipeline.generation._generation_pool", AsyncMock(return_value=None)),
            patch(
                "tg_agent.services.provider_service.build_provider_service",
                AsyncMock(return_value=registry),
            ),
        ):
            return CliRunner().invoke(app, ["pipeline", "generate", str(pipeline_id), *options])

    def variant_counts() -> list[int]:
        runs = asyncio.run(cli_env.repos.generation_runs.list_by_pipeline(pipeline_id, limit=10))
        return [len(run.variants or []) for run in runs]

    control = generate("--ab-variants", "3")

    # The control: the option is live — three variants for a pipeline stored with one.
    assert control.exit_code == 0, control.output
    assert "--- A/B VARIANTS (3) ---" in control.stdout
    assert variant_counts() == [3]
    asked = len(prompts)
    for value in ("0", "-1"):
        _assert_usage_error(generate("--ab-variants", value), "--ab-variants")
    assert len(prompts) == asked
    assert variant_counts() == [3]


# --------------------------------------------------------------------------- #
# The argparse ``run(args)`` adapters: the bodies refuse before anything is opened
# --------------------------------------------------------------------------- #


#: The adapters a count reaches a shared body through, with the Namespace it refuses.
ADAPTERS = [
    ("messages", {"messages_action": "read", "identifier": str(NEWS), "limit": 0}),
    ("search", {"query": "needle", "limit": 0}),
    ("search", {"query": "needle", "max_length": 0}),
    ("analytics", {"analytics_action": "top", "limit": 0}),
    ("analytics", {"analytics_action": "daily", "days": 0}),
    ("export", {"export_action": "json", "limit": 0}),
    ("export", {"export_action": "telegram", "channel_id": NEWS, "limit": -1}),
    ("search_query", {"search_query_action": "add", "query": "needle", "interval": 0}),
    ("search_query", {"search_query_action": "add", "query": "needle", "max_length": 0}),
    ("search_query", {"search_query_action": "edit", "id": 1, "interval": 0}),
    ("search_query", {"search_query_action": "edit", "id": 1, "max_length": 0}),
    ("search_query", {"search_query_action": "edit", "id": 1, "max_length": -2}),
    ("search_query", {"search_query_action": "stats", "id": 1, "days": 0}),
    ("debug", {"debug_action": "logs", "limit": 0}),
    ("image", {"image_action": "generated", "limit": 0}),
    ("collect", {"collect_action": "sample", "channel_id": NEWS, "limit": 0}),
    ("channel", {"channel_action": "candidates", "limit": 0}),
    ("photo_loader", {"photo_loader_action": "items", "limit": 0}),
    ("translate", {"translate_action": "run", "limit": 0}),
    ("dialogs", {"dialogs_action": "read", "chat_id": "me", "phone": PHONE, "limit": 0}),
    ("dialogs", {"dialogs_action": "participants", "chat_id": "@samplechannel", "limit": -1}),
    ("dialogs", {"dialogs_action": "export-history", "chat_ids": str(NEWS), "output": "history.json", "limit": 0}),
    (
        "dialogs",
        {"dialogs_action": "queue", "queue_action": "status", "command_type": None, "phone": None, "limit": 0},
    ),
    ("pipeline", {"pipeline_action": "runs", "id": 1, "limit": 0, "status": None}),
    ("pipeline", {"pipeline_action": "queue", "id": 1, "limit": 0}),
    ("pipeline", {"pipeline_action": "moderation-list", "pipeline_id": None, "limit": 0}),
    # The source window of a generation (#2369 review): 0 generated without context,
    # -1 read as no limit (the whole history of the channel).
    ("pipeline", {"pipeline_action": "run", "id": 1, "limit": 0}),
    ("pipeline", {"pipeline_action": "generate-stream", "id": 1, "limit": -1}),
    # Zero was replaced downstream, never refused (#2447): one variant on every
    # path of `pipeline add`, the stored number on `pipeline generate`, and a
    # token budget nothing checked.
    ("pipeline", {"pipeline_action": "add", "name": "P", "ab_variants": 0}),
    ("pipeline", {"pipeline_action": "add", "name": "P", "json_file": "graph.json", "ab_variants": -1}),
    ("pipeline", {"pipeline_action": "add", "name": "P", "node_specs": ["source"], "ab_variants": 0}),
    ("pipeline", {"pipeline_action": "generate", "id": 1, "ab_variants": 0}),
    ("pipeline", {"pipeline_action": "run", "id": 1, "max_tokens": 0}),
    ("pipeline", {"pipeline_action": "generate", "id": 1, "max_tokens": -1}),
    ("pipeline", {"pipeline_action": "generate-stream", "id": 1, "max_tokens": 0}),
    # `pipeline edit` refused below-1 counts at the service (exit 1), `add
    # --interval 0` with them (#2464): the boundary asks first.
    ("pipeline", {"pipeline_action": "edit", "id": 1, "ab_variants": 0}),
    ("pipeline", {"pipeline_action": "edit", "id": 1, "interval": 0}),
    ("pipeline", {"pipeline_action": "add", "name": "P", "interval": 0}),
]


@pytest.mark.parametrize(("module", "values"), ADAPTERS, ids=[f"{m} {v}" for m, v in ADAPTERS])
def test_an_adapter_refuses_a_count_below_its_bound_before_opening_anything(module, values):
    """The argparse path reaches the shared bodies directly: they refuse first."""
    init_db = AsyncMock()
    run = importlib.import_module(f"tg_agent.cli.commands.{module}").run

    with patch("tg_agent.cli.runtime.init_db", init_db), pytest.raises(typer.BadParameter) as refused:
        run(cli_ns(**values))

    init_db.assert_not_awaited()
    assert "Invalid value for" in refused.value.format_message()


def test_search_query_edit_keeps_the_clear_sentinel():
    """``--no-max-length`` reaches the body as ``-1``: the sentinel is not a count refusal."""
    init_db = AsyncMock(side_effect=RuntimeError("stop here"))
    run = importlib.import_module("tg_agent.cli.commands.search_query").run

    with patch("tg_agent.cli.runtime.init_db", init_db), pytest.raises(RuntimeError):
        run(cli_ns(**{"search_query_action": "edit", "id": 1, "max_length": -1}))

    init_db.assert_awaited_once()  # the refusal never came; the body opened the store


# --------------------------------------------------------------------------- #
# The one rule
# --------------------------------------------------------------------------- #


def test_positive_count_passes_what_is_at_least_one_and_refuses_the_rest():
    """``positive_count``: a count is at least 1; an option not given (``None``) passes."""
    from tg_agent.cli.commands.common import positive_count

    assert positive_count(1, "--limit") == 1
    assert positive_count(500, "--limit") == 500
    assert positive_count(None, "--limit") is None
    for value in (0, -1, -20):
        with pytest.raises(typer.BadParameter) as refused:
            positive_count(value, "--limit")
        # The same sentence ``min=1`` draws on the Typer side.
        assert refused.value.format_message() == "Invalid value for --limit: Input should be greater than or equal to 1"


# --------------------------------------------------------------------------- #
# The fake pool: a client that answers the way Telethon does
# --------------------------------------------------------------------------- #


class _Page:
    """An async iterator over a page; the RPC guard needs it to carry its client."""

    def __init__(self, agen, client):
        self._agen = agen
        self.client = client

    def __aiter__(self):
        return self

    async def __anext__(self):
        return await self._agen.__anext__()


def _visible(items: list, limit) -> list:
    """What a page holds: the first ``limit`` — all of them for ``None``, none below 1."""
    if limit is None:
        return list(items)
    return items[: max(limit, 0)]


def _history_message(message_id: int, text: str) -> SimpleNamespace:
    """A history message in the shape ``tg_messenger`` reads off the raw one."""
    return SimpleNamespace(
        id=message_id, sender_id=SPEAKER, out=False, date=DATE, text=text, media=None,
        reply_to=None, forward=None, sender=None,
    )


def _live_pool(phone: str, *, history=(), participants=()):
    """A pool with one connected account over a client that honours ``limit`` as Telethon does."""
    client = AsyncMock()
    entity = SimpleNamespace(id=NEWS)
    client.get_entity = AsyncMock(return_value=entity)
    client.get_input_entity = AsyncMock(return_value=entity)
    client.get_peer_id = AsyncMock(return_value=-100_1900000107)
    history, participants = list(history), list(participants)

    def _iter_messages(peer, limit=50, offset_id=0, **_kwargs):
        async def _gen():
            for message in _visible(history, limit):
                yield message

        return _Page(_gen(), client)

    client.iter_messages = MagicMock(side_effect=_iter_messages)

    async def _get_participants(chat, limit=200, search=""):
        return _visible(participants, limit)

    client.get_participants = AsyncMock(side_effect=_get_participants)

    pool = MagicMock()
    pool.clients = {phone: client}
    pool._auth = TelegramAuth(12345, "fakehash")
    pool.get_native_client_by_phone = AsyncMock(return_value=(client, phone))
    pool.resolve_entity_with_warm = AsyncMock(return_value=entity)
    pool.disconnect_all = AsyncMock()
    return pool, client
