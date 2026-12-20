"""`pipeline run --limit` sizes the context of that run (#2445).

The option was declared and never read: the handler dropped the value and
``ContentGenerationService.generate`` had no ``limit``, so ``--limit 1`` and
``--limit 1000`` ran the same generation. The limit now reaches the retrieval —
the chain path's own, and every ``fetch_messages`` / ``retrieve_context`` node
of a graph, where it replaces the node's ``limit`` for that run. Without the
option the pipeline's own limits stand: 8 on the chain path, the node's on a
graph.

Offline only: the production Typer ``app`` over a tmp-dir DB, a real
``SearchEngine`` over stored posts, and a registered provider that answers with
the number of source messages it was given.
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
from typing import NamedTuple
from unittest.mock import AsyncMock, patch

import pytest
from typer.testing import CliRunner

from tests.helpers import cli_add_channel
from tg_agent.cli.typer_app import app
from tg_agent.config import AppConfig
from tg_agent.database import Database
from tg_agent.models import (
    ContentPipeline,
    Message,
    PipelineEdge,
    PipelineGraph,
    PipelineNode,
    PipelineNodeType,
)
from tg_agent.services.provider_service import RuntimeProviderRegistry

pytestmark = pytest.mark.aiosqlite_serial

_SECRET = "test-session-encryption-key"
#: A tracked channel and the word its posts share (synthetic, rule #1453). A
#: pipeline is retrieved by its own name, so the pipeline is named after it.
NEWS, WORD = 1900000107, "needle"
POSTS = 10
#: What the chain path retrieves without ``--limit`` (``GenerationService.generate``).
CHAIN_DEFAULT = 8
#: How a source message is rendered in the prompt: the marker that counts them.
_SOURCE = " (id:"


class _CountingProvider:
    """Answers with the number of source messages it was given, and its call's ordinal."""

    def __init__(self) -> None:
        self.sources: list[int] = []

    async def __call__(self, prompt: str = "", **_kwargs) -> str:
        self.sources.append(prompt.count(_SOURCE))
        return f"used {self.sources[-1]} source message(s), answer {len(self.sources)}"


class _Run(NamedTuple):
    exit_code: int
    stdout: str
    #: The source messages of every provider call: the generation's first.
    sources: list[int]


def _open(db_path: str) -> Database:
    db = Database(db_path, session_encryption_secret=_SECRET)
    asyncio.run(db.initialize())
    return db


def _seed(db: Database, graph: PipelineGraph | None = None) -> int:
    """A channel with ``POSTS`` stored posts, and one pipeline reading it."""
    cli_add_channel(db, channel_id=NEWS, title="Sample Channel")
    # Inside the day a `fetch_messages` node reads; the chain retrieval has no window.
    now = datetime.now(timezone.utc).replace(tzinfo=None, microsecond=0)
    for offset in range(POSTS):
        asyncio.run(
            db.insert_message(
                Message(
                    channel_id=NEWS,
                    message_id=100 + offset,
                    text=f"{WORD} post {offset}",
                    date=now - timedelta(minutes=POSTS - offset),
                )
            )
        )
    return asyncio.run(
        db.repos.content_pipelines.add(
            pipeline=ContentPipeline(
                name=WORD,
                prompt_template="Summarize: {source_messages}",
                llm_model="offline",
                pipeline_json=graph,
            ),
            source_channel_ids=[NEWS],
            targets=[],
        )
    )


def _run(db_path: str, pipeline_id: int, *options: str) -> _Run:
    """``pipeline run <id> --preview <options>`` over the production ``app``, without Telegram."""
    provider = _CountingProvider()
    registry = RuntimeProviderRegistry(env={})
    registry.register_provider("offline", provider)
    db = _open(db_path)
    try:
        with (
            patch("tg_agent.cli.runtime.init_db", AsyncMock(return_value=(AppConfig(), db))),
            patch(
                "tg_agent.services.provider_service.build_provider_service",
                AsyncMock(return_value=registry),
            ),
            # Generation needs no Telegram here: no pool is opened.
            patch("tg_agent.cli.pipeline.generation._generation_pool", AsyncMock(return_value=None)),
        ):
            result = CliRunner().invoke(app, ["pipeline", "run", str(pipeline_id), "--preview", *options])
    finally:
        asyncio.run(db.close())
    return _Run(result.exit_code, result.stdout, provider.sources)


def _context_sizes(db_path: str, pipeline_id: int) -> list[int]:
    """The citations of the pipeline's runs: one per source message each run read."""
    db = _open(db_path)
    try:
        runs = asyncio.run(db.repos.generation_runs.list_by_pipeline(pipeline_id, limit=10))
    finally:
        asyncio.run(db.close())
    return sorted(len((run.metadata or {})["citations"]) for run in runs)


def test_pipeline_run_limit_sizes_the_context_of_a_chain_pipeline(tmp_path):
    """`pipeline run <id> --limit 1` and `--limit 1000` ran the same generation."""
    db_path = str(tmp_path / "run_limit_chain.db")
    db = _open(db_path)
    pipeline_id = _seed(db)
    asyncio.run(db.close())

    default, three, one = (
        _run(db_path, pipeline_id),
        _run(db_path, pipeline_id, "--limit", "3"),
        _run(db_path, pipeline_id, "--limit", "1"),
    )

    assert (default.exit_code, three.exit_code, one.exit_code) == (0, 0, 0)
    # The retrieval took as many source messages as the option names; the chain
    # path keeps its own 8 without one.
    assert (default.sources[0], three.sources[0], one.sources[0]) == (CHAIN_DEFAULT, 3, 1)
    # The draft is the command's output: runs with different limits print different ones.
    assert "used 8 source message(s)" in default.stdout
    assert "used 3 source message(s)" in three.stdout
    assert "used 1 source message(s)" in one.stdout
    assert _context_sizes(db_path, pipeline_id) == [1, 3, CHAIN_DEFAULT]


@pytest.mark.parametrize(
    ("node_type", "node_config", "own_limit"),
    [
        pytest.param(PipelineNodeType.FETCH_MESSAGES, {"limit": 7}, 7, id="fetch_messages"),
        pytest.param(
            PipelineNodeType.RETRIEVE_CONTEXT, {"limit": 6, "method": "local"}, 6, id="retrieve_context"
        ),
    ],
)
def test_pipeline_run_limit_replaces_the_limit_of_a_graph_context_node(
    tmp_path, node_type, node_config, own_limit
):
    """A graph reads its context through a node with a ``limit`` of its own.

    Without ``--limit`` the node's own limit stands — the default changed no
    pipeline; with one, the run's limit replaces it for that run.
    """
    graph = PipelineGraph(
        nodes=[
            PipelineNode(id="src", type=PipelineNodeType.SOURCE, name="src", config={"channel_ids": [NEWS]}),
            PipelineNode(id="context", type=node_type, name="context", config=node_config),
            PipelineNode(
                id="gen",
                type=PipelineNodeType.LLM_GENERATE,
                name="gen",
                config={"prompt_template": "Write: {source_messages}"},
            ),
        ],
        edges=[
            PipelineEdge.model_validate({"from": "src", "to": "context"}),
            PipelineEdge.model_validate({"from": "context", "to": "gen"}),
        ],
    )
    db_path = str(tmp_path / "run_limit_graph.db")
    db = _open(db_path)
    pipeline_id = _seed(db, graph)
    asyncio.run(db.close())

    default, two = _run(db_path, pipeline_id), _run(db_path, pipeline_id, "--limit", "2")

    assert (default.exit_code, two.exit_code) == (0, 0)
    assert (default.sources[0], two.sources[0]) == (own_limit, 2)
    assert f"used {own_limit} source message(s)" in default.stdout
    assert "used 2 source message(s)" in two.stdout
