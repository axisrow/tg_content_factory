from __future__ import annotations

import argparse
import asyncio
import re
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
import typer

from tests.helpers import FakeCliTelethonClient, plain_terminal_text
from tg_agent.database import Database
from tg_agent.models import (
    Account,
    Channel,
    CollectionTaskType,
    ContentPipeline,
    GenerationRun,
    PipelineEdge,
    PipelineGenerationBackend,
    PipelineGraph,
    PipelineNode,
    PipelineNodeType,
    PipelinePublishMode,
    PipelineRunTaskPayload,
    PipelineTarget,
)
from tg_agent.services.publish_service import PublishResult
from tg_agent.services.task_enqueuer import TaskEnqueuer

pytestmark = pytest.mark.aiosqlite_serial

_PIPELINE_INIT_DB_TARGETS = ("tg_agent.cli.runtime.init_db", "tg_agent.cli.commands.pipeline.runtime.init_db")


def _ns(**kwargs) -> argparse.Namespace:
    defaults = {"config": "config.yaml"}
    defaults.update(kwargs)
    return argparse.Namespace(**defaults)


def _add_pipeline_prereqs(db: Database) -> None:
    asyncio.run(db.add_account(Account(phone="+100", session_string="sess")))
    asyncio.run(db.add_channel(Channel(channel_id=1001, title="Source A")))
    asyncio.run(
        db.repos.dialog_cache.replace_dialogs(
            "+100",
            [
                {
                    "channel_id": 77,
                    "title": "Target A",
                    "username": "targeta",
                    "channel_type": "channel",
                }
            ],
        )
    )


def test_pipeline_add_and_list(tmp_path, cli_init_patch, capsys):
    db_path = str(tmp_path / "cli_pipeline.db")
    db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(db.initialize())
    _add_pipeline_prereqs(db)

    with cli_init_patch(db, *_PIPELINE_INIT_DB_TARGETS):
        from tg_agent.cli.commands.pipeline import run

        run(
            _ns(
                pipeline_action="add",
                name="Digest",
                prompt_template="Summarize {source_messages}",
                source=[1001],
                target=["+100|77"],
                llm_model=None,
                image_model=None,
                publish_mode="moderated",
                generation_backend="chain",
                interval=60,
                inactive=False,
            )
        )
        added = capsys.readouterr().out
        assert "Added pipeline id=" in added
        run(_ns(pipeline_action="list"))
        legacy_output = capsys.readouterr().out

        from typer.testing import CliRunner

        from tg_agent.cli.typer_app import app

        result = CliRunner().invoke(app, ["pipeline", "list"])
        assert result.exit_code == 0, result.output
        assert result.stdout == legacy_output
        assert "Digest" in result.stdout


def test_pipeline_show_not_found(tmp_path, cli_init_patch, capsys):
    db_path = str(tmp_path / "cli_pipeline_not_found.db")
    db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(db.initialize())

    with cli_init_patch(db, *_PIPELINE_INIT_DB_TARGETS):
        from tg_agent.cli.commands.pipeline import run

        with pytest.raises(typer.Exit) as excinfo:
            run(_ns(pipeline_action="show", id=999))
        assert excinfo.value.exit_code == 1

    out = capsys.readouterr().err
    assert "not found" in out


def test_pipeline_queue_approve_reject_and_publish(tmp_path, cli_init_patch, capsys):
    db_path = str(tmp_path / "cli_pipeline_actions.db")
    db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(db.initialize())
    _add_pipeline_prereqs(db)
    pipeline_id = asyncio.run(
        db.repos.content_pipelines.add(
            pipeline=ContentPipeline(
                name="Digest",
                prompt_template="Summarize {source_messages}",
                publish_mode="moderated",
            ),
            source_channel_ids=[1001],
            targets=[
                PipelineTarget(
                    pipeline_id=0,
                    phone="+100",
                    dialog_id=77,
                    title="Target A",
                    dialog_type="channel",
                )
            ],
        )
    )
    run_id = asyncio.run(db.repos.generation_runs.create_run(pipeline_id, "prompt"))
    asyncio.run(db.repos.generation_runs.save_result(run_id, "Generated draft for CLI"))

    async def fake_init_pool(_config, _db):
        pool = MagicMock()
        pool.clients = {"+100": object()}
        pool.disconnect_all = AsyncMock()
        return MagicMock(), pool

    class FakePublishService:
        def __init__(self, db, pool):
            self.db = db
            self.pool = pool

        async def publish_run(self, run, pipeline):
            return [PublishResult(success=True, message_id=123)]

    with (
        cli_init_patch(db, *_PIPELINE_INIT_DB_TARGETS),
        patch("tg_agent.cli.commands.pipeline.runtime.init_pool", side_effect=fake_init_pool),
        patch("tg_agent.cli.commands.pipeline.PublishService", FakePublishService),
    ):
        from tg_agent.cli.commands.pipeline import run

        run(_ns(pipeline_action="queue", id=pipeline_id, limit=20))
        run(_ns(pipeline_action="approve", run_id=run_id))
        run(_ns(pipeline_action="publish", run_id=run_id))
        run(_ns(pipeline_action="reject", run_id=run_id))

    out = capsys.readouterr().out
    assert f"{run_id}" in out
    assert f"Approved run id={run_id}" in out
    assert f"Published run id={run_id} to 1 target(s)" in out
    assert f"Rejected run id={run_id}" in out

    verify_db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(verify_db.initialize())
    run_after = asyncio.run(verify_db.repos.generation_runs.get(run_id))
    asyncio.run(verify_db.close())
    assert run_after is not None
    assert run_after.moderation_status == "rejected"


def test_pipeline_publish_not_found(tmp_path, cli_init_patch, capsys):
    db_path = str(tmp_path / "cli_pipeline_publish_not_found.db")
    db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(db.initialize())

    with cli_init_patch(db, *_PIPELINE_INIT_DB_TARGETS):
        from tg_agent.cli.commands.pipeline import run

        with pytest.raises(typer.Exit) as excinfo:
            run(_ns(pipeline_action="publish", run_id=999))
        assert excinfo.value.exit_code == 1

    out = capsys.readouterr().err
    assert "Run id=999 not found" in out


def test_pipeline_generate_prints_draft_preview(tmp_path, cli_init_patch, capsys, telethon_cli_spy):
    # The account's client as telethon-cli builds it (#2285): a refused CLI stops the
    # command where the old fallback let it run on with an empty pool.
    telethon_cli_spy.default_client = FakeCliTelethonClient()
    db_path = str(tmp_path / "cli_pipeline_generate.db")
    db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(db.initialize())
    _add_pipeline_prereqs(db)
    pipeline_id = asyncio.run(
        db.repos.content_pipelines.add(
            pipeline=ContentPipeline(
                name="Digest",
                prompt_template="Summarize {source_messages}",
                publish_mode=PipelinePublishMode.MODERATED,
                generation_backend=PipelineGenerationBackend.CHAIN,
            ),
            source_channel_ids=[1001],
            targets=[
                PipelineTarget(
                    pipeline_id=0,
                    phone="+100",
                    dialog_id=77,
                    title="Target A",
                    dialog_type="channel",
                )
            ],
        )
    )

    class FakeContentGenerationService:
        def __init__(self, db, engine, agent_manager=None, **kwargs):
            self.db = db
            self.engine = engine
            self.agent_manager = agent_manager
            self.quality_service = kwargs.get("quality_service")

        async def generate(self, pipeline, model=None, max_tokens=512, temperature=0.7):
            return GenerationRun(
                id=123,
                pipeline_id=pipeline.id,
                status="completed",
                generated_text="Generated draft for CLI",
                moderation_status="pending",
            )

    with (
        cli_init_patch(db, *_PIPELINE_INIT_DB_TARGETS),
        patch("tg_agent.cli.commands.pipeline.ContentGenerationService", FakeContentGenerationService),
        patch("tg_agent.services.provider_service.RuntimeProviderRegistry.has_providers", return_value=True),
    ):
        from tg_agent.cli.commands.pipeline import run

        run(
            _ns(
                pipeline_action="generate",
                id=pipeline_id,
                model=None,
                max_tokens=512,
                temperature=0.7,
                preview=False,
            )
        )

    out = capsys.readouterr().out
    assert "Created generation run id=123" in out
    assert "--- DRAFT PREVIEW ---" in out
    assert "Generated draft for CLI" in out


def _make_simple_dag_pipeline(db: Database, name: str = "React DAG") -> int:
    return asyncio.run(
        db.repos.content_pipelines.add(
            pipeline=ContentPipeline(
                name=name,
                prompt_template=".",
                publish_mode=PipelinePublishMode.MODERATED,
                generation_backend=PipelineGenerationBackend.CHAIN,
                pipeline_json=PipelineGraph(
                    nodes=[
                        PipelineNode(
                            id="source_1",
                            type=PipelineNodeType.SOURCE,
                            name="Источник",
                            config={"channel_ids": [1001]},
                        ),
                        PipelineNode(
                            id="fetch_1",
                            type=PipelineNodeType.FETCH_MESSAGES,
                            name="Загрузка сообщений",
                            config={},
                        ),
                        PipelineNode(
                            id="react_1",
                            type=PipelineNodeType.REACT,
                            name="Реакция",
                            config={"emoji": "👍"},
                        ),
                    ],
                    edges=[
                        # Edge fields are aliased `from`/`to` (`from` is a keyword): built from
                        # their JSON shape.
                        PipelineEdge.model_validate({"from": "source_1", "to": "fetch_1"}),
                        PipelineEdge.model_validate({"from": "fetch_1", "to": "react_1"}),
                    ],
                ),
            ),
            source_channel_ids=[1001],
            targets=[],
        )
    )


def test_pipeline_filter_set_show_clear(tmp_path, cli_init_patch, capsys):
    db_path = str(tmp_path / "cli_pipeline_filter.db")
    db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(db.initialize())
    _add_pipeline_prereqs(db)
    pipeline_id = _make_simple_dag_pipeline(db)

    with cli_init_patch(db, *_PIPELINE_INIT_DB_TARGETS):
        from tg_agent.cli.commands.pipeline import run

        run(
            _ns(
                pipeline_action="filter",
                filter_action="set",
                id=pipeline_id,
                message_kinds=["service"],
                service_actions=["join"],
                media_types=[],
                sender_kinds=[],
                keywords=[],
                regex=None,
                forwarded=None,
                has_text=None,
            )
        )
        run(_ns(pipeline_action="filter", filter_action="show", id=pipeline_id))
        run(_ns(pipeline_action="filter", filter_action="clear", id=pipeline_id))

    out = capsys.readouterr().out
    assert f"Updated filter for pipeline id={pipeline_id}" in out
    assert "service_actions=join" in out
    assert f"Cleared filter for pipeline id={pipeline_id}" in out

    verify_db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(verify_db.initialize())
    stored = asyncio.run(verify_db.repos.content_pipelines.get_by_id(pipeline_id))
    asyncio.run(verify_db.close())
    assert stored is not None
    assert stored.pipeline_json is not None
    node_ids = {node.id for node in stored.pipeline_json.nodes}
    assert "filter_1" not in node_ids
    edge_pairs = {(edge.from_node, edge.to_node) for edge in stored.pipeline_json.edges}
    assert ("fetch_1", "react_1") in edge_pairs


def test_pipeline_show_includes_filter_summary(tmp_path, cli_init_patch, capsys):
    db_path = str(tmp_path / "cli_pipeline_show_filter.db")
    db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(db.initialize())
    _add_pipeline_prereqs(db)
    pipeline_id = _make_simple_dag_pipeline(db, name="Show Filter")

    with cli_init_patch(db, *_PIPELINE_INIT_DB_TARGETS):
        from tg_agent.cli.commands.pipeline import run

        run(
            _ns(
                pipeline_action="filter",
                filter_action="set",
                id=pipeline_id,
                message_kinds=["service"],
                service_actions=["join"],
                media_types=[],
                sender_kinds=[],
                keywords=[],
                regex=None,
                forwarded=None,
                has_text=None,
            )
        )
        run(_ns(pipeline_action="show", id=pipeline_id))

    out = capsys.readouterr().out
    assert "name=Show Filter" in out
    assert "filter:" in out
    assert "service_actions=join" in out


def test_pipeline_generate_wires_agent_manager_for_deep_agents(tmp_path, cli_init_patch, capsys, telethon_cli_spy):
    # The account's client as telethon-cli builds it (#2285): a refused CLI stops the
    # command where the old fallback let it run on with an empty pool.
    telethon_cli_spy.default_client = FakeCliTelethonClient()
    db_path = str(tmp_path / "cli_pipeline_generate_deep_agents.db")
    db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(db.initialize())
    _add_pipeline_prereqs(db)
    pipeline_id = asyncio.run(
        db.repos.content_pipelines.add(
            pipeline=ContentPipeline(
                name="Digest",
                prompt_template="Summarize {source_messages}",
                publish_mode=PipelinePublishMode.MODERATED,
                generation_backend=PipelineGenerationBackend.DEEP_AGENTS,
            ),
            source_channel_ids=[1001],
            targets=[
                PipelineTarget(
                    pipeline_id=0,
                    phone="+100",
                    dialog_id=77,
                    title="Target A",
                    dialog_type="channel",
                )
            ],
        )
    )

    captured = {}

    class FakeAgentManager:
        def __init__(self, db, config, client_pool=None):
            captured["db"] = db
            captured["config"] = config
            captured["client_pool"] = client_pool

    class FakeContentGenerationService:
        def __init__(self, db, engine, agent_manager=None, **kwargs):
            captured["agent_manager"] = agent_manager
            captured["quality_service"] = kwargs.get("quality_service")

        async def generate(self, pipeline, model=None, max_tokens=512, temperature=0.7):
            return GenerationRun(
                id=124,
                pipeline_id=pipeline.id,
                status="completed",
                generated_text="Generated draft with agent",
                moderation_status="pending",
            )

    with (
        cli_init_patch(db, *_PIPELINE_INIT_DB_TARGETS),
        patch("tg_agent.agent.manager.AgentManager", FakeAgentManager),
        patch("tg_agent.cli.commands.pipeline.ContentGenerationService", FakeContentGenerationService),
        patch("tg_agent.services.provider_service.RuntimeProviderRegistry.has_providers", return_value=True),
    ):
        from tg_agent.cli.commands.pipeline import run

        run(
            _ns(
                pipeline_action="generate",
                id=pipeline_id,
                model=None,
                max_tokens=512,
                temperature=0.7,
                preview=False,
            )
        )

    assert captured["agent_manager"] is not None
    assert captured["client_pool"] is not None
    assert captured["quality_service"] is not None
    out = capsys.readouterr().out
    assert "Created generation run id=124" in out


def test_pipeline_runs_and_run_show(tmp_path, cli_init_patch, capsys):
    db_path = str(tmp_path / "cli_pipeline_runs.db")
    db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(db.initialize())
    _add_pipeline_prereqs(db)
    pipeline_id = asyncio.run(
        db.repos.content_pipelines.add(
            pipeline=ContentPipeline(
                name="Digest",
                prompt_template="Summarize {source_messages}",
                publish_mode=PipelinePublishMode.MODERATED,
            ),
            source_channel_ids=[1001],
            targets=[
                PipelineTarget(
                    pipeline_id=0,
                    phone="+100",
                    dialog_id=77,
                    title="Target A",
                    dialog_type="channel",
                )
            ],
        )
    )
    run_id = asyncio.run(db.repos.generation_runs.create_run(pipeline_id, "prompt"))
    asyncio.run(db.repos.generation_runs.save_result(run_id, "Generated draft for CLI"))

    with cli_init_patch(db, *_PIPELINE_INIT_DB_TARGETS):
        from tg_agent.cli.commands.pipeline import run

        run(_ns(pipeline_action="runs", id=pipeline_id, limit=20, status=None))
        run(_ns(pipeline_action="run-show", run_id=run_id))

    out = capsys.readouterr().out
    assert f"{run_id}" in out
    assert "completed" in out
    assert "--- GENERATED TEXT ---" in out
    assert "Generated draft for CLI" in out


def test_pipeline_show_found(tmp_path, cli_init_patch, capsys):
    """Test show action with existing pipeline."""
    db_path = str(tmp_path / "cli_pipeline_show.db")
    db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(db.initialize())
    _add_pipeline_prereqs(db)
    pipeline_id = asyncio.run(
        db.repos.content_pipelines.add(
            pipeline=ContentPipeline(
                name="Show Pipeline",
                prompt_template="Test {context}",
                publish_mode=PipelinePublishMode.MODERATED,
                generation_backend=PipelineGenerationBackend.CHAIN,
                generate_interval_minutes=30,
                is_active=True,
                llm_model="gpt-4",
            ),
            source_channel_ids=[1001],
            targets=[
                PipelineTarget(
                    pipeline_id=0,
                    phone="+100",
                    dialog_id=77,
                    title="Target Channel",
                    dialog_type="channel",
                )
            ],
        )
    )

    with cli_init_patch(db, *_PIPELINE_INIT_DB_TARGETS):
        from tg_agent.cli.commands.pipeline import run

        run(_ns(pipeline_action="show", id=pipeline_id))

    out = capsys.readouterr().out
    assert f"id={pipeline_id}" in out
    assert "name=Show Pipeline" in out
    assert "backend=chain" in out
    assert "publish_mode=moderated" in out


def test_pipeline_edit_found(tmp_path, cli_init_patch, capsys):
    """Test edit action with existing pipeline."""
    db_path = str(tmp_path / "cli_pipeline_edit.db")
    db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(db.initialize())
    _add_pipeline_prereqs(db)
    pipeline_id = asyncio.run(
        db.repos.content_pipelines.add(
            pipeline=ContentPipeline(
                name="Original Name",
                prompt_template="Original prompt",
                publish_mode=PipelinePublishMode.MODERATED,
            ),
            source_channel_ids=[1001],
            targets=[
                PipelineTarget(
                    pipeline_id=0,
                    phone="+100",
                    dialog_id=77,
                    title="Target",
                    dialog_type="channel",
                )
            ],
        )
    )

    with cli_init_patch(db, *_PIPELINE_INIT_DB_TARGETS):
        from tg_agent.cli.commands.pipeline import run

        run(
            _ns(
                pipeline_action="edit",
                id=pipeline_id,
                name="Edited Name",
                prompt_template="Edited prompt",
                source=None,
                target=None,
                llm_model=None,
                image_model=None,
                publish_mode=None,
                generation_backend=None,
                interval=None,
                active=None,
            )
        )

    out = capsys.readouterr().out
    assert f"Updated pipeline id={pipeline_id}" in out


def test_pipeline_edit_not_found(tmp_path, cli_init_patch, capsys):
    """Test edit action with non-existent pipeline."""
    db_path = str(tmp_path / "cli_pipeline_edit_nf.db")
    db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(db.initialize())

    with cli_init_patch(db, *_PIPELINE_INIT_DB_TARGETS):
        from tg_agent.cli.commands.pipeline import run

        with pytest.raises(typer.Exit) as excinfo:
            run(
                _ns(
                    pipeline_action="edit",
                    id=999,
                    name="Name",
                    prompt_template="prompt",
                    source=None,
                    target=None,
                    llm_model=None,
                    image_model=None,
                    publish_mode=None,
                    generation_backend=None,
                    interval=None,
                    active=None,
                )
            )

    # A missing target is a failure: exit 1, the reason on stderr (#1933).
    assert excinfo.value.exit_code == 1
    assert "not found" in capsys.readouterr().err


def test_pipeline_toggle_found(tmp_path, cli_init_patch, capsys):
    """Test toggle action with existing pipeline."""
    db_path = str(tmp_path / "cli_pipeline_toggle.db")
    db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(db.initialize())
    _add_pipeline_prereqs(db)
    pipeline_id = asyncio.run(
        db.repos.content_pipelines.add(
            pipeline=ContentPipeline(
                name="Toggle Pipeline",
                prompt_template="Test",
                publish_mode=PipelinePublishMode.MODERATED,
                is_active=True,
            ),
            source_channel_ids=[1001],
            targets=[
                PipelineTarget(
                    pipeline_id=0,
                    phone="+100",
                    dialog_id=77,
                    title="Target",
                    dialog_type="channel",
                )
            ],
        )
    )

    with cli_init_patch(db, *_PIPELINE_INIT_DB_TARGETS):
        from tg_agent.cli.commands.pipeline import run

        run(_ns(pipeline_action="toggle", id=pipeline_id))

    out = capsys.readouterr().out
    assert f"Toggled pipeline id={pipeline_id}" in out


def test_pipeline_toggle_not_found(tmp_path, cli_init_patch, capsys):
    """Test toggle action with non-existent pipeline."""
    db_path = str(tmp_path / "cli_pipeline_toggle_nf.db")
    db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(db.initialize())

    with cli_init_patch(db, *_PIPELINE_INIT_DB_TARGETS):
        from tg_agent.cli.commands.pipeline import run

        with pytest.raises(typer.Exit) as excinfo:
            run(_ns(pipeline_action="toggle", id=999))

    assert excinfo.value.exit_code == 1
    assert "not found" in capsys.readouterr().err


def test_pipeline_delete(tmp_path, cli_init_patch, capsys):
    """Test delete action."""
    db_path = str(tmp_path / "cli_pipeline_delete.db")
    db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(db.initialize())
    _add_pipeline_prereqs(db)
    pipeline_id = asyncio.run(
        db.repos.content_pipelines.add(
            pipeline=ContentPipeline(
                name="Delete Pipeline",
                prompt_template="Test",
                publish_mode=PipelinePublishMode.MODERATED,
            ),
            source_channel_ids=[1001],
            targets=[
                PipelineTarget(
                    pipeline_id=0,
                    phone="+100",
                    dialog_id=77,
                    title="Target",
                    dialog_type="channel",
                )
            ],
        )
    )

    with cli_init_patch(db, *_PIPELINE_INIT_DB_TARGETS):
        from tg_agent.cli.commands.pipeline import run

        run(_ns(pipeline_action="delete", id=pipeline_id))

    out = capsys.readouterr().out
    assert f"Deleted pipeline id={pipeline_id}" in out


def test_pipeline_run_with_preview(tmp_path, cli_init_patch, capsys, telethon_cli_spy):
    """Test run action with preview flag.

    Since the CLI `run` now flows through ContentGenerationService →
    _run_generation (RAG for pipelines without pipeline_json), we patch
    _run_generation directly to return a deterministic payload.
    """
    # The account's client as telethon-cli builds it (#2285): a refused CLI stops the
    # command where the old fallback let it run on with an empty pool.
    telethon_cli_spy.default_client = FakeCliTelethonClient()
    db_path = str(tmp_path / "cli_pipeline_run_preview.db")
    db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(db.initialize())
    _add_pipeline_prereqs(db)
    pipeline_id = asyncio.run(
        db.repos.content_pipelines.add(
            pipeline=ContentPipeline(
                name="Run Pipeline",
                prompt_template="Summarize {context}",
                publish_mode=PipelinePublishMode.MODERATED,
                llm_model="gpt-4",
            ),
            source_channel_ids=[1001],
            targets=[
                PipelineTarget(
                    pipeline_id=0,
                    phone="+100",
                    dialog_id=77,
                    title="Target",
                    dialog_type="channel",
                )
            ],
        )
    )

    async def fake_run_generation(
        self, pipeline, model, max_tokens, temperature, since_hours=24.0, **kwargs
    ):
        # **kwargs absorbs optional keyword args the production signature may add
        # (e.g. run_id/dry_run for the #1117 image-reuse guard) without breaking.
        return {
            "generated_text": "Preview content here",
            "citations": [{"id": 1}],
            "publish_mode": None,
            "result_kind": "generated_items",
            "result_count": 1,
        }

    with (
        cli_init_patch(db, *_PIPELINE_INIT_DB_TARGETS),
        patch(
            "tg_agent.services.content_generation_service.ContentGenerationService._run_generation",
            fake_run_generation,
        ),
        patch("tg_agent.services.provider_service.RuntimeProviderRegistry.has_providers", return_value=True),
    ):
        from tg_agent.cli.commands.pipeline import run

        run(
            _ns(
                pipeline_action="run",
                id=pipeline_id,
                limit=10,
                max_tokens=256,
                temperature=0.7,
                preview=True,
                publish=False,
            )
        )

    out = capsys.readouterr().out
    assert "Generation completed" in out
    assert "--- DRAFT PREVIEW ---" in out
    assert "Preview content here" in out


def test_pipeline_run_next_to_live_daemon_runs_on_its_relay(
    tmp_path, cli_init_patch, capsys, monkeypatch
):
    """With a live daemon, ``pipeline run`` gets a pool on the daemon's relay (#1868).

    Telegram-side nodes therefore work next to the daemon too; the pool never
    opens a connection of its own.
    """
    db_path = str(tmp_path / "cli_pipeline_run_daemon.db")
    db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(db.initialize())
    _add_pipeline_prereqs(db)
    pipeline_id = asyncio.run(
        db.repos.content_pipelines.add(
            pipeline=ContentPipeline(
                name="Daemon Pipeline",
                prompt_template="Summarize {context}",
                publish_mode=PipelinePublishMode.MODERATED,
                llm_model="gpt-4",
            ),
            source_channel_ids=[1001],
            targets=[],
        )
    )
    seen_pools: list[object] = []

    async def fake_run_generation(
        self, pipeline, model, max_tokens, temperature, since_hours=24.0, **kwargs
    ):
        seen_pools.append(self._client_pool)
        return {
            "generated_text": "Daemon-side draft",
            "citations": [],
            "publish_mode": None,
            "result_kind": "generated_items",
            "result_count": 1,
        }

    relay = object()
    monkeypatch.setattr("tg_agent.cli.runtime._daemon_relay", AsyncMock(return_value=relay))
    pool = MagicMock()
    pool.initialize = AsyncMock()
    pool.disconnect_all = AsyncMock()
    with (
        cli_init_patch(db, *_PIPELINE_INIT_DB_TARGETS),
        patch(
            "tg_agent.services.content_generation_service.ContentGenerationService._run_generation",
            fake_run_generation,
        ),
        patch("tg_agent.services.provider_service.RuntimeProviderRegistry.has_providers", return_value=True),
        patch("tg_agent.cli.runtime.ClientPool", return_value=pool) as pool_cls,
    ):
        from tg_agent.cli.commands.pipeline import run

        run(
            _ns(
                pipeline_action="run",
                id=pipeline_id,
                limit=10,
                max_tokens=256,
                temperature=0.7,
                preview=False,
                publish=False,
            )
        )

    assert pool_cls.call_args.kwargs["relay"] is relay
    assert seen_pools == [pool]
    captured = capsys.readouterr()
    assert "Generation completed" in captured.out


def test_pipeline_run_not_found(tmp_path, cli_init_patch, capsys):
    """Test run action with non-existent pipeline."""
    db_path = str(tmp_path / "cli_pipeline_run_nf.db")
    db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(db.initialize())

    with cli_init_patch(db, *_PIPELINE_INIT_DB_TARGETS):
        from tg_agent.cli.commands.pipeline import run

        with pytest.raises(typer.Exit) as excinfo:
            run(
                _ns(
                    pipeline_action="run", id=999, limit=10, max_tokens=256, temperature=0.7,
                    preview=False, publish=False,
                )
            )
        assert excinfo.value.exit_code == 1

    out = capsys.readouterr().err
    assert "not found" in out


def test_pipeline_runs_with_status_filter(tmp_path, cli_init_patch, capsys):
    """Test runs action with status filter."""
    db_path = str(tmp_path / "cli_pipeline_runs_filter.db")
    db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(db.initialize())
    _add_pipeline_prereqs(db)
    pipeline_id = asyncio.run(
        db.repos.content_pipelines.add(
            pipeline=ContentPipeline(
                name="Runs Filter Pipeline",
                prompt_template="Test",
                publish_mode=PipelinePublishMode.MODERATED,
            ),
            source_channel_ids=[1001],
            targets=[
                PipelineTarget(
                    pipeline_id=0,
                    phone="+100",
                    dialog_id=77,
                    title="Target",
                    dialog_type="channel",
                )
            ],
        )
    )
    run_id = asyncio.run(db.repos.generation_runs.create_run(pipeline_id, "prompt"))
    asyncio.run(db.repos.generation_runs.save_result(run_id, "Test output"))

    with cli_init_patch(db, *_PIPELINE_INIT_DB_TARGETS):
        from tg_agent.cli.commands.pipeline import run

        run(_ns(pipeline_action="runs", id=pipeline_id, limit=20, status="completed"))

    out = capsys.readouterr().out
    assert f"{run_id}" in out
    assert "completed" in out


def test_pipeline_runs_not_found(tmp_path, cli_init_patch, capsys):
    """Test runs action with non-existent pipeline."""
    db_path = str(tmp_path / "cli_pipeline_runs_nf.db")
    db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(db.initialize())

    with cli_init_patch(db, *_PIPELINE_INIT_DB_TARGETS):
        from tg_agent.cli.commands.pipeline import run

        with pytest.raises(typer.Exit) as excinfo:
            run(_ns(pipeline_action="runs", id=999, limit=20, status=None))
        assert excinfo.value.exit_code == 1

    out = capsys.readouterr().err
    assert "not found" in out


def test_pipeline_queue_empty(tmp_path, cli_init_patch, capsys):
    """Test queue action when no pending runs."""
    db_path = str(tmp_path / "cli_pipeline_queue_empty.db")
    db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(db.initialize())
    _add_pipeline_prereqs(db)
    pipeline_id = asyncio.run(
        db.repos.content_pipelines.add(
            pipeline=ContentPipeline(
                name="Queue Empty Pipeline",
                prompt_template="Test",
                publish_mode=PipelinePublishMode.MODERATED,
            ),
            source_channel_ids=[1001],
            targets=[
                PipelineTarget(
                    pipeline_id=0,
                    phone="+100",
                    dialog_id=77,
                    title="Target",
                    dialog_type="channel",
                )
            ],
        )
    )

    with cli_init_patch(db, *_PIPELINE_INIT_DB_TARGETS):
        from tg_agent.cli.commands.pipeline import run

        run(_ns(pipeline_action="queue", id=pipeline_id, limit=20))

    out = capsys.readouterr().out
    assert "No pending moderation runs" in out


def test_pipeline_queue_not_found(tmp_path, cli_init_patch, capsys):
    """Test queue action with non-existent pipeline."""
    db_path = str(tmp_path / "cli_pipeline_queue_nf.db")
    db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(db.initialize())

    with cli_init_patch(db, *_PIPELINE_INIT_DB_TARGETS):
        from tg_agent.cli.commands.pipeline import run

        with pytest.raises(typer.Exit) as excinfo:
            run(_ns(pipeline_action="queue", id=999, limit=20))
        assert excinfo.value.exit_code == 1

    out = capsys.readouterr().err
    assert "not found" in out


def test_pipeline_publish_no_clients(tmp_path, cli_init_patch, capsys):
    """Test publish action when no Telegram clients available."""
    db_path = str(tmp_path / "cli_pipeline_publish_no_clients.db")
    db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(db.initialize())
    _add_pipeline_prereqs(db)
    pipeline_id = asyncio.run(
        db.repos.content_pipelines.add(
            pipeline=ContentPipeline(
                name="Publish Pipeline",
                prompt_template="Test",
                publish_mode=PipelinePublishMode.MODERATED,
            ),
            source_channel_ids=[1001],
            targets=[
                PipelineTarget(
                    pipeline_id=0,
                    phone="+100",
                    dialog_id=77,
                    title="Target",
                    dialog_type="channel",
                )
            ],
        )
    )
    run_id = asyncio.run(db.repos.generation_runs.create_run(pipeline_id, "prompt"))
    asyncio.run(db.repos.generation_runs.save_result(run_id, "Generated text"))

    async def fake_init_pool(_config, _db):
        pool = MagicMock()
        pool.clients = {}  # No clients available
        pool.disconnect_all = AsyncMock()
        return MagicMock(), pool

    with (
        cli_init_patch(db, *_PIPELINE_INIT_DB_TARGETS),
        patch("tg_agent.cli.commands.pipeline.runtime.init_pool", side_effect=fake_init_pool),
    ):
        from tg_agent.cli.commands.pipeline import run

        with pytest.raises(typer.Exit) as excinfo:
            run(_ns(pipeline_action="publish", run_id=run_id))
        assert excinfo.value.exit_code == 1

    out = capsys.readouterr().err
    assert "Нет доступных аккаунтов" in out


def test_pipeline_run_show_not_found(tmp_path, cli_init_patch, capsys):
    """Test run-show action with non-existent run."""
    db_path = str(tmp_path / "cli_pipeline_runshow_nf.db")
    db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(db.initialize())

    with cli_init_patch(db, *_PIPELINE_INIT_DB_TARGETS):
        from tg_agent.cli.commands.pipeline import run

        with pytest.raises(typer.Exit) as excinfo:
            run(_ns(pipeline_action="run-show", run_id=999))
        assert excinfo.value.exit_code == 1

    out = capsys.readouterr().err
    assert "not found" in out


def test_pipeline_run_show_prints_result_semantics(tmp_path, cli_init_patch, capsys):
    db_path = str(tmp_path / "cli_pipeline_runshow_result.db")
    db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(db.initialize())
    _add_pipeline_prereqs(db)
    import tg_agent.cli.runtime  # noqa: F401

    pipeline_id = asyncio.run(
        db.repos.content_pipelines.add(
            pipeline=ContentPipeline(
                name="Reaction Pipeline",
                prompt_template=".",
                pipeline_json=PipelineGraph(
                    nodes=[PipelineNode(id="react", type=PipelineNodeType.REACT, name="React", config={})],
                    edges=[],
                ),
                publish_mode=PipelinePublishMode.MODERATED,
            ),
            source_channel_ids=[1001],
            targets=[],
        )
    )
    run_id = asyncio.run(db.repos.generation_runs.create_run(pipeline_id, "."))
    asyncio.run(
        db.repos.generation_runs.save_result(
            run_id,
            "",
            {
                "result_kind": "processed_messages",
                "result_count": 4,
                "action_counts": {"react": 4},
            },
        )
    )

    with cli_init_patch(db, *_PIPELINE_INIT_DB_TARGETS):
        from tg_agent.cli.commands.pipeline import run

        run(_ns(pipeline_action="run-show", run_id=run_id))

    out = capsys.readouterr().out
    assert "result_kind=processed_messages" in out
    assert "result_count=4" in out


def test_pipeline_runs_prints_result_columns(tmp_path, cli_init_patch, capsys):
    db_path = str(tmp_path / "cli_pipeline_runs_result.db")
    db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(db.initialize())
    _add_pipeline_prereqs(db)
    pipeline_id = asyncio.run(
        db.repos.content_pipelines.add(
            pipeline=ContentPipeline(
                name="Runs Result Pipeline",
                prompt_template=".",
                publish_mode=PipelinePublishMode.MODERATED,
            ),
            source_channel_ids=[1001],
            targets=[],
        )
    )
    run_id = asyncio.run(db.repos.generation_runs.create_run(pipeline_id, "prompt"))
    asyncio.run(
        db.repos.generation_runs.save_result(
            run_id,
            "",
            {"result_kind": "processed_messages", "result_count": 2},
        )
    )

    with cli_init_patch(db, *_PIPELINE_INIT_DB_TARGETS):
        from tg_agent.cli.commands.pipeline import run

        run(_ns(pipeline_action="runs", id=pipeline_id, limit=20, status=None))

    out = capsys.readouterr().out
    assert "Result" in out
    assert "processed_messages" in out
    assert "2" in out


def test_pipeline_approve_not_found(tmp_path, cli_init_patch, capsys):
    """Test approve action with non-existent run."""
    db_path = str(tmp_path / "cli_pipeline_approve_nf.db")
    db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(db.initialize())

    with cli_init_patch(db, *_PIPELINE_INIT_DB_TARGETS):
        from tg_agent.cli.commands.pipeline import run

        with pytest.raises(typer.Exit) as excinfo:
            run(_ns(pipeline_action="approve", run_id=999))
        assert excinfo.value.exit_code == 1

    out = capsys.readouterr().err
    assert "not found" in out


def test_pipeline_reject_not_found(tmp_path, cli_init_patch, capsys):
    """Test reject action with non-existent run."""
    db_path = str(tmp_path / "cli_pipeline_reject_nf.db")
    db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(db.initialize())

    with cli_init_patch(db, *_PIPELINE_INIT_DB_TARGETS):
        from tg_agent.cli.commands.pipeline import run

        with pytest.raises(typer.Exit) as excinfo:
            run(_ns(pipeline_action="reject", run_id=999))
        assert excinfo.value.exit_code == 1

    out = capsys.readouterr().err
    assert "not found" in out


def test_pipeline_generate_not_found(tmp_path, cli_init_patch, capsys):
    """Test generate action with non-existent pipeline."""
    db_path = str(tmp_path / "cli_pipeline_generate_nf.db")
    db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(db.initialize())

    with cli_init_patch(db, *_PIPELINE_INIT_DB_TARGETS):
        from tg_agent.cli.commands.pipeline import run

        with pytest.raises(typer.Exit) as excinfo:
            run(_ns(pipeline_action="generate", id=999, model=None, max_tokens=256, temperature=0.7))
        assert excinfo.value.exit_code == 1

    out = capsys.readouterr().err
    assert "not found" in out


def test_pipeline_generate_exception(tmp_path, cli_init_patch, capsys, telethon_cli_spy):
    """Test generate action handles exception."""
    # The account's client as telethon-cli builds it (#2285): a refused CLI stops the
    # command where the old fallback let it run on with an empty pool.
    telethon_cli_spy.default_client = FakeCliTelethonClient()
    db_path = str(tmp_path / "cli_pipeline_generate_exc.db")
    db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(db.initialize())
    _add_pipeline_prereqs(db)
    pipeline_id = asyncio.run(
        db.repos.content_pipelines.add(
            pipeline=ContentPipeline(
                name="Generate Exc Pipeline",
                prompt_template="Test",
                publish_mode=PipelinePublishMode.MODERATED,
            ),
            source_channel_ids=[1001],
            targets=[
                PipelineTarget(
                    pipeline_id=0,
                    phone="+100",
                    dialog_id=77,
                    title="Target",
                    dialog_type="channel",
                )
            ],
        )
    )

    class FakeContentGenerationService:
        def __init__(self, *args, **kwargs):
            pass

        async def generate(self, **kwargs):
            raise RuntimeError("Generation failed")

    with (
        cli_init_patch(db, *_PIPELINE_INIT_DB_TARGETS),
        patch("tg_agent.cli.commands.pipeline.ContentGenerationService", FakeContentGenerationService),
        patch("tg_agent.services.provider_service.RuntimeProviderRegistry.has_providers", return_value=True),
    ):
        from tg_agent.cli.commands.pipeline import run

        # A failed generation is a failure of the command (#1952).
        with pytest.raises(typer.Exit) as excinfo:
            run(_ns(pipeline_action="generate", id=pipeline_id, model=None, max_tokens=256, temperature=0.7))
    assert excinfo.value.exit_code == 1
    assert "Generation failed" in capsys.readouterr().err


def test_pipeline_list_empty(tmp_path, cli_init_patch, capsys):
    """Test list action when no pipelines exist."""
    db_path = str(tmp_path / "cli_pipeline_list_empty.db")
    db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(db.initialize())

    with cli_init_patch(db, *_PIPELINE_INIT_DB_TARGETS):
        from tg_agent.cli.commands.pipeline import run

        run(_ns(pipeline_action="list"))

    out = capsys.readouterr().out
    assert "No pipelines found" in out


# ---------------------------------------------------------------------------
# DAG mode tests (issue #426)
# ---------------------------------------------------------------------------


def test_pipeline_add_dag_with_node(tmp_path, cli_init_patch, capsys):
    """DAG mode: pipeline add with --node creates a DAG pipeline."""
    db_path = str(tmp_path / "cli_pipeline_dag_add.db")
    db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(db.initialize())
    _add_pipeline_prereqs(db)

    with cli_init_patch(db, *_PIPELINE_INIT_DB_TARGETS):
        from tg_agent.cli.commands.pipeline import run

        run(
            _ns(
                pipeline_action="add",
                name="React Pipeline",
                prompt_template=None,
                source=[1001],
                target=["+100|77"],
                llm_model=None,
                image_model=None,
                publish_mode="moderated",
                generation_backend="chain",
                interval=60,
                inactive=False,
                node_specs=["react:emoji=heart"],
                edge=None,
                node_configs=None,
            )
        )

    out = capsys.readouterr().out
    assert "Added pipeline id=" in out
    assert "React Pipeline" in out

    # Verify graph was stored
    verify_db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(verify_db.initialize())
    pipelines = asyncio.run(verify_db.repos.content_pipelines.get_all())
    asyncio.run(verify_db.close())
    assert len(pipelines) == 1
    p = pipelines[0]
    assert p.pipeline_json is not None
    types = [n.type.value for n in p.pipeline_json.nodes]
    assert "source" in types
    assert "fetch_messages" in types
    assert "react" in types
    assert "publish" in types


def test_pipeline_add_dag_invalid_spec(tmp_path, cli_init_patch, capsys):
    """DAG mode: invalid node spec prints error."""
    db_path = str(tmp_path / "cli_pipeline_dag_invalid.db")
    db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(db.initialize())

    with cli_init_patch(db, *_PIPELINE_INIT_DB_TARGETS):
        from tg_agent.cli.commands.pipeline import run

        with pytest.raises(typer.Exit) as excinfo:
            run(
                _ns(
                    pipeline_action="add",
                    name="Bad",
                    prompt_template=None,
                    source=[1001],
                    target=None,
                    llm_model=None,
                    image_model=None,
                    publish_mode="moderated",
                    generation_backend="chain",
                    interval=60,
                    inactive=False,
                    node_specs=["nonexistent_type:x=1"],
                    edge=None,
                    node_configs=None,
                )
            )
        assert excinfo.value.exit_code == 1

    out = capsys.readouterr().err
    assert "Invalid node spec" in out


def test_pipeline_add_legacy_requires_prompt_template(tmp_path, cli_init_patch, capsys):
    """Legacy mode without --prompt-template prints error."""
    db_path = str(tmp_path / "cli_pipeline_legacy_no_prompt.db")
    db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(db.initialize())

    with cli_init_patch(db, *_PIPELINE_INIT_DB_TARGETS):
        from tg_agent.cli.commands.pipeline import run

        with pytest.raises(typer.Exit) as excinfo:
            run(
                _ns(
                    pipeline_action="add",
                    name="NoPrompt",
                    prompt_template=None,
                    source=[1001],
                    target=["+100|77"],
                    llm_model=None,
                    image_model=None,
                    publish_mode="moderated",
                    generation_backend="chain",
                    interval=60,
                    inactive=False,
                    node_specs=None,
                    edge=None,
                    node_configs=None,
                )
            )
        assert excinfo.value.exit_code == 1

    out = capsys.readouterr().err
    assert "--prompt-template is required" in out


def test_pipeline_add_dag_with_edges(tmp_path, cli_init_patch, capsys):
    """DAG mode: --edge adds explicit edges on top of linear chain."""
    db_path = str(tmp_path / "cli_pipeline_dag_edges.db")
    db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(db.initialize())
    _add_pipeline_prereqs(db)

    with cli_init_patch(db, *_PIPELINE_INIT_DB_TARGETS):
        from tg_agent.cli.commands.pipeline import run

        run(
            _ns(
                pipeline_action="add",
                name="EdgeTest",
                prompt_template=None,
                source=[1001],
                target=["+100|77"],
                llm_model=None,
                image_model=None,
                publish_mode="moderated",
                generation_backend="chain",
                interval=60,
                inactive=False,
                node_specs=["delay:id=a", "delay:id=b", "delay:id=c"],
                edge=["a->c"],
                node_configs=None,
            )
        )

    out = capsys.readouterr().out
    assert "Added pipeline id=" in out

    verify_db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(verify_db.initialize())
    pipelines = asyncio.run(verify_db.repos.content_pipelines.get_all())
    asyncio.run(verify_db.close())
    p = pipelines[0]
    edge_set = {(e.from_node, e.to_node) for e in p.pipeline_json.edges}
    assert ("a", "c") in edge_set


def test_pipeline_graph_cmd(tmp_path, cli_init_patch, capsys):
    """pipeline graph shows ASCII visualization."""
    db_path = str(tmp_path / "cli_pipeline_graph_cmd.db")
    db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(db.initialize())
    _add_pipeline_prereqs(db)

    from tg_agent.models import PipelineEdge, PipelineGraph, PipelineNode, PipelineNodeType

    pid = asyncio.run(
        db.repos.content_pipelines.add(
            pipeline=ContentPipeline(
                name="GraphTest",
                prompt_template=".",
                publish_mode="moderated",
            ),
            source_channel_ids=[1001],
            targets=[],
        )
    )
    graph = PipelineGraph(
        nodes=[
            PipelineNode(id="s", type=PipelineNodeType.SOURCE, name="src"),
            PipelineNode(id="f", type=PipelineNodeType.FETCH_MESSAGES, name="fetch"),
        ],
        edges=[PipelineEdge.model_validate({"from": "s", "to": "f"})],
    )
    asyncio.run(db.repos.content_pipelines.set_pipeline_json(pid, graph))

    with cli_init_patch(db, *_PIPELINE_INIT_DB_TARGETS):
        from tg_agent.cli.commands.pipeline import run

        run(_ns(pipeline_action="graph", id=pid))

    out = capsys.readouterr().out
    assert "source" in out
    assert "fetch_messages" in out


def test_pipeline_graph_legacy_pipeline(tmp_path, cli_init_patch, capsys):
    """pipeline graph on legacy pipeline shows 'has no graph' message."""
    db_path = str(tmp_path / "cli_pipeline_graph_legacy.db")
    db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(db.initialize())
    _add_pipeline_prereqs(db)
    pipeline_id = asyncio.run(
        db.repos.content_pipelines.add(
            pipeline=ContentPipeline(
                name="Legacy",
                prompt_template="Test",
                publish_mode="moderated",
            ),
            source_channel_ids=[1001],
            targets=[
                PipelineTarget(
                    pipeline_id=0, phone="+100", dialog_id=77, title="T", dialog_type="channel"
                )
            ],
        )
    )

    with cli_init_patch(db, *_PIPELINE_INIT_DB_TARGETS):
        from tg_agent.cli.commands.pipeline import run

        run(_ns(pipeline_action="graph", id=pipeline_id))

    out = capsys.readouterr().out
    assert "has no graph" in out


def test_pipeline_node_add(tmp_path, cli_init_patch, capsys):
    """pipeline node add adds a node to existing graph."""
    db_path = str(tmp_path / "cli_pipeline_node_add.db")
    db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(db.initialize())
    _add_pipeline_prereqs(db)

    from tg_agent.models import PipelineGraph, PipelineNode, PipelineNodeType

    pid = asyncio.run(
        db.repos.content_pipelines.add(
            pipeline=ContentPipeline(name="NodeAdd", prompt_template=".", publish_mode="moderated"),
            source_channel_ids=[1001],
            targets=[],
        )
    )
    graph = PipelineGraph(
        nodes=[PipelineNode(id="src", type=PipelineNodeType.SOURCE, name="src")],
        edges=[],
    )
    asyncio.run(db.repos.content_pipelines.set_pipeline_json(pid, graph))

    with cli_init_patch(db, *_PIPELINE_INIT_DB_TARGETS):
        from tg_agent.cli.commands.pipeline import run

        run(_ns(pipeline_action="node", node_action="add", pipeline_id=pid, node_spec="delay:min_seconds=1"))

    out = capsys.readouterr().out
    assert "Added node" in out

    verify_db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(verify_db.initialize())
    p = asyncio.run(verify_db.repos.content_pipelines.get_by_id(pid))
    asyncio.run(verify_db.close())
    assert len(p.pipeline_json.nodes) == 2


def test_pipeline_node_remove(tmp_path, cli_init_patch, capsys):
    """pipeline node remove removes a node and its edges."""
    db_path = str(tmp_path / "cli_pipeline_node_rm.db")
    db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(db.initialize())

    from tg_agent.models import PipelineEdge, PipelineGraph, PipelineNode, PipelineNodeType

    pid = asyncio.run(
        db.repos.content_pipelines.add(
            pipeline=ContentPipeline(name="NodeRm", prompt_template=".", publish_mode="moderated"),
            source_channel_ids=[],
            targets=[],
        )
    )
    graph = PipelineGraph(
        nodes=[
            PipelineNode(id="a", type=PipelineNodeType.DELAY, name="d1"),
            PipelineNode(id="b", type=PipelineNodeType.DELAY, name="d2"),
        ],
        edges=[PipelineEdge.model_validate({"from": "a", "to": "b"})],
    )
    asyncio.run(db.repos.content_pipelines.set_pipeline_json(pid, graph))

    with cli_init_patch(db, *_PIPELINE_INIT_DB_TARGETS):
        from tg_agent.cli.commands.pipeline import run

        run(_ns(pipeline_action="node", node_action="remove", pipeline_id=pid, node_id="b"))

    out = capsys.readouterr().out
    assert "Removed node" in out


def test_pipeline_node_replace(tmp_path, cli_init_patch, capsys):
    """pipeline node replace swaps a node's type and config."""
    db_path = str(tmp_path / "cli_pipeline_node_replace.db")
    db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(db.initialize())

    from tg_agent.models import PipelineGraph, PipelineNode, PipelineNodeType

    pid = asyncio.run(
        db.repos.content_pipelines.add(
            pipeline=ContentPipeline(name="NodeReplace", prompt_template=".", publish_mode="moderated"),
            source_channel_ids=[],
            targets=[],
        )
    )
    graph = PipelineGraph(
        nodes=[
            PipelineNode(id="gen", type=PipelineNodeType.LLM_GENERATE, name="gen", config={"model": "claude"}),
            PipelineNode(id="pub", type=PipelineNodeType.PUBLISH, name="pub"),
        ],
        edges=[],
    )
    asyncio.run(db.repos.content_pipelines.set_pipeline_json(pid, graph))

    with cli_init_patch(db, *_PIPELINE_INIT_DB_TARGETS):
        from tg_agent.cli.commands.pipeline import run

        run(
            _ns(
                pipeline_action="node",
                node_action="replace",
                pipeline_id=pid,
                node_id="gen",
                node_spec="agent_loop:max_steps=5",
            )
        )

    out = capsys.readouterr().out
    assert "Replaced node" in out

    verify_db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(verify_db.initialize())
    p = asyncio.run(verify_db.repos.content_pipelines.get_by_id(pid))
    asyncio.run(verify_db.close())
    replaced = next(n for n in p.pipeline_json.nodes if n.id == "gen")
    assert replaced.type == PipelineNodeType.AGENT_LOOP
    assert replaced.config["max_steps"] == 5


def test_pipeline_edge_add_remove(tmp_path, cli_init_patch, capsys):
    """pipeline edge add and remove work correctly."""
    db_path = str(tmp_path / "cli_pipeline_edge.db")
    db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(db.initialize())

    from tg_agent.models import PipelineGraph, PipelineNode, PipelineNodeType

    pid = asyncio.run(
        db.repos.content_pipelines.add(
            pipeline=ContentPipeline(name="EdgeTest", prompt_template=".", publish_mode="moderated"),
            source_channel_ids=[],
            targets=[],
        )
    )
    graph = PipelineGraph(
        nodes=[
            PipelineNode(id="a", type=PipelineNodeType.DELAY, name="d1"),
            PipelineNode(id="b", type=PipelineNodeType.DELAY, name="d2"),
        ],
        edges=[],
    )
    asyncio.run(db.repos.content_pipelines.set_pipeline_json(pid, graph))

    with cli_init_patch(db, *_PIPELINE_INIT_DB_TARGETS):
        from tg_agent.cli.commands.pipeline import run

        run(_ns(pipeline_action="edge", edge_action="add", pipeline_id=pid, from_node="a", to_node="b"))

    out = capsys.readouterr().out
    assert "Added edge a -> b" in out

    with cli_init_patch(db, *_PIPELINE_INIT_DB_TARGETS):
        from tg_agent.cli.commands.pipeline import run

        run(_ns(pipeline_action="edge", edge_action="remove", pipeline_id=pid, from_node="a", to_node="b"))

    out = capsys.readouterr().out
    assert "Removed edge a -> b" in out


# ---------------------------------------------------------------------------
# Integration tests: fresh DB connection per CLI call (fresh_database=True)
# ---------------------------------------------------------------------------


def _make_db(tmp_path, name):
    db = Database(str(tmp_path / name), session_encryption_secret="test-session-encryption-key")
    asyncio.run(db.initialize())
    return db


def test_pipeline_add_node_dsl_integration(tmp_path, cli_init_patch, capsys):
    """DAG pipeline via --node persists valid pipeline_json to SQLite (fresh connection per call)."""
    db = _make_db(tmp_path, "integ_dag.db")
    _add_pipeline_prereqs(db)

    with cli_init_patch(db, *_PIPELINE_INIT_DB_TARGETS, fresh_database=True):
        from tg_agent.cli.commands.pipeline import run

        run(_ns(
            pipeline_action="add", name="Integration DAG",
            prompt_template=None, source=[1001], target=["+100|77"],
            llm_model=None, image_model=None, publish_mode="moderated",
            generation_backend="chain", interval=120, inactive=False,
            node_specs=["react:emoji=fire"], edge=None, node_configs=None,
        ))
        add_out = capsys.readouterr().out
        assert "Added pipeline id=" in add_out
        pipeline_id = int(add_out.split("id=")[1].split(":")[0].strip())

        run(_ns(pipeline_action="show", id=pipeline_id))
        assert "Integration DAG" in capsys.readouterr().out

        run(_ns(pipeline_action="graph", id=pipeline_id))
        graph_out = capsys.readouterr().out
        assert "source" in graph_out
        assert "react" in graph_out

    asyncio.run(db.close())

    # Verify via a third fresh connection
    final_db = _make_db(tmp_path, "integ_dag.db")
    pipeline = asyncio.run(final_db.repos.content_pipelines.get_by_id(pipeline_id))
    asyncio.run(final_db.close())

    assert pipeline is not None and pipeline.pipeline_json is not None
    node_types = {n.type.value for n in pipeline.pipeline_json.nodes}
    assert {"source", "fetch_messages", "react", "publish"} <= node_types

    edge_froms = {e.from_node for e in pipeline.pipeline_json.edges}
    for node in pipeline.pipeline_json.nodes:
        if node.type.value != "publish":
            assert node.id in edge_froms, f"node {node.id} ({node.type}) has no outgoing edge"


def test_pipeline_add_legacy_integration(tmp_path, cli_init_patch, capsys):
    """Legacy prompt-template pipeline persists all fields to SQLite (fresh connection per call)."""
    db = _make_db(tmp_path, "integ_legacy.db")
    _add_pipeline_prereqs(db)

    with cli_init_patch(db, *_PIPELINE_INIT_DB_TARGETS, fresh_database=True):
        from tg_agent.cli.commands.pipeline import run

        run(_ns(
            pipeline_action="add", name="Legacy Integration",
            prompt_template="Summarize: {source_messages}",
            source=[1001], target=["+100|77"],
            llm_model=None, image_model=None, publish_mode="auto",
            generation_backend="chain", interval=30, inactive=False,
            node_specs=None, edge=None, node_configs=None,
        ))
        add_out = capsys.readouterr().out
        assert "Added pipeline id=" in add_out
        pipeline_id = int(add_out.split("id=")[1].split(":")[0].strip())

        run(_ns(pipeline_action="list"))
        assert "Legacy Integration" in capsys.readouterr().out

    asyncio.run(db.close())

    final_db = _make_db(tmp_path, "integ_legacy.db")
    pipeline = asyncio.run(final_db.repos.content_pipelines.get_by_id(pipeline_id))
    sources = asyncio.run(final_db.repos.content_pipelines.list_sources(pipeline_id))
    targets = asyncio.run(final_db.repos.content_pipelines.list_targets(pipeline_id))
    asyncio.run(final_db.close())

    assert pipeline.prompt_template == "Summarize: {source_messages}"
    assert pipeline.publish_mode.value == "auto"
    assert pipeline.generate_interval_minutes == 30
    assert pipeline.is_active is True
    assert len(sources) == 1 and sources[0].channel_id == 1001
    assert len(targets) == 1 and targets[0].dialog_id == 77


# ---------------------------------------------------------------------------
# pipeline add – missing required fields validation (legacy mode)
# ---------------------------------------------------------------------------


def test_pipeline_add_legacy_requires_source(tmp_path, cli_init_patch, capsys):
    """Legacy mode without --source prints error."""
    db_path = str(tmp_path / "cli_pipeline_add_no_source.db")
    db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(db.initialize())

    with cli_init_patch(db, *_PIPELINE_INIT_DB_TARGETS):
        from tg_agent.cli.commands.pipeline import run

        with pytest.raises(typer.Exit) as excinfo:
            run(
                _ns(
                    pipeline_action="add",
                    name="NoSource",
                    prompt_template="Summarize {source_messages}",
                    source=None,
                    target=["+100|77"],
                    llm_model=None,
                    image_model=None,
                    publish_mode="moderated",
                    generation_backend="chain",
                    interval=60,
                    inactive=False,
                    node_specs=None,
                    edge=None,
                    node_configs=None,
                )
            )
        assert excinfo.value.exit_code == 1

    asyncio.run(db.close())
    out = capsys.readouterr().err
    assert "--source is required" in out


def test_pipeline_add_legacy_requires_target(tmp_path, cli_init_patch, capsys):
    """Legacy mode without --target prints error."""
    db_path = str(tmp_path / "cli_pipeline_add_no_target.db")
    db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(db.initialize())
    _add_pipeline_prereqs(db)

    with cli_init_patch(db, *_PIPELINE_INIT_DB_TARGETS):
        from tg_agent.cli.commands.pipeline import run

        with pytest.raises(typer.Exit) as excinfo:
            run(
                _ns(
                    pipeline_action="add",
                    name="NoTarget",
                    prompt_template="Summarize {source_messages}",
                    source=[1001],
                    target=None,
                    llm_model=None,
                    image_model=None,
                    publish_mode="moderated",
                    generation_backend="chain",
                    interval=60,
                    inactive=False,
                    node_specs=None,
                    edge=None,
                    node_configs=None,
                )
            )
        assert excinfo.value.exit_code == 1

    asyncio.run(db.close())
    out = capsys.readouterr().err
    assert "--target is required" in out


# ---------------------------------------------------------------------------
# pipeline add – --inactive flag
# ---------------------------------------------------------------------------


def test_pipeline_add_inactive_flag(tmp_path, cli_init_patch, capsys):
    """--inactive creates a pipeline with is_active=False."""
    db_path = str(tmp_path / "cli_pipeline_add_inactive.db")
    db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(db.initialize())
    _add_pipeline_prereqs(db)

    with cli_init_patch(db, *_PIPELINE_INIT_DB_TARGETS):
        from tg_agent.cli.commands.pipeline import run

        run(
            _ns(
                pipeline_action="add",
                name="InactivePipeline",
                prompt_template="Summarize {source_messages}",
                source=[1001],
                target=["+100|77"],
                llm_model=None,
                image_model=None,
                publish_mode="moderated",
                generation_backend="chain",
                interval=60,
                inactive=True,
                node_specs=None,
                edge=None,
                node_configs=None,
            )
        )

    out = capsys.readouterr().out
    assert "Added pipeline id=" in out
    assert "InactivePipeline" in out

    asyncio.run(db.close())
    verify_db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(verify_db.initialize())
    pipelines = asyncio.run(verify_db.repos.content_pipelines.get_all())
    asyncio.run(verify_db.close())
    assert len(pipelines) == 1
    assert pipelines[0].is_active is False


# ---------------------------------------------------------------------------
# pipeline add – --run-after flag
# ---------------------------------------------------------------------------


def _run_after_add_ns(**overrides) -> argparse.Namespace:
    """`pipeline add` of a legacy pipeline; `run_after` is off unless overridden."""
    values = {
        "pipeline_action": "add",
        "name": "RunAfterPipeline",
        "prompt_template": "Summarize {source_messages}",
        "source": [1001],
        "target": ["+100|77"],
        "llm_model": None,
        "image_model": None,
        "publish_mode": "moderated",
        "generation_backend": "chain",
        "interval": 60,
        "inactive": False,
        "node_specs": None,
        "edge": None,
        "node_configs": None,
        "run_after": False,
        "since_value": 24,
        "since_unit": "h",
    }
    values.update(overrides)
    return _ns(**values)


def _first_added_pipeline_id(out: str) -> int:
    """The id of the first pipeline the add commands printed on stdout."""
    match = re.search(r"Added pipeline id=(\d+)", out)
    assert match is not None, out
    return int(match.group(1))


def _pipeline_run_tasks(db_path: str) -> list[tuple[str, PipelineRunTaskPayload]]:
    """(status, payload) of every queued pipeline_run task, read through a fresh connection."""
    verify_db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(verify_db.initialize())
    try:
        tasks = asyncio.run(verify_db.repos.tasks.get_collection_tasks(limit=50))
    finally:
        asyncio.run(verify_db.close())
    runs: list[tuple[str, PipelineRunTaskPayload]] = []
    for task in tasks:
        if task.task_type == CollectionTaskType.PIPELINE_RUN:
            assert isinstance(task.payload, PipelineRunTaskPayload)
            runs.append((task.status, task.payload))
    return runs


def test_pipeline_add_run_after_queues_exactly_one_run(tmp_path, cli_init_patch, capsys):
    """--run-after creates the pipeline and queues exactly one pipeline_run task (#2034).

    The real TaskEnqueuer: the double the old test put in its place accepted a
    constructor call the real one refuses, so a crash after the row was written
    stayed unseen. Control: the same add without the flag queues nothing.
    """
    db_path = str(tmp_path / "cli_pipeline_add_run_after.db")
    db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(db.initialize())
    _add_pipeline_prereqs(db)

    with cli_init_patch(db, *_PIPELINE_INIT_DB_TARGETS):
        from tg_agent.cli.commands.pipeline import run

        run(_run_after_add_ns(run_after=True, since_value=12, since_unit="h"))
        run(_run_after_add_ns(name="PlainPipeline"))

    asyncio.run(db.close())
    out = capsys.readouterr().out
    run_after_id = _first_added_pipeline_id(out)
    assert out.count("Added pipeline id=") == 2
    assert out.count("Enqueued pipeline run") == 1
    assert "Enqueued pipeline run (since=12h)" in out

    tasks = _pipeline_run_tasks(db_path)
    assert len(tasks) == 1
    status, payload = tasks[0]
    assert status == "pending"
    assert payload.pipeline_id == run_after_id
    assert (payload.dry_run, payload.since_hours) == (False, 12.0)


def test_pipeline_add_run_after_enqueue_failure_names_the_added_pipeline(tmp_path, cli_init_patch, capsys):
    """A run that could not be queued fails the command and says what stayed (#2034).

    The pipeline row is committed before its run is queued: the output names it,
    so a repeat of the command does not leave a second pipeline behind.
    """
    db_path = str(tmp_path / "cli_pipeline_add_run_after_failed.db")
    db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(db.initialize())
    _add_pipeline_prereqs(db)

    with (
        cli_init_patch(db, *_PIPELINE_INIT_DB_TARGETS),
        patch.object(TaskEnqueuer, "enqueue_pipeline_run", AsyncMock(side_effect=OSError("disk full"))),
    ):
        from tg_agent.cli.commands.pipeline import run

        with pytest.raises(typer.Exit) as excinfo:
            run(_run_after_add_ns(run_after=True))

    asyncio.run(db.close())
    captured = capsys.readouterr()
    pipeline_id = _first_added_pipeline_id(captured.out)
    assert excinfo.value.exit_code == 1
    assert "Enqueued" not in captured.out
    assert f"Pipeline id={pipeline_id} was added, but its run was not enqueued: disk full" in captured.err
    assert _pipeline_run_tasks(db_path) == []


def test_pipeline_add_run_after_a_run_already_queued_is_not_a_failure(tmp_path, cli_init_patch, capsys):
    """The enqueue is deduplicated. A run that is already queued is said, not counted as
    queued, and it is no failure: a non-zero exit would have the caller repeat the
    command and add the pipeline twice (#2034)."""
    db_path = str(tmp_path / "cli_pipeline_add_run_after_dedup.db")
    db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(db.initialize())
    _add_pipeline_prereqs(db)

    with (
        cli_init_patch(db, *_PIPELINE_INIT_DB_TARGETS),
        patch.object(TaskEnqueuer, "enqueue_pipeline_run", AsyncMock(return_value=None)),
    ):
        from tg_agent.cli.commands.pipeline import run

        run(_run_after_add_ns(run_after=True))

    asyncio.run(db.close())
    captured = capsys.readouterr()
    pipeline_id = _first_added_pipeline_id(captured.out)
    assert f"A run of pipeline id={pipeline_id} is already queued; nothing was enqueued" in captured.out
    assert "Enqueued" not in captured.out
    assert "was added, but its run was not enqueued" not in captured.err
    assert _pipeline_run_tasks(db_path) == []


# ---------------------------------------------------------------------------
# pipeline add – --json-file import
# ---------------------------------------------------------------------------


def test_pipeline_add_json_file(tmp_path, cli_init_patch, capsys):
    """--json-file imports a DAG pipeline from a JSON file."""
    import json

    db_path = str(tmp_path / "cli_pipeline_add_json.db")
    db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(db.initialize())
    _add_pipeline_prereqs(db)

    graph_data = {
        "nodes": [
            {"id": "s", "type": "source", "name": "src", "config": {}},
            {"id": "f", "type": "fetch_messages", "name": "fetch", "config": {}},
            {"id": "p", "type": "publish", "name": "pub", "config": {}},
        ],
        "edges": [
            {"from_node": "s", "to_node": "f"},
            {"from_node": "f", "to_node": "p"},
        ],
    }
    json_path = str(tmp_path / "graph.json")
    with open(json_path, "w") as f:
        json.dump(graph_data, f)

    with cli_init_patch(db, *_PIPELINE_INIT_DB_TARGETS):
        from tg_agent.cli.commands.pipeline import run

        run(
            _ns(
                pipeline_action="add",
                name="JsonFilePipeline",
                prompt_template=None,
                source=[1001],
                target=["+100|77"],
                llm_model=None,
                image_model=None,
                publish_mode="moderated",
                generation_backend="chain",
                interval=60,
                inactive=False,
                json_file=json_path,
                node_specs=None,
                edge=None,
                node_configs=None,
            )
        )

    asyncio.run(db.close())
    out = capsys.readouterr().out
    assert "Added pipeline id=" in out
    assert "JsonFilePipeline" in out

    verify_db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(verify_db.initialize())
    pipelines = asyncio.run(verify_db.repos.content_pipelines.get_all())
    # #1246: the --json-file path built target_refs as dicts but import_json only
    # accepted "phone|dialog_id" strings, so targets were silently dropped; and
    # is_active was hard-coded False, so a `pipeline add` without --inactive left
    # the pipeline inactive. Guard both: targets must survive and be active.
    targets = asyncio.run(verify_db.repos.content_pipelines.list_targets(pipelines[0].id))
    asyncio.run(verify_db.close())
    assert len(pipelines) == 1
    assert pipelines[0].pipeline_json is not None
    assert len(targets) == 1
    assert targets[0].phone == "+100"
    assert targets[0].dialog_id == 77
    assert pipelines[0].is_active is True


def test_pipeline_add_json_file_inactive(tmp_path, cli_init_patch, capsys):
    """--json-file with --inactive keeps the imported pipeline inactive (#1246)."""
    import json

    db_path = str(tmp_path / "cli_pipeline_add_json_inactive.db")
    db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(db.initialize())
    _add_pipeline_prereqs(db)

    graph_data = {
        "nodes": [
            {"id": "s", "type": "source", "name": "src", "config": {}},
            {"id": "f", "type": "fetch_messages", "name": "fetch", "config": {}},
            {"id": "p", "type": "publish", "name": "pub", "config": {}},
        ],
        "edges": [
            {"from_node": "s", "to_node": "f"},
            {"from_node": "f", "to_node": "p"},
        ],
    }
    json_path = str(tmp_path / "graph.json")
    with open(json_path, "w") as f:
        json.dump(graph_data, f)

    with cli_init_patch(db, *_PIPELINE_INIT_DB_TARGETS):
        from tg_agent.cli.commands.pipeline import run

        run(
            _ns(
                pipeline_action="add",
                name="JsonFileInactive",
                prompt_template=None,
                source=[1001],
                target=["+100|77"],
                llm_model=None,
                image_model=None,
                publish_mode="moderated",
                generation_backend="chain",
                interval=60,
                inactive=True,
                json_file=json_path,
                node_specs=None,
                edge=None,
                node_configs=None,
            )
        )

    asyncio.run(db.close())
    out = capsys.readouterr().out
    assert "Added pipeline id=" in out

    verify_db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(verify_db.initialize())
    pipelines = asyncio.run(verify_db.repos.content_pipelines.get_all())
    targets = asyncio.run(verify_db.repos.content_pipelines.list_targets(pipelines[0].id))
    asyncio.run(verify_db.close())
    assert len(pipelines) == 1
    # Targets still survive even when inactive (bug 1 is independent of --inactive).
    assert len(targets) == 1
    assert pipelines[0].is_active is False


def test_pipeline_add_json_file_forwards_flags(tmp_path, cli_init_patch, capsys):
    """--json-file forwards --publish-mode/--generation-backend/--image-model (#1594)."""
    import json

    db_path = str(tmp_path / "cli_pipeline_add_json_flags.db")
    db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(db.initialize())
    _add_pipeline_prereqs(db)

    graph_data = {
        "nodes": [
            {"id": "s", "type": "source", "name": "src", "config": {}},
            {"id": "f", "type": "fetch_messages", "name": "fetch", "config": {}},
            {"id": "p", "type": "publish", "name": "pub", "config": {}},
        ],
        "edges": [
            {"from_node": "s", "to_node": "f"},
            {"from_node": "f", "to_node": "p"},
        ],
    }
    json_path = str(tmp_path / "graph.json")
    with open(json_path, "w") as f:
        json.dump(graph_data, f)

    with cli_init_patch(db, *_PIPELINE_INIT_DB_TARGETS):
        from tg_agent.cli.commands.pipeline import run

        run(
            _ns(
                pipeline_action="add",
                name="JsonFileFlags",
                prompt_template=None,
                source=[1001],
                target=["+100|77"],
                llm_model=None,
                image_model="together:flux",
                publish_mode="auto",
                generation_backend="agent",
                interval=60,
                inactive=False,
                json_file=json_path,
                node_specs=None,
                edge=None,
                node_configs=None,
            )
        )

    asyncio.run(db.close())
    out = capsys.readouterr().out
    assert "Added pipeline id=" in out

    verify_db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(verify_db.initialize())
    pipelines = asyncio.run(verify_db.repos.content_pipelines.get_all())
    asyncio.run(verify_db.close())
    assert len(pipelines) == 1
    # Non-default flags must survive the --json-file import payload (#1594):
    # import_json otherwise silently falls back to moderated/chain/None.
    assert pipelines[0].publish_mode.value == "auto"
    assert pipelines[0].generation_backend.value == "agent"
    assert pipelines[0].image_model == "together:flux"


@pytest.mark.parametrize(
    ("ab_flags", "expected"),
    [
        pytest.param({"ab_variants": 3, "ab_auto_select": True}, (3, True), id="both-flags"),
        pytest.param({"ab_variants": 3}, (3, False), id="auto-select-left-off"),
    ],
)
def test_pipeline_add_json_file_persists_ab_flags(tmp_path, cli_init_patch, capsys, ab_flags, expected):
    """--json-file stores --ab-variants/--ab-auto-select like --node and the legacy add (#2049)."""
    import json

    db_path = str(tmp_path / "cli_pipeline_add_json_ab.db")
    db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(db.initialize())
    _add_pipeline_prereqs(db)

    # The graph of the report: two linked nodes.
    graph_data = {
        "nodes": [
            {"id": "s", "type": "source", "name": "src", "config": {}},
            {"id": "f", "type": "fetch_messages", "name": "fetch", "config": {"limit": 3}},
        ],
        "edges": [{"from_node": "s", "to_node": "f"}],
    }
    json_path = str(tmp_path / "graph.json")
    with open(json_path, "w") as f:
        json.dump(graph_data, f)

    with cli_init_patch(db, *_PIPELINE_INIT_DB_TARGETS):
        from tg_agent.cli.commands.pipeline import run

        run(
            _ns(
                pipeline_action="add",
                name="AB transfer",
                prompt_template=None,
                source=[1001],
                target=["+100|77"],
                inactive=True,
                json_file=json_path,
                node_specs=None,
                edge=None,
                node_configs=None,
                **ab_flags,
            )
        )

    asyncio.run(db.close())
    assert "Added pipeline id=" in capsys.readouterr().out

    verify_db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(verify_db.initialize())
    pipelines = asyncio.run(verify_db.repos.content_pipelines.get_all())
    asyncio.run(verify_db.close())
    assert len(pipelines) == 1
    # The graph came from the file, so the row went through the --json-file path.
    graph = pipelines[0].pipeline_json
    assert graph is not None
    assert [node.id for node in graph.nodes] == ["s", "f"]
    assert (pipelines[0].ab_num_variants, pipelines[0].ab_auto_select) == expected


# ── Issue #463: runs/run-show semantic display ───────────────────────────────


def _add_pipeline_and_return_id(db: Database, name: str = "Digest") -> int:
    _add_pipeline_prereqs(db)
    return asyncio.run(
        db.repos.content_pipelines.add(
            pipeline=ContentPipeline(
                name=name,
                prompt_template="Summarize {source_messages}",
                publish_mode="moderated",
            ),
            source_channel_ids=[1001],
            targets=[
                PipelineTarget(
                    pipeline_id=0,
                    phone="+100",
                    dialog_id=77,
                    title="Target A",
                    dialog_type="channel",
                )
            ],
        )
    )


def _seed_generation_run(db: Database, *, pipeline_id: int, generated_text: str, metadata: dict) -> int:
    """Insert a generation run with explicit generated_text/metadata via repo API."""
    run_id = asyncio.run(db.repos.generation_runs.create_run(pipeline_id, "prompt"))
    asyncio.run(db.repos.generation_runs.save_result(run_id, generated_text, metadata))
    return run_id


def test_pipeline_runs_shows_semantic_result_for_generation(tmp_path, cli_init_patch, capsys):
    db_path = str(tmp_path / "cli_runs_gen.db")
    db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(db.initialize())
    pipeline_id = _add_pipeline_and_return_id(db, name="Gen")
    _seed_generation_run(
        db,
        pipeline_id=pipeline_id,
        generated_text="draft",
        metadata={
            "citations": [{"id": 1}, {"id": 2}, {"id": 3}],
            "result_kind": "generated_items",
            "result_count": 3,
        },
    )
    asyncio.run(db.close())

    verify_db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(verify_db.initialize())
    with cli_init_patch(verify_db, *_PIPELINE_INIT_DB_TARGETS):
        from tg_agent.cli.commands.pipeline import run

        run(_ns(pipeline_action="runs", id=pipeline_id, limit=10, status=None))
    asyncio.run(verify_db.close())

    out = capsys.readouterr().out
    assert "generated_items:3" in out
    assert "completed" in out


def test_pipeline_runs_shows_semantic_result_for_action_only(tmp_path, cli_init_patch, capsys):
    db_path = str(tmp_path / "cli_runs_act.db")
    db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(db.initialize())
    pipeline_id = _add_pipeline_and_return_id(db, name="ActOnly")
    _seed_generation_run(
        db,
        pipeline_id=pipeline_id,
        generated_text="",
        metadata={
            "citations": [],
            "action_counts": {"react": 5},
            "result_kind": "processed_messages",
            "result_count": 5,
        },
    )
    asyncio.run(db.close())

    verify_db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(verify_db.initialize())
    with cli_init_patch(verify_db, *_PIPELINE_INIT_DB_TARGETS):
        from tg_agent.cli.commands.pipeline import run

        run(_ns(pipeline_action="runs", id=pipeline_id, limit=10, status=None))
    asyncio.run(verify_db.close())

    out = capsys.readouterr().out
    assert "processed_messages:5" in out


def test_pipeline_run_show_prints_semantic_fields_when_text_empty(tmp_path, cli_init_patch, capsys):
    """Regression #463: run_show must expose result_kind/result_count even when
    generated_text is empty (action-only run).
    """
    db_path = str(tmp_path / "cli_show_empty.db")
    db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(db.initialize())
    pipeline_id = _add_pipeline_and_return_id(db, name="ShowEmpty")
    run_id = _seed_generation_run(
        db,
        pipeline_id=pipeline_id,
        generated_text="",
        metadata={
            "citations": [],
            "action_counts": {"react": 7},
            "result_kind": "processed_messages",
            "result_count": 7,
        },
    )
    asyncio.run(db.close())

    verify_db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(verify_db.initialize())
    with cli_init_patch(verify_db, *_PIPELINE_INIT_DB_TARGETS):
        from tg_agent.cli.commands.pipeline import run as cli_run

        cli_run(_ns(pipeline_action="run-show", run_id=run_id))
    asyncio.run(verify_db.close())

    out = capsys.readouterr().out
    assert "result_kind=processed_messages" in out
    assert "result_count=7" in out
    assert "result_label=Обработано" in out
    assert "GENERATED TEXT" not in out  # no preview block for empty text


def test_pipeline_run_show_prints_node_errors(tmp_path, cli_init_patch, capsys):
    """Regression #463: run-show must surface metadata.node_errors so users
    can diagnose why an action-only pipeline produced result_count=0.
    """
    db_path = str(tmp_path / "cli_show_errs.db")
    db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(db.initialize())
    pipeline_id = _add_pipeline_and_return_id(db, name="Errs")
    run_id = _seed_generation_run(
        db,
        pipeline_id=pipeline_id,
        generated_text="",
        metadata={
            "citations": [],
            "result_kind": "processed_messages",
            "result_count": 0,
            "node_errors": [
                {
                    "node_id": "react_1",
                    "code": "flood_wait",
                    "detail": "FloodWaitError: 120 seconds",
                    "retry_after": 120,
                },
                {
                    "node_id": "react_1",
                    "code": "chat_write_forbidden",
                    "detail": "ChatWriteForbiddenError on service message",
                },
            ],
        },
    )
    asyncio.run(db.close())

    verify_db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(verify_db.initialize())
    with cli_init_patch(verify_db, *_PIPELINE_INIT_DB_TARGETS):
        from tg_agent.cli.commands.pipeline import run as cli_run

        cli_run(_ns(pipeline_action="run-show", run_id=run_id))
    asyncio.run(verify_db.close())

    out = capsys.readouterr().out
    assert "Ошибки нод:" in out
    assert "flood_wait" in out
    assert "chat_write_forbidden" in out
    assert "retry_after=120" in out
    assert "react_1" in out


def test_pipeline_run_show_prints_the_failure_reason(tmp_path, cli_init_patch, capsys):
    """#2292: a failed run says why — run-show prints ``metadata.error``."""
    db_path = str(tmp_path / "cli_show_reason.db")
    db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(db.initialize())
    pipeline_id = _add_pipeline_and_return_id(db, name="Reason")
    run_id = asyncio.run(db.repos.generation_runs.create_run(pipeline_id, "prompt"))
    asyncio.run(
        db.repos.generation_runs.set_status(
            run_id, "failed", metadata={"error": "No LLM provider is registered"}
        )
    )
    asyncio.run(db.close())

    verify_db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(verify_db.initialize())
    with cli_init_patch(verify_db, *_PIPELINE_INIT_DB_TARGETS):
        from tg_agent.cli.commands.pipeline import run as cli_run

        cli_run(_ns(pipeline_action="run-show", run_id=run_id))
    asyncio.run(verify_db.close())

    out = capsys.readouterr().out
    assert "status=failed\n" in out
    assert "error=No LLM provider is registered\n" in out
    assert "GENERATED TEXT" not in out


def test_pipeline_run_show_no_errors_section_when_clean(tmp_path, cli_init_patch, capsys):
    """A clean run must not print an empty Ошибки нод: section."""
    db_path = str(tmp_path / "cli_show_clean.db")
    db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(db.initialize())
    pipeline_id = _add_pipeline_and_return_id(db, name="Clean")
    run_id = _seed_generation_run(
        db,
        pipeline_id=pipeline_id,
        generated_text="hi",
        metadata={
            "citations": [{"id": 1}],
            "result_kind": "generated_items",
            "result_count": 1,
        },
    )
    asyncio.run(db.close())

    verify_db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(verify_db.initialize())
    with cli_init_patch(verify_db, *_PIPELINE_INIT_DB_TARGETS):
        from tg_agent.cli.commands.pipeline import run as cli_run

        cli_run(_ns(pipeline_action="run-show", run_id=run_id))
    asyncio.run(verify_db.close())

    out = capsys.readouterr().out
    assert "Ошибки нод" not in out


def test_pipeline_run_show_generation_case_shows_text_preview(tmp_path, cli_init_patch, capsys):
    db_path = str(tmp_path / "cli_show_gen.db")
    db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(db.initialize())
    pipeline_id = _add_pipeline_and_return_id(db, name="ShowGen")
    run_id = _seed_generation_run(
        db,
        pipeline_id=pipeline_id,
        generated_text="hello world",
        metadata={
            "citations": [{"id": 1}, {"id": 2}],
            "result_kind": "generated_items",
            "result_count": 2,
        },
    )
    asyncio.run(db.close())

    verify_db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(verify_db.initialize())
    with cli_init_patch(verify_db, *_PIPELINE_INIT_DB_TARGETS):
        from tg_agent.cli.commands.pipeline import run as cli_run

        cli_run(_ns(pipeline_action="run-show", run_id=run_id))
    asyncio.run(verify_db.close())

    out = capsys.readouterr().out
    assert "result_kind=generated_items" in out
    assert "result_count=2" in out
    assert "hello world" in out


# ── Regression: CLI `pipeline run` must use ContentGenerationService ──────────


def test_pipeline_run_action_only_records_result_count(tmp_path, cli_init_patch, capsys, telethon_cli_spy):
    """Regression: `pipeline run <id>` on an action-only pipeline must exercise
    the pipeline graph (PipelineExecutor), so action_counts accumulate and
    result_count reflects the number of actions — NOT zero.

    Prior bug: CLI called GenerationService (legacy RAG) directly, which had no
    concept of action nodes, so action-only pipelines always saved result_count=0.
    """
    # The account's client as telethon-cli builds it (#2285): a refused CLI stops the
    # command where the old fallback let it run on with an empty pool.
    telethon_cli_spy.default_client = FakeCliTelethonClient()
    from unittest.mock import AsyncMock, patch

    from tg_agent.services.pipeline_result import increment_action_count

    db_path = str(tmp_path / "cli_run_action.db")
    db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(db.initialize())
    _add_pipeline_prereqs(db)

    graph = PipelineGraph(
        nodes=[
            PipelineNode(id="src", type=PipelineNodeType.SOURCE, name="src", config={}),
            PipelineNode(id="react", type=PipelineNodeType.REACT, name="react", config={}),
        ],
        edges=[PipelineEdge.model_validate({"from": "src", "to": "react"})],
    )
    pipeline_id = asyncio.run(
        db.repos.content_pipelines.add(
            pipeline=ContentPipeline(
                name="ActionOnlyCLI",
                prompt_template="",
                publish_mode="moderated",
                pipeline_json=graph,
            ),
            source_channel_ids=[1001],
            targets=[
                PipelineTarget(
                    pipeline_id=0,
                    phone="+100",
                    dialog_id=77,
                    title="Target A",
                    dialog_type="channel",
                )
            ],
        )
    )
    asyncio.run(db.close())

    # Fake handlers: SOURCE is a no-op, REACT bumps the action counter 3 times
    # (as if 3 messages got a reaction). This mirrors ReactHandler's contract
    # without touching Telegram.
    def fake_get_handler(node_type):
        h = AsyncMock()

        async def _execute(config, ctx, services):
            if node_type == PipelineNodeType.REACT:
                increment_action_count(ctx, "react", amount=3)

        h.execute.side_effect = _execute
        return h

    verify_db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(verify_db.initialize())
    with (
        cli_init_patch(verify_db, *_PIPELINE_INIT_DB_TARGETS),
        patch(
            "tg_agent.services.pipeline_executor.get_handler",
            side_effect=fake_get_handler,
        ),
    ):
        from tg_agent.cli.commands.pipeline import run

        run(
            _ns(
                pipeline_action="run",
                id=pipeline_id,
                preview=False,
                publish=False,
                limit=20,
                max_tokens=256,
                temperature=0.0,
            )
        )
    asyncio.run(verify_db.close())

    verify_db2 = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(verify_db2.initialize())
    runs = asyncio.run(
        verify_db2.repos.generation_runs.list_by_pipeline(pipeline_id, limit=10)
    )
    asyncio.run(verify_db2.close())
    assert runs, "pipeline run must create a generation_run row"
    run_row = runs[0]
    assert run_row.status == "completed", (
        f"expected status=completed, got {run_row.status!r}"
    )
    assert run_row.result_kind == "processed_messages", (
        f"expected processed_messages, got {run_row.result_kind!r}"
    )
    assert run_row.result_count == 3, (
        f"expected result_count=3 from 3 reactions, got {run_row.result_count}"
    )
    assert (run_row.metadata or {}).get("action_counts") == {"react": 3}


def test_pipeline_run_generation_pipeline_preserves_result_metadata(
    tmp_path, cli_init_patch, capsys, telethon_cli_spy
):
    """Sibling to the action-only regression: generation-flavour pipelines run
    through the graph and end up with generated_items metadata as well (not the
    bare {citations: []} that legacy RAG wrote).
    """
    from unittest.mock import AsyncMock, patch

    # The account's client as telethon-cli builds it (#2285): a refused CLI stops the
    # command where the old fallback let it run on with an empty pool.
    telethon_cli_spy.default_client = FakeCliTelethonClient()
    db_path = str(tmp_path / "cli_run_gen.db")
    db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(db.initialize())
    _add_pipeline_prereqs(db)

    graph = PipelineGraph(
        nodes=[
            PipelineNode(id="src", type=PipelineNodeType.SOURCE, name="src", config={}),
            PipelineNode(
                id="gen", type=PipelineNodeType.LLM_GENERATE, name="gen", config={}
            ),
        ],
        edges=[PipelineEdge.model_validate({"from": "src", "to": "gen"})],
    )
    pipeline_id = asyncio.run(
        db.repos.content_pipelines.add(
            pipeline=ContentPipeline(
                name="GenCLI",
                prompt_template="hi",
                llm_model="test-model",
                publish_mode="moderated",
                pipeline_json=graph,
            ),
            source_channel_ids=[1001],
            targets=[
                PipelineTarget(
                    pipeline_id=0,
                    phone="+100",
                    dialog_id=77,
                    title="Target A",
                    dialog_type="channel",
                )
            ],
        )
    )
    asyncio.run(db.close())

    def fake_get_handler(node_type):
        h = AsyncMock()

        async def _execute(config, ctx, services):
            if node_type == PipelineNodeType.LLM_GENERATE:
                ctx.set_global("generated_text", "hello from graph")
                ctx.set_global("citations", [{"id": 1}, {"id": 2}])

        h.execute.side_effect = _execute
        return h

    async def provider(prompt=None, **kwargs):
        return "never asked: the LLM node above is a double"

    verify_db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(verify_db.initialize())
    with (
        cli_init_patch(verify_db, *_PIPELINE_INIT_DB_TARGETS),
        patch(
            "tg_agent.services.pipeline_executor.get_handler",
            side_effect=fake_get_handler,
        ),
        patch(
            "tg_agent.services.provider_service.RuntimeProviderRegistry.has_providers",
            lambda self: True,
        ),
        # The pipeline's model is registered (#2292: generation refuses the stub).
        patch(
            "tg_agent.services.provider_service.RuntimeProviderRegistry.get_provider_callable",
            lambda self, name=None: provider,
        ),
    ):
        from tg_agent.cli.commands.pipeline import run

        run(
            _ns(
                pipeline_action="run",
                id=pipeline_id,
                preview=False,
                publish=False,
                limit=20,
                max_tokens=256,
                temperature=0.0,
            )
        )
    asyncio.run(verify_db.close())

    verify_db2 = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(verify_db2.initialize())
    runs = asyncio.run(
        verify_db2.repos.generation_runs.list_by_pipeline(pipeline_id, limit=10)
    )
    asyncio.run(verify_db2.close())
    assert runs
    run_row = runs[0]
    assert run_row.status == "completed"
    assert run_row.generated_text == "hello from graph"
    assert run_row.result_kind == "generated_items"
    assert run_row.result_count == 2


def test_pipeline_run_with_an_unregistered_model_exits_1_and_leaves_a_failed_run(
    tmp_path, cli_init_patch, capsys, telethon_cli_spy
):
    """#2292 through the CLI. A provider is registered, but not for the
    pipeline's model: `pipeline run` exits 1 with the reason, the run is `failed`
    with the same reason and no text, and `pipeline run-show` prints it as
    `error=`."""
    from tg_agent.services.provider_service import RuntimeProviderRegistry

    telethon_cli_spy.default_client = FakeCliTelethonClient()
    db_path = str(tmp_path / "cli_run_unregistered.db")
    db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(db.initialize())
    _add_pipeline_prereqs(db)
    pipeline_id = asyncio.run(
        db.repos.content_pipelines.add(
            pipeline=ContentPipeline(
                name="UnregisteredModel",
                prompt_template="Summarize {source_messages}",
                llm_model="not-a-registered-model",
                publish_mode="moderated",
            ),
            source_channel_ids=[1001],
            targets=[
                PipelineTarget(
                    pipeline_id=0,
                    phone="+100",
                    dialog_id=77,
                    title="Target A",
                    dialog_type="channel",
                )
            ],
        )
    )
    asyncio.run(db.close())

    # A real registry: one provider is registered, and it is not the pipeline's.
    registry = RuntimeProviderRegistry(env={})

    async def offline(prompt=None, **kwargs):
        return "never asked: nothing is registered for the pipeline's model"

    registry.register_provider("offline", offline)
    verify_db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(verify_db.initialize())
    with (
        cli_init_patch(verify_db, *_PIPELINE_INIT_DB_TARGETS),
        patch(
            "tg_agent.services.provider_service.build_provider_service",
            AsyncMock(return_value=registry),
        ),
    ):
        from tg_agent.cli.commands.pipeline import run

        with pytest.raises(typer.Exit) as excinfo:
            run(
                _ns(
                    pipeline_action="run",
                    id=pipeline_id,
                    preview=False,
                    publish=False,
                    limit=20,
                    max_tokens=256,
                    temperature=0.0,
                )
            )
        assert excinfo.value.exit_code == 1
    asyncio.run(verify_db.close())

    reason = "Model/provider 'not-a-registered-model' is not registered. Available providers: offline."
    assert f"Generation failed: {reason}" in capsys.readouterr().err

    verify_db2 = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(verify_db2.initialize())
    with cli_init_patch(verify_db2, *_PIPELINE_INIT_DB_TARGETS):
        from tg_agent.cli.commands.pipeline import run as cli_run

        cli_run(_ns(pipeline_action="run-show", run_id=1))
    asyncio.run(verify_db2.close())
    assert f"error={reason}" in capsys.readouterr().out

    verify_db3 = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(verify_db3.initialize())
    runs = asyncio.run(
        verify_db3.repos.generation_runs.list_by_pipeline(pipeline_id, limit=10)
    )
    asyncio.run(verify_db3.close())
    assert len(runs) == 1
    assert (runs[0].status, runs[0].generated_text, runs[0].metadata) == (
        "failed",
        None,
        {"error": reason},
    )


def _seed_ai_edit_pipeline(db_path: str, *, llm_model: str | None = None) -> tuple[int, str]:
    """Create a pipeline with an initial graph on synthetic identifiers (#1453)."""
    original_graph = PipelineGraph(
        nodes=[
            PipelineNode(
                id="n1",
                type=PipelineNodeType.LLM_GENERATE,
                name="OriginalNode",
                config={},
                position={"x": 0, "y": 0},
            )
        ],
        edges=[],
    )
    db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(db.initialize())
    try:
        asyncio.run(db.add_account(Account(phone="+79000000001", session_string="sess")))
        asyncio.run(db.add_channel(Channel(channel_id=1900000107, title="Synthetic Source")))
        asyncio.run(
            db.repos.dialog_cache.replace_dialogs(
                "+79000000001",
                [
                    {
                        "channel_id": 2000000001,
                        "title": "Synthetic Target",
                        "username": "synthetic_target",
                        "channel_type": "channel",
                    }
                ],
            )
        )
        pipeline_id = asyncio.run(
            db.repos.content_pipelines.add(
                pipeline=ContentPipeline(
                    name="AiEditPipeline",
                    prompt_template="Summarize {source_messages}",
                    llm_model=llm_model,
                    publish_mode="moderated",
                    pipeline_json=original_graph,
                ),
                source_channel_ids=[1900000107],
                targets=[
                    PipelineTarget(
                        pipeline_id=0,
                        phone="+79000000001",
                        dialog_id=2000000001,
                        title="Synthetic Target",
                        dialog_type="channel",
                    )
                ],
            )
        )
    finally:
        asyncio.run(db.close())
    return pipeline_id, original_graph.to_json()


def test_pipeline_ai_edit_without_provider_refuses_cleanly(tmp_path, cli_init_patch, caplog):
    """#2331: `pipeline ai-edit` with no registered provider refuses on stderr
    (exit 1, empty stdout, no traceback warning) and leaves the pipeline unchanged."""
    from typer.testing import CliRunner

    import tg_agent.cli.typer_commands  # noqa: F401
    from tg_agent.cli.typer_app import app
    from tg_agent.services.provider_service import _NO_LLM_PROVIDER, RuntimeProviderRegistry

    db_path = str(tmp_path / "cli_ai_edit_no_provider.db")
    pipeline_id, original_json = _seed_ai_edit_pipeline(db_path)
    registry = RuntimeProviderRegistry(env={})

    cmd_db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(cmd_db.initialize())
    try:
        with (
            caplog.at_level("WARNING", logger="tg_agent.services.pipeline_service"),
            cli_init_patch(cmd_db, *_PIPELINE_INIT_DB_TARGETS),
            patch(
                "tg_agent.services.provider_service.build_provider_service",
                AsyncMock(return_value=registry),
            ),
        ):
            result = CliRunner().invoke(app, ["pipeline", "ai-edit", str(pipeline_id), "make it shorter"])
    finally:
        asyncio.run(cmd_db.close())

    assert result.exit_code == 1
    assert result.stdout == ""
    assert result.stderr.splitlines() == [_NO_LLM_PROVIDER]
    assert caplog.records == []

    verify_db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(verify_db.initialize())
    try:
        pipeline = asyncio.run(verify_db.repos.content_pipelines.get_by_id(pipeline_id))
        runs = asyncio.run(verify_db.repos.generation_runs.list_by_pipeline(pipeline_id, limit=10))
    finally:
        asyncio.run(verify_db.close())
    assert pipeline is not None and pipeline.pipeline_json is not None
    assert pipeline.pipeline_json.to_json() == original_json
    assert runs == []


def test_pipeline_ai_edit_with_unregistered_model_refuses_cleanly(tmp_path, cli_init_patch, caplog):
    """#2331: `pipeline ai-edit` on a pipeline whose llm_model nothing serves
    refuses naming the model and registered providers, leaving the pipeline untouched."""
    from typer.testing import CliRunner

    import tg_agent.cli.typer_commands  # noqa: F401
    from tg_agent.cli.typer_app import app
    from tg_agent.services.provider_service import RuntimeProviderRegistry

    db_path = str(tmp_path / "cli_ai_edit_unregistered_model.db")
    pipeline_id, original_json = _seed_ai_edit_pipeline(db_path, llm_model="not-a-registered-model")
    registry = RuntimeProviderRegistry(env={})

    async def offline(prompt="", **kwargs):
        raise AssertionError("registered provider for another model must not be called")

    registry.register_provider("offline", offline)

    cmd_db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(cmd_db.initialize())
    try:
        with (
            caplog.at_level("WARNING", logger="tg_agent.services.pipeline_service"),
            cli_init_patch(cmd_db, *_PIPELINE_INIT_DB_TARGETS),
            patch(
                "tg_agent.services.provider_service.build_provider_service",
                AsyncMock(return_value=registry),
            ),
        ):
            result = CliRunner().invoke(app, ["pipeline", "ai-edit", str(pipeline_id), "make it shorter"])
    finally:
        asyncio.run(cmd_db.close())

    expected = "Model/provider 'not-a-registered-model' is not registered. Available providers: offline."
    assert result.exit_code == 1
    assert result.stdout == ""
    # The registry's own "falling back to stub default" warning is pre-existing and
    # shared with every strict caller; the reason is the last line and the edit's
    # failure log with its traceback is gone.
    assert result.stderr.splitlines()[-1] == expected
    assert "Traceback" not in result.stderr
    assert [r.getMessage() for r in caplog.records if r.name == "tg_agent.services.pipeline_service"] == []

    verify_db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(verify_db.initialize())
    try:
        pipeline = asyncio.run(verify_db.repos.content_pipelines.get_by_id(pipeline_id))
        runs = asyncio.run(verify_db.repos.generation_runs.list_by_pipeline(pipeline_id, limit=10))
    finally:
        asyncio.run(verify_db.close())
    assert pipeline is not None and pipeline.pipeline_json is not None
    assert pipeline.pipeline_json.to_json() == original_json
    assert runs == []


def test_pipeline_ai_edit_with_registered_provider_updates_pipeline(tmp_path, cli_init_patch):
    """#2331 control: `pipeline ai-edit` with a registered fake provider persists
    the updated graph and prints the success output."""
    import json

    from typer.testing import CliRunner

    import tg_agent.cli.typer_commands  # noqa: F401
    from tg_agent.cli.typer_app import app
    from tg_agent.services.provider_service import RuntimeProviderRegistry

    db_path = str(tmp_path / "cli_ai_edit_success.db")
    pipeline_id, _ = _seed_ai_edit_pipeline(db_path)
    updated_payload = json.dumps(
        {
            "nodes": [
                {
                    "id": "n1",
                    "type": "llm_generate",
                    "name": "UpdatedNode",
                    "config": {},
                    "position": {"x": 0, "y": 0},
                }
            ],
            "edges": [],
        }
    )
    registry = RuntimeProviderRegistry(env={})

    async def offline(prompt="", **kwargs):
        return updated_payload

    registry.register_provider("offline", offline)

    cmd_db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(cmd_db.initialize())
    try:
        with (
            cli_init_patch(cmd_db, *_PIPELINE_INIT_DB_TARGETS),
            patch(
                "tg_agent.services.provider_service.build_provider_service",
                AsyncMock(return_value=registry),
            ),
        ):
            result = CliRunner().invoke(app, ["pipeline", "ai-edit", str(pipeline_id), "rename node", "--show"])
    finally:
        asyncio.run(cmd_db.close())

    assert result.exit_code == 0, result.output
    assert result.stderr == ""
    assert "Pipeline JSON updated successfully." in result.stdout
    assert "UpdatedNode" in result.stdout

    verify_db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(verify_db.initialize())
    try:
        pipeline = asyncio.run(verify_db.repos.content_pipelines.get_by_id(pipeline_id))
    finally:
        asyncio.run(verify_db.close())
    assert pipeline is not None and pipeline.pipeline_json is not None
    assert pipeline.pipeline_json.nodes[0].name == "UpdatedNode"


# ── Issue #2347: a filter is applied before the limit, and a typo is not "none" ──


def _add_runs_pipeline(db: Database) -> int:
    return asyncio.run(
        db.repos.content_pipelines.add(
            pipeline=ContentPipeline(
                name="Runs Outside The Newest",
                prompt_template="Test",
                publish_mode="moderated",
            ),
            source_channel_ids=[1001],
            targets=[],
        )
    )


def test_pipeline_runs_status_filter_counts_toward_the_limit(tmp_path, cli_init_patch, capsys):
    """#2347: ``--status`` is applied before ``--limit``. A failed run that is not among
    the newest N must still be answered by ``--limit 1 --status failed``."""
    db_path = str(tmp_path / "cli_pipeline_runs_filter_before_limit.db")
    db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(db.initialize())
    _add_pipeline_prereqs(db)
    pipeline_id = _add_runs_pipeline(db)
    older = asyncio.run(db.repos.generation_runs.create_run(pipeline_id, "prompt"))
    asyncio.run(db.repos.generation_runs.save_result(older, "a draft that went wrong"))
    asyncio.run(db.repos.generation_runs.set_status(older, "failed"))
    newest = asyncio.run(db.repos.generation_runs.create_run(pipeline_id, "prompt"))
    asyncio.run(db.repos.generation_runs.save_result(newest, "the newest draft"))
    asyncio.run(db.close())

    def listed(status: str | None, limit: int) -> str:
        verify_db = Database(db_path, session_encryption_secret="test-session-encryption-key")
        asyncio.run(verify_db.initialize())
        try:
            with cli_init_patch(verify_db, *_PIPELINE_INIT_DB_TARGETS):
                from tg_agent.cli.commands.pipeline import run

                run(_ns(pipeline_action="runs", id=pipeline_id, limit=limit, status=status))
        finally:
            asyncio.run(verify_db.close())
        return capsys.readouterr().out

    def listed_ids(output: str) -> set[int]:
        """The runs the table lists: the ids in its first column."""
        return {int(line.split()[0]) for line in output.splitlines() if line[:1].isdigit()}

    assert listed_ids(listed(None, 1)) == {newest}

    failed = listed("failed", 1)
    assert listed_ids(failed) == {older}, failed
    assert "failed" in failed
    assert "No generation runs found." not in failed


def test_pipeline_runs_unknown_status_is_a_usage_error(tmp_path, cli_init_patch, capsys):
    """#2347: a typo in ``--status`` is refused (exit 2), not answered as «No generation runs found.»."""
    from typer.testing import CliRunner

    from tg_agent.cli.typer_app import app

    db_path = str(tmp_path / "cli_pipeline_runs_bogus_status.db")
    db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(db.initialize())
    _add_pipeline_prereqs(db)
    pipeline_id = _add_runs_pipeline(db)
    run_id = asyncio.run(db.repos.generation_runs.create_run(pipeline_id, "prompt"))
    asyncio.run(db.repos.generation_runs.save_result(run_id, "draft"))

    with cli_init_patch(db, *_PIPELINE_INIT_DB_TARGETS):
        # The control: the pipeline exists and its run is listed without the filter.
        control = CliRunner().invoke(app, ["pipeline", "runs", str(pipeline_id)])
        assert control.exit_code == 0, control.output
        listed_ids = {int(line.split()[0]) for line in control.stdout.splitlines() if line[:1].isdigit()}
        assert listed_ids == {run_id}

        bogus = CliRunner().invoke(app, ["pipeline", "runs", str(pipeline_id), "--status", "bogus"])

    assert bogus.exit_code == 2, bogus.output
    assert "No generation runs found." not in bogus.stdout
    # Rich draws the usage error — on CI with every dash of the flag styled apart and
    # wrapped in a box: the refusal is read without the rendering (#2347).
    shown = plain_terminal_text(bogus.output)
    assert "--status" in shown and "bogus" in shown


def test_pipeline_runs_unknown_status_is_refused_on_the_namespace_path(tmp_path, cli_init_patch, capsys):
    """The same refusal on the argparse ``run(args)`` wrapper: the typed request carries
    the value, so an unknown one is refused there too — before any row is read."""
    db_path = str(tmp_path / "cli_pipeline_runs_bogus_ns.db")
    db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(db.initialize())
    _add_pipeline_prereqs(db)
    pipeline_id = _add_runs_pipeline(db)
    run_id = asyncio.run(db.repos.generation_runs.create_run(pipeline_id, "prompt"))
    asyncio.run(db.repos.generation_runs.save_result(run_id, "draft"))

    with cli_init_patch(db, *_PIPELINE_INIT_DB_TARGETS):
        from tg_agent.cli.commands.pipeline import run

        with pytest.raises(typer.BadParameter) as excinfo:
            run(_ns(pipeline_action="runs", id=pipeline_id, limit=20, status="bogus"))

    assert "bogus" in excinfo.value.message
    captured = capsys.readouterr()
    assert captured.out == ""
    assert "No generation runs found." not in captured.out


def test_pipeline_moderation_list_refuses_an_unknown_pipeline_id(tmp_path, cli_init_patch, capsys):
    """#2347: ``moderation-list --pipeline-id`` names a pipeline that does not exist the way
    its sibling ``queue`` does — a refusal, not «No pending moderation runs.»."""
    from typer.testing import CliRunner

    from tg_agent.cli.typer_app import app

    db_path = str(tmp_path / "cli_pipeline_moderation_list_unknown.db")
    db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    asyncio.run(db.initialize())
    _add_pipeline_prereqs(db)
    pipeline_id = _add_runs_pipeline(db)
    run_id = asyncio.run(db.repos.generation_runs.create_run(pipeline_id, "prompt"))
    asyncio.run(db.repos.generation_runs.save_result(run_id, "a pending draft"))

    with cli_init_patch(db, *_PIPELINE_INIT_DB_TARGETS):
        runner = CliRunner().invoke
        every = runner(app, ["pipeline", "moderation-list"])
        own = runner(app, ["pipeline", "moderation-list", "--pipeline-id", str(pipeline_id)])
        missing = runner(app, ["pipeline", "moderation-list", "--pipeline-id", "999"])

    def moderation_ids(output: str) -> set[int]:
        return {int(line.split()[0]) for line in output.splitlines() if line[:1].isdigit()}

    assert every.exit_code == 0 and moderation_ids(every.stdout) == {run_id}
    assert own.exit_code == 0 and moderation_ids(own.stdout) == {run_id}
    assert missing.exit_code == 1
    assert "Pipeline id=999 not found" in missing.stderr
    assert missing.stdout == ""
