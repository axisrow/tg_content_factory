"""Tests for src/cli/commands/pipeline.py — CLI pipeline subcommands."""

from __future__ import annotations

import asyncio
import json
import os
import re
import sqlite3
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
import typer

from tests.helpers import cli_ns as _ns
from tg_agent.cli.commands.pipeline import _parse_target_refs, _preview_text, run
from tg_agent.database import Database
from tg_agent.services.pipeline_service import PipelineTargetRef, PipelineValidationError

_PIPELINE_INIT_DB_TARGET = "tg_agent.cli.commands.pipeline.runtime.init_db"


@pytest.mark.anyio
async def test_pipeline_edit_passes_explicit_dag_refs():
    from unittest.mock import AsyncMock, patch

    from tg_agent.cli.commands.pipeline import _pipeline_edit
    from tg_agent.cli.pipeline import requests as pipeline_requests
    from tg_agent.models import ContentPipeline

    svc = MagicMock()
    svc.get = AsyncMock(return_value=ContentPipeline(name="DAG", generate_interval_minutes=60, ab_num_variants=1))
    svc.get_sources = AsyncMock(return_value=[])
    svc.get_targets = AsyncMock(return_value=[])
    svc.update = AsyncMock(return_value=True)
    # The typed command the dispatcher hands over; its A/B fields are left unset.
    args = pipeline_requests.PipelineEditCommand(id=1, source=[1002], target=["+100|78"])
    # This test is about the update kwargs alone; db is None here.
    with patch("tg_agent.cli.pipeline.crud.enqueue_scheduler_reconcile", new=AsyncMock()):
        await _pipeline_edit(args, None, None, svc)
    kwargs = svc.update.call_args.kwargs
    assert kwargs["dag_source_channel_ids"] == [1002]
    assert kwargs["dag_target_refs"] == [PipelineTargetRef(phone="+100", dialog_id=78)]


def _read_pipeline_row(db_path: str, pipeline_id: int) -> dict:
    """Read pipeline row using a fresh sqlite3 connection (handler closes aiosqlite).

    Every caller goes on to read a field, so a missing row fails here.
    """
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    try:
        cur = conn.execute("SELECT * FROM content_pipelines WHERE id = ?", (pipeline_id,))
        row = cur.fetchone()
        assert row is not None, f"pipeline id={pipeline_id} is not in {db_path}"
        return dict(row)
    finally:
        conn.close()


def _read_run_moderation(db_path: str, run_id: int) -> str | None:
    conn = sqlite3.connect(db_path)
    try:
        cur = conn.execute("SELECT moderation_status FROM generation_runs WHERE id = ?", (run_id,))
        row = cur.fetchone()
        return row[0] if row else None
    finally:
        conn.close()


def _read_run_status(db_path: str, run_id: int) -> tuple[str | None, str | None]:
    conn = sqlite3.connect(db_path)
    try:
        cur = conn.execute(
            "SELECT status, generated_text FROM generation_runs WHERE id = ?", (run_id,)
        )
        row = cur.fetchone()
        return (row[0], row[1]) if row else (None, None)
    finally:
        conn.close()


def _count_pipelines(db_path: str) -> int:
    conn = sqlite3.connect(db_path)
    try:
        cur = conn.execute("SELECT COUNT(*) FROM content_pipelines")
        return cur.fetchone()[0]
    finally:
        conn.close()


def _exec_sql(db_path: str, statements: list[str]) -> None:
    """Run statements (DDL included) on a DB file through a fresh sqlite3 connection."""
    conn = sqlite3.connect(db_path)
    try:
        for statement in statements:
            conn.execute(statement)
        conn.commit()
    finally:
        conn.close()


def _open_db(db_path: str) -> Database:
    db = Database(db_path)
    asyncio.run(db.initialize())
    return db


def _close_db(db: Database) -> None:
    asyncio.run(db.close())


def _seed_minimal_pipeline(db_path: str, *, name: str = "P1") -> int:
    """Seed a minimal pipeline at db_path. Opens+closes its own Database.

    Uses import_json with empty source_ids/target_refs because PipelineService.add
    unconditionally validates channel/account existence (pipeline_service.py:138),
    whereas import_json has explicit `if source_ids else []` guards (lines 515-516)
    that bypass validation when the lists are empty.

    `pipeline_json={}` marks the pipeline as DAG (PipelineGraph(nodes=[], edges=[]))
    so svc.update() takes the `is_dag` branch (pipeline_service.py:210-212) and
    skips _normalize_sources entirely — needed for test_edit_renames_pipeline
    because _pipeline_ns defaults pass source=[100_001] which would otherwise be
    re-validated and rejected on the empty test DB.
    """
    from tg_agent.services.pipeline_service import PipelineService

    db = _open_db(db_path)
    try:
        svc = PipelineService(db)
        return asyncio.run(
            svc.import_json(
                {
                    "name": name,
                    "prompt_template": "generate something",
                    "source_ids": [],
                    "target_refs": [],
                    "pipeline_json": {},
                    "generate_interval_minutes": 60,
                }
            )
        )
    finally:
        _close_db(db)


def _seed_pipeline_with_graph(db_path: str, *, name: str = "DAG1", with_fetch: bool = False) -> int:
    """Seed a pipeline with a minimal DAG: source → llm_generate → publish.

    Uses the canonical PipelineNodeType values; node ids match the
    `generate_node_id(type, counter)` convention so the CLI's auto-id logic
    (see pipeline.run for `pipeline node add`) yields predictable next ids.
    Edges serialize with `from`/`to` keys via PipelineGraph.to_json.
    """
    from tg_agent.services.pipeline_service import PipelineService

    graph_dict = {
        "nodes": [
            {"id": "source_0", "type": "source", "name": "source", "config": {}},
            {
                "id": "llm_generate_0",
                "type": "llm_generate",
                "name": "llm_generate",
                "config": {"prompt_template": "x"},
            },
            {"id": "publish_0", "type": "publish", "name": "publish", "config": {}},
        ],
        "edges": [
            {"from": "source_0", "to": "llm_generate_0"},
            {"from": "llm_generate_0", "to": "publish_0"},
        ],
    }
    if with_fetch:
        graph_dict["nodes"].append({
            "id": "fetch_messages_0", "type": "fetch_messages", "name": "fetch", "config": {},
        })
        graph_dict["edges"] = [
            {"from": "source_0", "to": "fetch_messages_0"},
            {"from": "fetch_messages_0", "to": "llm_generate_0"},
            {"from": "llm_generate_0", "to": "publish_0"},
        ]
    db = _open_db(db_path)
    try:
        svc = PipelineService(db)
        return asyncio.run(
            svc.import_json(
                {
                    "name": name,
                    "prompt_template": "ignored for DAG",
                    # Empty sources/targets avoid PipelineService._normalize_sources
                    # validation against an empty Channel/Account table (see the
                    # `if source_ids else []` guards at pipeline_service.py:515-516).
                    "source_ids": [],
                    "target_refs": [],
                    "pipeline_json": graph_dict,
                    "generate_interval_minutes": 60,
                }
            )
        )
    finally:
        _close_db(db)


def _seed_generation_run(db_path: str, pipeline_id: int) -> int:
    db = _open_db(db_path)
    try:
        return asyncio.run(db.repos.generation_runs.create_run(pipeline_id, "test prompt"))
    finally:
        _close_db(db)


def _list_template_id(db_path: str) -> int | None:
    """Return the first built-in pipeline template id."""
    from tg_agent.services.pipeline_service import PipelineService

    db = _open_db(db_path)
    try:
        svc = PipelineService(db)
        templates = asyncio.run(svc.list_templates())
        return templates[0].id if templates else None
    finally:
        _close_db(db)


def _empty_db_path(tmp_path, name: str) -> str:
    """Create and initialize a fresh DB file, then close the connection."""
    db_path = str(tmp_path / name)
    db = _open_db(db_path)
    _close_db(db)
    return db_path

# ---------------------------------------------------------------------------
# _parse_target_refs — pure logic
# ---------------------------------------------------------------------------


class TestParseTargetRefs:
    def test_valid_single(self):
        result = _parse_target_refs(["+79001234567|1234567"])
        assert len(result) == 1
        assert result[0] == PipelineTargetRef(phone="+79001234567", dialog_id=1234567)

    def test_valid_multiple(self):
        result = _parse_target_refs(["phone1|100", "phone2|200"])
        assert len(result) == 2

    def test_missing_separator(self):
        with pytest.raises(PipelineValidationError, match="PHONE\\|DIALOG_ID"):
            _parse_target_refs(["no_separator"])

    def test_non_numeric_dialog_id(self):
        with pytest.raises(PipelineValidationError, match="numeric"):
            _parse_target_refs(["phone|abc"])

    def test_empty_list(self):
        assert _parse_target_refs([]) == []


# ---------------------------------------------------------------------------
# _preview_text — pure logic
# ---------------------------------------------------------------------------


class TestPreviewText:
    def test_short(self):
        assert _preview_text("hello world") == "hello world"

    def test_long_truncated(self):
        result = _preview_text("x" * 100)
        assert len(result) == 60
        assert result.endswith("...")

    def test_whitespace_collapsed(self):
        result = _preview_text("  hello   world  ")
        assert result == "hello world"

    def test_exactly_at_limit(self):
        text = "x" * 60
        assert _preview_text(text) == text


# ---------------------------------------------------------------------------
# Pipeline list
# ---------------------------------------------------------------------------


class TestPipelineList:
    def test_empty(self, cli_env, capsys):

        run(_ns(pipeline_action="list"))
        assert "No pipelines found." in capsys.readouterr().out


# ---------------------------------------------------------------------------
# Pipeline toggle / delete / show — with mock service
# ---------------------------------------------------------------------------


class TestPipelineToggle:
    def test_not_found(self, cli_env, capsys):
        # A missing target is a failure: exit 1, the reason on stderr (#1933).
        with pytest.raises(typer.Exit) as excinfo:
            run(_ns(pipeline_action="toggle", id=999))
        assert excinfo.value.exit_code == 1
        assert "not found" in capsys.readouterr().err


class TestPipelineDelete:
    def test_delete_missing_exits_1(self, cli_env, capsys):
        # Nothing was deleted: no "Deleted" line, exit 1 (#1933).
        with pytest.raises(typer.Exit) as excinfo:
            run(_ns(pipeline_action="delete", id=999))
        assert excinfo.value.exit_code == 1
        captured = capsys.readouterr()
        assert "Pipeline id=999 not found" in captured.err
        assert "Deleted" not in captured.out


class TestPipelineShow:
    def test_not_found(self, cli_env, capsys):

        with pytest.raises(typer.Exit) as excinfo:
            run(_ns(pipeline_action="show", id=999))
        assert excinfo.value.exit_code == 1
        assert "not found" in capsys.readouterr().err


# ---------------------------------------------------------------------------
# Pipeline runs
# ---------------------------------------------------------------------------


class TestPipelineRuns:
    def test_not_found(self, cli_env, capsys):

        with pytest.raises(typer.Exit) as excinfo:
            run(_ns(pipeline_action="runs", id=999, limit=10, status=None))
        assert excinfo.value.exit_code == 1
        assert "not found" in capsys.readouterr().err


class TestPipelineRunShow:
    def test_not_found(self, cli_env, capsys):

        with pytest.raises(typer.Exit) as excinfo:
            run(_ns(pipeline_action="run-show", run_id=999))
        assert excinfo.value.exit_code == 1
        assert "not found" in capsys.readouterr().err

    def test_an_orphaned_run_is_shown_but_not_as_live_work(self, cli_env, capsys):
        """#2350: a run whose pipeline is gone keeps its text readable on stdout, is
        reported as orphaned, and fails the command — it is no work to continue."""
        run_id = _create_orphan_run(cli_env)

        with pytest.raises(typer.Exit) as excinfo:
            run(_ns(pipeline_action="run-show", run_id=run_id))
        captured = capsys.readouterr()

        assert excinfo.value.exit_code == 1
        assert f"id={run_id}" in captured.out
        assert "Leftover text" in captured.out
        assert "orphaned" in captured.out
        assert f"Run id={run_id} is orphaned: pipeline id={_ORPHAN_PIPELINE_ID} not found" in captured.err


# ---------------------------------------------------------------------------
# Pipeline approve / reject
# ---------------------------------------------------------------------------


class TestPipelineApprove:
    def test_not_found(self, cli_env, capsys):

        with pytest.raises(typer.Exit) as excinfo:
            run(_ns(pipeline_action="approve", run_id=999))
        assert excinfo.value.exit_code == 1
        assert "not found" in capsys.readouterr().err

    def test_an_orphaned_run_is_refused_by_name(self, cli_env, capsys):
        """#2350: a run whose pipeline is gone is never approved — refused, not reported done."""
        run_id = _create_orphan_run(cli_env)

        with pytest.raises(typer.Exit) as excinfo:
            run(_ns(pipeline_action="approve", run_id=run_id))
        captured = capsys.readouterr()

        assert excinfo.value.exit_code == 1
        assert f"Run id={run_id} is orphaned: pipeline id={_ORPHAN_PIPELINE_ID} not found" in captured.err
        assert "Approved" not in captured.out
        assert _read_run_moderation(cli_env._db_path, run_id) == "pending"


class TestPipelineReject:
    def test_not_found(self, cli_env, capsys):

        with pytest.raises(typer.Exit) as excinfo:
            run(_ns(pipeline_action="reject", run_id=999))
        assert excinfo.value.exit_code == 1
        assert "not found" in capsys.readouterr().err

    def test_an_orphaned_run_can_still_be_rejected(self, cli_env, capsys):
        """Closing a leftover is the operator's verb, and a rejection sends nothing (#2350)."""
        run_id = _create_orphan_run(cli_env)

        run(_ns(pipeline_action="reject", run_id=run_id))

        assert f"Rejected run id={run_id}" in capsys.readouterr().out
        assert _read_run_moderation(cli_env._db_path, run_id) == "rejected"


class TestPipelineModerationView:
    def test_an_orphaned_run_is_shown_but_not_as_live_work(self, cli_env, capsys):
        """#2350: the moderation view answers like run-show for a run whose pipeline is gone."""
        run_id = _create_orphan_run(cli_env, status="approved")

        with pytest.raises(typer.Exit) as excinfo:
            run(_ns(pipeline_action="moderation-view", run_id=run_id))
        captured = capsys.readouterr()

        assert excinfo.value.exit_code == 1
        assert f"Run id={run_id} (pipeline_id={_ORPHAN_PIPELINE_ID})" in captured.out
        assert "Leftover text" in captured.out
        assert "orphaned" in captured.out
        assert f"Run id={run_id} is orphaned: pipeline id={_ORPHAN_PIPELINE_ID} not found" in captured.err


class TestPipelinePublish:
    def test_an_orphaned_run_is_refused_before_a_pool_is_opened(self, cli_env, capsys):
        """#2350: the refusal names the orphan; no Telegram pool is built for it."""
        run_id = _create_orphan_run(cli_env, status="approved")

        with patch("tg_agent.cli.runtime.init_pool", new=AsyncMock(side_effect=AssertionError("pool"))) as init_pool:
            with pytest.raises(typer.Exit) as excinfo:
                run(_ns(pipeline_action="publish", run_id=run_id))
        captured = capsys.readouterr()

        assert excinfo.value.exit_code == 1
        assert f"Run id={run_id} is orphaned: pipeline id={_ORPHAN_PIPELINE_ID} not found" in captured.err
        assert "Published" not in captured.out
        init_pool.assert_not_called()


class TestPipelineModerationList:
    def test_an_orphaned_draft_is_in_no_queue(self, cli_env, capsys):
        """#2350: a run that can be neither approved nor published is not a draft awaiting a decision."""
        live = _create_pending_run(cli_env)
        _create_orphan_run(cli_env)
        _create_orphan_run(cli_env, status="approved")

        run(_ns(pipeline_action="moderation-list", pipeline_id=None, limit=20, publishing=False))

        out = capsys.readouterr().out
        assert re.search(rf"(?m)^{live}\s", out)
        assert len(re.findall(r"(?m)^\d+\s", out)) == 1


# ---------------------------------------------------------------------------
# Pipeline bulk-approve / bulk-reject
# ---------------------------------------------------------------------------


def _create_pending_run(cli_env) -> int:
    """Create a pending generation run of pipeline 1 in the CLI DB and return its id.

    The pipeline row is made sure of first: a run under a pipeline that does not
    exist is an orphan, and an orphan is neither approved nor listed (#2350).
    """
    loop = asyncio.new_event_loop()
    try:

        async def _create() -> int:
            if await cli_env.repos.content_pipelines.get_by_id(1) is None:
                await cli_env.execute_write(
                    "INSERT INTO content_pipelines (id, name, prompt_template) VALUES (1, 'P1', 'tmpl')"
                )
            return await cli_env.repos.generation_runs.create_run(1, "tmpl")

        return loop.run_until_complete(_create())
    finally:
        loop.close()


#: A pipeline id no row was ever seeded under: a run naming it is an orphan (#2350).
_ORPHAN_PIPELINE_ID = 1900000107


def _create_orphan_run(cli_env, *, status: str = "pending") -> int:
    """A run left behind by a pipeline deleted before #2350; return its id."""
    loop = asyncio.new_event_loop()
    try:
        run_id = loop.run_until_complete(
            cli_env.repos.generation_runs.create_run(_ORPHAN_PIPELINE_ID, "leftover text")
        )
        loop.run_until_complete(cli_env.repos.generation_runs.save_result(run_id, "Leftover text", {}))
    finally:
        loop.close()
    _set_run_moderation(cli_env._db_path, run_id, status)
    return run_id


def _set_run_moderation(db_path: str, run_id: int, status: str) -> None:
    conn = sqlite3.connect(db_path)
    try:
        conn.execute("UPDATE generation_runs SET moderation_status = ? WHERE id = ?", (status, run_id))
        conn.commit()
    finally:
        conn.close()


class TestPipelineBulkApprove:
    def test_not_found_run(self, cli_env, capsys):
        # The summary stays on stdout; what was left undone fails the batch (#1951).
        with pytest.raises(typer.Exit) as excinfo:
            run(_ns(pipeline_action="bulk-approve", run_ids=[998, 999]))
        captured = capsys.readouterr()
        assert excinfo.value.exit_code == 1
        assert "Bulk approved: 0/2" in captured.out
        assert "run id=998 not found" in captured.err
        assert "run id=999 not found" in captured.err

    def test_approves_existing_runs(self, cli_env, capsys):
        rid1 = _create_pending_run(cli_env)
        rid2 = _create_pending_run(cli_env)

        run(_ns(pipeline_action="bulk-approve", run_ids=[rid1, rid2]))
        assert "Bulk approved: 2/2" in capsys.readouterr().out

        db_path = cli_env._db_path
        assert _read_run_moderation(db_path, rid1) == "approved"
        assert _read_run_moderation(db_path, rid2) == "approved"

    def test_reports_skipped_terminal_runs(self, cli_env, capsys):
        """A published run the repo refuses to flip is reported, not counted (#1661 review)."""
        rid1 = _create_pending_run(cli_env)
        rid2 = _create_pending_run(cli_env)
        _set_run_moderation(cli_env._db_path, rid2, "published")

        with pytest.raises(typer.Exit) as excinfo:
            run(_ns(pipeline_action="bulk-approve", run_ids=[rid1, rid2, 999]))
        captured = capsys.readouterr()
        # The run the repo flipped counts; the published one and the missing id
        # are named on stderr and fail the batch (#1951).
        assert excinfo.value.exit_code == 1
        assert "Bulk approved: 1/3" in captured.out
        assert f"run id={rid2} is publishing/published" in captured.err
        assert "run id=999 not found" in captured.err
        assert _read_run_moderation(cli_env._db_path, rid1) == "approved"
        assert _read_run_moderation(cli_env._db_path, rid2) == "published"

    def test_an_orphaned_run_is_left_out_and_named(self, cli_env, capsys):
        """#2350: a run whose pipeline is gone is not approved; the batch names it and fails."""
        rid1 = _create_pending_run(cli_env)
        orphan = _create_orphan_run(cli_env)

        with pytest.raises(typer.Exit) as excinfo:
            run(_ns(pipeline_action="bulk-approve", run_ids=[rid1, orphan]))
        captured = capsys.readouterr()

        assert excinfo.value.exit_code == 1
        assert "Bulk approved: 1/2" in captured.out
        assert f"run id={orphan} is orphaned: pipeline id={_ORPHAN_PIPELINE_ID} not found" in captured.err
        assert _read_run_moderation(cli_env._db_path, rid1) == "approved"
        assert _read_run_moderation(cli_env._db_path, orphan) == "pending"

    def test_atomic_on_midbatch_failure(self, cli_env, capsys):
        """RED→GREEN (#1041): a mid-batch failure leaves NO run approved.

        The pre-fix CLI loop autocommitted one set_moderation_status per id, so
        a crash partway through left earlier ids approved with no rollback. The
        atomic path wraps the survivors in one transaction — proven here by
        letting the first row's UPDATE apply for real, then exploding on the second.
        """
        rid1 = _create_pending_run(cli_env)
        rid2 = _create_pending_run(cli_env)

        conn = cli_env.db
        real_execute = conn.execute
        updates = 0

        async def exploding_execute(sql, *args, **kwargs):
            nonlocal updates
            if sql.startswith("UPDATE generation_runs SET moderation_status"):
                updates += 1
                if updates == 2:
                    raise RuntimeError("simulated mid-batch crash")
            return await real_execute(sql, *args, **kwargs)

        conn.execute = exploding_execute
        try:
            with pytest.raises(RuntimeError, match="mid-batch"):
                run(_ns(pipeline_action="bulk-approve", run_ids=[rid1, rid2]))
        finally:
            conn.execute = real_execute
        assert updates == 2

        db_path = cli_env._db_path
        assert _read_run_moderation(db_path, rid1) == "pending"
        assert _read_run_moderation(db_path, rid2) == "pending"


class TestPipelineBulkReject:
    def test_not_found_run(self, cli_env, capsys):
        with pytest.raises(typer.Exit) as excinfo:
            run(_ns(pipeline_action="bulk-reject", run_ids=[998, 999]))
        captured = capsys.readouterr()
        assert excinfo.value.exit_code == 1
        assert "Bulk rejected: 0/2" in captured.out
        assert "run id=998 not found" in captured.err
        assert "run id=999 not found" in captured.err

    def test_rejects_existing_runs(self, cli_env, capsys):
        rid1 = _create_pending_run(cli_env)
        rid2 = _create_pending_run(cli_env)

        run(_ns(pipeline_action="bulk-reject", run_ids=[rid1, rid2]))
        assert "Bulk rejected: 2/2" in capsys.readouterr().out

        db_path = cli_env._db_path
        assert _read_run_moderation(db_path, rid1) == "rejected"
        assert _read_run_moderation(db_path, rid2) == "rejected"

    def test_reports_skipped_terminal_runs(self, cli_env, capsys):
        """A published run the repo refuses to flip is reported, not counted (#1661 review)."""
        rid1 = _create_pending_run(cli_env)
        rid2 = _create_pending_run(cli_env)
        _set_run_moderation(cli_env._db_path, rid2, "published")

        with pytest.raises(typer.Exit) as excinfo:
            run(_ns(pipeline_action="bulk-reject", run_ids=[rid1, rid2]))
        captured = capsys.readouterr()
        assert excinfo.value.exit_code == 1
        assert "Bulk rejected: 1/2" in captured.out
        assert f"run id={rid2} is publishing/published" in captured.err
        assert _read_run_moderation(cli_env._db_path, rid1) == "rejected"
        assert _read_run_moderation(cli_env._db_path, rid2) == "published"


# ---------------------------------------------------------------------------
# Pipeline queue
# ---------------------------------------------------------------------------


class TestPipelineQueue:
    def test_not_found(self, cli_env, capsys):

        with pytest.raises(typer.Exit) as excinfo:
            run(_ns(pipeline_action="queue", id=999, limit=10))
        assert excinfo.value.exit_code == 1
        assert "not found" in capsys.readouterr().err


# ---------------------------------------------------------------------------
# Pipeline add — validation errors
# ---------------------------------------------------------------------------


class TestPipelineAddLegacyErrors:
    def test_missing_prompt_template(self, cli_env, capsys):

        with pytest.raises(typer.Exit) as excinfo:
            run(_ns(
                pipeline_action="add",
                name="test",
                json_file=None,
                node_specs=None,
                prompt_template=None,
                source=[100],
                target=["phone|123"],
                llm_model=None,
                image_model=None,
                interval=60,
                publish_mode="manual",
                generation_backend="search",
                inactive=False,
                run_after=False,
            ))
        assert excinfo.value.exit_code == 1
        assert "--prompt-template is required" in capsys.readouterr().err

    def test_missing_source(self, cli_env, capsys):

        with pytest.raises(typer.Exit) as excinfo:
            run(_ns(
                pipeline_action="add",
                name="test",
                json_file=None,
                node_specs=None,
                prompt_template="test prompt",
                source=None,
                target=["phone|123"],
                llm_model=None,
                image_model=None,
                interval=60,
                publish_mode="manual",
                generation_backend="search",
                inactive=False,
                run_after=False,
            ))
        assert excinfo.value.exit_code == 1
        assert "--source is required" in capsys.readouterr().err

    def test_missing_target(self, cli_env, capsys):

        with pytest.raises(typer.Exit) as excinfo:
            run(_ns(
                pipeline_action="add",
                name="test",
                json_file=None,
                node_specs=None,
                prompt_template="test prompt",
                source=[100],
                target=None,
                llm_model=None,
                image_model=None,
                interval=60,
                publish_mode="manual",
                generation_backend="search",
                inactive=False,
                run_after=False,
            ))
        assert excinfo.value.exit_code == 1
        assert "--target is required" in capsys.readouterr().err


# ---------------------------------------------------------------------------
# Pipeline refinement-steps
# ---------------------------------------------------------------------------


class TestPipelineRefinementSteps:
    def test_not_found(self, cli_env, capsys):
        with pytest.raises(typer.Exit) as excinfo:
            run(_ns(pipeline_action="refinement-steps", id=999, steps_json=None))
        assert excinfo.value.exit_code == 1
        assert "not found" in capsys.readouterr().err


# ---------------------------------------------------------------------------
# Pipeline dry-run-count
# ---------------------------------------------------------------------------


class TestPipelineDryRunCount:
    def test_dry_run_count(self, cli_env, capsys):

        run(_ns(
            pipeline_action="dry-run-count",
            source=[100],
            since_value=1,
            since_unit="d",
        ))
        out = capsys.readouterr().out
        assert "Messages found:" in out

    def test_dry_run_count_source_accepts_the_marked_id(self, cli_env, capsys):
        """#2358: ``--source -100<bare>`` counts the channel stored under the bare
        id; it used to answer "Messages found: 0" with exit 0."""
        from datetime import datetime, timezone

        from tg_agent.models import Channel, Message

        asyncio.run(cli_env.add_channel(Channel(channel_id=1001900190, title="MarkedSource")))
        asyncio.run(
            cli_env.insert_message(
                Message(
                    channel_id=1001900190,
                    message_id=1,
                    text="source post",
                    date=datetime.now(timezone.utc).replace(tzinfo=None),
                )
            )
        )

        run(_ns(
            pipeline_action="dry-run-count",
            source=[-1001001900190],
            since_value=720,
            since_unit="h",
        ))
        out = capsys.readouterr().out
        assert "Messages found: 1" in out
        assert "sources=[-1001001900190]" in out


# ---------------------------------------------------------------------------
# Pipeline graph
# ---------------------------------------------------------------------------


class TestPipelineGraph:
    def test_not_found(self, cli_env, capsys):

        with pytest.raises(typer.Exit) as excinfo:
            run(_ns(pipeline_action="graph", id=999))
        assert excinfo.value.exit_code == 1
        assert "not found" in capsys.readouterr().err


# ---------------------------------------------------------------------------
# RW-DB happy-path tests (gap-filling for issue #577)
# ---------------------------------------------------------------------------


def _pipeline_ns(action, **overrides):
    """Build a pipeline-action Namespace prefilled with the most common defaults."""
    defaults = {
        "pipeline_action": action,
        # `add` defaults
        "name": "P-test",
        "json_file": None,
        "node_specs": None,
        "prompt_template": "do a thing",
        "source": None if action == "edit" else [100_001],
        "target": None if action == "edit" else ["+70000000001|1"],
        "llm_model": None,
        "image_model": None,
        "interval": 60,
        "publish_mode": "moderated",
        "generation_backend": "chain",
        "inactive": False,
        "run_after": False,
        "since_value": 24,
        "since_unit": "h",
        # `add`/`edit` A/B testing defaults (issue #1068)
        "ab_variants": None,
        "ab_auto_select": None,
        "edge": None,
        "node_configs": None,
        # `edit` defaults (id resolved per test)
        "active": None,
        # `refinement-steps`
        "steps_json": None,
        # `filter` defaults
        "filter_action": None,
        "message_kinds": None,
        "service_actions": None,
        "media_types": None,
        "sender_kinds": None,
        "keywords": None,
        "regex": None,
        "forwarded": None,
        "has_text": None,
        # `node`/`edge`
        "node_action": None,
        "edge_action": None,
    }
    defaults.update(overrides)
    return _ns(**defaults)


def _pipeline_cli_run(db_path: str, cli_init_patch, ns):
    """Open a fresh Database at db_path, run pipeline command, then close.

    cli_init_patch with fresh_database=True asks the handler to open its own
    Database internally and closes it on exit, but it still needs a Database
    object to derive the file path from. So we open one here, hand it over,
    and close it after the handler returns.
    """
    db = _open_db(db_path)
    try:
        with cli_init_patch(db, _PIPELINE_INIT_DB_TARGET, fresh_database=True):
            run(ns)
    finally:
        _close_db(db)


def _edit_ns(**overrides):
    """The namespace `pipeline edit` hands over: every option is unset unless named."""
    defaults = {
        "name": None,
        "interval": None,
        "publish_mode": None,
        "generation_backend": None,
        "prompt_template": None,
    }
    defaults.update(overrides)
    return _pipeline_ns("edit", **defaults)


class TestPipelineAddRW:
    def test_add_minimal_dag(self, tmp_path, cli_init_patch, capsys):
        """Use DAG mode (--node) so the CLI takes the import_json branch and
        passes an empty source_ids list — avoids _normalize_sources validation
        on a fresh DB without seeded channels/accounts.
        """
        db_path = _empty_db_path(tmp_path, "pipeline_add.db")

        _pipeline_cli_run(
            db_path,
            cli_init_patch,
            _pipeline_ns(
                "add",
                name="happy",
                node_specs=["source", "llm_generate:prompt_template=x", "publish"],
                source=None,
                target=None,
                prompt_template=None,
            ),
        )

        assert _count_pipelines(db_path) == 1
        out = capsys.readouterr().out
        assert "Added pipeline" in out and "happy" in out


    def test_add_refuses_a_duplicate_name(self, tmp_path, cli_init_patch, capsys):
        """`pipeline add --name dup` twice (the case PR 2385 excluded): the second
        add is refused with the id of the pipeline that holds the name, and the
        store keeps one row — a second pipeline of one name cannot be told apart."""
        db_path = _empty_db_path(tmp_path, "pipeline_add_dup_name.db")
        add = _pipeline_ns(
            "add",
            name="dup",
            node_specs=["source", "publish"],
            source=None,
            target=None,
            prompt_template=None,
        )
        _pipeline_cli_run(db_path, cli_init_patch, add)

        with pytest.raises(typer.Exit) as excinfo:
            _pipeline_cli_run(db_path, cli_init_patch, add)
        assert excinfo.value.exit_code == 1
        assert "id=1" in capsys.readouterr().err
        assert _count_pipelines(db_path) == 1


class TestPipelineEditRW:
    def test_edit_renames_pipeline(self, tmp_path, cli_init_patch, capsys):
        db_path = _empty_db_path(tmp_path, "pipeline_edit.db")
        pid = _seed_minimal_pipeline(db_path, name="OldName")

        _pipeline_cli_run(
            db_path, cli_init_patch, _pipeline_ns("edit", id=pid, name="NewName")
        )

        row = _read_pipeline_row(db_path, pid)
        assert row is not None and row["name"] == "NewName"
        assert "Updated pipeline" in capsys.readouterr().out

    def test_edit_keeps_the_account_and_the_publish_times(self, tmp_path, cli_init_patch, capsys):
        """#2109: `pipeline edit` has no option for the account or for the publish
        times, so a rename and an explicit change of another field both leave them
        as the import wrote them."""
        db_path = _empty_db_path(tmp_path, "pipeline_edit_keeps_fields.db")
        source_path = tmp_path / "source.json"
        source_path.write_text(
            json.dumps(
                {
                    "name": "Probe",
                    "prompt_template": "from file",
                    "source_ids": [],
                    "target_refs": [],
                    "pipeline_json": {},
                    "account_phone": "+70000000001",
                    "publish_times": '["09:00"]',
                    "generate_interval_minutes": 17,
                }
            ),
            encoding="utf-8",
        )
        _pipeline_cli_run(db_path, cli_init_patch, _pipeline_ns("import", file=str(source_path), name=None))

        def stored() -> tuple:
            row = _read_pipeline_row(db_path, 1)
            return (
                row["name"],
                row["account_phone"],
                row["publish_times"],
                row["generate_interval_minutes"],
            )

        _pipeline_cli_run(db_path, cli_init_patch, _edit_ns(id=1, name="Renamed"))
        assert stored() == ("Renamed", "+70000000001", '["09:00"]', 17)
        assert "Updated pipeline" in capsys.readouterr().out

        # An explicit change of one field writes that field and nothing else.
        _pipeline_cli_run(db_path, cli_init_patch, _edit_ns(id=1, interval=42))
        assert stored() == ("Renamed", "+70000000001", '["09:00"]', 42)
        assert "Updated pipeline" in capsys.readouterr().out


class TestPipelineToggleRW:
    def test_toggle_flips_active(self, tmp_path, cli_init_patch, capsys):
        db_path = _empty_db_path(tmp_path, "pipeline_toggle.db")
        pid = _seed_minimal_pipeline(db_path)
        original = _read_pipeline_row(db_path, pid)["is_active"]

        _pipeline_cli_run(db_path, cli_init_patch, _pipeline_ns("toggle", id=pid))

        after = _read_pipeline_row(db_path, pid)["is_active"]
        assert after != original
        assert "Toggled pipeline" in capsys.readouterr().out


def _seed_action_log(db_path: str, pipeline_id: int) -> None:
    """One ledger row of a node action the pipeline took (#471)."""
    db = _open_db(db_path)
    try:
        asyncio.run(db.repos.pipeline_action_log.log_action(pipeline_id, "react_0", "react", 1001, 7))
    finally:
        _close_db(db)


def _seed_pipeline_task(db_path: str, payload) -> int:
    """A queued task whose payload names a pipeline; return its id."""
    from tg_agent.models import CollectionTaskType

    db = _open_db(db_path)
    try:
        task_type = {
            "pipeline_run": CollectionTaskType.PIPELINE_RUN,
            "content_generate": CollectionTaskType.CONTENT_GENERATE,
            "content_publish": CollectionTaskType.CONTENT_PUBLISH,
        }[payload.task_kind]
        return asyncio.run(db.repos.tasks.create_generic_task(task_type, payload=payload))
    finally:
        _close_db(db)


def _read_task(db_path: str, task_id: int) -> tuple[str, str | None]:
    conn = sqlite3.connect(db_path)
    try:
        cur = conn.execute("SELECT status, note FROM collection_tasks WHERE id = ?", (task_id,))
        row = cur.fetchone()
        assert row is not None
        return row[0], row[1]
    finally:
        conn.close()


def _count_action_log(db_path: str, pipeline_id: int) -> int:
    conn = sqlite3.connect(db_path)
    try:
        cur = conn.execute("SELECT COUNT(*) FROM pipeline_action_log WHERE pipeline_id = ?", (pipeline_id,))
        return cur.fetchone()[0]
    finally:
        conn.close()


class TestPipelineDeleteRW:
    def test_delete_takes_the_runs_the_action_log_and_the_tasks_with_it(self, tmp_path, cli_init_patch, capsys):
        """#2350: the pipeline's runs, action log and queued tasks go with it — a worker
        start finds nothing of it left to fail with "Pipeline id=… not found"."""
        from datetime import datetime, timezone

        from tg_agent.models import (
            ContentGenerateTaskPayload,
            ContentPublishTaskPayload,
            PipelineRunTaskPayload,
        )

        db_path = _empty_db_path(tmp_path, "pipeline_delete_rw.db")
        pid = _seed_minimal_pipeline(db_path)
        run_id = _seed_generation_run(db_path, pid)
        _seed_action_log(db_path, pid)
        queued = [
            _seed_pipeline_task(db_path, PipelineRunTaskPayload(pipeline_id=pid)),
            _seed_pipeline_task(db_path, ContentGenerateTaskPayload(pipeline_id=pid)),
            _seed_pipeline_task(db_path, ContentPublishTaskPayload(pipeline_id=pid)),
        ]

        _pipeline_cli_run(db_path, cli_init_patch, _pipeline_ns("delete", id=pid))

        assert f"Deleted pipeline id={pid}" in capsys.readouterr().out
        assert _count_pipelines(db_path) == 0
        assert _read_run_moderation(db_path, run_id) is None
        assert _count_action_log(db_path, pid) == 0
        for task_id in queued:
            status, note = _read_task(db_path, task_id)
            assert status == "cancelled"
            assert note is not None and f"Pipeline id={pid} deleted" in note
        # The worker's queue hands out nothing of the pipeline any more.
        db = _open_db(db_path)
        try:
            tasks = db.repos.tasks
            claimed = asyncio.run(
                tasks.claim_next_due_generic_task(
                    datetime.now(timezone.utc), ["pipeline_run", "content_generate", "content_publish"]
                )
            )
        finally:
            _close_db(db)
        assert claimed is None

    def test_deleted_pipeline_and_run_ids_are_never_handed_out_again(self, tmp_path, cli_init_patch, capsys):
        """#2350 review: both ids are a plain INTEGER PRIMARY KEY — deleting the
        highest row handed its id to the next insert. A legacy orphan run kept
        pointing at a deleted pipeline reappeared as the new pipeline's
        moderation queue, and a generation coroutine saving by run id after its
        pipeline was deleted overwrote a stranger's run. AUTOINCREMENT retires
        the highest id ever used: create-after-delete lands above it, and an
        orphan of the old id stays invisible to the new pipeline."""
        db_path = _empty_db_path(tmp_path, "pipeline_id_reuse.db")
        pid = _seed_minimal_pipeline(db_path)
        run_id = _seed_generation_run(db_path, pid)

        _pipeline_cli_run(db_path, cli_init_patch, _pipeline_ns("delete", id=pid))
        assert _count_pipelines(db_path) == 0

        # A legacy orphan run of the dead pipeline (an older build deleted the
        # pipeline without its runs), and a fresh pipeline created after it.
        db = _open_db(db_path)
        try:
            asyncio.run(
                db.execute_write(
                    "INSERT INTO generation_runs (pipeline_id, status) VALUES (?, 'approved')",
                    (pid,),
                )
            )
        finally:
            _close_db(db)
        new_pid = _seed_minimal_pipeline(db_path)
        new_run_id = _seed_generation_run(db_path, new_pid)

        assert new_pid > pid  # the deleted id is retired, not handed out again
        assert new_run_id > run_id
        # The orphan does not reappear in the new pipeline's queues.
        db = _open_db(db_path)
        try:
            runs = db.repos.generation_runs
            pending = asyncio.run(runs.list_pending_moderation(pipeline_id=new_pid))
            assert [r.id for r in pending] == [new_run_id]
        finally:
            _close_db(db)

    def test_delete_is_refused_while_a_run_is_publishing(self, tmp_path, cli_init_patch, capsys):
        """#2350: a claimed run's send may already be out — nothing is deleted until its record is in."""
        db_path = _empty_db_path(tmp_path, "pipeline_delete_publishing.db")
        pid = _seed_minimal_pipeline(db_path)
        run_id = _seed_generation_run(db_path, pid)
        _claim_run_for_publish(db_path, run_id)

        with pytest.raises(typer.Exit) as excinfo:
            _pipeline_cli_run(db_path, cli_init_patch, _pipeline_ns("delete", id=pid))
        captured = capsys.readouterr()

        assert excinfo.value.exit_code == 1
        assert f"Pipeline id={pid}" in captured.err
        assert f"run id={run_id}" in captured.err
        assert "Deleted" not in captured.out
        assert _count_pipelines(db_path) == 1
        assert _read_run_moderation(db_path, run_id) == "publishing"

    def test_delete_is_refused_while_a_run_is_generating(self, tmp_path, cli_init_patch, capsys):
        """#2350 review: a run whose LLM call is in flight hands its rowid to the next
        run on reuse, and the stale save of the interrupted call would overwrite a
        foreign run. Nothing is deleted; the delete works once the run is terminal."""
        db_path = _empty_db_path(tmp_path, "pipeline_delete_generating.db")
        pid = _seed_minimal_pipeline(db_path)
        run_id = _seed_generation_run(db_path, pid)
        conn = sqlite3.connect(db_path)
        try:
            conn.execute("UPDATE generation_runs SET status = 'running' WHERE id = ?", (run_id,))
            conn.commit()
        finally:
            conn.close()

        with pytest.raises(typer.Exit) as excinfo:
            _pipeline_cli_run(db_path, cli_init_patch, _pipeline_ns("delete", id=pid))
        captured = capsys.readouterr()

        assert excinfo.value.exit_code == 1
        assert f"Pipeline id={pid} has run id={run_id} still generating" in captured.err
        assert "Deleted" not in captured.out
        assert _count_pipelines(db_path) == 1

        conn = sqlite3.connect(db_path)
        try:
            conn.execute("UPDATE generation_runs SET status = 'completed' WHERE id = ?", (run_id,))
            conn.commit()
        finally:
            conn.close()
        _pipeline_cli_run(db_path, cli_init_patch, _pipeline_ns("delete", id=pid))
        assert f"Deleted pipeline id={pid}" in capsys.readouterr().out
        assert _count_pipelines(db_path) == 0


class TestPipelineApproveRW:
    def test_approve_marks_run_approved(self, tmp_path, cli_init_patch, capsys):
        db_path = _empty_db_path(tmp_path, "pipeline_approve.db")
        pid = _seed_minimal_pipeline(db_path)
        run_id = _seed_generation_run(db_path, pid)

        _pipeline_cli_run(
            db_path, cli_init_patch, _pipeline_ns("approve", run_id=run_id)
        )

        assert _read_run_moderation(db_path, run_id) == "approved"
        assert f"Approved run id={run_id}" in capsys.readouterr().out


class TestPipelineRejectRW:
    def test_reject_marks_run_rejected(self, tmp_path, cli_init_patch, capsys):
        db_path = _empty_db_path(tmp_path, "pipeline_reject.db")
        pid = _seed_minimal_pipeline(db_path)
        run_id = _seed_generation_run(db_path, pid)

        _pipeline_cli_run(db_path, cli_init_patch, _pipeline_ns("reject", run_id=run_id))

        assert _read_run_moderation(db_path, run_id) == "rejected"
        assert f"Rejected run id={run_id}" in capsys.readouterr().out


class TestPipelineModerationOfAPublishedRun:
    """#2024: the single commands answer like the bulk ones for a run that is publishing/published."""

    @pytest.mark.parametrize("status", ["publishing", "published"])
    @pytest.mark.parametrize("action", ["approve", "reject"])
    def test_refused_and_not_reported_done(self, tmp_path, cli_init_patch, capsys, action, status):
        db_path = _empty_db_path(tmp_path, f"pipeline_{action}_{status}.db")
        pid = _seed_minimal_pipeline(db_path)
        run_id = _seed_generation_run(db_path, pid)
        _set_run_moderation(db_path, run_id, status)

        with pytest.raises(typer.Exit) as excinfo:
            _pipeline_cli_run(db_path, cli_init_patch, _pipeline_ns(action, run_id=run_id))
        captured = capsys.readouterr()

        assert excinfo.value.exit_code == 1
        assert f"Run id={run_id} is publishing/published" in captured.err
        assert "Approved run" not in captured.out
        assert "Rejected run" not in captured.out
        assert _read_run_moderation(db_path, run_id) == status

    def test_a_run_nothing_was_sent_for_is_decided_again(self, tmp_path, cli_init_patch, capsys):
        """Control: a rejected draft can still be approved; only the publish states are final."""
        db_path = _empty_db_path(tmp_path, "pipeline_redecided.db")
        pid = _seed_minimal_pipeline(db_path)
        run_id = _seed_generation_run(db_path, pid)

        _pipeline_cli_run(db_path, cli_init_patch, _pipeline_ns("reject", run_id=run_id))
        _pipeline_cli_run(db_path, cli_init_patch, _pipeline_ns("approve", run_id=run_id))

        out = capsys.readouterr().out
        assert f"Rejected run id={run_id}" in out
        assert f"Approved run id={run_id}" in out
        assert _read_run_moderation(db_path, run_id) == "approved"


def _claim_run_for_publish(db_path: str, run_id: int, *, in_flight: str | None = None) -> None:
    """Put a run into the state ``claim_for_publish`` writes (``publishing``).

    ``in_flight`` adds the mark of a send that left and was never recorded.
    """
    db = _open_db(db_path)
    try:
        repo = db.repos.generation_runs
        assert asyncio.run(repo.set_moderation_status(run_id, "approved")) == 1
        assert asyncio.run(repo.claim_for_publish(run_id, "approved")) is True
        if in_flight is not None:
            asyncio.run(repo.mark_publish_in_flight(run_id, in_flight))
    finally:
        _close_db(db)


class TestPipelineModerationListPublishing:
    """#2344: a claimed run is in no moderation queue; `--publishing` is where it is listed."""

    def test_names_the_claimed_run_and_only_it(self, tmp_path, cli_init_patch, capsys):
        db_path = _empty_db_path(tmp_path, "pipeline_publishing_list.db")
        pid = _seed_minimal_pipeline(db_path)
        run_id = _seed_generation_run(db_path, pid)
        queued_id = _seed_generation_run(db_path, pid)
        _claim_run_for_publish(db_path, run_id)

        _pipeline_cli_run(
            db_path,
            cli_init_patch,
            _pipeline_ns("moderation-list", pipeline_id=None, limit=20, publishing=True),
        )

        out = capsys.readouterr().out
        assert f"run id={run_id} pipeline={pid} publishing since" in out
        assert f"run id={queued_id}" not in out
        assert "has no recorded outcome" not in out

    def test_names_a_send_with_no_recorded_outcome(self, tmp_path, cli_init_patch, capsys):
        """#1383 through #2344: a claim whose send may be out names the target, for the operator to check."""
        target = "+79000000001:-1001900182"
        db_path = _empty_db_path(tmp_path, "pipeline_publishing_unaccounted.db")
        pid = _seed_minimal_pipeline(db_path)
        run_id = _seed_generation_run(db_path, pid)
        _claim_run_for_publish(db_path, run_id, in_flight=target)

        _pipeline_cli_run(
            db_path, cli_init_patch, _pipeline_ns("moderation-list", pipeline_id=None, limit=20, publishing=True)
        )

        out = capsys.readouterr().out
        assert f"run id={run_id} pipeline={pid} publishing since" in out
        assert f"a send to {target} has no recorded outcome" in out
        assert "is kept" not in out

    def test_names_a_claim_with_no_holder_on_record(self, tmp_path, cli_init_patch, capsys):
        """A legacy guarded claim (no holder on the row) is kept and named for
        reconciliation — it is never released by age (#2344)."""
        db_path = _empty_db_path(tmp_path, "pipeline_publishing_legacy.db")
        pid = _seed_minimal_pipeline(db_path)
        run_id = _seed_generation_run(db_path, pid)
        _claim_run_for_publish(db_path, run_id)
        db = _open_db(db_path)
        try:
            asyncio.run(db.execute_write(
                "UPDATE generation_runs SET metadata = json_remove(metadata, '$.publish_claim') WHERE id = ?",
                (run_id,),
            ))
        finally:
            _close_db(db)

        _pipeline_cli_run(
            db_path, cli_init_patch, _pipeline_ns("moderation-list", pipeline_id=None, limit=20, publishing=True)
        )

        out = capsys.readouterr().out
        assert f"run id={run_id} pipeline={pid} publishing since" in out
        assert "claim has no recorded holder" in out

    def test_names_a_claim_whose_holder_cannot_be_judged(self, tmp_path, cli_init_patch, capsys):
        """A holder without a verifiable pair — the identity read failed at claim
        time — is not a lease the sweep can judge: it is kept and named, never
        released by age (#2344 review)."""
        db_path = _empty_db_path(tmp_path, "pipeline_publishing_unjudgeable.db")
        pid = _seed_minimal_pipeline(db_path)
        run_id = _seed_generation_run(db_path, pid)
        _claim_run_for_publish(db_path, run_id)
        db = _open_db(db_path)
        try:
            asyncio.run(db.repos.generation_runs.set_metadata(
                run_id,
                {"publish_claim": {"pid": os.getpid(), "start_identity": None, "previous_status": "approved"}},
            ))
        finally:
            _close_db(db)

        _pipeline_cli_run(
            db_path, cli_init_patch, _pipeline_ns("moderation-list", pipeline_id=None, limit=20, publishing=True)
        )

        out = capsys.readouterr().out
        assert f"run id={run_id} pipeline={pid} publishing since" in out
        assert "claim holder cannot be judged (no verifiable identity)" in out

    def test_after_the_release_the_run_reads_in_the_moderation_queue_again(self, tmp_path, cli_init_patch, capsys):
        """The post-sweep output, pinned: the released claim is in no `--publishing`
        list and back in the moderation queue, its send quarantined as unconfirmed."""
        target = "+79000000001:-1001900182"
        db_path = _empty_db_path(tmp_path, "pipeline_publishing_released.db")
        pid = _seed_minimal_pipeline(db_path)
        run_id = _seed_generation_run(db_path, pid)
        _claim_run_for_publish(db_path, run_id, in_flight=target)
        db = _open_db(db_path)
        try:
            asyncio.run(db.repos.generation_runs.set_metadata(
                run_id,
                {"publish_claim": {"pid": os.getpid(), "start_identity": "0", "previous_status": "approved"}},
            ))
            asyncio.run(db.execute_write(
                "UPDATE generation_runs SET updated_at = datetime('now', '-11 minutes') WHERE id = ?",
                (run_id,),
            ))
            assert asyncio.run(db.repos.generation_runs.release_expired_publish_claims()) == 1
        finally:
            _close_db(db)

        _pipeline_cli_run(
            db_path, cli_init_patch, _pipeline_ns("moderation-list", pipeline_id=None, limit=20, publishing=True)
        )
        assert "No runs are publishing." in capsys.readouterr().out

        _pipeline_cli_run(db_path, cli_init_patch, _pipeline_ns("moderation-list", pipeline_id=None, limit=20))
        out = capsys.readouterr().out
        assert "approved" in out  # the run reads in the moderation queue again
        assert _read_run_moderation(db_path, run_id) == "approved"
        db = _open_db(db_path)
        try:
            row = asyncio.run(db.repos.generation_runs.get(run_id))
            assert row is not None and (row.metadata or {}).get("unconfirmed_targets") == [target]
        finally:
            _close_db(db)

    def test_names_only_the_pipeline_asked_for(self, tmp_path, cli_init_patch, capsys):
        db_path = _empty_db_path(tmp_path, "pipeline_publishing_pipeline.db")
        pid = _seed_minimal_pipeline(db_path)
        other_pid = _seed_minimal_pipeline(db_path, name="P2")
        run_id = _seed_generation_run(db_path, pid)
        other_run_id = _seed_generation_run(db_path, other_pid)
        _claim_run_for_publish(db_path, run_id)
        _claim_run_for_publish(db_path, other_run_id)

        _pipeline_cli_run(
            db_path, cli_init_patch, _pipeline_ns("moderation-list", pipeline_id=pid, limit=20, publishing=True)
        )

        out = capsys.readouterr().out
        assert f"run id={run_id} pipeline={pid} publishing since" in out
        assert f"run id={other_run_id}" not in out

    def test_no_run_is_publishing(self, tmp_path, cli_init_patch, capsys):
        db_path = _empty_db_path(tmp_path, "pipeline_publishing_none.db")
        _seed_minimal_pipeline(db_path)

        _pipeline_cli_run(
            db_path, cli_init_patch, _pipeline_ns("moderation-list", pipeline_id=None, limit=20, publishing=True)
        )

        assert "No runs are publishing." in capsys.readouterr().out

    def test_without_the_flag_the_moderation_queue_is_unchanged(self, tmp_path, cli_init_patch, capsys):
        """The default selection stays the moderation queue: a claimed run is not in it."""
        db_path = _empty_db_path(tmp_path, "pipeline_publishing_default.db")
        pid = _seed_minimal_pipeline(db_path)
        run_id = _seed_generation_run(db_path, pid)
        _claim_run_for_publish(db_path, run_id)

        _pipeline_cli_run(db_path, cli_init_patch, _pipeline_ns("moderation-list", pipeline_id=None, limit=20))

        assert "No pending moderation runs." in capsys.readouterr().out

    def test_the_flag_reaches_the_request(self):
        """Typer carries `--publishing` into the typed request."""
        from typer.testing import CliRunner

        from tg_agent.cli.typer_app import app

        dispatch = MagicMock()
        with (
            patch("tg_agent.cli.typer_commands.pipeline_cmd._dispatch", dispatch),
            patch("tg_agent.cli.typer_commands.run_async", side_effect=lambda coro: coro.close()),
        ):
            result = CliRunner().invoke(app, ["pipeline", "moderation-list", "--publishing", "--limit", "5"])

        assert result.exit_code == 0, result.output
        request = dispatch.call_args.args[0]
        assert request.pipeline_action == "moderation-list"
        assert request.publishing is True
        assert request.limit == 5


class TestPipelineRefinementStepsRW:
    def test_set_steps_persists_json(self, tmp_path, cli_init_patch, capsys):
        db_path = _empty_db_path(tmp_path, "pipeline_refine.db")
        pid = _seed_minimal_pipeline(db_path)

        steps = [{"instruction": "polish"}, {"instruction": "translate"}]
        _pipeline_cli_run(
            db_path,
            cli_init_patch,
            _pipeline_ns("refinement-steps", id=pid, steps_json=json.dumps(steps)),
        )

        row = _read_pipeline_row(db_path, pid)
        assert row is not None
        assert json.loads(row["refinement_steps"]) == steps
        out = capsys.readouterr().out
        assert f"Set 2 refinement step(s) for pipeline id={pid}" in out

    def test_a_pipeline_without_steps_reads_as_an_empty_json_array(self, tmp_path, cli_init_patch, capsys):
        """#2348: the read answers a JSON document whatever the pipeline holds — `[]`
        for one without steps, not a sentence a parser of the output fails on."""
        db_path = _empty_db_path(tmp_path, "pipeline_refine_none.db")
        pid = _seed_minimal_pipeline(db_path)

        _pipeline_cli_run(db_path, cli_init_patch, _pipeline_ns("refinement-steps", id=pid))

        assert json.loads(capsys.readouterr().out) == []

    @pytest.mark.parametrize(
        "steps_json",
        [
            pytest.param('["Clean up {text}"]', id="string-element"),
            pytest.param(
                '[{"name": "copy edit", "prompt": "Clean up {text}"}, "Clean up {text}"]',
                id="object-and-string",
            ),
        ],
    )
    def test_set_steps_refuses_an_element_that_is_not_an_object(self, tmp_path, cli_init_patch, capsys, steps_json):
        """#2021, the other writer of the column: a stored non-object fails the
        ContentPipeline model exactly like a stored object does."""
        db_path = _empty_db_path(tmp_path, "pipeline_refine_shape.db")
        pid = _seed_minimal_pipeline(db_path, name="Good")

        with pytest.raises(typer.Exit) as excinfo:
            _pipeline_cli_run(
                db_path,
                cli_init_patch,
                _pipeline_ns("refinement-steps", id=pid, steps_json=steps_json),
            )
        captured = capsys.readouterr()
        assert excinfo.value.exit_code == 1
        assert "refinement_steps" in captured.err
        assert _read_pipeline_row(db_path, pid)["refinement_steps"] is None

        _pipeline_cli_run(db_path, cli_init_patch, _pipeline_ns("list"))
        assert "Good" in capsys.readouterr().out


class TestPipelineImportRW:
    def test_import_creates_pipeline(self, tmp_path, cli_init_patch, capsys):
        db_path = _empty_db_path(tmp_path, "pipeline_import.db")

        payload_path = tmp_path / "pipeline.json"
        payload_path.write_text(
            json.dumps(
                {
                    "name": "FromFile",
                    "prompt_template": "from file",
                    # Empty source_ids/target_refs bypass _normalize_sources/_targets
                    # validation; the test only verifies that import wires a pipeline
                    # row into content_pipelines, not the relation tables.
                    "source_ids": [],
                    "target_refs": [],
                    "generate_interval_minutes": 60,
                }
            )
        )

        _pipeline_cli_run(
            db_path,
            cli_init_patch,
            _pipeline_ns("import", file=str(payload_path), name=None),
        )

        assert _count_pipelines(db_path) == 1
        assert "Imported pipeline" in capsys.readouterr().out

    @pytest.mark.parametrize(
        ("flags", "expected"),
        [
            pytest.param({"is_active": "false", "ab_auto_select": "false"}, (0, 0), id="string-false"),
            pytest.param({"is_active": False, "ab_auto_select": False}, (0, 0), id="json-false"),
            pytest.param({"is_active": "true", "ab_auto_select": "true"}, (1, 1), id="string-true"),
            pytest.param({"is_active": True, "ab_auto_select": True}, (1, 1), id="json-true"),
        ],
    )
    def test_import_reads_the_flags_by_value(self, tmp_path, cli_init_patch, capsys, flags, expected):
        """#2045: an export written with the flags as strings must not switch the
        pipeline and its auto-select on. ``bool("false")`` is True, so the import
        read the string "false" as on; the flags are read by value now. The JSON
        booleans keep their meaning."""
        db_path = _empty_db_path(tmp_path, "pipeline_import_flags.db")

        payload_path = tmp_path / "pipeline.json"
        payload_path.write_text(
            json.dumps(
                {
                    "name": "QuotedFlags",
                    "prompt_template": "from file",
                    "source_ids": [],
                    "target_refs": [],
                    **flags,
                }
            ),
            encoding="utf-8",
        )

        _pipeline_cli_run(
            db_path,
            cli_init_patch,
            _pipeline_ns("import", file=str(payload_path), name=None),
        )
        assert "Imported pipeline" in capsys.readouterr().out

        row = _read_pipeline_row(db_path, 1)
        assert (row["is_active"], row["ab_auto_select"]) == expected

    @pytest.mark.parametrize(
        "refinement_steps",
        [
            pytest.param({"name": "copy edit", "prompt": "Clean up {text}"}, id="one-object"),
            pytest.param(["Clean up {text}"], id="string-element"),
            pytest.param(
                [{"name": "copy edit", "prompt": "Clean up {text}"}, "Clean up {text}"],
                id="object-and-string",
            ),
            pytest.param('[{"name": "copy edit", "prompt": "Clean up {text}"}]', id="json-string"),
        ],
    )
    def test_import_refuses_misshaped_refinement_steps(
        self, tmp_path, cli_init_patch, capsys, refinement_steps
    ):
        """#2021: the import refuses the field before any write and names it.

        A stored shape other than a list of objects fails the ContentPipeline model,
        so one such row takes the listing of every pipeline down.
        """
        db_path = _empty_db_path(tmp_path, "pipeline_import_steps.db")
        _seed_minimal_pipeline(db_path, name="Good")

        payload_path = tmp_path / "pipeline.json"
        payload_path.write_text(
            json.dumps(
                {
                    "name": "Misshaped",
                    "prompt_template": "from file",
                    "refinement_steps": refinement_steps,
                    "source_ids": [],
                    "target_refs": [],
                }
            ),
            encoding="utf-8",
        )

        with pytest.raises(typer.Exit) as excinfo:
            _pipeline_cli_run(
                db_path, cli_init_patch, _pipeline_ns("import", file=str(payload_path), name=None)
            )
        captured = capsys.readouterr()
        assert excinfo.value.exit_code == 1
        assert "refinement_steps" in captured.err
        assert "Imported pipeline" not in captured.out
        assert _count_pipelines(db_path) == 1

        # The pipelines that existed before the import are still listed.
        _pipeline_cli_run(db_path, cli_init_patch, _pipeline_ns("list"))
        assert "Good" in capsys.readouterr().out

    def test_import_refuses_a_non_positive_ab_num_variants(self, tmp_path, cli_init_patch, capsys):
        """#2463: a file's `ab_num_variants: 0` was stored as 1 — the `… or 1`
        of import_json, the silent-replacement class of #2447 on the file path.
        The import refuses it naming the field, and stores nothing."""
        db_path = _empty_db_path(tmp_path, "pipeline_import_variants.db")

        payload_path = tmp_path / "pipeline.json"
        payload_path.write_text(
            json.dumps(
                {
                    "name": "ZeroVariants",
                    "prompt_template": "from file",
                    "ab_num_variants": 0,
                    "source_ids": [],
                    "target_refs": [],
                }
            ),
            encoding="utf-8",
        )

        with pytest.raises(typer.Exit) as excinfo:
            _pipeline_cli_run(
                db_path, cli_init_patch, _pipeline_ns("import", file=str(payload_path), name=None)
            )
        captured = capsys.readouterr()
        assert excinfo.value.exit_code == 1
        assert "ab_num_variants" in captured.err
        assert "Imported pipeline" not in captured.out
        assert _count_pipelines(db_path) == 0

    def test_failed_import_leaves_nothing_and_the_retry_leaves_one_pipeline(
        self, tmp_path, cli_init_patch, capsys
    ):
        """#2020: a failed import writes no pipeline; the retry imports exactly one, complete.

        The fault aborts every write that stores refinement steps, whichever statement
        carries them: the row's INSERT or an UPDATE of the column.
        """
        db_path = _empty_db_path(tmp_path, "pipeline_import_atomic.db")
        steps = [{"name": "copy edit", "prompt": "Clean up {text}"}]
        payload_path = tmp_path / "pipeline.json"
        payload_path.write_text(
            json.dumps(
                {
                    "name": "Atomic",
                    "prompt_template": "from file",
                    "refinement_steps": steps,
                    "source_ids": [],
                    "target_refs": [],
                }
            ),
            encoding="utf-8",
        )
        _exec_sql(
            db_path,
            [
                "CREATE TRIGGER refuse_steps_insert BEFORE INSERT ON content_pipelines "
                "WHEN NEW.refinement_steps IS NOT NULL "
                "BEGIN SELECT RAISE(ABORT, 'synthetic write failure'); END",
                "CREATE TRIGGER refuse_steps_update BEFORE UPDATE OF refinement_steps ON content_pipelines "
                "BEGIN SELECT RAISE(ABORT, 'synthetic write failure'); END",
            ],
        )

        with pytest.raises(sqlite3.IntegrityError, match="synthetic write failure"):
            _pipeline_cli_run(
                db_path, cli_init_patch, _pipeline_ns("import", file=str(payload_path), name=None)
            )
        assert _count_pipelines(db_path) == 0

        _exec_sql(db_path, ["DROP TRIGGER refuse_steps_insert", "DROP TRIGGER refuse_steps_update"])
        _pipeline_cli_run(db_path, cli_init_patch, _pipeline_ns("import", file=str(payload_path), name=None))

        assert _count_pipelines(db_path) == 1
        assert json.loads(_read_pipeline_row(db_path, 1)["refinement_steps"]) == steps
        assert "Imported pipeline" in capsys.readouterr().out


class TestPipelineJsonFileErrors:
    """#2351: a JSON file that cannot be read, parsed or taken for an object is a
    refusal naming the file — exit 1, nothing on stdout, no pipeline written — not
    a FileNotFoundError / JSONDecodeError / AttributeError traceback."""

    @pytest.mark.parametrize(
        ("body", "reason"),
        [
            pytest.param(None, "cannot be read: No such file or directory", id="missing-file"),
            pytest.param(
                '{"name": ',
                "is not valid JSON: Expecting value: line 1 column 10 (char 9)",
                id="broken-json",
            ),
            pytest.param("[1, 2]", "must hold a JSON object, not a list", id="json-array"),
        ],
    )
    def test_import_refuses_the_file(self, tmp_path, cli_init_patch, capsys, body, reason):
        db_path = _empty_db_path(tmp_path, "pipeline_import_unreadable.db")
        payload_path = tmp_path / "pipeline.json"
        if body is not None:
            payload_path.write_text(body, encoding="utf-8")

        with pytest.raises(typer.Exit) as excinfo:
            _pipeline_cli_run(
                db_path, cli_init_patch, _pipeline_ns("import", file=str(payload_path), name=None)
            )

        captured = capsys.readouterr()
        assert excinfo.value.exit_code == 1
        assert captured.out == ""
        assert captured.err == f"Error: pipeline file {payload_path} {reason}.\n"
        assert _count_pipelines(db_path) == 0

    @pytest.mark.parametrize(
        ("body", "reason"),
        [
            pytest.param(None, "cannot be read: No such file or directory", id="missing-file"),
            pytest.param(
                '{"nodes": [',
                "is not valid JSON: Expecting value: line 1 column 12 (char 11)",
                id="broken-json",
            ),
            pytest.param("[1, 2]", "must hold a JSON object, not a list", id="json-array"),
        ],
    )
    def test_add_refuses_the_json_file(self, tmp_path, cli_init_patch, capsys, body, reason):
        """`pipeline add NAME --json-file FILE`: the same refusal before the
        pipeline is built. A JSON array used to be dropped with a log line alone
        and the pipeline added without its graph (the sources and targets are
        left empty as the DAG add does, so the rest of the request is valid)."""
        db_path = _empty_db_path(tmp_path, "pipeline_add_unreadable.db")
        payload_path = tmp_path / "graph.json"
        if body is not None:
            payload_path.write_text(body, encoding="utf-8")

        with pytest.raises(typer.Exit) as excinfo:
            _pipeline_cli_run(
                db_path,
                cli_init_patch,
                _pipeline_ns(
                    "add",
                    name="P-json",
                    json_file=str(payload_path),
                    source=None,
                    target=None,
                    prompt_template=None,
                ),
            )

        captured = capsys.readouterr()
        assert excinfo.value.exit_code == 1
        assert captured.out == ""
        assert captured.err == f"Error: --json-file {payload_path} {reason}.\n"
        assert _count_pipelines(db_path) == 0


class TestPipelineFromTemplateRW:
    def test_creates_pipeline_from_template(self, tmp_path, cli_init_patch, capsys):
        db_path = _empty_db_path(tmp_path, "pipeline_from_tpl.db")
        tpl_id = _list_template_id(db_path)
        assert tpl_id is not None, "No builtin pipeline templates available"

        _pipeline_cli_run(
            db_path,
            cli_init_patch,
            _pipeline_ns(
                "from-template",
                template_id=tpl_id,
                name="FromTpl",
                source_ids="",
                target_refs="",
            ),
        )

        assert _count_pipelines(db_path) == 1
        out = capsys.readouterr().out
        assert "Created pipeline from template" in out


class TestPipelineFilterRW:
    def test_filter_set_adds_filter_node(self, tmp_path, cli_init_patch, capsys):
        db_path = _empty_db_path(tmp_path, "pipeline_filter_set.db")
        pid = _seed_pipeline_with_graph(db_path, with_fetch=True)

        _pipeline_cli_run(
            db_path,
            cli_init_patch,
            _pipeline_ns(
                "filter", id=pid, filter_action="set", keywords=["hello"]
            ),
        )

        row = _read_pipeline_row(db_path, pid)
        graph = json.loads(row["pipeline_json"])
        types = [node["type"] for node in graph["nodes"]]
        assert "filter" in types
        assert "Updated filter" in capsys.readouterr().out

    def test_filter_clear_removes_filter_node(self, tmp_path, cli_init_patch, capsys):
        db_path = _empty_db_path(tmp_path, "pipeline_filter_clear.db")
        pid = _seed_pipeline_with_graph(db_path, with_fetch=True)

        _pipeline_cli_run(
            db_path,
            cli_init_patch,
            _pipeline_ns("filter", id=pid, filter_action="set", keywords=["a"]),
        )

        _pipeline_cli_run(
            db_path,
            cli_init_patch,
            _pipeline_ns("filter", id=pid, filter_action="clear"),
        )

        row = _read_pipeline_row(db_path, pid)
        graph = json.loads(row["pipeline_json"])
        types = [node["type"] for node in graph["nodes"]]
        assert "filter" not in types
        out = capsys.readouterr().out
        assert "Cleared filter" in out


def _edge_pairs(graph: dict) -> set[tuple[str, str]]:
    """Extract (from, to) tuples from a serialized pipeline_json graph.

    PipelineGraph.to_json writes edges with `from`/`to` keys (see models.py:275),
    so reading the persisted JSON must use the same keys.
    """
    return {(e["from"], e["to"]) for e in graph["edges"]}


class TestPipelineNodeRW:
    def test_node_add_appends(self, tmp_path, cli_init_patch, capsys):
        db_path = _empty_db_path(tmp_path, "pipeline_node_add.db")
        pid = _seed_pipeline_with_graph(db_path)

        _pipeline_cli_run(
            db_path,
            cli_init_patch,
            _pipeline_ns(
                "node",
                pipeline_id=pid,
                node_action="add",
                node_spec="image_generate",
            ),
        )

        row = _read_pipeline_row(db_path, pid)
        graph = json.loads(row["pipeline_json"])
        types = [node["type"] for node in graph["nodes"]]
        assert "image_generate" in types
        assert "Added node" in capsys.readouterr().out

    def test_node_replace_swaps(self, tmp_path, cli_init_patch, capsys):
        db_path = _empty_db_path(tmp_path, "pipeline_node_replace.db")
        pid = _seed_pipeline_with_graph(db_path)

        _pipeline_cli_run(
            db_path,
            cli_init_patch,
            _pipeline_ns(
                "node",
                pipeline_id=pid,
                node_action="replace",
                node_id="llm_generate_0",
                node_spec="llm_generate:prompt_template=replaced",
            ),
        )

        row = _read_pipeline_row(db_path, pid)
        graph = json.loads(row["pipeline_json"])
        gen_node = next(n for n in graph["nodes"] if n["id"] == "llm_generate_0")
        assert gen_node["config"].get("prompt_template") == "replaced"
        assert "Replaced node" in capsys.readouterr().out

    def test_node_remove_drops(self, tmp_path, cli_init_patch, capsys):
        db_path = _empty_db_path(tmp_path, "pipeline_node_remove.db")
        pid = _seed_pipeline_with_graph(db_path)

        # Pre-add a deletable extra node so the minimum src→gen→publish chain stays intact
        _pipeline_cli_run(
            db_path,
            cli_init_patch,
            _pipeline_ns(
                "node",
                pipeline_id=pid,
                node_action="add",
                node_spec="image_generate",
            ),
        )
        capsys.readouterr()

        row = _read_pipeline_row(db_path, pid)
        graph = json.loads(row["pipeline_json"])
        added = next(n for n in graph["nodes"] if n["type"] == "image_generate")
        added_id = added["id"]

        _pipeline_cli_run(
            db_path,
            cli_init_patch,
            _pipeline_ns(
                "node",
                pipeline_id=pid,
                node_action="remove",
                node_id=added_id,
            ),
        )

        row2 = _read_pipeline_row(db_path, pid)
        graph2 = json.loads(row2["pipeline_json"])
        ids = [n["id"] for n in graph2["nodes"]]
        assert added_id not in ids
        assert "Removed node" in capsys.readouterr().out


class TestPipelineEdgeRW:
    def test_edge_add_and_remove(self, tmp_path, cli_init_patch, capsys):
        db_path = _empty_db_path(tmp_path, "pipeline_edge.db")
        pid = _seed_pipeline_with_graph(db_path)

        # Add an extra node first so we have a fresh edge target
        _pipeline_cli_run(
            db_path,
            cli_init_patch,
            _pipeline_ns(
                "node",
                pipeline_id=pid,
                node_action="add",
                node_spec="image_generate",
            ),
        )
        capsys.readouterr()

        row = _read_pipeline_row(db_path, pid)
        graph = json.loads(row["pipeline_json"])
        new_node = next(n for n in graph["nodes"] if n["type"] == "image_generate")

        # edge add: llm_generate_0 → image_generate_0
        _pipeline_cli_run(
            db_path,
            cli_init_patch,
            _pipeline_ns(
                "edge",
                pipeline_id=pid,
                edge_action="add",
                from_node="llm_generate_0",
                to_node=new_node["id"],
            ),
        )

        row2 = _read_pipeline_row(db_path, pid)
        graph2 = json.loads(row2["pipeline_json"])
        assert ("llm_generate_0", new_node["id"]) in _edge_pairs(graph2)
        assert "Added edge" in capsys.readouterr().out

        # edge remove
        _pipeline_cli_run(
            db_path,
            cli_init_patch,
            _pipeline_ns(
                "edge",
                pipeline_id=pid,
                edge_action="remove",
                from_node="llm_generate_0",
                to_node=new_node["id"],
            ),
        )

        row3 = _read_pipeline_row(db_path, pid)
        graph3 = json.loads(row3["pipeline_json"])
        assert ("llm_generate_0", new_node["id"]) not in _edge_pairs(graph3)
        assert "Removed edge" in capsys.readouterr().out

    def test_edge_add_rejecting_cycle_fails_closed(self, tmp_path, cli_init_patch, capsys):
        """Fail-closed (#1077): the seeded graph is source_0 -> llm_generate_0 ->
        publish_0. Adding publish_0 -> source_0 would close a cycle, so the CLI
        must reject it with an Error message and NOT persist the back-edge."""
        db_path = _empty_db_path(tmp_path, "pipeline_edge_cycle.db")
        pid = _seed_pipeline_with_graph(db_path)

        with pytest.raises(typer.Exit) as excinfo:
            _pipeline_cli_run(
                db_path,
                cli_init_patch,
                _pipeline_ns(
                    "edge",
                    pipeline_id=pid,
                    edge_action="add",
                    from_node="publish_0",
                    to_node="source_0",
                ),
            )
        assert excinfo.value.exit_code == 1

        out = capsys.readouterr().err
        assert "cycle" in out
        assert "Added edge" not in out
        # The back-edge must NOT be persisted — the graph stays acyclic.
        row = _read_pipeline_row(db_path, pid)
        graph = json.loads(row["pipeline_json"])
        assert ("publish_0", "source_0") not in _edge_pairs(graph)

    def test_safe_add_edge_skips_cycle_without_raising(self, tmp_path):
        """The filter-rewiring helper (#1077): _safe_add_edge must NOT crash the
        `pipeline filter` command when a reconnection would close a cycle — it
        skips the offending edge (returns False) instead of propagating
        PipelineValidationError, while a legitimate edge is still added."""
        from tg_agent.cli.commands.pipeline import _safe_add_edge
        from tg_agent.services.pipeline_service import PipelineService

        db_path = _empty_db_path(tmp_path, "pipeline_safe_edge.db")
        pid = _seed_pipeline_with_graph(db_path)  # source_0 -> llm_generate_0 -> publish_0
        db = _open_db(db_path)
        try:
            svc = PipelineService(db)
            # A cycle-closing edge is skipped gracefully (no raise, returns False).
            skipped = asyncio.run(_safe_add_edge(svc, pid, "publish_0", "source_0"))
            assert skipped is False
            # A legitimate forward shortcut is still added (returns True).
            added = asyncio.run(_safe_add_edge(svc, pid, "source_0", "publish_0"))
            assert added is True
        finally:
            _close_db(db)

        row = _read_pipeline_row(db_path, pid)
        graph = json.loads(row["pipeline_json"])
        pairs = _edge_pairs(graph)
        assert ("publish_0", "source_0") not in pairs  # cycle skipped
        assert ("source_0", "publish_0") in pairs       # valid edge persisted


class TestPipelineExportRW:
    def test_export_writes_new_file(self, tmp_path, cli_init_patch, capsys):
        db_path = _empty_db_path(tmp_path, "pipeline_export.db")
        pid = _seed_minimal_pipeline(db_path, name="Exp")
        out_file = tmp_path / "exported.json"

        _pipeline_cli_run(
            db_path,
            cli_init_patch,
            _pipeline_ns("export", id=pid, output=str(out_file), force=False),
        )

        assert out_file.exists()
        assert json.loads(out_file.read_text(encoding="utf-8"))["name"] == "Exp"
        assert f"Exported pipeline id={pid}" in capsys.readouterr().out

    def test_export_names_the_account_and_the_import_restores_it(self, tmp_path, cli_init_patch, capsys):
        """#2032: a backup of a pipeline carries the account chosen for it; the copy keeps it."""
        db_path = _empty_db_path(tmp_path, "pipeline_export_account.db")
        source_path = tmp_path / "source.json"
        source_path.write_text(
            json.dumps(
                {
                    "name": "WithAccount",
                    "prompt_template": "from file",
                    "source_ids": [],
                    "target_refs": [],
                    "account_phone": "+70000000001",
                    "generate_interval_minutes": 17,
                }
            ),
            encoding="utf-8",
        )
        _pipeline_cli_run(db_path, cli_init_patch, _pipeline_ns("import", file=str(source_path), name=None))
        assert _read_pipeline_row(db_path, 1)["account_phone"] == "+70000000001"

        out_file = tmp_path / "exported.json"
        _pipeline_cli_run(
            db_path, cli_init_patch, _pipeline_ns("export", id=1, output=str(out_file), force=False)
        )
        assert json.loads(out_file.read_text(encoding="utf-8"))["account_phone"] == "+70000000001"

        _pipeline_cli_run(db_path, cli_init_patch, _pipeline_ns("import", file=str(out_file), name="Restored"))
        row = _read_pipeline_row(db_path, 2)
        assert (row["name"], row["account_phone"], row["generate_interval_minutes"]) == (
            "Restored",
            "+70000000001",
            17,
        )
        assert "Imported pipeline" in capsys.readouterr().out

    def test_export_refuses_overwrite_without_force(self, tmp_path, cli_init_patch, capsys):
        db_path = _empty_db_path(tmp_path, "pipeline_export_noforce.db")
        pid = _seed_minimal_pipeline(db_path, name="Exp")
        out_file = tmp_path / "exists.json"
        out_file.write_text("ORIGINAL", encoding="utf-8")

        with pytest.raises(typer.Exit) as excinfo:
            _pipeline_cli_run(
                db_path,
                cli_init_patch,
                _pipeline_ns("export", id=pid, output=str(out_file), force=False),
            )
        assert excinfo.value.exit_code == 1

        # File left untouched; user is told how to override.
        assert out_file.read_text(encoding="utf-8") == "ORIGINAL"
        assert "already exists" in capsys.readouterr().err

    def test_export_force_overwrites(self, tmp_path, cli_init_patch, capsys):
        db_path = _empty_db_path(tmp_path, "pipeline_export_force.db")
        pid = _seed_minimal_pipeline(db_path, name="Exp")
        out_file = tmp_path / "exists.json"
        out_file.write_text("ORIGINAL", encoding="utf-8")

        _pipeline_cli_run(
            db_path,
            cli_init_patch,
            _pipeline_ns("export", id=pid, output=str(out_file), force=True),
        )

        assert json.loads(out_file.read_text(encoding="utf-8"))["name"] == "Exp"


# ---------------------------------------------------------------------------
# pipeline generate-stream — mirrors web GET /pipelines/{id}/generate-stream
# ---------------------------------------------------------------------------


def _max_run_id(db_path: str) -> int | None:
    conn = sqlite3.connect(db_path)
    try:
        cur = conn.execute("SELECT MAX(id) FROM generation_runs")
        row = cur.fetchone()
        return row[0] if row and row[0] is not None else None
    finally:
        conn.close()


def _gen_stream_ns(**overrides):
    defaults = {
        "pipeline_action": "generate-stream",
        "model": None,
        "max_tokens": 256,
        "temperature": 0.0,
        "limit": 8,
    }
    defaults.update(overrides)
    return _ns(**defaults)


class _FakeGenerationService:
    """Async-generator double for GenerationService used by generate-stream."""

    def __init__(self, *args, **kwargs):
        pass

    async def generate_stream(self, *args, **kwargs):
        yield {"delta": "Hello", "generated_text": "Hello", "citations": []}
        yield {
            "delta": " world",
            "generated_text": "Hello world",
            "citations": [{"message_id": 1}],
        }


class TestPipelineGenerateStream:
    def test_not_found(self, cli_env, capsys):
        with pytest.raises(typer.Exit) as excinfo:
            run(_gen_stream_ns(id=99999))
        assert excinfo.value.exit_code == 1
        assert "not found" in capsys.readouterr().err

    def test_streams_jsonlines_and_persists_run(self, tmp_path, cli_init_patch, capsys):
        db_path = _empty_db_path(tmp_path, "pipeline_gen_stream.db")
        pid = _seed_pipeline_with_graph(db_path, name="StreamDAG")

        provider = MagicMock()
        provider.load_db_providers = AsyncMock()
        provider.has_providers = MagicMock(return_value=True)
        provider.resolve_provider_callable = MagicMock(return_value=AsyncMock())

        db = _open_db(db_path)
        try:
            with cli_init_patch(db, _PIPELINE_INIT_DB_TARGET, fresh_database=True), patch(
                "tg_agent.services.provider_service.RuntimeProviderRegistry",
                return_value=provider,
            ), patch(
                "tg_agent.services.generation_service.GenerationService",
                _FakeGenerationService,
            ):
                run(_gen_stream_ns(id=pid))
        finally:
            _close_db(db)

        out = capsys.readouterr().out
        lines = [json.loads(ln) for ln in out.strip().splitlines() if ln.strip()]
        # Two delta updates + a final done event.
        assert lines[0]["delta"] == "Hello"
        assert lines[1]["text"] == "Hello world"
        assert lines[-1]["event"] == "done"
        run_id = lines[-1]["run_id"]

        status, generated = _read_run_status(db_path, run_id)
        assert status == "completed"
        assert generated == "Hello world"

    def test_an_unregistered_model_is_refused_before_a_run_is_created(self, tmp_path, cli_init_patch, capsys):
        """#2292: the stream persists the provider's answer as a run. For a model
        nothing answers for the registry hands out its stub, whose echo of the
        prompt is not an answer — the command reports the model, writes no run
        and exits 1, as it does for a missing provider."""
        db_path = _empty_db_path(tmp_path, "pipeline_gen_stream_unregistered.db")
        pid = _seed_pipeline_with_graph(db_path, name="UnregisteredDAG")
        _exec_sql(db_path, ["UPDATE content_pipelines SET llm_model = 'not-a-registered-model'"])

        refused = "Model/provider 'not-a-registered-model' is not registered. Available providers: offline."
        provider = MagicMock()
        provider.load_db_providers = AsyncMock()
        provider.has_providers = MagicMock(return_value=True)
        provider.resolve_provider_callable = MagicMock(side_effect=ValueError(refused))

        db = _open_db(db_path)
        try:
            with cli_init_patch(db, _PIPELINE_INIT_DB_TARGET, fresh_database=True), patch(
                "tg_agent.services.provider_service.RuntimeProviderRegistry",
                return_value=provider,
            ):
                with pytest.raises(typer.Exit) as excinfo:
                    run(_gen_stream_ns(id=pid))
            assert excinfo.value.exit_code == 1
        finally:
            _close_db(db)

        out = capsys.readouterr().out
        lines = [json.loads(ln) for ln in out.strip().splitlines() if ln.strip()]
        assert lines == [{"event": "error", "error": refused}]
        assert _max_run_id(db_path) is None
        provider.resolve_provider_callable.assert_called_once_with("not-a-registered-model")

    def test_midstream_break_marks_run_failed_not_completed(self, tmp_path, cli_init_patch, capsys):
        """A graceful mid-stream break (partial/stream_error final update) must
        persist the run as 'failed', not 'completed' (issue #1034, cycle-review).

        The real generate_stream no longer raises on a provider drop — it yields a
        final update flagged stream_error. The CLI handler must honor that flag and
        flip the run to failed, otherwise truncated text is saved as a completed run.
        The fake mirrors that exact output shape.
        """

        class _BreakingGenerationService:
            def __init__(self, *args, **kwargs):
                pass

            async def generate_stream(self, *args, **kwargs):
                yield {"delta": "partial", "generated_text": "partial", "citations": []}
                yield {
                    "delta": "",
                    "generated_text": "partial",
                    "citations": [],
                    "partial": True,
                    "stream_error": "provider dropped mid-stream",
                }

        db_path = _empty_db_path(tmp_path, "pipeline_gen_stream_break.db")
        pid = _seed_pipeline_with_graph(db_path, name="BreakDAG")

        provider = MagicMock()
        provider.load_db_providers = AsyncMock()
        provider.has_providers = MagicMock(return_value=True)
        provider.resolve_provider_callable = MagicMock(return_value=AsyncMock())

        db = _open_db(db_path)
        try:
            with cli_init_patch(db, _PIPELINE_INIT_DB_TARGET, fresh_database=True), patch(
                "tg_agent.services.provider_service.RuntimeProviderRegistry",
                return_value=provider,
            ), patch(
                "tg_agent.services.generation_service.GenerationService",
                _BreakingGenerationService,
            ):
                # The error event is the report; the exit code says the same (#1952).
                with pytest.raises(typer.Exit) as excinfo:
                    run(_gen_stream_ns(id=pid))
            assert excinfo.value.exit_code == 1
        finally:
            _close_db(db)

        out = capsys.readouterr().out
        lines = [json.loads(ln) for ln in out.strip().splitlines() if ln.strip()]
        assert lines[-1]["event"] == "error"
        assert "done" not in {ln.get("event") for ln in lines}

        run_id = _max_run_id(db_path)
        assert run_id is not None
        status, _ = _read_run_status(db_path, run_id)
        assert status == "failed"

    def test_a_raising_generator_ends_with_an_error_event_and_exit_1(self, tmp_path, cli_init_patch, capsys):
        """The generic failure path: one error event, the run marked failed, exit 1 (#1952)."""

        class _RaisingGenerationService:
            def __init__(self, *args, **kwargs):
                pass

            async def generate_stream(self, *args, **kwargs):
                yield {"delta": "Hi", "generated_text": "Hi", "citations": []}
                raise RuntimeError("provider is down")

        db_path = _empty_db_path(tmp_path, "pipeline_gen_stream_raise.db")
        pid = _seed_pipeline_with_graph(db_path, name="RaiseDAG")

        provider = MagicMock()
        provider.load_db_providers = AsyncMock()
        provider.has_providers = MagicMock(return_value=True)
        provider.resolve_provider_callable = MagicMock(return_value=AsyncMock())

        db = _open_db(db_path)
        try:
            with cli_init_patch(db, _PIPELINE_INIT_DB_TARGET, fresh_database=True), patch(
                "tg_agent.services.provider_service.RuntimeProviderRegistry",
                return_value=provider,
            ), patch(
                "tg_agent.services.generation_service.GenerationService",
                _RaisingGenerationService,
            ):
                with pytest.raises(typer.Exit) as excinfo:
                    run(_gen_stream_ns(id=pid))
            assert excinfo.value.exit_code == 1
        finally:
            _close_db(db)

        out = capsys.readouterr().out
        lines = [json.loads(ln) for ln in out.strip().splitlines() if ln.strip()]
        assert lines[-1] == {"event": "error", "error": "provider is down"}

        run_id = _max_run_id(db_path)
        assert run_id is not None
        status, _ = _read_run_status(db_path, run_id)
        assert status == "failed"

    def test_a_message_less_failure_names_the_class_in_the_error_event(self, tmp_path, cli_init_patch, capsys):
        """An exception with no message (empty str()) still names itself in the
        error event (#1982) — the payload is never an empty string."""

        class _SilentGenerationService:
            def __init__(self, *args, **kwargs):
                pass

            async def generate_stream(self, *args, **kwargs):
                yield {"delta": "Hi", "generated_text": "Hi", "citations": []}
                raise asyncio.TimeoutError()

        db_path = _empty_db_path(tmp_path, "pipeline_gen_stream_silent_raise.db")
        pid = _seed_pipeline_with_graph(db_path, name="SilentRaiseDAG")

        provider = MagicMock()
        provider.load_db_providers = AsyncMock()
        provider.has_providers = MagicMock(return_value=True)
        provider.resolve_provider_callable = MagicMock(return_value=AsyncMock())

        db = _open_db(db_path)
        try:
            with cli_init_patch(db, _PIPELINE_INIT_DB_TARGET, fresh_database=True), patch(
                "tg_agent.services.provider_service.RuntimeProviderRegistry",
                return_value=provider,
            ), patch(
                "tg_agent.services.generation_service.GenerationService",
                _SilentGenerationService,
            ):
                with pytest.raises(typer.Exit) as excinfo:
                    run(_gen_stream_ns(id=pid))
            assert excinfo.value.exit_code == 1
        finally:
            _close_db(db)

        out = capsys.readouterr().out
        lines = [json.loads(ln) for ln in out.strip().splitlines() if ln.strip()]
        assert lines[-1] == {"event": "error", "error": "TimeoutError"}

    def test_cancellation_marks_run_failed(self, tmp_path, cli_init_patch, capsys):
        """Ctrl+C raises CancelledError (a BaseException, not Exception). The run
        must be flipped to "failed" and the exception re-raised, not left dangling
        in "running" forever. (#737)"""

        class _CancellingGenerationService:
            def __init__(self, *args, **kwargs):
                pass

            async def generate_stream(self, *args, **kwargs):
                yield {"delta": "Hi", "generated_text": "Hi", "citations": []}
                raise asyncio.CancelledError()

        db_path = _empty_db_path(tmp_path, "pipeline_gen_stream_cancel.db")
        pid = _seed_pipeline_with_graph(db_path, name="CancelDAG")

        provider = MagicMock()
        provider.load_db_providers = AsyncMock()
        provider.has_providers = MagicMock(return_value=True)
        provider.resolve_provider_callable = MagicMock(return_value=AsyncMock())

        db = _open_db(db_path)
        try:
            with cli_init_patch(db, _PIPELINE_INIT_DB_TARGET, fresh_database=True), patch(
                "tg_agent.services.provider_service.RuntimeProviderRegistry",
                return_value=provider,
            ), patch(
                "tg_agent.services.generation_service.GenerationService",
                _CancellingGenerationService,
            ):
                with pytest.raises(asyncio.CancelledError):
                    run(_gen_stream_ns(id=pid))
        finally:
            _close_db(db)

        run_id = _max_run_id(db_path)
        assert run_id is not None
        status, _ = _read_run_status(db_path, run_id)
        assert status == "failed"

    def test_no_llm_provider_aborts(self, tmp_path, cli_init_patch, capsys):
        db_path = _empty_db_path(tmp_path, "pipeline_gen_stream_noprov.db")
        pid = _seed_pipeline_with_graph(db_path, name="NoProv")

        provider = MagicMock()
        provider.load_db_providers = AsyncMock()
        provider.has_providers = MagicMock(return_value=False)

        db = _open_db(db_path)
        try:
            with cli_init_patch(db, _PIPELINE_INIT_DB_TARGET, fresh_database=True), patch(
                "tg_agent.services.provider_service.RuntimeProviderRegistry",
                return_value=provider,
            ):
                # A refusal is a failure (#1952).
                with pytest.raises(typer.Exit) as excinfo:
                    run(_gen_stream_ns(id=pid))
            assert excinfo.value.exit_code == 1
        finally:
            _close_db(db)

        assert "LLM provider is not configured" in capsys.readouterr().err
        # No run should have been created.
        assert _max_run_id(db_path) is None


# ---------------------------------------------------------------------------
# A/B testing CLI parity (issue #1068)
# ---------------------------------------------------------------------------


def _read_run_variants(db_path: str, run_id: int) -> tuple[str | None, int | None]:
    conn = sqlite3.connect(db_path)
    try:
        cur = conn.execute(
            "SELECT variants, selected_variant FROM generation_runs WHERE id = ?",
            (run_id,),
        )
        row = cur.fetchone()
        return (row[0], row[1]) if row else (None, None)
    finally:
        conn.close()


def _read_run_selection(db_path: str, run_id: int) -> tuple[str | None, int | None, float | None]:
    """What an auto-select may write: the text, the chosen variant, the recorded score."""
    conn = sqlite3.connect(db_path)
    try:
        cur = conn.execute(
            "SELECT generated_text, selected_variant, quality_score FROM generation_runs WHERE id = ?",
            (run_id,),
        )
        row = cur.fetchone()
        return tuple(row) if row else (None, None, None)
    finally:
        conn.close()


def _judge_registry(scores: dict[str, float] | None = None):
    """A registry holding only the stub, or one provider answering the quality rubric (#2366)."""
    import json

    from tg_agent.services.provider_service import RuntimeProviderRegistry

    registry = RuntimeProviderRegistry(env={})
    if scores is not None:

        async def _judge(prompt: str = "", **kwargs):
            overall = scores[prompt.split("Контент для оценки:\n", 1)[-1]]
            return json.dumps(
                {
                    "relevance": overall,
                    "language_quality": overall,
                    "informativeness": overall,
                    "structure": overall,
                    "overall": overall,
                    "issues": [],
                }
            )

        registry.register_provider("offline", _judge)
    return registry


def _seed_run_with_variants(db_path: str, pipeline_id: int, variants: list[str]) -> int:
    db = _open_db(db_path)
    try:
        run_id = asyncio.run(db.repos.generation_runs.create_run(pipeline_id, "p"))
        asyncio.run(db.repos.generation_runs.save_result(run_id, variants[0]))
        asyncio.run(db.repos.generation_runs.set_variants(run_id, variants))
        return run_id
    finally:
        _close_db(db)


def _seed_channel_account_dialog(db_path: str) -> None:
    """Seed a channel + account + cached dialog so legacy `pipeline add`
    (which validates sources against channels and targets against
    accounts/dialog_cache) succeeds without a live Telegram client."""
    from tg_agent.models import Account, Channel

    db = _open_db(db_path)
    try:
        asyncio.run(
            db.repos.channels.add_channel(
                Channel(channel_id=100_001, title="Src", channel_type="channel")
            )
        )
        asyncio.run(
            db.repos.accounts.add_account(
                Account(phone="+70000000001", session_string="x")
            )
        )
        asyncio.run(
            db.repos.dialog_cache.replace_dialogs(
                "+70000000001",
                [{"channel_id": 1, "title": "Target", "channel_type": "channel"}],
            )
        )
    finally:
        _close_db(db)


class TestPipelineAbAddRW:
    def test_add_persists_ab_fields(self, tmp_path, cli_init_patch, capsys):
        """Legacy `pipeline add --ab-variants N --ab-auto-select` persists A/B config."""
        db_path = _empty_db_path(tmp_path, "pipeline_ab_add.db")
        _seed_channel_account_dialog(db_path)

        _pipeline_cli_run(
            db_path,
            cli_init_patch,
            _pipeline_ns("add", name="ABAdd", ab_variants=3, ab_auto_select=True),
        )

        # The freshly-added pipeline is the only row.
        conn = sqlite3.connect(db_path)
        try:
            conn.row_factory = sqlite3.Row
            row = conn.execute(
                "SELECT ab_num_variants, ab_auto_select FROM content_pipelines "
                "WHERE name = 'ABAdd'"
            ).fetchone()
        finally:
            conn.close()
        assert row is not None
        assert row["ab_num_variants"] == 3
        assert row["ab_auto_select"] == 1
        assert "Added pipeline" in capsys.readouterr().out

    def test_add_dag_persists_ab_fields(self, tmp_path, cli_init_patch, capsys):
        """DAG `pipeline add --node --ab-variants N --ab-auto-select` persists A/B config (#1620)."""
        db_path = _empty_db_path(tmp_path, "pipeline_ab_add_dag.db")

        _pipeline_cli_run(
            db_path,
            cli_init_patch,
            _pipeline_ns(
                "add",
                name="ABDag",
                ab_variants=3,
                ab_auto_select=True,
                node_specs=["source", "llm_generate:prompt_template=x", "publish"],
                source=None,
                target=None,
                prompt_template=None,
            ),
        )

        conn = sqlite3.connect(db_path)
        try:
            conn.row_factory = sqlite3.Row
            row = conn.execute(
                "SELECT ab_num_variants, ab_auto_select FROM content_pipelines "
                "WHERE name = 'ABDag'"
            ).fetchone()
        finally:
            conn.close()
        assert row is not None
        assert row["ab_num_variants"] == 3
        assert row["ab_auto_select"] == 1
        assert "Added pipeline" in capsys.readouterr().out


class TestPipelineAbEditRW:
    def test_edit_sets_ab_fields(self, tmp_path, cli_init_patch, capsys):
        db_path = _empty_db_path(tmp_path, "pipeline_ab_edit.db")
        pid = _seed_minimal_pipeline(db_path, name="AB")

        _pipeline_cli_run(
            db_path,
            cli_init_patch,
            _pipeline_ns("edit", id=pid, ab_variants=4, ab_auto_select=True),
        )

        row = _read_pipeline_row(db_path, pid)
        assert row is not None
        assert row["ab_num_variants"] == 4
        assert row["ab_auto_select"] == 1
        assert "Updated pipeline" in capsys.readouterr().out

    def test_edit_preserves_ab_fields_when_flags_omitted(self, tmp_path, cli_init_patch):
        db_path = _empty_db_path(tmp_path, "pipeline_ab_keep.db")
        pid = _seed_minimal_pipeline(db_path, name="AB")
        # First set them.
        _pipeline_cli_run(
            db_path,
            cli_init_patch,
            _pipeline_ns("edit", id=pid, ab_variants=3, ab_auto_select=True),
        )
        # Then a rename-only edit must NOT reset them to defaults.
        _pipeline_cli_run(
            db_path, cli_init_patch, _pipeline_ns("edit", id=pid, name="Renamed")
        )

        row = _read_pipeline_row(db_path, pid)
        assert row["name"] == "Renamed"
        assert row["ab_num_variants"] == 3
        assert row["ab_auto_select"] == 1


class TestPipelineVariantsCommands:
    def test_variants_lists_entries(self, tmp_path, cli_init_patch, capsys):
        db_path = _empty_db_path(tmp_path, "pipeline_variants_list.db")
        pid = _seed_minimal_pipeline(db_path)
        run_id = _seed_run_with_variants(db_path, pid, ["base", "alt one", "alt two"])

        _pipeline_cli_run(
            db_path, cli_init_patch, _ns(pipeline_action="variants", run_id=run_id)
        )

        out = capsys.readouterr().out
        assert "3 variant(s)" in out
        assert "[0]" in out and "[2]" in out

    def test_select_variant_updates_generated_text(self, tmp_path, cli_init_patch, capsys):
        db_path = _empty_db_path(tmp_path, "pipeline_variants_select.db")
        pid = _seed_minimal_pipeline(db_path)
        run_id = _seed_run_with_variants(db_path, pid, ["base", "the winner"])

        _pipeline_cli_run(
            db_path,
            cli_init_patch,
            _ns(pipeline_action="select-variant", run_id=run_id, index=1),
        )

        status, generated = _read_run_status(db_path, run_id)
        _, selected = _read_run_variants(db_path, run_id)
        assert generated == "the winner"
        assert selected == 1
        assert "Selected variant 1" in capsys.readouterr().out

    def test_select_variant_invalid_index_reports_error(self, tmp_path, cli_init_patch, capsys):
        db_path = _empty_db_path(tmp_path, "pipeline_variants_bad.db")
        pid = _seed_minimal_pipeline(db_path)
        run_id = _seed_run_with_variants(db_path, pid, ["base", "alt"])

        with pytest.raises(typer.Exit) as excinfo:
            _pipeline_cli_run(
                db_path,
                cli_init_patch,
                _ns(pipeline_action="select-variant", run_id=run_id, index=9),
            )
        assert excinfo.value.exit_code == 1

        out = capsys.readouterr().err
        assert "Invalid variant index" in out
        # generated_text untouched by the failed selection.
        _, generated = _read_run_status(db_path, run_id)
        assert generated == "base"

    def test_select_variant_after_publish_keeps_the_sent_text_in_the_view(self, tmp_path, cli_init_patch, capsys):
        """#2023: a published run keeps showing the text that went out."""
        db_path = _empty_db_path(tmp_path, "pipeline_variants_published.db")
        pid = _seed_minimal_pipeline(db_path)
        run_id = _seed_run_with_variants(db_path, pid, ["SENT TEXT ALPHA", "OTHER TEXT BETA"])
        _set_run_moderation(db_path, run_id, "published")

        with pytest.raises(typer.Exit) as excinfo:
            _pipeline_cli_run(
                db_path, cli_init_patch, _ns(pipeline_action="select-variant", run_id=run_id, index=1)
            )
        captured = capsys.readouterr()
        assert excinfo.value.exit_code == 1
        assert f"Run id={run_id} is publishing/published" in captured.err
        assert "Selected variant" not in captured.out

        _pipeline_cli_run(db_path, cli_init_patch, _ns(pipeline_action="moderation-view", run_id=run_id))
        view = capsys.readouterr().out
        assert "Moderation: published" in view
        assert "SENT TEXT ALPHA" in view
        assert "OTHER TEXT BETA" not in view

    def test_auto_select_after_publish_is_refused(self, tmp_path, cli_init_patch, capsys):
        """#2023: the automatic choice is refused the same way — a CLI error, exit 1, no traceback."""
        db_path = _empty_db_path(tmp_path, "pipeline_auto_select_published.db")
        pid = _seed_minimal_pipeline(db_path)
        run_id = _seed_run_with_variants(db_path, pid, ["SENT TEXT ALPHA", "OTHER TEXT BETA"])
        _set_run_moderation(db_path, run_id, "published")

        # No provider is contacted: the registry is a double that scores nothing.
        provider = MagicMock()
        provider.resolve_provider_callable = MagicMock(return_value=AsyncMock())
        with (
            patch(
                "tg_agent.services.provider_service.build_provider_service",
                AsyncMock(return_value=provider),
            ),
            pytest.raises(typer.Exit) as excinfo,
        ):
            _pipeline_cli_run(db_path, cli_init_patch, _ns(pipeline_action="auto-select", run_id=run_id))
        captured = capsys.readouterr()

        assert excinfo.value.exit_code == 1
        assert f"Run id={run_id} is publishing/published" in captured.err
        assert "Auto-selected" not in captured.out
        assert _read_run_status(db_path, run_id) == ("completed", "SENT TEXT ALPHA")
        _, selected = _read_run_variants(db_path, run_id)
        assert selected is None

    def test_auto_select_without_a_provider_is_refused(self, tmp_path, cli_init_patch, capsys):
        """#2366: no provider behind the scorer — one line on stderr, exit 1, nothing on
        stdout, nothing selected and no score recorded (the stub's 0.5 won the tie before)."""
        db_path = _empty_db_path(tmp_path, "pipeline_auto_select_noprov.db")
        pid = _seed_minimal_pipeline(db_path)
        run_id = _seed_run_with_variants(db_path, pid, ["SENT TEXT ALPHA", "OTHER TEXT BETA"])

        # Only the registry's stub: no provider is registered, none is contacted.
        with (
            patch(
                "tg_agent.services.provider_service.build_provider_service",
                AsyncMock(return_value=_judge_registry()),
            ),
            pytest.raises(typer.Exit) as excinfo,
        ):
            _pipeline_cli_run(db_path, cli_init_patch, _ns(pipeline_action="auto-select", run_id=run_id))
        captured = capsys.readouterr()

        assert excinfo.value.exit_code == 1
        assert "No LLM provider is registered" in captured.err
        assert captured.out == ""
        assert _read_run_selection(db_path, run_id) == ("SENT TEXT ALPHA", None, None)

    def test_auto_select_refuses_a_run_with_fewer_than_two_variants(self, tmp_path, cli_init_patch, capsys):
        """#2366: a run with a single variant is refused — it used to answer `Auto-selected
        variant 0`, exit 0, a selection where there was nothing to select."""
        db_path = _empty_db_path(tmp_path, "pipeline_auto_select_one_variant.db")
        pid = _seed_minimal_pipeline(db_path)
        run_id = _seed_run_with_variants(db_path, pid, ["ONLY TEXT ALPHA"])

        with (
            patch(
                "tg_agent.services.provider_service.build_provider_service",
                AsyncMock(return_value=_judge_registry()),
            ),
            pytest.raises(typer.Exit) as excinfo,
        ):
            _pipeline_cli_run(db_path, cli_init_patch, _ns(pipeline_action="auto-select", run_id=run_id))
        captured = capsys.readouterr()

        assert excinfo.value.exit_code == 1
        assert f"Run id={run_id} has fewer than two variants" in captured.err
        assert captured.out == ""
        assert _read_run_selection(db_path, run_id) == ("ONLY TEXT ALPHA", None, None)

    def test_auto_select_with_a_registered_provider_selects_by_score(self, tmp_path, cli_init_patch, capsys):
        """The success path is unchanged (#1068): the provider's scores pick the winner,
        its score is recorded, and the command answers on stdout with exit 0."""
        db_path = _empty_db_path(tmp_path, "pipeline_auto_select_scored.db")
        pid = _seed_minimal_pipeline(db_path)
        run_id = _seed_run_with_variants(db_path, pid, ["SENT TEXT ALPHA", "OTHER TEXT BETA"])

        registry = _judge_registry({"SENT TEXT ALPHA": 0.2, "OTHER TEXT BETA": 0.91})
        with patch(
            "tg_agent.services.provider_service.build_provider_service",
            AsyncMock(return_value=registry),
        ):
            _pipeline_cli_run(db_path, cli_init_patch, _ns(pipeline_action="auto-select", run_id=run_id))

        captured = capsys.readouterr()
        assert captured.out == f"Auto-selected variant 1 for run id={run_id}\n"
        assert _read_run_selection(db_path, run_id) == ("OTHER TEXT BETA", 1, 0.91)

    def test_auto_select_refuses_a_judge_json_without_an_overall_score(self, tmp_path, cli_init_patch, capsys):
        """#2443: the judge answered valid JSON without `overall` for ALPHA and a
        genuine 0.4 rubric for BETA. The fabricated 0.5 used to win the comparison,
        be recorded as ALPHA's quality and print `Auto-selected variant 0`, exit 0;
        now the strict scorer refuses — one line on stderr, exit 1, nothing on
        stdout, the row untouched."""
        db_path = _empty_db_path(tmp_path, "pipeline_auto_select_no_overall.db")
        pid = _seed_minimal_pipeline(db_path)
        run_id = _seed_run_with_variants(db_path, pid, ["ALPHA", "BETA"])

        from tg_agent.services.provider_service import RuntimeProviderRegistry

        async def _judge(prompt: str = "", **kwargs):
            content = prompt.split("Контент для оценки:\n", 1)[-1]
            if content == "ALPHA":
                return json.dumps({"error": "provider rate limited"})
            return json.dumps(
                {
                    "relevance": 0.4,
                    "language_quality": 0.4,
                    "informativeness": 0.4,
                    "structure": 0.4,
                    "overall": 0.4,
                    "issues": [],
                }
            )

        registry = RuntimeProviderRegistry(env={})
        registry.register_provider("offline", _judge)

        with (
            patch(
                "tg_agent.services.provider_service.build_provider_service",
                AsyncMock(return_value=registry),
            ),
            pytest.raises(typer.Exit) as excinfo,
        ):
            _pipeline_cli_run(db_path, cli_init_patch, _ns(pipeline_action="auto-select", run_id=run_id))
        captured = capsys.readouterr()

        assert excinfo.value.exit_code == 1
        assert "no overall score" in captured.err
        assert captured.out == ""
        assert _read_run_selection(db_path, run_id) == ("ALPHA", None, None)
