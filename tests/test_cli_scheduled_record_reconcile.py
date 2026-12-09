"""CLI mutations of scheduler-registered records must reach the live worker (#2229).

The running APScheduler re-reads ``content_pipelines`` / ``search_queries`` only
on a ``scheduler.reconcile`` telegram command (the worker handler stops/reloads/
restarts the scheduler, and ``sync_pipeline_jobs`` / ``sync_search_query_jobs``
re-read the tables). A CLI mutation that only writes the row leaves the live
scheduler stale: a disabled pipeline kept enqueuing CONTENT_GENERATE and a newly
saved tracked query never got its ``sq_<id>`` job until a worker restart —
the same parity gap the ``scheduler`` subcommands closed for their settings
(test_cli_scheduler_reconcile_parity.py). These tests pin the same contract for
the record-level CLI mutations.
"""

from __future__ import annotations

import argparse
import asyncio
import json
from pathlib import Path

import pytest

from tg_agent.database import Database
from tg_agent.models import (
    Account,
    Channel,
    ContentPipeline,
    PipelinePublishMode,
    PipelineTarget,
    TelegramCommandStatus,
)

pytestmark = pytest.mark.aiosqlite_serial

_SECRET = "test-session-encryption-key"

_PIPELINE_INIT_DB_TARGETS = (
    "tg_agent.cli.runtime.init_db",
    "tg_agent.cli.commands.pipeline.runtime.init_db",
)


def _ns(**kwargs) -> argparse.Namespace:
    defaults = {"config": "config.yaml"}
    defaults.update(kwargs)
    return argparse.Namespace(**defaults)


def _make_db(tmp_path: Path, name: str) -> tuple[str, Database]:
    db_path = str(tmp_path / name)
    db = Database(db_path, session_encryption_secret=_SECRET)
    asyncio.run(db.initialize())
    return db_path, db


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


def _add_pipeline(db: Database, *, active: bool = True) -> int:
    return asyncio.run(
        db.repos.content_pipelines.add(
            pipeline=ContentPipeline(
                name="Scheduled Pipeline",
                prompt_template="Summarize {source_messages}",
                publish_mode=PipelinePublishMode.AUTO,
                is_active=active,
                generate_interval_minutes=60,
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


def _pending_reconciles(db_path: str) -> list:
    """Read the reconcile commands off a fresh connection (the impl closed its own)."""
    verify = Database(db_path, session_encryption_secret=_SECRET)
    try:
        asyncio.run(verify.initialize())
        return asyncio.run(
            verify.repos.telegram_commands.list_commands(command_type="scheduler.reconcile", limit=10)
        )
    finally:
        asyncio.run(verify.close())


def _assert_enqueued(db_path: str, requested_by: str) -> None:
    commands = _pending_reconciles(db_path)
    assert commands, (
        "CLI mutation of a scheduler-registered record must enqueue scheduler.reconcile — "
        "the running worker has no other way to pick up the change (#2229)"
    )
    assert all(c.status == TelegramCommandStatus.PENDING for c in commands)
    assert requested_by in {c.requested_by for c in commands}


# ---------------------------------------------------------------------------
# pipelines — content_generate_<id> is the periodic job per active pipeline
# ---------------------------------------------------------------------------


def test_pipeline_toggle_enqueues_reconcile(tmp_path, cli_init_patch):
    db_path, db = _make_db(tmp_path, "recon_toggle.db")
    _add_pipeline_prereqs(db)
    pipeline_id = _add_pipeline(db)

    with cli_init_patch(db, *_PIPELINE_INIT_DB_TARGETS):
        from tg_agent.cli.commands.pipeline import run

        run(_ns(pipeline_action="toggle", id=pipeline_id))

    _assert_enqueued(db_path, "cli:pipeline.toggle")


def test_pipeline_add_enqueues_reconcile(tmp_path, cli_init_patch):
    db_path, db = _make_db(tmp_path, "recon_add.db")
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

    _assert_enqueued(db_path, "cli:pipeline.add")


def test_pipeline_edit_enqueues_reconcile(tmp_path, cli_init_patch):
    db_path, db = _make_db(tmp_path, "recon_edit.db")
    _add_pipeline_prereqs(db)
    pipeline_id = _add_pipeline(db)

    with cli_init_patch(db, *_PIPELINE_INIT_DB_TARGETS):
        from tg_agent.cli.commands.pipeline import run

        run(
            _ns(
                pipeline_action="edit",
                id=pipeline_id,
                name="Edited",
                prompt_template="Edited prompt",
                source=None,
                target=None,
                llm_model=None,
                image_model=None,
                publish_mode=None,
                generation_backend=None,
                interval=30,
                active=None,
            )
        )

    _assert_enqueued(db_path, "cli:pipeline.edit")


def test_pipeline_delete_enqueues_reconcile(tmp_path, cli_init_patch):
    db_path, db = _make_db(tmp_path, "recon_delete.db")
    _add_pipeline_prereqs(db)
    pipeline_id = _add_pipeline(db)

    with cli_init_patch(db, *_PIPELINE_INIT_DB_TARGETS):
        from tg_agent.cli.commands.pipeline import run

        run(_ns(pipeline_action="delete", id=pipeline_id))

    _assert_enqueued(db_path, "cli:pipeline.delete")


def test_pipeline_import_enqueues_reconcile(tmp_path, cli_init_patch):
    db_path, db = _make_db(tmp_path, "recon_import.db")
    _add_pipeline_prereqs(db)
    import_file = tmp_path / "pipeline.json"
    import_file.write_text(
        json.dumps(
            {
                "name": "Imported",
                "prompt_template": "Summarize {source_messages}",
                "source_ids": [1001],
                "target_refs": ["+100|77"],
                "publish_mode": "auto",
                "is_active": True,
            }
        ),
        encoding="utf-8",
    )

    with cli_init_patch(db, *_PIPELINE_INIT_DB_TARGETS):
        from tg_agent.cli.commands.pipeline import run

        run(_ns(pipeline_action="import", file=str(import_file), name=None))

    _assert_enqueued(db_path, "cli:pipeline.import")


def test_pipeline_from_template_enqueues_reconcile(tmp_path, cli_init_patch):
    db_path, db = _make_db(tmp_path, "recon_from_tpl.db")
    _add_pipeline_prereqs(db)

    from tg_agent.services.pipeline_service import PipelineService

    templates = asyncio.run(PipelineService(db).list_templates())
    assert templates, "No builtin pipeline templates available"
    template_id = templates[0].id

    with cli_init_patch(db, *_PIPELINE_INIT_DB_TARGETS):
        from tg_agent.cli.commands.pipeline import run

        run(
            _ns(
                pipeline_action="from-template",
                template_id=template_id,
                name="FromTpl",
                source_ids="",
                target_refs="",
            )
        )

    _assert_enqueued(db_path, "cli:pipeline.from_template")


def test_pipeline_reconcile_is_deduplicated(tmp_path, cli_init_patch):
    db_path, db = _make_db(tmp_path, "recon_dedup.db")
    _add_pipeline_prereqs(db)
    pipeline_id = _add_pipeline(db)

    with cli_init_patch(db, *_PIPELINE_INIT_DB_TARGETS):
        from tg_agent.cli.commands.pipeline import run

        run(_ns(pipeline_action="toggle", id=pipeline_id))
        run(_ns(pipeline_action="toggle", id=pipeline_id))

    assert len(_pending_reconciles(db_path)) == 1


# ---------------------------------------------------------------------------
# search queries — sq_<id> is the periodic job per active tracked query
# ---------------------------------------------------------------------------


def _sq_run(action: str, **kwargs) -> None:
    from tg_agent.cli.commands.search_query import run

    run(_ns(search_query_action=action, **kwargs))


def _add_sq(db: Database, query: str) -> int:
    from tg_agent.database.bundles import SearchQueryBundle
    from tg_agent.services.search_query_service import SearchQueryService

    async def _add():
        svc = SearchQueryService(SearchQueryBundle.from_database(db))
        return await svc.add(query, 60, track_stats=True)

    return asyncio.run(_add())


def test_search_query_add_enqueues_reconcile(tmp_path, cli_init_patch):
    db_path, db = _make_db(tmp_path, "recon_sq_add.db")

    with cli_init_patch(db, "tg_agent.cli.runtime.init_db"):
        _sq_run("add", query="audit digest")

    _assert_enqueued(db_path, "cli:search_query.add")


def test_search_query_edit_enqueues_reconcile(tmp_path, cli_init_patch):
    db_path, db = _make_db(tmp_path, "recon_sq_edit.db")
    sq_id = _add_sq(db, "original")

    with cli_init_patch(db, "tg_agent.cli.runtime.init_db"):
        _sq_run("edit", id=sq_id, query="updated", interval=30)

    _assert_enqueued(db_path, "cli:search_query.edit")


def test_search_query_toggle_enqueues_reconcile(tmp_path, cli_init_patch):
    db_path, db = _make_db(tmp_path, "recon_sq_toggle.db")
    sq_id = _add_sq(db, "toggle_me")

    with cli_init_patch(db, "tg_agent.cli.runtime.init_db"):
        _sq_run("toggle", id=sq_id)

    _assert_enqueued(db_path, "cli:search_query.toggle")


def test_search_query_delete_enqueues_reconcile(tmp_path, cli_init_patch):
    db_path, db = _make_db(tmp_path, "recon_sq_delete.db")
    sq_id = _add_sq(db, "to_delete")

    with cli_init_patch(db, "tg_agent.cli.runtime.init_db"):
        _sq_run("delete", id=sq_id)

    _assert_enqueued(db_path, "cli:search_query.delete")
