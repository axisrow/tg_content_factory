"""The autouse pinned-root fixture of ``tests/conftest.py`` creates its ``config.yaml`` lazily (#2420).

Since #2420 a CLI command refuses a root that holds no ``config.yaml``, so the
fixture that pins ``TG_AGENT_ROOT`` to ``tmp_path`` gives that root an explicit
``{}`` — a test that just wants a working project has one. But ``tmp_path`` is
also every test's scratch directory: the export tests write an export set into
it and assert the listing holds nothing else. A file written eagerly by the
fixture broke thirteen of them on CI.

The contract pinned here: the ``{}`` is written when a test actually starts
the CLI against the pinned root, and never before.

Level: integration (a real CLI startup on a real directory).
"""

from __future__ import annotations

import os
from pathlib import Path
from unittest.mock import patch

import pytest
from typer.testing import CliRunner

import tg_agent.cli.typer_commands  # noqa: F401  (attaches commands to ``app``)
from tg_agent.cli import typer_app
from tg_agent.cli.typer_app import app

runner = CliRunner()

pytestmark = pytest.mark.integration


def test_a_test_that_never_starts_the_cli_sees_an_empty_tmp_path(tmp_path: Path):
    """Before any startup: the pinned root holds no configuration file.

    An export written into ``tmp_path`` must find the directory as pytest made
    it — this is what the export builder's directory listings rely on.
    """
    assert os.environ["TG_AGENT_ROOT"] == str(tmp_path)
    assert list(tmp_path.iterdir()) == []


def test_the_first_startup_of_the_pinned_root_writes_the_explicit_empty_mapping(
    tmp_path: Path, monkeypatch
):
    """A CLI startup against the pinned root finds — or gets — a valid ``{}``
    there, and runs on the defaults like before #2420."""
    monkeypatch.delenv("TGCF_DISABLE_TEST_DB_FALLBACK", raising=False)
    monkeypatch.setenv("TGCF_DISABLE_TEST_DB_FALLBACK", "1")

    with (
        patch.object(typer_app, "setup_logging"),
        patch.object(typer_app, "ensure_data_dirs"),
    ):
        result = runner.invoke(app, ["settings", "set", "probe2420.fixture", "ok"])

    assert result.exit_code == 0, result.output
    config = tmp_path / "config.yaml"
    assert config.read_text(encoding="utf-8").strip() == "{}"
    assert _setting(tmp_path / "data" / "tg_search.db", "probe2420.fixture") == "ok"


def test_a_startup_against_another_root_leaves_the_pinned_root_alone(tmp_path: Path, monkeypatch):
    """Only the pinned root gets the ``{}``: a test that names another root keeps
    full control of that directory (the refusal tests name a bare one on purpose)."""
    other = tmp_path / "other-root"
    other.mkdir()

    with (
        patch.object(typer_app, "setup_logging"),
        patch.object(typer_app, "ensure_data_dirs"),
    ):
        result = runner.invoke(app, ["--root", str(other), "channel", "list"])

    assert result.exit_code == 1
    assert result.exception.format_message().startswith("[CONFIG_NOT_FOUND]: ")
    assert list(other.iterdir()) == []
    # The pinned root was not the selected root: nothing was written into it either.
    assert [p.name for p in tmp_path.iterdir()] == ["other-root"]


def _setting(db: Path, key: str) -> str | None:
    import sqlite3

    if not db.exists():
        return None
    con = sqlite3.connect(db)
    try:
        row = con.execute("SELECT value FROM settings WHERE key = ?", (key,)).fetchone()
    except sqlite3.OperationalError:
        return None
    finally:
        con.close()
    return row[0] if row else None
