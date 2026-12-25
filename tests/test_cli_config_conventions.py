"""Structural guard: a CLI command module never loads the configuration permissively (#2420).

`apply_startup` validates the configuration of the selected root once, strictly
(`load_cli_config`), and the command consumes that object —
`tg_agent.cli.runtime.validated_config`, the seam `init_db`, `worker` and
`serve` go through. A command module under ``tg_agent/cli/commands`` that calls
``load_config`` directly makes a second, PERMISSIVE load on the command path:
if the file vanishes or is emptied between the preflight and that reload, the
command silently runs on the defaults — the #2316 class the preflight exists to
remove. The rule is the CLAUDE.md "CLI root resolution (#1959)" bullet:
"never a second permissive load", "`load_config` … for internal callers alone".

An AST scan (the shape of ``test_provenance_conventions.py``): every ``import``
of ``load_config`` in a command module is refused, whether it is used through
the module global or re-exported. The internal callers the rule sanctions —
``tg_agent/config.py`` itself, the control commands' ``load_control_config``,
the gateway's enrollment — live outside the scanned directory.

Offline, pure: no test of the CLI runs here.
"""

from __future__ import annotations

import ast
from pathlib import Path

import pytest

SRC_DIR = Path(__file__).resolve().parent.parent / "tg_agent"
COMMANDS_DIR = SRC_DIR / "cli" / "commands"

#: The permissive loader a command module must not import.
PERMISSIVE_LOADER = "load_config"

#: Where the strict seam is, for the message a failure prints.
STRICT_SEAM = "tg_agent.cli.runtime.validated_config"


def _command_sources() -> list[Path]:
    return sorted(COMMANDS_DIR.rglob("*.py"))


def _permissive_imports(source: Path) -> list[tuple[int, str]]:
    """``(line, spelling)`` of every import of ``load_config`` in *source*."""
    tree = ast.parse(source.read_text(encoding="utf-8"), filename=str(source))
    found: list[tuple[int, str]] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom):
            for alias in node.names:
                if alias.name == PERMISSIVE_LOADER:
                    found.append((node.lineno, f"from {node.module or '.'} import {alias.name}"))
        elif isinstance(node, ast.Import):
            for alias in node.names:
                if alias.name == PERMISSIVE_LOADER:
                    found.append((node.lineno, f"import {alias.name}"))
    return found


@pytest.mark.mutmut_skip
def test_no_command_module_imports_the_permissive_loader():
    """Every command module under ``tg_agent/cli/commands``: no ``load_config`` import.

    The scan covers a direct call, a re-export (``from x import load_config`` in a
    module that another command imports it from) and an aliased import alike —
    the name is what the rule is about, not how it is spelled.
    """
    offenders: dict[str, list[str]] = {}
    for source in _command_sources():
        if source.name == "init.py":
            # #2438's onboarding command writes the project skeleton and reads what
            # it has just written (init's own pre-startup bootstrap): there is no
            # validated seam to stand in yet — the rule narrowly accounts for this
            # one path (2420 review). What it writes is judged strictly by the next
            # ordinary command through the seam: a skeleton that is missing or
            # invalid refuses it. An init followed by an ordinary command is what
            # #2438 pins on the merged tree.
            continue
        imports = _permissive_imports(source)
        if imports:
            offenders[str(source.relative_to(SRC_DIR.parent))] = [
                f"line {line}: {spelling}" for line, spelling in imports
            ]
    assert not offenders, (
        "A CLI command module imports the permissive `load_config` (#2420): a second "
        "permissive load on the command path runs on the defaults when the file "
        "vanishes or is emptied after the preflight. Load through "
        f"`{STRICT_SEAM}` (the object `apply_startup` validated), or — when the "
        "marker changed under the command — `runtime.reload_validated_config`, "
        "which is strict as well:\n  " + "\n  ".join(f"{path}: {lines}" for path, lines in offenders.items())
    )


@pytest.mark.mutmut_skip
def test_the_strict_seam_is_what_init_db_worker_and_serve_go_through():
    """The three entry points the rule names load through the strict seam, not the loader."""
    for relative in ("cli/runtime.py", "cli/commands/worker.py", "cli/commands/serve.py"):
        source = SRC_DIR / relative
        assert not _permissive_imports(source), f"{relative} imports the permissive loader"
        assert "validated_config" in source.read_text(encoding="utf-8"), relative
