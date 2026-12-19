from __future__ import annotations

import argparse
import sys

from tg_agent.cli.commands import worker
from tg_agent.cli.commands.common import refuse_unusable_database_path
from tg_agent.cli.process_control import (
    ProcessControlError,
    StopResult,
    pid_file_candidates,
    stop_server,
)
from tg_agent.config import load_control_config
from tg_agent.utils.errors import error_text

_GRACEFUL_STOP_NOTICE = (
    "Останавливаю сервер gracefully. Если сейчас идёт сбор канала, "
    "подожду завершения активной задачи; остальные останутся pending в БД."
)
_GRACEFUL_RESTART_NOTICE = (
    "Перезапускаю воркер gracefully. Если сейчас идёт сбор канала, "
    "подожду завершения активной задачи; остальные останутся pending в БД."
)


def _stop_managed_server(config_path: str, notice: str, *, force: bool = False) -> None:
    """Stop every daemon this project may have registered; exit(1) on refusal.

    PID-file candidates (#1698): a daemon keeps its launch-time store path
    across a store switch, so stop/restart probe all of them and terminate
    whichever is alive. UNMANAGED/TIMEOUT exit non-zero (#1714: a daemon
    owned by another project is never signalled — its provenance is printed
    to stderr, #1965; ``stop --force`` is the explicit operator escape hatch).
    """
    candidates = pid_file_candidates(config_path)
    try:
        print(notice)
        outcomes = [stop_server(path, force=force) for path in candidates]
    except ProcessControlError as exc:
        print(error_text(exc), file=sys.stderr)
        sys.exit(1)
    if all(outcome.result is StopResult.NOT_RUNNING for outcome in outcomes):
        paths = ", ".join(str(path) for path in candidates)
        print(f"Server is not running (no PID file: {paths}).")
        return
    # A refusal is a reason, not a result: stderr, exit 1.
    refused = [
        outcome for outcome in outcomes
        if outcome.result in (StopResult.UNMANAGED, StopResult.TIMEOUT)
    ]
    for outcome in outcomes:
        print(outcome.message, file=sys.stderr if outcome in refused else sys.stdout)
    if refused:
        sys.exit(1)


def stop_web(config_path: str, *, force: bool = False) -> None:
    """Stop the managed daemon(s) started by this app (graceful)."""
    _stop_managed_server(config_path, _GRACEFUL_STOP_NOTICE, force=force)


def _restart_failed_banner() -> None:
    print(
        "RESTART FAILED: the previous daemon was stopped, but the new worker did "
        "not start — NO daemon is running now. Read the startup error above, fix "
        "it, then run `tg-agent restart` (or `worker`) again; `tg-agent daemon "
        "status` reports the current state.",
        file=sys.stderr,
    )


def restart_web(config_path: str) -> None:
    """Restart the managed daemon: stop gracefully, then run the worker.

    The automation-first default daemon is the worker runtime WITHOUT the web
    panel — no web server, no WEB_PASS. To host the (deprecated) web panel
    use ``serve`` explicitly. A failed start phase is loud (#1714): the stop
    phase already terminated the old daemon, so silence would hide a
    zero-daemon machine.
    """
    # #2352: a config that cannot start a worker is refused before the stop —
    # it must not take the running daemon down with it. The path is read the
    # way `stop` reads it (#2353, `load_control_config`): a file the strict
    # loader refuses for another value keeps its stop half — the daemon is
    # stopped, and the start phase says that refusal.
    refuse_unusable_database_path(load_control_config(config_path).database.path)
    _stop_managed_server(config_path, _GRACEFUL_RESTART_NOTICE)
    try:
        worker.serve_worker(config_path)
    except SystemExit as exc:
        if exc.code in (None, 0):
            raise
        _restart_failed_banner()
        raise
    except Exception:
        _restart_failed_banner()
        raise


def run_stop(args: argparse.Namespace) -> None:
    stop_web(args.config)


def run_restart(args: argparse.Namespace) -> None:
    restart_web(args.config)
