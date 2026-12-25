from __future__ import annotations

import argparse
import logging
import sys

from tg_agent.cli.commands.common import refuse_unusable_database_path
from tg_agent.cli.process_control import (
    ensure_no_sibling_daemon,
    pid_file_path,
    register_current_process,
    unregister_current_process,
)
from tg_agent.cli.runtime import validated_config
from tg_agent.utils.errors import error_text


def serve_worker(config_path: str) -> None:
    """Start the standalone Telegram worker runtime as the managed daemon.

    Shared body for every automation-first daemon entry: the Typer ``worker``
    command, the argparse ``run`` wrapper below, and ``restart`` (which stops
    the previous daemon, then calls this) all land here. Registers the
    managed PID file, so ``stop``/``restart`` and CLI processes (which run on
    its relay, #1868) see it; ``run_worker`` owns its own event loop, so this
    stays a plain ``def``. The automation contract has no human-facing surface.
    The configuration is loaded strictly (#2420): a daemon on a missing or
    empty file would be a false success on the defaults — `restart` reaches
    this with no validated object (its stop half is a control command), so the
    refusal is made here for that path.
    A database path that cannot be opened is refused before PID registration (#2352).
    """
    config = validated_config(config_path)
    refuse_unusable_database_path(config.database.path)
    pid_path = pid_file_path(config)
    try:
        # Refuse a double-spawn next to a daemon still registered on a
        # previous store path — it would end degraded (#1698).
        ensure_no_sibling_daemon(pid_path, config_path)
        register_current_process(pid_path)
    except RuntimeError as exc:
        logging.error(error_text(exc))
        sys.exit(1)

    try:
        # Lazy: the worker runtime (bootstrap, dispatchers, agent backends)
        # must not load for every other CLI subcommand's startup.
        from tg_agent.runtime.worker import run_worker

        run_worker(config)
    except KeyboardInterrupt:
        pass
    finally:
        unregister_current_process(pid_path)


def run(args: argparse.Namespace) -> None:
    serve_worker(args.config)
