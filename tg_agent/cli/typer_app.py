"""Typer scaffold for the CLI (epic #959, Wave 0 — issue #1120).

This module is the *foundation* for migrating the argparse CLI to Typer. It
introduces nothing user-facing on its own: no leaf commands are registered yet,
so ``python -m tg_agent.main`` keeps routing through the argparse path in
``tg_agent/cli/main.py``. Waves 1–4 attach their migrated commands to ``app`` here.

Four pieces make up the scaffold:

* ``app`` — the single :class:`typer.Typer` application that replaces the
  hand-rolled ``subparsers.add_parser`` + dict-dispatcher in ``main()``.
* ``main_callback`` — the ``@app.callback()`` that owns the global options
  (``--version`` / ``--config``). It only *records* the resolved config on
  ``ctx.obj``; it deliberately runs **no** startup side effects (see
  ``apply_startup`` for why).
* ``apply_startup`` — performs the startup side effects of the current
  ``tg_agent/cli/main.py::main()`` (lines 37–48) *one-to-one*: export
  ``TG_CONFIG_PATH`` (abspath), load the ``.env`` next to the config, set up
  logging and ensure the data dirs exist. Migrated commands call it as their
  first line. Keeping it out of the callback is what makes the Typer path
  argparse-identical for ``--help``: in argparse those side effects run *after*
  ``parse_args()``, which short-circuits on any ``--help`` (root **or
  subcommand**); a Typer ``@app.callback()`` body, by contrast, still runs when
  a *subcommand's* ``--help`` is requested, so putting the side effects there
  would spuriously touch the env / filesystem on ``mycmd --help``.
* ``run_async`` — the async bridge. Migrated command functions stay plain
  ``def`` (so Typer can introspect their type-hints) and call
  ``run_async(_impl(...))`` for the async body. Exactly one ``asyncio.run`` per
  process, so Wave 1–4 commands never nest event loops.
"""

from __future__ import annotations

import asyncio
import os
from collections.abc import Coroutine
from dataclasses import dataclass
from pathlib import Path
from typing import Any, TypeVar

import click
import typer

from tg_agent import __version__
from tg_agent.cli.dotenv import load_cli_dotenv
from tg_agent.cli.runtime import ensure_data_dirs, remember_validated, setup_logging
from tg_agent.config import AppConfig, ConfigError, load_cli_config
from tg_agent.paths import (
    DEFAULT_CONFIG_NAME,
    ROOT_ENV,
    CliConfigNotFoundError,
    CliRootNotFoundError,
    resolve_cli_root,
)
from tg_agent.utils.errors import error_text

_T = TypeVar("_T")

#: Default config path for the ``--config`` global option (see ``main_callback``).
DEFAULT_CONFIG = DEFAULT_CONFIG_NAME

app = typer.Typer(
    no_args_is_help=True,
    add_completion=True,
    help="TG Post Search",
)


@dataclass
class CliState:
    """Per-invocation CLI state carried on ``ctx.obj``.

    ``config`` is the raw ``--config`` value (not the abspath) so commands can
    pass it through to ``apply_startup`` exactly as ``main()`` does.
    ``config_explicit`` distinguishes a deliberate ``--config`` (its directory
    becomes the project root) from the default name, which routes through the
    root resolution instead of the invocation directory (#1959). ``started``
    makes ``apply_startup`` idempotent — a second call within the same process
    is a no-op, so chained internal command calls don't re-run logging setup.
    ``validated`` is the configuration ``apply_startup`` validated (#2420): the
    command consumes that object, and never a second permissive load of the
    same file; ``None`` for the control commands, which load tolerantly.
    """

    config: str = DEFAULT_CONFIG
    config_explicit: bool = False
    root: str | None = None
    started: bool = False
    validated: AppConfig | None = None


def run_async(coro: Coroutine[Any, Any, _T]) -> _T:
    """Run *coro* to completion with exactly one ``asyncio.run`` per process.

    The async bridge for the Typer CLI. Migrated commands keep a synchronous
    ``def`` signature (Typer derives the option/argument schema from the
    type-hints) and delegate their async body through this helper::

        @app.command()
        def collect(ctx: typer.Context, channel_id: int | None = None) -> None:
            apply_startup(ctx)
            run_async(_collect_impl(channel_id))

    Centralising the ``asyncio.run`` call here keeps the "one event loop per
    process" invariant that the argparse handlers rely on — no command nests
    a second loop, and the pattern stays uniform across Waves 1–4.
    """
    return asyncio.run(coro)


def apply_startup(ctx: typer.Context, *, rotate_log: bool = False, control: bool = False) -> None:
    """Run the global startup side effects, ported 1:1 from ``main()``.

    Establishes the deterministic project root first (#1959): explicit
    ``--config``, then ``--root``/``TG_AGENT_ROOT``, then the well-known
    ``~/.tg-agent`` — never the invocation directory. A deliberate
    ``--config`` must name an existing file (#2316): an absent one is
    refused here like a missing directory. The process then ``chdir``s to
    that root, so every cwd-relative resolution downstream (the
    default ``config.yaml``, ``data/``, the relative ``database.path``, PID
    files, the global-store marker) lands in the root no matter where the CLI
    was launched from. Without a root the CLI fails with a one-line cause
    before anything is written.

    The configuration of the selected root is then validated once, strictly
    (#2420) — before logging, the data directories and the command body, so a
    refused project gets no database, no log and no ``data/``: no file
    (``CONFIG_NOT_FOUND``), a file without a document (``CONFIG_EMPTY``) and
    a document the schema refuses (``CONFIG_INVALID``) each leave as one
    ``Error: [CONFIG_…]: <path>`` line, exit 1. The validated object is kept on
    the state for the command to consume; an explicit ``{}`` opts into the
    defaults. ``control`` is for ``stop``, ``restart`` and ``daemon status``
    alone: the way to stop or inspect a daemon that already runs must not
    depend on a readable file (PRs #2397/#2417), so they skip the preflight and
    load tolerantly where they need the project's paths.

    Then, as before: export the resolved config path as ``TG_CONFIG_PATH``
    (abspath, so spawned subprocesses such as plugins inherit the right
    config / DB), export the resolved root as ``TG_AGENT_ROOT`` for the same
    reason, load the ``.env`` next to the config, set up logging and ensure
    the data directories exist.

    ``rotate_log`` marks the long-lived processes (``worker``/``serve``) that
    own ``app.log`` and may rotate it; every other process appends without
    rotating (#1880).

    Migrated commands call this as their first line. It lives here — on the
    command execution path — rather than in ``main_callback`` so that a
    ``subcommand --help`` invocation never triggers it: argparse short-circuits
    subcommand help during ``parse_args()`` *before* these side effects run, and
    a Typer callback body does not, so co-locating them with the command keeps
    the two entry points behaviourally identical. Idempotent via
    ``CliState.started`` so a second call in the same process is a no-op.
    """
    state = ctx.ensure_object(CliState)
    if state.started:
        return
    state.started = True

    try:
        root = resolve_cli_root(
            config=state.config if state.config_explicit else None,
            root=state.root,
        )
    except CliConfigNotFoundError as exc:
        # A `--config` somebody typed names no file (#2316): the stable
        # identifier of a missing configuration, naming the path expected.
        named = Path(state.config).expanduser()
        if not named.is_absolute():
            named = Path.cwd() / named
        raise ConfigError(
            f"{named.resolve()}: no config file there — {error_text(exc)}",
            identifier=ConfigError.NOT_FOUND,
        ) from None
    except CliRootNotFoundError as exc:
        raise click.ClickException(error_text(exc)) from None

    # A deliberate relative --config names a file next to the CALLER — resolve
    # it against the invocation directory before the chdir. The default name
    # belongs to the root: <root>/config.yaml.
    if state.config_explicit:
        config_path = Path(state.config).expanduser()
        if not config_path.is_absolute():
            config_path = Path.cwd() / config_path
        config_path = config_path.resolve()
        # Every command consumes ctx.obj.config against the (new) cwd, so a
        # relative explicit path must carry its resolved absolute form: after
        # the chdir "conf/prod.yaml" would re-resolve against the root and
        # silently load defaults instead of the named file.
        state.config = str(config_path)
    else:
        config_path = root / DEFAULT_CONFIG

    os.chdir(root)
    # Export both so spawned subprocesses inherit the same deterministic
    # project (AppConfig doesn't carry its source; a child learns a
    # non-default root/config only this way).
    os.environ[ROOT_ENV] = str(root)
    os.environ["TG_CONFIG_PATH"] = str(config_path)

    # The .env of the selected root is read before the validation that depends
    # on the environment (`${VAR}` placeholders, TG_PROXY): it makes no write.
    load_cli_dotenv(str(config_path))
    state.validated = None
    if control:
        # A control command loads tolerantly where it needs the project's
        # paths; nothing of a previous validation in this process may stand
        # in for a file the operator is not admitted on.
        remember_validated(None, config_path)
    else:
        # The one strict load: `ConfigError` is a ClickException, so `main()`
        # renders one `Error: [CONFIG_…]: <path>` line and exits 1 — here,
        # before the log file, the data directories and the command body.
        state.validated = load_cli_config(config_path)
        remember_validated(state.validated, config_path)
    try:
        setup_logging(rotate=rotate_log)
        ensure_data_dirs()
    except OSError as exc:
        # A root the process cannot write its log file or data directories into
        # is refused like a missing one — one line, exit 1 — instead of a
        # PermissionError traceback (#2351).
        raise click.ClickException(
            f"cannot set up tg-agent root {root}: {error_text(exc)}"
        ) from None


def _version_callback(value: bool) -> None:
    """Eager ``--version`` handler: print and exit before any command runs.

    Mirrors argparse ``action="version"``, which exits *before* the dispatcher
    runs. The version string itself (``tg_agent.__version__``) is the hard parity
    invariant from #1120; being eager means ``--version`` short-circuits the
    whole CLI, so no command body / startup side effect ever fires for it.
    """
    if value:
        typer.echo(f"tg-agent {__version__}")
        raise typer.Exit()


@app.callback()
def main_callback(
    ctx: typer.Context,
    config: str | None = typer.Option(
        None,
        "--config",
        help=(
            "Deliberate config override naming an existing file; its directory becomes the "
            "project root. Without it the root comes from --root/TG_AGENT_ROOT, then ~/.tg-agent "
            "(when it holds config.yaml) — never the invocation directory (#1959)."
        ),
    ),
    root: str | None = typer.Option(
        None,
        "--root",
        help=(
            "Project root directory holding config.yaml/.env. "
            "TG_AGENT_ROOT sets the same thing; ~/.tg-agent is the default when configured."
        ),
    ),
    version: bool = typer.Option(
        False,
        "--version",
        callback=_version_callback,
        is_eager=True,
        help="Show version and exit",
    ),
) -> None:
    """Record global options on ``ctx.obj``; run no side effects here.

    The callback only records ``--config`` / ``--root`` (and lets the eager
    ``--version`` callback handle versioning). The actual startup work —
    including the #1959 root resolution — is deferred to ``apply_startup``,
    invoked by each command — see that function and the module docstring for
    why the side effects must not live here (a ``subcommand --help`` request
    still executes this callback body, but must not touch the env /
    filesystem, to stay argparse-identical).
    """
    state = ctx.ensure_object(CliState)
    state.config = config if config is not None else DEFAULT_CONFIG
    state.config_explicit = config is not None
    state.root = root
