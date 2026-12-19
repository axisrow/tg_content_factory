"""First-run onboarding: create the default project root (#2437).

#1959 made root resolution deterministic and write-nothing, which left a clean
machine at a dead end: the resolver names ``~/.tg-agent/config.yaml`` as the
default root it knows, yet no command could create it — the first run failed
with no way forward. ``init`` is that missing path: it writes the skeleton
config at the default location (or an explicit ``--root`` / ``--config``) and
prints the exact next commands up to a working ``account add``. It is the one
command that deliberately runs **before** ``apply_startup`` — its job is to
create the root ``apply_startup`` would refuse to resolve.
"""

from __future__ import annotations

import os
import shlex
from pathlib import Path

from tg_agent.cli.commands.common import cli_error
from tg_agent.config import load_config
from tg_agent.paths import DEFAULT_CONFIG_NAME, ROOT_ENV, USER_ROOT

#: The first-run skeleton. ``${VAR}`` placeholders are dropped entirely when the
#: env var is empty/absent (`_walk_and_substitute`), so this file loads as pure
#: built-in defaults until the operator fills in credentials.
SKELETON_CONFIG = """\
# tg-agent project config — created by `tg-agent init` (#2437).
# A ${VAR} value is dropped when the env var is empty/absent, so this skeleton
# loads as built-in defaults until you fill it in; nothing here is required.
telegram:
  api_id: ${TG_API_ID}
  api_hash: ${TG_API_HASH}

database:
  path: "data/tg_search.db"

security:
  session_encryption_key: ${SESSION_ENCRYPTION_KEY}
"""

_OVERWRITE_REFUSAL = (
    "Config already exists: {path} — refusing to overwrite it (#2437). "
    "Edit it in place, or re-run with --force to replace it with the skeleton."
)


def init_impl(root: str | None, config: str | None, *, force: bool) -> None:
    """Create the target project root + skeleton config, print the next steps.

    Target resolution mirrors #1959 without requiring an established root:
    an explicit ``--config`` names the file itself (its parent becomes the
    root), then ``--root``/``TG_AGENT_ROOT``, then the well-known
    ``~/.tg-agent``. An existing config is never overwritten silently:
    the command refuses until ``--force`` says so.
    """
    if config:
        config_path = Path(config).expanduser()
        if not config_path.is_absolute():
            config_path = Path.cwd() / config_path
        # A fresh process must land in the same project: carry the explicit
        # target into every printed command (#2438 review).
        prefix = f"tg-agent --config {shlex.quote(str(config_path))} "
    else:
        named = (root or "").strip() or os.environ.get(ROOT_ENV, "").strip()
        # resolve() anchors a relative --root/TG_AGENT_ROOT to the invocation
        # directory: the printed commands must select the same project from
        # any cwd (as resolve_cli_root does, #2438 review).
        root_dir = (Path(named).expanduser() if named else Path.home() / USER_ROOT).resolve()
        config_path = root_dir / DEFAULT_CONFIG_NAME
        prefix = (
            f"tg-agent --root {shlex.quote(str(root_dir))} " if named else "tg-agent "
        )

    if config_path.is_dir():
        cli_error(f"Cannot init: {config_path} is a directory, not a config file.")

    config_path.parent.mkdir(parents=True, exist_ok=True)
    existed = config_path.exists()
    if force:
        config_path.write_text(SKELETON_CONFIG, encoding="utf-8")
        if existed:
            print(f"Overwriting existing config: {config_path}")
    else:
        # Exclusive creation is the overwrite guard itself: a config appearing
        # between any earlier check and the write is refused, not truncated.
        try:
            with config_path.open("x", encoding="utf-8") as fh:
                fh.write(SKELETON_CONFIG)
        except FileExistsError:
            cli_error(_OVERWRITE_REFUSAL.format(path=config_path))

    # A first-run project must use its configured database from the very first
    # command: the #1770 fixture fallback fires while the real DB file is
    # absent (and can be erased by test-db build), so init creates the empty
    # file — startup applies the production schema to it.
    db_path = Path(load_config(config_path, apply_marker=False).database.path)
    if not db_path.is_absolute():
        db_path = config_path.parent / db_path
    db_path.parent.mkdir(parents=True, exist_ok=True)
    if not db_path.exists():
        db_path.touch()
        print(f"Database created: {db_path}")

    print(f"Project root ready: {config_path.parent}")
    print(f"Config written: {config_path}")
    print("Next steps:")
    print("  1. Put Telegram credentials in the environment (my.telegram.org -> API")
    print("     development tools): export TG_API_ID=... TG_API_HASH=...")
    print("  2. Put a session encryption key in the environment (generate a random secret):")
    print(f"     export SESSION_ENCRYPTION_KEY=...   # or store it once: {prefix}key set")
    print(f"  3. {prefix}account add --phone +<country><number>")
    print(f"  4. {prefix}account verify-code --phone <same phone> --code <code from Telegram>")
    print(f"  5. {prefix}account list   # should list the account")
