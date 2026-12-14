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
from pathlib import Path

from tg_agent.cli.commands.common import cli_error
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
    else:
        named = (root or "").strip() or os.environ.get(ROOT_ENV, "").strip()
        root_dir = Path(named).expanduser() if named else Path.home() / USER_ROOT
        config_path = root_dir / DEFAULT_CONFIG_NAME

    if config_path.is_dir():
        cli_error(f"Cannot init: {config_path} is a directory, not a config file.")
    if config_path.exists():
        if not force:
            cli_error(
                f"Config already exists: {config_path} — refusing to overwrite it (#2437). "
                "Edit it in place, or re-run with --force to replace it with the skeleton."
            )
        print(f"Overwriting existing config: {config_path}")

    config_path.parent.mkdir(parents=True, exist_ok=True)
    config_path.write_text(SKELETON_CONFIG, encoding="utf-8")

    print(f"Project root ready: {config_path.parent}")
    print(f"Config written: {config_path}")
    print("Next steps:")
    print("  1. Put Telegram credentials in the environment (my.telegram.org -> API")
    print("     development tools), or pass them to account add via --api-id/--api-hash:")
    print("     export TG_API_ID=... TG_API_HASH=...")
    print("  2. tg-agent account add --phone +<country><number>")
    print("  3. tg-agent account verify-code --phone <same phone> --code <code from Telegram>")
    print("  4. tg-agent account list   # should list the account")
