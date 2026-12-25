from __future__ import annotations

import os
from pathlib import Path

#: Env override for the runtime data root (see :func:`data_root`).
DATA_DIR_ENV = "TG_AGENT_DATA_DIR"

#: Env override for the project root (see :func:`resolve_cli_root`, #1959).
ROOT_ENV = "TG_AGENT_ROOT"

#: The default config file name at a project root.
DEFAULT_CONFIG_NAME = "config.yaml"

#: The well-known user root holding the default project (#1959).
USER_ROOT = ".tg-agent"


class CliRootNotFoundError(RuntimeError):
    """No deterministic project root could be established (#1959).

    Raised before any filesystem write: a CLI invocation without a root
    refuses to invent state (a fresh DB, fresh data dirs) in whatever
    directory it happened to be launched from.
    """


class CliConfigNotFoundError(CliRootNotFoundError):
    """A deliberate ``--config`` names no existing file (#2316, #2420).

    Its own class so the CLI renders it as the configuration refusal it is —
    ``CONFIG_NOT_FOUND`` naming the path that was expected — and not as a
    root that is missing: the root is there, the file somebody typed is not.
    """


def resolve_cli_root(config: str | None = None, root: str | None = None) -> Path:
    """Deterministic project root for a CLI process (#1959).

    Resolution order — the invocation directory is never consulted:

    1. A deliberate ``--config <path>``: its parent directory is the root
       (the ``.env`` already loads from there; relative ``database.path`` /
       ``session_cache_dir`` now resolve there too). The named file must
       exist: a path somebody typed is an override, and an absent one is a
       mistyped path, not a project without a config file (#2316) —
       :class:`CliConfigNotFoundError`.
    2. ``--root`` / ``TG_AGENT_ROOT``: the named directory is the root. The
       configuration preflight of the CLI then requires ``config.yaml`` there
       (#2420): a directory without one is refused before anything is written,
       an explicit ``{}`` in it opts into the defaults.
    3. The well-known user root ``~/.tg-agent`` — but only when it actually
       holds ``config.yaml`` (an established project); a bare account-store
       directory must not silently become an empty database.
    4. Otherwise: :class:`CliRootNotFoundError` — fail fast, write nothing.

    The returned path is absolute and exists (steps 1–2 verify the
    directory; step 1 also the config file; step 3 verifies the config file).
    """
    if config is not None:
        # An empty --config "" is an explicit argument too: spelled falsy it
        # fell through to --root/defaults here, while the caller kept marking
        # the option explicit and resolved "" to the caller directory as the
        # config path — a directory load_config refused late, after startup
        # directories were created (#2316).
        path = Path(config).expanduser()
        if not path.is_absolute():
            path = Path.cwd() / path
        parent = path.parent
        shown = config if config else '""'
        if not parent.is_dir():
            raise CliRootNotFoundError(
                f"tg-agent root not found: --config {shown} points into a missing directory {parent}"
            )
        # The tolerance of a project that never had a config file is gone
        # (#2420): a path somebody typed names a file, and so does --root.
        if not path.is_file():
            raise CliConfigNotFoundError(
                f"tg-agent root not found: --config {shown} "
                f"{'is not a file' if path.exists() else 'does not exist'} — a deliberate --config "
                f"names the config file to load"
            )
        return parent.resolve()
    named = (root or "").strip() or os.environ.get(ROOT_ENV, "").strip()
    if named:
        root_dir = Path(named).expanduser()
        if not root_dir.is_dir():
            raise CliRootNotFoundError(
                f"tg-agent root not found: --root/TG_AGENT_ROOT {named} does not exist"
            )
        return root_dir.resolve()
    home = Path.home() / USER_ROOT
    if (home / DEFAULT_CONFIG_NAME).is_file():
        return home.resolve()
    raise CliRootNotFoundError(
        f"no tg-agent root: no --config, no --root/{ROOT_ENV}, and ~/{USER_ROOT}/{DEFAULT_CONFIG_NAME} "
        "is absent — the current directory is never used (#1959); set TG_AGENT_ROOT to the project "
        f"root holding {DEFAULT_CONFIG_NAME}, or pass --config explicitly; "
        f"first run? create the default root with: tg-agent init (#2437)"
    )


def data_root() -> Path:
    """Runtime data root for write paths: logs, downloads, generated images (#1595).

    Must never resolve inside the package directory — for a wheel install that
    is site-packages, which may be read-only. Defaults to ``./data`` (cwd),
    the same working-directory convention as config.yaml and the default DB
    path ``data/tg_search.db``; ``TG_AGENT_DATA_DIR`` overrides. Read at call
    time so the override works both from the process env and from ``.env``
    (loaded after module import by CLI startup).
    """
    override = os.environ.get(DATA_DIR_ENV)
    return Path(override).expanduser() if override else Path("data")


def image_dir() -> Path:
    """Generated images: written by the image tool, served at ``/data/image``."""
    return data_root() / "image"
