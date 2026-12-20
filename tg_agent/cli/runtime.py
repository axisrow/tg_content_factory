from __future__ import annotations

import asyncio
import logging
from collections.abc import Iterable
from logging.handlers import RotatingFileHandler, WatchedFileHandler
from pathlib import Path

import click

from tg_agent.cli import worker_handoff
from tg_agent.config import AppConfig, load_cli_config, resolve_session_encryption_secret
from tg_agent.database import Database
from tg_agent.paths import data_root
from tg_agent.settings_utils import parse_int_setting
from tg_agent.telegram.client_pool import ClientPool
from tg_agent.test_db import resolve_startup_db_path
from tg_agent.utils.errors import error_text
from tg_agent.utils.safe_logging import RedactingFormatter
from tg_shared.auth import TelegramAuth

_LOG_FORMAT = "%(asctime)s [%(levelname)s] %(name)s: %(message)s"
_LOG_DATEFMT = "%Y-%m-%d %H:%M:%S"


def app_log_path() -> Path:
    """app.log under the runtime data root, resolved at call time (#1595)."""
    return data_root() / "app.log"


def install_log_redaction(handler: logging.Handler, *, fmt: str = _LOG_FORMAT) -> None:
    """Make a handler redact phone/query PII in its emitted output (#785).

    Swaps the handler's formatter for a ``RedactingFormatter`` (idempotent),
    preserving the existing format/datefmt. Redaction is per-handler output only
    and does not mutate the shared LogRecord, so record-level consumers such as
    pytest ``caplog`` keep seeing the original message.
    """
    if isinstance(handler.formatter, RedactingFormatter):
        return
    existing = handler.formatter
    datefmt = getattr(existing, "datefmt", None) or _LOG_DATEFMT
    fmt = getattr(existing, "_fmt", None) or fmt
    handler.setFormatter(RedactingFormatter(fmt, datefmt=datefmt))


def setup_logging(log_path: Path | None = None, *, rotate: bool = False) -> None:
    """Attach the app.log file handler.

    ``rotate`` is for the long-lived processes that own ``app.log`` — the
    worker/serve daemons; only they may rotate it. Every other CLI process
    appends through a ``WatchedFileHandler``, which follows renames: a
    short-lived command or a test run can no longer rotate the file out from
    under the daemon and leave it writing into ``app.log.1`` (#1880, #1879).
    """
    log_path = log_path or app_log_path()
    logging.basicConfig(
        level=logging.INFO,
        format=_LOG_FORMAT,
        datefmt=_LOG_DATEFMT,
    )
    # aiosqlite echoes every executed statement WITH its bound params at DEBUG —
    # that includes the encrypted session blob on account inserts. The redaction
    # filter masks phones/queries, not arbitrary SQL params, so pin the driver to
    # INFO so a session secret can't leak even if the root logger is raised to
    # DEBUG for diagnostics (#1146 review).
    logging.getLogger("aiosqlite").setLevel(logging.INFO)
    root = logging.getLogger()
    for h in root.handlers:
        install_log_redaction(h)
    for h in root.handlers:
        if (
            isinstance(h, (RotatingFileHandler, WatchedFileHandler))
            and getattr(h, "baseFilename", None) == str(log_path)
        ):
            return
    log_path.parent.mkdir(parents=True, exist_ok=True)
    if rotate:
        rfh: logging.Handler = RotatingFileHandler(
            str(log_path),
            maxBytes=10 * 1024 * 1024,
            backupCount=3,
            encoding="utf-8",
        )
    else:
        rfh = WatchedFileHandler(str(log_path), encoding="utf-8")
    install_log_redaction(rfh)
    root.addHandler(rfh)


NO_ACCOUNTS_HINT = (
    "No connected accounts. Add one with `tg-agent account add` "
    "(or attach shared ones: `tg-agent global enable --account PHONE`)."
)


def ensure_data_dirs() -> None:
    """Create all data subdirectories once at startup."""
    for sub in ("image", "images", "downloads", "photo_uploads", "telegram_sessions"):
        (data_root() / sub).mkdir(parents=True, exist_ok=True)


def redirect_logging_to_file(path: str | Path | None = None) -> list[logging.Handler]:
    """Replace console handlers with file handler for TUI mode. Returns removed handlers."""
    path = path or data_root() / "agent_tui.log"
    root = logging.getLogger()
    removed: list[logging.Handler] = []
    for h in root.handlers[:]:
        if isinstance(h, logging.StreamHandler) and not isinstance(h, logging.FileHandler):
            removed.append(h)
            root.removeHandler(h)
    fh = logging.FileHandler(str(path), encoding="utf-8")
    install_log_redaction(fh)
    root.addHandler(fh)
    return removed


def restore_logging(removed_handlers: list[logging.Handler] | logging.Handler | None) -> None:
    """Restore console handlers after TUI exits."""
    root = logging.getLogger()
    for h in root.handlers[:]:
        # Remove only plain FileHandlers (TUI log), not RotatingFileHandler (app.log)
        if type(h) is logging.FileHandler:
            h.close()
            root.removeHandler(h)
    if isinstance(removed_handlers, list):
        for h in removed_handlers:
            root.addHandler(h)
    elif removed_handlers:
        root.addHandler(removed_handlers)


def _install_daemon_waker(config) -> None:
    """Enqueues from this CLI process wake the live daemon's queues at once (#1868).

    Without a daemon (or with one that serves no relay) the hook does nothing and
    the work waits for its next start, exactly as before. The daemon lookup — a
    process probe plus the endpoint file — runs once per event loop, so a bulk
    hand-off (``collect`` over hundreds of channels) pays one loopback round trip
    per row, not a process probe.
    """
    from tg_agent.runtime import wake

    lookup: dict = {}

    def daemon_endpoint():
        loop = asyncio.get_running_loop()
        if lookup.get("loop") is not loop:
            endpoint = None
            if worker_handoff.serve_is_running(config):
                from tg_agent.telegram.relay import read_endpoint, relay_endpoint_path

                endpoint = read_endpoint(relay_endpoint_path(config.database.path))
            lookup.update(loop=loop, endpoint=endpoint)
        return lookup["endpoint"]

    async def wake_daemon(queue: str) -> None:
        endpoint = daemon_endpoint()
        if endpoint is None:
            return
        from tg_agent.telegram.relay import RelayConnection

        try:
            async with asyncio.timeout(2.0):
                connection = await RelayConnection.open(endpoint)
                try:
                    await connection.call("wake", queue=queue)
                finally:
                    await connection.close()
        except BaseException:
            lookup["endpoint"] = None  # the daemon went away: stop knocking for this run
            raise

    wake.set_remote(wake_daemon)


async def init_db(config_path: str):
    # The configuration `apply_startup` validated for this very path (#2420) —
    # the strict object the command was admitted on, never a second permissive
    # load; a caller outside `apply_startup` gets the same strict answer here.
    config = validated_config(config_path)
    _install_daemon_waker(config)
    # #2352: a database.path no database can be opened at is a refusal — the
    # reason on stderr, exit 1 — before anything is opened or built. The helper
    # is the command layer's (it exits through cli_error); imported here because
    # a module import would close the cycle typer_app -> runtime -> commands.
    from tg_agent.cli.commands.common import refuse_unusable_database_path

    refuse_unusable_database_path(config.database.path)
    # #1770: absent real DB -> fixture test DB + "test mode is on" warning
    # (TGCF_DISABLE_TEST_DB_FALLBACK=1 restores the previous behavior).
    config.database.path = await resolve_startup_db_path(config)
    db = Database(
        config.database.path,
        session_encryption_secret=resolve_session_encryption_secret(config),
        cache_size_kb=config.database.cache_size_kb,
        mmap_size_mb=config.database.mmap_size_mb,
    )
    await db.initialize()
    return config, db


# The last configuration `apply_startup` validated, with the path it came from
# (#2420). One CLI process is one command; the `*_impl` bodies receive the
# config path and not the Click context, so the validated object is kept here
# for `init_db` to take. `None` after a control command or a reset.
_validated: tuple[AppConfig, str] | None = None


def remember_validated(config: AppConfig | None, config_path: str | Path) -> None:
    """Keep the configuration ``apply_startup`` just validated, or drop it for a control command."""
    global _validated
    _validated = None if config is None else (config, str(Path(config_path).resolve()))


def validated_config(config_path: str) -> AppConfig:
    """The configuration ``apply_startup`` validated for *config_path* (#2420).

    The command consumes the object the preflight validated — never a second,
    permissive load of the same file that could disagree with it (an empty
    file the permissive loader takes for the defaults, an unknown key warned
    twice). A caller that did not go through ``apply_startup`` — a test's
    ``*_impl`` call, an in-process consumer — gets the same strict answer for
    the path, so no path into the database runs on a configuration the CLI
    would refuse.
    """
    path = Path(config_path).expanduser()
    if not path.is_absolute():
        path = Path.cwd() / path
    resolved = str(path.resolve())
    if _validated is not None and _validated[1] == resolved:
        return _validated[0]
    return load_cli_config(config_path)


def reload_validated_config(config_path: str) -> AppConfig:
    """The configuration re-read strictly from *config_path*, the slot refreshed (#2420).

    For the few commands that change what the configuration depends on under
    themselves — `global enable` / `global disable` write or remove the
    gateway marker, which decides `database.path` — and then report the
    result. The re-read is the strict load, never `load_config`: a file that
    vanished or was emptied since the preflight is refused, not taken for the
    defaults. The slot takes the new object, so a later `init_db` of the same
    command sees the marker's effect and not the stale preflight object.
    """
    config = load_cli_config(config_path)
    remember_validated(config, config_path)
    return config


async def refresh_gateway_catalog(config, db, *, launch: bool = True) -> list[dict] | None:
    """Gateway-bound project: mirror the shared catalog (best effort, cached on failure).

    Returns the live catalog rows, or ``None`` when the gateway could not be reached and
    the mirror keeps its cached copy. ``launch=False`` (a caller that only validates
    configuration — the ``--phone`` check, #2364 review) refreshes through an
    already-running gateway alone: a stopped one is not started, because its
    ``serve`` connects active accounts before the caller validates anything; the
    cached mirror answers instead.
    """
    from tg_agent.gateway.catalog import ProjectAccountCatalog
    from tg_agent.gateway.client import TelegramGatewayClient

    client = None
    rows = None
    try:
        if launch:
            client = await TelegramGatewayClient.from_config(config)
        else:
            client = await TelegramGatewayClient.from_running(config)
            if client is None:
                logging.getLogger(__name__).warning(
                    "Gateway not running; using cached account metadata"
                )
                return None
        rows = await ProjectAccountCatalog(db, client).refresh()
    except (OSError, RuntimeError) as exc:
        logging.getLogger(__name__).warning("Gateway unavailable; using cached account metadata: %s",
                                            type(exc).__name__)
    finally:
        if client is not None:
            await client.close()
    return rows


async def _gateway_relay(config, db):
    """Gateway-bound project: the shared gateway owns the connections (#1868)."""
    from tg_agent.gateway.catalog import connect_project

    return (await connect_project(config, db)).connection


class DaemonRelayUnavailableError(click.ClickException):
    """A live daemon owns the sessions but serves no usable relay (#1868).

    A ``ClickException`` so ``main()`` prints it to stderr and exits 1 without a
    traceback. It only happens across an upgrade: the daemon still runs the old
    version (no relay, or another relay protocol) and must be restarted.
    """


async def _daemon_relay(config):
    """The relay of this project's live daemon, or ``None`` when no daemon runs.

    While a daemon runs it owns every account connection; this process then runs
    its Telegram requests on the daemon's connections instead of opening its own
    (#1868). A daemon that is still starting gets a short grace to publish its
    relay; one that has none is an older version and must be restarted.
    """
    if not worker_handoff.serve_is_running(config):
        return None
    from tg_agent.telegram.relay import RelayConnection, RelayError

    pid = worker_handoff.running_daemon_pid(config)
    holder = f"PID {pid}" if pid is not None else "see `tg-agent daemon status`"
    if worker_handoff.daemon_is_legacy_panel(config):
        raise DaemonRelayUnavailableError(
            f"The running tg-agent daemon ({holder}) is the legacy `serve` panel, which does not serve the "
            "CLI relay. Run the worker daemon instead (once): `tg-agent restart`."
        )
    endpoint = await worker_handoff.wait_for_daemon_relay(config)
    if endpoint is None:
        raise DaemonRelayUnavailableError(
            f"The running tg-agent daemon ({holder}) does not serve the CLI relay — it predates "
            "this tg-agent version. Restart it once: `tg-agent restart`."
        )
    try:
        return await RelayConnection.open(endpoint)
    except (RelayError, OSError) as exc:
        raise DaemonRelayUnavailableError(
            f"Cannot use the running tg-agent daemon ({holder}): {error_text(exc)}. Restart it: `tg-agent restart`."
        ) from exc


async def init_pool(
    config,
    db: Database,
    *,
    phones: Iterable[str] | None = None,
):
    """Build and initialize this process's ``ClientPool``.

    The pool runs on the connections of whoever owns them: the shared gateway
    (gateway-bound project) or the live daemon, through their relay; otherwise
    it connects the accounts itself.
    """
    if isinstance(config.gateway, dict) and config.gateway:
        relay = await _gateway_relay(config, db)
    else:
        relay = await _daemon_relay(config)
    api_id = config.telegram.api_id
    api_hash = config.telegram.api_hash
    if api_id == 0 or not api_hash:
        stored_id = await db.get_setting("tg_api_id")
        stored_hash = await db.get_setting("tg_api_hash")
        if stored_id and stored_hash:
            api_id = parse_int_setting(
                stored_id,
                setting_name="tg_api_id",
                default=0,
                logger=logging.getLogger(__name__),
            )
            api_hash = stored_hash

    auth = TelegramAuth(api_id, api_hash, proxy=config.telegram_runtime.proxy)
    pool = ClientPool(
        auth,
        db,
        config.scheduler.max_flood_wait_sec,
        runtime_config=config.telegram_runtime,
        relay=relay,
    )
    await pool.initialize(phones=phones)
    if not pool.clients:
        # isinstance: a MagicMock test double auto-creates truthy attributes —
        # only a real pool's dict of refusals may trigger the raise.
        deferrals = getattr(pool, "_connect_deferrals", None)
        if isinstance(deferrals, dict) and deferrals:
            # The pool is empty because the local flood guard refused every
            # connect before anything was sent (#2138): that is a reason with
            # a deadline, not "no accounts". Re-raise the refusal — main()
            # prints the curated `Refused:` line and exits 1, the same
            # contract as every other local-limit refusal.
            raise next(iter(deferrals.values()))
    return auth, pool
