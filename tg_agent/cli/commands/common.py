from __future__ import annotations

import asyncio
import signal
import sys
from collections.abc import Coroutine, Iterator
from contextlib import contextmanager
from datetime import date, datetime, timedelta, timezone
from enum import Enum
from typing import Any, NoReturn, TypeVar

import typer

from tg_agent.cli.typer_app import apply_startup as _apply_startup
from tg_agent.cli.typer_app import run_async as _run_async
from tg_agent.database.connection import DatabasePathError, check_database_path
from tg_agent.database.live_accounts import account_row_exists
from tg_agent.parsers import bare_channel_id, marked_channel_id
from tg_agent.services.telegram_command_service import TelegramCommandService
from tg_agent.telegram.collector_resolve import _channel_peer
from tg_agent.telegram.utils import MESSAGE_ID_RANGE_END
from tg_agent.utils.datetime import normalize_utc, parse_date_bound, parse_datetime_bound
from tg_agent.utils.errors import error_text

_T = TypeVar("_T")

#: Context settings for the commands whose first positional can be a *negative*
#: identifier — Telegram channel / chat ids (``-100123…``), ``@username`` /
#: dialog identifiers, search queries, etc. argparse accepted ``search -100500`` /
#: ``dialogs archive -100… --yes`` directly because no option in this CLI is a
#: negative number, so a ``-N`` token was unambiguously a value. Click instead
#: reads ``-100500`` as an unknown option and errors. ``ignore_unknown_options``
#: restores argparse's behaviour: a ``-N`` token falls through to the positional,
#: options and the negative interleave freely (``-100 --yes`` and ``--yes -100``
#: both work), and a genuinely unknown ``--option`` still errors with exit 2 *when
#: every positional slot is already filled*. This replaces the fragile
#: argv-``--``-insertion the #1125 review rejected (string-munging could not
#: reproduce argparse's free interleaving).
#:
#: **Applied narrowly (#1162 review):** only the ~34 commands whose first
#: positional is a Telegram-id / identifier / query (``channel_id`` / ``chat_id`` /
#: ``identifier`` / ``recipient`` / ``from_chat`` / ``query`` / ``message_id`` /
#: ``source`` / ``target``) carry this. Commands keyed on a *positive* DB primary
#: key (``pipeline <id>``, ``agent context <thread_id>``, ``search-query <id>``, …)
#: keep Click's strict option checking, so an ``--typo`` on those still errors.
#:
#: **Accepted trade-off (#1162 review):** on the negative-capable commands above,
#: ``ignore_unknown_options`` cannot distinguish a real negative value from an
#: unknown dash token, so an unknown option (``-x`` *or* ``--xyz``) that lands in
#: front of an *open* string positional is absorbed as that positional instead of
#: erroring — e.g. ``search --typo`` searches for the literal ``--typo`` rather
#: than exiting 2. This is strictly more permissive (no valid invocation breaks)
#: and the operator's negative-id workflow (Telegram ids are negative everywhere)
#: is the priority; the loss of strict ``--typo`` detection on this subset is the
#: accepted cost.
_NEG_ID_POSITIONAL = {"ignore_unknown_options": True}


class SearchMode(str, Enum):
    """``search --mode`` choices — mirrors the argparse ``choices=[…]`` set.

    Subclassing ``str`` keeps the value a plain string for the command bodies
    (which compare against ``"local"`` / ``"telegram"`` / … literals) while
    giving Typer the closed choice set argparse enforced, so an unknown ``--mode``
    is rejected on the Typer path too (not silently treated as ``local``).
    """

    local = "local"
    semantic = "semantic"
    hybrid = "hybrid"
    telegram = "telegram"
    #: Accepted shorthand for ``telegram`` (#1753); ``search_impl`` normalizes
    #: it to ``telegram`` before any mode dispatch, so no consumer sees "tg".
    tg = "tg"
    my_chats = "my_chats"
    channel = "channel"


class OutputFormat(str, Enum):
    """``messages read --format`` choices — mirrors the argparse ``choices=[…]``."""

    text = "text"
    json = "json"
    csv = "csv"


class PhotoMode(str, Enum):
    """``photo-loader … --mode`` choices — mirrors the argparse ``choices=[…]``.

    Subclasses ``str`` so the command body receives a plain ``"album"``/``"separate"``
    and ``.value`` round-trips cleanly into the *_impl bodies.
    """

    album = "album"
    separate = "separate"


class ExportFormat(str, Enum):
    """``export telegram --format`` choices — mirrors the argparse ``choices=[…]``."""

    json = "json"
    html = "html"
    both = "both"


class AnalyticsUseful(str, Enum):
    """``analytics channel-rating --useful`` choices — mirrors the argparse set."""

    useful = "useful"
    useless = "useless"


class AnalyticsGenre(str, Enum):
    """``analytics channel-rating --genre`` choices — mirrors the argparse set."""

    ad = "ad"
    infobiz = "infobiz"
    aggregator = "aggregator"
    copy = "copy"
    original = "original"


class PublishMode(str, Enum):
    """``pipeline add/edit --publish-mode`` choices."""

    auto = "auto"
    moderated = "moderated"


class GenerationBackend(str, Enum):
    """``pipeline add/edit --generation-backend`` choices."""

    chain = "chain"
    agent = "agent"
    deep_agents = "deep_agents"


class SinceUnit(str, Enum):
    """``pipeline add/dry-run-count --since-unit`` choices."""

    m = "m"
    h = "h"
    d = "d"


class TriBool(str, Enum):
    """``pipeline filter set --forwarded/--has-text`` choices (true/false)."""

    true = "true"
    false = "false"


class GenerationRunStatus(str, Enum):
    """``pipeline runs --status`` choices — the lifecycle a run's ``status`` takes.

    A run is created ``pending``, goes ``running`` while it generates and ends
    ``completed`` or ``failed`` (``GenerationRunsRepository``). Declared so a
    typo is a usage error, not «No generation runs found.» (#2347).
    """

    pending = "pending"
    running = "running"
    completed = "completed"
    failed = "failed"


class SentMessageSource(str, Enum):
    """``messages sent`` / ``dialogs sent-list`` ``--source`` choices (#2347).

    The feature that made a send, as the send layer writes it into the
    sent-messages registry — one member per registry writer. A value nothing
    writes answered an empty report with exit 0, which read as "nothing was
    sent through that feature".
    """

    dialogs_send = "dialogs_send"
    dialogs_queue = "dialogs_queue"
    dialogs_forward = "dialogs_forward"
    dialogs_queue_forward = "dialogs_queue_forward"
    dm_draft = "dm_draft"
    seeding = "seeding"
    ping = "ping"
    agent = "agent"
    agent_forward = "agent_forward"
    pipeline_publish = "pipeline_publish"
    pipeline_forward = "pipeline_forward"
    photo_publish = "photo_publish"


class DmDraftStatus(str, Enum):
    """``dm drafts list --status`` choices (#2347) — the reply-draft state machine.

    ``draft`` → ``approved``/``rejected`` → ``sending`` → ``sent``/``unconfirmed``
    (``DmReplyDraftsRepository``).
    """

    draft = "draft"
    approved = "approved"
    rejected = "rejected"
    sending = "sending"
    sent = "sent"
    unconfirmed = "unconfirmed"


def apply_startup(ctx: typer.Context, *, control: bool = False) -> None:
    """Run CLI startup through ``typer_commands`` so existing patch paths still work.

    ``control`` is for ``stop``, ``restart`` and ``daemon status`` alone: they
    skip the strict configuration preflight (#2420) — stopping or inspecting a
    daemon that already runs must not depend on a readable config file.
    """
    from tg_agent.cli import typer_commands

    active = getattr(typer_commands, "apply_startup", _apply_startup)
    active(ctx, control=control)


def caller_path(value: str) -> str:
    """Anchor a user-supplied relative path to the invocation directory (#1959).

    ``apply_startup`` chdirs the process into the project root, so a path
    option that stays relative would silently re-base onto the root — reading
    ``./a.jpg`` or a ``channels.txt`` from the wrong place. Call this on
    the raw option value BEFORE ``apply_startup``: at that point the process
    cwd is still the caller's directory, so ``photo-loader send/schedule-send
    --files`` and ``batch-create --manifest`` (whose relative entries are
    anchored to the manifest directory by ``_anchor_manifest_entries``),
    ``telegraph create --file``, ``channel import SOURCE`` (file mode),
    ``dialogs download-media --output-dir`` / ``export-history --output`` /
    ``edit-message-media FILE``, ``seeding validate/add scenario.json`` /
    ``thread-create --personas``, ``export json/csv/rss/telegram --output``,
    ``pipeline add --json-file`` / ``pipeline export --output`` / ``pipeline
    import FILE``, ``gateway account import --session-file`` and ``global
    migrate --project-db`` keep meaning "next to the caller", exactly as the
    pre-#1959 CLI behaved from its invocation directory.
    """
    from pathlib import Path

    path = Path(value).expanduser()
    if path.is_absolute():
        return str(path)
    return str(path.resolve())


def sync_prompt(text: str) -> str:
    """Read one line from stdin for a [y/N]-style confirmation gate.

    A bare ``input()`` inside an async command body blocks the event-loop thread.
    With ``asyncio.Runner``'s SIGINT handler active (any ``asyncio.run`` on
    Python ≥3.11), the first Ctrl-C only marks the main task for cancellation —
    the loop thread is stuck in the read, the interrupted read retries (PEP 475),
    and the process hangs with its aiosqlite threads open until a second Ctrl-C
    (which may then skip the ``finally: await db.close()`` teardown). Temporarily
    restoring the default handler makes the FIRST Ctrl-C raise
    ``KeyboardInterrupt`` right at the prompt, unwinding through the command's
    normal cleanup (#1590).
    """
    try:
        previous = signal.getsignal(signal.SIGINT)
        signal.signal(signal.SIGINT, signal.default_int_handler)
    except ValueError:
        # Not the main thread — cannot (and need not) touch signal handlers.
        return input(text)
    try:
        return input(text)
    finally:
        signal.signal(signal.SIGINT, previous)


def run_async(coro: Coroutine[Any, Any, _T]) -> _T:
    """Run async command bodies through ``typer_commands`` for patch-path compatibility."""
    from tg_agent.cli import typer_commands

    active = getattr(typer_commands, "run_async", _run_async)
    return active(coro)


_TRUE_SPELLINGS = {"1", "true", "yes", "on"}
_FALSE_SPELLINGS = {"0", "false", "no", "off"}


def parse_bool(value: str) -> bool | None:
    """``True``/``False`` for a recognized boolean spelling, ``None`` for anything else.

    The caller refuses ``None`` instead of reading an unknown value as ``False``:
    ``settings set collection_queue_paused ture`` lifted the pause that way (#2050).
    """
    normalized = value.lower()
    if normalized in _TRUE_SPELLINGS:
        return True
    if normalized in _FALSE_SPELLINGS:
        return False
    return None


def cli_error(message: str, *, code: int = 1) -> NoReturn:
    """Report a failed command: *message* to stderr, non-zero exit (#1486).

    The automation-first contract makes exit codes the primary machine-readable
    outcome: consumers are programs, so a failed command must be distinguishable
    from a successful one. Errors go to stderr, stdout stays for results, and
    the process exits with *code*. Empty-but-valid results ("No messages
    found.") are not failures — they keep printing to stdout with exit 0.

    Usable from sync and ``async`` command bodies alike: ``typer.Exit`` raised
    inside the coroutine propagates through ``run_async``/``asyncio.run`` to
    the Typer runner, and ``main()`` turns it into ``SystemExit(code)``.
    """
    print(message, file=sys.stderr)
    raise typer.Exit(code)


def warn_truncated_page(
    *, limit: int, shown: int, bound: int, cap: int | None = None, what: str = "run"
) -> None:
    """Say on stderr that ``--limit`` cut a result whose stdout cannot say it (#2345).

    A JSON array, a CSV grid and an RSS feed have no envelope for ``has_more``,
    so the text modes' ``Total: N+ messages (showing N)`` is said here instead:
    one stderr line, exit 0, the stdout schema untouched. ``bound`` is the lower
    bound the page established (``page.total`` with ``has_more`` set — the
    ``N+`` of the text modes) and ``shown`` what the output carries. At ``cap``
    there is no ``--limit`` left to raise, and the line does not offer it: it
    names the cap as the most one ``what`` (an export, a read) carries.
    """
    if cap is not None and limit >= cap:
        advice = f"{cap} is the most one {what} carries"
    else:
        advice = "raise --limit for the rest"
    print(
        f"Warning: truncated at --limit {limit}: {shown} of {bound}+ messages included ({advice}).",
        file=sys.stderr,
    )


def refuse_unusable_database_path(db_path: str) -> None:
    """Refuse a ``database.path`` no database can be opened at (#2352).

    The configuration error's one CLI rendering: :func:`check_database_path`'s
    reason through :func:`cli_error`. Called before anything is opened, built
    or stopped for the path — by ``init_db``, and by the daemon entries before
    the PID file is written and before a restart's stop phase.
    """
    try:
        check_database_path(db_path)
    except DatabasePathError as exc:
        cli_error(f"Error: {error_text(exc)}")


async def enqueue_scheduler_reconcile(db, requested_by: str) -> None:
    """Tell the live worker to re-read scheduler state after a CLI mutation.

    The running APScheduler registers jobs from ``content_pipelines`` /
    ``search_queries`` / settings only at start; without this command the live
    scheduler keeps the old state until a worker restart (#2229, parity with
    ``scheduler start/stop/job-toggle/set-interval`` and the web routes).
    """
    await TelegramCommandService(db).enqueue(
        "scheduler.reconcile",
        payload={},
        requested_by=requested_by,
    )


def raise_connect_deferral(pool: object, phone: str | None) -> None:
    """A requested phone whose connect the flood guard deferred is a wait (#2238).

    ``pool._connect_deferrals`` (#2138) names why a phone never connected and
    when it may retry. When the command reaches a "not connected" check with a
    deferral on record for that phone, re-raise the refusal — ``main()``
    renders the curated ``Refused:`` line with the retry deadline and exits 1 —
    instead of ``Account … not connected.``, which reads a throttled
    authorization as a dead session. An empty pool never reaches here with a
    deferral: ``init_pool`` re-raises the deferrals itself.
    """
    if not phone:
        return
    deferrals = getattr(pool, "_connect_deferrals", None)
    if isinstance(deferrals, dict):
        deferral = deferrals.get(phone)
        if deferral is not None:
            raise deferral


async def require_account_phone(config, db, phone: str) -> None:
    """A ``--phone`` option must name an account of this project (#2364).

    The number is stored on a row the worker later sends from (a ping monitor,
    a reply draft, a photo batch or job) or switches a setting to that account,
    and nothing downstream could ever get a client for a number that is no
    account: the row failed at its due tick, with exit 0 where it was given.
    Checked where the reference is given — as ``pipeline add --target`` does —
    before anything is written and before a pool opens. The row is read without
    decrypting its session, so an account with an unusable one is still an account.

    A gateway-bound project refreshes its account mirror first (#2364 review):
    the mirror answers the check, and a grant attached after the last sync made
    a newly attached phone «not an account of this project» while a stale mirror
    let a removed one pass a DB-only write. Best effort — the gateway being down
    leaves the cached copy answering, as before; a project with no gateway
    section has nothing to refresh and no mirror to judge.
    """
    from tg_agent.cli import runtime

    if isinstance(getattr(config, "gateway", None), dict) and bool(config.gateway):
        # launch=False: this check runs before a phone is judged — starting a
        # stopped gateway would connect active accounts for a command that may
        # refuse without touching Telegram at all (#2364 review).
        await runtime.refresh_gateway_catalog(config, db, launch=False)
    if not await account_row_exists(db, phone):
        cli_error(f"Account {phone} is not an account of this project. See `account list`.")


def require_connected_phone(pool, phone: str) -> None:
    """A ``--phone`` option must name an account this process's pool connected (#2364).

    For a command that opens the pool for that account anyway — a lookup, a
    send — "is an account" also means connected (#2237): a row for an account
    with no client here is one the worker would fail with ``no_client``. A
    command that only writes the reference (a setting, a monitor by id) connects
    for no check: ``require_account_phone`` alone. A connect the flood guard
    deferred is the wait, not a dead account (#2238): it leaves as itself for
    main()'s curated ``Refused:`` line before the ``not connected`` line is said.
    """
    clients = getattr(pool, "clients", None)
    if isinstance(clients, dict) and phone in clients:
        return
    raise_connect_deferral(pool, phone)
    cli_error(f"Account {phone} not connected.")


def interrupted_collect_advice(*, full: bool, collected: int) -> str:
    """What to do after a read was stopped before its end (#2015, #2171).

    What the pass read is saved and the cursor sits past it, so a rerun
    continues from there. A ``full`` run that saved something is continued
    without the flag: ``full`` reads from the top. One that saved nothing moved
    no cursor and is rerun as it was.
    """
    if not full:
        return "rerun the command to continue from the saved place"
    if collected:
        return "rerun it without --full to continue from the saved place"
    return "rerun the command (a --full run reads from the top)"


class CollectStoppedError(Exception):
    """SIGTERM/SIGHUP stopped a collect this process runs before its end (#2171).

    ``collected`` is what the pass saved: stored, with the channel's cursor
    past it. The tail was not read.
    """

    def __init__(self, collected: int) -> None:
        super().__init__("stopped by SIGTERM/SIGHUP")
        self.collected = collected


def stopped_collect_error(channel_id: int, *, full: bool, collected: int) -> str:
    """The reason — on stderr and on the task — of a collect a signal stopped (#2171).

    What the pass read is saved and the cursor sits past it, as after a cut
    read (#2015).
    """
    return (
        f"Channel {channel_id} was not read to the end: stopped by SIGTERM/SIGHUP after "
        f"{collected} message(s) were saved; {interrupted_collect_advice(full=full, collected=collected)}"
    )


_TERMINATION_SIGNALS = tuple(
    sig for sig in (signal.SIGTERM, getattr(signal, "SIGHUP", None)) if sig is not None
)


@contextmanager
def stop_on_termination() -> Iterator[asyncio.Event]:
    """SIGTERM and SIGHUP stop a collection this process runs instead of
    killing it (#2171).

    The event is set by the first signal: a pass given it as its
    ``cancel_event`` ends as a stopped one, and what it read is saved. From
    then on a second signal — this one or the other — keeps its default
    effect. Where no handler can be installed — not the main thread, or a
    loop without signal handlers — the event is never set, the signals act as
    before, and nothing is removed that was not installed.
    """
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    previous = {sig: signal.getsignal(sig) for sig in _TERMINATION_SIGNALS}
    installed: list[int] = []

    def _stop() -> None:
        for held in installed:
            signal.signal(held, signal.SIG_DFL)
        stop.set()

    try:
        for sig in _TERMINATION_SIGNALS:
            try:
                loop.add_signal_handler(sig, _stop)
            except (NotImplementedError, RuntimeError, ValueError):
                continue
            installed.append(sig)
        yield stop
    finally:
        # Only what was installed: a loop without signal handlers refuses
        # the removal as it refused the installation.
        for sig in installed:
            if loop.remove_signal_handler(sig):
                signal.signal(sig, previous[sig])


def split_ids(values) -> list[str]:
    """Comma-separated id arguments as bare tokens."""
    return [part.strip() for item in values for part in item.split(",") if part.strip()]


def marked_id_misses_cached_peer(dialog_id: int, channel_type: str | None) -> bool:
    """Whether a negative id's bare-number cache match is another peer (#2336, #2391 review).

    User ids are always positive; a marked id is always a channel/supergroup. A
    cached row that is a DM, a bot, Saved Messages — or a legacy basic group,
    whose small negative id is not a marked one — shares the bare number with a
    different peer: the marked id names a channel the cache does not hold, and
    importing or addressing that row would save another peer under it. A
    negative id that is not marked (a basic group's own ``-<n>``) names its
    group — so a cached CHANNEL row under the same number is the mismatch the
    other way (#2391 review): ``-107`` is a ``PeerChat`` id, never the
    ``PeerChannel(107)`` a channel-shaped cache row would resolve to.
    """
    if dialog_id >= 0:
        return False
    bare = bare_channel_id(dialog_id)
    if channel_type in ("dm", "bot", "saved"):
        return True
    if bare != abs(dialog_id):  # the marked form names a channel
        return channel_type == "group"
    return channel_type != "group"  # an unmarked negative is a basic group's id


def positive_id(raw: str) -> int:
    """A message id: digits only."""
    if not raw.isdigit():
        raise ValueError(raw)
    return int(raw)


def requested_ids(values, *, cast, what: str) -> list[int]:
    """The id arguments as ints — or a refusal of the whole list (#1965).

    A token that does not parse refuses the request before any of it runs: a
    destructive command must not execute half of a mistyped list. An id named
    twice — in one argument or across two — is one id at its first place
    (#2354): the preview, the request and the count describe the one thing that
    was asked, and a repeat never reaches Telegram as a second deletion.
    """
    ids: list[int] = []
    for raw in split_ids(values):
        try:
            value = cast(raw)
        except ValueError:
            cli_error(f"Invalid {what}: {raw!r}: nothing was done.")
        if value not in ids:
            ids.append(value)
    if not ids:
        cli_error(f"No valid {what}s provided.")
    return ids


_Count = TypeVar("_Count", int, None)

#: The largest ``--limit`` a CLI count option accepts (#2451). The bound is
#: what actually breaks (#2417): the value feeds SQL ``LIMIT`` clauses (the
#: search probe asks one row past its page, ``LIMIT limit + 1``) and SQLite
#: keeps an ``INTEGER`` in 64 bits, so anything larger overflows before a row
#: is read — exactly the ceiling ``messages read --limit`` already declares.
MAX_CLI_LIMIT = 2**63 - 2

#: The longest ``--days`` window a CLI option counts back from today (#2351,
#: #2455). ``analytics daily`` walks one row per day back from today and
#: ``analytics authority`` cuts its window out of the dates, and a ``datetime``
#: has no day before 0001-01-01: a longer window overflowed the arithmetic in a
#: traceback. Every other ``--days`` (and the unit-bearing ``pipeline
#: --since-value``) whose window feeds the same ``timedelta``/``datetime``
#: arithmetic rides this constant — it sits below the ``timedelta`` day
#: magnitude (999999999) as well, so the subtraction always stays in range.
#: The reach grows by a day each day; it is read once, as the commands are declared.
MAX_ANALYTICS_DAYS = (datetime.now(timezone.utc) - datetime(1, 1, 1, tzinfo=timezone.utc)).days

#: The longest ``--interval`` (minutes) a CLI option accepts (#2455, round-1
#: review): the consumers build ``now + timedelta(minutes=N)`` — the scheduler's
#: ``IntervalTrigger`` for pipeline and search-query jobs
#: (``tg_agent/scheduler/service.py``) and ``PhotoAutoUploadService._is_due`` —
#: so a longer interval overflows the consumer past year 9999, not the store
#: binding. The bound is what actually breaks (#2417); it is read once, as the
#: options are declared, like ``MAX_ANALYTICS_DAYS``. Two days of headroom: the
#: trigger adds the interval to ``datetime.now`` in the process's local zone
#: (round-2 review — at UTC+05 the bare UTC ceiling already refused to
#: construct), so the constant must clear the farthest zone offset (UTC+14)
#: with room to spare.
MAX_INTERVAL_MINUTES = int(
    (
        datetime(9999, 12, 31, 23, 59, 59, tzinfo=timezone.utc)
        - datetime.now(timezone.utc)
        - timedelta(days=2)
    ).total_seconds()
    // 60
)


def positive_count(value: _Count, option: str) -> _Count:
    """A count below 1 is a usage error on every entry point (#2369): exit 2, as ``min=1`` on the option.

    ``typer.Option(default, ..., min=1)`` refuses the value while the command
    line is parsed — before anything is opened. The ``*_impl`` bodies are also
    reached through the argparse ``run(args)`` adapters and by direct callers,
    so they ask the same question here, first thing — before the store or a
    pool is opened — and the bodies that used to raise a 0 to 1 (``max(1, …)``)
    refuse it instead. ``None`` — an option not given — passes.
    """
    if value is not None and value < 1:
        raise typer.BadParameter("Input should be greater than or equal to 1", param_hint=option)
    return value


def checked_message_id(value: int | None, option: str) -> int | None:
    """A message id outside ``1…MESSAGE_ID_RANGE_END`` is a usage error on every entry point (#2496): exit 2.

    Telegram carries a message id as a 32-bit signed integer and Telethon packs it
    unchecked, so an id above the range failed in the serializer — ``'i' format
    requires …`` — after the account's client was leased, and ``pin-message <chat> 0``
    unpinned every message of the chat (Telethon reads a non-positive id there as
    "unpin all"). ``positive_count``'s contract for an id, asked first thing — before
    the store or a pool is opened; ``None`` — an option not given — passes. The top is
    the #2319 constant itself: an id that names a message goes out as it is, and only a
    forward cursor, which Telethon sends as ``min_id + 1``, stops one below it.
    """
    if value is not None and (type(value) is not int or not 1 <= value <= MESSAGE_ID_RANGE_END):
        raise typer.BadParameter(
            f"must be a message id in 1…{MESSAGE_ID_RANGE_END}, not {value!r}", param_hint=option
        )
    return value


def resolve_date_bounds(
    date_from: str | None, date_to: str | None
) -> tuple[str | None, str | None]:
    """Validate and normalize ``--date-from``/``--date-to`` for date-bounded commands.

    Relaxed ``YYYY-M-D`` canonicalizes to ``YYYY-MM-DD``, full ISO datetimes
    keep exact precision; anything else raises ``typer.BadParameter`` (usage
    error, exit 2) instead of letting the raw string reach a lexicographic SQL
    comparison and silently mis-window the query (#1593).

    The two bounds are then compared (#2321): a window that ends before it
    starts is an invalid request, not an empty project, and is refused the same
    way — it used to reach every consumer as two contradictory SQL bounds and
    come back "nothing found" with exit 0.
    """

    def bound(value: str | None) -> tuple[str | None, date | datetime | None]:
        if not value:
            return None, None
        try:
            parsed = parse_date_bound(value)
        except ValueError:
            parsed = parse_datetime_bound(value)
        return parsed.isoformat(), parsed

    try:
        first, lower = bound(date_from)
    except ValueError as exc:
        raise typer.BadParameter(f"--date-from: {error_text(exc)}") from exc
    try:
        second, upper = bound(date_to)
    except ValueError as exc:
        raise typer.BadParameter(f"--date-to: {error_text(exc)}") from exc
    if lower is not None and upper is not None and _window_is_empty(lower, upper):
        raise typer.BadParameter(
            f"--date-from {first} is after --date-to {second}: the window ends before it starts."
        )
    return first, second


def _window_is_empty(lower: date | datetime, upper: date | datetime) -> bool:
    """Whether the two parsed bounds leave no message date between them.

    Both are read on the timescale every consumer gives them: a date-only bound
    is the start of its day, a date-only upper bound covers its whole day — each
    store turns it into an exclusive next-day bound — and a datetime is that
    exact instant, inclusive on the upper side. So the comparison is the one the
    SQL would make: nothing lies in ``>= lower AND < next day`` once lower
    reaches that next day, and nothing lies in ``>= lower AND <= upper`` once
    lower is past the instant.
    """

    def instant(value: date | datetime) -> datetime:
        if isinstance(value, datetime):
            return normalize_utc(value)
        return datetime(value.year, value.month, value.day, tzinfo=timezone.utc)

    if isinstance(upper, date) and not isinstance(upper, datetime):
        return instant(lower) >= instant(upper) + timedelta(days=1)
    return instant(lower) > instant(upper)


def same_channel_id(left: int, right: int) -> bool:
    """``True`` when two channel ids name one channel (#2358).

    The store keeps the bare id, a caller may hand in Telegram's marked
    ``-100<bare>`` form, and an older row may sit under a small negative id.
    Both numbers go through ``bare_channel_id`` — never a prefix stripped by
    string — so every spelling finds its row and a negative id is still found
    the way it was: ``-850`` and ``-850`` match, ``-1001001900183`` and
    ``1001900183`` match, ``-850`` and ``850`` match.
    """
    return bare_channel_id(left) == bare_channel_id(right)


def channel_id_keys(channel_id: int) -> list[int]:
    """Every id a channel row may be stored under for *channel_id* (#2358).

    The spellings ``same_channel_id`` equates with the given id, the given one
    first so an exact match wins — the list a store lookup goes through when it
    cannot compare in memory.
    """
    bare = bare_channel_id(channel_id)
    keys = [channel_id]
    for key in (bare, -bare, marked_channel_id(bare)):
        if key not in keys and bare_channel_id(key) == bare:
            keys.append(key)
    return keys


async def stored_channel_id(db, channel_id: int) -> int | None:
    """The id the store keeps a channel row under, for a channel id in either
    spelling (#2358); ``None`` when no row answers to any of them.

    Reads by id through ``get_channel_by_channel_id`` — a row awaiting approval
    is reached too (#1313). The caller goes on with the returned id, so the SQL
    behind the lookup (``m.channel_id = ?``) sees the row's own spelling.
    """
    for key in channel_id_keys(channel_id):
        if await db.get_channel_by_channel_id(key) is not None:
            return key
    return None


def resolve_channel(channels: list, identifier: str):
    """The stored channel row an identifier names: pk, then channel id, then username.

    A numeric identifier is a pk (``channels.id``, compared as written — a pk is
    never marked) or a Telegram channel id in either spelling, compared through
    :func:`same_channel_id` (#2358).
    """
    try:
        num = int(identifier)
        ch = next((c for c in channels if c.id == num), None)
        if ch:
            return ch
        return next((c for c in channels if same_channel_id(c.channel_id, num)), None)
    except ValueError:
        pass

    uname = identifier.lstrip("@").lower()
    return next((c for c in channels if (c.username or "").lower() == uname), None)


def stored_channel_row(channels: list, identifier: str):
    """The stored channel row a numeric identifier names — or ``None`` (#2359).

    The rule ``messages read --live`` follows since #2249, for every live read
    that takes a numeric identifier: a number naming a local channel row — by
    ``resolve_channel``'s precedence, the pk first and then the channel id in
    either spelling — is that channel. A number naming no row and a name answer
    ``None``: the caller keeps its own path, and a name resolves live.
    """
    try:
        int(identifier)
    except ValueError:
        return None
    return resolve_channel(channels, identifier)


def stored_channel_peer(channels: list, identifier: str):
    """The MTProto peer of the stored channel row a numeric identifier names — or ``None`` (#2359).

    The row :func:`stored_channel_row` names, addressed by the peer of its
    stored type (``_channel_peer``: a legacy basic group is a ``PeerChat``,
    not a ``PeerChannel``). A local pk is thereby never sent to Telegram as a
    bare user id.
    """
    local = stored_channel_row(channels, identifier)
    return _channel_peer(local, local.channel_id) if local is not None else None
