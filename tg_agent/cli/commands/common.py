from __future__ import annotations

import asyncio
import signal
import sys
from collections.abc import Coroutine, Iterator
from contextlib import contextmanager
from enum import Enum
from typing import Any, NoReturn, TypeVar

import typer

from tg_agent.cli.typer_app import apply_startup as _apply_startup
from tg_agent.cli.typer_app import run_async as _run_async
from tg_agent.parsers import bare_channel_id, marked_channel_id
from tg_agent.services.telegram_command_service import TelegramCommandService
from tg_agent.telegram.collector_resolve import _channel_peer
from tg_agent.utils.datetime import parse_date_bound, parse_datetime_bound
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


def apply_startup(ctx: typer.Context) -> None:
    """Run CLI startup through ``typer_commands`` so existing patch paths still work."""
    from tg_agent.cli import typer_commands

    active = getattr(typer_commands, "apply_startup", _apply_startup)
    active(ctx)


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


def positive_id(raw: str) -> int:
    """A message id: digits only."""
    if not raw.isdigit():
        raise ValueError(raw)
    return int(raw)


def requested_ids(values, *, cast, what: str) -> list[int]:
    """The id arguments as ints — or a refusal of the whole list (#1965).

    A token that does not parse refuses the request before any of it runs: a
    destructive command must not execute half of a mistyped list.
    """
    ids: list[int] = []
    for raw in split_ids(values):
        try:
            ids.append(cast(raw))
        except ValueError:
            cli_error(f"Invalid {what}: {raw!r}: nothing was done.")
    if not ids:
        cli_error(f"No valid {what}s provided.")
    return ids


def resolve_date_bounds(
    date_from: str | None, date_to: str | None
) -> tuple[str | None, str | None]:
    """Validate and normalize ``--date-from``/``--date-to`` for date-bounded commands.

    Relaxed ``YYYY-M-D`` canonicalizes to ``YYYY-MM-DD``, full ISO datetimes
    keep exact precision; anything else raises ``typer.BadParameter`` (usage
    error, exit 2) instead of letting the raw string reach a lexicographic SQL
    comparison and silently mis-window the query (#1593).
    """

    def bound(value: str | None) -> str | None:
        if not value:
            return None
        try:
            return parse_date_bound(value).isoformat()
        except ValueError:
            return parse_datetime_bound(value).isoformat()

    try:
        first = bound(date_from)
    except ValueError as exc:
        raise typer.BadParameter(f"--date-from: {error_text(exc)}") from exc
    try:
        second = bound(date_to)
    except ValueError as exc:
        raise typer.BadParameter(f"--date-to: {error_text(exc)}") from exc
    return first, second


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


def stored_channel_peer(channels: list, identifier: str):
    """The MTProto peer of the stored channel row a numeric identifier names — or ``None`` (#2359).

    The rule ``messages read --live`` follows since #2249, for every live read
    that takes a numeric identifier: a number naming a local channel row — by
    ``resolve_channel``'s precedence, the pk first and then the channel id in
    either spelling — is that channel, addressed by the peer of its stored
    type (``_channel_peer``: a legacy basic group is a ``PeerChat``, not a
    ``PeerChannel``). A number naming no row answers ``None`` and the caller
    keeps its dialog-id path; a name is not this helper's — it resolves live.
    A local pk is thereby never sent to Telegram as a bare user id.
    """
    try:
        int(identifier)
    except ValueError:
        return None
    local = resolve_channel(channels, identifier)
    return _channel_peer(local, local.channel_id) if local is not None else None
