from __future__ import annotations

import argparse
import asyncio
import csv
import io
import json
import sys
import time
from collections.abc import Awaitable, Callable, Sequence
from datetime import datetime
from enum import Enum

import typer
from telethon_floodgate import HandledFloodWaitError, TelegramRateLimitedError, is_blocking_flood_wait_until

from tg_agent.cli import runtime
from tg_agent.cli.commands.common import (
    _NEG_ID_POSITIONAL,
    MAX_CLI_LIMIT,
    OutputFormat,
    SentMessageSource,
    apply_startup,
    caller_path,
    checked_message_id,
    cli_error,
    marked_id_misses_cached_peer,
    parse_bool,
    positive_count,
    positive_id,
    raise_connect_deferral,
    requested_ids,
    resolve_date_bounds,
    run_async,
    stored_channel_row,
    sync_prompt,
)
from tg_agent.models import MessagesResult, TelegramCommandStatus
from tg_agent.parsers import bare_channel_id, marked_channel_id, parse_identifiers
from tg_agent.services.account_service import resolve_default_phone
from tg_agent.services.channel_service import ChannelService
from tg_agent.services.chat_history_export import export_chat_history
from tg_agent.services.join_watch import DEFAULT_WATCH_SEC, refresh_join_status
from tg_agent.services.telegram_actions import (
    BROADCAST_STAT_FIELDS,
    AdminRightsError,
    InviteLimitError,
    JoinLimitExceededError,
    TelegramActionClientUnavailableError,
    TelegramActionMessageNotFoundError,
    TelegramActionNoMediaError,
    TelegramActionService,
    checked_invite_limits,
    enabled_admin_rights,
    press_journal_note,
)
from tg_agent.services.telegram_command_service import TelegramCommandService
from tg_agent.telegram.backends import CHANNEL_ADMIN_RIGHTS, UnsupportedBackendOperationError
from tg_agent.telegram.dialog_removal import outcomes_of
from tg_agent.telegram.dm_archive import NotPersonalDialogError, backfill_account
from tg_agent.telegram.pool_dialogs import ForumTopicsError
from tg_agent.telegram.reactions import (
    SUPPORTED_REACTION_EMOJIS_DISPLAY,
    TelegramReactionInvalidError,
    normalize_outgoing_reaction_emoji,
)
from tg_agent.telegram.rpc_guard import describe_rpc_failure
from tg_agent.telegram.transcription import default_engine
from tg_agent.utils.datetime import parse_required_datetime
from tg_agent.utils.errors import error_text
from tg_agent.utils.text_safety import csv_safe_cell


async def _resolve_phone(db, pool, args) -> str | None:
    """Pick the account phone for a dialogs action, or fail loudly (#1486).

    An explicit ``--phone`` wins (must be connected). Otherwise the DB primary
    account is used when connected, falling back to the first connected phone
    when the primary is not (#1480).

    Returns the resolved phone; exits non-zero (stderr + ``typer.Exit``) when
    there are no connected accounts or the requested account is not connected —
    a dialogs action that cannot run is a failure, not a silent no-op.
    """
    explicit = getattr(args, "phone", None)
    if not pool.clients:
        # Under the #2237 phone filter an empty pool means THIS account did not
        # connect — name it, not the project.
        cli_error(f"Account {explicit} not connected." if explicit else "No connected accounts.")
    if explicit:
        if explicit not in pool.clients:
            raise_connect_deferral(pool, explicit)
            cli_error(f"Account {explicit} not connected.")
        return explicit
    # pool.clients is non-empty here, and a non-empty `connected` set always
    # yields a phone from resolve_default_phone — no None case to handle.
    return await resolve_default_phone(db, connected=set(pool.clients))


def _parse_message_ids(args) -> list[int]:
    """Parse comma-separated ``args.message_ids`` into ints; a refusal exits 1.

    ``_dispatch`` has parsed and range-checked the list already (#2496); this is the
    handlers' own read of it, and what a direct caller's refusal comes from."""
    return requested_ids(args.message_ids, cast=positive_id, what="message ID")


def _dialog_outcomes(result) -> dict:
    """Each dialog's typed outcome of a leave/delete result (#2337).

    The service's result carries them; a result without them (an older caller,
    a double) is read off its booleans — ``True`` went out, ``False`` failed.
    """
    outcomes = getattr(result, "outcomes", None)
    return outcomes if isinstance(outcomes, dict) else outcomes_of(result.results)


def _print_dialog_results(result, *, verb: str) -> None:
    """The per-dialog table on stdout; the dialogs the command did not finish fail it.

    A dialog that was left / deleted is the verb alone. Every other outcome is
    its own word with its reason — a deferral by the local gate names its
    deadline, a chat the account is not in is a miss (#2337) — never the bare
    ``failed`` of an answer that says more. The summary counts the failures
    alone; the command exits 1 whenever a dialog is still there to do something
    about (a deferral, an own channel, a refusal, a failure) and 0 for the two
    misses: the account is not in the chat, which is the goal.
    """
    outcomes = _dialog_outcomes(result)
    for channel_id in result.results:
        print(f"  {channel_id}: {outcomes[channel_id].line(verb)}")
    print(f"\nDone: {result.success_count} {verb}, {result.failed_count} failed.")
    undone = [(channel_id, removal) for channel_id, removal in outcomes.items() if removal.unfinished]
    if undone:
        # The rule pipeline bulk-approve follows (#1953): the table stays on
        # stdout, the undone ids and their reasons go to stderr, the command
        # exits 1 (#1965).
        cli_error(
            f"{len(undone)} of {len(outcomes)} dialog(s) not {verb}: "
            + ", ".join(f"{channel_id} ({removal.line(verb)})" for channel_id, removal in undone)
        )


def _refuse_own_dialogs(dialog_ids: list[int], dialogs_info: list[dict]) -> None:
    """Refuse a leave list holding a channel this account created (#2341).

    The dialog cache records ``is_own`` from ``entity.creator`` at the sweep —
    for a legacy basic ``group`` too, whose creator the pool still addresses as
    a ``PeerChat`` and who can simply leave; the preflight is for the marked
    peers the advice fits and leaves a basic group to the live path. One own
    channel refuses the whole request — a destructive dialog command never
    runs half of a list (#1965) — before the prompt and before any request. The
    cache is not the last word (a leave clears it, a newer channel is not in it
    yet): the pool's ``leave_channels`` refuses by the live entity as well.

    The preflight matches the pool's refusal set: a legacy ``group`` is a
    ``PeerChat`` — its creator may leave, so an ``is_own`` row of that type
    blocks nothing — and user-like rows carry no ``creator`` at all. Only a
    channel-like cache match stops the list; an owned channel the cache misses
    is refused by the pool alone, item by item, after the confirmation.
    """
    own = {
        bare_channel_id(dialog["channel_id"]): str(dialog.get("title") or dialog["channel_id"])
        for dialog in dialogs_info
        if dialog.get("is_own")
        and dialog.get("channel_type") not in ("group", "dm", "bot", "saved")
    }
    named = [
        f"{channel_id} {own[bare]}"
        for channel_id, bare in ((channel_id, bare_channel_id(channel_id)) for channel_id in dialog_ids)
        # An unmarked negative id is a basic group's own id: bare_channel_id
        # strips its sign, so without this guard `-107` would hit an own
        # CHANNEL cached at 107 and refuse a PeerChat leave (#2382 review).
        if bare in own and not (channel_id < 0 and bare == abs(channel_id))
    ]
    if not named:
        return
    it_them = "it" if len(named) == 1 else "them"
    cli_error(
        f"{', '.join(named)}: this account created {it_them} — the creator does not leave. "
        f"Transfer ownership first, or delete {it_them} with `dialogs delete`. Nothing was done."
    )


def _confirm_or_abort(args, *lines: str) -> bool:
    """Show a confirmation preview and read a [y/N] answer unless ``--yes``.

    Returns True to proceed, False (after printing "Aborted.") to stop.
    """
    if args.yes:
        return True
    for line in lines:
        print(line)
    answer = sync_prompt("Continue? [y/N] ").strip().lower()
    if answer != "y":
        print("Aborted.")
        return False
    return True


async def _dialogs_refresh(args, db, pool, *, channel_service_cls) -> None:
    phone = await _resolve_phone(db, pool, args)
    if phone is None:
        return
    svc = channel_service_cls(db, pool, None)  # type: ignore[arg-type]
    dialogs = await svc.get_my_dialogs(phone, refresh=True)
    if getattr(dialogs, "partial", False):
        # The line says the refresh has to be run again; the exit code agrees (#1974).
        cli_error(
            f"Обход диалогов завершился частично: сохранено "
            f"{getattr(dialogs, 'saved', 0)}, устаревшие записи не удалялись. "
            "Запустите обновление ещё раз, чтобы продолжить."
        )
    print(f"Dialogs refreshed: {len(dialogs)} total.")


async def _dialogs_list(args, db, pool, *, channel_service_cls) -> None:
    phone = await _resolve_phone(db, pool, args)
    if phone is None:
        return
    svc = channel_service_cls(db, pool, None)  # type: ignore[arg-type]
    dialogs = await svc.get_my_dialogs(phone)
    if not dialogs:
        # The list is the dialog cache, not a live read (#1923): empty means the
        # cache was never built for this account, not that it has no dialogs.
        cli_error(
            f"No cached dialogs for {phone}: the dialog cache was never built for this account. "
            f"Build it with `dialogs refresh --phone {phone}`."
        )
        return
    # The rows are a snapshot; say how old, the same date `dialogs cache-status` shows.
    cached_at = await db.repos.dialog_cache.get_cached_at(phone)
    snapshot = f", snapshot of {cached_at:%Y-%m-%d %H:%M} UTC" if cached_at else ""
    print(f"Cached dialogs for {phone}: {len(dialogs)}{snapshot}\n")
    fmt = "{:<12} {:<40} {:<20} {:<8}"
    print(fmt.format("Type", "Title", "Username", "In DB"))
    print("-" * 84)
    for dialog in dialogs:
        print(
            fmt.format(
                dialog["channel_type"],
                dialog["title"][:40],
                ("@" + dialog["username"]) if dialog.get("username") else "",
                "Yes" if dialog.get("already_added") else "-",
            )
        )


async def _dialogs_resolve(args, db, pool) -> None:
    phone = await _resolve_phone(db, pool, args)
    if phone is None:
        return
    try:
        entity = await pool.resolve_any_entity(args.identifier, phone=phone)
    except (HandledFloodWaitError, TelegramRateLimitedError) as exc:
        # A lookup a guard refused is not a miss (#2150): the curated line
        # `dialogs send` prints, led by the paused family — the line itself
        # carries none. Both refusals are RuntimeErrors too, so this arm is first.
        family = exc.category if isinstance(exc, TelegramRateLimitedError) else None
        lead = f"Resolve refused (family {family}):" if family else "Resolve refused:"
        cli_error(f"{lead} {describe_rpc_failure(exc)}")
    except RuntimeError as exc:
        if "no_client" in str(exc):
            cli_error("No connected accounts.")
        cli_error(f"Error resolving entity: {error_text(exc)}")
    except Exception as exc:
        cli_error(f"Error resolving entity: {error_text(exc)}")
    if not entity:
        cli_error(f"Entity '{args.identifier}' not found.")
    print(f"Title: {entity['title']}")
    print(f"Type: {entity['channel_type']}")
    print(f"ID: {entity['channel_id']}")
    if entity.get("username"):
        print(f"Username: @{entity['username']}")


def _resolve_dialog_targets(
    dialog_ids: list[int], dialogs_info: list[dict]
) -> tuple[list[tuple[int, str]], dict[int, str]]:
    """Pair each requested dialog id with its cached type and title (#2336).

    ``dialog_cache`` stores bare-positive ids while callers may pass Telegram's
    marked ``-100…`` form. Lookups normalise via ``bare_channel_id``, keeping
    the id as typed for the preview and per-dialog outcomes. Unknown ids fall
    back to ``"channel"`` → ``PeerChannel``, never a guessed ``"dm"``.

    An unmarked ``-<n>`` is a basic group's id. A channel/supergroup the cache
    keeps under the same bare number is another peer, and that fallback would
    hand the pool this very channel — such a list is refused whole, before the
    prompt and before any request (2382 review).
    """
    by_bare = {bare_channel_id(dialog["channel_id"]): dialog for dialog in dialogs_info}
    dialogs: list[tuple[int, str]] = []
    titles: dict[int, str] = {}
    conflicts: list[str] = []
    for channel_id in dialog_ids:
        bare = bare_channel_id(channel_id)
        cached = by_bare.get(bare)
        ctype = cached["channel_type"] if cached else None
        over_a_channel = (
            cached is not None
            and channel_id < 0
            and bare == abs(channel_id)
            and ctype not in ("dm", "bot", "saved", "group")
            and cached["channel_id"] != channel_id
        )
        if over_a_channel:
            # An unmarked ``-<n>`` over a channel-like row the bare key alone
            # reached — a row kept under the very id typed is the peer the
            # caller names: the fallback below would address that channel.
            conflicts.append(f"{channel_id} (bare {bare}, marked {marked_channel_id(bare)})")
        # A negative id whose bare number carries a different peer family is a
        # miss (#2336, #2391 review): the marked ``-100…`` form is a channel —
        # never a cached DM/bot/Saved Messages or a legacy group under the same
        # number; an unmarked ``-<n>`` is a basic group's id — never a cached
        # channel under it.
        if cached is not None and marked_id_misses_cached_peer(channel_id, ctype):
            cached, ctype = None, None
        if ctype is None:
            # The #2336 fallback stands: an id the cache does not hold resolves
            # a channel → PeerChannel, never a guessed ``"dm"``. (Whether an
            # unmarked negative id may resolve a channel at all is the owner's
            # #2382-review call — the matched-row exclusion above is what the
            # campaign pinned.)
            ctype = "channel"
        dialogs.append((channel_id, ctype))
        if cached is not None:
            titles[channel_id] = cached["title"]
    if conflicts:
        cli_error(
            f"{', '.join(conflicts)}: a basic group's id that shares its number with a "
            "channel/supergroup of this account — ambiguous, nothing was done. "
            "Name the channel by its bare id or the marked form."
        )
    return dialogs, titles


async def _dialogs_leave(args, db, pool, *, channel_service_cls) -> None:
    phone = await _resolve_phone(db, pool, args)
    if phone is None:
        return

    dialog_ids = requested_ids(args.dialog_ids, cast=int, what="dialog ID")

    svc = channel_service_cls(db, pool, None)  # type: ignore[arg-type]
    dialogs_info = await svc.get_my_dialogs(phone)
    # The creator of a channel does not leave it (#2341): refused whole, before
    # the prompt and before any request.
    _refuse_own_dialogs(dialog_ids, dialogs_info)

    dialogs, title_map = _resolve_dialog_targets(dialog_ids, dialogs_info)

    if not args.yes:
        print(f"About to leave {len(dialogs)} dialog(s):")
        for channel_id, channel_type in dialogs:
            title = title_map.get(channel_id, str(channel_id))
            print(f"  {channel_id}  {title}  ({channel_type})")
        answer = sync_prompt("Continue? [y/N] ").strip().lower()
        if answer != "y":
            print("Aborted.")
            return

    _print_dialog_results(
        await TelegramActionService(pool).leave_dialogs(phone=phone, dialogs=dialogs), verb="left"
    )


async def _dialogs_delete(args, db, pool, *, channel_service_cls) -> None:
    phone = await _resolve_phone(db, pool, args)
    if phone is None:
        return

    dialog_ids = requested_ids(args.dialog_ids, cast=int, what="dialog ID")

    svc = channel_service_cls(db, pool, None)  # type: ignore[arg-type]
    dialogs_info = await svc.get_my_dialogs(phone)
    dialogs, title_map = _resolve_dialog_targets(dialog_ids, dialogs_info)

    if not args.yes:
        print(f"About to PERMANENTLY DELETE {len(dialogs)} dialog(s):")
        for channel_id, channel_type in dialogs:
            title = title_map.get(channel_id, str(channel_id))
            print(f"  {channel_id}  {title}  ({channel_type})")
        answer = sync_prompt("This is irreversible. Continue? [y/N] ").strip().lower()
        if answer != "y":
            print("Aborted.")
            return

    _print_dialog_results(
        await TelegramActionService(pool).delete_dialogs(phone=phone, dialogs=dialogs), verb="deleted"
    )


async def _dialogs_join(args, db, pool) -> None:
    phone = await _resolve_phone(db, pool, args)
    if phone is None:
        return

    if not _confirm_or_abort(args, f"Join/subscribe account {phone} to {args.target}"):
        return

    try:
        # One join funnel for every surface: the limit, the journal and the watch live in
        # it (#2154, #2187) — the window subscribes before the request leaves (#2188).
        result = await TelegramActionService(pool, db=db).join_dialog(
            phone=phone,
            target=args.target,
            force=getattr(args, "force", False),
            watch_sec=getattr(args, "watch", DEFAULT_WATCH_SEC),
            auto_press=getattr(args, "auto_press", True),
        )
    except JoinLimitExceededError as exc:
        cli_error(f"{error_text(exc)}\nNothing was sent to Telegram. Pass --force to join anyway.")
    except TelegramActionClientUnavailableError:
        cli_error(f"Client for {phone} unavailable (flood-wait or not connected).")
    except Exception as exc:
        cli_error(f"Error joining channel/group: {error_text(exc)}")

    mode = "invite" if result.via_invite else "public"
    # The line below is true to Telegram whatever its record came to. What could not
    # be kept goes to stderr and fails the command (#2173): exit 0 and the bare line
    # read as a clean join while `join-status` stayed empty. A join that is not on
    # record has nothing that follows it. One that is carries the watch's verdict —
    # the command's last line — and the notes follow it on stderr.
    notes = list(result.notes())
    if result.status == "requested":
        print(
            f"Join request sent to {result.target} as {result.phone} ({mode}) — it waits for an admin's "
            "approval; the collection daemon follows the request."
        )
        if notes:
            cli_error("\n".join(notes))
        return
    print(f"Joined/subscribed to {result.target} as {result.phone} ({mode}).")
    if result.watch is not None:
        # The verdict stays the command's last stdout line: what the press did is
        # said before it.
        if result.pressed_text is not None:
            print(f"Auto-pressed {result.pressed_text!r} on the challenge's button.")
        print(result.watch.line)
        notes.extend(f"Join check: {problem}" for problem in result.watch.problems)
    elif result.watch_error is not None:
        # A daemon too old for the op answers this; it serves after one restart.
        hint = " Restart it once: `tg-agent restart`." if "unknown relay operation" in result.watch_error else ""
        notes.append(f"Joined, but the watch window failed: {result.watch_error}.{hint}")
    elif getattr(args, "watch", DEFAULT_WATCH_SEC) > 0 and result.chat_id is None:
        print("Watch skipped: the join's answer named no chat.")
    if notes:
        cli_error("\n".join(notes))


async def _dialogs_topics(args, db, pool) -> None:
    channel_id = args.channel_id
    # A failed live read must say so (#1927): reason on stderr + non-zero exit,
    # while stored rows still print, labeled "(stored)". Empty-but-valid keeps
    # today's exit-0 output.
    live_error: str | None = None
    try:
        topics = await pool.get_forum_topics(channel_id, prefer=getattr(args, "phone", None) or None)
        from_store = False
    except ForumTopicsError as exc:
        live_error = error_text(exc)
        topics = await db.get_forum_topics(channel_id)
        from_store = True
    if not topics and live_error is None:
        topics = await db.get_forum_topics(channel_id)
        from_store = True

    if not topics:
        if live_error is not None:
            # Every ForumTopicsError text already names the failure; a prefix here
            # said "…read failed for channel N" twice (review of #1996).
            cli_error(live_error)
        print(
            f"No forum topics found for channel {channel_id}."
            " The channel may not be a forum or is not accessible."
        )
        return

    if live_error is not None:
        source = "stored — live read failed"
    else:
        source = "stored" if from_store else "live"
    print(f"Forum topics for channel {channel_id} ({source}):")
    fmt = "{:<8} {:<40} {:<20} {:<26}"
    print(fmt.format("ID", "Title", "Icon", "Date"))
    print("-" * 98)
    for topic in topics:
        print(
            fmt.format(
                str(topic["id"]),
                topic["title"][:40],
                str(topic.get("icon_emoji_id") or "-")[:20],
                str(topic.get("date") or "-")[:26],
            )
        )
    if live_error is not None:
        cli_error(live_error)


async def _dialogs_send(args, db, pool) -> None:
    phone = await _resolve_phone(db, pool, args)
    if phone is None:
        return
    recipient = args.recipient
    text = args.text
    comment_to = getattr(args, "comment_to", None)
    reply_to = getattr(args, "reply_to", None)
    # comment_to routes the text into the linked discussion group, whose reply
    # target Telethon picks itself; an explicit in-chat reply_to would fight it.
    if comment_to is not None and reply_to is not None:
        cli_error("--comment-to and --reply-to are mutually exclusive: a comment's reply target is picked by Telegram.")
        return

    headline = (
        f"Comment on post #{comment_to} in {recipient} from {phone}:"
        if comment_to is not None
        else f"Send message from {phone} to {recipient}:"
    )
    if reply_to is not None:
        headline += f" (reply to #{reply_to})"
    if not _confirm_or_abort(
        args,
        headline,
        f"  {text[:200]}{'...' if len(text) > 200 else ''}",
    ):
        return

    try:
        result = await TelegramActionService(pool, db=db).send_message(
            phone=phone,
            recipient=recipient,
            text=text,
            silent=bool(getattr(args, "silent", False)),
            comment_to=comment_to,
            reply_to=reply_to,
            parse_mode=getattr(args, "parse_mode", None),
            verify_reply_to=True,
            source="dialogs_send",
        )
    except TelegramActionClientUnavailableError:
        cli_error(f"Client for {phone} unavailable (flood-wait or not connected).")
    except (HandledFloodWaitError, TelegramRateLimitedError) as exc:
        # Curated attribution (#1828): refusing RPC + delivery verdict + retry
        # deadline, so a resolve-side flood never reads as a send failure.
        cli_error(f"Send refused: {describe_rpc_failure(exc)}")
    except TelegramActionMessageNotFoundError as exc:
        # The reply target is not in the chat: nothing was sent (#1940).
        cli_error(error_text(exc))
    except Exception as exc:
        cli_error(f"Error sending message: {error_text(exc)}")
    # Judged outside the handlers above: a refusal raised inside would be
    # caught by `except Exception` and reported a second time.
    if result.message_id is None:
        # No id in Telegram's answer: the registry has no row for this send,
        # so `messages sent` / `messages wait` cannot know it (#1974). Whether
        # the message is in the chat is for the reader to check.
        cli_error(
            f"Delivery unconfirmed: Telegram answered without a message id for "
            f"{recipient} via {result.phone}. Check the chat before retrying."
        )
    message_id = f" message_id={result.message_id}"
    if result.chat_id is not None:
        # A comment lives in the channel's discussion group, not in the
        # channel: the echo names the chat the message id belongs to (#1946).
        print(
            f"Message sent to chat {result.chat_id} "
            f"(comment on post #{comment_to} in {recipient}).{message_id} via {result.phone}"
        )
    else:
        print(f"Message sent to {recipient}.{message_id} via {result.phone}")


async def _dialogs_forward(args, db, pool) -> None:
    phone = await _resolve_phone(db, pool, args)
    if phone is None:
        return
    ids = _parse_message_ids(args)
    if not _confirm_or_abort(
        args,
        f"Forward {len(ids)} message(s) from {args.from_chat} to {args.to_chat}: {ids}",
    ):
        return
    try:
        fwd_result = await TelegramActionService(pool, db=db).forward_messages(
            phone=phone,
            from_chat=args.from_chat,
            to_chat=args.to_chat,
            message_ids=ids,
            source="dialogs_forward",
        )
    except TelegramActionClientUnavailableError:
        cli_error(f"Client for {phone} unavailable (flood-wait or not connected).")
    except (HandledFloodWaitError, TelegramRateLimitedError) as exc:
        cli_error(f"Forward refused: {describe_rpc_failure(exc)}")
    except Exception as exc:
        cli_error(f"Error forwarding messages: {error_text(exc)}")
    # Judged outside the handlers above: a refusal raised inside would be
    # caught by `except Exception` and reported a second time.
    id_suffix = ""
    if fwd_result.message_ids:
        id_suffix = " forwarded_ids=" + ",".join(str(i) for i in fwd_result.message_ids)
    if fwd_result.count < len(ids):
        # Telegram's answer confirmed fewer messages than were asked for; the
        # registry has rows for the confirmed ids only (#1974).
        cli_error(
            f"Forwarded {fwd_result.count} of {len(ids)} message(s) from "
            f"{args.from_chat} to {args.to_chat}: the rest were not confirmed — "
            f"check the chat before retrying them.{id_suffix}"
        )
    print(f"Forwarded {fwd_result.count} message(s) from {args.from_chat} to {args.to_chat}.{id_suffix}")


async def _dialogs_edit_message(args, db, pool) -> None:
    phone = await _resolve_phone(db, pool, args)
    if phone is None:
        return
    preview = args.text[:200] + ("..." if len(args.text) > 200 else "")
    if not _confirm_or_abort(
        args,
        f"Edit message #{args.message_id} in {args.chat_id}:",
        f"  {preview}",
    ):
        return
    try:
        result = await TelegramActionService(pool).edit_message(
            phone=phone,
            chat_id=args.chat_id,
            message_id=args.message_id,
            text=args.text,
        )
        # #2116: the message already carried the text — the same answer the queue gives.
        if result.note:
            print(f"Message #{args.message_id} {result.note}.")
        else:
            print(f"Message #{args.message_id} edited.")
    except TelegramActionClientUnavailableError:
        cli_error(f"Client for {phone} unavailable (flood-wait or not connected).")
    except (HandledFloodWaitError, TelegramRateLimitedError) as exc:
        cli_error(f"Edit refused: {describe_rpc_failure(exc)}")
    except Exception as exc:
        cli_error(f"Error editing message: {error_text(exc)}")


async def _dialogs_edit_message_media(args, db, pool) -> None:
    phone = await _resolve_phone(db, pool, args)
    if phone is None:
        return
    if args.text is None:
        target = "(current caption preserved)"
    elif args.text == "":
        target = "(caption cleared)"
    else:
        target = args.text[:200] + ("..." if len(args.text) > 200 else "")
    preview = target
    if not _confirm_or_abort(
        args,
        f"Replace media of message #{args.message_id} in {args.chat_id} with {args.file}:",
        f"  {preview}",
    ):
        return
    try:
        await TelegramActionService(pool).edit_message_media(
            phone=phone,
            chat_id=args.chat_id,
            message_id=args.message_id,
            file=args.file,
            text=args.text,
            parse_mode=args.parse_mode,
        )
        print(f"Media of message #{args.message_id} replaced.")
    except TelegramActionClientUnavailableError:
        cli_error(f"Client for {phone} unavailable (flood-wait or not connected).")
    except Exception as exc:
        cli_error(f"Error replacing message media: {error_text(exc)}")


def _print_drafts(drafts: list[dict], *, output_format: str) -> None:
    if output_format == "json":
        print(json.dumps({"drafts": drafts, "count": len(drafts)}, ensure_ascii=False))
        return
    if not drafts:
        print("No drafts found.")
        return
    for draft in drafts:
        header = f"peer_id={draft.get('peer_id', '')}"
        if draft.get("username"):
            header += f" @{draft['username']}"
        if draft.get("title"):
            header += f" {draft['title']}"
        elif draft.get("first_name"):
            header += f" {draft['first_name']}"
        print(header)
        print(f"  {draft.get('message', '')}")
        if "message_html" in draft:
            print(f"  html: {draft['message_html']}")


async def _dialogs_draft_save(args, db, pool) -> None:
    phone = await _resolve_phone(db, pool, args)
    if phone is None:
        return
    # An empty SaveDraftRequest deletes the chat's existing draft by TL
    # semantics — possibly one typed on another device, an unrecoverable loss.
    # Refuse here so the CLI matches the agent tool's surface; clearing a draft
    # is a deliberate separate action, never a side effect of an empty arg.
    if not str(args.text).strip():
        cli_error("Empty draft text is refused: saving an empty draft would delete the existing one.")
        return
    # A draft is account-local (nobody receives it) and re-editable, so unlike
    # sends/edits it does not prompt for confirmation.
    try:
        await TelegramActionService(pool).save_draft(
            phone=phone,
            chat_id=args.chat_id,
            text=args.text,
            parse_mode=args.parse_mode,
            reply_to=args.reply_to,
            no_webpage=bool(args.no_webpage),
        )
        print(f"Draft saved to {args.chat_id}. Open the chat in Telegram to see and send it.")
    except TelegramActionClientUnavailableError:
        cli_error(f"Client for {phone} unavailable (flood-wait or not connected).")
    except Exception as exc:
        cli_error(f"Error saving draft: {error_text(exc)}")


async def _dialogs_draft_list(args, db, pool) -> None:
    phone = await _resolve_phone(db, pool, args)
    if phone is None:
        return
    try:
        result = await TelegramActionService(pool).list_drafts(phone=phone)
        _print_drafts(result.drafts, output_format=getattr(args, "format", "text"))
    except TelegramActionClientUnavailableError:
        cli_error(f"Client for {phone} unavailable (flood-wait or not connected).")
    except Exception as exc:
        cli_error(f"Error listing drafts: {error_text(exc)}")


async def _dialogs_delete_message(args, db, pool) -> None:
    phone = await _resolve_phone(db, pool, args)
    if phone is None:
        return
    ids = _parse_message_ids(args)
    if not _confirm_or_abort(
        args,
        f"Delete {len(ids)} message(s) from {args.chat_id}: {ids}",
    ):
        return
    try:
        await TelegramActionService(pool, db=db).delete_messages(
            phone=phone,
            chat_id=args.chat_id,
            message_ids=ids,
        )
        print(f"Deleted {len(ids)} message(s).")
    except TelegramActionClientUnavailableError:
        cli_error(f"Client for {phone} unavailable (flood-wait or not connected).")
    except Exception as exc:
        cli_error(f"Error deleting messages: {error_text(exc)}")


async def _dialogs_react(args, db, pool) -> None:
    phone = await _resolve_phone(db, pool, args)
    if phone is None:
        return
    # Surface only a long (non-transient) flood-wait explicitly; a
    # transient (<=60s) flood is now waited out centrally inside the
    # by-phone write resolver (get_*_client_by_phone wait_for_flood).
    acc = await pool._get_account_for_phone(phone)
    if (
        acc is not None
        and acc.flood_wait_until is not None
        and is_blocking_flood_wait_until(acc.flood_wait_until)
    ):
        cli_error(
            f"Account {phone} is flood-waited until "
            f"{acc.flood_wait_until.isoformat()}."
        )
    if args.clear:
        emoji = None
    else:
        raw_emoji = args.emoji
        if not raw_emoji:
            cli_error("Error: emoji is required unless --clear is used.")
        try:
            emoji = normalize_outgoing_reaction_emoji(raw_emoji)
        except TelegramReactionInvalidError:
            cli_error(
                "Error: Telegram does not support this reaction emoji. "
                f"Supported reactions: {SUPPORTED_REACTION_EMOJIS_DISPLAY}"
            )
    action = (
        f"Clear reaction from message #{args.message_id} in {args.chat_id}"
        if args.clear
        else f"Send reaction {emoji!r} to message #{args.message_id} in {args.chat_id}"
    )
    if not _confirm_or_abort(args, action):
        return
    try:
        result = await TelegramActionService(pool).send_reaction(
            phone=phone,
            chat_id=args.chat_id,
            message_id=args.message_id,
            emoji=emoji,
            native=True,
            resolve_entity=True,
        )
        if args.clear:
            print(
                f"Reaction cleared from message #{args.message_id} "
                f"in {args.chat_id} (account {result.phone})"
            )
        else:
            print(
                f"Reaction {emoji!r} sent to message #{args.message_id} "
                f"in {args.chat_id} (account {result.phone})"
            )
    except TelegramActionClientUnavailableError:
        cli_error(f"Client for {phone} unavailable (no lease could be acquired).")
    except Exception as exc:
        cli_error(f"Error sending reaction: {type(exc).__name__}: {error_text(exc)}")


async def _dialogs_press(args, db, pool) -> None:
    phone = await _resolve_phone(db, pool, args)
    if phone is None:
        return
    # Surface only a long (non-transient) flood-wait explicitly; a transient one is
    # waited out centrally inside the by-phone write resolver, as for `react`.
    acc = await pool._get_account_for_phone(phone)
    if (
        acc is not None
        and acc.flood_wait_until is not None
        and is_blocking_flood_wait_until(acc.flood_wait_until)
    ):
        cli_error(f"Account {phone} is flood-waited until {acc.flood_wait_until.isoformat()}.")
    if not _confirm_or_abort(
        args,
        f"Press the callback button matching {args.text!r} on message #{args.message_id} in {args.chat_id}"
        if args.text
        else f"Press the anti-bot check's button on message #{args.message_id} in {args.chat_id} "
             "(auto-recognized)",
    ):
        return
    try:
        # The store is the press's own too (#2297): the labels the chat was pressed
        # with before are read from it, and a press of a waiting challenge is journaled.
        result = await TelegramActionService(pool, db=db).press_callback_button(
            phone=phone,
            chat_id=args.chat_id,
            message_id=args.message_id,
            text=args.text,
            native=True,
        )
    except TelegramActionClientUnavailableError:
        cli_error(f"Client for {phone} unavailable (flood-wait or not connected).")
    except Exception as exc:
        cli_error(f"Error pressing button: {type(exc).__name__}: {error_text(exc)}")
    # The miss's refusal is raised outside the broad handler: cli_error's Exit is
    # itself a RuntimeError, and a refusal swallowed here would print a press that
    # never happened (the policy test keeps it honest). The error already names
    # the offered buttons.
    if result.error is not None:
        cli_error(result.error)
    print(
        f"Pressed {result.pressed_text!r} on message #{args.message_id} "
        f"in {args.chat_id} (account {result.phone})."
    )
    # The press went out — its line stays — and the record it could not keep is said
    # on stderr, as a join's is (#2173).
    if result.journal_error is not None:
        cli_error(press_journal_note(result.journal_error))


async def _dialogs_pin_message(args, db, pool) -> None:
    phone = await _resolve_phone(db, pool, args)
    if phone is None:
        return
    if not _confirm_or_abort(args, f"Pin message #{args.message_id} in {args.chat_id}"):
        return
    try:
        await TelegramActionService(pool).pin_message(
            phone=phone,
            chat_id=args.chat_id,
            message_id=args.message_id,
            notify=args.notify,
        )
        print(f"Message #{args.message_id} pinned.")
    except TelegramActionClientUnavailableError:
        cli_error(f"Client for {phone} unavailable.")
    except Exception as exc:
        cli_error(f"Error pinning message: {error_text(exc)}")


async def _dialogs_unpin_message(args, db, pool) -> None:
    phone = await _resolve_phone(db, pool, args)
    if phone is None:
        return
    target = f"#{args.message_id}" if args.message_id else "all messages"
    if not _confirm_or_abort(args, f"Unpin {target} in {args.chat_id}"):
        return
    try:
        await TelegramActionService(pool).unpin_message(
            phone=phone,
            chat_id=args.chat_id,
            message_id=args.message_id,
        )
        print("Message(s) unpinned.")
    except TelegramActionClientUnavailableError:
        cli_error(f"Client for {phone} unavailable.")
    except Exception as exc:
        cli_error(f"Error unpinning message: {error_text(exc)}")


async def _dialogs_download_media(args, db, pool) -> None:
    phone = await _resolve_phone(db, pool, args)
    if phone is None:
        return
    try:
        result = await TelegramActionService(pool).download_media(
            phone=phone,
            chat_id=args.chat_id,
            message_id=args.message_id,
            output_dir=args.output_dir,
            operation_prefix="cli_dialogs_download_media",
        )
        print(f"Downloaded: {result.path}")
    except TelegramActionClientUnavailableError:
        cli_error(f"Client for {phone} unavailable.")
    except TelegramActionMessageNotFoundError:
        cli_error(f"Message #{args.message_id} not found.")
    except TelegramActionNoMediaError:
        # Not an empty-but-valid answer (#2334): nothing was downloaded.
        cli_error("No media in this message.")
    except HandledFloodWaitError as exc:
        cli_error(f"Flood wait: {exc.info.detail}")
    except Exception as exc:
        cli_error(f"Error downloading media: {error_text(exc)}")


async def _dialogs_transcribe(args, db, pool) -> None:
    engine = getattr(args, "engine", None) or default_engine()
    explicit_phone = getattr(args, "phone", None)
    if explicit_phone or engine != "telegram":
        phone = await _resolve_phone(db, pool, args)
    else:
        # No explicit --phone: pass None so the service's premium lease picks a
        # premium account instead of forcing the default (possibly non-premium)
        # one into a guaranteed premium_required.
        phone = None
    if phone is None and engine != "telegram":
        return
    try:
        result = await TelegramActionService(pool).transcribe_voice(
            phone=phone,
            chat_id=args.chat_id,
            message_id=args.message_id,
            engine=engine,
            db=db,
        )
    except TelegramActionClientUnavailableError:
        cli_error(f"Client for {phone} unavailable.")
    except TelegramActionMessageNotFoundError:
        cli_error(f"Message #{args.message_id} not found.")
    except TelegramActionNoMediaError:
        cli_error("No media in this message.")
    except HandledFloodWaitError as exc:
        cli_error(f"Flood wait: {exc.info.detail}")
    except Exception as exc:
        cli_error(f"Error transcribing: {error_text(exc)}")

    # Only a produced transcript is exit 0 (#2334). The service answers every
    # other outcome as a status — no voice note at the id, an engine unknown or
    # not configured, Premium required, a transcript Telegram still holds as
    # pending, a failure — and each is a failed command: the reason on stderr,
    # exit 1, nothing on stdout. Printed with exit 0 they read as successful
    # transcriptions that happen to have no text.
    status = result.get("status")
    if status == "ok":
        meta = result.get("source") or engine
        if result.get("cached"):
            meta += ", cached"
        if result.get("lang"):
            meta += f", {result['lang']}"
        print(f"[{meta}, not verbatim]")
        print(result.get("text") or "")
    elif status == "premium_required":
        cli_error(
            result.get("error")
            or "Нужен Telegram Premium для движка telegram (или --engine groq|openai|whisper)."
        )
    elif status == "pending":
        cli_error("Telegram ещё не готов транскрипт (pending) — повторите вызов позже.")
    else:
        cli_error(result.get("error") or "Transcription failed.")


def _page_is_full(messages: list, limit: int | None) -> bool:
    """A page that filled ``--limit`` says nothing about the chat's size (#1923)."""
    return limit is not None and len(messages) >= limit


def _print_dm_messages(result: MessagesResult, fmt: str, *, limit: int | None = None) -> None:
    """Render live dialog history (`DialogMessage`, not the collector's `Message`).

    Mirrors `messages._print_messages`'s text/json/csv structure so `dialogs
    read` output feels like the rest of the CLI, but maps our own fields —
    the collector model's `channel_id`/`views`/`reactions_json` don't apply
    to a live DM/group history read.

    Every machine-readable row names the chat it was read from (#2360): the
    marked ``dialog_id`` — the key of ``dialogs export-history``, and the
    ``chat_id`` of ``dialogs sent-list`` for a channel or supergroup — with
    the read's ``dialog_type`` and ``dialog_title`` (null when nothing at
    hand names it). The new keys and columns come last; the CSV also gains
    the ``reply_to_id`` the JSON branch emits. The text output is unchanged.
    ``grouped_id`` comes last (#2343): the album ID, null for a single post.
    """
    messages = result.messages
    if fmt == "json":
        items = [
            {
                "id": m.id,
                "sender_id": m.sender_id,
                "sender_name": m.sender_name,
                "out": m.out,
                "date": m.date.isoformat() if m.date else None,
                "text": m.text,
                "media_type": m.media_type,
                "reply_to_id": m.reply_to_id,
                "is_forward": m.is_forward,
                "dialog_id": result.dialog_id,
                "dialog_type": result.dialog_type,
                "dialog_title": result.dialog_title,
                "grouped_id": m.grouped_id,
            }
            for m in messages
        ]
        print(json.dumps(items, ensure_ascii=False, indent=2))
    elif fmt == "csv":
        buf = io.StringIO()
        writer = csv.writer(buf)
        writer.writerow([
            "id", "sender_id", "sender_name", "out", "date", "text", "media_type", "is_forward",
            "reply_to_id", "dialog_id", "dialog_type", "dialog_title", "grouped_id",
        ])
        for m in messages:
            writer.writerow([
                m.id, m.sender_id, csv_safe_cell(m.sender_name or ""), m.out,
                m.date.isoformat() if m.date else "",
                csv_safe_cell(m.text or ""),
                m.media_type or "", m.is_forward,
                m.reply_to_id, result.dialog_id,
                # None — nothing names the chat — is an empty cell, as the other
                # optional columns render their absence.
                csv_safe_cell(result.dialog_type), csv_safe_cell(result.dialog_title),
                # The album id is an int or None — None renders as an empty cell,
                # the way the absent reply above does.
                m.grouped_id,
            ])
        print(buf.getvalue(), end="")
    else:
        # "Total" only when the page came back short of the limit — a full page
        # says nothing about the chat's size (#1923).
        label = "Read" if limit is None or _page_is_full(messages, limit) else "Total"
        print(f"{label}: {len(messages)} messages\n")
        for m in messages:
            date_str = m.date.strftime("%Y-%m-%d %H:%M") if m.date else "—"
            who = "you" if m.out else (m.sender_name or m.sender_id or "?")
            text = (m.text or "").strip()
            preview = text[:200].replace("\n", " ")
            if len(text) > 200:
                preview += "..."
            media_suffix = f" [{m.media_type}]" if m.media_type else ""
            forward_suffix = " (forward)" if m.is_forward else ""
            print(f"[{date_str}] #{m.id} {who}{forward_suffix}")
            print(f"  {preview}{media_suffix}")
            print()


def _warn_full_page(messages: list, fmt: str, limit: int | None) -> None:
    """The JSON and CSV of a live read carry no ``Read:``/``Total:`` header (#2345).

    A full page is the text mode's ``Read: N messages`` — a page, not the
    chat's count — and that fact is one stderr line here, worded as
    ``dialogs participants`` words its full page: the chat may have more.
    """
    if fmt in ("json", "csv") and _page_is_full(messages, limit):
        print(
            f"Warning: --limit {limit} reached; the chat may have more messages "
            "(older ones: --offset-id <the oldest id shown>, or raise --limit).",
            file=sys.stderr,
        )


async def _dialogs_read(args, db, pool) -> None:
    phone = await _resolve_phone(db, pool, args)
    if phone is None:
        return
    try:
        # A number naming a stored channel row — its pk, or its channel id in
        # either spelling — is that channel (#2359): the read goes on with the
        # row's channel id, as if it were typed; the pk itself never reaches the
        # action funnel as a bare id. A name resolves live as given.
        stored = stored_channel_row(await db.get_channels(), args.chat_id)
        result = await TelegramActionService(pool).read_history(
            phone=phone,
            chat_id=stored.channel_id if stored is not None else args.chat_id,
            limit=args.limit,
            offset_id=args.offset_id,
        )
        _print_dm_messages(result, args.format, limit=args.limit)
        _warn_full_page(result.messages, args.format, args.limit)
    except TelegramActionClientUnavailableError:
        cli_error(f"Client for {phone} unavailable.")
    except Exception as exc:
        cli_error(f"Error reading history: {error_text(exc)}")


async def _dialogs_archive_history(args, db, pool) -> None:
    """Backfill full DM history of an account into the dm_messages archive (#1453)."""
    phone = await _resolve_phone(db, pool, args)
    if phone is None:
        return
    chat_ids: set[int] | None = None
    if args.chat_id:
        try:
            chat_ids = {int(args.chat_id)}
        except ValueError:
            cli_error(
                f"Invalid --chat-id: {args.chat_id!r} — expected a numeric Telegram chat id."
            )
    try:
        stats = await backfill_account(pool, db, phone, chat_ids=chat_ids)
    except NotPersonalDialogError as exc:
        # Неверный запрос, а не прерванный прогон: повтор ничего не дочитает,
        # поэтому без сводки и совета повтора — как у не-числового id (#2162).
        cli_error(f"Invalid --chat-id: {error_text(exc)}; the option takes a user ID.")
    incoming, outgoing = await db.repos.dm_messages.count_by_direction(phone)
    # Недочитанный диалог или остановленный прогон оставляют архив неполным:
    # сводка говорит это прямо, причины уходят в stderr, код выхода — 1 (#2058).
    incomplete = stats.get("incomplete", False)
    print(
        f"Archive for {phone}: dialogs={stats['dialogs']} "
        f"archived_now={stats['archived']} errors={stats['errors']}"
        f"{' incomplete' if incomplete else ''} | "
        f"total incoming={incoming} outgoing={outgoing}"
    )
    if incomplete:
        print(
            "ПРОГОН НЕ ЗАВЕРШЁН: архив неполный, причины — в stderr. "
            "Запусти команду ещё раз — бэкфилл продолжится с курсоров архива."
        )
        # `incomplete` ставит только `_fail` бэкфилла — и всегда вслед за строкой
        # причины, так что строка здесь есть.
        cli_error("\n".join(stats["failed"]))


async def _dialogs_export_history(args, db, pool) -> None:
    """Telegram-Desktop-style live history export to a JSON file (#1855)."""
    phone = await _resolve_phone(db, pool, args)
    if phone is None:
        return
    identifiers = parse_identifiers(args.chat_ids)
    if not identifiers:
        cli_error("No chat identifiers given.")
    topic_id = args.topic_id
    try:
        report = await export_chat_history(
            TelegramActionService(pool),
            phone=phone,
            chat_identifiers=identifiers,
            output_path=args.output,
            resume=args.resume,
            limit=args.limit,
            offset_date=args.offset_date,
            topic_id=topic_id,
        )
    except TelegramActionClientUnavailableError:
        cli_error(f"Client for {phone} unavailable.")
    except ValueError as exc:
        cli_error(error_text(exc))
    except Exception as exc:
        cli_error(f"Error exporting history: {error_text(exc)}")
        return
    # A topic run says so (#2284): what it wrote is a topic, not the chat.
    exported = "topic(s)" if topic_id is not None else "chat(s)"
    # A location that kept nothing is empty — an empty chat, or a cutoff that
    # removed everything — and is none of the exported (#2346).
    empty = f", {report.chats_empty} empty" if report.chats_empty else ""
    print(
        f"Exported {report.chats_processed} {exported}, "
        f"skipped {report.chats_skipped} (already exported), "
        f"{report.messages_exported} messages{empty} -> {report.output_path}"
    )


async def _dialogs_participants(args, db, pool) -> None:
    phone = await _resolve_phone(db, pool, args)
    if phone is None:
        return
    try:
        result = await TelegramActionService(pool).get_participants(
            phone=phone,
            chat_id=args.chat_id,
            limit=args.limit,
            search=args.search,
        )
        participants = result.participants
        if not participants:
            print("No participants found.")
            return
        fmt = "{:<12} {:<25} {:<25} {:<25}"
        print(fmt.format("ID", "First name", "Last name", "Username"))
        print("-" * 90)
        for participant in participants:
            print(
                fmt.format(
                    str(participant.id),
                    (getattr(participant, "first_name", None) or "")[:25],
                    (getattr(participant, "last_name", None) or "")[:25],
                    ("@" + participant.username if getattr(participant, "username", None) else "")[:25],
                )
            )
        if len(participants) < args.limit:
            print(f"\nTotal: {len(participants)}")
        else:
            # A page that filled the limit says nothing about the chat's size (#1923).
            print(
                f"\nShowing {len(participants)} participants "
                f"(--limit {args.limit} reached; the chat may have more)"
            )
    except TelegramActionClientUnavailableError:
        cli_error(f"Client for {phone} unavailable.")
    except Exception as exc:
        cli_error(f"Error fetching participants: {error_text(exc)}")


def _explicit_rights(value: str | None, *, is_admin: bool) -> dict[str, bool] | None:
    """``--rights`` as the rights it names; ``None`` when the toggle alone was asked for.

    A list that is no grant is refused here, before the command opens anything.
    """
    if value is None:
        return None
    if not is_admin:
        raise typer.BadParameter(
            "a whole grant: it cannot go with --no-admin — demote with --no-admin alone",
            param_hint="--rights",
        )
    named = [name.strip().lower().replace("-", "_") for name in value.split(",") if name.strip()]
    if not named:
        raise typer.BadParameter("name at least one right", param_hint="--rights")
    unknown = [name for name in named if name not in CHANNEL_ADMIN_RIGHTS]
    if unknown:
        raise typer.BadParameter(
            f"not admin rights: {', '.join(unknown)}; rights are {', '.join(CHANNEL_ADMIN_RIGHTS)}",
            param_hint="--rights",
        )
    return {name: True for name in named}


def _invite_limits(expire_date: str | None, usage_limit: int | None) -> tuple[datetime | None, int | None]:
    """The limits of an invite link as the service takes them (#2301). Checked here with the
    service's own check, so that a limit Telegram cannot take is a usage error before the command
    opens anything; the service runs the same check again for a queued command."""
    try:
        return checked_invite_limits(expire_date, usage_limit)
    except InviteLimitError as exc:
        option = "--" + exc.field.replace("_", "-")
        raise typer.BadParameter(f"{exc.reason}; nothing was sent", param_hint=option) from None


async def _grant_admin_rights(args, pool, phone: str, rights: dict[str, bool]) -> None:
    """The explicit grant of ``--rights`` (#2282): Telegram's own record answers the command."""
    asked = f"Grant {args.user_id} in {args.chat_id} the right to {', '.join(sorted(rights))} alone"
    if not _confirm_or_abort(args, f"{asked} (every other admin right off)"):
        return
    try:
        result = await TelegramActionService(pool).set_admin_rights(
            phone=phone,
            chat_id=args.chat_id,
            user_id=args.user_id,
            rights=rights,
            title=args.title or None,
        )
    except (AdminRightsError, UnsupportedBackendOperationError) as exc:
        cli_error(error_text(exc))
    except TelegramActionClientUnavailableError:
        cli_error(f"Client for {phone} unavailable.")
    except Exception as exc:
        cli_error(f"Error setting admin rights: {error_text(exc)}")
    print(f"Admin rights set for {args.user_id} in {args.chat_id} (read back from Telegram):")
    for name in CHANNEL_ADMIN_RIGHTS:
        print(f"  {name}: {'on' if result.rights[name] else 'off'}")
    beyond = [name for name in enabled_admin_rights(result.rights) if name not in CHANNEL_ADMIN_RIGHTS]
    if beyond:
        print(f"  Set by Telegram itself, named by no grant: {', '.join(beyond)}")


async def _dialogs_edit_admin(args, db, pool) -> None:
    rights = getattr(args, "rights", None)
    phone = await _resolve_phone(db, pool, args)
    if phone is None:
        return
    if rights is not None:
        await _grant_admin_rights(args, pool, phone, rights)
        return
    if not _confirm_or_abort(args, f"Edit admin rights for {args.user_id} in {args.chat_id}"):
        return
    try:
        result = await TelegramActionService(pool).edit_admin(
            phone=phone,
            chat_id=args.chat_id,
            user_id=args.user_id,
            is_admin=args.is_admin,
            title=args.title or None,
        )
        _print_edited_or_note(args, result, f"Admin rights updated for {args.user_id}.")
    except TelegramActionClientUnavailableError:
        cli_error(f"Client for {phone} unavailable.")
    except Exception as exc:
        cli_error(f"Error editing admin: {error_text(exc)}")


def _parse_permission_bool(value: str | bool | None, option: str) -> bool | None:
    """Reject ambiguous permission values instead of silently denying rights."""
    if value is None or isinstance(value, bool):
        return value
    parsed = parse_bool(value)
    if parsed is None:
        raise typer.BadParameter("expected true/false, yes/no, 1/0 or on/off", param_hint=option)
    return parsed


async def _dialogs_edit_permissions(args, db, pool) -> None:
    send_messages = _parse_permission_bool(args.send_messages, "--send-messages")
    send_media = _parse_permission_bool(args.send_media, "--send-media")
    phone = await _resolve_phone(db, pool, args)
    if phone is None:
        return
    if not _confirm_or_abort(args, f"Edit permissions for {args.user_id} in {args.chat_id}"):
        return
    if args.send_messages is None and args.send_media is None:
        # Validated before the try so cli_error's typer.Exit is not swallowed
        # by the broad handler below (#1486).
        cli_error("Error: specify at least one flag (--send-messages or --send-media).")
    try:
        until_date = None
        if args.until_date:
            until_date = parse_required_datetime(args.until_date)
        result = await TelegramActionService(pool).edit_permissions(
            phone=phone,
            chat_id=args.chat_id,
            user_id=args.user_id,
            until_date=until_date,
            send_messages=send_messages,
            send_media=send_media,
        )
        _print_edited_or_note(args, result, f"Permissions updated for {args.user_id}.")
    except TelegramActionClientUnavailableError:
        cli_error(f"Client for {phone} unavailable.")
    except Exception as exc:
        cli_error(f"Error editing permissions: {error_text(exc)}")


async def _dialogs_kick(args, db, pool) -> None:
    phone = await _resolve_phone(db, pool, args)
    if phone is None:
        return
    if not _confirm_or_abort(args, f"Kick {args.user_id} from {args.chat_id}"):
        return
    try:
        result = await TelegramActionService(pool).kick_participant(
            phone=phone,
            chat_id=args.chat_id,
            user_id=args.user_id,
        )
        _print_edited_or_note(args, result, f"{args.user_id} kicked from {args.chat_id}.")
    except TelegramActionClientUnavailableError:
        cli_error(f"Client for {phone} unavailable.")
    except Exception as exc:
        cli_error(f"Error kicking participant: {error_text(exc)}")


async def _dialogs_add_member(args, db, pool) -> None:
    phone = await _resolve_phone(db, pool, args)
    if phone is None:
        return
    if not _confirm_or_abort(args, f"Add {args.user_id} to {args.chat_id}"):
        return
    try:
        await TelegramActionService(pool).add_member(
            phone=phone,
            chat_id=args.chat_id,
            user_id=args.user_id,
        )
        print(f"{args.user_id} added to {args.chat_id}.")
    except TelegramActionClientUnavailableError:
        cli_error(f"Client for {phone} unavailable.")
    except Exception as exc:
        cli_error(f"Error adding member: {error_text(exc)}")


async def _dialogs_export_invite(args, db, pool) -> None:
    phone = await _resolve_phone(db, pool, args)
    if phone is None:
        return
    try:
        result = await TelegramActionService(pool).export_invite(
            phone=phone,
            chat_id=args.chat_id,
            title=args.title or None,
            expire_date=args.expire_date,
            usage_limit=args.usage_limit,
        )
        print(f"Invite link for {args.chat_id}: {result.link}")
    except TelegramActionClientUnavailableError:
        cli_error(f"Client for {phone} unavailable.")
    except Exception as exc:
        cli_error(f"Error exporting invite link: {error_text(exc)}")


def _print_edited_or_note(args, result, success: str) -> None:
    """The success line of a member edit — or, when the service had nothing to do (#2325: the
    target is not in the chat, or is no admin to demote), its note in its place. Nothing was
    sent then, and the line says so where the success line would have claimed the edit."""
    if result.note:
        print(f"{args.user_id} {result.note}.")
    else:
        print(success)


async def _dialogs_broadcast_stats(args, db, pool) -> None:
    phone = await _resolve_phone(db, pool, args)
    if phone is None:
        return
    try:
        result = await TelegramActionService(pool).get_broadcast_stats(
            phone=phone,
            chat_id=args.chat_id,
        )
        stats = result.stats
        print(f"Broadcast stats for {args.chat_id}:")
        for attr in BROADCAST_STAT_FIELDS:
            val = getattr(stats, attr, None)
            if val is not None:
                current = getattr(val, "current", None)
                previous = getattr(val, "previous", None)
                if current is not None:
                    print(f"  {attr}: {current} (prev: {previous})")
                else:
                    print(f"  {attr}: {val}")
        period = getattr(stats, "period", None)
        if period is not None:
            min_date = getattr(period, "min_date", None)
            max_date = getattr(period, "max_date", None)
            print(f"  period: {min_date} — {max_date}")
        enabled_notifications = getattr(stats, "enabled_notifications", None)
        if enabled_notifications is not None:
            print(f"  enabled_notifications: {enabled_notifications}")
    except TelegramActionClientUnavailableError:
        cli_error(f"Client for {phone} unavailable.")
    except Exception as exc:
        cli_error(f"Error fetching broadcast stats: {error_text(exc)}")


async def _dialogs_archive(args, db, pool) -> None:
    phone = await _resolve_phone(db, pool, args)
    if phone is None:
        return
    try:
        await TelegramActionService(pool).set_dialog_folder(
            phone=phone,
            chat_id=args.chat_id,
            folder_id=1,
        )
        print(f"{args.chat_id} archived.")
    except TelegramActionClientUnavailableError:
        cli_error(f"Client for {phone} unavailable.")
    except Exception as exc:
        cli_error(f"Error archiving: {error_text(exc)}")


async def _dialogs_unarchive(args, db, pool) -> None:
    phone = await _resolve_phone(db, pool, args)
    if phone is None:
        return
    try:
        await TelegramActionService(pool).set_dialog_folder(
            phone=phone,
            chat_id=args.chat_id,
            folder_id=0,
        )
        print(f"{args.chat_id} unarchived.")
    except TelegramActionClientUnavailableError:
        cli_error(f"Client for {phone} unavailable.")
    except Exception as exc:
        cli_error(f"Error unarchiving: {error_text(exc)}")


async def _dialogs_mark_read(args, db, pool) -> None:
    phone = await _resolve_phone(db, pool, args)
    if phone is None:
        return
    try:
        await TelegramActionService(pool).mark_read(
            phone=phone,
            chat_id=args.chat_id,
            max_id=args.max_id,
        )
        print(f"Messages marked as read in {args.chat_id}.")
    except TelegramActionClientUnavailableError:
        cli_error(f"Client for {phone} unavailable.")
    except Exception as exc:
        cli_error(f"Error marking messages as read: {error_text(exc)}")


async def _dialogs_cache_clear(args, db, pool) -> None:
    phone = getattr(args, "phone", None)
    if phone:
        pool.invalidate_dialogs_cache(phone)
        await db.repos.dialog_cache.clear_dialogs(phone)
        print(f"Cache cleared for {phone}.")
    else:
        pool.invalidate_dialogs_cache()
        await db.repos.dialog_cache.clear_all_dialogs()
        print("Cache cleared for all accounts.")


async def _dialogs_create_channel(args, db, pool) -> None:
    phone = await _resolve_phone(db, pool, args)
    if phone is None:
        return
    is_group = args.dialogs_action == "create-group"
    noun = "group" if is_group else "channel"
    # Normalized once (#2370 review): the service strips the name it assigns and
    # answers the stripped value — the comparison below against the untrimmed
    # option would exit 1 over a name Telegram did set, and a caller would retry
    # an already completed creation.
    username = "" if is_group else (args.username or "").strip()
    try:
        result = await TelegramActionService(pool).create_channel(
            phone=phone,
            title=args.title,
            about=args.about or "",
            username=username,
            broadcast=not is_group,
            megagroup=is_group,
        )
    except TelegramActionClientUnavailableError:
        cli_error(f"Client for {phone} unavailable.")
    except RuntimeError as exc:
        if "Telegram returned empty response" in str(exc):
            cli_error(f"Error: Telegram returned empty response — {noun} may not have been created.")
        raise
    print(f"Created {noun} id={result.channel_id} title={args.title!r}")
    if username:
        if result.channel_username == username:
            print(f"Username set: @{result.channel_username}")
        else:
            # The channel exists without the name it was asked for: a partial success
            # is not a full one (#2370). What was created stays on stdout — a retry
            # would create a second one — and the reason names its id as well.
            cli_error(
                f"Could not set username @{username} for the {noun} id={result.channel_id}: "
                f"{result.username_error or 'Telegram did not confirm the name'} — "
                f"the {noun} was created without it."
            )
    if result.channel_username:
        print(f"Channel link: {result.invite_link}")


async def _dialogs_cache_status(args, db, pool) -> None:
    phones = await db.repos.dialog_cache.get_all_phones()
    now_monotonic = time.monotonic()
    # pool is None while a daemon owns the sessions (#1521): only the DB cache
    # is visible then — this process's in-memory cache would be cold anyway.
    mem_cache = pool._dialogs_cache if pool is not None else {}
    mem_ttl = pool._dialogs_cache_ttl_sec if pool is not None else 0.0

    if not phones:
        in_memory_phones = {key[0] for key in mem_cache}
        if not in_memory_phones:
            print("No cached dialogs.")
            return
        phones = sorted(in_memory_phones)

    fmt = "{:<20} {:<10} {:<28} {:<10}"
    print(fmt.format("Account", "DB entries", "DB cached at", "Mem entries"))
    print("-" * 72)
    for phone in sorted(set(phones) | {key[0] for key in mem_cache}):
        db_count = await db.repos.dialog_cache.count_dialogs(phone)
        cached_at = await db.repos.dialog_cache.get_cached_at(phone)
        cached_at_str = (
            cached_at.strftime("%Y-%m-%d %H:%M:%S UTC") if cached_at else "-"
        )
        entry = mem_cache.get((phone, "full"))
        mem_entries = (
            len(entry.dialogs)
            if entry
            and (now_monotonic - entry.fetched_at_monotonic) <= mem_ttl
            else 0
        )
        print(fmt.format(phone, str(db_count), cached_at_str, str(mem_entries)))


class SentListFormat(str, Enum):
    """``dialogs sent-list --format`` choices (#2122)."""

    table = "table"
    json = "json"


class JoinStatusFormat(str, Enum):
    """``dialogs join-status --format`` choices (#2154)."""

    table = "table"
    json = "json"


class DraftListFormat(str, Enum):
    """``dialogs draft-list --format`` choices (#2327)."""

    text = "text"
    json = "json"


#: The keys of one ``dialogs join-status`` JSON item, in order.
_JOIN_STATUS_FIELDS = (
    "at", "phone", "chat_id", "target", "username", "title", "event",
    "bot_username", "delay_sec", "watched_sec", "message_id", "text",
)


#: How much of a send's text the report carries (#2122: "the first ~100 characters").
_SENT_TEXT_PREVIEW = 100


def sent_message_url(row: dict) -> str | None:
    """The t.me link of a sent-messages registry row; ``None`` without a public address.

    ``t.me/<username>/<message_id>`` is a channel post. A forum message and a
    comment name their thread between the two — ``t.me/<username>/<topic>/
    <message_id>`` and ``t.me/<username>/<post>/<comment_id>`` are the same
    shape. The General topic (1) is linked like a plain message. A chat without
    a username, and a DM row (no chat id), have no link: the ids are its address.
    """
    username = row.get("username")
    if not username:
        return None
    if row["chat_type"] == "comment":
        # A comment lives in the discussion group: the post it answers is its thread (#1946).
        ref = str(row.get("ref") or "")
        thread = int(ref) if ref.isdigit() else None
    else:
        topic = row.get("topic_id")
        thread = topic if topic and topic != 1 else None
    middle = f"{thread}/" if thread else ""
    return f"https://t.me/{username}/{middle}{row['message_id']}"


def _sent_list_item(row: dict) -> dict:
    """One registry row in the stable JSON shape of ``dialogs sent-list`` (#2122)."""
    text = row.get("text") or ""
    return {
        "message_id": row["message_id"],
        "chat_id": row["chat_id"],
        "chat_type": row["chat_type"],
        "username": row["username"],
        "title": row["title"],
        "topic_id": row["topic_id"],
        "url": sent_message_url(row),
        "phone": row["phone"],
        "source": row["source"],
        "ref": row["ref"],
        "recipient": row["recipient"],
        "sent_at": row["sent_at"],
        "deleted_at": row["deleted_at"],
        "text": text[:_SENT_TEXT_PREVIEW],
        # The preview is cut at _SENT_TEXT_PREVIEW: said, as the table's `…` says it (#2345).
        "text_truncated": len(text) > _SENT_TEXT_PREVIEW,
        # The media class captured at the send boundary (#2470) — the same key
        # and vocabulary as every other store-side JSON output (#2361).
        "media_type": row.get("media_type"),
    }


def _print_sent_list(rows: list[dict], fmt: str) -> None:
    """Render the sent-messages registry with message links (#2122) in table/json."""
    items = [_sent_list_item(row) for row in rows]
    if fmt == "json":
        print(json.dumps(items, ensure_ascii=False, indent=2))
        return
    if not items:
        print("No sent messages.")
        return
    print(f"Sent messages: {len(items)}\n")
    columns = "{:<20} {:<28} {:>9} {:>8} {:<14} {:<18}"
    print(columns.format("Date", "Chat", "Message", "Topic", "Phone", "Source") + "URL   Text")
    for _row, item in zip(rows, items, strict=True):
        if item["username"]:
            chat = "@" + item["username"]
        elif item["chat_id"] is None:
            chat = item["recipient"] or "—"
        else:
            chat = (item["title"] or str(bare_channel_id(item["chat_id"])))[:28]
        # No public address: the bare chat id stands in for the link.
        url = item["url"] or (
            str(bare_channel_id(item["chat_id"])) if item["chat_id"] is not None else "—"
        )
        text = " ".join(item["text"].split())
        if item["text_truncated"]:
            text += "…"
        print(
            columns.format(
                item["sent_at"][:16].replace("T", " ") + " UTC",
                chat,
                item["message_id"],
                item["topic_id"] or "-",
                item["phone"],
                item["source"],
            )
            + f"{url}   {text}"
        )


async def _dialogs_sent_list(args, db, pool) -> None:
    repo = db.repos.sent_messages
    chat_id: int | None = None
    if args.chat is not None:
        # Both id forms are accepted (#1926); a username is read from the local catalogs.
        chat_id = (
            marked_channel_id(int(args.chat))
            if args.chat.lstrip("-").isdigit()
            else await repo.chat_id_by_username(args.chat)
        )
        if chat_id is None:
            cli_error(
                f"--chat {args.chat}: no channel or group of that name in the local store "
                "(channels, dialog cache) — pass the numeric chat id. A DM send has no chat id: "
                "filter by --phone or --source and read recipient."
            )
    rows = await repo.list(
        phone=args.phone,
        chat_id=chat_id,
        source=args.source,
        date_from=args.date_from,
        date_to=args.date_to,
        limit=args.limit,
    )
    await repo.describe(rows)
    _print_sent_list(rows, args.output_format)


def _after(delay_sec: float | None) -> str:
    """`` after N s`` when the row keeps the challenge's delay: a restriction written over
    a pressed challenge (#2297) carries the challenge's bot, not its delay — the delay
    is the journal's nullable column, and a table never fails on a missing one."""
    return f" after {delay_sec:g} s" if delay_sec is not None else ""


def _join_event_detail(item: dict) -> str:
    """What a journal event asks of the operator; an event that asks nothing prints nothing."""
    if item["event"] == "requested":
        return "join request sent — waits for an admin's approval"
    if item["event"] == "challenge":
        return f"from {item['bot_username']}{_after(item['delay_sec'])} — needs a human check"
    if item["event"] == "restricted" and item["bot_username"]:
        # The restriction row of a challenged join carries the challenge (the pair's
        # status is its latest row): what needs the human check stays on the line.
        return f"restricted; challenge from {item['bot_username']}{_after(item['delay_sec'])} — needs a human check"
    if item["event"] == "pressed":
        return f"challenge button pressed ({item['bot_username']}, message #{item['message_id']})"
    if item["event"] == "kicked":
        return "not a member"
    if item["event"] == "clean":
        # The window's length is what the default is calibrated on (#2154).
        watched = f", watched {item['watched_sec']:g} s" if item["watched_sec"] else ""
        return f"member{watched}"
    return ""


def _join_chat_name(item: dict) -> str:
    """What a journal row calls its chat: the @username, else the title a catalog knows,
    else what the join was asked by, else the bare id. A request by an invite link has
    no chat id at all."""
    if item["username"]:
        return "@" + item["username"]
    if item["title"]:
        return item["title"]
    if item["target"]:
        return item["target"]
    return str(bare_channel_id(item["chat_id"])) if item["chat_id"] else "invite link"


def _print_join_status(rows: list[dict], fmt: str) -> None:
    """Render the join journal — the latest event of each account x chat pair (#2154)."""
    items = [{key: row[key] for key in _JOIN_STATUS_FIELDS} for row in rows]
    if fmt == "json":
        print(json.dumps(items, ensure_ascii=False, indent=2))
        return
    if not items:
        print("No joins journaled.")
        return
    print(f"Join status: {len(items)}\n")
    columns = "{:<20} {:<13} {:<12} {:<10} "
    print(columns.format("Date", "Phone", "Chat", "Status") + "Detail")
    for item in items:
        stamp = item["at"][:16].replace("T", " ") + " UTC"
        print(
            columns.format(stamp, item["phone"], _join_chat_name(item), item["event"]) + _join_event_detail(item)
        )


async def _dialogs_join_status(args, db, pool) -> None:
    """The journal as it stands; with ``--refresh`` first re-checked on Telegram (#2154):
    each chat an account is in gets one ``channels.getParticipant``, and a standing that
    changed is journaled before the table is read."""
    repo = db.repos.join_log
    unchecked: list[tuple[dict, str]] = []
    if pool is not None:
        unchecked = await refresh_join_status(pool, db.repos.join_log, phone=args.phone, limit=args.limit)
    rows = await repo.latest_per_chat(phone=args.phone, limit=args.limit)
    await repo.describe(rows)
    _print_join_status(rows, args.output_format)
    if unchecked:
        # The table stays on stdout; what the refresh did not settle goes to stderr, and
        # the report does not pass for complete (#2058) — a row refused included (#2173).
        await repo.describe([row for row, _ in unchecked])
        cli_error(
            "Join status refresh incomplete:\n"
            + "\n".join(f"  {row['phone']} {_join_chat_name(row)} — {reason}" for row, reason in unchecked)
        )


async def _dialogs_queue(args, db, pool) -> None:
    service = TelegramCommandService(db)
    if args.queue_action == "status":
        status_value = None
        summary = await service.summary(
            command_type=args.command_type or None,
            phone=args.phone or None,
            status=status_value,
        )
        total = sum(summary.values())
        print(
            f"Total: {total} | "
            f"pending: {summary.get(TelegramCommandStatus.PENDING, 0)} | "
            f"running: {summary.get(TelegramCommandStatus.RUNNING, 0)} | "
            f"succeeded: {summary.get(TelegramCommandStatus.SUCCEEDED, 0)} | "
            f"failed: {summary.get(TelegramCommandStatus.FAILED, 0)} | "
            f"cancelled: {summary.get(TelegramCommandStatus.CANCELLED, 0)}"
        )
        # A count below 1 was refused before anything was opened (#2369); the top
        # of the range (100) stays where it was.
        limit = min(int(args.limit or 20), 100)
        commands = await service.list(
            command_type=args.command_type or None,
            phone=args.phone or None,
            limit=limit,
        )
        if not commands:
            print("No commands in queue.")
        else:
            for cmd in commands:
                payload_phone = cmd.payload.get("phone") if isinstance(cmd.payload, dict) else None
                run_after = cmd.run_after.isoformat() if cmd.run_after else "-"
                # `status=failed` without its reason is a dead end for the
                # operator: the text is in the row — print its first line (#1934).
                error = f" error={str(cmd.error).splitlines()[0]}" if cmd.error else ""
                # A success that sent nothing names itself (#2116: an edit whose
                # text was already on the message).
                detail = (cmd.result_payload or {}).get("detail")
                note = f" detail={detail}" if detail else ""
                print(
                    f"#{cmd.id} {cmd.command_type} status={cmd.status.value} "
                    # «unassigned», а не '-': команда без аккаунта в payload —
                    # наблюдаемое состояние, а не пустая клетка (#1581).
                    f"phone={payload_phone or 'unassigned'} run_after={run_after}{error}{note}"
                )
    elif args.queue_action == "cancel":
        if not _confirm_or_abort(args, f"Cancel queue command #{args.command_id}"):
            return
        ok = await service.cancel(int(args.command_id))
        if not ok:
            cli_error(
                f"Command #{args.command_id} not found or not pending "
                f"(only PENDING commands can be cancelled)."
            )
        print(f"Command #{args.command_id} cancelled.")
    elif args.queue_action == "clear-pending":
        filt = []
        if args.command_type:
            filt.append(f"type={args.command_type}")
        if args.phone:
            filt.append(f"phone={args.phone}")
        scope = ", ".join(filt) if filt else "ALL types and accounts"
        if not _confirm_or_abort(args, f"Bulk-cancel pending commands ({scope})"):
            return
        cancelled = await service.cancel_pending(
            command_type=args.command_type or None,
            phone=args.phone or None,
        )
        print(f"Cancelled pending commands: {cancelled}.")


# Typer options declared `str | None` (free-text "true/false": they need a third
# "not specified" state a paired boolean flag cannot express). Validated up front
# so a malformed value fails before any connection is made.
_PERMISSION_BOOL_FIELDS = frozenset({"send_messages", "send_media"})
# DB-only views: never worth a Telegram connection. ``join-status`` is one of them
# without ``--refresh``; the refresh re-checks the chats on Telegram.
_POOL_FREE_ACTIONS = frozenset({"queue", "cache-status", "sent-list", "join-status"})
# Actions whose ``--limit`` is a count (``queue status`` too — asked in ``_dispatch``,
# where the queue action is known): below 1 is a usage error on the argparse path as
# well (#2369).
_LIMIT_COUNT_ACTIONS = frozenset({"read", "participants", "export-history"})
# Actions whose arguments name messages (#2496), and the ``args`` attributes carrying
# the ids — each with the name a usage error gives it: a positional as Typer spells it,
# an option with its dashes. ``message_ids`` is the token list of ``forward`` and
# ``delete-message``; every token is checked. A new action that takes a message id joins
# this table (``tests/test_cli_message_id_range.py`` holds it to the Typer signatures).
_MESSAGE_ID_ARGS: dict[str, tuple[tuple[str, str], ...]] = {
    "send": (("reply_to", "--reply-to"), ("comment_to", "--comment-to")),
    "forward": (("message_ids", "MESSAGE_IDS"),),
    "edit-message": (("message_id", "MESSAGE_ID"),),
    "edit-message-media": (("message_id", "MESSAGE_ID"),),
    "draft-save": (("reply_to", "--reply-to"),),
    "delete-message": (("message_ids", "MESSAGE_IDS"),),
    "react": (("message_id", "MESSAGE_ID"),),
    "press": (("message_id", "MESSAGE_ID"),),
    "pin-message": (("message_id", "MESSAGE_ID"),),
    "unpin-message": (("message_id", "--message-id"),),
    "download-media": (("message_id", "MESSAGE_ID"),),
    "transcribe": (("message_id", "MESSAGE_ID"),),
}


def _refuse_unsendable_message_ids(args: argparse.Namespace) -> None:
    """Every message id the action names is inside the range a request can carry (#2496).

    Asked in ``_dispatch`` — the one body both entry points run — before the store and
    the pool are opened: a refused id leases no client, sends nothing, prompts nobody.
    ``message_ids`` is a token list; one that is no number is the ``requested_ids``
    refusal as before, only earlier — the handlers parse the list again for themselves.
    """
    for name, option in _MESSAGE_ID_ARGS[args.dialogs_action]:
        raw = getattr(args, name, None)
        ids: Sequence[int | None] = (
            requested_ids(raw, cast=positive_id, what="message ID") if isinstance(raw, list) else (raw,)
        )
        for message_id in ids:
            checked_message_id(message_id, option)


# action -> (handler, needs_channel_service_cls). Depth-2 `queue` dispatches on
# args.queue_action inside its own handler.
_DIALOGS_HANDLERS: dict[str, tuple[Callable[..., Awaitable[None]], bool]] = {
    "refresh": (_dialogs_refresh, True),
    "list": (_dialogs_list, True),
    "resolve": (_dialogs_resolve, False),
    "leave": (_dialogs_leave, True),
    "delete": (_dialogs_delete, True),
    "join": (_dialogs_join, False),
    "topics": (_dialogs_topics, False),
    "send": (_dialogs_send, False),
    "forward": (_dialogs_forward, False),
    "edit-message": (_dialogs_edit_message, False),
    "edit-message-media": (_dialogs_edit_message_media, False),
    "draft-save": (_dialogs_draft_save, False),
    "draft-list": (_dialogs_draft_list, False),
    "delete-message": (_dialogs_delete_message, False),
    "react": (_dialogs_react, False),
    "press": (_dialogs_press, False),
    "pin-message": (_dialogs_pin_message, False),
    "unpin-message": (_dialogs_unpin_message, False),
    "download-media": (_dialogs_download_media, False),
    "transcribe": (_dialogs_transcribe, False),
    "read": (_dialogs_read, False),
    "export-history": (_dialogs_export_history, False),
    "archive-history": (_dialogs_archive_history, False),
    "participants": (_dialogs_participants, False),
    "edit-admin": (_dialogs_edit_admin, False),
    "edit-permissions": (_dialogs_edit_permissions, False),
    "kick": (_dialogs_kick, False),
    "add-member": (_dialogs_add_member, False),
    "export-invite": (_dialogs_export_invite, False),
    "broadcast-stats": (_dialogs_broadcast_stats, False),
    "archive": (_dialogs_archive, False),
    "unarchive": (_dialogs_unarchive, False),
    "mark-read": (_dialogs_mark_read, False),
    "cache-clear": (_dialogs_cache_clear, False),
    "create-channel": (_dialogs_create_channel, False),
    "create-group": (_dialogs_create_channel, False),
    "cache-status": (_dialogs_cache_status, False),
    "sent-list": (_dialogs_sent_list, False),
    "join-status": (_dialogs_join_status, False),
    "queue": (_dialogs_queue, False),
}


async def _dispatch(
    args: argparse.Namespace,
    *,
    runtime_mod=runtime,
    channel_service_cls=ChannelService,
) -> None:
    """Shared async body for every ``dialogs`` action (incl. nested ``queue``).

    Eagerly opens the db + client pool, dispatches on ``args.dialogs_action``
    (and ``args.queue_action`` for the depth-2 ``queue`` group), and always
    disconnects the pool + closes the db in ``finally``. Called by the argparse
    ``run_with_dependencies`` wrapper (which owns its own ``asyncio.run``) and,
    via ``run_async``, by the Typer command bodies in ``typer_commands.py`` —
    so the two entry points execute byte-identical logic.
    """
    if args.dialogs_action in _LIMIT_COUNT_ACTIONS or (
        args.dialogs_action == "queue" and args.queue_action == "status"
    ):
        # The Typer options refuse a count below 1 while parsing; a Namespace
        # reaches the body directly, so the body asks the same question (#2369).
        positive_count(args.limit, "--limit")
    if args.dialogs_action in _MESSAGE_ID_ARGS:
        _refuse_unsendable_message_ids(args)
    if args.dialogs_action == "edit-permissions":
        for field in _PERMISSION_BOOL_FIELDS:
            _parse_permission_bool(getattr(args, field, None), "--" + field.replace("_", "-"))
    config, db = await runtime_mod.init_db(args.config)

    if args.dialogs_action in _POOL_FREE_ACTIONS and not getattr(args, "refresh", False):
        try:
            handler, _needs_channel_service = _DIALOGS_HANDLERS[args.dialogs_action]
            await handler(args, db, None)
        finally:
            await db.close()
        return

    # With a live daemon the pool runs on the daemon's connections (#1868).
    # An explicit --phone initializes only that account (#2237): an unrelated
    # account's stuck startup must not gate the action, and the pinned
    # account's connect refusal is the failure reason — init_pool re-raises it
    # when the filtered pool comes back empty (#2138).
    try:
        pinned = getattr(args, "phone", None)
        _, pool = await runtime_mod.init_pool(config, db, phones=[pinned] if pinned else None)
    except BaseException:
        await db.close()
        raise
    try:
        entry = _DIALOGS_HANDLERS.get(args.dialogs_action)
        if entry is not None:
            handler, needs_channel_service = entry
            if needs_channel_service:
                await handler(args, db, pool, channel_service_cls=channel_service_cls)
            else:
                await handler(args, db, pool)
    finally:
        await pool.disconnect_all()
        await db.close()


def run_with_dependencies(
    args: argparse.Namespace,
    *,
    runtime_mod=runtime,
    channel_service_cls=ChannelService,
) -> None:
    """Run one ``dialogs`` action through :func:`_dispatch` with its own loop.

    The argparse entry point — owns the single ``asyncio.run`` per process. Kept
    as the test seam: the dialogs command tests patch ``runtime.init_db`` /
    ``init_pool`` and call this directly (some inject ``runtime_mod`` /
    ``channel_service_cls``).
    """
    asyncio.run(
        _dispatch(args, runtime_mod=runtime_mod, channel_service_cls=channel_service_cls)
    )


def run(args: argparse.Namespace) -> None:
    """Primary CLI entrypoint for Telegram dialogs management."""
    run_with_dependencies(args)


# --------------------------------------------------------------------------- #
# dialogs → list / refresh / resolve / leave / join / topics / cache-clear /
#   cache-status / sent-list / join-status / send / forward / edit-message / delete-message /
#   create-channel / create-group / pin-message / react / unpin-message /
#   download-media / participants / edit-admin / edit-permissions / kick / add-member /
#   export-invite / broadcast-stats / archive / unarchive / mark-read /
#   queue (NESTED depth-2: status/cancel/clear-pending)
#
# Every dialogs leaf reuses the shared async ``_dispatch`` body by
# building the argparse Namespace it dispatches on — so the Typer path executes
# the exact same (heavily tested) logic, including the mutating-command
# ``--yes`` confirmation flow and the single pool-disconnect/db-close finally.
# --------------------------------------------------------------------------- #

dialogs_app = typer.Typer(no_args_is_help=True, help="Telegram dialogs management")

# Nested depth-2 group: ``dialogs queue`` mounted via add_typer; the frozen
# ``dialogs queue <action>`` paths are the fragile Wave-4 invariant.
dialogs_queue_app = typer.Typer(
    no_args_is_help=True,
    help="Inspect and manage the Telegram command queue (reactions, sends, forwards, ...)",
)
dialogs_app.add_typer(dialogs_queue_app, name="queue")


def _run_dialogs(ctx: typer.Context, dialogs_action: str, **ns_kwargs) -> None:
    """Build the argparse Namespace a dialogs action dispatches on, then run it.

    Centralises the apply_startup → Namespace → ``_dispatch`` bridge so each leaf
    stays a thin type-hinted signature. ``ns_kwargs`` carries exactly the
    attributes the matching ``_dispatch`` branch reads off ``args``.
    """
    apply_startup(ctx)
    ns = argparse.Namespace(
        config=ctx.obj.config,
        dialogs_action=dialogs_action,
        **ns_kwargs,
    )
    run_async(_dispatch(ns))


@dialogs_app.command("list")
def dialogs_list(
    ctx: typer.Context,
    phone: str | None = typer.Option(None, "--phone", help="Account phone (default: primary account)"),
) -> None:
    """List all dialogs for an account."""
    _run_dialogs(ctx, "list", phone=phone)


@dialogs_app.command("refresh")
def dialogs_refresh(
    ctx: typer.Context,
    phone: str | None = typer.Option(None, "--phone", help="Account phone (default: primary account)"),
) -> None:
    """Refresh dialog cache from Telegram."""
    _run_dialogs(ctx, "refresh", phone=phone)


@dialogs_app.command("resolve", context_settings=_NEG_ID_POSITIONAL)
def dialogs_resolve(
    ctx: typer.Context,
    identifier: str = typer.Argument(..., help="Identifier to resolve"),
    phone: str | None = typer.Option(None, "--phone", help="Account phone (default: primary account)"),
) -> None:
    """Resolve @username, t.me link, or numeric ID."""
    _run_dialogs(ctx, "resolve", identifier=identifier, phone=phone)


@dialogs_app.command("leave", context_settings=_NEG_ID_POSITIONAL)
def dialogs_leave(
    ctx: typer.Context,
    dialog_ids: list[str] = typer.Argument(..., help="Dialog IDs to leave (space- or comma-separated)"),
    phone: str | None = typer.Option(None, "--phone", help="Account phone (default: primary account)"),
    yes: bool = typer.Option(False, "--yes", "-y", help="Skip confirmation prompt"),
) -> None:
    """Leave dialogs by ID."""
    _run_dialogs(ctx, "leave", dialog_ids=dialog_ids, phone=phone, yes=yes)


@dialogs_app.command("delete", context_settings=_NEG_ID_POSITIONAL)
def dialogs_delete(
    ctx: typer.Context,
    dialog_ids: list[str] = typer.Argument(..., help="Dialog IDs to delete (space- or comma-separated)"),
    phone: str | None = typer.Option(None, "--phone", help="Account phone (default: primary account)"),
    yes: bool = typer.Option(False, "--yes", "-y", help="Skip confirmation prompt"),
) -> None:
    """Permanently delete dialogs by ID (DeleteChannel/DeleteChat)."""
    _run_dialogs(ctx, "delete", dialog_ids=dialog_ids, phone=phone, yes=yes)


@dialogs_app.command("join", context_settings=_NEG_ID_POSITIONAL)
def dialogs_join(
    ctx: typer.Context,
    target: str = typer.Argument(..., help="@username, t.me link, or invite link"),
    phone: str | None = typer.Option(None, "--phone", help="Account phone (default: primary account)"),
    yes: bool = typer.Option(False, "--yes", "-y", help="Skip confirmation prompt"),
    force: bool = typer.Option(
        False, "--force", help="Bypass the account's join limit (2 joins in 24 h); the join is journaled"
    ),
    watch: float = typer.Option(
        DEFAULT_WATCH_SEC, "--watch", min=0,
        help="Seconds to watch the chat after the join for an anti-bot's challenge — the window ends "
             "at the challenge, then the account's standing in the chat is asked; the verdict is "
             "the last line (0 = no watch)",
    ),
    auto_press: bool = typer.Option(
        True, "--auto-press/--no-auto-press",
        help="Press the challenge's inline callback button that looks like an anti-bot check, 2–5 s "
             "after the challenge arrived (auto-recognized, plus the label this chat was pressed "
             "with before); a challenge the press cannot answer is said on stderr, exit 1; "
             "--no-auto-press leaves the check to a human",
    ),
) -> None:
    """Join/subscribe to a channel or group; the last line is the verdict of the post-join check."""
    _run_dialogs(ctx, "join", target=target, phone=phone, yes=yes, force=force, watch=watch, auto_press=auto_press)


@dialogs_app.command("topics")
def dialogs_topics(
    ctx: typer.Context,
    channel_id: int = typer.Option(..., "--channel-id", help="Channel ID to fetch forum topics for"),
    phone: str | None = typer.Option(None, "--phone", help="Account phone (default: any available)"),
) -> None:
    """List forum topics for a channel."""
    _run_dialogs(ctx, "topics", channel_id=channel_id, phone=phone)


@dialogs_app.command("cache-clear")
def dialogs_cache_clear(
    ctx: typer.Context,
    phone: str | None = typer.Option(None, "--phone", help="Account phone (default: all accounts)"),
) -> None:
    """Clear in-memory and DB dialog cache."""
    _run_dialogs(ctx, "cache-clear", phone=phone)


@dialogs_app.command("cache-status")
def dialogs_cache_status(ctx: typer.Context) -> None:
    """Show dialog cache status (entries, age)."""
    _run_dialogs(ctx, "cache-status")


@dialogs_app.command("sent-list")
def dialogs_sent_list(
    ctx: typer.Context,
    chat: str | None = typer.Option(
        None,
        "--chat",
        help="Channel or group id, bare (e.g. 1900000107) or marked (-100…), or @username; "
        "a DM send has no chat id",
    ),
    phone: str | None = typer.Option(None, "--phone", help="Filter by sending account"),
    source: SentMessageSource | None = typer.Option(
        None, "--source", help="Sending feature, e.g. dialogs_send, pipeline_publish, photo_publish"
    ),
    date_from: str | None = typer.Option(None, "--date-from", help="Start date YYYY-MM-DD"),
    date_to: str | None = typer.Option(None, "--date-to", help="End date YYYY-MM-DD"),
    limit: int = typer.Option(200, "--limit", min=1, max=MAX_CLI_LIMIT, help="Max rows (newest first)"),
    output_format: SentListFormat = typer.Option(
        SentListFormat.table, "--format", help="Output format (default: table)"
    ),
) -> None:
    """List our sends with their t.me links — local store only, no Telegram requests."""
    date_from, date_to = resolve_date_bounds(date_from, date_to)
    _run_dialogs(
        ctx,
        "sent-list",
        chat=chat,
        phone=phone,
        source=source.value if source else None,
        date_from=date_from,
        date_to=date_to,
        limit=limit,
        output_format=output_format.value,
    )


@dialogs_app.command("join-status")
def dialogs_join_status(
    ctx: typer.Context,
    phone: str | None = typer.Option(None, "--phone", help="Filter by joining account"),
    limit: int = typer.Option(200, "--limit", min=1, max=MAX_CLI_LIMIT, help="Max account x chat pairs (newest first)"),
    output_format: JoinStatusFormat = typer.Option(
        JoinStatusFormat.table, "--format", help="Output format (default: table)"
    ),
    refresh: bool = typer.Option(
        False, "--refresh",
        help="Re-check each joined chat on Telegram (one channels.getParticipant per chat) and journal "
             "what changed",
    ),
) -> None:
    """Join journal: the latest event of each account x chat pair — local store only; --refresh re-checks
    the joined chats on Telegram."""
    _run_dialogs(
        ctx, "join-status", phone=phone, limit=limit, output_format=output_format.value, refresh=refresh
    )


@dialogs_app.command("send", context_settings=_NEG_ID_POSITIONAL)
def dialogs_send(
    ctx: typer.Context,
    recipient: str = typer.Argument(..., help="Recipient: @username, phone number, or numeric ID"),
    text: str = typer.Argument(..., help="Message text to send"),
    phone: str | None = typer.Option(None, "--phone", help="Account phone (default: primary account)"),
    silent: bool = typer.Option(False, "--silent", help="Send without a notification sound"),
    comment_to: int | None = typer.Option(
        None, "--comment-to", help="Comment on this channel post ID instead of sending a plain message"
    ),
    reply_to: int | None = typer.Option(
        None, "--reply-to", help="Reply to this message ID within the same chat"
    ),
    parse_mode: str | None = typer.Option(
        None, "--parse-mode", help="Text markup: plain, md or html (default: md)"
    ),
    yes: bool = typer.Option(False, "--yes", "-y", help="Skip confirmation prompt"),
) -> None:
    """Send a direct message to a user or chat."""
    _run_dialogs(
        ctx, "send", recipient=recipient, text=text, phone=phone, silent=silent,
        comment_to=comment_to, reply_to=reply_to, parse_mode=parse_mode, yes=yes,
    )


@dialogs_app.command("forward", context_settings=_NEG_ID_POSITIONAL)
def dialogs_forward(
    ctx: typer.Context,
    from_chat: str = typer.Argument(..., help="Source chat ID or @username"),
    to_chat: str = typer.Argument(..., help="Destination chat ID or @username"),
    message_ids: list[str] = typer.Argument(..., help="Message IDs to forward (space or comma-separated)"),
    phone: str | None = typer.Option(None, "--phone", help="Account phone (default: primary account)"),
    yes: bool = typer.Option(False, "--yes", "-y", help="Skip confirmation prompt"),
) -> None:
    """Forward messages between chats."""
    _run_dialogs(
        ctx, "forward", from_chat=from_chat, to_chat=to_chat, message_ids=message_ids, phone=phone, yes=yes
    )


@dialogs_app.command("edit-message", context_settings=_NEG_ID_POSITIONAL)
def dialogs_edit_message(
    ctx: typer.Context,
    chat_id: str = typer.Argument(..., help="Chat ID or @username"),
    message_id: int = typer.Argument(..., help="Message ID to edit"),
    text: str = typer.Argument(..., help="New message text"),
    phone: str | None = typer.Option(None, "--phone", help="Account phone (default: primary account)"),
    yes: bool = typer.Option(False, "--yes", "-y", help="Skip confirmation prompt"),
) -> None:
    """Edit a sent message."""
    _run_dialogs(ctx, "edit-message", chat_id=chat_id, message_id=message_id, text=text, phone=phone, yes=yes)


@dialogs_app.command("edit-message-media", context_settings=_NEG_ID_POSITIONAL)
def dialogs_edit_message_media(
    ctx: typer.Context,
    chat_id: str = typer.Argument(..., help="Chat ID or @username"),
    message_id: int = typer.Argument(..., help="Message ID to replace the media of"),
    file: str = typer.Argument(..., help="Path to the replacement media file on this machine"),
    text: str | None = typer.Option(
        None, "--text", help="New caption (omit to keep the current caption and formatting)"
    ),
    parse_mode: str | None = typer.Option(None, "--parse-mode", help="Caption format for --text: md | html | plain"),
    phone: str | None = typer.Option(None, "--phone", help="Account phone (default: primary account)"),
    yes: bool = typer.Option(False, "--yes", "-y", help="Skip confirmation prompt"),
) -> None:
    """Replace the media attachment of a sent message (no repost, metrics kept)."""
    file = caller_path(file)  # caller-relative, pre-chdir (#1959)
    _run_dialogs(
        ctx, "edit-message-media", chat_id=chat_id, message_id=message_id, file=file,
        text=text, parse_mode=parse_mode, phone=phone, yes=yes,
    )


@dialogs_app.command("draft-save", context_settings=_NEG_ID_POSITIONAL)
def dialogs_draft_save(
    ctx: typer.Context,
    chat_id: str = typer.Argument(..., help="Chat ID or @username"),
    text: str = typer.Argument(..., help="Draft text (markup per --parse-mode)"),
    parse_mode: str | None = typer.Option(
        None, "--parse-mode", help="md | html | plain (default: plain; html is the only way to get underline)"
    ),
    reply_to: int | None = typer.Option(None, "--reply-to", help="Message ID the draft replies to"),
    no_webpage: bool = typer.Option(False, "--no-webpage", help="Disable link preview in the draft"),
    phone: str | None = typer.Option(None, "--phone", help="Account phone (default: primary account)"),
) -> None:
    """Save a message draft (optionally formatted) to a chat's input box."""
    _run_dialogs(
        ctx, "draft-save", chat_id=chat_id, text=text, parse_mode=parse_mode,
        reply_to=reply_to, no_webpage=no_webpage, phone=phone,
    )


@dialogs_app.command("draft-list")
def dialogs_draft_list(
    ctx: typer.Context,
    phone: str | None = typer.Option(None, "--phone", help="Account phone (default: primary account)"),
    output_format: DraftListFormat = typer.Option(
        DraftListFormat.text, "--format", help="Output format (default: text)"
    ),
) -> None:
    """List all drafts for the account (formatted drafts include message_html)."""
    _run_dialogs(ctx, "draft-list", phone=phone, format=output_format.value)


@dialogs_app.command("delete-message", context_settings=_NEG_ID_POSITIONAL)
def dialogs_delete_message(
    ctx: typer.Context,
    chat_id: str = typer.Argument(..., help="Chat ID or @username"),
    message_ids: list[str] = typer.Argument(..., help="Message IDs to delete (space or comma-separated)"),
    phone: str | None = typer.Option(None, "--phone", help="Account phone (default: primary account)"),
    yes: bool = typer.Option(False, "--yes", "-y", help="Skip confirmation prompt"),
) -> None:
    """Delete messages from a chat."""
    _run_dialogs(ctx, "delete-message", chat_id=chat_id, message_ids=message_ids, phone=phone, yes=yes)


@dialogs_app.command("create-channel")
def dialogs_create_channel(
    ctx: typer.Context,
    title: str = typer.Option(..., "--title", help="Channel title"),
    phone: str | None = typer.Option(None, "--phone", help="Account phone (default: primary account)"),
    about: str = typer.Option("", "--about", help="Channel description"),
    username: str = typer.Option("", "--username", help="Public username (leave empty for private)"),
) -> None:
    """Create a new Telegram broadcast channel."""
    _run_dialogs(ctx, "create-channel", title=title, phone=phone, about=about, username=username)


@dialogs_app.command("create-group")
def dialogs_create_group(
    ctx: typer.Context,
    title: str = typer.Option(..., "--title", help="Group title"),
    phone: str | None = typer.Option(None, "--phone", help="Account phone (default: primary account)"),
    about: str = typer.Option("", "--about", help="Group description"),
) -> None:
    """Create a new Telegram group."""
    _run_dialogs(ctx, "create-group", title=title, phone=phone, about=about)


@dialogs_app.command("pin-message", context_settings=_NEG_ID_POSITIONAL)
def dialogs_pin_message(
    ctx: typer.Context,
    chat_id: str = typer.Argument(..., help="Chat ID or @username"),
    message_id: int = typer.Argument(..., help="Message ID to pin"),
    phone: str | None = typer.Option(None, "--phone", help="Account phone (default: primary account)"),
    notify: bool = typer.Option(False, "--notify", help="Notify members about pinned message"),
    yes: bool = typer.Option(False, "--yes", "-y", help="Skip confirmation prompt"),
) -> None:
    """Pin a message in a chat."""
    _run_dialogs(ctx, "pin-message", chat_id=chat_id, message_id=message_id, phone=phone, notify=notify, yes=yes)


@dialogs_app.command("react", context_settings=_NEG_ID_POSITIONAL)
def dialogs_react(
    ctx: typer.Context,
    chat_id: str = typer.Argument(..., help="Chat ID or @username"),
    message_id: int = typer.Argument(..., help="Message ID to react on"),
    emoji: str | None = typer.Argument(None, help="Reaction emoji to set; required unless --clear is used"),
    clear: bool = typer.Option(False, "--clear", help="Remove your reaction from the message"),
    phone: str | None = typer.Option(None, "--phone", help="Account phone (default: primary account)"),
    yes: bool = typer.Option(False, "--yes", "-y", help="Skip confirmation prompt"),
) -> None:
    """Set or clear your reaction on a message."""
    _run_dialogs(ctx, "react", chat_id=chat_id, message_id=message_id, emoji=emoji, clear=clear, phone=phone, yes=yes)


@dialogs_app.command("press", context_settings=_NEG_ID_POSITIONAL)
def dialogs_press(
    ctx: typer.Context,
    chat_id: str = typer.Argument(..., help="Chat ID or @username"),
    message_id: int = typer.Argument(..., help="Message ID carrying the inline button"),
    text: str = typer.Option(
        "", "--text",
        help="Substring (case-insensitive) of the callback button's text; only inline callback "
             "buttons are pressed. By default the press auto-recognizes an anti-bot check's "
             "button (built-in needles plus the label this chat was pressed with before); "
             "an explicit text matches by itself alone",
    ),
    phone: str | None = typer.Option(None, "--phone", help="Account phone (default: primary account)"),
    yes: bool = typer.Option(False, "--yes", "-y", help="Skip confirmation prompt"),
) -> None:
    """Press an inline callback button of a message (e.g. an anti-bot's check).

    A challenge that still waits for its press is journaled `pressed`, as the automatic
    press of a join journals it: `dialogs join-status --refresh` then closes the pair
    `clean`, and the pressed label is recognized at the chat's next join. Exit 1 when no
    button matched (the offered buttons are named) or the journal row was not written.
    """
    _run_dialogs(ctx, "press", chat_id=chat_id, message_id=message_id, text=text, phone=phone, yes=yes)


@dialogs_app.command("unpin-message", context_settings=_NEG_ID_POSITIONAL)
def dialogs_unpin_message(
    ctx: typer.Context,
    chat_id: str = typer.Argument(..., help="Chat ID or @username"),
    message_id: int | None = typer.Option(None, "--message-id", help="Message ID to unpin (omit to unpin all)"),
    phone: str | None = typer.Option(None, "--phone", help="Account phone (default: primary account)"),
    yes: bool = typer.Option(False, "--yes", "-y", help="Skip confirmation prompt"),
) -> None:
    """Unpin a message in a chat."""
    _run_dialogs(ctx, "unpin-message", chat_id=chat_id, message_id=message_id, phone=phone, yes=yes)


@dialogs_app.command("download-media", context_settings=_NEG_ID_POSITIONAL)
def dialogs_download_media(
    ctx: typer.Context,
    chat_id: str = typer.Argument(..., help="Chat ID or @username"),
    message_id: int = typer.Argument(..., help="Message ID containing media"),
    phone: str | None = typer.Option(None, "--phone", help="Account phone (default: primary account)"),
    output_dir: str = typer.Option(".", "--output-dir", help="Directory to save file (default: current dir)"),
) -> None:
    """Download media from a message.

    Exit 0 prints the saved path; a message that is missing or carries no
    media exits 1 with the reason on stderr.
    """
    output_dir = caller_path(output_dir)  # caller-relative, pre-chdir (#1959)
    _run_dialogs(ctx, "download-media", chat_id=chat_id, message_id=message_id, phone=phone, output_dir=output_dir)


@dialogs_app.command("transcribe", context_settings=_NEG_ID_POSITIONAL)
def dialogs_transcribe(
    ctx: typer.Context,
    chat_id: str = typer.Argument(..., help="Chat ID or @username"),
    message_id: int = typer.Argument(..., help="Message ID with the voice note / video note"),
    engine: str | None = typer.Option(
        None,
        "--engine",
        help="telegram (native Premium) | groq | openai | whisper (default: TELEGRAM_TRANSCRIBE_ENGINE or groq)",
    ),
    phone: str | None = typer.Option(
        None, "--phone", help="Account phone (default: primary; telegram engine: premium lease)"
    ),
) -> None:
    """Transcribe a voice note or video note into text (cached in the DB).

    Exit 0 prints the transcript. A message with no voice or video note, an
    engine that is unknown or not configured, no Premium account for the
    telegram engine, or a transcript Telegram still holds as pending exits 1
    with the reason on stderr.
    """
    _run_dialogs(ctx, "transcribe", chat_id=chat_id, message_id=message_id, engine=engine, phone=phone)


@dialogs_app.command("read", context_settings=_NEG_ID_POSITIONAL)
def dialogs_read(
    ctx: typer.Context,
    chat_id: str = typer.Argument(
        ..., help="Chat ID or @username; a stored channel's pk names that channel (#2359)"
    ),
    phone: str | None = typer.Option(None, "--phone", help="Account phone (default: primary account)"),
    limit: int = typer.Option(50, "--limit", min=1, help="Max messages to fetch (default: 50)"),
    offset_id: int = typer.Option(0, "--offset-id", help="Fetch messages older than this message ID"),
    output_format: OutputFormat = typer.Option(OutputFormat.text, "--format", help="Output format (default: text)"),
) -> None:
    """Read live message history from a dialog (DM/group/channel), oldest first."""
    _run_dialogs(
        ctx, "read", chat_id=chat_id, phone=phone, limit=limit, offset_id=offset_id, format=output_format.value
    )


@dialogs_app.command("archive-history")
def dialogs_archive_history(
    ctx: typer.Context,
    phone: str | None = typer.Option(None, "--phone", help="Account phone (default: primary account)"),
    chat_id: str | None = typer.Option(None, "--chat-id", help="Backfill a single dialog by user ID"),
) -> None:
    """Backfill full DM history (both directions) into the local archive.

    Reads every personal dialog of the account page by page and stores both
    incoming and outgoing messages in the dm_messages table (no TTL).
    Resumable: every run continues from where the previous one stopped reading,
    per chat. Next to a running daemon it reads on the daemon's connection
    (#1868). Exits 1 when a dialog was not read to its end or the run stopped:
    the summary says `incomplete`; each reason is one line on stderr — one per
    dialog not read to its end, one for a run the snapshot or the history gate
    stopped — and a refusal or a pause names its retry deadline. The saved
    archive and cursors stay (#2058). `--chat-id` takes the user ID of a personal
    dialog of the account: a group or a channel it is in, or an id absent from
    its dialog list, is an invalid request — nothing is read, the reason is one
    line on stderr, exit 1 (#2162).
    """
    _run_dialogs(ctx, "archive-history", phone=phone, chat_id=chat_id)


@dialogs_app.command("export-history", context_settings=_NEG_ID_POSITIONAL)
def dialogs_export_history(
    ctx: typer.Context,
    chat_ids: str = typer.Argument(..., help="Chat ID(s)/@username/t.me link — several separated by comma"),
    output: str = typer.Option(..., "--output", "-o", help="Output JSON file path"),
    phone: str | None = typer.Option(None, "--phone", help="Account phone (default: primary account)"),
    limit: int | None = typer.Option(None, "--limit", min=1, help="Max messages per chat (default: full history)"),
    offset_date: str | None = typer.Option(
        None, "--offset-date", help="Only messages before this ISO date (YYYY-MM-DD[THH:MM:SS])"
    ),
    topic_id: int | None = typer.Option(
        None, "--topic-id", help="Export one forum topic of the chat by its id (1 = General), not the chat"
    ),
    resume: bool = typer.Option(
        True, "--resume/--no-resume",
        help="Skip chats already exported with a --limit and an --offset-date that cover this run "
        "(default: resume)",
    ),
) -> None:
    """Export live chat history to a structured JSON file (read-only).

    Walks each chat newest→oldest in pages of up to 100 messages through the
    shared read_history action — each sized to what --limit still needs — and
    writes {"chats": {...}} keyed by dialog id.

    The output file doubles as resume state: a chat the file holds, read with
    a --limit and an --offset-date that cover this run, is skipped without a
    request; one read under a smaller limit, under an earlier --offset-date or
    to nothing is read again. --no-resume reads every listed chat again and
    replaces its entry — the other chats of the file stay. A chat that yields
    nothing is reported as empty, not as exported.
    Next to a running daemon it reads on the daemon's connection (#1868);
    otherwise it connects the account itself.

    --topic-id exports one forum topic of each chat instead (#2284): the
    topic's own thread, page by page, written under {"topics": {<dialog id>:
    {<topic id>: ...}}} and resumed by that pair — one topic never stands in
    for another, nor for the chat. A topic that is not there, deleted, or a
    chat that is no forum is an error (exit 1): nothing is exported for it.
    """
    output = caller_path(output)  # caller-relative, pre-chdir (#1959); the resume state lives there too
    _run_dialogs(
        ctx, "export-history", chat_ids=chat_ids, output=output, phone=phone,
        limit=limit, offset_date=offset_date, resume=resume, topic_id=topic_id,
    )


@dialogs_app.command("participants", context_settings=_NEG_ID_POSITIONAL)
def dialogs_participants(
    ctx: typer.Context,
    chat_id: str = typer.Argument(..., help="Chat ID or @username"),
    phone: str | None = typer.Option(None, "--phone", help="Account phone (default: primary account)"),
    limit: int = typer.Option(200, "--limit", min=1, help="Max participants to fetch (default: 200)"),
    search: str = typer.Option("", "--search", help="Search query to filter participants"),
) -> None:
    """List participants of a channel/group."""
    _run_dialogs(ctx, "participants", chat_id=chat_id, phone=phone, limit=limit, search=search)


@dialogs_app.command("edit-admin", context_settings=_NEG_ID_POSITIONAL)
def dialogs_edit_admin(
    ctx: typer.Context,
    chat_id: str = typer.Argument(..., help="Chat ID or @username"),
    user_id: str = typer.Argument(..., help="User ID or @username to change admin rights for"),
    phone: str | None = typer.Option(None, "--phone", help="Account phone (default: primary account)"),
    title: str | None = typer.Option(None, "--title", help="Custom admin title"),
    is_admin: bool = typer.Option(
        True, "--is-admin/--no-admin", help="Promote to admin with every right (default) / demote"
    ),
    rights: str | None = typer.Option(
        None,
        "--rights",
        help="Explicit grant instead of the toggle: comma-separated rights (change_info, post_messages, "
        "edit_messages, delete_messages, ban_users, invite_users, pin_messages, add_admins, "
        "manage_call, anonymous; '-' for '_' is fine). Every right not named is switched off and "
        "the rights Telegram recorded are read back. A broadcast channel this account created alone",
    ),
    yes: bool = typer.Option(False, "--yes", "-y", help="Skip confirmation prompt"),
) -> None:
    """Promote or demote a user as admin, or grant an explicit set of rights (--rights)."""
    _run_dialogs(
        ctx, "edit-admin", chat_id=chat_id, user_id=user_id, phone=phone,
        title=title, is_admin=is_admin, rights=_explicit_rights(rights, is_admin=is_admin), yes=yes,
    )


@dialogs_app.command("edit-permissions", context_settings=_NEG_ID_POSITIONAL)
def dialogs_edit_permissions(
    ctx: typer.Context,
    chat_id: str = typer.Argument(..., help="Chat ID or @username"),
    user_id: str = typer.Argument(..., help="User ID or @username"),
    phone: str | None = typer.Option(None, "--phone", help="Account phone (default: primary account)"),
    until_date: str | None = typer.Option(
        None, "--until-date", help="Restriction end date (ISO format, e.g. 2025-12-31)"
    ),
    send_messages: str | None = typer.Option(
        None, "--send-messages", help="Allow sending messages (true/false, yes/no, 1/0, on/off; case-insensitive)"
    ),
    send_media: str | None = typer.Option(
        None, "--send-media", help="Allow sending media (true/false, yes/no, 1/0, on/off; case-insensitive)"
    ),
    yes: bool = typer.Option(False, "--yes", "-y", help="Skip confirmation prompt"),
) -> None:
    """Restrict or unrestrict a user in a group."""
    _run_dialogs(
        ctx, "edit-permissions", chat_id=chat_id, user_id=user_id, phone=phone,
        until_date=until_date,
        send_messages=_parse_permission_bool(send_messages, "--send-messages"),
        send_media=_parse_permission_bool(send_media, "--send-media"),
        yes=yes,
    )


@dialogs_app.command("kick", context_settings=_NEG_ID_POSITIONAL)
def dialogs_kick(
    ctx: typer.Context,
    chat_id: str = typer.Argument(..., help="Chat ID or @username"),
    user_id: str = typer.Argument(..., help="User ID or @username to kick"),
    phone: str | None = typer.Option(None, "--phone", help="Account phone (default: primary account)"),
    yes: bool = typer.Option(False, "--yes", "-y", help="Skip confirmation prompt"),
) -> None:
    """Kick a participant from a chat."""
    _run_dialogs(ctx, "kick", chat_id=chat_id, user_id=user_id, phone=phone, yes=yes)


@dialogs_app.command("add-member", context_settings=_NEG_ID_POSITIONAL)
def dialogs_add_member(
    ctx: typer.Context,
    chat_id: str = typer.Argument(..., help="Chat ID or @username"),
    user_id: str = typer.Argument(..., help="User ID or @username to add"),
    phone: str | None = typer.Option(None, "--phone", help="Account phone (default: primary account)"),
    yes: bool = typer.Option(False, "--yes", "-y", help="Skip confirmation prompt"),
) -> None:
    """Add a user or a bot to a group or a channel (the account needs the right to add members)."""
    _run_dialogs(ctx, "add-member", chat_id=chat_id, user_id=user_id, phone=phone, yes=yes)


@dialogs_app.command("export-invite", context_settings=_NEG_ID_POSITIONAL)
def dialogs_export_invite(
    ctx: typer.Context,
    chat_id: str = typer.Argument(..., help="Chat ID or @username"),
    phone: str | None = typer.Option(None, "--phone", help="Account phone (default: primary account)"),
    title: str | None = typer.Option(None, "--title", help="Name of the link"),
    expire_date: str | None = typer.Option(
        None,
        "--expire-date",
        help="When the link stops working: an ISO datetime, e.g. 2026-12-31T12:00+03:00 (a naive one is UTC)",
    ),
    usage_limit: int | None = typer.Option(
        None,
        "--usage-limit",
        help="How many accounts can join through the link (an integer in 1…2147483647)",
    ),
) -> None:
    """Export a new invite link of a group or channel. Every run exports a new link."""
    moment, limit = _invite_limits(expire_date, usage_limit)
    _run_dialogs(
        ctx, "export-invite", chat_id=chat_id, phone=phone, title=title,
        expire_date=moment, usage_limit=limit,
    )


@dialogs_app.command("broadcast-stats", context_settings=_NEG_ID_POSITIONAL)
def dialogs_broadcast_stats(
    ctx: typer.Context,
    chat_id: str = typer.Argument(..., help="Channel ID or @username"),
    phone: str | None = typer.Option(None, "--phone", help="Account phone (default: primary account)"),
) -> None:
    """Get broadcast statistics for a channel."""
    _run_dialogs(ctx, "broadcast-stats", chat_id=chat_id, phone=phone)


@dialogs_app.command("archive", context_settings=_NEG_ID_POSITIONAL)
def dialogs_archive(
    ctx: typer.Context,
    chat_id: str = typer.Argument(..., help="Chat ID or @username"),
    phone: str | None = typer.Option(None, "--phone", help="Account phone (default: primary account)"),
) -> None:
    """Archive a dialog (move to archive folder)."""
    _run_dialogs(ctx, "archive", chat_id=chat_id, phone=phone)


@dialogs_app.command("unarchive", context_settings=_NEG_ID_POSITIONAL)
def dialogs_unarchive(
    ctx: typer.Context,
    chat_id: str = typer.Argument(..., help="Chat ID or @username"),
    phone: str | None = typer.Option(None, "--phone", help="Account phone (default: primary account)"),
) -> None:
    """Unarchive a dialog (move to main folder)."""
    _run_dialogs(ctx, "unarchive", chat_id=chat_id, phone=phone)


@dialogs_app.command("mark-read", context_settings=_NEG_ID_POSITIONAL)
def dialogs_mark_read(
    ctx: typer.Context,
    chat_id: str = typer.Argument(..., help="Chat ID or @username"),
    phone: str | None = typer.Option(None, "--phone", help="Account phone (default: primary account)"),
    max_id: int | None = typer.Option(None, "--max-id", help="Mark messages up to this ID as read (default: all)"),
) -> None:
    """Mark messages as read in a chat."""
    _run_dialogs(ctx, "mark-read", chat_id=chat_id, phone=phone, max_id=max_id)


# ---- nested: dialogs queue <action> --------------------------------------- #


def _run_dialogs_queue(ctx: typer.Context, queue_action: str, **ns_kwargs) -> None:
    """Bridge for the nested ``dialogs queue`` group — sets ``dialogs_action=queue``."""
    apply_startup(ctx)
    ns = argparse.Namespace(
        config=ctx.obj.config, dialogs_action="queue", queue_action=queue_action, **ns_kwargs
    )
    run_async(_dispatch(ns))


@dialogs_queue_app.command("status")
def dialogs_queue_status(
    ctx: typer.Context,
    command_type: str | None = typer.Option(None, "--command-type", help="Filter by command type, e.g. dialogs.react"),
    phone: str | None = typer.Option(None, "--phone", help="Filter by account phone"),
    limit: int = typer.Option(20, "--limit", min=1, help="Recent entries to show (1-100)"),
) -> None:
    """Show pending/running queue status."""
    _run_dialogs_queue(ctx, "status", command_type=command_type, phone=phone, limit=limit)


@dialogs_queue_app.command("cancel")
def dialogs_queue_cancel(
    ctx: typer.Context,
    command_id: int = typer.Argument(..., help="Command id from queue status"),
    yes: bool = typer.Option(False, "--yes", "-y", help="Skip confirmation prompt"),
) -> None:
    """Cancel a pending queue command by id."""
    _run_dialogs_queue(ctx, "cancel", command_id=command_id, yes=yes)


@dialogs_queue_app.command("clear-pending")
def dialogs_queue_clear_pending(
    ctx: typer.Context,
    command_type: str | None = typer.Option(None, "--command-type", help="Filter by command type, e.g. dialogs.react"),
    phone: str | None = typer.Option(None, "--phone", help="Filter by account phone"),
    yes: bool = typer.Option(False, "--yes", "-y", help="Skip confirmation prompt"),
) -> None:
    """Bulk-cancel pending queue commands (optionally filtered)."""
    _run_dialogs_queue(ctx, "clear-pending", command_type=command_type, phone=phone, yes=yes)

