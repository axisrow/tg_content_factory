from __future__ import annotations

import argparse
import asyncio
import csv
import io

from tg_agent.cli import runtime
from tg_agent.cli.commands.common import cli_error, positive_count, resolve_channel, warn_truncated_page
from tg_agent.parsers import bare_channel_id
from tg_agent.search.engine import (
    CHANNEL_SCOPED_SEARCH_MODES,
    DATE_BOUNDED_SEARCH_MODES,
    SEMANTIC_SEARCH_MODES,
    TELEGRAM_SEARCH_MODES,
    SearchEngine,
)
from tg_agent.services.embedding_service import EmbeddingProviderError, EmbeddingService, EmbeddingsNotConfiguredError
from tg_agent.utils.errors import error_text
from tg_agent.utils.json import safe_json_dumps
from tg_agent.utils.text_safety import csv_safe_cell

#: The two ways an embedding cannot be made — the provider cannot be built
#: (nothing is sent), or the built provider failed the request. Neither is a
#: crash: the reason on stderr, exit 1 (#2322).
_EMBEDDING_REFUSALS = (EmbeddingsNotConfiguredError, EmbeddingProviderError)


def _format_search_result_line(msg) -> str:
    """One rendered search hit; prefer @username/title over the bare numeric id.

    Premium global search returns messages whose channels are usually NOT in the
    accounts' dialogs — a bare numeric id cannot be re-resolved by `channel add`,
    while a username/title can.
    """
    if msg.channel_username:
        channel_label = f"@{msg.channel_username} ({msg.channel_id})"
    elif msg.channel_title:
        channel_label = f"{msg.channel_title} ({msg.channel_id})"
    else:
        channel_label = f"Channel {msg.channel_id}"
    return f"[{msg.date}] {channel_label}: {(msg.text or '')[:200]}"


def _search_envelope(result) -> dict:
    """Per-query JSON envelope for a SearchResult.

    Same field set as ``messages read`` plus the channel labels the search hit
    already carries (``@username``/title) — the digest workflow needs the source
    attribution without a second lookup. A consumer with --limit N must see
    has_more/total (silent truncation = #1350 class) and error, not a bare []
    that reads as "nothing found".

    A hit's ``id`` is the Telegram message id (#2320) — the value ``messages
    read`` and the live outputs carry, the one ``dialogs delete-message``
    takes — with ``message_id`` beside it; the store row's primary key is
    ``row_id`` (``None`` for a hit the store did not keep). ``media_type``
    (#2361) is the stored media class — ``photo``, ``video``, ``document``
    … ; ``None`` for a text post — so a photo post and a text post no longer
    render alike.
    """
    return {
        "query": result.query,
        "total": result.total,
        "has_more": result.has_more,
        "error": result.error,
        "flood_wait": (result.flood_wait.wait_seconds if result.flood_wait else None),
        "messages": [
            {
                "id": msg.message_id,
                "channel_id": msg.channel_id,
                "message_id": msg.message_id,
                "date": msg.date,
                "text": msg.text,
                "channel_username": msg.channel_username,
                "channel_title": msg.channel_title,
                "views": msg.views,
                "forwards": msg.forwards,
                "row_id": msg.id,
                "media_type": msg.media_type,
            }
            for msg in result.messages
        ],
    }


def _print_search_result(result, fmt: str) -> None:
    """Render a SearchResult as text (default), json, or csv.

    In json and csv a hit's ``id`` is the Telegram message id and ``row_id``
    the store key (#2320), as ``messages read`` prints them; ``media_type``
    (#2361) is the stored media class, the last field.
    """
    if fmt == "json":
        print(safe_json_dumps(_search_envelope(result), indent=2))
        return
    if fmt == "csv":
        buf = io.StringIO()
        writer = csv.writer(buf)
        writer.writerow(
            ["id", "channel_id", "message_id", "date", "text",
             "channel_username", "channel_title", "views", "forwards", "row_id", "media_type"]
        )
        for msg in result.messages:
            writer.writerow([
                msg.message_id, msg.channel_id, msg.message_id,
                str(msg.date) if msg.date else "",
                csv_safe_cell(msg.text or ""),
                csv_safe_cell(msg.channel_username or ""),
                csv_safe_cell(msg.channel_title or ""),
                msg.views, msg.forwards,
                msg.id,
                msg.media_type or "",
            ])
        print(buf.getvalue(), end="")
        return
    total_display = f"{result.total}+" if result.has_more else str(result.total)
    print(f"Found {total_display} results for '{result.query}':\n")
    for msg in result.messages:
        print(_format_search_result_line(msg))
        print("---")


async def _run_search_query(
    engine: SearchEngine,
    *,
    query: str,
    limit: int,
    mode: str,
    channel_id: int | None,
    min_length: int | None,
    max_length: int | None,
    fts: bool,
    include_filtered: bool,
    date_from: str | None,
    date_to: str | None,
):
    """Dispatch one query to the SearchEngine method for *mode*."""
    if mode == "telegram":
        return await engine.search_telegram(query, limit=limit, date_from=date_from, date_to=date_to)
    if mode == "my_chats":
        return await engine.search_my_chats(query, limit=limit)
    if mode == "channel":
        return await engine.search_in_channel(channel_id, query, limit=limit)
    if mode == "semantic":
        return await engine.search_semantic(
            query,
            channel_id=channel_id,
            limit=limit,
            date_from=date_from,
            date_to=date_to,
            min_length=min_length,
            max_length=max_length,
            include_filtered=include_filtered,
        )
    if mode == "hybrid":
        return await engine.search_hybrid(
            query,
            channel_id=channel_id,
            limit=limit,
            date_from=date_from,
            date_to=date_to,
            min_length=min_length,
            max_length=max_length,
            is_fts=fts,
            include_filtered=include_filtered,
        )
    return await engine.search_local(
        query,
        channel_id=channel_id,
        limit=limit,
        date_from=date_from,
        date_to=date_to,
        min_length=min_length,
        max_length=max_length,
        is_fts=fts,
        include_filtered=include_filtered,
    )


async def _require_embeddings_provider(db, config) -> EmbeddingService:
    """The embedding service with its client built — the service a caller then uses.

    "No embeddings provider" is the state of every project that never ran
    ``settings semantic``: the client cannot be built, and building it sends
    nothing. Asked first, so a mode that needs an embedding — a query to embed,
    messages to index — is refused (``search_impl``'s arm) before an index is
    reset and before anything is embedded or indexed (#2322).
    """
    service = EmbeddingService(db, config)
    await service.require_provider()
    return service


async def search_impl(
    config_path: str,
    *,
    query: str | list[str] = "",
    limit: int = 20,
    mode: str = "local",
    channel_id: int | None = None,
    min_length: int | None = None,
    max_length: int | None = None,
    fts: bool = False,
    include_filtered: bool = False,
    date_from: str | None = None,
    date_to: str | None = None,
    output_format: str = "text",
    index_now: bool = False,
    reset_index: bool = False,
    purge_cache: bool = False,
) -> None:
    """Search messages across the configured *mode*, or run an index/purge side task.

    Shared async body for both CLI entry points — the argparse ``run`` wrapper
    below and the Typer ``search`` command (``tg_agent/cli/typer_commands.py``).
    Driven through the single async-bridge ``run_async`` by its callers, so
    there is no local ``asyncio.run`` in the migrated path.

    Batch mode: *query* as a list runs every keyword against the same shared
    filters and prints one JSON object ``{"queries": [envelope, ...]}``
    (JSON output only).

    A request this body refuses before it searches — an unsupported date
    window, ``--channel-id`` where nothing reads it, no connected account, a
    missing query, a batch in another format — is a failed command (#2240):
    the reason on stderr, exit 1, nothing on stdout. A search that ran and
    found nothing is an answer: exit 0.
    """
    if mode == "tg":  # SearchMode.tg alias (#1753) — normalize before any dispatch
        mode = "telegram"
    limit = positive_count(limit, "--limit")
    # A bound below 1 builds ``LENGTH(m.text) <= 0`` — every message filtered
    # out, an empty answer with exit 0 (#2446). Refused before the store opens,
    # on the argparse adapter path as on direct callers; the Typer option's
    # ``min=1`` refuses earlier still, at the parse.
    if max_length is not None:
        max_length = positive_count(max_length, "--max-length")
    if channel_id is not None:
        if channel_id == 0:
            # An id of 0 names no peer: left in, it fell through the
            # repository's ``if channel_id`` as falsy and the "selection"
            # answered every channel (#2321 review).
            cli_error("Invalid --channel-id: 0 names no channel.")
        # The store keeps ``channels.channel_id`` bare-positive; the marked
        # ``-100<bare>`` spelling names the same channel (#2374). One place for
        # every mode: the repository's ``m.channel_id = ?`` and the live
        # ``PeerChannel`` lookup both take the bare id.
        channel_id = bare_channel_id(channel_id)
        # The option is never taken and dropped (#2374). The DB modes and the
        # channel mode read it; a live search of all of Telegram or of the
        # account's own dialogs does not, and neither does a side task — refused
        # here, before the store is opened and a Premium quota is spent.
        if mode not in CHANNEL_SCOPED_SEARCH_MODES:
            supported = ", ".join(sorted(CHANNEL_SCOPED_SEARCH_MODES))
            cli_error(
                f"--channel-id is only supported with modes: {supported} (got '{mode}'). "
                "A live search of one channel is --mode channel."
            )
        if purge_cache or index_now:
            task = "--purge-cache" if purge_cache else "--index-now"
            cli_error(f"--channel-id is not read with {task}: it scopes a search alone.")
    config, db = await runtime.init_db(config_path)

    if purge_cache:
        try:
            if isinstance(query, list) or not query:
                cli_error("--purge-cache requires a single query (the search text to purge).")
            deleted = await db.repos.messages.delete_premium_search_results(query)
            print(f"Purged {deleted} cached message(s) from live search for '{query}'.")
        finally:
            await db.close()
        return

    # Date windows: DB modes filter in SQL; --mode telegram filters the live
    # output client-side (#1750 — the premium search RPC has no server-side
    # date bounds). Other live modes have no window — refused here, before any
    # pool is built.
    if (date_from or date_to) and mode not in DATE_BOUNDED_SEARCH_MODES:
        supported = ", ".join(sorted(DATE_BOUNDED_SEARCH_MODES))
        await db.close()
        cli_error(f"--date-from/--date-to are only supported with modes: {supported} (got '{mode}').")

    pool = None
    if mode in TELEGRAM_SEARCH_MODES:
        _, pool = await runtime.init_pool(config, db)
        if not pool.clients:
            await pool.disconnect_all()
            await db.close()
            cli_error(runtime.NO_ACCOUNTS_HINT)

    try:
        if index_now:
            # Before --reset-index: a project with no provider keeps the index
            # it already has (#2322).
            embeddings = await _require_embeddings_provider(db, config)
            if reset_index:
                await db.repos.messages.reset_embeddings_index()
            indexed = await embeddings.index_pending_messages()
            print(f"Indexed {indexed} messages for semantic search.")
            return

        queries = [query] if isinstance(query, str) else list(query)
        queries = [q for q in queries if q]
        if not queries:
            cli_error("Search query is required unless --index-now is used.")

        # semantic/hybrid embed the query before they read the store: refused
        # here while no provider can be built, before the engine is asked.
        if mode in SEMANTIC_SEARCH_MODES:
            await _require_embeddings_provider(db, config)
        if mode == "channel" and channel_id is not None:
            # A number naming a stored channel row — its pk, or its channel id
            # in either spelling — is that channel (#2359): the live search
            # reads the row's channel, the one ``messages read <pk> --live``
            # addresses (#2249), never a bare id Telegram looks up as a user.
            stored = resolve_channel(await db.get_channels(), str(channel_id))
            if stored is not None:
                channel_id = stored.channel_id

        engine = SearchEngine(db, pool, config=config)

        async def run_one(q: str):
            return await _run_search_query(
                engine,
                query=q,
                limit=limit,
                mode=mode,
                channel_id=channel_id,
                min_length=min_length,
                max_length=max_length,
                fts=fts,
                include_filtered=include_filtered,
                date_from=date_from,
                date_to=date_to,
            )

        if len(queries) == 1:
            result = await run_one(queries[0])
            if result.error and output_format != "json":
                # A failed live read is not "Found 0 results" (#1927): the reason
                # goes to stderr with a non-zero exit. JSON still prints its
                # envelope (error/flood_wait fields) and then fails.
                cli_error(result.error)
            _print_search_result(result, output_format)
            if output_format == "csv" and result.has_more:
                # A CSV grid has no envelope for `has_more` (#2345): the cut is
                # one stderr line, as the text mode's `N+` says it on stdout.
                warn_truncated_page(limit=limit, shown=len(result.messages), bound=result.total)
            if result.error:
                cli_error(result.error)
            return

        # Batch: one JSON object of per-query envelopes — the digest sweep needs
        # total/has_more/error per keyword without one CLI call per keyword.
        if output_format != "json":
            cli_error("Batch search (multiple queries) requires --format json.")
        envelopes = [_search_envelope(await run_one(q)) for q in queries]
        print(safe_json_dumps({"queries": envelopes}, indent=2))
        failed = sum(1 for envelope in envelopes if envelope["error"])
        if failed:
            cli_error(f"{failed} of {len(envelopes)} queries failed; see the error field of each envelope.")
    except _EMBEDDING_REFUSALS as exc:
        # No embeddings provider can be built — the state of every project that
        # never ran `settings semantic` — or the built one failed the request it
        # was asked: the reason on stderr, exit 1, never the SDK's traceback (#2322).
        cli_error(error_text(exc))
    finally:
        if pool:
            await pool.disconnect_all()
        await db.close()


def run(args: argparse.Namespace) -> None:
    asyncio.run(
        search_impl(
            args.config,
            query=getattr(args, "query", "") or "",
            limit=getattr(args, "limit", 20),
            mode=getattr(args, "mode", "local"),
            channel_id=getattr(args, "channel_id", None),
            min_length=getattr(args, "min_length", None),
            max_length=getattr(args, "max_length", None),
            fts=getattr(args, "fts", False),
            include_filtered=getattr(args, "all", False),
            date_from=getattr(args, "date_from", None),
            date_to=getattr(args, "date_to", None),
            output_format=getattr(args, "output_format", "text"),
            index_now=getattr(args, "index_now", False),
            reset_index=getattr(args, "reset_index", False),
            purge_cache=getattr(args, "purge_cache", False),
        )
    )
