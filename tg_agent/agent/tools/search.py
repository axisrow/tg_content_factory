from __future__ import annotations

from typing import Annotated, Any

from claude_agent_sdk import tool
from mcp.types import ToolAnnotations

from tg_agent.agent.tools._categories import ToolCategory, ToolMeta
from tg_agent.agent.tools._formatters import format_channel_identity, format_sender_identity
from tg_agent.agent.tools._registry import (
    ToolInputError,
    _text_response,
    arg_str,
    require_confirmation,
    require_pool,
)

# Permission metadata for this module's tools (#245). Single source of
# truth: permissions.py derives TOOL_CATEGORIES / MODULE_GROUPS /
# PHONE_BINDED_TOOLS from these declarations; invariants in
# tests/test_tool_permissions_autoderive.py keep them in sync with the
# @tool() definitions.
TOOL_GROUPS: list[tuple[str, dict[str, ToolMeta]]] = [
    ("Поиск", {
        "search_messages": ToolMeta(ToolCategory.READ),
        "semantic_search": ToolMeta(ToolCategory.READ),
        "index_messages": ToolMeta(ToolCategory.WRITE),
        "search_telegram": ToolMeta(ToolCategory.READ),
        "search_my_chats": ToolMeta(ToolCategory.READ),
        "search_in_channel": ToolMeta(ToolCategory.READ),
        "search_hybrid": ToolMeta(ToolCategory.READ),
        "purge_search_cache": ToolMeta(ToolCategory.DELETE),
    }),
]

def register(db: Any, client_pool: Any, embedding_service: Any, **kwargs: Any) -> list[Any]:
    """Register search-related agent tools."""
    tools: list[Any] = []

    def _render_search_result(
        *,
        query: str,
        messages,
        total: int,
        empty_prefix: str,
        found_prefix: str,
        has_more: bool = False,
    ) -> str:
        if not messages:
            return f"{empty_prefix}: {query!r}"
        # total is a lower bound when has_more is set (#766) — show "N+".
        total_display = f"{total}+" if has_more else str(total)
        lines = [
            f"{found_prefix} {total_display} сообщений для '{query}'. "
            f"Показаны первые {len(messages)}:"
        ]
        for message in messages:
            preview = (message.text or "")[:300]
            channel = format_channel_identity(message)
            sender = format_sender_identity(message)
            # Заголовок форум-топика из кэша рядом с topic_id (#1552); без
            # заголовка в кэше — голый id, выдачу не роняем.
            topic = ""
            if message.topic_id is not None:
                title = f' "{message.topic_title}"' if message.topic_title else ""
                topic = f", topic={message.topic_id}{title}"
            lines.append(f"- [{channel}, date={message.date}, sender={sender}{topic}]: {preview}")
        return "\n".join(lines)

    # ------------------------------------------------------------------
    # search_messages
    # ------------------------------------------------------------------

    @tool(
        "search_messages",
        "Full-text search in collected messages stored in the local DB. "
        "channel_id is the Telegram numeric ID (from list_channels, not pk). "
        "Supports date_from/date_to (YYYY-MM-DD), min_length, max_length filters.",
        {
            "query": Annotated[str, "Поисковый запрос"],
            "limit": Annotated[int, "Максимальное количество результатов"],
            "channel_id": Annotated[int, "Числовой Telegram ID канала для фильтрации"],
            "date_from": Annotated[str, "Начало периода в формате YYYY-MM-DD"],
            "date_to": Annotated[str, "Конец периода в формате YYYY-MM-DD"],
            "min_length": Annotated[int, "Минимальная длина текста сообщения в символах"],
            "max_length": Annotated[int, "Максимальная длина текста сообщения в символах"],
        },
    )
    async def search_messages(args):
        query = args.get("query", "")
        limit = int(args.get("limit", 20))
        channel_id = args.get("channel_id")
        date_from = args.get("date_from")
        date_to = args.get("date_to")
        min_length = args.get("min_length")
        max_length = args.get("max_length")
        try:
            page = await db.search_messages(
                query=query,
                channel_id=int(channel_id) if channel_id else None,
                date_from=date_from,
                date_to=date_to,
                limit=limit,
                min_length=int(min_length) if min_length is not None else None,
                max_length=int(max_length) if max_length is not None else None,
            )
            text = _render_search_result(
                query=query,
                messages=page.messages,
                total=page.total,
                empty_prefix="Ничего не найдено по запросу",
                found_prefix="Найдено",
                has_more=page.has_more,
            )
        except Exception as e:
            text = f"Ошибка поиска сообщений: {e}"
        return _text_response(text)

    tools.append(search_messages)

    # ------------------------------------------------------------------
    # semantic_search
    # ------------------------------------------------------------------

    @tool(
        "semantic_search",
        "Search collected messages by semantic (embedding) similarity. "
        "Requires messages to be indexed first via index_messages, and an OpenAI/embedding API key configured.",
        {"query": Annotated[str, "Поисковый запрос"], "limit": Annotated[int, "Максимальное количество результатов"]},
    )
    async def semantic_search(args):
        query = args.get("query", "")
        limit = int(args.get("limit", 10))
        try:
            query_embedding = await embedding_service.embed_query(query)
            messages, total = await db.search_semantic_messages(query_embedding, limit=limit)
            text = _render_search_result(
                query=query,
                messages=messages,
                total=total,
                empty_prefix="Семантически похожие сообщения не найдены по запросу",
                found_prefix="Семантически найдено",
            )
        except Exception as e:
            text = f"Ошибка семантического поиска: {e}"
        return _text_response(text)

    tools.append(semantic_search)

    # ------------------------------------------------------------------
    # index_messages
    # ------------------------------------------------------------------

    @tool(
        "index_messages",
        "Create semantic embeddings for all not-yet-indexed messages in the DB. "
        "Required before semantic_search or search_hybrid work. Needs an embedding API key configured.",
        {},
    )
    async def index_messages(args):
        try:
            indexed = await embedding_service.index_pending_messages()
            if _engine_cache:
                _engine_cache[0].invalidate_numpy_index()
            text = f"Индексация завершена. Проиндексировано сообщений: {indexed}"
        except Exception as e:
            text = f"Ошибка индексации: {e}"
        return _text_response(text)

    tools.append(index_messages)

    # ------------------------------------------------------------------
    # Lazy SearchEngine — created once on first Telegram/hybrid search
    # ------------------------------------------------------------------

    _engine_cache: list[Any] = []

    def _get_engine() -> Any:
        if not _engine_cache:
            from tg_agent.search.engine import SearchEngine

            _engine_cache.append(SearchEngine(db, pool=client_pool, config=kwargs.get("config")))
        return _engine_cache[0]

    def _render_search_response(result: Any) -> str:
        """Render SearchResult into text, handling .error field."""
        if result.error:
            return f"Ошибка: {result.error}"
        return _render_search_result(
            query=result.query,
            messages=result.messages,
            total=result.total,
            empty_prefix="Ничего не найдено по запросу",
            found_prefix="Найдено",
            has_more=getattr(result, "has_more", False),
        )

    # ------------------------------------------------------------------
    # search_telegram  (Telegram Premium global search)
    # ------------------------------------------------------------------

    @tool(
        "search_telegram",
        "Search messages across all public Telegram channels via Telegram API. Requires a connected "
        "Premium account. Use for discovering content beyond collected channels. "
        "Supports date_from/date_to (YYYY-MM-DD) as a client-side window over the premium results (#1750).",
        {
            "query": Annotated[str, "Поисковый запрос"],
            "limit": Annotated[int, "Максимальное количество результатов"],
            "date_from": Annotated[str, "Начало периода в формате YYYY-MM-DD"],
            "date_to": Annotated[str, "Конец периода в формате YYYY-MM-DD"],
        },
    )
    async def search_telegram(args):
        pool_gate = require_pool(client_pool, "Telegram-поиск")
        if pool_gate:
            return pool_gate
        query = args.get("query", "")
        limit = int(args.get("limit", 50))
        try:
            result = await _get_engine().search_telegram(
                query,
                limit=limit,
                date_from=args.get("date_from"),
                date_to=args.get("date_to"),
            )
            text = _render_search_response(result)
        except Exception as e:
            text = f"Ошибка Telegram-поиска: {e}"
        return _text_response(text)

    tools.append(search_telegram)

    # ------------------------------------------------------------------
    # search_my_chats  (search across user's own dialogs)
    # ------------------------------------------------------------------

    @tool(
        "search_my_chats",
        "Search messages in your own Telegram dialogs (private chats, groups, saved messages) "
        "via Telegram API. Uses the primary connected account.",
        {"query": Annotated[str, "Поисковый запрос"], "limit": Annotated[int, "Максимальное количество результатов"]},
    )
    async def search_my_chats(args):
        pool_gate = require_pool(client_pool, "Поиск по личным чатам")
        if pool_gate:
            return pool_gate
        query = args.get("query", "")
        limit = int(args.get("limit", 50))
        try:
            result = await _get_engine().search_my_chats(query, limit=limit)
            text = _render_search_response(result)
        except Exception as e:
            text = f"Ошибка поиска по чатам: {e}"
        return _text_response(text)

    tools.append(search_my_chats)

    # ------------------------------------------------------------------
    # search_in_channel  (search within a specific channel via Telegram)
    # ------------------------------------------------------------------

    @tool(
        "search_in_channel",
        "Search messages within a specific channel via Telegram API. "
        "channel_id = Telegram numeric ID (from list_channels or search_dialogs). "
        "Searches live Telegram, not local DB.",
        {
            "channel_id": Annotated[int, "Числовой Telegram ID канала для фильтрации"],
            "query": Annotated[str, "Поисковый запрос"],
            "limit": Annotated[int, "Максимальное количество результатов"],
        },
    )
    async def search_in_channel(args):
        pool_gate = require_pool(client_pool, "Поиск в канале")
        if pool_gate:
            return pool_gate
        channel_id = args.get("channel_id")
        if not channel_id:
            return _text_response("Ошибка: channel_id обязателен.")
        query = args.get("query", "")
        limit = int(args.get("limit", 50))
        try:
            result = await _get_engine().search_in_channel(
                int(channel_id), query, limit=limit,
            )
            text = _render_search_response(result)
        except Exception as e:
            text = f"Ошибка поиска в канале: {e}"
        return _text_response(text)

    tools.append(search_in_channel)

    # ------------------------------------------------------------------
    # search_hybrid  (FTS + semantic combined, local DB)
    # ------------------------------------------------------------------

    @tool(
        "search_hybrid",
        "Hybrid search combining FTS and semantic similarity on collected local messages. "
        "Semantic part requires prior index_messages call. Supports same filters as search_messages.",
        {
            "query": Annotated[str, "Поисковый запрос"],
            "limit": Annotated[int, "Максимальное количество результатов"],
            "channel_id": Annotated[int, "Числовой Telegram ID канала для фильтрации"],
            "date_from": Annotated[str, "Начало периода в формате YYYY-MM-DD"],
            "date_to": Annotated[str, "Конец периода в формате YYYY-MM-DD"],
            "min_length": Annotated[int, "Минимальная длина текста сообщения в символах"],
            "max_length": Annotated[int, "Максимальная длина текста сообщения в символах"],
        },
    )
    async def search_hybrid(args):
        query = args.get("query", "")
        limit = int(args.get("limit", 20))
        channel_id = args.get("channel_id")
        date_from = args.get("date_from")
        date_to = args.get("date_to")
        min_length = args.get("min_length")
        max_length = args.get("max_length")
        try:
            result = await _get_engine().search_hybrid(
                query=query,
                channel_id=int(channel_id) if channel_id else None,
                date_from=date_from,
                date_to=date_to,
                limit=limit,
                min_length=int(min_length) if min_length is not None else None,
                max_length=int(max_length) if max_length is not None else None,
            )
            text = _render_search_response(result)
        except Exception as e:
            text = f"Ошибка гибридного поиска: {e}"
        return _text_response(text)

    tools.append(search_hybrid)

    # ------------------------------------------------------------------
    # purge_search_cache  (DELETE — live search cache by query)
    # ------------------------------------------------------------------

    @tool(
        "purge_search_cache",
        "⚠️ DANGEROUS: Delete messages cached by a live search (telegram, my_chats, channel) "
        "for a given query. Only search-marked rows are removed; collected user data is never "
        "touched. Requires confirm=true.",
        {
            "query": Annotated[str, "Поисковый запрос, кэш которого нужно очистить"],
            "confirm": Annotated[bool, "Установите true для подтверждения действия"],
        },
        annotations=ToolAnnotations(destructiveHint=True),
    )
    async def purge_search_cache(args):
        try:
            query = arg_str(args, "query", required=True)
        except ToolInputError as exc:
            return exc.to_response()
        gate = require_confirmation(f"очистит кэш поиска (telegram/my_chats/channel) по запросу '{query}'", args)
        if gate:
            return gate
        try:
            deleted = await db.repos.messages.delete_premium_search_results(query)
            return _text_response(f"Удалено из кэша поиска: {deleted} сообщений (запрос '{query}').")
        except Exception as e:
            return _text_response(f"Ошибка очистки кэша поиска: {e}")

    tools.append(purge_search_cache)

    return tools
