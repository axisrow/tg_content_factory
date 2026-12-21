from __future__ import annotations

from datetime import datetime, timedelta, timezone

from tg_agent.database import Database
from tg_agent.database.bundles import SearchBundle
from tg_agent.models import SearchParams, SearchResult
from tg_agent.search.local_search import LocalSearch
from tg_agent.search.persistence import SearchPersistence
from tg_agent.search.telegram_search import TelegramSearch
from tg_agent.services.embedding_service import EmbeddingService
from tg_agent.telegram.client_pool import ClientPool
from tg_agent.utils.datetime import normalize_utc, parse_date_bound, parse_datetime_bound

#: Search modes backed by the local SQLite store — the only modes that accept
#: ``date_from``/``date_to`` windows (no Telegram round-trip).
DB_SEARCH_MODES = frozenset({"local", "semantic", "hybrid"})
#: The modes that read ``channel_id``: the DB modes and the live search of one
#: channel. ``telegram`` searches all of Telegram and ``my_chats`` the account's
#: own dialogs — a scope no channel narrows (#2374).
CHANNEL_SCOPED_SEARCH_MODES = DB_SEARCH_MODES | {"channel"}
#: Search modes that need a live ClientPool (Telegram round-trip). ``telegram``
#: also accepts date bounds since #1750 — as a client-side window filter, not
#: server-side bounds (the premium search RPC has no date parameters).
TELEGRAM_SEARCH_MODES = frozenset({"telegram", "my_chats", "channel"})
#: Modes that accept ``--date-from``/``--date-to`` (DB windows + live telegram filter).
DATE_BOUNDED_SEARCH_MODES = DB_SEARCH_MODES | {"telegram"}
#: Modes that embed the query through an embeddings provider before they read
#: the store — refused while no provider can be built (#2322).
SEMANTIC_SEARCH_MODES = frozenset({"semantic", "hybrid"})


def _live_date_bounds(
    date_from: str | None, date_to: str | None
) -> tuple[datetime | None, datetime | None]:
    """Parse search date bounds into aware-UTC datetimes for the live filter.

    Mirrors the DB-mode semantics (#1593): a date-only ``date_to`` is inclusive
    (whole last day), a full ISO datetime keeps exact precision normalized to
    UTC. Raises ValueError on anything neither — callers above the CLI already
    validated, so garbage here is a programming error, not a user input case.
    """

    def bound(value: str | None, *, end_inclusive: bool) -> datetime | None:
        if not value:
            return None
        try:
            day = parse_date_bound(value)
        except ValueError:
            return normalize_utc(parse_datetime_bound(value))
        if end_inclusive:
            day += timedelta(days=1)
        return datetime(day.year, day.month, day.day, tzinfo=timezone.utc)

    return bound(date_from, end_inclusive=False), bound(date_to, end_inclusive=True)

_SEMANTIC_UNAVAILABLE = (
    "Семантический поиск недоступен: не установлен numpy и не загружено расширение "
    "sqlite-vec. Используйте «Локальная база» или установите зависимости."
)


class SearchEngine:
    """Facade for local and Telegram-based search strategies."""

    def __init__(
        self,
        search: SearchBundle | Database,
        pool: ClientPool | None = None,
        *,
        config=None,
    ):
        if isinstance(search, Database):
            search = SearchBundle.from_database(search)
        fetch_channel_meta = getattr(pool, "fetch_channel_meta", None) if pool else None
        self._search_bundle = search
        embedding_service = EmbeddingService(search, config=config)
        self._local = LocalSearch(search, embedding_service=embedding_service)
        self._telegram = TelegramSearch(
            pool,
            SearchPersistence(search, fetch_channel_meta),
        )

    @property
    def semantic_available(self) -> bool:
        """Return True if any semantic backend (vec or numpy) is available."""
        return self._search_bundle.vec_available or self._search_bundle.numpy_available

    async def has_semantic_index(self) -> bool:
        """Return True only if semantic search is usable AND embeddings have actually been indexed.

        ``semantic_available`` is True whenever numpy/sqlite-vec is importable (numpy is a base
        dependency), so it cannot distinguish "could do semantic search" from "should do semantic
        search". Hybrid/semantic retrieval embeds the query via an external embedding provider
        *before* it ever looks at the index, so gating only on ``semantic_available`` would send
        every pipeline generation query to an external embedding API on deployments that configured
        only LLM generation and never opted into semantic indexing. Requiring at least one indexed
        embedding keeps semantic retrieval working once the user indexes, while never making an
        external embedding call on a never-indexed deployment.
        """
        if not self.semantic_available:
            return False
        return await self._search_bundle.messages.count_embeddings() > 0

    def invalidate_numpy_index(self) -> None:
        """Invalidate the cached numpy semantic index after new embeddings are indexed."""
        self._local.invalidate_numpy_index()

    async def search_local(
        self,
        query: str,
        channel_id: int | None = None,
        date_from: str | None = None,
        date_to: str | None = None,
        limit: int = 50,
        offset: int = 0,
        is_fts: bool = False,
        min_length: int | None = None,
        max_length: int | None = None,
        include_filtered: bool = False,
    ) -> SearchResult:
        return await self._local.search(
            SearchParams(
                query=query,
                channel_id=channel_id,
                date_from=date_from,
                date_to=date_to,
                limit=limit,
                offset=offset,
                is_fts=is_fts,
                min_length=min_length,
                max_length=max_length,
                include_filtered=include_filtered,
            )
        )

    async def check_search_quota(self, query: str = "") -> dict | None:
        return await self._telegram.check_search_quota(query)

    async def search_semantic(
        self,
        query: str,
        channel_id: int | None = None,
        date_from: str | None = None,
        date_to: str | None = None,
        limit: int = 50,
        offset: int = 0,
        min_length: int | None = None,
        max_length: int | None = None,
        include_filtered: bool = False,
    ) -> SearchResult:
        if not self.semantic_available:
            return SearchResult(messages=[], total=0, query=query, error=_SEMANTIC_UNAVAILABLE)
        return await self._local.search_semantic(
            query=query,
            channel_id=channel_id,
            date_from=date_from,
            date_to=date_to,
            limit=limit,
            offset=offset,
            min_length=min_length,
            max_length=max_length,
            include_filtered=include_filtered,
        )

    async def search_hybrid(
        self,
        query: str,
        channel_id: int | None = None,
        date_from: str | None = None,
        date_to: str | None = None,
        limit: int = 50,
        offset: int = 0,
        is_fts: bool = False,
        min_length: int | None = None,
        max_length: int | None = None,
        include_filtered: bool = False,
    ) -> SearchResult:
        if not self.semantic_available:
            return SearchResult(messages=[], total=0, query=query, error=_SEMANTIC_UNAVAILABLE)
        return await self._local.search_hybrid(
            query=query,
            channel_id=channel_id,
            date_from=date_from,
            date_to=date_to,
            limit=limit,
            offset=offset,
            is_fts=is_fts,
            min_length=min_length,
            max_length=max_length,
            include_filtered=include_filtered,
        )

    async def search_telegram(
        self,
        query: str,
        limit: int = 50,
        date_from: str | None = None,
        date_to: str | None = None,
    ) -> SearchResult:
        min_date, max_date = _live_date_bounds(date_from, date_to)
        return await self._telegram.search_telegram(query, limit, min_date=min_date, max_date=max_date)

    async def search_my_chats(self, query: str, limit: int = 50) -> SearchResult:
        return await self._telegram.search_my_chats(query, limit)

    async def search_in_channel(
        self,
        channel_id: int | None,
        query: str,
        limit: int = 50,
    ) -> SearchResult:
        return await self._telegram.search_in_channel(channel_id, query, limit)
