from __future__ import annotations

import asyncio
import inspect
import logging
import time
from collections.abc import Awaitable, Callable
from contextlib import asynccontextmanager
from datetime import datetime, timezone

from telethon_floodgate import FloodWaitInfo, HandledFloodWaitError, run_with_flood_wait

from tg_agent.models import Channel, Message, SearchResult
from tg_agent.search.persistence import SearchPersistence
from tg_agent.search.transformers import TelegramMessageTransformer
from tg_agent.telegram.backends import adapt_transport_session
from tg_agent.telegram.client_pool import ClientPool, StatsClientAvailability
from tg_agent.telegram.collector_resolve import _transient_miss, _username_owner_mismatch
from tg_agent.telegram.flood_scope import OWN_DIALOGS_FAMILIES
from tg_agent.utils.datetime import normalize_utc
from tg_agent.utils.errors import error_text
from tg_agent.utils.safe_logging import elapsed_ms, mask_phone, query_log_fields

logger = logging.getLogger(__name__)
PREMIUM_SEARCH_RPC_TIMEOUT_SEC = 60.0

def _timeout_error(stage: str) -> str:
    return (
        f"Telegram Premium search timed out after {PREMIUM_SEARCH_RPC_TIMEOUT_SEC:.0f}s "
        f"(stage={stage}). Попробуйте позже или используйте другой режим поиска."
    )


class TelegramSearch:
    def __init__(self, pool: ClientPool | None, persistence: SearchPersistence):
        self._pool = pool
        self._persistence = persistence
        # channel_id → the account that resolved it in this search. The lease
        # pool hands consecutive picks to different accounts, and a closed
        # channel is read by its members alone (#2290).
        self._channel_phones: dict[int, str] = {}

    @staticmethod
    async def _collect_search_messages(
        session,
        entity,
        *,
        query: str,
        limit: int,
        operation: str,
    ) -> tuple[list[Message], dict[int, Channel]]:
        """Collect and transform messages for the live search variants.

        A hit is cached whatever its chat is, but only the hit of a channel or
        a group proposes a channel row (#2362): the chat of a private chat is a
        user, and a user id filed as a ``channels`` row became a pending — and
        then an approved, collectible — "channel" with no type.
        """
        collected: list[Message] = []
        seen: dict[int, Channel] = {}
        async for msg in session.stream_messages(entity, search=query, limit=limit):
            converted = TelegramMessageTransformer.convert_telethon_message(msg)
            if converted is None:
                logger.debug(
                    "Skipping message in %s: id=%s has no chat context",
                    operation,
                    getattr(msg, "id", None),
                )
                continue
            collected.append(converted)
            channel_type = TelegramMessageTransformer.chat_channel_type(getattr(msg, "chat", None))
            if channel_type is not None and converted.channel_id not in seen:
                seen[converted.channel_id] = Channel(
                    channel_id=converted.channel_id,
                    title=converted.channel_title,
                    username=converted.channel_username,
                    channel_type=channel_type,
                )
        return collected, seen

    @staticmethod
    def _error_result(query: str, error: str, flood_wait=None) -> SearchResult:
        """Build an empty SearchResult carrying an error (and optional flood wait)."""
        return SearchResult(messages=[], total=0, query=query, error=error, flood_wait=flood_wait)

    @staticmethod
    def _own_account_unavailable_result(
        query: str, phone: str | None, availability: StatsClientAvailability | None
    ) -> SearchResult:
        """The own-dialogs search stopped on its own account (#2071).

        A pause that keeps that account from reading is named with its
        deadline; another account's dialogs are never read in its place.
        """
        if phone is None:
            return TelegramSearch._error_result(query, "Нет доступных Telegram-аккаунтов. Проверьте подключение.")
        info = None
        reason = f"аккаунт {phone} недоступен"
        until = availability.next_available_at_utc if availability is not None else None
        if availability is not None and availability.state == "all_flooded" and until is not None:
            sources = availability.accounts[0][2] if availability.accounts else ""
            reason = f"аккаунт {phone} в паузе до {until.isoformat()} ({sources})"
            info = FloodWaitInfo(
                operation="search_my_chats",
                phone=phone,
                wait_seconds=max(1, int(availability.retry_after_sec or 0)),
                next_available_at_utc=until,
                source="local",
                detail=f"Поиск по личным чатам не выполнен: {reason}.",
            )
        return SearchResult(
            messages=[],
            total=0,
            query=query,
            error=(
                f"Поиск по личным чатам не выполнен: {reason}. "
                "Другой аккаунт не подставляется — у него другие чаты."
            ),
            flood_wait=info,
        )

    @asynccontextmanager
    async def _leased_session(self, result):
        """Adapt a leased (session, phone) and always release the client on exit."""
        assert self._pool is not None  # a lease exists only with a pool
        session, phone = result
        session = adapt_transport_session(session, disconnect_on_close=False, phone=phone, pool=self._pool)
        try:
            # No dialog-list read before a search (#2000): a search resolves its
            # targets by username or link, which the session store answers.
            yield session, phone
        finally:
            await self._pool.release_client(phone)

    @asynccontextmanager
    async def _acquire_search_client(self, query: str, *, prefer: str | None = None):
        """Yield an adapted (session, phone) for a live search, or an error SearchResult.

        Handles the shared prelude (no pool / no available client / transport
        adaptation) and always releases the client on exit. ``prefer`` is the
        account asked first while it is free (#2290). Consumers must check
        ``isinstance(acquired, SearchResult)`` to detect the error path before
        using the tuple.
        """
        if not self._pool:
            yield self._error_result(query, "Нет подключённых Telegram-аккаунтов.")
            return

        result = await self._pool.get_available_client(prefer=prefer)
        if result is None:
            yield self._error_result(query, "Нет доступных Telegram-аккаунтов. Проверьте подключение.")
            return

        async with self._leased_session(result) as lease:
            yield lease

    @asynccontextmanager
    async def _acquire_own_account_client(self, query: str):
        """Yield the default account's (session, phone) for a read of its own dialogs.

        Those dialogs belong to one account: a result from another account is
        a different scope, not a fallback (#2071). The pick is therefore pinned
        to the default account and judged by what this read needs — ``history``
        alone, since it resolves nothing — so a FloodWait on username lookups
        leaves it searchable. When the account itself cannot read, the caller
        gets its pause as an error SearchResult.
        """
        if not self._pool:
            yield self._error_result(query, "Нет подключённых Telegram-аккаунтов.")
            return
        phone = await self._pool.get_default_phone()
        result = None
        availability = None
        if phone is not None:
            result = await self._pool.get_available_client(
                exclude_phones=set(self._pool.clients) - {phone},
                block_families=OWN_DIALOGS_FAMILIES,
            )
            if result is None:
                availability = await self._pool.get_stats_availability(
                    block_families=OWN_DIALOGS_FAMILIES, phones={phone}
                )
        if result is None:
            yield self._own_account_unavailable_result(query, phone, availability)
            return

        async with self._leased_session(result) as lease:
            yield lease

    async def _load_search_quota_with_flood_handling(
        self,
        session,
        phone: str,
        *,
        query: str,
        operation: str,
    ) -> dict | None:
        try:
            return await run_with_flood_wait(
                self._check_search_quota_with_client(session, query),
                operation=operation,
                phone=mask_phone(phone),
                pool=None,
                logger_=logger,
                timeout=PREMIUM_SEARCH_RPC_TIMEOUT_SEC,
            )
        except HandledFloodWaitError:
            raise
        except asyncio.TimeoutError:
            raise
        except Exception as exc:
            logger.debug("checkSearchPostsFlood unavailable: %s", exc)
            return None

    async def check_search_quota(self, query: str = "") -> dict | None:
        if not self._pool:
            return None

        result = await self._pool.get_premium_client()
        if result is None:
            return None

        session, phone = result
        session = adapt_transport_session(session, disconnect_on_close=False, phone=phone, pool=self._pool)
        try:
            return await self._load_search_quota_with_flood_handling(
                session,
                phone,
                query=query,
                operation="check_search_quota",
            )
        except HandledFloodWaitError as exc:
            reporter: Callable[[str, int], Awaitable[None]] | None = getattr(
                self._pool, "report_premium_flood", None
            )
            if callable(reporter):
                await reporter(phone, exc.info.wait_seconds)
            logger.debug("checkSearchPostsFlood flood-waited for %s: %s", mask_phone(phone), exc.info.detail)
            return None
        except asyncio.TimeoutError:
            fields = query_log_fields(query)
            logger.warning(
                "premium_search_quota timeout stage=quota phone=%s timeout_sec=%.0f "
                "query_hash=%s query_len=%d",
                mask_phone(phone),
                PREMIUM_SEARCH_RPC_TIMEOUT_SEC,
                fields["query_hash"],
                fields["query_len"],
            )
            return None
        finally:
            await self._pool.release_client(phone)

    async def _check_search_quota_with_client(self, session, query: str = "") -> dict | None:
        quota_response = await session.lookup_search_posts_flood(query)
        return {
            "total_daily": getattr(quota_response, "total_daily", None),
            "remains": getattr(quota_response, "remains", None),
            "wait_till": getattr(quota_response, "wait_till", None),
            "query_is_free": getattr(quota_response, "query_is_free", False),
            "stars_amount": getattr(quota_response, "stars_amount", None),
        }

    async def _get_premium_unavailability_reason(self) -> str:
        if not self._pool:
            return "Нет подключённых Telegram-аккаунтов."

        reason_getter = getattr(self._pool, "get_premium_unavailability_reason", None)
        if not callable(reason_getter):
            return "Нет аккаунтов с Telegram Premium. Добавьте Premium-аккаунт в настройках."

        try:
            reason = reason_getter()
            if inspect.isawaitable(reason):
                reason = await reason
        except Exception as exc:
            logger.warning("Failed to resolve premium unavailability reason: %s", exc)
            return "Нет аккаунтов с Telegram Premium. Добавьте Premium-аккаунт в настройках."

        if isinstance(reason, str) and reason:
            return reason
        return "Нет аккаунтов с Telegram Premium. Добавьте Premium-аккаунт в настройках."

    async def search_telegram(
        self,
        query: str,
        limit: int = 50,
        min_date: datetime | None = None,
        max_date: datetime | None = None,
    ) -> SearchResult:
        """Premium global search, windowed to ``min_date <= date < max_date`` (#1750).

        The server-side RPC (``channels.searchPosts``) carries no date bounds
        (schema layer 225), so the window is a client-side post-filter over the
        relevance-ordered server output: it makes the result set well-defined,
        it does NOT make coverage exhaustive — older posts the server never
        returned stay invisible.
        """
        search_started_at = time.monotonic()
        fields = query_log_fields(query)
        logger.info(
            "premium_search start mode=telegram limit=%d window=%s..%s query_hash=%s query_len=%d",
            limit,
            min_date.isoformat() if min_date else "-",
            max_date.isoformat() if max_date else "-",
            fields["query_hash"],
            fields["query_len"],
        )
        if not self._pool:
            logger.warning(
                "premium_search unavailable reason=no_pool limit=%d query_hash=%s",
                limit,
                fields["query_hash"],
            )
            return SearchResult(
                messages=[],
                total=0,
                query=query,
                error="Нет подключённых Telegram-аккаунтов.",
            )

        result = await self._pool.get_premium_client()
        if result is None:
            reason = await self._get_premium_unavailability_reason()
            logger.warning(
                "premium_search unavailable reason=no_premium_client detail=%s limit=%d "
                "query_hash=%s query_len=%d",
                reason,
                limit,
                fields["query_hash"],
                fields["query_len"],
            )
            return SearchResult(messages=[], total=0, query=query, error=reason)

        session, phone = result
        session = adapt_transport_session(session, disconnect_on_close=False, phone=phone, pool=self._pool)
        masked_phone = mask_phone(phone)
        logger.info(
            "premium_search acquired phone=%s limit=%d query_hash=%s",
            masked_phone,
            limit,
            fields["query_hash"],
        )
        try:
            quota_started_at = time.monotonic()
            try:
                quota = await self._load_search_quota_with_flood_handling(
                    session,
                    phone,
                    query=query,
                    operation="search_telegram_check_quota",
                )
            except asyncio.TimeoutError:
                logger.warning(
                    "premium_search timeout stage=quota phone=%s elapsed_ms=%d timeout_sec=%.0f "
                    "limit=%d query_hash=%s query_len=%d",
                    masked_phone,
                    elapsed_ms(quota_started_at),
                    PREMIUM_SEARCH_RPC_TIMEOUT_SEC,
                    limit,
                    fields["query_hash"],
                    fields["query_len"],
                )
                return SearchResult(
                    messages=[],
                    total=0,
                    query=query,
                    error=_timeout_error("quota"),
                )
            logger.info(
                "premium_search quota_ok phone=%s elapsed_ms=%d remains=%s query_is_free=%s "
                "query_hash=%s",
                masked_phone,
                elapsed_ms(quota_started_at),
                quota.get("remains") if quota else None,
                quota.get("query_is_free") if quota else None,
                fields["query_hash"],
            )
            if quota and quota.get("remains") == 0 and not quota.get("query_is_free"):
                logger.warning(
                    "premium_search quota_exhausted phone=%s elapsed_ms=%d query_hash=%s",
                    masked_phone,
                    elapsed_ms(search_started_at),
                    fields["query_hash"],
                )
                return SearchResult(
                    messages=[],
                    total=0,
                    query=query,
                    error=(
                        "Лимит Premium-поиска исчерпан на сегодня. "
                        "Попробуйте позже или используйте другой режим поиска."
                    ),
                )

            rpc_started_at = time.monotonic()
            messages, seen_channels = await run_with_flood_wait(
                self._search_posts_global(session, query, limit, min_date=min_date, max_date=max_date),
                operation="search_telegram",
                phone=masked_phone,
                pool=None,
                logger_=logger,
                timeout=PREMIUM_SEARCH_RPC_TIMEOUT_SEC,
            )
            logger.info(
                "premium_search telegram_rpc_ok phone=%s elapsed_ms=%d raw_messages=%d "
                "channels=%d query_hash=%s",
                masked_phone,
                elapsed_ms(rpc_started_at),
                len(messages),
                len(seen_channels),
                fields["query_hash"],
            )
            clearer = getattr(self._pool, "clear_premium_flood", None)
            if callable(clearer):
                result = clearer(phone)
                if inspect.isawaitable(result):
                    await result
            messages = await self._persistence.cache_search_results(seen_channels, messages, phone, query)
            logger.info(
                "premium_search success phone=%s elapsed_ms=%d total=%d query_hash=%s",
                masked_phone,
                elapsed_ms(search_started_at),
                len(messages),
                fields["query_hash"],
            )
            return SearchResult(messages=messages, total=len(messages), query=query)
        except asyncio.TimeoutError:
            logger.warning(
                "premium_search timeout stage=telegram_rpc phone=%s elapsed_ms=%d timeout_sec=%.0f "
                "limit=%d query_hash=%s query_len=%d",
                masked_phone,
                elapsed_ms(search_started_at),
                PREMIUM_SEARCH_RPC_TIMEOUT_SEC,
                limit,
                fields["query_hash"],
                fields["query_len"],
            )
            return SearchResult(
                messages=[],
                total=0,
                query=query,
                error=_timeout_error("telegram_rpc"),
            )
        except HandledFloodWaitError as exc:
            reporter: Callable[[str, int], Awaitable[None]] | None = getattr(
                self._pool, "report_premium_flood", None
            )
            if callable(reporter):
                await reporter(phone, exc.info.wait_seconds)
            logger.warning(
                "premium_search flood_wait phone=%s wait_seconds=%d operation=%s query_hash=%s",
                masked_phone,
                exc.info.wait_seconds,
                exc.info.operation,
                fields["query_hash"],
            )
            return SearchResult(
                messages=[],
                total=0,
                query=query,
                error=exc.info.detail,
                flood_wait=exc.info,
            )
        except Exception as exc:
            logger.exception(
                "premium_search error phone=%s elapsed_ms=%d query_hash=%s query_len=%d",
                masked_phone,
                elapsed_ms(search_started_at),
                fields["query_hash"],
                fields["query_len"],
            )
            return SearchResult(
                messages=[],
                total=0,
                query=query,
                error=f"Ошибка поиска в Telegram: {error_text(exc)}",
            )
        finally:
            await self._pool.release_client(phone)

    async def _search_posts_global(
        self,
        session,
        query: str,
        limit: int,
        *,
        min_date: datetime | None = None,
        max_date: datetime | None = None,
    ) -> tuple[list[Message], dict[int, Channel]]:
        from telethon.tl.types import InputPeerEmpty, PeerChannel
        from telethon.utils import get_input_peer

        messages: list[Message] = []
        seen_channels: dict[int, Channel] = {}
        filtered_out = 0

        offset_rate = 0
        offset_peer = InputPeerEmpty()
        offset_id = 0

        while len(messages) < limit:
            batch_limit = min(limit - len(messages), 100)
            search_response = await session.search_posts_batch(
                query,
                offset_rate=offset_rate,
                offset_peer=offset_peer,
                offset_id=offset_id,
                limit=batch_limit,
            )

            if not search_response.messages:
                break

            chats_map = {c.id: c for c in getattr(search_response, "chats", [])}
            users_map = {u.id: u for u in getattr(search_response, "users", [])}

            for msg in search_response.messages:
                if not isinstance(getattr(msg, "peer_id", None), PeerChannel):
                    continue
                # Client-side date window (#1750): the RPC has no date bounds,
                # so out-of-window hits are dropped here and pagination keeps
                # fetching until limit or server-side exhaustion. The server
                # output is relevance/recency-ordered, so pagination cannot
                # stop early — and coverage of the requested window stays
                # best-effort, never exhaustive.
                msg_date = normalize_utc(msg.date)
                if (min_date and (msg_date is None or msg_date < min_date)) or (
                    max_date and (msg_date is None or msg_date >= max_date)
                ):
                    filtered_out += 1
                    continue
                chat_id = msg.peer_id.channel_id

                chat = chats_map.get(chat_id)
                chat_title = getattr(chat, "title", None) if chat else None
                chat_username = getattr(chat, "username", None) if chat else None

                if chat_id not in seen_channels:
                    seen_channels[chat_id] = Channel(
                        channel_id=chat_id,
                        title=chat_title,
                        username=chat_username,
                        channel_type=TelegramMessageTransformer.chat_channel_type(chat),
                    )

                sender_identity = TelegramMessageTransformer.resolve_sender_identity(
                    msg,
                    chats_map,
                    users_map,
                )

                messages.append(
                    Message(
                        channel_id=chat_id,
                        message_id=msg.id,
                        sender_id=sender_identity.sender_id,
                        sender_name=sender_identity.sender_name,
                        sender_first_name=sender_identity.sender_first_name,
                        sender_last_name=sender_identity.sender_last_name,
                        sender_username=sender_identity.sender_username,
                        text=getattr(msg, "message", None),
                        media_type=TelegramMessageTransformer.media_type_from_message(msg),
                        date=(
                            msg.date.replace(tzinfo=timezone.utc)
                            if msg.date and msg.date.tzinfo is None
                            else msg.date
                        ),
                        channel_title=chat_title,
                        channel_username=chat_username,
                        **TelegramMessageTransformer.engagement_fields_from_message(msg),
                    )
                )

            next_rate = getattr(search_response, "next_rate", None)
            # next_rate set = the server still has results; page fullness is
            # not the exhaustion signal — limit is a maximum, so a short page
            # with next_rate must be continued (#2245). Only an unset
            # next_rate (or an unbuildable offset peer below) ends the loop.
            if not next_rate:
                break
            offset_rate = next_rate
            last_msg = search_response.messages[-1]
            offset_id = last_msg.id
            if isinstance(last_msg.peer_id, PeerChannel):
                last_chat = chats_map.get(last_msg.peer_id.channel_id)
                if last_chat:
                    offset_peer = get_input_peer(last_chat)
                else:
                    break
            else:
                break

        if filtered_out:
            logger.info(
                "premium_search window_filter query_hash=%s filtered_out=%d kept=%d",
                query_log_fields(query)["query_hash"],
                filtered_out,
                len(messages),
            )

        return messages, seen_channels

    async def search_my_chats(self, query: str, limit: int = 50) -> SearchResult:
        async with self._acquire_own_account_client(query) as acquired:
            if isinstance(acquired, SearchResult):
                return acquired
            session, phone = acquired

            try:
                messages, seen_channels = await run_with_flood_wait(
                    self._collect_search_messages(
                        session,
                        None,
                        query=query,
                        limit=limit,
                        operation="search_my_chats",
                    ),
                    operation="search_my_chats",
                    phone=phone,
                    pool=self._pool,
                    logger_=logger,
                    timeout=90.0,
                )

                messages = await self._persistence.cache_messages_and_channels(
                    seen_channels, messages, query=query
                )
                return SearchResult(messages=messages, total=len(messages), query=query)
            except HandledFloodWaitError as exc:
                return self._error_result(query, exc.info.detail, flood_wait=exc.info)
            except Exception as exc:
                logger.exception(
                    "Telegram my_chats search failed query_hash=%s",
                    query_log_fields(query)["query_hash"],
                )
                return self._error_result(query, f"Ошибка поиска в Telegram: {exc}")

    async def search_in_channel(
        self,
        channel_id: int | None,
        query: str,
        limit: int = 50,
    ) -> SearchResult:
        # Without a channel this reads the account's own dialogs — the scope of
        # search_my_chats, pinned to one account for the same reason (#2071).
        if channel_id is None:
            acquired_client = self._acquire_own_account_client(query)
        else:
            # The account that resolved this channel before goes first (#2290).
            acquired_client = self._acquire_search_client(query, prefer=self._channel_phones.get(channel_id))
        async with acquired_client as acquired:
            if isinstance(acquired, SearchResult):
                return acquired
            session, phone = acquired
            try:
                entity = None
                if channel_id:
                    from telethon.tl.types import PeerChannel

                    try:
                        # The pool's resolver: the dialog list is read only when
                        # the peer is a real miss, not before every search (#2000).
                        # No pool means _acquire_search_client yielded an error.
                        assert self._pool is not None
                        entity = await self._pool.resolve_entity_with_warm(
                            session,
                            phone,
                            PeerChannel(channel_id),
                            operation="search_in_channel_resolve_entity",
                            timeout=30.0,
                        )
                    except HandledFloodWaitError:
                        raise
                    except Exception as exc:
                        if (
                            isinstance(exc, (ValueError, TypeError))
                            and not _transient_miss(exc)
                            and self._channel_phones.get(channel_id) == phone
                        ):
                            # The account that read this channel before now misses it — its own
                            # definitive miss, not another account's (#1245), a transient failure
                            # or a refusal (#2150): forget it, the next query picks afresh.
                            del self._channel_phones[channel_id]
                        logger.debug(
                            "PeerChannel(%s) not in cache, trying username fallback",
                            channel_id,
                        )
                        ch_record = await self._persistence._search.channels.get_channel_by_channel_id(
                            channel_id
                        )
                        username = ch_record.username if ch_record else None
                        if username:
                            # _acquire_search_client yields an error result when the
                            # pool is missing, so a live client implies a live pool.
                            assert self._pool is not None
                            try:
                                entity = await self._pool.run_live_username_resolve(
                                    lambda: session.resolve_entity(username),
                                    operation="search_in_channel_resolve_username",
                                    phone=phone,
                                    username=str(username),
                                    logger_=logger,
                                    timeout=30.0,
                                )
                            except HandledFloodWaitError:
                                raise
                            except Exception as exc2:
                                logger.warning(
                                    "Cannot resolve channel %s (@%s): %s",
                                    channel_id,
                                    username,
                                    exc2,
                                )
                                return self._error_result(
                                    query, f"Не удалось найти канал {channel_id}: {exc2}"
                                )
                            # The fallback resolved something — but a vacated
                            # username belongs to whoever claimed it next
                            # (#1769's verification, one rule): searching it
                            # would return and cache that owner's posts under
                            # this channel's name (#2248).
                            mismatch = _username_owner_mismatch(entity, channel_id)
                            if mismatch:
                                return self._error_result(
                                    query,
                                    f"Канал {channel_id} недоступен: @{username} теперь "
                                    f"принадлежит {mismatch}. Обновите канал "
                                    "(channel refresh-meta) и повторите поиск.",
                                )
                        else:
                            return self._error_result(
                                query,
                                f"Не удалось найти канал {channel_id} (нет username для fallback)",
                            )

                    # A channel without a username is read by its members alone, so a later
                    # query of it starts on this account — the pick would otherwise rotate
                    # (#2290). One with a username is readable from any account and keeps
                    # the pool's round robin.
                    if not getattr(entity, "username", None):
                        self._channel_phones[channel_id] = phone

                messages, seen_channels = await run_with_flood_wait(
                    self._collect_search_messages(
                        session,
                        entity,
                        query=query,
                        limit=limit,
                        operation="search_in_channel",
                    ),
                    operation="search_in_channel",
                    phone=phone,
                    pool=self._pool,
                    logger_=logger,
                    timeout=90.0,
                )

                has_more = limit > 0 and len(messages) >= limit
                messages = await self._persistence.cache_messages_and_channels(
                    seen_channels, messages, query=query
                )
                return SearchResult(messages=messages, total=len(messages), has_more=has_more, query=query)
            except HandledFloodWaitError as exc:
                return self._error_result(query, exc.info.detail, flood_wait=exc.info)
            except Exception as exc:
                logger.exception(
                    "Telegram channel search failed channel_id=%s query_hash=%s",
                    channel_id,
                    query_log_fields(query)["query_hash"],
                )
                return self._error_result(query, f"Ошибка поиска в Telegram: {exc}")
