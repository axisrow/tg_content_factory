from __future__ import annotations

import logging
import time
from typing import TYPE_CHECKING

from tg_agent.database import Database
from tg_agent.database.bundles import ChannelBundle
from tg_agent.models import Channel
from tg_agent.services.channel_onboarding import (
    channel_from_resolved_info,
    channel_with_meta,
    enqueue_stats_for_new_channels,
    fetch_channel_meta,
    get_existing_channel,
)
from tg_agent.telegram.client_pool import ClientPool

if TYPE_CHECKING:
    from tg_agent.collection_queue import CollectionQueue

logger = logging.getLogger(__name__)


class ChannelService:
    def __init__(
        self,
        channels: ChannelBundle | Database,
        pool: ClientPool,
        queue: CollectionQueue | None,
    ):
        self._db: Database | None = channels if isinstance(channels, Database) else None
        if isinstance(channels, Database):
            channels = ChannelBundle.from_database(channels)
        self._channels = channels
        self._pool = pool
        self._queue = queue

    async def list_for_page(
        self, include_filtered: bool = True
    ) -> tuple[list[Channel], dict, dict]:
        channels = await self._channels.list_channels_with_counts(include_filtered=include_filtered)
        latest_stats, prev_subscriber_counts = await self._channels.get_latest_and_previous_stats()
        return channels, latest_stats, prev_subscriber_counts

    async def add_by_identifier(self, identifier: str) -> bool:
        info = await self._pool.resolve_channel(identifier.strip())
        if not info:
            return False
        existing = await get_existing_channel(self._channels, int(info["channel_id"]))
        meta = await fetch_channel_meta(self._pool, int(info["channel_id"]), info.get("channel_type"))
        channel = channel_from_resolved_info(info, meta)
        await self._channels.add_channel(channel)
        if existing is None and channel.is_active:
            await enqueue_stats_for_new_channels(
                self._channels.create_stats_task,
                [channel.channel_id],
                context="channel add",
            )
        return True

    async def get_dialogs_with_added_flags(self) -> list[dict]:
        existing = await self._channels.list_channels()
        existing_ids = {ch.channel_id for ch in existing}
        if self._db is not None:
            dialogs = []
            for phone in await self._db.repos.dialog_cache.get_all_phones():
                dialogs.extend(await self._db.repos.dialog_cache.list_dialogs(phone))
        else:
            dialogs = await self._pool.get_dialogs()
        for dialog in dialogs:
            dialog["already_added"] = dialog["channel_id"] in existing_ids
        return dialogs

    async def add_bulk_by_dialog_ids(self, channel_ids: list[str]) -> dict[str, int | list[str]]:
        if self._db is not None:
            dialogs = []
            for phone in await self._db.repos.dialog_cache.get_all_phones():
                dialogs.extend(await self._db.repos.dialog_cache.list_dialogs(phone))
        else:
            dialogs = await self._pool.get_dialogs()
        dialogs_map = {str(d["channel_id"]): d for d in dialogs}
        stats_channel_ids: list[int] = []
        processed = 0
        skipped_ids: list[str] = []
        for cid in channel_ids:
            if cid not in dialogs_map:
                skipped_ids.append(cid)
                continue
            dialog = dialogs_map[cid]
            channel_id = int(dialog["channel_id"])
            existing = await get_existing_channel(self._channels, channel_id)
            meta = await fetch_channel_meta(
                self._pool, channel_id, dialog.get("channel_type")
            )
            channel = Channel(
                channel_id=channel_id,
                title=dialog["title"],
                username=dialog["username"],
                channel_type=dialog.get("channel_type"),
                is_active=not dialog.get("deactivate", False),
                filtered_origin="human" if not dialog.get("username") else "auto",
                created_at=dialog.get("created_at"),
            )
            channel = channel_with_meta(channel, meta)
            await self._channels.add_channel(channel)
            processed += 1
            if existing is None and channel.is_active:
                stats_channel_ids.append(channel.channel_id)
        await enqueue_stats_for_new_channels(
            self._channels.create_stats_task,
            stats_channel_ids,
            context="bulk dialog add",
        )
        return {
            "requested": len(channel_ids),
            "processed": processed,
            "skipped": len(skipped_ids),
            "skipped_ids": skipped_ids,
        }

    async def get_my_dialogs(self, phone: str, refresh: bool = False) -> list[dict]:
        """Get all dialogs for a specific account, enriched with already_added flag."""
        started_at = time.perf_counter()
        existing_ids = {ch.channel_id for ch in await self._channels.list_channels()}
        db_elapsed_ms = int((time.perf_counter() - started_at) * 1000)
        if refresh and hasattr(self._pool, "get_dialogs_for_phone"):
            dialogs = await self._pool.get_dialogs_for_phone(
                phone,
                include_dm=True,
                mode="full",
                refresh=True,
            )
        elif self._db is not None:
            dialogs = await self._db.repos.dialog_cache.list_dialogs(phone)
        else:
            dialogs = await self._pool.get_dialogs_for_phone(
                phone,
                include_dm=True,
                mode="full",
                refresh=False,
            )
        enrich_started_at = time.perf_counter()
        for d in dialogs:
            d["already_added"] = d["channel_id"] in existing_ids
        enrich_elapsed_ms = int((time.perf_counter() - enrich_started_at) * 1000)
        total_elapsed_ms = int((time.perf_counter() - started_at) * 1000)
        logger.info(
            "get_my_dialogs: phone=%s duration_ms=%d db_ms=%d enrich_ms=%d dialogs=%d",
            phone,
            total_elapsed_ms,
            db_elapsed_ms,
            enrich_elapsed_ms,
            len(dialogs),
        )
        return dialogs

    async def toggle(
        self,
        pk: int,
        *,
        origin: str = "auto",
        actor: str | None = None,
        reason: str | None = None,
    ) -> int | None:
        channel = await self._channels.get_by_pk(pk)
        if not channel:
            return
        return await self._channels.set_active(
            pk,
            not channel.is_active,
            origin=origin,
            actor=actor,
            reason=reason,
        )

    async def delete(self, pk: int) -> None:
        # Collect active tasks before the delete so we know what to cancel,
        # but only actually cancel them AFTER delete_channel succeeds (Codex
        # round 11). Cancelling first leaves a surviving channel with its
        # collection work silently disabled when the DB delete fails (e.g.
        # pipeline_sources.channel_id FK RESTRICT).
        channel = await self._channels.get_by_pk(pk)
        tasks_to_cancel: list = []
        if channel is not None:
            tasks_to_cancel = await self._channels.get_active_collection_tasks_for_channel(
                channel.channel_id
            )
        await self._channels.delete_channel(pk)
        # Delete succeeded — now safely cancel the orphaned tasks. The flip is
        # bound to the row the read before the delete answered (#2476): a drain
        # landing in the delete's window hands the id to another task.
        for task in tasks_to_cancel:
            if task.id is not None and self._queue is not None:
                await self._queue.cancel_task(
                    task.id,
                    note="Канал удалён пользователем.",
                    expect_generation=task.generation,
                )

    async def leave_dialogs(self, phone: str, dialogs: list[tuple[int, str]]) -> dict[int, bool]:
        from tg_agent.services.telegram_actions import TelegramActionService

        result = await TelegramActionService(self._pool).leave_dialogs(phone=phone, dialogs=dialogs)
        return result.results

    async def delete_dialogs(self, phone: str, dialogs: list[tuple[int, str]]) -> dict[int, bool]:
        from tg_agent.services.telegram_actions import TelegramActionService

        result = await TelegramActionService(self._pool).delete_dialogs(phone=phone, dialogs=dialogs)
        return result.results

    async def get_by_pk(self, pk: int) -> Channel | None:
        return await self._channels.get_by_pk(pk)

    async def refresh_channel_meta(self, pk: int) -> bool:
        """Refresh about/linked_chat_id/has_comments for a single channel. Returns True on success."""
        channel = await self._channels.get_by_pk(pk)
        if not channel:
            return False
        meta = await self._pool.fetch_channel_meta(channel.channel_id, channel.channel_type)
        if not meta:
            return False
        await self._channels.update_channel_full_meta(
            channel.channel_id,
            about=meta["about"],
            linked_chat_id=meta["linked_chat_id"],
            has_comments=meta["has_comments"],
        )
        return True

    async def refresh_all_channel_meta(self) -> tuple[int, int]:
        """Refresh metadata for all active channels. Returns (ok_count, failed_count)."""
        channels = await self._channels.list_channels(active_only=True)
        ok = 0
        failed = 0
        for channel in channels:
            if await self.refresh_channel_meta(channel.id or 0):
                ok += 1
            else:
                failed += 1
        return ok, failed
