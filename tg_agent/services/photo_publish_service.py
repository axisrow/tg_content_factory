from __future__ import annotations

import inspect
import logging
from collections.abc import Awaitable, Callable
from contextlib import asynccontextmanager
from datetime import datetime
from functools import partial
from typing import TYPE_CHECKING, Any

from telethon_floodgate import run_with_flood_wait

from tg_agent.models import PhotoSendMode
from tg_agent.services.sent_registry import record_send
from tg_agent.telegram.backends import ScheduledDeletion, SchedulePublishedImmediatelyError, adapt_transport_session
from tg_agent.telegram.client_pool import ClientPool

if TYPE_CHECKING:
    from tg_agent.database.facade import Database

logger = logging.getLogger(__name__)

#: Telegram groups at most this many files into one album. Telethon slices a
#: longer list the same way and sends the groups one after another.
ALBUM_MAX_FILES = 10


class PhotoPublishService:
    def __init__(self, pool: ClientPool, db: "Database | None" = None):
        self._pool = pool
        # Sent-messages registry (#1893): with a db, every delivered photo
        # lands one row; None keeps bare constructions legal.
        self._db = db

    @asynccontextmanager
    async def _acquire_client_and_resolve(
        self,
        phone: str,
        target_dialog_id: int,
        target_type: str | None,
    ):
        """Acquire a flood-aware client for ``phone``, resolve the target entity,
        and yield ``(session, acquired_phone, entity)``; always release on exit.

        Raises ``RuntimeError("no_client")`` when no client is available, matching
        the per-method contract before this prelude was extracted.
        """
        result = await self._pool.get_client_by_phone(phone, wait_for_flood=True)
        if result is None:
            raise RuntimeError("no_client")
        session, acquired_phone = result
        session = adapt_transport_session(session, disconnect_on_close=False)
        try:
            entity = target_dialog_id
            resolver = getattr(self._pool, "resolve_dialog_entity", None)
            if callable(resolver):
                resolved = resolver(session, acquired_phone, target_dialog_id, target_type)
                entity = await resolved if inspect.isawaitable(resolved) else resolved
            yield session, acquired_phone, entity
        finally:
            await self._pool.release_client(acquired_phone)

    async def send_now(
        self,
        *,
        phone: str,
        target_dialog_id: int,
        target_type: str | None = None,
        file_paths: list[str],
        send_mode: PhotoSendMode,
        caption: str | None = None,
        schedule_at: datetime | None = None,
        on_file_sent: Callable[[str, list[int]], Awaitable[None]] | None = None,
        ref: str | None = None,
        before_send: Callable[[list[str]], Awaitable[None]] | None = None,
    ) -> list[int]:
        """Publish ``file_paths``. ``before_send`` gets each group's files where
        its request leaves — the step journal's marker (#2141); ``on_file_sent``
        each file with the ids Telegram answered."""
        async with self._acquire_client_and_resolve(
            phone, target_dialog_id, target_type
        ) as (session, acquired_phone, entity):
            # A scheduled message is a cancel handle, not a delivered message: its
            # id lives in the scheduled id space, and the delivered message will
            # carry another one. The registry holds delivered messages only (#1944).
            register = schedule_at is None

            def _mark(group: list[str]) -> Callable[[], Awaitable[None]] | None:
                return partial(before_send, group) if before_send is not None else None

            async def _publish(awaitable: Awaitable[Any], operation: str) -> Any:
                try:
                    return await run_with_flood_wait(
                        awaitable, operation=operation, phone=acquired_phone, pool=self._pool, logger_=logger
                    )
                except SchedulePublishedImmediatelyError as exc:
                    # Telegram published the schedule at once (#2077): what came back
                    # is delivered, so the registry holds it before the error names it.
                    await record_send(
                        self._db,
                        phone=acquired_phone,
                        entity=entity,
                        recipient=target_dialog_id,
                        message_ids=exc.message_ids,
                        text=caption,
                        source="photo_publish",
                        ref=ref,
                    )
                    raise

            if send_mode == PhotoSendMode.ALBUM and len(file_paths) > 1:
                album_ids: list[int] = []
                for start in range(0, len(file_paths), ALBUM_MAX_FILES):
                    # One Telegram album per request. The groups go out one by
                    # one here, and each is recorded before the next is tried:
                    # handed to Telethon whole, a long album raised — or met a
                    # flood wait — in a later group, losing the progress of the
                    # groups before it, and a retry published them twice (#1981).
                    group = file_paths[start : start + ALBUM_MAX_FILES]
                    sent = await _publish(
                        session.publish_files(
                            entity,
                            group,
                            # the caption reads on the first album, as it did
                            caption=caption if start == 0 else None,
                            schedule=schedule_at,
                            before_send=_mark(group),
                        ),
                        "photo_publish_album",
                    )
                    group_ids = [int(msg.id) for msg in sent]
                    if register:
                        await record_send(
                            self._db,
                            phone=acquired_phone,
                            entity=entity,
                            recipient=target_dialog_id,
                            message_ids=group_ids,
                            text=caption,
                            source="photo_publish",
                            ref=ref,
                        )
                    if on_file_sent is not None:
                        for path in group:
                            await on_file_sent(path, group_ids)
                    album_ids.extend(group_ids)
                return album_ids

            message_ids: list[int] = []
            for path in file_paths:
                sent = await _publish(
                    session.publish_files(
                        entity, path, caption=caption, schedule=schedule_at, before_send=_mark([path])
                    ),
                    "photo_publish_single",
                )
                msg_id = int(sent.id)
                message_ids.append(msg_id)
                if register:
                    await record_send(
                        self._db,
                        phone=acquired_phone,
                        entity=entity,
                        recipient=target_dialog_id,
                        message_ids=[msg_id],
                        text=caption,
                        source="photo_publish",
                        ref=ref,
                    )
                # Record progress per file so a mid-batch failure doesn't cause the
                # already-sent files to be re-sent next cycle (audit #835/4).
                if on_file_sent is not None:
                    await on_file_sent(path, [msg_id])
            return message_ids

    async def unschedule(
        self,
        *,
        phone: str,
        target_dialog_id: int,
        target_type: str | None = None,
        message_ids: list[int],
    ) -> ScheduledDeletion:
        """Cancel previously server-scheduled messages on Telegram (audit #835/3).

        The return value is Telegram's own account of the request, and only it
        decides whether anything was cancelled: a request that raised nothing
        says the server took it, not that the post is gone (#2076). Past the
        schedule time even its account is not enough — the same one comes for
        a cancel and for a post that went out — and the caller reads the clock.
        """
        if not message_ids:
            return ScheduledDeletion([], {})
        async with self._acquire_client_and_resolve(
            phone, target_dialog_id, target_type
        ) as (session, acquired_phone, entity):
            return await run_with_flood_wait(
                session.delete_scheduled_messages(entity, message_ids),
                operation="photo_unschedule",
                phone=acquired_phone,
                pool=self._pool,
                logger_=logger,
            )
