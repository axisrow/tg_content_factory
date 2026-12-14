from __future__ import annotations

import inspect
import logging
from collections.abc import Awaitable, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from functools import partial
from typing import TYPE_CHECKING, Any

from telethon import types
from telethon.extensions import markdown
from telethon_floodgate import run_with_flood_wait

from tg_agent.models import PhotoSendMode
from tg_agent.services.sent_registry import record_send
from tg_agent.telegram.backends import ScheduledDeletion, SchedulePublishedImmediatelyError, adapt_transport_session
from tg_agent.telegram.client_pool import ClientPool
from tg_agent.telegram.utils import chat_id_and_type

if TYPE_CHECKING:
    from tg_agent.database.facade import Database

logger = logging.getLogger(__name__)

#: Telegram groups at most this many files into one album. Telethon slices a
#: longer list the same way and sends the groups one after another.
ALBUM_MAX_FILES = 10

#: How far from the schedule time a post may be dated and still be the
#: schedule's (#2330): Telegram drops the fraction of a second off a date and
#: publishes a moment late.
SCHEDULE_DATE_TOLERANCE_SEC = 5

#: The chat is read around the schedule time this widely (#2330). A post of
#: the account anywhere in the window keeps an item that was not matched from
#: being declared never sent — the schedule's own post can be one of them.
SCHEDULED_NEARBY_SEC = 30

#: How many messages one read of the chat takes (#2330): enough to reach back
#: past the time in any chat that is not in the middle of a burst. A long
#: album is more groups than one page holds, so the confirmation reads page
#: after page until the window is covered — this many pages beyond the album's
#: own stand in for the chatter of a busy chat.
SCHEDULED_READ_LIMIT = 20
_READ_PAGE_SLACK = 2


@dataclass(frozen=True)
class ScheduledPostRead:
    """What the chat holds at a schedule's time (#2330).

    ``ids``: the live ids of the item's own post — empty unless the chat holds
    exactly the post the row describes, and one the registry does not hold for
    another item. ``nearby``: the photo posts near the time that keep a post
    that was not matched from being declared never sent — the account's own
    within ``SCHEDULED_NEARBY_SEC``, and anyone's within
    ``SCHEDULE_DATE_TOLERANCE_SEC``. ``spans``: the read reached back past the
    whole window, so an empty ``ids`` with nothing ``nearby`` says no post went
    out at the time; a read that stopped short of it says nothing either way.
    ``contested_owner``: the ref the registry holds the matched post for when
    that is not this item's — the chat does carry a post at the time, but it is
    recorded for another photo item (#2330 review).
    """

    ids: list[int]
    nearby: int
    spans: bool
    contested_owner: str | None = None


def _is_photo(message: Any) -> bool:
    """A photo post — a photo or a file attached. Whose it is, the sender says."""
    return isinstance(getattr(message, "media", None), (types.MessageMediaPhoto, types.MessageMediaDocument))


def _is_own(message: Any) -> bool:
    """Whether Telegram flags the message as the account's own (``out``)."""
    return bool(getattr(message, "out", False))


def _caption_forms(caption: str | None) -> set[str]:
    """The caption as the sent message carries it: as it was given, or as the
    client's default Markdown stored it — the text without its marks (#2116).
    A caption the parser refuses keeps its one form."""
    if not caption:
        return set()
    forms = {caption}
    try:
        forms.add(markdown.parse(caption)[0])
    except Exception:
        pass
    return forms


def _utc(date: Any) -> float | None:
    """The unix time of a message date; ``None`` when it carries none."""
    if not isinstance(date, datetime):
        return None
    return date.replace(tzinfo=date.tzinfo or timezone.utc).timestamp()


def _album_sizes(count: int) -> list[int]:
    """The Telegram albums ``count`` queued messages make: groups of ten, the rest last."""
    sizes = [ALBUM_MAX_FILES] * (count // ALBUM_MAX_FILES)
    if count % ALBUM_MAX_FILES:
        sizes.append(count % ALBUM_MAX_FILES)
    return sizes


def _dated_within(dated: list[tuple[Any, float]], when: float, window: float) -> list[Any]:
    """The messages dated within ``window`` seconds of ``when``, by id."""
    return sorted((message for message, at in dated if abs(at - when) <= window), key=lambda m: m.id)


def _grouped_as_sent(window: list[Any], *, expected: int, album: bool) -> bool:
    """Whether the posts group the way the item was sent: an album makes
    Telegram albums of ``ALBUM_MAX_FILES`` at most, separate photos none. A
    message outside any album is a group of its own."""
    groups: dict[Any, int] = {}
    for message in window:
        key = getattr(message, "grouped_id", None) or ("single", message.id)
        groups[key] = groups.get(key, 0) + 1
    return sorted(groups.values(), reverse=True) == (
        _album_sizes(expected) if album else [1] * expected
    )


def _captioned_as_sent(window: list[Any], *, album: bool, caption: str | None) -> bool:
    """Whether the posts carry the item's caption where the send put it: on
    every photo, or on the first of an album alone — and no text at all when
    the item has none."""
    forms = _caption_forms(caption)
    texts = [getattr(message, "message", None) or "" for message in window]
    if not forms:
        return not any(texts)
    if album:
        return sum(text in forms for text in texts) == 1 and not any(
            text and text not in forms for text in texts
        )
    return all(text in forms for text in texts)


def match_scheduled_post(
    messages: list[Any], *, when: float, expected: int, album: bool, caption: str | None
) -> tuple[list[int], int]:
    """``(ids, nearby)``: the live ids of the item's own post, and how many
    photo posts near the time stand in the way of a never-sent verdict (#2330).

    The post is the account's own photo posts dated within
    ``SCHEDULE_DATE_TOLERANCE_SEC`` of ``when`` — exactly ``expected`` of them,
    as many as the row holds scheduled ids — grouped as the item was sent and
    carrying the item's caption where the send put it. Every discriminator
    stays: a false positive would record another post as the item's, and a
    caller would take a live photo for sent.

    ``nearby`` counts the account's own photo posts within
    ``SCHEDULED_NEARBY_SEC`` and anyone's within ``SCHEDULE_DATE_TOLERANCE_SEC``:
    in a channel the account is not the only one who posts, and the ``out``
    flag is the one word on whose post it is — a photo someone else has at the
    very second is no proof that the item's own never went out.
    """
    dated = []
    for message in messages:
        at = _utc(getattr(message, "date", None))
        if _is_photo(message) and at is not None:
            dated.append((message, at))
    own = [(message, at) for message, at in dated if _is_own(message)]
    others = [(message, at) for message, at in dated if not _is_own(message)]
    nearby = len(_dated_within(own, when, SCHEDULED_NEARBY_SEC)) + len(
        _dated_within(others, when, SCHEDULE_DATE_TOLERANCE_SEC)
    )
    window = _dated_within(own, when, SCHEDULE_DATE_TOLERANCE_SEC)
    if (
        len(window) != expected
        or not _grouped_as_sent(window, expected=expected, album=album)
        or not _captioned_as_sent(window, album=album, caption=caption)
    ):
        return [], nearby
    return [int(message.id) for message in window], nearby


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
        *,
        wait_for_flood: bool = True,
    ):
        """Acquire a flood-aware client for ``phone``, resolve the target entity,
        and yield ``(session, acquired_phone, entity)``; always release on exit.

        Raises ``RuntimeError("no_client")`` when no client is available, matching
        the per-method contract before this prelude was extracted. A send waits
        out a transient flood (``wait_for_flood``); a read that only confirms
        what went out does not.
        """
        result = await self._pool.get_client_by_phone(phone, wait_for_flood=wait_for_flood)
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

    async def confirm_scheduled_post(
        self,
        *,
        phone: str,
        target_dialog_id: int,
        target_type: str | None,
        schedule_at: datetime,
        expected: int,
        send_mode: PhotoSendMode,
        caption: str | None = None,
        ref: str | None = None,
    ) -> ScheduledPostRead:
        """Read the chat for the post of a schedule whose time passed (#2330),
        and record the post when the chat holds exactly it.

        A ``scheduled`` row is no due work (#2076): Telegram publishes the post
        itself, and this read is what finds it. The history read takes the
        messages back past the time — page after page, until the matching
        window is covered, for a long album is more groups than one page holds
        and a full page can hide a competing post just below its boundary
        (#2330 review). The item's post is the account's own photo posts dated
        at it, as many as the row holds scheduled ids (:func:`match_scheduled_post`),
        and one the registry does not already hold for another photo item — one
        published photo is one item's delivery, never two (#2330 review).
        Found, the registry holds it before the caller completes the item — the
        write is checked: a write that did not come leaves the item scheduled
        for the next run, not completed without its delivery record. Nothing is
        sent and nothing is unscheduled, and nothing waits: the read runs
        before the due items are claimed, so a flooded account leaves the item
        for the next run instead of holding them up.
        """
        if schedule_at.tzinfo is None:
            schedule_at = schedule_at.replace(tzinfo=timezone.utc)
        when = schedule_at.timestamp()
        async with self._acquire_client_and_resolve(
            phone, target_dialog_id, target_type, wait_for_flood=False
        ) as (session, acquired_phone, entity):
            messages: list[Any] = []
            covered = False

            async def _read() -> None:
                # The messages up to the end of the window, newest first, page
                # after page until the window is covered: a page that ran short
                # (the chat ended) or one reaching below the window's start
                # ends the read; a bound met first says nothing either way.
                nonlocal covered
                offset_id = 0
                for _ in range(-(-expected // SCHEDULED_READ_LIMIT) + _READ_PAGE_SLACK):
                    batch: list[Any] = []
                    async for message in session.iter_messages(
                        entity,
                        limit=SCHEDULED_READ_LIMIT,
                        offset_date=schedule_at + timedelta(seconds=SCHEDULED_NEARBY_SEC),
                        offset_id=offset_id or None,
                    ):
                        batch.append(message)
                    if not batch:
                        covered = True  # the chat holds nothing older: everything is behind us
                        return
                    messages.extend(batch)
                    dates = [
                        at
                        for at in (_utc(getattr(message, "date", None)) for message in batch)
                        if at is not None
                    ]
                    if len(batch) < SCHEDULED_READ_LIMIT or (
                        dates and min(dates) <= when - SCHEDULED_NEARBY_SEC
                    ):
                        covered = True
                        return
                    offset_id = min(int(message.id) for message in batch)

            await run_with_flood_wait(
                _read(),
                operation="photo_confirm_scheduled",
                phone=acquired_phone,
                pool=self._pool,
                logger_=logger,
            )
            ids, nearby = match_scheduled_post(
                messages,
                when=when,
                expected=expected,
                album=send_mode is PhotoSendMode.ALBUM,
                caption=caption,
            )
            contested_owner: str | None = None
            if ids and self._db is not None:
                chat_id, _peer_type = chat_id_and_type(entity)
                refs = await self._db.repos.sent_messages.refs_for_messages(chat_id, ids)
                for held in (refs.get(message_id) for message_id in ids):
                    if held is not None and held != ref:
                        contested_owner = held
                        break
            if contested_owner is not None:
                # The post the chat holds at the time is recorded for another
                # photo item: this item's own post is not here (#2330 review).
                ids = []
            if ids:
                await record_send(
                    self._db,
                    phone=acquired_phone,
                    entity=entity,
                    recipient=target_dialog_id,
                    message_ids=ids,
                    text=caption,
                    source="photo_publish",
                    ref=ref,
                    checked=True,
                )
            return ScheduledPostRead(ids, nearby, covered, contested_owner)

    async def unschedule(
        self,
        *,
        phone: str,
        target_dialog_id: int,
        target_type: str | None = None,
        message_ids: list[int],
        text: str | None = None,
        ref: str | None = None,
    ) -> ScheduledDeletion:
        """Cancel previously server-scheduled messages on Telegram (audit #835/3).

        The return value is Telegram's own account of the request, and only it
        decides whether anything was cancelled: a request that raised nothing
        says the server took it, not that the post is gone (#2076). Past the
        schedule time even its account is not enough — the same one comes for
        a cancel and for a post that went out — and the caller reads the clock.

        A post the answer names went out (#2076): it is a delivered photo, and
        the registry holds it here, where the chat's peer is at hand (#2330) —
        ``text`` and ``ref`` say whose it is.
        """
        if not message_ids:
            return ScheduledDeletion([], {})
        async with self._acquire_client_and_resolve(
            phone, target_dialog_id, target_type
        ) as (session, acquired_phone, entity):
            deletion = await run_with_flood_wait(
                session.delete_scheduled_messages(entity, message_ids),
                operation="photo_unschedule",
                phone=acquired_phone,
                pool=self._pool,
                logger_=logger,
            )
            published = sorted({real for mid in message_ids for real in deletion.sent.get(mid, ())})
            if published:
                await record_send(
                    self._db,
                    phone=acquired_phone,
                    entity=entity,
                    recipient=target_dialog_id,
                    message_ids=published,
                    text=text,
                    source="photo_publish",
                    ref=ref,
                )
            return deletion
