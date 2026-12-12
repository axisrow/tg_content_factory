"""Deliver gateway events into the project's stores atomically.

The gateway journals the shared accounts' events (private messages under
``kind: "dm"``, observed message deletions under ``kind: "deleted"``); this
consumer pulls the project's events by cursor. Since #1868 the gateway pushes a
notice over the relay the moment it journals one, so the pull happens at once
(the 30 s timeout is only a safety net), and history recovery reads natively
over the same relay.
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import cast

from tg_agent.database import Database
from tg_agent.database.repositories.dm_messages import DmMessagesRepository
from tg_agent.database.repositories.incoming_dms import IncomingDmsRepository
from tg_agent.database.repositories.messages import _TransactionWrites
from tg_agent.database.repositories.observed_deletions import ObservedDeletionsRepository
from tg_agent.gateway.catalog import ProjectAccountCatalog
from tg_agent.gateway.client import GatewayRequestError
from tg_agent.gateway.store import EVENT_PAGE
from tg_agent.models import DmMessage, IncomingDm
from tg_agent.telegram.dm_catchup import load_dm_catchup_settings
from tg_agent.telegram.dm_history import read_dialog_history_since
from tg_agent.utils.datetime import normalize_utc

logger = logging.getLogger(__name__)

_EVENT_POLL_SEC = 30.0
_CATALOG_REFRESH_SEC = 60.0
# ponytail: one fixed pause after a failed recovery; make it grow if a long
# outage should cost fewer dialog sweeps than four an hour.
_RECOVERY_RETRY_SEC = 900.0
# A recovery unfinished when the worker died is continued by the next one from
# the same inputs (#2193): stored under this settings key until confirmed.
_RECOVERY_STATE_KEY = "gateway_recovery"


@dataclass
class _Recovery:
    """A history recovery in progress; its inputs are taken once, before anything is read."""

    floor: int
    # How far each account's own archive had seen. One date for the whole project let
    # one account's newer messages hide a conversation another account missed (#2102).
    seen_until: dict[str, datetime]
    # An account with nothing archived has no date of its own: the project's newest stands in.
    newest: datetime | None
    done: set[str] = field(default_factory=set)
    waiting: dict[str, str] = field(default_factory=dict)

    def boundary(self, phone: str) -> datetime | None:
        return self.seen_until.get(phone, self.newest)


def _dump_recovery(recovery: _Recovery) -> str:
    return json.dumps({
        "floor": recovery.floor,
        "seen_until": {phone: date.isoformat() for phone, date in recovery.seen_until.items()},
        "newest": recovery.newest.isoformat() if recovery.newest else None,
        "done": sorted(recovery.done),
    })


def _restore_recovery(state: str) -> _Recovery:
    raw = json.loads(state)
    return _Recovery(
        floor=int(raw["floor"]),
        seen_until={phone: datetime.fromisoformat(date) for phone, date in raw["seen_until"].items()},
        newest=datetime.fromisoformat(raw["newest"]) if raw["newest"] else None,
        done=set(raw.get("done", ())),
    )


class GatewayEventConsumer:
    def __init__(self, pool, db, client):
        self.pool = pool
        self.db = db
        self.client = client
        self._task = None
        self._resync_required = False
        self._recover_not_before = 0.0
        self._recovery: _Recovery | None = None
        self._events_waiting = asyncio.Event()

    async def start(self):
        if self._task is None:
            self._task = asyncio.create_task(self._run(), name="project-gateway-event-consumer")

    async def stop(self):
        if self._task is not None:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)
            self._task = None

    def status(self):
        return {"running": self._task is not None and not self._task.done(), "accounts": {},
                "resync_required": self._resync_required}

    async def _run(self):
        try:
            await self.client.subscribe_events(self._events_waiting.set)
        except Exception as exc:  # the poll below still delivers
            logger.warning("Gateway DM push unavailable: %s", type(exc).__name__)
        loop = asyncio.get_running_loop()
        next_refresh = 0.0
        while True:
            self._events_waiting.clear()
            try:
                if loop.time() >= next_refresh:
                    await ProjectAccountCatalog(self.db, self.client).refresh()
                    next_refresh = loop.time() + _CATALOG_REFRESH_SEC
                    try:
                        await self._connect_new_accounts()
                    except Exception as exc:  # DM delivery goes on regardless
                        logger.warning("Gateway accounts not reconnected: %s", type(exc).__name__)
                if await self.consume():
                    continue  # a full page: the journal's tail is still waiting behind it
            except GatewayRequestError as exc:
                self._resync_required = exc.status == 410
                logger.warning("Gateway DM synchronization delayed: status %s", exc.status)
            except Exception as exc:
                logger.warning("Gateway DM synchronization delayed: %s", type(exc).__name__)
            try:
                async with asyncio.timeout(_EVENT_POLL_SEC):
                    await self._events_waiting.wait()
            except TimeoutError:
                pass

    async def _connect_new_accounts(self):
        """Accounts the gateway serves now (granted, or out of a flood wait, after this
        worker started) join the relayed pool; a flooded one would only fail again."""
        now = datetime.now(timezone.utc)
        phones = [account.phone for account in await self.db.get_account_summaries(active_only=True)
                  if account.flood_wait_until is None or normalize_utc(account.flood_wait_until) <= now]
        await self.pool.initialize(phones=phones)

    async def consume(self) -> bool:
        """Store the journal's next page; True when the page was full and the tail goes on."""
        cursor = int(await self.db.get_setting("gateway_event_cursor") or 0)
        try:
            events = await self.client.events(cursor)
        except GatewayRequestError as exc:
            if exc.status != 410:
                raise
            self._resync_required = True
            loop = asyncio.get_running_loop()
            if loop.time() < self._recover_not_before:
                return False
            try:
                complete = await self.recover()
            except Exception:
                # A recovery sweeps an account's dialog list, so a failing one waits
                # before the next try instead of repeating that on each poll.
                self._recover_not_before = loop.time() + _RECOVERY_RETRY_SEC
                raise
            self._resync_required = not complete
            return False
        accounts = {row["id"]: row["phone"] for row in await self.client.accounts()}
        deletions_seen = False
        for event in events:
            payload = event["payload"]
            phone = accounts.get(event["account_id"])
            if phone is None:
                raise ValueError("Gateway event references an unavailable account")
            async with self.db.transaction() as conn:
                kind = payload.get("kind")
                if kind == "deleted":
                    if await self._save_deletion(conn, phone, payload):
                        deletions_seen = True
                elif kind == "dm":
                    await self._save(conn, phone, payload)
                else:
                    # Unknown kinds must not wedge the shared cursor; note and move on.
                    logger.debug("Gateway event kind %r has no consumer; skipping", kind)
                await conn.execute("INSERT INTO settings(key,value) VALUES ('gateway_event_cursor',?) "
                                   "ON CONFLICT(key) DO UPDATE SET value=excluded.value", (str(event["id"]),))
            await self.client.acknowledge(event["id"])
        if deletions_seen:
            await self.db.repos.observed_deletions.prune()
        return len(events) == EVENT_PAGE

    async def _save_deletion(self, conn, phone, payload) -> int:
        """Fan a ``kind: "deleted"`` payload out to one row per message id."""
        chat_id = payload.get("chat_id")
        message_ids = [int(mid) for mid in payload.get("message_ids") or []]
        writer = cast("Database", _TransactionWrites(conn))
        inserted = await ObservedDeletionsRepository(conn, database=writer).record_many(
            phone, chat_id, message_ids)
        if inserted:
            logger.info("gateway events: %d deletion(s) phone=%s chat=%s", inserted, phone, chat_id)
        return inserted

    async def _save(self, conn, phone, payload, *, processed=False):
        date = datetime.fromisoformat(payload["date"]) if payload.get("date") else None
        fields = {"phone": phone, "chat_id": payload["dialog_id"], "message_id": payload["message_id"],
                  "text": payload.get("text"), "message_date": date, "received_at": datetime.now(timezone.utc)}
        writer = cast("Database", _TransactionWrites(conn))
        await DmMessagesRepository(conn, database=writer).record(DmMessage(**fields, out=payload["out"]))
        if not payload["out"]:
            await IncomingDmsRepository(conn, database=writer).record(IncomingDm(**fields), processed=processed)

    async def recover(self) -> bool:
        """Read what the granted accounts kept while their events were leaving the
        journal; True once the journal boundary is confirmed.

        An account that cannot be read now — on a flood wait, without a client,
        or swept only partly — keeps the recovery unfinished: the boundary stays
        unconfirmed and a later poll reads that account alone.
        """
        if self._recovery is None:
            # Both taken BEFORE anything is read. The retained floor first: events
            # arriving during recovery are replayed and deduplicated by local keys.
            # "Seen until" is how far each account had seen before it fell behind —
            # not how far this recovery has archived by a later pass, and not how
            # far another account had seen. The inputs are stored until the boundary
            # is confirmed: a worker restarted mid-recovery continues them as they
            # were — the database now holds what earlier passes archived, so taking
            # them again would read that as "seen" and skip the gap it filled (#2193).
            saved = await self.db.get_setting(_RECOVERY_STATE_KEY)
            if saved:
                try:
                    self._recovery = _restore_recovery(saved)
                except (ValueError, KeyError, TypeError, AttributeError) as exc:
                    # The row is ours and written atomically; a shape we cannot read
                    # is no recovery to continue — take fresh inputs rather than
                    # fail every poll on it.
                    logger.warning("Gateway DM recovery state unreadable (%s: %s); starting over",
                                   type(exc).__name__, exc)
                    self._recovery = None
            if self._recovery is None:
                floor = await self.client.event_floor()
                seen_until = await self.db.repos.dm_messages.latest_message_dates()
                fresh = _Recovery(floor=floor, seen_until=seen_until,
                                   newest=max(seen_until.values(), default=None))
                # Stored before it is this consumer's recovery. A write refused here
                # archived nothing, and the retry takes its inputs again: an object kept
                # over the refusal let that retry archive with no stored boundary behind
                # it, and a worker killed in that pass left the restart to take what it
                # archived for "seen" (#2217).
                await self.db.set_setting(_RECOVERY_STATE_KEY, _dump_recovery(fresh))
                self._recovery = fresh
        recovery = self._recovery
        settings = await load_dm_catchup_settings(self.db)
        accounts = await self.client.accounts()
        now = time.time()
        waiting: dict[str, str] = {}
        for account in accounts:
            phone = account["phone"]
            if not account["active"] or phone in recovery.done:
                continue
            if account["flood_until"] > now:  # not asked before the wait ends
                until = datetime.fromtimestamp(account["flood_until"], timezone.utc)
                waiting[phone] = f"flood wait until {until:%Y-%m-%d %H:%M:%S} UTC"
            elif reason := await self._recover_account(phone, settings, recovery.boundary(phone)):
                waiting[phone] = reason
            else:
                recovery.done.add(phone)
        for phone, reason in waiting.items():
            if recovery.waiting.get(phone) != reason:
                logger.warning("Gateway DM recovery waits for account %s: %s", phone, reason)
        recovery.waiting = waiting
        # The accounts read so far ride the same stored inputs: a restart must not
        # sweep them again.
        await self.db.set_setting(_RECOVERY_STATE_KEY, _dump_recovery(recovery))
        if waiting:
            return False
        await self.db.set_setting("gateway_event_cursor", str(recovery.floor))
        await self.client.acknowledge(recovery.floor)
        await self.db.execute_write("DELETE FROM settings WHERE key=?", (_RECOVERY_STATE_KEY,))
        self._recovery = None
        return True

    async def _recover_account(self, phone, settings, seen_until) -> str | None:
        """Read the account's DM dialogs on from what the project has; None once read,
        else why it could not be."""
        acquired = await self.pool.get_client_by_phone(phone)
        if acquired is None:
            return "no client"  # flooded, suspended or not connected: nothing of it is read
        session, leased = acquired
        try:
            dialogs = await self.pool.get_dialogs_for_phone(phone, include_dm=True, refresh=True)
            for dialog in dialogs:
                if dialog["channel_type"] not in {"dm", "user", "bot"}:
                    continue
                chat = dialog.get("dialog_id") or dialog["channel_id"]
                mode, staleness = settings.resolve(phone, chat)
                if mode == "ignore":
                    continue
                last = dialog.get("last_message_date")
                # A conversation started while the project was behind: read on from there.
                since = seen_until if seen_until and last and normalize_utc(last) > seen_until else None
                await self._recover_dialog(session.raw_client, phone, chat, mode, staleness, since=since)
            # A sweep a flood wait or a rate limit cut short hands back a stale
            # snapshot: the dialogs it does not list were not read.
            return "cut-short dialog sweep" if getattr(dialogs, "partial", False) else None
        finally:
            await self.pool.release_client(leased)

    async def _recover_dialog(self, raw_client, phone, chat, mode, staleness, *, since=None):
        cursor = await self.db.repos.dm_messages.max_message_id(phone, chat)
        if not cursor and since is None:
            # Nothing of this dialog is archived and nothing in it is newer than what
            # the project saw: no known point to read on from, and starting at zero
            # pulls its whole history. Backfill is the explicit `dialogs archive-history`.
            return
        while True:
            rows = await read_dialog_history_since(
                raw_client, api_id=0, api_hash="", peer=chat, min_id=cursor, limit=200,
                offset_date=None if cursor else since)
            if not rows:
                break
            async with self.db.transaction() as conn:
                for message in rows:
                    date = message.date if message.date.tzinfo else message.date.replace(tzinfo=timezone.utc)
                    stale = datetime.now(timezone.utc) - date > timedelta(seconds=staleness)
                    payload = {"dialog_id": chat, "message_id": message.id, "text": message.text,
                               "out": message.out, "date": date.isoformat()}
                    await self._save(conn, phone, payload, processed=mode == "journal_only" or stale)
            next_id = max(message.id for message in rows)
            if next_id <= cursor:
                raise ValueError("Gateway DM history returned a non-advancing page")
            cursor = next_id
