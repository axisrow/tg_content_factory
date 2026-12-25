"""Dialog action command handlers (#1047).

Domain: ``dialogs.*`` — message send/edit/delete/forward, pin/unpin, reactions
(with the per-phone rate-limit gate), participants, broadcast stats, admin and
permission edits, kick, the membership writes (add a member, export an invite
link), archive/unarchive, mark-read, channel creation, cache
refresh/clear, leave, and resolve.

Two ``dialogs.*`` handlers deliberately stay on the facade class, not here:
``dialogs.join`` (the suite patches ``TelegramActionService`` through the facade
module namespace) and ``dialogs.download_media`` (its ``_downloads_dir`` hangs off
the runtime data root and the suite redirects that via ``TG_AGENT_DATA_DIR``).
Keeping them on the facade is the only way those patches reach the call site.
"""

from __future__ import annotations

import logging
import time
from datetime import datetime, timedelta, timezone
from inspect import isawaitable
from typing import TYPE_CHECKING, Any

from tg_agent.models import DIALOGS_HISTORY_SNAPSHOT_TTL_SECONDS, RuntimeSnapshot
from tg_agent.services.dispatcher._constants import (
    DEFAULT_REACTION_MIN_INTERVAL_SEC,
    REACTION_MIN_INTERVAL_CEILING_SEC,
    REACTION_MIN_INTERVAL_FLOOR_SEC,
    REACTION_MIN_INTERVAL_SETTING,
)
from tg_agent.services.dispatcher._errors import TelegramCommandRetryLaterError
from tg_agent.services.step_journal import StepJournal, leaving
from tg_agent.services.telegram_actions import TelegramActionService, press_journal_note
from tg_agent.settings_utils import parse_float_setting
from tg_agent.telegram.reactions import normalize_outgoing_reaction_emoji
from tg_agent.telegram.utils import normalize_utc
from tg_agent.utils.datetime import parse_required_datetime

if TYPE_CHECKING:
    from tg_agent.services.dispatcher._base import _DispatcherProtocol

    _Base = _DispatcherProtocol
else:
    _Base = object

logger = logging.getLogger(__name__)


def _payload_channel_type(item: dict[str, Any]) -> str:
    """Channel type for a leave/delete payload item.

    The web form parses ``channel_ids`` as ``"id:type"`` and forwards the type
    here. Older payloads only carried ``title``; for those (and any missing
    type) fall back to ``"channel"`` → ``PeerChannel``, mirroring the CLI/agent
    convention (a bare-positive id is a channel, never a user).
    """
    channel_type = item.get("channel_type")
    if isinstance(channel_type, str) and channel_type:
        return channel_type
    return "channel"


def _payload_outcomes(result: Any) -> dict[str, str]:
    """Each dialog's outcome of a queued leave/delete as ``"<status>: <reason>"`` (#2337).

    A deferral by the local gate is not a failure of the command: the row is
    ``succeeded`` and the result says, per dialog, what became of it — the
    deadline included. Keyed by the id as text, the form the stored JSON keeps.
    """
    outcomes = getattr(result, "outcomes", None)
    if not isinstance(outcomes, dict):
        return {}
    return {str(channel_id): removal.as_queue_word() for channel_id, removal in outcomes.items()}


class DialogsCommandsMixin(_Base):
    """``dialogs.*`` command handlers and the reaction rate-limit machinery."""

    async def _handle_dialogs_refresh(self, payload: dict[str, Any]) -> dict[str, Any]:
        phone = str(payload["phone"])
        dialogs = await self._pool.get_dialogs_for_phone(phone, include_dm=True, mode="full", refresh=True)
        # The pool persists the sweep itself (incrementally while it runs, as a
        # full snapshot when it completes), so writing here would only duplicate
        # the work -- and re-writing every row resets the insertion order that
        # list_dialogs sorts by.
        if getattr(dialogs, "partial", False):
            return {
                "phone": phone,
                "dialogs_count": len(dialogs),
                "partial": True,
                "warning": (
                    "Обход диалогов завершился частично: сохранено "
                    f"{getattr(dialogs, 'saved', 0)}, "
                    "устаревшие записи не удалялись."
                ),
            }
        return {"phone": phone, "dialogs_count": len(dialogs)}

    async def _handle_dialogs_cache_clear(self, payload: dict[str, Any]) -> dict[str, Any]:
        phone = str(payload.get("phone") or "").strip()
        invalidate = getattr(self._pool, "invalidate_dialogs_cache", None)
        if phone:
            if callable(invalidate):
                invalidate(phone)
            await self._db.repos.dialog_cache.clear_dialogs(phone)
        else:
            if callable(invalidate):
                invalidate()
            await self._db.repos.dialog_cache.clear_all_dialogs()
        return {"phone": phone}

    async def _handle_dialogs_leave(self, payload: dict[str, Any]) -> dict[str, Any]:
        phone = str(payload["phone"])
        dialogs = [
            (int(item["dialog_id"]), _payload_channel_type(item))
            for item in payload.get("dialogs", [])
        ]
        result = await TelegramActionService(self._pool).leave_dialogs(phone=phone, dialogs=dialogs)
        return {"left": result.success_count, "failed": result.failed_count, "outcomes": _payload_outcomes(result)}

    async def _handle_dialogs_delete(self, payload: dict[str, Any]) -> dict[str, Any]:
        phone = str(payload["phone"])
        dialogs = [
            (int(item["dialog_id"]), _payload_channel_type(item))
            for item in payload.get("dialogs", [])
        ]
        result = await TelegramActionService(self._pool).delete_dialogs(phone=phone, dialogs=dialogs)
        return {
            "deleted": result.success_count,
            "failed": result.failed_count,
            "outcomes": _payload_outcomes(result),
        }

    async def _handle_dialogs_send(
        self, payload: dict[str, Any], steps: StepJournal | None = None
    ) -> dict[str, Any]:
        result = await TelegramActionService(self._pool, db=self._db).send_message(
            phone=str(payload["phone"]),
            recipient=payload["recipient"],
            text=payload["text"],
            silent=bool(payload.get("silent", False)),
            source="dialogs_queue",
            before_send=leaving(steps, "send"),
        )
        return {"phone": result.phone, "message_id": result.message_id}

    async def _handle_dialogs_resolve(self, payload: dict[str, Any]) -> dict[str, Any]:
        identifier = str(payload["identifier"])
        entity = await self._pool.resolve_any_entity(
            identifier, phone=str(payload.get("phone") or "") or None
        )
        if not entity:
            raise RuntimeError(f"resolve failed: {identifier!r} not found")
        return {"entity": entity}

    async def _handle_dialogs_edit_message(self, payload: dict[str, Any]) -> dict[str, Any]:
        result = await TelegramActionService(self._pool).edit_message(
            phone=str(payload["phone"]),
            chat_id=payload["chat_id"],
            message_id=int(payload["message_id"]),
            text=payload["text"],
        )
        # #2116: an edit that had nothing to change (the message already carried the
        # text when a deferred command ran) is ``succeeded`` — and the row says why,
        # in the key the queue status reads (``dialogs queue status``, the agent tool).
        return {"phone": result.phone} | ({"detail": result.note} if result.note else {})

    async def _handle_dialogs_draft_save(self, payload: dict[str, Any]) -> dict[str, Any]:
        result = await TelegramActionService(self._pool).save_draft(
            phone=str(payload["phone"]),
            chat_id=payload["chat_id"],
            text=payload["text"],
            parse_mode=payload.get("parse_mode"),
            reply_to=payload.get("reply_to"),
            no_webpage=bool(payload.get("no_webpage", False)),
        )
        return {"phone": result.phone}

    async def _handle_dialogs_draft_list(self, payload: dict[str, Any]) -> dict[str, Any]:
        result = await TelegramActionService(self._pool).list_drafts(phone=str(payload["phone"]))
        return {"phone": result.phone, "drafts": result.drafts}

    async def _handle_dialogs_delete_message(self, payload: dict[str, Any]) -> dict[str, Any]:
        result = await TelegramActionService(self._pool, db=self._db).delete_messages(
            phone=str(payload["phone"]),
            chat_id=payload["chat_id"],
            message_ids=[int(value) for value in payload["message_ids"]],
        )
        return {"phone": result.phone, "deleted": result.count}

    async def _handle_dialogs_forward_messages(
        self, payload: dict[str, Any], steps: StepJournal | None = None
    ) -> dict[str, Any]:
        result = await TelegramActionService(self._pool, db=self._db).forward_messages(
            phone=str(payload["phone"]),
            from_chat=payload["from_chat"],
            to_chat=payload["to_chat"],
            message_ids=[int(value) for value in payload["message_ids"]],
            source="dialogs_queue_forward",
            before_send=leaving(steps, "forward"),
        )
        return {"phone": result.phone, "forwarded": result.count}

    async def _account_flood_until(self, phone: str) -> datetime | None:
        if self._gateway is not None:
            try:
                rows = await self._gateway.accounts()
            except (OSError, RuntimeError):
                pass
            else:
                now_epoch = time.time()
                for row in rows:
                    if row["phone"] == phone and row["active"] and row["flood_until"] > now_epoch:
                        return datetime.fromtimestamp(row["flood_until"], timezone.utc)
                return None

        accounts: list[Any] = []
        for getter_name in ("get_account_summaries", "get_accounts"):
            getter = getattr(self._db, getter_name, None)
            if not callable(getter):
                continue
            try:
                result = getter(active_only=True)
            except TypeError:
                result = getter()
            if isawaitable(result):
                result = await result
            if isinstance(result, (list, tuple)):
                accounts = list(result)
                break
        now = datetime.now(timezone.utc)
        for account in accounts:
            if str(getattr(account, "phone", "")) != phone:
                continue
            flood_until = normalize_utc(getattr(account, "flood_wait_until", None))
            if flood_until is not None and flood_until > now:
                return flood_until
        return None

    async def _reaction_min_interval(self) -> float:
        """Per-phone minimum seconds between reactions, read live from DB settings.

        Clamped to a non-zero floor because Telegram rate-limits reactions
        server-side; values outside the range or unparseable fall back to the
        default.
        """
        raw = await self._db.get_setting(REACTION_MIN_INTERVAL_SETTING)
        value = parse_float_setting(
            raw,
            setting_name=REACTION_MIN_INTERVAL_SETTING,
            default=DEFAULT_REACTION_MIN_INTERVAL_SEC,
            logger=logger,
        )
        return max(REACTION_MIN_INTERVAL_FLOOR_SEC, min(REACTION_MIN_INTERVAL_CEILING_SEC, value))

    async def _ensure_reaction_can_run(self, phone: str) -> None:
        is_warming = self._pool_method("is_warming")
        if callable(is_warming):
            try:
                warming = bool(is_warming())
            except Exception:
                warming = False
            if warming:
                run_after = datetime.now(timezone.utc) + timedelta(seconds=5)
                raise TelegramCommandRetryLaterError(
                    run_after=run_after,
                    reason="account dialog warm-up is still running",
                    result_payload={
                        "state": "waiting_warmup",
                        "phone": phone,
                        "next_available_at_utc": run_after.isoformat(),
                    },
                )

        flood_until = await self._account_flood_until(phone)
        if flood_until is not None:
            raise TelegramCommandRetryLaterError(
                run_after=flood_until + timedelta(seconds=1),
                reason=f"account {phone} is flood-waited until {flood_until.isoformat()}",
                result_payload={
                    "state": "waiting_flood_wait",
                    "phone": phone,
                    "next_available_at_utc": flood_until.isoformat(),
                },
            )

        last = self._last_reaction_at_monotonic.get(phone)
        if last is None:
            return
        min_interval = await self._reaction_min_interval()
        elapsed = time.monotonic() - last
        remaining = min_interval - elapsed
        if remaining > 0:
            run_after = datetime.now(timezone.utc) + timedelta(seconds=remaining)
            raise TelegramCommandRetryLaterError(
                run_after=run_after,
                reason=f"reaction rate limit for {phone}; waiting {int(remaining) + 1}s",
                result_payload={
                    "state": "waiting_rate_limit",
                    "phone": phone,
                    "retry_after_sec": int(remaining) + 1,
                    "next_available_at_utc": run_after.isoformat(),
                },
            )

    async def _record_reaction(self, *phones: str) -> None:
        """Stamp the last-reaction time for every phone a reaction went out for,
        then evict entries that are older than the rate-limit window.

        Two phones are passed when the pool normalises the requested phone
        (``"+1"`` requested, ``"1"`` acquired): ``_ensure_reaction_can_run`` reads
        under the *requested* phone, so we must record under it too — recording
        only under the acquired phone would let the next reaction for ``"+1"``
        skip the gate entirely (#1030). Recording under both keys keeps the gate
        correct whichever form the next command carries.

        The map is in-memory only and keyed by phone, so without eviction a
        long-lived worker reacting across many accounts grows it without bound.
        Entries older than the interval carry no information — the gate would let
        that phone react regardless — so pruning them changes no behaviour and is
        not an idempotency ledger.

        This runs *after* the (irreversible) Telegram send, so the stamping —
        plain in-memory writes that cannot fail — happens unconditionally, while
        the prune is best-effort: it needs a live DB settings read for the
        interval, and a transient failure there must not bubble up and flip an
        already-sent reaction to FAILED (which would re-send it on retry, #1030).
        """
        now = time.monotonic()
        for phone in phones:
            if phone:
                self._last_reaction_at_monotonic[phone] = now
        try:
            min_interval = await self._reaction_min_interval()
        except Exception as exc:  # noqa: BLE001 — bookkeeping must not fail the send
            logger.warning("reaction timestamp prune skipped (interval read failed): %s", exc)
            return
        stale_before = now - min_interval
        stale = [
            phone
            for phone, stamp in self._last_reaction_at_monotonic.items()
            if stamp < stale_before
        ]
        for phone in stale:
            del self._last_reaction_at_monotonic[phone]

    async def _handle_dialogs_pin_message(self, payload: dict[str, Any]) -> dict[str, Any]:
        result = await TelegramActionService(self._pool).pin_message(
            phone=str(payload["phone"]),
            chat_id=payload["chat_id"],
            message_id=int(payload["message_id"]),
            notify=bool(payload.get("notify", False)),
        )
        return {"phone": result.phone}

    async def _handle_dialogs_react(self, payload: dict[str, Any]) -> dict[str, Any]:
        phone = str(payload["phone"])
        await self._ensure_reaction_can_run(phone)
        if payload.get("clear"):
            emoji = None
        else:
            emoji = normalize_outgoing_reaction_emoji(str(payload.get("emoji") or ""))
        result = await TelegramActionService(self._pool).send_reaction(
            phone=phone,
            chat_id=payload["chat_id"],
            message_id=int(payload["message_id"]),
            emoji=emoji,
            native=True,
            resolve_entity=True,
        )
        # Record under both the requested phone (what the gate reads) and the
        # acquired phone the pool handed out, then prune stale entries (#1030).
        await self._record_reaction(phone, result.phone)
        return {"phone": result.phone}

    async def _handle_dialogs_press(self, payload: dict[str, Any]) -> dict[str, Any]:
        # The dispatcher's store backs the learned needles, as it backs the join limit.
        result = await TelegramActionService(self._pool, self._db).press_callback_button(
            phone=str(payload["phone"]),
            chat_id=payload["chat_id"],
            message_id=int(payload["message_id"]),
            text=str(payload["text"]) if payload.get("text") else None,
        )
        if result.error is not None:
            # A miss is a refusal, not a success the queue would mark done: the
            # error already names the offered buttons.
            raise RuntimeError(result.error)
        # The press went out, so the command succeeded; a `pressed` row the database
        # refused is the row's detail (#2173), never a failed command to run again.
        said = {"detail": press_journal_note(result.journal_error)} if result.journal_error is not None else {}
        return {"phone": result.phone, "pressed_text": result.pressed_text or ""} | said

    async def _handle_dialogs_unpin_message(self, payload: dict[str, Any]) -> dict[str, Any]:
        message_id = payload.get("message_id")
        result = await TelegramActionService(self._pool).unpin_message(
            phone=str(payload["phone"]),
            chat_id=payload["chat_id"],
            message_id=int(message_id) if message_id is not None else None,
        )
        return {"phone": result.phone}

    async def _handle_dialogs_participants(self, payload: dict[str, Any]) -> dict[str, Any]:
        action_result = await TelegramActionService(self._pool).get_participants(
            phone=str(payload["phone"]),
            chat_id=payload["chat_id"],
            limit=int(payload.get("limit", 200)),
            search=str(payload.get("search", "")),
        )
        data = [
            {
                "id": p.id,
                "first_name": getattr(p, "first_name", None) or "",
                "last_name": getattr(p, "last_name", None) or "",
                "username": getattr(p, "username", None) or "",
            }
            for p in action_result.participants
        ]
        scope = f"dialogs_participants:{action_result.phone}:{payload['chat_id']}"
        search_value = str(payload.get("search", ""))
        # Only cache unfiltered (full) participant lists. A search-filtered
        # result would otherwise overwrite the shared snapshot, so later
        # no-search GETs would return only the filtered subset.
        if not search_value:
            await self._db.repos.runtime_snapshots.upsert_snapshot(
                RuntimeSnapshot(
                    snapshot_type="dialogs_participants",
                    scope=scope,
                    payload={"participants": data, "total": len(data)},
                )
            )
        result = {"phone": action_result.phone, "scope": scope, "total": len(data)}
        if search_value:
            # Search results are intentionally not cached; return them
            # inline so the client can read them via GET /telegram-commands/{id}.
            result["participants"] = data
        return result

    async def _handle_dialogs_broadcast_stats(self, payload: dict[str, Any]) -> dict[str, Any]:
        action_result = await TelegramActionService(self._pool).get_broadcast_stats(
            phone=str(payload["phone"]),
            chat_id=payload["chat_id"],
        )
        stats = action_result.stats
        fields: dict[str, Any] = {}
        for attr in ("followers", "views_per_post", "shares_per_post", "reactions_per_post", "forwards_per_post"):
            val = getattr(stats, attr, None)
            if val is not None:
                current = getattr(val, "current", None)
                previous = getattr(val, "previous", None)
                if current is not None:
                    fields[attr] = {"current": current, "previous": previous}
                else:
                    fields[attr] = str(val)
        period = getattr(stats, "period", None)
        if period is not None:
            fields["period"] = {
                "min_date": period.min_date.isoformat() if getattr(period, "min_date", None) else None,
                "max_date": period.max_date.isoformat() if getattr(period, "max_date", None) else None,
            }
        enabled_notifications = getattr(stats, "enabled_notifications", None)
        if enabled_notifications is not None:
            fields["enabled_notifications"] = enabled_notifications
        if not fields:
            fields["raw"] = str(stats)
        scope = f"dialogs_broadcast_stats:{action_result.phone}:{payload['chat_id']}"
        await self._db.repos.runtime_snapshots.upsert_snapshot(
            RuntimeSnapshot(
                snapshot_type="dialogs_broadcast_stats",
                scope=scope,
                payload={"stats": fields},
            )
        )
        return {"phone": action_result.phone, "scope": scope}

    async def _handle_dialogs_read_history(self, payload: dict[str, Any]) -> dict[str, Any]:
        limit = int(payload.get("limit", 50))
        offset_id = int(payload.get("offset_id", 0))
        action_result = await TelegramActionService(self._pool).read_history(
            phone=str(payload["phone"]),
            chat_id=payload["chat_id"],
            limit=limit,
            offset_id=offset_id,
        )
        # Dump instead of hand-listing the fields so the payload cannot drift when
        # DialogMessage gains one. dialog_id is dropped: it is per-snapshot, not
        # per-message. date is re-serialised with isoformat() because pydantic's
        # json mode emits "…Z" while snapshots already stored (and the CLI's json
        # output) use "…+00:00" — keep one format across both.
        data = []
        for m in action_result.messages:
            row = m.model_dump(exclude={"dialog_id"})
            row["date"] = m.date.isoformat()
            data.append(row)
        # Keyed on the raw chat_id (not the resolved dialog_id) so it matches the
        # scope the web handler builds from query params before enqueueing —
        # same convention as dialogs_participants / dialogs_broadcast_stats.
        scope = f"dialogs_history:{action_result.phone}:{payload['chat_id']}:{offset_id}"
        await self._db.repos.runtime_snapshots.upsert_snapshot(
            RuntimeSnapshot(
                snapshot_type="dialogs_history",
                scope=scope,
                payload={"messages": data, "total": len(data), "dialog_id": action_result.dialog_id},
            )
        )
        # The web-layer cache-hit check only expires a scope when it's read again —
        # a chat/offset nobody revisits would otherwise keep its private message
        # text in the DB forever. Piggyback the sweep on every write instead of a
        # dedicated scheduler job: as long as *any* history read happens, orphaned
        # expired rows from other chats/offsets get swept too (cycle-review #1299
        # round 3).
        await self._db.repos.runtime_snapshots.prune_expired(
            "dialogs_history", DIALOGS_HISTORY_SNAPSHOT_TTL_SECONDS
        )
        return {"phone": action_result.phone, "scope": scope, "total": len(data)}

    async def _handle_dialogs_archive(self, payload: dict[str, Any]) -> dict[str, Any]:
        return await self._set_dialog_folder(payload, folder_id=1)

    async def _handle_dialogs_unarchive(self, payload: dict[str, Any]) -> dict[str, Any]:
        return await self._set_dialog_folder(payload, folder_id=0)

    async def _set_dialog_folder(self, payload: dict[str, Any], *, folder_id: int) -> dict[str, Any]:
        result = await TelegramActionService(self._pool).set_dialog_folder(
            phone=str(payload["phone"]),
            chat_id=payload["chat_id"],
            folder_id=folder_id,
        )
        return {"phone": result.phone, "folder_id": folder_id}

    async def _handle_dialogs_mark_read(self, payload: dict[str, Any]) -> dict[str, Any]:
        max_id = payload.get("max_id")
        result = await TelegramActionService(self._pool).mark_read(
            phone=str(payload["phone"]),
            chat_id=payload["chat_id"],
            max_id=int(max_id) if max_id is not None else None,
        )
        return {"phone": result.phone}

    async def _handle_dialogs_edit_admin(self, payload: dict[str, Any]) -> dict[str, Any]:
        result = await TelegramActionService(self._pool).edit_admin(
            phone=str(payload["phone"]),
            chat_id=payload["chat_id"],
            user_id=payload["user_id"],
            is_admin=bool(payload.get("is_admin", False)),
            title=payload.get("title") or None,
        )
        # #2325: a demotion with nothing to demote sends nothing — the note rides in the row.
        return {"phone": result.phone} | ({"detail": result.note} if result.note else {})

    async def _handle_dialogs_edit_permissions(self, payload: dict[str, Any]) -> dict[str, Any]:
        result = await TelegramActionService(self._pool).edit_permissions(
            phone=str(payload["phone"]),
            chat_id=payload["chat_id"],
            user_id=payload["user_id"],
            until_date=parse_required_datetime(str(payload["until_date"])) if payload.get("until_date") else None,
            send_messages=bool(payload["send_messages"]) if "send_messages" in payload else None,
            send_media=bool(payload["send_media"]) if "send_media" in payload else None,
        )
        return {"phone": result.phone} | ({"detail": result.note} if result.note else {})

    async def _handle_dialogs_kick(self, payload: dict[str, Any]) -> dict[str, Any]:
        result = await TelegramActionService(self._pool).kick_participant(
            phone=str(payload["phone"]),
            chat_id=payload["chat_id"],
            user_id=payload["user_id"],
        )
        return {"phone": result.phone} | ({"detail": result.note} if result.note else {})

    async def _handle_dialogs_add_member(self, payload: dict[str, Any]) -> dict[str, Any]:
        result = await TelegramActionService(self._pool).add_member(
            phone=str(payload["phone"]),
            chat_id=payload["chat_id"],
            user_id=payload["user_id"],
        )
        return {"phone": result.phone}

    async def _handle_dialogs_export_invite(
        self, payload: dict[str, Any], steps: StepJournal | None = None
    ) -> dict[str, Any]:
        """A queued export is once-only (#2067, #2141): its step is marked where the request
        leaves, so a run stopped after that is not run again — a second run is a second link.
        The limits reach the service as the payload carries them: it refuses a bad one before a
        client is taken."""
        result = await TelegramActionService(self._pool).export_invite(
            phone=str(payload["phone"]),
            chat_id=payload["chat_id"],
            title=payload.get("title") or None,
            expire_date=payload.get("expire_date"),
            usage_limit=payload.get("usage_limit"),
            before_send=leaving(steps, "export_invite"),
        )
        return {"phone": result.phone, "link": result.link}

    async def _handle_dialogs_create_channel(
        self, payload: dict[str, Any], steps: StepJournal | None = None
    ) -> dict[str, Any]:
        result = await TelegramActionService(self._pool).create_channel(
            phone=str(payload["phone"]),
            title=str(payload["title"]).strip(),
            about=str(payload.get("about", "")).strip(),
            username=str(payload.get("username", "")).strip(),
            before_send=leaving(steps, "create_channel"),
        )
        return {
            "phone": result.phone,
            "channel_id": result.channel_id,
            "channel_title": result.channel_title,
            "channel_username": result.channel_username,
            "invite_link": result.invite_link,
        }
