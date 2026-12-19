from __future__ import annotations

import asyncio
import inspect
import logging
import time
from collections.abc import Awaitable, Callable
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast

from telethon_floodgate import HandledFloodWaitError, TelegramRateLimitedError
from tenacity import AsyncRetrying, RetryCallState, retry_if_exception_type
from tenacity.wait import wait_exponential

from tg_agent.config import AppConfig
from tg_agent.database import Database, DatabaseBusyError
from tg_agent.database.repositories.telegram_commands import (
    INTERRUPTED_ONCE_ONLY_ERROR,
    INTERRUPTED_ONCE_ONLY_RESULT,
    ONCE_ONLY_COMMAND_TYPES,
    STEP_JOURNALED_COMMAND_TYPES,
)
from tg_agent.live_runtime_pause import LiveRuntimePauseGate
from tg_agent.models import (  # noqa: F401  (RuntimeSnapshot re-exported for tests)
    RuntimeSnapshot,
    TelegramCommand,
    TelegramCommandStatus,
)
from tg_agent.paths import data_root
from tg_agent.runtime import wake
from tg_agent.scheduler.service import SchedulerManager
from tg_agent.services.dispatcher._constants import (
    COMMAND_STATUS_UPDATE_BUSY_RETRY_INITIAL_SEC,
    COMMAND_STATUS_UPDATE_BUSY_RETRY_MAX_SEC,
    DEFAULT_REACTION_MIN_INTERVAL_SEC,
    REACTION_MIN_INTERVAL_CEILING_SEC,
    REACTION_MIN_INTERVAL_FLOOR_SEC,
    REACTION_MIN_INTERVAL_SETTING,
)
from tg_agent.services.dispatcher._errors import TelegramCommandRetryLaterError
from tg_agent.services.dispatcher.accounts_mixin import AccountsCommandsMixin
from tg_agent.services.dispatcher.auth_mixin import AuthCommandsMixin
from tg_agent.services.dispatcher.channels_mixin import ChannelsCommandsMixin
from tg_agent.services.dispatcher.dialogs_mixin import DialogsCommandsMixin
from tg_agent.services.dispatcher.dm_mixin import DmCommandsMixin
from tg_agent.services.dispatcher.moderation_mixin import ModerationCommandsMixin
from tg_agent.services.dispatcher.notifications_mixin import NotificationsCommandsMixin
from tg_agent.services.dispatcher.photo_mixin import PhotoCommandsMixin
from tg_agent.services.dispatcher.scheduler_mixin import SchedulerCommandsMixin
from tg_agent.services.dispatcher.search_mixin import SearchCommandsMixin
from tg_agent.services.join_watch import DEFAULT_WATCH_SEC
from tg_agent.services.notification_target_service import NotificationTargetService
from tg_agent.services.step_journal import StepJournal
from tg_agent.services.telegram_actions import (
    TelegramActionMessageNotFoundError,
    TelegramActionNoMediaError,
    TelegramActionPathEscapeError,
    TelegramActionService,
)
from tg_agent.telegram.client_pool import ClientPool
from tg_agent.telegram.collector import Collector
from tg_agent.telegram.collector_types import AllCollectionClientsFloodedError, NoActiveCollectionClientsError
from tg_agent.telegram.notifier import Notifier
from tg_agent.telegram.reactions import TelegramReactionInvalidError
from tg_agent.telegram.rpc_guard import describe_rpc_failure
from tg_agent.utils.errors import error_text
from tg_agent.utils.safe_logging import elapsed_ms, query_log_fields
from tg_shared.auth import TelegramAuth

try:  # telethon is an optional dependency at test-time
    from telethon.errors import ReactionInvalidError  # pyright: ignore[reportAssignmentType]
except ImportError:  # pragma: no cover
    class ReactionInvalidError(Exception):  # type: ignore[no-redef]
        pass

if TYPE_CHECKING:
    from tg_agent.collection_queue import CollectionQueue
    from tg_agent.search.engine import SearchEngine

logger = logging.getLogger(__name__)


def _downloads_dir() -> Path:
    return data_root() / "downloads"


#: Why a command failed with a step that left and got no answer (#2141).
_UNCERTAIN_ERROR = "{}; delivery uncertain — it may already be out: check before sending it again"


# Re-exported so existing patch points keep working:
#   - constants accessed/patched as ``mod.<NAME>`` by the test suite;
#   - TelegramCommandRetryLaterError imported from this module by external code.
__all__ = [
    "TelegramCommandDispatcher",
    "TelegramCommandRetryLaterError",
    "REACTION_MIN_INTERVAL_SETTING",
    "DEFAULT_REACTION_MIN_INTERVAL_SEC",
    "REACTION_MIN_INTERVAL_FLOOR_SEC",
    "REACTION_MIN_INTERVAL_CEILING_SEC",
    "COMMAND_STATUS_UPDATE_BUSY_RETRY_INITIAL_SEC",
    "COMMAND_STATUS_UPDATE_BUSY_RETRY_MAX_SEC",
]


class TelegramCommandDispatcher(
    AuthCommandsMixin,
    AccountsCommandsMixin,
    SchedulerCommandsMixin,
    DialogsCommandsMixin,
    DmCommandsMixin,
    ChannelsCommandsMixin,
    NotificationsCommandsMixin,
    PhotoCommandsMixin,
    SearchCommandsMixin,
    ModerationCommandsMixin,
):
    """Worker-side command queue dispatcher.

    Owns the claim/dispatch/update loop and the command-status machinery; the
    per-domain ``_handle_*`` handlers live in the mixins above. A handful of
    handlers stay on this class because the test suite patches symbols
    (``TelegramActionService``, ``Notifier``, ``NotificationTargetService``)
    through *this* module's namespace, so their call sites must resolve those
    names here (#1047).
    """

    def __init__(
        self,
        db: Database,
        pool: ClientPool,
        config: AppConfig | None = None,
        collector: Collector | None = None,
        *,
        scheduler: SchedulerManager | None = None,
        auth: TelegramAuth | None = None,
        search_engine: "SearchEngine | None" = None,
        collection_queue: "CollectionQueue | None" = None,
        live_runtime_pause_gate: LiveRuntimePauseGate | None = None,
        notifier: "Notifier | None" = None,
        gateway=None,
    ):
        self._db = db
        self._pool = pool
        # Gateway-bound project (#1868): the shared gateway's control client.
        self._gateway = gateway
        self._config = config
        self._collector = collector
        self._scheduler = scheduler
        self._auth = auth
        self._search_engine = search_engine
        self._collection_queue = collection_queue
        self._live_runtime_pause_gate = live_runtime_pause_gate
        # The shared worker Notifier (same instance the collector / unified
        # dispatcher hold) so notifications.invalidate_cache can clear its
        # me-cache when the notification account changes (#832).
        self._notifier = notifier
        self._task: asyncio.Task | None = None
        self._stop_event = asyncio.Event()
        self._wake: asyncio.Event | None = None
        self._last_reaction_at_monotonic: dict[str, float] = {}

    async def start(self) -> None:
        if self._task and not self._task.done():
            return
        self._stop_event.clear()
        recovery = self._db.repos.telegram_commands.requeue_running_dialogs_on_startup()
        recovered = await recovery if inspect.isawaitable(recovery) else 0
        if recovered:
            logger.warning("Recovered %d interrupted dialogs commands on startup", recovered)
        if self._wake is None:
            self._wake = wake.subscribe(wake.TELEGRAM_COMMANDS)
        self._task = asyncio.create_task(self._run_loop(), name="telegram_command_dispatcher")

    async def stop(self) -> None:
        self._stop_event.set()
        if self._wake is not None:
            self._wake.set()  # leave an idle wait at once
            wake.unsubscribe(wake.TELEGRAM_COMMANDS, self._wake)
            self._wake = None
        if self._task and not self._task.done():
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        self._task = None

    async def _run_loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                await self._run_iteration()
            except asyncio.CancelledError:
                raise
            except Exception:
                # Last-resort guard (#1234): any non-busy failure anywhere in an
                # iteration — a non-retryable OperationalError, a busy COMMIT
                # (Database.transaction only retries BEGIN), a row→model
                # ValueError on a corrupted queue row — must not kill the task:
                # a dead dispatcher leaves every command PENDING while the
                # worker heartbeat keeps publishing. Back off and continue; the
                # structured retry/requeue handling stays in _run_iteration.
                logger.exception("telegram_command_dispatcher: iteration failed; backing off")
                await asyncio.sleep(1.0)

    async def _run_iteration(self) -> None:
        try:
            if self._live_runtime_pause_gate is not None:
                resumed = await self._live_runtime_pause_gate.wait_if_paused(
                    stop_event=self._stop_event,
                )
                if not resumed:
                    return
            if self._wake is not None:
                self._wake.clear()  # a notify from here on wakes the idle wait below
            command = await self._db.repos.telegram_commands.claim_next_command()
        except DatabaseBusyError:
            # Transient lock while claiming — never let it kill the loop
            # ("Task exception was never retrieved"). Back off and retry.
            logger.warning("telegram_command_dispatcher: DB busy while claiming command; retrying")
            await asyncio.sleep(1.0)
            return
        if command is None:
            if self._wake is not None:
                await wake.wait(self._wake, 1.0)
            else:
                await asyncio.sleep(1.0)
            return
        started_at = time.monotonic()
        is_auth_command = command.command_type.startswith("auth.")
        is_search_command = command.command_type == "search.telegram"
        phone = str(command.payload.get("phone", "")).strip()
        steps = await self._command_steps(command)
        if is_auth_command:
            logger.info(
                "telegram_auth_command start command_id=%s command_type=%s phone=%s",
                command.id,
                command.command_type,
                phone,
            )
        elif is_search_command:
            search_fields = query_log_fields(str(command.payload.get("query", "")))
            logger.info(
                "telegram_search_command start command_id=%s mode=%s limit=%s channel_id=%s "
                "query_hash=%s query_len=%d",
                command.id,
                command.payload.get("mode", "telegram"),
                command.payload.get("limit", 50),
                command.payload.get("channel_id"),
                search_fields["query_hash"],
                search_fields["query_len"],
            )
        try:
            result = await self._dispatch_journaled(command.command_type, command.payload, steps)
        except asyncio.CancelledError:
            # A once-only command interrupted before it could store its result may already
            # have happened: failed, not reset for a retry that would do it twice (#2067).
            # On the step journal the journal says which it is: a command that stopped
            # before anything left runs again and happens once (#2141).
            unknown = self._may_have_happened(steps, command.command_type)
            await self._update_command_safely(
                command.id,
                status=TelegramCommandStatus.FAILED if unknown else TelegramCommandStatus.PENDING,
                error=INTERRUPTED_ONCE_ONLY_ERROR if unknown else "cancelled while running; reset for retry",
                result_payload=INTERRUPTED_ONCE_ONLY_RESULT if unknown else None,
                log_action="failed after interruption" if unknown else "pending after cancellation",
                retry_busy=False,
            )
            raise
        except (AllCollectionClientsFloodedError, NoActiveCollectionClientsError) as exc:
            seconds = getattr(exc, "retry_after_sec", 5)
            await self._update_command_safely(
                command.id, status=TelegramCommandStatus.PENDING, payload=command.payload,
                error="Gateway unavailable or shared account waiting; original intent retained",
                run_after=datetime.now(timezone.utc) + timedelta(seconds=max(1, seconds)),
                log_action="pending for gateway recovery",
            )
        except TelegramCommandRetryLaterError as exc:
            logger.info(
                "Telegram command delayed: id=%s type=%s run_after=%s reason=%s",
                command.id,
                command.command_type,
                exc.run_after.isoformat(),
                exc.reason,
            )
            await self._update_command_safely(
                command.id,
                status=TelegramCommandStatus.PENDING,
                error=exc.reason,
                result_payload=exc.result_payload or {},
                payload=command.payload,
                run_after=exc.run_after,
                log_action="pending for retry",
            )
        except HandledFloodWaitError as exc:
            run_after = exc.info.next_available_at_utc + timedelta(seconds=1)
            logger.info(
                "Telegram command delayed by flood-wait: id=%s type=%s run_after=%s reason=%s",
                command.id,
                command.command_type,
                run_after.isoformat(),
                exc.info.detail,
            )
            await self._update_command_safely(
                command.id,
                status=TelegramCommandStatus.PENDING,
                error=exc.info.detail,
                result_payload={
                    "state": "waiting_flood_wait",
                    "operation": exc.info.operation,
                    "phone": exc.info.phone,
                    "wait_seconds": exc.info.wait_seconds,
                    "next_available_at_utc": exc.info.next_available_at_utc.isoformat(),
                    # RPC attribution (#1828): which constructor refused and
                    # whether the write was dispatched at all. Optional keys —
                    # old receipts without them stay readable.
                    "rpc": exc.info.rpc,
                    "source": exc.info.source,
                    "delivery_state": exc.info.delivery_state,
                },
                payload=command.payload,
                run_after=run_after,
                log_action="pending after flood-wait",
            )
        except TelegramRateLimitedError as exc:
            # A local refusal (#1828): one of the session owner's guards held the
            # request back before anything left — the RPC gate, a username budget,
            # a flood already known for the account. Nothing was dispatched, so
            # the command keeps its payload and runs again at the guard's own
            # deadline (#2069); as a terminal "failed" the edit was lost for good.
            # A write with an unknown outcome never takes this path: its errors
            # are not refusals and stay terminal.
            available_at = datetime.now(timezone.utc) + timedelta(seconds=exc.retry_after_sec)
            run_after = available_at + timedelta(seconds=1)
            reason = describe_rpc_failure(exc)
            logger.info(
                "Telegram command delayed by a local guard: id=%s type=%s run_after=%s reason=%s",
                command.id,
                command.command_type,
                run_after.isoformat(),
                reason,
            )
            await self._update_command_safely(
                command.id,
                status=TelegramCommandStatus.PENDING,
                error=reason,
                result_payload={
                    "state": "waiting_flood_wait",
                    "phone": exc.phone,
                    "refused_by": getattr(exc, "budget", None) or exc.category,
                    "rpc": getattr(exc, "rpc", None),
                    "retry_after_sec": exc.retry_after_sec,
                    "next_available_at_utc": available_at.isoformat(),
                    "delivery_state": "not_sent",
                },
                payload=command.payload,
                run_after=run_after,
                log_action="pending after a local guard refusal",
            )
        except (TelegramReactionInvalidError, ReactionInvalidError) as exc:
            logger.info(
                "Telegram command rejected invalid reaction: id=%s type=%s error=%s",
                command.id,
                command.command_type,
                str(exc),
            )
            await self._update_command_safely(
                command.id,
                status=TelegramCommandStatus.FAILED,
                error=error_text(exc),
                result_payload={
                    "state": "invalid_reaction",
                    "emoji": command.payload.get("emoji"),
                },
                payload=command.payload,
                log_action="failed after invalid reaction",
            )
        except Exception as exc:
            duration_ms = elapsed_ms(started_at)
            if is_auth_command:
                logger.exception(
                    "telegram_auth_command error command_id=%s command_type=%s phone=%s duration_ms=%d error=%s",
                    command.id,
                    command.command_type,
                    phone,
                    duration_ms,
                    str(exc),
                )
            elif is_search_command:
                search_fields = query_log_fields(str(command.payload.get("query", "")))
                logger.exception(
                    "telegram_search_command error command_id=%s mode=%s duration_ms=%d "
                    "error=%s query_hash=%s",
                    command.id,
                    command.payload.get("mode", "telegram"),
                    duration_ms,
                    str(exc),
                    search_fields["query_hash"],
                )
            else:
                logger.exception("Telegram command failed: id=%s type=%s", command.id, command.command_type)
            # A step that left and got no answer is why the run ended: the row says
            # the delivery is uncertain — neither a failure to retry nor a success (#2141).
            uncertain = self._may_have_happened(steps, command.command_type)
            await self._update_command_safely(
                command.id,
                status=TelegramCommandStatus.FAILED,
                error=_UNCERTAIN_ERROR.format(error_text(exc)) if uncertain else error_text(exc),
                result_payload=INTERRUPTED_ONCE_ONLY_RESULT if uncertain else None,
                payload=command.payload,
                log_action="failed after dispatch error",
            )
        else:
            if is_auth_command:
                duration_ms = elapsed_ms(started_at)
                logger.info(
                    "telegram_auth_command success command_id=%s command_type=%s phone=%s duration_ms=%d",
                    command.id,
                    command.command_type,
                    phone,
                    duration_ms,
                )
            elif is_search_command:
                duration_ms = elapsed_ms(started_at)
                result_payload = result.get("result") or {}
                logger.info(
                    "telegram_search_command success command_id=%s mode=%s duration_ms=%d "
                    "total=%s result_error=%s",
                    command.id,
                    command.payload.get("mode", "telegram"),
                    duration_ms,
                    result_payload.get("total"),
                    bool(result_payload.get("error")),
                )
            await self._update_command_safely(
                command.id,
                status=TelegramCommandStatus.SUCCEEDED,
                result_payload=self._unwrap_result_payload(result),
                payload=result.get("payload_update"),
                log_action="succeeded",
            )

    @staticmethod
    def _unwrap_result_payload(result: object) -> dict:
        """Normalize a handler return into the persisted result_payload.

        Only a few handlers wrap their output in {"result": {...}}; ~40 others
        return a flat dict. Persisting result.get("result") alone dropped every
        flat result to {} (audit #838/9, and #838/4 for search participants).
        Use the inner envelope when present, otherwise the whole dict minus the
        reserved payload_update key.
        """
        if not isinstance(result, dict):
            return {}
        if "result" in result:
            inner = result.get("result")
            return inner if isinstance(inner, dict) else {}
        return {k: v for k, v in result.items() if k != "payload_update"}

    async def _update_command_safely(
        self,
        command_id: int | None,
        *,
        status: TelegramCommandStatus,
        log_action: str,
        retry_busy: bool = True,
        **kwargs: Any,
    ) -> None:
        assert command_id is not None

        async def _update() -> None:
            await self._db.repos.telegram_commands.update_command(
                command_id,
                status=status,
                **kwargs,
            )

        def _log_busy(retry_state: RetryCallState) -> None:
            outcome = retry_state.outcome
            logger.warning(
                "telegram_command_dispatcher: DB busy while marking command %s %s: %s",
                command_id,
                log_action,
                outcome.exception() if outcome is not None else None,
            )

        try:
            if not retry_busy:
                await _update()
                return
            # tenacity вместо ручного цикла (#1132): бесконечный retry на busy с
            # экспоненциальной лестницей INITIAL, 2×, 4×… и потолком MAX — как раньше.
            retryer = AsyncRetrying(
                retry=retry_if_exception_type(DatabaseBusyError),
                wait=wait_exponential(
                    multiplier=COMMAND_STATUS_UPDATE_BUSY_RETRY_INITIAL_SEC,
                    max=COMMAND_STATUS_UPDATE_BUSY_RETRY_MAX_SEC,
                ),
                sleep=asyncio.sleep,
                before_sleep=_log_busy,
            )
            await retryer(_update)
        except DatabaseBusyError as exc:
            # Достижимо только при retry_busy=False: retryer повторяет busy бесконечно.
            logger.warning(
                "telegram_command_dispatcher: DB busy while marking command %s %s: %s",
                command_id,
                log_action,
                exc,
            )
        except Exception as exc:
            logger.warning(
                "telegram_command_dispatcher: failed to mark command %s %s: %s",
                command_id,
                log_action,
                exc,
            )

    async def _command_steps(self, command: TelegramCommand) -> StepJournal | None:
        """The step journal of a command on it — what left for Telegram and what
        it confirmed (#2141); ``None`` for any other command."""
        if command.command_type not in STEP_JOURNALED_COMMAND_TYPES or command.id is None:
            return None
        return await StepJournal.load(self._db.repos.telegram_commands, command.id)

    @staticmethod
    def _may_have_happened(steps: StepJournal | None, command_type: str) -> bool:
        """Whether a run that ended may already have happened (#2067): its journal
        says a step left and was not answered, or — without a journal — the
        command is once-only."""
        if steps is not None:
            return bool(steps.unsettled())
        return command_type in ONCE_ONLY_COMMAND_TYPES

    async def _dispatch_journaled(
        self, command_type: str, payload: dict[str, Any], steps: StepJournal | None
    ) -> dict[str, Any]:
        """``_dispatch`` with the run's step journal settled by whatever ends the
        run (#2141): a refused step is dropped — nothing left, it may run again —
        and a step that got no answer stays marked, its delivery unknown."""
        try:
            if steps is None:
                return await self._dispatch(command_type, payload)
            return await self._dispatch_steps(command_type, payload, steps)
        except BaseException as exc:
            if steps is not None:
                await steps.failed(exc)
            raise

    async def _dispatch_steps(self, command_type: str, payload: dict[str, Any], steps: StepJournal) -> dict[str, Any]:
        """A command on the step journal: its handler gets the journal and marks
        the steps it sends through it (#2141)."""
        handler = getattr(self, f"_handle_{command_type.replace('.', '_')}", None)
        if not callable(handler):
            raise RuntimeError(f"Unsupported telegram command: {command_type}")
        journaled = cast("Callable[[dict[str, Any], StepJournal], Awaitable[dict[str, Any]]]", handler)
        return await journaled(payload, steps)

    async def _dispatch(self, command_type: str, payload: dict[str, Any]) -> dict[str, Any]:
        if self._gateway is not None:
            if command_type.startswith("auth."):
                auth_payload = dict(payload)
                for field in ("code", "password_2fa", "session_string"):
                    if field in payload:
                        payload[field] = ""
                result = await self._gateway.auth(command_type.split(".", 1)[1], auth_payload)
                await self._gateway_refresh()
                return {"result": result, "payload_update": {key: value for key, value in payload.items()
                                                            if key not in {"code", "password_2fa"}}}
            if command_type in {"accounts.toggle", "accounts.delete", "accounts.set_primary"}:
                from tg_agent.gateway.catalog import ProjectAccountCatalog

                catalog = ProjectAccountCatalog(self._db, self._gateway)
                account_id = int(payload["account_id"])
                if command_type == "accounts.delete":
                    await catalog.detach(account_id)
                    result = {"account_id": account_id, "deleted": True, "client_removed": True}
                elif command_type == "accounts.set_primary":
                    await catalog.update(account_id, primary=True)
                    result = {"account_id": account_id, "is_primary": True}
                else:
                    # The project's own switch (#2242) — the one the CLI and the agent tool
                    # flip — never the conjunction the mirror shows.
                    after = (await catalog.toggle(account_id))[1]
                    result = {"account_id": account_id, "is_active": after["active"],
                              "project_active": after["project"], "shared_active": after["shared"]}
                await self._pool.initialize()
                return result
            if command_type == "accounts.connect":
                await self._pool.initialize()
                info = await self._pool.get_users_info(include_avatar=False)
                row = next(item for item in info if item.phone == payload["phone"])
                return {"phone": row.phone, "is_premium": row.is_premium}
        handler_name = f"_handle_{command_type.replace('.', '_')}"
        handler = cast(
            "Callable[[dict[str, Any]], Awaitable[dict[str, Any]]] | None",
            getattr(self, handler_name, None),
        )
        if not callable(handler):
            raise RuntimeError(f"Unsupported telegram command: {command_type}")
        return await handler(payload)

    async def _gateway_refresh(self) -> None:
        from tg_agent.gateway.catalog import ProjectAccountCatalog

        # Only the gateway branch of _dispatch calls this.
        assert self._gateway is not None, "gateway refresh asked without a gateway"
        await ProjectAccountCatalog(self._db, self._gateway).refresh()
        await self._pool.initialize()

    async def _get_client(self, phone: str):
        result = await self._pool.get_native_client_by_phone(phone)
        if result is None:
            raise RuntimeError("client unavailable")
        return result

    def _pool_method(self, name: str) -> Any | None:
        instance_attrs = getattr(self._pool, "__dict__", {})
        if isinstance(instance_attrs, dict) and name in instance_attrs:
            candidate = instance_attrs[name]
        elif callable(getattr(type(self._pool), name, None)):
            candidate = getattr(self._pool, name)
        else:
            return None
        return candidate if callable(candidate) else None

    def _notification_target_service(self) -> NotificationTargetService:
        from tg_agent.database.bundles import NotificationBundle

        return NotificationTargetService(NotificationBundle.from_database(self._db), self._pool)

    async def _handle_dialogs_join(self, payload: dict[str, Any]) -> dict[str, Any]:
        # The dispatcher's journal backs the join limit, as for the CLI (#2154). The
        # watch rides the same funnel (#2187): the window subscribes before the request
        # leaves (#2188) and the verdict lands on the command's row.
        result = await TelegramActionService(self._pool, self._db).join_dialog(
            phone=str(payload["phone"]),
            target=payload["target"],
            force=bool(payload.get("force", False)),
            watch_sec=float(payload.get("watch", DEFAULT_WATCH_SEC)),
            auto_press=bool(payload.get("auto_press", True)),
        )
        # The join happened, so the command succeeded — and the row says what its
        # record lacks, in the key the queue status prints: a `failed` row reads as
        # a join to run again (#2116, #2173).
        notes = [*result.notes()]
        if result.watch is not None:
            notes.append(result.watch.line)
            notes.extend(result.watch.problems)
        if result.watch_error is not None:
            notes.append(f"the watch window failed: {result.watch_error}")
        if result.pressed_text is not None:
            notes.append(f"auto-pressed {result.pressed_text!r} on the challenge's button (#2297)")
        return {
            "phone": result.phone,
            "target": result.target,
            "via_invite": result.via_invite,
            "status": result.status,
        } | ({"detail": " ".join(notes)} if notes else {})

    async def _handle_dialogs_download_media(self, payload: dict[str, Any]) -> dict[str, Any]:
        phone = str(payload["phone"])
        try:
            output_dir = await asyncio.to_thread(_downloads_dir)
            result = await TelegramActionService(self._pool).download_media(
                phone=phone,
                chat_id=payload["chat_id"],
                message_id=int(payload["message_id"]),
                output_dir=output_dir,
                operation_prefix="dispatcher_dialogs_download_media",
            )
            return {"phone": result.phone, "path": result.path}
        except HandledFloodWaitError as exc:
            raise RuntimeError(f"flood_wait:{exc.info.wait_seconds}") from exc
        except TelegramActionMessageNotFoundError as exc:
            raise RuntimeError("message_not_found") from exc
        except TelegramActionNoMediaError as exc:
            raise RuntimeError("no_media") from exc
        except TelegramActionPathEscapeError as exc:
            raise RuntimeError("path_escape") from exc

    async def _handle_notifications_test(self, payload: dict[str, Any]) -> dict[str, Any]:
        from tg_agent.database.bundles import NotificationBundle

        target_service = self._notification_target_service()
        notifier = Notifier(target_service, None, NotificationBundle.from_database(self._db))
        text = str(payload.get("text") or "").strip() or "✅ Тест уведомлений: соединение установлено"
        ok = await notifier.notify(text)
        if not ok:
            raise RuntimeError("notification_test_failed")
        return {"sent": True}
