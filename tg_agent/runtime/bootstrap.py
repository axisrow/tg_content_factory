"""Service assembly, startup recovery and shutdown shared by all runtimes."""

from __future__ import annotations

import asyncio
import inspect
import logging
import os
import secrets
import time
from typing import cast

from tg_agent.agent.manager import AgentManager
from tg_agent.collection_queue import CollectionQueue
from tg_agent.config import AppConfig, resolve_session_encryption_secret
from tg_agent.database import Database
from tg_agent.database.bundles import (
    AccountBundle,
    ChannelBundle,
    CollectionBundle,
    NotificationBundle,
    PhotoLoaderBundle,
    PipelineBundle,
    SchedulerBundle,
    SearchBundle,
    SearchQueryBundle,
)
from tg_agent.database.repositories.accounts import AccountSessionDecryptError
from tg_agent.live_runtime_pause import LiveRuntimePauseGate
from tg_agent.models import DmMessage, IncomingDm
from tg_agent.runtime.container import RuntimeClientPool, RuntimeCollector, RuntimeContainer, RuntimeScheduler
from tg_agent.runtime.log_handler import LogBuffer
from tg_agent.runtime.snapshots import SnapshotClientPool, SnapshotCollector, SnapshotSchedulerManager
from tg_agent.scheduler.service import SchedulerManager
from tg_agent.search.ai_search import AISearchEngine
from tg_agent.search.engine import SearchEngine
from tg_agent.services.notification_target_service import NotificationTargetService
from tg_agent.services.photo_auto_upload_service import PhotoAutoUploadService
from tg_agent.services.photo_publish_service import PhotoPublishService
from tg_agent.services.photo_task_service import PhotoTaskService
from tg_agent.services.ping_monitor_service import PingMonitorService
from tg_agent.services.seeding_publisher import SeedingPublisherService
from tg_agent.services.task_enqueuer import TaskEnqueuer
from tg_agent.services.telegram_actions import TelegramActionService
from tg_agent.services.telegram_command_dispatcher import TelegramCommandDispatcher
from tg_agent.services.unified_dispatcher import UnifiedDispatcher
from tg_agent.settings_utils import parse_int_setting
from tg_agent.telegram.client_pool import ClientPool
from tg_agent.telegram.collector import Collector
from tg_agent.telegram.dm_catchup import DmCatchupService
from tg_agent.telegram.dm_listener import DmListener, IncomingDmEvent
from tg_agent.telegram.notifier import Notifier
from tg_agent.test_db import resolve_startup_db_path
from tg_agent.utils.asyncio import make_log_task_exception_callback
from tg_shared.auth import TelegramAuth

# Module logger (``tg_agent.runtime.bootstrap``). Until #1720 wave 3 this used the
# historical ``tg_agent.web.bootstrap`` category; operator log filters keyed on
# it (or on the ``tg_agent.web`` hierarchy, now ``tg_webui``) need updating.
logger = logging.getLogger(__name__)
_is_dev = os.environ.get("ENV", "PROD").upper() == "DEV"
_POOL_INIT_TIMEOUT = 20
_POOL_RETRY_INTERVAL_SEC = 60.0
_SHUTDOWN_DEFAULT_TIMEOUT = 15.0
_SHUTDOWN_COLLECTION_QUEUE_TIMEOUT = 140.0
_log_task_exception = make_log_task_exception_callback(
    logger,
    level="warning",
    message="startup background task %s failed",
)


async def _persist_incoming_dm(db, dm: IncomingDmEvent) -> None:
    """Персист колбэка слушателя DM: архив обеих сторон (#1453) + журнал.

    Архив `dm_messages` — вечное хранение без TTL, обе стороны. Журнал
    `incoming_dms` (TTL 24ч, планка приватности черновик-ассистента) —
    только входящие: исходящие никогда не получают черновик, processed=0
    им не положен по смыслу этапа 2.4.
    """
    if dm.chat_id is None or dm.message_id is None:
        # Без (chat_id, message_id) запись не идемпотентна — UNIQUE-ключ
        # журнала неполный; такое событие пропускаем с предупреждением.
        logger.warning(
            "dm_storage: DM without chat_id/message_id from %s; skipping", dm.phone
        )
        return
    await db.repos.dm_messages.record(
        DmMessage(
            phone=dm.phone,
            chat_id=dm.chat_id,
            message_id=dm.message_id,
            out=dm.out,
            text=dm.text,
            message_date=dm.message_date,
            received_at=dm.received_at,
        )
    )
    if dm.out:
        return
    await db.repos.incoming_dms.record(
        IncomingDm(
            phone=dm.phone,
            chat_id=dm.chat_id,
            message_id=dm.message_id,
            text=dm.text,
            message_date=dm.message_date,
            received_at=dm.received_at,
        )
    )


def _connected_pool_count(pool: object) -> int:
    clients = getattr(pool, "clients", {})
    try:
        return len(clients)
    except TypeError:
        return 0


async def _retry_telegram_pool_until_connected(container: RuntimeContainer) -> None:
    pool = cast(ClientPool, container.pool)
    while _connected_pool_count(pool) == 0 and getattr(
        container, "shutting_down", False
    ) is not True:
        try:
            await asyncio.wait_for(
                asyncio.sleep(_POOL_RETRY_INTERVAL_SEC),
                timeout=_POOL_RETRY_INTERVAL_SEC + 1,
            )
        except asyncio.CancelledError:
            raise
        if (
            getattr(container, "shutting_down", False) is True
            or _connected_pool_count(pool) > 0
        ):
            return
        try:
            await asyncio.wait_for(pool.initialize(), timeout=_POOL_INIT_TIMEOUT)
        except asyncio.TimeoutError:
            logger.warning(
                "startup: telegram pool retry timed out after %ds; connected_count=0",
                _POOL_INIT_TIMEOUT,
            )
        except AccountSessionDecryptError as exc:
            logger.warning(
                "startup: telegram pool retry degraded by session decrypt failure "
                "resource=%s identifier=%s status=%s action=%s",
                exc.resource,
                exc.identifier,
                exc.status,
                exc.action,
            )
        except Exception:
            logger.exception("startup: telegram pool retry failed")
        else:
            connected_count = _connected_pool_count(pool)
            if connected_count > 0:
                logger.info(
                    "startup: telegram pool recovered after retry; connected_count=%d",
                    connected_count,
                )
                return


def _schedule_telegram_pool_retry(container: RuntimeContainer) -> None:
    bg_tasks = getattr(container, "bg_tasks", None)
    if not isinstance(bg_tasks, set):
        bg_tasks = set()
        container.bg_tasks = bg_tasks
    for task in bg_tasks:
        if not task.done() and task.get_name() == "telegram_pool_reconnect_retry":
            return
    task = asyncio.create_task(
        _retry_telegram_pool_until_connected(container),
        name="telegram_pool_reconnect_retry",
    )
    bg_tasks.add(task)
    task.add_done_callback(bg_tasks.discard)


async def load_telegram_credentials(db: Database, config: AppConfig) -> tuple[int, str]:
    api_id = config.telegram.api_id
    api_hash = config.telegram.api_hash
    if api_id == 0 or not api_hash:
        stored_id = await db.get_setting("tg_api_id")
        stored_hash = await db.get_setting("tg_api_hash")
        if stored_id and stored_hash:
            api_id = parse_int_setting(
                stored_id,
                setting_name="tg_api_id",
                default=0,
                logger=logger,
            )
            api_hash = stored_hash
    return api_id, api_hash


async def build_worker_container(config: AppConfig, *, log_buffer: LogBuffer) -> RuntimeContainer:
    """Assemble a live runtime without creating any web presentation state."""
    return await build_runtime_container(config, log_buffer=log_buffer, runtime_mode="worker")


async def build_runtime_container(
    config: AppConfig,
    *,
    log_buffer: LogBuffer,
    runtime_mode: str = "worker",
) -> RuntimeContainer:
    # The dev timing marks are taken unconditionally: a clock read is cheaper
    # than a second spelling of each guard for the type checker.
    t_build = time.monotonic()

    # #1770: absent real DB -> fixture test DB + "test mode is on" warning
    # (TGCF_DISABLE_TEST_DB_FALLBACK=1 restores the previous behavior).
    config.database.path = await resolve_startup_db_path(config)
    db = Database(
        config.database.path,
        session_encryption_secret=resolve_session_encryption_secret(config),
        read_pool_size=config.database.read_pool_size,
        cache_size_kb=config.database.cache_size_kb,
        mmap_size_mb=config.database.mmap_size_mb,
    )
    t1 = time.monotonic()
    await db.initialize()
    if _is_dev:
        logger.info("startup/build: db_init %.2fs", time.monotonic() - t1)

    repos = db.repos
    account_bundle = AccountBundle(repos.accounts)
    channel_bundle = ChannelBundle(repos.channels, repos.channel_stats, repos.tasks, repos.join_log)
    collection_bundle = CollectionBundle(
        repos.channels,
        repos.messages,
        repos.filters,
        repos.settings,
        repos.search_queries,
        repos.tasks,
        repos.channel_stats,
    )
    notification_bundle = NotificationBundle(
        repos.accounts,
        repos.settings,
        repos.notification_bots,
    )
    pipeline_bundle = PipelineBundle.from_database(db)
    photo_loader_bundle = PhotoLoaderBundle(repos.photo_loader)
    # from_database() runs the numpy probe that sets numpy_available — the
    # positional constructor leaves it False, disabling semantic/hybrid search
    # for the whole web/worker process (audit #837/2).
    search_bundle = SearchBundle.from_database(db)
    scheduler_bundle = SchedulerBundle(
        repos.settings,
        repos.search_queries,
        repos.tasks,
        repos.search_log,
    )

    session_secret = await db.get_setting("session_secret_key")
    if not session_secret:
        session_secret = secrets.token_hex(32)
        await db.set_setting("session_secret_key", session_secret)

    api_id, api_hash = await load_telegram_credentials(db, config)
    auth = TelegramAuth(api_id, api_hash, proxy=config.telegram_runtime.proxy)
    pool: RuntimeClientPool
    search_pool: ClientPool | None
    gateway_client = None
    if runtime_mode == "worker":
        relay = None
        if isinstance(config.gateway, dict) and config.gateway:
            # The shared gateway owns the connections (#1868): this worker runs
            # its Telegram requests over the gateway's relay, natively.
            from tg_agent.gateway.catalog import connect_project

            gateway_client = await connect_project(config, db)
            relay = gateway_client.connection
        pool = ClientPool(
            auth, db, config.scheduler.max_flood_wait_sec,
            runtime_config=config.telegram_runtime,
            relay=relay,
        )
    else:
        pool = SnapshotClientPool(db)
        await pool.refresh()
    pool_for_live_typed_services = cast(ClientPool, pool)
    notification_target_service = NotificationTargetService(notification_bundle, pool_for_live_typed_services)
    photo_publish_service = PhotoPublishService(pool_for_live_typed_services, db=db)
    photo_task_service = PhotoTaskService(photo_loader_bundle, photo_publish_service)
    photo_auto_upload_service = PhotoAutoUploadService(photo_loader_bundle, photo_publish_service)
    notifier = None
    collection_queue = None
    unified_dispatcher = None
    telegram_command_dispatcher = None
    dm_listener = None
    dm_catchup = None
    agent_manager = None
    ping_monitor_service: PingMonitorService | None = None
    seeding_publisher: SeedingPublisherService | None = None
    live_runtime_pause_gate = LiveRuntimePauseGate() if runtime_mode == "worker" else None
    collector: RuntimeCollector
    if runtime_mode == "worker":
        live_pool = cast(ClientPool, pool)
        # Dormant-DM pings (#1415): live history reads + sends through the same
        # TelegramActionService path as `dialogs read/send` — worker-only,
        # web snapshots never open Telegram connections.
        live_actions = TelegramActionService(live_pool, db=db)
        ping_monitor_service = PingMonitorService(
            db.repos.ping_monitors,
            live_actions,
            auto_reply_guard=_gateway_auto_reply_guard(db, gateway_client) if gateway_client else None,
        )
        # Chat-seeding publisher (#1757): SEED_DUE sends through the same
        # TelegramActionService path (`dialogs send`) — worker-only.
        seeding_publisher = SeedingPublisherService(db, live_actions)
        notifier = Notifier(
            notification_target_service, config.notifications.admin_chat_id, notification_bundle
        )
        collector = Collector(
            live_pool,
            db,
            config.scheduler,
            notifier,
            live_runtime_pause_gate=live_runtime_pause_gate,
        )
        live_collector = cast(Collector, collector)
        collection_queue = CollectionQueue(
            live_collector,
            channel_bundle,
            live_runtime_pause_gate=live_runtime_pause_gate,
        )
        search_pool = live_pool
    else:
        snapshot_collector = SnapshotCollector(db)
        await snapshot_collector.refresh()
        collector = snapshot_collector
        search_pool = None
    search_engine = SearchEngine(search_bundle, search_pool, config=config)
    ai_search = AISearchEngine(config.llm, search_bundle)
    search_query_bundle = SearchQueryBundle(repos.search_queries, repos.messages, repos.channels)

    from tg_agent.services.collection_service import CollectionService

    collection_service = CollectionService(channel_bundle, cast(Collector, collector), collection_queue)
    task_enqueuer = TaskEnqueuer(db, collection_service)

    from tg_agent.services.provider_service import RuntimeProviderRegistry

    # Snapshot the process env once here and inject it: the registry no longer
    # reads os.environ itself (root-cause fix for the #1050 parallel flake).
    llm_provider_service = RuntimeProviderRegistry(db, config, env=dict(os.environ))
    await llm_provider_service.load_db_providers()

    scheduler: RuntimeScheduler
    if runtime_mode == "worker":
        live_pool = cast(ClientPool, pool)
        live_collector = cast(Collector, collector)
        unified_dispatcher = UnifiedDispatcher(
            live_collector,
            channel_bundle,
            repos.tasks,
            sq_bundle=search_query_bundle,
            photo_task_service=photo_task_service,
            photo_auto_upload_service=photo_auto_upload_service,
            ping_monitor_service=ping_monitor_service,
            seeding_publisher=seeding_publisher,
            search_engine=search_engine,
            pipeline_bundle=pipeline_bundle,
            db=db,
            client_pool=live_pool,
            notifier=notifier,
            config=config,
            llm_provider_service=llm_provider_service,
            live_runtime_pause_gate=live_runtime_pause_gate,
        )
        scheduler = SchedulerManager(
            config.scheduler,
            scheduler_bundle=scheduler_bundle,
            search_query_bundle=search_query_bundle,
            task_enqueuer=task_enqueuer,
            pipeline_bundle=pipeline_bundle,
            warm_dialogs_callback=live_pool.warm_all_dialogs,
            live_runtime_pause_gate=live_runtime_pause_gate,
            resolve_backoff_callback=live_pool.get_resolve_username_backoff_remaining_sec,
        )
        telegram_command_dispatcher = TelegramCommandDispatcher(
            db,
            live_pool,
            config,
            live_collector,
            scheduler=scheduler,
            auth=auth,
            search_engine=search_engine,
            collection_queue=collection_queue,
            live_runtime_pause_gate=live_runtime_pause_gate,
            notifier=notifier,
            gateway=gateway_client,
        )
        # Worker-only (#1426): `serve` (embedded worker) and a standalone
        # `worker` must never both listen on the same accounts, so web mode
        # gets no listener at all.
        if isinstance(config.gateway, dict) and config.gateway:
            from tg_agent.gateway.event_consumer import GatewayEventConsumer

            dm_listener = GatewayEventConsumer(live_pool, db, gateway_client)
        else:
            dm_catchup = DmCatchupService(live_pool, db)
            dm_listener = DmListener(
                live_pool, db, event_callback=lambda dm: _persist_incoming_dm(db, dm),
                catchup=dm_catchup,
            )
        agent_manager = AgentManager(
            db,
            config,
            client_pool=live_pool,
            scheduler_manager=scheduler,
            live_runtime_pause_gate=live_runtime_pause_gate,
        )
    else:
        scheduler = SnapshotSchedulerManager(db, config.scheduler.collect_interval_minutes)
        await scheduler.load_settings()

    from tg_agent.services.translation_service import TranslationService

    translation_provider_service = llm_provider_service
    translation_service = TranslationService(db, provider_service=translation_provider_service)

    if _is_dev:
        logger.info("startup/build: container_build %.2fs", time.monotonic() - t_build)

    from tg_agent.plugin_api import start_plugins

    plugins = await start_plugins(db, config, pool, scheduler)
    return RuntimeContainer(
        plugins=plugins,
        runtime_mode=runtime_mode,
        config=config,
        db=db,
        repos=repos,
        account_bundle=account_bundle,
        channel_bundle=channel_bundle,
        collection_bundle=collection_bundle,
        notification_bundle=notification_bundle,
        pipeline_bundle=pipeline_bundle,
        photo_loader_bundle=photo_loader_bundle,
        search_bundle=search_bundle,
        scheduler_bundle=scheduler_bundle,
        search_query_bundle=search_query_bundle,
        auth=auth,
        pool=pool,
        notification_target_service=notification_target_service,
        notifier=notifier,
        photo_publish_service=photo_publish_service,
        photo_task_service=photo_task_service,
        photo_auto_upload_service=photo_auto_upload_service,
        collector=collector,
        collection_queue=collection_queue,
        task_enqueuer=task_enqueuer,
        unified_dispatcher=unified_dispatcher,
        telegram_command_dispatcher=telegram_command_dispatcher,
        dm_listener=dm_listener,
        dm_catchup=dm_catchup,
        ping_monitor_service=ping_monitor_service,
        seeding_publisher=seeding_publisher,
        search_engine=search_engine,
        ai_search=ai_search,
        scheduler=scheduler,
        log_buffer=log_buffer,
        session_secret=session_secret,
        bg_tasks=set(),
        live_runtime_pause_gate=live_runtime_pause_gate,
        agent_manager=agent_manager,
        translation_service=translation_service,
        llm_provider_service=llm_provider_service,
        shutting_down=False,
    )


async def _recover_startup_state(
    container: RuntimeContainer,
    *,
    runtime_mode: str,
    t_start: float,
) -> None:
    # Startup recovery resets RUNNING rows on the shared SQLite file. In a split
    # deploy (serve --no-worker + separate worker) a web restart must NOT touch
    # the live worker's in-flight photo/generation/command rows, or it corrupts
    # them (false failures, re-sent posts). Gate ALL recovery on worker mode
    # (audit #836/2).
    if runtime_mode == "worker":
        photo_recovered = await container.photo_task_service.recover_running()
        if photo_recovered:
            logger.warning("Requeued %d interrupted photo tasks on startup", photo_recovered)
        gr_recovered = await container.db.repos.generation_runs.reset_running_on_startup()
        if gr_recovered:
            logger.warning("Reset %d stuck generation_runs to 'failed' on startup", gr_recovered)
        draft_recovered = await container.db.repos.dm_reply_drafts.reset_sending_on_startup()
        if draft_recovered:
            logger.warning(
                "Released %d abandoned DM reply drafts from 'sending' on startup", draft_recovered
            )
        tc_recovered = await container.db.repos.telegram_commands.reset_running_on_startup()
        if tc_recovered:
            logger.warning(
                "Settled %d stuck telegram_commands on startup: requeued, or — for a once-only "
                "command that may already have happened — failed, not run again (#2067)",
                tc_recovered,
            )
        # #2209 (2b): a process that died between the ledger reservation and the
        # send left a row with no confirmed-delivery stamp — released here, so the
        # quiet-pass rescan repeats the alert exactly once (a duplicate the owner
        # accepted). Confirmed rows are delivery records and are never released.
        ledger_released = await container.db.repos.notified_messages.release_unconfirmed()
        if ledger_released:
            logger.warning(
                "Released %d unconfirmed notification reservations on startup: the process "
                "died between the reserve and the send (#2209) — the quiet-pass rescan "
                "redelivers them, a duplicate the owner accepted",
                ledger_released,
            )
        if container.seeding_publisher is not None:
            seed_stuck = await container.seeding_publisher.reconcile_on_startup()
            if seed_stuck:
                logger.warning(
                    "Seeding reconcile: %d replicas stuck in 'sending' failed on startup",
                    seed_stuck,
                )
    logger.info("startup: recovery done (%.1fs)", time.monotonic() - t_start)


def _pool_is_relayed(pool) -> bool:
    """A pool on an owner's relay needs no local API credentials (#1868)."""
    return vars(pool).get("_relay") is not None if hasattr(pool, "__dict__") else False


def _gateway_auto_reply_guard(db, gateway_client):
    """May this project send automatic messages in a dialog? The gateway says who holds
    the claim; the guard decides and words a refusal (#2340)."""
    from tg_agent.gateway.catalog import auto_reply_guard

    return auto_reply_guard(db, gateway_client)


async def _initialize_startup_telegram_pool(
    container: RuntimeContainer,
    *,
    runtime_mode: str,
    t_start: float,
) -> None:
    t1 = time.monotonic()

    if runtime_mode == "worker" and (container.auth.is_configured or _pool_is_relayed(container.pool)):
        pool = cast(ClientPool, container.pool)
        telegram_pool_degraded = False
        try:
            await asyncio.wait_for(pool.initialize(), timeout=_POOL_INIT_TIMEOUT)
        except asyncio.TimeoutError:
            logger.warning(
                "startup: telegram pool timed out after %ds — continuing without full init",
                _POOL_INIT_TIMEOUT,
            )
        except AccountSessionDecryptError as exc:
            telegram_pool_degraded = True
            logger.warning(
                "startup: telegram pool degraded by session decrypt failure "
                "resource=%s identifier=%s status=%s action=%s — continuing",
                exc.resource,
                exc.identifier,
                exc.status,
                exc.action,
            )
        connected_count = _connected_pool_count(pool)
        if connected_count == 0:
            telegram_pool_degraded = True
            logger.warning(
                "startup: telegram pool degraded; connected_count=0 — pending collection tasks "
                "will stay in DB until a client connects"
            )
            if container.collection_queue is not None:
                _schedule_telegram_pool_retry(container)
        # Warm entity cache + preferred_phone map for all accounts in background.
        # Store the task so the collector can wait on it during a race condition.
        if not telegram_pool_degraded and hasattr(pool, "warm_all_dialogs"):
            # Startup only: skip accounts whose full sweep is already cached.
            # The periodic refresh job deliberately does NOT pass this (#1043).
            _warm_task = asyncio.create_task(
                pool.warm_all_dialogs(skip_already_swept=True),
                name="warm_all_dialogs_startup",
            )
            _warm_task.add_done_callback(_log_task_exception)
            pool._warming_task = _warm_task
    logger.info("startup: telegram pool done (%.1fs)", time.monotonic() - t_start)
    if _is_dev:
        logger.info("startup/start: telegram_pool %.2fs", time.monotonic() - t1)


async def _start_collection_queue(
    container: RuntimeContainer,
    *,
    runtime_mode: str,
    t_start: float,
) -> None:
    if runtime_mode == "worker" and container.collection_queue is not None:
        # The stored pause is restored whatever the pool looks like (#2031): a
        # worker that starts without a connected client restores it too, so the
        # client the pool retry brings up finds the queue already paused. It is
        # restored ahead of the ingest, or a PENDING row would be buffered first.
        if (await container.db.repos.settings.get_setting("collection_queue_paused")) == "1":
            container.collection_queue.pause()
            logger.info("Collection queue restored to paused state from settings")
        if (
            container.auth.is_configured or _pool_is_relayed(container.pool)
        ) and _connected_pool_count(container.pool) == 0:
            logger.warning(
                "Skipping startup collection requeue because telegram pool has no connected clients"
            )
        else:
            requeued = await container.collection_queue.requeue_startup_tasks()
            if requeued:
                logger.info("Re-enqueued %d pending collection tasks on startup", requeued)
        # Periodically re-check the DB for new PENDING tasks created by the
        # web container in split / embedded-worker setups (CollectionService
        # falls back to a DB-only insert when collection_queue is None).
        container.collection_queue.start_db_pull()
        # Pending join requests are followed without a collection pass (#2187): the
        # queue's gate asks only when a pass reaches the chat, this loop asks every
        # five minutes in the always-on worker process, so an approval that lands
        # between passes reaches the journal the same way.
        _sweep = asyncio.create_task(_sweep_join_requests(container), name="join_request_sweep")
        _sweep.add_done_callback(_log_task_exception)
        container.bg_tasks.add(_sweep)
    logger.info("startup: collection queue done (%.1fs)", time.monotonic() - t_start)


_JOIN_REQUEST_SWEEP_SEC = 300.0


async def _sweep_join_requests(container: RuntimeContainer) -> None:
    """Follow the join requests that still wait for an admin, every five minutes
    (#2187): an approval between collection passes is journaled where the queue would
    journal it, and a mute the anti-bot left is said by the standing it answers.

    Like every other loop of the worker it waits while an agent uses the live runtime:
    the sweep asks Telegram too. A problem is said once and again when it changes — a
    pair that stays uncheckable (an account that is off, a chat that keeps refusing) is
    not a warning every five minutes."""
    from tg_agent.services.join_watch import sweep_pending_requests

    said: tuple[str, ...] = ()
    while True:
        gate = container.live_runtime_pause_gate
        if gate is not None:
            await gate.wait_if_paused()
        try:
            problems = await sweep_pending_requests(container.pool, container.db.repos.join_log)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("join request sweep failed")
        else:
            if tuple(problems) != said:
                said = tuple(problems)
                for problem in problems:
                    logger.warning("join request sweep: %s", problem)
        await asyncio.sleep(_JOIN_REQUEST_SWEEP_SEC)


async def _start_dispatchers_ai_and_agent(
    container: RuntimeContainer,
    *,
    runtime_mode: str,
    t_start: float,
) -> float | None:
    t1 = time.monotonic()

    if runtime_mode == "worker" and container.unified_dispatcher is not None:
        result = container.unified_dispatcher.start()
        if inspect.isawaitable(result):
            await result
    telegram_command_dispatcher = getattr(container, "telegram_command_dispatcher", None)
    if runtime_mode == "worker" and telegram_command_dispatcher is not None:
        start = getattr(telegram_command_dispatcher, "start", None)
        if callable(start):
            result = start()
            if inspect.isawaitable(result):
                await result
    dm_listener = getattr(container, "dm_listener", None)
    if runtime_mode == "worker" and dm_listener is not None:
        start = getattr(dm_listener, "start", None)
        if callable(start):
            result = start()
            if inspect.isawaitable(result):
                await result
    logger.info("startup: dispatcher done (%.1fs)", time.monotonic() - t_start)
    container.ai_search.initialize()
    logger.info("startup: ai_search done (%.1fs)", time.monotonic() - t_start)
    if runtime_mode == "worker" and container.agent_manager is not None:
        await container.agent_manager.refresh_settings_cache(preflight=True)
        container.agent_manager.initialize()
    logger.info("startup: agent_manager done (%.1fs)", time.monotonic() - t_start)
    if _is_dev:
        logger.info("startup/start: dispatcher+ai+agent %.2fs", time.monotonic() - t1)
        t1 = time.monotonic()
    return t1 if _is_dev else None


async def _start_scheduler(
    container: RuntimeContainer,
    *,
    runtime_mode: str,
    t_start: float,
) -> None:
    if runtime_mode == "worker":
        scheduler = cast(SchedulerManager, container.scheduler)
        await scheduler.load_settings()
        autostart = await container.db.get_setting("scheduler_autostart")
        if autostart == "1":
            logger.info("Auto-starting scheduler (scheduler_autostart=1)")
            await scheduler.start()
    logger.info("startup: scheduler done (%.1fs)", time.monotonic() - t_start)


async def start_container(container: RuntimeContainer) -> None:
    t_start = time.monotonic()
    runtime_mode = getattr(container, "runtime_mode", "worker")

    await _recover_startup_state(container, runtime_mode=runtime_mode, t_start=t_start)
    await _initialize_startup_telegram_pool(
        container,
        runtime_mode=runtime_mode,
        t_start=t_start,
    )
    await _start_collection_queue(container, runtime_mode=runtime_mode, t_start=t_start)
    scheduler_dev_started_at = await _start_dispatchers_ai_and_agent(
        container,
        runtime_mode=runtime_mode,
        t_start=t_start,
    )
    await _start_scheduler(
        container,
        runtime_mode=runtime_mode,
        t_start=t_start,
    )
    # Approval queue (#1314): a non-empty queue means discovery is waiting on a
    # human — log it so the source doesn't silently vanish from view.
    pending = await container.db.repos.channels.list_pending_approval()
    if pending:
        logger.info(
            "startup: %d channel(s) await approval (approval_state='pending') — "
            "see `channel pending-list`",
            len(pending),
        )
    logger.info("startup: READY (total %.1fs)", time.monotonic() - t_start)
    if _is_dev and scheduler_dev_started_at is not None:
        logger.info("startup/start: scheduler %.2fs", time.monotonic() - scheduler_dev_started_at)
        logger.info("startup/start: TOTAL %.2fs", time.monotonic() - t_start)


async def _cancel_bg_tasks(tasks: set[asyncio.Task]) -> None:
    for task in list(tasks):
        task.cancel()
    if tasks:
        await asyncio.gather(*tasks, return_exceptions=True)
    tasks.clear()


async def stop_container(container: RuntimeContainer) -> None:
    if container.shutting_down:
        return
    container.shutting_down = True

    async def _stop_step(name: str, coro, *, timeout: float = _SHUTDOWN_DEFAULT_TIMEOUT) -> None:
        try:
            await asyncio.wait_for(coro, timeout=timeout)
        except asyncio.TimeoutError:
            logger.warning("Shutdown of %s timed out after %.0fs", name, timeout)
        except Exception:
            logger.warning("Error shutting down %s", name, exc_info=True)

    if container.plugins is not None:
        await _stop_step("plugins", container.plugins.close())

    # Stop producers first so no new collection work is created while the
    # queue is draining the active channel collection.
    await _stop_step("scheduler", container.scheduler.stop())
    if container.unified_dispatcher is not None:
        await _stop_step("unified_dispatcher", container.unified_dispatcher.stop())
    if container.telegram_command_dispatcher is not None:
        await _stop_step("telegram_command_dispatcher", container.telegram_command_dispatcher.stop())
    # The DM listener must detach its handlers while clients are still alive —
    # stop it BEFORE pool.disconnect_all() (#1426). The catch-up pass is
    # cancelled with it: its reads ride the same pool clients.
    if container.dm_catchup is not None:
        await _stop_step("dm_catchup", container.dm_catchup.stop())
    if container.dm_listener is not None:
        await _stop_step("dm_listener", container.dm_listener.stop())
    if container.collection_queue is not None:
        await _stop_step(
            "collection_queue",
            container.collection_queue.shutdown(),
            timeout=_SHUTDOWN_COLLECTION_QUEUE_TIMEOUT,
        )
    if container.agent_manager is not None:
        await _stop_step("agent_manager", container.agent_manager.close_all())

    await _stop_step("collector", container.collector.cancel())
    await _stop_step("bg_tasks", _cancel_bg_tasks(container.bg_tasks))
    await _stop_step("pool", container.pool.disconnect_all())
    await _stop_step("auth", container.auth.cleanup())
    await _stop_step("db", container.db.close())
