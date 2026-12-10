"""Agent tools for Telegram account management."""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING, Annotated, cast

from claude_agent_sdk import tool
from mcp.types import ToolAnnotations

from tg_agent.agent.runtime_context import AgentRuntimeContext
from tg_agent.agent.tools._categories import ToolCategory, ToolMeta
from tg_agent.agent.tools._registry import (
    _get_accounts,
    _text_response,
    account_session_status,
    agent_decision_origin,
    arg_bool,
    available_live_read_phones,
    connected_phones_from_pool,
    get_accounts_with_flood_cleanup,
    get_tool_context,
    is_flood_wait_active,
    normalize_flood_wait_until,
    normalize_phone,
    require_confirmation,
)
from tg_agent.database.repositories.accounts import AccountSessionDecryptError
from tg_agent.models import Account, AccountSummary
from tg_agent.services.account_availability import compute_account_availability
from tg_agent.services.notification_target_service import NotificationTargetService
from tg_agent.services.runtime_diagnostics import evaluate_worker_heartbeat
from tg_agent.utils.errors import error_text
from tg_shared.auth import validate_session_string

if TYPE_CHECKING:
    from tg_agent.telegram.client_pool import ClientPool

logger = logging.getLogger(__name__)

_NO_LIVE_RUNTIME = "live Telegram runtime unavailable"


class ProfileFetchUnavailableError(Exception):
    """The live profile fetch raised: a failed probe, not an empty answer (#2239).

    A monitoring that checks the exit status alone must not read a timed-out
    ``account info`` as success, and the text that says "profiles unavailable"
    must not stand in for the reason. ``diagnostic`` is the state text (DB
    accounts, connected phones — #537) that still goes to stdout; the cause
    carries the reason for stderr. The CLI exits non-zero on this; the agent
    tool returns the diagnostic plus the reason.
    """

    def __init__(self, diagnostic: str, cause: BaseException) -> None:
        super().__init__(f"live profile fetch failed: {error_text(cause)}")
        self.diagnostic = diagnostic
        self.cause = cause

# Human guidance per availability state (#529). Critically distinguishes a
# saved-session reconnect (no SMS/2FA) from interactive Telegram login.
_AVAILABILITY_GUIDANCE = {
    "available": "OK — аккаунт доступен и пригоден к использованию.",
    "flood": "временный flood-wait (ограничение Telegram); дождитесь окончания.",
    "disconnected": (
        "сессия сохранена, но live-клиент не подключён — можно переподключить "
        "СОХРАНЁННУЮ сессию (reconnect); повторный вход по SMS/2FA НЕ требуется."
    ),
    "inactive": "выключен в БД (is_active=false); включите через toggle_account.",
    "session_unavailable": (
        "сохранённая сессия отсутствует или невалидна — требуется ИНТЕРАКТИВНЫЙ "
        "вход в Telegram (через /auth/login?phone=..., с кодом из SMS и 2FA)."
    ),
}


def _runtime(kwargs: dict, db, client_pool) -> AgentRuntimeContext:
    ctx = kwargs.get("runtime_context")
    if isinstance(ctx, AgentRuntimeContext):
        return ctx
    return AgentRuntimeContext.build(db=db, client_pool=client_pool, config=kwargs.get("config"))


def _matches_phone(phone: str, phone_filter: str) -> bool:
    if not phone_filter:
        return True
    if phone_filter.endswith("*"):
        prefix = phone_filter[:-1]
        return bool(prefix) and phone.startswith(prefix)
    return phone == phone_filter


def _format_phones(phones: set[str]) -> str:
    return ", ".join(sorted(phones)) if phones else "-"


def _format_phone_list(phones: list[str]) -> str:
    return ", ".join(phones) if phones else "-"


def _remaining_seconds(account: object) -> int | None:
    from datetime import datetime, timezone

    flood_until = normalize_flood_wait_until(getattr(account, "flood_wait_until", None))
    if flood_until is None:
        return None
    return max(1, int((flood_until - datetime.now(timezone.utc)).total_seconds()))


def _diagnostic_lines(accounts: list[Account | AccountSummary], client_pool: object | None) -> list[str]:
    active_accounts = [a for a in accounts if getattr(a, "is_active", False)]
    active_phones = [str(getattr(a, "phone", "")) for a in active_accounts if getattr(a, "phone", "")]
    connected = connected_phones_from_pool(client_pool)
    available = available_live_read_phones(active_accounts, connected)
    flood_waited = [
        str(getattr(a, "phone", ""))
        for a in active_accounts
        if getattr(a, "phone", "") and is_flood_wait_active(a)
    ]
    return [
        f"DB active accounts: {len(active_phones)} ({_format_phone_list(active_phones)}).",
        f"Runtime connected phones: {_format_phones(connected)}.",
        f"Available phones: {_format_phone_list(available)}.",
        f"Flood-waited phones: {_format_phone_list(flood_waited)}.",
    ]


async def get_live_account_info_text(runtime: AgentRuntimeContext, phone: object = "") -> str:
    """Return account info with DB/runtime/profile-fetch states kept separate."""
    phone_filter = normalize_phone(phone)
    db_accounts = await get_accounts_with_flood_cleanup(runtime.db)
    connected = connected_phones_from_pool(runtime.client_pool)
    if phone_filter:
        connected = {p for p in connected if _matches_phone(p, phone_filter)}

    if not runtime.has_live_telegram:
        details = [_NO_LIVE_RUNTIME]
        if runtime.runtime_kind == "snapshot":
            details.append(
                "worker snapshot видит подключенные телефоны, но этот backend не имеет live Telegram runtime. "
                "Web snapshot runtime can show worker-connected phones, but live Telegram API "
                "is only available in the worker or embedded-worker process."
            )
        else:
            details.append("No live Telegram client pool is attached to this agent backend.")
        if connected:
            details.append(f"Runtime connected phones snapshot: {_format_phones(connected)}.")
        return "\n".join(details)

    client_pool = cast("ClientPool", runtime.client_pool)
    # A raised fetch is a failed probe (#2239), an empty result is a state
    # report — the two must not collapse into the same "unavailable" text.
    fetch_error: Exception | None = None
    try:
        users = await client_pool.get_users_info(include_avatar=False)
    except Exception as exc:
        fetch_error = exc
        users = []
    if phone_filter:
        users = [u for u in users if _matches_phone(str(u.phone), phone_filter)]

    db_by_phone = {a.phone: a for a in db_accounts}
    active_count = sum(1 for a in db_accounts if getattr(a, "is_active", False))
    if not users:
        if connected:
            lines = [
                "Live Telegram account profiles unavailable for this request; profile fetch unavailable.",
                f"DB active accounts: {active_count}.",
                f"Runtime connected phones: {_format_phones(connected)}.",
                "Telegram profile fetch returned no profiles; do not treat this as disconnected.",
            ]
            if fetch_error is not None:
                raise ProfileFetchUnavailableError("\n".join(lines), fetch_error)
            return "\n".join(lines)
        if fetch_error is not None:
            raise ProfileFetchUnavailableError(
                "Live Telegram accounts not found for this request: не найдены.", fetch_error
            )
        return "Live Telegram accounts not found for this request: не найдены."

    lines = [f"Live Telegram accounts ({len(users)}):"]
    for u in users:
        db_account = db_by_phone.get(u.phone)
        name = f"{u.first_name} {u.last_name}".strip() or "-"
        username = f"@{u.username}" if u.username else "-"
        premium = "да" if u.is_premium else "нет"
        active = "да" if getattr(db_account, "is_active", False) else "нет"
        primary = "да" if getattr(db_account, "is_primary", False) else "нет"
        session_status = account_session_status(db_account) if db_account else "missing"
        session_present = "да" if db_account and session_status == "ok" else session_status
        lines.append(
            f"- {u.phone}: {name} ({username}), premium={premium}, "
            f"db_active={active}, db_primary={primary}, session-present={session_present}"
        )
    return "\n".join(lines)


async def _toggle_shared_account(db, config, account_id: int, phone: str, args: dict) -> str:
    """A gateway project (#2242): flip THIS project's own switch on the shared account.

    The gateway's master switch and the other projects are not touched. The next state is
    read off the gateway, never off the mirror's ``active``: with the master switch off the
    account reads inactive everywhere, and that state cannot say what this project wants.
    """
    from tg_agent.gateway.catalog import flipped, project_catalog

    async with project_catalog(config, db) as catalog:
        before = await catalog.switches(account_id)
        target = flipped(before)
        origin = await agent_decision_origin(
            db,
            args,
            confirmation_passed=arg_bool(args, "confirm"),
            entity="account",
            entity_key=account_id,
            entity_name=phone,
            field="is_active",
            old_value=str(int(not target)),
            new_value=str(int(target)),
        )
        if origin != "human":
            return "Изменение доступа к общему аккаунту требует решения владельца."
        after = (await catalog.toggle(account_id))[1]
    # One source for the verb and the parenthesis: the gateway's answer. A gateway of an
    # older build names no project switch; there the account's own state stands in.
    own = after["active"] if after["project"] is None else after["project"]
    text = (
        f"Аккаунт {phone}: переключатель этого проекта {'включён' if own else 'выключен'} "
        f"(project={after['project']}, shared={after['shared']}, active={after['active']})."
    )
    if after["shared"] is False:
        text += (
            " Общий переключатель шлюза (мастер-переключатель) выключен: аккаунт недоступен ни в одном "
            f"проекте. Включить: tg-agent gateway account enable --shared {phone} — включит его в каждом "
            "присоединённом проекте, у которого свой переключатель включён."
        )
    return text


# Permission metadata for this module's tools (#245). Single source of
# truth: permissions.py derives TOOL_CATEGORIES / MODULE_GROUPS /
# PHONE_BINDED_TOOLS from these declarations; invariants in
# tests/test_tool_permissions_autoderive.py keep them in sync with the
# @tool() definitions.
TOOL_GROUPS: list[tuple[str, dict[str, ToolMeta]]] = [
    ("Аккаунты", {
        "list_accounts": ToolMeta(ToolCategory.READ),
        "toggle_account": ToolMeta(ToolCategory.WRITE),
        "delete_account": ToolMeta(ToolCategory.DELETE),
        "export_session": ToolMeta(ToolCategory.WRITE),
        "import_session": ToolMeta(ToolCategory.WRITE),
        "get_flood_status": ToolMeta(ToolCategory.READ),
        "get_account_availability": ToolMeta(ToolCategory.READ),
        "get_runtime_diagnostics": ToolMeta(ToolCategory.READ),
        "clear_flood_status": ToolMeta(ToolCategory.WRITE),
        "get_account_info": ToolMeta(ToolCategory.READ),
    }),
]

def register(db, client_pool, embedding_service, **kwargs):
    runtime = _runtime(kwargs, db, client_pool)
    ctx = get_tool_context(kwargs, db=db, client_pool=client_pool, embedding_service=embedding_service)
    from tg_agent.gateway.catalog import project_catalog, shared_project

    config = ctx.config if shared_project(ctx.config) else getattr(client_pool, "config", None)
    tools = []

    @tool(
        "list_accounts",
        "List Telegram accounts from the database only, including stored active/flood status. "
        "This does not prove whether a live Telegram client is currently connected. "
        "Returns id (account_id used by toggle_account/delete_account), phone, and flood_wait status.",
        {},
    )
    async def list_accounts(args):
        try:
            accounts = await get_accounts_with_flood_cleanup(db)
            if not accounts:
                return _text_response("Аккаунты не найдены.")
            lines = [f"Аккаунты ({len(accounts)}) в БД:"]
            lines.extend(_diagnostic_lines(accounts, client_pool))
            for a in accounts:
                status = "активен" if a.is_active else "неактивен"
                flood = ""
                if is_flood_wait_active(a):
                    remaining = _remaining_seconds(a)
                    suffix = f", remaining={remaining}s" if remaining is not None else ""
                    flood = f" [flood_wait до {a.flood_wait_until}{suffix}]"
                session_status = account_session_status(a)
                session_suffix = "" if session_status == "ok" else f", session_status={session_status}"
                lines.append(f"- id={a.id}, phone={a.phone}, {status}{session_suffix}{flood}")
            return _text_response("\n".join(lines))
        except Exception as e:
            return _text_response(f"Ошибка получения аккаунтов: {e}")

    tools.append(list_accounts)

    @tool(
        "toggle_account",
        "Toggle account active/inactive status. account_id = id from list_accounts. "
        "In a gateway project (global enable) this flips THIS project's own switch on the shared "
        "account: the gateway's master switch and the other projects are not touched. "
        "A change over the owner's own decision is suppressed unless the owner asked "
        "for it (on_behalf_of_user=true) and confirmed (confirm=true).",
        {
            "account_id": Annotated[int, "ID аккаунта из list_accounts"],
            "confirm": Annotated[bool, "Подтверждение действия владельцем"],
            "on_behalf_of_user": Annotated[
                bool, "true только если владелец прямо попросил выполнить действие"
            ],
        },
    )
    async def toggle_account(args):
        account_id = args.get("account_id")
        if account_id is None:
            return _text_response("Ошибка: account_id обязателен.")
        try:
            accounts = await _get_accounts(db)
            acc = next((a for a in accounts if a.id == int(account_id)), None)
            if acc is None:
                return _text_response(f"Аккаунт id={account_id} не найден.")
            if shared_project(config):
                return _text_response(
                    await _toggle_shared_account(db, config, int(account_id), acc.phone, args)
                )
            new_status = not acc.is_active
            origin = await agent_decision_origin(
                db,
                args,
                confirmation_passed=arg_bool(args, "confirm"),
                entity="account",
                entity_key=acc.id,
                entity_name=acc.phone,
                field="is_active",
                old_value=str(int(acc.is_active)),
                new_value=str(int(new_status)),
            )
            changed = await db.set_account_active(
                int(account_id), new_status, origin=origin, actor="agent"
            )
            if changed == 0:
                return _text_response(
                    f"Изменение статуса аккаунта {acc.phone} подавлено: "
                    "сохранено решение владельца."
                )
            status_text = "активирован" if new_status else "деактивирован"
            return _text_response(f"Аккаунт {acc.phone} {status_text}.")
        except Exception as e:
            return _text_response(f"Ошибка переключения аккаунта: {e}")

    tools.append(toggle_account)

    @tool(
        "delete_account",
        "⚠️ DANGEROUS: Delete a Telegram account from the system. "
        "account_id = id from list_accounts. Always ask user for confirmation first. "
        "If the account is the configured notification account, notifications are reassigned: "
        "explicit notify_to phone, otherwise the single remaining account, otherwise Primary fallback.",
        {
            "account_id": Annotated[int, "ID аккаунта из list_accounts"],
            "confirm": Annotated[bool, "Установите true для подтверждения действия"],
            "notify_to": Annotated[
                str,
                "Телефон для переназначения уведомлений, если удаляется аккаунт уведомлений "
                "(по умолчанию: единственный оставшийся, иначе Primary)",
            ],
        },
        annotations=ToolAnnotations(destructiveHint=True),
    )
    async def delete_account(args):
        account_id = args.get("account_id")
        if account_id is None:
            return _text_response("Ошибка: account_id обязателен.")
        try:
            accounts = await _get_accounts(db)
            acc = next((a for a in accounts if a.id == int(account_id)), None)
            name = acc.phone if acc else f"id={account_id}"
            gate = require_confirmation(f"удалит аккаунт '{name}' из системы", args)
            if gate:
                return gate
            extra = ""
            if acc is not None:
                target_svc = NotificationTargetService(db)
                notify_to = (args.get("notify_to") or "").strip() or None
                try:
                    reassignment = await target_svc.reassign_for_deleted_account(acc.phone, notify_to)
                except ValueError as e:
                    return _text_response(f"Ошибка: {e}. Аккаунт не удалён.")
                if reassignment.action == "reassigned":
                    extra = f" Уведомления переназначены на {reassignment.new_phone}."
                elif reassignment.action == "cleared":
                    extra = " Аккаунт уведомлений сброшен — используется Primary."
            if shared_project(config):
                async with project_catalog(config, db) as catalog:
                    await catalog.detach(int(account_id))
            else:
                await db.delete_account(int(account_id))
            return _text_response(f"Аккаунт '{name}' удалён.{extra}")
        except Exception as e:
            return _text_response(f"Ошибка удаления аккаунта: {e}")

    tools.append(delete_account)

    @tool(
        "export_session",
        "⚠️ SENSITIVE: Return the decrypted Telegram StringSession for an account so it can be "
        "reused elsewhere (SSO with tg_messenger). The session string grants FULL access to the "
        "account — only export when the user explicitly asks. account_id = id from list_accounts. "
        "Requires confirm=true.",
        {
            "account_id": Annotated[int, "ID аккаунта из list_accounts"],
            "confirm": Annotated[bool, "Установите true для подтверждения экспорта секрета"],
        },
        annotations=ToolAnnotations(destructiveHint=True),
    )
    async def export_session(args):
        account_id = args.get("account_id")
        if account_id is None:
            return _text_response("Ошибка: account_id обязателен.")
        try:
            accounts = await _get_accounts(db)
            acc = next((a for a in accounts if a.id == int(account_id)), None)
            name = acc.phone if acc else f"id={account_id}"
            gate = require_confirmation(
                f"экспортирует session string аккаунта '{name}' (полный доступ к аккаунту)", args
            )
            if gate:
                return gate
            if shared_project(config):
                async with project_catalog(config, db) as catalog:
                    session_string = await catalog.export_session(int(account_id))
            else:
                session_string = await db.repos.accounts.get_decrypted_session(account_id=int(account_id))
            if not session_string:
                return _text_response(f"Аккаунт id={account_id} не найден или без сессии.")
            # The session string is the secret being requested; return it in the tool
            # response but never log it.
            return _text_response(
                f"Session string для {name} (⚠️ полный доступ — храните как пароль):\n{session_string}"
            )
        except AccountSessionDecryptError as e:
            # Clean, actionable message (parity with CLI #1143); carries only phone+status.
            return _text_response(f"Не удалось расшифровать сессию аккаунта (status={e.status}).")
        except Exception:
            # Never interpolate the exception into the reply — the operation handles a
            # secret and a future stack change must not be able to surface it (#828).
            logger.exception("export_session failed for account_id=%s", account_id)
            return _text_response("Ошибка экспорта сессии (подробности в логах сервера).")

    tools.append(export_session)

    @tool(
        "import_session",
        "Add a Telegram account from a ready StringSession instead of an interactive login "
        "(SSO with tg_messenger). Validates the session, then stores it (encrypted at rest). "
        "Refuses to overwrite an existing phone unless force=true.",
        {
            "phone": Annotated[str, "Телефон аккаунта с кодом страны"],
            "session_string": Annotated[str, "Telegram StringSession (⚠️ полный доступ к аккаунту)"],
            "force": Annotated[bool, "true чтобы перезаписать сессию уже существующего аккаунта"],
        },
    )
    async def import_session(args):
        phone = normalize_phone(args.get("phone") or "")
        session_string = (args.get("session_string") or "").strip()
        if not phone or not session_string:
            return _text_response("Ошибка: phone и session_string обязательны.")
        if not validate_session_string(session_string):
            return _text_response(f"Ошибка: невалидная Telegram session string для {phone}.")
        try:
            if shared_project(config):
                async with project_catalog(config, db) as catalog:
                    await catalog.import_session(phone, session_string)
                return _text_response(f"Аккаунт {phone} подключён к проекту через общий гейт.")
            existing = await db.get_account_summaries(active_only=False)
            if any(s.phone == phone for s in existing):
                if not arg_bool(args, "force"):
                    return _text_response(
                        f"Аккаунт {phone} уже существует (already exists); импорт перезапишет его "
                        f"сессию. Удалите его или повторите с force=true."
                    )
            is_primary = len(existing) == 0
            await db.add_account(
                Account(phone=phone, session_string=session_string, is_primary=is_primary, is_premium=False)
            )
            return _text_response(f"Аккаунт {phone} импортирован (primary={is_primary}).")
        except Exception:
            # Don't echo the exception — it handles a session string (secret) (#828).
            logger.exception("import_session failed for phone=%s", phone)
            return _text_response("Ошибка импорта сессии (подробности в логах сервера).")

    tools.append(import_session)

    @tool("get_flood_status", "Get database flood-wait status for all accounts; this is not live connection state.", {})
    async def get_flood_status(args):
        try:
            accounts = await get_accounts_with_flood_cleanup(db)
            if not accounts:
                return _text_response("Аккаунты не найдены.")
            lines = ["Flood-статус аккаунтов в БД:"]
            lines.extend(_diagnostic_lines(accounts, client_pool))
            for a in accounts:
                flood = "нет ограничений"
                if is_flood_wait_active(a):
                    remaining = _remaining_seconds(a)
                    suffix = f" (remaining {remaining}s)" if remaining is not None else ""
                    flood = f"заблокирован до {a.flood_wait_until}{suffix}"
                lines.append(f"- {a.phone}: {flood}")
            return _text_response("\n".join(lines))
        except Exception as e:
            return _text_response(f"Ошибка получения flood-статуса: {e}")

    tools.append(get_flood_status)

    @tool(
        "get_account_availability",
        "Report each Telegram account's availability using the SAME source of truth as the "
        "Settings UI (states: available / flood / disconnected / inactive / session_unavailable). "
        "ALWAYS call this BEFORE claiming an account is unavailable or needs re-authorization. "
        "It distinguishes a saved-session reconnect (no SMS/2FA) from interactive Telegram login.",
        {"phone": Annotated[str, "Опционально: телефон или префикс (например +8613... или +861*)"]},
    )
    async def get_account_availability(args):
        try:
            accounts = await get_accounts_with_flood_cleanup(db)
            if not accounts:
                return _text_response("Аккаунты не найдены.")
            phone_filter = normalize_phone(args.get("phone", ""))
            connected = connected_phones_from_pool(client_pool)
            rows = []
            for a in accounts:
                phone = str(getattr(a, "phone", "") or "")
                if not phone or (phone_filter and not _matches_phone(phone, phone_filter)):
                    continue
                avail = compute_account_availability(a, connected=phone in connected)
                state = str(avail["state"])
                guidance = _AVAILABILITY_GUIDANCE.get(state, state)
                extra = ""
                if avail.get("transient_flood_wait"):
                    remaining = _remaining_seconds(a)
                    if remaining is not None:
                        extra = f" (короткий flood-wait ~{remaining}s; tools wait inline)"
                elif state == "flood":
                    remaining = _remaining_seconds(a)
                    if remaining is not None:
                        extra = f" (осталось ~{remaining}s)"
                elif state == "session_unavailable":
                    extra = f" (session_status={account_session_status(a)})"
                rows.append(f"- {phone}: {state}{extra} — {guidance}")
            if not rows:
                return _text_response(f"Аккаунты по фильтру '{phone_filter}' не найдены.")
            header = "Доступность аккаунтов (тот же источник истины, что и Settings UI):"
            return _text_response("\n".join([header, *rows]))
        except Exception as e:
            return _text_response(f"Ошибка получения доступности аккаунтов: {e}")

    tools.append(get_account_availability)

    @tool(
        "get_runtime_diagnostics",
        "Grounded diagnostics for the agent's Telegram runtime. Labels runtime_kind "
        "(live/snapshot/none), shows live ClientPool connectivity SEPARATELY from DB "
        "active/flood flags, and reports worker-snapshot freshness as snapshot HEALTH "
        "only — never as proof that an account is reachable. Call this before making "
        "claims about whether Telegram/the runtime is available.",
        {},
    )
    async def get_runtime_diagnostics(args):
        try:
            kind = runtime.runtime_kind
            kind_expl = {
                "live": "live — этот backend держит реальный ClientPool и может звать Telegram напрямую.",
                "snapshot": (
                    "snapshot — web-backend без live Telegram; видит снимок воркера, "
                    "это НЕ доказательство связи с аккаунтом."
                ),
                "none": "none — Telegram runtime не подключён к этому backend.",
            }.get(kind, kind)
            lines = [f"runtime_kind: {kind_expl}"]

            # Live pool connectivity — kept strictly separate from DB flags.
            connected = connected_phones_from_pool(client_pool)
            lines.append(f"Live ClientPool подключённые телефоны: {_format_phones(connected)}.")

            accounts = await get_accounts_with_flood_cleanup(db)
            active = [str(a.phone) for a in accounts if getattr(a, "is_active", False)]
            flooded = [str(a.phone) for a in accounts if is_flood_wait_active(a)]
            lines.append(f"DB активные аккаунты: {_format_phone_list(active)}.")
            lines.append(f"DB flood-waited аккаунты: {_format_phone_list(flooded)}.")

            # Snapshot health is only meaningful when this backend is NOT live.
            if kind != "live":
                snapshot = None
                try:
                    snapshot = await db.repos.runtime_snapshots.get_snapshot("worker_heartbeat")
                except Exception:
                    snapshot = None
                health = evaluate_worker_heartbeat(snapshot)
                if health.alive:
                    age = int(health.age_sec) if health.age_sec is not None else "?"
                    lines.append(
                        f"Здоровье снапшота воркера: свежий (heartbeat ~{age}s назад). "
                        "Это здоровье СНАПШОТА, а не доказательство связи аккаунта."
                    )
                else:
                    detail = f" ({health.reason})" if health.reason else ""
                    state = "устаревший" if health.stale else "отсутствует/недоступен"
                    lines.append(
                        f"Здоровье снапшота воркера: {state}{detail}. "
                        "Не делайте выводов о доступности аккаунтов из устаревшего снапшота."
                    )

            lines.append(
                "Для статуса конкретного аккаунта используйте get_account_availability/"
                "get_account_info, а не вывод из снапшота."
            )
            return _text_response("\n".join(lines))
        except Exception as e:
            return _text_response(f"Ошибка диагностики рантайма: {e}")

    tools.append(get_runtime_diagnostics)

    @tool(
        "clear_flood_status",
        "Clear a STALE/expired flood-wait entry for an account. Refuses to clear an "
        "ACTIVE flood wait — that is a Telegram-mandated pause and must not be bypassed. "
        "Ask user for confirmation first.",
        {
            "phone": Annotated[str, "Номер телефона аккаунта (например +79001234567)"],
            "confirm": Annotated[bool, "Установите true для подтверждения действия"],
        },
    )
    async def clear_flood_status(args):
        phone, err = await ctx.resolve_phone(args.get("phone", ""))
        if err:
            return err
        gate = require_confirmation(f"сбросит flood-wait для аккаунта {phone}", args)
        if gate:
            return gate
        try:
            accounts = await _get_accounts(db)
            acc = next((a for a in accounts if a.phone == phone), None)
            if acc is None:
                return _text_response(f"Аккаунт {phone} не найден.")
            # Do not let the agent defeat a live Telegram flood wait by clearing
            # it as a retry hack (#597). An active wait is server-mandated; only
            # stale/expired entries may be cleared here. Manual stale-state repair
            # stays available via CLI `account flood-clear`.
            if is_flood_wait_active(acc):
                remaining = _remaining_seconds(acc)
                suffix = f" (осталось ~{remaining}s)" if remaining is not None else ""
                return _text_response(
                    f"Отклонено: у {phone} активен flood-wait до {acc.flood_wait_until}{suffix}. "
                    "Это пауза, предписанная Telegram, — её нельзя обойти сбросом, "
                    "иначе аккаунт получит ещё более длинную блокировку. Дождитесь "
                    "окончания. Для ручного восстановления зависшего состояния есть "
                    "CLI `account flood-clear`."
                )
            await db.update_account_flood(phone, None)
            return _text_response(f"Flood-wait для {phone} сброшен.")
        except Exception as e:
            return _text_response(f"Ошибка сброса flood-wait: {e}")

    tools.append(clear_flood_status)

    # ------------------------------------------------------------------
    # get_account_info (READ) — live Telegram account details
    # ------------------------------------------------------------------

    @tool(
        "get_account_info",
        "Get live Telegram account info (name, username, premium status) for connected accounts. "
        "Optionally filter by phone number.",
        {"phone": Annotated[str, "Номер телефона аккаунта (например +79001234567)"]},
    )
    async def get_account_info(args):
        try:
            return _text_response(await get_live_account_info_text(runtime, args.get("phone", "")))
        except ProfileFetchUnavailableError as e:
            # The state diagnostic stays useful to the caller; the reason rides
            # with it instead of the generic error line (#2239).
            return _text_response(f"{e.diagnostic}\n{e}")
        except Exception as e:
            return _text_response(f"Ошибка получения информации об аккаунтах: {e}")

    tools.append(get_account_info)

    return tools
