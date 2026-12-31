"""Shared async bodies for the ``account`` CLI group (epic #959, Wave 3 — #1123).

Migrated off the argparse dispatcher onto the Typer ``app`` (see
``tg_agent/cli/typer_commands.py``). Each leaf sub-command is a plain ``async def
*_impl`` here — no local ``asyncio.run`` and no ``argparse.Namespace``. A thin
``run(args)`` adapter is kept for the argparse leaf audit and existing tests.

The auth flow (send-code / verify-code) and the SSO export/import paths (#828)
keep their exact behaviour — only the argparse→Typer wiring changed. The session
string grants full account access and is NEVER logged.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import sys
from datetime import datetime, timezone
from typing import TYPE_CHECKING, cast

import typer

from tg_agent.agent.runtime_context import AgentRuntimeContext
from tg_agent.cli import runtime
from tg_agent.cli.commands.common import (
    apply_startup,
    cli_error,
    run_async,
    sync_prompt,
)
from tg_agent.database.connection import DatabasePathError
from tg_agent.database.repositories.accounts import AccountSessionDecryptError
from tg_agent.models import Account, AccountSessionStatus
from tg_agent.services.notification_target_service import NotificationTargetService
from tg_agent.settings_utils import parse_int_setting
from tg_agent.telegram.session_lock import SessionLockSnapshot
from tg_agent.utils.errors import error_text
from tg_shared.auth import TelegramAuth, validate_session_string

if TYPE_CHECKING:
    from tg_agent.database import Database


def _pending_key(phone: str) -> str:
    return f"auth_pending:{phone}"


def _require_session_encryption_key(db: Database) -> None:
    """Report a configuration error before requesting or consuming an auth code."""
    try:
        db.repos.accounts.require_session_encryption_key()
    except RuntimeError as exc:
        print(f"ERROR: {error_text(exc)} Set SESSION_ENCRYPTION_KEY in .env or config.yaml.", file=sys.stderr)
        raise typer.Exit(1) from None


async def _load_resolve_backoffs(db, *, now: datetime) -> dict[str, datetime]:
    """Read active per-phone resolve_username backoff deadlines from settings (#790)."""
    from tg_agent.telegram.resolve_guard import (
        RESOLVE_BACKOFF_BY_PHONE_SETTING,
        parse_resolve_backoff_setting,
    )

    raw = await db.get_setting(RESOLVE_BACKOFF_BY_PHONE_SETTING)
    return parse_resolve_backoff_setting(raw, now=now)


async def _resolve_credentials(config, db, *, api_id: int | None, api_hash: str | None) -> tuple[int, str | None]:
    api_id = api_id or config.telegram.api_id
    api_hash = api_hash or config.telegram.api_hash
    if api_id == 0 or not api_hash:
        stored_id = await db.get_setting("tg_api_id")
        stored_hash = await db.get_setting("tg_api_hash")
        if stored_id and stored_hash:
            api_id = parse_int_setting(
                stored_id, setting_name="tg_api_id", default=0,
                logger=logging.getLogger(__name__),
            )
            api_hash = stored_hash
    return api_id, api_hash


async def _shared_auth(config, db, action, payload):
    """Run a login step inside the shared gateway, then mirror its catalog."""
    from tg_agent.gateway.catalog import ProjectAccountCatalog
    from tg_agent.gateway.client import TelegramGatewayClient

    client = await TelegramGatewayClient.from_config(config)
    try:
        result = await client.auth(action, payload)
        await ProjectAccountCatalog(db, client).refresh()
        return result
    finally:
        await client.close()


async def _run_export_session(args: argparse.Namespace, db: Database) -> None:
    """Print the decrypted plaintext StringSession for an account (SSO export, #828).

    The session string grants full access to the account — it is printed to stdout
    ONLY on this explicit request and is NEVER logged. Selects by ``--id`` or ``--phone``
    (exactly one). Decrypts only the chosen account, so a broken sibling session can't
    abort the lookup — this is the recovery path operators reach for.

    Operates on a caller-supplied ``db`` so the #1143 unit tests can drive it with an
    in-memory database; :func:`export_session_impl` is the Typer entry point that opens
    a DB first. Business logic is unchanged from the pre-Typer version (#1123).
    """
    account_id = getattr(args, "id", None)
    phone = getattr(args, "phone", None)
    if (account_id is None) == (phone is None):
        cli_error("ERROR: provide exactly one of --id or --phone")

    # Resolve identity without decrypting the whole DB (a broken sibling session
    # must not crash export of a healthy account, #1143 review).
    summaries = await db.get_account_summaries(active_only=False)
    if account_id is not None:
        match = next((s for s in summaries if s.id == account_id), None)
        target = f"id={account_id}"
    else:
        assert phone is not None
        match = next((s for s in summaries if s.phone == phone), None)
        target = phone
    if match is None:
        cli_error(f"Account {target} not found")

    try:
        session_string = await db.repos.accounts.get_decrypted_session(account_id=match.id, phone=None)
    except AccountSessionDecryptError as exc:
        cli_error(f"ERROR: cannot decrypt session for {match.phone} ({exc.status})")
    if not session_string:
        cli_error(f"ERROR: account {match.phone} has no session string to export")

    print("WARNING: this session string grants full access to the account.", file=sys.stderr)
    if getattr(args, "json", False):
        print(json.dumps({"phone": match.phone, "session_string": session_string}))
    else:
        print(session_string)


async def _run_import(args: argparse.Namespace, db: Database) -> None:
    """Add an account from a ready StringSession instead of the login flow (SSO import, #828).

    Validates the session via the telegram layer (CLI must not import telethon directly),
    then takes the normal ``add_account`` path — the repository encrypts at rest as usual.
    The raw session string is never echoed back or logged.

    Operates on a caller-supplied ``db`` (see :func:`_run_export_session`); the Typer
    entry point is :func:`import_impl`. Business logic unchanged from pre-Typer (#1123).
    """
    phone = getattr(args, "phone", None)
    _require_session_encryption_key(db)
    session_string = _read_session_arg(args)
    if not phone or not session_string:
        cli_error(
            "ERROR: provide --phone and a session string (--session-string or --session-string-stdin)"
        )

    if not validate_session_string(session_string):
        cli_error(f"ERROR: invalid Telegram session string for {phone}")

    existing = await db.get_account_summaries(active_only=False)
    # add_account is an ON CONFLICT(phone) UPSERT: importing onto an existing phone
    # would silently overwrite its session and reset is_active/is_premium. Refuse
    # unless --force is given, so an import can't clobber a working account (#1143 review).
    if any(s.phone == phone for s in existing):
        if not getattr(args, "force", False):
            print(
                f"Account {phone} already exists; import would overwrite its session. "
                f"Delete it first, or re-run with --force to replace."
            )
            return
        print(f"WARNING: overwriting existing session for {phone} (--force).", file=sys.stderr)

    is_primary = len(existing) == 0
    account = Account(
        phone=phone,
        session_string=session_string,
        is_primary=is_primary,
        is_premium=False,
    )
    await db.add_account(account)
    print(f"Account {phone} imported successfully (primary={is_primary}).")


def _read_session_arg(args: argparse.Namespace) -> str | None:
    """Resolve the session string from --session-string-stdin (preferred) or --session-string.

    Reading from stdin keeps the secret out of argv / shell history / ``/proc`` (#1143 review).
    """
    if getattr(args, "session_string_stdin", False):
        return sys.stdin.read().strip() or None
    value = getattr(args, "session_string", None)
    return value.strip() if value else None


async def export_session_impl(
    config_path: str, *, account_id: int | None = None, phone: str | None = None, as_json: bool = False
) -> None:
    """Typer entry point for SSO export — opens a DB then delegates to the core (#828)."""
    config, db = await runtime.init_db(config_path)
    try:
        if isinstance(config.gateway, dict) and config.gateway:
            from tg_agent.gateway.catalog import project_catalog

            accounts = await db.get_account_summaries(active_only=False)
            row = next((item for item in accounts if (item.id == account_id if account_id is not None
                                                      else item.phone == phone)), None)
            if row is None:
                cli_error("ERROR: select a project account with --id or --phone")
            async with project_catalog(config, db) as catalog:
                session = await catalog.export_session(row.id)
                print(json.dumps({"phone": row.phone, "session_string": session}) if as_json else session)
            return
        ns = argparse.Namespace(id=account_id, phone=phone, json=as_json)
        await _run_export_session(ns, db)
    finally:
        await db.close()


async def import_impl(
    config_path: str,
    *,
    phone: str | None,
    session_string: str | None = None,
    session_string_stdin: bool = False,
    force: bool = False,
) -> None:
    """Typer entry point for SSO import — opens a DB then delegates to the core (#828)."""
    config, db = await runtime.init_db(config_path)
    try:
        ns = argparse.Namespace(
            phone=phone,
            session_string=session_string,
            session_string_stdin=session_string_stdin,
            force=force,
        )
        if isinstance(config.gateway, dict) and config.gateway:
            await _shared_auth(config, db, "import", {"phone": phone or "", "session_string": _read_session_arg(ns)})
            print("Account imported into shared gateway and attached to this project")
            return
        await _run_import(ns, db)
    finally:
        await db.close()


async def send_code_impl(
    config_path: str, *, phone: str, api_id: int | None = None, api_hash: str | None = None
) -> None:
    """Send a Telegram auth code to *phone* and stash the pending-auth state."""
    config, db = await runtime.init_db(config_path)
    try:
        if isinstance(config.gateway, dict) and config.gateway:
            info = await _shared_auth(config, db, "send_code", {"phone": phone})
            await db.set_setting(_pending_key(phone), json.dumps(info))
            print(f"Code sent to {phone} via {info.get('code_type', 'Telegram')}.")
            print(f"Run: account verify-code --phone {phone} --code CODE")
            return
        _require_session_encryption_key(db)
        api_id, api_hash = await _resolve_credentials(config, db, api_id=api_id, api_hash=api_hash)
        if api_id == 0 or not api_hash:
            cli_error(
                "ERROR: API credentials not configured.\n"
                "Provide --api-id and --api-hash, or set them in config/DB."
            )

        auth = TelegramAuth(api_id, api_hash, proxy=config.telegram_runtime.proxy)
        try:
            info = await auth.send_code(phone)
        except Exception as exc:
            await auth.cleanup()
            cli_error(f"Error sending auth code: {error_text(exc)}")

        await db.set_setting(_pending_key(phone), json.dumps(info))
        await auth.cleanup()
        code_type = info.get("code_type", "Telegram")
        print(f"Code sent to {phone} via {code_type}.")
        print(f"Run: account verify-code --phone {phone} --code CODE")
    finally:
        await db.close()


async def verify_code_impl(
    config_path: str,
    *,
    phone: str,
    code: str,
    password: str | None = None,
    api_id: int | None = None,
    api_hash: str | None = None,
) -> None:
    """Verify a Telegram auth code and persist the freshly authenticated account."""
    config, db = await runtime.init_db(config_path)
    pool = None
    try:
        password_2fa = password or None

        pending_raw = await db.get_setting(_pending_key(phone))
        if not pending_raw:
            cli_error(f"ERROR: No pending auth for {phone}. Run 'account send-code' first.")
        pending = json.loads(pending_raw)
        phone_code_hash = pending["phone_code_hash"]

        if isinstance(config.gateway, dict) and config.gateway:
            from tg_shared.auth import TwoFactorRequiredError

            try:
                await _shared_auth(config, db, "verify_code", {"phone": phone, "code": code,
                    "phone_code_hash": phone_code_hash, "password_2fa": password_2fa or ""})
            except TwoFactorRequiredError:
                print("2FA required. Re-run account verify-code with --password.")
                return
            await db.set_setting(_pending_key(phone), "")
            print(f"Account {phone} connected through shared gateway")
            return

        # Fail before sign-in consumes the one-time code when the session could
        # not be persisted safely.
        _require_session_encryption_key(db)

        api_id, api_hash = await _resolve_credentials(config, db, api_id=api_id, api_hash=api_hash)
        if api_id == 0 or not api_hash:
            cli_error("ERROR: API credentials not configured.")

        auth = TelegramAuth(api_id, api_hash, proxy=config.telegram_runtime.proxy)
        try:
            session_string = await auth.sign_in_fresh(
                phone, code, phone_code_hash,
                session_str=pending.get("session_str", ""),
                password_2fa=password_2fa,
                code_consumed=pending.get("code_consumed", False),
            )
        except ValueError as exc:
            if "2FA" in str(exc) or "password" in str(exc).lower():
                pending["code_consumed"] = True
                await db.set_setting(_pending_key(phone), json.dumps(pending))
                print(f"2FA required. Re-run with --code {code} --password YOUR_2FA_PASSWORD")
            else:
                cli_error(f"Auth failed: {error_text(exc)}")
            return
        except Exception as exc:
            cli_error(f"Auth failed: {error_text(exc)}")

        existing = await db.get_account_summaries(active_only=False)
        is_primary = len(existing) == 0

        # Persist the freshly authenticated session to the DB FIRST, before
        # warming the in-memory pool (#449). The inverse order — pool first,
        # DB second — loses the session string permanently if anything between
        # the two calls fails (network, process kill): the pool is rebuilt from
        # the DB on restart, so an unpersisted client vanishes. Premium status
        # is a best-effort enrichment updated afterwards.
        account = Account(
            phone=phone,
            session_string=session_string,
            is_primary=is_primary,
            is_premium=False,
        )
        await db.add_account(account)

        # Clear the pending-auth key only AFTER the account is durably
        # persisted (#449). Clearing it before add_account opened a data-loss
        # window: a crash between the two autocommit writes would leave no
        # pending key AND no account, so a verify-code retry would hit the
        # "No pending auth" guard above with the session gone. add_account is
        # an idempotent ON CONFLICT(phone) upsert, so a retry after a crash
        # between sign-in and this point safely re-persists the same session.
        await db.set_setting(_pending_key(phone), "")

        stored = next(
            (s for s in await db.get_account_summaries(active_only=False) if s.phone == phone),
            None,
        )
        if stored is not None and not stored.is_active:
            # Re-auth refreshed the session of an account the operator switched
            # off; the upsert keeps it off (#1315), so don't connect it either.
            print(
                f"Account {phone} re-authorized; it stays disabled by the operator "
                f"(enable with: account toggle {stored.id})."
            )
            return

        is_premium = False
        try:
            _, pool = await runtime.init_pool(config, db)
            await pool.add_client(phone, session_string)
            acquired = await pool.get_client_by_phone(phone)
            if acquired:
                session, acquired_phone = acquired
                try:
                    me = await session.fetch_me()
                    is_premium = bool(getattr(me, "premium", False))
                except Exception:
                    pass
                finally:
                    await pool.release_client(acquired_phone)
            if is_premium:
                await db.update_account_premium(phone, is_premium)
        except Exception as exc:
            print(
                f"Account {phone} saved, but pool warm-up failed "
                f"(premium unknown): {error_text(exc)}"
            )

        print(f"Account {phone} added successfully (primary={is_primary}).")
    finally:
        if pool is not None:
            await pool.disconnect_all()
        await db.close()


async def info_impl(config_path: str, *, phone: str | None = None) -> None:
    """Show profile info plus live diagnostics for connected accounts."""
    config, db = await runtime.init_db(config_path)
    pool = None
    try:
        phone_filter = phone or None
        _, pool = await runtime.init_pool(
            config, db, phones=(phone_filter,) if phone_filter else None
        )
        ctx = AgentRuntimeContext.build(db=db, config=config, client_pool=pool)
        # Lazy: importing the agent-tools package eagerly pulls the whole tool
        # registry (claude_agent_sdk + mcp + telethon) into every CLI startup.
        from tg_agent.agent.tools.accounts import (
            ProfileFetchUnavailableError,
            get_live_account_info_text,
        )

        try:
            text = await get_live_account_info_text(ctx, phone_filter or "")
        except ProfileFetchUnavailableError as exc:
            # A failed profile probe is a failed command (#2239): the state
            # diagnostic (#537) still goes out on stdout, the reason on stderr,
            # and the exit status names the failure — a monitoring that checks
            # the status alone must not read this as success.
            print(exc.diagnostic)
            cli_error(f"Profile fetch failed: {error_text(exc.cause)}")
        print(text)
    finally:
        if pool is not None:
            await pool.disconnect_all()
        await db.close()


async def _lock_note(db: Database, phone: str, locks: SessionLockSnapshot) -> str:
    """Check just this local session. A concurrent key change must not break the listing."""
    try:
        session = await db.repos.accounts.get_decrypted_session(phone=phone)
    except AccountSessionDecryptError:
        return ""
    holder = locks.holder(session or "")
    if holder is None:
        return ""
    pid, age = holder
    return f"  session held by PID {pid}" + (f" (age {age}s)" if age is not None else "")


async def list_impl(config_path: str) -> None:
    """List all accounts with primary/active/premium status."""
    config, db = await runtime.init_db(config_path)
    try:
        shared = isinstance(getattr(config, "gateway", None), dict) and bool(config.gateway)
        live = {}
        if shared:
            # A gateway project shows the two switches behind ``Active`` (#2242): this project's
            # own and the gateway's master switch on the shared account. Only the live catalog
            # names them — the cached mirror holds their conjunction alone.
            from tg_agent.gateway.catalog import switches

            rows = await runtime.refresh_gateway_catalog(config, db)
            live = {row["phone"]: switches(row) for row in rows or []}
        accounts = await db.get_account_summaries(active_only=False)
        if not accounts:
            print("No accounts found.")
            return
        columns = ["ID", "Phone", "Primary", "Active", "Premium"] + (["Project", "Shared"] if shared else [])
        fmt = "{:<5} {:<16} {:<9} {:<8} {:<8}" + ("  {:<9} {:<6}" if shared else "")
        print(fmt.format(*columns))
        print("-" * (68 if shared else 50))
        locks = None if shared else SessionLockSnapshot()
        for acc in accounts:
            state = live.get(acc.phone) or {}
            note = ""
            if locks and acc.session_status == AccountSessionStatus.OK:
                note = await _lock_note(db, acc.phone, locks)
            print(fmt.format(
                acc.id or 0,
                acc.phone,
                "Yes" if acc.is_primary else "No",
                "Yes" if acc.is_active else "No",
                "Yes" if acc.is_premium else "No",
                *([_switch(state.get("project")), _switch(state.get("shared"))] if shared else []),
            ) + note)
    finally:
        await db.close()


def _switch(value: bool | None) -> str:
    return "-" if value is None else "Yes" if value else "No"


async def _gateway_knows_account(config, db, account_id: int) -> bool:
    """Is the id a project account, in a mirror refreshed from the gateway (#1955)?

    The catalog answers a bare ``ValueError`` for an id it does not hold, which
    reached the user as a traceback.
    """
    await runtime.refresh_gateway_catalog(config, db)
    return any(account.id == account_id for account in await db.get_account_summaries(active_only=False))


async def toggle_impl(config_path: str, *, account_id: int) -> None:
    """Toggle an account's active state — in a gateway project this project's own switch (#2242)."""
    config, db = await runtime.init_db(config_path)
    try:
        shared = isinstance(config.gateway, dict) and bool(config.gateway)
        if shared:
            # The mirror may predate a change made in another process (`account attach`).
            await runtime.refresh_gateway_catalog(config, db)
        accounts = await db.get_account_summaries(active_only=False)
        acc = next((a for a in accounts if a.id == account_id), None)
        if not acc:
            cli_error(f"Account id={account_id} not found")
        if shared:
            from tg_agent.gateway.catalog import ProjectAccountCatalog
            from tg_agent.gateway.client import TelegramGatewayClient

            client = await TelegramGatewayClient.from_config(config)
            try:
                before, after = await ProjectAccountCatalog(db, client).toggle(account_id)
            finally:
                await client.close()
            print(_toggle_line(account_id, acc.phone, before, after))
            if after["shared"] is False:
                print("The shared switch (the gateway's master switch) is off: the account is off in "
                      "every project, this one included.")
                print(f"tg-agent gateway account enable --shared {acc.phone} — turns it on in every "
                      "attached project whose own switch is on.")
                print("For this project alone: switch it off in the other projects first (account toggle "
                      "there), then enable the shared switch.")
            return
        await db.set_account_active(account_id, not acc.is_active, origin="human", actor="cli")
        print(f"Account id={account_id} ({acc.phone}): active={not acc.is_active}")
    finally:
        await db.close()


def _toggle_line(account_id: int, phone: str, before: dict, after: dict) -> str:
    if before["project"] is None:  # a gateway of an older build reports only ``active``
        return f"Project account id={account_id}: active={after['active']}"
    return (f"Project account id={account_id} ({phone}): "
            f"project={before['project']} -> {after['project']}, shared={after['shared']}, "
            f"active={after['active']}")


async def set_primary_impl(config_path: str, *, account_id: int) -> None:
    """Make an account the primary one."""
    config, db = await runtime.init_db(config_path)
    try:
        if isinstance(config.gateway, dict) and config.gateway:
            if not await _gateway_knows_account(config, db, account_id):
                cli_error(f"Account id={account_id} not found")
            from tg_agent.gateway.catalog import ProjectAccountCatalog
            from tg_agent.gateway.client import TelegramGatewayClient

            client = await TelegramGatewayClient.from_config(config)
            try:
                await ProjectAccountCatalog(db, client).update(account_id, primary=True)
            finally:
                await client.close()
            print(f"Project account id={account_id} set as primary")
            return
        changed = await db.repos.accounts.set_account_primary(account_id)
        if not changed:
            cli_error(f"Account id={account_id} not found")
        print(f"Account id={account_id} set as primary")
    finally:
        await db.close()


async def delete_impl(config_path: str, *, account_id: int, notify_to: str | None = None) -> None:
    """Delete an account, reassigning the notification target if needed."""
    config, db = await runtime.init_db(config_path)
    try:
        if isinstance(config.gateway, dict) and config.gateway:
            if not await _gateway_knows_account(config, db, account_id):
                cli_error(f"Account id={account_id} not found")
            from tg_agent.gateway.catalog import ProjectAccountCatalog
            from tg_agent.gateway.client import TelegramGatewayClient

            client = await TelegramGatewayClient.from_config(config)
            try:
                await ProjectAccountCatalog(db, client).detach(account_id)
            finally:
                await client.close()
            print(f"Detached project account id={account_id}; shared session retained")
            return
        accounts = await db.get_account_summaries(active_only=False)
        acc = next((a for a in accounts if a.id == account_id), None)
        if not acc:
            cli_error(f"Account id={account_id} not found")
        target_svc = NotificationTargetService(db)
        replacement = notify_to
        configured = await target_svc.get_configured_phone()
        remaining = [a for a in accounts if a.phone != acc.phone]
        if (
            replacement is None
            and configured == acc.phone
            and len(remaining) >= 2
            and sys.stdin.isatty()
        ):
            print("Этот аккаунт используется для уведомлений. На какой переназначить?")
            print("  0. Primary (по умолчанию)")
            for idx, other in enumerate(remaining, start=1):
                marker = " [primary]" if other.is_primary else ""
                print(f"  {idx}. {other.phone}{marker}")
            try:
                choice = sync_prompt("Номер аккаунта [0]: ").strip()
            except (EOFError, KeyboardInterrupt):
                choice = ""
                print()
            if choice.isdigit() and 1 <= int(choice) <= len(remaining):
                replacement = remaining[int(choice) - 1].phone
        try:
            reassignment = await target_svc.reassign_for_deleted_account(
                acc.phone, replacement, accounts=accounts
            )
        except ValueError as exc:
            cli_error(f"ERROR: {error_text(exc)}\nАккаунт не удалён.")
        await db.delete_account(account_id)
        print(f"Deleted account id={account_id}")
        if reassignment.action == "reassigned":
            print(f"Уведомления переназначены на {reassignment.new_phone}.")
        elif reassignment.action == "cleared":
            print("Аккаунт уведомлений сброшен — используется Primary. Подсказка: --notify-to PHONE.")
    finally:
        await db.close()


def _flood_columns(deadline: datetime | None, now: datetime) -> tuple[str, str]:
    """(until_str, remaining_str) for a flood deadline; OK when absent or expired."""
    if deadline is None:
        return "OK", ""
    if deadline.tzinfo is None:
        deadline = deadline.replace(tzinfo=timezone.utc)
    if deadline > now:
        return deadline.strftime("%Y-%m-%d %H:%M:%S UTC"), f"{int((deadline - now).total_seconds())}s"
    return "OK (expired)", ""


async def _gateway_flood_status(config) -> None:
    """Gateway mode: the shared gateway process owns the flood state (#1845)."""
    from tg_agent.gateway.client import TelegramGatewayClient

    client = await TelegramGatewayClient.from_config(config)
    try:
        accounts = (await client.status())["accounts"]
    finally:
        await client.close()
    now = datetime.now(timezone.utc)
    fmt = "{:<16} {:<28} {:<14} {:<18} {:<24}"
    print(fmt.format("Phone", "Flood wait until", "Remaining", "Resolve backoff", "Cause"))
    print("-" * 102)
    for row in accounts:
        until_str, remaining_str = _flood_columns(
            datetime.fromtimestamp(row["flood_until"], timezone.utc) if row["flood_until"] else None, now)
        backoff = row.get("resolve_backoff_remaining_sec") or 0
        cause = str(row.get("flood_cause") or "")[:24]
        print(fmt.format(row["phone"], until_str, remaining_str, f"{int(backoff)}s" if backoff else "", cause))
    flooded = {row["phone"]: row.get("family_floods") or {} for row in accounts}
    flooded = {phone: fams for phone, fams in flooded.items() if fams}
    if flooded:
        print()
        print("Per-family read floods (#1832; writes stay available):")
        fam_fmt = "  {:<16} {:<14} {:<22} {:>10}"
        print(fam_fmt.format("Phone", "Family", "Until", "Remaining"))
        for phone, fams in sorted(flooded.items()):
            for family, epoch in sorted(fams.items()):
                until_str, remaining_str = _flood_columns(datetime.fromtimestamp(epoch, timezone.utc), now)
                print(fam_fmt.format(phone, family, until_str, remaining_str))


async def flood_status_impl(config_path: str) -> None:
    """Show per-account flood-wait and resolve-backoff timers."""
    config, db = await runtime.init_db(config_path)
    try:
        if isinstance(getattr(config, "gateway", None), dict) and config.gateway:
            await _gateway_flood_status(config)
            return
        accounts = await db.get_account_summaries(active_only=False)
        if not accounts:
            print("No accounts found.")
            return
        now = datetime.now(timezone.utc)
        resolve_backoffs = await _load_resolve_backoffs(db, now=now)
        fmt = "{:<16} {:<28} {:<14} {:<18}"
        print(fmt.format("Phone", "Flood wait until", "Remaining", "Resolve backoff"))
        print("-" * 78)
        for acc in accounts:
            until_str, remaining_str = _flood_columns(acc.flood_wait_until, now)
            resolve_until = resolve_backoffs.get(acc.phone)
            if resolve_until is None:
                resolve_str = ""
            else:
                resolve_str = f"{int((resolve_until - now).total_seconds())}s"
            print(fmt.format(acc.phone, until_str, remaining_str, resolve_str))
        family_floods = await db.repos.accounts.list_active_family_floods(now=now)
        if family_floods:
            print()
            print("Per-family read floods (#1832; writes stay available):")
            fam_fmt = "  {:<16} {:<14} {:<22} {:>10}"
            print(fam_fmt.format("Phone", "Family", "Until", "Remaining"))
            for phone, fams in sorted(family_floods.items()):
                for family, until in sorted(fams.items()):
                    if until.tzinfo is None:
                        until = until.replace(tzinfo=timezone.utc)
                    remaining = int((until - now).total_seconds())
                    print(
                        fam_fmt.format(
                            phone,
                            family,
                            until.strftime("%Y-%m-%d %H:%M:%S UTC"),
                            f"{remaining}s",
                        )
                    )
    finally:
        await db.close()


async def flood_clear_impl(config_path: str, *, phone: str) -> None:
    """Clear the flood-wait timer for an account."""
    config, db = await runtime.init_db(config_path)
    try:
        accounts = await db.get_account_summaries(active_only=False)
        acc = next((a for a in accounts if a.phone == phone), None)
        if not acc:
            cli_error(f"Account {phone} not found")
        if isinstance(getattr(config, "gateway", None), dict) and config.gateway:
            # The shared gateway owns the timer; clearing only the local mirror
            # would be overwritten by the next catalog refresh (#1845).
            from tg_agent.gateway.catalog import project_catalog

            async with project_catalog(config, db) as catalog:
                families = await catalog.client.clear_flood(await catalog.reference(cast(int, acc.id)))
                await catalog.refresh()
            print(f"Flood wait cleared for {phone}")
            for family in families:
                print(f"  cleared family flood: {family}")
            return
        await db.update_account_flood(phone, None)
        cleared = await db.repos.accounts.list_active_family_floods(phone=phone)
        await db.repos.accounts.clear_family_floods(phone)
        print(f"Flood wait cleared for {phone}")
        for family in sorted(cleared.get(phone, {})):
            print(f"  cleared family flood: {family}")
    finally:
        await db.close()


def run(args: argparse.Namespace) -> None:
    """Thin argparse adapter over the ``*_impl`` bodies (legacy dispatch path).

    The production CLI routes ``account`` through the Typer ``app`` (#1123); this
    wrapper keeps the argparse leaf audit and command-level tests working. The
    ``add`` alias still resolves to send-code / verify-code based on ``--code``.
    Args are read via ``getattr`` defaults so partial test Namespaces stay usable
    (#1117).
    """
    action = getattr(args, "account_action", None)
    # ``add`` is a compatibility alias: with a code it verifies, otherwise it sends.
    if action == "add":
        action = "verify-code" if getattr(args, "code", None) else "send-code"

    if action == "export-session":
        asyncio.run(
            export_session_impl(
                args.config,
                account_id=getattr(args, "id", None),
                phone=getattr(args, "phone", None),
                as_json=getattr(args, "json", False),
            )
        )
    elif action == "import":
        asyncio.run(
            import_impl(
                args.config,
                phone=getattr(args, "phone", None),
                session_string=getattr(args, "session_string", None),
                session_string_stdin=getattr(args, "session_string_stdin", False),
                force=getattr(args, "force", False),
            )
        )
    elif action == "send-code":
        asyncio.run(
            send_code_impl(
                args.config,
                phone=args.phone,
                api_id=getattr(args, "api_id", None),
                api_hash=getattr(args, "api_hash", None),
            )
        )
    elif action == "verify-code":
        asyncio.run(
            verify_code_impl(
                args.config,
                phone=args.phone,
                code=args.code,
                password=getattr(args, "password", None),
                api_id=getattr(args, "api_id", None),
                api_hash=getattr(args, "api_hash", None),
            )
        )
    elif action == "info":
        asyncio.run(info_impl(args.config, phone=getattr(args, "phone", None)))
    elif action == "list":
        asyncio.run(list_impl(args.config))
    elif action == "toggle":
        asyncio.run(toggle_impl(args.config, account_id=args.id))
    elif action == "set-primary":
        asyncio.run(set_primary_impl(args.config, account_id=args.id))
    elif action == "delete":
        asyncio.run(delete_impl(args.config, account_id=args.id, notify_to=getattr(args, "notify_to", None)))
    elif action == "flood-status":
        asyncio.run(flood_status_impl(args.config))
    elif action == "flood-clear":
        asyncio.run(flood_clear_impl(args.config, phone=args.phone))


# --------------------------------------------------------------------------- #
# account → list / info / toggle / set-primary / delete / send-code /
#           verify-code / add / flood-status / flood-clear / export-session /
#           import  (export-session & import are the SSO secret-handling ops, #828)
# --------------------------------------------------------------------------- #

account_app = typer.Typer(no_args_is_help=True, help="Account management")


@account_app.command("attach")
def account_attach(ctx: typer.Context, phone: str = typer.Argument(...)) -> None:
    """Attach a shared account to this project."""
    from tg_agent.gateway.enrollment import enable_project

    apply_startup(ctx)
    try:
        run_async(enable_project(ctx.obj.config, [phone], config=runtime.validated_config(ctx.obj.config)))
    except DatabasePathError as exc:
        # #2352: the enrollment checks the database path itself — refused before
        # anything is written; the command says it as every database command does.
        cli_error(f"Error: {error_text(exc)}")
    print("Account attached to project")


@account_app.command("detach")
def account_detach(ctx: typer.Context, phone: str = typer.Argument(...)) -> None:
    """Detach an account without deleting the shared session."""
    apply_startup(ctx)

    async def detach():
        config, db = await runtime.init_db(ctx.obj.config)
        try:
            if not config.gateway:
                cli_error("Project is not connected to a shared gateway")
            accounts = await db.get_account_summaries()
            account = next((row for row in accounts if row.phone == phone), None)
            if account is None:
                cli_error("Project account not found")
            from tg_agent.gateway.catalog import ProjectAccountCatalog
            from tg_agent.gateway.client import TelegramGatewayClient

            client = await TelegramGatewayClient.from_config(config)
            try:
                await ProjectAccountCatalog(db, client).detach(cast(int, account.id))
            finally:
                await client.close()
        finally:
            await db.close()
    run_async(detach())
    print("Account detached from project; shared session retained")


@account_app.command("list")
def account_list(ctx: typer.Context) -> None:
    """List accounts."""
    apply_startup(ctx)
    run_async(list_impl(ctx.obj.config))


@account_app.command("info")
def account_info(
    ctx: typer.Context,
    phone: str | None = typer.Option(None, "--phone", help="Filter by phone number"),
) -> None:
    """Show profile info for connected accounts."""
    apply_startup(ctx)
    run_async(info_impl(ctx.obj.config, phone=phone))


@account_app.command("toggle")
def account_toggle(
    ctx: typer.Context,
    account_id: int = typer.Argument(..., metavar="id", help="Account id"),
) -> None:
    """Toggle account active state; in a gateway project, this project's own switch."""
    apply_startup(ctx)
    run_async(toggle_impl(ctx.obj.config, account_id=account_id))


@account_app.command("set-primary")
def account_set_primary(
    ctx: typer.Context,
    account_id: int = typer.Argument(..., metavar="id", help="Account id"),
) -> None:
    """Make account the primary one."""
    apply_startup(ctx)
    run_async(set_primary_impl(ctx.obj.config, account_id=account_id))


@account_app.command("delete")
def account_delete(
    ctx: typer.Context,
    account_id: int = typer.Argument(..., metavar="id", help="Account id"),
    notify_to: str | None = typer.Option(
        None,
        "--notify-to",
        help="Phone to reassign notifications to if deleting the notification account",
    ),
) -> None:
    """Delete account."""
    apply_startup(ctx)
    run_async(delete_impl(ctx.obj.config, account_id=account_id, notify_to=notify_to))


@account_app.command("send-code")
def account_send_code(
    ctx: typer.Context,
    phone: str = typer.Option(..., "--phone", help="Phone number with country code"),
    api_id: int | None = typer.Option(
        None, "--api-id", help="Telegram API ID (uses stored if omitted)"
    ),
    api_hash: str | None = typer.Option(
        None, "--api-hash", help="Telegram API hash (uses stored if omitted)"
    ),
) -> None:
    """Send Telegram auth code to phone."""
    apply_startup(ctx)
    run_async(send_code_impl(ctx.obj.config, phone=phone, api_id=api_id, api_hash=api_hash))


@account_app.command("verify-code")
def account_verify_code(
    ctx: typer.Context,
    phone: str = typer.Option(..., "--phone", help="Phone number with country code"),
    code: str = typer.Option(..., "--code", help="Auth code received in Telegram"),
    password: str | None = typer.Option(None, "--password", help="2FA password (if required)"),
    api_id: int | None = typer.Option(
        None, "--api-id", help="Telegram API ID (uses stored if omitted)"
    ),
    api_hash: str | None = typer.Option(
        None, "--api-hash", help="Telegram API hash (uses stored if omitted)"
    ),
) -> None:
    """Verify Telegram auth code and add account."""
    apply_startup(ctx)
    run_async(
        verify_code_impl(
            ctx.obj.config, phone=phone, code=code, password=password, api_id=api_id, api_hash=api_hash
        )
    )


@account_app.command("add")
def account_add(
    ctx: typer.Context,
    phone: str = typer.Option(..., "--phone", help="Phone number with country code"),
    code: str | None = typer.Option(None, "--code", help="Auth code received in Telegram"),
    password: str | None = typer.Option(None, "--password", help="2FA password (if required)"),
    api_id: int | None = typer.Option(
        None, "--api-id", help="Telegram API ID (uses stored if omitted)"
    ),
    api_hash: str | None = typer.Option(
        None, "--api-hash", help="Telegram API hash (uses stored if omitted)"
    ),
) -> None:
    """Compatibility alias for send-code / verify-code account onboarding."""
    apply_startup(ctx)
    # ``add`` resolves to verify-code when a --code is supplied, else send-code —
    # exactly as the old argparse run() adapter did.
    if code:
        run_async(
            verify_code_impl(
                ctx.obj.config,
                phone=phone,
                code=code,
                password=password,
                api_id=api_id,
                api_hash=api_hash,
            )
        )
    else:
        run_async(
            send_code_impl(ctx.obj.config, phone=phone, api_id=api_id, api_hash=api_hash)
        )


@account_app.command("flood-status")
def account_flood_status(ctx: typer.Context) -> None:
    """Show flood wait timers for all accounts."""
    apply_startup(ctx)
    run_async(flood_status_impl(ctx.obj.config))


@account_app.command("flood-clear")
def account_flood_clear(
    ctx: typer.Context,
    phone: str = typer.Option(..., "--phone", help="Account phone number"),
) -> None:
    """Clear flood wait for an account."""
    apply_startup(ctx)
    run_async(flood_clear_impl(ctx.obj.config, phone=phone))


@account_app.command("export-session")
def account_export_session(
    ctx: typer.Context,
    account_id: int | None = typer.Option(None, "--id", help="Account id"),
    phone: str | None = typer.Option(None, "--phone", help="Account phone number"),
    as_json: bool = typer.Option(False, "--json", help="Emit {phone, session_string} JSON"),
) -> None:
    """Print the decrypted StringSession for SSO (⚠️ full account access — keep secret).

    Exactly one of --id / --phone is required (the argparse mutually-exclusive
    group is enforced here — Typer has no native mutex group). The check runs
    *before* ``apply_startup`` so an invalid mutex is rejected at parse time, the
    way argparse rejected it during ``parse_args()`` — without first touching the
    env / logging / data dirs (matters in a read-only runtime, #1162 drift §3).
    The session string is NEVER logged.
    """
    if (account_id is None) == (phone is None):
        # Mirror argparse's "exactly one required" mutually-exclusive group.
        raise typer.BadParameter("provide exactly one of --id or --phone")
    apply_startup(ctx)
    run_async(
        export_session_impl(
            ctx.obj.config, account_id=account_id, phone=phone, as_json=as_json
        )
    )


@account_app.command("import")
def account_import(
    ctx: typer.Context,
    phone: str = typer.Option(..., "--phone", help="Phone number with country code"),
    session_string: str | None = typer.Option(
        None,
        "--session-string",
        help="Telegram StringSession to import (⚠️ appears in shell history — prefer --session-string-stdin)",
    ),
    session_string_stdin: bool = typer.Option(
        False,
        "--session-string-stdin",
        help="Read the StringSession from stdin (keeps the secret out of argv / shell history)",
    ),
    force: bool = typer.Option(
        False, "--force", help="Overwrite the session of an account that already exists for this phone"
    ),
) -> None:
    """Add an account from a ready StringSession (SSO import, skips login).

    Exactly one of --session-string / --session-string-stdin is required (the
    argparse mutually-exclusive group is enforced here). The check runs *before*
    ``apply_startup`` so an invalid mutex is rejected at parse time — without
    first touching the env / logging / data dirs (#1162 drift §3). The raw
    session string is never echoed back or logged.
    """
    if (session_string is None) == (not session_string_stdin):
        # Mirror argparse's required mutually-exclusive group: exactly one source.
        raise typer.BadParameter(
            "provide exactly one of --session-string or --session-string-stdin"
        )
    apply_startup(ctx)
    run_async(
        import_impl(
            ctx.obj.config,
            phone=phone,
            session_string=session_string,
            session_string_stdin=session_string_stdin,
            force=force,
        )
    )

