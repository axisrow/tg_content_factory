"""Safe project account projections and explicit machine-owner enrollment."""

from __future__ import annotations

import asyncio
import logging
from contextlib import asynccontextmanager
from pathlib import Path

from tg_agent.gateway.client import GatewayRequestError, TelegramGatewayClient
from tg_agent.telegram.relay import RelayConnection, RelayEndpoint, RelayRemoteError
from tg_agent.telegram.utils import chat_id_and_type

logger = logging.getLogger(__name__)

#: What the dialog cache and the resolver call a personal dialog: a user, a bot, the
#: account's own Saved Messages — the kinds `ping create` accepts (#2364).
_PERSONAL_DIALOG_KINDS = ("dm", "bot", "saved")


class GatewayAdministrator:
    """The machine owner's relay link: enrollment and shared-account administration."""

    def __init__(self, connection: RelayConnection):
        self.connection = connection

    @classmethod
    async def connect(cls, root: Path) -> GatewayAdministrator:
        from tg_agent.gateway.runtime import ensure_gateway

        record = await asyncio.to_thread(ensure_gateway, root)
        token = await asyncio.to_thread((root / "gateway-admin.token").read_text, encoding="utf-8")
        connection = await RelayConnection.open(
            RelayEndpoint(port=int(record["port"]), token=token.strip(), pid=int(record["pid"]),
                          protocol=int(record["protocol"]))
        )
        return cls(connection)

    async def call(self, op: str, payload: dict | None = None, **fields):
        try:
            if payload is not None:
                fields["body"] = payload
            return await self.connection.call("admin." + op, **fields)
        except RelayRemoteError as exc:
            raise GatewayRequestError(exc.status, str(exc)) from None

    async def close(self) -> None:
        await self.connection.close()


def switches(row: dict) -> dict[str, bool | None]:
    """The two switches of a project catalog row (#2242).

    ``project`` is this project's own (``grants.active``), ``shared`` the gateway's master
    switch on the account (``accounts.active``) and ``active`` their conjunction — the
    account is usable here only while both are on. A gateway of an older build reports
    neither switch: both read ``None``.
    """
    reported = {name: row.get(key) for name, key in (("project", "project_active"), ("shared", "shared_active"))}
    return {name: None if value is None else bool(value) for name, value in reported.items()} | {
        "active": bool(row["active"])}


def flipped(state: dict) -> bool:
    """What a toggle writes for this project: the opposite of its own switch (of ``active``
    alone on a gateway of an older build, which reports no switches)."""
    return not (state["active"] if state["project"] is None else state["project"])


class ProjectAccountCatalog:
    def __init__(self, db, client: TelegramGatewayClient):
        self.db = db
        self.client = client

    async def refresh(self) -> list[dict]:
        """Mirror the live catalog; the rows are what the gateway answered."""
        rows = await self.client.accounts()
        await self.db.repos.accounts.sync_gateway_catalog(rows)
        return rows

    async def reference(self, local_id: int) -> str:
        cursor = await self.db.db.execute("SELECT account_id FROM gateway_account_refs WHERE local_id=?",
                                          (local_id,))
        row = await cursor.fetchone()
        if row is None:
            raise ValueError("Project account not found")
        return row[0]

    async def switches(self, local_id: int) -> dict:
        """Both switches as the gateway holds them now — never the mirror's ``active`` alone."""
        reference = await self.reference(local_id)
        row = next((row for row in await self.refresh() if row["id"] == reference), None)
        if row is None:  # the account left the catalog while the mirror still held it
            raise ValueError("Project account not found")
        return switches(row)

    async def toggle(self, local_id: int) -> tuple[dict, dict]:
        """Flip this project's own switch on the account (#2242); the switches before and after.

        The next state is read off the gateway, never off the effective ``active``: with the
        master switch off the account reads inactive in every project, and a toggle derived
        from that wrote "on" over an own switch already on — nothing moved, while the line
        said ``active=True`` over an account that stayed off.
        """
        before = await self.switches(local_id)
        await self.client.update_account(await self.reference(local_id), active=flipped(before))
        return before, await self.switches(local_id)

    async def update(self, local_id: int, *, primary=False):
        await self.client.update_account(await self.reference(local_id), primary=primary)
        await self.refresh()

    async def detach(self, local_id: int):
        await self.client.detach(await self.reference(local_id))
        await self.refresh()

    async def import_session(self, phone, session):
        await self.client.auth("import", {"phone": phone, "session_string": session})
        await self.refresh()

    async def export_session(self, local_id):
        return await self.client.export_session(await self.reference(local_id))


@asynccontextmanager
async def project_catalog(config, db):
    """An authenticated, short-lived account catalog for the CLI and tools."""
    client = await TelegramGatewayClient.from_config(config)
    try:
        yield ProjectAccountCatalog(db, client)
    finally:
        await client.close()


async def gateway_account_id(db, phone: str) -> str | None:
    """The shared gateway's account id for a project phone, from the mirrored catalog."""
    cursor = await db.db.execute(
        "SELECT r.account_id FROM gateway_account_refs r JOIN accounts a ON a.id = r.local_id WHERE a.phone = ?",
        (phone,),
    )
    row = await cursor.fetchone()
    return row[0] if row else None


async def _dialog_kind(db, phone: str, dialog_id: int) -> str:
    """What kind of dialog ``dialog_id`` names for the account: by its form first — a
    marked ``-100…`` id is a channel or a supergroup, a negative one a basic group —
    then by the account's dialog cache, where a bare channel id is told from a user id
    by nothing else; an id the cache does not hold keeps what its form said."""
    kind = chat_id_and_type(dialog_id)[1]
    if kind == "dm":
        dialog = await db.repos.dialog_cache.get_dialog(phone, dialog_id)
        if dialog is not None:
            kind = dialog["channel_type"]
    return kind


def auto_reply_guard(db, client: TelegramGatewayClient):
    """``(phone, dialog_id) -> str | None``: ``None`` — this project may send automatic
    messages in the dialog; a string — why it may not, worded for the row and the log
    (#2340).

    The gateway answers who holds the claim (#1868), and the decision is the project's:
    a dialog another project claims is refused, and a personal dialog nobody claims is
    the account's own chat — a monitor the operator created for it is the operator's
    decision, and it is pinged. Personal is what `ping create --dialog-id` accepts
    (``_dialog_kind``); a channel or a group keeps needing the claim. A gateway of an
    older build answers a bare bool and cannot say which of the two refusals it was:
    that reason claims nothing about another project.
    """

    async def guard(phone: str, dialog_id: int) -> str | None:
        account_id = await gateway_account_id(db, phone)
        if account_id is None:
            return f"account {phone} is not an account of this gateway project"
        claim = f"gateway reply-owner {phone} {dialog_id}"
        state = await client.can_auto_reply(account_id, dialog_id)
        if state is True or state == "owner":
            return None
        if state is False:
            # A gateway of an older build answered the boolean check: it cannot
            # say another project owns the dialog — the reason claims nothing
            # about another project's claim.
            return (
                f"this project does not own automatic replies in this dialog; "
                f"{claim} claims it for this project"
            )
        if state == "other":
            return (
                "another project owns automatic replies in this dialog; "
                f"{claim} claims it for this project once it is released"
            )
        if state == "unclaimed":
            kind = await _dialog_kind(db, phone, dialog_id)
            if kind in _PERSONAL_DIALOG_KINDS:
                return None
            return (
                f"automatic replies in dialog {dialog_id} are claimed by nobody, and it is a "
                f"{kind}: only the owner may ping there; {claim} claims them for this project"
            )
        return f"this project does not own automatic replies in this dialog; {claim} claims it for this project"

    return guard


async def restore_gateway_bots(db, client: TelegramGatewayClient, project_id: str) -> int:
    """Take back notification bots a pre-#1868 enrollment moved into the gateway.

    Projects send notifications natively again; a bot whose token was blanked
    locally at enrollment gets it back from the gateway. Returns the count.
    """
    from tg_agent.models import NotificationBot

    marker = f"gateway_bots_restored:{project_id}"
    if await db.get_setting(marker) is not None:
        return 0
    bots = [NotificationBot.model_validate(payload) for payload in await client.export_bots()]
    return await db.repos.notification_bots.restore_legacy_bots(marker, bots)


async def connect_project(config, db) -> TelegramGatewayClient:
    """Connect a gateway project: mirror its catalog and take back its notification bots.

    The worker and every CLI process start here, so a project that only ever
    runs the CLI also gets the bot tokens an older enrollment moved away.
    """
    client = await TelegramGatewayClient.from_config(config)
    try:
        await ProjectAccountCatalog(db, client).refresh()
        if await restore_gateway_bots(db, client, config.gateway["project_id"]):
            logger.info("Notification bots restored from the shared gateway")
    except BaseException:
        await client.close()
        raise
    return client


def shared_project(config):
    return isinstance(getattr(config, "gateway", None), dict) and bool(config.gateway)
