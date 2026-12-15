"""The shared gateway served over the session-owner relay (#1868).

Projects open one relay connection with their token: their Telegram requests run
on the gateway's connection of a granted account, and the control plane (catalog,
grants, logins, DM events, reply ownership) is made of relay operations. The
administrator token reaches only the ``admin.*`` operations. New DM events are
pushed to the project's DM consumer instead of being polled for.
"""

from __future__ import annotations

import asyncio
import json
import os
import re
import sqlite3
import time
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any, cast

import pytest
from telethon import functions, types

from tests.test_relay import FakeOwnerClient
from tests.test_rpc_guard_integration import make_pool, make_session
from tg_agent.database import Database
from tg_agent.gateway import event_consumer
from tg_agent.gateway.catalog import GatewayAdministrator, ProjectAccountCatalog
from tg_agent.gateway.client import GatewayRequestError, TelegramGatewayClient
from tg_agent.gateway.event_consumer import GatewayEventConsumer
from tg_agent.gateway.server import GatewayHub
from tg_agent.gateway.store import GatewayStore, private_key
from tg_agent.gateway.telegram import LiveTelegramAccess
from tg_agent.models import Account, DmMessage, TelegramCommand, TelegramCommandStatus
from tg_agent.services.telegram_command_dispatcher import TelegramCommandDispatcher
from tg_agent.telegram import backends
from tg_agent.telegram.client_pool import ClientPool
from tg_agent.telegram.pool_dialogs import DialogFetchResult
from tg_agent.telegram.relay import (
    RELAY_PROTOCOL,
    RelayAccountUnavailableError,
    RelayConnection,
    RelayEndpoint,
    RelayServer,
    RelayTelegramClient,
    RelayUnauthorizedError,
)
from tg_shared.auth import TelegramAuth

pytestmark = pytest.mark.aiosqlite_serial

PROJECT_A = "11111111-1111-4111-8111-111111111111"
PROJECT_B = "22222222-2222-4222-8222-222222222222"
TOKEN_A = "a" * 40
TOKEN_B = "b" * 40
PHONE = "+10000000001"
OTHER = "+10000000002"


class Access:
    """The gateway's Telegram side: one fake owner connection per shared account."""

    def __init__(self):
        self.clients: dict[str, FakeOwnerClient] = {}
        self.dropped: list[str] = []
        self.on_event = None

    async def start(self):
        pass

    async def remove_account(self, account):
        self.dropped.append(account)

    async def connection(self, project, account):
        return SimpleNamespace(raw_client=self.clients.setdefault(account, FakeOwnerClient()))

    def account_status(self, account):
        return {"connected": account in self.clients}

    async def close(self):
        pass


@pytest.fixture
async def gateway(tmp_path):
    root = tmp_path / "shared"
    store = GatewayStore(root)
    admin_token = private_key(root, "gateway-admin.token")
    await store.open()
    access = Access()
    hub = GatewayHub(store, access, admin_token=admin_token)
    server = RelayServer(hub, ops=hub.ops)
    port = await server.start()
    await store.register_project(PROJECT_A, tmp_path / "a", TOKEN_A)
    await store.register_project(PROJECT_B, tmp_path / "b", TOKEN_B)
    account = await store.import_account(PHONE, "session-one")
    other = await store.import_account(OTHER, "session-two")
    await store.grant(PROJECT_A, account, primary=True)
    await store.grant(PROJECT_B, other)
    connections: list[RelayConnection] = []

    async def connect(token: str) -> RelayConnection:
        endpoint = RelayEndpoint(port=port, token=token, pid=os.getpid(), protocol=RELAY_PROTOCOL)
        connection = await RelayConnection.open(endpoint)
        connections.append(connection)
        return connection

    try:
        yield SimpleNamespace(store=store, hub=hub, access=access, connect=connect, admin_token=admin_token,
                              account=account, other=other)
    finally:
        for connection in connections:
            await connection.close()
        await server.stop()
        await hub.close()
        await store.close()


async def _telegram(connection: RelayConnection, phone: str) -> RelayTelegramClient:
    client = RelayTelegramClient(connection, phone, flood_sleep_threshold=0)
    await client.connect()
    return client


async def test_a_project_token_reaches_only_its_granted_accounts(gateway):
    connection = await gateway.connect(TOKEN_A)

    assert connection.phones == [PHONE]
    rows = await TelegramGatewayClient(connection).accounts()
    assert [(row["id"], row["phone"]) for row in rows] == [(gateway.account, PHONE)]

    state = await (await _telegram(connection, PHONE))(functions.updates.GetStateRequest())
    assert isinstance(state, types.updates.State)
    assert len(gateway.access.clients[gateway.account].calls) == 1
    with pytest.raises(RelayAccountUnavailableError):
        await (await _telegram(connection, OTHER))(functions.updates.GetStateRequest())
    assert gateway.other not in gateway.access.clients


async def test_a_disabled_grant_stops_requests_at_once(gateway):
    connection = await gateway.connect(TOKEN_A)
    telegram = await _telegram(connection, PHONE)
    await telegram(functions.updates.GetStateRequest())

    await TelegramGatewayClient(connection).update_account(gateway.account, active=False)

    with pytest.raises(RelayAccountUnavailableError):
        await telegram(functions.updates.GetStateRequest())


async def test_a_projects_own_switch_stops_only_its_requests_and_the_shared_switch_stops_all(gateway):
    """#2242: one shared account, two projects. The switch a project flips is its own —
    the other project keeps reading and the gateway's master switch does not move. The
    master switch off stops every project, whatever its own switch says."""
    await gateway.store.grant(PROJECT_B, gateway.account)
    project_a = TelegramGatewayClient(await gateway.connect(TOKEN_A))
    project_b = TelegramGatewayClient(await gateway.connect(TOKEN_B))
    admin = GatewayAdministrator(await gateway.connect(gateway.admin_token))
    telegram_a = await _telegram(project_a.connection, PHONE)
    telegram_b = await _telegram(project_b.connection, PHONE)
    await telegram_a(functions.updates.GetStateRequest())
    await telegram_b(functions.updates.GetStateRequest())
    owner = gateway.access.clients[gateway.account]
    served = len(owner.calls)

    await project_a.update_account(gateway.account, active=False)  # what `account toggle` sends

    with pytest.raises(RelayAccountUnavailableError):
        await telegram_a(functions.updates.GetStateRequest())
    await telegram_b(functions.updates.GetStateRequest())
    assert len(owner.calls) == served + 1
    assert await _switches(project_a, PHONE) == {"project": 0, "shared": 1, "active": 0}
    assert await _switches(project_b, PHONE) == {"project": 1, "shared": 1, "active": 1}
    listing = await admin.call("accounts.list")  # `gateway account list`: the master switch alone
    assert [(row["phone"], row["active"]) for row in listing if row["phone"] == PHONE] == [(PHONE, 1)]

    await admin.call("accounts.update", {"phone": PHONE, "active": False})  # `account disable --shared`

    with pytest.raises(RelayAccountUnavailableError):
        await telegram_b(functions.updates.GetStateRequest())
    assert len(owner.calls) == served + 1
    await project_b.update_account(gateway.account, active=True)  # a project's own "on" cannot override it
    assert await _switches(project_b, PHONE) == {"project": 1, "shared": 0, "active": 0}
    with pytest.raises(RelayAccountUnavailableError):
        await telegram_b(functions.updates.GetStateRequest())
    assert len(owner.calls) == served + 1


async def test_a_toggle_of_an_account_the_gateway_deleted_meanwhile_names_it(gateway, db):
    """An administrator delete the project's mirror has not caught up with (a toggle queued
    before the next periodic refresh): the read names the missing account."""
    project = TelegramGatewayClient(await gateway.connect(TOKEN_A))
    await ProjectAccountCatalog(db, project).refresh()
    local_id = (await db.get_account_summaries(active_only=False))[0].id
    admin = GatewayAdministrator(await gateway.connect(gateway.admin_token))
    await admin.call("accounts.update", {"phone": PHONE, "delete": True})

    with pytest.raises(ValueError, match="Project account not found"):
        await ProjectAccountCatalog(db, project).toggle(local_id)


async def _switches(client: TelegramGatewayClient, phone: str) -> dict:
    """The two switches of one account in this project's catalog, with their conjunction."""
    row = next(row for row in await client.accounts() if row["phone"] == phone)
    return {name: row[key] for name, key in (("project", "project_active"), ("shared", "shared_active"),
                                              ("active", "active"))}


async def test_unknown_tokens_are_refused_at_handshake(gateway):
    with pytest.raises(RelayUnauthorizedError):
        await gateway.connect("z" * 40)


async def test_project_and_administrator_operations_are_separate(gateway):
    project = TelegramGatewayClient(await gateway.connect(TOKEN_A))
    with pytest.raises(GatewayRequestError) as refused:
        await project.call("admin.accounts.list")
    assert refused.value.status == 403

    admin_connection = await gateway.connect(gateway.admin_token)
    assert admin_connection.phones == []
    with pytest.raises(GatewayRequestError) as refused:
        await TelegramGatewayClient(admin_connection).accounts()
    assert refused.value.status == 403
    with pytest.raises(RelayAccountUnavailableError):
        await (await _telegram(admin_connection, PHONE))(functions.updates.GetStateRequest())


async def test_a_project_cannot_touch_another_projects_account(gateway):
    project = TelegramGatewayClient(await gateway.connect(TOKEN_A))

    with pytest.raises(GatewayRequestError) as refused:
        await project.export_session(gateway.other)
    assert refused.value.status == 403
    with pytest.raises(GatewayRequestError) as refused:
        await project.clear_flood(gateway.other)
    assert refused.value.status == 403
    assert await project.export_session(gateway.account) == "session-one"


async def test_new_dm_events_are_pushed_to_subscribed_projects(gateway):
    project_a = TelegramGatewayClient(await gateway.connect(TOKEN_A))
    project_b = TelegramGatewayClient(await gateway.connect(TOKEN_B))
    pushed = asyncio.Event()
    await project_a.subscribe_events(pushed.set)
    payload = {"kind": "dm", "dialog_id": 5, "message_id": 9, "text": "hi", "out": False, "date": None}

    await gateway.store.record_event(gateway.account, "5:9:0", payload, now=time.time())
    await gateway.access.on_event(gateway.account)  # what LiveTelegramAccess does after journaling

    async with asyncio.timeout(5):
        await pushed.wait()
    events = await project_a.events(0)
    assert [(event["account_id"], event["payload"]["text"]) for event in events] == [(gateway.account, "hi")]
    assert await project_b.events(0) == []
    await project_a.acknowledge(events[0]["id"])


async def test_dm_pushes_skip_projects_without_a_grant_on_the_account(gateway):
    project_b = TelegramGatewayClient(await gateway.connect(TOKEN_B))
    pushed = asyncio.Event()
    await project_b.subscribe_events(pushed.set)
    payload = {"kind": "dm", "dialog_id": 5, "message_id": 9, "text": "hi", "out": False, "date": None}
    await gateway.store.record_event(gateway.account, "5:9:0", payload, now=time.time())

    await gateway.access.on_event(gateway.account)  # an account granted only to project A
    await asyncio.sleep(0.1)
    assert not pushed.is_set()

    await gateway.access.on_event(gateway.other)  # project B's own account
    async with asyncio.timeout(5):
        await pushed.wait()


async def test_a_message_deletion_is_journaled_for_the_project(gateway):
    # The real journaling side; the fixture's Access double has no Telegram events.
    access = LiveTelegramAccess(gateway.store, cast("TelegramAuth", None))
    project = TelegramGatewayClient(await gateway.connect(TOKEN_A))

    class Deletion:
        chat_id = -100123
        deleted_ids = [9, 8]

    await access._deleted(gateway.account, Deletion())

    events = await project.events(0)
    assert [(event["payload"]["kind"], event["payload"]["chat_id"],
             event["payload"]["message_ids"]) for event in events] == [("deleted", -100123, [8, 9])]
    # A replayed Telegram update dedupes on the event identity.
    await access._deleted(gateway.account, Deletion())
    assert len(await project.events(0)) == 1


async def test_a_private_chat_deletion_journals_no_chat(gateway):
    access = LiveTelegramAccess(gateway.store, cast("TelegramAuth", None))
    project = TelegramGatewayClient(await gateway.connect(TOKEN_A))

    class Deletion:
        chat_id = None
        deleted_ids = [7]

    await access._deleted(gateway.account, Deletion())

    events = await project.events(0)
    assert [(event["payload"]["kind"], event["payload"]["chat_id"],
             event["payload"]["message_ids"]) for event in events] == [("deleted", None, [7])]


async def test_a_stuck_subscriber_does_not_delay_dm_pushes_to_the_others(gateway):
    class Subscriber:
        closed = False

        def __init__(self, push):
            self.push = push

    async def stuck(_kind):
        await asyncio.Future()  # a client whose socket buffer is full

    pushed = asyncio.Event()

    async def healthy(_kind):
        pushed.set()

    gateway.hub._event_listeners[Subscriber(stuck)] = PROJECT_A
    gateway.hub._event_listeners[Subscriber(healthy)] = PROJECT_A
    fan_out = asyncio.create_task(gateway.hub.notify_events(gateway.account))
    try:
        async with asyncio.timeout(5):
            await pushed.wait()
    finally:
        fan_out.cancel()
        await asyncio.gather(fan_out, return_exceptions=True)


async def test_an_expired_event_cursor_asks_for_history_recovery(gateway):
    project = TelegramGatewayClient(await gateway.connect(TOKEN_A))
    payload = {"kind": "dm", "dialog_id": 5, "message_id": 1, "text": "old", "out": False, "date": None}
    await gateway.store.record_event(gateway.account, "5:1:0", payload, now=time.time() - 8 * 86400)

    with pytest.raises(GatewayRequestError) as expired:
        await project.events(0)

    assert expired.value.status == 410
    assert await project.event_floor() == 1


async def test_automatic_replies_have_one_owner_per_dialog(gateway):
    await gateway.store.grant(PROJECT_B, gateway.account)
    project_a = TelegramGatewayClient(await gateway.connect(TOKEN_A))
    project_b = TelegramGatewayClient(await gateway.connect(TOKEN_B))

    assert await project_a.reply_owner(gateway.account, 77) is True
    with pytest.raises(GatewayRequestError) as taken:
        await project_b.reply_owner(gateway.account, 77)
    assert taken.value.status == 409
    assert await project_a.can_auto_reply(gateway.account, 77) == "owner"
    assert await project_b.can_auto_reply(gateway.account, 77) == "other"

    await project_a.reply_owner(gateway.account, 77, release=True)
    assert await project_b.reply_owner(gateway.account, 77) is True


async def test_the_reply_owner_check_says_who_holds_the_claim(gateway):
    """#2340: `reply_owner.state` answers `owner`, `other` or `unclaimed` — a dialog
    nobody claimed used to be the same `False` as a dialog another project owned, and
    a ping monitor blamed that project for an unclaimed personal dialog. An account
    the project is not granted answers nothing about anybody's claims."""
    project_a = TelegramGatewayClient(await gateway.connect(TOKEN_A))

    assert await project_a.can_auto_reply(gateway.account, 77) == "unclaimed"
    await gateway.store.grant(PROJECT_B, gateway.account)
    await gateway.store.assign_reply_owner(PROJECT_B, gateway.account, 77)
    assert await project_a.can_auto_reply(gateway.account, 77) == "other"
    assert await project_a.can_auto_reply(gateway.account, 78) == "unclaimed"

    with pytest.raises(GatewayRequestError) as refused:
        await project_a.can_auto_reply(gateway.other, 77)
    assert refused.value.status == 403


async def test_the_boolean_check_says_owner_alone(gateway):
    """#2340 review: an older worker reads the bare bool of `reply_owner.check`, and
    the worded states are all truthy — `other` leaked through `if not state` and an
    older worker pinged a dialog another project owns. `True` is the owner alone."""
    project_a = TelegramGatewayClient(await gateway.connect(TOKEN_A))

    assert await project_a.call("reply_owner.check", account_id=gateway.account, dialog_id=77) is False
    await gateway.store.grant(PROJECT_B, gateway.account)
    await gateway.store.assign_reply_owner(PROJECT_B, gateway.account, 77)
    assert await project_a.call("reply_owner.check", account_id=gateway.account, dialog_id=77) is False
    await gateway.store.assign_reply_owner(PROJECT_A, gateway.account, 79)
    assert await project_a.call("reply_owner.check", account_id=gateway.account, dialog_id=79) is True


async def test_the_administrator_imports_grants_and_retires_accounts(gateway):
    admin = GatewayAdministrator(await gateway.connect(gateway.admin_token))

    account = await admin.call("accounts.import", {"phone": "+10000000003", "session": "session-three"})
    assert await admin.call("grants", {"project_id": PROJECT_B, "phone": "+10000000003"}) == account
    assert {row["phone"] for row in await admin.call("accounts.list")} == {PHONE, OTHER, "+10000000003"}
    assert await admin.call("accounts.export", phone="+10000000003") == "session-three"
    project_b = await gateway.connect(TOKEN_B)
    assert set(project_b.phones) == {OTHER, "+10000000003"}

    await admin.call("accounts.update", {"phone": "+10000000003", "active": False})

    assert account in gateway.access.dropped
    assert await project_b.refresh_phones() == [OTHER]
    with pytest.raises(GatewayRequestError) as invalid:
        await admin.call("grants", {"project_id": "not-a-uuid", "phone": OTHER})
    assert invalid.value.status == 422


async def test_a_project_pool_on_the_gateway_relay_runs_on_the_shared_connection(gateway, db, monkeypatch):
    async def no_lock(*_args, **_kwargs):
        raise AssertionError("a gateway project never takes the session lock")

    monkeypatch.setattr(backends, "acquire_session_lock", no_lock)
    me = types.User(id=4242, access_hash=1, first_name="Shared", is_self=True)
    gateway.access.clients[gateway.account] = FakeOwnerClient(lambda request: [me])
    await db.add_account(Account(phone=PHONE, session_string="", is_active=True))
    pool = ClientPool(TelegramAuth(1, "hash"), db, relay=await gateway.connect(TOKEN_A))
    try:
        await pool.initialize()
        session: Any = pool.clients[PHONE]
        raw = session.raw_client
        assert isinstance(raw, RelayTelegramClient)
        me = await raw.get_me()
        assert isinstance(me, types.User) and me.id == 4242
    finally:
        await pool.disconnect_all()


async def test_a_refusal_the_gateway_issues_is_not_dispatched_and_names_the_account(gateway, db, monkeypatch):
    """#2117, the live chain offline: the gateway's own send budget refuses a relayed
    send. The queue rows used to read "delivery uncertain" — the project's guard
    counted the request as a write when it left for the owner — and to name the
    account by the gateway's store id, the key the owner refused it under."""
    async def no_lock(*_args, **_kwargs):
        raise AssertionError("a gateway project never takes the session lock")

    monkeypatch.setattr(backends, "acquire_session_lock", no_lock)
    budget = make_pool(send_cap=1)
    assert budget._rate_limit_gate.try_acquire(gateway.account, "send") == 0  # the window's last slot, spent
    owner, sent = make_session(budget, phone=gateway.account)
    gateway.access.clients[gateway.account] = owner.raw_client
    await db.add_account(Account(phone=PHONE, session_string="", is_active=True))
    pool = ClientPool(TelegramAuth(1, "hash"), db, relay=await gateway.connect(TOKEN_A))
    try:
        await pool.initialize()
        repo = db.repos.telegram_commands
        command_ids = [
            await repo.create_command(TelegramCommand(
                command_type="dialogs.send", payload={"phone": PHONE, "recipient": 42, "text": f"hello {n}"},
            ))
            for n in range(3)
        ]
        dispatcher = TelegramCommandDispatcher(db, pool)
        for _ in command_ids:
            await dispatcher._run_iteration()

        rows = [await repo.get_command(command_id) for command_id in command_ids]
        assert all(row.status == TelegramCommandStatus.PENDING and row.run_after for row in rows)
        assert [row.result_payload["state"] for row in rows] == ["waiting_flood_wait"] * 3
        assert [row.result_payload["phone"] for row in rows] == [PHONE] * 3
        assert [row.result_payload["delivery_state"] for row in rows] == ["not_sent"] * 3
        assert {re.sub(r"retry in \d+s", "retry in Ns", row.error) for row in rows} == {
            "local throttling by gate, rpc=SendMessageRequest, operation=telegram_send_message, "
            "not dispatched; retry in Ns"
        }
        assert sent == []  # nothing reached the transport
    finally:
        await pool.disconnect_all()


async def _rows(db, sql, params=()):
    cursor = await db.db.execute(sql, params)
    return [tuple(row) for row in await cursor.fetchall()]


async def _acknowledged(store, project):
    async with store.transaction() as conn:
        async with conn.execute("SELECT event_id FROM acknowledgements WHERE project_id=?", (project,)) as cur:
            row = await cur.fetchone()
    return row[0] if row else None


async def test_the_project_event_consumer_stores_pushed_events_at_once(gateway, db, monkeypatch):
    # Only the push can deliver within the test: the safety-net poll is a minute away.
    monkeypatch.setattr(event_consumer, "_EVENT_POLL_SEC", 60.0)
    consumer = GatewayEventConsumer(None, db, TelegramGatewayClient(await gateway.connect(TOKEN_A)))
    # A pass writes its rows and commits them, and this connection shows the rows
    # before the commit: "a row is there" is not "the pass is over", and stopping
    # the consumer in between rolls the pass back. So the test waits for passes.
    pass_done = asyncio.Event()
    consume = consumer.consume

    async def consume_then_signal():
        done = await consume()
        pass_done.set()
        return done

    consumer.consume = consume_then_signal
    await consumer.start()
    try:
        async with asyncio.timeout(5):
            await pass_done.wait()
        pass_done.clear()
        payload = {"kind": "dm", "dialog_id": 5, "message_id": 9, "text": "hi", "out": False,
                   "date": "2026-11-01T10:00:00+00:00"}
        await gateway.store.record_event(gateway.account, "5:9:0", payload, now=time.time())
        await gateway.access.on_event(gateway.account)

        async with asyncio.timeout(5):
            while True:
                await pass_done.wait()
                pass_done.clear()
                if await _rows(db, "SELECT 1 FROM incoming_dms"):
                    break
    finally:
        await consumer.stop()

    assert await _rows(db, "SELECT phone,chat_id,message_id,text,out FROM dm_messages") == [(PHONE, 5, 9, "hi", 0)]
    assert await _rows(db, "SELECT message_id,processed FROM incoming_dms") == [(9, 0)]
    assert await db.get_setting("gateway_event_cursor") == "1"
    assert await _acknowledged(gateway.store, PROJECT_A) == 1


async def test_the_event_consumer_stores_deletions_alongside_dms(gateway, db):
    dm = {"kind": "dm", "dialog_id": 5, "message_id": 9, "text": "hi", "out": False, "date": None}
    await gateway.store.record_event(gateway.account, "5:9:0", dm, now=time.time())
    deletion = {"kind": "deleted", "chat_id": -100123, "message_ids": [41, 42]}
    await gateway.store.record_event(gateway.account, "deleted:-100123:41,42", deletion, now=time.time())
    consumer = GatewayEventConsumer(None, db, TelegramGatewayClient(await gateway.connect(TOKEN_A)))

    await consumer.consume()

    assert await _rows(db, "SELECT phone,chat_id,message_id FROM observed_deletions ORDER BY message_id") == [
        (PHONE, -100123, 41), (PHONE, -100123, 42)]
    assert await _rows(db, "SELECT phone,chat_id,message_id,text,out FROM dm_messages") == [(PHONE, 5, 9, "hi", 0)]
    assert await db.get_setting("gateway_event_cursor") == "2"
    assert await _acknowledged(gateway.store, PROJECT_A) == 2


async def test_an_expired_event_cursor_recovers_dm_history_on_the_relay(gateway, db, monkeypatch):
    old = {"kind": "dm", "dialog_id": 5, "message_id": 1, "text": "expired", "out": False, "date": None}
    await gateway.store.record_event(gateway.account, "5:1:0", old, now=time.time() - 8 * 86400)
    await _archive(db, 1)  # the dialog's known point: recovery reads on from it
    missed = SimpleNamespace(id=3, date=datetime.now(timezone.utc) - timedelta(minutes=5), text="missed", out=False)
    pages = [[missed], []]
    reads = []

    async def history(raw_client, *, api_id, api_hash, peer, min_id, limit, offset_date=None):
        reads.append((raw_client, peer, min_id))
        return pages.pop(0)

    class Pool:
        released: list[str] = []

        async def get_dialogs_for_phone(self, phone, *, include_dm, refresh):
            return [{"channel_type": "dm", "dialog_id": 5, "channel_id": 5},
                    {"channel_type": "channel", "channel_id": 123}]

        async def get_client_by_phone(self, phone):
            return SimpleNamespace(raw_client="relayed-client"), phone

        async def release_client(self, phone):
            self.released.append(phone)

    monkeypatch.setattr(event_consumer, "read_dialog_history_since", history)
    pool = Pool()
    consumer = GatewayEventConsumer(pool, db, TelegramGatewayClient(await gateway.connect(TOKEN_A)))

    await consumer.consume()

    assert reads == [("relayed-client", 5, 1), ("relayed-client", 5, 3)]
    assert pool.released == [PHONE]
    # The default catch-up mode journals recovered messages without replying to them.
    assert await _rows(db, "SELECT message_id,text,processed FROM incoming_dms") == [(3, "missed", 1)]
    assert await db.get_setting("gateway_event_cursor") == "1"
    assert await _acknowledged(gateway.store, PROJECT_A) == 1
    assert consumer.status()["resync_required"] is False


async def test_the_worker_pool_picks_up_accounts_the_gateway_serves_later(gateway, db):
    """An account granted, or out of a flood wait, after the worker started joins its
    relayed pool with the catalog refresh; a flooded one waits (main re-read every 5 s)."""
    await gateway.store.grant(PROJECT_A, gateway.other)
    await gateway.store.flood(gateway.other, time.time() + 600)
    initialized = asyncio.Event()

    class Pool:
        phones = None

        async def initialize(self, *, phones=None):
            self.phones = phones
            initialized.set()

    pool = Pool()
    consumer = GatewayEventConsumer(pool, db, TelegramGatewayClient(await gateway.connect(TOKEN_A)))
    await consumer.start()
    try:
        async with asyncio.timeout(5):
            await initialized.wait()
    finally:
        await consumer.stop()

    assert pool.phones == [PHONE]


class _RelayedDmClient:
    """The raw client a relayed pool hands out: only forward history pages are read."""

    def __init__(self, messages):
        self._messages = messages

    def iter_messages(self, peer, limit=200, min_id=0, reverse=False):
        async def page():
            for message in self._messages:
                if message.id > min_id:
                    yield message

        return page()


class _RecoveryPool:
    def __init__(self, raw_client):
        self.raw_client = raw_client
        self.sweeps = 0

    async def get_dialogs_for_phone(self, phone, *, include_dm, refresh):
        self.sweeps += 1
        return [{"channel_type": "dm", "dialog_id": 5, "channel_id": 5}]

    async def get_client_by_phone(self, phone):
        return SimpleNamespace(raw_client=self.raw_client), phone

    async def release_client(self, phone):
        pass


async def _expire_the_event_cursor(gateway):
    old = {"kind": "dm", "dialog_id": 5, "message_id": 1, "text": "expired", "out": False, "date": None}
    await gateway.store.record_event(gateway.account, "5:1:0", old, now=time.time() - 8 * 86400)


async def _archive(db, message_id, *, chat_id=5):
    """One archived message: the dialog's known point, from which a recovery reads on."""
    await db.repos.dm_messages.record(DmMessage(
        phone=PHONE, chat_id=chat_id, message_id=message_id, out=False, text="known",
        message_date=datetime.now(timezone.utc) - timedelta(days=30),
    ))


async def test_dm_recovery_reads_on_from_the_archive_and_never_backfills(gateway, db, monkeypatch):
    """A dialog with nothing archived has no known point: reading it pulls its whole history.

    Found on a live stand: a freshly attached project would have re-read every
    personal dialog of every granted account. Backfill is `dialogs archive-history`.
    """
    await _expire_the_event_cursor(gateway)
    await _archive(db, 2, chat_id=5)
    reads = []

    async def history(raw_client, *, api_id, api_hash, peer, min_id, limit, offset_date=None):
        reads.append((peer, min_id))
        return []

    class Pool(_RecoveryPool):
        async def get_dialogs_for_phone(self, phone, *, include_dm, refresh):
            return [{"channel_type": "dm", "dialog_id": 5, "channel_id": 5},
                    {"channel_type": "bot", "dialog_id": 7, "channel_id": 7}]

    monkeypatch.setattr(event_consumer, "read_dialog_history_since", history)
    consumer = GatewayEventConsumer(Pool("relayed-client"), db, TelegramGatewayClient(await gateway.connect(TOKEN_A)))

    await consumer.consume()

    assert reads == [(5, 2)]
    assert await db.get_setting("gateway_event_cursor") == "1"
    assert consumer.status()["resync_required"] is False


async def test_dm_recovery_reads_conversations_started_while_the_project_was_behind(gateway, db, monkeypatch):
    """Such a conversation's events expired with the rest and nothing of it is archived,
    but its last message is newer than anything the project saw: it is read from that
    point. A never-archived dialog with nothing newer is still not read."""
    await _expire_the_event_cursor(gateway)
    seen = datetime.now(timezone.utc) - timedelta(days=9)
    await db.repos.dm_messages.record(DmMessage(phone=PHONE, chat_id=5, message_id=1, out=False, text="known",
                                                message_date=seen))
    started = SimpleNamespace(id=4, date=datetime.now(timezone.utc) - timedelta(days=3), text="hello", out=False)
    reads = []

    async def history(raw_client, *, api_id, api_hash, peer, min_id, limit, offset_date=None):
        reads.append((peer, min_id, offset_date))
        return [started] if (peer, min_id) == (8, 0) else []

    class Pool(_RecoveryPool):
        async def get_dialogs_for_phone(self, phone, *, include_dm, refresh):
            return [{"channel_type": "dm", "dialog_id": 5, "channel_id": 5, "last_message_date": seen},
                    {"channel_type": "dm", "dialog_id": 8, "channel_id": 8, "last_message_date": started.date},
                    {"channel_type": "dm", "dialog_id": 9, "channel_id": 9,
                     "last_message_date": seen - timedelta(days=30)}]

    monkeypatch.setattr(event_consumer, "read_dialog_history_since", history)
    consumer = GatewayEventConsumer(Pool("relayed-client"), db, TelegramGatewayClient(await gateway.connect(TOKEN_A)))

    await consumer.consume()

    assert reads == [(5, 1, None), (8, 0, seen), (8, 4, None)]
    assert await _rows(db, "SELECT chat_id,message_id,text FROM incoming_dms") == [(8, 4, "hello")]
    assert await db.get_setting("gateway_event_cursor") == "1"


async def test_dm_recovery_reads_history_without_project_credentials(gateway, db):
    """The real history reader, not a stand-in: a gateway project has no API credentials.

    Found on a live stand: the reader refused the empty credentials the consumer
    passes, so the recovery never finished.
    """
    await _expire_the_event_cursor(gateway)
    await _archive(db, 1)
    missed = SimpleNamespace(id=3, sender_id=5, out=False, date=datetime.now(timezone.utc) - timedelta(minutes=5),
                             text="missed", media=None, reply_to=None, forward=None, sender=None)
    pool = _RecoveryPool(_RelayedDmClient([missed]))
    consumer = GatewayEventConsumer(pool, db, TelegramGatewayClient(await gateway.connect(TOKEN_A)))

    await consumer.consume()

    assert await _rows(db, "SELECT message_id,text,processed FROM incoming_dms") == [(3, "missed", 1)]
    assert await db.get_setting("gateway_event_cursor") == "1"
    assert consumer.status()["resync_required"] is False


@pytest.mark.parametrize(("pause", "sweeps"), [(900.0, 1), (0.0, 2)], ids=["inside-the-pause", "after-the-pause"])
async def test_a_failed_dm_recovery_is_not_repeated_on_every_poll(gateway, db, monkeypatch, pause, sweeps):
    """Every recovery sweeps an account's whole dialog list; a failing one must not do it each poll."""
    await _expire_the_event_cursor(gateway)
    await _archive(db, 1)

    async def unavailable(*_args, **_kwargs):
        raise RuntimeError("history unavailable")

    monkeypatch.setattr(event_consumer, "read_dialog_history_since", unavailable)
    monkeypatch.setattr(event_consumer, "_RECOVERY_RETRY_SEC", pause, raising=False)
    pool = _RecoveryPool(raw_client="relayed-client")
    consumer = GatewayEventConsumer(pool, db, TelegramGatewayClient(await gateway.connect(TOKEN_A)))

    with pytest.raises(RuntimeError):
        await consumer.consume()
    try:
        await consumer.consume()  # the next poll
    except RuntimeError:
        pass

    assert pool.sweeps == sweeps
    assert consumer.status()["resync_required"] is True


async def test_the_consumer_catches_up_a_stored_backlog_page_after_page(gateway, db, monkeypatch):
    """#2072: a full page means the journal's tail is still waiting behind it and is
    read at once; only an exhausted tail waits for a push or the poll (a minute
    away here). The pages are local journal reads — no Telegram limit is touched."""
    monkeypatch.setattr(event_consumer, "_EVENT_POLL_SEC", 60.0)
    payload = {"kind": "dm", "dialog_id": 5, "text": "hi", "out": False, "date": None}
    async with gateway.store.transaction() as conn:
        await conn.executemany(
            "INSERT INTO events(account_id,created_at,payload) VALUES (?,?,?)",
            [(gateway.account, time.time(), json.dumps({**payload, "message_id": n, "identity": f"5:{n}:0"}))
             for n in range(1, 102)],
        )
    client = TelegramGatewayClient(await gateway.connect(TOKEN_A))
    pages = []
    events = client.events
    acked = asyncio.Event()
    acknowledge = client.acknowledge

    async def counted(after=0):
        page = await events(after)
        pages.append(len(page))
        return page

    async def acknowledged(event_id):
        await acknowledge(event_id)
        if event_id == 101:
            acked.set()

    client.events = counted
    client.acknowledge = acknowledged
    consumer = GatewayEventConsumer(None, db, client)
    await consumer.start()
    try:
        async with asyncio.timeout(10):
            await acked.wait()
        await asyncio.sleep(0.2)  # a consumer that went on reading would ask for a third page now
    finally:
        await consumer.stop()

    assert await _rows(db, "SELECT message_id FROM incoming_dms ORDER BY message_id") == [
        (n,) for n in range(1, 102)]
    assert pages == [100, 1]
    assert await _acknowledged(gateway.store, PROJECT_A) == 101


class _WaitingPool:
    """What a relayed pool answers while it cannot serve an account, and once it can.

    Without a client an account yields no lease and no dialogs — which a recovery
    used to take for "this account missed nothing".
    """

    def __init__(self, raw_clients, dialogs):
        self.raw_clients = raw_clients  # phone → what the account's history is read on
        self.dialogs = dialogs
        self.serving: set[str] = set()
        self.cut_short: set[str] = set()  # phones whose dialog sweep came back incomplete
        self.leases: list[str] = []
        self.sweeps: list[str] = []

    async def get_client_by_phone(self, phone):
        self.leases.append(phone)
        if phone not in self.serving:
            return None
        return SimpleNamespace(raw_client=self.raw_clients[phone]), phone

    async def get_dialogs_for_phone(self, phone, *, include_dm, refresh):
        self.sweeps.append(phone)
        if phone not in self.serving:
            return []
        dialogs = self.dialogs[phone]
        return DialogFetchResult(dialogs, partial=True) if phone in self.cut_short else dialogs

    async def release_client(self, phone):
        pass


def _dm(n, *, chat=5, date=None):
    return {"kind": "dm", "dialog_id": chat, "message_id": n, "text": f"m{n}", "out": False,
            "date": date.isoformat() if date else None}


def _history_message(n, date=None):
    return SimpleNamespace(id=n, sender_id=5, out=False, text=f"m{n}", media=None, reply_to=None,
                           forward=None, sender=None,
                           date=date or datetime.now(timezone.utc) - timedelta(minutes=5))


async def _reads_nothing(raw_client, *, api_id, api_hash, peer, min_id, limit, offset_date=None):
    return []


async def _fall_behind(gateway, consumer):
    """The project saved DM 1, then missed DMs 2–3 until their events left the journal;
    the event of the newer DM 4 is still held behind the expired ones."""
    await gateway.store.record_event(gateway.account, "5:1:0", _dm(1), now=time.time())
    await consumer.consume()
    for n in (2, 3):
        await gateway.store.record_event(gateway.account, f"5:{n}:0", _dm(n), now=time.time() - 8 * 86400)
    await gateway.store.record_event(gateway.account, "5:4:0", _dm(4), now=time.time())


def _waits_logged(caplog):
    return [record.getMessage() for record in caplog.records if "recovery waits for" in record.getMessage()]


@pytest.mark.parametrize("blocked", ["flood-wait", "no-client", "cut-short-sweep"])
async def test_dm_recovery_waits_for_an_account_it_cannot_read(gateway, db, caplog, blocked):
    """#2070: the journal boundary is confirmed once every granted account was read.
    An account on a flood wait is not asked before the wait ends; one the pool has
    no client for, or whose dialog sweep came back cut short, is read by a later
    poll. A missing dialog list is not "this account missed nothing"."""
    pool = _WaitingPool({PHONE: _RelayedDmClient([_history_message(2), _history_message(3)])},
                        {PHONE: [{"channel_type": "dm", "dialog_id": 5, "channel_id": 5}]})
    consumer = GatewayEventConsumer(pool, db, TelegramGatewayClient(await gateway.connect(TOKEN_A)))
    await _fall_behind(gateway, consumer)
    if blocked == "flood-wait":
        await gateway.store.flood(gateway.account, time.time() + 3)
    elif blocked == "cut-short-sweep":
        pool.serving.add(PHONE)
        pool.cut_short.add(PHONE)

    await consumer.consume()
    await consumer.consume()  # the next poll finds the account just as unreadable

    # Never passed as read; not even asked before its wait ends.
    assert consumer.status()["resync_required"] is True
    assert await db.get_setting("gateway_event_cursor") == "1"
    assert await _acknowledged(gateway.store, PROJECT_A) == 1
    assert pool.leases == ([] if blocked == "flood-wait" else [PHONE, PHONE])
    assert len(_waits_logged(caplog)) == 1

    await gateway.store.clear_account_flood(gateway.account)  # the wait is over
    pool.serving.add(PHONE)
    pool.cut_short.clear()
    await consumer.consume()
    await consumer.consume()  # the event the journal still held behind the boundary

    assert consumer.status()["resync_required"] is False
    assert await _rows(db, "SELECT message_id FROM dm_messages ORDER BY message_id") == [
        (1,), (2,), (3,), (4,)]
    assert await db.get_setting("gateway_event_cursor") == "4"
    assert await _acknowledged(gateway.store, PROJECT_A) == 4
    assert len(_waits_logged(caplog)) == 1


@pytest.mark.parametrize("restart", [False, True], ids=["same-worker", "after-restart"])
async def test_a_waiting_recovery_reads_what_is_still_waiting_from_its_first_boundary(
    gateway, tmp_path, monkeypatch, restart
):
    """A retry sweeps the accounts still waiting alone and keeps the "seen until"
    taken before the first pass. A recovery started over would take the newer
    messages the first pass archived for "seen" and skip a conversation the waiting
    account started in the gap (#2070). A worker restarted mid-recovery continues
    that same recovery: its inputs were taken before anything was read (#2193)."""
    db_path = str(tmp_path / "project.db")
    db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    await db.initialize()
    try:
        await gateway.store.grant(PROJECT_A, gateway.other)
        seen = datetime.now(timezone.utc) - timedelta(days=10)  # how far the project had seen
        newer = seen + timedelta(days=9)  # what the first pass archives
        started = seen + timedelta(days=5)  # the waiting account's conversation in the gap
        reads = []

        async def history(raw_client, *, api_id, api_hash, peer, min_id, limit, offset_date=None):
            reads.append((raw_client, peer, min_id, offset_date))
            return {(PHONE, 5, 1): [_history_message(2, date=newer)],
                    (OTHER, 8, 0): [_history_message(4, date=started)]}.get((raw_client, peer, min_id), [])

        monkeypatch.setattr(event_consumer, "read_dialog_history_since", history)
        pool = _WaitingPool(
            {PHONE: PHONE, OTHER: OTHER},
            {PHONE: [{"channel_type": "dm", "dialog_id": 5, "channel_id": 5}],
             OTHER: [{"channel_type": "dm", "dialog_id": 8, "channel_id": 8, "last_message_date": started}]},
        )
        pool.serving.add(PHONE)
        consumer = GatewayEventConsumer(pool, db, TelegramGatewayClient(await gateway.connect(TOKEN_A)))
        await gateway.store.record_event(gateway.account, "5:1:0", _dm(1, date=seen), now=time.time())
        await consumer.consume()
        await gateway.store.record_event(gateway.account, "5:2:0", _dm(2, date=newer), now=time.time() - 8 * 86400)
        await gateway.store.record_event(gateway.other, "8:4:0", _dm(4, chat=8, date=started),
                                         now=time.time() - 8 * 86400)

        await consumer.consume()  # the first pass: PHONE is read, OTHER has no client yet

        assert consumer.status()["resync_required"] is True
        assert pool.sweeps == [PHONE]
        assert await db.get_setting("gateway_event_cursor") == "1"
        assert await _acknowledged(gateway.store, PROJECT_A) == 1

        # One more event expires while the recovery waits: the journal floor moves to 4,
        # past the floor the recovery took — a restore that re-took event_floor() would
        # confirm 4 and jump over the boundary it started from.
        await gateway.store.record_event(gateway.account, "5:6:0", _dm(6), now=time.time() - 8 * 86400)

        if restart:
            # The worker dies mid-recovery; a fresh one opens the same SQLite database.
            await db.close()
            db = Database(db_path, session_encryption_secret="test-session-encryption-key")
            await db.initialize()
            pool = _WaitingPool(pool.raw_clients, pool.dialogs)
            pool.serving.update({PHONE, OTHER})
            consumer = GatewayEventConsumer(pool, db, TelegramGatewayClient(await gateway.connect(TOKEN_A)))
        else:
            pool.serving.add(OTHER)

        await consumer.consume()  # the retry sweeps the account that waited

        assert pool.sweeps == ([OTHER] if restart else [PHONE, OTHER])
        assert reads == [(PHONE, 5, 1, None), (PHONE, 5, 2, None), (OTHER, 8, 0, seen), (OTHER, 8, 4, None)]
        assert await _rows(
            db, "SELECT phone,chat_id,message_id FROM dm_messages ORDER BY phone,message_id"
        ) == [(PHONE, 5, 1), (PHONE, 5, 2), (OTHER, 8, 4)]
        assert consumer.status()["resync_required"] is False
        # The boundary is the one taken before the first pass, not the journal's newer floor.
        assert await db.get_setting("gateway_event_cursor") == "3"
        assert await _acknowledged(gateway.store, PROJECT_A) == 3

        await consumer.consume()  # the poll after: a fresh recovery from the moved floor

        assert await _rows(
            db, "SELECT phone,chat_id,message_id FROM dm_messages ORDER BY phone,message_id"
        ) == [(PHONE, 5, 1), (PHONE, 5, 2), (OTHER, 8, 4)]
        assert await db.get_setting("gateway_event_cursor") == "4"
        assert await _acknowledged(gateway.store, PROJECT_A) == 4
        # The recovery is over: no stored inputs survive it to resurrect a stale boundary.
        assert await db.get_setting("gateway_recovery") is None
    finally:
        await db.close()


@pytest.mark.parametrize("first_write_refused", [False, True], ids=["first-pass", "after-state-write-refusal"])
async def test_a_pass_killed_after_archiving_keeps_its_boundary_for_the_restart(
    gateway, tmp_path, monkeypatch, first_write_refused
):
    """A pass that archived a message and died before its sweep stored the inputs must
    not leave the restart to take newer ones: they were stored before anything was
    read, and the restarted worker continues from that boundary (#2193).

    The same holds when SQLite refused that first write (#2217): the same worker's
    retry archives nothing before its inputs are stored. A recovery object kept over
    the refused write let the retry archive with no stored boundary behind it, and
    the restart — taking what that pass archived for "seen" — passed by the second
    account's first missed dialog, older than the first account's archived message,
    then acknowledged the boundary."""
    db_path = str(tmp_path / "project.db")
    db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    await db.initialize()
    try:
        await gateway.store.grant(PROJECT_A, gateway.other)
        archive_date = datetime.now(timezone.utc) - timedelta(days=30)
        newer = datetime.now(timezone.utc) - timedelta(days=1)
        started = datetime.now(timezone.utc) - timedelta(days=5)
        reads = []
        dying = True

        async def history(raw_client, *, api_id, api_hash, peer, min_id, limit, offset_date=None):
            reads.append((raw_client, peer, min_id, offset_date))
            page = {(PHONE, 5, 1): [_history_message(2, date=newer)],
                    (OTHER, 8, 0): [_history_message(4, date=started)]}.get((raw_client, peer, min_id))
            if page is None and dying:
                raise RuntimeError("the worker dies mid-pass")
            return page or []

        monkeypatch.setattr(event_consumer, "read_dialog_history_since", history)
        await db.repos.dm_messages.record(DmMessage(phone=PHONE, chat_id=5, message_id=1, out=False,
                                                    text="known", message_date=archive_date))
        pool = _WaitingPool(
            {PHONE: PHONE, OTHER: OTHER},
            {PHONE: [{"channel_type": "dm", "dialog_id": 5, "channel_id": 5}],
             OTHER: [{"channel_type": "dm", "dialog_id": 8, "channel_id": 8, "last_message_date": started}]},
        )
        pool.serving.update({PHONE, OTHER})
        consumer = GatewayEventConsumer(pool, db, TelegramGatewayClient(await gateway.connect(TOKEN_A)))
        await _expire_the_event_cursor(gateway)

        if first_write_refused:
            await db.execute_write(
                "CREATE TRIGGER refuse_recovery_state BEFORE INSERT ON settings "
                "WHEN NEW.key = 'gateway_recovery' "
                "BEGIN SELECT RAISE(ABORT, 'recovery-state write refused'); END"
            )
            monkeypatch.setattr(event_consumer, "_RECOVERY_RETRY_SEC", 0.0)  # the retry's pause is over
            with pytest.raises(sqlite3.IntegrityError, match="recovery-state write refused"):
                await consumer.consume()
            assert reads == []  # nothing was read behind the refused write
            await db.execute_write("DROP TRIGGER refuse_recovery_state")

        with pytest.raises(RuntimeError):  # PHONE's message is archived, then the pass dies
            await consumer.consume()

        assert await _rows(db, "SELECT message_id FROM dm_messages ORDER BY message_id") == [(1,), (2,)]
        stored_before_the_restart = await db.get_setting("gateway_recovery")

        await db.close()
        db = Database(db_path, session_encryption_secret="test-session-encryption-key")
        await db.initialize()
        dying = False
        consumer = GatewayEventConsumer(pool, db, TelegramGatewayClient(await gateway.connect(TOKEN_A)))

        await consumer.consume()

        # Both accounts' missed messages, each once — the second account's first dialog too.
        assert await _rows(
            db, "SELECT phone,chat_id,message_id FROM dm_messages ORDER BY phone,message_id"
        ) == [(PHONE, 5, 1), (PHONE, 5, 2), (OTHER, 8, 4)]
        assert reads == [(PHONE, 5, 1, None), (PHONE, 5, 2, None), (PHONE, 5, 2, None),
                         (OTHER, 8, 0, archive_date), (OTHER, 8, 4, None)]
        assert stored_before_the_restart is not None  # the pass archived behind a stored boundary
        assert consumer.status()["resync_required"] is False
        assert await db.get_setting("gateway_event_cursor") == "1"
        assert await _acknowledged(gateway.store, PROJECT_A) == 1
        assert await db.get_setting("gateway_recovery") is None
    finally:
        await db.close()


@pytest.mark.parametrize("state", ["{not json", '{"floor": 1, "seen_until": [], "newest": null}'],
                         ids=["broken-json", "seen-until-not-an-object"])
async def test_an_unreadable_recovery_state_is_started_over(gateway, db, monkeypatch, state):
    """The stored inputs are written atomically and only ever by the consumer; a row
    that cannot be parsed — and one whose shape does not survive the restore — is no
    recovery to continue: fresh inputs are taken instead of failing every poll on it."""
    monkeypatch.setattr(event_consumer, "read_dialog_history_since", _reads_nothing)
    await _expire_the_event_cursor(gateway)
    await _archive(db, 1)
    await db.set_setting("gateway_recovery", state)
    consumer = GatewayEventConsumer(_RecoveryPool(raw_client="relayed-client"), db,
                                    TelegramGatewayClient(await gateway.connect(TOKEN_A)))

    await consumer.consume()

    assert consumer.status()["resync_required"] is False
    assert await db.get_setting("gateway_recovery") is None


async def test_a_waiting_recovery_confirms_the_boundary_it_started_from(gateway, db):
    """Events that leave the journal while a recovery waits are not jumped over: the
    boundary is the one taken before the first pass, so the poll after the recovery
    recovers what expired in between (#2070)."""
    pool = _WaitingPool({PHONE: _RelayedDmClient([_history_message(n) for n in (2, 3, 4)])},
                        {PHONE: [{"channel_type": "dm", "dialog_id": 5, "channel_id": 5}]})
    consumer = GatewayEventConsumer(pool, db, TelegramGatewayClient(await gateway.connect(TOKEN_A)))
    await _fall_behind(gateway, consumer)

    await consumer.consume()  # no client yet: the recovery waits

    assert await db.get_setting("gateway_event_cursor") == "1"
    async with gateway.store.transaction() as conn:  # DM 4's event outgrows the journal meanwhile
        await conn.execute("UPDATE events SET created_at=? WHERE id=4", (time.time() - 8 * 86400,))
    pool.serving.add(PHONE)
    await consumer.consume()

    assert await db.get_setting("gateway_event_cursor") == "3"
    assert await _acknowledged(gateway.store, PROJECT_A) == 3

    await consumer.consume()  # a fresh recovery from the new boundary

    assert await db.get_setting("gateway_event_cursor") == "4"
    assert await _acknowledged(gateway.store, PROJECT_A) == 4
    assert consumer.status()["resync_required"] is False


async def test_dm_recovery_keeps_each_accounts_own_boundary(gateway, db, monkeypatch):
    """#2102: "seen until" is each account's own. One date for the whole project — the
    newest archived message of any account — let PHONE's fresh archive stand in for
    OTHER's: a conversation OTHER missed ended before that date, and the recovery passed
    the dialog by as nothing new. A dialog older than OTHER's own boundary is still not
    read."""
    await gateway.store.grant(PROJECT_A, gateway.other)
    await _expire_the_event_cursor(gateway)
    own = datetime.now(timezone.utc) - timedelta(days=12)  # how far OTHER had seen
    await db.repos.dm_messages.record(DmMessage(phone=OTHER, chat_id=9, message_id=1, out=False, text="known",
                                                message_date=own))
    await db.repos.dm_messages.record(DmMessage(phone=PHONE, chat_id=5, message_id=1, out=False, text="fresh",
                                                message_date=datetime.now(timezone.utc) - timedelta(days=1)))
    missed_at = datetime.now(timezone.utc) - timedelta(days=9)
    reads = []

    async def history(raw_client, *, api_id, api_hash, peer, min_id, limit, offset_date=None):
        reads.append((raw_client, peer, min_id, offset_date))
        return [_history_message(4, date=missed_at)] if (raw_client, peer, min_id) == (OTHER, 8, 0) else []

    monkeypatch.setattr(event_consumer, "read_dialog_history_since", history)
    pool = _WaitingPool(
        {PHONE: PHONE, OTHER: OTHER},
        {PHONE: [{"channel_type": "dm", "dialog_id": 5, "channel_id": 5}],
         OTHER: [{"channel_type": "dm", "dialog_id": 8, "channel_id": 8, "last_message_date": missed_at},
                 {"channel_type": "dm", "dialog_id": 10, "channel_id": 10,
                  "last_message_date": own - timedelta(days=30)}]})
    pool.serving.update((PHONE, OTHER))
    consumer = GatewayEventConsumer(pool, db, TelegramGatewayClient(await gateway.connect(TOKEN_A)))

    await consumer.consume()

    assert reads == [(PHONE, 5, 1, None), (OTHER, 8, 0, own), (OTHER, 8, 4, None)]
    assert await _rows(
        db, "SELECT phone,chat_id,message_id FROM dm_messages ORDER BY phone,chat_id"
    ) == [(PHONE, 5, 1), (OTHER, 8, 4), (OTHER, 9, 1)]
    assert await db.get_setting("gateway_event_cursor") == "1"
    assert consumer.status()["resync_required"] is False


class _Login:
    """A Telegram login that hands out secrets the gateway must never relay."""

    def __init__(self, *args, **kwargs):
        pass

    async def send_code(self, phone):
        return {"phone_code_hash": "hash", "session_str": "pending-secret", "code_type": "Telegram"}

    async def verify_code(self, phone, code, code_hash, password):
        assert (code, code_hash, password) == ("12345", "hash", None)
        return "authorized-session-secret"

    async def cleanup(self):
        pass


async def test_logins_run_in_the_gateway_and_never_return_sessions(gateway, monkeypatch):
    gateway.access.auth = SimpleNamespace(api_id=1, api_hash="hash", proxy=None)
    monkeypatch.setattr("tg_agent.gateway.auth.TelegramAuth", _Login)
    project_a = TelegramGatewayClient(await gateway.connect(TOKEN_A))
    project_b = TelegramGatewayClient(await gateway.connect(TOKEN_B))

    sent = await project_a.auth("send_code", {"phone": "+200"})
    verified = await project_a.auth("verify_code", {"phone": "+200", "code": "12345", "phone_code_hash": "hash"})

    assert "secret" not in repr(sent) and "secret" not in repr(verified)
    assert "+200" in {row["phone"] for row in await project_a.accounts()}
    assert "+200" not in {row["phone"] for row in await project_b.accounts()}
    account = await gateway.store.account_for_phone("+200")
    assert await gateway.store.session(PROJECT_A, account) == "authorized-session-secret"


async def test_a_two_factor_challenge_reaches_the_project_and_secrets_are_cleared(gateway, monkeypatch):
    from tg_agent.services.telegram_command_dispatcher import TelegramCommandDispatcher
    from tg_shared.auth import TwoFactorRequiredError

    class TwoFactorLogin(_Login):
        async def verify_code(self, phone, code, code_hash, password):
            raise TwoFactorRequiredError()

    gateway.access.auth = SimpleNamespace(api_id=1, api_hash="hash", proxy=None)
    monkeypatch.setattr("tg_agent.gateway.auth.TelegramAuth", TwoFactorLogin)
    client = TelegramGatewayClient(await gateway.connect(TOKEN_A))
    with pytest.raises(TwoFactorRequiredError):
        await client.auth("verify_code", {"phone": "+200", "code": "12345", "phone_code_hash": "hash"})

    dispatcher = object.__new__(TelegramCommandDispatcher)
    dispatcher._gateway = client
    payload = {"phone": "+200", "code": "12345", "phone_code_hash": "hash", "password_2fa": "test-secret"}
    with pytest.raises(TwoFactorRequiredError):
        await dispatcher._dispatch("auth.verify_code", payload)
    assert payload["password_2fa"] == payload["code"] == ""


async def test_connecting_a_project_imports_older_bots_once(gateway, db, monkeypatch):
    from tg_agent.gateway import catalog
    from tg_agent.models import NotificationBot

    bots = [
        NotificationBot(tg_user_id=10, bot_username="legacy_bot", bot_token="123456789:moved-token"),
        NotificationBot(tg_user_id=20, bot_username="older_bot", bot_token="123456789:older-token"),
    ]
    async with gateway.store.transaction() as conn:
        await conn.executemany(
            "INSERT INTO gateway_project_bots VALUES (?,?,?)",
            [(PROJECT_A, bot.tg_user_id, gateway.store.cipher.encrypt(bot.model_dump_json())) for bot in bots],
        )
    await db.repos.notification_bots.save_bot(NotificationBot(tg_user_id=10, bot_username="legacy_bot",
                                                              bot_token=""))
    await db.repos.notification_bots.save_bot(
        NotificationBot(tg_user_id=20, bot_username="current_bot", bot_token="123456789:current-token"))

    async def from_config(cls, config):
        return TelegramGatewayClient(await gateway.connect(TOKEN_A))

    monkeypatch.setattr(TelegramGatewayClient, "from_config", classmethod(from_config))
    config = SimpleNamespace(gateway={"project_id": PROJECT_A})
    await asyncio.gather(catalog.connect_project(config, db), catalog.connect_project(config, db))

    assert (await db.repos.notification_bots.get_bot(10)).bot_token == "123456789:moved-token"
    assert (await db.repos.notification_bots.get_bot(20)).bot_token == "123456789:current-token"
    assert [row.phone for row in await db.get_account_summaries(active_only=False)] == [PHONE]
    await db.repos.notification_bots.delete_bot(10)
    client = await catalog.connect_project(config, db)

    assert await db.repos.notification_bots.get_bot(10) is None
    assert len(await client.export_bots()) == 2


async def test_failed_bot_import_rolls_back_and_retries(db):
    from tg_agent.gateway.catalog import restore_gateway_bots
    from tg_agent.models import NotificationBot

    bots = [
        NotificationBot(tg_user_id=user_id, bot_username="offline_bot", bot_token="123456789:offline-token")
        for user_id in (10, 20)
    ]
    async def export_bots():
        return [bot.model_dump(mode="json") for bot in bots]

    client = cast(TelegramGatewayClient, SimpleNamespace(export_bots=export_bots))
    await db.execute_write(
        "CREATE TRIGGER fail_second_bot BEFORE INSERT ON notification_bots WHEN NEW.tg_user_id=20 "
        "BEGIN SELECT RAISE(ABORT, 'offline test write failure'); END"
    )
    with pytest.raises(sqlite3.IntegrityError, match="offline test write failure"):
        await restore_gateway_bots(db, client, PROJECT_A)
    assert await db.repos.notification_bots.count() == 0
    await db.execute_write("DROP TRIGGER fail_second_bot")
    assert await restore_gateway_bots(db, client, PROJECT_A) == 2
    assert await db.repos.notification_bots.count() == 2


async def test_botfather_runs_on_the_gateway_connection_of_a_granted_account(gateway, monkeypatch):
    from tg_shared import botfather

    seen = []

    async def create_bot(client, name, username):
        seen.append(client)
        return "123456789:token"

    monkeypatch.setattr(botfather, "create_bot", create_bot)
    connection = await gateway.connect(TOKEN_A)

    assert await (await _telegram(connection, PHONE)).owner_create_bot("Name", "name_bot") == "123456789:token"
    assert seen == [gateway.access.clients[gateway.account]]
    with pytest.raises(RelayAccountUnavailableError):
        await (await _telegram(connection, OTHER)).owner_create_bot("Name", "name_bot")


async def test_the_gateway_reports_its_breaker_suspensions_to_the_granted_project(gateway):
    """#2003: the project's account pick must skip phones the gateway's breaker
    suspends; only accounts granted to the asking project are reported, and a
    gateway build whose access has no view answers {}."""
    from unittest.mock import AsyncMock

    view = AsyncMock(return_value={PHONE: 60.0, OTHER: 30.0})
    gateway.access._pool = SimpleNamespace(_breaker_suspended_phones=view)

    connection_a = await gateway.connect(TOKEN_A)  # granted PHONE only
    assert await connection_a.call("breaker.suspended") == {PHONE: 60.0}
    connection_b = await gateway.connect(TOKEN_B)  # granted OTHER only
    assert await connection_b.call("breaker.suspended") == {OTHER: 30.0}

    del gateway.access._pool  # an access without a pool (or an older build)
    assert await connection_a.call("breaker.suspended") == {}
