"""telethon-cli is the one way to Telegram (#2285): routing end to end, offline.

Every client this project owns is built through ``telethon_cli.runtime.create_client``:
a CLI command in the foreground, the worker's collection queue and command queue in
the background, the ephemeral lease of a stateful flow, the account a flood rotation
moves to. There is no other backend. Without a usable CLI the operation stops with an
actionable error before any request — asserted here against a transport-level
tripwire: no real ``TelegramClient`` may so much as connect.
"""

from __future__ import annotations

import asyncio
from types import SimpleNamespace
from unittest.mock import patch

import pytest
from telethon import TelegramClient
from telethon.errors import FloodWaitError
from telethon.network.mtprotosender import MTProtoSender
from telethon.tl.types import InputPeerChannel
from telethon_floodgate import HandledFloodWaitError

from tests.helpers import AsyncIterMessages, FakeCliTelethonClient, make_mock_message
from tg_agent.cli.commands.messages import messages_read_impl
from tg_agent.cli.main import main
from tg_agent.cli.runtime import init_pool
from tg_agent.collection_queue import CollectionQueue
from tg_agent.config import AppConfig, SchedulerConfig, TelegramRuntimeConfig
from tg_agent.gateway.owned_pool import GatewayClientPool
from tg_agent.models import Account, Channel, CollectionTaskStatus
from tg_agent.services.telegram_command_dispatcher import TelegramCommandDispatcher
from tg_agent.services.telegram_command_service import TelegramCommandService
from tg_agent.telegram import backends as backends_module
from tg_agent.telegram.backends import TelethonCliRequiredError
from tg_agent.telegram.client_pool import ClientPool
from tg_agent.telegram.collector import Collector
from tg_shared.auth import TelegramAuth

PHONE = "+79000000001"
OTHER_PHONE = "+79000000002"
STORED_ID = 1900000107
PEER = InputPeerChannel(channel_id=STORED_ID, access_hash=1)
USERNAME = "routed"
_TERMINAL = {
    CollectionTaskStatus.COMPLETED,
    CollectionTaskStatus.FAILED,
    CollectionTaskStatus.CANCELLED,
}


def _without_telethon_cli(monkeypatch) -> None:
    """The process telethon-cli could not be imported into: what the module keeps of it."""
    monkeypatch.setattr(backends_module, "telethon_cli_runtime", None)
    monkeypatch.setattr(backends_module, "_TELETHON_CLI_IMPORT_ERROR", "No module named 'telethon_cli'")


@pytest.fixture
def no_network(monkeypatch) -> None:
    """No real Telegram client may reach the transport — the one way a request leaves."""

    def _refuse(self, *args, **kwargs):
        raise AssertionError("a real Telegram client tried to connect to Telegram")

    monkeypatch.setattr(MTProtoSender, "connect", _refuse)
    monkeypatch.setattr(TelegramClient, "connect", _refuse)


def _run_main(argv: list[str]) -> int:
    """``main()`` with *argv* as the process argv: the exit code (0 for a clean return)."""
    with patch("sys.argv", ["tg-agent", *argv]):
        try:
            main()
        except SystemExit as exc:
            return exc.code if isinstance(exc.code, int) else 1
    return 0


def _read_client() -> FakeCliTelethonClient:
    """The account's client as telethon-cli builds it: one stored post above the cursor."""
    return FakeCliTelethonClient(
        entity_resolver=lambda _peer: PEER,
        iter_messages_factory=lambda *_args, **_kwargs: AsyncIterMessages(
            [make_mock_message(7, text="routed post")]
        ),
    )


def _built(spy) -> list:
    """Every client the pool asked telethon-cli for, in order."""
    return [client for _namespace, client in spy.created]


async def _settled_task(db, task_id: int):
    deadline = asyncio.get_running_loop().time() + 10
    while True:
        task = await db.get_collection_task(task_id)
        assert task is not None
        if task.status in _TERMINAL:
            return task
        assert asyncio.get_running_loop().time() < deadline, f"task #{task_id} never left {task.status}"
        await asyncio.sleep(0.01)


# --- foreground: a CLI command on the real ``init_pool`` ---------------------------------


def test_a_foreground_read_leaves_through_the_client_telethon_cli_built(
    cli_env, telethon_cli_spy, capsys, no_network
):
    asyncio.run(cli_env.add_account(Account(phone=PHONE, session_string="session-a", is_primary=True)))
    cli_client = telethon_cli_spy.bind(PHONE, _read_client())

    asyncio.run(
        messages_read_impl("config.yaml", identifier=f"@{USERNAME}", limit=10, live=True, phone=PHONE)
    )

    out = capsys.readouterr()
    assert "routed post" in out.out
    # The pooled connection and the read's ephemeral lease are both the client
    # telethon-cli built; nothing else was asked for.
    assert _built(telethon_cli_spy) == [cli_client, cli_client]
    cli_client.iter_messages.assert_called_once()


def test_a_foreground_command_stops_before_any_request_without_the_cli(
    cli_env, telethon_cli_spy, capsys, monkeypatch, no_network
):
    """The missing-CLI case: the command exits 1 with the reason and the way out on
    stderr, nothing on stdout — and no client is asked for, connected or read through."""
    asyncio.run(cli_env.add_account(Account(phone=PHONE, session_string="session-a", is_primary=True)))
    cli_client = telethon_cli_spy.bind(PHONE, _read_client())
    _without_telethon_cli(monkeypatch)

    code = _run_main(["messages", "read", f"@{USERNAME}", "--live", "--phone", PHONE])

    out = capsys.readouterr()
    assert code == 1
    assert out.out == ""
    assert "Error: telethon-cli is required for every Telegram operation" in out.err
    assert "No module named 'telethon_cli'" in out.err
    assert "pip install telethon-cli" in out.err
    assert "Traceback" not in out.err
    assert telethon_cli_spy.created == []
    cli_client.connect.assert_not_awaited()
    cli_client.iter_messages.assert_not_called()


# --- background: the worker's queues on a real ``ClientPool`` ----------------------------


@pytest.mark.anyio
async def test_the_workers_collection_reads_through_the_client_telethon_cli_built(
    db, real_pool_harness_factory, telethon_cli_spy, no_network
):
    await db.add_channel(Channel(channel_id=STORED_ID, title="Routed", username=USERNAME))
    stored = await db.get_channel_by_channel_id(STORED_ID)
    assert stored is not None
    harness = real_pool_harness_factory()
    cli_client = harness.queue_cli_client(phone=PHONE, client=_read_client())
    await harness.add_account(PHONE, session_string="session-a", is_primary=True)
    await harness.initialize_connected_accounts()
    queue = CollectionQueue(Collector(harness.pool, db, SchedulerConfig()), db)
    try:
        task_id = await queue.enqueue(stored, force=True)
        assert task_id is not None
        task = await _settled_task(db, task_id)
    finally:
        await queue.shutdown()

    assert task.status == CollectionTaskStatus.COMPLETED, task.error
    assert task.messages_collected == 1
    assert _built(telethon_cli_spy) == [cli_client]
    cli_client.iter_messages.assert_called_once()


@pytest.mark.anyio
async def test_the_workers_command_queue_writes_through_the_client_telethon_cli_built(
    db, real_pool_harness_factory, telethon_cli_spy, no_network
):
    harness = real_pool_harness_factory()
    cli_client = harness.queue_cli_client(
        phone=PHONE,
        client=FakeCliTelethonClient(
            entity_resolver=lambda _peer: PEER,
            send_message_side_effect=lambda *_args, **_kwargs: SimpleNamespace(id=77),
        ),
    )
    await harness.add_account(PHONE, session_string="session-a", is_primary=True)
    await harness.initialize_connected_accounts()
    dispatcher = TelegramCommandDispatcher(db, harness.pool)
    command_id = await TelegramCommandService(db).enqueue(
        "dialogs.send",
        payload={"phone": PHONE, "recipient": f"@{USERNAME}", "text": "queued hello"},
        requested_by="test",
    )

    await dispatcher._run_iteration()

    command = await db.repos.telegram_commands.get_command(command_id)
    assert command is not None and command.status == "succeeded", command
    assert command.result_payload == {"phone": PHONE, "message_id": 77}
    cli_client.send_message.assert_awaited_once()
    assert cli_client.send_message.await_args.args[1] == "queued hello"
    # The pooled connection, then the ephemeral lease the queued send takes.
    assert _built(telethon_cli_spy) == [cli_client, cli_client]


# --- retry: the account a flood rotation moves to -----------------------------------------


@pytest.mark.anyio
async def test_a_flood_rotation_leases_another_client_telethon_cli_built(
    db, real_pool_harness_factory, telethon_cli_spy, no_network
):
    flood = FloodWaitError(request=None, capture=0)
    flood.seconds = 90
    harness = real_pool_harness_factory()
    first = harness.queue_cli_client(
        phone=PHONE, client=FakeCliTelethonClient(entity_resolver=lambda _peer: flood)
    )
    second = harness.queue_cli_client(
        phone=OTHER_PHONE, client=FakeCliTelethonClient(entity_resolver=lambda _peer: PEER)
    )
    await harness.add_account(PHONE, session_string="session-a", is_primary=True)
    await harness.add_account(OTHER_PHONE, session_string="session-b")
    await harness.initialize_connected_accounts()

    session, phone = await harness.pool.get_available_client()
    assert phone == PHONE
    with pytest.raises(HandledFloodWaitError):
        await session.get_entity(f"@{USERNAME}")
    await harness.pool.release_client(PHONE)

    session, phone = await harness.pool.get_available_client(exclude_phones={PHONE})

    assert phone == OTHER_PHONE
    assert session.raw_client is second
    assert _built(telethon_cli_spy) == [first, second]
    await harness.pool.release_client(OTHER_PHONE)


# --- the missing-CLI case for every pool this project builds ------------------------------


@pytest.mark.anyio
async def test_without_the_cli_no_pool_is_built_and_nothing_reaches_telegram(
    db, monkeypatch, telethon_cli_spy, no_network
):
    """The worker's runtime, every CLI command and the gateway's own connections all
    build a ``ClientPool``; without a usable telethon-cli each stops at that
    construction — before an account is loaded, a session materialized or a client asked
    for."""
    cli_client = telethon_cli_spy.bind(PHONE, FakeCliTelethonClient())
    await db.add_account(Account(phone=PHONE, session_string="session-a", is_primary=True))
    _without_telethon_cli(monkeypatch)
    config = AppConfig()

    with pytest.raises(TelethonCliRequiredError, match="pip install telethon-cli"):
        await init_pool(config, db)  # what every Telegram CLI command runs
    with pytest.raises(TelethonCliRequiredError):
        ClientPool(TelegramAuth(1, "hash"), db, runtime_config=config.telegram_runtime)  # the worker
    with pytest.raises(TelethonCliRequiredError):
        GatewayClientPool(TelegramAuth(1, "hash"), db, runtime_config=TelegramRuntimeConfig())  # the gateway

    assert telethon_cli_spy.created == []
    cli_client.connect.assert_not_awaited()
