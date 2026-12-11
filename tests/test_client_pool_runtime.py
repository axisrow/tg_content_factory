from __future__ import annotations

from unittest.mock import AsyncMock, MagicMock

import pytest
from telethon.errors import FloodWaitError
from telethon_cli.errors import CLIError
from telethon_floodgate import HandledFloodWaitError

from tests.helpers import FakeCliTelethonClient
from tg_agent.services.notification_target_service import NotificationTargetService
from tg_agent.telegram.backends import TelegramTransportSession, TelethonCliRequiredError


@pytest.mark.anyio
async def test_initialize_uses_runtime_backend_without_persistent_clients(
    real_pool_harness_factory,
):
    harness = real_pool_harness_factory()
    cli_client = harness.queue_cli_client(
        phone="+70000000001",
        client=FakeCliTelethonClient(
            me=MagicMock(premium=True),
        ),
    )

    await harness.add_account(
        phone="+70000000001",
        session_string="session-1",
        is_primary=True,
    )
    await harness.initialize_connected_accounts()

    assert "+70000000001" in harness.pool.clients
    # After initialize(), the session is kept alive in the pool (persistent connection)
    assert harness.pool._direct_session("+70000000001") is not None
    accounts = await harness.db.get_accounts()
    assert accounts[0].is_premium is True
    cli_client.disconnect.assert_not_awaited()  # persistent; no disconnect during initialize
    assert len(harness.telethon_cli_spy.created) == 1


@pytest.mark.anyio
async def test_add_client_supports_session_override_before_db_write(
    real_pool_harness_factory,
):
    harness = real_pool_harness_factory()
    cli_client = harness.queue_cli_client(
        client=FakeCliTelethonClient(),
    )

    await harness.auth_connect_account("+79990000001", session_string="session-override")
    acquired = await harness.pool.get_client_by_phone("+79990000001")

    assert acquired is not None
    session, phone = acquired
    assert phone == "+79990000001"
    # add_client keeps the connection alive; get_client_by_phone reuses the same session
    assert session.raw_client is cli_client
    assert "+79990000001" in harness.pool.clients
    cli_client.disconnect.assert_not_awaited()  # persistent session; no disconnect on add

    await harness.pool.release_client("+79990000001")
    cli_client.disconnect.assert_not_awaited()  # release doesn't disconnect persistent sessions
    assert len(harness.telethon_cli_spy.created) == 1


@pytest.mark.anyio
async def test_shared_lease_keeps_phone_busy_until_last_release(
    real_pool_harness_factory,
):
    harness = real_pool_harness_factory()
    harness.queue_cli_client(phone="+70000000001", client=FakeCliTelethonClient())
    harness.queue_cli_client(phone="+70000000002", client=FakeCliTelethonClient())

    await harness.add_account("+70000000001", session_string="session-a", is_primary=True)
    await harness.add_account("+70000000002", session_string="session-b")
    await harness.initialize_connected_accounts()

    first = await harness.pool.get_client_by_phone("+70000000001")
    second = await harness.pool.get_client_by_phone("+70000000001")

    assert first is not None
    assert second is not None
    assert first[1] == "+70000000001"
    assert second[1] == "+70000000001"

    await harness.pool.release_client("+70000000001")
    third = await harness.pool.get_available_client()

    assert third is not None
    assert third[1] == "+70000000002"


@pytest.mark.anyio
async def test_premium_client_does_not_disable_generic_flood_reporting_on_persistent_session(
    real_pool_harness_factory,
):
    harness = real_pool_harness_factory()
    cli_client = harness.queue_cli_client(
        phone="+70000000001",
        client=FakeCliTelethonClient(me=MagicMock(premium=True)),
    )
    await harness.add_account(
        "+70000000001",
        session_string="session-a",
        is_primary=True,
        is_premium=True,
    )
    await harness.initialize_connected_accounts()
    persistent_session = harness.pool.clients["+70000000001"]

    acquired = await harness.pool.get_premium_client()

    assert acquired is not None
    premium_session, phone = acquired
    assert phone == "+70000000001"
    assert premium_session is not persistent_session
    assert premium_session.raw_client is cli_client
    assert premium_session._report_flood_wait is False
    assert persistent_session._report_flood_wait is True

    await harness.pool.release_client("+70000000001")


# --- every client through telethon-cli (#2285), an ephemeral one included -------------
#
# ``get_native_client_by_phone`` / ``force_native`` keep the names they had; the client
# they lease is the second one telethon-cli built for the account, never a native one.
# The suite's native client factory is a named failure (tests/conftest.py), so a test
# that silently reached another backend would fail here by name.

EPHEMERAL_PHONE = "+70000000001"


@pytest.mark.anyio
async def test_ephemeral_client_by_phone_returns_flood_aware_session(real_pool_harness_factory):
    err = FloodWaitError(request=None, capture=0)
    err.seconds = 11
    harness = real_pool_harness_factory()
    harness.queue_cli_client(phone=EPHEMERAL_PHONE, client=FakeCliTelethonClient())
    await harness.add_account(EPHEMERAL_PHONE, session_string="session-ephemeral", is_primary=True)
    await harness.initialize_connected_accounts()
    ephemeral = harness.queue_cli_client(
        client=FakeCliTelethonClient(entity_resolver=lambda _arg: err)
    )

    result = await harness.pool.get_native_client_by_phone(EPHEMERAL_PHONE)
    assert result is not None
    session, phone = result

    assert phone == EPHEMERAL_PHONE
    assert isinstance(session, TelegramTransportSession)
    assert session.raw_client is ephemeral
    with pytest.raises(HandledFloodWaitError):
        await session.get_entity("@flooded")

    # #1832: a resolve flood scopes to the family, the account stays writable.
    accounts = await harness.db.get_accounts()
    assert accounts[0].flood_wait_until is None
    floods = await harness.db.repos.accounts.list_active_family_floods(
        phone=EPHEMERAL_PHONE
    )
    assert EPHEMERAL_PHONE in floods and "resolve" in floods[EPHEMERAL_PHONE]


@pytest.mark.anyio
async def test_release_client_with_session_releases_exact_ephemeral_lease(
    real_pool_harness_factory,
):
    harness = real_pool_harness_factory()
    harness.queue_cli_client(phone=EPHEMERAL_PHONE, client=FakeCliTelethonClient())
    await harness.add_account(EPHEMERAL_PHONE, session_string="session-exact-release", is_primary=True)
    await harness.initialize_connected_accounts()
    first_raw = harness.queue_cli_client(client=FakeCliTelethonClient())
    second_raw = harness.queue_cli_client(client=FakeCliTelethonClient())

    first = await harness.pool.get_native_client_by_phone(EPHEMERAL_PHONE)
    second = await harness.pool.get_native_client_by_phone(EPHEMERAL_PHONE)
    assert first is not None and second is not None

    await harness.pool.release_client(EPHEMERAL_PHONE, session=first[0])

    assert first_raw.disconnect.await_count == 1
    assert second_raw.disconnect.await_count == 0
    assert [lease.session.raw_client for lease in harness.pool._active_leases[EPHEMERAL_PHONE]] == [
        second[0].raw_client
    ]

    await harness.pool.release_client(EPHEMERAL_PHONE, session=second[0])


@pytest.mark.anyio
async def test_a_failed_cli_acquire_connects_nothing_in_its_place(real_pool_harness_factory):
    """#2285: the CLI's failure is the account's failure — no other backend is tried.
    The reason stays on record for the CLI, which raises it instead of "no accounts"."""

    def _raise_cli(_namespace):
        raise CLIError("telethon-cli unavailable")

    harness = real_pool_harness_factory()
    harness.telethon_cli_spy.factory = _raise_cli
    await harness.add_account(EPHEMERAL_PHONE, session_string="session-cli", is_primary=True)
    await harness.initialize_connected_accounts()

    assert harness.pool.clients == {}
    refusal = harness.pool._connect_deferrals[EPHEMERAL_PHONE]
    assert isinstance(refusal, TelethonCliRequiredError)
    assert "telethon-cli unavailable" in str(refusal)
    assert "Nothing was sent to Telegram" in str(refusal)


@pytest.mark.anyio
async def test_subprocess_transport_connects_nothing(real_pool_harness_factory):
    """The CLI cannot carry a live client over its subprocess transport: refused with the
    way out, before a session is materialized or a client asked for."""
    harness = real_pool_harness_factory(cli_transport="subprocess")
    harness.queue_cli_client(phone=EPHEMERAL_PHONE, client=FakeCliTelethonClient())
    await harness.add_account(EPHEMERAL_PHONE, session_string="session-subprocess", is_primary=True)
    await harness.initialize_connected_accounts()

    assert harness.pool.clients == {}
    assert harness.telethon_cli_spy.created == []
    assert "TG_CLI_TRANSPORT" in str(harness.pool._connect_deferrals[EPHEMERAL_PHONE])


@pytest.mark.anyio
async def test_ephemeral_client_by_phone_is_built_by_the_cli_and_disconnects(
    real_pool_harness_factory,
):
    harness = real_pool_harness_factory()
    pooled = harness.queue_cli_client(phone=EPHEMERAL_PHONE, client=FakeCliTelethonClient())
    await harness.add_account(EPHEMERAL_PHONE, session_string="session-ephemeral", is_primary=True)
    await harness.initialize_connected_accounts()
    ephemeral = harness.queue_cli_client(client=FakeCliTelethonClient())

    acquired = await harness.pool.get_native_client_by_phone(EPHEMERAL_PHONE)

    assert acquired is not None
    session, phone = acquired
    assert isinstance(session, TelegramTransportSession)
    assert session.raw_client is ephemeral
    assert phone == EPHEMERAL_PHONE

    await harness.pool.release_client(EPHEMERAL_PHONE)
    ephemeral.disconnect.assert_awaited_once()
    # The pooled client stays: an ephemeral lease never replaces it.
    assert harness.pool._direct_session(EPHEMERAL_PHONE).raw_client is pooled
    pooled.disconnect.assert_not_awaited()


@pytest.mark.anyio
async def test_notification_target_uses_real_pool_client_getter(
    real_pool_harness_factory,
):
    """use_client() routes through get_client_by_phone, reusing the
    persistent pool session instead of creating a new TCP connection."""
    harness = real_pool_harness_factory()
    pool_client = harness.queue_cli_client(phone="+70000000001", client=FakeCliTelethonClient())

    await harness.add_account(
        phone="+70000000001",
        session_string="session-1",
        is_primary=True,
    )
    await harness.initialize_connected_accounts()

    service = NotificationTargetService(harness.db, harness.pool)

    async with service.use_client() as (acquired_client, phone):
        assert isinstance(acquired_client, TelegramTransportSession)
        # get_client_by_phone reuses the persistent pool session
        assert acquired_client.raw_client is pool_client
        assert phone == "+70000000001"


@pytest.mark.anyio
async def test_acquire_reconnects_disconnected_client(
    real_pool_harness_factory,
):
    """When cached client is disconnected, _acquire_from_lease auto-reconnects it."""
    harness = real_pool_harness_factory()
    cli_client = harness.queue_cli_client(
        phone="+70000000001",
        client=FakeCliTelethonClient(),
    )
    await harness.add_account("+70000000001", session_string="s1", is_primary=True)
    await harness.initialize_connected_accounts()

    # Simulate connection drop: is_connected() is called once in _acquire_from_lease
    cli_client.is_connected = MagicMock(return_value=False)

    acquired = await harness.pool.get_client_by_phone("+70000000001")

    assert acquired is not None
    _, phone = acquired
    assert phone == "+70000000001"
    cli_client.connect.assert_awaited()


@pytest.mark.anyio
async def test_acquire_falls_back_to_backend_when_reconnect_fails(
    real_pool_harness_factory,
):
    """When auto-reconnect fails, the pool takes a fresh client from telethon-cli."""
    harness = real_pool_harness_factory()
    cli_client = harness.queue_cli_client(
        phone="+70000000001",
        client=FakeCliTelethonClient(),
    )
    await harness.add_account("+70000000001", session_string="s1", is_primary=True)
    await harness.initialize_connected_accounts()

    # Simulate: disconnected + reconnect raises
    cli_client.is_connected = MagicMock(return_value=False)
    cli_client.connect = AsyncMock(side_effect=ConnectionError("reconnect failed"))

    # Queue a fresh client for the retry
    fresh_client = harness.queue_cli_client(
        phone="+70000000001",
        client=FakeCliTelethonClient(),
    )

    acquired = await harness.pool.get_client_by_phone("+70000000001")

    assert acquired is not None
    _, phone = acquired
    assert phone == "+70000000001"
    # The dead client was evicted from self.clients
    assert harness.pool.clients["+70000000001"].raw_client is fresh_client


@pytest.mark.anyio
async def test_a_retry_the_cli_refuses_builds_nothing_in_its_place(real_pool_harness_factory):
    """The retry path (#2285): a pooled client that cannot be reconnected is replaced by
    a fresh one from telethon-cli. When the CLI refuses that one, nothing stands in for
    it — the pooled client stays the only one the CLI was ever asked for."""
    harness = real_pool_harness_factory()
    cli_client = harness.queue_cli_client(phone="+70000000001", client=FakeCliTelethonClient())
    await harness.add_account("+70000000001", session_string="s1", is_primary=True)
    await harness.initialize_connected_accounts()
    cli_client.is_connected = MagicMock(return_value=False)
    cli_client.connect = AsyncMock(side_effect=ConnectionError("reconnect failed"))

    def _refuse(_namespace):
        raise CLIError("telethon-cli unavailable")

    # The spy keys a bound client by the bare phone.
    harness.telethon_cli_spy.by_phone.pop("70000000001")
    harness.telethon_cli_spy.factory = _refuse

    acquired = await harness.pool.get_client_by_phone("+70000000001")

    assert acquired is None
    assert "+70000000001" not in harness.pool.clients
    assert [client for _namespace, client in harness.telethon_cli_spy.created] == [cli_client]


@pytest.mark.anyio
async def test_fetch_peer_by_id_returns_channel_for_member_account():
    """#1772: one bounded getChannels fetch by bare id returns the entity."""
    from telethon.tl.functions.channels import GetChannelsRequest
    from telethon.tl.types import Channel, PeerChannel
    from telethon.tl.types import messages as tl_messages

    seen = []

    async def invoke(request):
        seen.append(request)
        return tl_messages.Chats(
            chats=[Channel(id=999, title="joined", access_hash=5, photo=None, date=None)]
        )

    session = TelegramTransportSession(invoke, phone="+7001")
    entity = await session.fetch_peer_by_id(PeerChannel(999))

    assert entity is not None
    assert entity.id == 999
    assert isinstance(seen[0], GetChannelsRequest)
    assert seen[0].id[0].channel_id == 999
    assert seen[0].id[0].access_hash == 0


@pytest.mark.anyio
async def test_fetch_peer_by_id_dispatches_chat_and_user_peers():
    from telethon.tl.functions.messages import GetChatsRequest
    from telethon.tl.functions.users import GetUsersRequest
    from telethon.tl.types import Chat, PeerChat, PeerUser, User
    from telethon.tl.types import messages as tl_messages
    from telethon.tl.types import users as tl_users

    seen = []

    async def invoke(request):
        seen.append(request)
        if isinstance(request, GetChatsRequest):
            return tl_messages.Chats(
                chats=[Chat(id=77, title="g", photo=None, date=None,
                            participants_count=2, version=1)]
            )
        return tl_users.Users(users=[User(id=42, first_name="a", access_hash=1)])

    session = TelegramTransportSession(invoke, phone="+7001")

    chat = await session.fetch_peer_by_id(PeerChat(77))
    user = await session.fetch_peer_by_id(PeerUser(42))

    assert chat is not None and chat.id == 77
    assert isinstance(seen[0], GetChatsRequest)
    assert user is not None and user.id == 42
    assert isinstance(seen[1], GetUsersRequest)


@pytest.mark.anyio
async def test_fetch_peer_by_id_verified_miss_on_rpc_error():
    """CHANNEL_PRIVATE from the server is a verified miss, not an error."""
    from telethon.errors.rpcerrorlist import ChannelPrivateError
    from telethon.tl.types import PeerChannel

    async def invoke(_request):
        raise ChannelPrivateError(request=None)

    session = TelegramTransportSession(invoke, phone="+7001")

    assert await session.fetch_peer_by_id(PeerChannel(999)) is None


@pytest.mark.anyio
async def test_an_ordinary_error_keeps_its_own_cause():
    """The adapter used to `raise exc from exc`, replacing an error's cause with itself.

    Telethon's "nobody owns this name" ValueError carries the RPC error as its
    cause, and the resolve chain reads that cause to skip the dialog sweep.
    """
    from telethon.errors import UsernameNotOccupiedError

    async def invoke(_request):
        try:
            raise UsernameNotOccupiedError(request=None)
        except UsernameNotOccupiedError as rpc:
            raise ValueError('No user has "gone" as username') from rpc

    session = TelegramTransportSession(invoke, phone="+7001")

    with pytest.raises(ValueError) as caught:
        await session._run("telegram_resolve_entity", invoke(None))

    assert isinstance(caught.value.__cause__, UsernameNotOccupiedError)


@pytest.mark.anyio
async def test_a_stream_error_keeps_its_own_cause():
    """The stream path had the same self-cause clobber as _run (same choke point).

    Same chain as the _run test: the stream readers of a cause (diagnostic
    fields, wait_rpc_report) must see the RPC error, not the ValueError.
    """
    from telethon.errors import UsernameNotOccupiedError

    async def invoke(_request):
        try:
            raise UsernameNotOccupiedError(request=None)
        except UsernameNotOccupiedError as rpc:
            raise ValueError('No user has "gone" as username') from rpc

    async def iterator():
        await invoke(None)
        yield object()  # pragma: no cover - the raise happens on the first anext

    session = TelegramTransportSession(invoke, phone="+7001")

    with pytest.raises(ValueError) as caught:
        async for _item in session._stream("telegram_stream_messages", iterator()):
            pass

    assert isinstance(caught.value.__cause__, UsernameNotOccupiedError)


@pytest.mark.anyio
async def test_fetch_peer_by_id_keeps_a_server_error_an_error():
    """A failing request (-500) says nothing about the peer.

    Only the server's "this account cannot see it" answers (400) are a verified
    miss; a terminal verdict may rest on a miss, never on Telegram's bad hour.
    """
    from telethon.errors import RPCError
    from telethon.errors.rpcerrorlist import RpcCallFailError
    from telethon.tl.types import PeerChannel

    async def invoke(_request):
        raise RpcCallFailError(request=None)

    session = TelegramTransportSession(invoke, phone="+7001")

    with pytest.raises(RPCError):
        await session.fetch_peer_by_id(PeerChannel(999))


@pytest.mark.anyio
async def test_fetch_peer_by_id_skips_non_numeric_and_mute_clients():
    from telethon.tl.types import PeerChannel

    seen = []

    async def invoke(request):
        seen.append(request)
        return None

    session = TelegramTransportSession(invoke, phone="+7001")

    # Username peers never resolve through this path: no RPC at all.
    assert await session.fetch_peer_by_id("@name") is None
    # A numeric peer whose response carries no match (None payload, e.g. only
    # ChannelForbidden entries) is a verified miss — and DID reach the server.
    assert await session.fetch_peer_by_id(PeerChannel(999)) is None
    # A client that cannot serve raw requests keeps the miss, no RPC.
    assert await TelegramTransportSession(object(), phone="+7001").fetch_peer_by_id(
        PeerChannel(999)
    ) is None
    assert len(seen) == 1
