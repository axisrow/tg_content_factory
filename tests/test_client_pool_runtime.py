from __future__ import annotations

from unittest.mock import AsyncMock, MagicMock

import pytest
from telethon.errors import FloodWaitError
from telethon_cli.errors import CLIError
from telethon_floodgate import HandledFloodWaitError

from tests.helpers import FakeCliTelethonClient
from tg_agent.services.notification_target_service import NotificationTargetService
from tg_agent.telegram.backends import TelegramTransportSession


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


@pytest.mark.anyio
@pytest.mark.native_backend_allowed
async def test_native_client_by_phone_returns_flood_aware_session(
    real_pool_harness_factory,
):
    err = FloodWaitError(request=None, capture=0)
    err.seconds = 11
    harness = real_pool_harness_factory()
    harness.queue_cli_client(phone="+70000000001", client=FakeCliTelethonClient())
    harness.queue_native_client(
        session_string="session-native",
        client=FakeCliTelethonClient(entity_resolver=lambda _arg: err),
    )
    await harness.add_account(
        "+70000000001",
        session_string="session-native",
        is_primary=True,
    )
    await harness.initialize_connected_accounts()

    result = await harness.pool.get_native_client_by_phone("+70000000001")
    assert result is not None
    session, phone = result

    assert phone == "+70000000001"
    assert isinstance(session, TelegramTransportSession)
    with pytest.raises(HandledFloodWaitError):
        await session.get_entity("@flooded")

    # #1832: a resolve flood scopes to the family, the account stays writable.
    accounts = await harness.db.get_accounts()
    assert accounts[0].flood_wait_until is None
    floods = await harness.db.repos.accounts.list_active_family_floods(
        phone="+70000000001"
    )
    assert "+70000000001" in floods and "resolve" in floods["+70000000001"]


@pytest.mark.anyio
@pytest.mark.native_backend_allowed
async def test_release_client_with_session_releases_exact_native_lease(
    real_pool_harness_factory,
):
    harness = real_pool_harness_factory()
    phone = "+70000000001"
    harness.queue_cli_client(phone=phone, client=FakeCliTelethonClient())
    first_raw = harness.queue_native_client(client=FakeCliTelethonClient())
    second_raw = harness.queue_native_client(client=FakeCliTelethonClient())
    await harness.add_account(phone, session_string="session-exact-release", is_primary=True)
    await harness.initialize_connected_accounts()

    first = await harness.pool.get_native_client_by_phone(phone)
    second = await harness.pool.get_native_client_by_phone(phone)
    assert first is not None and second is not None

    await harness.pool.release_client(phone, session=first[0])

    assert first_raw.disconnect.await_count == 1
    assert second_raw.disconnect.await_count == 0
    assert [lease.session.raw_client for lease in harness.pool._active_leases[phone]] == [second[0].raw_client]

    await harness.pool.release_client(phone, session=second[0])


@pytest.mark.anyio
@pytest.mark.native_backend_allowed
async def test_auto_mode_falls_back_to_native_when_cli_acquire_fails(
    real_pool_harness_factory,
):
    harness = real_pool_harness_factory()

    def _raise_cli(_namespace):
        raise CLIError("telethon-cli unavailable")

    harness.telethon_cli_spy.factory = _raise_cli
    native_client = harness.queue_native_client(
        session_string="session-auto",
        client=FakeCliTelethonClient(),
    )

    await harness.add_account(
        "+70000000001",
        session_string="session-auto",
        is_primary=True,
    )
    await harness.initialize_connected_accounts()

    assert "+70000000001" in harness.pool.clients
    assert harness.native_auth_spy.created == [("session-auto", native_client)]


@pytest.mark.anyio
@pytest.mark.native_backend_allowed
async def test_auto_mode_falls_back_to_native_for_subprocess_transport(
    real_pool_harness_factory,
):
    harness = real_pool_harness_factory(cli_transport="subprocess")
    native_client = harness.queue_native_client(
        session_string="session-subprocess",
        client=FakeCliTelethonClient(),
    )

    await harness.add_account(
        "+70000000001",
        session_string="session-subprocess",
        is_primary=True,
    )
    await harness.initialize_connected_accounts()

    assert "+70000000001" in harness.pool.clients
    assert harness.native_auth_spy.created == [("session-subprocess", native_client)]


@pytest.mark.anyio
@pytest.mark.native_backend_allowed
async def test_get_native_client_by_phone_uses_native_backend_and_disconnects(
    real_pool_harness_factory,
):
    harness = real_pool_harness_factory()
    harness.queue_cli_client(phone="+70000000001", client=FakeCliTelethonClient())
    native_client = harness.queue_native_client(
        session_string="session-native",
        client=FakeCliTelethonClient(),
    )

    await harness.add_account(
        "+70000000001",
        session_string="session-native",
        is_primary=True,
    )
    await harness.initialize_connected_accounts()

    acquired = await harness.pool.get_native_client_by_phone("+70000000001")

    assert acquired is not None
    session, phone = acquired
    assert isinstance(session, TelegramTransportSession)
    assert session.raw_client is native_client
    assert phone == "+70000000001"

    await harness.pool.release_client("+70000000001")
    native_client.disconnect.assert_awaited_once()


@pytest.mark.anyio
@pytest.mark.native_backend_allowed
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
    """When auto-reconnect fails, pool falls back to backend router for a fresh client."""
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

    # Queue a fresh client for the backend fallback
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
