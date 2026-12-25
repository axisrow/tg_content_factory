from __future__ import annotations

import asyncio
import json
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from telethon.errors import (
    ChannelInvalidError,
    ChannelPrivateError,
    ChatAdminRequiredError,
    UserNotParticipantError,
)
from telethon.tl.types import InputPeerChannel
from telethon_floodgate import TelegramRateLimitedError, TelegramRpcDeferredError

from tests.helpers import _dialog_stream
from tg_agent.services.channel_service import ChannelService
from tg_agent.telegram.dialog_removal import OWN_CHANNEL_REASON, DialogRemoval
from tg_agent.utils.errors import error_text

_FAKE_DIALOGS = [
    {
        "channel_id": -100111,
        "title": "My Channel",
        "username": "mychan",
        "channel_type": "channel",
        "deactivate": False,
        "is_own": False,
    },
    {
        "channel_id": -100222,
        "title": "My Group",
        "username": None,
        "channel_type": "supergroup",
        "deactivate": False,
        "is_own": False,
    },
    {
        "channel_id": 999,
        "title": "Some User",
        "username": "someuser",
        "channel_type": "dm",
        "deactivate": False,
        "is_own": False,
    },
    {
        "channel_id": 888,
        "title": "My Bot",
        "username": "mybot",
        "channel_type": "bot",
        "deactivate": False,
        "is_own": False,
    },
]


def _bind_dialog_cache_methods(pool):
    from tg_agent.telegram.client_pool import ClientPool

    pool._dialogs_cache = {}
    pool._dialogs_cache_ttl_sec = 60.0
    pool._dialogs_db_cache_ttl_sec = 3600.0
    pool.invalidate_dialogs_cache = ClientPool.invalidate_dialogs_cache.__get__(pool, ClientPool)
    pool._get_cached_dialogs = ClientPool._get_cached_dialogs.__get__(pool, ClientPool)
    pool._get_db_cached_dialogs = ClientPool._get_db_cached_dialogs.__get__(pool, ClientPool)
    pool._store_cached_dialogs = ClientPool._store_cached_dialogs.__get__(pool, ClientPool)
    # The #1046 decomposition rewrote get_dialogs_for_phone's internal dispatch
    # from the class-qualified ``ClientPool._fetch_dialogs_for_phone(self, …)`` to
    # ``self._fetch_dialogs_for_phone(…)`` (equivalent on a real instance). On a
    # MagicMock(spec=ClientPool) the latter resolves to a mock, so bind the real
    # collaborators these tests rely on (same pattern as the cache helpers above).
    pool._fetch_dialogs_for_phone = ClientPool._fetch_dialogs_for_phone.__get__(pool, ClientPool)
    pool._sweep_dialogs_for_phone = ClientPool._sweep_dialogs_for_phone.__get__(pool, ClientPool)
    pool._mark_degraded_cached_dialogs = ClientPool._mark_degraded_cached_dialogs.__get__(
        pool, ClientPool
    )
    # #1359 added the resumable-sweep collaborators; bind them for the same
    # reason as above, or the sweep silently runs against mocks.
    pool._flush_dialog_chunk = ClientPool._flush_dialog_chunk.__get__(pool, ClientPool)
    # #2272: the cross-process resume boundary rides the same bind-or-mock trap.
    pool._load_sweep_resume = ClientPool._load_sweep_resume.__get__(pool, ClientPool)
    pool._store_sweep_boundary = ClientPool._store_sweep_boundary.__get__(pool, ClientPool)
    pool._dialog_refresh_tasks = {}


def _make_channel_dialog(
    channel_id: int,
    title: str = "Cached Channel",
    username: str = "cachedchan",
    *,
    message_id: int | None = None,
    message_date: datetime | None = None,
    with_message: bool = True,
):
    channel_entity = MagicMock()
    channel_entity.id = channel_id
    channel_entity.username = username
    channel_entity.creator = False

    dialog = MagicMock()
    dialog.entity = channel_entity
    dialog.title = title
    dialog.is_channel = True
    dialog.is_group = False
    # Real values (not MagicMock) so the resume cursor can actually anchor on
    # this dialog -- _advance_cursor deliberately ignores non-int/non-datetime
    # attributes, so a bare MagicMock would silently disable resume in tests.
    if with_message:
        dialog.message = SimpleNamespace(
            id=message_id if message_id is not None else abs(channel_id) % 100000,
            date=message_date or datetime(2026, 1, 1, tzinfo=timezone.utc),
        )
        dialog.input_entity = InputPeerChannel(channel_id=abs(channel_id), access_hash=0)
    else:
        dialog.message = None
        dialog.input_entity = InputPeerChannel(channel_id=abs(channel_id), access_hash=0)
    return dialog


def _strip_extra_dialog_fields(dialogs: list[dict]) -> list[dict]:
    return [
        {
            key: value
            for key, value in dialog.items()
            if key != "already_added" and not str(key).startswith("_")
        }
        for dialog in dialogs
    ]


@pytest.mark.anyio
async def test_leave_channels_success():
    """All dialogs → True; resolve_entity_with_warm called with the right peer types."""
    from telethon.tl.types import PeerChannel, PeerUser

    from tg_agent.telegram.client_pool import ClientPool

    pool = MagicMock(spec=ClientPool)
    mock_client = MagicMock()
    mock_client.delete_dialog = AsyncMock()
    received_peers = []
    full_entity_flags = []

    async def _resolve(session, phone, peer, *, operation, use_input_entity):
        received_peers.append(peer)
        full_entity_flags.append(not use_input_entity)
        # A plain member: the leave guard reads ``creator`` off the resolved entity (#2341).
        return SimpleNamespace(creator=False)

    pool.resolve_entity_with_warm = _resolve
    pool.get_client_by_phone = AsyncMock(return_value=(mock_client, "+1234567890"))
    pool.release_client = AsyncMock()
    pool._db = MagicMock()
    pool._db.repos.dialog_cache.clear_dialogs = AsyncMock()
    pool.invalidate_dialogs_cache = MagicMock()

    dialogs = [(-100111, "channel"), (999, "dm")]
    with patch("tg_agent.telegram.pool_dialogs.asyncio.sleep", AsyncMock()):
        result = await ClientPool.leave_channels(pool, "+1234567890", dialogs)

    assert result == {-100111: True, 999: True}
    assert mock_client.delete_dialog.await_count == 2
    assert isinstance(received_peers[0], PeerChannel)
    assert received_peers[0].channel_id == 100111
    assert isinstance(received_peers[1], PeerUser)
    assert received_peers[1].user_id == 999
    # #2341: the channel peer is resolved to its FULL entity (``creator`` is read
    # off it); a dm keeps the cached InputPeer, which costs no request.
    assert full_entity_flags == [True, False]
    pool.invalidate_dialogs_cache.assert_called_once_with("+1234567890")
    pool._db.repos.dialog_cache.clear_dialogs.assert_awaited_once_with("+1234567890")


@pytest.mark.anyio
async def test_leave_channels_partial_failure():
    """One remove_dialog raises RuntimeError → that id is False, others True."""
    from tg_agent.telegram.client_pool import ClientPool

    pool = MagicMock(spec=ClientPool)
    mock_client = MagicMock()

    call_count = 0

    async def _delete_dialog(entity):
        nonlocal call_count
        call_count += 1
        if call_count == 1:
            raise RuntimeError("some error")

    mock_client.delete_dialog = _delete_dialog

    pool.resolve_entity_with_warm = AsyncMock(return_value=SimpleNamespace(creator=False))
    pool.get_client_by_phone = AsyncMock(return_value=(mock_client, "+1234567890"))
    pool.release_client = AsyncMock()
    pool._db = MagicMock()
    pool._db.repos.dialog_cache.clear_dialogs = AsyncMock()
    pool.invalidate_dialogs_cache = MagicMock()

    dialogs = [(-100111, "channel"), (-100222, "supergroup")]
    with patch("tg_agent.telegram.pool_dialogs.asyncio.sleep", AsyncMock()):
        result = await ClientPool.leave_channels(pool, "+1234567890", dialogs)

    assert result[-100111] is False
    assert result[-100222] is True
    pool._db.repos.dialog_cache.clear_dialogs.assert_awaited_once_with("+1234567890")


@pytest.mark.anyio
async def test_leave_channels_transient_flood_retries():
    """Transient FloodWait(5s) → run_with_flood_wait_retry waits and retries; the
    element succeeds on the 2nd attempt and the remaining dialogs are still
    processed (no break). #1176."""
    from telethon.errors import FloodWaitError

    from tg_agent.telegram.client_pool import ClientPool

    pool = MagicMock(spec=ClientPool)
    mock_client = MagicMock()
    mock_client.delete_dialog = AsyncMock()

    attempts = {"n": 0}

    async def _resolve(session, phone, peer, *, operation, use_input_entity):
        attempts["n"] += 1
        # First attempt of the FIRST dialog floods (transient 5s); retries succeed.
        if attempts["n"] == 1:
            err = FloodWaitError(request=None)
            err.seconds = 5
            raise err
        return SimpleNamespace(creator=False)

    pool.resolve_entity_with_warm = _resolve
    pool.get_client_by_phone = AsyncMock(return_value=(mock_client, "+1234567890"))
    pool.release_client = AsyncMock()
    pool.report_flood = AsyncMock()
    pool._db = MagicMock()
    pool._db.repos.dialog_cache.clear_dialogs = AsyncMock()
    pool.invalidate_dialogs_cache = MagicMock()

    dialogs = [(-100111, "channel"), (-100222, "supergroup")]
    with (
        patch("telethon_floodgate.flood_wait.asyncio.sleep", AsyncMock()),
        patch("tg_agent.telegram.pool_dialogs.asyncio.sleep", AsyncMock()),
    ):
        result = await ClientPool.leave_channels(pool, "+1234567890", dialogs)

    # The flooded dialog was retried and succeeded; the 2nd dialog also processed.
    assert result == {-100111: True, -100222: True}
    assert attempts["n"] >= 2  # retry happened
    assert mock_client.delete_dialog.await_count == 2  # both dialogs removed
    pool.report_flood.assert_awaited_once_with("+1234567890", 5)


@pytest.mark.anyio
async def test_leave_channels_cold_resolve_warms_then_succeeds():
    """Cold resolve (ValueError on the 1st ``get_entity``) → warm_dialog_cache
    invoked → resolve passes on the 2nd attempt → element True. #1176.

    Exercises the REAL resolve_entity_with_warm (wired onto the pool) so the
    warm-then-retry path is integration-tested, not just the delegation.
    """
    from tg_agent.telegram.client_pool import ClientPool
    from tg_agent.telegram.pool_dialogs import DialogsMixin

    pool = MagicMock(spec=ClientPool)
    # Wire the real warm-then-retry resolver; its only `self` deps are mocked below.
    pool.resolve_entity_with_warm = DialogsMixin.resolve_entity_with_warm.__get__(pool, ClientPool)
    pool._is_live_username_peer = lambda peer: False
    # Cold: no sweep ran inside the warm TTL, so a miss reads the list (#2000).
    pool.is_dialogs_fetched = lambda phone: False
    pool.mark_dialogs_fetched = MagicMock()
    pool.report_flood = AsyncMock()

    mock_client = MagicMock()
    resolve_calls = {"n": 0}

    async def _get_entity(peer):
        resolve_calls["n"] += 1
        if resolve_calls["n"] == 1:
            raise ValueError("cold entity cache miss")
        # The full entity a channel leave reads ``creator`` off (#2341).
        return SimpleNamespace(id=100111, creator=False)

    mock_client.get_entity = _get_entity
    mock_client.get_dialogs = AsyncMock(return_value=[])  # warm_dialog_cache
    mock_client.delete_dialog = AsyncMock()

    pool.get_client_by_phone = AsyncMock(return_value=(mock_client, "+1234567890"))
    pool.release_client = AsyncMock()
    pool._db = MagicMock()
    pool._db.repos.dialog_cache.clear_dialogs = AsyncMock()
    pool.invalidate_dialogs_cache = MagicMock()

    dialogs = [(-100111, "channel")]
    with patch("tg_agent.telegram.pool_dialogs.asyncio.sleep", AsyncMock()):
        result = await ClientPool.leave_channels(pool, "+1234567890", dialogs)

    assert result == {-100111: True}
    # resolve_input_entity called twice: 1st (cold ValueError) → warm → 2nd (ok).
    assert resolve_calls["n"] == 2
    mock_client.get_dialogs.assert_awaited_once()  # warm happened
    mock_client.delete_dialog.assert_awaited_once()  # remove_dialog after warm


@pytest.mark.anyio
async def test_leave_channels_blocking_flood_defers_and_continues():
    """Blocking FloodWait (>60s) → this dialog is deferred (False), but the loop
    does NOT break: remaining dialogs are still processed. #1176 (no-break)."""
    from telethon.errors import FloodWaitError

    from tg_agent.telegram.client_pool import ClientPool

    pool = MagicMock(spec=ClientPool)
    mock_client = MagicMock()
    mock_client.delete_dialog = AsyncMock()

    async def _resolve(session, phone, peer, *, operation, use_input_entity):
        if operation.endswith(":-100111"):
            err = FloodWaitError(request=None)
            err.seconds = 3600  # blocking (>60s)
            raise err
        return SimpleNamespace(creator=False)  # 2nd dialog resolves fine

    pool.resolve_entity_with_warm = _resolve
    pool.get_client_by_phone = AsyncMock(return_value=(mock_client, "+1234567890"))
    pool.release_client = AsyncMock()
    pool.report_flood = AsyncMock()
    pool._db = MagicMock()
    pool._db.repos.dialog_cache.clear_dialogs = AsyncMock()
    pool.invalidate_dialogs_cache = MagicMock()

    dialogs = [(-100111, "channel"), (-100222, "supergroup")]
    with patch("tg_agent.telegram.pool_dialogs.asyncio.sleep", AsyncMock()):
        result = await ClientPool.leave_channels(pool, "+1234567890", dialogs)

    assert result == {-100111: False, -100222: True}
    pool.report_flood.assert_awaited_once_with("+1234567890", 3600)
    # 2nd dialog's removal happened despite the 1st's blocking flood (no break).
    assert mock_client.delete_dialog.await_count == 1


# Synthetic ids of the #2341 guard tests (rule #1453): the dialog cache keeps a
# channel's bare id, which is what `dialogs leave` hands the pool.
_OWN_BARE = 1900000107
_MEMBER_BARE = 1900000108
_GUARD_PHONE = "+79000000001"


def _channel_entity(bare_id: int, *, title: str, creator: bool, megagroup: bool = False):
    """A full ``Channel`` the way ``channels.getChannels`` answers it — the entity a
    channel leave resolves, and the only dialog entity that carries ``creator``."""
    from telethon.tl.types import Channel, ChatPhotoEmpty

    return Channel(
        id=bare_id,
        title=title,
        photo=ChatPhotoEmpty(),
        date=datetime(2026, 1, 1, tzinfo=timezone.utc),
        access_hash=7,
        broadcast=not megagroup,
        megagroup=megagroup,
        creator=creator,
    )


def _creator_guard_pool(entities: dict[int, object]):
    """A ``leave_channels`` pool double: the resolve answers ``entities`` by bare id
    and records ``(peer, use_input_entity)`` of every resolve."""
    from tg_agent.telegram.client_pool import ClientPool

    pool = MagicMock(spec=ClientPool)
    mock_client = MagicMock()
    mock_client.delete_dialog = AsyncMock()
    resolved: list[tuple[object, bool]] = []

    async def _resolve(session, phone, peer, *, operation, use_input_entity):
        resolved.append((peer, use_input_entity))
        return entities[peer.channel_id]

    pool.resolve_entity_with_warm = _resolve
    pool.get_client_by_phone = AsyncMock(return_value=(mock_client, _GUARD_PHONE))
    pool.release_client = AsyncMock()
    pool._db = MagicMock()
    pool._db.repos.dialog_cache.clear_dialogs = AsyncMock()
    pool.invalidate_dialogs_cache = MagicMock()
    return pool, mock_client, resolved


@pytest.mark.anyio
@pytest.mark.parametrize(("ctype", "megagroup"), [("channel", False), ("supergroup", True)])
async def test_leave_channels_creator_is_not_left(ctype, megagroup, caplog):
    """#2341: a channel/supergroup this account created is not left.

    The peer is resolved to its FULL entity and ``creator`` is read off it before
    ``remove_dialog``: no leave request is sent for it, the outcome is ``False`` and
    one warning names the reason — and the loop goes on, so a supergroup where the
    account is only a member is left like any other.
    """
    from telethon.tl.types import PeerChannel

    from tg_agent.telegram.client_pool import ClientPool

    own = _channel_entity(_OWN_BARE, title="Own channel", creator=True, megagroup=megagroup)
    member = _channel_entity(_MEMBER_BARE, title="Member supergroup", creator=False, megagroup=True)
    pool, mock_client, resolved = _creator_guard_pool({_OWN_BARE: own, _MEMBER_BARE: member})

    with (
        patch("tg_agent.telegram.pool_dialogs.asyncio.sleep", AsyncMock()),
        caplog.at_level("WARNING", logger="tg_agent.telegram.pool_dialogs"),
    ):
        result = await ClientPool.leave_channels(
            pool, _GUARD_PHONE, [(_OWN_BARE, ctype), (_MEMBER_BARE, "supergroup")]
        )

    assert result == {_OWN_BARE: False, _MEMBER_BARE: True}
    # One leave request, for the member supergroup alone: the own channel sent none.
    mock_client.delete_dialog.assert_awaited_once_with(member)
    # Both channel peers were resolved to a full entity — that is where ``creator`` is.
    assert [isinstance(peer, PeerChannel) for peer, _ in resolved] == [True, True]
    assert [use_input_entity for _, use_input_entity in resolved] == [False, False]
    assert [record.getMessage() for record in caplog.records if "this account created" in record.getMessage()] == [
        f"leave_channels: {_OWN_BARE} is a channel this account created — not left; "
        "transfer ownership or delete it"
    ]
    # The refusal is its own outcome, not the generic failure that logs a traceback.
    assert not [record.getMessage() for record in caplog.records if "failed for" in record.getMessage()]
    pool.release_client.assert_awaited_once_with(_GUARD_PHONE)


@pytest.mark.anyio
async def test_leave_channels_marked_channel_id_resolves_bare_peer(caplog):
    """#2336: a Telegram-marked ``-100<bare>`` channel/supergroup id builds
    ``PeerChannel(bare)``, not ``PeerChannel(100<bare>)`` — including a bare id
    that starts with ``100`` — leaves with one remove_dialog, and keeps outcomes
    keyed by the id as passed."""
    from telethon.tl.types import PeerChannel

    from tg_agent.telegram.client_pool import ClientPool

    bare_a, marked_a = 1900182000, -1001900182000
    bare_b, marked_b = 1001900182, -1001001900182
    ch_a = _channel_entity(bare_a, title="Public Channel", creator=False, megagroup=False)
    ch_b = _channel_entity(bare_b, title="Public Supergroup", creator=False, megagroup=True)
    pool, mock_client, resolved = _creator_guard_pool({bare_a: ch_a, bare_b: ch_b})

    with (
        patch("tg_agent.telegram.pool_dialogs.asyncio.sleep", AsyncMock()),
        caplog.at_level("WARNING", logger="tg_agent.telegram.pool_dialogs"),
    ):
        result = await ClientPool.leave_channels(
            pool, _GUARD_PHONE, [(marked_a, "channel"), (marked_b, "supergroup")]
        )

    assert result == {marked_a: True, marked_b: True}
    assert resolved == [(PeerChannel(bare_a), False), (PeerChannel(bare_b), False)]
    assert mock_client.delete_dialog.await_args_list == [((ch_a,), {}), ((ch_b,), {})]
    assert not caplog.records


@pytest.mark.anyio
async def test_leave_channels_marked_own_channel_still_refused_by_creator_guard(caplog):
    """#2336 + #2341: normalising a marked ``-100<bare>`` id keeps the creator guard
    working — an own channel given in marked form resolves its bare PeerChannel,
    reads ``creator=True`` and is not left, while a joined supergroup is left."""
    from telethon.tl.types import PeerChannel

    from tg_agent.telegram.client_pool import ClientPool

    own_marked = -(1_000_000_000_000 + _OWN_BARE)
    member_marked = -(1_000_000_000_000 + _MEMBER_BARE)
    own = _channel_entity(_OWN_BARE, title="Own Channel", creator=True, megagroup=False)
    member = _channel_entity(_MEMBER_BARE, title="Member Supergroup", creator=False, megagroup=True)
    pool, mock_client, resolved = _creator_guard_pool({_OWN_BARE: own, _MEMBER_BARE: member})

    with (
        patch("tg_agent.telegram.pool_dialogs.asyncio.sleep", AsyncMock()),
        caplog.at_level("WARNING", logger="tg_agent.telegram.pool_dialogs"),
    ):
        result = await ClientPool.leave_channels(
            pool, _GUARD_PHONE, [(own_marked, "channel"), (member_marked, "supergroup")]
        )

    assert result == {own_marked: False, member_marked: True}
    assert resolved == [(PeerChannel(_OWN_BARE), False), (PeerChannel(_MEMBER_BARE), False)]
    mock_client.delete_dialog.assert_awaited_once_with(member)
    assert [record.getMessage() for record in caplog.records if "this account created" in record.getMessage()] == [
        f"leave_channels: {own_marked} is a channel this account created — not left; "
        "transfer ownership or delete it"
    ]
    assert not [record.getMessage() for record in caplog.records if "failed for" in record.getMessage()]


@pytest.mark.anyio
async def test_leave_channels_marked_id_takes_the_channel_route_whatever_type_came(caplog):
    """#2382 review: a marked ``-100<bare>`` id is a channel whatever type came
    with it. Only a queued payload pairs one with a stale type — and
    ``PeerChat(bare)`` is a real basic group, which that payload used to leave."""
    from telethon.tl.types import PeerChannel

    from tg_agent.telegram.client_pool import ClientPool

    bare_a, marked_a = 1900182000, -1001900182000
    bare_b, marked_b = 1001900182, -1001001900182
    ch_a = _channel_entity(bare_a, title="Public Channel", creator=False)
    ch_b = _channel_entity(bare_b, title="Public Supergroup", creator=False, megagroup=True)
    pool, mock_client, resolved = _creator_guard_pool({bare_a: ch_a, bare_b: ch_b})

    with (
        patch("tg_agent.telegram.pool_dialogs.asyncio.sleep", AsyncMock()),
        caplog.at_level("WARNING", logger="tg_agent.telegram.pool_dialogs"),
    ):
        result = await ClientPool.leave_channels(
            pool, _GUARD_PHONE, [(marked_a, "group"), (marked_b, "dm")]
        )

    assert result == {marked_a: True, marked_b: True}
    assert resolved == [(PeerChannel(bare_a), False), (PeerChannel(bare_b), False)]
    assert mock_client.delete_dialog.await_args_list == [((ch_a,), {}), ((ch_b,), {})]
    assert not caplog.records


# ------------------------------------------------------------------
# dialogs leave / delete: an outcome that is not the word "failed" (#2337)
# ------------------------------------------------------------------

# Synthetic ids per rule #1453: a channel by its bare id, a person by a user id.
_DEFERRED_CHANNEL = 1900000109
_AFTER_CHANNEL = 1900000110
_DEFERRED_DM = 900000001
_AFTER_DM = 900000002


def _removal_pool(answer):
    """A ``leave_channels`` / ``delete_dialogs`` pool double for the two dialogs of
    the outcome tests: the account is a plain member, and ``answer`` — an async
    ``(target) -> None`` — stands in for every request a removal sends (the
    ``remove_dialog`` of a dm, a channel's ``DeleteChannelRequest``)."""
    from tg_agent.telegram.client_pool import ClientPool

    pool = MagicMock(spec=ClientPool)
    mock_client = MagicMock(side_effect=answer)

    async def _delete_dialog(entity):
        await answer(entity)

    mock_client.delete_dialog = _delete_dialog
    pool.resolve_entity_with_warm = AsyncMock(return_value=SimpleNamespace(creator=False))
    pool.get_client_by_phone = AsyncMock(return_value=(mock_client, _GUARD_PHONE))
    pool.release_client = AsyncMock()
    pool._db = MagicMock()
    pool._db.repos.dialog_cache.clear_dialogs = AsyncMock()
    pool.invalidate_dialogs_cache = MagicMock()
    return pool, mock_client


# The live refusal of the issue: the RPC gate held ``LeaveChannelRequest`` back
# at the dispatch boundary, 90.7 s before its window opened.
_GATE_DEFERRAL = TelegramRpcDeferredError(
    _GUARD_PHONE,
    "rpc_channel_lifecycle",
    90.7,
    "LeaveChannelRequest",
    category="channel_lifecycle",
    budget="gate",
)

_OUTCOME_METHODS = ["leave_channels", "delete_dialogs"]

# What Telegram says of an admin right the account lacks — the reason ``refused``
# carries, exactly as ``error_text`` renders it.
ADMIN_REQUIRED_TEXT = error_text(ChatAdminRequiredError(request=None))


_POOL_LOGGER = "tg_agent.telegram.pool_dialogs"


def _pool_log(caplog):
    """The lines the pool's dialog module logged, and the ones among them that
    carry an exception (a traceback). Other loggers of the path — the transport
    names the flood wait it translated — are not the pool's lines."""
    records = [record for record in caplog.records if record.name == _POOL_LOGGER]
    return [record.getMessage() for record in records], [
        record.getMessage() for record in records if record.exc_info is not None
    ]


def _answering(raises, *, first_only):
    """An ``answer`` for ``_removal_pool``: the first request raises ``raises``,
    or every request does (``first_only=False``); what it sent is in ``sent``."""
    sent: list[object] = []
    calls = {"n": 0}

    async def answer(target):
        calls["n"] += 1
        if calls["n"] == 1 or not first_only:
            raise raises
        sent.append(target)

    return answer, sent


@pytest.mark.anyio
@pytest.mark.parametrize("method", _OUTCOME_METHODS)
@pytest.mark.parametrize(
    ("deferred", "after", "ctype"), [(_DEFERRED_CHANNEL, _AFTER_CHANNEL, "channel"), (_DEFERRED_DM, _AFTER_DM, "dm")]
)
async def test_removal_deferred_by_the_local_gate_is_not_a_failure(method, deferred, after, ctype, caplog):
    """#2337: a removal the local gate refused before anything left is a
    deferral with its deadline — its own status, one warning line, no traceback
    — and the loop goes on with the remaining dialogs."""
    from tg_agent.telegram.client_pool import ClientPool

    answer, sent = _answering(_GATE_DEFERRAL, first_only=True)
    pool, mock_client = _removal_pool(answer)
    dialogs = [(deferred, ctype), (after, ctype)]
    with (
        patch("tg_agent.telegram.pool_dialogs.asyncio.sleep", AsyncMock()),
        caplog.at_level("WARNING", logger="tg_agent.telegram.pool_dialogs"),
    ):
        result = await getattr(ClientPool, method)(pool, _GUARD_PHONE, dialogs)

    removal = result.outcomes[deferred]
    assert (removal.ok, removal.status) == (False, "deferred_by_gate")
    assert removal.reason == "deferred by gate: channel_lifecycle, retry in 91 s"
    assert result.outcomes[after].status == "done"
    # The booleans stay what every caller that only counts reads.
    assert dict(result) == {deferred: False, after: True}
    lines, tracebacks = _pool_log(caplog)
    assert lines == [f"{method}: {deferred} deferred by gate: channel_lifecycle, retry in 91 s"]
    assert tracebacks == []
    # The refused request was not retried; the next dialog's went out alone.
    assert len(sent) == 1
    pool.release_client.assert_awaited_once_with(_GUARD_PHONE)


@pytest.mark.anyio
@pytest.mark.parametrize("method", _OUTCOME_METHODS)
@pytest.mark.parametrize(("deferred", "ctype"), [(_DEFERRED_CHANNEL, "channel"), (_DEFERRED_DM, "dm")])
async def test_removal_deferred_by_the_transport_gate_names_its_family(method, deferred, ctype, caplog):
    """#2337: the transport's own proactive refusal (a pool client without the
    RPC guard, ``_reserve_gate_slot``) is a plain ``TelegramRateLimitedError`` —
    the same deferral, named by its category."""
    from tg_agent.telegram.client_pool import ClientPool

    answer, _sent = _answering(TelegramRateLimitedError(_GUARD_PHONE, "channel_lifecycle", 30.2), first_only=True)
    pool, mock_client = _removal_pool(answer)
    with (
        patch("tg_agent.telegram.pool_dialogs.asyncio.sleep", AsyncMock()),
        caplog.at_level("WARNING", logger="tg_agent.telegram.pool_dialogs"),
    ):
        result = await getattr(ClientPool, method)(pool, _GUARD_PHONE, [(deferred, ctype)])

    removal = result.outcomes[deferred]
    assert (removal.ok, removal.status) == (False, "deferred_by_gate")
    assert removal.reason == "deferred by gate: channel_lifecycle, retry in 31 s"
    lines, tracebacks = _pool_log(caplog)
    assert lines == [f"{method}: {deferred} deferred by gate: channel_lifecycle, retry in 31 s"]
    assert tracebacks == []


@pytest.mark.anyio
@pytest.mark.parametrize("method", _OUTCOME_METHODS)
async def test_removal_deferred_by_a_telegram_flood_wait_names_the_wait(method, caplog):
    """#2337: a blocking FloodWait (>60 s) is ``deferred_by_flood`` with
    Telegram's own deadline — one line, no traceback — and the remaining dialogs
    are still tried (#1176's no-break)."""
    from telethon.errors import FloodWaitError

    from tg_agent.telegram.client_pool import ClientPool

    flood = FloodWaitError(request=None)
    flood.seconds = 3600  # blocking (>60s)
    answer, sent = _answering(flood, first_only=True)
    pool, mock_client = _removal_pool(answer)
    pool.report_flood = AsyncMock()
    with (
        patch("tg_agent.telegram.pool_dialogs.asyncio.sleep", AsyncMock()),
        caplog.at_level("WARNING", logger="tg_agent.telegram.pool_dialogs"),
    ):
        result = await getattr(ClientPool, method)(
            pool, _GUARD_PHONE, [(_DEFERRED_DM, "dm"), (_AFTER_DM, "dm")]
        )

    removal = result.outcomes[_DEFERRED_DM]
    assert (removal.ok, removal.status) == (False, "deferred_by_flood")
    assert removal.reason == "deferred by Telegram flood wait, retry in 3600 s"
    assert dict(result) == {_DEFERRED_DM: False, _AFTER_DM: True}
    lines, tracebacks = _pool_log(caplog)
    assert lines == [f"{method}: {_DEFERRED_DM} deferred by Telegram flood wait, retry in 3600 s"]
    assert tracebacks == []
    assert len(sent) == 1  # the second dialog's request went out despite the flood
    pool.report_flood.assert_awaited_once_with(_GUARD_PHONE, 3600)


@pytest.mark.anyio
@pytest.mark.parametrize("method", _OUTCOME_METHODS)
@pytest.mark.parametrize("gone", [UserNotParticipantError(request=None), ChannelPrivateError(request=None)])
async def test_removal_of_a_chat_the_account_is_out_of_is_not_a_member(method, gone, caplog):
    """#2337: ``dialogs leave <a chat the account already left>`` answered
    ``UserNotParticipantError`` and read ``failed``; it is ``not_a_member`` — the
    account is not in the chat, which is the goal — and so is the private-channel
    answer of a leave from a chat the account has no access to."""
    from tg_agent.telegram.client_pool import ClientPool

    answer, _sent = _answering(gone, first_only=False)
    pool, mock_client = _removal_pool(answer)
    with (
        patch("tg_agent.telegram.pool_dialogs.asyncio.sleep", AsyncMock()),
        caplog.at_level("WARNING", logger="tg_agent.telegram.pool_dialogs"),
    ):
        result = await getattr(ClientPool, method)(pool, _GUARD_PHONE, [(_DEFERRED_CHANNEL, "channel")])

    removal = result.outcomes[_DEFERRED_CHANNEL]
    assert (removal.ok, removal.status) == (False, "not_a_member")
    lines, tracebacks = _pool_log(caplog)
    assert lines == [f"{method}: {_DEFERRED_CHANNEL} already not a member"]
    assert tracebacks == []


@pytest.mark.anyio
@pytest.mark.parametrize("method", _OUTCOME_METHODS)
@pytest.mark.parametrize(
    "miss",
    [
        ValueError("Could not find the input entity for PeerChannel(channel_id=1900000110)"),
        ChannelInvalidError(request=None),
    ],
)
async def test_removal_of_an_id_that_names_nothing_is_not_found(method, miss, caplog):
    """#2337: ``dialogs leave <an id that names nothing>`` — Telethon's "Could
    not find the input entity" after a completed warm — read ``failed``; it is
    ``not_found``."""
    from tg_agent.telegram.client_pool import ClientPool

    # Nothing may be sent for an id that names nothing: the resolve refuses first.
    pool, mock_client = _removal_pool(_answering(AssertionError("sent a request"), first_only=False)[0])
    pool.resolve_entity_with_warm = AsyncMock(side_effect=miss)
    with (
        patch("tg_agent.telegram.pool_dialogs.asyncio.sleep", AsyncMock()),
        caplog.at_level("WARNING", logger="tg_agent.telegram.pool_dialogs"),
    ):
        result = await getattr(ClientPool, method)(pool, _GUARD_PHONE, [(_AFTER_CHANNEL, "channel")])

    removal = result.outcomes[_AFTER_CHANNEL]
    assert (removal.ok, removal.status) == (False, "not_found")
    lines, tracebacks = _pool_log(caplog)
    assert lines == [f"{method}: {_AFTER_CHANNEL} not found"]
    assert tracebacks == []


@pytest.mark.anyio
@pytest.mark.parametrize("method", _OUTCOME_METHODS)
@pytest.mark.parametrize(
    ("refusal", "status", "word"),
    [
        (ChatAdminRequiredError(request=None), "refused", "refused"),
        (RuntimeError("boom"), "failed", "failed"),
    ],
)
async def test_removal_a_telegram_refusal_and_an_unknown_error_stay_failures(method, refusal, status, word, caplog):
    """#2337: a refusal Telegram itself gave is ``refused`` with its text, and an
    error that is neither a deferral nor a miss is ``failed`` — both named as
    what they are, and only the unknown error keeps its traceback."""
    from tg_agent.telegram.client_pool import ClientPool

    answer, _sent = _answering(refusal, first_only=False)
    pool, mock_client = _removal_pool(answer)
    with (
        patch("tg_agent.telegram.pool_dialogs.asyncio.sleep", AsyncMock()),
        caplog.at_level("WARNING", logger="tg_agent.telegram.pool_dialogs"),
    ):
        result = await getattr(ClientPool, method)(pool, _GUARD_PHONE, [(_DEFERRED_CHANNEL, "channel")])

    reason = error_text(refusal)
    removal = result.outcomes[_DEFERRED_CHANNEL]
    assert (removal.ok, removal.status, removal.reason) == (False, status, reason)
    assert removal.line("left") == f"{word}: {reason}"
    assert dict(result) == {_DEFERRED_CHANNEL: False}
    lines, tracebacks = _pool_log(caplog)
    assert lines == [f"{method}: {word} for {_DEFERRED_CHANNEL}: {reason}"]
    # An error nothing classifies is the one outcome a stack trace still explains.
    assert tracebacks == ([f"{method}: failed for {_DEFERRED_CHANNEL}: {reason}"] if status == "failed" else [])


@pytest.mark.anyio
async def test_leave_channels_own_channel_is_its_own_outcome(caplog):
    """#2337: #2341's creator refusal is the ``own_channel`` outcome — not left,
    no request — with its own line instead of the generic failure's word."""
    from tg_agent.telegram.client_pool import ClientPool

    own = _channel_entity(_OWN_BARE, title="Own channel", creator=True)
    pool, mock_client, _resolved = _creator_guard_pool({_OWN_BARE: own})
    with (
        patch("tg_agent.telegram.pool_dialogs.asyncio.sleep", AsyncMock()),
        caplog.at_level("WARNING", logger="tg_agent.telegram.pool_dialogs"),
    ):
        result = await ClientPool.leave_channels(pool, _GUARD_PHONE, [(_OWN_BARE, "channel")])

    removal = result.outcomes[_OWN_BARE]
    assert (removal.ok, removal.status) == (False, "own_channel")
    assert dict(result) == {_OWN_BARE: False}
    mock_client.delete_dialog.assert_not_awaited()
    _lines, tracebacks = _pool_log(caplog)
    assert tracebacks == []


def test_removal_line_is_one_wording_for_the_table_and_the_queue():
    """The per-dialog line the table prints: the verb for a removal that went
    out, and the outcome's own word for everything else — never the bare
    ``failed`` of an outcome that carries its reason."""
    assert DialogRemoval(True, "done").line("left") == "left"
    assert DialogRemoval(True, "done").line("deleted") == "deleted"
    deferred = DialogRemoval(False, "deferred_by_gate", "deferred by gate: channel_lifecycle, retry in 91 s")
    assert deferred.line("left") == "deferred by gate: channel_lifecycle, retry in 91 s"
    assert DialogRemoval(False, "not_found", "not found").line("left") == "not found"
    assert DialogRemoval(False, "not_a_member", "already not a member").line("left") == "already not a member"
    own = DialogRemoval(False, "own_channel", OWN_CHANNEL_REASON)
    assert own.line("left") == f"not left: {OWN_CHANNEL_REASON}"
    assert own.ok is False
    assert DialogRemoval(False, "refused", "Chat admin required").line("deleted") == "refused: Chat admin required"
    assert DialogRemoval(False, "failed", "boom").line("deleted") == "failed: boom"
    assert deferred.as_queue_word() == "deferred_by_gate: deferred by gate: channel_lifecycle, retry in 91 s"


@pytest.mark.anyio
async def test_delete_dialogs_marked_channel_id_resolves_bare_peer(caplog):
    """#2336: ``delete_dialogs`` builds ``PeerChannel(bare)`` for a marked
    ``-100<bare>`` id, invokes DeleteChannelRequest, and keys outcomes by the id
    as passed."""
    from telethon.tl.functions.channels import DeleteChannelRequest
    from telethon.tl.types import PeerChannel

    from tg_agent.telegram.client_pool import ClientPool

    bare_a, marked_a = 1900182000, -1001900182000
    bare_b, marked_b = 1001900182, -1001001900182
    entities = {
        bare_a: _channel_entity(bare_a, title="Owned Channel", creator=True),
        bare_b: _channel_entity(bare_b, title="Owned Supergroup", creator=True, megagroup=True),
    }

    pool = MagicMock(spec=ClientPool)
    invoked_requests = []
    resolved_peers = []

    async def _invoke(request):
        invoked_requests.append(request)

    async def _resolve(session, phone, peer, *, operation, use_input_entity):
        resolved_peers.append(peer)
        if not isinstance(peer, PeerChannel) or peer.channel_id not in entities:
            raise ValueError(f"Could not find the input entity for {peer!r}")
        return entities[peer.channel_id]

    mock_client = MagicMock(side_effect=_invoke)
    mock_client.delete_dialog = AsyncMock()
    pool.resolve_entity_with_warm = _resolve
    pool.get_client_by_phone = AsyncMock(return_value=(mock_client, _GUARD_PHONE))
    pool.release_client = AsyncMock()
    pool._db = MagicMock()
    pool._db.repos.dialog_cache.clear_dialogs = AsyncMock()
    pool.invalidate_dialogs_cache = MagicMock()

    with (
        patch("tg_agent.telegram.pool_dialogs.asyncio.sleep", AsyncMock()),
        caplog.at_level("WARNING", logger="tg_agent.telegram.pool_dialogs"),
    ):
        result = await ClientPool.delete_dialogs(
            pool, _GUARD_PHONE, [(marked_a, "channel"), (marked_b, "supergroup")]
        )

    assert result == {marked_a: True, marked_b: True}
    assert resolved_peers == [PeerChannel(bare_a), PeerChannel(bare_b)]
    assert len([r for r in invoked_requests if isinstance(r, DeleteChannelRequest)]) == 2
    assert not caplog.records


@pytest.mark.anyio
async def test_delete_dialogs_marked_id_takes_the_channel_route_whatever_type_came(caplog):
    """#2382 review: a marked ``-100<bare>`` id is a channel whatever type came
    with it — a stale ``group`` type used to send ``delete_chat(bare)``, the
    request that deletes a basic group under that number."""
    from telethon.tl.functions.channels import DeleteChannelRequest
    from telethon.tl.types import PeerChannel

    from tg_agent.telegram.client_pool import ClientPool

    bare_a, marked_a = 1900182000, -1001900182000
    bare_b, marked_b = 1001900182, -1001001900182
    entities = {
        bare_a: _channel_entity(bare_a, title="Owned Channel", creator=True),
        bare_b: _channel_entity(bare_b, title="Owned Supergroup", creator=True, megagroup=True),
    }

    pool = MagicMock(spec=ClientPool)
    invoked_requests = []
    resolved_peers = []

    async def _invoke(request):
        invoked_requests.append(request)

    async def _resolve(session, phone, peer, *, operation, use_input_entity):
        resolved_peers.append(peer)
        if not isinstance(peer, PeerChannel) or peer.channel_id not in entities:
            raise ValueError(f"Could not find the input entity for {peer!r}")
        return entities[peer.channel_id]

    mock_client = MagicMock(side_effect=_invoke)
    mock_client.delete_dialog = AsyncMock()
    pool.resolve_entity_with_warm = _resolve
    pool.get_client_by_phone = AsyncMock(return_value=(mock_client, _GUARD_PHONE))
    pool.release_client = AsyncMock()
    pool._db = MagicMock()
    pool._db.repos.dialog_cache.clear_dialogs = AsyncMock()
    pool.invalidate_dialogs_cache = MagicMock()

    with (
        patch("tg_agent.telegram.pool_dialogs.asyncio.sleep", AsyncMock()),
        caplog.at_level("WARNING", logger="tg_agent.telegram.pool_dialogs"),
    ):
        result = await ClientPool.delete_dialogs(
            pool, _GUARD_PHONE, [(marked_a, "group"), (marked_b, "dm")]
        )

    assert result == {marked_a: True, marked_b: True}
    assert resolved_peers == [PeerChannel(bare_a), PeerChannel(bare_b)]
    assert [type(request) for request in invoked_requests] == [DeleteChannelRequest, DeleteChannelRequest]
    assert not caplog.records


@pytest.mark.anyio
async def test_delete_dialogs_dispatches_request_per_type():
    """delete_dialogs picks the right TL request per dialog type:
    channel/supergroup → DeleteChannelRequest, legacy group → DeleteChatRequest,
    dm → delete_dialog (history clear)."""
    from telethon.tl.functions.channels import DeleteChannelRequest
    from telethon.tl.functions.messages import DeleteChatRequest

    from tg_agent.telegram.client_pool import ClientPool

    pool = MagicMock(spec=ClientPool)
    invoked_requests = []

    async def _invoke(request):
        invoked_requests.append(request)

    # The session wrapper calls ``self._client(request)`` to invoke a TL request,
    # so the client itself must be awaitable-on-call → side_effect returns a coroutine.
    mock_client = MagicMock(side_effect=_invoke)
    mock_client.delete_dialog = AsyncMock()

    pool.resolve_entity_with_warm = AsyncMock(return_value=MagicMock())
    pool.get_client_by_phone = AsyncMock(return_value=(mock_client, "+1234567890"))
    pool.release_client = AsyncMock()
    pool._db = MagicMock()
    pool._db.repos.dialog_cache.clear_dialogs = AsyncMock()
    pool.invalidate_dialogs_cache = MagicMock()

    dialogs = [(-100111, "channel"), (-100222, "supergroup"), (333, "group"), (999, "dm")]
    with patch("tg_agent.telegram.pool_dialogs.asyncio.sleep", AsyncMock()):
        result = await ClientPool.delete_dialogs(pool, "+1234567890", dialogs)

    assert result == {-100111: True, -100222: True, 333: True, 999: True}
    # channel + supergroup → 2× DeleteChannelRequest; group → 1× DeleteChatRequest; dm → delete_dialog
    channel_reqs = [r for r in invoked_requests if isinstance(r, DeleteChannelRequest)]
    chat_reqs = [r for r in invoked_requests if isinstance(r, DeleteChatRequest)]
    assert len(channel_reqs) == 2
    assert len(chat_reqs) == 1
    assert chat_reqs[0].chat_id == 333
    mock_client.delete_dialog.assert_awaited_once()
    pool.invalidate_dialogs_cache.assert_called_once_with("+1234567890")
    pool._db.repos.dialog_cache.clear_dialogs.assert_awaited_once_with("+1234567890")


@pytest.mark.anyio
async def test_delete_dialogs_group_skips_resolve_entity():
    """Deleting a legacy group must NOT require resolving the entity: DeleteChatRequest
    takes a bare chat_id. A group whose entity can't be resolved (migrated to supergroup,
    stale entity cache) must still be deleted, not fail on a needless resolve_entity."""
    from telethon.tl.functions.messages import DeleteChatRequest

    from tg_agent.telegram.client_pool import ClientPool

    pool = MagicMock(spec=ClientPool)
    invoked_requests = []

    async def _invoke(request):
        invoked_requests.append(request)

    mock_client = MagicMock(side_effect=_invoke)
    mock_client.delete_dialog = AsyncMock()

    # Group deletion must never resolve the entity (#1176 warm-resolve change).
    resolve_mock = pool.resolve_entity_with_warm = AsyncMock(
        side_effect=AssertionError("group deletion must not resolve entity")
    )
    pool.get_client_by_phone = AsyncMock(return_value=(mock_client, "+1234567890"))
    pool.release_client = AsyncMock()
    pool._db = MagicMock()
    pool._db.repos.dialog_cache.clear_dialogs = AsyncMock()
    pool.invalidate_dialogs_cache = MagicMock()

    dialogs = [(333, "group")]
    with patch("tg_agent.telegram.pool_dialogs.asyncio.sleep", AsyncMock()):
        result = await ClientPool.delete_dialogs(pool, "+1234567890", dialogs)

    assert result == {333: True}
    chat_reqs = [r for r in invoked_requests if isinstance(r, DeleteChatRequest)]
    assert len(chat_reqs) == 1
    assert chat_reqs[0].chat_id == 333
    resolve_mock.assert_not_awaited()


@pytest.mark.anyio
async def test_delete_dialogs_transient_flood_retries():
    """Transient FloodWait(5s) during delete → retried in place, dialog succeeds;
    remaining dialogs still processed (no break). #1176."""
    from telethon.errors import FloodWaitError

    from tg_agent.telegram.client_pool import ClientPool

    pool = MagicMock(spec=ClientPool)
    invoked_requests = []

    async def _invoke(request):
        invoked_requests.append(request)

    mock_client = MagicMock(side_effect=_invoke)
    delete_calls = {"n": 0}

    async def _delete_dialog(entity):
        delete_calls["n"] += 1
        if delete_calls["n"] == 1:
            err = FloodWaitError(request=None)
            err.seconds = 5
            raise err

    mock_client.delete_dialog = _delete_dialog

    pool.resolve_entity_with_warm = AsyncMock(return_value=MagicMock())
    pool.get_client_by_phone = AsyncMock(return_value=(mock_client, "+1234567890"))
    pool.release_client = AsyncMock()
    pool.report_flood = AsyncMock()
    pool._db = MagicMock()
    pool._db.repos.dialog_cache.clear_dialogs = AsyncMock()
    pool.invalidate_dialogs_cache = MagicMock()

    dialogs = [(999, "dm"), (888, "bot")]
    with (
        patch("telethon_floodgate.flood_wait.asyncio.sleep", AsyncMock()),
        patch("tg_agent.telegram.pool_dialogs.asyncio.sleep", AsyncMock()),
    ):
        result = await ClientPool.delete_dialogs(pool, "+1234567890", dialogs)

    assert result == {999: True, 888: True}
    assert delete_calls["n"] >= 2  # 1st dm retried after transient flood
    pool.report_flood.assert_awaited_once_with("+1234567890", 5)


# ------------------------------------------------------------------
# Mutation slice #5 killer tests: behaviors that survived mutmut
# ------------------------------------------------------------------


@pytest.mark.anyio
async def test_delete_dialogs_no_client_marks_every_dialog_failed():
    """Without an available client delete_dialogs must report EVERY dialog as
    failed — a mutant flipping the comprehension to True would make the caller
    believe irreversible deletions succeeded (#mutation slice 5)."""
    from tg_agent.telegram.client_pool import ClientPool

    pool = MagicMock(spec=ClientPool)
    pool.get_client_by_phone = AsyncMock(return_value=None)
    pool.release_client = AsyncMock()

    result = await ClientPool.delete_dialogs(pool, "+1234567890", [(999, "dm"), (-100111, "channel")])

    assert result == {999: False, -100111: False}
    pool.get_client_by_phone.assert_awaited_once_with("+1234567890")
    pool.release_client.assert_not_awaited()


@pytest.mark.anyio
async def test_delete_dialogs_blocking_flood_defers_only_that_dialog():
    """A blocking FloodWait (>60s) defers THIS dialog (False) but must not stop
    the loop: the remaining dialogs are still deleted (#mutation slice 5 — the
    flood-path outcome flip to True survived)."""
    from telethon.errors import FloodWaitError

    from tg_agent.telegram.client_pool import ClientPool

    pool = MagicMock(spec=ClientPool)
    mock_client = MagicMock()
    mock_client.delete_dialog = AsyncMock()

    async def _resolve(session, phone, peer, *, operation, use_input_entity):
        if operation.endswith(":-100111"):
            err = FloodWaitError(request=None)
            err.seconds = 3600  # blocking (>60s)
            raise err
        return MagicMock()

    pool.resolve_entity_with_warm = _resolve
    pool.get_client_by_phone = AsyncMock(return_value=(mock_client, "+1234567890"))
    pool.release_client = AsyncMock()
    pool.report_flood = AsyncMock()
    pool._db = MagicMock()
    pool._db.repos.dialog_cache.clear_dialogs = AsyncMock()
    pool.invalidate_dialogs_cache = MagicMock()

    dialogs = [(-100111, "channel"), (999, "dm")]
    with patch("tg_agent.telegram.pool_dialogs.asyncio.sleep", AsyncMock()):
        result = await ClientPool.delete_dialogs(pool, "+1234567890", dialogs)

    assert result == {-100111: False, 999: True}
    pool.report_flood.assert_awaited_once_with("+1234567890", 3600)
    assert mock_client.delete_dialog.await_count == 1  # dm still processed


@pytest.mark.anyio
async def test_delete_dialogs_generic_failure_marks_failed_and_releases_client():
    """Any non-flood failure marks that dialog False (never True) and the client
    is released in finally with the SAME phone (#mutation slice 5)."""
    from telethon.tl.functions.channels import DeleteChannelRequest

    from tg_agent.telegram.client_pool import ClientPool

    pool = MagicMock(spec=ClientPool)
    invoked_requests = []

    async def _invoke(request):
        invoked_requests.append(request)

    mock_client = MagicMock(side_effect=_invoke)

    async def _delete_dialog(entity):
        raise RuntimeError("boom")

    mock_client.delete_dialog = _delete_dialog

    pool.resolve_entity_with_warm = AsyncMock(return_value=MagicMock())
    pool.get_client_by_phone = AsyncMock(return_value=(mock_client, "+1234567890"))
    pool.release_client = AsyncMock()
    pool._db = MagicMock()
    pool._db.repos.dialog_cache.clear_dialogs = AsyncMock()
    pool.invalidate_dialogs_cache = MagicMock()

    dialogs = [(999, "dm"), (-100111, "channel")]
    with patch("tg_agent.telegram.pool_dialogs.asyncio.sleep", AsyncMock()):
        result = await ClientPool.delete_dialogs(pool, "+1234567890", dialogs)

    assert result == {999: False, -100111: True}
    assert len([r for r in invoked_requests if isinstance(r, DeleteChannelRequest)]) == 1
    pool.release_client.assert_awaited_once_with("+1234567890")


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("method", "cid", "ctype"), [("leave_channels", -100111, "channel"), ("delete_dialogs", 999, "dm")]
)
async def test_removal_failure_without_a_message_names_the_class(method, cid, ctype, caplog):
    """A failure raised without a message still names the failure.

    ``RuntimeError()`` prints as "": "failed for N: " with nothing after the colon was
    the whole reason. Same defect as the warm-up line of #1994; its review named these
    two sites.
    """
    from tg_agent.telegram.client_pool import ClientPool

    pool = MagicMock(spec=ClientPool)
    mock_client = MagicMock()
    mock_client.delete_dialog = AsyncMock(side_effect=RuntimeError())
    pool.resolve_entity_with_warm = AsyncMock(return_value=SimpleNamespace(creator=False))
    pool.get_client_by_phone = AsyncMock(return_value=(mock_client, "+1234567890"))
    pool.release_client = AsyncMock()
    pool._db = MagicMock()
    pool._db.repos.dialog_cache.clear_dialogs = AsyncMock()
    pool.invalidate_dialogs_cache = MagicMock()

    with (
        patch("tg_agent.telegram.pool_dialogs.asyncio.sleep", AsyncMock()),
        caplog.at_level("WARNING", logger="tg_agent.telegram.pool_dialogs"),
    ):
        result = await getattr(ClientPool, method)(pool, "+1234567890", [(cid, ctype)])

    assert result == {cid: False}
    assert [r.getMessage() for r in caplog.records if "failed for" in r.getMessage()] == [
        f"{method}: failed for {cid}: RuntimeError"
    ]


@pytest.mark.anyio
async def test_delete_dialogs_dm_resolves_peer_user_and_passes_resolved_entity():
    """The dm/bot/saved path resolves PeerUser(dialog_id) and hands the RESOLVED
    entity to delete_dialog — a mutant dropping the peer or the entity would
    delete the wrong target (#mutation slice 5)."""
    from telethon.tl.types import PeerUser

    from tg_agent.telegram.client_pool import ClientPool

    pool = MagicMock(spec=ClientPool)
    mock_client = MagicMock()
    entity_sentinel = object()
    received_peers = []
    received_kwargs = []
    removed_entities = []

    async def _resolve(session, phone, peer, *, operation, use_input_entity):
        received_peers.append(peer)
        received_kwargs.append({"operation": operation, "use_input_entity": use_input_entity})
        return entity_sentinel

    async def _delete_dialog(entity):
        removed_entities.append(entity)

    mock_client.delete_dialog = _delete_dialog

    pool.resolve_entity_with_warm = _resolve
    pool.get_client_by_phone = AsyncMock(return_value=(mock_client, "+1234567890"))
    pool.release_client = AsyncMock()
    pool._db = MagicMock()
    pool._db.repos.dialog_cache.clear_dialogs = AsyncMock()
    pool.invalidate_dialogs_cache = MagicMock()

    dialogs = [(999, "dm"), (777, "bot")]
    with patch("tg_agent.telegram.pool_dialogs.asyncio.sleep", AsyncMock()):
        result = await ClientPool.delete_dialogs(pool, "+1234567890", dialogs)

    assert result == {999: True, 777: True}
    assert [isinstance(p, PeerUser) for p in received_peers] == [True, True]
    assert [p.user_id for p in received_peers] == [999, 777]
    assert received_kwargs[0] == {"operation": "delete_dialogs:999", "use_input_entity": True}
    assert received_kwargs[1] == {"operation": "delete_dialogs:777", "use_input_entity": True}
    assert removed_entities == [entity_sentinel, entity_sentinel]


@pytest.mark.anyio
async def test_get_dialogs_for_phone_cache_mode_follows_include_dm_and_mode():
    """cache_mode is "full" when include_dm is set OR mode=="full", else
    "channels_only" — the DB cache key depends on it (#mutation slice 5)."""
    from tg_agent.telegram.client_pool import ClientPool

    async def _run(include_dm, mode, expected_mode):
        pool = MagicMock(spec=ClientPool)
        pool._dialogs_cache = {}
        pool._dialogs_cache_ttl_sec = 60.0
        pool._dialogs_db_cache_ttl_sec = 3600.0
        pool._get_cached_dialogs = MagicMock(return_value=None)
        db_rows = [{"channel_id": 1, "title": "x"}]
        recorder = AsyncMock(return_value=db_rows)
        pool._get_db_cached_dialogs = recorder

        result = await ClientPool.get_dialogs_for_phone(pool, "+1234567890", include_dm, mode)

        assert result == db_rows
        recorder.assert_awaited_once_with("+1234567890", expected_mode)

    await _run(True, "channels_only", "full")
    await _run(False, "full", "full")
    await _run(False, "channels_only", "channels_only")


@pytest.mark.anyio
async def test_get_dialogs_for_phone_cache_miss_fetches_with_default_mode():
    """On a full cache miss the background sweep is launched with the ORIGINAL
    defaults (include_dm=False, mode="channels_only") — a default flip would
    silently widen every caller's sweep to DMs (#mutation slice 5)."""
    from tg_agent.telegram.client_pool import ClientPool
    from tg_agent.telegram.pool_dialogs import DialogFetchResult

    pool = MagicMock(spec=ClientPool)
    pool._get_cached_dialogs = MagicMock(return_value=None)
    pool._get_db_cached_dialogs = AsyncMock(return_value=None)  # miss + stale None
    fetcher = AsyncMock(return_value=DialogFetchResult([]))
    pool._fetch_dialogs_for_phone = fetcher
    pool._dialog_refresh_tasks = {}

    result = await ClientPool.get_dialogs_for_phone(pool, "+1234567890")

    assert isinstance(result, DialogFetchResult)
    fetcher.assert_awaited_once_with("+1234567890", False, "channels_only", "channels_only")


@pytest.mark.anyio
async def test_get_my_dialogs_enriches_already_added(db):
    """get_my_dialogs() marks dialogs already in the channel DB.

    Under the queued-command model, get_my_dialogs reads from dialog_cache
    when refresh=False; the pool is not consulted. Seed the cache directly.
    """
    from tg_agent.models import Channel

    await db.add_channel(
        Channel(
            channel_id=-100111,
            title="My Channel",
            username="mychan",
            channel_type="channel",
            is_active=True,
        )
    )
    await db.repos.dialog_cache.replace_dialogs("+1234567890", list(_FAKE_DIALOGS))

    pool = MagicMock()
    pool.get_dialogs_for_phone = AsyncMock(return_value=list(_FAKE_DIALOGS))
    queue = MagicMock()

    service = ChannelService(db, pool, queue)
    dialogs = await service.get_my_dialogs("+1234567890")

    # pool must NOT be called in the read path (queued model)
    pool.get_dialogs_for_phone.assert_not_called()
    by_id = {d["channel_id"]: d for d in dialogs}
    assert by_id[-100111]["already_added"] is True
    assert by_id[-100222]["already_added"] is False
    assert by_id[999]["already_added"] is False
    assert by_id[888]["already_added"] is False


@pytest.mark.anyio
async def test_get_my_dialogs_passes_refresh_flag(db):
    pool = MagicMock()
    pool.get_dialogs_for_phone = AsyncMock(return_value=list(_FAKE_DIALOGS))
    queue = MagicMock()

    service = ChannelService(db, pool, queue)
    await service.get_my_dialogs("+1234567890", refresh=True)

    pool.get_dialogs_for_phone.assert_awaited_once_with(
        "+1234567890",
        include_dm=True,
        mode="full",
        refresh=True,
    )


@pytest.mark.anyio
async def test_get_my_dialogs_bot_type():
    """entity with bot=True → channel_type='bot'."""
    from tg_agent.telegram.client_pool import ClientPool

    pool = MagicMock(spec=ClientPool)

    bot_entity = MagicMock()
    bot_entity.id = 777
    bot_entity.username = "testbot"
    bot_entity.bot = True

    bot_dialog = MagicMock()
    bot_dialog.entity = bot_entity
    bot_dialog.title = "Test Bot"
    bot_dialog.is_channel = False
    bot_dialog.is_group = False

    async def _fake_iter_dialogs():
        yield bot_dialog

    mock_client = MagicMock()
    mock_client.iter_dialogs.return_value = _fake_iter_dialogs()

    pool.get_client_by_phone = AsyncMock(return_value=(mock_client, "+1234567890"))
    pool.release_client = AsyncMock()
    pool._db = MagicMock()
    pool._db.repos.dialog_cache.list_dialogs = AsyncMock(return_value=[])
    pool._db.repos.dialog_cache.replace_dialogs = AsyncMock()
    _bind_dialog_cache_methods(pool)

    # Call the real method
    result = await ClientPool.get_dialogs_for_phone(
        pool,
        "+1234567890",
        include_dm=True,
        mode="full",
    )

    assert len(result) == 1
    assert result[0]["channel_type"] == "bot"
    assert result[0]["channel_id"] == 777


@pytest.mark.anyio
async def test_get_dialogs_for_phone_partial_on_timeout():
    """When iter_dialogs times out, partial accumulated results are returned."""
    from tg_agent.telegram.client_pool import ClientPool

    pool = MagicMock(spec=ClientPool)

    async def _slow_iter_dialogs():
        # Yield one dialog then hang indefinitely
        chan_entity = MagicMock()
        chan_entity.id = -100999
        chan_entity.username = "fastchan"
        chan_entity.megagroup = False
        chan_entity.broadcast = True
        chan_entity.gigagroup = False
        chan_entity.forum = False
        chan_entity.scam = False
        chan_entity.fake = False
        chan_entity.restricted = False

        dialog = MagicMock()
        dialog.entity = chan_entity
        dialog.title = "Fast Channel"
        dialog.is_channel = True
        dialog.is_group = False
        yield dialog

        await asyncio.sleep(120)

    mock_client = MagicMock()
    mock_client.iter_dialogs.return_value = _slow_iter_dialogs()

    pool.get_client_by_phone = AsyncMock(return_value=(mock_client, "+1234567890"))
    pool.release_client = AsyncMock()
    pool._classify_entity = MagicMock(return_value=("channel", False))
    pool._db = MagicMock()
    pool._db.repos.dialog_cache.list_dialogs = AsyncMock(return_value=[])
    pool._db.repos.dialog_cache.replace_dialogs = AsyncMock()
    pool._db.repos.dialog_cache.upsert_dialogs = AsyncMock()
    _bind_dialog_cache_methods(pool)

    # Patch wait_for to use a tiny timeout so we don't wait 60 s in tests
    original_wait_for = asyncio.wait_for

    async def fast_wait_for(coro, timeout):
        return await original_wait_for(coro, timeout=min(timeout, 0.05))

    with patch("tg_agent.telegram.pool_dialogs.asyncio.wait_for", fast_wait_for):
        result = await ClientPool.get_dialogs_for_phone(pool, "+1234567890")

    assert len(result) == 1
    assert result[0]["channel_id"] == -100999


@pytest.mark.anyio
async def test_get_dialogs_for_phone_transient_flood_is_retried_not_propagated(db):
    """A short flood must be waited out and the sweep completed (#1359).

    Before this change the same 23s flood propagated to the caller and an outer
    handler wrote the partial progress. Now run_with_flood_wait_retry waits the
    short flood out and re-runs the pass from the cursor, so the sweep finishes
    normally (partial=False) instead of surfacing an error.

    Note the retry happens INSIDE one pass, not by starting another one — the
    multi-pass loop is for floods/timeouts that survive the retry. A BLOCKING
    flood still ends the sweep partial: see
    test_sweep_keeps_progress_on_blocking_flood.
    """
    from datetime import datetime, timezone

    from telethon_floodgate import FloodWaitInfo, HandledFloodWaitError

    from tg_agent.telegram.client_pool import ClientPool

    pool = _sweep_pool(db)
    partial_dialog = _make_channel_dialog(-100999, title="Partial Channel", message_id=7)
    rest = _make_channel_dialog(-100888, title="Rest", message_id=8)

    async def _floods_once():
        yield partial_dialog
        raise HandledFloodWaitError(
            FloodWaitInfo(
                operation="get_dialogs_for_phone",
                phone="+1234567890",
                wait_seconds=23,
                next_available_at_utc=datetime.now(timezone.utc),
                detail="Flood wait 23s",
            )
        )

    mock_client = MagicMock()
    mock_client.iter_dialogs.side_effect = [_floods_once(), _dialog_stream([rest])]
    pool.get_client_by_phone = AsyncMock(return_value=(mock_client, "+1234567890"))

    slept: list[int] = []

    async def _record_sleep(info, *, logger_=None):
        # Don't actually wait out the 23s flood — record that we would have.
        slept.append(info.wait_seconds)

    with patch("telethon_floodgate.flood_wait.sleep_for_handled_flood_wait", _record_sleep):
        result = await ClientPool._fetch_dialogs_for_phone(
            pool, "+1234567890", True, "full", "full"
        )

    # The short flood was waited out (not propagated, not treated as blocking).
    assert slept == [23]

    # Decisive: the flood was waited out and the pass re-run from the cursor,
    # so the sweep completed rather than ending partial at the flood.
    assert mock_client.iter_dialogs.call_count == 2
    assert result.partial is False
    # The flood did not reach the caller, and both passes' dialogs are present.
    assert [row["channel_id"] for row in result] == [-100999, -100888]
    cached = await db.repos.dialog_cache.list_dialogs("+1234567890")
    assert -100999 in {row["channel_id"] for row in cached}


@pytest.mark.anyio
async def test_get_dialogs_for_phone_uses_manual_cache():
    from tg_agent.telegram.client_pool import ClientPool

    pool = MagicMock(spec=ClientPool)
    mock_client = MagicMock()
    dialog = _make_channel_dialog(-100123)

    async def _fake_iter_dialogs():
        yield dialog

    mock_client.iter_dialogs.return_value = _fake_iter_dialogs()
    pool.get_client_by_phone = AsyncMock(return_value=(mock_client, "+1234567890"))
    pool.release_client = AsyncMock()
    pool._classify_entity = MagicMock(return_value=("channel", False))
    pool._db = MagicMock()
    pool._db.repos.dialog_cache.list_dialogs = AsyncMock(return_value=[])
    pool._db.repos.dialog_cache.replace_dialogs = AsyncMock()
    _bind_dialog_cache_methods(pool)

    result1 = await ClientPool.get_dialogs_for_phone(pool, "+1234567890")
    result2 = await ClientPool.get_dialogs_for_phone(pool, "+1234567890")

    assert result1 == result2
    assert mock_client.iter_dialogs.call_count == 1


@pytest.mark.anyio
async def test_get_dialogs_for_phone_refresh_bypasses_cache():
    from tg_agent.telegram.client_pool import ClientPool

    pool = MagicMock(spec=ClientPool)
    mock_client = MagicMock()
    dialog = _make_channel_dialog(-100123)

    async def _fake_iter_dialogs():
        yield dialog

    mock_client.iter_dialogs.side_effect = [_fake_iter_dialogs(), _fake_iter_dialogs()]
    pool.get_client_by_phone = AsyncMock(return_value=(mock_client, "+1234567890"))
    pool.release_client = AsyncMock()
    pool._classify_entity = MagicMock(return_value=("channel", False))
    pool._db = MagicMock()
    pool._db.repos.dialog_cache.list_dialogs = AsyncMock(return_value=[])
    pool._db.repos.dialog_cache.replace_dialogs = AsyncMock()
    _bind_dialog_cache_methods(pool)

    await ClientPool.get_dialogs_for_phone(pool, "+1234567890")
    await ClientPool.get_dialogs_for_phone(pool, "+1234567890", refresh=True)

    assert mock_client.iter_dialogs.call_count == 2


@pytest.mark.anyio
async def test_get_dialogs_for_phone_refetches_after_ttl_expiry():
    from tg_agent.telegram.client_pool import ClientPool

    pool = MagicMock(spec=ClientPool)
    mock_client = MagicMock()
    dialog = _make_channel_dialog(-100123)

    async def _fake_iter_dialogs():
        yield dialog

    mock_client.iter_dialogs.side_effect = [_fake_iter_dialogs(), _fake_iter_dialogs()]
    pool.get_client_by_phone = AsyncMock(return_value=(mock_client, "+1234567890"))
    pool.release_client = AsyncMock()
    pool._classify_entity = MagicMock(return_value=("channel", False))
    pool._db = MagicMock()
    pool._db.repos.dialog_cache.list_dialogs = AsyncMock(return_value=[])
    pool._db.repos.dialog_cache.replace_dialogs = AsyncMock()
    _bind_dialog_cache_methods(pool)
    pool._dialogs_cache_ttl_sec = -1.0

    await ClientPool.get_dialogs_for_phone(pool, "+1234567890")
    await ClientPool.get_dialogs_for_phone(pool, "+1234567890")

    assert mock_client.iter_dialogs.call_count == 2


@pytest.mark.anyio
async def test_get_dialogs_for_phone_uses_db_cache_across_pool_instances(db):
    from tg_agent.telegram.client_pool import ClientPool

    await db.repos.dialog_cache.replace_dialogs("+1234567890", list(_FAKE_DIALOGS))

    pool = MagicMock(spec=ClientPool)
    pool._db = db
    pool.get_client_by_phone = AsyncMock()
    pool.release_client = AsyncMock()
    _bind_dialog_cache_methods(pool)

    dialogs = await ClientPool.get_dialogs_for_phone(
        pool,
        "+1234567890",
        include_dm=True,
        mode="full",
    )

    assert _strip_extra_dialog_fields(dialogs) == _strip_extra_dialog_fields(_FAKE_DIALOGS)
    pool.get_client_by_phone.assert_not_awaited()


@pytest.mark.anyio
async def test_get_dialogs_for_phone_refresh_replaces_db_cache(db):
    from tg_agent.telegram.client_pool import ClientPool

    await db.repos.dialog_cache.replace_dialogs(
        "+1234567890",
        [dict(_FAKE_DIALOGS[0], title="Stale Title")],
    )

    pool = MagicMock(spec=ClientPool)
    mock_client = MagicMock()
    dialog = _make_channel_dialog(-100111, title="Fresh Title", username="freshchan")

    async def _fake_iter_dialogs():
        yield dialog

    mock_client.iter_dialogs.return_value = _fake_iter_dialogs()
    pool._db = db
    pool.get_client_by_phone = AsyncMock(return_value=(mock_client, "+1234567890"))
    pool.release_client = AsyncMock()
    pool._classify_entity = MagicMock(return_value=("channel", False))
    _bind_dialog_cache_methods(pool)

    dialogs = await ClientPool.get_dialogs_for_phone(
        pool,
        "+1234567890",
        include_dm=True,
        mode="full",
        refresh=True,
    )

    assert dialogs[0]["title"] == "Fresh Title"
    cached = await db.repos.dialog_cache.list_dialogs("+1234567890")
    assert cached[0]["title"] == "Fresh Title"


@pytest.mark.anyio
async def test_get_dialogs_for_phone_failed_refresh_keeps_existing_db_cache(db):
    from tg_agent.telegram.client_pool import ClientPool

    await db.repos.dialog_cache.replace_dialogs("+1234567890", list(_FAKE_DIALOGS))

    pool = MagicMock(spec=ClientPool)
    pool._db = db
    pool.get_client_by_phone = AsyncMock(return_value=None)
    pool.release_client = AsyncMock()
    _bind_dialog_cache_methods(pool)

    dialogs = await ClientPool.get_dialogs_for_phone(
        pool,
        "+1234567890",
        include_dm=True,
        mode="full",
        refresh=True,
    )

    assert dialogs
    assert all(dialog.get("_degraded") for dialog in dialogs)
    cached = await db.repos.dialog_cache.list_dialogs("+1234567890")
    assert _strip_extra_dialog_fields(cached) == _strip_extra_dialog_fields(_FAKE_DIALOGS)


@pytest.mark.anyio
async def test_get_dialogs_for_phone_flood_stale_cache_is_flagged_partial(db):
    """A FloodWait that falls back to the stale cache must be flagged partial.

    #1350: the flood path returned the stale snapshot as a plain list, so callers
    printed "Dialogs refreshed: N total" over a cache that was never updated —
    the exact silent-success the partial flag exists to prevent.
    """
    from tg_agent.telegram.client_pool import ClientPool

    await db.repos.dialog_cache.replace_dialogs("+1234567890", list(_FAKE_DIALOGS))

    pool = MagicMock(spec=ClientPool)
    pool._db = db
    pool.get_client_by_phone = AsyncMock(side_effect=RuntimeError("boom"))
    pool.release_client = AsyncMock()
    _bind_dialog_cache_methods(pool)

    result = await ClientPool.get_dialogs_for_phone(
        pool,
        "+1234567890",
        include_dm=True,
        mode="full",
        refresh=True,
    )

    assert result.partial is True
    # The stale snapshot is still handed back — degraded, not empty.
    assert _strip_extra_dialog_fields(list(result)) == _strip_extra_dialog_fields(_FAKE_DIALOGS)
    cached = await db.repos.dialog_cache.list_dialogs("+1234567890")
    assert _strip_extra_dialog_fields(cached) == _strip_extra_dialog_fields(_FAKE_DIALOGS)


@pytest.mark.anyio
async def test_get_dialogs_for_phone_empty_partial_uses_stale_cache(db):
    """A flood before the first dialog must not turn a populated cache empty (#1379)."""
    from telethon_floodgate import FloodWaitInfo, HandledFloodWaitError

    from tg_agent.telegram.client_pool import ClientPool

    phone = "+1234567890"
    await db.repos.dialog_cache.replace_dialogs(phone, list(_FAKE_DIALOGS))

    pool = _sweep_pool(db, phone)

    async def _floods_before_first_dialog():
        if False:  # Keep this an async generator while yielding no dialogs.
            yield None
        raise HandledFloodWaitError(
            FloodWaitInfo(
                operation="get_dialogs_for_phone",
                phone=phone,
                wait_seconds=3600,
                next_available_at_utc=datetime(2026, 1, 1, tzinfo=timezone.utc),
                detail="blocking",
            )
        )

    mock_client = MagicMock()
    mock_client.fetch_me = AsyncMock(return_value=SimpleNamespace(id=1))
    mock_client.iter_dialogs.return_value = _floods_before_first_dialog()
    pool.get_client_by_phone = AsyncMock(return_value=(mock_client, phone))

    result = await ClientPool.get_dialogs_for_phone(
        pool,
        phone,
        include_dm=True,
        mode="full",
        refresh=True,
    )

    assert result.partial is True
    assert _strip_extra_dialog_fields(list(result)) == _strip_extra_dialog_fields(_FAKE_DIALOGS)
    assert all(dialog.get("_degraded") for dialog in result)


@pytest.mark.anyio
async def test_partial_sweep_over_a_still_fresh_snapshot_is_not_fresh(db):
    """A partial walk must age the snapshot even when it was just refreshed.

    Freshness is MAX(cached_at) over the whole phone. If a partial walk inherits
    a still-fresh predecessor, the truncated union — stale rows plus whatever the
    interrupted pass never reached — is served as a complete current snapshot for
    the rest of the TTL. The stale-predecessor case alone does not cover this:
    the dangerous one is a manual refresh started while the cache is still fresh.
    """
    from tg_agent.telegram.client_pool import ClientPool

    phone = "+79995550000"
    # A snapshot written just now — comfortably inside the TTL.
    await db.repos.dialog_cache.replace_dialogs(
        phone,
        [
            {"channel_id": 1, "channel_type": "channel", "title": "one"},
            {"channel_id": 2, "channel_type": "channel", "title": "two"},
        ],
    )
    fresh_at = await db.repos.dialog_cache.get_cached_at(phone)
    assert (datetime.now(timezone.utc) - fresh_at).total_seconds() < 60

    # A refresh starts and is cut short after reaching one dialog.
    await db.repos.dialog_cache.upsert_dialogs(
        phone, [{"channel_id": 3, "channel_type": "channel", "title": "three"}]
    )

    pool = MagicMock(spec=ClientPool)
    pool._db = db
    pool._dialogs_db_cache_ttl_sec = 3600.0
    pool._dialogs_cache = {}
    _bind_dialog_cache_methods(pool)

    # Must refuse the cache and force a fresh fetch, not serve the union.
    assert await ClientPool._get_db_cached_dialogs(pool, phone, "full") is None


@pytest.mark.anyio
async def test_partial_sweep_is_not_served_as_a_fresh_cache(db):
    """A resumed fragment must not read back as a fresh snapshot (#1359).

    If a partial walk stamped the touched rows with a current timestamp, the
    freshness check (MAX(cached_at) vs the TTL) would hand that truncated set
    to every later non-refresh caller as an ordinary current cache. That is a
    worse failure than the frozen cache this PR fixes: incomplete AND looking
    current. upsert_dialogs therefore keeps the PREVIOUS cached_at
    (#1360/#1347), so the fragment stays stale and is re-fetched.
    """
    from tg_agent.telegram.client_pool import ClientPool

    phone = "+1234567890"
    # An OLD complete snapshot, well past the TTL.
    await db.execute_write(
        "INSERT INTO dialog_cache (phone, dialog_id, title, channel_type, cached_at) "
        "VALUES (?, ?, ?, ?, ?)",
        (phone, 1, "one", "channel", "2026-01-01T00:00:00+00:00"),
    )
    # A resumed sweep reaches only part of the picture.
    await db.repos.dialog_cache.upsert_dialogs(
        phone, [{"channel_id": 2, "channel_type": "channel", "title": "two"}]
    )

    # The fragment must NOT have made the snapshot look current: an incomplete
    # snapshot is aged unconditionally, so it can never read as fresh.
    cached_at = await db.repos.dialog_cache.get_cached_at(phone)
    assert (datetime.now(timezone.utc) - cached_at).total_seconds() > 3600, (
        f"partial sweep left the snapshot looking current: {cached_at}"
    )

    pool = MagicMock(spec=ClientPool)
    pool._db = db
    pool._dialogs_db_cache_ttl_sec = 3600.0
    pool._dialogs_cache = {}
    _bind_dialog_cache_methods(pool)

    # Stale beyond the TTL -> refuse the cache and force a fresh fetch.
    assert await ClientPool._get_db_cached_dialogs(pool, phone, "full") is None


# --- #1359: resumable dialog sweep -------------------------------------------


def _sweep_pool(db, phone: str = "+1234567890"):
    """MagicMock pool wired for _fetch_dialogs_for_phone sweeps.

    The pool carries a REAL rate-limit gate. ``_rate_limit_gate`` is set in
    ``ClientPool.__init__``, so it is not part of ``spec=ClientPool`` and a bare
    MagicMock silently answers None — which makes ``_reserve_gate_slot`` return
    early and every sweep test run in a world where the gate does not exist.
    That blind spot is exactly why the gate refusing pass 2 went unnoticed
    (#1359): the multi-pass tests passed while the feature was inert in
    production. Wiring the real gate keeps these tests honest.
    """
    from telethon_floodgate import TelegramRateLimitGate

    from tg_agent.telegram.client_pool import ClientPool

    pool = MagicMock(spec=ClientPool)
    pool._db = db
    pool.release_client = AsyncMock()
    pool._classify_entity = MagicMock(return_value=("channel", False))
    pool._rate_limit_gate = TelegramRateLimitGate()
    pool._flood_breaker = None
    _bind_dialog_cache_methods(pool)
    return pool




def test_advance_cursor_mirrors_telethon_split_offsets():
    """offset_peer advances per dialog; offset_id/date only on message-bearing ones.

    Telethon's `_DialogsIter._load_next_chunk` takes offset_id/offset_date from
    the last dialog that HAS a message, but offset_peer from `buffer[-1]` — the
    last dialog regardless. Advancing all three together left offset_peer behind
    whenever a chunk ended with message-less dialogs, so the resumed request
    replayed a seen tail, made no progress, and stopped the sweep early (#1359).
    """
    from tg_agent.telegram.pool_dialogs import _advance_cursor, _DialogCursor

    cursor = _DialogCursor()

    # A bare MagicMock has no usable input_entity anchor at all.
    _advance_cursor(cursor, MagicMock())
    assert cursor.is_start

    _advance_cursor(cursor, _make_channel_dialog(-1002, message_id=77))
    assert cursor.offset_id == 77
    assert cursor.offset_peer.channel_id == 1002
    assert not cursor.is_start

    # A trailing message-less dialog still moves the peer (Telethon's buffer[-1])
    # while keeping the last real message id/date.
    _advance_cursor(cursor, _make_channel_dialog(-1003, with_message=False))
    assert cursor.offset_peer.channel_id == 1003
    assert cursor.offset_id == 77


@pytest.mark.anyio
async def test_sweep_caps_each_pass_and_retry_to_total_budget(db):
    """The total sweep deadline also bounds a pass's retry settings (#1379)."""
    from tg_agent.telegram.client_pool import ClientPool

    pool = _sweep_pool(db)
    mock_client = MagicMock()
    mock_client.iter_dialogs.return_value = _dialog_stream([])
    pool.get_client_by_phone = AsyncMock(return_value=(mock_client, "+1234567890"))
    observed: dict[str, float | int] = {}

    async def _fake_retry(_factory, **kwargs):
        observed.update(
            timeout=kwargs["timeout"],
            transient_wait_budget_sec=kwargs["transient_wait_budget_sec"],
        )

    with (
        patch("tg_agent.telegram.pool_dialogs.DIALOG_FETCH_TOTAL_BUDGET_SEC", 1.0),
        patch("tg_agent.telegram.pool_dialogs.time.perf_counter", side_effect=[100.0, 100.5, 100.5]),
        patch("tg_agent.telegram.pool_dialogs.run_with_flood_wait_retry", new=_fake_retry),
    ):
        result = await ClientPool._fetch_dialogs_for_phone(
            pool, "+1234567890", True, "full", "full"
        )

    assert result.partial is False
    assert observed == {"timeout": 0.5, "transient_wait_budget_sec": 0}


@pytest.mark.anyio
async def test_sweep_progress_survives_an_unhandled_error(db):
    """Progress must be persisted even when the sweep dies on an error it does
    not handle (#1359).

    The pass loop only catches timeout / rate-limit / flood. A network error or
    a cancellation unwinds straight past it, so without a flush on the way out
    everything the chunk flushes had accumulated since the last chunk boundary
    is discarded — exactly the loss this PR exists to prevent.
    """
    from tg_agent.telegram.client_pool import ClientPool

    pool = _sweep_pool(db)
    seen = _make_channel_dialog(-1001, title="Seen", message_id=11)

    async def _boom():
        yield seen
        raise ConnectionError("network died mid-sweep")

    mock_client = MagicMock()
    mock_client.iter_dialogs.side_effect = [_boom()]
    pool.get_client_by_phone = AsyncMock(return_value=(mock_client, "+1234567890"))

    with pytest.raises(ConnectionError):
        await ClientPool._fetch_dialogs_for_phone(
            pool, "+1234567890", True, "full", "full"
        )

    cached = await db.repos.dialog_cache.list_dialogs("+1234567890")
    assert -1001 in {row["channel_id"] for row in cached}
    # The lease is released on this path too (finally), not only on success.
    pool.release_client.assert_awaited_once_with("+1234567890")


@pytest.mark.anyio
async def test_multi_pass_sweep_survives_the_rate_limit_gate(db):
    """The resume loop must not be strangled by our own proactive gate (#1359).

    A sweep is ONE user-facing operation that Telethon splits into ~N/100
    paginated requests under a single reservation, and a flood mid-pagination
    means "slow down", not "stop". While the sweep shared the warm-up's 1/min
    bucket, pass 2 was refused on every account with enough dialogs to need
    one, so the feature was inert in production while the tests — which never
    wired a gate onto the pool — reported success.
    """
    from telethon_floodgate import TelegramRateLimitGate

    from tg_agent.telegram.client_pool import ClientPool

    pool = _sweep_pool(db)
    assert isinstance(pool._rate_limit_gate, TelegramRateLimitGate), (
        "the fixture must carry a real gate, otherwise this proves nothing"
    )

    first = _make_channel_dialog(-1001, title="First", message_id=11)
    second = _make_channel_dialog(-1002, title="Second", message_id=22)

    async def _stalling():
        yield first
        await asyncio.sleep(120)

    mock_client = MagicMock()
    mock_client.iter_dialogs.side_effect = [_stalling(), _dialog_stream([second])]
    pool.get_client_by_phone = AsyncMock(return_value=(mock_client, "+1234567890"))

    original_wait_for = asyncio.wait_for

    async def fast_wait_for(coro, timeout):
        return await original_wait_for(coro, timeout=min(timeout, 0.05))

    with patch("tg_agent.telegram.pool_dialogs.asyncio.wait_for", fast_wait_for):
        result = await ClientPool._fetch_dialogs_for_phone(
            pool, "+1234567890", True, "full", "full"
        )

    # Decisive: pass 2 actually ran and the sweep completed.
    assert mock_client.iter_dialogs.call_count == 2
    assert result.partial is False
    assert [row["channel_id"] for row in result] == [-1001, -1002]


@pytest.mark.anyio
async def test_partial_sweep_reports_rows_actually_written(db):
    """"Saved N" must count persisted rows, not the length of the result.

    A channels_only sweep never fills the write buffer, so it persists nothing
    — yet the warning used to announce the whole result as saved, which is the
    same misleading success #1350 exists to remove.
    """
    from telethon_floodgate import FloodWaitInfo, HandledFloodWaitError

    from tg_agent.telegram.client_pool import ClientPool

    pool = _sweep_pool(db)
    reached = _make_channel_dialog(-1001, title="Reached", message_id=11)

    async def _floods():
        yield reached
        raise HandledFloodWaitError(
            FloodWaitInfo(
                operation="get_dialogs_for_phone",
                phone="+1234567890",
                wait_seconds=3600,
                next_available_at_utc=datetime(2026, 1, 1, tzinfo=timezone.utc),
                detail="blocking",
            )
        )

    mock_client = MagicMock()
    mock_client.iter_dialogs.side_effect = [_floods()]
    pool.get_client_by_phone = AsyncMock(return_value=(mock_client, "+1234567890"))

    result = await ClientPool._fetch_dialogs_for_phone(
        pool, "+1234567890", False, "channels_only", "channels_only"
    )

    assert result.partial is True
    assert len(result) == 1
    # Nothing was written for channels_only, so nothing may be claimed as saved.
    assert result.saved == 0
    assert await db.repos.dialog_cache.list_dialogs("+1234567890") == []


async def test_sweep_keeps_progress_on_blocking_flood(db):
    """A long flood ends the sweep partial, but what arrived is persisted."""
    from telethon_floodgate import FloodWaitInfo, HandledFloodWaitError

    from tg_agent.telegram.client_pool import ClientPool

    pool = _sweep_pool(db)
    kept = _make_channel_dialog(-1001, title="Kept", message_id=11)

    async def _floods():
        yield kept
        raise HandledFloodWaitError(
            FloodWaitInfo(
                operation="get_dialogs_for_phone",
                phone="+1234567890",
                wait_seconds=3600,
                next_available_at_utc=datetime(2026, 1, 1, tzinfo=timezone.utc),
                detail="blocking",
            )
        )

    mock_client = MagicMock()
    mock_client.iter_dialogs.side_effect = [_floods(), _dialog_stream([])]
    pool.get_client_by_phone = AsyncMock(return_value=(mock_client, "+1234567890"))

    result = await ClientPool._fetch_dialogs_for_phone(
        pool, "+1234567890", True, "full", "full"
    )

    assert result.partial is True
    # A blocking flood must not be retried, and the progress must be saved.
    assert mock_client.iter_dialogs.call_count == 1
    cached = await db.repos.dialog_cache.list_dialogs("+1234567890")
    assert [row["channel_id"] for row in cached] == [-1001]

    # The boundary the interrupted pass stopped at is saved for the next
    # process (#2272).
    boundary = await db.repos.dialog_cache.get_sweep_cursor("+1234567890")
    assert boundary is not None
    assert boundary["offset_id"] == 11


async def test_blocking_flood_boundary_resumes_in_a_new_process(db):
    """#2272: the rerun the CLI advises after a blocking flood is a NEW process,
    and its sweep continues from the saved boundary instead of re-reading every
    page the interrupted pass already saved. The completed snapshot keeps the
    head rows, and the spent boundary is retired."""
    from telethon_floodgate import FloodWaitInfo, HandledFloodWaitError

    from tg_agent.telegram.client_pool import ClientPool

    head = _make_channel_dialog(-1001, title="Head", message_id=11)
    tail = _make_channel_dialog(-1002, title="Tail", message_id=22)

    async def _floods():
        yield head
        raise HandledFloodWaitError(
            FloodWaitInfo(
                operation="get_dialogs_for_phone",
                phone="+1234567890",
                wait_seconds=3600,
                next_available_at_utc=datetime(2026, 1, 1, tzinfo=timezone.utc),
                detail="blocking",
            )
        )

    pool = _sweep_pool(db)
    mock_client = MagicMock()
    mock_client.iter_dialogs.side_effect = [_floods()]
    pool.get_client_by_phone = AsyncMock(return_value=(mock_client, "+1234567890"))
    result = await ClientPool._fetch_dialogs_for_phone(
        pool, "+1234567890", True, "full", "full"
    )
    assert result.partial is True

    # The rerun: a fresh pool over the same database, like a new CLI process.
    pool2 = _sweep_pool(db)
    mock_client2 = MagicMock()
    pages: list[dict] = []

    def _tail_page(**kwargs):
        pages.append(kwargs)
        return _dialog_stream([tail])

    mock_client2.iter_dialogs = MagicMock(side_effect=_tail_page)
    pool2.get_client_by_phone = AsyncMock(return_value=(mock_client2, "+1234567890"))
    result2 = await ClientPool._fetch_dialogs_for_phone(
        pool2, "+1234567890", True, "full", "full"
    )

    # Decisive: the rerun did not start at offset 0 -- it resumed from the
    # boundary, so page one was never requested again.
    assert pages and pages[0].get("offset_peer") is not None
    assert result2.partial is False
    # The completed snapshot preserves the head the first pass persisted.
    cached = await db.repos.dialog_cache.list_dialogs("+1234567890")
    assert [row["channel_id"] for row in cached] == [-1001, -1002]
    # The boundary is spent: a completed sweep leaves no resume state.
    assert await db.repos.dialog_cache.get_sweep_cursor("+1234567890") is None


async def test_stale_sweep_boundary_is_discarded_not_resumed(db):
    """A boundary older than the resume TTL is spent: the sweep restarts at the
    top, because dialogs joined since the interrupted pass sit ahead of the
    boundary and resuming would silently skip them."""
    from tg_agent.telegram.client_pool import ClientPool

    stale_peer = {"cls": "InputPeerChannel", "channel_id": 1001, "access_hash": 0}
    await db.repos.dialog_cache.save_sweep_cursor(
        "+1234567890",
        {
            "offset_id": 11,
            "offset_date": datetime(2026, 1, 1, tzinfo=timezone.utc).isoformat(),
            "offset_peer": json.dumps(stale_peer),
            "updated_at": (
                datetime.now(timezone.utc) - timedelta(days=3)
            ).isoformat(),
        },
    )

    pool = _sweep_pool(db)
    mock_client = MagicMock()
    pages: list[dict] = []

    def _page(**kwargs):
        pages.append(kwargs)
        return _dialog_stream([_make_channel_dialog(-1003, message_id=33)])

    mock_client.iter_dialogs = MagicMock(side_effect=_page)
    pool.get_client_by_phone = AsyncMock(return_value=(mock_client, "+1234567890"))
    result = await ClientPool._fetch_dialogs_for_phone(
        pool, "+1234567890", True, "full", "full"
    )

    # Decisive: the stale boundary was not fed to the iterator.
    assert pages and pages[0].get("offset_peer") is None
    assert result.partial is False


async def test_sweep_stops_when_a_resumed_pass_adds_nothing(db):
    """No new dialogs on resume means stop -- and stay honest about it."""
    from tg_agent.telegram.client_pool import ClientPool

    pool = _sweep_pool(db)
    only = _make_channel_dialog(-1001, title="Only", message_id=11)

    async def _stalling():
        yield only
        await asyncio.sleep(120)

    mock_client = MagicMock()
    mock_client.iter_dialogs.side_effect = [_stalling(), _dialog_stream([])]
    pool.get_client_by_phone = AsyncMock(return_value=(mock_client, "+1234567890"))

    original_wait_for = asyncio.wait_for

    async def fast_wait_for(coro, timeout):
        return await original_wait_for(coro, timeout=min(timeout, 0.05))

    with patch("tg_agent.telegram.pool_dialogs.asyncio.wait_for", fast_wait_for):
        result = await ClientPool._fetch_dialogs_for_phone(
            pool, "+1234567890", True, "full", "full"
        )

    assert mock_client.iter_dialogs.call_count == 2
    # An empty resumed pass proves nothing about completeness -> stays partial,
    # so a truncated snapshot can never overwrite the cache as if it were full.
    assert result.partial is True


async def test_sweep_dedupes_overlapping_boundary_page(db):
    """Resuming re-reads the boundary dialog; it must appear once."""
    from tg_agent.telegram.client_pool import ClientPool

    pool = _sweep_pool(db)
    first = _make_channel_dialog(-1001, title="First", message_id=11)
    overlap = _make_channel_dialog(-1001, title="First again", message_id=11)
    fresh = _make_channel_dialog(-1002, title="Second", message_id=22)

    async def _stalling():
        yield first
        await asyncio.sleep(120)

    mock_client = MagicMock()
    mock_client.iter_dialogs.side_effect = [_stalling(), _dialog_stream([overlap, fresh])]
    pool.get_client_by_phone = AsyncMock(return_value=(mock_client, "+1234567890"))

    original_wait_for = asyncio.wait_for

    async def fast_wait_for(coro, timeout):
        return await original_wait_for(coro, timeout=min(timeout, 0.05))

    with patch("tg_agent.telegram.pool_dialogs.asyncio.wait_for", fast_wait_for):
        result = await ClientPool._fetch_dialogs_for_phone(
            pool, "+1234567890", True, "full", "full"
        )

    assert [row["channel_id"] for row in result] == [-1001, -1002]


async def test_partial_sweep_does_not_poison_the_memory_cache(db):
    """A partial snapshot must not be served as complete for the whole TTL."""
    from tg_agent.telegram.client_pool import ClientPool

    pool = _sweep_pool(db)
    only = _make_channel_dialog(-1001, title="Only", message_id=11)

    async def _stalling():
        yield only
        await asyncio.sleep(120)

    mock_client = MagicMock()
    mock_client.iter_dialogs.side_effect = [_stalling(), _dialog_stream([])]
    pool.get_client_by_phone = AsyncMock(return_value=(mock_client, "+1234567890"))

    original_wait_for = asyncio.wait_for

    async def fast_wait_for(coro, timeout):
        return await original_wait_for(coro, timeout=min(timeout, 0.05))

    with patch("tg_agent.telegram.pool_dialogs.asyncio.wait_for", fast_wait_for):
        result = await ClientPool._fetch_dialogs_for_phone(
            pool, "+1234567890", True, "full", "full"
        )

    assert result.partial is True
    assert pool._get_cached_dialogs("+1234567890", "full") is None


async def test_upsert_dialogs_updates_in_place_and_isolates_phones(db):
    """upsert refreshes a row without duplicating it or touching other phones."""
    repo = db.repos.dialog_cache
    await repo.replace_dialogs("+1111111111", [dict(_FAKE_DIALOGS[0])])
    await repo.replace_dialogs("+2222222222", [dict(_FAKE_DIALOGS[1])])

    renamed = dict(_FAKE_DIALOGS[0])
    renamed["title"] = "Renamed"
    added = {
        "channel_id": -100777,
        "title": "Added",
        "username": "added",
        "channel_type": "channel",
        "deactivate": False,
        "is_own": False,
    }
    await repo.upsert_dialogs("+1111111111", [renamed, added])

    rows = {row["channel_id"]: row for row in await repo.list_dialogs("+1111111111")}
    assert len(rows) == 2
    assert rows[_FAKE_DIALOGS[0]["channel_id"]]["title"] == "Renamed"
    assert rows[-100777]["title"] == "Added"

    other = await repo.list_dialogs("+2222222222")
    assert [row["channel_id"] for row in other] == [_FAKE_DIALOGS[1]["channel_id"]]


async def test_sweep_ends_partial_when_the_gate_refuses_the_next_pass(db):
    """Our own gate stops the sweep; progress is kept, not discarded (#1359).

    DIALOGS_SPEC allows one stream_dialogs per minute and the limiter refuses
    reservations beyond max_calls, so a second pass is genuinely unavailable.
    """
    from telethon_floodgate import TelegramRateLimitedError

    from tg_agent.telegram.client_pool import ClientPool

    pool = _sweep_pool(db)
    kept = _make_channel_dialog(-1001, title="Kept", message_id=11)

    async def _then_refused():
        yield kept
        raise TelegramRateLimitedError("+1234567890", "dialogs", 42.0)

    mock_client = MagicMock()
    mock_client.iter_dialogs.side_effect = [_then_refused(), _dialog_stream([])]
    pool.get_client_by_phone = AsyncMock(return_value=(mock_client, "+1234567890"))

    result = await ClientPool._fetch_dialogs_for_phone(
        pool, "+1234567890", True, "full", "full"
    )

    assert result.partial is True
    assert mock_client.iter_dialogs.call_count == 1
    cached = await db.repos.dialog_cache.list_dialogs("+1234567890")
    assert [row["channel_id"] for row in cached] == [-1001]


@pytest.mark.anyio
async def test_completed_sweep_leaves_a_fresh_snapshot(db):
    """A sweep that finishes must leave the cache readable as fresh (#1359).

    The chunk flushes run on the success path too — they accumulate long before
    anyone knows the sweep will finish. Each one ages the WHOLE phone on
    purpose, so an incomplete snapshot can never read as current. The success
    path then rewrites everything with replace_dialogs and a current timestamp.

    But the ``finally`` flush fires on the success path as well, and the tail
    left in ``pending`` (whatever did not fill the last chunk) went through
    upsert_dialogs AFTER replace_dialogs had already stamped the snapshot —
    re-ageing all of it to the epoch. A completed full sweep therefore marked
    itself stale, and the very next read re-fetched every dialog from Telegram:
    observed live as 2367 dialogs all sitting at 1970-01-01.
    """
    from tg_agent.telegram.client_pool import ClientPool
    from tg_agent.telegram.pool_dialogs import DIALOG_FETCH_UPSERT_CHUNK

    phone = "+1234567890"
    pool = _sweep_pool(db, phone)
    # More than one chunk, and deliberately NOT a multiple of the chunk size:
    # the remainder is what the finally-flush picks up.
    total = DIALOG_FETCH_UPSERT_CHUNK + 7
    dialogs = [
        _make_channel_dialog(-(1000 + i), title=f"Chan {i}", message_id=i + 1)
        for i in range(total)
    ]

    mock_client = MagicMock()
    mock_client.iter_dialogs.return_value = _dialog_stream(dialogs)
    pool.get_client_by_phone = AsyncMock(return_value=(mock_client, phone))

    result = await ClientPool._fetch_dialogs_for_phone(pool, phone, True, "full", "full")

    assert result.partial is False, "the sweep drained without interruption"
    assert len(result) == total

    cached_at = await db.repos.dialog_cache.get_cached_at(phone)
    age_sec = (datetime.now(timezone.utc) - cached_at).total_seconds()
    assert age_sec < 3600, (
        f"a completed sweep left the snapshot looking stale: cached_at={cached_at}"
    )


# ------------------------------------------------------------------
# Mutation slice #5 killer tests: _resolve_channel_once contracts
# ------------------------------------------------------------------


def _resolve_pool():
    from tg_agent.telegram.client_pool import ClientPool

    pool = MagicMock(spec=ClientPool)
    pool.release_client = AsyncMock()
    pool.remember_channel_phone = AsyncMock()
    pool.forget_channel_phone = AsyncMock()
    pool._classify_entity = MagicMock(return_value=("channel", False))
    return pool


@pytest.mark.anyio
async def test_resolve_channel_once_numeric_on_owner_confirms_gone():
    """A numeric miss on the OWNING account is a trusted gone — not a review
    sentinel and not a silent None (#mutation slice 5)."""
    from tg_agent.telegram.client_pool import ClientPool

    pool = _resolve_pool()
    pool.get_client_by_phone = AsyncMock(return_value=(MagicMock(), "+1"))
    pool.resolve_entity_with_warm = AsyncMock(side_effect=ValueError("Could not find the input entity"))

    result = await ClientPool._resolve_channel_once(
        pool, "1234567", signal_gone=True, gone_phone="+1"
    )
    assert result == {"gone": True}


@pytest.mark.anyio
async def test_resolve_channel_once_numeric_elsewhere_flags_review_not_gone():
    """The same numeric miss on an ARBITRARY account is only a cache-miss: with
    review_on_uncertain it surfaces the quarantine sentinel, and a username
    miss stays None (#mutation slice 5)."""
    from tg_agent.telegram.client_pool import ClientPool

    pool = _resolve_pool()
    pool.get_available_client = AsyncMock(return_value=(MagicMock(), "+2"))
    pool.resolve_entity_with_warm = AsyncMock(side_effect=ValueError("Could not find the input entity"))

    result = await ClientPool._resolve_channel_once(
        pool, "1234567", signal_gone=True, review_on_uncertain=True
    )
    assert result == {"review": True, "reason": "numeric_unresolved"}

    result = await ClientPool._resolve_channel_once(
        pool, "somechannel", signal_gone=True, review_on_uncertain=True
    )
    assert result is None


@pytest.mark.anyio
async def test_resolve_channel_once_review_requires_signal_gone():
    """Without signal_gone an uncertain numeric miss stays None even when
    review_on_uncertain is requested — review is a gone-check affordance
    (#mutation slice 5)."""
    from tg_agent.telegram.client_pool import ClientPool

    pool = _resolve_pool()
    pool.get_available_client = AsyncMock(return_value=(MagicMock(), "+2"))
    pool.resolve_entity_with_warm = AsyncMock(side_effect=ValueError("Could not find the input entity"))

    result = await ClientPool._resolve_channel_once(pool, "1234567", review_on_uncertain=True)
    assert result is None


@pytest.mark.anyio
async def test_resolve_channel_once_owner_unavailable_defers_to_review():
    """When the owning account is unavailable we must NOT confirm gone — the
    uncertain sentinel is returned instead (#mutation slice 5)."""
    from tg_agent.telegram.client_pool import ClientPool

    pool = _resolve_pool()
    pool.get_client_by_phone = AsyncMock(return_value=None)
    pool.get_available_client = AsyncMock()

    result = await ClientPool._resolve_channel_once(
        pool, "1234567", signal_gone=True, gone_phone="+1", review_on_uncertain=True
    )
    assert result == {"review": True, "reason": "numeric_unresolved"}
    pool.get_available_client.assert_not_awaited()


@pytest.mark.anyio
async def test_resolve_channel_once_flood_rotates_three_clients_then_raises():
    """Flood-waited resolves rotate clients at most 3 times, then the last
    HandledFloodWaitError propagates — a widened rotation budget would burn a
    fourth account (#mutation slice 5)."""
    from datetime import datetime, timezone

    from telethon_floodgate import FloodWaitInfo, HandledFloodWaitError

    from tg_agent.telegram.client_pool import ClientPool

    def _flood_error():
        info = FloodWaitInfo(
            operation="resolve_channel",
            phone="+2",
            wait_seconds=5,
            next_available_at_utc=datetime(2026, 1, 1, tzinfo=timezone.utc),
            detail="flood 5s",
        )
        return HandledFloodWaitError(info)

    pool = _resolve_pool()
    pool.get_available_client = AsyncMock(return_value=(MagicMock(), "+2"))
    pool.resolve_entity_with_warm = AsyncMock(side_effect=_flood_error())

    with pytest.raises(HandledFloodWaitError):
        await ClientPool._resolve_channel_once(pool, "somechannel")
    assert pool.resolve_entity_with_warm.await_count == 3
    assert pool.release_client.await_count == 3


@pytest.mark.anyio
async def test_resolve_channel_once_remember_phone_force_only_for_fallback():
    """The gone-check self-heal remembers the resolving account: force=True only
    when the resolver was a FALLBACK account, never for the routed owner
    (#mutation slice 5)."""
    from tg_agent.telegram.client_pool import ClientPool

    entity = MagicMock()
    entity.title = "Ch"
    entity.id = 1234567
    entity.username = None
    entity.date = datetime(2025, 6, 1, tzinfo=timezone.utc)

    # Arbitrary account resolved it → force the map update.
    pool = _resolve_pool()
    pool.get_available_client = AsyncMock(return_value=(MagicMock(), "+2"))
    pool.resolve_entity_with_warm = AsyncMock(return_value=entity)

    result = await ClientPool._resolve_channel_once(pool, "1234567", signal_gone=True)
    assert result == {
        "channel_id": 1234567,
        "title": "Ch",
        "username": None,
        "channel_type": "channel",
        "deactivate": False,
        "created_at": datetime(2025, 6, 1, tzinfo=timezone.utc),
    }
    pool.remember_channel_phone.assert_awaited_once_with(1234567, "+2", force=True)

    # The routed OWNER resolved it → no force (owner routing is already right).
    pool = _resolve_pool()
    pool.get_client_by_phone = AsyncMock(return_value=(MagicMock(), "+1"))
    pool.resolve_entity_with_warm = AsyncMock(return_value=entity)

    await ClientPool._resolve_channel_once(pool, "1234567", signal_gone=True, gone_phone="+1")
    pool.remember_channel_phone.assert_awaited_once_with(1234567, "+1", force=False)
