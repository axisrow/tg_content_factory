"""Offline publication regressions at the real Telethon sender boundary."""
import asyncio
import logging
from collections import Counter
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import AsyncMock

import pytest
from telethon import TelegramClient, errors, functions, types
from telethon.sessions import MemorySession
from telethon.tl.tlobject import TLRequest
from telethon.tl.types.channels import ChannelParticipant as ChannelParticipantAnswer
from telethon_floodgate import (
    FloodCircuitBreaker,
    FloodWaitInfo,
    HandledFloodWaitError,
    RateLimitSpec,
    ResolveRateLimiter,
    RpcDispatchAdmission,
    TelegramRateLimitedError,
    TelegramRateLimitGate,
    TelegramRpcDeferredError,
)

from tg_agent.telegram.backends import TelegramTransportSession
from tg_agent.telegram.outgoing_ceiling import OutgoingRateCeiling
from tg_agent.telegram.rpc_guard import (
    GAP_RPC_POLICY,
    describe_rpc_failure,
    diagnostic_fields,
    rpc_operation,
)

PHONE = "11111111-1111-1111-1111-111111111111"
PEER = types.InputPeerUser(42, 42)
CHANNEL = types.InputPeerChannel(channel_id=5, access_hash=5)


def _full_channel(session):
    return session.fetch_full_channel(CHANNEL)


def _full_chat(session):
    return session.fetch_full_chat(7)


def _broadcast_stats(session):
    return session.get_broadcast_stats(CHANNEL)


#: The six request classes of #2342 as the transport sends them — the class and
#: the transport call — and what the dispatch boundary must make of the request:
#: the tag it is registered under, the gate category that prices it (for a read,
#: its flood family too), and whether a FloodWait on it pauses the account (a
#: write) or that family alone (a read, #1832). This harness answers each with a
#: bare stand-in, or floods it for as long as ``make_session(floods=...)`` names;
#: no test reads an answer.
_2342 = [
    ("GetFullChannelRequest", _full_channel, "rpc_default", "default", False),
    ("GetFullChatRequest", _full_chat, "rpc_default", "default", False),
    ("GetAllDraftsRequest", lambda session: session.get_all_drafts(), "rpc_default", "default", False),
    ("GetBroadcastStatsRequest", _broadcast_stats, "rpc_default", "default", False),
    ("SaveDraftRequest", lambda session: session.save_draft(PEER, "draft text"), "rpc_send", "send", True),
    ("UnpinAllMessagesRequest", lambda session: session.unpin_message(PEER), "rpc_send", "send", True),
]
_2342_IDS = [row[0] for row in _2342]
_2342_CLASSES = frozenset(_2342_IDS)


def make_pool(*, send_cap=100, resolve_cap=2):
    return SimpleNamespace(
        _rate_limit_gate=TelegramRateLimitGate(
            category_limits={"send": RateLimitSpec(send_cap, 60, 0)},
            peer_limits={"send:user": RateLimitSpec(send_cap, 60, 0)},
        ),
        _resolve_rate_limiter=ResolveRateLimiter(max_calls=resolve_cap, jitter_sec=0),
        _outgoing_ceiling=OutgoingRateCeiling(RateLimitSpec(10000, 30)),
        _flood_breaker=FloodCircuitBreaker(),
        report_flood=AsyncMock(), report_family_flood=AsyncMock(),
        family_flood_deadline=AsyncMock(return_value=None),
        get_resolve_username_backoff_remaining_sec=lambda phone: 0,
        is_resolve_ramp_up_active=lambda phone: False,
        persist_resolve_limiter_snapshot=AsyncMock(), persist_resolve_username_backoff=AsyncMock(),
    )


def make_session(pool, *, flood=None, phone=PHONE, send_flood=0, pending_send=False, premium_flood=0,
                 participant_flood=0, floods=None):
    client = TelegramClient(MemorySession(), 1, "offline", flood_sleep_threshold=0)
    cast(Any, client.session).process_entities([types.User(id=42, access_hash=42, first_name="Known")])
    dispatched = []

    def send(request, ordered=False):
        futures = []
        for raw in request if isinstance(request, list) else [request]:
            rpc = raw
            # Only a wrapper's query is a request; CheckSearchPostsFloodRequest,
            # for one, carries the search text in `.query`.
            while isinstance(getattr(rpc, "query", None), TLRequest):
                rpc = rpc.query
            dispatched.append(rpc)
            future = asyncio.get_running_loop().create_future()
            if isinstance(rpc, functions.contacts.ResolveUsernameRequest):
                if flood:
                    future.set_exception(errors.FloodWaitError(request=rpc, capture=flood))
                    futures.append(future)
                    continue
                uid = 1000 + len(dispatched)
                user = types.User(id=uid, access_hash=uid, first_name="Mention", username=rpc.username)
                result = types.contacts.ResolvedPeer(peer=types.PeerUser(uid), chats=[], users=[user])
            elif isinstance(rpc, functions.channels.GetParticipantRequest):
                # The account's own standing in a chat (#2154); this harness floods it when asked.
                if participant_flood:
                    future.set_exception(errors.FloodWaitError(request=rpc, capture=participant_flood))
                    futures.append(future)
                    continue
                result = ChannelParticipantAnswer(
                    participant=types.ChannelParticipantSelf(user_id=999, inviter_id=999,
                                                             date=datetime.now(timezone.utc)),
                    chats=[], users=[],
                )
            elif isinstance(rpc, functions.messages.GetForumTopicsByIDRequest):
                # A forum topic looked up by its id (#2284); this harness answers none.
                result = types.messages.ForumTopics(
                    topics=[], messages=[], chats=[], users=[], pts=0, count=0
                )
            elif isinstance(rpc, (functions.channels.CheckSearchPostsFloodRequest,
                                  functions.channels.SearchPostsRequest)):
                # The premium search RPCs: this harness only ever floods them.
                assert premium_flood, type(rpc).__name__
                future.set_exception(errors.FloodWaitError(request=rpc, capture=premium_flood))
                futures.append(future)
                continue
            elif type(rpc).__name__ in _2342_CLASSES:
                # A #2342 class: flooded for as long as ``floods`` names, else answered.
                seconds = floods.get(type(rpc).__name__, 0) if floods else 0
                if seconds:
                    future.set_exception(errors.FloodWaitError(request=rpc, capture=seconds))
                    futures.append(future)
                    continue
                result = SimpleNamespace()
            elif isinstance(rpc, functions.users.GetUsersRequest):
                result = [types.User(id=999, access_hash=999, first_name="Self", is_self=True)]
            elif isinstance(rpc, (functions.messages.SendMessageRequest, functions.messages.SendMediaRequest)):
                if send_flood:
                    future.set_exception(errors.FloodWaitError(request=rpc, capture=send_flood))
                    futures.append(future)
                    continue
                if pending_send:
                    futures.append(future)
                    continue
                result = types.UpdateShortSentMessage(id=len(dispatched), pts=1, pts_count=1,
                                                     date=datetime.now(timezone.utc), out=True)
            elif isinstance(rpc, functions.messages.EditMessageRequest):
                result = types.Updates(updates=[], users=[], chats=[], date=datetime.now(timezone.utc), seq=0)
            else:
                raise AssertionError(type(rpc).__name__)
            future.set_result(result)
            futures.append(future)
        return futures if isinstance(request, list) else futures[0]

    client._sender.send = send
    session = TelegramTransportSession(client, phone=phone, pool=pool)
    return session, dispatched


async def premium_search(session, flooded):
    """One premium search RPC: the quota probe, or the search page itself."""
    if flooded == "CheckSearchPostsFloodRequest":
        await session.lookup_search_posts_flood("query")
    else:
        await session.search_posts_batch(
            "query", offset_rate=0, offset_peer=types.InputPeerEmpty(), offset_id=0, limit=1
        )


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["send", "edit", "caption"])
async def test_exhausted_resolve_budget_blocks_hidden_mentions(mode):
    pool = make_pool()
    for _ in range(2):
        assert pool._resolve_rate_limiter.try_acquire(PHONE) == 0
    session, sent = make_session(pool)
    text = " ".join(f"[x](@audituser{i})" for i in range(100))
    with pytest.raises(TelegramRateLimitedError):
        if mode == "send":
            await session.send_message(PEER, text)
        elif mode == "edit":
            await session.edit_message(PEER, 5, text)
        else:
            await session.publish_files(PEER, types.InputMediaDice("🎲"), caption=text)
    assert sent == []
    assert pool._rate_limit_gate.snapshot(PHONE)["categories"]["send"]["used"] == 0


@pytest.mark.asyncio
async def test_plain_text_does_not_resolve_unrelated_usernames():
    pool = make_pool()
    session, sent = make_session(pool)
    await session.send_message(PEER, "plain @audituser0 https://t.me/audituser1")
    assert [type(r).__name__ for r in sent] == ["SendMessageRequest"]
    assert pool._resolve_rate_limiter.used(PHONE) == 0
    assert pool._rate_limit_gate.snapshot(PHONE)["categories"]["send"]["used"] == 1


@pytest.mark.asyncio
async def test_native_conversation_uses_shared_send_budget():
    pool = make_pool(send_cap=1)
    session, sent = make_session(pool)
    assert pool._rate_limit_gate.try_acquire(PHONE, "send") == 0
    with pytest.raises(TelegramRateLimitedError):
        async with session.conversation(PEER) as conversation:
            await conversation.send_message("/newbot")
    assert sent == []


@pytest.mark.asyncio
async def test_nested_resolve_flood_reports_resolve_family():
    pool = make_pool()
    session, sent = make_session(pool, flood=3600)
    with pytest.raises(HandledFloodWaitError) as caught:
        await session.send_message(PEER, "[x](@audituser)")
    assert [type(r).__name__ for r in sent] == ["ResolveUsernameRequest"]
    pool.report_flood.assert_not_awaited()
    pool.report_family_flood.assert_awaited_once()
    assert pool.report_family_flood.await_args.args[:3] == (PHONE, 3600, "resolve")
    assert caught.value.info.rpc == "ResolveUsernameRequest"
    # #1828: a nested resolve flood is not a send failure — nothing was dispatched.
    assert caught.value.info.delivery_state == "not_sent"
    assert caught.value.info.source == "telegram"


@pytest.mark.asyncio
async def test_send_flood_is_attributed_to_sendmessage_and_stays_uncertain():
    pool = make_pool()
    session, sent = make_session(pool, send_flood=3600)
    with pytest.raises(HandledFloodWaitError) as caught:
        await session.send_message(PEER, "plain text")
    assert [type(r).__name__ for r in sent] == ["SendMessageRequest"]
    # #1828: the send-side flood names SendMessage and must stay distinct from
    # the resolve-side case — the write WAS dispatched, so delivery is uncertain.
    assert caught.value.info.rpc == "SendMessageRequest"
    assert caught.value.info.delivery_state == "uncertain"
    assert getattr(caught.value, "rpc", None) == "SendMessageRequest"
    # write-family flood: account-wide report, never the read-only family
    pool.report_flood.assert_awaited_once()
    pool.report_family_flood.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("flooded", ["CheckSearchPostsFloodRequest", "SearchPostsRequest"])
async def test_premium_search_flood_pauses_its_family_alone_on_an_owned_client(flooded):
    """A FloodWait on a premium search RPC pauses that search alone on a client
    the pool owns (#2101).

    The premium lease asks the adapter for no account-wide report
    (``report_flood_wait=False``, pool_lifecycle._acquire_from_lease), but the
    bound guard reports on its own, and telethon-floodgate 0.1.12 lists neither
    premium search RPC as read-only. So the guard scopes them itself: the
    report is the ``premium_search`` family row of #2053 — never the
    account-wide ``accounts.flood_wait_until`` — and the guard's own deadline
    is the family's too: the same client serves everything else at once.
    """
    pool = make_pool()
    session, dispatched = make_session(pool, premium_flood=3600)
    lease = session.with_flood_context(phone=PHONE, pool=pool, report_flood_wait=False)

    with pytest.raises(HandledFloodWaitError) as caught:
        await premium_search(lease, flooded)

    assert [type(r).__name__ for r in dispatched] == [flooded]
    assert caught.value.info.rpc == flooded
    pool.report_family_flood.assert_awaited_once()
    assert pool.report_family_flood.await_args.args[:3] == (PHONE, 3600, "premium_search")
    pool.report_flood.assert_not_awaited()
    # Nothing account-wide is left in the guard's memory, and no account-wide
    # window reaches the next pick.
    assert not getattr(pool, "_rpc_account_deadlines", {})
    assert not getattr(pool, "_rpc_pending_account_deadlines", {})

    await lease.fetch_me()
    assert [type(r).__name__ for r in dispatched[1:]] == ["GetUsersRequest"]


@pytest.mark.asyncio
async def test_stored_premium_search_pause_holds_the_search_rpc_alone():
    """A stored ``premium_search`` row (#2053) reaches a fresh owned guard too:
    on a client that has seen no flood itself, it defers the search RPC and
    nothing else (#2101) — the family's pause where the account's used to be.
    """
    stored = datetime.now(timezone.utc) + timedelta(hours=1)

    async def family_flood_deadline(phone, family):
        return stored if family == "premium_search" else None

    pool = make_pool()
    pool.family_flood_deadline = family_flood_deadline
    session, dispatched = make_session(pool)
    lease = session.with_flood_context(phone=PHONE, pool=pool, report_flood_wait=False)

    with pytest.raises(TelegramRpcDeferredError) as caught:
        await premium_search(lease, "SearchPostsRequest")
    assert dispatched == []
    assert caught.value.rpc == "SearchPostsRequest"
    assert caught.value.budget == "flood_backoff"
    pool.report_flood.assert_not_awaited()
    pool.report_family_flood.assert_not_awaited()

    await lease.fetch_me()
    assert [type(r).__name__ for r in dispatched] == ["GetUsersRequest"]


# --- channels.getParticipant (#2154): a registered read, flooded per family ---------------


def test_get_participant_is_a_registered_read_at_the_dispatch_boundary():
    """Without a row the boundary derives ``rpc:GetParticipantRequest`` — a warn-once line
    and, under ``strict_categories``, a refusal (#1903). Floodgate's registered tag of
    the participants read prices it; floodgate stays authoritative over the gap row."""
    from telethon_floodgate import TelegramRateLimitGate

    from tg_agent.telegram.rpc_guard import GAP_RPC_POLICY

    request = functions.channels.GetParticipantRequest(
        channel=types.InputChannel(5, 5), participant=types.InputPeerSelf()
    )

    assert GAP_RPC_POLICY.operation_for(request) == "rpc_default"
    assert TelegramRateLimitGate(strict_categories=True).category_for("rpc_default") == "default"


def test_get_forum_topics_by_id_is_a_registered_read_at_the_dispatch_boundary():
    """#2284: the export's lookup of the topic it was asked for. Without a row the
    boundary derives ``rpc:GetForumTopicsByIDRequest`` — the #1903 warn-once line,
    and a refusal under ``strict_categories``. A one-shot meta read, it takes the
    budget of its kind."""
    from telethon_floodgate import TelegramRateLimitGate

    from tg_agent.telegram.rpc_guard import GAP_RPC_POLICY

    request = functions.messages.GetForumTopicsByIDRequest(
        peer=types.InputPeerChannel(channel_id=5, access_hash=5), topics=[11]
    )

    assert GAP_RPC_POLICY.operation_for(request) == "rpc_default"
    assert TelegramRateLimitGate(strict_categories=True).category_for("rpc_default") == "default"


@pytest.mark.asyncio
async def test_fetch_forum_topic_is_one_lookup_of_that_id(caplog):
    """#2284: the transport's topic lookup is one ``messages.getForumTopicsByID``
    for that id alone, and the boundary says nothing of an unregistered RPC."""
    pool = make_pool()
    session, dispatched = make_session(pool)

    with caplog.at_level(logging.WARNING):
        await session.fetch_forum_topic(types.InputPeerChannel(channel_id=5, access_hash=5), 11)

    assert [type(r).__name__ for r in dispatched] == ["GetForumTopicsByIDRequest"]
    assert dispatched[0].topics == [11]
    assert not [r for r in caplog.records if "not registered" in r.getMessage()]


@pytest.mark.asyncio
async def test_get_participant_is_answered_with_the_account_s_own_record():
    pool = make_pool()
    session, dispatched = make_session(pool)

    answer = await session.get_participant(types.InputPeerChannel(channel_id=5, access_hash=5))

    assert [type(r).__name__ for r in dispatched] == ["GetParticipantRequest"]
    assert isinstance(answer.participant, types.ChannelParticipantSelf)
    assert pool._rate_limit_gate.snapshot(PHONE)["categories"]["default"]["used"] == 1


@pytest.mark.asyncio
async def test_a_flood_on_get_participant_pauses_its_family_and_leaves_the_account_writable(caplog):
    """A read's FloodWait is recorded per family (#1832). The installed floodgate lists
    neither GetParticipantRequest as read-only nor as a registered RPC (the #2101 case of
    the premium search RPCs), so this guard scopes it itself: never the account-wide
    pause — the next send leaves at once — and no "not registered" line."""
    pool = make_pool()
    session, dispatched = make_session(pool, participant_flood=3600)

    with caplog.at_level(logging.WARNING):
        with pytest.raises(HandledFloodWaitError) as caught:
            await session.get_participant(types.InputPeerChannel(channel_id=5, access_hash=5))

    assert [type(r).__name__ for r in dispatched] == ["GetParticipantRequest"]
    assert caught.value.info.rpc == "GetParticipantRequest"
    pool.report_family_flood.assert_awaited_once()
    assert pool.report_family_flood.await_args.args[:3] == (PHONE, 3600, "default")
    pool.report_flood.assert_not_awaited()
    assert not getattr(pool, "_rpc_account_deadlines", {})
    assert not [r for r in caplog.records if "not registered" in r.getMessage()]

    await session.send_message(PEER, "plain text")
    assert [type(r).__name__ for r in dispatched[1:]] == ["SendMessageRequest"]
    pool.report_flood.assert_not_awaited()


# --- the #2342 request classes: registered reads and writes -------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize(("name", "call", "tag", "category"), [row[:4] for row in _2342], ids=_2342_IDS)
async def test_2342_request_leaves_under_its_registered_category(caplog, name, call, tag, category):
    """#2342: ``channel add``/``refresh-meta``/``probe``/a live search, ``dialogs draft-list``,
    ``broadcast-stats``, ``draft-save`` and ``unpin-message`` without a message id each
    logged "not registered in _OPERATION_CATEGORIES" and ran under the permissive default.
    The boundary now tags what left by its row — a read where floodgate prices its meta
    reads, a draft save or an unpin-all where their registered siblings and the access
    layer price them — and says nothing."""
    pool = make_pool()
    session, dispatched = make_session(pool)

    with caplog.at_level(logging.WARNING):
        await call(session)

    assert [type(r).__name__ for r in dispatched] == [name]
    operation = GAP_RPC_POLICY.operation_for(dispatched[0])
    assert operation == tag
    assert TelegramRateLimitGate(strict_categories=True).category_for(operation) == category
    assert pool._rate_limit_gate.snapshot(PHONE)["categories"][category]["used"] == 1
    assert not [r for r in caplog.records if "not registered" in r.getMessage()]


@pytest.mark.asyncio
@pytest.mark.parametrize(("name", "call", "category", "account_wide"),
                         [(row[0], row[1], row[3], row[4]) for row in _2342], ids=_2342_IDS)
async def test_a_flood_on_a_2342_request_pauses_what_its_kind_says(name, call, category, account_wide):
    """A read's FloodWait is recorded per family and leaves the account writable (#1832);
    a write's is the account-wide report. The four reads share the ``default`` family —
    GetBroadcastStatsRequest is not listed as read-only by the installed floodgate, so the
    guard scopes it itself, as it does GetParticipantRequest — and a draft save or an
    unpin-all is booked against the account like any other mutating RPC."""
    pool = make_pool()
    session, dispatched = make_session(pool, floods={name: 3600})

    with pytest.raises(HandledFloodWaitError) as caught:
        await call(session)

    assert [type(r).__name__ for r in dispatched] == [name]
    assert caught.value.info.rpc == name
    if account_wide:
        pool.report_flood.assert_awaited_once()
        pool.report_family_flood.assert_not_awaited()
        return
    pool.report_family_flood.assert_awaited_once()
    assert pool.report_family_flood.await_args.args[:3] == (PHONE, 3600, category)
    pool.report_flood.assert_not_awaited()
    assert not getattr(pool, "_rpc_account_deadlines", {})

    await session.send_message(PEER, "plain text")
    assert [type(r).__name__ for r in dispatched[1:]] == ["SendMessageRequest"]
    pool.report_flood.assert_not_awaited()


@pytest.mark.asyncio
async def test_local_refusal_names_the_rpc_and_stays_local():
    pool = make_pool()
    for _ in range(2):
        assert pool._resolve_rate_limiter.try_acquire(PHONE) == 0
    session, sent = make_session(pool)
    with pytest.raises(TelegramRpcDeferredError) as caught:
        await session.send_message(PEER, "[x](@audituser)")
    assert sent == []
    exc = caught.value
    assert exc.rpc == "ResolveUsernameRequest"
    assert exc.source == "local"
    assert exc.rpc_dispatched is False
    fields = diagnostic_fields(exc)
    assert fields["outer_operation"] == "telegram_send_message"
    assert fields["rpc"] == "ResolveUsernameRequest"
    assert fields["source"] == "local"
    assert fields["delivery_state"] == "not_sent"
    text = describe_rpc_failure(exc)
    assert "local throttling by resolve_username" in text
    assert "rpc=ResolveUsernameRequest" in text
    assert "operation=telegram_send_message" in text
    assert "not dispatched" in text
    assert "retry in" in text


@pytest.mark.asyncio
async def test_timeout_after_a_dispatched_send_stays_delivery_uncertain():
    pool = make_pool()
    session, sent = make_session(pool, pending_send=True)
    with pytest.raises(asyncio.TimeoutError) as caught:
        await asyncio.wait_for(session.send_message(PEER, "hello"), timeout=0.05)
    assert [type(r).__name__ for r in sent] == ["SendMessageRequest"]
    # #1828: the timeout may have left the request in flight — the stamp via
    # wait_for's cause must read "uncertain", never a safe-retry signal.
    fields = diagnostic_fields(caught.value)
    assert fields["rpc"] == "SendMessageRequest"
    assert fields["delivery_state"] == "uncertain"
    assert fields["outer_operation"] == "telegram_send_message"
    # #2117: an outcome nobody knows keeps that verdict in the line too.
    assert describe_rpc_failure(caught.value) == (
        "TimeoutError, rpc=SendMessageRequest, operation=telegram_send_message, delivery uncertain"
    )


@pytest.mark.parametrize(
    ("tracked", "in_flight", "verdict"),
    [(False, 0, "not dispatched"), (True, 0, "not dispatched"), (True, 1, "delivery uncertain")],
    ids=["untracked", "tracked", "a-write-still-in-flight"],
)
def test_a_local_refusal_is_not_dispatched_unless_a_write_is_still_in_flight(tracked, in_flight, verdict):
    """#2117: a local refusal sends nothing, whichever guard issued it — the one of
    this process or the session owner's. An operation no guard here accounts for
    has no verdict of its own, so the refusal is the verdict; a write this
    process's guard still has in flight keeps the operation uncertain."""
    with pytest.raises(TelegramRpcDeferredError) as caught:
        with rpc_operation("telegram_send_message") as current:
            current.tracked, current.writes = tracked, in_flight
            raise TelegramRpcDeferredError(PHONE, "rpc_send", 3127.0, "SendMessageRequest")
    assert describe_rpc_failure(caught.value) == (
        f"local throttling by gate, rpc=SendMessageRequest, operation=telegram_send_message, "
        f"{verdict}; retry in 3127s"
    )


@pytest.mark.parametrize(
    "refusal",
    [
        TelegramRpcDeferredError(PHONE, "rpc_send", 600.0, "SendMessageRequest", budget="gate"),
        TelegramRateLimitedError(PHONE, "flood_wait", 600.0),
    ],
    ids=["gate-refusal", "flood-pre-check"],
)
def test_a_refusal_the_owner_answers_a_dispatched_request_with_is_not_a_write(refusal):
    """#2117: a relayed client's guard hands a request to the session owner and counts
    it as a write; the owner's guard may then refuse it before sending. The counted
    write never left, so the operation stays "not sent"."""
    session, sent = make_session(make_pool())
    guard = session.raw_client._tg_owned_rpc_guard
    with pytest.raises(TelegramRateLimitedError) as caught:
        with rpc_operation("telegram_send_message") as current:
            current.tracked, current.writes = True, 1  # handed to the owner
            guard._result(RpcDispatchAdmission(PHONE, "SendMessageRequest", "rpc_send", "send", None), refusal)
            raise refusal
    assert "operation=telegram_send_message, not dispatched; retry in 600s" in describe_rpc_failure(caught.value)
    assert sent == []


@pytest.mark.asyncio
async def test_describe_rpc_failure_formats_curated_lines_only():
    info = FloodWaitInfo(
        operation="telegram_send_message", phone=PHONE, wait_seconds=3600,
        next_available_at_utc=datetime.now(timezone.utc), detail="Flood wait 3600s",
        rpc="ResolveUsernameRequest", source="telegram", delivery_state="not_sent",
    )
    text = describe_rpc_failure(HandledFloodWaitError(info))
    assert "Telegram FloodWait" in text
    assert "rpc=ResolveUsernameRequest" in text
    assert "not dispatched" in text
    assert "retry in 3600s" in text
    # old receipt without metadata stays readable and leaks no exception text
    plain = describe_rpc_failure(ValueError("secret body @user"))
    assert plain == "ValueError"
    assert "secret" not in plain


def test_a_server_auth_flood_is_not_reported_as_a_local_guard_refusal():
    """#2271: the backend's translation of the saved-session probe's server
    FloodWait keeps the Telegram source and the RPC, so the receipt names
    Telegram's wait — never a local flood-guard refusal. A refusal without the
    telegram source keeps the local wording."""
    server = TelegramRateLimitedError(PHONE, "auth", 17.0)
    cast(Any, server).rpc = "GetStateRequest"
    cast(Any, server).source = "telegram"
    assert describe_rpc_failure(server) == (
        "Telegram FloodWait, rpc=GetStateRequest; retry in 17s"
    )
    local = TelegramRateLimitedError(PHONE, "auth", 17.0)
    assert "refused by the local flood guard" in describe_rpc_failure(local)


def test_the_chained_backend_refusal_reads_the_source_off_itself():
    """#2271 review: the direct CLI path renders the refusal outside any
    rpc_operation context, and its FloodWaitError cause chains exactly as the
    backend raises it — diagnostic_fields recurses into the cause and returns
    empty fields, so the telegram source must be read off the refusal itself,
    like the rpc fallback already does."""
    from telethon.errors import FloodWaitError
    from telethon.tl.functions.updates import GetStateRequest

    cause = FloodWaitError(request=GetStateRequest(), capture=17)
    refusal = TelegramRateLimitedError(PHONE, "auth", 17.0)
    cast(Any, refusal).rpc = "GetStateRequest"
    cast(Any, refusal).source = "telegram"
    with pytest.raises(TelegramRateLimitedError):
        try:
            raise cause
        except FloodWaitError as exc:
            raise refusal from exc
    # The cause recursion yields nothing: the refusal's own attrs are the only
    # evidence, and the receipt must not fall back to the local wording.
    assert diagnostic_fields(refusal) == {}
    assert describe_rpc_failure(refusal) == (
        "Telegram FloodWait, rpc=GetStateRequest; retry in 17s"
    )


@pytest.mark.asyncio
async def test_two_clients_share_resolve_budget_and_warm_cache_is_free():
    pool = make_pool(resolve_cap=1)
    first, sent1 = make_session(pool)
    second, sent2 = make_session(pool)
    await first.send_message(PEER, "[x](@audituser)")
    await first.send_message(PEER, "[x](@audituser)")
    with pytest.raises(TelegramRateLimitedError):
        await second.send_message(PEER, "[x](@otheruser)")
    assert Counter(type(r).__name__ for r in sent1) == {"ResolveUsernameRequest": 1, "SendMessageRequest": 2}
    assert sent2 == []
    assert pool._resolve_rate_limiter.used(PHONE) == 1


@pytest.mark.asyncio
async def test_cold_mentions_stop_at_remaining_budget_and_spend_only_actual_rpcs():
    pool = make_pool()
    session, sent = make_session(pool)
    with pytest.raises(TelegramRateLimitedError):
        await session.send_message(PEER, " ".join(f"[x](@audituser{i})" for i in range(100)))
    assert [type(r).__name__ for r in sent] == ["ResolveUsernameRequest"] * 2
    assert pool._resolve_rate_limiter.used(PHONE) == 2
    assert pool._outgoing_ceiling._limiter.used("process") == 2
    assert pool._rate_limit_gate.snapshot(PHONE)["categories"]["send"]["used"] == 0


@pytest.mark.asyncio
async def test_rebinding_keeps_guard_and_budget_and_independent_accounts_stay_independent():
    from tg_agent.telegram.rpc_guard import bind_rpc_guard

    pool = make_pool(resolve_cap=1)
    first, sent1 = make_session(pool)
    second, sent2 = make_session(pool, phone="other-account")
    handle = first.raw_client._tg_owned_rpc_guard.handle
    for _ in range(3):
        bind_rpc_guard(first.raw_client, pool, PHONE)
    await first.send_message(PEER, "[x](@audituser)")
    await second.send_message(PEER, "[x](@audituser)")
    assert first.raw_client._tg_owned_rpc_guard.handle is handle
    assert len(sent1) == len(sent2) == 2
    assert pool._resolve_rate_limiter.used(PHONE) == pool._resolve_rate_limiter.used("other-account") == 1


@pytest.mark.asyncio
async def test_owned_custom_client_cannot_silently_bypass_native_dispatch_contract():
    class CustomClient(TelegramClient):
        async def __call__(self, request, ordered=False, flood_sleep_threshold=None):
            return None

    pool = make_pool()
    pool._require_rpc_guard = True
    with pytest.raises(ValueError, match="native dispatch contract"):
        TelegramTransportSession(CustomClient(MemorySession(), 1, "offline"), phone=PHONE, pool=pool)


@pytest.mark.asyncio
async def test_botfather_happy_flow_paces_short_peer_limits_without_replaying(monkeypatch):
    from telethon.tl.custom.conversation import Conversation

    from tg_shared import botfather

    clock = [100.0]
    pool = make_pool()
    pool._rate_limit_gate = TelegramRateLimitGate(time_func=lambda: clock[0])
    session, sent = make_session(pool)
    session.raw_client.session.process_entities([
        types.User(id=777, access_hash=777, first_name="BotFather", username="botfather", bot=True),
    ])
    waits = []

    async def advance(seconds):
        waits.append(seconds)
        clock[0] += seconds + 0.001

    session.raw_client._tg_owned_rpc_guard.handle._sleep = advance
    token = "1234567890:" + "A" * 40
    monkeypatch.setattr(Conversation, "get_response", AsyncMock(side_effect=[
        SimpleNamespace(text="Choose a display name"),
        SimpleNamespace(text="Choose a username"),
        SimpleNamespace(text=token),
    ]))
    assert await botfather.create_bot(cast(Any, session), "Audit Name", "audit_test_bot") == token
    assert [type(r).__name__ for r in sent] == ["SendMessageRequest"] * 3
    assert [cast(Any, r).message for r in sent] == ["/newbot", "Audit Name", "audit_test_bot"]
    assert len(waits) == 2 and all(0 < seconds <= 5 for seconds in waits)
    assert cast(dict[str, Any], pool._rate_limit_gate.snapshot(PHONE))["categories"]["send"]["used"] == 3
