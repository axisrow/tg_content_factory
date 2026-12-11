from __future__ import annotations

import asyncio
import logging
from datetime import datetime, timezone
from functools import partial
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from telethon import TelegramClient as _RealTelegramClient
from telethon import functions, types
from telethon.crypto import AuthKey
from telethon.errors import (
    AuthKeyDuplicatedError,
    AuthKeyUnregisteredError,
    FloodWaitError,
    SessionPasswordNeededError,
    UnauthorizedError,
)
from telethon.sessions import StringSession
from telethon.tl.functions.updates import GetStateRequest

from tg_shared.auth import (
    TelegramAuth,
    TwoFactorRequiredError,
    _describe_code_type,
    _describe_next_type,
    connect_with_auth_key_retry,
)
from tg_shared.sessions import FreshEntityStringSession

pytestmark = pytest.mark.native_backend_allowed


def _fake_client(probe):
    """A stand-in for the fresh client whose authorization check is strict.

    ``create_client_from_session`` probes ``updates.GetState`` on the client
    itself (#2238), so the double must be callable and forward the request.
    """
    client = MagicMock()
    client.side_effect = probe
    client.disconnect = AsyncMock()
    return client


@pytest.mark.anyio
async def test_saved_session_preparer_runs_before_connection_and_authorization():
    auth = TelegramAuth(api_id=123, api_hash="offline")
    phases = []

    async def probe(request):
        assert isinstance(request, GetStateRequest)
        assert phases == ["guard", "connect"]
        phases.append("authorize")
        return SimpleNamespace()

    client = _fake_client(probe)

    def prepare(actual):
        assert actual is client
        phases.append("guard")

    async def connect(actual, *, phone: str = ""):
        assert actual is client
        assert phases == ["guard"]
        phases.append("connect")

    with patch("tg_shared.auth.TelegramClient", return_value=client), patch(
        # #1843: saved pool clients use FreshEntityStringSession (one current
        # row per peer/username), not the plain StringSession.
        "tg_shared.auth.FreshEntityStringSession", return_value=object()
    ), patch("tg_shared.auth.connect_with_auth_key_retry", side_effect=connect):
        result = await auth.create_client_from_session("offline", before_connect=prepare)
    assert result is client
    assert phases == ["guard", "connect", "authorize"]


@pytest.mark.anyio
@pytest.mark.parametrize("failure", ["prepare", "connect", "authorization", "cancel"])
async def test_saved_session_failure_disconnects_the_partial_client(failure):
    auth = TelegramAuth(api_id=123, api_hash="offline")

    async def probe(request):
        if failure == "authorization":
            raise UnauthorizedError(request=request, message="AUTH_KEY_UNREGISTERED")
        return SimpleNamespace()

    client = _fake_client(probe)

    def prepare(actual):
        if failure == "prepare":
            raise ValueError("preparation refused")

    error = (OSError("offline connect failed") if failure == "connect"
             else asyncio.CancelledError() if failure == "cancel" else None)
    connect = AsyncMock(side_effect=error)
    with patch("tg_shared.auth.TelegramClient", return_value=client), patch(
        # #1843: saved pool clients use FreshEntityStringSession, not the
        # plain StringSession.
        "tg_shared.auth.FreshEntityStringSession", return_value=object()
    ), patch("tg_shared.auth.connect_with_auth_key_retry", connect):
        with pytest.raises((ValueError, OSError, ConnectionError, asyncio.CancelledError)):
            await auth.create_client_from_session("offline", before_connect=prepare)
    client.disconnect.assert_awaited_once()
    if failure == "prepare":
        connect.assert_not_awaited()


@pytest.mark.anyio
async def test_saved_session_authorization_floodwait_propagates_as_a_wait():
    """#2238: a FloodWait on the saved-session probe propagates, never becomes
    an invalid-session verdict.

    Telethon's ``is_user_authorized`` swallowed every RPCError into a cached
    ``False``, so a throttled probe surfaced as ``Session is no longer valid``.
    The strict probe lets the FloodWait through — a wait with a deadline the
    caller (the backend) translates into its own refusal."""
    auth = TelegramAuth(api_id=123, api_hash="offline")

    async def probe(request):
        raise FloodWaitError(request=request, capture=120)

    client = _fake_client(probe)
    with patch("tg_shared.auth.TelegramClient", return_value=client), patch(
        "tg_shared.auth.FreshEntityStringSession", return_value=object()
    ), patch("tg_shared.auth.connect_with_auth_key_retry", AsyncMock()):
        with pytest.raises(FloodWaitError) as excinfo:
            await auth.create_client_from_session("offline")
    assert excinfo.value.seconds == 120
    assert not isinstance(excinfo.value, ConnectionError)
    client.disconnect.assert_awaited_once()


@pytest.mark.anyio
@pytest.mark.parametrize(
    "probe_error",
    [
        UnauthorizedError(request=None, message="AUTH_KEY_UNREGISTERED"),
        ConnectionError("transport dropped mid-probe"),
    ],
    ids=["unauthorized", "other_rpc_and_transport"],
)
async def test_saved_session_probe_verdicts_are_kept_separate(probe_error):
    """Invalid/revoked authorization keeps the invalid-session diagnostic; a
    probe refused for any other reason propagates instead of becoming one."""
    auth = TelegramAuth(api_id=123, api_hash="offline")

    async def probe(request):
        raise probe_error

    client = _fake_client(probe)
    with patch("tg_shared.auth.TelegramClient", return_value=client), patch(
        "tg_shared.auth.FreshEntityStringSession", return_value=object()
    ), patch("tg_shared.auth.connect_with_auth_key_retry", AsyncMock()):
        if isinstance(probe_error, UnauthorizedError):
            with pytest.raises(ConnectionError, match="Session is no longer valid"):
                await auth.create_client_from_session("offline")
        else:
            with pytest.raises(type(probe_error)) as excinfo:
                await auth.create_client_from_session("offline")
            assert excinfo.value is probe_error
    client.disconnect.assert_awaited_once()


# ------------------------------------------------------------------
# #2274: Telethon's own startup already authenticated the session
# ------------------------------------------------------------------

_SELF = [types.User(id=900000001, bot=False, access_hash=7)]


def _synthetic_session_string() -> str:
    """A structurally valid StringSession: a made-up key and a documentation address."""
    session = StringSession()
    session.set_dc(2, "203.0.113.1", 443)
    session.auth_key = AuthKey(b"\x01" * 256)
    return session.save()


def _authenticated_startup_answers() -> dict:
    """What Telegram answers Telethon's own startup for a valid saved session:
    ``users.getUsers`` (``get_me``), then ``updates.getState`` and
    ``updates.getDifference`` (``_on_login``). The state is dated now, so the
    client's update loop has no deadline to act on during a test."""
    now = datetime.now(timezone.utc)
    state = types.updates.State(pts=5, qts=5, date=now, seq=5, unread_count=0)
    return {
        functions.users.GetUsersRequest: _SELF,
        functions.updates.GetStateRequest: state,
        functions.updates.GetDifferenceRequest: types.updates.Difference(
            new_messages=[],
            new_encrypted_messages=[],
            other_updates=[],
            chats=[],
            users=[],
            state=state,
        ),
    }


class _FakeSender:
    """``MTProtoSender`` under a real client, no network: every request
    Telethon dispatches is recorded by name and answered from ``answers`` by
    request class — a callable is called, and an exception (a stored one or a
    callable's) is raised. A class missing from the table answers ``None``."""

    def __init__(self, answers: dict) -> None:
        self.answers = answers
        self.dispatched: list[str] = []
        self.auth_key: AuthKey | None = None
        self.connected = False

    async def connect(self, connection) -> bool:
        self.connected = True
        self.disconnected = asyncio.get_running_loop().create_future()
        return True

    async def send(self, request, ordered=False):
        while hasattr(request, "query"):  # InvokeWithLayer(InitConnection(…))
            request = request.query
        self.dispatched.append(type(request).__name__)
        answer = self.answers.get(type(request))
        if callable(answer):
            answer = answer()
        if isinstance(answer, Exception):
            raise answer
        return answer

    def is_connected(self) -> bool:
        return self.connected

    async def disconnect(self) -> None:
        self.connected = False


def _offline_telegram_client(sender: _FakeSender):
    """A stand-in for the ``TelegramClient`` name the funnel builds: the real
    class with its sender swapped for ``sender`` before anything connects."""

    def build(*args, **kwargs):
        client = _RealTelegramClient(*args, **kwargs)
        client._sender = sender
        sender.auth_key = args[0].auth_key  # what connect() saves into the session
        return client

    return build


@pytest.mark.anyio
async def test_saved_session_connect_reuses_the_authorization_telethon_startup_confirmed():
    """#2274: an ordinary reconnect. Telethon's own ``connect()`` already
    proves the key — ``get_me``, then ``GetState`` and ``GetDifference`` from
    ``_on_login`` — and the strict probe used to ask ``GetState`` once more
    after that on every cold connect. The finished startup is the verdict now:
    nothing follows it on the wire."""
    sender = _FakeSender(_authenticated_startup_answers())
    with patch("tg_shared.auth.TelegramClient", _offline_telegram_client(sender)):
        client = await TelegramAuth(12345, "offline").create_client_from_session(
            _synthetic_session_string()
        )
    try:
        assert sender.dispatched == [
            "GetConfigRequest",  # initConnection; the key is not needed yet
            "GetUsersRequest",
            "GetStateRequest",
            "GetDifferenceRequest",
        ]
    finally:
        await client.disconnect()


@pytest.mark.anyio
async def test_saved_session_connect_probes_where_telethon_startup_confirmed_nothing():
    """#2274: a revoked session is no evidence. Telethon's startup asks
    ``get_me``, has the 401 for it and moves on without ``_on_login``; the
    strict probe (#2238) runs for it as before and keeps its verdict — the
    invalid-session one here."""
    unauthorized = AuthKeyUnregisteredError(None)
    sender = _FakeSender(
        {
            functions.users.GetUsersRequest: unauthorized,
            functions.updates.GetStateRequest: unauthorized,
        }
    )
    with patch("tg_shared.auth.TelegramClient", _offline_telegram_client(sender)):
        with pytest.raises(ConnectionError, match="Session is no longer valid"):
            await TelegramAuth(12345, "offline").create_client_from_session(
                _synthetic_session_string()
            )
    assert sender.dispatched == ["GetConfigRequest", "GetUsersRequest", "GetStateRequest"]
    assert not sender.connected


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("refusal", "verdict"),
    [
        (AuthKeyUnregisteredError(None), "invalid"),
        (FloodWaitError(None, capture=120), "flood_wait"),
    ],
    ids=["unauthorized", "flood_wait"],
)
async def test_saved_session_connect_probes_a_client_telethon_marked_earlier(refusal, verdict):
    """#2274: the flag Telethon keeps is no evidence on its own. A client that
    was authorized before this connect skips the whole startup path on a
    reconnect (its update state is still loaded) and proved nothing on the new
    connection: the probe still runs there, and its verdicts are the #2238
    ones — the invalid-session diagnostic for the 401 family, a FloodWait
    that propagates with its deadline."""
    sender = _FakeSender(_authenticated_startup_answers())
    auth = TelegramAuth(12345, "offline")
    with patch("tg_shared.auth.TelegramClient", _offline_telegram_client(sender)):
        client = await auth.create_client_from_session(_synthetic_session_string())
    try:
        await client.disconnect()
        sender.dispatched.clear()
        sender.answers[functions.updates.GetStateRequest] = refusal
        if verdict == "invalid":
            assert not await auth.connect_and_authorize_saved_session(client)
        else:
            with pytest.raises(FloodWaitError) as excinfo:
                await auth.connect_and_authorize_saved_session(client)
            assert excinfo.value.seconds == 120
        assert sender.dispatched == ["GetConfigRequest", "GetStateRequest"]
    finally:
        await client.disconnect()
    assert not sender.connected


@pytest.mark.anyio
async def test_saved_session_connect_probes_after_a_startup_cut_short(monkeypatch):
    """#2274: ``_on_login`` raises Telethon's flag before its own requests and
    loads the update state after them. One cut short by an
    AuthKeyDuplicatedError (#1548) leaves the flag up with nothing loaded, and
    the retry's refused ``get_me`` confirms no more: that is no evidence
    either, the probe decides."""
    unauthorized = AuthKeyUnregisteredError(None)
    state = types.updates.State(
        pts=5, qts=5, date=datetime.now(timezone.utc), seq=5, unread_count=0
    )
    sender = _FakeSender(
        {
            functions.users.GetUsersRequest: partial(next, iter([_SELF, unauthorized])),
            functions.updates.GetStateRequest: partial(next, iter([state, unauthorized])),
            functions.updates.GetDifferenceRequest: AuthKeyDuplicatedError(None),
        }
    )
    monkeypatch.setattr(  # the retry waits its initial delay between the attempts
        "tg_shared.auth.connect_with_auth_key_retry",
        partial(connect_with_auth_key_retry, initial_delay=0, max_delay=0),
    )
    client = None
    try:
        with patch("tg_shared.auth.TelegramClient", _offline_telegram_client(sender)):
            with pytest.raises(ConnectionError, match="Session is no longer valid"):
                client = await TelegramAuth(12345, "offline").create_client_from_session(
                    _synthetic_session_string()
                )
        assert sender.dispatched == [
            "GetConfigRequest",
            "GetUsersRequest",
            "GetStateRequest",
            "GetDifferenceRequest",
            "GetConfigRequest",
            "GetUsersRequest",
            "GetStateRequest",
        ]
    finally:
        if client is not None:
            await client.disconnect()
    assert not sender.connected


@pytest.mark.anyio
async def test_saved_session_connect_probes_a_client_built_to_catch_up():
    """#2274: a client built with ``catch_up=True`` on a session that already
    keeps an update state loads it from the store and never runs
    ``get_me``/``_on_login``: the state is there, and Telegram was asked
    nothing that needs the key. The flag alone tells the two apart — the
    probe runs."""
    unauthorized = AuthKeyUnregisteredError(None)
    sender = _FakeSender(_authenticated_startup_answers())
    session = FreshEntityStringSession(_synthetic_session_string())
    # What connect() loads instead of logging in, and what the probe then gets.
    session.set_update_state(0, sender.answers[functions.updates.GetStateRequest])
    sender.answers[functions.updates.GetStateRequest] = unauthorized
    client = _offline_telegram_client(sender)(session, 12345, "offline", catch_up=True)
    try:
        assert not await TelegramAuth(12345, "offline").connect_and_authorize_saved_session(client)
        assert sender.dispatched == ["GetConfigRequest", "GetStateRequest"]
    finally:
        await client.disconnect()
    assert not sender.connected


class FakeSentCodeTypeApp:
    pass


class FakeSentCodeTypeSms:
    pass


class FakeCodeTypeSms:
    pass


class FakeCodeTypeCall:
    pass


_PROXY_DICT = {"proxy_type": "socks5", "addr": "h", "port": 1080, "rdns": True}


class TestDescribeCodeType:
    def test_app(self):
        with patch("tg_shared.auth.SentCodeTypeApp", FakeSentCodeTypeApp):
            assert _describe_code_type(FakeSentCodeTypeApp()) == "приложение Telegram"

    def test_sms(self):
        with patch("tg_shared.auth.SentCodeTypeSms", FakeSentCodeTypeSms):
            assert _describe_code_type(FakeSentCodeTypeSms()) == "SMS"

    def test_fallback(self):
        assert _describe_code_type("unknown") == "Telegram"


class TestDescribeNextType:
    def test_none(self):
        assert _describe_next_type(None) is None

    def test_sms(self):
        with patch("tg_shared.auth.CodeTypeSms", FakeCodeTypeSms):
            assert _describe_next_type(FakeCodeTypeSms()) == "SMS"

    def test_call(self):
        with patch("tg_shared.auth.CodeTypeCall", FakeCodeTypeCall):
            assert _describe_next_type(FakeCodeTypeCall()) == "звонок"

    def test_unknown(self):
        assert _describe_next_type("something") is None


class TestSendCode:
    @pytest.mark.anyio
    async def test_send_code_returns_dict(self):
        auth = TelegramAuth(api_id=123, api_hash="abc")
        fake_type = FakeSentCodeTypeApp()
        fake_next = FakeCodeTypeSms()
        fake_result = SimpleNamespace(
            phone_code_hash="hash123",
            type=fake_type,
            next_type=fake_next,
            timeout=60,
        )
        mock_client = MagicMock()
        mock_client.connect = AsyncMock()
        mock_client.disconnect = AsyncMock()
        mock_client.session = SimpleNamespace(save=lambda: "session_str_123")
        mock_client.send_code_request = AsyncMock(return_value=fake_result)

        with (
            patch("tg_shared.auth.TelegramClient", return_value=mock_client),
            patch("tg_shared.auth.SentCodeTypeApp", FakeSentCodeTypeApp),
            patch("tg_shared.auth.CodeTypeSms", FakeCodeTypeSms),
        ):
            info = await auth.send_code("+1234567890")

        assert isinstance(info, dict)
        assert info["phone_code_hash"] == "hash123"
        assert info["code_type"] == "приложение Telegram"
        assert info["next_type"] == "SMS"
        assert info["timeout"] == 60
        assert "+1234567890" in auth._pending

    @pytest.mark.anyio
    async def test_send_code_disconnects_previous_pending_client(self):
        auth = TelegramAuth(api_id=123, api_hash="abc")
        old_client = MagicMock()
        old_client.disconnect = AsyncMock()
        auth._pending["+1234567890"] = (old_client, "old_hash")

        fake_result = SimpleNamespace(
            phone_code_hash="hash123",
            type=FakeSentCodeTypeApp(),
            next_type=None,
            timeout=60,
        )
        new_client = MagicMock()
        new_client.connect = AsyncMock()
        new_client.disconnect = AsyncMock()
        new_client.session = SimpleNamespace(save=lambda: "session_str_456")
        new_client.send_code_request = AsyncMock(return_value=fake_result)

        with (
            patch("tg_shared.auth.TelegramClient", return_value=new_client),
            patch("tg_shared.auth.SentCodeTypeApp", FakeSentCodeTypeApp),
        ):
            await auth.send_code("+1234567890")

        old_client.disconnect.assert_awaited_once()
        assert auth._pending["+1234567890"][0] is new_client

    @pytest.mark.parametrize(
        ("auth_kwargs", "expected_proxy"),
        [({"proxy": _PROXY_DICT}, _PROXY_DICT), ({}, None)],
    )
    @pytest.mark.anyio
    async def test_send_code_passes_proxy_to_telethon(self, auth_kwargs, expected_proxy):
        auth = TelegramAuth(api_id=123, api_hash="abc", **auth_kwargs)
        mock_client = MagicMock()
        mock_client.connect = AsyncMock()
        mock_client.disconnect = AsyncMock()
        mock_client.session = SimpleNamespace(save=lambda: "session_str")
        mock_client.send_code_request = AsyncMock(
            return_value=SimpleNamespace(
                phone_code_hash="hash1",
                type=FakeSentCodeTypeApp(),
                next_type=None,
                timeout=60,
            )
        )

        with (
            patch("tg_shared.auth.TelegramClient", return_value=mock_client) as fake_tc,
            patch("tg_shared.auth.SentCodeTypeApp", FakeSentCodeTypeApp),
        ):
            await auth.send_code("+1234567890")

        assert fake_tc.call_args.kwargs["proxy"] == expected_proxy


class TestResendCode:
    @pytest.mark.anyio
    async def test_resend_code_no_pending(self):
        auth = TelegramAuth(api_id=123, api_hash="abc")
        with pytest.raises(ValueError, match="No pending auth"):
            await auth.resend_code("+1234567890")

    @pytest.mark.anyio
    async def test_resend_code_calls_resend_request(self):
        auth = TelegramAuth(api_id=123, api_hash="abc")
        mock_client = AsyncMock()
        mock_client.session = SimpleNamespace(save=lambda: "session_str_resend")
        auth._pending["+1234567890"] = (mock_client, "old_hash")

        fake_type = FakeSentCodeTypeSms()
        fake_result = SimpleNamespace(
            phone_code_hash="new_hash",
            type=fake_type,
            next_type=None,
            timeout=120,
        )
        mock_client.return_value = fake_result

        with (patch("tg_shared.auth.SentCodeTypeSms", FakeSentCodeTypeSms),):
            info = await auth.resend_code("+1234567890")

        assert info["phone_code_hash"] == "new_hash"
        assert info["session_str"] == "session_str_resend"
        assert info["code_type"] == "SMS"
        assert info["next_type"] is None
        assert info["timeout"] == 120
        # Verify hash was updated
        _, stored_hash = auth._pending["+1234567890"]
        assert stored_hash == "new_hash"
        # Verify ResendCodeRequest was called
        mock_client.assert_called_once()


class TestVerifyCode:
    @pytest.mark.anyio
    async def test_verify_code_disconnects_temporary_client(self):
        auth = TelegramAuth(api_id=123, api_hash="abc")
        mock_client = AsyncMock()
        mock_client.session = SimpleNamespace(save=lambda: "session123")
        auth._pending["+1234567890"] = (mock_client, "hash123")

        session = await auth.verify_code("+1234567890", "11111", "hash123")

        assert session == "session123"
        mock_client.sign_in.assert_awaited_once_with(
            "+1234567890", "11111", phone_code_hash="hash123"
        )
        mock_client.disconnect.assert_awaited_once()
        assert "+1234567890" not in auth._pending

    @pytest.mark.anyio
    async def test_verify_code_2fa_required_logs_info_not_error(self, caplog):
        """#633 bug #27: needing a 2FA password is expected, not an ERROR."""
        auth = TelegramAuth(api_id=123, api_hash="abc")
        mock_client = AsyncMock()
        mock_client.session = SimpleNamespace(save=lambda: "session123")
        mock_client.sign_in.side_effect = SessionPasswordNeededError(request=None)
        auth._pending["+1234567890"] = (mock_client, "hash123")

        with caplog.at_level(logging.INFO, logger="tg_shared.auth"):
            with pytest.raises(TwoFactorRequiredError):
                await auth.verify_code("+1234567890", "11111", "hash123")

        # Expected outcome must not be logged as an ERROR with a stack trace.
        assert not any(r.levelno >= logging.ERROR for r in caplog.records)
        assert any(
            "needs 2FA password" in r.getMessage() and r.levelno == logging.INFO
            for r in caplog.records
        )
        # TwoFactorRequiredError re-raises before the post-try cleanup, so the
        # pending client stays alive for the follow-up password step.
        assert "+1234567890" in auth._pending

    @pytest.mark.anyio
    async def test_verify_code_hash_mismatch_raises_before_sign_in(self):
        """A phone_code_hash that does not match the pending one is rejected
        before any sign_in RPC — the stored hash is bound to the MTProto session,
        so a stale hash must fail loudly rather than silently signing in."""
        auth = TelegramAuth(api_id=123, api_hash="abc")
        mock_client = AsyncMock()
        mock_client.session = SimpleNamespace(save=lambda: "session123")
        auth._pending["+1234567890"] = (mock_client, "hash123")

        with pytest.raises(ValueError, match="Phone code hash mismatch"):
            await auth.verify_code("+1234567890", "11111", "stale_hash")

        mock_client.sign_in.assert_not_awaited()
        # Pending stays intact so a retry with the right hash can still succeed.
        assert "+1234567890" in auth._pending

    @pytest.mark.anyio
    async def test_verify_code_no_pending_raises(self):
        """#1029: verifying with no pending entry (e.g. a cross-process verify
        that never ran send_code in this process) must fail with a clear error,
        not a KeyError."""
        auth = TelegramAuth(api_id=123, api_hash="abc")
        with pytest.raises(ValueError, match="No pending auth"):
            await auth.verify_code("+1234567890", "11111", "hash123")

    @pytest.mark.anyio
    async def test_verify_code_session_save_failure_does_not_lose_pending(self):
        """#1029 data-loss regression: if ``session.save()`` raises AFTER a
        successful ``sign_in``, the account is already authorized on Telegram's
        side but we have no session string. The pending entry MUST survive so the
        operator can retry the save instead of losing the authenticated session
        forever (which would force a fresh send-code/verify onboarding)."""
        auth = TelegramAuth(api_id=123, api_hash="abc")
        mock_client = AsyncMock()

        def _exploding_save():
            raise RuntimeError("session serialization failed")

        mock_client.session = SimpleNamespace(save=_exploding_save)
        auth._pending["+1234567890"] = (mock_client, "hash123")

        with pytest.raises(RuntimeError, match="session serialization failed"):
            await auth.verify_code("+1234567890", "11111", "hash123")

        # sign_in succeeded — the account is authorized — so the pending client
        # must NOT have been dropped/disconnected: that would strand the session.
        assert "+1234567890" in auth._pending
        mock_client.disconnect.assert_not_awaited()

    @pytest.mark.anyio
    async def test_verify_code_retry_after_save_failure_recovers_session(self):
        """#1029: after a transient ``session.save()`` failure the operator can
        retry ``verify_code`` and recover the session — the surviving pending
        client signs in idempotently and the second save succeeds."""
        auth = TelegramAuth(api_id=123, api_hash="abc")
        mock_client = AsyncMock()
        save_calls = {"n": 0}

        def _flaky_save():
            save_calls["n"] += 1
            if save_calls["n"] == 1:
                raise RuntimeError("transient serialization failure")
            return "recovered_session"

        mock_client.session = SimpleNamespace(save=_flaky_save)
        auth._pending["+1234567890"] = (mock_client, "hash123")

        with pytest.raises(RuntimeError):
            await auth.verify_code("+1234567890", "11111", "hash123")

        # Retry: pending survived, so this call recovers the session.
        session = await auth.verify_code("+1234567890", "11111", "hash123")
        assert session == "recovered_session"
        # Now that the session is durably captured, the client is cleaned up.
        assert "+1234567890" not in auth._pending
        mock_client.disconnect.assert_awaited_once()


class TestSignInFresh:
    @pytest.mark.anyio
    async def test_sign_in_fresh_restores_string_session(self):
        """#1029 cross-process: sign_in_fresh must rebuild the MTProto session
        from the session_str produced by send_code (possibly in another process),
        because Telegram binds phone_code_hash to that exact session."""
        auth = TelegramAuth(api_id=123, api_hash="abc")
        mock_client = AsyncMock()
        mock_client.session = SimpleNamespace(save=lambda: "final_session")

        captured: dict[str, object] = {}

        def _fake_string_session(value=""):
            captured["session_str"] = value
            return SimpleNamespace(_value=value)

        with (
            patch("tg_shared.auth.TelegramClient", return_value=mock_client),
            patch("tg_shared.auth.StringSession", _fake_string_session),
        ):
            session = await auth.sign_in_fresh(
                "+1234567890",
                "11111",
                "hash123",
                session_str="restored_mtproto_state",
            )

        assert session == "final_session"
        # The send_code session string was fed back into StringSession verbatim.
        assert captured["session_str"] == "restored_mtproto_state"
        mock_client.sign_in.assert_awaited_once_with(
            "+1234567890", "11111", phone_code_hash="hash123"
        )
        mock_client.disconnect.assert_awaited_once()

    @pytest.mark.anyio
    async def test_sign_in_fresh_session_save_failure_does_not_swallow(self):
        """#1029 data-loss regression for the cross-process path: a save() that
        raises after a successful sign_in must propagate (so the caller knows the
        session was NOT captured) rather than being masked as success."""
        auth = TelegramAuth(api_id=123, api_hash="abc")
        mock_client = AsyncMock()

        def _exploding_save():
            raise RuntimeError("save failed post sign_in")

        mock_client.session = SimpleNamespace(save=_exploding_save)

        with (
            patch("tg_shared.auth.TelegramClient", return_value=mock_client),
            patch("tg_shared.auth.StringSession", lambda _value="": SimpleNamespace()),
        ):
            with pytest.raises(RuntimeError, match="save failed post sign_in"):
                await auth.sign_in_fresh(
                    "+1234567890", "11111", "hash123", session_str="state"
                )

        # sign_in_fresh has no in-memory pending to preserve, but it must always
        # disconnect its throwaway client (no leak) even on the save failure.
        mock_client.disconnect.assert_awaited_once()


# ------------------------------------------------------------------
# Mutation slice #6 killer tests: auth contract pins
# ------------------------------------------------------------------


@pytest.mark.anyio
async def test_send_code_pins_full_result_contract():
    """send_code must hand back the CAPTURED session string (the code hash is
    bound to it) and the delivery metadata verbatim (#mutation slice 6)."""
    auth = TelegramAuth(api_id=123, api_hash="abc")
    fake_result = SimpleNamespace(
        phone_code_hash="hash123",
        type=FakeSentCodeTypeApp(),
        next_type=None,
        timeout=60,
    )
    mock_client = MagicMock()
    mock_client.connect = AsyncMock()
    mock_client.session = SimpleNamespace(save=lambda: "session_str_123")
    mock_client.send_code_request = AsyncMock(return_value=fake_result)

    with (
        patch("tg_shared.auth.TelegramClient", return_value=mock_client) as fake_tc,
        patch("tg_shared.auth.SentCodeTypeApp", FakeSentCodeTypeApp),
    ):
        info = await auth.send_code("+1234567890")

    assert set(info) == {
        "phone_code_hash",
        "session_str",
        "code_type",
        "next_type",
        "timeout",
    }
    assert info["session_str"] == "session_str_123"
    mock_client.send_code_request.assert_awaited_once_with("+1234567890")
    # The client is built on a FRESH StringSession with this auth's credentials.
    args, kwargs = fake_tc.call_args
    assert args[1:] == (123, "abc")
    assert kwargs == {"proxy": None}


@pytest.mark.anyio
async def test_resend_code_reuses_original_phone_and_code_hash():
    """ResendCodeRequest must carry the ORIGINAL phone and phone_code_hash —
    the code hash is bound to that session, a drift makes the resend useless
    (#mutation slice 6)."""
    from telethon.tl.functions.auth import ResendCodeRequest

    auth = TelegramAuth(api_id=123, api_hash="abc")
    client = AsyncMock()
    client.return_value = SimpleNamespace(
        phone_code_hash="hash_new",
        type=FakeSentCodeTypeApp(),
        next_type=None,
        timeout=30,
    )
    client.session = SimpleNamespace(save=lambda: "session_resend")
    auth._pending["+1234567890"] = (client, "hash_old")

    with patch("tg_shared.auth.SentCodeTypeApp", FakeSentCodeTypeApp):
        info = await auth.resend_code("+1234567890")

    request = client.call_args.args[0]
    assert isinstance(request, ResendCodeRequest)
    assert request.phone_number == "+1234567890"
    assert request.phone_code_hash == "hash_old"
    assert info["phone_code_hash"] == "hash_new"
    assert info["session_str"] == "session_resend"
    assert auth._pending["+1234567890"] == (client, "hash_new")


@pytest.mark.anyio
async def test_verify_code_rejects_hash_from_another_session():
    """A phone_code_hash that does not match the pending one must be rejected
    before any sign_in RPC — the hash is session-bound (#mutation slice 6)."""
    auth = TelegramAuth(api_id=123, api_hash="abc")
    client = MagicMock()
    client.sign_in = AsyncMock()
    auth._pending["+1234567890"] = (client, "hash_session")

    with pytest.raises(ValueError, match=r"^Phone code hash mismatch$"):
        await auth.verify_code("+1234567890", "11111", "hash_foreign")

    client.sign_in.assert_not_awaited()


@pytest.mark.anyio
async def test_sign_in_fresh_consumed_code_requires_and_uses_2fa_password():
    """code_consumed=True: without a password the sign-in must NOT proceed;
    with one, sign_in is called with EXACTLY that password (#mutation slice 6)."""
    auth = TelegramAuth(api_id=123, api_hash="abc")
    mock_client = MagicMock()
    mock_client.connect = AsyncMock()
    mock_client.disconnect = AsyncMock()
    mock_client.sign_in = AsyncMock()
    mock_client.session = SimpleNamespace(save=lambda: "session_fresh")

    with (
        patch("tg_shared.auth.TelegramClient", return_value=mock_client),
        patch("tg_shared.auth.StringSession", lambda _value="": SimpleNamespace()),
    ):
        with pytest.raises(TwoFactorRequiredError):
            await auth.sign_in_fresh(
                "+1234567890", "11111", "hash1", session_str="state", code_consumed=True
            )
        mock_client.sign_in.assert_not_awaited()

        result = await auth.sign_in_fresh(
            "+1234567890",
            "11111",
            "hash1",
            session_str="state",
            password_2fa="hunter2",
            code_consumed=True,
        )

    assert result == "session_fresh"
    mock_client.sign_in.assert_awaited_once_with(password="hunter2")
    mock_client.disconnect.assert_awaited()


@pytest.mark.anyio
async def test_sign_in_fresh_password_needed_falls_back_to_2fa():
    """SessionPasswordNeededError on the code sign-in falls back to the 2FA
    password sign-in; without a password TwoFactorRequiredError propagates
    (#mutation slice 6)."""
    auth = TelegramAuth(api_id=123, api_hash="abc")

    client = MagicMock()
    client.connect = AsyncMock()
    client.disconnect = AsyncMock()
    client.sign_in = AsyncMock(side_effect=SessionPasswordNeededError(request=None))
    client.session = SimpleNamespace(save=lambda: "session_no_2fa")
    with (
        patch("tg_shared.auth.TelegramClient", return_value=client),
        patch("tg_shared.auth.StringSession", lambda _value="": SimpleNamespace()),
    ):
        with pytest.raises(TwoFactorRequiredError):
            await auth.sign_in_fresh("+1234567890", "11111", "hash1", session_str="state")
        client.disconnect.assert_awaited_once()

    client2 = MagicMock()
    client2.connect = AsyncMock()
    client2.disconnect = AsyncMock()

    async def _sign_in(*args, **kwargs):
        if kwargs.get("password") == "hunter2":
            return None
        raise SessionPasswordNeededError(request=None)

    client2.sign_in = AsyncMock(side_effect=_sign_in)
    client2.session = SimpleNamespace(save=lambda: "session_2fa")
    with (
        patch("tg_shared.auth.TelegramClient", return_value=client2),
        patch("tg_shared.auth.StringSession", lambda _value="": SimpleNamespace()),
    ):
        result = await auth.sign_in_fresh(
            "+1234567890", "11111", "hash1", session_str="state", password_2fa="hunter2"
        )

    assert result == "session_2fa"
    assert client2.sign_in.await_count == 2
    assert client2.sign_in.await_args_list[1].kwargs == {"password": "hunter2"}


def test_describe_code_type_labels_every_delivery_variant():
    """Every SentCodeType maps to its operator-facing label; unknown stays
    'Telegram' (#mutation slice 6)."""
    cases = [
        ("SentCodeTypeCall", "телефонный звонок"),
        ("SentCodeTypeFlashCall", "flash-звонок"),
        ("SentCodeTypeMissedCall", "пропущенный звонок"),
        ("SentCodeTypeFirebaseSms", "SMS"),
        ("SentCodeTypeFragmentSms", "SMS (Fragment)"),
        ("SentCodeTypeSmsPhrase", "SMS (фраза)"),
        ("SentCodeTypeSmsWord", "SMS (слово)"),
        ("SentCodeTypeEmailCode", "email"),
        ("SentCodeTypeSetUpEmailRequired", "email (требуется настройка)"),
    ]
    for cls_name, label in cases:
        fake_cls = type(cls_name, (), {})
        with patch(f"tg_shared.auth.{cls_name}", fake_cls):
            assert _describe_code_type(fake_cls()) == label
    assert _describe_code_type(object()) == "Telegram"
