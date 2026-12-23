"""Tests for notifier delivery paths, error handling, and bot API integration."""

from __future__ import annotations

import asyncio
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import aiohttp
import pybreaker
import pytest
from telethon_floodgate import FloodWaitInfo, HandledFloodWaitError, TelegramRateLimitedError

from tests.helpers import wait_until
from tests.test_notification_matcher import _FakeNotifiedStore, make_message, make_query
from tg_agent.database.bundles import NotificationBundle
from tg_agent.models import NotificationBot
from tg_agent.services.notification_matcher import NotificationMatcher
from tg_agent.telegram.notifier import Notifier, _send_via_bot_api
from tg_agent.telegram.relay import RelayDeliveryUnconfirmedError


@pytest.fixture
def mock_target_service():
    """Create a mock NotificationTargetService."""
    service = MagicMock()
    service.use_client = MagicMock()
    return service


@pytest.fixture
def mock_notification_bundle():
    """Create a mock NotificationBundle."""
    bundle = MagicMock(spec=NotificationBundle)
    bundle.get_bot = AsyncMock(return_value=None)
    return bundle


@pytest.mark.anyio
async def test_bot_api_lost_response_does_not_repeat_the_notification(
    mock_target_service, mock_notification_bundle, caplog,
):
    token = "123456:synthetic-test-token"
    mock_notification_bundle.get_bot.return_value = NotificationBot(
        tg_user_id=123, bot_username="offline_bot", bot_token=token
    )
    notifier = Notifier(mock_target_service, 123, mock_notification_bundle)
    notifier._cached_me_id = 123
    response = AsyncMock()
    response.json.side_effect = asyncio.TimeoutError(f"response lost for {token}")
    request = AsyncMock()
    request.__aenter__.return_value = response
    session = MagicMock()
    session.__aenter__.return_value = session
    session.post.return_value = request
    notified = _FakeNotifiedStore()
    matcher = NotificationMatcher(notifier, notified_store=notified)
    messages, queries = [make_message("offline match")], [make_query("match")]

    with patch("tg_agent.telegram.notifier.aiohttp.ClientSession", return_value=session):
        await matcher.match_and_notify(messages, queries)
        await matcher.match_and_notify(messages, queries)

    assert session.post.call_count == 1
    assert notified.recorded == {(1, messages[0].channel_id, messages[0].message_id)}
    assert "delivery unconfirmed" in caplog.text
    assert token not in caplog.text


class TestNotifierFastPath:
    """Tests for Notifier fast path with cached me.id and bot."""

    @pytest.mark.anyio
    async def test_notify_with_cached_me_id_and_bot(
        self,
        mock_target_service,
        mock_notification_bundle,
    ):
        """Test fast path when me.id is cached and bot is available."""
        bot = NotificationBot(
            tg_user_id=123,
            tg_username="test_user",
            bot_id=456,
            bot_username="test_bot",
            bot_token="123456:ABC-DEF",
        )
        mock_notification_bundle.get_bot = AsyncMock(return_value=bot)

        notifier = Notifier(
            target_service=mock_target_service,
            admin_chat_id=789,
            notification_bundle=mock_notification_bundle,
        )
        # Simulate cached me.id
        notifier._cached_me_id = 123

        with patch(
            "tg_agent.telegram.notifier._send_via_bot_api",
            new_callable=AsyncMock,
            return_value=True,
        ) as mock_send:
            result = await notifier.notify("Test message")

        assert result is True
        mock_send.assert_awaited_once_with("123456:ABC-DEF", 123, "Test message")
        # Should not use client since fast path succeeded
        mock_target_service.use_client.assert_not_called()

    @pytest.mark.anyio
    async def test_notify_with_cached_me_id_but_no_bot_falls_back(self, mock_target_service, mock_notification_bundle):
        """Test fallback when me.id is cached but bot lookup returns None."""
        mock_notification_bundle.get_bot = AsyncMock(return_value=None)

        mock_client = MagicMock()
        mock_client.get_me = AsyncMock(return_value=SimpleNamespace(id=123))
        mock_client.send_message = AsyncMock()

        mock_cm = AsyncMock()
        mock_cm.__aenter__ = AsyncMock(return_value=(mock_client, "+70001112233"))
        mock_cm.__aexit__ = AsyncMock(return_value=None)
        mock_target_service.use_client.return_value = mock_cm

        notifier = Notifier(
            target_service=mock_target_service,
            admin_chat_id=789,
            notification_bundle=mock_notification_bundle,
        )
        notifier._cached_me_id = 123

        result = await notifier.notify("Test message")

        assert result is True
        mock_client.send_message.assert_awaited_once_with(789, "Test message")


class TestNotifierSlowPath:
    """Tests for Notifier slow path that requires client connection."""

    @pytest.mark.anyio
    async def test_notify_without_cached_me_id_fetches_it(self, mock_target_service, mock_notification_bundle):
        """Test that notifier fetches and caches me.id when not cached."""
        bot = NotificationBot(
            tg_user_id=123,
            tg_username="test_user",
            bot_id=456,
            bot_username="test_bot",
            bot_token="123456:ABC-DEF",
        )
        mock_notification_bundle.get_bot = AsyncMock(return_value=bot)

        mock_client = MagicMock()
        mock_client.get_me = AsyncMock(return_value=SimpleNamespace(id=123))
        mock_client.send_message = AsyncMock()

        mock_cm = AsyncMock()
        mock_cm.__aenter__ = AsyncMock(return_value=(mock_client, "+70001112233"))
        mock_cm.__aexit__ = AsyncMock(return_value=None)
        mock_target_service.use_client.return_value = mock_cm

        notifier = Notifier(
            target_service=mock_target_service,
            admin_chat_id=789,
            notification_bundle=mock_notification_bundle,
        )
        # me.id is not cached initially
        assert notifier._cached_me_id is None

        with patch(
            "tg_agent.telegram.notifier._send_via_bot_api",
            new_callable=AsyncMock,
            return_value=True,
        ):
            result = await notifier.notify("Test message")

        assert result is True
        # Should have cached the me.id
        assert notifier._cached_me_id == 123
        mock_client.get_me.assert_awaited_once()

    @pytest.mark.anyio
    async def test_notify_fallback_to_client_when_no_bot(self, mock_target_service, mock_notification_bundle):
        """Test fallback to client.send_message when no bot is configured."""
        mock_notification_bundle.get_bot = AsyncMock(return_value=None)

        mock_client = MagicMock()
        mock_client.get_me = AsyncMock(return_value=SimpleNamespace(id=123))
        mock_client.send_message = AsyncMock()

        mock_cm = AsyncMock()
        mock_cm.__aenter__ = AsyncMock(return_value=(mock_client, "+70001112233"))
        mock_cm.__aexit__ = AsyncMock(return_value=None)
        mock_target_service.use_client.return_value = mock_cm

        notifier = Notifier(
            target_service=mock_target_service,
            admin_chat_id=789,
            notification_bundle=mock_notification_bundle,
        )

        result = await notifier.notify("Test message")

        assert result is True
        mock_client.send_message.assert_awaited_once_with(789, "Test message")

    @pytest.mark.anyio
    async def test_notify_admin_chat_id_me(self, mock_target_service, mock_notification_bundle):
        """Test sending to 'me' when admin_chat_id is None."""
        mock_notification_bundle.get_bot = AsyncMock(return_value=None)

        mock_client = MagicMock()
        mock_client.get_me = AsyncMock(return_value=SimpleNamespace(id=123))
        mock_client.send_message = AsyncMock()

        mock_cm = AsyncMock()
        mock_cm.__aenter__ = AsyncMock(return_value=(mock_client, "+70001112233"))
        mock_cm.__aexit__ = AsyncMock(return_value=None)
        mock_target_service.use_client.return_value = mock_cm

        notifier = Notifier(
            target_service=mock_target_service,
            admin_chat_id=None,  # No admin_chat_id, should use "me"
            notification_bundle=mock_notification_bundle,
        )

        result = await notifier.notify("Test message")

        assert result is True
        mock_client.send_message.assert_awaited_once_with("me", "Test message")


class TestNotifierWithoutBundle:
    """Tests for Notifier when notification_bundle is None."""

    @pytest.mark.anyio
    async def test_notify_without_bundle_uses_client_directly(self, mock_target_service):
        """Test that without bundle, notifier uses client.send_message directly."""
        mock_client = MagicMock()
        mock_client.send_message = AsyncMock()

        mock_cm = AsyncMock()
        mock_cm.__aenter__ = AsyncMock(return_value=(mock_client, "+70001112233"))
        mock_cm.__aexit__ = AsyncMock(return_value=None)
        mock_target_service.use_client.return_value = mock_cm

        notifier = Notifier(
            target_service=mock_target_service,
            admin_chat_id=789,
            notification_bundle=None,  # No bundle
        )

        result = await notifier.notify("Test message")

        assert result is True
        mock_client.send_message.assert_awaited_once_with(789, "Test message")


class TestNotifierErrorHandling:
    """Tests for Notifier error handling."""

    @pytest.mark.anyio
    async def test_notify_cancelled_error_propagates(
        self,
        mock_target_service,
        mock_notification_bundle,
    ):
        """Test that CancelledError is re-raised, not swallowed."""
        mock_client = MagicMock()
        mock_client.get_me = AsyncMock(side_effect=asyncio.CancelledError)

        mock_cm = AsyncMock()
        mock_cm.__aenter__ = AsyncMock(return_value=(mock_client, "+70001112233"))
        mock_cm.__aexit__ = AsyncMock(return_value=None)
        mock_target_service.use_client.return_value = mock_cm

        notifier = Notifier(
            target_service=mock_target_service,
            admin_chat_id=789,
            notification_bundle=mock_notification_bundle,
        )

        with pytest.raises(asyncio.CancelledError):
            await notifier.notify("Test message")

    @pytest.mark.anyio
    async def test_notify_general_exception_returns_false(
        self,
        mock_target_service,
        mock_notification_bundle,
    ):
        """Test that general exceptions are caught and result in False return."""
        mock_client = MagicMock()
        mock_client.get_me = AsyncMock(side_effect=RuntimeError("Connection failed"))

        mock_cm = AsyncMock()
        mock_cm.__aenter__ = AsyncMock(return_value=(mock_client, "+70001112233"))
        mock_cm.__aexit__ = AsyncMock(return_value=None)
        mock_target_service.use_client.return_value = mock_cm

        notifier = Notifier(
            target_service=mock_target_service,
            admin_chat_id=789,
            notification_bundle=mock_notification_bundle,
        )

        result = await notifier.notify("Test message")

        assert result is False


class TestNotifierCircuitBreaker:
    """Tests for the circuit breaker that stops retrying persistent failures (#553)."""

    def _failing_notifier(self, mock_target_service, *, threshold=3, cooldown=3600.0):
        mock_client = MagicMock()
        mock_client.get_me = AsyncMock(side_effect=RuntimeError("account deleted"))
        mock_cm = AsyncMock()
        mock_cm.__aenter__ = AsyncMock(return_value=(mock_client, "+70001112233"))
        mock_cm.__aexit__ = AsyncMock(return_value=None)
        mock_target_service.use_client.return_value = mock_cm
        return Notifier(
            target_service=mock_target_service,
            admin_chat_id=789,
            notification_bundle=MagicMock(spec=NotificationBundle),
            failure_threshold=threshold,
            cooldown_seconds=cooldown,
        )

    @pytest.mark.anyio
    async def test_opens_after_threshold_and_stops_attempting(self, mock_target_service):
        notifier = self._failing_notifier(mock_target_service, threshold=3)

        for _ in range(3):
            assert await notifier.notify("x") is False

        # use_client invoked exactly threshold times so far
        assert mock_target_service.use_client.call_count == 3
        assert notifier.is_degraded is True

        # Further calls are skipped entirely — no new client acquisition.
        assert await notifier.notify("x") is False
        assert await notifier.notify("x") is False
        assert mock_target_service.use_client.call_count == 3

    @pytest.mark.anyio
    async def test_recovers_after_cooldown(self, mock_target_service):
        notifier = self._failing_notifier(mock_target_service, threshold=2, cooldown=100.0)

        with patch("tg_agent.telegram.notifier.time.monotonic", return_value=1000.0):
            assert await notifier.notify("x") is False
            assert await notifier.notify("x") is False
            assert notifier.is_degraded is True
            # Still degraded just before cooldown elapses.
            assert await notifier.notify("x") is False
            assert mock_target_service.use_client.call_count == 2

        # After cooldown the breaker half-opens and attempts again.
        with patch("tg_agent.telegram.notifier.time.monotonic", return_value=1101.0):
            assert await notifier.notify("x") is False
            assert mock_target_service.use_client.call_count == 3

    @pytest.mark.anyio
    async def test_success_resets_failure_counter(self, mock_target_service):
        mock_client = MagicMock()
        mock_client.get_me = AsyncMock(side_effect=RuntimeError("boom"))
        mock_cm = AsyncMock()
        mock_cm.__aenter__ = AsyncMock(return_value=(mock_client, "+70001112233"))
        mock_cm.__aexit__ = AsyncMock(return_value=None)
        mock_target_service.use_client.return_value = mock_cm
        notifier = Notifier(
            target_service=mock_target_service,
            admin_chat_id=789,
            notification_bundle=None,  # no bundle → send_message path
            failure_threshold=3,
        )

        # Two failures, then succeed → counter resets, breaker never opens.
        assert await notifier.notify("x") is False
        assert await notifier.notify("x") is False
        assert notifier._breaker.fail_counter == 2

        mock_client.send_message = AsyncMock(return_value=None)
        mock_client.get_me = AsyncMock(return_value=SimpleNamespace(id=42))
        assert await notifier.notify("x") is True
        assert notifier._breaker.fail_counter == 0
        assert notifier.is_degraded is False

    @pytest.mark.anyio
    async def test_below_threshold_recovery_emits_log(self, mock_target_service, caplog):
        """Regression (#955 cycle-review): the hand-rolled breaker logged
        'recovered' on a successful send after ANY accumulated failures, even a
        below-threshold streak that never opened the circuit. The pybreaker
        migration must preserve that — a state-change listener alone misses it
        because no transition fires when the circuit never opened.
        """
        mock_client = MagicMock()
        mock_client.get_me = AsyncMock(side_effect=RuntimeError("boom"))
        mock_cm = AsyncMock()
        mock_cm.__aenter__ = AsyncMock(return_value=(mock_client, "+70001112233"))
        mock_cm.__aexit__ = AsyncMock(return_value=None)
        mock_target_service.use_client.return_value = mock_cm
        notifier = Notifier(
            target_service=mock_target_service,
            admin_chat_id=789,
            notification_bundle=None,  # direct send_message path
            failure_threshold=3,
        )

        # Two failures (below threshold=3 → breaker never opens), then success.
        assert await notifier.notify("x") is False
        assert await notifier.notify("x") is False
        assert notifier.is_degraded is False  # never opened

        mock_client.get_me = AsyncMock(return_value=SimpleNamespace(id=42))
        mock_client.send_message = AsyncMock(return_value=None)
        with caplog.at_level("INFO", logger="tg_agent.telegram.notifier"):
            assert await notifier.notify("x") is True

        assert any("recovered" in r.message.lower() for r in caplog.records), (
            "below-threshold recovery must still log 'recovered'"
        )

    @pytest.mark.anyio
    async def test_clean_success_does_not_log_recovery(self, mock_target_service, caplog):
        """No prior failures → no 'recovered' line (matches the old _on_success
        guard: log only when failures were accumulated)."""
        mock_client = MagicMock()
        mock_client.get_me = AsyncMock(return_value=SimpleNamespace(id=42))
        mock_client.send_message = AsyncMock(return_value=None)
        mock_cm = AsyncMock()
        mock_cm.__aenter__ = AsyncMock(return_value=(mock_client, "+70001112233"))
        mock_cm.__aexit__ = AsyncMock(return_value=None)
        mock_target_service.use_client.return_value = mock_cm
        notifier = Notifier(
            target_service=mock_target_service,
            admin_chat_id=789,
            notification_bundle=None,
            failure_threshold=3,
        )

        with caplog.at_level("INFO", logger="tg_agent.telegram.notifier"):
            assert await notifier.notify("x") is True
            assert await notifier.notify("x") is True

        assert not any("recovered" in r.message.lower() for r in caplog.records), (
            "a clean success with no prior failures must not log recovery"
        )

    @pytest.mark.anyio
    async def test_recovery_after_cooldown_emits_log(self, mock_target_service, caplog):
        """The 'recovered' INFO must fire when a half-open probe succeeds."""
        notifier = self._failing_notifier(mock_target_service, threshold=2, cooldown=100.0)

        with patch("tg_agent.telegram.notifier.time.monotonic", return_value=1000.0):
            assert await notifier.notify("x") is False
            assert await notifier.notify("x") is False
            assert notifier.is_degraded is True

        # Make the underlying send succeed for the half-open probe.
        mock_client = MagicMock()
        mock_client.get_me = AsyncMock(return_value=SimpleNamespace(id=42))
        mock_client.send_message = AsyncMock(return_value=None)
        mock_cm = AsyncMock()
        mock_cm.__aenter__ = AsyncMock(return_value=(mock_client, "+70001112233"))
        mock_cm.__aexit__ = AsyncMock(return_value=None)
        mock_target_service.use_client.return_value = mock_cm
        notifier._notification_bundle = None  # take the direct send_message path

        with caplog.at_level("INFO", logger="tg_agent.telegram.notifier"):
            with patch("tg_agent.telegram.notifier.time.monotonic", return_value=1101.0):
                assert await notifier.notify("x") is True

        assert any("recovered" in r.message.lower() for r in caplog.records), (
            "recovery from degraded state must be logged"
        )
        assert notifier.is_degraded is False
        assert notifier._breaker.fail_counter == 0

    @pytest.mark.anyio
    async def test_failed_half_open_probe_reopens_immediately(self, mock_target_service):
        """A failed single half-open probe must re-open the breaker at once,
        not grant another full failure_threshold window of error logs (#553)."""
        notifier = self._failing_notifier(mock_target_service, threshold=3, cooldown=100.0)

        with patch("tg_agent.telegram.notifier.time.monotonic", return_value=1000.0):
            for _ in range(3):
                assert await notifier.notify("x") is False
            assert notifier.is_degraded is True
            assert mock_target_service.use_client.call_count == 3

        # Cooldown elapsed → exactly one probe attempt, which fails → re-degraded.
        with patch("tg_agent.telegram.notifier.time.monotonic", return_value=1101.0):
            assert await notifier.notify("x") is False
            assert mock_target_service.use_client.call_count == 4  # one probe only
            assert notifier.is_degraded is True
            # Immediately suppressed again — no extra attempts before re-degrading.
            assert await notifier.notify("x") is False
            assert mock_target_service.use_client.call_count == 4

    def test_nonpositive_cooldown_is_clamped(self, mock_target_service):
        """cooldown_seconds <= 0 would make the breaker a no-op; it is clamped."""
        notifier = Notifier(
            target_service=mock_target_service,
            admin_chat_id=789,
            notification_bundle=None,
            failure_threshold=2,
            cooldown_seconds=0,
        )
        assert notifier._cooldown_seconds >= 0.1

    @pytest.mark.anyio
    async def test_underlying_breaker_walks_closed_open_halfopen_closed(self, mock_target_service):
        """The pybreaker state machine transitions through the expected states.

        This pins the migration to pybreaker (#955): the visible behaviour
        (is_degraded, skip-while-open, single half-open probe) is unchanged, and
        the underlying breaker reports the canonical closed → open → closed path.
        """
        notifier = self._failing_notifier(mock_target_service, threshold=2, cooldown=100.0)
        assert notifier._breaker.current_state == pybreaker.STATE_CLOSED

        with patch("tg_agent.telegram.notifier.time.monotonic", return_value=1000.0):
            await notifier.notify("x")
            await notifier.notify("x")
            assert notifier._breaker.current_state == pybreaker.STATE_OPEN

        # After cooldown, a *successful* half-open probe closes the circuit and
        # resets the failure counter (success_threshold=1).
        mock_client = MagicMock()
        mock_client.get_me = AsyncMock(return_value=SimpleNamespace(id=42))
        mock_client.send_message = AsyncMock(return_value=None)
        mock_cm = AsyncMock()
        mock_cm.__aenter__ = AsyncMock(return_value=(mock_client, "+70001112233"))
        mock_cm.__aexit__ = AsyncMock(return_value=None)
        mock_target_service.use_client.return_value = mock_cm
        notifier._notification_bundle = None  # direct send_message path

        with patch("tg_agent.telegram.notifier.time.monotonic", return_value=1101.0):
            assert await notifier.notify("x") is True
        assert notifier._breaker.current_state == pybreaker.STATE_CLOSED
        assert notifier._breaker.fail_counter == 0

    @pytest.mark.anyio
    async def test_notify_skips_while_open_returns_false(self, mock_target_service):
        """While the circuit is open within cooldown, notify() returns False
        without attempting a send (no log spam)."""
        notifier = self._failing_notifier(mock_target_service, threshold=1, cooldown=100.0)

        # First failure trips the breaker (threshold=1).
        assert await notifier.notify("x") is False
        assert notifier.is_degraded is True
        # While open, every call returns False rather than raising, and never
        # acquires a client (the send is skipped at the gate).
        attempts_after_open = mock_target_service.use_client.call_count
        for _ in range(3):
            assert await notifier.notify("x") is False
        assert mock_target_service.use_client.call_count == attempts_after_open

    @pytest.mark.anyio
    async def test_record_outcome_suppresses_breaker_error_on_success_path(self, mock_target_service):
        """Defence-in-depth (#955 cycle-review A1): if a successful send is
        recorded while the breaker is OPEN (a race where another caller re-opened
        it mid-send), pybreaker raises CircuitBreakerError from the success-path
        breaker.call — it must be swallowed, not leaked out of the notifier.
        """
        notifier = Notifier(
            target_service=mock_target_service,
            admin_chat_id=789,
            notification_bundle=None,
            failure_threshold=1,
            cooldown_seconds=100.0,
        )
        # Drive the breaker OPEN directly (simulates a concurrent re-open while a
        # send that began in CLOSED/HALF_OPEN was still in flight).
        notifier._breaker.open()
        assert notifier._breaker.current_state == pybreaker.STATE_OPEN

        # Recording a success against an open breaker must NOT raise.
        notifier._record_outcome(True)  # would raise CircuitBreakerError if unguarded

    @pytest.mark.anyio
    async def test_concurrent_notify_single_half_open_probe(self, mock_target_service):
        """#955 cycle-review A2: concurrent notify() calls must not double-probe
        in half-open. The _send_lock serialises the gate→send→record cycle, so a
        persistent outage emits exactly one probe send per cooldown window."""
        # A send that blocks until released, so we can hold two callers in flight.
        gate = asyncio.Event()

        mock_client = MagicMock()
        mock_client.get_me = AsyncMock(return_value=SimpleNamespace(id=42))

        async def _blocking_send(*_a, **_k):
            await gate.wait()
            raise RuntimeError("still down")

        mock_client.send_message = AsyncMock(side_effect=_blocking_send)
        mock_cm = AsyncMock()
        mock_cm.__aenter__ = AsyncMock(return_value=(mock_client, "+70001112233"))
        mock_cm.__aexit__ = AsyncMock(return_value=None)
        mock_target_service.use_client.return_value = mock_cm

        notifier = Notifier(
            target_service=mock_target_service,
            admin_chat_id=789,
            notification_bundle=None,
            failure_threshold=1,
            cooldown_seconds=100.0,
        )

        with patch("tg_agent.telegram.notifier.time.monotonic", return_value=1000.0):
            # Trip the breaker open with one failure (gate already releasable).
            gate.set()
            assert await notifier.notify("x") is False
            assert notifier.is_degraded is True

        # Cooldown elapsed: launch two concurrent probes. The lock must admit
        # only one real send; the second waits, then sees the breaker open again
        # (the first probe failed) and skips.
        gate.clear()
        with patch("tg_agent.telegram.notifier.time.monotonic", return_value=1101.0):
            before = mock_target_service.use_client.call_count
            task_a = asyncio.create_task(notifier.notify("x"))
            task_b = asyncio.create_task(notifier.notify("x"))
            # Wait until the first caller has grabbed the lock and reached the
            # send (use_client opened) — then it is parked on gate.wait().
            await wait_until(
                lambda: mock_target_service.use_client.call_count > before
            )
            gate.set()  # release the blocked probe
            results = await asyncio.gather(task_a, task_b)
            after = mock_target_service.use_client.call_count

        assert results == [False, False]
        # Exactly ONE real send was attempted across both concurrent callers.
        assert after - before == 1

    @pytest.mark.anyio
    async def test_cancelled_send_does_not_strand_half_open(self, mock_target_service):
        """#955 cycle-review A4: if notify() is cancelled mid-send while the
        breaker is half-open, the outcome is still recorded (treated as a failed
        probe) so the breaker re-opens instead of being stranded half-open and
        admitting every later send with no cooldown."""
        started = asyncio.Event()

        mock_client = MagicMock()
        mock_client.get_me = AsyncMock(return_value=SimpleNamespace(id=42))

        async def _hang(*_a, **_k):
            started.set()
            await asyncio.Event().wait()  # never completes → must be cancelled

        mock_client.send_message = AsyncMock(side_effect=_hang)
        mock_cm = AsyncMock()
        mock_cm.__aenter__ = AsyncMock(return_value=(mock_client, "+70001112233"))
        mock_cm.__aexit__ = AsyncMock(return_value=None)
        mock_target_service.use_client.return_value = mock_cm

        notifier = Notifier(
            target_service=mock_target_service,
            admin_chat_id=789,
            notification_bundle=None,
            failure_threshold=1,
            cooldown_seconds=100.0,
        )

        with patch("tg_agent.telegram.notifier.time.monotonic", return_value=1000.0):
            # Trip open with one failed (hanging) send that we cancel.
            task = asyncio.create_task(notifier.notify("x"))
            await started.wait()
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            # The cancelled send was recorded as a failure → breaker is OPEN,
            # not stranded half-open.
            assert notifier.is_degraded is True
            assert notifier._breaker.current_state == pybreaker.STATE_OPEN


class TestNotifierInvalidateCache:
    """Tests for cache invalidation."""

    def test_invalidate_me_cache(self, mock_target_service, mock_notification_bundle):
        """Test that invalidate_me_cache clears the cached me.id."""
        notifier = Notifier(
            target_service=mock_target_service,
            admin_chat_id=789,
            notification_bundle=mock_notification_bundle,
        )
        notifier._cached_me_id = 123

        notifier.invalidate_me_cache()

        assert notifier._cached_me_id is None

    def test_admin_chat_id_property(self, mock_target_service, mock_notification_bundle):
        """Test admin_chat_id property accessor."""
        notifier = Notifier(
            target_service=mock_target_service,
            admin_chat_id=789,
            notification_bundle=mock_notification_bundle,
        )

        assert notifier.admin_chat_id == 789


class TestSendViaBotApi:
    """Tests for _send_via_bot_api helper function."""

    @pytest.mark.anyio
    async def test_send_via_bot_api_success(self):
        """Test successful bot API call."""
        mock_response = AsyncMock()
        mock_response.json = AsyncMock(return_value={"ok": True, "result": {}})

        # session.post(...) is used as async context manager
        mock_post_context = AsyncMock()
        mock_post_context.__aenter__ = AsyncMock(return_value=mock_response)
        mock_post_context.__aexit__ = AsyncMock(return_value=None)

        mock_session = MagicMock()
        mock_session.post = MagicMock(return_value=mock_post_context)
        mock_session.__aenter__ = AsyncMock(return_value=mock_session)
        mock_session.__aexit__ = AsyncMock(return_value=None)

        with patch("tg_agent.telegram.notifier.aiohttp.ClientSession", return_value=mock_session):
            result = await _send_via_bot_api("123456:ABC-DEF", 789, "Test message")

        assert result is True

    @pytest.mark.anyio
    async def test_send_via_bot_api_error_response(self):
        """Test bot API call when response has ok=false."""
        mock_response = AsyncMock()
        mock_response.json = AsyncMock(return_value={"ok": False, "error_code": 400, "description": "Bad Request"})

        # session.post(...) is used as async context manager
        mock_post_context = AsyncMock()
        mock_post_context.__aenter__ = AsyncMock(return_value=mock_response)
        mock_post_context.__aexit__ = AsyncMock(return_value=None)

        mock_session = MagicMock()
        mock_session.post = MagicMock(return_value=mock_post_context)
        mock_session.__aenter__ = AsyncMock(return_value=mock_session)
        mock_session.__aexit__ = AsyncMock(return_value=None)

        with patch("tg_agent.telegram.notifier.aiohttp.ClientSession", return_value=mock_session):
            result = await _send_via_bot_api("123456:ABC-DEF", 789, "Test message")

        assert result is False

    @pytest.mark.anyio
    async def test_send_via_bot_api_network_error(self):
        """Test bot API call when network error occurs during ClientSession creation."""
        # The error happens inside the async with ClientSession() block
        # We need to make the session's __aenter__ raise the error
        mock_session = MagicMock()
        mock_session.__aenter__ = AsyncMock(side_effect=ConnectionError("Network unreachable"))
        mock_session.__aexit__ = AsyncMock(return_value=None)

        with patch("tg_agent.telegram.notifier.aiohttp.ClientSession", return_value=mock_session):
            result = await _send_via_bot_api("123456:ABC-DEF", 789, "Test message")

        assert result is False

    @pytest.mark.anyio
    async def test_send_via_bot_api_cancelled_error_propagates(self):
        """Test that CancelledError in bot API call is re-raised."""
        mock_session = MagicMock()
        mock_session.__aenter__ = AsyncMock(side_effect=asyncio.CancelledError)
        mock_session.__aexit__ = AsyncMock(return_value=None)

        with patch("tg_agent.telegram.notifier.aiohttp.ClientSession", return_value=mock_session):
            with pytest.raises(asyncio.CancelledError):
                await _send_via_bot_api("123456:ABC-DEF", 789, "Test message")

    @pytest.mark.anyio
    async def test_send_via_bot_api_timeout_error(self):
        """Test bot API call when timeout occurs during session creation."""
        mock_session = MagicMock()
        mock_session.__aenter__ = AsyncMock(side_effect=asyncio.TimeoutError)
        mock_session.__aexit__ = AsyncMock(return_value=None)

        with patch("tg_agent.telegram.notifier.aiohttp.ClientSession", return_value=mock_session):
            result = await _send_via_bot_api("123456:ABC-DEF", 789, "Test message")

        assert result is False

    @pytest.mark.anyio
    async def test_send_via_bot_api_connect_timeout_can_retry(self):
        request = AsyncMock()
        request.__aenter__.side_effect = aiohttp.ConnectionTimeoutError()
        session = MagicMock()
        session.__aenter__.return_value = session
        session.post.return_value = request

        with patch("tg_agent.telegram.notifier.aiohttp.ClientSession", return_value=session):
            assert await _send_via_bot_api("123456:ABC-DEF", 789, "Test message") is False

    @pytest.mark.anyio
    async def test_send_via_bot_api_stalled_connect_can_retry(self, monkeypatch):
        """A connect that never completes sent nothing: the notification stays retryable."""
        real_timeout = aiohttp.ClientTimeout

        async def stalled_connect(*_args, **_kwargs):
            await asyncio.Event().wait()

        monkeypatch.setattr(aiohttp.TCPConnector, "_create_connection", stalled_connect)
        # The notifier's own timeouts, a hundred times shorter.
        monkeypatch.setattr(
            aiohttp, "ClientTimeout", lambda **kw: real_timeout(**{k: v / 100 for k, v in kw.items()})
        )

        assert await _send_via_bot_api("123456:ABC-DEF", 789, "Test message") is False


class TestNotifierSendTimeoutUnconfirmed:
    """Orphaned-request guard (issues #1267/#1268/#1260, class #1239).

    A client-side timeout around the direct ``client.send_message`` cancels only
    the local wait — the MTProto request may already have reached Telegram and
    the message may be delivered. Reporting that as a failure (``notify`` →
    ``False``) makes callers that retry on ``False``
    (``notification_matcher`` "will retry next pass",
    ``draft_notification_service``) re-send an already-delivered message →
    duplicate. So a send timeout must be treated as an UNCONFIRMED delivery and
    reported as success. This mirrors the #1239/#1253 fix for ``publish_service``.

    The read-only ``get_me`` around the send is reversible — its timeout stays a
    plain failure — so a separate guard asserts that path still returns ``False``.
    """

    @staticmethod
    def _direct_send_notifier(mock_target_service, mock_client):
        mock_cm = AsyncMock()
        mock_cm.__aenter__ = AsyncMock(return_value=(mock_client, "+70001112233"))
        mock_cm.__aexit__ = AsyncMock(return_value=None)
        mock_target_service.use_client.return_value = mock_cm
        return Notifier(
            target_service=mock_target_service,
            admin_chat_id=789,
            notification_bundle=None,  # direct client.send_message path
        )

    @pytest.mark.anyio
    @pytest.mark.parametrize("error", [asyncio.TimeoutError, RelayDeliveryUnconfirmedError])
    async def test_send_timeout_reports_success_so_retry_does_not_duplicate(
        self, mock_target_service, caplog, error,
    ):
        """A timed-out send is an UNCONFIRMED delivery, not a failure: ``notify``
        returns ``True`` so a retrying caller does not re-send (issue #1239).

        Mutation-proven: dropping the ``except asyncio.TimeoutError`` branch that
        wraps only the send routes the timeout into the generic
        ``except Exception → return False`` handler, and this assertion fails.
        """
        mock_client = MagicMock()
        # A timed-out send raises TimeoutError exactly as asyncio.wait_for would
        # on expiry — the request may already be on its way to Telegram.
        mock_client.send_message = AsyncMock(side_effect=error)
        notifier = self._direct_send_notifier(mock_target_service, mock_client)

        with caplog.at_level("ERROR", logger="tg_agent.telegram.notifier"):
            result = await notifier.notify("Test message")

        assert result is True, (
            "a send timeout must be reported as an unconfirmed delivery (True), "
            "not a failure — otherwise a retry re-sends and duplicates (#1239)"
        )
        assert any("unconfirmed" in r.message.lower() for r in caplog.records), (
            "a timed-out send must be logged as an unconfirmed delivery"
        )
        # The breaker must NOT treat an unconfirmed delivery as a failure.
        assert notifier._breaker.fail_counter == 0
        assert notifier.is_degraded is False

    @pytest.mark.anyio
    async def test_send_message_not_wrapped_semantics_timeout_is_success(self, mock_target_service):
        """The timeout is kept as the guard against a forever-hung send
        (connection_retries=None), but the timed-out send is reported as a
        success so it is never re-sent. This is the whole approach-B contract.
        """
        mock_client = MagicMock()
        mock_client.send_message = AsyncMock(side_effect=asyncio.TimeoutError)
        notifier = self._direct_send_notifier(mock_target_service, mock_client)

        # Two consecutive timed-out sends: both unconfirmed → both success →
        # breaker never opens, so nothing is ever reported to callers as failed.
        assert await notifier.notify("a") is True
        assert await notifier.notify("b") is True
        assert notifier.is_degraded is False

    @pytest.mark.anyio
    async def test_reversible_get_me_timeout_stays_a_plain_failure(self, mock_target_service):
        """Regression: a timeout on the read-only ``get_me`` (reversible, nothing
        dispatched) must remain a plain failure (``notify`` → ``False``), NOT be
        mislabeled as an unconfirmed delivery. Only the irreversible send is
        treated as unconfirmed on timeout (#1239). Uses the bundle path so
        ``get_me`` is reached before any send.
        """
        bundle = MagicMock(spec=NotificationBundle)
        bundle.get_bot = AsyncMock(return_value=None)

        mock_client = MagicMock()
        mock_client.get_me = AsyncMock(side_effect=asyncio.TimeoutError)
        mock_client.send_message = AsyncMock(return_value=None)
        mock_cm = AsyncMock()
        mock_cm.__aenter__ = AsyncMock(return_value=(mock_client, "+70001112233"))
        mock_cm.__aexit__ = AsyncMock(return_value=None)
        mock_target_service.use_client.return_value = mock_cm

        notifier = Notifier(
            target_service=mock_target_service,
            admin_chat_id=789,
            notification_bundle=bundle,
        )
        notifier._cached_me_id = None  # force the get_me lookup

        result = await notifier.notify("Test message")

        assert result is False, "a get_me timeout is reversible and must stay a plain failure"
        mock_client.send_message.assert_not_awaited()

        assert result is False


# --- a remembered wait: a Bot API 429's retry_after (#2060), a Telegram refusal's wait (#2061) ---


_RATE_LIMITED_5S = {
    "ok": False,
    "error_code": 429,
    "description": "Too Many Requests: retry after 5",
    "parameters": {"retry_after": 5},
}
_DELIVERED = {"ok": True, "result": {"message_id": 7}}


@contextmanager
def _monotonic(value: float):
    with patch("tg_agent.telegram.notifier.time.monotonic", return_value=value):
        yield


def _bot_api_session(bodies: list[dict]) -> MagicMock:
    """A ClientSession double: every POST answers with the next body, in order."""
    contexts = []
    for body in bodies:
        response = AsyncMock()
        response.json.return_value = body
        context = AsyncMock()
        context.__aenter__.return_value = response
        context.__aexit__.return_value = None
        contexts.append(context)
    session = MagicMock()
    session.__aenter__.return_value = session
    session.__aexit__.return_value = None
    session.post.side_effect = contexts
    return session


def _offline_bot() -> NotificationBot:
    return NotificationBot(tg_user_id=123, bot_username="offline_bot", bot_token="123456:ABC-DEF")


def _cached_bot_notifier() -> tuple[Notifier, MagicMock]:
    """A Notifier that knows its recipient and its bot: every send is one Bot API POST."""
    bundle = MagicMock(spec=NotificationBundle)
    bundle.get_bot = AsyncMock(return_value=_offline_bot())
    notifier = Notifier(MagicMock(), 123, bundle)
    notifier._cached_me_id = 123
    return notifier, bundle


def _flood_wait(seconds: int) -> HandledFloodWaitError:
    return HandledFloodWaitError(
        FloodWaitInfo(
            operation="telegram_fetch_me",
            wait_seconds=seconds,
            next_available_at_utc=datetime.now(timezone.utc) + timedelta(seconds=seconds),
            detail=f"Flood wait {seconds}s",
        )
    )


def _cold_notifier(mock_target_service, error: BaseException, **breaker_kwargs) -> Notifier:
    """A Notifier without a bot: it needs the Telegram client, and the client raises ``error``."""
    bundle = MagicMock(spec=NotificationBundle)
    bundle.get_bot = AsyncMock(return_value=None)
    mock_client = MagicMock()
    mock_client.get_me = AsyncMock(side_effect=error)
    mock_cm = AsyncMock()
    mock_cm.__aenter__ = AsyncMock(return_value=(mock_client, "+70001112233"))
    mock_cm.__aexit__ = AsyncMock(return_value=None)
    mock_target_service.use_client.return_value = mock_cm
    return Notifier(mock_target_service, 789, bundle, **breaker_kwargs)


class TestNotifierBotApiRetryAfter:
    """A Bot API 429 names its wait in ``parameters.retry_after`` (#2060).

    The notifier remembers it as a deadline: until it passes no send reaches
    HTTP, none is reported as delivered, and none is a breaker failure. The old
    code sent again at once, collected another 429, and three of them opened the
    breaker for an hour over a five-second limit.
    """

    @pytest.mark.anyio
    async def test_no_send_reaches_the_bot_before_retry_after_expires(self):
        notifier, _bundle = _cached_bot_notifier()
        session = _bot_api_session([_RATE_LIMITED_5S, _DELIVERED])

        with patch("tg_agent.telegram.notifier.aiohttp.ClientSession", return_value=session):
            with _monotonic(1000.0):
                assert await notifier.notify("refused") is False
            with _monotonic(1004.9):
                assert await notifier.notify("inside the window") is False
                assert await notifier.notify("still inside") is False
                assert session.post.call_count == 1
            with _monotonic(1005.0):
                assert await notifier.notify("after the window") is True

        assert session.post.call_count == 2

    @pytest.mark.anyio
    async def test_without_a_429_every_notification_is_sent_once(self):
        notifier, _bundle = _cached_bot_notifier()
        session = _bot_api_session([_DELIVERED] * 3)

        with patch("tg_agent.telegram.notifier.aiohttp.ClientSession", return_value=session):
            for text in ("first", "second", "third"):
                assert await notifier.notify(text) is True

        assert session.post.call_count == 3

    @pytest.mark.anyio
    async def test_rate_limited_sends_are_waits_not_breaker_failures(self):
        notifier, _bundle = _cached_bot_notifier()
        one_second = {**_RATE_LIMITED_5S, "parameters": {"retry_after": 1}}
        session = _bot_api_session([one_second] * 3 + [_DELIVERED])

        with patch("tg_agent.telegram.notifier.aiohttp.ClientSession", return_value=session):
            for start in (1000.0, 1002.0, 1004.0):
                with _monotonic(start):
                    assert await notifier.notify("x") is False
            assert notifier.is_degraded is False
            with _monotonic(1006.0):
                assert await notifier.notify("x") is True

        assert session.post.call_count == 4

    @pytest.mark.anyio
    async def test_retry_after_sec_counts_down_the_open_window(self):
        notifier, _bundle = _cached_bot_notifier()
        session = _bot_api_session([_RATE_LIMITED_5S])

        with patch("tg_agent.telegram.notifier.aiohttp.ClientSession", return_value=session):
            with _monotonic(1000.0):
                await notifier.notify("refused")
                assert notifier.retry_after_sec == 5.0
            with _monotonic(1003.0):
                assert notifier.retry_after_sec == 2.0
            with _monotonic(1006.0):
                assert notifier.retry_after_sec == 0.0

    @pytest.mark.anyio
    async def test_429_answer_raises_the_wait_it_names(self):
        from tg_agent.telegram.notifier import _BotApiRateLimitedError

        session = _bot_api_session([_RATE_LIMITED_5S])

        with patch("tg_agent.telegram.notifier.aiohttp.ClientSession", return_value=session):
            with pytest.raises(_BotApiRateLimitedError) as caught:
                await _send_via_bot_api("123456:ABC-DEF", 789, "Test message")

        assert caught.value.retry_after_sec == 5

    @pytest.mark.anyio
    async def test_429_without_retry_after_is_a_plain_failure(self):
        session = _bot_api_session([{"ok": False, "error_code": 429, "description": "Too Many Requests"}])

        with patch("tg_agent.telegram.notifier.aiohttp.ClientSession", return_value=session):
            assert await _send_via_bot_api("123456:ABC-DEF", 789, "Test message") is False


class TestNotifierTelegramRefusal:
    """A Telegram refusal that names its wait pauses the Telegram leg (#2061).

    The draft alert of a cold notifier is lost while the account's reads are
    flooded: ``get_me`` is refused, ``notify`` answers ``False``, and nothing
    keeps the alert. The wait the refusal names is now remembered — the leg is
    not walked into again before it ends, and ``retry_after_sec`` tells a caller
    when to come back.
    """

    @pytest.mark.anyio
    @pytest.mark.parametrize(
        "refusal",
        [TelegramRateLimitedError("+70001112233", "default", 7.0), _flood_wait(7)],
        ids=["local-guard", "telegram-floodwait"],
    )
    async def test_a_refusal_that_names_its_wait_pauses_the_telegram_leg(
        self, mock_target_service, refusal
    ):
        notifier = _cold_notifier(mock_target_service, refusal)

        with _monotonic(1000.0):
            assert await notifier.notify("first") is False
            assert notifier.retry_after_sec == 7.0
            assert await notifier.notify("inside the wait") is False
            assert mock_target_service.use_client.call_count == 1
        assert notifier._breaker.fail_counter == 0

        with _monotonic(1007.0):
            assert await notifier.notify("after the wait") is False
        assert mock_target_service.use_client.call_count == 2

    @pytest.mark.anyio
    async def test_a_failure_that_names_no_wait_stays_a_breaker_failure(self, mock_target_service):
        notifier = _cold_notifier(mock_target_service, RuntimeError("Connection failed"))

        assert await notifier.notify("x") is False

        assert notifier.retry_after_sec == 0.0
        assert notifier._breaker.fail_counter == 1

    @pytest.mark.anyio
    async def test_retry_after_sec_names_the_open_breaker_cooldown(self, mock_target_service):
        notifier = _cold_notifier(
            mock_target_service,
            RuntimeError("account deleted"),
            failure_threshold=2,
            cooldown_seconds=100.0,
        )

        with _monotonic(1000.0):
            await notifier.notify("a")
            await notifier.notify("b")
            assert notifier.is_degraded is True
            assert notifier.retry_after_sec == 100.0
        with _monotonic(1050.0):
            assert notifier.retry_after_sec == 50.0

    @pytest.mark.anyio
    async def test_a_telegram_pause_does_not_hold_back_a_cached_bot_send(self, mock_target_service):
        """The control of #2061: with the recipient already known, the same FloodWait
        costs nothing — the Bot API leg needs no Telegram client."""
        bundle = MagicMock(spec=NotificationBundle)
        bundle.get_bot = AsyncMock(return_value=None)
        mock_client = MagicMock()
        mock_client.get_me = AsyncMock(return_value=SimpleNamespace(id=123))
        mock_client.send_message = AsyncMock(side_effect=_flood_wait(300))
        mock_cm = AsyncMock()
        mock_cm.__aenter__ = AsyncMock(return_value=(mock_client, "+70001112233"))
        mock_cm.__aexit__ = AsyncMock(return_value=None)
        mock_target_service.use_client.return_value = mock_cm
        notifier = Notifier(mock_target_service, 789, bundle)
        session = _bot_api_session([_DELIVERED])

        with _monotonic(1000.0):
            # No bot yet: the direct send is flooded and pauses the Telegram leg.
            assert await notifier.notify("direct send") is False
            assert notifier.retry_after_sec == 300.0
            bundle.get_bot = AsyncMock(return_value=_offline_bot())
            with patch(
                "tg_agent.telegram.notifier.aiohttp.ClientSession", return_value=session
            ):
                assert await notifier.notify("over the Bot API") is True

        assert session.post.call_count == 1


class TestNotifierCooldownSurvivesRestart:
    """A remembered wait outlives the process that learned it (#2103).

    Two processes, one settings store: the first collects a Bot API 429 and
    persists the window; the second — the restarted worker — must not send
    into the still-open window.
    """

    @staticmethod
    def _settings_bundle(get_setting_return=None) -> tuple[MagicMock, list]:
        bundle = MagicMock(spec=NotificationBundle)
        bundle.get_bot = AsyncMock(return_value=_offline_bot())
        bundle.get_setting = AsyncMock(return_value=get_setting_return)
        bundle.set_setting = AsyncMock()
        return bundle

    @pytest.mark.anyio
    async def test_a_429_window_is_persisted_for_the_next_process(self):
        bundle = self._settings_bundle()
        notifier = Notifier(MagicMock(), 123, bundle)
        notifier._cached_me_id = 123
        session = _bot_api_session([_RATE_LIMITED_5S])

        with patch("tg_agent.telegram.notifier.aiohttp.ClientSession", return_value=session):
            assert await notifier.notify("refused") is False

        bundle.set_setting.assert_awaited_once()
        key, value = bundle.set_setting.await_args.args
        assert key == "notification_bot_api_retry_until"
        deadline = datetime.fromisoformat(value)
        assert deadline.tzinfo is not None
        remaining = deadline.timestamp() - datetime.now(timezone.utc).timestamp()
        assert 4.0 < remaining <= 5.0

    @pytest.mark.anyio
    async def test_a_restarted_worker_does_not_send_into_a_persisted_window(self):
        # Process 1: the 429 names 300s and the wait is written to settings.
        first = self._settings_bundle()
        n1 = Notifier(MagicMock(), 123, first)
        n1._cached_me_id = 123
        session1 = _bot_api_session([{**_RATE_LIMITED_5S, "parameters": {"retry_after": 300}}])
        with patch("tg_agent.telegram.notifier.aiohttp.ClientSession", return_value=session1):
            assert await n1.notify("refused") is False
        key, stored = first.set_setting.await_args.args

        # Process 2 (the restart): the same settings store answers the deadline.
        second = self._settings_bundle()
        second.get_setting = AsyncMock(side_effect=lambda k: stored if k == key else None)
        n2 = Notifier(MagicMock(), 123, second)
        n2._cached_me_id = 123
        session2 = _bot_api_session([_DELIVERED])

        with patch("tg_agent.telegram.notifier.aiohttp.ClientSession", return_value=session2):
            assert await n2.notify("still inside the window") is False
            assert session2.post.call_count == 0

        assert n2.retry_after_sec > 290.0

    @pytest.mark.anyio
    async def test_an_expired_persisted_wait_sends_at_once(self):
        stale = (datetime.now(timezone.utc) - timedelta(seconds=30)).isoformat()
        bundle = self._settings_bundle()
        bundle.get_setting = AsyncMock(return_value=stale)
        notifier = Notifier(MagicMock(), 123, bundle)
        notifier._cached_me_id = 123
        session = _bot_api_session([_DELIVERED])

        with patch("tg_agent.telegram.notifier.aiohttp.ClientSession", return_value=session):
            assert await notifier.notify("window is over") is True

        assert session.post.call_count == 1

    @pytest.mark.anyio
    async def test_a_telegram_refusal_wait_is_persisted_too(self, mock_target_service):
        bundle = self._settings_bundle()
        notifier = _cold_notifier(mock_target_service, _flood_wait(300))
        notifier._notification_bundle = bundle

        assert await notifier.notify("refused") is False

        bundle.set_setting.assert_awaited_once()
        key, value = bundle.set_setting.await_args.args
        assert key == "notification_telegram_paused_until"
        remaining = datetime.fromisoformat(value).timestamp() - datetime.now(timezone.utc).timestamp()
        assert 299.0 < remaining <= 300.0

    @pytest.mark.anyio
    async def test_without_a_bundle_nothing_is_persisted(self):
        notifier = Notifier(MagicMock(), 123, None)

        assert await notifier.notify("x") is False  # no client configured — plain failure
        assert notifier._persisted_waits_loaded is True
