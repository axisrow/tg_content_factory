"""Tests for src/telegram/utils.py"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest

from tg_agent.telegram.utils import normalize_utc


@pytest.mark.anyio
async def test_normalize_utc_none_returns_none():
    """None input returns None."""
    assert normalize_utc(None) is None


@pytest.mark.anyio
async def test_normalize_utc_naive_treated_as_utc():
    """Naive datetime gets UTC tzinfo."""
    naive = datetime(2024, 3, 15, 10, 30, 45, tzinfo=timezone.utc).replace(tzinfo=None)
    result = normalize_utc(naive)

    assert result is not None
    assert result.tzinfo == timezone.utc
    assert result.year == 2024
    assert result.month == 3
    assert result.day == 15
    assert result.hour == 10
    assert result.minute == 30
    assert result.second == 45


@pytest.mark.anyio
async def test_normalize_utc_aware_converted():
    """Non-UTC timezone converted to UTC."""
    # Create datetime in UTC+5
    tz_plus5 = timezone(timedelta(hours=5))
    aware = datetime(2024, 3, 15, 15, 30, 45, tzinfo=tz_plus5)
    result = normalize_utc(aware)

    assert result is not None
    assert result.tzinfo == timezone.utc
    # 15:30 UTC+5 = 10:30 UTC
    assert result.hour == 10
    assert result.minute == 30


@pytest.mark.anyio
async def test_normalize_utc_already_utc():
    """Already-UTC datetime returned as-is."""
    utc_dt = datetime(2024, 3, 15, 10, 30, 45, tzinfo=timezone.utc)
    result = normalize_utc(utc_dt)

    assert result == utc_dt


@pytest.mark.anyio
async def test_normalize_utc_preserves_values():
    """Time components unchanged after conversion from naive."""
    naive = datetime(2024, 12, 31, 23, 59, 59, 999999, tzinfo=timezone.utc).replace(tzinfo=None)
    result = normalize_utc(naive)

    assert result is not None
    assert result.year == 2024
    assert result.month == 12
    assert result.day == 31
    assert result.hour == 23
    assert result.minute == 59
    assert result.second == 59
    assert result.microsecond == 999999


@pytest.mark.parametrize(
    ("value", "out_of_range"),
    [
        pytest.param(None, False, id="not-given"),
        pytest.param(0, False, id="zero"),
        pytest.param(-5, False, id="negative"),
        pytest.param(2**31 - 2, False, id="last-cursor-the-wire-carries"),
        pytest.param(2**31 - 1, True, id="range-top"),
        pytest.param(2**40, True, id="future-id"),
    ],
)
def test_message_id_out_of_range_judges_the_top_of_the_wire_range(value, out_of_range):
    """#2319: an id at or above 2**31 - 1 cannot be sent and names no message; a
    cursor one below it still goes out (Telethon sends it as ``min_id + 1``)."""
    from tg_agent.telegram.utils import message_id_out_of_range

    assert message_id_out_of_range(value) is out_of_range
