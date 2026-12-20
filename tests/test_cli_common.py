"""Tests for CLI common utilities."""
from __future__ import annotations

from unittest.mock import MagicMock

import pytest
import typer

from tg_agent.cli.commands.common import positive_id, requested_ids, resolve_channel, resolve_date_bounds


def test_resolve_channel_by_pk():
    """Test resolve channel by primary key."""
    channels = [
        MagicMock(id=1, channel_id=100, username="channel1"),
        MagicMock(id=2, channel_id=200, username="channel2"),
    ]
    result = resolve_channel(channels, "1")
    assert result.id == 1


def test_resolve_channel_by_channel_id():
    """Test resolve channel by channel_id."""
    channels = [
        MagicMock(id=1, channel_id=100, username="channel1"),
        MagicMock(id=2, channel_id=200, username="channel2"),
    ]
    result = resolve_channel(channels, "200")
    assert result.channel_id == 200


def test_resolve_channel_by_username():
    """Test resolve channel by username."""
    channels = [
        MagicMock(id=1, channel_id=100, username="channel1"),
        MagicMock(id=2, channel_id=200, username="channel2"),
    ]
    result = resolve_channel(channels, "@channel1")
    assert result.username == "channel1"


def test_resolve_channel_by_username_without_at():
    """Test resolve channel by username without @."""
    channels = [
        MagicMock(id=1, channel_id=100, username="channel1"),
        MagicMock(id=2, channel_id=200, username="channel2"),
    ]
    result = resolve_channel(channels, "channel2")
    assert result.username == "channel2"


@pytest.mark.parametrize(
    ("stored", "given"),
    [
        (1001900183, "-1001001900183"),  # bare row, Telegram's marked spelling (#2358)
        (-1001001900183, "1001900183"),  # a row kept under the marked form, bare spelling
        (-850, "-850"),  # a small negative id is found by its own spelling, as before
        (-850, "850"),  # … and by its bare form: both sides go through bare_channel_id
        (1001900183, "1001900183"),  # the plain exact match
    ],
)
def test_resolve_channel_compares_the_id_on_both_sides(stored, given):
    """One rule for a channel id (#2358): the row's id and the given number are
    both taken through ``bare_channel_id`` — never a prefix stripped by string —
    so a row stored under a small negative id is still found the way it was."""
    channels = [MagicMock(id=7, channel_id=stored, username=None)]
    assert resolve_channel(channels, given) is channels[0]


def test_resolve_channel_keeps_the_pk_precedence():
    """A numeric identifier that names a pk is that row, marked or not."""
    channels = [
        MagicMock(id=900, channel_id=1001900183, username=None),
        MagicMock(id=8, channel_id=900, username=None),
    ]
    assert resolve_channel(channels, "900") is channels[0]


@pytest.mark.parametrize(
    ("channel_id", "keys"),
    [
        (-1001001900183, [-1001001900183, 1001900183, -1001900183]),
        (1001900183, [1001900183, -1001900183, -1001001900183]),
        (-850, [-850, 850, -1000000000850]),
        (850, [850, -850, -1000000000850]),
    ],
)
def test_channel_id_keys_list_every_spelling_of_one_channel(channel_id, keys):
    """The store-lookup keys are the spellings ``same_channel_id`` equates with the
    given id, the given one first; each key's own bare form is the given id's."""
    from tg_agent.cli.commands.common import channel_id_keys, same_channel_id
    from tg_agent.parsers import bare_channel_id

    found = channel_id_keys(channel_id)
    assert found == keys
    assert all(bare_channel_id(key) == bare_channel_id(channel_id) for key in found)
    assert all(same_channel_id(key, channel_id) for key in found)


def test_resolve_channel_not_found():
    """Test resolve channel not found."""
    channels = [
        MagicMock(id=1, channel_id=100, username="channel1"),
    ]
    result = resolve_channel(channels, "999")
    assert result is None


def test_resolve_channel_username_not_found():
    """Test resolve channel by username not found."""
    channels = [
        MagicMock(id=1, channel_id=100, username="channel1"),
    ]
    result = resolve_channel(channels, "@nonexistent")
    assert result is None


def test_resolve_channel_case_insensitive():
    """Test resolve channel is case insensitive."""
    channels = [
        MagicMock(id=1, channel_id=100, username="TestChannel"),
    ]
    result = resolve_channel(channels, "@testchannel")
    assert result is not None


def test_resolve_channel_no_username():
    """Test resolve channel with no username."""
    channels = [
        MagicMock(id=1, channel_id=100, username=None),
    ]
    result = resolve_channel(channels, "@nonexistent")
    assert result is None


# resolve_date_bounds (#1593)


def test_resolve_date_bounds_normalizes_relaxed_dates():
    """2026-10-5 ≡ 2026-10-05: relaxed day/month get canonicalized (#1593)."""
    assert resolve_date_bounds("2026-10-5", "2026-10-9") == ("2026-10-05", "2026-10-09")


def test_resolve_date_bounds_passes_canonical_and_none_through():
    assert resolve_date_bounds("2026-10-05", None) == ("2026-10-05", None)


def test_resolve_date_bounds_rejects_garbage():
    """Non-date input becomes a usage error, never a silent wrong window (#1593)."""
    with pytest.raises(typer.BadParameter):
        resolve_date_bounds("yesterday", None)
    with pytest.raises(typer.BadParameter):
        resolve_date_bounds(None, "2026-13-45")


def test_resolve_date_bounds_equivalent_tz_offsets_match_utc():
    """Equivalent instants with different offsets normalize to UTC (#1666).

    Bounds are compared as ISO TEXT against stored ``m.date`` values, so
    ``13:00+03:00`` must render as ``10:00+00:00`` — the raw offset breaks the
    lexicographic SQL comparison and silently drops the boundary message.
    """
    assert resolve_date_bounds("2026-10-20T13:00:00+03:00", "2026-10-20T18:00:00+05:00") == (
        "2026-10-20T10:00:00+00:00",
        "2026-10-20T13:00:00+00:00",
    )


# resolve_date_bounds — a window that ends before it starts (#2321)


@pytest.mark.parametrize(
    ("date_from", "date_to"),
    [
        ("2026-12-12", "2026-12-10"),  # the issue's own steps
        ("2026-12-12", "2026-12-11"),  # adjacent days: no message date lies in both
        ("2026-12-11", "2026-12-10T23:59:59"),  # the last instant of the earlier day
        ("2026-12-10T12:00:00", "2026-12-10T11:00:00"),  # datetimes on the same day
        ("2026-12-10T13:00:00+03:00", "2026-12-10T09:59:00+00:00"),  # reversed across offsets
        ("2026-10-5", "2026-10-4"),  # relaxed spelling before canonicalization
    ],
)
def test_resolve_date_bounds_rejects_a_reversed_window(date_from, date_to):
    """``--date-from`` after ``--date-to`` is an invalid request, not an empty project:
    the pair is compared after parsing, as the one bound each side of it is (#2321)."""
    with pytest.raises(typer.BadParameter) as raised:
        resolve_date_bounds(date_from, date_to)
    assert "--date-from" in str(raised.value)
    assert "--date-to" in str(raised.value)


def test_resolve_date_bounds_reversed_window_names_the_canonical_bounds():
    """The reason carries both bounds as the command would have read them."""
    with pytest.raises(typer.BadParameter) as raised:
        resolve_date_bounds("2026-10-5", "2026-10-4")
    assert "2026-10-05" in str(raised.value)
    assert "2026-10-04" in str(raised.value)


@pytest.mark.parametrize(
    ("date_from", "date_to"),
    [
        ("2026-12-10", "2026-12-10"),  # one day: the window the issue's program meant
        ("2026-12-10", "2026-12-11"),
        ("2026-12-10T12:00:00", "2026-12-10"),  # the afternoon of a whole-day upper bound
        ("2026-12-10", "2026-12-10T00:00:00"),  # from the day's start to its first instant
        ("2026-12-10T10:00:00+00:00", "2026-12-10T13:00:00+03:00"),  # one instant, spelled twice
    ],
)
def test_resolve_date_bounds_keeps_a_window_that_holds_something(date_from, date_to):
    """Equality is a one-instant or one-day window, and a date-only ``--date-to`` covers
    its whole day (#1593) — neither is reversed."""
    resolve_date_bounds(date_from, date_to)


def test_resolve_date_bounds_comparisons_never_reach_a_garbage_pair():
    """Each bound is still validated on its own first: a malformed one is named alone
    (#1593), never reported as a reversed window."""
    with pytest.raises(typer.BadParameter) as raised:
        resolve_date_bounds("2026-12-12", "2026-13-45")
    assert "--date-to" in str(raised.value)
    assert "2026-12-12" not in str(raised.value)


# requested_ids (#1965, #2354)


def test_requested_ids_collapses_a_repeated_id_keeping_order():
    """#2354: an id named twice is one thing asked for — it keeps its first
    place, across the comma-separated and the space-separated spellings alike."""
    assert requested_ids(["7,3,7,3,5"], cast=positive_id, what="message ID") == [7, 3, 5]
    assert requested_ids(["-100111", "-100222", "-100111"], cast=int, what="dialog ID") == [
        -100111,
        -100222,
    ]
    # Another spelling of the same id is the same id.
    assert requested_ids(["007", "7"], cast=positive_id, what="message ID") == [7]


def test_requested_ids_still_refuses_the_whole_list_on_a_typo(capsys):
    """#1965 stands: a token that does not parse refuses everything, wherever
    it stands — the collapse must not hide it behind an id that came before."""
    with pytest.raises(typer.Exit) as excinfo:
        requested_ids(["7,7,abc"], cast=positive_id, what="message ID")
    assert excinfo.value.exit_code == 1
    assert "Invalid message ID: 'abc': nothing was done." in capsys.readouterr().err


# sync_prompt — Ctrl-C-safe stdin reads for confirmation gates (#1590)


def test_sync_prompt_returns_the_typed_answer(monkeypatch):
    monkeypatch.setattr("builtins.input", lambda _p: "y")
    from tg_agent.cli.commands.common import sync_prompt

    assert sync_prompt("Continue? [y/N] ") == "y"


def test_sync_prompt_installs_default_sigint_handler_while_reading(monkeypatch):
    """While blocked in input(), the first Ctrl-C must raise KeyboardInterrupt
    immediately — asyncio.Runner's task-cancelling handler cannot unblock a
    sync read, which left the process hanging with open aiosqlite threads."""
    import signal

    from tg_agent.cli.commands.common import sync_prompt

    seen = {}

    def fake_input(_p):
        seen["handler"] = signal.getsignal(signal.SIGINT)
        return "n"

    monkeypatch.setattr("builtins.input", fake_input)
    original = signal.getsignal(signal.SIGINT)
    try:
        sync_prompt("Continue? [y/N] ")
        assert seen["handler"] is signal.default_int_handler
    finally:
        assert signal.getsignal(signal.SIGINT) is original


def test_sync_prompt_restores_previous_handler(monkeypatch):
    import signal

    from tg_agent.cli.commands.common import sync_prompt

    def sentinel_handler(signum, frame):  # pragma: no cover - never fired in-test
        raise AssertionError

    monkeypatch.setattr("builtins.input", lambda _p: "y")
    previous = signal.getsignal(signal.SIGINT)
    signal.signal(signal.SIGINT, sentinel_handler)
    try:
        sync_prompt("Continue? [y/N] ")
        assert signal.getsignal(signal.SIGINT) is sentinel_handler
    finally:
        signal.signal(signal.SIGINT, previous)
