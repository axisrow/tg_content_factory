"""Tests for chat-filter token normalization (audit #835/7)."""

from __future__ import annotations

from tg_agent.utils.search_query_chat_filter import _normalize_token, parse_chat_filter


def test_private_chat_link_normalizes_to_bare_positive_id():
    # channel_id is stored bare-positive in the DB; a -100 prefix never matched,
    # so the private-chat filter silently found nothing.
    assert _normalize_token("t.me/c/1234567890") == "1234567890"
    assert _normalize_token("https://t.me/c/1234567890/55") == "1234567890"


def test_public_username_link_still_normalizes_to_username():
    assert _normalize_token("t.me/somechannel") == "somechannel"


def test_at_username_normalizes():
    assert _normalize_token("@somechannel") == "somechannel"


def test_negative_ids_are_read_as_the_bare_channel_id():
    """A basic group's ``-<id>`` names the bare id as the marked form does, and
    the two spellings of one id are one token (#2029)."""
    assert parse_chat_filter("-123456789").numeric_values == (123456789,)
    assert parse_chat_filter("1234567890, -1001234567890").numeric_values == (1234567890,)
