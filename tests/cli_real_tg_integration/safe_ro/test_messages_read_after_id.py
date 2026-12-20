import json

import pytest

from tg_agent.parsers import marked_channel_id

pytestmark = pytest.mark.real_tg_safe

#: The keys of the live JSON envelope: the cursor pair of #1872, then the chat (#2360).
_ENVELOPE_KEYS = {"messages", "newest_id", "has_more", "dialog_id", "dialog_type", "dialog_title"}


def _assert_names_the_chat(envelope, channel_id: int) -> None:
    """The envelope names the chat it read (#2360): the marked id — the form
    `dialogs export-history` uses — with a type and, where one is at hand, a title."""
    assert envelope["dialog_id"] == marked_channel_id(channel_id)
    assert isinstance(envelope["dialog_type"], str) and envelope["dialog_type"]
    assert envelope["dialog_title"] is None or isinstance(envelope["dialog_title"], str)


@pytest.mark.timeout(240)
def test_messages_read_after_id_json_forward_cursor(run_cli, assert_cli_ok, live_channel):
    """`--after-id` forward cursor over live JSON output (#1872).

    Read-only. The envelope must carry the cursor pair and name the chat it
    read (#2360); a page bounded by a future id (2**40) is a clean empty read
    that names the same chat, never an error.
    """
    pk, channel_id = live_channel
    first = run_cli(
        "messages", "read", pk, "--live", "--limit", "3",
        "--format", "json", timeout=180,
    )
    assert_cli_ok(first)
    envelope = json.loads(first.stdout)
    assert set(envelope) == _ENVELOPE_KEYS
    newest = envelope["newest_id"]
    assert newest is None or isinstance(newest, int)
    _assert_names_the_chat(envelope, int(channel_id))

    follow = run_cli(
        "messages", "read", pk, "--live", "--after-id", str(newest or 0),
        "--format", "json", timeout=180,
    )
    assert_cli_ok(follow)
    follow_envelope = json.loads(follow.stdout)
    ids = [m["id"] for m in follow_envelope["messages"]]
    assert ids == sorted(ids)
    assert all(m["id"] > (newest or 0) for m in follow_envelope["messages"])
    assert follow_envelope["has_more"] in (True, False)
    _assert_names_the_chat(follow_envelope, int(channel_id))

    empty = run_cli(
        "messages", "read", pk, "--live", "--after-id", str(2**40),
        "--format", "json", timeout=180,
    )
    assert_cli_ok(empty)
    assert json.loads(empty.stdout) == {
        "messages": [], "newest_id": None, "has_more": False,
        "dialog_id": envelope["dialog_id"],
        "dialog_type": envelope["dialog_type"],
        "dialog_title": envelope["dialog_title"],
    }
