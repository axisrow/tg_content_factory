"""`dialogs sent-list`: the sent-messages registry with message links, end to end (#2122).

Fake/harness only: no live Telegram, a tmp-dir DB through ``cli_env``, the
production Typer ``app`` over ``CliRunner``.
"""

from __future__ import annotations

import asyncio
import json
import re
from datetime import datetime, timezone
from unittest.mock import AsyncMock, patch

from typer.testing import CliRunner

from tests.helpers import plain_terminal_text

# The link builder is reached through its module: before the command existed, each
# test below went red on its own, not with one import error at collection.
from tg_agent.cli.commands import dialogs
from tg_agent.cli.typer_app import app
from tg_agent.models import Channel, Message

#: Bare ids as the catalogs keep them; the registry stores each one as ``-100<bare>``.
FORUM = 2000000000  # a tracked forum supergroup
NEWS = 2000000001  # a tracked channel
GROUP = 2000000002  # the discussion group of NEWS: comment rows land here
CHAT = 2000000003  # a public supergroup only an account's dialog cache knows
CLOSED = 2000000004  # a supergroup without a username
PHONE, OTHER = "+7001", "+7999"

#: The JSON schema: every item carries exactly these keys, in this order.
FIELDS = (
    "message_id", "chat_id", "chat_type", "username", "title", "topic_id", "url",
    "phone", "source", "ref", "recipient", "sent_at", "deleted_at", "text", "text_truncated",
    "media_type",
)


def _mark(bare: int) -> int:
    return int(f"-100{bare}")


def _send(db, chat_id, message_id, **kwargs) -> None:
    """One registry row; ``chat_id`` is a bare id, ``None`` for a DM."""
    kwargs.setdefault("chat_type", "channel")
    kwargs.setdefault("source", "dialogs_send")
    kwargs.setdefault("text", "Thanks, that cleared it up!")
    asyncio.run(
        db.repos.sent_messages.record_many(
            PHONE, None if chat_id is None else _mark(chat_id), [message_id], **kwargs
        )
    )


def _seed(db) -> None:
    """Six sends, newest first, one per address shape a link can take."""
    for channel in (
        Channel(channel_id=FORUM, title="Forum Club", username="forumclub", channel_type="forum"),
        Channel(channel_id=NEWS, title="News", username="somenews", linked_chat_id=GROUP),
        Channel(channel_id=CLOSED, title="Closed club"),
    ):
        asyncio.run(db.add_channel(channel))
    # The collected copy of the reply: where the registry row learns its topic.
    asyncio.run(
        db.insert_message(
            Message(
                channel_id=FORUM, message_id=700684, text="Thanks, that cleared it up!",
                date=datetime.now(timezone.utc), topic_id=600353,
            )
        )
    )
    asyncio.run(
        db.repos.dialog_cache.replace_dialogs(
            OTHER,
            [{"channel_id": CHAT, "title": "Hobby chat", "username": "hobbychat", "channel_type": "supergroup"}],
        )
    )
    _send(db, FORUM, 700684, sent_at=datetime(2026, 12, 4, 12, tzinfo=timezone.utc))
    _send(db, NEWS, 77, sent_at=datetime(2026, 12, 4, 11, tzinfo=timezone.utc))
    _send(db, GROUP, 910, chat_type="comment", recipient="@somenews", ref="77",
          sent_at=datetime(2026, 12, 4, 10, tzinfo=timezone.utc))
    _send(db, CHAT, 5, sent_at=datetime(2026, 12, 3, 12, tzinfo=timezone.utc))
    _send(db, CLOSED, 6, sent_at=datetime(2026, 12, 3, 11, tzinfo=timezone.utc))
    _send(db, None, 7, chat_type="dm", source="dm_draft", recipient="@friend", text=None,
          sent_at=datetime(2026, 12, 3, 10, tzinfo=timezone.utc))


def _run(cli_env, *argv):
    # The command body closes the DB in its ``finally``; one DB for every call of a test.
    with patch.object(cli_env, "close", new=AsyncMock()):
        return CliRunner().invoke(app, ["dialogs", "sent-list", *argv])


def _items(cli_env, *argv) -> list[dict]:
    result = _run(cli_env, "--format", "json", *argv)
    assert result.exit_code == 0, result.output
    return json.loads(result.stdout)


def _ids(cli_env, *argv) -> list[int]:
    return [item["message_id"] for item in _items(cli_env, *argv)]


def _by_id(items: list[dict], message_id: int) -> dict:
    return next(item for item in items if item["message_id"] == message_id)


def _flat(rendered: str) -> str:
    """A usage error as a person reads it: no colour, the box drawn as spaces, one line.

    Typer renders the error as a Rich panel: wrapped at the console's width and
    coloured under CI, a phrase is split across two lines with a border and ANSI
    resets between its words — a raw ``in`` on the rendering holds at one width
    and fails at another (#2321).
    """
    text = re.sub(r"\x1b\[[0-?]*[ -/]*[@-~]", "", rendered)  # any CSI escape
    return " ".join(re.sub(r"[\u2500-\u257f]", " ", text).split())  # box drawing


# --------------------------------------------------------------------------- #
# the link of one registry row
# --------------------------------------------------------------------------- #


def _row(**overrides) -> dict:
    row = {"message_id": 700684, "chat_id": _mark(FORUM), "chat_type": "channel",
           "username": "forumclub", "topic_id": None, "ref": None}
    return row | overrides


def test_a_channel_post_is_linked_by_username_and_message_id():
    assert dialogs.sent_message_url(_row()) == "https://t.me/forumclub/700684"


def test_a_forum_message_names_its_topic_between_the_two():
    assert dialogs.sent_message_url(_row(topic_id=600353)) == "https://t.me/forumclub/600353/700684"


def test_the_general_topic_is_linked_like_a_plain_message():
    assert dialogs.sent_message_url(_row(topic_id=1)) == "https://t.me/forumclub/700684"


def test_a_comment_is_linked_under_the_post_it_answers():
    row = _row(chat_type="comment", ref="77", message_id=910)
    assert dialogs.sent_message_url(row) == "https://t.me/forumclub/77/910"


def test_a_ref_on_an_ordinary_send_is_not_a_thread():
    """A row may keep a numeric reference of its own in ``ref``: no thread to link to."""
    assert dialogs.sent_message_url(_row(ref="77")) == "https://t.me/forumclub/700684"


def test_a_comment_whose_ref_is_not_an_id_gets_the_plain_link():
    row = _row(chat_type="comment", ref="run:12", message_id=910)
    assert dialogs.sent_message_url(row) == "https://t.me/forumclub/910"


def test_a_chat_without_a_username_has_no_link():
    assert dialogs.sent_message_url(_row(username=None)) is None
    assert dialogs.sent_message_url(_row(username="")) is None


# --------------------------------------------------------------------------- #
# the command over the production app
# --------------------------------------------------------------------------- #


def test_the_table_lists_every_send_with_its_link(cli_env):
    _seed(cli_env)

    result = _run(cli_env)

    assert result.exit_code == 0, result.output
    lines = result.stdout.splitlines()
    assert "Sent messages: 6" in lines[0]
    assert "https://t.me/forumclub/600353/700684" in result.stdout
    reply = next(line for line in lines if "700684" in line)
    # date, chat, message, topic, phone, source, link, text — one line per send.
    for cell in ("2026-12-04 12:00 UTC", "@forumclub", "600353", PHONE, "dialogs_send", "Thanks, that cleared it up!"):
        assert cell in reply, reply
    assert "https://t.me/somenews/77/910" in result.stdout
    assert "https://t.me/hobbychat/5" in result.stdout


def test_a_private_chat_shows_its_bare_id_and_a_dm_has_no_address(cli_env):
    _seed(cli_env)

    result = _run(cli_env)

    assert result.exit_code == 0, result.output
    lines = result.stdout.splitlines()
    closed = next(line for line in lines if "Closed club" in line)
    # The chat has a title but no public address: the bare id stands in for the link.
    assert str(CLOSED) in closed.split() and "t.me" not in closed
    dm = next(line for line in lines if "@friend" in line)
    assert "t.me" not in dm


def test_json_is_one_stable_schema(cli_env):
    _seed(cli_env)

    items = _items(cli_env)

    assert [item["message_id"] for item in items] == [700684, 77, 910, 5, 6, 7]
    for item in items:
        assert tuple(item) == FIELDS
    assert _by_id(items, 700684) == {
        "message_id": 700684,
        "chat_id": _mark(FORUM),
        "chat_type": "channel",
        "username": "forumclub",
        "title": "Forum Club",
        "topic_id": 600353,
        "url": "https://t.me/forumclub/600353/700684",
        "phone": PHONE,
        "source": "dialogs_send",
        "ref": None,
        "recipient": None,
        "sent_at": "2026-12-04T12:00:00+00:00",
        "deleted_at": None,
        "text": "Thanks, that cleared it up!",
        "text_truncated": False,
        # The media class captured at the send boundary (#2470); None = text.
        "media_type": None,
    }


def test_json_addresses_every_chat_shape(cli_env):
    _seed(cli_env)

    items = _items(cli_env)

    assert _by_id(items, 77)["url"] == "https://t.me/somenews/77"
    # A comment is addressed through the channel that owns its discussion group.
    comment = _by_id(items, 910)
    assert (comment["url"], comment["username"]) == ("https://t.me/somenews/77/910", "somenews")
    # The sender has no cached dialogs: another account's (+7999) row names the chat.
    untracked = _by_id(items, 5)
    assert (untracked["url"], untracked["username"], untracked["title"]) == (
        "https://t.me/hobbychat/5", "hobbychat", "Hobby chat",
    )
    closed = _by_id(items, 6)
    assert (closed["url"], closed["username"], closed["chat_id"]) == (None, None, _mark(CLOSED))
    dm = _by_id(items, 7)
    assert (dm["url"], dm["chat_id"], dm["text"]) == (None, None, "")


def test_a_forum_reply_is_linked_with_its_topic_once_the_chat_is_collected(cli_env):
    _seed(cli_env)
    # Sent after the last collection: the store holds the row, not the message.
    _send(cli_env, FORUM, 700685, sent_at=datetime(2026, 12, 5, 12, tzinfo=timezone.utc))

    items = _items(cli_env)

    assert _by_id(items, 700684)["url"] == "https://t.me/forumclub/600353/700684"
    fresh = _by_id(items, 700685)
    assert (fresh["topic_id"], fresh["url"]) == (None, "https://t.me/forumclub/700685")


def test_the_text_is_cut_to_100_characters(cli_env):
    text = "слово " * 60
    _send(cli_env, NEWS, 77, text=text)

    item = _by_id(_items(cli_env), 77)
    result = _run(cli_env)

    assert item["text"] == text[:100]
    cut = text[:100] + "…"
    assert cut in result.stdout and cut[:-1] + "о" not in result.stdout


def test_json_says_when_the_text_was_cut(cli_env):
    """#2345: the table appends `…`; the JSON item keeps the cut text as it was and says it."""
    text = "слово " * 60
    _send(cli_env, NEWS, 77, text=text)
    _send(cli_env, NEWS, 78, text="x" * 100, sent_at=datetime(2026, 12, 5, 12, tzinfo=timezone.utc))

    items = _items(cli_env)

    cut = _by_id(items, 77)
    assert (cut["text"], cut["text_truncated"]) == (text[:100], True)
    whole = _by_id(items, 78)
    assert (whole["text"], whole["text_truncated"]) == ("x" * 100, False)


def test_json_text_without_a_text_is_not_a_cut(cli_env):
    """A DM row carries no text: an empty preview is whole, not a cut one."""
    _send(cli_env, None, 8, chat_type="dm", recipient="@friend", text=None)

    item = _by_id(_items(cli_env), 8)

    assert (item["text"], item["text_truncated"]) == ("", False)


def test_a_multiline_text_stays_on_one_table_line(cli_env):
    _send(cli_env, NEWS, 77, text="Line one.\nLine two.")

    assert _by_id(_items(cli_env), 77)["text"] == "Line one.\nLine two."
    row = next(line for line in _run(cli_env).stdout.splitlines() if "Line one." in line)
    assert row.count("Line two.") == 1 and row.rstrip().endswith("Line one. Line two.")


def test_an_empty_registry_is_not_a_failure(cli_env):
    empty = _run(cli_env)
    as_json = _run(cli_env, "--format", "json")

    assert empty.exit_code == 0 and "No sent messages." in empty.stdout
    assert as_json.exit_code == 0 and json.loads(as_json.stdout) == []


# --------------------------------------------------------------------------- #
# filters
# --------------------------------------------------------------------------- #


def test_chat_filter_takes_the_bare_and_the_marked_id(cli_env):
    _seed(cli_env)

    assert _ids(cli_env, "--chat", str(FORUM)) == [700684]
    assert _ids(cli_env, "--chat", str(_mark(FORUM))) == [700684]


def test_chat_filter_takes_a_username_from_either_catalog(cli_env):
    _seed(cli_env)

    assert _ids(cli_env, "--chat", "forumclub") == [700684]
    assert _ids(cli_env, "--chat", "@hobbychat") == [5]


def test_an_unknown_username_is_refused_with_the_reason(cli_env):
    _seed(cli_env)

    result = _run(cli_env, "--chat", "@nobody")

    assert result.exit_code == 1
    assert "@nobody" in result.stderr and "DM send has no chat id" in result.stderr
    assert result.stdout == ""


def test_the_username_of_a_person_is_refused_not_answered_empty(cli_env):
    """A DM row carries no chat id: one built from the person's cached row would match nothing."""
    asyncio.run(
        cli_env.repos.dialog_cache.replace_dialogs(
            OTHER,
            [{"channel_id": 987654321, "title": "Friend", "username": "friend", "channel_type": "dm"}],
        )
    )
    _send(cli_env, None, 8, chat_type="dm", recipient="@friend")

    result = _run(cli_env, "--chat", "@friend")

    assert result.exit_code == 1
    assert "@friend" in result.stderr and "DM send has no chat id" in result.stderr
    assert result.stdout == ""


def test_a_comment_whose_channel_is_not_on_record_gets_no_link(cli_env):
    """The discussion group's own address is not a comment link: the row keeps its ids and no url."""
    asyncio.run(
        cli_env.repos.dialog_cache.replace_dialogs(
            OTHER,
            [{"channel_id": GROUP, "title": "News chat", "username": "newschat", "channel_type": "supergroup"}],
        )
    )
    _send(cli_env, GROUP, 910, chat_type="comment", recipient="@somenews", ref="77")

    item = _by_id(_items(cli_env), 910)

    assert (item["url"], item["username"], item["recipient"]) == (None, None, "@somenews")
    line = next(row for row in _run(cli_env).stdout.splitlines() if "910" in row)
    assert "t.me" not in line


def test_the_report_opens_no_pool(cli_env):
    """A local-store read: no client pool is built, with or without a daemon."""
    _seed(cli_env)
    init_pool = AsyncMock()

    with patch("tg_agent.cli.commands.dialogs.runtime.init_pool", init_pool):
        result = _run(cli_env)

    assert result.exit_code == 0, result.output
    init_pool.assert_not_called()


def test_phone_source_and_limit_narrow_the_rows(cli_env):
    _seed(cli_env)
    _send(cli_env, NEWS, 78, source="pipeline_publish", sent_at=datetime(2026, 12, 5, 12, tzinfo=timezone.utc))

    assert _ids(cli_env, "--source", "dm_draft") == [7]
    assert _ids(cli_env, "--source", "pipeline_publish") == [78]
    assert _ids(cli_env, "--limit", "2") == [78, 700684]
    asyncio.run(
        cli_env.repos.sent_messages.record_many(
            OTHER, _mark(NEWS), [79], chat_type="channel", source="dialogs_send",
            sent_at=datetime(2026, 12, 5, 13, tzinfo=timezone.utc),
        )
    )
    assert _ids(cli_env, "--phone", OTHER) == [79]


def test_date_window_keeps_its_own_days(cli_env):
    _seed(cli_env)

    assert _ids(cli_env, "--date-from", "2026-12-4") == [700684, 77, 910]
    assert _ids(cli_env, "--date-to", "2026-12-3") == [5, 6, 7]
    assert _ids(cli_env, "--date-from", "2026-12-3", "--date-to", "2026-12-4") == [700684, 77, 910, 5, 6, 7]


def test_a_garbage_date_or_format_is_a_usage_error(cli_env):
    _seed(cli_env)

    # The control: the same invocation without the bad value is a success.
    assert _run(cli_env, "--limit", "1").exit_code == 0
    assert _run(cli_env, "--date-from", "yesterday").exit_code == 2
    assert _run(cli_env, "--format", "xml").exit_code == 2
    assert _run(cli_env, "--limit", "0").exit_code == 2


def test_a_reversed_date_window_is_a_usage_error_not_an_empty_registry(cli_env):
    """The sends are in the store; a window that ends before it starts used to
    answer "No sent messages." with exit 0 — an empty project to the program that
    swapped the two arguments. It is refused like a malformed date (#2321)."""
    _seed(cli_env)

    # The control: the two days in order list every send.
    assert _ids(cli_env, "--date-from", "2026-12-3", "--date-to", "2026-12-4") == [700684, 77, 910, 5, 6, 7]

    reversed_window = _run(cli_env, "--date-from", "2026-12-4", "--date-to", "2026-12-3")

    assert reversed_window.exit_code == 2, reversed_window.output
    assert reversed_window.stdout == "", ascii(reversed_window.stdout)
    shown = _flat(reversed_window.output)
    assert "No sent messages." not in shown
    # Both bounds as the command would have read them: the canonical spelling.
    assert "--date-from 2026-12-04" in shown, ascii(shown)
    assert "--date-to 2026-12-03" in shown, ascii(shown)


def test_a_deleted_send_still_carries_its_link_and_the_deletion(cli_env):
    _seed(cli_env)
    asyncio.run(cli_env.repos.observed_deletions.record_many(PHONE, _mark(NEWS), [77]))

    item = _by_id(_items(cli_env), 77)

    assert item["url"] == "https://t.me/somenews/77"
    assert item["deleted_at"] is not None


def test_a_mistyped_source_is_a_usage_error_not_an_empty_report(cli_env):
    """#2347: ``--source foobar`` is refused (exit 2) — an empty table with exit 0 read
    as "nothing was sent through that feature"."""
    _seed(cli_env)

    assert _ids(cli_env, "--source", "dm_draft") == [7]
    typo = _run(cli_env, "--source", "foobar")

    assert typo.exit_code == 2
    # Rich draws the usage error — on CI with every dash of the flag styled apart and
    # wrapped in a box: the refusal is read without the rendering (#2347).
    shown = plain_terminal_text(typo.output)
    assert "--source" in shown and "foobar" in shown
    assert "No sent messages." not in typo.stdout
