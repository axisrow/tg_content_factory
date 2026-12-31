"""Tests for src/telegram/utils.py"""

from __future__ import annotations

import struct
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest
from telethon.tl import functions, types
from telethon.tl.types import Channel, Chat, ChatPhotoEmpty, User

from tests.helpers import cached_dialog_lookup
from tg_agent.parsers import bare_channel_id
from tg_agent.telegram.utils import MESSAGE_ID_RANGE_END, normalize_utc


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


#: Every request shape a `dialogs` command sends an id that names a message in, built
#: with Telethon's own classes (#2496). A read by id reaches them as an ``InputMessageID``
#: (Telethon's ``resolve`` turns each int into one).
_NAMED_ID_REQUESTS = [
    pytest.param(lambda i: types.InputMessageID(i), id="inputMessageID"),
    pytest.param(
        lambda i: functions.messages.GetMessagesRequest(id=[types.InputMessageID(i)]),
        id="messages.getMessages",
    ),
    pytest.param(
        lambda i: functions.channels.GetMessagesRequest(
            channel=types.InputChannelEmpty(), id=[types.InputMessageID(i)]
        ),
        id="channels.getMessages",
    ),
    pytest.param(
        lambda i: functions.messages.SendReactionRequest(peer=types.InputPeerSelf(), msg_id=i, reaction=[]),
        id="messages.sendReaction",
    ),
    pytest.param(
        lambda i: functions.messages.GetBotCallbackAnswerRequest(
            peer=types.InputPeerSelf(), msg_id=i, data=b""
        ),
        id="messages.getBotCallbackAnswer",
    ),
    pytest.param(
        lambda i: functions.messages.UpdatePinnedMessageRequest(
            peer=types.InputPeerSelf(), id=i, silent=True, unpin=False
        ),
        id="messages.updatePinnedMessage",
    ),
    pytest.param(
        lambda i: functions.messages.EditMessageRequest(peer=types.InputPeerSelf(), id=i, message="x"),
        id="messages.editMessage",
    ),
    pytest.param(
        lambda i: functions.messages.ForwardMessagesRequest(
            from_peer=types.InputPeerSelf(), id=[i], to_peer=types.InputPeerSelf(), random_id=[1]
        ),
        id="messages.forwardMessages",
    ),
    pytest.param(
        lambda i: functions.messages.DeleteMessagesRequest(id=[i], revoke=True),
        id="messages.deleteMessages",
    ),
    pytest.param(
        lambda i: functions.channels.DeleteMessagesRequest(
            channel=types.InputChannelEmpty(), id=[i]
        ),
        id="channels.deleteMessages",
    ),
    pytest.param(
        lambda i: types.InputReplyToMessage(reply_to_msg_id=i), id="inputReplyToMessage",
    ),
    pytest.param(
        lambda i: functions.messages.GetDiscussionMessageRequest(peer=types.InputPeerSelf(), msg_id=i),
        id="messages.getDiscussionMessage",
    ),
    pytest.param(
        lambda i: functions.messages.TranscribeAudioRequest(peer=types.InputPeerSelf(), msg_id=i),
        id="messages.transcribeAudio",
    ),
]


@pytest.mark.parametrize("build", _NAMED_ID_REQUESTS)
def test_an_id_that_names_a_message_is_carriable_up_to_the_range_end(build):
    """#2496: an id that names a message goes out as it is, so the wire carries the top of
    the range itself — only a forward cursor stops one below it (#2319: Telethon sends it
    as ``min_id + 1``) — and the first id above it is the serializer's refusal. The range
    the CLI checks an id against is this one."""
    assert bytes(build(MESSAGE_ID_RANGE_END))

    with pytest.raises(struct.error, match="'i' format requires"):
        bytes(build(MESSAGE_ID_RANGE_END + 1))


# ---------------------------------------------------------------------------
# #2360 — naming the chat a read addressed: the class from the marked id, the
# finer type and the title from the dialog cache; a row of another shape or of
# another peer family trusted with nothing.
# ---------------------------------------------------------------------------

MARKED_CHANNEL_ID = -1001900000107
PHONE = "+79000000001"


@pytest.mark.parametrize(
    ("marked_id", "entity"),
    [
        (9000000042, User(id=9000000042)),
        (
            MARKED_CHANNEL_ID,
            Channel(
                id=1900000107, title="Room", photo=ChatPhotoEmpty(),
                date=datetime(2025, 1, 1, tzinfo=timezone.utc),
            ),
        ),
        (-77, Chat(id=77, title="Room", photo=ChatPhotoEmpty(), participants_count=2, version=0,
                   date=datetime(2025, 1, 1, tzinfo=timezone.utc))),
    ],
    ids=["user", "channel", "basic-group"],
)
def test_marked_dialog_type_is_the_class_chat_id_and_type_reads_off_the_entity(marked_id, entity):
    """#2360: the id alone names the class — the same one `chat_id_and_type` reads
    off a resolved entity — so a read that answers the id need not cast it."""
    from tg_agent.telegram.utils import chat_id_and_type, marked_dialog_type

    assert chat_id_and_type(entity)[1] == marked_dialog_type(marked_id)
    assert marked_dialog_type(marked_id) in {"dm", "channel", "group"}


@pytest.mark.anyio
async def test_describe_dialog_names_the_chat_from_the_marked_id_without_casting_the_entity():
    """#2360: the type is read off the marked id and the title off what the entity
    carries — a peer standing in for a resolved one is cast nowhere (a plain
    namespace used to fail `dialogs read` with `Cannot cast … to any kind of int`)."""
    from tg_agent.telegram.utils import describe_dialog

    kind = await describe_dialog(MagicMock(), "+79000000001", SimpleNamespace(id=1), MARKED_CHANNEL_ID)

    assert (kind.dialog_type, kind.title) == ("channel", None)


def _pool_answering(row):
    """A pool whose dialog-cache lookup answers ``row``."""
    return SimpleNamespace(_get_cached_dialog=AsyncMock(return_value=row))


@pytest.mark.anyio
async def test_describe_dialog_takes_the_type_and_title_from_a_well_shaped_cache_row():
    """#2360: the cache's row — a mapping with an int channel_id — names the chat
    the way the dialog sweep classified it, over the peer's own answer."""
    from tg_agent.telegram.utils import describe_dialog

    row = {"channel_id": 1900000107, "channel_type": "supergroup", "title": "Probe Room"}
    pool = _pool_answering(row)

    kind = await describe_dialog(pool, "+79000000001", SimpleNamespace(id=1900000107), MARKED_CHANNEL_ID)

    assert (kind.dialog_type, kind.title) == ("supergroup", "Probe Room")
    pool._get_cached_dialog.assert_awaited_once_with("+79000000001", MARKED_CHANNEL_ID)


@pytest.mark.anyio
@pytest.mark.parametrize(
    "row",
    [
        SimpleNamespace(channel_id=1900000107, channel_type="supergroup", title="Probe Room"),
        {"channel_type": "supergroup", "title": "Probe Room"},
        {"channel_id": "1900000107", "channel_type": "supergroup", "title": "Probe Room"},
        {"channel_id": 1900000107, "channel_type": 7, "title": ["Probe Room"]},
        {"channel_id": 1900000107, "channel_type": None, "title": "Another Name"},
        {"channel_id": 1900000107, "channel_type": "room", "title": "Another Name"},
    ],
    ids=[
        "namespace", "no-id", "id-not-int", "fields-not-str", "no-type", "type-the-sweep-never-writes",
    ],
)
async def test_describe_dialog_trusts_no_cache_row_of_another_shape(row):
    """#2360: a row that is not the cache's shape — a mapping with an int `channel_id`
    and a type the dialog sweep writes — names nothing, its title included: the peer's
    own answer stands."""
    from tg_agent.telegram.utils import describe_dialog

    pool = _pool_answering(row)
    peer = SimpleNamespace(id=1900000107, title="Probe Room")

    kind = await describe_dialog(pool, PHONE, peer, MARKED_CHANNEL_ID)

    assert (kind.dialog_type, kind.title) == ("channel", "Probe Room")


@pytest.mark.anyio
async def test_describe_dialog_keeps_the_peers_answer_where_the_cache_row_is_silent():
    """#2360: a NULL title in the cache row is no say — the peer's own answer stands
    for that field."""
    from tg_agent.telegram.utils import describe_dialog

    pool = _pool_answering({"channel_id": 1900000107, "channel_type": "supergroup", "title": None})
    peer = SimpleNamespace(id=1900000107, title="Probe Room")

    kind = await describe_dialog(pool, PHONE, peer, MARKED_CHANNEL_ID)

    assert (kind.dialog_type, kind.title) == ("supergroup", "Probe Room")


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("marked_id", "dialog_type", "cached_type"),
    [
        pytest.param(MARKED_CHANNEL_ID, "channel", "dm", id="dm-row-for-a-channel"),
        pytest.param(MARKED_CHANNEL_ID, "channel", "saved", id="saved-row-for-a-channel"),
        pytest.param(-77, "group", "dm", id="dm-row-for-a-basic-group"),
        pytest.param(-77, "group", "channel", id="channel-row-for-a-basic-group"),
        pytest.param(9000000042, "dm", "supergroup", id="channel-row-for-a-user"),
    ],
)
async def test_describe_dialog_keeps_the_resolved_chat_where_the_cache_holds_another_peer_family(
    marked_id, dialog_type, cached_type
):
    """#2360 review: the pool's lookup strips the marker before it compares ids, and
    Telegram's id ranges overlap, so the account's cache can hold another chat under the
    same bare number — a DM under 1900000107 for the channel ``-1001900000107``. That
    row is well-shaped; it is still not the chat read: its type and its title name
    nothing, and the class the marked id names stands with the peer's own name."""
    from tg_agent.telegram.utils import describe_dialog

    bare = bare_channel_id(marked_id)
    pool = SimpleNamespace(
        _get_cached_dialog=cached_dialog_lookup(
            PHONE, {"channel_id": bare, "channel_type": cached_type, "title": "Someone Else"}
        )
    )

    kind = await describe_dialog(pool, PHONE, SimpleNamespace(id=bare, title="Probe Room"), marked_id)

    assert (kind.dialog_type, kind.title) == (dialog_type, "Probe Room")


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("marked_id", "cached_types"),
    [
        (
            MARKED_CHANNEL_ID,
            ["channel", "supergroup", "forum", "gigagroup", "monoforum", "scam", "fake", "restricted"],
        ),
        (9000000042, ["dm", "bot", "saved"]),
        (-77, ["group"]),
    ],
    ids=["channel", "user", "basic-group"],
)
async def test_describe_dialog_takes_the_sweep_type_of_the_marked_ids_own_family(marked_id, cached_types):
    """#2360 review, the other side of the rule: every type the sweep writes for the
    marked id's own peer family is the chat read — the row names it the way
    `dialogs list` does, the flag-like channel types (a scam channel) included."""
    from tg_agent.telegram.utils import describe_dialog

    bare = bare_channel_id(marked_id)
    for cached_type in cached_types:
        pool = SimpleNamespace(
            _get_cached_dialog=cached_dialog_lookup(
                PHONE, {"channel_id": bare, "channel_type": cached_type, "title": "Cached Name"}
            )
        )

        kind = await describe_dialog(pool, PHONE, SimpleNamespace(id=bare), marked_id)

        assert (kind.dialog_type, kind.title) == (cached_type, "Cached Name"), cached_type


# ---------------------------------------------------------------------------
# #2343 — the album a message belongs to, read off the Telethon message.
# ---------------------------------------------------------------------------

ALBUM_ID = 5900000001


def test_message_grouped_id_is_the_album_of_a_telethon_message():
    """#2343: Telegram's `grouped_id` — the same value on every message of an
    album — as an int; a single post's is None, and so is a message that does
    not carry the attribute at all (a test double)."""
    from telethon.tl.types import Message, PeerUser

    from tg_agent.telegram.utils import message_grouped_id

    assert message_grouped_id(Message(id=9000000042, peer_id=PeerUser(9000000042), grouped_id=ALBUM_ID)) == ALBUM_ID
    assert message_grouped_id(Message(id=9000000043, peer_id=PeerUser(9000000042))) is None
    assert message_grouped_id(SimpleNamespace(id=9000000044)) is None
