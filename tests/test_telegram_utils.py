"""Tests for src/telegram/utils.py"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest
from telethon.tl.types import Channel, Chat, ChatPhotoEmpty, User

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


# ---------------------------------------------------------------------------
# #2360 — naming the chat a read addressed: the class from the marked id, the
# finer type and the title from the dialog cache, a row of another shape
# trusted with nothing.
# ---------------------------------------------------------------------------

MARKED_CHANNEL_ID = -1001900000107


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
    ],
    ids=["namespace", "no-id", "id-not-int", "fields-not-str"],
)
async def test_describe_dialog_trusts_a_cache_row_by_its_shape_alone(row):
    """#2360: a row that is not the cache's shape — a mapping with an int
    `channel_id` and `str` fields — names nothing: the peer's own answer stands."""
    from tg_agent.telegram.utils import describe_dialog

    pool = _pool_answering(row)
    peer = SimpleNamespace(id=1900000107, title="Probe Room")

    kind = await describe_dialog(pool, "+79000000001", peer, MARKED_CHANNEL_ID)

    assert (kind.dialog_type, kind.title) == ("channel", "Probe Room")


@pytest.mark.anyio
async def test_describe_dialog_keeps_the_peers_answer_where_the_cache_row_is_silent():
    """#2360: a NULL type or title in the cache row is no say — the peer's own
    answer stands for that field."""
    from tg_agent.telegram.utils import describe_dialog

    pool = _pool_answering({"channel_id": 1900000107, "channel_type": None, "title": None})
    peer = SimpleNamespace(id=1900000107, title="Probe Room")

    kind = await describe_dialog(pool, "+79000000001", peer, MARKED_CHANNEL_ID)

    assert (kind.dialog_type, kind.title) == ("channel", "Probe Room")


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
