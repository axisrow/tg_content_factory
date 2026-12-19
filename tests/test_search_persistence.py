from __future__ import annotations

from datetime import datetime, timezone
from unittest.mock import AsyncMock, MagicMock

import pytest

from tg_agent.models import Channel, Message
from tg_agent.search.persistence import SearchPersistence


def _msg(channel_id: int, message_id: int) -> Message:
    return Message(
        channel_id=channel_id,
        message_id=message_id,
        text="hit",
        date=datetime.now(timezone.utc),
    )


@pytest.mark.anyio
async def test_cache_search_results_queues_new_channels_for_approval():
    bundle = MagicMock()
    bundle.channels.get_channel_by_channel_id = AsyncMock(return_value=None)
    bundle.add_channel = AsyncMock(return_value=1)
    bundle.log_search = AsyncMock()
    fetch_channel_meta = AsyncMock(
        return_value={"about": "about text", "linked_chat_id": 123, "has_comments": True}
    )

    persistence = SearchPersistence(bundle, fetch_channel_meta)

    await persistence.cache_search_results(
        {
            100: Channel(channel_id=100, title="A"),
            200: Channel(channel_id=200, title="B"),
        },
        [],
        "+1",
        "query",
    )

    added_channels = [call.args[0] for call in bundle.add_channel.await_args_list]
    assert [channel.approval_state for channel in added_channels] == ["pending", "pending"]
    assert [channel.about for channel in added_channels] == ["about text", "about text"]
    assert [channel.linked_chat_id for channel in added_channels] == [123, 123]


@pytest.mark.anyio
async def test_cache_search_results_skips_meta_for_existing_channels():
    bundle = MagicMock()
    bundle.channels.get_channel_by_channel_id = AsyncMock(
        return_value=Channel(channel_id=100, title="Existing")
    )
    bundle.add_channel = AsyncMock(return_value=1)
    bundle.log_search = AsyncMock()
    fetch_channel_meta = AsyncMock()

    persistence = SearchPersistence(bundle, fetch_channel_meta)

    await persistence.cache_search_results(
        {100: Channel(channel_id=100, title="Existing")},
        [],
        "+1",
        "query",
    )

    fetch_channel_meta.assert_not_awaited()


@pytest.mark.anyio
async def test_cache_search_results_tags_messages_with_query():
    """Premium search passes the query through to insert_messages_batch as the tag."""
    bundle = MagicMock()
    bundle.channels.get_channel_by_channel_id = AsyncMock(return_value=Channel(channel_id=100, title="X"))
    bundle.add_channel = AsyncMock(return_value=1)
    bundle.log_search = AsyncMock()
    bundle.insert_messages_batch = AsyncMock(return_value=1)
    bundle.messages.get_messages_by_channel_message_ids = AsyncMock(return_value=[])

    persistence = SearchPersistence(bundle, AsyncMock())

    await persistence.cache_search_results(
        {100: Channel(channel_id=100, title="X")},
        [_msg(100, 1)],
        "+1",
        "тест",
    )

    bundle.insert_messages_batch.assert_awaited_once()
    _, kwargs = bundle.insert_messages_batch.await_args
    assert kwargs.get("premium_search_query") == "тест"


@pytest.mark.anyio
async def test_cache_messages_and_channels_tags_messages_with_query():
    """The my_chats/channel searches mark their hits with the query like the Premium one (#2333).

    Unmarked, the hits were indistinguishable from collected posts: `search
    --purge-cache` could not find them, and the duplicate refresh of the
    unmarked insert cleared the mark of rows that had one.
    """
    bundle = MagicMock()
    bundle.channels.get_channel_by_channel_id = AsyncMock(return_value=Channel(channel_id=100, title="X"))
    bundle.add_channel = AsyncMock(return_value=1)
    bundle.insert_messages_batch = AsyncMock(return_value=1)
    bundle.messages.get_messages_by_channel_message_ids = AsyncMock(return_value=[])

    persistence = SearchPersistence(bundle, AsyncMock())

    await persistence.cache_messages_and_channels(
        {100: Channel(channel_id=100, title="X")},
        [_msg(100, 1)],
        query="тест",
    )

    bundle.insert_messages_batch.assert_awaited_once()
    _, kwargs = bundle.insert_messages_batch.await_args
    assert kwargs.get("premium_search_query") == "тест"


@pytest.mark.anyio
async def test_cache_messages_and_channels_requires_the_query():
    """A live search cannot cache its hits unmarked: the query is not optional."""
    bundle = MagicMock()
    bundle.channels.get_channel_by_channel_id = AsyncMock(return_value=Channel(channel_id=100, title="X"))
    bundle.add_channel = AsyncMock(return_value=1)
    bundle.insert_messages_batch = AsyncMock(return_value=1)

    persistence = SearchPersistence(bundle, AsyncMock())

    with pytest.raises(TypeError):
        await persistence.cache_messages_and_channels(
            {100: Channel(channel_id=100, title="X")},
            [_msg(100, 1)],
        )

    bundle.insert_messages_batch.assert_not_awaited()
