"""Tests for CollectionService."""
from __future__ import annotations

from unittest.mock import AsyncMock, MagicMock

import pytest

from tg_agent.models import Channel, CollectionTask, CollectionTaskStatus, CollectionTaskType
from tg_agent.services.collection_service import CollectionService


def _make_channel(pk=1, channel_id=100, title="Test", is_filtered=False):
    return Channel(id=pk, channel_id=channel_id, title=title, is_filtered=is_filtered)


@pytest.mark.anyio
async def test_enqueue_channel_by_pk_not_found():
    channels = MagicMock()
    channels.get_by_pk = AsyncMock(return_value=None)
    collector = MagicMock()

    svc = CollectionService(channels, collector)
    result = await svc.enqueue_channel_by_pk(pk=999)
    assert result == "not_found"


@pytest.mark.anyio
async def test_enqueue_channel_by_pk_filtered():
    ch = _make_channel(is_filtered=True)
    channels = MagicMock()
    channels.get_by_pk = AsyncMock(return_value=ch)
    collector = MagicMock()

    svc = CollectionService(channels, collector)
    result = await svc.enqueue_channel_by_pk(pk=1)
    assert result == "filtered"


@pytest.mark.anyio
async def test_enqueue_channel_by_pk_force_filtered():
    ch = _make_channel(is_filtered=True)
    channels = MagicMock()
    channels.get_by_pk = AsyncMock(return_value=ch)
    channels.create_collection_task_if_not_active = AsyncMock(return_value=42)
    collector = MagicMock()

    svc = CollectionService(channels, collector)
    result = await svc.enqueue_channel_by_pk(pk=1, force=True)
    assert result == "queued"
    channels.create_collection_task_if_not_active.assert_awaited_once_with(
        ch.channel_id,
        ch.title,
        channel_username=ch.username,
        payload={"full": False, "force": True},
    )


@pytest.mark.anyio
async def test_enqueue_channel_by_pk_success():
    ch = _make_channel()
    channels = MagicMock()
    channels.get_by_pk = AsyncMock(return_value=ch)
    channels.create_collection_task_if_not_active = AsyncMock(return_value=42)
    collector = MagicMock()

    svc = CollectionService(channels, collector)
    result = await svc.enqueue_channel_by_pk(pk=1)
    assert result == "queued"
    channels.create_collection_task_if_not_active.assert_awaited_once_with(
        ch.channel_id,
        ch.title,
        channel_username=ch.username,
        payload={"full": False},
    )


@pytest.mark.anyio
async def test_enqueue_channel_by_pk_explicit_full():
    ch = _make_channel()
    channels = MagicMock()
    channels.get_by_pk = AsyncMock(return_value=ch)
    channels.create_collection_task_if_not_active = AsyncMock(return_value=42)
    collector = MagicMock()

    svc = CollectionService(channels, collector)
    result = await svc.enqueue_channel_by_pk(pk=1, force=True, full=True)
    assert result == "queued"
    channels.create_collection_task_if_not_active.assert_awaited_once_with(
        ch.channel_id,
        ch.title,
        channel_username=ch.username,
        payload={"full": True, "force": True},
    )


@pytest.mark.anyio
async def test_enqueue_channel_by_pk_already_active():
    ch = _make_channel()
    channels = MagicMock()
    channels.get_by_pk = AsyncMock(return_value=ch)
    channels.create_collection_task_if_not_active = AsyncMock(return_value=None)
    collector = MagicMock()

    svc = CollectionService(channels, collector)
    result = await svc.enqueue_channel_by_pk(pk=1)
    assert result == "already_active"


@pytest.mark.anyio
async def test_enqueue_all_channels_empty():
    channels = MagicMock()
    channels.list_channels = AsyncMock(return_value=[])
    collector = MagicMock()

    svc = CollectionService(channels, collector)
    result = await svc.enqueue_all_channels()
    assert result.total_candidates == 0
    assert result.queued_count == 0


@pytest.mark.anyio
async def test_enqueue_all_channels_success():
    ch1 = _make_channel(pk=1, channel_id=100)
    ch2 = _make_channel(pk=2, channel_id=200)
    channels = MagicMock()
    channels.list_channels = AsyncMock(return_value=[ch1, ch2])
    channels.create_collection_task_if_not_active = AsyncMock(return_value=1)
    collector = MagicMock()

    svc = CollectionService(channels, collector)
    result = await svc.enqueue_all_channels()
    assert result.total_candidates == 2
    assert result.queued_count == 2
    assert result.skipped_existing_count == 0


@pytest.mark.anyio
async def test_enqueue_all_channels_mixed():
    ch1 = _make_channel(pk=1, channel_id=100)
    ch2 = _make_channel(pk=2, channel_id=200)
    channels = MagicMock()
    channels.list_channels = AsyncMock(return_value=[ch1, ch2])
    channels.create_collection_task_if_not_active = AsyncMock(side_effect=[1, None])
    collector = MagicMock()

    svc = CollectionService(channels, collector)
    result = await svc.enqueue_all_channels()
    assert result.total_candidates == 2
    assert result.queued_count == 1
    assert result.skipped_existing_count == 1


@pytest.mark.anyio
async def test_enqueue_with_queue():
    ch = _make_channel()
    queue = MagicMock()
    queue.enqueue = AsyncMock(return_value=7)

    channels = MagicMock()
    channels.get_by_pk = AsyncMock(return_value=ch)
    collector = MagicMock()

    svc = CollectionService(channels, collector, collection_queue=queue)
    result = await svc.enqueue_channel_by_pk(pk=1)
    assert result == "queued"
    queue.enqueue.assert_awaited_once_with(ch, force=False, full=False)


@pytest.mark.anyio
async def test_enqueue_with_queue_already_active():
    ch = _make_channel()
    queue = MagicMock()
    queue.enqueue = AsyncMock(return_value=None)

    channels = MagicMock()
    channels.get_by_pk = AsyncMock(return_value=ch)
    collector = MagicMock()

    svc = CollectionService(channels, collector, collection_queue=queue)
    result = await svc.enqueue_channel_by_pk(pk=1)
    assert result == "already_active"


@pytest.mark.anyio
async def test_collect_channel_stats():
    ch = _make_channel()
    collector = MagicMock()
    collector.collect_channel_stats = AsyncMock(return_value=None)

    channels = MagicMock()
    svc = CollectionService(channels, collector)
    await svc.collect_channel_stats(ch)
    collector.collect_channel_stats.assert_called_once_with(ch)


@pytest.mark.anyio
async def test_collect_single_channel_full():
    ch = _make_channel()
    collector = MagicMock()
    collector.collect_single_channel = AsyncMock(return_value=42)

    channels = MagicMock()
    svc = CollectionService(channels, collector)
    count = await svc.collect_single_channel_full(ch)
    assert count == 42
    collector.collect_single_channel.assert_called_once_with(ch, full=True)


# ── cancel_task / clear_pending_collect_tasks fallback (fix for #457) ─────


@pytest.mark.anyio
async def test_cancel_task_with_live_queue_delegates():
    """With a live queue the service must delegate so RUNNING tasks get interrupted."""
    channels = MagicMock()
    channels.cancel_collection_task = AsyncMock(return_value=True)
    channels.get_collection_task = AsyncMock(
        return_value=CollectionTask(
            id=77,
            channel_id=100,
            channel_title="Collect",
            task_type=CollectionTaskType.CHANNEL_COLLECT,
            status=CollectionTaskStatus.RUNNING,
        )
    )
    collector = MagicMock()
    queue = MagicMock()
    queue.cancel_task = AsyncMock(return_value=True)

    svc = CollectionService(channels, collector, collection_queue=queue)
    result = await svc.cancel_task(77, note="manual stop")
    assert result is True
    queue.cancel_task.assert_awaited_once_with(77, note="manual stop", expect_generation=0)
    channels.cancel_collection_task.assert_not_called()


@pytest.mark.anyio
async def test_cancel_task_without_queue_falls_back_to_db():
    """In web-mode (queue=None) the DB path must keep the route from 500'ing (#457)."""
    channels = MagicMock()
    channels.cancel_collection_task = AsyncMock(return_value=True)
    channels.get_collection_task = AsyncMock(
        return_value=CollectionTask(
            id=77,
            channel_id=100,
            channel_title="Collect",
            task_type=CollectionTaskType.CHANNEL_COLLECT,
            status=CollectionTaskStatus.RUNNING,
        )
    )
    collector = MagicMock()

    svc = CollectionService(channels, collector, collection_queue=None)
    result = await svc.cancel_task(77)
    assert result is True
    channels.cancel_collection_task.assert_awaited_once_with(77, note=None, expect_generation=0)


@pytest.mark.anyio
async def test_cancel_task_stats_all_bypasses_queue_and_cancels_collector():
    channels = MagicMock()
    channels.get_collection_task = AsyncMock(
        return_value=CollectionTask(
            id=88,
            channel_title="Stats",
            task_type=CollectionTaskType.STATS_ALL,
            status=CollectionTaskStatus.RUNNING,
        )
    )
    channels.cancel_collection_task = AsyncMock(return_value=True)
    collector = MagicMock()
    collector.cancel = AsyncMock()
    collector.cancel_stats = AsyncMock()
    queue = MagicMock()
    queue.cancel_task = AsyncMock(return_value=True)

    svc = CollectionService(channels, collector, collection_queue=queue)
    result = await svc.cancel_task(88, note="stop stats")

    assert result is True
    channels.cancel_collection_task.assert_awaited_once_with(88, note="stop stats", expect_generation=0)
    # Stats-only stop signal — must NOT use the global collector.cancel() which
    # also aborts channel collection (audit #835/6).
    collector.cancel_stats.assert_awaited_once()
    collector.cancel.assert_not_called()
    queue.cancel_task.assert_not_called()


@pytest.mark.anyio
async def test_cancel_task_returns_false_when_task_missing():
    channels = MagicMock()
    channels.get_collection_task = AsyncMock(return_value=None)
    channels.cancel_collection_task = AsyncMock(return_value=True)
    collector = MagicMock()
    collector.cancel = AsyncMock()
    queue = MagicMock()
    queue.cancel_task = AsyncMock(return_value=True)

    svc = CollectionService(channels, collector, collection_queue=queue)
    result = await svc.cancel_task(999)

    assert result is False
    channels.cancel_collection_task.assert_not_called()
    collector.cancel.assert_not_called()
    queue.cancel_task.assert_not_called()


@pytest.mark.anyio
async def test_clear_pending_collect_tasks_with_live_queue_delegates():
    """With a queue the service must delegate to drain memory + cancel requeue timers."""
    channels = MagicMock()
    collector = MagicMock()
    queue = MagicMock()
    queue.clear_pending_tasks = AsyncMock(return_value=12)

    svc = CollectionService(channels, collector, collection_queue=queue)
    result = await svc.clear_pending_collect_tasks()
    assert result == 12
    queue.clear_pending_tasks.assert_awaited_once()


@pytest.mark.anyio
async def test_clear_pending_collect_tasks_without_queue_falls_back_to_db():
    """Without a queue the service just deletes PENDING rows — memory lives in the worker."""
    channels = MagicMock()
    channels.delete_pending_channel_tasks = AsyncMock(return_value=[1, 2, 3, 4, 5])
    collector = MagicMock()

    svc = CollectionService(channels, collector, collection_queue=None)
    result = await svc.clear_pending_collect_tasks()
    assert result == 5
    channels.delete_pending_channel_tasks.assert_awaited_once()


# ── enqueue_all_channels resolve_backoff tests ──────────────────────────


@pytest.mark.anyio
async def test_enqueue_all_channels_enqueues_username_channels_during_backoff():
    """Backoff is handled by the queue/collector, not by filtering enqueue candidates."""
    ch_with_user1 = Channel(id=1, channel_id=100, title="Ch1", username="channel1")
    ch_with_user2 = Channel(id=2, channel_id=200, title="Ch2", username="channel2")
    ch_no_user = Channel(id=3, channel_id=300, title="Ch3", username=None)

    channels = MagicMock()
    channels.list_channels = AsyncMock(return_value=[ch_with_user1, ch_with_user2, ch_no_user])
    channels.create_collection_task_if_not_active = AsyncMock(return_value=1)
    collector = MagicMock()

    svc = CollectionService(channels, collector)
    result = await svc.enqueue_all_channels(resolve_backoff_remaining_sec=3600)

    assert result.total_candidates == 3
    assert result.skipped_backoff_count == 0
    assert result.queued_count == 3
    assert channels.create_collection_task_if_not_active.await_count == 3


@pytest.mark.anyio
async def test_enqueue_all_channels_enqueues_all_when_no_backoff():
    """When backoff is 0, all channels (with or without username) are enqueued."""
    ch_with_user = Channel(id=1, channel_id=100, title="Ch1", username="channel1")
    ch_no_user = Channel(id=2, channel_id=200, title="Ch2", username=None)

    channels = MagicMock()
    channels.list_channels = AsyncMock(return_value=[ch_with_user, ch_no_user])
    channels.create_collection_task_if_not_active = AsyncMock(return_value=1)
    collector = MagicMock()

    svc = CollectionService(channels, collector)
    result = await svc.enqueue_all_channels(resolve_backoff_remaining_sec=0)

    assert result.total_candidates == 2
    assert result.skipped_backoff_count == 0
    assert result.queued_count == 2
