"""#2184: an ordinary task does not read a channel filtered while the task waited.

The bulk enqueue — ``collect`` without a channel, the scheduler's periodic
run — persisted an implicit ``force`` on every task, and the worker took that
flag for an operator's override: a channel the operator filtered after the
submission was still read when its turn came. ``force`` is the operator's
deliberate per-channel override (``channel collect``) and nothing else.
"""
from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest

from tests.helpers import AsyncIterMessages, make_mock_message, make_mock_pool
from tg_agent.collection_queue import CollectionQueue
from tg_agent.config import SchedulerConfig
from tg_agent.database import Database
from tg_agent.database.bundles import ChannelBundle
from tg_agent.models import Channel, CollectionTaskStatus
from tg_agent.services.collection_service import CollectionService
from tg_agent.services.task_enqueuer import TaskEnqueuer
from tg_agent.telegram.collector import Collector

# Bare channel ids, as the store keeps them.
_CONTROL = 2184001
_FILTERED_MEANWHILE = 2184002
_POSTS = {_CONTROL: 3, _FILTERED_MEANWHILE: 2}


class _HistoryTransport:
    """Stands in for Telegram: resolves a peer to its channel and serves that
    channel's posts, recording every history read by the channel asked for."""

    def __init__(self, posts: dict[int, int]) -> None:
        self._posts = posts
        self.reads: list[int] = []
        self.client = AsyncMock()
        self.client.get_entity = AsyncMock(side_effect=self._resolve)
        self.client.iter_messages = MagicMock(side_effect=self._read)

    async def _resolve(self, peer) -> SimpleNamespace:
        return SimpleNamespace(id=peer.channel_id)

    def _read(self, entity, **_kwargs) -> AsyncIterMessages:
        channel_id = entity.id
        self.reads.append(channel_id)
        posts = [make_mock_message(i, text=f"{channel_id} post {i}") for i in range(1, self._posts[channel_id] + 1)]
        return AsyncIterMessages(posts)


async def _stored_posts(db: Database) -> dict[int, int]:
    cursor = await db.execute(
        "SELECT channel_id, COUNT(*) FROM messages WHERE channel_id IN (?, ?) GROUP BY channel_id",
        (_CONTROL, _FILTERED_MEANWHILE),
    )
    return {row[0]: row[1] for row in await cursor.fetchall()}


@pytest.mark.anyio
async def test_ordinary_task_skips_channel_filtered_while_queued(tmp_path):
    """The control is read, the channel filtered meanwhile is not; force reads it."""
    db_path = str(tmp_path / "bulk.db")
    submitter = Database(db_path)
    worker_db = Database(db_path)
    await submitter.initialize()
    try:
        for channel_id in _POSTS:
            await submitter.add_channel(Channel(channel_id=channel_id, title=f"channel {channel_id}"))

        # 1. Ordinary bulk collection, submitted as the CLI does next to a live
        #    worker: no force override is given.
        service = CollectionService(ChannelBundle.from_database(submitter), None, collection_queue=None)
        result = await TaskEnqueuer(submitter, service).enqueue_all_channels()
        assert result.queued_count == 2

        # 2. The operator filters one channel before the worker takes the tasks
        #    (`filter toggle`).
        filtered_row = await submitter.get_channel_by_channel_id(_FILTERED_MEANWHILE)
        assert filtered_row is not None and filtered_row.id is not None
        filtered_pk = filtered_row.id
        assert await submitter.set_channel_filtered(filtered_pk, True, origin="human", actor="cli") == 1

        # 3. The worker: its own connection, the pending rows recovered as after a start.
        await worker_db.initialize()
        transport = _HistoryTransport(_POSTS)
        pool = make_mock_pool(get_available_client=AsyncMock(return_value=(transport.client, "+7000")))
        collector = Collector(pool, worker_db, SchedulerConfig(delay_between_requests_sec=0))
        queue = CollectionQueue(collector, worker_db)
        # Drained by the calls to _run_worker below, not by background workers.
        queue._ensure_worker = lambda: None
        try:
            assert await queue.requeue_startup_tasks() == 2
            await queue._run_worker()

            assert set(transport.reads) == {_CONTROL}
            by_channel = {task.channel_id: task for task in await worker_db.get_collection_tasks()}
            assert by_channel[_FILTERED_MEANWHILE].status == CollectionTaskStatus.CANCELLED
            assert by_channel[_FILTERED_MEANWHILE].note == "Канал отфильтрован до начала сбора."
            assert by_channel[_CONTROL].status == CollectionTaskStatus.COMPLETED
            assert by_channel[_CONTROL].messages_collected == _POSTS[_CONTROL]
            assert await _stored_posts(worker_db) == {_CONTROL: _POSTS[_CONTROL]}
            skipped_row = await worker_db.get_channel_by_channel_id(_FILTERED_MEANWHILE)
            assert skipped_row is not None and skipped_row.last_collected_id == 0
            # The cause itself: an ordinary task carries no force for the worker to read.
            assert [task.payload for task in by_channel.values()] == [{"full": False}] * 2

            # 4. The operator's deliberate per-channel override still reads the
            #    filtered channel.
            force_service = CollectionService(ChannelBundle.from_database(worker_db), None, collection_queue=None)
            assert await force_service.enqueue_channel_by_pk(filtered_pk, force=True) == "queued"
            assert await queue.requeue_startup_tasks() == 1
            await queue._run_worker()

            assert set(transport.reads) == {_CONTROL, _FILTERED_MEANWHILE}
            tasks = await worker_db.get_collection_tasks()
            # The channel's second task: the first one was cancelled above.
            forced = max((task for task in tasks if task.channel_id == _FILTERED_MEANWHILE), key=lambda t: t.id or 0)
            assert forced.status == CollectionTaskStatus.COMPLETED
            assert forced.messages_collected == _POSTS[_FILTERED_MEANWHILE]
            assert await _stored_posts(worker_db) == dict(_POSTS)
        finally:
            await queue.shutdown()
    finally:
        await worker_db.close()
        await submitter.close()
