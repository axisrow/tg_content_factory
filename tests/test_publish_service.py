import asyncio
import os
from datetime import datetime, timezone

import pytest
from telethon import functions, types

from tests.test_relay import PHONE, FakeOwnerClient, _client, running
from tg_agent.models import ContentPipeline, GenerationRun, PipelinePublishMode, PipelineTarget
from tg_agent.services.publish_service import PublishService
from tg_agent.telegram.relay import RelayDeliveryUnconfirmedError


class FakeDB:
    def __init__(self, fail_set_metadata_after=None):
        self.repos = FakeRepos(fail_set_metadata_after=fail_set_metadata_after)


class FakeRepos:
    def __init__(self, fail_set_metadata_after=None):
        self._pipelines = FakePipelinesRepo()
        self._generation_runs = FakeGenerationRunsRepo(
            fail_set_metadata_after=fail_set_metadata_after
        )

    @property
    def content_pipelines(self):
        return self._pipelines

    @property
    def generation_runs(self):
        return self._generation_runs


class FakePipelinesRepo:
    def __init__(self):
        self._targets = []

    def set_targets(self, targets):
        self._targets = targets

    async def list_targets(self, pipeline_id):
        return self._targets


class FakeGenerationRunsRepo:
    def __init__(self, fail_set_metadata_after=None):
        self.published_ids = []
        self.metadata_by_id = {}
        # When set, set_metadata raises after this many successful writes,
        # simulating a DB failure mid-publish (issue #1116). The metadata of the
        # last *successful* write stays persisted — exactly what the next retry
        # would read back.
        self._fail_after = fail_set_metadata_after
        self.set_metadata_calls = 0
        self.release_calls = []
        self.in_flight_calls = []

    async def set_published_at(self, run_id):
        self.published_ids.append(run_id)

    async def claim_for_publish(self, run_id, expected_status):
        return True

    async def mark_publish_in_flight(self, run_id, target_key):
        self.in_flight_calls.append((run_id, target_key))
        self.metadata_by_id.setdefault(run_id, {})["publish_in_flight"] = target_key

    async def release_publish_claim(self, run_id, previous_status):
        self.release_calls.append((run_id, previous_status))

    async def refresh_publish_claim(self, run_id):
        pass

    async def set_metadata(self, run_id, metadata):
        self.set_metadata_calls += 1
        if self._fail_after is not None and self.set_metadata_calls > self._fail_after:
            raise RuntimeError("simulated DB failure during publish progress write")
        # Store a copy: the run's metadata is mutated in place across attempts,
        # so without copying every persisted snapshot would alias the same dict.
        self.metadata_by_id.setdefault(run_id, {}).update(metadata)

    async def get(self, run_id):
        """Real contract: publish_run re-reads persisted progress (#1538)."""
        from types import SimpleNamespace

        return SimpleNamespace(id=run_id, metadata=dict(self.metadata_by_id.get(run_id, {})))


class FakeClientPool:
    def __init__(self, should_succeed=True, fail_phones=None):
        self._should_succeed = should_succeed
        self._fail_phones = set(fail_phones or [])
        self._clients = {}
        self.released = []

    async def get_client_by_phone(self, phone, *, wait_for_flood=False):
        if not self._should_succeed or phone in self._fail_phones:
            return None
        client = self._clients.setdefault(phone, FakeClient())
        return (client, phone)

    async def release_client(self, phone):
        self.released.append(phone)

    async def resolve_dialog_entity(self, session, phone, dialog_id, dialog_type):
        return {"phone": phone, "dialog_id": dialog_id, "dialog_type": dialog_type}


class FakeClient:
    def __init__(self):
        self.sent_files = []
        self.sent_messages = []

    @property
    def raw_client(self):
        return FakeRawClient()

    async def get_entity(self, peer):
        return peer

    async def get_input_entity(self, peer):
        return peer

    async def send_file(self, entity, files, caption=None, schedule=None):
        self.sent_files.append(
            {
                "entity": entity,
                "files": files,
                "caption": caption,
                "schedule": schedule,
            }
        )
        return FakeMessage()

    async def send_message(self, entity, text, **kwargs):
        self.sent_messages.append(
            {
                "entity": entity,
                "text": text,
                "kwargs": kwargs,
            }
        )
        return FakeMessage()


class FakeRawClient:
    async def send_message(self, entity, text, file=None):
        return FakeMessage()


class FakeMessage:
    id = 12345


def make_pipeline(**overrides):
    defaults = {
        "id": 1,
        "name": "Test",
        "prompt_template": "test",
        "publish_mode": PipelinePublishMode.MODERATED,
    }
    defaults.update(overrides)
    return ContentPipeline(**defaults)


@pytest.mark.aiosqlite_serial
@pytest.mark.parametrize("reply_lost", [True, False], ids=["after-send", "before-send"])
async def test_publish_retry_preserves_delivery_state_when_relay_disconnects(db, reply_lost):
    class RelayPool(FakeClientPool):
        async def resolve_dialog_entity(self, session, phone, dialog_id, dialog_type):
            return types.InputPeerUser(dialog_id, 1)

    first_send = asyncio.Event()

    async def answer(request):
        assert isinstance(request, functions.messages.SendMessageRequest)
        if reply_lost and not first_send.is_set():
            first_send.set()
            await asyncio.Future()
        return types.UpdateShortSentMessage(id=88, pts=1, pts_count=1, date=datetime.now(timezone.utc), out=True)

    owner = FakeOwnerClient(answer)
    pool = RelayPool()
    service = PublishService(db, pool)
    pipeline = make_pipeline()
    pipeline.id = await db.repos.content_pipelines.add(
        pipeline, [], [PipelineTarget(pipeline_id=0, phone=PHONE, dialog_id=42, dialog_type="user")]
    )
    runs = db.repos.generation_runs
    run_id = await runs.create_run(pipeline.id, "offline prompt")
    await db.execute_write(
        "UPDATE generation_runs SET status='completed', moderation_status='approved', generated_text=? WHERE id=?",
        ("offline publication", run_id),
    )
    run = await runs.get(run_id)
    assert run is not None

    async with running({PHONE: owner}) as (server, connection):
        pool._clients[PHONE] = await _client(connection)
        if reply_lost:
            pending = asyncio.create_task(service.publish_run(run, pipeline))
            try:
                async with asyncio.timeout(5):
                    await first_send.wait()
                await server.stop()
                first = await asyncio.wait_for(pending, timeout=5)
            finally:
                if not pending.done():
                    pending.cancel()
                    await asyncio.gather(pending, return_exceptions=True)
        else:
            await connection.close()
            first = await service.publish_run(run, pipeline)
    saved = await runs.get(run_id)
    assert saved is not None

    async with running({PHONE: owner}) as (_, connection):
        pool._clients[PHONE] = await _client(connection)
        retry = await service.publish_run(run, pipeline)

    assert len(owner.calls) == 1
    assert first[0].uncertain is reply_lost
    assert (saved.metadata or {}).get("unconfirmed_targets", []) == ([f"{PHONE}:42"] if reply_lost else [])
    assert retry[0].success is not reply_lost


@pytest.mark.anyio
async def test_publish_keeps_claim_when_lost_reply_cannot_be_recorded(monkeypatch):
    from tg_agent.services.publish_service import _PublishUncertaintyPersistenceError

    async def lost_reply(*args, **kwargs):
        raise RelayDeliveryUnconfirmedError("offline relay disconnected")

    monkeypatch.setattr(FakeClient, "send_message", lost_reply)
    db = FakeDB(fail_set_metadata_after=0)
    db.repos.content_pipelines.set_targets([PipelineTarget(pipeline_id=1, phone=PHONE, dialog_id=42)])
    run = GenerationRun(id=1, pipeline_id=1, generated_text="offline", moderation_status="approved",
                        status="completed")

    with pytest.raises(_PublishUncertaintyPersistenceError, match="Could not persist uncertain send"):
        await PublishService(db, FakeClientPool()).publish_run(run, make_pipeline())

    assert db.repos.generation_runs.release_calls == []


# The phone and the dialog of a synthetic target, as the claim spells it (#1453).
_MARK_TARGET = "+79000000001:-1001900182"


def _marked_target_run():
    db = FakeDB()
    db.repos.content_pipelines.set_targets(
        [PipelineTarget(id=1, pipeline_id=1, phone="+79000000001", dialog_id=-1001900182)]
    )
    run = GenerationRun(id=1, pipeline_id=1, generated_text="marked", moderation_status="approved",
                        status="completed")
    return db, run


@pytest.mark.anyio
async def test_publish_marks_the_send_in_flight_until_its_outcome_is_recorded(monkeypatch):
    """#2344: the claim names the target while the request is out; the delivered write takes it back."""
    db, run = _marked_target_run()
    seen_in_flight = []
    real_send = FakeClient.send_message

    async def send_message(self, entity, text, **kwargs):
        # What the row says while the request is out; nothing written yet reads as no mark.
        saved = db.repos.generation_runs.metadata_by_id.get(1, {})
        seen_in_flight.append(saved.get("publish_in_flight"))
        return await real_send(self, entity, text, **kwargs)

    monkeypatch.setattr(FakeClient, "send_message", send_message)

    results = await PublishService(db, FakeClientPool()).publish_run(run, make_pipeline())

    assert [result.success for result in results] == [True]
    assert seen_in_flight == [_MARK_TARGET]
    saved = db.repos.generation_runs.metadata_by_id[1]
    assert saved["published_targets"] == [_MARK_TARGET]
    assert saved["publish_in_flight"] is None


@pytest.mark.anyio
async def test_publish_unconfirmed_outcome_takes_the_send_mark_back(monkeypatch):
    """An uncertain send is recorded as unconfirmed, and the same write takes the mark back (#2344)."""
    from tg_agent.database.repositories.generation_runs import publish_send_unaccounted

    async def lost_reply(*args, **kwargs):
        raise RelayDeliveryUnconfirmedError("offline relay disconnected")

    monkeypatch.setattr(FakeClient, "send_message", lost_reply)
    db, run = _marked_target_run()

    results = await PublishService(db, FakeClientPool()).publish_run(run, make_pipeline())

    assert [result.uncertain for result in results] == [True]
    saved = db.repos.generation_runs.metadata_by_id[1]
    assert saved["unconfirmed_targets"] == [_MARK_TARGET]
    assert saved["publish_in_flight"] is None
    assert publish_send_unaccounted(saved) is None


@pytest.mark.anyio
async def test_publish_leaves_the_send_marked_when_its_uncertainty_cannot_be_recorded(monkeypatch):
    """#2344, the #1383 case: the claim that stays held keeps the mark of the send that may
    be out, so no recovery releases it by age."""
    from tg_agent.database.repositories.generation_runs import publish_send_unaccounted
    from tg_agent.services.publish_service import _PublishUncertaintyPersistenceError

    async def lost_reply(*args, **kwargs):
        raise RelayDeliveryUnconfirmedError("offline relay disconnected")

    monkeypatch.setattr(FakeClient, "send_message", lost_reply)
    db, run = _marked_target_run()
    db.repos.generation_runs._fail_after = 0  # the recording write is refused

    with pytest.raises(_PublishUncertaintyPersistenceError):
        await PublishService(db, FakeClientPool()).publish_run(run, make_pipeline())

    assert db.repos.generation_runs.release_calls == []
    assert db.repos.generation_runs.in_flight_calls == [(1, _MARK_TARGET)]
    assert publish_send_unaccounted(db.repos.generation_runs.metadata_by_id[1]) == _MARK_TARGET


@pytest.mark.anyio
async def test_publish_leaves_no_mark_when_nothing_was_sent():
    """A publisher that dies before its request leaves — a missing client, a flood wait —
    leaves no mark: nothing of its run can be out (#2344)."""
    db, run = _marked_target_run()

    results = await PublishService(db, FakeClientPool(should_succeed=False)).publish_run(run, make_pipeline())

    assert [result.success for result in results] == [False]
    assert db.repos.generation_runs.in_flight_calls == []


@pytest.mark.aiosqlite_serial
async def test_an_unaccounted_send_is_not_sent_again_once_its_claim_is_released(db):
    """#2344, #1383: the release of a dead publisher's claim records the send as unconfirmed.

    The retry after the release delivers the target that was never attempted and
    reports the send that may be out for a manual check — it is not sent a
    second time — and `pipeline resolve-unconfirmed` is what settles it (#1261).
    """
    unaccounted = PipelineTarget(pipeline_id=0, phone="+79000000001", dialog_id=-1001900182)
    never_attempted = PipelineTarget(pipeline_id=0, phone="+79000000002", dialog_id=-1001900183)
    pool = FakeClientPool()
    service = PublishService(db, pool)
    pipeline = make_pipeline()
    pipeline.id = await db.repos.content_pipelines.add(pipeline, [], [unaccounted, never_attempted])
    runs = db.repos.generation_runs
    run_id = await runs.create_run(pipeline.id, "a post that may be out")
    await db.execute_write(
        "UPDATE generation_runs SET status='completed', moderation_status='approved', generated_text=? "
        "WHERE id=?",
        ("marked publication", run_id),
    )
    # The publisher died while the send to the first target was out: claimed by
    # a process that is gone, the send marked, its outcome recorded nowhere.
    assert await runs.claim_for_publish(run_id, "approved") is True
    await runs.set_metadata(
        run_id, {"publish_claim": {"pid": os.getpid(), "start_identity": "0", "previous_status": "approved"}}
    )
    await runs.mark_publish_in_flight(run_id, "+79000000001:-1001900182")
    await db.execute_write(
        "UPDATE generation_runs SET updated_at = datetime('now', '-11 minutes') WHERE id = ?", (run_id,)
    )

    assert await runs.release_expired_publish_claims() == 1
    run = await runs.get(run_id)
    assert run is not None and run.moderation_status == "approved"
    results = await service.publish_run(run, pipeline)

    assert [(result.success, result.uncertain) for result in results] == [(False, True), (True, False)]
    assert results[0].error == "Unconfirmed delivery — manual check required"
    # Nothing went to the target that may already hold the post; the other got it once.
    assert "+79000000001" not in pool._clients
    assert [sent["text"] for sent in pool._clients["+79000000002"].sent_messages] == ["marked publication"]

    # The operator checked the target and found nothing there: the target is
    # sent once, and the delivered one is not sent again.
    assert await runs.resolve_unconfirmed_target(run_id, "+79000000001:-1001900182", delivered=False)
    run = await runs.get(run_id)
    assert run is not None
    results = await service.publish_run(run, pipeline)

    assert [result.success for result in results] == [True, True]
    assert [sent["text"] for sent in pool._clients["+79000000001"].sent_messages] == ["marked publication"]
    assert len(pool._clients["+79000000002"].sent_messages) == 1
    assert (await runs.get(run_id)).moderation_status == "published"


@pytest.mark.aiosqlite_serial
async def test_a_failed_delivery_write_is_quarantined_and_never_sent_again(db, monkeypatch):
    """The review's case, end to end (#2344): Telegram answered, the delivered write
    failed. The claim stays held with the mark on the row; once the lease passes and
    the publisher is gone, the sweep quarantines the target as unconfirmed — and the
    retry sends nothing to it, until the operator settles it (#1261).
    """
    from tg_agent.services.publish_service import _PublishUncertaintyPersistenceError

    delivered_out = PipelineTarget(pipeline_id=0, phone="+79000000001", dialog_id=-1001900182)
    never_attempted = PipelineTarget(pipeline_id=0, phone="+79000000002", dialog_id=-1001900183)
    pool = FakeClientPool()
    service = PublishService(db, pool)
    pipeline = make_pipeline()
    pipeline.id = await db.repos.content_pipelines.add(pipeline, [], [delivered_out, never_attempted])
    runs = db.repos.generation_runs
    run_id = await runs.create_run(pipeline.id, "delivered but unrecorded")
    await db.execute_write(
        "UPDATE generation_runs SET status='completed', moderation_status='approved', generated_text=? WHERE id=?",
        ("unrecorded publication", run_id),
    )
    run = await runs.get(run_id)
    assert run is not None

    # One-shot failure on the delivered write; the send itself answers fine.
    original_set_metadata = runs.set_metadata
    failed = {"count": 0}

    async def one_shot_failure(target_run_id, metadata):
        if "published_targets" in metadata and failed["count"] == 0:
            failed["count"] += 1
            raise RuntimeError("simulated one-shot write failure")
        return await original_set_metadata(target_run_id, metadata)

    monkeypatch.setattr(runs, "set_metadata", one_shot_failure)

    with pytest.raises(_PublishUncertaintyPersistenceError):
        await service.publish_run(run, pipeline)

    monkeypatch.undo()
    saved = await runs.get(run_id)
    assert saved is not None
    assert saved.moderation_status == "publishing"  # the claim is held, not released
    assert saved.metadata["publish_in_flight"] == "+79000000001:-1001900182"
    assert "+79000000001" in pool._clients  # Telegram answered before the write failed

    # The publisher is gone and the lease has passed: the sweep quarantines the send.
    await runs.set_metadata(
        run_id, {"publish_claim": {"pid": os.getpid(), "start_identity": "0", "previous_status": "approved"}}
    )
    await db.execute_write(
        "UPDATE generation_runs SET updated_at = datetime('now', '-11 minutes') WHERE id = ?", (run_id,)
    )
    assert await runs.release_expired_publish_claims() == 1
    saved = await runs.get(run_id)
    assert saved is not None and saved.moderation_status == "approved"
    assert saved.metadata["unconfirmed_targets"] == ["+79000000001:-1001900182"]
    assert "publish_in_flight" not in saved.metadata

    # The retry sends nothing to the quarantined target (its one send is the
    # attempt's own); the other target gets its post.
    results = await service.publish_run(saved, pipeline)
    assert [(r.success, r.uncertain) for r in results] == [(False, True), (True, False)]
    assert len(pool._clients["+79000000001"].sent_messages) == 1
    assert [s["text"] for s in pool._clients["+79000000002"].sent_messages] == ["unrecorded publication"]

    # The operator settles the quarantined target: the post goes out once more.
    assert await runs.resolve_unconfirmed_target(run_id, "+79000000001:-1001900182", delivered=False)
    saved = await runs.get(run_id)
    assert saved is not None
    results = await service.publish_run(saved, pipeline)
    assert [r.success for r in results] == [True, True]
    assert [s["text"] for s in pool._clients["+79000000001"].sent_messages] == [
        "unrecorded publication",
        "unrecorded publication",
    ]
    assert len(pool._clients["+79000000002"].sent_messages) == 1
    assert (await runs.get(run_id)).moderation_status == "published"


@pytest.mark.anyio
async def test_publish_service_prefers_isolated_native_client_when_available():
    class NativeOnlyPool(FakeClientPool):
        def __init__(self):
            super().__init__(should_succeed=True)
            self.native_calls = 0
            self.regular_calls = 0

        async def get_native_client_by_phone(self, phone, *, wait_for_flood=False):
            self.native_calls += 1
            client = self._clients.setdefault(phone, FakeClient())
            return client, phone

        async def get_client_by_phone(self, phone, *, wait_for_flood=False):
            self.regular_calls += 1
            raise AssertionError("publishing must use the isolated client")

    db = FakeDB()
    pool = NativeOnlyPool()
    db.repos.content_pipelines.set_targets(
        [PipelineTarget(id=1, pipeline_id=1, phone="+1234567890", dialog_id=-1001234567890)]
    )
    service = PublishService(db, pool)
    run = GenerationRun(
        id=1,
        pipeline_id=1,
        generated_text="Test content",
        moderation_status="approved",
        status="completed",
    )

    results = await service.publish_run(run, make_pipeline())

    assert results[0].success is True
    assert pool.native_calls == 1
    assert pool.regular_calls == 0


@pytest.mark.anyio
async def test_publish_service_keeps_delivery_when_client_release_fails():
    class ReleaseFailurePool(FakeClientPool):
        def __init__(self):
            super().__init__(should_succeed=True)
            self.release_client = self._release_failure

        async def get_native_client_by_phone(self, phone, *, wait_for_flood=False):
            client = self._clients.setdefault(phone, FakeClient())
            return client, phone

        async def _release_failure(self, phone, *, session=None):
            raise RuntimeError("simulated disconnect failure")

    db = FakeDB()
    pool = ReleaseFailurePool()
    db.repos.content_pipelines.set_targets(
        [PipelineTarget(id=1, pipeline_id=1, phone="+1234567890", dialog_id=-1001234567890)]
    )
    service = PublishService(db, pool)
    run = GenerationRun(
        id=1,
        pipeline_id=1,
        generated_text="Test content",
        moderation_status="approved",
        status="completed",
    )

    results = await service.publish_run(run, make_pipeline())

    assert results[0].success is True
    assert db.repos.generation_runs.metadata_by_id[1]["published_targets"] == [
        "+1234567890:-1001234567890"
    ]


@pytest.mark.anyio
async def test_publish_service_defers_release_cancellation_until_delivery_is_recorded():
    from contextlib import suppress

    class SlowReleasePool(FakeClientPool):
        def __init__(self):
            super().__init__(should_succeed=True)
            self.release_started = asyncio.Event()
            self.release_allowed = asyncio.Event()
            self.release_client = self._slow_release

        async def get_native_client_by_phone(self, phone, *, wait_for_flood=False):
            client = self._clients.setdefault(phone, FakeClient())
            return client, phone

        async def _slow_release(self, phone, *, session=None):
            self.release_started.set()
            await self.release_allowed.wait()

    db = FakeDB()
    pool = SlowReleasePool()
    db.repos.content_pipelines.set_targets(
        [PipelineTarget(id=1, pipeline_id=1, phone="+1234567890", dialog_id=-1001234567890)]
    )
    service = PublishService(db, pool)
    run = GenerationRun(
        id=1,
        pipeline_id=1,
        generated_text="Test content",
        moderation_status="approved",
        status="completed",
    )

    task = asyncio.create_task(service.publish_run(run, make_pipeline()))
    await pool.release_started.wait()
    task.cancel()
    await asyncio.sleep(0)
    pool.release_allowed.set()
    with suppress(asyncio.CancelledError):
        await task

    assert db.repos.generation_runs.metadata_by_id[1]["published_targets"] == [
        "+1234567890:-1001234567890"
    ]


@pytest.mark.anyio
async def test_publish_service_no_text():
    db = FakeDB()
    pool = FakeClientPool()
    service = PublishService(db, pool)

    run = GenerationRun(
        id=1, pipeline_id=1, generated_text=None,
        moderation_status="approved", status="completed",
    )

    results = await service.publish_run(run, make_pipeline())

    assert len(results) == 1
    assert results[0].success is False
    assert "No generated text" in results[0].error


@pytest.mark.anyio
async def test_publish_service_blocks_unapproved_run_for_moderated_pipeline():
    db = FakeDB()
    pool = FakeClientPool()
    service = PublishService(db, pool)

    run = GenerationRun(
        id=1, pipeline_id=1, generated_text="Test content",
        moderation_status="pending", status="completed",
    )

    results = await service.publish_run(run, make_pipeline())

    assert len(results) == 1
    assert results[0].success is False
    assert "not approved" in results[0].error


@pytest.mark.anyio
async def test_publish_service_blocks_non_completed_run():
    """A run whose generation did not complete must never be delivered, even if
    it carries generated_text and moderation_status='approved' (issue #1036
    review, Codex). This is the service-level guard that protects EVERY publish
    entrypoint — web/CLI moderation, the dispatcher, and the agent tool — not
    just CONTENT_PUBLISH's SQL filter. No target is ever contacted."""
    db = FakeDB()
    db.repos.content_pipelines.set_targets(
        [PipelineTarget(id=1, pipeline_id=1, phone="+1234567890", dialog_id=-1001234567890)]
    )
    pool = FakeClientPool(should_succeed=True)
    service = PublishService(db, pool)

    # A failed generation that nonetheless got generated_text saved (text was
    # persisted before a later step failed) and was somehow left 'approved'.
    run = GenerationRun(
        id=1,
        pipeline_id=1,
        generated_text="Leaked content from a failed run",
        moderation_status="approved",
        status="failed",
    )

    results = await service.publish_run(run, make_pipeline(publish_mode=PipelinePublishMode.AUTO))

    assert len(results) == 1
    assert results[0].success is False
    assert "not completed" in results[0].error
    # The irreversible send was never attempted, and the run was not marked published.
    assert pool.released == []
    assert 1 not in db.repos.generation_runs.published_ids


@pytest.mark.anyio
async def test_publish_service_no_targets():
    db = FakeDB()
    pool = FakeClientPool()
    service = PublishService(db, pool)

    run = GenerationRun(
        id=1, pipeline_id=1, generated_text="Test content",
        moderation_status="approved", status="completed",
    )

    results = await service.publish_run(run, make_pipeline())

    assert len(results) == 1
    assert results[0].success is False
    assert "No targets" in results[0].error


@pytest.mark.anyio
async def test_publish_service_success():
    db = FakeDB()
    db.repos.content_pipelines.set_targets(
        [PipelineTarget(id=1, pipeline_id=1, phone="+1234567890", dialog_id=-1001234567890)]
    )
    pool = FakeClientPool(should_succeed=True)
    service = PublishService(db, pool)

    run = GenerationRun(
        id=1,
        pipeline_id=1,
        generated_text="Test content for publishing",
        moderation_status="approved",
        status="completed",
    )

    results = await service.publish_run(run, make_pipeline())

    assert len(results) == 1
    assert results[0].success is True
    assert results[0].message_id == 12345
    assert 1 in db.repos.generation_runs.published_ids
    assert pool.released == ["+1234567890"]


@pytest.mark.anyio
async def test_publish_service_partial_failure_records_delivered():
    """Partial multi-target failure records delivered targets and does NOT mark published (issue #633)."""
    db = FakeDB()
    db.repos.content_pipelines.set_targets(
        [
            PipelineTarget(id=1, pipeline_id=1, phone="+1111111111", dialog_id=-1001),
            PipelineTarget(id=2, pipeline_id=1, phone="+2222222222", dialog_id=-1002),
        ]
    )
    # Second target has no available client → fails.
    pool = FakeClientPool(fail_phones={"+2222222222"})
    service = PublishService(db, pool)

    run = GenerationRun(
        id=1,
        pipeline_id=1,
        generated_text="Test content",
        moderation_status="approved",
        status="completed",
    )

    results = await service.publish_run(run, make_pipeline())

    assert [r.success for r in results] == [True, False]
    # Not fully published → run stays eligible for retry.
    assert 1 not in db.repos.generation_runs.published_ids
    # The delivered target is persisted so a retry can skip it.
    assert db.repos.generation_runs.metadata_by_id[1]["published_targets"] == ["+1111111111:-1001"]


@pytest.mark.anyio
async def test_publish_service_retry_skips_delivered_targets():
    """A retry skips already-delivered targets (no duplicate) and completes the run (issue #633)."""
    db = FakeDB()
    db.repos.content_pipelines.set_targets(
        [
            PipelineTarget(id=1, pipeline_id=1, phone="+1111111111", dialog_id=-1001),
            PipelineTarget(id=2, pipeline_id=1, phone="+2222222222", dialog_id=-1002),
        ]
    )
    # On retry every client is available again.
    pool = FakeClientPool()
    service = PublishService(db, pool)

    # Simulate a prior attempt that already delivered to the first target.
    # Progress is persisted state — the retry must read it from the DB, not
    # from the handed-in run snapshot (#1538), so the run itself carries none.
    run = GenerationRun(
        id=1,
        pipeline_id=1,
        generated_text="Test content",
        moderation_status="approved",
        status="completed",
    )
    await db.repos.generation_runs.set_metadata(1, {"published_targets": ["+1111111111:-1001"]})

    results = await service.publish_run(run, make_pipeline())

    assert [r.success for r in results] == [True, True]
    # First target was skipped — never acquired a client, so no duplicate send.
    assert "+1111111111" not in pool._clients
    # Second target was actually sent.
    assert "+2222222222" in pool._clients
    assert len(pool._clients["+2222222222"].sent_messages) == 1
    # All targets delivered → run is now marked published.
    assert 1 in db.repos.generation_runs.published_ids
    assert db.repos.generation_runs.metadata_by_id[1]["published_targets"] == [
        "+1111111111:-1001",
        "+2222222222:-1002",
    ]


@pytest.mark.anyio
async def test_publish_service_text_send_disables_link_preview():
    """Text posts send with link_preview=False — a bare URL in a digest post
    must not render a Telegram web preview card (PR #1693 review follow-up)."""
    db = FakeDB()
    db.repos.content_pipelines.set_targets(
        [PipelineTarget(id=1, pipeline_id=1, phone="+1111111111", dialog_id=-1001)]
    )
    pool = FakeClientPool()
    service = PublishService(db, pool)

    run = GenerationRun(
        id=1,
        pipeline_id=1,
        generated_text="Digest item https://example.com/post",
        moderation_status="approved",
        status="completed",
    )

    results = await service.publish_run(run, make_pipeline())

    assert results[0].success is True
    sent = pool._clients["+1111111111"].sent_messages[0]
    assert sent["kwargs"]["link_preview"] is False


@pytest.mark.anyio
async def test_publish_service_all_targets_already_delivered():
    """All targets already delivered: no new sends, set_metadata NOT called, run marked published (issue #633)."""
    db = FakeDB()
    db.repos.content_pipelines.set_targets(
        [
            PipelineTarget(id=1, pipeline_id=1, phone="+1111111111", dialog_id=-1001),
            PipelineTarget(id=2, pipeline_id=1, phone="+2222222222", dialog_id=-1002),
        ]
    )
    pool = FakeClientPool()
    service = PublishService(db, pool)

    # A prior attempt already delivered to every target (persisted state — the
    # only place the retry reads progress from, #1538).
    run = GenerationRun(
        id=1,
        pipeline_id=1,
        generated_text="Test content",
        moderation_status="approved",
        status="completed",
    )
    await db.repos.generation_runs.set_metadata(
        1, {"published_targets": ["+1111111111:-1001", "+2222222222:-1002"]}
    )

    results = await service.publish_run(run, make_pipeline())

    # Every target was skipped — reported success, no client acquired, no send.
    assert [r.success for r in results] == [True, True]
    assert pool._clients == {}
    assert pool.released == []
    # newly_delivered is empty → set_metadata must NOT be called again
    # (no clobber, no redundant write) — only the pre-existing progress row.
    assert db.repos.generation_runs.set_metadata_calls == 1
    # All results succeeded → idempotent re-publish still closes the run.
    assert 1 in db.repos.generation_runs.published_ids


@pytest.mark.anyio
async def test_publish_service_allows_auto_pipeline_without_approval():
    db = FakeDB()
    db.repos.content_pipelines.set_targets(
        [PipelineTarget(id=1, pipeline_id=1, phone="+1234567890", dialog_id=-1001234567890)]
    )
    pool = FakeClientPool(should_succeed=True)
    service = PublishService(db, pool)

    run = GenerationRun(
        id=1,
        pipeline_id=1,
        generated_text="Auto-publish content",
        moderation_status="pending",
        status="completed",
    )

    results = await service.publish_run(
        run,
        make_pipeline(publish_mode=PipelinePublishMode.AUTO),
    )

    assert len(results) == 1
    assert results[0].success is True
    assert pool.released == ["+1234567890"]


@pytest.mark.anyio
async def test_publish_service_client_unavailable():
    db = FakeDB()
    db.repos.content_pipelines.set_targets(
        [PipelineTarget(id=1, pipeline_id=1, phone="+1234567890", dialog_id=-1001234567890)]
    )
    pool = FakeClientPool(should_succeed=False)
    service = PublishService(db, pool)

    run = GenerationRun(
        id=1, pipeline_id=1, generated_text="Test content",
        moderation_status="approved", status="completed",
    )

    results = await service.publish_run(run, make_pipeline())

    assert len(results) == 1
    assert results[0].success is False
    assert "No client" in results[0].error
    assert pool.released == []


# === Additional tests for image, timeout, edge cases ===


@pytest.mark.anyio
async def test_publish_service_with_image_url():
    """Publishes via send_file when run has image_url."""
    db = FakeDB()
    db.repos.content_pipelines.set_targets(
        [PipelineTarget(id=1, pipeline_id=1, phone="+1234567890", dialog_id=-1001234567890)]
    )
    pool = FakeClientPool(should_succeed=True)
    service = PublishService(db, pool)

    run = GenerationRun(
        id=1,
        pipeline_id=1,
        generated_text="Content with image",
        image_url="https://example.com/image.jpg",
        moderation_status="approved",
        status="completed",
    )

    results = await service.publish_run(run, make_pipeline())

    assert len(results) == 1
    assert results[0].success is True
    client_result = await pool.get_client_by_phone("+1234567890")
    assert client_result is not None
    client, _phone = client_result
    assert client.sent_files == [
        {
            "entity": {"phone": "+1234567890", "dialog_id": -1001234567890, "dialog_type": None},
            "files": run.image_url,
            "caption": run.generated_text,
            "schedule": None,
        }
    ]
    assert client.sent_messages == []


@pytest.mark.anyio
async def test_publish_service_whitespace_text():
    """Empty/whitespace generated_text is skipped."""
    db = FakeDB()
    db.repos.content_pipelines.set_targets(
        [PipelineTarget(id=1, pipeline_id=1, phone="+1234567890", dialog_id=-1001234567890)]
    )
    pool = FakeClientPool(should_succeed=True)
    service = PublishService(db, pool)

    run = GenerationRun(
        id=1,
        pipeline_id=1,
        generated_text="   \n\t  ",  # Whitespace only
        moderation_status="approved",
        status="completed",
    )

    results = await service.publish_run(run, make_pipeline())

    assert len(results) == 1
    assert results[0].success is False
    assert "No generated text" in results[0].error


@pytest.mark.anyio
async def test_publish_service_entity_resolution_fail():
    """Entity resolution failure produces error result."""
    db = FakeDB()
    db.repos.content_pipelines.set_targets(
        [PipelineTarget(id=1, pipeline_id=1, phone="+1234567890", dialog_id=-1001234567890)]
    )

    class FailingEntityPool(FakeClientPool):
        async def resolve_dialog_entity(self, session, phone, dialog_id, dialog_type):
            return None  # Entity resolution fails

    pool = FailingEntityPool(should_succeed=True)
    service = PublishService(db, pool)

    run = GenerationRun(
        id=1,
        pipeline_id=1,
        generated_text="Test content",
        moderation_status="approved",
        status="completed",
    )

    results = await service.publish_run(run, make_pipeline())

    assert len(results) == 1
    assert results[0].success is False
    assert "Could not resolve" in results[0].error


@pytest.mark.anyio
async def test_publish_service_timeout():
    """asyncio.TimeoutError produces 'Timeout' error."""
    db = FakeDB()
    db.repos.content_pipelines.set_targets(
        [PipelineTarget(id=1, pipeline_id=1, phone="+1234567890", dialog_id=-1001234567890)]
    )

    import asyncio

    class TimeoutPool(FakeClientPool):
        async def get_client_by_phone(self, phone, *, wait_for_flood=False):
            raise asyncio.TimeoutError()

    pool = TimeoutPool(should_succeed=True)
    service = PublishService(db, pool)

    run = GenerationRun(
        id=1,
        pipeline_id=1,
        generated_text="Test content",
        moderation_status="approved",
        status="completed",
    )

    results = await service.publish_run(run, make_pipeline())

    assert len(results) == 1
    assert results[0].success is False
    assert "Timeout" in results[0].error


@pytest.mark.anyio
async def test_publish_service_missing_run_id():
    """Missing run id returns early error."""
    db = FakeDB()
    pool = FakeClientPool()
    service = PublishService(db, pool)

    run = GenerationRun(id=None, pipeline_id=1, generated_text="text", moderation_status="approved", status="completed")
    results = await service.publish_run(run, make_pipeline())

    assert len(results) == 1
    assert results[0].success is False
    assert "Missing" in results[0].error


@pytest.mark.anyio
async def test_publish_service_missing_pipeline_id():
    """Missing pipeline id returns early error."""
    db = FakeDB()
    pool = FakeClientPool()
    service = PublishService(db, pool)

    run = GenerationRun(id=1, pipeline_id=1, generated_text="text", moderation_status="approved", status="completed")
    results = await service.publish_run(run, make_pipeline(id=None))

    assert len(results) == 1
    assert results[0].success is False
    assert "Missing" in results[0].error


@pytest.mark.anyio
async def test_publish_service_with_reply_to():
    """Sends message with reply_to when metadata has publish_reply."""
    db = FakeDB()
    db.repos.content_pipelines.set_targets(
        [PipelineTarget(id=1, pipeline_id=1, phone="+1234567890", dialog_id=-1001234567890)]
    )
    pool = FakeClientPool(should_succeed=True)
    service = PublishService(db, pool)

    run = GenerationRun(
        id=1,
        pipeline_id=1,
        generated_text="Reply content",
        moderation_status="approved",
        status="completed",
        metadata={"publish_reply": True, "reply_to_message_id": 42},
    )

    results = await service.publish_run(run, make_pipeline(publish_mode=PipelinePublishMode.AUTO))

    assert len(results) == 1
    assert results[0].success is True


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("exc", "error"),
    [(ValueError("unexpected error"), "unexpected error"), (RuntimeError(), "RuntimeError")],
)
async def test_publish_service_general_exception(exc, error):
    """General exception during publishing produces an error result that says why —
    also for an exception raised without a message (#1968)."""
    db = FakeDB()
    db.repos.content_pipelines.set_targets(
        [PipelineTarget(id=1, pipeline_id=1, phone="+1234567890", dialog_id=-1001234567890)]
    )

    class ExceptionPool(FakeClientPool):
        async def get_client_by_phone(self, phone, *, wait_for_flood=False):
            raise exc

    pool = ExceptionPool(should_succeed=True)
    service = PublishService(db, pool)

    run = GenerationRun(
        id=1,
        pipeline_id=1,
        generated_text="Test content",
        moderation_status="approved",
        status="completed",
    )

    results = await service.publish_run(run, make_pipeline())

    assert len(results) == 1
    assert results[0].success is False
    assert results[0].error == error


@pytest.mark.anyio
async def test_publish_service_preview_targets():
    """preview_targets returns target info dicts."""
    db = FakeDB()
    db.repos.content_pipelines.set_targets(
        [
            PipelineTarget(
                id=1, pipeline_id=1, phone="+1234567890",
                dialog_id=-1001234567890, title="Test Channel", dialog_type="channel",
            )
        ]
    )
    pool = FakeClientPool()
    service = PublishService(db, pool)

    preview = await service.preview_targets(1)

    assert len(preview) == 1
    assert preview[0]["phone"] == "+1234567890"
    assert preview[0]["title"] == "Test Channel"
    assert preview[0]["type"] == "channel"


@pytest.mark.anyio
async def test_publish_service_resolve_entity_fallback():
    """_resolve_entity falls back to resolve_input_entity when pool has no resolver."""
    db = FakeDB()
    db.repos.content_pipelines.set_targets(
        [PipelineTarget(id=1, pipeline_id=1, phone="+1234567890", dialog_id=-1001234567890)]
    )

    class NoResolverPool(FakeClientPool):
        # Remove resolve_dialog_entity so fallback path is taken
        resolve_dialog_entity = None

    pool = NoResolverPool(should_succeed=True)
    service = PublishService(db, pool)

    run = GenerationRun(
        id=1, pipeline_id=1, generated_text="Test",
        moderation_status="approved",
        status="completed",
    )

    results = await service.publish_run(run, make_pipeline(publish_mode=PipelinePublishMode.AUTO))
    # Should succeed via fallback resolve_input_entity
    assert results[0].success is True


@pytest.mark.anyio
async def test_publish_service_resolve_entity_no_wait_for():
    """_resolve_entity must await resolve_dialog_entity directly without
    asyncio.wait_for to avoid orphaned background Telethon requests on
    timeout.  Issue #795."""

    import asyncio
    from unittest.mock import patch

    db = FakeDB()
    db.repos.content_pipelines.set_targets(
        [PipelineTarget(id=1, pipeline_id=1, phone="+1234567890", dialog_id=-1001234567890)]
    )

    resolved_entity = {"phone": "+1234567890", "dialog_id": -1001234567890, "dialog_type": None}

    class DirectAwaitPool(FakeClientPool):
        async def resolve_dialog_entity(self, session, phone, dialog_id, dialog_type):
            return resolved_entity

    pool = DirectAwaitPool(should_succeed=True)
    service = PublishService(db, pool)

    with patch("asyncio.wait_for", wraps=asyncio.wait_for) as mock_wait_for:
        run = GenerationRun(
            id=1, pipeline_id=1, generated_text="Test",
            moderation_status="approved",
            status="completed",
        )
        results = await service.publish_run(run, make_pipeline(publish_mode=PipelinePublishMode.AUTO))

    assert results[0].success is True
    # wait_for must NOT be called — resolve_dialog_entity is awaited directly
    for call in mock_wait_for.call_args_list:
        # The only allowed wait_for calls are for send_message/publish_files in _publish_to_target
        pos_args = call[0]
        if pos_args:
            coro_name = getattr(pos_args[0], "__name__", "") or ""
            assert "resolve" not in str(coro_name).lower(), (
                f"asyncio.wait_for called on resolve operation: {call}"
            )


# === issue #1116: per-target progress must be persisted incrementally so a DB
# failure after a partial delivery cannot lose already-delivered targets and
# cause a duplicate send on retry. ===


@pytest.mark.anyio
async def test_publish_service_persists_progress_after_each_delivery():
    """Per-target delivery is persisted after EACH successful send, not once at
    the end (issue #1116).

    The single end-of-loop set_metadata is the data-loss hole: if that one write
    fails after 2 of 3 targets were already delivered, the run goes FAILED with
    NO published_targets recorded, so the retry re-sends to the 2 already-
    delivered targets → duplicate. Writing progress incrementally bounds the loss
    to at most the single in-flight target.
    """
    db = FakeDB()
    db.repos.content_pipelines.set_targets(
        [
            PipelineTarget(id=1, pipeline_id=1, phone="+1111111111", dialog_id=-1001),
            PipelineTarget(id=2, pipeline_id=1, phone="+2222222222", dialog_id=-1002),
            PipelineTarget(id=3, pipeline_id=1, phone="+3333333333", dialog_id=-1003),
        ]
    )
    pool = FakeClientPool()
    service = PublishService(db, pool)

    run = GenerationRun(
        id=1,
        pipeline_id=1,
        generated_text="Test content",
        moderation_status="approved",
        status="completed",
    )

    results = await service.publish_run(run, make_pipeline())

    assert [r.success for r in results] == [True, True, True]
    # One write per delivered target — progress is incremental, not a single
    # end-of-loop write whose failure would lose every delivered target.
    assert db.repos.generation_runs.set_metadata_calls == 3
    assert db.repos.generation_runs.metadata_by_id[1]["published_targets"] == [
        "+1111111111:-1001",
        "+2222222222:-1002",
        "+3333333333:-1003",
    ]
    assert 1 in db.repos.generation_runs.published_ids


@pytest.mark.anyio
async def test_publish_service_failed_delivery_write_keeps_the_claim_and_the_mark():
    """A delivered write that fails after Telegram answered (#2344 review): the post
    is out for that target, so the claim is not released and the mark of the send
    stays on the row — the release of such a claim quarantines the target as
    unconfirmed, and a retry then sends nothing to it (pinned end to end below).
    """
    targets = [
        PipelineTarget(id=1, pipeline_id=1, phone="+1111111111", dialog_id=-1001),
        PipelineTarget(id=2, pipeline_id=1, phone="+2222222222", dialog_id=-1002),
    ]

    # Attempt 1: the 1st write lands, the 2nd write (after the 2nd delivery) fails.
    db = FakeDB(fail_set_metadata_after=1)
    db.repos.content_pipelines.set_targets(targets)
    pool1 = FakeClientPool()
    service1 = PublishService(db, pool1)

    run = GenerationRun(
        id=1,
        pipeline_id=1,
        generated_text="Test content",
        moderation_status="approved",
        status="completed",
    )

    from tg_agent.services.publish_service import _PublishUncertaintyPersistenceError

    with pytest.raises(_PublishUncertaintyPersistenceError):
        await service1.publish_run(run, make_pipeline())

    # Telegram answered for both targets, but only the 1st was persisted. The
    # claim is held and the send to the 2nd target stays marked: nothing of it
    # may be sent again — the old "re-send the in-flight target" floor is gone.
    assert set(pool1._clients) == {"+1111111111", "+2222222222"}
    assert db.repos.generation_runs.metadata_by_id[1]["published_targets"] == ["+1111111111:-1001"]
    assert db.repos.generation_runs.release_calls == []
    from tg_agent.database.repositories.generation_runs import publish_send_unaccounted

    assert publish_send_unaccounted(db.repos.generation_runs.metadata_by_id[1]) == "+2222222222:-1002"


# === issue #1383: the irreversible send must not be wrapped in
# asyncio.wait_for. Cancelling the local wait does not cancel an MTProto request
# already accepted by Telegram, so a retry can otherwise publish a duplicate.
# The fake send below completes slowly and proves that the service awaits the
# actual delivery before recording published_targets. ===


class _SlowSendClient(FakeClient):
    """A client whose send completes after a short delay."""

    async def send_message(self, entity, text, **kwargs):
        await super().send_message(entity, text, **kwargs)  # record the attempt
        await asyncio.sleep(0.02)
        return FakeMessage()

    async def send_file(self, entity, files, caption=None, schedule=None):
        await super().send_file(entity, files, caption=caption, schedule=schedule)
        await asyncio.sleep(0.02)
        return FakeMessage()


class _SlowSendPool(FakeClientPool):
    async def get_client_by_phone(self, phone, *, wait_for_flood=False):
        if not self._should_succeed or phone in self._fail_phones:
            return None
        client = self._clients.setdefault(phone, _SlowSendClient())
        return (client, phone)


@pytest.mark.anyio
async def test_publish_service_slow_send_is_recorded_as_delivered():
    """A slow send is awaited and recorded as delivered, rather than cancelled."""
    from unittest.mock import patch

    import tg_agent.services.publish_service as ps

    db = FakeDB()
    db.repos.content_pipelines.set_targets(
        [PipelineTarget(id=1, pipeline_id=1, phone="+1234567890", dialog_id=-1001234567890)]
    )
    pool = _SlowSendPool(should_succeed=True)
    service = PublishService(db, pool)

    run = GenerationRun(
        id=1,
        pipeline_id=1,
        generated_text="Test content",
        moderation_status="approved",
        status="completed",
    )

    # The first wait expires, but the shielded send completes during the grace
    # period and is recorded as delivered rather than cancelled.
    with (
        patch.object(ps, "SEND_TIMEOUT_SEC", 0.005),
        patch.object(ps, "SEND_CONFIRMATION_GRACE_SEC", 0.05),
    ):
        results = await service.publish_run(run, make_pipeline())

    assert results[0].success is True
    assert results[0].uncertain is False
    md = db.repos.generation_runs.metadata_by_id[1]
    assert md["published_targets"] == ["+1234567890:-1001234567890"]
    assert md.get("unconfirmed_targets", []) == []
    assert 1 in db.repos.generation_runs.published_ids


@pytest.mark.anyio
async def test_publish_service_slow_send_not_resent_on_retry():
    """A slow-but-completed send is not repeated on a subsequent publish."""
    db = FakeDB()
    db.repos.content_pipelines.set_targets(
        [PipelineTarget(id=1, pipeline_id=1, phone="+1234567890", dialog_id=-1001234567890)]
    )
    pool = _SlowSendPool(should_succeed=True)
    service = PublishService(db, pool)

    run = GenerationRun(
        id=1,
        pipeline_id=1,
        generated_text="Test content",
        moderation_status="approved",
        status="completed",
    )

    first_results = await service.publish_run(run, make_pipeline())
    assert first_results[0].success is True
    assert len(pool._clients["+1234567890"].sent_messages) == 1
    assert db.repos.generation_runs.metadata_by_id[1]["published_targets"] == [
        "+1234567890:-1001234567890"
    ]

    retry_pool = _SlowSendPool(should_succeed=True)
    retry_service = PublishService(db, retry_pool)
    retry_run = GenerationRun(
        id=1,
        pipeline_id=1,
        generated_text="Test content",
        moderation_status="approved",
        status="completed",
        metadata=dict(db.repos.generation_runs.metadata_by_id[1]),
    )
    retry_results = await retry_service.publish_run(retry_run, make_pipeline())

    assert retry_pool._clients == {}
    assert retry_results[0].success is True
    assert 1 in db.repos.generation_runs.published_ids


@pytest.mark.anyio
async def test_publish_service_slow_image_send_is_recorded_as_delivered():
    """The image send is also awaited before progress is persisted (#1383)."""
    from unittest.mock import patch

    import tg_agent.services.publish_service as ps

    db = FakeDB()
    db.repos.content_pipelines.set_targets(
        [PipelineTarget(id=1, pipeline_id=1, phone="+1234567890", dialog_id=-1001234567890)]
    )
    pool = _SlowSendPool(should_succeed=True)
    service = PublishService(db, pool)

    run = GenerationRun(
        id=1,
        pipeline_id=1,
        generated_text="Content with image",
        image_url="https://example.com/image.jpg",
        moderation_status="approved",
        status="completed",
    )

    with (
        patch.object(ps, "SEND_TIMEOUT_SEC", 0.005),
        patch.object(ps, "SEND_CONFIRMATION_GRACE_SEC", 0.05),
    ):
        results = await service.publish_run(run, make_pipeline())

    assert results[0].success is True
    assert results[0].uncertain is False
    assert len(pool._clients["+1234567890"].sent_files) == 1
    assert db.repos.generation_runs.metadata_by_id[1]["published_targets"] == [
        "+1234567890:-1001234567890"
    ]
    assert 1 in db.repos.generation_runs.published_ids


class _StalledSendClient(FakeClient):
    def __init__(self):
        super().__init__()
        self.cancelled = False

    async def send_message(self, entity, text, **kwargs):
        await super().send_message(entity, text, **kwargs)
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            self.cancelled = True
            raise


class _StalledSendPool(FakeClientPool):
    async def get_client_by_phone(self, phone, *, wait_for_flood=False):
        if not self._should_succeed or phone in self._fail_phones:
            return None
        client = self._clients.setdefault(phone, _StalledSendClient())
        return (client, phone)


@pytest.mark.anyio
async def test_publish_service_stalled_send_is_bounded_and_unconfirmed():
    """A send that never completes cannot strand the sequential dispatcher."""
    from unittest.mock import patch

    import tg_agent.services.publish_service as ps

    db = FakeDB()
    db.repos.content_pipelines.set_targets(
        [PipelineTarget(id=1, pipeline_id=1, phone="+1234567890", dialog_id=-1001234567890)]
    )
    pool = _StalledSendPool(should_succeed=True)
    service = PublishService(db, pool)
    run = GenerationRun(
        id=1,
        pipeline_id=1,
        generated_text="Test content",
        moderation_status="approved",
        status="completed",
    )

    with (
        patch.object(ps, "SEND_TIMEOUT_SEC", 0.005),
        patch.object(ps, "SEND_CONFIRMATION_GRACE_SEC", 0.005),
    ):
        # The bound under test is SEND_TIMEOUT_SEC (5ms); this outer guard only
        # catches a truly stuck dispatcher. Generous headroom: under the mutmut
        # stats sandbox every call detours through trampolines, and 0.1s was
        # too tight for the same stall logic to finish.
        results = await asyncio.wait_for(service.publish_run(run, make_pipeline()), timeout=10.0)

    assert results[0].success is False
    assert results[0].uncertain is True
    assert db.repos.generation_runs.metadata_by_id[1]["unconfirmed_targets"] == [
        "+1234567890:-1001234567890"
    ]
    assert pool._clients["+1234567890"].cancelled is True
    assert 1 not in db.repos.generation_runs.published_ids


@pytest.mark.anyio
async def test_publish_service_cancelled_send_is_persisted_unconfirmed():
    """Cancellation during a send must preserve retry-safe uncertainty."""
    from contextlib import suppress
    from unittest.mock import patch

    import tg_agent.services.publish_service as ps

    db = FakeDB()
    db.repos.content_pipelines.set_targets(
        [PipelineTarget(id=1, pipeline_id=1, phone="+1234567890", dialog_id=-1001234567890)]
    )
    pool = _StalledSendPool(should_succeed=True)
    service = PublishService(db, pool)
    run = GenerationRun(
        id=1,
        pipeline_id=1,
        generated_text="Test content",
        moderation_status="approved",
        status="completed",
    )

    with patch.object(ps, "SEND_TIMEOUT_SEC", 30.0):
        task = asyncio.create_task(service.publish_run(run, make_pipeline()))
        while not pool._clients:
            await asyncio.sleep(0)
        task.cancel()
        with suppress(asyncio.CancelledError):
            await task

    assert db.repos.generation_runs.metadata_by_id[1]["unconfirmed_targets"] == [
        "+1234567890:-1001234567890"
    ]
    assert 1 not in db.repos.generation_runs.published_ids


@pytest.mark.anyio
async def test_publish_service_cancelled_send_persistence_failure_holds_claim():
    """If uncertainty cannot be persisted, the run stays fail-closed."""
    from unittest.mock import patch

    import tg_agent.services.publish_service as ps

    db = FakeDB(fail_set_metadata_after=0)
    db.repos.content_pipelines.set_targets(
        [PipelineTarget(id=1, pipeline_id=1, phone="+1234567890", dialog_id=-1001234567890)]
    )
    pool = _StalledSendPool(should_succeed=True)
    service = PublishService(db, pool)
    run = GenerationRun(
        id=1,
        pipeline_id=1,
        generated_text="Test content",
        moderation_status="approved",
        status="completed",
    )

    with patch.object(ps, "SEND_TIMEOUT_SEC", 30.0):
        task = asyncio.create_task(service.publish_run(run, make_pipeline()))
        while not pool._clients:
            await asyncio.sleep(0)
        task.cancel()
        with pytest.raises(ps._PublishUncertaintyPersistenceError):
            await task

    assert db.repos.generation_runs.release_calls == []


@pytest.mark.anyio
async def test_publish_service_grace_wait_cancellation_is_persisted_unconfirmed():
    """A cancellation during the confirmation-grace wait is the same in-flight
    uncertainty as the first wait's (#2344 review): the grace wait sits inside
    the timeout handler, whose sibling CancelledError arm cannot catch it — the
    send is drained, the target persisted unconfirmed, the cancellation
    propagated with the claim free to release only because the uncertainty is
    already on record."""
    from contextlib import suppress
    from unittest.mock import patch

    import tg_agent.services.publish_service as ps

    db = FakeDB()
    db.repos.content_pipelines.set_targets(
        [PipelineTarget(id=1, pipeline_id=1, phone="+1234567890", dialog_id=-1001234567890)]
    )
    pool = _StalledSendPool(should_succeed=True)
    service = PublishService(db, pool)
    run = GenerationRun(
        id=1,
        pipeline_id=1,
        generated_text="Test content",
        moderation_status="approved",
        status="completed",
    )

    with (
        patch.object(ps, "SEND_TIMEOUT_SEC", 0.05),
        patch.object(ps, "SEND_CONFIRMATION_GRACE_SEC", 5.0),
    ):
        task = asyncio.create_task(service.publish_run(run, make_pipeline()))
        while not pool._clients:
            await asyncio.sleep(0)
        await asyncio.sleep(0.15)  # the first wait timed out; the grace wait runs
        task.cancel()
        with suppress(asyncio.CancelledError):
            await task

    assert db.repos.generation_runs.metadata_by_id[1]["unconfirmed_targets"] == [
        "+1234567890:-1001234567890"
    ]
    assert pool._clients["+1234567890"].cancelled is True
    assert 1 not in db.repos.generation_runs.published_ids


@pytest.mark.anyio
async def test_publish_service_grace_wait_persistence_failure_holds_claim():
    """A cancellation during the grace wait whose uncertainty write fails keeps
    the claim held (#2344 review) — a released claim would let a retry race a
    send that may still land."""
    from unittest.mock import patch

    import tg_agent.services.publish_service as ps

    db = FakeDB(fail_set_metadata_after=0)
    db.repos.content_pipelines.set_targets(
        [PipelineTarget(id=1, pipeline_id=1, phone="+1234567890", dialog_id=-1001234567890)]
    )
    pool = _StalledSendPool(should_succeed=True)
    service = PublishService(db, pool)
    run = GenerationRun(
        id=1,
        pipeline_id=1,
        generated_text="Test content",
        moderation_status="approved",
        status="completed",
    )

    with (
        patch.object(ps, "SEND_TIMEOUT_SEC", 0.05),
        patch.object(ps, "SEND_CONFIRMATION_GRACE_SEC", 5.0),
    ):
        task = asyncio.create_task(service.publish_run(run, make_pipeline()))
        while not pool._clients:
            await asyncio.sleep(0)
        await asyncio.sleep(0.15)  # in the grace wait
        task.cancel()
        with pytest.raises(ps._PublishUncertaintyPersistenceError):
            await task

    assert db.repos.generation_runs.release_calls == []


@pytest.mark.anyio
async def test_publish_service_cancelled_registry_write_holds_claim():
    """Telegram has returned the post; a cancellation inside the send-registry
    write must not release the claim (#2344 review) — the caller's finally
    would let a retry send the same post again. The exit fails closed."""
    from unittest.mock import patch

    import tg_agent.services.publish_service as ps

    db = FakeDB()
    db.repos.content_pipelines.set_targets(
        [PipelineTarget(id=1, pipeline_id=1, phone="+1234567890", dialog_id=-1001234567890)]
    )
    pool = FakeClientPool(should_succeed=True)
    service = PublishService(db, pool)
    run = GenerationRun(
        id=1,
        pipeline_id=1,
        generated_text="Test content",
        moderation_status="approved",
        status="completed",
    )

    async def cancelling_record_send(*_args, **_kwargs):
        raise asyncio.CancelledError()

    with patch.object(ps, "record_send", cancelling_record_send), pytest.raises(
        ps._PublishUncertaintyPersistenceError
    ):
        await service.publish_run(run, make_pipeline())

    assert db.repos.generation_runs.release_calls == []
    assert 1 not in db.repos.generation_runs.published_ids


@pytest.mark.anyio
async def test_publish_service_timeout_before_send_is_plain_retryable_failure():
    """A timeout BEFORE the send (client acquisition / flood wait) is a plain,
    retry-eligible failure — NOT an unconfirmed delivery. Nothing was dispatched,
    so the target must NOT be poisoned into unconfirmed_targets (#1239)."""
    import asyncio

    class ClientAcquireTimeoutPool(FakeClientPool):
        async def get_client_by_phone(self, phone, *, wait_for_flood=False):
            raise asyncio.TimeoutError()

    db = FakeDB()
    db.repos.content_pipelines.set_targets(
        [PipelineTarget(id=1, pipeline_id=1, phone="+1234567890", dialog_id=-1001234567890)]
    )
    pool = ClientAcquireTimeoutPool(should_succeed=True)
    service = PublishService(db, pool)

    run = GenerationRun(
        id=1,
        pipeline_id=1,
        generated_text="Test content",
        moderation_status="approved",
        status="completed",
    )

    results = await service.publish_run(run, make_pipeline())

    assert results[0].success is False
    assert results[0].uncertain is False
    assert results[0].error == "Timeout"
    # No send happened → nothing recorded as unconfirmed; the run can safely retry.
    assert 1 not in db.repos.generation_runs.metadata_by_id
    assert 1 not in db.repos.generation_runs.published_ids


@pytest.mark.anyio
async def test_publish_service_s3_refresh_timeout_is_plain_retryable_not_unconfirmed():
    """A timeout in refresh_s3_url (pre-send S3 re-signing) must stay a plain
    retry-eligible failure — the send never started, so the target must NOT be
    mislabeled uncertain/unconfirmed (issue #1239, Codex re-review). The narrow
    send-only try/except is what guarantees this: refresh_s3_url runs ABOVE it.
    """
    import asyncio
    from unittest.mock import patch

    db = FakeDB()
    db.repos.content_pipelines.set_targets(
        [PipelineTarget(id=1, pipeline_id=1, phone="+1234567890", dialog_id=-1001234567890)]
    )
    pool = FakeClientPool(should_succeed=True)
    service = PublishService(db, pool)

    run = GenerationRun(
        id=1,
        pipeline_id=1,
        generated_text="Content with image",
        image_url="https://example.com/image.jpg",
        moderation_status="approved",
        status="completed",
    )

    async def _boom(_url):
        raise asyncio.TimeoutError()

    # refresh_s3_url is imported inside _publish_to_target from tg_agent.services.s3_store.
    with patch("tg_agent.services.s3_store.refresh_s3_url", _boom):
        results = await service.publish_run(run, make_pipeline())

    assert results[0].success is False
    # Pre-send timeout → plain retryable failure via the OUTER handler, NOT uncertain.
    assert results[0].uncertain is False
    assert results[0].error == "Timeout"
    # The image send was never attempted (refresh failed first).
    assert pool._clients["+1234567890"].sent_files == []
    # Nothing poisoned into unconfirmed_targets — the run stays cleanly retryable.
    assert 1 not in db.repos.generation_runs.metadata_by_id
    assert 1 not in db.repos.generation_runs.published_ids


@pytest.mark.anyio
async def test_publish_service_failed_delivery_write_after_two_deliveries_holds_the_claim():
    """The exact #1116 headline, closed completely now (#2344 review): 3 targets,
    delivered to all 3, the DB failure strikes on the NEXT write — the claim is
    held and the send to the 3rd target stays marked. The retry sends nothing to
    any of the three: the first two are on record, the third waits for the
    operator (pinned end to end in the repository-backed test above).
    """
    targets = [
        PipelineTarget(id=1, pipeline_id=1, phone="+1111111111", dialog_id=-1001),
        PipelineTarget(id=2, pipeline_id=1, phone="+2222222222", dialog_id=-1002),
        PipelineTarget(id=3, pipeline_id=1, phone="+3333333333", dialog_id=-1003),
    ]

    # Attempt 1: the first TWO writes land (targets 1 and 2 persisted), the THIRD
    # write — after the 3rd delivery — fails.
    db = FakeDB(fail_set_metadata_after=2)
    db.repos.content_pipelines.set_targets(targets)
    pool1 = FakeClientPool()
    service1 = PublishService(db, pool1)

    run = GenerationRun(
        id=1,
        pipeline_id=1,
        generated_text="Test content",
        moderation_status="approved",
        status="completed",
    )

    from tg_agent.services.publish_service import _PublishUncertaintyPersistenceError

    with pytest.raises(_PublishUncertaintyPersistenceError):
        await service1.publish_run(run, make_pipeline())

    # All three were physically sent, the first two writes landed, and the third
    # send stays marked with its claim held — nothing is ever re-sent blind.
    assert {"+1111111111", "+2222222222", "+3333333333"} <= set(pool1._clients)
    assert db.repos.generation_runs.metadata_by_id[1]["published_targets"] == [
        "+1111111111:-1001",
        "+2222222222:-1002",
    ]
    assert db.repos.generation_runs.release_calls == []
    from tg_agent.database.repositories.generation_runs import publish_send_unaccounted

    assert publish_send_unaccounted(db.repos.generation_runs.metadata_by_id[1]) == "+3333333333:-1003"
