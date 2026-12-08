import pytest

from tg_agent.models import (
    CollectionTask,
    CollectionTaskStatus,
    CollectionTaskType,
    PipelinePublishMode,
    PipelineRunTaskPayload,
)
from tg_agent.scheduler.service import SchedulerManager
from tg_agent.services.unified_dispatcher import UnifiedDispatcher


class FakePipeline:
    def __init__(self, id, generate_interval_minutes, is_active=True):
        self.id = id
        self.generate_interval_minutes = generate_interval_minutes
        self.is_active = is_active
        # A real ContentPipeline always carries its publish mode: the
        # PIPELINE_RUN handler reads it to tell an AUTO draft (#2208).
        self.publish_mode = PipelinePublishMode.AUTO


class FakePipelineBundle:
    def __init__(self, pipelines):
        self._pipelines = pipelines

    async def get_all(self, active_only=True):
        return self._pipelines


class FakeJob:
    def __init__(self, id):
        self.id = id


class FakeScheduler:
    def __init__(self, existing_jobs=None):
        self.added = []
        self.removed = []
        self.existing = existing_jobs or []

    def get_jobs(self):
        return list(self.existing)

    def add_job(self, func, trigger, id=None, replace_existing=False, args=None):
        self.added.append({"func": func, "trigger": trigger, "id": id, "args": args})
        # emulate job presence
        self.existing.append(FakeJob(id))

    def remove_job(self, job_id):
        self.removed.append(job_id)
        self.existing = [j for j in self.existing if j.id != job_id]


@pytest.mark.anyio
async def test_sync_pipeline_jobs_registers_only_content_generate():
    """Exactly one periodic job per pipeline (content_generate_). Registering
    pipeline_run_ too generated content twice per interval (audit #835/2), and any
    leftover periodic pipeline_run_ job must be cleaned up."""
    p1 = FakePipeline(1, 10, is_active=True)
    p2 = FakePipeline(2, 20, is_active=True)
    bundle = FakePipelineBundle([p1, p2])
    mgr = SchedulerManager()
    mgr._pipeline_bundle = bundle
    # leftover periodic pipeline_run_ job from before the fix
    fake_existing_job = FakeJob("pipeline_run_3")
    scheduler = FakeScheduler(existing_jobs=[fake_existing_job])
    mgr._scheduler = scheduler

    await mgr.sync_pipeline_jobs()

    ids = [a["id"] for a in scheduler.added]
    assert ids == ["content_generate_1", "content_generate_2"]
    assert not any(i.startswith("pipeline_run_") for i in ids)
    assert "pipeline_run_3" in scheduler.removed


class FakeSettings(dict):
    """Settings dict that also answers the decision-journal lookup (#1315)."""

    def __init__(self, values=None, decided=()):
        super().__init__(values or {})
        self.decided = set(decided)

    async def has_setting_decision(self, key):
        return key in self.decided


class FakeSchedulerBundle:
    def __init__(self, settings=None, decided=()):
        self.settings = FakeSettings(settings, decided)

    async def get_setting(self, key):
        return self.settings.get(key)

    async def set_setting(self, key, value):
        self.settings[key] = value


@pytest.mark.anyio
async def test_sync_pipeline_jobs_canonicalizes_legacy_split_disabled_state():
    """Pre-#835/2 an operator could disable content_generate_<id> while leaving
    pipeline_run_<id> enabled (the live job). After the fix content_generate_ is the
    only periodic job, so honoring that stale disabled flag would drop the pipeline's
    only job. sync must re-enable content_generate_ in that legacy split state."""
    p1 = FakePipeline(1, 10, is_active=True)
    bundle = FakePipelineBundle([p1])
    mgr = SchedulerManager()
    mgr._pipeline_bundle = bundle
    mgr._scheduler = FakeScheduler()
    # legacy split: content_generate_1 disabled, pipeline_run_1 enabled (the live toggle)
    mgr._scheduler_bundle = FakeSchedulerBundle(
        {"scheduler_job_disabled:content_generate_1": "1"}
    )

    await mgr.sync_pipeline_jobs()

    ids = [a["id"] for a in mgr._scheduler.added]
    assert "content_generate_1" in ids, "the surviving job must be re-enabled, not dropped"
    # the disabled flag is cleared and the one-time guard is set
    assert mgr._scheduler_bundle.settings["scheduler_job_disabled:content_generate_1"] == "0"
    assert mgr._scheduler_bundle.settings["scheduler_pipeline_jobs_canonicalized"] == "1"


@pytest.mark.anyio
async def test_sync_pipeline_jobs_respects_deliberate_disable_after_canonicalization():
    """Once canonicalized, a deliberate later disable of content_generate_ must be honored
    (the one-time guard prevents re-enabling it)."""
    p1 = FakePipeline(1, 10, is_active=True)
    mgr = SchedulerManager()
    mgr._pipeline_bundle = FakePipelineBundle([p1])
    mgr._scheduler = FakeScheduler()
    mgr._scheduler_bundle = FakeSchedulerBundle(
        {
            "scheduler_job_disabled:content_generate_1": "1",
            "scheduler_pipeline_jobs_canonicalized": "1",
        }
    )

    await mgr.sync_pipeline_jobs()

    ids = [a["id"] for a in mgr._scheduler.added]
    assert "content_generate_1" not in ids, "deliberate disable after canonicalization is honored"
    assert mgr._scheduler_bundle.settings["scheduler_job_disabled:content_generate_1"] == "1"


@pytest.mark.anyio
async def test_get_potential_jobs_does_not_advertise_pipeline_run():
    """get_potential_jobs must not list pipeline_run_<id> (it is no longer a periodic job);
    only content_generate_<id> is a togglable potential job."""
    p1 = FakePipeline(1, 10, is_active=True)
    mgr = SchedulerManager()
    mgr._pipeline_bundle = FakePipelineBundle([p1])

    jobs = await mgr.get_potential_jobs()
    job_ids = [j["job_id"] for j in jobs]
    assert "content_generate_1" in job_ids
    assert "pipeline_run_1" not in job_ids



# --- UnifiedDispatcher pipeline run handling (missing env) ---
class FakeTasksRepo:
    def __init__(self):
        self.calls = []

    async def update_collection_task(
        self, task_id, status, messages_collected=None, error=None, note=None
    ):
        self.calls.append(
            {
                "task_id": task_id,
                "status": status,
                "messages_collected": messages_collected,
                "error": error,
                "note": note,
            }
        )

    async def get_collection_task(self, task_id):
        # The cancellation gate re-reads the row (#2208): this task stands
        # there uncancelled.
        return CollectionTask(id=task_id, task_type=CollectionTaskType.PIPELINE_RUN)


class FakePipelineService:
    def __init__(self, pipeline_bundle):
        self._pipeline = pipeline_bundle

    async def get(self, pipeline_id):
        return self._pipeline


@pytest.mark.anyio
async def test_pipeline_run_handler_without_env_marks_failed():
    fake_tasks = FakeTasksRepo()
    # collector and channel_bundle can be dummies; handler will fail early due to missing env
    ud = UnifiedDispatcher(collector=None, channel_bundle=None, tasks_repo=fake_tasks)

    payload = PipelineRunTaskPayload(pipeline_id=1)
    task = CollectionTask(id=99, task_type=CollectionTaskType.PIPELINE_RUN, payload=payload)

    await ud._handle_pipeline_run(task)

    assert fake_tasks.calls, "update_collection_task was not called"
    last = fake_tasks.calls[-1]
    assert last["status"] == CollectionTaskStatus.FAILED
    assert last["error"] is not None
    assert "Pipeline execution environment not configured" in last["error"]


@pytest.mark.anyio
async def test_pipeline_run_handler_uses_content_generation_service(monkeypatch):
    fake_tasks = FakeTasksRepo()
    pipeline = FakePipeline(1, 10, is_active=True)
    pipeline.prompt_template = "Summarize"
    pipeline.name = "Digest"
    pipeline.llm_model = "test-model"

    captured = {}

    class FakeDraftNotificationService:
        def __init__(self, db, notifier):
            captured["notification_notifier"] = notifier

    class FakeQualityScoringService:
        def __init__(self, db, **kwargs):
            captured["quality_db"] = db

    class FakeContentGenerationService:
        def __init__(
            self,
            db,
            search_engine,
            notification_service=None,
            quality_service=None,
            **kwargs,
        ):
            captured["notification_service"] = notification_service
            captured["quality_service"] = quality_service

        async def generate(self, pipeline, model=None, **kwargs):
            from tg_agent.models import GenerationRun

            return GenerationRun(id=77, pipeline_id=pipeline.id, status="completed")

    monkeypatch.setattr(
        "tg_agent.services.unified_dispatcher.PipelineService",
        FakePipelineService,
        raising=False,
    )
    monkeypatch.setattr(
        "tg_agent.services.pipeline_service.PipelineService",
        FakePipelineService,
        raising=True,
    )
    monkeypatch.setattr(
        "tg_agent.services.draft_notification_service.DraftNotificationService",
        FakeDraftNotificationService,
        raising=True,
    )
    monkeypatch.setattr(
        "tg_agent.services.quality_scoring_service.QualityScoringService",
        FakeQualityScoringService,
        raising=True,
    )
    monkeypatch.setattr(
        "tg_agent.services.content_generation_service.ContentGenerationService",
        FakeContentGenerationService,
        raising=True,
    )

    ud = UnifiedDispatcher(
        collector=None,
        channel_bundle=None,
        tasks_repo=fake_tasks,
        search_engine=object(),
        pipeline_bundle=pipeline,
        db=object(),
        notifier=object(),
    )

    payload = PipelineRunTaskPayload(pipeline_id=1)
    task = CollectionTask(id=100, task_type=CollectionTaskType.PIPELINE_RUN, payload=payload)

    await ud._handle_pipeline_run(task)

    assert captured["notification_service"] is not None
    assert captured["quality_service"] is not None
    assert fake_tasks.calls[-1]["status"] == CollectionTaskStatus.COMPLETED
    assert fake_tasks.calls[-1]["note"] == "Pipeline run id=77"
