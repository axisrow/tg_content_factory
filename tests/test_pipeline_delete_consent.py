import asyncio
import json

import pytest

from tg_agent.agent.permission_gate import (
    AgentRequestContext,
    PermissionGate,
    reset_request_context,
    set_request_context,
)
from tg_agent.agent.tools import build_agent_tool_registry
from tg_agent.agent.tools.permissions import ToolAccessState
from tg_agent.models import ContentPipeline


@pytest.fixture
async def pipelines(db):
    repo = db.repos.content_pipelines
    first, second = [await repo.add(ContentPipeline(name=name), [], []) for name in ("daily", "weekly")]
    delete = next(t.handler for t in build_agent_tool_registry(db) if t.name == "delete_pipeline")
    return repo, first, second, delete


@pytest.mark.anyio
async def test_model_confirmation_alone_cannot_delete(pipelines):
    repo, first, _, delete = pipelines
    await delete({"pipeline_id": first, "confirm": True})
    assert await repo.get_by_id(first) is not None


@pytest.mark.anyio
@pytest.mark.parametrize("access", [ToolAccessState.ALLOWED, ToolAccessState.REQUESTABLE])
async def test_one_approval_only_deletes_displayed_pipeline(pipelines, access):
    repo, first, second, delete = pipelines
    gate = PermissionGate()
    queue = asyncio.Queue()
    ctx = AgentRequestContext("session", 1, queue, permission_gate=gate, tool_access_policy={"delete_pipeline": access})
    token = set_request_context(ctx)
    try:
        for target, choice in [(first, "once"), (second, "session"), (second, "deny")]:
            task = asyncio.create_task(delete({"pipeline_id": target, "confirm": True}))
            try:
                event = json.loads((await asyncio.wait_for(queue.get(), 2)).removeprefix("data: "))
                assert event["type"] == "permission_request"
                assert event["tool"] == f"delete_pipeline(pipeline_id={target})"
                assert await repo.get_by_id(target) is not None
                assert gate.resolve(event["request_id"], choice)
                await asyncio.wait_for(task, 2)
            finally:
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
            assert await repo.get_by_id(first) is None
            assert await repo.get_by_id(second) is not None
    finally:
        reset_request_context(token)


@pytest.mark.anyio
async def test_explicit_deny_never_prompts(pipelines):
    repo, first, _, delete = pipelines
    queue = asyncio.Queue()
    ctx = AgentRequestContext(
        "session",
        1,
        queue,
        permission_gate=PermissionGate(),
        tool_access_policy={"delete_pipeline": ToolAccessState.DENIED},
    )
    token = set_request_context(ctx)
    try:
        await asyncio.wait_for(delete({"pipeline_id": first, "confirm": True}), 2)
        assert queue.empty()
        assert await repo.get_by_id(first) is not None
    finally:
        reset_request_context(token)
