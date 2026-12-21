"""Tests for all 14 pipeline node handlers."""
from __future__ import annotations

from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from telethon import TelegramClient, types
from telethon.sessions import MemorySession
from telethon_floodgate import TelegramRateLimitedError

from tests.helpers import make_pipeline_node_message
from tg_agent.services.pipeline_nodes import NodeContext
from tg_agent.services.pipeline_nodes.handlers import (
    AgentLoopHandler,
    ConditionHandler,
    DelayHandler,
    DeleteMessageHandler,
    EditMessageHandler,
    FilterHandler,
    ForwardHandler,
    ImageGenerateHandler,
    LlmGenerateHandler,
    LlmRefineHandler,
    NotifyHandler,
    PublishHandler,
    ReactHandler,
    RetrieveContextHandler,
    SearchQueryTriggerHandler,
    SourceHandler,
)
from tg_agent.services.pipeline_result import get_action_counts
from tg_agent.services.telegram_actions import ForwardMessagesResult

# Shared message factory (deduped into tests/helpers.py).
_msg = make_pipeline_node_message


def _search_engine(messages=None, semantic_available=True, has_index=None):
    result = MagicMock()
    result.messages = messages if messages is not None else [_msg()]
    engine = AsyncMock()
    engine.semantic_available = semantic_available
    # has_semantic_index() = "semantic backend available AND embeddings actually indexed".
    # Default mirrors semantic_available so existing tests keep their meaning; pass has_index
    # explicitly to exercise the "available but never indexed" gate.
    indexed = semantic_available if has_index is None else has_index
    engine.has_semantic_index = AsyncMock(return_value=indexed)
    engine.search_hybrid = AsyncMock(return_value=result)
    engine.search_semantic = AsyncMock(return_value=result)
    engine.search_local = AsyncMock(return_value=result)
    return engine


# ── SourceHandler ──────────────────────────────────────────────────────────────


@pytest.mark.anyio
async def test_source_handler_sets_channel_ids():
    ctx = NodeContext()
    await SourceHandler().execute({"channel_ids": [1, 2, 3]}, ctx, {})
    assert ctx.get_global("source_channel_ids") == [1, 2, 3]


# ── RetrieveContextHandler ────────────────────────────────────────────────────


@pytest.mark.anyio
async def test_retrieve_context_no_search_engine():
    ctx = NodeContext()
    await RetrieveContextHandler().execute({}, ctx, {})
    assert ctx.get_global("context_messages") == []
    errors = ctx.get_errors()
    assert any(e["code"] == "missing_dependency" for e in errors)


@pytest.mark.anyio
async def test_retrieve_context_hybrid_with_semantic():
    ctx = NodeContext()
    engine = _search_engine([_msg("hybrid")])
    await RetrieveContextHandler().execute({"method": "hybrid", "limit": 5}, ctx, {"search_engine": engine})
    engine.search_hybrid.assert_awaited_once()
    assert len(ctx.get_global("context_messages")) == 1
    assert ctx.get_global("context_messages")[0].text == "hybrid"


@pytest.mark.anyio
async def test_retrieve_context_semantic_method():
    ctx = NodeContext()
    engine = _search_engine([_msg("semantic")])
    await RetrieveContextHandler().execute({"method": "semantic"}, ctx, {"search_engine": engine})
    engine.search_semantic.assert_awaited_once()
    assert ctx.get_global("context_messages")[0].text == "semantic"


@pytest.mark.anyio
async def test_retrieve_context_fallback_to_local():
    ctx = NodeContext()
    engine = _search_engine([_msg("local")], semantic_available=False)
    await RetrieveContextHandler().execute({"method": "hybrid"}, ctx, {"search_engine": engine})
    engine.search_local.assert_awaited_once()
    assert ctx.get_global("context_messages")[0].text == "local"


@pytest.mark.anyio
async def test_retrieve_context_hybrid_without_index_uses_local():
    # Regression: semantic backend importable (numpy is a base dep) but NOTHING indexed.
    # Must NOT call search_hybrid (which would embed the query via an external provider) —
    # fall back to local search so an LLM-only, never-indexed deployment makes no embedding call.
    ctx = NodeContext()
    engine = _search_engine([_msg("local")], semantic_available=True, has_index=False)
    await RetrieveContextHandler().execute({"method": "hybrid"}, ctx, {"search_engine": engine})
    engine.search_local.assert_awaited_once()
    engine.search_hybrid.assert_not_awaited()
    assert ctx.get_global("context_messages")[0].text == "local"


@pytest.mark.anyio
async def test_retrieve_context_semantic_without_index_uses_local():
    # Same gate for the explicit "semantic" method.
    ctx = NodeContext()
    engine = _search_engine([_msg("local")], semantic_available=True, has_index=False)
    await RetrieveContextHandler().execute({"method": "semantic"}, ctx, {"search_engine": engine})
    engine.search_local.assert_awaited_once()
    engine.search_semantic.assert_not_awaited()


@pytest.mark.anyio
async def test_retrieve_context_search_exception():
    ctx = NodeContext()
    engine = AsyncMock()
    engine.semantic_available = True
    engine.search_hybrid = AsyncMock(side_effect=RuntimeError("boom"))
    await RetrieveContextHandler().execute({"method": "hybrid"}, ctx, {"search_engine": engine})
    assert ctx.get_global("context_messages") == []


@pytest.mark.anyio
async def test_retrieve_context_single_source_scopes_channel():
    ctx = NodeContext()
    ctx.set_global("source_channel_ids", [42])
    engine = _search_engine([_msg("hybrid")])
    await RetrieveContextHandler().execute({"method": "hybrid"}, ctx, {"search_engine": engine})
    _, kwargs = engine.search_hybrid.await_args
    assert kwargs["channel_id"] == 42


@pytest.mark.anyio
async def test_retrieve_context_uses_preseeded_channel_scope_when_multiple_sources():
    ctx = NodeContext()
    ctx.set_global("source_channel_ids", [1, 2])
    ctx.set_global("channel_id", 99)
    engine = _search_engine([_msg("hybrid")])
    await RetrieveContextHandler().execute({"method": "hybrid"}, ctx, {"search_engine": engine})
    _, kwargs = engine.search_hybrid.await_args
    assert kwargs["channel_id"] == 99


# ── LlmGenerateHandler ────────────────────────────────────────────────────────


@pytest.mark.anyio
async def test_llm_generate_no_provider_raises():
    ctx = NodeContext()
    with pytest.raises(RuntimeError, match="no provider_callable"):
        await LlmGenerateHandler().execute({}, ctx, {})


@pytest.mark.anyio
async def test_llm_generate_provider_returns_str():
    ctx = NodeContext()
    ctx.set_global("context_messages", [])

    async def provider(prompt, model="", max_tokens=512, temperature=0.7):
        return "hello world"

    await LlmGenerateHandler().execute(
        {"prompt_template": "say: {source_messages}"}, ctx, {"provider_callable": provider}
    )
    assert ctx.get_global("generated_text") == "hello world"
    assert ctx.get_global("citations") == []


@pytest.mark.anyio
async def test_llm_generate_provider_returns_dict():
    ctx = NodeContext()
    m = _msg(text="source text", channel_title="Chan", date=datetime(2024, 3, 15, tzinfo=timezone.utc))
    ctx.set_global("context_messages", [m])

    async def provider(prompt, model="", max_tokens=512, temperature=0.7):
        return {"text": "generated", "citations": ["a"]}

    await LlmGenerateHandler().execute(
        {"prompt_template": "write: {source_messages}"}, ctx, {"provider_callable": provider}
    )
    assert ctx.get_global("generated_text") == "generated"
    assert ctx.get_global("citations") == ["a"]


@pytest.mark.anyio
async def test_llm_generate_source_parts_format():
    ctx = NodeContext()
    m = _msg(text="body", channel_title="Title", date=datetime(2024, 6, 1, 12, 0, tzinfo=timezone.utc))
    m.message_id = 99
    ctx.set_global("context_messages", [m])

    captured = {}

    async def provider(prompt, model="", max_tokens=512, temperature=0.7):
        captured["prompt"] = prompt
        return "ok"

    await LlmGenerateHandler().execute(
        {"prompt_template": "{source_messages}"}, ctx, {"provider_callable": provider}
    )
    assert "[Title] body (id:99 date:2024-06-01T12:00:00+00:00)" in captured["prompt"]


# ── The run's --max-tokens/--temperature reach the LLM nodes (#2462) ──────────
#
# `pipeline run`/`generate` carry --max-tokens/--temperature; on a graph
# pipeline the LLM nodes used to read their own config and the options changed
# nothing. The run's values are the defaults of a silent node; a node config
# that sets its own wins — the CLI values are always present (both options have
# command defaults), so the reverse precedence would silently retune every
# graph whose nodes carry explicit budgets.


def _capturing_provider():
    captured = {}

    async def provider(prompt, model="", max_tokens=512, temperature=0.7):
        captured["max_tokens"] = max_tokens
        captured["temperature"] = temperature
        return "ok"

    return provider, captured


@pytest.mark.anyio
async def test_llm_generate_silent_node_takes_the_run_budget():
    provider, captured = _capturing_provider()
    ctx = NodeContext()
    ctx.set_global("context_messages", [])

    await LlmGenerateHandler().execute(
        {"prompt_template": "{source_messages}"},
        ctx,
        {"provider_callable": provider, "max_tokens": 321, "temperature": 0.25},
    )

    assert captured == {"max_tokens": 321, "temperature": 0.25}


@pytest.mark.anyio
async def test_llm_generate_zero_temperature_from_the_run_is_honored():
    provider, captured = _capturing_provider()
    ctx = NodeContext()
    ctx.set_global("context_messages", [])

    await LlmGenerateHandler().execute(
        {"prompt_template": "{source_messages}"},
        ctx,
        {"provider_callable": provider, "max_tokens": 256, "temperature": 0.0},
    )

    assert captured == {"max_tokens": 256, "temperature": 0.0}


@pytest.mark.anyio
async def test_llm_generate_explicit_node_config_beats_the_run_budget():
    provider, captured = _capturing_provider()
    ctx = NodeContext()
    ctx.set_global("context_messages", [])

    await LlmGenerateHandler().execute(
        {"prompt_template": "{source_messages}", "max_tokens": 77, "temperature": 0.9},
        ctx,
        {"provider_callable": provider, "max_tokens": 321, "temperature": 0.25},
    )

    assert captured == {"max_tokens": 77, "temperature": 0.9}


@pytest.mark.anyio
async def test_llm_generate_without_run_values_keeps_the_handler_defaults():
    provider, captured = _capturing_provider()
    ctx = NodeContext()
    ctx.set_global("context_messages", [])

    await LlmGenerateHandler().execute({"prompt_template": "{source_messages}"}, ctx, {"provider_callable": provider})

    assert captured == {"max_tokens": 2000, "temperature": 0.7}


@pytest.mark.anyio
async def test_llm_refine_silent_node_takes_the_run_budget_and_config_beats_it():
    provider, captured = _capturing_provider()
    ctx = NodeContext()
    ctx.set_global("generated_text", "draft")

    await LlmRefineHandler().execute({"prompt": "Rewrite: {text}"}, ctx, {"provider_callable": provider})
    assert captured == {"max_tokens": 1000, "temperature": 0.7}

    await LlmRefineHandler().execute(
        {"prompt": "Rewrite: {text}", "max_tokens": 55},
        ctx,
        {"provider_callable": provider, "max_tokens": 321, "temperature": 0.25},
    )
    assert captured == {"max_tokens": 55, "temperature": 0.25}

    await LlmRefineHandler().execute(
        {"prompt": "Rewrite: {text}"},
        ctx,
        {"provider_callable": provider, "max_tokens": 321, "temperature": 0.25},
    )
    assert captured == {"max_tokens": 321, "temperature": 0.25}


@pytest.mark.anyio
async def test_agent_loop_silent_node_takes_the_run_budget_and_config_beats_it():
    provider, captured = _capturing_provider()
    ctx = NodeContext()
    ctx.set_global("context_messages", [])

    await AgentLoopHandler().execute({}, ctx, {"provider_callable": provider, "agent_tools": {}})
    assert captured == {"max_tokens": 2000, "temperature": 0.7}

    await AgentLoopHandler().execute(
        {"temperature": 0.1},
        ctx,
        {"provider_callable": provider, "agent_tools": {}, "max_tokens": 321, "temperature": 0.25},
    )
    assert captured == {"max_tokens": 321, "temperature": 0.1}


# ── LlmRefineHandler ──────────────────────────────────────────────────────────


@pytest.mark.anyio
async def test_llm_refine_no_provider_raises():
    ctx = NodeContext()
    with pytest.raises(RuntimeError, match="no provider_callable"):
        await LlmRefineHandler().execute({}, ctx, {})


@pytest.mark.anyio
async def test_llm_refine_with_generated_text():
    ctx = NodeContext()
    ctx.set_global("generated_text", "original")

    provider = AsyncMock(return_value="refined")
    await LlmRefineHandler().execute({"prompt": "Rewrite: {text}"}, ctx, {"provider_callable": provider})
    assert ctx.get_global("generated_text") == "refined"
    provider.assert_awaited_once()


@pytest.mark.anyio
async def test_llm_refine_fallback_to_context_messages():
    ctx = NodeContext()
    msgs = [_msg(text="first"), _msg(text="second"), _msg(text="third"), _msg(text="fourth")]
    ctx.set_global("context_messages", msgs)

    captured = {}

    async def provider(prompt, model="", max_tokens=512, temperature=0.7):
        captured["prompt"] = prompt
        return "refined from messages"

    await LlmRefineHandler().execute({"prompt": "{text}"}, ctx, {"provider_callable": provider})
    assert "first" in captured["prompt"]
    assert "second" in captured["prompt"]
    assert "third" in captured["prompt"]
    assert "fourth" not in captured["prompt"]
    assert ctx.get_global("generated_text") == "refined from messages"


@pytest.mark.anyio
async def test_llm_refine_provider_returns_empty_no_update():
    ctx = NodeContext()
    ctx.set_global("generated_text", "keep this")

    async def provider(prompt, model="", max_tokens=512, temperature=0.7):
        return ""

    await LlmRefineHandler().execute({"prompt": "{text}"}, ctx, {"provider_callable": provider})
    assert ctx.get_global("generated_text") == "keep this"


# ── ImageGenerateHandler ─────────────────────────────────────────────────────


@pytest.mark.anyio
async def test_image_generate_no_service():
    ctx = NodeContext()
    ctx.set_global("generated_text", "a cat")
    await ImageGenerateHandler().execute({"model": "test"}, ctx, {})
    assert ctx.get_global("image_url") is None
    errors = ctx.get_errors()
    assert any(e["code"] == "missing_dependency" for e in errors)


@pytest.mark.anyio
async def test_image_generate_no_model():
    ctx = NodeContext()
    svc = AsyncMock()
    await ImageGenerateHandler().execute({}, ctx, {"image_service": svc})
    svc.generate.assert_not_awaited()


@pytest.mark.anyio
async def test_image_generate_success():
    ctx = NodeContext()
    ctx.set_global("generated_text", "a sunset")
    svc = AsyncMock()
    svc.generate = AsyncMock(return_value="https://img.example/1.png")
    await ImageGenerateHandler().execute({"model": "flux"}, ctx, {"image_service": svc})
    assert ctx.get_global("image_url") == "https://img.example/1.png"


@pytest.mark.anyio
async def test_image_generate_exception_no_crash():
    ctx = NodeContext()
    ctx.set_global("generated_text", "x")
    svc = AsyncMock()
    svc.generate = AsyncMock(side_effect=RuntimeError("img fail"))
    await ImageGenerateHandler().execute({"model": "flux"}, ctx, {"image_service": svc})
    assert ctx.get_global("image_url") is None


@pytest.mark.anyio
async def test_image_generate_reuses_orphan_without_rebilling():
    """Graph retry must reuse a prior failed run's paid image, not re-bill (#1117).

    ContentGenerationService resolves the orphan into services['reusable_image']
    as (source_run_id, url). The handler must claim+consume it and skip the paid
    image_service.generate() call entirely.
    """
    ctx = NodeContext()
    ctx.set_global("generated_text", "a sunset")
    svc = AsyncMock()
    svc.generate = AsyncMock(return_value="https://img.example/fresh.png")

    db = MagicMock()
    db.repos.generation_runs.claim_orphan_image = AsyncMock()

    await ImageGenerateHandler().execute(
        {"model": "flux"},
        ctx,
        {
            "image_service": svc,
            "reusable_image": (11, "https://img.example/paid.png"),
            "run_id": 22,
            "db": db,
        },
    )

    # The paid provider call was NOT made — reuse only.
    svc.generate.assert_not_awaited()
    # The orphan was claimed+consumed (source 11 → target 22).
    db.repos.generation_runs.claim_orphan_image.assert_awaited_once_with(
        11, 22, "https://img.example/paid.png"
    )
    assert ctx.get_global("image_url") == "https://img.example/paid.png"


@pytest.mark.anyio
async def test_image_generate_no_orphan_bills_normally():
    """With no reusable image, the graph path still generates a fresh one (#1117)."""
    ctx = NodeContext()
    ctx.set_global("generated_text", "a sunset")
    svc = AsyncMock()
    svc.generate = AsyncMock(return_value="https://img.example/fresh.png")
    db = MagicMock()
    db.repos.generation_runs.claim_orphan_image = AsyncMock()

    await ImageGenerateHandler().execute(
        {"model": "flux"},
        ctx,
        {"image_service": svc, "reusable_image": None, "run_id": 22, "db": db},
    )

    svc.generate.assert_awaited_once()
    db.repos.generation_runs.claim_orphan_image.assert_not_awaited()
    assert ctx.get_global("image_url") == "https://img.example/fresh.png"


# ── PublishHandler ────────────────────────────────────────────────────────────


@pytest.mark.anyio
async def test_publish_without_reply():
    ctx = NodeContext()
    await PublishHandler().execute(
        {"targets": [{"dialog_id": -100}], "mode": "auto"}, ctx, {}
    )
    assert ctx.get_global("publish_targets") == [{"dialog_id": -100}]
    assert ctx.get_global("publish_mode") == "auto"
    assert ctx.get_global("publish_reply") is False


@pytest.mark.anyio
async def test_publish_with_reply_and_messages():
    ctx = NodeContext()
    m = _msg(message_id=42)
    ctx.set_global("context_messages", [m])
    await PublishHandler().execute({"targets": [], "reply": True}, ctx, {})
    assert ctx.get_global("publish_reply") is True
    assert ctx.get_global("reply_to_message_id") == 42


@pytest.mark.anyio
async def test_publish_with_reply_empty_messages():
    ctx = NodeContext()
    ctx.set_global("context_messages", [])
    await PublishHandler().execute({"targets": [], "reply": True}, ctx, {})
    assert ctx.get_global("reply_to_message_id") is None


# ── NotifyHandler ─────────────────────────────────────────────────────────────


@pytest.mark.anyio
async def test_notify_no_service():
    ctx = NodeContext()
    ctx.set_global("generated_text", "hello")
    await NotifyHandler().execute({}, ctx, {})
    errors = ctx.get_errors()
    assert any(e["code"] == "missing_dependency" for e in errors)


@pytest.mark.anyio
async def test_notify_success(caplog):
    ctx = NodeContext()
    ctx.set_global("generated_text", "news")
    ctx.set_global("trigger_channel_title", "Chan")
    svc = AsyncMock()
    with caplog.at_level("INFO", logger="tg_agent.services.pipeline_nodes.handlers"):
        await NotifyHandler().execute(
            {"message_template": "[{channel_title}] {text}"}, ctx, {"notification_service": svc}
        )
    svc.send_text.assert_awaited_once_with("[Chan] news")
    # Regression: node_id was assigned only inside the missing-service guard, so the
    # success log raised NameError that the bare `except` swallowed — silently turning
    # a successful send into a false "failed to send" warning. Assert the real outcome.
    assert any("notification sent" in r.message for r in caplog.records)
    assert not any("failed to send" in r.message for r in caplog.records)


@pytest.mark.anyio
async def test_notify_send_raises():
    ctx = NodeContext()
    ctx.set_global("generated_text", "x")
    svc = AsyncMock()
    svc.send_text = AsyncMock(side_effect=RuntimeError("fail"))
    await NotifyHandler().execute({}, ctx, {"notification_service": svc})
    # No crash


# ── FilterHandler ─────────────────────────────────────────────────────────────


@pytest.mark.anyio
async def test_filter_keywords_match():
    ctx = NodeContext()
    m1 = _msg(text="buy cheap crypto")
    m2 = _msg(text="nice weather")
    ctx.set_global("context_messages", [m1, m2])
    await FilterHandler().execute({"type": "keywords", "keywords": ["crypto"]}, ctx, {})
    assert ctx.get_global("context_messages") == [m1]


@pytest.mark.anyio
async def test_filter_match_links():
    ctx = NodeContext()
    m1 = _msg(text="visit https://example.com now")
    m2 = _msg(text="plain text")
    ctx.set_global("context_messages", [m1, m2])
    await FilterHandler().execute({"type": "keywords", "keywords": [], "match_links": True}, ctx, {})
    assert ctx.get_global("context_messages") == [m1]


@pytest.mark.anyio
async def test_filter_service_message():
    ctx = NodeContext()
    m1 = _msg(text="user joined the group")
    m2 = _msg(text="normal msg")
    ctx.set_global("context_messages", [m1, m2])
    await FilterHandler().execute(
        {"type": "service_message", "service_types": ["user joined"]}, ctx, {}
    )
    assert ctx.get_global("context_messages") == [m1]


@pytest.mark.anyio
async def test_filter_anonymous_sender():
    ctx = NodeContext()
    m1 = _msg(sender_id=None, sender_name=None)
    m2 = _msg(sender_id=123, sender_name="User")
    ctx.set_global("context_messages", [m1, m2])
    await FilterHandler().execute({"type": "anonymous_sender"}, ctx, {})
    assert ctx.get_global("context_messages") == [m1]


@pytest.mark.anyio
async def test_filter_regex():
    ctx = NodeContext()
    m1 = _msg(text="price: $100")
    m2 = _msg(text="no price here")
    ctx.set_global("context_messages", [m1, m2])
    await FilterHandler().execute({"type": "regex", "pattern": r"price.*\$\d+"}, ctx, {})
    assert ctx.get_global("context_messages") == [m1]


@pytest.mark.anyio
async def test_filter_invalid_regex():
    ctx = NodeContext()
    m1 = _msg(text="anything")
    ctx.set_global("context_messages", [m1])
    await FilterHandler().execute({"type": "regex", "pattern": "[invalid"}, ctx, {})
    assert ctx.get_global("context_messages") == []


@pytest.mark.anyio
async def test_filter_message_filter_service_join():
    ctx = NodeContext()
    m1 = _msg(text="joined")
    m1.message_kind = "service"
    m1.service_action_semantic = "join"
    m1.sender_kind = "user"
    m2 = _msg(text="left")
    m2.message_kind = "service"
    m2.service_action_semantic = "leave"
    m2.sender_kind = "user"
    ctx.set_global("context_messages", [m1, m2])
    await FilterHandler().execute(
        {"type": "message_filter", "message_kinds": ["service"], "service_actions": ["join"]},
        ctx,
        {},
    )
    assert ctx.get_global("context_messages") == [m1]


@pytest.mark.anyio
async def test_filter_message_filter_sender_kind():
    ctx = NodeContext()
    m1 = _msg(text="anon")
    m1.sender_kind = "anonymous_admin"
    m2 = _msg(text="user")
    m2.sender_kind = "user"
    ctx.set_global("context_messages", [m1, m2])
    await FilterHandler().execute(
        {"type": "message_filter", "sender_kinds": ["anonymous_admin"]},
        ctx,
        {},
    )
    assert ctx.get_global("context_messages") == [m1]


@pytest.mark.anyio
async def test_filter_unknown_type_returns_all():
    ctx = NodeContext()
    m1 = _msg(text="a")
    m2 = _msg(text="b")
    ctx.set_global("context_messages", [m1, m2])
    await FilterHandler().execute({"type": "nonexistent"}, ctx, {})
    assert len(ctx.get_global("context_messages")) == 2


# ── DelayHandler ──────────────────────────────────────────────────────────────


@pytest.mark.anyio
@patch("asyncio.sleep", new_callable=AsyncMock)
async def test_delay_fixed(mock_sleep):
    ctx = NodeContext()
    await DelayHandler().execute({"min_seconds": 5}, ctx, {})
    mock_sleep.assert_awaited_once_with(5.0)


@pytest.mark.anyio
@patch("asyncio.sleep", new_callable=AsyncMock)
async def test_delay_zero(mock_sleep):
    ctx = NodeContext()
    await DelayHandler().execute({"min_seconds": 0}, ctx, {})
    mock_sleep.assert_not_awaited()


@pytest.mark.anyio
@patch("asyncio.sleep", new_callable=AsyncMock)
async def test_delay_range(mock_sleep):
    ctx = NodeContext()
    with patch("random.uniform", return_value=3.5):
        await DelayHandler().execute({"min_seconds": 2, "max_seconds": 5}, ctx, {})
    mock_sleep.assert_awaited_once_with(3.5)


# ── ReactHandler ──────────────────────────────────────────────────────────────


@pytest.mark.anyio
async def test_react_no_client_pool():
    ctx = NodeContext()
    ctx.set_global("context_messages", [_msg()])
    with pytest.raises(RuntimeError, match="client_pool not available"):
        await ReactHandler().execute({"emoji": "👍"}, ctx, {})


@pytest.mark.anyio
async def test_react_success():
    ctx = NodeContext()
    m = _msg(channel_id=-100, message_id=7)
    ctx.set_global("context_messages", [m])
    session = AsyncMock()
    pool = AsyncMock()
    pool.get_available_client = AsyncMock(return_value=(session, "phone1"))
    pool.release_client = AsyncMock()
    await ReactHandler().execute({"emoji": "🔥"}, ctx, {"client_pool": pool})
    session.send_reaction.assert_awaited_once_with(-100, 7, "🔥")
    pool.release_client.assert_awaited_once_with("phone1")


@pytest.mark.anyio
async def test_react_client_none_breaks_loop():
    ctx = NodeContext()
    m1 = _msg()
    m2 = _msg()
    ctx.set_global("context_messages", [m1, m2])
    pool = AsyncMock()
    pool.get_available_client = AsyncMock(return_value=None)
    await ReactHandler().execute({"emoji": "👍"}, ctx, {"client_pool": pool})
    pool.get_available_client.assert_awaited_once()


@pytest.mark.anyio
async def test_react_random_emojis():
    ctx = NodeContext()
    m = _msg(channel_id=-100, message_id=1)
    ctx.set_global("context_messages", [m])
    session = AsyncMock()
    pool = AsyncMock()
    pool.get_available_client = AsyncMock(return_value=(session, "p"))
    pool.release_client = AsyncMock()
    with patch("random.choice", return_value="🎉"):
        await ReactHandler().execute({"random_emojis": ["🎉", "😎"]}, ctx, {"client_pool": pool})
    session.send_reaction.assert_awaited_once_with(-100, 1, "🎉")


@pytest.mark.anyio
async def test_react_skips_invalid_random_emojis():
    ctx = NodeContext()
    m = _msg(channel_id=-100, message_id=1)
    ctx.set_global("context_messages", [m])
    session = AsyncMock()
    pool = AsyncMock()
    pool.get_available_client = AsyncMock(return_value=(session, "p"))
    pool.release_client = AsyncMock()
    with patch("random.choice", return_value="🔥"):
        await ReactHandler().execute(
            {"emoji": "✅", "random_emojis": ["✅", "🔥"]},
            ctx,
            {"client_pool": pool, "_current_node_id": "react_1"},
        )

    session.send_reaction.assert_awaited_once_with(-100, 1, "🔥")
    errors = ctx.get_errors()
    assert [error["code"] for error in errors] == ["reaction_invalid"]


# ── Issue #463: ReactHandler records structured node errors ───────────────────


@pytest.mark.anyio
async def test_react_records_error_when_no_client_pool():
    ctx = NodeContext()
    ctx.set_global("context_messages", [_msg()])
    with pytest.raises(RuntimeError, match="client_pool not available"):
        await ReactHandler().execute(
            {"emoji": "👍"}, ctx, {"client_pool": None, "_current_node_id": "react_1"}
        )
    errors = ctx.get_errors()
    assert len(errors) == 1
    assert errors[0]["code"] == "no_client_pool"
    assert errors[0]["node_id"] == "react_1"


@pytest.mark.anyio
async def test_react_records_no_available_client_when_pool_returns_none():
    ctx = NodeContext()
    ctx.set_global("context_messages", [_msg()])
    pool = AsyncMock()
    pool.get_available_client = AsyncMock(return_value=None)
    await ReactHandler().execute(
        {"emoji": "👍"}, ctx, {"client_pool": pool, "_current_node_id": "react_1"}
    )
    errors = ctx.get_errors()
    assert len(errors) == 1
    assert errors[0]["code"] == "no_available_client"
    assert errors[0]["node_id"] == "react_1"


@pytest.mark.anyio
async def test_react_records_flood_wait_error():
    from telethon.errors import FloodWaitError

    ctx = NodeContext()
    ctx.set_global("context_messages", [_msg(channel_id=-100, message_id=42)])
    session = AsyncMock()
    session.send_reaction = AsyncMock(
        side_effect=FloodWaitError(request=None, capture=120)
    )
    pool = AsyncMock()
    pool.get_available_client = AsyncMock(return_value=(session, "+1"))
    pool.release_client = AsyncMock()
    await ReactHandler().execute(
        {"emoji": "👍"}, ctx, {"client_pool": pool, "_current_node_id": "react_1"}
    )
    errors = ctx.get_errors()
    assert len(errors) == 1
    assert errors[0]["code"] == "flood_wait"
    assert errors[0]["retry_after"] == 120
    assert errors[0]["node_id"] == "react_1"


# ── A refusal before dispatch is one flood wait for every Telegram node ────────


@pytest.mark.parametrize(
    ("handler", "node_config", "expected_attempts"),
    [
        (ReactHandler, {"emoji": "👍"}, 1),
        (DeleteMessageHandler, {}, 1),
        (EditMessageHandler, {"text": "edited"}, 1),
        # Forward walks its targets: each account pinned there is refused on its own.
        (
            ForwardHandler,
            {"targets": [{"phone": "+1", "dialog_id": -300}, {"phone": "+1", "dialog_id": -301}]},
            2,
        ),
    ],
)
@pytest.mark.anyio
async def test_a_local_refusal_is_a_flood_wait_that_ends_the_node(handler, node_config, expected_attempts):
    """The by-phone acquisition refuses a flooded account before anything leaves
    (#2054). That is a flood wait with the guard's own deadline: recorded as one,
    and the node stops — not an "unexpected error" per message for as long as the
    window lasts."""
    ctx = NodeContext()
    ctx.set_global(
        "context_messages", [_msg(channel_id=-100, message_id=1), _msg(channel_id=-100, message_id=2)]
    )
    pool = AsyncMock()
    pool.get_client_by_phone = AsyncMock(side_effect=TelegramRateLimitedError("+1", "flood_wait", 599.0))
    pool.release_client = AsyncMock()

    await handler().execute(
        node_config, ctx, {"client_pool": pool, "account_phone": "+1", "_current_node_id": "n1"}
    )

    errors = ctx.get_errors()
    assert [error["code"] for error in errors] == ["flood_wait"] * expected_attempts
    assert {error["retry_after"] for error in errors} == {599}
    assert all("refused before dispatch" in error["detail"] for error in errors)
    assert pool.get_client_by_phone.await_count == expected_attempts


@pytest.mark.anyio
async def test_react_records_chat_write_forbidden_error():
    from telethon.errors import ChatWriteForbiddenError

    ctx = NodeContext()
    ctx.set_global("context_messages", [_msg(channel_id=-100, message_id=42)])
    session = AsyncMock()
    session.send_reaction = AsyncMock(
        side_effect=ChatWriteForbiddenError(request=None)
    )
    pool = AsyncMock()
    pool.get_available_client = AsyncMock(return_value=(session, "+1"))
    pool.release_client = AsyncMock()
    await ReactHandler().execute(
        {"emoji": "👍"}, ctx, {"client_pool": pool, "_current_node_id": "react_1"}
    )
    errors = ctx.get_errors()
    assert len(errors) == 1
    assert errors[0]["code"] == "chat_write_forbidden"


@pytest.mark.anyio
async def test_react_records_unexpected_error_for_generic_exception():
    ctx = NodeContext()
    ctx.set_global("context_messages", [_msg(channel_id=-100, message_id=42)])
    session = AsyncMock()
    session.send_reaction = AsyncMock(side_effect=ValueError("boom"))
    pool = AsyncMock()
    pool.get_available_client = AsyncMock(return_value=(session, "+1"))
    pool.release_client = AsyncMock()
    await ReactHandler().execute(
        {"emoji": "👍"}, ctx, {"client_pool": pool, "_current_node_id": "react_1"}
    )
    errors = ctx.get_errors()
    assert len(errors) == 1
    assert errors[0]["code"] == "unexpected_error"
    assert "ValueError" in errors[0]["detail"]


# ── ForwardHandler ────────────────────────────────────────────────────────────


@pytest.mark.anyio
async def test_forward_no_client_pool():
    ctx = NodeContext()
    ctx.set_global("context_messages", [_msg()])
    with pytest.raises(RuntimeError, match="client_pool not available"):
        await ForwardHandler().execute({"targets": []}, ctx, {})


@pytest.mark.anyio
async def test_forward_success():
    ctx = NodeContext()
    m = _msg(channel_id=-200, message_id=10)
    ctx.set_global("context_messages", [m])
    session = AsyncMock()
    pool = AsyncMock()
    pool.get_client_by_phone = AsyncMock(return_value=(session, "p"))
    pool.release_client = AsyncMock()
    targets = [{"phone": "+123", "dialog_id": -300}]
    await ForwardHandler().execute({"targets": targets}, ctx, {"client_pool": pool})
    session.forward_messages.assert_awaited_once_with(-300, 10, -200)


@pytest.mark.anyio
async def test_forward_missing_phone_or_dialog_skips():
    ctx = NodeContext()
    ctx.set_global("context_messages", [_msg()])
    pool = AsyncMock()
    pool.get_client_by_phone = AsyncMock(return_value=None)
    await ForwardHandler().execute(
        {"targets": [{"phone": "", "dialog_id": -1}, {"phone": "p", "dialog_id": None}]},
        ctx,
        {"client_pool": pool},
    )
    pool.get_client_by_phone.assert_not_awaited()


@pytest.mark.anyio
async def test_forward_get_client_returns_none_skips():
    ctx = NodeContext()
    m = _msg()
    ctx.set_global("context_messages", [m])
    pool = AsyncMock()
    pool.get_client_by_phone = AsyncMock(return_value=None)
    targets = [{"phone": "+123", "dialog_id": -1}]
    await ForwardHandler().execute({"targets": targets}, ctx, {"client_pool": pool})
    pool.get_client_by_phone.assert_awaited_once_with("+123", wait_for_flood=True)


# ── Issue #463: ForwardHandler records structured node errors ────────────────


@pytest.mark.anyio
async def test_forward_records_error_when_no_client_pool():
    ctx = NodeContext()
    ctx.set_global("context_messages", [_msg()])
    with pytest.raises(RuntimeError, match="client_pool not available"):
        await ForwardHandler().execute(
            {"targets": [{"phone": "+1", "dialog_id": -1}]},
            ctx,
            {"client_pool": None, "_current_node_id": "fwd_1"},
        )
    errors = ctx.get_errors()
    assert errors and errors[0]["code"] == "no_client_pool"
    assert errors[0]["node_id"] == "fwd_1"


@pytest.mark.anyio
async def test_forward_records_no_available_client_when_pool_returns_none():
    ctx = NodeContext()
    ctx.set_global("context_messages", [_msg()])
    pool = AsyncMock()
    pool.get_client_by_phone = AsyncMock(return_value=None)
    await ForwardHandler().execute(
        {"targets": [{"phone": "+123", "dialog_id": -1}]},
        ctx,
        {"client_pool": pool, "_current_node_id": "fwd_1"},
    )
    errors = ctx.get_errors()
    assert errors and errors[0]["code"] == "no_available_client"


@pytest.mark.anyio
async def test_forward_records_flood_wait_error():
    from telethon.errors import FloodWaitError

    ctx = NodeContext()
    ctx.set_global("context_messages", [_msg(channel_id=-100, message_id=7)])
    session = AsyncMock()
    session.forward_messages = AsyncMock(
        side_effect=FloodWaitError(request=None, capture=60)
    )
    pool = AsyncMock()
    pool.get_client_by_phone = AsyncMock(return_value=(session, "+1"))
    pool.release_client = AsyncMock()
    await ForwardHandler().execute(
        {"targets": [{"phone": "+1", "dialog_id": -200}]},
        ctx,
        {"client_pool": pool, "_current_node_id": "fwd_1"},
    )
    errors = ctx.get_errors()
    assert errors and errors[0]["code"] == "flood_wait"
    assert errors[0]["retry_after"] == 60


# ── DeleteMessageHandler ─────────────────────────────────────────────────────


@pytest.mark.anyio
async def test_delete_no_client_pool():
    ctx = NodeContext()
    ctx.set_global("context_messages", [_msg()])
    with pytest.raises(RuntimeError, match="client_pool not available"):
        await DeleteMessageHandler().execute({}, ctx, {})


@pytest.mark.anyio
async def test_delete_success():
    ctx = NodeContext()
    m = _msg(channel_id=-500, message_id=22)
    ctx.set_global("context_messages", [m])
    session = AsyncMock()
    pool = AsyncMock()
    pool.get_available_client = AsyncMock(return_value=(session, "p"))
    pool.release_client = AsyncMock()
    # The production shape of a message lookup (#2195): a plain call returning
    # an async iterator whose every id belongs to this conversation.
    async def _iter_messages(conversation, ids=None, **_kwargs):
        for _message_id in ids or ():
            yield SimpleNamespace(id=_message_id, peer_id=conversation)

    session.iter_messages = _iter_messages
    await DeleteMessageHandler().execute({}, ctx, {"client_pool": pool})
    session.delete_messages.assert_awaited_once_with(-500, [22])


@pytest.mark.anyio
async def test_delete_client_none_breaks():
    ctx = NodeContext()
    m1 = _msg()
    m2 = _msg()
    ctx.set_global("context_messages", [m1, m2])
    pool = AsyncMock()
    pool.get_available_client = AsyncMock(return_value=None)
    await DeleteMessageHandler().execute({}, ctx, {"client_pool": pool})
    pool.get_available_client.assert_awaited_once()


# ── Issue #463: DeleteMessageHandler records structured node errors ──────────


@pytest.mark.anyio
async def test_delete_records_error_when_no_client_pool():
    ctx = NodeContext()
    ctx.set_global("context_messages", [_msg()])
    with pytest.raises(RuntimeError, match="client_pool not available"):
        await DeleteMessageHandler().execute(
            {}, ctx, {"client_pool": None, "_current_node_id": "del_1"}
        )
    errors = ctx.get_errors()
    assert errors and errors[0]["code"] == "no_client_pool"
    assert errors[0]["node_id"] == "del_1"


@pytest.mark.anyio
async def test_delete_records_no_available_client_when_pool_returns_none():
    ctx = NodeContext()
    ctx.set_global("context_messages", [_msg()])
    pool = AsyncMock()
    pool.get_available_client = AsyncMock(return_value=None)
    await DeleteMessageHandler().execute(
        {}, ctx, {"client_pool": pool, "_current_node_id": "del_1"}
    )
    errors = ctx.get_errors()
    assert errors and errors[0]["code"] == "no_available_client"


# ── ConditionHandler ──────────────────────────────────────────────────────────


@pytest.mark.anyio
async def test_condition_not_empty_with_value():
    ctx = NodeContext()
    ctx.set_global("generated_text", "exists")
    await ConditionHandler().execute({"field": "generated_text", "operator": "not_empty"}, ctx, {})
    assert ctx.get_global("condition_result") is True


@pytest.mark.anyio
async def test_condition_not_empty_with_empty():
    ctx = NodeContext()
    ctx.set_global("generated_text", "")
    await ConditionHandler().execute({"field": "generated_text", "operator": "not_empty"}, ctx, {})
    assert ctx.get_global("condition_result") is False


@pytest.mark.anyio
async def test_condition_empty():
    ctx = NodeContext()
    ctx.set_global("val", "")
    await ConditionHandler().execute({"field": "val", "operator": "empty"}, ctx, {})
    assert ctx.get_global("condition_result") is True


@pytest.mark.anyio
async def test_condition_contains():
    ctx = NodeContext()
    ctx.set_global("text", "Hello World")
    await ConditionHandler().execute({"field": "text", "operator": "contains", "value": "hello"}, ctx, {})
    assert ctx.get_global("condition_result") is True


@pytest.mark.anyio
async def test_condition_eq():
    ctx = NodeContext()
    ctx.set_global("status", "ok")
    await ConditionHandler().execute({"field": "status", "operator": "eq", "value": "ok"}, ctx, {})
    assert ctx.get_global("condition_result") is True


@pytest.mark.anyio
async def test_condition_gt():
    ctx = NodeContext()
    ctx.set_global("count", "10")
    await ConditionHandler().execute({"field": "count", "operator": "gt", "value": "5"}, ctx, {})
    assert ctx.get_global("condition_result") is True


@pytest.mark.anyio
async def test_condition_gt_type_error():
    ctx = NodeContext()
    ctx.set_global("count", "not_a_number")
    await ConditionHandler().execute({"field": "count", "operator": "gt", "value": "5"}, ctx, {})
    assert ctx.get_global("condition_result") is False


# ── SearchQueryTriggerHandler ─────────────────────────────────────────────────


@pytest.mark.anyio
async def test_search_trigger_no_engine():
    ctx = NodeContext()
    await SearchQueryTriggerHandler().execute({"query": "test"}, ctx, {})
    errors = ctx.get_errors()
    assert any(e["code"] == "missing_dependency" for e in errors)


@pytest.mark.anyio
async def test_search_trigger_empty_query():
    ctx = NodeContext()
    engine = _search_engine()
    await SearchQueryTriggerHandler().execute({"query": ""}, ctx, {"search_engine": engine})
    engine.search_local.assert_not_awaited()


@pytest.mark.anyio
async def test_search_trigger_messages_found():
    ctx = NodeContext()
    m = _msg(text="matched text", channel_title="Chan")
    engine = _search_engine([m])
    await SearchQueryTriggerHandler().execute({"query": "text"}, ctx, {"search_engine": engine})
    assert ctx.get_global("trigger_text") == "matched text"
    assert ctx.get_global("trigger_channel_title") == "Chan"
    assert ctx.get_global("trigger_matched") is True


@pytest.mark.anyio
async def test_search_trigger_empty_result():
    ctx = NodeContext()
    engine = _search_engine([])
    await SearchQueryTriggerHandler().execute({"query": "nothing"}, ctx, {"search_engine": engine})
    assert ctx.get_global("trigger_matched") is False


@pytest.mark.anyio
async def test_search_trigger_exception():
    ctx = NodeContext()
    engine = AsyncMock()
    engine.search_local = AsyncMock(side_effect=RuntimeError("db down"))
    await SearchQueryTriggerHandler().execute({"query": "test"}, ctx, {"search_engine": engine})
    assert ctx.get_global("trigger_matched") is False


# --- AgentLoopHandler ---


@pytest.mark.anyio
async def test_agent_loop_generates_text():
    ctx = NodeContext()
    ctx.set_global("context_messages", [
        _msg(text="Hello world", channel_title="Chan1", message_id=1),
        _msg(text="Second post", channel_title="Chan2", message_id=2),
    ])
    provider = AsyncMock(return_value="Analyzed: 2 messages")
    services = {"provider_callable": provider, "default_model": "test-model"}

    await AgentLoopHandler().execute(
        {"system_prompt": "Analyze", "max_tokens": 500, "temperature": 0.5},
        ctx, services,
    )

    assert ctx.get_global("generated_text") == "Analyzed: 2 messages"
    provider.assert_called_once()
    call_kwargs = provider.call_args
    assert call_kwargs.kwargs["max_tokens"] == 500


@pytest.mark.anyio
async def test_agent_loop_no_provider_raises():
    ctx = NodeContext()
    with pytest.raises(RuntimeError, match="no provider_callable"):
        await AgentLoopHandler().execute({}, ctx, {})


@pytest.mark.anyio
async def test_agent_loop_empty_messages():
    ctx = NodeContext()
    ctx.set_global("context_messages", [])
    provider = AsyncMock(return_value="Nothing to analyze")
    services = {"provider_callable": provider}

    await AgentLoopHandler().execute({"system_prompt": "Summarize"}, ctx, services)

    assert ctx.get_global("generated_text") == "Nothing to analyze"


@pytest.mark.anyio
async def test_agent_loop_multi_step_with_tools():
    """Agent calls a tool, gets result, then gives final answer."""
    ctx = NodeContext()
    ctx.set_global("context_messages", [_msg(text="test msg")])

    provider_calls = []

    async def provider(prompt, model="", max_tokens=512, temperature=0.7):
        provider_calls.append({"prompt": prompt})
        if len(provider_calls) == 1:
            return '```json\n{"tool": "search_messages", "args": {"query": "test"}}\n```'
        return "Final analysis: found relevant content"

    search_tool = AsyncMock(return_value="3 messages found")
    services = {
        "provider_callable": provider,
        "agent_tools": {"search_messages": search_tool},
    }

    await AgentLoopHandler().execute(
        {"system_prompt": "You are an analyst", "max_steps": 5},
        ctx, services,
    )

    assert len(provider_calls) == 2
    assert ctx.get_global("generated_text") == "Final analysis: found relevant content"
    search_tool.assert_called_once_with(query="test")
    # Verify tool result reaches the second LLM call
    second_prompt = provider_calls[1]["prompt"]
    assert "3 messages found" in second_prompt
    assert "search_messages" in second_prompt


@pytest.mark.anyio
async def test_agent_loop_max_steps_exhaustion():
    """Agent keeps calling tools until max_steps is reached."""
    ctx = NodeContext()
    ctx.set_global("context_messages", [_msg(text="test")])

    async def provider(prompt, model="", max_tokens=512, temperature=0.7):
        return '```json\n{"tool": "search_messages", "args": {"query": "more"}}\n```'

    search_tool = AsyncMock(return_value="results")
    services = {
        "provider_callable": provider,
        "agent_tools": {"search_messages": search_tool},
    }

    await AgentLoopHandler().execute(
        {"system_prompt": "Analyst", "max_steps": 3},
        ctx, services,
    )

    # max_steps=3 means 3 LLM calls
    assert search_tool.call_count == 3
    # When max_steps exhausted with pending tool call, generated_text is empty
    assert ctx.get_global("generated_text") == ""


@pytest.mark.anyio
async def test_agent_loop_tool_error():
    """Tool raises an exception — agent receives error message and continues."""
    ctx = NodeContext()
    ctx.set_global("context_messages", [_msg(text="test")])

    call_count = 0

    async def provider(prompt, model="", max_tokens=512, temperature=0.7):
        nonlocal call_count
        call_count += 1
        if call_count == 1:
            return '```json\n{"tool": "broken_tool", "args": {}}\n```'
        return "Final answer despite tool error"

    broken_tool = AsyncMock(side_effect=ValueError("tool crashed"))
    services = {
        "provider_callable": provider,
        "agent_tools": {"broken_tool": broken_tool},
    }

    await AgentLoopHandler().execute({"max_steps": 3}, ctx, services)

    assert call_count == 2
    assert ctx.get_global("generated_text") == "Final answer despite tool error"


@pytest.mark.anyio
async def test_agent_loop_unknown_tool():
    """Agent references a tool name not in agent_tools."""
    ctx = NodeContext()
    ctx.set_global("context_messages", [_msg(text="test")])

    call_count = 0

    async def provider(prompt, model="", max_tokens=512, temperature=0.7):
        nonlocal call_count
        call_count += 1
        if call_count == 1:
            return '```json\n{"tool": "nonexistent", "args": {}}\n```'
        return "Final answer after unknown tool"

    services = {
        "provider_callable": provider,
        "agent_tools": {},
    }

    await AgentLoopHandler().execute({"max_steps": 3}, ctx, services)

    assert call_count == 2
    assert ctx.get_global("generated_text") == "Final answer after unknown tool"


@pytest.mark.anyio
async def test_fetch_messages_respects_limit():
    """FetchMessagesHandler slices context_messages to node_config['limit']."""
    from tg_agent.services.pipeline_nodes.handlers import FetchMessagesHandler

    ctx = NodeContext()
    ctx.set_global("source_channel_ids", [1, 2])

    mock_db = MagicMock()
    mock_messages = [MagicMock(text=f"msg{i}") for i in range(10)]
    mock_db.repos.messages.get_recent_for_channels = AsyncMock(return_value=mock_messages)

    services = {"db": mock_db, "since_hours": 24.0}

    # With limit=1
    await FetchMessagesHandler().execute({"limit": 1}, ctx, services)
    assert len(ctx.get_global("context_messages")) == 1

    # Without limit — all messages
    await FetchMessagesHandler().execute({}, ctx, services)
    assert len(ctx.get_global("context_messages")) == 10


@pytest.mark.anyio
async def test_agent_loop_with_tools_in_graph_execution():
    """Integration: AgentLoopHandler receives agent_tools through PipelineExecutor."""
    from tg_agent.models import ContentPipeline, PipelineEdge, PipelineGraph, PipelineNode
    from tg_agent.services.pipeline_executor import PipelineExecutor
    from tg_agent.services.pipeline_nodes import PipelineNodeType

    graph = PipelineGraph(
        nodes=[
            PipelineNode(
                id="src", type=PipelineNodeType.SOURCE, name="Source",
                config={"channel_ids": [1]}, position={"x": 0, "y": 0},
            ),
            PipelineNode(
                id="fetch", type=PipelineNodeType.FETCH_MESSAGES, name="Fetch",
                config={}, position={"x": 100, "y": 0},
            ),
            PipelineNode(
                id="agent", type=PipelineNodeType.AGENT_LOOP, name="Agent",
                config={"system_prompt": "Test agent", "max_steps": 2},
                position={"x": 200, "y": 0},
            ),
        ],
        edges=[
            # The edge fields are aliased `from`/`to` (a Python keyword): validated
            # from their JSON shape.
            PipelineEdge.model_validate({"from": "src", "to": "fetch"}),
            PipelineEdge.model_validate({"from": "fetch", "to": "agent"}),
        ],
    )

    pipeline = ContentPipeline(
        id=1, name="test", prompt_template=".", pipeline_json=graph,
    )

    search_tool = AsyncMock(return_value="3 results found")

    async def provider(prompt, model="", max_tokens=512, temperature=0.7):
        return "Final answer from agent"

    mock_db = MagicMock()
    mock_db.repos.messages.get_recent_for_channels = AsyncMock(return_value=[])

    services = {
        "provider_callable": provider,
        "agent_tools": {"search_messages": search_tool},
        "db": mock_db,
        "since_hours": 24.0,
        "default_model": "",
    }

    executor = PipelineExecutor()
    result = await executor.execute(pipeline, graph, services)

    assert result.get("generated_text") == "Final answer from agent"


# ---------------------------------------------------------------------------
# Action dedup (issue #471) — skip already-processed messages across runs
# ---------------------------------------------------------------------------


def _dedup_db(processed_ids):
    db = MagicMock()
    db.repos.pipeline_action_log.processed_message_ids = AsyncMock(return_value=set(processed_ids))
    db.repos.pipeline_action_log.log_action = AsyncMock()
    return db


@pytest.mark.anyio
async def test_react_skips_already_processed_message():
    ctx = NodeContext()
    ctx.set_global("context_messages", [_msg(channel_id=-100, message_id=7)])
    action_service = AsyncMock()
    db = _dedup_db({(-100, 7)})
    await ReactHandler().execute(
        {"emoji": "🔥"},
        ctx,
        {"client_pool": MagicMock(), "telegram_actions": action_service, "db": db, "pipeline_id": 42},
    )
    action_service.send_reaction.assert_not_awaited()


@pytest.mark.anyio
async def test_react_dedup_is_channel_scoped():
    """A message with the same bare id but from a different channel is NOT a
    duplicate — it must still be reacted to (regression for cross-channel false
    dedup, since Telegram message ids are per-channel)."""
    ctx = NodeContext()
    ctx.set_global("context_messages", [_msg(channel_id=-200, message_id=7)])
    action_service = AsyncMock()
    db = _dedup_db({(-100, 7)})  # channel -100 used id 7; the candidate is from -200
    await ReactHandler().execute(
        {"emoji": "🔥"},
        ctx,
        {"client_pool": MagicMock(), "telegram_actions": action_service, "db": db, "pipeline_id": 42},
    )
    action_service.send_reaction.assert_awaited_once()
    db.repos.pipeline_action_log.log_action.assert_awaited_once_with(42, "react", "react", -200, 7)


@pytest.mark.anyio
async def test_react_processes_and_logs_new_message():
    ctx = NodeContext()
    ctx.set_global("context_messages", [_msg(channel_id=-100, message_id=8)])
    action_service = AsyncMock()
    db = _dedup_db(set())
    await ReactHandler().execute(
        {"emoji": "🔥"},
        ctx,
        {"client_pool": MagicMock(), "telegram_actions": action_service, "db": db, "pipeline_id": 42},
    )
    action_service.send_reaction.assert_awaited_once()
    db.repos.pipeline_action_log.log_action.assert_awaited_once_with(42, "react", "react", -100, 8)


@pytest.mark.anyio
async def test_react_dedup_disabled_via_config():
    ctx = NodeContext()
    ctx.set_global("context_messages", [_msg(channel_id=-100, message_id=7)])
    action_service = AsyncMock()
    db = _dedup_db({(-100, 7)})
    await ReactHandler().execute(
        {"emoji": "🔥", "deduplicate": False},
        ctx,
        {"client_pool": MagicMock(), "telegram_actions": action_service, "db": db, "pipeline_id": 42},
    )
    # Dedup turned off → never consults the log, acts on the message.
    db.repos.pipeline_action_log.processed_message_ids.assert_not_awaited()
    action_service.send_reaction.assert_awaited_once()


@pytest.mark.anyio
async def test_react_dedup_inactive_without_pipeline_id():
    ctx = NodeContext()
    ctx.set_global("context_messages", [_msg(channel_id=-100, message_id=7)])
    action_service = AsyncMock()
    db = _dedup_db({(-100, 7)})
    # No pipeline_id → dedup stays off (back-compat), message is acted on.
    await ReactHandler().execute(
        {"emoji": "🔥"},
        ctx,
        {"client_pool": MagicMock(), "telegram_actions": action_service, "db": db},
    )
    action_service.send_reaction.assert_awaited_once()


@pytest.mark.anyio
async def test_delete_skips_already_processed_message():
    ctx = NodeContext()
    ctx.set_global("context_messages", [_msg(channel_id=-100, message_id=5)])
    action_service = AsyncMock()
    db = _dedup_db({(-100, 5)})
    await DeleteMessageHandler().execute(
        {},
        ctx,
        {"client_pool": MagicMock(), "telegram_actions": action_service, "db": db, "pipeline_id": 1},
    )
    action_service.delete_messages.assert_not_awaited()


@pytest.mark.anyio
async def test_forward_reaches_all_targets_within_run():
    """A new message must be forwarded to every target in one run, even though
    it is logged after the first target (snapshot is not mutated mid-run)."""
    ctx = NodeContext()
    ctx.set_global("context_messages", [_msg(channel_id=-100, message_id=9)])
    action_service = AsyncMock()
    db = _dedup_db(set())
    targets = [
        {"phone": "+1", "dialog_id": 111},
        {"phone": "+1", "dialog_id": 222},
    ]
    await ForwardHandler().execute(
        {"targets": targets},
        ctx,
        {"client_pool": MagicMock(), "telegram_actions": action_service, "db": db, "pipeline_id": 3},
    )
    assert action_service.forward_messages.await_count == 2


@pytest.mark.anyio
async def test_forward_skips_message_processed_in_prior_run():
    ctx = NodeContext()
    ctx.set_global("context_messages", [_msg(channel_id=-100, message_id=9)])
    action_service = AsyncMock()
    db = _dedup_db({(-100, 9)})
    await ForwardHandler().execute(
        {"targets": [{"phone": "+1", "dialog_id": 111}]},
        ctx,
        {"client_pool": MagicMock(), "telegram_actions": action_service, "db": db, "pipeline_id": 3},
    )
    action_service.forward_messages.assert_not_awaited()


# ── #1981 (point 2): a forward nobody confirmed is not a delivered one ────────


@pytest.mark.anyio
async def test_telethon_answers_a_forward_with_a_missing_message_with_none():
    """The transport answer the handler guard below exists for: an `Updates`
    without the new message — Telethon logs "missing message mappings" and
    returns None for the single-id forward the pipeline node sends, instead of
    raising. A Telethon that starts raising here makes that guard dead code.
    """
    client = TelegramClient(MemorySession(), api_id=1, api_hash="0")
    answer = types.Updates(
        updates=[types.UpdateChannelTooLong(channel_id=1, pts=1)], users=[], chats=[], date=None, seq=0
    )
    with patch.object(TelegramClient, "__call__", AsyncMock(return_value=answer)):
        forwarded = await client.forward_messages(types.InputPeerSelf(), 42, types.InputPeerUser(1, 2))
    assert forwarded is None


@pytest.mark.anyio
async def test_forward_without_a_confirmed_message_is_not_logged_as_delivered():
    """#1981: the handler counted a forward as delivered and logged it for dedup
    without looking at the answer, so a forward Telegram never confirmed was
    skipped for good on every later run."""
    ctx = NodeContext()
    ctx.set_global(
        "context_messages", [_msg(channel_id=-100, message_id=9), _msg(channel_id=-100, message_id=10)]
    )
    action_service = AsyncMock()
    # The first forward comes back unconfirmed; the second one is delivered.
    action_service.forward_messages.side_effect = [
        ForwardMessagesResult(phone="+1", count=0, message_ids=()),
        ForwardMessagesResult(phone="+1", count=1, message_ids=(501,)),
    ]
    db = _dedup_db(set())

    await ForwardHandler().execute(
        {"targets": [{"phone": "+1", "dialog_id": 111}]},
        ctx,
        {"client_pool": MagicMock(), "telegram_actions": action_service, "db": db, "pipeline_id": 3,
         "_current_node_id": "fwd_1"},
    )

    log_action = db.repos.pipeline_action_log.log_action
    log_action.assert_awaited_once()
    assert log_action.await_args.args[3:] == (-100, 10)
    assert get_action_counts(ctx) == {"forward": 1}
    errors = ctx.get_errors()
    assert [error["code"] for error in errors] == ["forward_unconfirmed"]
    assert "message_id=9" in errors[0]["detail"]


# ── EditMessageHandler ───────────────────────────────────────────────────────


def _edit_services(text_edit_calls: AsyncMock, account_phone: str | None = "+70000000000") -> dict:
    action_service = MagicMock()
    action_service.edit_message = text_edit_calls
    return {
        "client_pool": MagicMock(),
        "telegram_actions": action_service,
        "account_phone": account_phone,
        "pipeline_id": 7,
    }


@pytest.mark.anyio
async def test_edit_no_client_pool():
    ctx = NodeContext()
    ctx.set_global("context_messages", [_msg()])
    with pytest.raises(RuntimeError, match="client_pool not available"):
        await EditMessageHandler().execute({}, ctx, {})


@pytest.mark.anyio
async def test_edit_missing_text_records_error():
    ctx = NodeContext()
    ctx.set_global("context_messages", [_msg()])
    edit_calls = AsyncMock()
    await EditMessageHandler().execute({}, ctx, _edit_services(edit_calls))
    edit_calls.assert_not_awaited()
    errors = ctx.get_errors()
    assert errors and errors[0]["code"] == "missing_text"


@pytest.mark.anyio
async def test_edit_without_account_phone_records_error():
    ctx = NodeContext()
    ctx.set_global("context_messages", [_msg()])
    edit_calls = AsyncMock()
    await EditMessageHandler().execute(
        {"text": "sig"}, ctx, _edit_services(edit_calls, account_phone=None)
    )
    edit_calls.assert_not_awaited()
    errors = ctx.get_errors()
    assert errors and errors[0]["code"] == "no_account_phone"


@pytest.mark.anyio
async def test_edit_replace_success():
    ctx = NodeContext()
    m = _msg(text="old text", channel_id=-100123, message_id=55)
    ctx.set_global("context_messages", [m])
    edit_calls = AsyncMock()
    await EditMessageHandler().execute({"text": "new text"}, ctx, _edit_services(edit_calls))
    edit_calls.assert_awaited_once_with(
        phone="+70000000000", chat_id=-100123, message_id=55, text="new text"
    )


@pytest.mark.anyio
async def test_edit_append_joins_with_blank_line():
    ctx = NodeContext()
    m = _msg(text="post body", channel_id=-100123, message_id=56)
    ctx.set_global("context_messages", [m])
    edit_calls = AsyncMock()
    await EditMessageHandler().execute(
        {"text": "sig line", "mode": "append"}, ctx, _edit_services(edit_calls)
    )
    edit_calls.assert_awaited_once_with(
        phone="+70000000000", chat_id=-100123, message_id=56, text="post body\n\nsig line"
    )


@pytest.mark.anyio
async def test_edit_append_skips_already_appended():
    ctx = NodeContext()
    m = _msg(text="post body\n\nsig line", channel_id=-100123, message_id=57)
    ctx.set_global("context_messages", [m])
    edit_calls = AsyncMock()
    await EditMessageHandler().execute(
        {"text": "sig line", "mode": "append"}, ctx, _edit_services(edit_calls)
    )
    edit_calls.assert_not_awaited()


@pytest.mark.anyio
async def test_edit_append_skips_empty_text():
    ctx = NodeContext()
    m = _msg(text="", channel_id=-100123, message_id=58)
    ctx.set_global("context_messages", [m])
    edit_calls = AsyncMock()
    await EditMessageHandler().execute(
        {"text": "sig line", "mode": "append"}, ctx, _edit_services(edit_calls)
    )
    edit_calls.assert_not_awaited()
