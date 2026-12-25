"""Agent-tool A/B variant parity tests (issue #1068).

Exercise get_ab_variants / select_variant / auto_select_best against the real
in-memory ``db`` fixture so the real ABTestingService + generation_runs paths
run. No real provider: auto_select_best refuses without one (#2366) instead of
degrading to the default stub's scores.
"""

from __future__ import annotations

import pytest

from tests.agent_tools_helpers import _get_tool_handlers, _text


async def _seed_run(db, variants: list[str]) -> int:
    run_id = await db.repos.generation_runs.create_run(1, "prompt")
    await db.repos.generation_runs.save_result(run_id, variants[0])
    await db.repos.generation_runs.set_variants(run_id, variants)
    return run_id


@pytest.mark.anyio
async def test_get_ab_variants_lists_entries(db):
    run_id = await _seed_run(db, ["base", "alt one", "alt two"])
    handlers = _get_tool_handlers(db)

    result = await handlers["get_ab_variants"]({"run_id": run_id})

    text = _text(result)
    assert "3 шт." in text
    assert "[0]" in text and "[2]" in text


@pytest.mark.anyio
async def test_get_ab_variants_missing_run(db):
    handlers = _get_tool_handlers(db)
    result = await handlers["get_ab_variants"]({"run_id": 99999})
    assert "не найден" in _text(result)


@pytest.mark.anyio
async def test_select_variant_requires_confirm(db):
    run_id = await _seed_run(db, ["base", "winner"])
    handlers = _get_tool_handlers(db)

    result = await handlers["select_variant"]({"run_id": run_id, "variant_index": 1})

    # Without confirm=true the gate fires and nothing is mutated.
    assert "Подтвердите" in _text(result)
    run = await db.repos.generation_runs.get(run_id)
    assert run.selected_variant is None
    assert run.generated_text == "base"


@pytest.mark.anyio
async def test_select_variant_updates_generated_text(db):
    run_id = await _seed_run(db, ["base", "winner"])
    handlers = _get_tool_handlers(db)

    result = await handlers["select_variant"](
        {"run_id": run_id, "variant_index": 1, "confirm": "true"}
    )

    assert "выбран" in _text(result)
    run = await db.repos.generation_runs.get(run_id)
    assert run.generated_text == "winner"
    assert run.selected_variant == 1


@pytest.mark.anyio
async def test_select_variant_invalid_index_reports_error(db):
    run_id = await _seed_run(db, ["base", "alt"])
    handlers = _get_tool_handlers(db)

    result = await handlers["select_variant"](
        {"run_id": run_id, "variant_index": 9, "confirm": "true"}
    )

    assert "Invalid variant index" in _text(result)
    run = await db.repos.generation_runs.get(run_id)
    assert run.generated_text == "base"


@pytest.mark.anyio
async def test_select_variant_after_publish_reports_the_refusal(db):
    """#2023: the tool does not report a choice that would never reach the post."""
    run_id = await _seed_run(db, ["base", "winner"])
    await db.repos.generation_runs.set_published_at(run_id)
    handlers = _get_tool_handlers(db)

    result = await handlers["select_variant"](
        {"run_id": run_id, "variant_index": 1, "confirm": "true"}
    )

    assert "is publishing/published" in _text(result)
    run = await db.repos.generation_runs.get(run_id)
    assert (run.generated_text, run.selected_variant) == ("base", None)


@pytest.mark.anyio
async def test_auto_select_best_requires_confirm(db):
    run_id = await _seed_run(db, ["base", "longer variant text"])
    handlers = _get_tool_handlers(db)

    result = await handlers["auto_select_best"]({"run_id": run_id})

    assert "Подтвердите" in _text(result)
    run = await db.repos.generation_runs.get(run_id)
    assert run.selected_variant is None


@pytest.mark.anyio
async def test_auto_select_best_without_a_provider_reports_the_refusal(db):
    """#2366: the tool scores through the same strict scorer as the CLI — with no
    provider registered the #2292 refusal is the answer, not `Авто-выбран вариант 0`
    with the stub's 0.5 recorded as quality."""
    from unittest.mock import AsyncMock, patch

    from tg_agent.services.provider_service import RuntimeProviderRegistry

    run_id = await _seed_run(db, ["base", "the better variant"])
    handlers = _get_tool_handlers(db)

    # Only the registry's stub: no provider is registered, none is contacted.
    with patch(
        "tg_agent.services.provider_service.build_provider_service",
        AsyncMock(return_value=RuntimeProviderRegistry(env={})),
    ):
        result = await handlers["auto_select_best"]({"run_id": run_id, "confirm": "true"})

    text = _text(result)
    assert "No LLM provider is registered" in text
    assert "Авто-выбран" not in text
    run = await db.repos.generation_runs.get(run_id)
    assert (run.generated_text, run.selected_variant, run.quality_score) == ("base", None, None)


@pytest.mark.anyio
async def test_auto_select_best_refuses_a_run_with_fewer_than_two_variants(db):
    """#2366: a run with a single variant is refused in the answer — nothing to select."""
    from unittest.mock import AsyncMock, patch

    from tg_agent.services.provider_service import RuntimeProviderRegistry

    run_id = await _seed_run(db, ["base"])
    handlers = _get_tool_handlers(db)

    with patch(
        "tg_agent.services.provider_service.build_provider_service",
        AsyncMock(return_value=RuntimeProviderRegistry(env={})),
    ):
        result = await handlers["auto_select_best"]({"run_id": run_id, "confirm": "true"})

    text = _text(result)
    assert "fewer than two variants" in text
    assert "Авто-выбран" not in text
    run = await db.repos.generation_runs.get(run_id)
    assert (run.generated_text, run.selected_variant, run.quality_score) == ("base", None, None)


@pytest.mark.anyio
async def test_auto_select_best_refuses_a_judge_json_without_an_overall(db):
    """#2443: the judge's JSON without `overall` is not a score — the tool reports
    the refusal instead of letting the fabricated 0.5 beat a genuine lower score."""
    import json
    from unittest.mock import AsyncMock, patch

    from tg_agent.services.provider_service import RuntimeProviderRegistry

    async def _judge(prompt: str = "", **kwargs):
        content = prompt.split("Контент для оценки:\n", 1)[-1]
        if content == "base":
            return json.dumps({"error": "provider rate limited"})
        return json.dumps(
            {
                "relevance": 0.4,
                "language_quality": 0.4,
                "informativeness": 0.4,
                "structure": 0.4,
                "overall": 0.4,
                "issues": [],
            }
        )

    registry = RuntimeProviderRegistry(env={})
    registry.register_provider("offline", _judge)
    run_id = await _seed_run(db, ["base", "the better variant"])
    handlers = _get_tool_handlers(db)

    with patch(
        "tg_agent.services.provider_service.build_provider_service",
        AsyncMock(return_value=registry),
    ):
        result = await handlers["auto_select_best"]({"run_id": run_id, "confirm": "true"})

    text = _text(result)
    assert "no overall score" in text
    assert "Авто-выбран" not in text
    run = await db.repos.generation_runs.get(run_id)
    assert (run.generated_text, run.selected_variant, run.quality_score) == ("base", None, None)
