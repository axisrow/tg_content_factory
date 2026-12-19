import pytest

pytestmark = pytest.mark.real_tg_safe


def test_pipeline_filter_show_first(run_cli, assert_cli_ok, discover_first_pipeline_id):
    pipeline_id = discover_first_pipeline_id()
    result = run_cli("pipeline", "filter", "show", pipeline_id)
    # A pipeline without a graph has no filter to show: a refusal with exit 1 (#2370).
    if "has no graph" in result.stderr:
        assert result.returncode == 1, f"a legacy pipeline must exit 1, got: {result.returncode}"
        pytest.skip("the first pipeline is a legacy one: no graph, no filter to show")
    assert_cli_ok(result)
    assert result.stdout.strip() or "no" in (result.stdout + result.stderr).lower()
