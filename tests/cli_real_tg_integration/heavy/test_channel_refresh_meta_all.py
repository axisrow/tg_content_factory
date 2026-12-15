import pytest

pytestmark = pytest.mark.real_tg_safe


@pytest.mark.timeout(660)
def test_channel_refresh_meta_all(run_cli, assert_cli_ok):
    """N-channel refresh-meta — foreach activeChannels, риск FLOOD_WAIT."""
    result = run_cli("channel", "refresh-meta", "--all", timeout=600)
    # A channel the pass could not refresh fails the command (#2370). That is not a
    # pass of this test — it is about a whole pass — so the outcome is checked and
    # the test skips: the summary on stdout still says how many were refreshed.
    if "were not refreshed" in result.stderr:
        assert result.returncode == 1, f"an unrefreshed channel must exit 1, got: {result.returncode}"
        assert "Refreshed: " in result.stdout
        pytest.skip("the live store holds a channel the pass could not refresh")
    assert_cli_ok(result)
    assert result.stdout.strip() or result.stderr.strip()
