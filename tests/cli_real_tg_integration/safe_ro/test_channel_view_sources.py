import pytest

pytestmark = pytest.mark.real_tg_safe


@pytest.mark.timeout(180)
def test_channel_view_sources_first(run_cli, assert_cli_ok, live_owned_broadcast_channel):
    # view-sources rides the same admin-only stats family as `dialogs broadcast-stats`,
    # so target an own broadcast channel via the account that administers it; the
    # window is the last day in UTC and the report is the JSON envelope on stdout.
    from datetime import datetime, timedelta, timezone

    end = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)
    start = end - timedelta(hours=24)
    result = run_cli(
        "channel",
        "view-sources",
        "--phone",
        live_owned_broadcast_channel.phone,
        "--date-from",
        start.isoformat(),
        "--date-to",
        end.isoformat(),
        live_owned_broadcast_channel.chat_ref,
        timeout=120,
    )
    assert_cli_ok(result)
    assert "Error collecting view sources" not in result.stdout
    assert result.stdout.strip().startswith("{"), "`channel view-sources` printed no JSON report"
