"""Tests for CLI filter command helpers and core logic paths."""
from __future__ import annotations

import asyncio
import os
import re
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
import typer

from tg_agent.cli import runtime
from tg_agent.cli.commands import account as account_cli
from tg_agent.cli.commands.filter import _parse_pks, _print_result
from tg_agent.gateway.client import TelegramGatewayClient

PHONE = "+10000000001"


@pytest.mark.aiosqlite_serial
@pytest.mark.skipif(sys.platform != "linux", reason="live flock owner comes from Linux procfs")
@pytest.mark.parametrize("hidden_age", [False, True])
def test_account_list_reports_only_live_session_lock(cli_env, monkeypatch, tmp_path, capsys, caplog, hidden_age):
    """#2493: only an actual lock, never stale PID text, identifies the owner."""
    from tg_agent.cli.main import main
    from tg_agent.models import Account
    from tg_agent.telegram.session_lock import SessionLock

    lock_dir = tmp_path / "locks"
    monkeypatch.setenv("TGCF_SESSION_LOCK_DIR", str(lock_dir))
    monkeypatch.setattr(sys, "argv", ["tg-agent", "account", "list"])
    session = "private-test-session"
    other = "+10000000002"
    for phone, secret in [(PHONE, session), (other, "stale-test-session")]:
        asyncio.run(cli_env.add_account(Account(phone=phone, session_string=secret)))
    stale = SessionLock(other, "string:stale-test-session", lock_dir=lock_dir)
    stale.path.write_text(str(os.getpid()))
    holder = SessionLock(PHONE, f"string:{session}", lock_dir=lock_dir)
    if hidden_age:
        read_bytes = Path.read_bytes

        def restricted_read(path):
            if path == Path(f"/proc/{os.getpid()}/stat"):
                raise PermissionError
            return read_bytes(path)

        monkeypatch.setattr(Path, "read_bytes", restricted_read)
    holder.acquire()
    try:
        main()
    finally:
        holder.release()

    captured = capsys.readouterr()
    rows = captured.out.splitlines()
    locked = next(row for row in rows if PHONE in row)
    expected = f"session held by PID {os.getpid()}"
    if hidden_age:
        assert locked.endswith(expected)
    else:
        assert re.search(rf"{expected} \(age \d+s\)", locked)
    assert "held" not in next(row for row in rows if other in row)
    for secret in (session, "stale-test-session", holder.path.name):
        assert secret not in captured.out + captured.err + caplog.text


def _row(phone=PHONE, *, project_active, shared_active, is_primary=True):
    """One live catalog row: the two switches (#2242) and their conjunction."""
    return {"id": "acc-" + phone, "phone": phone, "active": project_active and shared_active,
            "project_active": project_active, "shared_active": shared_active, "flood_until": 0,
            "is_primary": is_primary}


def _gateway_over(cli_db, monkeypatch, *rows, reports_switches=True):
    """A gateway double over live catalog rows, kept the way the real store keeps them;
    returns what a toggle wrote. A gateway not restarted since #2242 reports no switches."""
    state = [dict(row) for row in rows]
    writes = []

    class Gateway:
        async def accounts(self):
            live = [dict(row) for row in state]
            if not reports_switches:
                for row in live:
                    for key in ("project_active", "shared_active"):
                        row.pop(key, None)
            return live

        async def update_account(self, account_id, *, active=None, primary=False):
            writes.append((account_id, active))
            row = next(row for row in state if row["id"] == account_id)
            row["project_active"] = active
            row["active"] = active and row["shared_active"]

        async def close(self):
            pass

    async def from_config(cls, config):
        return Gateway()

    async def init_db(_path):
        return SimpleNamespace(gateway={"project_id": "project-a"}), cli_db

    monkeypatch.setattr(TelegramGatewayClient, "from_config", classmethod(from_config))
    monkeypatch.setattr(runtime, "init_db", init_db)
    return writes


def test_gateway_toggle_flips_the_projects_own_switch_read_off_the_live_catalog(cli_db, monkeypatch, capsys):
    """Another process switched the account off for this project after the mirror was
    taken: the next state comes from the gateway, never from the mirror (#2242)."""
    asyncio.run(cli_db.repos.accounts.sync_gateway_catalog([_row(project_active=True, shared_active=True)]))
    local_id = asyncio.run(cli_db.get_account_summaries(active_only=False))[0].id
    writes = _gateway_over(cli_db, monkeypatch, _row(project_active=False, shared_active=True))

    asyncio.run(account_cli.toggle_impl("cfg", account_id=local_id))

    assert writes == [("acc-" + PHONE, True)]
    assert capsys.readouterr().out == (
        f"Project account id={local_id} ({PHONE}): project=False -> True, shared=True, active=True\n"
    )


def test_gateway_toggle_under_a_shared_disable_flips_the_project_switch_and_says_so(cli_db, monkeypatch, capsys):
    """The limitation #2242 was filed for: the gateway switched the account off everywhere.
    This project's own switch was on, the account read inactive, and the toggle wrote "on"
    again — a no-op that printed ``active=True`` over an account that stayed off."""
    asyncio.run(cli_db.repos.accounts.sync_gateway_catalog([_row(project_active=True, shared_active=False)]))
    writes = _gateway_over(cli_db, monkeypatch, _row(project_active=True, shared_active=False))
    local_id = asyncio.run(cli_db.get_account_summaries(active_only=False))[0].id

    asyncio.run(account_cli.toggle_impl("cfg", account_id=local_id))

    assert writes == [("acc-" + PHONE, False)]
    assert capsys.readouterr().out.splitlines() == [
        f"Project account id={local_id} ({PHONE}): project=True -> False, shared=False, active=False",
        "The shared switch (the gateway's master switch) is off: the account is off in every project, "
        "this one included.",
        "tg-agent gateway account enable --shared " + PHONE + " — turns it on in every attached project "
        "whose own switch is on.",
        "For this project alone: switch it off in the other projects first (account toggle there), then "
        "enable the shared switch.",
    ]


def test_gateway_toggle_on_an_older_gateway_flips_the_state_it_reports(cli_db, monkeypatch, capsys):
    """A gateway not restarted since the upgrade reports no switches, only ``active``: the
    toggle flips that, as it always did, instead of failing on a missing key."""
    row = {"id": "acc-p", "phone": PHONE, "active": True, "flood_until": 0, "is_primary": True}
    asyncio.run(cli_db.repos.accounts.sync_gateway_catalog([row]))
    local_id = asyncio.run(cli_db.get_account_summaries(active_only=False))[0].id
    writes = _gateway_over(cli_db, monkeypatch, row, reports_switches=False)

    asyncio.run(account_cli.toggle_impl("cfg", account_id=local_id))

    assert writes == [("acc-p", False)]
    assert capsys.readouterr().out == f"Project account id={local_id}: active=False\n"


@pytest.mark.parametrize("gateway_up", [True, False], ids=["gateway-up", "gateway-down"])
def test_gateway_account_list_names_both_switches(cli_db, monkeypatch, capsys, gateway_up):
    """``Active`` alone could not tell an account off here alone from one the gateway
    switched off everywhere; the cached mirror names neither switch."""
    rows = [_row("+10000000001", project_active=True, shared_active=False),
            _row("+10000000002", project_active=False, shared_active=True, is_primary=False),
            _row("+10000000003", project_active=True, shared_active=True, is_primary=False)]
    asyncio.run(cli_db.repos.accounts.sync_gateway_catalog(rows))
    if gateway_up:
        _gateway_over(cli_db, monkeypatch, *rows)
    else:

        async def from_config(cls, config):
            raise RuntimeError("gateway down")

        async def init_db(_path):
            return SimpleNamespace(gateway={"project_id": "project-a"}), cli_db

        monkeypatch.setattr(TelegramGatewayClient, "from_config", classmethod(from_config))
        monkeypatch.setattr(runtime, "init_db", init_db)

    asyncio.run(account_cli.list_impl("cfg"))

    lines = capsys.readouterr().out.splitlines()
    assert lines[0].split() == ["ID", "Phone", "Primary", "Active", "Premium", "Project", "Shared"]
    unknown = ["-", "-"] if not gateway_up else []
    assert [line.split() for line in lines[2:]] == [
        ["1", "+10000000001", "Yes", "No", "No", *(["Yes", "No"] if gateway_up else unknown)],
        ["2", "+10000000002", "No", "No", "No", *(["No", "Yes"] if gateway_up else unknown)],
        ["3", "+10000000003", "No", "Yes", "No", *(["Yes", "Yes"] if gateway_up else unknown)],
    ]


def test_parse_pks_single():
    assert _parse_pks("1") == [1]


def test_parse_pks_multiple():
    assert _parse_pks("1,2,3") == [1, 2, 3]


def test_parse_pks_with_spaces():
    assert _parse_pks(" 1 , 2 , 3 ") == [1, 2, 3]


def test_parse_pks_empty():
    assert _parse_pks("") == []


def test_parse_pks_invalid():
    assert _parse_pks("abc,1,xyz,2") == [1, 2]


def test_parse_pks_commas_only():
    assert _parse_pks(",,,") == []


def test_print_result_nothing():
    result = MagicMock()
    result.purged_count = 0
    result.purged_titles = []
    result.skipped_count = 0
    _print_result(result)


def test_print_result_with_purged(capsys):
    result = MagicMock()
    result.purged_count = 3
    result.purged_titles = ["Ch1", "Ch2", "Ch3"]
    result.skipped_count = 1
    _print_result(result, "Deleted")
    captured = capsys.readouterr()
    assert "Deleted 3 channels" in captured.out
    assert "Ch1" in captured.out
    assert "Skipped: 1" in captured.out


@pytest.mark.parametrize(
    "call",
    [
        lambda account_id: account_cli.set_primary_impl("cfg", account_id=account_id),
        lambda account_id: account_cli.delete_impl("cfg", account_id=account_id),
    ],
    ids=["set-primary", "delete"],
)
def test_gateway_commands_name_a_missing_account(cli_db, monkeypatch, capsys, call):
    """Neither command looked the id up: a missing one reached the user as a raw traceback (#1955).

    Harness only — neither command is run against the real store."""
    # The real store has the gateway's reference table; an empty mirror makes one.
    asyncio.run(cli_db.repos.accounts.sync_gateway_catalog([]))
    calls = []

    class Gateway:
        async def accounts(self):
            return []

        async def update_account(self, account_id, *, active=None, primary=False):
            calls.append(("update", account_id))

        async def detach(self, account_id):
            calls.append(("detach", account_id))

        async def close(self):
            pass

    async def from_config(cls, config):
        return Gateway()

    async def init_db(_path):
        return SimpleNamespace(gateway={"project_id": "project-a"}), cli_db

    monkeypatch.setattr(TelegramGatewayClient, "from_config", classmethod(from_config))
    monkeypatch.setattr(runtime, "init_db", init_db)

    with pytest.raises(typer.Exit) as excinfo:
        asyncio.run(call(999))

    assert excinfo.value.exit_code == 1
    captured = capsys.readouterr()
    assert "Account id=999 not found" in captured.err
    assert captured.out == ""
    assert calls == []


@pytest.mark.parametrize(
    ("call", "reaches_the_gateway"),
    [
        pytest.param(
            lambda account_id: account_cli.set_primary_impl("cfg", account_id=account_id),
            ("update", "acc-p", True),
            id="set-primary",
        ),
        pytest.param(
            lambda account_id: account_cli.delete_impl("cfg", account_id=account_id),
            ("detach", "acc-p"),
            id="delete",
        ),
    ],
)
def test_gateway_commands_let_a_mirrored_account_through(cli_db, monkeypatch, capsys, call, reaches_the_gateway):
    """The miss check is a gate, not a wall: an id the mirror holds reaches the gateway."""
    row = {"id": "acc-p", "phone": "+10000000001", "active": True, "flood_until": 0, "is_primary": True}
    asyncio.run(cli_db.repos.accounts.sync_gateway_catalog([row]))
    local_id = asyncio.run(cli_db.get_account_summaries(active_only=False))[0].id
    calls = []

    class Gateway:
        async def accounts(self):
            return [row]

        async def update_account(self, account_id, *, active=None, primary=False):
            calls.append(("update", account_id, primary))

        async def detach(self, account_id):
            calls.append(("detach", account_id))

        async def close(self):
            pass

    async def from_config(cls, config):
        return Gateway()

    async def init_db(_path):
        return SimpleNamespace(gateway={"project_id": "project-a"}), cli_db

    monkeypatch.setattr(TelegramGatewayClient, "from_config", classmethod(from_config))
    monkeypatch.setattr(runtime, "init_db", init_db)

    asyncio.run(call(local_id))

    assert calls == [reaches_the_gateway]
    assert capsys.readouterr().err == ""
