"""Shared sessions must not merge project identities, grants or receipts."""

import json
import secrets
import sqlite3
from contextlib import closing
from uuid import uuid4

import pytest

from tg_agent.gateway.store import GatewayConflictError, GatewayStore
from tg_agent.security import SessionCipher


@pytest.fixture
async def shared(tmp_path):
    store = GatewayStore(tmp_path / "gateway")
    await store.open()
    try:
        yield store
    finally:
        await store.close()


async def test_reencrypt_grants_and_independent_primary(shared, tmp_path):
    a, b = str(uuid4()), str(uuid4())
    token_a, token_b = secrets.token_urlsafe(32), secrets.token_urlsafe(32)
    await shared.register_project(a, tmp_path / "a", token_a)
    await shared.register_project(b, tmp_path / "b", token_b)
    first = await shared.import_account("+100", SessionCipher("old-key").encrypt("session-one"),
                                        source_secret="old-key")
    second = await shared.import_account("+200", "session-two")
    assert await shared.import_account("+100", "session-one") == first
    await shared.grant(a, first, primary=True)
    await shared.grant(a, first)
    await shared.grant(a, second)
    await shared.grant(b, second, primary=True)
    assert (await shared.accounts(a))[0]["id"] == first
    assert (await shared.accounts(b))[0]["id"] == second
    with pytest.raises(PermissionError):
        await shared.session(b, first)
    await shared.grant(b, first)
    await shared.revoke(a, first)
    assert await shared.session(b, first) == "session-one"
    assert "session" not in json.dumps(await shared.accounts(b))
    with closing(sqlite3.connect(shared.root / "gateway.db")) as db, db:
        stored = db.execute("SELECT session FROM accounts WHERE id=?", (first,)).fetchone()[0]
    assert stored.startswith("enc:v2:")
    assert SessionCipher("old-key").encrypt("session-one") != stored
    assert await shared.authenticate(token_a) == a
    assert await shared.authenticate("invalid") is None


async def test_a_projects_switch_is_its_own_and_the_shared_switch_is_the_master(shared, tmp_path):
    """#2242: ``grants.active`` is the project's own switch, ``accounts.active`` the gateway's.

    The project catalog names both: ``active`` alone could not tell an account a
    project switched off from one the gateway switched off everywhere.
    """
    a, b = str(uuid4()), str(uuid4())
    await shared.register_project(a, tmp_path / "a", secrets.token_urlsafe(32))
    await shared.register_project(b, tmp_path / "b", secrets.token_urlsafe(32))
    account = await shared.import_account("+100", "session-one")
    await shared.grant(a, account, primary=True)
    await shared.grant(b, account)

    await shared.update_grant(a, account, active=False)

    assert _switches(await shared.catalog(a)) == {"project": 0, "shared": 1, "active": 0}
    assert _switches(await shared.catalog(b)) == {"project": 1, "shared": 1, "active": 1}
    assert [(row["phone"], row["active"]) for row in await shared.catalog()] == [("+100", 1)]
    with pytest.raises(PermissionError):
        await shared.session(a, account)
    assert await shared.session(b, account) == "session-one"

    # The shared switch is the master: off overrides every project's own "on".
    await shared.administer_account("+100", active=False)
    await shared.update_grant(a, account, active=True)

    for project in (a, b):
        assert _switches(await shared.catalog(project)) == {"project": 1, "shared": 0, "active": 0}
        with pytest.raises(PermissionError):
            await shared.session(project, account)
    assert [(row["phone"], row["active"]) for row in await shared.catalog()] == [("+100", 0)]


def _switches(rows: list[dict]) -> dict:
    row = rows[0]
    return {name: row[key] for name, key in (("project", "project_active"), ("shared", "shared_active"),
                                              ("active", "active"))}


async def test_session_conflict_does_not_replace_account(shared):
    account = await shared.import_account("+100", "original")
    with pytest.raises(GatewayConflictError):
        await shared.import_account("+100", "replacement")
    assert await shared.import_account("+100", "original") == account
    with pytest.raises(GatewayConflictError, match="another account"):
        await shared.import_account("+200", "original")


async def test_reopened_store_uses_its_own_key(shared, tmp_path):
    project = str(uuid4())
    token = secrets.token_urlsafe(32)
    await shared.register_project(project, tmp_path / "a", token)
    account = await shared.import_account("+100", "secret")
    await shared.grant(project, account)
    root = shared.root
    await shared.close()
    reopened = GatewayStore(root)
    await reopened.open()
    try:
        assert await reopened.authenticate(token) == project
        assert await reopened.session(project, account) == "secret"
    finally:
        await reopened.close()


async def test_open_preserves_legacy_operation_receipts(shared, tmp_path):
    project = str(uuid4())
    await shared.register_project(project, tmp_path / "legacy", secrets.token_urlsafe(32))
    receipts = [
        (project, "deferred-send", "first-fingerprint", "{}", "deferred", '{"retry_at":600}', 10.0),
        (project, "uncertain-send", "second-fingerprint", "{}", "uncertain", '{"error":"TimeoutError"}', 20.0),
    ]
    async with shared.transaction() as db:
        await db.execute(
            "CREATE TABLE operations (project_id TEXT NOT NULL REFERENCES projects(id), request_id TEXT NOT NULL, "
            "fingerprint TEXT NOT NULL, payload TEXT NOT NULL, state TEXT NOT NULL, result TEXT, "
            "created_at REAL NOT NULL DEFAULT 0, PRIMARY KEY(project_id,request_id))"
        )
        await db.executemany("INSERT INTO operations VALUES (?,?,?,?,?,?,?)", receipts)

    await shared.close()
    await shared.open()

    async with shared.transaction() as db, db.execute("SELECT * FROM operations ORDER BY request_id") as cursor:
        assert [tuple(row) for row in await cursor.fetchall()] == receipts

