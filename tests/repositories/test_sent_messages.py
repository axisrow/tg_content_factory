"""Tests for the sent-messages registry (#1893)."""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone

import pytest

from tg_agent.database import Database


@pytest.mark.anyio
async def test_record_many_inserts_and_dedupes(db):
    repo = db.repos.sent_messages

    assert (
        await repo.record_many(
            "+7001", -100123, [41], chat_type="channel", source="dialogs_send",
            recipient="@chat", text="привет",
        )
        == 1
    )
    # A replayed write inserts nothing new.
    assert (
        await repo.record_many("+7001", -100123, [41], chat_type="channel", source="dialogs_send")
        == 0
    )
    # The DM shape (NULL chat) dedupes the same way.
    assert await repo.record_many("+7001", None, [7], chat_type="dm", source="dm_draft") == 1
    assert await repo.record_many("+7001", None, [7], chat_type="dm", source="dm_draft") == 0
    # Another phone is a distinct fact.
    assert await repo.record_many("+7002", -100123, [41], chat_type="channel", source="agent") == 1

    rows = await db.execute_fetchall(
        "SELECT phone, chat_id, message_id, chat_type, source FROM sent_messages ORDER BY id"
    )
    assert [tuple(row) for row in rows] == [
        ("+7001", -100123, 41, "channel", "dialogs_send"),
        ("+7001", None, 7, "dm", "dm_draft"),
        ("+7002", -100123, 41, "channel", "agent"),
    ]


@pytest.mark.anyio
async def test_list_joins_deletion_status_by_chat_shape(db):
    sm = db.repos.sent_messages
    od = db.repos.observed_deletions

    await sm.record_many("+7001", -100200, [5], chat_type="channel", source="pipeline_publish")
    await sm.record_many("+7001", None, [7], chat_type="dm", source="dm_draft")
    await sm.record_many("+7001", -100200, [9], chat_type="channel", source="agent")
    await od.record_many("+7001", -100200, [5])
    await od.record_many("+7001", None, [7])

    rows = {row["message_id"]: row for row in await sm.list()}
    assert rows[5]["deleted_at"] is not None
    assert rows[7]["deleted_at"] is not None
    assert rows[9]["deleted_at"] is None


@pytest.mark.anyio
async def test_chat_shape_never_leaks_between_rows(db):
    sm = db.repos.sent_messages
    od = db.repos.observed_deletions

    # A DM registry row must not be matched by a channel deletion of the same
    # id, and a channel row must not be matched by a DM (NULL-chat) deletion.
    await sm.record_many("+7001", None, [11], chat_type="dm", source="dm_draft")
    await sm.record_many("+7001", -100200, [12], chat_type="channel", source="agent")
    await od.record_many("+7001", -100200, [11])
    await od.record_many("+7001", None, [12])

    rows = {row["message_id"]: row for row in await sm.list()}
    assert rows[11]["deleted_at"] is None
    assert rows[12]["deleted_at"] is None


@pytest.mark.anyio
async def test_deletion_observed_by_another_account_still_marks_deleted(db):
    """The observer of a channel deletion is usually a different pool account
    than the sender (#1898): the report join must not require phone equality —
    "any account saw it deleted" is deleted, same semantics as `messages wait`."""
    sm = db.repos.sent_messages
    od = db.repos.observed_deletions

    await sm.record_many("+7001", -100200, [21], chat_type="channel", source="dialogs_send")
    await od.record_many("+7002", -100200, [21])

    rows = await sm.list(phone="+7001")
    assert len(rows) == 1
    assert rows[0]["deleted_at"] is not None


@pytest.mark.anyio
async def test_multiple_observers_dedupe_into_one_status(db):
    """Two accounts observing the same deletion must not duplicate the row."""
    sm = db.repos.sent_messages
    od = db.repos.observed_deletions

    await sm.record_many("+7001", -100200, [22], chat_type="channel", source="dialogs_send")
    await od.record_many("+7002", -100200, [22])
    await od.record_many("+7003", -100200, [22])

    rows = await sm.list(phone="+7001")
    assert len(rows) == 1
    assert rows[0]["deleted_at"] is not None


@pytest.mark.anyio
async def test_null_chat_deletion_by_other_account_does_not_mark_deleted(db):
    """NULL-chat rows (dm/small-group) carry per-account message ids: the same
    id deleted in another account's DM world is a different message — there,
    unlike channels, the phone must match."""
    sm = db.repos.sent_messages
    od = db.repos.observed_deletions

    await sm.record_many("+7001", None, [23], chat_type="dm", source="dialogs_send")
    await od.record_many("+7002", None, [23])

    rows = await sm.list(phone="+7001")
    assert len(rows) == 1
    assert rows[0]["deleted_at"] is None


@pytest.mark.anyio
async def test_list_filters_by_phone_source_chat_and_period(db):
    sm = db.repos.sent_messages
    old = datetime.now(timezone.utc) - timedelta(days=3)

    await sm.record_many(
        "+7001", -100123, [1], chat_type="channel", source="dialogs_send", sent_at=old
    )
    await sm.record_many("+7002", None, [2], chat_type="dm", source="dm_draft")
    await sm.record_many("+7001", None, [3], chat_type="dm", source="agent", ref="monitor:5")

    assert [row["message_id"] for row in await sm.list(phone="+7002")] == [2]
    assert [row["message_id"] for row in await sm.list(source="agent")] == [3]
    assert [row["message_id"] for row in await sm.list(chat_id=-100123)] == [1]

    since = (datetime.now(timezone.utc) - timedelta(days=1)).isoformat()
    recent = await sm.list(date_from=since)
    assert [row["message_id"] for row in recent] == [3, 2]

    until = (datetime.now(timezone.utc) - timedelta(days=1)).isoformat()
    assert [row["message_id"] for row in await sm.list(date_to=until)] == [1]

    assert len(await sm.list(limit=2)) == 2
    # Newest first.
    assert [row["message_id"] for row in await sm.list()] == [3, 2, 1]


# ── the media class is captured at the send boundary (#2470) ─────────────────


@pytest.mark.anyio
async def test_record_many_names_one_class_per_id(db):
    sm = db.repos.sent_messages

    # One class for the whole batch (an album of photos)…
    await sm.record_many(
        "+7001", -100200, [61, 62], chat_type="channel", source="photo_publish",
        media_type=["photo", "photo"],
    )
    # …and one per id (a mixed forward).
    await sm.record_many(
        "+7001", -100200, [63, 64], chat_type="channel", source="dialogs_forward",
        media_type=["photo", None],
    )
    rows = await db.execute_fetchall(
        "SELECT message_id, media_type FROM sent_messages ORDER BY message_id"
    )
    assert [tuple(row) for row in rows] == [
        (61, "photo"),
        (62, "photo"),
        (63, "photo"),
        (64, None),
    ]
    # The report reads the classes off the rows.
    listed = {row["message_id"]: row["media_type"] for row in await sm.list()}
    assert listed == {61: "photo", 62: "photo", 63: "photo", 64: None}


@pytest.mark.anyio
async def test_a_media_count_that_names_no_class_per_id_refuses_the_write(db):
    sm = db.repos.sent_messages

    with pytest.raises(ValueError, match="1 class"):
        await sm.record_many(
            "+7001", -100200, [65, 66], chat_type="channel", source="photo_publish",
            media_type=["photo"],
        )
    rows = await db.execute_fetchall("SELECT message_id FROM sent_messages")
    assert rows == []


@pytest.mark.anyio
async def test_a_claim_writes_the_media_class_of_the_post_it_takes(db):
    """The claim of a scheduled photo records the post whole: ref and the media
    class land with the row it takes (#2470)."""
    sm = db.repos.sent_messages
    claim = dict(chat_type="channel", source="photo_publish")

    assert await sm.claim_for_ref(
        "+7001", -100200, [71], ref="photo_item:7", **claim, media_type=["photo"]
    ) is None
    rows = await db.execute_fetchall(
        "SELECT message_id, ref, media_type FROM sent_messages"
    )
    assert [tuple(row) for row in rows] == [(71, "photo_item:7", "photo")]


# ── claim_for_ref: whose a post is, read and recorded together (#2330 review) ──


@pytest.mark.anyio
async def test_a_claim_is_one_accounts_own(db):
    """A private chat leaves no chat id on a registry row, and message ids are
    each account's own: another account's row of the same number says nothing
    about this account's post."""
    sm = db.repos.sent_messages
    claim = dict(chat_type="dm", source="photo_publish")

    await sm.record_many("+7002", None, [31], ref="photo_item:9001", **claim)
    assert await sm.claim_for_ref("+7001", None, [31], ref="photo_item:1", **claim) is None
    # The same account, another item: the row just recorded says whose the post is.
    assert await sm.claim_for_ref("+7001", None, [31], ref="photo_item:2", **claim) == "photo_item:1"
    # And the other account's row is still that account's to answer for.
    assert await sm.claim_for_ref("+7002", None, [31], ref="photo_item:2", **claim) == "photo_item:9001"


@pytest.mark.anyio
async def test_a_claim_takes_a_row_that_carries_no_ref_and_writes_nothing_when_contested(db):
    """A row of the post that is there with no ref takes the claiming item's. A
    post one of whose ids another item holds is not partly recorded: the rest of
    it is not written under the ref that lost."""
    sm = db.repos.sent_messages
    claim = dict(chat_type="channel", source="photo_publish")

    await sm.record_many("+7001", -100200, [41], **claim)
    assert await sm.claim_for_ref("+7001", -100200, [41], ref="photo_item:7", **claim) is None
    rows = await db.execute_fetchall("SELECT message_id, ref FROM sent_messages")
    assert [tuple(row) for row in rows] == [(41, "photo_item:7")]

    await sm.record_many("+7001", -100200, [43], ref="photo_item:9", **claim)
    contested = await sm.claim_for_ref("+7001", -100200, [42, 43], ref="photo_item:8", **claim)
    assert contested == "photo_item:9"
    rows = await db.execute_fetchall("SELECT message_id, ref FROM sent_messages ORDER BY message_id")
    assert [tuple(row) for row in rows] == [(41, "photo_item:7"), (43, "photo_item:9")]  # no 42


@pytest.mark.anyio
async def test_one_post_is_claimed_once_across_two_connections(tmp_path):
    """The worker's tick and a targeted run confirm the same post for two items,
    each on its own connection. Who holds the post is read where it is recorded:
    one claim takes it, the other is answered with whose it is."""
    path = str(tmp_path / "claims.db")
    first, second = Database(path), Database(path)
    refs = ["photo_item:1", "photo_item:2"]
    claim = dict(chat_type="channel", source="photo_publish")

    async def claim_from(repo, ref):
        return await repo.claim_for_ref("+7001", -100200, [51], ref=ref, **claim)

    try:
        await first.initialize()
        await second.initialize()
        held = await asyncio.gather(
            claim_from(first.repos.sent_messages, refs[0]),
            claim_from(second.repos.sent_messages, refs[1]),
        )
        assert held.count(None) == 1
        winner = held.index(None)
        assert held[1 - winner] == refs[winner]
        rows = await first.execute_fetchall("SELECT message_id, ref FROM sent_messages")
        assert [tuple(row) for row in rows] == [(51, refs[winner])]
    finally:
        await second.close()
        await first.close()
