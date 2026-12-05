"""Tests for DmMessagesRepository (#1453) — постоянный архив DM, обе стороны."""

from __future__ import annotations

from datetime import datetime, timezone

import pytest

from tg_agent.models import DmMessage

_NOW = datetime.now(timezone.utc)


def _dm(
    phone: str = "+111",
    chat_id: int = 42,
    message_id: int = 7,
    *,
    out: bool = False,
    text: str | None = "hi",
    date: datetime | None = _NOW,
) -> DmMessage:
    return DmMessage(
        phone=phone,
        chat_id=chat_id,
        message_id=message_id,
        out=out,
        text=text,
        message_date=date,
        received_at=_NOW,
    )


@pytest.fixture
async def repo(db):
    from tg_agent.database.repositories.dm_messages import DmMessagesRepository

    return DmMessagesRepository(db.db, database=db)


async def test_record_inserts_direction_and_timestamps(repo, db):
    assert await repo.record(_dm()) is True
    assert await repo.record(_dm(message_id=8, out=True, text="ответ")) is True

    cur = await db.db.execute(
        "SELECT * FROM dm_messages WHERE message_id = 8"
    )
    row = await cur.fetchone()
    assert row["out"] == 1
    assert row["text"] == "ответ"
    assert row["received_at"]


async def test_record_duplicate_is_idempotent(repo):
    dm = _dm()
    assert await repo.record(dm) is True
    assert await repo.record(dm) is False
    assert await repo.record(_dm(out=True, text="переписанный")) is False


async def test_max_message_id_is_the_newest_archived_message(repo):
    """Верх архива диалога — откуда читать новое; пустой диалог — 0.

    Не курсор бэкфилла: его двигает любая запись в архив (#2044).
    """
    assert await repo.max_message_id("+111", 42) == 0

    await repo.record(_dm(chat_id=42, message_id=7))
    await repo.record(_dm(chat_id=42, message_id=9, out=True))
    await repo.record(_dm(chat_id=43, message_id=100))

    assert await repo.max_message_id("+111", 42) == 9
    assert await repo.max_message_id("+111", 43) == 100
    assert await repo.max_message_id("+999", 42) == 0


async def test_backfill_cursor_knows_only_the_backfill(repo):
    """#2044: no row — the dialog was never dumped, read from its oldest; otherwise the
    newest id of the page the backfill stored last. A listener's record moves none of it,
    and a second page moves the same row instead of adding one."""
    assert await repo.backfill_cursor("+111", 42) == 0
    await repo.record(_dm(chat_id=42, message_id=9))
    assert await repo.backfill_cursor("+111", 42) == 0

    await repo.set_backfill_cursor("+111", 42, 500)

    assert await repo.backfill_cursor("+111", 42) == 500
    assert await repo.backfill_cursor("+111", 43) == 0

    await repo.set_backfill_cursor("+111", 42, 900)

    assert await repo.backfill_cursor("+111", 42) == 900


async def test_latest_message_dates_are_per_account(repo):
    """#2102: how far each account had seen. An undated message says nothing."""
    december = datetime(2026, 12, 3, 9, 0, tzinfo=timezone.utc)
    november = datetime(2026, 11, 21, 9, 0, tzinfo=timezone.utc)
    assert await repo.latest_message_dates() == {}

    await repo.record(_dm(chat_id=7, message_id=1, date=december))
    await repo.record(_dm(phone="+222", chat_id=7, message_id=2, date=november))
    await repo.record(_dm(phone="+333", chat_id=7, message_id=3, date=None))

    assert await repo.latest_message_dates() == {"+111": december, "+222": november}


async def test_count_and_direction_split(repo):
    assert await repo.count() == 0
    assert await repo.count("+111") == 0

    await repo.record(_dm(chat_id=42, message_id=1))
    await repo.record(_dm(chat_id=42, message_id=2, out=True))
    await repo.record(_dm(phone="+222", chat_id=42, message_id=3))

    assert await repo.count() == 3
    assert await repo.count("+111") == 2
    assert await repo.count_by_direction("+111") == (1, 1)
    assert await repo.count_by_direction("+222") == (1, 0)


async def test_list_is_fresh_by_message_date_not_by_arrival(repo):
    """#2040: fresh first is by the message's own date. A backfill stores an older page
    after the listener's newer message, and the insertion order answered that page first;
    a message without a date has no place among the fresh ones."""
    december = datetime(2026, 12, 3, 9, 0, tzinfo=timezone.utc)
    november = datetime(2026, 11, 21, 9, 0, tzinfo=timezone.utc)
    await repo.record(_dm(chat_id=7, message_id=1, text="december", date=december))
    await repo.record(_dm(chat_id=9, message_id=2, text="november", date=november))
    await repo.record(_dm(chat_id=7, message_id=3, text="december, later", date=december))
    await repo.record(_dm(chat_id=9, message_id=4, text="undated", date=None))

    assert [message.text for message in await repo.list()] == [
        "december, later", "december", "november", "undated"
    ]
