"""Бэкфилл DM-архива (#1453): обе стороны, свежий снимок, возобновление, гейты.

Прогоны на real Database (архив — настоящий SQL) и фейк-пуле; история стабится
на уровне `dm_archive.read_dialog_history_since` — того же транспортного шва,
что у догона #1428. Список диалогов приходит из фейка
`get_dialogs_for_phone` (сигнатура и результат зеркалят реальный
`DialogFetchResult`: list[dict]-строк снимка + флаг `partial`).
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any

import pytest
from telethon.errors import TypeNotFoundError
from telethon_floodgate import (
    FloodWaitInfo,
    HandledFloodWaitError,
    TelegramRateLimitedError,
    TelegramRateLimitGate,
    TelegramRpcDeferredError,
)

from tg_agent.models import DmMessage
from tg_agent.parsers import marked_channel_id
from tg_agent.telegram import dm_archive
from tg_agent.telegram.dm_archive import backfill_account


def _utc(**kwargs) -> datetime:
    return datetime.now(timezone.utc) + timedelta(**kwargs)


def _flood_info(seconds: int) -> FloodWaitInfo:
    return FloodWaitInfo(
        operation="history_since",
        phone="+111",
        wait_seconds=seconds,
        next_available_at_utc=_utc(seconds=seconds),
        detail="тестовый флуд",
    )


def _history_paused() -> TelegramRpcDeferredError:
    """The refusal a `history` family pause earns at the dispatch guard: nothing
    was sent, the retry deadline is the pause (#2058 live triage)."""
    return TelegramRpcDeferredError(
        "+111", "history_since", 563.0, "GetHistoryRequest", budget="flood_backoff"
    )


def _dialog(channel_id: int, channel_type: str = "dm", title: str = "ЧАТ") -> dict:
    """Строка снимка `get_dialogs_for_phone` — форма реального DialogFetchResult."""
    return {
        "channel_id": channel_id,
        "title": title,
        "username": None,
        "channel_type": channel_type,
        "deactivate": False,
        "is_own": False,
    }


class _FakeSnapshot(list):
    """Зеркало DialogFetchResult: список dict-строк + флаги результата."""

    def __init__(self, dialogs: list[dict], *, partial: bool = False):
        super().__init__(dialogs)
        self.partial = partial
        self.saved = len(dialogs)


class _FakeRawClient:
    def __init__(self):
        self.history_calls: list[dict] = []


class _FakePool:
    def __init__(
        self,
        client: _FakeRawClient | None = None,
        snapshot: _FakeSnapshot | None = None,
        *,
        snapshot_error: Exception | None = None,
    ):
        self.clients: dict[str, object] = {}
        if client is not None:
            self.clients["+111"] = SimpleNamespace(raw_client=client)
        self._auth = SimpleNamespace(api_id=1, api_hash="h")
        self._rate_limit_gate: Any = None
        self.snapshot = snapshot if snapshot is not None else _FakeSnapshot([])
        self.snapshot_error = snapshot_error
        self.snapshot_calls: list[dict] = []

    async def get_dialogs_for_phone(
        self,
        phone: str,
        include_dm: bool = False,
        mode: str = "channels_only",
        refresh: bool = False,
    ) -> _FakeSnapshot:
        self.snapshot_calls.append(
            {"phone": phone, "include_dm": include_dm, "mode": mode, "refresh": refresh}
        )
        if self.snapshot_error is not None:
            raise self.snapshot_error
        return self.snapshot

    async def disconnect_all(self) -> None:
        return None


class _FakeMessage:
    def __init__(self, id: int, *, out: bool = False, text: str = "т"):
        self.id = id
        self.out = out
        self.date = _utc(minutes=-1)
        self.text = text


def _stub_history_since(messages_by_chat: dict[int, list[_FakeMessage]]):
    """Страница старейших выше min_id (reverse-паттерн), как реальный адаптер."""

    async def _fake(client, *, api_id, api_hash, peer, min_id=0, limit=500):
        chat_id = int(peer)
        page = [m for m in messages_by_chat.get(chat_id, []) if m.id > min_id]
        client.history_calls.append({"chat_id": chat_id, "min_id": min_id, "limit": limit})
        return page[:limit]

    return _fake


async def _make_db(tmp_path):
    from tg_agent.database import Database

    db = Database(str(tmp_path / "dm_archive.db"))
    await db.initialize()
    return db


async def test_backfill_archives_dm_bot_saved_and_skips_channels(tmp_path, monkeypatch):
    """Люди+боты+Saved — обе стороны в архив; каналы/группы мимо.
    Снимок запрашивается свежий (refresh=True, include_dm=True, mode=full).
    """
    db = await _make_db(tmp_path)
    try:
        client = _FakeRawClient()
        snapshot = _FakeSnapshot([
            _dialog(42, "dm", "ДРУГ"),
            _dialog(43, "bot", "БОТ"),
            _dialog(44, "saved", "Избранное (Saved Messages)"),
            _dialog(45, "channel", "канал"),
        ])
        stub = _stub_history_since({
            42: [_FakeMessage(10), _FakeMessage(11, out=True)],
            43: [_FakeMessage(20)],
            44: [_FakeMessage(30, out=True), _FakeMessage(31, out=True)],
        })
        monkeypatch.setattr(dm_archive, "read_dialog_history_since", stub)
        pool = _FakePool(client, snapshot)

        stats = await backfill_account(pool, db, "+111", progress=False)

        assert pool.snapshot_calls == [
            {"phone": "+111", "include_dm": True, "mode": "full", "refresh": True}
        ]
        assert stats == {"dialogs": 3, "archived": 5, "errors": 0}
        incoming, outgoing = await db.repos.dm_messages.count_by_direction("+111")
        assert (incoming, outgoing) == (2, 3)
        cur = await db.execute("SELECT DISTINCT chat_id FROM dm_messages ORDER BY chat_id")
        assert [row["chat_id"] for row in await cur.fetchall()] == [42, 43, 44]
    finally:
        await db.close()


async def test_backfill_resumes_from_archive_watermark(tmp_path, monkeypatch):
    """Повторный прогон дочитывает только выше верха бэкфилла — одно чтение."""
    db = await _make_db(tmp_path)
    try:
        client = _FakeRawClient()
        stub = _stub_history_since({42: [_FakeMessage(10), _FakeMessage(11), _FakeMessage(12)]})
        monkeypatch.setattr(dm_archive, "read_dialog_history_since", stub)
        pool = _FakePool(client, _FakeSnapshot([_dialog(42)]))

        await backfill_account(pool, db, "+111", progress=False)
        assert await db.repos.dm_messages.max_message_id("+111", 42) == 12

        stats = await backfill_account(pool, db, "+111", progress=False)

        # Продолжение ровно с водяного знака: выше 12 пусто — ни чтения лишнего,
        # ни дублей; курсор возобновления честный.
        assert stats["archived"] == 0
        calls_42 = [call for call in client.history_calls if call["chat_id"] == 42]
        assert calls_42[-1]["min_id"] == 12
        assert await db.repos.dm_messages.count("+111") == 3
    finally:
        await db.close()


async def test_backfill_continues_from_its_own_top_after_reading_a_dialog_to_its_end(tmp_path, monkeypatch):
    """The cursor belongs to the backfill alone, for a dialog it read to the end too. That
    run used to start from the archive's newest message — which the listener moves again:
    a message nobody archived in between (an ignored dialog, Saved Messages — the catch-up
    does not read them) was skipped for good, and the command still answered success."""
    db = await _make_db(tmp_path)
    try:
        client = _FakeRawClient()
        history = {42: [_FakeMessage(10), _FakeMessage(11), _FakeMessage(12)]}
        monkeypatch.setattr(dm_archive, "read_dialog_history_since", _stub_history_since(history))
        pool = _FakePool(client, _FakeSnapshot([_dialog(42, "saved")]))
        await backfill_account(pool, db, "+111", progress=False)

        # While the backfill was away: 13 arrived and was never archived, then the
        # listener archived 14 alone.
        history[42].extend([_FakeMessage(13), _FakeMessage(14, out=True)])
        await db.repos.dm_messages.record(
            DmMessage(phone="+111", chat_id=42, message_id=14, out=True, text="живое событие")
        )
        readings_before = len(client.history_calls)

        stats = await backfill_account(pool, db, "+111", progress=False)

        assert [call["min_id"] for call in client.history_calls[readings_before:]] == [12]
        assert stats["archived"] == 1
        assert await db.repos.dm_messages.count("+111") == 5
    finally:
        await db.close()


async def test_backfill_reads_the_old_history_under_a_listeners_record(tmp_path, monkeypatch):
    """#2044: the listener archived the newest message alone — a live event, not a full
    dump. The resume cursor was MAX(message_id) of the archive, which any writer moves,
    so the "full" run asked for what is newer than that one record and answered
    archived_now=0 with the rest of the history missing."""
    db = await _make_db(tmp_path)
    try:
        client = _FakeRawClient()
        monkeypatch.setattr(
            dm_archive,
            "read_dialog_history_since",
            _stub_history_since({42: [_FakeMessage(10), _FakeMessage(11), _FakeMessage(12, out=True)]}),
        )
        pool = _FakePool(client, _FakeSnapshot([_dialog(42)]))
        await db.repos.dm_messages.record(
            DmMessage(phone="+111", chat_id=42, message_id=12, out=True, text="живое событие")
        )

        stats = await backfill_account(pool, db, "+111", progress=False)

        assert stats == {"dialogs": 1, "archived": 2, "errors": 0}
        archived = await db.repos.dm_messages.list(phone="+111", chat_id=42)
        assert sorted(message.message_id for message in archived) == [10, 11, 12]
        assert [call["min_id"] for call in client.history_calls] == [0]  # from the oldest, not from 12
    finally:
        await db.close()


async def test_backfill_resumes_from_its_own_cursor_not_from_the_archive_maximum(tmp_path, monkeypatch):
    """A run stopped mid-dialog continues from the page it stored. The catch-up lesson of
    #1428: a listener record written meanwhile moves MAX(message_id), which used to cut
    the rest of the history off in the request itself."""
    db = await _make_db(tmp_path)
    try:
        monkeypatch.setattr(dm_archive, "BACKFILL_PAGE_LIMIT", 2)
        client = _FakeRawClient()
        # 9 is the listener's message: archived by it alone while the backfill was down.
        page = _stub_history_since({42: [_FakeMessage(n) for n in (1, 2, 3, 4, 5, 9)]})
        readings = 0

        async def stopped_after_a_page(client, **kwargs):
            nonlocal readings
            readings += 1
            if readings == 2:
                raise asyncio.CancelledError()
            return await page(client, **kwargs)

        monkeypatch.setattr(dm_archive, "read_dialog_history_since", stopped_after_a_page)
        pool = _FakePool(client, _FakeSnapshot([_dialog(42)]))
        with pytest.raises(asyncio.CancelledError):
            await backfill_account(pool, db, "+111", progress=False)
        await db.repos.dm_messages.record(
            DmMessage(phone="+111", chat_id=42, message_id=9, text="слушатель")
        )
        readings_before = len(client.history_calls)

        stats = await backfill_account(pool, db, "+111", progress=False)

        assert [call["min_id"] for call in client.history_calls[readings_before:]] == [2, 4, 9]
        assert stats["archived"] == 3
        assert await db.repos.dm_messages.count("+111") == 6
        # Read to its end: a further run continues from the backfill's own top, 9 — one read
        # above it, with the listener's next message in.
        monkeypatch.setattr(
            dm_archive,
            "read_dialog_history_since",
            _stub_history_since({42: [_FakeMessage(n) for n in (1, 2, 3, 4, 5, 9, 20)]}),
        )
        await db.repos.dm_messages.record(
            DmMessage(phone="+111", chat_id=42, message_id=20, text="слушатель")
        )
        readings_before = len(client.history_calls)
        again = await backfill_account(pool, db, "+111", progress=False)
        assert again["archived"] == 0
        assert [call["min_id"] for call in client.history_calls[readings_before:]] == [9]
    finally:
        await db.close()


async def test_backfill_flood_skips_dialog_continues(tmp_path, monkeypatch):
    """Флуд на одном диалоге не срывает бэкфилл остальных; счётчик ошибок."""
    db = await _make_db(tmp_path)
    try:
        client = _FakeRawClient()
        downstream = _stub_history_since({43: [_FakeMessage(20)]})

        async def _flood_then_ok(cl, *, api_id, api_hash, peer, min_id=0, limit=500):
            if peer == 42:
                raise HandledFloodWaitError(_flood_info(seconds=50000))
            return await downstream(
                cl, api_id=api_id, api_hash=api_hash, peer=peer, min_id=min_id, limit=limit
            )

        monkeypatch.setattr(dm_archive, "read_dialog_history_since", _flood_then_ok)
        pool = _FakePool(client, _FakeSnapshot([_dialog(42), _dialog(43)]))

        stats = await backfill_account(pool, db, "+111", progress=False)

        assert stats["errors"] == 1
        assert stats["archived"] == 1
        # The wait is the dialog's reason to show (#2058), deadline included.
        assert stats["incomplete"] is True
        assert len(stats["failed"]) == 1
        assert "chat 42 (ЧАТ)" in stats["failed"][0]
        assert "Telegram FloodWait; retry in 50000s" in stats["failed"][0]
    finally:
        await db.close()


async def test_backfill_tl_type_error_skips_dialog_continues(tmp_path, monkeypatch, caplog):
    """TypeNotFoundError (TL-схема новее telethon — инцидент 07.10.26) на одном
    диалоге — пропуск диалога и счётчик ошибок, не падение всего бэкфилла
    (зеркало flood-теста: тот же класс, узкие except его не ловили).
    """
    db = await _make_db(tmp_path)
    try:
        client = _FakeRawClient()
        downstream = _stub_history_since({43: [_FakeMessage(20)]})

        async def _broken_first(cl, *, api_id, api_hash, peer, min_id=0, limit=500):
            if peer == 42:
                raise TypeNotFoundError(31774388, b"\x88Cw1+@\t")
            return await downstream(
                cl, api_id=api_id, api_hash=api_hash, peer=peer, min_id=min_id, limit=limit
            )

        monkeypatch.setattr(dm_archive, "read_dialog_history_since", _broken_first)
        pool = _FakePool(client, _FakeSnapshot([_dialog(42), _dialog(43)]))

        stats = await backfill_account(pool, db, "+111", progress=False)

        assert stats["errors"] == 1
        assert stats["archived"] == 1  # диалог 43 дожил
        assert stats["incomplete"] is True
        # The constructor id is the reason, a line — not a traceback (#2058).
        assert len(stats["failed"]) == 1
        assert "chat 42 (ЧАТ)" in stats["failed"][0]
        assert "constructor 0x01e4d6b4" in stats["failed"][0]
        assert "Traceback" not in caplog.text
    finally:
        await db.close()


async def test_backfill_a_local_refusal_names_its_deadline_without_a_traceback(tmp_path, monkeypatch, caplog):
    """#2058: a `history` pause refuses the read at the dispatch guard. The reason
    is returned as one curated line — the RPC, the fact that nothing was sent and
    the retry deadline — instead of a traceback in the log."""
    db = await _make_db(tmp_path)
    try:
        client = _FakeRawClient()
        downstream = _stub_history_since({43: [_FakeMessage(20)]})

        async def _paused_then_ok(cl, *, api_id, api_hash, peer, min_id=0, limit=500):
            if peer == 42:
                raise _history_paused()
            return await downstream(
                cl, api_id=api_id, api_hash=api_hash, peer=peer, min_id=min_id, limit=limit
            )

        monkeypatch.setattr(dm_archive, "read_dialog_history_since", _paused_then_ok)
        pool = _FakePool(client, _FakeSnapshot([_dialog(42), _dialog(43)]))

        stats = await backfill_account(pool, db, "+111", progress=False)

        assert stats["errors"] == 1
        assert stats["archived"] == 1  # диалог 43 дожил
        assert stats["incomplete"] is True
        assert stats["failed"] == [
            "dm_archive: +111 chat 42 (ЧАТ) was not read to the end: "
            "local throttling by flood_backoff, rpc=GetHistoryRequest, not dispatched; "
            "retry in 563s"
        ]
        assert await db.repos.dm_messages.backfill_cursor("+111", 42) == 0  # nothing read, nothing skipped
        assert "Traceback" not in caplog.text
    finally:
        await db.close()


async def test_backfill_a_refusal_mid_dialog_keeps_the_cursor_at_what_was_stored(tmp_path, monkeypatch):
    """#2058: a pause that stops a dialog after its first page is resumable, not a
    loss. The cursor stays at the top of what was stored; the next run reads on
    from it and ends complete."""
    db = await _make_db(tmp_path)
    try:
        monkeypatch.setattr(dm_archive, "BACKFILL_PAGE_LIMIT", 2)
        client = _FakeRawClient()
        page = _stub_history_since({42: [_FakeMessage(n) for n in (1, 2, 3, 4, 5)]})
        paused = True
        reads: list[int] = []

        async def _read(cl, *, api_id, api_hash, peer, min_id=0, limit=500):
            reads.append(min_id)
            if paused and min_id == 2:
                raise _history_paused()
            return await page(cl, api_id=api_id, api_hash=api_hash, peer=peer, min_id=min_id, limit=limit)

        monkeypatch.setattr(dm_archive, "read_dialog_history_since", _read)
        pool = _FakePool(client, _FakeSnapshot([_dialog(42)]))

        stopped = await backfill_account(pool, db, "+111", progress=False)

        assert stopped["incomplete"] is True
        assert await db.repos.dm_messages.backfill_cursor("+111", 42) == 2  # the top of the stored page
        assert await db.repos.dm_messages.count("+111") == 2

        paused = False
        resumed = await backfill_account(pool, db, "+111", progress=False)

        # The stopped run asked for 0, then 2; the next one asks for 2 again —
        # the saved cursor, not a place past the unread page — and goes on.
        assert reads == [0, 2, 2, 4]
        assert resumed["errors"] == 0
        assert "incomplete" not in resumed
        assert await db.repos.dm_messages.count("+111") == 5
    finally:
        await db.close()


async def test_backfill_progress_line_counts_the_dialogs_own_new_messages(tmp_path, monkeypatch, capsys):
    """#2058: the dialog line counted the whole run under the name «всего в архиве»
    — next to a refused dialog it read «всего в архиве 0» above «total incoming=15
    outgoing=5». It counts what this run added in this dialog; the lines sum to
    the summary's archived_now."""
    db = await _make_db(tmp_path)
    try:
        client = _FakeRawClient()
        stub = _stub_history_since({
            42: [_FakeMessage(10), _FakeMessage(11)],
            43: [_FakeMessage(20), _FakeMessage(21), _FakeMessage(22)],
        })
        monkeypatch.setattr(dm_archive, "read_dialog_history_since", stub)
        pool = _FakePool(client, _FakeSnapshot([_dialog(42), _dialog(43)]))

        await backfill_account(pool, db, "+111")

        out = capsys.readouterr().out
        assert "chat 42 (ЧАТ): страниц 1, новых сообщений 2" in out
        assert "chat 43 (ЧАТ): страниц 1, новых сообщений 3" in out
        assert "всего в архиве" not in out
    finally:
        await db.close()


class _ScriptedGate(TelegramRateLimitGate):
    """Гейт с заданными ответами проб: сервис гардится isinstance-ом (как в
    backends), поэтому подменяется сам `try_acquire`. `answers` — сколько ждать
    на каждой следующей пробе (последняя повторяется); без аргументов всегда
    отказывает."""

    def __init__(self, *answers: float):
        super().__init__(time_func=lambda: 0.0)
        self.answers = answers or (0.01,)
        self.calls = 0

    def try_acquire(self, phone: str, category: str, **kwargs) -> float:
        answer = self.answers[min(self.calls, len(self.answers) - 1)]
        self.calls += 1
        return answer


async def test_backfill_gate_saturation_stops_before_reading(tmp_path, monkeypatch):
    """Насыщенный гейт закрывает прогон до чтения истории; курсор не тронут.
    Срок повтора — последняя проба гейта: этот отказ местного лимита идёт без
    исключения, мимо describe_rpc_failure (#2058)."""
    db = await _make_db(tmp_path)
    try:
        client = _FakeRawClient()
        stub = _stub_history_since({42: [_FakeMessage(10)]})
        monkeypatch.setattr(dm_archive, "read_dialog_history_since", stub)
        pool = _FakePool(client, _FakeSnapshot([_dialog(42)]))
        gate = _ScriptedGate(0.01, 7.0)  # первая проба — подождать, вторая — срок
        pool._rate_limit_gate = gate

        stats = await backfill_account(pool, db, "+111", progress=False)

        assert stats["archived"] == 0
        assert stats["incomplete"] is True  # CLI не напечатает «готово»
        assert gate.calls == 2  # выждал ожидание, второй отказ — стоп
        assert client.history_calls == []
        assert stats["failed"] == [
            "dm_archive: +111 chat 42 (ЧАТ): the history gate is saturated — stopped here, "
            "this and the later dialogs were not read; retry in 7s"
        ]
    finally:
        await db.close()


@pytest.mark.parametrize(
    ("answers", "probes", "chat_id"),
    [((0.01, 0.0), 2, 42), ((0.0,), 1, 43)],
    ids=["freed-on-the-retry", "taken-at-once"],
)
async def test_backfill_a_gate_that_frees_reads_the_dialog_to_its_end(
    tmp_path, monkeypatch, answers, probes, chat_id
):
    """Здоровый путь слота на настоящем гейте (#2058, ревью): любое ненулевое
    от слота останавливает прогон, поэтому «слот взят» — 0.0 — на обеих пробах.
    Гейт отказал один раз и взял на второй: прогон ждёт и читает диалог до
    конца, две пробы; взял на первой — одна проба. Без incomplete и failed."""
    db = await _make_db(tmp_path)
    try:
        client = _FakeRawClient()
        stub = _stub_history_since({chat_id: [_FakeMessage(10)]})
        monkeypatch.setattr(dm_archive, "read_dialog_history_since", stub)
        pool = _FakePool(client, _FakeSnapshot([_dialog(chat_id)]))
        gate = _ScriptedGate(*answers)
        pool._rate_limit_gate = gate

        stats = await backfill_account(pool, db, "+111", progress=False)

        assert stats == {"dialogs": 1, "archived": 1, "errors": 0}
        assert gate.calls == probes
        assert [call["chat_id"] for call in client.history_calls] == [chat_id]
    finally:
        await db.close()


async def test_backfill_chat_ids_filter(tmp_path, monkeypatch):
    """chat_ids сужает прогон до указанных диалогов."""
    db = await _make_db(tmp_path)
    try:
        client = _FakeRawClient()
        stub = _stub_history_since({42: [_FakeMessage(10)], 43: [_FakeMessage(20)]})
        monkeypatch.setattr(dm_archive, "read_dialog_history_since", stub)
        pool = _FakePool(client, _FakeSnapshot([_dialog(42), _dialog(43)]))

        stats = await backfill_account(pool, db, "+111", chat_ids={43}, progress=False)

        assert stats["dialogs"] == 1
        assert [call["chat_id"] for call in client.history_calls] == [43]
    finally:
        await db.close()


# A requested id that is not a personal dialog (#2162): one line per kind — an
# id the account's dialog list does not hold, and one it holds as something
# else. The snapshot rows carry bare positive ids, the way the dialog sweep
# writes them (`entity.id`); a channel or a group may be asked for in its marked
# form too, and is then named by its type, not reported absent.
_CHANNEL, _GROUP = 1234567890, 88
_ABSENT = (
    "the id is not in the account's dialog list (a typo, another account's dialog or a deleted dialog)"
)
_LISTED_AS = "it is in the account's dialog list as a"
_NOT_PERSONAL = (
    pytest.param(777, _ABSENT, id="absent"),
    pytest.param(_CHANNEL, f"{_LISTED_AS} channel", id="channel-bare"),
    pytest.param(marked_channel_id(_CHANNEL), f"{_LISTED_AS} channel", id="channel-marked"),
    pytest.param(_GROUP, f"{_LISTED_AS} group", id="group-bare"),
    pytest.param(-_GROUP, f"{_LISTED_AS} group", id="group-marked"),
)


@pytest.mark.parametrize(("requested", "where"), _NOT_PERSONAL)
async def test_backfill_refuses_a_requested_id_that_is_not_a_personal_dialog(
    tmp_path, monkeypatch, requested, where
):
    """#2162: `chat_ids` naming an id that is not a personal dialog of the account —
    a channel or a group it is in, an id its dialog list does not hold — narrowed
    the run to nothing and answered `dialogs=0`, a complete run. It is an invalid
    request: refused on the fresh snapshot, before any history is read, and the
    line says which of the two it is."""
    db = await _make_db(tmp_path)
    try:
        client = _FakeRawClient()
        stub = _stub_history_since({42: [_FakeMessage(10)]})
        monkeypatch.setattr(dm_archive, "read_dialog_history_since", stub)
        pool = _FakePool(
            client,
            _FakeSnapshot([_dialog(42), _dialog(_CHANNEL, "channel", "КАНАЛ"), _dialog(_GROUP, "group", "ГРУППА")]),
        )

        with pytest.raises(dm_archive.NotPersonalDialogError) as excinfo:
            await backfill_account(pool, db, "+111", chat_ids={requested}, progress=False)

        assert str(excinfo.value) == f"{requested} — not a personal dialog of +111: {where}"
        assert client.history_calls == []
        assert await db.repos.dm_messages.count("+111") == 0
    finally:
        await db.close()


async def test_backfill_reads_the_negative_spelling_of_a_personal_dialog(tmp_path, monkeypatch):
    """#2162: the request check and the narrowing compare the same bare ids, so an
    id that passes the check is read. `-42` is the plain negative spelling of
    dialog 42 under the pool's `bare_channel_id` rule, the one the other id
    options go by. Normalizing the check alone would let it pass and narrow the
    run to nothing — the empty success again."""
    db = await _make_db(tmp_path)
    try:
        client = _FakeRawClient()
        stub = _stub_history_since({42: [_FakeMessage(10)]})
        monkeypatch.setattr(dm_archive, "read_dialog_history_since", stub)
        pool = _FakePool(client, _FakeSnapshot([_dialog(42)]))

        stats = await backfill_account(pool, db, "+111", chat_ids={-42}, progress=False)

        assert stats == {"dialogs": 1, "archived": 1, "errors": 0}
        assert [call["chat_id"] for call in client.history_calls] == [42]
    finally:
        await db.close()


async def test_backfill_refuses_a_requested_set_before_reading_any_of_it(tmp_path, monkeypatch):
    """#2162: a foreign id among valid ones refuses the whole request before any
    history is read — the valid one is not read either. The request is what was
    wrong; the caller sends it again without the foreign id."""
    db = await _make_db(tmp_path)
    try:
        client = _FakeRawClient()
        stub = _stub_history_since({42: [_FakeMessage(10)]})
        monkeypatch.setattr(dm_archive, "read_dialog_history_since", stub)
        pool = _FakePool(client, _FakeSnapshot([_dialog(42)]))

        with pytest.raises(dm_archive.NotPersonalDialogError) as excinfo:
            await backfill_account(pool, db, "+111", chat_ids={42, 777}, progress=False)

        # The foreign id is named, not the valid one.
        assert str(excinfo.value) == f"777 — not a personal dialog of +111: {_ABSENT}"
        assert client.history_calls == []
        assert await db.repos.dm_messages.count("+111") == 0
    finally:
        await db.close()


@pytest.mark.parametrize("channel_type", ["dm", "bot", "saved"])
async def test_backfill_reads_a_requested_dialog_of_every_personal_type(tmp_path, monkeypatch, channel_type):
    """#2162: the refusal draws the line at the personal types — a person, a bot
    and Saved Messages asked for by id are all read."""
    db = await _make_db(tmp_path)
    try:
        client = _FakeRawClient()
        stub = _stub_history_since({42: [_FakeMessage(10)]})
        monkeypatch.setattr(dm_archive, "read_dialog_history_since", stub)
        pool = _FakePool(client, _FakeSnapshot([_dialog(42, channel_type)]))

        stats = await backfill_account(pool, db, "+111", chat_ids={42}, progress=False)

        assert stats == {"dialogs": 1, "archived": 1, "errors": 0}
        assert [call["chat_id"] for call in client.history_calls] == [42]
    finally:
        await db.close()


async def test_backfill_snapshot_failure_stops_before_reading(tmp_path, monkeypatch):
    """Нетранзиентный флуд/лимит на свежем снимке — стоп с incomplete,
    ни одного чтения истории («следующий чат» снова триггерил бы листинг,
    паттерн бана #1330).
    """
    db = await _make_db(tmp_path)
    try:
        for error, reason in (
            (HandledFloodWaitError(_flood_info(seconds=50000)), "Telegram FloodWait; retry in 50000s"),
            (TelegramRateLimitedError("+111", "dialogs_page", 5.0), "refused by the local flood guard; retry in 5s"),
        ):
            client = _FakeRawClient()
            monkeypatch.setattr(
                dm_archive, "read_dialog_history_since", _stub_history_since({42: [_FakeMessage(10)]})
            )
            pool = _FakePool(client, snapshot_error=error)

            stats = await backfill_account(pool, db, "+111", progress=False)

            # A limit on the snapshot is the first case of #2058: the run said
            # "not finished" and still answered success. The reason is returned.
            assert stats["incomplete"] is True
            assert (stats["dialogs"], stats["archived"], stats["errors"]) == (0, 0, 0)
            assert len(stats["failed"]) == 1
            assert stats["failed"][0].startswith(
                f"dm_archive: +111: the fresh dialog snapshot was not taken: {reason}"
            )
            assert client.history_calls == []
            assert await db.repos.dm_messages.count("+111") == 0
    finally:
        await db.close()


async def test_backfill_snapshot_tl_type_error_stops_before_reading(tmp_path, monkeypatch):
    """TL-конструктор вне схемы telethon при листинге диалогов — честный стоп
    с incomplete (как flood-путь), а не сырой traceback мимо CLI-подсказки:
    с пустым кэшем механизм деградации пула ре-райзит, не глотает.
    """
    db = await _make_db(tmp_path)
    try:
        client = _FakeRawClient()
        monkeypatch.setattr(
            dm_archive, "read_dialog_history_since", _stub_history_since({42: [_FakeMessage(10)]})
        )
        pool = _FakePool(client, snapshot_error=TypeNotFoundError(31774388, b"\x88Cw1+@\t"))

        stats = await backfill_account(pool, db, "+111", progress=False)

        assert stats == {"dialogs": 0, "archived": 0, "errors": 0, "incomplete": True, "failed": [
            "dm_archive: +111: the fresh dialog snapshot was not taken: "
            "unknown Telegram TL type, waiting for Telethon update (constructor 0x01e4d6b4)"
        ]}
        assert client.history_calls == []
    finally:
        await db.close()


async def test_backfill_partial_snapshot_stops_before_reading(tmp_path, monkeypatch):
    """Неполный снимок — стоп: чтение по нему промолчало бы о ненакрытых чатах."""
    db = await _make_db(tmp_path)
    try:
        client = _FakeRawClient()
        monkeypatch.setattr(
            dm_archive, "read_dialog_history_since", _stub_history_since({42: [_FakeMessage(10)]})
        )
        pool = _FakePool(client, _FakeSnapshot([_dialog(42)], partial=True))

        stats = await backfill_account(pool, db, "+111", progress=False)

        assert stats == {"dialogs": 0, "archived": 0, "errors": 0, "incomplete": True, "failed": [
            "dm_archive: +111: the fresh dialog snapshot is partial: no history was read"
        ]}
        assert client.history_calls == []
    finally:
        await db.close()


async def test_backfill_requires_connected_client(tmp_path):
    db = await _make_db(tmp_path)
    try:
        try:
            await backfill_account(_FakePool(None), db, "+111", progress=False)
        except RuntimeError as exc:
            assert "нет подключенного клиента" in str(exc)
        else:
            raise AssertionError("ожидали RuntimeError без клиента")
    finally:
        await db.close()
