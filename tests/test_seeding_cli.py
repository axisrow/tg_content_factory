"""CLI-тесты посевных диалогов: композер (#1756: stats/validate/черновики) и
публикатор (#1757: approve/schedule/cancel/status).

Оба работают на реальной SQLite (cli_db) с засеянными сообщениями; жизненный
цикл статусов #1755 тестируется в репозиторных тестах, механика SEED_DUE-рана
— в test_seeding_publisher.py. Живой LLM и живые аккаунты не участвуют:
сценарий — фикстура-файл, отправка — за пределами этих тестов.
"""

from __future__ import annotations

import asyncio
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import AsyncMock

import pytest
import typer

from tg_agent.cli.commands import seeding as seeding_cli
from tg_agent.config import AppConfig
from tg_agent.models import (
    Account,
    Channel,
    Message,
    SeedingMessage,
    SeedingMessageStatus,
    SeedingThread,
    SeedingThreadStatus,
)
from tg_agent.services.seeding_publisher import SeedingPublisherService

CHAT_ID = -100999


def _future_start(minutes: int = 5) -> datetime:
    """Будущий старт посева внутри окна ``--start-at`` (#2368): старт в прошлом ``validate``/``add``
    отвергают, а past-рельс публикатора отклоняет просроченные планы."""
    return datetime.now(timezone.utc) + timedelta(minutes=minutes)


def _reopen(db):
    """Переоткрыть закрытый fixture-инстанс для инспекции (паттерн handoff-тестов)."""
    if db._connection.db is None:
        asyncio.run(db.initialize())


def _seed_chat(db) -> datetime:
    """Чат с широким распределением пауз (5..240 мин) в окне сбора; вернуть базу.

    get_recent_for_channels делает INNER JOIN на channels — строка канала нужна.
    """
    base = datetime.now(timezone.utc).replace(tzinfo=None, second=0, microsecond=0) - timedelta(hours=6)
    _reopen(db)
    asyncio.run(
        db.repos.channels.add_channel(
            Channel(channel_id=CHAT_ID, title="Тестовый чат", channel_type="supergroup")
        )
    )
    for i, minute in enumerate((0, 5, 11, 58, 240)):
        msg = Message(
            channel_id=CHAT_ID,
            message_id=i + 1,
            date=base + timedelta(minutes=minute),
            text=f"тестовое сообщение номер {i + 1}",
            sender_id=(i % 2) + 1,
            sender_name="Аня" if i % 2 == 0 else "Борис",
        )
        asyncio.run(db.repos.messages.insert_message(msg))
    return base


def _run_impl(coro_factory, cli_db, capsys):
    """Запустить impl на cli_db; на успехе вернуть (результат, вывод).

    typer.Exit НЕ перехватывается — вывод тогда читает сам тест
    (readouterr внутри хелпера не успевает поглотить capture).
    """
    _reopen(cli_db)
    config = AppConfig()

    async def fake_init_db(_):
        return config, cli_db

    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(seeding_cli.runtime, "init_db", fake_init_db)
        result = seeding_cli.run_async(coro_factory())
    return result, capsys.readouterr().out


#: Два аккаунта проекта в этом файле — персоны по умолчанию назначены им.
PROJECT_PHONES = ("+79990000001", "+79990000002")


def _add_accounts(db, *phones: str, active: bool = True) -> None:
    """Строки ``accounts``: их подключает пул и ими воркер отправляет реплики (#2339)."""
    _reopen(db)
    for phone in phones:
        asyncio.run(
            db.repos.accounts.add_account(
                Account(phone=phone, session_string="synthetic-session", is_active=active)
            )
        )


def _make_thread(db, *, personas: dict[str, str] | None = None, chat_id: int = CHAT_ID) -> int:
    _add_accounts(db, *PROJECT_PHONES)
    return asyncio.run(
        db.repos.seeding.create_thread(
            SeedingThread(
                chat_channel_id=chat_id,
                personas=personas or {"Аня": "+79990000001", "Борис": "+79990000002"},
            )
        )
    )


def _write_json(tmp_path: Path, name: str, payload) -> str:
    path = tmp_path / name
    path.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")
    return str(path)


def _personas_file(tmp_path: Path) -> str:
    return _write_json(
        tmp_path,
        "personas.json",
        [
            {"name": "Аня", "account_phone": "+79990000001"},
            {"name": "Борис", "account_phone": "+79990000002"},
        ],
    )


def _scenario_dict(chat_id: int = CHAT_ID, delays: list[int] | None = None) -> dict:
    delays = delays or [400, 600]
    return {
        "chat_channel_id": chat_id,
        "personas": [
            {"name": "Аня", "account_phone": "+79990000001"},
            {"name": "Борис", "account_phone": "+79990000002"},
        ],
        "messages": [
            {"position": 1, "persona": "Аня", "text": "первая реплика", "delay_seconds": delays[0]},
            {
                "position": 2,
                "persona": "Борис",
                "text": "вторая реплика длиннее",
                "delay_seconds": delays[1],
                "reply_to_position": 1,
            },
        ],
    }


def _scenario_file(tmp_path: Path, **kwargs) -> str:
    return _write_json(tmp_path, "scenario.json", _scenario_dict(**kwargs))


def _seed_round_clock_chat(db) -> datetime:
    """Чат с активностью в каждом UTC-часе (по 3 сообщения с паузами 5/6 мин):
    quiet_hours=[] и p10 пауз ~300s — тихий рельс не мешает schedule-тестам,
    а валидация композера на add пропускает задержки сценария 400/600s. Профиль всех
    записей черновиков (#2368): старт посева теперь будущий, а у ``_seed_chat`` активны
    только часы в прошлом."""
    _reopen(db)
    base = datetime.now(timezone.utc).replace(tzinfo=None, minute=0, second=0, microsecond=0) - timedelta(hours=48)
    asyncio.run(
        db.repos.channels.add_channel(
            Channel(channel_id=CHAT_ID, title="Круглосуточный чат", channel_type="supergroup")
        )
    )
    message_id = 1
    for i in range(24):
        for minute in (0, 5, 11):
            msg = Message(
                channel_id=CHAT_ID,
                message_id=message_id,
                date=base + timedelta(hours=i, minutes=minute),
                text=f"сообщение номер {message_id} в час {i}",
                sender_id=(message_id % 2) + 1,
                sender_name="Аня" if message_id % 2 else "Борис",
            )
            asyncio.run(db.repos.messages.insert_message(msg))
            message_id += 1
    return base


# --------------------------------------------------------------------------- #
# stats / validate
# --------------------------------------------------------------------------- #


def test_stats_impl_returns_profile(cli_db, capsys):
    _seed_chat(cli_db)

    stats, _ = _run_impl(lambda: seeding_cli.stats_impl("cfg", chat=CHAT_ID, days=14), cli_db, capsys)

    assert stats.message_count == 5
    assert stats.chat_channel_id == CHAT_ID
    assert stats.sender_count == 2
    # p10 пауз 300/360/2820/10920 = 318 → машинный пол не активен
    assert stats.min_gap_seconds == 318
    assert stats.max_gap_seconds == 10920


def test_stats_command_prints_json(cli_db, capsys):
    _seed_chat(cli_db)

    _, out = _run_impl(lambda: seeding_cli.stats_impl("cfg", chat=CHAT_ID, days=14), cli_db, capsys)
    stats = json.loads(out)
    assert stats["message_count"] == 5
    assert stats["gaps_seconds"]["max"] > 0
    assert isinstance(stats["quiet_hours"], list)


# --------------------------------------------------------------------------- #
# samples (#1793) + id чата в любой форме
# --------------------------------------------------------------------------- #

BARE_CHAT_ID = 1234567890
MARKED_CHAT_ID = -1001234567890


def _seed_conversation(db) -> None:
    """Чат под голым id (как пишет коллектор): разговор трёх + поздний обмен двоих."""
    base = datetime.now(timezone.utc).replace(tzinfo=None, second=0, microsecond=0) - timedelta(hours=5)
    _reopen(db)
    asyncio.run(
        db.repos.channels.add_channel(
            Channel(channel_id=BARE_CHAT_ID, title="Живой чат", channel_type="supergroup")
        )
    )
    rows = [
        (0, "Аня", "кто-нибудь пробовал агента в песочнице?", None),
        (70, "Боря", "я в докере гоняю", None),
        (130, "Вика", "а я на основной машине, живу опасно", None),
        (200, "Боря", None, "photo"),
        (260, "Аня", "ну это смело\nочень смело", None),
        (330, "Вика", "раз в год и палка стреляет", None),
        (400, "Боря", "вово", None),
        (7200, "Аня", "кстати", None),
        (7260, "Боря", "ага", None),
    ]
    for i, (second, sender, text, media) in enumerate(rows):
        asyncio.run(
            db.repos.messages.insert_message(
                Message(
                    channel_id=BARE_CHAT_ID,
                    message_id=i + 1,
                    date=base + timedelta(seconds=second),
                    text=text,
                    media_type=media,
                    sender_id=100 + i,
                    sender_name=sender,
                    sender_kind="user",
                    message_kind="regular",
                )
            )
        )


def test_samples_text_with_marked_id_finds_bare_stored_chat(cli_db, capsys):
    _seed_conversation(cli_db)

    samples, out = _run_impl(
        lambda: seeding_cli.samples_impl("cfg", chat=MARKED_CHAT_ID, days=1), cli_db, capsys
    )

    assert samples.qualifying_windows == 1
    assert samples.windows[0].speakers == ["Аня", "Боря", "Вика"]
    assert "=== window 1/1" in out
    assert "Боря: [photo]" in out
    assert "ну это смело" in out and "очень смело" in out
    assert "=== voices" in out
    assert "--- Боря (3 messages) ---" in out


def test_samples_json_output(cli_db, capsys):
    _seed_conversation(cli_db)

    _, out = _run_impl(
        lambda: seeding_cli.samples_impl(
            "cfg",
            chat=MARKED_CHAT_ID,
            days=1,
            per_sender=1,
            output_format=seeding_cli.SamplesFormat.json,
        ),
        cli_db,
        capsys,
    )

    payload = json.loads(out)
    assert payload["chat_channel_id"] == MARKED_CHAT_ID
    assert payload["window_gap_seconds"] == 600
    window = payload["windows"][0]
    assert window["message_count"] == 7
    assert window["messages"][0]["gap_seconds"] is None
    assert window["messages"][1]["gap_seconds"] == 70
    # Аня и Боря — по 3 текста (фото Бори не текст): равенство разрешается по имени.
    assert payload["voices"][:2] == [
        {"sender": "Аня", "message_count": 3, "samples": ["кстати"]},
        {"sender": "Боря", "message_count": 3, "samples": ["ага"]},
    ]


def test_samples_registered_empty_chat_keeps_windows_hint(cli_db, capsys):
    """Чат зарегистрирован, но сообщений нет — прежняя подсказка (widen/backfill)."""
    _reopen(cli_db)
    asyncio.run(
        cli_db.repos.channels.add_channel(
            Channel(channel_id=BARE_CHAT_ID, title="Пустой чат", channel_type="supergroup")
        )
    )

    samples, out = _run_impl(
        lambda: seeding_cli.samples_impl("cfg", chat=MARKED_CHAT_ID, days=1), cli_db, capsys
    )

    assert samples.windows == [] and samples.voices == []
    assert "No conversation windows matched" in out


def test_stats_with_marked_id_finds_bare_stored_chat(cli_db, capsys):
    """Регрессия: ``-100<bare>`` молча давал нулевой профиль (хранилище — голый id)."""
    _seed_conversation(cli_db)

    stats, _ = _run_impl(
        lambda: seeding_cli.stats_impl("cfg", chat=MARKED_CHAT_ID, days=1), cli_db, capsys
    )

    assert stats.message_count == 8
    assert stats.sender_count == 3


def test_validate_impl_valid_scenario(cli_db, capsys, tmp_path):
    _seed_chat(cli_db)
    path = _scenario_file(tmp_path, delays=[400, 600])

    violations, _ = _run_impl(
        lambda: seeding_cli.validate_impl("cfg", scenario_path=path, chat=CHAT_ID, days=14, start_at=None),
        cli_db,
        capsys,
    )
    assert violations == []


def test_validate_impl_lists_foreign_words_from_full_history(cli_db, capsys, tmp_path):
    """Слова, которых в чате не было, — подсказка с кодом 0; словарь — вся история, не --days."""
    base = _seed_chat(cli_db)
    old = Message(
        channel_id=CHAT_ID,
        message_id=99,
        date=base - timedelta(days=30),
        text="реплика старая",
        sender_id=3,
        sender_name="Вика",
    )
    asyncio.run(cli_db.repos.messages.insert_message(old))
    path = _scenario_file(tmp_path, delays=[400, 600])

    violations, out = _run_impl(
        lambda: seeding_cli.validate_impl("cfg", scenario_path=path, chat=CHAT_ID, days=14, start_at=None),
        cli_db,
        capsys,
    )

    assert violations == []
    assert "Scenario OK." in out
    assert "Слова, которых в чате не было" in out
    assert "  #1: первая\n" in out
    assert "  #2: вторая, длиннее\n" in out


def test_validate_impl_invalid_scenario(cli_db, capsys, tmp_path):
    _seed_chat(cli_db)
    path = _scenario_file(tmp_path, delays=[2, 300])

    with pytest.raises(typer.Exit):
        _run_impl(
            lambda: seeding_cli.validate_impl("cfg", scenario_path=path, chat=CHAT_ID, days=14, start_at=None),
            cli_db,
            capsys,
        )
    out = capsys.readouterr().err
    assert "Scenario INVALID" in out
    assert "машинно" in out


def test_validate_impl_chat_mismatch(cli_db, capsys, tmp_path):
    """Сценарий для другого чата не валидируется молча по чужому профилю (ревью #1763)."""
    _seed_chat(cli_db)
    path = _scenario_file(tmp_path, chat_id=-100888)

    with pytest.raises(typer.Exit):
        _run_impl(
            lambda: seeding_cli.validate_impl("cfg", scenario_path=path, chat=CHAT_ID, days=14, start_at=None),
            cli_db,
            capsys,
        )
    err = capsys.readouterr().err
    assert "не совпадает с --chat" in err


def test_validate_impl_marked_chat_matches_a_bare_scenario(cli_db, capsys, tmp_path):
    """#2358: сценарий с голым id валидируется и с ``--chat -100<bare>`` — та же
    форма, что принимают остальные seeding-чтения; сравнение шло по сырым id."""
    bare_chat = 1001900193
    _reopen(cli_db)
    asyncio.run(
        cli_db.repos.channels.add_channel(
            Channel(channel_id=bare_chat, title="Голый чат", channel_type="supergroup")
        )
    )
    base = datetime.now(timezone.utc).replace(tzinfo=None, second=0, microsecond=0) - timedelta(hours=6)
    for i, minute in enumerate((0, 5, 11, 58, 240)):
        asyncio.run(
            cli_db.repos.messages.insert_message(
                Message(
                    channel_id=bare_chat,
                    message_id=i + 1,
                    date=base + timedelta(minutes=minute),
                    text=f"тестовое сообщение номер {i + 1}",
                    sender_id=(i % 2) + 1,
                    sender_name="Аня" if i % 2 == 0 else "Борис",
                )
            )
        )
    path = _scenario_file(tmp_path, chat_id=bare_chat, delays=[400, 600])

    violations, out = _run_impl(
        lambda: seeding_cli.validate_impl(
            "cfg", scenario_path=path, chat=-1001001900193, days=14, start_at=None
        ),
        cli_db,
        capsys,
    )
    assert violations == []
    assert "Scenario OK." in out


def test_validate_impl_schema_error_exits(cli_db, capsys, tmp_path):
    _seed_chat(cli_db)
    path = _write_json(tmp_path, "scenario.json", {"chat_channel_id": CHAT_ID, "personas": [], "messages": 5})

    with pytest.raises(typer.Exit):
        _run_impl(
            lambda: seeding_cli.validate_impl("cfg", scenario_path=path, chat=CHAT_ID, days=14, start_at=None),
            cli_db,
            capsys,
        )
    assert "Схема" in capsys.readouterr().err


def test_validate_impl_missing_file(cli_db, capsys, tmp_path):
    _seed_chat(cli_db)

    with pytest.raises(typer.Exit):
        _run_impl(
            lambda: seeding_cli.validate_impl(
                "cfg", scenario_path=str(tmp_path / "nope.json"), chat=CHAT_ID, days=14, start_at=None
            ),
            cli_db,
            capsys,
        )
    assert "не найден" in capsys.readouterr().err


# --------------------------------------------------------------------------- #
# thread-create / add — запись черновиков (#1755 storage)
# --------------------------------------------------------------------------- #


def test_thread_create_impl_writes_draft_thread(cli_db, capsys, tmp_path):
    _add_accounts(cli_db, *PROJECT_PHONES)
    personas_path = _personas_file(tmp_path)

    thread_id, out = _run_impl(
        lambda: seeding_cli.thread_create_impl("cfg", chat=CHAT_ID, personas_path=personas_path, ref="run-42"),
        cli_db,
        capsys,
    )

    assert f"#{thread_id}" in out
    _reopen(cli_db)
    thread = asyncio.run(cli_db.repos.seeding.get_thread(thread_id))
    assert thread.status is SeedingThreadStatus.DRAFT
    assert thread.chat_channel_id == CHAT_ID
    assert thread.personas == {"Аня": "+79990000001", "Борис": "+79990000002"}
    assert thread.composer_run_ref == "run-42"


def test_thread_create_personas_schema_error(cli_db, capsys, tmp_path):
    path = _write_json(tmp_path, "personas.json", [{"name": "Аня"}])  # нет account_phone
    _seed_chat(cli_db)

    with pytest.raises(typer.Exit):
        _run_impl(
            lambda: seeding_cli.thread_create_impl("cfg", chat=CHAT_ID, personas_path=path, ref=None),
            cli_db,
            capsys,
        )
    assert "Схема" in capsys.readouterr().err


def test_thread_create_personas_duplicate_phone(cli_db, capsys, tmp_path):
    path = _write_json(
        tmp_path,
        "personas.json",
        [
            {"name": "Аня", "account_phone": "+79990000001"},
            {"name": "Борис", "account_phone": "+79990000001"},
        ],
    )
    _seed_chat(cli_db)

    with pytest.raises(typer.Exit):
        _run_impl(
            lambda: seeding_cli.thread_create_impl("cfg", chat=CHAT_ID, personas_path=path, ref=None),
            cli_db,
            capsys,
        )
    assert "нескольким персонам" in capsys.readouterr().err


def _add(cli_db, tmp_path, thread_id, capsys, start=None, **kwargs):
    """Записать сценарий через ``add_impl``; старт по умолчанию — будущий, внутри окна (#2368)."""
    path = _scenario_file(tmp_path, **kwargs)
    return _run_impl(
        lambda: seeding_cli.add_impl(
            "cfg",
            scenario_path=path,
            thread_id=thread_id,
            days=14,
            start_at=start if start is not None else _future_start(),
        ),
        cli_db,
        capsys,
    )


def test_add_impl_writes_draft_rows(cli_db, capsys, tmp_path):
    _seed_round_clock_chat(cli_db)
    thread_id = _make_thread(cli_db)
    start = _future_start()

    ids, out = _add(cli_db, tmp_path, thread_id, capsys, start)

    assert len(ids) == 2
    assert "status=draft" in out
    _reopen(cli_db)
    rows = asyncio.run(cli_db.repos.seeding.list_messages_for_thread(thread_id))
    assert [r.position for r in rows] == [1, 2]
    assert all(r.status is not None and r.status.value == "draft" for r in rows)
    assert [r.account_phone for r in rows] == ["+79990000001", "+79990000002"]
    assert rows[0].planned_at == start + timedelta(seconds=400)
    assert rows[1].planned_at == start + timedelta(seconds=1000)
    assert rows[1].reply_to_position == 1


def test_add_impl_rejects_invalid_scenario_before_write(cli_db, capsys, tmp_path):
    _seed_round_clock_chat(cli_db)
    thread_id = _make_thread(cli_db)

    with pytest.raises(typer.Exit):
        _add(cli_db, tmp_path, thread_id, capsys, delays=[2, 300])

    out = capsys.readouterr().err
    assert "Scenario INVALID" in out
    _reopen(cli_db)
    assert asyncio.run(cli_db.repos.seeding.list_messages_for_thread(thread_id)) == []


def test_add_impl_unknown_thread(cli_db, capsys, tmp_path):
    _seed_round_clock_chat(cli_db)

    with pytest.raises(typer.Exit):
        _add(cli_db, tmp_path, 999, capsys)
    assert "не найден" in capsys.readouterr().err


def test_add_impl_chat_mismatch(cli_db, capsys, tmp_path):
    _seed_round_clock_chat(cli_db)
    thread_id = _make_thread(cli_db, chat_id=-100888)

    with pytest.raises(typer.Exit):
        _add(cli_db, tmp_path, thread_id, capsys)
    assert "не совпадает" in capsys.readouterr().err


def test_add_impl_personas_mismatch(cli_db, capsys, tmp_path):
    _seed_round_clock_chat(cli_db)
    thread_id = _make_thread(cli_db, personas={"Аня": "+79990000001"})

    with pytest.raises(typer.Exit):
        _add(cli_db, tmp_path, thread_id, capsys)
    assert "не совпадают с тредом" in capsys.readouterr().err


def test_add_impl_refuses_non_draft_thread(cli_db, capsys, tmp_path):
    _seed_round_clock_chat(cli_db)
    thread_id = _make_thread(cli_db)
    _reopen(cli_db)
    assert asyncio.run(cli_db.repos.seeding.set_thread_status(thread_id, SeedingThreadStatus.SCHEDULED))

    with pytest.raises(typer.Exit):
        _add(cli_db, tmp_path, thread_id, capsys)
    assert "только в draft" in capsys.readouterr().err


def test_add_impl_duplicate_positions_rejected(cli_db, capsys, tmp_path):
    _seed_round_clock_chat(cli_db)
    thread_id = _make_thread(cli_db)
    _add(cli_db, tmp_path, thread_id, capsys)
    capsys.readouterr()

    with pytest.raises(typer.Exit):
        _add(cli_db, tmp_path, thread_id, capsys)
    assert "позициях" in capsys.readouterr().err


# --------------------------------------------------------------------------- #
# Окно --start-at (#2368): validate и add отвергают старт вне окна — до чтения профиля и до записи
# --------------------------------------------------------------------------- #

#: Старты шагов вопроса: оба отвечали «Scenario OK.» с exit 0.
_ISSUE_STARTS = ("2020-01-01T01:30:00+00:00", "2099-01-01T01:30:00+00:00")


def _refused(coro_factory, cli_db, capsys) -> str:
    """Команда отказала: exit 1, на stdout пусто; вернуть stderr."""
    with pytest.raises(typer.Exit) as excinfo:
        _run_impl(coro_factory, cli_db, capsys)
    assert excinfo.value.exit_code == 1
    captured = capsys.readouterr()
    assert captured.out == ""
    return captured.err


def _assert_window_refusal(err: str, start: datetime) -> None:
    """Отказ окна называет старт и оба края: 5 мин назад, 30 дней вперёд."""
    assert f"--start-at {start:%Y-%m-%d %H:%M} UTC" in err
    assert "5 мин" in err and "30 дней" in err
    assert "Scenario" not in err  # не вердикт сценария — отказ самой опции


def _validate_at(path: str, start: datetime):
    return lambda: seeding_cli.validate_impl(
        "cfg", scenario_path=path, chat=CHAT_ID, days=14, start_at=start
    )


def _add_at(path: str, thread_id: int, start: datetime):
    return lambda: seeding_cli.add_impl(
        "cfg", scenario_path=path, thread_id=thread_id, days=14, start_at=start
    )


@pytest.mark.parametrize("value", _ISSUE_STARTS)
def test_validate_refuses_a_start_at_outside_the_window(cli_db, capsys, tmp_path, value):
    """Шаги вопроса (#2368): ``validate --start-at`` в 2020 и в 2099 отвечал «Scenario OK.» с
    exit 0 — теперь отказ: exit 1, на stdout ничего, причина называет оба края окна."""
    _seed_round_clock_chat(cli_db)
    path = _scenario_file(tmp_path)
    start = seeding_cli._parse_start_at(value)

    err = _refused(_validate_at(path, start), cli_db, capsys)

    _assert_window_refusal(err, start)


@pytest.mark.parametrize("value", _ISSUE_STARTS)
def test_add_refuses_a_start_at_outside_the_window_before_the_write(cli_db, capsys, tmp_path, value):
    """Та же причина на записи (#2368): такой черновик не прошёл бы past-рельс schedule — отказ
    до записи, реплик в треде нет."""
    _seed_round_clock_chat(cli_db)
    thread_id = _make_thread(cli_db)
    path = _scenario_file(tmp_path)
    start = seeding_cli._parse_start_at(value)

    err = _refused(_add_at(path, thread_id, start), cli_db, capsys)

    _assert_window_refusal(err, start)
    _reopen(cli_db)
    assert asyncio.run(cli_db.repos.seeding.list_messages_for_thread(thread_id)) == []


def _edge_starts() -> list[tuple[datetime, bool]]:
    """Четыре края окна (5 мин назад … 30 дней вперёд) с запасом в минуту и в час от хода теста;
    ровные границы пинят тесты сервиса."""
    now = datetime.now(timezone.utc)
    earliest, latest = now - timedelta(seconds=300), now + timedelta(days=30)
    return [
        (earliest + timedelta(minutes=1), True),
        (earliest - timedelta(minutes=1), False),
        (latest - timedelta(hours=1), True),
        (latest + timedelta(hours=1), False),
    ]


def test_start_at_window_edges_hold_for_validate_and_add(cli_db, capsys, tmp_path):
    """Внутри окна — как раньше (validate: «Scenario OK.», add: черновик записан); на минуту за
    past-допуском и на час за горизонтом — отказ обеих команд (#2368)."""
    _seed_round_clock_chat(cli_db)
    path = _scenario_file(tmp_path)

    for start, inside in _edge_starts():
        thread_id = _make_thread(cli_db)
        if not inside:
            _assert_window_refusal(_refused(_validate_at(path, start), cli_db, capsys), start)
            _assert_window_refusal(_refused(_add_at(path, thread_id, start), cli_db, capsys), start)
            _reopen(cli_db)
            assert asyncio.run(cli_db.repos.seeding.list_messages_for_thread(thread_id)) == []
            continue
        violations, out = _run_impl(_validate_at(path, start), cli_db, capsys)
        assert violations == [] and "Scenario OK." in out
        ids, out = _run_impl(_add_at(path, thread_id, start), cli_db, capsys)
        assert len(ids) == 2 and "status=draft" in out


def test_start_at_help_text_states_the_window():
    """Справка --start-at обеих команд называет окно (#2368) — по параметрам Click, не по
    Rich-раскладке справки."""
    seeding = typer.main.get_command(seeding_cli.seeding_app)

    for name in ("validate", "add"):
        option = next(p for p in seeding.commands[name].params if p.name == "start_at")
        assert "5 min" in option.help and "30 days" in option.help, name


def test_start_at_window_refusal_comes_before_the_scenario_load(cli_db, capsys, tmp_path):
    """Порядок «первая строка» не пинился существующими тестами: каждый из них читает
    существующий файл сценария. Файла нет — окно всё равно отвечает первым (#2368): проверка
    стоит до ``_load_scenario``, а отказ называет окно, а не «Файл не найден»."""
    _seed_round_clock_chat(cli_db)
    missing = str(tmp_path / "no-such-scenario.json")
    start = seeding_cli._parse_start_at("2020-01-01T01:30:00+00:00")

    _assert_window_refusal(_refused(_validate_at(missing, start), cli_db, capsys), start)
    _assert_window_refusal(_refused(_add_at(missing, 1, start), cli_db, capsys), start)


# --------------------------------------------------------------------------- #
# list / show
# --------------------------------------------------------------------------- #


def test_list_impl_prints_progress(cli_db, capsys, tmp_path):
    _seed_round_clock_chat(cli_db)
    thread_id = _make_thread(cli_db)
    _add(cli_db, tmp_path, thread_id, capsys)
    capsys.readouterr()

    _, out = _run_impl(lambda: seeding_cli.list_impl("cfg", status=None, limit=50), cli_db, capsys)
    assert str(thread_id) in out
    assert "0/2" in out


def test_list_impl_status_filter_before_limit(cli_db, capsys):
    """--status фильтрует в SQL ДО LIMIT: старые draft-треды не прячутся (ревью #1763)."""
    _seed_chat(cli_db)
    draft_thread = _make_thread(cli_db)
    scheduled_thread = _make_thread(cli_db)
    _reopen(cli_db)
    assert asyncio.run(
        cli_db.repos.seeding.set_thread_status(scheduled_thread, SeedingThreadStatus.SCHEDULED)
    )

    _, out = _run_impl(
        lambda: seeding_cli.list_impl("cfg", status="draft", limit=1), cli_db, capsys
    )
    assert str(draft_thread) in out
    assert str(scheduled_thread) not in out

    with pytest.raises(typer.Exit):
        _run_impl(
            lambda: seeding_cli.list_impl("cfg", status="bogus", limit=50), cli_db, capsys
        )
    assert "неизвестный статус" in capsys.readouterr().err


def test_list_impl_status_hint_names_the_failed_thread_status(cli_db, capsys):
    """Подсказка ``--status`` называет ``failed`` — терминальный статус треда, чьи реплики все
    упали (#2356)."""
    with pytest.raises(typer.Exit):
        _run_impl(
            lambda: seeding_cli.list_impl("cfg", status="bogus", limit=50), cli_db, capsys
        )
    assert "draft|scheduled|active|done|failed|cancelled" in capsys.readouterr().err


def test_list_impl_empty(cli_db, capsys):
    _seed_chat(cli_db)

    _, out = _run_impl(lambda: seeding_cli.list_impl("cfg", status=None, limit=50), cli_db, capsys)
    assert "No seeding threads." in out


def test_show_impl_prints_thread_and_messages(cli_db, capsys, tmp_path):
    _seed_round_clock_chat(cli_db)
    thread_id = _make_thread(cli_db)
    _add(cli_db, tmp_path, thread_id, capsys)
    capsys.readouterr()

    _, out = _run_impl(lambda: seeding_cli.show_impl("cfg", thread_id=thread_id), cli_db, capsys)
    assert f"Тред #{thread_id}" in out
    assert "status=draft" in out
    assert "первая реплика" in out


def test_show_impl_unknown_thread(cli_db, capsys):
    _seed_chat(cli_db)

    with pytest.raises(typer.Exit):
        _run_impl(lambda: seeding_cli.show_impl("cfg", thread_id=999), cli_db, capsys)
    assert "не найден" in capsys.readouterr().err


def test_validate_impl_transcript_renders_full_dialogue(cli_db, capsys, tmp_path):
    """--transcript: диалог с персоной/паузой/reply и ПОЛНЫМ текстом (review loop #1793)."""
    _seed_chat(cli_db)
    path = _scenario_file(tmp_path, delays=[400, 600])

    _, out = _run_impl(
        lambda: seeding_cli.validate_impl(
            "cfg", scenario_path=path, chat=CHAT_ID, days=14, start_at=None, transcript=True
        ),
        cli_db,
        capsys,
    )

    assert "=== transcript · 2 message(s) ===" in out
    assert "#1 Аня (+400s): " in out
    assert "первая реплика" in out
    assert "#2 Борис (+600s, reply→#1): " in out
    assert "вторая реплика длиннее" in out
    assert "Scenario OK." in out


def test_show_impl_transcript_prints_full_text(cli_db, capsys, tmp_path):
    """show --transcript: полный текст вместо 60-символьной обрезки; паузы из planned_at."""
    long_text = "эта реплика заведомо длиннее шестидесяти символов, чтобы обычный show её обрезал"
    payload = _scenario_dict(delays=[400, 600])
    payload["messages"][1]["text"] = long_text
    path = _write_json(tmp_path, "scenario.json", payload)
    _seed_round_clock_chat(cli_db)
    thread_id = _make_thread(cli_db)
    _run_impl(
        lambda: seeding_cli.add_impl(
            "cfg", scenario_path=path, thread_id=thread_id, days=14, start_at=_future_start()
        ),
        cli_db,
        capsys,
    )
    capsys.readouterr()

    _, out = _run_impl(
        lambda: seeding_cli.show_impl("cfg", thread_id=thread_id, transcript=True), cli_db, capsys
    )

    assert "=== transcript" in out
    assert "#1 Аня: первая реплика" in out
    assert "#2 Борис (+600s, reply→#1): " in out
    assert long_text in out  # обрезка "…" в обычном show это сломала бы
    assert "…" not in out


# --------------------------------------------------------------------------- #
# publisher (#1757): approve / schedule / cancel / status
# --------------------------------------------------------------------------- #


def test_approve_impl_flows_draft_to_scheduled(cli_db, capsys, tmp_path):
    _seed_round_clock_chat(cli_db)
    thread_id = _make_thread(cli_db)
    _add(cli_db, tmp_path, thread_id, capsys)
    capsys.readouterr()

    approved, out = _run_impl(
        lambda: seeding_cli.approve_impl("cfg", thread_id=thread_id), cli_db, capsys
    )

    assert approved == 2
    assert "апрувнут" in out and "scheduled" in out
    _reopen(cli_db)
    thread = asyncio.run(cli_db.repos.seeding.get_thread(thread_id))
    assert thread.status is SeedingThreadStatus.SCHEDULED
    rows = asyncio.run(cli_db.repos.seeding.list_messages_for_thread(thread_id))
    assert all(r.status.value == "approved" for r in rows)


def test_approve_impl_refuses_non_draft(cli_db, capsys, tmp_path):
    _seed_round_clock_chat(cli_db)
    thread_id = _make_thread(cli_db)
    _add(cli_db, tmp_path, thread_id, capsys)
    capsys.readouterr()
    _run_impl(lambda: seeding_cli.approve_impl("cfg", thread_id=thread_id), cli_db, capsys)
    capsys.readouterr()

    with pytest.raises(typer.Exit):
        _run_impl(lambda: seeding_cli.approve_impl("cfg", thread_id=thread_id), cli_db, capsys)
    assert "только к draft" in capsys.readouterr().err


def test_approve_impl_unknown_thread(cli_db, capsys):
    _seed_chat(cli_db)

    with pytest.raises(typer.Exit):
        _run_impl(lambda: seeding_cli.approve_impl("cfg", thread_id=999), cli_db, capsys)
    assert "не найден" in capsys.readouterr().err


def test_approve_impl_empty_thread(cli_db, capsys):
    _seed_chat(cli_db)
    thread_id = _make_thread(cli_db)

    with pytest.raises(typer.Exit):
        _run_impl(lambda: seeding_cli.approve_impl("cfg", thread_id=thread_id), cli_db, capsys)
    assert "нечего утверждать" in capsys.readouterr().err


def test_approve_impl_empty_thread_stays_draft_and_takes_the_scenario(cli_db, capsys, tmp_path):
    """Вариант комментария (#2356): отказ апрува треда без реплик пишется ДО перехода. Тред
    оказывался ``scheduled`` с нулём реплик, и совет отказа («seeding add») отвергался в свою
    очередь — завершить тред мог лишь ``seeding cancel``."""
    _seed_round_clock_chat(cli_db)
    thread_id = _make_thread(cli_db)

    with pytest.raises(typer.Exit):
        _run_impl(lambda: seeding_cli.approve_impl("cfg", thread_id=thread_id), cli_db, capsys)
    assert "нечего утверждать" in capsys.readouterr().err
    _reopen(cli_db)
    assert asyncio.run(cli_db.repos.seeding.get_thread(thread_id)).status.value == "draft"

    # The refusal's advice holds: the scenario goes in, and the approve passes.
    ids, _ = _add(cli_db, tmp_path, thread_id, capsys)
    assert len(ids) == 2
    approved, _ = _run_impl(lambda: seeding_cli.approve_impl("cfg", thread_id=thread_id), cli_db, capsys)
    assert approved == 2


def _approve(cli_db, tmp_path, thread_id, capsys, start=None):
    """Approve + record the thread; the start is a future one by default (#2368 window)."""
    _add(cli_db, tmp_path, thread_id, capsys, start=start)
    capsys.readouterr()
    _run_impl(lambda: seeding_cli.approve_impl("cfg", thread_id=thread_id), cli_db, capsys)
    capsys.readouterr()


def test_schedule_impl_schedules_and_enqueues_seed_due(cli_db, capsys, tmp_path):
    # Круглосуточный профиль + будущий старт: рельсы тишины и past-рельс не мешают.
    _seed_round_clock_chat(cli_db)
    thread_id = _make_thread(cli_db)
    _approve(cli_db, tmp_path, thread_id, capsys, start=_future_start())

    scheduled, out = _run_impl(
        lambda: seeding_cli.schedule_impl("cfg", thread_id=thread_id, days=14), cli_db, capsys
    )

    assert scheduled == 2
    assert "SEED_DUE" in out
    _reopen(cli_db)
    rows = asyncio.run(cli_db.repos.seeding.list_messages_for_thread(thread_id))
    assert all(r.status.value == "scheduled" for r in rows)

    async def _count_seed_due() -> int:
        cur = await cli_db.db.execute(
            "SELECT COUNT(*) AS n FROM collection_tasks WHERE task_type = 'seed_due'"
        )
        return (await cur.fetchone())["n"]

    assert asyncio.run(_count_seed_due()) == 1


def test_schedule_impl_rejects_link_text(cli_db, capsys, tmp_path):
    """Рельсы на этапе schedule: ссылка отклоняет постановку, не надеемся на композер."""
    _seed_round_clock_chat(cli_db)
    thread_id = _make_thread(cli_db)
    _reopen(cli_db)
    asyncio.run(
        cli_db.repos.seeding.create_messages(
            thread_id,
            [
                SeedingMessage(
                    thread_id=thread_id,
                    position=1,
                    account_phone="+79990000001",
                    persona_name="Аня",
                    text="гляди https://example.com",
                    planned_at=_future_start(),
                ),
            ],
        )
    )
    asyncio.run(cli_db.repos.seeding.approve_thread(thread_id))

    with pytest.raises(typer.Exit):
        _run_impl(
            lambda: seeding_cli.schedule_impl("cfg", thread_id=thread_id, days=14), cli_db, capsys
        )
    err = capsys.readouterr().err
    assert "Scenario INVALID" in err and "ссылки" in err
    _reopen(cli_db)
    rows = asyncio.run(cli_db.repos.seeding.list_messages_for_thread(thread_id))
    assert rows[0].status.value == "approved"  # постановка не случилась


def test_schedule_impl_rejects_draft_thread(cli_db, capsys, tmp_path):
    _seed_round_clock_chat(cli_db)
    thread_id = _make_thread(cli_db)
    _add(cli_db, tmp_path, thread_id, capsys)
    capsys.readouterr()

    with pytest.raises(typer.Exit):
        _run_impl(
            lambda: seeding_cli.schedule_impl("cfg", thread_id=thread_id, days=14), cli_db, capsys
        )
    assert "после approve" in capsys.readouterr().err


def test_schedule_impl_rejects_cross_account_gap(cli_db, capsys, tmp_path):
    """Зазор 10s между аккаунтами < 20s — отклонение."""
    _seed_round_clock_chat(cli_db)
    thread_id = _make_thread(cli_db)
    _reopen(cli_db)
    start = _future_start()
    asyncio.run(
        cli_db.repos.seeding.create_messages(
            thread_id,
            [
                SeedingMessage(
                    thread_id=thread_id, position=1, account_phone="+79990000001",
                    persona_name="Аня", text="первая реплика", planned_at=start,
                ),
                SeedingMessage(
                    thread_id=thread_id, position=2, account_phone="+79990000002",
                    persona_name="Боря", text="вторая реплика",
                    planned_at=start + timedelta(seconds=10),
                ),
            ],
        )
    )
    asyncio.run(cli_db.repos.seeding.approve_thread(thread_id))

    with pytest.raises(typer.Exit):
        _run_impl(
            lambda: seeding_cli.schedule_impl("cfg", thread_id=thread_id, days=14), cli_db, capsys
        )
    assert "зазор" in capsys.readouterr().err


def test_cancel_impl_cancels_unsent(cli_db, capsys, tmp_path):
    _seed_round_clock_chat(cli_db)
    thread_id = _make_thread(cli_db)
    _approve(cli_db, tmp_path, thread_id, capsys)

    cancelled, out = _run_impl(
        lambda: seeding_cli.cancel_impl("cfg", thread_id=thread_id), cli_db, capsys
    )

    assert cancelled == 2
    assert "отменён" in out
    _reopen(cli_db)
    thread = asyncio.run(cli_db.repos.seeding.get_thread(thread_id))
    assert thread.status is SeedingThreadStatus.CANCELLED
    rows = asyncio.run(cli_db.repos.seeding.list_messages_for_thread(thread_id))
    assert all(r.status.value == "cancelled" for r in rows)


def test_cancel_impl_refuses_terminal(cli_db, capsys, tmp_path):
    _seed_round_clock_chat(cli_db)
    thread_id = _make_thread(cli_db)
    _approve(cli_db, tmp_path, thread_id, capsys)
    _run_impl(lambda: seeding_cli.cancel_impl("cfg", thread_id=thread_id), cli_db, capsys)
    capsys.readouterr()

    with pytest.raises(typer.Exit):
        _run_impl(lambda: seeding_cli.cancel_impl("cfg", thread_id=thread_id), cli_db, capsys)
    assert "терминальный" in capsys.readouterr().err


def test_cancel_impl_unknown_thread(cli_db, capsys):
    _seed_chat(cli_db)

    with pytest.raises(typer.Exit):
        _run_impl(lambda: seeding_cli.cancel_impl("cfg", thread_id=999), cli_db, capsys)
    assert "не найден" in capsys.readouterr().err


def test_status_impl_prints_summary(cli_db, capsys, tmp_path):
    _seed_round_clock_chat(cli_db)
    thread_id = _make_thread(cli_db)
    _approve(cli_db, tmp_path, thread_id, capsys, start=_future_start())
    _run_impl(
        lambda: seeding_cli.schedule_impl("cfg", thread_id=thread_id, days=14), cli_db, capsys
    )
    capsys.readouterr()

    _, out = _run_impl(
        lambda: seeding_cli.status_impl("cfg", thread_id=thread_id), cli_db, capsys
    )

    assert f"Тред #{thread_id}" in out
    assert "scheduled: 2" in out
    assert "SEED_DUE-задача: активна" in out
    assert "0/2 sent" in out


def _schedule_and_read_task_id(cli_db, tmp_path, thread_id, capsys, start) -> int:
    """Approve + schedule the thread; return the id of the SEED_DUE task its schedule armed."""
    _approve(cli_db, tmp_path, thread_id, capsys, start=start)
    _, out = _run_impl(
        lambda: seeding_cli.schedule_impl("cfg", thread_id=thread_id, days=14), cli_db, capsys
    )
    return int(out.split("SEED_DUE-задача #")[1].split()[0])


def test_status_impl_names_this_threads_task(cli_db, capsys, tmp_path):
    """The SEED_DUE line names this thread's task — the active one firing at or before its first
    planned send — with its id, status and run_after (#2357)."""
    _seed_round_clock_chat(cli_db)
    thread_id = _make_thread(cli_db)
    first = _future_start()
    task_id = _schedule_and_read_task_id(cli_db, tmp_path, thread_id, capsys, first)
    _reopen(cli_db)
    task = asyncio.run(cli_db.repos.tasks.get_collection_task(task_id))

    _, out = _run_impl(
        lambda: seeding_cli.status_impl("cfg", thread_id=thread_id), cli_db, capsys
    )

    assert (
        f"SEED_DUE-задача: активна — #{task_id} (pending, run_after {task.run_after})" in out
    )


def test_status_impl_does_not_pass_another_threads_task_off_as_this_threads(cli_db, capsys, tmp_path):
    """Only another thread's task is active, armed for a later time: it runs nothing of this
    thread (#2357) — the line says so instead of `активна`, and names the worker-start way out."""
    _seed_round_clock_chat(cli_db)
    first = _future_start()
    later = _make_thread(cli_db)
    _schedule_and_read_task_id(cli_db, tmp_path, later, capsys, first + timedelta(hours=1))
    own = _make_thread(cli_db)
    own_task = _schedule_and_read_task_id(cli_db, tmp_path, own, capsys, first)
    _reopen(cli_db)
    # The persisted gap of #2244 by hand: this thread's task is gone, its replicas stay scheduled.
    assert asyncio.run(cli_db.repos.tasks.cancel_collection_task(own_task))

    _, out = _run_impl(lambda: seeding_cli.status_impl("cfg", thread_id=own), cli_db, capsys)

    assert "scheduled: 2" in out
    assert "SEED_DUE-задача: нет — реплик scheduled без задачи: 2; старт воркера перевзведёт цепочку" in out


class _RefusingTransport:
    """Контракт ``TelegramActionService.send_message`` при отказе: аккаунту нечем отправить (#2356)."""

    def __init__(self):
        self.calls = 0

    async def send_message(
        self, *, phone, recipient, text, link_preview=False, reply_to=None, source="unknown", ref=None
    ):
        self.calls += 1
        raise RuntimeError("CHAT_WRITE_FORBIDDEN")


def test_status_impl_reports_a_thread_whose_every_replica_failed(cli_db, capsys, tmp_path):
    """Шаги вопроса (#2356): каждая реплика упала на отправке. ``status`` говорит ``failed``, а
    не ``scheduled`` без задачи; список идущих к отправке тредов его не называет, и отменять
    уже нечего."""
    _seed_round_clock_chat(cli_db)
    thread_id = _make_thread(cli_db)
    first = _future_start()
    _schedule_and_read_task_id(cli_db, tmp_path, thread_id, capsys, first)
    transport = _RefusingTransport()
    publisher = SeedingPublisherService(cli_db, transport)
    clock = first + timedelta(minutes=20)  # the whole dialogue is overdue
    _reopen(cli_db)
    assert asyncio.run(publisher.run_due(now=clock)) == 0

    floor = asyncio.run(publisher._read_send_floor())
    assert floor is not None and floor > clock  # the paced gap, persisted
    # A run firing inside the paced gap claims and sends nothing: the earliest
    # permitted send is enforced at the run's start (#2357 review).
    assert asyncio.run(publisher.run_due(now=clock + timedelta(seconds=20))) == 0
    assert transport.calls == 1
    assert asyncio.run(publisher.run_due(now=floor)) == 0
    assert transport.calls == 2

    _, out = _run_impl(lambda: seeding_cli.status_impl("cfg", thread_id=thread_id), cli_db, capsys)

    assert "status=failed" in out
    assert "0/2 sent, 2 failed" in out
    assert "статусы реплик: failed: 2" in out
    assert "SEED_DUE-задача: нет" in out

    _, out = _run_impl(lambda: seeding_cli.list_impl("cfg", status="scheduled", limit=50), cli_db, capsys)
    assert "No seeding threads." in out
    _, out = _run_impl(lambda: seeding_cli.list_impl("cfg", status="failed", limit=50), cli_db, capsys)
    assert str(thread_id) in out and "0/2" in out
    with pytest.raises(typer.Exit):
        _run_impl(lambda: seeding_cli.cancel_impl("cfg", thread_id=thread_id), cli_db, capsys)
    assert "терминальный" in capsys.readouterr().err


def test_status_impl_unknown_thread(cli_db, capsys):
    _seed_chat(cli_db)

    with pytest.raises(typer.Exit):
        _run_impl(lambda: seeding_cli.status_impl("cfg", thread_id=999), cli_db, capsys)
    assert "не найден" in capsys.readouterr().err


# --------------------------------------------------------------------------- #
# Аккаунт персоны — активный аккаунт проекта (#2339)
# --------------------------------------------------------------------------- #

#: Номера этого раздела — вид +7900000000N (правило #1453).
SEEDING_ACCOUNT = "+79000000001"
SECOND_SEEDING_ACCOUNT = "+79000000002"
#: Так выглядит персона композера, пока её не сопоставили с реальным аккаунтом посева.
FOREIGN_PHONE = "+79000000009"
FOREIGN_LINE = f"аккаунт {FOREIGN_PHONE} (Мота) — не аккаунт этого проекта"
#: Совет при выключенном аккаунте: ``account toggle`` переворачивает только проектный
#: переключатель, общий — администратора шлюза (#2242); в проекте без шлюза колонок Project
#: и Shared нет.
SWITCHED_OFF_ADVICE = (
    "(Active=No; сверь account list: Project=No — включи: account toggle, он переворачивает "
    "только проектный переключатель; Shared=No — аккаунт выключен общим переключателем шлюза, "
    "его включает администратор: gateway account enable --shared; без колонок Project и Shared "
    "— включи: account toggle)"
)


def _personas_file_for(tmp_path: Path, *personas: tuple[str, str], name: str = "personas.json") -> str:
    return _write_json(tmp_path, name, [{"name": who, "account_phone": phone} for who, phone in personas])


def _threads(db) -> list[SeedingThread]:
    _reopen(db)
    return asyncio.run(db.repos.seeding.list_threads(limit=50))


def _seed_due_count(db) -> int:
    async def _count() -> int:
        cur = await db.db.execute("SELECT COUNT(*) AS n FROM collection_tasks WHERE task_type = 'seed_due'")
        return (await cur.fetchone())["n"]

    _reopen(db)
    return asyncio.run(_count())


def _thread_create(cli_db, capsys, path: str) -> None:
    _run_impl(
        lambda: seeding_cli.thread_create_impl("cfg", chat=CHAT_ID, personas_path=path, ref=None),
        cli_db,
        capsys,
    )


def test_thread_create_refuses_before_the_write_a_persona_that_is_no_account_of_the_project(
    cli_db, capsys, tmp_path
):
    """Шаги вопроса (#2339): персона называет номер, которого нет среди аккаунтов проекта. Такой тред
    доходил до schedule, а на плановое время воркер падал на каждой реплике с «client unavailable».
    Отказ — до записи: треда нет, причина называет номер и аккаунты проекта."""
    _add_accounts(cli_db, SEEDING_ACCOUNT, SECOND_SEEDING_ACCOUNT)
    path = _personas_file_for(
        tmp_path, ("Аня", SEEDING_ACCOUNT), ("Мота", FOREIGN_PHONE), name="unmapped.json"
    )

    with pytest.raises(typer.Exit) as excinfo:
        _thread_create(cli_db, capsys, path)

    assert excinfo.value.exit_code == 1
    captured = capsys.readouterr()
    assert captured.out == ""
    assert FOREIGN_LINE in captured.err
    assert "Аня" not in captured.err  # персона на аккаунте проекта не названа
    assert (
        f"аккаунты проекта: {SEEDING_ACCOUNT}, {SECOND_SEEDING_ACCOUNT}" in captured.err
    )
    assert _threads(cli_db) == []


def test_thread_create_refuses_the_account_spelled_without_the_plus(cli_db, capsys, tmp_path):
    """Вариант комментария (#2339): номер подключённого аккаунта без «+» принимался, и реплика падала
    на отправке тем же «client unavailable». Отказ называет аккаунт проекта рядом с этим номером."""
    _add_accounts(cli_db, SEEDING_ACCOUNT)
    bare = SEEDING_ACCOUNT.lstrip("+")
    path = _personas_file_for(tmp_path, ("Аня", bare), name="bare.json")

    with pytest.raises(typer.Exit):
        _thread_create(cli_db, capsys, path)

    err = capsys.readouterr().err
    assert f"аккаунт {bare} (Аня) — не аккаунт этого проекта" in err
    assert f"в проекте есть {SEEDING_ACCOUNT}" in err
    assert _threads(cli_db) == []


def test_thread_create_refuses_before_the_write_a_persona_on_a_switched_off_account(
    cli_db, capsys, tmp_path
):
    """Выключенный аккаунт пул не подключает — его номер реплику тоже не отправит. Совет ведёт к
    ``account list`` и обоим переключателям: ``account toggle`` включает только проектный."""
    _add_accounts(cli_db, SEEDING_ACCOUNT, active=False)
    path = _personas_file_for(tmp_path, ("Аня", SEEDING_ACCOUNT))

    with pytest.raises(typer.Exit):
        _thread_create(cli_db, capsys, path)

    err = capsys.readouterr().err
    assert (
        f"аккаунт {SEEDING_ACCOUNT} (Аня) — аккаунт проекта выключен {SWITCHED_OFF_ADVICE}" in err
    )
    assert _threads(cli_db) == []


def test_thread_create_takes_personas_on_the_accounts_of_the_project(cli_db, capsys, tmp_path):
    _add_accounts(cli_db, SEEDING_ACCOUNT, SECOND_SEEDING_ACCOUNT)
    path = _personas_file_for(tmp_path, ("Аня", SEEDING_ACCOUNT), ("Мота", SECOND_SEEDING_ACCOUNT))

    thread_id, out = _run_impl(
        lambda: seeding_cli.thread_create_impl("cfg", chat=CHAT_ID, personas_path=path, ref=None),
        cli_db,
        capsys,
    )

    assert f"#{thread_id}" in out
    assert [t.personas for t in _threads(cli_db)] == [
        {"Аня": SEEDING_ACCOUNT, "Мота": SECOND_SEEDING_ACCOUNT}
    ]


def test_add_refuses_before_the_write_a_scenario_whose_persona_is_no_account_of_the_project(
    cli_db, capsys, tmp_path
):
    """Тред записан до проверки (его персона — не аккаунт проекта): сценарий с той же персоной не
    пишется, и отказ советует то, что осуществимо — новый тред с аккаунтами проекта."""
    _seed_chat(cli_db)
    _add_accounts(cli_db, SEEDING_ACCOUNT)
    thread_id = _make_thread(cli_db, personas={"Аня": SEEDING_ACCOUNT, "Мота": FOREIGN_PHONE})
    payload = _scenario_dict()
    payload["personas"] = [
        {"name": "Аня", "account_phone": SEEDING_ACCOUNT},
        {"name": "Мота", "account_phone": FOREIGN_PHONE},
    ]
    payload["messages"][1]["persona"] = "Мота"
    path = _write_json(tmp_path, "scenario.json", payload)

    with pytest.raises(typer.Exit):
        _run_impl(
            lambda: seeding_cli.add_impl(
                "cfg", scenario_path=path, thread_id=thread_id, days=14, start_at=_future_start()
            ),
            cli_db,
            capsys,
        )

    err = capsys.readouterr().err
    assert FOREIGN_LINE in err
    assert f"аккаунты проекта: {SEEDING_ACCOUNT}" in err
    assert "thread-create" in err
    _reopen(cli_db)
    assert asyncio.run(cli_db.repos.seeding.list_messages_for_thread(thread_id)) == []


def test_approve_refuses_before_the_write_a_thread_whose_persona_is_no_account_of_the_project(
    cli_db, capsys
):
    """Шаги вопроса (#2339): approve — явное «да» владельца — не переводит тред, чья персона не
    отправит ни одной реплики: тред остаётся draft, реплики draft."""
    _seed_round_clock_chat(cli_db)
    _add_accounts(cli_db, SEEDING_ACCOUNT)
    thread_id = _make_thread(cli_db, personas={"Мота": FOREIGN_PHONE})
    _reopen(cli_db)
    asyncio.run(
        cli_db.repos.seeding.create_messages(
            thread_id,
            [
                SeedingMessage(
                    thread_id=thread_id,
                    position=1,
                    account_phone=FOREIGN_PHONE,
                    persona_name="Мота",
                    text="первая реплика",
                    planned_at=_future_start(),
                )
            ],
        )
    )

    with pytest.raises(typer.Exit):
        _run_impl(lambda: seeding_cli.approve_impl("cfg", thread_id=thread_id), cli_db, capsys)

    err = capsys.readouterr().err
    assert FOREIGN_LINE in err
    assert f"аккаунты проекта: {SEEDING_ACCOUNT}" in err
    assert "thread-create" in err
    _reopen(cli_db)
    thread = asyncio.run(cli_db.repos.seeding.get_thread(thread_id))
    assert thread.status is SeedingThreadStatus.DRAFT
    rows = asyncio.run(cli_db.repos.seeding.list_messages_for_thread(thread_id))
    assert [r.status.value for r in rows] == ["draft"]


def _approved_past_the_gates(cli_db, *, phone: str) -> int:
    """Тред, записанный и апрувнутый через хранилище — как тред, дошедший до schedule до проверки."""
    thread_id = _make_thread(cli_db, personas={"Мота": phone})
    _reopen(cli_db)
    start = _future_start()
    asyncio.run(
        cli_db.repos.seeding.create_messages(
            thread_id,
            [
                SeedingMessage(
                    thread_id=thread_id,
                    position=position,
                    account_phone=phone,
                    persona_name="Мота",
                    text=f"реплика номер {position} длиннее",
                    planned_at=start + timedelta(minutes=position),
                )
                for position in (1, 2)
            ],
        )
    )
    asyncio.run(cli_db.repos.seeding.approve_thread(thread_id))
    return thread_id


def test_schedule_refuses_before_the_write_and_arms_nothing_for_a_number_that_cannot_send(
    cli_db, capsys
):
    """Шаги вопроса (#2339): schedule — последняя калитка перед SEED_DUE. Реплики на номере, которого
    нет среди аккаунтов проекта, не ставятся в расписание и ничего не вооружают."""
    _seed_round_clock_chat(cli_db)
    _add_accounts(cli_db, SEEDING_ACCOUNT, SECOND_SEEDING_ACCOUNT)
    thread_id = _approved_past_the_gates(cli_db, phone=FOREIGN_PHONE)

    with pytest.raises(typer.Exit):
        _run_impl(lambda: seeding_cli.schedule_impl("cfg", thread_id=thread_id, days=14), cli_db, capsys)

    captured = capsys.readouterr()
    assert captured.out == ""
    assert "Scenario INVALID" in captured.err and FOREIGN_LINE in captured.err
    assert f"аккаунты проекта: {SEEDING_ACCOUNT}, {SECOND_SEEDING_ACCOUNT}" in captured.err
    _reopen(cli_db)
    rows = asyncio.run(cli_db.repos.seeding.list_messages_for_thread(thread_id))
    assert [r.status.value for r in rows] == ["approved", "approved"]
    assert _seed_due_count(cli_db) == 0


def test_schedule_refuses_the_account_spelled_without_the_plus_and_names_it(cli_db, capsys):
    """Вариант комментария (#2339): bare digits connected account — `seeding schedule` printed
    `Запланировано 1 реплик`, and the replica failed at its time. The rail names the project's account."""
    _seed_round_clock_chat(cli_db)
    _add_accounts(cli_db, SEEDING_ACCOUNT)
    bare = SEEDING_ACCOUNT.lstrip("+")
    thread_id = _approved_past_the_gates(cli_db, phone=bare)

    with pytest.raises(typer.Exit):
        _run_impl(lambda: seeding_cli.schedule_impl("cfg", thread_id=thread_id, days=14), cli_db, capsys)

    err = capsys.readouterr().err
    assert f"аккаунт {bare} (Мота) — не аккаунт этого проекта" in err
    assert f"в проекте есть {SEEDING_ACCOUNT}" in err
    assert _seed_due_count(cli_db) == 0


def test_show_prints_the_stored_reason_of_a_failed_replica(cli_db, capsys):
    """Хранимая причина упавшей реплики видна там, куда смотрят на тред (#2339)."""
    reason = f"{FOREIGN_LINE} (client unavailable)"
    thread_id = _approved_past_the_gates(cli_db, phone=FOREIGN_PHONE)
    (first, _) = asyncio.run(cli_db.repos.seeding.list_messages_for_thread(thread_id))
    # Законный путь к failed: scheduled → failed, как пишет прогон публикатора.
    asyncio.run(cli_db.repos.seeding.set_message_status(first.id, SeedingMessageStatus.SCHEDULED))
    asyncio.run(
        cli_db.repos.seeding.set_message_status(first.id, SeedingMessageStatus.FAILED, error_text=reason)
    )
    capsys.readouterr()

    _, out = _run_impl(lambda: seeding_cli.show_impl("cfg", thread_id=thread_id), cli_db, capsys)

    assert "# 1 [failed] Мота" in out
    assert reason in out
    assert out.count(reason) == 1 and "# 2 [approved] Мота" in out


# --------------------------------------------------------------------------- #
# Незарегистрированный чат + --live (#1800)
# --------------------------------------------------------------------------- #


def test_samples_unregistered_chat_names_real_cause(cli_db, capsys):
    """Пустой профиль незарегистрированного чата ≠ «no windows»: называем причину (#1800)."""

    with pytest.raises(typer.Exit):
        _run_impl(
            lambda: seeding_cli.samples_impl("cfg", chat=MARKED_CHAT_ID, days=1), cli_db, capsys
        )
    err = capsys.readouterr().err
    assert "не зарегистрирован" in err
    assert "--live" in err and "channel add" in err


def test_stats_unregistered_chat_names_real_cause(cli_db, capsys):
    """Нулевой JSON-профиль с exit 0 молчал о причине (#1800)."""

    with pytest.raises(typer.Exit):
        _run_impl(lambda: seeding_cli.stats_impl("cfg", chat=BARE_CHAT_ID, days=14), cli_db, capsys)
    err = capsys.readouterr().err
    assert "не зарегистрирован" in err and "--live" in err


def test_validate_unregistered_chat_names_real_cause(cli_db, capsys, tmp_path):
    _seed_chat(cli_db)  # другой чат зарегистрирован — валидируемый нет
    path = _scenario_file(tmp_path, chat_id=777000)

    with pytest.raises(typer.Exit):
        _run_impl(
            lambda: seeding_cli.validate_impl("cfg", scenario_path=path, chat=777000, days=14, start_at=None),
            cli_db,
            capsys,
        )
    assert "не зарегистрирован" in capsys.readouterr().err


def test_add_unregistered_chat_names_real_cause(cli_db, capsys, tmp_path):
    thread_id = _make_thread(cli_db, chat_id=777000)
    path = _scenario_file(tmp_path, chat_id=777000)

    with pytest.raises(typer.Exit):
        _run_impl(
            lambda: seeding_cli.add_impl(
                "cfg", scenario_path=path, thread_id=thread_id, days=14, start_at=_future_start()
            ),
            cli_db,
            capsys,
        )
    assert "не зарегистрирован" in capsys.readouterr().err


def test_schedule_rails_unregistered_chat_rejects_without_quiet_hours(cli_db, capsys, tmp_path):
    """Пустой профиль незарегистрированного чата делал все часы тихими (#1800)."""
    thread_id = _make_thread(cli_db, chat_id=777000)
    _reopen(cli_db)
    start = _future_start()
    asyncio.run(
        cli_db.repos.seeding.create_messages(
            thread_id,
            [
                SeedingMessage(
                    thread_id=thread_id, position=1, account_phone="+79990000001",
                    persona_name="Аня", text="первая реплика", planned_at=start,
                ),
            ],
        )
    )
    asyncio.run(cli_db.repos.seeding.approve_thread(thread_id))

    with pytest.raises(typer.Exit):
        _run_impl(
            lambda: seeding_cli.schedule_impl("cfg", thread_id=thread_id, days=14), cli_db, capsys
        )
    err = capsys.readouterr().err
    assert "не зарегистрирован" in err
    assert "тихие часы" not in err


class _FakeNativePool:
    """Пул с нативным клиентом с iter_messages (реальный маппер telethon→Message)."""

    def __init__(self, raw_msgs):
        self.clients = {"+79990000001": {"phone": "+79990000001", "active": True}}
        self._raw_msgs = raw_msgs
        self.resolved_target = None

    async def get_native_client_by_phone(self, phone):
        return self, phone

    async def resolve_entity_with_warm(self, client, phone, target, *, operation):
        self.resolved_target = target
        return "entity"

    async def disconnect_all(self):
        pass

    def iter_messages(self, entity, *, limit):
        async def _gen():
            for msg in self._raw_msgs[:limit]:
                yield msg

        return _gen()


def _patch_live_pools(monkeypatch, db, pool):
    config = AppConfig()

    async def fake_init_db(_):
        return config, db

    async def fake_init_pool(_config, _db):
        return None, pool

    monkeypatch.setattr(seeding_cli.runtime, "init_db", fake_init_db)
    monkeypatch.setattr(seeding_cli.runtime, "init_pool", fake_init_pool)


def test_stats_live_via_native_client(cli_db, capsys, monkeypatch):
    pool = _FakeNativePool(_raw_native_msgs(7))
    _patch_live_pools(monkeypatch, cli_db, pool)

    stats = seeding_cli.run_async(
        seeding_cli.stats_impl("cfg", chat=BARE_CHAT_ID, days=14, live=True, limit=5)
    )
    captured = capsys.readouterr()

    assert stats.message_count == 5  # --limit ограничивает чтение
    assert "Live read: 5 message(s)" in captured.err


def _raw_native_msgs(count: int, prefix: str = "нативное сообщение") -> list:
    from types import SimpleNamespace

    base = datetime.now(timezone.utc).replace(second=0, microsecond=0) - timedelta(hours=1)
    return [
        SimpleNamespace(
            id=i + 1,
            date=base + timedelta(seconds=i * 60),
            message=f"{prefix} {i + 1}",
            sender_id=300 + (i % 3),
            sender=None,
            media=None,
            reactions=None,
            entities=None,
            action=None,
            fwd_from=None,
            reply_to=None,
            post=False,
            from_id=None,
            peer_id=None,
            views=None,
            forwards=None,
            replies=None,
        )
        for i in range(count)
    ]


def test_samples_live_via_native_client(cli_db, capsys, monkeypatch):
    """Нативный путь: iter_messages → build_message_from_telethon, id в голой форме (#1800).

    --live читает чат и ничего не пишет в БД. Рядом с демоном или в gateway-режиме
    тот же путь идёт через relay владельца сессии (#1868).
    """
    pool = _FakeNativePool(_raw_native_msgs(7))
    _patch_live_pools(monkeypatch, cli_db, pool)

    samples = seeding_cli.run_async(
        seeding_cli.samples_impl("cfg", chat=MARKED_CHAT_ID, days=1, live=True, min_messages=4, min_speakers=3)
    )
    captured = capsys.readouterr()

    assert pool.resolved_target == MARKED_CHAT_ID
    assert samples.message_count == 7
    assert samples.windows, "живые сообщения должны дать окно разговора"
    assert "нативное сообщение 1" in captured.out
    assert "Live read: 7 message(s)" in captured.err
    _reopen(cli_db)

    async def _count() -> int:
        cur = await cli_db.db.execute("SELECT COUNT(*) AS n FROM messages")
        return (await cur.fetchone())["n"]

    assert asyncio.run(_count()) == 0


def test_samples_live_no_connected_accounts(cli_db, capsys, monkeypatch):
    pool = _FakeNativePool([])
    pool.clients = {}
    _patch_live_pools(monkeypatch, cli_db, pool)

    with pytest.raises(typer.Exit):
        seeding_cli.run_async(seeding_cli.samples_impl("cfg", chat=MARKED_CHAT_ID, days=1, live=True))
    assert "No connected accounts" in capsys.readouterr().err


def test_samples_live_native_error_reported_cleanly(cli_db, capsys, monkeypatch):
    """telethon-ошибка (TypeNotFoundError и т.п.) — чистый CLI-error, не трейсбек (#1486-зеркало)."""
    from types import SimpleNamespace

    raw = SimpleNamespace(id=1, date=datetime.now(timezone.utc), message="x", sender_id=1, sender=None)
    pool = _FakeNativePool([raw])

    async def broken_iter(entity, *, limit):
        raise RuntimeError("TypeNotFoundError: boom")
        yield None  # pragma: no cover

    pool.iter_messages = broken_iter
    _patch_live_pools(monkeypatch, cli_db, pool)

    with pytest.raises(typer.Exit):
        seeding_cli.run_async(
            seeding_cli.samples_impl("cfg", chat=MARKED_CHAT_ID, days=1, live=True)
        )
    err = capsys.readouterr().err
    assert "Error reading chat" in err and "TypeNotFoundError" in err


def test_samples_live_unresolvable_chat_without_a_message_names_the_class(cli_db, capsys, monkeypatch):
    """``asyncio.TimeoutError()`` имеет пустой str(): причина — имя класса, не «: .» (PR #2006)."""
    pool = _FakeNativePool([])
    pool.resolve_entity_with_warm = AsyncMock(side_effect=asyncio.TimeoutError())
    _patch_live_pools(monkeypatch, cli_db, pool)

    with pytest.raises(typer.Exit):
        seeding_cli.run_async(
            seeding_cli.samples_impl("cfg", chat=MARKED_CHAT_ID, days=1, live=True)
        )
    err = capsys.readouterr().err
    assert f"Cannot resolve chat {MARKED_CHAT_ID} via account +79990000001: TimeoutError." in err


TRACKED_CHANNEL_ID = 1900000107


def _tracked_channel_pk(db) -> int:
    """A stored channel row whose pk differs from its Telegram id; the row's pk."""
    return asyncio.run(db.add_channel(Channel(channel_id=TRACKED_CHANNEL_ID, title="PkCh")))


def test_samples_live_channel_pk_reads_that_channel(cli_db, capsys, monkeypatch):
    """#2359: ``--chat <pk>`` naming a stored channel row is that channel — the live
    read addresses the row's peer and the samples speak the row's channel id, never
    a bare user id built from the local pk (the rule of ``messages read <pk> --live``,
    #2249)."""
    from telethon.tl.types import PeerChannel

    pk = _tracked_channel_pk(cli_db)
    pool = _FakeNativePool(_raw_native_msgs(7))
    _patch_live_pools(monkeypatch, cli_db, pool)

    samples = seeding_cli.run_async(
        seeding_cli.samples_impl("cfg", chat=pk, days=1, live=True, min_messages=4, min_speakers=3)
    )

    assert pool.resolved_target == PeerChannel(TRACKED_CHANNEL_ID)
    assert samples.chat_channel_id == TRACKED_CHANNEL_ID
    assert samples.message_count == 7
    assert f"Chat {TRACKED_CHANNEL_ID}:" in capsys.readouterr().out


def test_stats_live_channel_pk_reads_that_channel(cli_db, capsys, monkeypatch):
    """#2359: the same rule for ``seeding stats <pk> --live``."""
    from telethon.tl.types import PeerChannel

    pk = _tracked_channel_pk(cli_db)
    pool = _FakeNativePool(_raw_native_msgs(7))
    _patch_live_pools(monkeypatch, cli_db, pool)

    stats = seeding_cli.run_async(seeding_cli.stats_impl("cfg", chat=pk, days=14, live=True, limit=5))

    assert pool.resolved_target == PeerChannel(TRACKED_CHANNEL_ID)
    assert stats.chat_channel_id == TRACKED_CHANNEL_ID
    assert stats.message_count == 5
