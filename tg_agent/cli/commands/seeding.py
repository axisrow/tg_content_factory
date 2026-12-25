"""``seeding`` CLI group — композер и публикатор посевных диалогов (#1756/#1757, эпик #1751).

Композер: ``seeding samples`` (реальная речь чата — окна разговоров
дословно + голоса участников, главный вход композера, #1793), ``seeding
stats`` (выученный профиль: тайминги, тихие часы, границы), ``seeding
validate`` (валидация сценария по выученному распределению) и запись
черновиков (``thread-create``/``add``/``list``/``show``) в таблицы ``seeding_threads``/``seeding_messages`` (#1755):
сценарий ложится строками ``status=draft`` с ``planned_at`` из кумулятива
задержек — черновое расписание видно сразу.

Публикатор (#1757): ``approve`` (явное «да» владельца) → ``schedule``
(рельсы безопасности + постановка в расписание + SEED_DUE) → воркер
рассылает due-реплики через UnifiedDispatcher; ``cancel``/``status`` —
управление и наблюдение. Автоматизации планировщика НЕТ (manual-first до
2–3 чистых прогонов). LLM = Claude Code CLI поверх этих команд
(skills/tg-agent/seeding.md, эталон — digest-воркфлоу).
"""

from __future__ import annotations

import json
import sys
from collections.abc import Iterable
from datetime import datetime, timezone
from enum import Enum
from pathlib import Path
from typing import Any, NoReturn

import typer
from aiosqlite import IntegrityError
from pydantic import TypeAdapter, ValidationError
from telethon_floodgate import HandledFloodWaitError, run_with_flood_wait

from tg_agent.cli import runtime
from tg_agent.cli.commands.common import (
    _NEG_ID_POSITIONAL,
    MAX_ANALYTICS_DAYS,
    MAX_CLI_LIMIT,
    apply_startup,
    caller_path,
    cli_error,
    positive_count,
    raise_connect_deferral,
    resolve_channel,
    run_async,
    same_channel_id,
)
from tg_agent.models import (
    CollectionTaskType,
    Message,
    SeedingMessage,
    SeedingMessageStatus,
    SeedingThread,
    SeedingThreadStatus,
)
from tg_agent.parsers import bare_channel_id
from tg_agent.services.account_service import resolve_default_phone
from tg_agent.services.seeding_composer import (
    DEFAULT_LIVE_LIMIT,
    ChatSamples,
    ChatStatistics,
    ConversationWindow,
    SeedingPersona,
    SeedingScenario,
    SenderVoice,
    build_chat_samples,
    chat_registered,
    compute_chat_statistics,
    derive_planned_schedule,
    foreign_words,
    load_chat_messages,
    validate_scenario,
)
from tg_agent.services.seeding_publisher import (
    PAST_SCHEDULE_TOLERANCE_SECONDS,
    START_AT_MAX_AHEAD_DAYS,
    check_persona_accounts,
    describe_project_accounts,
    start_at_window_violation,
    thread_account_violations,
    validate_schedule_rails,
)
from tg_agent.telegram.collector_message_parse import build_message_from_telethon
from tg_agent.telegram.collector_resolve import _channel_peer
from tg_agent.utils.errors import error_text

#: Окно ``--start-at`` в справке обеих команд (#2368) — из тех же констант, что и рельс.
_START_AT_WINDOW_HELP = (
    f"not more than {PAST_SCHEDULE_TOLERANCE_SECONDS // 60} min back "
    f"or {START_AT_MAX_AHEAD_DAYS} days ahead"
)


def _parse_start_at(value: str) -> datetime:
    """ISO datetime; наивное трактуется как UTC (база planned_at)."""
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        cli_error(f"--start-at: не ISO datetime: {value!r}")
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


def _refuse_start_at_outside_window(start_at: datetime | None) -> None:
    """Окно ``--start-at`` (#2368) — общий рельс ``validate`` и ``add``, до открытия БД.

    ``_parse_start_at`` принимает любой ISO-datetime, и старт в 2020 или в 2099 отвечал
    «Scenario OK.»: past-рельс стоял лишь на ``schedule`` — после записи реплик. Без старта
    (``validate`` без ``--start-at``) проверять нечего.
    """
    if start_at is None:
        return
    violation = start_at_window_violation(start_at)
    if violation is not None:
        cli_error(violation)


def _read_json(path: str) -> Any:
    try:
        return json.loads(Path(path).read_text(encoding="utf-8"))
    except FileNotFoundError:
        cli_error(f"Файл не найден: {path}")
    except json.JSONDecodeError as exc:
        cli_error(f"Файл {path} — не валидный JSON: {error_text(exc)}")


def _schema_error(path: str, exc: ValidationError) -> NoReturn:
    message = f"Схема в {path} нарушена — {exc.error_count()} ошибок:\n" + "\n".join(
        "  " + ".".join(str(p) for p in err["loc"]) + f": {err['msg']}"
        for err in exc.errors(include_url=False)
    )
    cli_error(message)


def _load_scenario(path: str) -> SeedingScenario:
    raw = _read_json(path)
    try:
        return SeedingScenario.model_validate(raw)
    except ValidationError as exc:
        _schema_error(path, exc)


def _load_personas(path: str) -> list[SeedingPersona]:
    raw = _read_json(path)
    try:
        personas = TypeAdapter(list[SeedingPersona]).validate_python(raw)
    except ValidationError as exc:
        _schema_error(path, exc)
    names = [p.name for p in personas]
    dup_names = sorted({n for n in names if names.count(n) > 1})
    if dup_names:
        cli_error(f"Personas: дублирующиеся имена: {dup_names}")
    if len({p.account_phone for p in personas}) != len(personas):
        cli_error("Personas: один аккаунт назначен нескольким персонам.")
    return personas


def _violations_error(violations: list[str]) -> NoReturn:
    message = f"Scenario INVALID — {len(violations)} violation(s):\n" + "\n".join(
        f"  - {item}" for item in violations
    )
    cli_error(message)


async def _load_chat_profile(config_path: str, *, chat: int, days: int) -> tuple[list[Message], bool]:
    """Собранные сообщения чата за окно + зарегистрирован ли чат (id в любой форме).

    Признак регистрации нужен только на пустом профиле (#1800): INNER JOIN на
    ``channels`` даёт ноль строк и для «тонкого» чата, и для никогда не
    добавленного — подсказки у этих случаев разные.
    """
    _, db = await runtime.init_db(config_path)
    try:
        messages = await load_chat_messages(db, chat, days=days)
        registered = bool(messages) or await chat_registered(db, chat)
        return messages, registered
    finally:
        await db.close()


_NOT_REGISTERED_HINT = (
    "Чат {chat} не зарегистрирован в базе — собранных сообщений нет и не появится, "
    "пока чат не добавлен. Два пути:\n"
    "  - быстрый взгляд без записи: добавь --live (прочтёт последние сообщения прямо из Telegram);\n"
    "  - постоянный путь (нужен для рельсов публикатора): tg-agent channel add {chat} и collect."
)


def _print_live_note(count: int) -> None:
    """Заметка о live-чтении — в stderr, чтобы stdout (json) оставался парсимым."""
    print(f"Live read: {count} message(s) from Telegram, nothing saved to the DB.", file=sys.stderr)


async def _fetch_live_chat_messages(
    config_path: str, *, chat: int, phone: str | None, limit: int
) -> tuple[list[Message], int]:
    """Последние ``limit`` сообщений чата из Telegram (read-only, как ``messages read --live``)
    и id канала, как которого чат прочитан.

    Число, называющее строку сохранённого канала — её pk или канал id в любой
    форме, — это тот канал (#2359): чтение адресуется peer'ом строки её
    сохранённого типа (как ``messages read --live``, #2249), сообщения несут
    id канала строки, и он же возвращается — статистика называет id канала,
    а не локальный pk.

    Шлюз ``read_messages`` (строки шлюза — готовые ``Message``-дампы) либо
    нативный клиент ``iter_messages`` + ``build_message_from_telethon``.
    """
    config, db = await runtime.init_db(config_path)
    pool = None
    try:
        given = chat
        stored = resolve_channel(await db.get_channels(), str(chat))
        target: object = chat
        if stored is not None:
            target = _channel_peer(stored, stored.channel_id)
            chat = stored.channel_id
        _, pool = await runtime.init_pool(config, db)
        if not pool.clients:
            cli_error("No connected accounts.")
        if not phone:
            phone = await resolve_default_phone(db, connected=set(pool.clients))
        if phone is None:
            cli_error("No connected accounts.")
        if phone not in pool.clients:
            raise_connect_deferral(pool, phone)
            cli_error(f"Account {phone} not connected.")
        result = await pool.get_native_client_by_phone(phone)
        if result is None:
            cli_error(f"Client for {phone} unavailable (flood-wait or not connected).")
        client, _ = result
        try:
            try:
                entity = await pool.resolve_entity_with_warm(
                    client, phone, target, operation="seeding_live_read"
                )
            except Exception as exc:
                cli_error(
                    f"Cannot resolve chat {given} via account {phone}: {error_text(exc)}. "
                    "The dialog may live on another account — retry with --phone."
                )
            collected: list = []

            async def _read_messages() -> None:
                async for msg in client.iter_messages(entity, limit=limit):
                    collected.append(msg)

            try:
                await run_with_flood_wait(
                    _read_messages(), operation="seeding_live_read", phone=phone, pool=pool
                )
            except HandledFloodWaitError as exc:
                cli_error(f"Flood wait: {exc.info.detail}")
            return [build_message_from_telethon(msg, bare_channel_id(chat)) for msg in collected], chat
        except typer.Exit:
            # cli_error() from the inner paths must not be re-reported as
            # "Error reading chat" by the broad handler below (#1486,
            # mirrored from messages_read_impl).
            raise
        except Exception as exc:
            # telethon errors (TypeNotFoundError on never-collected channels,
            # #1800 review) surface as a clean CLI error, not a traceback.
            cli_error(f"Error reading chat {given} live: {error_text(exc)}")
    finally:
        if pool:
            await pool.disconnect_all()
        await db.close()


async def _load_chat_stats(config_path: str, *, chat: int, days: int) -> ChatStatistics:
    """Собранные сообщения окна → выученный профиль чата (ход stats)."""
    messages, _ = await _load_chat_profile(config_path, chat=chat, days=days)
    return compute_chat_statistics(messages, chat_channel_id=chat, window_days=days)


async def stats_impl(
    config_path: str,
    *,
    chat: int,
    days: int,
    live: bool = False,
    phone: str | None = None,
    limit: int = DEFAULT_LIVE_LIMIT,
) -> ChatStatistics:
    if live:
        messages, chat = await _fetch_live_chat_messages(config_path, chat=chat, phone=phone, limit=limit)
        stats = compute_chat_statistics(messages, chat_channel_id=chat, window_days=days)
        print(stats.model_dump_json(indent=2))
        _print_live_note(len(messages))
        return stats
    messages, registered = await _load_chat_profile(config_path, chat=chat, days=days)
    if not messages and not registered:
        cli_error(_NOT_REGISTERED_HINT.format(chat=chat))
    stats = compute_chat_statistics(messages, chat_channel_id=chat, window_days=days)
    print(stats.model_dump_json(indent=2))
    return stats


class SamplesFormat(str, Enum):
    """``seeding samples --format`` choices."""

    text = "text"
    json = "json"


def _print_block(prefix: str, body: str) -> None:
    """Первая строка за префиксом, продолжения многострочного текста — с отступом под ним."""
    lines = body.splitlines() or [""]
    print(prefix + lines[0])
    for line in lines[1:]:
        print(" " * len(prefix) + line)


def _print_window(index: int, total: int, window: ConversationWindow) -> None:
    speakers = ", ".join(window.speakers)
    print(
        f"\n=== window {index}/{total} · {window.start:%Y-%m-%d %H:%M} UTC · "
        f"{window.message_count} messages · {len(window.speakers)} speakers: {speakers} ==="
    )
    for m in window.messages:
        gap = f"+{m.gap_seconds}s" if m.gap_seconds is not None else ""
        media = f"[{m.media_type}]" if m.media_type else ""
        _print_block(f"{gap:>7}  {m.sender}: ", " ".join(part for part in (media, m.text) if part))
    if window.truncated:
        print(f"  … +{window.truncated} more message(s) in this window (raise --window)")


def _print_voices(voices: list[SenderVoice]) -> None:
    if not voices:
        return
    print(f"\n=== voices: top {len(voices)} sender(s), latest messages each ===")
    for voice in voices:
        print(f"\n--- {voice.sender} ({voice.message_count} messages) ---")
        for text in voice.samples:
            _print_block("  - ", text)


def _print_samples_text(samples: ChatSamples) -> None:
    print(
        f"Chat {samples.chat_channel_id}: {samples.message_count} messages in {samples.window_days}d, "
        f"{samples.qualifying_windows} conversation window(s) "
        f"(gap ≤ {samples.window_gap_seconds // 60} min); showing {len(samples.windows)} most recent."
    )
    if not samples.windows:
        print(
            "No conversation windows matched — widen --days, lower --min-messages/--min-speakers, "
            "or backfill history: tg-agent channel collect <chat> --full"
        )
    for i, window in enumerate(samples.windows, 1):
        _print_window(i, len(samples.windows), window)
    _print_voices(samples.voices)


async def samples_impl(
    config_path: str,
    *,
    chat: int,
    days: int,
    windows: int = 4,
    window_size: int = 20,
    senders: int = 4,
    per_sender: int = 10,
    gap_minutes: int = 10,
    min_messages: int = 6,
    min_speakers: int = 3,
    output_format: SamplesFormat = SamplesFormat.text,
    live: bool = False,
    phone: str | None = None,
    limit: int = DEFAULT_LIVE_LIMIT,
) -> ChatSamples:
    """Реальная речь чата (#1793): свежие окна разговоров дословно + голоса участников.

    Без ``--live`` — собранные сообщения БД (чат обязан быть зарегистрирован,
    точная диагностика вместо «no windows», #1800); с ``--live`` — чтение прямо
    из Telegram, ничего не записывается.
    """
    if live:
        messages, chat = await _fetch_live_chat_messages(config_path, chat=chat, phone=phone, limit=limit)
        _print_live_note(len(messages))
    else:
        messages, registered = await _load_chat_profile(config_path, chat=chat, days=days)
        if not messages and not registered:
            cli_error(_NOT_REGISTERED_HINT.format(chat=chat))
    samples = build_chat_samples(
        messages,
        chat_channel_id=chat,
        window_days=days,
        windows=windows,
        window_size=window_size,
        gap_seconds=gap_minutes * 60,
        min_messages=min_messages,
        min_speakers=min_speakers,
        senders=senders,
        per_sender=per_sender,
    )
    if output_format is SamplesFormat.json:
        print(samples.model_dump_json(indent=2))
    else:
        _print_samples_text(samples)
    return samples


#: Словарь чата для подсказки о чужих словах — вся собранная история, а не
#: окно --days (то окно — для статистики пауз).
_VOCABULARY_DAYS = 3650


def _print_transcript(rows: list[tuple[int, str, int | None, str, int | None]]) -> None:
    """Диалог как в чате: персона, пауза перед репликой, полный текст (#1793).

    Цикл построчного ревью владельца («у нас так не напишут») — обрезка
    текста в обычном ``show`` для этого не годится.
    """
    print(f"=== transcript · {len(rows)} message(s) ===")
    for position, persona, gap, text, reply_to in rows:
        meta = [
            part
            for part in (
                f"+{gap}s" if gap is not None else "",
                f"reply→#{reply_to}" if reply_to is not None else "",
            )
            if part
        ]
        head = f"  #{position} {persona} ({', '.join(meta)}): " if meta else f"  #{position} {persona}: "
        _print_block(head, text)


async def validate_impl(
    config_path: str,
    *,
    scenario_path: str,
    chat: int,
    days: int,
    start_at: datetime | None,
    transcript: bool = False,
) -> list[str]:
    _refuse_start_at_outside_window(start_at)
    scenario = _load_scenario(scenario_path)
    # Either spelling names the same chat (#2358): the scenario may carry the bare
    # id and ``--chat`` Telegram's marked form, or the other way round.
    if not same_channel_id(scenario.chat_channel_id, chat):
        cli_error(
            f"Сценарий для чата {scenario.chat_channel_id} не совпадает с --chat {chat} — "
            "валидация по чужому профилю даст неверный вердикт таймингов."
        )
    _, db = await runtime.init_db(config_path)
    try:
        messages = await load_chat_messages(db, chat, days=days)
        if not messages and not await chat_registered(db, chat):
            cli_error(_NOT_REGISTERED_HINT.format(chat=chat))
        history = await load_chat_messages(db, chat, days=_VOCABULARY_DAYS)
    finally:
        await db.close()
    stats = compute_chat_statistics(messages, chat_channel_id=chat, window_days=days)
    violations = validate_scenario(scenario, stats, start_at=start_at)
    if violations:
        _violations_error(violations)
    print("Scenario OK.")
    foreign = foreign_words(scenario, history)
    if foreign:
        print("Слова, которых в чате не было (замени словами чата или оставь осознанно):")
        for position, words in foreign.items():
            print(f"  #{position}: {', '.join(words)}")
    if transcript:
        ordered = sorted(scenario.messages, key=lambda m: m.position)
        _print_transcript(
            [(m.position, m.persona, m.delay_seconds, m.text, m.reply_to_position) for m in ordered]
        )
    return violations


_FIX_PERSONAS_ADVICE = "Назначь персонам аккаунты проекта в personas-файле и повтори."
_RECREATE_THREAD_ADVICE = (
    "Персоны записанного треда не меняются: пересоздай тред (seeding thread-create), "
    "назначив персонам аккаунты проекта."
)


async def _refuse_unsendable_persona_accounts(
    db, personas: Iterable[tuple[str, str]], *, advice: str
) -> None:
    """Отказ до записи (#2339): каждая персона — на активном аккаунте этого проекта.

    Публикатор отправляет реплику от аккаунта её персоны; номер вне хранилища
    аккаунтов — персона композера до сопоставления с реальным аккаунтом посева,
    или аккаунт проекта без «+» — не отправит ничего, а падала такая реплика
    лишь в воркере, в своё плановое время. Отказ называет номер и аккаунты
    проекта. Ту же проверку проходит ``seeding schedule`` — рельсой.
    """
    accounts = await check_persona_accounts(db, personas)
    if not accounts.unsendable:
        return
    cli_error(
        "Personas: реплику отправляет аккаунт персоны, и это должен быть активный аккаунт "
        "этого проекта. Отказ до записи — ничего не записано:\n"
        + "\n".join(
            f"  - {line}"
            for line in (*accounts.unsendable, describe_project_accounts(accounts.active_phones))
        )
        + f"\n{advice}"
    )


async def thread_create_impl(config_path: str, *, chat: int, personas_path: str, ref: str | None) -> int:
    """Создать тред посева (status=draft); personas_json = «имя → phone».

    Полные стили персон (словарь/пунктуация/окно активности) остаются в
    локальном personas-файле композера — консистентность между сессиями
    держится им; в БД хранится карта персон на аккаунты (контракт #1755).

    Персона без аккаунта проекта отказывается ДО записи (#2339): тред с таким
    номером дошёл бы до schedule, а воркер падал бы на каждой реплике.
    """
    personas = _load_personas(personas_path)
    _, db = await runtime.init_db(config_path)
    try:
        await _refuse_unsendable_persona_accounts(
            db,
            [(p.name, p.account_phone) for p in personas],
            advice=_FIX_PERSONAS_ADVICE,
        )
        thread_id = await db.repos.seeding.create_thread(
            SeedingThread(
                chat_channel_id=chat,
                personas={p.name: p.account_phone for p in personas},
                composer_run_ref=ref,
            )
        )
    finally:
        await db.close()
    print(f"Тред посева #{thread_id} создан (status=draft).")
    print(f"Дальше: seeding add scenario.json --thread {thread_id} --start-at ISO")
    return thread_id


async def add_impl(
    config_path: str,
    *,
    scenario_path: str,
    thread_id: int,
    days: int,
    start_at: datetime,
) -> list[int]:
    """Записать сценарий черновиком: строки seeding_messages со status=draft.

    Тред должен существовать и быть в draft; personas сценария — тем же
    набором, что у треда. Валидация по выученной статистике — до записи.
    Старт — внутри окна ``--start-at`` (#2368), иначе отказ до записи.
    """
    _refuse_start_at_outside_window(start_at)
    scenario = _load_scenario(scenario_path)
    _, db = await runtime.init_db(config_path)
    try:
        thread = await db.repos.seeding.get_thread(thread_id)
        if thread is None:
            cli_error(f"Тред #{thread_id} не найден.")
        if thread.status is not SeedingThreadStatus.DRAFT:
            cli_error(
                f"Тред #{thread_id} в статусе '{thread.status.value}' — сценарий "
                "пишется только в draft (апрув/планирование — у публикатора)."
            )
        if not same_channel_id(thread.chat_channel_id, scenario.chat_channel_id):
            cli_error(
                f"Сценарий для чата {scenario.chat_channel_id} не совпадает с тредом "
                f"#{thread_id} (чат {thread.chat_channel_id})."
            )
        scenario_map = {p.name: p.account_phone for p in scenario.personas}
        if scenario_map != thread.personas:
            cli_error(
                "Personas сценария не совпадают с тредом — персоны треда "
                f"{sorted(thread.personas)}, сценария {sorted(scenario_map)}."
            )
        # Тред мог быть записан до проверки его персон (#2339).
        await _refuse_unsendable_persona_accounts(
            db, scenario_map.items(), advice=_RECREATE_THREAD_ADVICE
        )
        messages = await load_chat_messages(db, scenario.chat_channel_id, days=days)
        if not messages and not await chat_registered(db, scenario.chat_channel_id):
            cli_error(_NOT_REGISTERED_HINT.format(chat=scenario.chat_channel_id))
        stats = compute_chat_statistics(
            messages, chat_channel_id=scenario.chat_channel_id, window_days=days
        )
        violations = validate_scenario(scenario, stats, start_at=start_at)
        if violations:
            _violations_error(violations)
        planned = derive_planned_schedule(scenario, start_at)
        ordered = sorted(scenario.messages, key=lambda m: m.position)
        rows = [
            SeedingMessage(
                thread_id=thread_id,
                position=m.position,
                account_phone=scenario_map[m.persona],
                persona_name=m.persona,
                text=m.text,
                reply_to_position=m.reply_to_position,
                planned_at=planned[i],
            )
            for i, m in enumerate(ordered)
        ]
        try:
            ids = await db.repos.seeding.create_messages(thread_id, rows)
        except IntegrityError:
            cli_error(
                f"Тред #{thread_id} уже содержит реплики на этих позициях "
                "(UNIQUE(thread_id, position)) — повторный add невозможен."
            )
    finally:
        await db.close()
    print(f"Записано {len(ids)} реплик в тред #{thread_id} (status=draft, planned_at по задержкам).")
    print(f"Просмотр: seeding show {thread_id}; апрув/планирование — в публикаторе.")
    return ids


async def list_impl(config_path: str, *, status: str | None, limit: int) -> None:
    limit = positive_count(limit, "--limit")
    status_enum: SeedingThreadStatus | None = None
    if status is not None:
        try:
            status_enum = SeedingThreadStatus(status)
        except ValueError:
            allowed = "|".join(s.value for s in SeedingThreadStatus)
            cli_error(f"--status: неизвестный статус {status!r} (допустимо: {allowed})")
    _, db = await runtime.init_db(config_path)
    try:
        threads = await db.repos.seeding.list_threads(limit=limit, status=status_enum)
        if not threads:
            print("No seeding threads.")
            return
        fmt = "{:<5} {:<16} {:<10} {:<12} {:<20}"
        print(fmt.format("ID", "Chat", "Status", "Sent/Total", "Personas"))
        print("-" * 70)
        for t in threads:
            progress = await db.repos.seeding.get_thread_progress(t.id or 0)
            print(
                fmt.format(
                    str(t.id),
                    str(t.chat_channel_id),
                    t.status.value,
                    f"{progress.sent}/{progress.total}",
                    ",".join(t.personas) or "-",
                )
            )
    finally:
        await db.close()


async def show_impl(config_path: str, *, thread_id: int, transcript: bool = False) -> None:
    _, db = await runtime.init_db(config_path)
    try:
        thread = await db.repos.seeding.get_thread(thread_id)
        if thread is None:
            cli_error(f"Тред #{thread_id} не найден.")
        messages = await db.repos.seeding.list_messages_for_thread(thread_id)
        progress = await db.repos.seeding.get_thread_progress(thread_id)
    finally:
        await db.close()
    personas = ", ".join(f"{name}({phone})" for name, phone in thread.personas.items()) or "-"
    print(f"Тред #{thread.id}: chat={thread.chat_channel_id} status={thread.status.value}")
    print(f"  personas: {personas}")
    if thread.composer_run_ref:
        print(f"  composer_run_ref: {thread.composer_run_ref}")
    extras = (
        f", {progress.failed} failed, {progress.cancelled} cancelled"
        if progress.failed or progress.cancelled
        else ""
    )
    print(f"  прогресс: {progress.sent}/{progress.total} sent{extras}")
    if not messages:
        print("  Реплик нет — сценарий ещё не записан (seeding add).")
        return
    if transcript:
        gaps: list[int | None] = []
        prev: SeedingMessage | None = None
        for m in messages:
            gap = (
                int((m.planned_at - prev.planned_at).total_seconds())
                if prev is not None and m.planned_at and prev.planned_at
                else None
            )
            gaps.append(gap)
            prev = m
        _print_transcript(
            [
                (m.position, m.persona_name, gap, m.text, m.reply_to_position)
                for m, gap in zip(messages, gaps, strict=False)
            ]
        )
        return
    for m in messages:
        planned = m.planned_at.strftime("%Y-%m-%d %H:%M") if m.planned_at else "-"
        reply = f" reply→#{m.reply_to_position}" if m.reply_to_position is not None else ""
        text = m.text[:60] + ("…" if len(m.text) > 60 else "")
        # Хранимая причина падения — на строке реплики (#2339): какой аккаунт
        # не отправил, видно там, куда смотрят на тред.
        reason = f"  — {m.error_text}" if m.error_text else ""
        print(f"  #{m.position:>2} [{m.status.value}] {m.persona_name} @ {planned}{reply}  {text}{reason}")


seeding_app = typer.Typer(
    no_args_is_help=True,
    help=(
        "Chat seeding: composer (samples/stats/validate/drafts, #1756/#1793) "
        "+ publisher (approve/schedule/cancel, #1757)"
    ),
)


# --------------------------------------------------------------------------- #
# Публикатор (#1757): approve / schedule / cancel / status
# --------------------------------------------------------------------------- #


async def approve_impl(config_path: str, *, thread_id: int) -> int:
    """Явное «да» владельца: тред draft→scheduled, реплики draft→approved.

    Атомарно (репозиторий): наполовину апрувнутого треда не бывает. Отправка
    ещё НЕ включается — расписание ставит отдельный ``schedule``. Тред без
    реплик отказывается ДО записи (#2356): он остаётся draft, и совет отказа
    (``seeding add``) осуществим. Персона треда без аккаунта проекта — тоже
    ДО записи (#2339): одобрять нечего, отправить это никто не сможет.
    """
    _, db = await runtime.init_db(config_path)
    try:
        thread = await db.repos.seeding.get_thread(thread_id)
        if thread is None:
            cli_error(f"Тред #{thread_id} не найден.")
        if thread.status is not SeedingThreadStatus.DRAFT:
            cli_error(
                f"Тред #{thread_id} в статусе '{thread.status.value}' — approve "
                "применим только к draft."
            )
        await _refuse_unsendable_persona_accounts(
            db, thread.personas.items(), advice=_RECREATE_THREAD_ADVICE
        )
        approved = await db.repos.seeding.approve_thread(thread_id)
        if approved is None:
            cli_error(
                f"Тред #{thread_id} не в draft — approve не применён (гонка или уже апрувнут)."
            )
        if approved == 0:
            cli_error(
                f"Тред #{thread_id} без реплик — нечего утверждать "
                "(запиши сценарий: seeding add)."
            )
    finally:
        await db.close()
    print(f"Тред #{thread_id} апрувнут: {approved} реплик approved, тред scheduled.")
    print("Дальше: явное расписание владельца — seeding schedule.")
    return approved


async def schedule_impl(config_path: str, *, thread_id: int, days: int) -> int:
    """Рельсы безопасности + постановка в расписание + постановка SEED_DUE.

    Рельсы (publishing-rails #1757): аккаунты реплик — активные аккаунты
    проекта (#2339), ссылки запрещены, минимальный зазор между аккаунтами,
    дневной лимит на аккаунт, тихие часы чата. Нарушение — отклонение всей
    постановки (CLI не надеется на валидацию композера).

    Своя SEED_DUE на каждый schedule (#1793): задача вооружается на ближайший
    ``planned_at`` всех тредов. Дедуп по типу задачи пропускал постановку, пока
    ждала задача другого треда с более поздним ``run_after``: ранний тред не
    уходил до того времени — и тогда залпом.

    Переход статусов и задача — одна транзакция (#2244): отказ или смерть
    процесса между двумя записями оставлял реплики ``scheduled`` без задачи,
    которую ни ретрай (рельсы требуют ``approved``), ни reconcile старта
    (дедуп по активной задаче более позднего срока) не восстанавливали.
    Теперь отказ откатывает обе записи — чистый ретрай проходит как обычный
    schedule; уже персистентный разрыв закрывает reconcile старта воркера.

    Аккаунты реплик судятся дважды (#2339): рельсой — до дневных счётчиков и
    загрузки истории чата, — и ещё раз под той же транзакцией, что и записи:
    за время рельсов другой CLI мог выключить аккаунт или удалить его, и тогда
    постановка откатывается целиком — реплики остаются approved, задачи нет.
    """
    _, db = await runtime.init_db(config_path)
    try:
        violations = await validate_schedule_rails(db, thread_id, days=days)
        if violations:
            _violations_error(violations)
        async with db.transaction() as conn:
            if violations := await thread_account_violations(db, thread_id):
                _violations_error(violations)
            scheduled = await db.repos.seeding.schedule_thread_messages(thread_id, conn=conn)
            if scheduled == 0:
                cli_error(
                    f"Тред #{thread_id}: ни одной реплики не поставлено в расписание "
                    "(approved без planned_at — расписание строит seeding add)."
                )
            next_at = await db.repos.seeding.earliest_scheduled_planned_at(conn=conn)
            task_id = await db.repos.tasks.create_generic_task(
                CollectionTaskType.SEED_DUE,
                title="Отправка посевных реплик (SEED_DUE)",
                run_after=next_at,
                conn=conn,
            )
        rows = await db.repos.seeding.list_messages_for_thread(thread_id)
        first_at = min(m.planned_at for m in rows if m.planned_at is not None)
    finally:
        await db.close()
    when = first_at.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    print(f"Запланировано {scheduled} реплик; первая отправка ~ {when}.")
    print(f"SEED_DUE-задача #{task_id} поставлена (воркер отправит по planned_at).")
    return scheduled


async def cancel_impl(config_path: str, *, thread_id: int) -> int:
    """Отмена треда: тред → cancelled, не-отправленные реплики → cancelled.

    Последняя scheduled-реплика ушла — её SEED_DUE-задача осиротела (#2357):
    отменяется той же транзакцией. Задача, которая ещё ждёт реплик другого
    треда, остаётся.
    """
    _, db = await runtime.init_db(config_path)
    try:
        thread = await db.repos.seeding.get_thread(thread_id)
        if thread is None:
            cli_error(f"Тред #{thread_id} не найден.")
        async with db.transaction() as conn:
            cancelled_thread, cancelled_messages = await db.repos.seeding.cancel_thread(
                thread_id, conn=conn
            )
            orphan_tasks = (
                await db.repos.seeding.cancel_orphan_chain_task(conn=conn)
                if cancelled_thread
                else 0
            )
    finally:
        await db.close()
    if not cancelled_thread:
        cli_error(
            f"Тред #{thread_id} в статусе '{thread.status.value}' — терминальный, отмена невозможна."
        )
    print(f"Тред #{thread_id} отменён; реплик отменено: {cancelled_messages}.")
    print("Реплики в 'sending'/'sent' не тронуты: полёт или уже свершившийся факт.")
    if orphan_tasks:
        print(f"SEED_DUE-задач отменено: {orphan_tasks} (scheduled-реплик не осталось).")
    return cancelled_messages


async def status_impl(config_path: str, *, thread_id: int) -> None:
    """Сводка публикатора по треду: статусы реплик, due/next, SEED_DUE-задача.

    Строка SEED_DUE говорит о задаче этого треда (#2357): активная, стреляющая
    не позже его первой planned-отправки, — с id, статусом и сроком; чужая
    более поздняя задача его не обслуживает, и тогда строка называет выход.
    """
    _, db = await runtime.init_db(config_path)
    try:
        thread = await db.repos.seeding.get_thread(thread_id)
        if thread is None:
            cli_error(f"Тред #{thread_id} не найден.")
        messages = await db.repos.seeding.list_messages_for_thread(thread_id)
        progress = await db.repos.seeding.get_thread_progress(thread_id)
        counts: dict[str, int] = {}
        for m in messages:
            counts[m.status.value] = counts.get(m.status.value, 0) + 1
        now = datetime.now(timezone.utc)
        due = sum(
            1
            for m in messages
            if m.status is SeedingMessageStatus.SCHEDULED
            and m.planned_at is not None
            and m.planned_at.astimezone(timezone.utc) <= now
        )
        next_planned = min(
            (
                m.planned_at.astimezone(timezone.utc)
                for m in messages
                if m.status is SeedingMessageStatus.SCHEDULED and m.planned_at is not None
            ),
            default=None,
        )
        seed_task_line = "нет"
        if next_planned is not None:
            covering = await db.repos.tasks.covering_task(
                CollectionTaskType.SEED_DUE, covered_by=next_planned
            )
            if covering is not None:
                when = covering.run_after or "-"
                seed_task_line = f"активна — #{covering.id} ({covering.status.value}, run_after {when})"
            else:
                seed_task_line = (
                    "нет — реплик scheduled без задачи: "
                    f"{counts[SeedingMessageStatus.SCHEDULED.value]}; "
                    "старт воркера перевзведёт цепочку"
                )
    finally:
        await db.close()
    parts = ", ".join(f"{name}: {count}" for name, count in sorted(counts.items())) or "-"
    print(f"Тред #{thread.id}: chat={thread.chat_channel_id} status={thread.status.value}")
    print(f"  прогресс: {progress.sent}/{progress.total} sent, {progress.failed} failed")
    print(f"  статусы реплик: {parts}")
    print(f"  due сейчас: {due}; следующая отправка: {next_planned or '-'}")
    print(f"  SEED_DUE-задача: {seed_task_line}")


@seeding_app.command("stats", context_settings=_NEG_ID_POSITIONAL)
def stats_command(
    ctx: typer.Context,
    chat: int = typer.Argument(
        ...,
        metavar="chat-id",
        help="Chat id: bare (1234567890) or Telegram-marked (-1001234567890); "
        "with --live a stored channel's pk names that channel (#2359)",
    ),
    days: int = typer.Option(14, "--days", min=1, max=MAX_ANALYTICS_DAYS, help="Window over collected messages"),
    live: bool = typer.Option(
        False, "--live", help="Read the last messages straight from Telegram (chat need not be registered)"
    ),
    phone: str | None = typer.Option(None, "--phone", help="Account phone for --live (default: primary account)"),
    limit: int = typer.Option(
        DEFAULT_LIVE_LIMIT, "--limit", min=1, help="Max messages for --live (flood-safe bound)"
    ),
) -> None:
    """Learn the real-chat statistics profile (JSON; timing/quiet-hours bounds + validation base)."""
    apply_startup(ctx)
    run_async(stats_impl(ctx.obj.config, chat=chat, days=days, live=live, phone=phone, limit=limit))


@seeding_app.command("samples")
def samples_command(
    ctx: typer.Context,
    chat: int = typer.Option(
        ...,
        "--chat",
        help="Chat id: bare (1234567890) or Telegram-marked (-1001234567890); "
        "with --live a stored channel's pk names that channel (#2359)",
    ),
    days: int = typer.Option(14, "--days", min=1, max=MAX_ANALYTICS_DAYS, help="Window over collected messages"),
    windows: int = typer.Option(4, "--windows", min=0, help="How many most recent conversation windows"),
    window_size: int = typer.Option(20, "--window", min=1, help="Max messages shown per window"),
    senders: int = typer.Option(4, "--senders", min=0, help="Top senders whose voices to show"),
    per_sender: int = typer.Option(10, "--per-sender", min=0, help="Latest messages per sender voice"),
    gap_minutes: int = typer.Option(
        10, "--gap-minutes", min=1, help="A pause longer than this starts a new window"
    ),
    min_messages: int = typer.Option(6, "--min-messages", min=1, help="Min messages for a window to qualify"),
    min_speakers: int = typer.Option(3, "--min-speakers", min=1, help="Min speakers for a window to qualify"),
    output_format: SamplesFormat = typer.Option(
        SamplesFormat.text, "--format", case_sensitive=False, help="text (readable) or json"
    ),
    live: bool = typer.Option(
        False, "--live", help="Read the last messages straight from Telegram (chat need not be registered)"
    ),
    phone: str | None = typer.Option(None, "--phone", help="Account phone for --live (default: primary account)"),
    limit: int = typer.Option(
        DEFAULT_LIVE_LIMIT, "--limit", min=1, help="Max messages for --live (flood-safe bound)"
    ),
) -> None:
    """Real chat speech for the composer: recent conversation windows verbatim + top-sender voices."""
    apply_startup(ctx)
    run_async(
        samples_impl(
            ctx.obj.config,
            chat=chat,
            days=days,
            windows=windows,
            window_size=window_size,
            senders=senders,
            per_sender=per_sender,
            gap_minutes=gap_minutes,
            min_messages=min_messages,
            min_speakers=min_speakers,
            output_format=output_format,
            live=live,
            phone=phone,
            limit=limit,
        )
    )


@seeding_app.command("validate")
def validate_command(
    ctx: typer.Context,
    scenario_path: str = typer.Argument(..., metavar="scenario.json"),
    chat: int = typer.Option(
        ...,
        "--chat",
        help="Chat id, bare (1234567890) or Telegram-marked (-1001234567890): its stats validate the timing",
    ),
    days: int = typer.Option(14, "--days", min=1, max=MAX_ANALYTICS_DAYS, help="Window over collected messages"),
    start_at: str | None = typer.Option(
        None,
        "--start-at",
        help=f"ISO datetime (naive = UTC) — enables the quiet-hour checks; {_START_AT_WINDOW_HELP}",
    ),
    transcript: bool = typer.Option(
        False,
        "--transcript",
        help="Also render the dialogue (persona, pause, full text) for the owner's line-by-line review",
    ),
) -> None:
    """Validate a scenario against the learned chat profile; exit 1 on violations.

    Words the chat's members never wrote are listed as a hint (exit code stays 0).
    """
    scenario_path = caller_path(scenario_path)  # caller-relative, pre-chdir (#1959)
    apply_startup(ctx)
    run_async(
        validate_impl(
            ctx.obj.config,
            scenario_path=scenario_path,
            chat=chat,
            days=days,
            start_at=_parse_start_at(start_at) if start_at else None,
            transcript=transcript,
        )
    )


@seeding_app.command("thread-create")
def thread_create_command(
    ctx: typer.Context,
    chat: int = typer.Option(..., "--chat", help="Telegram chat id to seed"),
    personas_path: str = typer.Option(..., "--personas", metavar="personas.json"),
    ref: str | None = typer.Option(None, "--ref", help="Composer run reference (provenance)"),
) -> None:
    """Create a draft seeding thread (personas map «name → phone»)."""
    personas_path = caller_path(personas_path)  # caller-relative, pre-chdir (#1959)
    apply_startup(ctx)
    run_async(thread_create_impl(ctx.obj.config, chat=chat, personas_path=personas_path, ref=ref))


@seeding_app.command("add")
def add_command(
    ctx: typer.Context,
    scenario_path: str = typer.Argument(..., metavar="scenario.json"),
    thread_id: int = typer.Option(..., "--thread", help="Seeding thread id from `seeding thread-create`"),
    days: int = typer.Option(14, "--days", min=1, max=MAX_ANALYTICS_DAYS, help="Stats window for scenario validation"),
    start_at: str = typer.Option(
        ...,
        "--start-at",
        help=f"ISO datetime (naive = UTC): base of the planned_at schedule; {_START_AT_WINDOW_HELP}",
    ),
) -> None:
    """Validate the scenario and record it as draft rows with a planned schedule."""
    scenario_path = caller_path(scenario_path)  # caller-relative, pre-chdir (#1959)
    apply_startup(ctx)
    run_async(
        add_impl(
            ctx.obj.config,
            scenario_path=scenario_path,
            thread_id=thread_id,
            days=days,
            start_at=_parse_start_at(start_at),
        )
    )


@seeding_app.command("list")
def list_command(
    ctx: typer.Context,
    status: str | None = typer.Option(None, "--status", help="Filter by thread status"),
    limit: int = typer.Option(50, "--limit", min=1, max=MAX_CLI_LIMIT, help="Max rows"),
) -> None:
    """List seeding threads with sent/total progress (fresh first)."""
    apply_startup(ctx)
    run_async(list_impl(ctx.obj.config, status=status, limit=limit))


@seeding_app.command("show")
def show_command(
    ctx: typer.Context,
    thread_id: int = typer.Argument(..., metavar="thread-id"),
    transcript: bool = typer.Option(
        False,
        "--transcript",
        help="Render the dialogue (persona, pause, full text) instead of the truncated list",
    ),
) -> None:
    """Show a seeding thread with its scheduled draft messages."""
    apply_startup(ctx)
    run_async(show_impl(ctx.obj.config, thread_id=thread_id, transcript=transcript))


@seeding_app.command("approve")
def approve_command(
    ctx: typer.Context,
    thread_id: int = typer.Argument(..., metavar="thread-id"),
) -> None:
    """Owner's explicit YES: thread draft→scheduled, messages draft→approved (no sending yet)."""
    apply_startup(ctx)
    run_async(approve_impl(ctx.obj.config, thread_id=thread_id))


@seeding_app.command("schedule")
def schedule_command(
    ctx: typer.Context,
    thread_id: int = typer.Argument(..., metavar="thread-id"),
    days: int = typer.Option(14, "--days", min=1, max=MAX_ANALYTICS_DAYS, help="Stats window for the quiet-hours rail"),
) -> None:
    """Safety rails + put the approved scenario on the schedule (enqueues SEED_DUE)."""
    apply_startup(ctx)
    run_async(schedule_impl(ctx.obj.config, thread_id=thread_id, days=days))


@seeding_app.command("cancel")
def cancel_command(
    ctx: typer.Context,
    thread_id: int = typer.Argument(..., metavar="thread-id"),
) -> None:
    """Cancel a thread: unsent messages → cancelled (sending/sent untouched)."""
    apply_startup(ctx)
    run_async(cancel_impl(ctx.obj.config, thread_id=thread_id))


@seeding_app.command("status")
def status_command(
    ctx: typer.Context,
    thread_id: int = typer.Argument(..., metavar="thread-id"),
) -> None:
    """Publisher summary: message statuses, due-now count, next send, SEED_DUE task."""
    apply_startup(ctx)
    run_async(status_impl(ctx.obj.config, thread_id=thread_id))
