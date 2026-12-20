"""Offline evidence of the seeding gates on a SYNTHETIC example (#1793, epic #1751).

``tests/fixtures/seeding/`` is hand-written: invented speakers, lines and ids,
placeholder phones — no collected conversation, no real person. The whole chain
runs here through the production Typer app (the command functions behind
``tg-agent seeding …``) in a throwaway project root: the root resolution and
the config load are real, the DB is the stand's own SQLite opened once per test
(a real process re-runs the schema init on every command), and the SEED_DUE run
goes to a fake transport with the contract of ``TelegramActionService.send_message``
on a simulated clock. No Telegram, no account.
"""

from __future__ import annotations

import asyncio
import json
import os
import shutil
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest
from typer.testing import CliRunner

import tg_agent.cli.typer_commands  # noqa: F401  (attaches commands to ``app``)
from tg_agent.cli.commands import seeding as seeding_cli
from tg_agent.cli.typer_app import app
from tg_agent.config import load_config
from tg_agent.database import Database
from tg_agent.models import Account, Channel, CollectionTaskStatus, Message, SeedingMessage, SeedingThread
from tg_agent.services import seeding_publisher
from tg_agent.services.seeding_publisher import SeedingPublisherService
from tg_agent.services.telegram_actions import TelegramActionClientUnavailableError

#: Integration by declaration: the stand is a real file-backed SQLite behind the real config load and
#: the production CLI, and the heuristics look at each test's own fixtures and body — not into the fixture.
pytestmark = pytest.mark.integration

FIXTURES = Path(__file__).parent / "fixtures" / "seeding"
BARE_CHAT_ID = 1900000001
CHAT = str(-1001900000001)  # the Telegram-marked spelling of the bare id the fixture is stored under
#: The fixture dates are fixed (Nov–Dec 2026): read the whole history.
DAYS = "3650"
#: The suite's key (root conftest): its derivation is computed once per worker.
SECRET = "test-session-encryption-key"

SCENARIO = json.loads((FIXTURES / "synthetic_scenario.json").read_text(encoding="utf-8"))
PERSONAS = [m["persona"] for m in SCENARIO["messages"]]
TEXTS = [m["text"] for m in SCENARIO["messages"]]
DELAYS = [m["delay_seconds"] for m in SCENARIO["messages"]]
PHONES: dict[str, str] = {p["name"]: p["account_phone"] for p in SCENARIO["personas"]}

runner = CliRunner()


class _FakeTransport:
    """Contract of ``TelegramActionService.send_message``: records the calls, invents message ids."""

    def __init__(self):
        self.calls: list[dict] = []
        self._next_id = 5000

    async def send_message(
        self, *, phone, recipient, text, link_preview=False, reply_to=None, source="unknown", ref=None
    ):
        self._next_id += 1
        self.calls.append({"phone": phone, "text": text, "reply_to": reply_to})
        return SimpleNamespace(phone=phone, message_id=self._next_id)


@pytest.fixture
def stand(tmp_path, monkeypatch):
    """Throwaway project: own config/DB holding the synthetic chat; the caller's files next door."""
    root, caller = tmp_path / "root", tmp_path / "caller"
    (root / "data").mkdir(parents=True)
    caller.mkdir()
    db_path = root / "data" / "tg_search.db"
    (root / "config.yaml").write_text(f"database:\n  path: {db_path}\n", encoding="utf-8")
    monkeypatch.setenv("TG_AGENT_ROOT", str(root))
    monkeypatch.setenv("TGCF_DISABLE_TEST_DB_FALLBACK", "1")
    (tmp_path / "home").mkdir()
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    for name in ("scenario.json", "personas.json"):
        shutil.copy(FIXTURES / f"synthetic_{name}", caller / name)

    db = Database(str(db_path), session_encryption_secret=SECRET)
    try:
        asyncio.run(_load_synthetic_chat(db))
    except BaseException:
        asyncio.run(db.close())
        raise
    close = db.close

    async def init_db(config_path: str):
        """What ``runtime.init_db`` does, minus the per-command schema init: the real config load,
        and it names this stand's DB."""
        config = load_config(config_path)
        assert config.database.path == str(db_path)
        return config, db

    async def keep_open() -> None:
        """A command closes what it opened; the stand lends one connection to the whole chain."""

    monkeypatch.setattr(seeding_cli.runtime, "init_db", init_db)
    monkeypatch.setattr(db, "close", keep_open)
    yield SimpleNamespace(caller=caller, db=db, db_path=db_path, transport=_FakeTransport())
    asyncio.run(close())


async def _load_synthetic_chat(db: Database) -> None:
    """The stand-in for a collection and for the project's accounts: the fixture history goes in
    through the repository, and the personas' placeholder numbers become the project's three
    accounts — the rows the pool connects and the publisher sends from (#2339)."""
    await db.initialize()
    for phone in PHONES.values():
        await db.repos.accounts.add_account(
            Account(phone=phone, session_string="synthetic-no-session")
        )
    await db.repos.channels.add_channel(
        Channel(channel_id=BARE_CHAT_ID, title="СИНТЕТИЧЕСКИЙ чат (вымышленные участники)", channel_type="supergroup")
    )
    for line in (FIXTURES / "synthetic_chat.jsonl").read_text(encoding="utf-8").splitlines():
        row = json.loads(line)
        if "_meta" not in row:
            await db.repos.messages.insert_message(
                Message(
                    channel_id=BARE_CHAT_ID,
                    message_id=row["message_id"],
                    date=datetime.fromisoformat(row["date"]),
                    text=row["text"],
                    sender_id=row["sender_id"],
                    sender_name=row["sender_name"],
                    sender_kind="user",
                    message_kind="regular",
                )
            )


def _cli(stand, *args: str):
    """One invocation as a fresh process makes it: from the caller's directory, files by relative name."""
    os.chdir(stand.caller)
    return runner.invoke(app, list(args))


def _ok(result) -> str:
    """stdout of a successful invocation."""
    assert result.exit_code == 0, result.output
    return result.stdout


def _refused(result) -> str:
    """stderr of a failed one: exit 1, the reason on stderr, stdout left to results."""
    assert result.exit_code == 1, result.output
    assert result.stdout == ""
    return result.stderr


def _samples(stand, *extra: str) -> str:
    return _ok(_cli(stand, "seeding", "samples", "--chat", CHAT, "--days", DAYS, *extra))


def _validate(stand, name: str, start: str):
    return _cli(stand, "seeding", "validate", name, "--chat", CHAT, "--days", DAYS, "--start-at", start)


def _iso(start: datetime) -> str:
    """``--start-at`` as the composer passes it: naive ISO minutes, read as UTC."""
    return f"{start:%Y-%m-%dT%H:%M}"


def _next_utc(hour: int) -> datetime:
    """The first ``hour``:00 UTC at least 30 minutes ahead (10, 11 and 20 are active hours in the fixture)."""
    now = datetime.now(timezone.utc)
    start = now.replace(hour=hour, minute=0, second=0, microsecond=0)
    if start - now < timedelta(minutes=30):
        start += timedelta(days=1)
    return start


def _last_utc(hour: int) -> datetime:
    """The latest ``hour``:00 UTC at least 40 minutes ago — the whole dialogue is overdue by then."""
    now = datetime.now(timezone.utc)
    start = now.replace(hour=hour, minute=0, second=0, microsecond=0)
    if now - start < timedelta(minutes=40):
        start -= timedelta(days=1)
    return start


def _planned(start: datetime) -> list[datetime]:
    """planned_at of every replica: the start plus the cumulative delays."""
    return [start + timedelta(seconds=sum(DELAYS[: i + 1])) for i in range(len(DELAYS))]


def _with_link(scenario: dict) -> None:
    scenario["messages"][3]["text"] += " https://example.com"


def _with_machine_delay(scenario: dict) -> None:
    scenario["messages"][2]["delay_seconds"] = 3


def _with_fixed_cadence(scenario: dict) -> None:
    for index, delay in ((1, 100), (2, 101), (3, 99)):
        scenario["messages"][index]["delay_seconds"] = delay


def _scenario_file(stand, name: str, break_it=None) -> str:
    scenario = json.loads(json.dumps(SCENARIO))
    if break_it:
        break_it(scenario)
    (stand.caller / name).write_text(json.dumps(scenario, ensure_ascii=False), encoding="utf-8")
    return name


def _create(stand) -> int:
    result = _cli(stand, "seeding", "thread-create", "--chat", CHAT, "--personas", "personas.json")
    return int(_ok(result).split("#")[1].split()[0])


def _add(stand, thread_id: int, start: datetime, scenario: str = "scenario.json"):
    return _cli(
        stand, "seeding", "add", scenario, "--thread", str(thread_id),
        "--start-at", f"{start:%Y-%m-%dT%H:%M}", "--days", DAYS,
    )


def _approved(stand, start: datetime) -> int:
    """A thread at the gate: recorded, then approved by the owner's YES."""
    thread_id = _create(stand)
    _ok(_add(stand, thread_id, start))
    _ok(_cli(stand, "seeding", "approve", str(thread_id)))
    return thread_id


def _schedule(stand, thread_id: int):
    return _cli(stand, "seeding", "schedule", str(thread_id), "--days", DAYS)


def _rows(stand, thread_id: int):
    return asyncio.run(stand.db.repos.seeding.list_messages_for_thread(thread_id))


def _thread_status(stand, thread_id: int) -> str:
    """The thread's status as the store holds it."""
    return asyncio.run(stand.db.repos.seeding.get_thread(thread_id)).status.value


def _seed_due_tasks(stand) -> list[dict]:
    async def _go() -> list[dict]:
        cur = await stand.db.db.execute(
            "SELECT id, status, run_after FROM collection_tasks WHERE task_type = 'seed_due' ORDER BY id"
        )
        return [dict(row) for row in await cur.fetchall()]

    return asyncio.run(_go())


def _tick(stand, now: datetime) -> list[dict] | None:
    """One worker iteration at ``now``: claim the due SEED_DUE task as the dispatcher does, run the
    publisher against the fake transport, complete the task. ``None`` — no task was due."""
    transport = stand.transport

    async def _go() -> list[dict] | None:
        before = len(transport.calls)
        task = await stand.db.repos.tasks.claim_next_due_generic_task(now, ["seed_due"])
        if task is None:
            return None
        sent = await SeedingPublisherService(stand.db, transport).run_due(now=now)
        await stand.db.repos.tasks.update_collection_task(
            task.id, CollectionTaskStatus.COMPLETED, messages_collected=sent
        )
        return transport.calls[before:]

    return asyncio.run(_go())


#: The drain's clock step: longer than any catch-up gap (pacing caps one at ten minutes, #2357).
_DRAIN_STEP = timedelta(minutes=11)


def _drain(stand, now: datetime) -> list[dict]:
    """Every iteration the plan still holds from ``now`` on: one replica per run, the clock stepping
    to the next one — a worker that came back late catches up without a burst (#2357)."""
    calls: list[dict] = []
    for _ in range(64):
        batch = _tick(stand, now)
        if batch is None:
            return calls
        calls.extend(batch)
        now += _DRAIN_STEP
    raise AssertionError("SEED_DUE tasks never ran out")


# --------------------------------------------------------------------------- #
# Preview: real speech windows, learned profile, dialogue transcript
# --------------------------------------------------------------------------- #


def test_samples_and_stats_preview_the_synthetic_speech(stand):
    shown = _samples(stand, "--windows", "2", "--per-sender", "2")

    assert "56 messages in 3650d, 7 conversation window(s)" in shown
    assert "=== window 1/2 · 2026-12-05 19:05 UTC · 10 messages · 4 speakers: Плюша, Кант, Шурш, Мота ===" in shown
    assert "--- Мота (16 messages) ---" in shown

    payload = json.loads(_samples(stand, "--windows", "2", "--format", "json"))

    assert [w["message_count"] for w in payload["windows"]] == [10, 6]
    assert [(v["sender"], v["message_count"]) for v in payload["voices"]] == [
        ("Мота", 16), ("Шурш", 15), ("Плюша", 13), ("Кант", 12),
    ]

    stats = json.loads(_ok(_cli(stand, "seeding", "stats", CHAT, "--days", DAYS)))

    assert stats["quiet_hours"] == [0, 1, 2, 3, 4, 5, 6, 7, 9, 12, 13, 14, 16, 18, 22, 23]
    assert (stats["gaps_seconds"]["p25"], stats["gaps_seconds"]["p75"]) == (42.5, 212.0)


def test_validate_renders_the_dialogue_and_the_foreign_word_hint(stand):
    start = _iso(_next_utc(10))  # inside the --start-at window (#2368), an active hour
    clean = _ok(_validate(stand, "scenario.json", start))

    assert clean.startswith("Scenario OK.\n")
    assert "  #6: перебрался\n" in clean  # a word the chat never wrote: a hint, exit code stays 0

    transcript = _cli(
        stand, "seeding", "validate", "scenario.json", "--chat", CHAT, "--days", DAYS,
        "--start-at", start, "--transcript",
    )

    assert transcript.stderr == ""
    assert "=== transcript · 8 message(s) ===" in _ok(transcript)
    assert "  #1 Шурш (+43s): мота пришёл с подушкой, как обещал\n" in transcript.stdout
    assert "  #8 Мота (+103s, reply→#7): поэтому и вторая, коту тоже положу\n" in transcript.stdout


def test_validate_refuses_a_broken_scenario(stand):
    active, quiet = _iso(_next_utc(10)), _iso(_next_utc(9))  # 09 UTC is quiet in the fixture
    cases = [
        (_with_link, active, "ссылки в посевах запрещены"),
        (_with_machine_delay, active, "машинно"),
        (_with_fixed_cadence, active, "почти равны"),
        (None, quiet, "тихие часы"),
    ]
    refusals = [
        _validate(stand, _scenario_file(stand, f"broken-{index}.json", break_it), start)
        for index, (break_it, start, _) in enumerate(cases)
    ]

    for result, (_, _, reason) in zip(refusals, cases, strict=True):
        assert "Scenario INVALID" in _refused(result) and reason in result.stderr


def test_validate_and_add_refuse_a_start_at_outside_the_window(stand):
    """The issue's steps (#2368), at the fixture's active hour: a start in 2020 and in 2099 answered
    `Scenario OK.` with exit 0, and `add` recorded the draft — a draft the publisher's past rail
    refuses at `schedule`. Both commands refuse the start itself now: exit 1, nothing on stdout,
    the reason naming the start and both bounds of the window (5 minutes back, 30 days ahead);
    nothing is written."""
    thread_id = _create(stand)

    for start, side in (("2020-01-01T10:30:00+00:00", "в прошлом"), ("2099-01-01T10:30:00+00:00", "в будущем")):
        refused = _refused(_validate(stand, "scenario.json", start))

        shown = f"--start-at {start[:16].replace('T', ' ')} UTC вне окна посева ({side})"
        assert refused.startswith(shown)
        assert "5 мин" in refused and "30 дней" in refused

        refused = _refused(_add(stand, thread_id, datetime.fromisoformat(start)))

        assert "вне окна посева" in refused and "Scenario" not in refused
        assert _rows(stand, thread_id) == []
        assert _thread_status(stand, thread_id) == "draft"

    # Inside the window nothing changes: the same thread takes the scenario at a start ahead.
    start = _next_utc(10)
    added = _ok(_add(stand, thread_id, start))

    assert added.startswith(f"Записано 8 реплик в тред #{thread_id} (status=draft, planned_at по задержкам).")
    assert [r.planned_at for r in _rows(stand, thread_id)] == _planned(start)


# --------------------------------------------------------------------------- #
# Draft → approve → schedule: nothing moves without the two explicit steps
# --------------------------------------------------------------------------- #


def test_add_records_the_draft_only_after_validation(stand):
    start = _next_utc(10)
    thread_id = _create(stand)

    refused = _add(stand, thread_id, start, _scenario_file(stand, "link.json", _with_link))

    assert "ссылки" in _refused(refused)
    assert _rows(stand, thread_id) == []

    added = _ok(_add(stand, thread_id, start))

    assert added.startswith(f"Записано 8 реплик в тред #{thread_id} (status=draft, planned_at по задержкам).")
    rows = _rows(stand, thread_id)
    assert [(r.status.value, r.reply_to_position) for r in rows] == [
        ("draft", None), ("draft", 1), ("draft", None), ("draft", None),
        ("draft", 4), ("draft", 5), ("draft", None), ("draft", 7),
    ]
    assert [r.planned_at for r in rows] == _planned(start)

    shown = _ok(_cli(stand, "seeding", "show", str(thread_id), "--transcript"))

    assert "=== transcript · 8 message(s) ===" in shown
    assert "  #6 Шурш (+261s, reply→#5): ты на полу уснул, кот на поле перебрался\n" in shown


def test_nothing_moves_before_approve_and_schedule(stand):
    start = _next_utc(10)
    thread_id = _create(stand)
    _ok(_add(stand, thread_id, start))
    late = start + timedelta(hours=1)  # by this time the whole dialogue would be due

    assert _tick(stand, late) is None  # a draft is no due work: the dispatcher finds no task

    assert "после approve" in _refused(_schedule(stand, thread_id))
    _ok(_cli(stand, "seeding", "approve", str(thread_id)))

    assert _tick(stand, late) is None  # approved is not scheduled
    assert _seed_due_tasks(stand) == []  # no SEED_DUE without an explicit `schedule`
    assert stand.transport.calls == []

    status = _ok(_cli(stand, "seeding", "status", str(thread_id)))

    assert "статусы реплик: approved: 8" in status
    assert "SEED_DUE-задача: нет" in status


def test_approve_of_a_thread_without_a_scenario_is_refused_before_the_write(stand):
    """The comment's variant (#2356): `seeding approve` on a thread with no replicas refused only
    after its transaction — the thread turned `scheduled` with zero replicas, the refusal's own
    advice (`seeding add`) was refused in its turn, and `seeding cancel` was the only way out."""
    thread_id = _create(stand)

    refused = _refused(_cli(stand, "seeding", "approve", str(thread_id)))

    assert "нечего утверждать (запиши сценарий: seeding add)." in refused
    assert _thread_status(stand, thread_id) == "draft"

    # The advice the refusal gives holds: the scenario goes in, and the approve passes.
    _ok(_add(stand, thread_id, _next_utc(10)))
    approved = _ok(_cli(stand, "seeding", "approve", str(thread_id)))

    assert approved.startswith(f"Тред #{thread_id} апрувнут: 8 реплик approved, тред scheduled.")
    assert _thread_status(stand, thread_id) == "scheduled"


def _rows_past_the_composer(
    stand,
    replicas: list[tuple[str, str, datetime]],
    *,
    chat: int = BARE_CHAT_ID,
    phones: dict[str, str] | None = None,
) -> int:
    """A thread whose ``(persona, text, planned_at)`` rows went straight to the store — the
    only way a set the composer refuses can reach the schedule rails. ``phones`` gives a persona
    a number other than the fixture's: one nobody mapped to an account of the project (#2339)."""
    numbers: dict[str, str] = phones or {}
    thread = SeedingThread(
        chat_channel_id=chat,
        personas={persona: numbers.get(persona, PHONES[persona]) for persona, _, _ in replicas},
    )

    async def _write() -> int:
        thread_id = await stand.db.repos.seeding.create_thread(thread)
        await stand.db.repos.seeding.create_messages(
            thread_id,
            [
                SeedingMessage(
                    thread_id=thread_id, position=position, account_phone=numbers.get(persona, PHONES[persona]),
                    persona_name=persona, text=text, planned_at=planned_at,
                )
                for position, (persona, text, planned_at) in enumerate(replicas, start=1)
            ],
        )
        return thread_id

    return asyncio.run(_write())


def _approved_rows_past_the_composer(stand, replicas: list[tuple[str, str, datetime]], **kwargs) -> int:
    """The same thread, approved through the command: what stands at the schedule rails."""
    thread_id = _rows_past_the_composer(stand, replicas, **kwargs)
    _ok(_cli(stand, "seeding", "approve", str(thread_id)))
    return thread_id


def test_schedule_rails_refuse_the_whole_scheduling(stand):
    # The composer refuses an overdue start itself (#2368): 40 minutes back lies outside the
    # --start-at window, so the overdue thread is recorded past the composer — the rail below
    # shares its tolerance with that window.
    overdue_start = _last_utc(11)
    thread_id = _create(stand)

    assert "вне окна посева" in _refused(_add(stand, thread_id, overdue_start))
    assert _rows(stand, thread_id) == []

    overdue = _approved_rows_past_the_composer(
        stand, list(zip(PERSONAS, TEXTS, _planned(overdue_start), strict=True))
    )

    assert "записи уйдут залпом" in _refused(_schedule(stand, overdue))
    assert [r.status.value for r in _rows(stand, overdue)] == ["approved"] * 8
    assert _drain(stand, datetime.now(timezone.utc) + timedelta(hours=1)) == []

    # Past the composer, one thread per rail: the composer already refuses each of these on its own.
    soon = _next_utc(10) + timedelta(minutes=30)  # an active hour, in the future
    quiet = soon.replace(hour=9)  # 09 UTC is quiet in the fixture
    if quiet - datetime.now(timezone.utc) < timedelta(minutes=30):
        quiet += timedelta(days=1)
    rails = [
        ("ссылки в посевах запрещены", [("Шурш", TEXTS[0] + " https://example.com", soon)]),
        ("зазор между аккаунтами", [("Шурш", TEXTS[0], soon), ("Мота", TEXTS[1], soon + timedelta(seconds=10))]),
        ("тихие часы чата", [("Шурш", TEXTS[0], quiet)]),
        ("дневного лимита", [("Шурш", f"{TEXTS[0]} {count}", soon + timedelta(minutes=count)) for count in range(13)]),
    ]
    for reason, replicas in rails:
        thread_id = _approved_rows_past_the_composer(stand, replicas)

        assert reason in _refused(_schedule(stand, thread_id)), reason
        assert {r.status.value for r in _rows(stand, thread_id)} == {"approved"}, reason

    unregistered = _approved_rows_past_the_composer(stand, [("Шурш", TEXTS[0], soon)], chat=777000)

    assert "не зарегистрирован в channels" in _refused(_schedule(stand, unregistered))
    assert _seed_due_tasks(stand) == []  # none of it was put on the schedule
    assert stand.transport.calls == []


# --------------------------------------------------------------------------- #
# A persona's account must be an account of the project (#2339)
# --------------------------------------------------------------------------- #

#: A persona the owner has not mapped to a real seeding account yet — the shape the composer's
#: personas have before that mapping.
UNMAPPED_PHONE = "+79000000009"
UNMAPPED_LINE = f"аккаунт {UNMAPPED_PHONE} (Мота) — не аккаунт этого проекта"


def _personas_file(stand, name: str, *personas: tuple[str, str]) -> str:
    (stand.caller / name).write_text(
        json.dumps([{"name": who, "account_phone": phone} for who, phone in personas], ensure_ascii=False),
        encoding="utf-8",
    )
    return name


def test_a_persona_account_that_is_no_account_of_the_project_is_refused_before_any_write(stand):
    """The issue's steps and its comment (#2339): the personas name a number that is not an account
    of the project. Every step used to pass — the thread, the replicas, approve, schedule with its
    SEED_DUE task — and the worker failed each replica at its time with `client unavailable`. The
    number is refused where it is first written, with the project's accounts named."""
    project = ", ".join(sorted(PHONES.values()))

    unmapped = _personas_file(stand, "unmapped.json", ("Шурш", PHONES["Шурш"]), ("Мота", UNMAPPED_PHONE))

    refused = _refused(_cli(stand, "seeding", "thread-create", "--chat", CHAT, "--personas", unmapped))

    assert UNMAPPED_LINE in refused
    assert f"аккаунты проекта: {project}" in refused
    assert "No seeding threads." in _ok(_cli(stand, "seeding", "list"))

    # The comment's variant: the project's own account, spelled without the plus.
    bare = _personas_file(
        stand, "bare.json", ("Шурш", PHONES["Шурш"]), ("Мота", PHONES["Мота"].lstrip("+"))
    )

    refused = _refused(_cli(stand, "seeding", "thread-create", "--chat", CHAT, "--personas", bare))

    assert f"аккаунт {PHONES['Мота'].lstrip('+')} (Мота) — не аккаунт этого проекта" in refused
    assert f"в проекте есть {PHONES['Мота']}" in refused
    assert "No seeding threads." in _ok(_cli(stand, "seeding", "list"))

    # A thread recorded before the check: the owner's YES and the schedule refuse it the same way.
    recorded = _rows_past_the_composer(
        stand, [("Мота", TEXTS[0], _next_utc(10))], phones={"Мота": UNMAPPED_PHONE}
    )

    assert UNMAPPED_LINE in _refused(_cli(stand, "seeding", "approve", str(recorded)))
    assert _thread_status(stand, recorded) == "draft"
    asyncio.run(stand.db.repos.seeding.approve_thread(recorded))  # past the approve gate
    refused = _refused(_schedule(stand, recorded))

    assert "Scenario INVALID" in refused and UNMAPPED_LINE in refused
    assert f"аккаунты проекта: {project}" in refused
    assert [r.status.value for r in _rows(stand, recorded)] == ["approved"]
    assert _seed_due_tasks(stand) == []  # nothing is armed for a number that cannot send
    assert stand.transport.calls == []


def test_a_thread_armed_before_the_check_fails_its_replica_naming_the_account(stand, monkeypatch):
    """What the issue saw at the planned time (#2339), for a thread armed before these gates
    existed: the worker's run fails the replica, and the stored reason — shown by `seeding show` —
    names the account that was missing instead of the bare `client unavailable`."""

    async def no_client(**kwargs):
        raise TelegramActionClientUnavailableError("client unavailable")

    monkeypatch.setattr(stand.transport, "send_message", no_client)
    start = _next_utc(10)
    recorded = _rows_past_the_composer(
        stand, [("Мота", TEXTS[0], start)], phones={"Мота": UNMAPPED_PHONE}
    )
    asyncio.run(stand.db.repos.seeding.approve_thread(recorded))
    asyncio.run(stand.db.repos.seeding.schedule_thread_messages(recorded))

    sent = asyncio.run(
        SeedingPublisherService(stand.db, stand.transport).run_due(now=start + timedelta(seconds=1))
    )

    assert sent == 0
    (row,) = _rows(stand, recorded)
    assert (row.status.value, row.error_text) == ("failed", f"{UNMAPPED_LINE} (client unavailable)")
    status = _ok(_cli(stand, "seeding", "status", str(recorded)))
    assert "status=failed" in status and "0/1 sent, 1 failed" in status
    shown = _ok(_cli(stand, "seeding", "show", str(recorded)))
    assert f"{UNMAPPED_LINE} (client unavailable)" in shown


def test_schedule_reads_the_accounts_again_under_its_write_after_a_toggle_past_the_rails(
    stand, monkeypatch
):
    """The review of #2339: the rails judge the accounts before the daily counts and the chat
    history load. Another CLI switched a persona's account off in between — its own connection,
    committed before the schedule's transaction. The write reads the accounts again under its
    own BEGIN IMMEDIATE: the command refuses, the replicas stay `approved`, nothing is armed."""
    thread_id = _approved(stand, _next_utc(10))
    learn = seeding_publisher._learn_chat_stats
    persona = SCENARIO["messages"][-1]["persona"]
    phone = PHONES[persona]
    switched = []

    async def learn_while_another_cli_switches_the_account(*args, **kwargs):
        """The rails' work after their account check — and the toggle that lands meanwhile, as
        `account toggle` writes it: the project's own switch, a human decision."""
        other = Database(str(stand.db_path), session_encryption_secret=SECRET)
        try:
            await other.initialize()
            account = next(a for a in await other.repos.accounts.get_account_summaries() if a.phone == phone)
            assert account.id is not None
            switched.append(
                await other.repos.accounts.set_account_active(account.id, False, origin="human", actor="cli")
            )
        finally:
            await other.close()
        return await learn(*args, **kwargs)

    monkeypatch.setattr(seeding_publisher, "_learn_chat_stats", learn_while_another_cli_switches_the_account)

    refused = _refused(_schedule(stand, thread_id))

    assert switched == [1]
    assert "Scenario INVALID" in refused
    assert f"аккаунт {phone} ({persona}) — аккаунт проекта выключен" in refused
    assert f"аккаунты проекта: {', '.join(sorted(set(PHONES.values()) - {phone}))}" in refused
    assert [r.status.value for r in _rows(stand, thread_id)] == ["approved"] * 8
    assert _thread_status(stand, thread_id) == "scheduled"
    assert _seed_due_tasks(stand) == []  # nothing is armed for an account that cannot send
    assert stand.transport.calls == []


def test_the_dialogue_goes_out_when_due_in_order_with_its_reply_chain(stand):
    start = _next_utc(10)
    planned = _planned(start)
    thread_id = _approved(stand, start)

    scheduled = _ok(_schedule(stand, thread_id))

    assert scheduled.startswith(f"Запланировано 8 реплик; первая отправка ~ {planned[0]:%Y-%m-%d %H:%M} UTC.\n")
    assert f"SEED_DUE-задача #{_seed_due_tasks(stand)[0]['id']} поставлена" in scheduled
    assert [task["run_after"] for task in _seed_due_tasks(stand)] == [planned[0].isoformat()]
    assert [r.status.value for r in _rows(stand, thread_id)] == ["scheduled"] * 8

    assert _tick(stand, planned[0] - timedelta(seconds=1)) is None  # nothing before the plan
    assert _tick(stand, planned[0] + timedelta(seconds=1)) == [
        {"phone": PHONES["Шурш"], "text": TEXTS[0], "reply_to": None},
    ]
    assert _tick(stand, planned[0] + timedelta(seconds=1)) is None  # a repeated tick sends nothing twice
    assert _tick(stand, planned[1] + timedelta(seconds=1)) == [
        {"phone": PHONES["Мота"], "text": TEXTS[1], "reply_to": 5001},
    ]

    # A worker that comes back late sends what is due by then one replica per run, each planned gap
    # re-applied (at least 20 s, at most 10 min) — never back-to-back (#2357); the dialogue's
    # order and the reply chain hold.
    late = planned[7] + timedelta(minutes=1)
    assert [(c["text"], c["reply_to"]) for c in _tick(stand, late) or []] == [(TEXTS[2], None)]
    assert [t["run_after"] for t in _seed_due_tasks(stand) if t["status"] == "pending"] == [
        (late + (planned[3] - planned[2])).isoformat()
    ]
    clock = late
    for index, text, reply_to in (
        (3, TEXTS[3], None),
        (4, TEXTS[4], 5004),
        (5, TEXTS[5], 5005),
        (6, TEXTS[6], None),
        (7, TEXTS[7], 5007),
    ):
        clock += planned[index] - planned[index - 1]
        assert _tick(stand, clock - timedelta(seconds=1)) is None  # the planned gap holds
        assert [(c["text"], c["reply_to"]) for c in _tick(stand, clock) or []] == [(text, reply_to)]
    assert [(r.status.value, r.tg_message_id) for r in _rows(stand, thread_id)] == [
        ("sent", 5000 + i) for i in range(1, 9)
    ]

    status = _ok(_cli(stand, "seeding", "status", str(thread_id)))

    assert "status=done" in status and "8/8 sent" in status
    assert "SEED_DUE-задача: нет" in status


def test_cancel_stops_what_is_not_sent(stand):
    start = _next_utc(10)
    planned = _planned(start)
    thread_id = _approved(stand, start)
    _ok(_schedule(stand, thread_id))
    assert len(_tick(stand, planned[0] + timedelta(seconds=1)) or []) == 1

    cancelled = _ok(_cli(stand, "seeding", "cancel", str(thread_id)))

    assert cancelled.startswith(f"Тред #{thread_id} отменён; реплик отменено: 7.")
    assert "SEED_DUE-задач отменено: 1 (scheduled-реплик не осталось)." in cancelled
    assert [task["status"] for task in _seed_due_tasks(stand)] == ["completed", "cancelled"]  # nothing runs the plan
    assert _drain(stand, planned[7] + timedelta(minutes=1)) == []  # the plan is off: nothing else leaves
    assert [(r.position, r.status.value) for r in _rows(stand, thread_id)] == [
        (1, "sent"), *((position, "cancelled") for position in range(2, 9)),
    ]


def test_a_dialogue_nobody_could_send_ends_the_thread_failed(stand, monkeypatch):
    """The issue's steps (#2356): the worker runs the thread at its time and every send is
    refused. The thread used to stay `scheduled` for ever — all its replicas terminal, no task,
    nothing to run — until `seeding cancel`."""
    start = _next_utc(10)
    planned = _planned(start)
    thread_id = _approved(stand, start)
    _ok(_schedule(stand, thread_id))
    attempts: list[str] = []

    async def refused(**kwargs):
        attempts.append(kwargs["text"])
        raise RuntimeError("CHAT_WRITE_FORBIDDEN")

    monkeypatch.setattr(stand.transport, "send_message", refused)

    _drain(stand, planned[7] + timedelta(minutes=1))

    assert attempts == TEXTS  # every replica had its one attempt, in the dialogue's order
    assert [(r.status.value, r.error_text) for r in _rows(stand, thread_id)] == [
        ("failed", "CHAT_WRITE_FORBIDDEN")
    ] * 8
    status = _ok(_cli(stand, "seeding", "status", str(thread_id)))

    assert "status=failed" in status
    assert "прогресс: 0/8 sent, 8 failed" in status
    assert "статусы реплик: failed: 8" in status
    assert "SEED_DUE-задача: нет" in status
    # It is not among the threads that are going to post, and nothing is left to cancel.
    assert "No seeding threads." in _ok(_cli(stand, "seeding", "list", "--status", "scheduled"))
    listed = _ok(_cli(stand, "seeding", "list", "--status", "failed"))
    assert str(thread_id) in listed and "0/8" in listed
    assert "терминальный" in _refused(_cli(stand, "seeding", "cancel", str(thread_id)))


def test_schedule_arms_its_own_run_next_to_a_thread_waiting_longer(stand):
    """A SEED_DUE task already pending for a later time must not swallow an earlier schedule."""
    earlier = _next_utc(10)
    later_thread = _approved(stand, earlier.replace(hour=20))
    _ok(_schedule(stand, later_thread))
    earlier_thread = _approved(stand, earlier)
    first = _planned(earlier)[0]

    scheduled = _ok(_schedule(stand, earlier_thread))

    assert f"SEED_DUE-задача #{_seed_due_tasks(stand)[-1]['id']} поставлена" in scheduled
    assert first.isoformat() in [task["run_after"] for task in _seed_due_tasks(stand)]

    calls = _tick(stand, first + timedelta(seconds=1))

    assert calls is not None, "the dispatcher found no task for the earlier dialogue"
    assert [c["text"] for c in calls] == [TEXTS[0]]

    # The line names this thread's first send, not the earliest one across threads.
    next_day = earlier + timedelta(days=1)

    scheduled = _schedule(stand, _approved(stand, next_day))

    assert _ok(scheduled).startswith(
        f"Запланировано 8 реплик; первая отправка ~ {_planned(next_day)[0]:%Y-%m-%d %H:%M} UTC.\n"
    )

    # Two tasks are now armed for the same instant — the chain's and that schedule's. The replica leaves once.
    second = _planned(earlier)[1]

    calls = _tick(stand, second + timedelta(seconds=1))

    assert calls is not None and [c["text"] for c in calls] == [TEXTS[1]]
    assert _tick(stand, second + timedelta(seconds=1)) == []  # the second task runs and finds nothing due


# --------------------------------------------------------------------------- #
# Interrupted schedule write (#2244): the transition and the task commit together,
# and a persisted gap is re-armed by the worker's startup reconcile
# --------------------------------------------------------------------------- #


def test_interrupted_schedule_write_rolls_back_and_a_retry_schedules(stand, monkeypatch):
    """A fault at the queue-insert boundary leaves nothing behind: the rollback puts the
    replicas back to approved, and a plain retry schedules the thread like any other."""
    start = _next_utc(10)
    planned = _planned(start)
    thread_id = _approved(stand, start)

    with monkeypatch.context() as fault:

        async def boom(*args, **kwargs):
            raise OSError("interrupted at the queue-insert boundary")

        fault.setattr(stand.db.repos.tasks, "create_generic_task", boom)
        failed = _schedule(stand, thread_id)

    assert failed.exit_code != 0
    assert [r.status.value for r in _rows(stand, thread_id)] == ["approved"] * 8  # rolled back
    assert _seed_due_tasks(stand) == []

    scheduled = _ok(_schedule(stand, thread_id))  # the retry: no recovery machinery involved

    assert scheduled.startswith(f"Запланировано 8 реплик; первая отправка ~ {planned[0]:%Y-%m-%d %H:%M} UTC.\n")
    assert [task["run_after"] for task in _seed_due_tasks(stand)] == [planned[0].isoformat()]
    assert [r.status.value for r in _rows(stand, thread_id)] == ["scheduled"] * 8
    assert [c["text"] for c in _tick(stand, planned[0] + timedelta(seconds=1)) or []] == [TEXTS[0]]


def test_startup_reconcile_restores_an_earlier_schedule_a_later_task_hides(stand):
    """The persisted gap of #2244: a thread's replicas are scheduled, its SEED_DUE task is
    missing (the write died between the two writes), and the only pending SEED_DUE belongs
    to a thread waiting for a later time. The worker's startup reconcile must arm the
    earlier schedule instead of hiding behind the later task — and nothing sends twice."""
    earlier = _next_utc(10)
    later = earlier.replace(hour=20)
    later_thread = _approved(stand, later)
    _ok(_schedule(stand, later_thread))
    broken_thread = _approved(stand, earlier)
    # The surviving half of the interrupted write: replicas scheduled, no task armed.
    asyncio.run(stand.db.repos.seeding.schedule_thread_messages(broken_thread))
    first = _planned(earlier)[0]
    assert first.isoformat() not in [t["run_after"] for t in _seed_due_tasks(stand)]

    stuck = asyncio.run(SeedingPublisherService(stand.db, stand.transport).reconcile_on_startup())

    assert stuck == 0
    tasks = _seed_due_tasks(stand)
    assert len(tasks) == 2 and all(t["status"] == "pending" for t in tasks)
    later_first = _planned(later)[0]
    assert sorted(t["run_after"] for t in tasks) == sorted([first.isoformat(), later_first.isoformat()])

    # The recovered dialogue goes out on time, one replica per tick; the later thread follows on its own task.
    second = _planned(earlier)[1]
    assert [c["text"] for c in _tick(stand, first + timedelta(seconds=1)) or []] == [TEXTS[0]]
    assert [c["text"] for c in _tick(stand, second + timedelta(seconds=1)) or []] == [TEXTS[1]]

    end = _planned(later)[7] + timedelta(minutes=1)
    _drain(stand, end)

    assert len(stand.transport.calls) == 16  # every replica of both threads, exactly once
    for thread_id in (broken_thread, later_thread):
        assert [r.status.value for r in _rows(stand, thread_id)] == ["sent"] * 8


def test_startup_reconcile_does_not_duplicate_an_already_armed_schedule(stand):
    """Coverage dedup still holds: a pending SEED_DUE firing at the earliest planned time
    covers the schedule — the reconcile arms nothing new."""
    thread_id = _approved(stand, _next_utc(10))
    _ok(_schedule(stand, thread_id))
    before = _seed_due_tasks(stand)
    assert len(before) == 1

    asyncio.run(SeedingPublisherService(stand.db, stand.transport).reconcile_on_startup())

    assert _seed_due_tasks(stand) == before


# --------------------------------------------------------------------------- #
# A task cancelled, or left dead by a killed worker (#2357): the thread is settled, not
# stranded, and the catch-up keeps the planned gaps
# --------------------------------------------------------------------------- #


def test_task_cancel_settles_the_thread_and_the_retry_schedules(stand):
    """The issue's steps (#2357): the worker is down and its SEED_DUE task is cancelled. The thread
    used to stay `scheduled` with nothing to run it, and the rails refused the retry."""
    start = _next_utc(10)
    planned = _planned(start)
    thread_id = _approved(stand, start)
    _ok(_schedule(stand, thread_id))
    (task,) = _seed_due_tasks(stand)

    cancelled = _ok(_cli(stand, "scheduler", "task-cancel", str(task["id"])))

    assert cancelled.startswith(f"Task {task['id']} cancelled (command #")
    assert "8 seeding replicas returned to approved — seeding schedule <thread> arms them again." in cancelled
    assert [r.status.value for r in _rows(stand, thread_id)] == ["approved"] * 8
    status = _ok(_cli(stand, "seeding", "status", str(thread_id)))
    assert "status=scheduled" in status and "SEED_DUE-задача: нет\n" in status

    # The retry schedules the thread like any other, and the dialogue goes out on time.
    retried = _ok(_schedule(stand, thread_id))

    assert retried.startswith(f"Запланировано 8 реплик; первая отправка ~ {planned[0]:%Y-%m-%d %H:%M} UTC.\n")
    assert [task["status"] for task in _seed_due_tasks(stand)] == ["cancelled", "pending"]
    assert [r.status.value for r in _rows(stand, thread_id)] == ["scheduled"] * 8
    assert _tick(stand, planned[0] - timedelta(seconds=1)) is None
    assert [c["text"] for c in _tick(stand, planned[0] + timedelta(seconds=1)) or []] == [TEXTS[0]]


def test_startup_reconcile_rearms_a_schedule_its_dead_worker_left_running(stand):
    """The comment's variant (#2357): a SEED_DUE task left `running` by a killed worker hid the
    re-arm — the coverage check counted it — and the dispatcher failed the row right after, so the
    thread stayed `scheduled` without a task until the next start, which sent the overdue replicas
    back-to-back."""
    start = _next_utc(10)
    planned = _planned(start)
    thread_id = _approved(stand, start)
    _ok(_schedule(stand, thread_id))
    (dead,) = _seed_due_tasks(stand)
    late = planned[7] + timedelta(minutes=1)
    # The killed worker claimed the task when the first replica was due and never completed it.
    claimed = asyncio.run(stand.db.repos.tasks.claim_next_due_generic_task(planned[0], ["seed_due"]))
    assert claimed is not None and claimed.id == dead["id"]

    stuck = asyncio.run(SeedingPublisherService(stand.db, stand.transport).reconcile_on_startup())

    assert stuck == 0
    assert [(t["status"], t["run_after"]) for t in _seed_due_tasks(stand)] == [
        ("running", planned[0].isoformat()), ("pending", planned[0].isoformat()),
    ]
    # What the dispatcher's start does next: the dead row fails, the re-armed one runs.
    failed = asyncio.run(
        stand.db.repos.tasks.fail_running_generic_tasks_on_startup(late, ["seed_due"], error="interrupted")
    )
    assert failed == 1
    assert [(c["text"], c["reply_to"]) for c in _tick(stand, late) or []] == [(TEXTS[0], None)]
    assert _tick(stand, late + timedelta(seconds=95)) is None  # the planned 96 s gap, not a burst
    assert [c["text"] for c in _tick(stand, late + timedelta(seconds=96)) or []] == [TEXTS[1]]


def test_a_restart_between_two_overdue_sends_keeps_the_gap(stand):
    """The review's restart (#2357): the pacing delay used to live only in the chain task's
    run_after — a worker restart in the gap re-armed a duplicate SEED_DUE due immediately
    (`covered_by=next_at` did not see the correctly delayed task), and a second pending task
    bypassed the delay. The floor is persisted now: the reconcile arms on it, and a run
    firing early claims and sends nothing."""
    start = _next_utc(10)
    planned = _planned(start)
    thread_id = _approved(stand, start)
    _ok(_schedule(stand, thread_id))
    late = planned[7] + timedelta(minutes=1)  # the whole dialogue is overdue
    assert [(c["text"], c["reply_to"]) for c in _tick(stand, late) or []] == [(TEXTS[0], None)]

    floor = late + (planned[1] - planned[0])  # the paced gap the first run armed
    assert [(t["status"], t["run_after"]) for t in _seed_due_tasks(stand)] == [
        ("completed", planned[0].isoformat()), ("pending", floor.isoformat()),
    ]

    # The restart: a fresh service, the worker's startup reconcile. It must arm nothing new.
    stuck = asyncio.run(SeedingPublisherService(stand.db, stand.transport).reconcile_on_startup())
    assert stuck == 0
    assert [(t["status"], t["run_after"]) for t in _seed_due_tasks(stand)] == [
        ("completed", planned[0].isoformat()), ("pending", floor.isoformat()),
    ]

    # A run firing inside the gap — a duplicate task, or the dispatcher early — sends nothing
    # and leaves the floor standing: the armed task owns the overdue tail.
    early = SeedingPublisherService(stand.db, stand.transport)
    assert asyncio.run(early.run_due(now=floor - timedelta(seconds=1))) == 0
    assert len(stand.transport.calls) == 1
    assert [(t["status"], t["run_after"]) for t in _seed_due_tasks(stand)] == [
        ("completed", planned[0].isoformat()), ("pending", floor.isoformat()),
    ]

    # At the floor the catch-up continues with its planned gap, one replica per run.
    assert [c["text"] for c in _tick(stand, floor + timedelta(seconds=1)) or []] == [TEXTS[1]]
    assert [(r.position, r.status.value) for r in _rows(stand, thread_id)][:2] == [
        (1, "sent"), (2, "sent"),
    ]


def test_a_cancel_landing_after_the_sent_write_keeps_the_thread_scheduled(stand):
    """The review's window (#2357): `scheduler task-cancel` landing after `_send_claimed`
    committed SENT but before the thread went `active` — no replica is `sending` then, so the
    release used to return the rest to `approved` under a thread that send was about to make
    `active`, where no verb lifts them. Threads holding sent replicas keep their tail."""
    start = _next_utc(10)
    planned = _planned(start)
    thread_id = _approved(stand, start)
    _ok(_schedule(stand, thread_id))
    (task,) = _seed_due_tasks(stand)
    original_sync = SeedingPublisherService._sync_thread_status

    async def _cancel_in_the_window(self, synced_thread_id):
        async with stand.db.transaction() as conn:
            ok = await stand.db.repos.tasks.cancel_collection_task(task["id"], conn=conn)
            assert ok
            released = await stand.db.repos.seeding.release_scheduled_without_task(conn=conn)
        assert released == 0  # the thread holds a sent replica: its tail is not released
        await original_sync(self, synced_thread_id)

    with pytest.MonkeyPatch.context() as patcher:
        patcher.setattr(SeedingPublisherService, "_sync_thread_status", _cancel_in_the_window)
        assert [(c["text"], c["reply_to"]) for c in _tick(stand, planned[0] + timedelta(seconds=1)) or []] == [
            (TEXTS[0], None)
        ]

    assert [(r.position, r.status.value) for r in _rows(stand, thread_id)] == [
        (1, "sent"), *((position, "scheduled") for position in range(2, 9)),
    ]
    assert _thread_status(stand, thread_id) == "active"

    # The dialogue continues: the run's own tail re-arms the next run on the planned gap.
    assert [(t["status"], t["run_after"]) for t in _seed_due_tasks(stand) if t["status"] == "pending"] == [
        ("pending", planned[1].isoformat()),
    ]
    assert [(c["text"], c["reply_to"]) for c in _tick(stand, planned[1] + timedelta(seconds=1)) or []] == [
        (TEXTS[1], 5001)
    ]
