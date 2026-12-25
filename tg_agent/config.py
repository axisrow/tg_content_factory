"""Конфигурация приложения: Pydantic-модели секций + загрузчик из YAML.

[`AppConfig`][tg_agent.config.AppConfig] — корень дерева настроек; каждая вложенная
секция — отдельная `*Config`-модель с дефолтами, так что приложение запускается
и без `config.yaml`. `load_config` читает YAML, подставляет `${ENV_VAR}` и
добирает критичные значения (Telegram-креды, agent-модель) прямо из окружения.

Ключ или секция, которых ни одна модель не читает, не исчезают молча: одна
запись WARNING называет ключ и файл (#2353), файл продолжает загружаться.
Значение, которое модель отвергает, — ошибка конфигурации
([`ConfigError`][tg_agent.config.ConfigError]): файл не загружается. Файл,
который нельзя прочитать или разобрать, который не является отображением
секций, и `TG_PROXY`, которого рантайм не понимает, — тот же отказ (#2351).

CLI строго относится к отсутствующему или пустому файлу (#2420): каждая
команда валидирует конфигурацию один раз через
[`load_cli_config`][tg_agent.config.load_cli_config] — нет файла
(`CONFIG_NOT_FOUND`), файл без документа (`CONFIG_EMPTY`), неверный документ
(`CONFIG_INVALID`) — до того как создана база, журнал или каталог данных.
"""

from __future__ import annotations

import difflib
import json
import logging
import os
import re
from pathlib import Path
from typing import get_origin
from urllib.parse import unquote, urlparse

import click
import yaml
from pydantic import BaseModel, Field, ValidationError

from tg_agent.security.masking import CREDENTIALS_MASK
from tg_agent.security.secret_store import backend_name, read_stored_key
from tg_agent.utils.errors import error_text, yaml_error_text

logger = logging.getLogger(__name__)


class ConfigError(click.ClickException):
    """`config.yaml` носит значение, которое конфигурация отвергает (#2353),
    или его нельзя загрузить (#2351): файл не читается или не разбирается как
    YAML, не является отображением секций, либо переменная окружения называет
    прокси, которого рантайм не понимает.

    `ClickException`: каждая точка входа, читающая конфиг — команда, `worker`,
    `serve`, — уходит через `main()` одной строкой `Error: …` на stderr с exit 1,
    а не traceback. Не читают его так только `stop`, `restart` и
    `daemon status` — им нужны пути проекта, см. `load_control_config`.

    `identifier` — стабильное слово отказа (#2420): `CONFIG_NOT_FOUND`,
    `CONFIG_EMPTY` или `CONFIG_INVALID`. Строка на stderr —
    `Error: [CONFIG_INVALID]: <файл>: <причина>` — так программа отличает
    «конфигурации нет» от «конфигурация неверна» и от любого другого отказа.
    """

    #: Стабильные идентификаторы отказа конфигурации (#2420).
    NOT_FOUND = "CONFIG_NOT_FOUND"
    EMPTY = "CONFIG_EMPTY"
    INVALID = "CONFIG_INVALID"

    def __init__(self, message: str, *, identifier: str = INVALID) -> None:
        super().__init__(message)
        self.identifier = identifier

    def format_message(self) -> str:
        return f"[{self.identifier}]: {self.message}"


class TelegramConfig(BaseModel):
    """Учётные данные приложения Telegram (`api_id`/`api_hash`) для MTProto.

    Дефолты-пустышки заполняются из `TG_API_ID`/`TG_API_HASH`, если в YAML их нет.
    """

    api_id: int = 0
    api_hash: str = ""


class WebConfig(BaseModel):
    """Настройки веб-панели: адрес/порт прослушивания и пароль входа.

    Вход — по паролю; имя пользователя задаётся переменной `WEB_USER`
    (по умолчанию `admin`), а не захардкожено — см. `tg_webui/panel_auth.py`.
    """

    host: str = "127.0.0.1"
    port: int = 8080
    password: str = ""


class SchedulerConfig(BaseModel):
    """Параметры планировщика сбора: периодичность, задержки и таймауты.

    Управляет интервалом периодического сбора и паузами между каналами/запросами
    (троттлинг против FLOOD_WAIT), таймаутами потокового сбора и фоновых задач, а
    также числом параллельных воркеров сбора/статистики (0 = авто — по одному на
    подключённый аккаунт). Семантика «0/отрицательное» у таймаутов разнится —
    см. комментарии у полей.
    """

    # Minutes between collection passes. `config.yaml` may not carry less than
    # 1 (#2353): the loader refuses it; `_at_least_one_minute` keeps the floor for
    # every other source (the settings DB, a config built in code).
    collect_interval_minutes: int = 60
    delay_between_channels_sec: int = 2
    delay_between_requests_sec: int = 1
    # Per-post idle timeout while streaming a channel. 0/negative = disabled.
    collection_stream_timeout_sec: float = 120.0
    # asyncio.wait_for timeout for the background filter-analyze task (#793);
    # 0 or negative disables the timeout.
    filter_analyze_timeout_sec: float = 600.0
    # asyncio.wait_for timeout around runtime-snapshot publishing. 0/negative or
    # garbage is NOT "disabled" — it falls back to the safe default (a zero
    # timeout would abort every heartbeat); see resolve_snapshot_publish_timeout.
    snapshot_publish_timeout_sec: float = 30.0
    max_flood_wait_sec: int = 300
    # Parallel message-collection workers. 0 or unset = auto (one per
    # connected Telegram account, capped at 10).
    collection_worker_count: int = 0
    stats_worker_count: int = 3
    stats_all_max_channels_per_run: int = 10
    stats_all_cooldown_sec: int = 600
    stats_all_worker_count: int = 1
    stats_all_skip_fresh_hours: int = 24


class NotificationsConfig(BaseModel):
    """Настройки уведомлений: чат администратора для алертов (`admin_chat_id`) и
    префиксы имени/username при автосоздании бота уведомлений через BotFather."""

    admin_chat_id: int | None = None
    bot_name_prefix: str = "LeadHunter"
    bot_username_prefix: str = "leadhunter_"


class DatabaseConfig(BaseModel):
    """Путь к файлу SQLite и тюнинг производительности соединений (#760).

    `read_pool_size` — число read-соединений (читают параллельно, медленный
    SELECT не блокирует навигацию). `cache_size_kb` — кэш страниц на соединение
    (суммарная RAM ≈ `cache_size_kb * (read_pool_size + 1)`). `mmap_size_mb` —
    окно memory-mapped I/O (адресное пространство, не RAM; 0 отключает). Для
    `:memory:` read-пул не разворачивается (одно соединение); per-connection
    PRAGMA-тюнинг (кэш/mmap) применяется как обычно.
    """

    path: str = "data/tg_search.db"
    # Number of read connections in the pool (#760). Reads run concurrently across
    # these, so a slow SELECT never blocks navigation. Ignored for :memory:.
    read_pool_size: int = 4
    # SQLite page cache per connection in KB (#760). Total committed RAM is roughly
    # cache_size_kb * (read_pool_size + 1); raise for large (multi-GB) databases.
    # gt=0: a 0/negative value would make PRAGMA cache_size=-0 silently revert to
    # the tiny ~8 MB default (review #940).
    cache_size_kb: int = Field(default=64000, gt=0)
    # Memory-mapped I/O window in MB (#760). Virtual address space backed by the OS
    # page cache, not per-connection committed RAM — safe to keep large on big DBs.
    # ge=0: 0 disables mmap (valid); a negative value would mean "map the whole
    # file" to SQLite and could exhaust the address space (review #940).
    mmap_size_mb: int = Field(default=256, ge=0)


class LLMConfig(BaseModel):
    """Базовые LLM-настройки из конфига: провайдер, модель и ключ.

    `enabled` включает LLM-функции; на практике провайдеры чаще авторегистрируются
    из переменных окружения (`ProviderService`), а это — fallback из YAML.
    """

    enabled: bool = False
    provider: str = "openai"
    model: str = "gpt-4o-mini"
    api_key: str = ""


class AgentConfig(BaseModel):
    """Настройки агент-бэкенда: модель, deepagents-fallback и таймауты стрима.

    `model` — основная модель агента, `fallback_model`/`fallback_api_key` —
    запасной провайдер (формат `provider:model`). Группа `*_timeout` ограничивает
    стадии стримингового вызова (закрытие стрима, первое событие, простой,
    подтверждение, общий потолок) — защита от зависаний.
    """

    model: str = ""
    fallback_model: str = ""
    fallback_api_key: str = ""
    stream_close_timeout: int = 60
    first_event_timeout: int = 120
    idle_timeout: int = 90
    permission_timeout: int = 120
    total_timeout: int = 300


class SecurityConfig(BaseModel):
    """Параметры безопасности: ключ шифрования StringSession аккаунтов.

    Непустой `session_encryption_key` включает хранение сессий как `enc:v2:*`;
    см. [`resolve_session_encryption_secret`][tg_agent.config.resolve_session_encryption_secret].
    """

    session_encryption_key: str = ""


class TelegramRuntimeConfig(BaseModel):
    """Выбор Telegram-рантайма: режим бэкенда (`backend_mode`), транспорт CLI
    (`cli_transport`) и каталог кэша сессий (`session_cache_dir`). Все три можно
    переопределить переменными `TG_*` при загрузке; `proxy` (dict от
    `parse_proxy_url`) задаётся только переменной `TG_PROXY`.

    `backend_mode`: `auto` и `telethon_cli` — один и тот же бэкенд telethon-cli,
    другого нет (#2285); `native` больше не поддерживается и отвергается при
    сборке пула."""

    backend_mode: str = "auto"
    cli_transport: str = "hybrid"
    session_cache_dir: str = "data/telegram_sessions"
    proxy: dict | None = None
    # Seconds between forced update catch-ups (#1852); 0 = off. Telegram does
    # not re-push updates that arrived while a client was disconnected, and
    # Telethon's automatic reconnect does not fetch a difference by itself.
    catch_up_interval_sec: float = 0.0


CATCH_UP_MIN_INTERVAL_SEC = 30.0


def parse_catch_up_interval(raw: str | None) -> float:
    """Value of ``TG_CATCH_UP_INTERVAL`` in seconds; ``0`` = sweep disabled.

    Anything positive below ``CATCH_UP_MIN_INTERVAL_SEC`` is lifted to that
    floor: one sweep is one getDifference RPC per connected account, so
    tighter loops only buy flood risk. A non-numeric value logs a warning
    and keeps the sweep off — turning it off silently on a typo would leave
    the operator believing the sweep runs when it does not.
    """
    raw = (raw or "").strip()
    if not raw:
        return 0.0
    try:
        value = float(raw)
    except ValueError:
        logger.warning(
            "Invalid TG_CATCH_UP_INTERVAL %r — periodic catch-up stays off", raw
        )
        return 0.0
    if value <= 0:
        return 0.0
    return max(value, CATCH_UP_MIN_INTERVAL_SEC)


def parse_proxy_url(url: str) -> dict | None:
    """Parse ``TG_PROXY`` into Telethon's ``proxy=`` dict; ``None`` for empty input.

    Supported: ``socks5://[user:pass@]host:port`` and ``http://...``. Raises
    ``ValueError`` on malformed input — fail fast at startup beats a silently
    ignored proxy (pooled clients run with ``connection_retries=None``).
    """
    url = url.strip()
    if not url:
        return None
    parsed = urlparse(url)
    if parsed.scheme not in ("socks5", "http"):
        raise ValueError(
            f"TG_PROXY: unsupported scheme {parsed.scheme!r} (expected socks5:// or http://)"
        )
    if not parsed.hostname:
        # The URL itself stays out (#2351 review): it carries the proxy's user and
        # password, and this refusal is printed as the command's Error line and
        # written to app.log by the control commands.
        raise ValueError(f"TG_PROXY: missing host in the {parsed.scheme} proxy URL")
    proxy: dict = {
        "proxy_type": parsed.scheme,
        "addr": parsed.hostname,
        "port": parsed.port or (1080 if parsed.scheme == "socks5" else 8080),
        "rdns": True,
    }
    # Set only the fields actually present: an empty username/password pair
    # would make python-socks attempt SOCKS5 auth with a blank login and fail,
    # instead of passing just the credential the URL carries.
    if parsed.username:
        proxy["username"] = unquote(parsed.username)
    if parsed.password:
        proxy["password"] = unquote(parsed.password)
    return proxy


class ProductionLimitsConfig(BaseModel):
    """Opt-in rate-limit + daily cost cap for paid LLM/image generation (#814).

    ``enabled`` defaults to False so existing deployments keep their current
    (unlimited) behavior; the limits only apply when an operator turns them on.
    """

    enabled: bool = False
    requests_per_minute: int = 60
    tokens_per_minute: int = 100000
    tokens_per_day: int = 1000000
    cost_per_1k_tokens: float = 0.002
    cost_per_image: float = 0.02
    daily_cost_cap: float = 10.0


class AppConfig(BaseModel):
    """Корень конфигурации приложения: агрегирует все секции `*Config`.

    Каждая секция со своими дефолтами, поэтому валидный `AppConfig()` собирается
    без файла. Загружается и валидируется через
    [`load_config`][tg_agent.config.load_config].
    """

    plugins_disabled: list[str] = Field(default_factory=list)
    telegram: TelegramConfig = TelegramConfig()
    telegram_runtime: TelegramRuntimeConfig = TelegramRuntimeConfig()
    web: WebConfig = WebConfig()
    scheduler: SchedulerConfig = SchedulerConfig()
    notifications: NotificationsConfig = NotificationsConfig()
    database: DatabaseConfig = DatabaseConfig()  # type: ignore[call-arg]  # Field(gt=0) defaults are mis-seen as required
    llm: LLMConfig = LLMConfig()
    agent: AgentConfig = AgentConfig()
    security: SecurityConfig = SecurityConfig()
    production_limits: ProductionLimitsConfig = ProductionLimitsConfig()
    gateway: dict[str, str] = Field(default_factory=dict)


_ENV_PATTERN = re.compile(r"\$\{(\w+)\}")


# --- Global account store (#1683) ------------------------------------------ #
# A machine-wide account gateway several project directories can share. The
# switch is a marker file in the project root (cwd): a JSON ProjectBinding
# written by `tg-agent global enable`, removed by `global disable`. The binding
# shares ACCOUNTS through the gateway process only — the project database and
# session cache stay project-local (#1724: global auth never implies a global
# database). Legacy plain-path markers (#1684) no longer redirect anything;
# they are inert pointers, loudly warned about on every load.

GLOBAL_STORE_DIR_ENV = "TG_AGENT_GLOBAL_DIR"
GLOBAL_STORE_MARKER = ".tg-agent-global"
GLOBAL_DB_NAME = "tg_search.db"
GLOBAL_DESIGNS_SUBDIR = "designs"


def global_store_root() -> Path:
    """Каталог глобального хранилища аккаунтов: `~/.tg-agent` или `$TG_AGENT_GLOBAL_DIR`.

    Переменная окружения — способ изолировать хранилище в тестах и нестандартных
    раскладках; значение разворачивается в абсолютный путь в момент вызова.
    """
    override = os.environ.get(GLOBAL_STORE_DIR_ENV, "").strip()
    root = Path(override).expanduser() if override else Path.home() / ".tg-agent"
    return root.resolve()


def designs_root() -> Path:
    """Каталог локальных стилевых спек каналов (#1687): ``<global_store_root>/designs``.

    Стилевые спеки (голос владельца) — персональный контент вне репозитория
    (#1584: случайно закоммиченный design.md пришлось выдавливать force-push'ем),
    поэтому живут рядом с глобальным хранилищем аккаунтов, вне worktree:
    ``git status`` чист по построению. От маркера ``global enable`` не зависят —
    это контент машины, а не подключение проекта к стору аккаунтов.
    """
    return global_store_root() / GLOBAL_DESIGNS_SUBDIR


def global_marker_path() -> Path:
    """Маркер подключения проекта к глобальному хранилищу — в корне проекта (cwd)."""
    return Path.cwd() / GLOBAL_STORE_MARKER


def read_global_store_marker() -> Path | None:
    """Каталог глобального хранилища, если проект подключён (маркер существует); иначе ``None``."""
    try:
        raw = global_marker_path().read_text(encoding="utf-8").strip()
    except OSError:
        return None
    if raw.startswith("{"):
        try:
            json.loads(raw)
        except json.JSONDecodeError:
            logger.warning(
                "Gateway marker %s is not valid JSON — ignored; re-run "
                "`tg-agent global enable --account PHONE` to rewrite it.",
                global_marker_path(),
            )
            return None
        # Valid JSON that fails the ProjectBinding schema (e.g. unknown version)
        # still refuses loudly: only *malformed* JSON is treated as absent (#1733).
        from tg_agent.gateway.project import ProjectBinding

        ProjectBinding.model_validate_json(raw)
        return None
    return Path(raw) if raw else None


def apply_global_store(config: AppConfig) -> None:
    """Привязать проект к общему шлюзу аккаунтов, НЕ трогая базу проекта (#1683, #1724).

    JSON-маркер (`ProjectBinding`, пишет `global enable`) подключает проект к
    gateway-процессу: Telegram-операции идут через шлюз, база и сессии остаются
    проектными; `binding.database_path` задаётся только миграцией `global migrate`.

    Директива владельца (2026-10-30, #1724): глобальная авторизация НЕ включает
    глобальную базу. Legacy-маркер (плоский путь из #1684) больше не
    перенаправляет `database.path`/`session_cache_dir` — проект продолжает
    работать на своей базе, а маркер признаётся устаревшим указателем
    (громкий WARNING в лог при каждой загрузке; заменить на binding:
    `global enable --account PHONE`).
    """
    from tg_agent.gateway.project import read_binding

    binding = read_binding(global_marker_path())
    if binding is not None:
        config.gateway = {"project_id": str(binding.project_id), "root": binding.store_root,
                          "token_file": binding.token_file}
        if binding.database_path is not None:
            config.database.path = binding.database_path
        return
    if read_global_store_marker() is None:
        return
    logger.warning(
        "Legacy .tg-agent-global marker no longer redirects the project database "
        "(owner decision #1724: global auth never implies a global database). "
        "This project keeps its own database at %r (sessions: %r). Replace the "
        "legacy marker with a binding: tg-agent global enable --account PHONE.",
        config.database.path, config.telegram_runtime.session_cache_dir,
    )


def is_provider_model_ref(value: str) -> bool:
    """True, если строка имеет вид `provider:model` с непустыми частями.

    Используется для валидации ссылок на модель (например, agent-fallback), где
    обязателен префикс провайдера.
    """
    provider, separator, model = value.partition(":")
    return bool(separator and provider.strip() and model.strip())


def _substitute_env(value: str) -> str:
    """Replace ${VAR} placeholders with environment variable values."""

    def _replace(match: re.Match) -> str:
        var_name = match.group(1)
        return os.environ.get(var_name, "")

    return _ENV_PATTERN.sub(_replace, value)


def _walk_and_substitute(obj: object) -> object:
    if isinstance(obj, str):
        return _substitute_env(obj)
    if isinstance(obj, dict):
        result = {}
        for k, v in obj.items():
            substituted = _walk_and_substitute(v)
            # Drop keys where env var resolved to empty string
            if substituted == "" and isinstance(v, str) and _ENV_PATTERN.search(v):
                continue
            result[k] = substituted
        return result
    if isinstance(obj, list):
        return [_walk_and_substitute(item) for item in obj]
    return obj


def _section_model(annotation: object) -> type[BaseModel] | None:
    """The `*Config` model a field's annotation names; `None` for anything else."""
    if get_origin(annotation) is not None:
        return None
    if isinstance(annotation, type) and issubclass(annotation, BaseModel):
        return annotation
    return None


def _unknown_keys(
    data: dict, model: type[BaseModel], prefix: str = ""
) -> list[tuple[str, list[str]]]:
    """`(dotted key, dotted keys known beside it)` for every key of `data` the model has no field for.

    A section nobody reads is one unknown key: its own keys are not listed one
    by one — the operator fixes the section's name.
    """
    unknown: list[tuple[str, list[str]]] = []
    known = [prefix + name for name in model.model_fields]
    for key, value in data.items():
        name = prefix + str(key)
        field = model.model_fields.get(key)
        if field is None:
            unknown.append((name, known))
            continue
        section = _section_model(field.annotation) if isinstance(value, dict) else None
        if section is not None:
            unknown.extend(_unknown_keys(value, section, f"{name}."))
    return unknown


def _warn_unknown_keys(path: Path, data: dict) -> None:
    """Name every key of `data` that no `*Config` model reads, in one WARNING (#2353).

    Pydantic's default `extra='ignore'` drops such a key without a word:
    `colect_interval_minutes: 5` left the interval at its default while
    `scheduler status` reported nothing amiss. The file keeps loading — a key
    another build does not know is no reason to refuse it — but the drop is
    said here, naming the key, the file and the known key it is closest to.
    """
    unknown = _unknown_keys(data, AppConfig)
    if not unknown:
        return
    described = []
    for key, known in unknown:
        closest = difflib.get_close_matches(key, known, n=1, cutoff=0.6)
        described.append(f"{key} (did you mean {closest[0]}?)" if closest else key)
    single = len(unknown) == 1
    logger.warning(
        "%s ignores %s — nothing reads %s, so the value set there is not applied: %s",
        path,
        "an unknown key" if single else f"{len(unknown)} unknown keys",
        "it" if single else "them",
        "; ".join(described),
    )


# A config field whose name mentions any of these never shows its value in a
# refusal. Deliberately wider than `is_secret_setting_key` (a suffix policy for
# DB settings keys): `web.password` and `session_encryption_key` are not its
# shape, and a refusal line reaches stderr and app.log.
_SECRET_NAME_PARTS = ("key", "hash", "secret", "token", "password")

# Stands in for a value the refusal does not show: a string or a container,
# which could be a secret of any length.
_UNSHOWN = object()


def _shown_value(name: str, value: object) -> object:
    """The value a refusal names, or `_UNSHOWN` for a string, a container or a secret-looking key."""
    if value is None or isinstance(value, bool | int | float):
        return CREDENTIALS_MASK if any(part in name.lower() for part in _SECRET_NAME_PARTS) else value
    return _UNSHOWN


def _refusal(path: Path, refusals: list[tuple[str, object, str]]) -> str:
    """One line naming the file and every refused `key = value: reason`."""
    parts = [
        f"{name}: {reason}" if value is _UNSHOWN else f"{name} = {value!r}: {reason}"
        for name, value, reason in refusals
    ]
    return f"{path}: invalid configuration — {'; '.join(parts)}. The file was not loaded."


def _model_refusals(exc: ValidationError) -> list[tuple[str, object, str]]:
    """`(dotted key, shown value, reason)` for every value a model refused."""
    refusals: list[tuple[str, object, str]] = []
    for error in exc.errors():
        name = ".".join(str(part) for part in error["loc"]) or "the file"
        refusals.append((name, _shown_value(name, error.get("input")), error["msg"]))
    return refusals


def _validated_config(path: Path, data: object) -> AppConfig:
    """The `AppConfig` for `data`, or `ConfigError` naming what was refused.

    A value a `*Config` model refuses used to leave the command in a pydantic
    traceback; the collection interval below one minute was no error at all —
    `scheduler status` printed `Interval: -5 min` and the worker clamped it to
    a pass every minute (#2353). Both are the same clean refusal here; the
    interval is refused below the floor `settings set` keeps (#2051) and left
    alone above 1440 — it loads today and is not part of the report.
    """
    try:
        config = AppConfig.model_validate(data)
    except ValidationError as exc:
        raise ConfigError(_refusal(path, _model_refusals(exc))) from exc
    interval = config.scheduler.collect_interval_minutes
    if interval < 1:
        raise ConfigError(
            _refusal(
                path,
                [(
                    "scheduler.collect_interval_minutes",
                    interval,
                    "expected a whole number of minutes, 1 or more",
                )],
            )
        )
    return config


def _read_config_source(path: Path) -> dict:
    """The mapping of sections `path` holds, or `ConfigError` naming the file (#2351).

    A file that cannot be read or parsed, or that is no mapping of sections,
    used to leave every command of the root in a raw `OSError` / `yaml.YAMLError`
    / pydantic `ValidationError` traceback. It is a refusal the way a missing
    root is: one line, with the file and what is wrong with it.
    """
    raw, explicit_null = _read_config_document(path)
    if raw is None and not explicit_null:
        return {}
    _require_mapping(path, raw)
    return raw


#: The YAML tag of a null node; a bare `---` and an explicit `null` wear it alike.
_NULL_TAG = "tag:yaml.org,2002:null"


def _read_config_document(path: Path) -> tuple[object, bool]:
    """The YAML document `path` holds and whether it says `null` explicitly, or `ConfigError` (#2351).

    The read and the parse alone: a file that cannot be read or parsed is
    refused here with the file named, before anything is said about what it
    holds. The document is `None` when the file holds none at all — empty,
    whitespace-only, comment-only. `yaml.safe_load` answers `None` for an
    explicit `null` too, and the CLI load tells the two apart (#2420): the
    second element is `True` only for a node that spells null out (`null`,
    `~`), which the node tree keeps and the loaded value loses.
    """
    # Named absolute in what is said about the file: the CLI passes the bare
    # default name once it has chdir'ed into the project root (#1959).
    source = path.resolve()
    try:
        with open(path) as f:
            node = yaml.compose(f)
            f.seek(0)
            document = yaml.safe_load(f)
    except OSError as exc:
        reason = exc.strerror or error_text(exc)
        raise ConfigError(f"Cannot read config file {source}: {reason}. The file was not loaded.") from exc
    except UnicodeDecodeError as exc:
        raise ConfigError(
            f"Cannot read config file {source}: {error_text(exc)}. The file was not loaded."
        ) from exc
    except yaml.YAMLError as exc:
        raise ConfigError(
            f"Invalid YAML in config file {source}: {yaml_error_text(exc)}. The file was not loaded."
        ) from exc
    except ValueError as exc:
        # PyYAML constructors can raise ValueError for invalid scalars, such
        # as an impossible date. Do not copy the scalar or the exception text.
        raise ConfigError(
            f"Invalid YAML in config file {source}: a scalar value is invalid. The file was not loaded."
        ) from exc
    explicit_null = (
        isinstance(node, yaml.ScalarNode)
        and node.tag == _NULL_TAG
        and bool(node.value)
    )
    return document, explicit_null


def _require_mapping(path: Path, raw: object) -> None:
    """Refuse a document that is no mapping of sections, naming what it holds instead."""
    if not isinstance(raw, dict):
        raise ConfigError(
            f"{path.resolve()}: invalid configuration — the file holds one {type(raw).__name__} value, "
            "expected a mapping of sections (scheduler:, database:, web:, …). "
            "The file was not loaded."
        )


def load_config(path: str | Path = "config.yaml", *, apply_marker: bool = True) -> AppConfig:
    """Load application config from YAML, substituting env variables.

    An unknown key or section is named in one WARNING and the file keeps
    loading; a value the configuration refuses raises `ConfigError` (#2353). A
    file that cannot be read, parsed or taken for a mapping of sections, and a
    `TG_PROXY` the runtime cannot use, raise it too (#2351).

    Permissive on purpose for internal callers (the gateway's enrollment, the
    control commands' path lookups, the tests): a file that is not there, or
    one that holds no document, answers the defaults. The CLI does not go
    through here — every command's configuration is validated once by
    [`load_cli_config`][tg_agent.config.load_cli_config] in `apply_startup`,
    and the one it validated is the one the command consumes (#2420).
    """
    path = Path(path)
    if not path.exists():
        config = AppConfig()
    else:
        raw = _read_config_source(path)
        config = _assemble_config(path, raw)

    _apply_environment(config)
    if apply_marker:
        apply_global_store(config)
    return config


def _assemble_config(path: Path, raw: dict) -> AppConfig:
    """The validated `AppConfig` of the mapping `raw` read from `path`."""
    # Named absolute in what is said about the file: the CLI passes the bare
    # default name once it has chdir'ed into the project root (#1959).
    source = path.resolve()
    substituted = _walk_and_substitute(raw)
    _warn_unknown_keys(source, raw)
    return _validated_config(source, substituted)


def _apply_environment(config: AppConfig) -> None:
    """Direct environment fallback for Telegram credentials keeps the app usable
    even when config.yaml omits placeholders or the file is absent."""
    if config.telegram.api_id == 0:
        env_api_id = os.environ.get("TG_API_ID", "").strip()
        if env_api_id.isdigit():
            config.telegram.api_id = int(env_api_id)
    if not config.telegram.api_hash:
        config.telegram.api_hash = os.environ.get("TG_API_HASH", "").strip()
    if not config.security.session_encryption_key:
        config.security.session_encryption_key = os.environ.get("SESSION_ENCRYPTION_KEY", "").strip()
    env_backend_mode = os.environ.get("TG_BACKEND_MODE", "").strip()
    if env_backend_mode:
        config.telegram_runtime.backend_mode = env_backend_mode
    env_cli_transport = os.environ.get("TG_CLI_TRANSPORT", "").strip()
    if env_cli_transport:
        config.telegram_runtime.cli_transport = env_cli_transport
    env_session_cache_dir = os.environ.get("TG_SESSION_CACHE_DIR", "").strip()
    if env_session_cache_dir:
        config.telegram_runtime.session_cache_dir = env_session_cache_dir
    env_proxy = os.environ.get("TG_PROXY", "").strip()
    if env_proxy:
        try:
            config.telegram_runtime.proxy = parse_proxy_url(env_proxy)
        except ValueError as exc:
            # A proxy the runtime cannot use is no configuration to run on: one
            # line, not a ValueError traceback in every command of the root
            # (#2351).
            raise ConfigError(error_text(exc)) from exc
    env_catch_up_interval = os.environ.get("TG_CATCH_UP_INTERVAL", "").strip()
    if env_catch_up_interval:
        config.telegram_runtime.catch_up_interval_sec = parse_catch_up_interval(
            env_catch_up_interval
        )
    if not config.agent.model:
        config.agent.model = os.environ.get("AGENT_MODEL", "").strip()
    if not config.agent.fallback_model:
        config.agent.fallback_model = os.environ.get("AGENT_FALLBACK_MODEL", "").strip()
    if not config.agent.fallback_api_key:
        config.agent.fallback_api_key = os.environ.get("AGENT_FALLBACK_API_KEY", "").strip()
    if config.agent.fallback_model and not is_provider_model_ref(config.agent.fallback_model):
        logger.warning(
            "Invalid AGENT_FALLBACK_MODEL %r. Expected provider:model; deepagents fallback "
            "will stay disabled until it is corrected.",
            config.agent.fallback_model,
        )


def load_cli_config(
    path: str | Path = "config.yaml", *, apply_marker: bool = True
) -> AppConfig:
    """The configuration a CLI command runs on, or `ConfigError` (#2420).

    Strict where [`load_config`][tg_agent.config.load_config] is permissive:
    the CLI never retries with the defaults or another project. Three
    refusals, each one line with the file and a stable identifier:

    * `CONFIG_NOT_FOUND` — no file at `path`. Until #2420 `--root` /
      `TG_AGENT_ROOT` naming a directory without `config.yaml` ran on the
      defaults and created the default database under it, exit 0.
    * `CONFIG_EMPTY` — the file holds no document: empty, whitespace-only,
      comment-only, or a bare `---` marker. `yaml.safe_load` answers `None`,
      which `or {}` took for an empty mapping.
    * `CONFIG_INVALID` — everything else a file can get wrong: an explicit
      `null`, a scalar or a list, malformed YAML, a file that cannot be read,
      a value the schema refuses, a `TG_PROXY` the runtime cannot use.

    A deliberately supplied `{}` is a valid mapping and opts into the defaults,
    the environment-driven values included. The environment is read here, so
    the `.env` of the selected root must already be loaded.
    """
    path = Path(path)
    if not path.exists():
        raise ConfigError(
            f"{path.resolve()}: no config file there — a project needs a config.yaml "
            "(an explicit `{}` opts into the defaults)",
            identifier=ConfigError.NOT_FOUND,
        )
    raw, explicit_null = _read_config_document(path)
    if raw is None and not explicit_null:
        raise ConfigError(
            f"{path.resolve()}: the file is empty (no configuration document) — write a "
            "config.yaml, or an explicit `{}` to opt into the defaults",
            identifier=ConfigError.EMPTY,
        )
    if not isinstance(raw, dict):
        # An explicit `null` is a document that says nothing usable — not an
        # empty mapping — and so is every scalar or sequence.
        raise ConfigError(
            f"{path.resolve()}: invalid configuration — the file holds "
            f"{'null' if explicit_null else 'one ' + type(raw).__name__ + ' value'}, "
            "expected a mapping of sections (scheduler:, database:, web:, …). "
            "The file was not loaded."
        )
    config = _assemble_config(path, raw)
    _apply_environment(config)
    if apply_marker:
        apply_global_store(config)
    return config


def _control_sections(path: Path) -> dict:
    """The sections a refused file still names; ``{}`` when it names none (#2351).

    The control commands need the project's paths alone. A value the
    configuration refuses leaves the rest of the file readable — its
    ``database`` section says where the PID file sits. A file that cannot be
    read or parsed, or that is no mapping of sections, names nothing: the
    default store stands.
    """
    if not path.exists():
        return {}
    try:
        raw = _read_config_source(path)
    except ConfigError:
        return {}
    sections = _walk_and_substitute(raw)
    return sections if isinstance(sections, dict) else {}


def load_control_config(
    path: str | Path = "config.yaml", *, apply_marker: bool = True
) -> AppConfig:
    """Конфиг, по которому `stop`, `restart` и `daemon status` находят демона (#2353).

    Им нужны только пути проекта: PID-файл лежит рядом с `database.path`.
    Файл, который `load_config` отвергает, не даёт воркеру на нём запуститься —
    но не должен отбирать у оператора способ остановить или осмотреть демона,
    уже работающего на прежнем файле: отказ произносится одним предупреждением,
    а ответом служат дефолты с секцией `database` из файла — её путь остаётся
    и тогда, когда секция целиком отвергнута, — и с маркером хранилища как
    обычно. Файл, который нельзя прочитать или разобрать, путей не называет
    вовсе — отвечают одни дефолты (#2351).
    """
    path = Path(path)
    try:
        return load_config(path, apply_marker=apply_marker)
    except ConfigError as exc:
        refusal = error_text(exc)
    sections = _control_sections(path)
    if sections:
        logger.warning(
            "%s Stop, restart and daemon status go on with the paths the file still names.",
            refusal,
        )
    else:
        # A file that cannot be read or parsed names no path at all (#2351).
        logger.warning(
            "%s Stop, restart and daemon status go on with the default paths.",
            refusal,
        )
    config = AppConfig()
    database = sections.get("database")
    if isinstance(database, dict):
        try:
            config.database = DatabaseConfig.model_validate(database)
        except ValidationError:
            # The section is refused as a whole; its path still says where
            # the PID file sits.
            if isinstance(database.get("path"), str) and database["path"]:
                config.database.path = database["path"]
    if apply_marker:
        apply_global_store(config)
    return config


def resolve_session_encryption_secret(config: AppConfig) -> str | None:
    """Resolve a stable secret for account session encryption.

    Resolution order (#1699): config.yaml/env (the escape hatch, merged into
    ``config.security`` by :func:`load_config`), then the opt-in machine-level
    OS secret store (``tg-agent key set``), then ``None``. Returns ``None``
    when no suitable secret is available. Account writes must refuse to
    persist sessions without a key; never use a well-known default.
    """
    if config.security.session_encryption_key:
        return config.security.session_encryption_key
    stored = read_stored_key()
    if stored:
        logger.info("Using SESSION_ENCRYPTION_KEY from the machine secret store (%s).", backend_name())
        return stored
    logger.warning(
        "No SESSION_ENCRYPTION_KEY configured. "
        "Adding or importing Telegram accounts requires a key; encrypted sessions cannot be read without it. "
        "Set SESSION_ENCRYPTION_KEY."
    )
    return None

