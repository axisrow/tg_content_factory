import codecs
import locale
import logging
import os
from pathlib import Path

import click
import pytest
import yaml

from tg_agent.config import (
    AppConfig,
    ConfigError,
    load_cli_config,
    load_config,
    parse_proxy_url,
    resolve_session_encryption_secret,
)


def test_default_config():
    config = AppConfig()
    assert config.web.port == 8080
    assert config.scheduler.collect_interval_minutes == 60
    assert config.database.path == "data/tg_search.db"
    assert config.llm.enabled is False


def test_load_config_missing_file(tmp_path):
    config = load_config(tmp_path / "nonexistent.yaml")
    assert config.web.port == 8080


def test_load_config_with_env_substitution(tmp_path, monkeypatch):
    monkeypatch.setenv("TG_API_ID", "12345")
    monkeypatch.setenv("TG_API_HASH", "abcdef")
    config_file = tmp_path / "test_config.yaml"
    config_file.write_text("telegram:\n  api_id: ${TG_API_ID}\n  api_hash: ${TG_API_HASH}\n")
    config = load_config(config_file)
    assert config.telegram.api_id == 12345
    assert config.telegram.api_hash == "abcdef"


def test_load_config_with_empty_env(tmp_path, monkeypatch):
    """Empty env vars should fall back to Pydantic defaults, not crash."""
    monkeypatch.delenv("TG_API_ID", raising=False)
    monkeypatch.delenv("TG_API_HASH", raising=False)
    monkeypatch.delenv("LLM_API_KEY", raising=False)
    config_file = tmp_path / "test_config.yaml"
    config_file.write_text(
        "telegram:\n  api_id: ${TG_API_ID}\n  api_hash: ${TG_API_HASH}\n"
        "llm:\n  api_key: ${LLM_API_KEY}\n"
    )
    config = load_config(config_file)
    assert config.telegram.api_id == 0
    assert config.telegram.api_hash == ""
    assert config.llm.api_key == ""
    assert config.agent.fallback_model == ""
    assert config.agent.fallback_api_key == ""


def test_load_config_reads_telegram_credentials_directly_from_env_without_placeholders(
    tmp_path, monkeypatch
):
    monkeypatch.setenv("TG_API_ID", "77777")
    monkeypatch.setenv("TG_API_HASH", "hash-from-env")
    config_file = tmp_path / "test_config.yaml"
    config_file.write_text("web:\n  port: 9090\n")

    config = load_config(config_file)

    assert config.web.port == 9090
    assert config.telegram.api_id == 77777
    assert config.telegram.api_hash == "hash-from-env"


# --- TG_PROXY parsing (parse_proxy_url / load_config override) ---


def test_parse_proxy_url_socks5_with_auth_unquotes_credentials():
    proxy = parse_proxy_url("socks5://tg:p%40ss@203.0.113.10:1080")
    assert proxy == {
        "proxy_type": "socks5",
        "addr": "203.0.113.10",
        "port": 1080,
        "rdns": True,
        "username": "tg",
        "password": "p@ss",
    }


def test_parse_proxy_url_socks5_no_auth_omits_credentials():
    proxy = parse_proxy_url("socks5://127.0.0.1:9050")
    assert proxy == {"proxy_type": "socks5", "addr": "127.0.0.1", "port": 9050, "rdns": True}


def test_parse_proxy_url_one_sided_credentials_set_only_present_field():
    # A blank username must not reach python-socks as username="" — that would
    # start a doomed SOCKS5 auth instead of passing just the password.
    assert parse_proxy_url("socks5://:s3cret@h:1080") == {
        "proxy_type": "socks5",
        "addr": "h",
        "port": 1080,
        "rdns": True,
        "password": "s3cret",
    }
    assert parse_proxy_url("socks5://uer@h:1080") == {
        "proxy_type": "socks5",
        "addr": "h",
        "port": 1080,
        "rdns": True,
        "username": "uer",
    }


def test_parse_proxy_url_http_defaults_port():
    assert parse_proxy_url("http://proxy.local") == {
        "proxy_type": "http",
        "addr": "proxy.local",
        "port": 8080,
        "rdns": True,
    }


def test_parse_proxy_url_empty_returns_none():
    assert parse_proxy_url("") is None
    assert parse_proxy_url("   ") is None


def test_parse_proxy_url_rejects_bad_scheme_and_missing_host():
    with pytest.raises(ValueError, match="TG_PROXY"):
        parse_proxy_url("ftp://h:1")
    with pytest.raises(ValueError, match="TG_PROXY"):
        parse_proxy_url("socks5://")


def test_parse_proxy_url_missing_host_does_not_echo_the_url():
    """#2351 review: the refusal carried the whole URL, the user and the password
    included — and the loader hands that text on as the command's `Error:` line
    and as the warning the control commands log."""
    with pytest.raises(ValueError) as excinfo:
        parse_proxy_url("http://operator:PLACEHOLDER-SECRET@")

    message = str(excinfo.value)
    assert "PLACEHOLDER-SECRET" not in message
    assert "operator" not in message
    assert "TG_PROXY" in message and "missing host" in message


def test_load_config_tg_proxy_env_override(tmp_path, monkeypatch):
    monkeypatch.setenv("TG_PROXY", "socks5://u:p@h:1080")
    config = load_config(tmp_path / "missing.yaml")
    assert config.telegram_runtime.proxy == {
        "proxy_type": "socks5",
        "addr": "h",
        "port": 1080,
        "rdns": True,
        "username": "u",
        "password": "p",
    }


def test_load_config_tg_proxy_unset_is_none(tmp_path, monkeypatch):
    monkeypatch.delenv("TG_PROXY", raising=False)
    config = load_config(tmp_path / "missing.yaml")
    assert config.telegram_runtime.proxy is None


def test_load_config_tg_proxy_malformed_fails_fast(tmp_path, monkeypatch):
    monkeypatch.setenv("TG_PROXY", "ftp://h:1")
    # The loader's own refusal (#2351): one line `main()` renders, not a
    # ValueError traceback in every command of the root.
    with pytest.raises(ConfigError, match="TG_PROXY"):
        load_config(tmp_path / "missing.yaml")


def test_load_config_reads_telegram_credentials_from_env_when_config_missing(monkeypatch, tmp_path):
    monkeypatch.setenv("TG_API_ID", "88888")
    monkeypatch.setenv("TG_API_HASH", "missing-file-hash")

    config = load_config(tmp_path / "missing.yaml")

    assert config.telegram.api_id == 88888
    assert config.telegram.api_hash == "missing-file-hash"


def test_load_config_reads_agent_fallback_directly_from_env_without_placeholders(
    monkeypatch, tmp_path
):
    monkeypatch.setenv("AGENT_MODEL", "claude-sonnet-4-6")
    monkeypatch.setenv("AGENT_FALLBACK_MODEL", "openai:gpt-4.1-mini")
    monkeypatch.setenv("AGENT_FALLBACK_API_KEY", "fallback-key")

    config = load_config(tmp_path / "missing.yaml")

    assert config.agent.model == "claude-sonnet-4-6"
    assert config.agent.fallback_model == "openai:gpt-4.1-mini"
    assert config.agent.fallback_api_key == "fallback-key"


def test_load_config_warns_on_invalid_agent_fallback_model(monkeypatch, tmp_path, caplog):
    monkeypatch.setenv("AGENT_FALLBACK_MODEL", "llama3")
    caplog.set_level("WARNING")

    config = load_config(tmp_path / "missing.yaml")

    assert config.agent.fallback_model == "llama3"
    assert "Invalid AGENT_FALLBACK_MODEL" in caplog.text


# --- a key the config does not know, a value it refuses (#2353) ---

_CONFIG_WARNINGS = "tg_agent.config"


@pytest.fixture
def no_fallback_model_env(monkeypatch):
    """A host ``AGENT_FALLBACK_MODEL`` adds a warning of its own to every load."""
    monkeypatch.delenv("AGENT_FALLBACK_MODEL", raising=False)


def _config_warnings(caplog) -> list[str]:
    """The WARNING records ``load_config`` logged, formatted."""
    return [
        record.getMessage()
        for record in caplog.records
        if record.name == _CONFIG_WARNINGS and record.levelno == logging.WARNING
    ]


def test_load_config_names_an_unknown_key_and_the_file_in_one_warning(
    tmp_path, caplog, no_fallback_model_env
):
    """A mistyped key was dropped without a word (#2353): the interval the operator
    meant never applied while ``scheduler status`` showed the default."""
    config_file = tmp_path / "config.yaml"
    config_file.write_text("scheduler:\n  colect_interval_minutes: 5\n")
    caplog.set_level("WARNING")

    config = load_config(config_file)

    assert config.scheduler.collect_interval_minutes == 60  # an existing file keeps loading
    warnings = _config_warnings(caplog)
    assert len(warnings) == 1, warnings
    assert str(config_file) in warnings[0]
    assert "scheduler.colect_interval_minutes" in warnings[0]
    assert "scheduler.collect_interval_minutes" in warnings[0]  # the key they meant


def test_load_config_names_a_mistyped_section_as_the_unknown_key(
    tmp_path, caplog, no_fallback_model_env
):
    """``schedul:`` reads as one unknown section — not as every key below it."""
    config_file = tmp_path / "config.yaml"
    config_file.write_text("schedul:\n  collect_interval_minutes: 5\n")
    caplog.set_level("WARNING")

    config = load_config(config_file)

    assert config.scheduler.collect_interval_minutes == 60
    warnings = _config_warnings(caplog)
    assert len(warnings) == 1, warnings
    assert str(config_file) in warnings[0]
    assert "schedul" in warnings[0]
    assert "scheduler" in warnings[0]  # the section they meant
    assert "schedul.collect_interval_minutes" not in warnings[0]


def test_load_config_names_an_unknown_key_whose_unset_placeholder_dropped_it(
    tmp_path, caplog, no_fallback_model_env, monkeypatch
):
    """#2353 review: the unknown-key check ran on the SUBSTITUTED mapping, and a
    key whose placeholder resolved to an empty string was dropped by it — a
    mistyped key behind ``${INTERVAL}`` with the variable unset warned about
    nothing and left the default in force, silently. The keys are read off the
    raw mapping; the substituted values are what the model still validates."""
    monkeypatch.delenv("INTERVAL", raising=False)
    config_file = tmp_path / "config.yaml"
    config_file.write_text('scheduler:\n  colect_interval_minutes: "${INTERVAL}"\n')
    caplog.set_level("WARNING")

    config = load_config(config_file)

    assert config.scheduler.collect_interval_minutes == 60  # the dropped key defaulted, the file loads
    warnings = _config_warnings(caplog)
    assert len(warnings) == 1, warnings
    assert str(config_file) in warnings[0]
    assert "scheduler.colect_interval_minutes" in warnings[0]  # the typo, still named
    assert "scheduler.collect_interval_minutes" in warnings[0]


def test_load_config_lists_every_unknown_key_of_a_file_in_one_warning(
    tmp_path, caplog, no_fallback_model_env
):
    config_file = tmp_path / "config.yaml"
    config_file.write_text(
        "scheduler:\n  colect_interval_minutes: 5\n  delay_between_channel_sec: 3\n"
        "unknown_section: 1\n"
    )
    caplog.set_level("WARNING")

    load_config(config_file)

    warnings = _config_warnings(caplog)
    assert len(warnings) == 1, warnings
    for key in (
        "scheduler.colect_interval_minutes",
        "scheduler.delay_between_channel_sec",
        "unknown_section",
    ):
        assert key in warnings[0]


def test_load_config_is_silent_for_the_keys_the_models_know(
    tmp_path, caplog, no_fallback_model_env
):
    """No false alarm on a well-formed file: every section, the free-form ``gateway``
    dict and the ``plugins_disabled`` list are known."""
    config_file = tmp_path / "config.yaml"
    config_file.write_text(
        yaml.safe_dump(
            {
                "plugins_disabled": ["example"],
                "telegram": {"api_id": 1, "api_hash": "hash"},
                "telegram_runtime": {"backend_mode": "auto"},
                "web": {"host": "127.0.0.1", "port": 8080, "password": "pass"},
                "scheduler": {"collect_interval_minutes": 30},
                "notifications": {"admin_chat_id": None},
                "database": {"path": "data/tg_search.db"},
                "llm": {"enabled": False},
                "agent": {"model": "model"},
                "security": {"session_encryption_key": "key"},
                "production_limits": {"enabled": True},
                "gateway": {"anything": "goes"},
            }
        )
    )
    caplog.set_level("WARNING")

    config = load_config(config_file)

    assert config.scheduler.collect_interval_minutes == 30
    assert _config_warnings(caplog) == []


def test_shipped_config_yaml_has_no_unknown_key(caplog, no_fallback_model_env):
    """The file the repository ships must not warn on every command."""
    caplog.set_level("WARNING")

    load_config("config.yaml")

    assert _config_warnings(caplog) == []


@pytest.mark.parametrize("interval", [-5, 0])
def test_load_config_refuses_a_collect_interval_below_one_minute(tmp_path, interval):
    """``scheduler status`` showed ``Interval: -5 min`` and the worker clamped the value
    to a pass every minute (#2353): the loader refuses it as ``settings set`` does."""
    from tg_agent.config import ConfigError

    config_file = tmp_path / "config.yaml"
    config_file.write_text(f"scheduler:\n  collect_interval_minutes: {interval}\n")

    with pytest.raises(ConfigError) as excinfo:
        load_config(config_file)

    # A ClickException: ``main()`` renders ``Error: …`` and exits 1, no traceback.
    assert isinstance(excinfo.value, click.ClickException)
    message = str(excinfo.value)
    assert str(config_file) in message
    assert f"scheduler.collect_interval_minutes = {interval}" in message
    assert "1 or more" in message
    assert "not loaded" in message


def test_load_config_renders_a_value_a_model_refuses_as_a_config_error(tmp_path):
    """Every refusal of a ``*Config`` model leaves the loader as the same clean error."""
    from tg_agent.config import ConfigError

    config_file = tmp_path / "config.yaml"
    config_file.write_text("database:\n  cache_size_kb: 0\n")

    with pytest.raises(ConfigError) as excinfo:
        load_config(config_file)

    message = str(excinfo.value)
    assert str(config_file) in message
    assert "database.cache_size_kb = 0" in message
    assert "greater than 0" in message


def test_load_config_error_never_shows_a_secret_looking_value(tmp_path):
    """The refusal names the key; a password/key/hash value stays out of the line."""
    from tg_agent.config import ConfigError

    config_file = tmp_path / "config.yaml"
    config_file.write_text("web:\n  password: 12345678\n")

    with pytest.raises(ConfigError) as excinfo:
        load_config(config_file)

    message = str(excinfo.value)
    assert "web.password" in message
    assert "12345678" not in message


# --- stop / restart / daemon status locate a daemon on a refused file (#2353) ---


def test_load_control_config_is_the_config_of_a_valid_file(tmp_path, caplog, no_fallback_model_env):
    from tg_agent.config import load_control_config

    config_file = tmp_path / "config.yaml"
    config_file.write_text("database:\n  path: data/prod.db\n")
    caplog.set_level("WARNING")

    config = load_control_config(config_file)

    assert config.database.path == "data/prod.db"
    assert _config_warnings(caplog) == []


def test_load_control_config_keeps_the_paths_of_a_refused_file(tmp_path, caplog, no_fallback_model_env):
    """The refusal that stops the worker must not stop `stop`: said once as a
    warning, with the database path the file names."""
    from tg_agent.config import load_control_config

    config_file = tmp_path / "config.yaml"
    config_file.write_text(
        "database:\n  path: data/prod.db\nscheduler:\n  collect_interval_minutes: -5\n"
    )
    caplog.set_level("WARNING")

    config = load_control_config(config_file)

    assert config.database.path == "data/prod.db"
    warnings = _config_warnings(caplog)
    assert len(warnings) == 1, warnings
    assert str(config_file) in warnings[0]
    assert "scheduler.collect_interval_minutes = -5" in warnings[0]


@pytest.mark.parametrize(
    ("body", "expected_path"),
    [
        ("database:\n  path: data/prod.db\n  cache_size_kb: 0\n", "data/prod.db"),
        ("database:\n  cache_size_kb: 0\n", "data/tg_search.db"),
        ("database: 5\n", "data/tg_search.db"),
    ],
)
def test_load_control_config_keeps_the_path_of_a_refused_database_section(
    tmp_path, caplog, no_fallback_model_env, body, expected_path
):
    """A database section the model refuses still names where the PID file sits;
    without a path the default store answers."""
    from tg_agent.config import load_control_config

    config_file = tmp_path / "config.yaml"
    config_file.write_text(body)
    caplog.set_level("WARNING")

    config = load_control_config(config_file)

    assert config.database.path == expected_path
    assert len(_config_warnings(caplog)) == 1


# --- a config.yaml that cannot be read or parsed names no path (#2351) ---


@pytest.mark.parametrize(
    ("body", "special", "phrase"),
    [
        pytest.param(
            "database:\n  path: data/prod.db\nscheduler: [\n",
            None,
            "Invalid YAML in config file",
            id="not-yaml",
        ),
        pytest.param("- a\n", None, "the file holds one list value", id="not-a-mapping"),
        pytest.param(
            "database:\n  path: data/prod.db\n", "unreadable", "Cannot read config file", id="unreadable"
        ),
    ],
)
def test_load_control_config_answers_the_default_paths_of_a_file_that_names_none(
    tmp_path, caplog, no_fallback_model_env, body, special, phrase
):
    """A file that cannot be read or parsed, or that is no mapping of sections,
    leaves no `database` section to go on with: the default store answers, and
    the refusal is said once, as a warning."""
    from tg_agent.config import load_control_config

    config_file = tmp_path / "config.yaml"
    config_file.write_text(body, encoding="utf-8")
    if special == "unreadable":
        config_file.chmod(0o000)
        if os.access(config_file, os.R_OK):
            config_file.chmod(0o600)
            pytest.skip("this user reads a file without read permission (root)")
    caplog.set_level("WARNING")
    try:
        config = load_control_config(config_file)
    finally:
        config_file.chmod(0o600)

    assert config.database.path == "data/tg_search.db"
    warnings = _config_warnings(caplog)
    assert len(warnings) == 1, warnings
    assert str(config_file) in warnings[0] and phrase in warnings[0]
    assert "go on with the default paths" in warnings[0]


def test_load_control_config_keeps_the_paths_of_a_file_refused_for_its_proxy(
    tmp_path, caplog, monkeypatch, no_fallback_model_env
):
    """A `TG_PROXY` the runtime cannot use is refused after the file was read:
    its `database` section stands, and the control config carries no proxy."""
    from tg_agent.config import load_control_config

    config_file = tmp_path / "config.yaml"
    config_file.write_text("database:\n  path: data/prod.db\n", encoding="utf-8")
    monkeypatch.setenv("TG_PROXY", "ftp://h:1")
    caplog.set_level("WARNING")

    config = load_control_config(config_file)

    assert config.database.path == "data/prod.db"
    assert config.telegram_runtime.proxy is None
    warnings = _config_warnings(caplog)
    assert len(warnings) == 1, warnings
    assert "TG_PROXY: unsupported scheme" in warnings[0]
    assert "go on with the paths the file still names" in warnings[0]


def test_shipped_config_yaml_web_host_overridable_via_env(monkeypatch):
    """The repo's own config.yaml must let WEB_HOST override the loopback
    default, or Docker (which bind-mounts this exact file) can never expose
    the panel outside its network namespace (#1305 follow-up)."""
    monkeypatch.setenv("WEB_HOST", "0.0.0.0")
    config = load_config("config.yaml")
    assert config.web.host == "0.0.0.0"


def test_shipped_config_yaml_web_host_defaults_to_loopback(monkeypatch):
    """Without WEB_HOST set, native execution keeps the safe loopback default."""
    monkeypatch.delenv("WEB_HOST", raising=False)
    config = load_config("config.yaml")
    assert config.web.host == "127.0.0.1"


def test_docker_compose_stack_is_worker_only():
    """The Docker stack is worker-only (automation-first): the web panel is the
    separate tg-webui package and is not part of the image, so the compose file
    must not publish a web port nor set the web-only WEB_HOST knob (the old
    panel-serving stack needed both, #1305 follow-up)."""
    compose_path = Path(__file__).resolve().parent.parent / "docker-compose.yml"
    compose = yaml.safe_load(compose_path.read_text())
    service = next(iter(compose["services"].values()))
    assert not service.get("ports", []), (
        "worker-only compose must not publish ports; the web panel ships "
        "separately as tg-webui"
    )
    assert "WEB_HOST=0.0.0.0" not in service.get("environment", []), (
        "WEB_HOST is a web-panel knob; the worker-only stack must not set it"
    )


def test_resolve_session_encryption_secret_prefers_explicit_key():
    config = AppConfig()
    config.security.session_encryption_key = "explicit-session-key"
    config.web.password = "web-pass"
    assert resolve_session_encryption_secret(config) == "explicit-session-key"


def test_resolve_session_encryption_secret_does_not_fallback_to_web_pass():
    config = AppConfig()
    config.web.password = "web-pass"
    assert resolve_session_encryption_secret(config) is None


# --- a config.yaml that cannot be loaded is refused, not a traceback (#2351) ---


def test_load_config_refuses_a_file_that_is_not_yaml(tmp_path):
    """A YAML syntax error names the file, the line and the column on one line.

    It used to leave every command of the root in a raw `ParserError`.
    """
    path = tmp_path / "broken.yaml"
    path.write_text("scheduler: [\n", encoding="utf-8")

    with pytest.raises(ConfigError) as excinfo:
        load_config(path)

    message = str(excinfo.value)
    assert message.startswith(f"Invalid YAML in config file {path.resolve()}: ")
    assert "expected the node content, but found '<stream end>' (line 2, column 1)" in message
    assert "\n" not in message


@pytest.mark.parametrize(
    ("body", "holds"),
    [
        pytest.param("- a\n", "list", id="list"),
        pytest.param("42\n", "int", id="scalar"),
        pytest.param("just a string\n", "str", id="string"),
        pytest.param("false\n", "bool", id="false-scalar"),
        pytest.param("0\n", "int", id="zero-scalar"),
        pytest.param("[]\n", "list", id="empty-list"),
    ],
)
def test_load_config_refuses_a_file_that_is_not_a_mapping(tmp_path, body, holds):
    """A list or a scalar is no configuration: pydantic's "Input should be a
    valid dictionary or instance of AppConfig" used to be a traceback."""
    path = tmp_path / "flat.yaml"
    path.write_text(body, encoding="utf-8")

    with pytest.raises(ConfigError) as excinfo:
        load_config(path)

    message = str(excinfo.value)
    assert message.startswith(
        f"{path.resolve()}: invalid configuration — the file holds one {holds} value, "
        "expected a mapping of sections"
    )
    assert "The file was not loaded." in message


def test_load_config_refuses_a_directory(tmp_path):
    """`--config` naming a directory used to end in `IsADirectoryError`."""
    with pytest.raises(ConfigError) as excinfo:
        load_config(tmp_path)

    assert str(excinfo.value).startswith(f"Cannot read config file {tmp_path.resolve()}: Is a directory")


def test_load_config_refuses_a_file_without_read_permission(tmp_path):
    path = tmp_path / "unreadable.yaml"
    path.write_text("web:\n  port: 8080\n", encoding="utf-8")
    path.chmod(0o000)
    if os.access(path, os.R_OK):
        path.chmod(0o600)
        pytest.skip("this user reads a file without read permission (root)")
    try:
        with pytest.raises(ConfigError) as excinfo:
            load_config(path)
    finally:
        path.chmod(0o600)

    assert str(excinfo.value).startswith(f"Cannot read config file {path.resolve()}: Permission denied")


def test_load_config_refuses_a_file_that_is_not_text(tmp_path):
    """Bytes the text decoder rejects are a file that cannot be read, not a
    UnicodeDecodeError traceback."""
    if codecs.lookup(locale.getpreferredencoding(False)).name != "utf-8":
        pytest.skip("the locale decoder is not UTF-8: these bytes may be valid text in it")
    path = tmp_path / "binary.yaml"
    path.write_bytes(b"web:\n  port: \xff\xfe\x80\n")

    with pytest.raises(ConfigError) as excinfo:
        load_config(path)

    assert str(excinfo.value).startswith(f"Cannot read config file {path.resolve()}: ")
    assert "The file was not loaded." in str(excinfo.value)


@pytest.mark.parametrize(
    "body",
    ["null\n", "~\n", "Null\n", "NULL\n", "---\n# a marker, a comment, then the word\nnull\n", "\ufeffnull\n"],
    ids=["null", "tilde", "capitalised", "upper", "after-a-marker", "behind-a-bom"],
)
def test_load_config_refuses_a_file_that_says_null(tmp_path, body):
    """#2351 review: `yaml.safe_load` answers None for an explicit `null` / `~`
    document as well as for an empty one, and the loader took both for the
    default configuration — the silent default database the refusal of the
    other non-mappings exists to prevent. A text that still says something
    without its comments and document markers names null on purpose: the same
    refusal, with `NoneType`."""
    path = tmp_path / "null.yaml"
    path.write_text(body, encoding="utf-8")

    with pytest.raises(ConfigError) as excinfo:
        load_config(path)

    message = str(excinfo.value)
    assert message.startswith(
        f"{path.resolve()}: invalid configuration — the file holds one NoneType value, "
        "expected a mapping of sections"
    )
    assert "The file was not loaded." in message


@pytest.mark.parametrize(
    "body",
    [
        "",
        "\n",
        "# a comment and nothing else\n",
        "# one comment\n# another\n",
        "---\n",
        "---\n# a marker, a comment\n",
        "\ufeff# a comment behind a byte-order mark\n",
        "\ufeff\n",
    ],
    ids=[
        "empty",
        "blank-line",
        "comment",
        "comments",
        "marker",
        "marker-and-comment",
        "bom-and-comment",
        "bom-alone",
    ],
)
def test_load_config_keeps_the_defaults_for_an_absent_document(tmp_path, body):
    """An empty file and a comments-only one hold no document: the default
    configuration — a UTF-8 byte-order mark in front included (an editor writes
    one, and the YAML parser skips it)."""
    path = tmp_path / "absent.yaml"
    path.write_text(body, encoding="utf-8")

    assert load_config(path).database.path == AppConfig().database.path


# --- the strict CLI load: missing, empty and invalid are three refusals (#2420) ---


def test_config_error_carries_the_invalid_identifier_by_default(tmp_path):
    """Every refusal of the permissive loader is a `CONFIG_INVALID` one."""
    path = tmp_path / "broken.yaml"
    path.write_text("scheduler: [\n", encoding="utf-8")

    with pytest.raises(ConfigError) as excinfo:
        load_config(path)

    assert excinfo.value.identifier == "CONFIG_INVALID"


def test_load_cli_config_of_a_missing_file_is_config_not_found(tmp_path):
    """`load_config` answers an absent file with the defaults (#2420 keeps that
    for internal callers); the CLI load names the file that was expected."""
    path = tmp_path / "absent.yaml"

    with pytest.raises(ConfigError) as excinfo:
        load_cli_config(path)

    assert excinfo.value.identifier == "CONFIG_NOT_FOUND"
    assert str(excinfo.value) == (
        f"{path.resolve()}: no config file there — a project needs a config.yaml "
        "(an explicit `{}` opts into the defaults)"
    )
    # The permissive loader keeps its shape: the defaults, the environment's
    # direct fallbacks included.
    permissive = load_config(path)
    assert permissive.database.path == AppConfig().database.path
    assert permissive.web.port == AppConfig().web.port


@pytest.mark.parametrize(
    "body",
    [
        pytest.param("", id="empty"),
        pytest.param("   \n\n   \n", id="whitespace"),
        pytest.param("# a comment\n# another\n", id="comments"),
        pytest.param("---\n", id="marker-only"),
    ],
)
def test_load_cli_config_refuses_a_file_that_holds_no_document(tmp_path, body):
    """An empty, whitespace-only or comment-only file is `yaml.safe_load → None`
    — the same `or {}` path a missing file took. The CLI names it CONFIG_EMPTY."""
    path = tmp_path / "config.yaml"
    path.write_text(body, encoding="utf-8")

    with pytest.raises(ConfigError) as excinfo:
        load_cli_config(path)

    assert excinfo.value.identifier == "CONFIG_EMPTY"
    assert str(excinfo.value) == (
        f"{path.resolve()}: the file is empty (no configuration document) — write a "
        "config.yaml, or an explicit `{}` to opt into the defaults"
    )


@pytest.mark.parametrize(
    ("body", "reason"),
    [
        pytest.param("null\n", "holds null", id="null"),
        pytest.param("~\n", "holds null", id="tilde"),
        pytest.param("false\n", "holds one bool value", id="false"),
        pytest.param("0\n", "holds one int value", id="zero"),
        pytest.param("- scheduler\n", "holds one list value", id="list"),
        pytest.param("scheduler: [\n", "Invalid YAML", id="malformed"),
        pytest.param(
            "scheduler:\n  collect_interval_minutes: -5\n",
            "scheduler.collect_interval_minutes = -5",
            id="schema",
        ),
    ],
)
def test_load_cli_config_refuses_a_document_that_is_no_mapping_as_invalid(tmp_path, body, reason):
    """Explicit null, scalars, lists, malformed YAML and a refused value are
    CONFIG_INVALID — a file that says the wrong thing, not one that says nothing."""
    path = tmp_path / "config.yaml"
    path.write_text(body, encoding="utf-8")

    with pytest.raises(ConfigError) as excinfo:
        load_cli_config(path)

    assert excinfo.value.identifier == "CONFIG_INVALID"
    assert str(path.resolve()) in str(excinfo.value)
    assert reason in str(excinfo.value)
    assert "\n" not in str(excinfo.value)


def test_load_cli_config_accepts_an_explicit_empty_mapping(tmp_path, monkeypatch):
    """A deliberately supplied `{}` is valid and opts into the defaults."""
    monkeypatch.delenv("TG_PROXY", raising=False)
    path = tmp_path / "config.yaml"
    path.write_text("{}\n", encoding="utf-8")

    config = load_cli_config(path)

    defaults = load_config(tmp_path / "absent.yaml")  # the defaults, environment included
    assert config == defaults
    assert config.database.path == "data/tg_search.db"


def test_load_cli_config_loads_the_env_of_the_root_before_validating(tmp_path, monkeypatch):
    """A `${VAR}` the environment fills is validated with its value: the
    environment is read at the load, no second permissive pass afterwards."""
    path = tmp_path / "config.yaml"
    path.write_text("scheduler:\n  collect_interval_minutes: ${COLLECT_MIN}\n", encoding="utf-8")
    monkeypatch.setenv("COLLECT_MIN", "5")

    assert load_cli_config(path).scheduler.collect_interval_minutes == 5

    monkeypatch.setenv("COLLECT_MIN", "0")
    with pytest.raises(ConfigError) as excinfo:
        load_cli_config(path)
    assert excinfo.value.identifier == "CONFIG_INVALID"
    assert "scheduler.collect_interval_minutes = 0" in str(excinfo.value)


def test_config_error_renders_with_its_identifier():
    """`ClickException.show` prints `Error [<identifier>]: <message>`."""
    error = ConfigError("something is wrong", identifier="CONFIG_INVALID")

    assert error.format_message() == "[CONFIG_INVALID]: something is wrong"


def test_load_cli_config_never_shows_a_secret_looking_value(tmp_path):
    """The masking rule of #2353 holds on the strict path: the identifier and the
    key are named, the value is not."""
    config_file = tmp_path / "config.yaml"
    config_file.write_text("web:\n  password: 12345678\n")

    with pytest.raises(ConfigError) as excinfo:
        load_cli_config(config_file)

    line = excinfo.value.format_message()
    assert line.startswith("[CONFIG_INVALID]: ")
    assert "web.password" in line
    assert "12345678" not in line
