"""First-run ``tg-agent init`` and the resolver's init hint (#2437).

The #1959 resolver names ``~/.tg-agent/config.yaml`` as the default root it
knows, but nothing could create it — the first run on a clean machine was a
dead end (bug #2437). This suite pins the fix:

* ``init`` on a clean HOME creates the skeleton config at the default location
  and prints the next steps; a normal command then resolves the root;
* an existing config is never overwritten silently — refusal, or ``--force``;
* the no-root error carries a human hint naming ``tg-agent init`` while the
  machine-readable refusal shape stays (exit 1, nothing on stdout);
* ``--root`` / ``TG_AGENT_ROOT`` / a deliberate ``--config`` steer init exactly
  as they steer root resolution.

Offline, isolated HOME: ``Path.home()`` is monkeypatched onto tmp, no
Telegram, no host secret store (conftest sets ``TG_AGENT_SECRET_STORE=off``),
and the conftest-pinned ``TG_AGENT_ROOT`` is removed where the HOME fallback
is the case under test.
"""

from __future__ import annotations

import os
from pathlib import Path

import pytest
from typer.testing import CliRunner

import tg_agent.cli.typer_commands  # noqa: F401  (attaches commands to ``app``)
from tg_agent.cli.typer_app import app
from tg_agent.paths import DEFAULT_CONFIG_NAME, ROOT_ENV, USER_ROOT, resolve_cli_root

runner = CliRunner()

MARKER_CONFIG = "database:\n  path: keep.db\n"


@pytest.fixture(autouse=True)
def _isolated_home(monkeypatch, tmp_path):
    """No host ``~/.tg-agent``, no inherited root: HOME is this test's tmp.

    ``USERPROFILE`` is pinned too and ``Path.home`` patched outright: on
    Windows ``Path.home()`` ignores HOME, and ``init --force`` must never be
    able to reach the real user config (#2438 review). The skeleton credential
    env vars are cleared so the tests exercise the unset defaults even in a
    configured shell (load_config substitutes them into the skeleton).
    """
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setenv("USERPROFILE", str(home))
    monkeypatch.setattr(Path, "home", classmethod(lambda cls: home))
    monkeypatch.delenv(ROOT_ENV, raising=False)  # conftest pins TG_AGENT_ROOT
    monkeypatch.delenv("TG_API_ID", raising=False)
    monkeypatch.delenv("TG_API_HASH", raising=False)
    monkeypatch.delenv("SESSION_ENCRYPTION_KEY", raising=False)
    assert Path.home() == home  # the resolved home is temporary, never the host's


def _invoke(*args: str):
    return runner.invoke(app, list(args))


def _message(result) -> str:
    """The failure text a terminal user would see (see test_cli_root_resolution)."""
    return str(result.exception) if result.exception is not None else result.output


# --------------------------------------------------------------------------- #
# The bug: init creates what the resolver demands
# --------------------------------------------------------------------------- #


class TestInitCreatesDefaultRoot:
    def test_init_on_clean_home_creates_skeleton_and_next_steps(self, tmp_path):
        home = Path(os.environ["HOME"])
        assert not (home / USER_ROOT).exists()

        result = _invoke("init")

        assert result.exit_code == 0, result.output
        config = home / USER_ROOT / DEFAULT_CONFIG_NAME
        assert config.is_file()
        # The skeleton loads as pure defaults: no credentials required.
        from tg_agent.config import load_config

        config_obj = load_config(config)
        assert config_obj.database.path == "data/tg_search.db"
        assert config_obj.telegram.api_id == 0
        # The exact next commands are printed (up to a working account add).
        assert "account add" in result.output
        assert "account verify-code" in result.output

    def test_after_init_normal_commands_resolve_the_root(self, tmp_path):
        home = Path(os.environ["HOME"])
        root = home / USER_ROOT

        created = _invoke("init")
        assert created.exit_code == 0, created.output
        # The configured database file exists from init itself: the #1770
        # fixture fallback (data/test/tg_search_test.db) never fires, so the
        # onboarding steps write into the real project DB.
        assert "Database created" in created.output
        monkey_dir = tmp_path / "elsewhere"
        monkey_dir.mkdir()
        os.chdir(monkey_dir)  # the invocation cwd is never consulted (#1959)

        result = _invoke("account", "list")
        assert result.exit_code == 0, _message(result)
        assert not (root / "data" / "test" / "tg_search_test.db").exists()
        # The resolver now answers the well-known root on its own.
        assert resolve_cli_root() == root.resolve()

    def test_second_init_refuses_first_created_config(self):
        assert _invoke("init").exit_code == 0
        again = _invoke("init")
        assert again.exit_code != 0
        assert "refusing to overwrite" in again.output


# --------------------------------------------------------------------------- #
# No silent overwrite (#2437 acceptance)
# --------------------------------------------------------------------------- #


class TestNoSilentOverwrite:
    def _existing_project(self) -> Path:
        config = Path(os.environ["HOME"]) / USER_ROOT / DEFAULT_CONFIG_NAME
        config.parent.mkdir(parents=True, exist_ok=True)
        config.write_text(MARKER_CONFIG, encoding="utf-8")
        return config

    def test_existing_config_refused_and_untouched(self):
        config = self._existing_project()

        result = _invoke("init")

        assert result.exit_code != 0
        # CliRunner mixes stderr into output; the refusal text names the way out.
        assert "--force" in result.output
        assert config.read_text(encoding="utf-8") == MARKER_CONFIG

    def test_force_overwrites_loudly(self):
        config = self._existing_project()

        result = _invoke("init", "--force")

        assert result.exit_code == 0, result.output
        assert "Overwriting existing config" in result.output
        assert MARKER_CONFIG not in config.read_text(encoding="utf-8")
        assert "${TG_API_ID}" in config.read_text(encoding="utf-8")


# --------------------------------------------------------------------------- #
# The resolver hint: same refusal shape, human hint added
# --------------------------------------------------------------------------- #


class TestResolverHint:
    def test_no_root_error_names_init_with_unchanged_refusal_shape(self, tmp_path):
        neutral = tmp_path / "neutral"
        neutral.mkdir()
        os.chdir(neutral)

        result = _invoke("settings", "info")

        assert result.exit_code == 1
        message = _message(result)
        assert "no tg-agent root" in message  # the #1959 cause is intact
        assert "TG_AGENT_ROOT" in message
        assert "tg-agent init" in message  # the added human hint

    def test_resolver_unit_message_carries_hint(self):
        from tg_agent.paths import CliRootNotFoundError

        with pytest.raises(CliRootNotFoundError, match="tg-agent init"):
            resolve_cli_root()


# --------------------------------------------------------------------------- #
# Explicit targets: --root / TG_AGENT_ROOT / --config
# --------------------------------------------------------------------------- #


class TestInitTargets:
    def test_root_flag_creates_named_root_not_home(self, tmp_path):
        target = tmp_path / "proj"

        result = _invoke("--root", str(target), "init")

        assert result.exit_code == 0, result.output
        assert (target / DEFAULT_CONFIG_NAME).is_file()
        assert not (Path(os.environ["HOME"]) / USER_ROOT / DEFAULT_CONFIG_NAME).exists()

    def test_steps_carry_root_even_with_competing_default(self, tmp_path):
        """A fresh process must land in the SAME project: the printed account
        commands carry the selected --root, so a competing default root
        (~/.tg-agent of another project) can never capture them."""
        target = tmp_path / "proj"
        competing = Path(os.environ["HOME"]) / USER_ROOT
        competing.mkdir(parents=True)
        (competing / DEFAULT_CONFIG_NAME).write_text(
            "database:\n  path: competing.db\n", encoding="utf-8"
        )

        result = _invoke("--root", str(target), "init")

        assert result.exit_code == 0, result.output
        assert f"tg-agent --root {target} account add" in result.output
        assert f"tg-agent --root {target} account verify-code" in result.output
        assert f"tg-agent --root {target} key set" in result.output

    def test_steps_carry_explicit_config(self, tmp_path):
        named = tmp_path / "conf" / "prod.yaml"

        result = _invoke("--config", str(named), "init")

        assert result.exit_code == 0, result.output
        assert f"tg-agent --config {named} account add" in result.output
        assert f"tg-agent --config {named} key set" in result.output

    def test_relative_root_prints_absolute_and_followup_from_elsewhere(self, monkeypatch, tmp_path):
        """A relative --root is anchored to the invocation directory before it
        is printed: the follow-up line must select the same project from any
        other working directory (#2438 review)."""
        import shlex

        base = tmp_path / "workbase"
        base.mkdir()
        monkeypatch.chdir(base)

        result = _invoke("--root", "proj_rel", "init")

        assert result.exit_code == 0, result.output
        abs_root = base / "proj_rel"
        assert (abs_root / DEFAULT_CONFIG_NAME).is_file()
        assert f"--root {shlex.quote(str(abs_root))} account add" in result.output

        elsewhere = tmp_path / "elsewhere2"
        elsewhere.mkdir()
        monkeypatch.chdir(elsewhere)
        follow = _invoke("--root", str(abs_root), "account", "list")
        assert follow.exit_code == 0, _message(follow)

    def test_steps_name_session_key_not_api_flags(self):
        """The steps show how to set SESSION_ENCRYPTION_KEY (#2438 review:
        send-code refuses without it) and do not advertise --api-id/--api-hash
        (verify-code would not inherit them from the pending login state).
        The fixture clears the credential env vars this relies on."""
        result = _invoke("init")

        assert result.exit_code == 0, result.output
        assert "SESSION_ENCRYPTION_KEY" in result.output
        assert "--api-id" not in result.output

    def test_root_env_used_without_flag(self, monkeypatch, tmp_path):
        target = tmp_path / "env-proj"
        monkeypatch.setenv(ROOT_ENV, str(target))

        result = _invoke("init")

        assert result.exit_code == 0, result.output
        assert (target / DEFAULT_CONFIG_NAME).is_file()

    def test_explicit_config_names_the_file_itself(self, tmp_path):
        named = tmp_path / "conf" / "prod.yaml"

        result = _invoke("--config", str(named), "init")

        assert result.exit_code == 0, result.output
        assert named.is_file()
        assert not (named.parent / DEFAULT_CONFIG_NAME).exists()

    def test_existing_named_config_refused_too(self, tmp_path):
        named = tmp_path / "proj"
        named.mkdir()
        (named / DEFAULT_CONFIG_NAME).write_text(MARKER_CONFIG, encoding="utf-8")

        result = _invoke("--config", str(named / DEFAULT_CONFIG_NAME), "init")

        assert result.exit_code != 0
        assert (named / DEFAULT_CONFIG_NAME).read_text(encoding="utf-8") == MARKER_CONFIG
