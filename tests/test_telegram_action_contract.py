"""Architecture tests for the Telegram action contract."""
from __future__ import annotations

import ast
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from tg_agent.agent.tools import build_agent_tool_registry
from tg_agent.services.telegram_action_inventory import TELEGRAM_ACTION_INVENTORY

PROJECT_ROOT = Path(__file__).resolve().parents[1]

RAW_TELETHON_ALLOWED = {
    Path("tg_agent/telegram/backends.py"),
    Path("tg_agent/telegram/auth.py"),
}

# Scanned source tree: the core. The web-panel half of the guard moved with the
# panel into the tg-webui repo (extraction after #1720 wave 3).
SOURCE_ROOTS = (PROJECT_ROOT / "tg_agent",)


def _iter_sources() -> list[Path]:
    return sorted(p for root in SOURCE_ROOTS for p in root.rglob("*.py") if "__pycache__" not in p.parts)


ENTRYPOINT_ROOTS = (
    Path("tg_agent/cli"),
    Path("tg_agent/agent/tools"),
    Path("tg_agent/services/pipeline_nodes"),
)
ENTRYPOINT_FILES = {
    Path("tg_agent/services/telegram_command_dispatcher.py"),
    # Per-domain dispatcher mixins (#1047) must keep delegating Telegram actions
    # through TelegramActionService, same as the facade they were split out of.
    Path("tg_agent/services/dispatcher/dialogs_mixin.py"),
    Path("tg_agent/services/dispatcher/channels_mixin.py"),
    Path("tg_agent/services/dispatcher/accounts_mixin.py"),
    Path("tg_agent/services/dispatcher/auth_mixin.py"),
    Path("tg_agent/services/dispatcher/scheduler_mixin.py"),
    Path("tg_agent/services/dispatcher/notifications_mixin.py"),
    Path("tg_agent/services/dispatcher/photo_mixin.py"),
    Path("tg_agent/services/dispatcher/search_mixin.py"),
    Path("tg_agent/services/dispatcher/moderation_mixin.py"),
}
ENTRYPOINT_FORBIDDEN_ACTION_CALLS = {
    "send_message",
    "edit_message",
    "edit_message_media",
    "delete_messages",
    "save_draft",
    # NB: "list_drafts" is deliberately absent — TelegramActionService.list_drafts
    # shares its name with the dm_reply_drafts repository method, so an AST-level
    # guard on that attr would false-positive on the DM drafts surface.
    "forward_messages",
    "pin_message",
    "unpin_message",
    "get_participants",
    "get_broadcast_stats",
    "edit_admin",
    "edit_permissions",
    "kick_participant",
    "add_member",
    "export_invite",
    "press_callback_button",
    "send_read_acknowledge",
    "edit_folder",
    "download_media",
    "leave_channels",
    "join_channel",
    "import_chat_invite",
    "send_reaction",
}


def test_telegram_action_inventory_has_unique_complete_actions():
    actions = [item.action for item in TELEGRAM_ACTION_INVENTORY]
    assert len(actions) == len(set(actions))
    assert "send_reaction" in actions
    assert "create_channel" in actions
    assert "download_media" in actions
    assert "join_channel" in actions
    assert "leave_dialogs" in actions
    assert "edit_message_media" in actions
    assert "save_draft" in actions
    assert "list_drafts" in actions
    for item in TELEGRAM_ACTION_INVENTORY:
        assert item.backend_method, item.action
        assert any((item.cli, item.web_command, item.agent_tool, item.pipeline_node)), item.action


def test_telegram_action_inventory_agent_tools_are_registered():
    registered = {
        tool.name for tool in build_agent_tool_registry(MagicMock(), client_pool=MagicMock(), wrap_session_gate=False)
    }
    missing = [
        f"{item.action}:{item.agent_tool}"
        for item in TELEGRAM_ACTION_INVENTORY
        if item.agent_tool and item.agent_tool not in registered
    ]
    assert missing == []


def test_the_one_off_press_is_an_agent_tool():
    """(#2497) The press reached the CLI and the service in #2297 and no agent tool: a
    challenge the automatic press missed could be answered from the CLI alone. The
    agent's one-off press is the same service press, under the action's own name."""
    (item,) = [item for item in TELEGRAM_ACTION_INVENTORY if item.action == "press_callback_button"]

    assert (item.cli, item.agent_tool, item.backend_method) == (
        "dialogs press", "press_callback_button", "press_callback_button",
    )


def _is_entrypoint_path(relative: Path) -> bool:
    return relative in ENTRYPOINT_FILES or any(relative.is_relative_to(root) for root in ENTRYPOINT_ROOTS)


def _call_name(node: ast.AST) -> str | None:
    if isinstance(node, ast.Name):
        return node.id
    if isinstance(node, ast.Attribute):
        return node.attr
    return None


def _is_telegram_action_service_receiver(node: ast.AST) -> bool:
    if isinstance(node, ast.Name) and node.id == "action_service":
        return True
    if isinstance(node, ast.Call):
        return _call_name(node.func) == "TelegramActionService"
    return False


# mutmut_skip: repo-contract AST scans over every project source; in the
# mutation sandbox the trampoline-inflated tree blows the parse past the
# 120 s pytest-timeout on healthy code paths (the documented scan class
# in [tool.mutmut]).
@pytest.mark.mutmut_skip
def test_raw_telethon_function_imports_stay_in_backend_allowlist():
    offenders: list[str] = []
    for path in _iter_sources():
        relative = path.relative_to(PROJECT_ROOT)
        if relative in RAW_TELETHON_ALLOWED:
            continue
        tree = ast.parse(path.read_text(), filename=str(relative))
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom) and (node.module or "").startswith("telethon.tl.functions"):
                offenders.append(f"{relative}:{node.lineno} imports {node.module}")
            elif isinstance(node, ast.Import):
                for alias in node.names:
                    if alias.name.startswith("telethon.tl.functions"):
                        offenders.append(f"{relative}:{node.lineno} imports {alias.name}")
    assert offenders == []


@pytest.mark.mutmut_skip
def test_raw_telethon_request_constructors_stay_in_backend_allowlist():
    offenders: list[str] = []
    for path in _iter_sources():
        relative = path.relative_to(PROJECT_ROOT)
        if relative in RAW_TELETHON_ALLOWED:
            continue
        tree = ast.parse(path.read_text(), filename=str(relative))
        for node in ast.walk(tree):
            if isinstance(node, ast.Call):
                name = _call_name(node.func)
                if name and name != "Request" and name.endswith("Request"):
                    offenders.append(f"{relative}:{node.lineno} constructs {name}")
    assert offenders == []


@pytest.mark.mutmut_skip
def test_entrypoints_delegate_telegram_actions_to_service_contract():
    offenders: list[str] = []
    for path in _iter_sources():
        relative = path.relative_to(PROJECT_ROOT)
        if not _is_entrypoint_path(relative):
            continue
        tree = ast.parse(path.read_text(), filename=str(relative))
        for node in ast.walk(tree):
            if not isinstance(node, ast.Call) or not isinstance(node.func, ast.Attribute):
                continue
            if _is_telegram_action_service_receiver(node.func.value):
                continue
            if node.func.attr in ENTRYPOINT_FORBIDDEN_ACTION_CALLS:
                offenders.append(f"{relative}:{node.lineno} calls .{node.func.attr}() directly")
    assert offenders == []
