"""Shared test helpers."""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import json
import re
import subprocess
import sys
import time
import tomllib
from collections.abc import Callable
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from functools import lru_cache
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

from telethon.errors import UsernameNotOccupiedError
from telethon.tl.functions.updates import GetStateRequest
from telethon.tl.types import ChannelParticipant, ChannelParticipantAdmin, ChatAdminRights
from telethon_floodgate import ResolveRateLimiter

from tg_agent.config import AppConfig, TelegramRuntimeConfig
from tg_agent.database import Database
from tg_agent.models import Account, Channel, IncomingDm
from tg_agent.telegram.client_pool import ClientPool, DialogCacheEntry
from tg_agent.telegram.resolve_guard import ResolveGuardMixin, build_resolve_rate_limiter
from tg_shared.auth import TelegramAuth


def make_resolve_limiter(**kwargs: object) -> ResolveRateLimiter:
    """ResolveRateLimiter с произвольными kwargs пакета.

    **kwargs не привязывает проверку типов сюита к резолву зависимости:
    свежие параметры пакета (sustained_*) не должны красить IDE, пока её
    language server держит устаревший кэш пакета.
    """
    return ResolveRateLimiter(**kwargs)  # type: ignore[arg-type]


def sender_responder_to_send(respond: Callable[[Any], Any]) -> Callable[[Any, bool], Any]:
    """Adapt a sync request responder to the real ``MTProtoSender.send`` contract.

    The real sender returns a done-or-pending Future per request (a list of
    Futures for batch calls); telethon awaits it and the RPC dispatch guard
    (telethon-floodgate 0.1.10) inspects ``future.done()`` /
    ``add_done_callback`` on whatever the sender returns. A
    coroutine-returning double breaks the gate — responders must be sync and
    Future-wrapped, exactly like the PR's own rpc-guard fakes.
    """

    def _settle(future: "asyncio.Future[Any]", produce: Callable[[], Any]) -> None:
        try:
            future.set_result(produce())
        except BaseException as exc:
            future.set_exception(exc)

    def send(request: Any, ordered: bool = False) -> Any:
        loop = asyncio.get_running_loop()
        if isinstance(request, list):
            futures = [loop.create_future() for _ in request]
            for future, item in zip(futures, request, strict=True):
                _settle(future, lambda item=item: respond(item))
            return futures
        future = loop.create_future()
        _settle(future, lambda: respond(request))
        return future

    return send


def cli_ns(**kwargs) -> argparse.Namespace:
    """Build a CLI Namespace with config default for use in CLI tests."""
    defaults = {"config": "config.yaml"}
    defaults.update(kwargs)
    return argparse.Namespace(**defaults)


def run_cli_main(argv: list[str]) -> tuple[int, BaseException | None]:
    """``main()`` on *argv*: the exit status, and what escaped the entry point.

    The production entry point answers a refusal with an exit status and a
    reason; anything else that leaves a command reaches the user as a raw
    traceback. A ``SystemExit`` is the entry point's own exit and comes back as
    the status; another exception is returned beside it with the status a
    traceback leaves the process with, so the caller asserts ``None`` and names
    what it got (#2351). ``capsys`` reads the streams; the caller's cwd is
    restored by the root conftest.
    """
    from tg_agent.cli.main import main

    with patch("sys.argv", ["tg-agent", *argv]):
        try:
            main()
        except SystemExit as exc:
            return (exc.code if isinstance(exc.code, int) else 0), None
        except BaseException as exc:
            return 1, exc
    return 0, None


def fake_asyncio_run(coro):
    """Run a coroutine in a fresh loop for CLI tests that patch asyncio.run."""
    with asyncio.Runner() as runner:
        return runner.run(coro)


#: The CSI escape sequences Rich draws with: every styled span opens and closes
#: with one.
_CSI_ESCAPES = re.compile(r"\x1b\[[0-?]*[ -/]*[@-~]")
#: Box drawing and block elements — the frame of a Rich panel (│ ─ ╭ ╰ and the like).
_BOX_CHARACTERS = re.compile(r"[\u2500-\u259f]")


def plain_terminal_text(text: str) -> str:
    """*text* as one line with its terminal rendering taken out (#2347).

    Typer shows a usage error through Rich, and on CI the console is forced to
    a terminal (``GITHUB_ACTIONS``, like ``FORCE_COLOR``): the flag is drawn
    with every dash styled apart — a reset lands between the two of
    ``--status`` — and the message is wrapped inside a box at the console
    width, so no phrase of it is a substring of the raw output. Escape
    sequences are dropped, the box characters removed and the whitespace
    collapsed; what is left reads as the plain message, whatever the width or
    the colour it was drawn with. The exit code stays the assertion that does
    not depend on the rendering at all.
    """
    unframed = _BOX_CHARACTERS.sub("", _CSI_ESCAPES.sub("", text))
    return " ".join(unframed.split())


@lru_cache(maxsize=1)
def editable_install_staleness() -> str | None:
    """Describe how the installed tg-agent dist diverges from this workspace.

    Returns None when the distribution is absent (nothing installed — e.g. a
    bare CI job) or matches pyproject. A stale editable install surviving the
    #1582 ``src/`` → ``tg_agent/`` rename keeps console_scripts pointing at
    ``src.main:main``, so every console-entrypoint test dies with
    ``ModuleNotFoundError: No module named 'src'`` (#1649). The detector test
    turns that into one clear "reinstall" failure, and
    tests/test_cli_exit_codes.py skips its console variants instead.

    The dist is inspected in an ``-I`` subprocess on purpose: the pytest
    process puts rootdir on sys.path, so a stray ``tg_agent.egg-info`` build
    artifact in the repo root would shadow the (possibly stale) site-packages
    dist-info and hide the divergence from an in-process check.
    """
    probe = (
        "import importlib.metadata as m, json, sys\n"
        "try:\n"
        "    d = m.distribution('tg-agent')\n"
        "except m.PackageNotFoundError:\n"
        "    print(json.dumps(None))\n"
        "else:\n"
        "    print(json.dumps({\n"
        "        'version': d.version,\n"
        "        'entry': next((ep.value for ep in d.entry_points\n"
        "                       if ep.group == 'console_scripts' and ep.name == 'tg-agent'), None),\n"
        "        'top_level': (d.read_text('top_level.txt') or '').split(),\n"
        "    }))\n"
    )
    result = subprocess.run(
        [sys.executable, "-I", "-c", probe],
        check=False, capture_output=True, text=True, timeout=30,
    )
    if result.returncode != 0:
        return f"probe for the installed tg-agent dist failed: {result.stderr.strip()}"
    installed = json.loads(result.stdout)
    if installed is None:
        return None
    pyproject = tomllib.loads(
        (Path(__file__).resolve().parents[1] / "pyproject.toml").read_text()
    )
    expected_entry = pyproject["project"]["scripts"]["tg-agent"]
    expected_version = pyproject["project"]["version"]
    mismatches = []
    if installed["entry"] != expected_entry:
        mismatches.append(
            f"console script 'tg-agent' resolves to {installed['entry']!r}, "
            f"pyproject declares {expected_entry!r}"
        )
    if installed["version"] != expected_version:
        mismatches.append(
            f"installed version is {installed['version']!r}, pyproject declares {expected_version!r}"
        )
    if "tg_agent" not in installed["top_level"]:
        mismatches.append(
            f"dist top_level declares {installed['top_level'] or 'nothing'}, expected 'tg_agent'"
        )
    return "; ".join(mismatches) if mismatches else None


def make_cli_config(**overrides) -> MagicMock:
    """Build a config mock for CLI command tests."""
    config = MagicMock()
    for key, value in overrides.items():
        setattr(config, key, value)
    return config


def make_cli_db(**overrides) -> MagicMock:
    """Build a broad database mock for CLI command tests."""
    db = MagicMock()
    db.close = AsyncMock()
    db.get_setting = AsyncMock(return_value=None)
    db.set_setting = AsyncMock()
    db.get_stats = AsyncMock(return_value={"channels": 5})
    db.get_notification_queries = AsyncMock(return_value=[])
    db.get_top_messages = AsyncMock(return_value=[])
    db.get_engagement_by_media_type = AsyncMock(return_value=[])
    db.get_hourly_activity = AsyncMock(return_value=[])
    db.search_messages = AsyncMock(return_value=([], 0))
    db.get_agent_threads = AsyncMock(return_value=[])
    db.create_agent_thread = AsyncMock(return_value=1)
    db.delete_agent_thread = AsyncMock()
    db.rename_agent_thread = AsyncMock()
    db.get_agent_messages = AsyncMock(return_value=[])
    db.get_agent_thread = AsyncMock(return_value=None)
    db.get_channel_by_channel_id = AsyncMock(return_value=None)
    db.get_forum_topics = AsyncMock(return_value=[])
    db.save_agent_message = AsyncMock()
    db.delete_last_agent_exchange = AsyncMock()
    db.repos.messages.reset_embeddings_index = AsyncMock()
    db.repos.settings.get_setting = AsyncMock(return_value=None)
    db.repos.settings.list_all = AsyncMock(return_value=[])
    # Secret-setting surface (issue #1597): enabled cipher + awaitable secret ops.
    db.repos.settings.secrets_enabled = True
    db.repos.settings.set_secret = AsyncMock()
    db.repos.settings.get_secret = AsyncMock(return_value=None)
    for key, value in overrides.items():
        setattr(db, key, value)
    return db


def cli_add_channel(
    db: Database,
    channel_id: int = 100,
    title: str = "TestCh",
    is_active: bool = True,
    approval_state: str = "approved",
) -> int:
    """Synchronously insert a channel row and return its PK."""
    return asyncio.run(
        db.add_channel(
            Channel(
                channel_id=channel_id,
                title=title,
                is_active=is_active,
                approval_state=approval_state,
            )
        )
    )


class AsyncIterEmpty:
    """Async iterator that yields nothing."""

    def __aiter__(self):
        return self

    async def __anext__(self):
        raise StopAsyncIteration


class AsyncIterMessages:
    """Async iterator over a list of messages."""

    def __init__(self, messages):
        self._iter = iter(messages)

    def __aiter__(self):
        return self

    async def __anext__(self):
        try:
            return next(self._iter)
        except StopIteration as exc:
            raise StopAsyncIteration from exc


def channel_member(user_id: int = 9000000001, *, admin: bool = False) -> SimpleNamespace:
    """What ``channels.getParticipant`` answers for a member of a supergroup — an ordinary one,
    or an admin — in the shape the transport returns it: the double of the read a kick, a
    restriction or a demotion pays before its request (#2325)."""

    date = datetime(2026, 1, 1, tzinfo=timezone.utc)
    member: Any = ChannelParticipant(user_id=user_id, date=date)
    if admin:
        member = ChannelParticipantAdmin(
            user_id=user_id, promoted_by=user_id, date=date, admin_rights=ChatAdminRights()
        )
    return SimpleNamespace(participant=member)


def cached_dialog_lookup(phone: str, *rows) -> Any:
    """The pool's own dialog-cache lookup (``ClientPool._get_cached_dialog``) over ``rows`` of
    ``phone`` — the double of the local read that names a chat (#2360).

    The real lookup strips the peer marker before it compares ids (#1829), so a test hands it
    the rows the way the sweep wrote them: under the bare number. That is what a marked id of
    any peer family is answered with — a DM cached under 1900000107 stands for the channel
    ``-1001900000107``. A bare number no row holds answers ``None``, as an empty store does.
    """
    pool: Any = SimpleNamespace(
        _dialogs_cache_ttl_sec=300,
        _dialogs_cache={
            (phone, "full"): DialogCacheEntry(fetched_at_monotonic=time.monotonic(), dialogs=list(rows)),
        },
        _db=SimpleNamespace(
            repos=SimpleNamespace(dialog_cache=SimpleNamespace(get_dialog=AsyncMock(return_value=None)))
        ),
    )

    async def lookup(_phone: str, dialog_id: int) -> dict | None:
        return await ClientPool._get_cached_dialog(pool, _phone, dialog_id)

    return lookup


class FakeConversation:
    """Simple async conversation double for BotFather-like flows."""

    def __init__(
        self,
        *,
        responses: list[object] | None = None,
        edits: list[object] | None = None,
    ):
        self._responses = list(responses or [])
        self._edits = list(edits or [])
        self.sent_messages: list[object] = []
        self.__aenter__ = AsyncMock(return_value=self)
        self.__aexit__ = AsyncMock(return_value=None)
        self.send_message = AsyncMock(side_effect=self._send_message)
        self.get_response = AsyncMock(side_effect=self._get_response)
        self.get_edit = AsyncMock(side_effect=self._get_edit)

    async def _send_message(self, message: object) -> None:
        self.sent_messages.append(message)

    async def _get_response(self) -> object:
        if not self._responses:
            raise RuntimeError("No queued conversation response")
        return self._responses.pop(0)

    async def _get_edit(self) -> object:
        if not self._edits:
            raise RuntimeError("No queued conversation edit")
        return self._edits.pop(0)


class FakeTelethonClient:
    """Controllable Telethon-like client for collector tests."""

    def __init__(
        self,
        *,
        entity_resolver=None,
        input_entity_resolver=None,
        cached_input_entity_resolver=None,
        dialogs=None,
        iter_messages_factory=None,
    ):
        self._entity_resolver = entity_resolver or (lambda arg: SimpleNamespace())
        self._input_entity_resolver = input_entity_resolver or self._entity_resolver
        self._cached_input_entity_resolver = cached_input_entity_resolver
        self._dialogs = [] if dialogs is None else dialogs
        self._iter_messages_factory = iter_messages_factory or (lambda *a, **kw: AsyncIterEmpty())
        self.get_entity = AsyncMock(side_effect=self._get_entity)
        self.get_input_entity = AsyncMock(side_effect=self._get_input_entity)
        self.get_dialogs = AsyncMock(side_effect=self._get_dialogs)
        self.iter_messages = MagicMock(side_effect=self._iter_messages)
        if cached_input_entity_resolver is not None:
            self.session = SimpleNamespace(
                get_input_entity=MagicMock(side_effect=self._get_cached_input_entity)
            )

    async def _get_entity(self, arg):
        result = self._entity_resolver(arg)
        if isinstance(result, Exception):
            raise result
        return result

    async def _get_input_entity(self, arg):
        result = self._input_entity_resolver(arg)
        if isinstance(result, Exception):
            raise result
        return result

    def _get_cached_input_entity(self, arg):
        result = self._cached_input_entity_resolver(arg)
        if isinstance(result, Exception):
            raise result
        return result

    async def _get_dialogs(self):
        if isinstance(self._dialogs, Exception):
            raise self._dialogs
        return self._dialogs

    def _iter_messages(self, *args, **kwargs):
        return self._iter_messages_factory(*args, **kwargs)


class FakeCliTelethonClient:
    """Telethon-like client double used behind telethon-cli runtime.create_client."""

    def __init__(
        self,
        *,
        me=None,
        entity_resolver=None,
        input_entity_resolver=None,
        dialogs=None,
        iter_dialogs_factory=None,
        iter_messages_factory=None,
        invoke_side_effect=None,
        profile_photo_result=False,
        conversation_factory=None,
        send_message_side_effect=None,
        send_file_side_effect=None,
        delete_dialog_side_effect=None,
        forward_messages_side_effect=None,
        edit_message_side_effect=None,
        pin_message_side_effect=None,
        unpin_message_side_effect=None,
        delete_messages_side_effect=None,
        download_media_side_effect=None,
        get_participants_side_effect=None,
        iter_participants_factory=None,
        edit_admin_side_effect=None,
        edit_permissions_side_effect=None,
        kick_participant_side_effect=None,
        edit_folder_side_effect=None,
        send_read_acknowledge_side_effect=None,
        upload_file_side_effect=None,
        download_file_side_effect=None,
        iter_download_factory=None,
        iter_drafts_factory=None,
        get_drafts_side_effect=None,
        is_bot_result=False,
        get_peer_id_side_effect=None,
        iter_admin_log_factory=None,
        get_admin_log_side_effect=None,
        iter_profile_photos_factory=None,
        get_profile_photos_side_effect=None,
        action_side_effect=None,
        get_permissions_side_effect=None,
        set_receive_updates_side_effect=None,
        run_until_disconnected_side_effect=None,
        catch_up_side_effect=None,
        inline_query_side_effect=None,
        build_reply_markup_side_effect=None,
        takeout_side_effect=None,
        end_takeout_side_effect=None,
        authorized=True,
        probe_result=None,
    ):
        self._me = me or SimpleNamespace(
            first_name="",
            last_name="",
            username=None,
            premium=False,
        )
        self._entity_resolver = entity_resolver or (lambda arg: SimpleNamespace())
        self._input_entity_resolver = input_entity_resolver or self._entity_resolver
        self._dialogs = [] if dialogs is None else dialogs
        self._iter_dialogs_factory = iter_dialogs_factory or (lambda *a, **kw: AsyncIterEmpty())
        self._iter_messages_factory = iter_messages_factory or (lambda *a, **kw: AsyncIterEmpty())
        self._invoke_side_effect = invoke_side_effect
        self._profile_photo_result = profile_photo_result
        self._conversation_factory = conversation_factory
        self._send_message_side_effect = send_message_side_effect
        self._send_file_side_effect = send_file_side_effect
        self._delete_dialog_side_effect = delete_dialog_side_effect
        self._forward_messages_side_effect = forward_messages_side_effect
        self._edit_message_side_effect = edit_message_side_effect
        self._pin_message_side_effect = pin_message_side_effect
        self._unpin_message_side_effect = unpin_message_side_effect
        self._delete_messages_side_effect = delete_messages_side_effect
        self._download_media_side_effect = download_media_side_effect
        self._get_participants_side_effect = get_participants_side_effect
        self._iter_participants_factory = iter_participants_factory or (lambda *a, **kw: AsyncIterEmpty())
        self._edit_admin_side_effect = edit_admin_side_effect
        self._edit_permissions_side_effect = edit_permissions_side_effect
        self._kick_participant_side_effect = kick_participant_side_effect
        self._edit_folder_side_effect = edit_folder_side_effect
        self._send_read_acknowledge_side_effect = send_read_acknowledge_side_effect
        self._upload_file_side_effect = upload_file_side_effect
        self._download_file_side_effect = download_file_side_effect
        self._iter_download_factory = iter_download_factory or (lambda *a, **kw: AsyncIterEmpty())
        self._iter_drafts_factory = iter_drafts_factory or (lambda: AsyncIterEmpty())
        self._get_drafts_side_effect = get_drafts_side_effect
        self._is_bot_result = is_bot_result
        self._get_peer_id_side_effect = get_peer_id_side_effect
        self._iter_admin_log_factory = iter_admin_log_factory or (lambda *a, **kw: AsyncIterEmpty())
        self._get_admin_log_side_effect = get_admin_log_side_effect
        self._iter_profile_photos_factory = iter_profile_photos_factory or (lambda *a, **kw: AsyncIterEmpty())
        self._get_profile_photos_side_effect = get_profile_photos_side_effect
        self._action_side_effect = action_side_effect
        self._get_permissions_side_effect = get_permissions_side_effect
        self._set_receive_updates_side_effect = set_receive_updates_side_effect
        self._run_until_disconnected_side_effect = run_until_disconnected_side_effect
        self._catch_up_side_effect = catch_up_side_effect
        self._inline_query_side_effect = inline_query_side_effect
        self._build_reply_markup_side_effect = build_reply_markup_side_effect
        self._takeout_side_effect = takeout_side_effect
        self._end_takeout_side_effect = end_takeout_side_effect
        # What the strict saved-session probe's updates.GetState answers (#2238):
        # None → an authorized state; an Exception → raised (a FloodWait, the
        # 401 family); a callable → invoked with the request.
        self._probe_result = probe_result

        self.flood_sleep_threshold = 60
        self.connect = AsyncMock()
        self.disconnect = AsyncMock()
        self.is_connected = MagicMock(return_value=True)
        self.is_user_authorized = AsyncMock(return_value=authorized)
        self.get_me = AsyncMock(side_effect=self._get_me)
        self.download_profile_photo = AsyncMock(side_effect=self._download_profile_photo)
        self.get_entity = AsyncMock(side_effect=self._get_entity)
        self.get_input_entity = AsyncMock(side_effect=self._get_input_entity)
        self.get_dialogs = AsyncMock(side_effect=self._get_dialogs)
        self.iter_dialogs = MagicMock(side_effect=self._iter_dialogs)
        self.iter_messages = MagicMock(side_effect=self._iter_messages)
        self.send_message = AsyncMock(side_effect=self._send_message)
        self.send_file = AsyncMock(side_effect=self._send_file)
        self.delete_dialog = AsyncMock(side_effect=self._delete_dialog)
        self.conversation = MagicMock(side_effect=self._conversation)
        self.invoke = AsyncMock(side_effect=self._invoke)
        self.forward_messages = AsyncMock(side_effect=self._forward_messages_side_effect)
        self.edit_message = AsyncMock(side_effect=self._edit_message_side_effect)
        self.pin_message = AsyncMock(side_effect=self._pin_message_side_effect)
        self.unpin_message = AsyncMock(side_effect=self._unpin_message_side_effect)
        self.delete_messages = AsyncMock(side_effect=self._delete_messages_side_effect)
        self.download_media = AsyncMock(side_effect=self._download_media_side_effect)
        self.get_participants = AsyncMock(side_effect=self._get_participants_side_effect)
        self.iter_participants = MagicMock(side_effect=self._iter_participants_factory)
        self.edit_admin = AsyncMock(side_effect=self._edit_admin_side_effect)
        self.edit_permissions = AsyncMock(side_effect=self._edit_permissions_side_effect)
        self.kick_participant = AsyncMock(side_effect=self._kick_participant_side_effect)
        self.edit_folder = AsyncMock(side_effect=self._edit_folder_side_effect)
        self.send_read_acknowledge = AsyncMock(side_effect=self._send_read_acknowledge_side_effect)
        self.set_proxy = MagicMock()
        self.upload_file = AsyncMock(side_effect=self._upload_file_side_effect)
        self.download_file = AsyncMock(side_effect=self._download_file_side_effect)
        self.iter_download = MagicMock(side_effect=self._iter_download_factory)
        self.iter_drafts = MagicMock(side_effect=self._iter_drafts_factory)
        self.get_drafts = AsyncMock(side_effect=self._get_drafts_side_effect)
        self.is_bot = AsyncMock(return_value=self._is_bot_result)
        self.get_peer_id = AsyncMock(side_effect=self._get_peer_id_side_effect)
        self.iter_admin_log = MagicMock(side_effect=self._iter_admin_log_factory)
        self.get_admin_log = AsyncMock(side_effect=self._get_admin_log_side_effect)
        self.iter_profile_photos = MagicMock(side_effect=self._iter_profile_photos_factory)
        self.get_profile_photos = AsyncMock(side_effect=self._get_profile_photos_side_effect)
        self.action = MagicMock(side_effect=self._action_side_effect)
        self.get_permissions = AsyncMock(side_effect=self._get_permissions_side_effect)
        self.set_receive_updates = AsyncMock(side_effect=self._set_receive_updates_side_effect)
        self.run_until_disconnected = AsyncMock(side_effect=self._run_until_disconnected_side_effect)
        self.on = MagicMock()
        self.add_event_handler = MagicMock()
        self.remove_event_handler = MagicMock(return_value=True)
        self.list_event_handlers = MagicMock(return_value=[])
        self.catch_up = AsyncMock(side_effect=self._catch_up_side_effect)
        self.inline_query = AsyncMock(side_effect=self._inline_query_side_effect)
        self.build_reply_markup = MagicMock(side_effect=self._build_reply_markup_side_effect)
        self.takeout = MagicMock(side_effect=self._takeout_side_effect)
        self.end_takeout = AsyncMock(side_effect=self._end_takeout_side_effect)

    async def _get_me(self):
        return self._me

    async def _download_profile_photo(self, _entity, *, file):
        if callable(getattr(file, "write", None)) and self._profile_photo_result:
            file.write(b"img")
        return self._profile_photo_result

    async def _get_entity(self, arg):
        result = self._entity_resolver(arg)
        if isinstance(result, Exception):
            raise result
        return result

    async def _get_input_entity(self, arg):
        result = self._input_entity_resolver(arg)
        if isinstance(result, Exception):
            raise result
        return result

    async def _get_dialogs(self):
        if isinstance(self._dialogs, Exception):
            raise self._dialogs
        return self._dialogs

    def _iter_dialogs(self, *args, **kwargs):
        return self._iter_dialogs_factory(*args, **kwargs)

    def _iter_messages(self, *args, **kwargs):
        return self._iter_messages_factory(*args, **kwargs)

    async def _send_message(self, *args, **kwargs):
        if callable(self._send_message_side_effect):
            result = await _maybe_await(self._send_message_side_effect(*args, **kwargs))
            if isinstance(result, Exception):
                raise result
            return result
        if isinstance(self._send_message_side_effect, Exception):
            raise self._send_message_side_effect
        return self._send_message_side_effect

    async def _send_file(self, *args, **kwargs):
        if callable(self._send_file_side_effect):
            result = await _maybe_await(self._send_file_side_effect(*args, **kwargs))
            if isinstance(result, Exception):
                raise result
            return result
        if isinstance(self._send_file_side_effect, Exception):
            raise self._send_file_side_effect
        return self._send_file_side_effect

    async def send_file(self, *args, **kwargs):
        # Telethon's ``send_file`` is a method of the class, and a scheduled send
        # runs it with a stand-in for the client (#2077). Every other send, and
        # the assertions on it, use the recording ``send_file`` set in __init__.
        return await self._send_file(*args, **kwargs)

    async def _delete_dialog(self, *args, **kwargs):
        if callable(self._delete_dialog_side_effect):
            result = await _maybe_await(self._delete_dialog_side_effect(*args, **kwargs))
            if isinstance(result, Exception):
                raise result
            return result
        if isinstance(self._delete_dialog_side_effect, Exception):
            raise self._delete_dialog_side_effect
        return self._delete_dialog_side_effect

    def _conversation(self, *args, **kwargs):
        if callable(self._conversation_factory):
            return self._conversation_factory(*args, **kwargs)
        if self._conversation_factory is not None:
            return self._conversation_factory
        return FakeConversation()

    async def _invoke(self, request):
        if callable(self._invoke_side_effect):
            result = self._invoke_side_effect(request)
            if isinstance(result, Exception):
                raise result
            return result
        if isinstance(self._invoke_side_effect, Exception):
            raise self._invoke_side_effect
        return self._invoke_side_effect

    async def __call__(self, request):
        if isinstance(request, GetStateRequest):
            # The strict saved-session probe (#2238) reaches the fake as a real
            # request now. The double answers the authorization state itself,
            # on the client-call surface and never through ``invoke``: an
            # invoke side effect models a specific send/read flow (and tests
            # pin its await count), so it must not see the connect-time probe.
            probe = self._probe_result
            if callable(probe):
                result = probe(request)
                if isinstance(result, Exception):
                    raise result
                return result
            if isinstance(probe, Exception):
                raise probe
            if probe is not None:
                return probe
            return SimpleNamespace(pts=0, qts=0, date=None, seq=0, unread_count=0)
        return await self.invoke(request)


class FakeClientPool(ResolveGuardMixin, MagicMock):
    """Pool double with controllable async methods and dialog cache state.

    Inherits the real ``ResolveGuardMixin`` so the live-username-resolve guard
    runs production logic (MRO resolves the mixin methods before MagicMock's
    auto-fabrication), while every other attribute is still auto-mocked.
    """

    def __init__(self, **kwargs):
        super().__init__()
        # Тот же бюджет, что в проде (фабрика resolve_guard), — харнесс гоняет
        # sustained-дефер сквозь реальную логику гарда (ревью #1498 #5).
        self._resolve_rate_limiter = build_resolve_rate_limiter()
        self._resolve_username_backoff_until_utc = {}
        self._resolve_ramp_up_until_utc = {}
        self._resolve_ramp_up_last_call_utc = {}
        self._resolve_ramp_up_min_interval_sec = 5.0
        self.clients = kwargs.pop("clients", {})
        self.release_client = kwargs.pop("release_client", AsyncMock())
        self.report_flood = kwargs.pop("report_flood", AsyncMock())
        self.report_family_flood = kwargs.pop("report_family_flood", AsyncMock())
        self.get_client_by_phone = kwargs.pop("get_client_by_phone", AsyncMock(return_value=None))
        self.get_available_client = kwargs.pop("get_available_client", AsyncMock(return_value=None))
        self.get_stats_availability = kwargs.pop("get_stats_availability", AsyncMock())
        self._dialogs_fetched: set[str] = set()
        self._channel_phone_map: dict[int, str] = {}
        self._warming_task = None
        self.is_dialogs_fetched = lambda phone: phone in self._dialogs_fetched
        self.mark_dialogs_fetched = lambda phone: self._dialogs_fetched.add(phone)
        self.connected_phones = lambda: set(self.clients.keys())
        self.get_phone_for_channel = lambda cid: self._channel_phone_map.get(cid)
        self.register_channel_phone = lambda cid, phone: self._channel_phone_map.__setitem__(cid, phone)
        self.clear_channel_phone = lambda cid: self._channel_phone_map.pop(cid, None)
        self.is_warming = lambda: False
        self.wait_for_warm = AsyncMock()
        # Lease pool double: only get_account is used by the collect-path liveness
        # check (collector_resolve._resolve_by_numeric, #1245 dual-review). Default
        # to a live account so a fallback-account resolve miss is treated as a
        # transiently-unavailable owner (skip); tests that exercise a DEAD owner
        # override _lease_pool.get_account to return None.
        self._lease_pool = MagicMock()
        self._lease_pool.get_account = AsyncMock(
            return_value=Account(phone="+0000000000", session_string="s", is_active=True)
        )
        for key, value in kwargs.items():
            setattr(self, key, value)

    async def remember_channel_phone(self, channel_id, phone, *, known_preferred=None, force=False):
        # Delegate to the real self-heal helper (in-memory map + "write only if
        # unset / force when a fallback confirmably resolved" DB persist, #1327)
        # so tests exercise the production remember path against the fake's
        # _db/_channel_phone_map state, mirroring forget_channel_phone below.
        from tg_agent.telegram.client_pool import ClientPool

        return await ClientPool.remember_channel_phone(
            self, channel_id, phone, known_preferred=known_preferred, force=force
        )

    async def forget_channel_phone(self, channel_id, *, only_if_phone=None):
        # Delegate to the real error-recovery helper (clear map + TOCTOU-safe
        # conditional DB clear + #676 WARNING on failure) so tests exercise the
        # production forget path, including its logging, against the fake's
        # _db/_channel_phone_map state.
        from tg_agent.telegram.client_pool import ClientPool

        return await ClientPool.forget_channel_phone(
            self, channel_id, only_if_phone=only_if_phone
        )

    @staticmethod
    def _classify_entity(entity) -> tuple[str, bool]:
        from tg_agent.telegram.client_pool import ClientPool

        return ClientPool._classify_entity(entity)

    async def resolve_entity_with_warm(self, session, phone, peer, **kwargs):
        # Delegate to the real centralized resolver so the warm-then-retry path
        # is exercised against the fake session/cache state.
        from tg_agent.telegram.client_pool import ClientPool

        return await ClientPool.resolve_entity_with_warm(self, session, phone, peer, **kwargs)

    async def has_rotatable_resolve_phone(self, exclude=frozenset()):
        # Mirror production rotation eligibility (#790). Without a real lease
        # pool the fake only knows the resolve-backoff map, so reuse the sync
        # ``has_resolve_capable_phone`` from the mixin. Tests that need generic
        # flood-wait semantics override this attribute explicitly.
        return self.has_resolve_capable_phone(exclude=set(exclude))

    async def next_resolve_capable_at(self):
        # Resolve-backoff-only approximation of the production method (the
        # fake has no DB-backed generic flood deadlines). Tests exercising
        # the mixed state override this attribute explicitly.
        now = datetime.now(timezone.utc)
        earliest = None
        for phone in self.connected_phones():
            until = self.get_resolve_username_backoff_until(phone)
            if until is None or until <= now:
                return None
            if earliest is None or until < earliest:
                earliest = until
        return earliest


def make_mock_reactions(items: list[tuple[str, int]]) -> SimpleNamespace:
    """Create a mock MessageReactions object.

    Args:
        items: list of (emoji_or_custom_id, count) tuples.
            Plain strings are treated as emoticons;
            integers are treated as custom emoji document_ids.
    """
    results = []
    for emoji, count in items:
        if isinstance(emoji, int):
            reaction = SimpleNamespace(emoticon=None, document_id=emoji)
        else:
            reaction = SimpleNamespace(emoticon=emoji)
        results.append(SimpleNamespace(reaction=reaction, count=count))
    return SimpleNamespace(results=results)


def make_mock_message(msg_id, text=None, media=None, sender_id=None, *, date=None, reactions=None):
    return SimpleNamespace(
        id=msg_id,
        text=text,
        media=media,
        sender_id=sender_id,
        sender=None,
        date=date or datetime(2025, 1, 1, tzinfo=timezone.utc),
        reactions=reactions,
    )


def make_stats_availability(state: str, *, next_available_at_utc=None):
    return SimpleNamespace(state=state, next_available_at_utc=next_available_at_utc)


def make_mock_pool(**kwargs) -> MagicMock:
    """Create a MagicMock pool with async methods properly mocked."""
    return FakeClientPool(**kwargs)


@dataclass
class RealPoolHarness:
    """Real ClientPool harness: every client through telethon-cli's ``create_client``."""

    db: object
    auth: TelegramAuth
    pool: ClientPool
    telethon_cli_spy: object

    @classmethod
    def build(
        cls,
        *,
        db: object,
        telethon_cli_spy: object,
        backend_mode: str = "auto",
        cli_transport: str = "hybrid",
        session_cache_dir: str | Path = "data/test_telegram_sessions",
        auth: TelegramAuth | None = None,
    ) -> RealPoolHarness:
        auth = auth or TelegramAuth(12345, "test_hash")
        pool = ClientPool(
            auth,
            db,
            runtime_config=TelegramRuntimeConfig(
                backend_mode=backend_mode,
                cli_transport=cli_transport,
                session_cache_dir=str(session_cache_dir),
            ),
        )
        return cls(
            db=db,
            auth=auth,
            pool=pool,
            telethon_cli_spy=telethon_cli_spy,
        )

    def queue_cli_client(
        self,
        client: FakeCliTelethonClient | None = None,
        *,
        phone: str | None = None,
        **kwargs: Any,
    ) -> FakeCliTelethonClient:
        """Queue ``client`` for the next ``create_client``; bound to ``phone`` when given.

        A bound client answers every acquire for that phone — a later ephemeral one
        included. Two clients for one phone (the pooled one and an ephemeral lease)
        go through the queue: two calls without ``phone``, in the order the pool
        asks for them.
        """
        client = client or FakeCliTelethonClient(**kwargs)
        if phone is None:
            self.telethon_cli_spy.enqueue(client)
        else:
            self.telethon_cli_spy.bind(phone, client)
        return client

    async def add_account(
        self,
        phone: str,
        *,
        session_string: str | None = None,
        is_primary: bool = False,
        is_premium: bool = False,
        is_active: bool = True,
        flood_wait_until=None,
    ) -> Account:
        session_string = session_string or f"session-{phone}"
        account = Account(
            phone=phone,
            session_string=session_string,
            is_primary=is_primary,
            is_premium=is_premium,
            is_active=is_active,
            flood_wait_until=flood_wait_until,
        )
        await self.db.add_account(account)
        return account

    async def initialize_connected_accounts(self) -> None:
        await self.pool.initialize()

    async def auth_connect_account(
        self,
        phone: str,
        *,
        session_string: str | None = None,
    ) -> str:
        session_string = session_string or f"session-{phone}"
        await self.pool.add_client(phone, session_string)
        return session_string

    async def connect_account(
        self,
        phone: str,
        *,
        session_string: str | None = None,
        is_primary: bool = False,
        is_premium: bool = False,
        is_active: bool = True,
        flood_wait_until=None,
    ) -> Account:
        account = await self.add_account(
            phone,
            session_string=session_string,
            is_primary=is_primary,
            is_premium=is_premium,
            is_active=is_active,
            flood_wait_until=flood_wait_until,
        )
        await self.initialize_connected_accounts()
        return account


def make_test_config(
    tmp_path: Path,
    *,
    db_name: str = "test.db",
    password: str = "testpass",
) -> AppConfig:
    config = AppConfig()
    config.database.path = str(tmp_path / db_name)
    config.telegram.api_id = 12345
    config.telegram.api_hash = "test_hash"
    config.web.password = password
    config.security.session_encryption_key = "test-session-encryption-key"
    config.scheduler.delay_between_channels_sec = 0
    config.scheduler.delay_between_requests_sec = 0
    return config




def make_channel_entity(
    identifier: str | int = "test_channel",
    *,
    broadcast: bool = True,
    scam: bool = False,
    fake: bool = False,
    **overrides,
) -> SimpleNamespace:
    if isinstance(identifier, int):
        channel_id = identifier
        title = f"Channel {identifier}"
        username = None
    else:
        ident = identifier.strip().lower().lstrip("@")
        channel_id = int(hashlib.md5(ident.encode()).hexdigest(), 16) % 10**10
        title = f"Channel {ident}"
        username = ident if not ident.lstrip("-").isdigit() else None
    defaults = dict(
        id=channel_id,
        title=title,
        username=username,
        broadcast=broadcast,
        megagroup=False,
        gigagroup=False,
        forum=False,
        monoforum=False,
        scam=scam,
        fake=fake,
        restricted=False,
    )
    defaults.update(overrides)
    return SimpleNamespace(**defaults)


def telethon_miss(message: str, *, cause: BaseException | None = None) -> ValueError:
    """An entity Telethon's ``get_entity`` could not find, in the shape it leaves the
    client (#2317): a plain ``ValueError``, never the typed RPC error.

    A name nobody holds arrives as ``No user has "<name>" as username``, chained from
    ``UsernameNotOccupiedError`` (``vacant_username_miss`` builds that one); a name
    Telethon cannot parse (``Cannot find any entity corresponding to "<name>"``) and a
    numeric peer still unknown after the warm (``Could not find the input entity for
    …``) carry no cause.
    """
    error = ValueError(message)
    error.__cause__ = cause
    return error


def vacant_username_miss(name: str) -> ValueError:
    """A username nobody holds, as Telethon's ``get_entity`` reports it (#2317)."""
    return telethon_miss(
        f'No user has "{name}" as username',
        cause=UsernameNotOccupiedError(request=None),
    )


async def _maybe_await(value):
    if hasattr(value, "__await__"):
        return await value
    return value


def make_pipeline_node_message(
    text: str | None = "test message",
    channel_title: str | None = "Test Channel",
    channel_username: str | None = "testchan",
    message_id: int | None = 123,
    channel_id: int | None = -100123,
    sender_id: int | None = 456,
    sender_name: str | None = "User",
    date=None,
):
    """A MagicMock message for pipeline node handler tests.

    Shared helper deduped from test_pipeline_nodes_handlers.py and
    test_pipeline_nodes_handler_edge_cases.py (identical ``_msg`` bodies).
    """
    m = MagicMock()
    m.text = text
    m.channel_title = channel_title
    m.channel_username = channel_username
    m.message_id = message_id
    m.channel_id = channel_id
    m.sender_id = sender_id
    m.sender_name = sender_name
    m.date = date or datetime(2024, 1, 1, tzinfo=timezone.utc)
    return m


# --- deterministic async synchronisation (#1091) ---------------------------
#
# These replace the ``await asyncio.sleep(0)`` idiom used across the suite to
# "let a freshly-spawned task run". A bare ``sleep(0)`` yields exactly one loop
# iteration, so it is both fragile (the awaited task may need several yields to
# reach its blocking point) and silently slow when guessed wrong. The helpers
# below wait for an observable *condition* instead of a fixed number of yields.


async def wait_until(
    predicate: Callable[[], bool],
    *,
    timeout: float = 1.0,
    interval: float = 0.0,
) -> None:
    """Spin the event loop until ``predicate()`` is truthy or ``timeout`` elapses.

    Deterministic replacement for ``await asyncio.sleep(0)`` when a test needs to
    wait for a spawned task/callback to reach an observable state (a counter, a
    flag, a queue mutation). Yields with ``sleep(0)`` while ``interval`` is 0 so
    cooperatively-scheduled work runs without burning wall-clock; a positive
    ``interval`` is only needed when progress depends on a timer firing.

    Raises ``AssertionError`` (not ``TimeoutError``) on timeout so a stuck wait
    surfaces as a clear test failure rather than a bare cancellation.
    """
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while not predicate():
        if loop.time() >= deadline:
            raise AssertionError(
                f"wait_until: predicate stayed false for {timeout}s"
            )
        await asyncio.sleep(interval)


async def drain_loop(rounds: int = 3) -> None:
    """Flush pending callbacks and let already-scheduled tasks run to a yield.

    For *negative* assertions ("the callback must NOT have fired") there is no
    state to wait on, so we drain the ready queue a few times: each ``sleep(0)``
    runs one batch of ready callbacks, and a callback that schedules a task
    (``call_soon_threadsafe`` → ``ensure_future``) needs a couple of rounds for
    that task to start and reach its first ``await``. Three rounds covers the
    deepest such chain in the suite (watchdog: threadsafe-callback → spawn task →
    task body) with margin; it is bounded and never waits on wall-clock.
    """
    for _ in range(rounds):
        await asyncio.sleep(0)


def fast_llm_error_recovery(max_retries: int = 0):
    """Return an LLM recovery service without wall-clock retry backoff."""
    from tg_agent.services.error_recovery_service import ErrorRecoveryService, RetryPolicy

    return ErrorRecoveryService(
        retry_policy=RetryPolicy(
            max_retries=max_retries,
            base_delay=0.0,
            max_delay=0.0,
            jitter=False,
        )
    )


@contextmanager
def patch_serve_create_app(**mock_kwargs):
    """Patch the web app factory ``serve`` loads lazily from tg_webui (#1720 wave 3).

    ``serve_web`` imports the optional web package through ``_load_web_surface``;
    stub it so the core CLI tests never need tg_webui installed.
    """
    create_app = MagicMock(**mock_kwargs)
    with patch("tg_agent.cli.commands.serve._load_web_surface", return_value=create_app):
        yield create_app


def fake_tg_tui_modules(app_cls) -> dict[str, ModuleType]:
    """``sys.modules`` stand-ins for the optional tg_tui package (#1720 wave 2).

    Core CLI tests patch these in so they never need the TUI package installed.
    """
    package = ModuleType("tg_tui")
    app_module = ModuleType("tg_tui.app")
    app_module.AgentTuiApp = app_cls
    package.app = app_module
    return {"tg_tui": package, "tg_tui.app": app_module}


@contextmanager
def hide_packages(*names: str):
    """Make ``names`` import as if they were not installed (#1720).

    See ``tests/package_hider.py`` for why a ``None`` stub in ``sys.modules``
    is not enough.
    """
    from tests.package_hider import PackageHider

    hidden = [key for key in sys.modules if key.partition(".")[0] in names]
    finder = PackageHider(names)
    with patch.dict(sys.modules):
        for key in hidden:
            del sys.modules[key]
        sys.meta_path.insert(0, finder)
        try:
            yield
        finally:
            sys.meta_path.remove(finder)


def _is_path_param(part: str) -> bool:
    return part.startswith("{") and part.endswith("}")


def _paths_match(actual_path: str, documented_path: str) -> bool:
    actual_parts = actual_path.strip("/").split("/") if actual_path.strip("/") else []
    documented_parts = documented_path.strip("/").split("/") if documented_path.strip("/") else []
    if len(actual_parts) != len(documented_parts):
        return False
    # A segment matches only when it is literally equal, or BOTH sides are path
    # params. Treating a single param segment as a wildcard (e.g. documented
    # {id} vs actual static "notifications") would let an unrelated static
    # sibling satisfy a removed dynamic route, false-greening the guard.
    return all(
        actual == documented or (_is_path_param(actual) and _is_path_param(documented))
        for actual, documented in zip(actual_parts, documented_parts, strict=True)
    )


def _route_exists(actual_routes: set[tuple[str, str]], method: str, documented_path: str) -> bool:
    return any(
        actual_method == method and _paths_match(actual_path, documented_path)
        for actual_method, actual_path in actual_routes
    )


def _dialog_stream(dialogs):
    async def _iter():
        for dialog in dialogs:
            yield dialog

    return _iter()


async def _record_dm(
    db, *, chat_id: int = 42, message_id: int = 7, text: str = "привет", minutes_ago: int = 0
) -> None:
    received = datetime.now(timezone.utc) - timedelta(minutes=minutes_ago)
    await db.repos.incoming_dms.record(
        IncomingDm(
            phone="+10000000001",
            chat_id=chat_id,
            message_id=message_id,
            text=text,
            message_date=received,
            received_at=received,
        )
    )
