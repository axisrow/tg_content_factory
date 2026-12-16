"""Every access-layer gate operation must carry a deliberate budget category.

#1784: the gateway's first boot log showed ``telegram_fetch_me`` falling back
to the permissive ``default`` category with the floodgate "not registered in
_OPERATION_CATEGORIES" warning. These tests pin the fix at the registration
site (``_GATE_OPERATION_CATEGORIES`` in the access layer) and turn the audit
the issue asked for into a permanent guard: a new operation tag without a
deliberate category fails here instead of surfacing as a production log line.
"""

import ast
import importlib
import inspect
import logging
import re
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from telethon import functions, types
from telethon.tl.tlobject import TLRequest
from telethon_floodgate import DEFAULT_RPC_OPERATIONS, RpcDispatchPolicy, TelegramRateLimitGate
from telethon_floodgate import rate_limit_gate as _fg_rate_limit_gate

from tg_agent.telegram.backends import (
    _GATE_OPERATION_CATEGORIES,
    TelegramTransportSession,
)
from tg_agent.telegram.rpc_guard import _RPC_OPERATION_TAGS, GAP_RPC_POLICY

BACKENDS_PATH = (
    Path(__file__).resolve().parents[1] / "tg_agent" / "telegram" / "backends.py"
)

#: White-box on purpose: the floodgate warning names this exact table, so the
#: guard reads it instead of inferring coverage from ``category_for`` output
#: (which returns ``"default"`` both for a deliberate row and for a fallback).
PACKAGE_OPERATION_CATEGORIES = _fg_rate_limit_gate._OPERATION_CATEGORIES

_TAG_PATTERN = re.compile(r"telegram_[a-z_]+")


def _docstring_node_ids(tree: ast.AST) -> set[int]:
    """ids of string constants that are module/class/function docstrings."""
    ids: set[int] = set()
    for node in ast.walk(tree):
        if isinstance(node, (ast.Module, ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)):
            body = getattr(node, "body", [])
            if (
                body
                and isinstance(body[0], ast.Expr)
                and isinstance(body[0].value, ast.Constant)
                and isinstance(body[0].value.value, str)
            ):
                ids.add(id(body[0].value))
    return ids


def _access_layer_operation_tags() -> set[str]:
    """Operation-tag string literals in the gateway telegram access layer."""
    tree = ast.parse(BACKENDS_PATH.read_text(encoding="utf-8"))
    docstrings = _docstring_node_ids(tree)
    tags: set[str] = set()
    for node in ast.walk(tree):
        if (
            isinstance(node, ast.Constant)
            and isinstance(node.value, str)
            and id(node) not in docstrings
            and _TAG_PATTERN.fullmatch(node.value)
        ):
            tags.add(node.value)
    return tags


def _has_deliberate_category(tag: str) -> bool:
    if tag in _GATE_OPERATION_CATEGORIES or tag in PACKAGE_OPERATION_CATEGORIES:
        return True
    # Decorated warm/sweep tags resolve through the floodgate suffix rules
    # (``_category_for_operation``), so they are covered without table rows.
    return tag.endswith("_stream_dialogs") or tag.endswith("_warm_dialog_cache")


async def test_fetch_me_reservation_is_deliberate_and_silent(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """The #1784 symptom end-to-end: no unknown-op warning, deliberate pricing.

    Since floodgate 0.1.8 absorbed the row, ``fetch_me`` prices at the
    ``resolve`` pass-through family (``try_acquire`` short-circuits it — the
    family owns no bucket). The guard inverts accordingly: the call must not
    warn and must not silently consume a ``default`` slot — a ``default``
    usage here would mean the pricing degraded back to the fallback.
    """
    gate = TelegramRateLimitGate()
    phone = "+15551230000"

    async def get_me() -> str:
        return "sentinel-me"

    client = SimpleNamespace(get_me=get_me)
    pool = SimpleNamespace(_rate_limit_gate=gate)
    session = TelegramTransportSession(
        client, disconnect_on_close=False, phone=phone, pool=pool
    )

    with caplog.at_level(logging.WARNING):
        result = await session.fetch_me()

    assert result == "sentinel-me"
    warnings = [
        record
        for record in caplog.records
        if "not registered in _OPERATION_CATEGORIES" in record.getMessage()
    ]
    assert not warnings
    assert gate.snapshot(phone)["categories"]["default"]["used"] == 0


def test_every_access_layer_operation_tag_has_deliberate_category() -> None:
    tags = _access_layer_operation_tags()
    assert tags, "scan found no operation tags — did the access layer move?"
    # The issue's subject stays under the guard even if the scan is refactored.
    assert "telegram_fetch_me" in tags
    uncovered = sorted(tag for tag in tags if not _has_deliberate_category(tag))
    assert not uncovered, (
        "operation tags without a deliberate gate category — add a row to "
        "_GATE_OPERATION_CATEGORIES (access layer) or register the tag in "
        "telethon-floodgate's _OPERATION_CATEGORIES: "
        f"{uncovered}"
    )


def test_consumer_rows_agree_with_package_table() -> None:
    """No silent drift: when floodgate registers a tag, categories must match.

    The floodgate table is authoritative; the access-layer table only fills
    its gaps until a floodgate release absorbs the row.
    """
    for tag, category in _GATE_OPERATION_CATEGORIES.items():
        package_category = PACKAGE_OPERATION_CATEGORIES.get(tag)
        if package_category is not None:
            assert package_category == category, (
                f"{tag}: access layer prices {category!r}, floodgate table "
                f"prices {package_category!r} — drop the access-layer row"
            )


def test_consumer_rows_use_real_gate_categories() -> None:
    """Each row's category must be a configured gate bucket.

    ``try_acquire`` never raises on an unknown category — it silently prices
    at ``_limiters["default"]`` — so a typo row must be caught by enumerating
    the real buckets through the public ``snapshot()`` instead.
    """
    gate = TelegramRateLimitGate()
    snapshot_categories = gate.snapshot("+15551230001")["categories"]
    assert isinstance(snapshot_categories, dict)
    for tag, category in _GATE_OPERATION_CATEGORIES.items():
        assert category in snapshot_categories, (
            f"{tag}: {category!r} is not a configured gate bucket — it would "
            "silently price at 'default'"
        )


# --- RPC dispatch boundary: transfers own their buckets (#1985) ----------------


def test_transfer_rpcs_are_priced_outside_the_default_bucket() -> None:
    """#1985: upload and download RPCs were priced in ``default`` — the bucket
    the account's connect path (``users.getUsers``) is priced in too. Its
    sustained tier then refused the sixth small photo of an album, and for
    minutes the account could not connect at all. floodgate 0.1.12 gives
    transfers buckets of their own (#1928's forum-topics row ships with it).
    """
    assert PACKAGE_OPERATION_CATEGORIES["rpc_upload"] == "upload"
    assert PACKAGE_OPERATION_CATEGORIES["rpc_download"] == "download"
    assert PACKAGE_OPERATION_CATEGORIES["rpc:GetForumTopicsRequest"] == "history"
    gate = TelegramRateLimitGate()
    configured = gate.snapshot("+15551230001")["categories"]
    assert isinstance(configured, dict)
    assert {"upload", "download"} <= set(configured)


def test_upload_media_request_is_classified_at_the_boundary() -> None:
    """``messages.uploadMedia`` closes every media upload. Without a row it took
    the ``rpc:UploadMediaRequest`` fallback: a warn-once line on the first
    album, and a refusal under ``strict_categories``."""
    request = functions.messages.UploadMediaRequest(
        peer=types.InputPeerSelf(),
        media=types.InputMediaUploadedPhoto(
            file=types.InputFile(id=1, parts=1, name="a.png", md5_checksum="abc")
        ),
    )

    operation = RpcDispatchPolicy().operation_for(request)

    assert operation == "rpc_upload"
    assert TelegramRateLimitGate(strict_categories=True).category_for(operation) == "upload"


def test_spent_upload_hour_leaves_the_connect_path_admitted() -> None:
    """The second half of #1985: a spent transfer budget must not lock the
    account out of the bucket its connect path is priced in."""
    clock = [1000.0]
    gate = TelegramRateLimitGate(time_func=lambda: clock[0], jitter_func=lambda low, high: 0.0)
    spec = TelegramRateLimitGate.TRANSFER_SPEC
    assert spec.sustained_max_calls is not None
    for _ in range(spec.sustained_max_calls // spec.max_calls):
        for _ in range(spec.max_calls):
            assert gate.try_acquire("+15551230001", "upload") == 0.0
        clock[0] += spec.window_sec

    assert gate.try_acquire("+15551230001", "upload") > 60.0
    assert gate.try_acquire("+15551230001", "default") == 0.0


# --- RPC dispatch boundary: every request class the package sends is registered (#2342) ----

PACKAGE_DIR = BACKENDS_PATH.parents[1]

#: ``from telethon import functions`` / ``types`` name the ``tl`` package's modules.
_TELETHON_SHORT_MODULES = {"telethon.functions": "telethon.tl.functions", "telethon.types": "telethon.tl.types"}

#: Request classes the package sends whose boundary tag is still the dynamic
#: ``rpc:<Name>`` fallback: a warn-once line and the permissive ``default`` price,
#: whatever the request is. Each row says why it is left; the set only shrinks —
#: a class that gains a row, here or in a floodgate release, fails below until
#: its row here is dropped.
_UNREGISTERED_REQUESTS = {
    "DeleteChatRequest": "delete_chat: a write priced as a read until it takes the lifecycle row",
    "TranscribeAudioRequest": "dialogs transcribe (#1545): a Premium read",
    "SearchPostsRequest": "the premium search (#2101): its flood family is the guard's own",
    "CheckSearchPostsFloodRequest": "the premium search (#2101): its flood family is the guard's own",
}

#: Sent by Telethon's own wrapper for a transport call and never built by the
#: package, so the scan cannot see them: class name -> (dotted path under
#: ``telethon.tl.``, the ``client.<method>`` the transport calls).
_WRAPPER_SENT = {"UnpinAllMessagesRequest": ("functions.messages.UnpinAllMessagesRequest", "unpin_message")}


def _telethon_imports(tree: ast.AST) -> dict[str, str]:
    """Local name -> dotted path, for every name a module imports from ``telethon``."""
    imported: dict[str, str] = {}
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                imported[alias.asname or alias.name] = alias.name
        elif isinstance(node, ast.ImportFrom) and node.module and node.module.split(".")[0] == "telethon":
            for alias in node.names:
                imported[alias.asname or alias.name] = f"{node.module}.{alias.name}"
    return imported


def _dotted_path(node: ast.AST, imported: dict[str, str]) -> str | None:
    """The dotted path a name or an attribute chain stands for through ``imported``."""
    parts: list[str] = []
    while isinstance(node, ast.Attribute):
        parts.append(node.attr)
        node = node.value
    if isinstance(node, ast.Name) and node.id in imported:
        return ".".join([imported[node.id], *reversed(parts)])
    return None


def _request_class(dotted: str | None) -> type | None:
    """The TL request constructor a dotted path names, if it is one."""
    if not dotted:
        return None
    for short, full in _TELETHON_SHORT_MODULES.items():
        if dotted == short or dotted.startswith(short + "."):
            dotted = full + dotted[len(short):]
    module_path, _, name = dotted.rpartition(".")
    if not module_path.startswith("telethon.tl."):
        return None
    try:
        attribute = getattr(importlib.import_module(module_path), name, None)
    except ImportError:
        return None
    return attribute if isinstance(attribute, type) and issubclass(attribute, TLRequest) else None


def _request_classes_the_package_builds() -> dict[str, tuple[type, str]]:
    """Every ``<Request>(...)`` the package builds: class name -> (the class, ``file:line``).

    A class the package only names — a relay refusal list, a classification
    tuple — is not sent by it. The import map is per file, so a constructor a
    method imports lazily counts the same as a top-level one.
    """
    built: dict[str, tuple[type, str]] = {}
    for path in sorted(PACKAGE_DIR.rglob("*.py")):
        tree = ast.parse(path.read_text(encoding="utf-8"))
        imported = _telethon_imports(tree)
        for node in ast.walk(tree):
            if not isinstance(node, ast.Call):
                continue
            cls = _request_class(_dotted_path(node.func, imported))
            if cls is not None:
                built.setdefault(cls.__name__, (cls, f"{path.relative_to(PACKAGE_DIR.parent)}:{node.lineno}"))
    return built


def _blank_request(cls: type) -> Any:
    """An instance with every required argument left blank: the boundary reads the class alone."""
    required = [
        parameter for parameter in list(inspect.signature(cls.__init__).parameters.values())[1:]
        if parameter.default is inspect.Parameter.empty
        and parameter.kind in (parameter.POSITIONAL_ONLY, parameter.POSITIONAL_OR_KEYWORD)
    ]
    return cls(*[None] * len(required))


def test_every_request_class_the_package_sends_is_registered_at_the_boundary() -> None:
    """The boundary twin of the access-layer audit above (#2342): a TL request the
    package dispatches with no row in ``_RPC_OPERATION_TAGS`` and none in floodgate's
    table takes the ``rpc:<Name>`` tag — a warn-once line, and the permissive
    ``default`` price whatever the request is. What is left is listed with its
    reason; a class that gains a row leaves a stale row here."""
    sent = _request_classes_the_package_builds()
    assert sent, "scan found no request constructor — did the telegram layer move?"
    # The issue's subject stays under the guard even if the scan is refactored.
    assert "GetFullChannelRequest" in sent
    transport = BACKENDS_PATH.read_text(encoding="utf-8")
    for name, (dotted, method) in _WRAPPER_SENT.items():
        assert f"self._client.{method}(" in transport, (
            f"{name}: the transport no longer calls {method}() — drop the row")
        cls = _request_class("telethon.tl." + dotted)
        assert cls is not None, dotted
        sent.setdefault(name, (cls, f"client.{method}"))
    strict = TelegramRateLimitGate(strict_categories=True)
    unregistered: set[str] = set()
    for name, (cls, _) in sent.items():
        operation = GAP_RPC_POLICY.operation_for(_blank_request(cls))
        if operation is None:
            continue  # the access layer prices the page itself (telegram_stream_messages)
        try:
            strict.category_for(operation)
        except _fg_rate_limit_gate.TelegramUnregisteredOperationError:
            unregistered.add(name)
    stale = sorted(set(_UNREGISTERED_REQUESTS) - unregistered)
    assert not stale, f"registered now — drop the allowlist rows: {stale}"
    uncovered = sorted(unregistered - set(_UNREGISTERED_REQUESTS))
    assert not uncovered, (
        "request classes the package sends without a boundary row — add one to "
        "_RPC_OPERATION_TAGS (tg_agent/telegram/rpc_guard.py), or to the allowlist with its "
        f"reason: {[(name, sent[name][1]) for name in uncovered]}"
    )


def test_boundary_gap_rows_still_fill_gaps() -> None:
    """``_RPC_OPERATION_TAGS`` merges under floodgate's table, so a constructor a
    floodgate release registers is served by that row and the gap row here is dead
    weight — the no-drift rule of the access-layer rows above."""
    registered = {key.__name__ if isinstance(key, type) else key for key in DEFAULT_RPC_OPERATIONS}
    absorbed = sorted(set(_RPC_OPERATION_TAGS) & registered)
    assert not absorbed, f"floodgate registers these now — drop the gap rows: {absorbed}"
