"""JSON utilities with safe serialization for external data."""

import json
import math
import uuid
from dataclasses import fields, is_dataclass
from datetime import date, datetime
from enum import Enum
from typing import Any, Callable


def _default(o):
    if isinstance(o, (datetime, date)):
        return o.isoformat()
    if isinstance(o, bytes):
        return o.hex()
    # Pydantic v2
    if hasattr(o, "model_dump"):
        return o.model_dump()
    # The native serializer this module used before #2278 wrote these three by
    # itself; spelled out here so no payload stops serializing.
    if isinstance(o, Enum):
        return o.value
    if isinstance(o, uuid.UUID):
        return str(o)
    if is_dataclass(o) and not isinstance(o, type):
        return {field.name: getattr(o, field.name) for field in fields(o)}
    raise TypeError(f"Object of type {type(o).__name__} is not JSON serializable")


def _native_first(default: Callable[[Any], Any]) -> Callable[[Any], Any]:
    # datetime/date, UUID, Enum and dataclass instances never reach a custom default:
    # they were serialized natively over it (#956), and the caller's default may not
    # know them.
    def handle(o):
        if isinstance(o, (datetime, date, uuid.UUID, Enum)) or (is_dataclass(o) and not isinstance(o, type)):
            return _default(o)
        return default(o)

    return handle


def _nonfinite_to_null(o, default: Callable[[Any], Any]):
    """A copy of ``o`` with NaN/±inf as ``None`` — the only JSON-valid spelling of them."""
    if isinstance(o, float):
        return o if math.isfinite(o) else None
    if isinstance(o, dict):
        return {key: _nonfinite_to_null(value, default) for key, value in o.items()}
    if isinstance(o, (list, tuple)):
        return [_nonfinite_to_null(value, default) for value in o]
    return o if o is None or isinstance(o, (str, int)) else _nonfinite_to_null(default(o), default)


def safe_json_dumps(
    obj,
    *,
    ensure_ascii: bool = False,
    indent: int | None = None,
    sort_keys: bool = False,
    default: Callable[[Any], Any] | None = None,
) -> str:
    """
    JSON dumps (stdlib ``json``-backed) with fallback for non-serializable types.

    Handles:
    - datetime, date → .isoformat()
    - bytes → .hex()
    - Pydantic v2 models → .model_dump()
    - Enum, UUID, dataclass instances → value / str / fields
    - NaN, ±inf → null (the output stays valid JSON)
    - Unknown → raises TypeError (fail-fast)

    Use for serializing external/untyped data (Telegram objects, DB payloads, etc.).

    The output format is the one #956 left, so stored JSON, SSE frames and the
    provider fingerprint keep their bytes:
    - compact (no spaces after ``:``/``,``) and always UTF-8, so ``ensure_ascii``
      is accepted for call-site compatibility but has no effect;
    - any truthy ``indent`` pretty-prints with 2 spaces.
    Only the spelling of a float written with a negative one-digit exponent can
    differ (``1e-05`` for ``0.00001``); it re-parses to the same float.
    """
    default = _default if default is None else _native_first(default)
    pretty = indent is not None and indent > 0
    opts: dict[str, Any] = {
        "default": default,
        "ensure_ascii": False,
        "sort_keys": sort_keys,
        "indent": 2 if pretty else None,
        "separators": (",", ": ") if pretty else (",", ":"),
    }
    out = json.dumps(obj, **opts)
    if "NaN" in out or "Infinity" in out:
        # A non-finite float — or just those words inside a string: the stdlib
        # writes an invalid ``NaN``/``Infinity`` token where ``null`` belongs.
        out = json.dumps(_nonfinite_to_null(obj, default), **opts)
    return out


def safe_json_loads(raw: str | bytes | bytearray | None, default: Any = None) -> Any:
    if not raw:
        return default
    try:
        return json.loads(raw)
    except (TypeError, ValueError, RecursionError):
        # RecursionError: nested deeper than the stdlib parser goes. A judge model's
        # reply is parsed here (#966) and gets the default like any other bad text.
        return default


def safe_json_loads_dict(raw: str | bytes | bytearray | None) -> dict | None:
    parsed = safe_json_loads(raw)
    return parsed if isinstance(parsed, dict) else None


def safe_json_loads_list(raw: str | bytes | bytearray | None) -> list:
    parsed = safe_json_loads(raw)
    return parsed if isinstance(parsed, list) else []
