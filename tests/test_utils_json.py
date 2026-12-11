"""Tests for src/utils/json.py — safe_json_dumps."""
import json
import math
import uuid
from dataclasses import dataclass
from datetime import date, datetime, timezone
from enum import Enum
from typing import Any

import pytest
from pydantic import BaseModel

from tg_agent.utils.json import safe_json_dumps, safe_json_loads, safe_json_loads_dict, safe_json_loads_list


class _SampleModel(BaseModel):
    name: str
    value: int


class _Scored(BaseModel):
    score: float


class _Color(Enum):
    RED = "red"


@dataclass
class _Point:
    x: Any
    y: float = 0.0


_NAIVE = datetime(2026, 1, 1, tzinfo=timezone.utc).replace(tzinfo=None)
_UUID = uuid.UUID("00000000-0000-0000-0000-000000000001")


def test_plain_types():
    assert safe_json_dumps({"a": 1, "b": "hello"}) == '{"a":1,"b":"hello"}'


def test_byte_format_is_pinned():
    # The format #956 established, kept so stored JSON, SSE frames and the
    # provider fingerprint keep their bytes: compact and UTF-8 — the quote, the
    # backslash and control characters below 0x20 are escaped, nothing else is.
    line_sep = chr(0x2028)
    text = 'a"b\\c\n\t\x00\x1f\x7f' + line_sep + "😃"
    assert safe_json_dumps({"t": text, "l": [1, 1.0, None, True]}) == (
        '{"t":"a\\"b\\\\c\\n\\t\\u0000\\u001f\x7f' + line_sep + '😃","l":[1,1.0,null,true]}'
    )


def test_datetime_serialization():
    dt = datetime(2026, 4, 19, 12, 30, 45, tzinfo=timezone.utc).replace(tzinfo=None)
    result = safe_json_dumps({"ts": dt})
    assert '"2026-04-19T12:30:45"' in result


def test_date_serialization():
    d = date(2026, 1, 15)
    result = safe_json_dumps({"d": d})
    assert '"2026-01-15"' in result


def test_bytes_serialization():
    data = b"\xde\xad\xbe\xef"
    result = safe_json_dumps({"raw": data})
    assert "deadbeef" in result


def test_pydantic_model_serialization():
    m = _SampleModel(name="test", value=42)
    result = safe_json_dumps(m)
    assert '"name":"test"' in result
    assert '"value":42' in result


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (_Color.RED, '"red"'),
        (_UUID, '"00000000-0000-0000-0000-000000000001"'),
        (_Point(1, 2.5), '{"x":1,"y":2.5}'),
        (_Point(_NAIVE, math.nan), '{"x":"2026-01-01T00:00:00","y":null}'),
    ],
)
def test_enum_uuid_dataclass_serialization(value, expected):
    # The native serializer this module used before #2278 wrote these three by
    # itself — a payload that serialized then serializes now.
    assert safe_json_dumps(value, sort_keys=True) == expected


def test_unknown_type_raises_type_error():
    class Custom:
        pass

    with pytest.raises(TypeError, match="not JSON serializable"):
        safe_json_dumps(Custom())


def test_dataclass_type_is_not_a_value():
    # Only instances: the class itself is unknown, like any other type.
    with pytest.raises(TypeError, match="not JSON serializable"):
        safe_json_dumps(_Point)


def test_mixed_types():
    payload = {
        "dt": datetime(2026, 1, 1, tzinfo=timezone.utc).replace(tzinfo=None),
        "data": b"\xff",
        "model": _SampleModel(name="x", value=1),
        "plain": "text",
    }
    result = safe_json_dumps(payload)
    assert "2026-01-01" in result
    assert "ff" in result
    assert '"name":"x"' in result
    assert '"plain":"text"' in result


def test_kwargs_forwarded():
    result = safe_json_dumps({"b": 1, "a": 2}, sort_keys=True)
    assert result == '{"a":2,"b":1}'


def test_ensure_ascii_accepted_for_call_site_compat():
    # `ensure_ascii` is an intentional no-op kept for call-site compatibility
    # since the #956 format change: the output is always UTF-8. Live call
    # sites pass it (e.g. generation_runs repository), so the parameter must
    # keep being accepted with either value. Vulture-whitelisted in
    # pyproject.toml [tool.vulture] — do not remove (#1136).
    payload = {"text": "привет"}
    assert safe_json_dumps(payload, ensure_ascii=True) == safe_json_dumps(payload, ensure_ascii=False)
    assert "привет" in safe_json_dumps(payload, ensure_ascii=True)


def test_custom_default_does_not_receive_native_types():
    # datetime/date, UUID, Enum and dataclass instances are serialized natively over
    # a custom default, which may not know them — review on #956.
    def only_bytes(o):
        if isinstance(o, bytes):
            return o.hex()
        raise TypeError("custom default should not be called for a natively serialized type")

    payload = {"ts": _NAIVE, "id": _UUID, "e": _Color.RED, "p": _Point(1)}
    assert safe_json_dumps(payload, default=only_bytes, sort_keys=True) == (
        '{"e":"red","id":"00000000-0000-0000-0000-000000000001","p":{"x":1,"y":0.0},"ts":"2026-01-01T00:00:00"}'
    )
    assert safe_json_dumps({"raw": b"\xff"}, default=only_bytes) == '{"raw":"ff"}'


def test_indent_pretty_prints():
    assert safe_json_dumps({"a": 1}, indent=2) == '{\n  "a": 1\n}'


def test_indent_layout_is_pinned():
    result = safe_json_dumps({"a": 1, "b": [1, 2], "c": {"d": []}, "e": {}}, indent=2)
    assert result == '{\n  "a": 1,\n  "b": [\n    1,\n    2\n  ],\n  "c": {\n    "d": []\n  },\n  "e": {}\n}'


def test_list_of_datetime():
    items = [
        datetime(2026, 1, 1, tzinfo=timezone.utc).replace(tzinfo=None),
        datetime(2026, 6, 15, tzinfo=timezone.utc).replace(tzinfo=None),
    ]
    result = safe_json_dumps(items)
    assert "2026-01-01" in result
    assert "2026-06-15" in result


def test_non_finite_floats_are_null():
    # A NaN/Infinity token is not JSON; null is what was written before #2278.
    payload = {"nan": math.nan, "inf": [math.inf, -math.inf, 1.5], "m": _Scored(score=math.nan), "t": (math.nan,)}
    assert (
        safe_json_dumps(payload, sort_keys=True)
        == '{"inf":[null,null,1.5],"m":{"score":null},"nan":null,"t":[null]}'
    )


def test_nan_words_inside_a_string_are_untouched():
    text = "NaN is not Infinity, -Infinity either"
    assert safe_json_dumps({"text": text}) == '{"text":"NaN is not Infinity, -Infinity either"}'


def test_floats_reparse_to_the_same_float():
    # Only the spelling differs, for a negative one-digit exponent.
    values = [1e-5, 1.95e-5, 1e-7, 1e16, 5e-324, 0.1, 1.0, -0.0]
    for value in values:
        assert json.loads(safe_json_dumps({"v": value})) == {"v": value}


def test_safe_json_loads_returns_default_on_bad_input():
    assert safe_json_loads("not json", default={"fallback": True}) == {"fallback": True}
    assert safe_json_loads(None, default=[]) == []
    not_json: Any = 5
    assert safe_json_loads(not_json, default=[]) == []


def test_safe_json_loads_returns_default_on_over_deep_input():
    # Nested deeper than the stdlib parser goes: RecursionError, not a ValueError.
    # A judge model's reply is parsed here (#966) and falls back like any other bad text.
    over_deep = "[" * 1_000_000 + "]" * 1_000_000
    assert safe_json_loads(over_deep, default={"fallback": True}) == {"fallback": True}


def test_safe_json_loads_typed_helpers():
    assert safe_json_loads_dict('{"a": 1}') == {"a": 1}
    assert safe_json_loads_dict("[1]") is None
    assert safe_json_loads_list("[1, 2]") == [1, 2]
    assert safe_json_loads_list('{"a": 1}') == []
