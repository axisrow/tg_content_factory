"""Coercion of untyped values: tool arguments, JSON payloads."""
from __future__ import annotations

_AFFIRMATIVE_VALUES = {"true", "1", "yes", "y", "on", "да"}


def is_affirmative(value: object) -> bool:
    """True only for an explicit affirmative value.

    A bare truthiness check (``bool("false")``) treats every non-empty string as
    True, so a model emitting the JSON string ``"false"`` / ``"no"`` / ``"0"`` for
    a confirm/flag argument would bypass the gate (audit #837/1). Coerce
    explicitly: real bool as-is, ``1``/``1.0`` numeric, affirmative strings only.
    Everything else is False — the closed side of a flag, wherever it comes from
    (a tool argument, a pipeline export: #2045).
    """
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return value == 1
    if isinstance(value, str):
        return value.strip().lower() in _AFFIRMATIVE_VALUES
    return False
