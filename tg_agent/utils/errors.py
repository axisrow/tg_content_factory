"""Reason text for a stored or surfaced failure."""
from __future__ import annotations

import yaml


def error_text(exc: BaseException, *, limit: int = 500) -> str:
    """The reason a failure is stored with — never empty.

    An exception raised without a message (``asyncio.TimeoutError()``, a bare
    ``RuntimeError()``) has an empty ``str()``. The stored reason is then its
    class name, so a FAILED row always says why as far as the code knows
    (#1968) — an empty reason reads as "no error" wherever ``""`` is the
    success value.
    """
    return str(exc).strip()[:limit] or type(exc).__name__


def yaml_error_text(exc: yaml.YAMLError) -> str:
    """The reason of a YAML syntax error on one line: what went wrong, and where (#2351).

    ``str()`` of a PyYAML parser or scanner error runs over several lines and
    repeats the file name; a refusal names the file itself and carries this
    after it. ``problem`` and ``problem_mark`` are PyYAML's own, and the line
    and column are counted from one as its rendering counts them. An error
    without a mark (a character the reader takes for none) is its text on one
    line.
    """
    problem = getattr(exc, "problem", None)
    mark = getattr(exc, "problem_mark", None)
    if problem and mark is not None:
        return f"{problem} (line {mark.line + 1}, column {mark.column + 1})"
    return " ".join(error_text(exc).split())
