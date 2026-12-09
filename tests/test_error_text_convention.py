"""A stored failure always carries a reason (#1968).

An exception raised without a message — ``asyncio.TimeoutError()``, a bare
``RuntimeError()`` — has an empty ``str()``. Every failure path that stores the
exception's text goes through :func:`tg_agent.utils.errors.error_text`, and the
convention test below holds the rule a linter can check: inside an
``except ... as exc`` handler, ``exc`` reaches a reason name only through
``error_text(exc)`` — not as ``str(exc)`` however wrapped or sliced, not
interpolated into an f-string, and not through a local assigned either of
those.

A reason name is a reason keyword (``error=``, ``error_text=``,
``fallback_error=``, and the result fields ``unavailable=``/``username_error=``
— #1982 — and ``journal_error=``/``cache_error=`` — #2173) or a dict-literal
key of the same names (an event payload such as ``{"error": str(exc)}`` — #1982).

Not seen, by design: a reason passed positionally (``update_item(id, FAILED,
text, owner)`` — pass ``error=``), and a helper that takes the exception as a
parameter.

The CLI holds a wider rule: a caught exception is turned into text by
``error_text`` alone — a line on stdout, a log record, a check result and a
raised wrapper included. Only a sentinel test reads the message
(``str(exc) == "no_client"``).
"""
from __future__ import annotations

import ast
import asyncio
import pathlib
import textwrap
from typing import cast

import pytest

from tg_agent.utils.errors import error_text

_PACKAGE = pathlib.Path(__file__).resolve().parents[1] / "tg_agent"
_REASON_KEYWORDS = {
    "error", "error_text", "fallback_error", "unavailable", "username_error", "journal_error", "cache_error",
}


def test_error_text_is_the_message():
    assert error_text(ValueError("bad id")) == "bad id"


def test_error_text_names_the_class_when_the_exception_has_no_message():
    assert error_text(asyncio.TimeoutError()) == "TimeoutError"
    assert error_text(RuntimeError("   ")) == "RuntimeError"


def test_error_text_is_capped():
    assert len(error_text(ValueError("x" * 900))) == 500


def _is_str_of(node: ast.AST, name: str) -> bool:
    """``str(name)``."""
    return (
        isinstance(node, ast.Call)
        and getattr(node.func, "id", None) == "str"
        and len(node.args) == 1
        and isinstance(node.args[0], ast.Name)
        and node.args[0].id == name
    )


def _is_name(node: ast.AST, name: str) -> bool:
    return isinstance(node, ast.Name) and node.id == name


def _interpolates(node: ast.AST, name: str) -> bool:
    """An f-string with ``{name}`` or ``{str(name)}`` in it."""
    return isinstance(node, ast.JoinedStr) and any(
        isinstance(part, ast.FormattedValue)
        and (_is_name(part.value, name) or _is_str_of(part.value, name))
        for part in node.values
    )


def _takes_text_raw(expr: ast.AST, name: str) -> bool:
    """``expr`` turns ``name`` into text without :func:`error_text`:
    ``str(name)`` anywhere in it, or an f-string interpolating it."""
    return any(_is_str_of(node, name) or _interpolates(node, name) for node in ast.walk(expr))


def _raw_reason_lines(handler: ast.ExceptHandler) -> list[int]:
    """Lines of ``handler`` where its bound exception reaches a reason name raw."""
    name = handler.name
    if name is None:
        return []
    # ponytail: a local is raw if any assignment in the handler makes it so — statement order,
    # annotated and walrus assignments are not tracked
    tainted = {
        target.id
        for node in ast.walk(handler)
        if isinstance(node, ast.Assign) and _takes_text_raw(node.value, name)
        for target in node.targets
        if isinstance(target, ast.Name)
    }
    return [
        node.lineno
        for node in ast.walk(handler)
        if (
            isinstance(node, ast.Call)
            and any(
                keyword.arg in _REASON_KEYWORDS
                and (
                    _takes_text_raw(keyword.value, name)
                    or (isinstance(keyword.value, ast.Name) and keyword.value.id in tainted)
                )
                for keyword in node.keywords
            )
        )
        or (
            isinstance(node, ast.Dict)
            and any(
                isinstance(key, ast.Constant)
                and key.value in _REASON_KEYWORDS
                and (
                    _takes_text_raw(value, name)
                    or (isinstance(value, ast.Name) and value.id in tainted)
                )
                for key, value in zip(node.keys, node.values, strict=False)  # ponytail: AST builds them in lockstep
            )
        )
    ]


# mutmut_skip: repo-contract AST scan over every tg_agent source; in the
# mutation sandbox the trampoline-inflated tree blows the parse past the
# 120 s pytest-timeout on a healthy code path (the documented scan class
# in [tool.mutmut]).
@pytest.mark.mutmut_skip
def test_exception_reaches_a_reason_keyword_only_through_error_text():
    offenders = []
    for path in sorted(_PACKAGE.rglob("*.py")):
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for node in ast.walk(tree):
            if isinstance(node, ast.ExceptHandler):
                offenders += [
                    f"{path.relative_to(_PACKAGE.parent)}:{line}" for line in _raw_reason_lines(node)
                ]
    assert offenders == []


def _handler(body: str) -> ast.ExceptHandler:
    """The ``except Exception as exc`` handler whose body is ``body``."""
    source = textwrap.dedent("""\
        try:
            work()
        except Exception as exc:
        """) + textwrap.indent(textwrap.dedent(body), " " * 4)
    return cast(ast.Try, ast.parse(source).body[0]).handlers[0]


_RED = {
    "bare": "update(1, error=str(exc))",
    "sliced": "update(1, error=str(exc)[:500])",
    "or-note": "update(1, error=note or str(exc)[:500])",
    "stripped": "update(1, error=str(exc).strip())",
    "f-string": "update(1, error=f'partial send failure: {exc}')",
    "local": "error = str(exc)\nupdate(1, error=error)",
    "local-branch": (
        "error = describe(exc) if isinstance(exc, ValueError) else str(exc)\nupdate(1, error=error)"
    ),
    "dict-key": "report({'event': 'error', 'error': str(exc)})",
    "dict-key-local": "error = str(exc)\nreport({'error': error})",
    "result-field": "return ReactionUsersResult([], unavailable=str(exc))",
    "result-field-local": "username_error = str(exc)\nreturn Result(username_error=username_error)",
    "join-field": "return replace(result, journal_error=str(exc))",
    "join-field-local": "cache_error = str(exc)\nreturn replace(result, cache_error=cache_error)",
}


@pytest.mark.parametrize("body", _RED.values(), ids=_RED.keys())
def test_raw_reason_lines_names_each_raw_form(body):
    handler = _handler(body)
    assert _raw_reason_lines(handler) == [handler.lineno + body.count("\n") + 1]


_GREEN = {
    "helper": "update(1, error=error_text(exc))",
    "helper-in-f-string": "update(1, error=f'partial send failure: {error_text(exc)}')",
    "local-from-helper": "reason = error_text(exc)\nupdate(1, error=reason)",
    "other-name-in-f-string": "update(1, error=f'channel {channel_id} not found')",
    "not-a-reason-keyword": "update(1, note=f'failed: {exc}')",
    "raw-text-not-stored": "message = str(exc)\nlog(message)",
    "dict-key-helper": "report({'event': 'error', 'error': error_text(exc)})",
    "dict-key-other-value": "report({'status': 'error', 'error': 'gone'})",
    "result-field-helper": "return ReactionUsersResult([], unavailable=error_text(exc))",
    "join-field-helper": "return replace(result, journal_error=error_text(exc))",
}


@pytest.mark.parametrize("body", _GREEN.values(), ids=_GREEN.keys())
def test_raw_reason_lines_passes_the_guarded_spelling(body):
    assert _raw_reason_lines(_handler(body)) == []


# ---------------------------------------------------------------------------
# The CLI: a failure line the user reads shows the exception only through
# error_text — cli_error, a usage error, a print to stderr
# ---------------------------------------------------------------------------

_CLI = _PACKAGE / "cli"


def _shows_a_failure(call: ast.Call) -> bool:
    name = getattr(call.func, "id", None) or getattr(call.func, "attr", None)
    if name in {"cli_error", "BadParameter", "UsageError"}:
        return True
    return name in {"print", "echo", "secho"} and any(
        keyword.arg in {"file", "err"}
        and (
            (isinstance(keyword.value, ast.Attribute) and keyword.value.attr == "stderr")
            or (isinstance(keyword.value, ast.Constant) and keyword.value.value is True)
        )
        for keyword in call.keywords
    )


def _carries(expr: ast.AST, name: str, *, shown: bool) -> bool:
    """``expr`` brings the exception ``name`` to what the user reads.

    Not through :func:`error_text`, not as an attribute of it (``exc.info``),
    and not inside a nested call: ``describe(exc)`` decides for itself.
    """
    if _is_str_of(expr, name):
        return True
    if _is_name(expr, name):
        return True
    if isinstance(expr, ast.Call):
        if getattr(expr.func, "id", None) == "error_text" or shown:
            return False
        return any(_carries(part, name, shown=True) for part in [*expr.args, *(k.value for k in expr.keywords)])
    if isinstance(expr, (ast.Attribute, ast.Subscript)) and _is_name(expr.value, name):
        return False
    return any(_carries(child, name, shown=shown) for child in ast.iter_child_nodes(expr))


def _raw_cli_lines(handler: ast.ExceptHandler) -> list[int]:
    """Lines of ``handler`` where its exception reaches a failure line raw:
    the failure line itself, or the assignment that fed it a local."""
    name = handler.name
    if name is None:
        return []
    failures = [node for node in ast.walk(handler) if isinstance(node, ast.Call) and _shows_a_failure(node)]

    def parts(call: ast.Call) -> list[ast.AST]:
        return [*call.args, *(keyword.value for keyword in call.keywords)]

    def raw(expr: ast.AST) -> bool:
        return _carries(expr, name, shown=True)

    lines = [node.lineno for node in failures if any(raw(part) for part in parts(node))]
    printed = {
        use.id
        for node in failures
        for part in parts(node)
        for use in ast.walk(part)
        if isinstance(use, ast.Name)
    }
    lines += [
        node.lineno
        for node in ast.walk(handler)
        if isinstance(node, ast.Assign)
        and raw(node.value)
        and any(_is_name(target, local) for target in node.targets for local in printed)
    ]
    return sorted(lines)


def test_a_cli_failure_line_shows_the_exception_only_through_error_text():
    offenders = []
    for path in sorted(_CLI.rglob("*.py")):
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for node in ast.walk(tree):
            if isinstance(node, ast.ExceptHandler):
                offenders += [f"{path.relative_to(_PACKAGE.parent)}:{line}" for line in _raw_cli_lines(node)]
    assert offenders == [], "a CLI failure line shows the exception raw: " + ", ".join(offenders)


_RED_CLI = {
    "cli-error": "cli_error(f'failed: {exc}')",
    "str": "cli_error(str(exc))",
    "bare": "cli_error(exc)",
    "stderr": "print(f'failed: {exc}', file=sys.stderr)",
    "usage-error": "raise typer.BadParameter(f'--date: {exc}') from exc",
    "local": "reason = str(exc)\ncli_error(reason)",
}

_GREEN_CLI = {
    "helper": "cli_error(f'failed: {error_text(exc)}')",
    "bare-helper": "cli_error(error_text(exc))",
    "described": "cli_error(f'send refused: {describe(exc)}')",
    "attribute": "cli_error(f'retry in {exc.retry_after_sec}s')",
    "class-name": "cli_error(f'{type(exc).__name__}: {error_text(exc)}')",
    "local-from-helper": "reason = error_text(exc)\ncli_error(reason)",
    "not-shown": "logger.warning('failed: %s', exc)",
}


@pytest.mark.parametrize("body", _RED_CLI.values(), ids=_RED_CLI.keys())
def test_raw_cli_lines_names_each_raw_form(body):
    # The line the fix goes to: the failure line, or the assignment that fed it.
    assert _raw_cli_lines(_handler(body)) == [_handler(body).lineno + 1]


@pytest.mark.parametrize("body", _GREEN_CLI.values(), ids=_GREEN_CLI.keys())
def test_raw_cli_lines_passes_the_guarded_spelling(body):
    assert _raw_cli_lines(_handler(body)) == []


# ---------------------------------------------------------------------------
# The CLI: every other text made of a caught exception — a line on stdout, a
# log record, a check result, a raised wrapper, a helper's reason — comes from
# error_text too
# ---------------------------------------------------------------------------


def _stringified_lines(handler: ast.ExceptHandler) -> list[int]:
    """Lines of ``handler`` where its exception is turned into text raw:
    ``str(exc)``, or an f-string with ``{exc}`` in it. A sentinel test —
    ``str(exc) == "no_client"`` — reads the message and shows nothing."""
    name = handler.name
    if name is None:
        return []
    compared = {
        inner
        for node in ast.walk(handler)
        if isinstance(node, ast.Compare)
        for side in (node.left, *node.comparators)
        for inner in ast.walk(side)
    }
    return sorted({
        node.lineno
        for node in ast.walk(handler)
        if (isinstance(node, ast.Call) and _is_str_of(node, name) and node not in compared)
        or (isinstance(node, ast.JoinedStr) and _interpolates(node, name))
    })


def test_a_cli_handler_shows_a_caught_exception_only_through_error_text():
    offenders = []
    for path in sorted(_CLI.rglob("*.py")):
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for node in ast.walk(tree):
            if isinstance(node, ast.ExceptHandler):
                offenders += [
                    f"{path.relative_to(_PACKAGE.parent)}:{line}" for line in _stringified_lines(node)
                ]
    assert offenders == [], "a CLI handler shows a caught exception raw: " + ", ".join(offenders)


_RAW_TEXT = {
    "stdout": "print(f'FAILED: {channel_id} — {exc}; row untouched')",
    "log": "logging.error(str(exc))",
    "result": "return CheckResult('tg_resolve_channel', Status.SKIP, str(exc))",
    "wrapper": "raise NodeSpecError(f'Invalid JSON in node spec: {exc}') from exc",
    "str-in-f-string": "stop(f'{channel_id} — {str(exc)}')",
}

_SAFE_TEXT = {
    "helper": "logging.error(error_text(exc))",
    "helper-in-f-string": "raise NodeSpecError(f'Invalid JSON in node spec: {error_text(exc)}') from exc",
    "class-name": "print(f'{type(exc).__name__}')",
    "attribute": "print(f'retry in {exc.retry_after_sec}s')",
    "lazy-log": "logger.warning('failed: %s', exc)",
    "object": "report(exc)",
    "sentinel": "if str(exc) == 'no_client':\n    cli_error(runtime.NO_ACCOUNTS_HINT)",
    "sentinel-in": "if 'no_client' in str(exc):\n    raise",
}


@pytest.mark.parametrize("body", _RAW_TEXT.values(), ids=_RAW_TEXT.keys())
def test_stringified_lines_names_each_raw_form(body):
    assert _stringified_lines(_handler(body)) == [_handler(body).lineno + 1]


@pytest.mark.parametrize("body", _SAFE_TEXT.values(), ids=_SAFE_TEXT.keys())
def test_stringified_lines_passes_the_guarded_spelling(body):
    assert _stringified_lines(_handler(body)) == []
