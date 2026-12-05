from __future__ import annotations

import re
from io import BytesIO

# Pattern for a single public t.me link — used by normalize_identifier.
# Captures the username from: https://t.me/user, t.me/user, t.me/user/123.
# NOTE: no `\+?` here — an invite link (t.me/+hash) is NOT a public username and
# is handled separately by _TME_INVITE_RE below (audit #835/17).
_TME_LINK_RE = re.compile(
    r"^(?:https?://)?t\.me/([a-zA-Z][a-zA-Z0-9_]{3,31})(?:/\d+)?/?$"
)

# Private invite links: t.me/+<hash> and t.me/joinchat/<hash>.
_TME_INVITE_RE = re.compile(
    r"^(?:https?://)?t\.me/(?:\+|joinchat/)([a-zA-Z0-9_-]+)$"
)

# Bare username pattern (without @) — 4-32 chars, starts with letter.
_BARE_USERNAME_RE = re.compile(r"^[a-zA-Z][a-zA-Z0-9_]{3,31}$")


def normalize_identifier(raw: str) -> tuple[str, str]:
    """Normalize any Telegram identifier to ``(clean_value, kind)``.

    Accepts:
    - ``@username`` / ``username``
    - ``t.me/username`` / ``https://t.me/username`` / ``https://t.me/username/123``
    - Numeric IDs: ``-100123456789``, ``123456``

    Returns ``(clean_value, kind)`` where *kind* is:
    - ``'username'`` — *clean_value* is the lowercase username without ``@``
    - ``'invite'`` — *clean_value* is the private invite hash (case-preserved)
    - ``'numeric_id'`` — *clean_value* is the numeric string (may be negative)
    - ``'unknown'`` — couldn't parse; *clean_value* is the stripped original
    """
    raw = raw.strip()
    if not raw:
        return raw, "unknown"

    # Private invite link (t.me/+hash, t.me/joinchat/hash) — NOT a public username.
    inv = _TME_INVITE_RE.match(raw)
    if inv:
        return inv.group(1), "invite"

    # t.me link (with or without scheme, with optional post id)
    m = _TME_LINK_RE.match(raw)
    if m:
        return m.group(1).lower(), "username"

    # @username
    if raw.startswith("@"):
        candidate = raw[1:]
        if _BARE_USERNAME_RE.match(candidate):
            return candidate.lower(), "username"

    # Numeric ID (positive or negative)
    if raw.lstrip("-").isdigit():
        return raw, "numeric_id"

    # Bare username
    if _BARE_USERNAME_RE.match(raw):
        return raw.lower(), "username"

    return raw, "unknown"


# Compiled pattern for extracting Telegram identifiers from arbitrary text.
# Order matters: full URLs first, then bare t.me/, then @username, then negative IDs.
_IDENTIFIER_RE = re.compile(
    r"https?://t\.me/[^\s\"'<>,;).!?]+"  # full t.me link
    r"|(?<![a-zA-Z0-9/])t\.me/[^\s\"'<>,;).!?]+"  # bare t.me/ (negative lookbehind)
    r"|@[a-zA-Z][a-zA-Z0-9_]{3,31}"  # @username (4-32 chars total)
    r"|-1\d{9,}",  # negative Telegram ID (-100...)
)


def parse_identifiers(text: str) -> list[str]:
    """Split text into channel identifiers.

    Supports separators: newline, comma, semicolon, tab.
    Strips whitespace and quotes. Skips empty lines and comments (#).
    """
    results: list[str] = []
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        for sep in (",", ";", "\t"):
            line = line.replace(sep, "\n")
        for part in line.splitlines():
            part = part.strip().strip("\"'").strip()
            if part:
                results.append(part)
    return results


def extract_identifiers(text: str) -> list[str]:
    """Extract Telegram identifiers from arbitrary text via regex.

    Finds t.me links, @usernames, and negative numeric IDs in any surrounding text.
    """
    return _IDENTIFIER_RE.findall(text)


def _is_header_row(value: str) -> bool:
    """``True`` for a row that names a column instead of holding an identifier.

    A header is a word, which has the shape of a bare username. A row that is an
    identifier — a ``t.me/`` link, an ``@username``, an id — is a channel, also
    when it comes first in a csv without a header.
    """
    return not extract_identifiers(value) and not value.lstrip("-").isdigit()


def parse_file(content: bytes, filename: str = "") -> list[str]:
    """Universal file parser: extract Telegram identifiers from any file bytes.

    Detects xlsx by magic bytes (PK zip header), otherwise treats as text. A
    spreadsheet is a table: its cells are scanned for the unambiguous forms
    only.

    In text, a line holding exactly one value is a list row and is taken as
    written, like the text argument of the same command — a bare username
    included (#2039: it used to vanish here, the command reporting success).
    A ``#`` line is a comment, as for the text argument. Any other line — a
    csv row, prose — keeps the scan, where a bare word is never guessed: next
    to a title or a header it is far more often one.

    The first row of a ``.csv`` is a header when it holds no identifier
    (#2106): in a single-column csv it stands alone on its line, like a bare
    username in a list. Only the file's name tells that csv from a list.
    """
    # Detect xlsx by magic bytes
    if content[:4] == b"PK\x03\x04":
        import openpyxl

        wb = openpyxl.load_workbook(BytesIO(content), read_only=True, data_only=True)
        parts: list[str] = []
        for sheet in wb.sheetnames:
            ws = wb[sheet]
            for row in ws.iter_rows(values_only=True):
                for cell_value in row:
                    if cell_value is not None:
                        parts.append(str(cell_value))
        wb.close()
        return extract_identifiers("\n".join(parts))

    # Text file: try utf-8-sig first, fallback to latin-1
    try:
        text = content.decode("utf-8-sig")
    except UnicodeDecodeError:
        text = content.decode("latin-1")

    identifiers: list[str] = []
    header_pending = filename.lower().endswith(".csv")
    for line in text.splitlines():
        if line.strip().startswith("#"):
            continue
        values = parse_identifiers(line)
        is_list_row = len(values) == 1 and len(values[0].split()) == 1
        # The first row of a csv is the first line holding a value: a `#` line
        # or a blank one above the header is not a row.
        if header_pending and values:
            header_pending = False
            if is_list_row and _is_header_row(values[0]):
                continue
        if is_list_row:
            identifiers.append(values[0])
        else:
            identifiers.extend(extract_identifiers(line))
    return identifiers


def deduplicate_identifiers(identifiers: list[str]) -> list[str]:
    """Deduplicate identifiers case-insensitively, preserving order."""
    seen: set[str] = set()
    result: list[str] = []
    for ident in identifiers:
        key = ident.lower().strip()
        if key and key not in seen:
            seen.add(key)
            result.append(ident)
    return result


# Telegram marks supergroup/channel peers as ``-100<bare>`` (e.g. ``-1001234567890``).
_MTPROTO_CHANNEL_MARKER = 1_000_000_000_000


def bare_channel_id(channel_id: int) -> int:
    """Return the bare (positive, no ``-100`` marker) channel id for a t.me/c link.

    Storage convention is bare-positive (e.g. ``1001079551``), but a value may
    also arrive in Telethon's marked form ``-100<bare>`` (e.g.
    ``-1001234567890``). Only the marked form carries the ``100`` prefix that
    must be stripped; a bare-positive id is already correct and must be left
    untouched — stripping ``100`` from ``1001079551`` would corrupt the link.
    """
    cid = abs(channel_id)
    if channel_id < 0 and cid > _MTPROTO_CHANNEL_MARKER:
        return cid - _MTPROTO_CHANNEL_MARKER
    return cid


def marked_channel_id(channel_id: int) -> int:
    """Return the marked ``-100<bare>`` id; a negative id is already marked.

    The inverse of :func:`bare_channel_id`: the deletion stores
    (``sent_messages`` / ``observed_deletions``) keep channels and supergroups
    in the marked form, while callers accept both it and the bare id other
    CLI output prints (#1926). A positive id is the bare channel id; a
    negative id passes through untouched (DM/small-group rows carry NULL
    chat ids, so no other positive shape exists in those stores).
    """
    if channel_id < 0:
        return channel_id
    return -(channel_id + _MTPROTO_CHANNEL_MARKER)
