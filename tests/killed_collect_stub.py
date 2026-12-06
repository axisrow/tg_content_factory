"""A ``channel collect --full`` this process is killed in the middle of (#2171).

Usage: ``python killed_collect_stub.py <db> <ready> <stored> <extra>``

Runs the real command, without a daemon, over a client whose history is an
endless stream of posts — nothing here reaches Telegram. The collector stores
``stored`` messages, reads ``extra`` more into the batch it has not flushed
yet, then the stream writes ``ready`` and never answers again. That is where
the test kills this process: no ``finally`` of the pass runs, as in the
owner's run.
"""

from __future__ import annotations

import asyncio
import sys
from pathlib import Path
from unittest.mock import patch

from tests.helpers import cli_ns as ns
from tests.helpers import make_mock_message
from tests.test_interrupted_pass import _no_daemon_patches, _stalling_collector
from tg_agent.cli.commands.channel import run
from tg_agent.config import AppConfig
from tg_agent.database import Database

CHANNEL_ID = -100600


class _EndlessHistory:
    """Posts without end, held for good once ``stored + extra`` of them were read."""

    def __init__(self, ready: Path, *, stored: int, extra: int) -> None:
        self._ready = ready
        self._held_at = stored + extra
        self._read = 0

    def __aiter__(self) -> _EndlessHistory:
        return self

    async def __anext__(self):
        if self._read == self._held_at:
            self._ready.write_text("held", encoding="utf-8")
            await asyncio.Event().wait()  # never set
        self._read += 1
        return make_mock_message(self._read)


async def _opened(db_path: str) -> Database:
    db = Database(db_path, session_encryption_secret="test-session-encryption-key")
    await db.initialize()
    return db


def main(db_path: str, ready: Path, *, stored: int, extra: int) -> None:
    # The command runs its own loop; the store is opened here, as the CLI
    # tests do it. A killed process leaves its thread behind on purpose.
    db = asyncio.run(_opened(db_path))

    async def _init_db(_config_path: str):
        return AppConfig(), db

    collector, pool, _requests = _stalling_collector(
        db, lambda min_id: _EndlessHistory(ready, stored=stored, extra=extra), idle_timeout_sec=0
    )
    patch_pool, patch_collector = _no_daemon_patches("tg_agent.cli.commands.channel", collector, pool)
    with (
        patch("tg_agent.cli.commands.channel.runtime.init_db", side_effect=_init_db),
        patch_pool,
        patch_collector,
    ):
        run(
            ns(
                config="config.yaml",
                channel_action="collect",
                identifier=str(CHANNEL_ID),
                full=True,
                wait=False,
            )
        )


if __name__ == "__main__":
    _db_path, _ready, _stored, _extra = sys.argv[1:5]
    main(_db_path, Path(_ready), stored=int(_stored), extra=int(_extra))
