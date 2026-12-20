import asyncio

from tests.helpers import fake_asyncio_run, plain_terminal_text


def test_fake_asyncio_run_closes_async_generators(monkeypatch):
    closed = []

    async def stream():
        try:
            yield "chunk"
        finally:
            await asyncio.sleep(0)
            closed.append(True)

    async def run():
        iterator = stream()
        assert await anext(iterator) == "chunk"
        return iterator

    monkeypatch.setattr(asyncio, "run", fake_asyncio_run)
    iterator = asyncio.run(run())

    assert iterator.ag_frame is None
    assert closed == [True]


#: The shape of what ``pipeline runs 1 --status bogus`` prints on CI — the real
#: output under ``GITHUB_ACTIONS``, its box rules shortened: Typer forces a terminal
#: there, so Rich styles every dash of the flag apart and wraps the message in a box
#: at the console width.
CI_USAGE_ERROR = (
    "\x1b[1;33mUsage: \x1b[0m\x1b[1mroot pipeline runs [OPTIONS] {id}\x1b[0m\n"
    "\x1b[2mTry \x1b[0m\x1b[2;34m'root pipeline runs \x1b[0m"
    "\x1b[1;2;34m-\x1b[0m\x1b[1;2;34m-help\x1b[0m\x1b[2;34m'\x1b[0m\x1b[2m for help.\x1b[0m\n"
    "\x1b[31m╭─\x1b[0m\x1b[31m Error \x1b[0m\x1b[31m"
    "──────────────────────────────────────"
    "─╮\x1b[0m\n"
    "\x1b[31m│\x1b[0m Invalid value for '\x1b[1;36m-\x1b[0m\x1b[1;36m-status\x1b[0m': Value error, "
    "'bogus' is not one of 'pending',  \x1b[31m│\x1b[0m\n"
    "\x1b[31m│\x1b[0m 'running', 'completed', 'failed'.                    \x1b[31m│\x1b[0m\n"
    "\x1b[31m╰──────────────────────────────────────────────────────────────╯\x1b[0m\n"
)


def test_plain_terminal_text_reads_a_rich_usage_error_without_its_rendering():
    """#2347: the flag a Rich panel drew dash by dash is read as ``--status``."""
    # The hazard itself: the raw output does not contain the flag.
    assert "--status" not in CI_USAGE_ERROR

    shown = plain_terminal_text(CI_USAGE_ERROR)

    assert shown == (
        "Usage: root pipeline runs [OPTIONS] {id} Try 'root pipeline runs --help' for help. "
        "Error Invalid value for '--status': Value error, 'bogus' is not one of "
        "'pending', 'running', 'completed', 'failed'."
    )
    # Text that was never drawn with a terminal in mind collapses the same way.
    assert plain_terminal_text("  No generation runs found.\n\n") == "No generation runs found."
