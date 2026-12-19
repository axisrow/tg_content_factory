"""Exercise the quickstart with fake terminal input and parse-only account commands."""
import re
import subprocess
from pathlib import Path

import pytest
from typer.main import get_command

from tg_agent.cli.commands.account import account_app


@pytest.mark.parametrize("filename", ["README.md", "README.ru.md"])
def test_quickstart_account_commands(filename):
    readme = (Path(__file__).resolve().parents[1] / filename).read_text()
    section = readme.split("### 3. ", 1)[1].split("### 4. ", 1)[0]
    script, = re.findall(r"```bash\n(.*?)\n```", section, re.DOTALL)
    # Record argv boundaries in place of invoking the executable.
    recorder = r"""tg-agent() { printf '%s\0' "$@" ''; }"""
    result = subprocess.run(
        ["bash", "-eu", "-c", recorder + "\n" + script],
        input="phone-placeholder\ncode-placeholder\n", capture_output=True, text=True, check=True,
    )
    group = get_command(account_app)
    parsed = []
    for invocation in result.stdout.strip("\n").split("\0\0"):
        if invocation:
            namespace, name, *args = invocation.split("\0")
            assert namespace == "account"
            with group.commands[name].make_context(name, args) as ctx:
                parsed.append((name, ctx.params.get("phone"), ctx.params.get("code")))
    assert parsed == [
        ("send-code", "phone-placeholder", None),
        ("verify-code", "phone-placeholder", "code-placeholder"),
        ("list", None, None),
    ]
