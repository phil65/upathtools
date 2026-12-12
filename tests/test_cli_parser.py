"""Tests for the CLI-style command interface."""

import pytest
from upath import UPath

from upathtools.cli_parser import execute_cli


def _setup(tmp_path):
    (tmp_path / "a.py").write_bytes(b"x = 1  # TODO fix\ny = 2\n")
    (tmp_path / "b.txt").write_bytes(b"y = 2\n")
    return UPath(tmp_path)


def test_grep_uses_pattern_argument(tmp_path):
    base = _setup(tmp_path)
    results = list(execute_cli("grep TODO . -r", base))
    matches = [m for r in results for m in r.matches]
    assert [m.line_number for m in matches] == [1]


def test_find_single_dash_options(tmp_path):
    base = _setup(tmp_path)
    found = list(execute_cli("find . -name '*.py' -type f", base))
    assert [UPath(f.path).name for f in found] == ["a.py"]


def test_head_tail_wc_ls(tmp_path):
    base = _setup(tmp_path)
    assert str(execute_cli("head a.py -n 1", base)) == "x = 1  # TODO fix"
    assert str(execute_cli("tail a.py -n 1", base)) == "y = 2"
    assert execute_cli("wc a.py", base).data.lines == 2  # noqa: PLR2004
    assert sorted(e.name for e in execute_cli("ls", base)) == ["a.py", "b.txt"]


async def test_sync_cli_wrappers_inside_running_loop(tmp_path) -> None:
    """The sync wrappers work from async code (no asyncio.run in a running loop)."""
    from upath import UPath

    from upathtools import cli_ops
    from upathtools.cli_parser import execute_cli

    (tmp_path / "f.txt").write_text("one\ntwo\n")
    base = UPath(tmp_path)
    assert cli_ops.head("f.txt", base, n=1).strip() == "one"
    assert "two" in str(execute_cli("cat f.txt", base))


@pytest.mark.parametrize(
    ("size", "expected"),
    [(512, "512B"), (1536, "1.5K"), (2_048_000, "2.0M"), (3 * 1024**3, "3.0G")],
)
def test_human_readable_size_keeps_fractions(size: int, expected: str):
    """Sizes are divided as floats (2_048_000 bytes is 2.0M, not 1.0M)."""
    from upathtools.cli_ops import _human_readable_size

    assert _human_readable_size(size) == expected
