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


def test_cp_and_mv_respect_force_false(tmp_path):
    """Regression test for #49: cp/mv must raise FileExistsError when force=False."""
    from upathtools import cli_ops

    (tmp_path / "a").write_text("A")
    (tmp_path / "b").write_text("B")
    base = UPath(tmp_path)

    with pytest.raises(FileExistsError):
        cli_ops.cp("a", "b", base, force=False)
    assert (tmp_path / "b").read_text() == "B"

    with pytest.raises(FileExistsError):
        cli_ops.mv("a", "b", base, force=False)
    assert (tmp_path / "b").read_text() == "B"
    assert (tmp_path / "a").exists()

    # With force=True, overwriting succeeds
    cli_ops.cp("a", "b", base, force=True)
    assert (tmp_path / "b").read_text() == "A"
    (tmp_path / "b").write_text("B")
    cli_ops.mv("a", "b", base, force=True)
    assert (tmp_path / "b").read_text() == "A"
    assert not (tmp_path / "a").exists()


def test_cli_ops_absolute_paths_and_recursive_ops_on_isolated_fs():
    """Regression test for #50: keep bound fs on absolute paths and recursive rm/cp."""
    import fsspec

    from upathtools import cli_ops
    from upathtools.filesystems import IsolatedMemoryFileSystem

    shared = fsspec.filesystem("memory")
    shared.pipe({"/cli_ops_test_50/x.txt": b"SHARED"})
    try:
        iso = IsolatedMemoryFileSystem()
        iso.pipe({"/cli_ops_test_50/x.txt": b"ISOLATED", "/cli_ops_test_50/y.txt": b"Y"})
        base = iso.get_upath("/")

        assert iso.cli("cat /cli_ops_test_50/x.txt").data == "ISOLATED"

        cli_ops.rm("/cli_ops_test_50/x.txt", base)
        assert not iso.exists("/cli_ops_test_50/x.txt")
        assert shared.exists("/cli_ops_test_50/x.txt")

        cli_ops.cp("cli_ops_test_50", "copy_dir", base, recursive=True)
        assert iso.cat_file("/copy_dir/y.txt") == b"Y"

        cli_ops.rm("cli_ops_test_50", base, recursive=True)
        assert not iso.exists("/cli_ops_test_50")
    finally:
        if shared.exists("/cli_ops_test_50"):
            shared.rm("/cli_ops_test_50", recursive=True)


def test_grep_searches_non_latin_utf8_files(tmp_path):
    """Regression test for #58: grep must not skip UTF-8 non-Latin text as binary."""
    files = {
        "ru.txt": "Привет, мир\n",
        "zh.txt": "你好世界\n",
        "el.txt": "Καλημέρα κόσμε\n",
        "mixed.txt": "# Заметки\nTODO: проверить импорт модуля os\n",
    }
    for name, text in files.items():
        (tmp_path / name).write_text(text, encoding="utf-8")
    (tmp_path / "bin.dat").write_bytes(b"TODO\x00binary\x00data")

    base = UPath(tmp_path)
    for pattern, name in [
        ("мир", "ru.txt"),
        ("世界", "zh.txt"),
        ("κόσμε", "el.txt"),
        ("TODO", "mixed.txt"),
    ]:
        [result] = execute_cli(f"grep {pattern} {name}", base).data
        assert len(result.matches) == 1, f"expected match for {pattern} in {name}"
        assert result.error is None

    # Actual binary file with NUL bytes is still skipped
    [bin_result] = execute_cli("grep TODO bin.dat", base).data
    assert len(bin_result.matches) == 0


def test_cli_parser_long_flags_all_and_types(tmp_path):
    """Regression test for #59: long flags, ls --all, string values, tail -n 0."""
    g = tmp_path / "g"
    g.mkdir()
    (g / "a.txt").write_text("one TODO\ntwo\nthree\n")
    (g / "2024").write_text("TODO in 2024\n")
    (g / "true").write_text("x\n")
    (g / ".hidden").write_text("")
    base = UPath(tmp_path)

    # Long boolean flags before positional args must not swallow the next arg
    results = execute_cli("grep --recursive TODO g", base).data
    matched_names = sorted(UPath(r.path).name for r in results if r.matches)
    assert matched_names == ["2024", "a.txt"]

    [ic_res] = execute_cli("grep --ignore-case todo g/a.txt", base).data
    assert len(ic_res.matches) == 1

    # ls --all works before or after path
    assert ".hidden" in [e.name for e in execute_cli("ls --all g", base).data]
    assert ".hidden" in [e.name for e in execute_cli("ls g --all", base).data]

    # du --summarize before path measures that path
    du_res = execute_cli("du --summarize g", base).data
    assert [UPath(e.path).name for e in du_res] == ["g"]

    # Numeric/boolean-looking string option values stay strings
    found_num = execute_cli("find g -name 2024", base).data
    assert [UPath(f.path).name for f in found_num] == ["2024"]

    found_bool = execute_cli("find g -name true", base).data
    assert [UPath(f.path).name for f in found_bool] == ["true"]

    grep_inc = execute_cli("grep TODO g -r --include=2024", base).data
    assert [UPath(r.path).name for r in grep_inc] == ["2024"]

    # tail -n 0 returns empty string/bytes
    assert execute_cli("tail g/a.txt -n 0", base).data == ""
    assert execute_cli("head g/a.txt -n 0", base).data == ""
