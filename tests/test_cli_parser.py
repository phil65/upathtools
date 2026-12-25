"""Tests for the CLI-style command interface."""

import os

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


@pytest.mark.parametrize("kind", ["path", "file-url", "wrapped", "union"])
@pytest.mark.parametrize("target", ["proj", "proj/link"])
def test_rm_removes_links_not_their_targets(tmp_path, kind, target):
    """Like `rm -r`: a link to a directory is removed itself, what it points to stays."""
    from upathtools import cli_ops
    from upathtools.filesystems import AsyncLocalFileSystem, UnionFileSystem
    from upathtools.filesystems.base import WrapperFileSystem

    (tmp_path / "shared").mkdir()
    (tmp_path / "shared/keep.txt").write_text("keep")
    (tmp_path / "proj/sub").mkdir(parents=True)
    (tmp_path / "proj/sub/file.txt").write_text("x")
    try:
        for link, points_to in [
            ("proj/link", "shared"),
            ("proj/sub/link", "shared"),
            ("proj/sub/file_link", "shared/keep.txt"),
            ("proj/broken", "missing"),
        ]:
            (tmp_path / link).symlink_to(tmp_path / points_to)
    except OSError:
        pytest.skip("symlinks need a privilege on Windows")
    match kind:
        case "path":
            base = UPath(tmp_path)
        case "file-url":
            base = UPath(tmp_path.as_uri())
        case "union":
            fs = UnionFileSystem({"m": tmp_path.as_posix()}, asynchronous=False)
            base = fs.get_upath("m")
        case _:
            fs = WrapperFileSystem(AsyncLocalFileSystem(), asynchronous=False)
            base = fs.get_upath(tmp_path.as_posix())

    cli_ops.rm(target, base, recursive=True)

    assert not os.path.lexists(tmp_path / target)
    assert (tmp_path / "shared/keep.txt").read_text() == "keep"
    assert (tmp_path / "proj").exists() == (target != "proj")
    if target == "proj/link":  # a link is no directory: also without recursive
        cli_ops.rm("proj/sub/link", base)
        assert not os.path.lexists(tmp_path / "proj/sub/link")
        assert (tmp_path / "shared/keep.txt").read_text() == "keep"


@pytest.mark.parametrize("kind", ["path", "local", "wrapped"])
@pytest.mark.parametrize("recursive", [False, True])
def test_rm_of_links_with_a_dot_and_of_broken_links(tmp_path, kind, recursive):
    from upathtools import cli_ops
    from upathtools.filesystems import AsyncLocalFileSystem
    from upathtools.filesystems.base import WrapperFileSystem

    (tmp_path / "shared/deep").mkdir(parents=True)
    (tmp_path / "shared/deep/keep.txt").write_text("keep")
    (tmp_path / "w").mkdir()
    try:
        (tmp_path / "w/link").symlink_to(tmp_path / "shared")
        (tmp_path / "w/broken").symlink_to(tmp_path / "missing")
    except OSError:
        pytest.skip("symlinks need a privilege on Windows")
    match kind:
        case "path":
            base = UPath(tmp_path / "w")
        case "local":
            base = AsyncLocalFileSystem().get_upath((tmp_path / "w").as_posix())
        case _:
            fs = WrapperFileSystem(AsyncLocalFileSystem(), asynchronous=False)
            base = fs.get_upath((tmp_path / "w").as_posix())
    for path in ("link/.", "link/./", "link/..", "..", "link/deep/.."):
        with pytest.raises(OSError, match="Refusing"):
            cli_ops.rm(path, base, recursive=recursive, force=True)
    assert (tmp_path / "shared/deep/keep.txt").exists()
    if kind == "wrapped":  # its info() has no broken links
        return
    cli_ops.rm("broken", base, recursive=recursive)
    assert [path.name for path in (tmp_path / "w").iterdir()] == ["link"]
    with pytest.raises(FileNotFoundError):
        cli_ops.rm("broken", base, recursive=recursive)


def test_rm_directory_needs_recursive(tmp_path):
    from upathtools import cli_ops

    (tmp_path / "d").mkdir()
    (tmp_path / "d/f.txt").touch()
    with pytest.raises(IsADirectoryError):
        cli_ops.rm("d", UPath(tmp_path))
    with pytest.raises(FileNotFoundError):
        cli_ops.rm("missing", UPath(tmp_path), recursive=True)
    cli_ops.rm("missing", UPath(tmp_path), recursive=True, force=True)
    cli_ops.rm("d/f.txt", UPath(tmp_path))
    cli_ops.rm("d", UPath(tmp_path), recursive=True)
    assert not list(tmp_path.iterdir())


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

    # as in GNU: all but the last lines, and the last lines
    assert execute_cli("head -n -1 g/a.txt", base).data == "one TODO\ntwo"
    assert execute_cli("tail -n -1 g/a.txt", base).data == "three"


@pytest.fixture
def aliases(tmp_path) -> UPath:
    """Root of a union with two mounts of the same files: `s` is the folder `m/a`."""
    from upathtools.filesystems import UnionFileSystem

    (tmp_path / "a/sub").mkdir(parents=True)
    (tmp_path / "a/x").write_text("X")
    (tmp_path / "a/sub/y").write_text("Y")
    mounts = {"m": tmp_path.as_posix(), "s": (tmp_path / "a").as_posix()}
    return UnionFileSystem(mounts, asynchronous=False).get_upath("/")


@pytest.mark.parametrize(("source", "target"), [("m/a", "s"), ("m/a", "m/a"), ("m/a/x", "s/x")])
def test_mv_onto_itself_keeps_the_files(aliases, tmp_path, source: str, target: str):
    from upathtools import cli_ops

    cli_ops.mv(source, target, aliases, force=True)
    assert (tmp_path / "a/x").read_text() == "X"
    assert (tmp_path / "a/sub/y").read_text() == "Y"


@pytest.mark.parametrize("target", ["m/a/new", "s/new", "s/sub"])
def test_cp_and_mv_into_itself_raise(aliases, tmp_path, target: str):
    from upathtools import cli_ops

    with pytest.raises(OSError, match="into itself"):
        cli_ops.mv("m/a", target, aliases, force=True)
    with pytest.raises(OSError, match="into itself"):
        cli_ops.cp("m/a", target, aliases, recursive=True, force=True)
    assert sorted(p.name for p in (tmp_path / "a").rglob("*")) == ["sub", "x", "y"]


def test_mv_link_into_the_folder_it_points_to(tmp_path):
    from upathtools import cli_ops

    (tmp_path / "folder").mkdir()
    (tmp_path / "folder/x").write_text("X")
    try:
        (tmp_path / "link").symlink_to(tmp_path / "folder", target_is_directory=True)
    except OSError:
        pytest.skip("symlinks need a privilege on Windows")
    cli_ops.mv("link", "folder/link", UPath(tmp_path))
    assert (tmp_path / "folder/link").is_symlink()
    assert (tmp_path / "folder/x").read_text() == "X"


def test_mv_to_another_filesystem_keeps_what_links_point_to(tmp_path):
    from upathtools import cli_ops
    from upathtools.filesystems import IsolatedMemoryFileSystem, UnionFileSystem

    (tmp_path / "shared").mkdir()
    (tmp_path / "shared/keep.txt").write_text("keep")
    (tmp_path / "proj").mkdir()
    try:
        (tmp_path / "proj/link").symlink_to(tmp_path / "shared")
    except OSError:
        pytest.skip("symlinks need a privilege on Windows")
    memory = IsolatedMemoryFileSystem()
    fs = UnionFileSystem({"m": tmp_path.as_posix(), "n": memory}, asynchronous=False)
    cli_ops.mv("m/proj", "n/proj", fs.get_upath("/"))
    assert (tmp_path / "shared/keep.txt").read_text() == "keep"
    assert not (tmp_path / "proj").exists()
    assert memory.cat_file("/proj/link/keep.txt") == b"keep"


@pytest.mark.parametrize("data", [b"a\nb\nc\n", b"a\nb\nc", b"a\n\n", b"\n", b""])
def test_head_and_tail_give_the_same_lines_as_bytes(tmp_path, data: bytes):
    from upathtools import cli_ops

    (tmp_path / "f").write_bytes(data)
    base = UPath(tmp_path)
    for n in (-2, -1, 0, 1, 2, 9):
        for command in (cli_ops.head, cli_ops.tail):
            text = command("f", base, n=n)
            assert command("f", base, n=n, as_bytes=True) == text.encode()
