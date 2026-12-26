"""AsyncLocalFileSystem's ripgrep-backed _find/_glob follow fsspec semantics."""

import os
import subprocess
import sys
from typing import TYPE_CHECKING

import fsspec
import pytest

from upathtools import AsyncUPath
from upathtools.filesystems import AsyncLocalFileSystem, LocalPath


if TYPE_CHECKING:
    from pathlib import Path


@pytest.fixture
def tree(tmp_path: Path) -> str:
    """A git repo with nested, hidden and ignored files, and a dir named like a file."""
    for rel in [
        "a/one.txt",
        "a/b/two.txt",
        "a/b/c/three.txt",
        "x/y/b.txt",
        ".hid/h.txt",
        "ignored.txt",
        "top.txt",
        "d.txt/inner.txt",
    ]:
        p = tmp_path / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(rel)
    (tmp_path / ".gitignore").write_text("ignored.txt\n")
    # Without the GIT_* variables a commit hook sets (they point at the outer repo)
    env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}
    subprocess.run(["git", "init", "-q"], cwd=tmp_path, check=True, env=env)
    return tmp_path.as_posix()


def _rel(root: str, paths) -> list[str]:
    return sorted(p.removeprefix(root) for p in paths)


@pytest.mark.parametrize(
    ("pattern", "maxdepth"),
    [
        ("/*", None),
        ("/*.txt", None),
        ("/**/*.txt", None),
        ("/**/*.txt", 1),
        ("/**/*", 2),
        ("/*/y/b.txt", None),
        ("/a/*/two.txt", None),
        ("/a/**", None),
    ],
)
async def test_glob_matches_fsspec(tree: str, pattern: str, maxdepth: int | None) -> None:
    fs = AsyncLocalFileSystem()
    ref = fsspec.filesystem("file", skip_instance_cache=True)
    expected = _rel(tree, ref.glob(tree + pattern, maxdepth=maxdepth))
    got = await fs._glob(tree + pattern, maxdepth=maxdepth)
    assert _rel(tree, got) == expected
    detailed = await fs._glob(tree + pattern, maxdepth=maxdepth, detail=True)
    assert _rel(tree, detailed) == expected


@pytest.mark.parametrize("maxdepth", [None, 1, 2])
@pytest.mark.parametrize("withdirs", [False, True])
async def test_find_matches_fsspec(tree: str, maxdepth: int | None, withdirs: bool) -> None:
    fs = AsyncLocalFileSystem()
    ref = fsspec.filesystem("file", skip_instance_cache=True)
    expected = _rel(tree, ref.find(tree, maxdepth=maxdepth, withdirs=withdirs))
    assert _rel(tree, await fs._find(tree, maxdepth=maxdepth, withdirs=withdirs)) == expected
    detailed = await fs._find(tree, maxdepth=maxdepth, withdirs=withdirs, detail=True)
    assert _rel(tree, detailed) == expected
    assert all(info["type"] in {"file", "directory"} for info in detailed.values())


async def test_find_on_a_file(tree: str) -> None:
    fs = AsyncLocalFileSystem()
    assert await fs._find(tree + "/top.txt") == [tree + "/top.txt"]


async def test_find_can_still_skip_ignored(tree: str) -> None:
    fs = AsyncLocalFileSystem()
    found = _rel(tree, await fs._find(tree, hidden=False, no_ignore=False))
    assert "/ignored.txt" not in found
    assert "/.hid/h.txt" not in found
    assert "/top.txt" in found


@pytest.fixture
def link_tree(tmp_path: Path) -> str:
    """Links to a file, to a file outside, to a directory outside, a broken and a hidden one."""
    root, outside = tmp_path / "root", tmp_path / "outside"
    for rel in ["root/a.txt", "root/sub/b.txt", "outside/c.txt", "outside/deep/d.txt"]:
        p = tmp_path / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(rel)
    (root / "link_a.txt").symlink_to(root / "a.txt")
    (root / "sub" / "link_out.txt").symlink_to(outside / "c.txt")
    (root / "link_dir").symlink_to(outside, target_is_directory=True)
    (root / "broken").symlink_to(tmp_path / "nowhere")
    (root / ".hidden_link").symlink_to(root / "a.txt")
    return root.as_posix()


@pytest.mark.parametrize("maxdepth", [None, 1, 2])
@pytest.mark.parametrize("withdirs", [False, True])
async def test_find_lists_symlinks_like_fsspec(
    link_tree: str, maxdepth: int | None, withdirs: bool
) -> None:
    """Symlinks are entries (not followed), as in fsspec (ripgrep dropped them before)."""
    fs = AsyncLocalFileSystem()
    ref = fsspec.filesystem("file", skip_instance_cache=True)
    expected = ref.find(link_tree, maxdepth=maxdepth, withdirs=withdirs, detail=True)
    got = await fs._find(link_tree, maxdepth=maxdepth, withdirs=withdirs, detail=True)
    assert _rel(link_tree, got) == _rel(link_tree, expected)
    for name, info in expected.items():
        assert (got[name]["type"], got[name]["islink"]) == (info["type"], info["islink"]), name
    if maxdepth is None:
        assert link_tree + "/link_dir" in got
        assert not any(name.startswith(link_tree + "/link_dir/") for name in got)
    names = await fs._find(link_tree, maxdepth=maxdepth, withdirs=withdirs)
    assert _rel(link_tree, names) == _rel(link_tree, expected)


@pytest.mark.parametrize("pattern", ["/*", "/**", "/**/*.txt", "/sub/*"])
async def test_glob_lists_symlinks_like_fsspec(link_tree: str, pattern: str) -> None:
    fs = AsyncLocalFileSystem()
    ref = fsspec.filesystem("file", skip_instance_cache=True)
    expected = _rel(link_tree, ref.glob(link_tree + pattern))
    assert _rel(link_tree, await fs._glob(link_tree + pattern)) == expected


async def test_find_skips_hidden_symlinks_on_request(link_tree: str) -> None:
    fs = AsyncLocalFileSystem()
    found = _rel(link_tree, await fs._find(link_tree, hidden=False))
    assert "/.hidden_link" not in found
    assert "/link_a.txt" in found


async def test_grep_max_count_limits_the_total(tmp_path: Path) -> None:
    """max_count is the total number of matches (as for every other filesystem).

    ripgrep's own max_count is per file.
    """
    for name in ("a.txt", "b.txt", "c.txt"):
        (tmp_path / name).write_text("needle\nneedle\n")
    fs = AsyncLocalFileSystem()
    assert len(await fs._grep(tmp_path.as_posix(), "needle")) == 6  # noqa: PLR2004
    assert len(await fs._grep(tmp_path.as_posix(), "needle", max_count=1)) == 1
    assert len(await fs._grep(tmp_path.as_posix(), "needle", max_count=3)) == 3  # noqa: PLR2004


async def test_grep_reports_lines_that_are_not_utf8(tmp_path: Path) -> None:
    """Ripgrep's JSON gives such lines as base64 "bytes": they were dropped silently."""
    (tmp_path / "latin1.txt").write_bytes(b"caf\xe9 needle\nplain needle\n")
    fs = AsyncLocalFileSystem()
    matches = await fs._grep(tmp_path.as_posix(), "needle")
    assert [(m.line_number, m.text) for m in matches] == [(1, "caf� needle"), (2, "plain needle")]


@pytest.mark.skipif(sys.platform != "linux", reason="file names that are not UTF-8")
async def test_grep_reports_files_whose_names_are_not_utf8(tmp_path: Path) -> None:
    """The path round-trips (os.fsdecode), so the match can be opened."""
    from pathlib import Path

    (tmp_path / os.fsdecode(b"odd\xe9.txt")).write_bytes(b"needle\n")
    fs = AsyncLocalFileSystem()
    [match] = await fs._grep(tmp_path.as_posix(), "needle")
    assert Path(match.path).read_bytes() == b"needle\n"


def test_get_upath_and_cli(tmp_path):
    """get_upath() returns a LocalPath on this filesystem, so fs.cli() works too."""
    (tmp_path / "notes.txt").write_text("TODO: write docs\n")
    fs = AsyncLocalFileSystem()
    path = fs.get_upath(str(tmp_path))
    assert isinstance(path, LocalPath)
    assert path.fs is fs
    assert (path / "notes.txt").read_text() == "TODO: write docs\n"
    result = path.cli("grep TODO . -r")
    assert [m.line for r in result for m in r.matches] == ["TODO: write docs"]
    # The root is "/" on POSIX and the current drive (e.g. "D:") on Windows.
    # UPath drops the trailing slash of a Windows drive root ("D:/" -> "D:").
    assert fs.get_upath().path.rstrip("/") == fs._strip_protocol(fs.root_marker).rstrip("/")


@pytest.mark.skipif(sys.platform == "win32", reason="POSIX root")
@pytest.mark.parametrize("pattern", ["*", "et*", "etc/host*"])
async def test_glob_in_the_filesystem_root(tmp_path: Path, pattern: str) -> None:
    """The names below "/" keep their leading slash, also below a link to it."""
    ref = fsspec.filesystem("file")
    fs = AsyncLocalFileSystem()
    expected = sorted(ref.glob(f"/{pattern}"))
    assert expected
    assert sorted(await fs._glob(f"/{pattern}")) == expected
    link = tmp_path / "root"
    link.symlink_to("/")
    assert sorted(await fs._glob(f"{link}/{pattern}")) == [f"{link}{p}" for p in expected]


@pytest.mark.skipif(sys.platform == "win32", reason="POSIX root")
async def test_find_in_the_filesystem_root_matches_fsspec() -> None:
    expected = fsspec.filesystem("file").find("/", maxdepth=1, withdirs=True)
    assert await AsyncLocalFileSystem()._find("/", maxdepth=1, withdirs=True) == sorted(expected)


def test_path_objects_are_accepted(tmp_path: Path) -> None:
    (tmp_path / "f").write_text("x")
    fs = AsyncLocalFileSystem()
    path = fs.get_upath((tmp_path / "f").as_posix())
    assert fs.cat_file(path) == b"x"
    assert fs.exists(AsyncUPath(path))


async def test_open_async_appends_after_other_writers(tmp_path: Path) -> None:
    path = tmp_path / "log.txt"
    path.write_bytes("é\r\n".encode())
    fs = AsyncLocalFileSystem()
    async with (
        await fs.open_async(str(path), "ab") as first,
        await fs.open_async(str(path), "a") as second,
    ):
        for file, line in [(first, b"1\n"), (second, "ü\n"), (first, b"3\n")]:
            await file.write(line)
            await file.flush()
    assert path.read_bytes() == "é\r\n1\nü\n3\n".encode()
