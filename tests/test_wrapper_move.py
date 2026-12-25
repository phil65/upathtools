"""Recursive moves of WrapperFileSystem, for filesystems without a move of their own."""

from contextlib import nullcontext
from typing import Any

from fsspec.implementations.dirfs import DirFileSystem
from fsspec.implementations.local import LocalFileSystem
import pytest

from upathtools.filesystems import IsolatedMemoryFileSystem, UnionFileSystem
from upathtools.filesystems.base import WrapperFileSystem


@pytest.fixture
def union(tmp_path) -> UnionFileSystem:
    """Two memory filesystems, and a local one where directories must exist."""
    source = IsolatedMemoryFileSystem()
    source.pipe({"/a/x.txt": b"1", "/a/sub/y.txt": b"2"})
    disk = DirFileSystem(tmp_path.as_posix(), LocalFileSystem())
    return UnionFileSystem({"m": source, "n": IsolatedMemoryFileSystem(), "disk": disk})


SOURCE = ["m/a/sub/y.txt", "m/a/x.txt"]


@pytest.mark.parametrize(
    ("source", "target", "error"),
    [
        ("m/a", "disk/new", FileNotFoundError),  # the directory doesn't exist
        ("m/a/x.txt", "disk/new/x.txt", FileNotFoundError),
        ("m/a", "disk/partly", FileNotFoundError),  # one of its subdirectories doesn't
        ("m/a", "m/a/new", OSError),
        ("m/a", "m/a", None),
        ("m/a", "m", None),
    ],
)
@pytest.mark.parametrize("options", [{}, {"on_error": "ignore"}])
async def test_failed_recursive_move_keeps_the_source(
    union, tmp_path, source: str, target: str, error: type[OSError] | None, options: dict[str, Any]
) -> None:
    (tmp_path / "partly/a").mkdir(parents=True)
    fs = WrapperFileSystem(union, asynchronous=True)
    with pytest.raises(error) if error else nullcontext():
        await fs._mv(source, target, recursive=True, **options)
    assert sorted(await union._find("m")) == SOURCE


@pytest.mark.parametrize(
    ("source", "target", "moved"),
    [
        ("m/a", "n/b", ["n/b/sub/y.txt", "n/b/x.txt"]),
        ("m/a", "m/b", ["m/b/sub/y.txt", "m/b/x.txt"]),
        ("m/a", "n/b/", ["n/b/a/sub/y.txt", "n/b/a/x.txt"]),
        ("m/a", "n/there", ["n/there/a/sub/y.txt", "n/there/a/x.txt"]),
        ("m/a/", "n/there", ["n/there/sub/y.txt", "n/there/x.txt"]),
        ("m/a/*", "n/there", ["n/there/sub/y.txt", "n/there/x.txt"]),
        ("m/a", "disk/there", ["disk/there/a/sub/y.txt", "disk/there/a/x.txt"]),
    ],
)
async def test_recursive_move(union, tmp_path, source: str, target: str, moved: list[str]) -> None:
    (tmp_path / "there/a/sub").mkdir(parents=True)
    await union._makedirs("n/there")
    await WrapperFileSystem(union, asynchronous=True)._mv(source, target, recursive=True)
    found = [path for mount in ("m", "n", "disk") for path in await union._find(mount)]
    assert sorted(found) == moved
    assert sorted((await union._cat(moved)).values()) == [b"1", b"2"]


async def test_move_with_maxdepth_keeps_what_is_deeper(union) -> None:
    fs = WrapperFileSystem(union, asynchronous=True)
    await fs._mv("m/a", "n/b", recursive=True, maxdepth=1)
    assert await union._find("m") == ["m/a/sub/y.txt"]
    assert await union._cat_file("n/b/x.txt") == b"1"
