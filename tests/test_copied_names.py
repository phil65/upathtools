"""Copies stay in their target, whatever the names in the source are."""

import contextlib
import os
from typing import TYPE_CHECKING, Any
import zipfile

import fsspec
from fsspec.implementations.local import LocalFileSystem
import pytest
from upath import UPath

from upathtools import cli_ops, helpers, upath_to_fs
from upathtools.async_ops import to_async_fs
from upathtools.filesystems import (
    AsyncLocalFileSystem,
    FlatUnionFileSystem,
    IsolatedMemoryFileSystem,
    OverlayFileSystem,
    UnionFileSystem,
)
from upathtools.filesystems.base import WrapperFileSystem
from upathtools.filesystems.base.rooted import check_found_name
from upathtools.filesystems.delegating_fs import DelegatingFileSystem


if TYPE_CHECKING:
    from collections.abc import Callable
    from pathlib import Path

    from fsspec.spec import AbstractFileSystem


NAMES = ["../x", "sub/../../x", "sub/a/../../../../x", "a/../x", "..\\x", "sub\\..\\..\\x"]


def _wrapper(source: AbstractFileSystem) -> WrapperFileSystem:
    fs = WrapperFileSystem(LocalFileSystem(), asynchronous=False, skip_instance_cache=True)
    fs.mount("/z", fs=source)
    return fs


def _union(source: Any, root: Path) -> UnionFileSystem:
    return UnionFileSystem({"z": source, "l": upath_to_fs(root)})


type Copy = Callable[[AbstractFileSystem, UPath, Path, str], Any]
"""Copies the archive, given as a filesystem and as a path, to `out/to` in the local folder."""

SYNC: dict[str, Copy] = {
    "copy": lambda _, path, root, to: helpers.copy(path, to),
    "fsspec_copy": lambda _, path, root, to: helpers.fsspec_copy(path, to),
    "fsspec_copy-upath": lambda _, path, root, to: helpers.fsspec_copy(path, UPath(to)),
    "wrapper": lambda fs, _, root, to: _wrapper(fs).copy("/z", to, recursive=True),
    "wrapper-content": lambda fs, _, root, to: _wrapper(fs).copy("/z/", f"{to}/", recursive=True),
    "wrapper-pattern": lambda fs, _, root, to: _wrapper(fs).copy("/z/**", to, recursive=True),
    "wrapper-maxdepth": lambda fs, _, root, to: _wrapper(fs).copy(
        "/z", to, recursive=True, maxdepth=9
    ),
    "wrapper-list": lambda fs, _, root, to: _wrapper(fs).copy(["/z"], to, recursive=True),
    "wrapper-move": lambda fs, _, root, to: _wrapper(fs).mv("/z", to, recursive=True),
    "wrapper-get": lambda fs, _, root, to: _wrapper(fs).get("/z", to, recursive=True),
    "cached": lambda fs, _, root, to: _wrapper(
        fsspec.filesystem("simplecache", fs=fs, cache_storage=str(root / "cache"))
    ).copy("/z", to, recursive=True),
    "union": lambda fs, _, root, to: _union(fs, root).copy("z", "l/out/to", recursive=True),
    "union-move": lambda fs, _, root, to: _union(fs, root).mv("z", "l/out/to", recursive=True),
    "union-path": lambda _, path, root, to: _union(upath_to_fs(path), root).copy(
        "z", "l/out/to", recursive=True
    ),
    "union-url": lambda _, path, root, to: _union(
        f"zip://::file://{(root.parent / 'a.zip').as_posix()}", root
    ).copy("z", "l/out/to", recursive=True),
    "flatunion": lambda fs, _, root, to: FlatUnionFileSystem([
        upath_to_fs(root),
        UnionFileSystem({"z": fs}),
    ]).copy("z", "out/to", recursive=True),
    "delegating": lambda fs, _, root, to: DelegatingFileSystem(_union(fs, root)).copy(
        "z", "l/out/to", recursive=True
    ),
    "cli-move": lambda fs, _, root, to: cli_ops.mv(
        "z", "l/out/to/z", _union(fs, root).get_upath("/")
    ),
}


@pytest.fixture(params=NAMES)
def archive(request: pytest.FixtureRequest, tmp_path: Path) -> Path:
    path = tmp_path / "a.zip"
    with zipfile.ZipFile(path, "w") as file:
        file.writestr("ok.txt", "ok")
        file.writestr(request.param, "outside")
    (tmp_path / "work/out/to").mkdir(parents=True)
    return path


def _assert_nothing_outside(root: Path) -> None:
    outside = [path for path in root.rglob("*") if not path.is_relative_to(root / "out/to")]
    assert {path.name for path in outside if "cache" not in path.parts} <= {"out", "cache"}


@pytest.mark.parametrize("way", SYNC)
def test_sync(archive: Path, way: str) -> None:
    root = archive.parent / "work"
    source, path = fsspec.filesystem("zip", fo=str(archive)), UPath("zip://", fo=str(archive))
    with pytest.raises(ValueError, match="leads out"):
        SYNC[way](source, path, root, (root / "out/to").as_posix())
    _assert_nothing_outside(root)
    assert not [path for path in archive.parent.iterdir() if path.name not in ("a.zip", "work")]


async def test_async(archive: Path) -> None:
    root = archive.parent / "work"
    source, target = fsspec.filesystem("zip", fo=str(archive)), (root / "out/to").as_posix()
    mounted = WrapperFileSystem(AsyncLocalFileSystem())
    mounted.mount("/z", fs=source)
    for coro in (
        mounted._copy("/z", target, recursive=True),
        mounted._get("/z", target, recursive=True),
        _union(source, root)._copy("z", "l/out/to", recursive=True),
        _union(source, root)._mv("z", "l/out/to", recursive=True),
        to_async_fs(source)._get("", target, recursive=True),
        cli_ops.acp("z", "l/out/to/z", _union(source, root).get_upath("/"), recursive=True),
    ):
        try:
            await coro
        except ValueError as error:
            assert "leads out" in str(error) or "outside" in str(error)  # noqa: PT017
    _assert_nothing_outside(root)


def test_overlay(archive: Path) -> None:
    root = archive.parent / "work"
    source = UnionFileSystem({"z": fsspec.filesystem("zip", fo=str(archive))})
    with contextlib.suppress(ValueError):  # it lists only the last part of some names
        OverlayFileSystem([upath_to_fs(root), source]).copy("z", "out/to", recursive=True)
    _assert_nothing_outside(root)


def test_other_names_are_copied(tmp_path: Path) -> None:
    names = ["a..b", "[...slug]/x", "100%", ".hidden", "50%2", "sub/...", "%2e"]
    memory = IsolatedMemoryFileSystem()
    for name in names:
        memory.pipe_file(f"/src/{name}", b"")
    fs = UnionFileSystem({"m": memory, "n": IsolatedMemoryFileSystem()})
    fs.copy("m/src", "n/new", recursive=True)
    assert {path.removeprefix("n/new/") for path in fs.find("n")} == set(names)
    assert sorted(fs.expand_path("m/src", recursive=True)) == sorted([
        *(f"m/src/{name}" for name in names),
        "m/src",
        "m/src/[...slug]",
        "m/src/sub",
    ])
    # A path of the user's own is none that was found
    assert fs.expand_path("m/src/../src/a..b") == ["m/src/../src/a..b"]


def test_drives(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(os, "name", "nt")
    for name in ("C:/x", "/C:/x", "c:x", "C:\\x"):
        with pytest.raises(ValueError, match="leads out"):
            check_found_name(name)
    check_found_name("name:x")
    monkeypatch.setattr(os, "name", "posix")
    check_found_name("C:/x")
