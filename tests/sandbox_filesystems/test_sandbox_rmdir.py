"""Regression tests for #20: sandbox rmdir and AsyncUPath.armdir must not delete non-empty dirs."""

import errno
import json
import os
import pathlib
import shutil
import subprocess
import sys
from typing import Any

from fsspec.implementations.local import LocalFileSystem
import pytest
from vercel.sandbox._internal.service import _REMOVE_SCRIPT

from upathtools import AsyncUPath
from upathtools.filesystems import (
    FlatUnionFileSystem,
    IsolatedMemoryFileSystem,
    OverlayFileSystem,
    UnionFileSystem,
)
from upathtools.filesystems.base import WrapperFileSystem
from upathtools.filesystems.sandbox_filesystems import SRTFS, HopXFS, ModalFS, VercelFS


def _make_tree(base: pathlib.Path, name: str) -> pathlib.Path:
    d = base / name
    (d / "y").mkdir(parents=True)
    (d / "y" / "keep.txt").write_text("k")
    return d


@pytest.mark.skipif(sys.platform == "win32", reason="uses POSIX shell stub for srt")
async def test_srt_rmdir_refuses_non_empty_and_removes_empty(
    tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    stub = tmp_path / "srt"
    stub.write_text('#!/bin/sh\nexec sh -c "$4"\n')
    stub.chmod(0o755)
    monkeypatch.setenv("PATH", f"{tmp_path}:{os.environ['PATH']}")

    fs = SRTFS()
    non_empty = _make_tree(tmp_path, "srt_non_empty")
    with pytest.raises(OSError, match=r"(?i)not empty") as exc_info:
        await fs._rmdir(str(non_empty))
    assert exc_info.value.errno == errno.ENOTEMPTY
    assert (non_empty / "y" / "keep.txt").exists()

    # Also test AsyncUPath.armdir() over SRTFS (must not fall back to recursive sync rmdir)
    path = fs.get_upath(str(non_empty), as_async=True)
    with pytest.raises(OSError, match=r"(?i)not empty") as exc_info2:
        await path.armdir()
    assert exc_info2.value.errno == errno.ENOTEMPTY
    assert (non_empty / "y" / "keep.txt").exists()

    # File raises NotADirectoryError
    f = tmp_path / "file.txt"
    f.write_text("x")
    with pytest.raises(NotADirectoryError):
        await fs._rmdir(str(f))

    # Missing path raises FileNotFoundError
    with pytest.raises(FileNotFoundError):
        await fs._rmdir(str(tmp_path / "missing"))

    # Empty directory succeeds
    empty = tmp_path / "srt_empty"
    empty.mkdir()
    await fs._rmdir(str(empty))
    assert not empty.exists()


# On Windows, importing modal sets an event loop policy without subprocesses for all tests
@pytest.mark.skipif(sys.platform == "win32", reason="modal changes the event loop policy")
async def test_modal_rmdir_refuses_non_empty_and_removes_empty(tmp_path: pathlib.Path) -> None:
    from modal.sandbox._filesystem import _SandboxFilesystem

    class _Proc:
        def __init__(self, rc: int, err: str = "") -> None:
            self.rc = rc
            self.stderr = self
            self._err = err

        async def read(self) -> str:
            return self._err

        async def wait(self) -> int:
            return self.rc

    class _Container:
        async def exec(self, _tool: str, cmd: str) -> _Proc:
            args = json.loads(cmd)["Remove"]
            target = pathlib.Path(args["path"])
            if args["recursive"]:
                shutil.rmtree(target)
                return _Proc(0)
            try:
                target.rmdir() if target.is_dir() else target.unlink()
            except OSError:
                payload = json.dumps({
                    "error_kind": "DirectoryNotEmpty",
                    "message": "not empty",
                    "detail": "",
                })
                return _Proc(1, payload)
            else:
                return _Proc(0)

    sdk = _SandboxFilesystem.__new__(_SandboxFilesystem)
    sdk._container = _Container()  # type: ignore[assignment]

    class _Remove:
        async def aio(self, path: str, **kw: Any) -> None:
            await _SandboxFilesystem.remove(sdk, path, **kw)

    class _Stat:
        async def aio(self, path: str) -> pathlib.Path:
            return pathlib.Path(path)

    class _ModalSandbox:
        filesystem = type("F", (), {"remove": _Remove(), "stat": _Stat()})()

        def terminate(self) -> None:
            pass

    fs = ModalFS()
    fs._sandbox = _ModalSandbox()  # type: ignore[assignment]
    fs._session_started = True
    try:
        non_empty = _make_tree(tmp_path, "modal_non_empty")
        with pytest.raises(OSError, match=r"(?i)not empty") as exc_info:
            await fs._rmdir(str(non_empty))
        assert exc_info.value.errno == errno.ENOTEMPTY
        assert (non_empty / "y" / "keep.txt").exists()

        file = tmp_path / "modal_file.txt"
        file.write_text("x")
        with pytest.raises(NotADirectoryError):
            await fs._rmdir(str(file))
        assert file.exists()

        empty = tmp_path / "modal_empty"
        empty.mkdir()
        await fs._rmdir(str(empty))
        assert not empty.exists()
    finally:
        fs._sandbox = None


@pytest.mark.skipif(sys.platform == "win32", reason="runs Vercel POSIX shell _REMOVE_SCRIPT")
async def test_vercel_rmdir_refuses_non_empty_and_removes_empty(tmp_path: pathlib.Path) -> None:
    class _Entry:
        def __init__(self, p: pathlib.Path) -> None:
            self.path = str(p)

    class _VercelFiles:
        async def exists(self, p: str) -> bool:
            return pathlib.Path(p).exists()

        async def is_dir(self, p: str) -> bool:
            return pathlib.Path(p).is_dir()

        async def listdir(self, p: str) -> list[_Entry]:
            return [_Entry(child) for child in pathlib.Path(p).iterdir()]

        async def remove(self, p: str, recursive: bool = False) -> None:
            subprocess.run(
                ["sh", "-c", _REMOVE_SCRIPT, "sh", p, str(recursive).lower(), "false"],
                check=True,
            )

    fs = VercelFS()
    fs._sandbox = type("S", (), {"fs": _VercelFiles()})()  # type: ignore[assignment]
    fs._session_started = True
    try:
        non_empty = _make_tree(tmp_path, "vercel_non_empty")
        with pytest.raises(OSError, match=r"(?i)not empty") as exc_info:
            await fs._rmdir(str(non_empty))
        assert exc_info.value.errno == errno.ENOTEMPTY
        assert (non_empty / "y" / "keep.txt").exists()

        empty = tmp_path / "vercel_empty"
        empty.mkdir()
        await fs._rmdir(str(empty))
        assert not empty.exists()
    finally:
        fs._sandbox = None


async def test_hopx_rmdir_refuses_non_empty_and_removes_empty(tmp_path: pathlib.Path) -> None:
    class _HopXItem:
        def __init__(self, p: pathlib.Path) -> None:
            self.path = str(p)
            self.name = p.name

    class _HopXFiles:
        async def exists(self, p: str) -> bool:
            return pathlib.Path(p).exists()

        async def list(self, p: str) -> list[_HopXItem]:
            target = pathlib.Path(p)
            if not target.exists():
                raise FileNotFoundError(p)
            if not target.is_dir():
                raise NotADirectoryError(p)
            return [_HopXItem(child) for child in target.iterdir()]

        async def remove(self, p: str) -> None:
            # HopX SDK removes directories recursively
            target = pathlib.Path(p)
            if target.is_dir():
                shutil.rmtree(target)
            else:
                target.unlink()

    fs = HopXFS()
    fs._sandbox = type("S", (), {"files": _HopXFiles()})()  # type: ignore[assignment]
    fs._session_started = True
    try:
        non_empty = _make_tree(tmp_path, "hopx_non_empty")
        with pytest.raises(OSError, match=r"(?i)not empty") as exc_info:
            await fs._rmdir(str(non_empty))
        assert exc_info.value.errno == errno.ENOTEMPTY
        assert (non_empty / "y" / "keep.txt").exists()

        f = tmp_path / "hopx_file.txt"
        f.write_text("x")
        with pytest.raises(NotADirectoryError):
            await fs._rmdir(str(f))

        with pytest.raises(FileNotFoundError):
            await fs._rmdir(str(tmp_path / "hopx_missing"))

        empty = tmp_path / "hopx_empty"
        empty.mkdir()
        await fs._rmdir(str(empty))
        assert not empty.exists()
    finally:
        fs._sandbox = None


async def test_async_upath_armdir_refuses_non_empty_local_dir(tmp_path: pathlib.Path) -> None:
    """AsyncUPath.armdir must not fall back to recursive UPath.rmdir()."""
    non_empty = _make_tree(tmp_path, "local_non_empty")
    path = AsyncUPath(non_empty)
    with pytest.raises(OSError, match=r"(?i)not empty"):
        await path.armdir()
    assert (non_empty / "y" / "keep.txt").exists()


@pytest.mark.parametrize("kind", ["union", "overlay", "flat", "mount"])
@pytest.mark.parametrize("as_async", [True, False])
async def test_armdir_of_combined_filesystems(
    tmp_path: pathlib.Path, kind: str, as_async: bool
) -> None:
    (tmp_path / "empty").mkdir()
    _make_tree(tmp_path, "full")
    prefix = "m/" if kind == "union" else ""
    if kind == "union":
        fs = UnionFileSystem({"m": str(tmp_path)})
    elif kind == "overlay":
        fs = OverlayFileSystem([str(tmp_path)])
    elif kind == "flat":
        fs = FlatUnionFileSystem([str(tmp_path)])
    else:
        fs = WrapperFileSystem(IsolatedMemoryFileSystem())
        fs.mount("/m", fs=LocalFileSystem(), root=str(tmp_path))
        prefix, as_async = "/m/", True  # its paths have no `armdir` of their own
    with pytest.raises(OSError, match=r"(?i)not empty"):
        await fs.get_upath(f"{prefix}full", as_async=as_async).armdir()
    assert (tmp_path / "full/y/keep.txt").exists()
    await fs.get_upath(f"{prefix}empty", as_async=as_async).armdir()
    assert not (tmp_path / "empty").exists()
