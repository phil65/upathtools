"""Recursive copies must create destination directories before writing their files."""

import asyncio
from pathlib import Path
from unittest.mock import AsyncMock

import pytest

from upathtools import upath_to_fs
from upathtools.filesystems import AsyncLocalFileSystem, IsolatedMemoryFileSystem, UnionFileSystem


async def test_recursive_copy_waits_for_directories(tmp_path: Path) -> None:
    class SlowDirectories(AsyncLocalFileSystem):
        async def _cp_file(self, path1, path2, **kwargs):
            # Give files in the same batch a chance to run before their directory exists.
            if Path(path1).is_dir():
                await asyncio.sleep(0)
            assert Path(path2).parent.is_dir()
            await super()._cp_file(path1, path2, **kwargs)

    src, dst = tmp_path / "src", tmp_path / "dst"
    (src / "sub/empty").mkdir(parents=True)
    (src / "sub/file").write_bytes(b"data")
    await SlowDirectories()._copy(src.as_posix(), dst.as_posix(), recursive=True, batch_size=8)
    assert (dst / "sub/file").read_bytes() == b"data"
    assert (dst / "sub/empty").is_dir()


async def test_recursive_copy_virtual_directories(tmp_path: Path) -> None:
    class FilesOnly(AsyncLocalFileSystem):
        async def _cp_file(self, path1, path2, **kwargs):
            if Path(path1).is_dir():
                raise FileNotFoundError(path1)
            await super()._cp_file(path1, path2, **kwargs)

    fs = FilesOnly(auto_mkdir=True)
    src, dst = tmp_path / "src", tmp_path / "dst"
    src.mkdir()
    with pytest.raises(FileNotFoundError):  # No child will create the empty folder.
        await fs._copy(src.as_posix(), dst.as_posix(), recursive=True)
    (src / "file").touch()
    with pytest.raises(FileNotFoundError):
        await fs._copy(src.as_posix(), dst.as_posix(), recursive=True, on_error="raise")
    await fs._copy(src.as_posix(), dst.as_posix(), recursive=True)
    assert (dst / "file").is_file()


def test_recursive_union_copy_with_maxdepth(tmp_path: Path) -> None:
    (tmp_path / "src/sub/deep").mkdir(parents=True)
    (tmp_path / "src/sub/file").write_bytes(b"copy me")
    (tmp_path / "src/sub/deep/file").write_bytes(b"too deep")
    fs = UnionFileSystem({"m": upath_to_fs(tmp_path)})
    fs.copy("m/src", "m/dst", recursive=True, maxdepth=2)
    assert (tmp_path / "dst/sub/file").read_bytes() == b"copy me"
    assert not (tmp_path / "dst/sub/deep/file").exists()


async def test_recursive_copy_with_maxdepth_skips_virtual_directories_at_the_limit() -> None:
    source, target = IsolatedMemoryFileSystem(), IsolatedMemoryFileSystem()
    source.pipe({"/src/file": b"copy me", "/src/sub/file": b"too deep"})
    fs = UnionFileSystem({"a": source, "b": target})
    await fs._copy("a/src", "b/dst", recursive=True, maxdepth=1)
    assert target.find("/") == ["/dst/file"]


async def test_recursive_copy_missing_destination_parent(tmp_path: Path) -> None:
    (tmp_path / "file").touch()
    fs = upath_to_fs(tmp_path)
    with pytest.raises(FileNotFoundError):
        await fs._copy("file", "missing/file", recursive=True)
    await fs._copy("file", "missing/file", recursive=True, on_error="ignore")


async def test_recursive_copy_vanished_source(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    fs = AsyncLocalFileSystem(skip_instance_cache=True)
    src, dst = (tmp_path / "file").as_posix(), (tmp_path / "copy").as_posix()
    # The source existed during expansion, but is gone when copied.
    monkeypatch.setattr(fs, "_expand_path", AsyncMock(return_value=[src]))
    await fs._copy(src, dst, recursive=True)
    with pytest.raises(FileNotFoundError):
        await fs._copy(src, dst, recursive=True, on_error="raise")
