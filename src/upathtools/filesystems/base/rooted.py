"""Filesystem confined to a directory of another filesystem."""

import asyncio
import os
from typing import Any, overload

from fsspec.implementations.asyn_wrapper import AsyncFileSystemWrapper
from fsspec.implementations.dirfs import DirFileSystem

from upathtools.filesystems.base.protocols import SupportsRmdir


def _escapes_root(path: str) -> bool:
    """Whether a relative path leads above its root at any point, via `..` components."""
    if os.name == "nt":
        path = path.replace("\\", "/")
    depth = 0
    for part in path.split("/"):
        if part == "..":
            depth -= 1
            if depth < 0:
                return True
        elif part not in ("", "."):
            depth += 1
    return False


class RootedFileSystem(DirFileSystem):
    """A `DirFileSystem` that refuses paths above its root on every filesystem.

    fsspec's own only does so directly over a `LocalFileSystem`, not when an async or
    other wrapper sits in between, nor over a remote filesystem that resolves `..`.
    Symlinks are followed, also ones that lead out of the root.
    """

    @overload
    def _join(self, path: str) -> str: ...

    @overload
    def _join(self, path: list[str]) -> list[str]: ...

    @overload
    def _join(self, path: dict[str, Any]) -> dict[str, Any]: ...

    def _join(self, path: str | list[str] | dict[str, Any]) -> str | list[str] | dict[str, Any]:
        # Lists and dicts come back here for each of their paths
        if isinstance(path, str) and self.path and _escapes_root(self._strip_protocol(path)):
            msg = f"path {path!r} escapes the {self.path!r} root of the filesystem"
            raise ValueError(msg)
        return super()._join(path)

    async def _rmdir(self, path: str, **kwargs: Any) -> None:
        if isinstance(self.fs, SupportsRmdir):
            await self.fs._rmdir(self._join(path), **kwargs)
        else:
            await asyncio.to_thread(self.rmdir, path)

    def open(self, path: str, *args: Any, **kwargs: Any) -> Any:
        # fsspec's async wrapper of a sync filesystem has no file objects of its own:
        # they drop what is written to them
        fs = self.fs.sync_fs if isinstance(self.fs, AsyncFileSystemWrapper) else self.fs
        return fs.open(self._join(path), *args, **kwargs)
