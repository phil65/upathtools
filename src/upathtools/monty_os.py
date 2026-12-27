"""Adapter bridging fsspec filesystems to Pydantic Monty's AbstractOS interface.

This module provides `FsspecOS`, an implementation of Monty's `AbstractOS` that
delegates all filesystem operations to an fsspec filesystem.

This allows running sandboxed Monty Python code against any filesystem that
upathtools supports (E2B, Modal, Beam, MCP, SQLite, memory, etc.).

Example::

    from pydantic_monty import Monty
    from upathtools.monty_os import FsspecOS
    from upathtools.filesystems.isolated_memory_fs import IsolatedMemoryFileSystem

    fs = IsolatedMemoryFileSystem()
    fs.pipe_file("/hello.txt", b"world")

    code = "from pathlib import Path; Path('/hello.txt').read_text()"
    with Monty() as pool, pool.checkout() as session:
        result = session.feed_run(code, os=FsspecOS(fs))
    assert result == "world"
"""

import errno
import inspect
import os
from pathlib import PurePosixPath
import posixpath
from typing import TYPE_CHECKING, Any

from upathtools.async_helpers import sync


if TYPE_CHECKING:
    from collections.abc import Callable, Coroutine

    from fsspec import AbstractFileSystem
    from fsspec.asyn import AsyncFileSystem

    from upathtools.filesystems.base import BaseAsyncFileSystem


def _is_dir_fs(fs: AbstractFileSystem | None) -> bool:
    """Whether `fs` is a DirFileSystem, or passes its paths on to one (wrapper, cache, overlay)."""
    from fsspec.implementations.dirfs import DirFileSystem

    if fs is None or isinstance(fs, DirFileSystem):
        return fs is not None
    inner = getattr(fs, "sync_fs", None) or getattr(fs, "fs", None)
    return any(map(_is_dir_fs, [inner, *getattr(fs, "layers", ())]))


class FsspecOS:
    """Monty AbstractOS implementation backed by an fsspec BaseAsyncFileSystem.

    Bridges Monty's synchronous filesystem interface to an async fsspec filesystem
    by running async operations through the filesystem's event loop.

    Subclass and override `getenv` / `get_environ` for dynamic environment
    variable behavior beyond a static dict.

    Args:
        fs: The filesystem to delegate operations to (a sync one is wrapped).
        environ: Optional dict of environment variables accessible to Monty code.
        root_dir: Base directory for resolving relative paths. Default is '/'.
    """

    def __init__(
        self,
        fs: BaseAsyncFileSystem | AbstractFileSystem,  # type: ignore[type-arg]
        environ: dict[str, str] | None = None,
        root_dir: str | PurePosixPath = "/",
    ) -> None:
        from upathtools.async_ops import to_async_fs

        # Sync filesystems (memory, zip, ...) get a wrapper running on fsspec's IO loop
        self._fs: AsyncFileSystem = to_async_fs(fs, asynchronous=False)
        self._environ = environ or {}
        self._root_dir = PurePosixPath(root_dir)
        self._is_rooted = _is_dir_fs(self._fs)

    def _sync[T](self, func: Callable[..., Coroutine[Any, Any, T]], *args: Any, **kwargs: Any) -> T:
        """Run an async method synchronously using the filesystem's event loop."""
        import fsspec.asyn

        loop = self._fs.loop or fsspec.asyn.get_loop()
        return sync(loop, func, *args, **kwargs)

    def _to_str(self, path: PurePosixPath) -> str:
        """Convert a PurePosixPath to a string path for fsspec, resolving relative paths."""
        absolute = self.path_absolute(path)
        # A DirFileSystem puts its root and a "/" before the path: with another one, the path
        # names a different file wherever "//" isn't the same as "/" (memory, object stores)
        return absolute.lstrip("/") if self._is_rooted else absolute

    # --- Dispatch ---

    def __call__(
        self,
        function_name: str | None = None,
        args: tuple[Any, ...] = (),
        kwargs: dict[str, Any] | None = None,
        *,
        name: str | None = None,
        is_async: bool = False,
        **_future_kwargs: Any,
    ) -> object:
        """Dispatch a filesystem operation to the appropriate method.

        This is called by Monty when Monty code invokes Path methods or os functions.
        pydantic-monty >= 1.0 calls it with keyword arguments (`name=`, `args=`,
        `kwargs=`, `is_async=`); then an operation this adapter doesn't cover returns
        `pydantic_monty.NOT_HANDLED` (Monty raises its default error). Called
        positionally (`handler("Path.exists", (path,))`), it raises
        `NotImplementedError` for those instead.
        """
        if name is None:
            if function_name is None:
                msg = "FsspecOS() needs the name of the OS function"
                raise TypeError(msg)
            return self.dispatch(function_name, args, kwargs)
        if not self.handles(name):
            from pydantic_monty import NOT_HANDLED

            return NOT_HANDLED
        return self.dispatch(name, args, kwargs)

    _HANDLED: frozenset[str] = frozenset({
        "Path.exists",
        "Path.is_file",
        "Path.is_dir",
        "Path.is_symlink",
        "Path.read_text",
        "Path.read_bytes",
        "Path.write_text",
        "Path.write_bytes",
        "Path.mkdir",
        "Path.unlink",
        "Path.rmdir",
        "Path.iterdir",
        "Path.stat",
        "Path.rename",
        "Path.resolve",
        "Path.absolute",
        "os.getenv",
        "os.environ",
    })

    def handles(self, function_name: str) -> bool:
        """Whether `dispatch` covers this OS function."""
        return function_name in self._HANDLED

    def dispatch(  # noqa: PLR0911
        self,
        function_name: str,
        args: tuple[Any, ...],
        kwargs: dict[str, Any] | None = None,
    ) -> object:
        """Run one OS function (`"Path.read_text"`, `"os.getenv"`, ...) on the filesystem.

        Raises:
            NotImplementedError: The function is not covered by this adapter.
        """
        kwargs = kwargs or {}
        match function_name:
            case "Path.exists":
                return self.path_exists(*args)
            case "Path.is_file":
                return self.path_is_file(*args)
            case "Path.is_dir":
                return self.path_is_dir(*args)
            case "Path.is_symlink":
                return self.path_is_symlink(*args)
            case "Path.read_text":
                return self.path_read_text(*args)
            case "Path.read_bytes":
                return self.path_read_bytes(*args)
            case "Path.write_text":
                return self.path_write_text(*args)
            case "Path.write_bytes":
                return self.path_write_bytes(*args)
            case "Path.mkdir":
                parents = bool(kwargs.get("parents", False))
                exist_ok = bool(kwargs.get("exist_ok", False))
                path: PurePosixPath = args[0]
                self.path_mkdir(path, parents=parents, exist_ok=exist_ok)
                return None
            case "Path.unlink":
                self.path_unlink(*args)
                return None
            case "Path.rmdir":
                self.path_rmdir(*args)
                return None
            case "Path.iterdir":
                return self.path_iterdir(*args)
            case "Path.stat":
                return self.path_stat(*args)
            case "Path.rename":
                self.path_rename(*args)
                return None
            case "Path.resolve":
                return self.path_resolve(*args)
            case "Path.absolute":
                return self.path_absolute(*args)
            case "os.getenv":
                return self.getenv(*args)
            case "os.environ":
                return self.get_environ()
            case _:
                msg = f"Unsupported OS function: {function_name}"
                raise NotImplementedError(msg)

    # --- Filesystem operations ---

    def path_exists(self, path: PurePosixPath) -> bool:
        return self._sync(self._fs._exists, self._to_str(path))

    def path_is_file(self, path: PurePosixPath) -> bool:
        return self._sync(self._fs._isfile, self._to_str(path))

    def path_is_dir(self, path: PurePosixPath) -> bool:
        return self._sync(self._fs._isdir, self._to_str(path))

    def path_is_symlink(self, path: PurePosixPath) -> bool:
        # fsspec filesystems don't support symlinks
        return False

    def path_read_text(self, path: PurePosixPath) -> str:
        data: bytes = self._sync(self._fs._cat_file, self._to_str(path))
        return data.decode("utf-8")

    def path_read_bytes(self, path: PurePosixPath) -> bytes:
        return self._sync(self._fs._cat_file, self._to_str(path))

    def path_write_text(self, path: PurePosixPath, data: str) -> int:
        encoded = data.encode("utf-8")
        self._sync(self._fs._pipe_file, self._to_str(path), encoded)
        return len(data)

    def path_write_bytes(self, path: PurePosixPath, data: bytes) -> int:
        self._sync(self._fs._pipe_file, self._to_str(path), data)
        return len(data)

    def path_mkdir(self, path: PurePosixPath, parents: bool, exist_ok: bool) -> None:
        str_path = self._to_str(path)
        if parents:
            self._sync(self._fs._makedirs, str_path, exist_ok)
        else:
            if exist_ok and self._sync(self._fs._isdir, str_path):
                return
            self._sync(self._fs._mkdir, str_path, False)

    def path_unlink(self, path: PurePosixPath) -> None:
        self._sync(self._fs._rm_file, self._to_str(path))

    def path_rmdir(self, path: PurePosixPath) -> None:
        if posixpath.normpath(self.path_absolute(path)) == "/":
            raise OSError(errno.EBUSY, os.strerror(errno.EBUSY), "/")
        str_path = self._to_str(path)
        rmdir_async = getattr(self._fs, "_rmdir", None)
        if inspect.iscoroutinefunction(rmdir_async):
            self._sync(rmdir_async, str_path)
        else:
            self._fs.rmdir(str_path)

    def path_iterdir(self, path: PurePosixPath) -> list[PurePosixPath]:
        entries: list[str] = self._sync(self._fs._ls, self._to_str(path), False)
        # As pathlib: below `path`, whatever form the filesystem's own names have
        return [PurePosixPath(path) / PurePosixPath(entry).name for entry in entries]

    def path_stat(self, path: PurePosixPath) -> object:
        from pydantic_monty import StatResult

        info: dict[str, Any] = self._sync(self._fs._info, self._to_str(path))
        file_type = info.get("type", "file")

        if file_type == "directory":
            mode = int(info.get("mode") or 0)
            mtime = float(info.get("mtime") or info.get("modified") or 0)
            return StatResult.dir_stat(mode=mode or 0o755, mtime=mtime or None)

        size = int(info.get("size") or 0)
        mode = int(info.get("mode") or 0)
        mtime = float(info.get("mtime") or info.get("modified") or 0)
        return StatResult.file_stat(size=size, mode=mode or 0o644, mtime=mtime or None)

    def path_rename(self, path: PurePosixPath, target: PurePosixPath) -> None:
        source, destination = (posixpath.normpath(self.path_absolute(p)) for p in (path, target))
        if source == destination:
            return
        if destination.startswith(source.rstrip("/") + "/"):
            # A copy into itself, and the removal of the source would take that along
            raise OSError(errno.EINVAL, os.strerror(errno.EINVAL), str(path), None, str(target))
        src = self._to_str(path)
        dst = self._to_str(target)
        mv_async = getattr(self._fs, "_mv", None)
        if inspect.iscoroutinefunction(mv_async):
            self._sync(mv_async, src, dst)
        elif self._fs.asynchronous:
            recursive = self._sync(self._fs._isdir, src)
            self._sync(self._fs._copy, src, dst, recursive=recursive)
            self._sync(self._fs._rm, src, recursive=recursive)
        else:
            self._fs.mv(src, dst)

    def path_resolve(self, path: PurePosixPath) -> str:
        return self.path_absolute(path)

    def path_absolute(self, path: PurePosixPath) -> str:
        p = PurePosixPath(path)
        if p.is_absolute():
            return str(p)
        return str(self._root_dir / p)

    # --- Environment variables ---

    def getenv(self, key: str, default: str | None = None) -> str | None:
        return self._environ.get(key, default)

    def get_environ(self) -> dict[str, str]:
        return dict(self._environ)

    def __repr__(self) -> str:
        return f"FsspecOS(fs={self._fs!r}, root_dir={self._root_dir!r})"
