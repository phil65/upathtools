"""Async local filesystem with ripgrep-rs optimizations."""

import asyncio
from asyncio import get_running_loop
import base64
from functools import partial
from inspect import iscoroutinefunction
import json
import os
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal, Required, overload

from fsspec.implementations.local import LocalFileSystem
from fsspec.utils import stringify_path

from upathtools.async_helpers import wrap, wrap_method
from upathtools.filesystems.base import BaseAsyncFileSystem, BaseUPath, GrepMatch
from upathtools.filesystems.base.file_objects import FileInfo, _AsyncThreadFile


if TYPE_CHECKING:
    from upathtools.async_upath import AsyncUPath


# Chunk size for async copies (shutil's default, which typeshed does not expose).
_COPY_BUFSIZE = 1024 * 1024 if os.name == "nt" else 256 * 1024


class LocalFileInfo(FileInfo, total=False):
    """Info dict for local filesystem paths."""

    size: int
    created: float
    islink: bool
    mode: int
    uid: int
    gid: int
    mtime: float
    ino: int
    nlink: int
    destination: Required[bool]


# Windows path normalization for fsspec compatibility
_IS_WINDOWS = os.name == "nt"


def _depth(path: str, root: str) -> int:
    """Number of path components of `path` below `root`."""
    return len(Path(path).relative_to(root).parts)


def _rg_data(value: dict[str, str], *, path: bool = False) -> str:
    """Text of a ripgrep JSON value: ``text``, or base64 ``bytes`` when not valid UTF-8.

    A path decodes like ``os.fsdecode`` (it round-trips to the file); text with
    replacement characters.
    """
    if "text" in value:
        return value["text"]
    raw = base64.b64decode(value["bytes"])
    return os.fsdecode(raw) if path else raw.decode(errors="replace")


def _normalize_path(path: str) -> str:
    """Normalize path separators to forward slashes (fsspec convention)."""
    return path.replace("\\", "/") if _IS_WINDOWS else path


class LocalPath(BaseUPath[LocalFileInfo]):
    """UPath implementation for local filesystem."""

    __slots__ = ()


class AsyncLocalFileSystem(BaseAsyncFileSystem[LocalPath, LocalFileInfo], LocalFileSystem):
    """Async implementation of LocalFileSystem.

    This filesystem provides both async and sync methods. The sync methods are not
    overridden and use LocalFileSystem's implementation.

    The async methods run the respective sync methods in a threadpool executor.
    It also provides open_async() method that supports asynchronous file operations,
    using `aiofile`_.

    Note that some async methods like _find may call these wrapped async methods
    many times, and might have high overhead.
    In that case, it might be faster to run the whole operation in a threadpool,
    which is available as `_*_async()` versions of the API.
    eg: _find_async()/_get_file_async, etc.

    .. aiofile:
        https://github.com/mosquito/aiofile
    """

    mirror_sync_methods = False
    upath_cls = LocalPath
    loop_bound = False  # in-process: works on any event loop

    @classmethod
    def _strip_protocol(cls, path: Any) -> str:
        # `protocol` is LocalFileSystem's: it has no `asynclocal`
        path = stringify_path(path)
        if isinstance(path, str):
            path = path.removeprefix("asynclocal://")
        return super()._strip_protocol(path)

    @overload
    def get_upath(self, path: str | None = None, *, as_async: Literal[True]) -> AsyncUPath: ...

    @overload
    def get_upath(
        self, path: str | None = None, *, as_async: Literal[False] = False
    ) -> LocalPath: ...

    @overload
    def get_upath(
        self, path: str | None = None, *, as_async: bool = False
    ) -> LocalPath | AsyncUPath: ...

    def get_upath(
        self, path: str | None = None, *, as_async: bool = False
    ) -> LocalPath | AsyncUPath:
        """Get a LocalPath (protocol ``asynclocal``) bound to this filesystem.

        The base implementation builds ``<protocol>://<path>``, which fails here:
        ``protocol`` is LocalFileSystem's tuple ``("file", "local")``, while
        ``LocalPath`` is registered for ``asynclocal``.

        Args:
            path: The path to the file or directory (relative to the working
                directory). If None, the root path is returned.
            as_async: If True, return an AsyncUPath wrapper
        """
        from upathtools.async_upath import AsyncUPath as _AsyncUPath

        raw_path = path if path is not None else self.root_marker
        path_obj = LocalPath(self._strip_protocol(raw_path), protocol="asynclocal")
        path_obj._fs_cached = self
        if as_async:
            return _AsyncUPath._from_upath(path_obj)
        return path_obj

    _cat_file = wrap_method(LocalFileSystem.cat_file)
    _chmod = wrap_method(LocalFileSystem.chmod)
    _cp_file = wrap_method(LocalFileSystem.cp_file)
    _created = wrap_method(LocalFileSystem.created)
    _find_async = wrap_method(LocalFileSystem.find)
    _get_file_async = wrap_method(LocalFileSystem.get_file)
    _islink = wrap_method(LocalFileSystem.islink)
    _lexists = wrap_method(LocalFileSystem.lexists)
    _link = wrap_method(LocalFileSystem.link)
    _makedirs = wrap_method(LocalFileSystem.makedirs)
    _mkdir = wrap_method(LocalFileSystem.mkdir)
    _modified = wrap_method(LocalFileSystem.modified)
    # `mv_file` was renamed to `mv` in fsspec==2024.5.0
    # https://github.com/fsspec/filesystem_spec/pull/1585
    _mv = wrap_method(LocalFileSystem.mv)
    _mv_file = _mv  # type: ignore[assignment]
    _pipe_file = wrap_method(LocalFileSystem.pipe_file)
    _put_file = wrap_method(LocalFileSystem.put_file)
    _read_bytes = wrap_method(LocalFileSystem.read_bytes)
    _read_text = wrap_method(LocalFileSystem.read_text)
    _rm = wrap_method(LocalFileSystem.rm)
    _rm_file = wrap_method(LocalFileSystem.rm_file)
    _rmdir = wrap_method(LocalFileSystem.rmdir)
    _touch = wrap_method(LocalFileSystem.touch)
    _symlink = wrap_method(LocalFileSystem.symlink)
    _write_bytes = wrap_method(LocalFileSystem.write_bytes)
    _write_text = wrap_method(LocalFileSystem.write_text)

    async def _info(self, path: str, **kwargs: Any) -> LocalFileInfo:
        """Get info for a single path."""
        loop = get_running_loop()
        return await loop.run_in_executor(None, partial(LocalFileSystem.info, self, path, **kwargs))  # type: ignore[return-value]

    async def _exists(self, path: str, **kwargs: Any) -> bool:
        try:
            await self._info(path, **kwargs)
        except OSError, ValueError:  # also a name that isn't possible, such as `*` on Windows
            return False
        return True

    @overload
    async def _ls(
        self,
        path: str,
        detail: Literal[True] = ...,
        **kwargs: Any,
    ) -> list[LocalFileInfo]: ...

    @overload
    async def _ls(self, path: str, detail: bool, **kwargs: Any) -> list[str]: ...

    async def _ls(
        self,
        path: str,
        detail: bool = True,
        **kwargs: Any,
    ) -> list[LocalFileInfo] | list[str]:
        """List directory contents."""
        loop = get_running_loop()
        return await loop.run_in_executor(  # type: ignore[return-value]
            None, partial(LocalFileSystem.ls, self, path, detail=detail, **kwargs)
        )

    async def _get_file(
        self,
        src: str,
        dst: Any,
        **kwargs: Any,
    ) -> None:
        if not iscoroutinefunction(getattr(dst, "write", None)):
            src = self._strip_protocol(src)
            return await self._get_file_async(src, dst)

        async with await self.open_async(src, "rb") as fsrc:
            while True:
                buf = await fsrc.read(length=_COPY_BUFSIZE)
                if not buf:
                    break
                await dst.write(buf)

    async def open_async(
        self,
        path: str,
        mode: str = "rb",
        **kwargs: Any,
    ) -> Any:
        import aiofile

        path = self._strip_protocol(path)
        if self.auto_mkdir and "w" in mode:
            await self._makedirs(self._parent(path), exist_ok=True)
        if "a" in mode:
            # aiofile writes at a position of its own, which only Linux ignores in append
            # mode: elsewhere it overwrites what others have appended meanwhile
            encoding = None if "b" in mode else kwargs.get("encoding", "utf-8")
            newline = None if "b" in mode else ""  # as aiofile: line ends stay as they are
            file = await asyncio.to_thread(open, path, mode, encoding=encoding, newline=newline)
            return _AsyncThreadFile(file, mode)
        return await aiofile.async_open(path, mode, **kwargs)

    # -------------------------------------------------------------------------
    # ripgrep-rs optimized methods (optional fast path when available)
    # -------------------------------------------------------------------------

    @overload
    async def _find(
        self,
        path: str,
        maxdepth: int | None = None,
        withdirs: bool = False,
        *,
        detail: Literal[False] = False,
        **kwargs: Any,
    ) -> list[str]: ...

    @overload
    async def _find(
        self,
        path: str,
        maxdepth: int | None = None,
        withdirs: bool = False,
        *,
        detail: Literal[True],
        **kwargs: Any,
    ) -> dict[str, LocalFileInfo]: ...

    async def _find(
        self,
        path: str,
        maxdepth: int | None = None,
        withdirs: bool = False,
        *,
        detail: bool = False,
        **kwargs: Any,
    ) -> list[str] | dict[str, LocalFileInfo]:
        """Find files recursively, walking the tree with ripgrep-rs.

        Same results as fsspec's `find` (hidden and git-ignored files included,
        `maxdepth`, `withdirs` with the root itself); pass `hidden=False` /
        `no_ignore=False` to skip those. `_glob` builds on this. Symlinks are
        listed as entries like fsspec's `ls` does (type "other", `islink`), linked
        directories are not descended into; `no_ignore=False` doesn't apply to them.
        """
        from ripgrep_rs import files_with_info

        if maxdepth is not None and maxdepth < 1:
            raise ValueError("maxdepth must be at least 1")
        stripped = self._strip_protocol(path)
        root = stripped if isinstance(stripped, str) else stripped[0]
        abs_path = str(Path(root).resolve())
        loop = get_running_loop()
        # ripgrep-rs runs in a thread pool since it releases the GIL
        rg_result = await loop.run_in_executor(
            None,
            partial(
                files_with_info,
                paths=[abs_path],
                hidden=kwargs.get("hidden", True),
                no_ignore=kwargs.get("no_ignore", True),
                include_dirs=True,  # the directories to look for symlinks in
                max_depth=maxdepth,
                absolute=True,
            ),
        )
        # ripgrep skips symlinks to files (and reports linked dirs as dirs): list each
        # symlink in the walked directories like fsspec does, without following it.
        walked = [
            p
            for p, info in rg_result.items()
            if info.type == "directory"
            and not info.islink
            and (maxdepth is None or _depth(p, abs_path) < maxdepth)
        ]
        links = await loop.run_in_executor(
            None,
            partial(self._symlinks_in, [abs_path, *walked], hidden=kwargs.get("hidden", True)),
        )
        out: dict[str, LocalFileInfo] = {}
        # The root itself is part of the result (posix glob compliance)
        if withdirs and root and await self._isdir(root):
            out[root] = await self._info(root)
        # Report paths under the given root, not its resolved form (symlinks)
        # Without the trailing slash of a filesystem root ("/", "C:/"): it belongs to the rest
        resolved_root = _normalize_path(abs_path).rstrip("/")

        def rename(p: str) -> str:
            name = _normalize_path(p)  # forward slashes (fsspec convention)
            if name.startswith(resolved_root):
                name = root.rstrip("/") + name[len(resolved_root) :].rstrip("/") or root
            return name

        for p, info in rg_result.items():
            if info.islink or (info.type == "directory" and not withdirs):
                continue
            name = rename(p)
            out[name] = LocalFileInfo(
                name=name,
                size=info.size,
                type="directory" if info.type == "directory" else "file",
                created=info.created,
                islink=info.islink,
                mode=info.mode,
                uid=info.uid,
                gid=info.gid,
                mtime=info.mtime,
                ino=info.ino,
                nlink=info.nlink,
                destination=False,  # Not a symlink destination
            )
        for p, link_info in links.items():
            name = rename(p)
            out[name] = {**link_info, "name": name}
        if not out and await self._isfile(root):
            out[root] = await self._info(root)
        names = sorted(out)
        if detail:
            return {name: out[name] for name in names}
        return names

    def _symlinks_in(self, directories: list[str], *, hidden: bool) -> dict[str, LocalFileInfo]:
        """Info (as fsspec gives it) for each symlink directly in the given directories."""
        links: dict[str, LocalFileInfo] = {}
        for directory in directories:
            try:
                with os.scandir(directory) as entries:
                    for entry in entries:
                        if entry.is_symlink() and (hidden or not entry.name.startswith(".")):
                            links[entry.path] = LocalFileSystem.info(self, entry)  # type: ignore[assignment]
            except OSError:  # unreadable, or gone meanwhile: ripgrep skips those too
                continue
        return links

    async def _grep(
        self,
        path: str,
        pattern: str,
        *,
        max_count: int | None = None,
        case_sensitive: bool | None = None,
        hidden: bool = False,
        no_ignore: bool = False,
        globs: list[str] | None = None,
        context_before: int | None = None,
        context_after: int | None = None,
        multiline: bool = False,
    ) -> list[GrepMatch]:
        """Search for pattern in files using ripgrep-rs.

        This provides a fast grep implementation using ripgrep's algorithms
        via the ripgrep-rs Python bindings.

        Args:
            path: Directory to search in.
            pattern: Regex pattern to search for.
            max_count: Maximum total number of matches to return.
            case_sensitive: Force case sensitivity (None = smart case).
            hidden: Search hidden files/directories.
            no_ignore: Don't respect .gitignore rules.
            globs: File patterns to include/exclude (e.g., ``['*.py', '!*_test.py']``).
            context_before: Lines of context before match.
            context_after: Lines of context after match.
            multiline: Enable multiline matching.

        Returns:
            List of GrepMatch objects with file, line number, and matched text.
        """
        from ripgrep_rs import search as rg_search

        abs_path = str(Path(self._strip_protocol(path)).resolve())

        # Build kwargs for ripgrep
        rg_kwargs: dict[str, Any] = {
            "patterns": [pattern],
            "paths": [abs_path],
            "hidden": hidden,
            "no_ignore": no_ignore,
            "json": True,  # Get structured output
        }
        if max_count is not None:
            # ripgrep's max_count is per file: it bounds each file, the total is cut below
            rg_kwargs["max_count"] = max_count
        if case_sensitive is not None:
            rg_kwargs["case_sensitive"] = case_sensitive
        if globs:
            rg_kwargs["globs"] = globs
        if context_before is not None:
            rg_kwargs["before_context"] = context_before
        if context_after is not None:
            rg_kwargs["after_context"] = context_after
        if multiline:
            rg_kwargs["multiline"] = True

        # Run ripgrep in thread pool (ripgrep-rs releases the GIL)
        raw_results = await wrap(rg_search)(**rg_kwargs)
        # Parse JSON Lines output into GrepMatch objects
        matches: list[GrepMatch] = []
        for file_result in raw_results:
            for line in file_result.strip().split("\n"):
                if not line:
                    continue
                try:
                    obj = json.loads(line)
                    if obj.get("type") == "match":
                        data = obj["data"]
                        # Normalize path to forward slashes (fsspec convention)
                        match_path = _normalize_path(_rg_data(data["path"], path=True))
                        matches.append(
                            GrepMatch(
                                path=match_path,
                                line_number=data["line_number"],
                                text=_rg_data(data["lines"]).rstrip("\n"),
                                submatches=[
                                    (sm["start"], sm["end"]) for sm in data.get("submatches", [])
                                ],
                                absolute_offset=data.get("absolute_offset", 0),
                            )
                        )
                except json.JSONDecodeError, KeyError:
                    continue

        return matches if max_count is None else matches[:max_count]


def register_async_local_fs() -> bool:
    """Register AsyncLocalFileSystem in fsspec registry, replacing morefs.

    This registers our optimized AsyncLocalFileSystem (with ripgrep-rs support)
    as the handler for the 'asynclocal' protocol, overriding the default morefs
    implementation.

    Returns:
        True if registration succeeded, False if upath is not available.
    """
    import fsspec
    from fsspec.implementations.local import make_path_posix
    from fsspec.utils import stringify_path
    from upath._flavour_sources import AbstractFileSystemFlavour
    from upath.registry import register_implementation

    # Register in fsspec registry (clobber=True to override morefs)
    fsspec.register_implementation(
        "asynclocal",
        "upathtools.filesystems.async_local_fs.AsyncLocalFileSystem",
        clobber=True,
    )

    class AsyncLocalFileSystemFlavour(AbstractFileSystemFlavour):
        __orig_class__ = "upathtools.filesystems.async_local.AsyncLocalFileSystem"
        protocol = ()
        root_marker = "/"
        sep = "/"
        local_file = True

        @classmethod
        def _strip_protocol(cls, path):  # type: ignore[override]
            path = stringify_path(path)
            if path.startswith("file://"):
                path = path[7:]
            elif path.startswith("file:"):
                path = path[5:]
            elif path.startswith("local://"):
                path = path[8:]
            elif path.startswith("local:"):
                path = path[6:]

            path = str(make_path_posix(path))
            if os.sep != "/":
                if path[1:2] == ":":
                    drive, path = path[:2], path[2:]
                elif path[:2] == "//":
                    if (index1 := path.find("/", 2)) == -1 or (
                        index2 := path.find("/", index1 + 1)
                    ) == -1:
                        drive, path = path, ""
                    else:
                        drive, path = path[:index2], path[index2:]
                else:
                    drive = ""

                return drive + (path.rstrip("/") or cls.root_marker)

            return path.rstrip("/") or cls.root_marker

        @classmethod
        def _parent(cls, path):  # type: ignore[override]
            path = cls._strip_protocol(path)
            if os.sep == "/":
                return path.rsplit("/", 1)[0] or "/"
            path_ = path.rsplit("/", 1)[0]
            if len(path_) <= 3 and path_[1:2] == ":":  # noqa: PLR2004
                return path_[0] + ":/"
            return path_

    register_implementation("asynclocal", LocalPath, clobber=True)
    return True


# Keep old name for backwards compatibility
register_flavour = register_async_local_fs


if __name__ == "__main__":

    async def main():
        fs = AsyncLocalFileSystem()
        await fs._mkdir("test")
        ls = await fs._ls("")
        print(ls)

    asyncio.run(main())
