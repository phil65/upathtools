"""Daytona async filesystem implementation for upathtools (daytona SDK 2.x)."""

import asyncio
import contextlib
from contextlib import contextmanager
import errno
import logging
from typing import TYPE_CHECKING, Any, Literal, Required, overload

from upathtools.async_helpers import sync_wrapper
from upathtools.filesystems.base import BaseAsyncFileSystem, BaseUPath, FileInfo, GrepMatch
from upathtools.filesystems.sandbox_filesystems._shell_search import (
    build_grep_script,
    parse_grep_output,
)


if TYPE_CHECKING:
    from collections.abc import Generator

    from daytona import AsyncDaytona
    from daytona.v2 import AsyncFileSystemService, AsyncSandbox, FileInfo as DaytonaFileInfo

    from upathtools.filesystems.base import CreationMode


logger = logging.getLogger(__name__)

MAX_LIST_DEPTH = 32
"""Deepest recursive listing the sandbox accepts (`fs.list(depth=...)`)."""

SANDBOX_START_TIMEOUT = 60.0
"""Seconds to wait for a sandbox this filesystem created to reach `started`."""


class DaytonaInfo(FileInfo, total=False):
    """Info dict for Daytona filesystem paths."""

    size: Required[int]
    mtime: Required[float]
    mode: Required[int]
    """Permission bits, e.g. `0o644`."""
    permissions: Required[str]
    """Symbolic file mode, e.g. `-rw-r--r--`."""
    owner: Required[str]
    group: Required[str]


class DaytonaPath(BaseUPath[DaytonaInfo]):
    """Daytona-specific UPath implementation."""

    __slots__ = ()


def _permission_bits(octal: str) -> int:
    """Permission bits from the sandbox's octal string (`"0644"`); 0 if unparsable."""
    try:
        return int(octal, 8)
    except ValueError:
        return 0


def _to_info(info: DaytonaFileInfo, parent: str | None = None) -> DaytonaInfo:
    """Convert a daytona `FileInfo` to an info dict (named by its absolute path)."""
    name = info.path or (f"{parent.rstrip('/')}/{info.name}" if parent else info.name)
    return DaytonaInfo(
        name=name.rstrip("/") or "/",
        size=info.size,
        type="directory" if info.is_dir else "file",
        mtime=info.modified_at.timestamp(),
        mode=_permission_bits(info.permissions),
        permissions=info.mode,
        owner=info.owner,
        group=info.group,
    )


_MESSAGE_ERRORS: tuple[tuple[tuple[str, ...], type[OSError], int], ...] = (
    (("no such file", "not found"), FileNotFoundError, errno.ENOENT),
    (("permission denied",), PermissionError, errno.EACCES),
    (("is a directory",), IsADirectoryError, errno.EISDIR),
    (("not a directory",), NotADirectoryError, errno.ENOTDIR),
    (("not empty",), OSError, errno.ENOTEMPTY),
    (("already exists", "file exists"), FileExistsError, errno.EEXIST),
)
"""Builtin errors for messages of sandbox errors without a dedicated SDK class."""


def _os_error(exc: Exception, path: str, action: str) -> OSError:
    """Translate a daytona SDK error into the matching builtin `OSError`."""
    from daytona.v2.errors import ForbiddenError, NotFoundError

    message = str(exc)
    if isinstance(exc, NotFoundError):
        return FileNotFoundError(errno.ENOENT, message, path)
    if isinstance(exc, ForbiddenError):
        return PermissionError(errno.EACCES, message, path)
    lowered = message.lower()
    for needles, error_cls, code in _MESSAGE_ERRORS:
        if any(needle in lowered for needle in needles):
            return error_cls(code, message, path)
    return OSError(f"Failed to {action} {path}: {message}")


@contextmanager
def _translate_errors(path: str, action: str) -> Generator[None]:
    """Re-raise daytona SDK errors as builtin `OSError`s (others pass through)."""
    from daytona import DaytonaError

    try:
        yield
    except DaytonaError as exc:
        raise _os_error(exc, path, action) from exc


class DaytonaFS(BaseAsyncFileSystem[DaytonaPath, DaytonaInfo]):
    """Async filesystem for Daytona sandboxes (daytona SDK 2.x).

    Three ways to get a sandbox:

    - `DaytonaFS(sandbox=sandbox)`: use an existing `daytona.v2.AsyncSandbox`. The
      filesystem never deletes it and closes no client (the caller owns both).
    - `DaytonaFS(sandbox_id)` / `daytona://<sandbox_id>`: connect to an existing
      sandbox through a client this filesystem creates. `close_session()` closes that
      client; the sandbox is kept.
    - `DaytonaFS()`: create a sandbox (the platform default image) on first use.
      `close_session()` deletes it and closes the client.

    The SDK client belongs to the event loop it was first used on (`loop_bound`).
    """

    protocol = "daytona"
    upath_cls = DaytonaPath
    root_marker = "/"
    cachable = False  # Disable fsspec caching to prevent instance sharing

    def __init__(
        self,
        sandbox_id: str | None = None,
        *,
        sandbox: AsyncSandbox | None = None,
        api_key: str | None = None,
        **kwargs: Any,
    ) -> None:
        """Initialize Daytona filesystem.

        Args:
            sandbox_id: Existing sandbox ID to connect to (None creates a sandbox)
            sandbox: Existing sandbox handle to use (not deleted, its client not closed)
            api_key: Daytona API key (the SDK reads DAYTONA_API_KEY or
                DAYTONA_JWT_TOKEN if None); unused with `sandbox`
            **kwargs: Additional filesystem options
        """
        if sandbox is not None and sandbox_id is not None:
            msg = "Pass either sandbox or sandbox_id, not both"
            raise ValueError(msg)
        super().__init__(**kwargs)
        self._sandbox_id = sandbox.id if sandbox is not None else sandbox_id
        self._api_key = api_key
        self._sandbox: AsyncSandbox | None = sandbox
        self._client: AsyncDaytona | None = None
        self._owns_sandbox = False
        self._session_started = False
        self._sandbox_lock = asyncio.Lock()

    @staticmethod
    def _get_kwargs_from_urls(path: str) -> dict[str, Any]:
        path = path.removeprefix("daytona://")
        return {"sandbox_id": path}

    async def _get_sandbox(self) -> AsyncSandbox:
        """Return the sandbox, connecting to or creating it on first use."""
        if self._sandbox is not None:
            return self._sandbox
        async with self._sandbox_lock:
            if self._sandbox is not None:
                return self._sandbox
            from daytona import AsyncDaytona, DaytonaConfig

            if self._client is None:
                config = DaytonaConfig(api_key=self._api_key) if self._api_key else None
                self._client = AsyncDaytona(config)
            client = self._client.v2
            if self._sandbox_id:
                sandbox = await client.get(self._sandbox_id)
            else:
                sandbox = await client.create()
                # create() returns the handle even when its wait ended before `started`.
                if sandbox.state != "started":
                    try:
                        await sandbox.wait(until="started", timeout=SANDBOX_START_TIMEOUT)
                    except BaseException:
                        with contextlib.suppress(Exception):
                            await asyncio.shield(sandbox.delete())
                        raise
                self._owns_sandbox = True
                self._sandbox_id = sandbox.id
            self._sandbox = sandbox
            return sandbox

    async def set_session(self) -> None:
        """Initialize the Daytona session."""
        if not self._session_started:
            await self._get_sandbox()
            self._session_started = True

    async def close_session(self) -> None:
        """Delete a sandbox this filesystem created and close the client it made.

        A sandbox passed in (`sandbox=`) or connected to by ID is kept.
        """
        self._session_started = False
        client, self._client = self._client, None
        try:
            if self._owns_sandbox and self._sandbox is not None:
                sandbox = self._sandbox
                self._sandbox, self._sandbox_id, self._owns_sandbox = None, None, False
                await sandbox.delete()
        finally:
            if client is not None:
                # A handle from our client stops working with it: reconnect by ID next time.
                self._sandbox = None
                await client.close()

    async def _fs(self) -> AsyncFileSystemService:
        """The sandbox's file-system service."""
        await self.set_session()
        sandbox = await self._get_sandbox()
        return sandbox.fs

    def _path(self, path: str) -> str:
        stripped = self._strip_protocol(path)
        return (stripped if isinstance(stripped, str) else stripped[0]) or "/"

    @overload
    async def _ls(
        self, path: str, detail: Literal[True] = ..., **kwargs: Any
    ) -> list[DaytonaInfo]: ...

    @overload
    async def _ls(self, path: str, detail: bool, **kwargs: Any) -> list[str]: ...

    async def _ls(
        self, path: str, detail: bool = True, **kwargs: Any
    ) -> list[DaytonaInfo] | list[str]:
        """List directory contents (a file lists as itself)."""
        path = self._path(path)
        fs = await self._fs()
        try:
            with _translate_errors(path, "list directory"):
                result = await fs.list(path)
        except NotADirectoryError:
            infos = [await self._info(path)]
        else:
            infos = [_to_info(item, path) for item in result.items]
        return infos if detail else [info["name"] for info in infos]

    async def _cat_file(
        self, path: str, start: int | None = None, end: int | None = None, **kwargs: Any
    ) -> bytes:
        """Read file contents (the whole file is read, then sliced)."""
        path = self._path(path)
        fs = await self._fs()
        with _translate_errors(path, "read file"):
            content = await fs.read_bytes(path)
        return content[start:end] if start is not None or end is not None else content

    async def _get_file(self, rpath: str, lpath: str, **kwargs: Any) -> None:
        """Download a sandbox file to a local path (streamed)."""
        rpath = self._path(rpath)
        fs = await self._fs()
        with _translate_errors(rpath, "download file"):
            await fs.download_file(rpath, lpath)

    async def _put_file(self, lpath: str, rpath: str, callback=None, **kwargs: Any) -> None:
        """Upload a local file to the sandbox (streamed)."""
        rpath = self._path(rpath)
        fs = await self._fs()
        with _translate_errors(rpath, "upload file"):
            await fs.upload_file(lpath, rpath)

    async def _pipe_file(
        self, path: str, value: bytes, mode: CreationMode = "overwrite", **kwargs: Any
    ) -> None:
        """Write data to a file in the sandbox."""
        path = self._path(path)
        if mode == "create" and await self._exists(path):
            raise FileExistsError(errno.EEXIST, "File exists", path)
        fs = await self._fs()
        with _translate_errors(path, "write file"):
            await fs.write_bytes(path, value)

    async def _cp_file(self, path1: str, path2: str, **kwargs: Any) -> None:
        """Copy a file (read and written back: the SDK has no copy); a directory is created."""
        if (await self._info(path1))["type"] == "directory":
            await self._makedirs(path2, exist_ok=True)
            return
        await self._pipe_file(path2, await self._cat_file(path1))

    async def _mkdir(self, path: str, create_parents: bool = True, **kwargs: Any) -> None:
        """Create a directory (with missing parents unless `create_parents=False`)."""
        path = self._path(path)
        if not create_parents:
            parent = path.rsplit("/", 1)[0] or "/"
            if not await self._isdir(parent):
                raise FileNotFoundError(errno.ENOENT, "Parent directory not found", parent)
        fs = await self._fs()
        with _translate_errors(path, "create directory"):
            await fs.mkdir(path)

    async def _makedirs(self, path: str, exist_ok: bool = False) -> None:
        """Create a directory and its parents."""
        if not exist_ok and await self._exists(path):
            raise FileExistsError(errno.EEXIST, "File exists", self._path(path))
        await self._mkdir(path, create_parents=True)

    async def _rm_file(self, path: str, **kwargs: Any) -> None:
        """Remove a file (or an empty directory)."""
        path = self._path(path)
        fs = await self._fs()
        with _translate_errors(path, "remove"):
            await fs.remove(path)

    async def _rm(
        self,
        path: str | list[str],
        recursive: bool = False,
        batch_size: int | None = None,
        maxdepth: int | None = None,
        **kwargs: Any,
    ) -> None:
        """Remove files; a recursive removal deletes each tree in one request."""
        if not recursive or maxdepth is not None:
            await super()._rm(
                path, recursive=recursive, batch_size=batch_size, maxdepth=maxdepth, **kwargs
            )
            return
        fs = await self._fs()
        for p in await self._expand_path(path, recursive=False):
            with _translate_errors(p, "remove"):
                await fs.remove(p, recursive=True)

    async def _rmdir(self, path: str, **kwargs: Any) -> None:
        """Remove an empty directory."""
        path = self._path(path)
        if (await self._info(path))["type"] != "directory":
            raise NotADirectoryError(errno.ENOTDIR, "Not a directory", path)
        if await self._ls(path, detail=False):
            raise OSError(errno.ENOTEMPTY, "Directory not empty", path)
        fs = await self._fs()
        with _translate_errors(path, "remove directory"):
            await fs.remove(path, recursive=True)

    async def _exists(self, path: str, **kwargs: Any) -> bool:
        """Check if path exists."""
        try:
            await self._info(path)
        except FileNotFoundError, NotADirectoryError:
            return False
        return True

    async def _isfile(self, path: str, **kwargs: Any) -> bool:
        """Check if path is a file."""
        try:
            return (await self._info(path))["type"] == "file"
        except FileNotFoundError, NotADirectoryError:
            return False

    async def _isdir(self, path: str, **kwargs: Any) -> bool:
        """Check if path is a directory."""
        try:
            return (await self._info(path))["type"] == "directory"
        except FileNotFoundError, NotADirectoryError:
            return False

    async def _size(self, path: str, **kwargs: Any) -> int:
        """Get file size."""
        return (await self._info(path))["size"]

    async def _modified(self, path: str, **kwargs: Any) -> float:
        """Get file modification time (Unix timestamp)."""
        return (await self._info(path))["mtime"]

    async def _info(self, path: str, **kwargs: Any) -> DaytonaInfo:
        """Get info about a file or directory."""
        path = self._path(path)
        fs = await self._fs()
        with _translate_errors(path, "get info for"):
            info = _to_info(await fs.stat(path))
        info["name"] = path
        return info

    async def _mv(self, path1: str, path2: str, **kwargs: Any) -> None:
        """Move or rename a file or directory (native move)."""
        path1, path2 = self._path(path1), self._path(path2)
        fs = await self._fs()
        with _translate_errors(path1, "move"):
            await fs.move(path1, path2)

    async def _mv_file(self, path1: str, path2: str, **kwargs: Any) -> None:
        """Move or rename a file (native move)."""
        await self._mv(path1, path2)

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
    ) -> dict[str, DaytonaInfo]: ...

    async def _find(
        self,
        path: str,
        maxdepth: int | None = None,
        withdirs: bool = False,
        *,
        detail: bool = False,
        **kwargs: Any,
    ) -> list[str] | dict[str, DaytonaInfo]:
        """List a tree with one recursive `fs.list()` request (with full metadata).

        Without `maxdepth` the listing goes `MAX_LIST_DEPTH` levels deep. A file, a
        missing path, a larger `maxdepth` or a tree the sandbox refuses to list at once
        (over 10,000 entries) is walked directory by directory instead.
        """
        if maxdepth is not None and maxdepth < 1:
            msg = "maxdepth must be at least 1"
            raise ValueError(msg)
        from daytona import DaytonaError
        from daytona.v2.errors import BadRequestError

        path = self._path(path)
        if maxdepth is not None and maxdepth > MAX_LIST_DEPTH:
            return await super()._find(
                path, maxdepth=maxdepth, withdirs=withdirs, detail=detail, **kwargs
            )
        fs = await self._fs()
        try:
            result = await fs.list(path, depth=maxdepth or MAX_LIST_DEPTH)
        except DaytonaError as exc:
            error = _os_error(exc, path, "list tree")
            if not isinstance(exc, BadRequestError) and not isinstance(
                error, FileNotFoundError | NotADirectoryError
            ):
                raise error from exc
            return await super()._find(
                path, maxdepth=maxdepth, withdirs=withdirs, detail=detail, **kwargs
            )
        out: dict[str, DaytonaInfo] = {}
        if withdirs:
            out[path] = await self._info(path)
        for item in result.items:
            info = _to_info(item, path)
            if info["name"] != path and (withdirs or info["type"] == "file"):
                out[info["name"]] = info
        names = sorted(out)
        return {name: out[name] for name in names} if detail else names

    async def _run_shell(self, script: str) -> str:
        """Run a shell script in the sandbox and return its stdout."""
        await self.set_session()
        sandbox = await self._get_sandbox()
        result = await sandbox.process.run(script)
        return result.stdout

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
        """Search files inside the sandbox with ripgrep (or grep as fallback).

        Regex search like the other filesystems (the SDK's `fs.grep()` only finds
        literal substrings); runs next to the data instead of downloading every file.
        """
        path = self._path(path)
        script = build_grep_script(
            path,
            pattern,
            max_count=max_count,
            case_sensitive=case_sensitive,
            hidden=hidden,
            no_ignore=no_ignore,
            globs=globs,
            multiline=multiline,
        )
        with _translate_errors(path, "grep"):
            output = await self._run_shell(script)
        return parse_grep_output(output, max_count=max_count)

    async def _chmod(self, path: str, mode: int, **kwargs: Any) -> None:
        """Change file permissions."""
        path = self._path(path)
        fs = await self._fs()
        with _translate_errors(path, "change permissions for"):
            await fs.chmod(path, mode=f"{mode & 0o7777:o}")

    # Sync wrappers for async methods
    ls = sync_wrapper(_ls)  # pyright: ignore[reportAssignmentType]
    cat_file = sync_wrapper(_cat_file)  # pyright: ignore[reportAssignmentType]
    get_file = sync_wrapper(_get_file)
    put_file = sync_wrapper(_put_file)  # pyright: ignore[reportAssignmentType]
    pipe_file = sync_wrapper(_pipe_file)  # pyright: ignore[reportAssignmentType]
    cp_file = sync_wrapper(_cp_file)
    mkdir = sync_wrapper(_mkdir)
    makedirs = sync_wrapper(_makedirs)
    rm_file = sync_wrapper(_rm_file)
    rm = sync_wrapper(_rm)
    rmdir = sync_wrapper(_rmdir)
    exists = sync_wrapper(_exists)  # pyright: ignore[reportAssignmentType]
    isfile = sync_wrapper(_isfile)
    isdir = sync_wrapper(_isdir)
    size = sync_wrapper(_size)
    modified = sync_wrapper(_modified)
    info = sync_wrapper(_info)
    mv = sync_wrapper(_mv)
    mv_file = sync_wrapper(_mv_file)
    find = sync_wrapper(_find)  # pyright: ignore[reportAssignmentType]
    grep = sync_wrapper(_grep)
    chmod = sync_wrapper(_chmod)


if __name__ == "__main__":

    async def main():
        fs = DaytonaFS()
        try:
            await fs._mkdir("/tmp/upathtools-test")
            print(await fs._ls("/tmp"))
        finally:
            await fs.close_session()

    asyncio.run(main())
