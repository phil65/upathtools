"""Base UPath class (with async methods)."""

import asyncio
import contextlib
import errno
from glob import has_magic
from pathlib import Path
from typing import TYPE_CHECKING, Any, Self, overload

from upath import UPath
from upath._protocol import get_upath_protocol
from upath._stat import UPathStatResult

from upathtools.filesystems.base.protocols import SupportsRmdir


if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Iterator
    from re import Pattern

    from fsspec.asyn import AsyncFileSystem
    from upath.types import JoinablePathLike

    from upathtools.async_upath import AsyncUPath
    from upathtools.filetree import SortCriteria, TreeOptions


_LOCAL_PROTOCOLS = ("", "file", "local", "asynclocal")


def encode_text(data: str, encoding: str | None, errors: str | None, newline: str | None) -> bytes:
    r"""The bytes `awrite_text` writes: `\n` is only translated to a `newline` that is given.

    Not to the one of this platform, as `open()` does: the file may be on another
    machine, and `aread_text` doesn't translate it back.
    """
    if not isinstance(data, str):
        raise TypeError(f"data must be str, not {type(data).__name__}")
    if newline not in (None, "", "\n", "\r", "\r\n"):
        raise ValueError(f"illegal newline value: {newline!r}")
    if newline:
        data = data.replace("\n", newline)
    return data.encode(encoding or "utf-8", errors or "strict")


async def ensure_different_files(
    source: BaseUPath[Any] | AsyncUPath, target: BaseUPath[Any] | AsyncUPath
) -> None:
    """Raise OSError(EINVAL) if both paths are the same file, like `UPath.move`.

    A move is a copy and a delete: with a single file, the delete would remove the copy.
    """
    from upathtools.filesystems.base.wrapper import _resolve_identity

    # also covers two mounts of the same folder
    same = await asyncio.to_thread(
        lambda source_fs, target_fs: (
            _resolve_identity(source_fs, source.path) == _resolve_identity(target_fs, target.path)
        ),
        await source.afs(),
        await target.afs(),
    )
    if source.protocol in _LOCAL_PROTOCOLS and target.protocol in _LOCAL_PROTOCOLS:
        # also covers links and case-insensitive file systems
        with contextlib.suppress(OSError):  # one of them does not exist
            same = await asyncio.to_thread(Path(source.path).samefile, target.path)
    if same:
        msg = "Source and target are the same file"
        raise OSError(errno.EINVAL, msg, str(source), None, str(target))


def resolve_target(source: UPath, target: JoinablePathLike) -> UPath:
    """Return the path to copy or move `source` to.

    Paths keep their own filesystem. Strings are paths on the filesystem instance of
    `source`, except URLs with another protocol or other options (host, repository, ...).
    """
    if isinstance(target, UPath):
        return target
    if protocol := get_upath_protocol(target):
        url_path = UPath(target)
        options = source.storage_options
        if protocol != source.protocol or any(
            options.get(key) != value for key, value in url_path.storage_options.items()
        ):
            return url_path
    return source.with_segments(target)


async def make_directory(fs: AsyncFileSystem, path: str, *, parents: bool, exist_ok: bool) -> None:
    """Respect parents=False on sandboxes whose mkdir can create missing parents."""
    from upathtools.filesystems.sandbox_filesystems._base import SandboxFS

    if not parents and isinstance(fs, SandboxFS):
        await fs._makedirs(path, exist_ok=exist_ok, create_parents=False)
    else:
        await fs._makedirs(path, exist_ok=exist_ok)


class BaseUPath[TInfoDict = dict[str, Any]](UPath):
    """UPath implementation for browsing Pydantic BaseModel schemas."""

    @property
    def name(self) -> str:
        """Return the final component of the path.

        Workaround for upath's WrappedFileSystemFlavour.splitroot bug which
        incorrectly treats the first character as a root marker for relative paths.
        """
        path = self.path
        if not path or path == "/":
            return ""
        return path.rstrip("/").rsplit("/", 1)[-1]

    @classmethod
    def _fs_factory(
        cls,
        urlpath: str,
        protocol: str,
        storage_options,
    ):
        """Override upath's _fs_factory.

        Fix the bug where _get_kwargs_from_urls result is ignored.
        """
        from fsspec.registry import get_filesystem_class

        fs_cls = get_filesystem_class(protocol)
        so_dct = fs_cls._get_kwargs_from_urls(urlpath)
        so_dct.update(storage_options)
        return fs_cls(**so_dct)  # Use so_dct instead of storage_options

    async def afs(self) -> AsyncFileSystem:
        """Get async filesystem instance when possible, otherwise wrapped sync fs."""
        from upathtools.async_ops import get_async_fs

        return await get_async_fs(self.fs)

    async def aread_bytes(self) -> bytes:
        """Asynchronously read file content as bytes."""
        fs = await self.afs()
        data = await fs._cat_file(self.path)
        if isinstance(data, str):
            return data.encode("utf-8")
        return data

    @overload
    async def aread_text(
        self,
        encoding: str = "utf-8",
        errors: str = "strict",
        newline: str | None = None,
    ) -> str: ...

    @overload
    async def aread_text(
        self,
        encoding: None = None,
        errors: str = "strict",
        newline: str | None = None,
    ) -> str: ...

    async def aread_text(
        self,
        encoding: str | None = "utf-8",
        errors: str = "strict",
        newline: str | None = None,
    ) -> str:
        """Asynchronously read file content as text."""
        fs = await self.afs()
        data = await fs._cat_file(self.path)
        if isinstance(data, bytes):
            return data.decode(encoding or "utf-8", errors)
        return data  # Already a string

    async def awrite_bytes(self, data: bytes) -> int:
        """Asynchronously write bytes to file."""
        fs = await self.afs()
        await fs._pipe_file(self.path, data)
        return len(data)

    @overload
    async def awrite_text(
        self,
        data: str,
        encoding: str = "utf-8",
        errors: str = "strict",
        newline: str | None = None,
    ) -> int: ...

    @overload
    async def awrite_text(
        self,
        data: str,
        encoding: None = None,
        errors: str = "strict",
        newline: str | None = None,
    ) -> int: ...

    async def awrite_text(
        self,
        data: str,
        encoding: str | None = "utf-8",
        errors: str = "strict",
        newline: str | None = None,
    ) -> int:
        """Asynchronously write text to file."""
        encoded_data = encode_text(data, encoding, errors, newline)
        fs = await self.afs()
        await fs._pipe_file(self.path, encoded_data)
        return len(data)

    async def aexists(self) -> bool:
        """Asynchronously check if path exists."""
        fs = await self.afs()
        return await fs._exists(self.path)

    async def ais_file(self) -> bool:
        """Asynchronously check if path is a file."""
        fs = await self.afs()
        return await fs._isfile(self.path)

    async def ais_dir(self) -> bool:
        """Asynchronously check if path is a directory."""
        fs = await self.afs()
        return await fs._isdir(self.path)

    async def amkdir(
        self, mode: int = 0o777, parents: bool = False, exist_ok: bool = False
    ) -> None:
        """Asynchronously create directory."""
        fs = await self.afs()
        await make_directory(fs, self.path, parents=parents, exist_ok=exist_ok)

    async def atouch(self, exist_ok: bool = True) -> None:
        """Asynchronously create empty file or update timestamp."""
        fs = await self.afs()
        if not hasattr(fs, "_touch"):
            await asyncio.to_thread(self.touch, exist_ok=exist_ok)
            return
        exists = await fs._exists(self.path)
        if exists and not exist_ok:
            raise FileExistsError(str(self))
        try:
            # Like UPath.touch: never truncate an existing file.
            await fs._touch(self.path, truncate=not exists)  # type: ignore
        except NotImplementedError, ValueError:
            if not exists:
                raise

    async def aunlink(self, missing_ok: bool = False) -> None:
        """Asynchronously remove file."""
        fs = await self.afs()
        try:
            await fs._rm_file(self.path)
        except FileNotFoundError:
            if not missing_ok:
                raise

    async def armdir(self) -> None:
        """Asynchronously remove an empty directory."""
        fs = await self.afs()
        if isinstance(fs, SupportsRmdir):
            await fs._rmdir(self.path)
        else:
            await asyncio.to_thread(self.rmdir, recursive=False)

    async def aiterdir(self) -> AsyncIterator[Self]:
        """Asynchronously iterate over directory contents."""
        fs = await self.afs()
        entries: list[TInfoDict | str] = await fs._ls(self.path, detail=False)
        for entry in entries:
            if isinstance(entry, dict):
                entry_path = entry.get("name", entry.get("path", ""))
            else:
                entry_path = str(entry)

            if entry_path and entry_path != self.path:
                yield self.with_segments(entry_path)

    async def aglob(
        self, pattern: str, *, case_sensitive: bool | None = None
    ) -> AsyncIterator[Self]:
        """Asynchronously glob for paths matching pattern."""
        # TODO: deal with None
        case_sensitive = case_sensitive or False
        fs = await self.afs()
        if not pattern.startswith("/") and has_magic(self.path):
            from upathtools.async_ops import _glob_below

            matches: Any = list(await _glob_below(fs, self.path, pattern))
        else:
            full_pattern = str(self / pattern) if not pattern.startswith("/") else pattern
            matches = await fs._glob(full_pattern)
        for match_path in matches:
            if isinstance(match_path, dict):
                path_str = match_path.get("name", match_path.get("path", ""))
            else:
                path_str = str(match_path)

            if path_str:
                yield self.with_segments(path_str)

    async def arglob(
        self,
        pattern: str,
        *,
        case_sensitive: bool | None = None,
    ) -> AsyncIterator[Self]:
        """Asynchronously recursively glob for paths matching pattern."""
        async for i in self.aglob(f"**/{pattern}", case_sensitive=case_sensitive):
            yield i

    async def astat(self, *, follow_symlinks: bool = True):
        """Asynchronously get file stats."""
        fs = await self.afs()
        info = await fs._info(self.path)
        return UPathStatResult.from_info(info)

    async def aopen(
        self,
        mode: str = "r",
        buffering: int = -1,
        encoding: str | None = None,
        errors: str | None = None,
        newline: str | None = None,
        **kwargs: Any,
    ) -> Any:
        """Asynchronously open file (backend buffering is managed by the filesystem)."""
        from upathtools.filesystems.base.file_objects import _open_path_file

        return await _open_path_file(
            self, await self.afs(), mode, buffering, encoding, errors, newline, **kwargs
        )

    def _async_target(self, target: JoinablePathLike) -> BaseUPath[Any] | AsyncUPath:
        from upathtools.async_upath import AsyncUPath

        if isinstance(target, AsyncUPath):
            return target
        path = resolve_target(self, target)
        return path if isinstance(path, BaseUPath) else AsyncUPath._from_upath(path)

    async def acopy(self, target: JoinablePathLike, **kwargs: Any) -> BaseUPath[Any] | AsyncUPath:
        """Asynchronously copy file to target location.

        A string without a protocol is a path on the same filesystem instance.
        """
        target_path = self._async_target(target)
        content = await self.aread_bytes()
        await target_path.awrite_bytes(content)
        return target_path

    def move(self, target: Any, **kwargs: Any) -> Any:
        """Move this file or directory tree, but not onto or into itself."""
        from upathtools.filesystems.base.wrapper import _is_inside, _resolve_identity

        path = target
        if isinstance(target, str) and get_upath_protocol(target) == self.protocol:
            path = self.with_segments(target)
        if isinstance(path, UPath):
            *storage, source_path = _resolve_identity(self.fs, self.path)
            *target_storage, target_path = _resolve_identity(path.fs, path.path)
            if storage == target_storage and (
                target_path == source_path or _is_inside(target_path, {source_path})
            ):
                msg = "Cannot move a path onto or into itself"
                raise OSError(errno.EINVAL, msg, str(self), None, str(path))
        return super().move(target, **kwargs)

    async def amove(self, target: JoinablePathLike) -> BaseUPath[Any] | AsyncUPath:
        """Asynchronously move file to target location, like `acopy`."""
        target_path = self._async_target(target)
        await ensure_different_files(self, target_path)
        moved = await self.acopy(target_path)
        await self.aunlink()
        return moved

    def get_tree(
        self,
        options: TreeOptions | None = None,
        *,
        show_hidden: bool = False,
        show_size: bool = False,
        show_date: bool = False,
        show_permissions: bool = False,
        show_icons: bool = True,
        max_depth: int | None = None,
        include_pattern: Pattern[str] | None = None,
        exclude_pattern: Pattern[str] | None = None,
        allowed_extensions: set[str] | None = None,
        hide_empty: bool = True,
        sort_criteria: SortCriteria = "name",
        reverse_sort: bool = False,
        date_format: str = "%Y-%m-%d %H:%M:%S",
    ) -> str:
        """Get a visual tree representation of this directory.

        Args:
            options: Pre-configured TreeOptions (overrides other kwargs if provided)
            show_hidden: Whether to show hidden files/directories
            show_size: Whether to show file sizes
            show_date: Whether to show modification dates
            show_permissions: Whether to show file permissions
            show_icons: Whether to show icons for files/directories
            max_depth: Maximum depth to traverse (None for unlimited)
            include_pattern: Regex pattern for files/directories to include
            exclude_pattern: Regex pattern for files/directories to exclude
            allowed_extensions: Set of allowed file extensions
            hide_empty: Whether to hide empty directories
            sort_criteria: Criteria for sorting entries
            reverse_sort: Whether to reverse the sort order
            date_format: Format string for dates
        """
        from upathtools.filetree import DirectoryTree, TreeOptions as TreeOpts

        if options is None:
            options = TreeOpts(
                show_hidden=show_hidden,
                show_size=show_size,
                show_date=show_date,
                show_permissions=show_permissions,
                show_icons=show_icons,
                max_depth=max_depth,
                include_pattern=include_pattern,
                exclude_pattern=exclude_pattern,
                allowed_extensions=allowed_extensions,
                hide_empty=hide_empty,
                sort_criteria=sort_criteria,
                reverse_sort=reverse_sort,
                date_format=date_format,
            )
        return DirectoryTree(self, options).get_tree_text()

    def iter_tree(
        self,
        options: TreeOptions | None = None,
        *,
        show_hidden: bool = False,
        show_size: bool = False,
        show_date: bool = False,
        show_permissions: bool = False,
        show_icons: bool = True,
        max_depth: int | None = None,
        include_pattern: Pattern[str] | None = None,
        exclude_pattern: Pattern[str] | None = None,
        allowed_extensions: set[str] | None = None,
        hide_empty: bool = True,
        sort_criteria: SortCriteria = "name",
        reverse_sort: bool = False,
        date_format: str = "%Y-%m-%d %H:%M:%S",
    ) -> Iterator[str]:
        """Iterate over tree lines for this directory.

        Args:
            options: Pre-configured TreeOptions (overrides other kwargs if provided)
            show_hidden: Whether to show hidden files/directories
            show_size: Whether to show file sizes
            show_date: Whether to show modification dates
            show_permissions: Whether to show file permissions
            show_icons: Whether to show icons for files/directories
            max_depth: Maximum depth to traverse (None for unlimited)
            include_pattern: Regex pattern for files/directories to include
            exclude_pattern: Regex pattern for files/directories to exclude
            allowed_extensions: Set of allowed file extensions
            hide_empty: Whether to hide empty directories
            sort_criteria: Criteria for sorting entries
            reverse_sort: Whether to reverse the sort order
            date_format: Format string for dates
        """
        from upathtools.filetree import DirectoryTree, TreeOptions as TreeOpts

        if options is None:
            options = TreeOpts(
                show_hidden=show_hidden,
                show_size=show_size,
                show_date=show_date,
                show_permissions=show_permissions,
                show_icons=show_icons,
                max_depth=max_depth,
                include_pattern=include_pattern,
                exclude_pattern=exclude_pattern,
                allowed_extensions=allowed_extensions,
                hide_empty=hide_empty,
                sort_criteria=sort_criteria,
                reverse_sort=reverse_sort,
                date_format=date_format,
            )
        yield from DirectoryTree(self, options).iter_tree_lines()

    async def aget_tree(
        self,
        options: TreeOptions | None = None,
        *,
        show_hidden: bool = False,
        show_size: bool = False,
        show_date: bool = False,
        show_permissions: bool = False,
        show_icons: bool = True,
        max_depth: int | None = None,
        include_pattern: Pattern[str] | None = None,
        exclude_pattern: Pattern[str] | None = None,
        allowed_extensions: set[str] | None = None,
        hide_empty: bool = True,
        sort_criteria: SortCriteria = "name",
        reverse_sort: bool = False,
        date_format: str = "%Y-%m-%d %H:%M:%S",
    ) -> str:
        """Asynchronously get a visual tree representation of this directory.

        Args:
            options: Pre-configured TreeOptions (overrides other kwargs if provided)
            show_hidden: Whether to show hidden files/directories
            show_size: Whether to show file sizes
            show_date: Whether to show modification dates
            show_permissions: Whether to show file permissions
            show_icons: Whether to show icons for files/directories
            max_depth: Maximum depth to traverse (None for unlimited)
            include_pattern: Regex pattern for files/directories to include
            exclude_pattern: Regex pattern for files/directories to exclude
            allowed_extensions: Set of allowed file extensions
            hide_empty: Whether to hide empty directories
            sort_criteria: Criteria for sorting entries
            reverse_sort: Whether to reverse the sort order
            date_format: Format string for dates
        """
        return await asyncio.to_thread(
            self.get_tree,
            options,
            show_hidden=show_hidden,
            show_size=show_size,
            show_date=show_date,
            show_permissions=show_permissions,
            show_icons=show_icons,
            max_depth=max_depth,
            include_pattern=include_pattern,
            exclude_pattern=exclude_pattern,
            allowed_extensions=allowed_extensions,
            hide_empty=hide_empty,
            sort_criteria=sort_criteria,
            reverse_sort=reverse_sort,
            date_format=date_format,
        )

    def __repr__(self) -> str:
        return f"BaseUPath({self.path!r}, protocol={self.protocol!r})"

    def cli(self, command: str):
        """Execute a CLI-style command on this path.

        Args:
            command: Shell-like command (e.g., "grep pattern *.py -r")

        Returns:
            CLIResult with command output

        Examples:
            >>> path = AsyncLocalFileSystem().get_upath(".")
            >>> result = path.cli("grep TODO . -r --include='*.py'")
            >>> result = path.cli("find . -name '*.py'")
            >>> result = path.cli("ls -lah")
        """
        from upathtools.cli_parser import execute_cli

        return execute_cli(command, self)

    async def acli(self, command: str):
        """Execute a CLI-style command on this path asynchronously.

        Args:
            command: Shell-like command (e.g., "grep pattern *.py -r")

        Returns:
            CLIResult with command output

        Examples:
            >>> path = UPath(".")
            >>> result = await path.acli("grep TODO *.py -r")
            >>> result = await path.acli("find . -name '*.py'")
            >>> result = await path.acli("ls -lah")
        """
        from upathtools.cli_parser import execute_cli_async

        return await execute_cli_async(command, self)
