"""Wrapper filesystem base class."""

import asyncio
import contextlib
from dataclasses import dataclass
from glob import has_magic
import inspect
from itertools import groupby
import os
from pathlib import Path
import posixpath
import sys
import threading
from typing import TYPE_CHECKING, Any, Literal, overload

from fsspec import filesystem
from fsspec.asyn import AsyncFileSystem, _run_coros_in_chunks
from fsspec.callbacks import DEFAULT_CALLBACK
from fsspec.implementations.local import LocalFileSystem
from fsspec.implementations.memory import MemoryFileSystem
from fsspec.spec import AbstractFileSystem
from fsspec.utils import common_prefix, other_paths
from upath.registry import get_upath_class

from upathtools.async_helpers import sync_wrapper
from upathtools.async_ops import _for_running_loop, _has_async_impl, is_loop_bound, to_async_fs
from upathtools.async_upath import AsyncUPath
from upathtools.filesystems.base.buffered import BufferedWriteFileSystem
from upathtools.filesystems.base.protocols import (
    SupportsChecksum,
    SupportsModified,
    SupportsMv,
    SupportsRmdir,
)
from upathtools.filesystems.base.rooted import RootedFileSystem


if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Collection

    from upath import UPath

    # Callback for single info dict: receives info dict + filesystem, returns enriched dict
    InfoCallback = Callable[
        [dict[str, Any], "WrapperFileSystem"],
        dict[str, Any] | Awaitable[dict[str, Any]],
    ]
    # Callback for batch info dicts: receives list of info dicts + filesystem, returns enriched list
    LsInfoCallback = Callable[
        [list[dict[str, Any]], "WrapperFileSystem"],
        list[dict[str, Any]] | Awaitable[list[dict[str, Any]]],
    ]
    # Callback for lazy initialization: called once on first access
    OnFirstAccessCallback = Callable[["WrapperFileSystem"], None]


def _parent(path: str) -> str:
    return path.rpartition("/")[0]


def _has_parent(path: str, directories: set[str]) -> bool:
    """Whether one of the directories contains the path."""
    while path := _parent(path):
        if path in directories:
            return True
    return False


def _normalize(path: str) -> str:
    """Path without `.`, `..` and repeated slashes, for comparisons."""
    return posixpath.normpath(f"/{path.lstrip('/')}")


def _is_inside(path: str, directories: set[str]) -> bool:
    """Whether one of the normalized directories contains the normalized path."""
    return path != "/" and ("/" in directories or _has_parent(path, directories))


def _resolve_identity(fs: AbstractFileSystem, path: str) -> tuple[str, Any, str]:
    """Resolve (fs, path) to a canonical physical location for move safety checks."""
    from fsspec.implementations.asyn_wrapper import AsyncFileSystemWrapper
    from fsspec.implementations.dirfs import DirFileSystem

    from upathtools.filesystems.combining_filesystems.overlay_fs import OverlayFileSystem
    from upathtools.filesystems.combining_filesystems.union_fs import UnionFileSystem

    seen: set[int] = set()
    cur_fs: Any = fs
    cur_path = path
    while id(cur_fs) not in seen:
        seen.add(id(cur_fs))
        if isinstance(cur_fs, WrapperFileSystem):
            mount_type, mount, relative = cur_fs._resolve_mount(cur_path)
            if mount_type == "content":
                assert isinstance(mount, ContentMount)
                return ("content", id(mount), mount.path)
            if mount_type == "fs":
                assert isinstance(mount, FilesystemMount)
                cur_fs, cur_path = mount.fs, relative
                continue
            cur_fs = cur_fs.fs
            continue
        if isinstance(cur_fs, UnionFileSystem):
            try:
                inner_fs, inner_path = cur_fs._get_fs_and_path(cur_path)
            except ValueError:
                break
            if inner_fs is cur_fs:
                break
            cur_fs, cur_path = inner_fs, inner_path
            continue
        if isinstance(cur_fs, OverlayFileSystem):  # the layer that is written to
            cur_fs = cur_fs.upper_fs
            continue
        if isinstance(cur_fs, AsyncFileSystemWrapper):
            cur_fs = cur_fs.sync_fs
            continue
        if isinstance(cur_fs, DirFileSystem):
            try:
                cur_path = cur_fs._join(cur_path)
            except ValueError:
                break
            cur_fs = cur_fs.fs
            continue
        break

    if isinstance(cur_fs, LocalFileSystem):
        stripped = cur_fs._strip_protocol(cur_path)
        real = os.path.normcase(os.path.realpath(stripped)).replace("\\", "/")
        return ("local", None, real.rstrip("/") or "/")

    stripped = cur_fs._strip_protocol(cur_path)
    # All instances of fsspec's memory filesystem share their files
    storage = cur_fs.store if isinstance(cur_fs, MemoryFileSystem) else cur_fs
    return ("fs", id(storage), _normalize(stripped))


def _local_file(fs: AbstractFileSystem, path: str) -> tuple[LocalFileSystem, str] | None:
    """The local filesystem and file `path` stands for, None if it is not one on disk."""
    from fsspec.implementations.asyn_wrapper import AsyncFileSystemWrapper
    from fsspec.implementations.dirfs import DirFileSystem

    cur_fs: Any = fs
    while not isinstance(cur_fs, LocalFileSystem):
        if isinstance(cur_fs, WrapperFileSystem):
            cur_fs._ensure_initialized()
            mount_type, mount, path = cur_fs._resolve_mount(path)
            if mount_type == "content":
                return None
            cur_fs = mount.fs if isinstance(mount, FilesystemMount) else cur_fs.fs
        elif isinstance(cur_fs, AsyncFileSystemWrapper):
            cur_fs = cur_fs.sync_fs
        elif isinstance(cur_fs, DirFileSystem):
            cur_fs, path = cur_fs.fs, cur_fs._join(path)
        else:
            return None
    # Files of an fsspec transaction are only moved to their place at its end
    return None if cur_fs._intrans else (cur_fs, cur_fs._strip_protocol(path))


def _is_move_to_itself(
    fs: AsyncFileSystem, paths: list[str], targets: list[str], *, recursive: bool
) -> bool:
    """Whether all paths are at their target already.

    Raises OSError if one of the targets is another source, or inside of one.
    """
    if targets == paths:
        return True
    source_ids = [_resolve_identity(fs, path) for path in paths]
    target_ids = [_resolve_identity(fs, path) for path in targets]
    if target_ids == source_ids:
        return True
    names = {_normalize(path) for path in paths}
    by_storage: dict[tuple[str, Any], set[str]] = {}
    for kind, storage, path in source_ids:
        by_storage.setdefault((kind, storage), set()).add(path)
    for target, (kind, storage, path) in zip(targets, target_ids, strict=True):
        for sources, place in (
            (names, _normalize(target)),
            (by_storage.get((kind, storage), set()), path),
        ):
            if place in sources or (recursive and _is_inside(place, sources)):
                msg = f"Cannot move {paths[0]} into itself: {target}"
                raise OSError(msg)
    return False


async def _move_paths(
    fs: AsyncFileSystem,
    sources: list[str],
    target: str | list[str],
    *,
    recursive: bool,
    **kwargs: Any,
) -> None:
    """Move a list of paths: into a directory, or each to its own target."""
    if isinstance(target, str):
        paths = await fs._expand_path(sources, recursive=recursive)
        targets = other_paths(paths, target, flatten=True)
    else:
        paths, targets = [[fs._strip_protocol(p) for p in names] for names in (sources, target)]
    targets = [fs._strip_protocol(path) for path in targets]
    if _is_move_to_itself(fs, paths, targets, recursive=recursive):
        return
    await fs._copy(sources, target, recursive=recursive, **kwargs | {"on_error": "raise"})
    await fs._rm(sources, recursive=recursive)


async def _copy_between_filesystems(
    source: AsyncFileSystem, src: str, target: AsyncFileSystem, dst: str
) -> None:
    """Copy file contents or create a directory across mounts or layers."""
    try:
        data = await source._cat_file(src)
    except OSError:
        info = await source._info(src)
        if info["type"] != "directory":
            raise
        if info.get("islink"):  # find lists the link but not the files behind it
            msg = f"Cannot copy directory symlink: {src}"
            raise OSError(msg) from None
    else:
        await target._pipe_file(dst, data)
        return

    msg = f"Cannot create directory: {dst}"
    try:
        await target._makedirs(dst, exist_ok=True)
        # An object store may create the directory only when its children arrive.
        if await target._isdir(dst) or await source._ls(src):
            return
    except FileNotFoundError as exc:
        # Moves skip FileNotFoundError for virtual directories.
        raise OSError(msg) from exc
    raise OSError(msg)


def _copy_targets(paths: list[str], target: str, *, into: bool) -> list[str]:
    """Keep a top-level name when copying or moving into an existing directory."""
    if into and "/" not in (name := common_prefix(paths)):  # other_paths drops the name
        return other_paths(paths, f"{target.rstrip('/')}/{name}")
    return other_paths(paths, target, exists=into)


async def _copy_directories_first(
    fs: AsyncFileSystem,
    paths: list[str],
    targets: list[str],
    *,
    batch_size: int | None,
    on_error: str | None = "raise",
    skip_missing_dirs: bool = False,
    **kwargs: Any,
) -> None:
    """Copy each path to its target: some filesystems need the directories for the files."""
    parents = {_parent(path) for path in paths}

    def order(pair: tuple[str, str]) -> int:
        return pair[0].count("/") if pair[0] in parents else sys.maxsize

    for _, group in groupby(sorted(zip(paths, targets, strict=True), key=order), key=order):
        pairs = list(group)
        coros = [
            fs._cp_file(
                path,
                target,
                **(
                    {k: v for k, v in kwargs.items() if k != "_check_directory_symlink"}
                    if path in parents and kwargs.get("_check_directory_symlink")
                    else kwargs
                ),
            )
            for path, target in pairs
        ]
        results = await _run_coros_in_chunks(
            coros,
            batch_size=batch_size,
            return_exceptions=True,
            nofiles=True,
        )
        for (path, _), result in zip(pairs, results, strict=True):
            if isinstance(result, FileNotFoundError):
                if skip_missing_dirs and (path in parents or await fs._isdir(path)):
                    continue
                # Copying a child may create an implicit parent. Otherwise, only a
                # vanished source should be skipped by default.
                if on_error == "ignore" or (
                    on_error is None and (path in parents or not await fs._exists(path))
                ):
                    continue
            if isinstance(result, BaseException):
                raise result


async def _checked_copy_and_remove(
    fs: AsyncFileSystem,
    source: str,
    target: str,
    *,
    recursive: bool,
    maxdepth: int | None = None,
    batch_size: int | None = None,
    on_error: str | None = None,
    **kwargs: Any,
) -> None:
    """Copy to the same paths as `_copy()`, and remove what has arrived.

    Guards against moving a path onto itself or into itself, including across
    aliased mounts (e.g. two mounts pointing into the same local folder or
    sharing the same underlying filesystem instance).
    """
    from upathtools.filesystems.combining_filesystems.flat_union_fs import FlatUnionFileSystem

    if fs._strip_protocol(source) == fs._strip_protocol(target):
        return
    # A name can have wildcard characters itself
    is_literal = has_magic(source) and await fs._exists(source)
    is_pattern = has_magic(source) and not is_literal
    batch_size = batch_size or fs.batch_size

    async def expand() -> list[str]:
        literal = {"assume_literal": True} if is_literal else {}
        return await fs._expand_path([source], recursive=recursive, maxdepth=maxdepth, **literal)

    paths = await expand()
    if not recursive:
        paths = [path for path in paths if not await fs._isdir(path)]
        if not paths:
            msg = f"Cannot move a directory without recursive=True: {source}"
            raise IsADirectoryError(msg)
    if is_pattern:
        into = len(paths) == 1
    else:
        is_dir = target.endswith("/") or await fs._isdir(target)
        into = is_dir and not source.endswith("/")
    targets = _copy_targets(paths, target, into=into)

    stripped = [fs._strip_protocol(path) for path in targets]
    if _is_move_to_itself(fs, paths, stripped, recursive=recursive):
        return
    sources = set(paths)
    remove = None
    if recursive and isinstance(fs, FlatUnionFileSystem) and len(fs.filesystems) > 1:
        remove = await fs._prepare_removal(paths, stripped, maxdepth)

    await _copy_directories_first(
        fs, paths, targets, batch_size=batch_size, skip_missing_dirs=True, **kwargs
    )
    parents = {_parent(path) for path in paths}
    if recursive and any(_has_parent(path, sources) for path in {*await expand()} - sources):
        msg = f"{source} has new files (is {target} a link into it?), so it is not removed"
        raise OSError(msg)
    if remove is not None:
        await remove()
        return
    # Not the pattern again: it can match the copies, or what is too deep to be copied
    if maxdepth is None:
        # Folders as a whole: files behind links in them have been copied, but stay
        tops = [path for path in paths if not _has_parent(path, sources)]
        folders = [path for path in tops if path in parents or await fs._isdir(path)]
        for path in [path for path in folders if not has_magic(path)]:
            await fs._rm(path, recursive=True)
            paths = [p for p in paths if p != path and not p.startswith(f"{path}/")]
    is_dirs = await _run_coros_in_chunks(
        [fs._isdir(path) for path in paths], batch_size=batch_size, nofiles=True
    )
    directories = {path for path, is_dir in zip(paths, is_dirs, strict=True) if is_dir}
    await _run_coros_in_chunks(
        [fs._rm_file(path) for path in paths if path not in directories],
        batch_size=batch_size,
        nofiles=True,
    )
    if maxdepth is None and isinstance(fs, SupportsRmdir):
        for path in reversed([p for p in paths if p in directories]):
            with contextlib.suppress(OSError, NotImplementedError):  # e.g. an object store
                await fs._rmdir(path)


@dataclass(frozen=True)
class ContentMount:
    """A mount point with static content."""

    path: str
    content: bytes


@dataclass(frozen=True)
class FilesystemMount:
    """A mount point backed by another filesystem."""

    path: str
    fs: AsyncFileSystem


def _normalize_mount_path(path: str) -> str:
    """Normalize a path for mount lookup."""
    # Strip protocol if present, normalize slashes
    if "://" in path:
        path = path.split("://", 1)[1]
    return "/" + path.strip("/")


class WrapperFileSystem(BufferedWriteFileSystem):
    """Base class for filesystems that wrap another filesystem.

    This class delegates most operations to the wrapped filesystem using __getattr__.
    Only methods that need custom behavior (like applying info callbacks) are overridden.

    The info_callback and ls_info_callback can be used to enrich file info dicts:
    - info_callback: Applied to single info dicts (from _info/info)
    - ls_info_callback: Applied to lists of info dicts (from _ls/ls)
      If not provided, falls back to applying info_callback to each item.
    """

    protocol = "wrapper"

    @property
    def loop_bound(self) -> bool:
        """Loop-bound when the wrapped filesystem is."""
        return is_loop_bound(self.fs)

    def __init__(
        self,
        fs: AbstractFileSystem | None = None,
        target_protocol: str | None = None,
        target_options: dict[str, Any] | None = None,
        info_callback: InfoCallback | None = None,
        ls_info_callback: LsInfoCallback | None = None,
        on_first_access: OnFirstAccessCallback | None = None,
        asynchronous: bool = True,
        loop: Any = None,
        batch_size: int | None = None,
        **storage_options: Any,
    ) -> None:
        """Initialize wrapper filesystem.

        Args:
            fs: An instantiated filesystem to wrap.
            target_protocol: Protocol to use if fs is not provided.
            target_options: Options for target filesystem if fs is not provided.
            info_callback: Optional callback to enrich single info dict. Receives (info, fs)
                          and returns enriched info dict. Can be sync or async.
            ls_info_callback: Optional callback to enrich batch of info dicts. Receives
                             (infos, fs) and returns enriched list. Can be sync or async.
                             If not provided, falls back to applying info_callback individually.
            on_first_access: Optional callback for lazy initialization. Called once on first
                            filesystem access. Receives the wrapper filesystem instance.
            asynchronous: Whether filesystem operations should be async.
            loop: Event loop to use for async operations.
            batch_size: Number of operations to batch together for concurrent execution.
            **storage_options: Additional storage options (skip_instance_cache, etc.).
        """
        super().__init__(
            asynchronous=asynchronous, loop=loop, batch_size=batch_size, **storage_options
        )

        fs = fs or filesystem(protocol=target_protocol, **(target_options or {}))
        # Avoid to_async_fs here to prevent recursion (it creates WrapperFileSystem)
        if _has_async_impl(fs):
            self.fs = fs
        else:
            from fsspec.implementations.asyn_wrapper import AsyncFileSystemWrapper

            self.fs = AsyncFileSystemWrapper(fs, asynchronous=asynchronous)
        self._info_callback = info_callback
        self._ls_info_callback = ls_info_callback
        self._on_first_access = on_first_access
        self._initialized = on_first_access is None
        self._init_done = self._initialized
        self._init_lock = threading.RLock()
        # Mount storage: path -> mount info
        self._content_mounts: dict[str, ContentMount] = {}
        self._fs_mounts: dict[str, FilesystemMount] = {}
        self.protocol = self.fs.protocol

    def __getattr__(self, name: str) -> Any:
        """Delegate attribute access to wrapped filesystem."""
        # Avoid infinite recursion for attributes accessed during __init__
        if name in (
            "fs",
            "_info_callback",
            "_ls_info_callback",
            "_on_first_access",
            "_initialized",
            "_init_done",
            "_init_lock",
            "_content_mounts",
            "_fs_mounts",
        ):
            raise AttributeError(name)
        return getattr(self.fs, name)

    def _ensure_initialized(self) -> None:
        """Run lazy initialization callback if not yet initialized.

        Other threads wait until the callback is done; the callback itself may use
        the filesystem (re-entry in the same thread returns at once).
        """
        if self._init_done:
            return
        with self._init_lock:
            if self._initialized:
                return
            self._initialized = True
            try:
                if self._on_first_access is not None:
                    self._on_first_access(self)
            finally:
                self._init_done = True

    # Mount helpers

    def _resolve_mount(
        self, path: str
    ) -> tuple[Literal["content", "fs", "none"], ContentMount | FilesystemMount | None, str]:
        """Resolve a path to its mount and relative path.

        Returns:
            Tuple of (mount_type, mount, relative_path)
            - mount_type: 'content', 'fs', or 'none'
            - mount: The mount object or None
            - relative_path: Path relative to mount (or original path if no mount)
        """
        normalized = _normalize_mount_path(path)

        # Check exact content mount match first
        if normalized in self._content_mounts:
            return "content", self._content_mounts[normalized], ""

        # Check filesystem mounts (longest prefix match)
        for mount_path in sorted(self._fs_mounts, key=len, reverse=True):
            if normalized == mount_path or normalized.startswith(mount_path + "/"):
                relative = normalized[len(mount_path) :].lstrip("/") or "/"
                return "fs", self._fs_mounts[mount_path], relative

        return "none", None, path

    def _get_virtual_entries_for_path(
        self, path: str, detail: bool
    ) -> list[str] | list[dict[str, Any]]:
        """Get virtual directory entries for mounts under a path."""
        normalized = _normalize_mount_path(path)
        if not normalized.endswith("/"):
            normalized += "/"

        seen_names: set[str] = set()
        str_entries: list[str] = []
        dict_entries: list[dict[str, Any]] = []

        # Check content mounts
        for mount_path, mount in self._content_mounts.items():
            if mount_path.startswith(normalized):
                # Get the immediate child name
                relative = mount_path[len(normalized) :]
                name = relative.split("/")[0]
                if name and name not in seen_names:
                    seen_names.add(name)
                    full_path = normalized + name
                    # Check if it's a direct file or a parent directory
                    is_file = mount_path == full_path.rstrip("/")
                    if detail:
                        dict_entries.append({
                            "name": full_path.rstrip("/"),
                            "type": "file" if is_file else "directory",
                            "size": len(mount.content) if is_file else 0,
                        })
                    else:
                        str_entries.append(full_path.rstrip("/"))

        # Check filesystem mounts
        for mount_path in self._fs_mounts:
            if mount_path.startswith(normalized):
                relative = mount_path[len(normalized) :]
                name = relative.split("/")[0]
                if name and name not in seen_names:
                    seen_names.add(name)
                    full_path = normalized + name
                    if detail:
                        dict_entries.append({
                            "name": full_path.rstrip("/"),
                            "type": "directory",
                            "size": 0,
                        })
                    else:
                        str_entries.append(full_path.rstrip("/"))

        return dict_entries if detail else str_entries

    @overload
    def mount(
        self,
        path: str,
        *,
        content: bytes | str,
    ) -> None: ...

    @overload
    def mount(
        self,
        path: str,
        *,
        fs: AbstractFileSystem,
        root: str | None = None,
    ) -> None: ...

    def mount(
        self,
        path: str,
        *,
        content: bytes | str | None = None,
        fs: AbstractFileSystem | None = None,
        root: str | None = None,
    ) -> None:
        """Mount content or a filesystem at the given path.

        Args:
            path: Virtual path where the mount appears
            content: Static content for a virtual file
            fs: Filesystem to mount at this path
            root: Root path within the mounted filesystem (wraps in RootedFileSystem)

        Raises:
            ValueError: If neither or both content/fs are provided

        Examples:
            >>> fs.mount("/config.json", content=b'{"key": "value"}')
            >>> fs.mount("/data", fs=S3FileSystem(bucket="my-bucket"))
            >>> fs.mount("/subdir", fs=other_fs, root="/some/path")
        """
        if content is not None and fs is not None:
            msg = "Cannot specify both 'content' and 'fs'"
            raise ValueError(msg)
        if content is None and fs is None:
            msg = "Must specify either 'content' or 'fs'"
            raise ValueError(msg)

        normalized = _normalize_mount_path(path)

        if content is not None:
            if isinstance(content, str):
                content = content.encode("utf-8")
            self._content_mounts[normalized] = ContentMount(path=normalized, content=content)
        else:
            assert fs is not None
            if root is not None:
                # RootedFileSystem requires matching sync/async mode with inner fs
                # Both wrapper and RootedFileSystem need asynchronous=True
                async_fs = to_async_fs(fs, asynchronous=True)
                async_fs = RootedFileSystem(path=root, fs=async_fs, asynchronous=True)
            else:
                async_fs = to_async_fs(fs)
            self._fs_mounts[normalized] = FilesystemMount(path=normalized, fs=async_fs)

    def unmount(self, path: str) -> None:
        """Remove a mount at the given path.

        Args:
            path: Path of the mount to remove

        Raises:
            KeyError: If no mount exists at the path
        """
        normalized = _normalize_mount_path(path)
        if normalized in self._content_mounts:
            del self._content_mounts[normalized]
        elif normalized in self._fs_mounts:
            del self._fs_mounts[normalized]
        else:
            msg = f"No mount at path: {path}"
            raise KeyError(msg)

    def mounts(self) -> dict[str, ContentMount | FilesystemMount]:
        """Return all current mounts.

        Returns:
            Dictionary mapping paths to mount info
        """
        result: dict[str, ContentMount | FilesystemMount] = {}
        result.update(self._content_mounts)
        result.update(self._fs_mounts)
        return result

    def _update_loop_copy(self, copy: WrapperFileSystem) -> None:
        """Give the copy for the running event loop the current mounts."""
        self._ensure_initialized()  # can add mounts; once, not again for the copy
        copy._initialized = copy._init_done = True
        copy._content_mounts = dict(self._content_mounts)
        copy._fs_mounts = {
            path: FilesystemMount(path=path, fs=_for_running_loop(mount.fs))
            for path, mount in self._fs_mounts.items()
        }

    async def _expand_path(self, path: str | list[str], *args: Any, **kwargs: Any) -> list[str]:
        """Expand paths, given with or without the leading slash that the listings have."""
        if self._content_mounts or self._fs_mounts:
            is_str = isinstance(path, str)
            paths = [self._listed_path(p) for p in ([path] if is_str else path)]
            path = paths[0] if is_str else paths
        return await super()._expand_path(path, *args, **kwargs)

    def _listed_path(self, path: str) -> str:
        if self._resolve_mount(path)[0] != "none" or self._is_virtual_directory(path):
            return _normalize_mount_path(path)
        return getattr(self.fs, "sync_fs", self.fs)._strip_protocol(path)

    def _is_virtual_directory(self, path: str) -> bool:
        """Whether there are mounts below the path."""
        prefix = _normalize_mount_path(path).rstrip("/") + "/"
        return any(m.startswith(prefix) for m in (*self._content_mounts, *self._fs_mounts))

    # Callback helpers

    async def _apply_info_callback(self, info: dict[str, Any]) -> dict[str, Any]:
        """Apply the info callback if set."""
        if self._info_callback is None:
            return info
        result = self._info_callback(info, self)
        if inspect.isawaitable(result):
            return await result
        return result

    async def _apply_ls_info_callback(self, infos: list[dict[str, Any]]) -> list[dict[str, Any]]:
        """Apply the ls_info_callback or fall back to info_callback individually."""
        if self._ls_info_callback is not None:
            result = self._ls_info_callback(infos, self)
            if inspect.isawaitable(result):
                return await result
            return result
        if self._info_callback is not None:
            return list(await asyncio.gather(*[self._apply_info_callback(i) for i in infos]))
        return infos

    # Core async methods with lazy init

    # UPath helper

    @overload
    def get_upath(self, path: str | None = None, *, as_async: Literal[True]) -> AsyncUPath: ...

    @overload
    def get_upath(self, path: str | None = None, *, as_async: Literal[False] = False) -> UPath: ...

    @overload
    def get_upath(
        self, path: str | None = None, *, as_async: bool = False
    ) -> UPath | AsyncUPath: ...

    def get_upath(self, path: str | None = None, *, as_async: bool = False) -> UPath | AsyncUPath:
        """Get a UPath object for the given path.

        Args:
            path: The path to the file or directory. If None, the root path is returned.
            as_async: If True, return an AsyncUPath wrapper
        """
        protocol = self.protocol if isinstance(self.protocol, str) else self.protocol[0]
        upath_cls = get_upath_class(protocol)
        assert upath_cls
        path_obj = upath_cls(path if path is not None else self.root_marker)
        path_obj._fs_cached = self

        if as_async:
            return AsyncUPath._from_upath(path_obj)
        return path_obj

    def is_local(self) -> bool:
        """Check if the wrapped filesystem is local."""
        return isinstance(self.fs, LocalFileSystem)

    # Async methods that need callback application

    async def _info(self, path: str, **kwargs: Any) -> dict[str, Any]:
        self._ensure_initialized()
        mount_type, mount, relative = self._resolve_mount(path)

        if mount_type == "content":
            assert isinstance(mount, ContentMount)
            return {"name": mount.path, "type": "file", "size": len(mount.content)}
        if mount_type == "fs":
            assert isinstance(mount, FilesystemMount)
            fs, target = mount.fs, relative
        else:
            fs, target = self.fs, path
        try:
            info = await fs._info(target, **kwargs)
        except FileNotFoundError:
            if not self._is_virtual_directory(path):
                raise
            info = {"name": _normalize_mount_path(path), "type": "directory", "size": 0}
        if mount_type == "fs":
            # Rewrite the name to use our mount path, in a copy: the dict may be cached
            info = {**info, "name": _normalize_mount_path(path)}
        return await self._apply_info_callback(info)

    def _is_shadowed_by_virtual(
        self,
        norm: str,
        entry_type: str | None,
        virtual_norms: Collection[str],
    ) -> bool:
        """Whether a virtual mount entry replaces a base listing entry at `norm`."""
        if norm not in virtual_norms:
            return False
        if norm in self._content_mounts or norm in self._fs_mounts:
            return True
        # Virtual parent directory of a deeper mount: replace a file, keep a real directory.
        return entry_type is not None and entry_type != "directory"

    @overload
    async def _ls(
        self, path: str, detail: Literal[True] = ..., **kwargs: Any
    ) -> list[dict[str, Any]]: ...

    @overload
    async def _ls(
        self, path: str, detail: bool, **kwargs: Any
    ) -> list[str] | list[dict[str, Any]]: ...

    async def _ls(
        self, path: str, detail: bool = True, **kwargs: Any
    ) -> list[str] | list[dict[str, Any]]:
        self._ensure_initialized()
        mount_type, mount, relative = self._resolve_mount(path)

        if mount_type == "content":
            # Content mounts are files, not directories
            msg = f"Not a directory: {path}"
            raise NotADirectoryError(msg)

        fs, target, prefix = self.fs, path, None
        if mount_type == "fs":
            assert isinstance(mount, FilesystemMount)
            fs, target, prefix = mount.fs, relative, mount.path
        # Merge in virtual entries from mounts (paths already in the listing win)
        virtual = self._get_virtual_entries_for_path(path, detail=detail)
        try:
            raw = await fs._ls(target, detail=detail, **kwargs)
        except FileNotFoundError:
            if not virtual:
                raise
            raw = []

        if detail:
            infos: list[dict[str, Any]] = list(raw)
            if prefix is not None:
                # rewrite paths to use our mount namespace, in copies: the dicts may be cached
                infos = [
                    {**item, "name": f"{prefix}/{item['name'].lstrip('/')}".rstrip("/")}
                    for item in infos
                ]
            virtual_dicts = [v for v in virtual if isinstance(v, dict)]
            virtual_norms = {_normalize_mount_path(v["name"]) for v in virtual_dicts}
            infos = [
                item
                for item in infos
                if not self._is_shadowed_by_virtual(
                    _normalize_mount_path(item["name"]), item.get("type"), virtual_norms
                )
            ]
            existing = {_normalize_mount_path(item["name"]) for item in infos}
            infos.extend(
                v for v in virtual_dicts if _normalize_mount_path(v["name"]) not in existing
            )
            if self._ls_info_callback is not None or self._info_callback is not None:
                return await self._apply_ls_info_callback(infos)
            return infos

        names: list[str] = list(raw)
        if prefix is not None:
            names = [f"{prefix}/{name.lstrip('/')}".rstrip("/") for name in names]
        virtual_strs = [v for v in virtual if isinstance(v, str)]
        virtual_norms = {_normalize_mount_path(v) for v in virtual_strs}
        names = [
            name
            for name in names
            if not self._is_shadowed_by_virtual(_normalize_mount_path(name), None, virtual_norms)
        ]
        existing_names = {_normalize_mount_path(name) for name in names}
        names.extend(v for v in virtual_strs if _normalize_mount_path(v) not in existing_names)
        return names

    async def _cat_file(
        self, path: str, start: int | None = None, end: int | None = None, **kwargs: Any
    ) -> bytes:
        self._ensure_initialized()
        mount_type, mount, relative = self._resolve_mount(path)

        if mount_type == "content":
            assert isinstance(mount, ContentMount)
            content = mount.content
            if start is not None or end is not None:
                content = content[start:end]
            return content

        if mount_type == "fs":
            assert isinstance(mount, FilesystemMount)
            return await mount.fs._cat_file(relative, start=start, end=end, **kwargs)

        return await self.fs._cat_file(path, start=start, end=end, **kwargs)

    def _write_target(self, path: str) -> tuple[AsyncFileSystem, str]:
        """Filesystem and path a write goes to; content mounts are read-only."""
        mount_type, mount, relative = self._resolve_mount(path)
        if mount_type == "content":
            msg = f"Read-only mounted content: {path}"
            raise PermissionError(msg)
        if mount_type == "fs":
            assert isinstance(mount, FilesystemMount)
            return mount.fs, relative
        return self.fs, path

    async def _pipe_file(
        self, path: str, value: bytes, overwrite: bool = True, **kwargs: Any
    ) -> None:
        self._ensure_initialized()
        fs, target = self._write_target(path)
        await fs._pipe_file(target, value, overwrite=overwrite, **kwargs)

    async def _rm_file(self, path: str, **kwargs: Any) -> None:
        self._ensure_initialized()
        fs, target = self._write_target(path)
        await fs._rm_file(target, **kwargs)

    async def _rm(
        self,
        path: str,
        recursive: bool = False,
        maxdepth: int | None = None,
        **kwargs: Any,
    ) -> None:
        self._ensure_initialized()
        paths = [path] if isinstance(path, str) else list(path)
        for p in paths:
            fs, target = self._write_target(p)
            await fs._rm(target, recursive=recursive, maxdepth=maxdepth, **kwargs)

    async def _cp_file(self, path1: str, path2: str, overwrite: bool = True, **kwargs: Any) -> None:
        self._ensure_initialized()
        dst_fs, dst = self._write_target(path2)
        mount_type, mount, relative = self._resolve_mount(path1)
        if mount_type == "none" and dst_fs is self.fs:
            await self.fs._cp_file(path1, dst, overwrite=overwrite, **kwargs)
        elif mount_type == "fs" and isinstance(mount, FilesystemMount) and mount.fs is dst_fs:
            await dst_fs._cp_file(relative, dst, overwrite=overwrite, **kwargs)
        else:  # across mounts, or from mounted content: copy the bytes
            try:
                content = await self._cat_file(path1)
            except OSError:
                if not await self._isdir(path1):
                    raise
                await dst_fs._makedirs(dst, exist_ok=True)
            else:
                await dst_fs._pipe_file(dst, content, overwrite=overwrite)

    async def _makedirs(self, path: str, exist_ok: bool = False, **kwargs: Any) -> None:
        self._ensure_initialized()
        fs, target = self._write_target(path)
        await fs._makedirs(target, exist_ok=exist_ok, **kwargs)

    async def _isdir(self, path: str, **kwargs: Any) -> bool:
        self._ensure_initialized()
        mount_type, mount, relative = self._resolve_mount(path)

        if mount_type == "content":
            return False  # Content mounts are files
        if self._is_virtual_directory(path):
            return True
        if mount_type == "fs":
            assert isinstance(mount, FilesystemMount)
            return await mount.fs._isdir(relative, **kwargs)

        return await self.fs._isdir(path, **kwargs)

    async def _exists(self, path: str, **kwargs: Any) -> bool:
        self._ensure_initialized()
        mount_type, mount, relative = self._resolve_mount(path)

        if mount_type == "content" or self._is_virtual_directory(path):
            return True
        if mount_type == "fs":
            assert isinstance(mount, FilesystemMount)
            return await mount.fs._exists(relative, **kwargs)

        return await self.fs._exists(path, **kwargs)

    # Additional filesystem operations with proper signatures

    async def _mkdir(self, path: str, create_parents: bool = True, **kwargs: Any) -> None:
        self._ensure_initialized()
        fs, target = self._write_target(path)
        await fs._mkdir(target, create_parents=create_parents, **kwargs)

    async def _rmdir(self, path: str, **kwargs: Any) -> None:
        self._ensure_initialized()
        fs, target = self._write_target(path)
        if not isinstance(fs, SupportsRmdir):
            msg = f"{type(fs).__name__} does not support rmdir"
            raise NotImplementedError(msg)
        await fs._rmdir(target, **kwargs)

    async def _mv(self, path1: str, path2: str, recursive: bool = False, **kwargs: Any) -> None:
        self._ensure_initialized()
        has_mounts = bool(self._content_mounts or self._fs_mounts)
        # AsyncFileSystemWrapper has a move for every filesystem: fsspec's generic one, which
        # also removes the copies if the target is inside of the source
        is_generic = getattr(type(getattr(self.fs, "sync_fs", None)), "mv", None) is (
            AbstractFileSystem.mv
        )
        if not has_mounts and isinstance(self.fs, SupportsMv) and not is_generic:
            await self.fs._mv(path1, path2, recursive=recursive, **kwargs)
            return
        # fsspec's generic move: copy, then remove the source
        target_fs: AsyncFileSystem = self if has_mounts else self.fs
        if isinstance(path1, str):
            await _checked_copy_and_remove(target_fs, path1, path2, recursive=recursive, **kwargs)
        else:
            await _move_paths(target_fs, path1, path2, recursive=recursive, **kwargs)

    async def _copy(
        self,
        path1: str,
        path2: str,
        recursive: bool = False,
        overwrite: bool = True,
        **kwargs: Any,
    ) -> None:
        self._ensure_initialized()
        if self._content_mounts or self._fs_mounts:
            await super()._copy(path1, path2, recursive=recursive, overwrite=overwrite, **kwargs)
            return
        await self.fs._copy(path1, path2, recursive=recursive, overwrite=overwrite, **kwargs)

    async def _put_file(
        self,
        lpath: str,
        rpath: str,
        callback: Any = DEFAULT_CALLBACK,
        overwrite: bool = True,
        **kwargs: Any,
    ) -> None:
        self._ensure_initialized()
        fs, target = self._write_target(rpath)
        try:
            await fs._put_file(lpath, target, callback=callback, overwrite=overwrite, **kwargs)
        except NotImplementedError:
            data = await asyncio.to_thread(Path(lpath).read_bytes)
            await fs._pipe_file(target, data, overwrite=overwrite)

    async def _get_file(
        self,
        rpath: str,
        lpath: str,
        callback: Any = DEFAULT_CALLBACK,
        overwrite: bool = True,
        **kwargs: Any,
    ) -> None:
        self._ensure_initialized()
        mount_type, mount, relative = self._resolve_mount(rpath)
        if self._is_virtual_directory(rpath):
            await asyncio.to_thread(Path(lpath).mkdir, parents=True, exist_ok=True)
            return
        if mount_type == "content":
            assert isinstance(mount, ContentMount)
            dst = Path(lpath)
            await asyncio.to_thread(dst.parent.mkdir, parents=True, exist_ok=True)
            if overwrite or not dst.exists():
                await asyncio.to_thread(dst.write_bytes, mount.content)
            return
        if mount_type == "fs":
            assert isinstance(mount, FilesystemMount)
            try:
                await mount.fs._get_file(
                    relative, lpath, callback=callback, overwrite=overwrite, **kwargs
                )
            except NotImplementedError:
                data = await mount.fs._cat_file(relative)
                dst = Path(lpath)
                if overwrite or not dst.exists():
                    await asyncio.to_thread(dst.write_bytes, data)
            return
        await self.fs._get_file(rpath, lpath, callback=callback, overwrite=overwrite, **kwargs)

    async def _find(
        self,
        path: str,
        maxdepth: int | None = None,
        withdirs: bool = False,
        detail: bool = False,
        **kwargs: Any,
    ) -> list[str] | dict[str, dict[str, Any]]:
        self._ensure_initialized()
        if self._content_mounts or self._fs_mounts:
            # Walk through our own _ls so mounts show up (callbacks applied there)
            return await AsyncFileSystem._find(
                self, path, maxdepth=maxdepth, withdirs=withdirs, detail=detail, **kwargs
            )
        result = await self.fs._find(
            path, maxdepth=maxdepth, withdirs=withdirs, detail=detail, **kwargs
        )
        return await self._apply_callbacks_to_detail(result) if detail else result

    async def _glob(
        self, path: str, detail: bool = False, **kwargs: Any
    ) -> list[str] | dict[str, dict[str, Any]]:
        self._ensure_initialized()
        if self._content_mounts or self._fs_mounts:
            # fsspec's glob runs on our _find (and with it our mount-aware _ls)
            return await AsyncFileSystem._glob(self, path, detail=detail, **kwargs)
        result = await self.fs._glob(path, detail=detail, **kwargs)
        return await self._apply_callbacks_to_detail(result) if detail else result

    async def _apply_callbacks_to_detail(self, result: Any) -> Any:
        """Apply info callbacks to a `{path: info}` result of find/glob."""
        if self._ls_info_callback is None and self._info_callback is None:
            return result
        if isinstance(result, dict):
            infos = await self._apply_ls_info_callback(list(result.values()))
            return dict(zip(result, infos, strict=True))
        return await self._apply_ls_info_callback(list(result))

    async def _du(
        self,
        path: str,
        total: bool = True,
        maxdepth: int | None = None,
        withdirs: bool = False,
        **kwargs: Any,
    ) -> int | dict[str, int]:
        self._ensure_initialized()
        if self._content_mounts or self._fs_mounts:
            return await AsyncFileSystem._du(
                self, path, total=total, maxdepth=maxdepth, withdirs=withdirs, **kwargs
            )
        return await self.fs._du(path, total=total, maxdepth=maxdepth, withdirs=withdirs, **kwargs)

    async def _size(self, path: str, **kwargs: Any) -> int:
        self._ensure_initialized()
        mount_type, mount, relative = self._resolve_mount(path)

        if mount_type == "content":
            assert isinstance(mount, ContentMount)
            return len(mount.content)

        if mount_type == "fs":
            assert isinstance(mount, FilesystemMount)
            return await mount.fs._size(relative, **kwargs)

        return await self.fs._size(path, **kwargs)

    async def _isfile(self, path: str, **kwargs: Any) -> bool:
        self._ensure_initialized()
        mount_type, mount, relative = self._resolve_mount(path)

        if mount_type == "content":
            return True  # Content mounts are always files

        if mount_type == "fs":
            assert isinstance(mount, FilesystemMount)
            return await mount.fs._isfile(relative, **kwargs)

        return await self.fs._isfile(path, **kwargs)

    async def _checksum(self, path: str, **kwargs: Any) -> str:
        self._ensure_initialized()
        mount_type, mount, relative = self._resolve_mount(path)
        if mount_type == "content":
            msg = "Content mounts do not support checksum"
            raise NotImplementedError(msg)
        if mount_type == "fs":
            assert isinstance(mount, FilesystemMount)
            fs, target = mount.fs, relative
        else:
            fs, target = self.fs, path
        if not isinstance(fs, SupportsChecksum):
            msg = f"{type(fs).__name__} does not support checksum"
            raise NotImplementedError(msg)
        return await fs._checksum(target, **kwargs)

    async def _modified(self, path: str, **kwargs: Any) -> Any:
        self._ensure_initialized()
        mount_type, mount, relative = self._resolve_mount(path)
        if mount_type == "content":
            msg = "Content mounts do not support modified"
            raise NotImplementedError(msg)
        if mount_type == "fs":
            assert isinstance(mount, FilesystemMount)
            fs, target = mount.fs, relative
        else:
            fs, target = self.fs, path
        if not isinstance(fs, SupportsModified):
            msg = f"{type(fs).__name__} does not support modified"
            raise NotImplementedError(msg)
        return await fs._modified(target, **kwargs)

    # Explicit sync wrappers for commonly used methods
    info = sync_wrapper(_info)
    ls = sync_wrapper(_ls)
    mkdir = sync_wrapper(_mkdir)
    rmdir = sync_wrapper(_rmdir)
    mv = sync_wrapper(_mv)
    copy = sync_wrapper(_copy)
    put_file = sync_wrapper(_put_file)
    get_file = sync_wrapper(_get_file)
    find = sync_wrapper(_find)
    glob = sync_wrapper(_glob)
    du = sync_wrapper(_du)
    size = sync_wrapper(_size)
    isfile = sync_wrapper(_isfile)
    checksum = sync_wrapper(_checksum)
    modified = sync_wrapper(_modified)

    def __repr__(self) -> str:
        return f"{self.__class__.__qualname__}(fs={self.fs})"


if __name__ == "__main__":
    import asyncio

    async def main():
        fs = filesystem("file")
        wrapped = WrapperFileSystem(fs)
        print(await wrapped._ls("/"))

    asyncio.run(main())
