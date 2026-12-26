"""Filesystem implementation that combines multiple filesystems under named folders."""

from collections.abc import Mapping
from glob import has_magic
import logging
import re
from typing import TYPE_CHECKING, Any, Literal, overload

from fsspec.implementations.local import LocalFileSystem
from fsspec.spec import AbstractFileSystem

from upathtools.async_helpers import sync_wrapper
from upathtools.async_ops import _for_running_loop, is_loop_bound, to_async_fs
from upathtools.filesystems.base import BaseAsyncFileSystem, BaseUPath, FileInfo
from upathtools.filesystems.base.protocols import SupportsRmdir
from upathtools.filesystems.base.rooted import RootedFileSystem


if TYPE_CHECKING:
    from collections.abc import Sequence

    from fsspec.asyn import AsyncFileSystem
    from upath.types import JoinablePathLike


class UnionInfo(FileInfo, total=False):
    """Info dict for union filesystem paths."""

    size: int
    mount_points: list[str]


logger = logging.getLogger(__name__)


def _inner_path(fs: AbstractFileSystem, path: str) -> str:
    """Path on a mounted filesystem: absolute if that is how the filesystem names its files."""
    absolute = _has_absolute_paths(fs)
    if not path:
        return "/" if absolute else fs.root_marker
    if not absolute or path.startswith("/"):
        return path
    if isinstance(fs, LocalFileSystem) and re.match("[A-Za-z]:", path):  # a Windows drive
        return path
    return f"/{path}"


def _has_absolute_paths(fs: AbstractFileSystem) -> bool:
    """Whether the root marker is `/`, of the filesystem that gets the paths in the end."""
    from fsspec.implementations.asyn_wrapper import AsyncFileSystemWrapper

    from upathtools.filesystems.auto_expand_fs import AutoExpandFS
    from upathtools.filesystems.base import WrapperFileSystem
    from upathtools.filesystems.combining_filesystems.overlay_fs import OverlayFileSystem
    from upathtools.filesystems.delegating_fs import DelegatingFileSystem

    match fs:
        case AsyncFileSystemWrapper():
            return _has_absolute_paths(fs.sync_fs)
        case WrapperFileSystem() | DelegatingFileSystem() | AutoExpandFS():
            return _has_absolute_paths(fs.fs)
        case OverlayFileSystem():
            return all(_has_absolute_paths(layer) for layer in fs.layers)
        case _:
            return fs.root_marker == "/"


class UnionPath(BaseUPath[UnionInfo]):
    """UPath implementation for browsing UnionFS."""

    __slots__ = ()

    def iterdir(self):
        if not self.is_dir():
            raise NotADirectoryError(str(self))
        yield from super().iterdir()

    @property
    def path(self) -> str:
        """Return the path part without protocol."""
        path = super().path
        if path in ("", ".", "/"):
            return "/"
        return path.lstrip("/")

    def __str__(self) -> str:
        """Return string representation."""
        return super().__str__().replace(":///", "://")


class UnionFileSystem(BaseAsyncFileSystem[UnionPath, UnionInfo]):
    """Filesystem that combines multiple filesystems under named mount points.

    Accepts either:
    - A list of filesystems: mount points will be the filesystem's protocol
    - A dict mapping names to filesystems: mount points will be the dict keys

    The first folder level is always the mount point name.
    """

    protocol = "union"
    root_marker = "/"
    upath_cls = UnionPath
    cachable = False

    @property
    def loop_bound(self) -> bool:
        """Loop-bound when one of the combined filesystems is."""
        return any(is_loop_bound(fs) for fs in self.filesystems.values())

    def __init__(
        self,
        filesystems: (
            Sequence[AbstractFileSystem | JoinablePathLike]
            | Mapping[str, AbstractFileSystem | JoinablePathLike]
            | None
        ) = None,
        **kwargs: Any,
    ) -> None:
        """Initialize the filesystem.

        Args:
            filesystems: Either a sequence (uses protocol as key), mapping (uses dict keys),
            or None for empty
            kwargs: Additional keyword arguments for AsyncFileSystem
        """
        from upathtools.helpers import upath_to_fs

        super().__init__(**kwargs)
        resolved: dict[str, AsyncFileSystem] = {}
        filesystems = filesystems or {}
        if isinstance(filesystems, Mapping):
            for name, fs_or_path in filesystems.items():
                if isinstance(fs_or_path, AbstractFileSystem):
                    resolved[name] = to_async_fs(fs_or_path)
                else:
                    resolved[name] = upath_to_fs(fs_or_path, asynchronous=True)
        else:
            for fs_or_path in filesystems:
                if isinstance(fs_or_path, AbstractFileSystem):
                    fs = to_async_fs(fs_or_path)
                else:
                    fs = upath_to_fs(fs_or_path, asynchronous=True)
                # Use protocol as key, handle tuple protocols
                proto = fs.protocol
                key = proto[0] if isinstance(proto, tuple) else proto
                if key in resolved:
                    msg = f"Duplicate protocol '{key}' in filesystem list"
                    raise ValueError(msg)
                resolved[key] = fs

        self.filesystems = resolved
        logger.debug("Created UnionFileSystem with mount points: %s", list(resolved))

    @staticmethod
    def _get_kwargs_from_urls(path: str) -> dict[str, Any]:
        """Parse union URL and return constructor kwargs.

        Supports URL formats:
        - union://name1=path1,name2=path2  (name=path pairs)
        - union://?cache=memory://&data=/tmp/dir  (query parameters)
        """
        import urllib.parse

        path_without_protocol = path.removeprefix("union://")
        filesystem_paths: dict[str, str] = {}

        if "?" in path_without_protocol:
            _, query_part = path_without_protocol.split("?", 1)
            query_params = urllib.parse.parse_qs(query_part)
            for name, path_list in query_params.items():
                if path_list:
                    filesystem_paths[name] = path_list[0]
        elif path_without_protocol:
            pairs = [p.strip() for p in path_without_protocol.split(",") if p.strip()]
            for pair in pairs:
                if "=" in pair:
                    name, path_value = pair.split("=", 1)
                    filesystem_paths[name.strip()] = path_value.strip()

        return {"filesystems": filesystem_paths} if filesystem_paths else {}

    @overload
    @classmethod
    def _strip_protocol(cls, path: str) -> str: ...

    @overload
    @classmethod
    def _strip_protocol(cls, path: list[str]) -> list[str]: ...

    @classmethod
    def _strip_protocol(cls, path: str | list[str]) -> str | list[str]:
        """Remove the protocol and the leading slash: the form of the names in listings."""
        if isinstance(path, list):
            return [cls._strip_protocol(p) for p in path]
        return super()._strip_protocol(path).lstrip("/") or cls.root_marker

    def _get_fs_and_path(self, path: str) -> tuple[AsyncFileSystem, str]:
        """Get filesystem and normalized path from a union path.

        Path format: /mount_point/rest/of/path or mount_point/rest/of/path
        Also handles protocol URLs like union:// or union:///
        """
        if not path or path == self.root_marker:
            return self, self.root_marker

        # Handle protocol prefixes
        if path.startswith("union://"):
            path = path[8:]  # Remove "union://"
            if not path:  # Just "union://" -> root
                return self, self.root_marker

        # Normalize: strip leading slash and split
        norm_path = path.lstrip("/")
        if not norm_path:
            return self, self.root_marker

        parts = norm_path.split("/", 1)
        mount_point = parts[0]
        rest = parts[1] if len(parts) > 1 else ""

        if mount_point == "union":
            return self, self.root_marker

        if mount_point not in self.filesystems:
            msg = f"Unknown mount point: {mount_point}"
            raise ValueError(msg)

        fs = self.filesystems[mount_point]
        return fs, _inner_path(fs, rest)

    def _get_mount_point(self, fs: AsyncFileSystem) -> str:
        """Get mount point name for a filesystem."""
        return next(name for name, f in self.filesystems.items() if f is fs)

    def _make_path(self, mount_point: str, path: str) -> str:
        """Create a union path from mount point and inner path."""
        path = path.lstrip("/")
        if path:
            return f"{mount_point}/{path}"
        return mount_point

    async def _cat_file(self, path: str, start=None, end=None, **kwargs: Any):
        """Get file contents."""
        logger.debug("Reading from path: %s", path)
        fs, inner_path = self._get_fs_and_path(path)
        return await fs._cat_file(inner_path, start=start, end=end, **kwargs)

    async def _pipe_file(
        self,
        path: str,
        value,
        mode: Literal["create", "overwrite"] = "overwrite",
        **kwargs: Any,
    ) -> None:
        """Write file contents."""
        logger.debug("Writing to path: %s", path)
        fs, inner_path = self._get_fs_and_path(path)
        if mode != "overwrite":  # the default is left out: some filesystems don't take `mode`
            kwargs["mode"] = mode
        await fs._pipe_file(inner_path, value, **kwargs)

    async def _info(self, path: str, **kwargs: Any) -> UnionInfo:
        """Get info about a path."""
        logger.debug("Getting info for path: %s", path)
        fs, inner_path = self._get_fs_and_path(path)

        if fs is self:
            return UnionInfo(
                name="/",
                size=0,
                type="directory",
                mount_points=list(self.filesystems),
            )

        out = await fs._info(inner_path, **kwargs)
        mount_point = self._get_mount_point(fs)

        # Normalize the name from underlying fs
        name = out.get("name", "")
        if "://" in name:
            name = name.split("://", 1)[1]
        name = name.lstrip("/")

        return UnionInfo(
            name=self._make_path(mount_point, name),
            type=out.get("type", "file"),
            size=out.get("size", 0),
        )

    @overload
    async def _ls(
        self, path: str, detail: Literal[True] = ..., **kwargs: Any
    ) -> list[UnionInfo]: ...

    @overload
    async def _ls(self, path: str, detail: bool, **kwargs: Any) -> list[str]: ...

    async def _ls(
        self,
        path: str,
        detail: bool = True,
        **kwargs: Any,
    ) -> list[str] | list[UnionInfo]:
        """List contents of a path."""
        logger.debug("Listing path: %s", path)
        fs, inner_path = self._get_fs_and_path(path)

        # Root listing: show mount points
        if fs is self:
            if detail:
                return [UnionInfo(name=name, type="directory", size=0) for name in self.filesystems]
            return list(self.filesystems.keys())

        # Delegate to underlying filesystem
        logger.debug("Using filesystem %s for path %s", fs, inner_path)
        out = await fs._ls(inner_path, detail=True, **kwargs)
        logger.debug("Raw listing: %s", out)

        mount_point = self._get_mount_point(fs)
        results = []

        for item in out:
            item_copy = item.copy()
            name = item_copy.get("name", "")
            # Strip any protocol prefix from underlying fs
            if "://" in name:
                name = name.split("://", 1)[1]
            name = name.lstrip("/")
            item_copy["name"] = self._make_path(mount_point, name)
            results.append(item_copy)

        logger.debug("Final listing: %s", results)
        return results if detail else [o["name"] for o in results]

    async def _exists(self, path: str, **kwargs: Any) -> bool:
        """Check if path exists."""
        try:
            fs, inner_path = self._get_fs_and_path(path)
        except ValueError:
            return False
        if fs is self:
            return True
        return await fs._exists(inner_path, **kwargs)

    async def _isdir(self, path: str) -> bool:
        """Check if path is a directory."""
        logger.debug("Checking if directory: %s", path)
        try:
            fs, inner_path = self._get_fs_and_path(path)
        except ValueError:
            return False
        if fs is self:
            return True
        return await fs._isdir(inner_path)

    async def _isfile(self, path: str) -> bool:
        """Check if path is a file."""
        try:
            fs, inner_path = self._get_fs_and_path(path)
        except ValueError:
            return False
        if fs is self:
            return False
        return await fs._isfile(inner_path)

    async def _makedirs(self, path: str, exist_ok: bool = False) -> None:
        """Create a directory and parents."""
        logger.debug("Making directories: %s", path)
        fs, inner_path = self._get_fs_and_path(path)
        if fs is self:
            return
        await fs._makedirs(inner_path, exist_ok=exist_ok)

    async def _mkdir(self, path: str, create_parents: bool = True, **kwargs: Any) -> None:
        """Create a directory."""
        fs, inner_path = self._get_fs_and_path(path)
        if fs is self:
            raise FileExistsError(path)
        await fs._mkdir(inner_path, create_parents=create_parents, **kwargs)

    async def _rmdir(self, path: str, **kwargs: Any) -> None:
        """Remove an empty directory."""
        fs, inner_path = self._get_fs_and_path(path)
        if fs is self or not isinstance(fs, SupportsRmdir):
            msg = f"{type(fs).__name__} does not support rmdir"
            raise NotImplementedError(msg)
        await fs._rmdir(inner_path, **kwargs)

    rmdir = sync_wrapper(_rmdir)

    async def _rm_file(self, path: str, **kwargs: Any) -> None:
        """Remove a file."""
        logger.debug("Removing file: %s", path)
        fs, inner_path = self._get_fs_and_path(path)
        await fs._rm_file(inner_path, **kwargs)

    async def _rm(
        self,
        path: str,
        recursive: bool = False,
        batch_size: int | None = None,
        **kwargs: Any,
    ) -> None:
        """Remove a file or directory."""
        logger.debug("Removing path: %s (recursive=%s)", path, recursive)
        paths = [path] if isinstance(path, str) else list(path)
        for p in paths:
            fs, inner_path = self._get_fs_and_path(p)
            await fs._rm(inner_path, recursive=recursive, **kwargs)

    async def _copy(self, path1: Any, path2: Any, recursive: bool = False, **kwargs: Any) -> None:
        if recursive and isinstance(path1, str) and not has_magic(path1):
            kwargs["_check_directory_symlink"] = True
        await super()._copy(path1, path2, recursive=recursive, **kwargs)

    async def _mv(self, path1: str, path2: str, recursive: bool = False, **kwargs: Any) -> None:
        """Move a file or directory safely, guarding against self-moves and aliased mounts."""
        from upathtools.filesystems.base.wrapper import _checked_copy_and_remove, _move_paths

        if isinstance(path1, str):
            if recursive and not has_magic(path1):
                kwargs["_check_directory_symlink"] = True
            await _checked_copy_and_remove(self, path1, path2, recursive=recursive, **kwargs)
        else:
            await _move_paths(self, path1, path2, recursive=recursive, **kwargs)

    mv = sync_wrapper(_mv)

    async def _cp_file(
        self, path1: str, path2: str, *, _check_directory_symlink: bool = False, **kwargs: Any
    ) -> None:
        """Copy a file, possibly between filesystems."""
        logger.debug("Copying %s to %s", path1, path2)
        fs1, inner_path1 = self._get_fs_and_path(path1)
        fs2, inner_path2 = self._get_fs_and_path(path2)

        if (
            _check_directory_symlink
            and isinstance(fs1, RootedFileSystem)
            and isinstance(fs1.fs, LocalFileSystem)
        ):
            info = await fs1._info(inner_path1)
            if info.get("islink") and info.get("type") == "directory":
                msg = f"Cannot copy directory symlink: {path1}"
                raise OSError(msg)

        if fs1 is fs2:
            await fs1._cp_file(inner_path1, inner_path2, **kwargs)
            return

        # Cross-filesystem copy via streaming
        content = await fs1._cat_file(inner_path1)
        await fs2._pipe_file(inner_path2, content)

    async def _get_file(self, rpath: str, lpath: str, **kwargs: Any) -> None:
        """Download a file."""
        fs, inner_path = self._get_fs_and_path(rpath)
        if fs is self:
            raise IsADirectoryError(rpath)
        await fs._get_file(inner_path, lpath, **kwargs)

    def _update_loop_copy(self, copy: UnionFileSystem) -> None:
        """Give the copy for the running event loop the current mount points."""
        copy.filesystems = _for_running_loop(self.filesystems)

    def register(
        self, name: str, filesystem: AbstractFileSystem | JoinablePathLike, *, replace: bool = False
    ) -> None:
        """Register a new filesystem under a mount point.

        Args:
            name: Mount point name
            filesystem: Filesystem or path to mount
            replace: Whether to replace existing mount point

        Raises:
            ValueError: If mount point already exists and replace=False
        """
        from upathtools import upath_to_fs

        if name in self.filesystems and not replace:
            msg = f"Mount point already exists: {name}"
            raise ValueError(msg)

        if isinstance(filesystem, AbstractFileSystem):
            fs = to_async_fs(filesystem)
        else:
            fs = upath_to_fs(filesystem, asynchronous=True)

        self.filesystems[name] = fs
        logger.debug("Registered filesystem at mount point: %s", name)

    def unregister(self, name: str) -> None:
        """Remove a filesystem from a mount point.

        Args:
            name: Mount point name to remove

        Raises:
            ValueError: If mount point doesn't exist
        """
        if name not in self.filesystems:
            msg = f"Mount point not found: {name}"
            raise ValueError(msg)

        del self.filesystems[name]
        logger.debug("Unregistered filesystem from mount point: %s", name)

    def list_mount_points(self) -> list[str]:
        """List all registered mount points."""
        return list(self.filesystems.keys())


if __name__ == "__main__":
    # Example usage

    from upathtools.filesystems import IsolatedMemoryFileSystem, UnionFileSystem

    fs = UnionFileSystem({})
    fs.register("fs1", IsolatedMemoryFileSystem())
    fs.register("fs2", IsolatedMemoryFileSystem())
    print(fs.ls(""))
