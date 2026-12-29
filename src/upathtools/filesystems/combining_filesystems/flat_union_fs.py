"""Filesystem implementation that flattens multiple filesystems into a single view."""

from itertools import compress
import logging
from typing import TYPE_CHECKING, Any, Literal, overload

from fsspec.spec import AbstractFileSystem

from upathtools.async_helpers import sync_wrapper
from upathtools.async_ops import is_loop_bound, to_async_fs
from upathtools.filesystems.base import BaseAsyncFileSystem, BaseUPath, FileInfo


if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Coroutine, Sequence

    from fsspec.asyn import AsyncFileSystem
    from upath.types import JoinablePathLike


class FlatUnionInfo(FileInfo, total=False):
    """Info dict for flat union filesystem paths."""

    size: int
    filesystems: int


logger = logging.getLogger(__name__)


def _unwrap(result: Any) -> Any:
    """Raise the error of a batched call, or return its result."""
    if isinstance(result, BaseException):
        raise result
    return result


class FlatUnionPath(BaseUPath[FlatUnionInfo]):
    """UPath implementation for browsing FlatUnionFS."""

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
            return "/"  # Root paths should return "/"
        return path.lstrip("/")  # Other paths strip leading slash


class FlatUnionFileSystem(BaseAsyncFileSystem[FlatUnionPath, FlatUnionInfo]):
    """Filesystem that merges multiple filesystems into a single flat view.

    Unlike UnionFileSystem which organizes by protocol, FlatUnionFileSystem
    combines all files directly at the root level, creating a merged view
    of all filesystems.

    Warning:
        Name conflicts between filesystems will be resolved by priority -
        the first filesystem in the list that contains a file with a given path
        will be the one accessed. Recursive moves refuse shadowed source files
        to avoid deleting or exposing hidden content. A recursive move across
        layers also refuses to overwrite a hard-linked local file.

    Examples:
        Create from filesystem instances:
        ```python
        from fsspec import filesystem
        fs1 = filesystem("memory")
        fs2 = filesystem("file")
        union_fs = FlatUnionFileSystem(filesystems=[fs1, fs2])
        ```

        Create from paths:
        ```python
        union_fs = FlatUnionFileSystem(paths=["/tmp", "memory://", "s3://bucket/"])
        ```

        Create from URL:
        ```python
        kwargs = FlatUnionFileSystem._get_kwargs_from_urls("flatunion://memory://,/tmp")
        union_fs = FlatUnionFileSystem(**kwargs)
        ```

        URL formats supported:
        - `flatunion://path1,path2,path3` (comma-separated filesystems)
        - `flatunion://?filesystems=path1,path2,path3` (query parameter)
    """

    protocol = "flatunion"
    upath_cls = FlatUnionPath
    root_marker = "/"
    cachable = False  # Underlying filesystems handle their own caching

    @property
    def loop_bound(self) -> bool:
        """Loop-bound when one of the combined filesystems is."""
        return any(is_loop_bound(fs) for fs in self.filesystems)

    def __init__(
        self,
        filesystems: Sequence[AbstractFileSystem | JoinablePathLike],
        **kwargs: Any,
    ) -> None:
        """Initialize the filesystem.

        Args:
            filesystems: Sequence of filesystems or paths to merge
            kwargs: Additional keyword arguments for AsyncFileSystem
        """
        from upathtools.helpers import upath_to_fs

        super().__init__(**kwargs)
        # Convert paths to filesystems
        resolved_filesystems: list[AsyncFileSystem] = []
        for fs_or_path in filesystems:
            if isinstance(fs_or_path, AbstractFileSystem):
                # It's already a filesystem
                resolved_filesystems.append(to_async_fs(fs_or_path))
            else:
                # It's a path - convert to filesystem
                resolved_filesystems.append(upath_to_fs(fs_or_path, asynchronous=True))

        self.filesystems = resolved_filesystems
        logger.debug("Created FlatUnionFileSystem with %d filesystems", len(resolved_filesystems))

    @overload
    @classmethod
    def _strip_protocol(cls, path: str) -> str: ...

    @overload
    @classmethod
    def _strip_protocol(cls, path: list[str]) -> list[str]: ...

    @classmethod
    def _strip_protocol(cls, path: str | list[str]) -> str | list[str]:
        """Match listing names by keeping the leading slash only for the root."""
        if isinstance(path, list):
            return [cls._strip_protocol(p) for p in path]
        return super()._strip_protocol(path).lstrip("/") or cls.root_marker

    @staticmethod
    def _get_kwargs_from_urls(path: str) -> dict[str, Any]:
        """Parse flatunion URL and return constructor kwargs.

        Supports URL formats:
        - flatunion://path1,path2,path3  (comma-separated filesystems)
        - flatunion://?filesystems=path1,path2,path3  (query parameter)

        Args:
            path: flatunion URL path

        Returns:
            Dictionary with 'filesystems' key containing list of path strings
        """
        # Remove protocol prefix first
        path_without_protocol = path.removeprefix("flatunion://")

        # Check if using query parameter format
        if "?" in path_without_protocol:
            import urllib.parse

            _path_part, query_part = path_without_protocol.split("?", 1)
            query_params = urllib.parse.parse_qs(query_part)
            if "filesystems" in query_params:
                filesystems_str = query_params["filesystems"][0]
                paths = [p.strip() for p in filesystems_str.split(",") if p.strip()]
                return {"filesystems": paths}

        # Default: comma-separated paths in the path itself
        if path_without_protocol:
            paths = [p.strip() for p in path_without_protocol.split(",") if p.strip()]
            return {"filesystems": paths}

        return {}

    async def _get_matching_fs(
        self,
        path: str,
        **kwargs: Any,
    ) -> tuple[AsyncFileSystem, int] | tuple[None, None]:
        """Find the first filesystem containing the given path.

        Returns:
            Tuple of (filesystem, fs_index) or (None, None) if not found
        """
        if not path or path == self.root_marker:
            return self, -1

        path = path.lstrip("/")

        # Try each filesystem in order
        for i, fs in enumerate(self.filesystems):
            try:
                if await fs._exists(path, **kwargs):
                    logger.debug("Path %s found in filesystem %d", path, i)
                    return fs, i
            except Exception as e:  # noqa: BLE001
                logger.debug("Error checking path %s in filesystem %d: %s", path, i, e)

        return None, None

    async def _cat_file(self, path: str, start=None, end=None, **kwargs: Any) -> bytes:
        """Get file contents."""
        logger.debug("Reading from path: %s", path)
        fs, _ = await self._get_matching_fs(path, **kwargs)

        if fs is None:
            raise FileNotFoundError(f"File not found: {path}")

        if fs is self:
            raise IsADirectoryError(f"Cannot read from directory: {path}")

        # Use the same path in the target filesystem
        return await fs._cat_file(path.lstrip("/"), start=start, end=end, **kwargs)

    async def _pipe_file(self, path: str, value, **kwargs: Any) -> None:
        """Write file contents.

        Writes to the first filesystem in the list.
        """
        logger.debug("Writing to path: %s", path)
        if not self.filesystems:
            raise RuntimeError("No filesystems available to write to")

        fs = self.filesystems[0]
        norm_path = path.lstrip("/")
        await fs._pipe_file(norm_path, value, **kwargs)

    async def _info(self, path: str, **kwargs: Any) -> FlatUnionInfo:
        """Get info about a path."""
        logger.debug("Getting info for path: %s", path)

        if not path or path == self.root_marker:
            num_fs = len(self.filesystems)
            return FlatUnionInfo(name="", size=0, type="directory", filesystems=num_fs)

        # Try to find the path in any filesystem
        fs, _ = await self._get_matching_fs(path, **kwargs)

        if fs is None:
            # Check if it might be a virtual directory
            if await self._isdir(path, **kwargs):
                return FlatUnionInfo(name=path.strip("/"), size=0, type="directory")

            raise FileNotFoundError(f"Path not found: {path}")

        if fs is self:
            return FlatUnionInfo(name="", size=0, type="directory")

        # Use the same path in the target filesystem
        norm_path = path.strip("/")
        info = await fs._info(norm_path, **kwargs)
        return FlatUnionInfo(
            name=norm_path,
            type=info.get("type", "file"),
            size=info.get("size", 0),
        )

    @overload
    async def _ls(
        self, path: str, detail: Literal[True] = ..., **kwargs: Any
    ) -> list[FlatUnionInfo]: ...

    @overload
    async def _ls(self, path: str, detail: bool, **kwargs: Any) -> list[str]: ...

    async def _ls(
        self,
        path: str,
        detail: bool = True,
        **kwargs: Any,
    ) -> list[FlatUnionInfo] | list[str]:
        """List contents of a path."""
        logger.debug("Listing path: %s", path)
        norm_path = path.rstrip("/").lstrip("/")
        # Find all filesystems that have contents at this path
        results = []
        seen_names = set()
        # Try listing this path in each filesystem
        for i, fs in enumerate(self.filesystems):
            try:
                # Check if the path exists in this filesystem
                exists = await fs._exists(norm_path, **kwargs) if norm_path else True
                if not exists:
                    continue

                listing = await fs._ls(norm_path, detail=True, **kwargs)  # Get detailed listings
                # Process each entry
                for entry in listing:
                    raw_name = entry["name"].strip("/")
                    if raw_name == norm_path:
                        full_name = norm_path
                    else:
                        basename = raw_name.rsplit("/", 1)[-1]
                        full_name = f"{norm_path}/{basename}" if norm_path else basename

                    # Skip duplicates (first filesystem wins)
                    if full_name not in seen_names:
                        seen_names.add(full_name)
                        entry_copy = entry.copy()
                        entry_copy["name"] = full_name
                        results.append(entry_copy)

            except Exception as e:  # noqa: BLE001
                msg = "Error listing path %s in filesystem %d: %s"
                logger.debug(msg, norm_path, i, e)

        # Special case for subdirectories of non-existent paths
        if not results and norm_path:
            # Check if we might have directories at a deeper level
            prefix = f"{norm_path}/"

            for i, fs in enumerate(self.filesystems):
                try:
                    # List the root to see if any entries start with our path
                    root_listing = await fs._ls("/", detail=True, **kwargs)
                    for entry in root_listing:
                        entry_path = entry.get("name", "").lstrip("/")

                        # Check if it's a subdirectory of our path
                        if entry_path.startswith(prefix):
                            next_part = entry_path[len(prefix) :].split("/", 1)[0]
                            full_name = f"{norm_path}/{next_part}"
                            if next_part and full_name not in seen_names:
                                seen_names.add(full_name)
                                results.append(
                                    FlatUnionInfo(
                                        name=full_name,
                                        type="directory",
                                        size=0,
                                    )
                                )
                except Exception as e:  # noqa: BLE001
                    logger.debug("Error checking subpaths in filesystem %d: %s", i, e)

        if not results and norm_path and not await self._isdir(path, **kwargs):
            # No results and not a directory
            raise FileNotFoundError(f"Directory not found: {path}")

        if detail:
            return results
        return [entry["name"] for entry in results]

    async def _exists(self, path: str, **kwargs: Any) -> bool:
        """Check if a path exists in any filesystem."""
        fs, _ = await self._get_matching_fs(path, **kwargs)
        return fs is not None

    async def _isdir(self, path: str, **kwargs: Any) -> bool:
        """Check if a path is a directory in any filesystem."""
        if not path or path == self.root_marker:
            return True

        norm_path = self._strip_protocol(path)

        # Check if the exact path exists as a directory in any filesystem
        for fs in self.filesystems:
            try:
                if await fs._exists(norm_path, **kwargs) and await fs._isdir(norm_path, **kwargs):
                    return True
            except Exception:  # noqa: BLE001
                pass

        # Check if any path starts with this prefix (virtual directory)
        prefix = f"{norm_path}/"
        for fs in self.filesystems:
            try:
                root_listing = await fs._ls("/", detail=False, **kwargs)
                for entry in root_listing:
                    entry_path = entry.lstrip("/")
                    if entry_path.startswith(prefix):
                        return True
            except Exception:  # noqa: BLE001
                pass

        return False

    async def _isfile(self, path: str, **kwargs: Any) -> bool:
        """Check if a path is a file in any filesystem."""
        try:
            fs, _ = await self._get_matching_fs(path, **kwargs)
            if fs is None or fs is self:
                return False

            norm_path = path.lstrip("/")
            return await fs._isfile(norm_path, **kwargs)
        except FileNotFoundError:
            return False

    async def _makedirs(self, path: str, exist_ok: bool = False, **kwargs: Any) -> None:
        """Create a directory and parents in the first filesystem."""
        logger.debug("Making directories: %s", path)
        if not self.filesystems:
            raise RuntimeError("No filesystems available to create directories in")

        fs = self.filesystems[0]
        norm_path = path.lstrip("/")
        await fs._makedirs(norm_path, exist_ok=exist_ok, **kwargs)

    async def _rm_file(self, path: str, **kwargs: Any) -> None:
        """Remove a file from any filesystem that contains it."""
        logger.debug("Removing file: %s", path)
        fs, _ = await self._get_matching_fs(path, **kwargs)

        if fs is None:
            raise FileNotFoundError(f"File not found: {path}")

        if fs is self:
            raise IsADirectoryError(f"Cannot remove directory: {path}")

        norm_path = path.lstrip("/")
        await fs._rm_file(norm_path, **kwargs)

    async def _rm(self, path: str, recursive: bool = False, **kwargs: Any) -> None:
        """Remove files or directories from any filesystem that contains them."""
        logger.debug("Removing path: %s (recursive=%s)", path, recursive)
        # Try each filesystem
        fs, _ = await self._get_matching_fs(path, **kwargs)
        if fs is None:
            raise FileNotFoundError(f"Path not found: {path}")

        if fs is self and not recursive:
            raise ValueError("Cannot remove root directory without recursive=True")

        if fs is self and recursive:
            # Special case: removing everything
            for fs_idx, fs in enumerate(self.filesystems):
                try:
                    await fs._rm("/", recursive=True, **kwargs)
                except Exception:
                    logger.exception("Error removing content from filesystem %d", fs_idx)
            return

        # Normal case: remove from specific filesystem
        norm_path = path.lstrip("/")
        await fs._rm(norm_path, recursive=recursive, **kwargs)

    async def _check_copy(
        self,
        source: AsyncFileSystem | None,
        path: str,
        previous: AsyncFileSystem | None,
        dst: str,
        size: int | None,
    ) -> None:
        """Check the visible destination. Merged folders have no single source."""
        target, _ = await self._get_matching_fs(dst)
        if target is None:
            raise FileNotFoundError(dst)
        copied = await target._info(dst)
        msg = f"Incomplete copy to {dst}"
        if source is None:
            if copied["type"] != "directory":
                raise OSError(msg)
            return
        if (
            target is not (previous or self.filesystems[0])
            or copied["type"] != "file"
            or (size is not None and copied.get("size") not in (None, size))
        ):
            raise OSError(msg)
        # A pre-existing file could still have the old bytes at the correct size.
        if previous is not None:
            if size is None or copied.get("size") is None:
                raise OSError(msg)
            block = 1024 * 1024
            for start in range(0, size, block):
                end = min(start + block, size)
                data = await source._cat_file(path, start=start, end=end)
                if len(data) != end - start or data != await target._cat_file(
                    dst, start=start, end=end
                ):
                    raise OSError(msg)

    async def _prepare_removal(
        self,
        paths: list[str],
        targets: list[str],
        maxdepth: int | None,
        batch_size: int | None,
    ) -> Callable[[], Awaitable[None]]:
        """Identify the owners before copying. A merged folder has no single owner."""
        import asyncio
        import os
        from pathlib import Path

        from fsspec.asyn import _run_coros_in_chunks

        from upathtools.filesystems.base.protocols import SupportsRmdir
        from upathtools.filesystems.base.wrapper import (
            _is_inside,
            _local_file,
            _parent,
            _resolve_identity,
        )

        async def run(
            coros: Sequence[Coroutine[Any, Any, Any]],
            *,
            return_exceptions: bool = False,
            nofiles: bool = True,
        ) -> list[Any]:
            """Run all in batches to the end, and only then raise the first error in their order."""
            results = await _run_coros_in_chunks(
                coros, batch_size=batch_size, return_exceptions=True, nofiles=nofiles
            )
            return results if return_exceptions else [_unwrap(result) for result in results]

        async def check_parents(parent: str) -> None:
            """A lower folder can be hidden by a file in a higher layer."""
            while parent:
                layer, _ = await self._get_matching_fs(parent)
                if layer is not None and not await layer._isdir(parent):
                    raise NotADirectoryError(parent)
                parent = _parent(parent)

        async def inspect_source(path: str) -> tuple[Any, ...]:
            seen: dict[tuple[str, Any, str], str] = {}  # where it resolves to: its own place
            file: AsyncFileSystem | None = None
            layers: list[AsyncFileSystem] = []  # the ones with a folder there
            size = None
            for fs in self.filesystems:
                try:
                    info = await fs._info(path)
                except FileNotFoundError:
                    continue
                directory = info["type"] == "directory"
                if directory and info.get("islink"):
                    msg = f"Cannot move directory symlink: {path}"
                    raise OSError(msg)
                identity = _resolve_identity(fs, path)
                # A symlink and its target resolve alike but are distinct entries.
                if identity in seen and (
                    file is None or _local_file(fs, path) == _local_file(file, path)
                ):
                    continue  # two layers sharing the same entry
                if file is not None or (not directory and layers):
                    msg = f"Cannot move shadowed path: {path}"
                    raise OSError(msg)
                seen[identity] = identity[2]
                if info.get("islink") and (local := _local_file(fs, path)) is not None:
                    # A link is an entry of its own: removing it leaves its target alone.
                    link = Path(local[1])
                    own = os.path.normcase(link.parent.resolve() / link.name)
                    seen[identity] = own.replace("\\", "/")
                if directory:
                    # Empty folders cannot disappear implicitly with their last child.
                    if (
                        maxdepth is None
                        and not isinstance(fs, SupportsRmdir)
                        and not await fs._ls(path)
                    ):
                        msg = f"Cannot remove source directory: {path}"
                        raise OSError(msg)
                    layers.append(fs)
                else:
                    file, size = fs, info.get("size")
            if not seen:
                raise FileNotFoundError(path)
            return seen, file, layers, size

        async def inspect_target(dst: str) -> tuple[Any, ...]:
            target, _ = await self._get_matching_fs(dst)
            is_dir = target is not None and await target._isdir(dst)
            destination = _resolve_identity(target or self.filesystems[0], dst)
            is_linked = (
                target is not None
                and not is_dir
                and destination[0] == "local"
                and (await asyncio.to_thread(os.stat, destination[2])).st_nlink > 1
            )
            return target, is_dir, destination, is_linked

        parents = {_parent(dst) for dst in targets} - set(targets)
        await run([check_parents(parent) for parent in sorted(parents)])
        # Their errors are raised in path order below, between the checks across paths
        found = await run([inspect_source(path) for path in paths], return_exceptions=True)
        existing = await run([inspect_target(dst) for dst in targets], return_exceptions=True)

        files: dict[str, AsyncFileSystem] = {}
        folders: dict[str, list[AsyncFileSystem]] = {}
        sources: dict[tuple[str, Any], set[str]] = {}
        entries: set[tuple[str, Any, str]] = set()
        destinations = set()
        checks: dict[str, tuple[AsyncFileSystem | None, str, int | None]] = {}
        for path, dst, source, previous in zip(paths, targets, found, existing, strict=True):
            seen, file, layers, size = _unwrap(source)
            if file is None:
                folders[path] = layers
            else:
                files[path] = file
            for (kind, storage, place), own in seen.items():
                # The same entry under two names, not a link next to what it points to
                if (kind, storage, own) in entries:
                    msg = f"Cannot move aliased source: {path}"
                    raise OSError(msg)
                entries.add((kind, storage, own))
                sources.setdefault((kind, storage), set()).add(place)

            target, is_dir, destination, is_linked = _unwrap(previous)
            if target is not None and is_dir != (path in folders):
                raise FileExistsError(dst)
            # A write through a hard link could change a source before we copy it.
            if is_linked:
                msg = f"Cannot overwrite hard-linked file: {dst}"
                raise OSError(msg)
            destinations.add(destination)
            if path in files or maxdepth is None:  # depth-limited moves keep all folders
                checks[path] = target, dst, size

        for kind, storage, place in destinations:
            names = sources.get((kind, storage), set())
            if place in names or _is_inside(place, names):
                msg = f"Cannot move {paths[0]} into itself"
                raise OSError(msg)
        if len(destinations) != len(targets):
            msg = "Cannot move onto the same files"
            raise OSError(msg)

        async def is_left(fs: AsyncFileSystem, path: str) -> bool:
            if not await fs._isdir(path):  # implicit folder, gone with its last file
                return False
            if not isinstance(fs, SupportsRmdir) or await fs._ls(path):
                msg = f"Cannot remove source directory: {path}"
                raise OSError(msg)
            return True

        async def remove() -> None:
            # Verify the entire copy before removing anything, including empty folders.
            copies = [
                self._check_copy(files.get(path), path, previous, dst, size)
                for path, (previous, dst, size) in checks.items()
            ]
            await run(copies, nofiles=False)  # reads the files that replaced others
            await run([fs._rm_file(path) for path, fs in files.items()])
            if maxdepth is not None:
                return
            # Children first, and each path in one layer after the other
            rounds: dict[tuple[int, int], list[tuple[Any, str]]] = {}
            for path, layers in reversed(folders.items()):
                for i, fs in enumerate(layers):
                    rounds.setdefault((-path.count("/"), i), []).append((fs, path))
            for _, places in sorted(rounds.items()):
                left = list(compress(places, await run([is_left(*place) for place in places])))
                # One at a time: without the GIL, a memory layer overlooks folders meanwhile
                for fs, path in left:
                    await fs._rmdir(path)
                kept = await run([fs._isdir(path) for fs, path in left])
                for _, path in compress(left, kept):
                    msg = f"Cannot remove source directory: {path}"
                    raise OSError(msg)

        return remove

    async def _mv(self, path1: str, path2: str, recursive: bool = False, **kwargs: Any) -> None:
        """Move a file or directory, but not into itself."""
        from upathtools.filesystems.base.wrapper import _checked_copy_and_remove, _move_paths

        move = _checked_copy_and_remove if isinstance(path1, str) else _move_paths
        await move(self, path1, path2, recursive=recursive, **kwargs)

    mv = sync_wrapper(_mv)

    async def _cp_file(self, path1: str, path2: str, **kwargs: Any) -> None:
        """Copy a file, possibly between filesystems."""
        logger.debug("Copying %s to %s", path1, path2)
        src_path = self._strip_protocol(path1)
        dst_path = self._strip_protocol(path2)
        # Find source filesystem
        src_fs, _src_idx = await self._get_matching_fs(src_path, **kwargs)
        if src_fs is None:
            raise FileNotFoundError(f"Source file not found: {path1}")
        if src_fs is self:
            raise IsADirectoryError(f"Source is a directory: {path1}")
        # Check if destination exists
        dst_fs, _dst_idx = await self._get_matching_fs(dst_path, **kwargs)
        # If destination doesn't exist, use first filesystem
        if dst_fs is None:
            if not self.filesystems:
                raise RuntimeError("No filesystems available to copy to")
            dst_fs = self.filesystems[0]
        # Handle copying between filesystems
        if src_fs is dst_fs:
            # Same filesystem
            await src_fs._cp_file(src_path, dst_path, **kwargs)
        else:
            from upathtools.filesystems.base.wrapper import _copy_between_filesystems

            await _copy_between_filesystems(src_fs, src_path, dst_fs, dst_path)


def create_flat_union_path(paths: Sequence[JoinablePathLike]) -> UPath:
    """Create a FlatUnionFileSystem from a list of paths.

    This function takes multiple paths, potentially from different filesystem types,
    and creates a flat union filesystem that presents their contents in a single
    merged view without protocol-specific directories.
    - In case of filename conflicts, the first filesystem (in the order provided) wins
    - Write operations default to the first filesystem in the list

    Args:
        paths: List of UPath objects or path-like objects

    Returns:
        UPath: A path object based on the FlatUnionFileSystem
    """
    flat_fs = FlatUnionFileSystem(filesystems=paths)
    p = UPath("flatunion://")
    p._fs_cached = flat_fs
    return p


if __name__ == "__main__":
    import asyncio

    from upath import UPath

    async def main() -> None:
        # Create test directories in memory
        from upathtools.filesystems import IsolatedMemoryFileSystem

        # Create two memory filesystems with different content
        mem1 = IsolatedMemoryFileSystem()
        mem1.mkdir("dir1")
        mem1.pipe("file1.txt", b"content from fs1")
        mem1.pipe("dir1/nested.txt", b"nested content from fs1")

        mem2 = IsolatedMemoryFileSystem()
        mem2.mkdir("dir2")
        mem2.pipe("file2.txt", b"content from fs2")
        mem2.pipe("dir2/nested.txt", b"nested content from fs2")

        # Create a flat union filesystem
        # flat_fs = FlatUnionFileSystem([mem1, mem2])

        # # Test listing the flat union
        # print("\nListing flat union contents:")
        # listing = await flat_fs._ls("/")
        # for item in listing:
        #     print(f"- {item['name']} ({item['type']})")

        # # Test file access
        # content = await flat_fs._cat_file("file1.txt")
        # print(f"\nContent of file1.txt: {content.decode()}")

        # content = await flat_fs._cat_file("file2.txt")
        # print(f"Content of file2.txt: {content.decode()}")

        # Test the helper function
        print("\nTesting the helper function:")
        path1 = UPath("memory://", fs=mem1)
        path2 = UPath("memory://", fs=mem2)
        print(list(path1.iterdir()))
        flat_path = create_flat_union_path([path1, path2])
        print(f"Created {flat_path}")

        print("\nContents via UPath:")
        for p in flat_path.iterdir():
            print(f"- {p.name}")

    asyncio.run(main())
