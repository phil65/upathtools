"""Helpers for async filesystem operations."""

import asyncio
from collections import OrderedDict
import glob
import logging
import os
import posixpath
import re
import threading
from typing import TYPE_CHECKING, Any, Literal, TypeGuard, overload
import weakref

from fsspec.asyn import AsyncFileSystem
from fsspec.implementations.local import LocalFileSystem
from fsspec.utils import glob_translate


if TYPE_CHECKING:
    from collections.abc import Callable, Mapping

    import fsspec
    from upath import UPath
    from upath.types import JoinablePathLike


logger = logging.getLogger(__name__)
DEFAULT_MAX_SIZE = 64_000
_GREP_BATCH_SIZE = 16


# Loop-bound async filesystems (see `is_loop_bound`), made per event loop: they only
# work on the loop they were created on. Per loop the most recently used ones are
# kept (LRU). Loops are held weakly; a filesystem that references its loop (an HTTP
# session) keeps it alive until a closed loop is noticed: then its entry is dropped.
# An entry holds the instance it is a copy of (None for a protocol) next to the copy: its
# key contains that instance's address, which must not be reused while the entry exists.
_LOOP_FS_CACHE_SIZE = 64
_loop_fs_cache: weakref.WeakKeyDictionary[
    asyncio.AbstractEventLoop, OrderedDict[str, tuple[AsyncFileSystem, AsyncFileSystem | None]]
] = weakref.WeakKeyDictionary()
_loop_fs_cache_lock = threading.Lock()
# fsspec's instance cache is per thread, not per loop: skipped. These options (and the
# loop) are decided by get_async_fs, whatever the path's storage options say.
_OWN_OPTIONS = ("asynchronous", "skip_instance_cache", "loop")


def _fs_for_loop(
    key: str, create: Callable[[], AsyncFileSystem], original: AsyncFileSystem | None = None
) -> AsyncFileSystem:
    """The async filesystem cached under `key` for the running event loop.

    `original` is the instance the filesystem is a copy of, kept alive with it.
    """
    loop = asyncio.get_running_loop()
    with _loop_fs_cache_lock:
        for cached_loop in [lp for lp in _loop_fs_cache if lp.is_closed()]:
            del _loop_fs_cache[cached_loop]
        cache = _loop_fs_cache.get(loop)
        if cache is None:
            cache = _loop_fs_cache[loop] = OrderedDict()
        if (entry := cache.get(key)) is not None:
            cache.move_to_end(key)
            return entry[0]
    fs = create()
    with _loop_fs_cache_lock:
        fs, _ = cache.setdefault(key, (fs, original))
        cache.move_to_end(key)
        while len(cache) > _LOOP_FS_CACHE_SIZE:
            cache.popitem(last=False)
        return fs


def _fs_for_protocol(protocol: str, storage_options: Mapping[str, Any]) -> AsyncFileSystem:
    """Async filesystem for a protocol, cached per running event loop."""
    from fsspec.utils import tokenize

    key = tokenize("protocol", protocol, _reveal(dict(storage_options)))
    return _fs_for_loop(key, lambda: _create_async_fs(protocol, storage_options))


def _reveal(value: Any) -> Any:
    """`value` with the content of each pydantic `SecretStr`: their texts are all the same.

    Only for `tokenize()`, which returns a hash.
    """
    match value:
        case _ if hasattr(type(value), "get_secret_value"):
            return type(value), value.get_secret_value()
        case dict():
            return {k: _reveal(v) for k, v in value.items()}
        case list() | tuple():
            return [_reveal(v) for v in value]
        case _:
            return value


def _fs_like(fs: AsyncFileSystem) -> AsyncFileSystem:
    """A copy of a loop-bound filesystem for the running loop, from its own arguments.

    One per instance: instances with equal arguments can differ (each sandbox filesystem
    without a sandbox id starts its own sandbox).

    A filesystem that can change later (mounts) implements `_update_loop_copy(copy)`. It is
    called every time, so that a copy made earlier follows the changes.
    """
    cls = type(fs)
    args = getattr(fs, "storage_args", ())
    options = {k: v for k, v in getattr(fs, "storage_options", {}).items() if k not in _OWN_OPTIONS}

    # The filesystems it combines or wraps (a union's mounts, a dirfs's target): the
    # loop-bound ones need their copies for this loop too. Not only for a new copy: the ones
    # in an existing copy follow the changes of their filesystems here.
    args, options = _for_running_loop(args), _for_running_loop(options)

    def create() -> AsyncFileSystem:
        return cls(*args, asynchronous=True, skip_instance_cache=True, **options)

    copy = _fs_for_loop(f"instance-{id(fs)}", create, original=fs)
    # looked up on the class: some filesystems pass unknown attributes to a wrapped one
    if update := getattr(cls, "_update_loop_copy", None):
        update(fs, copy)
    return copy


def _for_running_loop(value: Any) -> Any:
    """`value` with every loop-bound filesystem in it replaced by its copy for this loop.

    Looks into lists, tuples and dicts (a union's ``{name: fs}``, an overlay's layers).
    """
    import fsspec

    match value:
        case fsspec.AbstractFileSystem() if is_loop_bound(value):
            return _fs_like(value)
        case dict():
            return {k: _for_running_loop(v) for k, v in value.items()}
        case list() | tuple():
            return type(value)(_for_running_loop(v) for v in value)
        case _:
            return value


def _create_async_fs(protocol: str, storage_options: Mapping[str, Any]) -> AsyncFileSystem:
    from fsspec.registry import get_filesystem_class

    from upathtools.filesystems import AsyncLocalFileSystem

    if protocol in ("", "file", "local") and not storage_options:
        return AsyncLocalFileSystem()
    cls = get_filesystem_class(protocol)
    if issubclass(cls, AsyncFileSystem):
        options = {k: v for k, v in storage_options.items() if k not in _OWN_OPTIONS}
        return cls(asynchronous=True, skip_instance_cache=True, **options)
    return to_async_fs(cls(**storage_options))


async def get_async_fs(
    path_or_fs: JoinablePathLike | fsspec.AbstractFileSystem,
) -> AsyncFileSystem:
    """Get appropriate async filesystem for path.

    A filesystem instance is used itself (sync ones get an async wrapper, kept on the
    instance), never one that merely compares equal to it. A path bound to a filesystem
    instance (`fs.get_upath()`, a union or overlay path, a `UPath` whose `fs` was used)
    uses that instance too, unless it is loop-bound (see `is_loop_bound`): then a copy
    is made once per event loop from the instance's own arguments. Without a bound
    instance, the filesystem comes from the path's protocol and storage options, once
    per event loop for async filesystems.
    """
    import fsspec

    from upathtools.helpers import to_upath

    if isinstance(path_or_fs, fsspec.AbstractFileSystem):
        return to_async_fs(path_or_fs)

    path_obj = to_upath(path_or_fs)
    bound = getattr(path_obj, "_fs_cached", None)
    if bound is None:
        return _fs_for_protocol(path_obj.protocol, path_obj.storage_options)
    if is_loop_bound(bound):
        return _fs_like(bound)
    return to_async_fs(bound)


def is_loop_bound(fs: fsspec.AbstractFileSystem) -> bool:
    """Whether a filesystem instance only works on one event loop.

    Loop-bound: its coroutines use resources that belong to the event loop they were
    created or first used on (HTTP sessions and connection pools, SDK clients), so the
    instance can't be used from another loop. `get_async_fs` makes those once per
    event loop and uses every other filesystem instance as it is. Decided like this:

    - no working coroutines (a sync filesystem; `to_async_fs` runs it in threads): no
    - fsspec's `AsyncFileSystemWrapper` (runs a sync filesystem in threads): no
    - a `DirFileSystem` or an upathtools `WrapperFileSystem`: as the filesystem it wraps
    - a `loop_bound` attribute: its value. upathtools' in-process filesystems (local,
      package, file-based, ...) set it to False; union, flat union and overlay are
      loop-bound when one of their filesystems is.
    - any other async filesystem: yes (it may hold loop resources: assumed it does)
    """
    from fsspec.implementations.asyn_wrapper import AsyncFileSystemWrapper
    from fsspec.implementations.dirfs import DirFileSystem

    if not _has_async_impl(fs) or isinstance(fs, AsyncFileSystemWrapper):
        return False
    if isinstance(fs, DirFileSystem):
        return is_loop_bound(fs.fs)
    return bool(getattr(fs, "loop_bound", True))


def _has_async_impl(fs: fsspec.AbstractFileSystem) -> TypeGuard[AsyncFileSystem]:
    """Whether the filesystem's coroutine methods (`_cat_file`, ...) work.

    A `DirFileSystem` is an `AsyncFileSystem`, but over a sync filesystem its
    coroutines call methods the target doesn't have.
    """
    from fsspec.implementations.dirfs import DirFileSystem

    if not isinstance(fs, AsyncFileSystem):
        return False
    if isinstance(fs, DirFileSystem):
        return _has_async_impl(fs.fs)
    return True


@overload
def to_async_fs[T: AsyncFileSystem](fs: T, asynchronous: bool = True) -> T: ...


@overload
def to_async_fs(fs: fsspec.AbstractFileSystem, asynchronous: bool = True) -> AsyncFileSystem: ...


def to_async_fs(fs: fsspec.AbstractFileSystem, asynchronous: bool = True) -> AsyncFileSystem:
    """Convert a sync filesystem to async if needed.

    If the filesystem is already async, it is returned unchanged.
    Otherwise, it is wrapped in a WrapperFileSystem (one per instance: fsspec's instance
    cache would hand out one wrapper for all instances that compare equal).

    Args:
        fs: The filesystem to convert
        asynchronous: Value for the asynchronous flag (needed for DirFileSystem compatibility)
    """
    from upathtools.filesystems.base import WrapperFileSystem

    if _has_async_impl(fs):
        return fs
    attr = "_upathtools_async_wrapper" if asynchronous else "_upathtools_sync_wrapper"
    # Not fs.__dict__: fsspec's CachingFileSystem answers that with a read-only copy
    attributes = object.__getattribute__(fs, "__dict__")
    wrapper = attributes.get(attr)
    if wrapper is None:
        wrapper = WrapperFileSystem(fs, asynchronous=asynchronous, skip_instance_cache=True)
        wrapper = attributes.setdefault(attr, wrapper)
    return wrapper


async def is_directory(
    fs: AsyncFileSystem,
    path: str | dict[str, Any],
    *,
    entry_type: str | None = None,
) -> bool:
    """Smart directory detection that trusts filesystem metadata when available.

    Args:
        fs: Async filesystem instance
        path: Path string or fsspec info dict (from fs.info() or fs.ls(detail=True))
        entry_type: Optional type info (deprecated, pass dict instead)

    Returns:
        True if path is a directory, False otherwise
    """
    if isinstance(path, dict):
        entry_type = path.get("type")
        path = path["name"]
    if entry_type == "directory":
        return True
    if entry_type == "file":
        return False
    return await fs._isdir(path)


def is_directory_sync(
    fs: fsspec.AbstractFileSystem,
    path: str | dict[str, Any],
    *,
    entry_type: str | None = None,
) -> bool:
    """Smart directory detection that trusts filesystem metadata when available (sync version).

    Args:
        fs: Filesystem instance
        path: Path string or fsspec info dict (from fs.info() or fs.ls(detail=True))
        entry_type: Optional type info (deprecated, pass dict instead)

    Returns:
        True if path is a directory, False otherwise
    """
    if isinstance(path, dict):
        entry_type = path.get("type")
        path = path["name"]
    if entry_type == "directory":
        return True
    if entry_type == "file":
        return False
    return fs.isdir(path)


@overload
async def read_path(
    path: JoinablePathLike,
    mode: Literal["rt"] = "rt",
    encoding: str = ...,
) -> str: ...


@overload
async def read_path(path: JoinablePathLike, mode: Literal["rb"], encoding: str = ...) -> bytes: ...


async def read_path(
    path: JoinablePathLike,
    mode: Literal["rt", "rb"] = "rt",
    encoding: str = "utf-8",
) -> str | bytes:
    """Read file content asynchronously when possible.

    Args:
        path: Path to read
        mode: Read mode ("rt" for text, "rb" for binary)
        encoding: File encoding for text files

    Returns:
        File content as string or bytes depending on mode
    """
    from upathtools.helpers import to_upath

    path_obj = to_upath(path)
    fs = await get_async_fs(path_obj)
    data = await fs._cat_file(path_obj.path)
    return data if mode == "rb" else data.decode(encoding)


@overload
async def read_folder(
    path: JoinablePathLike,
    *,
    pattern: str = "**/*",
    recursive: bool = True,
    include_dirs: bool = False,
    exclude: list[str] | None = None,
    max_depth: int | None = None,
    mode: Literal["rt"] = "rt",
    encoding: str = "utf-8",
    load_parallel: bool = False,
    chunk_size: int = 50,
) -> Mapping[str, str]: ...


@overload
async def read_folder(
    path: JoinablePathLike,
    *,
    pattern: str = "**/*",
    recursive: bool = True,
    include_dirs: bool = False,
    exclude: list[str] | None = None,
    max_depth: int | None = None,
    mode: Literal["rb"],
    encoding: str = "utf-8",
    load_parallel: bool = False,
    chunk_size: int = 50,
) -> Mapping[str, bytes]: ...


async def read_folder(
    path: JoinablePathLike,
    *,
    pattern: str = "**/*",
    recursive: bool = True,
    include_dirs: bool = False,
    exclude: list[str] | None = None,
    max_depth: int | None = None,
    mode: Literal["rt", "rb"] = "rt",
    encoding: str = "utf-8",
    load_parallel: bool = True,
    chunk_size: int = 50,
) -> Mapping[str, str | bytes]:
    """Asynchronously read files in a folder matching a pattern.

    Args:
        path: Base directory to read from
        pattern: Glob pattern to match files against (e.g. "**/*.py" for Python files)
        recursive: Whether to search subdirectories
        include_dirs: Whether to include directories in results
        exclude: List of patterns to exclude (uses fnmatch against relative paths)
        max_depth: Maximum directory depth for recursive search
        mode: Read mode ("rt" for text, "rb" for binary)
        encoding: File encoding for text mode
        load_parallel: Whether to load files concurrently
        chunk_size: Number of files to load in parallel when load_parallel=True

    Returns:
        Mapping of relative paths to file contents

    Raises:
        FileNotFoundError: If base path doesn't exist
    """
    fs, root, matches = await _glob_matches(
        path,
        pattern=pattern,
        recursive=recursive,
        include_dirs=include_dirs,
        exclude=exclude,
        max_depth=max_depth,
    )
    is_local = isinstance(fs, LocalFileSystem)
    files = [(p, _relative(p, root, is_local)) for p, info in matches if not _is_dir(info)]

    async def read_one(file_path: str) -> str | bytes:
        data = await fs._cat_file(file_path)
        return data if mode == "rb" else data.decode(encoding)

    result: dict[str, str | bytes] = {}
    if load_parallel:
        # At most chunk_size reads at a time; one failing file doesn't drop others
        semaphore = asyncio.Semaphore(max(chunk_size, 1))

        async def bounded(file_path: str) -> str | bytes:
            async with semaphore:
                return await read_one(file_path)

        contents = await asyncio.gather(*(bounded(p) for p, _ in files), return_exceptions=True)
        for (_, rel_path), content in zip(files, contents, strict=True):
            if isinstance(content, BaseException):
                if not isinstance(content, Exception):
                    raise content
                logger.warning("Failed to read %s: %s", rel_path, content)
            else:
                result[rel_path] = content
    else:
        for file_path, rel_path in files:
            try:
                result[rel_path] = await read_one(file_path)
            except Exception as e:  # noqa: BLE001
                logger.warning("Failed to read %s: %s", rel_path, e)
    return result


def _is_dir(info: Mapping[str, Any]) -> bool:
    return info.get("type") == "directory"


def _relative(path: str, root: str, is_local: bool) -> str:
    """Path relative to root (OS separators for local paths, like os.path.relpath)."""
    prefix = root.rstrip("/") + "/"
    rel = path[len(prefix) :] if path.startswith(prefix) else path.lstrip("/")
    return os.path.normpath(rel) if is_local else rel


async def _glob_below(
    fs: AsyncFileSystem, root: str, pattern: str, *, max_depth: int | None = None
) -> dict[str, dict[str, Any]]:
    """Glob relative to a root whose own name may contain wildcard characters (`app/[id]`)."""
    if not glob.has_magic(root):
        return await fs._glob(f"{root.rstrip('/')}/{pattern}", maxdepth=max_depth, detail=True)
    # fs._glob with an escaped root would search everything next to the root as well
    if "**" in pattern:
        above = pattern[: pattern.index("**")].count("/")
        depth = None if max_depth is None else above + max_depth
    else:
        depth = pattern.rstrip("/").count("/") + 1
    stripped = fs._strip_protocol(root)
    root = (stripped if isinstance(stripped, str) else stripped[0]).rstrip("/")
    found = await fs._find(root, maxdepth=depth, withdirs=True, detail=True)
    regex = re.compile(glob_translate(f"{glob.escape(root)}/{pattern}"))
    dirs_with_slash = pattern.endswith("/") or pattern.rsplit("/", maxsplit=1)[-1] == "**"
    return {
        path: info
        for path, info in sorted(found.items())
        if regex.match(f"{path}/" if dirs_with_slash and _is_dir(info) else path)
    }


async def _glob_matches(
    path: JoinablePathLike,
    *,
    pattern: str,
    recursive: bool,
    include_dirs: bool,
    exclude: list[str] | None,
    max_depth: int | None,
) -> tuple[AsyncFileSystem, str, list[tuple[str, dict[str, Any]]]]:
    """Glob below a path on its own filesystem (protocol and storage options kept)."""
    from fnmatch import fnmatch

    from upathtools.helpers import to_upath

    base_path = to_upath(path)
    fs = await get_async_fs(base_path)
    stripped = fs._strip_protocol(base_path.path)
    root = stripped if isinstance(stripped, str) else stripped[0]
    if not await fs._exists(root):
        msg = f"Path does not exist: {path}"
        raise FileNotFoundError(msg)
    if not recursive:
        # Only the folder itself: drop recursive wildcards from the pattern
        pattern = "/".join(part for part in pattern.split("/") if part != "**") or "*"
        max_depth = None
    found = await _glob_below(fs, root, pattern, max_depth=max_depth)
    matches: list[tuple[str, dict[str, Any]]] = []
    for file_path, info in found.items():
        if file_path.rstrip("/") == root.rstrip("/"):
            continue
        rel_path = _relative(file_path, root, is_local=False)
        if exclude and any(fnmatch(rel_path, pat) for pat in exclude):
            continue
        if _is_dir(info) and not include_dirs:
            continue
        matches.append((file_path, dict(info)))
    return fs, root, matches


@overload
async def list_files(
    path: JoinablePathLike,
    *,
    pattern: str = "**/*",
    recursive: bool = True,
    include_dirs: bool = False,
    exclude: list[str] | None = None,
    max_depth: int | None = None,
    detail: Literal[False] = False,
) -> list[UPath]: ...


@overload
async def list_files(
    path: JoinablePathLike,
    *,
    pattern: str = "**/*",
    recursive: bool = True,
    include_dirs: bool = False,
    exclude: list[str] | None = None,
    max_depth: int | None = None,
    detail: Literal[True] = ...,
) -> list[dict[str, Any]]: ...


async def list_files(
    path: JoinablePathLike,
    *,
    pattern: str = "**/*",
    recursive: bool = True,
    include_dirs: bool = False,
    exclude: list[str] | None = None,
    max_depth: int | None = None,
    detail: bool = False,
) -> list[UPath] | list[dict[str, Any]]:
    """List files in a folder matching a pattern.

    Args:
        path: Base directory to read from
        pattern: Glob pattern to match files against (e.g. "**/*.py" for Python files)
        recursive: Whether to search subdirectories
        include_dirs: Whether to include directories in results
        exclude: List of patterns to exclude (uses fnmatch against relative paths)
        max_depth: Maximum directory depth for recursive search
        detail: Include file details in the result

    Returns:
        List of UPath objects for matching files

    Raises:
        FileNotFoundError: If base path doesn't exist
    """
    from upathtools.helpers import to_upath

    _, _, matches = await _glob_matches(
        path,
        pattern=pattern,
        recursive=recursive,
        include_dirs=include_dirs,
        exclude=exclude,
        max_depth=max_depth,
    )
    if detail:
        return [
            {**info, "name": posixpath.basename(file_path.rstrip("/")), "path": file_path}
            for file_path, info in matches
        ]
    base_path = to_upath(path)
    return [base_path.with_segments(file_path) for file_path, _ in matches]


async def read_folder_as_text(
    path: JoinablePathLike,
    *,
    pattern: str = "**/*",
    recursive: bool = True,
    include_dirs: bool = False,
    exclude: list[str] | None = None,
    max_depth: int | None = None,
    encoding: str = "utf-8",
    load_parallel: bool = True,
    chunk_size: int = 50,
) -> str:
    """Read files in a folder and combine them into a single text document.

    The output format is a markdown-style document where each file's content
    is preceded by a header containing the filename.

    Args:
        path: Base directory to read from
        pattern: Glob pattern to match files against (e.g. "**/*.py" for Python files)
        recursive: Whether to search subdirectories
        include_dirs: Whether to include directories in results
        exclude: List of patterns to exclude (uses fnmatch against relative paths)
        max_depth: Maximum directory depth for recursive search
        encoding: File encoding for text files
        load_parallel: Whether to load files concurrently
        chunk_size: Number of files to load in parallel when load_parallel=True

    Returns:
        A text document containing all file contents with headers

    Example:
        ```python
        text = await read_folder_as_text("src", pattern="**/*.py")
        # Returns:
        # # Content of src/main.py
        # def main():
        #     ...
        #
        # # Content of src/utils.py
        # def helper():
        #     ...
        # ```
    """
    file_contents = await read_folder(
        path,
        pattern=pattern,
        recursive=recursive,
        include_dirs=include_dirs,
        exclude=exclude,
        max_depth=max_depth,
        mode="rt",
        encoding=encoding,
        load_parallel=load_parallel,
        chunk_size=chunk_size,
    )

    result_parts: list[str] = []
    for rel_path, content in sorted(file_contents.items()):
        assert isinstance(content, str), "Expected string content in text mode"
        result_parts.extend([
            f"# Content of {rel_path}",
            "",
            content.rstrip(),
            "",
            "",  # Extra newline for separation
        ])

    return "\n".join(result_parts).rstrip() + "\n"


async def fsspec_grep(
    fs: AsyncFileSystem,
    pattern: str,
    path: str,
    *,
    file_pattern: str = "**/*",
    case_sensitive: bool = False,
    max_matches: int = 100,
    max_output_bytes: int = DEFAULT_MAX_SIZE,
    context_lines: int = 0,
) -> dict[str, Any]:
    """Execute grep using fsspec filesystem (Python implementation).

    Args:
        fs: FSSpec filesystem instance
        pattern: Regex pattern to search for
        path: Base directory to search in, or a glob pattern for several of them
        file_pattern: Glob pattern to filter files
        case_sensitive: Whether search is case-sensitive
        max_matches: Maximum total matches across all files
        max_output_bytes: Maximum total output bytes
        context_lines: Number of context lines before/after match

    Returns:
        Dictionary with matches grouped by file
    """
    try:
        flags = 0 if case_sensitive else re.IGNORECASE
        regex = re.compile(pattern, flags)
    except re.error as e:
        return {"error": f"Invalid regex pattern: {e}"}

    try:
        matches: dict[str, list[dict[str, Any]]] = {}
        total_matches = 0
        total_bytes = 0

        if glob.has_magic(path) and not await fs._exists(path):
            file_infos = await fs._glob(f"{path.rstrip('/')}/{file_pattern}", detail=True)
        else:
            file_infos = await _glob_below(fs, path, file_pattern)
        file_paths = [
            p
            for p, info in file_infos.items()
            if not await is_directory(fs, p, entry_type=info.get("type"))
        ]

        async def read(file_path: str) -> bytes | Exception:
            try:
                return await fs._cat_file(file_path)
            except Exception as e:  # noqa: BLE001
                return e

        # Fetch a batch of files concurrently, scan in order, stop at the limits
        batch_size = getattr(fs, "batch_size", None) or _GREP_BATCH_SIZE
        for start_idx in range(0, len(file_paths), batch_size):
            if total_matches >= max_matches or total_bytes >= max_output_bytes:
                break
            batch = file_paths[start_idx : start_idx + batch_size]
            contents = await asyncio.gather(*(read(p) for p in batch))
            for file_path, content in zip(batch, contents, strict=True):
                if total_matches >= max_matches or total_bytes >= max_output_bytes:
                    break
                if isinstance(content, Exception):
                    logger.debug("Error reading file %r during grep: %s", file_path, content)
                    continue
                # Skip binary files
                if b"\x00" in content[:8192]:
                    continue

                text = content.decode("utf-8", errors="replace")
                lines = text.splitlines()

                file_matches: list[dict[str, Any]] = []
                for line_num, line in enumerate(lines, 1):
                    if total_matches >= max_matches or total_bytes >= max_output_bytes:
                        break

                    if regex.search(line):
                        file_info: dict[str, Any] = {
                            "line_number": line_num,
                            "content": line.rstrip(),
                        }
                        if context_lines > 0:
                            start = max(0, line_num - 1 - context_lines)
                            end = min(len(lines), line_num + context_lines)
                            file_info["context_before"] = lines[start : line_num - 1]
                            file_info["context_after"] = lines[line_num:end]

                        file_matches.append(file_info)
                        total_matches += 1
                        total_bytes += len(line.encode("utf-8"))

                if file_matches:
                    matches[file_path] = file_matches

        was_truncated = total_matches >= max_matches or total_bytes >= max_output_bytes
    except Exception as e:
        logger.exception("Error in fsspec grep")
        return {"error": f"Grep failed: {e}"}
    else:
        return {
            "matches": matches,
            "match_count": total_matches,
            "was_truncated": was_truncated,
        }


if __name__ == "__main__":
    from pprint import pprint

    async def main() -> None:
        # Test with current directory
        files = await read_folder(
            ".",
            pattern="**/*.py",
            recursive=True,
            exclude=["__pycache__/*", "*.pyc"],
            max_depth=4,
            load_parallel=True,
        )
        print("\nFound files:")
        pprint(list(files.keys()))

        print("\nFirst file content:")
        first_file = next(iter(files))
        print(f"\n{first_file}:")
        print(files[first_file][:500] + "...")  # Show first 500 chars

    asyncio.run(main())
