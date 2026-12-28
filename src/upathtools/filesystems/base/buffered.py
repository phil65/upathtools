"""`open()` for writing on filesystems that write whole files."""

import contextlib
from glob import has_magic
import io
import os
import re
from typing import Any

from fsspec.asyn import AsyncFileSystem
from fsspec.implementations.local import trailing_sep
from fsspec.spec import AbstractBufferedFile, AbstractFileSystem
from fsspec.utils import other_paths

from upathtools.filesystems.base.file_objects import BufferedWriter
from upathtools.filesystems.base.rooted import check_found_name


class BufferedWriteFileSystem(AsyncFileSystem):
    """An `AsyncFileSystem` whose `open()` writes through `_pipe_file`.

    fsspec's default file object needs an upload implementation of the filesystem and
    drops what is written to it without one.
    """

    def _read_size(self, path: str, block_size: int | None) -> tuple[int, bytes | None]:
        """Get the byte length and, if already read, the file contents."""
        size = self.size(path)
        if block_size in (None, "default"):
            block_size = AbstractBufferedFile.DEFAULT_BLOCK_SIZE
        # A section's size can exclude its heading, a model's can count fields, etc.
        # For large files verify EOF with a range spanning the reported end.
        if (
            size is not None
            and size > block_size
            and len(self.cat_file(path, start=size - 1, end=size + 1)) == 1
        ):
            return size, None
        data = self.cat_file(path)
        return len(data), data

    def _open(
        self,
        path: str,
        mode: str = "rb",
        block_size: int | None = None,
        autocommit: bool = True,
        cache_options: dict[str, Any] | None = None,
        **kwargs: Any,
    ) -> Any:
        default = super()._open
        # A second base class (s3fs, LocalFileSystem) can bring its own file objects
        has_own = getattr(default, "__func__", None) is not AbstractFileSystem._open
        if not has_own and mode == "rb" and kwargs.get("size") is None:
            kwargs["size"], data = self._read_size(path, block_size)
            # Seed fsspec's cache unless the caller configured their own.
            if (
                data is not None
                and not cache_options
                and "cache_type" not in kwargs
                and "trim" not in kwargs
            ):
                kwargs["cache_type"] = "all"
                cache_options = {"data": data}
        if has_own or mode not in ("wb", "ab", "xb"):
            return default(
                path,
                mode=mode,
                block_size=block_size,
                autocommit=autocommit,
                cache_options=cache_options,
                **kwargs,
            )
        if type(self)._pipe_file is AsyncFileSystem._pipe_file:
            msg = f"{type(self).__name__} is read-only"
            raise NotImplementedError(msg)
        buffer = io.BytesIO()
        if mode == "xb":
            if self.exists(path):
                raise FileExistsError(path)
            kwargs["mode"] = "create"  # checked again by the filesystems that support it
        elif mode == "ab":
            with contextlib.suppress(FileNotFoundError):  # append creates the file
                buffer.write(self.cat_file(path))
        return BufferedWriter(buffer, self, path, autocommit=autocommit, **kwargs)

    async def _expand_path(self, path: str | list[str], *args: Any, **kwargs: Any) -> list[str]:
        """Expand paths, for copies above all: what is found has to stay below its folder."""
        expanded = await super()._expand_path(path, *args, **kwargs)
        paths = [path] if isinstance(path, str) else path
        given = {self._strip_protocol(p).strip("/") for p in paths}
        # Of a pattern, the folders before the first wildcard
        fixed = {re.split(r"[*?\[]", p)[0].rpartition("/")[0] for p in given}
        folders = sorted((given | fixed) - {""}, key=len, reverse=True)
        for name in expanded:
            found = name.strip("/")
            if found not in given and (".." in found or "%" in found or os.name == "nt"):
                folder = next((f for f in folders if found.startswith(f"{f}/")), "")
                check_found_name(found.removeprefix(folder))
        return expanded

    async def _copy(
        self,
        path1: str | list[str],
        path2: str | list[str],
        recursive: bool = False,
        on_error: str | None = None,
        maxdepth: int | None = None,
        batch_size: int | None = None,
        **kwargs: Any,
    ) -> None:
        """Copy a tree in directory order, keeping fsspec's destination naming."""
        from upathtools.filesystems.base.wrapper import _copy_directories_first

        default = super()._copy
        has_own = getattr(default, "__func__", None) is not AsyncFileSystem._copy
        if has_own or not recursive or not isinstance(path1, str) or not isinstance(path2, str):
            await default(
                path1,
                path2,
                recursive=recursive,
                on_error=on_error,
                maxdepth=maxdepth,
                batch_size=batch_size,
                **kwargs,
            )
            return
        # Keep directories even with maxdepth: files below them need their parents.
        paths = await self._expand_path(path1, recursive=True, maxdepth=maxdepth)
        into = (
            len(paths) == 1
            if has_magic(path1)
            else not trailing_sep(path1) and (trailing_sep(path2) or await self._isdir(path2))
        )
        await _copy_directories_first(
            self,
            paths,
            other_paths(paths, path2, exists=into),
            batch_size=batch_size or self.batch_size,
            on_error=on_error,
            # A folder whose content is too deep has no copied child to create it: object
            # stores and copies between mounts can't copy it, and fsspec leaves it out
            skip_missing_dirs=on_error is None and maxdepth is not None,
            **kwargs,
        )
