"""`open()` for writing on filesystems that write whole files."""

import contextlib
import io
from typing import Any

from fsspec.asyn import AsyncFileSystem
from fsspec.spec import AbstractFileSystem

from upathtools.filesystems.base.file_objects import BufferedWriter


class BufferedWriteFileSystem(AsyncFileSystem):
    """An `AsyncFileSystem` whose `open()` writes through `_pipe_file`.

    fsspec's default file object needs an upload implementation of the filesystem and
    drops what is written to it without one.
    """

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
