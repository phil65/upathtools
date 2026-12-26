"""Base File objects."""

import asyncio
import contextlib
import io
from typing import (
    IO,
    TYPE_CHECKING,
    Any,
    Literal,
    Protocol,
    Required,
    Self,
    TypedDict,
    runtime_checkable,
)


if TYPE_CHECKING:
    from collections.abc import Buffer, Callable

    from fsspec.asyn import AsyncFileSystem
    from fsspec.spec import AbstractFileSystem
    from upath import UPath

    from upathtools.async_upath import AsyncUPath


class FileInfo(TypedDict):
    """Info dict for Markdown filesystem paths."""

    name: Required[str]
    type: Required[Literal["file", "directory", "other", "link"]]


@runtime_checkable
class AsyncReadable(Protocol):
    """Protocol for async readable file-like objects."""

    async def read(self, size: int = -1) -> bytes: ...
    async def close(self) -> None: ...


@runtime_checkable
class AsyncWritable(Protocol):
    """Protocol for async writable file-like objects."""

    async def write(self, data: bytes) -> int: ...
    async def flush(self) -> None: ...
    async def close(self) -> None: ...


@runtime_checkable
class AsyncSeekable(Protocol):
    """Protocol for async seekable file-like objects."""

    def seek(self, offset: int, whence: int = 0) -> int: ...
    def tell(self) -> int: ...


class AsyncFile:
    """Simple asynchronous writer that buffers and writes on close.

    This is a write-only file object for filesystems that support `_pipe_file`.
    For read support, use `AsyncBufferedFile` instead.
    """

    def __init__(self, fs: AsyncFileSystem, path: str, **kwargs: Any) -> None:
        """Initialize the writer.

        Args:
            fs: AsyncFileSystem instance
            path: Path to write to
            **kwargs: Additional arguments to pass to _pipe_file
        """
        self.fs = fs
        self.path = path
        self.buffer = io.BytesIO()
        self.kwargs = kwargs
        self.closed = False

    async def write(self, data: bytes) -> int:
        """Write data to the buffer.

        Args:
            data: Data to write
        """
        return self.buffer.write(data)

    async def close(self) -> None:
        """Close the writer and write content to the file."""
        if not self.closed:
            self.closed = True
            content = self.buffer.getvalue()
            await self.fs._pipe_file(self.path, content, **self.kwargs)
            self.buffer.close()

    def __aenter__(self) -> AsyncFile:
        """Enter the context manager."""
        return self

    async def __aexit__(self, exc_type: object, exc_val: object, exc_tb: object) -> None:
        """Exit the context manager and close the writer."""
        await self.close()


class AsyncBufferedFile:
    """Unified async file object for filesystems using _cat_file/_pipe_file.

    This class provides a complete async file interface that works with any
    AsyncFileSystem implementing `_cat_file` and `_pipe_file` methods.

    Note: This implementation buffers the entire file content in memory.
    For true streaming/partial read support, the underlying filesystem
    must provide native streaming APIs.
    """

    def __init__(
        self,
        fs: AsyncFileSystem,
        path: str,
        mode: str = "rb",
        **kwargs: Any,
    ) -> None:
        """Initialize async buffered file.

        Args:
            fs: AsyncFileSystem instance with _cat_file/_pipe_file methods
            path: File path
            mode: File open mode ('rb', 'wb', 'r+b', 'ab')
            **kwargs: Additional options passed to _cat_file/_pipe_file
        """
        self.fs = fs
        self.path = path
        self.mode = mode
        self.kwargs = kwargs
        self._buffer = io.BytesIO()
        self._closed = False
        self._loaded = False
        self._dirty = "w" in mode or "x" in mode
        self._writes = 0

    async def _ensure_loaded(self) -> None:
        """Load file content into buffer if not already loaded."""
        if self._loaded:
            return
        if "x" in self.mode:
            if await self.fs._exists(self.path):
                raise FileExistsError(self.path)
            self._dirty = True
        elif "w" in self.mode:
            # Write modes truncate existing content; do not load it.
            self._dirty = True
        elif "r" in self.mode or "a" in self.mode:
            try:
                content = await self.fs._cat_file(self.path, **self.kwargs)
            except FileNotFoundError:
                if "a" not in self.mode:
                    raise
                # Append on a missing file creates it on flush/close.
                self._dirty = True
            else:
                self._buffer = io.BytesIO(content)
                if "a" in self.mode:
                    self._buffer.seek(0, 2)  # Seek to end for append
        self._loaded = True

    def readable(self) -> bool:
        """Check if file is readable."""
        return "r" in self.mode or "+" in self.mode

    def writable(self) -> bool:
        """Check if file is writable."""
        return "w" in self.mode or "a" in self.mode or "x" in self.mode or "+" in self.mode

    def seekable(self) -> bool:
        """Check if file is seekable."""
        return True

    @property
    def closed(self) -> bool:
        """Check if file is closed."""
        return self._closed

    def tell(self) -> int:
        """Get current buffer position."""
        if self._closed:
            msg = "I/O operation on closed file"
            raise ValueError(msg)
        return self._buffer.tell()

    def seek(self, offset: int, whence: int = 0) -> int:
        """Seek to position in buffer.

        Args:
            offset: Position offset
            whence: Reference point (0=start, 1=current, 2=end)
        """
        if self._closed:
            msg = "I/O operation on closed file"
            raise ValueError(msg)
        return self._buffer.seek(offset, whence)

    async def read(self, size: int = -1) -> bytes:
        """Read data from file.

        Args:
            size: Number of bytes to read (-1 for all)
        """
        if self._closed:
            msg = "I/O operation on closed file"
            raise ValueError(msg)
        if not self.readable():
            msg = "File not open for reading"
            raise io.UnsupportedOperation(msg)

        await self._ensure_loaded()
        return self._buffer.read(size)

    async def readline(self, size: int = -1) -> bytes:
        """Read a single line from file.

        Args:
            size: Maximum bytes to read (-1 for unlimited)
        """
        if self._closed:
            msg = "I/O operation on closed file"
            raise ValueError(msg)
        if not self.readable():
            msg = "File not open for reading"
            raise io.UnsupportedOperation(msg)

        await self._ensure_loaded()
        return self._buffer.readline(size)

    async def readlines(self, hint: int = -1) -> list[bytes]:
        """Read all lines from file.

        Args:
            hint: Approximate number of bytes to read (-1 for all)
        """
        if self._closed:
            msg = "I/O operation on closed file"
            raise ValueError(msg)
        if not self.readable():
            msg = "File not open for reading"
            raise io.UnsupportedOperation(msg)

        await self._ensure_loaded()
        return self._buffer.readlines(hint)

    async def write(self, data: bytes) -> int:
        """Write data to buffer.

        Args:
            data: Data to write
        """
        if self._closed:
            msg = "I/O operation on closed file"
            raise ValueError(msg)
        if not self.writable():
            msg = "File not open for writing"
            raise io.UnsupportedOperation(msg)

        await self._ensure_loaded()
        if "a" in self.mode:  # appends wherever the position is
            self._buffer.seek(0, 2)
        written = self._buffer.write(data)
        self._dirty = True
        self._writes += 1
        return written

    async def writelines(self, lines: list[bytes]) -> None:
        """Write multiple lines to buffer.

        Args:
            lines: Lines to write
        """
        for line in lines:
            await self.write(line)

    async def flush(self) -> None:
        """Flush buffer contents to remote file."""
        if self._closed:
            return
        if self.writable() and self._dirty:
            content = self._buffer.getvalue()
            writes = self._writes
            await self.fs._pipe_file(self.path, content, **self.kwargs)
            if self._writes == writes:  # nothing was written during the upload
                self._dirty = False

    async def close(self) -> None:
        """Close file, flushing if writable."""
        if not self._closed:
            if self.writable():
                await self.flush()
            self._buffer.close()
            self._closed = True

    async def __aenter__(self) -> Self:
        """Enter async context manager."""
        return self

    async def __aexit__(self, exc_type: object, exc_val: object, exc_tb: object) -> None:
        """Exit async context manager."""
        await self.close()

    def __repr__(self) -> str:
        return f"<AsyncBufferedFile path={self.path!r} mode={self.mode!r} closed={self._closed}>"


class _AppendBuffer(io.BytesIO):
    def write(self, data: Buffer) -> int:
        self.seek(0, 2)
        return super().write(data)


class _AsyncTextFile:
    """Text I/O over a loaded async buffer, using Python's text codecs.

    Like AsyncBufferedFile, this buffers the whole file. Backend operations stay
    asynchronous; decoding, newline translation and text positions use TextIOWrapper.
    """

    def __init__(
        self,
        raw: AsyncBufferedFile,
        mode: str,
        encoding: str | None,
        errors: str | None,
        newline: str | None,
    ) -> None:
        self._raw = raw
        self.mode = mode
        if "a" in mode:
            raw._buffer = _AppendBuffer(raw._buffer.getvalue())
            raw._buffer.seek(0, 2)
        self._text = io.TextIOWrapper(raw._buffer, encoding, errors, newline)

    @property
    def encoding(self) -> str:
        return self._text.encoding

    @property
    def errors(self) -> str | None:
        return self._text.errors

    @property
    def closed(self) -> bool:
        return self._text.closed

    def readable(self) -> bool:
        return self._text.readable() and self._raw.readable()

    def writable(self) -> bool:
        return self._text.writable() and self._raw.writable()

    def seekable(self) -> bool:
        return self._text.seekable()

    def tell(self) -> int:
        return self._text.tell()

    def seek(self, offset: int, whence: int = 0) -> int:
        return self._text.seek(offset, whence)

    def _check_readable(self) -> None:
        if self.closed:
            raise ValueError("I/O operation on closed file")
        if not self.readable():
            raise io.UnsupportedOperation("File not open for reading")

    async def read(self, size: int = -1) -> str:
        self._check_readable()
        return self._text.read(size)

    async def readline(self, size: int = -1) -> str:
        self._check_readable()
        return self._text.readline(size)

    async def readlines(self, hint: int = -1) -> list[str]:
        self._check_readable()
        return self._text.readlines(hint)

    async def write(self, data: str) -> int:
        if self.closed:
            raise ValueError("I/O operation on closed file")
        if not self.writable():
            raise io.UnsupportedOperation("File not open for writing")
        written = self._text.write(data)
        self._text.flush()
        self._raw._dirty = True
        self._raw._writes += 1
        return written

    async def writelines(self, lines: list[str]) -> None:
        for line in lines:
            await self.write(line)

    async def flush(self) -> None:
        self._text.flush()
        await self._raw.flush()

    async def close(self) -> None:
        if not self.closed:
            try:
                await self.flush()
            finally:
                self._text.close()
                self._raw._closed = True

    async def __aenter__(self) -> Self:
        self._text.__enter__()
        return self

    async def __aexit__(self, exc_type: object, exc_val: object, exc_tb: object) -> None:
        await self.close()

    def __aiter__(self) -> Self:
        return self

    async def __anext__(self) -> str:
        if line := await self.readline():
            return line
        raise StopAsyncIteration


class _AsyncThreadFile:
    """Async I/O on a regular (sync) file object, whose calls run in a thread.

    For files that need the real thing instead of a buffered copy: `x` and `a` are only
    safe with the flags of the operating system.
    """

    def __init__(self, file: IO[Any], mode: str) -> None:
        self._file = file
        self._lock = asyncio.Lock()  # file objects are not made for several threads
        self.mode = mode

    def __getattr__(self, name: str) -> Any:
        """What does no I/O (`closed`, `encoding`, `tell`, `seek`, ...) is the file's own."""
        if name == "_file":  # not set yet
            raise AttributeError(name)
        return getattr(self._file, name)

    def readable(self) -> bool:
        return self._open_file().readable()

    def writable(self) -> bool:
        return self._open_file().writable()

    def _open_file(self) -> IO[Any]:
        if self._file.closed:  # not checked by every file object
            raise ValueError("I/O operation on closed file")
        return self._file

    async def _run[**P, T](self, func: Callable[P, T], *args: P.args, **kwargs: P.kwargs) -> T:
        async with self._lock:
            return await asyncio.to_thread(func, *args, **kwargs)

    async def read(self, size: int = -1) -> Any:
        return await self._run(self._file.read, size)

    async def readline(self, size: int = -1) -> Any:
        return await self._run(self._file.readline, size)

    async def readlines(self, hint: int = -1) -> list[Any]:
        return await self._run(self._file.readlines, hint)

    async def write(self, data: Any) -> int:
        return await self._run(self._file.write, data)

    async def writelines(self, lines: list[Any]) -> None:
        await self._run(self._file.writelines, lines)

    async def flush(self) -> None:
        await self._run(self._file.flush)

    async def close(self) -> None:
        await self._run(self._file.close)

    async def __aenter__(self) -> Self:
        self._open_file()
        return self

    async def __aexit__(self, exc_type: object, exc_val: object, exc_tb: object) -> None:
        await self.close()

    def __aiter__(self) -> Self:
        return self

    async def __anext__(self) -> Any:
        if line := await self.readline():
            return line
        raise StopAsyncIteration


async def _open_path_file(
    path: UPath | AsyncUPath,
    fs: AsyncFileSystem,
    mode: str,
    buffering: int,
    encoding: str | None,
    errors: str | None,
    newline: str | None,
    compression: str | None = None,
    **kwargs: Any,
) -> Any:
    """Open a path of an async filesystem, always as an async file object.

    Binary files are the backend's own, without the text-only options. Text on disk and
    compressed files use regular file objects in threads, any other text a buffer.
    """
    from upathtools.filesystems.base.wrapper import _local_file

    if (
        not mode
        or set(mode) - set("rwaxbt+")
        or len(set(mode)) != len(mode)
        or sum(mode.count(flag) for flag in "rwax") != 1
        or ("b" in mode and "t" in mode)
    ):
        raise ValueError(f"Invalid mode: {mode!r}")
    binary = "b" in mode
    if binary and (encoding is not None or errors is not None or newline is not None):
        raise ValueError("Binary mode does not take encoding, errors or newline")
    if not binary and buffering == 0:
        raise ValueError("Unbuffered text I/O is not supported")
    if compression is not None:
        kwargs["compression"] = compression
        if not binary:
            kwargs |= {"encoding": encoding, "errors": errors, "newline": newline}
        file = await asyncio.to_thread(lambda: path.open(mode, **kwargs))
        return _AsyncThreadFile(file, mode)
    if binary:
        with contextlib.suppress(NotImplementedError):
            return await fs.open_async(path.path, mode=mode, **kwargs)
    if (local := _local_file(fs, path.path)) is not None:
        local_fs, file_path = local
        if local_fs.auto_mkdir and "r" not in mode:
            parent = local_fs._parent(file_path)
            await asyncio.to_thread(local_fs.makedirs, parent, exist_ok=True)
        file = await asyncio.to_thread(open, file_path, mode, buffering, encoding, errors, newline)
        return _AsyncThreadFile(file, mode)
    raw_mode = mode if binary else mode.replace("t", "") + "b"
    raw = AsyncBufferedFile(fs, path.path, raw_mode, **kwargs)
    await raw._ensure_loaded()
    return raw if binary else _AsyncTextFile(raw, mode, encoding, errors, newline)


class BufferedWriter(io.BufferedIOBase):
    """Buffered writer for filesystems that writes when closed.

    Generic implementation that can be used by any filesystem implementing
    a pipe_file method for writing content.
    """

    def __init__(
        self,
        buffer: io.BytesIO,
        fs: AbstractFileSystem,
        path: str,
        autocommit: bool = True,
        **kwargs: Any,
    ) -> None:
        """Initialize the writer.

        Args:
            buffer: Buffer to store content
            fs: Filesystem instance with pipe_file method
            path: Path to write to
            autocommit: Write when closed; if False, `commit()` does (fsspec transactions)
            **kwargs: Additional arguments to pass to pipe_file
        """
        super().__init__()
        self.buffer = buffer
        self.fs = fs
        self.path = path
        self.autocommit = autocommit
        self.kwargs = kwargs
        self._pending: bytes | None = None

    def write(self, data: Buffer) -> int:
        """Write data to the buffer.

        Args:
            data: Data to write
        """
        return self.buffer.write(data)

    def close(self) -> None:
        """Close the writer and write content to the filesystem."""
        if self.closed:
            return
        self._pending = self.buffer.getvalue()
        self.buffer.close()
        super().close()  # also if the write fails: garbage collection must not repeat it
        if self.autocommit:
            self.commit()

    def commit(self) -> None:
        """Write the content of the closed file to the filesystem, unless that is done."""
        if self._pending is not None:
            content, self._pending = self._pending, None
            self.fs.pipe_file(self.path, content, **self.kwargs)

    def discard(self) -> None:
        """Drop the content of the closed file."""
        self._pending = None

    def tell(self) -> int:
        """Number of bytes written, with the existing ones in append mode."""
        return self.buffer.tell()

    def readable(self) -> bool:
        """Whether the writer is readable."""
        return False

    def writable(self) -> bool:
        """Whether the writer is writable."""
        return True
