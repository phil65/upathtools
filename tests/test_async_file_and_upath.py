"""Regression tests for AsyncBufferedFile, aiterdir/aglob binding, and HTTP AsyncStreamFile."""

import asyncio
from typing import Any

import httpx2
import pytest

from upathtools import AsyncUPath
from upathtools.filesystems import (
    HTTPFileSystem,
    IsolatedMemoryFileSystem,
    OverlayFileSystem,
    PackageFileSystem,
    UnionFileSystem,
)


# --- Issue #18: AsyncBufferedFile / open_async ---


async def test_open_async_ab_and_rplus_without_write_preserves_content() -> None:
    """Opening in 'ab' or 'r+b' and closing without writing must not truncate the file."""
    for mode in ("ab", "r+b"):
        mem = IsolatedMemoryFileSystem()
        mem.pipe_file("/f", b"hello world")
        fs = UnionFileSystem({"m": mem})

        f = await fs.open_async("m/f", mode)
        await f.close()

        assert mem.cat_file("/f") == b"hello world", f"mode={mode} lost content"


async def test_open_async_seek_before_first_read_or_write() -> None:
    """seek() before first read/write must not be lost when loading existing content."""
    mem = IsolatedMemoryFileSystem()
    mem.pipe_file("/f", b"hello world")
    fs = UnionFileSystem({"m": mem})

    # 'rb': seek(6) then read()
    f = await fs.open_async("m/f", "rb")
    f.seek(6)
    assert await f.read() == b"world"
    await f.close()

    # 'r+b': seek to end then write
    f = await fs.open_async("m/f", "r+b")
    f.seek(0, 2)
    await f.write(b"!!")
    await f.close()
    assert mem.cat_file("/f") == b"hello world!!"

    # 'ab': tell() reflects existing length before any write
    f = await fs.open_async("m/f", "ab")
    assert f.tell() == len(b"hello world!!")
    await f.write(b"?")
    await f.close()
    assert mem.cat_file("/f") == b"hello world!!?"


async def test_open_async_wplus_truncates_existing_content() -> None:
    """Opening in 'w+b' must truncate existing content rather than overwriting a prefix."""
    mem = IsolatedMemoryFileSystem()
    mem.pipe_file("/f", b"hello world")
    fs = UnionFileSystem({"m": mem})

    f = await fs.open_async("m/f", "w+b")
    await f.write(b"hi")
    f.seek(0)
    assert await f.read() == b"hi"
    await f.close()

    assert mem.cat_file("/f") == b"hi"


async def test_open_async_rb_and_rplus_missing_file_raises_on_open() -> None:
    """Opening a missing file in 'rb' or 'r+b' raises FileNotFoundError immediately."""
    mem = IsolatedMemoryFileSystem()
    fs = UnionFileSystem({"m": mem})

    for mode in ("rb", "r+b"):
        with pytest.raises(FileNotFoundError):
            await fs.open_async("m/missing", mode)


async def test_open_async_wb_and_ab_create_new_file() -> None:
    """'wb' and 'ab' on a non-existent file create it on close even if nothing is written."""
    mem = IsolatedMemoryFileSystem()
    fs = UnionFileSystem({"m": mem})

    f = await fs.open_async("m/new_w", "wb")
    await f.close()
    assert mem.cat_file("/new_w") == b""

    f = await fs.open_async("m/new_a", "ab")
    await f.close()
    assert mem.cat_file("/new_a") == b""


@pytest.mark.parametrize("mode", ["ab", "a+b"])
async def test_append_writes_to_the_end_after_seek(mode: str) -> None:
    mem = IsolatedMemoryFileSystem()
    mem.pipe_file("/f", b"hello")
    async with await UnionFileSystem({"m": mem}).open_async("m/f", mode) as f:
        f.seek(0)
        await f.write(b"!")
        f.seek(1)
        await f.write(b"?")
    assert mem.cat_file("/f") == b"hello!?"


async def test_write_during_flush_is_stored(monkeypatch: pytest.MonkeyPatch) -> None:
    mem = IsolatedMemoryFileSystem()
    fs = UnionFileSystem({"m": mem})
    started, go_on = asyncio.Event(), asyncio.Event()
    upload = fs._pipe_file

    async def slow_upload(*args: Any, **kwargs: Any) -> None:
        started.set()
        await go_on.wait()
        await upload(*args, **kwargs)

    monkeypatch.setattr(fs, "_pipe_file", slow_upload)
    async with await fs.open_async("m/f", "wb") as f:
        await f.write(b"one")
        flush = asyncio.create_task(f.flush())
        await started.wait()
        await f.write(b" two")
        go_on.set()
        await flush
    assert mem.cat_file("/f") == b"one two"


# --- Issue #22: aiterdir / aglob preserve bound filesystem instance ---


async def test_aiterdir_aglob_preserve_bound_fs() -> None:
    """Children yielded by aiterdir/aglob/arglob keep the parent's bound filesystem instance."""

    def make_mem() -> IsolatedMemoryFileSystem:
        m = IsolatedMemoryFileSystem()
        m.pipe_file("/d/a.txt", b"A")
        m.pipe_file("/d/sub/b.txt", b"B")
        return m

    overlay = OverlayFileSystem(filesystems=[make_mem()])
    union = UnionFileSystem({"m": make_mem()})
    pkg = PackageFileSystem("upathtools")
    iso = make_mem()

    # BaseUPath.aiterdir
    overlay_root = overlay.get_upath("/d")
    overlay_children = [c async for c in overlay_root.aiterdir()]
    assert overlay_children
    for child in overlay_children:
        assert child.fs is overlay_root.fs

    union_root = union.get_upath("m/d")
    union_children = [c async for c in union_root.aiterdir()]
    assert union_children
    for child in union_children:
        assert child.fs is union_root.fs

    # BaseUPath.aglob and arglob
    union_glob = [c async for c in union_root.aglob("*.txt")]
    assert len(union_glob) == 1
    assert union_glob[0].fs is union_root.fs
    assert await union_glob[0].aread_bytes() == b"A"

    union_rglob = [c async for c in union_root.arglob("*.txt")]
    assert sorted(c.name for c in union_rglob) == ["a.txt", "b.txt"]
    for child in union_rglob:
        assert child.fs is union_root.fs

    # PackageFileSystem aiterdir
    pkg_root = pkg.get_upath("")
    pkg_children = [c async for c in pkg_root.aiterdir()]
    assert pkg_children
    for child in pkg_children:
        assert child.fs is pkg_root.fs

    # AsyncUPath (as_async=True) over IsolatedMemoryFileSystem
    iso_async = iso.get_upath("/d", as_async=True)
    assert isinstance(iso_async, AsyncUPath)
    iso_children = [c async for c in iso_async.aiterdir()]
    assert iso_children
    file_child = next(c for c in iso_children if c.name == "a.txt")
    assert file_child.fs is iso_async.fs
    assert await file_child.aread_bytes() == b"A"
    await file_child.awrite_bytes(b"UPDATED")
    assert iso.cat_file("/d/a.txt") == b"UPDATED"

    iso_glob = [c async for c in iso_async.aglob("*.txt")]
    assert len(iso_glob) == 1
    assert iso_glob[0].fs is iso_async.fs
    assert await iso_glob[0].aread_bytes() == b"UPDATED"


# --- Issue #27: HTTPFileSystem.open_async / AsyncStreamFile ---


async def test_http_async_stream_file_read_respects_length_and_eof() -> None:
    """AsyncStreamFile.read(n) must return at most n bytes and b'' at EOF."""

    class ChunkedStream(httpx2.AsyncByteStream):
        def __init__(self, chunks: list[bytes]) -> None:
            self._chunks = chunks

        async def __aiter__(self):
            for chunk in self._chunks:
                yield chunk

    payload = b"0123456789"
    transport = httpx2.MockTransport(
        lambda req: httpx2.Response(200, stream=ChunkedStream([b"012", b"345", b"6789"]))
    )
    fs = HTTPFileSystem(asynchronous=True, client_kwargs={"transport": transport})
    f = await fs.open_async("http://example.invalid/f", "rb")
    try:
        reads = [await f.read(4) for _ in range(4)]
        assert reads == [b"0123", b"4567", b"89", b""]
        assert f.loc == len(payload)
        assert await f.read(4) == b""
        assert await f.read(-1) == b""
        assert f.loc == len(payload)
    finally:
        await f.close()


async def test_http_async_stream_file_read_all_then_eof() -> None:
    """AsyncStreamFile.read(-1) drains the stream and subsequent reads return b''."""
    payload = b"0123456789"
    transport = httpx2.MockTransport(lambda req: httpx2.Response(200, content=payload))
    fs = HTTPFileSystem(asynchronous=True, client_kwargs={"transport": transport})
    async with await fs.open_async("http://example.invalid/f", "rb") as f:
        assert await f.read(3) == b"012"
        assert await f.read() == b"3456789"
        assert f.loc == len(payload)
        assert await f.read(1024) == b""
        assert f.loc == len(payload)


async def test_http_async_stream_file_copy_loop_terminates() -> None:
    """A standard chunked copy loop over HTTP AsyncStreamFile terminates after reading the body."""
    payload = b"0123456789"
    transport = httpx2.MockTransport(lambda req: httpx2.Response(200, content=payload))
    fs = HTTPFileSystem(asynchronous=True, client_kwargs={"transport": transport})
    async with await fs.open_async("http://example.invalid/f", "rb") as f:
        out = bytearray()
        passes = 0
        while chunk := await f.read(65536):
            out.extend(chunk)
            passes += 1
            assert passes < len(payload)
        assert bytes(out) == payload
        assert passes == 1


@pytest.mark.parametrize("size", [4, -1])
@pytest.mark.parametrize("cancelled", [False, True])
async def test_http_async_stream_file_interrupted_read_is_not_eof(
    size: int, cancelled: bool
) -> None:
    """Reading on after a broken connection or a timeout must not look like the end."""

    class Broken(httpx2.AsyncByteStream):
        async def __aiter__(self):
            yield b"0123"
            if cancelled:
                await asyncio.sleep(60)
            raise httpx2.ReadError("connection lost")

    transport = httpx2.MockTransport(lambda req: httpx2.Response(200, stream=Broken()))
    fs = HTTPFileSystem(asynchronous=True, client_kwargs={"transport": transport})
    async with await fs.open_async("http://example.invalid/f", "rb", size=100) as f:
        assert await f.read(4) == b"0123"
        with pytest.raises(TimeoutError if cancelled else httpx2.ReadError):
            await asyncio.wait_for(f.read(size), 0.05)
        with pytest.raises(OSError if cancelled else httpx2.ReadError):
            await f.read(size)
