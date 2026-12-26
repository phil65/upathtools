"""Tests for AsyncUPath."""

import sys
from typing import Any

import fsspec
from fsspec.implementations.local import LocalFileSystem
import pytest
from upath import UPath
from upath.registry import register_implementation

from upathtools import AsyncUPath
from upathtools.filesystems import AsyncLocalFileSystem, IsolatedMemoryFileSystem
from upathtools.filesystems.base import BaseAsyncFileSystem, BaseUPath, WrapperFileSystem
from upathtools.filesystems.base.baseupath import resolve_target


def _local_path(path):
    return AsyncLocalFileSystem().get_upath(str(path))


@pytest.mark.parametrize("make_path", [AsyncUPath, _local_path])
async def test_atouch_keeps_existing_content(tmp_path, make_path):
    path = make_path(tmp_path / "file.txt")
    await path.awrite_text("hello")
    await path.atouch()
    assert await path.aread_text() == "hello"
    with pytest.raises(FileExistsError):
        await path.atouch(exist_ok=False)
    assert await path.aread_text() == "hello"


@pytest.mark.parametrize("make_path", [AsyncUPath, _local_path])
async def test_atouch_creates_file(tmp_path, make_path):
    path = make_path(tmp_path / "new.txt")
    await path.atouch()
    assert await path.ais_file()


@pytest.mark.parametrize("make_path", [AsyncUPath, _local_path])
@pytest.mark.parametrize("target", ["a.txt", "sub/../a.txt", "link.txt"])
async def test_amove_onto_itself_keeps_the_file(tmp_path, make_path, target):
    file = tmp_path / "a.txt"
    file.write_text("data")
    (tmp_path / "sub").mkdir()
    if target == "link.txt":
        try:
            (tmp_path / target).symlink_to(file)
        except OSError:  # Windows without the privilege to create symlinks
            pytest.skip("cannot create symlinks")
    with pytest.raises(OSError, match="same file"):
        await make_path(file).amove(make_path(f"{tmp_path}/{target}"))
    assert file.read_text() == "data"


async def test_amove_onto_itself_on_a_filesystem_instance():
    fs, other = IsolatedMemoryFileSystem(), IsolatedMemoryFileSystem()
    fs.pipe_file("/a.txt", b"data")
    source = fs.get_upath("/a.txt", as_async=True)
    with pytest.raises(OSError, match="same file"):
        await source.amove(fs.get_upath("/a.txt", as_async=True))
    assert fs.cat_file("/a.txt") == b"data"
    # the same path on another filesystem is another file
    await source.amove(other.get_upath("/a.txt", as_async=True))
    assert other.cat_file("/a.txt") == b"data"
    assert not fs.exists("/a.txt")


@pytest.mark.parametrize("make_path", [AsyncUPath, _local_path])
async def test_amove(tmp_path, make_path):
    (tmp_path / "a.txt").write_text("new")
    (tmp_path / "b.txt").write_text("old")
    moved = await make_path(tmp_path / "a.txt").amove(make_path(tmp_path / "b.txt"))
    assert await moved.aread_text() == "new"
    assert not (tmp_path / "a.txt").exists()


class StorePath(BaseUPath[Any]):
    __slots__ = ()


class StoreFS(BaseAsyncFileSystem[StorePath, Any]):
    """A filesystem whose paths have the async methods themselves (`BaseUPath`)."""

    protocol = "teststore"
    upath_cls = StorePath
    cachable = False

    def __init__(self, store: IsolatedMemoryFileSystem | None = None, **kwargs: Any):
        super().__init__(**kwargs)
        self.store = store or IsolatedMemoryFileSystem()

    async def _cat_file(self, path, start=None, end=None, **kwargs):
        return self.store.cat_file(path, start, end)

    async def _pipe_file(self, path, value, **kwargs):
        self.store.pipe_file(path, value)

    async def _info(self, path, **kwargs):
        return self.store.info(path)

    async def _rm_file(self, path, **kwargs):
        self.store.rm_file(path)


fsspec.register_implementation("teststore", StoreFS, clobber=True)
register_implementation("teststore", StorePath, clobber=True)


def _memory_paths(fs, path):
    return fs.get_upath(path, as_async=True), StoreFS(fs).get_upath(path)


@pytest.mark.parametrize("index", [0, 1])
@pytest.mark.parametrize("target", ["/sub/b.txt", "sub/b.txt", "{protocol}:///sub/b.txt"])
async def test_string_target_is_on_the_same_filesystem(index, target):
    fs = IsolatedMemoryFileSystem()
    fs.pipe({"/a.txt": b"data", "/sub/b.txt": b"old"})
    path = _memory_paths(fs, "/a.txt")[index]
    target = target.format(protocol=path.protocol)
    copied = await path.acopy(target)
    assert fs.cat_file("/sub/b.txt") == await copied.aread_bytes() == b"data"
    fs.pipe_file("/a.txt", b"moved")
    moved = await path.amove(target)
    assert fs.find("/") == ["/sub/b.txt"]
    assert await moved.aread_bytes() == b"moved"
    with pytest.raises(OSError, match="same file"):
        await moved.amove(moved.path)
    assert fs.find("/") == ["/sub/b.txt"]


@pytest.mark.parametrize("index", [0, 1])
async def test_targets_on_other_filesystems(index, tmp_path):
    fs, other = IsolatedMemoryFileSystem(), IsolatedMemoryFileSystem()
    fs.pipe_file("/a.txt", b"data")
    path = _memory_paths(fs, "/a.txt")[index]
    await path.acopy((tmp_path / "url.txt").as_uri())
    assert (tmp_path / "url.txt").read_bytes() == b"data"
    await path.acopy(UPath(tmp_path / "upath.txt"))
    assert (tmp_path / "upath.txt").read_bytes() == b"data"
    for target in (other.get_upath("/a.txt"), *_memory_paths(other, "/a.txt")):
        await path.acopy(target)
        assert other.cat_file("/a.txt") == b"data"
        other.rm_file("/a.txt")
    assert fs.find("/") == ["/a.txt"]


async def test_string_target_of_a_local_path(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    for make_path in (AsyncUPath, _local_path):
        (tmp_path / "a.txt").write_text("data")
        await make_path(tmp_path / "a.txt").amove((tmp_path / "b.txt").as_posix())
        moved = await make_path(tmp_path / "b.txt").amove("c.txt")  # as in pathlib
        assert await moved.aread_text() == "data"
        assert [path.name for path in tmp_path.iterdir()] == ["c.txt"]


def test_url_with_other_options_is_another_filesystem():
    """For example another host: it must not end up on the one of the source."""
    source = UPath("sftp://host/a.txt", username="me")
    other = resolve_target(source, "sftp://other/b.txt")
    assert dict(other.storage_options) == {"host": "other"}
    same = resolve_target(source, "sftp://host/b.txt")
    assert (same.path, same.storage_options) == ("/b.txt", source.storage_options)


async def test_aunlink_missing_ok(tmp_path):
    path = AsyncUPath(tmp_path / "missing.txt")
    await path.aunlink(missing_ok=True)
    with pytest.raises(FileNotFoundError):
        await path.aunlink()


@pytest.fixture
def http_url(tmp_path):
    """A local HTTP server serving tmp_path."""
    from functools import partial
    from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
    import threading

    (tmp_path / "data.json").write_text('{"a": 1}')
    handler = partial(SimpleHTTPRequestHandler, directory=str(tmp_path))
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    yield f"http://127.0.0.1:{server.server_port}"
    server.shutdown()
    server.server_close()


async def test_aread_text_over_http(http_url):
    """A loop-bound filesystem (fsspec's aiohttp HTTP) is used on the running loop."""
    pytest.importorskip("aiohttp")
    path = AsyncUPath(f"{http_url}/data.json")
    assert await path.aread_text() == '{"a": 1}'
    assert await path.aexists()


@pytest.fixture(params=["local-base", "local-proxy", "memory-base", "memory-proxy"])
def file_path(request, tmp_path):
    if request.param == "local-base":
        return _local_path(tmp_path / "data.txt")
    if request.param == "local-proxy":
        return AsyncUPath(tmp_path / "data.txt")
    fs = IsolatedMemoryFileSystem()
    return _memory_paths(fs, "/data.txt")[request.param == "memory-base"]


@pytest.mark.parametrize("newline", [None, "", "\n", "\r", "\r\n"])
async def test_aopen_text_reading(file_path, newline):
    import io

    content = "hé\r\nline\rlast\n".encode("utf-16")
    await file_path.awrite_bytes(content)
    expected = io.TextIOWrapper(io.BytesIO(content), encoding="utf-16", newline=newline)
    async with await file_path.aopen(encoding="utf-16", newline=newline) as stream:
        assert await stream.read(2) == expected.read(2)
        position = stream.tell()
        assert await stream.readline() == expected.readline()
        stream.seek(position)
        expected.seek(position)
        assert await stream.readlines() == expected.readlines()
        assert stream.encoding == expected.encoding
    assert stream.closed
    await stream.close()
    with pytest.raises(ValueError, match="closed"):
        await stream.read()
    for check in (stream.readable, stream.writable):
        with pytest.raises(ValueError, match="closed"):
            check()
    with pytest.raises(ValueError, match="closed"):
        await stream.__aenter__()


@pytest.mark.parametrize("mode", ["w", "a", "x", "r+"])
async def test_aopen_text_writing(file_path, mode, tmp_path):
    oracle = tmp_path / "oracle.txt"
    if mode != "x":
        content = "oldé\n".encode("utf-16")
        await file_path.awrite_bytes(content)
        oracle.write_bytes(content)
    async with await file_path.aopen(mode, encoding="utf-16", newline="\r\n") as stream:
        with oracle.open(mode, encoding="utf-16", newline="\r\n") as expected:
            assert await stream.write("hé\n") == expected.write("hé\n")
            if mode == "a":
                stream.seek(0)
                expected.seek(0)
            await stream.writelines(["last\n", "end"])
            expected.writelines(["last\n", "end"])
            await stream.flush()
            expected.flush()
            assert await file_path.aread_bytes() == oracle.read_bytes()
    assert await file_path.aread_bytes() == oracle.read_bytes()


@pytest.mark.parametrize("errors", ["strict", "replace", "ignore"])
async def test_aopen_encoding_errors(file_path, errors):
    await file_path.awrite_bytes(b"h\xff")
    async with await file_path.aopen(encoding="ascii", errors=errors) as stream:
        if errors == "strict":
            with pytest.raises(UnicodeDecodeError):
                await stream.read()
        else:
            assert await stream.read() == b"h\xff".decode("ascii", errors)
    async with await file_path.aopen("w", encoding="ascii", errors=errors) as stream:
        if errors == "strict":
            with pytest.raises(UnicodeEncodeError):
                await stream.write("hé")
        else:
            assert await stream.write("hé") == len("hé")
    if errors != "strict":
        assert await file_path.aread_bytes() == "hé".encode("ascii", errors)


async def test_aopen_binary_and_mode_errors(file_path):
    import io

    async with await file_path.aopen("wb") as stream:
        assert await stream.write(b"bytes") == len(b"bytes")
    async with await file_path.aopen("rb") as stream:
        assert await stream.read() == b"bytes"
    async with await file_path.aopen("r") as stream:
        with pytest.raises(io.UnsupportedOperation):
            await stream.write("no")
    async with await file_path.aopen("w") as stream:
        with pytest.raises(io.UnsupportedOperation):
            await stream.read()
    for mode in ("", "rw", "rr", "rbt", "q", "r++"):
        with pytest.raises(ValueError, match="mode"):
            await file_path.aopen(mode)
    for option in ({"encoding": "utf-8"}, {"errors": "strict"}, {"newline": "\n"}):
        with pytest.raises(ValueError, match="Binary mode"):
            await file_path.aopen("rb", **option)
    with pytest.raises(ValueError, match="Unbuffered text"):
        await file_path.aopen("w", buffering=0)
    with pytest.raises(FileExistsError):
        await file_path.aopen("x")


@pytest.mark.parametrize("newline", [None, "", "\n", "\r", "\r\n"])
async def test_awrite_text_newline(file_path, newline, tmp_path):
    text = "hé\nlast\r\n"
    expected = tmp_path / "expected.txt"
    assert await file_path.awrite_text(text, encoding="utf-16", newline=newline) == len(text)
    # without a newline nothing is translated, also not on Windows
    expected.write_text(text, encoding="utf-16", newline=newline or "")
    assert await file_path.aread_bytes() == expected.read_bytes()


async def test_awrite_text_is_read_back_unchanged_on_windows(file_path, monkeypatch):
    import _pyio
    import io

    monkeypatch.setattr(io, "TextIOWrapper", _pyio.TextIOWrapper)  # uses os.linesep
    monkeypatch.setattr("os.linesep", "\r\n")
    await file_path.awrite_text("a\nb\n")
    assert await file_path.aread_bytes() == b"a\nb\n"
    assert await file_path.aread_text() == "a\nb\n"


async def test_awrite_text_rejects_an_unknown_newline(file_path):
    await file_path.awrite_bytes(b"keep")
    with pytest.raises(ValueError, match="newline"):
        await file_path.awrite_text("a", newline="\t")
    assert await file_path.aread_bytes() == b"keep"


@pytest.mark.parametrize("data", [b"bad", None, 1])
async def test_awrite_text_rejects_non_text_without_truncating(file_path, data):
    await file_path.awrite_bytes(b"keep")
    with pytest.raises(TypeError, match="str"):
        await file_path.awrite_text(data)
    assert await file_path.aread_bytes() == b"keep"


@pytest.mark.parametrize(("text", "encoding"), [("café", "ascii"), ("caf\udce9", None)])
async def test_awrite_text_that_cannot_be_encoded_keeps_the_file(file_path, text, encoding):
    await file_path.awrite_bytes(b"keep")
    with pytest.raises(UnicodeEncodeError):
        await file_path.awrite_text(text, encoding=encoding)
    assert await file_path.aread_bytes() == b"keep"


async def test_aunlink_missing_ok_for_each_path(file_path):
    await file_path.aunlink(missing_ok=True)
    with pytest.raises(FileNotFoundError):
        await file_path.aunlink()
    await file_path.awrite_bytes(b"data")
    await file_path.aunlink(missing_ok=True)
    assert not await file_path.aexists()


async def test_aopen_keeps_backend_errors_and_options(monkeypatch):
    fs = StoreFS()
    path = fs.get_upath("/data")
    failure = PermissionError("denied")

    async def fail(path, **kwargs):
        assert kwargs == {"custom": "value"}
        raise failure

    monkeypatch.setattr(fs, "_cat_file", fail)
    with pytest.raises(PermissionError) as exc:
        await path.aopen("r", custom="value")
    assert exc.value is failure


@pytest.fixture(params=["proxy", "base", "bound", "mounted"])
def disk_path(request, tmp_path):
    """A path to `data.txt` on disk, through the filesystems that lead there."""
    file = tmp_path / "data.txt"
    match request.param:
        case "proxy":
            return AsyncUPath(file)
        case "base":
            return _local_path(file)
        case "bound":  # to a sync filesystem
            path = UPath(file)
            assert path.fs
            return AsyncUPath._from_upath(path)
        case _:
            fs = WrapperFileSystem(IsolatedMemoryFileSystem())
            fs.mount("/disk", fs=LocalFileSystem(), root=tmp_path.as_posix())
            return fs.get_upath("/disk/data.txt", as_async=True)


@pytest.mark.parametrize("mode", ["a", "ab"])
async def test_aopen_append_keeps_the_lines_of_other_writers(disk_path, tmp_path, mode):
    def line(text):
        return text.encode() if "b" in mode else text

    async with await disk_path.aopen(mode) as first, await disk_path.aopen(mode) as second:
        await first.write(line("1"))
        await first.flush()
        await second.write(line("2"))
        await second.flush()
        await first.write(line("3"))
    assert (tmp_path / "data.txt").read_bytes() == b"123"


@pytest.mark.parametrize("mode", ["x", "xb"])
async def test_aopen_exclusive_creation_has_one_winner(disk_path, tmp_path, mode):
    async with await disk_path.aopen(mode) as file:
        with pytest.raises(FileExistsError):
            await disk_path.aopen(mode)
        await file.write(b"first" if "b" in mode else "first")
    assert (tmp_path / "data.txt").read_bytes() == b"first"


@pytest.mark.skipif(sys.platform == "win32", reason="there `open` itself follows the link")
async def test_aopen_exclusive_creation_does_not_follow_a_broken_link(disk_path, tmp_path):
    try:
        (tmp_path / "data.txt").symlink_to(tmp_path / "target.txt")
    except OSError:  # Windows without the privilege to create symlinks
        pytest.skip("cannot create symlinks")
    with pytest.raises(FileExistsError):
        await disk_path.aopen("x")
    assert not (tmp_path / "target.txt").exists()


async def test_aopen_for_writing_fails_at_once_without_a_folder(tmp_path):
    with pytest.raises(FileNotFoundError):
        await AsyncUPath(tmp_path / "missing" / "a.txt").aopen("w")
    path = AsyncLocalFileSystem(auto_mkdir=True).get_upath(str(tmp_path / "made" / "a.txt"))
    async with await path.aopen("w") as file:
        await file.write("a")
    assert (tmp_path / "made" / "a.txt").read_text() == "a"


async def test_aopen_does_not_leave_the_root(tmp_path):
    (tmp_path / "root").mkdir()
    fs = WrapperFileSystem(IsolatedMemoryFileSystem())
    fs.mount("/disk", fs=LocalFileSystem(), root=(tmp_path / "root").as_posix())
    path = fs.get_upath("/disk/../secret.txt", as_async=True)
    with pytest.raises(ValueError, match="escapes"):
        await path.aopen("w")
    assert not (tmp_path / "secret.txt").exists()


@pytest.mark.parametrize("compression", ["gzip", "infer"])
@pytest.mark.parametrize("on_disk", [True, False])
async def test_aopen_compression(tmp_path, on_disk, compression):
    import gzip

    memory = IsolatedMemoryFileSystem().get_upath("/a.gz", as_async=True)
    path = AsyncUPath(tmp_path / "a.gz") if on_disk else memory
    async with await path.aopen("w", compression=compression, encoding="utf-8") as file:
        await file.write("hé\n")
        await file.writelines(["2\n", "3"])
    assert gzip.decompress(await path.aread_bytes()).decode().splitlines() == ["hé", "2", "3"]
    async with await path.aopen("r", compression=compression, encoding="utf-8") as file:
        assert [line async for line in file] == ["hé\n", "2\n", "3"]
    async with await path.aopen("wb", compression=compression) as file:
        await file.write(b"bytes")
    assert gzip.decompress(await path.aread_bytes()) == b"bytes"
    async with await path.aopen("rb", compression=compression) as file:
        assert await file.read() == b"bytes"
