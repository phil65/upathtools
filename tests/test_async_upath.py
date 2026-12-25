"""Tests for AsyncUPath."""

from typing import Any

import fsspec
import pytest
from upath import UPath
from upath.registry import register_implementation

from upathtools import AsyncUPath
from upathtools.filesystems import AsyncLocalFileSystem, IsolatedMemoryFileSystem
from upathtools.filesystems.base import BaseAsyncFileSystem, BaseUPath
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
