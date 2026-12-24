"""Tests for AsyncUPath."""

import pytest

from upathtools import AsyncUPath
from upathtools.filesystems import AsyncLocalFileSystem, IsolatedMemoryFileSystem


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
