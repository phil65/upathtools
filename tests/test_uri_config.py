"""URIFileSystemConfig with protocols whose paths aren't host and path, and with a cache."""

from functools import partial
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
import threading
from typing import TYPE_CHECKING, Any

import pytest

from upathtools import read_path
from upathtools.filesystems import AsyncLocalFileSystem
from upathtools_config import URIFileSystemConfig


if TYPE_CHECKING:
    from collections.abc import Iterator
    from pathlib import Path


class _Handler(SimpleHTTPRequestHandler):
    def log_message(self, *args: Any) -> None:
        pass


@pytest.fixture
def folder(tmp_path: Path) -> Path:
    (tmp_path / "pub/sub").mkdir(parents=True)
    (tmp_path / "pub/a.txt").write_text("hello")
    (tmp_path / "pub/sub/b.txt").write_text("nested")
    return tmp_path


@pytest.fixture
def server(folder: Path) -> Iterator[str]:
    handler = partial(_Handler, directory=str(folder))
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{server.server_port}"
    server.shutdown()
    server.server_close()


@pytest.mark.parametrize("path", ["/pub", "/pub/"])
@pytest.mark.parametrize("cached", [False, True])
def test_http(server: str, path: str, cached: bool) -> None:
    pytest.importorskip("aiohttp")
    config = URIFileSystemConfig(uri=server + path, cached=cached)
    fs = config.create_fs()
    assert fs.cat_file("a.txt") == b"hello"
    assert fs.exists("sub/b.txt")
    assert not fs.exists("missing.txt")
    with fs.open("sub/b.txt") as file:
        assert file.read() == b"nested"
    assert config.create_upath("a.txt").read_text() == "hello"


@pytest.mark.parametrize("path", ["/pub", "/pub/", "/pub/?q=1", "/pub?q=/a#b"])
def test_http_listing(server: str, path: str) -> None:
    pytest.importorskip("aiohttp")
    config = URIFileSystemConfig(uri=server + path)
    fs = config.create_fs()
    assert sorted(name.strip("/") for name in fs.ls("", detail=False)) == ["a.txt", "sub"]
    assert fs.cat_file("a.txt") == b"hello"
    assert config.create_upath("sub/b.txt").read_text() == "nested"


@pytest.mark.parametrize("path", ["", "/"])
def test_http_host_only(server: str, path: str) -> None:
    pytest.importorskip("aiohttp")
    fs = URIFileSystemConfig(uri=server + path).create_fs()
    assert fs.cat_file("pub/a.txt") == b"hello"


def test_asynclocal(folder: Path) -> None:
    path = (folder / "pub").as_posix()
    config = URIFileSystemConfig(uri=f"asynclocal://{path}")
    assert config.create_fs().cat_file("a.txt") == b"hello"
    assert config.create_upath("a.txt").read_text() == "hello"
    fs = AsyncLocalFileSystem()
    assert fs.cat_file(f"asynclocal://{path}/a.txt") == b"hello"
    assert fs.ls(f"asynclocal://{path}/sub", detail=False) == [f"{path}/sub/b.txt"]


@pytest.mark.parametrize(
    ("uri", "root"),
    [
        ("https://example.com", "https://example.com"),
        ("https://example.com/a", "https://example.com/a"),
        ("https://example.com/a/", "https://example.com/a"),
        ("https://example.com/a?b=/c/#d", "https://example.com/a"),
        ("ftp://example.com/data", "/data"),
        ("memory://data/x", "/data/x"),
        ("memory://", None),
        ("file:///data/x", "/data/x"),
        ("/data/x", "/data/x"),
    ],
)
def test_root(uri: str, root: str | None) -> None:
    assert URIFileSystemConfig(uri=uri)._root() == root
    assert URIFileSystemConfig(uri=uri, root_path="/other")._root() == "/other"


async def test_cached_config_with_an_async_filesystem(folder: Path) -> None:
    config = URIFileSystemConfig(uri=(folder / "pub").as_uri(), cached=True)
    fs = config.create_fs(ensure_async=True)
    assert await fs._cat_file("a.txt") == b"hello"
    assert await read_path(config.create_upath("sub/b.txt")) == "nested"


async def test_one_wrapper_for_a_caching_filesystem(folder: Path) -> None:
    from upathtools.async_ops import to_async_fs

    fs = URIFileSystemConfig(uri=folder.as_uri(), cached=True).create_fs()
    assert to_async_fs(fs) is to_async_fs(fs)
    assert to_async_fs(fs, asynchronous=False) is not to_async_fs(fs)
