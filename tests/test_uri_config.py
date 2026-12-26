"""URIFileSystemConfig with protocols whose paths aren't host and path, and with a cache."""

from functools import partial
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
import sys
import threading
from typing import TYPE_CHECKING, Any

import pytest

from upathtools import read_path
from upathtools.filesystems import AsyncLocalFileSystem
from upathtools_config import MountsFilesystemConfig, URIFileSystemConfig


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
    ],
)
def test_root(uri: str, root: str | None) -> None:
    assert URIFileSystemConfig(uri=uri)._root() == root
    assert URIFileSystemConfig(uri=uri, root_path="/other")._root() == "/other"


@pytest.fixture
def workdir(folder: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """The working directory, with a file next to the folder ``pub``."""
    (folder / "private.txt").write_text("not in pub")
    monkeypatch.chdir(folder)
    return folder


@pytest.mark.parametrize(
    "uri",
    [
        "pub",
        "./pub",
        "file:pub",
        "file://pub",
        "file://./pub",
        "file://pub/",
        "local://pub",
        "{folder}/pub",
        "file://{folder}/pub",
        "file://localhost{folder}/pub",
    ],
)
def test_local_folders(workdir: Path, uri: str) -> None:
    path = workdir.as_posix()
    if "://{" in uri or "localhost{" in uri:
        path = "/" + path.lstrip("/")  # file:///C:/... on Windows
    config = URIFileSystemConfig(uri=uri.format(folder=path))
    fs = config.create_fs()
    assert fs.cat_file("a.txt") == b"hello"
    assert config.create_upath("sub/b.txt").read_text() == "nested"
    for outside in ("private.txt", f"{workdir.as_posix()}/private.txt"):
        assert not fs.exists(outside)
        assert not fs.exists(f"/{outside}")


@pytest.mark.parametrize("name", ["a#b", "a?b", "a b"])
def test_local_folder_names(workdir: Path, name: str) -> None:
    if "?" in name and sys.platform == "win32":
        pytest.skip("No file name on Windows")
    (workdir / name).mkdir()
    (workdir / name / "x.txt").write_text("x")
    fs = URIFileSystemConfig(uri=f"file://{name}").create_fs()
    assert fs.cat_file("x.txt") == b"x"


@pytest.mark.parametrize("uri", ["", "file:", "file://", "local://"])
def test_a_local_uri_without_a_folder(workdir: Path, uri: str) -> None:
    config = URIFileSystemConfig(uri=uri)
    for create in (config.create_fs, config.create_upath):
        with pytest.raises(ValueError, match="names no folder"):
            create()
    fs = URIFileSystemConfig(uri=uri, root_path=str(workdir / "pub")).create_fs()
    assert fs.cat_file("a.txt") == b"hello"
    assert not fs.exists("private.txt")


@pytest.mark.parametrize("uri", ["pub", "file://pub", "file://{folder}/pub"])
def test_mounted_local_folders(workdir: Path, uri: str) -> None:
    """The mount point is the folder of the URI, as with the same URI in a config."""
    uri = uri.format(folder="/" + workdir.as_posix().lstrip("/"))
    fs = MountsFilesystemConfig(mounts={"a": uri, "b": {"uri": uri}}).create_fs()
    for mount in ("a", "b"):
        assert fs.cat_file(f"{mount}/a.txt") == b"hello"
        assert fs.exists(f"{mount}/sub/b.txt")
        for outside in ("private.txt", f"{workdir.as_posix()}/private.txt"):
            assert not fs.exists(f"{mount}/{outside}")


@pytest.mark.skipif(sys.platform == "win32", reason="Has a disk per drive")
def test_the_whole_disk_on_request(workdir: Path) -> None:
    fs = URIFileSystemConfig(uri="file:///").create_fs()
    assert fs.cat_file((workdir / "private.txt").as_posix()) == b"not in pub"


@pytest.mark.parametrize(
    ("uri", "path", "arguments"),
    [
        ("github://org:repo@main", None, {"org": "org", "repo": "repo", "sha": "main"}),
        ("github://org:repo@main/docs", "docs", {"org": "org", "repo": "repo", "sha": "main"}),
        ("ftp://example.com:21/data", "/data", {"host": "example.com", "port": 21}),
        ("https://example.com/a", "https://example.com/a", {}),
        ("memory://data/x", "/data/x", {}),
        ("pkg://os", "os", {}),
    ],
)
def test_arguments_in_the_uri(uri: str, path: str | None, arguments: dict[str, Any]) -> None:
    """What the path leaves out: a repository, a host."""
    config = URIFileSystemConfig(uri=uri)
    assert config._root() == path
    assert config._uri_parts()[2] == arguments


def test_storage_options_win(monkeypatch: pytest.MonkeyPatch) -> None:
    made: dict[str, Any] = {}
    monkeypatch.setattr("fsspec.filesystem", lambda protocol, **options: made.update(options))
    options = {"sha": "v1", "token": "secret"}
    URIFileSystemConfig(uri="github://o:r@main", storage_options=options)._create_target_fs()
    assert made == {"org": "o", "repo": "r", "sha": "v1", "token": "secret"}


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
