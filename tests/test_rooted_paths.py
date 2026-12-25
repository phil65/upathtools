"""Paths can't lead out of a rooted filesystem or out of a GitHub repository."""

import base64
from functools import partial
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
import os
import threading
from typing import TYPE_CHECKING
import zipfile

from fsspec.implementations.local import LocalFileSystem
import httpx2
import pytest
from upath import UPath

from upathtools.filesystems import IsolatedMemoryFileSystem, SkillsFileSystem, UnionFileSystem
from upathtools.filesystems.base import WrapperFileSystem
from upathtools.filesystems.remote_filesystems.github_fs import GithubFileSystem
from upathtools.helpers import copy, upath_to_fs
from upathtools_config import PathConfig, URIFileSystemConfig


if TYPE_CHECKING:
    from collections.abc import Callable, Iterator
    from pathlib import Path

    from fsspec.asyn import AsyncFileSystem


ROOTED: dict[str, Callable[[Path], AsyncFileSystem]] = {
    "upath": lambda root: upath_to_fs(UPath(root)),
    "str": lambda root: upath_to_fs(str(root)),
    "file-url": lambda root: upath_to_fs(f"file://{root.as_posix()}"),
    "local-url": lambda root: upath_to_fs(f"local://{root.as_posix()}"),
    "nested": lambda root: upath_to_fs(UPath(root.parent) / root.name),
    "skills": lambda root: SkillsFileSystem(UPath(root), asynchronous=True),
}


@pytest.fixture
def root(tmp_path: Path) -> Path:
    root = tmp_path / "root"
    (root / "sub").mkdir(parents=True)
    (root / "page.txt").write_text("inside")
    (tmp_path / "host.txt").write_text("host")
    return root


@pytest.mark.parametrize("make", ROOTED.values(), ids=ROOTED.keys())
@pytest.mark.parametrize("path", ["../host.txt", "/../host.txt", "sub/../../host.txt"])
async def test_paths_above_the_root_are_refused(
    root: Path, make: Callable[[Path], AsyncFileSystem], path: str
) -> None:
    fs = make(root)
    with pytest.raises((ValueError, FileNotFoundError)):
        await fs._cat_file(path)
    with pytest.raises((ValueError, FileNotFoundError)):
        await fs._rm_file(path)
    with pytest.raises((ValueError, FileNotFoundError)):
        await fs._pipe_file(path.replace("host", "new"), b"x")
    assert (root.parent / "host.txt").read_text() == "host"
    assert not (root.parent / "new.txt").exists()


@pytest.mark.parametrize("make", ROOTED.values(), ids=ROOTED.keys())
async def test_paths_below_the_root_work(
    root: Path, make: Callable[[Path], AsyncFileSystem]
) -> None:
    fs = make(root)
    assert await fs._cat_file("page.txt") == b"inside"
    assert await fs._cat_file("sub/../page.txt") == b"inside"
    await fs._pipe_file("sub/..new..txt", b"x")
    assert (root / "sub" / "..new..txt").read_bytes() == b"x"


@pytest.mark.parametrize("path", ["/m/../host.txt", "/m/sub/../../host.txt"])
async def test_mounted_root_is_confined(root: Path, path: str) -> None:
    fs = WrapperFileSystem(IsolatedMemoryFileSystem())
    fs.mount("/m", fs=LocalFileSystem(), root=root.as_posix())
    assert await fs._cat_file("/m/page.txt") == b"inside"
    with pytest.raises((ValueError, FileNotFoundError)):
        await fs._cat_file(path)
    with pytest.raises((ValueError, FileNotFoundError)):
        await fs._pipe_file(path, b"x")
    assert (root.parent / "host.txt").read_text() == "host"


async def test_union_of_paths_is_confined(root: Path) -> None:
    fs = UnionFileSystem({"docs": UPath(root)})
    assert await fs._cat_file("docs/page.txt") == b"inside"
    with pytest.raises((ValueError, FileNotFoundError)):
        await fs._cat_file("docs/../../host.txt")


@pytest.fixture
def requests() -> list[httpx2.Request]:
    return []


@pytest.fixture
def github(requests: list[httpx2.Request]) -> GithubFileSystem:
    def answer(request: httpx2.Request) -> httpx2.Response:
        requests.append(request)
        return httpx2.Response(200, json={"content": base64.b64encode(b"text").decode()})

    return GithubFileSystem(
        org="me",
        repo="docs",
        sha="main",
        token="secret",
        username="me",
        asynchronous=True,
        skip_instance_cache=True,
        client_kwargs={"transport": httpx2.MockTransport(answer)},
    )


@pytest.mark.parametrize(
    "path", ["../../../other/private/contents/x.txt", "a/../../x.txt", "a/./x.txt", ".."]
)
async def test_github_path_stays_in_the_repository(
    github: GithubFileSystem, requests: list[httpx2.Request], path: str
) -> None:
    with pytest.raises(FileNotFoundError):
        await github._cat_file(path)
    assert not requests


async def test_github_path_is_quoted(
    github: GithubFileSystem, requests: list[httpx2.Request]
) -> None:
    assert await github._cat_file("a b/%2e%2e/what?ref=x.txt") == b"text"
    [request] = requests
    assert request.url.raw_path == (
        b"/repos/me/docs/contents/a%20b/%252e%252e/what%3Fref%3Dx.txt?ref=main"
    )


# --- the same path in another spelling: HTTP clients and servers decode it ---

ABOVE = [
    "../secret.txt",
    "%2e%2e/secret.txt",
    ".%2E/secret.txt",
    "..%2Fsecret.txt",
    "%252e%252e/secret.txt",
    "..\\secret.txt",
    "%2e%2e%5Csecret.txt",
    ".\t./secret.txt",
    "%2e/../secret.txt",
    "a%2Fb/%2e%2e/../secret.txt",
    "a\\b/../../secret.txt",
    "..?x",
    "..#x",
    "%2e%2e?x",
    ".%2e?a/b",
    "%252e%252e%2523x",
    "a/../..?x",
    "%2e%%32e/secret.txt",
]


@pytest.fixture
def server(tmp_path: Path) -> Iterator[tuple[str, list[str]]]:
    """A local server for tmp_path: its URL, and the paths it was asked for."""
    (tmp_path / "public/a b").mkdir(parents=True)
    (tmp_path / "secret.txt").write_text("secret")
    for name in ("page.txt", "a b/100%.txt", "..x"):
        (tmp_path / "public" / name).write_text("page")
    requests: list[str] = []

    class Handler(SimpleHTTPRequestHandler):
        def log_request(self, *args: object) -> None:
            requests.append(self.path)

        def log_message(self, *args: object) -> None: ...

    server = ThreadingHTTPServer(("127.0.0.1", 0), partial(Handler, directory=str(tmp_path)))
    thread = threading.Thread(target=server.serve_forever)
    thread.start()
    yield f"http://127.0.0.1:{server.server_port}/public", requests
    server.shutdown()
    thread.join()
    server.server_close()


@pytest.mark.parametrize("path", ABOVE)
def test_encoded_paths_above_the_root_are_refused(server: tuple[str, list[str]], path: str) -> None:
    url, requests = server
    fs = upath_to_fs(UPath(url), asynchronous=False)
    with pytest.raises(ValueError, match="escapes"):
        fs.cat_file(path)
    assert not requests


def test_encoded_paths_below_the_root_work(server: tuple[str, list[str]]) -> None:
    url, _ = server
    fs = upath_to_fs(UPath(url), asynchronous=False)
    for path in (
        "page.txt",
        "a%20b/100%25.txt",
        "a%20b/%2e%2e/page.txt",
        "a b/../page.txt",
        "..x",
        "page.txt?q=../x",
    ):
        assert fs.cat_file(path) == b"page"


@pytest.mark.parametrize("unit", ["25", "%32%35"])
def test_long_encoded_path(unit: str) -> None:
    """The check takes time in proportion to the length."""
    from upathtools.filesystems.base.rooted import _escapes_root

    text = "a%" + unit * 50_000 + "2e"
    assert not _escapes_root(text)
    assert _escapes_root(f"../{text}")
    assert _escapes_root(f"{text}/../..")


# --- paths of a config with a root ---


@pytest.mark.parametrize("path", [*ABOVE, "/../secret.txt", "page.txt/../../secret.txt"])
def test_config_paths_above_the_root_are_refused(root: Path, path: str) -> None:
    config = URIFileSystemConfig(uri=root.as_uri())
    with pytest.raises(ValueError, match="escapes"):
        config.create_upath(path)
    with pytest.raises(ValueError, match="escapes"):
        PathConfig(filesystem=config, path=path).create_upath()


def test_config_paths_below_the_root_work(root: Path) -> None:
    config = URIFileSystemConfig(uri=root.as_uri())
    for path in ("page.txt", "/page.txt", "sub/../page.txt", "./page.txt"):
        assert config.create_upath(path).read_text() == "inside"
    assert PathConfig(filesystem=config).create_upath().is_dir()
    assert URIFileSystemConfig(uri="memory://").create_upath("a/../../b").path  # no root: as given


@pytest.mark.skipif(os.name == "nt", reason="needs symlinks")
def test_parent_of_a_link_inside_the_root_is_inside(tmp_path: Path) -> None:
    root = tmp_path / "root"
    (root / "a/b").mkdir(parents=True)
    (root / "shared").mkdir()
    (root / "a/b/link").symlink_to("../../shared")  # `link/..` is the root itself
    (root / "a/x").write_text("inside")
    (tmp_path / "x").write_text("outside")
    path = "a/b/link/../../x"
    config = URIFileSystemConfig(uri=f"file://{root.as_posix()}")
    assert config.create_fs().cat_file(path) == b"inside"
    assert config.create_upath(path).read_text() == "inside"
    fs = UnionFileSystem({"m": root.as_posix()}, asynchronous=False)
    fs.pipe_file(f"m/{path}", b"new")
    assert (tmp_path / "x").read_text() == "outside"
    assert (root / "a/x").read_text() == "new"


def test_copy_of_an_archive_stays_in_the_target(tmp_path: Path) -> None:
    with zipfile.ZipFile(tmp_path / "a.zip", "w") as archive:
        archive.writestr("../../evil", "x")
    target = tmp_path / "a/b"
    with pytest.raises(ValueError, match="leads out"):
        copy(UPath("", protocol="zip", fo=str(tmp_path / "a.zip")), target / "c")
    assert not (tmp_path / "a/evil").exists()
    assert not (tmp_path / "evil").exists()
