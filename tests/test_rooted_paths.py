"""Paths can't lead out of a rooted filesystem or out of a GitHub repository."""

import base64
from typing import TYPE_CHECKING

from fsspec.implementations.local import LocalFileSystem
import httpx2
import pytest
from upath import UPath

from upathtools.filesystems import IsolatedMemoryFileSystem, SkillsFileSystem, UnionFileSystem
from upathtools.filesystems.base import WrapperFileSystem
from upathtools.filesystems.remote_filesystems.github_fs import GithubFileSystem
from upathtools.helpers import upath_to_fs


if TYPE_CHECKING:
    from collections.abc import Callable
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
