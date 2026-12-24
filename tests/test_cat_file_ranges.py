"""Byte ranges of remote filesystems that download whole files (no network: faked)."""

import base64
from typing import Any

import httpx2
import pytest

from upathtools.filesystems import NotionFileSystem
from upathtools.filesystems.remote_filesystems.github_fs import GithubFileSystem


DATA = b"0123456789"
RANGES = [(None, None), (2, 5), (4, None), (None, 3), (-3, None), (None, -2), (8, 50)]


def _github_api(request: httpx2.Request) -> httpx2.Response:
    """GitHub REST for a repository with a small file and one without inline content."""
    path = request.url.path
    if "/git/trees/" in path:
        entry = {"type": "blob", "mode": "100644", "sha": "s", "size": len(DATA)}
        tree = [{**entry, "path": name} for name in ("small.bin", "large.bin")]
        return httpx2.Response(200, json={"tree": tree})
    if path.endswith("/contents/small.bin"):
        return httpx2.Response(200, json={"content": base64.b64encode(DATA).decode()})
    if path.endswith("/contents/large.bin"):
        url = "https://raw.example.invalid/large.bin"
        return httpx2.Response(200, json={"content": "", "download_url": url})
    return httpx2.Response(200, content=DATA)


def _github_fs(**kwargs: Any) -> GithubFileSystem:
    client_kwargs = {"transport": httpx2.MockTransport(_github_api)}
    return GithubFileSystem(
        "o", "r", sha="main", skip_instance_cache=True, client_kwargs=client_kwargs, **kwargs
    )


@pytest.mark.parametrize(("start", "end"), RANGES)
@pytest.mark.parametrize("path", ["small.bin", "large.bin"])
async def test_github_cat_file_range(path: str, start: int | None, end: int | None) -> None:
    fs = _github_fs(asynchronous=True)
    assert await fs._cat_file(path, start=start, end=end) == DATA[start:end]


def test_github_ranges_through_fsspec() -> None:
    fs = _github_fs()
    assert fs.cat_ranges(["small.bin"] * 2, [2, 5], [5, 8]) == [b"234", b"567"]
    assert fs.read_block("small.bin", 2, 3) == b"234"
    with fs.open("small.bin") as file:
        file.seek(5)
        assert file.read(3) == b"567"


@pytest.mark.parametrize(("start", "end"), RANGES)
async def test_notion_cat_file_range(
    monkeypatch: pytest.MonkeyPatch, start: int | None, end: int | None
) -> None:
    fs = NotionFileSystem(token="t", parent_page_id="p", skip_instance_cache=True)

    async def get_page_id(path: str) -> str:
        return "page"

    async def read_page(page_id: str) -> str:
        return DATA.decode()

    monkeypatch.setattr(fs, "_get_page_id_from_path", get_page_id)
    monkeypatch.setattr(fs, "_read_page_content", read_page)
    assert await fs._cat_file("Page", start=start, end=end) == DATA[start:end]
