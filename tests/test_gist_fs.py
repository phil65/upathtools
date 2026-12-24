"""GistFileSystem in user mode and single gist mode (no network: the API is faked)."""

import json
from typing import Any

import httpx2
import pytest

from upathtools.filesystems import GistFileSystem


GISTS = {"g1": "bob", "g2": "bob", "secret": "token-owner"}


@pytest.fixture(autouse=True)
def _no_token_from_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in ("GITHUB_TOKEN", "GH_TOKEN"):
        monkeypatch.delenv(name, raising=False)


@pytest.fixture
def requests() -> list[httpx2.Request]:
    return []


@pytest.fixture
def gist_fs(requests: list[httpx2.Request]):
    """Create a GistFileSystem on a fake API: gists of two users, each with one a.txt."""

    def gist(gist_id: str) -> dict[str, Any]:
        url = f"https://gist.example.invalid/{gist_id}/a.txt"
        files = {"a.txt": {"filename": "a.txt", "size": 2, "raw_url": url}}
        return {"id": gist_id, "files": files, "owner": {"login": GISTS[gist_id]}}

    def api(request: httpx2.Request) -> httpx2.Response:
        requests.append(request)
        path = request.url.path
        if request.url.host == "gist.example.invalid":
            return httpx2.Response(200, text=path.split("/")[1])
        if path == "/users/bob/gists":
            return httpx2.Response(200, json=[gist("g1"), gist("g2")])
        if path == "/gists":
            return httpx2.Response(200, json=[gist("secret")])
        gist_id = path.removeprefix("/gists/")
        if gist_id not in GISTS:
            return httpx2.Response(404)
        if request.method == "DELETE":
            return httpx2.Response(204)
        return httpx2.Response(200, json=gist(gist_id))

    def create(**kwargs: Any) -> GistFileSystem:
        return GistFileSystem(
            asynchronous=True,
            skip_instance_cache=True,
            client_kwargs={"transport": httpx2.MockTransport(api)},
            **kwargs,
        )

    return create


async def test_gists_are_directories_in_user_mode(gist_fs) -> None:
    fs = gist_fs(username="bob")
    for gist_id in ("g1", "secret"):  # listed, and only found by its ID
        info = await fs._info(gist_id)
        assert (info["name"], info["type"]) == (gist_id, "directory")
        assert await fs._isdir(gist_id)
        assert not await fs._isfile(gist_id)


async def test_user_mode_names_include_the_gist(gist_fs) -> None:
    fs = gist_fs(username="bob")
    for _ in range(2):  # the second time from the cache
        assert await fs._ls("g1", detail=False) == ["g1/a.txt"]
        assert [item["name"] for item in await fs._ls("g1/a.txt")] == ["g1/a.txt"]
        assert (await fs._info("g1/a.txt"))["name"] == "g1/a.txt"
    found = await fs._find("")
    assert found == ["g1/a.txt", "g2/a.txt"]
    assert [await fs._cat_file(path) for path in found] == [b"g1", b"g2"]


async def test_single_gist_mode_names_are_file_names(gist_fs) -> None:
    fs = gist_fs(gist_id="g1")
    assert await fs._ls("", detail=False) == ["a.txt"]
    assert (await fs._info("a.txt"))["name"] == "a.txt"
    assert await fs._find("") == ["a.txt"]
    assert await fs._cat_file("a.txt") == b"g1"


@pytest.mark.parametrize("recursive", [False, True])
async def test_rm_deletes_a_file_in_single_gist_mode(gist_fs, requests, recursive) -> None:
    fs = gist_fs(gist_id="g1", token="t")
    await fs._rm("a.txt", recursive=recursive)
    assert [(r.method, r.url.path) for r in requests] == [("PATCH", "/gists/g1")]
    assert json.loads(requests[0].content) == {"files": {"a.txt": None}}


async def test_rm_deletes_a_single_gist_only_with_recursive(gist_fs, requests) -> None:
    fs = gist_fs(gist_id="g1", token="t")
    with pytest.raises(ValueError, match="recursive=True"):
        await fs._rm("")
    assert not requests
    await fs._rm("", recursive=True)
    assert [(r.method, r.url.path) for r in requests] == [("DELETE", "/gists/g1")]


async def test_username_lists_that_users_gists_with_a_token(gist_fs, monkeypatch) -> None:
    assert await gist_fs(username="bob", token="t")._ls("", detail=False) == ["g1", "g2"]
    monkeypatch.setenv("GITHUB_TOKEN", "t")
    assert await gist_fs(username="bob")._ls("", detail=False) == ["g1", "g2"]
    # only a token: the gists of its owner
    assert await gist_fs()._ls("", detail=False) == ["secret"]
