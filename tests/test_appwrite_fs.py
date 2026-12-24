"""AppwriteFileSystem writes, with the real SDK on a fake server (no network)."""

import json
from typing import Any

import pytest
import requests

from upathtools.filesystems import AppwriteFileSystem


class FakeServer:
    """The file endpoints of one bucket."""

    def __init__(self) -> None:
        self.files: dict[str, dict[str, Any]] = {}
        self.content: dict[str, bytes] = {}
        self.errors: dict[str, int] = {}  # HTTP method: status code

    def add(self, name: str, content: bytes, folder: str = "") -> dict[str, Any]:
        folder = f"{folder}/" if folder else ""
        file_id = f"id{len(self.content)}"
        file = {"$id": file_id, "name": name, "folder": folder, "key": folder + name}
        self.files[file_id] = file | {"sizeOriginal": len(content)}
        self.content[file_id] = content
        return self.files[file_id]

    def request(self, method: str, url: str, **kwargs: Any) -> requests.Response:
        response = requests.Response()
        response.status_code = self.errors.get(method, 200)
        response.headers["Content-Type"] = "application/json"
        parts = url.partition("/files")[2].strip("/").split("/")
        result: Any = {}
        if method in self.errors:
            result = {"message": f"{method} rejected"}
        elif method == "post":
            name, content = kwargs["files"]["file"]
            result = self.add(name, content, kwargs["data"].get("folder", ""))
        elif method == "delete":
            del self.files[parts[0]]
        elif parts[-1] == "download":
            response.headers["Content-Type"] = "text/plain"
            response._content = self.content[parts[0]]
            return response
        elif parts[0]:
            result = self.files[parts[0]]
        else:
            result = {"total": len(self.files), "files": list(self.files.values())}
        response._content = json.dumps(result).encode()
        return response


@pytest.fixture
def server(monkeypatch: pytest.MonkeyPatch) -> FakeServer:
    server = FakeServer()
    monkeypatch.setattr(requests, "request", server.request)
    return server


@pytest.fixture
def fs() -> AppwriteFileSystem:
    return AppwriteFileSystem(
        endpoint="https://appwrite.invalid/v1", project="p", key="k", skip_instance_cache=True
    )


@pytest.mark.parametrize("path", ["notes.txt", "dir/sub/notes.txt"])
async def test_written_files_are_found_by_their_path(server, fs, path) -> None:
    await fs._pipe_file(f"b/{path}", b"new")
    assert [file["key"] for file in server.files.values()] == [path]
    assert await fs._cat_file(f"b/{path}") == b"new"
    assert (await fs._info(f"b/{path}"))["name"] == path
    parent = f"b/{path}".rpartition("/")[0]
    assert await fs._ls(f"{parent}/", detail=False) == [path]
    assert await fs._isdir("b/dir") == path.startswith("dir/")


async def test_same_name_in_another_folder_is_another_file(server, fs) -> None:
    server.add("notes.txt", b"other", folder="dir")
    await fs._pipe_file("b/notes.txt", b"new")
    assert await fs._cat_file("b/dir/notes.txt") == b"other"
    assert await fs._cat_file("b/notes.txt") == b"new"


async def test_files_of_servers_without_folders(server, fs) -> None:
    file = server.add("dir/notes.txt", b"data")
    del file["folder"], file["key"]
    assert await fs._cat_file("b/dir/notes.txt") == b"data"
    assert await fs._ls("b/dir/", detail=False) == ["dir/notes.txt"]


async def test_overwrite_replaces_the_file(server, fs) -> None:
    server.add("notes.txt", b"old")
    await fs._pipe_file("b/notes.txt", b"new")
    assert len(server.files) == 1
    assert await fs._cat_file("b/notes.txt") == b"new"


async def test_rejected_upload_keeps_the_existing_file(server, fs) -> None:
    server.add("notes.txt", b"old")
    server.errors["post"] = 413
    with pytest.raises(OSError, match="post rejected"):
        await fs._pipe_file("b/notes.txt", b"new")
    assert await fs._cat_file("b/notes.txt") == b"old"


async def test_failed_delete_of_the_previous_version_raises(server, fs) -> None:
    server.add("notes.txt", b"old")
    server.errors["delete"] = 500
    with pytest.raises(OSError, match="failed to delete its previous version"):
        await fs._pipe_file("b/notes.txt", b"new")
    server.errors["delete"] = 404  # someone else deleted it already
    await fs._pipe_file("b/notes.txt", b"new")
