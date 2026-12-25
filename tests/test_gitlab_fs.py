"""GitLabFileSystem with python-gitlab against a local server that answers like its API."""

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import threading
from typing import TYPE_CHECKING, Any
from urllib.parse import parse_qsl, unquote, urlparse

import fsspec
import pytest
from upath import UPath

import upathtools
from upathtools import list_files, read_path
from upathtools.filesystems import GitLabFileSystem
from upathtools.filesystems.base import WrapperFileSystem


if TYPE_CHECKING:
    from collections.abc import Iterator


pytest.importorskip("gitlab")
upathtools.register_all_filesystems()
fsspec.get_filesystem_class("gitlab")  # UPath parses URLs with it once it is loaded

FILES = {
    "README.md": b"readme",
    "src/app/main.py": b"main",
    "src/app/a@2x.png": b"image",
    "docs/intro.md": b"intro",
}


class _Api(BaseHTTPRequestHandler):
    requests: list[str]

    def log_message(self, *args: Any) -> None:
        pass

    def _answer(self, data: Any, code: int = 200) -> None:
        body = data if isinstance(data, bytes) else json.dumps(data).encode()
        self.send_response(code)
        self.send_header("Content-Length", str(len(body)))
        content_type = "text/plain" if isinstance(data, bytes) else "application/json"
        self.send_header("Content-Type", content_type)
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self) -> None:
        self.requests.append(self.path)
        url = urlparse(self.path)
        project, _, rest = url.path.split("/projects/")[1].partition("/")
        if unquote(project) not in ("group/project", "1"):
            self._answer({"message": "404 Project Not Found"}, 404)
        elif not rest:
            self._answer({"id": 1, "default_branch": "main"})
        elif rest == "repository/tree":
            self._tree(dict(parse_qsl(url.query)).get("path", ""))
        else:
            path = unquote(rest.removeprefix("repository/files/"))
            name = path.removesuffix("/raw")
            if name not in FILES:
                self._answer({"message": "404 File Not Found"}, 404)
            elif path == name:
                self._answer({"file_path": name, "size": len(FILES[name]), "blob_id": "0"})
            else:
                self._answer(FILES[name])

    def _tree(self, path: str) -> None:
        prefix = f"{path}/" if path else ""
        rests = [file.removeprefix(prefix) for file in FILES if file.startswith(prefix)]
        if not rests:
            self._answer({"message": "404 Tree Not Found"}, 404)
            return
        names = {rest.split("/")[0]: "tree" if "/" in rest else "blob" for rest in rests}
        self._answer([
            {"id": "0", "name": name, "path": prefix + name, "type": kind, "mode": "0"}
            for name, kind in names.items()
        ])


@pytest.fixture
def server() -> Iterator[str]:
    handler = type("Api", (_Api,), {"requests": []})
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{server.server_port}"
    server.shutdown()
    server.server_close()


@pytest.fixture
def fs(server: str) -> GitLabFileSystem:
    return GitLabFileSystem("group/project", url=server, private_token="t")


def test_listed_names_are_paths(fs: GitLabFileSystem) -> None:
    assert sorted(fs.ls("", detail=False)) == ["README.md", "docs", "src"]
    assert sorted(fs.ls("/src/app/", detail=False)) == ["src/app/a@2x.png", "src/app/main.py"]
    assert sorted(fs.find("")) == sorted(FILES)
    assert fs.glob("src/**/*.py") == ["src/app/main.py"]
    for path, content in FILES.items():
        assert fs.cat_file(path) == content
        assert fs.info(path)["name"] == path
        assert fs.cat_file(f"gitlab://group/project@main/{path}") == content
        assert fs.cat_file(f"gitlab://gitlab.example.com/group/project/{path}") == content
        with fs.open(path) as file:
            assert file.read() == content
    assert not fs.exists("no/such")
    with pytest.raises(FileNotFoundError):
        fs.ls("no/such")


@pytest.mark.parametrize("path", ["", "a.md", "g/p/a.md", "g/p@v1/a.md", "x.y/g/p/a.md"])
def test_paths_without_protocol_are_unchanged(path: str) -> None:
    """Idempotent: fsspec strips a path more than once."""
    assert GitLabFileSystem._get_kwargs_from_urls(path) == {}
    assert GitLabFileSystem._strip_protocol(path) == path
    assert GitLabFileSystem._strip_protocol([f"/{path}"]) == [path]


@pytest.mark.parametrize(
    ("url", "options", "path"),
    [
        ("gitlab://g/p", {"project_id": "g/p"}, ""),
        ("gitlab://g/p/src/a.md", {"project_id": "g/p"}, "src/a.md"),
        ("gitlab://g/p/src/a@2x.png", {"project_id": "g/p"}, "src/a@2x.png"),
        ("gitlab://g/p@v1/src/a.md", {"project_id": "g/p", "ref": "v1"}, "src/a.md"),
        (
            "gitlab://git.example.com/g/p@v1.0/a.md",
            {"url": "https://git.example.com", "project_id": "g/p", "ref": "v1.0"},
            "a.md",
        ),
    ],
)
def test_urls(url: str, options: dict[str, str], path: str) -> None:
    assert GitLabFileSystem._get_kwargs_from_urls(url) == options
    assert GitLabFileSystem._strip_protocol(url) == path
    upath = UPath(url)
    assert upath.path == (path or "/")
    assert upath.storage_options == options
    assert str(upath) == url
    child = upath / "sub/f.txt"
    assert str(child) == f"{url}/sub/f.txt"
    assert child.path == f"{path}/sub/f.txt".lstrip("/")
    assert str(child.parent.parent) == url
    assert UPath(str(child)) == child


def test_url_without_the_project() -> None:
    path = UPath("gitlab://src/main.py", project_id=12)
    assert path.path == "src/main.py"
    assert str(path) == "gitlab://src/main.py"
    assert path.storage_options == {"project_id": 12}
    assert UPath("gitlab://src/main.py", project_id="g/p").path == "src/main.py"


async def test_upaths(server: str, fs: GitLabFileSystem) -> None:
    """From a URL (with an instance on another host as an option) and from the filesystem."""
    from_url = UPath("gitlab://group/project@main/src/app/main.py", url=server, private_token="t")
    wrapped = WrapperFileSystem(fs).get_upath("src/app/main.py")
    for path in (from_url, fs.get_upath("src/app/main.py"), wrapped):
        assert path.path == "src/app/main.py"
        assert await read_path(path) == "main"
    for path in (from_url, fs.get_upath("/src/app/main.py")):
        assert path.read_text() == "main"
        parent = path.parent
        names = {"src/app/main.py", "src/app/a@2x.png"}
        assert {p.path for p in parent.iterdir()} == names
        assert {p.path for p in parent.glob("*")} == names
        assert {p.path for p in await list_files(parent)} == names
    assert str(fs.get_upath("src", as_async=True).path) == "src"
    assert [p.path async for p in fs.get_upath().aiterdir()] == ["README.md", "src", "docs"]
