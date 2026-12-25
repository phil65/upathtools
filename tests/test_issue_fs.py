"""IssueFileSystem against a local server that answers like GitHub's API."""

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import threading
from typing import TYPE_CHECKING, Any

import pytest

from upathtools.filesystems import IssueFileSystem


if TYPE_CHECKING:
    from collections.abc import Iterator


pytest.importorskip("httpx2")

BODY = "    It crashes.\n\n---\n\n**Labels:** are missing\n\n# Log\n\n**Issue #6** | too"


@pytest.fixture
def issue(monkeypatch: pytest.MonkeyPatch) -> Iterator[dict[str, Any]]:
    data: dict[str, Any] = {
        "number": 7,
        "title": "Crash on start",
        "body": BODY,
        "state": "open",
        "user": {"login": "ann"},
        "labels": [{"name": "bug"}],
        "assignees": [],
    }

    class Api(BaseHTTPRequestHandler):
        def log_message(self, *args: Any) -> None:
            pass

        def do_GET(self) -> None:
            content = json.dumps(data).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(content)))
            self.end_headers()
            self.wfile.write(content)

        def do_PATCH(self) -> None:
            data.update(json.loads(self.rfile.read(int(self.headers["Content-Length"]))))
            self.do_GET()

        do_POST = do_PATCH  # noqa: N815

    server = ThreadingHTTPServer(("127.0.0.1", 0), Api)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    url = f"http://127.0.0.1:{server.server_port}/issues"
    monkeypatch.setattr(IssueFileSystem, "issue_url", f"{url}/{{issue_number}}")
    monkeypatch.setattr(IssueFileSystem, "issues_url", url)
    yield data
    server.shutdown()
    server.server_close()


@pytest.fixture
def fs() -> IssueFileSystem:
    return IssueFileSystem(org="o", repo="r", token="t")


@pytest.mark.parametrize("labels", [[], [{"name": "bug"}, {"name": "ui"}]])
@pytest.mark.parametrize("path", ["7.md", "7", "copy.md"])
def test_writing_back_what_was_read(
    issue: dict[str, Any], fs: IssueFileSystem, labels: list[Any], path: str
) -> None:
    issue["labels"] = labels
    for _ in range(2):
        fs.pipe_file(path, fs.cat_file("7.md"))
        assert (issue["title"], issue["body"]) == ("Crash on start", BODY)
    fs.pipe_file(path, fs.cat_file("7.md").replace(b"crashes", b"crashes again"))
    assert issue["body"] == BODY.replace("crashes", "crashes again")


def test_edited_title_and_windows_line_ends(issue: dict[str, Any], fs: IssueFileSystem) -> None:
    text = fs.cat_file("7.md").replace(b"# Crash on start", b"# New title", 1)
    fs.pipe_file("7.md", text.replace(b"\n", b"\r\n"))
    assert issue["title"] == "New title"
    assert issue["body"] == BODY.replace("\n", "\r\n")


def test_edited_header(issue: dict[str, Any], fs: IssueFileSystem) -> None:
    text = "# Crash on start\n\n**Issue #7** | **State:** done\n\nIt crashes."
    fs.pipe_file("7.md", text.encode())
    assert issue["body"] == "It crashes."


@pytest.mark.parametrize("path", ["new.md", "7.md"])
@pytest.mark.parametrize(
    "body",
    [
        "**Issue #6** | **State:** this line should be shown\n\ntext",
        "**Issue #6** | **State:** open\n---\ntext",
        "**Issue #6** | **State:** open | **Author:** @ann\ntext",
    ],
)
def test_text_that_starts_like_the_header(
    issue: dict[str, Any], fs: IssueFileSystem, path: str, body: str
) -> None:
    fs.pipe_file(path, f"# Title\n\n{body}".encode())
    assert (issue["title"], issue["body"]) == ("Title", body)
    fs.pipe_file(path, body.encode(), title="Title")
    assert issue["body"] == body


def test_title_argument(issue: dict[str, Any], fs: IssueFileSystem) -> None:
    fs.pipe_file("7.md", fs.cat_file("7.md"), title="Other")
    assert (issue["title"], issue["body"]) == ("Other", BODY)


@pytest.mark.parametrize("body", ["", "text", "---\n\ntext", "**Labels:** x\n\n---\n\ntext"])
def test_other_text_is_not_changed(issue: dict[str, Any], fs: IssueFileSystem, body: str) -> None:
    fs.pipe_file("7.md", f"# Title\n\n{body}".encode())
    assert (issue["title"], issue["body"]) == ("Title", body)
    fs.pipe_file("7.md", body.encode(), title="Title")
    assert issue["body"] == body
    fs.pipe_file("7.md", fs.cat_file("7.md"))
    assert issue["body"] == body
