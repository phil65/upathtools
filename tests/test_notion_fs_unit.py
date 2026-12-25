"""Unit tests for NotionFileSystem path resolution and writes (no network)."""

import json
from typing import Any

import httpx
from notion_client import AsyncClient
import pytest

from upathtools.filesystems import NotionFileSystem


def _make_workspace() -> tuple[NotionFileSystem, list[str], dict[str, Any]]:
    """Create a NotionFileSystem backed by an in-memory httpx MockTransport."""
    pages: dict[str, tuple[str, str]] = {
        "hr-notes": ("Notes", "HR"),
        "proj": ("Project", "ROOT"),
        "my-notes": ("Notes", "proj"),
    }
    blocks: dict[str, list[dict[str, Any]]] = {
        "proj": [
            {
                "id": "para-1",
                "type": "paragraph",
                "paragraph": {"rich_text": [{"plain_text": "old"}]},
            },
            {"id": "my-notes", "type": "child_page", "child_page": {"title": "Notes"}},
            {"id": "db-1", "type": "child_database", "child_database": {"title": "Tasks"}},
        ],
    }
    log: list[str] = []

    def _page_obj(page_id: str) -> dict[str, Any]:
        title, parent = pages[page_id]
        t = [{"type": "text", "text": {"content": title}, "plain_text": title}]
        return {
            "id": page_id,
            "parent": {"type": "page_id", "page_id": parent},
            "properties": {"title": {"title": t}},
        }

    def handle(req: httpx.Request) -> httpx.Response:
        parts = req.url.path.removeprefix("/v1/").split("/")
        body = json.loads(req.content or b"{}")
        out: dict[str, Any] = {"results": []}

        if parts == ["search"]:
            log.append(f"search {body.get('query')}")
            out = {
                "results": [
                    _page_obj(i) for i in pages if body["query"].lower() in pages[i][0].lower()
                ]
            }
        elif req.method == "GET" and parts[:1] == ["blocks"] and parts[-1:] == ["children"]:
            block_id = parts[1]
            if block_id in blocks:
                out = {"results": list(blocks[block_id]), "has_more": False}
            else:
                out = {
                    "results": [
                        {"id": i, "type": "child_page", "child_page": {"title": title}}
                        for i, (title, parent) in pages.items()
                        if parent == block_id
                    ],
                    "has_more": False,
                }
        elif req.method == "DELETE" and parts[0] == "blocks":
            log.append(f"delete block {parts[1]}")
        elif req.method == "PATCH" and parts[0] == "blocks" and parts[2] == "children":
            log.append(f"append to {parts[1]}")
        elif req.method == "POST" and parts == ["pages"]:
            parent_id = body["parent"]["page_id"]
            title = body["properties"]["title"]["title"][0]["text"]["content"]
            new_id = f"new-{title}"
            pages[new_id] = (title, parent_id)
            log.append(f"create page {title} under {parent_id}")
            out = {"id": new_id}
        elif req.method == "PATCH" and parts[0] == "pages":
            if body.get("archived"):
                log.append(f"archive page {parts[1]}")
            else:
                log.append(f"update page {parts[1]}")
        return httpx.Response(200, json=out)

    fs = NotionFileSystem("token", "ROOT", asynchronous=True, skip_instance_cache=True)
    fs.notion = AsyncClient(
        auth="token",
        client=httpx.AsyncClient(transport=httpx.MockTransport(handle)),
    )
    return fs, log, {"pages": pages, "blocks": blocks}


async def test_path_resolution_respects_hierarchy_and_root() -> None:
    """Regression test for #16: never resolve pages outside parent_page_id via search."""
    fs, log, _ = _make_workspace()
    await fs._rm("/Project/Notes")
    assert log == ["archive page my-notes"]

    fs2, log2, _ = _make_workspace()
    assert await fs2._ls("/") == ["Project"]
    with pytest.raises(FileNotFoundError):
        await fs2._rm("/Notes")
    assert log2 == []


async def test_write_preserves_subpages_and_creates_under_resolved_parent() -> None:
    """Regression test for #16: overwriting keeps child pages; new pages use parent."""
    fs, log, _ = _make_workspace()
    await fs._pipe_file("/Project", b"updated text")
    assert "delete block para-1" in log
    assert "delete block my-notes" not in log
    assert "delete block db-1" not in log

    fs2, log2, _ = _make_workspace()
    await fs2._pipe_file("/Project/New", b"child text")
    assert "create page New under proj" in log2

    fs3, log3, _ = _make_workspace()
    with pytest.raises(FileNotFoundError):
        await fs3._pipe_file("/MissingParent/New", b"orphan")
    assert not any(entry.startswith("create page") for entry in log3)


async def test_write_keeps_subpages_in_other_blocks() -> None:
    fs, log, state = _make_workspace()
    page = {"id": "inner", "type": "child_page", "child_page": {"title": "Inner"}}
    column = {"id": "column", "type": "column", "has_children": True}
    state["blocks"]["proj"].append({"id": "columns", "type": "column_list", "has_children": True})
    state["blocks"]["columns"] = [column]
    state["blocks"]["column"] = [page]
    await fs._pipe_file("/Project", b"updated text")
    assert [entry for entry in log if entry.startswith("delete")] == ["delete block para-1"]


@pytest.mark.parametrize(
    ("content", "mode", "error"),
    [(b"\xff", "overwrite", UnicodeDecodeError), (b"text", "create", FileExistsError)],
)
async def test_refused_write_deletes_nothing(content: bytes, mode: Any, error: type) -> None:
    fs, log, _ = _make_workspace()
    with pytest.raises(error):
        await fs._pipe_file("/Project", content, mode=mode)
    assert log == []
