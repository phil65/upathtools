"""Filesystems with a virtual structure list full paths, which fsspec's `find` and `glob` need."""

import json
from typing import TYPE_CHECKING, Any

from pydantic import BaseModel
import pytest

from upathtools.filesystems import (
    BaseModelFileSystem,
    BaseModelInstanceFileSystem,
    DistributionFileSystem,
    JsonSchemaFileSystem,
    MarkdownFileSystem,
    OpenAPIFileSystem,
    PackageFileSystem,
    TreeSitterFileSystem,
)
from upathtools.filesystems.delegating_fs import DelegatingFileSystem


if TYPE_CHECKING:
    from pathlib import Path

    from fsspec import AbstractFileSystem


class Address(BaseModel):
    street: str = "s"


class Node(BaseModel):
    """Contains itself."""

    address: Address = Address()
    parent: Node | None = None
    parts: list[Address] = []
    data: dict[str, Any] = {}


ADDRESS = {"type": "object", "properties": {"street": {"type": "string"}}}
SCHEMA = {
    "type": "object",
    "properties": {
        "address": ADDRESS,
        "many": {"type": "array", "items": {"$ref": "#/$defs/Node"}},
    },
    "$defs": {
        "Node": {"type": "object", "properties": {"next": {"$ref": "#/$defs/Node"}}},
        "Any": {"anyOf": [ADDRESS, {"type": "string"}]},
    },
}
RESPONSES = {"responses": {"200": {"description": "ok"}}}
ITEM_ID = {"name": "id", "in": "path", "required": True, "schema": {"type": "string"}}
SPEC = {
    "openapi": "3.0.0",
    "info": {"title": "t", "version": "1"},
    "servers": [{"url": "https://example.com"}],
    "tags": [{"name": "x"}],
    "paths": {
        "/users": {"get": RESPONSES},
        "/users/{id}": {"get": {**RESPONSES, "parameters": [ITEM_ID]}},
    },
    "components": {"schemas": {"User": ADDRESS}},
}


def _instance() -> Node:
    node = Node(parts=[Address(street="a"), Address(street="b")], data={"k": {"deep": 1}})
    node.parent = node
    return node


@pytest.fixture(
    params=[
        ("package", ["top", "sub/leaf"], ["sub"]),
        ("distribution", ["listed_pkg/top", "listed_pkg/sub/leaf"], ["listed_pkg/sub"]),
        ("markdown", ["A/B", "C/B"], ["A", "C"]),
        ("treesitter", ["Foo/bar", "Baz/bar"], ["Foo", "Baz"]),
        ("basemodel", ["address/street", "parent", "address/__schema__"], ["address", "parts"]),
        (
            "instance",
            ["address/street", "parent", "parts/1/street", "data/k/deep", "parts/__length__"],
            ["address", "parts", "parts/0", "data/k"],
        ),
        (
            "jsonschema",
            ["properties/address/properties/street", "$defs/Node/properties/next"],
            ["properties/address", "properties/many/items", "$defs/Any/anyOf/0"],
        ),
        (
            "openapi",
            ["info/title", "servers/0", "paths/users/GET", "paths/users/{id}/GET"],
            ["info", "paths/users", "paths/users/{id}", "components/schemas"],
        ),
    ],
    ids=lambda param: param[0],
)
def case(
    request: pytest.FixtureRequest, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> tuple[AbstractFileSystem, str, list[str], list[str]]:
    """Filesystem, root to search, and some of its files and directories."""
    kind, files, dirs = request.param
    fs: AbstractFileSystem
    match kind:
        case "package" | "distribution":
            for file in ("__init__.py", "top.py", "sub/__init__.py", "sub/leaf.py"):
                path = tmp_path / "listed_pkg" / file
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text("x = 1\n")
            monkeypatch.syspath_prepend(tmp_path)
            fs = PackageFileSystem("listed_pkg") if kind == "package" else DistributionFileSystem()
        case "markdown":
            fs = MarkdownFileSystem.from_content(b"# A\n## B\ntext\n# C\n## B\nother\n")
        case "treesitter":
            pytest.importorskip("tree_sitter")
            code = b"class Foo:\n    def bar(self): pass\nclass Baz:\n    def bar(self): pass\n"
            fs = TreeSitterFileSystem.from_content(code)
        case "basemodel":
            fs = BaseModelFileSystem(Node)
        case "instance":
            fs = BaseModelInstanceFileSystem(_instance())
        case "jsonschema":
            fs = JsonSchemaFileSystem.from_content(json.dumps(SCHEMA).encode())
        case "openapi":
            pytest.importorskip("openapi3")
            fs = OpenAPIFileSystem.from_content(json.dumps(SPEC).encode())
    return fs, "listed_pkg" if kind == "distribution" else "", files, dirs


def test_listed_paths_can_be_opened(
    case: tuple[AbstractFileSystem, str, list[str], list[str]],
) -> None:
    fs, root, files, dirs = case
    for path in [root, *dirs]:
        entries = fs.ls(path)
        assert entries
        assert [info["name"] for info in entries] == fs.ls(path, detail=False)
        assert [info["name"] for info in fs.ls(f"/{path}")] == fs.ls(path, detail=False)
        for info in entries:
            name = info["name"]
            assert name.startswith(f"{path}/" if path else "")
            assert info["type"] in ("directory", "file")
            assert fs.info(name)["name"] == name
            assert fs.exists(name)
            if info["type"] == "directory":
                assert fs.isdir(name)
                assert fs.ls(name)
    for file in files:
        if file != "parent":  # contains itself: can't be serialized
            assert isinstance(fs.cat_file(file), bytes)


def test_find_and_glob(case: tuple[AbstractFileSystem, str, list[str], list[str]]) -> None:
    fs, root, files, dirs = case
    found = fs.find(root)
    assert set(files) <= set(found)
    assert not set(dirs) & set(found)
    everything = fs.find(root, withdirs=True, detail=True)
    assert set(dirs) <= {name for name, info in everything.items() if info["type"] == "directory"}
    pattern = f"{root}/**" if root else "**"
    assert set(files + dirs) <= set(fs.glob(pattern))
    path = fs.get_upath(dirs[0])
    children = {p.path.removeprefix(f"{p.protocol}://") for p in path.iterdir()}
    assert children == set(fs.ls(dirs[0], detail=False))


def test_references_that_lead_back() -> None:
    """With resolve_refs a schema can contain itself: it's listed, but not searched forever."""
    fs = JsonSchemaFileSystem.from_content(json.dumps(SCHEMA).encode(), resolve_refs=True)
    path = "$defs/Node/properties/next/properties/next"
    assert fs.ls(path, detail=False) == [f"{path}/properties", f"{path}/__schema__"]
    assert "$defs/Node/properties/next" in fs.find("")


async def test_delegating_filesystem(tmp_path: Path) -> None:
    (tmp_path / "doc.md").write_text("# A\n## B\ntext\n")
    fs = DelegatingFileSystem(target_protocol="file", asynchronous=True)
    file = (tmp_path / "doc.md").as_posix()
    assert await fs._ls(f"{file}::A", detail=False) == [f"{file}::A/B"]
    assert [info["name"] for info in await fs._ls(f"{file}::A")] == [f"{file}::A/B"]
    assert await fs._cat_file(f"{file}::A/B") == b"## B\ntext"
