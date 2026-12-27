"""Folders whose names contain wildcard characters, like `[id]` in the routes of web frameworks."""

from typing import TYPE_CHECKING, Any

import pytest
from upath import UPath

from upathtools import fsspec_grep, list_files, read_folder
from upathtools.async_ops import get_async_fs
from upathtools.filesystems import AsyncLocalFileSystem, IsolatedMemoryFileSystem


if TYPE_CHECKING:
    from pathlib import Path

FILES = ["page.tsx", "deep/a.tsx", "deep/deeper/b.tsx", "deep/c.txt"]
NAMES = [
    "id",
    "[id]",
    "[...slug]",
    pytest.param("a*b", marks=pytest.mark.skipif("sys.platform == 'win32'")),
    pytest.param("wh?t", marks=pytest.mark.skipif("sys.platform == 'win32'")),
]


@pytest.fixture(params=["local", "memory"])
def app(request: pytest.FixtureRequest, tmp_path: Path) -> UPath:
    """A folder to create routes in."""
    if request.param == "local":
        path = UPath(tmp_path / "app")
    else:
        path = IsolatedMemoryFileSystem().get_upath("/app")
    # What the names would match as patterns
    for other in ("i", "s", "axb", "what", "elsewhere"):
        (path / other).mkdir(parents=True)
        (path / other / "page.tsx").write_text("other")
    return path


def _create(folder: UPath) -> UPath:
    for name in FILES:
        file = folder / name
        file.parent.mkdir(parents=True, exist_ok=True)
        file.write_text(f"export {name}")
    return folder


@pytest.mark.parametrize("name", NAMES)
@pytest.mark.parametrize(
    ("options", "expected"),
    [
        ({}, FILES),
        ({"max_depth": 1}, FILES[:1]),
        ({"max_depth": 2}, ["page.tsx", "deep/a.tsx", "deep/c.txt"]),
        ({"recursive": False}, FILES[:1]),
        ({"pattern": "*.tsx"}, FILES[:1]),
        ({"pattern": "page.tsx"}, FILES[:1]),
        ({"pattern": "deep/**/*.tsx"}, FILES[1:3]),
        ({"pattern": "deep/**/*.tsx", "max_depth": 1}, FILES[1:2]),
        ({"pattern": "**/*.tsx", "exclude": ["deep/*"]}, FILES[:1]),
        ({"include_dirs": True}, [*FILES, "deep", "deep/deeper"]),
        ({"pattern": "**", "include_dirs": True}, [*FILES, "deep", "deep/deeper"]),
        ({"pattern": "**/", "include_dirs": True}, ["deep", "deep/deeper"]),
    ],
)
async def test_list_files(
    app: UPath, name: str, options: dict[str, Any], expected: list[str]
) -> None:
    folder = _create(app / name)
    prefix = folder.path.rstrip("/") + "/"
    files = await list_files(folder, **options)
    assert sorted(file.path.removeprefix(prefix) for file in files) == sorted(expected)


@pytest.mark.parametrize("name", NAMES)
async def test_read_folder_and_grep(app: UPath, name: str) -> None:
    folder = _create(app / name)
    contents = await read_folder(folder, pattern="**/*.tsx")
    assert {key.replace("\\", "/"): value for key, value in contents.items()} == {
        file: f"export {file}" for file in FILES[:3]
    }
    result = await fsspec_grep(await get_async_fs(folder), "export", folder.path)
    assert result["match_count"] == len(FILES)
    prefix = folder.path.rstrip("/") + "/"
    assert sorted(path.removeprefix(prefix) for path in result["matches"]) == sorted(FILES)


@pytest.mark.parametrize(
    ("pattern", "expected"), [("?", ["i", "s"]), ("*a*", ["axb", "what"]), ("[is]", ["[is]"])]
)
async def test_grep_in_several_folders(app: UPath, pattern: str, expected: list[str]) -> None:
    (app / "[is]").mkdir()  # an existing folder is not a pattern
    (app / "[is]/page.tsx").write_text("other")
    fs = await get_async_fs(app)
    result = await fsspec_grep(fs, "other", f"{app.path}/{pattern}", file_pattern="*.tsx")
    root = app.path.rstrip("/")
    assert sorted(result["matches"]) == [f"{root}/{name}/page.tsx" for name in expected]


async def test_only_the_folder_is_searched(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _create(UPath(tmp_path / "[id]"))
    searched: list[str] = []
    find = AsyncLocalFileSystem._find

    async def record(self: AsyncLocalFileSystem, path: str, **kwargs: Any) -> Any:
        searched.append(path)
        return await find(self, path, **kwargs)

    monkeypatch.setattr(AsyncLocalFileSystem, "_find", record)
    assert len(await list_files(tmp_path / "[id]")) == len(FILES)
    assert searched == [AsyncLocalFileSystem._strip_protocol(str(tmp_path / "[id]"))]


@pytest.mark.parametrize("name", NAMES)
async def test_aglob_in_wildcard_folder(tmp_path: Path, name: str) -> None:
    from upathtools import AsyncUPath
    from upathtools.filesystems import UnionFileSystem

    for other in ("i", "s", "axb", "what"):
        (tmp_path / other).mkdir(parents=True, exist_ok=True)
        (tmp_path / other / "other.tsx").write_text("other")
    local_folder = _create(UPath(tmp_path / name))

    mem = IsolatedMemoryFileSystem()
    mem.pipe({
        "/i/other.tsx": b"other",
        f"/{name}/page.tsx": b"export page.tsx",
        f"/{name}/deep/a.tsx": b"export deep/a.tsx",
        f"/{name}/deep/deeper/b.tsx": b"export deep/deeper/b.tsx",
        f"/{name}/deep/c.txt": b"export deep/c.txt",
    })
    union = UnionFileSystem({"m": mem})

    targets = [
        AsyncUPath._from_upath(local_folder),
        AsyncLocalFileSystem().get_upath(str(tmp_path / name)),
        mem.get_upath(f"/{name}", as_async=True),
        union.get_upath(f"m/{name}"),
    ]

    for path_obj in targets:
        prefix = path_obj.path.rstrip("/") + "/"
        top_star = sorted([p.path.removeprefix(prefix) async for p in path_obj.aglob("*")])
        assert top_star == ["deep", "page.tsx"]
        top_tsx = sorted([p.path.removeprefix(prefix) async for p in path_obj.aglob("*.tsx")])
        assert top_tsx == ["page.tsx"]
        rec_tsx = sorted([p.path.removeprefix(prefix) async for p in path_obj.aglob("**/*.tsx")])
        assert rec_tsx == ["deep/a.tsx", "deep/deeper/b.tsx", "page.tsx"]
        arglob_tsx = sorted([p.path.removeprefix(prefix) async for p in path_obj.arglob("*.tsx")])
        assert arglob_tsx == ["deep/a.tsx", "deep/deeper/b.tsx", "page.tsx"]
        sub_tsx = sorted([p.path.removeprefix(prefix) async for p in path_obj.aglob("deep/*.tsx")])
        assert sub_tsx == ["deep/a.tsx"]
