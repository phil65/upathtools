"""Recursive moves of WrapperFileSystem, for filesystems without a move of their own."""

from contextlib import nullcontext
from pathlib import Path
from typing import Any

from fsspec.implementations.dirfs import DirFileSystem
from fsspec.implementations.local import LocalFileSystem
from fsspec.implementations.memory import MemoryFileSystem
import pytest

from upathtools.filesystems import (
    FlatUnionFileSystem,
    IsolatedMemoryFileSystem,
    OverlayFileSystem,
    UnionFileSystem,
)
from upathtools.filesystems.base import WrapperFileSystem


@pytest.fixture
def union(tmp_path) -> UnionFileSystem:
    """Two memory filesystems, and a local one where directories must exist."""
    source = IsolatedMemoryFileSystem()
    source.pipe({"/a/x.txt": b"1", "/a/sub/y.txt": b"2"})
    disk = DirFileSystem(tmp_path.as_posix(), LocalFileSystem())
    return UnionFileSystem({"m": source, "n": IsolatedMemoryFileSystem(), "disk": disk})


SOURCE = ["m/a/sub/y.txt", "m/a/x.txt"]


@pytest.mark.parametrize(
    ("source", "target", "error"),
    [
        ("m/a", "disk/blocked", FileExistsError),
        ("m/a/x.txt", "disk/new/x.txt", FileNotFoundError),
        ("m/a", "disk/partly", FileExistsError),  # a file blocks a subdirectory
        ("m/a", "m/a/new", OSError),
        ("m/a", "m/a", None),
        ("m/a", "m", None),
    ],
)
@pytest.mark.parametrize("options", [{}, {"on_error": "ignore"}])
async def test_failed_recursive_move_keeps_the_source(
    union, tmp_path, source: str, target: str, error: type[OSError] | None, options: dict[str, Any]
) -> None:
    (tmp_path / "blocked").touch()
    (tmp_path / "partly/a").mkdir(parents=True)
    (tmp_path / "partly/a/sub").touch()
    fs = WrapperFileSystem(union, asynchronous=True)
    with pytest.raises(error) if error else nullcontext():
        await fs._mv(source, target, recursive=True, **options)
    assert sorted(await union._find("m")) == SOURCE


@pytest.mark.parametrize(
    ("source", "target", "moved"),
    [
        ("m/a", "n/b", ["n/b/sub/y.txt", "n/b/x.txt"]),
        ("m/a", "m/b", ["m/b/sub/y.txt", "m/b/x.txt"]),
        ("m/a", "n/b/", ["n/b/a/sub/y.txt", "n/b/a/x.txt"]),
        ("m/a", "n/there", ["n/there/a/sub/y.txt", "n/there/a/x.txt"]),
        ("m/a/", "n/there", ["n/there/sub/y.txt", "n/there/x.txt"]),
        ("m/a/*", "n/there", ["n/there/sub/y.txt", "n/there/x.txt"]),
        ("m/a", "disk/there", ["disk/there/a/sub/y.txt", "disk/there/a/x.txt"]),
        ("m/a", "disk/new", ["disk/new/sub/y.txt", "disk/new/x.txt"]),
    ],
)
async def test_recursive_move(union, tmp_path, source: str, target: str, moved: list[str]) -> None:
    (tmp_path / "there/a/sub").mkdir(parents=True)
    await union._makedirs("n/there")
    await WrapperFileSystem(union, asynchronous=True)._mv(source, target, recursive=True)
    found = [path for mount in ("m", "n", "disk") for path in await union._find(mount)]
    assert sorted(found) == moved
    assert sorted((await union._cat(moved)).values()) == [b"1", b"2"]


def test_move_empty_directory_between_mounts() -> None:
    source, target = IsolatedMemoryFileSystem(), IsolatedMemoryFileSystem()
    source.makedirs("/empty")
    fs = UnionFileSystem({"a": source, "b": target})
    fs.mv("a/empty", "b/moved", recursive=True)
    assert target.isdir("/moved")
    assert not source.exists("/empty")


@pytest.mark.parametrize("fs_class", [FlatUnionFileSystem, OverlayFileSystem])
async def test_copy_directory_from_another_layer(fs_class) -> None:
    source, target = IsolatedMemoryFileSystem(), IsolatedMemoryFileSystem()
    source.makedirs("/src/sub/empty")
    source.pipe_file("/src/sub/file", b"data")
    fs = fs_class([target, source], asynchronous=True)
    await fs._copy("/src", "/dst", recursive=True)
    assert target.cat_file("/dst/sub/file") == b"data"
    assert target.isdir("/dst/sub/empty")
    assert source.isdir("/src/sub/empty")


@pytest.mark.parametrize("implicit", [True, False])
async def test_move_keeps_empty_directory_when_it_cannot_be_created(implicit) -> None:
    class FilesOnly(IsolatedMemoryFileSystem):
        def makedirs(self, path, exist_ok=False):
            if not implicit:
                raise FileNotFoundError(path)

    source, target = IsolatedMemoryFileSystem(), FilesOnly()
    source.makedirs("/empty")
    fs = UnionFileSystem({"a": source, "b": target}, asynchronous=True)
    with pytest.raises(OSError, match="Cannot create"):
        await fs._mv("a/empty", "b/moved", recursive=True)
    assert source.isdir("/empty")
    assert not target.exists("/moved")

    if implicit:  # a file can still create its parent
        source.pipe_file("/full/file", b"data")
        await fs._mv("a/full", "b/full", recursive=True)
        assert target.cat_file("/full/file") == b"data"


async def test_failed_cross_mount_write_keeps_the_source(union, monkeypatch) -> None:
    target = union.filesystems["n"]
    write = target._pipe_file

    async def fail_one(path, data):
        if path.endswith("/x.txt"):
            raise PermissionError(path)
        await write(path, data)

    monkeypatch.setattr(target, "_pipe_file", fail_one)
    with pytest.raises(PermissionError):
        await union._mv("m/a", "n/b", recursive=True, on_error="ignore")
    assert await union._cat_file("n/b/sub/y.txt") == b"2"
    assert sorted(await union._find("m")) == SOURCE


async def test_cross_mount_copy_refuses_directory_symlinks() -> None:
    class WithLink(IsolatedMemoryFileSystem):
        def info(self, path, **kwargs):
            return super().info(path, **kwargs) | {"islink": path.endswith("/link")}

    source, target = WithLink(), IsolatedMemoryFileSystem()
    source.makedirs("/src/link")
    fs = UnionFileSystem({"a": source, "b": target}, asynchronous=True)
    with pytest.raises(OSError, match="directory symlink"):
        await fs._mv("a/src", "b/dst", recursive=True)
    assert source.isdir("/src/link")
    assert not target.exists("/dst/link")


async def test_move_with_maxdepth_keeps_what_is_deeper(union) -> None:
    fs = WrapperFileSystem(union, asynchronous=True)
    await fs._mv("m/a", "n/b", recursive=True, maxdepth=1)
    assert await union._find("m") == ["m/a/sub/y.txt"]
    assert await union._cat_file("n/b/x.txt") == b"1"


@pytest.mark.parametrize(
    ("source", "target", "recursive", "error"),
    [
        ("m/a/x.txt", "m/a", False, None),
        ("/m/a/x.txt", "m/a/", False, None),
        ("m/a/*.txt", "m/a", False, None),
        ("m/a", "m/a", False, None),
        ("m/a", "n/b", False, IsADirectoryError),
        ("m/a/*", "m/a/sub", True, OSError),
        ("m/*", "m/new", True, OSError),
        ("m/*", "disk/blocked", True, OSError),
    ],
)
async def test_failed_move_keeps_the_source(
    union, source: str, target: str, recursive: bool, error: type[OSError] | None
) -> None:
    await union._pipe_file("m/new/z", b"3")
    await union._pipe_file("disk/blocked", b"existing")
    fs = WrapperFileSystem(union, asynchronous=True)
    with pytest.raises(error) if error else nullcontext():
        await fs._mv(source, target, recursive=recursive)
    assert sorted(await union._find("m")) == [*SOURCE, "m/new/z"]


@pytest.mark.parametrize(
    ("source", "target", "recursive", "found"),
    [
        ("m/*", "m/b", True, ["m/b/sub/y.txt", "m/b/x.txt"]),  # the pattern matches the target
        ("m/a/*", "m/a2", True, ["m/a2/sub/y.txt", "m/a2/x.txt"]),
        ("m/a/*", "m/a/sub", False, ["m/a/sub/x.txt", "m/a/sub/y.txt"]),
        ("m/a/x.txt", "m/a/sub", False, ["m/a/sub/x.txt", "m/a/sub/y.txt"]),
        ("m/a/x.txt", "m/z.txt", False, ["m/a/sub/y.txt", "m/z.txt"]),
    ],
)
async def test_move_within_a_filesystem(
    union, source: str, target: str, recursive: bool, found: list[str]
) -> None:
    await WrapperFileSystem(union, asynchronous=True)._mv(source, target, recursive=recursive)
    assert sorted(await union._find("m")) == found


@pytest.mark.parametrize("source", ["disk/tree", "disk/tr*"])
async def test_directories_are_created_before_their_files(union, tmp_path, source: str) -> None:
    files = [f"d{i}/sub/f{j}" for i in range(5) for j in range(5)]
    for name in files:
        (tmp_path / "tree" / name).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / "tree" / name).write_text(name)
    (tmp_path / "tree/empty").mkdir()
    await WrapperFileSystem(union, asynchronous=True)._mv(source, "disk/new", recursive=True)
    assert [(tmp_path / "new" / name).read_text() for name in files] == files
    assert (tmp_path / "new/empty").is_dir()
    assert not (tmp_path / "tree").exists()


@pytest.fixture
def folder(tmp_path) -> UnionFileSystem:
    """A folder given as a string, with a link from the moved directory to the outside."""
    for name in ("a/x", "a/sub/y", "a/same", "b/same", "outside/z", "r1", "r[1]"):
        (tmp_path / name).parent.mkdir(exist_ok=True, parents=True)
        (tmp_path / name).write_text(name)
    return UnionFileSystem({"d": tmp_path.as_posix()})


def _files(folder) -> list[str]:
    return sorted(
        path.relative_to(folder).as_posix() for path in folder.rglob("*") if path.is_file()
    )


@pytest.mark.parametrize(
    ("source", "target"),
    [
        ("d/a", "d/./a"),
        ("d/a/./sub", "d/a/sub"),
        ("d/a//sub", "d/a/sub"),
        ("d/.", "d/b"),
        ("d/a", "d/link"),  # leads into the source
    ],
)
async def test_other_names_of_the_source_keep_it(
    folder, tmp_path, source: str, target: str
) -> None:
    (tmp_path / "link").symlink_to("a", target_is_directory=True)
    files = _files(tmp_path)
    with pytest.raises(OSError, match=r"itself|link"):
        await WrapperFileSystem(folder, asynchronous=True)._mv(source, target, recursive=True)
    assert set(files) <= set(_files(tmp_path))


@pytest.mark.parametrize("target", ["new", "b"])
async def test_moving_the_root_keeps_it(folder, tmp_path, target: str) -> None:
    files = _files(tmp_path)
    fs = WrapperFileSystem(folder.filesystems["d"], asynchronous=True)
    with pytest.raises(OSError, match="itself"):
        await fs._mv("", target, recursive=True)
    assert _files(tmp_path) == files


async def test_moving_a_pattern_leaves_the_files_behind_links(folder, tmp_path) -> None:
    (tmp_path / "a/link").symlink_to(Path("../outside"), target_is_directory=True)
    await WrapperFileSystem(folder, asynchronous=True)._mv("d/a/*", "d/new", recursive=True)
    assert (tmp_path / "outside/z").read_text() == "outside/z"
    assert (tmp_path / "new/link/z").read_text() == "outside/z"
    assert not list((tmp_path / "a").iterdir())


@pytest.mark.parametrize("operation", ["_copy", "_mv"])
async def test_directory_symlink_is_not_replaced_by_an_empty_directory(
    tmp_path: Path, operation: str
) -> None:
    shared = tmp_path / "shared"
    shared.mkdir()
    (shared / "keep.txt").write_text("keep")
    project = tmp_path / "project"
    project.mkdir()
    (project / "link").symlink_to(shared, target_is_directory=True)
    union = UnionFileSystem({"m": tmp_path.as_posix()}, asynchronous=True)

    with pytest.raises(OSError, match="directory symlink"):
        await getattr(union, operation)("m/project", f"m/{operation[1:]}", recursive=True)

    assert (project / "link").is_symlink()
    assert (project / "link/keep.txt").read_text() == "keep"
    assert not (tmp_path / operation[1:] / "link").exists()


@pytest.mark.parametrize("operation", ["copy", "mv"])
def test_sync_directory_symlink_is_not_replaced_by_an_empty_directory(
    tmp_path: Path, operation: str
) -> None:
    shared = tmp_path / "shared"
    shared.mkdir()
    (shared / "keep.txt").write_text("keep")
    project = tmp_path / "project"
    project.mkdir()
    (project / "link").symlink_to(shared, target_is_directory=True)
    union = UnionFileSystem({"m": tmp_path.as_posix()})

    with pytest.raises(OSError, match="directory symlink"):
        getattr(union, operation)("m/project", f"m/{operation}", recursive=True)

    assert (project / "link").is_symlink()
    assert (project / "link/keep.txt").read_text() == "keep"
    assert not (tmp_path / operation / "link").exists()


@pytest.mark.parametrize("operation", ["_copy", "_mv"])
@pytest.mark.parametrize("source", [["m/project"], "m/proj*"], ids=["list", "glob"])
async def test_directory_symlink_list_and_glob_not_replaced(
    tmp_path: Path, operation: str, source: str | list[str]
) -> None:
    shared = tmp_path / "shared"
    shared.mkdir()
    (shared / "keep.txt").write_text("keep")
    project = tmp_path / "project"
    project.mkdir()
    (project / "link").symlink_to(shared, target_is_directory=True)
    union = UnionFileSystem({"m": tmp_path.as_posix()}, asynchronous=True)

    with pytest.raises(OSError, match="directory symlink"):
        await getattr(union, operation)(source, f"m/{operation[1:]}", recursive=True)

    assert (project / "link").is_symlink()
    assert (project / "link/keep.txt").read_text() == "keep"
    assert not (tmp_path / operation[1:] / "link").exists()


@pytest.mark.parametrize("operation", ["copy", "mv"])
@pytest.mark.parametrize("source", [["m/project"], "m/proj*"], ids=["list", "glob"])
def test_sync_directory_symlink_list_and_glob_not_replaced(
    tmp_path: Path, operation: str, source: str | list[str]
) -> None:
    shared = tmp_path / "shared"
    shared.mkdir()
    (shared / "keep.txt").write_text("keep")
    project = tmp_path / "project"
    project.mkdir()
    (project / "link").symlink_to(shared, target_is_directory=True)
    union = UnionFileSystem({"m": tmp_path.as_posix()})

    with pytest.raises(OSError, match="directory symlink"):
        getattr(union, operation)(source, f"m/{operation}", recursive=True)

    assert (project / "link").is_symlink()
    assert (project / "link/keep.txt").read_text() == "keep"
    assert not (tmp_path / operation / "link").exists()


async def test_top_level_directory_goes_into_an_existing_one(folder, tmp_path) -> None:
    fs = WrapperFileSystem(folder.filesystems["d"], asynchronous=True)
    await fs._mv("a", "b", recursive=True)
    assert (tmp_path / "b/same").read_text() == "b/same"
    assert (tmp_path / "b/a/same").read_text() == "a/same"


async def test_name_with_wildcard_characters(folder, tmp_path) -> None:
    await WrapperFileSystem(folder, asynchronous=True)._mv("d/r[1]", "d/b")
    assert (tmp_path / "b/r[1]").read_text() == "r[1]"
    assert (tmp_path / "r1").exists()
    assert not (tmp_path / "r[1]").exists()


async def test_move_into_itself_of_a_sync_filesystem_keeps_the_source() -> None:
    memory = IsolatedMemoryFileSystem()
    memory.pipe_file("/a/x", b"1")
    fs = WrapperFileSystem(memory, asynchronous=True)
    with pytest.raises(OSError, match="itself"):
        await fs._mv("/a", "/a/new", recursive=True)
    assert memory.cat_file("/a/x") == b"1"


async def test_plain_union_mv_into_itself_and_same_dir_keeps_files() -> None:
    """Regression test for #86: plain UnionFileSystem.mv() protects against self-moves."""
    mem = IsolatedMemoryFileSystem()
    mem.pipe_file("/a/x", b"1")
    fs = UnionFileSystem({"m": mem}, asynchronous=True)

    with pytest.raises(OSError, match="itself"):
        await fs._mv("m/a", "m/a/new", recursive=True)
    assert mem.cat_file("/a/x") == b"1"

    await fs._mv("m/a/x", "m/a")
    assert mem.cat_file("/a/x") == b"1"


async def test_two_mounts_of_same_folder_keep_files(tmp_path) -> None:
    """Regression test for #86: moving between aliased mounts keeps files."""
    (tmp_path / "a").mkdir()
    (tmp_path / "a/x").write_text("1")

    union = UnionFileSystem(
        {"m": tmp_path.as_posix(), "s": (tmp_path / "a").as_posix()},
        asynchronous=True,
    )
    # Same file via two mounts: must keep the file
    await union._mv("m/a/x", "s/x")
    assert (tmp_path / "a/x").read_text() == "1"

    # Directory moved into itself via a second mount: must raise and keep the file
    with pytest.raises(OSError, match="itself"):
        await union._mv("m/a", "s/new", recursive=True)
    assert (tmp_path / "a/x").read_text() == "1"

    # Also when wrapped in WrapperFileSystem
    wrapped = WrapperFileSystem(union, asynchronous=True)
    await wrapped._mv("m/a/x", "s/x")
    assert (tmp_path / "a/x").read_text() == "1"

    # Also with WrapperFileSystem's own mounts aliasing the wrapped folder
    base = DirFileSystem(tmp_path.as_posix(), LocalFileSystem())
    sub = DirFileSystem((tmp_path / "a").as_posix(), LocalFileSystem())
    w = WrapperFileSystem(base, asynchronous=True)
    w.mount("/s", fs=sub)
    await w._mv("a/x", "/s/x")
    assert (tmp_path / "a/x").read_text() == "1"

    # Also with two mounts sharing the same in-memory filesystem object
    mem = IsolatedMemoryFileSystem()
    mem.pipe_file("/a/x", b"1")
    aliased_mem = UnionFileSystem({"m": mem, "s": mem}, asynchronous=True)
    await aliased_mem._mv("m/a/x", "s/a/x")
    assert mem.cat_file("/a/x") == b"1"
    with pytest.raises(OSError, match="itself"):
        await aliased_mem._mv("m/a", "s/a/new", recursive=True)
    assert mem.cat_file("/a/x") == b"1"


@pytest.fixture(params=["paths", "overlay", "memory"])
def aliases(request, tmp_path) -> UnionFileSystem:
    """Two mounts of the same files: `s` is the folder `m/a`."""
    if request.param == "memory":  # all instances have the same files
        root = f"/{tmp_path.name}"
        instances = [MemoryFileSystem(skip_instance_cache=True) for _ in range(2)]
        mounts = {
            "m": DirFileSystem(root, instances[0]),
            "s": DirFileSystem(f"{root}/a", instances[1]),
        }
        instances[0].pipe({f"{root}/a/x": b"1", f"{root}/a/sub/y": b"2"})
        request.addfinalizer(lambda: instances[0].rm(root, recursive=True))  # noqa: PT021
    else:
        (tmp_path / "a/sub").mkdir(parents=True)
        (tmp_path / "a/x").write_text("1")
        (tmp_path / "a/sub/y").write_text("2")
        folder = tmp_path.as_posix()
        mounts = {"m": folder, "s": f"{folder}/a"}
        if request.param == "overlay":
            mounts["m"] = OverlayFileSystem([folder, IsolatedMemoryFileSystem()])
    return UnionFileSystem(mounts, asynchronous=True)


ALIASES = [("m/a/x", "s/x"), ("s/x", "m/a/x"), ("m/a", "s/new"), ("m/a", "s/sub")]


@pytest.mark.parametrize(("source", "target"), ALIASES)
@pytest.mark.parametrize("as_list", [False, True])
async def test_moves_between_two_mounts_of_the_same_files(
    aliases, source: str, target: str, as_list: bool
) -> None:
    recursive = not source.endswith("x")
    with pytest.raises(OSError, match="into itself") if recursive else nullcontext():
        if as_list:
            await aliases._mv([source], target.removesuffix("x"), recursive=recursive)
        else:
            await aliases._mv(source, target, recursive=recursive)
    assert sorted(await aliases._find("m")) == ["m/a/sub/y", "m/a/x"]


@pytest.mark.parametrize(("source", "target"), ALIASES[:2])
def test_path_move_between_two_mounts_of_the_same_files(aliases, source: str, target: str) -> None:
    fs = UnionFileSystem(aliases.filesystems, asynchronous=False)
    with pytest.raises(OSError, match="into itself"):
        fs.get_upath(source).move(fs.get_upath(target))
    assert sorted(fs.find("m")) == ["m/a/sub/y", "m/a/x"]


@pytest.mark.parametrize(("source", "target"), ALIASES[:2])
@pytest.mark.parametrize("as_async", [False, True])
async def test_path_amove_between_two_mounts_of_the_same_files(
    aliases, source: str, target: str, as_async: bool
) -> None:
    path = aliases.get_upath(source, as_async=as_async)
    with pytest.raises(OSError, match="same file"):
        await path.amove(target)
    assert await aliases._cat_file("m/a/x") == b"1"


@pytest.mark.parametrize("fs_class", [FlatUnionFileSystem, OverlayFileSystem])
@pytest.mark.parametrize("target", ["/a/new", "/a", "/a/sub"])
async def test_layered_filesystems_keep_what_is_moved_into_itself(fs_class, target: str) -> None:
    mem = IsolatedMemoryFileSystem()
    mem.pipe({"/a/x": b"1", "/a/sub/y": b"2"})
    fs = fs_class([mem], asynchronous=True)
    with pytest.raises(OSError, match="into itself") if target != "/a" else nullcontext():
        await fs._mv("/a", target, recursive=True)
    assert mem.find("/") == ["/a/sub/y", "/a/x"]
