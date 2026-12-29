"""Tests for FlatUnionFileSystem."""

import asyncio
from collections import Counter
import time

from fsspec.implementations.dirfs import DirFileSystem
import pytest

from upathtools.filesystems import FlatUnionFileSystem, IsolatedMemoryFileSystem


@pytest.mark.parametrize("prefix", ["", "/", "flatunion://", "flatunion:///"])
def test_glob_uses_listing_names_with_or_without_a_leading_slash(prefix: str) -> None:
    memory = IsolatedMemoryFileSystem()
    memory.pipe({"/d/s/f": b"f", "/d/g": b"g"})
    fs = FlatUnionFileSystem([memory])

    assert fs.glob(f"{prefix}*") == ["d"]
    assert fs.glob(f"{prefix}d/*") == ["d/g", "d/s"]


@pytest.mark.parametrize("move", [False, True])
def test_recursive_copy_and_move_with_leading_slashes(*, move: bool) -> None:
    memory = IsolatedMemoryFileSystem()
    memory.pipe({"/d/s/f": b"f", "/d/g": b"g"})
    fs = FlatUnionFileSystem([memory, IsolatedMemoryFileSystem()])

    operation = fs.mv if move else fs.copy
    operation("/d/s", "/c", recursive=True)
    assert fs.find("/") == (["c/f", "d/g"] if move else ["c/f", "d/g", "d/s/f"])
    assert fs.cat_file("/c/f") == b"f"


async def test_ls_and_info_return_full_paths_for_find_glob_grep() -> None:
    """Regression test for #25: ls/info return full paths so find/glob/walk/grep descend."""
    a = IsolatedMemoryFileSystem()
    b = IsolatedMemoryFileSystem()
    a.pipe({"/d/sub/x.txt": b"needle", "/d/y.txt": b"y", "/a/f.txt": b"1"})
    b.pipe({"/top.txt": b"t", "/b/f.txt": b"2"})
    fs = FlatUnionFileSystem([a, b])

    assert sorted(await fs._ls("d", detail=False)) == ["d/sub", "d/y.txt"]
    assert (await fs._info("d/y.txt"))["name"] == "d/y.txt"
    assert (await fs._info("d/sub"))["name"] == "d/sub"

    expected_all = ["a/f.txt", "b/f.txt", "d/sub/x.txt", "d/y.txt", "top.txt"]
    assert sorted(await fs._find("/")) == expected_all
    assert sorted(await fs._glob("**/*.txt")) == expected_all

    # Reading an entry returned by ls('d') reads the nested file, not a same-named root file
    m = IsolatedMemoryFileSystem()
    m.pipe({"/f.txt": b"ROOT FILE", "/d/f.txt": b"FILE IN d"})
    single = FlatUnionFileSystem([m])
    listed = await single._ls("d", detail=False)
    assert listed == ["d/f.txt"]
    assert await single._cat_file(listed[0]) == b"FILE IN d"

    # grep descends into nested directories
    matches = await fs._grep("/", "needle")
    assert len(matches) == 1
    assert matches[0].path == "d/sub/x.txt"


@pytest.mark.parametrize("operation", ["copy", "mv"])
@pytest.mark.parametrize(
    ("source", "destination", "target"),
    [
        ("src", "dst", "/dst/src"),
        ("/src/", "/dst", "/dst"),
        ("flatunion://src", "flatunion://dst", "/dst/src"),
    ],
)
def test_shared_folder_into_existing_directory(operation, source, destination, target) -> None:
    a, b = IsolatedMemoryFileSystem(), IsolatedMemoryFileSystem()
    a.pipe_file("/src/1", b"one")
    b.pipe({"/src/2": b"two", "/dst/old": b"old", "/src2/keep": b"keep"})
    fs = FlatUnionFileSystem([a, b])

    getattr(fs, operation)(source, destination, recursive=True)

    assert not any("flatunion:" in name for layer in (a, b) for name in layer.store)
    assert a.find("/dst") == [f"{target}/1", f"{target}/2"]
    assert a.cat_file(f"{target}/1") == b"one"
    assert a.cat_file(f"{target}/2") == b"two"
    assert b.cat_file("/dst/old") == b"old"
    assert b.cat_file("/src2/keep") == b"keep"
    assert a.exists("/src") == b.exists("/src") == (operation == "copy")


@pytest.mark.parametrize("maxdepth", [None, 1])
async def test_move_shared_nested_folder(maxdepth) -> None:
    a, b = IsolatedMemoryFileSystem(), IsolatedMemoryFileSystem()
    for layer, name in [(a, "one"), (b, "two")]:
        layer.makedirs("/src/sub/empty")
        layer.pipe({f"/src/{name}": b"top", f"/src/sub/{name}": b"nested"})
    fs = FlatUnionFileSystem([a, b, IsolatedMemoryFileSystem(a.key)], asynchronous=True)
    await fs._mv("/src", "/new", recursive=True, maxdepth=maxdepth)

    for layer, name in [(a, "one"), (b, "two")]:
        assert a.cat_file(f"/new/{name}") == b"top"
        assert not layer.exists(f"/src/{name}")
        if maxdepth is None:
            assert not layer.exists("/src")
            assert a.cat_file(f"/new/sub/{name}") == b"nested"
            assert a.isdir("/new/sub/empty")
        else:
            assert layer.cat_file(f"/src/sub/{name}") == b"nested"
            assert layer.isdir("/src/sub/empty")
            assert not a.exists(f"/new/sub/{name}")


@pytest.mark.parametrize("hidden", ["/src/x", "/src/x/child"])
def test_move_refuses_shadowed_files_before_copying(hidden) -> None:
    a, b = IsolatedMemoryFileSystem(), IsolatedMemoryFileSystem()
    a.pipe({"/src/first": b"first", "/src/x": b"visible"})
    b.pipe_file(hidden, b"hidden")
    fs = FlatUnionFileSystem([a, b])

    with pytest.raises(OSError, match="src/x"):
        fs.mv("src", "dst", recursive=True)

    assert a.cat_file("/src/x") == b"visible"
    assert b.cat_file(hidden) == b"hidden"
    assert not fs.exists("dst")


def test_move_keeps_conflicting_target_file() -> None:
    a, b = IsolatedMemoryFileSystem(), IsolatedMemoryFileSystem()
    a.pipe_file("/src/file", b"keep")
    b.pipe_file("/dst/src", b"old")
    with pytest.raises(FileExistsError):
        FlatUnionFileSystem([a, b]).mv("src", "dst", recursive=True)
    assert a.cat_file("/src/file") == b"keep"
    assert b.cat_file("/dst/src") == b"old"


@pytest.mark.parametrize("skip", [False, True])
def test_move_over_existing_lower_file_checks_the_copy(*, skip: bool) -> None:
    class Lower(IsolatedMemoryFileSystem):
        def pipe_file(self, path, value, **kwargs):
            if skip and value == b"new":
                return  # a stale file of the same size is still there
            super().pipe_file(path, value, **kwargs)

    a, b = IsolatedMemoryFileSystem(), Lower()
    a.pipe_file("/src/x", b"new")
    b.pipe_file("/dst/src/x", b"old")
    fs = FlatUnionFileSystem([a, b])
    if skip:
        with pytest.raises(OSError, match="Incomplete copy"):
            fs.mv("src", "dst", recursive=True)
        assert a.cat_file("/src/x") == b"new"
        assert b.cat_file("/dst/src/x") == b"old"
    else:
        fs.mv("src", "dst", recursive=True)
        assert not a.exists("/src")
        assert b.cat_file("/dst/src/x") == b"new"


def test_move_rejects_file_hiding_destination_folder() -> None:
    a, b = IsolatedMemoryFileSystem(), IsolatedMemoryFileSystem()
    a.pipe({"/src/x": b"new", "/dst": b"file"})
    b.pipe_file("/dst/old", b"old")
    with pytest.raises(NotADirectoryError):
        FlatUnionFileSystem([a, b]).mv("src", "dst", recursive=True)
    assert a.cat_file("/src/x") == b"new"
    assert not a.exists("/dst/src")
    assert b.cat_file("/dst/old") == b"old"


def test_move_reports_failed_directory_removal() -> None:
    class NoRemoval(IsolatedMemoryFileSystem):
        def rmdir(self, path):
            pass

    a, b = IsolatedMemoryFileSystem(), NoRemoval()
    b.makedirs("/src")
    b.pipe_file("/src/x", b"new")
    with pytest.raises(OSError, match="remove source"):
        FlatUnionFileSystem([a, b]).mv("src", "dst", recursive=True)
    assert a.cat_file("/dst/x") == b"new"
    assert b.isdir("/src")


def test_move_refuses_directory_links_in_any_layer() -> None:
    class WithLink(IsolatedMemoryFileSystem):
        def info(self, path, **kwargs):
            return super().info(path, **kwargs) | {"islink": path.endswith("/link")}

    a, b = WithLink(), IsolatedMemoryFileSystem()
    a.makedirs("/src/link")
    b.pipe_file("/src/file", b"keep")
    fs = FlatUnionFileSystem([a, b])
    with pytest.raises(OSError, match="directory symlink"):
        fs.mv("src", "dst", recursive=True)
    assert a.isdir("/src/link")
    assert b.cat_file("/src/file") == b"keep"
    assert not fs.exists("dst")


def test_move_distinguishes_a_link_from_its_target_in_another_layer(tmp_path) -> None:
    a, b = tmp_path / "a", tmp_path / "b"
    for layer in (a, b):
        (layer / "src").mkdir(parents=True)
    (a / "src/x").write_bytes(b"keep")
    (b / "src/x").symlink_to(a / "src/x")

    with pytest.raises(OSError, match="shadowed"):
        FlatUnionFileSystem([a, b]).mv("src", "dst", recursive=True)
    assert (a / "src/x").read_bytes() == b"keep"
    assert (b / "src/x").is_symlink()
    assert not (a / "dst").exists()


def test_move_takes_file_links_along_with_their_targets(tmp_path) -> None:
    a, b = tmp_path / "a", tmp_path / "b"
    for layer in (a, b):
        (layer / "src").mkdir(parents=True)
    (tmp_path / "outside").write_bytes(b"outside")
    (a / "src/real").write_bytes(b"real")
    (b / "src/two").write_bytes(b"two")
    # Links to a file of the same folder, of the other layer and outside (twice, as in a venv)
    (a / "src/link").symlink_to("real")
    (a / "src/other").symlink_to(b / "src/two")
    (a / "src/python").symlink_to(tmp_path / "outside")
    (a / "src/python3").symlink_to("python")

    FlatUnionFileSystem([a, b]).mv("src", "new", recursive=True)

    assert not (a / "src").exists()
    assert not (b / "src").exists()
    content = {path.name: path.read_bytes() for path in (a / "new").iterdir()}
    assert content == {
        "real": b"real",
        "link": b"real",
        "two": b"two",
        "other": b"two",
        "python": b"outside",
        "python3": b"outside",
    }
    assert (tmp_path / "outside").read_bytes() == b"outside"


def test_move_refuses_one_file_under_two_names() -> None:
    memory = IsolatedMemoryFileSystem()
    memory.pipe_file("/outer/src/deep/src/one", b"one")
    fs = FlatUnionFileSystem([
        DirFileSystem("/outer", fs=memory),
        DirFileSystem("/outer/src/deep", fs=memory),
    ])

    with pytest.raises(OSError, match="aliased"):
        fs.mv("src", "dst", recursive=True)
    assert memory.find("/outer") == ["/outer/src/deep/src/one"]


@pytest.mark.parametrize("link_to_source", [True, False])
def test_move_refuses_hard_linked_targets_before_copying(tmp_path, *, link_to_source: bool) -> None:
    a, b = tmp_path / "a", tmp_path / "b"
    for layer in (a, b):
        (layer / "src").mkdir(parents=True)
        (layer / "dst/src").mkdir(parents=True)
    (a / "src/one").write_bytes(b"ONE")
    (b / "src/two").write_bytes(b"TWO")
    (b / "dst/src/two").write_bytes(b"old")
    peer = b / ("src/two" if link_to_source else "dst/src/two")
    (a / "dst/src/one").hardlink_to(peer)

    with pytest.raises(OSError, match="hard-linked"):
        FlatUnionFileSystem([a, b]).mv("src", "dst", recursive=True, batch_size=1)
    assert (a / "src/one").read_bytes() == b"ONE"
    assert (b / "src/two").read_bytes() == b"TWO"
    assert (b / "dst/src/two").read_bytes() == b"old"
    assert (a / "dst/src/one").samefile(peer)


def test_move_rejects_alias_inside_source_before_copying() -> None:
    memory = IsolatedMemoryFileSystem()
    memory.pipe_file("/outer/src/one", b"one")
    fs = FlatUnionFileSystem([
        DirFileSystem("/outer/src", fs=memory),
        DirFileSystem("/outer", fs=memory),
    ])

    with pytest.raises(OSError, match="itself"):
        fs.mv("src", "dst", recursive=True)
    assert memory.find("/outer/src", withdirs=True) == ["/outer/src", "/outer/src/one"]


@pytest.mark.parametrize(
    ("failure", "error"),
    [("raise", PermissionError), ("short", OSError), ("missing", FileNotFoundError)],
)
def test_failed_move_keeps_every_source_layer(failure, error) -> None:
    class FailWrite(IsolatedMemoryFileSystem):
        def pipe_file(self, path, value, **kwargs):
            if path.endswith("/two"):
                if failure == "raise":
                    raise PermissionError(path)
                if failure == "short":
                    value = value[:1]
            super().pipe_file(path, value, **kwargs)

        def cp_file(self, path1, path2, **kwargs):
            if failure == "missing" and path1.endswith("/empty"):
                raise FileNotFoundError(path1)
            super().cp_file(path1, path2, **kwargs)

    a, b = FailWrite(), IsolatedMemoryFileSystem()
    a.makedirs("/src/empty")
    a.pipe_file("/src/one", b"one")
    b.pipe_file("/src/two", b"two")
    fs = FlatUnionFileSystem([a, b])
    with pytest.raises(error):
        fs.mv("src", "dst", recursive=True, on_error="ignore")
    assert a.isdir("/src/empty")
    assert a.cat_file("/src/one") == b"one"
    assert b.cat_file("/src/two") == b"two"


@pytest.mark.parametrize("batch_size", [4, 8])
async def test_move_looks_up_and_removes_files_in_batches(batch_size) -> None:
    running, peak, before_copy = Counter(), Counter(), Counter()

    def track(layer, name) -> None:
        method = getattr(layer, name)

        async def tracked(*args, **kwargs):
            running[name] += 1
            peak[name] = max(peak[name], running[name])
            await asyncio.sleep(0.001)
            try:
                return await method(*args, **kwargs)
            finally:
                running[name] -= 1

        setattr(layer, name, tracked)

    a, b = IsolatedMemoryFileSystem(), IsolatedMemoryFileSystem()
    names = [f"{folder}/{i}" for folder in "xy" for i in range(10)]
    for layer, own in [(a, names[::2]), (b, names[1::2])]:
        layer.pipe({f"/src/{name}": b"x" for name in own})
        layer.makedirs("/src/empty")
    fs = FlatUnionFileSystem([a, b], asynchronous=True)
    for layer in fs.filesystems:
        for name in ("_info", "_exists", "_rm_file"):
            track(layer, name)
    copy = fs._cp_file

    async def copy_file(*args, **kwargs):
        if not before_copy:
            before_copy.update(peak)
        await copy(*args, **kwargs)
        peak.clear()  # leaves what runs after the last copy

    fs._cp_file = copy_file

    await fs._mv("src", "new", recursive=True, batch_size=batch_size)

    assert before_copy == {"_info": batch_size, "_exists": batch_size}
    assert peak["_exists"] == batch_size  # to check the copies
    assert peak["_rm_file"] == batch_size
    assert a.find("/new") == [f"/new/{name}" for name in names]
    assert a.isdir("/new/empty")
    assert not a.exists("/src")
    assert not b.exists("/src")


def test_failed_removal_does_not_depend_on_which_call_returns_first() -> None:
    class Locked(IsolatedMemoryFileSystem):
        def rm_file(self, path):
            if path.endswith("/1"):
                time.sleep(0.05)  # fails after the others are done
            if path.endswith(("/1", "/2")):
                raise PermissionError(path)
            super().rm_file(path)

    a, b = Locked(), IsolatedMemoryFileSystem()
    a.pipe({f"/src/{i}": b"%d" % i for i in range(4)})
    b.pipe({f"/src/{i}": b"%d" % i for i in range(4, 6)})
    with pytest.raises(PermissionError, match="src/1"):
        FlatUnionFileSystem([a, b]).mv("src", "new", recursive=True)

    copies = {path: a.cat_file(path) for path in a.find("/new")}
    assert copies == {f"/new/{i}": b"%d" % i for i in range(6)}
    assert a.find("/src") == ["/src/1", "/src/2"]
    assert b.find("/") == []
