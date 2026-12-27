"""WrapperFileSystem: callbacks on find/glob details, mounts in find/glob and writes."""

from typing import Any
import zipfile

import fsspec
from fsspec.implementations.dirfs import DirFileSystem
from fsspec.implementations.local import LocalFileSystem
from fsspec.implementations.zip import ZipFileSystem
import pytest

from upathtools.filesystems import IsolatedMemoryFileSystem
from upathtools.filesystems.base import WrapperFileSystem


def _tagging_callback(info: dict[str, Any], fs: Any) -> dict[str, Any]:
    return {**info, "tagged": True}


@pytest.fixture
def mem():
    fs = fsspec.filesystem("memory", skip_instance_cache=True)
    fs.store = {}  # private store, not the global one
    fs.pseudo_dirs = [""]
    fs.pipe({"/root/a.txt": b"a", "/root/sub/b.txt": b"b"})
    return fs


async def test_find_and_glob_detail_with_callback(mem) -> None:
    w = WrapperFileSystem(mem, info_callback=_tagging_callback, skip_instance_cache=True)
    found = await w._find("/root", detail=True)
    assert set(found) == {"/root/a.txt", "/root/sub/b.txt"}
    assert all(info["tagged"] for info in found.values())
    globbed = await w._glob("/root/**/*.txt", detail=True)
    assert set(globbed) == {"/root/a.txt", "/root/sub/b.txt"}
    assert all(info["tagged"] for info in globbed.values())


async def test_mounts_visible_to_glob_and_find(mem) -> None:
    other = fsspec.filesystem("memory", skip_instance_cache=True)
    other.store = {}
    other.pseudo_dirs = [""]
    other.pipe("/data/x.txt", b"x")
    w = WrapperFileSystem(mem, skip_instance_cache=True)
    w.mount("/root/virtual.txt", content=b"v")
    w.mount("/root/mnt", fs=other, root="/data")
    assert await w._glob("/root/virt*") == ["/root/virtual.txt"]
    found = await w._find("/root")
    assert {"/root/virtual.txt", "/root/mnt/x.txt", "/root/a.txt"} <= set(found)


async def test_parents_of_nested_mounts_are_directories(mem) -> None:
    """Also when neither the wrapped nor a mounted filesystem has them."""
    other = IsolatedMemoryFileSystem()
    other.pipe({"/real/x.txt": b"x", "/y.txt": b"y"})
    w = WrapperFileSystem(mem, info_callback=_tagging_callback, skip_instance_cache=True)
    w.mount("/a/b/c", fs=other)
    w.mount("/a/b/n.txt", content=b"n")
    w.mount("/a/b/c/v/w/z.txt", content=b"z")
    assert await w._ls("/a", detail=False) == ["/a/b"]
    assert sorted(await w._ls("/a/b", detail=False)) == ["/a/b/c", "/a/b/n.txt"]
    assert await w._ls("/a/b/c/v", detail=False) == ["/a/b/c/v/w"]
    for path in ("/a", "/a/b/", "/a/b/c/v", "/a/b/c/v/w"):
        assert await w._info(path) == {
            "name": path.rstrip("/"),
            "type": "directory",
            "size": 0,
            "tagged": True,
        }
        assert await w._isdir(path)
        assert await w._exists(path)
    assert sorted(await w._find("/")) == [
        "/a/b/c/real/x.txt",
        "/a/b/c/v/w/z.txt",
        "/a/b/c/y.txt",
        "/a/b/n.txt",
        "/root/a.txt",
        "/root/sub/b.txt",
    ]
    for path in ("/ab", "/a/x", "/a/b/c/x"):
        with pytest.raises(FileNotFoundError):
            await w._ls(path)
        with pytest.raises(FileNotFoundError):
            await w._info(path)
        assert not await w._exists(path)


async def test_mount_keeps_the_mounted_filesystems_cached_entries(mem, tmp_path) -> None:
    with zipfile.ZipFile(tmp_path / "a.zip", "w") as file:
        file.writestr("dir/a.txt", "x")
    archive = ZipFileSystem(tmp_path / "a.zip", skip_instance_cache=True)
    w = WrapperFileSystem(mem, skip_instance_cache=True)
    w.mount("/data", fs=archive)
    for _ in range(2):  # the archive returns the same dicts every time
        assert [item["name"] for item in await w._ls("/data")] == ["/data/dir"]
        assert (await w._info("/data/dir/a.txt"))["name"] == "/data/dir/a.txt"
        assert await w._find("/data") == ["/data/dir/a.txt"]
    assert archive.info("dir/a.txt")["name"] == "dir/a.txt"
    assert [item["name"].rstrip("/") for item in archive.ls("")] == ["dir"]


async def test_put_file_and_get_file_without_callback(mem, tmp_path) -> None:
    w = WrapperFileSystem(mem, skip_instance_cache=True)
    (tmp_path / "local.txt").write_bytes(b"local")
    await w._put_file(str(tmp_path / "local.txt"), "/root/uploaded.txt")
    assert mem.cat("/root/uploaded.txt") == b"local"
    await w._get_file("/root/a.txt", str(tmp_path / "downloaded.txt"))
    assert (tmp_path / "downloaded.txt").read_bytes() == b"a"


async def test_writes_respect_mounts(mem) -> None:
    other = fsspec.filesystem("memory", skip_instance_cache=True)
    other.store = {}
    other.pseudo_dirs = [""]
    w = WrapperFileSystem(mem, skip_instance_cache=True)
    w.mount("/root/virtual.txt", content=b"v")
    w.mount("/mnt", fs=other)
    await w._pipe_file("/mnt/new.txt", b"n")
    assert other.cat("/new.txt") == b"n"
    assert not mem.exists("/mnt/new.txt")
    await w._rm_file("/mnt/new.txt")
    assert not other.exists("/new.txt")
    with pytest.raises(PermissionError):
        await w._pipe_file("/root/virtual.txt", b"overwrite")
    with pytest.raises(PermissionError):
        await w._rm_file("/root/virtual.txt")


async def test_copy_from_content_mount_into_fs(mem) -> None:
    w = WrapperFileSystem(mem, skip_instance_cache=True)
    w.mount("/root/virtual.txt", content=b"v")
    await w._cp_file("/root/virtual.txt", "/root/copy.txt")
    await w._cp_file("/root/a.txt", "/root/a2.txt")
    assert mem.cat("/root/copy.txt") == b"v"
    assert mem.cat("/root/a2.txt") == b"a"


def test_first_access_waits_for_initialization(mem) -> None:
    import threading
    import time

    seen: list[bool] = []
    started = threading.Event()

    def init(fs: WrapperFileSystem) -> None:
        started.set()
        time.sleep(0.2)
        mem.pipe("/root/init.txt", b"i")

    w = WrapperFileSystem(mem, on_first_access=init, skip_instance_cache=True)
    t = threading.Thread(target=w._ensure_initialized)
    t.start()
    started.wait(5)
    w._ensure_initialized()  # must block until init() finished
    seen.append(mem.exists("/root/init.txt"))
    t.join()
    assert seen == [True]


async def test_wrapper_mount_aware_mv_copy_put_get_rmdir_du_modified_checksum(tmp_path) -> None:
    """Regression test for #21: mv, copy, put_file, get_file, rmdir, du, modified, checksum."""
    from upathtools.filesystems import IsolatedMemoryFileSystem

    base = IsolatedMemoryFileSystem()
    other = IsolatedMemoryFileSystem()
    base.pipe_file("/report.txt", b"R")
    other.pipe_file("/m.txt", b"M")
    other.pipe_file("/sub/x", b"X")
    other.mkdir("/empty_sub")

    w = WrapperFileSystem(base, asynchronous=True)
    w.mount("/data", fs=other)

    # mv from base into a mount writes to the mounted fs, not hidden under base
    await w._mv("/report.txt", "/data/report.txt")
    assert not base.exists("/report.txt")
    assert not base.exists("/data/report.txt")
    assert other.cat_file("/report.txt") == b"R"
    assert "/data/report.txt" in await w._find("/")

    # mv within a mount
    await w._mv("/data/m.txt", "/data/n.txt")
    assert not other.exists("/m.txt")
    assert other.cat_file("/n.txt") == b"M"

    # copy from a mount to base
    await w._copy("/data/n.txt", "/out.txt")
    assert base.cat_file("/out.txt") == b"M"

    # put_file / get_file on a mount
    local_in = tmp_path / "in.txt"
    local_in.write_bytes(b"UPLOADED")
    await w._put_file(str(local_in), "/data/up.txt")
    assert other.cat_file("/up.txt") == b"UPLOADED"

    local_out = tmp_path / "out.txt"
    await w._get_file("/data/up.txt", str(local_out))
    assert local_out.read_bytes() == b"UPLOADED"

    # du on a mount returns actual size, not 0
    assert await w._du("/data") == len(b"R") + len(b"M") + len(b"X") + len(b"UPLOADED")

    # rmdir on a mount removes empty dir inside the mounted fs
    await w._rmdir("/data/empty_sub")
    assert not other.exists("/empty_sub")

    # modified / checksum route to mounted fs
    assert await w._modified("/data/n.txt") is not None
    assert await w._checksum("/data/n.txt") is not None


@pytest.fixture
def mounts(tmp_path) -> WrapperFileSystem:
    """A local filesystem with a memory one and a local one mounted, and a virtual file."""
    for name in ("base", "disk"):
        for i in range(8):
            folder = tmp_path / name / "tree" / f"d{i}" / "sub"
            folder.mkdir(parents=True)
            (folder / "f.txt").write_text(f"{name}{i}")
    base = DirFileSystem((tmp_path / "base").as_posix(), LocalFileSystem())
    wrapper = WrapperFileSystem(base, asynchronous=True)
    wrapper.mount("/disk", fs=LocalFileSystem(), root=(tmp_path / "disk").as_posix())
    wrapper.mount("/mem", fs=IsolatedMemoryFileSystem())
    wrapper.mount("/virtual/deep/readme.txt", content=b"hi")
    return wrapper


TREE = [f"d{i}/sub/f.txt" for i in range(8)]


@pytest.mark.parametrize("source", ["tree", "disk/tree", "/disk/tree"])
@pytest.mark.parametrize("target", ["new", "disk/new", "/disk/new", "mem/new", "/mem/new"])
@pytest.mark.parametrize("operation", ["_copy", "_mv"])
async def test_directories_arrive_as_a_whole(
    mounts, source: str, target: str, operation: str
) -> None:
    await getattr(mounts, operation)(source, target, recursive=True)
    copied = await mounts._find(target)
    assert [path.split("new/", 1)[1] for path in copied] == TREE
    assert await mounts._exists(source) is (operation == "_copy")


async def test_get_directories_above_mounts(mounts, tmp_path) -> None:
    out = tmp_path / "out"
    await mounts._get("/virtual", str(out), recursive=True)
    assert (out / "deep/readme.txt").read_bytes() == b"hi"


async def test_mount_over_existing_file_shadows_listing(tmp_path) -> None:
    from upathtools import upath_to_fs

    # Content mount over an existing file
    mem = IsolatedMemoryFileSystem()
    mem.pipe_file("/f", b"0123456789")
    w = WrapperFileSystem(mem, asynchronous=True, skip_instance_cache=True)
    w.mount("/f", content=b"new")
    assert [(e["name"], e["type"], e["size"]) for e in await w._ls("/")] == [("/f", "file", 3)]
    assert await w._ls("/", detail=False) == ["/f"]
    assert await w._du("/") == len(b"new")
    assert await w._find("/") == ["/f"]

    # Filesystem mount over an existing file
    other = IsolatedMemoryFileSystem()
    other.pipe_file("/x", b"1")
    w2 = WrapperFileSystem(mem, asynchronous=True, skip_instance_cache=True)
    w2.mount("/f", fs=other)
    assert [(e["name"], e["type"], e["size"]) for e in await w2._ls("/")] == [
        ("/f", "directory", 0)
    ]
    assert await w2._ls("/", detail=False) == ["/f"]
    assert await w2._find("/") == ["/f/x"]
    assert await w2._du("/") == 1

    # Rooted base: normalized comparison prevents duplicate 'f' and '/f'
    (tmp_path / "f").write_text("0123456789")
    (tmp_path / "dir").mkdir()
    (tmp_path / "dir" / "real.txt").write_text("r")
    w3 = WrapperFileSystem(upath_to_fs(tmp_path), asynchronous=True, skip_instance_cache=True)
    w3.mount("/f", content=b"new")
    w3.mount("/dir/virtual.txt", content=b"v")
    listed = {e["name"]: (e["type"], e["size"]) for e in await w3._ls("")}
    assert set(listed) == {"/f", "dir"}
    assert listed["/f"] == ("file", len(b"new"))
    assert listed["dir"][0] == "directory"
    assert sorted(await w3._ls("", detail=False)) == ["/f", "dir"]
    assert sorted(await w3._find("")) == ["/dir/virtual.txt", "/f", "dir/real.txt"]
