"""get_async_fs never shares filesystems between instances, loops or threads."""

import asyncio
import sys
import threading
from typing import Any

import fsspec
from fsspec.asyn import AsyncFileSystem
from pydantic import SecretStr
import pytest
from upath import UPath

from upathtools import AsyncUPath
from upathtools.async_ops import get_async_fs
from upathtools.filesystems import IsolatedMemoryFileSystem, UnionFileSystem


async def test_equal_instances_are_not_shared() -> None:
    a = IsolatedMemoryFileSystem()
    b = IsolatedMemoryFileSystem()
    a.pipe("/f.txt", b"from A")
    b.pipe("/f.txt", b"from B")
    path = AsyncUPath._from_upath(b.get_upath("/f.txt"))
    assert await path.aread_bytes() == b"from B"
    assert await (await get_async_fs(a))._cat_file("/f.txt") == b"from A"
    assert await (await get_async_fs(b))._cat_file("/f.txt") == b"from B"


async def test_union_instances_are_not_shared() -> None:
    u1, u2 = UnionFileSystem({}), UnionFileSystem({})
    assert await get_async_fs(u1) is u1
    assert await get_async_fs(u2) is u2


class LoopBoundFS(AsyncFileSystem):
    """Async fs that, like an HTTP session, only works on the loop that created it."""

    protocol = "loopboundtest"

    def __init__(self, **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self.created_on = asyncio.get_running_loop()

    async def _cat_file(self, path: str, start: Any = None, end: Any = None, **kw: Any) -> bytes:
        if asyncio.get_running_loop() is not self.created_on:
            raise RuntimeError("Event loop is closed")
        return b"ok"


@pytest.fixture
def loopbound_protocol():
    fsspec.register_implementation("loopboundtest", LoopBoundFS, clobber=True)
    yield "loopboundtest"
    sys.modules["fsspec.registry"]._registry.pop("loopboundtest", None)


def test_protocol_fs_per_event_loop(loopbound_protocol: str) -> None:
    async def read() -> bytes:
        fs = await get_async_fs(f"{loopbound_protocol}://x")
        return await fs._cat_file("x")

    assert asyncio.run(read()) == b"ok"
    assert asyncio.run(read()) == b"ok"  # a second loop gets its own instance

    results: list[Any] = []

    def worker() -> None:
        try:
            results.append(asyncio.run(read()))
        except Exception as e:  # noqa: BLE001
            results.append(e)

    t = threading.Thread(target=worker)
    t.start()
    t.join()
    assert results == [b"ok"]


async def test_protocol_fs_reused_within_a_loop(loopbound_protocol: str) -> None:
    first = await get_async_fs(f"{loopbound_protocol}://x")
    assert await get_async_fs(f"{loopbound_protocol}://y") is first


@pytest.mark.parametrize("option", ["asynchronous", "skip_instance_cache"])
async def test_protocol_fs_with_own_async_options(loopbound_protocol: str, option: str) -> None:
    """Storage options that get_async_fs sets itself don't clash (TypeError before)."""
    path = UPath(f"{loopbound_protocol}://x", **{option: True})
    fs = await get_async_fs(path)
    assert isinstance(fs, LoopBoundFS)
    assert fs.asynchronous
    assert await fs._cat_file("x") == b"ok"


async def test_dirfs_over_a_sync_fs_becomes_usable_async(tmp_path) -> None:
    """A DirFileSystem is an AsyncFileSystem, but over a sync fs its coroutines fail."""
    from fsspec.implementations.dirfs import DirFileSystem

    from upathtools.async_ops import to_async_fs

    (tmp_path / "a.txt").write_text("hello")
    dirfs = DirFileSystem(path=tmp_path.as_posix(), fs=fsspec.filesystem("file"))
    afs = to_async_fs(dirfs)
    assert await afs._cat_file("a.txt") == b"hello"
    assert to_async_fs(dirfs) is afs
    assert await (await get_async_fs(dirfs))._cat_file("a.txt") == b"hello"


# --- paths bound to a filesystem instance (get_upath, union mounts, ...) ---


async def test_union_path_uses_its_instance() -> None:
    """A union path from get_upath reads its own mounts ("Unknown mount point" before)."""
    from upathtools import list_files, read_path

    mem = IsolatedMemoryFileSystem()
    mem.pipe("/f.txt", b"in union")
    union = UnionFileSystem({"m": mem})
    assert await read_path(union.get_upath("/m/f.txt")) == "in union"
    assert await get_async_fs(union.get_upath("/m")) is union
    names = [p.name for p in await list_files(union.get_upath("/m"))]
    assert names == ["f.txt"]


async def test_overlay_path_uses_its_instance() -> None:
    from upathtools import read_path
    from upathtools.filesystems import OverlayFileSystem

    upper, lower = IsolatedMemoryFileSystem(), IsolatedMemoryFileSystem()
    lower.pipe("/f.txt", b"lower")
    overlay = OverlayFileSystem(filesystems=[upper, lower])
    assert await read_path(overlay.get_upath("/f.txt")) == "lower"
    assert await get_async_fs(overlay.get_upath("/")) is overlay


async def test_memory_path_uses_its_instance() -> None:

    from upathtools import read_path

    mem = fsspec.filesystem("memory", skip_instance_cache=True)
    mem.store = {}  # an own store, not the shared one of the memory class
    mem.pipe("/only/here.txt", b"bound")
    path = UPath("memory:///only/here.txt")
    path._fs_cached = mem  # ty: ignore[invalid-assignment]
    assert await read_path(path) == "bound"


def test_bound_loop_bound_fs_is_rebuilt_per_loop(loopbound_protocol: str) -> None:
    """An HTTP-style fs bound to a path is still made per loop, from its own options."""

    async def make() -> LoopBoundFS:
        return LoopBoundFS(token="secret", asynchronous=True)

    bound = asyncio.run(make())
    path = UPath(f"{loopbound_protocol}://x")
    path._fs_cached = bound  # ty: ignore[invalid-assignment]
    assert not path.storage_options

    async def read() -> tuple[AsyncFileSystem, bytes]:
        fs = await get_async_fs(path)
        assert await get_async_fs(path) is fs  # reused within the loop
        return fs, await fs._cat_file("x")

    fs1, content = asyncio.run(read())
    assert content == b"ok"
    assert fs1 is not bound
    assert fs1.storage_options.get("token") == "secret"
    fs2, content = asyncio.run(read())
    assert content == b"ok"
    assert fs2 is not fs1


def test_combined_fs_over_a_loop_bound_fs_is_rebuilt_per_loop() -> None:
    """The per-loop copy of a union / dirfs gets per-loop copies of its loop-bound parts.

    Before, the copy reused the original inner instances: bound to the first loop.
    """
    from fsspec.implementations.dirfs import DirFileSystem

    async def make() -> LoopBoundFS:
        return LoopBoundFS(asynchronous=True, skip_instance_cache=True)

    inner = asyncio.run(make())
    union = UnionFileSystem({"lb": inner})
    union_path = union.get_upath("/lb/x")
    from upathtools.filesystems import OverlayFileSystem

    overlay_path = OverlayFileSystem(filesystems=[IsolatedMemoryFileSystem(), inner]).get_upath(
        "/x"
    )
    dirfs = DirFileSystem(path="/base", fs=inner, asynchronous=True)
    dir_path = UPath("dir://x")
    dir_path._fs_cached = dirfs  # ty: ignore[invalid-assignment]

    async def read() -> tuple[bytes, bytes, bytes]:
        ufs = await get_async_fs(union_path)
        dfs = await get_async_fs(dir_path)
        ofs = await get_async_fs(overlay_path)
        return await ufs._cat_file("/lb/x"), await dfs._cat_file("x"), await ofs._cat_file("/x")

    assert asyncio.run(read()) == (b"ok", b"ok", b"ok")
    assert asyncio.run(read()) == (b"ok", b"ok", b"ok")


async def test_copies_are_not_shared_between_instances() -> None:
    """Every bound instance gets a copy of its own, also when its arguments look the same."""
    from upathtools.filesystems import OverlayFileSystem

    def make(user: int) -> LoopBoundFS:
        return LoopBoundFS(user=user, asynchronous=True, skip_instance_cache=True)

    # One after another, as requests do: a later filesystem can get a freed one's address
    for user in range(100):
        copy = await get_async_fs(UnionFileSystem({"box": make(user)}).get_upath("box/x"))
        assert isinstance(copy, UnionFileSystem)
        assert copy.filesystems["box"].storage_options["user"] == user
        copy = await get_async_fs(OverlayFileSystem([make(user)]).get_upath("x"))
        assert isinstance(copy, OverlayFileSystem)
        assert copy.layers[0].storage_options["user"] == user

    first, second = (UnionFileSystem({"box": make(0)}).get_upath("box/x") for _ in range(2))
    union1, union2 = await get_async_fs(first), await get_async_fs(second)
    assert isinstance(union1, UnionFileSystem)
    assert isinstance(union2, UnionFileSystem)
    assert union1.filesystems["box"] is not union2.filesystems["box"]
    assert await get_async_fs(first) is union1  # still one per loop and instance


@pytest.mark.usefixtures("loopbound_protocol")
async def test_secrets_are_part_of_the_key() -> None:
    """The text of every SecretStr is the same."""
    options = [{"token": SecretStr(name)} for name in ("one", "two", "one")]
    first, second, again = [
        await get_async_fs(UPath("loopboundtest://a", **option)) for option in options
    ]
    assert first is not second
    assert first is again
    assert second.storage_options["token"].get_secret_value() == "two"
    first, second = [
        await get_async_fs(UPath("loopboundtest://a", client={"headers": [option]}))
        for option in options[:2]
    ]
    assert first is not second


async def test_loop_cache_keeps_the_instance_of_a_copy_alive() -> None:
    """Its address is part of the cache key."""
    import gc
    import weakref

    from upathtools import async_ops

    union = UnionFileSystem({"box": LoopBoundFS(asynchronous=True, skip_instance_cache=True)})
    path = union.get_upath("box/x")
    alive = weakref.ref(union)
    await get_async_fs(path)
    del union, path
    gc.collect()
    assert alive() is not None
    async_ops._loop_fs_cache.clear()
    gc.collect()
    assert alive() is None


def _bound_path(fs: AsyncFileSystem, path: str) -> UPath:
    upath = UPath("memory://", path)
    upath._fs_cached = fs  # ty: ignore[invalid-assignment]
    return upath


def test_loop_copies_have_the_mounts_of_their_filesystem() -> None:
    """Mounts are added after the constructor; a copy that already exists follows them."""
    from fsspec.implementations.dirfs import DirFileSystem

    from upathtools import read_path
    from upathtools.filesystems.base import WrapperFileSystem

    async def make() -> LoopBoundFS:
        return LoopBoundFS(asynchronous=True, skip_instance_cache=True)

    def create() -> tuple[WrapperFileSystem, UnionFileSystem]:
        wrapper = WrapperFileSystem(asyncio.run(make()))
        return wrapper, UnionFileSystem({"w": wrapper})

    (wrapper, union), (other, other_union) = create(), create()
    mem = IsolatedMemoryFileSystem()
    mem.pipe_file("/f.txt", b"registered")

    async def read(fs: AsyncFileSystem, path: str) -> bytes:
        return await (await get_async_fs(_bound_path(fs, path)))._cat_file(path)

    async def check() -> None:
        assert await read(wrapper, "/x") == b"ok"  # the copies exist now
        assert await read(union, "/w/x") == b"ok"
        wrapper.mount("/notes/a.txt", content="mounted")
        wrapper.mount("/mem", fs=mem)
        wrapper.mount("/bound", fs=await asyncio.to_thread(asyncio.run, make()))
        union.register("m", mem)
        for fs, prefix in ((wrapper, ""), (union, "/w")):
            assert await read(fs, f"{prefix}/notes/a.txt") == b"mounted"
            assert await read(fs, f"{prefix}/mem/f.txt") == b"registered"
            assert await read(fs, f"{prefix}/bound/x") == b"ok"
        assert await read_path(_bound_path(union, "/m/f.txt")) == "registered"
        # another instance with equal arguments has other mounts
        assert not (await get_async_fs(_bound_path(other, "/"))).mounts()
        assert (await get_async_fs(_bound_path(other_union, "/"))).list_mount_points() == ["w"]
        assert await read(other_union, "/w/notes/a.txt") == b"ok"
        inner = DirFileSystem(path="/notes", fs=wrapper, asynchronous=True)
        other_inner = DirFileSystem(path="/notes", fs=other, asynchronous=True)
        assert await read(inner, "a.txt") == b"mounted"
        assert await read(other_inner, "a.txt") == b"ok"
        for mounted in ("/notes/a.txt", "/mem", "/bound"):
            wrapper.unmount(mounted)
        union.unregister("m")
        assert await read(wrapper, "/notes/a.txt") == b"ok"
        assert (await get_async_fs(_bound_path(union, "/"))).list_mount_points() == ["w"]

    asyncio.run(check())
    asyncio.run(check())


async def test_first_access_through_a_loop_copy() -> None:
    from upathtools.filesystems.base import WrapperFileSystem

    calls: list[AsyncFileSystem] = []

    def init(fs: WrapperFileSystem) -> None:
        calls.append(fs)
        fs.mount("/a.txt", content="mounted")

    wrapper = WrapperFileSystem(LoopBoundFS(asynchronous=True), on_first_access=init)
    for _ in range(2):
        copy = await get_async_fs(_bound_path(wrapper, "/a.txt"))
        assert await copy._cat_file("/a.txt") == b"mounted"
    assert await wrapper._cat_file("/a.txt") == b"mounted"
    assert calls == [wrapper]


@pytest.mark.parametrize("outer", ["rooted", "overlay", "wrapper", "union"])
def test_nested_union_with_new_mounts(outer: str) -> None:
    """A copy of a filesystem with a union in it follows the union's mounts too."""
    from upathtools.filesystems import OverlayFileSystem
    from upathtools.filesystems.base import WrapperFileSystem
    from upathtools.filesystems.base.rooted import RootedFileSystem

    def mem(text: str) -> IsolatedMemoryFileSystem:
        fs = IsolatedMemoryFileSystem()
        fs.pipe_file("/f.txt", text.encode())
        return fs

    async def make() -> LoopBoundFS:
        return LoopBoundFS(asynchronous=True, skip_instance_cache=True)

    async def check() -> None:
        union = UnionFileSystem({"box": bound, "y": mem("old")}, asynchronous=True)
        fs: AsyncFileSystem
        prefix = "/"
        match outer:
            case "rooted":
                fs, prefix = RootedFileSystem(path="y", fs=union, asynchronous=True), ""
            case "overlay":
                fs, prefix = OverlayFileSystem([IsolatedMemoryFileSystem(), union]), "/y/"
            case "wrapper":
                fs, prefix = WrapperFileSystem(union, asynchronous=True), "/y/"
            case _:
                fs, prefix = UnionFileSystem({"in": union}, asynchronous=True), "/in/y/"

        async def read(path: str) -> bytes:
            return await (await get_async_fs(_bound_path(fs, path)))._cat_file(path)

        assert await read(f"{prefix}f.txt") == b"old"
        union.register("y", mem("new"), replace=True)
        assert await read(f"{prefix}f.txt") == b"new"
        union.unregister("y")
        with pytest.raises((ValueError, FileNotFoundError)):
            await read(f"{prefix}f.txt")
        union.register("y", mem("registered later"))
        assert await read(f"{prefix}f.txt") == b"registered later"

    bound = asyncio.run(make())
    asyncio.run(check())


async def test_is_loop_bound() -> None:
    from fsspec.implementations.dirfs import DirFileSystem

    from upathtools.async_ops import is_loop_bound, to_async_fs
    from upathtools.filesystems import AsyncLocalFileSystem, OverlayFileSystem

    mem = IsolatedMemoryFileSystem()
    loop_bound = LoopBoundFS(asynchronous=True)
    assert not is_loop_bound(mem)
    assert not is_loop_bound(to_async_fs(mem))
    assert not is_loop_bound(AsyncLocalFileSystem())
    assert not is_loop_bound(DirFileSystem(path="/x", fs=mem))
    assert not is_loop_bound(UnionFileSystem({"a": mem}))
    assert not is_loop_bound(OverlayFileSystem(filesystems=[mem, AsyncLocalFileSystem()]))
    assert is_loop_bound(loop_bound)
    assert is_loop_bound(DirFileSystem(path="/x", fs=loop_bound, asynchronous=True))
    assert is_loop_bound(UnionFileSystem({"a": mem, "b": loop_bound}))
    assert is_loop_bound(to_async_fs(loop_bound))


# --- the per-loop cache: bounded, loops held weakly ---


async def test_loop_cache_is_bounded_lru(loopbound_protocol: str) -> None:

    from upathtools import async_ops

    size = async_ops._LOOP_FS_CACHE_SIZE
    paths = [UPath(f"{loopbound_protocol}://x", n=i) for i in range(size + 10)]
    first = await get_async_fs(paths[0])
    for path in paths[1:size]:
        await get_async_fs(path)
    assert await get_async_fs(paths[0]) is first  # used again: now the most recent
    for path in paths[size:]:
        await get_async_fs(path)
    cache = async_ops._loop_fs_cache[asyncio.get_running_loop()]
    assert len(cache) == size
    assert await get_async_fs(paths[0]) is first
    evicted = await get_async_fs(paths[1])  # the least recently used one was dropped
    assert evicted.storage_options["n"] == 1
    assert len(cache) == size


def test_loop_cache_does_not_keep_loops_alive(loopbound_protocol: str) -> None:
    import gc
    import weakref

    from upathtools import async_ops

    def use_in_new_loop(url: str) -> weakref.ref[asyncio.AbstractEventLoop]:
        loop = asyncio.new_event_loop()
        try:
            loop.run_until_complete(get_async_fs(url))
        finally:
            loop.close()
        return weakref.ref(loop)

    # A filesystem that doesn't reference its loop: the loop goes with its last reference
    gone = use_in_new_loop("memory://x")
    gc.collect()
    assert gone() is None
    # One that does (like an HTTP session): dropped once a closed loop is noticed
    held = use_in_new_loop(f"{loopbound_protocol}://x")
    asyncio.run(get_async_fs("memory://y"))
    gc.collect()
    assert held() is None
    assert all(not loop.is_closed() for loop in async_ops._loop_fs_cache)
