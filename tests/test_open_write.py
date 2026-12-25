"""What is written to `open()` files arrives (fsspec's default file object drops it)."""

from typing import TYPE_CHECKING, Any

from fsspec.asyn import AsyncFileSystem
from fsspec.spec import AbstractFileSystem
import pytest
from upath import UPath

from upathtools import filesystems, upath_to_fs
from upathtools.filesystems import (
    AsyncLocalFileSystem,
    FlatUnionFileSystem,
    IsolatedMemoryFileSystem,
    MarkdownFileSystem,
    OverlayFileSystem,
    PackageFileSystem,
    UnionFileSystem,
)
from upathtools.filesystems.auto_expand_fs import AutoExpandFS
from upathtools.filesystems.base import BaseAsyncFileSystem, BufferedWriter, WrapperFileSystem
from upathtools.filesystems.delegating_fs import DelegatingFileSystem


if TYPE_CHECKING:
    from collections.abc import Callable
    from pathlib import Path

type Case = tuple[AbstractFileSystem, str]


class StoreFS(BaseAsyncFileSystem[Any]):
    """A remote store with whole-file reads and writes only, like the sandbox filesystems."""

    protocol = "teststore"
    cachable = False

    def __init__(self, **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self.store = {"/a.txt": b"old"}
        self.fail = False

    async def _cat_file(self, path: str, start: Any = None, end: Any = None, **kw: Any) -> bytes:
        if path not in self.store:
            raise FileNotFoundError(path)
        return self.store[path][start:end]

    async def _pipe_file(self, path: str, value: bytes, **kwargs: Any) -> None:
        if self.fail:
            raise OSError("disk full")
        self.store[path] = value

    async def _info(self, path: str, **kwargs: Any) -> dict[str, Any]:
        content = await self._cat_file(path)
        return {"name": path, "type": "file", "size": len(content)}


def _memory() -> IsolatedMemoryFileSystem:
    fs = IsolatedMemoryFileSystem()
    fs.pipe_file("/a.txt", b"old")
    return fs


def _mounted() -> Case:
    fs = WrapperFileSystem(IsolatedMemoryFileSystem(), asynchronous=False)
    fs.mount("/m", fs=_memory())
    return fs, "/m/a.txt"


def _rooted(tmp_path: Path, asynchronous: bool) -> Case:
    (tmp_path / "a.txt").write_bytes(b"old")
    return upath_to_fs(UPath(tmp_path), asynchronous=asynchronous), "a.txt"


CASES: dict[str, Callable[[Path], Case]] = {
    "store": lambda _: (StoreFS(), "/a.txt"),
    "union": lambda _: (UnionFileSystem({"m": _memory()}), "/m/a.txt"),
    "union-store": lambda _: (UnionFileSystem({"m": StoreFS(asynchronous=True)}), "/m//a.txt"),
    "overlay": lambda _: (OverlayFileSystem([_memory()]), "/a.txt"),
    "overlay-lower": lambda _: (
        OverlayFileSystem([IsolatedMemoryFileSystem(), _memory()]),
        "/a.txt",
    ),
    "flatunion": lambda _: (FlatUnionFileSystem([_memory()]), "/a.txt"),
    "wrapper": lambda _: (WrapperFileSystem(_memory(), asynchronous=False), "/a.txt"),
    "mount": lambda _: _mounted(),
    "delegating": lambda _: (DelegatingFileSystem(_memory()), "/a.txt"),
    "autoexpand": lambda _: (AutoExpandFS(_memory()), "/a.txt"),
    "rooted": lambda tmp_path: _rooted(tmp_path, asynchronous=False),
    "rooted-async": lambda tmp_path: _rooted(tmp_path, asynchronous=True),
}


@pytest.fixture(params=CASES)
def case(request: pytest.FixtureRequest, tmp_path: Path) -> Case:
    return CASES[request.param](tmp_path)


def _read(fs: AbstractFileSystem, path: str) -> bytes:
    with fs.open(path, "rb") as f:
        return f.read()


def test_modes(case: Case) -> None:
    fs, path = case
    with fs.open(path, "wb") as f:
        assert f.write(b"new") == len(b"new")
    assert _read(fs, path) == b"new"
    with fs.open(path, "ab") as f:
        f.write(b" more")
    assert _read(fs, path) == b"new more"
    with fs.open(path, "w", encoding="utf-16", newline="\r\n") as f:
        f.write("ä\n")
    assert _read(fs, path).decode("utf-16") == "ä\r\n"
    with fs.open(path, "wb"):
        pass
    assert _read(fs, path) == b""
    new = path.replace("a.txt", "b.txt")
    with fs.open(new, "ab") as f:
        f.write(b"created")
    assert _read(fs, new) == b"created"


def test_exclusive_create(case: Case) -> None:
    fs, path = case
    with pytest.raises(FileExistsError), fs.open(path, "xb") as f:
        f.write(b"new")
    assert _read(fs, path) == b"old"
    new = path.replace("a.txt", "b.txt")
    with fs.open(new, "x") as f:
        f.write("created")
    assert _read(fs, new) == b"created"


def test_upath() -> None:
    union = UnionFileSystem({"m": _memory()})
    path = union.get_upath("/m/a.txt")
    path.write_text("ü", encoding="utf-8")
    assert union.cat_file("/m/a.txt") == "ü".encode()
    path.write_bytes(b"\x00\r\n")
    assert path.read_bytes() == b"\x00\r\n"
    path.touch()
    assert path.read_bytes() == b"\x00\r\n"
    (path.parent / "new.txt").touch()
    assert union.cat_file("/m/new.txt") == b""


def test_failed_write_is_raised_once() -> None:
    """Garbage collection closes files too: it must not write the old content later."""
    fs = StoreFS()
    f = fs.open("/a.txt", "wb")
    f.write(b"new")
    fs.fail = True
    with pytest.raises(OSError, match="disk full"):
        f.close()
    assert f.closed
    fs.fail = False
    del f
    assert fs.store == {"/a.txt": b"old"}


def test_transaction() -> None:
    fs = StoreFS()
    with fs.transaction:
        with fs.open("/a.txt", "wb") as f:
            f.write(b"new")
        assert fs.store == {"/a.txt": b"old"}
    assert fs.store == {"/a.txt": b"new"}
    transaction = fs.start_transaction()
    with fs.open("/a.txt", "wb") as f:
        f.write(b"dropped")
    transaction.complete(commit=False)
    assert fs.store == {"/a.txt": b"new"}


def test_commit_after_autocommit_writes_nothing() -> None:
    """A filesystem's own `_open` can ignore `autocommit`."""
    import io

    fs = StoreFS()
    f = BufferedWriter(io.BytesIO(), fs, "/a.txt")
    f.write(b"new")
    assert f.tell() == len(b"new")
    f.close()
    fs.store["/a.txt"] = b"newer"
    f.commit()
    assert fs.store == {"/a.txt": b"newer"}


@pytest.mark.parametrize("mode", ["wb", "ab", "xb", "w"])
def test_read_only_filesystems_refuse(mode: str) -> None:
    markdown = MarkdownFileSystem.from_content(b"# A\n")
    for fs, path in [(PackageFileSystem("json"), "decoder"), (markdown, "A")]:
        with pytest.raises(NotImplementedError, match="read-only"):
            fs.open(path, mode)


def test_own_file_objects_are_kept(tmp_path: Path) -> None:
    """A second base class can stream: `LocalFileSystem` here, s3fs and others the same way."""
    fs = AsyncLocalFileSystem()
    with fs.open((tmp_path / "a.txt").as_posix(), "wb") as f:
        assert not isinstance(f, BufferedWriter)
        f.write(b"x")
        f.seek(0)
        f.write(b"y")
    assert (tmp_path / "a.txt").read_bytes() == b"y"


def test_no_filesystem_uses_the_default_file_object_for_writes() -> None:
    classes = [getattr(filesystems, name) for name in filesystems.__all__]
    affected = [
        cls.__name__
        for cls in classes
        if isinstance(cls, type)
        and issubclass(cls, AsyncFileSystem)
        and cls._open is AbstractFileSystem._open
    ]
    assert not affected
