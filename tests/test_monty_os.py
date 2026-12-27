"""Tests for the fsspec -> pydantic-monty OS adapter."""

import errno
from pathlib import Path, PurePosixPath
from typing import TYPE_CHECKING

import pytest
from upath import UPath

from upathtools.filesystems.isolated_memory_fs import IsolatedMemoryFileSystem


if TYPE_CHECKING:
    from collections.abc import Callable

    from fsspec import AbstractFileSystem

pydantic_monty = pytest.importorskip("pydantic_monty")

from upathtools.monty_os import FsspecOS  # noqa: E402


@pytest.fixture
def fs() -> IsolatedMemoryFileSystem:
    fs = IsolatedMemoryFileSystem()
    fs.pipe_file("/hello.txt", b"world")
    return fs


def _run(code: str, os_handler: FsspecOS) -> object:
    with (
        pydantic_monty.Monty(pre_warm=0, max_processes=1) as pool,
        pool.checkout() as session,
    ):
        return session.feed_run(code, os=os_handler)


def test_monty_reads_and_writes_through_fsspec(fs: IsolatedMemoryFileSystem):
    """Monty calls the handler with keyword arguments (name=, args=, kwargs=, is_async=)."""
    code = (
        "from pathlib import Path\n"
        "Path('/out.txt').write_text('hi')\n"
        "(Path('/hello.txt').read_text(), Path('/out.txt').exists())"
    )
    assert _run(code, FsspecOS(fs)) == ("world", True)
    assert fs.cat_file("/out.txt") == b"hi"


def test_monty_unsupported_operation_is_left_to_monty(fs: IsolatedMemoryFileSystem):
    """Operations the adapter doesn't cover get Monty's default error, not a TypeError."""
    os_handler = FsspecOS(fs)
    result = os_handler(name="os.urandom", args=(4,), kwargs={}, is_async=False)
    assert result is pydantic_monty.NOT_HANDLED


def test_positional_call_still_dispatches(fs: IsolatedMemoryFileSystem):
    os_handler = FsspecOS(fs)
    assert os_handler("Path.read_bytes", (PurePosixPath("/hello.txt"),)) == b"world"
    with pytest.raises(NotImplementedError):
        os_handler("os.urandom", (4,))


def test_monty_directory_operations(fs: IsolatedMemoryFileSystem):
    code = (
        "from pathlib import Path\n"
        "Path('/d/sub').mkdir(parents=True)\n"
        "Path('/d/a.txt').write_bytes(b'abc')\n"
        "Path('/d/a.txt').rename(Path('/d/b.txt'))\n"
        "size = Path('/d/b.txt').stat().st_size\n"
        "names = sorted(p.name for p in Path('/d').iterdir())\n"
        "Path('/d/b.txt').unlink()\n"
        "Path('/d/sub').rmdir()\n"
        "(size, names, Path('/d/b.txt').exists(), Path('/d/sub').exists())"
    )
    assert _run(code, FsspecOS(fs)) == (3, ["b.txt", "sub"], False, False)


def test_root_dir_resolves_relative_paths(tmp_path, monkeypatch: pytest.MonkeyPatch) -> None:
    from fsspec.implementations.local import LocalFileSystem

    ws = tmp_path / "ws"
    cwd = tmp_path / "cwd"
    ws.mkdir()
    cwd.mkdir()
    (ws / "f.txt").write_text("IN_WORKSPACE")
    (cwd / "f.txt").write_text("IN_HOST_CWD")
    monkeypatch.chdir(cwd)

    os_handler = FsspecOS(LocalFileSystem(), root_dir=str(ws))
    assert os_handler.path_read_text(PurePosixPath("f.txt")) == "IN_WORKSPACE"
    assert os_handler.path_exists(PurePosixPath("f.txt")) is True
    assert os_handler.path_is_file(PurePosixPath("f.txt")) is True

    os_handler.path_write_text(PurePosixPath("created.txt"), "hello")
    assert (ws / "created.txt").read_text() == "hello"
    assert not (cwd / "created.txt").exists()

    os_handler.path_mkdir(PurePosixPath("sub"), parents=False, exist_ok=False)
    assert (ws / "sub").is_dir()
    os_handler.path_rename(PurePosixPath("created.txt"), PurePosixPath("moved.txt"))
    assert (ws / "moved.txt").read_text() == "hello"
    assert not (ws / "created.txt").exists()
    os_handler.path_unlink(PurePosixPath("moved.txt"))
    assert not (ws / "moved.txt").exists()
    os_handler.path_rmdir(PurePosixPath("sub"))
    assert not (ws / "sub").exists()


def test_async_true_filesystem_rename_and_rmdir() -> None:
    from upathtools.filesystems import OverlayFileSystem

    mem = IsolatedMemoryFileSystem()
    mem.pipe_file("/a.txt", b"1")
    mem.mkdir("/empty")
    os_handler = FsspecOS(OverlayFileSystem([mem], asynchronous=True))

    os_handler.path_rename(PurePosixPath("/a.txt"), PurePosixPath("/b.txt"))
    assert os_handler.path_exists(PurePosixPath("/a.txt")) is False
    assert os_handler.path_read_bytes(PurePosixPath("/b.txt")) == b"1"

    os_handler.path_rmdir(PurePosixPath("/empty"))
    assert os_handler.path_exists(PurePosixPath("/empty")) is False


def _rooted_filesystems() -> dict[str, Callable[[IsolatedMemoryFileSystem], AbstractFileSystem]]:
    from fsspec.implementations.cached import SimpleCacheFileSystem
    from fsspec.implementations.dirfs import DirFileSystem

    from upathtools.filesystems import OverlayFileSystem
    from upathtools.filesystems.base import WrapperFileSystem
    from upathtools.filesystems.base.rooted import RootedFileSystem

    return {
        "dir": lambda fs: DirFileSystem("/root", fs),
        "rooted": lambda fs: RootedFileSystem("/root", fs),
        "wrapped": lambda fs: WrapperFileSystem(DirFileSystem("/root", fs), asynchronous=False),
        "overlay": lambda fs: OverlayFileSystem([DirFileSystem("/root", fs)]),
        "cached": lambda fs: SimpleCacheFileSystem(fs=DirFileSystem("/root", fs)),
    }


@pytest.fixture
def memory() -> IsolatedMemoryFileSystem:
    memory = IsolatedMemoryFileSystem()
    memory.pipe_file("/root/f.txt", b"hi")
    memory.pipe_file("/root/sub/g.txt", b"there")
    return memory


@pytest.mark.parametrize("kind", ["dir", "rooted", "wrapped", "overlay", "cached"])
def test_paths_on_a_rooted_filesystem(kind: str, memory: IsolatedMemoryFileSystem) -> None:
    """Relative and absolute paths name the same file below the root, without a double slash."""
    os_handler = FsspecOS(_rooted_filesystems()[kind](memory))
    for prefix in ("", "/"):
        assert os_handler("Path.read_text", (PurePosixPath(f"{prefix}f.txt"),)) == "hi"
        assert os_handler("Path.read_text", (PurePosixPath(f"{prefix}sub/g.txt"),)) == "there"
        if kind != "cached":  # writes nothing until the file is closed
            name = f"out{len(prefix)}.txt"
            os_handler("Path.write_text", (PurePosixPath(f"{prefix}{name}"), "new"))
            assert memory.cat_file(f"/root/{name}") == b"new"
    assert not [p for p in memory.find("/") if "//" in p]


@pytest.mark.parametrize("path", [".", "/", "/sub", "../sub"])
def test_listed_paths_can_be_used(path: str, memory: IsolatedMemoryFileSystem) -> None:
    os_handler = FsspecOS(_rooted_filesystems()["rooted"](memory), root_dir="/sub")
    entries = os_handler("Path.iterdir", (PurePosixPath(path),))
    assert isinstance(entries, list)
    assert entries
    for entry in entries:
        assert os_handler("Path.exists", (entry,)), entry


@pytest.mark.parametrize("asynchronous", [False, True])
def test_rename_into_itself_loses_nothing(asynchronous: bool, tmp_path: Path) -> None:
    from upathtools.helpers import upath_to_fs

    (tmp_path / "d").mkdir()
    (tmp_path / "d" / "a.txt").write_text("a")
    os_handler = FsspecOS(upath_to_fs(UPath(tmp_path), asynchronous=asynchronous))
    with pytest.raises(OSError, match="Invalid argument"):
        os_handler("Path.rename", (PurePosixPath("/d"), PurePosixPath("/d/inside")))
    os_handler("Path.rename", (PurePosixPath("/d/a.txt"), PurePosixPath("/d/../d/a.txt")))
    assert (tmp_path / "d" / "a.txt").read_text() == "a"


@pytest.mark.parametrize("path", [".", "/", "/sub/.."])
def test_root_cannot_be_removed(path: str, tmp_path: Path) -> None:
    from upathtools.helpers import upath_to_fs

    root = tmp_path / "root"
    root.mkdir()
    with pytest.raises(OSError, match=f"Errno {errno.EBUSY}"):
        FsspecOS(upath_to_fs(UPath(root)))("Path.rmdir", (PurePosixPath(path),))
    assert root.is_dir()
