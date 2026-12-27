"""Tests for the fsspec -> pydantic-monty OS adapter."""

from pathlib import PurePosixPath

import pytest

from upathtools.filesystems.isolated_memory_fs import IsolatedMemoryFileSystem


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


@pytest.mark.parametrize("root_class", ["DirFileSystem", "RootedFileSystem"])
@pytest.mark.parametrize("wrapped", [False, True])
def test_paths_on_a_rooted_filesystem(root_class: str, wrapped: bool) -> None:
    """Relative and absolute paths name the same file below the root, without a double slash."""
    from fsspec.implementations.dirfs import DirFileSystem

    from upathtools.filesystems.base import WrapperFileSystem
    from upathtools.filesystems.base.rooted import RootedFileSystem

    memory = IsolatedMemoryFileSystem()
    memory.pipe_file("/root/f.txt", b"hi")
    memory.pipe_file("/root/sub/g.txt", b"there")
    cls = {"DirFileSystem": DirFileSystem, "RootedFileSystem": RootedFileSystem}[root_class]
    fs = cls("/root", memory)
    os_handler = FsspecOS(WrapperFileSystem(fs, asynchronous=False) if wrapped else fs)
    for prefix in ("", "/"):
        name = f"out{len(prefix)}.txt"
        assert os_handler("Path.read_text", (PurePosixPath(f"{prefix}f.txt"),)) == "hi"
        assert os_handler("Path.read_text", (PurePosixPath(f"{prefix}sub/g.txt"),)) == "there"
        os_handler("Path.write_text", (PurePosixPath(f"{prefix}{name}"), "new"))
        assert memory.cat_file(f"/root/{name}") == b"new"
    listing = os_handler("Path.iterdir", (PurePosixPath("."),))
    assert {p.name for p in listing} == {"f.txt", "sub", "out0.txt", "out1.txt"}
    assert not [p for p in memory.find("/") if "//" in p]
