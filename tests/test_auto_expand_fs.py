import asyncio
import importlib.util
import io
import tarfile
from typing import TYPE_CHECKING, Literal
from unittest.mock import AsyncMock
import zipfile

from fsspec import filesystem
from fsspec.implementations.local import LocalFileSystem
from fsspec.implementations.memory import MemoryFileSystem
import pytest

import upathtools
from upathtools.filesystems import AsyncLocalFileSystem, IsolatedMemoryFileSystem
from upathtools.filesystems.auto_expand_fs import AutoExpandFS, main_protocol
from upathtools.filesystems.base import WrapperFileSystem


if TYPE_CHECKING:
    from pathlib import Path


@pytest.fixture
def workspace(tmp_path: Path) -> Path:
    (tmp_path / "a.txt").write_text("x")
    (tmp_path / "README.md").write_text(
        "# Install\n\npip install x\n\n# Usage\n\nRun it.\n\n## Options\n\n--fast\n"
    )
    (tmp_path / "app.py").write_text(
        "class App:\n    def run(self):\n        pass\n\n\ndef main():\n    App().run()\n"
    )
    with zipfile.ZipFile(tmp_path / "pack.zip", "w") as archive:
        archive.writestr("inner/b.txt", "hello")
    return tmp_path


def names(paths: list[str], root: Path) -> list[str]:
    # fsspec writes paths with forward slashes, also on Windows
    return sorted(path.replace("\\", "/").removeprefix(f"{root.as_posix()}/") for path in paths)


def test_sync_use_over_a_local_directory(workspace: Path) -> None:
    """The wrapped local fs is async inside; blocking calls must still work."""
    fs = AutoExpandFS(fs=filesystem("file"), asynchronous=False)
    assert names(fs.ls(str(workspace), detail=False), workspace) == [
        "README.md",
        "a.txt",
        "app.py",
        "pack.zip",
    ]
    assert fs.cat_file(f"{workspace}/a.txt") == b"x"


def test_archive_entries_keep_their_outer_path(workspace: Path) -> None:
    fs = AutoExpandFS(fs=filesystem("file"), asynchronous=False)
    assert fs.isdir(f"{workspace}/pack.zip")
    listed = fs.ls(f"{workspace}/pack.zip", detail=False)
    assert names(listed, workspace) == ["pack.zip/inner"]
    assert names(fs.ls(listed[0], detail=False), workspace) == ["pack.zip/inner/b.txt"]
    assert fs.cat_file(f"{workspace}/pack.zip/inner/b.txt") == b"hello"


def zip_bytes(name: str, text: str) -> bytes:
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        archive.writestr(name, text)
    return buffer.getvalue()


@pytest.mark.parametrize("backend", [LocalFileSystem, AsyncLocalFileSystem])
async def test_local_zip_uses_bounded_reads(
    backend: type[LocalFileSystem], monkeypatch: pytest.MonkeyPatch
) -> None:
    data = zip_bytes("x.txt", "x" * (256 * 1024))
    parent = backend(skip_instance_cache=True)
    fs = AutoExpandFS(parent)
    info = {"name": "a.zip", "size": len(data), "type": "file"}
    monkeypatch.setattr(fs.fs, "_info", AsyncMock(return_value=info))
    handles: list[io.BytesIO] = []

    class Archive(io.BytesIO):
        def read(self, size: int = -1) -> bytes:
            assert 0 <= size < len(data)
            return super().read(size)

    def open_archive(path: str, mode: str) -> io.BytesIO:
        stream = Archive(data)
        handles.append(stream)
        return stream

    monkeypatch.setattr(parent, "open", open_archive)
    assert await fs._cat_file("a.zip/x.txt", start=0, end=4) == b"xxxx"
    assert handles
    assert all(stream.closed for stream in handles)


async def test_local_zip_respects_content_mounts() -> None:
    parent = LocalFileSystem(skip_instance_cache=True)
    fs = AutoExpandFS(parent)
    assert isinstance(fs.fs, WrapperFileSystem)
    path = parent._strip_protocol("mounted.zip")
    fs.fs.mount(path, content=zip_bytes("x.txt", "mounted"))
    assert await fs._cat_file(f"{path}/x.txt") == b"mounted"


async def test_zip_uses_the_wrapped_store(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(MemoryFileSystem, "store", {})
    MemoryFileSystem().pipe_file("/a.zip", zip_bytes("in/x.txt", "global"))
    memory = IsolatedMemoryFileSystem()
    memory.pipe_file("/a.zip", zip_bytes("in/x.txt", "isolated"))
    monkeypatch.setattr(memory.store["/a.zip"], "created", None)
    fs = AutoExpandFS(memory)
    assert await fs._cat_file("/a.zip/in/x.txt") == b"isolated"
    # The memory backend reports creation time instead of mtime.
    memory.pipe_file("/a.zip", zip_bytes("in/x.txt", "replaced"))
    assert await fs._cat_file("/a.zip/in/x.txt") == b"replaced"


@pytest.mark.parametrize(
    ("suffix", "mode"),
    [
        (".tar", "w"),
        (".tar.gz", "w:gz"),
        (".tgz", "w:gz"),
        (".tar.bz2", "w:bz2"),
        (".tar.xz", "w:xz"),
    ],
)
async def test_tar_uses_the_wrapped_root(
    suffix: str, mode: Literal["w", "w:gz", "w:bz2", "w:xz"]
) -> None:
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode=mode) as archive:
        member = tarfile.TarInfo("x.txt")
        member.size = 5
        archive.addfile(member, io.BytesIO(b"hello"))
    memory = IsolatedMemoryFileSystem()
    path = f"a{suffix}"
    memory.pipe_file(f"/data/{path}", buffer.getvalue())
    fs = AutoExpandFS(upathtools.upath_to_fs(memory.get_upath("/data")))
    assert await fs._ls(path, detail=False) == [f"{path}/x.txt"]
    assert await fs._cat_file(f"{path}/x.txt") == b"hello"


async def test_zip_refreshes_on_size_or_mtime_change(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(MemoryFileSystem, "store", {})
    memory = MemoryFileSystem()
    mtime = 1
    parent = WrapperFileSystem(
        memory,
        info_callback=lambda info, fs: {**info, "created": None, "mtime": mtime},
    )
    read = AsyncMock(wraps=parent._cat_file)
    monkeypatch.setattr(parent, "_cat_file", read)
    fs = AutoExpandFS(parent)
    memory.pipe_file("/a.zip", zip_bytes("old.txt", "old"))
    assert await fs._ls("/a.zip", detail=False) == ["/a.zip/old.txt"]
    assert await fs._cat_file("/a.zip/old.txt") == b"old"

    # Same length, newer modification time.
    read.reset_mock()
    mtime = 2
    memory.pipe_file("/a.zip", zip_bytes("new.txt", "new"))
    assert await fs._ls("/a.zip", detail=False) == ["/a.zip/new.txt"]
    assert await fs._cat_file("/a.zip/new.txt") == b"new"
    assert not await fs._exists("/a.zip/old.txt")
    read.assert_awaited_once()

    # Same modification time, different length.
    memory.pipe_file("/a.zip", zip_bytes("new.txt", "longer"))
    assert await fs._cat_file("/a.zip/new.txt") == b"longer"


async def test_simultaneous_first_reads_load_the_archive_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    memory = IsolatedMemoryFileSystem()
    memory.pipe_file("/a.zip", zip_bytes("x.txt", "x"))
    parent = WrapperFileSystem(memory)
    read = AsyncMock(wraps=parent._cat_file)
    monkeypatch.setattr(parent, "_cat_file", read)
    fs = AutoExpandFS(parent)
    assert await asyncio.gather(*[fs._cat_file("/a.zip/x.txt") for _ in range(20)]) == [b"x"] * 20
    read.assert_awaited_once()


async def test_archive_replaced_between_info_and_reading() -> None:
    memory = IsolatedMemoryFileSystem()
    memory.pipe_file("/a.zip", zip_bytes("old.txt", "old"))
    fs = AutoExpandFS(memory)
    old = await fs.fs._info("/a.zip")
    memory.pipe_file("/a.zip", zip_bytes("new.txt", "new content"))
    assert await fs._cat_file("/a.zip/new.txt") == b"new content"
    current = fs._expansion_cache["/a.zip"]
    assert await fs._get_expansion_fs("/a.zip", ".zip", old) is current[1]
    assert fs._expansion_cache["/a.zip"] == current


@pytest.mark.parametrize("local", [True, False])
@pytest.mark.parametrize(("suffix", "mode"), [(".tar", "w"), (".tgz", "w:gz")])
async def test_simultaneous_tar_reads_return_their_own_member(
    tmp_path: Path, suffix: str, mode: Literal["w", "w:gz"], local: bool
) -> None:
    members = {f"{i}.bin": bytes([i]) * 50_000 for i in range(60)}
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode=mode) as archive:
        for name, data in members.items():
            member = tarfile.TarInfo(name)
            member.size = len(data)
            archive.addfile(member, io.BytesIO(data))
    parent = LocalFileSystem() if local else IsolatedMemoryFileSystem()
    path = f"{tmp_path.as_posix()}/a{suffix}" if local else f"/a{suffix}"
    parent.pipe_file(path, buffer.getvalue())
    fs = AutoExpandFS(parent)
    contents = await asyncio.gather(*[fs._cat_file(f"{path}/{name}") for name in members])
    listings = await asyncio.gather(*[fs._ls(path, detail=False) for _ in range(20)])
    assert all(len(listing) == len(members) for listing in listings)
    wrong = [name for name, data in zip(members, contents, strict=True) if members[name] != data]
    assert not wrong


@pytest.mark.parametrize("content", [b"", b"no zip"])
async def test_broken_local_zip(tmp_path: Path, content: bytes) -> None:
    (tmp_path / "a.zip").write_bytes(content)
    with pytest.raises(zipfile.BadZipFile):
        await AutoExpandFS(LocalFileSystem())._ls(f"{tmp_path.as_posix()}/a.zip")


def test_markdown_expander(workspace: Path) -> None:
    upathtools.register_all_filesystems()
    expanders = {".md": ("md", lambda fs, path: {"fo": path, "target_protocol": main_protocol(fs)})}
    fs = AutoExpandFS(fs=filesystem("file"), expanders=expanders, asynchronous=False)
    sections = fs.ls(f"{workspace}/README.md", detail=False)
    assert names(sections, workspace) == ["README.md/Install", "README.md/Usage"]
    assert fs.cat_file(f"{workspace}/README.md/Usage").startswith(b"# Usage")
    # subsections list under their section, and open from there
    nested = fs.ls(f"{workspace}/README.md/Usage", detail=False)
    assert names(nested, workspace) == ["README.md/Usage/Options"]
    assert fs.cat_file(nested[0]).startswith(b"## Options")


@pytest.mark.skipif(
    importlib.util.find_spec("tree_sitter_python") is None, reason="needs upathtools[tree-sitter]"
)
def test_code_expander(workspace: Path) -> None:
    upathtools.register_all_filesystems()
    expanders = {
        ".py": ("ts", lambda fs, path: {"source_file": path, "target_protocol": main_protocol(fs)})
    }
    fs = AutoExpandFS(fs=filesystem("file"), expanders=expanders, asynchronous=False)
    assert names(fs.ls(f"{workspace}/app.py", detail=False), workspace) == [
        "app.py/App",
        "app.py/main",
    ]
    assert names(fs.ls(f"{workspace}/app.py/App", detail=False), workspace) == ["app.py/App/run"]
    assert fs.cat_file(f"{workspace}/app.py/App").startswith(b"class App")


async def test_async_use(workspace: Path) -> None:
    fs = AutoExpandFS(fs=filesystem("file"), asynchronous=True)
    assert await fs._isdir(f"{workspace}/pack.zip")
    assert await fs._cat_file(f"{workspace}/pack.zip/inner/b.txt") == b"hello"


async def test_mkdir_and_makedirs(tmp_path: Path) -> None:
    fs = AutoExpandFS(fs=filesystem("file"), asynchronous=True)
    leaf = f"{tmp_path.as_posix()}/leaf"
    await fs._mkdir(leaf)
    assert (tmp_path / "leaf").is_dir()

    nested = f"{tmp_path.as_posix()}/a/b/c"
    await fs._makedirs(nested, exist_ok=True)
    assert (tmp_path / "a" / "b" / "c").is_dir()
    await fs._makedirs(nested, exist_ok=True)
