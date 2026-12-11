"""Tests for the Daytona filesystem (daytona SDK 2.x).

The unit tests run against fakes that follow the 2.x SDK's signatures and return its
own result types (`FileInfo`, `ListResult`, `ProcessResult`) and errors. The
integration tests at the end need Daytona credentials.
"""

from datetime import UTC, datetime
import errno
import inspect
import os
from pathlib import Path
import posixpath
from typing import Any, ClassVar

import pytest


pytest.importorskip("daytona")

import daytona
from daytona.v2 import AsyncFileSystemService, FileInfo, ListResult, ProcessResult
from daytona.v2.errors import (
    BadRequestError,
    FileNotFoundError as DaytonaFileNotFoundError,
    ForbiddenError,
    RequestTimeoutError,
)

from upathtools.async_ops import is_loop_bound
from upathtools.filesystems import DaytonaFS


MTIME = datetime(2026, 12, 1, 12, 0, tzinfo=UTC)


class FakeFs:
    """In-memory stand-in for `daytona.v2.AsyncFileSystemService`."""

    def __init__(self) -> None:
        self.files: dict[str, bytes] = {}
        self.dirs: set[str] = {"/"}
        self.modes: dict[str, str] = {}
        self.calls: list[tuple[str, Any]] = []
        self.list_error: Exception | None = None
        self.denied: set[str] = set()

    def _check(self, path: str) -> None:
        if not path.startswith("/"):
            raise BadRequestError(f"path must be absolute: {path}")
        if path in self.denied:
            raise ForbiddenError(f"access denied: {path}", code="FILE_ACCESS_DENIED")

    def _add_parents(self, path: str) -> None:
        parent = posixpath.dirname(path)
        while parent not in self.dirs:
            self.dirs.add(parent)
            parent = posixpath.dirname(parent)

    def _file_info(self, path: str) -> FileInfo:
        is_dir = path in self.dirs
        if not is_dir and path not in self.files:
            raise DaytonaFileNotFoundError(f"file not found: {path}", code="FILE_NOT_FOUND")
        permissions = self.modes.get(path, "0755" if is_dir else "0644")
        bits = int(permissions, 8)
        symbolic = "".join(c if bits & (1 << (8 - i)) else "-" for i, c in enumerate("rwxrwxrwx"))
        return FileInfo(
            name=posixpath.basename(path) or "/",
            path=path,
            size=0 if is_dir else len(self.files[path]),
            is_dir=is_dir,
            mode=("d" if is_dir else "-") + symbolic,
            permissions=permissions,
            owner="daytona",
            group="daytona",
            modified_at=MTIME,
            mod_time="2026-12-01 12:00:00 +0000 UTC",
        )

    def _children(self, path: str) -> list[str]:
        prefix = path.rstrip("/") + "/"
        names = {p for p in self.files.keys() | self.dirs if p.startswith(prefix) and p != path}
        return sorted(names)

    async def read_bytes(self, path: str, /, *, max_response_bytes: int | None = None) -> bytes:
        self._check(path)
        if path in self.dirs:
            raise BadRequestError(f"read {path}: is a directory")
        self._file_info(path)
        return self.files[path]

    async def write_bytes(self, path: str, content: Any, /, *, atomic: bool = False) -> None:
        self._check(path)
        self._add_parents(path)
        self.files[path] = bytes(content)

    async def upload_file(
        self,
        local_path: str | os.PathLike[str],
        remote_path: str,
        /,
        *,
        on_progress: Any = None,
        cancel: Any = None,
        atomic: bool = False,
    ) -> None:
        self.calls.append(("upload_file", (local_path, remote_path)))
        await self.write_bytes(remote_path, Path(local_path).read_bytes())

    async def download_file(
        self,
        remote_path: str,
        local_path: str | os.PathLike[str],
        /,
        *,
        on_progress: Any = None,
        cancel: Any = None,
    ) -> None:
        self.calls.append(("download_file", (remote_path, local_path)))
        Path(local_path).write_bytes(await self.read_bytes(remote_path))

    async def list(self, path: str, /, *, depth: int | None = None) -> ListResult[FileInfo]:
        self.calls.append(("list", (path, depth)))
        self._check(path)
        if self.list_error is not None:
            raise self.list_error
        if path in self.files:
            raise BadRequestError(f"list {path}: not a directory")
        self._file_info(path)
        base_depth = path.rstrip("/").count("/")
        items = [
            self._file_info(p)
            for p in self._children(path)
            if p.count("/") - base_depth <= (depth or 1)
        ]
        return ListResult(items=items)

    async def stat(self, path: str, /) -> FileInfo:
        self._check(path)
        return self._file_info(path)

    async def mkdir(self, path: str, /, *, mode: str = "0755") -> None:
        self._check(path)
        self._add_parents(path)
        self.dirs.add(path)

    async def remove(
        self, path: str, /, *, recursive: bool = False, timeout: float | None = None
    ) -> None:
        self.calls.append(("remove", (path, recursive)))
        self._check(path)
        self._file_info(path)
        children = self._children(path)
        if children and not recursive:
            raise BadRequestError(f"remove {path}: directory not empty")
        for p in [path, *children]:
            self.files.pop(p, None)
            self.dirs.discard(p)

    async def move(self, source: str, destination: str, /, *, timeout: float | None = None) -> None:
        self.calls.append(("move", (source, destination)))
        self._check(source)
        self._file_info(source)
        for p in [source, *self._children(source)]:
            new = destination + p[len(source) :]
            if p in self.dirs:
                self.dirs.discard(p)
                self.dirs.add(new)
            else:
                self.files[new] = self.files.pop(p)

    async def chmod(
        self,
        path: str,
        /,
        *,
        mode: str | None = None,
        owner: str | None = None,
        group: str | None = None,
        timeout: float | None = None,
    ) -> None:
        self._check(path)
        self._file_info(path)
        assert mode is not None
        self.modes[path] = mode.zfill(4)


class FakeProcess:
    """Stand-in for `daytona.v2.AsyncProcessService.run`."""

    def __init__(self) -> None:
        self.stdout = ""
        self.commands: list[str | None] = []

    async def run(self, command: str | None = None, **kwargs: Any) -> ProcessResult:
        self.commands.append(command)
        return ProcessResult(process_id="proc-1", reason="exited", exit_code=1, stdout=self.stdout)


class FakeSandbox:
    """Stand-in for `daytona.v2.AsyncSandbox`."""

    def __init__(self, sandbox_id: str = "sbx_123", state: str = "started") -> None:
        self.id = sandbox_id
        self.state = state
        self.fs = FakeFs()
        self.process = FakeProcess()
        self.deleted = False
        self.waited = False

    async def wait(self, *, until: str = "started", timeout: float = 60) -> FakeSandbox:
        self.waited = True
        self.state = until
        return self

    async def delete(self, *, timeout: float = 60) -> None:
        self.deleted = True


class FakeV2Client:
    """Stand-in for `AsyncDaytona().v2` (`get`, `create`)."""

    def __init__(self) -> None:
        self.sandboxes: dict[str, FakeSandbox] = {"sbx_existing": FakeSandbox("sbx_existing")}
        self.created: list[FakeSandbox] = []

    async def get(self, sandbox_id: str, /, **_: Any) -> FakeSandbox:
        return self.sandboxes[sandbox_id]

    async def create(self, image: str | None = None, /, **_: Any) -> FakeSandbox:
        sandbox = FakeSandbox(f"sbx_new{len(self.created)}", state="starting")
        self.created.append(sandbox)
        return sandbox


class FakeDaytona:
    """Stand-in for `daytona.AsyncDaytona` (the root client)."""

    instances: ClassVar[list[FakeDaytona]] = []

    def __init__(self, config: Any = None) -> None:
        self.config = config
        self.v2 = FakeV2Client()
        self.closed = False
        FakeDaytona.instances.append(self)

    async def close(self) -> None:
        self.closed = True


@pytest.fixture
def fake_client(monkeypatch: pytest.MonkeyPatch) -> type[FakeDaytona]:
    FakeDaytona.instances = []
    monkeypatch.setattr(daytona, "AsyncDaytona", FakeDaytona)
    return FakeDaytona


@pytest.fixture
def sandbox() -> FakeSandbox:
    sandbox = FakeSandbox()
    sandbox.fs.dirs |= {"/work", "/work/src", "/work/src/pkg"}
    sandbox.fs.files.update({
        "/work/readme.md": b"# Readme\n",
        "/work/src/main.py": b"print('hi')\n",
        "/work/src/pkg/mod.py": b"x = 1\n",
    })
    return sandbox


@pytest.fixture
def fs(sandbox: FakeSandbox) -> DaytonaFS:
    return DaytonaFS(sandbox=sandbox, asynchronous=True)


@pytest.mark.parametrize(
    "method",
    [
        "read_bytes",
        "write_bytes",
        "upload_file",
        "download_file",
        "list",
        "stat",
        "mkdir",
        "remove",
        "move",
        "chmod",
    ],
)
def test_fakes_follow_sdk_signatures(method: str) -> None:
    """The fake file-system service takes the same parameters as the SDK's."""

    def shape(func: Any) -> list[tuple[str, Any]]:
        params = inspect.signature(func).parameters.values()
        return [(p.name, p.kind) for p in params if p.name != "self"]

    assert shape(getattr(FakeFs, method)) == shape(getattr(AsyncFileSystemService, method))


# --- sandbox ownership ---


async def test_given_sandbox_is_used_and_kept(sandbox: FakeSandbox, fake_client) -> None:
    fs = DaytonaFS(sandbox=sandbox)
    assert fs._sandbox_id == "sbx_123"
    assert await fs._cat_file("/work/readme.md") == b"# Readme\n"
    await fs.close_session()
    assert not sandbox.deleted
    assert fake_client.instances == []  # no client created, none closed
    assert await fs._exists("/work/readme.md")  # still usable


def test_sandbox_and_sandbox_id_are_exclusive(sandbox: FakeSandbox) -> None:
    with pytest.raises(ValueError, match="either"):
        DaytonaFS("sbx_1", sandbox=sandbox)


async def test_connect_by_id_keeps_sandbox_and_closes_client(fake_client) -> None:
    fs = DaytonaFS("sbx_existing", api_key="key")
    await fs.set_session()
    client = fake_client.instances[0]
    assert client.config.api_key == "key"
    sandbox = client.v2.sandboxes["sbx_existing"]
    assert fs._sandbox is sandbox
    await fs.close_session()
    assert client.closed
    assert not sandbox.deleted
    assert fs._sandbox is None
    assert fs._sandbox_id == "sbx_existing"
    await fs.set_session()  # reconnects through a fresh client
    assert len(fake_client.instances) == 2  # noqa: PLR2004


async def test_without_id_creates_waits_and_deletes(fake_client) -> None:
    fs = DaytonaFS()
    await fs.set_session()
    client = fake_client.instances[0]
    assert client.config is None  # the SDK reads DAYTONA_API_KEY itself
    created = client.v2.created[0]
    assert created.waited
    assert fs._sandbox_id == created.id
    await fs.close_session()
    assert created.deleted
    assert client.closed
    assert fs._sandbox is None
    assert fs._sandbox_id is None


async def test_sandbox_that_never_starts_is_deleted(
    fake_client, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def wait_times_out(self: FakeSandbox, **_: Any) -> FakeSandbox:
        raise RequestTimeoutError("sandbox did not reach started")

    monkeypatch.setattr(FakeSandbox, "wait", wait_times_out)
    fs = DaytonaFS()
    with pytest.raises(RequestTimeoutError):
        await fs.set_session()
    created = fake_client.instances[0].v2.created[0]
    assert created.deleted
    assert fs._sandbox is None
    assert fs._sandbox_id is None


def test_url_kwargs() -> None:
    assert DaytonaFS._get_kwargs_from_urls("daytona://sbx_abc") == {"sandbox_id": "sbx_abc"}


def test_loop_bound(sandbox: FakeSandbox) -> None:
    assert is_loop_bound(DaytonaFS(sandbox=sandbox))


# --- reading and writing ---


async def test_pipe_and_cat(fs: DaytonaFS) -> None:
    await fs._pipe_file("/work/new.bin", bytes(range(256)))
    assert await fs._cat_file("/work/new.bin") == bytes(range(256))
    assert await fs._cat_file("/work/new.bin", start=10, end=13) == bytes([10, 11, 12])
    assert await fs._cat_file("/work/new.bin", start=250) == bytes(range(250, 256))
    assert await fs._cat_file("/work/new.bin", end=0) == b""


async def test_pipe_create_mode(fs: DaytonaFS) -> None:
    with pytest.raises(FileExistsError):
        await fs._pipe_file("/work/readme.md", b"x", mode="create")
    await fs._pipe_file("/work/fresh.txt", b"x", mode="create")
    assert await fs._cat_file("/work/fresh.txt") == b"x"


async def test_cat_errors(fs: DaytonaFS, sandbox: FakeSandbox) -> None:
    with pytest.raises(FileNotFoundError):
        await fs._cat_file("/work/missing.txt")
    with pytest.raises(IsADirectoryError):
        await fs._cat_file("/work/src")
    sandbox.fs.denied.add("/work/readme.md")
    with pytest.raises(PermissionError):
        await fs._cat_file("/work/readme.md")


async def test_put_and_get_file(fs: DaytonaFS, sandbox: FakeSandbox, tmp_path: Path) -> None:
    local = tmp_path / "up.txt"
    local.write_bytes(b"upload")
    await fs._put_file(str(local), "/work/up.txt")
    assert sandbox.fs.files["/work/up.txt"] == b"upload"
    target = tmp_path / "down.txt"
    await fs._get_file("/work/up.txt", str(target))
    assert target.read_bytes() == b"upload"
    assert [name for name, _ in sandbox.fs.calls] == ["upload_file", "download_file"]


# --- metadata ---


async def test_info_fields(fs: DaytonaFS) -> None:
    info = await fs._info("/work/readme.md")
    assert info == {
        "name": "/work/readme.md",
        "size": 9,
        "type": "file",
        "mtime": MTIME.timestamp(),
        "mode": 0o644,
        "permissions": "-rw-r--r--",
        "owner": "daytona",
        "group": "daytona",
    }
    assert (await fs._info("/work/src/"))["type"] == "directory"
    with pytest.raises(FileNotFoundError):
        await fs._info("/nope")


async def test_predicates(fs: DaytonaFS) -> None:
    assert await fs._exists("/work/readme.md")
    assert not await fs._exists("/work/missing")
    assert await fs._isfile("/work/readme.md")
    assert not await fs._isfile("/work/src")
    assert await fs._isdir("/work/src")
    assert not await fs._isdir("/work/readme.md")
    assert not await fs._isdir("/work/missing")
    assert await fs._size("/work/readme.md") == 9  # noqa: PLR2004
    assert await fs._modified("/work/readme.md") == MTIME.timestamp()


async def test_exists_raises_other_errors(fs: DaytonaFS, sandbox: FakeSandbox) -> None:
    sandbox.fs.denied.add("/work/secret")
    with pytest.raises(PermissionError):
        await fs._exists("/work/secret")


async def test_ls(fs: DaytonaFS) -> None:
    infos = await fs._ls("/work")
    assert [(i["name"], i["type"]) for i in infos] == [
        ("/work/readme.md", "file"),
        ("/work/src", "directory"),
    ]
    assert await fs._ls("/work/", detail=False) == ["/work/readme.md", "/work/src"]
    assert await fs._ls("/work/readme.md", detail=False) == ["/work/readme.md"]
    with pytest.raises(FileNotFoundError):
        await fs._ls("/missing")


async def test_chmod(fs: DaytonaFS, sandbox: FakeSandbox) -> None:
    await fs._chmod("/work/readme.md", 0o100755)
    assert sandbox.fs.modes["/work/readme.md"] == "0755"
    assert (await fs._info("/work/readme.md"))["mode"] == 0o755  # noqa: PLR2004


# --- directories, removal, moves ---


async def test_mkdir(fs: DaytonaFS) -> None:
    await fs._mkdir("/work/a/b/c")
    assert await fs._isdir("/work/a/b")
    with pytest.raises(FileNotFoundError):
        await fs._mkdir("/work/x/y", create_parents=False)
    await fs._mkdir("/work/x", create_parents=False)
    assert await fs._isdir("/work/x")


async def test_makedirs(fs: DaytonaFS) -> None:
    with pytest.raises(FileExistsError):
        await fs._makedirs("/work/src")
    await fs._makedirs("/work/src", exist_ok=True)
    await fs._makedirs("/work/d/e")
    assert await fs._isdir("/work/d/e")


async def test_rm_file(fs: DaytonaFS) -> None:
    await fs._rm_file("/work/readme.md")
    assert not await fs._exists("/work/readme.md")
    with pytest.raises(FileNotFoundError):
        await fs._rm_file("/work/readme.md")


async def test_rm_recursive_is_one_request(fs: DaytonaFS, sandbox: FakeSandbox) -> None:
    await fs._rm("/work/src", recursive=True)
    assert not await fs._exists("/work/src/pkg/mod.py")
    assert ("remove", ("/work/src", True)) in sandbox.fs.calls
    assert [c for c in sandbox.fs.calls if c[0] == "remove"] == [("remove", ("/work/src", True))]
    with pytest.raises(FileNotFoundError):
        await fs._rm("/work/src", recursive=True)


async def test_rm_with_maxdepth_walks(fs: DaytonaFS) -> None:
    await fs._rm("/work/src", recursive=True, maxdepth=5)
    assert not await fs._exists("/work/src")


async def test_rmdir(fs: DaytonaFS) -> None:
    with pytest.raises(OSError) as exc_info:  # noqa: PT011
        await fs._rmdir("/work/src")
    assert exc_info.value.errno == errno.ENOTEMPTY
    with pytest.raises(NotADirectoryError):
        await fs._rmdir("/work/readme.md")
    await fs._mkdir("/work/empty")
    await fs._rmdir("/work/empty")
    assert not await fs._exists("/work/empty")


async def test_mv(fs: DaytonaFS, sandbox: FakeSandbox) -> None:
    await fs._mv_file("/work/readme.md", "/work/README.md")
    assert sandbox.fs.files["/work/README.md"] == b"# Readme\n"
    await fs._mv("/work/src", "/work/lib")
    assert await fs._cat_file("/work/lib/pkg/mod.py") == b"x = 1\n"
    with pytest.raises(FileNotFoundError):
        await fs._mv("/work/src", "/work/other")


async def test_cp_file(fs: DaytonaFS, sandbox: FakeSandbox) -> None:
    await fs._cp_file("/work/readme.md", "/work/copy.md")
    assert sandbox.fs.files["/work/copy.md"] == b"# Readme\n"
    await fs._cp_file("/work/src", "/work/src2")
    assert await fs._isdir("/work/src2")


# --- find, glob, grep ---


async def test_find_uses_one_recursive_listing(fs: DaytonaFS, sandbox: FakeSandbox) -> None:
    assert await fs._find("/work") == [
        "/work/readme.md",
        "/work/src/main.py",
        "/work/src/pkg/mod.py",
    ]
    assert sandbox.fs.calls == [("list", ("/work", 32))]
    assert await fs._find("/work", withdirs=True) == [
        "/work",
        "/work/readme.md",
        "/work/src",
        "/work/src/main.py",
        "/work/src/pkg",
        "/work/src/pkg/mod.py",
    ]
    assert await fs._find("/work", maxdepth=2) == ["/work/readme.md", "/work/src/main.py"]
    detail = await fs._find("/work/src", detail=True)
    assert detail["/work/src/main.py"]["size"] == 12  # noqa: PLR2004


async def test_find_file_and_missing(fs: DaytonaFS) -> None:
    assert await fs._find("/work/readme.md") == ["/work/readme.md"]
    assert await fs._find("/missing") == []


async def test_find_falls_back_to_walk(fs: DaytonaFS, sandbox: FakeSandbox) -> None:
    sandbox.fs.list_error = BadRequestError("listing exceeds 10000 entries")
    with pytest.raises(OSError, match="10000"):
        await fs._ls("/work")
    sandbox.fs.list_error = None
    original_list = sandbox.fs.list

    async def list_refusing_depth(path: str, /, *, depth: int | None = None) -> Any:
        if depth is not None:
            raise BadRequestError("listing exceeds 10000 entries")
        return await original_list(path)

    sandbox.fs.list = list_refusing_depth  # ty: ignore[invalid-assignment]
    assert await fs._find("/work") == [
        "/work/readme.md",
        "/work/src/main.py",
        "/work/src/pkg/mod.py",
    ]


async def test_find_raises_other_errors(fs: DaytonaFS, sandbox: FakeSandbox) -> None:
    sandbox.fs.list_error = ForbiddenError("denied", code="FILE_ACCESS_DENIED")
    with pytest.raises(PermissionError):
        await fs._find("/work")


async def test_glob(fs: DaytonaFS) -> None:
    assert await fs._glob("/work/**/*.py") == ["/work/src/main.py", "/work/src/pkg/mod.py"]
    assert await fs._glob("/work/src/*.py") == ["/work/src/main.py"]
    assert await fs._glob("/work/*") == ["/work/readme.md", "/work/src"]
    assert await fs._glob("/work/readme.md") == ["/work/readme.md"]


async def test_grep_runs_search_in_sandbox(fs: DaytonaFS, sandbox: FakeSandbox) -> None:
    sandbox.process.stdout = "__upathtools_grep__\n/work/src/main.py\x001:print('hi')\n"
    matches = await fs._grep("/work", "print", max_count=5)
    assert [(m.path, m.line_number, m.text) for m in matches] == [
        ("/work/src/main.py", 1, "print('hi')")
    ]
    command = sandbox.process.commands[0]
    assert command is not None
    assert "print" in command
    assert "/work" in command


def test_sync_api(sandbox: FakeSandbox) -> None:
    fs = DaytonaFS(sandbox=sandbox)
    fs.pipe_file("/work/sync.txt", b"sync")
    assert fs.cat_file("/work/sync.txt") == b"sync"
    assert fs.exists("/work/sync.txt")
    fs.rm("/work/sync.txt")
    assert not fs.exists("/work/sync.txt")


# --- integration (needs DAYTONA_API_KEY or DAYTONA_JWT_TOKEN) ---

needs_credentials = pytest.mark.skipif(
    not (os.environ.get("DAYTONA_API_KEY") or os.environ.get("DAYTONA_JWT_TOKEN")),
    reason="needs Daytona credentials",
)


@pytest.fixture(scope="session")
async def shared_daytona_fs():
    """Create shared Daytona filesystem instance for all tests."""
    fs = DaytonaFS()
    await fs.set_session()
    yield fs
    await fs.close_session()


@pytest.mark.integration
@needs_credentials
async def test_daytona_session_management():
    """Test session creation and cleanup."""
    fs = DaytonaFS()
    assert not fs._session_started
    await fs.set_session()
    assert fs._session_started
    assert fs._sandbox is not None
    await fs.close_session()
    assert not fs._session_started
    assert fs._sandbox is None


@pytest.mark.integration
@needs_credentials
async def test_daytona_file_crud_operations(shared_daytona_fs):
    """Test file create, read, update, delete operations."""
    test_file = "/tmp/test_file.txt"
    content = b"Hello, Daytona!"
    await shared_daytona_fs._pipe_file(test_file, content)
    assert await shared_daytona_fs._exists(test_file)
    assert await shared_daytona_fs._isfile(test_file)
    assert not await shared_daytona_fs._isdir(test_file)
    assert await shared_daytona_fs._cat_file(test_file) == content
    new_content = b"Updated content"
    await shared_daytona_fs._pipe_file(test_file, new_content)
    assert await shared_daytona_fs._cat_file(test_file) == new_content
    assert await shared_daytona_fs._size(test_file) == len(new_content)
    assert isinstance(await shared_daytona_fs._modified(test_file), float)
    await shared_daytona_fs._rm(test_file)
    assert not await shared_daytona_fs._exists(test_file)


@pytest.mark.integration
@needs_credentials
async def test_daytona_directory_operations(shared_daytona_fs):
    """Test directory create, list, find, delete operations."""
    test_dir = "/tmp/test_directory"
    await shared_daytona_fs._mkdir(test_dir)
    assert await shared_daytona_fs._isdir(test_dir)
    test_file = f"{test_dir}/nested/file.txt"
    await shared_daytona_fs._mkdir(f"{test_dir}/nested")
    await shared_daytona_fs._pipe_file(test_file, b"nested content")
    items = await shared_daytona_fs._ls(test_dir, detail=True)
    assert [item["name"] for item in items] == [f"{test_dir}/nested"]
    assert await shared_daytona_fs._find(test_dir) == [test_file]
    assert await shared_daytona_fs._glob(f"{test_dir}/**/*.txt") == [test_file]
    await shared_daytona_fs._rm(test_dir, recursive=True)
    assert not await shared_daytona_fs._exists(test_dir)


@pytest.mark.integration
@needs_credentials
async def test_daytona_errors_and_content(shared_daytona_fs):
    """Test error mapping, partial reads and binary content."""
    with pytest.raises(FileNotFoundError):
        await shared_daytona_fs._cat_file("/tmp/nonexistent.txt")
    with pytest.raises(FileNotFoundError):
        await shared_daytona_fs._rm("/tmp/nonexistent.txt")
    binary_file = "/tmp/binary.bin"
    await shared_daytona_fs._pipe_file(binary_file, bytes(range(256)))
    assert await shared_daytona_fs._cat_file(binary_file) == bytes(range(256))
    assert await shared_daytona_fs._cat_file(binary_file, start=0, end=5) == bytes(range(5))
    await shared_daytona_fs._rm(binary_file)


@pytest.mark.integration
@needs_credentials
async def test_daytona_existing_sandbox_connection(shared_daytona_fs):
    """Connect by ID and by handle: neither deletes the sandbox."""
    test_file = "/tmp/shared_file.txt"
    await shared_daytona_fs._pipe_file(test_file, b"Shared content")
    by_id = DaytonaFS(shared_daytona_fs._sandbox_id)
    assert await by_id._cat_file(test_file) == b"Shared content"
    await by_id.close_session()
    by_handle = DaytonaFS(sandbox=await shared_daytona_fs._get_sandbox())
    assert await by_handle._exists(test_file)
    await by_handle.close_session()
    await shared_daytona_fs._rm(test_file)


@pytest.mark.integration
@needs_credentials
async def test_daytona_script_execution_workflow(shared_daytona_fs):
    """Write a script, run it in the sandbox, read its output and grep it."""
    script_path = "/tmp/test_script.py"
    output_path = "/tmp/output.txt"
    script = f"open({output_path!r}, 'w').write('Script executed!\\n')\n"
    await shared_daytona_fs._pipe_file(script_path, script.encode())
    sandbox = await shared_daytona_fs._get_sandbox()
    await sandbox.process.run(f"python3 {script_path}")
    assert b"Script executed!" in await shared_daytona_fs._cat_file(output_path)
    matches = await shared_daytona_fs._grep("/tmp", "Script exec")
    assert any(m.path == output_path for m in matches)
    await shared_daytona_fs._rm([script_path, output_path])


if __name__ == "__main__":
    pytest.main(["-v", __file__, "-m", "integration"])
