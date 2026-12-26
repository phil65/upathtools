"""SRTFS: the srt settings it runs its commands with."""

import asyncio
import contextlib
import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import tempfile
from typing import Any

import pytest

from upathtools.async_helpers import sync
from upathtools.async_ops import get_async_fs
from upathtools.filesystems.sandbox_filesystems.srt_fs import SRTFS, write_srt_settings


def test_settings_file_is_write_protected_in_the_sandbox() -> None:
    """Srt re-reads the settings for each command: sandboxed code must not rewrite them."""
    fs = SRTFS(allow_write=[".", "/tmp"], deny_write=[".env"], skip_instance_cache=True)
    path = fs._get_settings_file()
    try:
        settings = json.loads(path.read_text())
        assert settings["filesystem"]["denyWrite"] == [".env", str(path.parent)]
        assert settings["filesystem"]["allowWrite"] == [".", "/tmp"]
    finally:
        path.unlink()


@pytest.mark.skipif(sys.platform != "linux", reason="counts /proc/self/fd")
def test_settings_file_does_not_leak_a_descriptor() -> None:
    fds = Path("/proc/self/fd")
    fs = SRTFS(skip_instance_cache=True)
    before = len(list(fds.iterdir()))
    path = fs._get_settings_file()
    try:
        assert len(list(fds.iterdir())) == before
    finally:
        path.unlink()


@pytest.mark.skipif(sys.platform == "win32", reason="symlinks need privileges on Windows")
def test_settings_path_has_no_symlinks(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Sandboxed code could swap a symlink in the path and so replace the policy."""
    real = tmp_path / "real"
    real.mkdir()
    link = tmp_path / "link"
    link.symlink_to(real)
    monkeypatch.setattr("tempfile.tempdir", str(link))
    path = SRTFS(skip_instance_cache=True)._get_settings_file()
    assert path.parent.parent == real.resolve()


def test_all_settings_files_are_in_one_protected_directory(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("tempfile.tempdir", str(tmp_path))
    settings = {"filesystem": {"allowWrite": ["."], "denyWrite": [".env"]}}
    first, second = write_srt_settings(settings), write_srt_settings(settings)
    assert first != second
    assert first.parent == second.parent
    for path in (first, second):
        written = json.loads(path.read_text())
        assert written["filesystem"]["denyWrite"] == [".env", str(path.parent)]
    assert settings["filesystem"]["denyWrite"] == [".env"]


@pytest.mark.skipif(sys.platform == "win32", reason="POSIX modes and owners")
def test_settings_directory_is_private(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("tempfile.tempdir", str(tmp_path))
    directory = write_srt_settings({}).parent
    assert directory.stat().st_mode & 0o777 == 0o700  # noqa: PLR2004
    directory.chmod(0o777)
    write_srt_settings({})
    assert directory.stat().st_mode & 0o777 == 0o700  # noqa: PLR2004


@pytest.mark.skipif(sys.platform == "win32", reason="POSIX modes and owners")
@pytest.mark.parametrize("exists", [True, False])
def test_settings_directory_must_not_be_a_symlink(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, exists: bool
) -> None:
    """Someone else can create the (predictable) name in a shared temp directory first."""
    monkeypatch.setattr("tempfile.tempdir", str(tmp_path))
    path = write_srt_settings({})
    path.unlink()
    path.parent.rmdir()
    if exists:
        (tmp_path / "elsewhere").mkdir()
    path.parent.symlink_to(tmp_path / "elsewhere")
    with pytest.raises(PermissionError):
        write_srt_settings({})


@pytest.mark.parametrize(
    ("options", "expected"),
    [({}, ["."]), ({"allow_write": []}, []), ({"allow_write": ["/a"]}, ["/a"])],
)
def test_empty_allow_write_stays_empty(options: dict[str, Any], expected: list[str]) -> None:
    from upathtools_config import SRTFilesystemConfig

    configured = SRTFilesystemConfig(**options).create_fs()
    for fs in (SRTFS(**options, skip_instance_cache=True), configured):
        assert isinstance(fs, SRTFS)
        path = fs._get_settings_file()
        try:
            assert json.loads(path.read_text())["filesystem"]["allowWrite"] == expected
        finally:
            path.unlink()


@pytest.mark.skipif(sys.platform == "win32", reason="needs a POSIX shell")
async def test_working_directory(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Of srt, which resolves relative rules against it, and of the command."""
    from upathtools_config import SRTFilesystemConfig

    program = tmp_path / "bin/srt"  # runs `srt --settings FILE -c COMMAND` unsandboxed
    program.parent.mkdir()
    program.write_text('#!/bin/sh\npwd -P\nexec sh -c "$4"\n')
    program.chmod(0o755)
    monkeypatch.setenv("PATH", f"{program.parent}:{os.environ['PATH']}")
    host, project = tmp_path / "host", tmp_path / "project"
    host.mkdir()
    project.mkdir()
    monkeypatch.chdir(tmp_path)
    default = SRTFS(asynchronous=True, skip_instance_cache=True)
    relative = SRTFS(cwd="project", asynchronous=True, skip_instance_cache=True)
    configured = SRTFilesystemConfig(cwd=str(project)).create_fs()
    assert isinstance(configured, SRTFS)
    monkeypatch.chdir(host)
    copy = await get_async_fs(relative.get_upath("/x"))
    assert isinstance(copy, SRTFS)
    assert copy is not relative
    monkeypatch.setenv("HOME", str(tmp_path))
    home = SRTFS(cwd="~/project", asynchronous=True, skip_instance_cache=True)
    for fs, folder in (
        (default, host),
        (relative, project),
        (copy, project),
        (configured, project),
        (home, project),
    ):
        stdout, _, _ = await fs._run_command("pwd -P")
        assert stdout.split() == [str(folder.resolve())] * 2


def _srt_works() -> bool:
    if not shutil.which("srt"):
        return False
    # Without the Unix socket filter srt also runs where nested user namespaces are restricted
    fs = SRTFS(allow_all_unix_sockets=True, skip_instance_cache=True)
    path = fs._get_settings_file()
    try:
        argv = ["srt", "--settings", str(path), "-c", "true"]
        return subprocess.run(argv, capture_output=True, timeout=20, check=False).returncode == 0
    except subprocess.TimeoutExpired:
        return False
    finally:
        path.unlink()


@pytest.mark.skipif(not _srt_works(), reason="srt not installed or not usable here")
async def test_sandboxed_command_cannot_rewrite_the_settings(tmp_path: Path) -> None:
    fs = SRTFS(
        allow_write=[".", tempfile.gettempdir()],
        allow_all_unix_sockets=True,
        skip_instance_cache=True,
        asynchronous=True,
    )
    path = fs._get_settings_file()
    try:
        before = path.read_text()
        await fs._pipe_file(str(tmp_path / "control"), b"ok")
        assert await fs._cat_file(str(tmp_path / "control")) == b"ok"
        await fs._run_command(f"echo '{{}}' > '{path}'; rm -f '{path}'")
        assert path.read_text() == before
    finally:
        path.unlink(missing_ok=True)


@pytest.mark.skipif(not _srt_works(), reason="srt not installed or not usable here")
async def test_rules_refer_to_the_working_directory(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    host, project = tmp_path / "host", tmp_path / "project"
    host.mkdir()
    (project / "secrets").mkdir(parents=True)
    (project / "secrets/key").write_text("KEY")
    monkeypatch.chdir(host)

    def make_fs(**options: Any) -> SRTFS:
        return SRTFS(
            cwd=project,
            allow_all_unix_sockets=True,
            asynchronous=True,
            skip_instance_cache=True,
            **options,
        )

    fs = make_fs(deny_read=["secrets"], deny_write=["fixed"])
    await fs._pipe_file("a.txt", b"relative")
    await fs._pipe_file(str(project / "b.txt"), b"absolute")
    assert (project / "a.txt").read_text() == "relative"
    assert await fs._cat_file("b.txt") == b"absolute"
    for path in (host / "c.txt", project / "fixed"):
        with pytest.raises(OSError, match="Failed to write"):
            await fs._pipe_file(str(path), b"x")
        assert not path.exists()
    with pytest.raises(OSError, match="key"):
        await fs._cat_file(str(project / "secrets/key"))
    read_only = make_fs(allow_write=[])
    with pytest.raises(OSError, match="Failed to write"):
        await read_only._pipe_file("d.txt", b"x")
    assert not (project / "d.txt").exists()
    assert await read_only._cat_file("a.txt") == b"relative"


@pytest.mark.skipif(not _srt_works(), reason="srt not installed or not usable here")
async def test_sandboxed_command_cannot_rewrite_another_ones_settings(tmp_path: Path) -> None:
    def make_fs() -> SRTFS:
        return SRTFS(
            allow_write=[".", tempfile.gettempdir()],
            allow_all_unix_sockets=True,
            skip_instance_cache=True,
            asynchronous=True,
        )

    fs, other = make_fs(), make_fs()
    path, own = other._get_settings_file(), fs._get_settings_file()
    try:
        before = path.read_text()
        control = tmp_path / "control"
        moved = f"{path.parent}-moved"
        await fs._run_command(
            f"echo ok > '{control}'; echo '{{}}' > '{path}'; rm -f '{path}'; "
            f"mv '{path.parent}' '{moved}'; touch '{path.parent}/new'"
        )
        assert control.read_text() == "ok\n"  # the command ran and may write to the temp directory
        assert path.read_text() == before
        assert not (path.parent / "new").exists()
    finally:
        path.unlink(missing_ok=True)
        own.unlink(missing_ok=True)


@pytest.fixture
def fake_srt(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A `srt` that runs `srt --settings FILE -c COMMAND` in another process, unsandboxed."""
    program = tmp_path / "bin/srt"
    program.parent.mkdir()
    program.write_text('#!/bin/sh\nsh -c "$4"\nexit $?\n')
    program.chmod(0o755)
    monkeypatch.setenv("PATH", f"{program.parent}:{os.environ['PATH']}")


def _is_running(pid: int) -> bool:
    """Whether the process exists and is no zombie (nobody may wait for orphans)."""
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    status = subprocess.run(["ps", "-o", "stat=", "-p", str(pid)], capture_output=True, check=False)
    return status.stdout.strip()[:1] not in (b"", b"Z")


@pytest.mark.skipif(sys.platform == "win32", reason="needs a POSIX shell")
@pytest.mark.usefixtures("fake_srt")
@pytest.mark.parametrize("cancel", [False, True])
async def test_unfinished_command_is_killed(tmp_path: Path, cancel: bool) -> None:
    """After a timeout, and when the caller's task is cancelled."""
    pid_file = tmp_path / "pid"
    command = f"echo $$ > {pid_file}.new; mv {pid_file}.new {pid_file}; sleep 600; echo late"
    fs = SRTFS(timeout=None if cancel else 3, asynchronous=True, skip_instance_cache=True)
    task = asyncio.create_task(fs._run_command(command))
    while not pid_file.exists():
        assert not task.done()
        await asyncio.sleep(0.02)
    pid = int(pid_file.read_text())
    if cancel:
        task.cancel()
    with pytest.raises(asyncio.CancelledError if cancel else TimeoutError):
        await task
    try:
        for _ in range(100):  # killed, but init may still have to remove it
            if not _is_running(pid):
                break
            await asyncio.sleep(0.05)
        assert not _is_running(pid)
    finally:
        with contextlib.suppress(ProcessLookupError):
            os.kill(pid, signal.SIGKILL)


@pytest.mark.skipif(sys.platform == "win32", reason="needs a POSIX shell")
@pytest.mark.usefixtures("fake_srt")
async def test_timeout_with_a_process_that_left_the_group(tmp_path: Path) -> None:
    """It can't be killed with the command, and still has the output open."""
    pid_file = tmp_path / "pid"
    script = tmp_path / "daemon.py"
    script.write_text(
        "import os, pathlib, sys, time\n"
        "os.setsid()\n"
        "pathlib.Path(sys.argv[1]).write_text(str(os.getpid()))\n"
        "time.sleep(600)\n"
    )
    fs = SRTFS(timeout=3, asynchronous=True, skip_instance_cache=True)
    command = f"'{sys.executable}' '{script}' '{pid_file}' & sleep 600"
    try:
        with pytest.raises(TimeoutError):
            async with asyncio.timeout(30) as limit:
                await fs._run_command(command)
        assert not limit.expired()
    finally:
        if pid_file.exists():
            os.kill(int(pid_file.read_text()), signal.SIGKILL)


@pytest.mark.skipif(sys.platform == "win32", reason="needs a POSIX shell")
@pytest.mark.usefixtures("fake_srt")
def test_finished_command() -> None:
    fs = SRTFS(timeout=30, skip_instance_cache=True)
    result = sync(fs.loop, fs._run_command, "echo out; echo err >&2; exit 3")
    assert result == ("out\n", "err\n", 3)
