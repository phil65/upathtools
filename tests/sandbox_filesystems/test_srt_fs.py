"""SRTFS: the srt settings it runs its commands with."""

import json
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile

import pytest

from upathtools.filesystems.sandbox_filesystems.srt_fs import SRTFS


def test_settings_file_is_write_protected_in_the_sandbox() -> None:
    """Srt re-reads the settings for each command: sandboxed code must not rewrite them."""
    fs = SRTFS(allow_write=[".", "/tmp"], deny_write=[".env"], skip_instance_cache=True)
    path = fs._get_settings_file()
    try:
        settings = json.loads(path.read_text())
        assert settings["filesystem"]["denyWrite"] == [".env", str(path)]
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
        await fs._run_command(f"echo '{{}}' > {path}; rm -f {path}")
        assert path.read_text() == before
    finally:
        path.unlink(missing_ok=True)
