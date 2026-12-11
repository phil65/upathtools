"""SRTFS: the srt settings it runs its commands with."""

import json
from pathlib import Path
import sys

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
