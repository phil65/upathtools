"""CloudflareFS: the shell commands it sends, run with the local shell."""

import subprocess
import sys
from typing import TYPE_CHECKING

import pytest

from upathtools.filesystems import CloudflareFS


if TYPE_CHECKING:
    from pathlib import Path


pytestmark = pytest.mark.skipif(sys.platform == "win32", reason="needs a POSIX shell")


class _LocalFS(CloudflareFS):
    """Only `_exec`, which sends the command to the sandbox, is replaced."""

    async def _exec(self, command: str) -> tuple[str, str, int]:
        args = ["sh", "-c", command]
        result = subprocess.run(args, capture_output=True, text=True, check=False)
        return result.stdout, result.stderr, result.returncode


@pytest.fixture
def fs() -> CloudflareFS:
    return _LocalFS(base_url="http://unused")


def test_ls_names(fs: CloudflareFS, tmp_path: Path) -> None:
    names = ["notes.txt", "my notes.txt", "a  b", " leading", "trailing ", "a -> b", "total 5"]
    for name in names:
        (tmp_path / name).write_text(name)
    (tmp_path / "a dir").mkdir()
    (tmp_path / "a dir/x y").write_text("x")
    entries = {info["name"]: info for info in fs.ls(str(tmp_path))}
    assert sorted(entries) == sorted([f"{tmp_path}/{name}" for name in [*names, "a dir"]])
    for name in names:
        info = entries[f"{tmp_path}/{name}"]
        assert (info["type"], info["size"]) == ("file", len(name))
        assert info["permissions"].startswith("-rw")
    assert entries[f"{tmp_path}/a dir"]["type"] == "directory"
    assert f"{tmp_path}/a dir/x y" in fs.find(str(tmp_path))
    assert fs.ls(f"{tmp_path}/a dir/", detail=False) == [f"{tmp_path}/a dir/x y"]


def test_ls_links(fs: CloudflareFS, tmp_path: Path) -> None:
    (tmp_path / "sub").mkdir()
    (tmp_path / "link").symlink_to("/etc/hostname")
    (tmp_path / "my link").symlink_to("missing file")
    (tmp_path / "dirlink").symlink_to("sub")
    names = sorted(fs.ls(str(tmp_path), detail=False))
    assert names == [f"{tmp_path}/{name}" for name in ("dirlink", "link", "my link", "sub")]


@pytest.mark.skipif(sys.platform != "linux", reason="BSD ls shows device numbers differently")
def test_ls_device_files(fs: CloudflareFS) -> None:
    entries = {info["name"]: info for info in fs.ls("/dev")}
    assert entries["/dev/null"]["size"] == 0
