"""DelegatingFileSystem drops parsed views when the underlying file changes."""

from typing import Any

import fsspec
import pytest

from upathtools.filesystems.delegating_fs import DelegatingFileSystem


def _memory():
    fs = fsspec.filesystem("memory", skip_instance_cache=True)
    fs.store = {}
    fs.pseudo_dirs = [""]
    return fs


async def _sections(fs: DelegatingFileSystem, path: str) -> list[str]:
    return sorted(e.rsplit("::", 1)[-1] for e in await fs._ls(path + "::", detail=False))


async def test_rewrite_invalidates_parsed_view() -> None:
    fs = DelegatingFileSystem(_memory())
    await fs._pipe_file("/doc.md", b"# Intro\nold text\n")
    assert await _sections(fs, "/doc.md") == ["Intro"]
    await fs._pipe_file("/doc.md", b"# Intro\nnew text\n\n# Added\nmore\n")
    assert await _sections(fs, "/doc.md") == ["Added", "Intro"]


async def test_copy_target_and_recursive_rm_invalidate() -> None:
    fs = DelegatingFileSystem(_memory())
    await fs._pipe_file("/a.md", b"# A\n")
    await fs._pipe_file("/dir/b.md", b"# B\n")
    assert await _sections(fs, "/dir/b.md") == ["B"]
    await fs._cp_file("/a.md", "/dir/b.md")
    assert await _sections(fs, "/dir/b.md") == ["A"]
    await fs._rm("/dir", recursive=True)
    await fs._pipe_file("/dir/b.md", b"# C\n")
    assert await _sections(fs, "/dir/b.md") == ["C"]


@pytest.mark.parametrize("operation", ["pipe", "copy", "rm", "rm recursive"])
async def test_read_during_a_change(operation: str) -> None:
    """The view that a reader gets while the file is being changed isn't kept."""
    fs = DelegatingFileSystem(_memory())
    await fs._pipe_file("/dir/doc.md", b"# Old\n")
    await fs._pipe_file("/new.md", b"# New\n")
    method, args, kwargs = {
        "pipe": ("_pipe_file", ("/dir/doc.md", b"# New\n"), {}),
        "copy": ("_cp_file", ("/new.md", "/dir/doc.md"), {}),
        "rm": ("_rm_file", ("/dir/doc.md",), {}),
        "rm recursive": ("_rm", ("/dir",), {"recursive": True}),
    }[operation]
    inner = getattr(fs.fs, method)

    async def read_first(*args: Any, **kwargs: Any) -> None:
        assert await _sections(fs, "/dir/doc.md") == ["Old"]
        await inner(*args, **kwargs)

    setattr(fs.fs, method, read_first)
    await getattr(fs, method)(*args, **kwargs)
    if operation.startswith("rm"):
        with pytest.raises(FileNotFoundError):
            await _sections(fs, "/dir/doc.md")
    else:
        assert await _sections(fs, "/dir/doc.md") == ["New"]


async def test_read_that_ends_after_a_change() -> None:
    fs = DelegatingFileSystem(_memory())
    await fs._pipe_file("/doc.md", b"# Old\n")
    inner = fs.fs._cat_file

    async def write_after_reading(path: str, **kwargs: Any) -> bytes:
        content = await inner(path, **kwargs)
        fs.fs._cat_file = inner
        await fs._pipe_file(path, b"# New\n")
        return content

    fs.fs._cat_file = write_after_reading
    assert await _sections(fs, "/doc.md") == ["Old"]
    assert await _sections(fs, "/doc.md") == ["New"]
    view = await fs._get_file_fs("/doc.md")
    assert await fs._get_file_fs("/doc.md") is view
