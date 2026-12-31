"""OverlayFileSystem: reads fall through the layers, writes go to the upper one."""

import pytest

from upathtools.filesystems import IsolatedMemoryFileSystem, OverlayFileSystem


@pytest.fixture
def layers() -> tuple[IsolatedMemoryFileSystem, IsolatedMemoryFileSystem]:
    upper, lower = IsolatedMemoryFileSystem(), IsolatedMemoryFileSystem()
    lower.pipe("/d/shared.txt", b"lower")
    lower.pipe("/d/lower_only.txt", b"lower only")
    upper.pipe("/d/shared.txt", b"upper")
    return upper, lower


async def test_reads_prefer_the_upper_layer(layers) -> None:
    upper, lower = layers
    fs = OverlayFileSystem([upper, lower])
    assert await fs._cat_file("/d/shared.txt") == b"upper"
    assert await fs._cat_file("/d/lower_only.txt") == b"lower only"
    assert (await fs._info("/d/lower_only.txt"))["layer"] == 1
    with pytest.raises(FileNotFoundError):
        await fs._cat_file("/d/missing.txt")


async def test_ls_merges_layers(layers) -> None:
    upper, lower = layers
    fs = OverlayFileSystem([upper, lower])
    listing = await fs._ls("/d", detail=True)
    assert {item["name"].rsplit("/", 1)[-1]: item["layer"] for item in listing} == {
        "shared.txt": 0,
        "lower_only.txt": 1,
    }
    with pytest.raises(FileNotFoundError):
        await fs._ls("/nope", detail=False)


async def test_writes_and_removals_touch_only_the_upper_layer(layers) -> None:
    upper, lower = layers
    fs = OverlayFileSystem([upper, lower])
    await fs._pipe_file("/d/new.txt", b"new")
    assert upper.cat_file("/d/new.txt") == b"new"
    assert not lower.exists("/d/new.txt")
    await fs._cp_file("/d/lower_only.txt", "/d/copy.txt")
    assert upper.cat_file("/d/copy.txt") == b"lower only"
    await fs._rm_file("/d/shared.txt")
    # No whiteouts: the lower layer's file shows through again
    assert await fs._cat_file("/d/shared.txt") == b"lower"
    assert lower.cat_file("/d/shared.txt") == b"lower"


@pytest.mark.parametrize("path", ["/d/shared.txt", "/d/lower_only.txt"])
async def test_exclusive_create_keeps_files_of_every_layer(layers, path) -> None:
    fs = OverlayFileSystem(layers)
    before = await fs._cat_file(path)
    with pytest.raises(FileExistsError):
        await fs._pipe_file(path, b"new", mode="create")
    assert await fs._cat_file(path) == before


async def test_exclusive_create_writes_new_files(layers) -> None:
    upper, lower = layers
    fs = OverlayFileSystem([upper, lower])
    await fs._pipe_file("/d/new.txt", b"new", mode="create")
    assert upper.cat("/d/new.txt") == b"new"
    assert not lower.exists("/d/new.txt")


async def test_exists_isdir_isfile_mkdir(layers) -> None:
    upper, lower = layers
    fs = OverlayFileSystem([upper, lower])
    assert await fs._exists("/d/lower_only.txt")
    assert await fs._isdir("/d")
    assert await fs._isfile("/d/lower_only.txt")
    assert not await fs._exists("/x")
    with pytest.raises(FileExistsError):
        await fs._mkdir("/d")
    await fs._mkdir("/x")
    assert upper.isdir("/x")


def test_layers_from_protocol_kwargs() -> None:
    fs = OverlayFileSystem(memory={})
    assert len(fs.layers) == 1
    with pytest.raises(ValueError, match="at least one"):
        OverlayFileSystem()


async def test_ls_preserves_leading_slash_for_local_layer(tmp_path, monkeypatch) -> None:
    """Regression test for #30: _ls must preserve leading slash so listed paths open."""
    from fsspec.implementations.local import LocalFileSystem

    srv = tmp_path / "srv"
    (srv / "sub").mkdir(parents=True)
    (srv / "g.txt").write_text("g")
    (srv / "sub" / "f.txt").write_text("f")
    cwd = tmp_path / "cwd"
    cwd.mkdir()
    monkeypatch.chdir(cwd)

    fs = OverlayFileSystem(filesystems=[IsolatedMemoryFileSystem(), LocalFileSystem()])
    srv_path = srv.as_posix()
    g_path = (srv / "g.txt").as_posix()
    f_path = (srv / "sub" / "f.txt").as_posix()
    names = await fs._ls(srv_path, detail=False)
    assert g_path in names
    assert await fs._cat_file(g_path) == b"g"

    found = sorted(await fs._find(srv_path))
    assert found == sorted([g_path, f_path])


async def test_write_into_directory_only_in_lower_layer(tmp_path) -> None:
    """Regression test for #31: pipe_file/cp_file create lower-layer parent dirs in upper."""
    scratch = tmp_path / "scratch"
    repo = tmp_path / "repo"
    scratch.mkdir()
    (repo / "src").mkdir(parents=True)
    (repo / "src" / "a.py").write_text("a")

    fs = OverlayFileSystem([str(scratch), str(repo)])
    assert await fs._isdir("src")

    await fs._pipe_file("src/a.py", b"updated")
    assert (scratch / "src" / "a.py").read_bytes() == b"updated"
    assert (repo / "src" / "a.py").read_text() == "a"

    await fs._pipe_file("src/n.py", b"new")
    assert (scratch / "src" / "n.py").read_bytes() == b"new"

    # Also test cp_file into a lower-only directory
    (repo / "other").mkdir()
    await fs._cp_file("src/a.py", "other/copy.py")
    assert (scratch / "other" / "copy.py").read_bytes() == b"updated"

    # Writing into a directory that exists in NO layer must still raise FileNotFoundError
    with pytest.raises(FileNotFoundError):
        await fs._pipe_file("missing_dir/x.py", b"nope")


@pytest.mark.parametrize(
    ("pattern", "expected"),
    [
        ("*", ["a", "readme.md"]),
        ("*.md", ["readme.md"]),
        ("**/*", ["a", "a/x.txt", "readme.md"]),
        ("a/*", ["a/x.txt"]),
    ],
)
async def test_glob_finds_the_same_with_and_without_a_leading_slash(
    pattern: str, expected: list[str]
) -> None:
    upper, lower = IsolatedMemoryFileSystem(), IsolatedMemoryFileSystem()
    upper.pipe_file("/readme.md", b"1")
    lower.pipe_file("/a/x.txt", b"2")
    fs = OverlayFileSystem(filesystems=[upper, lower])

    assert sorted(await fs._glob(pattern)) == expected
    assert sorted(await fs._glob(f"/{pattern}")) == [f"/{path}" for path in expected]
    found = await fs._glob(pattern, detail=True)
    assert sorted(info["name"] for info in found.values()) == sorted(found) == expected


def test_rmdir_removes_upper_directory() -> None:
    fs = OverlayFileSystem([IsolatedMemoryFileSystem()])
    fs.mkdir("/d")
    assert fs.isdir("/d")
    fs.rmdir("/d")
    assert not fs.exists("/d")
