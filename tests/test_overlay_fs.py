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
