"""Tests for FlatUnionFileSystem."""

import pytest

from upathtools.filesystems import FlatUnionFileSystem, IsolatedMemoryFileSystem


@pytest.mark.parametrize("prefix", ["", "/", "flatunion://", "flatunion:///"])
def test_glob_uses_listing_names_with_or_without_a_leading_slash(prefix: str) -> None:
    memory = IsolatedMemoryFileSystem()
    memory.pipe({"/d/s/f": b"f", "/d/g": b"g"})
    fs = FlatUnionFileSystem([memory])

    assert fs.glob(f"{prefix}*") == ["d"]
    assert fs.glob(f"{prefix}d/*") == ["d/g", "d/s"]


@pytest.mark.parametrize("move", [False, True])
def test_recursive_copy_and_move_with_leading_slashes(*, move: bool) -> None:
    memory = IsolatedMemoryFileSystem()
    memory.pipe({"/d/s/f": b"f", "/d/g": b"g"})
    fs = FlatUnionFileSystem([memory, IsolatedMemoryFileSystem()])

    operation = fs.mv if move else fs.copy
    operation("/d/s", "/c", recursive=True)
    assert fs.find("/") == (["c/f", "d/g"] if move else ["c/f", "d/g", "d/s/f"])
    assert fs.cat_file("/c/f") == b"f"


async def test_ls_and_info_return_full_paths_for_find_glob_grep() -> None:
    """Regression test for #25: ls/info return full paths so find/glob/walk/grep descend."""
    a = IsolatedMemoryFileSystem()
    b = IsolatedMemoryFileSystem()
    a.pipe({"/d/sub/x.txt": b"needle", "/d/y.txt": b"y", "/a/f.txt": b"1"})
    b.pipe({"/top.txt": b"t", "/b/f.txt": b"2"})
    fs = FlatUnionFileSystem([a, b])

    assert sorted(await fs._ls("d", detail=False)) == ["d/sub", "d/y.txt"]
    assert (await fs._info("d/y.txt"))["name"] == "d/y.txt"
    assert (await fs._info("d/sub"))["name"] == "d/sub"

    expected_all = ["a/f.txt", "b/f.txt", "d/sub/x.txt", "d/y.txt", "top.txt"]
    assert sorted(await fs._find("/")) == expected_all
    assert sorted(await fs._glob("**/*.txt")) == expected_all

    # Reading an entry returned by ls('d') reads the nested file, not a same-named root file
    m = IsolatedMemoryFileSystem()
    m.pipe({"/f.txt": b"ROOT FILE", "/d/f.txt": b"FILE IN d"})
    single = FlatUnionFileSystem([m])
    listed = await single._ls("d", detail=False)
    assert listed == ["d/f.txt"]
    assert await single._cat_file(listed[0]) == b"FILE IN d"

    # grep descends into nested directories
    matches = await fs._grep("/", "needle")
    assert len(matches) == 1
    assert matches[0].path == "d/sub/x.txt"
