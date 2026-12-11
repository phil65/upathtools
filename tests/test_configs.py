"""upathtools_config: config models validate and create their filesystems."""

import typing
from typing import TYPE_CHECKING, Any

from fsspec.asyn import AsyncFileSystem
from fsspec.implementations.dirfs import DirFileSystem
from fsspec.registry import get_filesystem_class
from pydantic import TypeAdapter
import pytest

from upathtools_config import FileSystemConfig, FilesystemConfigType


if TYPE_CHECKING:
    from pathlib import Path


ADAPTER = TypeAdapter(FilesystemConfigType)


def _config_classes() -> list[type[FileSystemConfig]]:
    def leaves(tp: Any) -> typing.Iterator[Any]:
        args = typing.get_args(tp)
        if args:
            for arg in args:
                yield from leaves(arg)
        else:
            yield tp

    return list(leaves(typing.get_args(FilesystemConfigType)[0]))


@pytest.mark.parametrize("config_cls", _config_classes(), ids=lambda c: c.__name__)
def test_config_type_names_a_known_protocol(config_cls: type[FileSystemConfig]) -> None:
    """The `type` of every config resolves to a filesystem class (unless overridden)."""
    fs_type = config_cls.model_fields["type"].default
    if "_create_target_fs" in vars(config_cls):
        pytest.skip("creates its filesystem itself")
    protocol = config_cls._protocol or fs_type
    try:
        get_filesystem_class(protocol)
    except ImportError:
        pytest.skip(f"backend for {protocol!r} not installed")


@pytest.mark.parametrize(
    ("data", "fs_name"),
    [
        ({"type": "memory"}, "MemoryFileSystem"),
        ({"type": "file"}, "LocalFileSystem"),
        ({"type": "asynclocal"}, "AsyncLocalFileSystem"),
        ({"type": "union", "filesystems": {"a": "memory://"}}, "UnionFileSystem"),
        ({"type": "flatunion", "filesystems": ["memory://"]}, "FlatUnionFileSystem"),
        ({"type": "pkg", "package": "upathtools"}, "PackageFileSystem"),
    ],
)
def test_create_fs(data: dict[str, Any], fs_name: str) -> None:
    config = ADAPTER.validate_python(data)
    assert type(config.create_fs()).__name__ == fs_name
    assert isinstance(config.create_fs(ensure_async=True), AsyncFileSystem)


def test_root_path_and_cache_wrappers(tmp_path: Path) -> None:
    (tmp_path / "a.txt").write_text("hello")
    config = ADAPTER.validate_python({"type": "file", "root_path": tmp_path.as_posix()})
    fs = config.create_fs()
    assert isinstance(fs, DirFileSystem)
    assert fs.cat_file("a.txt") == b"hello"
    cached = ADAPTER.validate_python({
        "type": "file",
        "root_path": tmp_path.as_posix(),
        "cached": True,
    })
    assert cached.create_fs().cat_file("a.txt") == b"hello"


def test_uri_config(tmp_path: Path) -> None:
    (tmp_path / "a.txt").write_text("hello")
    config = ADAPTER.validate_python({"type": "uri", "uri": tmp_path.as_uri()})
    assert config.create_fs().cat_file("a.txt") == b"hello"


def test_mounts_config(tmp_path: Path) -> None:
    (tmp_path / "a.txt").write_text("hello")
    config = ADAPTER.validate_python({
        "type": "mounts",
        "mounts": {"local": {"type": "file", "root_path": tmp_path.as_posix()}},
    })
    fs = config.create_fs()
    assert fs.cat_file("local/a.txt") == b"hello"


def test_overlay_config_from_urls(tmp_path: Path) -> None:
    """The config lists the layers as URLs: each becomes a layer rooted at its path."""
    (tmp_path / "lower.txt").write_text("lower")
    config = ADAPTER.validate_python({
        "type": "overlay",
        "filesystems": ["memory://", tmp_path.as_uri()],
    })
    fs = config.create_fs()
    assert fs.cat_file("lower.txt") == b"lower"
    fs.pipe_file("upper.txt", b"upper")
    assert fs.cat_file("upper.txt") == b"upper"
    assert not (tmp_path / "upper.txt").exists()  # written to the memory layer


def test_treesitter_config(tmp_path: Path) -> None:
    pytest.importorskip("tree_sitter_python")
    source = tmp_path / "code.py"
    source.write_text("def f():\n    return 1\n")
    config = ADAPTER.validate_python({"type": "treesitter", "source_file": str(source)})
    fs = config.create_fs()
    assert "f" in [entry.rsplit("/", 1)[-1] for entry in fs.ls("/", detail=False)]


def test_markdown_config(tmp_path: Path) -> None:
    source = tmp_path / "doc.md"
    source.write_text("# Intro\nhello\n")
    config = ADAPTER.validate_python({"type": "md", "fo": str(source)})
    fs = config.create_fs()
    assert "hello" in fs.cat_file("Intro").decode()


def test_path_config_on_an_upathtools_filesystem() -> None:
    from upathtools_config import PackageFilesystemConfig, PathConfig

    config = PathConfig(filesystem=PackageFilesystemConfig(package="upathtools"), path="/")
    names = {p.name for p in config.create_upath().iterdir()}
    assert "async_ops" in names


def test_zip_config_with_a_path_field(tmp_path: Path) -> None:
    import zipfile

    archive = tmp_path / "a.zip"
    with zipfile.ZipFile(archive, "w") as zf:
        zf.writestr("inner.txt", "zipped")
    config = ADAPTER.validate_python({"type": "zip", "fo": str(archive)})
    assert config.create_fs().cat_file("inner.txt") == b"zipped"


@pytest.mark.parametrize(
    "data",
    [{"type": "arrow"}, {"type": "basemodel_instance", "instance": "a.b"}, {"type": "cli"}],
    ids=lambda d: d["type"],
)
def test_config_types_without_a_filesystem_are_gone(data: dict[str, Any]) -> None:
    from pydantic import ValidationError

    with pytest.raises(ValidationError, match="does not match any of the expected tags"):
        ADAPTER.validate_python(data)


def test_skills_config(tmp_path: Path) -> None:
    """The skills config creates its filesystem ("Protocol not known: skills" before)."""
    import asyncio

    from upathtools.filesystems.skills_fs import list_skills

    pytest.importorskip("yaml")
    skill = tmp_path / "greet"
    skill.mkdir()
    # CRLF line endings, as an editor on Windows writes them
    text = "---\nname: greet\ndescription: Say hello\n---\nHi\n"
    (skill / "SKILL.md").write_bytes(text.replace("\n", "\r\n").encode())
    (tmp_path / "plain").mkdir()
    config = ADAPTER.validate_python({"type": "skills", "skills_dir": str(tmp_path)})
    fs = config.create_fs()
    infos = {i["name"].rstrip("/").rsplit("/", 1)[-1]: i for i in fs.ls("/", detail=True)}
    assert infos["greet"]["is_skill"]
    assert infos["greet"]["skill_description"] == "Say hello"
    assert not infos["plain"].get("is_skill")
    skills = asyncio.run(list_skills(fs))
    assert [s["name"] for s in skills] == ["greet"]


# --- create_upath: a path on the created filesystem ---


@pytest.fixture
def memory_store():
    """The shared store of fsspec's memory filesystem, emptied afterwards."""
    import fsspec

    mem = fsspec.filesystem("memory")
    yield mem
    for path in mem.find("/upathtools-test"):
        mem.rm_file(path)
    mem.pseudo_dirs[:] = [d for d in mem.pseudo_dirs if "upathtools-test" not in d]


def test_create_upath_for_memory(memory_store) -> None:
    """A memory config gives a memory path (a plain local path before)."""
    from upathtools_config import MemoryFilesystemConfig

    path = MemoryFilesystemConfig().create_upath("/upathtools-test/a.txt")
    assert path.protocol == "memory"
    path.write_text("in memory")
    assert memory_store.cat_file("/upathtools-test/a.txt") == b"in memory"
    assert path.parent.joinpath("a.txt").read_text() == "in memory"


def test_create_upath_with_root_path_on_memory(memory_store) -> None:
    from upathtools_config import MemoryFilesystemConfig

    memory_store.pipe("/upathtools-test/root/sub/f.txt", b"rooted")
    config = MemoryFilesystemConfig(root_path="/upathtools-test/root")
    path = config.create_upath("sub/f.txt")
    assert path.protocol == "memory"
    assert path.read_text() == "rooted"
    assert [p.name for p in config.create_upath().iterdir()] == ["sub"]


def test_create_upath_with_root_path_on_local(tmp_path: Path) -> None:
    from upathtools_config import LocalFilesystemConfig

    (tmp_path / "sub").mkdir()
    (tmp_path / "sub" / "f.txt").write_text("local")
    config = LocalFilesystemConfig(root_path=tmp_path.as_posix())
    assert config.create_upath("sub/f.txt").read_text() == "local"
    assert config.create_upath("/sub/f.txt").read_text() == "local"
    assert [p.name for p in config.create_upath().iterdir()] == ["sub"]


def test_create_upath_with_root_path_and_cache(tmp_path: Path) -> None:
    from fsspec.implementations.cached import WholeFileCacheFileSystem

    from upathtools_config import LocalFilesystemConfig

    (tmp_path / "f.txt").write_text("cached")
    path = LocalFilesystemConfig(root_path=tmp_path.as_posix(), cached=True).create_upath("f.txt")
    assert isinstance(path.fs, WholeFileCacheFileSystem)
    assert path.read_text() == "cached"


def test_create_upath_uri_config(tmp_path: Path) -> None:
    from upathtools_config import URIFileSystemConfig

    (tmp_path / "f.txt").write_text("via uri")
    config = URIFileSystemConfig(uri=tmp_path.as_uri())
    assert config.create_upath("f.txt").read_text() == "via uri"
