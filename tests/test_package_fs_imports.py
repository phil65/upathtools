"""PackageFileSystem and DistributionFileSystem don't run the code of what they show."""

import importlib
import importlib.machinery
import shutil
import sys
from typing import TYPE_CHECKING, Any
import zipfile

import pytest

from upathtools.filesystems import DistributionFileSystem, PackageFileSystem


if TYPE_CHECKING:
    from pathlib import Path

    from fsspec import AbstractFileSystem

EXIT = '"""Runs."""\nraise RuntimeError("the module was imported")\n'
FILES = {
    "__init__.py": EXIT,
    "__main__.py": EXIT,
    "broken.py": "# Comment\n\n'''Two ''' 'parts'\nimport missing_dependency\n",
    "no_doc.py": '"a %s" % 1\n',
    "bytes_doc.py": 'b"x"\n',
    "invalid.py": "def (\n",
    "sub/__init__.py": EXIT,
    "sub/deep.py": "x = 1\n",
}


@pytest.fixture(params=["directory", "zip"])
def location(request: pytest.FixtureRequest, tmp_path: Path) -> Path:
    if request.param == "zip":
        path = tmp_path / "app.zip"
        with zipfile.ZipFile(path, "w") as archive:
            for name, text in FILES.items():
                archive.writestr(f"never_imported/{name}", text)
        return path
    for name, text in FILES.items():
        file = tmp_path / "never_imported" / name
        file.parent.mkdir(parents=True, exist_ok=True)
        file.write_text(text, newline="\n")
    return tmp_path


@pytest.fixture(params=["package", "distribution"])
def fs(
    request: pytest.FixtureRequest, location: Path, monkeypatch: pytest.MonkeyPatch
) -> tuple[AbstractFileSystem, str]:
    """Filesystem and path of the package."""
    monkeypatch.syspath_prepend(location)
    if request.param == "package":
        return PackageFileSystem("never_imported"), ""
    return DistributionFileSystem(), "never_imported/"


def test_nothing_is_imported(fs: tuple[AbstractFileSystem, str], location: Path) -> None:
    filesystem, root = fs
    entries = {info["name"]: info for info in filesystem.ls(root)}
    names = ["__main__", "broken", "bytes_doc", "invalid", "no_doc", "sub"]
    assert (
        sorted(entries)
        == sorted(filesystem.ls(root, detail=False))
        == [root + name for name in names]
    )
    entries = {name.removeprefix(root): info for name, info in entries.items()}
    docs = {name: info["doc"] for name, info in entries.items() if info["doc"]}
    assert docs == {"__main__": "Runs.", "broken": "Two parts", "sub": "Runs."}
    assert [name for name, info in entries.items() if info["type"] == "directory"] == ["sub"]
    assert filesystem.ls(f"{root}sub", detail=False) == [f"{root}sub/deep"]
    for name, info in entries.items():
        assert filesystem.info(root + name) == info
        assert filesystem.isdir(root + name) == (name == "sub")
    assert not filesystem.exists(f"{root}missing/module")
    assert {f"{root}broken", f"{root}sub/deep"} <= set(filesystem.find(root))
    if location.is_dir():
        file = location / "never_imported/broken.py"
        assert entries["broken"]["mtime"] == file.stat().st_mtime
        assert filesystem.cat_file(f"{root}broken") == file.read_bytes()
        assert filesystem.cat_file(f"{root}sub/deep") == b"x = 1\n"
        assert filesystem.cat_file(f"{root}sub") == EXIT.encode()
    assert not [name for name in sys.modules if name.startswith("never_imported")]


def test_missing_package() -> None:
    with pytest.raises(FileNotFoundError):
        PackageFileSystem("no_such_package").ls("")
    with pytest.raises(FileNotFoundError):
        DistributionFileSystem().ls("no_such_package")
    assert not DistributionFileSystem().exists("no_such_package/module")


def test_modules_that_only_exist_after_an_import(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    package, elsewhere = tmp_path / "dynamic_pkg", tmp_path / "elsewhere"
    package.mkdir()
    elsewhere.mkdir()
    code = "import sys, types\nsys.modules[__name__ + '.virtual'] = types.ModuleType('virtual')\n"
    (package / "__init__.py").write_text(f"{code}__path__.append({str(elsewhere)!r})\n")
    (elsewhere / "plugin.py").write_text('"""Plugin."""\n')
    monkeypatch.syspath_prepend(tmp_path)
    fs = PackageFileSystem("dynamic_pkg")
    assert fs.ls("", detail=False) == []
    assert not fs.exists("virtual")
    try:
        importlib.import_module("dynamic_pkg")
        assert fs.ls("", detail=False) == ["plugin"]
        assert fs.info("plugin")["doc"] == "Plugin."
        assert fs.info("virtual")["type"] == "file"
    finally:
        for name in [n for n in sys.modules if n.startswith("dynamic_pkg")]:
            del sys.modules[name]
    assert DistributionFileSystem().info("os/path")["type"] == "file"


class _FirstFinder:
    """Like an import hook that asks the normal finder and leaves the module to others."""

    @staticmethod
    def find_spec(name: str, path: Any = None, target: Any = None) -> None:
        importlib.machinery.PathFinder.find_spec(name, path)


@pytest.mark.parametrize("hook", [False, True])
@pytest.mark.parametrize("zipped", [False, True])
def test_namespace_packages(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, zipped: bool, hook: bool
) -> None:
    (tmp_path / "space/inner/deeper").mkdir(parents=True)
    (tmp_path / "space/inner/deeper/leaf.py").write_text('"""Leaf."""\n')
    if zipped:
        archive = shutil.make_archive(str(tmp_path / "packages"), "zip", tmp_path, "space")
        shutil.rmtree(tmp_path / "space")
        monkeypatch.syspath_prepend(archive)
    else:
        monkeypatch.syspath_prepend(tmp_path)
    if hook:
        monkeypatch.setattr(sys, "meta_path", [_FirstFinder, *sys.meta_path])
    fs = PackageFileSystem("space")
    assert fs.ls("inner/deeper", detail=False) == ["inner/deeper/leaf"]
    assert fs.info("inner/deeper/leaf")["doc"] == "Leaf."
    assert fs.isdir("inner")
    assert not fs.exists("inner/missing")


@pytest.mark.parametrize(
    "doc",
    [
        "One line.  ",
        "\n    Title\n\n      Indented\n    Text\n    ",
        "  Title\n\tTab\n\n\t    More\n        \n",
        "Title\nNot indented\n  Text",
        "\n      a\n    b",
    ],
)
def test_docstring_is_the_same_after_the_import(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, doc: str
) -> None:
    (tmp_path / "pkg_with_doc").mkdir()
    (tmp_path / "pkg_with_doc/__init__.py").write_text("")
    (tmp_path / "pkg_with_doc/mod.py").write_text(f'"""{doc}"""\nx = 1\n')
    monkeypatch.syspath_prepend(tmp_path)
    fs = PackageFileSystem("pkg_with_doc")
    try:
        before = fs.info("mod")["doc"]
        assert before == importlib.import_module("pkg_with_doc.mod").__doc__
        assert before == fs.info("mod")["doc"]
    finally:
        for name in ("pkg_with_doc.mod", "pkg_with_doc"):
            sys.modules.pop(name, None)
