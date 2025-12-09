"""Base Classes section of the upathtools documentation."""

from __future__ import annotations

import mknodes as mk


nav = mk.MkNav("Base Classes")


@nav.route.page("Overview", icon="octicon:package-16")
def _(page: mk.MkPage) -> None:
    """Introduction to base classes."""
    page += mk.MkTemplate("docs/base-classes.md")


@nav.route.page("BaseAsyncFileSystem", icon="octicon:database-16")
def _(page: mk.MkPage) -> None:
    """BaseAsyncFileSystem documentation."""
    page += mk.MkHeader("BaseAsyncFileSystem", level=1)

    page += mk.MkAdmonition(
        "Generic async filesystem base class with typed paths and info dictionaries.",
        title="Async Filesystem Base",
        typ="info",
    )

    page += mk.MkClassDiagram("upathtools.filesystems.base.BaseAsyncFileSystem")
    page += mk.MkDocStrings("upathtools.filesystems.base.BaseAsyncFileSystem")


@nav.route.page("BaseFileSystem", icon="octicon:database-16")
def _(page: mk.MkPage) -> None:
    """BaseFileSystem documentation."""
    page += mk.MkHeader("BaseFileSystem", level=1)

    page += mk.MkAdmonition(
        "Generic sync filesystem base class with typed paths and info dictionaries.",
        title="Sync Filesystem Base",
        typ="info",
    )

    page += mk.MkClassDiagram("upathtools.filesystems.base.BaseFileSystem")
    page += mk.MkDocStrings("upathtools.filesystems.base.BaseFileSystem")


@nav.route.page("BaseUPath", icon="octicon:file-16")
def _(page: mk.MkPage) -> None:
    """BaseUPath documentation."""
    page += mk.MkHeader("BaseUPath", level=1)

    page += mk.MkAdmonition(
        "UPath subclass with async methods and typed info dictionaries.",
        title="Typed Path Base",
        typ="info",
    )

    page += mk.MkClassDiagram("upathtools.filesystems.base.BaseUPath")
    page += mk.MkDocStrings("upathtools.filesystems.base.BaseUPath")


@nav.route.page("WrapperFileSystem", icon="octicon:package-dependencies-16")
def _(page: mk.MkPage) -> None:
    """WrapperFileSystem documentation."""
    page += mk.MkHeader("WrapperFileSystem", level=1)

    page += mk.MkAdmonition(
        "Base class for wrapping existing filesystems with info enrichment.",
        title="Wrapper Base",
        typ="tip",
    )

    page += mk.MkClassDiagram("upathtools.filesystems.base.WrapperFileSystem")
    page += mk.MkDocStrings("upathtools.filesystems.base.WrapperFileSystem")


@nav.route.page("Creating Custom Filesystems", icon="octicon:tools-16")
def _(page: mk.MkPage) -> None:
    """Guide to creating custom filesystems."""
    page += mk.MkHeader("Creating Custom Filesystems", level=1)

    page += mk.MkCode(
        """from typing import TypedDict
from upathtools.filesystems.base import BaseAsyncFileSystem, BaseUPath

class MyInfoDict(TypedDict):
    name: str
    size: int
    type: str

class MyPath(BaseUPath[MyInfoDict]):
    pass

class MyFileSystem(BaseAsyncFileSystem[MyPath, MyInfoDict]):
    protocol = "my"
    upath_cls = MyPath

    async def _ls(self, path: str, detail: bool = True):
        if detail:
            return [MyInfoDict(name="file.txt", size=100, type="file")]
        return ["file.txt"]

    async def _info(self, path: str):
        return MyInfoDict(name="file.txt", size=100, type="file")

    async def _cat_file(self, path: str):
        return b"content"
""",
        language="python",
        title="Example: Custom Filesystem",
    )


if __name__ == "__main__":
    print(nav.to_markdown())
