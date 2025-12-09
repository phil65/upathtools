"""Type Safety section of the upathtools documentation."""

from __future__ import annotations

import mknodes as mk


nav = mk.MkNav("Type Safety")


@nav.route.page("Overview", icon="octicon:shield-check-16")
def _(page: mk.MkPage) -> None:
    """Introduction to type safety improvements."""
    page += mk.MkTemplate("docs/typing.md")


@nav.route.page("Base Classes with Generics", icon="octicon:code-16")
def _(page: mk.MkPage) -> None:
    """Generic base classes documentation."""
    page += mk.MkHeader("Generic Base Classes", level=1)

    page += mk.MkAdmonition(
        "UPathTools uses Python generics to provide type-safe filesystem operations.",
        title="Type Safety",
        typ="info",
    )

    page += mk.MkHeader("BaseAsyncFileSystem[TPath, TInfoDict]", level=2)
    page += mk.MkDocStrings("upathtools.filesystems.base.BaseAsyncFileSystem")

    page += mk.MkHeader("BaseFileSystem[TPath, TInfoDict]", level=2)
    page += mk.MkDocStrings("upathtools.filesystems.base.BaseFileSystem")


@nav.route.page("TypedDict for Info", icon="octicon:info-16")
def _(page: mk.MkPage) -> None:
    """Using TypedDict for file information."""
    page += mk.MkHeader("TypedDict for File Info", level=1)

    page += mk.MkAdmonition(
        "Define structured file information using TypedDict for full type safety.",
        title="Structured Info",
        typ="tip",
    )

    page += mk.MkCode(
        '''from typing import TypedDict, Literal

class MyInfoDict(TypedDict):
    name: str
    size: int
    type: Literal["file", "directory"]
    mtime: float

class MyFS(BaseAsyncFileSystem[MyPath, MyInfoDict]):
    """Filesystem with typed info dictionaries."""
    ...
''',
        language="python",
        title="Example: Defining TypedDict",
    )


@nav.route.page("Overloads", icon="octicon:list-ordered-16")
def _(page: mk.MkPage) -> None:
    """Type-safe overloads for detail parameters."""
    page += mk.MkHeader("Type-Safe Overloads", level=1)

    page += mk.MkAdmonition(
        "Methods that accept a `detail` parameter use overloads for proper return types.",
        title="Detail Parameter",
        typ="info",
    )

    page += mk.MkCode(
        '''@overload
async def _ls(self, path: str, detail: Literal[True]) -> list[MyInfoDict]: ...

@overload
async def _ls(self, path: str, detail: Literal[False]) -> list[str]: ...

async def _ls(
    self,
    path: str,
    detail: bool = True
) -> list[MyInfoDict] | list[str]:
    """Type checker knows the exact return type based on detail."""
    ...
''',
        language="python",
        title="Example: Overloaded Methods",
    )


if __name__ == "__main__":
    print(nav.to_markdown())
