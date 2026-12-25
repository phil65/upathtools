"""Filesystem implementation for browsing a single Python package."""

from typing import TYPE_CHECKING, Any, Literal, TypedDict, overload

from upathtools.filesystems._modules import find_module
from upathtools.filesystems.base import BaseAsyncFileSystem, BaseUPath


if TYPE_CHECKING:
    from collections.abc import Sequence
    import types

    from upathtools.filesystems._modules import ModuleEntry


class PackageInfo(TypedDict, total=False):
    """Info dict for package filesystem paths."""

    name: str
    type: Literal["directory", "file"]
    entry_kind: Literal["package", "module"]
    size: int
    mtime: float | None
    doc: str | None


def _get_info(name: str, entry: ModuleEntry) -> PackageInfo:
    """Create the info dict for a module."""
    return PackageInfo(
        name=name,
        type="directory" if entry.is_package else "file",
        entry_kind="package" if entry.is_package else "module",
        size=0 if entry.is_package else entry.size,
        mtime=entry.mtime,
        doc=entry.doc,
    )


class PackagePath(BaseUPath[PackageInfo]):
    """UPath implementation for browsing Python packages."""

    __slots__ = ()

    def iterdir(self):
        if not self.is_dir():
            raise NotADirectoryError(str(self))
        yield from super().iterdir()

    @property
    def path(self) -> str:
        path = super().path
        return "/" if path == "." else path


class PackageFileSystem(BaseAsyncFileSystem[PackagePath, PackageInfo]):
    """Filesystem for browsing a single package's structure.

    The modules are not imported, so that listing or reading them runs no code of the package.
    """

    protocol = "pkg"
    upath_cls = PackagePath
    loop_bound = False  # in-process: works on any event loop

    def __init__(self, package: str | types.ModuleType = "", **kwargs: Any) -> None:
        """Initialize the filesystem.

        Args:
            package: Name of the package to browse (e.g., "requests")
            kwargs: Additional keyword arguments for the filesystem
        """
        super().__init__(**kwargs)
        if not package:
            msg = "Package name required"
            raise ValueError(msg)

        self.package = package if isinstance(package, str) else package.__name__

    @staticmethod
    def _get_kwargs_from_urls(path: str) -> dict[str, Any]:
        path = path.removeprefix("pkg://")
        return {"package": path}

    def _find_entry(self, path: str) -> ModuleEntry:
        """Find the module for a path, without importing it."""
        path = self._strip_protocol(path).strip("/")
        return find_module(f"{self.package}.{path.replace('/', '.')}" if path else self.package)

    @overload
    async def _ls(
        self, path: str, detail: Literal[True] = True, **kwargs: Any
    ) -> list[PackageInfo]: ...

    @overload
    async def _ls(self, path: str, detail: bool, **kwargs: Any) -> list[str]: ...

    async def _ls(
        self, path: str, detail: bool = True, **kwargs: Any
    ) -> Sequence[str | PackageInfo]:
        """List contents of a path within the package."""
        path = path.removesuffix(".py")
        submodules = self._find_entry(path).submodules()
        parent = self._strip_protocol(path).strip("/").replace(".", "/")
        if not detail:
            return self._with_parent(parent, [name for name, _ in submodules])
        return self._with_parent(parent, [_get_info(name, entry) for name, entry in submodules])

    async def _info(self, path: str, **kwargs: Any) -> PackageInfo:
        """Get info about a path."""
        entry = self._find_entry(path)
        name = entry.name.removeprefix(self.package).strip(".").replace(".", "/")
        return _get_info(name or self.package, entry)

    async def _isdir(self, path: str) -> bool:
        """Check if path is a directory (package).

        Args:
            path: Path to check

        Returns:
            True if path is a package (has __path__), False otherwise
        """
        if not self._strip_protocol(path).strip("/"):  # Root is always a directory
            return True
        try:
            return self._find_entry(path).is_package
        except FileNotFoundError:
            return False

    async def _cat_file(
        self, path: str, start: int | None = None, end: int | None = None, **kwargs: Any
    ) -> bytes:
        """Get module file content."""
        data = self._get_content(path)
        return data[start:end]

    def _get_content(self, path: str) -> bytes:
        """Get the raw content bytes for a path."""
        return self._find_entry(path.removesuffix(".py")).read()


if __name__ == "__main__":
    import asyncio

    from upath import UPath

    async def main() -> None:
        fs = UPath("pkg://pydantic")
        print(list(fs.iterdir()))

    asyncio.run(main())
