"""Filesystem implementation for browsing Python packages hierarchically."""

import importlib.metadata
from typing import TYPE_CHECKING, Any, Literal, Required, TypedDict, overload

from upathtools.filesystems._modules import find_module
from upathtools.filesystems.base import BaseAsyncFileSystem, BaseUPath


if TYPE_CHECKING:
    from collections.abc import Sequence

    from upathtools.filesystems._modules import ModuleEntry


class DistributionInfo(TypedDict, total=False):
    """Info dict for distribution paths."""

    name: Required[str]
    type: Required[Literal["directory", "file"]]
    entry_kind: Literal["package", "module"]
    size: int
    mtime: float | None
    doc: str | None
    version: str | None


def _get_info(name: str, entry: ModuleEntry) -> DistributionInfo:
    """Create the info dict for a module."""
    return DistributionInfo(
        name=name,
        type="directory" if entry.is_package else "file",
        entry_kind="package" if entry.is_package else "module",
        size=0 if entry.is_package else 1,
        mtime=entry.mtime,
        doc=entry.doc,
    )


def _list_packages(detail: bool) -> list[DistributionInfo] | list[str]:
    """List all installed packages."""
    packages = list(importlib.metadata.distributions())

    if not detail:
        return [pkg.metadata["Name"] for pkg in packages]

    return [
        DistributionInfo(
            name=pkg.metadata["Name"],
            type="directory",
            entry_kind="package",
            size=0,
            version=pkg.version,
            mtime=None,
        )
        for pkg in packages
    ]


class DistributionPath(BaseUPath[DistributionInfo]):
    """UPath implementation for browsing Python distributions."""

    __slots__ = ()

    def iterdir(self):
        if not self.is_dir():
            raise NotADirectoryError(str(self))
        yield from super().iterdir()

    @property
    def path(self) -> str:
        path = super().path
        return "/" if path == "." else path


class DistributionFileSystem(BaseAsyncFileSystem[DistributionPath, DistributionInfo]):
    """Hierarchical filesystem for browsing Python packages of current environment.

    The packages are not imported, so that listing or reading them runs none of their code.
    """

    protocol = "distribution"
    upath_cls = DistributionPath
    loop_bound = False  # in-process: works on any event loop

    @staticmethod
    def _get_kwargs_from_urls(path: str) -> dict[str, Any]:
        return {}

    def _normalize_path(self, path: str) -> str:
        """Convert any path format to internal path format."""
        clean_path = self._strip_protocol(path).strip("/")
        return clean_path.replace(".", "/")

    async def _isdir(self, path: str) -> bool:
        """Is this entry directory-like?"""
        try:
            return (await self._info(path))["type"] == "directory"
        except OSError:
            return False

    @overload
    async def _ls(
        self, path: str, detail: Literal[True] = ..., **kwargs: Any
    ) -> list[DistributionInfo]: ...

    @overload
    async def _ls(self, path: str, detail: bool, **kwargs: Any) -> list[str]: ...

    async def _ls(
        self, path: str, detail: bool = True, **kwargs: Any
    ) -> Sequence[str | DistributionInfo]:
        """List contents of a path."""
        norm_path = self._normalize_path(path)

        if not norm_path:
            return _list_packages(detail)

        submodules = find_module(norm_path.replace("/", ".")).submodules()
        if not detail:
            return self._with_parent(norm_path, [name for name, _ in submodules])
        entries = [_get_info(name, entry) for name, entry in submodules]
        return self._with_parent(norm_path, entries)

    async def _info(self, path: str, **kwargs: Any) -> DistributionInfo:
        """Get info about a path."""
        norm_path = self._normalize_path(path)

        if not norm_path:
            return DistributionInfo(name="", type="directory", size=0)

        entry = find_module(norm_path.replace("/", "."))
        return _get_info(norm_path, entry)

    async def _cat_file(
        self, path: str, start: int | None = None, end: int | None = None, **kwargs: Any
    ) -> bytes:
        """Get module file content."""
        data = self._get_content(path)
        return data[start:end]

    def _get_content(self, path: str) -> bytes:
        """Get the raw content bytes for a path."""
        norm_path = self._normalize_path(path)
        if not norm_path:
            raise FileNotFoundError("Cannot read source of root directory")

        return find_module(norm_path.replace("/", ".")).read()


if __name__ == "__main__":
    import asyncio

    async def main() -> None:
        fs = DistributionFileSystem()
        print(fs.get_tree())

    asyncio.run(main())
