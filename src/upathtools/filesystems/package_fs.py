"""Filesystem implementation for browsing a single Python package."""

import importlib
import os
import pkgutil
from typing import TYPE_CHECKING, Any, Literal, TypedDict, overload

import fsspec

from upathtools.filesystems.base import BaseAsyncFileSystem, BaseUPath


if TYPE_CHECKING:
    from collections.abc import Sequence
    import types
    from types import ModuleType


class PackageInfo(TypedDict, total=False):
    """Info dict for package filesystem paths."""

    name: str
    type: Literal["package", "module"]
    size: int
    mtime: float | None
    doc: str | None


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
    """Filesystem for browsing a single package's structure."""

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
        self._module_cache: dict[str, ModuleType] = {}

    @staticmethod
    def _get_kwargs_from_urls(path: str) -> dict[str, Any]:
        path = path.removeprefix("pkg://")
        return {"package": path}

    def _get_module(self, module_name: str) -> ModuleType:
        """Get or import a module."""
        if module_name in self._module_cache:
            return self._module_cache[module_name]

        try:
            module = importlib.import_module(module_name)
            self._module_cache[module_name] = module
        except ImportError as exc:
            msg = f"Module {module_name} not found"
            raise FileNotFoundError(msg) from exc
        return module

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
        path = self._strip_protocol(path).strip("/")  # pyright: ignore[reportAttributeAccessIssue]
        module_name = self.package  # Construct full module name
        if path:
            module_name = f"{module_name}.{path.replace('/', '.')}"

        try:
            module = self._get_module(module_name)
            contents: list[str | PackageInfo] = []
            if hasattr(module, "__path__"):
                # List submodules if it's a package
                for item in pkgutil.iter_modules(module.__path__):
                    if not detail:
                        contents.append(item.name)
                    else:
                        sub_name = f"{module_name}.{item.name}"
                        sub_module = self._get_module(sub_name)
                        contents.append(
                            PackageInfo(
                                name=item.name,
                                type="package" if item.ispkg else "module",
                                size=0 if item.ispkg else self._get_size(sub_module),
                                mtime=self._get_mtime(sub_module),
                                doc=sub_module.__doc__,
                            )
                        )
        except ImportError as exc:
            msg = f"Cannot access {path}"
            raise FileNotFoundError(msg) from exc
        else:
            return contents

    def _get_size(self, module: ModuleType) -> int:
        """Get the size of a module's source file (0 if unknown)."""
        try:
            if module.__file__:
                return os.path.getsize(module.__file__)  # noqa: PTH202
        except OSError, AttributeError:
            pass
        return 0

    def _get_mtime(self, module: ModuleType) -> float | None:
        """Get modification time of a module."""
        try:
            if hasattr(module, "__file__") and module.__file__:
                return os.path.getmtime(module.__file__)  # noqa: PTH204
        except OSError, AttributeError:
            pass
        return None

    async def _info(self, path: str, **kwargs: Any) -> PackageInfo:
        """Get info about a path."""
        path = self._strip_protocol(path).strip("/")  # pyright: ignore[reportAttributeAccessIssue]

        # Construct full module name
        module_name = self.package
        if path:
            module_name = f"{module_name}.{path.replace('/', '.')}"

        try:
            module = self._get_module(module_name)
            type_: Literal["package", "module"] = (
                "package" if hasattr(module, "__path__") else "module"
            )

            return PackageInfo(
                name=module_name.split(".")[-1],
                type=type_,
                size=0 if type_ == "package" else self._get_size(module),
                mtime=self._get_mtime(module),
                doc=module.__doc__,
            )
        except ImportError as exc:
            msg = f"Path {path} not found"
            raise FileNotFoundError(msg) from exc

    async def _isdir(self, path: str) -> bool:
        """Check if path is a directory (package).

        Args:
            path: Path to check

        Returns:
            True if path is a package (has __path__), False otherwise
        """
        path = self._strip_protocol(path).strip("/")  # pyright: ignore[reportAttributeAccessIssue]
        if not path:  # Root is always a directory
            return True
        module_name = self.package  # Construct full module name
        if path:
            module_name = f"{module_name}.{path.replace('/', '.')}"

        try:
            module = self._get_module(module_name)
            return hasattr(module, "__path__")
        except ImportError, FileNotFoundError:
            return False

    async def _cat_file(
        self, path: str, start: int | None = None, end: int | None = None, **kwargs: Any
    ) -> bytes:
        """Get module file content."""
        data = self._get_content(path)
        return data[start:end]

    def _get_content(self, path: str) -> bytes:
        """Get the raw content bytes for a path."""
        path = path.removesuffix(".py")
        path = self._strip_protocol(path).strip("/")  # pyright: ignore[reportAttributeAccessIssue]
        # Construct full module name
        module_name = self.package
        if path:
            module_name = f"{module_name}.{path.replace('/', '.')}"

        try:
            module = self._get_module(module_name)
            if not module.__file__:
                msg = f"No source file for {path}"
                raise FileNotFoundError(msg)
            with fsspec.open(module.__file__, "rb") as f:
                return f.read()
        except ImportError as exc:
            msg = f"Cannot read source of {path}"
            raise FileNotFoundError(msg) from exc


if __name__ == "__main__":
    import asyncio

    from upath import UPath

    async def main() -> None:
        fs = UPath("pkg://pydantic")
        print(list(fs.iterdir()))

    asyncio.run(main())
