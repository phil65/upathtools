"""Configuration models for filesystem implementations."""

import re
from typing import TYPE_CHECKING, Any, ClassVar, Literal, overload

import fsspec
from fsspec.core import split_protocol
from fsspec.implementations.cached import WholeFileCacheFileSystem
from pydantic import AnyUrl, BaseModel, ConfigDict, Field, SecretStr
from upath import UPath

from upathtools.async_ops import to_async_fs


if TYPE_CHECKING:
    from fsspec import AbstractFileSystem
    from fsspec.asyn import AsyncFileSystem


# Define filesystem categories as literals
FilesystemCategoryType = Literal[
    "base", "archive", "transform", "aggregation", "wrapper", "sandbox"
]


class FileSystemConfig(BaseModel):
    """Base configuration for filesystem implementations."""

    model_config = ConfigDict(extra="allow", use_attribute_docstrings=True)

    type: str
    """Type of filesystem"""

    root_path: str | None = Field(
        default=None,
        title="Root Path",
        examples=["/data", "/app/uploads", "C:\\Documents"],
    )
    """Root directory to restrict filesystem access to (wraps in RootedFileSystem)."""

    cached: bool = Field(default=False, title="Enable Caching")
    """Whether to wrap in CachingFileSystem."""

    _category: ClassVar[FilesystemCategoryType] = "base"
    """Classification of the filesystem type"""

    _protocol: ClassVar[str | None] = None
    """fsspec protocol of the filesystem, where it differs from `type`."""

    @property
    def category(self) -> FilesystemCategoryType:
        """Get the category of this filesystem."""
        return self._category

    @overload
    def create_fs(self, ensure_async: Literal[False] = ...) -> AbstractFileSystem: ...

    @overload
    def create_fs(self, ensure_async: Literal[True]) -> AsyncFileSystem: ...

    def create_fs(self, ensure_async: bool = False) -> AbstractFileSystem:
        """Create a filesystem instance based on this configuration.

        Returns:
            Instantiated filesystem with the proper configuration.
        """
        fs = self._wrap(self._create_target_fs(), root=self._root())
        return to_async_fs(fs) if ensure_async else fs

    def _root(self) -> str | None:
        """The directory the filesystem is rooted at (RootedFileSystem), if any."""
        return self.root_path

    def _wrap(self, fs: AbstractFileSystem, root: str | None) -> AbstractFileSystem:
        """Apply the root (RootedFileSystem, can't escape it) and cache wrappers."""
        from upathtools.filesystems.base.rooted import RootedFileSystem

        if root:
            fs = RootedFileSystem(path=root, fs=fs)
        if self.cached:
            fs = WholeFileCacheFileSystem(fs=fs)
        return fs

    def _create_target_fs(self) -> AbstractFileSystem:
        """The configured filesystem itself, without the root and cache wrappers."""
        from upathtools import core

        fs_kwargs = self.model_dump(exclude={"type", "root_path", "cached"}, exclude_none=True)
        for key, value in fs_kwargs.items():
            # A path field is passed as the path itself: pydantic dumps a UPath to a
            # dict (universal-pathlib >= 0.3.9), which no filesystem accepts.
            if isinstance(raw := getattr(self, key, None), UPath):
                fs_kwargs[key] = raw
            elif isinstance(value, SecretStr):
                fs_kwargs[key] = value.get_secret_value()
            elif isinstance(value, AnyUrl):
                fs_kwargs[key] = str(value)

        return core.filesystem(self._protocol or self.type, **fs_kwargs)

    def create_upath(self, path: str | None = None) -> UPath:
        """Create a UPath object for the specified path on this filesystem.

        The path is bound to a filesystem created from this config (the protocol's
        path class with that instance). With a root, it is `path` below the root on
        the filesystem itself: universal-pathlib can't build paths on fsspec's
        DirFileSystem. So only `path` is confined to the root, not what is derived from
        the result (`.parent`, `/ ".."`); use `create_fs()` where that matters.

        Args:
            path: Path within the filesystem (defaults to root)

        Returns:
            UPath object for the specified path

        Raises:
            ValueError: If the path leads above the root
        """
        from fsspec.implementations.cached import CachingFileSystem

        from upathtools.filesystems.base import BaseAsyncFileSystem, BaseFileSystem
        from upathtools.filesystems.base.rooted import _escapes_root, _without_parent_steps

        root = self._root()
        if root and path and _escapes_root(path):
            msg = f"path {path!r} escapes the {root!r} root of the filesystem"
            raise ValueError(msg)
        fs = self._wrap(self._create_target_fs(), root=None)
        if root:
            relative = _without_parent_steps(path or "").strip("/")
            path = f"{root.rstrip('/')}/{relative}" if relative else root
        target = fs.fs if isinstance(fs, CachingFileSystem) else fs
        if isinstance(target, BaseFileSystem | BaseAsyncFileSystem):
            upath = target.get_upath(path)
        else:
            protocol = target.protocol if isinstance(target.protocol, str) else target.protocol[0]
            upath = UPath(path or target.root_marker, protocol=protocol)
        upath._fs_cached = fs
        return upath


class URIFileSystemConfig(FileSystemConfig):
    """Generic filesystem config using URI and storage_options.

    This provides a simpler, more concise way to configure filesystems
    when you don't need the typed fields of specific configs.

    Example:
        ```python
        config = URIFileSystemConfig(
            uri="s3://my-bucket/data",
            storage_options={"key": "...", "secret": "..."},
        )
        fs = config.create_fs()
        ```
    """

    type: Literal["uri"] = Field("uri", init=False)
    """URI-based filesystem type."""

    uri: str = Field(
        title="Resource URI",
        examples=["file:///path/to/docs", "s3://bucket/data", "https://example.com"],
    )
    """URI defining the resource location and protocol.

    A local path can be relative to the working directory: `./docs` or `file://./docs`.
    """

    storage_options: dict[str, Any] = Field(
        default_factory=dict,
        title="Storage Options",
        examples=[{"key": "access_key", "secret": "secret_key"}, {"token": "auth_token"}],
    )
    """Protocol-specific storage options passed to fsspec."""

    def _uri_parts(self) -> tuple[str, str, dict[str, Any]]:
        """Protocol, path and filesystem arguments of the URI, as fsspec reads them.

        The filesystem class knows what is a path: HTTP needs the whole URL, a local path
        can be relative (`file://docs` is `./docs`), GitHub has `org:repo@ref` before it.
        What the path leaves out are the arguments.

        Raises:
            ValueError: If a local URI names no folder and there is no `root_path`
        """
        protocol, rest = split_protocol(self.uri)
        protocol = protocol or "file"
        cls = fsspec.get_filesystem_class(protocol)
        if protocol in ("file", "local"):
            rest = rest.removeprefix("file:").removeprefix("local:")
            if rest.startswith("localhost/"):  # The host of a URI like file://localhost/data
                rest = rest.removeprefix("localhost")
            if not rest and not self.root_path:
                msg = f"{self.uri!r} names no folder (the whole disk is 'file:///')"
                raise ValueError(msg)
            return protocol, cls._strip_protocol(rest) if rest else "", {}
        if protocol in ("http", "https"):  # Up to the folder's name
            return protocol, re.split(r"[?#]", self.uri)[0].rstrip("/"), {}
        path = cls._strip_protocol(self.uri)
        if path.strip("/") == rest.strip("/"):
            return protocol, path, {}
        return protocol, path, cls._get_kwargs_from_urls(self.uri)

    def _root(self) -> str | None:
        """`root_path` if set, otherwise the URI's path."""
        return self.root_path or self._uri_parts()[1] or None

    def _create_target_fs(self) -> AbstractFileSystem:
        """Filesystem of the URI with its arguments and the storage options."""
        protocol, _, kwargs = self._uri_parts()
        return fsspec.filesystem(protocol, **{**kwargs, **self.storage_options})


class PathConfig(BaseModel):
    """Configuration that combines a filesystem with a specific path."""

    model_config = ConfigDict(
        extra="forbid",
        use_attribute_docstrings=True,
        json_schema_extra={"x-doc-title": "Path Configuration"},
    )

    filesystem: FileSystemConfig = Field(title="Filesystem Configuration")
    """Configuration for the filesystem"""

    path: str = Field(
        default="/",
        title="Path",
        examples=["/", "/data", "subfolder/files"],
    )
    """Path within the filesystem"""

    def create_upath(self) -> UPath:
        """Create a UPath object for this path on its filesystem."""
        return self.filesystem.create_upath(self.path)


if __name__ == "__main__":
    from upathtools_config.fsspec_fs_configs import ZipFilesystemConfig

    zip_config = ZipFilesystemConfig(fo=UPath("C:/Users/phili/Downloads/tags.zip"))
    fs = zip_config.create_fs()
