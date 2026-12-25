"""Configuration models for filesystem implementations."""

import builtins
from typing import TYPE_CHECKING, Any, ClassVar, Literal

from pydantic import ConfigDict, Field
from upath import UPath  # noqa: TC002

from upathtools_config.base import (
    FilesystemCategoryType,
    FileSystemConfig,
)


if TYPE_CHECKING:
    from fsspec import AbstractFileSystem


class DistributionFilesystemConfig(FileSystemConfig):
    """Configuration for Distribution filesystem."""

    model_config = ConfigDict(json_schema_extra={"title": "Distribution Configuration"})

    type: Literal["distribution"] = Field("distribution", init=False)
    """Distribution filesystem type"""

    _category: ClassVar[FilesystemCategoryType] = "transform"


class FlatUnionFilesystemConfig(FileSystemConfig):
    """Configuration for FlatUnion filesystem."""

    model_config = ConfigDict(json_schema_extra={"title": "Flat Union Configuration"})

    type: Literal["flatunion"] = Field("flatunion", init=False)
    """FlatUnion filesystem type"""

    _category: ClassVar[FilesystemCategoryType] = "aggregation"

    filesystems: list[str] = Field(
        title="Filesystem Identifiers", examples=[["fs1", "fs2", "fs3"]], min_length=1
    )
    """List of filesystem identifiers to include in the union"""


class HttpFilesystemConfig(FileSystemConfig):
    """Configuration for HTTP filesystem."""

    model_config = ConfigDict(json_schema_extra={"title": "HTTP Configuration"})

    type: Literal["http"] = Field("http", init=False)
    """HTTP filesystem type"""

    _category: ClassVar[FilesystemCategoryType] = "base"

    simple_links: bool = Field(default=True, title="Simple Links")
    """Whether to extract links using simpler regex patterns"""

    block_size: int | None = Field(default=None, gt=0, title="Block Size", examples=[8192, 65536])
    """Block size for reading files in chunks"""

    same_scheme: bool = Field(default=True, title="Same Scheme")
    """Whether to keep the same scheme (http/https) when following links"""

    size_policy: str | None = Field(default=None, title="Size Policy", examples=["head", "get"])
    """Policy for determining file size ('head' or 'get')"""

    cache_type: str = Field(
        default="bytes", title="Cache Type", examples=["bytes", "readahead", "blockcache"]
    )
    """Type of cache to use for file contents"""

    encoded: bool = Field(default=False, title="Encoded URLs")
    """Whether URLs are already encoded"""


class PackageFilesystemConfig(FileSystemConfig):
    """Configuration for Package filesystem."""

    model_config = ConfigDict(json_schema_extra={"title": "Package Configuration"})

    type: Literal["pkg"] = Field("pkg", init=False)
    """Package filesystem type"""

    _category: ClassVar[FilesystemCategoryType] = "transform"

    package: str = Field(
        title="Package Name",
        examples=["upathtools"],
        pattern=r"^[a-zA-Z_][a-zA-Z0-9_]*(\.[a-zA-Z_][a-zA-Z0-9_]*)*$",
        min_length=1,
    )
    """Name of the package to browse"""


class UnionFilesystemConfig(FileSystemConfig):
    """Configuration for Union filesystem."""

    model_config = ConfigDict(json_schema_extra={"title": "Union Configuration"})

    type: Literal["union"] = Field("union", init=False)
    """Union filesystem type"""

    _category: ClassVar[FilesystemCategoryType] = "aggregation"

    filesystems: dict[str, Any] = Field(title="Filesystem Configurations")
    """Dictionary mapping protocol names to filesystem configurations"""


class BaseModelFilesystemConfig(FileSystemConfig):
    """Configuration for Pydantic BaseModel schema filesystem."""

    model_config = ConfigDict(json_schema_extra={"title": "BaseModel Configuration"})

    type: Literal["basemodel"] = Field("basemodel", init=False)
    """BaseModel filesystem type"""

    _category: ClassVar[FilesystemCategoryType] = "transform"

    model: str = Field(
        title="Model Import Path",
        examples=["mypackage.MyModel", "pydantic.BaseModel"],
        pattern=r"^[a-zA-Z_][a-zA-Z0-9_]*(\.[a-zA-Z_][a-zA-Z0-9_]*)*$",
        min_length=1,
    )
    """BaseModel class import path"""


class HttpxFilesystemConfig(FileSystemConfig):
    """Configuration for HTTPX-based HTTP filesystem."""

    model_config = ConfigDict(json_schema_extra={"title": "HTTPX Configuration"})

    type: Literal["httpx"] = Field("httpx", init=False)
    """HTTPX filesystem type"""

    _category: ClassVar[FilesystemCategoryType] = "base"

    simple_links: bool = Field(default=True, title="Simple Links")
    """Whether to extract links using simpler regex patterns"""

    block_size: int | None = Field(default=None, gt=0, title="Block Size", examples=[8192, 65536])
    """Block size for reading files in chunks"""

    same_scheme: bool = Field(default=True, title="Same Scheme")
    """Whether to keep the same scheme (http/https) when following links"""

    size_policy: str | None = Field(default=None, title="Size Policy", examples=["head", "get"])
    """Policy for determining file size ('head' or 'get')"""

    cache_type: str = Field(
        default="bytes", title="Cache Type", examples=["bytes", "readahead", "blockcache"]
    )
    """Type of cache to use for file contents"""

    encoded: bool = Field(default=False, title="Encoded URLs")
    """Whether URLs are already encoded"""

    timeout: int | None = Field(default=None, ge=0, title="Request Timeout", examples=[30, 60, 120])
    """HTTP request timeout in seconds"""


class SkillsFilesystemConfig(FileSystemConfig):
    """Configuration for Skills filesystem."""

    model_config = ConfigDict(json_schema_extra={"title": "Skills Configuration"})

    type: Literal["skills"] = Field("skills", init=False)
    """Skills filesystem type"""

    _category: ClassVar[FilesystemCategoryType] = "transform"

    skills_dir: UPath | None = Field(
        default=None,
        title="Skills Directory",
        examples=["/path/to/skills", "~/my-skills"],
    )
    """Directory containing skill definitions"""


class AsyncLocalFilesystemConfig(FileSystemConfig):
    """Configuration for async local filesystem."""

    model_config = ConfigDict(json_schema_extra={"title": "Async Local Configuration"})

    type: Literal["asynclocal"] = Field("asynclocal", init=False)
    """Async local filesystem type"""

    _category: ClassVar[FilesystemCategoryType] = "base"

    auto_mkdir: bool = Field(default=False, title="Auto Create Directories")
    """Automatically create parent directories on write"""


class MountsFilesystemConfig(FileSystemConfig):
    """Configuration for union filesystem with simplified mount point syntax.

    Provides a more ergonomic way to compose multiple filesystems by
    specifying mount points directly, without explicit union nesting.

    Example:
        ```yaml
        type: mounts
        mounts:
          svelte: github://sveltejs:svelte@main
          fastapi:
            type: github
            org: fastapi
            repo: fastapi
          local_src: file:///src
        ```
    """

    model_config = ConfigDict(json_schema_extra={"title": "Mounts Configuration"})

    type: Literal["mounts"] = Field("mounts", init=False)
    """Mounts filesystem type"""

    _category: ClassVar[FilesystemCategoryType] = "aggregation"

    mounts: dict[str, Any] = Field(
        title="Mount Points",
        examples=[
            {
                "docs": "github://sveltejs:svelte@main",
                "src": {"type": "local", "root_path": "./src"},
            }
        ],
    )
    """Dictionary mapping mount point paths to filesystem URIs or configurations.

    Keys are the mount point paths where filesystems will be accessible.
    Values can be:
    - URI strings: "github://org:repo@ref", "s3://bucket", "file:///path". The mount point
      is the URI's path, not the whole filesystem.
    - Full config objects: {"type": "github", "org": "...", "repo": "..."}
    """

    def _create_target_fs(self) -> AbstractFileSystem:
        """Create a UnionFileSystem from the mount configurations."""
        from upathtools.filesystems import UnionFileSystem
        from upathtools.helpers import upath_to_fs
        from upathtools_config.base import URIFileSystemConfig

        filesystems: dict[str, Any] = {}
        for mount_point, fs_config in self.mounts.items():
            if isinstance(fs_config, str):
                fs = upath_to_fs(fs_config, asynchronous=False)  # At the URI's path
            elif isinstance(fs_config, dict):
                # Dict config - need to instantiate the right config class
                fs_type = fs_config.get("type", "uri")
                if fs_type == "uri" or "uri" in fs_config:
                    config = URIFileSystemConfig(**fs_config)
                else:
                    # Use fsspec's registry to find the right filesystem
                    config_cls = self._get_config_class(fs_type)
                    assert config_cls is not None
                    config = config_cls(**fs_config)
                fs = config.create_fs()
            elif isinstance(fs_config, FileSystemConfig):
                fs = fs_config.create_fs()
            else:
                msg = f"Invalid filesystem config for mount '{mount_point}': {fs_config}"
                raise ValueError(msg)  # noqa: TRY004
            filesystems[mount_point] = fs

        return UnionFileSystem(filesystems)

    @staticmethod
    # builtins.type: inside this model, `type` names the discriminator field
    def _get_config_class(fs_type: str) -> builtins.type[FileSystemConfig]:
        """Get the config class for a filesystem type."""
        # Import here to avoid circular imports
        # Get all config types from the union
        import typing

        from upathtools_config import FilesystemConfigType

        args = typing.get_args(FilesystemConfigType)
        # First arg is the actual union, get its args
        if args:
            union_args = typing.get_args(args[0]) if typing.get_args(args[0]) else [args[0]]
            for config_cls in union_args:
                if (
                    isinstance(config_cls, builtins.type)
                    and issubclass(config_cls, FileSystemConfig)
                    and (field := config_cls.model_fields.get("type")) is not None
                    and field.default == fs_type
                ):
                    return config_cls

        msg = f"Unknown filesystem type: {fs_type}"
        raise ValueError(msg)


class OverlayFilesystemConfig(FileSystemConfig):
    """Configuration for overlay filesystem with copy-on-write semantics."""

    model_config = ConfigDict(json_schema_extra={"title": "Overlay Configuration"})

    type: Literal["overlay"] = Field("overlay", init=False)
    """Overlay filesystem type"""

    _category: ClassVar[FilesystemCategoryType] = "aggregation"

    filesystems: list[str] = Field(
        title="Filesystem Identifiers",
        examples=[["writable_fs", "readonly_fs"]],
        min_length=1,
    )
    """List of filesystem identifiers, first is writable upper layer"""


CustomFilesystemConfig = (
    AsyncLocalFilesystemConfig
    | BaseModelFilesystemConfig
    | DistributionFilesystemConfig
    | FlatUnionFilesystemConfig
    | HttpFilesystemConfig
    | HttpxFilesystemConfig
    | MountsFilesystemConfig
    | OverlayFilesystemConfig
    | PackageFilesystemConfig
    | SkillsFilesystemConfig
    | UnionFilesystemConfig
)
"""Union of all custom filesystem configurations."""
