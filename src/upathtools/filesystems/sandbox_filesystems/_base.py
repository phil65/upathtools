"""Directory creation for sandboxes with a recursive mkdir operation."""

import errno
from typing import TYPE_CHECKING, Any

from upathtools.async_helpers import sync_wrapper
from upathtools.filesystems.base import BaseAsyncFileSystem


if TYPE_CHECKING:
    from collections.abc import Mapping

    from upath import UPath


class SandboxFS[TPath: UPath, TInfo: Mapping[str, Any]](BaseAsyncFileSystem[TPath, TInfo]):
    """Use the provider's mkdir for makedirs instead of fsspec's empty default."""

    async def _makedirs(
        self, path: str, exist_ok: bool = False, *, create_parents: bool = True
    ) -> None:
        """Create a directory, allowing only an existing directory with exist_ok."""
        path = self._strip_protocol(path)
        # Some providers always create parents, even when asked for only the leaf.
        parent = path.rpartition("/")[0]
        if not create_parents and parent and (await self._info(parent))["type"] != "directory":
            raise NotADirectoryError(errno.ENOTDIR, "Not a directory", parent)

        try:
            existing = await self._info(path)
        except FileNotFoundError:
            pass
        else:
            if exist_ok and existing["type"] == "directory":
                return
            raise FileExistsError(errno.EEXIST, "File exists", path)

        try:
            await self._mkdir(path, create_parents=create_parents)
        except FileExistsError:
            if not exist_ok or not await self._isdir(path):
                raise

    makedirs = sync_wrapper(_makedirs)
