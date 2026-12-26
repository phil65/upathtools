"""Filesystem confined to a directory of another filesystem."""

import asyncio
import os
import re
from string import hexdigits
from typing import TYPE_CHECKING, Any, overload

from fsspec.implementations.asyn_wrapper import AsyncFileSystemWrapper
from fsspec.implementations.dirfs import DirFileSystem

from upathtools.filesystems.base.protocols import SupportsRmdir


if TYPE_CHECKING:
    from collections.abc import Iterable


def _escapes_root(path: str) -> bool:
    """Whether a relative path leads above its root at any point, via `..` components.

    What a component is depends on the filesystem: backslashes separate them on Windows,
    percent-encoded characters are decoded by the client or server of an HTTP one, URL
    parsers drop tabs and line breaks, and the path of a URL ends at a question mark or
    hash sign. A path has to stay below the root in each reading.
    """
    path = re.sub(r"[\t\r\n]", "", path)
    if ".." not in path and "%" not in path:
        return False
    return any(
        _leads_above(map(_unquote_all, re.split(separators, part)))
        for text in (path, _unquote_all(path))
        for part in (text, re.split("[?#]", text, maxsplit=1)[0])
        for separators in ("/", r"[/\\]")
    )


def check_found_name(name: str) -> None:
    """Raise ValueError if a name from a listing can't be used below another folder.

    Archives and servers can contain any name, also ones with `..` components, which would
    put a copy somewhere else. For the same readings of a name as in `_escapes_root()`.
    """
    name = re.sub(r"[\t\r\n]", "", name)
    is_drive = os.name == "nt" and re.match(r"[/\\]*[A-Za-z]:", name)
    if is_drive or (
        (".." in name or "%" in name)
        and any(".." in re.split(r"[/\\?#]", text) for text in (name, _unquote_all(name)))
    ):
        msg = f"{name!r} leads out of the folder it was found in"
        raise ValueError(msg)


def _leads_above(components: Iterable[str]) -> bool:
    depth = 0
    for part in components:
        if part == "..":
            depth -= 1
            if depth < 0:
                return True
        elif part not in ("", "."):
            depth += 1
    return False


def _without_parent_steps(path: str) -> str:
    """The path without its `..` components, each removed with the one before it.

    The system resolves `link/..` to the parent of the link's target, which can be above the
    root even if the link's target is below it.
    """
    parts: list[str] = []
    for part in re.split(r"[/\\]", path) if os.name == "nt" else path.split("/"):
        if part != "..":
            parts.append(part)
            continue
        while parts and parts[-1] in ("", "."):
            parts.pop()
        parts = parts[:-1]
    return "/".join(parts)


def _unquote_all(text: str) -> str:
    """Percent-decoded text, also where it was encoded more than once.

    In one pass: decoding again and again takes minutes for a long `%2525...`.
    """
    if "%" not in text:
        return text
    chars: list[str] = []
    for char in text:
        chars.append(char)
        # A decoded character can be the end of another encoded one
        while chars[-3:-2] == ["%"] and chars[-2] in hexdigits and chars[-1] in hexdigits:
            chars[-3:] = [chr(int(chars[-2] + chars[-1], 16))]
    return "".join(chars)


class RootedFileSystem(DirFileSystem):
    """A `DirFileSystem` that refuses paths above its root on every filesystem.

    fsspec's own only does so directly over a `LocalFileSystem`, not when an async or
    other wrapper sits in between, nor over a remote filesystem that resolves `..`.
    Symlinks are followed, also ones that lead out of the root.
    """

    @overload
    def _join(self, path: str) -> str: ...

    @overload
    def _join(self, path: list[str]) -> list[str]: ...

    @overload
    def _join(self, path: dict[str, Any]) -> dict[str, Any]: ...

    def _join(self, path: str | list[str] | dict[str, Any]) -> str | list[str] | dict[str, Any]:
        # Lists and dicts come back here for each of their paths
        if isinstance(path, str) and self.path:
            stripped = self._strip_protocol(path)
            if _escapes_root(stripped):
                msg = f"path {path!r} escapes the {self.path!r} root of the filesystem"
                raise ValueError(msg)
            # HTTP clients do that themselves, and `..` in a query has to stay
            protocols = self.fs.protocol
            protocols = {protocols} if isinstance(protocols, str) else set(protocols)
            if ".." in stripped and protocols.isdisjoint({"http", "https"}):
                path = _without_parent_steps(stripped)
        return super()._join(path)

    async def _rmdir(self, path: str, **kwargs: Any) -> None:
        if isinstance(self.fs, SupportsRmdir):
            await self.fs._rmdir(self._join(path), **kwargs)
        else:
            await asyncio.to_thread(self.rmdir, path)

    def open(self, path: str, *args: Any, **kwargs: Any) -> Any:
        # fsspec's async wrapper of a sync filesystem has no file objects of its own:
        # they drop what is written to them
        fs = self.fs.sync_fs if isinstance(self.fs, AsyncFileSystemWrapper) else self.fs
        return fs.open(self._join(path), *args, **kwargs)
