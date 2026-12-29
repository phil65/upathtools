"""SRT (Sandbox Runtime) async filesystem implementation for upathtools.

Uses Anthropic's sandbox-runtime to provide sandboxed filesystem access
with configurable network and filesystem restrictions.
"""

import asyncio
import base64
import contextlib
import errno
import json
import os
from pathlib import Path
import shlex
import signal
import stat
import sys
import tempfile
from typing import TYPE_CHECKING, Any, Literal, Required, overload

from upathtools.async_helpers import sync_wrapper
from upathtools.filesystems.base import BaseUPath, FileInfo
from upathtools.filesystems.sandbox_filesystems._base import SandboxFS


if TYPE_CHECKING:
    from anyenv.os_commands.providers import OSCommandProvider


def _settings_dir() -> Path:
    """The user's private directory for srt settings files, created if missing."""
    # Per user: the temp directory may be shared. On Windows it already is per user.
    name = "srt-settings" if sys.platform == "win32" else f"srt-settings-{os.geteuid()}"
    # Resolved: a symlink on the way (TMPDIR) could be swapped from inside a sandbox
    path = Path(tempfile.gettempdir()).resolve() / name
    with contextlib.suppress(FileExistsError):  # whatever exists is checked below
        path.mkdir(mode=0o700)
    if sys.platform != "win32":
        # The name is predictable: another user could have put something else there
        info = path.lstat()
        if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.geteuid():
            msg = f"{path} is not a directory of this user, can't keep srt settings there"
            raise PermissionError(msg)
        if stat.S_IMODE(info.st_mode) != 0o700:  # noqa: PLR2004
            path.chmod(0o700)
    return path


def write_srt_settings(settings: dict[str, Any]) -> Path:
    """Write a settings file for srt which sandboxed code can't change.

    srt reads the settings again for every command. With the temp directory writable
    (`allowWrite: [".", "/tmp"]`), sandboxed code could otherwise replace the policy of
    every later command. All settings files are in one directory, and that directory is
    in the `denyWrite` of each of them: so a sandbox can't change another one's policy
    either.

    This holds between sandboxes with the same temp directory (`TMPDIR`).

    Args:
        settings: Settings in srt's format; not modified

    Returns:
        Path of the new file. The caller removes it.
    """
    directory = _settings_dir()
    filesystem = settings.get("filesystem", {})
    deny_write = [*filesystem.get("denyWrite", []), str(directory)]
    settings = {**settings, "filesystem": {**filesystem, "denyWrite": deny_write}}
    text = json.dumps(settings, indent=2)
    fd, name = tempfile.mkstemp(suffix=".json", dir=directory)
    with os.fdopen(fd, "w", encoding="utf-8") as file:
        file.write(text)
    return Path(name)


_KILL_TIMEOUT = 1.0  # seconds until a killed command counts as finished


def _kill(proc: asyncio.subprocess.Process) -> None:
    """Kill the shell with all processes below it (srt and the command)."""
    with contextlib.suppress(ProcessLookupError):
        if sys.platform == "win32":
            proc.kill()
        else:
            os.killpg(proc.pid, signal.SIGKILL)


class SRTInfo(FileInfo, total=False):
    """Info dict for SRT filesystem paths."""

    size: Required[int]
    mtime: float
    permissions: str | None


class SRTPath(BaseUPath["SRTInfo"]):
    """SRT-specific UPath implementation."""

    __slots__ = ()


class SRTFS(SandboxFS[SRTPath, SRTInfo]):
    """Async filesystem for SRT (Sandbox Runtime) environments.

    This filesystem provides sandboxed access to files using Anthropic's
    sandbox-runtime, enforcing network and filesystem restrictions.
    """

    protocol = "srt"
    upath_cls = SRTPath
    root_marker = "/"
    cachable = False
    local_file = True

    def __init__(
        self,
        allowed_domains: list[str] | None = None,
        denied_domains: list[str] | None = None,
        allow_unix_sockets: list[str] | None = None,
        allow_all_unix_sockets: bool = False,
        allow_local_binding: bool = False,
        deny_read: list[str] | None = None,
        allow_write: list[str] | None = None,
        deny_write: list[str] | None = None,
        timeout: float | None = None,
        cwd: str | os.PathLike[str] | None = None,
        **kwargs: Any,
    ) -> None:
        """Initialize SRT filesystem.

        Args:
            allowed_domains: Domains that can be accessed (empty = no network)
            denied_domains: Domains explicitly blocked
            allow_unix_sockets: Specific Unix socket paths to allow
            allow_all_unix_sockets: Allow all Unix sockets
            allow_local_binding: Allow binding to localhost ports
            deny_read: Paths blocked from reading
            allow_write: Paths where writes are permitted (default: the working directory;
                an empty list: no write access)
            deny_write: Paths denied within allowed write paths
            timeout: Command execution timeout in seconds
            cwd: Working directory of the commands, which relative paths and relative
                entries of the rules refer to (default: the one of this process). `~` is
                the home directory.
            **kwargs: Additional filesystem options
        """
        super().__init__(**kwargs)
        self._allowed_domains = allowed_domains or []
        self._denied_domains = denied_domains or []
        self._allow_unix_sockets = allow_unix_sockets or []
        self._allow_all_unix_sockets = allow_all_unix_sockets
        self._allow_local_binding = allow_local_binding
        self._deny_read = deny_read or []
        self._allow_write = ["."] if allow_write is None else allow_write
        self._deny_write = deny_write or []
        self._timeout = timeout
        # Absolute, so that a later chdir() of this process doesn't change it
        self._cwd = None if cwd is None else Path(cwd).expanduser().absolute()
        self._settings_file: Path | None = None
        self._command_provider: OSCommandProvider | None = None

    def _get_command_provider(self) -> OSCommandProvider:
        """Get the OS command provider: srt runs the commands of this computer."""
        if self._command_provider is None:
            from anyenv.os_commands.providers import MacOSCommandProvider, UnixCommandProvider

            is_macos = sys.platform == "darwin"
            self._command_provider = MacOSCommandProvider() if is_macos else UnixCommandProvider()
        return self._command_provider

    def _get_settings_file(self) -> Path:
        """Get or create the srt settings file."""
        if self._settings_file is None:
            self._settings_file = write_srt_settings({
                "network": {
                    "allowedDomains": self._allowed_domains,
                    "deniedDomains": self._denied_domains,
                    "allowUnixSockets": self._allow_unix_sockets,
                    "allowAllUnixSockets": self._allow_all_unix_sockets,
                    "allowLocalBinding": self._allow_local_binding,
                },
                "filesystem": {
                    "denyRead": self._deny_read,
                    "allowWrite": self._allow_write,
                    "denyWrite": self._deny_write,
                },
            })
        return self._settings_file

    async def _run_command(self, command: str) -> tuple[str, str, int]:
        """Run a command in the sandbox and return (stdout, stderr, exit_code)."""
        settings_file = self._get_settings_file()
        # `-c`: srt takes a positional argument as a program name, not as a shell line
        wrapped = shlex.join(["srt", "--settings", str(settings_file), "-c", command])
        proc = await asyncio.create_subprocess_shell(
            wrapped,
            cwd=self._cwd,  # srt resolves relative entries of its settings against it
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            start_new_session=True,  # its own process group, for _kill
        )
        try:
            stdout, stderr = await asyncio.wait_for(proc.communicate(), timeout=self._timeout)
        except BaseException:  # a timeout or a cancelled task: the command must not go on
            _kill(proc)
            # Also waits for the output, which a process outside of the group can keep open
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(proc.wait(), timeout=_KILL_TIMEOUT)
            raise
        return (
            stdout.decode() if stdout else "",
            stderr.decode() if stderr else "",
            proc.returncode or 0,
        )

    def _update_loop_copy(self, copy: SRTFS) -> None:
        # Made from the arguments, where a relative directory is still relative
        copy._cwd = self._cwd

    @staticmethod
    def _get_kwargs_from_urls(path: str) -> dict[str, Any]:
        # srt://path -> just use the path
        return {}

    @overload
    async def _ls(self, path: str, detail: Literal[True] = ..., **kwargs: Any) -> list[SRTInfo]: ...

    @overload
    async def _ls(self, path: str, detail: bool, **kwargs: Any) -> list[str]: ...

    async def _ls(self, path: str, detail: bool = True, **kwargs: Any) -> list[SRTInfo] | list[str]:
        """List directory contents."""
        provider = self._get_command_provider()
        ls_cmd = provider.get_command("list_directory")

        command = ls_cmd.create_command(path)
        stdout, stderr, exit_code = await self._run_command(command)

        if exit_code != 0:
            if "No such file or directory" in stderr or "No such file" in stderr:
                raise FileNotFoundError(path)
            raise OSError(f"Failed to list directory {path}: {stderr}")

        entries = ls_cmd.parse_command(stdout, path)
        if not detail:
            return [entry.path for entry in entries]
        return [
            SRTInfo(name=e.path, size=e.size or 0, type=e.type, permissions=e.permissions)
            for e in entries
        ]

    async def _cat_file(
        self, path: str, start: int | None = None, end: int | None = None, **kwargs: Any
    ) -> bytes:
        """Read file contents."""
        provider = self._get_command_provider()
        b64_cmd = provider.get_command("base64_encode")
        command = b64_cmd.create_command(path)
        stdout, stderr, exit_code = await self._run_command(command)

        if exit_code != 0:
            if "No such file or directory" in stderr:
                raise FileNotFoundError(path)
            if "Is a directory" in stderr:
                raise IsADirectoryError(path)
            raise OSError(f"Failed to read file {path}: {stderr}")

        content = b64_cmd.parse_command(stdout)
        if start is not None or end is not None:
            start = start or 0
            end = end or len(content)
            content = content[start:end]
        return content

    async def _pipe_file(self, path: str, value: bytes, **kwargs: Any) -> None:
        """Write bytes to a file."""
        # Base64 encode the content and decode on the remote side
        encoded = base64.b64encode(value).decode("ascii")
        command = f'echo "{encoded}" | base64 -d > {shlex.quote(path)}'
        _stdout, stderr, exit_code = await self._run_command(command)
        if exit_code != 0:
            raise OSError(f"Failed to write file {path}: {stderr}")

    async def _mkdir(self, path: str, create_parents: bool = True, **kwargs: Any) -> None:
        """Create a directory."""
        provider = self._get_command_provider()
        mkdir_cmd = provider.get_command("create_directory")

        command = mkdir_cmd.create_command(path, parents=create_parents)
        _stdout, stderr, exit_code = await self._run_command(command)

        if exit_code != 0 and "File exists" not in stderr:
            raise OSError(f"Failed to create directory {path}: {stderr}")

    async def _rm_file(self, path: str, **kwargs: Any) -> None:
        """Remove a file."""
        provider = self._get_command_provider()
        rm_cmd = provider.get_command("remove_path")
        command = rm_cmd.create_command(path, recursive=False)
        _stdout, stderr, exit_code = await self._run_command(command)
        if exit_code != 0:
            if "No such file or directory" in stderr:
                raise FileNotFoundError(path)
            raise OSError(f"Failed to remove file {path}: {stderr}")

    async def _rmdir(self, path: str, **kwargs: Any) -> None:
        """Remove an empty directory."""
        command = f"rmdir -- {shlex.quote(path)}"
        _stdout, stderr, exit_code = await self._run_command(command)
        if exit_code != 0:
            if "No such file or directory" in stderr:
                raise FileNotFoundError(errno.ENOENT, os.strerror(errno.ENOENT), path)
            if "Not a directory" in stderr:
                raise NotADirectoryError(errno.ENOTDIR, os.strerror(errno.ENOTDIR), path)
            if "not empty" in stderr.lower():
                raise OSError(errno.ENOTEMPTY, os.strerror(errno.ENOTEMPTY), path)
            raise OSError(f"Failed to remove directory {path}: {stderr}")

    async def _exists(self, path: str, **kwargs: Any) -> bool:
        """Check if a path exists."""
        provider = self._get_command_provider()
        exists_cmd = provider.get_command("exists")
        command = exists_cmd.create_command(path)
        stdout, _stderr, exit_code = await self._run_command(command)
        return exists_cmd.parse_command(stdout, exit_code)

    async def _isfile(self, path: str, **kwargs: Any) -> bool:
        """Check if path is a file."""
        provider = self._get_command_provider()
        isfile_cmd = provider.get_command("is_file")
        command = isfile_cmd.create_command(path)
        stdout, _stderr, exit_code = await self._run_command(command)
        return isfile_cmd.parse_command(stdout, exit_code)

    async def _isdir(self, path: str, **kwargs: Any) -> bool:
        """Check if path is a directory."""
        provider = self._get_command_provider()
        isdir_cmd = provider.get_command("is_directory")
        command = isdir_cmd.create_command(path)
        stdout, _stderr, exit_code = await self._run_command(command)
        return isdir_cmd.parse_command(stdout, exit_code)

    async def _info(self, path: str, **kwargs: Any) -> SRTInfo:
        """Get file/directory info."""
        provider = self._get_command_provider()
        info_cmd = provider.get_command("file_info")
        command = info_cmd.create_command(path)
        stdout, stderr, exit_code = await self._run_command(command)

        if exit_code != 0:
            if "No such file or directory" in stderr:
                raise FileNotFoundError(path)
            raise OSError(f"Failed to get info for {path}: {stderr}")

        file_info = info_cmd.parse_command(stdout, path)
        return SRTInfo(
            name=path,
            size=file_info.size,
            type=file_info.type,
            mtime=file_info.mtime if file_info.mtime else 0,
            permissions=file_info.permissions,
        )

    async def _size(self, path: str) -> int:
        """Get file size."""
        info = await self._info(path)
        return info["size"]

    def __del__(self) -> None:
        """Cleanup settings file."""
        if self._settings_file and self._settings_file.exists():
            self._settings_file.unlink(missing_ok=True)

    # Sync wrappers
    ls = sync_wrapper(_ls)
    cat_file = sync_wrapper(_cat_file)
    pipe_file = sync_wrapper(_pipe_file)
    mkdir = sync_wrapper(_mkdir)
    rm_file = sync_wrapper(_rm_file)
    rmdir = sync_wrapper(_rmdir)
    exists = sync_wrapper(_exists)
    isfile = sync_wrapper(_isfile)
    isdir = sync_wrapper(_isdir)
    info = sync_wrapper(_info)
    size = sync_wrapper(_size)
