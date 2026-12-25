"""GitLab filesystem implementation using python-gitlab client."""

import asyncio
import os
from typing import TYPE_CHECKING, Any, Literal, overload

from upathtools.filesystems.base import BaseAsyncFileSystem, BaseUPath, FileInfo


if TYPE_CHECKING:
    import gitlab
    from gitlab.v4.objects import Project
    from upath.types import JoinablePathLike

    from upathtools.async_upath import AsyncUPath


class GitLabInfo(FileInfo, total=False):
    """Info dict for GitLab filesystem paths."""

    size: int
    mode: str
    sha: str


PREFIX = "gitlab://"
DEFAULT_URL = "https://gitlab.com"


def _split_url(url: str) -> tuple[dict[str, Any], str]:
    """Split a `gitlab://` URL into constructor arguments and the path in the repository."""
    parts = url.removeprefix(PREFIX).split("/")
    options: dict[str, Any] = {}
    if len(parts) >= 3 and "." in parts[0]:  # noqa: PLR2004
        options["url"] = f"https://{parts.pop(0)}"
    if len(parts) < 2:  # noqa: PLR2004
        return options, ""
    namespace, project, *path = parts
    project, _, ref = project.partition("@")
    options["project_id"] = f"{namespace}/{project}"
    if ref:
        options["ref"] = ref
    return options, "/".join(path)


class GitLabPath(BaseUPath[GitLabInfo]):
    """GitLab-specific UPath implementation.

    `path` is the path in the repository. Host, project and ref of a URL are storage
    options, and part of the URL that `str()` returns.
    """

    __slots__ = ()

    @classmethod
    def _transform_init_args(
        cls,
        args: tuple[JoinablePathLike, ...],
        protocol: str,
        storage_options: dict[str, Any],
    ) -> tuple[tuple[JoinablePathLike, ...], str, dict[str, Any]]:
        if args and isinstance(args[0], str) and args[0].startswith(PREFIX):
            options, path = _split_url(args[0])
            project = storage_options.get("project_id")
            if project is None or project == options.get("project_id"):
                storage_options = {**options, **storage_options}
            else:  # the URL has only the path: gitlab://src/main.py, project_id=...
                path = args[0].removeprefix(PREFIX)
            args = (path, *args[1:])
            protocol = "gitlab"
        return super()._transform_init_args(args, protocol, storage_options)

    @property
    def path(self) -> str:
        """The path in the repository, in the form of the names in listings."""
        return super().path.strip("/") or "/"

    def __str__(self) -> str:
        """Return the URL (with the project, if it is known)."""
        options = {
            key: value
            for key in ("url", "project_id", "ref")
            if (value := self.storage_options.get(key)) and value != DEFAULT_URL
        }
        if self._relative_base is None and options.get("project_id"):
            host = str(options.get("url", "")).removeprefix("https://")
            ref = f"@{options['ref']}" if "ref" in options else ""
            parts = [host, f"{options['project_id']}{ref}", self.path.strip("/")]
            url = PREFIX + "/".join(part for part in parts if part)
            if _split_url(url)[0] == options:  # not for numeric ids and refs with a slash
                return url
        return super().__str__()


class GitLabFileSystem(BaseAsyncFileSystem[GitLabPath, GitLabInfo]):
    """Filesystem for accessing GitLab repository contents.

    Uses python-gitlab client for API access. Supports browsing repository
    files and directories at a specific ref (branch, tag, or commit).

    URL format: gitlab://[host/]namespace/project[@ref]/path
    Examples:
        - gitlab://mygroup/myproject/src/main.py
        - gitlab://mygroup/myproject@main/src/main.py
        - gitlab://gitlab.example.com/mygroup/myproject@v1.0.0/README.md
    """

    protocol = "gitlab"
    upath_cls = GitLabPath
    root_marker = ""

    def __init__(
        self,
        project_id: str | int | None = None,
        ref: str | None = None,
        url: str = DEFAULT_URL,
        private_token: str | None = None,
        oauth_token: str | None = None,
        job_token: str | None = None,
        **kwargs: Any,
    ) -> None:
        """Initialize GitLab filesystem.

        Args:
            project_id: GitLab project ID or path (e.g., 'namespace/project')
            ref: Git ref (branch, tag, commit SHA). If None, uses default branch
            url: GitLab instance URL
            private_token: GitLab private/personal access token
            oauth_token: GitLab OAuth token
            job_token: GitLab CI job token
            **kwargs: Additional filesystem options
        """
        super().__init__(**kwargs)
        self._project_id = project_id
        self._ref = ref
        self._url = url
        self._private_token = private_token or os.environ.get("GITLAB_TOKEN")
        self._oauth_token = oauth_token
        self._job_token = job_token
        self._client: gitlab.Gitlab | None = None
        self._project: Project | None = None
        self._default_branch: str | None = None

    @staticmethod
    def _get_kwargs_from_urls(path: str) -> dict[str, Any]:
        """Parse GitLab URL into constructor kwargs.

        Supports formats:
            - gitlab://namespace/project/path
            - gitlab://namespace/project@ref/path
            - gitlab://gitlab.example.com/namespace/project@ref/path
        """
        # UPath asks for paths too, which have no project
        return _split_url(path)[0] if path.startswith(PREFIX) else {}

    @overload
    @classmethod
    def _strip_protocol(cls, path: str) -> str: ...

    @overload
    @classmethod
    def _strip_protocol(cls, path: list[str]) -> list[str]: ...

    @classmethod
    def _strip_protocol(cls, path: str | list[str]) -> str | list[str]:
        """Return the path in the repository.

        Host, project and ref are removed from URLs. Paths without the protocol are
        relative to the repository root already.
        """
        if isinstance(path, list):
            return [cls._strip_protocol(p) for p in path]
        if path.startswith(PREFIX):
            path = _split_url(path)[1]
        return path.strip("/")

    @overload
    def get_upath(self, path: str | None = None, *, as_async: Literal[True]) -> AsyncUPath: ...

    @overload
    def get_upath(
        self, path: str | None = None, *, as_async: Literal[False] = False
    ) -> GitLabPath: ...

    @overload
    def get_upath(
        self, path: str | None = None, *, as_async: bool = False
    ) -> GitLabPath | AsyncUPath: ...

    def get_upath(
        self, path: str | None = None, *, as_async: bool = False
    ) -> GitLabPath | AsyncUPath:
        """Get a UPath object for the given path in the repository (default: its root)."""
        from upathtools.async_upath import AsyncUPath

        # The project has to be known: `gitlab://src/main.py` would be the project src/main.py
        options: dict[str, Any] = {"project_id": self._project_id, "url": self._url}
        if self._ref is not None:
            options["ref"] = self._ref
        path_obj = GitLabPath(self._strip_protocol(path or ""), protocol="gitlab", **options)
        path_obj._fs_cached = self
        return AsyncUPath._from_upath(path_obj) if as_async else path_obj

    def _get_client(self) -> gitlab.Gitlab:
        """Get or create GitLab client."""
        import gitlab

        if self._client is None:
            self._client = gitlab.Gitlab(
                url=self._url,
                private_token=self._private_token,
                oauth_token=self._oauth_token,
                job_token=self._job_token,
            )
        return self._client

    def _get_project(self) -> Project:
        """Get GitLab project object."""
        if self._project is None:
            if not self._project_id:
                msg = "project_id is required"
                raise ValueError(msg)
            client = self._get_client()
            self._project = client.projects.get(self._project_id)
        return self._project

    @property
    def ref(self) -> str:
        """Get the current ref, defaulting to project's default branch."""
        if self._ref is not None:
            return self._ref
        if self._default_branch is None:
            project = self._get_project()
            self._default_branch = project.default_branch
        return self._default_branch or "main"

    @overload
    async def _ls(
        self, path: str, detail: Literal[True] = ..., **kwargs: Any
    ) -> list[GitLabInfo]: ...

    @overload
    async def _ls(self, path: str, detail: bool, **kwargs: Any) -> list[str]: ...

    async def _ls(
        self, path: str, detail: bool = True, **kwargs: Any
    ) -> list[GitLabInfo] | list[str]:
        """List directory contents.

        Args:
            path: Path relative to repository root
            detail: If True, return detailed info dicts
            **kwargs: Additional arguments (recursive supported)

        Returns:
            List of file paths or detailed info dicts
        """
        path = self._strip_protocol(path).strip("/")
        project = self._get_project()
        recursive = kwargs.get("recursive", False)

        try:
            items = await asyncio.to_thread(
                project.repository_tree,
                path=path or "",
                ref=self.ref,
                recursive=recursive,
                get_all=True,
            )
        except Exception as exc:
            if "not found" in str(exc).lower() or "404" in str(exc):
                raise FileNotFoundError(path) from exc
            raise

        if not detail:
            return [item["path"] for item in items]

        return [
            GitLabInfo(
                name=item["path"],
                type="directory" if item["type"] == "tree" else "file",
                mode=item.get("mode", ""),
                sha=item.get("id", ""),
            )
            for item in items
        ]

    async def _cat_file(
        self,
        path: str,
        start: int | None = None,
        end: int | None = None,
        **kwargs: Any,
    ) -> bytes:
        """Read file contents.

        Args:
            path: Path to file
            start: Start byte offset
            end: End byte offset
            **kwargs: Additional keyword arguments

        Returns:
            File contents as bytes
        """
        path = self._strip_protocol(path).strip("/")
        project = self._get_project()

        try:
            content = await asyncio.to_thread(project.files.raw, file_path=path, ref=self.ref)
        except Exception as exc:
            if "not found" in str(exc).lower() or "404" in str(exc):
                raise FileNotFoundError(path) from exc
            raise

        match content:
            case bytes():
                pass
            case str():
                content = content.encode()
            case None:  # python-gitlab returns None when streaming to an action
                content = b""
            case _:  # iterator of chunks (iterator=True)
                content = b"".join(content)

        if start is not None or end is not None:
            content = content[start:end]

        return content

    async def _info(self, path: str, **kwargs: Any) -> GitLabInfo:
        """Get info about a path.

        Args:
            path: Path to file or directory
            **kwargs: Additional keyword arguments

        Returns:
            Info dict for the path
        """
        path = self._strip_protocol(path).strip("/")

        if not path:
            # Root directory
            return GitLabInfo(name="", type="directory")

        project = self._get_project()
        # Try to get file info first
        try:
            f = await asyncio.to_thread(project.files.get, file_path=path, ref=self.ref)
            return GitLabInfo(name=path, type="file", size=f.size, sha=f.blob_id)
        except Exception:  # noqa: BLE001
            pass

        # Check if it's a directory by listing it
        try:
            items = await asyncio.to_thread(project.repository_tree, path=path, ref=self.ref)
            if items is not None:
                return GitLabInfo(name=path, type="directory")
        except Exception:  # noqa: BLE001
            pass

        raise FileNotFoundError(path)

    async def _exists(self, path: str, **kwargs: Any) -> bool:
        """Check if path exists."""
        try:
            await self._info(path)
        except FileNotFoundError:
            return False
        else:
            return True

    async def _isfile(self, path: str) -> bool:
        """Check if path is a file."""
        try:
            info = await self._info(path)
            return info["type"] == "file"
        except FileNotFoundError:
            return False

    async def _isdir(self, path: str) -> bool:
        """Check if path is a directory."""
        try:
            info = await self._info(path)
            return info["type"] == "directory"
        except FileNotFoundError:
            return False

    async def get_tags(self) -> list[str]:
        """Get list of tag names in the repository."""
        project = self._get_project()
        tags = await asyncio.to_thread(project.tags.list, get_all=True)
        return [tag.name for tag in tags]

    async def get_branches(self) -> list[str]:
        """Get list of branch names in the repository."""
        project = self._get_project()
        branches = await asyncio.to_thread(project.branches.list, get_all=True)
        return [branch.name for branch in branches]

    async def get_refs(self) -> dict[str, list[str]]:
        """Get all named references (tags and branches)."""
        tags, branches = await asyncio.gather(self.get_tags(), self.get_branches())
        return {"tags": tags, "branches": branches}

    def invalidate_cache(self, path: str | None = None) -> None:
        """Invalidate any cached directory listings."""
        self.dircache.clear()


if __name__ == "__main__":

    async def main() -> None:
        fs = GitLabFileSystem("phil65/test")
        print(await fs.get_tags())
        print(await fs.get_branches())
        print(await fs.get_refs())

    asyncio.run(main())
