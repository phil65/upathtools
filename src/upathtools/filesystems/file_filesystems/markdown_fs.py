"""Filesystem implementation for browsing markdown documents by header hierarchy."""

import re
import sys
from typing import TYPE_CHECKING, Any, ClassVar, Literal, Required, overload

import fsspec

from upathtools.filesystems.base import BaseAsyncFileFileSystem, BaseUPath, FileInfo, ProbeResult


if TYPE_CHECKING:
    from collections.abc import Container, Iterator, Sequence


_HEADER = re.compile(r"^(#+)\s+(.+)$")
_FENCE = re.compile(
    r"^(?P<indent>[ \t]*)(?P<item>(?:(?:[-*+]|\d{1,9}[.)])[ \t]+)*)"  # on the line of a list item
    r"(?P<fence>`{3,}|~{3,})\s*(?P<info>.*?)\s*$"
)
_MAX_INDENT = 3  # of a fence outside of list items


class MarkdownInfo(FileInfo, total=False):
    """Info dict for Markdown filesystem paths."""

    size: Required[int]
    level: Required[int]


class MarkdownNode:
    """Represents a markdown header and its content."""

    def __init__(
        self,
        title: str,
        level: int,
        content: str = "",
        children: dict[str, MarkdownNode] | None = None,
    ) -> None:
        """Initialize a markdown node.

        Args:
            title: Header text
            level: Header level (number of #)
            content: Content belonging to this header
            children: Child nodes (sub-headers)
        """
        self.title = title
        self.level = level
        self.content = content
        self.children = children or {}

    def is_dir(self) -> bool:
        """Check if node should be treated as directory."""
        return bool(self.children)

    def get_size(self) -> int:
        """Get size of node's content."""
        return len(self.content.encode())


def _match_headers(lines: list[str]) -> Iterator[tuple[str, re.Match[str] | None]]:
    """Yield each line with its header match, which lines in fenced code blocks don't have."""
    fence = ""
    in_list = False  # the block belongs to a list item
    for line in lines:
        match = _FENCE.match(line)
        deep = match is not None and len(match["indent"].expandtabs(4)) > _MAX_INDENT
        # Closed by at least as many of the same character, without text after them
        closes = (
            match is not None
            and match["fence"].startswith(fence)
            and not (match["info"] or match["item"])
        )
        if in_list and line[:1].strip() and not closes:
            fence, in_list = "", False  # text without indentation ends the list
        if fence:
            if closes and (in_list or not deep):
                fence, in_list = "", False
            yield line, None
        elif match and not (match["fence"][0] == "`" and "`" in match["info"]):
            fence, in_list = match["fence"], deep or bool(match["item"])
            yield line, None
        else:
            yield line, _HEADER.match(line)


def _unique_name(title: str, siblings: Container[str]) -> str:
    """Get the path component for a section."""
    name = base = title.replace("/", "%2F")
    count = 1
    while name in siblings:
        count += 1
        name = f"{base} ({count})"
    return name


class MarkdownPath(BaseUPath[MarkdownInfo]):
    """UPath implementation for browsing markdown documents."""

    __slots__ = ()

    def iterdir(self):
        if not self.is_dir():
            raise NotADirectoryError(str(self))
        yield from super().iterdir()


class MarkdownFileSystem(BaseAsyncFileFileSystem[MarkdownPath, MarkdownInfo]):
    """Filesystem for browsing markdown documents by header hierarchy.

    Sections are named like their headers. A repeated header below the same parent gets a
    number ("Usage", "Usage (2)"), and a slash in a header is written as "%2F".
    """

    protocol = "md"
    upath_cls = MarkdownPath
    loop_bound = False  # parses its source in-process (read with sync fsspec)
    supported_extensions: ClassVar[frozenset[str]] = frozenset({"md", "markdown", "mdown", "mkd"})
    priority: ClassVar[int] = 50

    @classmethod
    def probe_content(cls, content: bytes, extension: str = "") -> ProbeResult:
        """Probe content to check if it's a markdown document.

        Looks for markdown indicators like headers (#) or common markdown syntax.
        """
        if not cls.supports_extension(extension):
            return ProbeResult.UNSUPPORTED

        try:
            text = content.decode("utf-8")
            # Check for markdown headers
            header_pattern = re.compile(r"^#{1,6}\s+.+$", re.MULTILINE)
            if header_pattern.search(text):
                return ProbeResult.SUPPORTED

            # Check for other common markdown patterns
            markdown_patterns = [
                r"^\s*[-*+]\s+",  # Unordered lists
                r"^\s*\d+\.\s+",  # Ordered lists
                r"\[.+\]\(.+\)",  # Links
                r"```",  # Code blocks
                r"^\s*>\s+",  # Blockquotes
            ]
            for pattern in markdown_patterns:
                if re.search(pattern, text, re.MULTILINE):
                    return ProbeResult.MAYBE

            # Extension matches but no clear markdown indicators
        except Exception:  # noqa: BLE001
            return ProbeResult.UNSUPPORTED
        else:
            return ProbeResult.MAYBE

    def __init__(
        self,
        fo: str = "",
        target_protocol: str | None = None,
        target_options: dict[str, Any] | None = None,
        **kwargs: Any,
    ) -> None:
        """Initialize the filesystem.

        Args:
            fo: Path to markdown file
            target_protocol: Protocol for source file
            target_options: Options for target protocol
            **kwargs: Additional filesystem options
        """
        super().__init__(**kwargs)
        self.path = fo
        self.target_protocol = target_protocol
        self.target_options = target_options or {}
        self._content: str | None = None
        self._root: MarkdownNode | None = None

    @classmethod
    def from_content(
        cls,
        content: bytes,
        **kwargs: Any,
    ) -> MarkdownFileSystem:
        """Create filesystem instance from raw markdown content.

        Args:
            content: Raw markdown content as bytes.
            **kwargs: Additional filesystem options.

        Returns:
            Configured filesystem instance with pre-loaded content.
        """
        kwargs["skip_instance_cache"] = True
        fs = cls(fo="<content>", **kwargs)
        fs._content = content.decode("utf-8")
        fs._parse_content()
        return fs

    @classmethod
    def from_file(
        cls,
        path: str,
        target_protocol: str | None = None,
        target_options: dict[str, Any] | None = None,
        **kwargs: Any,
    ) -> MarkdownFileSystem:
        """Create filesystem instance from a markdown file path."""
        return cls(
            fo=path, target_protocol=target_protocol, target_options=target_options, **kwargs
        )

    @staticmethod
    def _get_kwargs_from_urls(path: str) -> dict[str, Any]:
        path = path.removeprefix("md://")
        return {"fo": path}

    def _load(self) -> None:
        """Load and parse the markdown file if not already loaded."""
        if self._content is not None:
            return

        with fsspec.open(
            self.path,
            mode="r",
            protocol=self.target_protocol,
            **self.target_options,
        ) as f:
            self._content = f.read()

        self._parse_content()

    def _parse_content(self) -> None:
        """Parse markdown content into node hierarchy."""
        if not self._content:
            self._root = MarkdownNode("root", 0)
            return

        lines = list(_match_headers(self._content.splitlines()))

        # First pass: find minimum header level
        min_level = sys.maxsize
        for _, match in lines:
            if match:
                level = len(match.group(1))
                min_level = min(level, min_level)

        # If no headers found, or only higher levels, default to 1
        min_level = min(min_level, 1)

        current_path: list[MarkdownNode] = []
        current_content: list[str] = []

        # Create root node
        self._root = MarkdownNode("root", 0)
        current_path.append(self._root)

        for line, match in lines:
            if match:
                # Process accumulated content
                if current_content and current_path:
                    current_path[-1].content = "\n".join(current_content)
                current_content = []

                # Process header
                actual_level = len(match.group(1))
                # Adjust level relative to minimum found
                level = actual_level - min_level + 1
                title = match.group(2).strip()
                node = MarkdownNode(title, level)

                # Find appropriate parent
                while current_path and current_path[-1].level >= level:
                    current_path.pop()

                # Skip if we lost the path (header level too deep)
                if not current_path:
                    continue

                # Add to parent's children
                siblings = current_path[-1].children
                siblings[_unique_name(title, siblings)] = node
                current_path.append(node)
            else:
                current_content.append(line)

        # Handle remaining content
        if current_content and current_path:
            current_path[-1].content = "\n".join(current_content)

    def _get_node(self, path: str) -> MarkdownNode:
        """Get node at path.

        Args:
            path: Path to node

        Returns:
            MarkdownNode at path

        Raises:
            FileNotFoundError: If path doesn't exist
        """
        self._load()
        assert self._root is not None

        if not path or path == "/":
            return self._root

        current = self._root
        parts = self._strip_protocol(path).strip("/").split("/")

        for part in parts:
            if part not in current.children:
                msg = f"Section not found: {path}"
                raise FileNotFoundError(msg)
            current = current.children[part]

        return current

    @overload
    async def _ls(
        self, path: str, detail: Literal[True] = ..., **kwargs: Any
    ) -> list[MarkdownInfo]: ...

    @overload
    async def _ls(self, path: str, detail: bool, **kwargs: Any) -> list[str]: ...

    async def _ls(
        self, path: str, detail: bool = True, **kwargs: Any
    ) -> Sequence[str | MarkdownInfo]:
        """List contents of a path."""
        node = self._get_node(path)
        parent = self._strip_protocol(path).strip("/")

        if not detail:
            return self._with_parent(parent, list(node.children))

        entries = [
            MarkdownInfo(
                name=name,
                size=child.get_size(),
                type="directory" if child.is_dir() else "file",
                level=child.level,
            )
            for name, child in node.children.items()
        ]
        return self._with_parent(parent, entries)

    async def _cat_file(
        self, path: str, start: int | None = None, end: int | None = None, **kwargs: Any
    ) -> bytes:
        """Get section content including header and all content up to next header."""
        data = self._get_content(path)
        return data[start:end]

    def _get_content(self, path: str) -> bytes:
        """Get the raw content bytes for a path."""
        node = self._get_node(path)

        # Skip header generation for root
        if node is self._root:
            return node.content.encode()

        # Build section content
        lines = []
        # Add header
        lines.append(f"{'#' * node.level} {node.title}")

        # Add content if any
        if node.content:
            lines.append(node.content)

        return "\n".join(lines).encode()

    async def _info(self, path: str, **kwargs: Any) -> MarkdownInfo:
        """Get info about a path."""
        node = self._get_node(path)
        name = self._strip_protocol(path).strip("/") or "root"

        return MarkdownInfo(
            name=name,
            size=node.get_size(),
            type="directory" if node.is_dir() else "file",
            level=node.level,
        )

    async def _isdir(self, path: str) -> bool:
        """Check if path is a directory (has children)."""
        try:
            node = self._get_node(path)
            return node.is_dir()
        except FileNotFoundError:
            return False


if __name__ == "__main__":
    # Example markdown content
    EXAMPLE = """\
# Section 1
Content 1
### Skipped Section
Skipped content
## Section 1.1
Content 1.1
## Section 1.2
Content 1.2
# Section 2
Content 2
## Section 2.1
Content 2.1
"""

    import tempfile

    # Create temporary file
    with tempfile.NamedTemporaryFile(mode="w", suffix=".md", delete=False) as f:
        f.write(EXAMPLE)
        f.flush()

        # Create filesystem
        fs = MarkdownFileSystem(f.name)

        # List root
        print("\nRoot sections:")
        for item in fs.ls("/", detail=True):
            print(f"- {item['name']} ({item['type']})")

        # List subsections
        print("\nSubsections of Section 1:")
        for item in fs.ls("Section 1", detail=True):
            print(f"- {item['name']} ({item['type']})")

        # Read content
        print("\nContent of Section 1.1:")
        print(fs.cat("Section 1/Section 1.1").decode())
