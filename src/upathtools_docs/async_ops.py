"""Async Operations section of the upathtools documentation."""

from __future__ import annotations

import mknodes as mk


nav = mk.MkNav("Async Operations")


@nav.route.page("Overview", icon="octicon:zap-16")
def _(page: mk.MkPage) -> None:
    """Introduction to async operations."""
    page += mk.MkTemplate("docs/async.md")


@nav.route.page("AsyncUPath", icon="octicon:file-16")
def _(page: mk.MkPage) -> None:
    """AsyncUPath wrapper documentation."""
    page += mk.MkHeader("AsyncUPath", level=1)
    page += mk.MkAdmonition(
        "AsyncUPath wraps regular UPath objects to provide async I/O methods.",
        title="What is AsyncUPath?",
        typ="info",
    )
    page += mk.MkClassDiagram("upathtools.AsyncUPath")
    page += mk.MkDocStrings("upathtools.AsyncUPath")


@nav.route.page("Batch Operations", icon="octicon:package-16")
def _(page: mk.MkPage) -> None:
    """Batch async operations documentation."""
    page += mk.MkHeader("Batch Operations", level=1)

    page += mk.MkHeader("read_folder()", level=2)
    page += mk.MkDocStrings("upathtools.read_folder")

    page += mk.MkHeader("list_files()", level=2)
    page += mk.MkDocStrings("upathtools.list_files")

    page += mk.MkHeader("read_folder_as_text()", level=2)
    page += mk.MkDocStrings("upathtools.read_folder_as_text")

    page += mk.MkHeader("read_path()", level=2)
    page += mk.MkDocStrings("upathtools.read_path")


if __name__ == "__main__":
    print(nav.to_markdown())
