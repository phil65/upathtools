"""Helpers section of the upathtools documentation."""

from __future__ import annotations

import mknodes as mk


nav = mk.MkNav("Helpers & Utilities")


@nav.route.page("Overview", icon="octicon:tools-16")
def _(page: mk.MkPage) -> None:
    """Introduction to helper functions."""
    page += mk.MkTemplate("docs/helpers.md")


@nav.route.page("Path Conversion", icon="octicon:arrow-switch-16")
def _(page: mk.MkPage) -> None:
    """Path conversion utilities."""
    page += mk.MkHeader("Path Conversion", level=1)

    page += mk.MkHeader("to_upath()", level=2)
    page += mk.MkDocStrings("upathtools.helpers.to_upath")

    page += mk.MkHeader("upath_to_fs()", level=2)
    page += mk.MkDocStrings("upathtools.helpers.upath_to_fs")


@nav.route.page("File Operations", icon="octicon:file-16")
def _(page: mk.MkPage) -> None:
    """File operation helpers."""
    page += mk.MkHeader("File Operations", level=1)

    page += mk.MkHeader("copy()", level=2)
    page += mk.MkDocStrings("upathtools.helpers.copy")

    page += mk.MkHeader("write_file()", level=2)
    page += mk.MkDocStrings("upathtools.helpers.write_file")

    page += mk.MkHeader("clean_directory()", level=2)
    page += mk.MkDocStrings("upathtools.helpers.clean_directory")


@nav.route.page("Multi-Glob", icon="octicon:search-16")
def _(page: mk.MkPage) -> None:
    """Multi-glob pattern matching."""
    page += mk.MkHeader("Multi-Glob", level=1)

    page += mk.MkAdmonition(
        "Find files matching multiple glob patterns with include/exclude support.",
        title="Pattern Matching",
        typ="tip",
    )

    page += mk.MkDocStrings("upathtools.helpers.multi_glob")


@nav.route.page("Directory Trees", icon="octicon:file-directory-16")
def _(page: mk.MkPage) -> None:
    """Directory tree visualization."""
    page += mk.MkHeader("Directory Trees", level=1)

    page += mk.MkAdmonition(
        "Generate visual directory tree representations with icons, sizes, and dates.",
        title="Tree Visualization",
        typ="info",
    )

    page += mk.MkDocStrings("upathtools.filetree.get_directory_tree")


if __name__ == "__main__":
    print(nav.to_markdown())
