"""Filesystems section of the upathtools documentation."""

from __future__ import annotations

import mknodes as mk


nav = mk.MkNav("Filesystem Implementations")


@nav.route.page("Overview", icon="octicon:package-16")
def _(page: mk.MkPage) -> None:
    """Introduction to filesystem implementations."""
    page += mk.MkTemplate("docs/filesystems.md")


@nav.route.page("Virtual Filesystems", icon="octicon:file-code-16")
def _(page: mk.MkPage) -> None:
    """Virtual filesystem implementations."""
    page += mk.MkHeader("Virtual Filesystems", level=1)

    page += mk.MkAdmonition(
        "Virtual filesystems provide structured views of non-filesystem data sources.",
        title="Virtual FS Concept",
        typ="info",
    )

    page += mk.MkHeader("ModuleFileSystem", level=2)
    page += mk.MkDocStrings("upathtools.filesystems.ModuleFileSystem")

    page += mk.MkHeader("PackageFileSystem", level=2)
    page += mk.MkDocStrings("upathtools.filesystems.PackageFileSystem")

    page += mk.MkHeader("DistributionFileSystem", level=2)
    page += mk.MkDocStrings("upathtools.filesystems.DistributionFileSystem")

    page += mk.MkHeader("PythonAstFileSystem", level=2)
    page += mk.MkDocStrings("upathtools.filesystems.PythonAstFileSystem")

    page += mk.MkHeader("SqliteFileSystem", level=2)
    page += mk.MkDocStrings("upathtools.filesystems.SqliteFileSystem")

    page += mk.MkHeader("MarkdownFileSystem", level=2)
    page += mk.MkDocStrings("upathtools.filesystems.MarkdownFileSystem")


@nav.route.page("Remote Filesystems", icon="octicon:cloud-16")
def _(page: mk.MkPage) -> None:
    """Remote filesystem implementations."""
    page += mk.MkHeader("Remote Filesystems", level=1)

    page += mk.MkAdmonition(
        "Remote filesystems provide access to network-based resources with improved async support.",
        title="Remote Access",
        typ="tip",
    )

    page += mk.MkHeader("HTTPFileSystem", level=2)
    page += mk.MkAdmonition(
        "Enhanced HTTP/HTTPS filesystem with native async support using httpx.",
        typ="note",
    )
    page += mk.MkDocStrings("upathtools.filesystems.HTTPFileSystem")

    page += mk.MkHeader("GistFileSystem", level=2)
    page += mk.MkDocStrings("upathtools.filesystems.GistFileSystem")

    page += mk.MkHeader("WikiFileSystem", level=2)
    page += mk.MkDocStrings("upathtools.filesystems.WikiFileSystem")


@nav.route.page("Development Tools", icon="octicon:tools-16")
def _(page: mk.MkPage) -> None:
    """Development tool filesystems."""
    page += mk.MkHeader("Development Tool Filesystems", level=1)

    page += mk.MkHeader("CliFileSystem", level=2)
    page += mk.MkAdmonition(
        "Execute CLI commands and access output as files.",
        typ="tip",
    )
    page += mk.MkDocStrings("upathtools.filesystems.CliFileSystem")


@nav.route.page("Aggregation Filesystems", icon="octicon:repo-16")
def _(page: mk.MkPage) -> None:
    """Aggregation filesystem implementations."""
    page += mk.MkHeader("Aggregation Filesystems", level=1)

    page += mk.MkAdmonition(
        "Combine multiple filesystems into unified views.",
        title="Filesystem Aggregation",
        typ="info",
    )

    page += mk.MkHeader("UnionFileSystem", level=2)
    page += mk.MkDocStrings("upathtools.filesystems.UnionFileSystem")

    page += mk.MkHeader("FlatUnionFileSystem", level=2)
    page += mk.MkDocStrings("upathtools.filesystems.FlatUnionFileSystem")


@nav.route.page("Filesystem Registration", icon="octicon:plug-16")
def _(page: mk.MkPage) -> None:
    """Filesystem registration and setup."""
    page += mk.MkHeader("Filesystem Registration", level=1)

    page += mk.MkAdmonition(
        "Register filesystems with fsspec and UPath for convenient usage.",
        title="Setup",
        typ="tip",
    )

    page += mk.MkHeader("register_all_filesystems()", level=2)
    page += mk.MkDocStrings("upathtools.register_all_filesystems")

    page += mk.MkHeader("register_http_filesystems()", level=2)
    page += mk.MkDocStrings("upathtools.register_http_filesystems")


if __name__ == "__main__":
    print(nav.to_markdown())
