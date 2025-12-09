"""Getting Started section of the upathtools documentation."""

from __future__ import annotations

import mknodes as mk


nav = mk.MkNav("Getting Started")


@nav.route.page("Welcome to UPathTools", hide=["toc"], is_homepage=True)
def _(page: mk.MkPage) -> None:
    page += mk.MkTemplate("docs/index.md")


@nav.route.page("Installation", icon="octicon:download-16")
def _(page: mk.MkPage) -> None:
    """Installation instructions and dependencies."""
    page += mk.MkHeader("Installation", level=1)

    page += mk.MkAdmonition(
        "UPathTools extends UPath and fsspec with async capabilities and type safety.",
        title="About",
        typ="info",
    )

    page += mk.MkHeader("Basic Installation", level=2)
    page += mk.MkCode("pip install upathtools", language="bash")

    page += mk.MkHeader("Optional Dependencies", level=2)
    page += mk.MkCode(
        "# HTTP support with httpx\npip install upathtools[httpx]\n\n# All extras\npip install upathtools[all]",
        language="bash",
    )

    page += mk.MkDependencyGroups()


@nav.route.page("Quick Start", icon="octicon:rocket-16")
def _(page: mk.MkPage) -> None:
    """Quick introduction to using upathtools."""
    page += mk.MkTemplate("docs/quickstart.md")


@nav.route.page("Migration from fsspec", icon="octicon:sync-16")
def _(page: mk.MkPage) -> None:
    """Guide for migrating from fsspec."""
    page += mk.MkTemplate("docs/migration.md")


@nav.route.page("Dependencies", hide="toc", icon="database")
def _(page: mk.MkPage) -> None:
    page += mk.MkDependencyTable(layout="badge")
    page += mk.MkPipDepTree(direction="LR")


if __name__ == "__main__":
    print(nav.to_markdown())
