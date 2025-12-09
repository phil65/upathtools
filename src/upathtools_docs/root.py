"""Root of the documentation tree."""

from __future__ import annotations

import mknodes as mk

from upathtools_docs import (
    async_ops,
    base_classes,
    filesystems,
    getting_started,
    helpers,
    type_safety,
)


class Build:
    """Class for building the documentation tree."""

    @classmethod
    def build(cls, root: mk.MkNav, theme: mk.Theme) -> mk.MkNav:
        b = cls()
        b.on_theme(theme)
        return b.on_root(root)

    def on_theme(self, theme: mk.Theme) -> None:
        theme.error_page.content = mk.MkAdmonition("Page does not exist!")
        if isinstance(theme, mk.MaterialTheme):
            theme.content_area_width = 1300
            theme.tooltip_width = 800

    def on_root(self, nav: mk.MkNav) -> mk.MkNav:
        nav.page_template.announcement_bar = mk.MkMetadataBadges("websites")
        nav += getting_started.nav
        nav += async_ops.nav
        nav += type_safety.nav
        nav += base_classes.nav
        nav += helpers.nav
        nav += filesystems.nav
        nav.add_doc(section_name="API", flatten_nav=True, recursive=True)
        return nav


if __name__ == "__main__":
    nav = mk.MkNav()
    bld = Build()
    bld.on_root(nav)
    for node in nav.iter_nodes():
        if isinstance(node, mk.MkPage):
            print(node)
