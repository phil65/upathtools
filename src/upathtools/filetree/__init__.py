"""Tree visualization package."""

from upathtools.filetree.filetree import (
    get_directory_tree,
    SortCriteria,
    DirectoryTree,
    TreeOptions,
)
from typing import Any


def setup_jinjarope_filters(env: Any) -> None:
    """Setup JinjaRope filters for filetree."""
    env.filters["get_directory_tree"] = get_directory_tree


__all__ = ["DirectoryTree", "SortCriteria", "TreeOptions", "get_directory_tree"]
