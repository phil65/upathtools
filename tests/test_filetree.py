"""Directory tree rendering (get_directory_tree, the jinjarope filter)."""

import re
from typing import TYPE_CHECKING

import pytest

from upathtools.filetree import get_directory_tree, setup_jinjarope_filters


if TYPE_CHECKING:
    from pathlib import Path


@pytest.fixture
def tree(tmp_path: Path) -> Path:
    for rel in ["src/pkg/a.py", "src/pkg/b.txt", "README.md", ".hidden/h.txt"]:
        p = tmp_path / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(rel)
    (tmp_path / "empty").mkdir()
    return tmp_path


def _names(text: str) -> list[str]:
    return re.findall(r"`([^`]+)`", text)


def test_default_tree(tree: Path) -> None:
    text = get_directory_tree(tree, show_icons=False)
    assert _names(text) == [tree.name, "empty", "src", "pkg", "a.py", "b.txt", "README.md"]
    assert "┣━━" in text
    assert "┗━━" in text


def test_hidden_extensions_and_patterns(tree: Path) -> None:
    names = _names(get_directory_tree(tree, show_icons=False, show_hidden=True))
    assert ".hidden" in names
    assert "h.txt" in names
    names = _names(get_directory_tree(tree, show_icons=False, allowed_extensions={".py"}))
    assert "a.py" in names
    assert "b.txt" not in names
    names = _names(get_directory_tree(tree, show_icons=False, exclude_pattern=re.compile("src")))
    assert "src" not in names
    assert "a.py" not in names


def test_hide_empty_and_depth(tree: Path) -> None:
    names = _names(get_directory_tree(tree, show_icons=False, hide_empty=True))
    assert "empty" not in names
    names = _names(get_directory_tree(tree, show_icons=False, max_depth=0))
    assert names == [tree.name, "empty", "src", "README.md"]


def test_details(tree: Path) -> None:
    text = get_directory_tree(tree, show_icons=False, show_size=True, show_permissions=True)
    assert "README.md (9 Bytes, -rw" in text


def test_sorting(tree: Path) -> None:
    names = _names(get_directory_tree(tree, show_icons=False, reverse_sort=True))
    # Directories stay grouped; reversed order puts files first
    assert names.index("README.md") < names.index("src")


def test_missing_root_raises(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError):
        get_directory_tree(tmp_path / "missing")


def test_jinjarope_filter() -> None:
    from types import SimpleNamespace

    env = SimpleNamespace(filters={})
    setup_jinjarope_filters(env)
    assert env.filters["get_directory_tree"] is get_directory_tree
