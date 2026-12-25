"""Tests for MarkdownFileSystem."""

import pytest

from upathtools.filesystems import MarkdownFileSystem


def _fs(text: str) -> MarkdownFileSystem:
    return MarkdownFileSystem.from_content(text.encode())


def _sections(fs: MarkdownFileSystem, path: str) -> list[str]:
    return [name.rsplit("/", 1)[-1] for name in fs.ls(path, detail=False)]


@pytest.mark.parametrize(
    ("opening", "closing"),
    [("```bash", "```"), ("~~~", "~~~~"), ("  ```", "   ``` "), ("````md\n```\n# a", "````")],
)
def test_headers_in_code_blocks(opening: str, closing: str) -> None:
    block = f"{opening}\n# update pip first\npip install x\n~~\n{closing}"
    fs = _fs(f"# Guide\n## Install\n{block}\nThen restart.\n## Usage\ntext")
    assert _sections(fs, "/") == ["Guide"]
    assert _sections(fs, "Guide") == ["Install", "Usage"]
    assert fs.cat_file("Guide/Install").decode() == f"## Install\n{block}\nThen restart."


def test_inline_code_is_no_fence() -> None:
    fs = _fs("# A\n```inline``` text\n# B\n``\n# C\n    ```\n# D")
    assert _sections(fs, "/") == ["A", "B", "C", "D"]


@pytest.mark.parametrize(
    "block",
    [
        "    ```sh\n    # a\n   ```",
        "\t```sh\n\t# a\n\t```",
        "    ```sh\n    # a\n```",
        "    ~~~\n    # a\n    ```\n  ~~~",
        "    ```sh\n    # never closed\n",
        "```md\n    ```\n# a\n```",  # indented too far to close it
    ],
)
def test_code_blocks_in_lists(block: str) -> None:
    fs = _fs(f"# A\n1. x\n{block}\n## B\n```\n# a\n```\n## C\ntext")
    assert _sections(fs, "A") == ["B", "C"]


def test_repeated_headers() -> None:
    text = (
        "# G\n## Usage\n### Example\nfirst\n## Usage\nsecond\n## Usage (2)\nthird\n# G2\n## Usage"
    )
    fs = _fs(text)
    assert _sections(fs, "G") == ["Usage", "Usage (2)", "Usage (2) (2)"]
    assert fs.cat_file("G/Usage/Example") == b"### Example\nfirst"
    assert fs.cat_file("G/Usage (2)") == b"## Usage\nsecond"
    assert fs.cat_file("G/Usage (2) (2)") == b"## Usage (2)\nthird"
    assert _sections(fs, "G2") == ["Usage"]


def test_header_with_slashes() -> None:
    fs = _fs("# G\n## Input/Output\nio\n### GET /users\nlist")
    assert _sections(fs, "G") == ["Input%2FOutput"]
    assert fs.cat_file("G/Input%2FOutput") == b"## Input/Output\nio"
    assert fs.info("G/Input%2FOutput")["type"] == "directory"
    assert fs.cat_file("G/Input%2FOutput/GET %2Fusers") == b"### GET /users\nlist"
    assert [p.name for p in fs.get_upath("G").iterdir()] == ["Input%2FOutput"]


def test_code_block_that_starts_on_the_line_of_a_list_item() -> None:
    fs = MarkdownFileSystem.from_content(b"- ```sh\n  # comment\n  ```\n\n# Usage\n")
    assert fs.ls("", detail=False) == ["Usage"]
