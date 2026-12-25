"""Whether a path exists, for names the system doesn't allow."""

from typing import TYPE_CHECKING

import pytest

from upathtools.filesystems import AsyncLocalFileSystem


if TYPE_CHECKING:
    from pathlib import Path


@pytest.mark.parametrize("name", ["a" * 5000, "a\0b", "*", "a?", "missing/a"])
async def test_impossible_names_do_not_exist(tmp_path: Path, name: str) -> None:
    fs = AsyncLocalFileSystem()
    assert not await fs._exists(f"{tmp_path}/{name}")
    assert not fs.exists(f"{tmp_path}/{name}")
    assert await fs._exists(str(tmp_path))
