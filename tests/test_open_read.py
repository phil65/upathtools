"""The size in info() need not be the length of the bytes a filesystem serves."""

from typing import Any

from pydantic import BaseModel
import pytest

from upathtools.filesystems import (
    BaseModelFileSystem,
    BaseModelInstanceFileSystem,
    MarkdownFileSystem,
)
from upathtools.filesystems.base import BaseAsyncFileSystem


def test_open_markdown_section() -> None:
    text = "# Title\nA café"
    fs = MarkdownFileSystem.from_content(text.encode())
    with fs.open("Title") as file:
        assert file.read() == text.encode()
    path = fs.get_upath("Title")
    assert path.read_bytes() == text.encode()
    assert path.read_text(encoding="utf-8") == text


def test_open_model_fields() -> None:
    class Person(BaseModel):
        name: str = "Ann"
        age: int = 42

    model = BaseModelFileSystem(Person)
    assert model.get_upath("name").read_bytes() == model.cat_file("name")
    instance = BaseModelInstanceFileSystem(Person())
    for field in ("name", "age"):
        assert instance.get_upath(field).read_bytes() == instance.cat_file(field)


class StoreFS(BaseAsyncFileSystem[Any]):
    """Record the byte ranges requested from a store with a given reported size."""

    protocol = "testread"
    cachable = False

    def __init__(self, data: bytes, size: int | None) -> None:
        super().__init__()
        self.data = data
        self.reported = size
        self.requests: list[tuple[int | None, int | None]] = []

    async def _info(self, path: str, **kwargs: Any) -> dict[str, Any]:
        return {"name": path, "size": self.reported, "type": "file"}

    async def _cat_file(
        self, path: str, start: int | None = None, end: int | None = None, **kwargs: Any
    ) -> bytes:
        self.requests.append((start, end))
        return self.data[start:end]


@pytest.mark.parametrize("size", [None, 0, 2, 4, 8, 12])
def test_open_wrong_size(size: int | None) -> None:
    data = b"0123456789"
    fs = StoreFS(data, size)
    with fs.open("file", block_size=4) as file:
        assert file.size == len(data)
        assert file.read(2) == data[:2]
        file.seek(-3, 2)
        assert file.read() == data[-3:]
    assert fs.requests.count((None, None)) == 1


def test_open_large_file_still_reads_ranges() -> None:
    data = bytes(range(100))
    fs = StoreFS(data, len(data))
    with fs.open("file", block_size=4) as file:
        file.seek(10)
        assert file.read(2) == data[10:12]
    assert all(
        start is not None and end is not None and end - start < len(data)
        for start, end in fs.requests
    )


@pytest.mark.parametrize("data", [b"", b"abcd"])
def test_open_small_file_only_reads_once(data: bytes) -> None:
    fs = StoreFS(data, len(data))
    with fs.open("file", block_size=4) as file:
        assert file.read() == data
        file.seek(0)
        assert file.read() == data
    assert fs.requests == [(None, None)]


def test_open_explicit_size() -> None:
    fs = StoreFS(b"abc", None)
    with fs.open("file", size=3) as file:
        assert not fs.requests
        assert file.read() == b"abc"
