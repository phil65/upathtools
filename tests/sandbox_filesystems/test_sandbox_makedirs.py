"""Creating sandbox directories through both path APIs and fsspec, without live sessions."""

from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from upathtools.filesystems.sandbox_filesystems import (
    E2BFS,
    SRTFS,
    BeamFS,
    CloudflareFS,
    CodexFS,
    HopXFS,
    MicrosandboxFS,
    ModalFS,
    SpritesFS,
    VercelFS,
)


@pytest.mark.parametrize(
    "backend",
    [
        BeamFS,
        CloudflareFS,
        CodexFS,
        E2BFS,
        HopXFS,
        MicrosandboxFS,
        ModalFS,
        SRTFS,
        SpritesFS,
        VercelFS,
    ],
)
async def test_makedirs_uses_sandbox_mkdir(backend, monkeypatch) -> None:
    options: dict[str, str] = {}
    if backend is CloudflareFS:
        options = {"base_url": "https://example.invalid"}
    elif backend is SpritesFS:
        options = {"sprite_name": "test", "token": "test"}
    fs = backend(asynchronous=True, **options)
    monkeypatch.setattr(fs, "_info", AsyncMock(side_effect=FileNotFoundError))
    mkdir = AsyncMock()
    monkeypatch.setattr(fs, "_mkdir", mkdir)

    await fs._makedirs("/work/sub")
    mkdir.assert_awaited_once_with("/work/sub", create_parents=True)


def test_srt_makedirs_propagates_errors(monkeypatch) -> None:
    fs = SRTFS()
    info = AsyncMock(side_effect=PermissionError)
    mkdir = AsyncMock(side_effect=PermissionError)
    monkeypatch.setattr(fs, "_info", info)
    monkeypatch.setattr(fs, "_mkdir", mkdir)
    with pytest.raises(PermissionError):
        fs.makedirs("/work", exist_ok=True)
    mkdir.assert_not_awaited()

    info.side_effect = FileNotFoundError
    with pytest.raises(PermissionError):
        fs.makedirs("/work")
    mkdir.assert_awaited_once_with("/work", create_parents=True)


async def test_makedirs_race_only_accepts_a_directory(monkeypatch) -> None:
    fs = SRTFS(asynchronous=True)
    monkeypatch.setattr(fs, "_info", AsyncMock(side_effect=FileNotFoundError))
    monkeypatch.setattr(fs, "_mkdir", AsyncMock(side_effect=FileExistsError))
    monkeypatch.setattr(fs, "_isdir", AsyncMock(side_effect=[True, False]))

    await fs._makedirs("/work", exist_ok=True)
    with pytest.raises(FileExistsError):
        await fs._makedirs("/work", exist_ok=True)


@pytest.mark.parametrize("proxy", [False, True])
async def test_sandbox_amkdir(tmp_path, monkeypatch, *, proxy: bool) -> None:
    async def metadata(path):
        item = tmp_path / path.lstrip("/")
        if not item.exists():
            raise FileNotFoundError("not found")
        return SimpleNamespace(is_directory=item.is_dir(), created_at_ms=0, modified_at_ms=0)

    async def create(path, *, recursive):
        (tmp_path / path.lstrip("/")).mkdir(parents=recursive)

    api = SimpleNamespace(get_metadata=metadata, create_directory=create)
    client = SimpleNamespace(fs=api)
    monkeypatch.setattr(CodexFS, "_get_client", AsyncMock(return_value=client))
    fs = CodexFS(asynchronous=True)
    folder = fs.get_upath("/work/sub folder", as_async=proxy)
    with pytest.raises(FileNotFoundError):
        await folder.amkdir()
    assert not (tmp_path / "work").exists()

    await folder.amkdir(parents=True)
    assert (tmp_path / "work/sub folder").is_dir()
    with pytest.raises(FileExistsError):
        await folder.amkdir(parents=True)
    await folder.amkdir(parents=True, exist_ok=True)

    await fs.get_upath("/work/leaf", as_async=proxy).amkdir()
    assert (tmp_path / "work/leaf").is_dir()
    (tmp_path / "file").write_text("keep")
    with pytest.raises(NotADirectoryError):
        await fs.get_upath("/file/child", as_async=proxy).amkdir()
    with pytest.raises(FileExistsError):
        await fs.get_upath("/file", as_async=proxy).amkdir(parents=True, exist_ok=True)
    assert (tmp_path / "file").read_text() == "keep"
