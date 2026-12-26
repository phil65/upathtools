import io
import tarfile

import pytest

from upathtools.filesystems.file_filesystems.tar_fs import TarFileSystem


@pytest.fixture
def tar_fs(tmp_path) -> TarFileSystem:
    archive_path = tmp_path / "archive.tar"
    with tarfile.open(archive_path, "w") as archive:
        content = b"hello"
        member = tarfile.TarInfo("dir/file.txt")
        member.size = len(content)
        archive.addfile(member, io.BytesIO(content))

    return TarFileSystem(str(archive_path))


def test_open_leading_slash_path(tar_fs: TarFileSystem) -> None:
    with tar_fs.open("/dir/file.txt", "rb") as file:
        assert file.read() == b"hello"


def test_open_missing_path_raises_file_not_found(tar_fs: TarFileSystem) -> None:
    with pytest.raises(FileNotFoundError, match=r"missing\.txt"):
        tar_fs.open("missing.txt", "rb")


def test_open_directory_raises_is_a_directory(tar_fs: TarFileSystem) -> None:
    with pytest.raises(IsADirectoryError, match="dir"):
        tar_fs.open("dir", "rb")
