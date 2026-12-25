"""Wiki filesystem: paths stay inside the wiki, the token stays out of the clone.

No network: git's `insteadOf` redirects the wiki's URL to a local bare repository.
"""

import os
import pathlib
import shutil
import subprocess
import sys
import tempfile
import traceback
from typing import TYPE_CHECKING, Any

import pytest

from upathtools.filesystems import WikiFileSystem


if TYPE_CHECKING:
    from collections.abc import Iterator

TOKEN = "FAKETOKEN"
SECRET = "host secret"

no_windows = pytest.mark.skipif(sys.platform == "win32", reason="needs symlinks / POSIX names")
only_windows = pytest.mark.skipif(sys.platform != "win32", reason="Windows path syntax")

# Relative to the clone, `host.txt` is a file next to it
OUTSIDE = [
    "../host.txt",
    "/../host.txt",
    "sub/../../host.txt",
    pytest.param("..\\host.txt", marks=only_windows),
    pytest.param("sub\\..\\..\\host.txt", marks=only_windows),
    pytest.param("{tmp}\\host.txt", marks=only_windows),
    pytest.param("{tmp}/host.txt", marks=only_windows),
    pytest.param("Link.md", marks=no_windows),
    pytest.param("linked/host.txt", marks=no_windows),
    pytest.param("sub/linked/host.txt", marks=no_windows),
]
GIT_DIR = [
    ".git/config",
    "/.git/config",
    "sub/../.git/config",
    "sub/.git/config",
    ".GIT/config",
    ".git./config",
    ".git /config",
    ".git::$INDEX_ALLOCATION/config",
    "git~1/config",
    ".g\u200cit/config",
    pytest.param(".git\\config", marks=only_windows),
    pytest.param("GitLink.md", marks=no_windows),
]


def _git(*args: str, cwd: str | pathlib.Path) -> str:
    cmd = ["git", *args]
    env = {
        k: v
        for k, v in os.environ.items()
        if k not in ("GIT_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE", "GIT_COMMON_DIR")
    }
    return subprocess.run(cmd, cwd=cwd, env=env, check=True, capture_output=True, text=True).stdout


@pytest.fixture
def git_config(tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch) -> pathlib.Path:
    """The only git config used, and temporary directories (the clone) in tmp_path."""
    config = tmp_path / "gitconfig"
    config.write_text("[user]\nname=t\nemail=t@t\n[init]\ndefaultBranch=master\n")
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", str(config))
    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")
    monkeypatch.setenv("GIT_TERMINAL_PROMPT", "0")
    monkeypatch.setattr(tempfile, "tempdir", str(tmp_path))
    return config


@pytest.fixture
def bare(tmp_path: pathlib.Path, git_config: pathlib.Path) -> pathlib.Path:
    """The wiki's remote. Where possible with symlinks, inside and to the outside."""
    bare, seed = tmp_path / "bare.git", tmp_path / "seed"
    (tmp_path / "host.txt").write_text(SECRET)
    _git("init", "--bare", str(bare), cwd=tmp_path)
    _git("init", str(seed), cwd=tmp_path)
    (seed / "sub").mkdir()
    (seed / "Home.md").write_text("home")
    (seed / "sub" / "Page.md").write_text("page")
    if sys.platform != "win32":
        (seed / "Alias.md").symlink_to("Home.md")
        (seed / "Link.md").symlink_to(tmp_path / "host.txt")
        (seed / "New.md").symlink_to(tmp_path / "new.txt")  # dangling
        (seed / "GitLink.md").symlink_to(".git/config")
        (seed / "linked").symlink_to(tmp_path)
        (seed / "sub" / "linked").symlink_to(tmp_path)
    _git("add", "-A", cwd=seed)
    _git("commit", "-m", "init", cwd=seed)
    _git("push", str(bare), "HEAD:master", cwd=seed)
    return bare


@pytest.fixture
def fs(bare: pathlib.Path, git_config: pathlib.Path) -> Iterator[WikiFileSystem]:
    fs = WikiFileSystem("o", "r", token=TOKEN, skip_instance_cache=True)
    with git_config.open("a") as f:
        f.write(f'[url "{bare.as_posix()}"]\ninsteadOf={fs.auth_url}\n')
    fs.ls("", detail=False)  # clones
    yield fs
    fs.close()


def _snapshot(fs: WikiFileSystem) -> dict[str, bytes | None]:
    """The host's files around the clone, and the clone's git config."""
    clone = pathlib.Path(fs.temp_dir)
    files = {p.name: p.read_bytes() if p.is_file() else None for p in clone.parent.iterdir()}
    return files | {"config": (clone / ".git" / "config").read_bytes()}


def _names(paths: list[Any]) -> set[str]:
    return {pathlib.Path(p).name for p in paths}


@pytest.mark.parametrize("path", [*OUTSIDE, *GIT_DIR])
def test_no_reads_outside_the_wiki(fs: WikiFileSystem, path: str) -> None:
    path = path.replace("{tmp}", str(pathlib.Path(fs.temp_dir).parent))
    assert not fs.exists(path)
    assert not fs.isfile(path)
    assert not fs.isdir(path)
    for read in (fs.cat_file, fs.info, fs.ls, fs.size, lambda p: fs.open(p, "rb")):
        with pytest.raises(PermissionError):
            read(path)
    assert not fs.find(path)
    assert not fs.glob(path)


@pytest.mark.parametrize("path", [*OUTSIDE, *GIT_DIR])
def test_no_writes_outside_the_wiki(fs: WikiFileSystem, path: str) -> None:
    path = path.replace("{tmp}", str(pathlib.Path(fs.temp_dir).parent))
    before = _snapshot(fs)

    def write_file(path: str) -> None:
        with fs.open(path, "wb") as f:
            f.write(b"changed")

    for write in (lambda p: fs.pipe_file(p, b"changed"), write_file, fs.rm_file):
        with pytest.raises(PermissionError):
            write(path)
        assert _snapshot(fs) == before
    # Not implemented for wikis: must not become a way out either
    for write in (
        fs.rm,
        lambda p: fs.copy("Home.md", p),
        lambda p: fs.copy(p, "Copy.md"),
        lambda p: fs.mv("Home.md", p),
    ):
        with pytest.raises((OSError, NotImplementedError)):
            write(path)
        assert _snapshot(fs) == before


@pytest.mark.parametrize("path", ["../new/page.md", "../new.md", ".git/hooks/pre-commit"])
def test_no_new_files_outside_the_wiki(fs: WikiFileSystem, path: str) -> None:
    before = _snapshot(fs)
    with pytest.raises(PermissionError):
        fs.pipe_file(path, b"new")
    fs.mkdir(path)
    fs.makedirs(path)
    assert _snapshot(fs) == before
    assert not (pathlib.Path(fs.temp_dir) / path).exists()


@pytest.mark.parametrize("path", ["..", "../", ".git", "sub/../.."])
def test_no_listings_outside_the_wiki(fs: WikiFileSystem, path: str) -> None:
    with pytest.raises(PermissionError):
        fs.ls(path)
    assert not fs.isdir(path)
    assert not fs.find(path)
    assert not fs.glob(f"{path}/*")


@no_windows
def test_dangling_symlink_is_not_written_through(
    fs: WikiFileSystem, tmp_path: pathlib.Path
) -> None:
    with pytest.raises(PermissionError):
        fs.pipe_file("New.md", b"new")
    assert not (tmp_path / "new.txt").exists()


@no_windows
def test_listing_leaves_out_symlinks_to_the_outside(fs: WikiFileSystem) -> None:
    assert _names(fs.ls("", detail=False)) == {"Home.md", "Alias.md"}
    assert _names([i["name"] for i in fs.ls("", detail=True)]) == {"Home.md", "Alias.md"}
    assert _names(fs.find("")) == {"Home.md", "Alias.md"}


@no_windows
def test_symlinks_inside_the_wiki_work(fs: WikiFileSystem, bare: pathlib.Path) -> None:
    assert fs.cat_file("Alias.md") == b"home"
    fs.rm_file("Alias.md")  # the link, not the page
    pages = _git("ls-tree", "--name-only", "master", cwd=bare).split()
    assert "Alias.md" not in pages
    assert "Home.md" in pages


@no_windows
@pytest.mark.parametrize("operation", ["cat_file", "pipe_file", "rm_file"])
def test_path_is_checked_after_the_pull(
    fs: WikiFileSystem, tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch, operation: str
) -> None:
    """A pull can replace a directory by a symlink."""
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "Page.md").write_text(SECRET)

    async def pull() -> bool:
        directory = pathlib.Path(fs.temp_dir) / "sub"
        shutil.rmtree(directory)
        directory.symlink_to(outside)
        return True

    monkeypatch.setattr(fs, "_pull_latest_changes", pull)
    fs._last_pull = None
    args = (b"changed",) if operation == "pipe_file" else ()
    with pytest.raises(PermissionError):
        getattr(fs, operation)("sub/Page.md", *args)
    assert (outside / "Page.md").read_text() == SECRET


def test_pages_can_be_written_and_deleted(fs: WikiFileSystem, bare: pathlib.Path) -> None:
    fs.pipe_file("new/Some-Page.md", b"new")
    assert _git("show", "master:new/Some-Page.md", cwd=bare) == "new"
    assert fs.cat_file("sub/../new/Some-Page.md") == b"new"
    fs.rm_file("new/Some-Page.md")
    assert "Some-Page" not in _git("ls-tree", "-r", "--name-only", "master", cwd=bare)


@no_windows
def test_paths_are_no_git_options(fs: WikiFileSystem, bare: pathlib.Path) -> None:
    host_file = pathlib.Path(fs.temp_dir).parent / "host.txt"
    path = f"--pathspec-from-file={host_file}"
    fs.pipe_file(path, b"page")
    assert _git("show", f"master:{path}", cwd=bare) == "page"


@no_windows
def test_paths_are_no_git_pathspecs(fs: WikiFileSystem, bare: pathlib.Path) -> None:
    path = ":/Home.md"  # as a pathspec: Home.md in the root
    fs.pipe_file(path, b"page")
    assert _git("show", f"master:{path}", cwd=bare) == "page"
    fs.rm_file(path)
    pages = _git("ls-tree", "-r", "--name-only", "master", cwd=bare).splitlines()
    assert path not in pages
    assert "Home.md" in pages


def test_token_is_not_in_the_clone(fs: WikiFileSystem) -> None:
    files = [p for p in pathlib.Path(fs.temp_dir, ".git").rglob("*") if p.is_file()]
    assert files
    assert not [p for p in files if TOKEN.encode() in p.read_bytes()]


def test_token_is_not_in_errors(git_config: pathlib.Path) -> None:
    fs = WikiFileSystem("o", "r", token=TOKEN, skip_instance_cache=True)
    _git("init", cwd=fs.temp_dir)
    _git("remote", "add", "origin", "elsewhere", cwd=fs.temp_dir)  # `git remote add` fails
    with pytest.raises(RuntimeError) as exc_info:
        fs.ls("")
    fs.close()
    assert TOKEN not in "".join(traceback.format_exception(exc_info.value))


@pytest.mark.parametrize(("host", "expected"), [("github.com", True), ("example.com", False)])
def test_git_gets_the_token_for_github_only(
    git_config: pathlib.Path, monkeypatch: pytest.MonkeyPatch, host: str, expected: bool
) -> None:
    monkeypatch.setenv("GIT_CONFIG_COUNT", "1")  # settings of the caller are kept
    monkeypatch.setenv("GIT_CONFIG_KEY_0", "user.name")
    monkeypatch.setenv("GIT_CONFIG_VALUE_0", "caller")
    monkeypatch.setenv("GIT_ASKPASS", "")
    monkeypatch.setenv("SSH_ASKPASS", "")
    fs = WikiFileSystem("o", "r", token=TOKEN, skip_instance_cache=True)
    env = fs._git_env()
    fs.close()
    request = f"protocol=https\nhost={host}\nusername=x-access-token\n\n"
    cmd = ["git", "credential", "fill"]
    result = subprocess.run(
        cmd, input=request, env=env, check=False, capture_output=True, text=True
    )
    assert (f"password={TOKEN}" in result.stdout.splitlines()) is expected
    name = subprocess.check_output(["git", "config", "user.name"], env=env, text=True)
    assert name.strip() == "caller"
    assert TOKEN not in os.environ.values()


def test_fresh_instance_reads_and_removes_without_prior_ls(
    bare: pathlib.Path, git_config: pathlib.Path
) -> None:
    """Regression test for #24: exists/isfile/info/cat_file/rm_file clone on first use."""
    fs = WikiFileSystem("o", "r", token=TOKEN, skip_instance_cache=True)
    with git_config.open("a") as f:
        f.write(f'[url "{bare.as_posix()}"]\ninsteadOf={fs.auth_url}\n')
    try:
        assert fs.exists("Home.md")
        assert fs.isfile("Home.md")
        assert fs.isdir("sub")
        assert fs.info("Home.md")["name"] == "Home.md"
        assert fs.cat_file("Home.md") == b"home"
    finally:
        fs.close()

    # Fresh instance calling cat_file first
    fs2 = WikiFileSystem("o", "r", token=TOKEN, skip_instance_cache=True)
    try:
        assert fs2.cat_file("Home.md") == b"home"
    finally:
        fs2.close()

    # Fresh instance calling info first
    fs3 = WikiFileSystem("o", "r", token=TOKEN, skip_instance_cache=True)
    try:
        assert fs3.info("Home.md")["name"] == "Home.md"
    finally:
        fs3.close()

    # Fresh instance calling rm_file first
    fs4 = WikiFileSystem("o", "r", token=TOKEN, skip_instance_cache=True)
    try:
        fs4.rm_file("sub/Page.md")
        assert "sub/Page.md" not in _git("ls-tree", "-r", "--name-only", "master", cwd=bare)
    finally:
        fs4.close()


def test_fresh_clone_has_tracking_branch_for_writes_and_refresh(
    bare: pathlib.Path, tmp_path: pathlib.Path, git_config: pathlib.Path
) -> None:
    """Regression test for #23: writes push cleanly and refresh() updates working tree."""
    import fsspec.asyn

    seed = tmp_path / "seed"
    fs = WikiFileSystem("o", "r", token=TOKEN, pull_interval=0, skip_instance_cache=True)
    with git_config.open("a") as f:
        f.write(f'[url "{bare.as_posix()}"]\ninsteadOf={fs.auth_url}\n')
    try:
        fs.ls("", detail=False)
        # HEAD resolves to a local tracking branch
        branch = _git("rev-parse", "--abbrev-ref", "HEAD", cwd=fs.temp_dir).strip()
        assert branch == "master"

        # Remote update is picked up on refresh()
        (seed / "Home.md").write_text("v2")
        _git("add", "-A", cwd=seed)
        _git("commit", "-m", "v2", cwd=seed)
        _git("push", str(bare), "HEAD:master", cwd=seed)
        fsspec.asyn.sync(fs.loop, fs.refresh)
        assert fs.cat_file("Home.md") == b"v2"

        # Writing pushes cleanly to the bare repo
        fs.pipe_file("Created.md", b"new content")
        assert _git("show", "master:Created.md", cwd=bare) == "new content"

        # Deleting pushes cleanly to the bare repo
        fs.rm_file("Created.md")
        assert "Created.md" not in _git("ls-tree", "--name-only", "master", cwd=bare).split()
    finally:
        fs.close()


def test_failed_push_resets_local_clone(
    bare: pathlib.Path, tmp_path: pathlib.Path, git_config: pathlib.Path
) -> None:
    """Regression test for #23: a failed push must not leave unpushed files in the clone."""
    fs = WikiFileSystem("o", "r", token=TOKEN, skip_instance_cache=True)
    with git_config.open("a") as f:
        f.write(f'[url "{bare.as_posix()}"]\ninsteadOf={fs.auth_url}\n')
    try:
        fs.ls("", detail=False)
        # Point origin to a broken URL so push fails after commit
        _git(
            "remote", "set-url", "--push", "origin", str(tmp_path / "missing.git"), cwd=fs.temp_dir
        )
        with pytest.raises(RuntimeError, match="Error pushing changes"):
            fs.pipe_file("Unpushed.md", b"ghost")
        assert not fs.exists("Unpushed.md")
    finally:
        fs.close()


def test_concurrent_writes_all_arrive(fs: WikiFileSystem, bare: pathlib.Path) -> None:
    """Writes share the clone: a failed one must not reset what another one has committed."""
    pages = {f"P{i}.md": str(i).encode() for i in range(5)}
    fs.pipe(pages)  # concurrently
    fs.pipe_file("P0.md", b"0")  # nothing to commit
    names = _git("ls-tree", "--name-only", "master", cwd=bare).split()
    assert pages.keys() <= set(names)
