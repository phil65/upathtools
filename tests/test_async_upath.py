"""Tests for AsyncUPath."""

import pytest

from upathtools import AsyncUPath


async def test_atouch_keeps_existing_content(tmp_path):
    path = AsyncUPath(tmp_path / "file.txt")
    await path.awrite_text("hello")
    await path.atouch()
    assert await path.aread_text() == "hello"
    with pytest.raises(FileExistsError):
        await path.atouch(exist_ok=False)


async def test_atouch_creates_file(tmp_path):
    path = AsyncUPath(tmp_path / "new.txt")
    await path.atouch()
    assert await path.ais_file()


async def test_aunlink_missing_ok(tmp_path):
    path = AsyncUPath(tmp_path / "missing.txt")
    await path.aunlink(missing_ok=True)
    with pytest.raises(FileNotFoundError):
        await path.aunlink()


@pytest.fixture
def http_url(tmp_path):
    """A local HTTP server serving tmp_path."""
    from functools import partial
    from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
    import threading

    (tmp_path / "data.json").write_text('{"a": 1}')
    handler = partial(SimpleHTTPRequestHandler, directory=str(tmp_path))
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    yield f"http://127.0.0.1:{server.server_port}"
    server.shutdown()
    server.server_close()


async def test_aread_text_over_http(http_url):
    """A loop-bound filesystem (fsspec's aiohttp HTTP) is used on the running loop."""
    pytest.importorskip("aiohttp")
    path = AsyncUPath(f"{http_url}/data.json")
    assert await path.aread_text() == '{"a": 1}'
    assert await path.aexists()
