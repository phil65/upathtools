"""Operations that start together share one sandbox (the SDK's create call is replaced)."""

import asyncio
import time
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, Self

import pytest

from upathtools.filesystems import (
    E2BFS,
    BeamFS,
    HopXFS,
    MicrosandboxFS,
    ModalFS,
    VercelFS,
)
from upathtools.filesystems.sandbox_filesystems.codex_fs import CodexFS


if TYPE_CHECKING:
    from collections.abc import Callable


class Boxes(list[SimpleNamespace]):
    """Records what the fake SDK calls create."""

    error: Exception | None = None

    def new(self) -> SimpleNamespace:
        if self.error is not None:
            raise self.error
        number = f"box{len(self) + 1}"

        async def stop() -> None:
            self.remove(box)

        box = SimpleNamespace(name=number, object_id=number, kill=stop, stop=stop)
        # Beam's instance has a method, E2B's and HopX's have an attribute
        box.sandbox_id = (lambda: number) if self.beam else number
        self.append(box)
        return box

    beam = False


def _e2b(boxes: Boxes, monkeypatch: pytest.MonkeyPatch) -> E2BFS:
    from e2b_code_interpreter import AsyncSandbox

    monkeypatch.setattr(AsyncSandbox, "create", _create(boxes))
    return E2BFS(asynchronous=True)


def _hopx(boxes: Boxes, monkeypatch: pytest.MonkeyPatch) -> HopXFS:
    from hopx_ai import AsyncSandbox

    monkeypatch.setattr(AsyncSandbox, "create", _create(boxes))
    return HopXFS(asynchronous=True)


def _microsandbox(boxes: Boxes, monkeypatch: pytest.MonkeyPatch) -> MicrosandboxFS:
    microsandbox = pytest.importorskip("microsandbox")  # not available on every platform
    monkeypatch.setattr(microsandbox, "Sandbox", SimpleNamespace(create=_create(boxes)))
    return MicrosandboxFS(asynchronous=True)


def _modal(boxes: Boxes, monkeypatch: pytest.MonkeyPatch) -> ModalFS:
    import modal

    async def lookup(*args: Any, **kwargs: Any) -> SimpleNamespace:
        await asyncio.sleep(0)
        return SimpleNamespace()

    app = SimpleNamespace(lookup=SimpleNamespace(aio=lookup))
    sandbox = SimpleNamespace(create=SimpleNamespace(aio=_create(boxes)))
    monkeypatch.setattr(modal, "App", app)
    monkeypatch.setattr(modal, "Sandbox", sandbox)
    return ModalFS(asynchronous=True)


def _beam(boxes: Boxes, monkeypatch: pytest.MonkeyPatch) -> BeamFS:
    beam = pytest.importorskip("beam")  # not available on every platform
    boxes.beam = True

    def create() -> SimpleNamespace:  # runs in a thread
        time.sleep(0.05)
        return boxes.new()

    sandbox = SimpleNamespace(create=create)
    monkeypatch.setattr(beam, "Sandbox", lambda **kwargs: sandbox)
    return BeamFS(asynchronous=True, image=object())


def _vercel(boxes: Boxes, monkeypatch: pytest.MonkeyPatch) -> VercelFS:
    fs = VercelFS(asynchronous=True)
    client = SimpleNamespace(create_sandbox=_create(boxes))
    monkeypatch.setattr(fs, "_get_client", lambda: client)
    return fs


def _create(boxes: Boxes) -> Callable[..., Any]:
    async def create(*args: Any, **kwargs: Any) -> SimpleNamespace:
        await asyncio.sleep(0)  # the API call
        return boxes.new()

    return create


FACTORIES: dict[str, Callable[[Boxes, pytest.MonkeyPatch], Any]] = {
    "beam": _beam,
    "e2b": _e2b,
    "hopx": _hopx,
    "microsandbox": _microsandbox,
    "modal": _modal,
    "vercel": _vercel,
}


@pytest.mark.parametrize("name", FACTORIES)
async def test_concurrent_first_calls_start_one_sandbox(
    name: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    boxes = Boxes()
    fs = FACTORIES[name](boxes, monkeypatch)
    sandboxes = await asyncio.gather(*(fs._get_sandbox() for _ in range(3)), fs.set_session())
    assert len(boxes) == 1
    assert sandboxes[:3] == [boxes[0]] * 3
    assert await fs._get_sandbox() is boxes[0]


@pytest.mark.parametrize("name", FACTORIES)
async def test_failed_start_can_be_repeated(name: str, monkeypatch: pytest.MonkeyPatch) -> None:
    boxes = Boxes()
    boxes.error = RuntimeError("no quota")
    fs = FACTORIES[name](boxes, monkeypatch)
    results = await asyncio.gather(*(fs._get_sandbox() for _ in range(2)), return_exceptions=True)
    assert [str(result) for result in results] == ["no quota"] * 2
    boxes.error = None
    assert await fs._get_sandbox() is boxes[0]


def test_concurrent_calls_in_a_second_event_loop(monkeypatch: pytest.MonkeyPatch) -> None:
    """Used and closed in one `asyncio.run`, then again in another."""
    boxes = Boxes()
    fs = _e2b(boxes, monkeypatch)

    async def use() -> None:
        await asyncio.gather(*(fs.set_session() for _ in range(3)))
        assert len(boxes) == 1
        await fs.close_session()
        assert not boxes
        fs._sandbox_id = None  # a killed sandbox can't be connected to again

    asyncio.run(use())
    asyncio.run(use())


async def test_codex_client_is_started_once_and_before_its_use(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from codexed import client as codex_client

    clients: list[Any] = []

    class Client:
        started = False

        def __init__(self) -> None:
            clients.append(self)

        async def __aenter__(self) -> Self:
            await asyncio.sleep(0)
            self.started = True
            return self

    async def started(fs: CodexFS) -> bool:
        return (await fs._get_client()).started  # type: ignore[attr-defined]

    monkeypatch.setattr(codex_client, "CodexClient", Client)
    fs = CodexFS(asynchronous=True)
    assert await asyncio.gather(*(started(fs) for _ in range(3))) == [True] * 3
    assert len(clients) == 1
