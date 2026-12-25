"""Lock for starting a sandbox once."""

import asyncio


class SessionLock:
    """Lets one operation start the sandbox while others that need it wait.

    `async with self._session_lock():` gives one `asyncio.Lock` per event loop. A single
    one can't be used in a second loop once an operation had to wait for it, but a
    filesystem can (closed and used again with another `asyncio.run`).
    """

    def __init__(self) -> None:
        self._loop: asyncio.AbstractEventLoop | None = None
        self._lock = asyncio.Lock()

    def __call__(self) -> asyncio.Lock:
        loop = asyncio.get_running_loop()
        if loop is not self._loop:
            self._loop, self._lock = loop, asyncio.Lock()
        return self._lock
