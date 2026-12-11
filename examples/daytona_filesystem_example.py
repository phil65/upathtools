"""Example demonstrating the Daytona filesystem (daytona SDK 2.x) with upathtools.

Needs `DAYTONA_API_KEY` (or `DAYTONA_JWT_TOKEN`). Install with `upathtools[daytona]`.
"""

import asyncio
from pathlib import Path
import tempfile

from daytona import AsyncDaytona

from upathtools.filesystems import DaytonaFS


async def own_sandbox() -> None:
    """DaytonaFS creates a sandbox, and deletes it in close_session()."""
    fs = DaytonaFS()
    try:
        await fs.set_session()
        print(f"Created sandbox: {fs._sandbox_id}")
        test_dir = "/tmp/daytona_demo"
        await fs._mkdir(f"{test_dir}/src")
        await fs._pipe_file(f"{test_dir}/hello.txt", b"Hello from Daytona!\n")
        await fs._pipe_file(f"{test_dir}/src/script.py", b"print('Hello from Daytona!')\n")
        print(f"Read back: {(await fs._cat_file(f'{test_dir}/hello.txt')).decode()!r}")
        print(f"First 5 bytes: {await fs._cat_file(f'{test_dir}/hello.txt', start=0, end=5)!r}")

        info = await fs._info(f"{test_dir}/hello.txt")
        print(f"Info: size={info['size']} mode={oct(info['mode'])} {info['permissions']}")

        for item in await fs._ls(test_dir):
            print(f"  {item['name']} ({item['type']}, {item['size']} bytes)")
        print(f"Python files: {await fs._glob(f'{test_dir}/**/*.py')}")
        for match in await fs._grep(test_dir, "Hello"):
            print(f"  {match.path}:{match.line_number}: {match.text}")

        await fs._chmod(f"{test_dir}/src/script.py", 0o755)
        await fs._mv(f"{test_dir}/hello.txt", f"{test_dir}/greeting.txt")
        with tempfile.TemporaryDirectory() as tmp:
            local = Path(tmp) / "greeting.txt"
            await fs._get_file(f"{test_dir}/greeting.txt", str(local))
            print(f"Downloaded: {local.read_text()!r}")
        await fs._rm(test_dir, recursive=True)
    finally:
        await fs.close_session()


async def shared_sandbox() -> None:
    """DaytonaFS on a sandbox the caller owns: kept, and its client left open."""
    async with AsyncDaytona() as client:
        sandbox = await client.v2.create()
        try:
            await sandbox.wait(until="started")
            fs = DaytonaFS(sandbox=sandbox)
            await fs._pipe_file("/tmp/shared.txt", b"written through DaytonaFS")
            result = await sandbox.process.run("cat /tmp/shared.txt")
            print(f"Sandbox sees: {result.stdout!r}")
        finally:
            await sandbox.delete()


if __name__ == "__main__":
    asyncio.run(own_sandbox())
    asyncio.run(shared_sandbox())
