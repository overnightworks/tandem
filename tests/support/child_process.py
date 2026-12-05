# ruff: noqa: T201 - this module owns the report line a child process prints to its parent test
"""The line protocol between a child process and the test that started it.

The child reports one line at a time with `report`; the parent starts the child with `start`,
reads its lines with `read_line` and ends it with `stop`.
"""

import asyncio
import sys

from tests.support.waiting import within


def report(line: str) -> None:
    print(line, flush=True)


async def start(module: str, *arguments: str) -> asyncio.subprocess.Process:
    return await asyncio.create_subprocess_exec(
        sys.executable, "-m", module, *arguments, stdout=asyncio.subprocess.PIPE
    )


async def read_line(process: asyncio.subprocess.Process) -> str:
    assert process.stdout is not None
    return (await within(process.stdout.readline())).decode().strip()


async def stop(process: asyncio.subprocess.Process) -> None:
    if process.returncode is None:
        process.kill()
    await process.wait()
