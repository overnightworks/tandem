"""Bounded waits: every wait in the tests ends within a bound and fails loud when it passes."""

import asyncio
from collections.abc import Awaitable, Callable
from datetime import timedelta

BOUND_SECONDS = 15.0
BOUND = timedelta(seconds=BOUND_SECONDS)
_POLL_SECONDS = 0.01


async def within[T](awaitable: Awaitable[T], bound: float = BOUND_SECONDS) -> T:
    async with asyncio.timeout(bound):
        return await awaitable


async def until(condition: Callable[[], Awaitable[bool]], bound: float = BOUND_SECONDS) -> None:
    """Poll `condition` until it holds, failing when it does not within the bound."""
    async with asyncio.timeout(bound):
        while not await condition():
            await asyncio.sleep(_POLL_SECONDS)


async def until_expiry_moved(read_expiry_ms: Callable[[], Awaitable[float]], by_ms: float) -> None:
    """Wait until the expiry that `read_expiry_ms` reads is `by_ms` later than it is now."""
    target = await read_expiry_ms() + by_ms

    async def moved() -> bool:
        return await read_expiry_ms() >= target

    await until(moved)


async def elapsed(seconds: float) -> None:
    """Wait until `seconds` have passed on the loop clock, for a stimulus that is time itself."""
    loop = asyncio.get_running_loop()
    over_at = loop.time() + seconds

    async def over() -> bool:
        return loop.time() >= over_at

    await until(over)


def block_loop_for(seconds: float) -> None:
    """Hold the loop, for a handler that cannot await, until `seconds` have passed on its clock."""
    loop = asyncio.get_running_loop()
    over_at = loop.time() + seconds
    while loop.time() < over_at:
        pass
