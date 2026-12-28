"""Tools of the lease tests: a running `serve_lapses`, what it handled and a wiped app."""

import asyncio
from collections.abc import Awaitable, Callable
from contextlib import AbstractAsyncContextManager
from typing import NoReturn

import pytest
from redis.asyncio import Redis

from tandem import Lapse, Leases, Liveness
from tandem.keys import LeaseKeys, LockKeys, lapse_keys, lease_keys
from tests.support.deadlines import SERVING_EVERY, Handler, running
from tests.support.redis_client import typed_redis
from tests.support.waiting import until


class Handled(Handler[Lapse]):
    """The lapses a `serve_lapses` handler received, and how it is held or released."""


def serving(
    leases: Leases, handle: Callable[[Lapse], Awaitable[None]]
) -> AbstractAsyncContextManager[asyncio.Task[NoReturn]]:
    """Run `serve_lapses` with `handle` as a task for the body of the block."""
    return running(leases.serve_lapses(handle, every=SERVING_EVERY))


async def wipe(observer: Redis, key_prefix: str, family: str) -> None:
    """Delete every key of the family and the app's epoch: the state a Redis restart leaves."""
    keys = lease_keys(key_prefix, family)
    await observer.delete(*vars(keys).values(), *vars(lapse_keys(key_prefix, family)).values())


async def liveness_of(leases: Leases, holder: str) -> Liveness:
    """The liveness `state` reports for one holder."""
    return (await leases.state([holder]))[holder].liveness


async def until_gone(leases: Leases, holder: str) -> None:
    """Wait until `holder` reads GONE: absent, and `lasts` past since the epoch."""

    async def gone() -> bool:
        return await liveness_of(leases, holder) is Liveness.GONE

    await until(gone)


# What a live lease or lock stores as its generation (None: no field) and as its expiry in ms (None:
# as it was), with the generation `state` then answers and whether it answers a remaining time.
UNREADABLE_HOLDS = [
    pytest.param(b"\xff", None, None, True, id="a generation that is not text"),
    pytest.param(None, None, None, True, id="no generation"),
    pytest.param(b"\xff", 1e17, None, False, id="neither a generation nor a time it can read"),
    pytest.param(b"gen-1", 1e17, "gen-1", False, id="an expiry beyond a timedelta"),
]


async def store_hold(
    client: Redis,
    keys: LeaseKeys | LockKeys,
    name: str,
    *,
    generation: bytes | None,
    expiry_ms: float | None,
) -> None:
    """Overwrite what Redis holds of the live lease or lock of `name`."""
    if generation is None:
        await client.hdel(keys.generation, name)
    else:
        await client.hset(keys.generation, name, generation)
    if expiry_ms is not None:
        await client.zadd(keys.expiry, {name: expiry_ms})


async def stored_holds(client: Redis, keys: LeaseKeys | LockKeys) -> tuple[object, object]:
    """Every expiry and generation of a family, read by a client that does not decode."""
    return (
        await typed_redis(client).zrange(keys.expiry, 0, -1, withscores=True),
        await client.hgetall(keys.generation),
    )
