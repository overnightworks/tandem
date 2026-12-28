import asyncio
from collections.abc import Callable
from datetime import timedelta

import pytest
from logline.testing import LogStream
from redis.asyncio import Redis

from tandem import Liveness, Locks, LockState
from tandem.keys import lock_keys
from tandem.spans import milliseconds
from tests.support.backends import Backend
from tests.support.deadlines import redis_ms, until_redis_ms
from tests.support.leases import UNREADABLE_HOLDS, store_hold, stored_holds
from tests.support.locks import FAMILY, expiry_of, wipe
from tests.support.waiting import until

pytestmark = pytest.mark.integration

LASTS = timedelta(milliseconds=300)


async def test_concurrent_acquires_of_an_absent_name_give_exactly_one_a_generation(
    backend: Backend, new_locks: Callable[..., Locks]
):
    """Spec: LOCK-3."""
    pods = [new_locks(backend.new_client()) for _ in range(8)]

    results = await asyncio.gather(*(pod.acquire("gpu-0") for pod in pods))

    generations = [result for result in results if result is not None]
    assert len(generations) == 1
    assert len(generations[0]) >= 32


async def test_the_live_holder_acquiring_again_gets_none_and_its_expiry_stays(
    backend: Backend,
    new_locks: Callable[..., Locks],
    observer: Redis,
    key_prefix: str,
):
    """Spec: LOCK-3."""
    locks = new_locks(backend.new_client())
    generation = await locks.acquire("gpu-0")
    expiry = await expiry_of(observer, key_prefix, "gpu-0")

    assert await locks.acquire("gpu-0") is None

    assert await expiry_of(observer, key_prefix, "gpu-0") == expiry
    assert (await locks.state("gpu-0")).generation == generation


async def test_extending_moves_the_expiry_only_for_the_current_generation(
    backend: Backend,
    new_locks: Callable[..., Locks],
    observer: Redis,
    key_prefix: str,
):
    """Spec: LOCK-5."""
    client = backend.new_client()
    locks = new_locks(client)
    generation = await locks.acquire("gpu-0")
    assert generation is not None
    expiry = await expiry_of(observer, key_prefix, "gpu-0")
    await until_redis_ms(client, await redis_ms(client) + 20)

    assert await locks.extend("gpu-0", "not-the-generation") is False
    assert await expiry_of(observer, key_prefix, "gpu-0") == expiry
    assert await locks.extend("gpu-0", generation) is True

    assert await expiry_of(observer, key_prefix, "gpu-0") > expiry
    assert (await locks.state("gpu-0")).generation == generation


async def test_extending_after_the_expiry_returns_false_and_a_later_acquire_gets_a_new_generation(
    backend: Backend, new_locks: Callable[..., Locks]
):
    """Spec: LOCK-5."""
    client = backend.new_client()
    locks = new_locks(client, lasts=LASTS)
    generation = await locks.acquire("gpu-0")
    assert generation is not None
    await until_redis_ms(client, await redis_ms(client) + 2 * milliseconds(LASTS))

    assert await locks.extend("gpu-0", generation) is False
    assert await locks.state("gpu-0") == LockState(Liveness.GONE, None, None)
    later = await locks.acquire("gpu-0")

    assert later is not None
    assert later != generation


async def test_releasing_the_current_generation_frees_the_name_and_a_stale_one_keeps_the_lock(
    backend: Backend, new_locks: Callable[..., Locks]
):
    """Spec: LOCK-6."""
    locks = new_locks(backend.new_client())
    first = await locks.acquire("gpu-0")
    assert first is not None

    assert await locks.release("gpu-0", first) is True
    second = await locks.acquire("gpu-0")
    assert second is not None
    assert second != first
    assert await locks.release("gpu-0", first) is False

    assert (await locks.state("gpu-0")).generation == second


async def test_state_reads_alive_with_the_generation_and_the_time_left_and_gone_when_free(
    backend: Backend, new_locks: Callable[..., Locks]
):
    """Spec: LOCK-8."""
    locks = new_locks(backend.new_client(), lasts=timedelta(seconds=30))
    assert await locks.state("gpu-0") == LockState(Liveness.GONE, None, None)

    generation = await locks.acquire("gpu-0")
    held = await locks.state("gpu-0")

    assert held.liveness is Liveness.ALIVE
    assert held.generation == generation
    assert held.remaining is not None
    assert timedelta(0) < held.remaining <= locks.lasts


@pytest.mark.parametrize(("generation", "expiry_ms", "read", "has_remaining"), UNREADABLE_HOLDS)
async def test_state_of_a_held_lock_reads_alive_with_none_for_what_is_missing_or_unreadable(
    backend: Backend,
    new_locks: Callable[..., Locks],
    key_prefix: str,
    log_lines: LogStream,
    generation: bytes | None,
    expiry_ms: float | None,
    read: str | None,
    has_remaining: bool,
):
    """Spec: LOCK-25, LOG-5, LOG-45."""
    client = backend.new_client()
    locks = new_locks(backend.new_client())
    await locks.acquire("gpu-0")
    keys = lock_keys(key_prefix, FAMILY)
    await store_hold(client, keys, "gpu-0", generation=generation, expiry_ms=expiry_ms)
    before = await stored_holds(client, keys)

    held = await locks.state("gpu-0")

    assert held.liveness is Liveness.ALIVE
    assert held.generation == read
    assert (held.remaining is not None) is has_remaining
    (line,) = log_lines.events("lock_state_read.ended", logger="tandem.locks")
    assert (line["level"], line["outcome"], line["unreadable_count"]) == ("warning", "ok", 1)
    assert await stored_holds(client, keys) == before


# Real Redis only: fakeredis fails inside its script engine on an infinite reply.
async def test_state_of_a_held_lock_with_an_infinite_expiry_reads_alive_without_remaining(
    redis_url: str,
    make_client: Callable[..., Redis],
    new_locks: Callable[..., Locks],
    key_prefix: str,
    log_lines: LogStream,
):
    """Spec: LOCK-25, LOG-5, LOG-45."""
    client = make_client(redis_url)
    locks = new_locks(client)
    generation = await locks.acquire("gpu-0")
    await client.zadd(lock_keys(key_prefix, FAMILY).expiry, {"gpu-0": float("inf")})

    held = await locks.state("gpu-0")

    assert held == LockState(Liveness.ALIVE, generation, None)
    (line,) = log_lines.events("lock_state_read.ended", logger="tandem.locks")
    assert (line["level"], line["unreadable_count"]) == ("warning", 1)


async def test_state_reads_unknown_right_after_a_wipe_and_gone_once_lasts_have_passed(
    redis_url: str,
    make_client: Callable[..., Redis],
    new_locks: Callable[..., Locks],
    observer: Redis,
    key_prefix: str,
):
    """Spec: LOCK-8."""
    client = make_client(redis_url)
    locks = new_locks(client, lasts=LASTS)
    await wipe(observer, key_prefix)

    read_at = await redis_ms(client)
    first = await locks.state("gpu-0")

    async def settled() -> bool:
        return (await locks.state("gpu-0")).liveness is Liveness.GONE

    assert first == LockState(Liveness.UNKNOWN, None, None)
    await until(settled)
    assert await redis_ms(client) >= read_at + milliseconds(LASTS)


# Real Redis only: fakeredis may not keep the pace of 100 concurrent acquires within LASTS.
async def test_later_acquires_shrink_the_structures_of_names_that_expired_unacquired(
    redis_url: str,
    make_client: Callable[..., Redis],
    new_locks: Callable[..., Locks],
    observer: Redis,
    key_prefix: str,
):
    """Spec: LAYOUT-6."""
    client = make_client(redis_url)
    locks = new_locks(client, lasts=LASTS)
    keys = lock_keys(key_prefix, FAMILY)
    names = [f"download-{number}" for number in range(100)]
    await asyncio.gather(*(locks.acquire(name) for name in names))
    assert await observer.zcard(keys.expiry) == 100
    await until_redis_ms(client, await redis_ms(client) + 2 * milliseconds(LASTS))

    for number in range(3):
        await locks.acquire(f"later-{number}")

    remaining = await observer.zcard(keys.expiry)
    assert remaining < 100
    assert await observer.hlen(keys.generation) == remaining
