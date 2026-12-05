import asyncio
from collections.abc import Callable
from datetime import timedelta

import pytest
from redis.asyncio import Redis
from redis.asyncio.retry import Retry
from redis.backoff import NoBackoff

from tandem import LUA_KIT, Liveness, Locks, LockState
from tandem.keys import lock_keys
from tandem.spans import milliseconds
from tests.support.deadlines import redis_ms, until_redis_ms
from tests.support.locks import FAMILY, expiry_of, wipe
from tests.support.proxy import TcpProxy
from tests.support.waiting import until

LASTS = timedelta(milliseconds=300)


async def test_concurrent_acquires_of_an_absent_name_give_exactly_one_a_generation(
    redis_url: str, make_client: Callable[..., Redis], new_locks: Callable[..., Locks]
):
    """Spec: LOCK-3."""
    pods = [new_locks(make_client(redis_url)) for _ in range(8)]

    results = await asyncio.gather(*(pod.acquire("gpu-0") for pod in pods))

    generations = [result for result in results if result is not None]
    assert len(generations) == 1
    assert len(generations[0]) >= 32


async def test_the_live_holder_acquiring_again_gets_none_and_its_expiry_stays(
    redis_url: str,
    make_client: Callable[..., Redis],
    new_locks: Callable[..., Locks],
    observer: Redis,
    key_prefix: str,
):
    """Spec: LOCK-3."""
    locks = new_locks(make_client(redis_url))
    generation = await locks.acquire("gpu-0")
    expiry = await expiry_of(observer, key_prefix, "gpu-0")

    assert await locks.acquire("gpu-0") is None

    assert await expiry_of(observer, key_prefix, "gpu-0") == expiry
    assert (await locks.state("gpu-0")).generation == generation


async def test_extending_moves_the_expiry_only_for_the_current_generation(
    redis_url: str,
    make_client: Callable[..., Redis],
    new_locks: Callable[..., Locks],
    observer: Redis,
    key_prefix: str,
):
    """Spec: LOCK-5."""
    client = make_client(redis_url)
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
    redis_url: str, make_client: Callable[..., Redis], new_locks: Callable[..., Locks]
):
    """Spec: LOCK-5."""
    client = make_client(redis_url)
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
    redis_url: str, make_client: Callable[..., Redis], new_locks: Callable[..., Locks]
):
    """Spec: LOCK-6."""
    locks = new_locks(make_client(redis_url))
    first = await locks.acquire("gpu-0")
    assert first is not None

    assert await locks.release("gpu-0", first) is True
    second = await locks.acquire("gpu-0")
    assert second is not None
    assert second != first
    assert await locks.release("gpu-0", first) is False

    assert (await locks.state("gpu-0")).generation == second


async def test_state_reads_alive_with_the_generation_and_the_time_left_and_gone_when_free(
    redis_url: str, make_client: Callable[..., Redis], new_locks: Callable[..., Locks]
):
    """Spec: LOCK-8."""
    locks = new_locks(make_client(redis_url), lasts=timedelta(seconds=30))
    assert await locks.state("gpu-0") == LockState(Liveness.GONE, None, None)

    generation = await locks.acquire("gpu-0")
    held = await locks.state("gpu-0")

    assert held.liveness is Liveness.ALIVE
    assert held.generation == generation
    assert held.remaining is not None
    assert timedelta(0) < held.remaining <= locks.lasts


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


def _with_ticking_clock(client: Redis, monkeypatch: pytest.MonkeyPatch, start_ms: int) -> None:
    """Advance `tandem.now_ms()` by 1 ms on each call inside a Lua run.

    When the target lock already has an expiry, the run starts 1 ms before it so a second
    `tandem.now_ms()` call crosses the expiry boundary; otherwise it starts at `start_ms`.
    """
    register = client.register_script
    ticking = (
        "\nlocal _tick = 0\n"
        "local _base = nil\n"
        "function tandem.now_ms()\n"
        "  if _base == nil then\n"
        "    local expiry = redis.call('ZSCORE', KEYS[2], ARGV[2])\n"
        f"    _base = expiry and (tonumber(expiry) - 1) or {start_ms}\n"
        "  end\n"
        "  local current = _base + _tick\n"
        "  _tick = _tick + 1\n"
        "  return current\n"
        "end\n"
    )

    def register_with_clock(script: str | bytes) -> object:
        assert isinstance(script, str)
        assert script.startswith(LUA_KIT)
        return register(LUA_KIT + ticking + script.removeprefix(LUA_KIT))

    monkeypatch.setattr(client, "register_script", register_with_clock)


async def test_a_replayed_acquire_uses_one_clock_snapshot_and_keeps_the_lock_it_returns(
    proxy: TcpProxy,
    redis_url: str,
    make_client: Callable[..., Redis],
    new_locks: Callable[..., Locks],
    observer: Redis,
    key_prefix: str,
    monkeypatch: pytest.MonkeyPatch,
):
    """Spec: LOCK-3, LOCK-10."""
    retrying = make_client(proxy.url, retry=Retry(NoBackoff(), 3), socket_timeout=0.3)
    _with_ticking_clock(retrying, monkeypatch, await redis_ms(observer))
    proxy_pod = new_locks(retrying)
    assert await proxy_pod.acquire("warm-up") is not None
    proxy.drop_replies_of_open_connections()

    generation = await proxy_pod.acquire("gpu-0")

    assert generation is not None
    other_pod = new_locks(make_client(redis_url))
    assert await other_pod.acquire("gpu-0") is None
    assert (await other_pod.state("gpu-0")).generation == generation
    assert await observer.hget(lock_keys(key_prefix, FAMILY).generation, "gpu-0") == generation


async def test_acquire_extend_and_state_share_one_clock_snapshot_with_the_liveness_check(
    redis_url: str,
    make_client: Callable[..., Redis],
    new_locks: Callable[..., Locks],
    observer: Redis,
    key_prefix: str,
    monkeypatch: pytest.MonkeyPatch,
):
    """Spec: LOCK-3, LOCK-5, LOCK-8."""
    holder = new_locks(make_client(redis_url))
    generation = await holder.acquire("gpu-0")
    assert generation is not None
    expiry = await expiry_of(observer, key_prefix, "gpu-0")

    ticking = make_client(redis_url)
    _with_ticking_clock(ticking, monkeypatch, int(expiry))
    ticking_locks = new_locks(ticking)

    assert await ticking_locks.acquire("gpu-0") is None
    assert await expiry_of(observer, key_prefix, "gpu-0") == expiry
    assert await ticking_locks.state("gpu-0") == LockState(
        Liveness.ALIVE, generation, timedelta(milliseconds=1)
    )
    assert await ticking_locks.extend("gpu-0", generation) is True
    assert await expiry_of(observer, key_prefix, "gpu-0") == (
        expiry - 1 + milliseconds(ticking_locks.lasts)
    )
