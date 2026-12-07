import signal
from collections.abc import Callable
from datetime import timedelta

import pytest
from redis.asyncio import Redis

from tandem import Locks
from tests.support.child_process import read_line, start, stop
from tests.support.deadlines import redis_ms
from tests.support.locks import expiry_of, until_acquirable

pytestmark = pytest.mark.integration

LASTS_MS = 1500


async def test_the_lock_of_a_killed_holder_is_refused_before_lasts_and_given_after_it(
    redis_url: str,
    make_client: Callable[..., Redis],
    new_locks: Callable[..., Locks],
    observer: Redis,
    key_prefix: str,
):
    """Spec: LOCK-7, LAYOUT-7."""
    client = make_client(redis_url)
    locks = new_locks(client, lasts=timedelta(milliseconds=LASTS_MS))
    holder = await start(
        "tests.support.lock_process", redis_url, key_prefix, "gpu-0", str(LASTS_MS)
    )
    try:
        assert await read_line(holder) == "ACQUIRED"
        expiry = await expiry_of(observer, key_prefix, "gpu-0")
        holder.send_signal(signal.SIGKILL)

        assert await locks.acquire("gpu-0") is None

        await until_acquirable(locks, "gpu-0")
        assert await redis_ms(client) >= expiry
    finally:
        await stop(holder)
