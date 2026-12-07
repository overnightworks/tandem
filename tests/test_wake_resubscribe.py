import asyncio
import contextlib
from collections.abc import Callable

import pytest
import redis
from logline.testing import LogStream
from redis.asyncio import Redis
from redis.asyncio.retry import Retry
from redis.backoff import ConstantBackoff
from redis.exceptions import ConnectionError as RedisConnectionError

from tandem import Wake, WakeChannel
from tests.support.child_process import read_line, start, stop
from tests.support.host import ScenarioHost
from tests.support.log_fields import field
from tests.support.proxy import TcpProxy
from tests.support.reader import Reader
from tests.support.redis_client import typed_redis
from tests.support.waiting import elapsed, within

pytestmark = pytest.mark.integration

_REDIS_PY_VERSION = tuple(int(part) for part in redis.__version__.split(".")[:3])
_QUIET_SOCKET_TIMEOUT_SECONDS = 0.2
_QUIET_INTERVALS = 5
_RANGE_EXCLUDES_THE_HANGING_RELEASES = (
    "tandem's range excludes redis-py 8.0.1 to 8.1.x, so below 8.2 means below 8.0.1"
)


async def _reader_connection_ids(observer: Redis, key_prefix: str) -> list[int]:
    """The ids of the subscription connections that belong to this test."""
    connections = await typed_redis(observer).client_list(_type="pubsub")
    return [
        int(connection["id"])
        for connection in connections
        if connection["name"].startswith(key_prefix)
    ]


async def test_a_killed_subscription_is_resubscribed_once_and_wakes_continue(
    redis_url: str, make_client: Callable[..., Redis], observer: Redis, key_prefix: str
):
    """Spec: WAKE-11, WAKE-26."""
    channel = WakeChannel(make_client(redis_url), key_prefix=key_prefix)
    publisher = WakeChannel(make_client(redis_url), key_prefix=key_prefix)
    async with Reader(channel) as reader:
        await reader.next_resynced()
        (connection_id,) = await _reader_connection_ids(observer, key_prefix)
        await typed_redis(observer).client_kill_filter(_id=str(connection_id))

        await reader.next_resynced()
        await publisher.publish("next")

        assert await reader.next_wake() == Wake("next")
        assert reader.drain() == []


@pytest.mark.skipif(
    _REDIS_PY_VERSION < (8, 2),
    reason=f"WAKE-30 holds from redis-py 8.2: {_RANGE_EXCLUDES_THE_HANGING_RELEASES}",
)
async def test_a_quiet_channel_keeps_its_subscription_beyond_the_clients_socket_timeout(
    redis_url: str, make_client: Callable[..., Redis], key_prefix: str
):
    """Spec: WAKE-30."""
    client = make_client(
        redis_url,
        retry=Retry(ConstantBackoff(0.05), 3),
        socket_timeout=_QUIET_SOCKET_TIMEOUT_SECONDS,
    )
    publisher = WakeChannel(make_client(redis_url), key_prefix=key_prefix)
    async with Reader(WakeChannel(client, key_prefix=key_prefix)) as reader:
        await reader.next_resynced()

        await elapsed(_QUIET_INTERVALS * _QUIET_SOCKET_TIMEOUT_SECONDS)
        assert reader.drain() == []
        await publisher.publish("after-quiet")

        assert await reader.next_wake() == Wake("after-quiet")
        assert reader.drain() == []


@pytest.mark.skipif(
    _REDIS_PY_VERSION >= (8, 2),
    reason=f"WAKE-30 holds below redis-py 8.0.1: {_RANGE_EXCLUDES_THE_HANGING_RELEASES}",
)
async def test_a_quiet_channel_resubscribes_at_the_clients_socket_timeout(
    redis_url: str, make_client: Callable[..., Redis], key_prefix: str
):
    """Spec: WAKE-30."""
    client = make_client(
        redis_url,
        retry=Retry(ConstantBackoff(0.05), 3),
        socket_timeout=_QUIET_SOCKET_TIMEOUT_SECONDS,
    )
    async with Reader(WakeChannel(client, key_prefix=key_prefix)) as reader:
        await reader.next_resynced()

        await reader.next_resynced()


async def test_a_drop_inside_the_retry_budget_yields_one_resubscribed(
    proxy: TcpProxy, make_client: Callable[..., Redis], key_prefix: str, redis_url: str
):
    """Spec: WAKE-26.

    redis-py's own re-subscription confirms through the reader, so tandem adds no copy of it.
    """
    retry = Retry(ConstantBackoff(0.05), 100)
    client = make_client(proxy.url, retry=retry)
    pool, connection_settings = (
        client.connection_pool,
        dict(client.connection_pool.connection_kwargs),
    )
    publisher = WakeChannel(make_client(redis_url), key_prefix=key_prefix)
    async with Reader(WakeChannel(client, key_prefix=key_prefix)) as reader:
        await reader.next_resynced()
        # A pooled connection makes the plain command fail inside the Retry; redis-py 5.x does not
        # retry a handshake that fails on a fresh connection.
        await typed_redis(client).ping()
        proxy.cut()
        plain_command = asyncio.ensure_future(typed_redis(client).ping())
        await proxy.attempts_reached(3)
        proxy.restore()

        assert await within(plain_command) is True
        await reader.next_resynced()
        await publisher.publish("next")
        assert await reader.next_wake() == Wake("next")
        assert reader.drain() == []
    assert client.get_retry() is retry
    assert client.connection_pool is pool
    assert client.connection_pool.connection_kwargs == connection_settings


async def test_an_outage_beyond_the_retry_budget_ends_in_one_resubscribed_after_growing_back_offs(
    proxy: TcpProxy,
    proxied_client: Redis,
    make_client: Callable[..., Redis],
    key_prefix: str,
    redis_url: str,
    log_lines: LogStream,
):
    """Spec: WAKE-26, LOG-14, LOG-15."""
    publisher = WakeChannel(make_client(redis_url), key_prefix=key_prefix)
    async with Reader(WakeChannel(proxied_client, key_prefix=key_prefix)) as reader:
        await reader.next_resynced()
        proxy.cut()
        await proxy.attempts_reached(3)
        proxy.assert_refusals_backed_off()
        refused = proxy.attempts
        assert reader.running
        proxy.restore()

        await reader.next_resynced()
        await publisher.publish("next")
        assert await reader.next_wake() == Wake("next")
        assert reader.drain() == []
    subscription = [
        line
        for line in log_lines.of_logger("tandem.wake")
        if field(line, "event", str).startswith("wake_subscription.")
    ]
    lost = [line for line in subscription if line["event"] == "wake_subscription.lost"]
    assert [line["event"] for line in (subscription[0], subscription[-1])] == [
        "wake_subscription.confirmed"
    ] * 2
    assert len(lost) >= refused
    assert [line["level"] for line in lost].count("warning") == 1
    assert lost[0]["level"] == "warning"
    assert all(line["level"] in ("warning", "debug") for line in lost)


async def test_a_redis_restart_is_resubscribed_once_and_wakes_continue(
    restartable_redis_url: str, make_client: Callable[..., Redis], key_prefix: str
):
    """Spec: WAKE-26."""
    client = make_client(restartable_redis_url)
    channel = WakeChannel(client, key_prefix=key_prefix)
    async with Reader(channel) as reader:
        await reader.next_resynced()
        with contextlib.suppress(RedisConnectionError):
            await typed_redis(client).execute_command("SHUTDOWN", "NOSAVE")

        await reader.next_resynced()
        await channel.publish("later")
        assert await reader.next_wake() == Wake("later")
        assert reader.drain() == []


async def test_state_changed_while_disconnected_is_read_again_at_the_next_resynced(
    proxy: TcpProxy,
    make_client: Callable[..., Redis],
    key_prefix: str,
    redis_url: str,
    observer: Redis,
):
    """Spec: WAKE-11."""
    writer_client = make_client(redis_url)
    reader_client = make_client(proxy.url, retry=Retry(ConstantBackoff(0.05), 100))
    channel = WakeChannel(reader_client, key_prefix=key_prefix)
    host = ScenarioHost(writer_client, key_prefix)
    async with Reader(channel) as reader:
        await host.handle(await reader.next_resynced())
        proxy.cut()
        await proxy.attempts_reached(1)
        await host.commit("orders/7", "shipped")
        await WakeChannel(writer_client, key_prefix=key_prefix).publish("orders/7")  # lost
        assert host.served == {}
        proxy.restore()

        await host.handle(await reader.next_resynced())

        assert host.served == {"orders/7": "shipped"}
        assert reader.drain() == []


async def test_two_reader_processes_both_get_the_wake_of_a_third(redis_url: str, key_prefix: str):
    """Spec: WAKE-20."""
    started: list[asyncio.subprocess.Process] = []

    async def launch(command: str, *address: str) -> asyncio.subprocess.Process:
        process = await start(
            "tests.support.wake_process", command, redis_url, key_prefix, *address
        )
        started.append(process)
        return process

    try:
        readers = [await launch("read") for _ in range(2)]
        for process in readers:
            assert await read_line(process) == "RESYNCED"
        writer = await launch("write", "shared")
        await within(writer.wait())
        for process in readers:
            assert await read_line(process) == "WAKE shared"
    finally:
        for process in started:
            await stop(process)
