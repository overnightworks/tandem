import asyncio
import json
from collections.abc import Awaitable, Callable, Mapping

import pytest
from logline import current_traceparent, unit_trace
from logline.testing import LogStream
from redis.asyncio import Redis

from tandem import StoreError, Wake, WakeChannel, checked_segment
from tandem.keys import wake_channel
from tests.support.backends import Backend
from tests.support.reader import Reader, Resynced
from tests.support.redis_client import TypedPubSub, typed_redis
from tests.support.waiting import BOUND, BOUND_SECONDS, block_loop_for, until

pytestmark = pytest.mark.integration


async def test_resubscribed_comes_first_and_every_wake_after_it(backend: Backend, key_prefix: str):
    """Spec: WAKE-11, WAKE-19, WAKE-26."""
    writer = WakeChannel(backend.new_client(), key_prefix=key_prefix)
    observer = backend.new_client()
    channel = WakeChannel(backend.new_client(), key_prefix=key_prefix)
    stop = asyncio.Event()

    async def publish_in_a_loop() -> None:
        number = 0
        while not stop.is_set():
            await writer.publish(str(number))
            number += 1
            await asyncio.sleep(0)

    publishing = asyncio.create_task(publish_in_a_loop())
    try:
        async with Reader(channel) as reader:
            first = await reader.next()
            subscribers = await typed_redis(observer).pubsub_numsub(wake_channel(key_prefix))
            wakes = [await reader.next_wake() for _ in range(3)]
    finally:
        stop.set()
        await publishing

    assert first == Resynced()
    assert subscribers[0][1] >= 1
    assert all(isinstance(wake, Wake) for wake in wakes)


@pytest.mark.parametrize(
    "decode_responses", [False, True], ids=["bytes-replies", "decoded-replies"]
)
async def test_a_wake_published_through_one_client_arrives_through_another(
    backend: Backend, key_prefix: str, decode_responses: bool
):
    """Spec: WAKE-3."""
    publisher = WakeChannel(backend.new_client(), key_prefix=key_prefix)
    subscriber = backend.new_client(decode_responses=decode_responses)
    async with Reader(WakeChannel(subscriber, key_prefix=key_prefix)) as reader:
        await reader.next_resynced()
        await publisher.publish("orders/7")
        assert await reader.next_wake() == Wake("orders/7")


_TRACE_ID = "0af7651916cd43dd8448eb211c80319c"
_INCOMING_TRACEPARENT = f"00-{_TRACE_ID}-b7ad6b7169203331-01"
_ADDRESSES = ["orders/7", "", "12:orders", ":", "0:", "5:abc", "caf\u00e9/7", "a\nb", "a\x00b", "-"]


@pytest.mark.parametrize("address", _ADDRESSES)
async def test_a_wake_arrives_with_its_address_byte_for_byte_and_no_trace_when_the_sender_has_none(
    address: str, redis_url: str, make_client: Callable[..., Redis], key_prefix: str
):
    """Spec: WAKE-3, WAKE-23."""
    publisher = WakeChannel(make_client(redis_url), key_prefix=key_prefix)
    async with Reader(WakeChannel(make_client(redis_url), key_prefix=key_prefix)) as reader:
        await reader.next_resynced()

        await publisher.publish(address)

        assert await reader.next_wake() == Wake(address, None)


@pytest.mark.parametrize("address", _ADDRESSES)
@pytest.mark.parametrize(
    "decode_responses", [False, True], ids=["bytes-replies", "decoded-replies"]
)
async def test_a_wake_arrives_with_its_address_and_the_trace_of_its_sender(
    address: str,
    decode_responses: bool,
    redis_url: str,
    make_client: Callable[..., Redis],
    key_prefix: str,
):
    """Spec: WAKE-3, WAKE-18, WAKE-23."""
    publisher = WakeChannel(make_client(redis_url), key_prefix=key_prefix)
    subscriber = make_client(redis_url, decode_responses=decode_responses)
    async with Reader(WakeChannel(subscriber, key_prefix=key_prefix)) as reader:
        await reader.next_resynced()

        with unit_trace(_INCOMING_TRACEPARENT):
            sent = current_traceparent()
            await publisher.publish(address)

        wake = await reader.next_wake()
    assert wake.address == address
    assert wake.traceparent is not None
    assert wake.traceparent.split("-")[1] == _TRACE_ID
    assert sent is not None
    assert sent.split("-")[1] == _TRACE_ID


@pytest.mark.parametrize(
    "payload",
    [b"orders/7", b"", b":orders", b"x:orders", b"-1:a", b"5:abc", b"1234567890:a", b"1:\xc3\xa9"],
)
@pytest.mark.parametrize(
    "decode_responses", [False, True], ids=["bytes-replies", "decoded-replies"]
)
async def test_a_payload_that_is_no_frame_is_skipped_and_the_next_wake_still_arrives(
    payload: bytes,
    decode_responses: bool,
    redis_url: str,
    make_client: Callable[..., Redis],
    key_prefix: str,
    log_lines: LogStream,
):
    """Spec: WAKE-25, WAKE-28, WAKE-29, LOG-17."""
    publisher = make_client(redis_url)
    subscriber = make_client(redis_url, decode_responses=decode_responses)
    async with Reader(WakeChannel(subscriber, key_prefix=key_prefix)) as reader:
        await reader.next_resynced()
        await typed_redis(publisher).publish(wake_channel(key_prefix), payload)
        await WakeChannel(publisher, key_prefix=key_prefix).publish("orders/7")
        wake = await reader.next_wake()
        assert reader.drain() == []

    assert wake.address == "orders/7"
    (skipped,) = log_lines.events("wake_payload.skipped", logger="tandem.wake")
    assert skipped["level"] == "warning"
    assert skipped["reason"] == "malformed_frame"
    assert skipped["payload_bytes"] == len(payload)


async def test_an_address_arrives_in_the_encoding_of_the_hosts_client(
    redis_url: str, make_client: Callable[..., Redis], key_prefix: str
):
    """Spec: WAKE-3."""
    host_client = make_client(redis_url, encoding="latin-1")
    channel = WakeChannel(host_client, key_prefix=key_prefix)
    async with Reader(channel) as reader:
        await reader.next_resynced()
        await channel.publish("caf\u00e9/7")
        assert await reader.next_wake() == Wake("caf\u00e9/7")


async def test_publish_fails_during_an_outage_and_delivers_after_it(
    backend: Backend, key_prefix: str
):
    """Spec: WAKE-6."""
    subscriber_client = backend.new_client()
    publisher_client, outage = backend.publisher_with_outage()
    publisher = WakeChannel(publisher_client, key_prefix=key_prefix)
    async with Reader(WakeChannel(subscriber_client, key_prefix=key_prefix)) as reader:
        await reader.next_resynced()
        outage.begin()
        with pytest.raises(StoreError):
            await publisher.publish("during")
        outage.end()
        await publisher.publish("after")
        assert await reader.next_wake() == Wake("after")


@pytest.mark.parametrize("key_prefix", ["a:b", "", "Upper", "-lead", "a b", "a\n"])
def test_construction_refuses_a_prefix_that_is_not_one_segment(backend: Backend, key_prefix: str):
    """Spec: WAKE-1."""
    client = backend.new_client()
    with pytest.raises(ValueError, match="key_prefix"):
        WakeChannel(client, key_prefix=key_prefix)
    with pytest.raises(ValueError, match="prefix_of_the_host"):
        checked_segment(key_prefix, argument="prefix_of_the_host")


def test_construction_refuses_a_prefix_read_from_configuration_as_a_number(backend: Backend):
    """Spec: WAKE-1, WAKE-2."""
    configured = "5"
    client = backend.new_client()
    with pytest.raises(ValueError, match="key_prefix"):
        WakeChannel(client, key_prefix=json.loads(configured))
    with pytest.raises(ValueError, match="prefix_of_the_host"):
        checked_segment(json.loads(configured), argument="prefix_of_the_host")


@pytest.mark.parametrize("value", ["skat", "skat-agents", "0a"])
def test_checked_segment_returns_a_prefix_that_wake_channel_accepts(value: str):
    """Spec: WAKE-2."""
    assert checked_segment(value, argument="key_prefix") == value
    WakeChannel(Redis(), key_prefix=value)


async def test_a_client_that_checks_its_connection_health_still_yields_only_wakes(
    redis_url: str, make_client: Callable[..., Redis], key_prefix: str
):
    interval = 0.05
    channel = WakeChannel(
        make_client(redis_url, health_check_interval=interval), key_prefix=key_prefix
    )
    publisher = WakeChannel(make_client(redis_url), key_prefix=key_prefix)
    handled: list[Wake] = []

    def handle(wake: Wake) -> None:
        handled.append(wake)
        # redis-py sends its PING at a read that starts after the interval passed; the handler
        # cannot await, so it holds the loop, and the next read starts after the interval.
        block_loop_for(2 * interval)

    def handled_count(count: int) -> Callable[[], Awaitable[bool]]:
        async def handled_so_far() -> bool:
            return len(handled) == count

        return handled_so_far

    async with channel.following(
        on_resync=lambda: None,
        on_wake=handle,
        on_failed=lambda error: pytest.fail(f"the following failed: {error!r}"),
        ready_within=BOUND,
    ):
        await publisher.publish("a")
        await until(handled_count(1))
        await publisher.publish("b")
        await until(handled_count(2))

    assert handled == [Wake("a"), Wake("b")]


@pytest.mark.parametrize(
    "decode_responses", [False, True], ids=["bytes-replies", "decoded-replies"]
)
async def test_a_payload_that_is_no_utf8_is_skipped_and_the_next_wake_still_arrives(
    decode_responses: bool,
    redis_url: str,
    make_client: Callable[..., Redis],
    key_prefix: str,
    log_lines: LogStream,
):
    """Spec: WAKE-28, WAKE-29, LOG-17."""
    malformed_text = "malformed-wake"
    malformed = b"0:" + malformed_text.encode() + b"\xff"
    publisher = make_client(redis_url)
    subscriber = make_client(redis_url, decode_responses=decode_responses)
    async with Reader(WakeChannel(subscriber, key_prefix=key_prefix)) as reader:
        await reader.next_resynced()
        await typed_redis(publisher).publish(wake_channel(key_prefix), malformed)
        if decode_responses:
            # redis-py fails inside get_message on a decode error: tandem subscribes again.
            await reader.next_resynced()
        await WakeChannel(publisher, key_prefix=key_prefix).publish("orders/7")
        wake = await reader.next_wake()
        assert reader.running

    assert wake == Wake("orders/7")
    (skipped,) = log_lines.events("wake_payload.skipped", logger="tandem.wake")
    assert skipped["level"] == "warning"
    assert skipped["reason"] == "invalid_utf8"
    assert skipped["payload_bytes"] == len(malformed)
    log_lines.assert_no_secret(malformed_text, logger_prefix="tandem.")
    log_lines.assert_no_secret("orders/7", logger_prefix="tandem.")


async def test_channels_of_distinct_prefixes_on_one_redis_never_hear_each_other(
    backend: Backend, key_prefix: str
):
    """Spec: WAKE-21."""
    client = backend.new_client()
    skat = WakeChannel(client, key_prefix=key_prefix)
    agents = WakeChannel(client, key_prefix=f"{key_prefix}-agents")
    async with Reader(skat) as skat_reader, Reader(agents) as agents_reader:
        await skat_reader.next_resynced()
        await agents_reader.next_resynced()

        await skat.publish("skat-first")
        await agents.publish("agents-first")
        await skat.publish("skat-last")
        await agents.publish("agents-last")

        assert [await skat_reader.next_wake() for _ in range(2)] == [
            Wake("skat-first"),
            Wake("skat-last"),
        ]
        assert [await agents_reader.next_wake() for _ in range(2)] == [
            Wake("agents-first"),
            Wake("agents-last"),
        ]


async def _tap_message(tap: TypedPubSub, kind: str) -> Mapping[str, object]:
    while (message := await tap.get_message(timeout=1)) is None or message["type"] != kind:
        pass
    return message


async def test_a_wake_on_a_channel_of_another_version_segment_reaches_no_reader(
    redis_url: str, make_client: Callable[..., Redis], key_prefix: str
):
    """Spec: WAKE-22."""
    publisher = make_client(redis_url)
    foreign_channel = f"{key_prefix}:foreign-version:wake"
    async with typed_redis(publisher).pubsub() as tap:
        await tap.subscribe(wake_channel(key_prefix))
        async with asyncio.timeout(BOUND_SECONDS):
            await _tap_message(tap, "subscribe")
            await WakeChannel(publisher, key_prefix=key_prefix).publish("foreign")
            message = await _tap_message(tap, "message")
    data = message["data"]
    assert isinstance(data, (bytes, str))
    async with Reader(WakeChannel(make_client(redis_url), key_prefix=key_prefix)) as reader:
        await reader.next_resynced()

        await typed_redis(publisher).publish(foreign_channel, data)
        await WakeChannel(publisher, key_prefix=key_prefix).publish("own")

        assert await reader.next_wake() == Wake("own")
        assert reader.drain() == []
