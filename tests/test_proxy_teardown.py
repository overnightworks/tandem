import asyncio
from collections.abc import Awaitable, Callable
from dataclasses import dataclass

import pytest

from tests.support.proxy import TcpProxy
from tests.support.waiting import until, within


async def test_stop_ends_a_connection_still_held_by_the_proxy():
    proxy = TcpProxy("127.0.0.1", 1)
    await proxy.start()
    proxy.hold()
    _, held_writer = await asyncio.open_connection("127.0.0.1", proxy.port)
    try:

        async def handler_is_waiting() -> bool:
            return bool(proxy.tasks)

        await until(handler_is_waiting)

        await within(proxy.stop(), bound=2)
    finally:
        held_writer.close()


@dataclass(frozen=True)
class StallDirection:
    """Which side of a connection a stall holds: how it begins and the barrier that it holds."""

    begin: Callable[[], None]
    reached: Callable[[], Awaitable[None]]


async def _answered_ping(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    writer.write(b"PING\r\n")
    assert await within(reader.readline()) == b"+PONG\r\n"


@pytest.fixture(params=["request", "reply"])
def stalled_direction(request: pytest.FixtureRequest, proxy: TcpProxy) -> StallDirection:
    if request.param == "reply":
        return StallDirection(lambda: proxy.stall(replies=True), proxy.replies_stalled)
    return StallDirection(proxy.stall, proxy.requests_stalled)


async def test_a_stalled_message_waits_at_the_proxy_until_restore_delivers_it(
    proxy: TcpProxy, stalled_direction: StallDirection
):
    reader, writer = await asyncio.open_connection("127.0.0.1", proxy.port)
    try:
        await _answered_ping(reader, writer)
        stalled_direction.begin()

        writer.write(b"PING\r\n")
        await stalled_direction.reached()
        proxy.restore()

        assert await within(reader.readline()) == b"+PONG\r\n"
    finally:
        writer.close()


async def test_stop_ends_a_connection_whose_message_is_stalled(
    proxy: TcpProxy, stalled_direction: StallDirection
):
    reader, writer = await asyncio.open_connection("127.0.0.1", proxy.port)
    try:
        await _answered_ping(reader, writer)
        stalled_direction.begin()
        writer.write(b"PING\r\n")
        await stalled_direction.reached()

        await within(proxy.stop(), bound=2)

        assert await within(reader.read()) == b""
    finally:
        writer.close()


async def test_each_refused_attempt_is_stamped_on_the_loop_clock_and_a_cut_clears_the_stamps(
    proxy: TcpProxy,
):
    before = asyncio.get_running_loop().time()
    proxy.cut()
    for _ in range(2):
        _, writer = await asyncio.open_connection("127.0.0.1", proxy.port)
        writer.close()
    await proxy.attempts_reached(2)
    after = asyncio.get_running_loop().time()

    first, second = proxy.refused_at
    assert before <= first <= second <= after
    assert proxy.attempts == 2
    assert proxy.refusal_gaps == (second - first,)

    proxy.cut()

    assert proxy.refused_at == ()
    assert proxy.refusal_gaps == ()
