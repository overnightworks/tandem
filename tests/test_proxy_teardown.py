import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import suppress
from dataclasses import dataclass

import pytest

from tests.support.proxy import TcpProxy
from tests.support.waiting import until, within


async def _answer_pings(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    try:
        with suppress(ConnectionError):
            while line := await reader.readline():
                if line == b"PING\r\n":
                    writer.write(b"+PONG\r\n")
                    await writer.drain()
    finally:
        writer.close()


@pytest.fixture
async def proxy() -> AsyncIterator[TcpProxy]:
    server = await asyncio.start_server(_answer_pings, "127.0.0.1", 0)
    try:
        running = TcpProxy("127.0.0.1", server.sockets[0].getsockname()[1])
        await running.start()
        try:
            yield running
        finally:
            await running.stop()
    finally:
        server.close()
        await server.wait_closed()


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


async def test_a_cut_clears_the_refusals_counted_so_far(proxy: TcpProxy):
    proxy.cut()
    for _ in range(2):
        _, writer = await asyncio.open_connection("127.0.0.1", proxy.port)
        writer.close()
    await proxy.attempts_reached(2)

    proxy.cut()

    assert proxy.attempts == 0
    assert proxy.refusal_gaps == ()
