import asyncio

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


async def _answered_ping(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    writer.write(b"PING\r\n")
    assert await within(reader.readline()) == b"+PONG\r\n"


async def test_a_stalled_request_waits_at_the_proxy_until_restore_delivers_it(proxy: TcpProxy):
    reader, writer = await asyncio.open_connection("127.0.0.1", proxy.port)
    try:
        await _answered_ping(reader, writer)
        proxy.stall()

        writer.write(b"PING\r\n")
        await proxy.requests_stalled()
        proxy.restore()

        assert await within(reader.readline()) == b"+PONG\r\n"
    finally:
        writer.close()


async def test_stop_ends_a_connection_whose_request_is_stalled(proxy: TcpProxy):
    reader, writer = await asyncio.open_connection("127.0.0.1", proxy.port)
    try:
        await _answered_ping(reader, writer)
        proxy.stall()
        writer.write(b"PING\r\n")
        await proxy.requests_stalled()

        await within(proxy.stop(), bound=2)

        assert await within(reader.read()) == b""
    finally:
        writer.close()
