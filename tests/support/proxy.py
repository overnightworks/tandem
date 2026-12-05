"""A small TCP proxy in front of Redis that a test can cut, black-hole and restore."""

import asyncio
import contextlib
import itertools
from collections.abc import Callable, Coroutine
from enum import Enum, auto
from typing import Any

from tandem.errors import BACKOFF_FIRST_SECONDS
from tests.support.waiting import BOUND_SECONDS


class Mode(Enum):
    FORWARD = auto()
    CUT = auto()  # accepts and closes at once: the client sees a refused connection
    DROP_REQUESTS = auto()  # keeps the connection, discards what the client sends
    DROP_REPLIES = auto()  # forwards what the client sends, discards what the server answers
    HOLD = auto()  # accepts new connections and lets them proceed only on release
    STALL = auto()  # forwards nothing a client sends from now on until release
    STALL_REPLIES = auto()  # forwards nothing the server answers from now on until release


class TcpProxy:
    def __init__(self, upstream_host: str, upstream_port: int) -> None:
        self._upstream = (upstream_host, upstream_port)
        self._mode = Mode.FORWARD
        self._server: asyncio.Server | None = None
        self._writers: set[asyncio.StreamWriter] = set()
        self._clients: set[asyncio.StreamWriter] = set()
        self._silenced: set[asyncio.StreamWriter] = set()
        self._refused_at: list[float] = []
        self._stalled: dict[Mode, int] = dict.fromkeys((Mode.STALL, Mode.STALL_REPLIES), 0)
        self._released = asyncio.Event()
        self._observed = asyncio.Condition()
        self.tasks: set[asyncio.Task[None]] = set()

    @property
    def port(self) -> int:
        assert self._server is not None
        return self._server.sockets[0].getsockname()[1]

    @property
    def url(self) -> str:
        return f"redis://127.0.0.1:{self.port}"

    async def start(self) -> None:
        self._server = await asyncio.start_server(self._accept, "127.0.0.1", 0)

    async def stop(self) -> None:
        assert self._server is not None
        self._server.close()
        self._drop_connections()
        held = tuple(self.tasks)
        for task in held:
            task.cancel()
        await asyncio.gather(*held, return_exceptions=True)
        await self._server.wait_closed()

    def cut(self) -> None:
        """Refuse new connections and close the open ones."""
        self._refused_at = []
        self._mode = Mode.CUT
        self._drop_connections()

    def drop_requests(self) -> None:
        self._mode = Mode.DROP_REQUESTS

    def drop_replies(self) -> None:
        self._mode = Mode.DROP_REPLIES

    def drop_replies_of_open_connections(self) -> None:
        """Discard what the server answers on the connections open now; later connections work."""
        self._silenced = set(self._clients)

    def hold(self) -> None:
        """Keep every connection opened from now on waiting until `restore`."""
        self._released = asyncio.Event()
        self._mode = Mode.HOLD

    def stall(self, *, replies: bool = False) -> None:
        """Hold every request a client sends, or with `replies` every reply the server sends, from
        now on, on open connections too, until `restore` delivers them."""
        self._released = asyncio.Event()
        self._mode = Mode.STALL_REPLIES if replies else Mode.STALL
        self._stalled[self._mode] = 0

    def restore(self) -> None:
        self._mode = Mode.FORWARD
        self._released.set()

    @property
    def attempts(self) -> int:
        """How many connection attempts were refused since the last cut."""
        return len(self._refused_at)

    @property
    def refused_at(self) -> tuple[float, ...]:
        """The loop-clock time of each connection attempt refused since the last cut, in order."""
        return tuple(self._refused_at)

    @property
    def refusal_gaps(self) -> tuple[float, ...]:
        """The loop-clock seconds between consecutive connection attempts refused since the last
        cut, in order."""
        return tuple(later - earlier for earlier, later in itertools.pairwise(self._refused_at))

    def assert_refusals_backed_off(self) -> None:
        """The first two refusal gaps are at least the schedule's first two delays, within 10 %.

        A loop is slower than a schedule under load, never faster: only lower bounds hold.
        """
        first, second, *_ = self.refusal_gaps
        assert first >= 0.9 * BACKOFF_FIRST_SECONDS
        assert second >= 0.9 * 2 * BACKOFF_FIRST_SECONDS

    async def requests_stalled(self) -> None:
        """Wait until a request waits at the stall."""
        await self._stalled_at_least_one(Mode.STALL)

    async def requests_passed(self, count: int) -> None:
        """Hold each of the next `count` requests at the stall and let it through before holding
        the next. A sender that awaits every reply before its next request has by then received
        the replies of all the requests before the last one. A script call is one request only
        once the server has loaded its script: a cold server makes it three (EVALSHA, SCRIPT
        LOAD, EVALSHA)."""
        for _ in range(count):
            self.stall()
            await self.requests_stalled()
            self.restore()

    async def replies_stalled(self) -> None:
        """Wait until a reply waits at the stall."""
        await self._stalled_at_least_one(Mode.STALL_REPLIES)

    async def _stalled_at_least_one(self, mode: Mode) -> None:
        async with asyncio.timeout(BOUND_SECONDS):
            async with self._observed:
                await self._observed.wait_for(lambda: self._stalled[mode] >= 1)

    async def attempts_reached(self, count: int) -> None:
        """Wait until `count` connection attempts were refused since the last cut."""
        async with asyncio.timeout(BOUND_SECONDS):
            async with self._observed:
                await self._observed.wait_for(lambda: self.attempts >= count)

    def _drop_connections(self) -> None:
        for writer in tuple(self._writers):
            writer.close()

    async def _accept(
        self, client_reader: asyncio.StreamReader, client_writer: asyncio.StreamWriter
    ) -> None:
        handler = asyncio.current_task()
        assert handler is not None
        self.tasks.add(handler)
        try:
            await self._relay(client_reader, client_writer)
        finally:
            client_writer.close()
            self.tasks.discard(handler)

    async def _relay(
        self, client_reader: asyncio.StreamReader, client_writer: asyncio.StreamWriter
    ) -> None:
        if self._mode is Mode.CUT:
            client_writer.close()
            async with self._observed:
                self._refused_at.append(asyncio.get_running_loop().time())
                self._observed.notify_all()
            return
        if self._mode is Mode.HOLD:
            await self._released.wait()
        upstream_reader, upstream_writer = await asyncio.open_connection(*self._upstream)
        self._writers |= {client_writer, upstream_writer}
        self._clients.add(client_writer)
        pumps = [
            self._spawn(
                self._pump(
                    client_reader,
                    upstream_writer,
                    lambda: self._mode is not Mode.DROP_REQUESTS,
                    stalled_in=Mode.STALL,
                )
            ),
            self._spawn(
                self._pump(
                    upstream_reader,
                    client_writer,
                    lambda: (
                        self._mode is not Mode.DROP_REPLIES and client_writer not in self._silenced
                    ),
                    stalled_in=Mode.STALL_REPLIES,
                )
            ),
        ]
        await asyncio.wait(pumps, return_when=asyncio.FIRST_COMPLETED)
        for writer in (client_writer, upstream_writer):
            writer.close()
            self._writers.discard(writer)
        self._clients.discard(client_writer)
        for pump in pumps:
            pump.cancel()

    def _spawn(self, coroutine: Coroutine[Any, Any, None]) -> asyncio.Task[None]:
        task = asyncio.create_task(coroutine)
        self.tasks.add(task)
        task.add_done_callback(self.tasks.discard)
        return task

    async def _pump(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
        forwarding: Callable[[], bool],
        *,
        stalled_in: Mode,
    ) -> None:
        with contextlib.suppress(ConnectionError, asyncio.IncompleteReadError):
            while chunk := await reader.read(65536):
                await self._held_while_stalled(stalled_in)
                if forwarding():
                    writer.write(chunk)
                    await writer.drain()

    async def _held_while_stalled(self, direction: Mode) -> None:
        if self._mode is not direction:
            return
        async with self._observed:
            self._stalled[direction] += 1
            self._observed.notify_all()
        await self._released.wait()
