"""WakeChannel: tell the pods of one app that something changed, and when to re-read everything."""

import asyncio
import logging
import re
from abc import ABC, abstractmethod
from collections.abc import AsyncGenerator, Awaitable, Callable, Mapping
from contextlib import aclosing, asynccontextmanager, suppress
from dataclasses import dataclass
from datetime import timedelta
from typing import Protocol, cast

from logline import StepTimer, current_traceparent, unit_trace
from redis import exceptions as redis_errors

from tandem.client import Client
from tandem.errors import Backoff, FailureReason, StoreError
from tandem.keys import wake_channel
from tandem.redis_errors import is_outage, store_error
from tandem.spans import checked_span

logger: logging.Logger = logging.getLogger(__name__)

# A payload is the decimal byte length of the traceparent, a colon, the traceparent and the address.
_TRACEPARENT_LENGTH = re.compile(rb"(\d{1,9}):")


class _Encoder(Protocol):
    def encode(self, value: object) -> bytes: ...

    def decode(self, value: object, force: bool = False) -> str: ...


class _PubSubConnection(Protocol):
    is_connected: bool


class _PubSub(Protocol):
    connection: _PubSubConnection | None

    async def subscribe(self, *args: str) -> None: ...

    async def get_message(self, *, timeout: float | None = 0.0) -> Mapping[str, object] | None: ...

    async def unsubscribe(self, *args: str) -> None: ...

    async def aclose(self) -> None: ...


class _WakeRedis(Protocol):
    def get_encoder(self) -> _Encoder: ...

    def publish(self, channel: str, message: bytes) -> Awaitable[int]: ...

    def pubsub(self, *, ignore_subscribe_messages: bool = False) -> _PubSub: ...


@dataclass(frozen=True)
class Wake:
    address: str  # what changed, never its content
    traceparent: str | None = None  # the sender's trace as it sent it; None when it had none


@dataclass(frozen=True)
class Resubscribed:
    """Redis acknowledged the subscription (again): re-read everything this pod serves."""


class Following(ABC):
    """What `following` means, over any source of confirmations and wakes: the real channel's
    subscription and the in-memory fake of `tandem.testing` share it, so the two cannot differ.
    """

    def __init__(self, channel: str) -> None:
        self._channel = channel

    @asynccontextmanager
    async def following(
        self,
        *,
        on_resync: Callable[[], None],
        on_wake: Callable[[Wake], None],
        on_failed: Callable[[Exception], None],
        ready_within: timedelta,
    ) -> AsyncGenerator[None]:
        """Follow the channel for the host while the context is open.

        Entering returns after Redis first confirmed the subscription and `on_resync` returned;
        with no confirmation within `ready_within`, a positive timedelta (`ValueError` otherwise),
        it raises `StoreError(outage=True)`.
        `on_resync()` runs at every confirmation, the first and after every reconnect: re-read
        everything this pod serves. `on_wake(wake)` runs for every wake, inside the trace of its
        sender. The handlers are synchronous and run one at a time in arrival order.

        A refusal or a handler exception before entry returns is raised out of the entry. After it,
        either ends the following: one `wake_follow.failed` line carries the error type and
        `on_failed(error)` is called once; an exception of `on_failed` is the host's own error and
        is raised out of the exit. Leaving the context cancels the following and closes the
        subscription.

        A payload that is no valid UTF-8 or no frame is logged and skipped.
        """
        wait_seconds = checked_span(ready_within, argument="ready_within").total_seconds()
        ready: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        entered = asyncio.Event()
        follower = asyncio.create_task(self._follow(ready, entered, on_resync, on_wake, on_failed))
        try:
            confirmed, _ = await asyncio.wait({ready}, timeout=wait_seconds)
            if not confirmed:
                raise StoreError(
                    f"subscribe to {self._channel} was not confirmed within {wait_seconds} s",
                    outage=True,
                )
            ready.result()  # raises what stopped the following before it was ready
            entered.set()
            yield
        finally:
            follower.cancel()
            with suppress(asyncio.CancelledError):
                await follower

    async def _follow(
        self,
        ready: asyncio.Future[None],
        entered: asyncio.Event,
        on_resync: Callable[[], None],
        on_wake: Callable[[Wake], None],
        on_failed: Callable[[Exception], None],
    ) -> None:
        try:
            # aclosing awaits the unsubscribe of `_received` before a handler failure is handled.
            async with aclosing(self._received()) as events:
                async for event in events:
                    if isinstance(event, Resubscribed):
                        on_resync()
                        if not ready.done():
                            ready.set_result(None)
                            # Nothing is handled after the first resync before the entry returned.
                            await entered.wait()
                    else:
                        with unit_trace(event.traceparent):
                            on_wake(event)
        except Exception as error:
            if not ready.done():
                ready.set_exception(error)
                return
            logger.error("wake_follow.failed", extra={"error_type": type(error).__name__})
            on_failed(error)

    @abstractmethod
    def _received(self) -> AsyncGenerator[Wake | Resubscribed]:
        """Yield every confirmation of the subscription and every wake after it, until cancelled."""


class WakeChannel(Following):
    def __init__(self, redis: Client, *, key_prefix: str) -> None:
        super().__init__(wake_channel(key_prefix))
        self._redis = cast(_WakeRedis, redis)

    async def publish(self, address: str) -> None:
        """Send a PUBLISH of `address` with the caller's current trace, under the client's `Retry`.

        It raises `StoreError` once the client's `Retry` gives up. The PUBLISH may reach Redis more
        than once, so a wake can arrive twice.
        """
        async with StepTimer("wake_publication.ended", logger):
            await self._publish(address, current_traceparent())

    async def _publish(self, address: str, traceparent: str | None) -> None:
        encoder = self._redis.get_encoder()
        trace = encoder.encode(traceparent or "")
        payload = b"%d:%b%b" % (len(trace), trace, encoder.encode(address))
        try:
            await self._redis.publish(self._channel, payload)
        except redis_errors.RedisError as error:
            raise store_error(f"publish to {self._channel}", error) from error

    async def _received(self) -> AsyncGenerator[Wake | Resubscribed]:
        backoff = Backoff()
        failed_attempts = 0
        while True:
            pubsub = self._redis.pubsub(ignore_subscribe_messages=False)
            try:
                await pubsub.subscribe(self._channel)
                while True:
                    event = await self._next_event(pubsub)
                    if isinstance(event, Resubscribed):
                        backoff.reset()
                        self._log_confirmed(failed_attempts)
                        failed_attempts = 0
                    yield event
            except UnicodeDecodeError as error:
                # A client that decodes responses fails inside get_message, which leaves the
                # connection unusable: the subscription is established again, with a Resubscribed.
                self._log_skipped_payload("invalid_utf8", len(error.object))
                continue
            except redis_errors.RedisError as error:
                if not is_outage(error):
                    raise store_error(f"subscribe to {self._channel}", error) from error
                failed_attempts += 1
                self._log_lost(error, failed_attempts)
            finally:
                await self._close(pubsub)
            await asyncio.sleep(backoff.next_delay())

    async def _next_event(self, pubsub: _PubSub) -> Wake | Resubscribed:
        while True:
            message = await pubsub.get_message(timeout=None)
            if message is None:  # the reply to redis-py's health check is no event
                continue
            try:
                event = self._event(message)
            except UnicodeDecodeError as error:
                self._log_skipped_payload("invalid_utf8", len(error.object))
                continue
            if event is not None:
                return event

    async def _close(self, pubsub: _PubSub) -> None:
        connection = pubsub.connection
        if connection is not None and connection.is_connected:
            with suppress(redis_errors.RedisError):
                await pubsub.unsubscribe(self._channel)
        await pubsub.aclose()

    def _log_skipped_payload(self, reason: str, payload_bytes: int) -> None:
        # One payload no pod of this app published must not end the subscription for good.
        logger.warning(
            "wake_payload.skipped", extra={"reason": reason, "payload_bytes": payload_bytes}
        )

    def _log_lost(self, error: redis_errors.RedisError, failed_attempts: int) -> None:
        # One warning per outage; the attempts that follow are developer detail.
        level = logging.WARNING if failed_attempts == 1 else logging.DEBUG
        logger.log(
            level,
            "wake_subscription.lost",
            extra={
                "reason": FailureReason.OUTAGE,
                "error_type": type(error).__name__,
                "failed_attempt_count": failed_attempts,
            },
        )

    def _log_confirmed(self, failed_attempts: int) -> None:
        logger.info("wake_subscription.confirmed", extra={"failed_attempt_count": failed_attempts})

    def _event(self, message: Mapping[str, object]) -> Wake | Resubscribed | None:
        """The event of a message; None, after its log line, for a payload that is no frame."""
        if message["type"] == "subscribe":
            return Resubscribed()
        encoder = self._redis.get_encoder()
        payload = encoder.encode(message["data"])
        encoder.decode(payload, force=True)  # raises UnicodeDecodeError for an undecodable payload
        wake = self._unframe(payload)
        if wake is None:
            self._log_skipped_payload("malformed_frame", len(payload))
        return wake

    def _unframe(self, payload: bytes) -> Wake | None:
        head = _TRACEPARENT_LENGTH.match(payload)
        if head is None:
            return None
        trace_end = head.end() + int(head[1])
        if trace_end > len(payload):
            return None
        encoder = self._redis.get_encoder()
        try:
            traceparent = encoder.decode(payload[head.end() : trace_end], force=True)
            address = encoder.decode(payload[trace_end:], force=True)
        except UnicodeDecodeError:  # the length cuts a character in two
            return None
        return Wake(address, traceparent or None)
