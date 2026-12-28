"""The two entry points of the serving loop, `serve_due` and `serve_lapses`, behind one interface:
a test of what they share runs over both."""

import asyncio
import contextlib
from abc import ABC, abstractmethod
from collections.abc import Awaitable, Callable, Sequence
from datetime import timedelta
from typing import NoReturn, cast

from redis.asyncio import Redis

from tandem import Client, Deadlines, Due, Lapse, Leases
from tandem.keys import DeadlineKeys, deadline_keys, lapse_keys
from tests.support import leases as lease_support
from tests.support.deadlines import SERVING_EVERY, Handler, running, state_of
from tests.support.leases import until_gone
from tests.support.redis_client import typed_redis
from tests.support.waiting import until, until_expiry_moved

CLAIM_FOR = timedelta(milliseconds=300)
LONG_CLAIM_FOR = timedelta(milliseconds=1500)  # a margin that a loaded machine cannot eat
LASTS = timedelta(milliseconds=300)
KIND = "work"
FAMILY = "owner"
NAME = "item-1"  # the key or holder a scenario makes due


def extension_interval(claim_for: timedelta) -> float:
    """The seconds between the extensions of a claim taken for `claim_for`: a third of it."""
    return claim_for.total_seconds() / 3


def unreadable_entries(count: int) -> list[bytes]:
    """`count` queue keys that are no text in a UTF-8 client's encoding; each spells `garbled`,
    so `assert_no_record_carries` finds one that a log record holds as bytes or as text."""
    return [b"\xffgarbled-%d" % number for number in range(count)]


async def seed_due(client: Redis, keys: DeadlineKeys, *entries: bytes) -> None:
    """Make `entries` due in a queue, in this order and before anything the test sets."""
    await client.zadd(keys.due, {entry: score for score, entry in enumerate(entries, 1)})


async def queued_keys(client: Redis, keys: DeadlineKeys) -> set[bytes]:
    """Every key a queue holds in any of its three structures, read by a client that does not
    decode."""
    run = typed_redis(client).execute_command
    replies = (
        await run("ZRANGE", keys.due, 0, -1),
        await run("ZRANGE", keys.claimed, 0, -1),
        await run("HKEYS", keys.claim),
    )
    return {key for reply in replies for key in cast(list[bytes], reply)}


class ServingEntry[Structure, Item](ABC):
    """What a test of the shared serving loop needs of one entry point."""

    logger: str
    handling_event: str
    round_event: str
    failed_event: str
    dropped_event: str
    count_field: str
    scope: dict[str, str]  # the fields every round line carries

    def __init__(self, key_prefix: str) -> None:
        self._key_prefix = key_prefix

    @property
    @abstractmethod
    def queue_keys(self) -> DeadlineKeys:
        """The three keys of the queue the loop claims from."""

    @property
    def claim_key(self) -> str:
        """The key that holds the claim of the item being served."""
        return self.queue_keys.claim

    @property
    def claimed_key(self) -> str:
        """The key of the ZSET that holds when each claim runs out."""
        return self.queue_keys.claimed

    @abstractmethod
    def queued(self, name: str) -> bytes:
        """The queue key under which `name` waits to be handled."""

    async def until_extended_twice(self, observer: Redis) -> None:
        """Wait until the claim of the item being served, taken for `CLAIM_FOR`, runs out two
        extension intervals later than it did when this began: two extensions worked."""

        async def claim_expiry_ms() -> float:
            ((_, expiry_ms),) = await typed_redis(observer).zrange(
                self.claimed_key, 0, -1, withscores=True
            )
            return expiry_ms

        await until_expiry_moved(claim_expiry_ms, 2000 * extension_interval(CLAIM_FOR))

    @abstractmethod
    def plain(self, client: Client, *, claim_for: timedelta = CLAIM_FOR) -> Structure: ...

    @abstractmethod
    def serving(
        self,
        structure: Structure,
        handle: Callable[[Item], Awaitable[None]],
        *,
        every: timedelta = SERVING_EVERY,
    ) -> contextlib.AbstractAsyncContextManager[asyncio.Task[NoReturn]]: ...

    @abstractmethod
    def handler(self, *, hold: bool = False) -> Handler[Item]: ...

    @abstractmethod
    async def make_due(self, client: Client, name: str = NAME) -> None:
        """Arrange that the serving loop finds `name` to handle."""

    @abstractmethod
    async def until_claimable(self, structure: Structure, name: str = NAME) -> None:
        """Wait until the item made due is one the serving loop would claim."""

    async def make_batch(self, client: Client, structure: Structure, names: Sequence[str]) -> None:
        """Arrange that the serving loop claims all of `names` in one batch."""
        for name in names:
            await self.make_due(client, name)
        for name in names:
            await self.until_claimable(structure, name)

    @abstractmethod
    def identity(self, name: str) -> dict[str, str]:
        """The fields the handling lines of `name` carry."""

    @abstractmethod
    def name_of(self, item: Item) -> str: ...

    @abstractmethod
    def due_of(self, item: Item) -> Due:
        """The claimed key and its token behind the handled `item`."""

    @abstractmethod
    def unlogged(self, item: Item) -> list[str]:
        """What no log line of the handling of `item` may carry."""

    @abstractmethod
    async def settle(self, client: Redis, structure: Structure, name: str = NAME) -> None:
        """Wait until the handled `name` is done and nobody else would find it."""


class DueEntry(ServingEntry[Deadlines, Due]):
    logger = "tandem.deadlines"
    handling_event = "deadline_handling.ended"
    round_event = "deadline_round.ended"
    failed_event = "deadline_handler.failed"
    dropped_event = "deadline_entry.dropped"
    count_field = "deadline_count"
    scope = {"deadline_kind": KIND}

    def __init__(self, key_prefix: str, new_deadlines: Callable[..., Deadlines]) -> None:
        super().__init__(key_prefix)
        self._new_deadlines = new_deadlines

    @property
    def queue_keys(self) -> DeadlineKeys:
        return deadline_keys(self._key_prefix, KIND)

    def queued(self, name: str) -> bytes:
        return name.encode()

    def plain(self, client: Client, *, claim_for: timedelta = CLAIM_FOR) -> Deadlines:
        return self._new_deadlines(client, kind=KIND, claim_for=claim_for)

    def serving(
        self,
        structure: Deadlines,
        handle: Callable[[Due], Awaitable[None]],
        *,
        every: timedelta = SERVING_EVERY,
    ) -> contextlib.AbstractAsyncContextManager[asyncio.Task[NoReturn]]:
        return running(structure.serve_due(handle, every=every))

    def handler(self, *, hold: bool = False) -> Handler[Due]:
        return Handler[Due](hold=hold)

    async def make_due(self, client: Client, name: str = NAME) -> None:
        await self.plain(client).set(name, timedelta(0))

    async def until_claimable(self, structure: Deadlines, name: str = NAME) -> None:
        """A deadline set to zero is due at once."""

    def identity(self, name: str) -> dict[str, str]:
        return self.scope

    def name_of(self, item: Due) -> str:
        return item.key

    def due_of(self, item: Due) -> Due:
        return item

    def unlogged(self, item: Due) -> list[str]:
        return [item.key, item.claim]

    async def settle(self, client: Redis, structure: Deadlines, name: str = NAME) -> None:
        async def finished() -> bool:
            return await state_of(client, structure, name) is None

        await until(finished)


class LapseEntry(ServingEntry[Leases, Lapse]):
    logger = "tandem.leases"
    handling_event = "lapse_handling.ended"
    round_event = "lapse_round.ended"
    failed_event = "lapse_handler.failed"
    dropped_event = "lapse_entry.dropped"
    count_field = "lapse_count"
    scope = {"lease_family": FAMILY}

    def __init__(self, key_prefix: str, new_leases: Callable[..., Leases]) -> None:
        super().__init__(key_prefix)
        self._new_leases = new_leases

    @property
    def queue_keys(self) -> DeadlineKeys:
        return lapse_keys(self._key_prefix, FAMILY)

    def queued(self, name: str) -> bytes:
        return f"a-generation:{name}".encode()

    def plain(self, client: Client, *, claim_for: timedelta = CLAIM_FOR) -> Leases:
        return self._new_leases(client, family=FAMILY, lasts=LASTS, claim_for=claim_for)

    def serving(
        self,
        structure: Leases,
        handle: Callable[[Lapse], Awaitable[None]],
        *,
        every: timedelta = SERVING_EVERY,
    ) -> contextlib.AbstractAsyncContextManager[asyncio.Task[NoReturn]]:
        return running(structure.serve_lapses(handle, every=every))

    def handler(self, *, hold: bool = False) -> Handler[Lapse]:
        return lease_support.Handled(hold=hold)

    async def make_due(self, client: Client, name: str = NAME) -> None:
        await self.plain(client).renew(name)

    async def until_claimable(self, structure: Leases, name: str = NAME) -> None:
        await until_gone(structure, name)

    def identity(self, name: str) -> dict[str, str]:
        return {**self.scope, "holder_id": name}

    def name_of(self, item: Lapse) -> str:
        return item.holder

    def due_of(self, item: Lapse) -> Due:
        return item.due

    def unlogged(self, item: Lapse) -> list[str]:
        return [item.generation]

    async def settle(self, client: Redis, structure: Leases, name: str = NAME) -> None:
        async def finished() -> bool:
            return (
                await client.hlen(self.claim_key) == 0 and await client.zcard(self.claimed_key) == 0
            )

        await until(finished)
