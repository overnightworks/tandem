"""The two entry points of the serving loop, `serve_due` and `serve_lapses`, behind one interface:
a test of what they share runs over both."""

import asyncio
import contextlib
from abc import ABC, abstractmethod
from collections.abc import Awaitable, Callable
from datetime import timedelta
from typing import NoReturn

from redis.asyncio import Redis

from tandem import Client, Deadlines, Due, Lapse, Leases
from tandem.keys import deadline_keys, lapse_keys
from tests.support import deadlines as deadline_support
from tests.support import leases as lease_support
from tests.support.attempts import (
    Attempts,
    BrokenExtensionDeadlines,
    BrokenExtensionLeases,
    ObservedDeadlines,
    ObservedLeases,
)
from tests.support.backoffs import BackoffRecordingDeadlines, BackoffRecordingLeases, Backoffs
from tests.support.deadlines import Handler, state_of, wait_redis_ms
from tests.support.leases import until_gone
from tests.support.waiting import until

CLAIM_FOR = timedelta(milliseconds=300)
LONG_CLAIM_FOR = timedelta(milliseconds=1500)  # a margin that a loaded machine cannot eat
LASTS = timedelta(milliseconds=300)
KIND = "work"
FAMILY = "owner"
NAME = "item-1"  # the key or holder a scenario makes due


class ServingEntry[Structure, Item](ABC):
    """What a test of the shared serving loop needs of one entry point."""

    logger: str
    handling_event: str
    round_event: str
    failed_event: str
    count_field: str
    scope: dict[str, str]  # the fields every round line carries

    def __init__(self, key_prefix: str, attempts: Attempts) -> None:
        self._key_prefix = key_prefix
        self._attempts = attempts

    @property
    @abstractmethod
    def claim_key(self) -> str:
        """The key that holds the claim of the item being served."""

    @abstractmethod
    def plain(self, client: Client, *, claim_for: timedelta = CLAIM_FOR) -> Structure: ...

    @abstractmethod
    def recording(self, client: Client, backoffs: Backoffs) -> Structure:
        """The structure whose back-offs after a failed round go to `backoffs`."""

    @abstractmethod
    def observed(self, client: Client, *, claim_for: timedelta = CLAIM_FOR) -> Structure:
        """The structure whose claim extensions' attempts go to the fixture's `attempts`."""

    @abstractmethod
    def broken_extension(self, client: Client) -> Structure:
        """The structure whose claim extensions raise an error that is no `StoreError`."""

    @abstractmethod
    def serving(
        self, structure: Structure, handle: Callable[[Item], Awaitable[None]]
    ) -> contextlib.AbstractAsyncContextManager[asyncio.Task[NoReturn]]: ...

    @abstractmethod
    def handler(self, *, hold: bool = False) -> Handler[Item]: ...

    @abstractmethod
    async def make_due(self, client: Client, name: str = NAME) -> None:
        """Arrange that the serving loop finds `name` to handle."""

    @abstractmethod
    async def until_claimable(self, structure: Structure, name: str = NAME) -> None:
        """Wait until the item made due is one the serving loop would claim."""

    @abstractmethod
    def identity(self, name: str) -> dict[str, str]:
        """The fields the handling lines of `name` carry."""

    @abstractmethod
    def name_of(self, item: Item) -> str: ...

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
    count_field = "deadline_count"
    scope = {"deadline_kind": KIND}

    def __init__(
        self, key_prefix: str, attempts: Attempts, new_deadlines: Callable[..., Deadlines]
    ) -> None:
        super().__init__(key_prefix, attempts)
        self._new_deadlines = new_deadlines

    @property
    def claim_key(self) -> str:
        return deadline_keys(self._key_prefix, KIND).claim

    def plain(self, client: Client, *, claim_for: timedelta = CLAIM_FOR) -> Deadlines:
        return self._new_deadlines(client, kind=KIND, claim_for=claim_for)

    def recording(self, client: Client, backoffs: Backoffs) -> Deadlines:
        return BackoffRecordingDeadlines(
            client,
            key_prefix=self._key_prefix,
            kind=KIND,
            claim_for=CLAIM_FOR,
            backoffs=backoffs,
        )

    def observed(self, client: Client, *, claim_for: timedelta = CLAIM_FOR) -> Deadlines:
        return ObservedDeadlines(
            client,
            key_prefix=self._key_prefix,
            kind=KIND,
            claim_for=claim_for,
            attempts=self._attempts,
        )

    def broken_extension(self, client: Client) -> Deadlines:
        return BrokenExtensionDeadlines(
            client, key_prefix=self._key_prefix, kind=KIND, claim_for=CLAIM_FOR
        )

    def serving(
        self, structure: Deadlines, handle: Callable[[Due], Awaitable[None]]
    ) -> contextlib.AbstractAsyncContextManager[asyncio.Task[NoReturn]]:
        return deadline_support.serving(structure, handle)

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
    count_field = "lapse_count"
    scope = {"lease_family": FAMILY}

    def __init__(
        self, key_prefix: str, attempts: Attempts, new_leases: Callable[..., Leases]
    ) -> None:
        super().__init__(key_prefix, attempts)
        self._new_leases = new_leases

    @property
    def claim_key(self) -> str:
        return lapse_keys(self._key_prefix, FAMILY).claim

    def plain(self, client: Client, *, claim_for: timedelta = CLAIM_FOR) -> Leases:
        return self._new_leases(client, family=FAMILY, lasts=LASTS, claim_for=claim_for)

    def recording(self, client: Client, backoffs: Backoffs) -> Leases:
        return BackoffRecordingLeases(
            client,
            key_prefix=self._key_prefix,
            family=FAMILY,
            lasts=LASTS,
            claim_for=CLAIM_FOR,
            backoffs=backoffs,
        )

    def observed(self, client: Client, *, claim_for: timedelta = CLAIM_FOR) -> Leases:
        return ObservedLeases(
            client,
            key_prefix=self._key_prefix,
            family=FAMILY,
            lasts=LASTS,
            claim_for=claim_for,
            attempts=self._attempts,
        )

    def broken_extension(self, client: Client) -> Leases:
        return BrokenExtensionLeases(
            client, key_prefix=self._key_prefix, family=FAMILY, lasts=LASTS, claim_for=CLAIM_FOR
        )

    def serving(
        self, structure: Leases, handle: Callable[[Lapse], Awaitable[None]]
    ) -> contextlib.AbstractAsyncContextManager[asyncio.Task[NoReturn]]:
        return lease_support.serving(structure, handle)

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

    def unlogged(self, item: Lapse) -> list[str]:
        return [item.generation]

    async def settle(self, client: Redis, structure: Leases, name: str = NAME) -> None:
        await wait_redis_ms(client, 3 * CLAIM_FOR)
