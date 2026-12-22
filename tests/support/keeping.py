"""The two keepers, `Leases.kept` and `Locks.held`, behind one interface: a test of what they share
runs over both."""

import contextlib
from abc import ABC, abstractmethod
from collections.abc import AsyncGenerator, Callable
from datetime import timedelta

from redis.asyncio import Redis

from tandem import Client, Hold, Leases, Liveness, Locks
from tandem.keys import lease_keys
from tests.support import locks as lock_support
from tests.support.leases import liveness_of
from tests.support.waiting import until, until_expiry_moved

LASTS = timedelta(milliseconds=600)
EVERY = timedelta(milliseconds=100)
# A pair for a test whose stall must catch the call at the exit, not a keeper's call before it.
LONG_LASTS = timedelta(seconds=30)
LONG_EVERY = timedelta(seconds=10)
# The `lasts` of a `held` whose failure run or stall must be ridden out, not become a run-out: far
# above what a test holds the store for, with `EVERY` short so a keeper's call comes soon.
RIDE_OUT_LASTS = timedelta(seconds=5)

HOLDER = "pod-a"
LEASE_FAMILY = "owner"
LOCK_NAME = "job-7f3a"


class KeepingEntry(ABC):
    """What a test of the shared keeping loop needs of one keeper."""

    logger: str
    event: str  # the line of a failed run's first failure and its recovery
    identity: dict[str, str]  # the fields every such line carries
    lasts: timedelta  # of the hold a block keeps
    every: timedelta = EVERY  # between its renewals or extensions
    exit_event: str  # the step of the call the exit makes
    exit_failed_event: str  # its failure, when a cancellation reaches the exit

    @abstractmethod
    def keeping(self, client: Client) -> contextlib.AbstractAsyncContextManager[None]:
        """A block that keeps its hold through `client` and makes the hold before it runs."""

    @abstractmethod
    def secrets(self) -> list[str]:
        """What no log line may carry: the generations of the hold the last block kept, and its
        name where the lines do not name it."""

    @abstractmethod
    async def alive(self) -> bool:
        """Whether the hold lives, read through a client of its own."""

    @abstractmethod
    async def expires_at_ms(self) -> float:
        """When the hold lapses, in Redis's ms: each renewal or extension that worked moves it."""

    async def until_extended_twice(self) -> None:
        """Wait until two more renewals or extensions have worked."""
        await until_expiry_moved(self.expires_at_ms, 2 * EVERY.total_seconds() * 1000)


class KeptEntry(KeepingEntry):
    logger = "tandem.leases"
    event = "lease_keeping.ended"
    exit_event = "lease_end.ended"
    exit_failed_event = "lease_end.failed"
    identity = {"lease_family": LEASE_FAMILY, "holder_id": HOLDER}
    lasts = LASTS

    def __init__(
        self, key_prefix: str, observer: Redis, new_leases: Callable[..., Leases], reader: Client
    ) -> None:
        self._key_prefix = key_prefix
        self._observer = observer
        self._new_leases = new_leases
        self._reader = self._leases_of(reader)
        self._leases: dict[Client, Leases] = {}
        self._entered = ""
        self._hold: Hold | None = None

    def _leases_of(self, client: Client) -> Leases:
        return self._new_leases(client, family=LEASE_FAMILY, lasts=self.lasts)

    @contextlib.asynccontextmanager
    async def keeping(self, client: Client) -> AsyncGenerator[None]:
        if client not in self._leases:
            self._leases[client] = self._leases_of(client)
        leases = self._leases[client]
        async with leases.kept(HOLDER, every=self.every) as hold:
            self._entered, self._hold = hold.generation, hold
            yield

    def secrets(self) -> list[str]:
        assert self._hold is not None
        return [self._entered, self._hold.generation]

    async def alive(self) -> bool:
        return await liveness_of(self._reader, HOLDER) is Liveness.ALIVE

    async def expires_at_ms(self) -> float:
        expiry = lease_keys(self._key_prefix, LEASE_FAMILY).expiry
        score = await self._observer.zscore(expiry, HOLDER)
        assert score is not None
        return score


class HeldEntry(KeepingEntry):
    logger = "tandem.locks"
    event = "lock_keeping.ended"
    exit_event = "lock_release.ended"
    exit_failed_event = "lock_release.failed"
    identity = {"lock_family": lock_support.FAMILY}
    lasts = RIDE_OUT_LASTS

    def __init__(
        self, key_prefix: str, observer: Redis, new_locks: Callable[..., Locks], reader: Client
    ) -> None:
        self._key_prefix = key_prefix
        self._observer = observer
        self._new_locks = new_locks
        self._reader = new_locks(reader, lasts=RIDE_OUT_LASTS)
        self._locks: dict[Client, Locks] = {}
        self._generation = ""

    @contextlib.asynccontextmanager
    async def keeping(self, client: Client) -> AsyncGenerator[None]:
        if client not in self._locks:
            self._locks[client] = self._new_locks(client, lasts=self.lasts)
        locks = self._locks[client]

        async def acquired() -> bool:
            generation = await locks.acquire(LOCK_NAME)
            self._generation = generation or ""
            return generation is not None

        await until(acquired)  # a block that ended in a failed run leaves its lock until it lapses
        async with locks.held(LOCK_NAME, self._generation, every=self.every):
            yield

    def secrets(self) -> list[str]:
        return [self._generation, LOCK_NAME]

    async def alive(self) -> bool:
        state = await self._reader.state(LOCK_NAME)
        return state.liveness is Liveness.ALIVE and state.generation == self._generation

    async def expires_at_ms(self) -> float:
        return await lock_support.expiry_of(self._observer, self._key_prefix, LOCK_NAME)
