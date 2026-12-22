"""The two ways the store fails a client that `StoreError` tells apart: an outage and a refusal."""

from dataclasses import dataclass, field
from typing import cast

import pytest
from redis.asyncio import Redis
from redis.credentials import CredentialProvider

from tandem.errors import FailureReason
from tests.support.proxy import TcpProxy
from tests.support.redis_client import typed_redis
from tests.support.waiting import until

# Above the server's `acllog-max-len` (128), so ACL LOG returns every entry it keeps, not ten.
ACL_LOG_ENTRIES = 1000

# The (failure, fails) cases of a test whose call succeeds or fails: no failure begins when it
# succeeds, so that runs once, with the failure fixture set indirectly.
SUCCESS_ONCE_AND_EACH_FAILURE = [
    pytest.param(FailureReason.OUTAGE, False, id="it-succeeds"),
    pytest.param(FailureReason.OUTAGE, True, id="an-outage-fails-it"),
    pytest.param(FailureReason.REFUSED, True, id="a-refusal-fails-it"),
]


@dataclass
class StoreFailure:
    """A failure of `client`'s store that a test begins and ends, and counts at the store."""

    reason: FailureReason
    client: Redis
    proxy: TcpProxy
    observer: Redis
    user: str  # the ACL user of a refusing client
    _refused_before_begin: int = field(default=0, init=False)

    async def begin(self) -> None:
        if self.reason is FailureReason.OUTAGE:
            self.proxy.cut()
        else:
            self._refused_before_begin = await self._refused()
            await typed_redis(self.observer).acl_setuser(
                self.user, enabled=True, commands=["-evalsha"]
            )

    async def begin_at_the_stall(self) -> None:
        """Begin the failure and let it meet what the proxy holds stalled: the cut of an outage
        drops it, a refusal needs it delivered."""
        await self.begin()
        if self.reason is FailureReason.REFUSED:
            self.proxy.restore()

    async def end(self) -> None:
        if self.reason is FailureReason.OUTAGE:
            self.proxy.restore()
        else:
            await typed_redis(self.observer).acl_setuser(
                self.user, enabled=True, commands=["+evalsha"]
            )

    async def failures(self) -> int:
        """The attempts the store failed since `begin`: refused connections or refused commands."""
        if self.reason is FailureReason.OUTAGE:
            return self.proxy.attempts
        return await self._refused() - self._refused_before_begin

    async def until_failed(self, count: int) -> None:
        """Wait until the store has failed `count` attempts since `begin`."""
        if self.reason is FailureReason.OUTAGE:
            await self.proxy.attempts_reached(count)
            return

        async def reached() -> bool:
            return await self.failures() >= count

        await until(reached)

    async def assert_counted_by(self, failed_run_count: int) -> None:
        """A client's count of its failed attempts matches the store's: exactly for a refusal, which
        Redis logs per command, and at least the refused connections for an outage."""
        at_the_store = await self.failures()
        if self.reason is FailureReason.OUTAGE:
            assert failed_run_count >= at_the_store
        else:
            assert failed_run_count == at_the_store

    async def _refused(self) -> int:
        """The commands Redis refused the ACL user so far; it merges entries of one user, reason
        and object into one with a `count`."""
        entries = await typed_redis(self.observer).acl_log(count=ACL_LOG_ENTRIES)
        return sum(cast(int, entry["count"]) for entry in entries if entry["username"] == self.user)


class SecretSourceDown(Exception):
    """What a host's own credential provider raises; redis-py passes it on as it is."""


class SecretSource(CredentialProvider):
    """A host's credential provider whose secret source a test takes down: a failure of a call that
    is no `StoreError`, met at the next connection the client opens."""

    def __init__(self) -> None:
        self.down = False

    def get_credentials(self) -> tuple[str, str]:
        if self.down:
            raise SecretSourceDown
        return "default", "any: the user has no password"
