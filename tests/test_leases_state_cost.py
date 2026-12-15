from collections.abc import Awaitable, Callable

import pytest
from redis.asyncio import Redis

from tandem import Leases
from tandem.keys import lease_keys
from tests.support.waiting import within

pytestmark = pytest.mark.integration

HOLDERS = 50


async def commands_of_scripts_on(
    observer: Redis, key: str, read: Callable[[], Awaitable[object]]
) -> list[str]:
    """The names of the commands that scripts ran on `key` while `read` ran, in order."""
    marker = f"{key}:end"
    async with observer.monitor() as monitor:
        await monitor.connect()
        await read()
        await observer.get(marker)
        events = monitor.listen()
        names: list[str] = []
        while (event := await within(anext(events)))["command"] != f"GET {marker}":
            command = event["command"].split()
            if event["client_type"] == "lua" and key in command:
                names.append(command[0])
        return names


async def read_state(leases: Leases, holders: list[str]) -> object:
    return await leases.state(holders)


async def read_roster(leases: Leases, holders: list[str]) -> object:
    return await leases.live()


@pytest.mark.parametrize("read", [read_state, read_roster], ids=["state", "roster"])
async def test_a_read_over_many_holders_writes_and_reads_the_epoch_once(
    read: Callable[[Leases, list[str]], Awaitable[object]],
    observer: Redis,
    new_leases: Callable[..., Leases],
    key_prefix: str,
    make_client: Callable[..., Redis],
    redis_url: str,
):
    """Spec: LEASE-8, LEASE-10."""
    leases = new_leases(make_client(redis_url))
    holders = [f"pod-{number}" for number in range(HOLDERS)]
    for holder in holders:
        await leases.renew(holder)
    epoch = lease_keys(key_prefix, "owner").epoch

    commands = await commands_of_scripts_on(observer, epoch, lambda: read(leases, holders))

    assert commands == ["SET", "GET"]
