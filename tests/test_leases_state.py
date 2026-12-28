import asyncio
from collections.abc import Callable, Sequence
from datetime import timedelta

import pytest
from logline.testing import LogStream
from redis.asyncio import Redis

from tandem import Leases, LeaseState, Liveness, Script
from tandem.keys import LeaseKeys, LockKeys, lease_keys, lock_keys
from tests.support.backends import Backend
from tests.support.leases import (
    UNREADABLE_HOLDS,
    liveness_of,
    store_hold,
    stored_holds,
    until_gone,
)
from tests.support.redis_client import typed_redis
from tests.support.waiting import within

pytestmark = pytest.mark.integration

LASTS = timedelta(milliseconds=300)
LONG_LASTS = timedelta(seconds=30)
READERS = 3
CYCLES = 8


async def test_a_live_holder_reads_alive_with_its_generation_and_its_expiry_unchanged(
    backend: Backend,
    observer: Redis,
    new_leases: Callable[..., Leases],
    key_prefix: str,
):
    """Spec: LEASE-7."""
    leases = new_leases(backend.new_client(), lasts=LONG_LASTS)
    renewal = await leases.renew("pod-a")
    expiry = lease_keys(key_prefix, "owner").expiry
    expires_before = await observer.zscore(expiry, "pod-a")

    state = (await leases.state(["pod-a"]))["pod-a"]

    assert state.liveness is Liveness.ALIVE
    assert state.generation == renewal.generation
    assert state.remaining is not None
    assert timedelta(0) < state.remaining <= LONG_LASTS
    assert await observer.zscore(expiry, "pod-a") == expires_before


async def test_reading_the_state_of_an_absent_holder_creates_no_lease(
    backend: Backend,
    observer: Redis,
    new_leases: Callable[..., Leases],
    key_prefix: str,
):
    """Spec: LEASE-7."""
    leases = new_leases(backend.new_client())
    keys = lease_keys(key_prefix, "owner")

    await leases.state(["pod-a"])

    assert await observer.zcard(keys.expiry) == 0
    assert await observer.hlen(keys.generation) == 0


@pytest.mark.parametrize("ended_first", [True, False], ids=["ended", "expired"])
async def test_an_ended_or_expired_holder_reads_gone_without_generation_or_remaining(
    backend: Backend,
    new_leases: Callable[..., Leases],
    ended_first: bool,
):
    """Spec: LEASE-8."""
    leases = new_leases(backend.new_client(), lasts=LASTS)
    renewal = await leases.renew("pod-a")
    if ended_first:
        assert await leases.end("pod-a", renewal.generation) is True

    await until_gone(leases, "pod-a")

    assert (await leases.state(["pod-a"]))["pod-a"] == LeaseState(Liveness.GONE, None, None)


async def test_a_lapsed_and_renewed_holder_reads_the_new_generation_and_the_old_one_ends_nothing(
    backend: Backend, new_leases: Callable[..., Leases]
):
    """Spec: LEASE-6, LEASE-7."""
    leases = new_leases(backend.new_client(), lasts=LASTS)
    old = await leases.renew("pod-a")
    await until_gone(leases, "pod-a")

    new = await leases.renew("pod-a")
    state = (await leases.state(["pod-a"]))["pod-a"]

    assert new.generation != old.generation
    assert state.generation == new.generation
    assert await leases.end("pod-a", old.generation) is False
    assert await liveness_of(leases, "pod-a") is Liveness.ALIVE


def _readable_at(tick: int, generations: Sequence[str]) -> frozenset[tuple[Liveness, str | None]]:
    if tick == 0:
        return frozenset({(Liveness.GONE, None)})
    cycle, step = divmod(tick - 1, 4)
    gone, alive = (Liveness.GONE, None), (Liveness.ALIVE, generations[cycle])
    return [
        frozenset({gone, alive}),
        frozenset({alive}),
        frozenset({alive, gone}),
        frozenset({gone}),
    ][step]


# Real Redis only: fakeredis answers without yielding to the loop, so the readers starve the writer.
async def test_a_state_racing_renewals_and_ends_of_its_holder_reads_the_generation_live_then(
    redis_url: str,
    make_client: Callable[..., Redis],
    new_leases: Callable[..., Leases],
    settled_epoch: None,
):
    # The writer counts its transitions in `ticks`, four per cycle: renew called, renew returned
    # (live), end called, end returned (gone). A read that saw ticks `before` to `after` may report
    # only what the holder could read at one of those ticks. After the returned renew and the
    # returned end, the writer waits for a read wholly inside that tick.
    """Spec: LEASE-7."""
    writer = new_leases(make_client(redis_url), lasts=LONG_LASTS)
    readers = [new_leases(make_client(redis_url), lasts=LONG_LASTS) for _ in range(READERS)]
    ticks = 0
    generations: list[str] = []
    finished = asyncio.Event()
    read_within_tick = asyncio.Event()
    reads: list[tuple[int, int, LeaseState]] = []

    async def settle_into_next_tick() -> None:
        nonlocal ticks
        ticks += 1
        read_within_tick.clear()
        await within(read_within_tick.wait())

    async def write() -> None:
        nonlocal ticks
        try:
            for _ in range(CYCLES):
                ticks += 1
                renewal = await writer.renew("pod-a")
                generations.append(renewal.generation)
                await settle_into_next_tick()
                ticks += 1
                await writer.end("pod-a", renewal.generation)
                await settle_into_next_tick()
        finally:
            finished.set()

    async def read(reader: Leases) -> None:
        while not finished.is_set():
            before = ticks
            state = (await reader.state(["pod-a"]))["pod-a"]
            after = ticks
            reads.append((before, after, state))
            if before == after and after % 4 in (0, 2):
                read_within_tick.set()

    await asyncio.gather(write(), *(read(reader) for reader in readers))

    for before, after, state in reads:
        readable = {
            pair for tick in range(before, after + 1) for pair in _readable_at(tick, generations)
        }
        assert (state.liveness, state.generation) in readable
        assert (state.remaining is not None) is (state.liveness is Liveness.ALIVE)


async def test_many_holders_read_in_one_round_trip_each_by_its_own_liveness(
    backend: Backend,
    new_leases: Callable[..., Leases],
    settled_epoch: None,
    monkeypatch: pytest.MonkeyPatch,
):
    """Spec: LEASE-7."""
    client = backend.new_client()
    leases = new_leases(client, lasts=LONG_LASTS)
    alive = await leases.renew("alive")
    ended = await leases.renew("ended")
    await leases.end("ended", ended.generation)
    await leases.state(["alive"])  # loads the script, so the counted read is one command
    commands: list[object] = []
    execute_command = typed_redis(client).execute_command

    async def counted(*arguments: object, **options: object) -> object:
        commands.append(arguments[0])
        return await execute_command(*arguments, **options)

    monkeypatch.setattr(client, "execute_command", counted)

    states = await leases.state(["alive", "ended", "never"])

    assert len(commands) == 1
    assert states["alive"].generation == alive.generation
    assert states["alive"].liveness is Liveness.ALIVE
    assert states["ended"] == LeaseState(Liveness.GONE, None, None)
    assert states["never"] == LeaseState(Liveness.GONE, None, None)


@pytest.mark.parametrize(("generation", "expiry_ms", "read", "has_remaining"), UNREADABLE_HOLDS)
async def test_a_live_holder_reads_alive_with_none_for_what_is_missing_or_unreadable(
    backend: Backend,
    new_leases: Callable[..., Leases],
    key_prefix: str,
    log_lines: LogStream,
    generation: bytes | None,
    expiry_ms: float | None,
    read: str | None,
    has_remaining: bool,
):
    """Spec: LEASE-28, LOG-4."""
    client = backend.new_client()
    leases = new_leases(backend.new_client(), lasts=LONG_LASTS)
    good = await leases.renew("good")
    keys = lease_keys(key_prefix, "owner")
    for holder in ("pod-a", "pod-b"):
        await leases.renew(holder)
        await store_hold(client, keys, holder, generation=generation, expiry_ms=expiry_ms)
    before = await stored_holds(client, keys)

    states = await leases.state(["pod-a", "pod-b", "good"])

    for holder in ("pod-a", "pod-b"):
        assert states[holder].liveness is Liveness.ALIVE
        assert states[holder].generation == read
        assert (states[holder].remaining is not None) is has_remaining
    assert states["good"].generation == good.generation
    assert states["good"].remaining is not None
    (line,) = log_lines.events("lease_state_read.ended", logger="tandem.leases")
    assert (line["level"], line["outcome"], line["unreadable_count"]) == ("warning", "ok", 2)
    assert await stored_holds(client, keys) == before


# Real Redis only: fakeredis fails inside its script engine on an infinite reply.
async def test_a_live_holder_with_an_infinite_expiry_reads_alive_without_remaining(
    redis_url: str,
    make_client: Callable[..., Redis],
    new_leases: Callable[..., Leases],
    key_prefix: str,
    log_lines: LogStream,
):
    """Spec: LEASE-28, LOG-4."""
    client = make_client(redis_url)
    leases = new_leases(client, lasts=LONG_LASTS)
    renewal = await leases.renew("pod-a")
    await client.zadd(lease_keys(key_prefix, "owner").expiry, {"pod-a": float("inf")})

    state = (await leases.state(["pod-a"]))["pod-a"]

    assert state == LeaseState(Liveness.ALIVE, renewal.generation, None)
    (line,) = log_lines.events("lease_state_read.ended", logger="tandem.leases")
    assert (line["level"], line["unreadable_count"]) == ("warning", 1)


async def test_a_client_that_decodes_responses_raises_on_an_entry_that_is_not_text(
    backend: Backend, new_leases: Callable[..., Leases], key_prefix: str
):
    """Spec: LEASE-31."""
    keys = lease_keys(key_prefix, "owner")
    await backend.new_client().zadd(keys.expiry, {b"\xff": float("inf")})
    leases = new_leases(backend.new_client(decode_responses=True))

    with pytest.raises(UnicodeDecodeError):
        await leases.live()


@pytest.mark.parametrize(
    ("function", "keys_of", "label"),
    [("lease_state", lease_keys, b"live"), ("lock_state", lock_keys, b"held")],
    ids=["a lease", "a lock"],
)
async def test_a_hosts_script_reads_false_for_the_missing_generation_of_a_live_hold(
    backend: Backend,
    key_prefix: str,
    function: str,
    keys_of: Callable[[str, str], LeaseKeys | LockKeys],
    label: bytes,
):
    """Spec: LUA-11."""
    client = backend.new_client()
    keys = keys_of(key_prefix, "owner")
    await client.zadd(keys.expiry, {"pod-a": 1e17})
    script = Script(
        client,
        "local keys = {epoch = KEYS[1], expiry = KEYS[2], generation = KEYS[3]}\n"
        f"local state = tandem.{function}(keys, 'pod-a', ARGV[1])\n"
        "return {state[1], state[2] == false}",
    )

    reply = await script.run([keys.epoch, keys.expiry, keys.generation], [1])

    assert reply == [label, 1]
