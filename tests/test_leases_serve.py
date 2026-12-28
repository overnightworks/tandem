import asyncio
import signal
from collections.abc import Callable
from datetime import timedelta

import pytest
from logline import Outcome
from logline.testing import LogStream
from redis.asyncio import Redis

from tandem import Leases, Liveness
from tandem.keys import lapse_keys, lease_keys
from tandem.leases import SWEEP_BATCH
from tests.support.backends import Backend
from tests.support.child_process import read_line, start, stop
from tests.support.deadlines import wait_redis_ms
from tests.support.leases import Handled, liveness_of, serving, until_gone
from tests.support.proxy import TcpProxy
from tests.support.redis_client import typed_redis
from tests.support.serving import CLAIM_FOR, FAMILY, LASTS, LapseEntry, queued_keys
from tests.support.store_failures import StoreFailure
from tests.support.waiting import within

pytestmark = pytest.mark.integration


async def _start_process(*arguments: str) -> asyncio.subprocess.Process:
    return await start("tests.support.lease_process", *arguments)


async def test_the_lapse_of_a_killed_pod_reaches_one_handler_and_another_if_that_claimer_dies(
    redis_url: str,
    make_client: Callable[..., Redis],
    new_leases: Callable[..., Leases],
    key_prefix: str,
):
    """Spec: LEASE-16."""
    client = make_client(redis_url)
    leases = new_leases(client, lasts=timedelta(seconds=2), claim_for=CLAIM_FOR)
    holder = await _start_process("renew", redis_url, key_prefix, "pod-a", "2000")
    claimer: asyncio.subprocess.Process | None = None
    try:
        assert await read_line(holder) == "RENEWED"
        holder.send_signal(signal.SIGKILL)
        assert await liveness_of(leases, "pod-a") is Liveness.ALIVE

        claimer = await _start_process("serve", redis_url, key_prefix, "300")
        assert await read_line(claimer) == "HANDLING pod-a"
        handled = Handled()
        async with serving(leases, handled):
            await wait_redis_ms(client, timedelta(milliseconds=1000))
            assert handled.items == []
            claimer.send_signal(signal.SIGKILL)
            (lapse,) = await handled.received()
        assert lapse.holder == "pod-a"
    finally:
        for process in (holder, claimer):
            if process is not None:
                await stop(process)


_LOGGER = LapseEntry.logger


@pytest.mark.parametrize(
    ("refused_store", "denied_while_handling", "lapse_count"),
    [("evalsha", None, 0), ("hset", None, 0), ("flushall", "zrem", 1)],
    ids=["at the sweep", "at the first claim", "after the first claim"],
    indirect=["refused_store"],
)
async def test_a_refusal_writes_one_failed_line_with_its_reason_and_serve_lapses_goes_on(
    refused_store: StoreFailure,
    denied_while_handling: str | None,
    lapse_count: int,
    redis_url: str,
    observer: Redis,
    make_client: Callable[..., Redis],
    new_leases: Callable[..., Leases],
    lapse_entry: LapseEntry,
    key_prefix: str,
    log_lines: LogStream,
):
    """Spec: LOG-11, LOG-26, LEASE-20."""
    leases = lapse_entry.plain(refused_store.client)
    await new_leases(make_client(redis_url), lasts=LASTS, claim_for=CLAIM_FOR).renew("pod-a")
    running = Handled(hold=True)

    async with serving(leases, running) as task:
        if denied_while_handling is not None:
            await running.received()
            await typed_redis(observer).acl_setuser(
                key_prefix, enabled=True, commands=[f"-{denied_while_handling}"]
            )
            running.release()
        (failure, *_) = await within(log_lines.await_for("lapse_round.ended", logger=_LOGGER))
        await refused_store.until_failed(2)
        assert not task.done()

    assert (failure["level"], failure["outcome"], failure["reason"]) == (
        "warning",
        Outcome.FAILED,
        "refused",
    )
    assert (failure["lapse_count"], failure["failed_count"]) == (lapse_count, 0)


async def test_a_mass_expiry_is_swept_in_bounded_calls_and_every_lapse_is_handled_in_one_round(
    proxy: TcpProxy,
    proxied_client: Redis,
    lapse_entry: LapseEntry,
    redis_url: str,
    make_client: Callable[..., Redis],
    new_leases: Callable[..., Leases],
    observer: Redis,
    key_prefix: str,
    log_lines: LogStream,
):
    """Spec: LEASE-16, LEASE-24."""
    client = make_client(redis_url)
    renewer = new_leases(client, lasts=LASTS, claim_for=CLAIM_FOR)
    sweeping = lapse_entry.plain(proxied_client)
    # One lapse served first, so that the server has loaded the scripts and the stall below holds
    # the reply of a sweep, not of a script load.
    await renewer.renew("warm-up")
    await until_gone(renewer, "warm-up")
    warm_up = Handled()
    async with serving(sweeping, warm_up):
        await warm_up.received()
        await lapse_entry.settle(client, sweeping)
    await within(log_lines.await_for(lapse_entry.round_event, logger=_LOGGER))
    holders = [f"pod-{number}" for number in range(2 * SWEEP_BATCH + 50)]
    for holder in holders:
        await renewer.renew(holder)
    await until_gone(renewer, holders[-1])
    handled = Handled()
    # Set up a connection so the stall holds no handshake.
    await typed_redis(proxied_client).ping()
    proxy.stall(replies=True)

    async with serving(sweeping, handled):
        await proxy.replies_stalled()
        unswept = await observer.zcard(lease_keys(key_prefix, FAMILY).expiry)
        proxy.restore()
        await handled.received(len(holders))
        _, mass_round = await within(
            log_lines.await_for(lapse_entry.round_event, logger=_LOGGER, count=2)
        )

    assert 0 < len(holders) - unswept <= SWEEP_BATCH
    assert mass_round[lapse_entry.count_field] == len(holders)
    assert {lapse.holder for lapse in handled.items} == set(holders)


@pytest.mark.parametrize(
    ("holder", "generation"),
    [(b"\xff", b"a-generation"), (b"pod-b", b"\xff")],
    ids=["a holder that is not text", "a generation that is not text"],
)
async def test_an_expired_lease_it_cannot_read_is_dropped_and_the_one_beside_it_is_handled(
    backend: Backend,
    new_leases: Callable[..., Leases],
    lapse_entry: LapseEntry,
    key_prefix: str,
    log_lines: LogStream,
    holder: bytes,
    generation: bytes,
):
    """Spec: LEASE-30, DEADLINE-31, LOG-37, LOG-43."""
    client = backend.new_client()
    leases = new_leases(backend.new_client(), lasts=LASTS, claim_for=CLAIM_FOR)
    keys = lease_keys(key_prefix, FAMILY)
    await client.zadd(keys.expiry, {holder: 1, b"pod-a": 2})
    await client.hset(keys.generation, mapping={holder: generation, b"pod-a": b"gen-a"})
    handled = Handled()

    async with serving(leases, handled) as task:
        await handled.received()
        (round_line,) = await within(log_lines.await_for("lapse_round.ended", logger=_LOGGER))
        await lapse_entry.settle(client, leases)
        assert not task.done()

    assert [(lapse.holder, lapse.generation) for lapse in handled.items] == [("pod-a", "gen-a")]
    assert round_line["lapse_count"] == 1
    dropped = log_lines.events("lapse_entry.dropped", logger=_LOGGER)
    assert [(line["level"], line["dropped_count"], line["lease_family"]) for line in dropped] == [
        ("warning", 1, FAMILY)
    ]
    assert await client.zcard(keys.expiry) == 0
    assert await client.hlen(keys.generation) == 0
    assert await queued_keys(client, lapse_keys(key_prefix, FAMILY)) == set()
