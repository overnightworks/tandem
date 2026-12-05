import asyncio
import signal
from collections.abc import Callable
from datetime import timedelta

import pytest
from logline import Outcome
from redis.asyncio import Redis

from tandem import Leases, Liveness
from tandem.keys import lapse_keys, lease_keys
from tandem.leases import _SWEEP_BATCH
from tests.support.child_process import read_line, start, stop
from tests.support.deadlines import SERVING_EVERY, wait_redis_ms
from tests.support.leases import Handled, liveness_of, serving, until_gone
from tests.support.logs import LogLines
from tests.support.proxy import TcpProxy
from tests.support.serving import CLAIM_FOR, FAMILY, LASTS, LapseEntry
from tests.support.store_failures import StoreFailure
from tests.support.waiting import until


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


async def test_a_connection_drop_is_ridden_out_with_back_off_and_a_raising_handler_leaves_the_loop(
    proxy: TcpProxy,
    proxied_client: Redis,
    lapse_entry: LapseEntry,
    redis_url: str,
    make_client: Callable[..., Redis],
    new_leases: Callable[..., Leases],
):
    """Spec: LEASE-18, LEASE-20."""
    serving_leases = lapse_entry.plain(proxied_client)
    renewer = new_leases(make_client(redis_url), lasts=LASTS, claim_for=CLAIM_FOR)
    attempts: list[str] = []

    async def failing_once(lapse: object) -> None:
        attempts.append("attempt")
        if len(attempts) == 1:
            raise RuntimeError("the handler fails")

    task = asyncio.create_task(serving_leases.serve_lapses(failing_once, every=SERVING_EVERY))
    try:
        proxy.cut()
        await proxy.attempts_reached(2)
        assert not task.done()
        proxy.restore()
        await renewer.renew("pod-a")
        await renewer.renew("pod-b")

        async def twice() -> bool:
            return len(attempts) >= 2

        await until(twice)
        assert not task.done()
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


async def test_the_claims_of_a_held_batch_do_not_expire_and_each_lapse_is_handled_once(
    redis_url: str, make_client: Callable[..., Redis], new_leases: Callable[..., Leases]
):
    """Spec: LEASE-17."""
    client = make_client(redis_url)
    first = new_leases(client, lasts=LASTS, claim_for=CLAIM_FOR)
    second = new_leases(make_client(redis_url), lasts=LASTS, claim_for=CLAIM_FOR)
    holders = ["pod-a", "pod-b", "pod-c"]
    for holder in holders:
        await first.renew(holder)
    for holder in holders:
        await until_gone(first, holder)
    running, other = Handled(hold=True), Handled()

    async with serving(first, running):
        await running.received()
        async with serving(second, other):
            await wait_redis_ms(client, timedelta(milliseconds=3 * 300))
            assert other.items == []
            running.release()
            await running.received(3)
            await wait_redis_ms(client, timedelta(milliseconds=3 * 300))

    assert sorted(lapse.holder for lapse in running.items) == holders
    assert other.items == []


async def test_a_claim_that_runs_out_leaves_the_handler_running(
    redis_url: str,
    make_client: Callable[..., Redis],
    observer: Redis,
    new_leases: Callable[..., Leases],
    key_prefix: str,
):
    """Spec: LEASE-17."""
    client = make_client(redis_url)
    leases = new_leases(client, lasts=LASTS, claim_for=CLAIM_FOR)
    await leases.renew("pod-a")
    running = Handled(hold=True)

    async with serving(leases, running) as task:
        await running.received()
        await observer.delete(lapse_keys(key_prefix, "owner").claim)
        await wait_redis_ms(client, timedelta(milliseconds=300))
        running.release()
        await wait_redis_ms(client, timedelta(milliseconds=300))
        assert not task.done()


async def test_a_claim_that_cannot_be_extended_for_an_outage_leaves_the_handler_running(
    proxy: TcpProxy,
    proxied_client: Redis,
    redis_url: str,
    make_client: Callable[..., Redis],
    new_leases: Callable[..., Leases],
):
    """Spec: LEASE-17."""
    client = make_client(redis_url)
    through_proxy = new_leases(proxied_client, lasts=LASTS, claim_for=CLAIM_FOR)
    await new_leases(client, lasts=LASTS).renew("pod-a")
    running = Handled(hold=True)

    async with serving(through_proxy, running) as task:
        await running.received()
        proxy.cut()
        await wait_redis_ms(client, timedelta(milliseconds=300))
        proxy.restore()
        running.release()
        await wait_redis_ms(client, timedelta(milliseconds=300))
        assert not task.done()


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
    log_lines: LogLines,
):
    """Spec: LOG-11, LOG-26, LEASE-20."""
    leases = lapse_entry.plain(refused_store.client)
    await new_leases(make_client(redis_url), lasts=LASTS, claim_for=CLAIM_FOR).renew("pod-a")
    running = Handled(hold=True)

    async with serving(leases, running) as task:
        if denied_while_handling is not None:
            await running.received()
            await observer.acl_setuser(
                key_prefix, enabled=True, commands=[f"-{denied_while_handling}"]
            )
            running.release()
        (failure, *_) = await log_lines.await_of("lapse_round.ended", _LOGGER)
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
    log_lines: LogLines,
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
    await log_lines.await_of(lapse_entry.round_event, _LOGGER)
    holders = [f"pod-{number}" for number in range(2 * _SWEEP_BATCH + 50)]
    for holder in holders:
        await renewer.renew(holder)
    await until_gone(renewer, holders[-1])
    handled = Handled()
    await proxied_client.ping()  # a connection that is set up, so the stall holds no handshake
    proxy.stall(replies=True)

    async with serving(sweeping, handled):
        await proxy.replies_stalled()
        unswept = await observer.zcard(lease_keys(key_prefix, FAMILY).expiry)
        proxy.restore()
        await handled.received(len(holders))
        _, mass_round = await log_lines.await_of(lapse_entry.round_event, _LOGGER, count=2)

    assert 0 < len(holders) - unswept <= _SWEEP_BATCH
    assert mass_round[lapse_entry.count_field] == len(holders)
    assert {lapse.holder for lapse in handled.items} == set(holders)
