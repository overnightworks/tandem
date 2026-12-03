import asyncio
from collections.abc import Callable
from contextlib import AsyncExitStack
from datetime import timedelta

import pytest
from logline import Outcome
from redis.asyncio import Redis

from tandem import Leases, Liveness, Renewal, StoreError
from tandem.errors import BACKOFF_FIRST_SECONDS
from tests.support.deadlines import redis_ms, until_redis_ms
from tests.support.keeping import EVERY, LASTS, LONG_EVERY, LONG_LASTS
from tests.support.leases import liveness_of, until_gone
from tests.support.logs import LogLines
from tests.support.proxy import TcpProxy
from tests.support.store_failures import StoreFailure
from tests.support.waiting import until, within

_LOGGER = "tandem.leases"


async def _inside_kept(leases: Leases, every: timedelta) -> asyncio.Task[None]:
    """A task that waits inside a `kept` block, whose first renewal has completed."""
    inside = asyncio.Event()

    async def body() -> None:
        async with leases.kept("pod-a", every=every):
            inside.set()
            await asyncio.Event().wait()

    task = asyncio.create_task(body())
    await within(inside.wait())
    return task


async def _stalled_at_exit(proxy: TcpProxy, task: asyncio.Task[None]) -> None:
    """Cancel the task and hold the `end` of its exit in flight at the proxy."""
    proxy.stall()
    task.cancel()
    await proxy.requests_stalled()


async def test_kept_renews_before_its_body_runs_and_ends_the_lease_at_exit(
    redis_url: str, make_client: Callable[..., Redis], new_leases: Callable[..., Leases]
):
    """Spec: LEASE-11."""
    leases = new_leases(make_client(redis_url), lasts=LASTS)

    async with leases.kept("pod-a", every=EVERY) as hold:
        assert await liveness_of(leases, "pod-a") is Liveness.ALIVE
        assert await leases.renew("pod-a") == Renewal(started=False, generation=hold.generation)

    await until_gone(leases, "pod-a")


async def test_kept_renews_while_its_body_runs_and_writes_no_line_for_a_renewal_that_succeeds(
    redis_url: str,
    make_client: Callable[..., Redis],
    new_leases: Callable[..., Leases],
    log_lines: LogLines,
):
    """Spec: LEASE-11, LOG-19."""
    client = make_client(redis_url)
    leases = new_leases(client, lasts=LASTS)

    async with leases.kept("pod-a", every=EVERY):
        two_lasts_ms = 2 * LASTS // timedelta(milliseconds=1)
        await until_redis_ms(client, await redis_ms(client) + two_lasts_ms)
        assert await liveness_of(leases, "pod-a") is Liveness.ALIVE

    assert len(log_lines.of("lease_renewal.ended", "tandem.leases")) == 1
    assert not log_lines.of("lease_keeping.ended", _LOGGER)


async def test_a_refusal_at_the_first_renewal_raises_out_of_the_entry(
    url_with_wrong_password: str,
    make_client: Callable[..., Redis],
    new_leases: Callable[..., Leases],
):
    """Spec: LEASE-14."""
    leases = new_leases(make_client(url_with_wrong_password), lasts=LASTS)

    held = leases.kept("pod-a", every=EVERY)

    with pytest.raises(StoreError):
        async with held:
            pytest.fail("the body must not run")


async def test_a_block_that_exits_during_a_run_of_failed_renewals_writes_nothing_more(
    proxied_client: Redis,
    proxy: TcpProxy,
    new_leases: Callable[..., Leases],
    log_lines: LogLines,
):
    """Spec: LOG-8."""
    leases = new_leases(proxied_client, lasts=LASTS)

    async with AsyncExitStack() as stack:
        await stack.enter_async_context(leases.kept("pod-a", every=EVERY))
        proxy.cut()
        await proxy.attempts_reached(2)
        with pytest.raises(StoreError):  # the end at the exit cannot reach the cut store
            await stack.aclose()

    assert [line["outcome"] for line in log_lines.of("lease_keeping.ended", _LOGGER)] == [
        Outcome.FAILED
    ]


async def test_a_failed_renewal_is_retried_after_every_even_when_every_exceeds_the_first_back_off(
    proxy: TcpProxy, proxied_client: Redis, new_leases: Callable[..., Leases]
):
    """Spec: LEASE-14."""
    every = timedelta(seconds=BACKOFF_FIRST_SECONDS * 1.6)
    leases = new_leases(proxied_client, lasts=2 * every)
    clock = asyncio.get_running_loop()

    async with leases.kept("pod-a", every=every):
        proxy.cut()
        await proxy.attempts_reached(1)
        first = clock.time()
        await proxy.attempts_reached(2)
        second = clock.time()
        proxy.restore()

    assert second - first >= every.total_seconds() * 0.9


async def test_a_holder_paused_past_lasts_sees_the_generation_of_its_new_lease(
    proxy: TcpProxy,
    proxied_client: Redis,
    redis_url: str,
    make_client: Callable[..., Redis],
    new_leases: Callable[..., Leases],
):
    """Spec: LEASE-12."""
    paused_pod = new_leases(proxied_client, lasts=LASTS)
    observer_pod = new_leases(make_client(redis_url), lasts=LASTS)

    async with paused_pod.kept("pod-a", every=EVERY) as hold:
        first = hold.generation
        proxy.cut()

        async def lapsed() -> bool:
            return await liveness_of(observer_pod, "pod-a") is Liveness.GONE

        await until(lapsed)
        proxy.restore()

        async def restarted() -> bool:
            return hold.generation != first

        await until(restarted)
        assert await observer_pod.renew("pod-a") == Renewal(
            started=False, generation=hold.generation
        )


async def test_cancelling_the_body_during_a_renewal_leaves_the_holder_gone_for_good(
    proxy: TcpProxy,
    proxied_client: Redis,
    observer: Redis,
    new_leases: Callable[..., Leases],
):
    """Spec: LEASE-15."""
    leases = new_leases(proxied_client, lasts=LASTS)
    task = await _inside_kept(leases, EVERY)
    proxy.stall()
    await proxy.requests_stalled()  # a renewal is in flight

    task.cancel()
    proxy.restore()
    await asyncio.gather(task, return_exceptions=True)

    await until_gone(leases, "pod-a")
    await until_redis_ms(observer, await redis_ms(observer) + 3 * 100)
    assert await liveness_of(leases, "pod-a") is Liveness.GONE


@pytest.mark.parametrize("end_fails", [False, True])
async def test_an_uncancelled_exit_writes_lease_end_ended_like_a_direct_end(
    end_fails: bool,
    refused_store: StoreFailure,
    new_leases: Callable[..., Leases],
    log_lines: LogLines,
):
    """Spec: LEASE-15, LOG-19."""
    leases = new_leases(refused_store.client, lasts=LASTS)

    async def hold_then_exit() -> None:
        async with leases.kept("pod-a", every=EVERY):
            if end_fails:
                await refused_store.begin()

    if end_fails:
        with pytest.raises(StoreError):
            await hold_then_exit()
    else:
        await hold_then_exit()

    (line,) = log_lines.of("lease_end.ended", "tandem.leases")
    assert line["level"] == ("error" if end_fails else "info")
    assert line["outcome"] == ("failed" if end_fails else "ok")
    assert line.get("error_type") == (StoreError.__name__ if end_fails else None)
    assert (line["lease_family"], line["holder_id"]) == ("owner", "pod-a")
    assert not log_lines.of("lease_end.failed", "tandem.leases")


@pytest.mark.parametrize("end_fails", [False, True])
async def test_a_cancelled_exit_waits_for_its_cleanup_before_the_cancellation_propagates(
    end_fails: bool,
    proxied_refusal: StoreFailure,
    redis_url: str,
    make_client: Callable[..., Redis],
    new_leases: Callable[..., Leases],
    log_lines: LogLines,
):
    """Spec: LEASE-15."""
    leases = new_leases(proxied_refusal.client, lasts=LONG_LASTS)
    reader = new_leases(make_client(redis_url), lasts=LASTS)
    task = await _inside_kept(leases, LONG_EVERY)
    await _stalled_at_exit(proxied_refusal.proxy, task)
    task.cancel()
    if end_fails:
        await proxied_refusal.begin()
    proxied_refusal.proxy.restore()
    await asyncio.gather(task, return_exceptions=True)

    assert task.cancelled()
    if end_fails:
        assert await liveness_of(reader, "pod-a") is Liveness.ALIVE
    else:
        await until_gone(reader, "pod-a")
    failures = log_lines.of("lease_end.failed", "tandem.leases")
    assert len(failures) == (1 if end_fails else 0)
    for failure in failures:
        assert failure["level"] == "error"
        assert failure["error_type"] == StoreError.__name__
        assert (failure["lease_family"], failure["holder_id"]) == ("owner", "pod-a")
    errors = [line for line in log_lines.of_logger("tandem.leases") if line["level"] == "error"]
    assert errors == failures


async def test_cancelling_the_exit_and_its_cleanup_together_ends_the_task_cancelled_unlogged(
    proxy: TcpProxy,
    proxied_client: Redis,
    new_leases: Callable[..., Leases],
    log_lines: LogLines,
):
    """Spec: LEASE-15, LOG-9."""
    task = await _inside_kept(new_leases(proxied_client, lasts=LONG_LASTS), LONG_EVERY)
    earlier = asyncio.all_tasks() - {task}
    await _stalled_at_exit(proxy, task)
    for started_since in asyncio.all_tasks() - earlier:
        started_since.cancel()
    await asyncio.gather(task, return_exceptions=True)

    assert task.cancelled()
    assert not [
        line
        for line in log_lines.of_logger("tandem.leases")
        if line["level"] in ("warning", "error")
    ]
