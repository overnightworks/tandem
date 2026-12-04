import asyncio
import signal
import sys
from collections.abc import Awaitable, Callable
from datetime import timedelta

import pytest
from logline import Outcome
from redis.asyncio import Redis

from tandem import Leases, Liveness
from tandem.errors import FailureReason
from tandem.keys import lapse_keys
from tests.support.deadlines import SERVING_EVERY, wait_redis_ms
from tests.support.leases import Handled, liveness_of, serving, until_gone
from tests.support.logs import LogLines
from tests.support.proxy import TcpProxy
from tests.support.serving import CLAIM_FOR, LASTS, LapseEntry
from tests.support.store_failures import StoreFailure
from tests.support.waiting import until, within


async def _process_line(process: asyncio.subprocess.Process) -> str:
    assert process.stdout is not None
    return (await within(process.stdout.readline())).decode().strip()


async def _start_process(*arguments: str) -> asyncio.subprocess.Process:
    return await asyncio.create_subprocess_exec(
        sys.executable,
        "-m",
        "tests.support.lease_process",
        *arguments,
        stdout=asyncio.subprocess.PIPE,
    )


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
        assert await _process_line(holder) == "RENEWED"
        holder.send_signal(signal.SIGKILL)
        assert await liveness_of(leases, "pod-a") is Liveness.ALIVE

        claimer = await _start_process("serve", redis_url, key_prefix, "300")
        assert await _process_line(claimer) == "HANDLING pod-a"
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
                if process.returncode is None:
                    process.kill()
                await process.wait()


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
    ("denied_from_start", "denied_while_handling", "lapse_count"),
    [("evalsha", None, 0), ("hset", None, 0), ("flushall", "zrem", 1)],
    ids=["at the sweep", "at the first claim", "after the first claim"],
)
async def test_a_refusal_writes_one_failed_line_with_its_reason_and_serve_lapses_goes_on(
    denied_from_start: str,
    denied_while_handling: str | None,
    lapse_count: int,
    url_denying: Callable[[str], Awaitable[str]],
    redis_url: str,
    observer: Redis,
    make_client: Callable[..., Redis],
    new_leases: Callable[..., Leases],
    lapse_entry: LapseEntry,
    proxy: TcpProxy,
    key_prefix: str,
    log_lines: LogLines,
):
    """Spec: LOG-11, LOG-26, LEASE-20."""
    client = make_client(await url_denying(denied_from_start))
    refusal = StoreFailure(FailureReason.REFUSED, client, proxy, observer, key_prefix)
    leases = lapse_entry.plain(client)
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
        await refusal.until_failed(2)
        assert not task.done()

    assert (failure["level"], failure["outcome"], failure["reason"]) == (
        "warning",
        Outcome.FAILED,
        "refused",
    )
    assert (failure["lapse_count"], failure["failed_count"]) == (lapse_count, 0)


async def test_serve_lapses_takes_no_claimer_argument(
    redis_url: str, make_client: Callable[..., Redis], new_leases: Callable[..., Leases]
):
    leases = new_leases(make_client(redis_url))

    with pytest.raises(TypeError):
        leases.serve_lapses(Handled(), every=SERVING_EVERY, claimer="pod-1")  # pyright: ignore[reportCallIssue]
