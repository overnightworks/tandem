import asyncio
import signal
import sys
from collections.abc import Awaitable, Callable
from datetime import timedelta

import pytest
from logline import Outcome
from redis.asyncio import Redis

from tandem import Leases, Liveness
from tandem.errors import BACKOFF_FIRST_SECONDS
from tandem.keys import lapse_keys
from tests.support.backoffs import Backoffs
from tests.support.deadlines import (
    SERVING_EVERY,
    redis_ms,
    until_redis_ms,
)
from tests.support.leases import Handled, liveness_of, serving, until_gone
from tests.support.logs import LogLines
from tests.support.proxy import TcpProxy
from tests.support.serving import CLAIM_FOR, LASTS, LapseEntry
from tests.support.waiting import elapsed, until, within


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
            await until_redis_ms(client, await redis_ms(client) + 1000)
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
    backoffs: Backoffs,
):
    """Spec: LEASE-18, LEASE-20."""
    serving_leases = lapse_entry.recording(proxied_client, backoffs)
    renewer = new_leases(make_client(redis_url), lasts=LASTS, claim_for=CLAIM_FOR)
    attempts: list[str] = []

    async def failing_once(lapse: object) -> None:
        attempts.append("attempt")
        if len(attempts) == 1:
            raise RuntimeError("the handler fails")

    task = asyncio.create_task(serving_leases.serve_lapses(failing_once, every=SERVING_EVERY))
    try:
        proxy.cut()
        await backoffs.reached(2)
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
    assert backoffs.delays[0] == BACKOFF_FIRST_SECONDS
    assert backoffs.delays[1] > backoffs.delays[0]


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
            await until_redis_ms(client, await redis_ms(client) + 3 * 300)
            assert other.items == []
            running.release()
            await running.received(3)
            await until_redis_ms(client, await redis_ms(client) + 3 * 300)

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
        await until_redis_ms(client, await redis_ms(client) + 300)
        running.release()
        await until_redis_ms(client, await redis_ms(client) + 300)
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
        await until_redis_ms(client, await redis_ms(client) + 300)
        proxy.restore()
        running.release()
        await until_redis_ms(client, await redis_ms(client) + 300)
        assert not task.done()


_LOGGER = LapseEntry.logger
_HOST_LOGGER = "host.handler"


@pytest.mark.parametrize(
    ("earlier_failure", "failed_lapse_counts"),
    [(False, [1]), (True, [0])],
    ids=["first failure of the run", "later failure of the run"],
)
async def test_a_round_held_through_an_outage_writes_its_failed_line_only_as_the_first_of_the_run(
    earlier_failure: bool,
    failed_lapse_counts: list[int],
    proxy: TcpProxy,
    proxied_client: Redis,
    lapse_entry: LapseEntry,
    redis_url: str,
    make_client: Callable[..., Redis],
    new_leases: Callable[..., Leases],
    backoffs: Backoffs,
    log_lines: LogLines,
):
    """Spec: LOG-11, LOG-26."""
    renewer = new_leases(make_client(redis_url), lasts=LASTS, claim_for=CLAIM_FOR)
    running = Handled(hold=True)
    if earlier_failure:
        proxy.cut()

    async with serving(lapse_entry.recording(proxied_client, backoffs), running):
        if earlier_failure:
            await backoffs.reached(1)
        await renewer.renew("pod-a")
        if earlier_failure:
            await until_gone(renewer, "pod-a")
            proxy.restore()
        await running.received()
        proxy.cut()
        recorded = len(backoffs.delays)
        running.release()
        await backoffs.reached(recorded + 1)

    failed = [
        line
        for line in log_lines.of("lapse_round.ended", _LOGGER)
        if line["outcome"] == Outcome.FAILED
    ]
    assert [line["lapse_count"] for line in failed] == failed_lapse_counts
    assert {(line["level"], line["reason"]) for line in failed} == {("warning", "outage")}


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
    backoffs: Backoffs,
    key_prefix: str,
    log_lines: LogLines,
):
    """Spec: LOG-11, LOG-26, LEASE-20."""
    leases = lapse_entry.recording(make_client(await url_denying(denied_from_start)), backoffs)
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
        await backoffs.reached(1)
        assert not task.done()

    assert (failure["level"], failure["outcome"], failure["reason"]) == (
        "warning",
        Outcome.FAILED,
        "refused",
    )
    assert (failure["lapse_count"], failure["failed_count"]) == (lapse_count, 0)


async def test_a_round_cancelled_before_it_claimed_a_lapse_writes_no_line(
    proxy: TcpProxy,
    proxied_client: Redis,
    lapse_entry: LapseEntry,
    backoffs: Backoffs,
    log_lines: LogLines,
):
    """Spec: LOG-11, LOG-26."""
    proxy.hold()

    async with serving(lapse_entry.recording(proxied_client, backoffs), Handled()):
        await elapsed(3 * SERVING_EVERY.total_seconds())

    assert not log_lines.of_logger(_LOGGER)


async def test_serve_lapses_takes_no_claimer_argument(
    redis_url: str, make_client: Callable[..., Redis], new_leases: Callable[..., Leases]
):
    leases = new_leases(make_client(redis_url))

    with pytest.raises(TypeError):
        leases.serve_lapses(Handled(), every=SERVING_EVERY, claimer="pod-1")  # pyright: ignore[reportCallIssue]


async def test_a_lapse_that_reaches_two_handlers_writes_a_line_for_each(
    redis_url: str,
    make_client: Callable[..., Redis],
    observer: Redis,
    new_leases: Callable[..., Leases],
    key_prefix: str,
    log_lines: LogLines,
):
    """Spec: LOG-23."""
    first = new_leases(make_client(redis_url), lasts=LASTS, claim_for=CLAIM_FOR)
    second = new_leases(make_client(redis_url), lasts=LASTS, claim_for=CLAIM_FOR)
    await first.renew("pod-a")
    running, replay = Handled(hold=True), Handled(hold=True)

    async with serving(first, running):
        await running.received()
        await observer.delete(lapse_keys(key_prefix, "owner").claim)
        async with serving(second, replay):
            await replay.received()
            running.release()
            replay.release()
            lines = await log_lines.await_of("lapse_handling.ended", _LOGGER, count=2)

    assert [line["holder_id"] for line in lines[:2]] == ["pod-a", "pod-a"]
