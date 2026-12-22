"""What `Leases.kept` and `Locks.held` share, the repeated attempt and the failed exit, proved over
both."""

import asyncio
from collections.abc import Callable
from contextlib import AsyncExitStack

import pytest
from logline import Outcome, current_traceparent, unit_trace
from logline.testing import LogLine, LogStream
from redis.asyncio import Redis

from tandem import Leases, Locks, StoreError
from tests.support.keeping import LONG_EVERY, LONG_LASTS, HeldEntry, KeepingEntry, KeptEntry
from tests.support.log_fields import field
from tests.support.store_failures import SecretSource, SecretSourceDown, StoreFailure
from tests.support.waiting import until, within

pytestmark = pytest.mark.integration


@pytest.fixture(params=["kept", "held"])
def entry(
    request: pytest.FixtureRequest,
    key_prefix: str,
    observer: Redis,
    new_leases: Callable[..., Leases],
    new_locks: Callable[..., Locks],
    redis_url: str,
    make_client: Callable[..., Redis],
) -> KeepingEntry:
    """`Leases.kept` or `Locks.held`, with a reader of its own."""
    reader = make_client(redis_url)
    if request.param == "kept":
        return KeptEntry(key_prefix, observer, new_leases, reader)
    return HeldEntry(key_prefix, observer, new_locks, reader)


async def _failed_and_recovered(
    entry: KeepingEntry, store_failure: StoreFailure, log_lines: LogStream
) -> list[LogLine]:
    """The store fails two attempts and ends; the block runs on until both lines are written."""
    await store_failure.begin()
    await store_failure.until_failed(2)
    await store_failure.end()
    return await within(log_lines.await_for(entry.event, logger=entry.logger, count=2))


async def test_a_run_of_failed_attempts_writes_its_first_failure_and_its_recovery_only(
    entry: KeepingEntry, store_failure: StoreFailure, log_lines: LogStream
):
    """Spec: LEASE-14, LOCK-15, LOG-8, LOG-33, LOG-19."""
    async with entry.keeping(store_failure.client):
        (failure, recovery) = await _failed_and_recovered(entry, store_failure, log_lines)
        await entry.until_extended_twice()
        assert await entry.alive()

    assert log_lines.events(entry.event, logger=entry.logger) == [failure, recovery]
    assert (failure["level"], failure["outcome"], failure["reason"]) == (
        "warning",
        Outcome.FAILED,
        store_failure.reason,
    )
    assert "exception" not in failure
    assert (recovery["level"], recovery["outcome"]) == ("info", Outcome.OK)
    assert field(recovery, "failed_run_count", int) >= 2
    await store_failure.assert_counted_by(field(recovery, "failed_run_count", int))
    for line in (failure, recovery):
        assert entry.identity.items() <= line.items()
        assert field(line, "duration_ms", float) >= 0
    for secret in entry.secrets():
        log_lines.assert_no_secret(secret, logger_prefix="tandem.")


async def test_the_lines_of_a_run_of_failed_attempts_are_written_in_the_trace_that_entered_it(
    entry: KeepingEntry, store_failure: StoreFailure, log_lines: LogStream
):
    """Spec: LOG-8, LOG-33."""
    with unit_trace(None):
        traceparent = current_traceparent()
        assert traceparent is not None
        async with entry.keeping(store_failure.client):
            await _failed_and_recovered(entry, store_failure, log_lines)

    lines = log_lines.events(entry.event, logger=entry.logger)
    assert [line["trace_id"] for line in lines] == [traceparent.split("-")[1]] * 2


async def test_a_run_of_failed_attempts_counts_per_block_after_a_block_that_ended_inside_one(
    entry: KeepingEntry, store_failure: StoreFailure, log_lines: LogStream
):
    """Spec: LEASE-27, LOCK-24, LOG-8, LOG-33."""
    first_block = AsyncExitStack()
    await first_block.enter_async_context(entry.keeping(store_failure.client))
    await store_failure.begin()
    await within(log_lines.await_for(entry.event, logger=entry.logger))
    await first_block.aclose()  # the exit cannot reach the failing store
    await store_failure.end()

    async def lapsed() -> bool:
        return not await entry.alive()

    await until(lapsed)  # the hold the exit could not end runs out by itself

    async with entry.keeping(store_failure.client):
        await store_failure.begin()
        await store_failure.until_failed(2)
        await store_failure.end()
        await within(log_lines.await_for(entry.event, logger=entry.logger, count=3))

    lines = log_lines.events(entry.event, logger=entry.logger)
    assert [line["level"] for line in lines] == ["warning", "warning", "info"]
    await store_failure.assert_counted_by(field(lines[-1], "failed_run_count", int))


def _assert_one_failed_exit_line(
    entry: KeepingEntry, store_failure: StoreFailure, log_lines: LogStream
) -> None:
    errors = [line for line in log_lines.of_logger(entry.logger) if line["level"] == "error"]
    (line,) = log_lines.events(entry.exit_event, logger=entry.logger)
    assert errors == [line]
    assert (line["outcome"], line["error_type"], line["reason"]) == (
        Outcome.FAILED,
        StoreError.__name__,
        store_failure.reason,
    )
    assert entry.identity.items() <= line.items()
    assert not log_lines.events(entry.exit_failed_event, logger=entry.logger)


@pytest.mark.parametrize(
    "own_error",
    [None, ValueError("its own"), StoreError("its own")],
    ids=["returns", "raises-its-own-exception", "raises-its-own-store-error"],
)
async def test_a_failed_exit_raises_nothing_and_leaves_the_block_to_end_as_it_ended(
    own_error: Exception | None,
    entry: KeepingEntry,
    store_failure: StoreFailure,
    log_lines: LogStream,
):
    """Spec: LEASE-15, LEASE-27, LOCK-17, LOCK-24, LOG-5, LOG-39, LOG-40, LOG-41."""

    async def block() -> None:
        async with entry.keeping(store_failure.client):
            await store_failure.begin()
            if own_error is not None:
                raise own_error

    if own_error is None:
        await block()
    else:
        with pytest.raises(type(own_error)) as raised:
            await block()
        assert raised.value is own_error

    _assert_one_failed_exit_line(entry, store_failure, log_lines)


@pytest.mark.parametrize("timed_out", [False, True], ids=["cancelled", "timed-out"])
async def test_a_failed_exit_keeps_the_cancellation_that_ended_the_block(
    timed_out: bool,
    entry: KeepingEntry,
    store_failure: StoreFailure,
    log_lines: LogStream,
):
    """Spec: LEASE-27, LOCK-24, LOG-39, LOG-40, LOG-41."""
    inside = asyncio.Event()

    async def block() -> None:
        async with asyncio.timeout(None) as deadline:
            async with entry.keeping(store_failure.client):
                await store_failure.begin()
                if timed_out:
                    deadline.reschedule(asyncio.get_running_loop().time())
                inside.set()
                await asyncio.Event().wait()

    task = asyncio.create_task(block())
    await within(inside.wait())
    if not timed_out:
        task.cancel()
    (ending,) = await asyncio.gather(task, return_exceptions=True)

    assert isinstance(ending, TimeoutError if timed_out else asyncio.CancelledError)
    assert task.cancelled() is not timed_out
    _assert_one_failed_exit_line(entry, store_failure, log_lines)


async def test_an_attempt_in_flight_at_the_exit_fails_and_then_the_exit_with_a_line_of_each(
    entry: KeepingEntry, proxied_store_failure: StoreFailure, log_lines: LogStream
):
    """Spec: LEASE-15, LOCK-17, LOG-8, LOG-33, LOG-40."""
    proxy = proxied_store_failure.proxy
    block_ended = asyncio.Event()

    async def block() -> None:
        async with entry.keeping(proxied_store_failure.client):
            proxy.stall()
            await proxy.requests_stalled()  # a renewal or an extension is in flight
            block_ended.set()

    task = asyncio.create_task(block())
    await within(block_ended.wait())
    await proxied_store_failure.begin_at_the_stall()
    await task

    (warning,) = log_lines.events(entry.event, logger=entry.logger)
    assert warning["level"] == "warning"
    _assert_one_failed_exit_line(entry, proxied_store_failure, log_lines)


@pytest.mark.parametrize("cancelled", [False, True], ids=["uncancelled", "cancelled"])
async def test_an_exit_call_that_fails_with_no_store_error_is_not_held_back(
    cancelled: bool,
    entry: KeepingEntry,
    redis_url: str,
    make_client: Callable[..., Redis],
    log_lines: LogStream,
):
    """Spec: LEASE-27, LOCK-24, LOG-9, LOG-35."""
    secrets = SecretSource()
    client = make_client(redis_url, credential_provider=secrets)
    entry.lasts, entry.every = LONG_LASTS, LONG_EVERY  # no renewal or extension meets the failure

    async def block() -> None:
        async with entry.keeping(client):
            await client.connection_pool.disconnect()
            secrets.down = True
            if cancelled:
                task = asyncio.current_task()
                assert task is not None
                task.cancel()  # lands at the exit's first await

    (ending,) = await asyncio.gather(block(), return_exceptions=True)

    assert isinstance(ending, asyncio.CancelledError if cancelled else SecretSourceDown)
    event = entry.exit_failed_event if cancelled else entry.exit_event
    (line,) = [line for line in log_lines.of_logger(entry.logger) if line["level"] == "error"]
    assert log_lines.events(event, logger=entry.logger) == [line]
    assert line["error_type"] == SecretSourceDown.__name__
    assert "reason" not in line
