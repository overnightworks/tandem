"""What `Leases.kept` and `Locks.held` share through `repeat_until_stopped`, proved over both."""

from collections.abc import Callable
from contextlib import AsyncExitStack

import pytest
from logline import Outcome, current_traceparent, unit_trace
from logline.testing import LogLine, LogStream
from redis.asyncio import Redis

from tandem import Leases, Locks, StoreError
from tests.support.keeping import HeldEntry, KeepingEntry, KeptEntry
from tests.support.log_fields import field
from tests.support.store_failures import StoreFailure
from tests.support.waiting import within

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
    """Spec: LOG-8, LOG-33."""
    first_block = AsyncExitStack()
    await first_block.enter_async_context(entry.keeping(store_failure.client))
    await store_failure.begin()
    await within(log_lines.await_for(entry.event, logger=entry.logger))
    with pytest.raises(StoreError):  # the exit cannot reach the failing store
        await first_block.aclose()
    await store_failure.end()

    async with entry.keeping(store_failure.client):
        await store_failure.begin()
        await store_failure.until_failed(2)
        await store_failure.end()
        await within(log_lines.await_for(entry.event, logger=entry.logger, count=3))

    lines = log_lines.events(entry.event, logger=entry.logger)
    assert [line["level"] for line in lines] == ["warning", "warning", "info"]
    await store_failure.assert_counted_by(field(lines[-1], "failed_run_count", int))
