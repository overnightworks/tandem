"""`finished_despite_cancellation`, the shielded exit of `kept` and `held`, over plain tasks."""

import asyncio

import pytest

from tandem.keeping import finished_despite_cancellation
from tests.support.waiting import within

pytestmark = pytest.mark.integration


class _Cleanup:
    """A cleanup task that waits at a gate, then ends as its scenario says."""

    def __init__(self, failure: Exception | None = None) -> None:
        self.gate = asyncio.Event()
        self.failures: list[BaseException] = []
        self._failure = failure
        self.task = asyncio.create_task(self._run())

    async def _run(self) -> None:
        await self.gate.wait()
        if self._failure is not None:
            raise self._failure

    def exit(self) -> asyncio.Task[None]:
        """An exit that waits for the cleanup and records what it reports as failed."""
        return asyncio.create_task(finished_despite_cancellation(self.task, self.failures.append))


async def _cancelled_while_waiting(exit_: asyncio.Task[None], times: int) -> None:
    await asyncio.sleep(0)  # the exit starts and waits for the cleanup
    for _ in range(times):
        exit_.cancel()
        await asyncio.sleep(0)  # the exit takes the cancellation and waits again


async def test_an_uncancelled_exit_returns_when_its_cleanup_ends():
    cleanup = _Cleanup()
    exit_ = cleanup.exit()

    cleanup.gate.set()
    await within(exit_)

    assert cleanup.failures == []


async def test_an_uncancelled_exit_raises_the_failure_of_its_cleanup_without_reporting_it():
    failure = RuntimeError("the cleanup fails")
    cleanup = _Cleanup(failure)
    exit_ = cleanup.exit()

    cleanup.gate.set()

    with pytest.raises(RuntimeError) as raised:
        await within(exit_)
    assert raised.value is failure
    assert cleanup.failures == []


async def test_repeated_cancellations_let_the_cleanup_finish_and_the_cancellation_propagates():
    cleanup = _Cleanup()
    exit_ = cleanup.exit()

    await _cancelled_while_waiting(exit_, times=3)
    assert not exit_.done()
    assert not cleanup.task.done()
    cleanup.gate.set()
    await asyncio.gather(exit_, return_exceptions=True)

    assert exit_.cancelled()
    assert cleanup.task.done()
    assert cleanup.failures == []


async def test_a_cleanup_failing_after_a_cancellation_is_reported_once_and_the_cancellation_stays():
    failure = RuntimeError("the cleanup fails")
    cleanup = _Cleanup(failure)
    exit_ = cleanup.exit()

    await _cancelled_while_waiting(exit_, times=2)
    cleanup.gate.set()
    await asyncio.gather(exit_, return_exceptions=True)

    assert exit_.cancelled()
    assert cleanup.failures == [failure]


async def test_a_cleanup_that_is_cancelled_itself_is_no_failure_to_report():
    cleanup = _Cleanup()
    exit_ = cleanup.exit()

    await _cancelled_while_waiting(exit_, times=1)
    cleanup.task.cancel()
    await asyncio.gather(exit_, return_exceptions=True)

    assert exit_.cancelled()
    assert cleanup.task.cancelled()
    assert cleanup.failures == []
