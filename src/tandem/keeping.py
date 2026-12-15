"""Keeping: what every structure that keeps something alive in the background shares.

`Leases.kept` and `Locks.held` repeat an attempt until they are stopped (`repeat_until_stopped`)
and write its failures through logline's `FailedRuns`; the deadline serving loop uses it too.
They leave through a shielded exit that outlives a cancelled caller
(`finished_despite_cancellation`) and say whether the thing kept is alive (`Liveness`).
Every line stays on its caller's logger: this module writes none.
"""

import asyncio
import contextlib
from collections.abc import Awaitable, Callable
from enum import StrEnum

from logline import FailedRuns, StepTimer

from tandem.errors import StoreError, failure_reason


def loop_time() -> float:
    """The running loop's clock, the one reading every hold's run-out rule starts from."""
    return asyncio.get_running_loop().time()


class Liveness(StrEnum):
    ALIVE = "alive"
    GONE = "gone"
    UNKNOWN = (
        "unknown"  # no lease, and Redis may have lost it: `lasts` have not passed since the epoch
    )


async def finished_despite_cancellation(
    cleanup: asyncio.Task[object], on_failed: Callable[[BaseException], None]
) -> None:
    """Wait for `cleanup` however often the caller is cancelled, then propagate the cancellation.

    A shield alone raises in the cancelled caller at once, lets `cleanup` outlive it and logs a
    later failure of `cleanup` itself. A failure of `cleanup` after a cancellation goes once to
    `on_failed`, which writes the caller's own line, and never replaces the cancellation; a
    cancelled `cleanup` is no failure.
    """
    try:
        await asyncio.wait((cleanup,))
    except asyncio.CancelledError:
        while not cleanup.done():
            with contextlib.suppress(asyncio.CancelledError):
                await asyncio.wait((cleanup,))
        failure = None if cleanup.cancelled() else cleanup.exception()
        if failure is not None:
            on_failed(failure)
        raise
    cleanup.result()


async def paused_until_stopped(stopping: asyncio.Event, seconds: float) -> bool:
    """Wait `seconds` or until `stopping` is set; True when it is set."""
    with contextlib.suppress(TimeoutError):
        await asyncio.wait_for(stopping.wait(), seconds)
    return stopping.is_set()


async def repeat_until_stopped(
    stopping: asyncio.Event,
    every_seconds: float,
    attempt: Callable[[], Awaitable[bool]],
    new_timer: Callable[[], StepTimer],
) -> None:
    """Run `attempt` every `every_seconds` until `stopping` is set or an attempt returns False.

    A `StoreError` from an attempt, an outage or a refusal, is retried after the pause. `new_timer`
    makes the timer of one attempt; its line is written only for the first failure of a run and
    for the recovery after it.
    """
    failed_runs = FailedRuns()
    while not await paused_until_stopped(stopping, every_seconds):
        timer = new_timer()
        try:
            carry_on = await attempt()
        except StoreError as error:
            if failed_runs.fail(timer, failure_reason(error)):
                timer.end()
            continue
        if failed_runs.recover(timer):
            timer.end()
        if not carry_on:
            return
