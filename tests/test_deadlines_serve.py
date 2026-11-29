import logging
from collections.abc import Callable
from datetime import timedelta

import pytest
from logline import Outcome, StepTimer
from redis.asyncio import Redis

from tandem import Deadlines, Due, StoreError
from tests.support.backoffs import Backoffs
from tests.support.deadlines import (
    Handler,
    assert_waits_for,
    ended,
    redis_ms,
    serving,
    state_of,
    store_error_behind_a_host_error,
    until_redis_ms,
)
from tests.support.logs import LogLines
from tests.support.serving import CLAIM_FOR, DueEntry
from tests.support.waiting import until

LOGGER = DueEntry.logger
_HOST_LOGGER = "host.handler"


async def test_a_due_key_reaches_the_handler_and_done_follows(
    redis_url: str, make_client: Callable[..., Redis], new_deadlines: Callable[..., Deadlines]
):
    """Spec: DEADLINE-21, DEADLINE-23."""
    client = make_client(redis_url)
    deadlines = new_deadlines(client, claim_for=CLAIM_FOR)
    await deadlines.set("room-1", timedelta(0))
    handler = Handler[Due]()

    async def finished() -> bool:
        return await state_of(client, deadlines, "room-1") is None

    async with serving(deadlines, handler):
        (due,) = await handler.received()
        await until(finished)

    assert due.key == "room-1"
    assert handler.items == [due]


async def test_a_handler_that_recurs_and_raises_is_not_retried_before_its_next_due(
    redis_url: str,
    make_client: Callable[..., Redis],
    new_deadlines: Callable[..., Deadlines],
    log_lines: LogLines,
):
    """Spec: DEADLINE-23."""
    client = make_client(redis_url)
    deadlines = new_deadlines(client, claim_for=CLAIM_FOR)
    await deadlines.set("room-1", timedelta(0))
    calls: list[Due] = []

    async def recurs_then_fails(due: Due) -> None:
        calls.append(due)
        await deadlines.recur(due, timedelta(seconds=30))
        raise RuntimeError("the handler fails")

    async with serving(deadlines, recurs_then_fails):
        await log_lines.await_of("deadline_handling.ended", LOGGER)
        await until_redis_ms(client, await redis_ms(client) + 2 * 300)

    assert len(calls) == 1
    state = await state_of(client, deadlines, "room-1")
    assert state is not None
    assert state[0] == "waiting"


async def test_a_handler_that_raises_without_ending_its_claim_gets_its_key_back_after_claim_for(
    redis_url: str, make_client: Callable[..., Redis], new_deadlines: Callable[..., Deadlines]
):
    """Spec: DEADLINE-23."""
    deadlines = new_deadlines(make_client(redis_url), claim_for=CLAIM_FOR)
    await deadlines.set("room-1", timedelta(0))
    attempts: list[Due] = []

    async def fails_once(due: Due) -> None:
        attempts.append(due)
        if len(attempts) == 1:
            raise RuntimeError("the handler fails")

    async def twice() -> bool:
        return len(attempts) >= 2

    async with serving(deadlines, fails_once):
        await until(twice)

    first, second = attempts[:2]
    assert first.key == second.key
    assert first.claim != second.claim


async def test_a_handler_that_recurs_and_returns_leaves_its_key_due_at_the_new_time(
    redis_url: str,
    make_client: Callable[..., Redis],
    new_deadlines: Callable[..., Deadlines],
    log_lines: LogLines,
):
    """Spec: DEADLINE-23."""
    client = make_client(redis_url)
    deadlines = new_deadlines(client, claim_for=CLAIM_FOR)
    await deadlines.set("room-1", timedelta(0))
    next_due = timedelta(seconds=30)

    async def recurs(due: Due) -> None:
        await deadlines.recur(due, next_due)

    before_ms = await redis_ms(client)
    async with serving(deadlines, recurs):
        # The round ends after the batch's `done`, which found the claim already ended.
        await log_lines.await_of("deadline_round.ended", LOGGER)
    after_ms = await redis_ms(client)

    assert_waits_for(
        await state_of(client, deadlines, "room-1"),
        next_due,
        before_ms=before_ms,
        after_ms=after_ms,
    )


@pytest.mark.parametrize(
    ("failure", "reason"),
    [
        (lambda: StoreError("reconcile lost Redis", outage=True), "outage"),
        (store_error_behind_a_host_error, "refused"),
    ],
    ids=["an outage raised directly", "a refusal chained in a host error"],
)
async def test_a_store_error_from_reconcile_counts_into_the_streak_and_is_ridden_out(
    failure: Callable[[], Exception],
    reason: str,
    redis_url: str,
    make_client: Callable[..., Redis],
    due_entry: DueEntry,
    backoffs: Backoffs,
    log_lines: LogLines,
):
    """Spec: DEADLINE-27, DEADLINE-25, LOG-29."""
    deadlines = due_entry.recording(make_client(redis_url), backoffs)
    attempts = 0

    async def reconcile() -> None:
        nonlocal attempts
        attempts += 1
        if attempts <= 2:
            raise failure()

    async with serving(deadlines, Handler[Due](), reconcile=reconcile) as task:
        first, recovery = await log_lines.await_of("deadline_round.ended", LOGGER, count=2)
        assert not task.done()

    assert (first["level"], first["outcome"], first["reason"]) == (
        "warning",
        Outcome.FAILED,
        reason,
    )
    assert recovery["failed_run_count"] == 2


async def test_a_reconcile_failure_that_is_no_store_error_ends_the_loop_without_a_line(
    redis_url: str,
    make_client: Callable[..., Redis],
    new_deadlines: Callable[..., Deadlines],
    log_lines: LogLines,
):
    """Spec: DEADLINE-27, LOG-20."""
    deadlines = new_deadlines(make_client(redis_url), claim_for=CLAIM_FOR)

    async def reconcile() -> None:
        raise RuntimeError("the host's database is down")

    async with serving(deadlines, Handler[Due](), reconcile=reconcile) as task:
        failure = await ended(task)

    assert isinstance(failure, RuntimeError)
    assert not log_lines.of_logger(LOGGER)


async def test_reconcile_runs_in_every_round(
    redis_url: str, make_client: Callable[..., Redis], new_deadlines: Callable[..., Deadlines]
):
    """Spec: DEADLINE-27."""
    deadlines = new_deadlines(make_client(redis_url), claim_for=CLAIM_FOR)
    handler = Handler[Due]()

    async def arm_the_key() -> None:
        await deadlines.arm("room-1", timedelta(0))

    async with serving(deadlines, handler, reconcile=arm_the_key):
        received = await handler.received(2)

    assert [due.key for due in received] == ["room-1", "room-1"]


async def test_a_due_key_is_not_claimed_in_a_round_whose_reconcile_failed(
    redis_url: str,
    make_client: Callable[..., Redis],
    due_entry: DueEntry,
    backoffs: Backoffs,
):
    """Spec: DEADLINE-27."""
    client = make_client(redis_url)
    deadlines = due_entry.recording(client, backoffs)
    await deadlines.set("room-1", timedelta(0))
    handler = Handler[Due]()

    async def reconcile() -> None:
        raise StoreError("reconcile lost Redis", outage=True)

    async with serving(deadlines, handler, reconcile=reconcile):
        await backoffs.reached(2)
        state = await state_of(client, deadlines, "room-1")

    assert handler.items == []
    assert state is not None
    assert state[0] == "waiting"


async def test_reconcile_runs_inside_the_trace_of_the_round_that_claims_after_it(
    redis_url: str,
    make_client: Callable[..., Redis],
    new_deadlines: Callable[..., Deadlines],
    log_lines: LogLines,
):
    """Spec: DEADLINE-27."""
    deadlines = new_deadlines(make_client(redis_url), claim_for=CLAIM_FOR)
    handler = Handler[Due]()

    async def arm_the_key() -> None:
        async with StepTimer("host_reconcile.ended", logging.getLogger(_HOST_LOGGER)):
            await deadlines.arm("room-1", timedelta(0))

    async with serving(deadlines, handler, reconcile=arm_the_key):
        (first_round, *_) = await log_lines.await_of("deadline_round.ended", LOGGER)

    (first_reconcile, *_) = log_lines.of("host_reconcile.ended", _HOST_LOGGER)
    assert first_reconcile["trace_id"] is not None
    assert first_reconcile["trace_id"] == first_round["trace_id"]


@pytest.mark.parametrize("every", [timedelta(0), timedelta(seconds=-1), 0.05])
async def test_every_that_is_not_a_positive_timedelta_is_refused(
    every: timedelta | float,
    redis_url: str,
    make_client: Callable[..., Redis],
    new_deadlines: Callable[..., Deadlines],
):
    """Spec: DEADLINE-26."""
    deadlines = new_deadlines(make_client(redis_url))
    handler = Handler[Due]()

    with pytest.raises(ValueError, match="every"):
        await deadlines.serve_due(handler, every=every)  # pyright: ignore[reportArgumentType]


async def test_cancelling_the_loop_cancels_the_handler_and_the_claim_runs_out_for_another_worker(
    redis_url: str,
    make_client: Callable[..., Redis],
    new_deadlines: Callable[..., Deadlines],
    log_lines: LogLines,
):
    """Spec: DEADLINE-28."""
    client = make_client(redis_url)
    first = new_deadlines(client, claim_for=CLAIM_FOR)
    second = new_deadlines(make_client(redis_url), claim_for=CLAIM_FOR)
    await first.set("room-1", timedelta(0))
    held, other = Handler[Due](hold=True), Handler[Due]()

    async with serving(first, held) as task:
        (due,) = await held.received()
        task.cancel()
        (handling,) = await log_lines.await_of("deadline_handling.ended", LOGGER)
    state = await state_of(client, first, "room-1")
    async with serving(second, other):
        (again,) = await other.received()

    assert handling["outcome"] == Outcome.CANCELLED
    assert state is not None
    assert state[0] == "claimed"
    assert again.key == due.key
    assert again.claim != due.claim


async def test_a_transition_the_handler_made_stands_when_the_loop_is_cancelled(
    redis_url: str,
    make_client: Callable[..., Redis],
    new_deadlines: Callable[..., Deadlines],
    log_lines: LogLines,
):
    """Spec: DEADLINE-28."""
    client = make_client(redis_url)
    first = new_deadlines(client, claim_for=CLAIM_FOR)
    second = new_deadlines(make_client(redis_url), claim_for=CLAIM_FOR)
    await first.set("room-1", timedelta(0))
    held, other = Handler[Due](hold=True), Handler[Due]()

    async def recurs_then_holds(due: Due) -> None:
        await first.recur(due, timedelta(seconds=30))
        await held(due)

    async with serving(first, recurs_then_holds) as task:
        await held.received()
        task.cancel()
        await log_lines.await_of("deadline_handling.ended", LOGGER)
    async with serving(second, other):
        await until_redis_ms(client, await redis_ms(client) + 2 * 300)

    state = await state_of(client, first, "room-1")
    assert other.items == []
    assert state is not None
    assert state[0] == "waiting"


async def test_an_extension_that_fails_with_no_store_error_ends_the_loop_and_the_handler(
    redis_url: str,
    make_client: Callable[..., Redis],
    new_deadlines: Callable[..., Deadlines],
    monkeypatch: pytest.MonkeyPatch,
):
    """Spec: DEADLINE-22."""
    deadlines = new_deadlines(make_client(redis_url), claim_for=CLAIM_FOR)
    await deadlines.set("room-1", timedelta(0))

    async def extension_that_breaks(due: Due) -> bool:
        raise RuntimeError("the extension has a bug")

    monkeypatch.setattr(deadlines, "extend", extension_that_breaks)
    held = Handler[Due](hold=True)

    async with serving(deadlines, held) as task:
        await held.received()
        failure = await ended(task)

    assert isinstance(failure, RuntimeError)
