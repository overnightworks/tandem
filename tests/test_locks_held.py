import asyncio
import contextlib
from collections.abc import Awaitable, Callable
from contextlib import AsyncExitStack
from datetime import timedelta
from typing import Any

import pytest
from logline import Outcome, current_traceparent, unit_trace
from redis.asyncio import Redis

from tandem import Liveness, LockLost, Locks, StoreError
from tests.support.deadlines import redis_ms, until_redis_ms
from tests.support.keeping import EVERY, LASTS, LOCK_NAME, LONG_EVERY, LONG_LASTS, RIDE_OUT_LASTS
from tests.support.locks import FAMILY, expiry_of, wipe
from tests.support.logs import LogLines
from tests.support.proxy import TcpProxy
from tests.support.store_failures import StoreFailure
from tests.support.waiting import BOUND_SECONDS, elapsed, until, within

_LOGGER = "tandem.locks"


async def _never() -> None:
    await within(asyncio.Event().wait())


async def _absorbs_one_cancel_and_returns() -> None:
    with contextlib.suppress(asyncio.CancelledError):
        await _never()


async def _absorbs_one_cancel_and_waits_again() -> None:
    await _absorbs_one_cancel_and_returns()
    await _never()


async def _answers_a_cancel_with_its_own_exception() -> None:
    try:
        await _never()
    except asyncio.CancelledError:
        raise ValueError("its own") from None


async def _waits_inside_a_timeout() -> None:
    async with asyncio.timeout(BOUND_SECONDS):
        await asyncio.Event().wait()


async def _waits_inside_a_task_group() -> None:
    async with asyncio.TaskGroup() as group:
        group.create_task(asyncio.Event().wait())


@pytest.fixture
def pod(
    redis_url: str, make_client: Callable[..., Redis], new_locks: Callable[..., Locks]
) -> Locks:
    return new_locks(make_client(redis_url), lasts=LASTS)


@pytest.fixture
def proxied_pod(proxied_client: Redis, new_locks: Callable[..., Locks]) -> Locks:
    """Locks on a client through the proxy, so a test may stall what it sends and ride it out."""
    return new_locks(proxied_client, lasts=RIDE_OUT_LASTS)


async def _extension_in_flight(proxy: TcpProxy) -> None:
    """Hold the keeper's next extension at the proxy, `every` short enough that it comes soon."""
    proxy.stall()
    await proxy.requests_stalled()


async def _acquired(locks: Locks) -> str:
    generation = await locks.acquire(LOCK_NAME)
    assert generation is not None
    return generation


async def test_held_extends_before_its_block_runs_then_every_every_and_releases_at_exit(
    pod: Locks, observer: Redis, log_lines: LogLines
):
    """Spec: LOCK-12, LOG-36."""
    generation = await _acquired(pod)

    async with pod.held(LOCK_NAME, generation, every=EVERY):
        assert len(log_lines.of("lock_extension.ended", _LOGGER)) == 1
        two_lasts_ms = 2 * LASTS // timedelta(milliseconds=1)
        await until_redis_ms(observer, await redis_ms(observer) + two_lasts_ms)
        assert (await pod.state(LOCK_NAME)).generation == generation

    assert (await pod.state(LOCK_NAME)).liveness is Liveness.GONE
    assert len(log_lines.of("lock_extension.ended", _LOGGER)) == 1
    assert len(log_lines.of("lock_release.ended", _LOGGER)) == 1
    assert not log_lines.of("lock_keeping.ended", _LOGGER)


@pytest.mark.parametrize(
    "every",
    [timedelta(0), timedelta(milliseconds=-1), LASTS, 0.1],
    ids=["zero", "negative", "equal-to-lasts", "not-a-timedelta"],
)
async def test_every_that_is_not_a_positive_timedelta_below_lasts_raises_at_the_call(
    every: Any, pod: Locks
):
    """Spec: LOCK-13."""
    with pytest.raises(ValueError, match="every"):
        pod.held(LOCK_NAME, "any generation", every=every)


@pytest.mark.parametrize("cancel_on_loss", [True, False])
async def test_an_entry_with_a_generation_that_is_not_live_raises_lock_lost_and_releases_nothing(
    cancel_on_loss: bool, pod: Locks
):
    """Spec: LOCK-14."""
    holder = await _acquired(pod)

    entering = pod.held(LOCK_NAME, "not the holder's", every=EVERY, cancel_on_loss=cancel_on_loss)
    body_ran = False

    async def enter() -> None:
        nonlocal body_ran
        async with entering:
            body_ran = True

    with pytest.raises(LockLost):
        await enter()

    assert not body_ran
    assert (await pod.state(LOCK_NAME)).generation == holder


async def test_a_refusal_at_the_entry_raises_store_error_and_the_body_does_not_run(
    url_with_wrong_password: str, make_client: Callable[..., Redis], new_locks: Callable[..., Locks]
):
    """Spec: LOCK-14."""
    entering = new_locks(make_client(url_with_wrong_password), lasts=LASTS).held(
        LOCK_NAME, "any generation", every=EVERY
    )
    body_ran = False

    async def enter() -> None:
        nonlocal body_ran
        async with entering:
            body_ran = True

    with pytest.raises(StoreError):
        await enter()

    assert not body_ran


async def test_a_loss_in_cancel_mode_ends_the_block_with_lock_lost_and_releases_nothing(
    pod: Locks, observer: Redis, key_prefix: str, log_lines: LogLines
):
    """Spec: LOCK-16, LOCK-18, LOCK-19, LOG-34."""
    generation = await _acquired(pod)
    task = asyncio.current_task()
    assert task is not None

    entering = pod.held(LOCK_NAME, generation, every=EVERY)

    async def block_that_loses_its_lock() -> None:
        async with entering:
            await wipe(observer, key_prefix)
            await _never()

    with pytest.raises(LockLost) as lost:
        await block_that_loses_its_lock()

    assert lost.value.__suppress_context__
    assert task.cancelling() == 0
    (line,) = log_lines.of("lock.lost", _LOGGER)
    assert (line["level"], line["lock_family"]) == ("warning", FAMILY)
    assert not log_lines.of("lock_release.ended", _LOGGER)
    log_lines.assert_none_holds(generation)
    log_lines.assert_none_holds(LOCK_NAME)


@pytest.mark.parametrize(
    ("ending", "raised"),
    [
        (_never, LockLost),
        (_absorbs_one_cancel_and_waits_again, LockLost),
        (_waits_inside_a_timeout, LockLost),
        (_waits_inside_a_task_group, LockLost),
        (_absorbs_one_cancel_and_returns, None),
        (_answers_a_cancel_with_its_own_exception, ValueError),
    ],
    ids=[
        "propagates-the-cancel",
        "absorbs-the-first-cancel-and-is-cancelled-again",
        "inner-timeout-neither-turns-it-into-timeout-error-nor-swallows-it",
        "inner-task-group-neither-swallows-it-nor-replaces-it",
        "absorbs-the-cancel-and-returns",
        "answers-the-cancel-with-its-own-exception",
    ],
)
async def test_a_loss_in_cancel_mode_ends_the_block_as_the_block_ends(
    ending: Callable[[], Awaitable[None]],
    raised: type[Exception] | None,
    pod: Locks,
    observer: Redis,
    key_prefix: str,
):
    """Spec: LOCK-18, LOCK-19."""
    generation = await _acquired(pod)
    task = asyncio.current_task()
    assert task is not None

    async def block() -> None:
        async with pod.held(LOCK_NAME, generation, every=EVERY):
            await wipe(observer, key_prefix)
            await ending()

    if raised is None:
        await block()
    else:
        with pytest.raises(raised):
            await block()

    assert task.cancelling() == 0


@pytest.mark.parametrize("cancel_on_loss", [True, False])
async def test_the_hosts_own_cancellation_propagates_and_the_exit_releases_the_lock(
    cancel_on_loss: bool, pod: Locks
):
    """Spec: LOCK-19, LOCK-17."""
    generation = await _acquired(pod)
    inside = asyncio.Event()

    async def block() -> None:
        async with pod.held(LOCK_NAME, generation, every=EVERY, cancel_on_loss=cancel_on_loss):
            inside.set()
            await _never()

    task = asyncio.create_task(block())
    await within(inside.wait())
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)

    assert task.cancelled()
    assert (await pod.state(LOCK_NAME)).liveness is Liveness.GONE


async def test_the_hosts_cancellation_after_the_keepers_stays_a_cancellation_not_a_lock_lost(
    pod: Locks, observer: Redis, key_prefix: str
):
    """Spec: LOCK-19."""
    generation = await _acquired(pod)
    absorbed = asyncio.Event()

    async def block() -> None:
        async with pod.held(LOCK_NAME, generation, every=EVERY):
            await wipe(observer, key_prefix)
            with contextlib.suppress(asyncio.CancelledError):
                await _never()
            absorbed.set()
            await _never()

    task = asyncio.create_task(block())
    await within(absorbed.wait())
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)

    assert task.cancelled()


async def test_a_loss_in_tell_only_mode_is_only_told_and_the_block_exits_in_another_task(
    pod: Locks,
    observer: Redis,
    key_prefix: str,
    log_lines: LogLines,
):
    """Spec: LOCK-16, LOCK-21, LOG-34."""
    generation = await _acquired(pod)
    task = asyncio.current_task()
    assert task is not None
    stack = AsyncExitStack()
    await stack.enter_async_context(
        pod.held(LOCK_NAME, generation, every=EVERY, cancel_on_loss=False)
    )

    await wipe(observer, key_prefix)
    (line,) = await log_lines.await_of("lock.lost", _LOGGER)
    await elapsed(3 * EVERY.total_seconds())
    await asyncio.create_task(stack.aclose())

    assert (line["level"], line["lock_family"]) == ("warning", FAMILY)
    assert task.cancelling() == 0
    assert not log_lines.of("lock_release.ended", _LOGGER)
    assert len(log_lines.of("lock.lost", _LOGGER)) == 1


_NEAR_LASTS = timedelta(milliseconds=550)  # one pause fits before the deadline, a second does not


async def _lost_at_the_run_out(
    locks: Locks, generation: str, every: timedelta, begin_trouble: Callable[[], Awaitable[None]]
) -> float:
    """Hold the lock, begin the trouble inside the block, and return the seconds from the entry
    until `LockLost` ended the block: no extension succeeded after the entry's own."""
    loop = asyncio.get_running_loop()
    entered_at = loop.time()
    with pytest.raises(LockLost):
        async with locks.held(LOCK_NAME, generation, every=every):
            await begin_trouble()
            await _never()
    return loop.time() - entered_at


def _assert_lost_once_and_nothing_released(log_lines: LogLines, generation: str) -> None:
    (line,) = log_lines.of("lock.lost", _LOGGER)
    assert (line["level"], line["lock_family"]) == ("warning", FAMILY)
    assert not log_lines.of("lock_release.ended", _LOGGER)
    assert not log_lines.of("lock_release.failed", _LOGGER)
    log_lines.assert_none_holds(generation)
    log_lines.assert_none_holds(LOCK_NAME)


@pytest.mark.parametrize(
    "every",
    [EVERY, _NEAR_LASTS],
    ids=["many-attempts-before-the-deadline", "pausing-at-the-deadline"],
)
async def test_a_run_of_failed_extensions_longer_than_lasts_loses_the_lock_at_the_deadline(
    every: timedelta,
    store_failure: StoreFailure,
    new_locks: Callable[..., Locks],
    log_lines: LogLines,
):
    """Spec: LOCK-15, LOCK-16, LOG-33, LOG-34, LOG-37."""
    locks = new_locks(store_failure.client, lasts=LASTS)
    generation = await _acquired(locks)

    seconds = await _lost_at_the_run_out(locks, generation, every, store_failure.begin)

    assert seconds >= LASTS.total_seconds()
    assert await store_failure.failures() <= LASTS // every  # no attempt came after the deadline
    failures = log_lines.of("lock_keeping.ended", _LOGGER)
    assert [(line["level"], line["outcome"]) for line in failures] == [
        ("warning", Outcome.FAILED)
    ] * len(failures)
    assert len(failures) == min(1, await store_failure.failures())  # the first failure, no recovery
    _assert_lost_once_and_nothing_released(log_lines, generation)


async def test_a_background_extension_that_worked_moves_the_deadline_to_its_own_start(
    store_failure: StoreFailure,
    new_locks: Callable[..., Locks],
    observer: Redis,
    key_prefix: str,
):
    """Spec: LOCK-15, LOCK-16."""
    locks = new_locks(store_failure.client, lasts=LASTS)
    generation = await _acquired(locks)

    async def fail_after_a_background_extension_worked() -> None:
        entry_expiry = await expiry_of(observer, key_prefix, LOCK_NAME)

        async def moved() -> bool:
            return await expiry_of(observer, key_prefix, LOCK_NAME) > entry_expiry

        await until(moved)
        await store_failure.begin()

    seconds = await _lost_at_the_run_out(
        locks, generation, EVERY, fail_after_a_background_extension_worked
    )

    # the keeper's first call starts no earlier than `every` after the entry
    assert seconds >= (EVERY + LASTS).total_seconds()


async def test_an_extension_that_hangs_is_cut_off_at_the_deadline_and_the_lock_is_lost(
    proxy: TcpProxy, proxied_client: Redis, new_locks: Callable[..., Locks], log_lines: LogLines
):
    """Spec: LOCK-15, LOCK-16, LOG-33, LOG-34, LOG-37."""
    locks = new_locks(proxied_client, lasts=LASTS)
    generation = await _acquired(locks)

    async def stall() -> None:
        proxy.stall()

    seconds = await _lost_at_the_run_out(locks, generation, _NEAR_LASTS, stall)

    await within(proxy.requests_stalled())  # the call was in flight when the deadline cut it off
    assert seconds >= LASTS.total_seconds()
    assert not log_lines.of("lock_keeping.ended", _LOGGER)
    _assert_lost_once_and_nothing_released(log_lines, generation)


async def test_a_reply_that_stalls_after_redis_applied_the_extension_loses_the_lock_all_the_same(
    proxy: TcpProxy, proxied_client: Redis, new_locks: Callable[..., Locks], log_lines: LogLines
):
    """Spec: LOCK-15, LOCK-16, LOG-34."""
    locks = new_locks(proxied_client, lasts=LASTS)
    generation = await _acquired(locks)

    async def stall_replies() -> None:
        proxy.stall(replies=True)

    seconds = await _lost_at_the_run_out(locks, generation, _NEAR_LASTS, stall_replies)

    await within(proxy.replies_stalled())  # Redis answered the extension: it applied it
    assert seconds >= LASTS.total_seconds()
    _assert_lost_once_and_nothing_released(log_lines, generation)


async def test_the_exit_waiting_on_an_extension_that_stalls_returns_at_the_deadline(
    proxy: TcpProxy, proxied_client: Redis, new_locks: Callable[..., Locks], log_lines: LogLines
):
    """Spec: LOCK-16, LOCK-17, LOG-34."""
    locks = new_locks(proxied_client, lasts=LASTS)
    generation = await _acquired(locks)
    loop = asyncio.get_running_loop()
    entered_at = loop.time()

    async def block() -> None:
        async with locks.held(LOCK_NAME, generation, every=EVERY):
            await _extension_in_flight(proxy)

    await within(block())

    assert loop.time() - entered_at >= LASTS.total_seconds()
    _assert_lost_once_and_nothing_released(log_lines, generation)


async def test_a_run_out_without_cancel_on_loss_does_not_cancel_the_block_and_releases_nothing(
    store_failure: StoreFailure,
    new_locks: Callable[..., Locks],
    log_lines: LogLines,
):
    """Spec: LOCK-15, LOCK-16, LOCK-21, LOG-34."""
    locks = new_locks(store_failure.client, lasts=LASTS)
    generation = await _acquired(locks)
    task = asyncio.current_task()
    assert task is not None

    async with locks.held(LOCK_NAME, generation, every=EVERY, cancel_on_loss=False):
        await store_failure.begin()
        await log_lines.await_of("lock.lost", _LOGGER)
        await elapsed(3 * EVERY.total_seconds())  # a cancel would have landed by now

    assert task.cancelling() == 0
    _assert_lost_once_and_nothing_released(log_lines, generation)


@pytest.mark.parametrize("cancel_on_loss", [True, False])
@pytest.mark.parametrize("raises", [False, True], ids=["returns", "raises-its-own-exception"])
async def test_a_false_from_an_extension_in_flight_at_the_exit_changes_neither_ending_nor_release(
    cancel_on_loss: bool,
    raises: bool,
    proxy: TcpProxy,
    proxied_pod: Locks,
    key_prefix: str,
    observer: Redis,
    log_lines: LogLines,
):
    """Spec: LOCK-16, LOCK-17."""
    generation = await _acquired(proxied_pod)
    block_ended = asyncio.Event()

    async def block() -> None:
        async with proxied_pod.held(
            LOCK_NAME, generation, every=EVERY, cancel_on_loss=cancel_on_loss
        ):
            await _extension_in_flight(proxy)
            await wipe(observer, key_prefix)
            block_ended.set()
            if raises:
                raise ValueError("its own")

    task = asyncio.create_task(block())
    await within(block_ended.wait())
    proxy.restore()
    (result,) = await asyncio.gather(task, return_exceptions=True)

    assert isinstance(result, ValueError) if raises else result is None
    assert task.cancelling() == 0
    assert len(log_lines.of("lock.lost", _LOGGER)) == 1
    assert not log_lines.of("lock_release.ended", _LOGGER)


async def test_the_exit_waits_for_an_extension_in_flight_before_it_releases(
    proxy: TcpProxy, proxied_pod: Locks, log_lines: LogLines
):
    """Spec: LOCK-17."""
    generation = await _acquired(proxied_pod)
    block_ended = asyncio.Event()

    async def block() -> None:
        async with proxied_pod.held(LOCK_NAME, generation, every=EVERY):
            await _extension_in_flight(proxy)
            block_ended.set()

    task = asyncio.create_task(block())
    await within(block_ended.wait())
    proxy.restore()
    await task

    assert (await proxied_pod.state(LOCK_NAME)).liveness is Liveness.GONE
    assert not log_lines.of("lock.lost", _LOGGER)


async def test_a_cancellation_in_the_first_exit_phase_is_held_until_both_phases_end(
    proxy: TcpProxy, proxied_pod: Locks
):
    """Spec: LOCK-17."""
    generation = await _acquired(proxied_pod)
    cancelled_itself = asyncio.Event()

    async def block() -> None:
        async with proxied_pod.held(LOCK_NAME, generation, every=EVERY):
            await _extension_in_flight(proxy)
            task = asyncio.current_task()
            assert task is not None
            task.cancel()  # lands at the exit's first await, which waits for the extension
            cancelled_itself.set()

    task = asyncio.create_task(block())
    await within(cancelled_itself.wait())
    proxy.restore()
    await asyncio.gather(task, return_exceptions=True)

    assert task.cancelled()
    assert (await proxied_pod.state(LOCK_NAME)).liveness is Liveness.GONE


async def test_a_cancellation_in_the_first_exit_phase_that_hides_a_failed_release_logs_it_once(
    proxied_refusal: StoreFailure, new_locks: Callable[..., Locks], log_lines: LogLines
):
    """Spec: LOCK-17, LOG-35."""
    locks = new_locks(proxied_refusal.client, lasts=RIDE_OUT_LASTS)
    generation = await _acquired(locks)
    cancelled_itself = asyncio.Event()

    async def block() -> None:
        async with locks.held(LOCK_NAME, generation, every=EVERY):
            await _extension_in_flight(proxied_refusal.proxy)
            task = asyncio.current_task()
            assert task is not None
            task.cancel()  # lands at the exit's first await, which waits for the extension
            cancelled_itself.set()

    task = asyncio.create_task(block())
    await within(cancelled_itself.wait())
    await proxied_refusal.begin()
    proxied_refusal.proxy.restore()
    await asyncio.gather(task, return_exceptions=True)

    assert task.cancelled()
    (failure,) = log_lines.of("lock_release.failed", _LOGGER)
    assert failure["error_type"] == StoreError.__name__
    errors = [line for line in log_lines.of_logger(_LOGGER) if line["level"] == "error"]
    assert errors == [failure]


async def test_the_release_line_is_written_in_the_trace_that_entered_held(
    pod: Locks,
    log_lines: LogLines,
):
    """Spec: LOCK-17, LOG-5."""
    generation = await _acquired(pod)

    with unit_trace(None):
        traceparent = current_traceparent()
        assert traceparent is not None
        async with pod.held(LOCK_NAME, generation, every=EVERY):
            pass

    (line,) = log_lines.of("lock_release.ended", _LOGGER)
    assert line["trace_id"] == traceparent.split("-")[1]


async def test_the_release_line_does_not_time_the_wait_for_the_last_extension(
    proxy: TcpProxy,
    proxied_pod: Locks,
    log_lines: LogLines,
):
    """Spec: LOCK-17."""
    generation = await _acquired(proxied_pod)
    waited = timedelta(milliseconds=300)

    async def block() -> None:
        async with proxied_pod.held(LOCK_NAME, generation, every=EVERY):
            await _extension_in_flight(proxy)

    task = asyncio.create_task(block())
    await within(proxy.requests_stalled())
    await elapsed(waited.total_seconds())  # the exit waits at its first phase
    proxy.restore()
    await task

    (line,) = log_lines.of("lock_release.ended", _LOGGER)
    assert line["duration_ms"] < waited.total_seconds() * 1000


async def test_a_cancellation_in_the_second_exit_phase_is_held_until_the_release_ends(
    proxy: TcpProxy, proxied_client: Redis, new_locks: Callable[..., Locks]
):
    """Spec: LOCK-17."""
    locks = new_locks(proxied_client, lasts=LONG_LASTS)
    generation = await _acquired(locks)

    async def block() -> None:
        async with locks.held(LOCK_NAME, generation, every=LONG_EVERY):
            proxy.stall()  # the exit's release is the first call it holds

    task = asyncio.create_task(block())
    await within(proxy.requests_stalled())
    task.cancel()
    proxy.restore()
    await asyncio.gather(task, return_exceptions=True)

    assert task.cancelled()
    assert (await locks.state(LOCK_NAME)).liveness is Liveness.GONE


@pytest.mark.parametrize("release_fails", [False, True])
async def test_a_cancelled_exit_logs_a_failed_release_once_and_the_cancellation_propagates(
    release_fails: bool,
    proxied_refusal: StoreFailure,
    new_locks: Callable[..., Locks],
    log_lines: LogLines,
):
    """Spec: LOCK-17, LOG-35."""
    locks = new_locks(proxied_refusal.client, lasts=LONG_LASTS)
    generation = await _acquired(locks)
    inside = asyncio.Event()

    async def block() -> None:
        async with locks.held(LOCK_NAME, generation, every=LONG_EVERY):
            inside.set()
            await _never()

    task = asyncio.create_task(block())
    await within(inside.wait())
    proxied_refusal.proxy.stall()
    task.cancel()
    await proxied_refusal.proxy.requests_stalled()
    task.cancel()  # the exit is cancelled again, while it waits for its release
    if release_fails:
        await proxied_refusal.begin()
    proxied_refusal.proxy.restore()
    await asyncio.gather(task, return_exceptions=True)

    assert task.cancelled()
    failures = log_lines.of("lock_release.failed", _LOGGER)
    assert len(failures) == (1 if release_fails else 0)
    for failure in failures:
        assert failure["level"] == "error"
        assert failure["error_type"] == StoreError.__name__
        assert failure["lock_family"] == FAMILY
    errors = [line for line in log_lines.of_logger(_LOGGER) if line["level"] == "error"]
    assert errors == failures
    if not release_fails:
        assert (await locks.state(LOCK_NAME)).liveness is Liveness.GONE


@pytest.mark.parametrize("release_fails", [False, True])
async def test_an_uncancelled_exit_writes_lock_release_ended_like_a_direct_release(
    release_fails: bool,
    url_denying: Callable[[str], Awaitable[str]],
    make_client: Callable[..., Redis],
    new_locks: Callable[..., Locks],
    observer: Redis,
    key_prefix: str,
    log_lines: LogLines,
):
    """Spec: LOCK-17, LOG-5, LOG-36."""
    locks = new_locks(make_client(await url_denying("flushall")), lasts=LASTS)
    generation = await _acquired(locks)

    async def hold_then_exit() -> None:
        async with locks.held(LOCK_NAME, generation, every=EVERY):
            if release_fails:
                await observer.acl_setuser(key_prefix, enabled=True, commands=["-evalsha"])

    if release_fails:
        with pytest.raises(StoreError):
            await hold_then_exit()
    else:
        await hold_then_exit()

    (line,) = log_lines.of("lock_release.ended", _LOGGER)
    assert line["level"] == ("error" if release_fails else "info")
    assert line["outcome"] == (Outcome.FAILED if release_fails else Outcome.OK)
    assert line.get("error_type") == (StoreError.__name__ if release_fails else None)
    assert line["lock_family"] == FAMILY
    assert not log_lines.of("lock_release.failed", _LOGGER)


async def test_cancel_mode_exited_in_another_task_raises_runtime_error_after_the_lock_is_released(
    pod: Locks,
):
    """Spec: LOCK-20, LOCK-17."""
    generation = await _acquired(pod)
    stack = AsyncExitStack()
    await stack.enter_async_context(pod.held(LOCK_NAME, generation, every=EVERY))

    exit_task = asyncio.create_task(stack.aclose())

    with pytest.raises(RuntimeError):
        await exit_task

    assert (await pod.state(LOCK_NAME)).liveness is Liveness.GONE


async def test_cancel_mode_exited_in_another_task_withdraws_the_cancels_the_keeper_delivered(
    pod: Locks, observer: Redis, key_prefix: str
):
    """Spec: LOCK-20, LOCK-19."""
    generation = await _acquired(pod)
    task = asyncio.current_task()
    assert task is not None
    stack = AsyncExitStack()
    await stack.enter_async_context(pod.held(LOCK_NAME, generation, every=EVERY))
    await wipe(observer, key_prefix)
    await _absorbs_one_cancel_and_returns()  # the keeper's cancel lands and is absorbed
    exit_task = asyncio.create_task(stack.aclose())

    with pytest.raises(RuntimeError):
        await exit_task

    assert task.cancelling() == 0
