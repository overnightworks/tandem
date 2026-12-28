"""What `serve_due` and `serve_lapses` share through the one serving loop, proved over both."""

import logging
from collections.abc import Awaitable, Callable
from datetime import timedelta
from typing import NoReturn, cast

import pytest
from logline import Outcome, StepTimer
from logline.testing import LogStream
from redis.asyncio import Redis

from tandem import StoreError
from tests.support.deadlines import (
    SERVING_EVERY,
    ended,
    store_error_behind_a_host_error,
    wait_redis_ms,
)
from tests.support.log_fields import assert_no_record_carries, field
from tests.support.proxy import TcpProxy
from tests.support.redis_client import typed_redis
from tests.support.serving import (
    CLAIM_FOR,
    LONG_CLAIM_FOR,
    NAME,
    DueEntry,
    LapseEntry,
    ServingEntry,
    extension_interval,
    queued_keys,
    seed_due,
    unreadable_entries,
)
from tests.support.store_failures import StoreFailure
from tests.support.waiting import elapsed, within

pytestmark = pytest.mark.integration

_HOST_LOGGER = "host.handler"


@pytest.fixture(params=["due_entry", "lapse_entry"], ids=["serve_due", "serve_lapses"])
def entry(request: pytest.FixtureRequest) -> DueEntry | LapseEntry:
    return cast(DueEntry | LapseEntry, request.getfixturevalue(request.param))


@pytest.mark.parametrize("count", [1, 25])
async def test_every_item_that_is_due_reaches_a_handler[Structure, Item](
    entry: ServingEntry[Structure, Item],
    redis_url: str,
    make_client: Callable[..., Redis],
    count: int,
):
    """Spec: DEADLINE-21, LEASE-16."""
    client = make_client(redis_url)
    names = [f"item-{number}" for number in range(count)]
    for name in names:
        await entry.make_due(client, name)
    handler = entry.handler()

    async with entry.serving(entry.plain(client), handler):
        await handler.received(count)

    assert sorted(entry.name_of(item) for item in handler.items) == sorted(names)


async def test_a_handler_that_runs_past_claim_for_keeps_its_item_from_others_and_done_follows[
    Structure,
    Item,
](entry: ServingEntry[Structure, Item], redis_url: str, make_client: Callable[..., Redis]):
    """Spec: DEADLINE-22, DEADLINE-23, LEASE-17, LEASE-18."""
    client = make_client(redis_url)
    first = entry.plain(client)
    second = entry.plain(make_client(redis_url))
    await entry.make_due(client)
    held, other = entry.handler(hold=True), entry.handler()

    async with entry.serving(first, held):
        await held.received()
        async with entry.serving(second, other):
            await wait_redis_ms(client, 3 * CLAIM_FOR)
            assert other.items == []
            held.release()
            await entry.settle(client, first)

    assert len(held.items) == 1
    assert other.items == []


async def test_a_handler_that_raises_leaves_the_loop_running_and_its_item_returns_after_claim_for[
    Structure,
    Item,
](entry: ServingEntry[Structure, Item], redis_url: str, make_client: Callable[..., Redis]):
    """Spec: DEADLINE-23, LEASE-18."""
    await entry.make_due(make_client(redis_url))
    handler = entry.handler()

    async def fails_once(item: Item) -> None:
        await handler(item)
        if len(handler.items) == 1:
            raise RuntimeError("the handler fails")

    async with entry.serving(entry.plain(make_client(redis_url)), fails_once) as task:
        first, second = await handler.received(2)
        assert not task.done()

    assert entry.name_of(first) == entry.name_of(second)
    assert entry.due_of(first).claim != entry.due_of(second).claim


async def test_a_short_outage_is_ridden_out_with_real_waits_and_the_item_is_handled_after_it[
    Structure,
    Item,
](
    entry: ServingEntry[Structure, Item],
    proxy: TcpProxy,
    proxied_client: Redis,
    redis_url: str,
    make_client: Callable[..., Redis],
):
    """Spec: DEADLINE-25, LEASE-20."""
    handler = entry.handler()

    async with entry.serving(entry.plain(proxied_client), handler):
        proxy.cut()
        await proxy.attempts_reached(1)
        proxy.restore()
        await entry.make_due(make_client(redis_url))
        await handler.received()


async def test_a_refusal_is_ridden_out_with_one_warning_and_one_recovery_once_the_acl_is_restored[
    Structure,
    Item,
](
    entry: ServingEntry[Structure, Item],
    refused_store: StoreFailure,
    redis_url: str,
    make_client: Callable[..., Redis],
    log_lines: LogStream,
):
    """Spec: DEADLINE-25, LEASE-20, LOG-29, LOG-11, LOG-26."""
    structure = entry.plain(refused_store.client)
    await refused_store.begin()
    await entry.make_due(make_client(redis_url))
    handler = entry.handler()

    async with entry.serving(structure, handler) as task:
        await refused_store.until_failed(3)
        assert not task.done()
        await refused_store.end()
        failure, recovery = await within(
            log_lines.await_for(entry.round_event, logger=entry.logger, count=2)
        )
        assert not task.done()
        await handler.received()

    assert (failure["level"], failure["outcome"], failure["reason"]) == (
        "warning",
        Outcome.FAILED,
        "refused",
    )
    assert (recovery["level"], recovery["outcome"]) == ("info", Outcome.OK)
    await refused_store.assert_counted_by(field(recovery, "failed_run_count", int))
    rounds = log_lines.events(entry.round_event, logger=entry.logger)
    assert [line for line in rounds if line["level"] == "warning"] == [failure]
    assert [line for line in rounds if "failed_run_count" in line] == [recovery]


async def test_a_whole_outage_writes_one_failed_line_and_one_recovery_counting_its_failed_rounds[
    Structure,
    Item,
](
    entry: ServingEntry[Structure, Item],
    proxy: TcpProxy,
    proxied_outage: StoreFailure,
    log_lines: LogStream,
):
    """Spec: DEADLINE-25, LOG-29, LOG-11, LOG-26."""
    await proxied_outage.begin()

    async with entry.serving(entry.plain(proxied_outage.client), entry.handler()):
        await proxied_outage.until_failed(3)
        proxy.assert_refusals_backed_off()
        await proxied_outage.end()
        failure, recovery = await within(
            log_lines.await_for(entry.round_event, logger=entry.logger, count=2)
        )

    assert (failure["level"], failure["outcome"], failure["reason"]) == (
        "warning",
        Outcome.FAILED,
        "outage",
    )
    assert (failure[entry.count_field], failure["failed_count"]) == (0, 0)
    assert "failed_run_count" not in failure
    assert (recovery["level"], recovery["outcome"]) == ("info", Outcome.OK)
    await proxied_outage.assert_counted_by(field(recovery, "failed_run_count", int))
    assert len(log_lines.events(entry.round_event, logger=entry.logger)) == 2


async def test_a_cancelled_back_off_writes_no_line_beyond_the_failed_round_before_it[
    Structure,
    Item,
](
    entry: ServingEntry[Structure, Item],
    proxy: TcpProxy,
    proxied_client: Redis,
    log_lines: LogStream,
):
    """Spec: LOG-29, LOG-11, LOG-26."""
    proxy.cut()

    async with entry.serving(entry.plain(proxied_client), entry.handler()):
        await within(log_lines.await_for(entry.round_event, logger=entry.logger))

    assert [
        line["outcome"] for line in log_lines.events(entry.round_event, logger=entry.logger)
    ] == [Outcome.FAILED]


@pytest.mark.parametrize(
    ("raised", "level", "outcome"),
    [(None, "info", Outcome.OK), (ValueError, "error", Outcome.FAILED)],
    ids=["a handler that returns is info and ok", "a handler that raises is error and failed"],
)
async def test_a_handling_writes_one_line_with_its_outcome_and_no_key_or_token[Structure, Item](
    entry: ServingEntry[Structure, Item],
    raised: type[Exception] | None,
    level: str,
    outcome: Outcome,
    redis_url: str,
    make_client: Callable[..., Redis],
    log_lines: LogStream,
):
    """Spec: LOG-28, LOG-22, LOG-10, LOG-18."""
    client = make_client(redis_url)
    await entry.make_due(client)
    handler = entry.handler()

    async def handle(item: Item) -> None:
        await handler(item)
        if raised is not None:
            raise raised("the handler fails")

    async with entry.serving(entry.plain(client), handle):
        (line, *_) = await within(log_lines.await_for(entry.handling_event, logger=entry.logger))

    assert line["level"] == level
    assert line["outcome"] == outcome
    assert {field: line[field] for field in entry.identity(NAME)} == entry.identity(NAME)
    assert field(line, "duration_ms", float) >= 0
    assert line.get("error_type") == (raised.__name__ if raised else None)
    assert "exception" not in line
    for secret in entry.unlogged(handler.items[0]):
        log_lines.assert_no_secret(secret, logger_prefix="tandem.")


def _store_error_raised_directly() -> Exception:
    return StoreError("a refusal naming the store")


def _store_error_inside_a_group() -> Exception:
    return ExceptionGroup("the host's tasks failed", [StoreError("a refusal naming the store")])


def _host_error_raised_from_another() -> Exception:
    try:
        try:
            raise KeyError("the host's own failure")
        except KeyError as first:
            raise ValueError("the host gave up") from first
    except ValueError as wrapped:
        return wrapped


@pytest.mark.parametrize(
    ("failure", "error_type", "writes_traceback"),
    [
        (_store_error_raised_directly, StoreError, False),
        (store_error_behind_a_host_error, ValueError, False),
        (_store_error_inside_a_group, ExceptionGroup, False),
        (_host_error_raised_from_another, ValueError, True),
    ],
    ids=[
        "a store error raised directly writes no traceback",
        "a store error behind a host error writes no traceback",
        "a store error inside a group writes no traceback",
        "a host error raised from another writes its traceback",
    ],
)
async def test_a_failed_handler_writes_its_traceback_on_its_own_line_unless_a_store_error_is_in_it[
    Structure,
    Item,
](
    entry: ServingEntry[Structure, Item],
    failure: Callable[[], Exception],
    error_type: type[Exception],
    writes_traceback: bool,
    redis_url: str,
    make_client: Callable[..., Redis],
    log_lines: LogStream,
):
    """Spec: LOG-30, LOG-28, LOG-10, LOG-25."""
    client = make_client(redis_url)
    await entry.make_due(client)

    async def handle(item: Item) -> None:
        raise failure()

    async with entry.serving(entry.plain(client), handle):
        await within(log_lines.await_for(entry.handling_event, logger=entry.logger))

    # Both lines are written without a suspension between them, so one snapshot holds both.
    handling = log_lines.events(entry.handling_event, logger=entry.logger)
    tracebacks = log_lines.events(entry.failed_event, logger=entry.logger)
    assert {line["error_type"] for line in handling} == {error_type.__name__}
    assert not [line for line in handling if "exception" in line]
    assert len(tracebacks) == (len(handling) if writes_traceback else 0)
    for line in tracebacks:
        assert line["level"] == "error"
        assert line["error_type"] == error_type.__name__
        assert {field: line[field] for field in entry.identity(NAME)} == entry.identity(NAME)
        assert "Traceback" in field(line, "exception", str)
    log_lines.assert_no_secret("a refusal naming the store", logger_prefix="tandem.")


async def test_each_handling_has_its_own_trace_and_the_steps_of_its_handler_hang_under_it[
    Structure,
    Item,
](
    entry: ServingEntry[Structure, Item],
    redis_url: str,
    make_client: Callable[..., Redis],
    log_lines: LogStream,
):
    """Spec: DEADLINE-24, LEASE-19, LOG-27."""
    client = make_client(redis_url)
    await entry.make_due(client, "item-1")
    await entry.make_due(client, "item-2")

    async def handle(item: Item) -> None:
        async with StepTimer("host_call.ended", logging.getLogger(_HOST_LOGGER)):
            pass

    async with entry.serving(entry.plain(client), handle):
        handling = await within(
            log_lines.await_for(entry.handling_event, logger=entry.logger, count=2)
        )
        rounds = await within(log_lines.await_for(entry.round_event, logger=entry.logger))

    steps = log_lines.events("host_call.ended", logger=_HOST_LOGGER)
    handling_traces = {line["trace_id"] for line in handling}
    assert None not in handling_traces
    assert len(handling_traces) == len(handling)
    assert handling_traces.isdisjoint(line["trace_id"] for line in rounds)
    assert None not in {line["trace_id"] for line in rounds}
    for line in handling:
        (step,) = [step for step in steps if step["trace_id"] == line["trace_id"]]
        assert step.get("parent_span_id") == line.get("span_id")


@pytest.mark.parametrize(
    ("raised", "failed_count"),
    [(None, 0), (ValueError, 1)],
    ids=["a handled item", "a failed item counts in failed_count"],
)
async def test_a_round_claiming_nothing_writes_no_line_and_one_that_did_writes_its_counts[
    Structure,
    Item,
](
    entry: ServingEntry[Structure, Item],
    raised: type[Exception] | None,
    failed_count: int,
    redis_url: str,
    make_client: Callable[..., Redis],
    log_lines: LogStream,
):
    """Spec: LOG-29, LOG-11, LOG-26."""
    client = make_client(redis_url)

    async def handle(item: Item) -> None:
        if raised is not None:
            raise raised("the handler fails")

    async with entry.serving(entry.plain(client), handle):
        await elapsed(5 * SERVING_EVERY.total_seconds())
        assert not log_lines.events(entry.round_event, logger=entry.logger)
        await entry.make_due(client)
        await within(log_lines.await_for(entry.round_event, logger=entry.logger))

    rounds = log_lines.events(entry.round_event, logger=entry.logger)
    first = rounds[0]
    assert (first["level"], first["outcome"]) == ("info", Outcome.OK)
    assert (first[entry.count_field], first["failed_count"]) == (1, failed_count)
    assert {field: first[field] for field in entry.scope} == entry.scope
    assert field(first, "duration_ms", float) >= 0
    assert all(field(line, entry.count_field, int) > 0 for line in rounds)
    assert not [line for line in rounds if "failed_run_count" in line]


async def _extension_finds_the_claim_gone[Structure, Item](
    entry: ServingEntry[Structure, Item], proxy: TcpProxy, observer: Redis
) -> None:
    """Delete the claim while an extension request is held at the proxy, so that the extension
    runs after the deletion, then watch for 1.5 extension intervals that no further request is
    sent: a lost claim stops being extended. A first extension runs unheld beforehand, so that
    the held one finds its script loaded and sends nothing but itself."""
    interval = extension_interval(LONG_CLAIM_FOR)
    await elapsed(1.5 * interval)
    proxy.stall()
    await proxy.requests_stalled()
    await observer.delete(entry.claim_key)
    proxy.restore()
    proxy.stall()
    request_sent = proxy.requests_stalled()
    with pytest.raises(TimeoutError):
        await within(request_sent, 1.5 * interval)
    proxy.restore()


@pytest.mark.parametrize("claim_lost", [False, True], ids=["claim kept", "claim lost"])
async def test_a_cancelled_handling_and_round_are_written_as_cancelled_without_claim_kept[
    Structure,
    Item,
](
    entry: ServingEntry[Structure, Item],
    claim_lost: bool,
    proxy: TcpProxy,
    proxied_client: Redis,
    redis_url: str,
    make_client: Callable[..., Redis],
    observer: Redis,
    log_lines: LogStream,
):
    """Spec: LOG-28, LOG-29, LOG-22, LOG-10, LOG-11, LOG-18."""
    await entry.make_due(make_client(redis_url))
    held = entry.handler(hold=True)

    async with entry.serving(entry.plain(proxied_client, claim_for=LONG_CLAIM_FOR), held) as task:
        await held.received()
        if claim_lost:
            await _extension_finds_the_claim_gone(entry, proxy, observer)
        task.cancel()
        (line,) = await within(log_lines.await_for(entry.handling_event, logger=entry.logger))
        (round_line,) = await within(log_lines.await_for(entry.round_event, logger=entry.logger))

    assert line["outcome"] == Outcome.CANCELLED
    assert {field: line[field] for field in entry.identity(NAME)} == entry.identity(NAME)
    assert "claim_kept" not in line
    assert (round_line["level"], round_line["outcome"]) == ("info", Outcome.CANCELLED)
    assert (round_line[entry.count_field], round_line["failed_count"]) == (1, 0)


@pytest.mark.parametrize(
    ("handled_after_the_claim_may_have_run_out", "level"),
    [(True, "warning"), (False, "info")],
    ids=["handle ends after the claim may have run out", "handle ends while the claim surely runs"],
)
async def test_a_failed_extension_marks_the_claim_not_kept_only_once_it_may_have_run_out[
    Structure,
    Item,
](
    entry: ServingEntry[Structure, Item],
    handled_after_the_claim_may_have_run_out: bool,
    level: str,
    store_failure: StoreFailure,
    redis_url: str,
    make_client: Callable[..., Redis],
    log_lines: LogStream,
):
    """Spec: LOG-28, DEADLINE-22, DEADLINE-29, LOG-10, LEASE-17, LEASE-25."""
    await entry.make_due(make_client(redis_url))
    held = entry.handler(hold=True)

    async with entry.serving(entry.plain(store_failure.client, claim_for=LONG_CLAIM_FOR), held):
        await held.received()
        await store_failure.begin()
        await store_failure.until_failed(1)
        if handled_after_the_claim_may_have_run_out:
            await elapsed(LONG_CLAIM_FOR.total_seconds())
            await store_failure.until_failed(2)
        held.release()
        (line,) = await within(log_lines.await_for(entry.handling_event, logger=entry.logger))

    assert (line["level"], line["outcome"]) == (level, Outcome.OK)
    assert {field: line[field] for field in entry.identity(NAME)} == entry.identity(NAME)
    assert line.get("claim_kept") == (False if handled_after_the_claim_may_have_run_out else None)


@pytest.mark.parametrize("raised", [None, RuntimeError], ids=["returning", "raising"])
async def test_a_handling_whose_claim_was_deleted_says_claim_not_kept_whether_it_returns_or_raises[
    Structure,
    Item,
](
    entry: ServingEntry[Structure, Item],
    raised: type[Exception] | None,
    proxy: TcpProxy,
    proxied_client: Redis,
    redis_url: str,
    make_client: Callable[..., Redis],
    observer: Redis,
    log_lines: LogStream,
):
    """Spec: LOG-28, LOG-22, LOG-10, DEADLINE-29, LEASE-25."""
    await entry.make_due(make_client(redis_url))
    held = entry.handler(hold=True)

    async def handle(item: Item) -> None:
        await held(item)
        if raised is not None:
            raise raised("the handler fails")

    async with entry.serving(entry.plain(proxied_client, claim_for=LONG_CLAIM_FOR), handle):
        (item,) = await held.received()
        await _extension_finds_the_claim_gone(entry, proxy, observer)
        held.release()
        (line,) = await within(log_lines.await_for(entry.handling_event, logger=entry.logger))

    failed = raised is not None
    shown = (line["level"], line["outcome"])
    assert shown == (("error", Outcome.FAILED) if failed else ("warning", Outcome.OK))
    assert line.get("error_type") == (raised.__name__ if raised else None)
    assert line["claim_kept"] is False
    assert {field: line[field] for field in entry.identity(NAME)} == entry.identity(NAME)
    for secret in entry.unlogged(item):
        log_lines.assert_no_secret(secret, logger_prefix="tandem.")


async def test_a_handling_whose_claim_was_extended_to_its_end_carries_no_claim_kept[
    Structure,
    Item,
](
    entry: ServingEntry[Structure, Item],
    redis_url: str,
    make_client: Callable[..., Redis],
    observer: Redis,
    log_lines: LogStream,
):
    """Spec: LOG-28, LOG-10."""
    await entry.make_due(make_client(redis_url))
    held = entry.handler(hold=True)

    async with entry.serving(entry.plain(make_client(redis_url)), held):
        await held.received()
        await entry.until_extended_twice(observer)
        held.release()
        (line,) = await within(log_lines.await_for(entry.handling_event, logger=entry.logger))

    assert (line["level"], line["outcome"]) == ("info", Outcome.OK)
    assert "claim_kept" not in line


async def test_a_claim_that_was_deleted_reaches_a_second_handler_and_each_writes_a_handling_line[
    Structure,
    Item,
](
    entry: ServingEntry[Structure, Item],
    redis_url: str,
    make_client: Callable[..., Redis],
    observer: Redis,
    log_lines: LogStream,
):
    """Spec: LOG-23."""
    await entry.make_due(make_client(redis_url))
    running, replay = entry.handler(hold=True), entry.handler(hold=True)

    async with entry.serving(entry.plain(make_client(redis_url)), running):
        await running.received()
        await observer.delete(entry.claim_key)
        async with entry.serving(entry.plain(make_client(redis_url)), replay):
            await replay.received()
            running.release()
            replay.release()
            lines = await within(
                log_lines.await_for(entry.handling_event, logger=entry.logger, count=2)
            )

    assert [{field: line[field] for field in entry.identity(NAME)} for line in lines[:2]] == [
        entry.identity(NAME)
    ] * 2


async def test_a_round_cancelled_before_it_claimed_writes_no_line[Structure, Item](
    entry: ServingEntry[Structure, Item],
    proxy: TcpProxy,
    proxied_client: Redis,
    log_lines: LogStream,
):
    """Spec: LOG-11, LOG-26."""
    proxy.hold()

    async with entry.serving(entry.plain(proxied_client), entry.handler()):
        await elapsed(3 * SERVING_EVERY.total_seconds())

    assert not log_lines.of_logger(entry.logger)


@pytest.mark.parametrize(
    ("earlier_failure", "failed_counts"),
    [(False, [1]), (True, [0])],
    ids=["first failure of the run", "later failure of the run"],
)
async def test_a_round_held_through_an_outage_writes_its_failed_line_only_as_the_first_of_the_run[
    Structure,
    Item,
](
    entry: ServingEntry[Structure, Item],
    earlier_failure: bool,
    failed_counts: list[int],
    proxy: TcpProxy,
    proxied_client: Redis,
    redis_url: str,
    make_client: Callable[..., Redis],
    log_lines: LogStream,
):
    """Spec: LOG-11, LOG-26."""
    client = make_client(redis_url)
    running = entry.handler(hold=True)
    if earlier_failure:
        proxy.cut()

    async with entry.serving(entry.plain(proxied_client), running):
        if earlier_failure:
            await proxy.attempts_reached(1)
        await entry.make_due(client)
        if earlier_failure:
            await entry.until_claimable(entry.plain(client))
            proxy.restore()
        await running.received()
        proxy.cut()
        running.release()
        if earlier_failure:
            # Three refused attempts leave a whole failed round after the one that could write.
            await proxy.attempts_reached(3)
        else:
            await within(log_lines.await_for(entry.round_event, logger=entry.logger))

    failed = [
        line
        for line in log_lines.events(entry.round_event, logger=entry.logger)
        if line["outcome"] == Outcome.FAILED
    ]
    assert [line[entry.count_field] for line in failed] == failed_counts
    assert {(line["level"], line["reason"]) for line in failed} == {("warning", "outage")}


async def test_a_failed_extension_is_tried_again_so_the_claim_holds_against_a_second_worker[
    Structure,
    Item,
](
    entry: ServingEntry[Structure, Item],
    store_failure: StoreFailure,
    redis_url: str,
    make_client: Callable[..., Redis],
):
    """Spec: DEADLINE-21, DEADLINE-29, LEASE-16, LEASE-25."""
    client = make_client(redis_url)
    await entry.make_due(client)
    first = entry.plain(store_failure.client, claim_for=LONG_CLAIM_FOR)
    held, other = entry.handler(hold=True), entry.handler()

    async with entry.serving(first, held):
        await held.received()
        await store_failure.begin()
        await store_failure.until_failed(1)
        await store_failure.end()
        async with entry.serving(entry.plain(make_client(redis_url)), other):
            await wait_redis_ms(client, 2 * LONG_CLAIM_FOR)
            assert other.items == []
            held.release()
            await entry.settle(client, first)

    assert len(held.items) == 1
    assert other.items == []


async def test_a_claim_that_ran_out_in_an_outage_is_refused_and_one_waiting_in_its_batch_is_skipped[
    Structure,
    Item,
](
    entry: ServingEntry[Structure, Item],
    proxy: TcpProxy,
    proxied_client: Redis,
    redis_url: str,
    make_client: Callable[..., Redis],
    observer: Redis,
    log_lines: LogStream,
):
    """Spec: DEADLINE-21, DEADLINE-29, DEADLINE-30, LEASE-16, LEASE-25, LEASE-26, LOG-28."""
    client = make_client(redis_url)
    names = ["item-1", "item-2"]
    structure = entry.plain(proxied_client, claim_for=LONG_CLAIM_FOR)
    await entry.make_batch(client, structure, names)
    held = entry.handler(hold=True)

    async with entry.serving(structure, held):
        await held.received()
        batch_tokens = set((await observer.hgetall(entry.claim_key)).values())
        proxy.cut()
        await elapsed(2 * LONG_CLAIM_FOR.total_seconds())
        proxy.restore()
        # Both claims are refused once the next tick reaches the store again: no request follows
        # to wait for, so the margin is two extension intervals of a long claim.
        await elapsed(2 * extension_interval(LONG_CLAIM_FOR))
        held.release()
        await held.received(2)
        lines = await within(
            log_lines.await_for(entry.handling_event, logger=entry.logger, count=2)
        )

    first, second = (entry.due_of(item) for item in held.items)
    assert {entry.name_of(item) for item in held.items} == set(names)
    assert first.claim in batch_tokens
    assert second.claim not in batch_tokens
    assert lines[0]["claim_kept"] is False
    assert "claim_kept" not in lines[1]
    assert len(log_lines.events(entry.handling_event, logger=entry.logger)) == 2


async def test_a_claim_lost_before_its_turn_is_skipped_and_counts_as_claimed_not_failed[
    Structure,
    Item,
](
    entry: ServingEntry[Structure, Item],
    proxy: TcpProxy,
    proxied_client: Redis,
    redis_url: str,
    make_client: Callable[..., Redis],
    observer: Redis,
    log_lines: LogStream,
):
    """Spec: DEADLINE-30, LEASE-26, LOG-37, LOG-29, LOG-11, LOG-23."""
    client = make_client(redis_url)
    structure = entry.plain(proxied_client)
    await entry.make_batch(client, structure, ("item-1", "item-2"))
    held = entry.handler(hold=True)

    async with entry.serving(structure, held):
        (first,) = await held.received()
        (waiting,) = set(await observer.hkeys(entry.claim_key)) - {entry.due_of(first).key}
        # A cold server loads the extension script in the first of these: it takes three requests.
        # The next request is held while the claim is removed, so that no extension of the waiting
        # claim is in flight past the removal.
        await proxy.requests_passed(3)
        proxy.stall()
        await proxy.requests_stalled()
        # What a `cancel` of the waiting key leaves: no token and no expiry for the claim to find.
        await observer.hdel(entry.claim_key, waiting)
        await observer.zrem(entry.claimed_key, waiting)
        proxy.restore()
        # The extender awaits every reply before its next request, so the next request proves that
        # the extension of the waiting claim was processed.
        await proxy.requests_passed(1)
        held.release()
        (round_line,) = await within(log_lines.await_for(entry.round_event, logger=entry.logger))

    assert held.items == [first]
    assert (round_line[entry.count_field], round_line["failed_count"]) == (2, 0)
    assert len(log_lines.events(entry.handling_event, logger=entry.logger)) == 1


async def test_an_extension_that_fails_with_no_store_error_ends_the_loop_and_the_handler[
    Structure,
    Item,
](entry: ServingEntry[Structure, Item], redis_url: str, make_client: Callable[..., Redis]):
    """Spec: DEADLINE-22, LEASE-17."""
    await entry.make_due(make_client(redis_url))
    held = entry.handler(hold=True)
    client = make_client(redis_url)

    def fail_on_reply(response: object, **options: object) -> NoReturn:
        raise RuntimeError("the extension has a bug")

    async with entry.serving(entry.plain(client), held) as task:
        await held.received()
        # The next script call is the extension's.
        client.set_response_callback("EVALSHA", fail_on_reply)
        failure = await ended(task)

    assert isinstance(failure, RuntimeError)


async def test_a_serving_loop_whose_client_decodes_responses_ends_on_a_key_that_is_not_text[
    Structure,
    Item,
](entry: ServingEntry[Structure, Item], redis_url: str, make_client: Callable[..., Redis]):
    """Spec: LEASE-31."""
    await seed_due(make_client(redis_url), entry.queue_keys, *unreadable_entries(1))
    structure = entry.plain(make_client(redis_url, decode_responses=True))

    async with entry.serving(structure, entry.handler()) as task:
        failure = await ended(task)

    assert isinstance(failure, UnicodeDecodeError)


@pytest.mark.parametrize("encoding_errors", ["replace", "ignore"])
async def test_a_serving_loop_whose_client_decodes_lossily_handles_an_unreadable_key_again[
    Structure,
    Item,
](
    entry: ServingEntry[Structure, Item],
    redis_url: str,
    make_client: Callable[..., Redis],
    encoding_errors: str,
):
    """Spec: LEASE-32."""
    client = make_client(redis_url)
    (unreadable,) = unreadable_entries(1)
    await seed_due(client, entry.queue_keys, unreadable)
    structure = entry.plain(make_client(redis_url, encoding_errors=encoding_errors))
    handler = entry.handler()

    async with entry.serving(structure, handler):
        first, second, *_ = await handler.received(2)

    mangled = entry.due_of(first).key
    assert mangled.encode() != unreadable
    assert entry.due_of(second).key == mangled
    assert await queued_keys(client, entry.queue_keys) == {unreadable}


# So long that only the first round of a loop can run within a test's bound.
_ONE_ROUND = timedelta(hours=1)


async def test_unreadable_keys_due_before_a_good_one_leave_it_to_the_first_round[
    Structure,
    Item,
](
    entry: ServingEntry[Structure, Item],
    redis_url: str,
    make_client: Callable[..., Redis],
    log_lines: LogStream,
    caplog: pytest.LogCaptureFixture,
):
    """Spec: DEADLINE-32, DEADLINE-33, LEASE-30, LOG-37, LOG-43, LOG-44."""
    client = make_client(redis_url)
    await seed_due(client, entry.queue_keys, *unreadable_entries(16), entry.queued(NAME))
    structure = entry.plain(make_client(redis_url))
    handler = entry.handler()

    async with entry.serving(structure, handler, every=_ONE_ROUND):
        (item,) = await handler.received()
        (round_line,) = await within(log_lines.await_for(entry.round_event, logger=entry.logger))
        await entry.settle(client, structure)

    assert entry.name_of(item) == NAME
    assert (round_line[entry.count_field], round_line["failed_count"]) == (1, 0)
    dropped = log_lines.events(entry.dropped_event, logger=entry.logger)
    assert sum(field(line, "dropped_count", int) for line in dropped) == 16
    for line in dropped:
        assert line["level"] == "warning"
        assert {name: line[name] for name in entry.scope} == entry.scope
    assert_no_record_carries(caplog.records, "garbled")
    assert await queued_keys(client, entry.queue_keys) == set()


async def test_a_round_that_only_dropped_writes_no_round_line[Structure, Item](
    entry: ServingEntry[Structure, Item],
    redis_url: str,
    make_client: Callable[..., Redis],
    log_lines: LogStream,
):
    """Spec: DEADLINE-31, LOG-37, LOG-29, LOG-11, LOG-26."""
    client = make_client(redis_url)
    await seed_due(client, entry.queue_keys, *unreadable_entries(1))

    async with entry.serving(entry.plain(client), entry.handler()):
        await within(log_lines.await_for(entry.dropped_event, logger=entry.logger))
        await entry.make_due(client)
        (first, *_) = await within(log_lines.await_for(entry.round_event, logger=entry.logger))

    assert first[entry.count_field] == 1


async def test_the_keys_that_one_claim_drops_are_counted_on_one_line[Structure, Item](
    entry: ServingEntry[Structure, Item],
    redis_url: str,
    make_client: Callable[..., Redis],
    log_lines: LogStream,
):
    """Spec: LOG-43, LOG-44."""
    client = make_client(redis_url)
    await seed_due(client, entry.queue_keys, *unreadable_entries(2))

    async with entry.serving(entry.plain(client), entry.handler()):
        (line, *_) = await within(log_lines.await_for(entry.dropped_event, logger=entry.logger))

    assert line["dropped_count"] == 2


async def test_a_drop_that_redis_refuses_fails_the_round_and_the_loop_goes_on_and_loses_nothing[
    Structure,
    Item,
](
    entry: ServingEntry[Structure, Item],
    url_denying: Callable[[str], Awaitable[str]],
    observer: Redis,
    key_prefix: str,
    redis_url: str,
    make_client: Callable[..., Redis],
    log_lines: LogStream,
):
    """Spec: DEADLINE-34, DEADLINE-25, LEASE-20."""
    client = make_client(redis_url)
    (unreadable,) = unreadable_entries(1)
    await seed_due(client, entry.queue_keys, unreadable, entry.queued(NAME))
    # The drop reads the claim's token with HGET, which the claim does not use.
    structure = entry.plain(make_client(await url_denying("hget")))
    handler = entry.handler()

    async with entry.serving(structure, handler) as task:
        (failure, *_) = await within(log_lines.await_for(entry.round_event, logger=entry.logger))
        assert handler.items == []
        assert await queued_keys(client, entry.queue_keys) == {unreadable, entry.queued(NAME)}
        await typed_redis(observer).acl_setuser(key_prefix, enabled=True, commands=["+hget"])
        (item,) = await handler.received()
        await entry.settle(client, structure)
        assert not task.done()

    assert (failure["level"], failure["reason"]) == ("warning", "refused")
    assert entry.name_of(item) == NAME
    dropped = log_lines.events(entry.dropped_event, logger=entry.logger)
    assert [line["dropped_count"] for line in dropped] == [1]
    assert await queued_keys(client, entry.queue_keys) == set()
