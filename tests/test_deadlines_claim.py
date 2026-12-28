import asyncio
from collections.abc import Callable
from datetime import timedelta

import pytest
from logline.testing import LogStream
from redis.asyncio import Redis
from redis.asyncio.retry import Retry
from redis.backoff import NoBackoff

from tandem import Deadlines, Due, StoreError
from tests.support.backends import Backend
from tests.support.deadlines import claim_when_due, redis_ms, state_of, until_redis_ms
from tests.support.log_fields import assert_no_record_carries, field
from tests.support.proxy import TcpProxy
from tests.support.serving import queued_keys, seed_due, unreadable_entries
from tests.support.waiting import within

pytestmark = pytest.mark.integration

DUE_IN = timedelta(milliseconds=300)
SHORT_CLAIM = timedelta(milliseconds=300)


@pytest.mark.parametrize(
    "decode_responses", [False, True], ids=["bytes-replies", "decoded-replies"]
)
async def test_a_deadline_is_claimed_once_with_a_fresh_token_and_not_before_it_is_due(
    backend: Backend, new_deadlines: Callable[..., Deadlines], decode_responses: bool
):
    """Spec: DEADLINE-3, DEADLINE-6."""
    setter = new_deadlines(backend.new_client(decode_responses=decode_responses))
    claimer = new_deadlines(backend.new_client(decode_responses=decode_responses))
    clock = backend.new_client()
    before_set = await redis_ms(clock)
    await setter.set("room-1", DUE_IN)

    assert await claimer.claim_due(limit=10) == []
    claimed = await claim_when_due(claimer)

    assert await redis_ms(clock) >= before_set + 300
    assert [due.key for due in claimed] == ["room-1"]
    assert len(claimed[0].claim) >= 32
    assert await claimer.claim_due(limit=10) == []


async def test_a_claim_that_runs_out_passes_the_key_to_another_claimer_and_voids_the_old_token(
    redis_url: str, make_client: Callable[..., Redis], new_deadlines: Callable[..., Deadlines]
):
    """Spec: DEADLINE-6, DEADLINE-9."""
    client = make_client(redis_url)
    first = new_deadlines(client, claim_for=SHORT_CLAIM)
    second = new_deadlines(make_client(redis_url), claim_for=SHORT_CLAIM)
    await first.set("room-1", timedelta(0))
    (old,) = await claim_when_due(first)
    await until_redis_ms(client, await redis_ms(client) + 300)

    assert await first.extend(old) is False
    (new,) = await claim_when_due(second)

    assert new.key == old.key
    assert new.claim != old.claim
    assert await first.extend(old) is False
    assert await first.done(old) is False
    assert await state_of(client, second, "room-1") is not None
    assert await second.done(new) is True


async def test_a_claim_that_is_extended_keeps_the_key_from_other_claimers(
    redis_url: str, make_client: Callable[..., Redis], new_deadlines: Callable[..., Deadlines]
):
    """Spec: DEADLINE-8."""
    client = make_client(redis_url)
    deadlines = new_deadlines(client, claim_for=timedelta(seconds=30))
    await deadlines.set("room-1", timedelta(0))
    (due,) = await claim_when_due(deadlines)
    before_extend = await redis_ms(client)

    assert await deadlines.extend(due) is True

    state = await state_of(client, deadlines, "room-1")
    assert state is not None
    assert state[0] == "claimed"
    assert state[1] >= before_extend + 30_000
    assert await deadlines.claim_due(limit=10) == []


async def test_claim_due_takes_at_most_the_limit_each_under_a_distinct_token_and_leaves_the_rest(
    redis_url: str, make_client: Callable[..., Redis], new_deadlines: Callable[..., Deadlines]
):
    """Spec: DEADLINE-6."""
    deadlines = new_deadlines(make_client(redis_url))
    keys = [f"room-{number}" for number in range(5)]
    for key in keys:
        await deadlines.set(key, timedelta(0))

    first = await claim_when_due(deadlines, limit=3)
    rest = await deadlines.claim_due(limit=10)

    assert len(first) == 3
    assert len({due.claim for due in first}) == 3
    assert sorted(due.key for due in [*first, *rest]) == keys
    assert len(rest) == 2


@pytest.mark.parametrize(
    "limit",
    [0, -1],
)
async def test_claim_due_without_room_for_a_claim_fails_loud(
    backend: Backend,
    new_deadlines: Callable[..., Deadlines],
    limit: int,
):
    """Spec: DEADLINE-7."""
    deadlines = new_deadlines(backend.new_client())

    with pytest.raises(ValueError, match="limit"):
        await deadlines.claim_due(limit=limit)


async def test_a_claim_whose_reply_is_lost_expires_after_claim_for_and_reaches_a_worker_again(
    proxy: TcpProxy,
    redis_url: str,
    make_client: Callable[..., Redis],
    new_deadlines: Callable[..., Deadlines],
):
    """Spec: DEADLINE-11."""
    client = make_client(redis_url)
    losing = new_deadlines(
        make_client(proxy.url, retry=Retry(NoBackoff(), 0), socket_timeout=0.3),
        claim_for=SHORT_CLAIM,
    )
    other = new_deadlines(client, claim_for=SHORT_CLAIM)
    assert await losing.claim_due(limit=10) == []  # warms the script
    await other.set("room-1", timedelta(0))
    proxy.drop_replies_of_open_connections()

    with pytest.raises(StoreError):
        await losing.claim_due(limit=10)

    state = await state_of(client, other, "room-1")
    assert state is not None
    assert state[0] == "claimed"
    (reclaimed,) = await claim_when_due(other)
    assert reclaimed.key == "room-1"


def _dropped_counts(log_lines: LogStream) -> list[int]:
    lines = log_lines.events("deadline_entry.dropped", logger="tandem.deadlines")
    assert {(line["level"], line["deadline_kind"]) for line in lines} <= {("warning", "work")}
    return [field(line, "dropped_count", int) for line in lines]


@pytest.mark.parametrize(
    "good", [["room-1"], []], ids=["a good key behind them", "nothing else is due"]
)
async def test_claim_due_drops_every_due_key_it_cannot_read_and_returns_what_else_is_due(
    backend: Backend,
    new_deadlines: Callable[..., Deadlines],
    log_lines: LogStream,
    caplog: pytest.LogCaptureFixture,
    good: list[str],
):
    """Spec: DEADLINE-31, DEADLINE-33, LOG-44."""
    deadlines = new_deadlines(backend.new_client())
    client = backend.new_client()
    await seed_due(client, deadlines.keys, *unreadable_entries(16))
    for key in good:
        await deadlines.set(key, timedelta(0))

    claimed = await deadlines.claim_due(limit=8)

    assert [due.key for due in claimed] == good
    assert _dropped_counts(log_lines) == [8, 8]
    assert_no_record_carries(caplog.records, "garbled")
    assert await queued_keys(client, deadlines.keys) == {key.encode() for key in good}


async def test_claim_due_drops_an_unreadable_key_whose_claim_ran_out(
    backend: Backend, new_deadlines: Callable[..., Deadlines], log_lines: LogStream
):
    """Spec: DEADLINE-31, LOG-44."""
    deadlines = new_deadlines(backend.new_client())
    client = backend.new_client()
    (key,) = unreadable_entries(1)
    await client.zadd(deadlines.keys.claimed, {key: 1})
    await client.hset(deadlines.keys.claim, key, "the token of a claimer that is gone")

    assert await deadlines.claim_due(limit=8) == []

    assert _dropped_counts(log_lines) == [1]
    assert await queued_keys(client, deadlines.keys) == set()


async def test_a_drop_that_fails_raises_after_counting_what_was_dropped_and_loses_nothing(
    proxy: TcpProxy,
    proxied_client: Redis,
    redis_url: str,
    make_client: Callable[..., Redis],
    new_deadlines: Callable[..., Deadlines],
    log_lines: LogStream,
):
    """Spec: DEADLINE-31, DEADLINE-34, DEADLINE-11, LOG-44."""
    client = make_client(redis_url)
    claimer = new_deadlines(proxied_client, claim_for=SHORT_CLAIM)
    first, second = unreadable_entries(2)
    # The server loads the claim and the drop script here, so that each is one request below.
    await claimer.claim_due(limit=1)
    await claimer.done(Due("absent", "no token"))
    await seed_due(client, claimer.keys, first, second)
    await claimer.set("room-1", timedelta(0))

    claiming = asyncio.create_task(claimer.claim_due(limit=8))
    await proxy.requests_passed(2)  # the claim and the first drop
    proxy.stall()
    await proxy.requests_stalled()
    proxy.cut()
    with pytest.raises(StoreError):
        await within(claiming)

    assert _dropped_counts(log_lines) == [1]
    assert await queued_keys(client, claimer.keys) == {second, b"room-1"}

    again = await claim_when_due(new_deadlines(client, claim_for=SHORT_CLAIM))

    assert [due.key for due in again] == ["room-1"]
    assert _dropped_counts(log_lines) == [1, 1]
    assert await queued_keys(client, claimer.keys) == {b"room-1"}
