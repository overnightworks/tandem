import asyncio
from collections.abc import Callable
from datetime import timedelta

import pytest
from logline.testing import LogStream
from redis.asyncio import Redis
from redis.asyncio.retry import Retry
from redis.backoff import NoBackoff

from tandem import Leases, Liveness, Renewal, Roster
from tandem.keys import lease_keys
from tests.support.backends import Backend
from tests.support.deadlines import redis_ms, until_redis_ms
from tests.support.leases import Handled, liveness_of, serving, stored_holds, until_gone
from tests.support.log_fields import assert_no_record_carries
from tests.support.proxy import TcpProxy
from tests.support.strings import ANY_STRINGS
from tests.support.waiting import until

pytestmark = pytest.mark.integration

LASTS = timedelta(milliseconds=300)
ENDING_LASTS = timedelta(seconds=2)


async def test_concurrent_renewals_of_one_absent_holder_start_exactly_one_lease(
    backend: Backend, new_leases: Callable[..., Leases]
):
    """Spec: LEASE-5."""
    pods = [new_leases(backend.new_client()) for _ in range(8)]

    renewals = await asyncio.gather(*(pod.renew("pod-a") for pod in pods))

    assert sum(renewal.started for renewal in renewals) == 1
    assert len({renewal.generation for renewal in renewals}) == 1
    assert len(renewals[0].generation) >= 32


async def test_a_renewal_of_a_live_lease_keeps_its_generation_and_reads_alive(
    backend: Backend, new_leases: Callable[..., Leases]
):
    """Spec: LEASE-4."""
    leases = new_leases(backend.new_client())

    first = await leases.renew("pod-a")
    second = await leases.renew("pod-a")

    assert first.started is True
    assert second == Renewal(started=False, generation=first.generation)
    assert await liveness_of(leases, "pod-a") is Liveness.ALIVE


async def test_the_state_of_no_holder_is_empty_without_a_round_trip(
    make_client: Callable[..., Redis], new_leases: Callable[..., Leases]
):
    """Spec: LEASE-9."""
    nowhere = make_client("redis://127.0.0.1:1")

    assert await new_leases(nowhere).state([]) == {}


async def test_a_lapse_that_serve_lapses_claimed_reads_gone_and_a_renewal_starts_a_new_generation(
    backend: Backend, new_leases: Callable[..., Leases]
):
    """Spec: LEASE-5, LEASE-21."""
    client = backend.new_client()
    leases = new_leases(client, lasts=LASTS)
    old = await leases.renew("pod-a")
    handled = Handled(hold=True)

    async with serving(leases, handled):
        (lapse,) = await handled.received()
        assert await liveness_of(leases, "pod-a") is Liveness.GONE
        renewal = await leases.renew("pod-a")
        assert await liveness_of(leases, "pod-a") is Liveness.ALIVE
        handled.release()

    assert lapse.generation == old.generation
    assert lapse.holder == "pod-a"
    assert renewal.started is True
    assert renewal.generation != old.generation


async def test_ending_the_current_generation_removes_the_lease_and_a_stale_one_changes_nothing(
    backend: Backend, new_leases: Callable[..., Leases]
):
    """Spec: LEASE-6."""
    leases = new_leases(backend.new_client(), lasts=ENDING_LASTS)
    first = await leases.renew("pod-a")
    handled = Handled()

    assert await leases.end("pod-a", first.generation) is True
    await until_gone(leases, "pod-a")
    second = await leases.renew("pod-a")
    assert second.started is True
    assert await leases.end("pod-a", first.generation) is False

    assert await liveness_of(leases, "pod-a") is Liveness.ALIVE
    assert await leases.renew("pod-a") == Renewal(started=False, generation=second.generation)
    async with serving(leases, handled):
        (lapse,) = await handled.received()
    assert (lapse.holder, lapse.generation) == ("pod-a", first.generation)


async def test_an_expired_lease_reaches_a_handler_once_and_a_renewal_after_it_starts_again(
    backend: Backend, new_leases: Callable[..., Leases]
):
    """Spec: LEASE-5, LEASE-16."""
    client = backend.new_client()
    leases = new_leases(client, lasts=LASTS)
    old = await leases.renew("pod-a")
    await until_redis_ms(client, await redis_ms(client) + 300)

    await until_gone(leases, "pod-a")
    renewal = await leases.renew("pod-a")
    handled = Handled()
    async with serving(leases, handled):
        (lapse,) = await handled.received()

    assert renewal.started is True
    assert renewal.generation != old.generation
    assert lapse.generation == old.generation


async def test_end_drops_the_holder_from_the_generation_record(
    backend: Backend,
    observer: Redis,
    new_leases: Callable[..., Leases],
    key_prefix: str,
):
    """Spec: LEASE-6."""
    leases = new_leases(backend.new_client(), lasts=timedelta(seconds=30))
    generations = lease_keys(key_prefix, "owner").generation
    ended = await leases.renew("pod-ended")
    await leases.renew("pod-kept")

    assert await leases.end("pod-ended", ended.generation) is True

    assert not await observer.hexists(generations, "pod-ended")
    assert await observer.hexists(generations, "pod-kept")


async def test_the_sweep_drops_a_lapsed_holder_from_the_generation_record(
    backend: Backend,
    observer: Redis,
    new_leases: Callable[..., Leases],
    key_prefix: str,
):
    """Spec: LEASE-16."""
    leases = new_leases(backend.new_client(), lasts=LASTS)
    generations = lease_keys(key_prefix, "owner").generation
    await leases.renew("pod-lapsed")
    await until_gone(leases, "pod-lapsed")

    async def swept() -> bool:
        return await observer.hlen(generations) == 0

    async with serving(leases, Handled()):
        await until(swept)


@pytest.mark.parametrize("holder", ANY_STRINGS)
async def test_a_holder_may_be_any_string(
    holder: str,
    backend: Backend,
    new_leases: Callable[..., Leases],
):
    """Spec: LEASE-3."""
    leases = new_leases(backend.new_client())

    renewal = await leases.renew(holder)

    assert renewal.started is True
    assert await liveness_of(leases, holder) is Liveness.ALIVE


async def test_a_renewal_whose_reply_is_lost_still_reads_as_the_start_it_was(
    proxy: TcpProxy,
    redis_url: str,
    make_client: Callable[..., Redis],
    new_leases: Callable[..., Leases],
):
    """Spec: LEASE-22."""
    direct = new_leases(make_client(redis_url))
    retrying = new_leases(make_client(proxy.url, retry=Retry(NoBackoff(), 3), socket_timeout=0.3))
    # A cold script loses its reply as NOSCRIPT, before anything ran; the warm-up loads it.
    await retrying.renew("warm-up")
    proxy.drop_replies_of_open_connections()

    renewal = await retrying.renew("pod-a")

    assert renewal.started is True
    assert (await direct.state(["pod-a"]))["pod-a"].generation == renewal.generation


async def test_live_reads_the_renewed_holders_settled_and_drops_an_ended_one(
    backend: Backend, new_leases: Callable[..., Leases], settled_epoch: None
):
    """Spec: LEASE-10."""
    leases = new_leases(backend.new_client(), lasts=ENDING_LASTS)
    await leases.renew("pod-a")
    renewal = await leases.renew("pod-b")

    assert await leases.live() == Roster(holders=frozenset({"pod-a", "pod-b"}), settled=True)

    await leases.end("pod-b", renewal.generation)

    assert await leases.live() == Roster(holders=frozenset({"pod-a"}), settled=True)


async def test_live_leaves_out_a_holder_that_is_not_text_and_names_the_rest(
    backend: Backend,
    new_leases: Callable[..., Leases],
    settled_epoch: None,
    key_prefix: str,
    log_lines: LogStream,
    caplog: pytest.LogCaptureFixture,
):
    """Spec: LEASE-29, LOG-4."""
    client = backend.new_client()
    leases = new_leases(backend.new_client())
    await leases.renew("pod-a")
    keys = lease_keys(key_prefix, "owner")
    for holder in (b"\xffgarbled-a", b"\xffgarbled-b"):
        await client.zadd(keys.expiry, {holder: 1e17})
        await client.hset(keys.generation, holder, "a-generation")
    before = await stored_holds(client, keys)

    assert await leases.live() == Roster(holders=frozenset({"pod-a"}), settled=True)

    (line,) = log_lines.events("lease_roster_read.ended", logger="tandem.leases")
    assert (line["level"], line["outcome"], line["unreadable_count"]) == ("warning", "ok", 2)
    assert_no_record_carries(caplog.records, "garbled")
    assert await stored_holds(client, keys) == before
