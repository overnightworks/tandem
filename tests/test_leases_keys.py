import json
from collections.abc import Callable
from datetime import timedelta

import pytest
from redis.asyncio import Redis

from tandem import Deadlines, Leases
from tandem.keys import deadline_keys, lapse_keys, lease_keys, wake_channel
from tests.support.keys import keys_of
from tests.support.leases import Handled, serving

pytestmark = pytest.mark.integration

LASTS = timedelta(milliseconds=200)


@pytest.mark.parametrize("name", ["epoch", "wake", "d", "l", "lapse"])
async def test_a_family_named_like_a_fixed_key_shares_no_key_and_meets_no_wrongtype(
    redis_url: str,
    make_client: Callable[..., Redis],
    new_leases: Callable[..., Leases],
    new_deadlines: Callable[..., Deadlines],
    key_prefix: str,
    name: str,
):
    """Spec: LAYOUT-2."""
    client = make_client(redis_url)
    leases = new_leases(client, family=name, lasts=LASTS)
    deadlines = new_deadlines(client, kind=name)
    lease = lease_keys(key_prefix, name)
    own = {
        lease.epoch,
        lease.expiry,
        lease.generation,
        *vars(lapse_keys(key_prefix, name)).values(),
    }
    others = {*vars(deadline_keys(key_prefix, name)).values(), wake_channel(key_prefix)}

    await deadlines.set("room-1", timedelta(0))
    await leases.renew("pod-a")
    handled = Handled()
    async with serving(leases, handled):
        await handled.received()
    claimed = await deadlines.claim_due(limit=1)

    assert own.isdisjoint(others)
    assert [due.key for due in claimed] == ["room-1"]


async def test_a_renewed_lease_leaves_its_expiry_generation_and_epoch_and_a_lapse_its_queue(
    redis_url: str,
    make_client: Callable[..., Redis],
    new_leases: Callable[..., Leases],
    observer: Redis,
    key_prefix: str,
):
    """Spec: LAYOUT-1."""
    leases = new_leases(make_client(redis_url), family="owner", lasts=LASTS)
    keys = lease_keys(key_prefix, "owner")
    queue = set(vars(lapse_keys(key_prefix, "owner")).values())

    await leases.renew("pod-a")
    after_renew = await keys_of(observer, key_prefix)
    handled = Handled(hold=True)
    async with serving(leases, handled):
        await handled.received()
        while_claimed = await keys_of(observer, key_prefix)
        handled.release()

    assert after_renew == {keys.epoch, keys.expiry, keys.generation}
    assert while_claimed <= {keys.epoch, keys.expiry, keys.generation} | queue
    assert while_claimed & queue


@pytest.mark.parametrize(
    ("argument", "value"),
    [
        ("key_prefix", "Upper"),
        ("key_prefix", "with:colon"),
        ("key_prefix", ""),
        ("family", "Upper"),
        ("family", "with:colon"),
        ("family", "-leading-dash"),
        ("family", ""),
    ],
)
def test_a_prefix_or_family_that_is_no_segment_fails_at_construction_naming_the_argument(
    make_client: Callable[..., Redis], redis_url: str, argument: str, value: str
):
    """Spec: LEASE-1."""
    arguments = {"key_prefix": "skat", "family": "owner"}
    client = make_client(redis_url)
    span = timedelta(seconds=30)

    with pytest.raises(ValueError, match=argument):
        Leases(client, lasts=span, claim_for=span, **{**arguments, argument: value})


def test_a_prefix_read_from_configuration_as_a_number_fails_at_construction(
    make_client: Callable[..., Redis], redis_url: str
):
    """Spec: LEASE-1."""
    configured = "5"
    client = make_client(redis_url)
    span = timedelta(seconds=30)

    with pytest.raises(ValueError, match="key_prefix"):
        Leases(
            client,
            key_prefix=json.loads(configured),
            family="owner",
            lasts=span,
            claim_for=span,
        )


@pytest.mark.parametrize(
    ("argument", "value"),
    [
        ("lasts", timedelta(0)),
        ("lasts", timedelta(seconds=-1)),
        ("lasts", 30),
        ("claim_for", timedelta(0)),
        ("claim_for", timedelta(seconds=-1)),
        ("claim_for", 30),
    ],
)
def test_a_lasts_or_claim_for_that_is_no_positive_timedelta_fails_loud(
    make_client: Callable[..., Redis],
    new_leases: Callable[..., Leases],
    redis_url: str,
    argument: str,
    value: object,
):
    """Spec: LEASE-2."""
    options = {"lasts": timedelta(seconds=30), "claim_for": timedelta(seconds=30)}
    client = make_client(redis_url)

    with pytest.raises(ValueError, match=argument):
        new_leases(client, **{**options, argument: value})


@pytest.mark.parametrize(
    "every",
    [timedelta(0), timedelta(seconds=-1), timedelta(seconds=30), timedelta(seconds=31)],
)
def test_an_every_that_is_not_positive_or_not_below_lasts_fails_loud(
    make_client: Callable[..., Redis],
    new_leases: Callable[..., Leases],
    redis_url: str,
    every: timedelta,
):
    """Spec: LEASE-13."""
    leases = new_leases(make_client(redis_url), lasts=timedelta(seconds=30))

    with pytest.raises(ValueError, match="every"):
        leases.kept("pod-a", every=every)


@pytest.mark.parametrize("configured", [pytest.param("5", id="every-read-as-a-number")])
def test_an_every_read_from_configuration_that_is_no_timedelta_fails_loud(
    make_client: Callable[..., Redis],
    new_leases: Callable[..., Leases],
    redis_url: str,
    configured: str,
):
    """Spec: LEASE-13."""
    leases = new_leases(make_client(redis_url), lasts=timedelta(seconds=30))

    with pytest.raises(ValueError, match="every"):
        leases.kept("pod-a", every=json.loads(configured))
