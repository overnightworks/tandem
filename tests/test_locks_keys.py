import json
from collections.abc import Callable
from datetime import timedelta

import pytest
from redis.asyncio import Redis

from tandem import Deadlines, Leases, Locks, Slots
from tandem.keys import deadline_keys, lapse_keys, lease_keys, lock_keys, wake_channel
from tests.support.backends import Backend
from tests.support.keys import keys_of
from tests.support.locks import expiry_of
from tests.support.strings import ANY_STRINGS

pytestmark = pytest.mark.integration


@pytest.mark.parametrize("name", ["x", "epoch", "wake", "d", "l", "lock", "expiry", "generation"])
async def test_a_family_named_like_a_lease_family_or_a_fixed_key_shares_no_key_and_no_type(
    redis_url: str,
    make_client: Callable[..., Redis],
    new_locks: Callable[..., Locks],
    new_leases: Callable[..., Leases],
    new_deadlines: Callable[..., Deadlines],
    observer: Redis,
    key_prefix: str,
    name: str,
):
    """Spec: LAYOUT-4."""
    client = make_client(redis_url)
    locks = new_locks(client, family=name)
    leases = new_leases(client, family=name)
    deadlines = new_deadlines(client, kind=name)
    lease = lease_keys(key_prefix, name)
    lock = lock_keys(key_prefix, name)
    others = {
        lease.expiry,
        lease.generation,
        *vars(lapse_keys(key_prefix, name)).values(),
        *vars(deadline_keys(key_prefix, name)).values(),
        wake_channel(key_prefix),
    }

    generation = await locks.acquire("pod-a")
    expiry = await expiry_of(observer, key_prefix, "pod-a", name)
    await leases.renew("pod-a")
    await deadlines.set("pod-a", timedelta(0))

    assert {lock.expiry, lock.generation}.isdisjoint(others)
    assert lock.epoch == lease.epoch
    assert (await locks.state("pod-a")).generation == generation
    assert await expiry_of(observer, key_prefix, "pod-a", name) == expiry


@pytest.mark.parametrize(
    ("argument", "value"),
    [
        pytest.param("key_prefix", "Upper", id="prefix-with-uppercase"),
        pytest.param("key_prefix", "with:colon", id="prefix-with-colon"),
        pytest.param("key_prefix", "", id="prefix-empty"),
        pytest.param("family", "Upper", id="family-with-uppercase"),
        pytest.param("family", "with:colon", id="family-with-colon"),
        pytest.param("family", "-leading-dash", id="family-with-leading-dash"),
        pytest.param("family", "", id="family-empty"),
        pytest.param("lasts", timedelta(0), id="lasts-zero"),
        pytest.param("lasts", timedelta(seconds=-1), id="lasts-negative"),
    ],
)
@pytest.mark.parametrize("structure", [Locks, Slots], ids=["locks", "slots"])
def test_a_prefix_a_family_or_lasts_that_is_invalid_fails_at_construction_naming_the_argument(
    make_client: Callable[..., Redis],
    redis_url: str,
    structure: type[Locks | Slots],
    argument: str,
    value: str | timedelta,
):
    """Spec: LOCK-1, SLOT-1."""
    client = make_client(redis_url)
    key_prefix = value if argument == "key_prefix" and isinstance(value, str) else "skat"
    family = value if argument == "family" and isinstance(value, str) else "gpu"
    lasts = value if argument == "lasts" and isinstance(value, timedelta) else timedelta(seconds=30)

    with pytest.raises(ValueError, match=argument):
        structure(client, key_prefix=key_prefix, family=family, lasts=lasts)


@pytest.mark.parametrize("structure", [Locks, Slots], ids=["locks", "slots"])
def test_a_lasts_read_from_configuration_that_is_no_timedelta_fails_at_construction(
    make_client: Callable[..., Redis], redis_url: str, structure: type[Locks | Slots]
):
    """Spec: LOCK-1, SLOT-1."""
    configured = "30"
    client = make_client(redis_url)

    with pytest.raises(ValueError, match="lasts"):
        structure(client, key_prefix="skat", family="gpu", lasts=json.loads(configured))


@pytest.mark.parametrize("name", ANY_STRINGS)
async def test_a_name_may_be_any_string_and_is_never_a_key_segment(
    name: str,
    backend: Backend,
    new_locks: Callable[..., Locks],
    observer: Redis,
    key_prefix: str,
):
    """Spec: LOCK-2, LAYOUT-3, LAYOUT-5."""
    locks = new_locks(backend.new_client())
    keys = lock_keys(key_prefix, "gpu")

    generation = await locks.acquire(name)

    assert generation is not None
    assert (await locks.state(name)).generation == generation
    assert await keys_of(observer, key_prefix) == {keys.epoch, keys.expiry, keys.generation}
