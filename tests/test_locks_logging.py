from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any

import pytest
from logline import Outcome
from logline.testing import LogStream
from redis.asyncio import Redis

from tandem import Locks, Slots, StoreError
from tests.support.slots import POOL

pytestmark = pytest.mark.integration


@dataclass(frozen=True)
class _Structure:
    pick: Callable[[Callable[..., Locks], Callable[..., Slots]], Callable[..., Any]]
    logger: str
    family_field: str


_LOCKS = _Structure(lambda new_locks, new_slots: new_locks, "tandem.locks", "lock_family")
_SLOTS = _Structure(lambda new_locks, new_slots: new_slots, "tandem.slots", "slot_family")


@dataclass(frozen=True)
class _Call:
    structure: _Structure
    invoke: Callable[[Any], Awaitable[object]]


_CALLS = {
    "lock_acquisition.ended": _Call(_LOCKS, lambda locks: locks.acquire("job")),
    "lock_extension.ended": _Call(_LOCKS, lambda locks: locks.extend("job", "any generation")),
    "lock_release.ended": _Call(_LOCKS, lambda locks: locks.release("job", "any generation")),
    "lock_state_read.ended": _Call(_LOCKS, lambda locks: locks.state("job")),
    "slot_take.ended": _Call(_SLOTS, lambda slots: slots.take({POOL: 1})),
    "slot_release.ended": _Call(_SLOTS, lambda slots: slots.release("any token")),
}


@pytest.mark.parametrize("event", _CALLS)
async def test_every_lock_or_slot_call_writes_one_line_with_its_outcome(
    event: str,
    url_denying: Callable[[str], Awaitable[str]],
    redis_url: str,
    make_client: Callable[..., Redis],
    new_locks: Callable[..., Locks],
    new_slots: Callable[..., Slots],
    log_lines: LogStream,
):
    """Spec: LOG-5, LOG-6."""
    case = _CALLS[event]
    new_structure: Callable[..., Any] = case.structure.pick(new_locks, new_slots)
    refused = new_structure(make_client(await url_denying("evalsha")))

    await case.invoke(new_structure(make_client(redis_url)))
    with pytest.raises(StoreError):
        await case.invoke(refused)

    done, failed = log_lines.events(event, logger=case.structure.logger)
    assert done["level"] == "info"
    assert done["outcome"] == Outcome.OK
    assert failed["level"] == "error"
    assert failed["outcome"] == Outcome.FAILED
    assert "unreadable_count" not in done
    assert failed["error_type"] == StoreError.__name__
    assert done[case.structure.family_field] == failed[case.structure.family_field]
