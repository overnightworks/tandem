from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any

import pytest
from logline import Outcome
from redis.asyncio import Redis

from tandem import Locks, Slots, StoreError
from tests.support.logs import LogLines
from tests.support.slots import POOL


@dataclass(frozen=True)
class _Call:
    structure: str  # the fixture that builds the locks or slots
    logger: str
    family_field: str
    invoke: Callable[[Any], Awaitable[object]]


_CALLS = {
    "lock_acquisition.ended": _Call(
        "new_locks", "tandem.locks", "lock_family", lambda locks: locks.acquire("job")
    ),
    "lock_extension.ended": _Call(
        "new_locks",
        "tandem.locks",
        "lock_family",
        lambda locks: locks.extend("job", "any generation"),
    ),
    "lock_release.ended": _Call(
        "new_locks",
        "tandem.locks",
        "lock_family",
        lambda locks: locks.release("job", "any generation"),
    ),
    "lock_state_read.ended": _Call(
        "new_locks", "tandem.locks", "lock_family", lambda locks: locks.state("job")
    ),
    "slot_take.ended": _Call(
        "new_slots", "tandem.slots", "slot_family", lambda slots: slots.take({POOL: 1})
    ),
    "slot_release.ended": _Call(
        "new_slots", "tandem.slots", "slot_family", lambda slots: slots.release("any token")
    ),
}


@pytest.mark.parametrize("event", _CALLS)
async def test_every_lock_or_slot_call_writes_one_line_with_its_outcome(
    event: str,
    url_denying: Callable[[str], Awaitable[str]],
    redis_url: str,
    make_client: Callable[..., Redis],
    new_locks: Callable[..., Locks],
    new_slots: Callable[..., Slots],
    log_lines: LogLines,
):
    """Spec: LOG-5, LOG-6."""
    case = _CALLS[event]
    new_structure: Callable[..., Any] = {"new_locks": new_locks, "new_slots": new_slots}[
        case.structure
    ]
    refused = new_structure(make_client(await url_denying("evalsha")))

    await case.invoke(new_structure(make_client(redis_url)))
    with pytest.raises(StoreError):
        await case.invoke(refused)

    done, failed = log_lines.of(event, case.logger)
    assert done["level"] == "info"
    assert done["outcome"] == Outcome.OK
    assert failed["level"] == "error"
    assert failed["outcome"] == Outcome.FAILED
    assert failed["error_type"] == StoreError.__name__
    assert done[case.family_field] == failed[case.family_field]
