from collections.abc import Callable

from logline import Outcome
from redis.asyncio import Redis

from tandem import Slots
from tests.support.logs import LogLines
from tests.support.slots import POOL


async def test_a_full_pool_answers_ok_and_no_line_carries_a_pool_or_a_token(
    redis_url: str,
    make_client: Callable[..., Redis],
    new_slots: Callable[..., Slots],
    log_lines: LogLines,
):
    """Spec: LOG-6, LOG-22."""
    slots = new_slots(make_client(redis_url))
    token = await slots.take({POOL: 1})
    assert token is not None
    assert await slots.take({POOL: 1}) is None
    await slots.release(token)
    await slots.release(token)

    takes = log_lines.of("slot_take.ended", "tandem.slots")
    releases = log_lines.of("slot_release.ended", "tandem.slots")
    assert [line["outcome"] for line in takes + releases] == [Outcome.OK] * 4
    log_lines.assert_none_holds(POOL)
    log_lines.assert_none_holds(token)
