from collections.abc import Callable

import pytest
from logline import Outcome
from logline.testing import LogStream
from redis.asyncio import Redis

from tandem import Slots
from tests.support.slots import POOL

pytestmark = pytest.mark.integration


async def test_a_full_pool_answers_ok_and_no_line_carries_a_pool_or_a_token(
    redis_url: str,
    make_client: Callable[..., Redis],
    new_slots: Callable[..., Slots],
    log_lines: LogStream,
):
    """Spec: LOG-6, LOG-22."""
    slots = new_slots(make_client(redis_url))
    token = await slots.take({POOL: 1})
    assert token is not None
    assert await slots.take({POOL: 1}) is None
    await slots.release(token)
    await slots.release(token)

    takes = log_lines.events("slot_take.ended", logger="tandem.slots")
    releases = log_lines.events("slot_release.ended", logger="tandem.slots")
    assert [line["outcome"] for line in takes + releases] == [Outcome.OK] * 4
    log_lines.assert_no_secret(POOL, logger_prefix="tandem.")
    log_lines.assert_no_secret(token, logger_prefix="tandem.")
