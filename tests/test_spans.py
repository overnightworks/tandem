from datetime import timedelta

import pytest

from tandem.spans import milliseconds, readable_span


@pytest.mark.parametrize(
    ("span", "expected"),
    [
        pytest.param(timedelta(microseconds=1), 1, id="a-sub-millisecond-span-rounds-up"),
        pytest.param(timedelta(milliseconds=1, microseconds=1), 2, id="a-fraction-rounds-up"),
        pytest.param(timedelta(seconds=2), 2000, id="a-whole-span-is-exact"),
    ],
)
def test_milliseconds_rounds_a_span_up_to_whole_milliseconds(span: timedelta, expected: int):
    """Spec: LUA-10."""
    assert milliseconds(span) == expected


@pytest.mark.parametrize(
    ("reply_ms", "expected"),
    [
        pytest.param(2000, timedelta(seconds=2), id="a-reply-that-fits"),
        pytest.param(10**17, None, id="beyond-the-longest-span"),
        pytest.param(-(2**63), None, id="what-an-infinite-score-becomes"),
    ],
)
def test_readable_span_is_none_for_milliseconds_that_fit_no_timedelta(
    reply_ms: int, expected: timedelta | None
):
    """Spec: LEASE-28, LOCK-25."""
    assert readable_span(reply_ms) == expected
