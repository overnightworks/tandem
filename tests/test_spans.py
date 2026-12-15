from datetime import timedelta

import pytest

from tandem.spans import milliseconds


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
