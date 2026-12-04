import pytest

from tandem.errors import BACKOFF_CAP_SECONDS, BACKOFF_FIRST_SECONDS, next_backoff


@pytest.mark.parametrize(
    ("delay", "expected"),
    [
        pytest.param(
            BACKOFF_FIRST_SECONDS, 2 * BACKOFF_FIRST_SECONDS, id="below half the cap doubles"
        ),
        pytest.param(BACKOFF_CAP_SECONDS / 2, BACKOFF_CAP_SECONDS, id="half the cap gives the cap"),
        pytest.param(
            BACKOFF_CAP_SECONDS * 3 / 4, BACKOFF_CAP_SECONDS, id="above half the cap gives the cap"
        ),
        pytest.param(BACKOFF_CAP_SECONDS, BACKOFF_CAP_SECONDS, id="the cap stays"),
    ],
)
def test_the_wait_after_a_delay_doubles_it_up_to_the_cap(delay: float, expected: float):
    """Spec: WAKE-26."""
    assert next_backoff(delay) == expected
