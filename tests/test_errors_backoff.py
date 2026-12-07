import pytest

from tandem.errors import BACKOFF_CAP_SECONDS, BACKOFF_FIRST_SECONDS, Backoff, next_backoff

pytestmark = pytest.mark.integration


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


def _delays(backoff: Backoff, count: int) -> list[float]:
    return [backoff.next_delay() for _ in range(count)]


_FIRST_RUN = [
    BACKOFF_FIRST_SECONDS,
    2 * BACKOFF_FIRST_SECONDS,
    4 * BACKOFF_FIRST_SECONDS,
    8 * BACKOFF_FIRST_SECONDS,
    BACKOFF_CAP_SECONDS,
    BACKOFF_CAP_SECONDS,
]


def test_the_delays_of_one_schedule_double_up_to_the_cap_and_stay():
    """Spec: WAKE-26, DEADLINE-25, LEASE-20."""
    assert _delays(Backoff(), len(_FIRST_RUN)) == _FIRST_RUN


@pytest.mark.parametrize(
    "delays_before_reset",
    [pytest.param(1, id="after one delay"), pytest.param(len(_FIRST_RUN), id="after the cap")],
)
def test_a_reset_restarts_the_schedule_at_the_first_delay(delays_before_reset: int):
    """Spec: WAKE-26, DEADLINE-25, LEASE-20."""
    backoff = Backoff()
    _delays(backoff, delays_before_reset)
    backoff.reset()
    assert _delays(backoff, len(_FIRST_RUN)) == _FIRST_RUN
