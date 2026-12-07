"""The one error tandem raises for a Redis that refused or timed out, and the loops' back-off."""

from enum import StrEnum

BACKOFF_FIRST_SECONDS = 0.5
BACKOFF_CAP_SECONDS = 5.0


class StoreError(Exception):
    """Redis refused a command or did not answer in time; the cause is chained.

    `outage` tells a lost connection or a timeout from a refusal (rejected credentials, a missing
    right, an error reply). Both can heal, so the serving loops and the keepers ride either out.
    """

    def __init__(self, message: str, *, outage: bool = False) -> None:
        super().__init__(message)
        self.outage = outage


class FailureReason(StrEnum):
    """The `reason` of a log line about a failed Redis call: the two kinds `StoreError` tells."""

    OUTAGE = "outage"
    REFUSED = "refused"


def failure_reason(error: StoreError) -> FailureReason:
    return FailureReason.OUTAGE if error.outage else FailureReason.REFUSED


def next_backoff(seconds: float) -> float:
    """The wait after `seconds`: doubled, up to the cap."""
    return min(seconds * 2, BACKOFF_CAP_SECONDS)


class Backoff:
    """The back-off schedule of one loop: delays double from the first up to the cap."""

    def __init__(self) -> None:
        self._delay = BACKOFF_FIRST_SECONDS
        self._advanced = False

    def next_delay(self) -> float:
        """The seconds to wait now; the delay after it is doubled, up to the cap."""
        if self._advanced:
            self._delay = next_backoff(self._delay)
        self._advanced = True
        return self._delay

    def reset(self) -> None:
        """Start again at the first delay."""
        self._delay = BACKOFF_FIRST_SECONDS
        self._advanced = False
