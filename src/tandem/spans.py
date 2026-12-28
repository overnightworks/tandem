"""Spans: the checks and the Redis millisecond form of the `timedelta`s a host passes, and the
`timedelta` of the milliseconds a reply holds."""

from datetime import timedelta
from typing import cast

_MILLISECOND = timedelta(milliseconds=1)


def checked_every(every: timedelta, lasts: timedelta) -> timedelta:
    """Return `every` when it is a positive timedelta below `lasts`, else raise ValueError."""
    if checked_span(every, argument="every") >= lasts:
        raise ValueError(f"every must be below lasts ({lasts}), got {every!r}")
    return every


def checked_span(value: timedelta, *, argument: str) -> timedelta:
    """Return `value` when it is a positive timedelta, else raise ValueError naming the argument."""
    raw = cast(object, value)
    if not isinstance(raw, timedelta) or raw <= timedelta(0):
        raise ValueError(f"{argument} must be a positive timedelta, got {value!r}")
    return raw


def milliseconds(span: timedelta) -> int:
    whole, remainder = divmod(span, _MILLISECOND)
    return whole + bool(remainder)


def readable_span(reply_ms: int) -> timedelta | None:
    """The `timedelta` of a reply's milliseconds, None when they fit none."""
    try:
        return timedelta(milliseconds=reply_ms)
    except OverflowError:
        return None
