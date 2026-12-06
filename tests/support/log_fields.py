"""A field of a captured log line at its type, which `LogLine`'s `object` values do not carry."""

from logline.testing import LogLine


def field[T](line: LogLine, key: str, kind: type[T]) -> T:
    value = line[key]
    assert isinstance(value, kind), f"{key} is {type(value).__name__}, not {kind.__name__}"
    return value
