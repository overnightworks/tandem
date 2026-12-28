"""What a test reads of the log: a captured line's field at its type, which `LogLine`'s `object`
values do not carry, and what tandem's records hold beyond that line."""

import logging
from collections.abc import Iterable

from logline.testing import LogLine


def assert_no_record_carries(records: Iterable[logging.LogRecord], text: str) -> None:
    """Fail if a record of tandem's shows `text` in anything it holds: a host's own handler gets
    every `extra` field, also one that logline's JSON line leaves out. `pathname` names the
    checkout, so it is not searched."""
    written = [record for record in records if record.name.startswith("tandem.")]
    assert written, "no record of tandem's was captured"
    for record in written:
        held = {name: value for name, value in vars(record).items() if name != "pathname"}
        assert text not in repr(held), f"{record.name} {record.msg} carries {text!r}"


def field[T](line: LogLine, key: str, kind: type[T]) -> T:
    value = line[key]
    assert isinstance(value, kind), f"{key} is {type(value).__name__}, not {kind.__name__}"
    return value
