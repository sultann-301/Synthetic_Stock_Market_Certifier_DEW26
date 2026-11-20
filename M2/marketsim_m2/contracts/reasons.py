"""The same closed vocabulary and priority order as M1 (Dataset Description §4).

An enum defines allowed names, not which checks can run on an unreadable record.
T3 routes structure failures (door_reason); M1 still chooses the reason for readable batch bars.
"""
from enum import Enum
from typing import Iterable


class RejectReason(str, Enum):
    DUPLICATE_BAR = "DUPLICATE_BAR"
    UNKNOWN_SYMBOL = "UNKNOWN_SYMBOL"
    UNKNOWN_RUN = "UNKNOWN_RUN"
    MALFORMED_TIMESTAMP = "MALFORMED_TIMESTAMP"
    OUTSIDE_SESSION = "OUTSIDE_SESSION"
    INVALID_OHLC = "INVALID_OHLC"
    INVALID_NUMERIC_RANGE = "INVALID_NUMERIC_RANGE"
    MISSING_REQUIRED_FIELD = "MISSING_REQUIRED_FIELD"
    LATE_BEYOND_WATERMARK = "LATE_BEYOND_WATERMARK"
    UNPARSEABLE_RECORD = "UNPARSEABLE_RECORD"
    SCHEMA_VIOLATION = "SCHEMA_VIOLATION"


REJECT_PRIORITY = tuple(RejectReason)

# Pydantic error types that are about a key, not about its value: an omitted key ("missing") or
# an unknown one ("extra_forbidden"). Their input is never read as an empty value.
KEY_ERRORS = {"missing", "extra_forbidden"}


def is_empty_value(error: dict) -> bool:
    """True when the key is present but its value is empty: '' (CSV) or null (JSON, Parquet)."""
    return error["type"] not in KEY_ERRORS and error.get("input") in ("", None)


def door_reason(errors: Iterable[dict]) -> RejectReason:
    """One reason for a record that failed its T2 model at the door (decision M2-T3-3).

    `errors` is pydantic's ValidationError.errors(). A required value that is empty is
    MISSING_REQUIRED_FIELD: M1's null policy says a value is missing only when it is empty, so
    text such as "N/A" is not missing. Every other problem is SCHEMA_VIOLATION: an omitted or
    unknown key, a wrong type ("N/A" where a number belongs), a value outside its allowed set, or
    a nested object of the wrong shape. When a record has several problems, the reason that comes
    first in the §4 order wins. Text that is not JSON never reaches a model: the reader gives it
    UNPARSEABLE_RECORD (marketsim_m2.readers.check_json_text).
    """
    reasons = {
        RejectReason.MISSING_REQUIRED_FIELD if is_empty_value(error) else RejectReason.SCHEMA_VIOLATION
        for error in errors
    }
    assert reasons, "a ValidationError always lists at least one problem"
    return min(reasons, key=REJECT_PRIORITY.index)
