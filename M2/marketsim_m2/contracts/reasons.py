"""The same closed vocabulary and priority order as M1 (Dataset Description §4).

An enum defines allowed names, not which checks can run on an unreadable record.
T3 routes structure failures; M1 still chooses the reason for readable batch bars.
"""
from enum import Enum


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
