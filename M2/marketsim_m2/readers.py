"""T3: the door. Every record of every batch file is checked by its T2 model as it is read.

Each file is read in its own format, record by record, without changing anything: CSV with the
csv module (every value stays text), JSON with json (nested objects stay nested, so the run
model sees the tree before M1 flattens it), Parquet in batches with pyarrow. Each record goes
through its Pydantic model. A record that fails gets one reason (contracts.reasons.door_reason)
and becomes a quarantine row with the columns of M1's rejects table, so T9 loads both into
fact_rejected_record. Nothing is dropped silently.

Quarantine or halt (decision M2-T3-4): a failure in a reference file (calendar, symbols, symbol
history, runs) stops the pipeline, because every bar depends on those files; a failure in a
record file (events, vendor, bars) quarantines that one record and the rest carries on. A file
whose structure is wrong as a whole (a wrong CSV header, events.json without its events list)
stops the pipeline whatever its kind.

The door checks shape only (decision M2-T2-3): business rules such as high below low, a negative
volume or a duplicate stay with M1's cleaning, which reads the file next and skips only the rows
quarantined here (admitted).
"""
import csv
import functools
import json
import time
from collections import Counter
from dataclasses import dataclass
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow.parquet as pq
from pydantic import TypeAdapter, ValidationError

from marketsim_m2 import config
from marketsim_m2.contracts import ContractHalt
from marketsim_m2.contracts.reasons import REJECT_PRIORITY, RejectReason, door_reason
from marketsim_m2.contracts.records import (
    EVENT_ADAPTER, BarRecord, CalendarRecord, SimRunRecord, SymbolHistoryRecord, SymbolRecord, VendorDailyRecord,
)

REJECT_COLUMNS = ["source_file", "source_row", "reject_reason", "reject_detail", "run_id", "ticker", "raw_payload"]
BAR_BATCH_ROWS = 200_000  # decision M2-T3-6: M1's slice size; keeps memory flat
DETAIL_CHARS = 500
HALT, QUARANTINE = "halt", "quarantine"


class DoorHalt(ContractHalt):
    """A file broke its contract at the door in a way that makes every later step wrong: the pipeline stops."""


@dataclass
class DoorResult:
    """What the door saw in one file: how many records, and the ones it quarantined."""

    source_file: str
    on_failure: str  # HALT or QUARANTINE
    records: int
    quarantine: pd.DataFrame  # REJECT_COLUMNS, one row per refused record
    seconds: float

    @property
    def passed(self) -> int:
        return self.records - len(self.quarantine)

    def report_row(self) -> dict:
        counts = Counter(self.quarantine["reject_reason"])
        reasons = "|".join(f"{reason.value}={counts[reason.value]}" for reason in REJECT_PRIORITY if counts[reason.value])
        return {"source_file": self.source_file, "on_failure": self.on_failure, "records": self.records,
                "passed": self.passed, "quarantined": len(self.quarantine), "reasons": reasons}


# --- one record -----------------------------------------------------------------------------

@functools.lru_cache(maxsize=None)
def _validator(model):
    """A function that checks one record against a model (or an existing TypeAdapter); built once per model."""
    adapter = model if isinstance(model, TypeAdapter) else TypeAdapter(model)
    return adapter.validate_python


def door_detail(errors: list) -> str:
    """Pydantic's problems in one line, for reject_detail: 'close: Input should be a valid number'."""
    text = "; ".join(f"{'.'.join(str(part) for part in error['loc']) or 'record'}: {error['msg']}" for error in errors)
    return text[:DETAIL_CHARS]


def _json_default(value):
    """JSON for values the json module cannot write, such as Parquet's timestamps (ISO text)."""
    return value.isoformat() if hasattr(value, "isoformat") else str(value)


def payload_text(record) -> str:
    """The record as delivered, as text: the raw_payload of a quarantine row."""
    if isinstance(record, (str, bytes)):
        return record.decode("utf-8", errors="replace") if isinstance(record, bytes) else record
    return json.dumps(record, ensure_ascii=False, default=_json_default)


def _text_or_none(value):
    return value if isinstance(value, str) else None


def _identity(record) -> tuple:
    """run_id and ticker of a record, where it has them, for the quarantine row."""
    if not isinstance(record, dict):
        return None, None
    ticker = record.get("ticker")
    if ticker is None and isinstance(record.get("security"), dict):
        ticker = record["security"].get("ticker")
    return _text_or_none(record.get("run_id")), _text_or_none(ticker)


def quarantine_row(source_file: str, source_row: int, reason: RejectReason, detail: str, record) -> dict:
    run_id, ticker = _identity(record)
    return {"source_file": source_file, "source_row": source_row, "reject_reason": reason.value,
            "reject_detail": detail, "run_id": run_id, "ticker": ticker, "raw_payload": payload_text(record)}


def check_json_text(text, model):
    """Parse one JSON text and check it: (record, None, None) when it passes, else (record, reason, detail).

    For records that arrive as text, such as the stream's Kafka messages (T13). Text that is not
    JSON gets UNPARSEABLE_RECORD and record None.
    """
    try:
        record = json.loads(text)
    except (json.JSONDecodeError, UnicodeDecodeError, TypeError) as error:
        return None, RejectReason.UNPARSEABLE_RECORD, f"not valid JSON: {error}"[:DETAIL_CHARS]
    try:
        _validator(model)(record)
    except ValidationError as error:
        return record, door_reason(error.errors()), door_detail(error.errors())
    return record, None, None


def _quarantine_frame(rows: list) -> pd.DataFrame:
    frame = pd.DataFrame(rows, columns=REJECT_COLUMNS)
    return frame.astype({"source_file": "string", "source_row": "int64", "reject_reason": "string",
                         "reject_detail": "string", "run_id": "string", "ticker": "string", "raw_payload": "string"})


def _check_records(source_file: str, records, model, on_failure: str, precheck=None) -> DoorResult:
    """Check every (source_row, record) pair; quarantine the failures, or halt after listing them all.

    precheck(record) may refuse a record before the model sees it, returning (reason, detail).
    """
    started = time.perf_counter()
    validate = _validator(model)
    rows, count = [], 0
    for source_row, record in records:
        count += 1
        refused = precheck(record) if precheck else None
        if refused:
            rows.append(quarantine_row(source_file, source_row, *refused, record))
            continue
        try:
            validate(record)
        except ValidationError as error:
            rows.append(quarantine_row(source_file, source_row, door_reason(error.errors()), door_detail(error.errors()), record))
    if rows and on_failure == HALT:
        listed = "\n".join(f"  row {row['source_row']}: {row['reject_reason']}: {row['reject_detail']}" for row in rows[:5])
        more = f"\n  ... and {len(rows) - 5} more" if len(rows) > 5 else ""
        raise DoorHalt(f"{source_file} is a reference file, so the pipeline stops: {len(rows)} of {count} records "
                       f"break its contract.\n{listed}{more}")
    return DoorResult(source_file, on_failure, count, _quarantine_frame(rows), time.perf_counter() - started)


# --- one file, in its own format -------------------------------------------------------------

def door_csv(path: Path, model, on_failure: str) -> DoorResult:
    """A CSV file: the header must name the model's fields in order; then every row is checked as text.

    A row with more or fewer fields than the header has a broken shape: SCHEMA_VIOLATION, kept as
    its list of fields. Blank lines are skipped and not counted, as M1's pandas reader does, so
    source_row is the same position M1 gives the row.
    """
    path = Path(path)
    expected = list(model.model_fields)

    def wrong_field_count(record):
        if isinstance(record, list):
            return RejectReason.SCHEMA_VIOLATION, f"the row has {len(record)} fields; the header has {len(expected)}"
        return None

    with path.open(newline="", encoding="utf-8") as source:
        rows = csv.reader(source)
        header = next(rows, None)
        if header != expected:
            raise DoorHalt(f"{path.name}: the header is {header}, the contract expects {expected}")

        def records():
            source_row = 0
            for fields in rows:
                if not fields:
                    continue
                yield source_row, dict(zip(header, fields)) if len(fields) == len(header) else fields
                source_row += 1

        return _check_records(path.name, records(), model, on_failure, precheck=wrong_field_count)


def door_sim_runs(path: Path) -> DoorResult:
    """sim_runs.json: a JSON array of run objects, each checked as a whole nested tree."""
    path = Path(path)
    data = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(data, list):
        raise DoorHalt(f"{path.name}: expected a JSON array of runs, found {type(data).__name__}")
    return _check_records(path.name, enumerate(data), SimRunRecord, HALT)


def door_events(path: Path) -> DoorResult:
    """events.json: {"exchange": "MarketSim", "events": [...]}; each event is checked by its own type's model."""
    path = Path(path)
    data = json.loads(path.read_text(encoding="utf-8"))
    if not (isinstance(data, dict) and set(data) == {"exchange", "events"} and data["exchange"] == "MarketSim"
            and isinstance(data["events"], list)):
        raise DoorHalt(f"{path.name}: expected {{'exchange': 'MarketSim', 'events': [...]}} at the top level")
    return _check_records(path.name, enumerate(data["events"]), EVENT_ADAPTER, QUARANTINE)


def door_bars(path: Path, batch_rows: int = BAR_BATCH_ROWS) -> DoorResult:
    """bars_1m.parquet: the file's columns and types first, then every row checked as one record.

    A Parquet file stores one type per column, so a missing column or a column of the wrong type
    breaks every row at once: the file is broken as a whole and the pipeline stops (T4), as for a
    CSV with the wrong header. The columns and types are those of Dataset Description §3.5, as M1
    checks them (EXPECTED_BAR_SCHEMA).
    """
    from marketsim.cleaning import EXPECTED_BAR_SCHEMA  # M1's copy of §3.5

    path = Path(path)
    file = pq.ParquetFile(path)
    found = {field.name: str(field.type) for field in file.schema_arrow}
    if found != EXPECTED_BAR_SCHEMA:
        differences = sorted(set(found.items()) ^ set(EXPECTED_BAR_SCHEMA.items()))
        raise DoorHalt(f"{path.name}: its columns and types differ from Dataset Description §3.5: {differences}")

    def records():
        source_row = 0
        for batch in file.iter_batches(batch_size=batch_rows):
            for record in batch.to_pylist():
                yield source_row, record
                source_row += 1

    return _check_records(path.name, records(), BarRecord, QUARANTINE)


# The seven batch files, in M1's reading order: the reference files first, then the record files.
# The stream and the regime labels are not batch inputs (T12 and T22).
BATCH_DOORS = (
    ("exchange_calendar.csv", lambda path: door_csv(path, CalendarRecord, HALT)),
    ("symbols.csv", lambda path: door_csv(path, SymbolRecord, HALT)),
    ("symbol_history.csv", lambda path: door_csv(path, SymbolHistoryRecord, HALT)),
    ("sim_runs.json", door_sim_runs),
    ("events.json", door_events),
    ("vendor_daily.csv", lambda path: door_csv(path, VendorDailyRecord, QUARANTINE)),
    ("bars_1m.parquet", door_bars),
)


def run_door(raw_dir: Path = config.RAW_DIR) -> list:
    """Every batch file through its door, in order. Raises DoorHalt on the first file that must stop the run."""
    return [door(Path(raw_dir) / name) for name, door in BATCH_DOORS]


def door_report(results: list) -> pd.DataFrame:
    """One row per file: records read, passed and quarantined, and the reasons (no timings, so reruns match)."""
    return pd.DataFrame([result.report_row() for result in results])


def door_quarantine(results: list) -> pd.DataFrame:
    """Every record the door refused, in the columns of M1's rejects table."""
    frames = [result.quarantine for result in results if len(result.quarantine)]
    return pd.concat(frames, ignore_index=True) if frames else _quarantine_frame([])


# --- the handover to M1 ----------------------------------------------------------------------

def event_records(path: Path, result: DoorResult | None = None) -> list:
    """Keep original event positions; exclude quarantine before inspecting nested fields."""
    events = json.loads(Path(path).read_text(encoding="utf-8"))["events"]
    refused = set(result.quarantine["source_row"]) if result is not None else set()
    return [(position, event) for position, event in enumerate(events) if position not in refused]


def admitted(frame: pd.DataFrame, result: DoorResult, row_column: str | None = "source_row") -> pd.DataFrame:
    """The rows of an M1 reader's output that passed the door: the quarantined positions removed.

    row_column names the column holding each row's 0-based position in the file (M1's read_bars
    adds source_row, read_events source_index); None means the frame's rows are in file order
    (M1's CSV readers). With nothing quarantined, the frame itself is returned, untouched.
    """
    if result.quarantine.empty:
        return frame
    refused = result.quarantine["source_row"].to_numpy()
    positions = np.arange(len(frame)) if row_column is None else frame[row_column].to_numpy()
    return frame[~np.isin(positions, refused)]
