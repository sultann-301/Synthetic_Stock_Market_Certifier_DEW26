"""T4: from the raw zone to the curated zone, with a Pandera contract at each hand-over.

M1's cleaning functions run in M1's own order (M1/marketsim/pipeline.py, prepare), on the rows the
door admitted (T3), so the curated tables are M1's, built from M2. Around them:

- raw -> cleaning: the bars as M1's reader returns them must have §3.5's columns and types, and
  every admitted row exactly once (raw_bars_schema);
- cleaning -> curated: the canonical bars, the rejects, the daily bars, the vendor reconciliation
  and the reference tables must keep every guarantee of their schemas (contracts/schemas.py). A
  failing canonical bar is quarantined with its reason; the daily bars are then built from the bars
  that passed. Any other failure halts.

For the real pack, compare_with_m1 checks that the curated tables equal M1's committed outputs.
"""
import time
from pathlib import Path

import pandas as pd

from marketsim_m2 import config, readers
from marketsim_m2.contracts import schemas as zs

ZONE_COLUMNS = ["zone", "table", "rows", "failed_rows", "quarantined", "action"]


def _run_m1(step: str, function, *args):
    """Call one of M1's cleaning functions; its own assertions become a contract halt with the step named."""
    try:
        return function(*args)
    except AssertionError as error:
        raise zs.ZoneHalt(f"M1's cleaning stopped at {step}: {error}") from error


def _checked(report: list, zone: str, table: str, frame, schema, on_row_failure=zs.HALT):
    kept, quarantine, row = zs.check_zone(table, frame, schema, on_row_failure)
    report.append(row | {"zone": zone})
    return kept, quarantine


def curate(raw_dir: Path, door_results: list, verbose: bool = True) -> dict:
    """Every curated table, built by M1's functions from the door's admitted rows and checked by its zone schema.

    Returns the tables by name, plus 'zone_report' (one row per checked table).
    """
    from marketsim import cleaning as c

    raw_dir = Path(raw_dir)
    door = {result.source_file: result for result in door_results}
    report = []
    say = print if verbose else (lambda *args, **kwargs: None)
    started = time.perf_counter()

    def read(name, reader, row_column=None):
        if name == "events.json":
            records = readers.event_records(raw_dir / name, door[name])
            columns = ["event_id", "type", "time", "security_ticker", "details_session",
                       "details_ratio", "details_duration_minutes"]
            frame = (pd.json_normalize([event for _, event in records], sep="_").reindex(columns=columns)
                     if records else pd.DataFrame(columns=columns))
            frame.insert(0, "source_index", [position for position, _ in records])
            return frame
        return readers.admitted(_run_m1(f"reading {name}", reader, raw_dir / name), door[name], row_column)

    # Reference tables: M1's readers and cleaning, then their curated contracts.
    calendar = _run_m1("the calendar", c.clean_calendar, read("exchange_calendar.csv", c.read_calendar))
    symbols = _run_m1("the symbols", c.clean_symbols, read("symbols.csv", c.read_symbols))
    history = _run_m1("the symbol history", c.clean_symbol_history, read("symbol_history.csv", c.read_symbol_history))
    runs = _run_m1("the runs", c.clean_sim_runs, read("sim_runs.json", c.read_sim_runs, "source_index"))
    events = _run_m1("the events", c.flag_unlisted_events,
                     _run_m1("the events", c.clean_events, read("events.json", c.read_events, "source_index")),
                     symbols, history)
    zone = calendar["timezone"].iloc[0]
    versions = _run_m1("the symbol versions", c.build_symbol_versions, symbols, history, runs)
    runs_timed = runs.assign(created_at_local=runs["created_at_utc"].dt.tz_convert(zone))
    events_timed = events.assign(event_time_local=events["event_time_utc"].dt.tz_convert(zone))
    events_resolved = _run_m1("the events", c.resolve_symbols, events_timed, versions, "ticker_as_traded", "event_date")
    vendor = _run_m1("the vendor file", c.clean_vendor, read("vendor_daily.csv", c.read_vendor))
    vendor_resolved = _run_m1("the vendor file", c.resolve_symbols, vendor, versions, "ticker_as_traded", "date")
    expected_days = _run_m1("the expected days", c.expected_company_days, calendar, symbols, history, runs)
    for table, frame, schema in [("exchange calendar", calendar, zs.calendar_schema()),
                                 ("symbols", symbols, zs.symbols_schema()),
                                 ("symbol versions", versions, zs.symbol_versions_schema()),
                                 ("sim runs", runs_timed, zs.runs_schema())]:
        _checked(report, "curated", table, frame, schema)

    # The bars: raw contract, M1's cleaning in M1's order, then the curated contract.
    bar_door = door["bars_1m.parquet"]
    bars = read("bars_1m.parquet", c.read_bars, "source_row")
    _checked(report, "raw", "raw bars", bars, zs.raw_bars_schema(bar_door.passed))
    say(f"  raw bars: {len(bars):,} rows match §3.5 ({time.perf_counter() - started:.0f} s)")
    flagged = _run_m1("flagging the bars", c.flag_bars, bars, zone)
    del bars
    timed = _run_m1("timing the bars", c.add_bar_clock, flagged, calendar)
    del flagged
    resolved = _run_m1("resolving runs and companies", c.resolve_bars, timed, versions, runs)
    del timed
    checked = _run_m1("choosing one reason per bar", c.assign_reject_reason,
                      _run_m1("deduplicating", c.flag_duplicates,
                              _run_m1("checking sessions", c.flag_session, resolved, calendar)))
    del resolved
    adjusted = _run_m1("adjusting for splits", c.add_split_adjustment, checked, events_resolved)
    m1_rejects = _run_m1("building the rejects", c.build_rejects, checked, events_resolved,
                         c.event_payloads(raw_dir / "events.json"))
    del checked
    canonical = _run_m1("building the canonical bars", c.build_canonical_bars, adjusted)
    del adjusted
    rejected_bars = int((m1_rejects["source_file"] == "bars_1m.parquet").sum())
    say(f"  M1's cleaning: {len(canonical):,} bars accepted, {rejected_bars:,} rejected: "
        + ", ".join(f"{reason} {count:,}" for reason, count in m1_rejects["reject_reason"].value_counts().items())
        + f" ({time.perf_counter() - started:.0f} s)")

    accepted = bar_door.records - len(bar_door.quarantine) - rejected_bars
    canonical, curated_quarantine = _checked(
        report, "curated", "curated bars", canonical,
        zs.curated_bars_schema(runs_timed, versions, calendar, expected_rows=accepted), zs.QUARANTINE)
    rejects = pd.concat([frame for frame in (readers.door_quarantine(door_results), m1_rejects, curated_quarantine)
                         if frame is not None and len(frame)], ignore_index=True)
    if rejects.empty:
        rejects = m1_rejects
    _checked(report, "curated", "rejects", rejects, zs.rejects_schema())

    daily = _run_m1("building the daily bars", c.build_daily_bars, canonical)
    _checked(report, "curated", "daily bars", daily, zs.daily_bars_schema())
    reconciliation = _run_m1("reconciling with the vendor", c.reconcile_daily, daily, vendor_resolved)
    _checked(report, "curated", "reconciliation", reconciliation, zs.reconciliation_schema())
    say(f"  curated contracts passed ({time.perf_counter() - started:.0f} s)")

    return {
        "exchange_calendar": calendar, "symbols": symbols, "symbol_history": history, "symbol_versions": versions,
        "sim_runs": runs_timed, "events": events_resolved, "vendor": vendor_resolved,
        "expected_company_days": expected_days, "canonical_bars": canonical, "rejects": rejects,
        "daily_bars": daily, "reconciliation": reconciliation,
        "zone_report": pd.DataFrame(report, columns=ZONE_COLUMNS),
    }


def write_curated(tables: dict, folder: Path) -> list:
    """Save every curated table as Parquet in folder (not committed: T9 loads them, T11 partitions the bars)."""
    folder.mkdir(parents=True, exist_ok=True)
    written = []
    for name, frame in tables.items():
        if name == "zone_report":
            continue
        path = folder / f"{name}.parquet"
        frame.to_parquet(path, index=False)
        written.append(path)
    return written


def compare_with_m1(tables: dict, m1_output: Path = config.M1_OUTPUT_DIR) -> pd.DataFrame:
    """Do the curated tables equal M1's committed outputs, value for value? One run of bars at a time."""
    rows = []

    def same(name, ours, theirs):
        try:
            pd.testing.assert_frame_equal(ours.reset_index(drop=True), theirs.reset_index(drop=True),
                                          check_dtype=False, check_categorical=False)
            rows.append({"table": name, "rows": len(ours), "m1_rows": len(theirs), "equal": True})
        except AssertionError as error:
            rows.append({"table": name, "rows": len(ours), "m1_rows": len(theirs), "equal": False,
                         "difference": str(error).splitlines()[0]})

    bars = tables["canonical_bars"]
    for path in sorted((m1_output / "canonical_bars").glob("*.parquet")):
        run = path.stem
        same(f"canonical_bars {run}", bars[bars["run_id"] == run], pd.read_parquet(path))
    same("rejects", tables["rejects"], pd.read_parquet(m1_output / "rejects.parquet"))
    same("daily_derived", tables["daily_bars"], pd.read_parquet(m1_output / "daily_derived.parquet"))
    theirs = pd.read_csv(m1_output / "reconciliation.csv", dtype={"mismatched_fields": "string",
                                                                  "mismatched_fields_as_delivered": "string"},
                         keep_default_na=False, na_values=[""])
    theirs["trading_date"] = pd.to_datetime(theirs["trading_date"])
    ours = tables["reconciliation"].copy()
    for column in ("mismatched_fields", "mismatched_fields_as_delivered"):
        ours[column] = ours[column].replace("", pd.NA)
    same("reconciliation", ours, theirs)
    return pd.DataFrame(rows)
