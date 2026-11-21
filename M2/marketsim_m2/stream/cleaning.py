"""Clean one finite replay with M1's rules, preserving every source payload."""
import json

import pandas as pd

from marketsim_m2 import config, readers
from marketsim_m2.contracts.records import StreamBarRecord
from marketsim_m2.contracts.reasons import RejectReason
from marketsim import cleaning as c

SOURCE = "stream_bars.json"


def references():
    raw = config.RAW_DIR
    if not c.check_raw_files(raw)["unchanged"].all():
        raise ValueError("Raw pack differs from SHA256SUMS")
    calendar = c.clean_calendar(c.read_calendar(raw / "exchange_calendar.csv"))
    symbols = c.clean_symbols(c.read_symbols(raw / "symbols.csv"))
    history = c.clean_symbol_history(c.read_symbol_history(raw / "symbol_history.csv"))
    runs = c.clean_sim_runs(c.read_sim_runs(raw / "sim_runs.json"))
    versions = c.build_symbol_versions(symbols, history, runs)
    # M1 bounds only INDEX by the batch window; July replay uses the calendar's coverage.
    versions.loc[versions["is_index"], "valid_to"] = calendar["date"].max()
    events = c.flag_unlisted_events(c.clean_events(c.read_events(raw / "events.json")), symbols, history)
    events = c.resolve_symbols(events, versions, "ticker_as_traded", "event_date")
    return calendar, versions, runs, events


def prepare_rows(rows, reference_tables):
    """Shared per-record rules, before cross-record deduplication and final reason selection."""
    calendar, versions, runs, _ = reference_tables
    bars = pd.DataFrame(rows)
    for column in ["run_id", "ticker", "ts"]:
        bars[column] = bars[column].astype("string")
    for column in c.PRICE_COLUMNS:
        bars[column] = bars[column].astype("float64")
    bars["volume"] = bars["volume"].astype("Int64")
    receipt = bars["received_at"].copy()
    bars["received_at"] = pd.to_datetime(receipt, format="ISO8601", utc=True, errors="coerce")
    flagged = c.flag_bars(bars, calendar["timezone"].iloc[0])
    bad_receipt = receipt.notna() & receipt.ne("") & bars["received_at"].isna()
    flagged.loc[bad_receipt, "flag_malformed_timestamp"] = True
    flagged.loc[bad_receipt, "ts_problem"] = "unreadable received_at"
    flagged.loc[bad_receipt, "bar_start_utc"] = pd.NaT
    return c.flag_session(c.resolve_bars(c.add_bar_clock(flagged, calendar), versions, runs), calendar)


def clean_replay(messages, reference_tables=None):
    """messages: source_row and raw_payload dictionaries. Return accepted bars and rejects."""
    calendar, versions, runs, events = reference_tables or references()
    positions = [m["source_row"] for m in messages]
    if len(set(positions)) != len(positions):
        raise ValueError("A replay repeats a source_row; no progress was committed")
    rows, rejects = [], []
    originals = {m["source_row"]: m["raw_payload"] for m in messages}
    for message in sorted(messages, key=lambda m: m["source_row"]):
        payload, position = message["raw_payload"], message["source_row"]
        record, reason, detail = readers.check_json_text(payload, StreamBarRecord)
        if reason:
            rejected = readers.quarantine_row(SOURCE, position, reason, detail, record)
            rejected["raw_payload"] = payload
            rejects.append(rejected)
        else:
            rows.append(dict(record, source_row=position))
    canonical = pd.DataFrame(columns=c.CANONICAL_COLUMNS)
    if rows:
        checked = c.assign_reject_reason(c.flag_duplicates(prepare_rows(rows, (calendar, versions, runs, events))))
        late = {m["source_row"] for m in messages if m.get("late_beyond_watermark", False)}
        take = checked["source_row"].isin(late) & checked["reject_reason"].isna()
        checked.loc[take, "reject_reason"] = RejectReason.LATE_BEYOND_WATERMARK.value
        checked.loc[take, "reject_detail"] = "event minute is behind this run/ticker's 60-second watermark"
        adjusted = c.add_split_adjustment(checked, events)
        canonical = c.build_canonical_bars(adjusted)
        canonical["source_file"] = SOURCE
        for row in checked.loc[checked["reject_reason"].notna()].to_dict("records"):
            rejected = readers.quarantine_row(SOURCE, int(row["source_row"]),
                RejectReason(row["reject_reason"]), row["reject_detail"], row)
            rejected["raw_payload"] = originals[row["source_row"]]
            rejects.append(rejected)
    rejected = pd.DataFrame(rejects, columns=readers.REJECT_COLUMNS).sort_values("source_row", ignore_index=True)
    if len(canonical) + len(rejected) != len(messages):
        raise RuntimeError("Stream accounting failed")
    return canonical, rejected


def output_records(accepted, rejected):
    """Stable JSON-friendly results, retained for recovery after the database commit."""
    output = []
    for kind, frame in [("accepted", accepted), ("rejected", rejected)]:
        for row in json.loads(frame.to_json(orient="records", date_format="iso", date_unit="us")):
            output.append({"kind": kind, "key": row.get("ticker_as_traded") or row.get("ticker") or "__unparseable__",
                           "record": row})
    return sorted(output, key=lambda row: row["record"]["source_row"])
